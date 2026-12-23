// SPDX-License-Identifier: GPL-2.0

//! A cluster under the simulator: nodes, each on a store of its own, and
//! clients that ask them for operations (doc/cluster/verification.md, 2).
//!
//! The configuration is fixed. There are one, two or three stores, with a
//! witness beside two and perhaps beside three, and a pool of two groups
//! that every store has a replica of. Messages are late, lost and repeated,
//! the stores take their time, and the clocks drift. Clients crash, and so
//! do the nodes that lead no group, which start again at once. A node that
//! leads a group does not crash, and no node is away for so long that the
//! map has it down: what a group does then is not built yet.
//!
//! After every event the checker holds the replicas against what the
//! primaries have committed: an entry is committed when every member in
//! sync holds it durably, with its bytes (I12), a replica knows of no commit
//! point that its primary has not announced, has the entries below it as
//! they were committed (I3) and has applied none beyond it (I4), and nobody
//! leads a group but its primary (I1).
//!
//! Then the faults end. Whatever is asked now is done, the replicas come to
//! hold the same, which is what the committed entries make (I8), and what
//! the clients were told is held against those entries (history.rs).

use std::collections::BTreeMap;
use std::mem;

use bcachefs_cluster_core::authority::{self, Authority};
use bcachefs_cluster_core::client::{self, Client};
use bcachefs_cluster_core::group::{Group, Tuning};
use bcachefs_cluster_core::ids::{Epoch, GroupId, NodeId, PoolId, Uuid};
use bcachefs_cluster_core::io::Io;
use bcachefs_cluster_core::map::{self, About, Apart, Change, Kind, Policy, Pool, Role, Settings};
use bcachefs_cluster_core::model::Model;
use bcachefs_cluster_core::msg::Message;
use bcachefs_cluster_core::node::{self, Node};
use bcachefs_cluster_core::object::{self, HashKey, Limits, NameHash, ObjectId, Op, RequestId};
use bcachefs_cluster_core::rand::Rng;
use bcachefs_cluster_core::record::{Persist, RecordOp};
use bcachefs_cluster_core::store::{Answer, Event, Request};
use bcachefs_cluster_core::time::{Duration, Instant};
use bcachefs_cluster_core::wire::Bytes;

use crate::history::{self, Asked, History};
use crate::{Delay, Machine, Records, World, MS, SEC};

/// The most bytes that a node takes in one write.
const PAYLOAD: u64 = 32;
/// How long a store takes to answer, and to make durable what it was asked
/// for.
const ANSWER: Delay = Delay { from: MS / 50, to: MS / 2, slow: 50 };
const FLUSH: Delay = Delay { from: MS / 10, to: 2 * MS, slow: 30 };

/// A lease that outlasts an election, so that no node is taken for down
/// while it starts again.
fn settings() -> Settings {
    let ms = Duration::from_millis;
    Settings { heartbeat: ms(100), lease: ms(4000), rho: 50_000, down_out: ms(600_000) }
}

fn config() -> node::Config {
    let ms = Duration::from_millis;
    let authority =
        authority::Config { election: ms(400), round: ms(50), retain: 8, batch: 4, retry: ms(250), fills: 2 };
    let (resend, idle, slow) = (ms(150), ms(20), ms(5000));
    let group = Tuning { resend, idle, slow, window: 4, bytes: 3 * PAYLOAD as usize, queue: 4 };
    node::Config { authority, group, limits: limits() }
}

fn limits() -> Limits {
    Limits { payload: PAYLOAD as usize, ..Limits::default() }
}

/// A client gives up before a node has started again: some operations end
/// with no answer.
const CLIENT: client::Config = client::Config { retry: Duration::from_millis(100), tries: 4 };

/// What a crash leaves of a machine.
pub enum Disk {
    /// A node's store,
    Store(Box<Model>),
    /// and of a client, the nodes that it knows to ask for the map.
    Seeds(Vec<NodeId>),
}

impl Default for Disk {
    fn default() -> Self {
        Disk::Seeds(Vec::new())
    }
}

/// A store that holds the records which @ops make, and nothing else.
fn disk(ops: Vec<RecordOp>) -> Disk {
    let mut store = Model::default();
    store.persist(Persist { seq: 0, ops });
    store.flush(1);
    store.events();
    Disk::Store(Box::new(store))
}

enum Due {
    Answer(GroupId, u64, Answer),
    /// Of the changes that the store had been asked for when the flush
    /// began: so many.
    Flushed(usize),
}

/// A node, and the shell that it has here: its store, which does at once
/// what it is asked and says so later.
pub struct Host {
    pub node:  Node,
    io:        Io,
    pub store: Model,
    rng:       Rng,
    due:       BTreeMap<(Instant, u64), Due>,
    count:     u64,
    flushing:  bool,
    /// Where the clients are that have asked for something.
    clients:   BTreeMap<u64, NodeId>,
    /// Tells this start from another.
    pub born:  u64,
}

impl Host {
    fn start(seed: u64, now: Instant, store: Model) -> Host {
        let held = store.groups().collect();
        let node = Node::new(config(), seed, now, store.records(), held).expect("records that the node wrote");
        Host {
            node,
            io: Io::default(),
            store,
            rng: Rng::new(!seed),
            due: BTreeMap::new(),
            count: 0,
            flushing: false,
            clients: BTreeMap::new(),
            born: seed,
        }
    }

    fn later(&mut self, now: Instant, delay: Delay, due: Due) {
        self.count += 1;
        let at = now + Duration::from_nanos(delay.draw(&mut self.rng));
        self.due.insert((at, self.count), due);
    }

    /// The store is asked what the node has for it, and the clients are
    /// sent what it has for them.
    fn serve(&mut self, now: Instant) {
        for persist in mem::take(&mut self.io.persist) {
            self.store.persist(persist);
        }
        for (group, asked, request) in mem::take(&mut self.io.ask) {
            let answer = self.store.request(group, request);
            self.later(now, ANSWER, Due::Answer(group, asked, answer));
        }
        // One flush at a time, of what was asked for when it begins
        if !self.flushing && self.store.asked() > 0 {
            self.flushing = true;
            self.later(now, FLUSH, Due::Flushed(self.store.asked()));
        }
        for (client, message) in mem::take(&mut self.io.reply) {
            if let Some(at) = self.clients.get(&client) {
                self.io.send.push((*at, message));
            }
        }
        self.node.events();
    }

    fn message(&mut self, now: Instant, from: NodeId, message: Message) {
        match &message {
            Message::Client(client::Message::Request { id, .. }) => self.clients.insert(id.client, from),
            Message::Client(client::Message::MapRequest { client, .. }) => self.clients.insert(*client, from),
            _ => None,
        };
        self.node.step(now, from, message, &mut self.io);
        self.serve(now);
    }

    fn tick(&mut self, now: Instant) {
        while let Some(due) = self.due.first_entry().filter(|due| due.key().0 <= now) {
            match due.remove() {
                Due::Answer(group, asked, answer) => self.node.answered(now, group, asked, answer, &mut self.io),
                Due::Flushed(changes) => {
                    self.flushing = false;
                    self.store.flush(changes.min(self.store.asked()));
                    for event in self.store.events() {
                        match event {
                            Event::Persisted(seq) => {
                                self.io.persisted(seq);
                                self.node.persisted(now, seq, &mut self.io);
                            }
                            Event::Flushed(group, count) => self.node.flushed(now, group, count, &mut self.io),
                            Event::Whole(..) => {}
                        }
                    }
                }
            }
            self.serve(now);
        }
        if self.node.deadline().is_some_and(|at| at <= now) {
            self.node.tick(now, &mut self.io);
            // A shell that waits for what is due would wait for no time
            assert!(self.node.deadline().is_none_or(|at| at > now), "a tick leaves the node with something due");
            self.serve(now);
        }
    }

    fn deadline(&self) -> Option<Instant> {
        let due = self.due.keys().next().map(|(at, _)| *at);
        due.into_iter().chain(self.node.deadline()).min()
    }

    /// The store keeps what was durable, and of the rest what a journal may
    /// have reached.
    fn crash(mut self, rng: &mut Rng) -> Disk {
        let reached = rng.below(self.store.asked() as u64 + 1) as usize;
        self.store.flush(reached);
        self.store.crash();
        Disk::Store(Box::new(self.store))
    }
}

pub struct User {
    pub client: Client,
    seeds:      Vec<NodeId>,
    io:         Io,
}

impl User {
    fn sends(&mut self) {
        self.io.send.append(&mut self.client.send);
    }
}

/// What is on the network: a node, or a client.
pub enum Party {
    Host(Box<Host>),
    User(Box<User>),
}

impl Party {
    pub fn host(&self) -> Option<&Host> {
        match self {
            Party::Host(host) => Some(host),
            Party::User(_) => None,
        }
    }

    pub fn user(&self) -> Option<&User> {
        match self {
            Party::Host(_) => None,
            Party::User(user) => Some(user),
        }
    }
}

impl Machine for Party {
    type Disk = Disk;

    fn start(id: NodeId, seed: u64, now: Instant, _: &Records, disk: Disk) -> Self {
        match disk {
            Disk::Store(store) => {
                let host = Host::start(seed, now, *store);
                assert_eq!(host.node.authority().id(), id, "the store is another node's");
                Party::Host(Box::new(host))
            }
            Disk::Seeds(seeds) => {
                let client = Client::new(CLIENT, seed, seeds.clone());
                Party::User(Box::new(User { client, seeds, io: Io::default() }))
            }
        }
    }

    fn crash(self, rng: &mut Rng) -> Disk {
        match self {
            Party::Host(host) => host.crash(rng),
            Party::User(user) => Disk::Seeds(user.seeds),
        }
    }

    fn message(&mut self, now: Instant, from: NodeId, m: Message) {
        match self {
            Party::Host(host) => host.message(now, from, m),
            Party::User(user) => {
                if let Message::Client(m) = m {
                    user.client.step(now, from, m);
                }
                user.sends();
            }
        }
    }

    fn persisted(&mut self, _: Instant, _: u64) {
        unreachable!("a node has its records in its store, and a client has none");
    }

    fn tick(&mut self, now: Instant) {
        match self {
            Party::Host(host) => host.tick(now),
            Party::User(user) => {
                user.client.tick(now);
                user.sends();
            }
        }
    }

    fn deadline(&self) -> Option<Instant> {
        match self {
            Party::Host(host) => host.deadline(),
            Party::User(user) => user.client.deadline(),
        }
    }

    fn io(&mut self) -> &mut Io {
        match self {
            Party::Host(host) => &mut host.io,
            Party::User(user) => &mut user.io,
        }
    }
}

#[derive(Default, Debug, PartialEq, Eq)]
pub struct Outcome {
    pub events:     u64,
    pub stores:     u32,
    pub witnesses:  u32,
    /// Nodes and clients that crashed.
    pub bounces:    usize,
    pub crashes:    usize,
    pub asked:      usize,
    /// Committed entries, and the writes and reads that were answered.
    pub entries:    usize,
    pub written:    usize,
    pub read:       usize,
    pub too_large:  usize,
    /// Operations that their client gave up, of those the ones that it had
    /// sent to nobody, and operations whose client crashed.
    pub gave_up:    usize,
    pub unsent:     usize,
    pub unanswered: usize,
    /// At how many events a group had a node that led it.
    pub led:        u64,
}

impl std::ops::AddAssign for Outcome {
    fn add_assign(&mut self, o: Outcome) {
        self.events += o.events;
        self.stores += o.stores;
        self.witnesses += o.witnesses;
        self.bounces += o.bounces;
        self.crashes += o.crashes;
        self.asked += o.asked;
        self.entries += o.entries;
        self.written += o.written;
        self.read += o.read;
        self.too_large += o.too_large;
        self.gave_up += o.gave_up;
        self.unsent += o.unsent;
        self.unanswered += o.unanswered;
        self.led += o.led;
    }
}

/// The store of a node, running or not.
fn store(w: &World<Party>, id: NodeId) -> &Model {
    match (w.machine(id), w.disk(id)) {
        (Some(Party::Host(host)), _) => &host.store,
        (None, Disk::Store(store)) => store,
        _ => panic!("{id:?} is no node"),
    }
}

/// Every object that a replica holds, as it would give it to another.
fn objects(store: &Model, group: GroupId) -> Vec<(ObjectId, Answer)> {
    let all = Request::Scan { from: NameHash(0), limit: u32::MAX };
    let Answer::Scan { objects, next: None, .. } = store.read(group, all) else { panic!("a scan of everything") };
    let fetch = |(object, _): (ObjectId, _)| {
        let fetched = store.read(group, Request::Fetch { object: object.clone() });
        (object, fetched)
    };
    objects.into_iter().map(fetch).collect()
}

/// What must hold at every moment.
#[derive(Default)]
pub struct Checker {
    /// How many events there were: the time of the history.
    events:      u64,
    pub history: History,
    /// The configuration of each group, which stays as it was made: its
    /// epoch, and its primary.
    groups:      BTreeMap<GroupId, (Epoch, Option<NodeId>)>,
    /// Of each client, how many outcomes are read, how many of its
    /// operations have none yet, and the epoch of its map.
    read:        BTreeMap<u64, usize>,
    open:        BTreeMap<u64, usize>,
    maps:        BTreeMap<u64, Option<Epoch>>,
    /// Of each replica, the start that was looked at, and how far its log
    /// was found to be what was committed.
    held:        BTreeMap<(NodeId, GroupId), (u64, u64)>,
    out:         Outcome,
}

impl Checker {
    pub fn check(&mut self, w: &World<Party>) {
        self.events += 1;
        self.out.events += 1;
        for (id, party) in w.machines() {
            match party {
                Party::User(user) => self.outcomes(w, id, user),
                Party::Host(host) => {
                    for (group, g) in host.node.authority().map().groups() {
                        let is = (g.epoch, g.primary());
                        let made = *self.groups.entry(*group).or_insert(is);
                        assert_eq!(is, made, "{id:?} has {group:?} in another configuration than it was made in");
                    }
                }
            }
        }

        for (group, (_, primary)) in self.groups.clone() {
            let primary = primary.expect("a primary, as the group was made");
            let leader = w.machine(primary).and_then(Party::host);
            if let Some((host, replica)) = leader.and_then(|host| Some((host, host.node.group(group)?))) {
                self.committed(w, group, host, replica);
            }
            for (id, host) in w.machines().filter_map(|(id, party)| Some((id, party.host()?))) {
                let Some(replica) = host.node.group(group) else { continue };
                self.replica(id, group, host, replica);
                if replica.leads(w.local(id), host.node.authority().lease()) {
                    assert_eq!(id, primary, "I1: {id:?} leads {group:?}, which is {primary:?}'s");
                    self.out.led += 1;
                }
            }
        }
    }

    /// What the clients have been told since the last event.
    fn outcomes(&mut self, w: &World<Party>, id: NodeId, user: &User) {
        let client = user.client.id();
        let (epoch, had) = (user.client.map().map(map::Map::epoch), self.maps.entry(client).or_default());
        assert!(*had <= epoch, "I10: the map of client {client} went back from {had:?} to {epoch:?}");
        *had = epoch;
        let read = self.read.entry(client).or_default();
        for (number, outcome) in &user.client.done[*read..] {
            let request = RequestId { client, number: *number };
            w.note(|| format!("{}: {request:?} is {outcome:?}", id.0));
            let asked = self.history.asked.get_mut(&request).expect("an operation that was asked for");
            assert!(asked.done.is_none(), "{request:?} has two outcomes");
            let refused = match outcome {
                client::Outcome::Done(_) => Some(false),
                client::Outcome::TooLarge => Some(true),
                client::Outcome::GaveUp { .. } => None,
            };
            let large = !limits().allow(&asked.op);
            assert!(refused.is_none_or(|refused| refused == large), "{request:?}, {:?}, is {outcome:?}", asked.op);
            asked.done = Some((self.events, outcome.clone()));
            *self.open.get_mut(&client).expect("a client that asked") -= 1;
        }
        *read = user.client.done.len();
    }

    /// The entries that the primary has committed since the last event.
    fn committed(&mut self, w: &World<Party>, group: GroupId, host: &Host, replica: &Group) {
        let History { asked, logs } = &mut self.history;
        let log = logs.entry(group).or_default();
        let (have, commit) = (log.len() as u64, replica.commit());
        assert!(have <= commit, "the commit point of {group:?} went back, from {have} to {commit}");
        if have == commit {
            return;
        }
        let new = Request::ReadLog { after: have, upto: commit, payloads: false };
        let Answer::Log(new) = host.store.read(group, new) else { panic!("no log") };
        assert_eq!(new.len() as u64, commit - have, "{group:?} is committed beyond its primary's log");

        let config = replica.config();
        let members: Vec<NodeId> =
            config.replicas.iter().filter(|(_, (role, _))| *role == Role::InSync).map(|(id, _)| *id).collect();
        assert!(members.len() >= config.min as usize, "I12: {group:?} commits with {members:?} in sync");
        for (seq, (entry, _)) in (have + 1..).zip(new) {
            let op = &asked.get(&entry.request).unwrap_or_else(|| panic!("nobody asked for {entry:?}")).op;
            let bytes = history::write(op).and_then(|(.., bytes)| bytes);
            let one = Request::ReadLog { after: seq - 1, upto: seq, payloads: true };
            let whole = Some(Answer::Log(vec![(entry.clone(), bytes)]));
            for member in &members {
                let held = store(w, *member).read_durable(group, one.clone());
                assert_eq!(held, whole, "I12: entry {seq} of {group:?} is committed, and {member:?} holds this of it");
            }
            log.push((entry, self.events));
        }
    }

    fn replica(&mut self, id: NodeId, group: GroupId, host: &Host, replica: &Group) {
        let log = self.history.logs.get(&group).map_or(&[][..], |log| &log[..]);
        let commit = replica.commit();
        assert!(commit <= log.len() as u64, "I3: {id:?} has {group:?} committed up to {commit}, beyond its primary");
        let Answer::Loaded(loaded) = host.store.read(group, Request::Load) else { panic!("no replica") };
        assert!(loaded.applied <= commit, "I4: {id:?} has applied {group:?} up to {}, beyond {commit}", loaded.applied);

        let held = self.held.entry((id, group)).or_default();
        if held.0 != host.born {
            *held = (host.born, 0);
        }
        if held.1 < commit {
            let new = Request::ReadLog { after: held.1, upto: commit, payloads: false };
            let Answer::Log(new) = host.store.read(group, new) else { panic!("no log") };
            let committed = &log[held.1 as usize..commit as usize];
            assert!(
                new.iter().map(|(entry, _)| entry).eq(committed.iter().map(|(entry, _)| entry)),
                "I3: {id:?} has other entries of {group:?} after {} than were committed: {new:?}",
                held.1
            );
            held.1 = commit;
        }
    }

    /// How many operations of this client have no outcome yet.
    fn open(&self, w: &World<Party>, user: NodeId) -> usize {
        let client = w.machine(user).and_then(Party::user).map(|user| user.client.id());
        client.and_then(|client| self.open.get(&client)).copied().unwrap_or(0)
    }

    /// Every node is up, the map has its start, and it has its lease and a
    /// replica of each group that it is to have.
    fn healthy(&self, w: &World<Party>, hosts: &[NodeId]) -> bool {
        hosts.iter().all(|id| {
            let Some(host) = w.machine(*id).and_then(Party::host) else { return false };
            let authority = host.node.authority();
            let runs = |group: &GroupId| {
                let mine = |g: &map::Group| g.replicas.contains_key(id);
                authority.map().groups().get(group).is_some_and(|g| !mine(g) || host.node.group(*group).is_some())
            };
            authority.registered() && authority.holds_lease(w.local(*id)) && self.groups.keys().all(runs)
        })
    }

    /// Whether each replica has the entries that were committed and no
    /// others, and has applied them.
    fn level(&self, w: &World<Party>) -> bool {
        w.machines().filter_map(|(_, party)| party.host()).all(|host| {
            host.store.groups().all(|group| {
                let committed = self.history.logs.get(&group).map_or(0, Vec::len) as u64;
                let Answer::Loaded(loaded) = host.store.read(group, Request::Load) else { panic!("no replica") };
                (loaded.end, loaded.applied) == (committed, committed)
            })
        })
    }

    /// I8, once it is quiet: every replica holds what the committed
    /// entries make, and nothing else.
    fn settled(&self, w: &World<Party>, pools: &BTreeMap<PoolId, Pool>) {
        assert!(self.level(w), "a replica is not level with what was committed, once it is quiet");
        for group in self.groups.keys() {
            let log = self.history.logs.get(group).map_or(&[][..], |log| &log[..]);
            let made = self.history.replay(*group, &pools[&group.pool], log, |_, _| {});
            let made = objects(&made, *group);
            for (id, host) in w.machines().filter_map(|(id, party)| Some((id, party.host()?))) {
                if host.store.groups().any(|held| held == *group) {
                    assert_eq!(objects(&host.store, *group), made, "I8: what {id:?} holds of {group:?}");
                }
            }
        }
    }
}

/// The world runs until @done, which it is within a minute.
fn wait(w: &mut World<Party>, check: &mut Checker, what: &str, done: impl Fn(&World<Party>, &Checker) -> bool) {
    for _ in 0..1200 {
        if done(w, check) {
            return;
        }
        w.run_until(w.now() + 50 * MS, |w| check.check(w));
    }
    panic!("{what}: not after a minute");
}

fn host(w: &World<Party>, id: NodeId) -> &Host {
    w.machine(id).and_then(Party::host).expect("a node that is up")
}

/// An operator asks the first node for a change.
fn change(w: &mut World<Party>, change: Change) {
    w.with(NodeId(1), |party, now| {
        let Party::Host(host) = party else { panic!("no node") };
        host.node.request(now, vec![change], &mut host.io);
        host.serve(now);
    });
}

/// A client is asked for an operation.
fn ask(w: &mut World<Party>, check: &mut Checker, user: NodeId, pool: PoolId, op: Op) -> Option<RequestId> {
    let id = w.with(user, |party, now| {
        let Party::User(user) = party else { panic!("no client") };
        let number = user.client.request(now, pool, op.clone());
        user.sends();
        RequestId { client: user.client.id(), number }
    })?;
    w.note(|| format!("{}: {id:?} is {op:?}", user.0));
    check.history.asked.insert(id, Asked { pool, op, sent: check.events, done: None });
    *check.open.entry(id.client).or_default() += 1;
    Some(id)
}

fn bytes(rng: &mut Rng, from: u64, to: u64) -> Bytes {
    Bytes((0..rng.range(from, to)).map(|_| b'a' + rng.below(4) as u8).collect())
}

/// An operation on one of a few objects, so that they meet.
fn op(rng: &mut Rng) -> Op {
    let name = Bytes(format!("o{}", rng.below(6)).into_bytes());
    let key = |rng: &mut Rng| Bytes(vec![b'k', b'0' + rng.below(5) as u8]);
    let kind = [object::Kind::Blob, object::Kind::Map][rng.below(2) as usize];
    match rng.below(20) {
        // One put in twelve is larger than a node takes
        0..5 if rng.chance(1, 12) => Op::Put { name, data: bytes(rng, PAYLOAD + 1, PAYLOAD + 4) },
        0..5 => Op::Put { name, data: bytes(rng, 0, PAYLOAD) },
        5..8 => Op::Write { name, at: rng.below(12), data: bytes(rng, 0, 8) },
        8 => Op::Delete { object: ObjectId { kind, name } },
        9..12 => {
            let set = |rng: &mut Rng| (key(rng), rng.chance(2, 3).then(|| bytes(rng, 0, 4)));
            Op::Batch { name, batch: (0..rng.range(1, 3)).map(|_| set(rng)).collect() }
        }
        12..16 => Op::Read { name, at: rng.below(8), len: rng.below(32) },
        16 => Op::Stat { object: ObjectId { kind, name } },
        17..19 => Op::Get { name, keys: (0..rng.range(1, 3)).map(|_| key(rng)).collect() },
        _ => Op::Scan { name, from: key(rng), to: rng.chance(1, 2).then(|| key(rng)), limit: rng.range(1, 4) as u32 },
    }
}

/// One run: a cluster is made, clients ask it for operations for twelve
/// seconds while things go wrong, and then it is quiet.
pub fn run(seed: u64) -> Outcome {
    let mut rng = Rng::new(seed);
    let mut w = World::<Party>::new(rng.u64());
    let mut check = Checker::default();
    let mut clocks = Rng::new(rng.u64());
    let mut drift = || clocks.range(0, 100_000) as i64 - 50_000;
    let uuid = |id: u32| Uuid([id as u8; 16]);
    let about = |id: u32| About {
        name: format!("node{id}"),
        rack: format!("rack{id}"),
        addrs: Vec::new(),
        capacity: 1 << 40,
        max_copies: 1,
    };

    let first = NodeId(1);
    let ops = Authority::bootstrap(Uuid([0xc1; 16]), seed, settings(), uuid(1), about(1)).expect("settings for leases");
    w.add_on(first, Records::new(), disk(ops), drift());
    w.start(first);
    wait(&mut w, &mut check, "the first node has no lease", |w, _| {
        host(w, first).node.authority().holds_lease(w.local(first))
    });

    let stores = rng.range(1, 3) as u32;
    let witness = stores == 2 || (stores == 3 && rng.chance(1, 2));
    for id in 2..=stores + witness as u32 {
        let kind = if id <= stores { Kind::Store } else { Kind::Witness };
        change(&mut w, Change::Join { uuid: uuid(id), kind, about: about(id) });
        wait(&mut w, &mut check, "a node has not joined", |w, _| {
            host(w, first).node.authority().map().node_of(uuid(id)).is_some()
        });
        let (snap, map) = host(&w, first).node.authority().snapshot();
        let ops = Authority::joined(uuid(id), &snap, &map).expect("a member's snapshot, with the node that joins");
        w.add_on(NodeId(id), Records::new(), disk(ops), drift());
        w.start(NodeId(id));
        let up = |w: &World<Party>| host(w, first).node.authority().map().nodes()[&NodeId(id)].up;
        wait(&mut w, &mut check, "a node is not up", |w, _| up(w));
    }
    let hosts: Vec<NodeId> = w.ids().collect();

    // Two groups, led by the first store, or by the first two of three
    let replicas: BTreeMap<NodeId, u8> = (1..=stores).map(|id| (NodeId(id), 1)).collect();
    let second = if stores == 3 && rng.chance(1, 2) { NodeId(2) } else { first };
    let groups = vec![(replicas.clone(), first), (replicas, second)];
    let policy = Policy { copies: stores as u8, min: rng.range(1, stores as u64) as u8, apart: Apart::Host };
    let key = HashKey(std::array::from_fn(|_| rng.below(256) as u8));
    change(&mut w, Change::CreatePool { name: "pool".into(), key, policy, groups });
    wait(&mut w, &mut check, "no pool", |w, check| check.groups.len() == 2 && check.healthy(w, &hosts));
    let pools = host(&w, first).node.authority().map().pools().clone();
    let pool = *pools.keys().next().expect("the pool");

    let users: Vec<NodeId> = (1001..=1003).map(NodeId).collect();
    for user in &users {
        w.add_on(*user, Records::new(), Disk::Seeds(hosts.clone()), drift());
        w.start(*user);
    }

    w.net.delay = Delay { from: MS / 5, to: [2, 10, 30][rng.below(3) as usize] * MS, slow: 40 };
    w.net.loss = [0, 50, 15][rng.below(3) as usize];
    w.net.twice = [0, 30][rng.below(2) as usize];
    let idle: Vec<NodeId> = hosts.iter().copied().filter(|id| *id != first && *id != second).collect();
    let mut back: BTreeMap<u64, Vec<NodeId>> = BTreeMap::new();
    let (mut bounces, mut crashes) = (0, 0);
    let end = w.now() + 12 * SEC;
    while w.now() < end {
        let until = w.now() + rng.range(2 * MS, 40 * MS);
        w.run_until(until, |w| check.check(w));
        while let Some(due) = back.first_entry().filter(|due| *due.key() <= w.now()) {
            due.remove().into_iter().for_each(|id| w.start(id));
        }

        let user = users[rng.below(users.len() as u64) as usize];
        match rng.below(200) {
            0..2 if !idle.is_empty() => {
                let id = idle[rng.below(idle.len() as u64) as usize];
                if w.is_up(id) {
                    w.crash(id);
                    back.entry(w.now() + rng.range(0, 50 * MS)).or_default().push(id);
                    bounces += 1;
                }
            }
            2 if w.is_up(user) => {
                w.crash(user);
                back.entry(w.now() + rng.range(0, 300 * MS)).or_default().push(user);
                crashes += 1;
            }
            _ if check.open(&w, user) < 4 => {
                ask(&mut w, &mut check, user, pool, op(&mut rng));
            }
            _ => {}
        }
    }

    // The quiet end: nothing is lost or very late, and every machine is up.
    // What was asked comes to its outcome, the replicas come level, and
    // what is asked then is done
    w.net.loss = 0;
    w.net.twice = 0;
    w.net.delay.slow = 0;
    w.ids().collect::<Vec<_>>().into_iter().for_each(|id| w.start(id));
    let idle = |w: &World<Party>, check: &Checker| users.iter().all(|user| check.open(w, *user) == 0);
    wait(&mut w, &mut check, "a node is not well, or an operation has no outcome", |w, check| {
        check.healthy(w, &hosts) && idle(w, check) && check.level(w)
    });
    for read in [false, true] {
        let mut last = Vec::new();
        for (user, index) in users.iter().flat_map(|user| [(*user, 0), (*user, 1)]) {
            let name = (0..).map(|at| Bytes(format!("last{at}").into_bytes()));
            let of = |name: &Bytes| Op::Read { name: name.clone(), at: 0, len: 9 }.object().hash(&pools[&pool].key);
            let name = name.take(1000).find(|name| of(name).group(2) == index).expect("a name in the group");
            let op = match read {
                false => Op::Put { name, data: Bytes(format!("by {}", user.0).into_bytes()) },
                true => Op::Read { name, at: 0, len: 9 },
            };
            last.extend(ask(&mut w, &mut check, user, pool, op));
        }
        for user in &users {
            let large = Op::Put { name: Bytes(b"large".to_vec()), data: bytes(&mut rng, PAYLOAD + 1, PAYLOAD + 2) };
            last.extend(ask(&mut w, &mut check, *user, pool, large));
        }
        wait(&mut w, &mut check, "an operation has no outcome, once it is quiet", idle);
        for id in last {
            let done = &check.history.asked[&id].done;
            let given_up = matches!(done, Some((_, client::Outcome::GaveUp { .. })));
            assert!(!given_up, "{id:?} is {done:?}, once it is quiet");
        }
    }
    wait(&mut w, &mut check, "the replicas are not level", |w, check| check.level(w));
    check.settled(&w, &pools);

    let checked = check.history.check(&pools);
    let (mut out, asked) = (check.out, &check.history.asked);
    let count =
        |is: fn(&Option<(u64, client::Outcome)>) -> bool| asked.values().filter(|asked| is(&asked.done)).count();
    out.stores = stores;
    out.witnesses = witness as u32;
    out.bounces = bounces;
    out.crashes = crashes;
    out.asked = asked.len();
    out.entries = check.history.logs.values().map(Vec::len).sum();
    out.written = checked.writes;
    out.read = checked.reads;
    out.too_large = count(|done| matches!(done, Some((_, client::Outcome::TooLarge))));
    out.gave_up = count(|done| matches!(done, Some((_, client::Outcome::GaveUp { .. }))));
    out.unsent = count(|done| matches!(done, Some((_, client::Outcome::GaveUp { sent: false }))));
    out.unanswered = count(|done| done.is_none());
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seeds() {
        crate::seeds(100, run);
    }

    #[test]
    fn a_seed_is_a_run() {
        assert_eq!(run(3), run(3));
        assert_ne!(run(3), run(4));
    }
}
