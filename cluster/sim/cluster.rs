// SPDX-License-Identifier: GPL-2.0

//! A cluster under the simulator: nodes, each on a store of its own, and
//! clients that ask them for operations (doc/cluster/verification.md, 2).
//!
//! There are one, two or three stores, with a witness beside two and perhaps
//! beside three, and a pool of two groups that wants a copy on every store
//! or on fewer. Messages are late, lost and repeated, the stores take their
//! time, and the clocks drift. Clients crash. Nodes crash, pause, stall and
//! lose their links, for a moment or for longer than the map waits for them.
//! Disks die and are replaced, and blobs meet media errors: a replica
//! fetches what its store has lost from one that holds it, and what none
//! holds is unfound until a client puts or deletes it (4.6). An operator
//! drains a store and takes it back, and may have the last store join when
//! all that has begun. So the groups change: a group goes to another node,
//! and a member is taken out of the in-sync set where the group commits
//! without it. A member that was taken out is sent what it missed when it is
//! back, asks for the objects that this leaves it without, and is in sync
//! again when it holds them. The logs are kept short: one that was away for
//! longer begins its log again, and holds what it has against what the
//! primary has. Placement gives a store a replica to fill, and a store drops
//! the one that placement takes from it (5).
//!
//! After every event the checker holds the replicas against what the
//! primaries have committed: an entry is committed when every member in sync
//! holds it durably, with its bytes or applied (I12), a replica knows of no
//! commit point that a primary has not announced, has the entries below it
//! as they were committed (I3) and has applied none beyond it (I4), what it
//! holds of an object is what the entries that it has applied make of it
//! (I8), a member in sync is missing nothing but what a fault took from it
//! (4.1), is not being backfilled (I14) and takes no change of part of a
//! blob that it has yet to fetch (G9), no two nodes lead a group at one time
//! (I1), no group is left with fewer members in sync than its pool asks for
//! (I16), and a node has asked for no more objects at a time than it may
//! (4.3).
//!
//! Then the faults end. A member in sync fetches what it is missing and
//! another holds, and a client deletes what none of them holds. With nothing
//! asked of them the groups come to be where placement has them, and every
//! replica comes to be in sync: what only a write would bring about is
//! missing in a group that nobody writes to. Then every group does whatever
//! is asked, every replica comes to hold the same, which is what the
//! committed entries make, no store keeps a replica that the map does not
//! give it, and what the clients were told is held against those entries
//! (history.rs).

use std::collections::{BTreeMap, BTreeSet};
use std::mem;

use bcachefs_cluster_core::authority::{self, Authority};
use bcachefs_cluster_core::client::{self, Client};
use bcachefs_cluster_core::group::{Group, Tuning};
use bcachefs_cluster_core::ids::{Epoch, GroupId, NodeId, PoolId, Uuid};
use bcachefs_cluster_core::io::Io;
use bcachefs_cluster_core::map::{self, About, Apart, Change, Kind, Map, Policy, Refused, Role, Settings, StoreState};
use bcachefs_cluster_core::model::Model;
use bcachefs_cluster_core::msg::Message;
use bcachefs_cluster_core::node::{self, Node};
use bcachefs_cluster_core::object::{self, Action, Expect, HashKey, Limits, NameHash, ObjectId, Op, RequestId, Version};
use bcachefs_cluster_core::placement;
use bcachefs_cluster_core::rand::Rng;
use bcachefs_cluster_core::record::{Persist, RecordOp};
use bcachefs_cluster_core::store::{Answer, Content, Entry, Event, Place, Request};
use bcachefs_cluster_core::time::{Duration, Instant};
use bcachefs_cluster_core::wire::Bytes;

use crate::authority::{undone, Faults};
use crate::history::{self, Asked, History};
use crate::{Delay, Machine, Records, World, MS, SEC};

/// The most bytes that a node takes in one write.
const PAYLOAD: u64 = 32;
/// The most bytes of an object that a replica gives another at a time: fewer
/// than most objects have, so that they come in pieces.
const PIECE: u32 = 12;
/// How long a store takes to answer, and to make durable what it was asked
/// for.
const ANSWER: Delay = Delay { from: MS / 50, to: MS / 2, slow: 50 };
const FLUSH: Delay = Delay { from: MS / 10, to: 2 * MS, slow: 30 };

const ELECTION: Duration = Duration::from_millis(400);
/// A member is taken for slow a little before the map would have its node
/// down, as with the times of protocol.md, 9.
const SLOW: Duration = Duration::from_millis(1600);
/// A group goes to the store that is to lead it when it has been as it is
/// for this long: longer than a node takes to go down for the map.
const STEADY: Duration = Duration::from_millis(2000);
/// How many objects the replicas of a node fetch at one time, where each
/// fetches two: fewer than two replicas would.
const FETCHES: usize = 3;

/// Leases short enough that several run out in a run. Two elections fit
/// between a heartbeat and the wait of L4, as the authority's Config asks.
fn settings() -> Settings {
    let ms = Duration::from_millis;
    Settings { heartbeat: ms(100), lease: ms(1500), rho: 50_000, down_out: ms(600_000) }
}

/// For nodes whose clients try an operation @tries times at the most, and
/// that put @command changes into a command when they lead the authority.
fn config(tries: u32, command: usize) -> node::Config {
    let ms = Duration::from_millis;
    let authority =
        authority::Config { election: ELECTION, round: ms(50), retain: 8, batch: 4, retry: ms(250), fills: 2, command };
    let (resend, idle) = (ms(150), ms(20));
    let (window, bytes) = (4, 3 * PAYLOAD as usize);
    // 3.7: twice the time for which the most patient client tries, at the
    // worst rates of the clocks
    let fast = 1_000_000 + settings().rho as u64;
    let (kept, repeat) = (4, ms(2 * 100 * tries as u64).scale_up(fast, 2_000_000 - fast));
    let (queue, chunk, pieces, piece, names) = (4, 3, 2, PIECE, 2);
    let (slow, steady) = (SLOW, STEADY);
    let group = Tuning { resend, idle, slow, window, bytes, queue, chunk, pieces, piece, kept, repeat, names, steady };
    node::Config { authority, group, limits: limits(), fetches: FETCHES }
}

fn limits() -> Limits {
    Limits { payload: PAYLOAD as usize, ..Limits::default() }
}

/// Far more epochs than the map of a run comes to: the faults and the
/// operator are the cause of a few changes each. A cluster that is past it
/// asks for changes without end.
const EPOCHS: u64 = 250;

/// How often each of the clients tries an operation, a tenth of a second
/// apart. The first gives up before a node has started again, and the last
/// outlasts a group that goes to another node.
const TRIES: [u32; 3] = [4, 12, 40];

/// Clients that give up sooner. The nodes keep the entries of their logs
/// for a shorter time then (3.7), and a store that was away for a few
/// seconds finds its logs behind what the others have kept.
const HASTY: [u32; 3] = [4, 12, 12];

/// What a crash leaves of a machine.
pub enum Disk {
    /// A node's store, how often the most patient of its clients tries, and
    /// how many pieces the store has taken that were not the last of their
    /// object,
    Store(Box<Model>, u32, usize),
    /// and of a client, the nodes that it knows to ask for the map, and how
    /// often it tries.
    Seeds(Vec<NodeId>, u32),
}

impl Default for Disk {
    fn default() -> Self {
        Disk::Seeds(Vec::new(), 0)
    }
}

/// A store of @disks disks that holds the records which @ops make, and
/// nothing else.
fn disk(ops: Vec<RecordOp>, tries: u32, disks: u8) -> Disk {
    let mut store = Model::new(disks);
    store.persist(Persist { seq: 0, ops });
    store.flush(1);
    store.events();
    Disk::Store(Box::new(store), tries, 0)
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
    /// The store says nothing before this.
    stalled:   Instant,
    /// Where the clients are that have asked for something.
    clients:   BTreeMap<u64, NodeId>,
    /// Tells this start from another.
    pub born:  u64,
    /// How often the most patient of its clients tries.
    tries:     u32,
    parts:     usize,
}

impl Host {
    fn start(seed: u64, now: Instant, store: Model, tries: u32, parts: usize) -> Host {
        let held = store.groups().collect();
        // The targets of the pool's two groups go into one command when one
        // node leads the authority, and into two when another does
        let cfg = config(tries, 1 + (seed % 2) as usize);
        let node = Node::new(cfg, seed, now, store.records(), held).expect("records that the node wrote");
        Host {
            node,
            io: Io::default(),
            store,
            rng: Rng::new(!seed),
            due: BTreeMap::new(),
            count: 0,
            flushing: false,
            stalled: now,
            clients: BTreeMap::new(),
            born: seed,
            tries,
            parts,
        }
    }

    fn later(&mut self, now: Instant, delay: Delay, due: Due) {
        self.count += 1;
        let at = now.max(self.stalled) + Duration::from_nanos(delay.draw(&mut self.rng));
        self.due.insert((at, self.count), due);
    }

    /// The store is asked what the node has for it, and the clients are
    /// sent what it has for them.
    fn serve(&mut self, now: Instant) {
        while !(self.io.persist.is_empty() && self.io.ask.is_empty()) {
            for persist in mem::take(&mut self.io.persist) {
                self.store.persist(persist);
            }
            for (group, asked, request) in mem::take(&mut self.io.ask) {
                // Of a replica that it drops the store says nothing more
                // (store.md, the seam)
                if request == Request::Drop {
                    self.due.retain(|_, due| !matches!(due, Due::Answer(of, ..) if *of == group));
                }
                let part = matches!(&request, Request::Install { piece, .. } if piece.next.is_some());
                let answer = self.store.request(group, request);
                self.parts += (part && answer == Answer::Installed(true)) as usize;
                // What the request does to an object the store says before
                // it answers (store.md, the seam)
                self.told(now);
                self.later(now, ANSWER, Due::Answer(group, asked, answer));
            }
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
        // I17: what a primary asks for its group, or a store of its copies,
        // stands on what gives the group a new epoch when it is no more
        for event in self.node.events() {
            let authority::Event::Applied { changes, results, .. } = event else { continue };
            for (change, result) in changes.iter().zip(&results) {
                use Change::*;
                let asked = matches!(change, Shrink { .. } | Promote { .. } | Release { .. } | SetCopies { .. });
                let made = matches!(result, Ok(()) | Err(Refused::Stale));
                assert!(!asked || made, "I17: {change:?} was refused: {result:?}");
            }
        }
    }

    /// The node hears what the store has to tell.
    fn told(&mut self, now: Instant) {
        for event in self.store.events() {
            match event {
                Event::Persisted(seq) => {
                    self.io.persisted(seq);
                    self.node.persisted(now, seq, &mut self.io);
                }
                Event::Flushed(group, count) => self.node.flushed(now, group, count, &mut self.io),
                Event::Whole(group, object, whole) => self.node.whole(now, group, object, whole, &mut self.io),
                Event::Copies(group, epoch) => self.node.copies(now, group, epoch, &mut self.io),
            }
        }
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
                    self.told(now);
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
        Disk::Store(Box::new(self.store), self.tries, self.parts)
    }
}

pub struct User {
    pub client: Client,
    seeds:      Vec<NodeId>,
    tries:      u32,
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
            Disk::Store(store, tries, parts) => {
                let host = Host::start(seed, now, *store, tries, parts);
                assert_eq!(host.node.authority().id(), id, "the store is another node's");
                Party::Host(Box::new(host))
            }
            Disk::Seeds(seeds, tries) => {
                let cfg = client::Config { retry: Duration::from_millis(100), tries };
                let client = Client::new(cfg, seed, seeds.clone());
                Party::User(Box::new(User { client, seeds, tries, io: Io::default() }))
            }
        }
    }

    fn crash(self, rng: &mut Rng) -> Disk {
        match self {
            Party::Host(host) => host.crash(rng),
            Party::User(user) => Disk::Seeds(user.seeds, user.tries),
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

    fn stall(&mut self, until: Instant) {
        if let Party::Host(host) = self {
            host.stalled = until;
        }
    }

    fn resign(&mut self, now: Instant) {
        if let Party::Host(host) = self {
            host.node.resign(now, &mut host.io);
        }
    }
}

#[derive(Default, Debug, PartialEq, Eq)]
pub struct Outcome {
    pub events:     u64,
    pub stores:     u32,
    pub witnesses:  u32,
    /// Faults that struck the nodes, nodes that crashed, and clients that
    /// did.
    pub strikes:    usize,
    pub stopped:    usize,
    pub crashes:    usize,
    /// How often a group went to another node, lost a member in sync, and
    /// had a learner come in; how often a replica came to hold an object
    /// that it was missing, and how often one took a piece of an object
    /// that was not the last of it.
    pub moved:      usize,
    pub shrunk:     usize,
    pub promoted:   usize,
    pub mended:     usize,
    pub parts:      usize,
    /// How often a replica dropped the head of its log, and how often one
    /// began its log again, to be backfilled.
    pub trims:      usize,
    pub backfilled: usize,
    /// How often a store was given a replica of a group that it had none
    /// of, how often one dropped a replica, and how often one came to keep
    /// more local copies of a group.
    pub added:      usize,
    pub dropped:    usize,
    pub raised:     usize,
    /// How often a fault took a blob from a replica, how often a client was
    /// told that an object is unfound, how often a member took a change of
    /// part of a blob as unfound that another had got back by then, and how
    /// many objects were deleted in the end because no member in sync held
    /// them.
    pub damaged:    usize,
    pub unfound:    usize,
    pub stale:      usize,
    pub lost:       usize,
    pub asked:      usize,
    /// Committed entries, the writes that were answered, of those the ones
    /// that did not find what they expected, and the reads that were
    /// answered.
    pub entries:    usize,
    pub written:    usize,
    pub refused:    usize,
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
        self.strikes += o.strikes;
        self.stopped += o.stopped;
        self.crashes += o.crashes;
        self.moved += o.moved;
        self.shrunk += o.shrunk;
        self.promoted += o.promoted;
        self.mended += o.mended;
        self.parts += o.parts;
        self.trims += o.trims;
        self.backfilled += o.backfilled;
        self.added += o.added;
        self.dropped += o.dropped;
        self.raised += o.raised;
        self.damaged += o.damaged;
        self.unfound += o.unfound;
        self.stale += o.stale;
        self.lost += o.lost;
        self.asked += o.asked;
        self.entries += o.entries;
        self.written += o.written;
        self.refused += o.refused;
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
        (None, Disk::Store(store, ..)) => store,
        _ => panic!("{id:?} is no node"),
    }
}

/// All of @object in one piece.
fn all(object: &ObjectId) -> Request {
    Request::Fetch { object: object.clone(), from: Place::start(object.kind), limit: u32::MAX }
}

/// Every object that a replica holds, as it would give it to another.
fn objects(store: &Model, group: GroupId) -> Vec<(ObjectId, Answer)> {
    let names = Request::Scan { from: NameHash(0), limit: u32::MAX };
    let Answer::Scan { objects, next: None, .. } = store.read(group, names) else { panic!("a scan of everything") };
    let fetch = |(object, _): (ObjectId, _)| {
        let fetched = store.read(group, all(&object));
        (object, fetched)
    };
    objects.into_iter().map(fetch).collect()
}

/// Whether a replica that has applied @entry holds @object whole, whatever
/// it held before.
fn makes(entry: &Entry, object: &ObjectId) -> bool {
    let whole = matches!(entry.action, Action::Put | Action::Delete { .. });
    whole && entry.name == object.name && entry.action.kind() == object.kind
}

/// The objects that a replica lists as missing.
fn missing(store: &Model, group: GroupId) -> Vec<ObjectId> {
    let all = Request::Missing { from: NameHash(0), limit: u32::MAX };
    let Answer::Missing(names, None) = store.read(group, all) else { panic!("all that is missing") };
    names
}

fn newest(w: &World<Party>) -> &Map {
    let maps = w.machines().filter_map(|(_, party)| Some(party.host()?.node.authority().map()));
    maps.max_by_key(|map| map.epoch()).expect("a node that is up")
}

/// Whether every group is led by its primary, and that is not to let it
/// go.
fn led(w: &World<Party>) -> bool {
    let map = newest(w);
    map.groups().iter().all(|(id, g)| {
        let keeps = |node: NodeId| {
            let host = w.machine(node).and_then(Party::host)?;
            let replica = host.node.group(*id)?;
            Some(replica.leads(w.local(node), host.node.authority().lease()) && !replica.config().leave)
        };
        g.primary().is_some_and(|primary| keeps(primary) == Some(true))
    })
}

struct Seen {
    primary: Option<NodeId>,
    in_sync: Vec<NodeId>,
    /// The local copies of each replica.
    copies:  BTreeMap<NodeId, u8>,
}

/// What the entries that a group has committed make.
struct Made {
    /// A store that has applied them all,
    store: Model,
    /// and each object as it was after every entry on it.
    was:   BTreeMap<ObjectId, Vec<(u64, Content)>>,
}

/// What was looked at of a replica.
#[derive(Default)]
struct Held {
    /// The start of its node,
    born:    u64,
    /// how far its log was found to be what was committed,
    log:     u64,
    /// and what it had applied, how far a backfill had come and what it
    /// listed as missing when its objects were held against that.
    objects: Option<(u64, Option<NameHash>, Vec<ObjectId>)>,
}

/// An entry of a log: where it is, and whose.
type Part = (u64, Epoch, RequestId);

/// A blob that a fault took from a replica: at which event, and the changes
/// of part of it that the replica held by then.
struct Took {
    at:    u64,
    parts: BTreeSet<RequestId>,
}

/// What must hold at every moment.
#[derive(Default)]
pub struct Checker {
    /// How many events there were: the time of the history.
    events:      u64,
    pub history: History,
    /// Every group as it was in each of its epochs that a node's map has
    /// shown.
    groups:      BTreeMap<GroupId, BTreeMap<Epoch, Seen>>,
    /// Of each client, how many outcomes are read, how many of its
    /// operations have none yet, and the epoch of its map.
    read:        BTreeMap<u64, usize>,
    open:        BTreeMap<u64, usize>,
    maps:        BTreeMap<u64, Option<Epoch>>,
    made:        BTreeMap<GroupId, Made>,
    /// The nodes that had themselves as the primary of each group when the
    /// last event was checked.
    primaries:   BTreeMap<GroupId, BTreeSet<NodeId>>,
    held:        BTreeMap<(NodeId, GroupId), Held>,
    /// Of each replica, where its log began and whether it was being
    /// backfilled.
    began:       BTreeMap<(NodeId, GroupId), (u64, bool)>,
    /// The epoch of its node's map when a replica was last seen to be
    /// dropped.
    gone:        BTreeMap<(NodeId, GroupId), Epoch>,
    /// What the faults took from each replica and it has not got back.
    took:        BTreeMap<(NodeId, GroupId), BTreeMap<ObjectId, Took>>,
    /// At which event each replica last came to hold an object by a piece
    /// of another.
    fetched:     BTreeMap<(NodeId, GroupId), BTreeMap<ObjectId, u64>>,
    /// Every object that a fault took from a replica.
    damaged:     BTreeSet<ObjectId>,
    /// The changes of part of a blob that each replica was seen to hold
    /// beyond its commit point.
    parts:       BTreeMap<(NodeId, GroupId), BTreeSet<Part>>,
    out:         Outcome,
}

impl Checker {
    pub fn check(&mut self, w: &World<Party>) {
        self.events += 1;
        self.out.events += 1;
        for (id, party) in w.machines() {
            match party {
                Party::User(user) => self.outcomes(w, id, user),
                Party::Host(host) => self.shown(id, host.node.authority().map()),
            }
        }

        // What a replica has got back, a fault that comes later takes anew
        self.took.retain(|(id, group), took| {
            let store = store(w, *id);
            let lacks = store.groups().find(|held| held == group).map_or_else(Vec::new, |group| missing(store, group));
            took.retain(|object, _| lacks.contains(object));
            !took.is_empty()
        });
        let hosts = || w.machines().filter_map(|(id, party)| Some((id, party.host()?)));
        for (id, host) in hosts() {
            let replicas = self.groups.keys().filter_map(|group| host.node.group(*group));
            let fetching: usize = replicas.map(Group::fetching).sum();
            assert!(fetching <= FETCHES, "4.3: the replicas of {id:?} fetch {fetching} objects at one time");
        }
        for group in self.groups.keys().copied().collect::<Vec<_>>() {
            // A commit point is its primary's before it is another replica's.
            // One whose authority has no other voter may have released the
            // group by the end of the event in which it committed
            let was = self.primaries.remove(&group).unwrap_or_default();
            let mut primaries = BTreeSet::new();
            for (id, host) in hosts() {
                let Some(replica) = host.node.group(group) else { continue };
                if replica.config().primary.is_some_and(|named| named.node == id) {
                    primaries.insert(id);
                } else if !was.contains(&id) {
                    continue;
                }
                self.committed(w, group, host, replica);
            }
            self.primaries.insert(group, primaries);
            let mut leads = None;
            for (id, host) in hosts() {
                let Some(replica) = host.node.group(group) else {
                    // One that is made in its place begins anew
                    let dropped = !host.store.groups().any(|held| held == group);
                    if dropped && self.began.remove(&(id, group)).is_some() {
                        self.gone.insert((id, group), host.node.authority().map().epoch());
                        self.held.remove(&(id, group));
                        self.parts.remove(&(id, group));
                        self.out.dropped += 1;
                    }
                    continue;
                };
                self.replica(w, id, group, host, replica);
                if replica.leads(w.local(id), host.node.authority().lease()) {
                    if let Some(other) = leads.replace(id) {
                        panic!("I1: {other:?} and {id:?} lead {group:?}");
                    }
                    self.out.led += 1;
                }
            }
            // A member whose store has yet to make the replica has nothing
            let (_, seen) = self.groups[&group].last_key_value().expect("an epoch of the group");
            for member in &seen.in_sync {
                let store = store(w, *member);
                if !store.groups().any(|held| held == group) {
                    continue;
                }
                let took = self.took.get(&(*member, group));
                let mut lacks = missing(store, group);
                lacks.retain(|object| !took.is_some_and(|took| took.contains_key(object)));
                assert!(lacks.is_empty(), "4.1: {member:?}, in sync in {group:?}, is missing {lacks:?} by no fault");
                let Answer::Loaded(loaded) = store.read(group, Request::Load) else { panic!("no replica") };
                assert!(loaded.cursor.is_none(), "I14: {member:?} is in sync in {group:?}, and is being backfilled");
                let (has, keeps) = (seen.copies[member], store.copies(group));
                assert!(keeps >= has, "5: the map has {has} copies of {group:?} on {member:?}, which keeps {keeps}");
            }
        }
    }

    /// The groups as the map of @id has them. Of one epoch, a group is the
    /// same to every node.
    fn shown(&mut self, id: NodeId, map: &Map) {
        assert!(map.epoch().0 < EPOCHS, "the map does not come to rest: {id:?} has it at {:?}", map.epoch());
        for (group, g) in map.groups() {
            let seen = self.groups.entry(*group).or_default();
            if let Some(was) = seen.get(&g.epoch) {
                let same = was.primary == g.primary() && g.in_sync().eq(was.in_sync.iter().copied());
                assert!(same, "{id:?} has {group:?} of {:?} as no node had it before", g.epoch);
            } else {
                let (in_sync, min) = (g.in_sync().collect::<Vec<_>>(), map.pools()[&group.pool].policy.min as usize);
                assert!(in_sync.len() >= min, "I16: {group:?} has {in_sync:?} in sync, and its pool asks for {min}");
                let copies = g.replicas.iter().map(|(node, r)| (*node, r.copies)).collect();
                seen.insert(g.epoch, Seen { primary: g.primary(), in_sync, copies });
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
                client::Outcome::Unfound => {
                    let lost = self.damaged.contains(&asked.op.object());
                    assert!(lost, "4.6: {request:?}, {:?}, is unfound, and no fault took its object", asked.op);
                    self.out.unfound += 1;
                    Some(false)
                }
            };
            let large = !limits().allow(&asked.op);
            assert!(refused.is_none_or(|refused| refused == large), "{request:?}, {:?}, is {outcome:?}", asked.op);
            asked.done = Some((self.events, outcome.clone()));
            *self.open.get_mut(&client).expect("a client that asked") -= 1;
        }
        *read = user.client.done.len();
    }

    /// The entries that a primary has committed since the last event.
    fn committed(&mut self, w: &World<Party>, group: GroupId, host: &Host, replica: &Group) {
        let History { asked, logs } = &mut self.history;
        let log = logs.entry(group).or_default();
        let (have, commit) = (log.len() as u64, replica.commit());
        // A primary that starts may know of fewer than the one before it
        if commit <= have {
            return;
        }
        // It has them yet: a replica trims what its store has answered to be
        // applied, which is an event later at the least
        let new = Request::ReadLog { after: have, upto: commit, payloads: false };
        let Answer::Log(new) = host.store.read(group, new) else { panic!("no log") };
        assert_eq!(new.len() as u64, commit - have, "{group:?} is committed beyond its primary's log");

        let (config, pools) = (replica.config(), host.node.authority().map().pools());
        let members: Vec<NodeId> =
            config.replicas.iter().filter(|(_, (role, _))| *role == Role::InSync).map(|(id, _)| *id).collect();
        let min = pools[&group.pool].policy.min as usize;
        assert!(members.len() >= min, "3.5: {group:?} commits with {members:?} in sync, and its pool asks for {min}");
        let made = self.made.entry(group).or_insert_with(|| {
            let mut store = Model::default();
            store.request(group, Request::Create { key: pools[&group.pool].key, copies: 1 });
            Made { store, was: BTreeMap::new() }
        });
        for (seq, (entry, _)) in (have + 1..).zip(new) {
            let op = &asked.get(&entry.request).unwrap_or_else(|| panic!("nobody asked for {entry:?}")).op;
            let bytes = history::bytes(op, &entry);
            let one = Request::ReadLog { after: seq - 1, upto: seq, payloads: true };
            // A member that the map has taken from the group since has
            // dropped what it held, and may be a replica of the group anew
            let has = |member: &&NodeId| self.gone.get(&(**member, group)).is_none_or(|gone| *gone <= config.epoch);
            for member in members.iter().filter(has) {
                let store = store(w, *member);
                // What its log does not reach it does not hold
                let (end, applied) = match store.read_durable(group, Request::Load) {
                    Some(Answer::Loaded(loaded)) => (loaded.end, loaded.applied),
                    _ => (0, 0),
                };
                let held = (end >= seq).then(|| store.read_durable(group, one.clone())).flatten();
                // The bytes of what it has applied are in the object: a node
                // that was stopped may commit and apply before this looks
                let whole = Some(Answer::Log(vec![(entry.clone(), bytes.clone().filter(|_| applied < seq))]));
                assert_eq!(held, whole, "I12: entry {seq} of {group:?} is committed, and {member:?} holds this of it");
            }
            history::apply(asked, &mut made.store, group, seq, &entry);
            let object = entry.object();
            let fetched = made.store.read(group, all(&object));
            let Answer::Fetched(Ok((_, piece))) = fetched else { panic!("{object:?} is {fetched:?}") };
            made.was.entry(object).or_default().push((seq, piece.content));
            log.push((entry, self.events));
        }
    }

    fn replica(&mut self, w: &World<Party>, id: NodeId, group: GroupId, host: &Host, replica: &Group) {
        let log = self.history.logs.get(&group).map_or(&[][..], |log| &log[..]);
        let commit = replica.commit();
        assert!(commit <= log.len() as u64, "I3: {id:?} has {group:?} committed up to {commit}, beyond any primary");
        let Answer::Loaded(loaded) = host.store.read(group, Request::Load) else { panic!("no replica") };
        assert!(loaded.applied <= commit, "I4: {id:?} has applied {group:?} up to {}, beyond {commit}", loaded.applied);
        let is = (loaded.base, loaded.cursor.is_some());
        let was = self.began.insert((id, group), is).unwrap_or_default();
        self.out.backfilled += (is.1 && !was.1) as usize;
        self.out.trims += (is.0 > was.0 && is.1 == was.1) as usize;

        let held = self.held.entry((id, group)).or_default();
        if held.born != host.born {
            *held = Held { born: host.born, ..Held::default() };
        }
        assert!(held.log <= commit, "{id:?} had {group:?} committed up to {}, and has it up to {commit}", held.log);
        // What it has trimmed, or began its log after, it does not show
        let from = held.log.max(loaded.base);
        if from < commit {
            let new = Request::ReadLog { after: from, upto: commit, payloads: false };
            let Answer::Log(new) = host.store.read(group, new) else { panic!("no log") };
            let committed = &log[from as usize..commit as usize];
            assert!(
                new.iter().map(|(entry, _)| entry).eq(committed.iter().map(|(entry, _)| entry)),
                "I3: {id:?} has other entries of {group:?} after {from} than were committed: {new:?}"
            );
        }
        held.log = commit;

        // G9, of a member in sync: what it holds beyond its commit point it
        // took from an append, or wrote as the primary. A replica that is
        // behind may take what an entry that it has yet to apply leaves it
        // unable to carry out: it counts for no commit (I12, I14)
        let lacks = missing(&host.store, group);
        let counts = replica.config().replicas.get(&id).is_some_and(|(role, _)| *role == Role::InSync);
        let after = commit.max(loaded.base);
        let tail = Request::ReadLog { after, upto: loaded.end.max(after), payloads: false };
        let Answer::Log(tail) = host.store.read(group, tail) else { panic!("no log") };
        let (took, seen) = (self.took.get(&(id, group)), self.parts.entry((id, group)).or_default());
        let follows = replica.config().primary.is_none_or(|named| named.node != id);
        let (mut parts, mut void) = (BTreeSet::new(), Vec::new());
        for (seq, (entry, _)) in (after + 1..).zip(tail) {
            // A node that has started again knows its commit point no more
            let committed = log.get(seq as usize - 1).is_some_and(|(committed, _)| *committed == entry);
            if committed || !matches!(entry.action, Action::Write { .. }) {
                continue;
            }
            let blob = ObjectId { kind: object::Kind::Blob, name: entry.name.clone() };
            let part = (seq, entry.epoch, entry.request);
            if counts && !seen.contains(&part) && lacks.contains(&blob) {
                // It lost the blob with the entry in its log; or it has found
                // that no replica holds the blob, which is not waited for
                // (4.6)
                let took = took.and_then(|took| took.get(&blob));
                let since = took.is_some_and(|took| took.parts.contains(&entry.request));
                let unfound = follows && replica.unfound().contains(&blob);
                assert!(since || unfound, "G9: {id:?} has taken entry {seq} of {group:?}, and is missing {blob:?}");
                void.extend((!since).then_some((seq, blob)));
            }
            parts.insert(part);
        }
        *seen = parts;
        // 4.6: what it took as unfound no other member in sync holds, but for
        // what an entry that it holds before puts or deletes. The word of
        // the others is of a moment: one of them may have got the blob as a
        // piece since this replica lost it
        for (seq, blob) in void {
            let from = loaded.applied.max(loaded.base);
            let before = Request::ReadLog { after: from, upto: (seq - 1).max(from), payloads: false };
            let Answer::Log(before) = host.store.read(group, before) else { panic!("no log") };
            let lost = took.and_then(|took| took.get(&blob)).map(|took| took.at);
            let fetched = |member: &NodeId| self.fetched.get(&(*member, group)).and_then(|fetched| fetched.get(&blob));
            let since = |member: &NodeId| lost.is_some_and(|lost| fetched(member).is_some_and(|at| *at > lost));
            let members = replica.config().replicas.iter().filter(|(_, (role, _))| *role == Role::InSync);
            let holds = |member: &NodeId| *member != id && !missing(store(w, *member), group).contains(&blob);
            let holders = members.map(|(member, _)| *member).filter(holds);
            let (stale, holders): (Vec<NodeId>, Vec<NodeId>) = holders.partition(since);
            let void = before.iter().any(|(entry, _)| makes(entry, &blob)) || holders.is_empty();
            assert!(void, "4.6: {id:?} took entry {seq} of {group:?} with {blob:?} unfound, which {holders:?} hold");
            self.out.stale += !stale.is_empty() as usize;
        }

        let now = Some((loaded.applied, loaded.cursor, lacks));
        if held.objects == now {
            return;
        }
        let (applied, cursor, lacks) = now.as_ref().expect("what it is now");
        if let Some((was, _, lacked)) = &held.objects {
            for object in lacked.iter().filter(|object| !lacks.contains(object)) {
                self.out.mended += 1;
                let new = log.get(*was as usize..*applied as usize).unwrap_or_default();
                if !new.iter().any(|(entry, _)| makes(entry, object)) {
                    self.fetched.entry((id, group)).or_default().insert(object.clone(), self.events);
                }
            }
        }
        let whole = |(object, fetched): &(ObjectId, Answer)| match fetched {
            Answer::Fetched(Ok((_, piece))) => Some((object.clone(), piece.content.clone())),
            _ => None,
        };
        let holds: BTreeMap<ObjectId, Content> = objects(&host.store, group).iter().filter_map(whole).collect();
        // What a backfill has yet to reach is missing, and is not listed
        let key = host.node.authority().map().pools()[&group.pool].key;
        let reached = |object: &ObjectId| cursor.is_none_or(|cursor| object.hash(&key) < cursor);
        let was = |(object, was): (&ObjectId, &Vec<(u64, Content)>)| {
            let (_, content) = was[..was.partition_point(|(seq, _)| seq <= applied)].last()?;
            let is = !matches!(content, Content::Blob(None) | Content::Map(None));
            (is && !lacks.contains(object) && reached(object)).then(|| (object.clone(), content.clone()))
        };
        let made = self.made.get(&group).into_iter().flat_map(|made| &made.was);
        let made: BTreeMap<ObjectId, Content> = made.filter_map(was).collect();
        assert_eq!(holds, made, "I8: what {id:?} holds of {group:?} with {applied} entries applied, but for {lacks:?}");
        held.objects = now;
    }

    /// A fault has taken @object from the replica of @group on @id.
    fn lost(&mut self, w: &World<Party>, id: NodeId, group: GroupId, object: ObjectId) {
        w.note(|| format!("{}: a fault takes {object:?} of {group:?}", id.0));
        self.damaged.insert(object.clone());
        self.out.damaged += 1;
        // The node may have dropped the replica in the step that told it
        let store = store(w, id);
        if !store.groups().any(|held| held == group) {
            return;
        }
        let Answer::Loaded(loaded) = store.read(group, Request::Load) else { panic!("no replica") };
        let after = loaded.applied.max(loaded.base);
        let tail = Request::ReadLog { after, upto: loaded.end.max(after), payloads: false };
        let Answer::Log(tail) = store.read(group, tail) else { panic!("no log") };
        let part = |entry: &Entry| matches!(entry.action, Action::Write { .. }) && entry.name == object.name;
        let parts = tail.into_iter().filter(|(entry, _)| part(entry)).map(|(entry, _)| entry.request).collect();
        self.took.entry((id, group)).or_default().insert(object, Took { at: self.events, parts });
    }

    /// How many operations of this client have no outcome yet.
    fn open(&self, w: &World<Party>, user: NodeId) -> usize {
        let client = w.machine(user).and_then(Party::user).map(|user| user.client.id());
        client.and_then(|client| self.open.get(&client)).copied().unwrap_or(0)
    }

    fn idle(&self, w: &World<Party>, users: &[NodeId]) -> bool {
        users.iter().all(|user| self.open(w, *user) == 0)
    }

    /// Every node is up and at work, the map has its start, and it has its
    /// lease and a replica of each group that it is to have.
    fn healthy(&self, w: &World<Party>, hosts: &[NodeId]) -> bool {
        hosts.iter().all(|id| {
            let Some(host) = w.machine(*id).and_then(Party::host) else { return false };
            let (authority, now) = (host.node.authority(), w.local(*id));
            let runs = |group: &GroupId| {
                let mine = |g: &map::Group| g.replicas.contains_key(id);
                authority.map().groups().get(group).is_some_and(|g| !mine(g) || host.node.group(*group).is_some())
            };
            let works = !w.is_paused(*id) && host.stalled <= now;
            works && authority.registered() && authority.holds_lease(now) && self.groups.keys().all(runs)
        })
    }

    /// Whether every member in sync has the entries that were committed and
    /// no others, and has applied them.
    fn level(&self, w: &World<Party>) -> bool {
        newest(w).groups().iter().all(|(id, g)| {
            let committed = self.history.logs.get(id).map_or(0, Vec::len) as u64;
            g.in_sync().all(|member| {
                let Answer::Loaded(loaded) = store(w, member).read(*id, Request::Load) else { panic!("no replica") };
                (loaded.end, loaded.applied) == (committed, committed)
            })
        })
    }

    /// Once it is quiet, every member in sync holds what the committed
    /// entries make, and nothing else.
    fn settled(&self, w: &World<Party>) {
        assert!(self.level(w), "a member in sync is not level with what was committed, once it is quiet");
        for (id, g) in newest(w).groups() {
            let made = self.made.get(id).map_or_else(Vec::new, |made| objects(&made.store, *id));
            for member in g.in_sync() {
                assert_eq!(objects(store(w, member), *id), made, "I8: what {member:?} holds of {id:?}");
            }
        }
    }
}

/// The group that the blob @name of @pool is in.
fn group_of(w: &World<Party>, pool: PoolId, name: &Bytes) -> GroupId {
    let of = &newest(w).pools()[&pool];
    let blob = ObjectId { kind: object::Kind::Blob, name: name.clone() };
    GroupId { pool, index: blob.hash(&of.key).group(of.groups) }
}

/// A fault of the disks of a store that runs. The node hears what it took
/// before it asks its store for anything else, as store.md asks of a shell
/// (the seam, 6), and the checker hears it too.
fn damage(w: &mut World<Party>, check: &mut Checker, id: NodeId, fault: impl FnOnce(&mut Model)) {
    let lists = |store: &Model| -> BTreeSet<(GroupId, ObjectId)> {
        store.groups().flat_map(|group| missing(store, group).into_iter().map(move |object| (group, object))).collect()
    };
    let took = w.with(id, |party, now| {
        let Party::Host(host) = party else { panic!("no node") };
        let before = lists(&host.store);
        fault(&mut host.store);
        // An entry that the node applies when it hears of this may make
        // whole again what the fault took
        let took: Vec<_> = lists(&host.store).difference(&before).cloned().collect();
        host.told(now);
        host.serve(now);
        took
    });
    for (group, object) in took.unwrap_or_default() {
        check.lost(w, id, group, object);
    }
    // What the store has made durable with it, the node may have committed
    check.check(w);
}

/// Something goes wrong with the disks of the store @id, which runs: one of
/// them dies, but not its last; an empty one takes the place of one of
/// @dead; or a blob meets a media error.
fn decay(w: &mut World<Party>, check: &mut Checker, rng: &mut Rng, id: NodeId, pool: PoolId, dead: &mut Vec<u8>) {
    let works = host(w, id).store.disks();
    match rng.below(4) {
        0 if works.count_ones() > 1 => {
            let which = rng.below(works.count_ones() as u64) as usize;
            let disk = (0..8).filter(|disk| works & (1 << disk) != 0).nth(which).expect("a disk that works");
            damage(w, check, id, |store| store.fail(disk));
            dead.push(disk);
        }
        1 => {
            if let Some(disk) = dead.pop() {
                damage(w, check, id, |store| store.replace(disk));
            }
        }
        _ => {
            let name = Bytes(format!("o{}", rng.below(6)).into_bytes());
            let group = group_of(w, pool, &name);
            if host(w, id).store.groups().any(|held| held == group) {
                damage(w, check, id, |store| store.lose(group, name));
            }
        }
    }
}

/// 4.6: the objects that the members in sync of their groups are missing,
/// once each is missing only what all of them are: what none of them holds
/// no fetch brings back.
fn unfound(w: &World<Party>) -> Option<Vec<ObjectId>> {
    let mut unfound = Vec::new();
    for (id, g) in newest(w).groups() {
        let mut lists = g.in_sync().map(|member| missing(store(w, member), *id));
        let first = lists.next()?;
        if lists.any(|list| list != first) {
            return None;
        }
        unfound.extend(first);
    }
    Some(unfound)
}

/// 5: whether the groups are where placement has them, as far as the stores
/// go that may be named for them, and nothing is left to do for that.
fn placed(w: &World<Party>) -> bool {
    let (map, none) = (newest(w), BTreeSet::new());
    let targets = placement::targets(map);
    let rests = |id: GroupId, g: &map::Group| g.primary().is_some() && undone(map, id, &none).is_none();
    let aimed = |id: &GroupId, g: &map::Group| {
        targets.get(id).is_some_and(|(target, home)| (target, *home) == (&g.target, g.home))
    };
    map.groups().iter().all(|(id, g)| aimed(id, g) && rests(*id, g))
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

fn change(w: &mut World<Party>, via: NodeId, change: Change) {
    w.with(via, |party, now| {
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

/// What a write may expect of an object, or of a key of a map: that it is
/// there, that it is not, or that it is as @version finds it after one of
/// the entries on the object, the last of them more often than not.
fn expect(rng: &mut Rng, check: &Checker, object: &ObjectId, version: impl Fn(&Content) -> Option<Version>) -> Expect {
    let was = check.made.values().find_map(|made| made.was.get(object)).map_or(&[][..], |was| &was[..]);
    match (rng.below(4), was) {
        (0, _) => Expect::Absent,
        (1, _) | (_, []) => Expect::Present,
        (_, was) => {
            let at = if rng.chance(2, 3) { was.len() - 1 } else { rng.below(was.len() as u64) as usize };
            version(&was[at].1).map_or(Expect::Absent, |version| Expect::At { version })
        }
    }
}

/// An operation on one of a few objects, so that they meet. One write in
/// three expects something of its object, and one batch in two of a key or
/// two.
fn op(rng: &mut Rng, check: &Checker) -> Op {
    let name = Bytes(format!("o{}", rng.below(6)).into_bytes());
    let key = |rng: &mut Rng| Bytes(vec![b'k', b'0' + rng.below(5) as u8]);
    let kind = [object::Kind::Blob, object::Kind::Map][rng.below(2) as usize];
    let whole = |content: &Content| match content {
        Content::Blob(blob) => blob.as_ref().map(|(version, _)| *version),
        Content::Map(map) => map.as_ref().map(|(version, _)| *version),
    };
    let of = |rng: &mut Rng, kind| {
        rng.chance(1, 3).then(|| expect(rng, check, &ObjectId { kind, name: name.clone() }, whole))
    };
    match rng.below(20) {
        // One put in twelve is larger than a node takes
        0..5 if rng.chance(1, 12) => Op::Put { name, data: bytes(rng, PAYLOAD + 1, PAYLOAD + 4), expect: None },
        0..5 => {
            let expect = of(rng, object::Kind::Blob);
            Op::Put { name, data: bytes(rng, 0, PAYLOAD), expect }
        }
        5..8 => {
            let expect = of(rng, object::Kind::Blob);
            Op::Write { name, at: rng.below(12), data: bytes(rng, 0, 8), expect }
        }
        8 => {
            let expect = of(rng, kind);
            Op::Delete { object: ObjectId { kind, name }, expect }
        }
        9..12 => {
            let set = |rng: &mut Rng| (key(rng), rng.chance(2, 3).then(|| bytes(rng, 0, 4)));
            let batch = (0..rng.range(1, 3)).map(|_| set(rng)).collect();
            let map = ObjectId { kind: object::Kind::Map, name: name.clone() };
            let of_key = |rng: &mut Rng| {
                let key = key(rng);
                let version = |content: &Content| match content {
                    Content::Map(Some((_, keys))) => keys.get(&key).map(|(version, _)| *version),
                    _ => None,
                };
                let expect = expect(rng, check, &map, version);
                (key, expect)
            };
            let keys = (0..if rng.chance(1, 2) { rng.range(1, 3) } else { 0 }).map(|_| of_key(rng)).collect();
            let expect = of(rng, object::Kind::Map);
            Op::Batch { name, batch, expect, keys }
        }
        12..16 => Op::Read { name, at: rng.below(8), len: rng.below(32) },
        16 => Op::Stat { object: ObjectId { kind, name } },
        17..19 => Op::Get { name, keys: (0..rng.range(1, 3)).map(|_| key(rng)).collect() },
        _ => Op::Scan { name, from: key(rng), to: rng.chance(1, 2).then(|| key(rng)), limit: rng.range(1, 4) as u32 },
    }
}

fn uuid(number: u32) -> Uuid {
    Uuid([number as u8; 16])
}

fn about(number: u32) -> About {
    About {
        name: format!("node{number}"),
        rack: format!("rack{number}"),
        addrs: Vec::new(),
        capacity: 1 << 40,
        max_copies: disks(number),
    }
}

/// How many disks the store of node @number has: the first and the third
/// two, so that either keeps both copies of a pool of two by itself.
fn disks(number: u32) -> u8 {
    1 + (number % 2) as u8
}

/// The node @number starts, on what @via gives it, if the map of @via has
/// it.
fn admit(w: &mut World<Party>, via: NodeId, number: u32, patient: u32, drift: i64) -> Option<NodeId> {
    let authority = w.machine(via).and_then(Party::host)?.node.authority();
    let id = authority.map().node_of(uuid(number))?;
    let (snap, map) = authority.snapshot();
    let ops = Authority::joined(uuid(number), &snap, &map).expect("a member's snapshot, with the node that joins");
    w.add_on(id, Records::new(), disk(ops, patient, disks(number)), drift);
    w.start(id);
    Some(id)
}

/// The operator has the node @number join, while nothing goes wrong: the
/// map has it, it starts, and it is up.
fn join(w: &mut World<Party>, check: &mut Checker, number: u32, kind: Kind, patient: u32, drift: i64) -> NodeId {
    let first = NodeId(1);
    change(w, first, Change::Join { uuid: uuid(number), kind, about: about(number) });
    let map = |w: &World<Party>| host(w, first).node.authority().map().clone();
    wait(w, check, "a node has not joined", |w, _| map(w).node_of(uuid(number)).is_some());
    let id = admit(w, first, number, patient, drift).expect("a node of the map");
    wait(w, check, "a node is not up", |w, _| map(w).nodes()[&id].up);
    id
}

struct Cluster {
    w:       World<Party>,
    check:   Checker,
    /// The nodes, but for those that have gone for good.
    hosts:   Vec<NodeId>,
    users:   Vec<NodeId>,
    pool:    PoolId,
    /// How often the most patient client tries.
    patient: u32,
    /// The disks that have died, and that no empty one has replaced.
    dead:    BTreeMap<NodeId, Vec<u8>>,
}

impl Cluster {
    /// @stores stores, with a witness or not, a pool of two groups that
    /// wants @copies and asks for @min of them in sync, on the first stores,
    /// and three clients, each with how often it tries.
    fn new(rng: &mut Rng, seed: u64, stores: u32, witness: bool, (copies, min): (u8, u8), tries: [u32; 3]) -> Cluster {
        let mut w = World::<Party>::new(rng.u64());
        let mut check = Checker::default();
        (check.out.stores, check.out.witnesses) = (stores, witness as u32);
        let mut clocks = Rng::new(rng.u64());
        let mut drift = || clocks.range(0, 100_000) as i64 - 50_000;

        let patient = tries.into_iter().max().expect("clients");
        let first = NodeId(1);
        let ops = Authority::bootstrap(Uuid([0xc1; 16]), seed, settings(), uuid(1), about(1));
        w.add_on(first, Records::new(), disk(ops.expect("settings for leases"), patient, disks(1)), drift());
        w.start(first);
        wait(&mut w, &mut check, "the first node has no lease", |w, _| {
            host(w, first).node.authority().holds_lease(w.local(first))
        });
        let mut hosts = vec![first];
        for number in 2..=stores + witness as u32 {
            let kind = if number <= stores { Kind::Store } else { Kind::Witness };
            hosts.push(join(&mut w, &mut check, number, kind, patient, drift()));
        }

        // Two groups, led by the first store, or by the first two of three
        let replicas: BTreeMap<NodeId, u8> = (1..=stores.min(copies as u32)).map(|id| (NodeId(id), 1)).collect();
        let second = if stores == 3 && replicas.len() > 1 && rng.chance(1, 2) { NodeId(2) } else { first };
        let groups = vec![(replicas.clone(), first), (replicas, second)];
        let policy = Policy { copies, min, apart: Apart::Host };
        let key = HashKey(std::array::from_fn(|_| rng.below(256) as u8));
        change(&mut w, first, Change::CreatePool { name: "pool".into(), key, policy, groups });
        wait(&mut w, &mut check, "no pool", |w, check| check.groups.len() == 2 && check.healthy(w, &hosts));
        let pool = *newest(&w).pools().keys().next().expect("the pool");

        let users: Vec<NodeId> = (1001..=1003).map(NodeId).collect();
        for (user, tries) in users.iter().zip(tries) {
            w.add_on(*user, Records::new(), Disk::Seeds(hosts.clone(), tries), drift());
            w.start(*user);
        }
        Cluster { w, check, hosts, users, pool, patient, dead: BTreeMap::new() }
    }

    fn load(&mut self, rng: &mut Rng, nanos: u64) {
        let Cluster { w, check, users, pool, .. } = self;
        let end = w.now() + nanos;
        while w.now() < end {
            let until = w.now() + rng.range(2 * MS, 40 * MS);
            w.run_until(until, |w| check.check(w));
            let user = users[rng.below(users.len() as u64) as usize];
            if check.open(w, user) < 4 {
                let op = op(rng, check);
                ask(w, check, user, *pool, op);
            }
        }
    }

    /// The clients ask for operations until @done, which it is within a
    /// minute.
    fn load_until(&mut self, rng: &mut Rng, what: &str, done: impl Fn(&World<Party>) -> bool) {
        for _ in 0..600 {
            if done(&self.w) {
                return;
            }
            self.load(rng, 100 * MS);
        }
        panic!("{what}: not after a minute");
    }

    /// One more store joins, under load, and the groups come to be where
    /// placement has them with it.
    fn grow(&mut self, rng: &mut Rng) {
        let (first, number) = (NodeId(1), self.hosts.len() as u32 + 1);
        change(&mut self.w, first, Change::Join { uuid: uuid(number), kind: Kind::Store, about: about(number) });
        let map = |w: &World<Party>| host(w, first).node.authority().map().clone();
        self.load_until(rng, "a node has not joined", |w| map(w).node_of(uuid(number)).is_some());
        let drift = rng.range(0, 100_000) as i64 - 50_000;
        let id = admit(&mut self.w, first, number, self.patient, drift).expect("a node of the map");
        self.hosts.push(id);
        self.check.out.stores += 1;
        self.load_until(rng, "a group is not where it is to be", |w| map(w).nodes()[&id].up && placed(w));
    }

    /// The operator has a store drained, stops it for good once it keeps
    /// nothing and has no vote, and takes it out of the map.
    fn leave(&mut self, rng: &mut Rng, id: NodeId) {
        let first = NodeId(1);
        change(&mut self.w, first, Change::State { node: id, state: StoreState::Draining });
        // 2.4: not before the map has it so. A vote that is on its way to a
        // store which is stopped for good is one that the voters wait for
        self.load_until(rng, "a store that drains keeps a replica, or has a vote", |w| {
            let (map, kept) = (newest(w), store(w, id).groups().count());
            let node = &map.nodes()[&id];
            let drained = node.state == StoreState::Draining && !map.serves(id) && kept == 0;
            drained && !node.votes && placed(w)
        });
        self.w.crash(id);
        self.hosts.retain(|host| *host != id);
        for _ in 0..600 {
            if !newest(&self.w).nodes().contains_key(&id) {
                return;
            }
            change(&mut self.w, first, Change::Remove { node: id });
            self.load(rng, 100 * MS);
        }
        panic!("{id:?} is not out of the map after a minute: {:?}", newest(&self.w).nodes()[&id]);
    }

    /// Every group has @replicas replicas, all in sync, with the copies
    /// that its pool wants between them, and no store keeps two more than
    /// another, or leads two groups more.
    fn spread(&self, replicas: usize) {
        let map = newest(&self.w);
        let mut kept: BTreeMap<NodeId, usize> = self.hosts.iter().map(|id| (*id, 0)).collect();
        let mut led = kept.clone();
        for (id, g) in map.groups() {
            let copies = map.pools()[&id.pool].policy.copies as u32;
            let whole = g.placed() && g.replicas.len() == replicas && g.copies(map.nodes()) == copies;
            assert!(whole, "{id:?} is not {copies} copies on {replicas} stores: {g:?}");
            g.replicas.keys().for_each(|node| *kept.get_mut(node).expect("a store that runs") += 1);
            *led.get_mut(&g.primary().expect("a primary")).expect("a store that runs") += 1;
        }
        let even = |of: &BTreeMap<NodeId, usize>| {
            of.values().max().zip(of.values().min()).is_some_and(|(most, least)| most - least <= 1)
        };
        assert!(even(&kept), "the stores keep {kept:?}");
        assert!(even(&led), "the stores lead {led:?}");
    }

    /// Whatever is asked now is done: of each client a write and then a
    /// read in either group, and a write that is too large.
    fn serves(&mut self, rng: &mut Rng) {
        let Cluster { w, check, users, pool, .. } = self;
        wait(w, check, "a group is not led", |w, _| led(w));
        let key = newest(w).pools()[pool].key;
        for read in [false, true] {
            let mut last = Vec::new();
            for (user, index) in users.iter().flat_map(|user| [(*user, 0), (*user, 1)]) {
                let name = (0..).map(|at| Bytes(format!("last{at}").into_bytes()));
                let of = |name: &Bytes| Op::Read { name: name.clone(), at: 0, len: 9 }.object().hash(&key).group(2);
                let name = name.take(1000).find(|name| of(name) == index).expect("a name in the group");
                let op = match read {
                    false => Op::Put { name, data: Bytes(format!("by {}", user.0).into_bytes()), expect: None },
                    true => Op::Read { name, at: 0, len: 9 },
                };
                last.extend(ask(w, check, user, *pool, op));
            }
            for user in users.iter() {
                let data = bytes(rng, PAYLOAD + 1, PAYLOAD + 2);
                let large = Op::Put { name: Bytes(b"large".to_vec()), data, expect: None };
                last.extend(ask(w, check, *user, *pool, large));
            }
            wait(w, check, "an operation has no outcome", |w, check| check.idle(w, users));
            for id in last {
                let done = &check.history.asked[&id].done;
                let given_up = matches!(done, Some((_, client::Outcome::GaveUp { .. })));
                assert!(!given_up, "{id:?} is {done:?}, once it is quiet");
            }
        }
    }

    /// The quiet end: nothing is very late or comes twice, every machine is
    /// up, and the operator has an empty disk for each that died: the map
    /// counts on the disks that a store joined with. What was asked comes
    /// to its outcome. A member in sync fetches what it is missing, and the
    /// most patient client deletes what none of them holds, as the operator
    /// of a cluster would that has nothing to bring it back from (4.6). Then
    /// nothing is asked, and the groups come to be where they are to be, with
    /// their replicas in sync: what only a write would bring about does not
    /// happen in a group that nobody writes to. Then every group does what is
    /// asked, and its replicas come to be level: a member may hold entries of
    /// a primary that is one no more until the next entry takes their place.
    fn quiet(mut self, rng: &mut Rng) -> Outcome {
        let Cluster { w, check, hosts, users, pool, dead, .. } = &mut self;
        w.net.twice = 0;
        w.net.delay.slow = 0;
        hosts.iter().chain(users.iter()).for_each(|id| w.start(*id));
        for (id, disks) in mem::take(dead) {
            disks.into_iter().for_each(|disk| damage(w, check, id, |store| store.replace(disk)));
        }
        // A member that kept its primary waiting through the faults is
        // taken out now, and not while the last operations are asked
        let rest = w.now() + 2 * SLOW.nanos();
        w.run_until(rest, |w| check.check(w));
        wait(w, check, "a node is not well, a group is not led, or an operation has no outcome", |w, check| {
            check.healthy(w, hosts) && led(w) && check.idle(w, users)
        });
        wait(w, check, "a member in sync is missing what another holds", |w, _| unfound(w).is_some());
        let lost = unfound(w).expect("what no member holds");
        let patient = *users.last().expect("a client");
        for object in &lost {
            ask(w, check, patient, *pool, Op::Delete { object: object.clone(), expect: None });
        }
        wait(w, check, "what no member holds is not deleted", |w, check| {
            check.idle(w, users) && unfound(w).is_some_and(|unfound| unfound.is_empty())
        });
        check.out.lost = lost.len();
        let whole = |w: &World<Party>| newest(w).groups().values().all(|g| g.in_sync().count() == g.replicas.len());
        wait(w, check, "a group is not where it is to be, with nothing asked of it", |w, _| placed(w));
        wait(w, check, "a replica is not in sync, with nothing asked of its group", |w, _| whole(w));
        self.serves(rng);

        let Cluster { mut w, mut check, hosts, .. } = self;
        wait(&mut w, &mut check, "a replica is not in sync", |w, _| whole(w));
        wait(&mut w, &mut check, "a store holds other replicas than the map gives it, or in other copies", |w, _| {
            let map = newest(w);
            hosts.iter().all(|id| {
                let given = map.groups().iter().filter_map(|(group, g)| Some((*group, g.replicas.get(id)?.copies)));
                let store = store(w, *id);
                store.groups().map(|group| (group, store.copies(group))).eq(given)
            })
        });
        wait(&mut w, &mut check, "the members in sync are not level", |w, check| check.level(w));
        check.settled(&w);
        let map = newest(&w);
        let checked = check.history.check(map.pools());
        let (mut out, asked) = (check.out, &check.history.asked);
        let count =
            |is: fn(&Option<(u64, client::Outcome)>) -> bool| asked.values().filter(|asked| is(&asked.done)).count();
        for epochs in check.groups.values() {
            let primaries: Vec<NodeId> = epochs.values().filter_map(|seen| seen.primary).collect();
            out.moved += primaries.windows(2).filter(|pair| pair[0] != pair[1]).count();
            let sizes: Vec<usize> = epochs.values().map(|seen| seen.in_sync.len()).collect();
            out.shrunk += sizes.windows(2).filter(|pair| pair[1] < pair[0]).count();
            out.promoted += sizes.windows(2).filter(|pair| pair[1] > pair[0]).count();
            let replicas: Vec<&BTreeMap<NodeId, u8>> = epochs.values().map(|seen| &seen.copies).collect();
            out.added += replicas.windows(2).filter(|pair| pair[1].len() > pair[0].len()).count();
            let more = |pair: &&[&BTreeMap<NodeId, u8>]| {
                pair[1].iter().any(|(node, copies)| pair[0].get(node).is_some_and(|was| was < copies))
            };
            out.raised += replicas.windows(2).filter(more).count();
        }
        out.parts = hosts.iter().map(|id| host(&w, *id).parts).sum();
        out.asked = asked.len();
        out.entries = check.history.logs.values().map(Vec::len).sum();
        out.written = checked.writes;
        out.refused = checked.refused;
        out.read = checked.reads;
        out.too_large = count(|done| matches!(done, Some((_, client::Outcome::TooLarge))));
        out.gave_up = count(|done| matches!(done, Some((_, client::Outcome::GaveUp { .. }))));
        out.unsent = count(|done| matches!(done, Some((_, client::Outcome::GaveUp { sent: false }))));
        out.unanswered = count(|done| done.is_none());
        out
    }
}

/// One run: a cluster is made, clients ask it for operations for twelve
/// seconds while things go wrong, and then it is quiet. The pool may want
/// fewer copies than there are stores, and the last store may join in the
/// midst of it.
pub fn run(seed: u64) -> Outcome {
    let mut rng = Rng::new(seed);
    let stores = rng.range(1, 3) as u32;
    let witness = stores == 2 || (stores == 3 && rng.chance(1, 2));
    let late = stores > 1 && witness && rng.chance(1, 2);
    let early = stores - late as u32;
    let copies = rng.range(1, stores as u64) as u8;
    let min = rng.range(1, early.min(copies as u32) as u64) as u8;
    let tries = if rng.chance(1, 2) { TRIES } else { HASTY };
    let mut c = Cluster::new(&mut rng, seed, early, witness, (copies, min), tries);
    let Cluster { w, check, hosts, users, pool, patient, dead } = &mut c;
    check.out.stores = stores;
    // When the operator asks for the store that joins, and when it last
    // did
    let mut joins = late.then(|| (w.now() + rng.range(0, 6 * SEC), 0));
    let drift = rng.range(0, 100_000) as i64 - 50_000;

    w.net.delay = Delay { from: MS / 5, to: [2, 10, 30][rng.below(3) as usize] * MS, slow: 40 };
    w.net.loss = [0, 50, 15][rng.below(3) as usize];
    w.net.twice = [0, 30][rng.below(2) as usize];
    let s = settings();
    let mut faults = Faults::new(w, vec![s.heartbeat, s.lease, s.wait(), ELECTION, ELECTION * 2, SLOW]);
    // The machines that are down, each with when it starts again by itself
    let mut down: BTreeMap<NodeId, Option<u64>> = BTreeMap::new();
    let end = w.now() + 12 * SEC;
    while w.now() < end {
        let until = w.now() + rng.range(2 * MS, 40 * MS);
        faults.run_until(w, |w| check.check(w), until);
        for id in hosts.iter().chain(users.iter()).copied() {
            match (w.is_up(id), down.get(&id).copied()) {
                (true, Some(_)) => {
                    down.remove(&id);
                }
                (false, Some(Some(at))) if at <= w.now() => {
                    w.start(id);
                    down.remove(&id);
                }
                (false, None) => {
                    let after = match rng.below(3) {
                        0 => Some(rng.range(0, 50 * MS)),
                        1 => Some(faults.span(&mut rng)),
                        _ => None,
                    };
                    down.insert(id, after.map(|after| w.now() + after));
                    check.out.stopped += 1;
                }
                _ => {}
            }
        }

        let user = users[rng.below(users.len() as u64) as usize];
        match rng.below(400) {
            0..14 => {
                let leads = |host: &Host| host.node.authority().raft().is_leader();
                let leader = hosts.iter().copied().find(|id| w.machine(*id).and_then(Party::host).is_some_and(leads));
                faults.strike(w, &mut rng, hosts, leader);
                check.out.strikes += 1;
            }
            14..16 => {
                let via = hosts[rng.below(hosts.len() as u64) as usize];
                let node = hosts[rng.below(hosts.len() as u64) as usize];
                let state = if rng.chance(1, 2) { StoreState::Draining } else { StoreState::In };
                if !w.is_paused(via) {
                    change(w, via, Change::State { node, state });
                }
            }
            16..18 if w.is_up(user) => {
                w.crash(user);
                down.insert(user, Some(w.now() + rng.range(0, 300 * MS)));
                check.out.crashes += 1;
            }
            18..21 => {
                let id = hosts[rng.below(hosts.len() as u64) as usize];
                // A node that is stopped records nothing: what its disks lose
                // meanwhile it finds when it goes on
                if w.is_up(id) && !w.is_paused(id) {
                    decay(w, check, &mut rng, id, *pool, dead.entry(id).or_default());
                }
            }
            _ if check.open(w, user) < 4 => {
                let op = op(&mut rng, check);
                ask(w, check, user, *pool, op);
            }
            _ => {}
        }

        let runs: Vec<NodeId> = hosts.iter().copied().filter(|id| w.is_up(*id) && !w.is_paused(*id)).collect();
        if let Some((at, asked)) = joins.filter(|(at, _)| *at <= w.now() && !runs.is_empty()) {
            let (via, number) = (runs[rng.below(runs.len() as u64) as usize], hosts.len() as u32 + 1);
            if let Some(id) = admit(w, via, number, *patient, drift) {
                hosts.push(id);
                joins = None;
            } else if asked + 500 * MS <= w.now() {
                change(w, via, Change::Join { uuid: uuid(number), kind: Kind::Store, about: about(number) });
                joins = Some((at, w.now()));
            }
        }
    }
    faults.end(w);
    if joins.is_some() {
        // Once it is quiet the operator has its way
        hosts.iter().for_each(|id| w.start(*id));
        let number = hosts.len() as u32 + 1;
        hosts.push(join(w, check, number, Kind::Store, *patient, drift));
    }
    c.quiet(&mut rng)
}

/// One run: two stores with a pool of two copies that asks for one of them
/// in sync, and a witness, under load. Each store has come to lead a group,
/// and the first is lost: for five seconds, or with @long until the other
/// has dropped from its logs what follows the last entries of the first.
/// The map has it down, the other store has it taken out of the in-sync
/// sets and serves the groups alone (doc/cluster/protocol.md, 3.5). When
/// the first is back it is a learner of them, and in sync again when it
/// holds what the other does: a group whose logs join nowhere by a
/// backfill, and no group by more than one. Then it leads its group again
/// (5).
fn lost(seed: u64, long: bool) -> Outcome {
    let mut rng = Rng::new(seed);
    let mut c = Cluster::new(&mut rng, seed, 2, true, (2, 1), TRIES);
    let (first, second) = (NodeId(1), NodeId(2));
    c.load_until(&mut rng, "a group is not where it is to be", placed);
    c.w.crash(first);
    c.load(&mut rng, 5 * SEC);
    let groups = newest(&c.w).groups().len();
    let apart = |c: &Cluster| {
        let loaded = |node: NodeId, id: &GroupId| match store(&c.w, node).read(*id, Request::Load) {
            Answer::Loaded(loaded) => loaded,
            _ => panic!("no replica"),
        };
        newest(&c.w).groups().keys().filter(|id| loaded(second, id).base > loaded(first, id).end).count()
    };
    // A group that the clients have few names in keeps its log for longer,
    // and one that they have none in keeps it for good
    for _ in 0..10 {
        if !long || apart(&c) == groups {
            break;
        }
        c.load(&mut rng, SEC);
    }
    let apart = apart(&c);
    for (id, g) in newest(&c.w).groups() {
        let is = (g.primary(), g.in_sync().collect::<Vec<_>>());
        assert_eq!(is, (Some(second), vec![second]), "{id:?}, with the first store lost");
    }
    c.serves(&mut rng);
    let out = c.quiet(&mut rng);
    assert_eq!((out.moved, out.shrunk, out.promoted), (3, 2, 2));
    let backfilled = out.backfilled;
    assert!((apart..=groups).contains(&backfilled), "{backfilled} backfills of {groups} groups, {apart} of them apart");
    out
}

/// One run of lost(): the first store is back while the other has the
/// entries that it missed, and is sent them (4.3).
pub fn failover(seed: u64) -> Outcome {
    let out = lost(seed, false);
    assert_eq!(out.backfilled, 0);
    out
}

/// One run of lost(): the first store is away for longer than the other
/// keeps its logs. It begins its logs again where the other's begin, and
/// holds what it has against what the other has (4.4).
pub fn refill(seed: u64) -> Outcome {
    let out = lost(seed, true);
    assert!(out.backfilled > 0);
    out
}

/// One run: a pool on one store, under load. A second store and a third
/// join, and they leave again: after each step every group has its copies
/// where placement has them, in sync, and no store keeps two more than
/// another (doc/cluster/architecture.md, Placement). The first store has
/// two disks: while it is alone it keeps both copies of a pool of two.
pub fn resize(seed: u64) -> Outcome {
    let mut rng = Rng::new(seed);
    let copies = rng.range(1, 2) as usize;
    let mut c = Cluster::new(&mut rng, seed, 1, false, (copies as u8, 1), TRIES);
    c.load_until(&mut rng, "the store does not keep the copies of its pool", placed);
    c.spread(1);
    c.grow(&mut rng);
    c.spread(copies);
    c.grow(&mut rng);
    c.spread(copies);
    c.leave(&mut rng, NodeId(3));
    c.spread(copies);
    c.leave(&mut rng, NodeId(2));
    c.spread(1);
    let out = c.quiet(&mut rng);
    assert!(out.added >= 2 && out.dropped >= 2, "{} replicas were added, and {} dropped", out.added, out.dropped);
    // Of either group, when the pool is made and when the second store goes
    assert!(copies == 1 || out.raised >= 4, "a store came to keep more copies {} times", out.raised);
    out
}

/// One run: three stores with a pool of three copies, one on each, under
/// load. A disk dies of the third store, which has two and is a member of
/// either group, and is replaced; then one of the first, which leads a
/// group; then a blob meets a media error on each store in turn. Whatever
/// a store loses it fetches from the others: no client is told that an
/// object is unfound, and in the end no replica is missing anything
/// (doc/cluster/plan.md, the exit of phase 2).
pub fn mends(seed: u64) -> Outcome {
    let mut rng = Rng::new(seed);
    let min = rng.range(1, 3) as u8;
    let mut c = Cluster::new(&mut rng, seed, 3, false, (3, min), TRIES);
    c.load(&mut rng, 2 * SEC);
    for id in [NodeId(3), NodeId(1)] {
        let disk = rng.below(2) as u8;
        damage(&mut c.w, &mut c.check, id, |store| store.fail(disk));
        c.load(&mut rng, 2 * SEC);
        damage(&mut c.w, &mut c.check, id, |store| store.replace(disk));
        c.load(&mut rng, SEC);
    }
    for (id, name) in [(NodeId(1), "o0"), (NodeId(2), "o2"), (NodeId(3), "o4")] {
        let name = Bytes(name.as_bytes().to_vec());
        let group = group_of(&c.w, c.pool, &name);
        damage(&mut c.w, &mut c.check, id, |store| store.lose(group, name));
        c.load(&mut rng, SEC);
    }
    let out = c.quiet(&mut rng);
    assert!(out.damaged > 0, "no fault took a blob");
    assert_eq!((out.unfound, out.lost), (0, 0), "of {} blobs that the faults took", out.damaged);
    out
}

/// One run: as failover(), with a pool that asks for both copies in sync.
/// The store that has the groups then has the lost one taken out of no set,
/// and commits nothing. When the first is back the groups go on with both
/// in sync, it had nothing to recover (doc/cluster/protocol.md, 3.5), and
/// it leads its group again.
pub fn waits(seed: u64) -> Outcome {
    let mut rng = Rng::new(seed);
    let mut c = Cluster::new(&mut rng, seed, 2, true, (2, 2), TRIES);
    let (first, second) = (NodeId(1), NodeId(2));
    c.load_until(&mut rng, "a group is not where it is to be", placed);
    c.w.crash(first);
    // What the first store acknowledged before that may be on its way
    c.load(&mut rng, SEC);
    let committed = |c: &Cluster| c.check.history.logs.values().map(Vec::len).sum::<usize>();
    let before = committed(&c);
    c.load(&mut rng, 4 * SEC);
    for (id, g) in newest(&c.w).groups() {
        let is = (g.primary(), g.in_sync().collect::<Vec<_>>());
        assert_eq!(is, (Some(second), vec![first, second]), "{id:?}, with the first store lost");
    }
    assert_eq!(committed(&c), before, "an entry was committed, and the first store is lost");

    c.w.start(first);
    let out = c.quiet(&mut rng);
    assert_eq!((out.moved, out.shrunk), (3, 0));
    out
}

/// One run: as waits(), and the first store stays away. The operator has
/// the pool commit with one store (doc/cluster/protocol.md, 3.5): the second
/// has the first taken out, and goes on alone. No minimum is raised over
/// what a group has in sync. With the first store back and in sync, the pool
/// is to commit with both as before.
pub fn lowers(seed: u64) -> Outcome {
    let mut rng = Rng::new(seed);
    let mut c = Cluster::new(&mut rng, seed, 2, true, (2, 2), TRIES);
    let (first, second, pool) = (NodeId(1), NodeId(2), c.pool);
    let policy = move |min: u8| Change::SetPolicy { pool, policy: Policy { copies: 2, min, apart: Apart::Host } };
    let members = |w: &World<Party>| newest(w).groups().values().map(|g| g.in_sync().count()).collect::<Vec<_>>();
    let min = |w: &World<Party>| newest(w).pools()[&pool].policy.min;
    c.load_until(&mut rng, "a group is not where it is to be", placed);
    c.w.crash(first);
    c.load(&mut rng, 3 * SEC);

    change(&mut c.w, second, policy(1));
    c.load_until(&mut rng, "a group waits for the store that is lost", |w| members(w) == [1, 1]);
    c.serves(&mut rng);
    change(&mut c.w, second, policy(2));
    c.load(&mut rng, SEC);
    assert_eq!(min(&c.w), 1, "a minimum of two, for groups of one member");

    c.w.start(first);
    c.load_until(&mut rng, "the store that is back is not in sync", |w| members(w) == [2, 2]);
    change(&mut c.w, second, policy(2));
    c.load_until(&mut rng, "the pool commits with one store", |w| min(w) == 2);
    let out = c.quiet(&mut rng);
    assert_eq!((out.shrunk, out.promoted), (2, 2));
    out
}

/// One run: two stores without a witness, which is what a cluster is left
/// as when its witness is lost (doc/cluster/protocol.md, 2.5), under load.
/// One of the two votes, and each has come to lead a group. While the one
/// that votes is away the other serves nothing, and when it is back the
/// groups go on with both in sync. Then the other is lost, and the one that
/// votes has it taken out and serves the groups alone.
pub fn pair(seed: u64) -> Outcome {
    let mut rng = Rng::new(seed);
    let mut c = Cluster::new(&mut rng, seed, 2, false, (2, 1), TRIES);
    let voters: Vec<NodeId> = newest(&c.w).voters().collect();
    let [voter] = voters[..] else { panic!("two stores without a witness vote as {voters:?}") };
    let other = NodeId(3 - voter.0);
    let groups = |c: &Cluster| -> Vec<(Option<NodeId>, Vec<NodeId>)> {
        newest(&c.w).groups().values().map(|g| (g.primary(), g.in_sync().collect())).collect()
    };

    c.load_until(&mut rng, "a group is not where it is to be", placed);
    // What the voter has made of the map may be on its way to the other
    let epoch = newest(&c.w).epoch();
    c.w.crash(voter);
    c.load(&mut rng, 4 * SEC);
    let (alone, now) = (host(&c.w, other), c.w.local(other));
    let leads = |id: &GroupId| alone.node.group(*id).is_some_and(|g| g.leads(now, alone.node.authority().lease()));
    assert!(!newest(&c.w).groups().keys().any(leads), "{other:?} leads a group, and the voter is away");
    assert!(newest(&c.w).epoch() <= epoch, "the map has changed without its voter");

    c.w.start(voter);
    c.load(&mut rng, 4 * SEC);
    c.serves(&mut rng);
    assert!(groups(&c).iter().all(|(_, members)| *members == [NodeId(1), NodeId(2)]), "{:?}", groups(&c));

    c.w.crash(other);
    c.load(&mut rng, 5 * SEC);
    assert_eq!(groups(&c), vec![(Some(voter), vec![voter]); 2], "with {other:?} lost");
    c.serves(&mut rng);
    c.quiet(&mut rng)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seeds() {
        crate::seeds(100, run);
    }

    #[test]
    fn two_stores_with_a_witness_fail_over_by_themselves() {
        crate::seeds(20, failover);
    }

    #[test]
    fn a_store_that_was_away_for_longer_than_a_log_is_kept_is_backfilled() {
        crate::seeds(20, refill);
    }

    #[test]
    fn a_cluster_grows_from_one_store_to_three_and_shrinks_under_load() {
        crate::seeds(20, resize);
    }

    #[test]
    fn of_two_stores_without_a_witness_one_waits_for_the_other() {
        crate::seeds(20, pair);
    }

    #[test]
    fn a_group_at_its_minimum_waits_for_the_store_that_is_lost() {
        crate::seeds(20, waits);
    }

    #[test]
    fn a_pool_goes_on_with_the_minimum_that_its_operator_gives_it() {
        crate::seeds(20, lowers);
    }

    #[test]
    fn a_store_fetches_from_the_others_what_its_disks_lose() {
        crate::seeds(20, mends);
    }

    #[test]
    fn what_a_store_fetches_comes_in_pieces() {
        let parts: usize = (0..4).map(|seed| mends(seed).parts).sum();
        assert!(parts > 0, "every object came in one piece");
    }

    #[test]
    fn a_seed_is_a_run() {
        assert_eq!(run(3), run(3));
        assert_ne!(run(3), run(4));
        assert_eq!(failover(3), failover(3));
        assert_eq!(refill(3), refill(3));
        assert_eq!(resize(3), resize(3));
        assert_eq!(pair(3), pair(3));
        assert_eq!(waits(3), waits(3));
        assert_eq!(lowers(3), lowers(3));
        assert_eq!(mends(3), mends(3));
    }
}
