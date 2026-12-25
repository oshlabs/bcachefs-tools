// SPDX-License-Identifier: GPL-2.0

//! A node (doc/cluster/architecture.md, Cores): its part in the authority,
//! and its replica of every group that the map gives it. A replica is told
//! what the map says of its group and when the node's lease runs out, and
//! so P1 is one rule for all of them.
//!
//! A node acts for its groups only once the map has this start of it. Until
//! then its map may be older than the start, and what that gives the node
//! may be gone since; and a daemon on a copy of the store never gets there
//! (doc/cluster/protocol.md, 2.3).

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;
use core::mem;

use crate::authority::{self, Authority};
use crate::client;
use crate::group::{self, Group, Held, Out, Want};
use crate::ids::{Epoch, GroupId, NodeId, PoolId};
use crate::io::Io;
use crate::map::{Change, Map, Named};
use crate::msg::Message;
use crate::object::{Error, Limits, NameHash, ObjectId, Op, RequestId};
use crate::record::RecordKey;
use crate::store::{Answer, Loaded, Request};
use crate::time::Instant;
use crate::wire::{self, Bytes};

#[derive(Clone, Debug)]
pub struct Config {
    pub authority: authority::Config,
    pub group:     group::Tuning,
    pub limits:    Limits,
    /// How many objects the replicas of the node ask their primaries for at
    /// one time, all together (doc/cluster/protocol.md, 4.3).
    pub fetches:   usize,
}

/// What the node itself asks the store of a group goes under this number,
/// but for the drop of the replica: the answer to that is the last that the
/// store says of it (doc/cluster/store.md, the seam). The group's own
/// requests count from one.
const OWN: u64 = 0;
const LAST: u64 = u64::MAX;

const NEW: Loaded = Loaded { base: 0, base_epoch: Epoch(0), end: 0, applied: 0, cursor: None };

pub struct Node {
    cfg:       Config,
    authority: Authority,
    /// The groups that the store holds a replica of, each with what it was
    /// last asked since the node started: the local copies to keep, and the
    /// epoch to say with that they are in place,
    held:      BTreeMap<GroupId, Option<(u8, Option<Epoch>)>>,
    /// and those that it is asked to drop its replica of, and has not said
    /// so yet. The node has no other made until then.
    dropping:  BTreeSet<GroupId>,
    /// Of those that the map gives this node: the ones that the store is
    /// asked about, each with what it has said of the replica so far;
    loading:   BTreeMap<GroupId, Option<Held>>,
    /// and the ones that run.
    groups:    BTreeMap<GroupId, Group>,
    /// How many pieces the replicas have under way, and the replicas that
    /// have more to ask for: when there is room, or when they have fewer
    /// under way themselves.
    fetching:  usize,
    starved:   BTreeSet<GroupId>,
    /// The epoch of the map that the groups were last told of.
    told:      Option<Epoch>,
    /// When the node last did something.
    seen:      Instant,
}

/// A group as the map has it.
fn config(map: &Map, id: GroupId) -> Option<group::Config> {
    let group = map.groups().get(&id)?;
    let up = |node: &NodeId| map.nodes()[node].up;
    let primary = group.released.is_none().then_some(group.named);
    // 5: a member that is to lead before the primary is in sync and up
    let sooner = |node: NodeId| group.in_sync().any(|other| up(&other) && group.rank(other) < group.rank(node));
    Some(group::Config {
        epoch:    group.epoch,
        primary,
        replicas: group.replicas.iter().map(|(node, r)| (*node, (r.role, map.nodes()[node].incarnation))).collect(),
        down:     group.replicas.keys().copied().filter(|node| !up(node)).collect(),
        min:      map.pools()[&id.pool].policy.min,
        leave:    primary.is_some_and(|named| sooner(named.node)),
    })
}

impl Node {
    /// A node as its store left it, at a new start: the authority's
    /// records, and the groups that the store holds a replica of.
    pub fn new(
        cfg: Config,
        seed: u64,
        now: Instant,
        records: &BTreeMap<RecordKey, Vec<u8>>,
        held: BTreeSet<GroupId>,
    ) -> wire::Result<Node> {
        let authority = Authority::new(cfg.authority.clone(), seed, now, records)?;
        Ok(Node {
            cfg,
            authority,
            held: held.into_iter().map(|id| (id, None)).collect(),
            dropping: BTreeSet::new(),
            loading: BTreeMap::new(),
            groups: BTreeMap::new(),
            fetching: 0,
            starved: BTreeSet::new(),
            told: None,
            seen: now,
        })
    }

    pub fn authority(&self) -> &Authority {
        &self.authority
    }

    /// What the authority has to tell since this was last asked.
    pub fn events(&mut self) -> Vec<authority::Event> {
        mem::take(&mut self.authority.events)
    }

    /// The replica of @id, once the store has said what it holds of it.
    pub fn group(&self, id: GroupId) -> Option<&Group> {
        self.groups.get(&id)
    }

    fn me(&self) -> Named {
        Named { node: self.authority.id(), incarnation: self.authority.incarnation() }
    }

    fn serves(&self) -> bool {
        self.authority.fault().is_none() && self.authority.registered()
    }

    pub fn deadline(&self) -> Option<Instant> {
        let groups = self.groups.values().filter_map(|group| group.deadline()).filter(|_| self.serves());
        groups.chain(self.authority.deadline()).min()
    }

    /// 3.7: a node that did nothing for half the time that a client tries
    /// for may have been stopped. Its replicas are told before they do
    /// anything more.
    fn wakes(&mut self, now: Instant) {
        if now >= self.seen + self.cfg.group.repeat.scale_up(1, 4) {
            self.groups.values_mut().for_each(Group::stopped);
        }
        self.seen = now;
    }

    /// @call for the replica of @id, if it runs and the node is one that
    /// the map has. The replica is told for how many pieces the others
    /// leave room.
    fn one(&mut self, now: Instant, id: GroupId, io: &mut Io, call: impl FnOnce(&mut Group, Instant, &mut Out)) {
        self.wakes(now);
        let lease = self.authority.lease();
        if !self.serves() {
            return;
        }
        let Some(group) = self.groups.get_mut(&id) else { return };
        let others = self.fetching - group.fetching();
        let mut out = Out { room: self.cfg.fetches.saturating_sub(others), ..Out::default() };
        call(group, lease, &mut out);
        self.fetching = others + group.fetching();
        if group.unasked() {
            self.starved.insert(id);
        }
        self.hand(now, id, out, io);
    }

    /// 4.3: a replica that had no room for the pieces that it is missing
    /// has it as soon as there is some.
    fn share(&mut self, now: Instant, io: &mut Io) {
        let mut waiting = mem::take(&mut self.starved);
        while self.fetching < self.cfg.fetches {
            let Some(id) = waiting.pop_first() else { break };
            self.one(now, id, io, |group, _, out| group.fetch(now, out));
        }
        self.starved.append(&mut waiting);
    }

    /// As one(); what room that leaves is for the replicas that wait for
    /// some.
    fn at(&mut self, now: Instant, id: GroupId, io: &mut Io, call: impl FnOnce(&mut Group, Instant, &mut Out)) {
        self.one(now, id, io, call);
        self.share(now, io);
    }

    /// What the replica of @id hands back goes to the shell, and what it
    /// wants of the map to the authority.
    fn hand(&mut self, now: Instant, id: GroupId, out: Out, io: &mut Io) {
        let (epoch, incarnation) = (self.groups[&id].config().epoch, self.me().incarnation);
        for (to, body) in out.send {
            io.send_now(to, Message::Group { group: id, epoch, incarnation, body });
        }
        io.ask.extend(out.ask.into_iter().map(|(asked, request)| (id, asked, request)));
        for (request, result) in out.reply {
            io.reply.push((request.client, Message::Client(client::Message::Reply { id: request, result })));
        }
        let change = |want| match want {
            Want::Shrink(node) => Change::Shrink { group: id, epoch, node },
            Want::Promote(node) => Change::Promote { group: id, epoch, node },
            Want::Release => Change::Release { group: id, epoch },
        };
        let changes: Vec<Change> = out.want.into_iter().map(change).collect();
        if !changes.is_empty() {
            self.authority.request(now, changes, io);
        }
    }

    /// A replica runs, on what the store holds of it. What it is missing it
    /// asks for when it is its turn, which nothing else need give it.
    fn run(&mut self, now: Instant, id: GroupId, config: group::Config, held: &Held, io: &mut Io) {
        let mut out = Out::default();
        let key = self.authority.map().pools()[&id.pool].key;
        let group = Group::new(self.cfg.group.clone(), self.me(), key, config, now, held, &mut out);
        self.groups.insert(id, group);
        self.hand(now, id, out, io);
        self.starved.insert(id);
        self.share(now, io);
    }

    /// The replicas are made what the map says, when it has changed.
    fn follow(&mut self, now: Instant, io: &mut Io) {
        let epoch = self.authority.map().epoch();
        if self.told == Some(epoch) || !self.serves() {
            return;
        }
        self.told = Some(epoch);
        let me = self.me().node;
        let Node { authority, held, dropping, loading, groups, .. } = self;
        let map = authority.map();
        let mine = |id: &GroupId| map.groups().get(id).is_some_and(|group| group.replicas.contains_key(&me));
        let (mut changed, mut new) = (Vec::new(), Vec::new());
        for (id, group) in map.groups().iter().filter(|(id, _)| mine(id)) {
            let config = config(map, *id).expect("a group of the map");
            let (has, target) = (group.replicas[&me].copies, group.target.get(&me).copied().unwrap_or(0));
            if let Some(group) = groups.get(id) {
                if *group.config() != config {
                    changed.push((*id, config));
                }
            } else if held.contains_key(id) {
                if !loading.contains_key(id) {
                    io.ask.push((*id, OWN, Request::Load));
                    loading.insert(*id, None);
                }
            } else if !dropping.contains(id) {
                io.ask.push((*id, OWN, Request::Create { key: map.pools()[&id.pool].key, copies: has }));
                held.insert(*id, Some((has, None)));
                new.push((*id, config));
            }
            // 5: the store keeps the copies that the map has for it, and those
            // that the target asks for beyond them. Of those it says when
            // they are in place, and the map takes its word for the group as
            // it is now: what changes the copies or the target moves the epoch
            let ask = (has.max(target), (target > has).then_some(group.epoch));
            if let Some(told) = held.get_mut(id).filter(|told| **told != Some(ask)) {
                io.ask.push((*id, OWN, Request::Copies { copies: ask.0, say: ask.1 }));
                *told = Some(ask);
            }
        }
        // 5: what the map has taken from this node goes, with all that the
        // store holds of it. The group keeps its copies without it
        let gone: Vec<GroupId> = held.keys().copied().filter(|id| !mine(id)).collect();
        for id in gone {
            self.held.remove(&id);
            self.loading.remove(&id);
            if let Some(group) = self.groups.remove(&id) {
                self.fetching -= group.fetching();
            }
            self.dropping.insert(id);
            io.ask.push((id, LAST, Request::Drop));
        }
        for (id, config) in new {
            self.run(now, id, config, &Held { loaded: NEW, log: Vec::new(), missing: Vec::new() }, io);
        }
        for (id, config) in changed {
            self.at(now, id, io, |group, lease, out| {
                group.configure(now, config, out);
                // What it held back for the group as it was may go on
                group.tick(now, lease, out);
            });
        }
        self.share(now, io);
    }

    /// The authority's part of something, and then what that means for the
    /// groups: the map may have changed, and the lease may be held again.
    fn govern(&mut self, now: Instant, io: &mut Io, call: impl FnOnce(&mut Authority, &mut Io)) {
        self.wakes(now);
        let lapsed = !self.authority.holds_lease(now);
        call(&mut self.authority, io);
        self.follow(now, io);
        if lapsed && self.authority.holds_lease(now) {
            // What a primary held back for the lease goes on
            for id in self.groups.keys().copied().collect::<Vec<_>>() {
                self.at(now, id, io, |group, lease, out| group.tick(now, lease, out));
            }
        }
    }

    pub fn step(&mut self, now: Instant, from: NodeId, message: Message, io: &mut Io) {
        match message {
            Message::Raft(_) | Message::Authority(_) => {
                self.govern(now, io, |authority, io| authority.step(now, from, message, io))
            }
            Message::Group { group, epoch, incarnation, body } => {
                self.at(now, group, io, |replica, lease, out| {
                    // Of an epoch that this node has yet to learn of, or has
                    // left behind
                    if replica.config().epoch == epoch {
                        replica.step(now, lease, from, incarnation, body, out);
                    }
                });
            }
            Message::Client(client::Message::Request { id, pool, op }) => self.operation(now, id, pool, op, io),
            Message::Client(client::Message::MapRequest { client, have }) => {
                let map = self.authority.map();
                let newer = (map.epoch() > have).then(|| Bytes(wire::pack(map)));
                io.reply.push((client, Message::Client(client::Message::Map { epoch: map.epoch(), map: newer })));
            }
            Message::Client(client::Message::Map { .. } | client::Message::Reply { .. }) => {}
        }
    }

    /// 3.3, 3.4: what a client asks of the primary of a group.
    fn operation(&mut self, now: Instant, id: RequestId, pool: PoolId, op: Op, io: &mut Io) {
        let map = self.authority.map();
        let group = map.pools().get(&pool).map(|hashed| {
            let index = op.object().hash(&hashed.key).group(hashed.groups);
            GroupId { pool, index }
        });
        let named = group.and_then(|group| config(map, group)).and_then(|config| config.primary);
        let error = if !self.cfg.limits.allow(&op) {
            Error::TooLarge
        } else if named != Some(self.me()) {
            Error::NotPrimary { epoch: map.epoch() }
        } else if let Some(group) = group.filter(|group| self.group(*group).is_some()) {
            return self.at(now, group, io, |replica, lease, out| replica.request(now, lease, id, op, out));
        } else {
            Error::Busy
        };
        io.reply.push((id.client, Message::Client(client::Message::Reply { id, result: Err(error) })));
    }

    pub fn tick(&mut self, now: Instant, io: &mut Io) {
        self.govern(now, io, |authority, io| authority.tick(now, io));
        let due = |(id, group): (&GroupId, &Group)| group.deadline().is_some_and(|at| at <= now).then_some(*id);
        for id in self.groups.iter().filter_map(due).collect::<Vec<_>>() {
            self.at(now, id, io, |group, lease, out| group.tick(now, lease, out));
        }
    }

    /// The shell has told @io already.
    pub fn persisted(&mut self, now: Instant, seq: u64, io: &mut Io) {
        self.govern(now, io, |authority, io| authority.persisted(now, seq, io));
    }

    /// The store's word that of the appends and truncations asked of it for
    /// @id, the first @count are durable.
    pub fn flushed(&mut self, now: Instant, id: GroupId, count: u64, io: &mut Io) {
        self.at(now, id, io, |group, lease, out| group.flushed(now, lease, count, out));
    }

    /// The store's word that an object of @id is not whole, or is whole
    /// again.
    pub fn whole(&mut self, now: Instant, id: GroupId, object: ObjectId, whole: bool, io: &mut Io) {
        // The store has lost it while it is asked what it holds of the
        // replica: the names that it gave before are without this one
        if let Some(Some(held)) = self.loading.get_mut(&id) {
            debug_assert!(!whole, "a store that is asked what it holds makes nothing whole");
            return held.missing.push(object);
        }
        self.at(now, id, io, |group, _, out| group.whole(now, object, whole, out));
    }

    /// The store's word that its replica of @id is in the local copies that
    /// it was asked to keep at @epoch of the group. The map is to have those
    /// that the target asks for, and takes them if the group is as it was
    /// then (5).
    pub fn copies(&mut self, now: Instant, id: GroupId, epoch: Epoch, io: &mut Io) {
        let me = self.me().node;
        let Some(group) = self.authority.map().groups().get(&id) else { return };
        let raise = group.replicas.get(&me).zip(group.target.get(&me)).filter(|(has, target)| has.copies < **target);
        if let Some((_, copies)) = raise {
            let change = Change::SetCopies { group: id, epoch, node: me, copies: *copies };
            self.authority.request(now, Vec::from([change]), io);
        }
    }

    /// What the store answers to the request for @id that went under
    /// @asked.
    pub fn answered(&mut self, now: Instant, id: GroupId, asked: u64, answer: Answer, io: &mut Io) {
        if asked == LAST {
            // The map may have given the node the group again meanwhile
            self.dropping.remove(&id);
            self.told = None;
            return self.follow(now, io);
        }
        if asked != OWN {
            return self.at(now, id, io, |group, lease, out| group.answer(now, lease, asked, answer, out));
        }
        match (self.loading.get_mut(&id), answer) {
            (Some(held @ None), Answer::Loaded(loaded)) => {
                io.ask.push((id, OWN, Request::ReadLog { after: loaded.base, upto: loaded.end, payloads: false }));
                *held = Some(Held { loaded, log: Vec::new(), missing: Vec::new() });
            }
            (Some(Some(held)), Answer::Log(log)) => {
                held.log = log.into_iter().map(|(entry, _)| entry).collect();
                io.ask.push((id, OWN, Request::Missing { from: NameHash(0), limit: self.cfg.group.names }));
            }
            (Some(Some(held)), Answer::Missing(names, next)) => {
                held.missing.extend(names);
                if let Some(from) = next {
                    return io.ask.push((id, OWN, Request::Missing { from, limit: self.cfg.group.names }));
                }
                let config = config(self.authority.map(), id).expect("a group of the map");
                let held = self.loading.remove(&id).flatten().expect("what the store holds of it");
                self.run(now, id, config, &held, io);
            }
            _ => {}
        }
    }

    /// The node is about to stop (Authority::resign()).
    pub fn resign(&mut self, now: Instant, io: &mut Io) -> bool {
        self.authority.resign(now, io)
    }

    /// Changes for the authority's leader to propose. The answer is one of
    /// events().
    pub fn request(&mut self, now: Instant, changes: Vec<Change>, io: &mut Io) -> u64 {
        let mut id = 0;
        self.govern(now, io, |authority, io| id = authority.request(now, changes, io));
        id
    }
}

#[cfg(test)]
mod tests {
    use alloc::collections::VecDeque;
    use alloc::string::String;
    use alloc::vec;

    use super::*;
    use crate::authority::Fault;
    use crate::group::Body;
    use crate::ids::{Incarnation, Uuid};
    use crate::map::{About, Apart, Kind, Policy, Role, Settings, StoreState};
    use crate::model::Model;
    use crate::object::{Action, Done, HashKey, Version};
    use crate::raft;
    use crate::record::{Persist, RecordOp};
    use crate::store::{Entry, Event, Payload};
    use crate::time::Duration;

    const POOL: PoolId = PoolId(1);
    const KEY: HashKey = HashKey([5; 16]);
    /// Whoever a client's messages come from.
    const USER: NodeId = NodeId(99);

    fn n(id: u32) -> NodeId {
        NodeId(id)
    }

    fn g(index: u32) -> GroupId {
        GroupId { pool: POOL, index }
    }

    fn ms(millis: u64) -> Duration {
        Duration::from_millis(millis)
    }

    fn uuid(of: u32) -> Uuid {
        Uuid([of as u8; 16])
    }

    fn bytes(s: &str) -> Bytes {
        Bytes(s.as_bytes().to_vec())
    }

    fn put(name: &str, data: &str) -> Op {
        Op::Put { name: bytes(name), data: bytes(data), expect: None }
    }

    /// Names whose objects are in group @index of a pool of two.
    fn names(index: u32) -> impl Iterator<Item = String> {
        let group = |name: &String| put(name, "").object().hash(&KEY).group(2);
        (0..1000).map(|at| alloc::format!("object{at}")).filter(move |name| group(name) == index)
    }

    fn name(index: u32) -> String {
        names(index).next().expect("a name")
    }

    fn rid(number: u64) -> RequestId {
        RequestId { client: 7, number }
    }

    fn reply(number: u64, result: Result<Done, Error>) -> client::Message {
        client::Message::Reply { id: rid(number), result }
    }

    fn cfg() -> Config {
        let authority = authority::Config {
            election: ms(1000), round: ms(100), retain: 64, batch: 16, retry: ms(300), fills: 2, command: 256,
        };
        let (resend, idle, slow) = (ms(200), ms(20), ms(5000));
        let (window, bytes, queue, chunk, pieces, piece) = (8, 1 << 20, 8, 4, 2, 1 << 20);
        let (kept, repeat, names, steady) = (100, ms(60_000), 2, ms(600_000));
        let group = group::Tuning {
            resend, idle, slow, window, bytes, queue, chunk, pieces, piece, kept, repeat, names, steady,
        };
        Config { authority, group, limits: Limits { payload: 16, ..Limits::default() }, fetches: 3 }
    }

    fn garbled(message: Message) -> Message {
        let Message::Raft(raft::Message::Append { term, prev, prev_term, mut entries, commit, round }) = message else {
            return message;
        };
        for entry in &mut entries {
            if let raft::Body::Command(command) = &mut entry.body {
                *command = Bytes(vec![0xff]);
            }
        }
        Message::Raft(raft::Message::Append { term, prev, prev_term, entries, commit, round })
    }

    struct Host {
        node:   Option<Node>,
        io:     Io,
        store:  Model,
        /// The store does nothing for the groups.
        stuck:  bool,
        events: Vec<authority::Event>,
        starts: u64,
    }

    /// Nodes on one clock, each on a store of its own, with a network and
    /// stores that take no time.
    struct Bench {
        now:    Instant,
        cfg:    Config,
        /// How many each store has.
        disks:  u8,
        hosts:  BTreeMap<u32, Host>,
        mail:   VecDeque<(NodeId, NodeId, Message)>,
        /// Only the groups go on: no node looks at its clock, and what the
        /// authorities send each other waits.
        quiet:  bool,
        parked: Vec<(NodeId, NodeId, Message)>,
        /// What this host sends reaches nobody.
        mute:   Option<u32>,
        /// The commands of the log reach this node as what it cannot read.
        garble: Option<NodeId>,
        /// What of the mail reaches nobody.
        lost:   fn(&Message) -> bool,
        /// What the nodes have sent to clients.
        told:   Vec<(u32, client::Message)>,
    }

    impl Bench {
        /// Stores 1 to @stores, up and with their leases.
        fn new(stores: u32) -> Bench {
            Bench::with(stores, cfg())
        }

        fn with(stores: u32, cfg: Config) -> Bench {
            Bench::of(stores, cfg, 1)
        }

        /// Stores that can keep as many copies apart as they have disks.
        fn of(stores: u32, cfg: Config, disks: u8) -> Bench {
            let mut b = Bench {
                now: Instant::from_nanos(1 << 40),
                cfg,
                disks,
                hosts: BTreeMap::new(),
                mail: VecDeque::new(),
                quiet: false,
                parked: Vec::new(),
                mute: None,
                garble: None,
                lost: |_| false,
                told: Vec::new(),
            };
            let about = About { max_copies: disks, ..About::default() };
            let ops = Authority::bootstrap(Uuid([99; 16]), 7, Settings::default(), uuid(1), about.clone()).unwrap();
            b.add(1, ops);
            b.run(4000);
            for id in 2..=stores {
                b.change(Change::Join { uuid: uuid(id), kind: Kind::Store, about: about.clone() });
                let (snap, map) = b.node(1).authority().snapshot();
                b.add(id, Authority::joined(uuid(id), &snap, &map).unwrap());
                b.run(4000);
            }
            let up = |id: &u32| b.node(*id).authority().holds_lease(b.now);
            assert!(b.hosts.keys().all(up), "a node without its lease");
            b
        }

        /// A host that has the records @ops make, and a node that starts
        /// from them.
        fn add(&mut self, key: u32, ops: Vec<RecordOp>) {
            let mut store = Model::new(self.disks);
            store.persist(Persist { seq: 0, ops });
            store.flush(1);
            store.events();
            let host = Host { node: None, io: Io::default(), store, stuck: false, events: Vec::new(), starts: 0 };
            self.hosts.insert(key, host);
            self.start(key);
        }

        fn start(&mut self, key: u32) {
            let host = self.hosts.get_mut(&key).unwrap();
            host.starts += 1;
            let (seed, held) = (key as u64 * 1000 + host.starts, host.store.groups().collect());
            host.node = Some(Node::new(self.cfg.clone(), seed, self.now, host.store.records(), held).unwrap());
        }

        fn crash(&mut self, key: u32) {
            let host = self.hosts.get_mut(&key).unwrap();
            host.store.crash();
            (host.node, host.io) = (None, Io::default());
        }

        fn node(&self, key: u32) -> &Node {
            self.hosts[&key].node.as_ref().unwrap()
        }

        fn group(&self, key: u32, index: u32) -> &Group {
            self.node(key).group(g(index)).expect("a replica that runs")
        }

        fn map(&self, key: u32) -> &Map {
            self.node(key).authority().map()
        }

        /// Everything that can happen at this moment.
        fn pump(&mut self) {
            for _ in 0..1000 {
                let mut any = false;
                for (key, host) in &mut self.hosts {
                    let Some(node) = host.node.as_mut() else { continue };
                    if !self.quiet && node.deadline().is_some_and(|at| at <= self.now) {
                        node.tick(self.now, &mut host.io);
                        any = true;
                    }
                    host.io.persist.drain(..).for_each(|persist| host.store.persist(persist));
                    let told = |node: &mut Node, io: &mut Io, store: &mut Model| {
                        let events = store.events();
                        for event in events.iter().cloned() {
                            match event {
                                Event::Persisted(seq) => {
                                    io.persisted(seq);
                                    node.persisted(self.now, seq, io);
                                }
                                Event::Flushed(group, count) => node.flushed(self.now, group, count, io),
                                Event::Whole(group, object, whole) => node.whole(self.now, group, object, whole, io),
                                Event::Copies(group, epoch) => node.copies(self.now, group, epoch, io),
                            }
                        }
                        !events.is_empty()
                    };
                    if !host.stuck {
                        for (group, asked, request) in mem::take(&mut host.io.ask) {
                            let answer = host.store.request(group, request);
                            // What the request does to an object the store
                            // says before it answers
                            told(node, &mut host.io, &mut host.store);
                            node.answered(self.now, group, asked, answer, &mut host.io);
                            any = true;
                        }
                    }
                    host.store.flush(host.store.asked());
                    any |= told(node, &mut host.io, &mut host.store);
                    let from = node.authority().id();
                    let heard = self.mute != Some(*key);
                    self.mail.extend(host.io.send.drain(..).filter(|_| heard).map(|(to, message)| (from, to, message)));
                    for (client, message) in host.io.reply.drain(..) {
                        let Message::Client(message) = message else { panic!("{message:?} for a client") };
                        assert_eq!(client, rid(0).client);
                        self.told.push((*key, message));
                    }
                    host.events.extend(node.events());
                }
                while let Some((from, to, message)) = self.mail.pop_front() {
                    if (self.lost)(&message) {
                        continue;
                    }
                    if self.quiet && !matches!(message, Message::Group { .. }) {
                        self.parked.push((from, to, message));
                        continue;
                    }
                    let message = if self.garble == Some(to) { garbled(message) } else { message };
                    // Two daemons that both take themselves for a node both
                    // hear what is sent to it
                    for host in self.hosts.values_mut() {
                        if let Some(node) = host.node.as_mut().filter(|node| node.authority().id() == to) {
                            node.step(self.now, from, message.clone(), &mut host.io);
                            any = true;
                        }
                    }
                }
                if !any {
                    return;
                }
            }
            panic!("the nodes come to no rest");
        }

        /// The time passes, and what is due on the way is done.
        fn run(&mut self, millis: u64) {
            self.quiet = false;
            self.mail.extend(self.parked.drain(..));
            let end = self.now + ms(millis);
            loop {
                self.pump();
                let next = self.hosts.values().filter_map(|host| host.node.as_ref()?.deadline()).min();
                let Some(at) = next.filter(|at| *at <= end) else { break };
                self.now = at;
            }
            self.now = end;
            self.pump();
        }

        /// An operator's change, asked of the first node.
        fn change(&mut self, change: Change) {
            let host = self.hosts.get_mut(&1).unwrap();
            let id = host.node.as_mut().unwrap().request(self.now, vec![change], &mut host.io);
            self.run(1000);
            let done = |event: &authority::Event| {
                matches!(event, authority::Event::Answer { id: of, results, .. } if *of == id && *results == [Ok(())])
            };
            assert!(self.hosts[&1].events.iter().any(done), "a change that was not made");
        }

        /// A pool with a group for each of @primaries, on every store, that
        /// wants @min of them in sync.
        fn pool(&mut self, min: u8, primaries: &[u32]) {
            let replicas: BTreeMap<NodeId, u8> = self.hosts.keys().map(|id| (n(*id), 1)).collect();
            let groups = primaries.iter().map(|primary| (replicas.clone(), n(*primary))).collect();
            let policy = Policy { copies: replicas.len() as u8, min, apart: Apart::Host };
            self.change(Change::CreatePool { name: "data".into(), key: KEY, policy, groups });
        }

        fn step(&mut self, from: NodeId, to: u32, message: Message) {
            let host = self.hosts.get_mut(&to).unwrap();
            host.node.as_mut().unwrap().step(self.now, from, message, &mut host.io);
            self.pump();
        }

        /// A client asks the node @at for @op, as its request @number.
        fn ask(&mut self, at: u32, number: u64, op: Op) {
            self.step(USER, at, Message::Client(client::Message::Request { id: rid(number), pool: POOL, op }));
        }

        /// What the nodes have told clients since this was last asked.
        fn told(&mut self) -> Vec<(u32, client::Message)> {
            mem::take(&mut self.told)
        }

        /// The requests of the entries that the store of @key has for the
        /// group, and how many of them it has applied.
        fn log(&self, key: u32, index: u32) -> (Vec<u64>, u64) {
            let store = &self.hosts[&key].store;
            let Answer::Loaded(loaded) = store.read(g(index), Request::Load) else { panic!("no replica") };
            let read = Request::ReadLog { after: loaded.base, upto: loaded.end, payloads: false };
            let Answer::Log(log) = store.read(g(index), read) else { panic!("no log") };
            (log.into_iter().map(|(entry, _)| entry.request.number).collect(), loaded.applied)
        }

        fn written(&self, index: u32, seq: u64) -> Result<Done, Error> {
            Ok(Done::Written { version: Version { epoch: self.map(1).groups()[&g(index)].epoch, seq } })
        }
    }

    #[test]
    fn a_node_has_a_replica_of_each_group_that_the_map_gives_it() {
        let mut b = Bench::new(3);
        b.pool(2, &[1, 2]);
        for key in 1..=3 {
            assert_eq!(b.hosts[&key].store.groups().collect::<Vec<_>>(), [g(0), g(1)]);
            let config = b.group(key, 1).config();
            assert_eq!(config.epoch, b.map(key).groups()[&g(1)].epoch);
            assert_eq!(config.primary, Some(Named { node: n(2), incarnation: Incarnation(1) }));
            assert_eq!(config.replicas, (1..=3).map(|id| (n(id), (Role::InSync, Incarnation(1)))).collect());
            assert_eq!((config.min, &config.down, config.leave), (2, &BTreeSet::new(), false));
        }
    }

    #[test]
    fn a_replica_that_the_map_takes_from_a_node_goes_with_what_the_store_holds_of_it() {
        let mut b = Bench::new(3);
        b.pool(2, &[1]);
        b.ask(1, 1, put("a", "x"));
        // The store of the third does nothing more, and the others go on
        // without it
        b.hosts.get_mut(&3).unwrap().stuck = true;
        b.ask(1, 2, put("b", "y"));
        b.run(8000);
        assert_eq!((b.map(3).groups()[&g(0)].replicas[&n(3)].role, b.told().len()), (Role::Learner, 2));

        // A store that drains keeps no learner. The replica runs no more,
        // and the store is asked to drop it
        b.change(Change::State { node: n(3), state: StoreState::Draining });
        b.run(2000);
        let dropped = |b: &Bench| {
            let last = b.hosts[&3].io.ask.last().map(|(id, asked, request)| (*id, *asked, request.clone()));
            b.node(3).group(g(0)).is_none() && last == Some((g(0), LAST, Request::Drop))
        };
        assert!(!b.map(3).groups()[&g(0)].replicas.contains_key(&n(3)) && dropped(&b));
        // The leader gives the store the group again. What the store has yet
        // to say is of the replica that it had: no other is made before it
        // has said that this one is gone
        b.change(Change::State { node: n(3), state: StoreState::In });
        b.run(2000);
        assert!(b.map(3).groups()[&g(0)].replicas[&n(3)].role == Role::Learner && dropped(&b));

        b.hosts.get_mut(&3).unwrap().stuck = false;
        b.run(8000);
        assert_eq!(b.map(3).groups()[&g(0)].replicas[&n(3)].role, Role::InSync);
        let read = |key: u32, name: &str| {
            b.hosts[&key].store.read(g(0), Request::Read { name: bytes(name), at: 0, len: 9 })
        };
        assert_eq!((b.log(3, 0), read(3, "a"), read(3, "b")), (b.log(1, 0), read(1, "a"), read(1, "b")));
    }

    /// The third store is away while the others write, is taken out, and
    /// drains: the map has no replica on it.
    fn taken() -> Bench {
        let mut b = Bench::new(3);
        b.pool(2, &[1]);
        b.crash(3);
        b.ask(1, 1, put("a", "x"));
        b.run(8000);
        b.change(Change::State { node: n(3), state: StoreState::Draining });
        b.run(2000);
        assert!(!b.map(1).groups()[&g(0)].replicas.contains_key(&n(3)));
        assert_eq!(b.hosts[&3].store.groups().collect::<Vec<_>>(), [g(0)]);
        b
    }

    #[test]
    fn a_node_that_starts_drops_what_the_map_took_from_it_while_it_was_away() {
        let mut b = taken();
        b.start(3);
        b.run(4000);
        assert!(b.node(3).authority().registered() && b.node(3).group(g(0)).is_none());
        assert_eq!(b.hosts[&3].store.groups().count(), 0);
    }

    #[test]
    fn a_replica_that_the_store_is_asked_about_when_the_map_takes_it_is_dropped_too() {
        let mut b = Bench::new(3);
        b.pool(2, &[1]);
        b.hosts.get_mut(&3).unwrap().stuck = true;
        b.ask(1, 1, put("a", "x"));
        b.run(8000);
        assert_eq!(b.map(1).groups()[&g(0)].replicas[&n(3)].role, Role::Learner);
        b.crash(3);
        b.start(3);
        b.run(4000);
        let asked = |b: &Bench| b.hosts[&3].io.ask.iter().map(|(_, _, request)| request.clone()).collect::<Vec<_>>();
        assert_eq!(asked(&b), [Request::Load, Request::Copies { copies: 1, say: None }]);

        b.change(Change::State { node: n(3), state: StoreState::Draining });
        b.run(2000);
        assert_eq!(asked(&b), [Request::Load, Request::Copies { copies: 1, say: None }, Request::Drop]);
        b.hosts.get_mut(&3).unwrap().stuck = false;
        b.run(1000);
        assert!(b.node(3).group(g(0)).is_none() && b.hosts[&3].store.groups().count() == 0);
    }

    /// The replicas of the group as the first node's map has them, each with
    /// its copies.
    fn replicas(b: &Bench) -> Vec<(u32, Role, u8)> {
        let replicas = b.map(1).groups()[&g(0)].replicas.iter();
        replicas.map(|(node, replica)| (node.0, replica.role, replica.copies)).collect()
    }

    #[test]
    fn a_replica_is_made_with_the_copies_that_the_map_has_for_it() {
        let mut b = Bench::of(2, cfg(), 2);
        b.hosts.get_mut(&2).unwrap().stuck = true;
        b.pool(1, &[1]);
        assert_eq!(b.hosts[&2].io.ask, [(g(0), OWN, Request::Create { key: KEY, copies: 1 })]);
    }

    #[test]
    fn a_store_keeps_the_copies_of_the_map_and_those_that_the_target_asks_for_beyond() {
        let mut b = Bench::of(2, cfg(), 2);
        b.pool(1, &[1]);
        b.ask(1, 1, put("a", "x"));
        // The second store is to go, and the first to keep its copy too
        b.change(Change::State { node: n(2), state: StoreState::Draining });
        b.run(4000);
        assert_eq!((replicas(&b), b.hosts[&1].store.copies(g(0))), (vec![(1, Role::InSync, 2)], 2));

        // The target has one copy for it again. It keeps two for as long as
        // the map has two: until the second store has its own
        b.hosts.get_mut(&2).unwrap().stuck = true;
        b.change(Change::State { node: n(2), state: StoreState::In });
        b.run(4000);
        assert_eq!(replicas(&b), [(1, Role::InSync, 2), (2, Role::Learner, 1)]);
        assert_eq!(b.hosts[&1].store.copies(g(0)), 2);
        b.hosts.get_mut(&2).unwrap().stuck = false;
        b.run(8000);
        assert_eq!(replicas(&b), [(1, Role::InSync, 1), (2, Role::InSync, 1)]);
        assert_eq!((b.hosts[&1].store.copies(g(0)), b.hosts[&2].store.copies(g(0))), (1, 1));
    }

    #[test]
    fn the_map_has_the_copies_of_a_store_when_the_store_has_said_that_it_keeps_them() {
        let mut b = Bench::of(2, cfg(), 2);
        b.hosts.get_mut(&1).unwrap().store.fail(0);
        b.pool(1, &[1]);
        // On one disk there are no two copies, and the other store stays
        b.change(Change::State { node: n(2), state: StoreState::Draining });
        b.run(4000);
        assert_eq!(replicas(&b), [(1, Role::InSync, 1), (2, Role::InSync, 1)]);
        assert_eq!(b.hosts[&1].store.copies(g(0)), 2);

        b.hosts.get_mut(&1).unwrap().store.replace(0);
        b.run(4000);
        assert_eq!(replicas(&b), [(1, Role::InSync, 2)]);
    }

    /// The store of the second node says that its copies are in place, as
    /// it was asked to keep them at @epoch.
    fn says(b: &mut Bench, epoch: Epoch) {
        let (now, host) = (b.now, b.hosts.get_mut(&2).unwrap());
        host.node.as_mut().unwrap().copies(now, g(0), epoch, &mut host.io);
        b.run(1000);
    }

    #[test]
    fn a_store_asks_for_no_copies_that_the_target_does_not_ask_for() {
        let mut b = Bench::of(2, cfg(), 2);
        b.pool(1, &[1]);
        let epoch = b.map(1).groups()[&g(0)].epoch;
        says(&mut b, epoch);
        let answered = |event: &authority::Event| matches!(event, authority::Event::Answer { .. });
        assert!(!b.hosts[&2].events.iter().any(answered));
    }

    #[test]
    fn the_word_of_a_store_is_of_the_group_as_it_was_when_the_store_was_asked() {
        let mut b = Bench::of(2, cfg(), 2);
        b.pool(1, &[2]);
        let before = b.map(1).groups()[&g(0)].epoch;
        // The first store is to go, and the second to keep its copy too. What
        // its store said before that is of other copies
        b.hosts.get_mut(&2).unwrap().stuck = true;
        b.change(Change::State { node: n(1), state: StoreState::Draining });
        says(&mut b, before);
        assert_eq!(replicas(&b), [(1, Role::InSync, 1), (2, Role::InSync, 1)]);
        let epoch = b.map(1).groups()[&g(0)].epoch;
        says(&mut b, epoch);
        assert_eq!(replicas(&b), [(2, Role::InSync, 2)]);
    }

    #[test]
    fn a_store_gives_its_word_again_when_its_group_has_changed() {
        let group = group::Tuning { steady: ms(1000), ..cfg().group };
        let mut b = Bench::of(2, Config { group, ..cfg() }, 2);
        b.pool(1, &[1]);
        // The first store is to go. What the second asks of the leader is
        // lost, and is of an epoch that is past when the group has come to it
        b.lost = |message| matches!(message, Message::Authority(authority::Message::Propose { .. }));
        b.change(Change::State { node: n(1), state: StoreState::Draining });
        b.run(4000);
        assert_eq!(b.map(1).groups()[&g(0)].primary(), Some(n(2)));
        assert_eq!(replicas(&b), [(1, Role::InSync, 1), (2, Role::InSync, 1)]);

        b.lost = |_| false;
        b.run(4000);
        assert_eq!(replicas(&b), [(2, Role::InSync, 2)]);
    }

    /// The third store was away while two objects were written in each of
    /// two groups, and is back as a learner of both. No piece arrives: of
    /// its replicas, each of which asks for two objects at a time, one has
    /// asked for its two, and the node has room for no more. A replica
    /// waits for long here before it asks again, or another.
    fn fetching() -> Bench {
        let group = group::Tuning { resend: ms(2000), ..cfg().group };
        let mut b = Bench::with(3, Config { fetches: 2, group, ..cfg() });
        b.pool(2, &[1, 1]);
        b.crash(3);
        let objects = names(0).take(2).chain(names(1).take(2));
        objects.zip(1..).for_each(|(name, number)| b.ask(1, number, put(&name, "x")));
        b.run(8000);
        b.lost = |message| matches!(message, Message::Group { body: Body::Piece { .. }, .. });
        b.start(3);
        let asked = |b: &Bench| {
            let under_way = [0, 1].map(|index| b.node(3).group(g(index)).map(Group::fetching));
            matches!(under_way, [Some(0), Some(2)] | [Some(2), Some(0)])
        };
        for _ in 0..80 {
            if !asked(&b) {
                b.run(50);
            }
        }
        assert!(learner(&b, 0) && learner(&b, 1) && asked(&b));
        b
    }

    fn learner(b: &Bench, index: u32) -> bool {
        b.map(1).groups()[&g(index)].replicas.get(&n(3)).map(|replica| replica.role) == Some(Role::Learner)
    }

    #[test]
    fn a_replica_that_had_no_room_for_its_pieces_has_it_when_one_of_another_has_come() {
        let mut b = fetching();
        // Of the two objects of a group, the pieces of one come
        b.lost = |message| {
            let comes = |object: &ObjectId| [name(0), name(1)].iter().any(|name| put(name, "").object() == *object);
            matches!(message, Message::Group { body: Body::Piece { object, .. }, .. } if !comes(object))
        };
        b.run(2000);
        assert_eq!([b.group(3, 0).fetching(), b.group(3, 1).fetching()], [1, 1]);
        b.lost = |_| false;
        b.run(8000);
        assert!(!learner(&b, 0) && !learner(&b, 1));
        assert_eq!(b.group(3, 0).fetching() + b.group(3, 1).fetching(), 0);
    }

    #[test]
    fn a_replica_that_had_room_for_a_part_of_what_it_is_missing_waits_for_the_rest() {
        let mut b = fetching();
        // The pieces of the replica that has asked come, and none of the
        // other's
        let waits = if b.group(3, 0).fetching() == 0 { 0 } else { 1 };
        let lost: [fn(&Message) -> bool; 2] = [
            |message| matches!(message, Message::Group { group, body: Body::Piece { .. }, .. } if *group == g(0)),
            |message| matches!(message, Message::Group { group, body: Body::Piece { .. }, .. } if *group == g(1)),
        ];
        b.lost = lost[waits];
        b.run(2000);
        assert_eq!(b.group(3, waits as u32).fetching(), 2);
    }

    #[test]
    fn the_pieces_of_a_replica_that_goes_leave_room_for_others() {
        let mut b = fetching();
        b.change(Change::State { node: n(3), state: StoreState::Draining });
        b.run(2000);
        assert!(b.node(3).group(g(0)).is_none() && b.node(3).group(g(1)).is_none());
        b.lost = |_| false;
        b.change(Change::State { node: n(3), state: StoreState::In });
        b.run(8000);
        let in_sync = |index: u32| b.map(1).groups()[&g(index)].replicas[&n(3)].role == Role::InSync;
        assert!(in_sync(0) && in_sync(1));
    }

    #[test]
    fn what_a_store_loses_while_it_is_asked_what_it_holds_is_missing_when_the_replica_runs() {
        let mut b = Bench::new(3);
        b.pool(2, &[1]);
        b.ask(1, 1, put("a", "x"));
        b.run(1000);
        b.crash(3);
        b.hosts.get_mut(&3).unwrap().stuck = true;
        b.start(3);
        b.run(4000);
        // The store says that it lists nothing as missing, and loses the
        // blob before the node has heard that
        let (now, host) = (b.now, b.hosts.get_mut(&3).unwrap());
        let node = host.node.as_mut().unwrap();
        loop {
            let (group, asked, request) = host.io.ask.remove(0);
            let last = matches!(request, Request::Missing { .. });
            let answer = host.store.request(group, request);
            if last {
                host.store.lose(g(0), bytes("a"));
                for event in host.store.events() {
                    let Event::Whole(group, object, whole) = event else { continue };
                    node.whole(now, group, object, whole, &mut host.io);
                }
            }
            node.answered(now, group, asked, answer, &mut host.io);
            if last {
                break;
            }
        }
        host.stuck = false;
        b.run(2000);
        let stat = |key: u32| b.hosts[&key].store.read(g(0), Request::Stat { object: put("a", "").object() });
        assert!(matches!(stat(3), Answer::Stat(Ok(Some(_)))) && stat(3) == stat(1), "{:?}", stat(3));
    }

    #[test]
    fn a_replica_is_told_who_is_down_and_whether_the_group_is_to_go_to_another() {
        let mut b = Bench::new(3);
        b.pool(2, &[1]);
        let with = |changes: &[Change]| {
            let mut map = b.map(1).clone();
            let results = map.apply(Epoch(map.epoch().0 + 1), changes).results;
            assert!(results.iter().all(|result| result.is_ok()), "{results:?}");
            config(&map, g(0)).expect("a group of the map")
        };
        let on = |nodes: &[u32]| nodes.iter().map(|id| (n(*id), 1)).collect();
        let target = |nodes: &[u32], home: u32| Change::Target { group: g(0), target: on(nodes), home: n(home) };
        let down = |node: u32| Change::Down { node: n(node), primaries: BTreeMap::new() };
        let shrink = |node: u32| Change::Shrink { group: g(0), epoch: b.map(1).groups()[&g(0)].epoch, node: n(node) };
        let release = Change::Release { group: g(0), epoch: b.map(1).groups()[&g(0)].epoch };

        // 5: the target has no place for the primary, or has another lead
        // the group,
        assert!(with(&[target(&[2, 3], 2)]).leave && with(&[target(&[1, 2], 2)]).leave);
        assert!(!with(&[target(&[1, 2], 1)]).leave);
        // and a member that comes before the primary is in sync and up
        assert!(with(&[target(&[2, 3], 2), down(2)]).leave && !with(&[target(&[2], 2), down(2)]).leave);
        assert!(!with(&[target(&[1, 2], 2), down(2)]).leave);
        assert!(!with(&[shrink(2), target(&[2], 2)]).leave && !with(&[shrink(2), target(&[1, 2], 2)]).leave);
        // A group that nobody leads has nobody to let it go
        assert!(!with(&[release, target(&[2, 3], 2)]).leave);

        let config = with(&[down(2), down(3)]);
        assert_eq!((config.down, config.replicas.len()), ([n(2), n(3)].into(), 3));
    }

    #[test]
    fn a_member_that_is_down_is_taken_out_on_the_word_of_the_primary() {
        let mut b = Bench::new(3);
        b.pool(2, &[1, 1]);
        let written = b.written(0, 1);
        b.crash(3);
        b.ask(1, 1, put(&name(0), "x"));
        assert_eq!(b.told(), []);

        // 3.5: the authority is asked, and with its answer the entry is
        // committed by those that are left
        b.run(8000);
        for index in 0..2 {
            let group = &b.map(1).groups()[&g(index)];
            assert_eq!((group.replicas[&n(3)].role, group.primary()), (Role::Learner, Some(n(1))));
        }
        assert_eq!(b.told(), [(1, reply(1, written))]);
        assert_eq!((b.log(1, 0), b.log(2, 0).0), ((vec![1], 1), vec![1]));
    }

    #[test]
    fn a_member_that_was_taken_out_is_in_sync_again_when_it_holds_what_the_others_do() {
        let mut b = Bench::new(3);
        b.pool(2, &[1]);
        b.crash(3);
        let names = ["a", "b", "c"];
        (1..).zip(names).for_each(|(number, name)| b.ask(1, number, put(name, "x")));
        b.run(8000);
        assert_eq!((b.map(1).groups()[&g(0)].replicas[&n(3)].role, b.told().len()), (Role::Learner, 3));

        // 4.3, 3.5: it is sent the entries that it missed, asks for their
        // objects, and is promoted on the word of the primary
        b.start(3);
        b.run(8000);
        assert_eq!(b.map(1).groups()[&g(0)].replicas[&n(3)].role, Role::InSync);
        let read = |key: u32, name: &str| {
            b.hosts[&key].store.read(g(0), Request::Read { name: bytes(name), at: 0, len: 9 })
        };
        names.iter().for_each(|name| assert_eq!(read(3, name), read(1, name)));
        assert_eq!(b.log(3, 0), b.log(1, 0));
    }

    #[test]
    fn a_node_that_is_given_a_group_commits_the_entries_that_its_store_holds() {
        let mut b = Bench::new(3);
        b.pool(2, &[1]);
        b.ask(1, 1, put("a", "x"));
        b.told();
        // An entry that the others have made durable, and the primary has not
        b.hosts.get_mut(&1).unwrap().stuck = true;
        b.ask(1, 2, put("a", "y"));
        let written = b.written(0, 2);
        assert_eq!((b.told(), b.log(2, 0), b.log(3, 0)), (vec![], (vec![1, 2], 1), (vec![1, 2], 1)));
        b.crash(1);
        b.run(10_000);

        // G8: the node that the group goes to asks its store for the entry,
        // and commits it with the member that is left
        let heir = b.map(2).groups()[&g(0)].primary().expect("a primary").0;
        assert_eq!(b.told(), [(heir, reply(2, written))]);
        assert_eq!((b.log(2, 0), b.log(3, 0)), ((vec![1, 2], 2), (vec![1, 2], 2)));
    }

    #[test]
    fn a_primary_lets_go_of_a_group_that_is_to_leave_its_node() {
        let group = group::Tuning { steady: ms(1000), ..cfg().group };
        let mut b = Bench::with(4, Config { group, ..cfg() });
        let replicas: BTreeMap<NodeId, u8> = (1..=3).map(|id| (n(id), 1)).collect();
        let policy = Policy { copies: 3, min: 2, apart: Apart::Host };
        b.change(Change::CreatePool { name: "data".into(), key: KEY, policy, groups: vec![(replicas, n(1))] });
        b.ask(1, 1, put("a", "x"));
        b.told();

        // 5, P2: the group goes to a member that stays, which serves it
        b.change(Change::State { node: n(1), state: StoreState::Draining });
        b.run(3000);
        let next = b.map(1).groups()[&g(0)].primary().expect("a primary");
        assert!(next == n(2) || next == n(3), "{next:?} leads");
        b.ask(next.0, 2, put("a", "y"));
        assert_eq!(b.told(), [(next.0, reply(2, b.written(0, 2)))]);
    }

    #[test]
    fn a_group_goes_to_the_store_that_is_to_lead_it_when_it_has_been_as_it_is_for_a_while() {
        let group = group::Tuning { steady: ms(4000), ..cfg().group };
        let mut b = Bench::with(3, Config { group, ..cfg() });
        b.pool(2, &[1, 1]);
        let groups = |b: &Bench| [0, 1].map(|index| b.map(1).groups()[&g(index)].clone());
        let led = |b: &Bench| groups(b).map(|group| group.primary().expect("a primary").0);

        // 5: placement has the second store lead a group, as the first does
        assert_eq!((groups(&b).map(|group| group.home), led(&b)), ([n(2), n(1)], [1, 1]));
        b.run(2500);
        assert_eq!(led(&b), [1, 1]);
        b.run(2000);
        assert_eq!(led(&b), [2, 1]);
        b.ask(2, 1, put(&name(0), "x"));
        assert_eq!(b.told(), [(2, reply(1, b.written(0, 1)))]);
    }

    #[test]
    fn a_node_that_is_about_to_stop_has_another_lead_the_authority() {
        let mut b = Bench::new(3);
        let leads = |b: &Bench, key: u32| b.node(key).authority().raft().is_leader();
        assert!(leads(&b, 1));
        let host = b.hosts.get_mut(&1).unwrap();
        assert!(host.node.as_mut().unwrap().resign(b.now, &mut host.io));
        b.pump();
        assert!(!leads(&b, 1) && (leads(&b, 2) || leads(&b, 3)));
    }

    #[test]
    fn an_operation_is_done_by_the_group_that_its_object_is_in() {
        let mut b = Bench::new(3);
        b.pool(2, &[1, 2]);
        let (first, second) = (name(0), name(1));
        b.ask(1, 1, put(&first, "x"));
        b.ask(2, 2, put(&second, "y"));
        assert_eq!(b.told(), [(1, reply(1, b.written(0, 1))), (2, reply(2, b.written(1, 1)))]);
        b.run(100);
        for key in 1..=3 {
            assert_eq!((b.log(key, 0), b.log(key, 1)), ((vec![1], 1), (vec![2], 1)));
        }

        b.ask(2, 3, Op::Read { name: bytes(&second), at: 0, len: 9 });
        let Ok(Done::Written { version }) = b.written(1, 1) else { unreachable!() };
        assert_eq!(b.told(), [(2, reply(3, Ok(Done::Read { blob: Some((bytes("y"), 1, version)) })))]);
    }

    #[test]
    fn a_node_that_does_not_lead_the_group_says_so_with_the_epoch_of_its_map() {
        let mut b = Bench::new(3);
        b.pool(2, &[1, 2]);
        let not_primary = Err(Error::NotPrimary { epoch: b.map(2).epoch() });
        b.ask(2, 1, put(&name(0), "x"));
        // A pool that the map has not is nobody's
        let request = client::Message::Request { id: rid(2), pool: PoolId(7), op: put(&name(0), "x") };
        b.step(USER, 1, Message::Client(request));
        assert_eq!(b.told(), [(2, reply(1, not_primary.clone())), (1, reply(2, not_primary))]);
        assert_eq!(b.log(1, 0).0, []);
    }

    #[test]
    fn an_operation_that_is_too_large_is_refused_wherever_it_arrives() {
        let mut b = Bench::new(3);
        b.pool(2, &[1, 2]);
        let large = "x".repeat(17);
        b.ask(1, 1, put(&name(0), &large));
        b.ask(2, 2, put(&name(0), &large));
        assert_eq!(b.told(), [(1, reply(1, Err(Error::TooLarge))), (2, reply(2, Err(Error::TooLarge)))]);
        assert_eq!(b.log(1, 0).0, []);
    }

    #[test]
    fn a_client_is_sent_the_map_when_its_own_is_older() {
        let mut b = Bench::new(3);
        let epoch = b.map(2).epoch();
        let wants = |have: Epoch| Message::Client(client::Message::MapRequest { client: 7, have });
        b.step(USER, 2, wants(Epoch(epoch.0 - 1)));
        b.step(USER, 2, wants(epoch));
        let told = b.told();
        let (2, client::Message::Map { epoch: at, map: Some(map) }) = &told[0] else { panic!("no map: {told:?}") };
        assert_eq!((*at, wire::unpack::<Map>(&map.0).as_ref()), (epoch, Ok(b.map(2))));
        assert_eq!(told[1..], [(2, client::Message::Map { epoch, map: None })]);
    }

    fn append(b: &Bench, epoch: Epoch, prev: u64, number: u64) -> Message {
        let action = Action::Put;
        let entry = Entry { epoch: b.map(1).groups()[&g(0)].epoch, request: rid(number), name: bytes("a"), action };
        let prev_epoch = if prev == 0 { Epoch(0) } else { entry.epoch };
        let body = Body::Append { prev, prev_epoch, entries: vec![(entry, Some(bytes("x")))], commit: 0 };
        Message::Group { group: g(0), epoch, incarnation: Incarnation(1), body }
    }

    #[test]
    fn a_message_of_another_epoch_of_the_group_is_not_for_the_replica() {
        let mut b = Bench::new(3);
        b.pool(2, &[1, 2]);
        let epoch = b.map(1).groups()[&g(0)].epoch;
        b.quiet = true;
        b.step(n(1), 2, append(&b, Epoch(epoch.0 + 1), 0, 1));
        b.step(n(1), 2, append(&b, Epoch(epoch.0 - 1), 0, 1));
        assert_eq!(b.log(2, 0).0, []);
        b.step(n(1), 2, append(&b, epoch, 0, 1));
        assert_eq!(b.log(2, 0).0, [1]);
    }

    #[test]
    fn a_node_acts_for_no_group_before_the_map_has_its_start() {
        let mut b = Bench::new(3);
        b.pool(2, &[1, 1]);
        b.ask(1, 1, put(&name(0), "x"));
        b.run(100);
        b.told();
        let epoch = b.map(1).groups()[&g(0)].epoch;

        // It starts again, and nobody hears it: it follows the map, which
        // does not have this start
        b.crash(3);
        b.mute = Some(3);
        b.start(3);
        b.run(1000);
        b.step(n(1), 3, append(&b, epoch, 1, 2));
        assert!(!b.node(3).authority().registered() && b.node(3).group(g(0)).is_none());
        assert_eq!(b.log(3, 0), (vec![1], 1));

        // Then the map has it: the node reads what its store holds, and the
        // primary knows whom it speaks to
        b.mute = None;
        b.run(3000);
        let replica = b.group(3, 0);
        assert_eq!((replica.end(), replica.commit(), replica.config().epoch), (1, 1, epoch));
        assert_eq!(b.group(1, 0).config().replicas[&n(3)], (Role::InSync, Incarnation(2)));
        b.ask(1, 2, put(&name(0), "y"));
        assert_eq!(b.told(), [(1, reply(2, b.written(0, 2)))]);
        b.run(100);
        assert_eq!((b.log(2, 0), b.log(3, 0)), ((vec![1, 2], 2), (vec![1, 2], 2)));
    }

    #[test]
    fn while_its_store_reads_a_replica_a_node_says_busy() {
        let mut b = Bench::new(1);
        b.pool(1, &[1]);
        b.ask(1, 1, put("a", "x"));
        b.told();

        b.crash(1);
        b.hosts.get_mut(&1).unwrap().stuck = true;
        b.start(1);
        b.run(6000);
        assert!(b.node(1).authority().holds_lease(b.now) && b.node(1).group(g(0)).is_none());
        b.ask(1, 2, put("a", "y"));
        assert_eq!(b.told(), [(1, reply(2, Err(Error::Busy)))]);

        // It leads the group again, in a new epoch of it, and its log has
        // nothing that is not committed
        b.hosts.get_mut(&1).unwrap().stuck = false;
        b.pump();
        b.ask(1, 2, put("a", "y"));
        assert_eq!(b.told(), [(1, reply(2, b.written(0, 2)))]);
        assert_eq!(b.log(1, 0), (vec![1, 2], 2));
    }

    #[test]
    fn a_primary_that_starts_again_commits_the_entries_that_its_store_holds() {
        let mut b = Bench::new(1);
        b.pool(1, &[1]);
        b.ask(1, 1, put("a", "x"));
        b.told();
        // An entry that was durable when the node stopped, and not committed
        let epoch = b.map(1).groups()[&g(0)].epoch;
        let entry = Entry { epoch, request: rid(2), name: bytes("a"), action: Action::Put };
        let store = &mut b.hosts.get_mut(&1).unwrap().store;
        store.request(g(0), Request::Append { entries: vec![(entry, Payload::Inline(bytes("y")))] });
        store.flush(store.asked());
        b.crash(1);
        b.start(1);
        b.run(6000);

        // G8: its store is asked for it, and with it committed the node
        // serves the group
        let written = reply(2, Ok(Done::Written { version: Version { epoch, seq: 2 } }));
        assert_eq!((b.log(1, 0), b.told()), ((vec![1, 2], 2), vec![(1, written)]));
        b.ask(1, 3, Op::Read { name: bytes("a"), at: 0, len: 9 });
        let blob = Some((bytes("y"), 1, Version { epoch, seq: 2 }));
        assert_eq!(b.told(), [(1, reply(3, Ok(Done::Read { blob })))]);
    }

    #[test]
    fn a_replica_that_starts_again_asks_for_what_its_store_lists_as_missing() {
        let mut b = Bench::new(3);
        b.pool(2, &[1]);
        let names = ["a", "b", "c"];
        (1..).zip(names).for_each(|(number, name)| b.ask(1, number, put(name, "x")));
        b.run(1000);
        // Objects that are not as the others have them: more than the store
        // names at a time
        let missing = Request::Missing { from: NameHash(0), limit: u32::MAX };
        let store = &mut b.hosts.get_mut(&3).unwrap().store;
        names.iter().for_each(|name| drop(store.request(g(0), Request::Differs { object: put(name, "").object() })));
        store.flush(store.asked());
        let Answer::Missing(listed, None) = store.read(g(0), missing.clone()) else { panic!("not all") };
        assert_eq!(listed.len(), 3);
        b.crash(3);
        // Its store answers when nothing else comes for the replica
        b.hosts.get_mut(&3).unwrap().stuck = true;
        b.start(3);
        b.run(6000);
        (b.quiet, b.hosts.get_mut(&3).unwrap().stuck) = (true, false);
        b.pump();
        // 4.3
        assert_eq!(b.hosts[&3].store.read(g(0), missing), Answer::Missing(vec![], None));
        let read = Request::Read { name: bytes("c"), at: 0, len: 9 };
        assert_eq!(b.hosts[&3].store.read(g(0), read.clone()), b.hosts[&1].store.read(g(0), read));
    }

    #[test]
    fn without_its_lease_a_node_leads_no_group_and_goes_on_when_it_has_it_again() {
        let mut b = Bench::new(3);
        b.pool(2, &[1, 1]);
        // The others have the entry, and have not said so
        for key in 2..=3 {
            b.hosts.get_mut(&key).unwrap().stuck = true;
        }
        b.ask(1, 1, put(&name(0), "x"));
        assert_eq!(b.told(), []);

        // P1: the lease runs out, and then they say so
        b.quiet = true;
        b.now = b.now + ms(4200);
        for key in 2..=3 {
            b.hosts.get_mut(&key).unwrap().stuck = false;
        }
        b.pump();
        assert!(!b.node(1).authority().holds_lease(b.now));
        assert_eq!((b.log(2, 0).0, b.log(3, 0).0, b.group(1, 0).commit(), b.told()), (vec![1], vec![1], 0, vec![]));
        b.ask(1, 2, put(&name(0), "y"));
        assert_eq!(b.told(), [(1, reply(2, Err(Error::Busy)))]);

        // No message for the group follows, and what it held back goes on
        // with the lease
        b.run(3000);
        assert!(b.node(1).authority().holds_lease(b.now));
        assert_eq!(b.told(), [(1, reply(1, b.written(0, 1)))]);
    }

    #[test]
    fn what_waited_for_the_lease_goes_on_as_soon_as_the_node_has_it_again() {
        let mut b = Bench::new(1);
        b.pool(1, &[1]);
        // The entry is durable when the lease has run out
        b.hosts.get_mut(&1).unwrap().stuck = true;
        b.ask(1, 1, put("a", "x"));
        b.quiet = true;
        b.now = b.now + ms(4200);
        b.hosts.get_mut(&1).unwrap().stuck = false;
        b.pump();
        assert!(!b.node(1).authority().holds_lease(b.now));
        assert_eq!((b.group(1, 0).durable(), b.group(1, 0).commit(), b.told()), (1, 0, vec![]));

        // Nothing else comes for the group: the entry is committed by what
        // gives the node its lease
        b.quiet = false;
        for _ in 0..100 {
            b.pump();
            if b.node(1).authority().holds_lease(b.now) {
                break;
            }
            b.now = b.node(1).deadline().expect("a node waits for something");
        }
        assert!(b.node(1).authority().holds_lease(b.now));
        assert_eq!(b.told(), [(1, reply(1, b.written(0, 1)))]);
    }

    #[test]
    fn a_node_that_did_nothing_for_a_while_takes_its_entries_for_no_older_than_that() {
        let group = group::Tuning { kept: 1, repeat: ms(8000), ..cfg().group };
        let mut b = Bench::with(1, Config { group, ..cfg() });
        b.pool(1, &[1]);
        let begins = |b: &Bench| match b.hosts[&1].store.read(g(0), Request::Load) {
            Answer::Loaded(loaded) => loaded.base,
            _ => panic!("no replica"),
        };
        let write = |b: &mut Bench, number: u64| {
            b.ask(1, number, put("a", "x"));
            begins(b)
        };
        // 3.7: a node that runs keeps an entry for as long as a client may
        // ask for it again, and no longer for all that the authority does
        // meanwhile
        (1..=3).for_each(|number| assert_eq!(write(&mut b, number), 0));
        b.run(7999);
        assert_eq!(write(&mut b, 4), 0);
        b.run(1);
        assert_eq!(write(&mut b, 5), 3);

        // One that does nothing for a quarter of that time may have been
        // stopped: what a client sent it meanwhile has waited for it. Its
        // store answers first, and by the clock two more entries are old
        b.run(6000);
        b.hosts.get_mut(&1).unwrap().stuck = true;
        write(&mut b, 6);
        (b.quiet, b.now) = (true, b.now + ms(2000));
        assert!(b.node(1).authority().holds_lease(b.now));
        b.hosts.get_mut(&1).unwrap().stuck = false;
        b.pump();
        assert_eq!((b.log(1, 0), begins(&b)), ((vec![4, 5, 6], 6), 3));
        // It keeps what it holds for as long again
        b.run(0);
        assert_eq!(write(&mut b, 7), 3);
        b.run(7999);
        assert_eq!(write(&mut b, 8), 3);
        b.run(1);
        assert_eq!(write(&mut b, 9), 7);
    }

    #[test]
    fn a_node_that_has_stopped_does_nothing_more_for_its_groups() {
        let mut b = Bench::new(3);
        b.pool(2, &[1, 1]);
        let epoch = b.map(1).groups()[&g(0)].epoch;

        // The map changes by a command that the third node cannot read. The
        // map that it stopped at has its start
        b.garble = Some(n(3));
        let about = About { name: "second".into(), max_copies: 1, ..About::default() };
        b.change(Change::Describe { node: n(2), about });
        assert_eq!(b.node(3).authority().fault(), Some(Fault::Unreadable));
        assert!(b.node(3).authority().registered());

        b.step(n(1), 3, append(&b, epoch, 0, 1));
        assert_eq!(b.log(3, 0).0, []);
    }

    #[test]
    fn a_node_that_the_map_has_another_start_of_does_nothing_for_its_groups() {
        let mut b = Bench::new(3);
        b.pool(2, &[1, 1]);

        // A daemon on a copy of the third node's records registers
        let copy = b.hosts[&3].store.records().iter().map(|(key, value)| RecordOp::Put(*key, value.clone()));
        b.add(13, copy.collect());
        b.run(3000);
        assert_eq!(b.node(3).authority().fault(), Some(Fault::Fenced));
        assert_eq!(b.map(1).nodes()[&n(3)].incarnation, Incarnation(2));

        // What the primary sends to the node arrives at both, and the one
        // that the map has no more takes none of it
        b.ask(1, 1, put(&name(0), "x"));
        assert_eq!(b.told(), [(1, reply(1, b.written(0, 1)))]);
        assert_eq!((b.log(3, 0).0, b.log(13, 0).0), (vec![], vec![1]));
    }
}
