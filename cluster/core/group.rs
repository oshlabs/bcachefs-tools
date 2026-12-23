// SPDX-License-Identifier: GPL-2.0

//! One replica of one group (doc/cluster/protocol.md, 3): its log, and where
//! the map names it primary, the writes and the reads of the group.
//!
//! A replica is handed its group as the map has it, what the other replicas
//! send, what its store answers, and with each of these the time and when
//! the node's lease runs out. It hands back messages, requests of the store
//! and replies to clients. Of the authority and the map it holds nothing, so
//! that a node can run its groups apart from them.
//!
//! The rules are those of protocol.md, as cluster/spec/group.qnt checked
//! them. A primary that starts with entries in its log that are not
//! committed (3.6) is not here yet: it serves nothing.

use alloc::collections::{BTreeMap, VecDeque};
use alloc::vec;
use alloc::vec::Vec;
use core::mem;

use crate::ids::{Epoch, Incarnation, NodeId};
use crate::map::{Named, Role};
use crate::object::{Action, Done, Error, Op, RequestId, Version};
use crate::store::{self, Answer, Entry, Loaded, Payload};
use crate::time::{Duration, Instant};
use crate::wire::{self, Bytes};
use crate::wire_sum;

/// What the replicas of a group send each other (8).
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Body {
    /// The primary's entries after @prev, which is an entry of @prev_epoch,
    /// each with the bytes of its write; and the primary's commit point.
    Append { prev: u64, prev_epoch: Epoch, entries: Vec<(Entry, Option<Bytes>)>, commit: u64 },
    /// How far the replica's log is durable and equal to the primary's (G3),
    /// and the commit point that it knows.
    Ack { end: u64, commit: u64 },
}

wire_sum!(Body { Append = 1 { prev, prev_epoch, entries, commit }, Ack = 2 { end, commit } });

/// A group as the map has it (3.1).
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Config {
    pub epoch:    Epoch,
    /// None while the group is released.
    pub primary:  Option<Named>,
    /// With each, the start of its node that the map knows.
    pub replicas: BTreeMap<NodeId, (Role, Incarnation)>,
    /// Of the pool: with fewer in sync the group commits nothing (3.5).
    pub min:      u8,
}

/// What a node sets for its groups.
#[derive(Clone, Debug)]
pub struct Tuning {
    /// A replica that is behind and silent for this long is sent its
    /// entries again (4.2).
    pub resend: Duration,
    /// How long a commit point waits for an entry to travel with.
    pub idle:   Duration,
    /// How many entries, and bytes of their writes, may wait to be
    /// committed. A write beyond them waits for room,
    pub window: usize,
    pub bytes:  usize,
    /// and beyond so many that wait, it is told to come again.
    pub queue:  usize,
}

#[derive(Default, Debug)]
pub struct Out {
    pub send:  Vec<(NodeId, Body)>,
    /// For the store, in this order, each with the number that its answer
    /// comes back under.
    pub ask:   Vec<(u64, store::Request)>,
    pub reply: Vec<(RequestId, Result<Done, Error>)>,
}

#[derive(Clone)]
struct Peer {
    /// What it has acknowledged in this epoch,
    acked:  u64,
    /// and the commit point it has said it knows.
    commit: u64,
    /// When it is sent the commit point, if no entry has taken it there,
    tell:   Option<Instant>,
    /// and when it is sent what it has not acknowledged, if it stays silent.
    resend: Option<Instant>,
}

struct Lead {
    /// G8: the log that the primary started with is committed.
    serving: bool,
    peers:   BTreeMap<NodeId, Peer>,
    /// The entries after the commit point, with the bytes of their writes,
    held:    VecDeque<(Entry, Option<Bytes>)>,
    /// how many bytes that is,
    bytes:   usize,
    /// and the writes that wait for room among them.
    waiting: VecDeque<(Entry, Option<Bytes>)>,
    /// The reads that the store has yet to answer, by the number each was
    /// asked under.
    reads:   BTreeMap<u64, RequestId>,
}

pub struct Group {
    tuning: Tuning,
    me:     Named,
    config: Config,

    /// Where each run of entries of one epoch begins. The first is the entry
    /// that the log begins after: of that one the replica holds the epoch
    /// and no more.
    epochs:   BTreeMap<u64, Epoch>,
    end:      u64,
    /// The request of each entry (3.7).
    requests: BTreeMap<RequestId, u64>,
    /// Of the appends and truncations asked of the store, how many are
    /// durable; and for each that is not, how much of the log as it is now
    /// will be durable when it is.
    flushed:  u64,
    pending:  VecDeque<u64>,
    durable:  u64,
    /// How far the log is known to equal that of the primary of this epoch,
    /// and how far the primary has been told so.
    matched:  u64,
    told:     u64,
    /// The store is asked to apply as soon as this moves.
    commit:   u64,

    lead:  Option<Lead>,
    asked: u64,
}

impl Group {
    /// A replica as its store has it: new, or with the entries of its log
    /// when the node has started again.
    pub fn new(tuning: Tuning, me: Named, config: Config, now: Instant, loaded: &Loaded, log: &[Entry]) -> Group {
        let mut g = Group {
            tuning,
            me,
            config,
            epochs: BTreeMap::from([(loaded.base, loaded.base_epoch)]),
            end: loaded.base,
            requests: BTreeMap::new(),
            flushed: 0,
            pending: VecDeque::new(),
            durable: loaded.end,
            matched: 0,
            told: 0,
            commit: loaded.applied,
            lead: None,
            asked: 0,
        };
        log.iter().for_each(|entry| g.grow(entry));
        g.lead = g.lead(now);
        g
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn end(&self) -> u64 {
        self.end
    }

    pub fn durable(&self) -> u64 {
        self.durable
    }

    pub fn commit(&self) -> u64 {
        self.commit
    }

    /// P1 and G8: whether the replica may act as the group's primary.
    pub fn leads(&self, now: Instant, lease: Instant) -> bool {
        now < lease && self.lead.as_ref().is_some_and(|lead| lead.serving)
    }

    pub fn deadline(&self) -> Option<Instant> {
        self.lead.as_ref()?.peers.values().flat_map(|peer| [peer.tell, peer.resend]).flatten().min()
    }

    fn epoch_at(&self, seq: u64) -> Epoch {
        *self.epochs.range(..=seq).next_back().expect("an entry that the log has, or begins after").1
    }

    fn below_minimum(&self) -> bool {
        self.config.replicas.values().filter(|(role, _)| *role == Role::InSync).count() < self.config.min as usize
    }

    fn lead(&self, now: Instant) -> Option<Lead> {
        let serving = self.commit == self.end;
        let peer = Peer { acked: 0, commit: 0, tell: None, resend: serving.then_some(now) };
        let peers = self.config.replicas.keys().filter(|node| **node != self.me.node);
        (self.config.primary == Some(self.me)).then(|| Lead {
            serving,
            peers: peers.map(|node| (*node, peer.clone())).collect(),
            held: VecDeque::new(),
            bytes: 0,
            waiting: VecDeque::new(),
            reads: BTreeMap::new(),
        })
    }

    /// The map has changed the group, or has another start of one of its
    /// replicas.
    pub fn configure(&mut self, now: Instant, config: Config) {
        let before = mem::replace(&mut self.config, config);
        if before.epoch != self.config.epoch {
            // A role belongs to one epoch (P1), and so does what was compared
            // and acknowledged in it (G7)
            (self.matched, self.told) = (0, 0);
            self.lead = self.lead(now);
        } else if let Some(lead) = &mut self.lead {
            // 4.2: a replica that has started again knows the commit point
            // no more, and may have lost entries that were on their way
            let started = |node: &NodeId| before.replicas.get(node) != self.config.replicas.get(node);
            for (_, peer) in lead.peers.iter_mut().filter(|(node, _)| started(node)) {
                (peer.commit, peer.resend) = (0, Some(now));
            }
        }
    }

    fn ask(&mut self, request: store::Request, out: &mut Out) -> u64 {
        self.asked += 1;
        out.ask.push((self.asked, request));
        self.asked
    }

    fn grow(&mut self, entry: &Entry) {
        if self.epoch_at(self.end) != entry.epoch {
            self.epochs.insert(self.end + 1, entry.epoch);
        }
        self.end += 1;
        self.requests.insert(entry.request, self.end);
    }

    fn push(&mut self, entries: Vec<(Entry, Option<Bytes>)>, out: &mut Out) {
        entries.iter().for_each(|(entry, _)| self.grow(entry));
        self.pending.push_back(self.end);
        let payload = |bytes: Option<Bytes>| bytes.map_or(Payload::Absent, Payload::Inline);
        let entries = entries.into_iter().map(|(entry, bytes)| (entry, payload(bytes))).collect();
        self.ask(store::Request::Append { entries }, out);
    }

    /// G2: the entries after @end go.
    fn cut(&mut self, end: u64, out: &mut Out) {
        self.epochs.split_off(&(end + 1));
        self.end = end;
        self.requests.retain(|_, seq| *seq <= end);
        // What was durable of the tail is durable of nothing that the log
        // has now
        self.pending.iter_mut().for_each(|durable| *durable = (*durable).min(end));
        self.pending.push_back(end);
        self.durable = self.durable.min(end);
        self.matched = self.matched.min(end);
        self.ask(store::Request::Truncate { end }, out);
    }

    /// G5: the entries up to @point are applied.
    fn apply(&mut self, point: u64, out: &mut Out) {
        if point > self.commit {
            self.commit = point;
            self.ask(store::Request::Apply { upto: point }, out);
        }
    }

    /// The store's word that the first @count of the appends and truncations
    /// asked of it are durable.
    pub fn flushed(&mut self, now: Instant, lease: Instant, count: u64, out: &mut Out) {
        while self.flushed < count {
            let Some(durable) = self.pending.pop_front() else { break };
            self.flushed += 1;
            self.durable = durable;
        }
        if self.matched.min(self.durable) > self.told {
            self.acknowledge(out);
        }
        self.advance(now, lease, out);
    }

    /// G3: the primary is told how far the log is durable and compared with
    /// its own. That is not the end of the log, which may have a tail that
    /// an earlier primary left.
    fn acknowledge(&mut self, out: &mut Out) {
        let Some(primary) = self.config.primary.filter(|primary| *primary != self.me) else { return };
        self.told = self.matched.min(self.durable);
        out.send.push((primary.node, Body::Ack { end: self.told, commit: self.commit }));
    }

    /// A message of the epoch that the group is in, from @from in the start
    /// of its node that is @incarnation.
    pub fn step(
        &mut self,
        now: Instant,
        lease: Instant,
        from: NodeId,
        incarnation: Incarnation,
        body: Body,
        out: &mut Out,
    ) {
        match body {
            Body::Append { prev, prev_epoch, entries, commit } => {
                let named = Named { node: from, incarnation };
                if self.config.primary == Some(named) && named != self.me {
                    self.appended(prev, prev_epoch, entries, commit, out);
                }
            }
            Body::Ack { end, commit } => {
                let known = self.config.replicas.get(&from).is_some_and(|(_, start)| *start == incarnation);
                let Some(peer) = self.lead.as_mut().and_then(|lead| lead.peers.get_mut(&from)) else { return };
                // What it has not compared with this log it cannot speak of
                if !known || end > self.end {
                    return;
                }
                peer.acked = peer.acked.max(end);
                peer.commit = peer.commit.max(commit);
                let behind = peer.acked < self.end || peer.commit < self.commit;
                peer.resend = behind.then_some(now + self.tuning.resend);
                self.advance(now, lease, out);
            }
        }
    }

    /// G2, of entries from the primary of the epoch that the replica is in
    /// (G7).
    fn appended(
        &mut self,
        prev: u64,
        prev_epoch: Epoch,
        entries: Vec<(Entry, Option<Bytes>)>,
        commit: u64,
        out: &mut Out,
    ) {
        let base = *self.epochs.first_key_value().expect("where the log begins").0;
        if prev < base || prev > self.end || self.epoch_at(prev) != prev_epoch {
            return;
        }
        let last = prev + entries.len() as u64;
        let held = |seq: u64, entry: &Entry| seq <= self.end && self.epoch_at(seq) == entry.epoch;
        if let Some(new) = (prev + 1..).zip(&entries).position(|(seq, (entry, _))| !held(seq, entry)) {
            let keep = prev + new as u64;
            if keep < self.end {
                // Nothing at or below the commit point goes, and no primary
                // that follows the rules asks for it (I3)
                if keep < self.commit {
                    return;
                }
                self.cut(keep, out);
            }
            self.push(entries.into_iter().skip(new).collect(), out);
        }
        self.matched = self.matched.max(last);
        // Beyond what was compared, the log may be another's
        self.apply(commit.min(last), out);
        self.acknowledge(out);
    }

    /// G4 and G6: what every member of the in-sync set has made durable is
    /// committed, and whoever asked for it is told.
    fn advance(&mut self, now: Instant, lease: Instant, out: &mut Out) {
        if !self.leads(now, lease) || self.below_minimum() {
            return;
        }
        let Group { config, lead, .. } = self;
        let lead = lead.as_mut().expect("it leads");
        let in_sync = |node: &NodeId| config.replicas.get(node).is_some_and(|(role, _)| *role == Role::InSync);
        let others = lead.peers.iter().filter(|(node, _)| in_sync(node)).map(|(_, peer)| peer.acked);
        let point = others.fold(self.durable, u64::min);
        for seq in self.commit + 1..=point {
            let (entry, bytes) = lead.held.pop_front().expect("the entries after the commit point");
            lead.bytes -= bytes.map_or(0, |bytes| bytes.0.len());
            let version = Version { epoch: entry.epoch, seq };
            out.reply.push((entry.request, Ok(Done::Written { version })));
        }
        if point > self.commit {
            // The others learn of it with the next entry, or by itself if
            // none follows soon (3.3)
            let soon = now + self.tuning.idle;
            lead.peers.values_mut().for_each(|peer| peer.tell = peer.tell.or(Some(soon)));
        }
        self.apply(point, out);
        while self.room() {
            let Some((entry, bytes)) = self.lead.as_mut().and_then(|lead| lead.waiting.pop_front()) else { break };
            self.write(now, entry, bytes, out);
        }
    }

    fn room(&self) -> bool {
        self.lead.as_ref().is_some_and(|lead| lead.held.len() < self.tuning.window && lead.bytes < self.tuning.bytes)
    }

    /// G1: an entry of this epoch after the last, sent at once to every
    /// replica while the store makes it durable here.
    fn write(&mut self, now: Instant, entry: Entry, bytes: Option<Bytes>, out: &mut Out) {
        let (prev, prev_epoch, commit) = (self.end, self.epoch_at(self.end), self.commit);
        self.push(vec![(entry.clone(), bytes.clone())], out);
        let lead = self.lead.as_mut().expect("it leads");
        for (node, peer) in &mut lead.peers {
            let entries = vec![(entry.clone(), bytes.clone())];
            out.send.push((*node, Body::Append { prev, prev_epoch, entries, commit }));
            peer.tell = None;
            peer.resend = peer.resend.or(Some(now + self.tuning.resend));
        }
        lead.bytes += bytes.as_ref().map_or(0, |bytes| bytes.0.len());
        lead.held.push_back((entry, bytes));
    }

    /// What a client asks of the group's primary (3.3, 3.4).
    pub fn request(&mut self, now: Instant, lease: Instant, id: RequestId, op: Op, out: &mut Out) {
        if !self.leads(now, lease) {
            return out.reply.push((id, Err(Error::Busy)));
        }
        let (name, action, bytes) = match op {
            Op::Put { name, data } => (name, Action::Put, Some(data)),
            Op::Write { name, at, data } => (name, Action::Write { at }, Some(data)),
            Op::Delete { object } => (object.name, Action::Delete { kind: object.kind }, None),
            Op::Batch { name, batch } => (name, Action::Batch, Some(Bytes(wire::encode(&batch, wire::VERSION)))),
            Op::Read { name, at, len } => return self.read(id, store::Request::Read { name, at, len }, out),
            Op::Stat { object } => return self.read(id, store::Request::Stat { object }, out),
            Op::Get { name, keys } => return self.read(id, store::Request::Get { name, keys }, out),
            Op::Scan { name, from, to, limit } => {
                return self.read(id, store::Request::ScanKeys { name, from, to, limit }, out);
            }
        };
        // 3.7: a request has one entry, and one answer
        if let Some(seq) = self.requests.get(&id) {
            if *seq <= self.commit {
                let version = Version { epoch: self.epoch_at(*seq), seq: *seq };
                out.reply.push((id, Ok(Done::Written { version })));
            }
            return;
        }
        let waiting = &self.lead.as_ref().expect("it leads").waiting;
        if waiting.iter().any(|(entry, _)| entry.request == id) {
            return;
        }
        let entry = Entry { epoch: self.config.epoch, request: id, name, action };
        if self.below_minimum() {
            out.reply.push((id, Err(Error::BelowMinimum)));
        } else if self.room() {
            self.write(now, entry, bytes, out);
        } else if waiting.len() < self.tuning.queue {
            self.lead.as_mut().expect("it leads").waiting.push_back((entry, bytes));
        } else {
            out.reply.push((id, Err(Error::Busy)));
        }
    }

    /// 3.4: the store is asked at once. It has been asked to apply whatever
    /// is committed, so what it reads has every entry that was answered.
    fn read(&mut self, id: RequestId, request: store::Request, out: &mut Out) {
        let asked = self.ask(request, out);
        self.lead.as_mut().expect("it leads").reads.insert(asked, id);
    }

    /// What the store answers to the request that was asked under @asked.
    pub fn answer(&mut self, now: Instant, lease: Instant, asked: u64, answer: Answer, out: &mut Out) {
        let Some(id) = self.lead.as_mut().and_then(|lead| lead.reads.remove(&asked)) else { return };
        let done = match answer {
            // A node that was stopped for a while finds here that its lease
            // has run out (10): another may lead by now, and have written
            _ if !self.leads(now, lease) => Err(Error::Busy),
            Answer::Read(Ok(blob)) => Ok(Done::Read { blob }),
            Answer::Stat(Ok(object)) => Ok(Done::Stat { object }),
            Answer::Got(Ok(values)) => Ok(Done::Got { values }),
            Answer::Keys(Ok(keys)) => Ok(Done::Keys { keys }),
            _ => Err(Error::Busy),
        };
        out.reply.push((id, done));
    }

    /// The entries after what @to has acknowledged, with the commit point.
    /// An in-sync member holds what is committed (I3).
    fn stream(&self, lead: &Lead, to: NodeId) -> Body {
        let prev = lead.peers[&to].acked.max(self.commit);
        let entries = lead.held.iter().skip((prev - self.commit) as usize).cloned().collect();
        Body::Append { prev, prev_epoch: self.epoch_at(prev), entries, commit: self.commit }
    }

    /// What is due by the clock, and what waited for the lease.
    pub fn tick(&mut self, now: Instant, lease: Instant, out: &mut Out) {
        let leads = self.leads(now, lease);
        let Some(mut lead) = self.lead.take() else { return };
        let due = |at: Option<Instant>| at.is_some_and(|at| at <= now);
        let late: Vec<NodeId> =
            lead.peers.iter().filter(|(_, peer)| due(peer.tell) || due(peer.resend)).map(|(node, _)| *node).collect();
        for node in late {
            if leads {
                out.send.push((node, self.stream(&lead, node)));
            }
            let peer = lead.peers.get_mut(&node).expect("a peer");
            (peer.tell, peer.resend) = (None, Some(now + self.tuning.resend));
        }
        self.lead = Some(lead);
        self.advance(now, lease, out);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{GroupId, PoolId};
    use crate::model::Model;
    use crate::msg::Message;
    use crate::object::{HashKey, Kind, ObjectId};
    use crate::store::{Event, Request};

    const GROUP: GroupId = GroupId { pool: PoolId(0), index: 0 };

    fn n(id: u32) -> NodeId {
        NodeId(id)
    }

    fn ms(millis: u64) -> Duration {
        Duration::from_millis(millis)
    }

    fn bytes(s: &str) -> Bytes {
        Bytes(s.as_bytes().to_vec())
    }

    fn rid(number: u64) -> RequestId {
        RequestId { client: 7, number }
    }

    fn put(name: &str, data: &str) -> Op {
        Op::Put { name: bytes(name), data: bytes(data) }
    }

    fn written(epoch: u64, seq: u64) -> Result<Done, Error> {
        Ok(Done::Written { version: Version { epoch: Epoch(epoch), seq } })
    }

    fn entry(epoch: u64, number: u64) -> (Entry, Option<Bytes>) {
        (Entry { epoch: Epoch(epoch), request: rid(number), name: bytes("a"), action: Action::Put }, Some(bytes("x")))
    }

    fn append(prev: u64, prev_epoch: u64, entries: Vec<(Entry, Option<Bytes>)>, commit: u64) -> Body {
        Body::Append { prev, prev_epoch: Epoch(prev_epoch), entries, commit }
    }

    fn tuning() -> Tuning {
        Tuning { resend: ms(100), idle: ms(10), window: 4, bytes: 1 << 20, queue: 2 }
    }

    fn start(node: u32) -> Named {
        Named { node: n(node), incarnation: Incarnation(1) }
    }

    /// Three replicas in sync, the first of them the primary, of a pool
    /// that wants two.
    fn config(epoch: u64) -> Config {
        let replicas = (1..=3).map(|node| (n(node), (Role::InSync, Incarnation(1)))).collect();
        Config { epoch: Epoch(epoch), primary: Some(start(1)), replicas, min: 2 }
    }

    const NEW: Loaded = Loaded { base: 0, base_epoch: Epoch(0), end: 0, applied: 0, cursor: None };

    struct Replica {
        group:   Group,
        store:   Model,
        /// What the store has answered, and the replica has not been handed.
        answers: VecDeque<(u64, Answer)>,
    }

    /// The replicas of one group, each on a store of its own. Nothing moves
    /// by itself: a test hands on what was sent, has a store flush, and lets
    /// time pass.
    struct Bench {
        now:      Instant,
        lease:    Instant,
        replicas: BTreeMap<NodeId, Replica>,
        sent:     VecDeque<(NodeId, NodeId, Body)>,
        replies:  Vec<(RequestId, Result<Done, Error>)>,
    }

    impl Bench {
        fn new() -> Bench {
            let now = Instant::from_nanos(1_000_000_000);
            let replica = |node: u32| {
                let mut store = Model::default();
                store.request(GROUP, Request::Create { key: HashKey([0; 16]) });
                let group = Group::new(tuning(), start(node), config(1), now, &NEW, &[]);
                (n(node), Replica { group, store, answers: VecDeque::new() })
            };
            let replicas = (1..=3).map(replica).collect();
            let mut b = Bench { now, lease: now + ms(3_600_000), replicas, sent: VecDeque::new(), replies: Vec::new() };
            // A primary that starts asks where the others are
            b.pass(ms(0));
            b.run();
            b
        }

        fn at(&mut self, node: u32, call: impl FnOnce(&mut Group, Instant, Instant, &mut Out)) {
            let mut out = Out::default();
            let replica = self.replicas.get_mut(&n(node)).expect("a replica");
            call(&mut replica.group, self.now, self.lease, &mut out);
            for (asked, request) in out.ask {
                replica.answers.push_back((asked, replica.store.request(GROUP, request)));
            }
            self.sent.extend(out.send.into_iter().map(|(to, body)| (n(node), to, body)));
            self.replies.extend(out.reply);
        }

        fn ask(&mut self, number: u64, op: Op) {
            self.at(1, |group, now, lease, out| group.request(now, lease, rid(number), op, out));
        }

        /// The next message arrives.
        fn deliver(&mut self) {
            let (from, to, body) = self.sent.pop_front().expect("a message on its way");
            self.at(to.0, |group, now, lease, out| group.step(now, lease, from, Incarnation(1), body, out));
        }

        /// Messages arrive until none is on its way.
        fn run(&mut self) {
            while !self.sent.is_empty() {
                self.deliver();
            }
        }

        /// The store of @node makes durable all that it was asked for.
        fn flush(&mut self, node: u32) {
            let store = &mut self.replicas.get_mut(&n(node)).expect("a replica").store;
            store.flush(store.asked());
            for event in store.events() {
                if let Event::Flushed(_, count) = event {
                    self.at(node, |group, now, lease, out| group.flushed(now, lease, count, out));
                }
            }
        }

        /// @node is handed what its store has answered.
        fn hand(&mut self, node: u32) {
            while let Some((asked, answer)) = self.replicas.get_mut(&n(node)).expect("a replica").answers.pop_front() {
                self.at(node, |group, now, lease, out| group.answer(now, lease, asked, answer, out));
            }
        }

        fn pass(&mut self, time: Duration) {
            self.now = self.now + time;
            for node in 1..=3 {
                self.at(node, |group, now, lease, out| group.tick(now, lease, out));
            }
        }

        /// An entry on its way to being committed: every store has it, and
        /// none has said so.
        fn written(&mut self, number: u64) {
            self.ask(number, put("a", "x"));
            self.run();
        }

        /// ... and committed, which the others have yet to learn.
        fn committed(&mut self, number: u64) {
            self.written(number);
            (1..=3).for_each(|node| self.flush(node));
            self.run();
        }

        fn group(&self, node: u32) -> &Group {
            &self.replicas[&n(node)].group
        }

        fn store(&mut self, node: u32, request: Request) -> Answer {
            self.replicas.get_mut(&n(node)).expect("a replica").store.request(GROUP, request)
        }

        /// The requests of the entries in the log of @node, and how many of
        /// them its store has applied.
        fn log(&mut self, node: u32) -> (Vec<u64>, u64) {
            let Answer::Loaded(loaded) = self.store(node, Request::Load) else { panic!("no answer to a load") };
            let read = Request::ReadLog { after: loaded.base, upto: loaded.end, payloads: false };
            let Answer::Log(log) = self.store(node, read) else { panic!("no log") };
            (log.into_iter().map(|(entry, _)| entry.request.number).collect(), loaded.applied)
        }

        /// What is on its way to @to, and is taken off it.
        fn take(&mut self, to: u32) -> Vec<Body> {
            let (taken, left) = mem::take(&mut self.sent).into_iter().partition(|(_, node, _)| *node == n(to));
            self.sent = left;
            taken.into_iter().map(|(_, _, body)| body).collect()
        }
    }

    #[test]
    fn a_write_is_answered_when_every_member_has_made_it_durable() {
        let mut b = Bench::new();
        b.written(1);
        assert_eq!((b.log(1), b.log(2), b.log(3)), ((vec![1], 0), (vec![1], 0), (vec![1], 0)));

        // G4: the primary, and every other member
        b.flush(2);
        b.flush(3);
        b.run();
        assert_eq!((b.group(1).commit(), &b.replies), (0, &vec![]));
        let mut b = Bench::new();
        b.written(1);
        b.flush(1);
        b.flush(2);
        b.run();
        assert_eq!((b.group(1).commit(), &b.replies), (0, &vec![]));

        // G6, and G5 at the primary
        b.flush(3);
        b.run();
        assert_eq!((b.group(1).commit(), &b.replies), (1, &vec![(rid(1), written(1, 1))]));
        assert_eq!(b.log(1), (vec![1], 1));
    }

    #[test]
    fn a_replica_acknowledges_what_is_durable_and_compared() {
        let mut b = Bench::new();
        b.ask(1, put("a", "x"));
        b.deliver();
        b.deliver();
        // G3: it has the entry, and says so only of what a crash would keep
        assert_eq!(b.take(1), [Body::Ack { end: 0, commit: 0 }, Body::Ack { end: 0, commit: 0 }]);
        b.flush(2);
        assert_eq!(b.take(1), [Body::Ack { end: 1, commit: 0 }]);
        // ... and once
        b.flush(2);
        assert_eq!(b.take(1), []);

        // A log that the primary of this epoch has not compared is not
        // acknowledged, durable or not
        b.at(3, |group, now, _, _| group.configure(now, config(2)));
        b.flush(3);
        assert_eq!((b.group(3).durable(), b.take(1)), (1, vec![]));
        b.at(3, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), append(0, 0, vec![], 0), out));
        assert_eq!(b.take(1), [Body::Ack { end: 0, commit: 0 }]);
        b.at(3, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), append(1, 1, vec![], 0), out));
        assert_eq!(b.take(1), [Body::Ack { end: 1, commit: 0 }]);
    }

    #[test]
    fn a_replica_takes_entries_from_the_primary_of_its_epoch_alone() {
        let mut b = Bench::new();
        let from = |b: &mut Bench, node: u32, incarnation: u64| {
            let body = append(0, 0, vec![entry(1, 1)], 0);
            b.at(2, |group, now, lease, out| group.step(now, lease, n(node), Incarnation(incarnation), body, out));
            (b.log(2).0.len(), b.sent.len())
        };
        // G2, P1: another replica, and another start of the primary's node
        assert_eq!(from(&mut b, 3, 1), (0, 0));
        assert_eq!(from(&mut b, 1, 2), (0, 0));
        assert_eq!(from(&mut b, 1, 1), (1, 1));

        // ... and the primary takes none, were it handed its own
        let body = append(0, 0, vec![entry(1, 1)], 0);
        b.at(1, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), body, out));
        assert_eq!((b.log(1).0.len(), b.sent.len()), (0, 1));
    }

    #[test]
    fn a_replica_that_lacks_the_entry_before_takes_nothing() {
        let mut b = Bench::new();
        let step = |b: &mut Bench, body: Body| {
            b.at(2, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), body, out));
            (b.log(2).0, b.take(1).len())
        };
        // G2: beyond the end of its log,
        assert_eq!(step(&mut b, append(1, 1, vec![entry(1, 2)], 0)), (vec![], 0));
        assert_eq!(step(&mut b, append(0, 0, vec![entry(1, 1)], 0)), (vec![1], 1));
        assert_eq!(step(&mut b, append(2, 1, vec![entry(1, 3)], 0)), (vec![1], 0));
        // an entry of another epoch where the primary has its own,
        assert_eq!(step(&mut b, append(1, 2, vec![entry(2, 2)], 0)), (vec![1], 0));
        // and the one at the end of it
        assert_eq!(step(&mut b, append(1, 1, vec![entry(1, 2)], 0)), (vec![1, 2], 1));
    }

    #[test]
    fn entries_that_a_replica_holds_are_not_appended_again() {
        let mut b = Bench::new();
        let step = |b: &mut Bench, body: Body| {
            b.at(2, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), body, out));
            (b.log(2).0, b.take(1))
        };
        let both = append(0, 0, vec![entry(1, 1), entry(1, 2)], 0);
        assert_eq!(step(&mut b, both.clone()), (vec![1, 2], vec![Body::Ack { end: 0, commit: 0 }]));
        b.flush(2);
        b.take(1);
        // The primary may not have heard, so it is told again
        assert_eq!(step(&mut b, both), (vec![1, 2], vec![Body::Ack { end: 2, commit: 0 }]));
        // What follows is appended, and what was there stays
        let more = append(1, 1, vec![entry(1, 2), entry(1, 3)], 0);
        assert_eq!(step(&mut b, more), (vec![1, 2, 3], vec![Body::Ack { end: 2, commit: 0 }]));
        assert_eq!(b.group(2).end(), 3);
    }

    #[test]
    fn a_replica_drops_a_tail_that_the_primary_does_not_have() {
        let mut b = Bench::new();
        let step = |b: &mut Bench, body: Body| {
            b.at(2, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), body, out));
            (b.log(2), b.take(1))
        };
        step(&mut b, append(0, 0, vec![entry(1, 1), entry(1, 2), entry(1, 3)], 1));
        b.flush(2);
        b.take(1);
        b.at(2, |group, now, _, _| group.configure(now, config(2)));

        // G2: what the primary of the next epoch has in the place of its
        // second entry, it has from there on. The tail was durable, and
        // what took its place is not yet
        let (log, acks) = step(&mut b, append(1, 1, vec![entry(2, 4)], 1));
        assert_eq!((log, acks), ((vec![1, 4], 1), vec![Body::Ack { end: 1, commit: 1 }]));
        assert_eq!((b.group(2).end(), b.group(2).durable()), (2, 1));
        b.flush(2);
        assert_eq!((b.group(2).durable(), b.take(1)), (2, vec![Body::Ack { end: 2, commit: 1 }]));

        // 3.7: the requests of the tail are no entries any more
        let lost = b.group(2).requests.keys().map(|request| request.number).collect::<Vec<_>>();
        assert_eq!(lost, [1, 4]);
    }

    #[test]
    fn what_is_left_of_a_log_that_lost_its_tail_is_of_the_epochs_it_was() {
        let mut b = Bench::new();
        let step = |b: &mut Bench, body: Body| {
            b.at(2, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), body, out));
            b.flush(2);
            (b.log(2).0, b.take(1))
        };
        step(&mut b, append(0, 0, vec![entry(1, 1), entry(1, 2)], 0));
        b.at(2, |group, now, _, _| group.configure(now, config(2)));
        step(&mut b, append(2, 1, vec![entry(2, 3), entry(2, 4)], 0));
        b.at(2, |group, now, _, _| group.configure(now, config(3)));

        // The third entry is the first of its epoch, and the last that is
        // left: it is still of that epoch when it is asked for
        let next = append(3, 2, vec![entry(3, 5)], 0);
        let (kept, whole) = (Body::Ack { end: 3, commit: 0 }, Body::Ack { end: 4, commit: 0 });
        assert_eq!(step(&mut b, next.clone()), (vec![1, 2, 3, 5], vec![kept, whole.clone()]));
        assert_eq!(step(&mut b, next), (vec![1, 2, 3, 5], vec![whole]));
    }

    #[test]
    fn nothing_at_or_below_the_commit_point_is_dropped() {
        let mut b = Bench::new();
        let step = |b: &mut Bench, body: Body| {
            b.at(2, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), body, out));
            (b.log(2), b.take(1).len())
        };
        step(&mut b, append(0, 0, vec![entry(1, 1), entry(1, 2), entry(1, 3)], 2));
        b.at(2, |group, now, _, _| group.configure(now, config(2)));
        // G2: the second entry is committed, and stays whoever asks
        assert_eq!(step(&mut b, append(1, 1, vec![entry(2, 4)], 0)), ((vec![1, 2, 3], 2), 0));
        // ... and the third is not
        assert_eq!(step(&mut b, append(2, 1, vec![entry(2, 4)], 0)), ((vec![1, 2, 4], 2), 1));
    }

    #[test]
    fn what_a_truncation_takes_is_durable_no_more() {
        let mut b = Bench::new();
        let step = |b: &mut Bench, body: Body| {
            b.at(2, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), body, out));
        };
        // Three changes to the log: two entries, the second of them gone,
        // and another in its place
        step(&mut b, append(0, 0, vec![entry(1, 1), entry(1, 2)], 0));
        b.at(2, |group, now, _, _| group.configure(now, config(2)));
        step(&mut b, append(1, 1, vec![entry(2, 3)], 0));
        b.take(1);

        // With the first of them durable the store has two entries, and of
        // the log as it is now, one
        let flushed = |b: &mut Bench, count: u64| {
            b.at(2, |group, now, lease, out| group.flushed(now, lease, count, out));
            (b.group(2).durable(), b.take(1))
        };
        assert_eq!(flushed(&mut b, 1), (1, vec![Body::Ack { end: 1, commit: 0 }]));
        assert_eq!(flushed(&mut b, 2), (1, vec![]));
        assert_eq!(flushed(&mut b, 3), (2, vec![Body::Ack { end: 2, commit: 0 }]));
        // What the store says twice, or of more than it was asked, changes
        // nothing
        assert_eq!(flushed(&mut b, 2), (2, vec![]));
        assert_eq!(flushed(&mut b, 9), (2, vec![]));
    }

    #[test]
    fn a_replica_applies_up_to_the_commit_point_and_what_it_has_compared() {
        let mut b = Bench::new();
        let step = |b: &mut Bench, body: Body| {
            b.at(2, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), body, out));
            (b.group(2).commit(), b.log(2).1)
        };
        // G5: no further than the primary has committed,
        assert_eq!(step(&mut b, append(0, 0, vec![entry(1, 1), entry(1, 2), entry(1, 3)], 1)), (1, 1));
        // and of a commit point beyond what the message compares, that much:
        // the log beyond may be another's
        assert_eq!(step(&mut b, append(1, 1, vec![entry(1, 2)], 3)), (2, 2));
        // It never goes back
        assert_eq!(step(&mut b, append(0, 0, vec![entry(1, 1)], 1)), (2, 2));
        assert_eq!(step(&mut b, append(3, 1, vec![], 3)), (3, 3));
        // The store is asked when it moves, and not again
        let asked = b.replicas[&n(2)].answers.len();
        step(&mut b, append(3, 1, vec![], 3));
        assert_eq!(b.replicas[&n(2)].answers.len(), asked);
    }

    #[test]
    fn the_commit_point_travels_with_the_next_entry_or_by_itself() {
        let mut b = Bench::new();
        b.committed(1);
        assert_eq!((b.log(1).1, b.log(2).1, b.log(3).1), (1, 0, 0));

        // 3.3: with the next entry, and then nothing is sent for it
        b.ask(2, put("a", "y"));
        let next = append(1, 1, vec![(Entry { request: rid(2), ..entry(1, 2).0 }, Some(bytes("y")))], 1);
        assert_eq!(b.sent, [(n(1), n(2), next.clone()), (n(1), n(3), next)]);
        b.run();
        assert_eq!((b.log(2).1, b.log(3).1, b.group(1).deadline()), (1, 1, Some(b.now + ms(100))));

        // or by itself, when none has followed for a while
        (1..=3).for_each(|node| b.flush(node));
        b.run();
        assert_eq!((b.group(1).commit(), b.group(1).deadline()), (2, Some(b.now + ms(10))));
        b.pass(ms(9));
        assert_eq!(b.sent.len(), 0);
        b.pass(ms(1));
        let alone = append(2, 1, vec![], 2);
        assert_eq!(b.sent, [(n(1), n(2), alone.clone()), (n(1), n(3), alone.clone())]);

        // 4.2: one that has every entry and has not said that it knows the
        // commit point is sent it again, whatever else it says meanwhile
        b.take(3);
        b.run();
        b.at(1, |group, now, lease, out| {
            group.step(now, lease, n(3), Incarnation(1), Body::Ack { end: 2, commit: 1 }, out)
        });
        assert_eq!((b.log(2).1, b.log(3).1, b.group(1).deadline()), (2, 1, Some(b.now + ms(100))));
        b.pass(ms(100));
        assert_eq!(b.sent, [(n(1), n(3), alone)]);
        b.run();
        assert_eq!((b.log(3).1, b.group(1).deadline()), (2, None));
    }

    #[test]
    fn a_replica_that_knows_the_commit_point_and_has_every_entry_is_left_alone() {
        let mut b = Bench::new();
        b.committed(1);
        b.pass(ms(10));
        b.run();
        // Both have said so
        assert_eq!((b.log(2).1, b.log(3).1, b.group(1).deadline()), (1, 1, None));
        b.pass(ms(1000));
        assert_eq!(b.sent.len(), 0);
    }

    #[test]
    fn a_replica_that_stays_silent_is_sent_its_entries_again() {
        let mut b = Bench::new();
        b.ask(1, put("a", "x"));
        b.ask(2, put("a", "y"));
        b.take(3);
        b.run();
        b.flush(1);
        b.flush(2);
        b.run();
        // 4.2: from what it has acknowledged on, when it has been silent
        // for as long as the primary waits
        assert_eq!((b.group(1).commit(), b.group(1).deadline()), (0, Some(b.now + ms(100))));
        b.pass(ms(99));
        assert_eq!(b.sent.len(), 0);
        b.pass(ms(1));
        let Some(Body::Append { prev: 0, entries, commit: 0, .. }) = b.take(3).pop() else { panic!("no entries") };
        assert_eq!(entries.iter().map(|(entry, _)| entry.request.number).collect::<Vec<_>>(), [1, 2]);
        // ... and the other, which is not behind, is not
        assert_eq!(b.sent.len(), 0);

        // It is silent from then on, and is sent them again
        b.pass(ms(100));
        assert_eq!(b.sent.len(), 1);
        b.run();
        b.flush(3);
        b.run();
        assert_eq!((b.group(1).commit(), b.replies.len()), (2, 2));
    }

    #[test]
    fn a_replica_that_has_started_again_is_sent_what_it_has_not_acknowledged() {
        let mut b = Bench::new();
        b.committed(1);
        b.pass(ms(10));
        b.run();
        b.ask(2, put("a", "y"));
        b.take(3);
        b.run();

        // 4.2: at once, when the map has its new start
        let mut again = config(1);
        again.replicas.insert(n(3), (Role::InSync, Incarnation(2)));
        b.at(1, |group, now, _, _| group.configure(now, again));
        assert_eq!(b.group(1).deadline(), Some(b.now));
        b.pass(ms(0));
        let Some(Body::Append { prev: 1, entries, commit: 1, .. }) = b.take(3).pop() else { panic!("no entries") };
        assert_eq!(entries.len(), 1);

        // What its start before said counts no more: it may have known a
        // commit point that this one does not
        b.flush(1);
        b.flush(2);
        b.run();
        let ack = |b: &mut Bench, incarnation: u64| {
            let body = Body::Ack { end: 2, commit: 1 };
            b.at(1, |group, now, lease, out| group.step(now, lease, n(3), Incarnation(incarnation), body, out));
            b.group(1).commit()
        };
        assert_eq!(ack(&mut b, 1), 1);
        assert_eq!(ack(&mut b, 2), 2);
    }

    #[test]
    fn an_acknowledgement_counts_for_what_the_primary_has() {
        let mut b = Bench::new();
        b.written(1);
        b.flush(1);
        b.flush(2);
        b.run();
        let ack = |b: &mut Bench, from: u32, end: u64| {
            let body = Body::Ack { end, commit: 0 };
            b.at(1, |group, now, lease, out| group.step(now, lease, n(from), Incarnation(1), body, out));
            b.group(1).commit()
        };
        // Of more entries than the log has, and from a node that holds no
        // replica
        assert_eq!(ack(&mut b, 3, 2), 0);
        assert_eq!(ack(&mut b, 4, 1), 0);
        assert_eq!(ack(&mut b, 3, 1), 1);
        // An older one changes nothing
        assert_eq!(ack(&mut b, 3, 0), 1);
        b.ask(2, put("a", "y"));
        b.flush(1);
        assert_eq!(ack(&mut b, 2, 2), 1);
        assert_eq!(ack(&mut b, 3, 2), 2);
    }

    #[test]
    fn a_learner_is_sent_the_entries_and_is_not_waited_for() {
        let mut b = Bench::new();
        let mut learns = config(2);
        learns.replicas.insert(n(3), (Role::Learner, Incarnation(1)));
        (1..=3).for_each(|node| b.at(node, |group, now, _, _| group.configure(now, learns.clone())));
        b.pass(ms(0));
        b.run();

        b.ask(1, put("a", "x"));
        assert_eq!(b.take(3).len(), 1);
        b.run();
        b.flush(1);
        b.flush(2);
        b.run();
        // G4: the in-sync set
        assert_eq!((b.group(1).commit(), &b.replies), (1, &vec![(rid(1), written(2, 1))]));
    }

    #[test]
    fn a_request_that_comes_again_has_the_one_entry_and_its_answer() {
        let mut b = Bench::new();
        // 3.7: while its entry is on the way,
        b.ask(1, put("a", "x"));
        b.ask(1, put("a", "x"));
        b.run();
        assert_eq!((b.log(1).0, &b.replies), (vec![1], &vec![]));
        (1..=3).for_each(|node| b.flush(node));
        b.run();
        assert_eq!(b.replies, [(rid(1), written(1, 1))]);
        // and when it is committed
        b.ask(2, put("a", "y"));
        b.ask(1, put("a", "x"));
        assert_eq!((b.log(1).0, b.replies.len()), (vec![1, 2], 2));
        assert_eq!(b.replies[1], (rid(1), written(1, 1)));
    }

    #[test]
    fn writes_beyond_the_window_wait_and_beyond_those_are_told_to_come_again() {
        let mut b = Bench::new();
        (1..=7).for_each(|number| b.ask(number, put("a", "x")));
        // Four entries, two that wait, and one that is told
        assert_eq!((b.log(1).0, &b.replies), (vec![1, 2, 3, 4], &vec![(rid(7), Err(Error::Busy))]));
        // One that waits is not taken twice
        b.ask(5, put("a", "x"));
        b.ask(8, put("a", "x"));
        assert_eq!(b.replies.len(), 2);

        // They are entries when there is room, in the order they came
        b.run();
        (1..=3).for_each(|node| b.flush(node));
        b.run();
        assert_eq!((b.group(1).commit(), b.log(1).0), (4, vec![1, 2, 3, 4, 5, 6]));
        assert_eq!(b.replies[2..], (1..=4).map(|seq| (rid(seq), written(1, seq))).collect::<Vec<_>>());
    }

    #[test]
    fn the_window_is_of_bytes_too() {
        let mut b = Bench::new();
        let group = &mut b.replicas.get_mut(&n(1)).expect("the primary").group;
        group.tuning.bytes = 5;
        b.ask(1, put("a", "x"));
        b.ask(2, put("a", "four"));
        b.ask(3, put("a", "y"));
        // What is below the bound may reach it, or pass it, and then the
        // next waits
        assert_eq!(b.log(1).0, [1, 2]);

        // The first is committed, and its byte is the room that the third
        // wants
        b.deliver();
        b.deliver();
        (1..=3).for_each(|node| b.flush(node));
        b.take(2);
        b.take(3);
        b.run();
        assert_eq!((b.group(1).commit(), b.log(1).0), (1, vec![1, 2, 3]));
        assert_eq!(b.group(1).lead.as_ref().expect("it leads").bytes, 5);

        // A delete brings none
        b.pass(ms(100));
        b.run();
        (1..=3).for_each(|node| b.flush(node));
        b.run();
        b.ask(4, Op::Delete { object: ObjectId { kind: Kind::Blob, name: bytes("a") } });
        assert_eq!((b.log(1).0, b.group(1).lead.as_ref().expect("it leads").bytes), (vec![1, 2, 3, 4], 0));
    }

    #[test]
    fn a_read_is_answered_from_what_is_applied_by_a_primary_that_still_leads() {
        let mut b = Bench::new();
        b.committed(1);
        b.replies.clear();
        let read = || Op::Read { name: bytes("a"), at: 0, len: 9 };
        let version = Version { epoch: Epoch(1), seq: 1 };

        // 3.4: the store is asked at once, and the answer is the reply
        b.ask(2, read());
        assert_eq!(b.replies, []);
        b.hand(1);
        assert_eq!(b.replies, [(rid(2), Ok(Done::Read { blob: Some((bytes("x"), 1, version)) }))]);
        b.ask(3, Op::Read { name: bytes("none"), at: 0, len: 9 });
        b.ask(4, Op::Stat { object: ObjectId { kind: Kind::Blob, name: bytes("a") } });
        b.hand(1);
        assert_eq!(b.replies[1..], [
            (rid(3), Ok(Done::Read { blob: None })),
            (rid(4), Ok(Done::Stat { object: Some((version, 1)) })),
        ]);

        // 10: with the lease run out while the store read, another may lead
        // by now and have written
        b.ask(5, read());
        b.lease = b.now;
        b.hand(1);
        assert_eq!(b.replies[3..], [(rid(5), Err(Error::Busy))]);
        // An answer that nobody waits for is nobody's
        b.at(1, |group, now, lease, out| group.answer(now, lease, 99, Answer::Done, out));
        assert_eq!(b.replies.len(), 4);
    }

    #[test]
    fn the_keys_of_a_map_are_written_and_read() {
        let mut b = Bench::new();
        let batch = [(bytes("k"), Some(bytes("v"))), (bytes("l"), Some(bytes("w")))];
        b.ask(1, Op::Batch { name: bytes("m"), batch: batch.into() });
        b.run();
        (1..=3).for_each(|node| b.flush(node));
        b.run();
        let version = Version { epoch: Epoch(1), seq: 1 };

        b.ask(2, Op::Get { name: bytes("m"), keys: vec![bytes("k"), bytes("none")] });
        b.ask(3, Op::Scan { name: bytes("m"), from: bytes("a"), to: None, limit: 1 });
        b.hand(1);
        let first = BTreeMap::from([(bytes("k"), (version, bytes("v")))]);
        assert_eq!(b.replies[1..], [
            (rid(2), Ok(Done::Got { values: Some(vec![Some((version, bytes("v"))), None]) })),
            (rid(3), Ok(Done::Keys { keys: Some((first, true)) })),
        ]);
    }

    #[test]
    fn without_a_lease_a_primary_serves_nothing_and_commits_nothing() {
        let mut b = Bench::new();
        b.written(1);
        b.flush(1);
        b.flush(2);
        b.run();
        let held = b.lease;
        b.lease = b.now;

        // P1: no write, no read, no entry sent,
        b.ask(2, put("a", "y"));
        b.ask(3, Op::Read { name: bytes("a"), at: 0, len: 1 });
        assert_eq!(b.replies, [(rid(2), Err(Error::Busy)), (rid(3), Err(Error::Busy))]);
        assert_eq!((b.log(1).0, b.sent.len()), (vec![1], 0));
        b.pass(ms(100));
        assert_eq!(b.sent.len(), 0);
        // and no commit, with what every member has acknowledged
        b.flush(3);
        b.run();
        assert_eq!((b.group(1).commit(), b.replies.len()), (0, 2));

        // With the lease back, what waited for it goes on
        b.lease = held;
        b.pass(ms(0));
        assert_eq!((b.group(1).commit(), &b.replies[2..]), (1, &[(rid(1), written(1, 1))][..]));
    }

    #[test]
    fn below_the_minimum_a_group_takes_no_write_and_commits_nothing() {
        let mut b = Bench::new();
        b.written(1);
        b.flush(1);
        b.flush(2);
        b.run();
        // 3.5: the pool wants more in sync than the group has
        b.at(1, |group, now, _, _| group.configure(now, Config { min: 4, ..config(1) }));
        b.flush(3);
        b.run();
        assert_eq!((b.group(1).commit(), &b.replies), (0, &vec![]));
        b.ask(2, put("a", "y"));
        assert_eq!((b.log(1).0, &b.replies), (vec![1], &vec![(rid(2), Err(Error::BelowMinimum))]));
        // The request that has its entry waits for that
        b.ask(1, put("a", "x"));
        assert_eq!(b.replies.len(), 1);

        b.at(1, |group, now, _, _| group.configure(now, config(1)));
        b.pass(ms(0));
        assert_eq!((b.group(1).commit(), &b.replies[1..]), (1, &[(rid(1), written(1, 1))][..]));
    }

    #[test]
    fn a_new_epoch_forgets_what_was_compared_and_acknowledged_before() {
        let mut b = Bench::new();
        b.committed(1);
        b.ask(2, put("a", "y"));
        b.run();
        b.flush(2);
        b.flush(3);
        b.sent.clear();
        (1..=3).for_each(|node| b.at(node, |group, now, _, _| group.configure(now, config(2))));

        // G7: a replica acknowledges nothing to the next primary that it
        // took from the one before,
        b.at(2, |group, now, lease, out| group.flushed(now, lease, 9, out));
        assert_eq!(b.sent.len(), 0);
        // and what that one was told is nothing to the next: here it has
        // an entry of its own that is not committed, and serves nothing
        b.flush(1);
        b.ask(3, put("a", "z"));
        assert_eq!((b.group(1).commit(), &b.replies[1..]), (1, &[(rid(3), Err(Error::Busy))][..]));
        assert_eq!(b.group(1).deadline(), None);
    }

    #[test]
    fn a_primary_of_the_next_epoch_whose_log_is_committed_serves_at_once() {
        let mut b = Bench::new();
        b.committed(1);
        (1..=3).for_each(|node| b.at(node, |group, now, _, _| group.configure(now, config(2))));
        // It asks where the others are, since nothing they said before
        // counts
        assert_eq!(b.group(1).deadline(), Some(b.now));
        b.pass(ms(0));
        assert_eq!(b.take(2), [append(1, 1, vec![], 1)]);
        b.sent.clear();

        b.ask(2, put("a", "y"));
        b.run();
        (1..=3).for_each(|node| b.flush(node));
        b.run();
        assert_eq!(b.replies[1..], [(rid(2), written(2, 2))]);
        assert_eq!((b.log(2), b.group(2).epoch_at(1), b.group(2).epoch_at(2)), ((vec![1, 2], 1), Epoch(1), Epoch(2)));
    }

    #[test]
    fn a_replica_that_starts_again_has_its_log_and_what_it_had_applied() {
        let mut b = Bench::new();
        b.committed(1);
        b.ask(2, put("a", "y"));
        b.run();
        b.flush(2);
        b.sent.clear();

        // What was durable is there after a crash, and of the commit point
        // what the store had applied
        let replica = b.replicas.get_mut(&n(2)).expect("a replica");
        replica.store.crash();
        let Answer::Loaded(loaded) = replica.store.request(GROUP, Request::Load) else { panic!("not loaded") };
        let read = Request::ReadLog { after: loaded.base, upto: loaded.end, payloads: false };
        let Answer::Log(log) = replica.store.request(GROUP, read) else { panic!("no log") };
        let log: Vec<Entry> = log.into_iter().map(|(entry, _)| entry).collect();
        replica.group = Group::new(tuning(), start(2), config(1), b.now, &loaded, &log);
        let g = b.group(2);
        assert_eq!((g.end(), g.durable(), g.commit(), g.matched), (2, 2, 1, 0));
        assert_eq!(g.requests, BTreeMap::from([(rid(1), 1), (rid(2), 2)]));

        // It joins where the primary sends from, and acknowledges what it
        // had: the store counts its changes from the start of the node
        b.at(2, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), append(1, 1, vec![], 1), out));
        assert_eq!((b.log(2).1, b.take(1)), (1, vec![Body::Ack { end: 1, commit: 1 }]));
        let more = append(2, 1, vec![(Entry { request: rid(3), ..entry(1, 3).0 }, None)], 1);
        b.at(2, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), more, out));
        b.flush(2);
        assert_eq!(b.take(1), [Body::Ack { end: 2, commit: 1 }, Body::Ack { end: 3, commit: 1 }]);
    }

    #[test]
    fn a_primary_that_starts_with_entries_that_are_not_committed_serves_nothing_yet() {
        let loaded = Loaded { end: 2, applied: 1, ..NEW };
        let log = [entry(1, 1).0, entry(1, 2).0];
        let now = Instant::from_nanos(1);
        let mut g = Group::new(tuning(), start(1), config(2), now, &loaded, &log);
        let mut out = Out::default();
        g.request(now, now + ms(1000), rid(3), put("a", "x"), &mut out);
        g.tick(now, now + ms(1000), &mut out);
        assert_eq!((out.reply, out.send.len(), g.deadline()), (vec![(rid(3), Err(Error::Busy))], 0, None));
    }

    #[test]
    fn a_message_is_what_it_was_when_it_has_crossed_the_wire() {
        let bodies = [
            append(3, 2, vec![entry(2, 1), (entry(2, 2).0, None)], 1),
            Body::Ack { end: 3, commit: 2 },
        ];
        for body in bodies {
            let message = Message::Group { group: GROUP, epoch: Epoch(2), incarnation: Incarnation(3), body };
            assert_eq!(wire::decode::<Message>(&wire::encode(&message, wire::VERSION), wire::VERSION), Ok(message));
        }
    }
}
