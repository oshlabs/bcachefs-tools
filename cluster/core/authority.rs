// SPDX-License-Identifier: GPL-2.0

//! The authority (doc/cluster/protocol.md, 2): the map, kept by Raft among
//! the nodes, and the leases by which the map can say of a node it cannot
//! reach that the node has stopped serving.
//!
//! Every node runs one, a store or a witness. It follows the log and applies
//! each entry to its map. It tells the leader that it lives, with a heartbeat
//! every h, and holds a lease from each one that the leader acknowledges.
//! And when it leads, it is the one that acknowledges, that marks nodes down
//! and up, names primaries, chooses the voters, and takes the groups to
//! where placement has them.
//!
//! A leader proposes one entry at a time, made from the map as it has applied
//! it with nothing of its own on the way, and none before it has applied the
//! first entry of its term: so it never decides on a map that an entry it
//! cannot see yet is about to change. What it knows beyond the map it knows
//! from heartbeats, and loses with the lead.
//!
//! What a lease stands on is in L1 to L4, and each has its place below. In
//! short: a lease runs on the node's clock from when the node sent the
//! heartbeat; the leader gives it only once it knows that it still led after
//! the heartbeat arrived; and it marks a node down only when every lease it
//! or a leader before it can have given has run out, on any clock.

use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use crate::ids::{Epoch, GroupId, Incarnation, NodeId, Uuid};
use crate::io::Io;
use crate::map::{About, Change, Group, Map, Refused, Role, Settings, StoreState};
use crate::msg;
use crate::placement;
use crate::raft::{self, Body, Index, Out, Raft, Snap, Term};
use crate::rand::Rng;
use crate::record::{self, kind, RecordKey, RecordOp};
use crate::time::{Duration, Instant};
use crate::voters;
use crate::wire::{self, Bytes, DecodeError};
use crate::{wire_struct, wire_sum};

#[derive(Clone, Debug)]
pub struct Config {
    /// Raft's: an election timeout is drawn from this to twice this, and a
    /// leader begins a round this often. A heartbeat waits for a round, so
    /// there are several rounds to a heartbeat; and an election is over well
    /// before a lease runs out, so that a new leader finds the leases held.
    pub election: Duration,
    pub round:    Duration,
    pub retain:   u64,
    pub batch:    usize,
    /// How long a request waits for its answer before it is sent again.
    pub retry:    Duration,
    /// The groups that a store fills at a time, as far as the leader sees
    /// to it: it gives a store no learner beyond them.
    pub fills:    usize,
    /// About how many changes go into one command: one at the least.
    pub command:  usize,
}

/// What became of each change of a command.
pub type Results = Vec<Result<(), Refused>>;

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Message {
    /// L1. @sent is the sender's clock, and comes back with the answer.
    Heartbeat { incarnation: Incarnation, nonce: u64, epoch: Epoch, sent: Instant },
    /// L2: a lease from @sent on, for the node once it has applied @epoch.
    Ack { incarnation: Incarnation, nonce: u64, epoch: Epoch, sent: Instant },
    /// Changes for the leader to propose,
    Propose { id: u64, changes: Vec<Change> },
    /// and what the entry at @epoch made of each.
    Answer { id: u64, epoch: Epoch, results: Results },
}

wire_sum!(Message {
    Heartbeat = 1 { incarnation, nonce, epoch, sent },
    Ack       = 2 { incarnation, nonce, epoch, sent },
    Propose   = 3 { id, changes },
    Answer    = 4 { id, epoch, results },
});

/// For the shell, in the order it happened.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Event {
    /// The map is at @epoch, by an entry of these changes,
    Applied { epoch: Epoch, changes: Vec<Change>, results: Results },
    /// or by one that gave the votes to @voters.
    Voted { epoch: Epoch, voters: BTreeSet<NodeId> },
    /// The map is at @epoch, by a snapshot.
    Installed { epoch: Epoch },
    /// The answer to request() @id. It may come before this node has applied
    /// @epoch itself.
    Answer { id: u64, epoch: Epoch, results: Results },
}

/// Why a node has stopped. Starting it again is the operator's.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Fault {
    /// The map has no such node any more.
    Removed,
    /// The map has a start of this node that is not this one: the store is a
    /// copy of another, or was put back to an earlier state.
    Fenced,
    /// An entry of the log, or a snapshot, that this release cannot read.
    Unreadable,
}

/// What a node is to its cluster. The count is of the start that wrote it.
#[derive(Clone)]
struct Own {
    uuid:        Uuid,
    node:        NodeId,
    incarnation: Incarnation,
}

wire_struct!(Own { uuid, node, incarnation });

const OWN: RecordKey = RecordKey::new(kind::OWN, 0, 0);

/// A start's count is on disk before the start is told to anyone: a start
/// that crashed and came back with the count of the one before would be
/// taken for another daemon on a copy of the store.
enum Count {
    Due,
    Pending(u64),
    Durable,
}

struct Request {
    changes: Vec<Change>,
    again:   Instant,
}

/// A heartbeat as the leader holds it.
struct Beat {
    incarnation: Incarnation,
    nonce:       u64,
    sent:        Instant,
    /// The first round to begin after it arrived.
    round:       u64,
}

/// What a leader knows of a node beyond the map.
#[derive(Default)]
struct Known {
    /// Heartbeats that wait for their round, oldest first.
    beats:   VecDeque<Beat>,
    /// When the last one arrived.
    heard:   Option<Instant>,
    /// The latest epoch that the node has said it applied.
    applied: Option<Epoch>,
    /// A command that marks it down is on its way.
    downing: bool,
    /// Since when this leader knows it down.
    down:    Option<Instant>,
}

struct Proposal {
    from:    NodeId,
    id:      u64,
    changes: Vec<Change>,
}

/// The leader's entry that is on its way: the leader's own changes come
/// first in it, then those of each proposal.
#[derive(Default)]
struct Flight {
    index: Index,
    own:   usize,
    parts: Vec<(NodeId, u64, usize)>,
}

#[derive(Default)]
struct Lead {
    term:    Term,
    /// When this node began to lead, or last ran again after a pause, and
    /// the entry that it began to lead with.
    since:   Instant,
    from:    Index,
    nodes:   BTreeMap<NodeId, Known>,
    /// The groups that have no primary,
    orphans: BTreeSet<GroupId>,
    /// and those that are not where their targets say.
    moving:  BTreeSet<GroupId>,
    /// What placement goes by has changed since it was asked,
    stale:   bool,
    /// and these targets that it named are yet to go into the map.
    plan:    VecDeque<Change>,
    flight:  Option<Flight>,
    queue:   VecDeque<Proposal>,
    /// The proposals in the queue and in flight.
    asked:   BTreeSet<(NodeId, u64)>,
    /// Something happened that the next command may have to answer.
    dirty:   bool,
    /// The round and the epoch that acks() last worked from.
    acked:   (u64, Epoch),
    /// When the voters were last looked at, and how far the log was
    /// committed then.
    looked:  Instant,
    held:    Index,
    /// The entry before the next took the voters a step.
    stepped: bool,
    /// A voter was asked to lead in this node's place, for the step that
    /// takes its own vote. This node leads still, and takes the step.
    handed:  bool,
}

/// A change that stands on what the leader knows of the leases (L4, P2):
/// nobody can ask for one.
fn leaders(change: &Change) -> bool {
    matches!(change, Change::Register { .. } | Change::Down { .. } | Change::Up { .. } | Change::Name { .. })
}

/// Heartbeats held for a node, and proposals held for all.
const BEATS: usize = 4;
const QUEUE: usize = 1024;

impl Lead {
    fn take(&mut self, from: NodeId, id: u64, changes: Vec<Change>) {
        if !changes.is_empty() && self.queue.len() < QUEUE && self.asked.insert((from, id)) {
            self.queue.push_back(Proposal { from, id, changes });
            self.dirty = true;
        }
    }

    /// P2's third way: the node that @g was taken from has said that it
    /// applied the epoch that took it. The start that had the group has,
    /// or a later one: no start before it is heard (heard()).
    fn seen(&self, g: &Group) -> bool {
        self.nodes.get(&g.named.node).is_some_and(|known| known.applied >= g.released)
    }

    /// What the leader has to change itself.
    fn duties(&mut self, map: &Map, now: Instant, cfg: &Config) -> Vec<Change> {
        let settings = map.settings();
        self.nodes.retain(|id, _| map.nodes().contains_key(id));

        let (mut starting, mut rising, mut going, mut out) = (BTreeMap::new(), Vec::new(), BTreeSet::new(), Vec::new());
        for (id, n) in map.nodes() {
            let known = self.nodes.entry(*id).or_default();
            let start = known.beats.iter().filter(|b| b.incarnation > n.incarnation).max_by_key(|b| b.incarnation);
            let registered = |b: &Beat| (b.incarnation, b.nonce) == (n.incarnation, n.nonce);
            let alive = start.is_some() || known.beats.iter().any(registered);
            if let Some(b) = start {
                starting.insert(*id, (b.incarnation, b.nonce));
            }
            // L4: every lease that this leader gave the node has run out,
            // and so has every one that a leader before it gave
            let silent = known.heard.map_or(self.since, |heard| heard.max(self.since));
            let lapsed = now >= silent + settings.wait();
            if n.up {
                known.down = None;
                if lapsed {
                    known.downing = true;
                    going.insert(*id);
                }
            } else {
                let down = *known.down.get_or_insert(now);
                // Not on a heartbeat from so long ago that the node would
                // go down again at once
                if alive && !lapsed {
                    rising.push(*id);
                } else if n.state == StoreState::In && now >= down + settings.down_out {
                    out.push(*id);
                }
            }
        }

        // A group goes to a node that this command leaves as it is, and
        // of those to the one that is to lead it before the others (5)
        let fit = |n: &NodeId| map.nodes()[n].up && !going.contains(n) && !starting.contains_key(n);
        let heir = |g: &Group, but: Option<NodeId>| {
            g.in_sync().filter(|n| Some(*n) != but && fit(n)).min_by_key(|n| g.rank(*n))
        };
        let heirs = |of: NodeId, itself: bool| -> BTreeMap<GroupId, NodeId> {
            map.groups().iter()
                .filter(|(_, g)| g.primary() == Some(of))
                .filter_map(|(id, g)| Some((*id, heir(g, Some(of)).or(itself.then_some(of))?)))
                .collect()
        };

        let mut changes = Vec::new();
        for (node, (incarnation, nonce)) in &starting {
            let (node, incarnation, nonce) = (*node, *incarnation, *nonce);
            changes.push(Change::Register { node, incarnation, nonce, primaries: heirs(node, true) });
        }
        changes.extend(rising.iter().map(|node| Change::Up { node: *node }));
        changes.extend(going.iter().map(|node| Change::Down { node: *node, primaries: heirs(*node, false) }));
        changes.extend(out.iter().map(|node| Change::State { node: *node, state: StoreState::Out }));

        // P2
        for id in &self.orphans {
            if changes.len() >= cfg.command {
                break;
            }
            let Some(g) = map.groups().get(id).filter(|g| g.primary().is_none()) else { continue };
            if !map.fenced(g) && !self.seen(g) {
                continue;
            }
            if let Some(node) = heir(g, None) {
                changes.push(Change::Name { group: *id, epoch: g.epoch, node });
            }
        }
        changes
    }

    /// Placement's part of a command: the targets that it names for the
    /// map, a command's worth at a time, and once it names none that the
    /// map does not have, a step for each group that is not at its target
    /// and has one to take. Placement goes by the targets that the map has,
    /// so it is asked again when those that it named are there.
    fn place(&mut self, map: &Map, cfg: &Config) -> Vec<Change> {
        if self.plan.is_empty() && self.stale {
            let other = |(id, (target, home)): &(GroupId, (placement::Target, NodeId))| {
                let g = &map.groups()[id];
                (&g.target, g.home) != (target, *home)
            };
            let target = |(group, (target, home))| Change::Target { group, target, home };
            self.plan = placement::targets(map).into_iter().filter(other).map(target).collect();
            self.stale = false;
        }
        if !self.plan.is_empty() {
            return self.plan.drain(..self.plan.len().min(cfg.command)).collect();
        }

        // A learner that nobody fills takes no turn from one that can be
        let mut filling: BTreeMap<NodeId, usize> = BTreeMap::new();
        let led = self.moving.iter().map(|id| &map.groups()[id]).filter(|g| g.primary().is_some());
        let learners = led.flat_map(|g| &g.replicas).filter(|(_, r)| r.role == Role::Learner);
        learners.for_each(|(n, _)| *filling.entry(*n).or_default() += 1);
        let mut changes = Vec::new();
        for id in &self.moving {
            if changes.len() >= cfg.command {
                break;
            }
            let step = placement::step(map, *id, |n| filling.get(&n).is_none_or(|groups| *groups < cfg.fills));
            if let Some(Change::AddLearner { node, .. }) = &step {
                *filling.entry(*node).or_default() += 1;
            }
            changes.extend(step);
        }
        changes
    }

    /// What others ask for goes after the leader's own @changes.
    fn fill(&mut self, changes: &mut Vec<Change>, cfg: &Config) -> Flight {
        let mut flight = Flight { own: changes.len(), ..Flight::default() };
        while let Some(p) = self.queue.front() {
            if !flight.parts.is_empty() && changes.len() + p.changes.len() > cfg.command {
                break;
            }
            let p = self.queue.pop_front().expect("the front");
            flight.parts.push((p.from, p.id, p.changes.len()));
            changes.extend(p.changes);
        }
        flight
    }
}

pub struct Authority {
    cfg:  Config,
    raft: Raft,
    map:  Map,

    own:      Own,
    /// What tells this start from another of the same count.
    nonce:    u64,
    count:    Count,
    /// The lease is held while the clock is before this,
    lease:    Instant,
    /// and this one will be, once the map is at the epoch.
    promised: Option<(Epoch, Instant)>,
    beat_at:  Instant,
    /// The leader that the heartbeats go to.
    told:     Option<NodeId>,
    fault:    Option<Fault>,
    /// When the node last ran.
    ran:      Instant,

    lead: Option<Lead>,

    next_request: u64,
    requests:     BTreeMap<u64, Request>,

    /// For the shell to take.
    pub events: Vec<Event>,
}

impl Authority {
    /// The records of a cluster's first node.
    pub fn bootstrap(
        cluster: Uuid,
        lineage: u64,
        settings: Settings,
        uuid: Uuid,
        about: About,
    ) -> Result<Vec<RecordOp>, String> {
        let map = Map::bootstrap(cluster, lineage, settings, uuid, about);
        map.check()?;
        let node = map.node_of(uuid).expect("the first node is in its map");
        let mut ops = Raft::bootstrap(node);
        ops.extend(map.records());
        ops.push(record::put(OWN, &Own { uuid, node, incarnation: Incarnation(0) }));
        Ok(ops)
    }

    /// What a node that joins starts from, once the map has it: its number
    /// is there under its uuid.
    pub fn snapshot(&self) -> (Snap, Bytes) {
        (self.raft.snap().clone(), Bytes(wire::pack(&self.map)))
    }

    /// The records of a node that joins, from a member's snapshot().
    pub fn joined(uuid: Uuid, snap: &Snap, map: &Bytes) -> wire::Result<Vec<RecordOp>> {
        let map: Map = wire::unpack(&map.0)?;
        if map.epoch().0 != snap.index.0 || map.check().is_err() || !map.voters().eq(snap.voters.iter().copied()) {
            return Err(DecodeError::Invalid("a snapshot to join from"));
        }
        let node = map.node_of(uuid).ok_or(DecodeError::Invalid("a map without the node that joins"))?;
        // A voter has given votes that it must not forget
        if snap.voters.contains(&node) {
            return Err(DecodeError::Invalid("a voter that joins"));
        }
        let mut ops = Raft::joined(snap);
        ops.extend(map.records());
        ops.push(record::put(OWN, &Own { uuid, node, incarnation: map.nodes()[&node].incarnation }));
        Ok(ops)
    }

    /// A node as its records left it, at a new start.
    pub fn new(cfg: Config, seed: u64, now: Instant, records: &BTreeMap<RecordKey, Vec<u8>>) -> wire::Result<Self> {
        let own: Own = record::get(records.get(&OWN).ok_or(DecodeError::Invalid("no record of the node"))?)?;
        let mut rng = Rng::new(seed);
        let raft = raft::Config {
            id: own.node, election: cfg.election, heartbeat: cfg.round, retain: cfg.retain, batch: cfg.batch,
        };
        let raft = Raft::new(raft, rng.u64(), now, records)?;
        let map = Map::load(records, Epoch(raft.snap().index.0))?.ok_or(DecodeError::Invalid("no map"))?;

        let mut a = Authority {
            cfg, raft, map,
            own: Own { incarnation: Incarnation(own.incarnation.0 + 1), ..own },
            nonce: rng.u64(),
            count: Count::Due,
            lease: Instant::default(),
            promised: None,
            beat_at: now,
            told: None,
            fault: None,
            ran: now,
            lead: None,
            next_request: rng.u64(),
            requests: BTreeMap::new(),
            events: Vec::new(),
        };
        a.settle();
        Ok(a)
    }

    pub fn id(&self) -> NodeId {
        self.own.node
    }

    pub fn incarnation(&self) -> Incarnation {
        self.own.incarnation
    }

    pub fn map(&self) -> &Map {
        &self.map
    }

    pub fn raft(&self) -> &Raft {
        &self.raft
    }

    pub fn fault(&self) -> Option<Fault> {
        self.fault
    }

    pub fn holds_lease(&self, now: Instant) -> bool {
        now < self.lease
    }

    /// The node holds its lease while its clock is before this.
    pub fn lease(&self) -> Instant {
        self.lease
    }

    /// Whether the map has this start of the node. Until it has, the map
    /// may be older than the start, and what it gives the node may be gone.
    pub fn registered(&self) -> bool {
        let own = (self.own.incarnation, self.nonce);
        self.map.nodes().get(&self.own.node).is_some_and(|n| (n.incarnation, n.nonce) == own)
    }

    /// P1: whether this node may act as @group's primary.
    pub fn leads(&self, group: GroupId, now: Instant) -> bool {
        let named = |g: &Group| g.primary() == Some(self.own.node) && g.named.incarnation == self.own.incarnation;
        self.holds_lease(now) && self.map.groups().get(&group).is_some_and(named)
    }

    /// The node is about to stop. If it leads, a voter that holds the log
    /// is asked to lead in its place, so that the others need not learn of
    /// the stop by an election timeout. True when one was asked: this node
    /// leads no more when that one does, or leads on after an election
    /// timeout.
    pub fn resign(&mut self, now: Instant, io: &mut Io) -> bool {
        self.raft.hand_over(now, io)
    }

    pub fn deadline(&self) -> Option<Instant> {
        if self.fault.is_some() {
            return None;
        }
        let beat = (!matches!(self.count, Count::Pending(_))).then_some(self.beat_at);
        let ask = self.requests.values().map(|r| r.again).min();
        [self.raft.deadline(), beat, ask].into_iter().flatten().min()
    }

    pub fn step(&mut self, now: Instant, from: NodeId, m: msg::Message, io: &mut Io) {
        if self.fault.is_some() {
            return;
        }
        match m {
            msg::Message::Raft(m) => {
                let mut out = Out::default();
                self.raft.step(now, from, m, io, &mut out);
                self.after(now, out, io);
            }
            msg::Message::Authority(m) => self.message(now, from, m, io),
            msg::Message::Group { .. } | msg::Message::Client(_) => return,
        }
        self.run(now, io);
    }

    pub fn tick(&mut self, now: Instant, io: &mut Io) {
        if self.fault.is_some() {
            return;
        }
        let mut out = Out::default();
        self.raft.tick(now, io, &mut out);
        self.after(now, out, io);
        // What a leader does by the clock, it does this often
        if let Some(lead) = &mut self.lead {
            lead.dirty = true;
        }
        self.run(now, io);
    }

    /// The shell has told @io already.
    pub fn persisted(&mut self, now: Instant, seq: u64, io: &mut Io) {
        if self.fault.is_some() {
            return;
        }
        let mut out = Out::default();
        self.raft.persisted(now, seq, io, &mut out);
        self.after(now, out, io);
        if matches!(self.count, Count::Pending(at) if at <= seq) {
            self.count = Count::Durable;
            self.beat_at = now;
        }
        self.run(now, io);
    }

    /// Changes for the leader to propose. The answer is an event, when it
    /// comes. Until then the request is sent again, and its changes may
    /// meet the map twice: one that names no epoch is then made again,
    /// over whatever was made of it since.
    pub fn request(&mut self, now: Instant, changes: Vec<Change>, io: &mut Io) -> u64 {
        let id = self.next_request;
        self.next_request = id.wrapping_add(1);
        if changes.is_empty() || changes.iter().any(leaders) {
            let results = vec![Err(Refused::Leaders); changes.len()];
            self.events.push(Event::Answer { id, epoch: self.map.epoch(), results });
        } else {
            self.requests.insert(id, Request { changes, again: now });
            self.run(now, io);
        }
        id
    }

    fn message(&mut self, now: Instant, from: NodeId, m: Message, io: &mut Io) {
        match m {
            Message::Heartbeat { incarnation, nonce, epoch, sent } => {
                self.heard(now, from, incarnation, nonce, epoch, sent)
            }
            Message::Ack { incarnation, nonce, epoch, sent } => self.acked(now, incarnation, nonce, epoch, sent),
            Message::Propose { id, changes } => {
                let Some(lead) = &mut self.lead else { return };
                if !self.map.nodes().contains_key(&from) {
                    return;
                }
                if changes.iter().any(leaders) {
                    let results = vec![Err(Refused::Leaders); changes.len()];
                    let m = Message::Answer { id, epoch: self.map.epoch(), results };
                    io.send_now(from, msg::Message::Authority(m));
                } else {
                    lead.take(from, id, changes);
                }
            }
            Message::Answer { id, epoch, results } => self.answered(id, epoch, results),
        }
    }

    fn run(&mut self, now: Instant, io: &mut Io) {
        if self.fault.is_some() {
            return;
        }
        // What reached a leader while it did not run is still unread: it
        // holds no silence against a node before it has listened again
        if let Some(lead) = &mut self.lead
            && now >= self.ran + self.map.settings().heartbeat
        {
            lead.since = now;
        }
        self.ran = now;
        if let Count::Due = self.count {
            self.count = Count::Pending(io.persist(vec![record::put(OWN, &self.own)]));
        }
        self.beat(now, io);
        self.ask(now, io);
        self.acks(now, io);
        self.propose(now, io);
    }

    /// Whether this node leads, and since when.
    fn follow(&mut self, now: Instant) {
        let Some(from) = self.raft.led_from() else {
            self.lead = None;
            return;
        };
        let term = self.raft.term();
        if self.lead.as_ref().is_some_and(|l| l.term == term) {
            return;
        }
        let groups = |of: fn(&Group) -> bool| self.map.groups().iter().filter(move |(_, g)| of(g)).map(|(id, _)| *id);
        let (orphans, moving) = (groups(|g| g.primary().is_none()).collect(), groups(|g| !g.placed()).collect());
        self.lead = Some(Lead {
            term, since: now, from, orphans, moving, stale: true, looked: now, held: from,
            ..Lead::default()
        });
    }

    /// L1.
    fn beat(&mut self, now: Instant, io: &mut Io) {
        let leader = self.raft.leader();
        // A new leader knows nothing of this node, and marks down whom it
        // has not heard
        if leader != self.told {
            self.told = leader;
            self.beat_at = now;
        }
        if !matches!(self.count, Count::Durable) || now < self.beat_at {
            return;
        }
        self.beat_at = now + self.map.settings().heartbeat;
        // Claim B: whoever acts for a group asks leads(), so what the map
        // at this epoch took from the node, the node has let go
        let (incarnation, nonce, epoch) = (self.own.incarnation, self.nonce, self.map.epoch());
        match leader {
            Some(leader) if leader == self.own.node => self.heard(now, leader, incarnation, nonce, epoch, now),
            Some(leader) => {
                let m = Message::Heartbeat { incarnation, nonce, epoch, sent: now };
                io.send_now(leader, msg::Message::Authority(m));
            }
            None => {}
        }
    }

    /// The requests that are due go to the leader.
    fn ask(&mut self, now: Instant, io: &mut Io) {
        let leader = self.raft.leader();
        for (id, r) in self.requests.iter_mut().filter(|(_, r)| now >= r.again) {
            r.again = now + self.cfg.retry;
            match (&mut self.lead, leader) {
                (Some(lead), _) => lead.take(self.own.node, *id, r.changes.clone()),
                (None, Some(leader)) => {
                    let m = Message::Propose { id: *id, changes: r.changes.clone() };
                    io.send_now(leader, msg::Message::Authority(m));
                }
                (None, None) => {}
            }
        }
    }

    fn answered(&mut self, id: u64, epoch: Epoch, results: Results) {
        if self.requests.remove(&id).is_some() {
            self.events.push(Event::Answer { id, epoch, results });
        }
    }

    /// The leader's side of L1: a heartbeat has arrived.
    fn heard(&mut self, now: Instant, from: NodeId, incarnation: Incarnation, nonce: u64, epoch: Epoch, sent: Instant) {
        let (Some(lead), Some(n)) = (&mut self.lead, self.map.nodes().get(&from)) else { return };
        // Of a start before the one that the map has, or of one of the same
        // count that is another daemon's: whoever it is holds nothing that
        // the map gives the node
        let registered = (incarnation, nonce) == (n.incarnation, n.nonce);
        if !registered && incarnation <= n.incarnation {
            return;
        }
        let known = lead.nodes.entry(from).or_default();
        known.heard = Some(now);
        known.applied = known.applied.max(Some(epoch));
        if known.beats.len() == BEATS {
            known.beats.pop_front();
        }
        // L2: the round that shows this node still led after the heartbeat
        // arrived is one that begins from now on
        let round = self.raft.rounds().map_or(0, |(round, _)| round) + 1;
        known.beats.push_back(Beat { incarnation, nonce, sent, round });
        lead.dirty = true;
    }

    /// L2: an acknowledgement for each heartbeat whose round a quorum has
    /// answered, of a node that the map says is up.
    fn acks(&mut self, now: Instant, io: &mut Io) {
        let (Some(lead), Some((_, confirmed))) = (&mut self.lead, self.raft.rounds()) else { return };
        // L4: an entry that this leader inherited may mark a node down
        if self.raft.snap().index < lead.from {
            return;
        }
        let (epoch, me) = (self.map.epoch(), self.own.node);
        if lead.acked == (confirmed, epoch) {
            return;
        }
        lead.acked = (confirmed, epoch);

        let mut own = None;
        for (id, known) in &mut lead.nodes {
            // L4: none while the command that marks it down is on its way
            let Some(n) = self.map.nodes().get(id).filter(|n| n.up && !known.downing) else { continue };
            let ready = |b: &Beat| b.round <= confirmed && (b.incarnation, b.nonce) == (n.incarnation, n.nonce);
            let Some(newest) = known.beats.iter().rposition(ready) else { continue };
            let beat = known.beats.drain(..=newest).next_back().expect("the one found");
            if *id == me {
                own = Some(beat.sent);
            } else {
                let m = Message::Ack { incarnation: beat.incarnation, nonce: beat.nonce, epoch, sent: beat.sent };
                io.send_now(*id, msg::Message::Authority(m));
            }
        }
        if let Some(sent) = own {
            self.acked(now, self.own.incarnation, self.nonce, epoch, sent);
        }
    }

    /// L3: the node's side of an acknowledgement.
    fn acked(&mut self, now: Instant, incarnation: Incarnation, nonce: u64, epoch: Epoch, sent: Instant) {
        // For another start, or from a time that this clock has not shown
        if (incarnation, nonce) != (self.own.incarnation, self.nonce) || sent > now {
            return;
        }
        let until = sent + self.map.settings().lease;
        if epoch <= self.map.epoch() {
            self.lease = self.lease.max(until);
        } else if self.promised.is_none_or(|(_, held)| until > held) {
            self.promised = Some((epoch, until));
        }
    }

    /// The leader's next entry, if it is time for one: what it has to change
    /// itself; or else a step of the voters towards what the map asks for
    /// (voters.rs); or else placement's part (placement.rs) and what others
    /// ask for. Those two take turns. Requests that keep coming so do not
    /// keep the voters as they are; and the steps, of which the last may
    /// take the lead from this node and what waits with it, do not keep the
    /// answers back.
    fn propose(&mut self, now: Instant, io: &mut Io) {
        let Some(lead) = &mut self.lead else { return };
        let waits = lead.flight.is_some() || self.raft.snap().index < lead.from || self.raft.hands_over();
        if !lead.dirty || waits {
            return;
        }
        lead.dirty = false;

        let mut out = Out::default();
        let mut changes = lead.duties(&self.map, now, &self.cfg);
        let mut voters = None;
        let turn = !lead.stepped || lead.queue.is_empty();
        if changes.is_empty() && turn && now >= lead.looked + self.cfg.round && self.raft.voters_settled() {
            // A node follows when it has answered since the look before,
            // and has what was committed then. One that the leader only
            // takes to be there would hold a vote that the quorum may need
            let looked = core::mem::replace(&mut lead.looked, now);
            let held = core::mem::replace(&mut lead.held, self.raft.commit());
            let me = self.own.node;
            let follows = |(matched, heard): (Index, Instant)| matched >= held && heard >= looked;
            let follows = |n: NodeId| n == me || self.raft.peer(n).is_some_and(follows);
            let goal = voters::wanted(&self.map, self.raft.voters(), me);
            let next = voters::step(self.raft.voters(), &goal, me, follows);
            // 2.5: the step that takes this node's own vote is for another
            // to take, who then leads without an election to wait for
            if next.as_ref().is_some_and(|next| !next.contains(&me)) && !lead.handed {
                lead.handed = self.raft.hand_over(now, io);
                if lead.handed {
                    return;
                }
            } else if let Some(next) = next {
                voters = self.raft.propose_voters(now, next, io, &mut out);
            }
        }
        lead.stepped = voters.is_some();
        lead.flight = match voters {
            Some(index) => Some(Flight { index, ..Flight::default() }),
            None => {
                // After what the leader has to change, a group is not as
                // placement saw it
                if changes.is_empty() {
                    changes = lead.place(&self.map, &self.cfg);
                }
                let flight = lead.fill(&mut changes, &self.cfg);
                (!changes.is_empty()).then(|| {
                    let index = self.raft.propose(now, Bytes(wire::pack(&changes)), io, &mut out);
                    Flight { index: index.expect("this node leads"), ..flight }
                })
            }
        };
        self.after(now, out, io);
    }

    /// What Raft leaves to do after a step.
    fn after(&mut self, now: Instant, out: Out, io: &mut Io) {
        // Before the entries: where this node had one on its way as the
        // leader of a term before, the log may now have another's
        self.follow(now);
        for (index, entry) in out.committed {
            let (changes, voters) = match entry.body {
                Body::Command(command) => match wire::unpack(&command.0) {
                    Ok(changes) => (changes, None),
                    Err(_) => return self.stop(Fault::Unreadable),
                },
                Body::Voters(voters) => (Vec::new(), Some(voters)),
                Body::Noop => (Vec::new(), None),
            };
            self.apply(now, index, changes, voters, io);
            if self.fault.is_some() {
                return;
            }
        }
        if let Some(install) = out.install {
            let votes = |map: &Map| map.voters().eq(install.voters.iter().copied());
            let read = |map: &Map| map.epoch().0 == install.index.0 && map.check().is_ok() && votes(map);
            let Some(map) = wire::unpack::<Map>(&install.data.0).ok().filter(read) else {
                return self.stop(Fault::Unreadable);
            };
            self.map = map;
            self.raft.installed(install, self.map.replace(), io);
            self.beat_at = now;
            self.settle();
            self.events.push(Event::Installed { epoch: self.map.epoch() });
        }
        for to in out.want_snapshot {
            self.raft.send_snapshot(now, to, Bytes(wire::pack(&self.map)), io);
        }
    }

    /// The entry at @index: a command's @changes, or the @voters.
    fn apply(
        &mut self,
        now: Instant,
        index: Index,
        changes: Vec<Change>,
        voters: Option<BTreeSet<NodeId>>,
        io: &mut Io,
    ) {
        let (epoch, me) = (Epoch(index.0), self.own.node);
        let mut released = false;
        let applied = match &voters {
            Some(voters) => self.map.voted(epoch, voters),
            None => self.map.apply_seen(epoch, &changes, |map, change, result| {
                if let (Change::Release { group, .. }, Ok(())) = (change, result) {
                    released |= map.groups()[group].named.node == me;
                }
            }),
        };
        self.raft.applied(index, applied.ops, io);
        // P2: the leader waits to see this node at the epoch that took a
        // group from it
        if released {
            self.beat_at = now;
        }
        self.settle();

        let mut own = Vec::new();
        if let Some(lead) = &mut self.lead {
            for id in &applied.groups {
                let g = &self.map.groups()[id];
                let is = |set: &mut BTreeSet<GroupId>, of: bool| if of { set.insert(*id) } else { set.remove(id) };
                is(&mut lead.orphans, g.primary().is_none());
                is(&mut lead.moving, !g.placed());
            }
            // What placement named holds for as long as nothing but those
            // targets changes what it goes by
            let flight = lead.flight.take_if(|f| f.index == index);
            let made = flight.as_ref().map_or(0, |f| f.own);
            for (at, (change, result)) in changes.iter().zip(&applied.results).enumerate() {
                if result.is_ok() && placement::touches(change) {
                    lead.stale = true;
                    if at >= made || !matches!(change, Change::Target { .. }) {
                        lead.plan.clear();
                    }
                }
            }
            lead.dirty = true;

            if let Some(flight) = flight {
                // What the leader changes itself it has made from the map
                // that the entry met, or it is a target, named for a map
                // that has since changed in nothing a target goes by: only
                // a group that the entry changed before it named a primary
                // for it is another by then
                let taken = |(change, result): (&Change, &Result<(), Refused>)| {
                    result.is_ok() || matches!((change, result), (Change::Name { .. }, Err(Refused::Stale)))
                };
                debug_assert!(changes.iter().zip(&applied.results).take(flight.own).all(taken));
                let mut results = applied.results.iter().skip(flight.own).copied();
                for (from, id, count) in flight.parts {
                    let results: Results = results.by_ref().take(count).collect();
                    lead.asked.remove(&(from, id));
                    if from == me {
                        own.push((id, results));
                    } else {
                        io.send_now(from, msg::Message::Authority(Message::Answer { id, epoch, results }));
                    }
                }
                lead.nodes.values_mut().for_each(|known| known.downing = false);
            }
            // Every node of the map gets the log, a voter or not: also one
            // that this entry has made a node, or has taken the vote from
            let learners = self.map.nodes().keys().filter(|n| !self.raft.voters().contains(n)).copied().collect();
            self.raft.set_learners(now, learners);
        }
        self.events.push(match voters {
            Some(voters) => Event::Voted { epoch, voters },
            None => Event::Applied { epoch, changes, results: applied.results },
        });
        for (id, results) in own {
            self.answered(id, epoch, results);
        }
    }

    /// After the map has changed: the lease that waited for it, and whether
    /// the map still has this start of the node.
    fn settle(&mut self) {
        if let Some((_, until)) = self.promised.take_if(|(epoch, _)| *epoch <= self.map.epoch()) {
            self.lease = self.lease.max(until);
        }
        let (incarnation, nonce) = (self.own.incarnation, self.nonce);
        match self.map.nodes().get(&self.own.node) {
            None => self.stop(Fault::Removed),
            Some(n) if n.incarnation > incarnation || (n.incarnation == incarnation && n.nonce != nonce) => {
                self.stop(Fault::Fenced)
            }
            Some(_) => {}
        }
    }

    fn stop(&mut self, fault: Fault) {
        self.fault = Some(fault);
        self.lease = Instant::default();
        self.promised = None;
        self.lead = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::map::{Apart, Kind, Policy};
    use crate::object::HashKey;
    use crate::record::Persist;

    type Records = BTreeMap<RecordKey, Vec<u8>>;
    type Park = fn(NodeId, NodeId, &msg::Message) -> bool;

    const COMMAND: usize = 256;

    fn n(id: u32) -> NodeId {
        NodeId(id)
    }

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    fn before(at: Instant, by: Duration) -> Instant {
        Instant::from_nanos(at.nanos() - by.nanos())
    }

    fn g(index: u32) -> GroupId {
        GroupId { pool: crate::ids::PoolId(1), index }
    }

    fn about(name: &str) -> About {
        About { name: name.into(), max_copies: 2, ..About::default() }
    }

    struct Member {
        records: Records,
        a:       Option<Authority>,
        io:      Io,
        /// What the disk has not completed, and how many it still may: all,
        /// if None.
        disk:    VecDeque<Persist>,
        budget:  Option<usize>,
        events:  Vec<Event>,
        starts:  u64,
    }

    /// Nodes on one clock, with a network and disks that take no time: what
    /// is sent arrives at once, unless something holds it.
    struct Bench {
        now:    Instant,
        nodes:  BTreeMap<NodeId, Member>,
        mail:   VecDeque<(NodeId, NodeId, msg::Message)>,
        /// What is held back, and what holds a message back.
        parked: Vec<(NodeId, NodeId, msg::Message)>,
        park:   Option<Park>,
        /// Nodes that nothing reaches and nothing leaves.
        cut:    BTreeSet<NodeId>,
        /// A node that does not run. What is sent to it is held back.
        asleep: Option<NodeId>,
        /// Every message sent, in order.
        sent:   Vec<(NodeId, NodeId, Message)>,
        batch:  usize,
    }

    impl Bench {
        /// A cluster of one node, which has not run yet.
        fn with(settings: Settings, batch: usize) -> Bench {
            let mut b = Bench {
                now: Instant::from_nanos(1 << 40),
                nodes: BTreeMap::new(),
                mail: VecDeque::new(),
                parked: Vec::new(),
                park: None,
                cut: BTreeSet::new(),
                asleep: None,
                sent: Vec::new(),
                batch,
            };
            let uuid = Uuid([1; 16]);
            let ops = Authority::bootstrap(Uuid([99; 16]), 7, settings, uuid, about("node1")).unwrap();
            b.add(n(1), ops);
            b
        }

        /// Stores 1 to @stores, up and with their leases.
        fn new(stores: u32) -> Bench {
            let mut b = Bench::with(Settings::default(), 16);
            b.run(4000);
            for _ in 1..stores {
                b.join(1, Kind::Store);
            }
            b.run(3000);
            b
        }

        fn add(&mut self, id: NodeId, ops: Vec<RecordOp>) {
            let mut records = Records::new();
            record::apply(&mut records, &ops);
            let m = Member {
                records, a: None, io: Io::default(), disk: VecDeque::new(), budget: None, events: Vec::new(), starts: 0,
            };
            self.nodes.insert(id, m);
            self.start(id.0);
        }

        fn start(&mut self, id: u32) {
            let m = self.nodes.get_mut(&n(id)).unwrap();
            m.starts += 1;
            let (election, round, retry) = (ms(1000), ms(100), ms(300));
            let cfg = Config { election, round, retain: 64, batch: self.batch, retry, fills: 2, command: COMMAND };
            m.a = Some(Authority::new(cfg, id as u64 * 1000 + m.starts, self.now, &m.records).unwrap());
        }

        /// The daemon dies, and what its disk had not completed is lost.
        fn crash(&mut self, id: u32) {
            let m = self.nodes.get_mut(&n(id)).unwrap();
            (m.a, m.io) = (None, Io::default());
            m.disk.clear();
        }

        fn a(&self, id: u32) -> &Authority {
            self.nodes[&n(id)].a.as_ref().unwrap()
        }

        fn map(&self, id: u32) -> &Map {
            self.a(id).map()
        }

        fn lease(&self, id: u32) -> bool {
            self.a(id).holds_lease(self.now)
        }

        /// The node that leads, in the latest term.
        fn leader(&self) -> u32 {
            let leads = |m: &&Member| m.a.as_ref().is_some_and(|a| a.raft.is_leader());
            let l = self.nodes.values().filter(leads).max_by_key(|m| m.a.as_ref().unwrap().raft.term());
            l.expect("a leader").a.as_ref().unwrap().own.node.0
        }

        /// The leader's map.
        fn led(&self) -> &Map {
            self.map(self.leader())
        }

        fn lead(&self) -> &Lead {
            self.a(self.leader()).lead.as_ref().unwrap()
        }

        fn group(&self) -> &Group {
            &self.led().groups()[&g(0)]
        }

        /// Everything that can happen at this moment.
        fn pump(&mut self) {
            let mut done = 0;
            let mut step = || {
                done += 1;
                assert!(done < 200_000, "the nodes come to no rest");
            };
            loop {
                let mut any = false;
                for (id, m) in &mut self.nodes {
                    let Some(a) = m.a.as_mut().filter(|_| self.asleep != Some(*id)) else { continue };
                    if a.deadline().is_some_and(|at| at <= self.now) {
                        a.tick(self.now, &mut m.io);
                        any = true;
                        step();
                    }
                    m.disk.extend(m.io.persist.drain(..));
                    while m.budget != Some(0)
                        && let Some(p) = m.disk.pop_front()
                    {
                        record::apply(&mut m.records, &p.ops);
                        m.io.persisted(p.seq);
                        a.persisted(self.now, p.seq, &mut m.io);
                        m.disk.extend(m.io.persist.drain(..));
                        m.budget = m.budget.map(|left| left - 1);
                        any = true;
                        step();
                    }
                    self.mail.extend(m.io.send.drain(..).map(|(to, msg)| (*id, to, msg)));
                    m.events.append(&mut a.events);
                }
                while let Some((from, to, msg)) = self.mail.pop_front() {
                    any = true;
                    step();
                    if let msg::Message::Authority(m) = &msg {
                        self.sent.push((from, to, m.clone()));
                    }
                    if self.cut.contains(&from) || self.cut.contains(&to) {
                        continue;
                    }
                    if self.asleep == Some(to) || self.park.is_some_and(|park| park(from, to, &msg)) {
                        self.parked.push((from, to, msg));
                        continue;
                    }
                    self.deliver(from, to, msg);
                }
                if !any {
                    return;
                }
            }
        }

        fn deliver(&mut self, from: NodeId, to: NodeId, msg: msg::Message) {
            // A node that has joined and not started yet is not there
            if let Some(m) = self.nodes.get_mut(&to)
                && let Some(a) = &mut m.a
            {
                a.step(self.now, from, msg, &mut m.io);
            }
        }

        fn run_to(&mut self, end: Instant) {
            loop {
                self.pump();
                let awake = self.nodes.iter().filter(|(id, _)| self.asleep != Some(**id));
                let next = awake.filter_map(|(_, m)| m.a.as_ref()?.deadline()).min();
                match next {
                    Some(at) if at <= end => self.now = at,
                    _ => break,
                }
            }
            self.now = end;
            self.pump();
        }

        fn run(&mut self, millis: u64) {
            self.run_to(self.now + ms(millis));
        }

        /// What was held back goes on its way, and nothing more is held.
        fn release(&mut self) {
            self.park = None;
            self.mail.extend(self.parked.drain(..));
            self.pump();
        }

        /// What was held back goes on its way, and what then follows is held.
        fn pass(&mut self) {
            for (from, to, msg) in core::mem::take(&mut self.parked) {
                self.deliver(from, to, msg);
            }
            self.pump();
        }

        /// A message as if @from had sent it.
        fn inject(&mut self, from: u32, to: u32, m: Message) {
            self.mail.push_back((n(from), n(to), msg::Message::Authority(m)));
            self.pump();
        }

        fn request(&mut self, via: u32, changes: Vec<Change>) -> u64 {
            let m = self.nodes.get_mut(&n(via)).unwrap();
            let id = m.a.as_mut().unwrap().request(self.now, changes, &mut m.io);
            self.pump();
            id
        }

        fn resign(&mut self, id: u32) -> bool {
            let m = self.nodes.get_mut(&n(id)).unwrap();
            let asked = m.a.as_mut().unwrap().resign(self.now, &mut m.io);
            self.pump();
            asked
        }

        fn answer(&self, via: u32, id: u64) -> Option<Results> {
            self.nodes[&n(via)].events.iter().find_map(|e| match e {
                Event::Answer { id: of, results, .. } if *of == id => Some(results.clone()),
                _ => None,
            })
        }

        /// A request and its answer, which comes within the second.
        fn ask(&mut self, via: u32, changes: Vec<Change>) -> Results {
            let id = self.request(via, changes);
            self.run(1000);
            self.answer(via, id).expect("an answer")
        }

        /// A node joins by way of @via, and starts.
        fn join(&mut self, via: u32, kind: Kind) -> u32 {
            let next = self.nodes.len() as u32 + 1;
            let uuid = Uuid([next as u8; 16]);
            assert_eq!(self.ask(via, vec![Change::Join { uuid, kind, about: about("joined") }]), [Ok(())]);
            let id = self.map(via).node_of(uuid).expect("the member has applied the answer by now");
            let (snap, map) = self.a(via).snapshot();
            self.add(id, Authority::joined(uuid, &snap, &map).unwrap());
            id.0
        }

        /// A pool of one group on @stores, the first its primary.
        fn pool_named(&mut self, name: &str, stores: &[u32]) {
            let policy = Policy { copies: stores.len() as u8, min: 1, apart: Apart::Host };
            let replicas = stores.iter().map(|id| (n(*id), 1)).collect();
            let groups = vec![(replicas, n(stores[0]))];
            let pool = Change::CreatePool { name: name.into(), key: HashKey([0; 16]), policy, groups };
            assert_eq!(self.ask(1, vec![pool]), [Ok(())]);
        }

        fn pool(&mut self, stores: &[u32]) {
            self.pool_named("pool", stores);
        }

        /// A heartbeat of @id's daemon, as sent at @sent.
        fn beat(&self, id: u32, sent: Instant) -> Message {
            let a = self.a(id);
            Message::Heartbeat { incarnation: a.own.incarnation, nonce: a.nonce, epoch: a.map.epoch(), sent }
        }

        /// The acknowledgements sent to @id, by the time of their heartbeat.
        fn acks(&self, id: u32) -> Vec<Instant> {
            let ack = |(_, to, m): &(NodeId, NodeId, Message)| match m {
                Message::Ack { sent, .. } if *to == n(id) => Some(*sent),
                _ => None,
            };
            self.sent.iter().filter_map(ack).collect()
        }

        /// The epoch of the last entry with a change that @is.
        fn epoch_of(&self, is: impl Fn(&Change) -> bool) -> Epoch {
            let made = |e: &Event| match e {
                Event::Applied { epoch, changes, .. } if changes.iter().any(&is) => Some(*epoch),
                _ => None,
            };
            self.nodes[&n(self.leader())].events.iter().rev().find_map(made).expect("the change was made")
        }

        fn voters(&self) -> Vec<u32> {
            self.a(self.leader()).raft.voters().iter().map(|v| v.0).collect()
        }
    }

    fn from(id: u32) -> Park {
        // A fn cannot capture, and four nodes are enough to hold back.
        match id {
            1 => |from, _, m| from == n(1) && matches!(m, msg::Message::Authority(_)),
            2 => |from, _, m| from == n(2) && matches!(m, msg::Message::Authority(_)),
            3 => |from, _, m| from == n(3) && matches!(m, msg::Message::Authority(_)),
            _ => |from, _, m| from == n(4) && matches!(m, msg::Message::Authority(_)),
        }
    }

    #[test]
    fn the_first_node_registers_comes_up_and_holds_a_lease() {
        let mut b = Bench::with(Settings::default(), 16);
        assert!(!b.lease(1));
        b.run(4000);

        let me = &b.map(1).nodes()[&n(1)];
        assert!(b.a(1).raft.is_leader());
        assert_eq!((b.a(1).id(), b.a(1).incarnation()), (n(1), me.incarnation));
        assert_eq!((me.incarnation, me.nonce, me.up, me.state), (Incarnation(1), b.a(1).nonce, true, StoreState::In));
        assert!(b.lease(1));
        // The lease runs for D from the heartbeat that was last acknowledged
        let lease = b.a(1).lease;
        assert!(lease > b.now + ms(2800) && lease <= b.now + ms(4000));
        assert!(b.a(1).holds_lease(before(lease, Duration::from_nanos(1))) && !b.a(1).holds_lease(lease));
    }

    #[test]
    fn a_leader_hears_itself_without_the_network() {
        let mut b = Bench::with(Settings::default(), 16);
        b.cut.insert(n(1));
        b.run(12_000);
        assert!(b.lease(1) && b.map(1).nodes()[&n(1)].up);
    }

    #[test]
    fn a_start_is_on_disk_before_it_is_told() {
        let mut b = Bench::new(2);
        assert_eq!(b.led().nodes()[&n(2)].incarnation, Incarnation(1));

        b.crash(2);
        b.nodes.get_mut(&n(2)).unwrap().budget = Some(0);
        b.start(2);
        let told = b.sent.len();
        b.run(3000);
        assert!(b.sent[told..].iter().all(|(from, ..)| *from != n(2)), "a start that is not on disk was told");
        assert_eq!(b.led().nodes()[&n(2)].incarnation, Incarnation(1));

        b.nodes.get_mut(&n(2)).unwrap().budget = None;
        b.run(1000);
        assert_eq!(b.led().nodes()[&n(2)].incarnation, Incarnation(2));
        assert!(b.lease(2));

        // The count goes on from the one on disk, also when the map never had it
        b.crash(2);
        b.cut.insert(n(2));
        b.start(2);
        b.run(500);
        b.crash(2);
        b.cut.clear();
        b.start(2);
        b.run(1000);
        assert_eq!(b.led().nodes()[&n(2)].incarnation, Incarnation(4));
    }

    #[test]
    fn a_node_joins_from_a_member_s_snapshot() {
        let mut b = Bench::new(1);
        assert_eq!(b.join(1, Kind::Store), 2);
        b.run(2000);
        // by way of a member that does not lead
        assert_eq!(b.join(2, Kind::Store), 3);
        b.run(3000);

        for id in 1..=3 {
            assert_eq!(b.map(id), b.led(), "node {id} has another map");
            let me = &b.led().nodes()[&n(id)];
            assert_eq!((me.incarnation, me.up, me.state), (Incarnation(1), true, StoreState::In));
            assert!(b.lease(id), "node {id} holds no lease");
        }
        // A node that is in the map already joins again as what it is
        let again = Change::Join { uuid: Uuid([3; 16]), kind: Kind::Store, about: about("again") };
        assert_eq!(b.ask(3, vec![again]), [Err(Refused::Done)]);
    }

    #[test]
    fn the_voters_follow_the_stores() {
        let mut b = Bench::new(2);
        assert_eq!(b.voters(), [1]);
        let witness = b.join(2, Kind::Witness);
        b.run(3000);
        assert_eq!(b.voters(), [1, 2, witness]);

        // A third store, and the witness votes no more; it still gets the log
        let third = b.join(1, Kind::Store);
        b.run(3000);
        assert_eq!(b.voters(), [1, 2, third]);
        let before = b.map(witness).epoch();
        assert_eq!(b.ask(1, vec![Change::Describe { node: n(1), about: about("renamed") }]), [Ok(())]);
        assert!(b.map(witness).epoch() > before);
        for id in [1, 2, witness, third] {
            assert_eq!(b.a(id).raft.voters(), b.a(1).raft.voters(), "node {id} has other voters");
        }
    }

    #[test]
    fn a_heartbeat_waits_for_a_round_that_began_after_it() {
        let mut b = Bench::new(3);
        assert_eq!((b.leader(), b.voters()), (1, vec![1, 2, 3]));
        // One that node 2 sent at a time of its own, to tell it by
        let sent = before(b.now, Duration::from_nanos(7));
        let beat = b.beat(2, sent);
        b.crash(2);

        // A round begins, and its answers are held back
        b.park = Some(|_, to, m| to == n(1) && matches!(m, msg::Message::Raft(raft::Message::AppendReply { .. })));
        b.run(100);
        let (round, confirmed) = b.a(1).raft.rounds().unwrap();
        assert!(round > confirmed);
        b.inject(2, 1, beat);

        // They show that node 1 led when the round began, which was before
        b.release();
        assert_eq!(b.a(1).raft.rounds().unwrap().1, round);
        assert!(!b.acks(2).contains(&sent), "L2: an acknowledgement by a round that began before the heartbeat came");

        b.run(100);
        assert!(b.acks(2).contains(&sent));
    }

    #[test]
    fn the_heartbeats_that_wait_for_a_round_are_the_last_few() {
        let mut b = Bench::new(3);
        let ago = |nanos: u64| before(b.now, Duration::from_nanos(nanos));
        let sent: Vec<Instant> = (1..=BEATS as u64 + 2).rev().map(ago).collect();
        for at in &sent {
            let beat = b.beat(2, *at);
            b.inject(2, 1, beat);
        }
        let waiting: Vec<Instant> = b.lead().nodes[&n(2)].beats.iter().map(|beat| beat.sent).collect();
        assert_eq!(waiting, sent[2..]);
    }

    #[test]
    fn a_new_leader_acknowledges_once_its_first_entry_is_applied() {
        let mut b = Bench::new(3);
        b.crash(1);
        b.run(4500);
        // Nothing has followed the entry that the leader began with
        assert_eq!(b.a(b.leader()).raft.snap().index, b.lead().from);
        assert!(b.lease(2) && b.lease(3));
    }

    #[test]
    fn a_lease_is_held_once_the_epoch_of_its_acknowledgement_is_applied() {
        let mut b = Bench::new(3);
        b.park = Some(from(2));
        b.run(4500);
        assert!(!b.lease(2) && b.led().nodes()[&n(2)].up);

        // The heartbeat left a while ago, and the lease runs from then
        let (incarnation, nonce, sent) = (b.a(2).own.incarnation, b.a(2).nonce, before(b.now, ms(300)));
        let epoch = Epoch(b.map(2).epoch().0 + 1);
        b.inject(1, 2, Message::Ack { incarnation, nonce, epoch, sent });
        assert!(!b.lease(2), "L3: a lease before the map is at the epoch that came with it");

        assert_eq!(b.ask(1, vec![Change::Describe { node: n(1), about: about("renamed") }]), [Ok(())]);
        assert!(b.map(2).epoch() >= epoch);
        assert_eq!(b.a(2).lease, sent + ms(4000));
    }

    #[test]
    fn the_lease_that_waits_for_an_epoch_is_the_longest_that_came_with_one() {
        let mut b = Bench::new(3);
        b.park = Some(from(2));
        b.run(4100);
        assert!(!b.lease(2) && b.led().nodes()[&n(2)].up);

        let (incarnation, nonce, now) = (b.a(2).own.incarnation, b.a(2).nonce, b.now);
        let next = Epoch(b.map(2).epoch().0 + 1);
        let ack = |ago: u64, epoch: Epoch| Message::Ack { incarnation, nonce, epoch, sent: before(now, ms(ago)) };
        // The last is as long as the one before it, and waits for more
        for m in [ack(300, next), ack(500, next), ack(100, next), ack(100, Epoch(next.0 + 1))] {
            b.inject(1, 2, m);
        }
        assert!(!b.lease(2));

        b.request(1, vec![Change::Describe { node: n(1), about: about("renamed") }]);
        assert_eq!((b.map(2).epoch(), b.a(2).lease), (next, before(now, ms(100)) + ms(4000)));
    }

    #[test]
    fn an_acknowledgement_is_for_the_start_that_sent_the_heartbeat() {
        let mut b = Bench::new(3);
        b.park = Some(from(2));
        b.run(4500);
        assert!(!b.lease(2));

        let (incarnation, nonce, epoch, sent) = (b.a(2).own.incarnation, b.a(2).nonce, b.map(2).epoch(), b.now);
        b.inject(1, 2, Message::Ack { incarnation, nonce: nonce ^ 1, epoch, sent });
        b.inject(1, 2, Message::Ack { incarnation: Incarnation(incarnation.0 - 1), nonce, epoch, sent });
        b.inject(1, 2, Message::Ack { incarnation, nonce, epoch, sent: sent + ms(1) });
        assert!(!b.lease(2));
        b.inject(1, 2, Message::Ack { incarnation, nonce, epoch, sent });
        assert!(b.lease(2));
    }

    #[test]
    fn a_node_is_marked_down_when_its_leases_have_run_out() {
        let mut b = Bench::new(3);
        b.crash(3);
        let heard = b.lead().nodes[&n(3)].heard.unwrap();
        b.run_to(before(heard + b.led().settings().wait(), ms(1)));
        assert!(b.led().nodes()[&n(3)].up);
        b.run(100);
        assert!(!b.led().nodes()[&n(3)].up);
        assert!(b.lease(1) && b.lease(2));
    }

    #[test]
    fn a_leader_that_did_not_run_holds_no_silence_against_a_node() {
        let mut b = Bench::new(2);
        assert_eq!((b.leader(), b.voters()), (1, vec![1]));
        let downs = |b: &Bench| {
            let down = |e: &&Event| matches!(e, Event::Applied { changes, .. } if changes.iter().any(leaders));
            b.nodes[&n(1)].events.iter().filter(down).count()
        };
        let before_it = downs(&b);

        // Node 2 says that it is there all the while, to a leader that is not
        b.asleep = Some(n(1));
        b.run(7000);
        b.asleep = None;
        b.pump();
        b.release();
        b.run(300);
        assert!(b.led().nodes()[&n(2)].up && b.lease(2));
        assert_eq!(downs(&b), before_it, "the leader made a change of its own");

        // One that says no more goes down a wait after the leader ran again
        b.asleep = Some(n(1));
        b.run(3000);
        b.crash(2);
        b.run(4000);
        b.asleep = None;
        let woke = b.now;
        b.pump();
        b.release();
        b.run_to(before(woke + b.led().settings().wait(), ms(1)));
        assert!(b.led().nodes()[&n(2)].up);
        b.run(100);
        assert!(!b.led().nodes()[&n(2)].up);
    }

    #[test]
    fn a_new_leader_waits_before_it_marks_a_node_down() {
        let mut b = Bench::new(4);
        assert_eq!((b.leader(), b.voters()), (1, vec![1, 2, 3]));
        b.crash(1);
        b.crash(4);
        b.run(2500);
        let (leader, since) = (b.leader(), b.lead().since);
        assert_ne!(leader, 1);
        assert!(b.lead().nodes.get(&n(4)).is_none_or(|known| known.heard.is_none()));

        // Node 4 was heard by the leader before, which may have given it a lease just then
        b.run_to(before(since + b.led().settings().wait(), ms(1)));
        assert!(b.led().nodes()[&n(4)].up && b.led().nodes()[&n(1)].up);
        b.run(100);
        assert!(!b.led().nodes()[&n(4)].up && !b.led().nodes()[&n(1)].up);
    }

    #[test]
    fn a_new_leader_gives_the_voters_a_round_before_it_looks_at_them() {
        let mut b = Bench::new(3);
        // Nothing of the new leader's is committed, so it has not looked yet
        b.park = Some(|_, _, m| matches!(m, msg::Message::Raft(raft::Message::AppendReply { .. })));
        b.crash(1);
        let end = b.now + ms(10_000);
        while !b.nodes.values().any(|m| m.a.as_ref().is_some_and(|a| a.raft.is_leader())) {
            assert!(b.now < end, "no node comes to lead");
            b.run(10);
        }
        assert_eq!(b.lead().looked, b.lead().since);
    }

    #[test]
    fn a_node_that_is_down_comes_up_before_it_is_acknowledged() {
        let mut b = Bench::new(3);
        b.park = Some(from(3));
        b.run(7000);
        assert!(!b.led().nodes()[&n(3)].up && !b.lease(3));
        let down = b.led().epoch();
        let acks = b.acks(3).len();

        b.release();
        b.run(300);
        assert!(b.led().nodes()[&n(3)].up);
        let ack = b.sent.iter().find_map(|(_, to, m)| match m {
            Message::Ack { epoch, sent, .. } if *to == n(3) && b.acks(3)[acks..].contains(sent) => Some(*epoch),
            _ => None,
        });
        assert!(ack.expect("an acknowledgement") > down, "L2: acknowledged at an epoch in which the node is down");
        assert!(b.lease(3));
    }

    #[test]
    fn a_start_takes_the_groups_from_the_one_before() {
        let mut b = Bench::new(3);
        b.pool(&[2, 1, 3]);
        assert!(b.a(2).leads(g(0), b.now) && !b.a(1).leads(g(0), b.now));
        let before = b.group().epoch;

        b.crash(2);
        b.start(2);
        b.run(500);
        // The group went to a member that is up, in the command that registered the start
        let (group, me) = (b.group(), &b.led().nodes()[&n(2)]);
        assert_eq!((me.incarnation, me.up), (Incarnation(2), true));
        assert_eq!((group.primary(), group.is_in_sync(n(2))), (Some(n(1)), true));
        assert!(group.epoch > before);
        assert!(b.a(1).leads(g(0), b.now) && !b.a(2).leads(g(0), b.now) && b.lease(2));

        // With no other member in sync, it goes to the new start
        b.pool_named("alone", &[3]);
        b.crash(3);
        b.start(3);
        b.run(500);
        let group = &b.led().groups()[&GroupId { pool: crate::ids::PoolId(2), index: 0 }];
        assert_eq!(group.named, crate::map::Named { node: n(3), incarnation: Incarnation(2) });
        assert_eq!(group.released, None);
    }

    #[test]
    fn a_node_that_goes_down_hands_its_groups_on() {
        let mut b = Bench::new(3);
        b.pool(&[3, 2, 1]);
        b.crash(3);
        b.run(7000);

        // It stays in sync: only the group's primary takes a member out
        let group = b.group();
        assert!(!b.led().nodes()[&n(3)].up);
        assert_eq!((group.primary(), group.is_in_sync(n(3))), (Some(n(1)), true));
        assert!(b.a(1).leads(g(0), b.now));

        // With no other member in sync, the group has no primary until it is back
        let mut b = Bench::new(3);
        b.pool(&[3]);
        b.crash(3);
        b.run(7000);
        assert!(!b.led().nodes()[&n(3)].up);
        assert_eq!((b.group().primary(), b.group().is_in_sync(n(3))), (None, true));
        let down = Change::Down { node: n(3), primaries: BTreeMap::new() };
        let nobody = |e: &Event| matches!(e, Event::Applied { changes, .. } if changes.contains(&down));
        assert!(b.nodes[&n(1)].events.iter().any(nobody));
        b.start(3);
        b.run(1000);
        assert_eq!(b.group().named, crate::map::Named { node: n(3), incarnation: Incarnation(2) });
        assert!(b.a(3).leads(g(0), b.now));
    }

    #[test]
    fn a_group_is_led_under_a_lease_by_the_start_that_was_named() {
        let mut b = Bench::new(3);
        b.pool(&[2, 3]);
        assert!(b.a(2).leads(g(0), b.now) && !b.a(3).leads(g(0), b.now));

        // P1: without a lease, though the map still names the node
        b.park = Some(from(2));
        b.run(4500);
        assert_eq!(b.map(2).groups()[&g(0)].primary(), Some(n(2)));
        assert!(!b.a(2).leads(g(0), b.now));

        // P1: and not by a start that the map did not name, whatever lease it thinks it has
        let mut b = Bench::new(3);
        b.pool(&[2, 3]);
        b.crash(2);
        b.cut.insert(n(2));
        b.start(2);
        b.pump();
        let lease = b.now + ms(1000);
        b.nodes.get_mut(&n(2)).unwrap().a.as_mut().unwrap().lease = lease;
        assert_eq!(b.map(2).groups()[&g(0)].primary(), Some(n(2)));
        assert!(b.lease(2) && !b.a(2).leads(g(0), b.now));
    }

    #[test]
    fn an_acknowledgement_is_for_a_node_that_is_up_in_the_start_that_is_registered() {
        let mut b = Bench::new(3);
        b.park = Some(from(3));
        b.run(7000);
        assert!(!b.led().nodes()[&n(3)].up);

        // The leader holds one heartbeat of @node, and a round has been answered since
        let acks = |b: &mut Bench, node: u32, change: fn(&mut Beat, &mut Known, &mut Lead)| {
            let (confirmed, now) = (b.a(1).raft.rounds().unwrap().1, b.now);
            let registered = b.led().nodes()[&n(node)].clone();
            let m = b.nodes.get_mut(&n(1)).unwrap();
            let a = m.a.as_mut().unwrap();
            let lead = a.lead.as_mut().unwrap();
            let (incarnation, nonce) = (registered.incarnation, registered.nonce);
            let mut beat = Beat { incarnation, nonce, sent: now, round: confirmed };
            let mut known = Known::default();
            change(&mut beat, &mut known, lead);
            known.beats.push_back(beat);
            lead.nodes.insert(n(node), known);
            lead.acked = (0, Epoch(0));
            a.acks(now, &mut m.io);
            let acks = m.io.send.drain(..).filter(|(to, _)| *to == n(node)).count();
            a.lead.as_mut().unwrap().nodes.remove(&n(node));
            acks
        };
        assert_eq!(acks(&mut b, 2, |_, _, _| ()), 1);
        // L2: a round that began after the heartbeat came, a start that is registered, a node that is up
        assert_eq!(acks(&mut b, 2, |beat, _, _| beat.round += 1), 0);
        assert_eq!(acks(&mut b, 2, |beat, _, _| beat.nonce ^= 1), 0);
        assert_eq!(acks(&mut b, 2, |beat, _, _| beat.incarnation.0 += 1), 0);
        assert_eq!(acks(&mut b, 3, |_, _, _| ()), 0);
        // L4: not while the node is being marked down, nor before this leader has applied what it inherited
        assert_eq!(acks(&mut b, 2, |_, known, _| known.downing = true), 0);
        let from = b.lead().from;
        assert_eq!(acks(&mut b, 2, |_, _, lead| lead.from = Index(u64::MAX)), 0);

        // A node that is down comes up on a heartbeat, and not on one from as long ago as it takes to go down
        let rises = |b: &mut Bench, heard: Instant| {
            let (map, now) = (b.led().clone(), b.now);
            let (incarnation, nonce) = (map.nodes()[&n(3)].incarnation, map.nodes()[&n(3)].nonce);
            let a = b.nodes.get_mut(&n(1)).unwrap().a.as_mut().unwrap();
            let lead = a.lead.as_mut().unwrap();
            let known = lead.nodes.entry(n(3)).or_default();
            known.heard = Some(heard);
            known.beats.push_back(Beat { incarnation, nonce, sent: now, round: 0 });
            let changes = lead.duties(&map, now, &a.cfg);
            lead.nodes.remove(&n(3));
            changes.contains(&Change::Up { node: n(3) })
        };
        let wait = b.led().settings().wait();
        let ago = before(b.now, wait);
        assert!(rises(&mut b, ago + ms(1)));
        assert!(!rises(&mut b, ago));

        // ... before which it proposes nothing either
        b.inject(2, 1, Message::Propose { id: 7, changes: vec![Change::Remove { node: n(9) }] });
        assert_eq!((b.lead().flight.is_some(), b.lead().queue.len()), (false, 1));
        let m = b.nodes.get_mut(&n(1)).unwrap();
        m.a.as_mut().unwrap().lead.as_mut().unwrap().from = from;
        b.run(100);
        assert!(b.lead().queue.is_empty());
    }

    #[test]
    fn a_node_is_alive_by_the_word_of_the_start_that_is_registered() {
        let mut b = Bench::new(3);
        let (incarnation, nonce, epoch) = (b.a(3).own.incarnation, b.a(3).nonce, b.map(3).epoch());
        b.crash(3);
        let heard = b.lead().nodes[&n(3)].heard.unwrap();
        // A copy of its store goes on, and a start from before is heard late
        while b.now < heard + b.led().settings().wait() {
            b.run(400);
            b.inject(3, 1, Message::Heartbeat { incarnation, nonce: nonce ^ 1, epoch, sent: b.now });
            let earlier = Incarnation(incarnation.0 - 1);
            b.inject(3, 1, Message::Heartbeat { incarnation: earlier, nonce, epoch, sent: b.now });
        }
        b.run(200);
        assert!(!b.led().nodes()[&n(3)].up);
    }

    #[test]
    fn a_node_that_is_down_gets_no_vote() {
        let mut b = Bench::new(4);
        assert_eq!(b.voters(), [1, 2, 3]);
        // Node 4 holds the log and is down; node 3 gives up its vote, and the
        // stores that are left to vote are two
        b.park = Some(|from, _, m| from == n(4) && matches!(m, msg::Message::Authority(_)));
        b.run(7000);
        assert!(!b.led().nodes()[&n(4)].up && b.map(4) == b.led());
        assert_eq!(b.ask(1, vec![Change::State { node: n(3), state: StoreState::Draining }]), [Ok(())]);
        b.run(2000);
        assert_eq!(b.voters(), [1]);

        b.release();
        b.run(2000);
        assert_eq!(b.voters(), [1, 2, 4]);
    }

    #[test]
    fn a_released_group_is_named_once_its_primary_was_seen_without_it() {
        let mut b = Bench::new(3);
        b.pool(&[2, 3]);
        b.park = Some(from(2));
        b.run(300);
        assert!(b.a(2).beat_at > b.now);
        b.request(1, vec![Change::Release { group: g(0), epoch: b.group().epoch }]);
        let (released, now) = (b.group().released.expect("released"), b.now);

        // Node 2 is up and has its lease: only its word shows that it has let go
        assert_eq!(b.group().primary(), None);
        assert!(b.lease(2) && !b.a(2).leads(g(0), b.now));
        // ... which it gives at once, not when the next heartbeat is due
        let word = |(from, _, m): &(NodeId, NodeId, Message)| match m {
            Message::Heartbeat { epoch, sent, .. } => *from == n(2) && *epoch >= released && *sent == now,
            _ => false,
        };
        assert!(b.sent.iter().any(word));
        b.run(1000);
        assert_eq!(b.group().primary(), None);

        b.release();
        b.run(200);
        assert_eq!(b.group().primary(), Some(n(2)));
        assert!(b.group().epoch > released);
    }

    #[test]
    fn a_released_group_is_named_when_its_primary_is_down_or_has_started_again() {
        let mut b = Bench::new(3);
        b.pool(&[2, 3]);
        b.park = Some(from(2));
        assert_eq!(b.ask(1, vec![Change::Release { group: g(0), epoch: b.group().epoch }]), [Ok(())]);
        assert_eq!(b.group().primary(), None);
        // Down: the group goes to the member that is left
        b.run(7000);
        assert!(!b.led().nodes()[&n(2)].up);
        assert_eq!(b.group().primary(), Some(n(3)));

        let mut b = Bench::new(3);
        b.pool(&[2, 3]);
        b.park = Some(from(2));
        assert_eq!(b.ask(1, vec![Change::Release { group: g(0), epoch: b.group().epoch }]), [Ok(())]);
        b.crash(2);
        b.release();
        b.start(2);
        b.run(500);
        assert_eq!(b.led().nodes()[&n(2)].incarnation, Incarnation(2));
        assert!(b.group().primary().is_some());

        // A member that is down is no primary: the group goes to the first that comes up
        let mut b = Bench::new(3);
        b.pool(&[2, 3]);
        b.park = Some(from(2));
        assert_eq!(b.ask(1, vec![Change::Release { group: g(0), epoch: b.group().epoch }]), [Ok(())]);
        b.crash(3);
        b.run(13000);
        let down = |id: u32| !b.led().nodes()[&n(id)].up;
        assert!(down(2) && down(3));
        assert_eq!((b.group().primary(), b.group().in_sync().collect::<Vec<_>>()), (None, vec![n(2), n(3)]));
        b.start(3);
        b.run(1500);
        assert_eq!(b.group().primary(), Some(n(3)));
    }

    /// A pool that keeps hosts apart, of two copies: each group has both
    /// on the store named for it, which leads it.
    fn stacked(b: &mut Bench, on: &[u32]) {
        let policy = Policy { copies: 2, min: 1, apart: Apart::Host };
        let groups = on.iter().map(|store| (BTreeMap::from([(n(*store), 2)]), n(*store))).collect();
        let pool = Change::CreatePool { name: "stacked".into(), key: HashKey([0; 16]), policy, groups };
        assert_eq!(b.ask(1, vec![pool]), [Ok(())]);
    }

    fn stores(of: &[(u32, u8)]) -> placement::Target {
        of.iter().map(|(id, copies)| (n(*id), *copies)).collect()
    }

    fn learners(g: &Group) -> Vec<u32> {
        g.replicas.iter().filter(|(_, r)| r.role == Role::Learner).map(|(id, _)| id.0).collect()
    }

    fn promote(b: &Bench, index: u32, node: u32) -> Change {
        Change::Promote { group: g(index), epoch: b.led().groups()[&g(index)].epoch, node: n(node) }
    }

    #[test]
    fn the_leader_takes_the_groups_where_placement_has_them() {
        let mut b = Bench::new(3);
        stacked(&mut b, &[1, 1]);
        let group = |b: &Bench, index: u32| b.led().groups()[&g(index)].clone();

        // A copy of each is to go to a store of its own, and has a learner
        // there
        assert_eq!(group(&b, 0).target, stores(&[(1, 1), (2, 1)]));
        assert_eq!(group(&b, 1).target, stores(&[(1, 1), (3, 1)]));
        assert_eq!((learners(&group(&b, 0)), learners(&group(&b, 1))), (vec![2], vec![3]));
        assert_eq!(b.lead().moving.len(), 2);

        // What the primary asks is answered, in a command that placement
        // has a part of; and once a learner is in sync, the store that had
        // its copy gives it
        assert_eq!(b.ask(1, vec![promote(&b, 0, 2)]), [Ok(())]);
        assert!(group(&b, 0).placed() && !group(&b, 1).placed());
        assert_eq!(b.ask(1, vec![promote(&b, 1, 3)]), [Ok(())]);
        assert!(group(&b, 1).placed());
        assert!(b.lead().moving.is_empty() && !b.lead().stale);

        // A store that drains has its copies made elsewhere
        assert_eq!(b.ask(1, vec![Change::State { node: n(3), state: StoreState::Draining }]), [Ok(())]);
        assert_eq!(group(&b, 1).target, stores(&[(1, 1), (2, 1)]));
        assert_eq!(learners(&group(&b, 1)), [2]);
        assert_eq!(b.ask(1, vec![promote(&b, 1, 2)]), [Ok(())]);
        assert!(group(&b, 1).placed() && !b.led().serves(n(3)));
    }

    #[test]
    fn the_leader_names_the_store_that_placement_has_lead_a_group() {
        let mut b = Bench::new(2);
        let policy = Policy { copies: 2, min: 1, apart: Apart::Host };
        let groups = vec![(stores(&[(1, 1), (2, 1)]), n(1)); 2];
        let pool = Change::CreatePool { name: "pool".into(), key: HashKey([0; 16]), policy, groups };
        assert_eq!(b.ask(1, vec![pool]), [Ok(())]);

        // The copies are where they are to be, and the second store is to
        // lead as many groups as the first. The primary has to let go
        let homes: Vec<NodeId> = b.led().groups().values().map(|g| g.home).collect();
        assert_eq!(homes, [n(2), n(1)]);
        assert!(b.led().groups().values().all(|g| g.placed() && g.primary() == Some(n(1))));
        assert!(b.lead().moving.is_empty() && !b.lead().stale);
    }

    #[test]
    fn a_pool_that_keeps_another_policy_is_placed_again() {
        let mut b = Bench::new(3);
        stacked(&mut b, &[1]);
        let group = |b: &Bench| b.led().groups()[&g(0)].clone();
        assert_eq!(b.ask(1, vec![promote(&b, 0, 2)]), [Ok(())]);
        assert!(group(&b).placed());

        let policy = Policy { copies: 3, min: 1, apart: Apart::Host };
        assert_eq!(b.ask(2, vec![Change::SetPolicy { pool: g(0).pool, policy }]), [Ok(())]);
        assert_eq!(group(&b).target, stores(&[(1, 1), (2, 1), (3, 1)]));
        assert_eq!(learners(&group(&b)), [3]);
    }

    #[test]
    fn a_store_fills_a_few_groups_at_a_time() {
        let mut b = Bench::new(2);
        stacked(&mut b, &[1, 1, 1, 1]);
        let filling = |b: &Bench| -> Vec<u32> {
            let groups = b.led().groups().iter().filter(|(_, g)| !learners(g).is_empty());
            groups.map(|(id, _)| id.index).collect()
        };
        assert!(b.led().groups().values().all(|g| g.target == stores(&[(1, 1), (2, 1)])));
        assert_eq!(filling(&b), [0, 1]);

        assert_eq!(b.ask(1, vec![promote(&b, 0, 2)]), [Ok(())]);
        assert_eq!(filling(&b), [1, 2]);
        assert_eq!(b.ask(1, vec![promote(&b, 1, 2), promote(&b, 2, 2)]), [Ok(()), Ok(())]);
        assert_eq!(filling(&b), [3]);
        assert_eq!(b.ask(1, vec![promote(&b, 3, 2)]), [Ok(())]);
        assert!(b.led().groups().values().all(Group::placed));

        // A learner of a group that nobody leads is not being filled
        let mut b = Bench::new(3);
        stacked(&mut b, &[3, 3, 1, 1]);
        assert_eq!(filling(&b), [0, 1, 3]);
        assert_eq!(learners(&b.led().groups()[&g(3)]), [3]);
        b.crash(3);
        b.run(7000);
        assert_eq!(filling(&b), [0, 1, 2, 3]);

        // ... and a command has so many changes
        let mut b = Bench::new(2);
        stacked(&mut b, &[1; 512]);
        let changes = |e: &Event| match e {
            Event::Applied { changes, .. } => changes.len(),
            _ => 0,
        };
        assert_eq!(b.nodes[&n(1)].events.iter().map(changes).max(), Some(COMMAND));
        assert!(b.led().groups().values().all(|g| g.target == stores(&[(1, 1), (2, 1)])));
    }

    /// A pool that keeps hosts apart, of three copies on five stores: each
    /// group on three that come one after the other, and led by the first.
    fn rowed(b: &mut Bench, groups: u32) {
        let policy = Policy { copies: 3, min: 2, apart: Apart::Host };
        let on = |group: u32| (group..group + 3).map(|store| (n(store % 5 + 1), 1)).collect();
        let groups = (0..groups).map(|group| (on(group), n(group % 5 + 1))).collect();
        let pool = Change::CreatePool { name: "rowed".into(), key: HashKey([0; 16]), policy, groups };
        assert_eq!(b.ask(1, vec![pool]), [Ok(())]);
    }

    fn drain(store: u32) -> Change {
        Change::State { node: n(store), state: StoreState::Draining }
    }

    /// What placement names for the leader's map once @change is in it.
    fn named(b: &Bench, change: Change) -> BTreeMap<GroupId, (placement::Target, NodeId)> {
        let mut map = b.led().clone();
        assert_eq!(map.apply(Epoch(map.epoch().0 + 1), &[change]).results, [Ok(())]);
        placement::targets(&map)
    }

    /// Of each command with targets that node 1 has applied since its event
    /// @from: whether one of them names @store.
    fn written(b: &Bench, from: usize, store: u32) -> Vec<bool> {
        let names = |c: &Change| match c {
            Change::Target { target, .. } => Some(target.contains_key(&n(store))),
            _ => None,
        };
        let targets = |e: &Event| match e {
            Event::Applied { changes, .. } => changes.iter().filter_map(names).reduce(|any, one| any || one),
            _ => None,
        };
        b.nodes[&n(1)].events[from..].iter().filter_map(targets).collect()
    }

    #[test]
    fn the_leader_writes_the_targets_as_it_read_them() {
        let mut b = Bench::new(5);
        rowed(&mut b, 512);

        // What placement names when a store drains takes two commands. With
        // the first goes what others ask for meanwhile: something that is
        // refused, and something that placement does not go by
        b.park = Some(|from, _, m| from == n(1) && matches!(m, msg::Message::Raft(raft::Message::Append { .. })));
        let from = b.nodes[&n(1)].events.len();
        b.request(1, vec![drain(1)]);
        let read = named(&b, drain(1));
        let witness = Change::Join { uuid: Uuid([77; 16]), kind: Kind::Witness, about: about("witness") };
        b.inject(2, 1, Message::Propose { id: 7, changes: vec![Change::Remove { node: n(9) }, witness] });
        b.release();
        b.run(1000);
        assert_eq!(written(&b, from, 1), [false, false]);
        assert!(b.led().groups().iter().all(|(id, g)| (&g.target, g.home) == (&read[id].0, read[id].1)));
    }

    #[test]
    fn the_leader_reads_the_targets_again_when_what_they_go_by_changes_meanwhile() {
        let held: Park = |from, _, m| from == n(1) && matches!(m, msg::Message::Raft(raft::Message::Append { .. }));

        // Another store drains: after that no target names it
        let mut b = Bench::new(5);
        rowed(&mut b, 512);
        b.park = Some(held);
        let from = b.nodes[&n(1)].events.len();
        b.request(1, vec![drain(1)]);
        b.inject(2, 1, Message::Propose { id: 7, changes: vec![drain(2)] });
        b.release();
        b.run(1000);
        assert_eq!(written(&b, from, 2), [true, false, false]);

        // Somebody names a target, the one that the leader was to write
        // last: the leader's own would be refused
        let mut b = Bench::new(5);
        rowed(&mut b, 512);
        b.park = Some(held);
        let from = b.nodes[&n(1)].events.len();
        b.request(1, vec![drain(1)]);
        let other = |(id, placed): &(GroupId, (placement::Target, NodeId))| {
            let g = &b.led().groups()[id];
            (g.target.clone(), g.home) != *placed
        };
        let (group, (target, home)) = named(&b, drain(1)).into_iter().rfind(other).expect("a target to write");
        b.inject(2, 1, Message::Propose { id: 7, changes: vec![Change::Target { group, target, home }] });
        b.release();
        b.run(1000);
        let refused = |e: &Event| matches!(e, Event::Applied { results, .. } if results.iter().any(Result::is_err));
        assert!(!b.nodes[&n(1)].events[from..].iter().any(refused));

        // The leader itself takes a store out that has been down for long
        let mut b = Bench::with(Settings { down_out: Duration::from_secs(20), ..Settings::default() }, 16);
        b.run(4000);
        for _ in 0..4 {
            b.join(1, Kind::Store);
        }
        b.run(5000);
        rowed(&mut b, 512);
        b.crash(5);
        b.run(7000);
        let out = b.lead().nodes[&n(5)].down.expect("the leader knows it down") + b.led().settings().down_out;
        b.run_to(before(out, ms(50)));
        b.park = Some(held);
        let from = b.nodes[&n(1)].events.len();
        b.request(1, vec![drain(1)]);
        b.pass();
        b.run_to(out);
        b.release();
        b.run(1000);
        assert_eq!(written(&b, from, 5), [true, false, false]);
    }

    #[test]
    fn a_group_goes_to_a_member_that_placement_keeps() {
        let mut b = Bench::new(3);
        b.pool(&[1, 2]);
        assert_eq!(b.ask(1, vec![Change::State { node: n(1), state: StoreState::Draining }]), [Ok(())]);
        assert_eq!((b.group().target.clone(), learners(b.group())), (stores(&[(2, 1), (3, 1)]), vec![3]));
        assert_eq!(b.ask(1, vec![promote(&b, 0, 3)]), [Ok(())]);

        // The primary is not taken from the group: it lets go, and the
        // group then goes to a member that is to keep it
        b.run(1000);
        assert_eq!((b.group().primary(), b.group().in_sync().count()), (Some(n(1)), 3));
        assert_eq!(b.ask(1, vec![Change::Release { group: g(0), epoch: b.group().epoch }]), [Ok(())]);
        b.run(1000);
        assert_eq!(b.group().primary(), Some(n(2)));
        assert!(b.group().placed());

        // So it does when its primary goes down. Here store 3 cannot go
        // yet: the store that is to keep its copy has not made it
        let mut b = Bench::new(4);
        b.pool_named("three", &[4, 3, 2]);
        assert_eq!(b.ask(1, vec![Change::State { node: n(2), state: StoreState::Draining }]), [Ok(())]);
        assert_eq!(b.group().target, stores(&[(1, 1), (3, 1), (4, 1)]));
        assert_eq!(b.ask(4, vec![promote(&b, 0, 1)]), [Ok(())]);
        assert_eq!(b.ask(1, vec![Change::State { node: n(1), state: StoreState::Draining }]), [Ok(())]);
        assert_eq!(b.group().target, stores(&[(3, 2), (4, 1)]));
        assert_eq!(b.group().in_sync().count(), 3);
        b.crash(4);
        b.run(7000);
        assert_eq!(b.group().primary(), Some(n(3)));
    }

    #[test]
    fn a_group_goes_to_the_store_that_is_to_lead_it_before_another_that_keeps_it() {
        let led_from = |b: &mut Bench, home: u32| {
            let target = Change::Target { group: g(0), target: stores(&[(1, 1), (2, 1), (3, 1)]), home: n(home) };
            assert_eq!(b.ask(1, vec![target]), [Ok(())]);
        };

        // P2: when its primary has let it go,
        let mut b = Bench::new(3);
        b.pool(&[1, 2, 3]);
        led_from(&mut b, 3);
        assert_eq!(b.ask(1, vec![Change::Release { group: g(0), epoch: b.group().epoch }]), [Ok(())]);
        b.run(1000);
        assert_eq!(b.group().primary(), Some(n(3)));

        // and when its primary is down, or has started again
        for starts in [false, true] {
            let mut b = Bench::new(3);
            b.pool(&[2, 1, 3]);
            led_from(&mut b, 3);
            b.crash(2);
            if starts {
                b.start(2);
            }
            b.run(7000);
            assert_eq!((b.group().primary(), b.led().nodes()[&n(2)].up), (Some(n(3)), starts));
        }
    }

    #[test]
    fn a_new_leader_places_the_groups_as_it_finds_them() {
        let mut b = Bench::new(3);
        stacked(&mut b, &[2, 2]);
        let group = |b: &Bench, index: u32| b.led().groups()[&g(index)].clone();
        assert_eq!((learners(&group(&b, 0)), learners(&group(&b, 1))), (vec![1], vec![3]));

        b.crash(1);
        b.park = Some(|_, _, m| matches!(m, msg::Message::Raft(raft::Message::AppendReply { .. })));
        let leads = |b: &Bench| [2, 3].iter().any(|id| b.a(*id).raft.is_leader());
        for _ in 0..100 {
            if !leads(&b) {
                b.run(100);
            }
        }
        // The leader before may have been of a release that places
        // otherwise, or may not have come to it
        assert!(leads(&b) && b.lead().stale && b.lead().moving.len() == 2);
        b.release();
        b.run(1000);
        assert_eq!(b.ask(2, vec![promote(&b, 1, 3)]), [Ok(())]);
        assert!(group(&b, 1).placed());
        assert_eq!(b.lead().moving.iter().collect::<Vec<_>>(), [&g(0)]);
    }

    #[test]
    fn a_leader_that_was_deposed_answers_nothing() {
        let mut b = Bench::new(3);
        // Node 1 has an entry on its way that nobody gets
        b.cut.insert(n(1));
        let asked = b.request(1, vec![Change::Describe { node: n(1), about: about("renamed") }]);
        let at = b.lead().flight.as_ref().expect("on its way").index;

        // The leader of the next term has another there, and node 1 hears of it when that has committed
        let raft = &b.a(1).raft;
        let (term, prev) = (Term(raft.term().0 + 1), Index(at.0 - 1));
        let prev_term = raft.entry(prev).expect("held").term;
        let entries = vec![raft::Entry { term, body: Body::Noop }];
        let append = raft::Message::Append { term, prev, prev_term, entries, commit: at, round: 1 };
        b.deliver(n(2), n(1), msg::Message::Raft(append));
        b.pump();

        assert_eq!(b.map(1).epoch(), Epoch(at.0));
        assert!(b.a(1).lead.is_none());
        assert_eq!(b.answer(1, asked), None);
    }

    #[test]
    fn a_node_that_does_not_follow_gets_no_vote() {
        // One that has stopped answering, and that the map still has up
        let mut b = Bench::new(4);
        assert_eq!(b.voters(), [1, 2, 3]);
        b.crash(4);
        b.run(300);
        assert_eq!(b.ask(1, vec![Change::State { node: n(3), state: StoreState::Draining }]), [Ok(())]);
        b.run(1000);
        assert!(b.led().nodes()[&n(4)].up);
        assert_eq!(b.voters(), [1, 2, 3]);

        // ... also for a new leader, which has heard nobody yet: with the
        // vote of node 4, the two that are left would be no quorum
        b.crash(1);
        b.run(2500);
        let leader = b.leader();
        assert!(b.led().nodes()[&n(1)].up && b.led().nodes()[&n(4)].up);
        assert_eq!(b.voters(), [1, 2, 3]);
        assert_eq!(b.ask(leader, vec![Change::Describe { node: n(2), about: about("renamed") }]), [Ok(())]);
    }

    #[test]
    fn what_the_leader_has_to_change_goes_before_the_voters() {
        let mut b = Bench::new(4);
        b.park = Some(|from, _, m| from == n(1) && matches!(m, msg::Message::Raft(raft::Message::Append { .. })));
        b.request(1, vec![Change::State { node: n(3), state: StoreState::Draining }]);
        let later = Message::Heartbeat { incarnation: Incarnation(2), nonce: 5, epoch: Epoch(0), sent: b.now };
        b.inject(3, 1, later);
        b.run(150);
        let at = b.lead().flight.as_ref().expect("on its way").index;
        b.pass();

        // Both are due: a start to register, and a vote for node 4
        let next = b.lead().flight.as_ref().expect("on its way").index;
        assert_eq!(next, Index(at.0 + 1));
        assert!(matches!(b.a(1).raft.entry(next).unwrap().body, Body::Command(_)));
        b.release();
        b.run(500);
        assert_eq!((b.led().nodes()[&n(3)].nonce, b.voters()), (5, vec![1, 2, 4]));
    }

    #[test]
    fn what_others_ask_goes_between_the_steps_of_the_voters() {
        // Node 4 gets the vote of node 3, in two steps that each take
        // longer than a round
        let mut b = Bench::new(4);
        b.park = Some(|from, _, m| from == n(1) && matches!(m, msg::Message::Raft(raft::Message::Append { .. })));
        b.request(1, vec![Change::State { node: n(3), state: StoreState::Draining }]);
        b.run(150);
        b.pass();
        assert_eq!(b.voters(), [1, 2, 3, 4]);

        b.inject(2, 1, Message::Propose { id: 7, changes: vec![Change::Remove { node: n(9) }] });
        b.run(150);
        b.pass();
        let next = b.lead().flight.as_ref().expect("on its way").index;
        assert!(matches!(b.a(1).raft.entry(next).unwrap().body, Body::Command(_)));
        assert_eq!(b.voters(), [1, 2, 3, 4]);

        b.run(150);
        b.pass();
        assert_eq!(b.voters(), [1, 2, 4]);
        b.release();
        b.run(500);
        assert_eq!(b.voters(), [1, 2, 4]);
    }

    #[test]
    fn the_voters_follow_while_others_ask() {
        let mut b = Bench::new(4);
        assert_eq!((b.leader(), b.voters()), (1, vec![1, 2, 3]));

        // An entry is on its way at every moment, and more is asked than goes into one
        b.park = Some(|from, _, m| from == n(1) && matches!(m, msg::Message::Raft(raft::Message::Append { .. })));
        let drain = Change::State { node: n(3), state: StoreState::Draining };
        b.inject(2, 1, Message::Propose { id: 0, changes: vec![drain] });
        for round in 0..40 {
            for id in 0..300 {
                let changes = vec![Change::Remove { node: n(9) }];
                b.inject(2, 1, Message::Propose { id: 1 + round * 300 + id, changes });
            }
            b.pass();
            assert!(b.lead().flight.is_some() && !b.lead().queue.is_empty());
            b.run(50);
        }
        assert_eq!(b.voters(), [1, 2, 4]);
    }

    #[test]
    fn a_leader_that_is_to_give_up_its_vote_has_another_lead_first() {
        let mut b = Bench::new(4);
        assert_eq!((b.leader(), b.voters()), (1, vec![1, 2, 3]));
        let term = b.a(1).raft.term();
        b.request(1, vec![Change::State { node: n(1), state: StoreState::Draining }]);
        // Node 4 gets the vote of node 1, and at no moment does nobody lead
        for _ in 0..40 {
            b.run(50);
            b.leader();
        }
        let leader = b.leader();
        assert_ne!(leader, 1);
        assert_eq!((b.a(leader).raft.term(), b.voters()), (Term(term.0 + 1), vec![2, 3, 4]));
    }

    #[test]
    fn a_leader_gives_up_its_vote_when_the_voter_that_it_asked_does_not_lead() {
        let mut b = Bench::new(4);
        b.park = Some(|_, _, m| matches!(m, msg::Message::Raft(raft::Message::Stand { .. })));
        b.request(1, vec![Change::State { node: n(1), state: StoreState::Draining }]);
        b.run(900);
        assert_eq!((b.parked.len(), b.leader(), b.voters()), (1, 1, vec![1, 2, 3, 4]));

        // It asks once: an election timeout later it takes the step itself
        b.run(4000);
        assert_eq!((b.parked.len(), b.voters()), (1, vec![2, 3, 4]));
        assert_ne!(b.leader(), 1);
    }

    #[test]
    fn a_leader_that_is_about_to_stop_has_another_lead_in_its_place() {
        let mut b = Bench::new(3);
        let (now, term) = (b.now, b.a(1).raft.term());
        assert!(!b.resign(2), "node 2 does not lead");
        assert!(b.resign(1));
        // With no election to wait for
        let heir = b.leader();
        assert_ne!(heir, 1);
        assert_eq!((b.now, b.a(heir).raft.term()), (now, Term(term.0 + 1)));
        b.crash(1);
        assert_eq!(b.ask(heir, vec![Change::Describe { node: n(2), about: about("renamed") }]), [Ok(())]);
    }

    #[test]
    fn a_leader_proposes_nothing_while_it_hands_the_lead_over() {
        let mut b = Bench::new(3);
        b.park = Some(|_, _, m| matches!(m, msg::Message::Raft(raft::Message::Stand { .. })));
        assert!(b.resign(1));
        let id = b.request(1, vec![Change::Describe { node: n(2), about: about("renamed") }]);
        b.run(900);
        assert_eq!((b.answer(1, id), b.leader()), (None, 1));
        // The voter that it asked has not heard of it, and it leads on
        b.run(200);
        assert_eq!(b.answer(1, id), Some(vec![Ok(())]));
    }

    #[test]
    fn what_others_ask_waits_while_the_lead_is_handed_over() {
        let mut b = Bench::new(4);
        // An entry is on its way at every moment, and more is asked than goes into one
        b.park = Some(|from, _, m| from == n(1) && matches!(m, msg::Message::Raft(raft::Message::Append { .. })));
        let drain = Change::State { node: n(1), state: StoreState::Draining };
        b.inject(2, 1, Message::Propose { id: 0, changes: vec![drain] });
        for round in 0..40 {
            for id in 0..300 {
                let changes = vec![Change::Remove { node: n(9) }];
                b.inject(2, 1, Message::Propose { id: 1 + round * 300 + id, changes });
            }
            b.pass();
            b.run(50);
        }
        assert_ne!(b.leader(), 1);
        assert_eq!(b.voters(), [2, 3, 4]);
    }

    #[test]
    fn a_store_that_stays_down_is_out() {
        let settings = Settings { down_out: Duration::from_secs(20), ..Settings::default() };
        let mut b = Bench::with(settings, 16);
        b.run(4000);
        for _ in 0..4 {
            b.join(1, Kind::Store);
        }
        b.run(5000);
        assert_eq!(b.voters(), [1, 2, 3, 4, 5]);
        assert_eq!(b.ask(1, vec![Change::State { node: n(4), state: StoreState::Draining }]), [Ok(())]);

        b.crash(4);
        b.crash(5);
        b.run(7000);
        let state = |b: &Bench, id: u32| (b.led().nodes()[&n(id)].up, b.led().nodes()[&n(id)].state);
        assert_eq!((state(&b, 4), state(&b, 5)), ((false, StoreState::Draining), (false, StoreState::In)));
        b.run(19_000);
        // What the operator asked of node 4 stays; and neither counts where the voters are chosen
        assert_eq!((state(&b, 4), state(&b, 5)), ((false, StoreState::Draining), (false, StoreState::Out)));
        b.run(3000);
        assert_eq!(b.voters(), [1, 2, 3]);

        b.start(5);
        b.run(1000);
        assert_eq!(state(&b, 5), (true, StoreState::In));
    }

    #[test]
    fn a_request_is_answered_by_whoever_leads() {
        let mut b = Bench::new(3);
        let describe = |name: &str| vec![Change::Describe { node: n(2), about: about(name) }];

        // While an entry is on its way, what else is asked waits, and then goes in one entry
        b.park = Some(|_, _, m| matches!(m, msg::Message::Raft(raft::Message::Append { .. })));
        let (first, second) = (b.request(2, describe("a")), b.request(3, describe("a")));
        let same = Change::Describe { node: n(1), about: about("node1") };
        let third = b.request(1, vec![Change::Remove { node: n(9) }, same]);
        b.run(350);
        assert_eq!((b.answer(2, first), b.lead().queue.len()), (None, 2));
        b.release();
        b.run(100);
        assert_eq!(b.answer(2, first), Some(vec![Ok(())]));
        assert_eq!(b.answer(3, second), Some(vec![Err(Refused::Done)]));
        assert_eq!(b.answer(1, third), Some(vec![Err(Refused::NoNode), Err(Refused::Done)]));
        let together = |e: &Event| matches!(e, Event::Applied { changes, .. } if changes.len() == 3);
        assert!(b.nodes[&n(2)].events.iter().any(together));
        // The shell hears of the entry before it hears of the answers that are of it
        let events = &b.nodes[&n(1)].events;
        let answer = events.iter().position(|e| matches!(e, Event::Answer { id, .. } if *id == third));
        assert!(events.iter().position(together) < answer);

        // A request outlasts the leader it was first sent to
        b.crash(1);
        let id = b.request(2, describe("b"));
        b.run(4000);
        assert_ne!(b.leader(), 1);
        assert_eq!(b.answer(2, id), Some(vec![Ok(())]));
        assert_eq!(b.led().nodes()[&n(2)].about.name, "b");

        // Nothing to change is nothing to propose
        let id = b.request(2, Vec::new());
        assert_eq!(b.answer(2, id), Some(Vec::new()));
        // An answer to what was not asked, or was answered already, is nobody's
        b.inject(1, 2, Message::Answer { id: id.wrapping_add(9), epoch: Epoch(1), results: Vec::new() });
        assert_eq!(b.answer(2, id.wrapping_add(9)), None);
    }

    #[test]
    fn nobody_can_ask_for_what_only_the_leader_makes() {
        let mut b = Bench::new(3);
        let asked = vec![
            Change::Describe { node: n(2), about: about("renamed") },
            Change::Down { node: n(3), primaries: BTreeMap::new() },
        ];
        // The node says so itself,
        b.cut.insert(n(2));
        let id = b.request(2, asked.clone());
        assert_eq!(b.answer(2, id), Some(vec![Err(Refused::Leaders); 2]));
        b.cut.clear();

        // and the leader does to a node that asks all the same
        for (id, change) in [
            Change::Down { node: n(3), primaries: BTreeMap::new() },
            Change::Up { node: n(3) },
            Change::Register { node: n(3), incarnation: Incarnation(9), nonce: 9, primaries: BTreeMap::new() },
            Change::Name { group: g(0), epoch: Epoch(1), node: n(3) },
        ].into_iter().enumerate() {
            let changes = vec![asked[0].clone(), change];
            b.inject(2, 1, Message::Propose { id: id as u64, changes });
            let results = vec![Err(Refused::Leaders); 2];
            let answer = Message::Answer { id: id as u64, epoch: b.led().epoch(), results };
            assert_eq!(b.sent.last(), Some(&(n(1), n(2), answer)));
        }
        b.run(500);
        let node = |id: u32| &b.led().nodes()[&n(id)];
        assert!(node(3).up && node(3).incarnation == Incarnation(1) && node(2).about.name == "joined");
    }

    #[test]
    fn a_node_stops_when_the_map_has_another_start_of_it() {
        let mut b = Bench::new(3);
        // A later start is heard of: a copy of the store, or the store put back
        let (later, nonce) = (Incarnation(b.a(3).own.incarnation.0 + 1), b.a(3).nonce);
        b.inject(3, 1, Message::Heartbeat { incarnation: later, nonce, epoch: Epoch(0), sent: b.now });
        b.run(100);
        assert_eq!(b.a(3).fault(), Some(Fault::Fenced));
        assert!(!b.lease(3) && b.a(3).deadline().is_none());
        // It takes no part any more, in Raft either
        let (last, epoch) = (b.a(3).raft.last(), b.map(3).epoch());
        assert_eq!(b.ask(1, vec![Change::Describe { node: n(1), about: about("renamed") }]), [Ok(())]);
        assert_eq!((b.a(3).raft.last(), b.map(3).epoch()), (last, epoch));

        // A start of the same count by another daemon: the store was copied
        let mut b = Bench::new(3);
        b.crash(2);
        b.park = Some(from(2));
        b.start(2);
        b.run(100);
        let (incarnation, nonce) = (b.a(2).own.incarnation, b.a(2).nonce ^ 1);
        let copy = Message::Heartbeat { incarnation, nonce, epoch: Epoch(0), sent: b.now };
        b.deliver(n(2), n(1), msg::Message::Authority(copy));
        b.run(100);
        assert_eq!(b.led().nodes()[&n(2)].nonce, nonce);
        assert_eq!(b.a(2).fault(), Some(Fault::Fenced));

        // ... and when the map has no such node
        let mut b = Bench::new(4);
        b.park = Some(from(4));
        b.run(7000);
        assert_eq!(b.ask(1, vec![Change::Remove { node: n(4) }]), [Ok(())]);
        assert_eq!(b.a(4).fault(), Some(Fault::Removed));
    }

    #[test]
    fn a_node_is_removed_when_it_has_no_vote() {
        // The voters that are left would be too few, once it has stopped
        let mut b = Bench::new(3);
        assert!(b.led().voters().eq([n(1), n(2), n(3)]));
        b.crash(3);
        b.run(7000);
        assert!(!b.led().nodes()[&n(3)].up);
        assert_eq!(b.ask(1, vec![Change::Remove { node: n(3) }]), [Err(Refused::Votes)]);

        // A node that is out has no vote for long. Of the two stores that
        // are left, the leader is the voter
        assert_eq!(b.ask(1, vec![Change::State { node: n(3), state: StoreState::Out }]), [Ok(())]);
        b.run(1000);
        assert_eq!(b.voters(), [1]);
        assert!(b.led().voters().eq([n(1)]) && b.map(2).voters().eq([n(1)]));
        let voted = |e: &Event| matches!(e, Event::Voted { voters, .. } if voters.len() == 1);
        assert!(b.nodes[&n(2)].events.iter().any(voted));
        assert_eq!(b.ask(1, vec![Change::Remove { node: n(3) }]), [Ok(())]);
    }

    #[test]
    fn a_node_that_fell_behind_installs_the_map() {
        let mut b = Bench::new(3);
        b.pool(&[1, 2]);
        b.crash(3);
        for i in 0..80 {
            let name = if i % 2 == 0 { "even" } else { "odd" };
            assert_eq!(b.ask(1, vec![Change::Describe { node: n(1), about: about(name) }]), [Ok(())]);
        }
        b.start(3);
        b.run(2000);
        assert!(b.nodes[&n(3)].events.iter().any(|e| matches!(e, Event::Installed { .. })));
        assert_eq!(b.map(3), b.led());
        assert!(b.lease(3));
        // What the snapshot left on disk is the map
        let m = &b.nodes[&n(3)];
        assert_eq!(Map::load(&m.records, b.map(3).epoch()).unwrap().as_ref(), Some(b.map(3)));
    }

    #[test]
    fn a_node_tells_a_new_leader_at_once() {
        let mut b = Bench::new(3);
        b.crash(1);
        b.run(2500);
        let (leader, since) = (b.leader(), b.lead().since);
        let other = if leader == 2 { 3 } else { 2 };
        let told = |(from, _, m): &(NodeId, NodeId, Message)| match m {
            Message::Heartbeat { sent, .. } => *from == n(other) && *sent == since,
            _ => false,
        };
        assert!(b.sent.iter().any(told));
        assert!(b.lead().nodes[&n(leader)].heard.is_some());
        // ... and so keeps the lease that the leader before gave it
        assert!(b.lease(2) && b.lease(3));
    }

    #[test]
    fn a_group_goes_to_a_node_that_the_command_leaves_as_it_is() {
        let mut b = Bench::new(5);
        assert_eq!((b.leader(), b.voters()), (1, vec![1, 2, 3, 4, 5]));
        b.pool(&[5, 2, 3]);
        // Nodes 2 and 5 are last heard at one moment, and so go down in one command
        let (two, five) = (b.beat(2, b.now), b.beat(5, b.now));
        b.inject(2, 1, two);
        b.inject(5, 1, five);
        b.crash(2);
        b.crash(5);
        b.run(6000);

        let down = b.epoch_of(|c| matches!(c, Change::Down { node, .. } if *node == n(5)));
        assert_eq!(down, b.epoch_of(|c| matches!(c, Change::Down { node, .. } if *node == n(2))));
        assert_eq!((b.group().primary(), b.group().epoch), (Some(n(3)), down));
    }

    #[test]
    fn a_start_keeps_its_groups_when_the_other_members_start_too() {
        let mut b = Bench::new(3);
        b.pool(&[2, 3]);
        // An entry is on its way while nodes 2 and 3 start again
        b.park = Some(|from, _, m| from == n(1) && matches!(m, msg::Message::Raft(raft::Message::Append { .. })));
        b.request(1, vec![Change::Describe { node: n(1), about: about("renamed") }]);
        for id in [2, 3] {
            b.crash(id);
            b.start(id);
        }
        b.pump();
        // Node 2 is slow to answer the entry, not to say that it is there
        b.nodes.get_mut(&n(2)).unwrap().budget = Some(0);
        b.release();
        b.nodes.get_mut(&n(2)).unwrap().budget = None;
        b.run(500);

        let start = b.epoch_of(|c| matches!(c, Change::Register { node, .. } if *node == n(2)));
        assert_eq!(start, b.epoch_of(|c| matches!(c, Change::Register { node, .. } if *node == n(3))));
        let named = crate::map::Named { node: n(2), incarnation: Incarnation(2) };
        assert_eq!((b.group().named, b.group().released, b.group().epoch), (named, None, start));
    }

    #[test]
    fn a_new_leader_names_what_the_one_before_left() {
        let mut b = Bench::new(3);
        b.pool(&[2, 3]);
        // Node 2 is not heard, and it asks for no vote: node 3 leads next
        b.park = Some(|from, _, m| {
            let stands = matches!(m, msg::Message::Raft(raft::Message::PreVote { .. }));
            from == n(2) && (stands || matches!(m, msg::Message::Authority(_)))
        });
        assert_eq!(b.ask(1, vec![Change::Release { group: g(0), epoch: b.group().epoch }]), [Ok(())]);
        b.crash(1);
        b.run(2500);
        assert_eq!((b.leader(), b.group().primary()), (3, None));

        b.release();
        b.run(1500);
        assert!(b.group().primary().is_some());
    }

    #[test]
    fn an_answer_is_of_the_changes_that_were_asked() {
        let mut b = Bench::new(3);
        b.park = Some(|from, _, m| from == n(1) && matches!(m, msg::Message::Raft(raft::Message::Append { .. })));
        b.request(1, vec![Change::Describe { node: n(1), about: about("renamed") }]);
        // What the leader has to change itself comes first in its next entry
        let later = Message::Heartbeat { incarnation: Incarnation(2), nonce: 5, epoch: Epoch(0), sent: b.now };
        b.inject(3, 1, later);
        b.inject(2, 1, Message::Propose { id: 77, changes: vec![Change::Remove { node: n(9) }] });
        b.release();
        b.run(100);

        assert_eq!(b.led().nodes()[&n(3)].nonce, 5);
        let answer = |(_, to, m): &(NodeId, NodeId, Message)| match m {
            Message::Answer { id: 77, results, .. } if *to == n(2) => Some(results.clone()),
            _ => None,
        };
        assert_eq!(b.sent.iter().find_map(answer), Some(vec![Err(Refused::NoNode)]));
    }

    #[test]
    fn what_is_asked_waits_in_a_queue_that_has_an_end() {
        let mut b = Bench::new(3);
        b.park = Some(|from, _, m| from == n(1) && matches!(m, msg::Message::Raft(raft::Message::Append { .. })));
        b.request(1, vec![Change::Describe { node: n(1), about: about("renamed") }]);
        let up = |id: u64| Message::Propose { id, changes: vec![Change::Remove { node: n(9) }] };

        for id in 0..10 {
            b.inject(2, 1, up(id));
        }
        // What is asked twice waits once; nothing asked, and asked by nobody the map has, does not wait
        b.inject(2, 1, up(5));
        b.inject(2, 1, Message::Propose { id: 5000, changes: Vec::new() });
        b.inject(9, 1, up(1));
        assert_eq!((b.lead().queue.len(), b.lead().asked.len()), (10, 11));

        for id in 10..1100 {
            b.inject(2, 1, up(id));
        }
        assert_eq!(b.lead().queue.len(), QUEUE);
        let entries = b.nodes[&n(1)].events.len();
        b.release();
        b.run(1000);
        let sizes: Vec<usize> = b.nodes[&n(1)].events[entries..].iter().filter_map(|e| match e {
            Event::Applied { changes, .. } if !changes.is_empty() => Some(changes.len()),
            _ => None,
        }).collect();
        assert_eq!(sizes, [1, COMMAND, COMMAND, COMMAND, COMMAND]);
        assert!(b.lead().asked.is_empty());
    }

    #[test]
    fn a_node_votes_once_it_holds_the_log() {
        let mut b = Bench::new(2);
        // Node 3 hears who leads, and gets no entry
        b.park = Some(|_, to, m| {
            let entries = |m: &raft::Message| matches!(m, raft::Message::Append { entries, .. } if !entries.is_empty());
            to == n(3) && matches!(m, msg::Message::Raft(m) if entries(m))
        });
        assert_eq!(b.join(1, Kind::Store), 3);
        b.run(3000);
        assert!(b.led().nodes()[&n(3)].up && b.map(3).epoch() < b.led().epoch());
        assert_eq!(b.voters(), [1, 2]);
        // A lease is for a map that has the epoch of its acknowledgement
        assert!(!b.acks(3).is_empty() && !b.lease(3));

        b.release();
        b.run(1000);
        assert_eq!(b.voters(), [1, 2, 3]);
    }

    #[test]
    fn what_a_node_cannot_read_stops_it() {
        // An entry
        let mut b = Bench::new(3);
        let epoch = b.led().epoch();
        let m = b.nodes.get_mut(&n(1)).unwrap();
        let mut out = Out::default();
        m.a.as_mut().unwrap().raft.propose(b.now, Bytes(vec![1, 0, 200]), &mut m.io, &mut out).expect("node 1 leads");
        b.run(100);
        for id in 1..=3 {
            assert_eq!((b.a(id).fault(), b.map(id).epoch()), (Some(Fault::Unreadable), epoch));
            assert!(!b.lease(id));
        }

        // A snapshot that is not the map at its index
        let mut b = Bench::new(3);
        let (snap, map) = b.a(1).snapshot();
        let (term, round) = (b.a(1).raft.term(), b.a(1).raft.rounds().unwrap().0);
        let snapshot = raft::Message::Snapshot {
            term, index: Index(snap.index.0 + 5), snap_term: term, voters: snap.voters, data: map, round,
        };
        b.mail.push_back((n(1), n(3), msg::Message::Raft(snapshot)));
        b.pump();
        assert_eq!(b.a(3).fault(), Some(Fault::Unreadable));
        assert_eq!(b.a(2).fault(), None);

        // ... or that gives the votes to other nodes than Raft does
        for (voters, fault) in [(vec![1, 2, 3], None), (vec![1, 2], Some(Fault::Unreadable))] {
            let mut b = Bench::new(3);
            let (snap, map) = b.a(1).snapshot();
            let (term, round) = (b.a(1).raft.term(), b.a(1).raft.rounds().unwrap().0);
            let index = Index(snap.index.0 + 5);
            let mut later: Map = wire::unpack(&map.0).unwrap();
            later.apply(Epoch(index.0), &[]);
            let (voters, data) = (voters.into_iter().map(n).collect(), Bytes(wire::pack(&later)));
            let snapshot = raft::Message::Snapshot { term, index, snap_term: term, voters, data, round };
            b.mail.push_back((n(1), n(3), msg::Message::Raft(snapshot)));
            b.pump();
            assert_eq!(b.a(3).fault(), fault);
        }
    }

    #[test]
    fn what_a_node_joins_from() {
        let mut b = Bench::new(2);
        let (snap, map) = b.a(1).snapshot();
        let uuid = Uuid([2; 16]);
        assert!(Authority::joined(uuid, &snap, &map).is_ok());
        // The map at another index, or with other votes than Raft has; a
        // node the map does not have; one that votes
        let later = Snap { index: Index(snap.index.0 + 1), ..snap.clone() };
        assert_eq!(Authority::joined(uuid, &later, &map), Err(DecodeError::Invalid("a snapshot to join from")));
        let other = Snap { voters: [n(1), n(2)].into(), ..snap.clone() };
        assert_eq!(Authority::joined(uuid, &other, &map), Err(DecodeError::Invalid("a snapshot to join from")));
        let nobody = Authority::joined(Uuid([8; 16]), &snap, &map);
        assert_eq!(nobody, Err(DecodeError::Invalid("a map without the node that joins")));
        let (voting, votes) = Bench::new(3).a(1).snapshot();
        assert_eq!(Authority::joined(uuid, &voting, &votes), Err(DecodeError::Invalid("a voter that joins")));

        // A node that joins again counts its starts on from what the map has
        b.crash(2);
        let m = b.nodes.get_mut(&n(2)).unwrap();
        m.records.clear();
        record::apply(&mut m.records, &Authority::joined(uuid, &snap, &map).unwrap());
        b.start(2);
        b.run(1500);
        assert_eq!((b.a(2).fault(), b.led().nodes()[&n(2)].incarnation), (None, Incarnation(2)));
        assert!(b.lease(2));

        let settings = Settings { rho: 600_000, ..Settings::default() };
        assert!(Authority::bootstrap(Uuid([99; 16]), 7, settings, uuid, about("node")).is_err());
    }

    #[test]
    fn the_messages_have_one_encoding() {
        let m = [
            Message::Heartbeat { incarnation: Incarnation(3), nonce: 7, epoch: Epoch(9), sent: Instant::from_nanos(5) },
            Message::Ack { incarnation: Incarnation(3), nonce: 7, epoch: Epoch(9), sent: Instant::from_nanos(5) },
            Message::Propose { id: 4, changes: vec![Change::Up { node: n(2) }] },
            Message::Answer { id: 4, epoch: Epoch(9), results: vec![Ok(()), Err(Refused::Stale)] },
        ];
        for m in m {
            let m = msg::Message::Authority(m);
            let bytes = wire::encode(&m, wire::VERSION);
            assert_eq!(wire::decode::<msg::Message>(&bytes, wire::VERSION), Ok(m));
        }
    }
}
