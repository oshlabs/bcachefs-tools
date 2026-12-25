// SPDX-License-Identifier: GPL-2.0

//! The authority under the simulator. A cluster starts as one node, and a
//! driver plays the shells and whoever asks: a node that the map takes in is
//! started from a member's snapshot, and members ask for changes that are
//! made up from a seed, sensible or not. Meanwhile nodes crash, pause and
//! lose their links.
//!
//! After every event the checker holds each node against the map that the
//! log makes, and the nodes against each other: no node holds a lease that
//! the map does not know of (doc/cluster/protocol.md, Claim A), and no group
//! has two nodes that would act as its primary (P1).
//!
//! The groups have no cores here. The driver stands in for them as far as
//! the map shows what they do, and as if it took no time: a primary has a
//! member that is down taken out of the in-sync set, a learner that is up is
//! in sync as soon as its primary asks, and a store has the copies that it
//! is to keep as soon as it says so.
//!
//! Then the faults end and the cluster has to settle: one leader, every node
//! up, each group led and where placement has it, and whoever asks answered.
//! Fewer than half of the voters then go for good, and the nodes that are
//! left have to settle again, without them. So a run shows that the cluster
//! is safe throughout, and that it is live at its quiet ends: not what stops
//! while the faults last and goes on after them.

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hasher};

use bcachefs_cluster_core::authority::{Authority, Config, Event, Fault, Results};
use bcachefs_cluster_core::ids::{Epoch, GroupId, NodeId, Uuid};
use bcachefs_cluster_core::io::Io;
use bcachefs_cluster_core::map::{
    Apart, Change, Group, Kind, Map, Named, Policy, Refused, Role, Settings, StoreState,
};
use bcachefs_cluster_core::msg::Message;
use bcachefs_cluster_core::object::HashKey;
use bcachefs_cluster_core::raft::Term;
use bcachefs_cluster_core::rand::Rng;
use bcachefs_cluster_core::time::{Duration, Instant};
use bcachefs_cluster_core::{placement, record, voters, wire};

use crate::map::{uuid, Gen};
use crate::{map, Delay, Machine, Records, World, MS, SEC};

pub struct Node {
    pub a:      Authority,
    io:         Io,
    /// What the authority has told its shell since this start, and the
    /// seed that tells this start from another.
    pub events: Vec<Event>,
    pub born:   u64,
}

impl Node {
    fn told(&mut self) {
        self.events.append(&mut self.a.events);
    }

    fn request(&mut self, now: Instant, changes: Vec<Change>) -> u64 {
        let id = self.a.request(now, changes, &mut self.io);
        self.told();
        id
    }
}

const ELECTION: Duration = Duration::from_millis(400);

impl Machine for Node {
    type Disk = ();

    fn start(id: NodeId, seed: u64, now: Instant, records: &Records, _: ()) -> Self {
        let ms = Duration::from_millis;
        // What placement names for the groups of a run goes into one command
        // when one node leads, and into several when another does
        let command = 1 + (seed % 4) as usize;
        let cfg = Config { election: ELECTION, round: ms(50), retain: 8, batch: 4, retry: ms(250), fills: 2, command };
        let a = Authority::new(cfg, seed, now, records).expect("records that the authority wrote");
        assert_eq!(a.id(), id, "the records are another node's");
        Node { a, io: Io::default(), events: Vec::new(), born: seed }
    }

    fn crash(self, _: &mut Rng) {}

    fn message(&mut self, now: Instant, from: NodeId, m: Message) {
        self.a.step(now, from, m, &mut self.io);
        self.told();
    }

    fn persisted(&mut self, now: Instant, seq: u64) {
        self.io.persisted(seq);
        self.a.persisted(now, seq, &mut self.io);
        self.told();
    }

    fn tick(&mut self, now: Instant) {
        self.a.tick(now, &mut self.io);
        self.told();
    }

    fn deadline(&self) -> Option<Instant> {
        self.a.deadline()
    }

    fn io(&mut self) -> &mut Io {
        &mut self.io
    }

    fn resign(&mut self, now: Instant) {
        self.a.resign(now, &mut self.io);
    }
}

/// Leases short enough that many run out in a run. Two elections fit
/// between a heartbeat and the wait of L4, as the authority's Config asks.
pub(crate) fn settings() -> Settings {
    let ms = Duration::from_millis;
    Settings { heartbeat: ms(400), lease: ms(1600), rho: 50_000, down_out: ms(6000) }
}

/// A change that only the leader makes: a request with one is refused.
fn leaders(change: &Change) -> bool {
    matches!(change, Change::Register { .. } | Change::Down { .. } | Change::Up { .. } | Change::Name { .. })
}

fn hash(map: &Map) -> u64 {
    let mut h = DefaultHasher::new();
    h.write(&wire::pack(map));
    h.finish()
}

#[derive(Default, Debug, PartialEq, Eq)]
pub struct Outcome {
    pub events:   u64,
    pub nodes:    usize,
    pub epochs:   u64,
    pub terms:    usize,
    pub voters:   usize,
    pub installs: usize,
    /// Nodes that went for good at the end.
    pub lost:     usize,
    pub answers:  usize,
    /// Requests that were refused for a change that only the leader makes.
    pub refused:  usize,
    /// At how many events a node held a lease, and a group had a node that
    /// led it.
    pub leased:   u64,
    pub led:      u64,
    /// Of each kind of change, how many were applied and how many refused.
    pub changes:  BTreeMap<String, (u64, u64)>,
}

impl std::ops::AddAssign for Outcome {
    fn add_assign(&mut self, o: Outcome) {
        self.events += o.events;
        self.nodes += o.nodes;
        self.epochs += o.epochs;
        self.terms += o.terms;
        self.voters += o.voters;
        self.installs += o.installs;
        self.lost += o.lost;
        self.answers += o.answers;
        self.refused += o.refused;
        self.leased += o.leased;
        self.led += o.led;
        for (kind, (applied, refused)) in o.changes {
            let sum = self.changes.entry(kind).or_default();
            sum.0 += applied;
            sum.1 += refused;
        }
    }
}

/// An entry as a node tells of it: a command's changes and what became of
/// them, or the voters.
#[derive(PartialEq, Eq, Debug)]
enum Entry {
    Changes(Vec<Change>, Results),
    Voters(BTreeSet<NodeId>),
}

/// What must hold at every moment.
pub struct Checker {
    /// The map as the log makes it. From the epoch it began at: the entry
    /// of each epoch after it, and a hash of the map at each.
    pub(crate) model: Map,
    base:      u64,
    entries:   Vec<Entry>,
    hashes:    Vec<u64>,
    rules:     map::Checker,
    leaders:   BTreeMap<Term, NodeId>,
    voters:    BTreeSet<BTreeSet<NodeId>>,
    /// Of each node that led, the term and the voters it was last seen with.
    votes:     BTreeMap<NodeId, (Term, BTreeSet<NodeId>)>,
    /// Of each node, the start whose events are read and how far, and the
    /// epoch its map was last seen at.
    read:      BTreeMap<NodeId, (u64, usize)>,
    seen:      BTreeMap<NodeId, Epoch>,
    /// What was asked through a node and is not answered, by the request,
    /// and which of that a store asked for its groups.
    pub asked: BTreeMap<(NodeId, u64), Vec<Change>>,
    wished:    BTreeSet<(NodeId, u64)>,
    out:       Outcome,
    trace:     bool,
}

impl Checker {
    pub(crate) fn new(map: &Map) -> Checker {
        Checker {
            model:   map.clone(),
            base:    map.epoch().0,
            entries: Vec::new(),
            hashes:  vec![hash(map)],
            rules:   map::Checker::default(),
            leaders: BTreeMap::new(),
            voters:  BTreeSet::new(),
            votes:   BTreeMap::new(),
            read:    BTreeMap::new(),
            seen:    BTreeMap::new(),
            asked:   BTreeMap::new(),
            wished:  BTreeSet::new(),
            out:     Outcome::default(),
            trace:   std::env::var_os("SIM_TRACE").is_some(),
        }
    }

    pub fn check(&mut self, w: &World<Node>) {
        self.out.events += 1;
        let mut led: BTreeMap<GroupId, NodeId> = BTreeMap::new();
        for (id, n) in w.machines() {
            let (born, at) = self.read.get(&id).copied().unwrap_or_default();
            let at = if born == n.born { at } else { 0 };
            for e in &n.events[at..] {
                self.event(id, e);
            }
            self.read.insert(id, (n.born, n.events.len()));

            let epoch = n.a.map().epoch();
            if self.seen.insert(id, epoch) != Some(epoch) {
                let known = epoch.0.checked_sub(self.base).and_then(|at| self.hashes.get(at as usize));
                assert_eq!(Some(&hash(n.a.map())), known, "{id:?} has another map at {epoch:?} than the log makes");
            }
            match n.a.fault() {
                None => assert!(n.a.map().nodes().contains_key(&id), "{id:?} goes on, and its map has it no more"),
                Some(Fault::Removed) => assert!(!self.model.nodes().contains_key(&id), "{id:?} stopped for nothing"),
                Some(fault) => panic!("{id:?} stopped: {fault:?}"),
            }

            let (raft, now) = (n.a.raft(), w.local(id));
            if raft.is_leader() {
                let leader = *self.leaders.entry(raft.term()).or_insert(id);
                assert_eq!(leader, id, "two leaders in {:?}", raft.term());
                self.votes(id, n);
            }
            if n.a.holds_lease(now) {
                let known = self.model.nodes().get(&id).is_some_and(|m| m.up && m.incarnation == n.a.incarnation());
                assert!(known, "Claim A: {id:?} holds a lease, and the map has it down or in another start");
                self.out.leased += 1;
            }
            let named = Named { node: id, incarnation: n.a.incarnation() };
            for (group, g) in n.a.map().groups() {
                if !n.a.leads(*group, now) {
                    continue;
                }
                assert!(
                    n.a.holds_lease(now) && g.primary() == Some(id) && g.named == named,
                    "P1: {id:?} leads {group:?} with no lease, or without that its map names this start: {g:?}"
                );
                // The log may be ahead of the node. It has then taken the
                // group from it at the most, and has given it to nobody.
                let latest = &self.model.groups()[group];
                assert!(
                    latest.primary().is_none() || latest.named == named,
                    "P2: {id:?} leads {group:?}, which the map has named to {:?}",
                    latest.named
                );
                if let Some(other) = led.insert(*group, id) {
                    panic!("P1: {other:?} and {id:?} both lead {group:?}");
                }
                self.out.led += 1;
            }
        }
    }

    /// 2.4: a leader gives a vote to a node that its map has up.
    fn votes(&mut self, id: NodeId, n: &Node) {
        let (term, voters) = (n.a.raft().term(), n.a.raft().voters());
        if self.votes.get(&id).is_some_and(|(t, v)| *t == term && v == voters) {
            return;
        }
        if let Some((_, before)) = self.votes.insert(id, (term, voters.clone())).filter(|(t, _)| *t == term) {
            for new in voters.difference(&before) {
                let up = n.a.map().nodes().get(new).is_some_and(|m| m.up);
                assert!(up, "{id:?} gave {new:?} a vote, and its map has that node down");
            }
        }
        self.voters.insert(voters.clone());
    }

    /// Whether the entry that @id applied at @epoch is one that another
    /// node has applied: then it is this one.
    fn known(&self, id: NodeId, epoch: Epoch, is: impl Fn(&Entry) -> bool) -> bool {
        let next = self.model.epoch().0 + 1;
        assert!(epoch.0 <= next, "{id:?} applied {epoch:?}, and nobody the one before");
        let known = (epoch.0 < next).then(|| &self.entries[(epoch.0 - self.base - 1) as usize]);
        assert!(known.is_none_or(is), "{id:?} applied another entry at {epoch:?} than {known:?}");
        known.is_some()
    }

    fn event(&mut self, id: NodeId, e: &Event) {
        match e {
            Event::Applied { epoch, changes, results } => {
                if self.known(id, *epoch, |e| matches!(e, Entry::Changes(c, r) if (c, r) == (changes, results))) {
                    return;
                }
                let Checker { model, rules, out, trace, .. } = self;
                let mut before = model.clone();
                let applied = model.apply_seen(*epoch, changes, |after, change, result| {
                    if *trace {
                        eprintln!("{epoch:?} {change:?}: {result:?}");
                    }
                    if let Err(broken) = rules.change(&before, change, result, after) {
                        panic!("{broken}\n  by {change:?}\n  from {before:#?}\n  to {after:#?}");
                    }
                    let kind = format!("{change:?}");
                    let kind = kind.split([' ', '{']).next().unwrap_or_default();
                    let (applied, refused) = out.changes.entry(kind.into()).or_default();
                    *(if result.is_ok() { applied } else { refused }) += 1;
                    before = after.clone();
                });
                assert_eq!(&applied.results, results, "{id:?} made something else of {epoch:?}");
                self.entries.push(Entry::Changes(changes.clone(), results.clone()));
                self.hashes.push(hash(&self.model));
            }
            Event::Voted { epoch, voters } => {
                if self.known(id, *epoch, |e| matches!(e, Entry::Voters(v) if v == voters)) {
                    return;
                }
                let nodes = voters.iter().all(|v| self.model.nodes().contains_key(v));
                assert!(nodes, "2.4: {id:?} tells of a vote for a node that the map has not: {voters:?}");
                self.model.voted(*epoch, voters);
                assert!(self.model.voters().eq(voters.iter().copied()));
                self.entries.push(Entry::Voters(voters.clone()));
                self.hashes.push(hash(&self.model));
            }
            Event::Installed { epoch } => {
                assert!(epoch.0 <= self.model.epoch().0, "{id:?} installed {epoch:?}, which nobody has applied");
                self.out.installs += 1;
            }
            Event::Answer { id: request, epoch, results } => {
                let Some(asked) = self.asked.remove(&(id, *request)) else {
                    panic!("{id:?} has an answer to {request}, which it did not ask or has the answer to");
                };
                // I17: what a store asks for its groups stands on what
                // gives a group a new epoch when it is no more
                let made = |result: &Result<(), Refused>| matches!(result, Ok(()) | Err(Refused::Stale));
                assert!(
                    !self.wished.remove(&(id, *request)) || results.iter().all(made),
                    "I17: {id:?} asked for {asked:?} and was told {results:?}"
                );
                self.answer(id, &asked, *epoch, results);
            }
        }
    }

    /// An answer says what the log made of the request, and where.
    fn answer(&mut self, id: NodeId, asked: &[Change], epoch: Epoch, results: &Results) {
        self.out.answers += 1;
        if asked.is_empty() || asked.iter().any(leaders) {
            let whole = vec![Err(Refused::Leaders); asked.len()];
            assert_eq!(results, &whole, "{id:?} asked for {asked:?}, which only the leader makes");
            self.out.refused += !asked.is_empty() as usize;
            return;
        }
        let entry = epoch.0.checked_sub(self.base + 1).and_then(|at| self.entries.get(at as usize));
        let Some(Entry::Changes(changes, made)) = entry else {
            panic!("{id:?} has an answer at {epoch:?}, which nobody has applied, or which is no command");
        };
        let there = (0..changes.len()).any(|at| changes[at..].starts_with(asked) && made[at..].starts_with(results));
        assert!(
            there && results.len() == asked.len(),
            "{id:?} asked for {asked:?} and was told {results:?} at {epoch:?}, where the log has {changes:?}: {made:?}"
        );
    }

    /// The run as numbers; @lost nodes went for good.
    pub(crate) fn outcome(self, w: &World<Node>, lost: usize) -> Outcome {
        Outcome {
            lost,
            nodes: w.ids().count(),
            epochs: self.model.epoch().0 - self.base,
            terms: self.leaders.len(),
            voters: self.voters.len(),
            ..self.out
        }
    }

    /// What holds once the faults are over: every node of the map but the
    /// @dead is up and holds its lease, under one leader and the voters that
    /// the map asks for, and every group that has a node in sync which is
    /// not dead is led, and is as near to its target as the map lets it be.
    pub(crate) fn settled(&self, w: &World<Node>, gone: &BTreeSet<NodeId>, dead: &BTreeSet<NodeId>) {
        let nodes: Vec<(NodeId, &Node)> = w.machines().filter(|(id, _)| !gone.contains(id)).collect();
        let leaders: Vec<NodeId> = nodes.iter().filter(|(_, n)| n.a.raft().is_leader()).map(|(id, _)| *id).collect();
        let [leader] = leaders[..] else { panic!("not one leader, once it is quiet: {leaders:?}") };
        let ids: BTreeSet<NodeId> = nodes.iter().map(|(id, _)| *id).chain(dead.iter().copied()).collect();
        assert!(self.model.nodes().keys().eq(ids.iter()), "the nodes that run are {ids:?}, and not the map's");

        for (id, n) in &nodes {
            assert_eq!(n.a.fault(), None, "{id:?} has stopped");
            assert_eq!(n.a.map().epoch(), self.model.epoch(), "{id:?} has not caught up, once it is quiet");
            assert!(self.model.nodes()[id].up, "{id:?} is down in the map, once it is quiet");
            assert!(n.a.holds_lease(w.local(*id)), "{id:?} holds no lease, once it is quiet");
        }
        for id in dead {
            let n = &self.model.nodes()[id];
            assert!(!n.up && n.state != StoreState::In, "{id:?} is gone, and the map has it as {n:?}");
        }
        let voters = w.machine(leader).expect("the leader").a.raft().voters();
        assert!(self.model.voters().eq(voters.iter().copied()), "the map's votes are not the voters, once it is quiet");
        let wanted = voters::wanted(&self.model, voters, leader);
        assert_eq!(voters, &wanted, "the voters are not those that the map asks for, once it is quiet");
        for (id, g) in self.model.groups() {
            let led = match g.primary().filter(|p| !dead.contains(p)) {
                Some(p) => w.machine(p).is_some_and(|n| n.a.leads(*id, w.local(p))),
                None => g.in_sync().all(|n| dead.contains(&n)),
            };
            assert!(led, "{id:?} is not led, once it is quiet: {g:?}");
        }

        let targets = placement::targets(&self.model);
        for (id, g) in self.model.groups() {
            let placed = targets.get(id).is_some_and(|(target, home)| (target, *home) == (&g.target, g.home));
            let to = (&g.target, g.home);
            assert!(placed, "{id:?} is to be at {to:?}, where placement has it elsewhere, once it is quiet");
            if g.primary().is_some_and(|p| !dead.contains(&p))
                && let Some(step) = undone(&self.model, *id, dead)
            {
                panic!("{id:?} is left where {step:?} would take it on, once it is quiet: {g:?}");
            }
        }
    }
}

/// A change that takes @id nearer to its target, and that the map would
/// make: so one that the leader, the group's primary or a store has not
/// asked for.
pub(crate) fn undone(model: &Map, id: GroupId, dead: &BTreeSet<NodeId>) -> Option<Change> {
    let g = &model.groups()[&id];
    let (group, epoch) = (id, g.epoch);
    let kept = |n: &NodeId| g.target.contains_key(n) && !dead.contains(n);

    let mut steps = Vec::new();
    for (node, copies) in g.target.iter().filter(|(n, _)| kept(n)) {
        let (node, copies) = (*node, *copies);
        match g.replicas.get(&node) {
            None => steps.push(Change::AddLearner { group, epoch, node, copies }),
            Some(r) => {
                if r.role == Role::Learner {
                    steps.push(Change::Promote { group, epoch, node });
                }
                if r.copies != copies {
                    steps.push(Change::SetCopies { group, epoch, node, copies });
                }
            }
        }
    }
    let strays = g.replicas.keys().filter(|n| !g.target.contains_key(n));
    steps.extend(strays.map(|node| Change::RemoveReplica { group, epoch, node: *node }));
    let down = g.in_sync().filter(|n| !model.nodes()[n].up);
    steps.extend(down.map(|node| Change::Shrink { group, epoch, node }));
    let sooner = |p: NodeId| g.in_sync().any(|n| model.nodes()[&n].up && g.rank(n) < g.rank(p));
    if g.primary().is_some_and(sooner) {
        steps.push(Change::Release { group, epoch });
    }

    let mut map = model.clone();
    steps.into_iter().find(|step| {
        let next = Epoch(map.epoch().0 + 1);
        map.apply(next, std::slice::from_ref(step)).results[0].is_ok()
    })
}

/// The driver as the shells of the nodes, and as their stores.
pub(crate) struct Shells {
    /// Clocks within five percent of true, as rho allows, or all at the ends
    /// of that.
    clocks: Rng,
    ends:   bool,
    /// The nodes that the map has no more.
    pub(crate) gone: BTreeSet<NodeId>,
    /// What a store has asked for its groups and has no answer to yet: the
    /// start that asked, and the request.
    busy:   BTreeMap<NodeId, (u64, u64)>,
}

impl Shells {
    pub(crate) fn new(rng: &mut Rng) -> Shells {
        Shells { clocks: Rng::new(rng.u64()), ends: rng.chance(1, 2), gone: BTreeSet::new(), busy: BTreeMap::new() }
    }

    pub(crate) fn drift(&mut self) -> i64 {
        match self.ends {
            true => [-50_000, 50_000][self.clocks.below(2) as usize],
            false => self.clocks.range(0, 100_000) as i64 - 50_000,
        }
    }

    pub(crate) fn alive(&self, w: &World<Node>) -> Vec<NodeId> {
        w.ids().filter(|id| !self.gone.contains(id)).collect()
    }

    /// A node that the map has and the world does not is started, from the
    /// snapshot of a member that has applied its Join. One that the map has
    /// no more is left as it is, running or not: nobody tells it, and
    /// nothing more is asked of it.
    pub(crate) fn grow(&mut self, w: &mut World<Node>, model: &Map) {
        self.gone.extend(w.ids().filter(|id| !model.nodes().contains_key(id)));
        for (id, n) in model.nodes() {
            if w.ids().any(|have| have == *id) {
                continue;
            }
            let knows = |(_, m): &(NodeId, &Node)| m.a.fault().is_none() && m.a.map().nodes().contains_key(id);
            let Some((_, member)) = w.machines().find(knows) else { continue };
            let (snap, map) = member.a.snapshot();
            let ops = Authority::joined(n.uuid, &snap, &map).expect("a member's snapshot, with the node that joins");
            let mut records = Records::new();
            record::apply(&mut records, &ops);
            w.add(*id, records, self.drift());
            w.start(*id);
        }
    }

    /// What the stores do for their groups, one change for a group at a
    /// time: a node that leads a group has a member that is down taken out
    /// of the in-sync set where that leaves the group its minimum, asks for
    /// a learner to be in sync that is up and that the group is to keep,
    /// and lets go of a group that another member is to lead; and a store
    /// says that it keeps the copies that it is to.
    pub(crate) fn serve(&mut self, w: &mut World<Node>, check: &mut Checker) {
        for id in self.alive(w) {
            let Some(n) = w.machine(id).filter(|n| n.a.fault().is_none()) else { continue };
            let asked = |(born, request): &(u64, u64)| *born == n.born && check.asked.contains_key(&(id, *request));
            let (map, now) = (n.a.map(), w.local(id));
            if self.busy.get(&id).is_some_and(asked) || !n.a.holds_lease(now) {
                continue;
            }
            let up = |n: &NodeId| map.nodes().get(n).is_some_and(|n| n.up);
            let wish = |(group, g): (&GroupId, &Group)| {
                let (group, epoch, leads) = (*group, g.epoch, n.a.leads(*group, now));
                let spare = g.in_sync().filter(up).count() >= map.pools()[&group.pool].policy.min as usize;
                if leads && spare && let Some(node) = g.in_sync().find(|m| !up(m)) {
                    return Some(Change::Shrink { group, epoch, node });
                }
                let kept = |m: &NodeId| g.target.contains_key(m) && up(m);
                let learner = g.replicas.iter().find(|(m, r)| r.role == Role::Learner && kept(m));
                let more = g.target.get(&id).filter(|to| g.replicas.get(&id).is_some_and(|r| r.copies < **to));
                match (learner, more) {
                    (Some((node, _)), _) if leads => Some(Change::Promote { group, epoch, node: *node }),
                    (_, Some(copies)) => Some(Change::SetCopies { group, epoch, node: id, copies: *copies }),
                    _ if leads && g.in_sync().any(|m| up(&m) && g.rank(m) < g.rank(id)) => {
                        Some(Change::Release { group, epoch })
                    }
                    _ => None,
                }
            };
            let (born, changes) = (n.born, map.groups().iter().filter_map(wish).collect::<Vec<Change>>());
            if !changes.is_empty() {
                let request = ask_for(w, check, id, changes);
                check.wished.insert((id, request));
                self.busy.insert(id, (born, request));
            }
        }
    }

    /// The cluster is left to itself for @nanos: every node runs but the
    /// @dead.
    pub(crate) fn rest(&mut self, w: &mut World<Node>, check: &mut Checker, dead: &BTreeSet<NodeId>, nanos: u64) {
        let end = w.now() + nanos;
        while w.now() < end {
            self.grow(w, &check.model);
            self.alive(w).into_iter().filter(|id| !dead.contains(id)).for_each(|id| w.start(id));
            self.serve(w, check);
            w.run_until(w.now() + 100 * MS, |w| check.check(w));
        }
    }
}

/// What a fault that lasts a while ends with.
enum End {
    Mend(NodeId, NodeId),
    Crash(NodeId),
    Pause(NodeId, u64),
}

/// What goes wrong: links that lose what they carry or are cut, and nodes
/// that crash, pause and stall.
pub(crate) struct Faults {
    loss:   u64,
    bounce: u64,
    /// The times that the leases and the elections turn on.
    turns:  Vec<Duration>,
    ends:   BTreeMap<u64, Vec<End>>,
}

impl Faults {
    /// For a world that loses and crashes what it does now.
    pub(crate) fn new<M: Machine>(w: &World<M>, turns: Vec<Duration>) -> Faults {
        Faults { loss: w.net.loss, bounce: w.bounce, turns, ends: BTreeMap::new() }
    }

    /// A world with the network and the disks that a seed gives it.
    pub(crate) fn world(rng: &mut Rng) -> (World<Node>, Faults) {
        let mut w = World::<Node>::new(rng.u64());
        w.net.delay = Delay { from: MS / 5, to: [2, 10, 40][rng.below(3) as usize] * MS, slow: 40 };
        w.net.loss = [0, 50, 10][rng.below(3) as usize];
        w.net.twice = [0, 30][rng.below(2) as usize];
        w.disk = Delay { from: MS / 10, to: [1, 5, 30][rng.below(3) as usize] * MS, slow: 30 };
        w.bounce = [0, 0, 4000, 800][rng.below(4) as usize];
        let s = settings();
        let faults = Faults::new(&w, vec![s.heartbeat, s.lease, s.wait(), ELECTION, ELECTION * 2]);
        (w, faults)
    }

    /// The world runs until @until, through the faults that end on the way.
    pub(crate) fn run_until<M: Machine>(&mut self, w: &mut World<M>, mut check: impl FnMut(&World<M>), until: u64) {
        while let Some(due) = self.ends.first_entry().filter(|due| *due.key() <= until) {
            let (at, due) = due.remove_entry();
            w.run_until(at, &mut check);
            for end in due {
                match end {
                    End::Mend(a, b) => w.net.cut.retain(|link| *link != (a, b) && *link != (b, a)),
                    End::Crash(id) => w.crash(id),
                    End::Pause(id, nanos) => w.pause(id, nanos),
                }
            }
        }
        w.run_until(until, check);
    }

    /// Something goes wrong for one of @ids, or for all of them; or
    /// something that went wrong is mended. @leader is the one of them
    /// that leads the authority.
    pub(crate) fn strike<M: Machine>(
        &mut self,
        w: &mut World<M>,
        rng: &mut Rng,
        ids: &[NodeId],
        leader: Option<NodeId>,
    ) {
        let any = |rng: &mut Rng| ids[rng.below(ids.len() as u64) as usize];
        match rng.below(47) {
            0..6 => w.crash(any(rng)),
            6..18 => w.start(any(rng)),
            18..22 => {
                let (a, b) = (any(rng), any(rng));
                w.cut(a, b, rng.chance(2, 3));
            }
            22..27 => w.heal(),
            27..31 => w.pause(any(rng), self.span(rng)),
            31..34 => w.stall(any(rng), self.span(rng)),
            // A node hears nothing of the leader for a while, or of anyone,
            // and when that while is over the leader may be gone
            34..40 => {
                let node = any(rng);
                let at = w.now() + self.span(rng);
                let of: Vec<NodeId> = match leader.filter(|l| *l != node && rng.chance(1, 2)) {
                    Some(leader) => vec![leader],
                    None => ids.iter().copied().filter(|other| *other != node).collect(),
                };
                for other in of {
                    w.cut(node, other, true);
                    self.ends.entry(at).or_default().push(End::Mend(node, other));
                }
                if let Some(leader) = leader.filter(|_| rng.chance(1, 3)) {
                    let end = if rng.chance(1, 2) { End::Crash(leader) } else { End::Pause(leader, self.span(rng)) };
                    self.ends.entry(at.saturating_sub(rng.range(0, 300 * MS))).or_default().push(end);
                }
            }
            // The nodes are in two parts for a while
            40..43 => {
                let at = w.now() + self.span(rng);
                let (one, other): (Vec<NodeId>, Vec<NodeId>) = ids.iter().partition(|_| rng.chance(1, 2));
                for (a, b) in one.iter().flat_map(|a| other.iter().map(move |b| (*a, *b))) {
                    w.cut(a, b, true);
                    self.ends.entry(at).or_default().push(End::Mend(a, b));
                }
            }
            // A node is stopped on purpose, the one that leads more often
            // than another: it is told so, and is down a little later
            43..46 => {
                let node = leader.filter(|_| rng.chance(2, 3)).unwrap_or_else(|| any(rng));
                w.with(node, |machine, now| machine.resign(now));
                let at = w.now() + rng.range(0, 200 * MS);
                self.ends.entry(at).or_default().push(End::Crash(node));
            }
            // The power goes
            _ => ids.iter().for_each(|id| w.crash(*id)),
        }
    }

    /// The faults are over: every node can be reached, and nothing is lost
    /// on the way. A node that is down stays so until somebody starts it.
    pub(crate) fn end<M: Machine>(&mut self, w: &mut World<M>) {
        w.heal();
        w.net.loss = 0;
        w.bounce = 0;
        self.ends.clear();
    }

    pub(crate) fn resume<M: Machine>(&self, w: &mut World<M>) {
        w.net.loss = self.loss;
        w.bounce = self.bounce;
    }

    /// How long a fault lasts: any time, or about one of the times that the
    /// leases and the elections turn on, which is where a rule matters.
    pub(crate) fn span(&self, rng: &mut Rng) -> u64 {
        if rng.chance(1, 3) {
            return rng.range(50 * MS, 3 * SEC);
        }
        self.turns[rng.below(self.turns.len() as u64) as usize].nanos() * rng.range(80, 120) / 100
    }
}

/// The one of @ids that leads the authority.
pub(crate) fn leader(w: &World<Node>, ids: &[NodeId]) -> Option<NodeId> {
    w.machines().find(|(id, n)| ids.contains(id) && n.a.raft().is_leader()).map(|(id, _)| id)
}

/// A pool as an operator would ask for it: on stores that are up.
fn pool(rng: &mut Rng, map: &Map) -> Option<Change> {
    let up = |n: &&bcachefs_cluster_core::map::Node| n.kind == Kind::Store && n.up;
    let stores: Vec<NodeId> = map.nodes().iter().filter(|(_, n)| up(n)).map(|(id, _)| *id).collect();
    if stores.is_empty() || map.pools().len() >= 2 {
        return None;
    }
    let copies = rng.range(1, stores.len().min(3) as u64) as usize;
    let first = rng.below(stores.len() as u64) as usize;
    let groups = (0..[1, 2, 4][rng.below(3) as usize])
        .map(|group| {
            let member = |k: usize| stores[(first + group + k) % stores.len()];
            ((0..copies).map(|k| (member(k), 1)).collect(), member(0))
        })
        .collect();
    let policy = Policy { copies: copies as u8, min: 1, apart: Apart::Host };
    Some(Change::CreatePool { name: format!("pool{}", map.pools().len()), key: HashKey([0; 16]), policy, groups })
}

/// What a group's primary would ask for, or whoever moves the group: a
/// learner that is up into sync, a replica where one is wanting, the group
/// to another primary.
fn tend(rng: &mut Rng, map: &Map) -> Option<Change> {
    let groups: Vec<_> = map.groups().iter().collect();
    let (group, g) = *groups.get(rng.below(groups.len().max(1) as u64) as usize)?;
    let (group, epoch) = (*group, g.epoch);
    let up = |n: &NodeId| map.nodes().get(n).is_some_and(|n| n.up && n.kind == Kind::Store);
    let learner = g.replicas.iter().find(|(n, r)| r.role == Role::Learner && up(n)).map(|(n, _)| *n);
    let spare = map.nodes().keys().find(|n| up(n) && !g.replicas.contains_key(n)).copied();
    let wanted = map.pools()[&group.pool].policy.copies as usize;
    match (learner, spare) {
        (Some(node), _) if rng.chance(2, 3) => Some(Change::Promote { group, epoch, node }),
        (_, Some(node)) if g.replicas.len() < wanted => Some(Change::AddLearner { group, epoch, node, copies: 1 }),
        _ if rng.chance(1, 3) => Some(Change::Release { group, epoch }),
        _ => None,
    }
}

/// A member asks for changes: what an operator or a primary would ask for,
/// from the map as that member has it, or what the generator makes up.
fn ask(w: &mut World<Node>, check: &mut Checker, generator: &mut Gen, via: NodeId) {
    let Some(n) = w.machine(via).filter(|n| n.a.fault().is_none()) else { return };
    let (map, rng) = (n.a.map(), &mut generator.rng);
    let sensible = match rng.below(10) {
        0..2 => pool(rng, map),
        2..6 => tend(rng, map),
        _ => None,
    };
    let changes: Vec<Change> = match sensible {
        Some(change) => vec![change],
        None => (0..generator.rng.below(4))
            .map(|_| loop {
                let change = generator.change(map);
                // Mostly what a member may ask for
                if !leaders(&change) || generator.rng.chance(1, 12) {
                    break change;
                }
            })
            .collect(),
    };
    ask_for(w, check, via, changes);
}

/// One run: a cluster that starts as node 1 and grows to between one and
/// six nodes, forty-five seconds of requests and of faults, then quiet
/// until it settles, and quiet once more after nodes have gone for good.
pub fn run(seed: u64) -> Outcome {
    let mut rng = Rng::new(seed);
    let (mut w, mut faults) = Faults::world(&mut rng);
    let mut shells = Shells::new(&mut rng);
    let mut generator = Gen { rng: Rng::new(rng.u64()), joined: 1, room: rng.range(1, 6) as usize };
    let about = generator.about(1);
    let ops = Authority::bootstrap(Uuid([0xc1; 16]), seed, settings(), uuid(1), about).expect("settings for leases");
    let mut records = Records::new();
    record::apply(&mut records, &ops);
    w.add(NodeId(1), records, shells.drift());
    w.start(NodeId(1));

    let mut check = Checker::new(w.machine(NodeId(1)).expect("it has started").a.map());

    while w.now() < 45 * SEC {
        let until = w.now() + rng.range(10 * MS, 250 * MS);
        faults.run_until(&mut w, |w| check.check(w), until);
        shells.grow(&mut w, &check.model);
        shells.serve(&mut w, &mut check);

        let ids = shells.alive(&w);
        match rng.below(100) {
            0..56 => ask(&mut w, &mut check, &mut generator, ids[rng.below(ids.len() as u64) as usize]),
            _ => {
                let leader = leader(&w, &ids);
                faults.strike(&mut w, &mut rng, &ids, leader);
            }
        }
    }

    // The quiet end: every node of the map is up and reachable, and nothing
    // is lost. What was asked and not answered is still asked.
    faults.end(&mut w);
    let mut dead = BTreeSet::new();
    loop {
        shells.rest(&mut w, &mut check, &dead, 25 * SEC);
        check.settled(&w, &shells.gone, &dead);

        // ... and whoever asks is answered. What is asked here moves nodes to
        // other racks and the votes with them, and gives the stores other
        // sizes and the groups other targets; and a leader that gives its
        // vote away leaves the answers to the next
        let mut last = Vec::new();
        for id in shells.alive(&w).into_iter().filter(|id| !dead.contains(id)) {
            let about = generator.about(id.0 + 100);
            last.push((id, ask_for(&mut w, &mut check, id, vec![Change::Describe { node: id, about }])));
        }
        let waits = |check: &Checker| last.iter().any(|request| check.asked.contains_key(request));
        for _ in 0..15 {
            if waits(&check) {
                shells.rest(&mut w, &mut check, &dead, SEC);
            }
        }
        assert!(!waits(&check), "a request is not answered, once it is quiet");
        shells.rest(&mut w, &mut check, &dead, 8 * SEC);
        check.settled(&w, &shells.gone, &dead);

        // Then nodes go for good, and it is quiet once more: the nodes that
        // are left go on as the cluster
        if !dead.is_empty() {
            break;
        }
        dead = lose(&mut w, &check.model, &mut rng);
        if dead.is_empty() {
            break;
        }
    }

    check.outcome(&w, dead.len())
}

/// Fewer than half of the voters crash, and of the other nodes whoever, and
/// none of them starts again.
fn lose(w: &mut World<Node>, model: &Map, rng: &mut Rng) -> BTreeSet<NodeId> {
    let mut voters: Vec<NodeId> = model.voters().collect();
    let others = model.nodes().keys().filter(|n| !voters.contains(n));
    let mut dead: BTreeSet<NodeId> = others.filter(|_| rng.chance(1, 3)).copied().collect();
    for _ in 0..rng.range(0, (voters.len() as u64 - 1) / 2) {
        dead.insert(voters.swap_remove(rng.below(voters.len() as u64) as usize));
    }
    dead.iter().for_each(|id| w.crash(*id));
    dead
}

pub(crate) fn ask_for(w: &mut World<Node>, check: &mut Checker, via: NodeId, changes: Vec<Change>) -> u64 {
    let id = w.with(via, |n, now| n.request(now, changes.clone())).expect("the node is up");
    check.asked.insert((via, id), changes);
    id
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
