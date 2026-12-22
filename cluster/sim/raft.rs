// SPDX-License-Identifier: GPL-2.0

//! Raft by itself under the simulator, with a list of commands for a state
//! machine and a driver that plays the authority: it proposes commands, names
//! learners and changes the voters, while nodes crash, pause and lose their
//! links. After every event the checker holds the nodes against each other.

use std::collections::{BTreeMap, BTreeSet};

use bcachefs_cluster_core::ids::NodeId;
use bcachefs_cluster_core::io::Io;
use bcachefs_cluster_core::msg::Message;
use bcachefs_cluster_core::raft::{self, Body, Config, Entry, Index, Out, Raft, Term};
use bcachefs_cluster_core::rand::Rng;
use bcachefs_cluster_core::record::{self, RecordKey};
use bcachefs_cluster_core::time::{Duration, Instant};
use bcachefs_cluster_core::wire::{self, Bytes};

use crate::{Delay, Machine, Records, World, MS, SEC};

const SM: RecordKey = RecordKey::new(200, 0, 0);

thread_local! {
    /// Snapshots installed in this thread's run, for its outcome.
    static INSTALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub struct Node {
    pub raft:    Raft,
    io:          Io,
    pub applied: Vec<Bytes>,
    /// For the checker: the last round of each leader's term that reached
    /// this node while it was in that term.
    pub rounds:  BTreeMap<(NodeId, Term), u64>,
}

impl Node {
    fn after(&mut self, now: Instant, out: Out) {
        for (i, e) in out.committed {
            if let Body::Command(c) = e.body {
                self.applied.push(c);
            }
            self.raft.applied(i, vec![record::put(SM, &self.applied)], &mut self.io);
        }
        if let Some(install) = out.install {
            INSTALLS.set(INSTALLS.get() + 1);
            self.applied = wire::decode(&install.data.0, wire::VERSION).expect("a snapshot decodes");
            self.raft.installed(install, vec![record::put(SM, &self.applied)], &mut self.io);
        }
        for to in out.want_snapshot {
            self.raft.send_snapshot(now, to, Bytes(wire::encode(&self.applied, wire::VERSION)), &mut self.io);
        }
    }

    fn call<R>(&mut self, now: Instant, f: impl FnOnce(&mut Raft, &mut Io, &mut Out) -> R) -> R {
        let mut out = Out::default();
        let r = f(&mut self.raft, &mut self.io, &mut out);
        self.after(now, out);
        r
    }
}

impl Machine for Node {
    fn start(id: NodeId, seed: u64, now: Instant, records: &Records) -> Self {
        let (election, heartbeat) = (Duration::from_millis(1000), Duration::from_millis(100));
        let cfg = Config { id, election, heartbeat, retain: 8, batch: 4 };
        Node {
            raft:    Raft::new(cfg, seed, now, records).expect("records that Raft wrote"),
            io:      Io::default(),
            applied: records.get(&SM).map_or(Vec::new(), |v| record::get(v).expect("the list as it was written")),
            rounds:  BTreeMap::new(),
        }
    }

    fn message(&mut self, now: Instant, from: NodeId, m: Message) {
        let Message::Raft(m) = m;
        let round = match &m {
            raft::Message::Append { term, round, .. } | raft::Message::Snapshot { term, round, .. } => {
                Some((*term, *round))
            }
            _ => None,
        };
        self.call(now, |raft, io, out| raft.step(now, from, m, io, out));
        if let Some((term, round)) = round && self.raft.term() == term {
            let seen = self.rounds.entry((from, term)).or_default();
            *seen = (*seen).max(round);
        }
    }

    fn persisted(&mut self, now: Instant, seq: u64) {
        self.io.persisted(seq);
        self.call(now, |raft, io, out| raft.persisted(now, seq, io, out));
    }

    fn tick(&mut self, now: Instant) {
        self.call(now, |raft, io, out| raft.tick(now, io, out));
    }

    fn deadline(&self) -> Option<Instant> {
        self.raft.deadline()
    }

    fn io(&mut self) -> &mut Io {
        &mut self.io
    }
}

/// What must hold between the nodes at every moment.
#[derive(Default)]
pub struct Checker {
    leaders:   BTreeMap<Term, NodeId>,
    /// Each committed entry, with the term of the node it was first seen
    /// committed on: the leader that committed it.
    committed: BTreeMap<Index, (Entry, Term)>,
    applied:   Vec<Bytes>,
    lengths:   BTreeMap<NodeId, usize>,
    /// Of each leader, the last round it began and the last it confirmed,
    /// and for each round begun the highest term that had a leader by then.
    rounds:    BTreeMap<(NodeId, Term), (u64, u64)>,
    began:     BTreeMap<(NodeId, Term, u64), Term>,
    /// The last round of leader and term that reached each node. A node that
    /// crashes forgets; this does not.
    reached:   BTreeMap<(NodeId, Term, NodeId), u64>,
    events:    u64,
}

impl Checker {
    pub fn check(&mut self, w: &World<Node>) {
        self.events += 1;
        let all = self.events.is_multiple_of(64);
        for (id, n) in w.machines() {
            for ((leader, term), round) in &n.rounds {
                let reached = self.reached.entry((*leader, *term, id)).or_default();
                *reached = (*reached).max(*round);
            }
        }
        for (id, n) in w.machines() {
            let (r, term) = (&n.raft, n.raft.term());
            if r.is_leader() {
                match self.leaders.insert(term, id) {
                    Some(other) => assert_eq!(other, id, "two leaders in {term:?}"),
                    // A leader holds every entry that was committed in a term
                    // before its own. One of an old term may come to lead
                    // late, after a newer one has committed more.
                    None => for (i, (e, _)) in self.committed.range(r.first()..).filter(|(_, (_, t))| *t < term) {
                        assert_eq!(r.entry(*i), Some(e), "{id:?}, leader of {term:?}, lacks the committed entry {i:?}");
                    },
                }
            }

            // A round that a quorum answered began when no later term had a
            // leader: what a lease stands on (protocol.md, L2)
            if let Some((round, confirmed)) = r.rounds() {
                let top = *self.leaders.keys().next_back().expect("this leader's term");
                let seen = self.rounds.entry((id, term)).or_default();
                for n in seen.0 + 1..=round {
                    self.began.insert((id, term, n), top);
                }
                for n in seen.1 + 1..=confirmed {
                    let top = self.began.remove(&(id, term, n)).expect("a confirmed round began");
                    assert!(top <= term, "{id:?} confirmed round {n} of {term:?}, begun when {top:?} had a leader");
                }
                // ... and it did reach a quorum of the voters as they are when
                // the leader counts
                if confirmed > seen.1 {
                    let reached = r.voters().iter()
                        .filter(|v| **v == id || self.reached.get(&(id, term, **v)).is_some_and(|at| *at >= confirmed))
                        .count();
                    assert!(
                        reached > r.voters().len() / 2,
                        "{id:?} confirmed round {confirmed} of {term:?}, which reached {reached} voters"
                    );
                }
                *seen = (round, confirmed);
            }

            for i in (r.first().0..=r.commit().0).map(Index) {
                let e = r.entry(i).expect("a committed entry at or after first()");
                let known = self.committed.entry(i).or_insert_with(|| (e.clone(), term));
                assert_eq!(known.0, *e, "{id:?} committed another entry at {i:?}");
            }

            if all || self.lengths.insert(id, n.applied.len()) != Some(n.applied.len()) {
                let common = n.applied.len().min(self.applied.len());
                assert_eq!(n.applied[..common], self.applied[..common], "{id:?} applied other commands");
                self.applied.extend_from_slice(&n.applied[common..]);
            }
        }
        if all {
            self.logs_match(w);
        }
    }

    /// Two logs that hold the same entry hold the same entries before it.
    fn logs_match(&self, w: &World<Node>) {
        let nodes: Vec<_> = w.machines().collect();
        for (i, (a_id, a)) in nodes.iter().enumerate() {
            for (b_id, b) in &nodes[i + 1..] {
                let (a, b) = (&a.raft, &b.raft);
                let mut same = false;
                for at in (a.first().max(b.first()).0..=a.last().min(b.last()).0).rev().map(Index) {
                    let (ea, eb) = (a.entry(at).expect("in range"), b.entry(at).expect("in range"));
                    same |= ea.term == eb.term;
                    if same {
                        assert_eq!(ea, eb, "{a_id:?} and {b_id:?} differ at {at:?}, under an entry both hold");
                    }
                }
            }
        }
    }
}

#[derive(Default, Debug, PartialEq, Eq)]
pub struct Outcome {
    pub nodes:    u32,
    pub events:   u64,
    pub applied:  usize,
    pub leaders:  usize,
    pub changes:  usize,
    pub crashes:  usize,
    pub installs: usize,
}

fn leaders(w: &World<Node>) -> Vec<NodeId> {
    let mut l: Vec<_> = w.machines().filter(|(id, n)| n.raft.is_leader() && !w.is_paused(*id)).collect();
    l.sort_by_key(|(_, n)| n.raft.term());
    l.into_iter().map(|(id, _)| id).collect()
}

/// The leader of the highest term, the one that can commit; now and then
/// another node that believes it leads.
fn leader(w: &World<Node>, rng: &mut Rng) -> Option<NodeId> {
    let l = leaders(w);
    if rng.chance(1, 4) { l.get(rng.below(l.len().max(1) as u64) as usize).copied() } else { l.last().copied() }
}

/// Who leads, paused or not, and which term.
fn led(w: &World<Node>) -> Vec<(NodeId, Term)> {
    w.machines().filter(|(_, n)| n.raft.is_leader()).map(|(id, n)| (id, n.raft.term())).collect()
}

fn name_learners(w: &mut World<Node>, l: NodeId) {
    let ids: Vec<NodeId> = w.ids().collect();
    w.with(l, |n, now| {
        let learners = ids.into_iter().filter(|id| !n.raft.voters().contains(id)).collect();
        n.raft.set_learners(now, learners);
    });
}

/// One run: a cluster of one to five nodes that starts as node 1 alone, about
/// forty seconds of the driver and of faults, then quiet until it settles.
pub fn run(seed: u64) -> Outcome {
    INSTALLS.set(0);
    let mut rng = Rng::new(seed);
    let mut w = World::<Node>::new(rng.u64());
    let nodes = rng.range(1, 5) as u32;
    w.net.delay = Delay { from: MS / 5, to: [2, 20, 80][rng.below(3) as usize] * MS, slow: 40 };
    w.net.loss = [0, 50, 8][rng.below(3) as usize];
    w.net.twice = [0, 30][rng.below(2) as usize];
    w.disk = Delay { from: MS / 10, to: [1, 10, 60][rng.below(3) as usize] * MS, slow: 30 };
    w.bounce = [0, 0, 400, 100][rng.below(4) as usize];

    for id in (1..=nodes).map(NodeId) {
        let mut records = Records::new();
        if id.0 == 1 {
            record::apply(&mut records, &Raft::bootstrap(id));
        }
        // clocks within five percent of true
        w.add(id, records, rng.range(0, 100_000) as i64 - 50_000);
        w.start(id);
    }

    let mut check = Checker::default();
    let mut out = Outcome { nodes, ..Outcome::default() };
    let mut proposed = BTreeSet::new();
    let any = |rng: &mut Rng| NodeId(rng.range(1, nodes as u64) as u32);

    while w.now() < 40 * SEC {
        let until = w.now() + rng.range(10 * MS, 500 * MS);
        w.run_until(until, |w| check.check(w));

        match rng.below(100) {
            0..42 => if let Some(l) = leader(&w, &mut rng) {
                if rng.chance(1, 4) {
                    name_learners(&mut w, l);
                }
                let c = Bytes(proposed.len().to_le_bytes().to_vec());
                let at = w.with(l, |n, now| n.call(now, |raft, io, out| raft.propose(now, c.clone(), io, out)));
                if at.flatten().is_some() {
                    proposed.insert(c);
                }
            },
            42..57 => if let Some(l) = leader(&w, &mut rng) {
                name_learners(&mut w, l);
                // now and then by two nodes, which is to be refused
                let who = [Some(any(&mut rng)), rng.chance(1, 8).then(|| any(&mut rng))];
                let changed = w.with(l, |n, now| {
                    let mut voters = n.raft.voters().clone();
                    for who in who.into_iter().flatten() {
                        if !voters.remove(&who) {
                            voters.insert(who);
                        }
                    }
                    n.call(now, |raft, io, out| raft.propose_voters(now, voters, io, out))
                });
                out.changes += changed.flatten().is_some() as usize;
            },
            57..67 => {
                let who = any(&mut rng);
                out.crashes += w.is_up(who) as usize;
                w.crash(who);
            }
            67..79 => w.start(any(&mut rng)),
            79..87 => {
                let (a, b) = (any(&mut rng), any(&mut rng));
                w.cut(a, b, rng.chance(2, 3));
            }
            87..93 => w.heal(),
            93..97 => w.pause(any(&mut rng), rng.range(100 * MS, 4 * SEC)),
            97..99 => w.stall(any(&mut rng), rng.range(100 * MS, 6 * SEC)),
            // The power goes
            _ => for id in (1..=nodes).map(NodeId) {
                out.crashes += w.is_up(id) as usize;
                w.crash(id);
            },
        }
    }

    // The quiet end: every node up and reachable, nothing lost
    w.heal();
    w.net.loss = 0;
    w.bounce = 0;
    for id in (1..=nodes).map(NodeId) {
        w.start(id);
    }
    // Whoever leads is told who else there is, as the authority's shell
    // tells it from the map. A node that was left with a later term deposes
    // the leader that first reaches it, once.
    for _ in 0..30 {
        w.run_until(w.now() + SEC, |w| check.check(w));
        for l in leaders(&w) {
            name_learners(&mut w, l);
        }
    }
    let settled = led(&w);
    let [(l, _)] = settled[..] else {
        w.machines().for_each(|(_, n)| eprintln!("{:?}", n.raft));
        panic!("not one leader, once it is quiet: {settled:?}");
    };
    w.run_until(w.now() + 5 * SEC, |w| check.check(w));
    assert_eq!(led(&w), settled, "the leader does not last, once it is quiet");
    let lead = w.machine(l).expect("the leader is up");
    for (id, n) in w.machines() {
        assert_eq!(n.raft.commit(), lead.raft.commit(), "{id:?} has not caught up with {l:?}");
        assert_eq!(n.applied, lead.applied, "{id:?} has not applied what {l:?} has");
    }
    // What any node ever applied is still there
    assert_eq!(lead.applied, check.applied, "an applied command was lost");
    let distinct: BTreeSet<_> = lead.applied.iter().collect();
    assert_eq!(distinct.len(), lead.applied.len(), "a command was applied twice");
    assert!(lead.applied.iter().all(|c| proposed.contains(c)), "a command nobody proposed");

    out.applied = lead.applied.len();
    out.leaders = check.leaders.len();
    out.installs = INSTALLS.get();
    out.events = check.events;
    out
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    fn env(name: &str) -> Option<u64> {
        std::env::var(name).ok().and_then(|v| v.parse().ok())
    }

    /// SIM_SEED=n runs that seed alone, and with SIM_TRACE=1 says what
    /// happens in it. SIM_SEEDS=n runs the seeds below n, 200 if not given,
    /// on every core.
    #[test]
    fn seeds() {
        if let Some(seed) = env("SIM_SEED") {
            return eprintln!("seed {seed}: {:?}", run(seed));
        }
        let n = env("SIM_SEEDS").unwrap_or(200);
        let next = AtomicU64::new(0);
        let worker = || {
            let mut sum = Outcome::default();
            loop {
                let seed = next.fetch_add(1, Ordering::Relaxed);
                if seed >= n {
                    return sum;
                }
                let Ok(o) = std::panic::catch_unwind(|| run(seed)) else {
                    next.store(n, Ordering::Relaxed);
                    panic!("seed {seed} failed: SIM_SEED={seed} SIM_TRACE=1 runs it again");
                };
                sum.nodes += o.nodes;
                sum.events += o.events;
                sum.applied += o.applied;
                sum.leaders += o.leaders;
                sum.changes += o.changes;
                sum.crashes += o.crashes;
                sum.installs += o.installs;
            }
        };
        let threads = std::thread::available_parallelism().map_or(1, |t| t.get());
        let sums: Vec<_> = std::thread::scope(|s| {
            let workers: Vec<_> = (0..threads).map(|_| s.spawn(worker)).collect();
            workers.into_iter().filter_map(|w| w.join().ok()).collect()
        });
        assert_eq!(sums.len(), threads, "a seed failed");
        let sum = sums.iter().fold(Outcome::default(), |a, o| Outcome {
            nodes:    a.nodes + o.nodes,
            events:   a.events + o.events,
            applied:  a.applied + o.applied,
            leaders:  a.leaders + o.leaders,
            changes:  a.changes + o.changes,
            crashes:  a.crashes + o.crashes,
            installs: a.installs + o.installs,
        });
        eprintln!("{n} seeds: {sum:?}");
    }

    #[test]
    fn a_seed_is_a_run() {
        assert_eq!(run(11), run(11));
        assert_ne!(run(11), run(12));
    }
}
