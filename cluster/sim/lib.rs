// SPDX-License-Identifier: GPL-2.0

//! The simulator: the cores of several nodes in one thread, under a clock, a
//! network and disks that are all made up from one seed, so that a run that
//! fails can be run again (doc/cluster/verification.md, 2).
//!
//! - Time is virtual. Each node reads a clock of its own, which gains or
//!   loses at a fixed rate, and a node that was paused finds the time gone.
//! - A message is encoded when it is sent and decoded when it arrives. On the
//!   way it is delayed, and may be lost, sent twice or overtaken. A link can
//!   be cut, in one direction or both.
//! - A persist completes after a delay, in order. A crash keeps the persists
//!   that had completed and, of those that had not, some from the front: what
//!   a journal may have reached. The node starts again from those records.
//!   A machine that runs on a store of its own keeps that across a crash
//!   instead, as it leaves it.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use bcachefs_cluster_core::ids::NodeId;
use bcachefs_cluster_core::io::Io;
use bcachefs_cluster_core::msg::Message;
use bcachefs_cluster_core::rand::Rng;
use bcachefs_cluster_core::record::{self, Persist, RecordKey};
use bcachefs_cluster_core::time::{Duration, Instant};
use bcachefs_cluster_core::wire;

pub mod authority;
pub mod cluster;
pub mod history;
pub mod map;
pub mod operator;
pub mod raft;

/// A test over seeds. SIM_SEED=n runs that seed alone, and says what came of
/// it; with SIM_TRACE=1 a run says what happens in it. Otherwise the seeds
/// below SIM_SEEDS, @default if that is not given, run on every core, and
/// what came of them is added up. A seed that panics fails the test, which
/// says how to run it again.
#[cfg(test)]
pub(crate) fn seeds<T>(default: u64, run: impl Fn(u64) -> T + Sync)
where
    T: Default + std::ops::AddAssign + std::fmt::Debug + Send,
{
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::sync::atomic::{AtomicU64, Ordering};

    let env = |name: &str| std::env::var(name).ok().and_then(|v| v.parse::<u64>().ok());
    if let Some(seed) = env("SIM_SEED") {
        return eprintln!("seed {seed}: {:?}", run(seed));
    }

    let n = env("SIM_SEEDS").unwrap_or(default);
    let next = AtomicU64::new(0);
    let worker = || {
        let mut sum = T::default();
        loop {
            let seed = next.fetch_add(1, Ordering::Relaxed);
            if seed >= n {
                return sum;
            }
            let Ok(o) = catch_unwind(AssertUnwindSafe(|| run(seed))) else {
                next.store(n, Ordering::Relaxed);
                panic!("seed {seed} failed: SIM_SEED={seed} SIM_TRACE=1 runs it again");
            };
            sum += o;
        }
    };
    let threads = std::thread::available_parallelism().map_or(1, |t| t.get());
    let sums: Vec<T> = std::thread::scope(|s| {
        let workers: Vec<_> = (0..threads).map(|_| s.spawn(worker)).collect();
        workers.into_iter().filter_map(|w| w.join().ok()).collect()
    });
    assert_eq!(sums.len(), threads, "a seed failed");

    let mut sum = T::default();
    sums.into_iter().for_each(|s| sum += s);
    eprintln!("{n} seeds: {sum:?}");
}

pub type Records = BTreeMap<RecordKey, Vec<u8>>;

pub const MS: u64 = 1_000_000;
pub const SEC: u64 = 1_000 * MS;
/// More events than this in a millisecond beget each other without end, and
/// the run would not get past them.
const BURST: u64 = 100_000;

/// A node's cores, as the simulator drives them.
pub trait Machine: Sized {
    /// What a crash leaves of the node, beside its records.
    type Disk: Default;

    fn start(id: NodeId, seed: u64, now: Instant, records: &Records, disk: Self::Disk) -> Self;
    fn crash(self, rng: &mut Rng) -> Self::Disk;
    fn message(&mut self, now: Instant, from: NodeId, m: Message);
    fn persisted(&mut self, now: Instant, seq: u64);
    fn tick(&mut self, now: Instant);
    fn deadline(&self) -> Option<Instant>;
    fn io(&mut self) -> &mut Io;
    /// A disk of its own completes nothing until @until.
    fn stall(&mut self, _until: Instant) {}
    /// The node is about to be stopped on purpose.
    fn resign(&mut self, _now: Instant) {}
}

/// How long something takes, in nanoseconds: between the two, and for one in
/// @slow, ten times that. No @slow: never.
#[derive(Clone, Copy)]
pub struct Delay {
    pub from: u64,
    pub to:   u64,
    pub slow: u64,
}

impl Delay {
    fn draw(&self, rng: &mut Rng) -> u64 {
        let d = rng.range(self.from, self.to);
        if self.slow != 0 && rng.chance(1, self.slow) { d * 10 } else { d }
    }
}

pub struct Net {
    pub delay: Delay,
    /// One message in this many is lost, and one in this many arrives twice.
    /// 0: none.
    pub loss:  u64,
    pub twice: u64,
    /// Links that carry nothing: from the first node to the second.
    pub cut:   BTreeSet<(NodeId, NodeId)>,
}

struct Slot<M: Machine> {
    /// None while the node is down.
    machine: Option<M>,
    disk:    M::Disk,
    /// Counts the node's starts and crashes: what was queued for an earlier
    /// run of it is dropped.
    boot:    u64,
    records: Records,
    pending: VecDeque<Persist>,
    flushed: u64,
    /// The clock gains this many nanoseconds a millisecond, from @offset.
    drift:   i64,
    offset:  u64,
    /// When the alarm that counts goes off: an earlier one took the place
    /// of any other that is queued.
    wake:    Option<u64>,
    paused:  u64,
}

enum Event {
    Deliver { from: NodeId, to: NodeId, bytes: Vec<u8> },
    Persisted { node: NodeId, boot: u64, seq: u64 },
    Wake { node: NodeId, boot: u64 },
    Start { node: NodeId },
}

pub struct World<M: Machine> {
    now:   u64,
    seq:   u64,
    /// The millisecond of the last event, and how many events it has had.
    burst: (u64, u64),
    rng:   Rng,
    queue: BTreeMap<(u64, u64), Event>,
    nodes: BTreeMap<NodeId, Slot<M>>,
    pub net:  Net,
    pub disk: Delay,
    /// One event in this many is the last its node handles before it
    /// crashes, to start again within fifty milliseconds. 0: none.
    pub bounce: u64,
    /// The node to crash before the next event: after whoever watches has
    /// seen what its last one did.
    bounced: Option<NodeId>,
    trace: bool,
}

impl<M: Machine> World<M> {
    pub fn new(seed: u64) -> Self {
        World {
            now: 0,
            seq: 0,
            burst: (0, 0),
            rng: Rng::new(seed),
            queue: BTreeMap::new(),
            nodes: BTreeMap::new(),
            net: Net { delay: Delay { from: MS / 10, to: 5 * MS, slow: 0 }, loss: 0, twice: 0, cut: BTreeSet::new() },
            disk: Delay { from: MS / 10, to: 2 * MS, slow: 0 },
            bounce: 0,
            bounced: None,
            trace: std::env::var_os("SIM_TRACE").is_some(),
        }
    }

    /// A node that is down, with the records it will start from.
    pub fn add(&mut self, id: NodeId, records: Records, drift: i64) {
        self.add_on(id, records, M::Disk::default(), drift);
    }

    /// ... and with its disk.
    pub fn add_on(&mut self, id: NodeId, records: Records, disk: M::Disk, drift: i64) {
        let offset = self.rng.range(0, 1000 * SEC);
        let (machine, pending) = (None, VecDeque::new());
        self.nodes.insert(id, Slot {
            machine, disk, boot: 0, records, pending, flushed: 0, drift, offset, wake: None, paused: 0,
        });
    }

    pub fn now(&self) -> u64 {
        self.now
    }

    /// The time on @id's clock.
    pub fn local(&self, id: NodeId) -> Instant {
        let (s, now) = (&self.nodes[&id], self.now as i128);
        Instant::from_nanos((s.offset as i128 + now + now * s.drift as i128 / 1_000_000) as u64)
    }

    /// When @id's clock shows @at, or now if it already does.
    fn when(&self, id: NodeId, at: Instant) -> u64 {
        let s = &self.nodes[&id];
        let ahead = at.nanos().saturating_sub(self.local(id).nanos()) as i128;
        let mut t = self.now + (ahead * 1_000_000 / (1_000_000 + s.drift as i128)) as u64;
        let shows = |t: u64| s.offset as i128 + t as i128 + t as i128 * s.drift as i128 / 1_000_000;
        while shows(t) < at.nanos() as i128 {
            t += 1;
        }
        t
    }

    pub fn ids(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.nodes.keys().copied()
    }

    pub fn is_up(&self, id: NodeId) -> bool {
        self.nodes[&id].machine.is_some()
    }

    pub fn is_paused(&self, id: NodeId) -> bool {
        self.nodes[&id].paused > self.now
    }

    pub fn machine(&self, id: NodeId) -> Option<&M> {
        self.nodes[&id].machine.as_ref()
    }

    /// What a node that is down has left.
    pub fn disk(&self, id: NodeId) -> &M::Disk {
        &self.nodes[&id].disk
    }

    /// The nodes that are up.
    pub fn machines(&self) -> impl Iterator<Item = (NodeId, &M)> {
        self.nodes.iter().filter_map(|(id, s)| Some((*id, s.machine.as_ref()?)))
    }

    fn note(&self, what: impl FnOnce() -> String) {
        if self.trace {
            eprintln!("{:>12.6} {}", self.now as f64 / SEC as f64, what());
        }
    }

    fn push(&mut self, at: u64, ev: Event) {
        self.seq += 1;
        self.queue.insert((at.max(self.now), self.seq), ev);
    }

    /// Takes what @id's cores left for their shell, and sets its alarm.
    fn collect(&mut self, id: NodeId) {
        let Some(m) = self.nodes.get_mut(&id).and_then(|s| s.machine.as_mut()) else { return };
        let io = m.io();
        let (persists, sends) = (std::mem::take(&mut io.persist), std::mem::take(&mut io.send));
        let deadline = m.deadline();

        for p in persists {
            let took = self.disk.draw(&mut self.rng);
            let s = self.nodes.get_mut(&id).expect("the node");
            s.flushed = s.flushed.max(self.now) + took;
            let (at, boot, seq) = (s.flushed, s.boot, p.seq);
            s.pending.push_back(p);
            self.push(at, Event::Persisted { node: id, boot, seq });
        }

        for (to, m) in sends {
            let copies = if self.net.loss != 0 && self.rng.chance(1, self.net.loss) {
                0
            } else if self.net.twice != 0 && self.rng.chance(1, self.net.twice) {
                2
            } else {
                1
            };
            self.note(|| format!("{} -> {}: {m:?}{}", id.0, to.0, ["  (lost)", "", "  (twice)"][copies]));
            let bytes = wire::encode(&m, wire::VERSION);
            for _ in 0..copies {
                let took = self.net.delay.draw(&mut self.rng);
                self.push(self.now + took, Event::Deliver { from: id, to, bytes: bytes.clone() });
            }
        }

        if let Some(at) = deadline {
            let at = self.when(id, at);
            let s = self.nodes.get_mut(&id).expect("the node");
            if s.wake.is_none_or(|w| at < w) {
                s.wake = Some(at);
                let boot = s.boot;
                self.push(at, Event::Wake { node: id, boot });
            }
        }
    }

    /// The next event. False when there is none.
    pub fn step(&mut self) -> bool {
        if let Some(id) = self.bounced.take() {
            self.crash(id);
            let back = self.now + self.rng.range(0, 50 * MS);
            self.push(back, Event::Start { node: id });
        }
        let Some(((at, _), ev)) = self.queue.pop_first() else { return false };
        self.now = at;
        self.burst = (at / MS, if self.burst.0 == at / MS { self.burst.1 + 1 } else { 1 });
        assert!(self.burst.1 <= BURST, "more than {BURST} events in a millisecond: they beget each other");
        let id = match &ev {
            Event::Start { node } => {
                self.start(*node);
                return true;
            }
            Event::Deliver { to, .. } => *to,
            Event::Persisted { node, .. } | Event::Wake { node, .. } => *node,
        };
        // A message to a node that nobody has added: there is no such machine
        if !self.nodes.contains_key(&id) {
            return true;
        }
        let now = self.local(id);
        let s = self.nodes.get_mut(&id).expect("the node");
        if s.paused > at {
            let resume = s.paused;
            if matches!(ev, Event::Wake { .. }) && s.wake == Some(at) {
                s.wake = Some(resume);
            }
            self.push(resume, ev);
            return true;
        }
        match ev {
            Event::Deliver { from, bytes, .. } => {
                let Some(m) = s.machine.as_mut() else { return true };
                if self.net.cut.contains(&(from, id)) {
                    return true;
                }
                m.message(now, from, wire::decode(&bytes, wire::VERSION).expect("what was encoded decodes"));
            }
            Event::Persisted { boot, seq, .. } => {
                if s.boot != boot {
                    return true;
                }
                while s.pending.front().is_some_and(|p| p.seq <= seq) {
                    let p = s.pending.pop_front().expect("a front");
                    record::apply(&mut s.records, &p.ops);
                }
                s.machine.as_mut().expect("a node of this boot is up").persisted(now, seq);
            }
            Event::Wake { boot, .. } => {
                if s.boot != boot {
                    return true;
                }
                // An alarm that another took the place of wakes the node as
                // well, and is not set again: over a run there would be ever
                // more of them
                if s.wake == Some(at) {
                    s.wake = None;
                }
                s.machine.as_mut().expect("a node of this boot is up").tick(now);
            }
            Event::Start { .. } => unreachable!("handled above"),
        }
        self.collect(id);
        if self.bounce != 0 && self.rng.chance(1, self.bounce) {
            self.bounced = Some(id);
        }
        true
    }

    /// Runs to @until, with @check after every event.
    pub fn run_until(&mut self, until: u64, mut check: impl FnMut(&Self)) {
        while self.queue.first_key_value().is_some_and(|((at, _), _)| *at <= until) {
            self.step();
            check(self);
        }
        self.now = until;
    }

    /// Calls into @id's cores, as its shell would for a local request.
    pub fn with<R>(&mut self, id: NodeId, f: impl FnOnce(&mut M, Instant) -> R) -> Option<R> {
        let now = self.local(id);
        let r = f(self.nodes.get_mut(&id)?.machine.as_mut()?, now);
        self.collect(id);
        Some(r)
    }

    pub fn start(&mut self, id: NodeId) {
        if self.is_up(id) {
            return;
        }
        let (seed, now) = (self.rng.u64(), self.local(id));
        let s = self.nodes.get_mut(&id).expect("the node");
        s.boot += 1;
        s.flushed = 0;
        s.machine = Some(M::start(id, seed, now, &s.records, std::mem::take(&mut s.disk)));
        self.note(|| format!("{} starts", id.0));
        self.collect(id);
    }

    pub fn crash(&mut self, id: NodeId) {
        let keep = self.rng.below(self.nodes[&id].pending.len() as u64 + 1) as usize;
        let s = self.nodes.get_mut(&id).expect("the node");
        let Some(machine) = s.machine.take() else { return };
        s.disk = machine.crash(&mut self.rng);
        s.boot += 1;
        s.wake = None;
        let lost = s.pending.len() - keep;
        for p in s.pending.drain(..).take(keep) {
            record::apply(&mut s.records, &p.ops);
        }
        self.note(|| format!("{} crashes, {lost} persists lost", id.0));
    }

    /// @id does nothing for @nanos, and its clock runs on. One that is
    /// paused for longer already stays so: what was held for it until then
    /// would come to a node that runs, later than the network is late.
    pub fn pause(&mut self, id: NodeId, nanos: u64) {
        let s = self.nodes.get_mut(&id).expect("the node");
        s.paused = s.paused.max(self.now + nanos);
        self.note(|| format!("{} pauses for {} ms", id.0, nanos / MS));
    }

    /// @id's disk completes nothing for @nanos.
    pub fn stall(&mut self, id: NodeId, nanos: u64) {
        let until = self.local(id) + Duration::from_nanos(nanos);
        let s = self.nodes.get_mut(&id).expect("the node");
        s.flushed = s.flushed.max(self.now) + nanos;
        if let Some(machine) = &mut s.machine {
            machine.stall(until);
        }
        self.note(|| format!("{}'s disk stalls for {} ms", id.0, nanos / MS));
    }

    /// Cuts the link from @a to @b, and the one back if @both.
    pub fn cut(&mut self, a: NodeId, b: NodeId, both: bool) {
        self.net.cut.insert((a, b));
        if both {
            self.net.cut.insert((b, a));
        }
        self.note(|| format!("cut {} {} {}", a.0, if both { "<->" } else { "->" }, b.0));
    }

    pub fn heal(&mut self) {
        self.net.cut.clear();
        self.note(|| "healed".into());
    }
}
