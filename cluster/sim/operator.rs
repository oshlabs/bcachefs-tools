// SPDX-License-Identifier: GPL-2.0

//! What the plan's first phase ends with (doc/cluster/plan.md): a cluster
//! as an operator changes it, under the faults of authority.rs. None of
//! them is for good, until the scenario has a node go.
//!
//! In resize() one node becomes two and three, and then two again and one.
//! In failover() two stores have a witness, and one of the stores goes for
//! good: the other and the witness are still most of the voters, so the
//! store that is left leads every group by itself, and nobody has to say
//! so (doc/cluster/protocol.md, 2.5). In pair() two stores have none, and
//! the one that has no vote waits for the other.
//!
//! After every step the faults pause and the cluster has to settle, as at
//! the quiet ends of authority.rs. Every group then has its copies where
//! the pool's policy has them: three of them all on the one node, two and
//! one on two nodes, one on each of three (doc/cluster/architecture.md,
//! Placement).

use std::collections::{BTreeMap, BTreeSet};

use bcachefs_cluster_core::authority::Authority;
use bcachefs_cluster_core::ids::{NodeId, Uuid};
use bcachefs_cluster_core::map::{About, Apart, Change, Kind, Map, Policy, StoreState};
use bcachefs_cluster_core::object::HashKey;
use bcachefs_cluster_core::rand::Rng;
use bcachefs_cluster_core::record;

use crate::authority::{ask_for, leader, settings, Checker, Faults, Node, Outcome, Shells};
use crate::map::uuid;
use crate::{Records, World, MS, SEC};

const GROUPS: usize = 8;

struct Cluster {
    rng:    Rng,
    w:      World<Node>,
    faults: Faults,
    shells: Shells,
    check:  Checker,
    /// Nodes that have gone for good.
    dead:   BTreeSet<NodeId>,
    /// What the operator has asked and has no answer to: the node that it
    /// went through, that node's start, and the request.
    asked:  Option<(NodeId, u64, u64)>,
}

/// A store with three disks.
fn about(of: u32) -> About {
    About { name: format!("node{of}"), capacity: 1 << 30, max_copies: 3, ..About::default() }
}

impl Cluster {
    fn new(seed: u64) -> Cluster {
        let mut rng = Rng::new(seed);
        let (mut w, faults) = Faults::world(&mut rng);
        let mut shells = Shells::new(&mut rng);
        let cluster = Uuid([0xc2; 16]);
        let ops = Authority::bootstrap(cluster, seed, settings(), uuid(1), about(1)).expect("settings for leases");
        let mut records = Records::new();
        record::apply(&mut records, &ops);
        w.add(NodeId(1), records, shells.drift());
        w.start(NodeId(1));
        let check = Checker::new(w.machine(NodeId(1)).expect("it has started").a.map());
        Cluster { rng, w, faults, shells, check, dead: BTreeSet::new(), asked: None }
    }

    /// The nodes of the map that have not gone for good.
    fn nodes(&self) -> Vec<NodeId> {
        self.shells.alive(&self.w).into_iter().filter(|id| !self.dead.contains(id)).collect()
    }

    /// The operator asks for @changes through a node that runs, and again
    /// when that node has an answer or has started anew, until the map is
    /// as @done says.
    fn ask(&mut self, changes: &[Change], done: &impl Fn(&Map) -> bool) {
        let waits = |(via, born, request): &(NodeId, u64, u64)| {
            self.w.machine(*via).is_some_and(|n| n.born == *born) && self.check.asked.contains_key(&(*via, *request))
        };
        if done(&self.check.model) || self.asked.as_ref().is_some_and(waits) {
            return;
        }
        let runs = |id: &NodeId| self.w.machine(*id).is_some_and(|n| n.a.fault().is_none());
        let up: Vec<NodeId> = self.nodes().into_iter().filter(runs).collect();
        if up.is_empty() {
            return;
        }
        let via = up[self.rng.below(up.len() as u64) as usize];
        let born = self.w.machine(via).expect("it runs").born;
        self.asked = Some((via, born, ask_for(&mut self.w, &mut self.check, via, changes.to_vec())));
    }

    /// A step of the operator's: @changes are asked for while the faults
    /// last, and then in quiet, until the map is as @done says. Then the
    /// cluster has to settle.
    fn step(&mut self, changes: &[Change], done: impl Fn(&Map) -> bool) {
        self.troubled(changes, &done);
        self.settle(changes, done);
    }

    fn troubled(&mut self, changes: &[Change], done: &impl Fn(&Map) -> bool) {
        self.faults.resume(&mut self.w);
        let end = self.w.now() + 10 * SEC;
        while self.w.now() < end {
            let until = self.w.now() + self.rng.range(10 * MS, 250 * MS);
            self.faults.run_until(&mut self.w, |w| self.check.check(w), until);
            self.shells.grow(&mut self.w, &self.check.model);
            self.shells.serve(&mut self.w, &mut self.check);
            self.ask(changes, done);
            if self.rng.chance(1, 3) {
                let ids = self.nodes();
                let leader = leader(&self.w, &ids);
                self.faults.strike(&mut self.w, &mut self.rng, &ids, leader);
            }
        }
    }

    fn settle(&mut self, changes: &[Change], done: impl Fn(&Map) -> bool) {
        self.faults.end(&mut self.w);
        for _ in 0..300 {
            if done(&self.check.model) {
                break;
            }
            self.shells.rest(&mut self.w, &mut self.check, &self.dead, 100 * MS);
            self.ask(changes, &done);
        }
        assert!(done(&self.check.model), "the map is not as {changes:?} would have it, once it is quiet");
        self.dead.retain(|id| self.check.model.nodes().contains_key(id));
        self.shells.rest(&mut self.w, &mut self.check, &self.dead, 25 * SEC);
        self.check.settled(&self.w, &self.shells.gone, &self.dead);
    }

    fn join(&mut self, of: u32, kind: Kind) {
        let join = Change::Join { uuid: uuid(of), kind, about: about(of) };
        self.step(&[join], |map| map.node_of(uuid(of)).is_some_and(|id| map.nodes()[&id].up));
    }

    /// A pool of @copies, that keeps hosts apart: each group has them all
    /// on the first node.
    fn pool(&mut self, copies: u8) {
        let policy = Policy { copies, min: 1, apart: Apart::Host };
        let groups = vec![(BTreeMap::from([(NodeId(1), copies)]), NodeId(1)); GROUPS];
        let pool = Change::CreatePool { name: "pool".into(), key: HashKey([0; 16]), policy, groups };
        self.step(&[pool], |map| !map.pools().is_empty());
    }

    fn voters(&self) -> Vec<u32> {
        self.check.model.voters().map(|id| id.0).collect()
    }

    /// The operator has a store drained, stops it once it keeps nothing and
    /// has no vote, and takes it out of the map.
    fn leave(&mut self, id: NodeId) {
        let drain = Change::State { node: id, state: StoreState::Draining };
        self.step(&[drain], |map| map.nodes()[&id].state == StoreState::Draining);
        let n = &self.check.model.nodes()[&id];
        assert!(!self.check.model.serves(id) && !n.votes, "{id:?} is drained, and serves or votes: {n:?}");

        self.w.crash(id);
        self.dead.insert(id);
        self.step(&[Change::Remove { node: id }], |map| !map.nodes().contains_key(&id));
    }

    /// Every group is at its target, with the copies of its replicas as
    /// @shape has them, the most first; and no store keeps two copies more
    /// than another, or leads two groups more.
    fn placed(&self, shape: &[u8]) {
        let mut kept: BTreeMap<NodeId, u32> = BTreeMap::new();
        let mut led: BTreeMap<NodeId, u32> = BTreeMap::new();
        for (id, g) in self.check.model.groups() {
            let mut copies: Vec<u8> = g.replicas.values().map(|r| r.copies).collect();
            copies.sort_by(|a, b| b.cmp(a));
            assert!(g.placed() && copies == shape, "{id:?} is not at its target, or not as {shape:?}: {g:?}");
            for (store, r) in &g.replicas {
                *kept.entry(*store).or_default() += r.copies as u32;
                *led.entry(*store).or_default() += (g.primary() == Some(*store)) as u32;
            }
        }
        let even = |of: &BTreeMap<NodeId, u32>| {
            of.values().max().zip(of.values().min()).is_some_and(|(most, least)| most - least <= 1)
        };
        assert!(even(&kept) && kept.len() == shape.len(), "the stores keep {kept:?}");
        assert!(even(&led), "the stores lead {led:?}");
    }
}

/// One run: a pool of three copies on one node, which a second and a third
/// node join and then leave again.
pub fn resize(seed: u64) -> Outcome {
    let mut c = Cluster::new(seed);
    c.pool(3);
    c.placed(&[3]);

    c.join(2, Kind::Store);
    c.placed(&[2, 1]);
    c.join(3, Kind::Store);
    c.placed(&[1, 1, 1]);
    assert_eq!(c.voters(), [1, 2, 3]);
    c.leave(NodeId(3));
    c.placed(&[2, 1]);
    c.leave(NodeId(2));
    c.placed(&[3]);

    assert!(c.check.model.nodes().keys().eq([NodeId(1)].iter()), "the cluster is not the one node again");
    assert_eq!(c.voters(), [1]);
    c.check.outcome(&c.w, 2)
}

/// One run: two stores with a pool of two copies, and a witness. The store
/// that leads the authority goes for good, or the first if the witness
/// leads.
///
/// The faults go on for the two that are left. Whichever of the stores the
/// map has down first, both stay in sync, and the one that comes back takes
/// the groups and has the other taken out (doc/cluster/protocol.md, 3.5).
pub fn failover(seed: u64) -> Outcome {
    let mut c = Cluster::new(seed);
    c.pool(2);
    c.join(2, Kind::Store);
    c.join(3, Kind::Witness);
    c.placed(&[1, 1]);
    assert_eq!(c.voters(), [1, 2, 3]);

    let leader = c.w.machines().find(|(_, n)| n.a.raft().is_leader()).map(|(id, _)| id);
    let lost = leader.filter(|id| *id != NodeId(3)).unwrap_or(NodeId(1));
    c.w.crash(lost);
    c.dead.insert(lost);
    c.step(&[], |map| map.nodes()[&lost].state == StoreState::Out);

    // The store that is left leads every group, as settled() has seen, and
    // keeps both copies of each now. It does so through what goes wrong
    // for it after that
    let left = |c: &Cluster| {
        c.placed(&[2]);
        assert!(c.check.model.groups().values().all(|g| g.primary().is_some_and(|p| p != lost)));
        assert_eq!(c.voters().len(), 1);
    };
    left(&c);
    c.step(&[], |_| true);
    left(&c);
    c.check.outcome(&c.w, 1)
}

/// One run: two stores with a pool of two copies, and no witness, which is
/// what a cluster is left as when its witness is lost
/// (doc/cluster/protocol.md, 2.5). One of the two votes. While it is away
/// the other changes nothing and serves nothing, and nobody promotes it;
/// when it is back the cluster is as it was. Then the other goes for good,
/// and the one that votes keeps every group by itself.
pub fn pair(seed: u64) -> Outcome {
    let mut c = Cluster::new(seed);
    c.pool(2);
    c.join(2, Kind::Store);
    c.placed(&[1, 1]);
    let [voter] = c.voters()[..] else { panic!("two stores without a witness vote as {:?}", c.voters()) };
    let (voter, other) = (NodeId(voter), NodeId(3 - voter));

    c.w.crash(voter);
    let epoch = c.check.model.epoch();
    c.shells.rest(&mut c.w, &mut c.check, &BTreeSet::from([voter]), 30 * SEC);
    let n = c.w.machine(other).expect("it runs");
    let waits = !n.a.raft().is_leader() && !n.a.holds_lease(c.w.local(other));
    assert!(waits, "{other:?} leads or holds a lease, and the voter is away");
    assert_eq!(c.check.model.epoch(), epoch, "the map has changed without its voter");

    c.settle(&[], |_| true);
    c.placed(&[1, 1]);
    assert_eq!(c.voters(), [voter.0]);

    c.w.crash(other);
    c.dead.insert(other);
    c.settle(&[], |map| map.nodes()[&other].state == StoreState::Out);
    c.placed(&[2]);
    assert!(c.check.model.groups().values().all(|g| g.primary() == Some(voter)));
    assert_eq!(c.voters(), [voter.0]);
    c.check.outcome(&c.w, 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cluster_grows_from_one_node_to_three_and_back() {
        crate::seeds(40, resize);
    }

    #[test]
    fn two_stores_with_a_witness_fail_over_by_themselves() {
        crate::seeds(40, failover);
    }

    #[test]
    fn of_two_stores_without_a_witness_one_waits_for_the_other() {
        crate::seeds(40, pair);
    }

    #[test]
    fn a_seed_is_a_run() {
        assert_eq!(resize(3), resize(3));
        assert_ne!(resize(3), resize(4));
        assert_eq!(failover(3), failover(3));
        assert_eq!(pair(3), pair(3));
    }
}
