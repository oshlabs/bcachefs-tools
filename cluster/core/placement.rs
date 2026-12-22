// SPDX-License-Identifier: GPL-2.0

//! Where the groups are to be (doc/cluster/architecture.md, Placement). The
//! leader reads a target for every group off the map, and takes the groups
//! there by steps (doc/cluster/protocol.md, 5). Only the steps are in the
//! log: what chooses them is no part of the map, and can change.
//!
//! A pool keeps the copies of a group apart: by rack, by host, or only by
//! disk. While there are racks or hosts enough, each has one copy at most.
//! When there are not, the copies are spread over those there are as evenly
//! as they go, and a store keeps no more of them than it has disks for.
//! What that leaves open the balance decides: a copy goes to the store that
//! is furthest below its share of the pool, and the shares are by capacity.

use alloc::collections::BTreeMap;
use alloc::vec::Vec;

use crate::ids::{GroupId, NodeId};
use crate::map::{Apart, Kind, Map, Node, Policy, StoreState};
use crate::voters::rack;

/// The copies that each store keeps of a group.
pub type Target = BTreeMap<NodeId, u8>;

fn on(t: &Target, store: NodeId) -> u32 {
    t.get(&store).copied().unwrap_or(0) as u32
}

fn copies(t: &Target) -> u32 {
    t.values().map(|copies| *copies as u32).sum()
}

fn less(t: &mut Target, store: NodeId) {
    match t.get_mut(&store) {
        Some(copies) if *copies > 1 => *copies -= 1,
        _ => drop(t.remove(&store)),
    }
}

struct Share {
    weight: u128,
    /// The copies of the pool's groups that the store is to keep.
    load:   u128,
}

/// A pool on the stores that may be named for its groups.
struct Pool<'a> {
    policy: Policy,
    stores: &'a [(NodeId, &'a Node)],
    shares: BTreeMap<NodeId, Share>,
}

impl<'a> Pool<'a> {
    fn new(policy: Policy, stores: &'a [(NodeId, &'a Node)]) -> Self {
        let share = |(id, n): &(NodeId, &Node)| (*id, Share { weight: n.about.capacity.max(1) as u128, load: 0 });
        Pool { policy, stores, shares: stores.iter().map(share).collect() }
    }

    /// How near a copy on @store would be to the copies of @t: how many its
    /// rack has, and the store itself, as far as the pool minds.
    fn near(&self, t: &Target, store: NodeId, n: &Node) -> (u32, u32) {
        let racked = |(id, o): &(NodeId, &Node)| if rack(id, o) == rack(&store, n) { on(t, *id) } else { 0 };
        match self.policy.apart {
            Apart::Rack => (self.stores.iter().map(racked).sum(), on(t, store)),
            Apart::Host => (0, on(t, store)),
            Apart::Disk => (0, 0),
        }
    }

    /// The stores that one more copy of a group at @t may go to: of those
    /// with a disk for it, the ones furthest from the copies there are.
    fn open<'b>(&'b self, t: &'b Target) -> impl Iterator<Item = NodeId> + 'b {
        let room = move |(id, n): &&(NodeId, &Node)| on(t, *id) < n.about.max_copies.max(1) as u32;
        let least = self.stores.iter().filter(room).map(|(id, n)| self.near(t, *id, n)).min();
        let furthest = move |(id, n): &&(NodeId, &Node)| Some(self.near(t, *id, n)) == least;
        self.stores.iter().filter(room).filter(furthest).map(|(id, _)| *id)
    }

    fn put(&mut self, t: &mut Target, store: NodeId) {
        *t.entry(store).or_insert(0) += 1;
        self.shares.get_mut(&store).expect("a store of the pool").load += 1;
    }

    /// The copies of @now that may stay where they are.
    fn keep(&mut self, now: &Target) -> Target {
        let (mut left, mut t) = (now.clone(), Target::new());
        while copies(&t) < self.policy.copies as u32 {
            let Some(store) = self.open(&t).find(|store| left.contains_key(store)) else { break };
            less(&mut left, store);
            self.put(&mut t, store);
        }
        t
    }

    /// The copies that @t lacks go where a copy more leaves a store
    /// furthest below its share.
    fn fill(&mut self, t: &mut Target) {
        while copies(t) < self.policy.copies as u32 {
            let fuller = |a: &NodeId, b: &NodeId| {
                let (a, b) = (&self.shares[a], &self.shares[b]);
                ((a.load + 1) * b.weight).cmp(&((b.load + 1) * a.weight))
            };
            let Some(store) = self.open(t).min_by(fuller) else { break };
            self.put(t, store);
        }
    }

    /// Copies go from the stores furthest above their shares to those
    /// furthest below, for as long as a move brings two stores closer to
    /// their shares and leaves its group apart.
    fn even(&mut self, targets: &mut BTreeMap<GroupId, Target>) {
        let weight: u128 = self.shares.values().map(|s| s.weight).sum();
        loop {
            let load: u128 = self.shares.values().map(|s| s.load).sum();
            // How far a store is above its share, in copies times @weight
            let above = |store: &NodeId| {
                let share = &self.shares[store];
                (share.load * weight) as i128 - (load * share.weight) as i128
            };
            let mut order: Vec<NodeId> = self.shares.keys().copied().collect();
            order.sort_by_key(|store| core::cmp::Reverse(above(store)));

            let pairs = order.iter().flat_map(|from| order.iter().rev().map(move |to| (*from, *to)));
            let closer = pairs.filter(|(from, to)| above(from) - above(to) > weight as i128);
            let moves = |t: &Target, from: NodeId, to: NodeId| {
                let mut without = t.clone();
                less(&mut without, from);
                t.contains_key(&from) && self.open(&without).any(|store| store == to)
            };
            let group = |(from, to)| Some((*targets.iter().find(|(_, t)| moves(t, from, to))?.0, from, to));
            let Some((id, from, to)) = closer.filter_map(group).next() else { break };

            let t = targets.get_mut(&id).expect("a group of the pool");
            less(t, from);
            self.shares.get_mut(&from).expect("a store of the pool").load -= 1;
            self.put(t, to);
        }
    }
}

/// Where each group is to be, as the map is. A copy stays where its target
/// has it while that keeps the group apart and the stores near their
/// shares, so that little moves when a store comes or goes.
pub fn targets(map: &Map) -> BTreeMap<GroupId, Target> {
    let named = |n: &Node| n.kind == Kind::Store && n.state == StoreState::In;
    let stores: Vec<(NodeId, &Node)> = map.nodes().iter().filter(|(_, n)| named(n)).map(|(id, n)| (*id, n)).collect();

    let mut all = BTreeMap::new();
    for (id, p) in map.pools() {
        let groups = || map.groups().range(GroupId { pool: *id, index: 0 }..=GroupId { pool: *id, index: u32::MAX });
        let mut pool = Pool::new(p.policy, &stores);
        let mut targets: BTreeMap<GroupId, Target> = groups().map(|(id, g)| (*id, pool.keep(&g.target))).collect();
        targets.values_mut().for_each(|t| pool.fill(t));
        pool.even(&mut targets);

        // A group that no store can be named for stays where it is.
        for (id, g) in groups() {
            if targets[id].is_empty() {
                targets.insert(*id, g.target.clone());
            }
        }
        all.append(&mut targets);
    }
    all
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{Epoch, PoolId, Uuid};
    use crate::map::{About, Change, Settings};
    use crate::rand::Rng;

    /// A store: its rack, its capacity and the copies it has disks for.
    type Store = (&'static str, u64, u8);

    fn about((rack, capacity, max_copies): Store) -> About {
        About { rack: rack.into(), capacity, max_copies, ..About::default() }
    }

    struct Bench {
        map: Map,
    }

    impl Bench {
        fn new(stores: &[Store]) -> Bench {
            let map = Map::bootstrap(Uuid([9; 16]), 1, Settings::default(), Uuid([1; 16]), about(stores[0]));
            let mut b = Bench { map };
            b.change(Change::Up { node: NodeId(1) });
            for store in &stores[1..] {
                b.join(*store);
            }
            b
        }

        fn change(&mut self, change: Change) {
            let epoch = Epoch(self.map.epoch().0 + 1);
            assert_eq!(self.map.apply(epoch, &[change]).results, [Ok(())]);
        }

        fn join(&mut self, store: Store) -> NodeId {
            let uuid = Uuid([self.map.nodes().len() as u8 + 1; 16]);
            self.change(Change::Join { uuid, kind: Kind::Store, about: about(store) });
            let id = self.map.node_of(uuid).unwrap();
            self.change(Change::Up { node: id });
            id
        }

        /// A pool whose groups each have all their copies on the first
        /// store, and are then placed.
        fn pool(&mut self, copies: u8, apart: Apart, groups: usize) -> PoolId {
            let (name, policy) = (alloc::format!("pool{}", self.map.pools().len()), Policy { copies, min: 1, apart });
            let group = (BTreeMap::from([(NodeId(1), copies)]), NodeId(1));
            self.change(Change::CreatePool { name, policy, groups: alloc::vec![group; groups] });
            self.place();
            *self.map.pools().keys().next_back().unwrap()
        }

        /// The targets go into the map. How many copies have another store
        /// for it.
        fn place(&mut self) -> u32 {
            let mut moved = 0;
            for (group, target) in targets(&self.map) {
                let was = self.map.groups()[&group].target.clone();
                if was != target {
                    let more = |(store, copies): (&NodeId, &u8)| (*copies as u32).saturating_sub(on(&was, *store));
                    moved += target.iter().map(more).sum::<u32>();
                    self.change(Change::Target { group, target });
                }
            }
            moved
        }

        fn groups(&self, pool: PoolId) -> impl Iterator<Item = &Target> {
            self.map.groups().iter().filter(move |(id, _)| id.pool == pool).map(|(_, g)| &g.target)
        }

        /// The copies of @pool's groups that each node is to keep.
        fn loads(&self, pool: PoolId) -> Vec<u32> {
            self.map.nodes().keys().map(|store| self.groups(pool).map(|t| on(t, *store)).sum()).collect()
        }
    }

    #[test]
    fn copies_go_as_wide_as_the_hosts_and_then_onto_their_disks() {
        // The table of architecture.md
        let shape = |hosts: usize, copies: u8| {
            let mut b = Bench::new(&alloc::vec![("", 1, 3); hosts]);
            let pool = b.pool(copies, Apart::Host, 1);
            b.groups(pool).next().unwrap().values().copied().collect::<Vec<u8>>()
        };
        assert_eq!((shape(1, 2), shape(1, 3)), (alloc::vec![2], alloc::vec![3]));
        assert_eq!((shape(2, 2), shape(2, 3)), (alloc::vec![1, 1], alloc::vec![2, 1]));
        assert_eq!((shape(3, 2), shape(3, 3)), (alloc::vec![1, 1], alloc::vec![1, 1, 1]));
        assert_eq!(shape(5, 3), [1, 1, 1]);
    }

    #[test]
    fn a_store_that_comes_takes_its_share_and_one_that_goes_gives_it_away() {
        let mut b = Bench::new(&[("", 1, 1); 3]);
        let pool = b.pool(2, Apart::Host, 32);
        assert_eq!(b.loads(pool), [22, 21, 21]);

        // Nothing moves but to the new store
        let before = b.map.clone();
        let fourth = b.join(("", 1, 1));
        assert_eq!(b.place(), 16);
        assert_eq!(b.loads(pool), [16, 16, 16, 16]);
        let was = |id: &GroupId, store: &NodeId| on(&before.groups()[id].target, *store);
        let stayed = |id: &GroupId, t: &Target| {
            t.iter().all(|(store, copies)| *store == fourth || *copies as u32 <= was(id, store))
        };
        assert!(b.map.groups().iter().all(|(id, g)| stayed(id, &g.target)));

        // ... and nothing but from the store that drains
        let before = b.map.clone();
        b.change(Change::State { node: fourth, state: StoreState::Draining });
        assert_eq!(b.place(), 16);
        assert_eq!(b.loads(pool), [22, 21, 21, 0]);
        let kept = |id: &GroupId, t: &Target| {
            let was = &before.groups()[id].target;
            was.iter().all(|(store, copies)| *store == fourth || on(t, *store) >= *copies as u32)
        };
        assert!(b.map.groups().iter().all(|(id, g)| kept(id, &g.target)));
    }

    #[test]
    fn the_shares_are_by_capacity() {
        let mut b = Bench::new(&[("", 4, 1), ("", 2, 1), ("", 1, 1), ("", 1, 1)]);
        // A witness has no store
        b.change(Change::Join { uuid: Uuid([77; 16]), kind: Kind::Witness, about: about(("", 8, 1)) });
        b.change(Change::Up { node: NodeId(5) });
        let pool = b.pool(2, Apart::Host, 32);
        assert_eq!(b.loads(pool), [32, 16, 8, 8, 0]);
    }

    #[test]
    fn a_pool_keeps_its_copies_apart_by_rack() {
        let mut b = Bench::new(&[("a", 1, 2), ("a", 1, 2), ("b", 1, 2), ("b", 1, 2)]);
        let racks = |t: &Target| (on(t, NodeId(1)) + on(t, NodeId(2)), on(t, NodeId(3)) + on(t, NodeId(4)));
        let pool = b.pool(2, Apart::Rack, 16);
        assert!(b.groups(pool).all(|t| racks(t) == (1, 1)));
        assert_eq!(b.loads(pool), [8, 8, 8, 8]);

        // With fewer racks than copies: over the racks as evenly as they
        // go, and in a rack on hosts of their own
        let pool = b.pool(3, Apart::Rack, 16);
        assert!(b.groups(pool).all(|t| t.len() == 3 && matches!(racks(t), (1, 2) | (2, 1))));
        assert_eq!(b.loads(pool), [12, 12, 12, 12]);

        // A pool that keeps hosts apart does not mind the racks
        let mut b = Bench::new(&[("a", 1, 1), ("a", 1, 1), ("b", 1, 1)]);
        let pool = b.pool(2, Apart::Host, 4);
        assert!(b.groups(pool).any(|t| racks(t) == (2, 0)));
        let pool = b.pool(2, Apart::Rack, 4);
        assert_eq!(b.loads(pool), [2, 2, 4]);
    }

    #[test]
    fn a_pool_that_keeps_disks_apart_fills_the_stores_by_their_capacity() {
        let mut b = Bench::new(&[("", 6, 2), ("", 1, 2), ("", 1, 2)]);
        let pool = b.pool(2, Apart::Disk, 16);
        assert_eq!(b.loads(pool), [24, 4, 4]);
        // One that keeps hosts apart cannot: the large store has one copy
        // of each group
        let pool = b.pool(2, Apart::Host, 16);
        assert_eq!(b.loads(pool), [16, 8, 8]);
    }

    #[test]
    fn a_store_keeps_no_more_copies_than_it_has_disks_for() {
        let mut b = Bench::new(&[("", 1, 1), ("", 1, 2)]);
        let pool = b.pool(3, Apart::Host, 1);
        assert_eq!(b.loads(pool), [1, 2]);
        let pool = b.pool(4, Apart::Disk, 1);
        assert_eq!(b.loads(pool), [1, 2]);

        // With no store that is in, the groups stay where they are
        b.change(Change::State { node: NodeId(1), state: StoreState::Draining });
        b.change(Change::State { node: NodeId(2), state: StoreState::Draining });
        assert_eq!(b.place(), 0);
        assert_eq!(b.loads(pool), [1, 2]);
    }

    #[test]
    fn what_is_placed_stays() {
        for seed in 0..300 {
            let mut rng = Rng::new(seed);
            let count = rng.range(1, 6);
            let store = |_| (["", "a", "b"][rng.below(3) as usize], rng.range(1, 4), rng.range(1, 3) as u8);
            let stores: Vec<Store> = (0..count).map(store).collect();
            let mut b = Bench::new(&stores);
            for _ in 0..rng.range(1, 2) {
                let apart = [Apart::Disk, Apart::Host, Apart::Rack][rng.below(3) as usize];
                b.pool(rng.range(1, 3) as u8, apart, 1 << rng.below(5));
            }
            assert_eq!(b.place(), 0, "seed {seed}");

            b.join(("b", 2, 2));
            b.place();
            assert_eq!(b.place(), 0, "seed {seed}, with a store more");
            let goes = NodeId(rng.range(1, stores.len() as u64) as u32);
            b.change(Change::State { node: goes, state: StoreState::Draining });
            b.place();
            assert_eq!(b.place(), 0, "seed {seed}, with a store less");

            // No group has more copies than its pool wants, or a store than it has disks for
            for (id, g) in b.map.groups() {
                assert!(copies(&g.target) <= b.map.pools()[&id.pool].policy.copies as u32);
                assert!(g.target.iter().all(|(store, copies)| *copies <= b.map.nodes()[store].about.max_copies));
            }
        }
    }
}
