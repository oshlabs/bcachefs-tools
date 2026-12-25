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

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;
use core::cmp::Ordering;

use crate::ids::{GroupId, NodeId};
use crate::map::{Apart, Change, Kind, Map, Node, Policy, Replica, Role, StoreState};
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

/// A store that may be named for the groups of a pool.
struct Store {
    /// What the pool keeps apart, by number: the rack of the store, or the
    /// store.
    rack:   usize,
    disks:  u32,
    weight: u128,
    /// The copies of the pool's groups that the store is to keep.
    load:   u128,
}

/// How near a copy would be to the copies of its group (Pool::near()).
type Near = (bool, u32, u32);

/// A pool on the stores that may be named for its groups.
struct Pool {
    policy: Policy,
    stores: BTreeMap<NodeId, Store>,
    /// How many stores each rack has.
    racks:  Vec<u32>,
}

/// The stores in an order: those of each rack, and of each rack the first.
/// The first store that a copy may go to is looked for rack by rack
/// (Pool::first()), since a rack that the copy may not go to can hold most
/// of the stores.
struct Order<K> {
    racks:  Vec<BTreeSet<(K, NodeId)>>,
    firsts: BTreeSet<(K, NodeId)>,
}

impl<K: Ord + Copy> Order<K> {
    fn new(racks: usize, stores: impl Iterator<Item = (usize, K, NodeId)>) -> Self {
        let mut racks = alloc::vec![BTreeSet::new(); racks];
        for (rack, key, store) in stores {
            racks[rack].insert((key, store));
        }
        let firsts = racks.iter().filter_map(|stores| stores.first().copied()).collect();
        Order { racks, firsts }
    }

    /// @store of @rack had the key @was, and has @is.
    fn set(&mut self, rack: usize, store: NodeId, was: K, is: K) {
        let stores = &mut self.racks[rack];
        self.firsts.remove(stores.first().expect("a store of the rack"));
        stores.remove(&(was, store));
        stores.insert((is, store));
        self.firsts.insert(*stores.first().expect("a store of the rack"));
    }
}

/// How full a store is with a copy more, by its weight.
#[derive(Clone, Copy)]
struct Fuller {
    load:   u128,
    weight: u128,
}

impl Ord for Fuller {
    fn cmp(&self, other: &Self) -> Ordering {
        ((self.load + 1) * other.weight).cmp(&((other.load + 1) * self.weight))
    }
}

impl PartialOrd for Fuller {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Fuller {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Fuller {}

impl Pool {
    fn new(policy: Policy, stores: &[(NodeId, &Node)]) -> Self {
        let mut pool = Pool { policy, stores: BTreeMap::new(), racks: Vec::new() };
        let mut numbers = BTreeMap::new();
        for (id, n) in stores {
            let apart = match policy.apart {
                Apart::Rack => rack(id, n),
                Apart::Host | Apart::Disk => (None, Some(*id)),
            };
            let rack = *numbers.entry(apart).or_insert(pool.racks.len());
            if rack == pool.racks.len() {
                pool.racks.push(0);
            }
            pool.racks[rack] += 1;
            let (disks, weight) = (n.about.max_copies.max(1) as u32, n.about.capacity.max(1) as u128);
            pool.stores.insert(*id, Store { rack, disks, weight, load: 0 });
        }
        pool
    }

    /// The copies of @t in @rack, and the stores that they are on.
    fn in_rack(&self, t: &Target, rack: usize) -> (u32, u32) {
        let there = t.iter().filter(|(store, _)| self.stores[store].rack == rack);
        there.fold((0, 0), |(copies, stores), (_, on)| (copies + *on as u32, stores + 1))
    }

    /// The copies of @t that one more in @rack would be beside, as far as
    /// the pool minds.
    fn beside(&self, t: &Target, rack: usize) -> u32 {
        match self.policy.apart {
            Apart::Disk => 0,
            Apart::Host | Apart::Rack => self.in_rack(t, rack).0,
        }
    }

    /// How near a copy on @store would be to the copies of @t: how many its
    /// rack has, and the store itself, as far as the pool minds. Before
    /// that, a group is to be on as many stores as it commits with (3.5).
    fn near(&self, t: &Target, store: NodeId) -> Near {
        let short = t.len() < self.policy.min as usize && t.contains_key(&store);
        match self.policy.apart {
            Apart::Disk => (short, 0, 0),
            Apart::Host | Apart::Rack => (short, self.beside(t, self.stores[&store].rack), on(t, store)),
        }
    }

    /// How near one more copy of a group at @t would be at the least, on a
    /// store that has a disk for it. No store is looked at that has none of
    /// the copies: such a store is as near as its rack has copies, and a
    /// rack that has none is there when @t is in fewer racks than there
    /// are.
    fn least(&self, t: &Target) -> Option<Near> {
        let room = |store: &&NodeId| on(t, **store) < self.stores[*store].disks;
        let held = t.keys().filter(room).map(|store| self.near(t, *store)).min();

        // The racks that have a copy, each once
        let racks = || t.keys().map(|store| self.stores[store].rack);
        let once = |(at, rack): &(usize, usize)| racks().take(*at).all(|earlier| earlier != *rack);
        let touched = || racks().enumerate().filter(once).map(|(_, rack)| rack);
        let fresh = if touched().count() < self.racks.len() {
            Some(0)
        } else {
            let free = |rack: &usize| self.racks[*rack] > self.in_rack(t, *rack).1;
            touched().filter(free).map(|rack| self.beside(t, rack)).min()
        };
        held.into_iter().chain(fresh.map(|beside| (false, beside, 0))).min()
    }

    /// Whether one more copy of a group at @t may go to @store: it has a
    /// disk for it, and no store is further from the copies there are.
    /// @least is least() of @t.
    fn open(&self, t: &Target, least: Option<Near>, store: NodeId) -> bool {
        self.stores.get(&store).is_some_and(|s| on(t, store) < s.disks) && Some(self.near(t, store)) == least
    }

    fn put(&mut self, t: &mut Target, store: NodeId) {
        *t.entry(store).or_insert(0) += 1;
        self.stores.get_mut(&store).expect("a store of the pool").load += 1;
    }

    /// The copies of @now that may stay where they are.
    fn keep(&mut self, now: &Target) -> Target {
        let (mut left, mut t) = (now.clone(), Target::new());
        while copies(&t) < self.policy.copies as u32 {
            let least = self.least(&t);
            let Some(store) = left.keys().copied().find(|store| self.open(&t, least, *store)) else { break };
            less(&mut left, store);
            self.put(&mut t, store);
        }
        t
    }

    /// The first store of @order that one more copy of a group at @t may
    /// go to. The stores that it may not go to are those that have a copy,
    /// and the racks that have more of them than another: few, so that few
    /// stores are looked at.
    fn first<K: Ord + Copy>(&self, order: &Order<K>, t: &Target) -> Option<(K, NodeId)> {
        let least = self.least(t)?;
        let mut first: Option<(K, NodeId)> = None;
        for of_rack in &order.firsts {
            if first.is_some_and(|first| first < *of_rack) {
                break;
            }
            let rack = self.stores[&of_rack.1].rack;
            if self.beside(t, rack) == least.1 {
                let open = order.racks[rack].iter().find(|(_, store)| self.open(t, Some(least), *store));
                first = first.into_iter().chain(open.copied()).min();
            }
        }
        first
    }

    /// The copies that @targets lack go where a copy more leaves a store
    /// furthest below its share.
    fn fill<'t>(&mut self, targets: impl Iterator<Item = &'t mut Target>) {
        let fuller = |s: &Store| Fuller { load: s.load, weight: s.weight };
        let mut order = Order::new(self.racks.len(), self.stores.iter().map(|(id, s)| (s.rack, fuller(s), *id)));
        for t in targets {
            while copies(t) < self.policy.copies as u32 {
                let Some((was, store)) = self.first(&order, t) else { break };
                self.put(t, store);
                let s = &self.stores[&store];
                order.set(s.rack, store, was, fuller(s));
            }
        }
    }

    /// The store that is to lead each group: the one that is, while it
    /// keeps a copy, and else the one furthest below its share. Then
    /// groups go from the stores above their shares to those below, as the
    /// copies do. A share is by the copies that a store keeps, and whether
    /// the store is up plays no part: one that fails moves nothing.
    fn homes(
        &self,
        targets: &BTreeMap<GroupId, Target>,
        now: impl Fn(&GroupId) -> NodeId,
    ) -> BTreeMap<GroupId, NodeId> {
        let named = || targets.iter().filter(|(_, t)| !t.is_empty());
        let (copies, groups) = (self.stores.values().map(|s| s.load).sum::<u128>(), named().count() as u128);
        let mut leads: BTreeMap<NodeId, u128> = self.stores.keys().map(|store| (*store, 0)).collect();
        let mut homes = BTreeMap::new();

        // How far a store is above its share, in groups times @copies
        let above = |leads: &BTreeMap<NodeId, u128>, store: &NodeId| {
            (leads[store] * copies) as i128 - (groups * self.stores[store].load) as i128
        };
        let lowest = |leads: &BTreeMap<NodeId, u128>, t: &Target| {
            *t.keys().min_by_key(|store| above(leads, store)).expect("a store of the target")
        };

        // Those that stay say where the others go
        for stays in [true, false] {
            for (id, t) in named() {
                let home = now(id);
                if t.contains_key(&home) != stays {
                    continue;
                }
                let home = if stays { home } else { lowest(&leads, t) };
                homes.insert(*id, home);
                *leads.get_mut(&home).expect("a store of the pool") += 1;
            }
        }
        loop {
            let mut moved = false;
            for (id, t) in named() {
                let (from, to) = (homes[id], lowest(&leads, t));
                if above(&leads, &from) - above(&leads, &to) > copies as i128 {
                    homes.insert(*id, to);
                    *leads.get_mut(&from).expect("a store of the pool") -= 1;
                    *leads.get_mut(&to).expect("a store of the pool") += 1;
                    moved = true;
                }
            }
            if !moved {
                return homes;
            }
        }
    }

    /// The store that the copy on @from of a group at @t would go to, and
    /// how far that one is above its share: of the stores that leave the
    /// group apart, the one furthest below.
    fn taker(&self, order: &Order<i128>, t: &Target, from: NodeId) -> Option<(i128, NodeId)> {
        let mut without = t.clone();
        less(&mut without, from);
        self.first(order, &without)
    }

    /// Copies go from the stores furthest above their shares to those
    /// furthest below, for as long as a move brings two stores closer to
    /// their shares and leaves its group apart. The store furthest above
    /// gives first, so that none gives what another then has to give it
    /// back; and of its groups it gives those first that @home has another
    /// store lead: the others would have to be led from elsewhere.
    fn even(&mut self, targets: &mut BTreeMap<GroupId, Target>, home: impl Fn(&GroupId) -> NodeId) {
        let weight: u128 = self.stores.values().map(|s| s.weight).sum();
        let load: u128 = self.stores.values().map(|s| s.load).sum();
        // How far a store is above its share, in copies times @weight
        let above = |s: &Store| (s.load * weight) as i128 - (load * s.weight) as i128;
        let mut order = Order::new(self.racks.len(), self.stores.iter().map(|(id, s)| (s.rack, above(s), *id)));
        // Two stores come closer when they are more than a copy apart
        let closer = |gives: i128, takes: i128| gives - takes > weight as i128;
        let lowest = |order: &Order<i128>| order.firsts.first().map_or(0, |(takes, _)| *takes);

        // Mostly there is nothing to move, and then no more is done than to
        // look at every group once, and for a store to take a copy only
        // where the lowest of them would come closer by it
        let spare = |t: &Target, from: &NodeId| {
            let gives = above(&self.stores[from]);
            closer(gives, lowest(&order)) && self.taker(&order, t, *from).is_some_and(|(takes, _)| closer(gives, takes))
        };
        if !targets.values().any(|t| t.keys().any(|from| spare(t, from))) {
            return;
        }

        // The groups that each store has or had a copy of, those last that
        // it leads, and where among them it looks next for one to give
        let mut held: BTreeMap<NodeId, (Vec<GroupId>, usize)> = BTreeMap::new();
        for leads in [false, true] {
            for (id, t) in targets.iter() {
                let home = home(id);
                let stores = t.keys().filter(|store| (**store == home) == leads);
                stores.for_each(|store| held.entry(*store).or_default().0.push(*id));
            }
        }

        loop {
            let mut moved = false;
            let mut givers: BTreeSet<(i128, NodeId)> = self.stores.iter().map(|(id, s)| (above(s), *id)).collect();
            while let Some(&(gives, from)) = givers.last() {
                if !closer(gives, lowest(&order)) {
                    break;
                }
                let found = held.get(&from).and_then(|(groups, next)| {
                    let taker = |at: usize| {
                        let t = targets.get(&groups[at]).filter(|t| t.contains_key(&from))?;
                        let (takes, to) = self.taker(&order, t, from)?;
                        closer(gives, takes).then_some((at, groups[at], to))
                    };
                    (0..groups.len()).map(|at| (next + at) % groups.len()).find_map(taker)
                });
                let Some((at, group, to)) = found else {
                    // A store that has no copy to give may have one when
                    // others have given theirs: it is looked at again the
                    // next time round
                    givers.pop_last();
                    continue;
                };

                let t = targets.get_mut(&group).expect("a group of the pool");
                less(t, from);
                if !t.contains_key(&to) {
                    held.entry(to).or_default().0.push(group);
                }
                *t.entry(to).or_insert(0) += 1;
                held.get_mut(&from).expect("a store that has copies").1 = at;
                for (store, more) in [(from, false), (to, true)] {
                    let s = self.stores.get_mut(&store).expect("a store of the pool");
                    let was = above(s);
                    s.load = if more { s.load + 1 } else { s.load - 1 };
                    order.set(s.rack, store, was, above(s));
                    if givers.remove(&(was, store)) {
                        givers.insert((above(s), store));
                    }
                }
                moved = true;
            }
            if !moved {
                return;
            }
        }
    }
}

/// Where each group is to be, and the store there that is to lead it, as
/// the map is. A copy stays where its target has it while that keeps the
/// group apart and the stores near their shares, so that little moves when
/// a store comes or goes.
pub fn targets(map: &Map) -> BTreeMap<GroupId, (Target, NodeId)> {
    let named = |n: &Node| n.kind == Kind::Store && n.state == StoreState::In;
    let stores: Vec<(NodeId, &Node)> = map.nodes().iter().filter(|(_, n)| named(n)).map(|(id, n)| (*id, n)).collect();

    let mut all = BTreeMap::new();
    for (id, p) in map.pools() {
        let groups = || map.groups().range(GroupId { pool: *id, index: 0 }..=GroupId { pool: *id, index: u32::MAX });
        let mut pool = Pool::new(p.policy, &stores);
        let mut targets: BTreeMap<GroupId, Target> = groups().map(|(id, g)| (*id, pool.keep(&g.target))).collect();
        pool.fill(targets.values_mut());
        let home = |id: &GroupId| map.groups()[id].home;
        pool.even(&mut targets, home);
        let homes = pool.homes(&targets, home);

        // A group that no store can be named for stays where it is
        for (id, g) in groups() {
            let placed = match targets.remove(id) {
                Some(target) if !target.is_empty() => (target, homes[id]),
                _ => (g.target.clone(), g.home),
            };
            all.insert(*id, placed);
        }
    }
    all
}

/// Whether @change is to what targets() goes by.
pub fn touches(change: &Change) -> bool {
    use Change::*;
    matches!(
        change,
        Up { .. } | State { .. } | Describe { .. } | Remove { .. } | CreatePool { .. } | SetPolicy { .. } | Target { .. }
    )
}

/// The leader's next step for @group towards its target (protocol.md, 5):
/// a learner for a store that the target names, once the store is up and
/// @fills no more groups than it is to, and the group has a primary to fill
/// it; and what the target does not name goes when the group keeps without
/// it the copies that its pool wants, in sync on stores that are up. Between
/// the two the primary fills the learner and asks for its promotion, and a
/// store that is to keep more copies makes them and says so. Those are not
/// the leader's, and neither is it the leader that takes a group from a
/// primary that is to go.
pub fn step(map: &Map, group: GroupId, fills: impl Fn(NodeId) -> bool) -> Option<Change> {
    let g = &map.groups()[&group];
    let (epoch, wanted) = (g.epoch, map.pools()[&group.pool].policy.copies as u32);

    // It holds a place that a learner of the target may need
    let stray = |(n, r): &(&NodeId, &Replica)| r.role == Role::Learner && !g.target.contains_key(n);
    if let Some((node, _)) = g.replicas.iter().find(stray) {
        return Some(Change::RemoveReplica { group, epoch, node: *node });
    }
    let new = |(n, _): &(&NodeId, &u8)| !g.replicas.contains_key(n) && map.nodes()[n].up && fills(**n);
    if g.replicas.len() as u32 <= wanted
        && g.primary().is_some()
        && let Some((node, copies)) = g.target.iter().find(new)
    {
        return Some(Change::AddLearner { group, epoch, node: *node, copies: *copies });
    }

    let (kept, min) = (g.copies(map.nodes()), map.pools()[&group.pool].policy.min as usize);
    g.replicas.iter().find_map(|(node, r)| {
        let (node, to) = (*node, on(&g.target, *node) as u8);
        let gives = if map.nodes()[&node].up { r.copies.saturating_sub(to) as u32 } else { 0 };
        match to {
            _ if r.copies <= to || (r.role == Role::InSync && kept < wanted + gives) => None,
            0 if g.primary() == Some(node) => None,
            // 3.5: the copies may be on fewer stores than the group needs to commit
            0 if g.without(map.nodes(), node) < min => None,
            0 => Some(Change::RemoveReplica { group, epoch, node }),
            _ => Some(Change::SetCopies { group, epoch, node, copies: to }),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{Epoch, PoolId, Uuid};
    use crate::map::{About, Settings};
    use crate::object::HashKey;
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
            let (epoch, before) = (Epoch(self.map.epoch().0 + 1), targets(&self.map));
            assert_eq!(self.map.apply(epoch, core::slice::from_ref(&change)).results, [Ok(())]);
            assert!(touches(&change) || targets(&self.map) == before, "{change:?} is not said to touch the targets");
        }

        fn join(&mut self, store: Store) -> NodeId {
            let uuid = Uuid([self.map.nodes().len() as u8 + 1; 16]);
            self.change(Change::Join { uuid, kind: Kind::Store, about: about(store) });
            let id = self.map.node_of(uuid).unwrap();
            self.change(Change::Up { node: id });
            id
        }

        /// A pool whose groups each have their copies on the first store,
        /// as many as it has disks for, and are then placed.
        fn pool(&mut self, copies: u8, apart: Apart, groups: usize) -> PoolId {
            let (name, policy) = (alloc::format!("pool{}", self.map.pools().len()), Policy { copies, min: 1, apart });
            let disks = self.map.nodes()[&NodeId(1)].about.max_copies.max(1);
            let group = (BTreeMap::from([(NodeId(1), copies.min(disks))]), NodeId(1));
            let groups = alloc::vec![group; groups];
            self.change(Change::CreatePool { name, key: HashKey([0; 16]), policy, groups });
            self.place();
            *self.map.pools().keys().next_back().unwrap()
        }

        /// The targets go into the map. How many copies have another store
        /// for it.
        fn place(&mut self) -> u32 {
            let mut moved = 0;
            for (group, (target, home)) in targets(&self.map) {
                let g = &self.map.groups()[&group];
                if (&g.target, g.home) != (&target, home) {
                    let was = g.target.clone();
                    let more = |(store, copies): (&NodeId, &u8)| (*copies as u32).saturating_sub(on(&was, *store));
                    moved += target.iter().map(more).sum::<u32>();
                    self.change(Change::Target { group, target, home });
                }
            }
            moved
        }

        /// Whether placement leaves every group as the map has it.
        fn rests(&self) -> bool {
            let same = |(id, (target, home)): (&GroupId, &(Target, NodeId))| {
                let g = &self.map.groups()[id];
                (&g.target, g.home) == (target, *home)
            };
            targets(&self.map).iter().all(same)
        }

        fn groups(&self, pool: PoolId) -> impl Iterator<Item = &Target> {
            self.map.groups().iter().filter(move |(id, _)| id.pool == pool).map(|(_, g)| &g.target)
        }

        /// The copies of @pool's groups that each node is to keep.
        fn loads(&self, pool: PoolId) -> Vec<u32> {
            self.map.nodes().keys().map(|store| self.groups(pool).map(|t| on(t, *store)).sum()).collect()
        }

        /// The groups of @pool that each node is to lead.
        fn leads(&self, pool: PoolId) -> Vec<u32> {
            let homes = || self.map.groups().iter().filter(move |(id, _)| id.pool == pool).map(|(_, g)| g.home);
            self.map.nodes().keys().map(|store| homes().filter(|home| home == store).count() as u32).collect()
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

        // The stores of a small rack are above their shares for good. One
        // that joins the large rack takes from its stores alone, and each
        // of them gives as much as the next
        let mut stores = alloc::vec![("a", 1, 1); 8];
        stores.extend([("b", 1, 1); 4].into_iter().chain([("c", 1, 1); 4]));
        let mut b = Bench::new(&stores);
        let pool = b.pool(3, Apart::Rack, 64);
        assert_eq!(b.loads(pool), [[8; 8], [16; 8]].concat());
        b.join(("a", 1, 1));
        assert_eq!(b.place(), 7);
        assert_eq!(b.loads(pool), [alloc::vec![8], alloc::vec![7; 7], alloc::vec![16; 8], alloc::vec![7]].concat());
    }

    #[test]
    fn the_shares_are_by_capacity() {
        let mut b = Bench::new(&[("", 4, 1), ("", 2, 1), ("", 1, 1), ("", 1, 1)]);
        // A witness has no store
        b.change(Change::Join { uuid: Uuid([77; 16]), kind: Kind::Witness, about: about(("", 8, 1)) });
        b.change(Change::Up { node: NodeId(5) });
        let pool = b.pool(2, Apart::Host, 32);
        assert_eq!(b.loads(pool), [32, 16, 8, 8, 0]);

        b.change(Change::Describe { node: NodeId(3), about: about(("", 4, 1)) });
        b.place();
        assert_eq!(b.loads(pool), [23, 12, 23, 6, 0]);

        // A store that kept nothing had a share all the same
        let mut b = Bench::new(&[("", 1, 2), ("", 4, 2), ("", 1, 1)]);
        let policy = Policy { copies: 2, min: 1, apart: Apart::Disk };
        let groups = alloc::vec![(BTreeMap::from([(NodeId(1), 1), (NodeId(2), 1)]), NodeId(1))];
        b.change(Change::CreatePool { name: "pool".into(), key: HashKey([0; 16]), policy, groups });
        assert_eq!(b.place(), 0);
        b.change(Change::Down { node: NodeId(3), primaries: BTreeMap::new() });
        b.change(Change::Remove { node: NodeId(3) });
        assert_eq!(b.place(), 1);
        assert_eq!(b.loads(PoolId(1)), [0, 2]);
    }

    #[test]
    fn a_copy_goes_to_the_store_furthest_below_its_share() {
        let b = Bench::new(&[("", 2, 1), ("", 6, 1)]);
        let stores: Vec<(NodeId, &Node)> = b.map.nodes().iter().map(|(id, n)| (*id, n)).collect();
        let mut pool = Pool::new(Policy { copies: 1, min: 1, apart: Apart::Host }, &stores);
        let mut next = || {
            let mut t = Target::new();
            pool.fill([&mut t].into_iter());
            t.into_keys().next().expect("a store for the copy").0
        };
        // Before even() has a hand in it: the second store has three times the share of the first
        assert_eq!([next(), next(), next(), next()], [2, 2, 1, 2]);

        // In whichever rack it is: the first rack has the store furthest
        // below, which has a copy, and the one furthest above
        let b = Bench::new(&[("a", 8, 1), ("a", 2, 1), ("b", 3, 1), ("b", 4, 1)]);
        let stores: Vec<(NodeId, &Node)> = b.map.nodes().iter().map(|(id, n)| (*id, n)).collect();
        let mut pool = Pool::new(Policy { copies: 3, min: 1, apart: Apart::Rack }, &stores);
        let mut t = Target::from([(NodeId(1), 1), (NodeId(3), 1)]);
        pool.fill([&mut t].into_iter());
        assert_eq!(t.into_keys().map(|store| store.0).collect::<Vec<_>>(), [1, 3, 4]);

        // Two stores are as full as each other when their copies are as
        // their weights
        let fuller = |load, weight| Fuller { load, weight };
        assert!(fuller(1, 4) == fuller(3, 8) && fuller(1, 4) != fuller(2, 8));
        assert!(fuller(2, 8) < fuller(1, 4) && fuller(1, 4) < fuller(1, 3));
    }

    #[test]
    fn a_group_is_on_as_many_stores_as_its_pool_commits_with() {
        let moved = |stores: &[Store], copies: u8, min: u8, apart: Apart| {
            let mut b = Bench::new(stores);
            let groups = alloc::vec![((1..=copies as u32).map(|store| (NodeId(store), 1)).collect(), NodeId(1))];
            let policy = Policy { copies, min, apart };
            b.change(Change::CreatePool { name: "pool".into(), key: HashKey([0; 16]), policy, groups });
            b.place()
        };
        // Disks alone are kept apart, and the first store has nine tenths of
        // the room: it would have both copies
        let stores = [("", 9, 2), ("", 1, 2)];
        assert_eq!((moved(&stores, 2, 1, Apart::Disk), moved(&stores, 2, 2, Apart::Disk)), (1, 0));
        // A fourth copy would go to the rack that has one, and its store
        let stores = [("a", 1, 3), ("b", 1, 1), ("b", 1, 1), ("b", 1, 1)];
        assert_eq!((moved(&stores, 4, 3, Apart::Rack), moved(&stores, 4, 4, Apart::Rack)), (1, 0));
    }

    #[test]
    fn a_pool_is_placed_again_when_it_keeps_another_policy() {
        let mut b = Bench::new(&[("", 1, 1); 3]);
        let pool = b.pool(2, Apart::Host, 4);
        b.change(Change::SetPolicy { pool, policy: Policy { copies: 3, min: 1, apart: Apart::Host } });
        assert_eq!(b.place(), 4);
        assert!(b.groups(pool).all(|t| t.len() == 3));
    }

    #[test]
    fn a_store_leads_as_many_groups_as_its_share_of_the_copies() {
        // b.pool() begins with every group on the first store
        let mut b = Bench::new(&[("", 1, 1); 3]);
        let pool = b.pool(3, Apart::Host, 32);
        assert_eq!(b.leads(pool), [11, 11, 10]);

        let mut b = Bench::new(&[("", 2, 1), ("", 1, 1), ("", 1, 1)]);
        let pool = b.pool(2, Apart::Host, 32);
        assert_eq!((b.loads(pool), b.leads(pool)), (alloc::vec![32, 16, 16], alloc::vec![16, 8, 8]));
    }

    #[test]
    fn a_group_is_led_from_where_it_was_while_a_copy_is_there() {
        let mut b = Bench::new(&[("", 1, 1); 3]);
        let pool = b.pool(3, Apart::Host, 32);
        let homes = |b: &Bench| b.map.groups().values().map(|g| g.home).collect::<Vec<_>>();
        let moved = |b: &Bench, was: &[NodeId]| homes(b).iter().zip(was).filter(|(now, was)| now != was).count();

        // A store that fails moves nothing
        let was = homes(&b);
        b.change(Change::Down { node: NodeId(3), primaries: BTreeMap::new() });
        assert!(b.rests());

        // One that joins leads its share: eight groups, and one more moves
        // for the copies that went to it
        let fourth = b.join(("", 1, 1));
        b.place();
        assert_eq!((b.leads(pool), moved(&b, &was)), (alloc::vec![8, 8, 8, 8], 9));

        // One that leaves gives what it led to the others
        let was = homes(&b);
        b.change(Change::State { node: fourth, state: StoreState::Draining });
        b.place();
        assert_eq!((b.leads(pool), moved(&b, &was)), (alloc::vec![11, 11, 10, 0], 8));
    }

    #[test]
    fn a_target_has_no_more_copies_than_its_pool_asks_for() {
        let mut b = Bench::new(&[("", 1, 3)]);
        let group = GroupId { pool: b.pool(2, Apart::Host, 1), index: 0 };
        b.change(Change::Target { group, target: Target::from([(NodeId(1), 3)]), home: NodeId(1) });
        assert_eq!(targets(&b.map)[&group], (Target::from([(NodeId(1), 2)]), NodeId(1)));
    }

    #[test]
    fn a_step_of_a_group_is_no_reason_to_place_again() {
        let (group, epoch, node) = (GroupId { pool: PoolId(1), index: 0 }, Epoch(1), NodeId(1));
        assert!(touches(&Change::Target { group, target: Target::new(), home: node }));
        assert!(!touches(&Change::AddLearner { group, epoch, node, copies: 1 }));
        assert!(!touches(&Change::SetCopies { group, epoch, node, copies: 1 }));
        assert!(!touches(&Change::RemoveReplica { group, epoch, node }));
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
        // ... also where the host that has a copy has the most room
        let mut roomy = Bench::new(&[("a", 8, 2), ("a", 1, 2), ("b", 1, 2)]);
        let pool = roomy.pool(3, Apart::Rack, 1);
        assert_eq!(roomy.groups(pool).next().unwrap().len(), 3);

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
        // A store with no disk left does not hold the next to as few copies
        // as it has
        let mut wide = Bench::new(&[("", 1, 1), ("", 1, 3)]);
        let pool = wide.pool(4, Apart::Host, 1);
        assert_eq!(wide.loads(pool), [1, 3]);

        // With no store that is in, the groups stay where they are
        b.change(Change::State { node: NodeId(1), state: StoreState::Draining });
        b.change(Change::State { node: NodeId(2), state: StoreState::Draining });
        assert!(b.rests());
    }

    /// A step without its group and epoch: the store, and its copies.
    #[derive(PartialEq, Eq, Debug)]
    enum Step {
        Learner(u32, u8),
        Fewer(u32, u8),
        Gone(u32),
    }
    use Step::*;

    fn brief(step: &Change) -> Step {
        match step {
            Change::AddLearner { node, copies, .. } => Learner(node.0, *copies),
            Change::SetCopies { node, copies, .. } => Fewer(node.0, *copies),
            Change::RemoveReplica { node, .. } => Gone(node.0),
            other => panic!("{other:?} is no step of the leader's"),
        }
    }

    impl Bench {
        /// A pool of one group, on @replicas with the first its primary,
        /// that is to go to @target.
        fn group(&mut self, copies: u8, replicas: &[(u32, u8)], target: &[(u32, u8)]) -> GroupId {
            let name = alloc::format!("pool{}", self.map.pools().len());
            let policy = Policy { copies, min: 1, apart: Apart::Disk };
            let stores = |of: &[(u32, u8)]| of.iter().map(|(id, copies)| (NodeId(*id), *copies)).collect::<Target>();
            let groups = alloc::vec![(stores(replicas), NodeId(replicas[0].0))];
            self.change(Change::CreatePool { name, key: HashKey([0; 16]), policy, groups });
            let group = *self.map.groups().keys().next_back().unwrap();
            self.change(Change::Target { group, target: stores(target), home: NodeId(target[0].0) });
            group
        }

        /// The leader's step for @group, taken.
        fn step(&mut self, group: GroupId) -> Option<Step> {
            let step = step(&self.map, group, |_| true)?;
            self.change(step.clone());
            Some(brief(&step))
        }

        fn promote(&mut self, group: GroupId, node: u32) {
            let epoch = self.map.groups()[&group].epoch;
            self.change(Change::Promote { group, epoch, node: NodeId(node) });
        }
    }

    #[test]
    fn a_group_goes_to_its_target_by_steps_that_keep_its_copies() {
        let mut b = Bench::new(&[("", 1, 3); 4]);
        let group = b.group(3, &[(1, 3)], &[(1, 1), (2, 1), (3, 1)]);
        let look = |b: &Bench, fills: fn(NodeId) -> bool| step(&b.map, group, fills).as_ref().map(brief);

        // A store that fills what it is to, or that is down, gets no learner
        assert_eq!(look(&b, |_| false), None);
        assert_eq!(look(&b, |store| store != NodeId(2)), Some(Learner(3, 1)));
        b.change(Change::Down { node: NodeId(2), primaries: BTreeMap::new() });
        assert_eq!(look(&b, |_| true), Some(Learner(3, 1)));
        b.change(Change::Up { node: NodeId(2) });
        // Nor does a group that nobody leads: there is nobody to fill one
        b.change(Change::Down { node: NodeId(1), primaries: BTreeMap::new() });
        assert_eq!(look(&b, |_| true), None);
        b.change(Change::Up { node: NodeId(1) });
        b.change(Change::Name { group, epoch: b.map.groups()[&group].epoch, node: NodeId(1) });

        assert_eq!(b.step(group), Some(Learner(2, 1)));
        assert_eq!(b.step(group), Some(Learner(3, 1)));
        // The copies that the first store is to give are in sync elsewhere
        // before it gives them
        assert_eq!(b.step(group), None);
        b.promote(group, 2);
        assert_eq!(b.step(group), None);
        b.promote(group, 3);
        assert!(!b.map.groups()[&group].placed());
        assert_eq!(b.step(group), Some(Fewer(1, 1)));
        assert_eq!(b.step(group), None);
        assert!(b.map.groups()[&group].placed());

        // A store that is down has no copy that counts, and keeps what it
        // has until the group has its copies without it
        let group = b.group(2, &[(1, 1), (2, 2)], &[(1, 1), (2, 1)]);
        b.change(Change::Down { node: NodeId(2), primaries: BTreeMap::new() });
        assert_eq!(b.step(group), None);
        // A learner has none either, and can keep fewer at once
        b.change(Change::Shrink { group, epoch: b.map.groups()[&group].epoch, node: NodeId(2) });
        assert_eq!(b.step(group), Some(Fewer(2, 1)));
        assert_eq!(b.step(group), None);
        assert!(!b.map.groups()[&group].placed());
    }

    #[test]
    fn what_the_target_does_not_name_goes_when_the_group_can_spare_it() {
        let mut b = Bench::new(&[("", 1, 1); 4]);
        let group = b.group(2, &[(1, 1), (2, 1)], &[(3, 1), (4, 1)]);
        let epoch = |b: &Bench, group: GroupId| b.map.groups()[&group].epoch;

        // A group has one replica more than its pool wants, and no more
        assert_eq!(b.step(group), Some(Learner(3, 1)));
        assert_eq!(b.step(group), None);
        b.promote(group, 3);
        assert_eq!(b.step(group), Some(Gone(2)));
        assert_eq!(b.step(group), Some(Learner(4, 1)));
        b.promote(group, 4);
        // The primary goes when it has let go
        assert_eq!(b.step(group), None);
        b.change(Change::Release { group, epoch: epoch(&b, group) });
        assert_eq!(b.step(group), Some(Gone(1)));
        b.change(Change::Name { group, epoch: epoch(&b, group), node: NodeId(3) });
        assert_eq!(b.step(group), None);
        assert!(b.map.groups()[&group].placed());

        // A member that is down goes as one that is up does: when the group
        // keeps its copies without it
        let group = b.group(2, &[(1, 1), (2, 1)], &[(1, 1), (3, 1)]);
        b.change(Change::Down { node: NodeId(2), primaries: BTreeMap::new() });
        assert_eq!(b.step(group), Some(Learner(3, 1)));
        assert_eq!(b.step(group), None);
        b.promote(group, 3);
        assert_eq!(b.step(group), Some(Gone(2)));
        b.change(Change::Up { node: NodeId(2) });

        // A learner that the target does not name goes first: it holds a
        // place
        let group = b.group(2, &[(1, 1), (2, 1)], &[(1, 1), (3, 1)]);
        b.change(Change::Shrink { group, epoch: epoch(&b, group), node: NodeId(2) });
        assert_eq!(b.step(group), Some(Gone(2)));
        assert_eq!(b.step(group), Some(Learner(3, 1)));

        // I11: where the target has fewer copies than the pool wants, the
        // group keeps what it has beyond the target
        let group = b.group(3, &[(1, 1), (2, 1), (3, 1)], &[(1, 1), (2, 1)]);
        assert_eq!(b.step(group), None);
        assert!(!b.map.groups()[&group].placed());
    }

    #[test]
    fn no_member_goes_that_the_group_needs_to_commit() {
        let mut b = Bench::new(&[("", 1, 2); 3]);
        let on = |store: u32, copies: u8| (NodeId(store), copies);
        let policy = Policy { copies: 2, min: 2, apart: Apart::Disk };
        let groups = alloc::vec![(Target::from([on(1, 2), on(2, 1), on(3, 1)]), NodeId(1))];
        b.change(Change::CreatePool { name: "pool".into(), key: HashKey([0; 16]), policy, groups });
        let group = *b.map.groups().keys().next_back().unwrap();
        b.change(Change::Target { group, target: Target::from([on(1, 2)]), home: NodeId(1) });

        // The store that is down is none to commit with. It goes, and the
        // second stays: the group commits with two
        b.change(Change::Down { node: NodeId(3), primaries: BTreeMap::new() });
        assert_eq!(b.step(group), Some(Gone(3)));
        assert_eq!(b.step(group), None);
        assert!(!b.map.groups()[&group].placed());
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
            assert!(b.rests(), "seed {seed}");

            b.join(("b", 2, 2));
            b.place();
            assert!(b.rests(), "seed {seed}, with a store more");
            let goes = NodeId(rng.range(1, stores.len() as u64) as u32);
            b.change(Change::State { node: goes, state: StoreState::Draining });
            b.place();
            assert!(b.rests(), "seed {seed}, with a store less");

            // No group has more copies than its pool wants, or a store than it has disks for
            for (id, g) in b.map.groups() {
                assert!(copies(&g.target) <= b.map.pools()[&id.pool].policy.copies as u32);
                assert!(g.target.iter().all(|(store, copies)| *copies <= b.map.nodes()[store].about.max_copies));
            }
        }
    }
}
