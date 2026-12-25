// SPDX-License-Identifier: GPL-2.0

//! The map by itself, handed commands that no leader would propose: its
//! rules are to hold whatever is proposed (core/map.rs). A generator makes
//! the commands up from a seed, and after every change the checker holds the
//! map against the one before.

use std::collections::{BTreeMap, BTreeSet};

use bcachefs_cluster_core::ids::{Epoch, GroupId, Incarnation, NodeId, PoolId, Uuid};
use bcachefs_cluster_core::map::{
    About, Apart, Applied, Change, Group, Kind, Map, Policy, Refused, Role, Settings, StoreState,
};
use bcachefs_cluster_core::object::HashKey;
use bcachefs_cluster_core::rand::Rng;
use bcachefs_cluster_core::{record, wire};

use crate::Records;

/// What holds from the map before a change to the map after it
/// (doc/cluster/protocol.md, 7), beyond what Map::check() holds of one map.
#[derive(Default)]
pub struct Checker {
    /// The highest number that a node has had.
    top:    u32,
    /// Changes that a primary may ask for, each of which the map would have
    /// taken at the epoch of its group that it names.
    wishes: Vec<Change>,
}

/// Equal, but for the epoch.
fn same(a: &Map, b: &Map) -> bool {
    (a.cluster(), a.lineage(), a.settings(), a.nodes(), a.pools(), a.groups())
        == (b.cluster(), b.lineage(), b.settings(), b.nodes(), b.pools(), b.groups())
}

/// The keys under which two maps differ.
fn changed<K: Ord + Copy, V: PartialEq>(a: &BTreeMap<K, V>, b: &BTreeMap<K, V>) -> BTreeSet<K> {
    a.keys().chain(b.keys()).filter(|k| a.get(k) != b.get(k)).copied().collect()
}

/// Whether @map takes @change as it is.
fn takes(map: &Map, change: &Change) -> bool {
    map.clone().apply(Epoch(map.epoch().0 + 1), core::slice::from_ref(change)).results == [Ok(())]
}

impl Checker {
    /// What the primary of a group may ask for, to be held against the maps
    /// that follow if this one takes it.
    pub fn wish(&mut self, map: &Map, change: Change) {
        if self.wishes.len() < 2 && takes(map, &change) {
            self.wishes.push(change);
        }
    }

    pub fn change(
        &mut self,
        before: &Map,
        change: &Change,
        result: &Result<(), Refused>,
        after: &Map,
    ) -> Result<(), String> {
        macro_rules! ensure {
            ($ok:expr, $($what:tt)*) => {
                if !$ok {
                    return Err(format!($($what)*));
                }
            };
        }

        after.check()?;
        if result.is_err() {
            ensure!(same(before, after), "a change that was refused changed the map");
            return Ok(());
        }
        let e = after.epoch();

        self.top = self.top.max(before.nodes().keys().next_back().map_or(0, |id| id.0));
        for (id, now) in after.nodes() {
            match before.nodes().get(id) {
                Some(was) => ensure!(
                    now.uuid == was.uuid && now.incarnation >= was.incarnation,
                    "{id:?} is another node than it was, or an earlier start of it"
                ),
                None => ensure!(id.0 > self.top, "{id:?} is a number that a node had before"),
            }
        }
        ensure!(after.lineage() >= before.lineage(), "the lineage goes back");

        // A change changes what it names, and nothing else.
        let node_may = |id: &NodeId| match change {
            Change::Join { .. } => !before.nodes().contains_key(id),
            Change::Register { node, .. }
            | Change::Down { node, .. }
            | Change::Up { node }
            | Change::State { node, .. }
            | Change::Describe { node, .. }
            | Change::Remove { node } => id == node,
            _ => false,
        };
        let group_may = |id: &GroupId| match change {
            Change::Register { node, .. } => before.groups().get(id).is_some_and(|g| g.primary() == Some(*node)),
            Change::Down { node, .. } => before.groups().get(id).is_some_and(|g| g.replicas.contains_key(node)),
            Change::Describe { node, .. } => {
                before.groups().get(id).is_some_and(|g| g.replicas.contains_key(node) || g.target.contains_key(node))
            }
            Change::CreatePool { .. } => !before.groups().contains_key(id),
            Change::SetPolicy { pool, .. } => id.pool == *pool,
            Change::Shrink { group, .. }
            | Change::Promote { group, .. }
            | Change::Release { group, .. }
            | Change::Name { group, .. }
            | Change::AddLearner { group, .. }
            | Change::RemoveReplica { group, .. }
            | Change::SetCopies { group, .. }
            | Change::Target { group, .. } => id == group,
            _ => false,
        };
        let pool_may = |id: &PoolId| match change {
            Change::CreatePool { .. } => !before.pools().contains_key(id),
            Change::SetPolicy { pool, .. } => id == pool,
            _ => false,
        };
        let (nodes, groups) = (changed(before.nodes(), after.nodes()), changed(before.groups(), after.groups()));
        ensure!(nodes.iter().all(node_may), "the change also changed nodes: {nodes:?}");
        ensure!(groups.iter().all(group_may), "the change also changed groups: {groups:?}");
        ensure!(changed(before.pools(), after.pools()).iter().all(pool_may), "the change also changed pools");
        let lineage = matches!(change, Change::NewLineage { .. });
        ensure!(lineage || after.lineage() == before.lineage(), "the change also changed the lineage");
        ensure!(before.groups().keys().all(|id| after.groups().contains_key(id)), "a group is gone");

        for (id, now) in after.groups() {
            let Some(was) = before.groups().get(id) else {
                ensure!(now.epoch == e, "I10: {id:?} is new, and at {:?}", now.epoch);
                continue;
            };
            let is = (&now.replicas, now.named, now.released, &now.target, now.home);
            let same = is == (&was.replicas, was.named, was.released, &was.target, was.home);
            ensure!(
                now.epoch == e || (same && now.epoch == was.epoch),
                "I10: {id:?} has changed and is at {:?}, not at the map's {e:?}",
                now.epoch
            );
            if let Some(p) = now.primary().filter(|p| was.primary() != Some(*p)) {
                ensure!(was.is_in_sync(p), "I7: {id:?} goes to {p:?}, which was not in sync");
            }
        }

        let live = |map: &Map, g: &Group| g.in_sync().filter(|n| map.nodes()[n].up).count();
        for (id, now) in after.groups() {
            let (min, left) = (after.pools()[&id.pool].policy.min, live(after, now));
            let was = before.groups().get(id).filter(|_| before.pools()[&id.pool].policy.min >= min);
            let kept = left >= min as usize || was.is_some_and(|was| live(before, was) <= left);
            ensure!(
                kept || matches!(change, Change::Down { .. }),
                "I16: {id:?} is left {left} members in sync and up, of a minimum of {min}"
            );
        }
        // I17: what a primary asks for stands on its group, on nodes that
        // are up and on the minimum, and its group is at a new epoch when
        // one of them is no more as the primary knew it
        let at = |wish: &Change| match wish {
            Change::Shrink { group, epoch, .. } | Change::Promote { group, epoch, .. } | Change::Release { group, epoch } => {
                after.groups()[group].epoch == *epoch
            }
            _ => false,
        };
        self.wishes.retain(at);
        for wish in &self.wishes {
            ensure!(takes(after, wish), "I17: the map took {wish:?}, and at the same epoch of the group it does not");
        }

        match change {
            Change::Shrink { group, epoch, .. }
            | Change::Promote { group, epoch, .. }
            | Change::Release { group, epoch }
            | Change::Name { group, epoch, .. }
            | Change::AddLearner { group, epoch, .. }
            | Change::RemoveReplica { group, epoch, .. }
            | Change::SetCopies { group, epoch, .. } => {
                let (was, now) = (&before.groups()[group], &after.groups()[group]);
                ensure!(
                    was.epoch == *epoch && was.epoch < e && now.epoch == e,
                    "I10: the group was at {:?}, the change was made against {epoch:?}, and it is at {:?}",
                    was.epoch,
                    now.epoch
                );
                let failure = matches!(change, Change::Shrink { .. } | Change::Release { .. } | Change::Name { .. });
                let wanted = after.pools()[&group.pool].policy.copies as u32;
                let (had, has) = (was.copies(before.nodes()), now.copies(after.nodes()));
                ensure!(
                    failure || has >= had.min(wanted),
                    "I11: a step of placement takes the group from {had} copies in sync on stores that are up to {has}"
                );
                if let Change::RemoveReplica { node, .. } | Change::SetCopies { node, .. } = change {
                    let left = now.replicas.get(node).map_or(0, |r| r.copies);
                    let gave = was.is_in_sync(*node) && left < was.replicas[node].copies;
                    let kept = !gave || has >= wanted;
                    ensure!(kept, "5: {node:?} gave up copies, and the group keeps {has} without them");
                }
                if let Change::Shrink { node, .. } | Change::RemoveReplica { node, .. } = change
                    && was.is_in_sync(*node)
                {
                    let left = now.in_sync().filter(|n| after.nodes()[n].up).count();
                    let min = after.pools()[&group.pool].policy.min as usize;
                    ensure!(left >= min, "3.5: without the member, {left} are in sync and up of a minimum of {min}");
                }
                if let Change::Shrink { node, .. } = change {
                    let role = now.replicas.get(node).map(|r| r.role);
                    ensure!(role == Some(Role::Learner), "3.5: the member that was removed is {role:?}");
                }
                match change {
                    Change::Name { .. } => {
                        ensure!(was.primary().is_none(), "P2: the group had a primary, {:?}", was.primary())
                    }
                    Change::Release { .. } => {
                        ensure!(was.primary().is_some(), "a group without a primary was released")
                    }
                    Change::AddLearner { .. } => ensure!(
                        was.replicas.len() <= wanted as usize,
                        "5: a learner for a group that has a replica more than its pool wants"
                    ),
                    _ => {}
                }
            }
            Change::Target { group, target, home } => {
                let (was, now) = (&before.groups()[group], &after.groups()[group]);
                let told = (&now.target, now.home) == (target, *home) && target.contains_key(home);
                let rest = Group { epoch: was.epoch, target: was.target.clone(), home: was.home, ..now.clone() };
                ensure!(told && rest == *was, "5: the group is not to be where it was told, or is another: {now:?}");
            }
            Change::Describe { node, about } => {
                let disks = |copies: u8| copies.min(about.max_copies.max(1));
                for (id, was) in before.groups() {
                    let now = &after.groups()[id];
                    let held = now.replicas.get(node).map(|r| r.copies) == was.replicas.get(node).map(|r| disks(r.copies));
                    let aimed = now.target.get(node).copied() == was.target.get(node).map(|copies| disks(*copies));
                    ensure!(held && aimed, "5: {id:?} does not keep the copies that {node:?} has disks for");
                }
            }
            Change::SetPolicy { pool, policy } => {
                let was = before.pools()[pool].policy;
                ensure!(after.pools()[pool].policy == *policy, "the pool keeps another policy than it was given");
                for (id, now) in after.groups().iter().filter(|(id, _)| id.pool == *pool) {
                    let moved = if was.min == policy.min { *now == before.groups()[id] } else { now.epoch == e };
                    ensure!(moved, "3.5: {id:?} is at {:?}, and the minimum went from {} to {}", now.epoch, was.min, policy.min);
                }
            }
            Change::Remove { node } => {
                let was = &before.nodes()[node];
                ensure!(!was.up, "2.4: a node that was up is gone: it may hold a lease");
                ensure!(!was.votes, "2.4: a node that had a vote is gone: the voters that are left may be too few");
            }
            Change::Down { node, .. } => {
                let (was, now) = (&before.nodes()[node], &after.nodes()[node]);
                ensure!(was.up && !now.up, "{node:?} went down: it was down, or it is up");
                for (id, was) in before.groups().iter().filter(|(_, g)| g.replicas.contains_key(node)) {
                    let now = &after.groups()[id];
                    ensure!(
                        now.epoch == e && now.replicas == was.replicas,
                        "3.5: {id:?} keeps its epoch, or its replicas are not as they were before the node went down"
                    );
                }
            }
            Change::Register { node, incarnation, nonce, .. } => {
                let (was, now) = (&before.nodes()[node], &after.nodes()[node]);
                ensure!(
                    now.incarnation > was.incarnation && (now.incarnation, now.nonce) == (*incarnation, *nonce),
                    "2.4: {node:?} registered an earlier start, or is not at the one it registered"
                );
                for id in before.groups().iter().filter(|(_, g)| g.primary() == Some(*node)).map(|(id, _)| id) {
                    let now = &after.groups()[id];
                    ensure!(now.epoch == e, "2.4: {id:?} is in an epoch that the node led before it started");
                }
            }
            _ => {}
        }
        Ok(())
    }
}

pub(crate) fn uuid(of: u32) -> Uuid {
    Uuid([of as u8; 16])
}

/// Makes changes up, most of them such that the map as it is may take them.
pub(crate) struct Gen {
    pub(crate) rng:    Rng,
    /// The nodes that have asked to join, the first of the cluster among
    /// them, and how many the map is to have before no more are new.
    pub(crate) joined: u32,
    pub(crate) room:   usize,
}

const COMMANDS: usize = 600;

impl Gen {
    fn pick<T: Copy>(&mut self, of: &[T]) -> Option<T> {
        (!of.is_empty()).then(|| of[self.rng.below(of.len() as u64) as usize])
    }

    /// A node of the map; now and then a number that may be nobody's.
    fn node(&mut self, map: &Map) -> NodeId {
        let ids: Vec<NodeId> = map.nodes().keys().copied().collect();
        match self.pick(&ids) {
            Some(id) if !self.rng.chance(1, 16) => id,
            _ => NodeId(self.rng.below(10) as u32),
        }
    }

    /// A store that is up, mostly.
    fn store(&mut self, map: &Map) -> NodeId {
        let up = |n: &&bcachefs_cluster_core::map::Node| n.kind == Kind::Store && n.up;
        let ids: Vec<NodeId> = map.nodes().iter().filter(|(_, n)| up(n)).map(|(id, _)| *id).collect();
        match self.pick(&ids) {
            Some(id) if !self.rng.chance(1, 12) => id,
            _ => self.node(map),
        }
    }

    fn group(&mut self, map: &Map) -> GroupId {
        let ids: Vec<GroupId> = map.groups().keys().copied().collect();
        match self.pick(&ids) {
            Some(id) if !self.rng.chance(1, 16) => id,
            _ => GroupId { pool: PoolId(self.rng.below(4) as u32), index: self.rng.below(5) as u32 },
        }
    }

    /// The epoch the group is at; now and then an earlier one, or the one
    /// that the command is likely to get.
    fn epoch(&mut self, map: &Map, group: GroupId) -> Epoch {
        match self.rng.below(16) {
            0 => Epoch(self.rng.below(map.epoch().0 + 1)),
            1 => Epoch(map.epoch().0 + 1),
            _ => map.groups().get(&group).map_or(Epoch(0), |g| g.epoch),
        }
    }

    /// A replica of the group in @role; any node if there is none, and now
    /// and then all the same.
    fn member(&mut self, map: &Map, group: GroupId, role: Option<Role>) -> NodeId {
        let of = |r: &bcachefs_cluster_core::map::Replica| role.is_none_or(|role| r.role == role);
        let ids: Vec<NodeId> = map
            .groups()
            .get(&group)
            .map_or(Vec::new(), |g| g.replicas.iter().filter(|(_, r)| of(r)).map(|(n, _)| *n).collect());
        match self.pick(&ids) {
            Some(id) if !self.rng.chance(1, 8) => id,
            _ => self.node(map),
        }
    }

    fn primaries(&mut self, map: &Map) -> BTreeMap<GroupId, NodeId> {
        let mut primaries = BTreeMap::new();
        for group in map.groups().keys() {
            if self.rng.chance(3, 4) {
                primaries.insert(*group, self.member(map, *group, Some(Role::InSync)));
            }
        }
        primaries
    }

    fn copies(&mut self) -> u8 {
        if self.rng.chance(1, 24) { 0 } else { self.rng.range(1, 3) as u8 }
    }

    fn placement(&mut self, map: &Map) -> BTreeMap<NodeId, u8> {
        let mut placement = BTreeMap::new();
        for _ in 0..self.rng.below(4) {
            placement.insert(self.store(map), self.copies().min(2));
        }
        placement
    }

    pub(crate) fn about(&mut self, of: u32) -> About {
        About {
            name:       format!("node{of}"),
            rack:       format!("rack{}", self.rng.below(2)),
            addrs:      vec![format!("node{of}:7000")],
            capacity:   self.rng.range(1, 8) << 30,
            max_copies: self.rng.range(1, 3) as u8,
        }
    }

    /// What the primary of a group may ask for.
    fn wish(&mut self, map: &Map) -> Change {
        let group = self.group(map);
        let epoch = map.groups().get(&group).map_or(Epoch(0), |g| g.epoch);
        match self.rng.below(3) {
            0 => Change::Shrink { group, epoch, node: self.member(map, group, Some(Role::InSync)) },
            1 => Change::Promote { group, epoch, node: self.member(map, group, Some(Role::Learner)) },
            _ => Change::Release { group, epoch },
        }
    }

    pub(crate) fn change(&mut self, map: &Map) -> Change {
        let group = self.group(map);
        let epoch = self.epoch(map, group);
        match self.rng.below(100) {
            0..6 => {
                // A node that is new while there is room, else one that has asked before.
                let of = if map.nodes().len() < self.room {
                    self.joined += 1;
                    self.joined
                } else {
                    self.rng.range(1, self.joined as u64) as u32
                };
                let kind = if self.rng.chance(1, 5) { Kind::Witness } else { Kind::Store };
                Change::Join { uuid: uuid(of), kind, about: self.about(of) }
            }
            6..16 => {
                // The start after the one the map has, mostly; else that one again, or the one before.
                let (node, nonce) = (self.node(map), self.rng.below(3));
                let at = map.nodes().get(&node).map_or(0, |n| n.incarnation.0);
                let incarnation = Incarnation(match self.rng.below(8) {
                    0 => at.saturating_sub(1),
                    1 => at,
                    2 => at + 2,
                    _ => at + 1,
                });
                Change::Register { node, incarnation, nonce, primaries: self.primaries(map) }
            }
            16..26 => Change::Down { node: self.node(map), primaries: self.primaries(map) },
            26..38 => Change::Up { node: self.node(map) },
            38..40 => {
                let pools: Vec<PoolId> = map.pools().keys().copied().collect();
                let pool = self.pick(&pools).filter(|_| !self.rng.chance(1, 12)).unwrap_or(PoolId(self.rng.below(5) as u32));
                let copies = self.rng.range(1, 3) as u8;
                let apart = [Apart::Disk, Apart::Host, Apart::Rack][self.rng.below(3) as usize];
                Change::SetPolicy { pool, policy: Policy { copies, min: self.rng.range(0, copies as u64 + 1) as u8, apart } }
            }
            40..45 => {
                let state = [StoreState::In, StoreState::Draining, StoreState::Out][self.rng.below(3) as usize];
                Change::State { node: self.node(map), state }
            }
            45..47 => {
                let node = self.node(map);
                Change::Describe { node, about: self.about(node.0) }
            }
            47..50 => Change::Remove { node: self.node(map) },
            50..54 => {
                let copies = self.rng.range(1, 3) as u8;
                let policy = Policy { copies, min: self.rng.range(0, copies as u64 + 1) as u8, apart: Apart::Host };
                let groups = [1, 1, 2, 2, 4, 4, 3, 0][self.rng.below(8) as usize];
                let groups = (0..groups)
                    .map(|_| {
                        let replicas = self.placement(map);
                        let ids: Vec<NodeId> = replicas.keys().copied().collect();
                        let primary = match self.pick(&ids) {
                            Some(id) if !self.rng.chance(1, 24) => id,
                            _ => self.node(map),
                        };
                        (replicas, primary)
                    })
                    .collect();
                let name = format!("pool{}", self.rng.below(3));
                Change::CreatePool { name, key: HashKey([0; 16]), policy, groups }
            }
            54..61 => Change::Shrink { group, epoch, node: self.member(map, group, Some(Role::InSync)) },
            61..70 => Change::Promote { group, epoch, node: self.member(map, group, Some(Role::Learner)) },
            70..75 => Change::Release { group, epoch },
            75..82 => Change::Name { group, epoch, node: self.member(map, group, Some(Role::InSync)) },
            82..90 => Change::AddLearner { group, epoch, node: self.store(map), copies: self.copies() },
            90..95 => Change::RemoveReplica { group, epoch, node: self.member(map, group, None) },
            95..98 => Change::SetCopies { group, epoch, node: self.member(map, group, None), copies: self.copies() },
            98 => {
                let target = self.placement(map);
                let stores: Vec<NodeId> = target.keys().copied().collect();
                let stray = NodeId(self.rng.below(6) as u32);
                let home = self.pick(&stores).filter(|_| !self.rng.chance(1, 8)).unwrap_or(stray);
                Change::Target { group, target, home }
            }
            _ => Change::NewLineage { id: self.rng.u64() },
        }
    }
}

#[derive(Default, Debug, PartialEq, Eq)]
pub struct Outcome {
    /// Of each kind of change, how many were applied and how many refused.
    pub changes: BTreeMap<String, (u64, u64)>,
}

impl std::ops::AddAssign for Outcome {
    fn add_assign(&mut self, o: Outcome) {
        for (kind, (applied, refused)) in o.changes {
            let sum = self.changes.entry(kind).or_default();
            sum.0 += applied;
            sum.1 += refused;
        }
    }
}

/// One run: commands of one to four changes, on a map of a node that grows
/// to six nodes and three pools, with the records kept beside it as a node
/// keeps them.
pub fn run(seed: u64) -> Outcome {
    let mut generator = Gen { rng: Rng::new(seed), joined: 1, room: 6 };
    let about = generator.about(1);
    let mut map = Map::bootstrap(Uuid([0xc1; 16]), seed, Settings::default(), uuid(1), about);
    let mut records = Records::new();
    record::apply(&mut records, &map.records());
    let mut stale = records.clone();

    let mut checker = Checker::default();
    let mut outcome = Outcome::default();
    let trace = std::env::var("SIM_TRACE").is_ok();

    for _ in 0..COMMANDS {
        let changes: Vec<Change> = (0..generator.rng.range(1, 4)).map(|_| generator.change(&map)).collect();
        // An entry of the log that is no command passes an epoch,
        let mut epoch = Epoch(map.epoch().0 + 1 + generator.rng.below(8) / 7);
        // or gives the votes to nodes, as no leader would: to any
        let voters: BTreeSet<NodeId> = map.nodes().keys().copied().filter(|_| generator.rng.chance(1, 3)).collect();
        if generator.rng.chance(1, 6) && !voters.is_empty() {
            let Applied { results, ops, groups } = map.voted(epoch, &voters);
            assert!(results.is_empty() && groups.is_empty() && map.voters().eq(voters.iter().copied()));
            record::apply(&mut records, &ops);
            epoch = Epoch(epoch.0 + 1);
        }

        checker.wish(&map, generator.wish(&map));
        let mut before = map.clone();
        let Applied { results, ops, groups } = map.apply_seen(epoch, &changes, |after, change, result| {
            if trace {
                eprintln!("{epoch:?} {change:?}: {result:?}");
            }
            if let Err(broken) = checker.change(&before, change, result, after) {
                panic!("{broken}\n  by {change:?}\n  from {before:#?}\n  to {after:#?}");
            }
            let kind = format!("{change:?}");
            let kind = kind.split([' ', '{']).next().unwrap_or_default();
            let (applied, refused) = outcome.changes.entry(kind.into()).or_default();
            *(if result.is_ok() { applied } else { refused }) += 1;
            before = after.clone();
        });
        assert_eq!(results.len(), changes.len());
        assert!(map.groups().iter().all(|(id, g)| g.epoch != epoch || groups.contains(id)), "a group is not listed");

        record::apply(&mut records, &ops);
        assert_eq!(Map::load(&records, epoch).as_ref(), Ok(&Some(before)), "the records give another map");

        if generator.rng.chance(1, 16) {
            let snapshot = wire::encode(&map, wire::VERSION);
            assert_eq!(wire::decode::<Map>(&snapshot, wire::VERSION).as_ref(), Ok(&map));
            record::apply(&mut stale, &map.replace());
            assert_eq!(stale, records, "a snapshot over an earlier map leaves other records");
        }
    }
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seeds() {
        crate::seeds(200, run);
    }

    #[test]
    fn a_seed_is_a_run() {
        assert_eq!(run(5), run(5));
        assert_ne!(run(5), run(6));
    }

    #[test]
    fn every_change_is_applied_and_refused() {
        let mut sum = Outcome::default();
        (0..20).for_each(|seed| sum += run(seed));
        assert_eq!(sum.changes.len(), 18, "{sum:?}");
        for (kind, (applied, refused)) in &sum.changes {
            let both = *applied > 0 && (*refused > 0 || kind == "NewLineage");
            assert!(both, "{kind}: {applied} applied, {refused} refused");
        }
    }
}
