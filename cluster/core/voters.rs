// SPDX-License-Identifier: GPL-2.0

//! Who votes in the authority (doc/cluster/protocol.md, 2.5). The leader
//! reads the answer off the map, and takes Raft there by one voter at a
//! time.
//!
//! The stores that count are those that are in, and one that is draining
//! for as long as it holds a replica or placement names it: a store votes
//! while it serves. One that is out has been given up on, and so has a
//! witness that is out. One that is down counts while it votes, and it
//! keeps its vote until it is out. With no vote it is given none: the table
//! is read without it, or the voters would wait for it halfway, at two.
//!
//! ```text
//! stores      voters
//! 1           that one
//! 2           both and the witness; with no witness, one of the two
//! 3 or 4      three of them
//! 5 and up    five of them, spread over racks
//! ```
//!
//! One of two is the leader, if it is one of them: a node that is cut off
//! from its only peer then goes on by itself or not at all, and nothing
//! else would hold with two votes.

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use crate::ids::NodeId;
use crate::map::{Kind, Map, Node, StoreState};

/// The voters that @map asks for, where @voters are the ones there are and
/// @leader leads. A node that is up is taken before one that is down, and a
/// voter before a node that would have to become one.
pub fn wanted(map: &Map, voters: &BTreeSet<NodeId>, leader: NodeId) -> BTreeSet<NodeId> {
    let of = |kind: Kind| map.nodes().iter().filter(move |(_, n)| n.kind == kind);
    let rank = |id: &NodeId, n: &Node| (!n.up, !voters.contains(id), *id);
    let counts = |id: &NodeId, n: &Node| (n.up || voters.contains(id)) && match n.state {
        StoreState::In       => true,
        StoreState::Draining => map.serves(*id),
        StoreState::Out      => false,
    };
    let mut stores: Vec<(&NodeId, &Node)> = of(Kind::Store).filter(|(id, n)| counts(id, n)).collect();
    stores.sort_by_key(|(id, n)| rank(id, n));
    let witness = of(Kind::Witness).filter(|(id, n)| counts(id, n)).min_by_key(|(id, n)| rank(id, n));

    let ids = |stores: &[(&NodeId, &Node)]| stores.iter().map(|(id, _)| **id).collect::<BTreeSet<NodeId>>();
    match (stores.len(), witness) {
        (0, _) => voters.clone(),
        (1, _) => ids(&stores),
        (2, Some((witness, _))) => ids(&stores).into_iter().chain([*witness]).collect(),
        (2, None) if ids(&stores).contains(&leader) => BTreeSet::from([leader]),
        (2, None) => ids(&stores[..1]),
        (n, _) => spread(&stores, if n < 5 { 3 } else { 5 }),
    }
}

/// A node that names no rack is in one of its own.
pub(crate) fn rack<'a>(id: &NodeId, n: &'a Node) -> (Option<&'a str>, Option<NodeId>) {
    match n.about.rack.as_str() {
        ""   => (None, Some(*id)),
        rack => (Some(rack), None),
    }
}

/// @count of @stores, which are in the order they are wanted in, from as
/// many racks as can be.
fn spread(stores: &[(&NodeId, &Node)], count: usize) -> BTreeSet<NodeId> {
    let mut taken = BTreeMap::new();
    let mut chosen = BTreeSet::new();
    while chosen.len() < count {
        let left = stores.iter().filter(|(id, _)| !chosen.contains(*id));
        // min_by_key() takes the first of equals, which is the most wanted.
        let Some((id, n)) = left.min_by_key(|(id, n)| taken.get(&rack(id, n)).copied().unwrap_or(0)) else { break };
        *taken.entry(rack(id, n)).or_insert(0) += 1;
        chosen.insert(**id);
    }
    chosen
}

/// The next set of voters on the way from @voters to @goal, if there is a
/// step to take now. A node is added before one is removed, and when it
/// @follows: holds the log, and answers, as the leader does. Of those to
/// remove, one that does not follow goes first and the leader last.
///
/// The step is an entry that the voters after it commit, and nothing is
/// committed after it until they have. So most of them follow: with a vote
/// taken from the wrong one of two nodes that do not, the nodes that are
/// left would wait for one that may never come back.
pub fn step(
    voters: &BTreeSet<NodeId>,
    goal: &BTreeSet<NodeId>,
    leader: NodeId,
    follows: impl Fn(NodeId) -> bool,
) -> Option<BTreeSet<NodeId>> {
    let mut next = voters.clone();
    if goal.difference(voters).next().is_some() {
        next.insert(*goal.difference(voters).find(|n| follows(**n))?);
    } else {
        next.remove(voters.difference(goal).min_by_key(|n| (follows(**n), **n == leader, **n))?);
    }
    (2 * next.iter().filter(|n| follows(**n)).count() > next.len()).then_some(next)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{Epoch, GroupId, PoolId, Uuid};
    use crate::map::{About, Apart, Change, Policy, Settings};
    use crate::object::HashKey;

    fn n(id: u32) -> NodeId {
        NodeId(id)
    }

    fn set(ids: &[u32]) -> BTreeSet<NodeId> {
        ids.iter().map(|id| n(*id)).collect()
    }

    struct Bench {
        map: Map,
    }

    impl Bench {
        /// Stores 1 to @stores, in and up, each in the rack of @racks that
        /// its number has.
        fn new(stores: u32, racks: &[&str]) -> Bench {
            let rack = |id: u32| racks.get(id as usize - 1).copied().unwrap_or("");
            let about = |id: u32| About { rack: rack(id).into(), ..About::default() };
            let map = Map::bootstrap(Uuid([9; 16]), 1, Settings::default(), Uuid([1; 16]), about(1));
            let mut b = Bench { map };
            for id in 2..=stores {
                b.change(Change::Join { uuid: Uuid([id as u8; 16]), kind: Kind::Store, about: about(id) });
            }
            for id in 1..=stores {
                b.change(Change::Up { node: n(id) });
            }
            b
        }

        fn change(&mut self, change: Change) {
            let epoch = Epoch(self.map.epoch().0 + 1);
            assert_eq!(self.map.apply(epoch, &[change]).results, [Ok(())]);
        }

        fn witness(&mut self) -> NodeId {
            let uuid = Uuid([100 + self.map.nodes().len() as u8; 16]);
            self.change(Change::Join { uuid, kind: Kind::Witness, about: About::default() });
            let id = self.map.node_of(uuid).unwrap();
            self.change(Change::Up { node: id });
            id
        }

        /// A pool of one group, with a copy on each of @stores.
        fn pool(&mut self, stores: &[u32]) {
            let policy = Policy { copies: stores.len() as u8, min: 1, apart: Apart::Host };
            let replicas = stores.iter().map(|id| (n(*id), 1)).collect();
            let groups = [(replicas, n(stores[0]))].into();
            self.change(Change::CreatePool { name: "pool".into(), key: HashKey([0; 16]), policy, groups });
        }

        fn down(&mut self, id: u32) {
            self.change(Change::Down { node: n(id), primaries: BTreeMap::new() });
        }

        fn wanted(&self, voters: &[u32], leader: u32) -> BTreeSet<NodeId> {
            wanted(&self.map, &set(voters), n(leader))
        }
    }

    #[test]
    fn the_table() {
        assert_eq!(Bench::new(1, &[]).wanted(&[1], 1), set(&[1]));
        assert_eq!(Bench::new(3, &[]).wanted(&[1], 1), set(&[1, 2, 3]));
        assert_eq!(Bench::new(4, &[]).wanted(&[1, 2, 3], 1), set(&[1, 2, 3]));
        assert_eq!(Bench::new(5, &[]).wanted(&[1, 2, 3], 1), set(&[1, 2, 3, 4, 5]));
        assert_eq!(Bench::new(7, &[]).wanted(&[1, 2, 3], 1).len(), 5);
    }

    #[test]
    fn two_stores_vote_with_a_witness_and_one_of_them_without() {
        let mut b = Bench::new(2, &[]);
        assert_eq!(b.wanted(&[1], 1), set(&[1]));
        assert_eq!(b.wanted(&[1, 2], 2), set(&[2]));
        let witness = b.witness();
        assert_eq!(b.wanted(&[1], 1), set(&[1, 2, witness.0]));
        // A witness that is down votes on, until it is given up on, and gets
        // no vote.
        b.down(witness.0);
        assert_eq!(b.wanted(&[1, 2, witness.0], 1), set(&[1, 2, witness.0]));
        assert_eq!(b.wanted(&[1], 1), set(&[1]));
        b.change(Change::State { node: witness, state: StoreState::Out });
        assert_eq!(b.wanted(&[1, 2, witness.0], 1), set(&[1]));

        // The witness votes with two stores, and with no other number of them.
        let mut b = Bench::new(3, &[]);
        b.witness();
        assert_eq!(b.wanted(&[1, 2, 4], 1), set(&[1, 2, 3]));
        let mut b = Bench::new(1, &[]);
        b.witness();
        assert_eq!(b.wanted(&[1], 1), set(&[1]));
    }

    #[test]
    fn one_of_two_is_the_leader_if_it_is_one_of_them() {
        // Store 3 drains and leads: of the two that stay, the one that votes already, then the lower.
        let mut b = Bench::new(3, &[]);
        b.change(Change::State { node: n(3), state: StoreState::Draining });
        assert_eq!(b.wanted(&[1, 2, 3], 3), set(&[1]));
        assert_eq!(b.wanted(&[2, 3], 3), set(&[2]));
        assert_eq!(b.wanted(&[1, 2, 3], 2), set(&[2]));
    }

    #[test]
    fn a_store_votes_while_it_serves() {
        let mut b = Bench::new(4, &[]);
        b.pool(&[2, 3]);
        b.change(Change::State { node: n(1), state: StoreState::Draining });
        assert_eq!(b.wanted(&[1, 2, 3], 1), set(&[2, 3, 4]));
        b.change(Change::State { node: n(2), state: StoreState::Draining });
        assert_eq!(b.wanted(&[2, 3, 4], 3), set(&[2, 3, 4]));
        b.down(2);
        b.change(Change::State { node: n(2), state: StoreState::Out });
        assert_eq!(b.wanted(&[2, 3, 4], 3), set(&[3]));
        // A store that placement names serves already.
        b.change(Change::State { node: n(1), state: StoreState::In });
        b.change(Change::State { node: n(4), state: StoreState::Draining });
        assert_eq!(b.wanted(&[3], 3), set(&[3]));
        let group = GroupId { pool: PoolId(1), index: 0 };
        b.change(Change::Target { group, target: [(n(4), 1)].into(), home: n(4) });
        assert_eq!(b.wanted(&[3], 3), set(&[1, 3, 4]));

        // The last store votes whatever its state, since somebody has to.
        let mut b = Bench::new(1, &[]);
        b.change(Change::State { node: n(1), state: StoreState::Draining });
        assert_eq!(b.wanted(&[1], 1), set(&[1]));
    }

    #[test]
    fn a_node_that_is_up_is_wanted_before_a_voter_that_is_down() {
        let mut b = Bench::new(4, &[]);
        assert_eq!(b.wanted(&[2, 3, 4], 2), set(&[2, 3, 4]));
        b.down(3);
        assert_eq!(b.wanted(&[2, 3, 4], 2), set(&[1, 2, 4]));
        // With nobody to take its place it stays.
        b.down(1);
        assert_eq!(b.wanted(&[2, 3, 4], 2), set(&[2, 3, 4]));
    }

    #[test]
    fn a_node_that_is_down_counts_while_it_votes() {
        let mut b = Bench::new(3, &[]);
        b.down(3);
        assert_eq!(b.wanted(&[1, 2, 3], 1), set(&[1, 2, 3]));
        // Without its vote these are two stores, which do not wait at two
        // votes for the third.
        assert_eq!(b.wanted(&[1], 1), set(&[1]));
        assert_eq!(b.wanted(&[1, 2], 2), set(&[2]));

        let mut b = Bench::new(5, &[]);
        b.down(5);
        assert_eq!(b.wanted(&[1, 2, 3], 1), set(&[1, 2, 3]));
        assert_eq!(b.wanted(&[1, 2, 3, 4], 1), set(&[1, 2, 3]));
        assert_eq!(b.wanted(&[1, 2, 3, 5], 1), set(&[1, 2, 3, 4, 5]));
    }

    #[test]
    fn five_voters_are_spread_over_racks() {
        let b = Bench::new(8, &["a", "a", "a", "a", "a", "b", "b", "c"]);
        assert_eq!(b.wanted(&[1, 2, 3, 4, 5], 1), set(&[1, 2, 6, 7, 8]));
        // Nodes that name no rack are each in one of their own.
        let b = Bench::new(6, &["a", "a", "a", "a"]);
        assert_eq!(b.wanted(&[1, 2, 3], 1), set(&[1, 2, 3, 5, 6]));
        let b = Bench::new(4, &["a", "a"]);
        assert_eq!(b.wanted(&[1, 2, 3], 1), set(&[1, 3, 4]));
    }

    /// A step where the nodes of @silent do not follow.
    fn take(voters: &[u32], goal: &[u32], leader: u32, silent: &[u32]) -> Option<BTreeSet<NodeId>> {
        let silent = set(silent);
        step(&set(voters), &set(goal), n(leader), |id| !silent.contains(&id))
    }

    #[test]
    fn a_step_adds_before_it_removes() {
        assert_eq!(take(&[1, 2, 3], &[1, 2, 3], 1, &[]), None);
        assert_eq!(take(&[1], &[1, 2, 3], 1, &[]), Some(set(&[1, 2])));
        assert_eq!(take(&[1, 2, 3], &[1, 2, 4], 1, &[]), Some(set(&[1, 2, 3, 4])));
        assert_eq!(take(&[1, 2, 3, 4], &[1, 2, 4], 1, &[]), Some(set(&[1, 2, 4])));

        // A node that does not follow is not added, and nothing is removed
        // while one is to be added.
        assert_eq!(take(&[1, 2, 3], &[1, 2, 4], 1, &[4]), None);
        assert_eq!(take(&[1], &[1, 2, 3], 1, &[2]), Some(set(&[1, 3])));

        // Of those to remove: one that does not follow first, and the leader
        // last.
        assert_eq!(take(&[1, 2, 3], &[3], 1, &[]), Some(set(&[1, 3])));
        assert_eq!(take(&[1, 2, 3], &[3], 2, &[]), Some(set(&[2, 3])));
        assert_eq!(take(&[1, 2, 3, 4], &[4], 1, &[3]), Some(set(&[1, 2, 4])));
    }

    #[test]
    fn a_step_leaves_voters_that_can_commit_it() {
        // Of three voters one is gone for good and one is away. To take the
        // vote of the one that is away would leave the leader waiting for
        // the one that is gone,
        assert_eq!(take(&[1, 2, 3], &[2], 2, &[1, 3]), None);
        // so it takes neither until one of them follows again.
        assert_eq!(take(&[1, 2, 3], &[2], 2, &[3]), Some(set(&[1, 2])));
        assert_eq!(take(&[1, 2], &[2], 2, &[]), Some(set(&[2])));

        // The only one that follows keeps its vote while the other does not,
        assert_eq!(take(&[1, 2, 3], &[1, 3], 1, &[3]), None);
        // and a vote more does not help voters that do not follow.
        assert_eq!(take(&[1, 2, 3], &[1, 2, 3, 4, 5], 1, &[2, 3]), None);
        assert_eq!(take(&[1, 2, 3], &[1, 2, 3, 4, 5], 1, &[3]), Some(set(&[1, 2, 3, 4])));
    }
}
