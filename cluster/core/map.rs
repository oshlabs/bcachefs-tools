// SPDX-License-Identifier: GPL-2.0

//! The cluster map (doc/cluster/architecture.md): the nodes, the pools, and
//! who holds each group of a pool. The authority's log is a list of commands,
//! and applying them in order gives every node the same map.
//!
//! A command is a list of changes. A change says what becomes what, and is
//! applied or refused by itself, by rules that read the map and nothing else.
//! Why a leader, a primary or an operator wanted it is not in the map, so
//! that it can be decided differently from one release to the next without
//! two nodes ever holding different maps.
//!
//! The rules are those of doc/cluster/protocol.md 2 and 3.5, as
//! cluster/spec/group.qnt checked them, and whatever is proposed they keep
//! I7, I10, I11 and I13. P2 they keep in part: that the primary before has
//! been seen at the epoch that released its group, the leader knows from
//! heartbeats and the map does not.

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::format;
use core::fmt;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use crate::ids::{Epoch, GroupId, Incarnation, NodeId, PoolId, Uuid};
use crate::object::HashKey;
use crate::record::{self, kind, RecordKey, RecordOp};
use crate::time::Duration;
use crate::wire::{self, DecodeError, Wire};
use crate::{wire_enum, wire_struct, wire_sum};

/// Which history of the map this is. A cluster has one, until an operator
/// promotes the second of two nodes without the first (protocol.md, 2.5):
/// that starts the next, and what the first node did alone is no part of it.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct Lineage {
    pub generation: u32,
    pub id:         u64,
}

/// What every node has to agree on (protocol.md, 9).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Settings {
    /// h and D of the leases (2.3),
    pub heartbeat: Duration,
    pub lease:     Duration,
    /// and rho, in parts of a million.
    pub rho:       u32,
    /// How long a store is down before it is out.
    pub down_out:  Duration,
}

impl Settings {
    /// W of L4. When this long has passed on the leader's clock since a
    /// heartbeat arrived, the lease that it gave has run out on the node's,
    /// at the worst rates of both; a heartbeat's time more is the margin.
    pub fn wait(&self) -> Duration {
        const ONE: u64 = 1_000_000;
        self.lease.scale_up(ONE + self.rho as u64, ONE - self.rho as u64) + self.heartbeat
    }
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            heartbeat: Duration::from_secs(1),
            lease:     Duration::from_secs(4),
            rho:       50_000,
            down_out:  Duration::from_secs(600),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Store,
    /// Holds the map and votes, and holds no group (protocol.md, 2.5).
    Witness,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum StoreState {
    In,
    /// The operator wants it empty: placement moves its replicas elsewhere.
    Draining,
    /// Down, and given up on: placement makes its replicas again elsewhere,
    /// and the node does not count where the voters are chosen. It is in
    /// when the node is up again.
    Out,
}

/// What a node says of itself.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct About {
    pub name:       String,
    pub rack:       String,
    pub addrs:      Vec<String>,
    /// Of its store, in bytes.
    pub capacity:   u64,
    /// The copies of an extent that its store can keep apart, on devices of
    /// its own.
    pub max_copies: u8,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Node {
    /// Of its instance. A node that asks to join twice is known by it.
    pub uuid:        Uuid,
    pub kind:        Kind,
    pub about:       About,
    /// The start of its daemon that is registered, as the node counts them,
    /// and the number that start drew: two daemons that count alike are two,
    /// on a disk and on a copy of it.
    pub incarnation: Incarnation,
    pub nonce:       u64,
    /// It may hold a lease (protocol.md, 2.3).
    pub up:          bool,
    pub state:       StoreState,
    /// It has a vote in the authority (2.5), by an entry of the log that
    /// the leader made of this map (voters.rs).
    pub votes:       bool,
}

impl Node {
    fn new(uuid: Uuid, kind: Kind, about: About) -> Node {
        let (incarnation, state) = (Incarnation(0), StoreState::Out);
        Node { uuid, kind, about, incarnation, nonce: 0, up: false, state, votes: false }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Apart {
    Disk,
    Host,
    Rack,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Policy {
    pub copies: u8,
    /// A group commits with no fewer members in sync, each a store, and the
    /// map leaves it no fewer (protocol.md, 3.5).
    pub min:    u8,
    pub apart:  Apart,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Pool {
    pub name:   String,
    /// A power of two.
    pub groups: u32,
    /// Of the hash that places its objects.
    pub key:    HashKey,
    pub policy: Policy,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Role {
    InSync,
    Learner,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Replica {
    pub role:   Role,
    /// The copies it keeps, on devices of its own.
    pub copies: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Named {
    pub node:        NodeId,
    pub incarnation: Incarnation,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Group {
    /// The map's epoch when its primary or its replicas last changed.
    pub epoch:    Epoch,
    pub replicas: BTreeMap<NodeId, Replica>,
    /// The node last named primary, in its incarnation of then,
    pub named:    Named,
    /// and the epoch that took the group from it, if one has.
    pub released: Option<Epoch>,
    /// Where placement is taking the group: the stores, and the copies each
    /// is to keep,
    pub target:   BTreeMap<NodeId, u8>,
    /// and the one of them that is to lead it.
    pub home:     NodeId,
}

impl Group {
    pub fn primary(&self) -> Option<NodeId> {
        self.released.is_none().then_some(self.named.node)
    }

    pub fn in_sync(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.replicas.iter().filter(|(_, r)| r.role == Role::InSync).map(|(n, _)| *n)
    }

    pub fn is_in_sync(&self, n: NodeId) -> bool {
        self.replicas.get(&n).is_some_and(|r| r.role == Role::InSync)
    }

    /// The copies that its in-sync replicas keep on stores that are up: those
    /// that placement counts (I11).
    pub fn copies(&self, nodes: &BTreeMap<NodeId, Node>) -> u32 {
        let counts = |(n, r): &(&NodeId, &Replica)| r.role == Role::InSync && nodes.get(n).is_some_and(|n| n.up);
        self.replicas.iter().filter(counts).map(|(_, r)| r.copies as u32).sum()
    }

    /// The members that the group is left to commit with when @node is one no
    /// more: those in sync on stores that are up (3.5).
    pub fn without(&self, nodes: &BTreeMap<NodeId, Node>, node: NodeId) -> usize {
        self.in_sync().filter(|n| *n != node && nodes.get(n).is_some_and(|n| n.up)).count()
    }

    /// Who is to lead the group before whom, the lower the sooner: its
    /// home, then the others that the target keeps, then the rest (5).
    pub fn rank(&self, node: NodeId) -> u8 {
        if node == self.home {
            0
        } else if self.target.contains_key(&node) {
            1
        } else {
            2
        }
    }

    /// Whether the group is where placement is taking it.
    pub fn placed(&self) -> bool {
        let there = |(n, copies): (&NodeId, &u8)| {
            self.replicas.get(n) == Some(&Replica { role: Role::InSync, copies: *copies })
        };
        self.replicas.len() == self.target.len() && self.target.iter().all(there)
    }

    /// @want as the primary, if it is in sync and up.
    fn pick(&self, nodes: &BTreeMap<NodeId, Node>, want: Option<&NodeId>) -> Option<Named> {
        let node = *want.filter(|n| self.is_in_sync(**n))?;
        Some(Named { node, incarnation: nodes.get(&node).filter(|n| n.up)?.incarnation })
    }

    /// The group goes to @to, or to nobody yet.
    fn hand(&mut self, epoch: Epoch, to: Option<Named>) {
        self.epoch = epoch;
        match to {
            Some(named) => {
                self.named = named;
                self.released = None;
            }
            None => self.released = Some(epoch),
        }
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Change {
    /// A node new to the cluster gets the next number. It starts down and
    /// out.
    Join { uuid: Uuid, kind: Kind, about: About },
    /// A node has started (2.4), by its own count for the @incarnation'th
    /// time. What ran before is fenced, and each group the node was primary
    /// of goes to the node that @primaries names for it, itself or another,
    /// if that is in sync and up, and to nobody yet if not.
    Register { node: NodeId, incarnation: Incarnation, nonce: u64, primaries: BTreeMap<GroupId, NodeId> },
    /// A node's lease has run out (2.3). It stays in the in-sync sets: a
    /// member is taken out by Shrink, on the word of the group's primary. A
    /// group it was primary of goes on as for Register, and every group it
    /// holds a replica of gets a new epoch, so that what was proposed while
    /// it was up lapses (3.5).
    Down { node: NodeId, primaries: BTreeMap<GroupId, NodeId> },
    /// A node that was out is in again.
    Up { node: NodeId },
    /// Out is for a node that is down, and draining for a store.
    State { node: NodeId, state: StoreState },
    Describe { node: NodeId, about: About },
    /// Of a node that is down, holds no replica, is in no target and has no
    /// vote (2.4): the voters that are left could not do without it. Its
    /// number is not given again.
    Remove { node: NodeId },

    /// A pool, and for each of its groups the replicas with the copies each
    /// keeps, and the primary. All are in sync: there is nothing to fill.
    /// Whoever proposes the pool draws its key.
    CreatePool { name: String, key: HashKey, policy: Policy, groups: Vec<(BTreeMap<NodeId, u8>, NodeId)> },
    /// What a pool keeps from here on: placement takes its groups there (5).
    /// With another minimum each of them begins a new epoch, since a primary
    /// goes by the minimum of the epoch that it leads (3.5).
    SetPolicy { pool: PoolId, policy: Policy },

    // A change to a group names the epoch of the group that it was computed
    // against, and is refused if the group has changed since (2.2), also by
    // a change before it in its command.

    /// An in-sync member becomes a learner (3.5): not the primary, and not
    /// the last.
    Shrink { group: GroupId, epoch: Epoch, node: NodeId },
    /// A learner becomes an in-sync member (3.5), while it is up and the
    /// group has the primary that vouched for it.
    Promote { group: GroupId, epoch: Epoch, node: NodeId },
    /// From here on the group has no primary (P2).
    Release { group: GroupId, epoch: Epoch },
    /// An in-sync member that is up becomes the primary of a group that has
    /// none. The leader proposes it when the primary before is fenced (P2).
    Name { group: GroupId, epoch: Epoch, node: NodeId },
    /// Placement's steps (5). One that takes copies away leaves the group
    /// the copies that its pool wants, in sync on stores that are up.
    AddLearner { group: GroupId, epoch: Epoch, node: NodeId, copies: u8 },
    RemoveReplica { group: GroupId, epoch: Epoch, node: NodeId },
    /// More when the store has made them, fewer when placement has them
    /// elsewhere.
    SetCopies { group: GroupId, epoch: Epoch, node: NodeId, copies: u8 },
    /// Where placement is taking the group, and the store there that is to
    /// lead it. The members of the group act on both, so what they asked
    /// for before lapses with the epoch (I10).
    Target { group: GroupId, target: BTreeMap<NodeId, u8>, home: NodeId },

    /// The next lineage, with the id given.
    NewLineage { id: u64 },
}

macro_rules! refused {
    ($($variant:ident = $tag:literal, $why:literal;)*) => {
        /// Why a change was not applied.
        #[derive(Clone, Copy, PartialEq, Eq, Debug)]
        pub enum Refused {
            $($variant,)*
        }

        wire_enum!(Refused { $($variant = $tag),* });

        impl fmt::Display for Refused {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(match self {
                    $(Refused::$variant => $why,)*
                })
            }
        }
    };
}

refused! {
    Stale         = 1,  "the group has changed since the epoch that the change names";
    Done          = 2,  "the map is as the change would make it";
    NoNode        = 3,  "there is no such node";
    NoGroup       = 4,  "there is no such group";
    NodeIds       = 5,  "the numbers for nodes have run out";
    PoolIds       = 6,  "the numbers for pools have run out";
    EarlierStart  = 7,  "the node has registered a later start, or this one from another daemon";
    Witness       = 8,  "a witness has no store, and holds no group";
    StoreUp       = 9,  "the store is up: it is drained, not put out";
    NodeUp        = 10, "the node is up";
    HoldsReplica  = 11, "the node holds a replica";
    Placed        = 12, "placement names the node";
    PoolName      = 13, "a pool has that name";
    PoolGroups    = 14, "a pool has a power of two of groups, and 65536 at most";
    PoolMin       = 15, "a pool needs a copy in sync, and no more than it keeps";
    NewPrimary    = 16, "the primary of a new group is a replica of it";
    NewReplicas   = 17, "the replicas of a new group are stores that are up";
    NoCopy        = 18, "a replica keeps a copy";
    NotInSync     = 19, "the node is not in sync";
    Primary       = 20, "the node is the group's primary";
    BelowMinimum  = 21, "a group would have fewer members in sync and up than its pool's minimum";
    NotLearner    = 22, "the node is not a learner of the group";
    LearnerDown   = 23, "the learner is down";
    NoPrimary     = 24, "the group has no primary";
    HasPrimary    = 25, "the group has a primary: it is released first";
    TooMany       = 26, "the group has a replica more than its pool wants already";
    NoReplica     = 27, "the node holds no replica of the group";
    Fewer         = 28, "the group would have fewer copies in sync than its pool wants";
    TooManyCopies = 29, "the store cannot keep that many copies apart";
    NoTarget      = 30, "a target names a store";
    Leaders       = 31, "the request has a change that only the leader makes";
    Votes         = 32, "the node has a vote: the leader takes it once the node is out, or drained";
    MemberDown    = 33, "the member is down";
    NoPool        = 34, "there is no such pool";
    NoHome        = 35, "the store that is to lead a group is one of its target";
}

pub struct Applied {
    /// Of each change, in order.
    pub results: Vec<Result<(), Refused>>,
    /// The groups that changed, and the records that did.
    pub groups:  BTreeSet<GroupId>,
    pub ops:     Vec<RecordOp>,
}

pub const MAX_GROUPS: usize = 1 << 16;

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Map {
    cluster:   Uuid,
    lineage:   Lineage,
    epoch:     Epoch,
    settings:  Settings,
    next_node: u32,
    next_pool: u32,
    nodes:     BTreeMap<NodeId, Node>,
    pools:     BTreeMap<PoolId, Pool>,
    groups:    BTreeMap<GroupId, Group>,
}

/// The part of the map that has one record. The epoch is not in it: how far
/// the log is applied is Raft's to record, with every entry.
struct Header {
    cluster:   Uuid,
    lineage:   Lineage,
    settings:  Settings,
    next_node: u32,
    next_pool: u32,
}

#[derive(Default)]
struct Touched {
    header: bool,
    nodes:  BTreeSet<NodeId>,
    pools:  BTreeSet<PoolId>,
    groups: BTreeSet<GroupId>,
}

const HEADER: RecordKey = RecordKey::new(kind::MAP, 0, 0);

const fn node_key(id: NodeId) -> RecordKey {
    RecordKey::new(kind::MAP_NODE, id.0 as u64, 0)
}

const fn pool_key(id: PoolId) -> RecordKey {
    RecordKey::new(kind::MAP_POOL, id.0 as u64, 0)
}

const fn group_key(id: GroupId) -> RecordKey {
    RecordKey::new(kind::MAP_GROUP, id.pool.0 as u64, id.index as u64)
}

/// The group, for a change that was computed against it as it is. A group
/// that the command at @now has changed already is not as anyone has seen it.
fn at<'a>(
    groups: &'a mut BTreeMap<GroupId, Group>,
    id: &GroupId,
    epoch: &Epoch,
    now: Epoch,
) -> Result<&'a mut Group, Refused> {
    let g = groups.get_mut(id).ok_or(Refused::NoGroup)?;
    if g.epoch == *epoch && g.epoch != now { Ok(g) } else { Err(Refused::Stale) }
}

impl Map {
    /// The map of a new cluster: its first node, a store.
    pub fn bootstrap(cluster: Uuid, lineage: u64, settings: Settings, uuid: Uuid, about: About) -> Map {
        Map {
            cluster,
            lineage: Lineage { generation: 0, id: lineage },
            epoch: Epoch(0),
            settings,
            next_node: 2,
            next_pool: 1,
            nodes: BTreeMap::from([(NodeId(1), Node { votes: true, ..Node::new(uuid, Kind::Store, about) })]),
            pools: BTreeMap::new(),
            groups: BTreeMap::new(),
        }
    }

    pub fn cluster(&self) -> Uuid {
        self.cluster
    }

    pub fn lineage(&self) -> Lineage {
        self.lineage
    }

    pub fn epoch(&self) -> Epoch {
        self.epoch
    }

    pub fn settings(&self) -> &Settings {
        &self.settings
    }

    pub fn nodes(&self) -> &BTreeMap<NodeId, Node> {
        &self.nodes
    }

    pub fn pools(&self) -> &BTreeMap<PoolId, Pool> {
        &self.pools
    }

    pub fn groups(&self) -> &BTreeMap<GroupId, Group> {
        &self.groups
    }

    pub fn voters(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.nodes.iter().filter(|(_, n)| n.votes).map(|(id, _)| *id)
    }

    pub fn node_of(&self, uuid: Uuid) -> Option<NodeId> {
        self.nodes.iter().find(|(_, n)| n.uuid == uuid).map(|(id, _)| *id)
    }

    /// Whether @node holds a replica of a group, or placement means it to.
    pub fn serves(&self, node: NodeId) -> bool {
        self.groups.values().any(|g| g.replicas.contains_key(&node) || g.target.contains_key(&node))
    }

    /// P2 as far as the map shows it: the node that last had @g cannot act
    /// for it any more, because it is down, has started again, or is gone.
    pub fn fenced(&self, g: &Group) -> bool {
        self.nodes.get(&g.named.node).is_none_or(|n| !n.up || n.incarnation > g.named.incarnation)
    }

    /// The map after the entry at @epoch of the authority's log. An entry
    /// that is no command has no changes.
    pub fn apply(&mut self, epoch: Epoch, changes: &[Change]) -> Applied {
        self.apply_seen(epoch, changes, |_, _, _| ())
    }

    /// The entry at @epoch gives the votes to @voters.
    pub fn voted(&mut self, epoch: Epoch, voters: &BTreeSet<NodeId>) -> Applied {
        assert!(epoch > self.epoch, "the map is at {:?} and is handed {epoch:?}", self.epoch);
        self.epoch = epoch;
        debug_assert!(voters.iter().all(|v| self.nodes.contains_key(v)), "a vote for a node that the map has not");

        let mut touched = Touched::default();
        for (id, n) in self.nodes.iter_mut().filter(|(id, n)| n.votes != voters.contains(id)) {
            n.votes = !n.votes;
            touched.nodes.insert(*id);
        }
        debug_assert_eq!(self.check(), Ok(()));
        Applied { results: Vec::new(), ops: self.ops(&touched), groups: touched.groups }
    }

    /// As apply(), with a look at the map after each change: a checker's.
    pub fn apply_seen(
        &mut self,
        epoch: Epoch,
        changes: &[Change],
        mut seen: impl FnMut(&Map, &Change, &Result<(), Refused>),
    ) -> Applied {
        assert!(epoch > self.epoch, "the map is at {:?} and is handed {epoch:?}", self.epoch);
        self.epoch = epoch;

        let mut touched = Touched::default();
        let mut results = Vec::with_capacity(changes.len());
        for change in changes {
            let result = self.change(change, &mut touched);
            seen(self, change, &result);
            results.push(result);
        }
        debug_assert_eq!(self.check(), Ok(()));
        Applied { results, ops: self.ops(&touched), groups: touched.groups }
    }

    fn change(&mut self, change: &Change, touched: &mut Touched) -> Result<(), Refused> {
        let now = self.epoch;
        match change {
            Change::Join { uuid, kind, about } => {
                if self.node_of(*uuid).is_some() {
                    return Err(Refused::Done);
                }
                let id = NodeId(self.next_node);
                self.next_node = id.0.checked_add(1).ok_or(Refused::NodeIds)?;
                self.nodes.insert(id, Node::new(*uuid, *kind, about.clone()));
                touched.header = true;
                touched.nodes.insert(id);
            }
            Change::Register { node, incarnation, nonce, primaries } => {
                let n = self.nodes.get_mut(node).ok_or(Refused::NoNode)?;
                if (*incarnation, *nonce) == (n.incarnation, n.nonce) {
                    return Err(Refused::Done);
                }
                if *incarnation <= n.incarnation {
                    return Err(Refused::EarlierStart);
                }
                n.incarnation = *incarnation;
                n.nonce = *nonce;
                touched.nodes.insert(*node);

                for (id, g) in self.groups.iter_mut().filter(|(_, g)| g.primary() == Some(*node)) {
                    let to = g.pick(&self.nodes, primaries.get(id));
                    g.hand(now, to);
                    touched.groups.insert(*id);
                }
            }
            Change::Down { node, primaries } => {
                let n = self.nodes.get_mut(node).ok_or(Refused::NoNode)?;
                if !n.up {
                    return Err(Refused::Done);
                }
                n.up = false;
                touched.nodes.insert(*node);

                for (id, g) in self.groups.iter_mut().filter(|(_, g)| g.replicas.contains_key(node)) {
                    g.epoch = now;
                    if g.primary() == Some(*node) {
                        let to = g.pick(&self.nodes, primaries.get(id));
                        g.hand(now, to);
                    }
                    touched.groups.insert(*id);
                }
            }
            Change::Up { node } => {
                let n = self.nodes.get_mut(node).ok_or(Refused::NoNode)?;
                if n.up {
                    return Err(Refused::Done);
                }
                n.up = true;
                if n.state == StoreState::Out {
                    n.state = StoreState::In;
                }
                touched.nodes.insert(*node);
            }
            Change::State { node, state } => {
                let n = self.nodes.get_mut(node).ok_or(Refused::NoNode)?;
                if n.kind == Kind::Witness && *state == StoreState::Draining {
                    return Err(Refused::Witness);
                }
                if n.state == *state {
                    return Err(Refused::Done);
                }
                if *state == StoreState::Out && n.up {
                    return Err(match n.kind {
                        Kind::Store   => Refused::StoreUp,
                        Kind::Witness => Refused::NodeUp,
                    });
                }
                n.state = *state;
                touched.nodes.insert(*node);
            }
            Change::Describe { node, about } => {
                let n = self.nodes.get_mut(node).ok_or(Refused::NoNode)?;
                if n.about == *about {
                    return Err(Refused::Done);
                }
                n.about = about.clone();
                touched.nodes.insert(*node);

                // 5: the map counts no copy that a store has no disk for
                let disks = about.max_copies.max(1);
                for (id, g) in &mut self.groups {
                    let held = g.replicas.get_mut(node).map(|r| &mut r.copies);
                    let mut fewer = false;
                    for copies in held.into_iter().chain(g.target.get_mut(node)).filter(|copies| **copies > disks) {
                        *copies = disks;
                        fewer = true;
                    }
                    if fewer {
                        g.epoch = now;
                        touched.groups.insert(*id);
                    }
                }
            }
            Change::Remove { node } => {
                let n = self.nodes.get(node).ok_or(Refused::NoNode)?;
                if n.up {
                    return Err(Refused::NodeUp);
                }
                if n.votes {
                    return Err(Refused::Votes);
                }
                if self.groups.values().any(|g| g.replicas.contains_key(node)) {
                    return Err(Refused::HoldsReplica);
                }
                if self.groups.values().any(|g| g.target.contains_key(node)) {
                    return Err(Refused::Placed);
                }
                self.nodes.remove(node);
                touched.nodes.insert(*node);
            }

            Change::CreatePool { name, key, policy, groups } => {
                if self.pools.values().any(|p| p.name == *name) {
                    return Err(Refused::PoolName);
                }
                if !groups.len().is_power_of_two() || groups.len() > MAX_GROUPS {
                    return Err(Refused::PoolGroups);
                }
                if policy.min == 0 || policy.min > policy.copies {
                    return Err(Refused::PoolMin);
                }
                let store = |n: &NodeId| self.nodes.get(n).is_some_and(|n| n.kind == Kind::Store && n.up);
                for (replicas, primary) in groups {
                    if !replicas.contains_key(primary) {
                        return Err(Refused::NewPrimary);
                    }
                    if replicas.values().any(|copies| *copies == 0) {
                        return Err(Refused::NoCopy);
                    }
                    if !replicas.keys().all(store) {
                        return Err(Refused::NewReplicas);
                    }
                    if replicas.iter().any(|(n, copies)| *copies > self.nodes[n].about.max_copies.max(1)) {
                        return Err(Refused::TooManyCopies);
                    }
                    if replicas.len() < policy.min as usize {
                        return Err(Refused::BelowMinimum);
                    }
                }

                let pool = PoolId(self.next_pool);
                self.next_pool = pool.0.checked_add(1).ok_or(Refused::PoolIds)?;
                let made = Pool { name: name.clone(), groups: groups.len() as u32, key: *key, policy: *policy };
                self.pools.insert(pool, made);
                touched.header = true;
                touched.pools.insert(pool);

                for (index, (replicas, primary)) in groups.iter().enumerate() {
                    let id = GroupId { pool, index: index as u32 };
                    let in_sync = |(n, copies): (&NodeId, &u8)| (*n, Replica { role: Role::InSync, copies: *copies });
                    let group = Group {
                        epoch:    now,
                        replicas: replicas.iter().map(in_sync).collect(),
                        named:    Named { node: *primary, incarnation: self.nodes[primary].incarnation },
                        released: None,
                        target:   replicas.clone(),
                        home:     *primary,
                    };
                    self.groups.insert(id, group);
                    touched.groups.insert(id);
                }
            }

            Change::SetPolicy { pool, policy } => {
                let p = self.pools.get_mut(pool).ok_or(Refused::NoPool)?;
                if policy.min == 0 || policy.min > policy.copies {
                    return Err(Refused::PoolMin);
                }
                if p.policy == *policy {
                    return Err(Refused::Done);
                }
                let groups = GroupId { pool: *pool, index: 0 }..=GroupId { pool: *pool, index: u32::MAX };
                let live = |g: &Group| g.in_sync().filter(|n| self.nodes[n].up).count();
                let short = |(_, g): (&GroupId, &Group)| live(g) < policy.min as usize;
                if policy.min > p.policy.min && self.groups.range(groups.clone()).any(short) {
                    return Err(Refused::BelowMinimum);
                }
                if p.policy.min != policy.min {
                    for (id, g) in self.groups.range_mut(groups) {
                        g.epoch = now;
                        touched.groups.insert(*id);
                    }
                }
                p.policy = *policy;
                touched.pools.insert(*pool);
            }

            Change::Shrink { group, epoch, node } => {
                let g = at(&mut self.groups, group, epoch, now)?;
                if !g.is_in_sync(*node) {
                    return Err(Refused::NotInSync);
                }
                if g.primary() == Some(*node) {
                    return Err(Refused::Primary);
                }
                // A member that is out has to be filled and promoted before it counts again, and until
                // then the map does not know that it holds what was acknowledged. That is worth it only
                // for a group that commits without it (3.5). The last member stays by this too: no pool
                // asks for none.
                if g.without(&self.nodes, *node) < self.pools[&group.pool].policy.min as usize {
                    return Err(Refused::BelowMinimum);
                }
                g.replicas.insert(*node, Replica { role: Role::Learner, ..g.replicas[node] });
                g.epoch = now;
                touched.groups.insert(*group);
            }
            Change::Promote { group, epoch, node } => {
                let g = at(&mut self.groups, group, epoch, now)?;
                if g.replicas.get(node).map(|r| r.role) != Some(Role::Learner) {
                    return Err(Refused::NotLearner);
                }
                if !self.nodes.get(node).is_some_and(|n| n.up) {
                    return Err(Refused::LearnerDown);
                }
                if g.primary().is_none() {
                    return Err(Refused::NoPrimary);
                }
                g.replicas.insert(*node, Replica { role: Role::InSync, ..g.replicas[node] });
                g.epoch = now;
                touched.groups.insert(*group);
            }
            Change::Release { group, epoch } => {
                let g = at(&mut self.groups, group, epoch, now)?;
                if g.released.is_some() {
                    return Err(Refused::Done);
                }
                g.hand(now, None);
                touched.groups.insert(*group);
            }
            Change::Name { group, epoch, node } => {
                let g = at(&mut self.groups, group, epoch, now)?;
                if g.released.is_none() {
                    return Err(Refused::HasPrimary);
                }
                if !g.is_in_sync(*node) {
                    return Err(Refused::NotInSync);
                }
                let to = g.pick(&self.nodes, Some(node)).ok_or(Refused::MemberDown)?;
                g.hand(now, Some(to));
                touched.groups.insert(*group);
            }
            Change::AddLearner { group, epoch, node, copies } => {
                let g = at(&mut self.groups, group, epoch, now)?;
                if self.nodes.get(node).ok_or(Refused::NoNode)?.kind != Kind::Store {
                    return Err(Refused::Witness);
                }
                if g.replicas.contains_key(node) {
                    return Err(Refused::Done);
                }
                if *copies == 0 {
                    return Err(Refused::NoCopy);
                }
                if *copies > self.nodes[node].about.max_copies.max(1) {
                    return Err(Refused::TooManyCopies);
                }
                if g.replicas.len() > self.pools[&group.pool].policy.copies as usize {
                    return Err(Refused::TooMany);
                }
                g.replicas.insert(*node, Replica { role: Role::Learner, copies: *copies });
                g.epoch = now;
                touched.groups.insert(*group);
            }
            Change::RemoveReplica { group, epoch, node } => {
                let g = at(&mut self.groups, group, epoch, now)?;
                let r = *g.replicas.get(node).ok_or(Refused::NoReplica)?;
                if g.primary() == Some(*node) {
                    return Err(Refused::Primary);
                }
                // The last member stays by this too: a pool wants a copy.
                let wanted = self.pools[&group.pool].policy.copies as u32;
                let gives = if self.nodes[node].up { r.copies as u32 } else { 0 };
                if r.role == Role::InSync && g.copies(&self.nodes) < wanted + gives {
                    return Err(Refused::Fewer);
                }
                // The copies may be on fewer stores than the group needs to commit (3.5)
                let policy = self.pools[&group.pool].policy;
                if r.role == Role::InSync && g.without(&self.nodes, *node) < policy.min as usize {
                    return Err(Refused::BelowMinimum);
                }
                g.replicas.remove(node);
                g.epoch = now;
                touched.groups.insert(*group);
            }
            Change::SetCopies { group, epoch, node, copies } => {
                let g = at(&mut self.groups, group, epoch, now)?;
                let kept = g.copies(&self.nodes);
                let r = g.replicas.get_mut(node).ok_or(Refused::NoReplica)?;
                if *copies == 0 {
                    return Err(Refused::NoCopy);
                }
                if *copies > r.copies {
                    if *copies > self.nodes[node].about.max_copies {
                        return Err(Refused::TooManyCopies);
                    }
                } else if *copies == r.copies {
                    return Err(Refused::Done);
                } else if r.role == Role::InSync {
                    let gives = if self.nodes[node].up { (r.copies - *copies) as u32 } else { 0 };
                    if kept < self.pools[&group.pool].policy.copies as u32 + gives {
                        return Err(Refused::Fewer);
                    }
                }
                r.copies = *copies;
                g.epoch = now;
                touched.groups.insert(*group);
            }
            Change::Target { group, target, home } => {
                let g = self.groups.get_mut(group).ok_or(Refused::NoGroup)?;
                if target.is_empty() {
                    return Err(Refused::NoTarget);
                }
                if target.values().any(|copies| *copies == 0) {
                    return Err(Refused::NoCopy);
                }
                if !target.keys().all(|n| self.nodes.get(n).is_some_and(|n| n.kind == Kind::Store)) {
                    return Err(Refused::NoNode);
                }
                if target.iter().any(|(n, copies)| *copies > self.nodes[n].about.max_copies.max(1)) {
                    return Err(Refused::TooManyCopies);
                }
                if !target.contains_key(home) {
                    return Err(Refused::NoHome);
                }
                if g.target == *target && g.home == *home {
                    return Err(Refused::Done);
                }
                g.target = target.clone();
                g.home = *home;
                g.epoch = now;
                touched.groups.insert(*group);
            }

            Change::NewLineage { id } => {
                self.lineage = Lineage { generation: self.lineage.generation + 1, id: *id };
                touched.header = true;
            }
        }
        Ok(())
    }

    /// What holds of every map, whatever was proposed: I7, I13, and that
    /// what is named is there. An Err says what does not hold, and means a
    /// bug, or records that were damaged.
    pub fn check(&self) -> Result<(), String> {
        macro_rules! ensure {
            ($ok:expr, $($what:tt)*) => {
                if !$ok {
                    return Err(format!($($what)*));
                }
            };
        }

        let s = &self.settings;
        ensure!(
            s.rho < 500_000 && s.heartbeat > Duration::ZERO && s.lease > s.heartbeat,
            "{s:?} are no settings to hold a lease by"
        );
        let uuids: BTreeSet<Uuid> = self.nodes.values().map(|n| n.uuid).collect();
        ensure!(uuids.len() == self.nodes.len(), "two nodes of one uuid");
        for (id, n) in &self.nodes {
            ensure!(id.0 < self.next_node, "{id:?} has a number that was not given yet");
            ensure!(!(n.up && n.state == StoreState::Out), "{id:?} is up and out");
            ensure!(!(n.kind == Kind::Witness && n.state == StoreState::Draining), "{id:?} is a witness and drains");
        }
        ensure!(self.voters().next().is_some(), "no node has a vote");

        let names: BTreeSet<&str> = self.pools.values().map(|p| p.name.as_str()).collect();
        ensure!(names.len() == self.pools.len(), "two pools of one name");
        for (id, p) in &self.pools {
            ensure!(id.0 < self.next_pool, "{id:?} has a number that was not given yet");
            ensure!(p.groups.is_power_of_two(), "{id:?} has {} groups", p.groups);
            ensure!(p.policy.min > 0 && p.policy.min <= p.policy.copies, "{id:?} needs {:?}", p.policy);
            let (first, last) = (GroupId { pool: *id, index: 0 }, GroupId { pool: *id, index: u32::MAX });
            let held = self.groups.range(first..=last).count();
            ensure!(held == p.groups as usize, "{id:?} has {held} groups of {}", p.groups);
        }

        for (id, g) in &self.groups {
            let Some(pool) = self.pools.get(&id.pool) else { return Err(format!("{id:?} is of no pool")) };
            ensure!(id.index < pool.groups, "{id:?} is beyond its pool's {} groups", pool.groups);
            ensure!(g.epoch <= self.epoch, "{id:?} is at {:?}, after the map's {:?}", g.epoch, self.epoch);
            ensure!(g.released.is_none_or(|e| e <= g.epoch), "{id:?} was released after its last change");

            let disks = |n: &NodeId| self.nodes.get(n).filter(|n| n.kind == Kind::Store).map(|n| n.about.max_copies.max(1));
            for (n, r) in &g.replicas {
                let fits = disks(n).is_some_and(|disks| (1..=disks).contains(&r.copies));
                ensure!(fits, "{id:?}: {n:?} is no store, or keeps {} copies", r.copies);
            }
            for (n, copies) in &g.target {
                let fits = disks(n).is_some_and(|disks| (1..=disks).contains(copies));
                ensure!(fits, "{id:?}: its target {n:?} is no store, or is to keep {copies} copies");
            }
            ensure!(g.target.contains_key(&g.home), "{id:?}: {:?} is to lead it, and is not of its target", g.home);

            let in_sync = g.in_sync().count();
            ensure!(in_sync >= pool.policy.min as usize, "{id:?} has {in_sync} in sync, of a minimum of {}", pool.policy.min);
            if let Some(p) = g.primary() {
                ensure!(g.is_in_sync(p), "{id:?}: its primary {p:?} is not in sync");
                let current = self.nodes.get(&p).is_some_and(|n| n.incarnation == g.named.incarnation);
                ensure!(current, "{id:?}: its primary {p:?} was named in another incarnation");
                ensure!(self.nodes.get(&p).is_some_and(|n| n.up), "{id:?}: its primary {p:?} is down");
            }
        }
        Ok(())
    }

    fn header(&self) -> Header {
        Header {
            cluster:   self.cluster,
            lineage:   self.lineage,
            settings:  self.settings,
            next_node: self.next_node,
            next_pool: self.next_pool,
        }
    }

    fn ops(&self, touched: &Touched) -> Vec<RecordOp> {
        fn op<T: Wire>(key: RecordKey, v: Option<&T>) -> RecordOp {
            v.map_or(RecordOp::Delete(key), |v| record::put(key, v))
        }

        let mut ops = Vec::new();
        if touched.header {
            ops.push(record::put(HEADER, &self.header()));
        }
        ops.extend(touched.nodes.iter().map(|id| op(node_key(*id), self.nodes.get(id))));
        ops.extend(touched.pools.iter().map(|id| op(pool_key(*id), self.pools.get(id))));
        ops.extend(touched.groups.iter().map(|id| op(group_key(*id), self.groups.get(id))));
        ops
    }

    /// Every record of the map.
    pub fn records(&self) -> Vec<RecordOp> {
        self.ops(&Touched {
            header: true,
            nodes:  self.nodes.keys().copied().collect(),
            pools:  self.pools.keys().copied().collect(),
            groups: self.groups.keys().copied().collect(),
        })
    }

    /// As records(), in place of whatever map the records hold.
    pub fn replace(&self) -> Vec<RecordOp> {
        let (first, last) = (RecordKey::new(kind::MAP, 0, 0), RecordKey::new(kind::MAP_GROUP, u64::MAX, u64::MAX));
        let mut ops = vec![RecordOp::DeleteRange(first, last)];
        ops.extend(self.records());
        ops
    }

    /// The map as the records hold it, at @epoch: how far the authority's
    /// log is applied. None from a node that holds no map yet.
    pub fn load(records: &BTreeMap<RecordKey, Vec<u8>>, epoch: Epoch) -> wire::Result<Option<Map>> {
        let Some(header) = records.get(&HEADER) else { return Ok(None) };
        let Header { cluster, lineage, settings, next_node, next_pool } = record::get(header)?;
        let mut map = Map {
            cluster, lineage, epoch, settings, next_node, next_pool,
            nodes: BTreeMap::new(),
            pools: BTreeMap::new(),
            groups: BTreeMap::new(),
        };

        let of = |kind: u8| records.range(RecordKey::new(kind, 0, 0)..=RecordKey::new(kind, u64::MAX, u64::MAX));
        let id = |n: u64| u32::try_from(n).map_err(|_| DecodeError::Invalid("the key of a map's record"));
        for (k, v) in of(kind::MAP_NODE) {
            map.nodes.insert(NodeId(id(k.a)?), record::get(v)?);
        }
        for (k, v) in of(kind::MAP_POOL) {
            map.pools.insert(PoolId(id(k.a)?), record::get(v)?);
        }
        for (k, v) in of(kind::MAP_GROUP) {
            map.groups.insert(GroupId { pool: PoolId(id(k.a)?), index: id(k.b)? }, record::get(v)?);
        }

        map.check().map_err(|_| DecodeError::Invalid("a map that breaks its rules"))?;
        Ok(Some(map))
    }
}

wire_enum!(Kind { Store = 1, Witness = 2 });
wire_enum!(StoreState { In = 1, Draining = 2, Out = 3 });
wire_enum!(Apart { Disk = 1, Host = 2, Rack = 3 });
wire_enum!(Role { InSync = 1, Learner = 2 });

wire_struct!(Lineage { generation, id });
wire_struct!(Settings { heartbeat, lease, rho, down_out });
wire_struct!(About { name, rack, addrs, capacity, max_copies });
wire_struct!(Node { uuid, kind, about, incarnation, nonce, up, state, votes });
wire_struct!(Policy { copies, min, apart });
wire_struct!(Pool { name, groups, key, policy });
wire_struct!(Replica { role, copies });
wire_struct!(Named { node, incarnation });
wire_struct!(Group { epoch, replicas, named, released, target, home });
wire_struct!(Header { cluster, lineage, settings, next_node, next_pool });
wire_struct!(Map { cluster, lineage, epoch, settings, next_node, next_pool, nodes, pools, groups });

wire_sum!(Change {
    Join          = 1 { uuid, kind, about },
    Register      = 2 { node, incarnation, nonce, primaries },
    Down          = 3 { node, primaries },
    Up            = 4 { node },
    State         = 5 { node, state },
    Describe      = 6 { node, about },
    Remove        = 7 { node },
    CreatePool    = 10 { name, key, policy, groups },
    SetPolicy     = 11 { pool, policy },
    Shrink        = 20 { group, epoch, node },
    Promote       = 21 { group, epoch, node },
    Release       = 22 { group, epoch },
    Name          = 23 { group, epoch, node },
    AddLearner    = 24 { group, epoch, node, copies },
    RemoveReplica = 25 { group, epoch, node },
    SetCopies     = 26 { group, epoch, node, copies },
    Target        = 27 { group, target, home },
    NewLineage    = 30 { id },
});

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: HashKey = HashKey([7; 16]);

    fn n(id: u32) -> NodeId {
        NodeId(id)
    }

    fn g(index: u32) -> GroupId {
        GroupId { pool: PoolId(1), index }
    }

    fn uuid(of: u32) -> Uuid {
        Uuid([of as u8; 16])
    }

    fn about(name: &str) -> About {
        let addrs = vec![format!("{name}:7000")];
        About { name: name.into(), rack: String::new(), addrs, capacity: 1 << 40, max_copies: 3 }
    }

    fn none() -> BTreeMap<GroupId, NodeId> {
        BTreeMap::new()
    }

    struct Bench {
        map:     Map,
        records: BTreeMap<RecordKey, Vec<u8>>,
    }

    impl Bench {
        /// Stores 1 to @stores: started, up and in.
        fn new(stores: u32) -> Bench {
            let map = Map::bootstrap(uuid(100), 1, Settings::default(), uuid(1), about("node1"));
            let mut records = BTreeMap::new();
            record::apply(&mut records, &map.records());
            let mut b = Bench { map, records };

            for id in 2..=stores {
                b.one(Change::Join { uuid: uuid(id), kind: Kind::Store, about: about(&format!("node{id}")) }).unwrap();
            }
            for id in 1..=stores {
                b.start(id, 1, id as u64, none()).unwrap();
                b.one(Change::Up { node: n(id) }).unwrap();
            }
            b
        }

        /// A command, at the next epoch. Whatever it holds, the map keeps
        /// its rules, the records give the map back and so does a snapshot,
        /// and what was refused changed nothing.
        fn apply(&mut self, changes: &[Change]) -> Vec<Result<(), Refused>> {
            let mut before = self.map.clone();
            let epoch = Epoch(self.map.epoch().0 + 1);
            let Applied { results, ops, groups } = self.map.apply(epoch, changes);

            assert_eq!(self.map.check(), Ok(()));
            assert!(self.map.groups().iter().all(|(id, g)| groups.contains(id) || before.groups().get(id) == Some(g)));
            if results.iter().all(|r| r.is_err()) {
                before.epoch = epoch;
                assert_eq!(before, self.map);
                assert!(ops.is_empty());
            }

            record::apply(&mut self.records, &ops);
            assert_eq!(Map::load(&self.records, epoch).as_ref(), Ok(&Some(self.map.clone())));
            let snapshot = wire::encode(&self.map, wire::VERSION);
            assert_eq!(wire::decode::<Map>(&snapshot, wire::VERSION).as_ref(), Ok(&self.map));

            let command = changes.to_vec();
            let bytes = wire::encode(&command, wire::VERSION);
            assert_eq!(wire::decode::<Vec<Change>>(&bytes, wire::VERSION), Ok(command));
            results
        }

        fn one(&mut self, change: Change) -> Result<(), Refused> {
            self.apply(&[change]).remove(0)
        }

        /// Pool 1, with a group for each of @groups: its replicas with their
        /// copies, and its primary.
        fn pool(&mut self, copies: u8, groups: &[(&[(u32, u8)], u32)]) {
            let groups = groups
                .iter()
                .map(|(replicas, primary)| (replicas.iter().map(|(id, c)| (n(*id), *c)).collect(), n(*primary)))
                .collect();
            let policy = Policy { copies, min: 1, apart: Apart::Host };
            self.one(Change::CreatePool { name: "data".into(), key: KEY, policy, groups }).unwrap();
        }

        fn group(&self, index: u32) -> &Group {
            &self.map.groups()[&g(index)]
        }

        fn at(&self, index: u32) -> Epoch {
            self.group(index).epoch
        }

        fn role(&self, index: u32, node: u32) -> Option<Role> {
            self.group(index).replicas.get(&n(node)).map(|r| r.role)
        }

        fn start(
            &mut self,
            node: u32,
            incarnation: u64,
            nonce: u64,
            primaries: BTreeMap<GroupId, NodeId>,
        ) -> Result<(), Refused> {
            self.one(Change::Register { node: n(node), incarnation: Incarnation(incarnation), nonce, primaries })
        }

        fn down(&mut self, node: u32) {
            self.one(Change::Down { node: n(node), primaries: none() }).unwrap();
        }

        /// An entry that gives the votes to @voters, with what apply()
        /// holds of the records and of a snapshot.
        fn vote(&mut self, voters: &[u32]) {
            let epoch = Epoch(self.map.epoch().0 + 1);
            let voters: BTreeSet<NodeId> = voters.iter().map(|id| n(*id)).collect();
            let Applied { results, ops, groups } = self.map.voted(epoch, &voters);
            assert!(results.is_empty() && groups.is_empty());
            assert!(self.map.voters().eq(voters.iter().copied()));

            record::apply(&mut self.records, &ops);
            assert_eq!(Map::load(&self.records, epoch).as_ref(), Ok(&Some(self.map.clone())));
            let snapshot = wire::encode(&self.map, wire::VERSION);
            assert_eq!(wire::decode::<Map>(&snapshot, wire::VERSION).as_ref(), Ok(&self.map));
        }
    }

    #[test]
    fn a_node_joins_once_and_starts_down_and_out() {
        let mut b = Bench::new(1);
        let join = Change::Join { uuid: uuid(2), kind: Kind::Store, about: about("node2") };
        assert_eq!(b.one(join.clone()), Ok(()));
        assert_eq!(b.one(join), Err(Refused::Done));
        assert_eq!(b.map.node_of(uuid(2)), Some(n(2)));
        let node = &b.map.nodes()[&n(2)];
        assert_eq!((node.up, node.state, node.incarnation), (false, StoreState::Out, Incarnation(0)));

        assert_eq!(b.one(Change::Up { node: n(2) }), Ok(()));
        assert_eq!(b.map.nodes()[&n(2)].state, StoreState::In);
        assert_eq!(b.one(Change::Up { node: n(2) }), Err(Refused::Done));
        assert_eq!(b.one(Change::Up { node: n(9) }), Err(Refused::NoNode));
    }

    #[test]
    fn a_number_is_given_once() {
        let mut b = Bench::new(2);
        b.down(2);
        b.one(Change::Remove { node: n(2) }).unwrap();
        b.one(Change::Join { uuid: uuid(2), kind: Kind::Store, about: about("node2") }).unwrap();
        assert_eq!(b.map.node_of(uuid(2)), Some(n(3)));
    }

    #[test]
    fn a_start_fences_the_incarnation_before() {
        let mut b = Bench::new(3);
        let both: &[(u32, u8)] = &[(1, 1), (2, 1)];
        b.pool(2, &[(both, 1), (both, 1), (both, 1), (both, 2)]);
        let made = b.map.epoch();

        let primaries = [(g(0), n(1)), (g(1), n(2)), (g(2), n(3))].into();
        assert_eq!(b.start(1, 2, 99, primaries), Ok(()));
        let now = b.map.epoch();
        assert_eq!(b.map.nodes()[&n(1)].incarnation, Incarnation(2));

        // Itself again, in the incarnation it now is.
        assert_eq!(b.group(0).named, Named { node: n(1), incarnation: Incarnation(2) });
        assert_eq!((b.group(0).primary(), b.at(0)), (Some(n(1)), now));
        // Another member that is in sync.
        assert_eq!((b.group(1).primary(), b.at(1)), (Some(n(2)), now));
        // One that is not: nobody, and what ran before is fenced.
        assert_eq!((b.group(2).primary(), b.group(2).released, b.at(2)), (None, Some(now), now));
        assert!(b.map.fenced(b.group(2)));
        // A group that was not its own is as it was.
        assert_eq!((b.group(3).primary(), b.at(3)), (Some(n(2)), made));

        // The same start asked again; the same count from another daemon, on a copy of the disk; a start before.
        assert_eq!(b.start(1, 2, 99, none()), Err(Refused::Done));
        assert_eq!(b.start(1, 2, 100, none()), Err(Refused::EarlierStart));
        assert_eq!(b.start(1, 1, 1, none()), Err(Refused::EarlierStart));
        assert_eq!(b.start(7, 1, 1, none()), Err(Refused::NoNode));
        // A node counts by itself, and may skip.
        assert_eq!(b.start(1, 5, 100, none()), Ok(()));
        assert_eq!(b.map.nodes()[&n(1)].incarnation, Incarnation(5));
        assert_eq!((b.group(0).primary(), b.group(0).released), (None, Some(b.map.epoch())));
    }

    #[test]
    fn a_node_that_goes_down_stays_in_sync_and_leads_nothing() {
        let mut b = Bench::new(3);
        b.pool(2, &[(&[(1, 1), (2, 1), (3, 1)], 1), (&[(1, 1), (2, 1)], 2), (&[(1, 1)], 1), (&[(2, 1), (3, 1)], 2)]);
        b.one(Change::AddLearner { group: g(2), epoch: b.at(2), node: n(3), copies: 1 }).unwrap();
        b.one(Change::AddLearner { group: g(3), epoch: b.at(3), node: n(1), copies: 1 }).unwrap();

        assert_eq!(b.one(Change::Down { node: n(1), primaries: [(g(0), n(3)), (g(2), n(3))].into() }), Ok(()));
        let now = b.map.epoch();
        // Its own group goes to the member named,
        assert_eq!((b.role(0, 1), b.group(0).primary(), b.at(0)), (Some(Role::InSync), Some(n(3)), now));
        // and to nobody where that is a learner: the node that had it is fenced.
        assert_eq!((b.role(2, 1), b.group(2).primary(), b.group(2).released), (Some(Role::InSync), None, Some(now)));
        assert!(b.map.fenced(b.group(2)));
        // A group of another's keeps its primary. Its epoch moves, also where the node is a learner, and a
        // promotion of before lapses.
        assert_eq!((b.role(1, 1), b.group(1).primary(), b.at(1)), (Some(Role::InSync), Some(n(2)), now));
        assert_eq!((b.role(3, 1), b.at(3)), (Some(Role::Learner), now));
        assert_eq!(b.one(Change::Down { node: n(1), primaries: none() }), Err(Refused::Done));
        // I13: a node that is down leads nothing, in a map that is one.
        let mut led = b.map.clone();
        led.nodes.get_mut(&n(3)).unwrap().up = false;
        assert!(led.check().is_err());

        // Only a shrink takes it out of the set.
        assert_eq!(b.one(Change::Shrink { group: g(0), epoch: b.at(0), node: n(1) }), Ok(()));
        assert_eq!(b.role(0, 1), Some(Role::Learner));

        // A group goes to no member that is down, and to nobody if nobody is named.
        assert_eq!(b.one(Change::Down { node: n(2), primaries: [(g(1), n(1))].into() }), Ok(()));
        let now = b.map.epoch();
        assert_eq!((b.group(1).primary(), b.group(1).released), (None, Some(now)));
        assert_eq!((b.group(3).primary(), b.group(3).released), (None, Some(now)));
        assert_eq!((b.role(1, 2), b.role(3, 2)), (Some(Role::InSync), Some(Role::InSync)));
    }

    #[test]
    fn a_change_is_made_against_the_epoch_it_names() {
        let mut b = Bench::new(3);
        b.pool(2, &[(&[(1, 1), (2, 1), (3, 1)], 1)]);
        let was = b.at(0);

        let r = b.apply(&[
            Change::Shrink { group: g(0), epoch: was, node: n(2) },
            Change::Shrink { group: g(0), epoch: was, node: n(3) },
        ]);
        assert_eq!(r, [Ok(()), Err(Refused::Stale)]);
        assert_eq!(b.at(0), b.map.epoch());
        assert_eq!(b.one(Change::Shrink { group: g(0), epoch: was, node: n(3) }), Err(Refused::Stale));
        assert_eq!(b.one(Change::Release { group: g(7), epoch: was }), Err(Refused::NoGroup));

        // A target is the leader's, and names no epoch. The group is at a new
        // one with it: what a store proposed for the target before is stale
        let e = b.at(0);
        assert_eq!(b.one(Change::Target { group: g(0), target: [(n(1), 2)].into(), home: n(1) }), Ok(()));
        assert_eq!(b.one(Change::SetCopies { group: g(0), epoch: e, node: n(1), copies: 2 }), Err(Refused::Stale));

        // Nor does a change name the epoch of its own command: nobody has seen the group as of that.
        let own = Epoch(b.map.epoch().0 + 1);
        let r = b.apply(&[
            Change::Release { group: g(0), epoch: b.at(0) },
            Change::Name { group: g(0), epoch: own, node: n(1) },
        ]);
        assert_eq!(r, [Ok(()), Err(Refused::Stale)]);
    }

    #[test]
    fn the_primary_and_the_last_member_stay_in_sync() {
        let mut b = Bench::new(2);
        b.pool(2, &[(&[(1, 1), (2, 1)], 1)]);

        assert_eq!(b.one(Change::Shrink { group: g(0), epoch: b.at(0), node: n(1) }), Err(Refused::Primary));
        assert_eq!(b.one(Change::Shrink { group: g(0), epoch: b.at(0), node: n(2) }), Ok(()));
        assert_eq!(b.role(0, 2), Some(Role::Learner));
        assert_eq!(b.one(Change::Shrink { group: g(0), epoch: b.at(0), node: n(2) }), Err(Refused::NotInSync));

        b.one(Change::Release { group: g(0), epoch: b.at(0) }).unwrap();
        assert_eq!(b.one(Change::Shrink { group: g(0), epoch: b.at(0), node: n(1) }), Err(Refused::BelowMinimum));
        assert_eq!(b.one(Change::RemoveReplica { group: g(0), epoch: b.at(0), node: n(1) }), Err(Refused::Fewer));
    }

    #[test]
    fn a_member_leaves_the_in_sync_set_only_if_the_minimum_stays_in_sync_and_up() {
        let mut b = Bench::new(3);
        let replicas: BTreeMap<NodeId, u8> = (1..=3).map(|id| (n(id), 1)).collect();
        let policy = Policy { copies: 3, min: 2, apart: Apart::Host };
        b.one(Change::CreatePool { name: "data".into(), key: KEY, policy, groups: vec![(replicas, n(1))] }).unwrap();
        let shrink = |b: &mut Bench, node: u32| b.one(Change::Shrink { group: g(0), epoch: b.at(0), node: n(node) });

        // With two of the three down, taking out either leaves one that is up.
        b.down(2);
        b.down(3);
        assert_eq!(shrink(&mut b, 2), Err(Refused::BelowMinimum));
        assert_eq!(shrink(&mut b, 3), Err(Refused::BelowMinimum));

        // With one of them back it commits without the other, and that one goes: not the one that is back.
        b.one(Change::Up { node: n(2) }).unwrap();
        assert_eq!(shrink(&mut b, 2), Err(Refused::BelowMinimum));
        assert_eq!(shrink(&mut b, 3), Ok(()));
        assert_eq!((b.role(0, 2), b.role(0, 3)), (Some(Role::InSync), Some(Role::Learner)));

        // The two that are left stay, up or down.
        assert_eq!(shrink(&mut b, 2), Err(Refused::BelowMinimum));
        b.down(2);
        assert_eq!(shrink(&mut b, 2), Err(Refused::BelowMinimum));
    }

    #[test]
    fn a_learner_is_promoted_while_it_is_up_and_the_group_has_a_primary() {
        let mut b = Bench::new(3);
        b.pool(2, &[(&[(1, 1), (2, 1)], 1), (&[(1, 1)], 1)]);
        let was = b.at(0);
        b.one(Change::AddLearner { group: g(0), epoch: was, node: n(3), copies: 1 }).unwrap();
        b.one(Change::AddLearner { group: g(1), epoch: b.at(1), node: n(2), copies: 1 }).unwrap();

        assert_eq!(b.one(Change::Promote { group: g(0), epoch: was, node: n(3) }), Err(Refused::Stale));
        b.down(3);
        assert_eq!(b.one(Change::Promote { group: g(0), epoch: b.at(0), node: n(3) }), Err(Refused::LearnerDown));
        b.one(Change::Up { node: n(3) }).unwrap();
        assert_eq!(b.one(Change::Promote { group: g(0), epoch: b.at(0), node: n(3) }), Ok(()));
        assert_eq!(b.role(0, 3), Some(Role::InSync));
        assert_eq!(b.one(Change::Promote { group: g(0), epoch: b.at(0), node: n(2) }), Err(Refused::NotLearner));

        // Nobody vouches for the learner of a group that has no primary.
        b.down(1);
        assert_eq!((b.role(1, 1), b.group(1).primary()), (Some(Role::InSync), None));
        let promote = Change::Promote { group: g(1), epoch: b.at(1), node: n(2) };
        assert_eq!(b.one(promote), Err(Refused::NoPrimary));
    }

    #[test]
    fn a_primary_is_named_for_a_group_that_was_released() {
        let mut b = Bench::new(3);
        b.pool(2, &[(&[(1, 1), (2, 1)], 1)]);
        b.one(Change::AddLearner { group: g(0), epoch: b.at(0), node: n(3), copies: 1 }).unwrap();

        assert_eq!(b.one(Change::Name { group: g(0), epoch: b.at(0), node: n(2) }), Err(Refused::HasPrimary));
        assert_eq!(b.one(Change::Release { group: g(0), epoch: b.at(0) }), Ok(()));
        let released = b.map.epoch();
        assert_eq!((b.group(0).primary(), b.group(0).released), (None, Some(released)));
        // The node that had it is up, in the incarnation that had it: the map cannot say it is fenced.
        assert!(!b.map.fenced(b.group(0)));
        assert_eq!(b.one(Change::Release { group: g(0), epoch: b.at(0) }), Err(Refused::Done));

        assert_eq!(b.one(Change::Name { group: g(0), epoch: released, node: n(3) }), Err(Refused::NotInSync));
        b.down(2);
        assert_eq!(b.one(Change::Name { group: g(0), epoch: b.at(0), node: n(2) }), Err(Refused::MemberDown));
        b.one(Change::Up { node: n(2) }).unwrap();
        assert_eq!(b.one(Change::Name { group: g(0), epoch: b.at(0), node: n(2) }), Ok(()));
        assert_eq!(b.group(0).named, Named { node: n(2), incarnation: Incarnation(1) });
        assert_eq!((b.group(0).primary(), b.group(0).released), (Some(n(2)), None));
    }

    #[test]
    fn a_store_is_asked_for_no_more_copies_than_it_has_disks_for() {
        let mut b = Bench::new(2);
        let policy = Policy { copies: 4, min: 1, apart: Apart::Host };
        let groups = vec![(BTreeMap::from([(n(1), 4)]), n(1))];
        let pool = Change::CreatePool { name: "data".into(), key: KEY, policy, groups };
        assert_eq!(b.one(pool), Err(Refused::TooManyCopies));

        b.pool(4, &[(&[(1, 3)], 1)]);
        let learner = Change::AddLearner { group: g(0), epoch: b.at(0), node: n(2), copies: 4 };
        assert_eq!(b.one(learner), Err(Refused::TooManyCopies));
        let target =
            |copies: u8| Change::Target { group: g(0), target: [(n(1), 3), (n(2), copies)].into(), home: n(1) };
        assert_eq!(b.one(target(4)), Err(Refused::TooManyCopies));
        assert_eq!(b.one(target(1)), Ok(()));

        let learner = Change::AddLearner { group: g(0), epoch: b.at(0), node: n(2), copies: 2 };
        assert_eq!(b.one(learner), Ok(()));
        let copies = |b: &Bench, copies: u8| Change::SetCopies { group: g(0), epoch: b.at(0), node: n(2), copies };
        assert_eq!(b.one(copies(&b, 4)), Err(Refused::TooManyCopies));
        assert_eq!(b.one(copies(&b, 3)), Ok(()));
    }

    #[test]
    fn placement_keeps_the_copies() {
        let mut b = Bench::new(4);
        b.pool(2, &[(&[(1, 2)], 1)]);
        let set = |b: &mut Bench, node: u32, copies: u8| {
            b.one(Change::SetCopies { group: g(0), epoch: b.at(0), node: n(node), copies })
        };
        let add = |b: &mut Bench, node: u32| {
            b.one(Change::AddLearner { group: g(0), epoch: b.at(0), node: n(node), copies: 1 })
        };
        let remove = |b: &mut Bench, node: u32| {
            b.one(Change::RemoveReplica { group: g(0), epoch: b.at(0), node: n(node) })
        };

        // From one host to two: the second fills and comes into sync, and only then does the first drop a copy.
        assert_eq!(set(&mut b, 1, 1), Err(Refused::Fewer));
        assert_eq!(add(&mut b, 2), Ok(()));
        assert_eq!(set(&mut b, 1, 1), Err(Refused::Fewer));
        assert_eq!(b.one(Change::Promote { group: g(0), epoch: b.at(0), node: n(2) }), Ok(()));
        assert_eq!(set(&mut b, 1, 1), Ok(()));
        assert_eq!(b.group(0).copies(b.map.nodes()), 2);

        // And back to one: the first has made its second copy before the second host goes.
        assert_eq!(remove(&mut b, 2), Err(Refused::Fewer));
        assert_eq!(set(&mut b, 1, 2), Ok(()));
        assert_eq!(set(&mut b, 1, 2), Err(Refused::Done));
        assert_eq!(set(&mut b, 1, 4), Err(Refused::TooManyCopies));
        assert_eq!(set(&mut b, 1, 0), Err(Refused::NoCopy));
        assert_eq!(remove(&mut b, 1), Err(Refused::Primary));
        assert_eq!(remove(&mut b, 2), Ok(()));
        assert_eq!(remove(&mut b, 2), Err(Refused::NoReplica));

        // A learner goes at any time, and a group has one replica more than its pool wants at most.
        assert_eq!(add(&mut b, 2), Ok(()));
        assert_eq!(add(&mut b, 2), Err(Refused::Done));
        assert_eq!(add(&mut b, 3), Ok(()));
        assert_eq!(add(&mut b, 4), Err(Refused::TooMany));
        assert_eq!(remove(&mut b, 3), Ok(()));
        assert_eq!(add(&mut b, 9), Err(Refused::NoNode));
        let none = Change::AddLearner { group: g(0), epoch: b.at(0), node: n(3), copies: 0 };
        assert_eq!(b.one(none), Err(Refused::NoCopy));
    }

    #[test]
    fn placement_counts_the_copies_on_stores_that_are_up() {
        let mut b = Bench::new(2);
        b.pool(2, &[(&[(1, 1), (2, 2)], 1)]);
        let set = |b: &mut Bench, node: u32, copies: u8| {
            b.one(Change::SetCopies { group: g(0), epoch: b.at(0), node: n(node), copies })
        };
        let remove = |b: &mut Bench, node: u32| {
            b.one(Change::RemoveReplica { group: g(0), epoch: b.at(0), node: n(node) })
        };

        // 2 is down, and 1 does not keep what the pool wants: 2 stays as it is, to come back with its copies.
        b.down(2);
        assert_eq!(b.group(0).copies(b.map.nodes()), 1);
        assert_eq!(set(&mut b, 2, 1), Err(Refused::Fewer));
        assert_eq!(remove(&mut b, 2), Err(Refused::Fewer));

        // Once 1 keeps it, the group counts on those copies and on none of 2's.
        assert_eq!(set(&mut b, 1, 2), Ok(()));
        assert_eq!(set(&mut b, 1, 1), Err(Refused::Fewer));
        assert_eq!(set(&mut b, 2, 1), Ok(()));
        assert_eq!(remove(&mut b, 2), Ok(()));
    }

    #[test]
    fn no_member_goes_that_the_group_needs_to_commit() {
        let mut b = Bench::new(3);
        let replicas: BTreeMap<NodeId, u8> = [(n(1), 2), (n(2), 1), (n(3), 1)].into();
        let policy = Policy { copies: 2, min: 2, apart: Apart::Host };
        let groups = vec![(replicas.clone(), n(1)), (replicas, n(1))];
        b.one(Change::CreatePool { name: "data".into(), key: KEY, policy, groups }).unwrap();
        let remove = |b: &mut Bench, group: u32, node: u32| {
            b.one(Change::RemoveReplica { group: g(group), epoch: b.at(group), node: n(node) })
        };

        // 1 keeps the copies that the pool wants by itself. A group commits with the members that are up, and
        // this one with two of them.
        b.down(3);
        assert_eq!(remove(&mut b, 0, 2), Err(Refused::BelowMinimum));
        assert_eq!(remove(&mut b, 0, 3), Ok(()));
        assert_eq!(remove(&mut b, 0, 2), Err(Refused::BelowMinimum));

        // A learner is none of them, and goes from a group that waits for a member
        b.one(Change::Shrink { group: g(1), epoch: b.at(1), node: n(3) }).unwrap();
        b.down(2);
        assert_eq!(remove(&mut b, 1, 3), Ok(()));
    }

    #[test]
    fn a_pool_is_made_whole_or_not_at_all() {
        let mut b = Bench::new(2);
        b.one(Change::Join { uuid: uuid(3), kind: Kind::Witness, about: about("witness") }).unwrap();
        b.one(Change::Up { node: n(3) }).unwrap();

        let both: BTreeMap<NodeId, u8> = [(n(1), 1), (n(2), 1)].into();
        let pool = |name: &str, min: u8, groups: Vec<(BTreeMap<NodeId, u8>, NodeId)>| Change::CreatePool {
            name: name.into(),
            key: KEY,
            policy: Policy { copies: 2, min, apart: Apart::Host },
            groups,
        };
        let two = vec![(both.clone(), n(1)), (both.clone(), n(2))];

        assert_eq!(b.one(pool("data", 1, vec![(both.clone(), n(1)); 3])), Err(Refused::PoolGroups));
        assert_eq!(b.one(pool("data", 1, vec![])), Err(Refused::PoolGroups));
        assert_eq!(b.one(pool("data", 3, two.clone())), Err(Refused::PoolMin));
        assert_eq!(b.one(pool("data", 0, two.clone())), Err(Refused::PoolMin));
        assert_eq!(b.one(pool("data", 2, vec![([(n(1), 2)].into(), n(1))])), Err(Refused::BelowMinimum));
        assert_eq!(b.one(pool("data", 1, vec![(both.clone(), n(3))])), Err(Refused::NewPrimary));
        assert_eq!(b.one(pool("data", 1, vec![([(n(1), 0)].into(), n(1))])), Err(Refused::NoCopy));
        let witness = vec![([(n(1), 1), (n(3), 1)].into(), n(1))];
        assert_eq!(b.one(pool("data", 1, witness)), Err(Refused::NewReplicas));
        b.down(2);
        assert_eq!(b.one(pool("data", 1, two.clone())), Err(Refused::NewReplicas));
        b.one(Change::Up { node: n(2) }).unwrap();
        assert!(b.map.pools().is_empty() && b.map.groups().is_empty());
        let many = |groups: usize| {
            let most = pool("most", 1, vec![(both.clone(), n(1)); groups]);
            b.map.clone().apply(Epoch(b.map.epoch().0 + 1), &[most]).results
        };
        assert_eq!((many(MAX_GROUPS), many(2 * MAX_GROUPS)), (vec![Ok(())], vec![Err(Refused::PoolGroups)]));

        assert_eq!(b.one(pool("data", 1, two.clone())), Ok(()));
        let made = b.map.epoch();
        assert_eq!((b.map.pools()[&PoolId(1)].groups, b.map.pools()[&PoolId(1)].key), (2, KEY));
        for (index, primary) in [(0, 1), (1, 2)] {
            let group = b.group(index);
            assert_eq!((group.epoch, group.primary(), group.copies(b.map.nodes())), (made, Some(n(primary)), 2));
            assert_eq!(group.target, both);
        }

        assert_eq!(b.one(pool("data", 1, two.clone())), Err(Refused::PoolName));
        assert_eq!(b.one(pool("more", 2, two)), Ok(()));
        assert_eq!(b.map.groups().len(), 4);
    }

    fn policy(copies: u8, min: u8, apart: Apart) -> Change {
        Change::SetPolicy { pool: PoolId(1), policy: Policy { copies, min, apart } }
    }

    #[test]
    fn a_pool_is_given_a_policy_that_it_can_keep() {
        let mut b = Bench::new(3);
        b.pool(3, &[(&[(1, 1), (2, 1), (3, 1)], 1), (&[(1, 1), (2, 1), (3, 1)], 2)]);

        let other = Change::SetPolicy { pool: PoolId(2), policy: Policy { copies: 1, min: 1, apart: Apart::Host } };
        assert_eq!(b.one(other), Err(Refused::NoPool));
        assert_eq!(b.one(policy(3, 0, Apart::Host)), Err(Refused::PoolMin));
        assert_eq!(b.one(policy(2, 3, Apart::Host)), Err(Refused::PoolMin));
        assert_eq!(b.one(policy(3, 1, Apart::Host)), Err(Refused::Done));

        // What the pool keeps is placement's to bring about
        let before = b.map.groups().clone();
        assert_eq!(b.one(policy(2, 1, Apart::Host)), Ok(()));
        assert_eq!(b.one(policy(2, 1, Apart::Rack)), Ok(()));
        let kept = Policy { copies: 2, min: 1, apart: Apart::Rack };
        assert_eq!((b.map.pools()[&PoolId(1)].policy, b.map.groups()), (kept, &before));
    }

    #[test]
    fn a_group_begins_a_new_epoch_when_its_pool_has_another_minimum() {
        let mut b = Bench::new(3);
        b.pool(3, &[(&[(1, 1), (2, 1), (3, 1)], 1), (&[(1, 1), (2, 1), (3, 1)], 2)]);
        let one = Policy { copies: 1, min: 1, apart: Apart::Host };
        let groups = vec![([(n(1), 1)].into(), n(1))];
        b.one(Change::CreatePool { name: "other".into(), key: KEY, policy: one, groups }).unwrap();
        let other = GroupId { pool: PoolId(2), index: 0 };
        let (was, others) = (b.at(0), b.map.groups()[&other].epoch);

        // 3.5: what a primary asked for by the minimum before lapses
        let shrink = Change::Shrink { group: g(0), epoch: was, node: n(3) };
        assert_eq!(b.apply(&[policy(3, 3, Apart::Host), shrink]), [Ok(()), Err(Refused::Stale)]);
        let made = b.map.epoch();
        assert_eq!((b.at(0), b.at(1), b.map.groups()[&other].epoch), (made, made, others));
        b.one(policy(3, 2, Apart::Host)).unwrap();
        assert_eq!((b.at(0), b.at(1)), (b.map.epoch(), b.map.epoch()));
    }

    #[test]
    fn a_minimum_is_raised_only_where_every_group_commits_with_it() {
        let mut b = Bench::new(3);
        b.pool(3, &[(&[(1, 1), (2, 1), (3, 1)], 1), (&[(1, 1), (2, 1), (3, 1)], 1)]);

        // A learner is none to commit with,
        b.one(Change::Shrink { group: g(1), epoch: b.at(1), node: n(3) }).unwrap();
        assert_eq!(b.one(policy(3, 3, Apart::Host)), Err(Refused::BelowMinimum));
        assert_eq!(b.one(policy(3, 2, Apart::Host)), Ok(()));
        assert_eq!(b.one(policy(3, 1, Apart::Host)), Ok(()));
        // and neither is a member that is down
        b.down(2);
        assert_eq!(b.one(policy(3, 2, Apart::Host)), Err(Refused::BelowMinimum));

        // A pool that waits for a member is given what leaves its minimum
        // alone, or lowers it
        b.one(Change::Up { node: n(2) }).unwrap();
        assert_eq!(b.one(policy(3, 2, Apart::Host)), Ok(()));
        b.down(2);
        assert_eq!(b.one(policy(3, 2, Apart::Rack)), Ok(()));
        assert_eq!(b.one(policy(3, 1, Apart::Rack)), Ok(()));

        // A group has its pool's minimum in sync, in a map that is one
        let mut short = b.map.clone();
        short.pools.get_mut(&PoolId(1)).unwrap().policy.min = 3;
        assert!(short.check().is_err());
    }

    #[test]
    fn the_map_counts_no_copy_that_a_store_has_no_disk_for() {
        let mut b = Bench::new(2);
        b.pool(3, &[(&[(1, 2), (2, 1)], 1), (&[(1, 1), (2, 2)], 2)]);
        b.one(Change::Target { group: g(1), target: [(n(1), 2), (n(2), 1)].into(), home: n(2) }).unwrap();
        let (first, second) = (b.at(0), b.at(1));
        let disks = |max_copies: u8| Change::Describe { node: n(1), about: About { max_copies, ..about("node1") } };

        b.one(disks(2)).unwrap();
        assert_eq!((b.at(0), b.at(1)), (first, second));

        // A disk more is gone: the copies that it held, and those that the
        // store was to make
        b.one(disks(1)).unwrap();
        let copies = |index: u32, node: u32| (b.group(index).replicas[&n(node)].copies, b.group(index).target[&n(node)]);
        assert_eq!((copies(0, 1), copies(0, 2)), ((1, 1), (1, 1)));
        assert_eq!((copies(1, 1), copies(1, 2)), ((1, 1), (2, 1)));
        assert_eq!((b.at(0), b.at(1)), (b.map.epoch(), b.map.epoch()));
        // A store keeps a copy
        b.one(disks(0)).unwrap();
        assert_eq!(b.group(0).replicas[&n(1)].copies, 1);

        let (mut held, mut aimed) = (b.map.clone(), b.map.clone());
        held.groups.get_mut(&g(0)).unwrap().replicas.get_mut(&n(1)).unwrap().copies = 2;
        aimed.groups.get_mut(&g(0)).unwrap().target.insert(n(1), 2);
        assert!(held.check().is_err() && aimed.check().is_err());
    }

    #[test]
    fn a_target_names_the_store_that_is_to_lead_its_group() {
        let mut b = Bench::new(3);
        b.pool(2, &[(&[(1, 1), (2, 1)], 2)]);
        // A pool is made with each group led from where it is to be
        assert_eq!(b.group(0).home, n(2));
        // 5: that store leads before the others of the target, and those
        // before the rest
        assert_eq!([1, 2, 3].map(|id| b.group(0).rank(n(id))), [1, 0, 2]);

        let target = |to: &[u32], home: u32| {
            Change::Target { group: g(0), target: to.iter().map(|id| (n(*id), 1)).collect(), home: n(home) }
        };
        assert_eq!(b.one(target(&[1, 2], 3)), Err(Refused::NoHome));
        assert_eq!(b.one(target(&[1, 2], 2)), Err(Refused::Done));

        // I10: the members act on who is to lead, as on the copies. The
        // group goes on as it is
        let before = b.group(0).clone();
        assert_eq!(b.one(target(&[1, 2], 1)), Ok(()));
        let now = b.group(0).clone();
        assert!(now.epoch > before.epoch);
        assert_eq!(now, Group { epoch: now.epoch, home: n(1), ..before });

        let mut astray = b.map.clone();
        astray.groups.get_mut(&g(0)).unwrap().home = n(3);
        assert!(astray.check().is_err());
    }

    #[test]
    fn a_node_is_removed_when_it_is_down_and_nothing_names_it() {
        let mut b = Bench::new(2);
        b.pool(2, &[(&[(1, 1), (2, 1)], 1)]);

        let target = |b: &mut Bench, to: &[(u32, u8)]| {
            let target = to.iter().map(|(id, copies)| (n(*id), *copies)).collect();
            b.one(Change::Target { group: g(0), target, home: n(1) })
        };

        assert_eq!(b.one(Change::Remove { node: n(2) }), Err(Refused::NodeUp));
        b.down(2);
        assert_eq!(target(&mut b, &[(1, 2)]), Ok(()));
        assert_eq!(b.one(Change::Remove { node: n(2) }), Err(Refused::HoldsReplica));
        b.one(Change::Shrink { group: g(0), epoch: b.at(0), node: n(2) }).unwrap();
        b.one(Change::RemoveReplica { group: g(0), epoch: b.at(0), node: n(2) }).unwrap();
        assert_eq!(target(&mut b, &[(1, 1), (2, 1)]), Ok(()));
        assert_eq!(b.one(Change::Remove { node: n(2) }), Err(Refused::Placed));

        assert_eq!(target(&mut b, &[(1, 2), (9, 1)]), Err(Refused::NoNode));
        assert_eq!(target(&mut b, &[]), Err(Refused::NoTarget));
        assert_eq!(target(&mut b, &[(1, 0)]), Err(Refused::NoCopy));
        assert_eq!(target(&mut b, &[(1, 2)]), Ok(()));
        assert_eq!(target(&mut b, &[(1, 2)]), Err(Refused::Done));

        assert_eq!(b.one(Change::Remove { node: n(2) }), Ok(()));
        assert!(!b.map.nodes().contains_key(&n(2)));
        assert_eq!(b.one(Change::Remove { node: n(2) }), Err(Refused::NoNode));
    }

    #[test]
    fn a_node_that_votes_is_not_removed() {
        // The first node of a cluster has the vote
        let mut b = Bench::new(3);
        assert!(b.map.voters().eq([n(1)]));
        b.vote(&[1, 2, 3]);
        b.down(3);
        assert_eq!(b.one(Change::Remove { node: n(3) }), Err(Refused::Votes));

        // Votes are given and taken with the epoch, and nothing else is
        let before = b.map.clone();
        b.vote(&[1, 2]);
        let votes = |map: &Map| map.nodes().values().map(|n| n.votes).collect::<Vec<_>>();
        assert_eq!((votes(&before), votes(&b.map)), (vec![true, true, true], vec![true, true, false]));
        assert_eq!(b.map.epoch(), Epoch(before.epoch().0 + 1));
        let was = |id: &NodeId| &before.nodes()[id];
        assert!(b.map.nodes().iter().all(|(id, n)| Node { votes: was(id).votes, ..n.clone() } == *was(id)));
        assert_eq!((b.map.pools(), b.map.groups()), (before.pools(), before.groups()));

        assert_eq!(b.one(Change::Remove { node: n(3) }), Ok(()));

        // Somebody votes, in a map that is one
        let mut nobody = b.map.clone();
        nobody.nodes.values_mut().for_each(|n| n.votes = false);
        assert!(nobody.check().is_err());
    }

    #[test]
    fn out_is_for_a_node_that_is_down() {
        let mut b = Bench::new(1);
        let state = |b: &mut Bench, node: u32, state: StoreState| b.one(Change::State { node: n(node), state });

        assert_eq!(state(&mut b, 1, StoreState::Out), Err(Refused::StoreUp));
        assert_eq!(state(&mut b, 1, StoreState::Draining), Ok(()));
        assert_eq!(state(&mut b, 1, StoreState::Draining), Err(Refused::Done));

        // What the operator wanted outlasts an outage; what the leader gave up on does not.
        b.down(1);
        b.one(Change::Up { node: n(1) }).unwrap();
        assert_eq!(b.map.nodes()[&n(1)].state, StoreState::Draining);
        b.down(1);
        assert_eq!(state(&mut b, 1, StoreState::Out), Ok(()));
        b.one(Change::Up { node: n(1) }).unwrap();
        assert_eq!(b.map.nodes()[&n(1)].state, StoreState::In);

        b.one(Change::Join { uuid: uuid(2), kind: Kind::Witness, about: about("witness") }).unwrap();
        assert_eq!(state(&mut b, 2, StoreState::Draining), Err(Refused::Witness));
        b.one(Change::Up { node: n(2) }).unwrap();
        assert_eq!(state(&mut b, 2, StoreState::Out), Err(Refused::NodeUp));
        b.down(2);
        assert_eq!(state(&mut b, 2, StoreState::Out), Ok(()));
        assert!(!b.map.serves(n(1)) && !b.map.serves(n(2)));
        b.pool(1, &[(&[(1, 1)], 1)]);
        assert!(b.map.serves(n(1)) && !b.map.serves(n(2)));
        let learner = Change::AddLearner { group: g(0), epoch: b.at(0), node: n(2), copies: 1 };
        assert_eq!(b.one(learner), Err(Refused::Witness));
        let target = Change::Target { group: g(0), target: [(n(2), 1)].into(), home: n(2) };
        assert_eq!(b.one(target), Err(Refused::NoNode));

        let about = About { capacity: 2 << 40, ..about("node1") };
        assert_eq!(b.one(Change::Describe { node: n(1), about: about.clone() }), Ok(()));
        assert_eq!(b.one(Change::Describe { node: n(1), about: about.clone() }), Err(Refused::Done));
        assert_eq!(b.map.nodes()[&n(1)].about, about);
    }

    #[test]
    fn the_wait_outlasts_a_lease_on_two_clocks() {
        // 4 s on a clock that runs 5 % slow is this long on one that runs 5 % fast
        let s = Settings::default();
        assert_eq!(s.wait(), Duration::from_nanos(4_000_000_000 * 105 / 95 + 1) + s.heartbeat);

        let with = |settings| Map::bootstrap(uuid(9), 1, settings, uuid(1), about("node1")).check();
        assert_eq!(with(s), Ok(()));
        assert!(with(Settings { rho: 500_000, ..s }).is_err());
        assert!(with(Settings { lease: s.heartbeat, ..s }).is_err());
        assert!(with(Settings { heartbeat: Duration::ZERO, ..s }).is_err());
    }

    #[test]
    fn a_lineage_follows_the_one_before() {
        let mut b = Bench::new(1);
        assert_eq!((b.map.cluster(), b.map.lineage()), (uuid(100), Lineage { generation: 0, id: 1 }));
        b.one(Change::NewLineage { id: 77 }).unwrap();
        assert_eq!(b.map.lineage(), Lineage { generation: 1, id: 77 });
        assert!(b.map.lineage() > Lineage { generation: 0, id: 99 });
    }

    #[test]
    fn records_hold_one_map() {
        assert_eq!(Map::load(&BTreeMap::new(), Epoch(0)), Ok(None));

        let mut b = Bench::new(3);
        b.pool(2, &[(&[(1, 1), (2, 1)], 1), (&[(2, 1), (3, 1)], 2)]);

        // A snapshot replaces what a node held, also what the snapshot has no more.
        let mut other = Bench::new(4);
        record::apply(&mut other.records, &b.map.replace());
        assert_eq!(other.records, b.records);

        // Records that give no map that keeps its rules are refused: here a group of a pool is gone.
        b.records.remove(&group_key(g(1)));
        assert_eq!(Map::load(&b.records, b.map.epoch()), Err(DecodeError::Invalid("a map that breaks its rules")));
    }
}
