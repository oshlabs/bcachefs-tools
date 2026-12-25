// SPDX-License-Identifier: GPL-2.0

//! One replica of one group (doc/cluster/protocol.md, 3): its log, and where
//! the map names it primary, the writes and the reads of the group.
//!
//! A replica is handed its group as the map has it, what the other replicas
//! send, what its store answers, and with each of these the time and when
//! the node's lease runs out. It hands back messages, requests of the store,
//! replies to clients, and the changes of its group that it wants of the
//! authority. Of the authority and the map it holds nothing, so that a node
//! can run its groups apart from them.
//!
//! The rules are those of protocol.md, as cluster/spec/group.qnt checked
//! them. A replica that is behind is sent the log from where it joins the
//! primary's, and asks the others for what its entries leave missing
//! (4.3). One whose log joins the primary's nowhere begins it again where
//! the primary's begins, and holds what it has against what the primary
//! has, name by name (4.4). Either is promoted when it holds every object
//! (4.1).

use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::vec;
use alloc::vec::Vec;
use core::mem;

use crate::ids::{Epoch, Incarnation, NodeId};
use crate::map::{Named, Role};
use crate::object::{Action, Batch, Done, Error, Expect, HashKey, Kind, NameHash, ObjectId, Op, RequestId, Version};
use crate::store::{self, Answer, Entry, Loaded, Missing, Payload, Piece, Place};
use crate::time::{Duration, Instant};
use crate::wire::{self, Bytes};
use crate::wire_sum;

/// What the replicas of a group send each other (8).
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Body {
    /// The primary's entries after @prev, which is an entry of @prev_epoch,
    /// each with the bytes of its write; and the primary's commit point.
    Append { prev: u64, prev_epoch: Epoch, entries: Vec<(Entry, Option<Bytes>)>, commit: u64 },
    /// How far the replica's log is durable and equal to the primary's (G3),
    /// the commit point that it knows, and whether it is complete as that
    /// log leaves it (4.1).
    Ack { end: u64, commit: u64, complete: bool },
    /// The answer to an append that the replica cannot take (4.3): where its
    /// log ends, as far as it is durable, and where each run of entries of
    /// one epoch begins in it. The first is the entry that it begins after.
    Position { end: u64, runs: BTreeMap<u64, Epoch> },
    /// A replica asks another for the piece of an object that it is missing
    /// which begins at @from (4.3),
    Fetch { object: ObjectId, from: Place },
    /// and that one answers with how far its store had applied the log, and
    /// with the piece as it has it; with the first alone if the object is
    /// missing there too.
    Piece { object: ObjectId, piece: Result<(u64, Piece), u64> },
    /// A backfill (4.4): the primary's log begins after @base, an entry of
    /// @epoch, and the learner's is to begin there too.
    Offer { base: u64, epoch: Epoch },
    /// The learner asks for the names that hash from @from on,
    Scan { from: NameHash },
    /// and the primary answers with those that its store has from there up
    /// to @next, or to the last: each with its version, or with none if it
    /// is not whole there; and with how far that had applied the log.
    Records { from: NameHash, as_of: u64, objects: Vec<(ObjectId, Option<Version>)>, next: Option<NameHash> },
}

wire_sum!(Body {
    Append   = 1 { prev, prev_epoch, entries, commit },
    Ack      = 2 { end, commit, complete },
    Position = 3 { end, runs },
    Fetch    = 4 { object, from },
    Piece    = 5 { object, piece },
    Offer    = 6 { base, epoch },
    Scan     = 7 { from },
    Records  = 8 { from, as_of, objects, next },
});

/// A group as the map has it (3.1).
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Config {
    pub epoch:    Epoch,
    /// None while the group is released.
    pub primary:  Option<Named>,
    /// With each, the start of its node that the map knows.
    pub replicas: BTreeMap<NodeId, (Role, Incarnation)>,
    /// Those of them whose nodes the map has down.
    pub down:     BTreeSet<NodeId>,
    /// Of the pool: with fewer in sync the group commits nothing, and with
    /// fewer of them up it takes no write and lets no member go (3.5).
    pub min:      u8,
    /// The group is to go to another member: one that is to lead it before
    /// its primary is in sync and up (5).
    pub leave:    bool,
}

impl Config {
    fn in_sync(&self, node: &NodeId) -> bool {
        self.replicas.get(node).is_some_and(|(role, _)| *role == Role::InSync)
    }

    /// A learner that can be promoted: its node is up (3.5).
    fn learns(&self, node: &NodeId) -> bool {
        self.replicas.get(node).is_some_and(|(role, _)| *role == Role::Learner) && !self.down.contains(node)
    }

    /// The members in sync whose nodes the map has up.
    fn up(&self) -> impl Iterator<Item = &NodeId> {
        self.replicas.keys().filter(|node| self.in_sync(node) && !self.down.contains(*node))
    }

    /// 3.5: whether the group commits without @node, a member of it: as
    /// many others as the pool asks for are in sync and up.
    fn spares(&self, node: &NodeId) -> bool {
        self.in_sync(node) && self.up().filter(|other| *other != node).count() >= self.min as usize
    }
}

/// What a node sets for its groups.
#[derive(Clone, Debug)]
pub struct Tuning {
    /// A replica that is behind and silent for this long is sent its
    /// entries again (4.2).
    pub resend: Duration,
    /// How long a commit point waits for an entry to travel with.
    pub idle:   Duration,
    /// A member that keeps an entry waiting for this long is to leave the
    /// in-sync set (3.5).
    pub slow:   Duration,
    /// How many entries, and bytes of their writes, may wait to be
    /// committed. A write beyond them waits for room,
    pub window: usize,
    pub bytes:  usize,
    /// and beyond so many that wait, it is told to come again. So is a read
    /// beyond as many that the store has yet to answer.
    pub queue:  usize,
    /// How many entries at a time a replica is sent that lacks what is
    /// committed (4.3),
    pub chunk:  u64,
    /// how many objects at a time it asks for,
    pub pieces: usize,
    /// and how many bytes of an object it gives another at a time.
    pub piece:  u32,
    /// How many entries of its log a replica keeps once they are applied
    /// (4.3),
    pub kept:   u64,
    /// and for how long at the least: a client may ask again for so long
    /// (3.7).
    pub repeat: Duration,
    /// How many names the store is asked for at a time: of what a backfill
    /// compares (4.4), and of what is missing when the node starts.
    pub names:  u32,
    /// For how long a group has been as it is before its primary lets it go
    /// to a member that is to lead before it (5): a store that fails again
    /// and again gets no group back.
    pub steady: Duration,
}

/// What the store holds of a replica when its node starts.
pub struct Held {
    pub loaded:  Loaded,
    pub log:     Vec<Entry>,
    /// The objects that are not whole (4.1).
    pub missing: Vec<ObjectId>,
}

#[derive(Default, Debug)]
pub struct Out {
    pub send:  Vec<(NodeId, Body)>,
    /// For the store, in this order, each with the number that its answer
    /// comes back under.
    pub ask:   Vec<(u64, store::Request)>,
    pub reply: Vec<(RequestId, Result<Done, Error>)>,
    /// For the authority.
    pub want:  Vec<Want>,
    /// From the node: for how many pieces it has room. The replica has no
    /// more under way than that (4.3).
    pub room:  usize,
}

/// A change of its group that a primary wants of the map (3.5).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Want {
    /// A member out of the in-sync set,
    Shrink(NodeId),
    /// or a learner into it.
    Promote(NodeId),
    Release,
}

#[derive(Clone)]
struct Peer {
    /// What it has acknowledged in this epoch,
    acked:   u64,
    /// and the commit point it has said it knows.
    commit:  u64,
    /// The last entry of which it has said that it is complete as the log
    /// up to there leaves it (4.1).
    filled:  Option<u64>,
    /// Until it acknowledges an entry, the last that it is taken to hold as
    /// this log has it: what was committed when the epoch began, which a
    /// member in sync holds (I3), or what it has said since (4.3).
    holds:   u64,
    /// The last entry that it was sent. One that is sent every entry as it
    /// is written holds its bytes, however late it acknowledges.
    sent:    u64,
    /// The last entry that it was sent again, in one piece with those before
    /// it. Until it holds that one, no entry is sent it as it is written,
    /// which could come before those, and what it says of its log brings
    /// none at once.
    resent:  u64,
    /// The number under which the store is asked for entries that it lacks,
    /// which are committed, and the entry that they come after, with its
    /// epoch.
    reading: Option<(u64, u64, Epoch)>,
    /// When it is sent the commit point, if no entry has taken it there,
    tell:    Option<Instant>,
    /// and when it is sent what it has not acknowledged, if it stays silent.
    resend:  Option<Instant>,
    /// An entry that it has yet to acknowledge, and by when (3.5).
    slow:    Option<(u64, Instant)>,
}

impl Peer {
    /// It holds what it was sent again, or will not get it: the entries that
    /// are sent it one by one, as they are written, come after nothing that
    /// is on its way in one piece.
    fn in_step(&self) -> bool {
        self.acked.max(self.holds) >= self.resent
    }
}

/// A write that has no place in the log yet: its entry, the bytes that it
/// brings, and what it expects of its object and of keys of its map (3.3).
struct Write {
    entry:  Entry,
    bytes:  Option<Bytes>,
    expect: Option<Expect>,
    keys:   BTreeMap<Bytes, Expect>,
}

/// What an entry changes, to a write that expects something (3.3): its
/// object; every key of its map, which a delete takes; or one of them.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Part {
    Object,
    Keys,
    Key(Bytes),
}

/// The parts that @entry changes, each with whether it is there after it.
fn changes(entry: &Entry, bytes: Option<&Bytes>) -> Vec<(Part, bool)> {
    match entry.action {
        Action::Refused { .. } => Vec::new(),
        Action::Put | Action::Write { .. } => vec![(Part::Object, true)],
        Action::Delete { kind: Kind::Blob } => vec![(Part::Object, false)],
        Action::Delete { kind: Kind::Map } => vec![(Part::Object, false), (Part::Keys, false)],
        Action::Batch => {
            let bytes = bytes.expect("the pairs of a batch");
            let batch: Batch = wire::decode(&bytes.0, wire::VERSION).expect("a batch as this node packed it");
            let keys = batch.into_iter().map(|(key, value)| (Part::Key(key), value.is_some()));
            [(Part::Object, true)].into_iter().chain(keys).collect()
        }
    }
}

/// What the store has of an object for a write that expects something: its
/// version and that of each key asked for, or that there is no such object.
type Versions = Option<(Version, Vec<Option<Version>>)>;

#[derive(Default)]
struct Lead {
    /// G8: the log that the primary started with is committed.
    serving: bool,
    peers:   BTreeMap<NodeId, Peer>,
    /// The entries after the commit point, with the bytes of their writes,
    held:    VecDeque<(Entry, Option<Bytes>)>,
    /// how many bytes that is, with those of the writes that are parked,
    bytes:   usize,
    /// and the writes that wait for room among them.
    waiting: VecDeque<Write>,
    /// 3.3: what the entries change that the store may not have applied
    /// when it says what a write expects something of: of each part, the
    /// last entry that changed it and whether it is there after that,
    changed: BTreeMap<(ObjectId, Part), (Version, bool)>,
    /// and the parts by entry.
    changes: VecDeque<(u64, ObjectId, Vec<Part>)>,
    /// The writes that have a place and wait for the store's word on what
    /// they expect, under the number that it was asked with, each with how
    /// far the log was applied then: the store answers as of that.
    parked:  BTreeMap<u64, (Write, u64)>,
    /// The number that the store was asked for @held under, by a primary
    /// that did not write them, until it has answered.
    loading: Option<u64>,
    /// The reads that the store has yet to answer, by the number each was
    /// asked under, with the object that each is of,
    reads:   BTreeMap<u64, (RequestId, ObjectId)>,
    /// and the names for a backfill, each with where they were to begin.
    scans:   BTreeMap<u64, (NodeId, NameHash)>,
    /// The change of the group, as it is in this epoch, that the authority
    /// was asked for. Its answer is the next epoch. A learner that it was
    /// asked to promote counts from then on (3.5).
    wanted:  Option<Want>,
    /// 5: when the group will have been as it is for long enough to let it
    /// go: since this primary took it in this epoch, and since a member last
    /// started again or came back. None once that is so.
    steady:  Option<Instant>,
}

/// Where a replica is with asking the others for an object (4.3): the one
/// that it asks, whether for the second time, and whether one of them has
/// yet to say that it does not hold the object either (4.6). That is said
/// by a replica which had applied the log as far as this one had when it
/// began to ask, at @since: one that is behind may get the object back from
/// an entry that this one has behind it.
#[derive(Clone, Copy)]
struct Round {
    of:      NodeId,
    again:   bool,
    unheard: bool,
    since:   u64,
}

/// A piece that the replica is after (4.3).
enum Fetch {
    /// It is asked for, and this is when the replica has waited for long
    /// enough.
    Asked(Round, Instant),
    /// The piece as the replica that was asked had it with its log applied
    /// up to this entry. It waits until the log is applied as far here (G5).
    Came(Round, u64, Piece),
    /// The number under which the store is asked to take it, and where the
    /// next one begins if it is not the last.
    Installing(Round, u64, Option<Place>),
}

/// What the primary has of the names from a cursor on, up to @next or to the
/// last, with its log applied up to @as_of. An object that is not whole
/// there has no version.
struct Records {
    as_of:   u64,
    objects: Vec<(ObjectId, Option<Version>)>,
    next:    Option<NameHash>,
}

/// Where a backfill is with the names from its cursor on (4.4).
enum Scan {
    /// The primary is asked for them, and when it is asked again.
    Asked(Instant),
    /// They wait until the log is applied as far here as it was there (G12).
    Came(Records),
    /// The store is asked, under this number, for the names that it has,
    Reading(u64, Records),
    /// and then to list what differs and to move the cursor here.
    Moving(u64, Option<NameHash>),
}

pub struct Group {
    tuning: Tuning,
    me:     Named,
    /// Of the pool: where a name lies among the hashes.
    key:    HashKey,
    config: Config,

    /// Where each run of entries of one epoch begins. The first is the entry
    /// that the log begins after: of that one the replica holds the epoch
    /// and no more.
    epochs:   BTreeMap<u64, Epoch>,
    end:      u64,
    /// The request of each entry, and whether the entry is of a write that
    /// was refused (3.7).
    requests: BTreeMap<RequestId, (u64, bool)>,
    /// When the log came to end where, since the node started: an entry is
    /// as old as the replica has held it for certain (3.7).
    written:  VecDeque<(u64, Instant)>,
    /// Of the appends and truncations asked of the store, how many are
    /// durable; and for each that is not, how much of the log as it is now
    /// will be durable when it is.
    flushed:  u64,
    pending:  VecDeque<u64>,
    durable:  u64,
    /// How far the log is known to equal that of the primary of this epoch,
    /// and how far the primary has been told so.
    matched:  u64,
    told:     u64,
    /// The commit point, as far as the replica knows it,
    commit:   u64,
    /// and how far the store is asked to apply: all of that, or less while
    /// the replica waits for pieces (4.3).
    applied:  u64,
    /// The objects that the store has said are not whole (4.1), each with
    /// where the next piece of it is to begin (4.3): the store may have
    /// kept less, and then takes no piece from there. Of them: those that
    /// a replica is asked for; those that every replica was asked for in
    /// vain, each with when that begins again; and among these the ones of
    /// which every other replica has said that it holds none (4.6).
    listed:   BTreeMap<ObjectId, Place>,
    fetches:  BTreeMap<ObjectId, Fetch>,
    resting:  BTreeMap<ObjectId, Instant>,
    unfound:  BTreeSet<ObjectId>,
    /// The pieces that the store is asked for on behalf of other replicas,
    /// by the number each was asked under, with how far it was asked to
    /// apply the log before.
    gives:    BTreeMap<u64, (NodeId, ObjectId, u64)>,
    /// What the store says of an object is so for good when it has answered
    /// the apply that was the cause (store.md, the seam). Here are the
    /// applies that it has yet to answer, by the number each was asked
    /// under, with the entry that each begins after; and the entry up to
    /// which it has to have answered for the replica to know what it is
    /// missing: the last that came without the bytes of its write, which
    /// leaves its object missing when it is applied, or the last that was
    /// to be applied when the store spoke of an object.
    applying:  BTreeMap<u64, u64>,
    unsettled: u64,
    /// A backfill (4.4): how far among the hashes what the replica holds is
    /// held against what the primary has, and where it is with the names
    /// from there on.
    cursor:    Option<NameHash>,
    scan:      Option<Scan>,

    lead:  Option<Lead>,
    asked: u64,
}

impl Group {
    /// A replica as its store has it: new, or with what it held when the
    /// node started again.
    pub fn new(
        tuning: Tuning,
        me: Named,
        key: HashKey,
        config: Config,
        now: Instant,
        held: &Held,
        out: &mut Out,
    ) -> Group {
        let Held { loaded, log, missing } = held;
        let mut g = Group {
            tuning,
            me,
            key,
            config,
            epochs: BTreeMap::from([(loaded.base, loaded.base_epoch)]),
            end: loaded.base,
            requests: BTreeMap::new(),
            written: VecDeque::new(),
            flushed: 0,
            pending: VecDeque::new(),
            durable: loaded.end,
            matched: 0,
            told: 0,
            commit: loaded.applied,
            applied: loaded.applied,
            listed: missing.iter().map(|object| (object.clone(), Place::start(object.kind))).collect(),
            fetches: BTreeMap::new(),
            resting: BTreeMap::new(),
            unfound: BTreeSet::new(),
            gives: BTreeMap::new(),
            applying: BTreeMap::new(),
            // Which of its entries the store holds without their bytes is
            // not asked: with all of them applied, it does not matter
            unsettled: loaded.end,
            cursor: loaded.cursor,
            scan: None,
            lead: None,
            asked: 0,
        };
        log.iter().for_each(|entry| g.grow(entry));
        g.start(now, None, out);
        g
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn end(&self) -> u64 {
        self.end
    }

    pub fn durable(&self) -> u64 {
        self.durable
    }

    pub fn commit(&self) -> u64 {
        self.commit
    }

    /// P1: whether the replica may act as the group's primary,
    fn acts(&self, now: Instant, lease: Instant) -> bool {
        now < lease && self.lead.is_some()
    }

    /// and G8: whether it serves the group.
    pub fn leads(&self, now: Instant, lease: Instant) -> bool {
        now < lease && self.lead.as_ref().is_some_and(|lead| lead.serving)
    }

    pub fn deadline(&self) -> Option<Instant> {
        let names = match self.scan {
            Some(Scan::Asked(again)) => Some(again),
            _ => None,
        };
        let pieces = self.fetches.values().filter_map(|fetch| match fetch {
            Fetch::Asked(_, waited) => Some(*waited),
            _ => None,
        });
        let asks = pieces.chain(self.resting.values().copied()).chain(names);
        let Some(lead) = &self.lead else { return asks.min() };
        let waited = |node: &NodeId| lead.wanted.is_none() && self.config.spares(node);
        let slow = |node: &NodeId, peer: &Peer| peer.slow.filter(|_| waited(node)).map(|(_, at)| at);
        let peers = lead.peers.iter().flat_map(|(node, peer)| [peer.tell, peer.resend, slow(node, peer)]).flatten();
        peers.chain(asks).chain(lead.steady.filter(|_| self.config.leave)).min()
    }

    fn epoch_at(&self, seq: u64) -> Epoch {
        *self.epochs.range(..=seq).next_back().expect("an entry that the log has, or begins after").1
    }

    /// The entry that the log begins after.
    fn base(&self) -> u64 {
        *self.epochs.first_key_value().expect("where the log begins").0
    }

    /// The replica takes its role in a new epoch (P1). A primary that stays
    /// one keeps what it holds of the log and the writes that wait, and for
    /// the rest starts again (G8): what it was told and what it asked for
    /// was of the group as it was.
    fn start(&mut self, now: Instant, was: Option<Lead>, out: &mut Out) {
        let mut was = was.unwrap_or_default();
        let busy = |request: RequestId| (request, Err(Error::Busy));
        out.reply.extend(was.reads.into_values().map(|(request, _)| busy(request)));
        self.gives.clear();
        // What the store says would come while the primary may write
        // nothing (G8): the writes that are parked wait with the others
        for (write, _) in mem::take(&mut was.parked).into_values().rev() {
            was.bytes -= write.bytes.as_ref().map_or(0, |bytes| bytes.0.len());
            was.waiting.push_front(write);
        }
        if self.config.primary != Some(self.me) {
            out.reply.extend(was.waiting.into_iter().map(|write| busy(write.entry.request)));
            // What the primary before was asked for, this one is asked for
            self.scan.take_if(|scan| matches!(scan, Scan::Asked(_)));
            self.walk(now, out);
            return self.rounds(now, out);
        }
        // 3.4: a primary has applied what is committed
        self.apply_to(self.commit, out);
        let slow = (self.end > 0).then_some((self.end, now + self.tuning.slow));
        let (holds, sent, resend) = (self.commit, self.commit, Some(now));
        let (resent, reading, tell) = (0, None, None);
        let peer = Peer { acked: 0, commit: 0, filled: None, holds, sent, resent, reading, tell, resend, slow };
        let peers = self.config.replicas.keys().filter(|node| **node != self.me.node);
        let mut lead = Lead {
            serving: self.commit == self.end,
            peers: peers.map(|node| (*node, peer.clone())).collect(),
            reads: BTreeMap::new(),
            scans: BTreeMap::new(),
            wanted: None,
            steady: Some(now + self.tuning.steady),
            ..was
        };
        if !lead.serving && lead.held.is_empty() && lead.loading.is_none() {
            let tail = store::Request::ReadLog { after: self.commit, upto: self.end, payloads: true };
            lead.loading = Some(self.ask(tail, out));
        }
        self.lead = Some(lead);
        self.apply(self.commit, out);
        self.rounds(now, out);
    }

    /// The map has changed the group, or has another start of one of its
    /// replicas.
    pub fn configure(&mut self, now: Instant, config: Config, out: &mut Out) {
        let before = mem::replace(&mut self.config, config);
        if before.epoch != self.config.epoch {
            // A role belongs to one epoch (P1), and so does what was compared
            // and acknowledged in it (G7)
            (self.matched, self.told) = (0, 0);
            let was = self.lead.take();
            self.start(now, was, out);
        } else {
            // 4.2: a replica that has started again knows the commit point
            // no more, and may have lost entries that were on their way
            let started = |node: &NodeId| before.replicas.get(node) != self.config.replicas.get(node);
            // 4.1, 4.2: one whose node was down was not asked meanwhile, nor
            // sent again what it has not acknowledged
            let back = |node: &NodeId| before.down.contains(node) && !self.config.down.contains(node);
            for (node, peer) in self.lead.iter_mut().flat_map(|lead| &mut lead.peers) {
                if started(node) {
                    (peer.commit, peer.resend) = (0, Some(now));
                } else if back(node) {
                    peer.resend = Some(now);
                }
            }
            // 5: such a member may not stay
            let anew = self.config.replicas.keys().any(|node| started(node) || back(node));
            if let Some(lead) = self.lead.as_mut().filter(|_| anew) {
                lead.steady = Some(now + self.tuning.steady);
            }
            self.rounds(now, out);
        }
    }

    fn ask(&mut self, request: store::Request, out: &mut Out) -> u64 {
        self.asked += 1;
        out.ask.push((self.asked, request));
        self.asked
    }

    fn grow(&mut self, entry: &Entry) {
        if self.epoch_at(self.end) != entry.epoch {
            self.epochs.insert(self.end + 1, entry.epoch);
        }
        self.end += 1;
        self.requests.insert(entry.request, (self.end, matches!(entry.action, Action::Refused { .. })));
    }

    fn push(&mut self, now: Instant, entries: Vec<(Entry, Option<Bytes>)>, out: &mut Out) {
        for (entry, bytes) in &entries {
            self.grow(entry);
            if bytes.is_none() && !matches!(entry.action, Action::Delete { .. } | Action::Refused { .. }) {
                self.unsettled = self.end;
            }
        }
        self.pending.push_back(self.end);
        self.written.push_back((self.end, now));
        let payload = |bytes: Option<Bytes>| bytes.map_or(Payload::Absent, Payload::Inline);
        let entries = entries.into_iter().map(|(entry, bytes)| (entry, payload(bytes))).collect();
        self.ask(store::Request::Append { entries }, out);
    }

    /// 4.3: the head of the log goes, more entries at a time than the
    /// replica keeps: those that the store has applied, beyond the ones
    /// that the replica keeps, and held for longer than a client may ask for
    /// them again (3.7).
    fn trim(&mut self, now: Instant, out: &mut Out) {
        let young = self.written.partition_point(|(_, at)| *at + self.tuning.repeat <= now);
        // Of those that are as old as that, the last says it of them all
        let Some(last) = young.checked_sub(1) else { return };
        self.written.drain(..last);
        let old = self.written[0].0;
        let upto = self.answered().min(self.end.saturating_sub(self.tuning.kept)).min(old);
        if upto <= self.base() + self.tuning.kept {
            return;
        }
        let epoch = self.epoch_at(upto);
        self.epochs = self.epochs.split_off(&upto);
        self.epochs.insert(upto, epoch);
        self.requests.retain(|_, (seq, _)| *seq > upto);
        self.ask(store::Request::Trim { upto }, out);
    }

    /// G2: the entries after @end go.
    fn cut(&mut self, end: u64, out: &mut Out) {
        self.epochs.split_off(&(end + 1));
        self.end = end;
        self.requests.retain(|_, (seq, _)| *seq <= end);
        self.written.iter_mut().for_each(|(seq, _)| *seq = (*seq).min(end));
        // What was durable of the tail is durable of nothing that the log
        // has now
        self.pending.iter_mut().for_each(|durable| *durable = (*durable).min(end));
        self.pending.push_back(end);
        self.durable = self.durable.min(end);
        self.matched = self.matched.min(end);
        self.unsettled = self.unsettled.min(end);
        self.ask(store::Request::Truncate { end }, out);
    }

    /// G10: the log begins again after @base, an entry of @epoch, as the
    /// primary's does. What the replica holds it has yet to hold against
    /// what the primary has (4.4).
    fn restart(&mut self, now: Instant, base: u64, epoch: Epoch, out: &mut Out) {
        self.epochs = BTreeMap::from([(base, epoch)]);
        self.end = base;
        self.requests.clear();
        self.written.clear();
        // Of the log as it is now, nothing is durable before this is
        self.pending.iter_mut().for_each(|durable| *durable = 0);
        self.pending.push_back(base);
        self.durable = 0;
        (self.matched, self.told) = (base, 0);
        (self.commit, self.applied, self.unsettled) = (base, base, base);
        (self.cursor, self.scan) = (Some(NameHash(0)), None);
        self.ask(store::Request::Restart { base, epoch }, out);
        self.walk(now, out);
    }

    /// G5: the entries up to @point are committed, and the store applies
    /// them. A replica that waits for pieces holds back: a piece is the
    /// object as the entries up to some point left it, and the store has no
    /// use for it once a later entry has passed the object (4.3). So the
    /// replica applies as far as each piece that has come, has the store
    /// take it, and applies the rest when it waits for none. A primary
    /// holds back nothing: the reads are its own (3.4), and it changes no
    /// part of a blob that it is missing (G9), so that the piece which a
    /// member has for it is too old only until that member has applied
    /// what the primary had.
    fn apply(&mut self, point: u64, out: &mut Out) {
        self.commit = self.commit.max(point);
        if self.lead.is_some() {
            self.apply_to(self.commit, out);
        }
        let came = |(object, fetch): (&ObjectId, &Fetch)| match fetch {
            Fetch::Came(_, as_of, _) if *as_of <= self.commit => Some((*as_of, object.clone())),
            _ => None,
        };
        let mut came: Vec<(u64, ObjectId)> = self.fetches.iter().filter_map(came).collect();
        came.sort();
        for (as_of, object) in came {
            self.apply_to(as_of, out);
            let Some(Fetch::Came(round, _, piece)) = self.fetches.remove(&object) else {
                unreachable!("a piece that came")
            };
            let next = piece.next.clone();
            let asked = self.ask(store::Request::Install { name: object.name.clone(), as_of, piece }, out);
            self.fetches.insert(object, Fetch::Installing(round, asked, next));
        }
        if self.fetches.is_empty() {
            self.apply_to(self.commit, out);
        }
        // 4.4, G12: what the primary has of the next names is held against
        // what is here when the log is applied as far here as it was there
        let applied = self.applied;
        let reached = |scan: &mut Scan| matches!(scan, Scan::Came(records) if records.as_of <= applied);
        if let Some(Scan::Came(records)) = self.scan.take_if(reached) {
            let from = self.cursor.expect("a backfill");
            let asked = self.ask(store::Request::Scan { from, limit: self.tuning.names }, out);
            self.scan = Some(Scan::Reading(asked, records));
        }
    }

    fn apply_to(&mut self, upto: u64, out: &mut Out) {
        if upto > self.applied {
            let asked = self.ask(store::Request::Apply { upto }, out);
            self.applying.insert(asked, mem::replace(&mut self.applied, upto));
        }
    }

    /// 4.1: whether the replica holds every object as the entries leave it
    /// that it has compared with the primary's, and a crash would leave it
    /// so. No backfill is under way, the store lists none as missing and
    /// takes no piece, and it has answered as far as it has to. What it
    /// holds beyond those entries may be the tail of a primary that is one
    /// no more, which is never applied.
    fn complete(&self) -> bool {
        let whole = self.cursor.is_none() && self.listed.is_empty() && self.fetches.is_empty();
        whole && self.answered() >= self.unsettled.min(self.matched)
    }

    /// How far the store has said that the log is applied.
    fn answered(&self) -> u64 {
        self.applying.first_key_value().map_or(self.applied, |(_, after)| *after)
    }

    /// 3.7: the node may have been stopped, and then what was sent to it
    /// meanwhile has waited for it. The entries that the replica holds are
    /// as old as the next one that it writes.
    pub fn stopped(&mut self) {
        self.written.clear();
    }

    /// The store's word that @object is not whole, or is whole again (4.1).
    pub fn whole(&mut self, now: Instant, object: ObjectId, whole: bool, out: &mut Out) {
        self.unsettled = self.unsettled.max(self.applied);
        if !whole {
            let first = Place::start(object.kind);
            self.listed.insert(object, first);
        } else if self.listed.remove(&object).is_some() {
            self.resting.remove(&object);
            self.unfound.remove(&object);
            if !matches!(self.fetches.get(&object), Some(Fetch::Installing(..))) {
                // An entry made it whole, and there is no use for the piece
                self.fetches.remove(&object);
                self.apply(self.commit, out);
            }
        }
        self.fetch(now, out);
    }

    /// The primary, for a replica that is not it.
    fn primary(&self) -> Option<Named> {
        self.config.primary.filter(|primary| *primary != self.me)
    }

    /// 4.4: the primary is asked for the names that it has from the cursor
    /// on.
    fn walk(&mut self, now: Instant, out: &mut Out) {
        let (Some(from), None, Some(primary)) = (self.cursor, &self.scan, self.primary()) else { return };
        out.send.push((primary.node, Body::Scan { from }));
        self.scan = Some(Scan::Asked(now + self.tuning.resend));
    }

    /// How many pieces are under way.
    pub fn fetching(&self) -> usize {
        self.fetches.len()
    }

    /// 4.6: the objects that are missing here, and of which every other
    /// replica has said that it holds none.
    pub fn unfound(&self) -> &BTreeSet<ObjectId> {
        &self.unfound
    }

    /// The objects that the replica is missing and has yet to ask for.
    fn unasked_for(&self) -> impl Iterator<Item = &ObjectId> {
        self.listed.keys().filter(|object| !self.fetches.contains_key(*object) && !self.resting.contains_key(*object))
    }

    pub fn unasked(&self) -> bool {
        self.unasked_for().next().is_some()
    }

    /// 4.3: the replicas that are asked for what is missing here, in their
    /// order: the primary, the other members in sync, the learners. One
    /// whose node the map has down is not asked.
    fn sources(&self) -> Vec<NodeId> {
        let primary = self.config.primary.map(|named| named.node);
        let asked = |node: &&NodeId| **node != self.me.node && !self.config.down.contains(*node);
        let mut sources: Vec<NodeId> = self.config.replicas.keys().filter(asked).copied().collect();
        sources.sort_by_key(|node| (Some(*node) != primary, !self.config.in_sync(node)));
        sources
    }

    /// 4.3: what is missing is asked for, a few objects at a time, of the
    /// first replica that may hold it.
    pub fn fetch(&mut self, now: Instant, out: &mut Out) {
        let room = self.tuning.pieces.min(out.room).saturating_sub(self.fetches.len());
        let (first, since) = (self.sources().first().copied(), self.applied);
        for object in self.unasked_for().take(room).cloned().collect::<Vec<_>>() {
            match first {
                Some(of) => self.ask_of(now, object, Round { of, again: false, unheard: false, since }, out),
                None => self.rest(now, object, false, out),
            }
        }
    }

    fn ask_of(&mut self, now: Instant, object: ObjectId, round: Round, out: &mut Out) {
        out.send.push((round.of, Body::Fetch { object: object.clone(), from: self.listed[&object].clone() }));
        self.fetches.insert(object, Fetch::Asked(round, now + self.tuning.resend));
    }

    /// 4.3: the replica that was asked for @object has not given it, and the
    /// next one is asked. @said: it holds none either. Of one that has not
    /// said so, the object may yet come (4.6).
    fn follow(&mut self, now: Instant, object: ObjectId, round: Round, said: bool, out: &mut Out) {
        let unheard = round.unheard || !said;
        let sources = self.sources();
        // One that the group has no more was asked of the group as it was
        let next = sources.iter().position(|node| *node == round.of).map_or(0, |at| at + 1);
        match sources.get(next) {
            Some(of) => self.ask_of(now, object, Round { of: *of, again: false, unheard, ..round }, out),
            None => self.rest(now, object, unheard, out),
        }
    }

    /// 4.3: every replica was asked for @object in vain, and is asked again
    /// when a slow one has had its time. 4.6: until then the object is
    /// unfound, if each replica of the group has said that it holds none.
    /// One on a node that the map has down is not asked, and may hold it.
    fn rest(&mut self, now: Instant, object: ObjectId, unheard: bool, out: &mut Out) {
        let down = self.config.down.iter().any(|node| *node != self.me.node);
        if unheard || down {
            self.unfound.remove(&object);
        } else {
            self.unfound.insert(object.clone());
        }
        self.resting.insert(object, now + self.tuning.slow);
        // G5: if it waits for no piece now, it applies what it held back. No
        // commit point comes to have it do so in a group that is at rest
        self.apply(self.commit, out);
    }

    /// 4.3: the group is another, and what is missing is asked of it as it is
    /// now, from the first: a replica may be there that was not.
    fn rounds(&mut self, now: Instant, out: &mut Out) {
        self.fetches.retain(|_, fetch| match fetch {
            Fetch::Asked(..) => false,
            // 4.6: if the store does not take the piece, the replicas that
            // are asked after its giver are not all that may hold the object
            Fetch::Came(round, ..) | Fetch::Installing(round, ..) => {
                round.unheard = true;
                true
            }
        });
        self.resting.clear();
        self.unfound.clear();
        self.fetch(now, out);
    }

    /// The store's word that the first @count of the appends and truncations
    /// asked of it are durable.
    pub fn flushed(&mut self, now: Instant, lease: Instant, count: u64, out: &mut Out) {
        while self.flushed < count {
            let Some(durable) = self.pending.pop_front() else { break };
            self.flushed += 1;
            self.durable = durable;
        }
        if self.matched.min(self.durable) > self.told {
            self.acknowledge(out);
        }
        self.advance(now, lease, out);
    }

    /// G3: the primary is told how far the log is durable and compared with
    /// its own. That is not the end of the log, which may have a tail that
    /// an earlier primary left.
    fn acknowledge(&mut self, out: &mut Out) {
        let Some(primary) = self.primary() else { return };
        self.told = self.matched.min(self.durable);
        out.send.push((primary.node, Body::Ack { end: self.told, commit: self.commit, complete: self.complete() }));
    }

    /// A message of the epoch that the group is in, from @from in the start
    /// of its node that is @incarnation.
    pub fn step(
        &mut self,
        now: Instant,
        lease: Instant,
        from: NodeId,
        incarnation: Incarnation,
        body: Body,
        out: &mut Out,
    ) {
        let known = self.config.replicas.get(&from).is_some_and(|(_, start)| *start == incarnation);
        match body {
            Body::Append { prev, prev_epoch, entries, commit } => {
                let named = Named { node: from, incarnation };
                if self.config.primary == Some(named) && named != self.me {
                    self.appended(now, prev, prev_epoch, entries, commit, out);
                }
            }
            Body::Ack { end, commit, complete } => {
                let Some(lead) = &mut self.lead else { return };
                let learns = self.config.learns(&from) && lead.wanted != Some(Want::Promote(from));
                let Some(peer) = lead.peers.get_mut(&from) else { return };
                // What it has not compared with this log it cannot speak of
                if !known || end > self.end {
                    return;
                }
                peer.acked = peer.acked.max(end);
                peer.sent = peer.sent.max(peer.acked);
                peer.commit = peer.commit.max(commit);
                peer.filled = peer.filled.max(complete.then_some(end));
                // 4.1: a learner is asked until it is to be promoted. That
                // it is complete it does not say unasked
                let behind = peer.acked < self.end || peer.commit < self.commit;
                peer.resend = (behind || learns).then_some(now + self.tuning.resend);
                if peer.slow.is_some_and(|(seq, _)| peer.acked >= seq) {
                    peer.slow = (peer.acked < self.end).then_some((self.end, now + self.tuning.slow));
                }
                // 4.3: one that is brought up to date is sent the next
                // entries when it has those before
                if peer.acked == peer.sent && peer.sent < self.end {
                    self.feed(now, lease, from, out);
                }
                self.advance(now, lease, out);
            }
            Body::Position { end, runs } => {
                let (joins, last) = (self.joins(end, &runs), self.end);
                let begins = runs.first_key_value().map_or(0, |(seq, _)| *seq);
                let peer = self.lead.as_mut().and_then(|lead| lead.peers.get_mut(&from));
                let Some(peer) = peer.filter(|_| known) else { return };
                // It holds less than it was taken to: up to where its log
                // joins this one, or nothing that this one has (4.4). Or its
                // log begins after what it was taken to hold, and it can take
                // nothing that is sent from there
                let holds = joins.unwrap_or(peer.acked);
                // 4.2: or less than it was sent as the entries were written.
                // One of them did not come, or came before another, and it
                // took none from there on
                let lost = holds < peer.sent && peer.in_step();
                if holds >= peer.acked && (holds < peer.holds || peer.holds < begins || lost) {
                    (peer.holds, peer.sent, peer.resent) = (holds, holds, last);
                    peer.resend = Some(now + self.tuning.resend);
                    self.feed(now, lease, from, out);
                }
            }
            Body::Fetch { object, from: at } => {
                // What a store holds whole is the object as entries that are
                // committed left it, whoever leads, lease or no lease
                if known && at.kind() == object.kind {
                    let limit = self.tuning.piece;
                    let asked = self.ask(store::Request::Fetch { object: object.clone(), from: at, limit }, out);
                    self.gives.insert(asked, (from, object, self.applied));
                }
            }
            Body::Piece { object, piece } => {
                let asked = |fetch: &&Fetch| matches!(fetch, Fetch::Asked(round, _) if round.of == from);
                let Some(Fetch::Asked(round, _)) = self.fetches.get(&object).filter(asked).filter(|_| known) else {
                    return;
                };
                let round = *round;
                match piece {
                    // One that was asked for before, and has come already
                    Ok((_, piece)) if self.listed.get(&object) != Some(&piece.from) => {}
                    Ok((as_of, piece)) => {
                        self.fetches.insert(object, Fetch::Came(round, as_of, piece));
                        self.apply(self.commit, out);
                    }
                    // 4.6: it is behind, and is asked once more when it may
                    // have applied what this replica had
                    Err(as_of) if as_of < round.since && !round.again => {
                        self.fetches.insert(object, Fetch::Asked(round, now + self.tuning.resend));
                    }
                    Err(as_of) => {
                        self.fetches.remove(&object);
                        self.follow(now, object, round, as_of >= round.since, out);
                        self.fetch(now, out);
                    }
                }
            }
            Body::Offer { base, epoch } => {
                let primary = self.config.primary == Some(Named { node: from, incarnation });
                if !primary || !self.config.learns(&self.me.node) {
                    return;
                }
                let begins = self.base();
                if (begins..=self.end).contains(&base) && self.epoch_at(base) == epoch {
                    // G11: it holds that entry, and is sent what follows. Of
                    // one that is not durable yet the store has to say so
                    // first: told now, the primary would offer it once more
                    self.matched = self.matched.max(base);
                    if self.durable >= base {
                        self.acknowledge(out);
                    }
                } else if base > begins && self.commit <= base {
                    self.restart(now, base, epoch, out);
                } else {
                    // G11: the offer is old. This log begins later
                    self.position(out);
                }
            }
            Body::Scan { from: cursor } => {
                // As with a piece: what the store has is committed
                if known && self.lead.is_some() {
                    let asked = self.ask(store::Request::Scan { from: cursor, limit: self.tuning.names }, out);
                    self.lead.as_mut().expect("it leads").scans.insert(asked, (from, cursor));
                }
            }
            Body::Records { from: cursor, as_of, objects, next } => {
                let primary = self.config.primary == Some(Named { node: from, incarnation });
                let asked = matches!(self.scan, Some(Scan::Asked(_))) && self.cursor == Some(cursor);
                // G12: one that had applied less than this log begins after
                // is asked again
                if primary && asked && as_of >= self.base() {
                    self.scan = Some(Scan::Came(Records { as_of, objects, next }));
                    self.apply(self.commit, out);
                }
            }
        }
    }

    /// 4.3: the last entry that a log holds as this one does, if its runs are
    /// @runs and it ends at @end: the last at which both have an entry of the
    /// same epoch, since the logs are equal up to such an entry (I2).
    fn joins(&self, end: u64, runs: &BTreeMap<u64, Epoch>) -> Option<u64> {
        let begins = *self.epochs.first_key_value()?.0.max(runs.first_key_value()?.0);
        let mut seq = self.end.min(end);
        while seq >= begins {
            let (mine, theirs) = (self.epochs.range(..=seq).next_back()?, runs.range(..=seq).next_back()?);
            if mine.1 == theirs.1 {
                return Some(seq);
            }
            // The two differ from where the later of these runs begins
            seq = mine.0.max(theirs.0).checked_sub(1)?;
        }
        None
    }

    /// 4.3: the primary is told where this log is, as a crash would leave
    /// it, and finds where the two join.
    fn position(&self, out: &mut Out) {
        let runs = self.epochs.range(..=self.durable).map(|(seq, epoch)| (*seq, *epoch)).collect();
        let primary = self.config.primary.expect("the primary that sent it").node;
        out.send.push((primary, Body::Position { end: self.durable, runs }));
    }

    /// G2, of entries from the primary of the epoch that the replica is in
    /// (G7).
    fn appended(
        &mut self,
        now: Instant,
        prev: u64,
        prev_epoch: Epoch,
        entries: Vec<(Entry, Option<Bytes>)>,
        commit: u64,
        out: &mut Out,
    ) {
        if prev < self.base() || prev > self.end || self.epoch_at(prev) != prev_epoch {
            return self.position(out);
        }
        let mut last = prev + entries.len() as u64;
        let held = |seq: u64, entry: &Entry| seq <= self.end && self.epoch_at(seq) == entry.epoch;
        if let Some(new) = (prev + 1..).zip(&entries).position(|(seq, (entry, _))| !held(seq, entry)) {
            let keep = prev + new as u64;
            if keep < self.end {
                // Nothing at or below the commit point goes, and no primary
                // that follows the rules asks for it (I3)
                if keep < self.commit {
                    return;
                }
                self.cut(keep, out);
            }
            // G9: the replica takes no change of part of a blob that it has
            // yet to fetch, nor what follows it. One that is committed waits
            // for no replica, and is taken as it comes; and so is one whose
            // blob is unfound to it, which no fetch brings back: it changes
            // nothing where the blob is missing, and a group that waited for
            // it would wait for good
            let short = |(seq, (entry, _)): (u64, &(Entry, Option<Bytes>))| {
                seq > commit && self.short(entry) == Some(Error::Busy)
            };
            let take = (keep + 1..).zip(&entries[new..]).position(short).unwrap_or(entries.len() - new);
            last = keep + take as u64;
            if take > 0 {
                self.push(now, entries.into_iter().skip(new).take(take).collect(), out);
            }
        }
        self.matched = self.matched.max(last);
        // Beyond what was compared, the log may be another's
        self.apply(commit.min(last), out);
        self.acknowledge(out);
    }

    fn advance(&mut self, now: Instant, lease: Instant, out: &mut Out) {
        if self.acts(now, lease) {
            self.settle(now, out);
            self.want(now, out);
        }
    }

    /// G4 and G6: what every member of the in-sync set has made durable is
    /// committed, and whoever asked for it is told.
    fn settle(&mut self, now: Instant, out: &mut Out) {
        let Group { config, lead, .. } = self;
        let lead = lead.as_mut().expect("it leads");
        // The minimum of G4 is of the members, up or down: one that the map
        // has down and that acknowledges holds the entry all the same
        let members = config.replicas.keys().filter(|node| config.in_sync(node)).count();
        if members < config.min as usize || lead.loading.is_some() {
            return;
        }
        // 3.5: with the learner that is to be promoted, which is a member
        // as soon as the map has it so
        let counts = |node: &NodeId| config.in_sync(node) || lead.wanted == Some(Want::Promote(*node));
        let others = lead.peers.iter().filter(|(node, _)| counts(node)).map(|(_, peer)| peer.acked);
        let point = others.fold(self.durable, u64::min);
        // G8: with the log that it started with committed, the primary serves
        lead.serving |= point == self.end;
        for seq in self.commit + 1..=point {
            let (entry, bytes) = lead.held.pop_front().expect("the entries after the commit point");
            lead.bytes -= bytes.map_or(0, |bytes| bytes.0.len());
            // What is committed before that is answered when it is asked for
            // again (3.6)
            if lead.serving {
                let done = match entry.action {
                    Action::Refused { .. } => Done::Refused,
                    _ => Done::Written { version: Version { epoch: entry.epoch, seq } },
                };
                out.reply.push((entry.request, Ok(done)));
            }
        }
        if point > self.commit {
            // The others learn of it with the next entry, or by itself if
            // none follows soon (3.3)
            let soon = now + self.tuning.idle;
            lead.peers.values_mut().for_each(|peer| peer.tell = peer.tell.or(Some(soon)));
        }
        self.apply(point, out);
        self.forget();
        while self.room() {
            let Some(write) = self.lead.as_mut().and_then(|lead| lead.waiting.pop_front()) else { break };
            match self.short(&write.entry) {
                Some(error) => out.reply.push((write.entry.request, Err(error))),
                None => self.write(now, write, None, out),
            }
        }
    }

    /// What a client is told of an object that is not whole here. It asks
    /// again when the object has been fetched; one that no replica holds is
    /// unfound (4.6).
    fn lacks(&self, object: &ObjectId) -> Error {
        if self.unfound.contains(object) { Error::Unfound } else { Error::Busy }
    }

    /// G9: what a change of part of a blob is told while the blob is not
    /// whole here.
    fn short(&self, entry: &Entry) -> Option<Error> {
        let Action::Write { .. } = entry.action else { return None };
        let blob = ObjectId { kind: Kind::Blob, name: entry.name.clone() };
        self.listed.contains_key(&blob).then(|| self.lacks(&blob))
    }

    /// What a write is told that the primary does not take.
    fn turns_away(&self, entry: &Entry) -> Option<Error> {
        if self.config.up().count() < self.config.min as usize {
            // It could not commit it, and has no member taken out for it
            Some(Error::BelowMinimum)
        } else if self.leaves() {
            // It takes on nothing more, so that it can let the group go
            Some(Error::Busy)
        } else {
            self.short(entry)
        }
    }

    /// 3.3: whether @write finds what it expects, as the entries of the log
    /// leave it: by what the last of them change, and for the rest by what
    /// the store has, @held. None if it takes the store's word and there is
    /// none.
    fn finds(&self, write: &Write, held: Option<&Versions>) -> Option<bool> {
        let lead = self.lead.as_ref().expect("it leads");
        let object = write.entry.object();
        let changed = |part: Part| lead.changed.get(&(object.clone(), part));
        let version = |(version, there): &(Version, bool)| there.then_some(*version);
        let of_object = || match changed(Part::Object) {
            Some(change) => Some(version(change)),
            None => held.map(|held| held.as_ref().map(|(version, _)| *version)),
        };
        // The keys of a map that was deleted are gone, but for those that a
        // batch has set since
        let deleted = changed(Part::Keys).map(|(version, _)| version.seq);
        let of_key = |at: usize, key: &Bytes| match changed(Part::Key(key.clone())) {
            Some(change) if deleted.is_none_or(|deleted| change.0.seq > deleted) => Some(version(change)),
            _ if deleted.is_some() => Some(None),
            _ => held.map(|held| held.as_ref().and_then(|(_, keys)| keys[at])),
        };
        let of_keys = write.keys.iter().enumerate().map(|(at, (key, expect))| Some(expect.holds(of_key(at, key)?)));
        let holds = write.expect.map(|expect| Some(expect.holds(of_object()?))).into_iter().chain(of_keys);
        let mut known = Some(true);
        for holds in holds {
            match holds {
                Some(false) => return Some(false),
                Some(true) => {}
                None => known = None,
            }
        }
        known
    }

    /// 3.3: what an entry changes the store has when it has applied the
    /// entry, and has answered every write that asked it before that.
    fn forget(&mut self) {
        let lead = self.lead.as_mut().expect("it leads");
        let known = lead.parked.values().map(|(_, applied)| *applied).fold(self.applied, u64::min);
        while lead.changes.front().is_some_and(|(seq, ..)| *seq <= known) {
            let (seq, object, parts) = lead.changes.pop_front().expect("what an entry changes");
            for part in parts {
                let part = (object.clone(), part);
                if lead.changed.get(&part).is_some_and(|(last, _)| last.seq == seq) {
                    lead.changed.remove(&part);
                }
            }
        }
    }

    /// 3.5: one change of the group at a time. A member that the map has
    /// down, or that has kept an entry waiting for too long, is to leave the
    /// in-sync set if the group commits without it; a learner that is
    /// complete as what is committed leaves it is to come in; and a primary
    /// that is to let the group go does so when it has nothing left to
    /// commit.
    fn want(&mut self, now: Instant, out: &mut Out) {
        let (idle, leaves) = (self.commit == self.end, self.leaves());
        let Group { config, lead, .. } = self;
        let lead = lead.as_mut().expect("it leads");
        let late = |peer: &Peer| peer.slow.is_some_and(|(_, at)| at <= now);
        let lost = |node: &NodeId, peer: &Peer| config.spares(node) && (config.down.contains(node) || late(peer));
        let shrink = lead.peers.iter().find(|(node, peer)| lost(node, peer)).map(|(node, _)| Want::Shrink(*node));
        // A primary that has yet to serve may know a lower commit point
        // than the one before it reached
        let upto = if lead.serving { self.commit } else { self.end };
        let filled = |node: &NodeId, peer: &Peer| config.learns(node) && peer.filled.is_some_and(|at| at >= upto);
        let promote = lead.peers.iter().find(|(node, peer)| filled(node, peer)).map(|(node, _)| Want::Promote(*node));
        let release = (leaves && idle).then_some(Want::Release);
        if lead.wanted.is_none() {
            lead.wanted = shrink.or(promote).or(release);
            out.want.extend(lead.wanted);
        }
    }

    /// 5: whether the primary is to let the group go: a member that is to
    /// lead before it is in sync and up, and the group has been as it is for
    /// a while.
    fn leaves(&self) -> bool {
        self.config.leave && self.lead.as_ref().is_some_and(|lead| lead.steady.is_none())
    }

    /// Whether the primary may write another entry: it serves (G8), the
    /// members are up that it takes to commit one (3.5), and it has room for
    /// one among those that are not committed. A write that is parked has
    /// its place among them.
    fn room(&self) -> bool {
        let fits = |lead: &Lead| {
            lead.held.len() + lead.parked.len() < self.tuning.window && lead.bytes < self.tuning.bytes
        };
        let enough = self.config.up().count() >= self.config.min as usize;
        self.lead.as_ref().is_some_and(|lead| lead.serving && enough && fits(lead))
    }

    /// G1: an entry of this epoch after the last, sent at once to every
    /// replica while the store makes it durable here. 3.3: a write that
    /// does not find what it expects gets an entry that changes nothing;
    /// one of which the store has to say what it finds is parked until the
    /// store has.
    fn write(&mut self, now: Instant, write: Write, held: Option<Versions>, out: &mut Out) {
        let (entry, bytes) = match self.finds(&write, held.as_ref()) {
            Some(true) => (write.entry, write.bytes),
            Some(false) => (Entry { action: Action::Refused { kind: write.entry.action.kind() }, ..write.entry }, None),
            None => {
                let keys = write.keys.keys().cloned().collect();
                let asked = self.ask(store::Request::Versions { object: write.entry.object(), keys }, out);
                let lead = self.lead.as_mut().expect("it leads");
                lead.bytes += write.bytes.as_ref().map_or(0, |bytes| bytes.0.len());
                lead.parked.insert(asked, (write, self.applied));
                return;
            }
        };
        // It may have waited since the epoch before
        let entry = Entry { epoch: self.config.epoch, ..entry };
        let (prev, prev_epoch, commit) = (self.end, self.epoch_at(self.end), self.commit);
        self.push(now, vec![(entry.clone(), bytes.clone())], out);
        let slow = (self.end, now + self.tuning.slow);
        let lead = self.lead.as_mut().expect("it leads");
        let (object, version, mut parts) = (entry.object(), Version { epoch: entry.epoch, seq: self.end }, Vec::new());
        for (part, there) in changes(&entry, bytes.as_ref()) {
            lead.changed.insert((object.clone(), part.clone()), (version, there));
            parts.push(part);
        }
        lead.changes.push_back((self.end, object, parts));
        for (node, peer) in &mut lead.peers {
            // One that is brought up to date is sent what it lacks first
            if peer.sent == prev && peer.in_step() {
                let entries = vec![(entry.clone(), bytes.clone())];
                out.send.push((*node, Body::Append { prev, prev_epoch, entries, commit }));
                (peer.sent, peer.tell) = (prev + 1, None);
            }
            if !self.config.down.contains(node) {
                peer.resend = peer.resend.or(Some(now + self.tuning.resend));
            }
            peer.slow = peer.slow.or(Some(slow));
        }
        lead.bytes += bytes.as_ref().map_or(0, |bytes| bytes.0.len());
        lead.held.push_back((entry, bytes));
    }

    /// What a client asks of the group's primary (3.3, 3.4).
    pub fn request(&mut self, now: Instant, lease: Instant, id: RequestId, op: Op, out: &mut Out) {
        if !self.leads(now, lease) {
            return out.reply.push((id, Err(Error::Busy)));
        }
        let object = op.object();
        let none = BTreeMap::new();
        let (name, action, bytes, expect, keys) = match op {
            Op::Put { name, data, expect } => (name, Action::Put, Some(data), expect, none),
            Op::Write { name, at, data, expect } => (name, Action::Write { at }, Some(data), expect, none),
            Op::Delete { object, expect } => (object.name, Action::Delete { kind: object.kind }, None, expect, none),
            Op::Batch { name, batch, expect, keys } => {
                (name, Action::Batch, Some(Bytes(wire::encode(&batch, wire::VERSION))), expect, keys)
            }
            Op::Read { name, at, len } => return self.read(id, object, store::Request::Read { name, at, len }, out),
            Op::Stat { object: of } => return self.read(id, object, store::Request::Stat { object: of }, out),
            Op::Get { name, keys } => return self.read(id, object, store::Request::Get { name, keys }, out),
            Op::Scan { name, from, to, limit } => {
                return self.read(id, object, store::Request::ScanKeys { name, from, to, limit }, out);
            }
        };
        // 3.7: a request has one entry, and one answer
        if let Some((seq, refused)) = self.requests.get(&id) {
            if *seq <= self.commit {
                let version = Version { epoch: self.epoch_at(*seq), seq: *seq };
                out.reply.push((id, Ok(if *refused { Done::Refused } else { Done::Written { version } })));
            }
            return;
        }
        let lead = self.lead.as_ref().expect("it leads");
        let parked = lead.parked.values().map(|(write, _)| write);
        if lead.waiting.iter().chain(parked).any(|write| write.entry.request == id) {
            return;
        }
        let entry = Entry { epoch: self.config.epoch, request: id, name, action };
        let write = Write { entry, bytes, expect, keys };
        if let Some(error) = self.turns_away(&write.entry) {
            out.reply.push((id, Err(error)));
        } else if self.room() {
            self.write(now, write, None, out);
        } else if lead.waiting.len() < self.tuning.queue {
            self.lead.as_mut().expect("it leads").waiting.push_back(write);
        } else {
            out.reply.push((id, Err(Error::Busy)));
        }
    }

    /// 3.4: the store is asked at once. It has been asked to apply whatever
    /// is committed, so what it reads has every entry that was answered.
    fn read(&mut self, id: RequestId, object: ObjectId, request: store::Request, out: &mut Out) {
        let lead = self.lead.as_ref().expect("it leads");
        // One that comes again while the store has it has that one's answer
        if lead.reads.values().any(|(read, _)| *read == id) {
            return;
        }
        if lead.reads.len() >= self.tuning.queue {
            return out.reply.push((id, Err(Error::Busy)));
        }
        let asked = self.ask(request, out);
        self.lead.as_mut().expect("it leads").reads.insert(asked, (id, object));
    }

    /// What the store answers to the request that was asked under @asked.
    pub fn answer(&mut self, now: Instant, lease: Instant, asked: u64, answer: Answer, out: &mut Out) {
        if self.applying.remove(&asked).is_some() {
            return self.trim(now, out);
        }
        if let Answer::Installed(taken) = answer {
            let under = |fetch: &Fetch| matches!(fetch, Fetch::Installing(_, under, _) if *under == asked);
            let object = self.fetches.iter().find(|(_, fetch)| under(fetch)).map(|(object, _)| object.clone());
            let piece = object.and_then(|object| Some((self.fetches.remove(&object)?, object)));
            // One that an entry has made whole meanwhile is fetched no more
            match piece.filter(|(_, object)| self.listed.contains_key(object)) {
                // 4.3: the one that gave this piece is asked for the next
                Some((Fetch::Installing(round, _, Some(next)), object)) if taken => {
                    self.listed.insert(object.clone(), next);
                    self.ask_of(now, object, Round { again: false, ..round }, out);
                }
                // 4.3: the piece was too old, or the store has not kept
                // what it took before, and the object begins anew. The
                // replica that gave the piece has not applied what this one
                // has, and is asked once more when it may have; after that,
                // the next one is
                Some((Fetch::Installing(round, ..), object)) if !taken => {
                    self.listed.insert(object.clone(), Place::start(object.kind));
                    if round.again {
                        self.follow(now, object, round, false, out);
                    } else {
                        self.fetches.insert(object, Fetch::Asked(round, now + self.tuning.resend));
                    }
                }
                _ => {}
            }
            self.apply(self.commit, out);
            return self.fetch(now, out);
        }
        let scans = |scan: &mut Scan| {
            matches!(scan, Scan::Reading(under, _) | Scan::Moving(under, _) if *under == asked)
        };
        match self.scan.take_if(scans) {
            Some(Scan::Reading(_, theirs)) => {
                let Answer::Scan { objects: mine, next, .. } = answer else { return };
                // As far as both go: what hashes below where the shorter stops
                let upto = match (theirs.next, next) {
                    (Some(theirs), Some(mine)) => Some(theirs.min(mine)),
                    (theirs, mine) => theirs.or(mine),
                };
                let within = |object: &ObjectId| upto.is_none_or(|upto| object.hash(&self.key) < upto);
                let theirs: BTreeMap<ObjectId, Option<Version>> =
                    theirs.objects.into_iter().filter(|(object, _)| within(object)).collect();
                let mine: BTreeMap<ObjectId, Result<Version, Missing>> =
                    mine.into_iter().filter(|(object, _)| within(object)).collect();
                let differs = |object: &&ObjectId| match (mine.get(*object), theirs.get(*object)) {
                    // What is listed is fetched, whatever the other has (G12)
                    (Some(Err(Missing)), _) => false,
                    (Some(Ok(mine)), Some(Some(theirs))) => mine != theirs,
                    // Only one of the two has it, or the other not whole
                    _ => true,
                };
                let names: BTreeSet<&ObjectId> = mine.keys().chain(theirs.keys()).collect();
                for object in names.into_iter().filter(differs).cloned().collect::<Vec<_>>() {
                    self.ask(store::Request::Differs { object }, out);
                }
                let moved = self.ask(store::Request::Scanned { upto }, out);
                self.scan = Some(Scan::Moving(moved, upto));
                return;
            }
            // The cursor is where the store has it, for good
            Some(Scan::Moving(_, upto)) => {
                self.cursor = upto;
                return self.walk(now, out);
            }
            _ => {}
        }
        if let Some((to, object, applied)) = self.gives.remove(&asked) {
            let Answer::Fetched(found) = answer else { return };
            return out.send.push((to, Body::Piece { object, piece: found.map_err(|_| applied) }));
        }
        let acts = self.acts(now, lease);
        let Some(lead) = &mut self.lead else { return };
        if lead.loading == Some(asked) {
            let Answer::Log(log) = answer else { return };
            lead.loading = None;
            lead.bytes = log.iter().flat_map(|(_, bytes)| bytes).map(|bytes| bytes.0.len()).sum();
            lead.held = log.into();
            lead.peers.values_mut().for_each(|peer| peer.resend = Some(now));
            return self.tick(now, lease, out);
        }
        let reads = |peer: &Peer| peer.reading.is_some_and(|(read, ..)| read == asked);
        if let Some((to, peer)) = lead.peers.iter_mut().find(|(_, peer)| reads(peer)) {
            let (Some((_, prev, prev_epoch)), Answer::Log(entries)) = (peer.reading.take(), answer) else { return };
            if acts {
                peer.sent = peer.sent.max(prev + entries.len() as u64);
                out.send.push((*to, Body::Append { prev, prev_epoch, entries, commit: self.commit }));
            }
            return;
        }
        if let Some((to, from)) = lead.scans.remove(&asked) {
            let Answer::Scan { as_of, objects, next } = answer else { return };
            let objects = objects.into_iter().map(|(object, version)| (object, version.ok())).collect();
            return out.send.push((to, Body::Records { from, as_of, objects, next }));
        }
        if let Some((write, _)) = lead.parked.remove(&asked) {
            lead.bytes -= write.bytes.as_ref().map_or(0, |bytes| bytes.0.len());
            let id = write.entry.request;
            let turned = if self.leads(now, lease) { self.turns_away(&write.entry) } else { Some(Error::Busy) };
            match (turned, answer) {
                (Some(error), _) => out.reply.push((id, Err(error))),
                // It has its place: the store's word is held against what
                // the log has taken since it was asked
                (None, Answer::Versions(Ok(held))) => self.write(now, write, Some(held), out),
                // The object is not whole here, and no entry that the store
                // had yet to apply says what the write would find
                (None, _) => out.reply.push((id, Err(self.lacks(&write.entry.object())))),
            }
            return self.advance(now, lease, out);
        }
        let Some((id, object)) = lead.reads.remove(&asked) else { return };
        let done = match answer {
            // A node that was stopped for a while finds here that its lease
            // has run out (10): another may lead by now, and have written
            _ if !self.leads(now, lease) => Err(Error::Busy),
            Answer::Read(Ok(blob)) => Ok(Done::Read { blob }),
            Answer::Stat(Ok(object)) => Ok(Done::Stat { object }),
            Answer::Got(Ok(values)) => Ok(Done::Got { values }),
            Answer::Keys(Ok(keys)) => Ok(Done::Keys { keys }),
            // 4.6: the object is not whole here
            _ => Err(self.lacks(&object)),
        };
        out.reply.push((id, done));
    }

    /// @to is sent the entries after those that it was sent, with the commit
    /// point. What is not committed the primary holds. The rest the store
    /// has, a few entries at a time, and without the bytes of their writes:
    /// it is applied (4.3).
    fn feed(&mut self, now: Instant, lease: Instant, to: NodeId, out: &mut Out) {
        let (commit, end, acts) = (self.commit, self.end, self.acts(now, lease));
        let Some(lead) = self.lead.as_mut().filter(|lead| acts && lead.loading.is_none()) else { return };
        let peer = lead.peers.get_mut(&to).expect("a peer");
        let prev = peer.sent;
        if prev >= commit {
            let entries = lead.held.iter().skip((prev - commit) as usize).cloned().collect();
            peer.sent = end;
            out.send.push((to, Body::Append { prev, prev_epoch: self.epoch_at(prev), entries, commit }));
        } else if peer.reading.is_none() {
            debug_assert!(!self.config.in_sync(&to), "a member in sync holds what is committed (I3)");
            let base = self.base();
            if prev < base {
                // 4.4: what it is to be sent next is trimmed
                return out.send.push((to, Body::Offer { base, epoch: self.epoch_at(base) }));
            }
            let upto = commit.min(prev + self.tuning.chunk);
            let asked = self.ask(store::Request::ReadLog { after: prev, upto, payloads: false }, out);
            // The entry before may be trimmed when the store answers
            let read = (asked, prev, self.epoch_at(prev));
            self.lead.as_mut().and_then(|lead| lead.peers.get_mut(&to)).expect("a peer").reading = Some(read);
        }
    }

    /// What is due by the clock, and what waited for the lease.
    pub fn tick(&mut self, now: Instant, lease: Instant, out: &mut Out) {
        // 4.3: a replica that has not given a piece is asked once more, and
        // then the next one is
        let late = |(object, fetch): (&ObjectId, &Fetch)| match fetch {
            Fetch::Asked(round, waited) if *waited <= now => Some((object.clone(), *round)),
            _ => None,
        };
        for (object, round) in self.fetches.iter().filter_map(late).collect::<Vec<_>>() {
            self.fetches.remove(&object);
            if round.again {
                self.follow(now, object, round, false, out);
            } else {
                self.ask_of(now, object, Round { again: true, ..round }, out);
            }
        }
        // And what every replica was asked for in vain is asked for again
        self.resting.retain(|_, again| *again > now);
        self.fetch(now, out);
        // 4.4: and so are the names of a backfill
        if self.scan.take_if(|scan| matches!(scan, Scan::Asked(again) if *again <= now)).is_some() {
            self.walk(now, out);
        }
        let Some(lead) = &self.lead else { return };
        let due = |at: Option<Instant>| at.is_some_and(|at| at <= now);
        let late: Vec<NodeId> =
            lead.peers.iter().filter(|(_, peer)| due(peer.tell) || due(peer.resend)).map(|(node, _)| *node).collect();
        for node in late {
            // 4.2: one whose node the map has down is sent again once more.
            // The next time is when the map has it up, or it has answered
            let (end, again) = (self.end, (!self.config.down.contains(&node)).then_some(now + self.tuning.resend));
            let peer = self.lead.as_mut().and_then(|lead| lead.peers.get_mut(&node)).expect("a peer");
            if due(peer.resend) {
                // What it was sent and has not acknowledged may be lost
                (peer.sent, peer.resent, peer.resend) = (peer.acked.max(peer.holds), end, again);
            }
            // The commit point by itself does not put that off
            (peer.tell, peer.resend) = (None, peer.resend.or(again));
            self.feed(now, lease, node, out);
        }
        self.lead.as_mut().expect("it leads").steady.take_if(|at| *at <= now);
        if let Some(lead) = self.lead.as_mut().filter(|_| now >= lease) {
            // A member is slow that keeps the primary waiting, not one that
            // the primary sent nothing
            let slow = now + self.tuning.slow;
            lead.peers.values_mut().for_each(|peer| peer.slow = peer.slow.map(|(seq, at)| (seq, at.max(slow))));
        }
        self.advance(now, lease, out);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{GroupId, PoolId};
    use crate::model::Model;
    use crate::msg::Message;
    use crate::object::{HashKey, Keys, Kind, NameHash};
    use crate::store::{Content, Event, Request};

    const GROUP: GroupId = GroupId { pool: PoolId(0), index: 0 };
    const KEY: HashKey = HashKey([0; 16]);

    fn n(id: u32) -> NodeId {
        NodeId(id)
    }

    fn ms(millis: u64) -> Duration {
        Duration::from_millis(millis)
    }

    fn bytes(s: &str) -> Bytes {
        Bytes(s.as_bytes().to_vec())
    }

    fn rid(number: u64) -> RequestId {
        RequestId { client: 7, number }
    }

    fn put(name: &str, data: &str) -> Op {
        Op::Put { name: bytes(name), data: bytes(data), expect: None }
    }

    fn written(epoch: u64, seq: u64) -> Result<Done, Error> {
        Ok(Done::Written { version: Version { epoch: Epoch(epoch), seq } })
    }

    fn entry(epoch: u64, number: u64) -> (Entry, Option<Bytes>) {
        (Entry { epoch: Epoch(epoch), request: rid(number), name: bytes("a"), action: Action::Put }, Some(bytes("x")))
    }

    fn append(prev: u64, prev_epoch: u64, entries: Vec<(Entry, Option<Bytes>)>, commit: u64) -> Body {
        Body::Append { prev, prev_epoch: Epoch(prev_epoch), entries, commit }
    }

    /// From a replica that is complete.
    fn ack(end: u64, commit: u64) -> Body {
        Body::Ack { end, commit, complete: true }
    }

    fn blob(name: &str) -> ObjectId {
        ObjectId { kind: Kind::Blob, name: bytes(name) }
    }

    /// An entry of the first epoch that puts @name, with these bytes or
    /// without any.
    fn write(number: u64, name: &str, data: Option<&str>) -> (Entry, Option<Bytes>) {
        (Entry { name: bytes(name), ..entry(1, number).0 }, data.map(bytes))
    }

    fn fetch(name: &str) -> Body {
        fetch_from(name, 0)
    }

    fn fetch_from(name: &str, at: u64) -> Body {
        Body::Fetch { object: blob(name), from: Place::Byte(at) }
    }

    /// The bytes from @at on of the blob @name, which the first entry put, as
    /// a replica has them that has applied its log up to @as_of. The next
    /// piece begins at @next.
    fn piece_at(name: &str, as_of: u64, at: u64, data: &str, next: Option<u64>) -> Body {
        let content = Content::Blob(Some((Version { epoch: Epoch(1), seq: 1 }, bytes(data))));
        let piece = Piece { from: Place::Byte(at), content, next: next.map(Place::Byte) };
        Body::Piece { object: blob(name), piece: Ok((as_of, piece)) }
    }

    /// An object in one piece.
    fn whole(content: Content) -> Piece {
        Piece { from: Place::start(content.kind()), content, next: None }
    }

    /// The blob as a primary has it that has applied its log up to @as_of.
    fn piece(name: &str, as_of: u64) -> Body {
        let version = Version { epoch: Epoch(1), seq: as_of };
        Body::Piece { object: blob(name), piece: Ok((as_of, whole(Content::Blob(Some((version, bytes("x"))))))) }
    }

    fn tuning() -> Tuning {
        let (resend, idle, slow) = (ms(100), ms(10), ms(1000));
        let (kept, repeat) = (100, ms(60_000));
        let (window, bytes, queue, chunk, pieces, piece) = (4, 1 << 20, 2, 2, 2, 1 << 20);
        let (names, steady) = (2, ms(0));
        Tuning { resend, idle, slow, window, bytes, queue, chunk, pieces, piece, kept, repeat, names, steady }
    }

    fn held(loaded: Loaded, log: Vec<Entry>) -> Held {
        Held { loaded, log, missing: Vec::new() }
    }

    fn start(node: u32) -> Named {
        Named { node: n(node), incarnation: Incarnation(1) }
    }

    /// Three replicas in sync, the first of them the primary, of a pool
    /// that wants two.
    fn config(epoch: u64) -> Config {
        let replicas = (1..=3).map(|node| (n(node), (Role::InSync, Incarnation(1)))).collect();
        Config { epoch: Epoch(epoch), primary: Some(start(1)), replicas, down: BTreeSet::new(), min: 2, leave: false }
    }

    /// As config(), with the third replica a learner.
    fn learns(epoch: u64) -> Config {
        let mut config = config(epoch);
        config.replicas.insert(n(3), (Role::Learner, Incarnation(1)));
        config
    }

    fn runs(runs: &[(u64, u64)]) -> BTreeMap<u64, Epoch> {
        runs.iter().map(|(seq, epoch)| (*seq, Epoch(*epoch))).collect()
    }

    const NEW: Loaded = Loaded { base: 0, base_epoch: Epoch(0), end: 0, applied: 0, cursor: None };

    struct Replica {
        group:   Group,
        store:   Model,
        /// What the store has answered, and the replica has not been handed.
        answers: VecDeque<(u64, Answer)>,
    }

    /// The replicas of one group, each on a store of its own. Nothing moves
    /// by itself: a test hands on what was sent, has a store flush, and lets
    /// time pass.
    struct Bench {
        tuning:   Tuning,
        now:      Instant,
        lease:    Instant,
        replicas: BTreeMap<NodeId, Replica>,
        sent:     VecDeque<(NodeId, NodeId, Body)>,
        replies:  Vec<(RequestId, Result<Done, Error>)>,
        wants:    Vec<(NodeId, Want)>,
        /// For how many pieces the nodes have room.
        room:     usize,
    }

    impl Bench {
        fn new() -> Bench {
            Bench::with(tuning())
        }

        fn with(tuning: Tuning) -> Bench {
            let now = Instant::from_nanos(1_000_000_000);
            let replica = |node: u32| {
                let mut store = Model::default();
                store.request(GROUP, Request::Create { key: KEY, copies: 1 });
                let new = held(NEW, Vec::new());
                let group = Group::new(tuning.clone(), start(node), KEY, config(1), now, &new, &mut Out::default());
                (n(node), Replica { group, store, answers: VecDeque::new() })
            };
            let replicas = (1..=3).map(replica).collect();
            let mut b = Bench {
                tuning,
                now,
                lease: now + ms(3_600_000),
                replicas,
                sent: VecDeque::new(),
                replies: Vec::new(),
                wants: Vec::new(),
                room: usize::MAX,
            };
            // A primary that starts asks where the others are
            b.pass(ms(0));
            b.run();
            b
        }

        fn at(&mut self, node: u32, call: impl FnOnce(&mut Group, Instant, Instant, &mut Out)) {
            let mut out = Out { room: self.room, ..Out::default() };
            let replica = self.replicas.get_mut(&n(node)).expect("a replica");
            call(&mut replica.group, self.now, self.lease, &mut out);
            self.sent.extend(out.send.into_iter().map(|(to, body)| (n(node), to, body)));
            self.replies.extend(out.reply);
            self.wants.extend(out.want.into_iter().map(|want| (n(node), want)));
            for (asked, request) in out.ask {
                let answer = self.replicas.get_mut(&n(node)).expect("a replica").store.request(GROUP, request);
                // What the request does to an object the store says before
                // it answers
                self.told(node);
                self.replicas.get_mut(&n(node)).expect("a replica").answers.push_back((asked, answer));
            }
        }

        /// @node hears what its store has to tell.
        fn told(&mut self, node: u32) {
            for event in self.replicas.get_mut(&n(node)).expect("a replica").store.events() {
                match event {
                    Event::Flushed(_, count) => {
                        self.at(node, |group, now, lease, out| group.flushed(now, lease, count, out));
                    }
                    Event::Whole(_, object, whole) => {
                        self.at(node, |group, now, _, out| group.whole(now, object, whole, out));
                    }
                    Event::Persisted(_) | Event::Copies(..) => {}
                }
            }
        }

        fn ask(&mut self, number: u64, op: Op) {
            self.at(1, |group, now, lease, out| group.request(now, lease, rid(number), op, out));
        }

        /// @to hears this from the primary.
        fn tell(&mut self, to: u32, body: Body) {
            self.hears(to, 1, body);
        }

        fn hears(&mut self, to: u32, from: u32, body: Body) {
            self.at(to, |group, now, lease, out| group.step(now, lease, n(from), Incarnation(1), body, out));
        }

        /// A media error takes the blob @name from the store of @node.
        fn lose(&mut self, node: u32, name: &str) {
            self.replicas.get_mut(&n(node)).expect("a replica").store.lose(GROUP, bytes(name));
            self.told(node);
        }

        /// @from asks @of for the blob @name, whose store answers.
        fn gives(&mut self, of: u32, from: u32, name: &str) {
            self.hears(of, from, fetch(name));
            self.hand(of);
        }

        /// The entries that were written are committed, and every replica
        /// knows.
        fn settle(&mut self) {
            self.run();
            (1..=3).for_each(|node| self.flush(node));
            self.run();
            self.pass(ms(10));
            self.run();
        }

        /// The next message arrives.
        fn deliver(&mut self) {
            let (from, to, body) = self.sent.pop_front().expect("a message on its way");
            self.at(to.0, |group, now, lease, out| group.step(now, lease, from, Incarnation(1), body, out));
        }

        /// Messages arrive until none is on its way.
        fn run(&mut self) {
            for _ in 0..10_000 {
                if self.sent.is_empty() {
                    return;
                }
                self.deliver();
            }
            panic!("the replicas send each other messages without end");
        }

        /// The store of @node makes durable all that it was asked for.
        fn flush(&mut self, node: u32) {
            let store = &mut self.replicas.get_mut(&n(node)).expect("a replica").store;
            store.flush(store.asked());
            self.told(node);
        }

        /// @node is handed the first of what its store has answered, if it
        /// has answered anything.
        fn hand_next(&mut self, node: u32) -> bool {
            let Some((asked, answer)) = self.replicas.get_mut(&n(node)).expect("a replica").answers.pop_front() else {
                return false;
            };
            self.at(node, |group, now, lease, out| group.answer(now, lease, asked, answer, out));
            true
        }

        /// @node is handed what its store has answered.
        fn hand(&mut self, node: u32) {
            while self.hand_next(node) {}
        }

        fn pass(&mut self, time: Duration) {
            self.now = self.now + time;
            for node in 1..=3 {
                self.at(node, |group, now, lease, out| group.tick(now, lease, out));
            }
        }

        /// The group as @config has it, the third replica a learner that the
        /// primary has yet to hear from: one that it has heard, and that is
        /// complete, is to be promoted.
        fn learner(&mut self, config: Config) {
            (1..=3).for_each(|node| self.at(node, |group, now, _, out| group.configure(now, config.clone(), out)));
            self.pass(ms(0));
            self.take(3);
            self.run();
        }

        /// The node of @node starts again: its replica is what the store
        /// holds of it.
        fn restart(&mut self, node: u32, config: Config) {
            let (now, tuning) = (self.now, self.tuning.clone());
            let replica = self.replicas.get_mut(&n(node)).expect("a replica");
            replica.store.crash();
            replica.answers.clear();
            let Answer::Loaded(loaded) = replica.store.request(GROUP, Request::Load) else { panic!("not loaded") };
            let read = Request::ReadLog { after: loaded.base, upto: loaded.end, payloads: false };
            let Answer::Log(log) = replica.store.request(GROUP, read) else { panic!("no log") };
            let held = held(loaded, log.into_iter().map(|(entry, _)| entry).collect());
            let mut out = Out { room: self.room, ..Out::default() };
            replica.group = Group::new(tuning, start(node), KEY, config, now, &held, &mut out);
        }

        /// An entry on its way to being committed: every store has it, and
        /// none has said so.
        fn written(&mut self, number: u64) {
            self.ask(number, put("a", "x"));
            self.run();
        }

        /// ... and committed, which the others have yet to learn.
        fn committed(&mut self, number: u64) {
            self.written(number);
            (1..=3).for_each(|node| self.flush(node));
            self.run();
        }

        /// An entry that is committed without the third replica, a learner
        /// that it does not reach.
        fn apart(&mut self, number: u64) {
            self.ask(number, put("a", "x"));
            self.take(3);
            self.run();
            self.flush(1);
            self.flush(2);
            self.run();
        }

        fn group(&self, node: u32) -> &Group {
            &self.replicas[&n(node)].group
        }

        fn store(&mut self, node: u32, request: Request) -> Answer {
            self.replicas.get_mut(&n(node)).expect("a replica").store.request(GROUP, request)
        }

        /// The entry that the log of @node begins after.
        fn begins(&mut self, node: u32) -> u64 {
            let Answer::Loaded(loaded) = self.store(node, Request::Load) else { panic!("no answer to a load") };
            loaded.base
        }

        /// The requests of the entries in the log of @node, and how many of
        /// them its store has applied.
        fn log(&mut self, node: u32) -> (Vec<u64>, u64) {
            let Answer::Loaded(loaded) = self.store(node, Request::Load) else { panic!("no answer to a load") };
            let read = Request::ReadLog { after: loaded.base, upto: loaded.end, payloads: false };
            let Answer::Log(log) = self.store(node, read) else { panic!("no log") };
            (log.into_iter().map(|(entry, _)| entry.request.number).collect(), loaded.applied)
        }

        /// What is on its way to @to, and is taken off it.
        fn take(&mut self, to: u32) -> Vec<Body> {
            let (taken, left) = mem::take(&mut self.sent).into_iter().partition(|(_, node, _)| *node == n(to));
            self.sent = left;
            taken.into_iter().map(|(_, _, body)| body).collect()
        }

        /// The entries that are on their way to @to.
        fn appends(&self, to: u32) -> Vec<Body> {
            let sent = self.sent.iter().filter(|(_, node, body)| *node == n(to) && matches!(body, Body::Append { .. }));
            sent.map(|(.., body)| body.clone()).collect()
        }

        /// Whether @node says that it is complete, when the primary tells it
        /// that the entries up to @commit are committed, of which it holds
        /// @prev as the last.
        fn complete(&mut self, node: u32, prev: u64, commit: u64) -> Option<bool> {
            self.tell(node, append(prev, 1, vec![], commit));
            self.take(1).into_iter().rev().find_map(|body| match body {
                Body::Ack { complete, .. } => Some(complete),
                _ => None,
            })
        }

        /// The objects that @to is asked for, which are taken off their way
        /// with all else that it is sent.
        fn asked(&mut self, to: u32) -> Vec<Body> {
            self.take(to).into_iter().filter(|body| matches!(body, Body::Fetch { .. })).collect()
        }

        /// What the store of @node lists as missing.
        fn missing(&mut self, node: u32) -> Vec<ObjectId> {
            let all = Request::Missing { from: NameHash(0), limit: u32::MAX };
            let Answer::Missing(mut names, None) = self.store(node, all) else { panic!("not all that is missing") };
            names.sort();
            names
        }
    }

    #[test]
    fn a_write_is_answered_when_every_member_has_made_it_durable() {
        let mut b = Bench::new();
        b.written(1);
        assert_eq!((b.log(1), b.log(2), b.log(3)), ((vec![1], 0), (vec![1], 0), (vec![1], 0)));

        // G4: the primary, and every other member
        b.flush(2);
        b.flush(3);
        b.run();
        assert_eq!((b.group(1).commit(), &b.replies), (0, &vec![]));
        let mut b = Bench::new();
        b.written(1);
        b.flush(1);
        b.flush(2);
        b.run();
        assert_eq!((b.group(1).commit(), &b.replies), (0, &vec![]));

        // G6, and G5 at the primary
        b.flush(3);
        b.run();
        assert_eq!((b.group(1).commit(), &b.replies), (1, &vec![(rid(1), written(1, 1))]));
        assert_eq!(b.log(1), (vec![1], 1));
    }

    #[test]
    fn a_replica_acknowledges_what_is_durable_and_compared() {
        let mut b = Bench::new();
        b.ask(1, put("a", "x"));
        b.deliver();
        b.deliver();
        // G3: it has the entry, and says so only of what a crash would keep
        assert_eq!(b.take(1), [ack(0, 0), ack(0, 0)]);
        b.flush(2);
        assert_eq!(b.take(1), [ack(1, 0)]);
        // ... and once
        b.flush(2);
        assert_eq!(b.take(1), []);

        // A log that the primary of this epoch has not compared is not
        // acknowledged, durable or not
        b.at(3, |group, now, _, out| group.configure(now, config(2), out));
        b.flush(3);
        assert_eq!((b.group(3).durable(), b.take(1)), (1, vec![]));
        b.at(3, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), append(0, 0, vec![], 0), out));
        assert_eq!(b.take(1), [ack(0, 0)]);
        b.at(3, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), append(1, 1, vec![], 0), out));
        assert_eq!(b.take(1), [ack(1, 0)]);
    }

    #[test]
    fn a_replica_takes_entries_from_the_primary_of_its_epoch_alone() {
        let mut b = Bench::new();
        let from = |b: &mut Bench, node: u32, incarnation: u64| {
            let body = append(0, 0, vec![entry(1, 1)], 0);
            b.at(2, |group, now, lease, out| group.step(now, lease, n(node), Incarnation(incarnation), body, out));
            (b.log(2).0.len(), b.sent.len())
        };
        // G2, P1: another replica, and another start of the primary's node
        assert_eq!(from(&mut b, 3, 1), (0, 0));
        assert_eq!(from(&mut b, 1, 2), (0, 0));
        assert_eq!(from(&mut b, 1, 1), (1, 1));

        // ... and the primary takes none, were it handed its own
        let body = append(0, 0, vec![entry(1, 1)], 0);
        b.at(1, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), body, out));
        assert_eq!((b.log(1).0.len(), b.sent.len()), (0, 1));
    }

    #[test]
    fn a_replica_that_lacks_the_entry_before_takes_nothing() {
        let mut b = Bench::new();
        let step = |b: &mut Bench, body: Body| {
            b.at(2, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), body, out));
            (b.log(2).0, matches!(b.take(1)[..], [Body::Ack { .. }]))
        };
        // G2: beyond the end of its log,
        assert_eq!(step(&mut b, append(1, 1, vec![entry(1, 2)], 0)), (vec![], false));
        assert_eq!(step(&mut b, append(0, 0, vec![entry(1, 1)], 0)), (vec![1], true));
        assert_eq!(step(&mut b, append(2, 1, vec![entry(1, 3)], 0)), (vec![1], false));
        // an entry of another epoch where the primary has its own,
        assert_eq!(step(&mut b, append(1, 2, vec![entry(2, 2)], 0)), (vec![1], false));
        // and the one at the end of it
        assert_eq!(step(&mut b, append(1, 1, vec![entry(1, 2)], 0)), (vec![1, 2], true));
    }

    #[test]
    fn a_replica_that_cannot_take_an_append_says_where_its_log_is() {
        let mut b = Bench::new();
        let step = |b: &mut Bench, body: Body| {
            b.at(2, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), body, out));
            b.take(1)
        };
        let position = |end: u64, epochs: &[(u64, u64)]| [Body::Position { end, runs: runs(epochs) }];
        step(&mut b, append(0, 0, vec![entry(1, 1), entry(1, 2)], 0));
        // 4.3: as a crash would leave it, which may take what is not durable
        assert_eq!(step(&mut b, append(3, 1, vec![], 0)), position(0, &[(0, 0)]));
        b.flush(2);
        b.take(1);
        assert_eq!(step(&mut b, append(3, 1, vec![], 0)), position(2, &[(0, 0), (1, 1)]));
        // and may bring back what was dropped
        step(&mut b, append(1, 1, vec![entry(2, 2), entry(2, 3)], 0));
        assert_eq!(step(&mut b, append(4, 2, vec![], 0)), position(1, &[(0, 0), (1, 1)]));
        // Where each run of entries of one epoch begins
        b.flush(2);
        b.take(1);
        assert_eq!(step(&mut b, append(3, 3, vec![], 0)), position(3, &[(0, 0), (1, 1), (2, 2)]));
    }

    #[test]
    fn two_logs_join_at_the_last_entry_that_is_of_one_epoch_in_both() {
        let epochs = [1, 1, 2, 2, 4, 4];
        let log: Vec<Entry> = epochs.iter().zip(1..).map(|(epoch, number)| entry(*epoch, number).0).collect();
        let (held, now) = (held(Loaded { end: 6, ..NEW }, log), Instant::from_nanos(0));
        let group = Group::new(tuning(), start(2), KEY, config(4), now, &held, &mut Out::default());
        let joins = |end: u64, epochs: &[(u64, u64)]| group.joins(end, &runs(epochs));
        // I2: the same log, one that ends before, and one that goes on
        assert_eq!(joins(6, &[(0, 0), (1, 1), (3, 2), (5, 4)]), Some(6));
        assert_eq!(joins(3, &[(0, 0), (1, 1), (3, 2)]), Some(3));
        assert_eq!(joins(8, &[(0, 0), (1, 1), (3, 2), (5, 4), (8, 5)]), Some(6));
        // A tail of another epoch, at the end and over several runs,
        assert_eq!(joins(7, &[(0, 0), (1, 1), (3, 2), (5, 3)]), Some(4));
        assert_eq!(joins(5, &[(0, 0), (1, 1)]), Some(2));
        // and nothing in common but where both begin
        assert_eq!(joins(2, &[(0, 0), (1, 3)]), Some(0));
        assert_eq!(joins(0, &[(0, 0)]), Some(0));
        // A log that begins later joins from there on, or nowhere
        assert_eq!(joins(5, &[(5, 4)]), Some(5));
        assert_eq!(joins(7, &[(5, 3), (6, 5)]), None);
        assert_eq!(joins(9, &[(8, 4)]), None);
    }

    #[test]
    fn entries_that_a_replica_holds_are_not_appended_again() {
        let mut b = Bench::new();
        let step = |b: &mut Bench, body: Body| {
            b.at(2, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), body, out));
            (b.log(2).0, b.take(1))
        };
        let both = append(0, 0, vec![entry(1, 1), entry(1, 2)], 0);
        assert_eq!(step(&mut b, both.clone()), (vec![1, 2], vec![ack(0, 0)]));
        b.flush(2);
        b.take(1);
        // The primary may not have heard, so it is told again
        assert_eq!(step(&mut b, both), (vec![1, 2], vec![ack(2, 0)]));
        // What follows is appended, and what was there stays
        let more = append(1, 1, vec![entry(1, 2), entry(1, 3)], 0);
        assert_eq!(step(&mut b, more), (vec![1, 2, 3], vec![ack(2, 0)]));
        assert_eq!(b.group(2).end(), 3);
    }

    #[test]
    fn a_replica_drops_a_tail_that_the_primary_does_not_have() {
        let mut b = Bench::new();
        let step = |b: &mut Bench, body: Body| {
            b.at(2, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), body, out));
            (b.log(2), b.take(1))
        };
        step(&mut b, append(0, 0, vec![entry(1, 1), entry(1, 2), entry(1, 3)], 1));
        b.flush(2);
        b.take(1);
        b.at(2, |group, now, _, out| group.configure(now, config(2), out));

        // G2: what the primary of the next epoch has in the place of its
        // second entry, it has from there on. The tail was durable, and
        // what took its place is not yet
        let (log, acks) = step(&mut b, append(1, 1, vec![entry(2, 4)], 1));
        assert_eq!((log, acks), ((vec![1, 4], 1), vec![ack(1, 1)]));
        assert_eq!((b.group(2).end(), b.group(2).durable()), (2, 1));
        b.flush(2);
        assert_eq!((b.group(2).durable(), b.take(1)), (2, vec![ack(2, 1)]));

        // 3.7: the requests of the tail are no entries any more
        let lost = b.group(2).requests.keys().map(|request| request.number).collect::<Vec<_>>();
        assert_eq!(lost, [1, 4]);
    }

    #[test]
    fn what_is_left_of_a_log_that_lost_its_tail_is_of_the_epochs_it_was() {
        let mut b = Bench::new();
        let step = |b: &mut Bench, body: Body| {
            b.at(2, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), body, out));
            b.flush(2);
            (b.log(2).0, b.take(1))
        };
        step(&mut b, append(0, 0, vec![entry(1, 1), entry(1, 2)], 0));
        b.at(2, |group, now, _, out| group.configure(now, config(2), out));
        step(&mut b, append(2, 1, vec![entry(2, 3), entry(2, 4)], 0));
        b.at(2, |group, now, _, out| group.configure(now, config(3), out));

        // The third entry is the first of its epoch, and the last that is
        // left: it is still of that epoch when it is asked for
        let next = append(3, 2, vec![entry(3, 5)], 0);
        let (kept, whole) = (ack(3, 0), ack(4, 0));
        assert_eq!(step(&mut b, next.clone()), (vec![1, 2, 3, 5], vec![kept, whole.clone()]));
        assert_eq!(step(&mut b, next), (vec![1, 2, 3, 5], vec![whole]));
    }

    #[test]
    fn nothing_at_or_below_the_commit_point_is_dropped() {
        let mut b = Bench::new();
        let step = |b: &mut Bench, body: Body| {
            b.at(2, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), body, out));
            (b.log(2), b.take(1).len())
        };
        step(&mut b, append(0, 0, vec![entry(1, 1), entry(1, 2), entry(1, 3)], 2));
        b.at(2, |group, now, _, out| group.configure(now, config(2), out));
        // G2: the second entry is committed, and stays whoever asks
        assert_eq!(step(&mut b, append(1, 1, vec![entry(2, 4)], 0)), ((vec![1, 2, 3], 2), 0));
        // ... and the third is not
        assert_eq!(step(&mut b, append(2, 1, vec![entry(2, 4)], 0)), ((vec![1, 2, 4], 2), 1));
    }

    #[test]
    fn what_a_truncation_takes_is_durable_no_more() {
        let mut b = Bench::new();
        let step = |b: &mut Bench, body: Body| {
            b.at(2, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), body, out));
        };
        // Three changes to the log: two entries, the second of them gone,
        // and another in its place
        step(&mut b, append(0, 0, vec![entry(1, 1), entry(1, 2)], 0));
        b.at(2, |group, now, _, out| group.configure(now, config(2), out));
        step(&mut b, append(1, 1, vec![entry(2, 3)], 0));
        b.take(1);

        // With the first of them durable the store has two entries, and of
        // the log as it is now, one
        let flushed = |b: &mut Bench, count: u64| {
            b.at(2, |group, now, lease, out| group.flushed(now, lease, count, out));
            (b.group(2).durable(), b.take(1))
        };
        assert_eq!(flushed(&mut b, 1), (1, vec![ack(1, 0)]));
        assert_eq!(flushed(&mut b, 2), (1, vec![]));
        assert_eq!(flushed(&mut b, 3), (2, vec![ack(2, 0)]));
        // What the store says twice, or of more than it was asked, changes
        // nothing
        assert_eq!(flushed(&mut b, 2), (2, vec![]));
        assert_eq!(flushed(&mut b, 9), (2, vec![]));
    }

    #[test]
    fn a_replica_applies_up_to_the_commit_point_and_what_it_has_compared() {
        let mut b = Bench::new();
        let step = |b: &mut Bench, body: Body| {
            b.at(2, |group, now, lease, out| group.step(now, lease, n(1), Incarnation(1), body, out));
            (b.group(2).commit(), b.log(2).1)
        };
        // G5: no further than the primary has committed,
        assert_eq!(step(&mut b, append(0, 0, vec![entry(1, 1), entry(1, 2), entry(1, 3)], 1)), (1, 1));
        // and of a commit point beyond what the message compares, that much:
        // the log beyond may be another's
        assert_eq!(step(&mut b, append(1, 1, vec![entry(1, 2)], 3)), (2, 2));
        // It never goes back
        assert_eq!(step(&mut b, append(0, 0, vec![entry(1, 1)], 1)), (2, 2));
        assert_eq!(step(&mut b, append(3, 1, vec![], 3)), (3, 3));
        // The store is asked when it moves, and not again
        let asked = b.replicas[&n(2)].answers.len();
        step(&mut b, append(3, 1, vec![], 3));
        assert_eq!(b.replicas[&n(2)].answers.len(), asked);
        // What a message compares ends with its last entry, whether the
        // replica had its first ones or not
        assert_eq!(step(&mut b, append(2, 1, vec![entry(1, 3), entry(1, 4)], 6)), (4, 4));
    }

    #[test]
    fn the_commit_point_travels_with_the_next_entry_or_by_itself() {
        let mut b = Bench::new();
        b.committed(1);
        assert_eq!((b.log(1).1, b.log(2).1, b.log(3).1), (1, 0, 0));

        // 3.3: with the next entry, and then nothing is sent for it
        b.ask(2, put("a", "y"));
        let next = append(1, 1, vec![(Entry { request: rid(2), ..entry(1, 2).0 }, Some(bytes("y")))], 1);
        assert_eq!(b.sent, [(n(1), n(2), next.clone()), (n(1), n(3), next)]);
        b.run();
        assert_eq!((b.log(2).1, b.log(3).1, b.group(1).deadline()), (1, 1, Some(b.now + ms(100))));

        // or by itself, when none has followed for a while
        (1..=3).for_each(|node| b.flush(node));
        b.run();
        assert_eq!((b.group(1).commit(), b.group(1).deadline()), (2, Some(b.now + ms(10))));
        b.pass(ms(9));
        assert_eq!(b.sent.len(), 0);
        b.pass(ms(1));
        let alone = append(2, 1, vec![], 2);
        assert_eq!(b.sent, [(n(1), n(2), alone.clone()), (n(1), n(3), alone.clone())]);

        // 4.2: one that has every entry and has not said that it knows the
        // commit point is sent it again, whatever else it says meanwhile
        b.take(3);
        b.run();
        b.at(1, |group, now, lease, out| {
            group.step(now, lease, n(3), Incarnation(1), ack(2, 1), out)
        });
        assert_eq!((b.log(2).1, b.log(3).1, b.group(1).deadline()), (2, 1, Some(b.now + ms(100))));
        b.pass(ms(100));
        assert_eq!(b.sent, [(n(1), n(3), alone)]);
        b.run();
        assert_eq!((b.log(3).1, b.group(1).deadline()), (2, None));
    }

    #[test]
    fn a_replica_that_knows_the_commit_point_and_has_every_entry_is_left_alone() {
        let mut b = Bench::new();
        b.committed(1);
        b.pass(ms(10));
        b.run();
        // Both have said so
        assert_eq!((b.log(2).1, b.log(3).1, b.group(1).deadline()), (1, 1, None));
        b.pass(ms(1000));
        assert_eq!(b.sent.len(), 0);
    }

    #[test]
    fn a_replica_that_stays_silent_is_sent_its_entries_again() {
        let mut b = Bench::new();
        b.ask(1, put("a", "x"));
        b.ask(2, put("a", "y"));
        b.take(3);
        b.run();
        b.flush(1);
        b.flush(2);
        b.run();
        // 4.2: from what it has acknowledged on, when it has been silent
        // for as long as the primary waits
        assert_eq!((b.group(1).commit(), b.group(1).deadline()), (0, Some(b.now + ms(100))));
        b.pass(ms(99));
        assert_eq!(b.sent.len(), 0);
        b.pass(ms(1));
        let Some(Body::Append { prev: 0, entries, commit: 0, .. }) = b.take(3).pop() else { panic!("no entries") };
        assert_eq!(entries.iter().map(|(entry, _)| entry.request.number).collect::<Vec<_>>(), [1, 2]);
        // ... and the other, which is not behind, is not
        assert_eq!(b.sent.len(), 0);
        // Nor is it sent an entry by itself before it holds those, which
        // that one could come before
        b.ask(3, put("a", "z"));
        assert_eq!(b.take(3), []);
        b.run();
        b.flush(2);
        b.run();

        // It is silent from then on, and is sent them again
        b.pass(ms(100));
        assert_eq!(b.sent.len(), 1);
        b.run();
        b.flush(3);
        b.run();
        assert_eq!((b.group(1).commit(), b.replies.len()), (2, 2));
    }

    #[test]
    fn a_replica_whose_node_the_map_has_down_is_sent_its_entries_again_once() {
        let mut b = Bench::new();
        b.ask(1, put("a", "x"));
        assert_eq!(b.take(3).len(), 1);
        b.run();
        b.flush(1);
        b.flush(2);
        b.run();
        // 4.2: the node may be there all the same, and what it was sent lost
        let down = Config { down: BTreeSet::from([n(3)]), ..config(1) };
        b.at(1, |group, now, _, out| group.configure(now, down.clone(), out));
        b.pass(ms(100));
        assert_eq!(b.take(3).len(), 1);
        // Then it is sent nothing by the clock, no entry as it is written,
        // and nothing when the map changes and has it down as before
        b.ask(2, put("a", "y"));
        b.run();
        b.flush(1);
        b.flush(2);
        b.run();
        b.at(1, |group, now, _, out| group.configure(now, down, out));
        b.pass(ms(1000));
        assert_eq!(b.take(3), []);

        // ... until the map has it up
        b.at(1, |group, now, _, out| group.configure(now, config(1), out));
        assert_eq!(b.group(1).deadline(), Some(b.now));
        b.pass(ms(0));
        let Some(Body::Append { prev: 0, entries, .. }) = b.take(3).pop() else { panic!("no entries") };
        assert_eq!(entries.len(), 2);
    }

    #[test]
    fn a_replica_that_could_not_take_an_entry_is_sent_at_once_what_it_lacks() {
        let mut b = Bench::new();
        b.ask(1, put("a", "x"));
        b.ask(2, put("a", "y"));
        let second = b.take(3).pop().expect("the second entry");
        b.run();
        // 4.2: the second entry comes without the first, and the replica
        // says where its log ends. It is sent both in one piece, and not
        // when the clock has it
        b.tell(3, second.clone());
        b.deliver();
        let again = b.take(3);
        let [Body::Append { prev: 0, entries, .. }] = &again[..] else { panic!("no entries") };
        assert_eq!(entries.iter().map(|(entry, _)| entry.request.number).collect::<Vec<_>>(), [1, 2]);
        // Once: what it says before it holds those brings nothing more,
        b.tell(3, second);
        b.deliver();
        assert_eq!(b.sent.len(), 0);
        // and no entry is sent it by itself, which could come before them
        b.ask(3, put("a", "z"));
        assert_eq!(b.take(3), []);
        // It is sent that one when it has those
        again.into_iter().for_each(|body| b.tell(3, body));
        b.flush(3);
        b.run();
        assert_eq!(b.log(3).0, [1, 2, 3]);
        // ... and the next as it is written
        (1..=3).for_each(|node| b.flush(node));
        b.run();
        b.ask(4, put("a", "w"));
        assert_eq!(b.appends(3).len(), 1);
    }

    #[test]
    fn what_a_replica_has_said_that_it_holds_the_clock_does_not_send_it() {
        let mut b = Bench::new();
        (1..=3).for_each(|number| b.ask(number, put("a", "x")));
        // The third replica has made the first entry durable, which the
        // primary does not hear, and gets the third without the second
        let mut apart = b.take(3);
        b.tell(3, apart.remove(0));
        b.flush(3);
        b.sent.clear();
        b.tell(3, apart.pop().expect("the third entry"));
        b.deliver();
        // What it is sent at once does not come either
        b.sent.clear();
        b.pass(ms(100));
        let Some(Body::Append { prev: 1, entries, .. }) = b.take(3).pop() else { panic!("no entries") };
        assert_eq!(entries.iter().map(|(entry, _)| entry.request.number).collect::<Vec<_>>(), [2, 3]);
    }

    #[test]
    fn the_commit_point_by_itself_does_not_put_off_what_a_silent_replica_is_sent_again() {
        let mut b = Bench::new();
        b.written(1);
        b.ask(2, put("a", "y"));
        // The third replica does not get the second entry
        b.take(3);
        b.run();
        b.pass(ms(50));
        (1..=3).for_each(|node| b.flush(node));
        b.run();
        let silent = b.now + ms(100);
        assert_eq!((b.group(1).commit(), b.group(1).deadline()), (1, Some(b.now + ms(10))));
        b.pass(ms(10));
        b.sent.clear();
        assert_eq!(b.group(1).deadline(), Some(silent));
        b.pass(ms(90));
        assert_eq!(b.take(3).len(), 1);
    }

    #[test]
    fn a_replica_that_has_started_again_is_sent_what_it_has_not_acknowledged() {
        let mut b = Bench::new();
        b.committed(1);
        b.pass(ms(10));
        b.run();
        b.ask(2, put("a", "y"));
        b.take(3);
        b.run();

        // 4.2: at once, when the map has its new start
        let mut again = config(1);
        again.replicas.insert(n(3), (Role::InSync, Incarnation(2)));
        b.at(1, |group, now, _, out| group.configure(now, again, out));
        assert_eq!(b.group(1).deadline(), Some(b.now));
        b.pass(ms(0));
        let Some(Body::Append { prev: 1, entries, commit: 1, .. }) = b.take(3).pop() else { panic!("no entries") };
        assert_eq!(entries.len(), 1);

        // What its start before said counts no more: it may have known a
        // commit point that this one does not
        b.flush(1);
        b.flush(2);
        b.run();
        let ack = |b: &mut Bench, incarnation: u64| {
            let body = ack(2, 1);
            b.at(1, |group, now, lease, out| group.step(now, lease, n(3), Incarnation(incarnation), body, out));
            b.group(1).commit()
        };
        assert_eq!(ack(&mut b, 1), 1);
        assert_eq!(ack(&mut b, 2), 2);
    }

    #[test]
    fn an_acknowledgement_counts_for_what_the_primary_has() {
        let mut b = Bench::new();
        b.written(1);
        b.flush(1);
        b.flush(2);
        b.run();
        let ack = |b: &mut Bench, from: u32, end: u64| {
            let body = ack(end, 0);
            b.at(1, |group, now, lease, out| group.step(now, lease, n(from), Incarnation(1), body, out));
            b.group(1).commit()
        };
        // Of more entries than the log has, and from a node that holds no
        // replica
        assert_eq!(ack(&mut b, 3, 2), 0);
        assert_eq!(ack(&mut b, 4, 1), 0);
        assert_eq!(ack(&mut b, 3, 1), 1);
        // An older one changes nothing
        assert_eq!(ack(&mut b, 3, 0), 1);
        b.ask(2, put("a", "y"));
        b.flush(1);
        assert_eq!(ack(&mut b, 2, 2), 1);
        assert_eq!(ack(&mut b, 3, 2), 2);
    }

    #[test]
    fn the_commit_point_by_itself_brings_no_entry_that_the_replica_was_sent() {
        let mut b = Bench::new();
        b.written(1);
        (1..=3).for_each(|node| b.flush(node));
        b.ask(2, put("a", "y"));
        b.run();
        assert_eq!((b.group(1).commit(), b.group(1).deadline()), (1, Some(b.now + ms(10))));
        // 4.2: the second is on its way to being acknowledged, for all the
        // primary knows
        b.pass(ms(10));
        let alone = append(2, 1, vec![], 1);
        assert_eq!(b.sent, [(n(1), n(2), alone.clone()), (n(1), n(3), alone)]);
    }

    #[test]
    fn a_learner_is_sent_the_entries_and_is_not_waited_for() {
        let mut b = Bench::new();
        b.learner(learns(2));

        b.ask(1, put("a", "x"));
        assert_eq!(b.take(3).len(), 1);
        b.run();
        b.flush(1);
        b.flush(2);
        b.run();
        // G4: the in-sync set
        assert_eq!((b.group(1).commit(), &b.replies), (1, &vec![(rid(1), written(2, 1))]));
    }

    /// The third replica a learner that holds the first entry of four that
    /// are committed, in an epoch that has just begun.
    fn behind() -> Bench {
        let mut b = Bench::new();
        b.committed(1);
        b.learner(learns(2));
        (2..=4).for_each(|number| b.apart(number));
        (1..=3).for_each(|node| b.at(node, |group, now, _, out| group.configure(now, learns(3), out)));
        b.pass(ms(0));
        b
    }

    fn bare(number: u64) -> (Entry, Option<Bytes>) {
        (entry(2, number).0, None)
    }

    #[test]
    fn a_learner_that_lacks_what_is_committed_is_sent_it_from_where_its_log_joins() {
        let mut b = behind();
        // It is taken to hold what is committed, as a member in sync does
        assert_eq!(b.appends(3), [append(4, 2, vec![], 4)]);
        b.run();
        b.hand(1);
        // 4.3: a few entries at a time, and without the bytes of their
        // writes, which the primary's store has applied
        assert_eq!(b.appends(3), [append(1, 1, vec![bare(2), bare(3)], 4)]);
        // The next when it has made those durable: its word that it has
        // them asks the primary's store for nothing
        b.deliver();
        b.deliver();
        assert_eq!(b.replicas[&n(1)].answers.len(), 0);
        b.run();
        b.hand(1);
        assert_eq!(b.appends(3), [append(3, 2, vec![bare(4)], 4)]);
        b.run();
        assert_eq!(b.log(3), (vec![1, 2, 3, 4], 4));
    }

    #[test]
    fn a_replica_that_is_brought_up_to_date_is_sent_a_new_entry_after_those_before_it() {
        let mut b = behind();
        b.run();
        // 4.2: not as it is written, when it could not take it,
        b.ask(5, put("a", "y"));
        assert_eq!(b.take(3), []);
        for _ in 0..2 {
            b.hand(1);
            b.run();
            b.flush(3);
            b.run();
        }
        // and with its bytes, if it is not committed by then
        let Answer::Log(log) = b.store(3, Request::ReadLog { after: 3, upto: 5, payloads: true }) else {
            panic!("no log")
        };
        assert_eq!(log.into_iter().map(|(_, bytes)| bytes).collect::<Vec<_>>(), [None, Some(bytes("y"))]);
    }

    #[test]
    fn a_learner_that_stays_silent_is_sent_again_what_follows_the_last_entry_that_it_holds() {
        let mut b = behind();
        b.run();
        b.hand(1);
        let lost = b.take(3);
        b.pass(ms(99));
        b.hand(1);
        assert_eq!(b.sent.len(), 0);
        b.pass(ms(1));
        b.hand(1);
        assert_eq!((b.take(3), lost.len()), (lost, 1));
    }

    #[test]
    fn what_the_store_has_read_for_a_replica_is_sent_by_a_primary_that_has_its_lease() {
        let mut b = behind();
        b.run();
        let held = mem::replace(&mut b.lease, b.now);
        b.hand(1);
        // P1; and it is read again when the replica has stayed silent
        assert_eq!(b.sent.len(), 0);
        b.lease = held;
        b.pass(ms(100));
        b.hand(1);
        assert_eq!(b.appends(3), [append(1, 1, vec![bare(2), bare(3)], 4)]);
    }

    #[test]
    fn a_position_counts_only_if_the_replica_holds_less_than_it_was_taken_to() {
        let mut b = behind();
        b.hand(1);
        // How many times the primary's store is asked for entries, and how
        // many messages the replica is sent
        let says = |b: &mut Bench, incarnation: u64, end: u64| {
            b.sent.clear();
            let body = Body::Position { end, runs: runs(&[(0, 0), (1, 1), (2, 2)]) };
            b.at(1, |group, now, lease, out| group.step(now, lease, n(3), Incarnation(incarnation), body, out));
            (b.replicas[&n(1)].answers.len(), b.sent.len())
        };
        // Not what another start of its node said. And one that holds what
        // is committed lacks an entry that is on its way, or will come again
        assert_eq!((says(&mut b, 2, 2), says(&mut b, 1, 4), says(&mut b, 1, 6)), ((0, 0), (0, 0), (0, 0)));
        // 4.3: what follows comes from the store, and is asked for once,
        // whatever the replica says before the store has answered
        assert_eq!((says(&mut b, 1, 2), says(&mut b, 1, 2)), ((1, 0), (1, 0)));
        let acks = |b: &mut Bench, end: u64| {
            b.at(1, |group, now, lease, out| group.step(now, lease, n(3), Incarnation(1), ack(end, 0), out));
            b.replicas[&n(1)].answers.len()
        };
        assert_eq!(acks(&mut b, 2), 1);
        // What it has acknowledged since, it holds
        b.hand(1);
        assert_eq!((acks(&mut b, 3), says(&mut b, 1, 1)), (0, (0, 0)));
    }

    #[test]
    fn a_replica_asks_the_primary_for_what_its_entries_leave_missing() {
        let mut b = Bench::new();
        b.tell(3, append(0, 0, vec![write(1, "a", None), write(2, "b", None), write(3, "c", None)], 3));
        // 4.3: a few objects at a time,
        assert_eq!(b.asked(1), [fetch("a"), fetch("b")]);
        // and the next when the store has taken one
        b.tell(3, piece("a", 3));
        assert_eq!((b.asked(1), b.missing(3)), (vec![], vec![blob("b"), blob("c")]));
        b.hand(3);
        assert_eq!(b.asked(1), [fetch("c")]);
    }

    #[test]
    fn a_replica_has_no_more_pieces_under_way_than_its_node_has_room_for() {
        let mut b = Bench::new();
        b.room = 1;
        b.tell(3, append(0, 0, vec![write(1, "a", None), write(2, "b", None), write(3, "c", None)], 3));
        assert_eq!(b.asked(1), [fetch("a")]);
        let under_way = |b: &Bench, node: u32| {
            let group = &b.replicas[&n(node)].group;
            (group.fetching(), group.unasked())
        };
        assert_eq!(under_way(&b, 3), (1, true));
        // With more room it asks for more, up to as many as it asks for at a
        // time
        b.room = 5;
        b.at(3, |group, now, _, out| group.fetch(now, out));
        assert_eq!((b.asked(1), under_way(&b, 3)), (vec![fetch("b")], (2, true)));

        b.tell(2, append(0, 0, vec![write(1, "a", None)], 1));
        assert_eq!((b.asked(1), under_way(&b, 2)), (vec![fetch("a")], (1, false)));
    }

    #[test]
    fn a_replica_answers_with_the_object_as_its_store_has_it() {
        let mut b = Bench::new();
        b.committed(1);
        let asks = |b: &mut Bench, of: u32, from: u32, incarnation: u64, name: &str| {
            let (from, start) = (n(from), Incarnation(incarnation));
            b.at(of, |group, now, lease, out| group.step(now, lease, from, start, fetch(name), out));
            b.hand(of);
            b.take(from.0)
        };
        // 4.3: and how far that has applied the log; or that there is no
        // such object
        assert_eq!(asks(&mut b, 1, 3, 1, "a"), [piece("a", 1)]);
        let absent = |as_of: u64, name: &str| {
            Body::Piece { object: blob(name), piece: Ok((as_of, whole(Content::Blob(None)))) }
        };
        assert_eq!(asks(&mut b, 1, 3, 1, "none"), [absent(1, "none")]);
        // So does one that is not the primary: this one has yet to learn
        // that the entry is committed
        assert_eq!(asks(&mut b, 2, 3, 1, "a"), [absent(0, "a")]);
        // Not another start of the node, or a node that holds no replica
        assert_eq!([asks(&mut b, 1, 3, 2, "a"), asks(&mut b, 1, 4, 1, "a")], [vec![], vec![]]);
        // What entries that are committed left is that without a lease too
        b.lease = b.now;
        assert_eq!(asks(&mut b, 1, 3, 1, "a"), [piece("a", 1)]);
        // An object that is missing here as well
        b.store(1, Request::Differs { object: blob("a") });
        assert_eq!(asks(&mut b, 1, 3, 1, "a"), [none("a", 1)]);
        // What it was asked for in the epoch before it leaves unanswered: the
        // replica asks again
        b.at(1, |group, now, lease, out| group.step(now, lease, n(3), Incarnation(1), fetch("a"), out));
        b.at(1, |group, now, _, out| group.configure(now, config(2), out));
        b.hand(1);
        assert_eq!(b.take(3), []);
    }

    #[test]
    fn a_replica_that_waits_for_a_piece_applies_no_further_than_the_piece_needs() {
        let mut b = Bench::new();
        b.tell(3, append(0, 0, vec![write(1, "a", None)], 1));
        // G5: the store takes a piece when the log here is applied as far as
        // it was there,
        b.tell(3, piece("a", 3));
        let more = (2..=4).map(|number| write(number, "b", Some("x"))).collect();
        b.tell(3, append(1, 1, more, 2));
        assert_eq!((b.group(3).commit(), b.log(3).1, b.missing(3)), (2, 1, vec![blob("a")]));
        // 4.3: and not when it is applied further, so that is not done
        b.tell(3, append(4, 1, vec![], 4));
        assert_eq!((b.group(3).commit(), b.log(3).1, b.missing(3)), (4, 3, vec![]));
        // With no piece to wait for, what is committed is applied
        b.hand(3);
        assert_eq!(b.log(3).1, 4);
    }

    #[test]
    fn a_replica_applies_what_it_held_back_when_every_replica_was_asked_in_vain() {
        let mut b = Bench::new();
        b.tell(3, append(0, 0, vec![write(1, "a", None)], 1));
        let more = (2..=3).map(|number| write(number, "b", Some("x"))).collect();
        b.tell(3, append(1, 1, more, 3));
        assert_eq!((b.group(3).commit(), b.log(3).1), (3, 1));
        b.tell(3, none("a", 3));
        assert_eq!((b.asked(2), b.log(3).1), (vec![fetch("a")], 1));
        // G5: it waits for no piece now
        b.hears(3, 2, none("a", 3));
        assert_eq!((b.group(3).fetching(), b.log(3).1), (0, 3));
    }

    #[test]
    fn a_piece_that_is_too_old_is_asked_for_once_more_and_then_of_the_next_replica() {
        let mut b = Bench::new();
        b.tell(3, append(0, 0, vec![write(1, "a", None), write(2, "a", None)], 2));
        assert_eq!(b.asked(1), [fetch("a")]);
        // 4.3: the log here is beyond an entry that the piece does not have.
        // The replica that gave it may have applied that entry a while later,
        b.tell(3, piece("a", 1));
        b.hand(3);
        b.pass(ms(99));
        assert_eq!((b.asked(1), b.missing(3)), (vec![], vec![blob("a")]));
        b.pass(ms(1));
        assert_eq!(b.asked(1), [fetch("a")]);
        // and if it has not, another may hold the object as it is now
        b.tell(3, piece("a", 1));
        b.hand(3);
        assert_eq!((b.asked(1), b.asked(2), b.missing(3)), (vec![], vec![fetch("a")], vec![blob("a")]));
        b.hears(3, 2, piece("a", 2));
        b.hand(3);
        assert_eq!((b.missing(3), b.group(3).fetching()), (vec![], 0));
        // What the store took, and lost again before the replica heard of
        // it, is asked for as anything else that is missing
        b.lose(3, "a");
        b.tell(3, piece("a", 2));
        b.lose(3, "a");
        b.hand(3);
        assert_eq!((b.asked(1), b.missing(3)), (vec![fetch("a"), fetch("a")], vec![blob("a")]));
    }

    /// @name is no object that the replica which says this holds, with its
    /// log applied up to @as_of.
    fn none(name: &str, as_of: u64) -> Body {
        Body::Piece { object: blob(name), piece: Err(as_of) }
    }

    #[test]
    fn an_object_is_fetched_piece_by_piece_of_the_replica_that_gave_the_last() {
        let mut b = Bench::new();
        b.tell(3, append(0, 0, vec![write(1, "a", None)], 1));
        assert_eq!(b.asked(1), [fetch("a")]);
        // 4.3: when the store has taken a piece, the next is asked for from
        // where that one ended
        b.tell(3, piece_at("a", 1, 0, "0123", Some(4)));
        assert_eq!(b.asked(1), []);
        b.hand(3);
        assert_eq!((b.asked(1), b.missing(3), b.group(3).fetching()), (vec![fetch_from("a", 4)], vec![blob("a")], 1));
        b.tell(3, piece_at("a", 1, 4, "4567", Some(8)));
        b.hand(3);
        assert_eq!(b.asked(1), [fetch_from("a", 8)]);
        b.tell(3, piece_at("a", 1, 8, "89", None));
        b.hand(3);
        assert_eq!((b.asked(1), b.missing(3), b.group(3).fetching()), (vec![], vec![], 0));
        let all = Request::Fetch { object: blob("a"), from: Place::Byte(0), limit: u32::MAX };
        let Body::Piece { piece: Ok(held), .. } = piece_at("a", 1, 0, "0123456789", None) else { unreachable!() };
        assert_eq!(b.store(3, all), Answer::Fetched(Ok(held)));
    }

    #[test]
    fn a_piece_is_taken_that_begins_where_the_object_is_asked_for() {
        let mut b = Bench::new();
        b.tell(3, append(0, 0, vec![write(1, "a", None)], 1));
        b.tell(3, piece_at("a", 1, 0, "0123", Some(4)));
        b.hand(3);
        assert_eq!(b.asked(1), [fetch("a"), fetch_from("a", 4)]);
        // Not the one before it, which was sent twice, nor a later one
        b.tell(3, piece_at("a", 1, 0, "0123", Some(4)));
        b.tell(3, piece_at("a", 1, 8, "89", None));
        assert_eq!((b.replicas[&n(3)].answers.len(), b.group(3).fetching()), (0, 1));
        // The piece that it is to have is asked for as one that has not come
        b.pass(ms(100));
        assert_eq!(b.asked(1), [fetch_from("a", 4)]);
        b.tell(3, piece_at("a", 1, 4, "4567", None));
        assert_eq!(b.missing(3), []);
    }

    #[test]
    fn an_object_begins_anew_when_the_store_does_not_take_a_piece_of_it() {
        let mut b = Bench::new();
        b.tell(3, append(0, 0, vec![write(1, "a", None)], 1));
        b.tell(3, piece_at("a", 1, 0, "0123", Some(4)));
        b.hand(3);
        assert_eq!(b.asked(1), [fetch("a"), fetch_from("a", 4)]);
        // 4.3: the store has not kept what it took: a media error
        b.lose(3, "a");
        b.tell(3, piece_at("a", 1, 4, "4567", Some(8)));
        b.hand(3);
        assert_eq!((b.asked(1), b.missing(3), b.group(3).fetching()), (vec![], vec![blob("a")], 1));
        b.pass(ms(100));
        assert_eq!(b.asked(1), [fetch("a")]);
        b.tell(3, piece_at("a", 1, 0, "0123", Some(4)));
        b.hand(3);
        assert_eq!(b.asked(1), [fetch_from("a", 4)]);
    }

    #[test]
    fn the_next_replica_is_asked_for_an_object_from_where_its_last_piece_ended() {
        let mut b = Bench::new();
        b.tell(3, append(0, 0, vec![write(1, "a", None)], 1));
        b.pass(ms(100));
        assert_eq!(b.asked(1), [fetch("a"), fetch("a")]);
        b.tell(3, piece_at("a", 1, 0, "0123", Some(4)));
        b.hand(3);
        assert_eq!(b.asked(1), [fetch_from("a", 4)]);
        // 4.3: a replica is asked once more for each piece that does not come
        b.pass(ms(100));
        assert_eq!((b.asked(1), b.asked(2)), (vec![fetch_from("a", 4)], vec![]));
        b.pass(ms(100));
        assert_eq!((b.asked(1), b.asked(2)), (vec![], vec![fetch_from("a", 4)]));
        // The one that gives a piece is asked for the next
        b.hears(3, 2, piece_at("a", 1, 4, "45", Some(6)));
        b.hand(3);
        assert_eq!((b.asked(1), b.asked(2)), (vec![], vec![fetch_from("a", 6)]));
        // What the replica holds of the object it keeps while every replica
        // is asked in vain, and when the group is another
        b.hears(3, 2, none("a", 1));
        assert_eq!(b.group(3).fetching(), 0);
        b.pass(ms(1000));
        assert_eq!(b.asked(1), [fetch_from("a", 6)]);
        b.at(3, |group, now, _, out| group.configure(now, config(2), out));
        assert_eq!(b.asked(1), [fetch_from("a", 6)]);
    }

    #[test]
    fn between_the_pieces_of_an_object_a_replica_applies_no_further_than_each_needs() {
        let mut b = Bench::new();
        b.tell(3, append(0, 0, vec![write(1, "a", None)], 1));
        b.tell(3, piece_at("a", 1, 0, "0123", Some(4)));
        b.hand(3);
        let more = (2..=4).map(|number| write(number, "b", Some("x"))).collect();
        b.tell(3, append(1, 1, more, 4));
        assert_eq!((b.group(3).commit(), b.log(3).1), (4, 1));
        // G5: the next piece is as of an entry that the log here has yet to
        // pass
        b.tell(3, piece_at("a", 3, 4, "4567", None));
        assert_eq!((b.log(3).1, b.missing(3)), (3, vec![]));
        b.hand(3);
        assert_eq!(b.log(3).1, 4);
    }

    #[test]
    fn a_replica_gives_an_object_in_pieces_of_as_many_bytes_as_it_is_to() {
        let mut b = Bench::with(Tuning { piece: 4, ..tuning() });
        b.ask(1, put("a", "0123456789"));
        b.run();
        (1..=3).for_each(|node| b.flush(node));
        b.run();
        let mut gives = |at: u64| {
            b.hears(1, 3, fetch_from("a", at));
            b.hand(1);
            b.take(3)
        };
        assert_eq!(gives(0), [piece_at("a", 1, 0, "0123", Some(4))]);
        assert_eq!(gives(4), [piece_at("a", 1, 4, "4567", Some(8))]);
        assert_eq!(gives(8), [piece_at("a", 1, 8, "89", None)]);
        // A blob has nothing from a key on
        b.hears(1, 3, Body::Fetch { object: blob("a"), from: Place::Key(bytes("k")) });
        b.hand(1);
        assert_eq!(b.take(3), []);
    }

    #[test]
    fn a_map_is_fetched_by_its_keys() {
        let mut b = Bench::new();
        let map = ObjectId { kind: Kind::Map, name: bytes("m") };
        let batch = Entry { name: bytes("m"), action: Action::Batch, ..entry(1, 1).0 };
        b.tell(3, append(0, 0, vec![(batch, None)], 1));
        let from = |key: &str| Body::Fetch { object: map.clone(), from: Place::Key(bytes(key)) };
        assert_eq!(b.asked(1), [from("")]);
        let version = Version { epoch: Epoch(1), seq: 1 };
        let some = |from: &str, key: &str, next: Option<&str>| {
            let content = Content::Map(Some((version, Keys::from([(bytes(key), (version, bytes("v")))]))));
            let piece = Piece { from: Place::Key(bytes(from)), content, next: next.map(|key| Place::Key(bytes(key))) };
            Body::Piece { object: map.clone(), piece: Ok((1, piece)) }
        };
        b.tell(3, some("", "a", Some("b")));
        b.hand(3);
        assert_eq!(b.asked(1), [from("b")]);
        b.tell(3, some("b", "c", None));
        b.hand(3);
        assert_eq!((b.asked(1), b.missing(3), b.group(3).fetching()), (vec![], vec![], 0));
    }

    #[test]
    fn a_replica_that_does_not_give_a_piece_is_followed_by_the_next() {
        let mut b = Bench::new();
        // With a learner, and a member on a node that the map has down
        let mut group = config(1);
        group.replicas.insert(n(4), (Role::Learner, Incarnation(1)));
        group.replicas.insert(n(5), (Role::InSync, Incarnation(1)));
        group.down.insert(n(5));
        b.at(3, |replica, now, _, out| replica.configure(now, group, out));
        b.tell(3, append(0, 0, vec![write(1, "a", None)], 1));
        assert_eq!((b.asked(1), b.group(3).deadline()), (vec![fetch("a")], Some(b.now + ms(100))));
        // 4.3: one that is silent for a while is asked once more,
        b.pass(ms(99));
        assert_eq!(b.asked(1), []);
        b.pass(ms(1));
        assert_eq!(b.asked(1), [fetch("a")]);
        // and then the next one is: after the primary, the members in sync
        b.pass(ms(100));
        assert_eq!((b.asked(1), b.asked(2)), (vec![], vec![fetch("a")]));
        // Each is asked once more
        b.pass(ms(100));
        assert_eq!((b.asked(2), b.asked(4)), (vec![fetch("a")], vec![]));
        // A piece is taken from the replica that is asked, and from no other
        // start of its node
        let answers = b.replicas[&n(3)].answers.len();
        b.tell(3, piece("a", 1));
        b.at(3, |replica, now, lease, out| replica.step(now, lease, n(2), Incarnation(2), piece("a", 1), out));
        assert_eq!((b.replicas[&n(3)].answers.len(), b.group(3).fetching()), (answers, 1));
        // After one that holds none either come the learners, at once. A
        // replica on a node that is down is not asked
        b.hears(3, 2, none("a", 1));
        assert_eq!((b.asked(2), b.asked(4)), (vec![], vec![fetch("a")]));
        b.hears(3, 4, none("a", 1));
        assert_eq!((b.asked(4), b.asked(5), b.group(3).fetching()), (vec![], vec![], 0));
    }

    #[test]
    fn what_every_replica_was_asked_for_in_vain_is_asked_for_again_after_a_while() {
        let mut b = Bench::new();
        b.tell(3, append(0, 0, vec![write(1, "a", None), write(2, "b", None), write(3, "c", None)], 3));
        assert_eq!(b.asked(1), [fetch("a"), fetch("b")]);
        b.tell(3, none("a", 3));
        assert_eq!(b.asked(2), [fetch("a")]);
        // 4.3: it leaves its place among the pieces that are under way,
        b.hears(3, 2, none("a", 3));
        let waits = |b: &Bench| (b.group(3).fetching(), b.group(3).unasked());
        assert_eq!((b.asked(1), waits(&b)), (vec![fetch("c")], (2, false)));
        b.tell(3, piece("b", 3));
        b.tell(3, piece("c", 3));
        b.hand(3);
        assert_eq!((b.missing(3), waits(&b)), (vec![blob("a")], (0, false)));
        assert_eq!(b.group(3).deadline(), Some(b.now + ms(1000)));
        // and is asked for from the first when a slow replica has had its
        // time
        b.pass(ms(999));
        assert_eq!(b.asked(1), []);
        b.pass(ms(1));
        assert_eq!((b.asked(1), waits(&b)), (vec![fetch("a")], (1, false)));
    }

    #[test]
    fn a_group_that_has_changed_is_asked_at_once_for_what_is_missing() {
        let mut b = Bench::new();
        b.tell(3, append(0, 0, vec![write(1, "a", None)], 1));
        b.tell(3, none("a", 1));
        assert_eq!((b.asked(1), b.asked(2)), (vec![fetch("a")], vec![fetch("a")]));
        let configure = |b: &mut Bench, config: Config| {
            b.at(3, |group, now, _, out| group.configure(now, config, out));
            (b.asked(1), b.asked(2))
        };
        // 4.3: from the first, which is the primary of the epoch,
        let moved = Config { primary: Some(start(2)), ..config(2) };
        assert_eq!(configure(&mut b, moved.clone()), (vec![], vec![fetch("a")]));
        // and so with another start of a replica, or a node that the map has
        // down or up: one that was not asked may hold the object
        let started = Config { replicas: learns(2).replicas, ..moved.clone() };
        assert_eq!(configure(&mut b, started.clone()), (vec![], vec![fetch("a")]));
        let down = Config { down: [n(2)].into(), ..started };
        assert_eq!(configure(&mut b, down.clone()), (vec![fetch("a")], vec![]));
        // What every replica was asked for in vain is asked for with the
        // rest
        b.tell(3, none("a", 1));
        assert_eq!((b.group(3).fetching(), b.group(3).deadline()), (0, Some(b.now + ms(1000))));
        assert_eq!(configure(&mut b, Config { primary: None, ..config(3) }), (vec![fetch("a")], vec![]));
        // The piece of a replica that was asked before is of no group that
        // the replica knows
        b.hears(3, 2, piece("a", 1));
        assert_eq!(b.missing(3), [blob("a")]);
    }

    /// The replicas ask their stores and each other until none has more to
    /// say. No time passes.
    fn talk(b: &mut Bench) {
        for _ in 0..8 {
            b.run();
            (1..=3).for_each(|node| b.hand(node));
        }
    }

    /// What the client is told that asks the primary for @op.
    fn told(b: &mut Bench, number: u64, op: Op) -> Option<Result<Done, Error>> {
        b.ask(number, op);
        b.hand(1);
        b.replies.pop().filter(|(request, _)| *request == rid(number)).map(|(_, result)| result)
    }

    fn read(name: &str) -> Op {
        Op::Read { name: bytes(name), at: 0, len: 1 }
    }

    /// A change of the first byte of the blob.
    fn part(name: &str) -> Op {
        Op::Write { name: bytes(name), at: 0, data: bytes("y"), expect: None }
    }

    #[test]
    fn an_object_that_no_other_member_holds_is_unfound() {
        let mut b = Bench::new();
        b.ask(1, put("a", "x"));
        b.settle();
        (1..=3).for_each(|node| b.lose(node, "a"));
        // Until the members have answered, it may yet come
        assert_eq!(told(&mut b, 2, read("a")), Some(Err(Error::Busy)));
        talk(&mut b);
        // 4.6: a read of it fails, and a change of part of it
        assert_eq!(told(&mut b, 3, read("a")), Some(Err(Error::Unfound)));
        assert_eq!(told(&mut b, 4, part("a")), Some(Err(Error::Unfound)));
        // The group as it is after a change may hold it, and is asked
        b.at(1, |group, now, _, out| group.configure(now, Config { down: [n(3)].into(), ..config(1) }, out));
        b.at(1, |group, now, _, out| group.configure(now, config(1), out));
        assert_eq!(told(&mut b, 5, read("a")), Some(Err(Error::Busy)));
        talk(&mut b);
        assert_eq!(told(&mut b, 6, read("a")), Some(Err(Error::Unfound)));
        // What puts it is carried out, and it is there again
        b.ask(7, put("a", "z"));
        b.settle();
        assert_eq!(b.replies.pop(), Some((rid(7), written(1, 2))));
        let blob = Some((bytes("z"), 1, Version { epoch: Epoch(1), seq: 2 }));
        assert_eq!(told(&mut b, 8, read("a")), Some(Ok(Done::Read { blob })));
        // Lost once more, it is asked for as anything else that is missing
        b.lose(1, "a");
        assert_eq!((b.group(1).fetching(), told(&mut b, 9, read("a"))), (1, Some(Err(Error::Busy))));
    }

    #[test]
    fn what_the_only_replica_of_a_group_loses_is_unfound_at_once() {
        let mut b = Bench::new();
        b.ask(1, put("a", "x"));
        b.settle();
        let alone = Config { replicas: [(n(1), (Role::InSync, Incarnation(1)))].into(), min: 1, ..config(2) };
        b.at(1, |group, now, _, out| group.configure(now, alone, out));
        b.lose(1, "a");
        // 4.6: there is nobody to ask
        assert_eq!((b.group(1).fetching(), told(&mut b, 2, read("a"))), (0, Some(Err(Error::Unfound))));
    }

    #[test]
    fn an_object_that_a_learner_may_hold_is_not_unfound() {
        let mut b = Bench::new();
        let mut group = config(1);
        group.replicas.insert(n(4), (Role::Learner, Incarnation(1)));
        b.at(3, |replica, now, _, out| replica.configure(now, group.clone(), out));
        b.tell(3, append(0, 0, vec![write(1, "a", None)], 1));
        let members = |b: &mut Bench| {
            assert_eq!(b.asked(1), [fetch("a")]);
            b.tell(3, none("a", 1));
            b.hears(3, 2, none("a", 1));
        };
        members(&mut b);
        // 4.6: one that says nothing has yet to say that it holds none
        b.pass(ms(100));
        b.pass(ms(100));
        assert_eq!((b.asked(4).len(), b.group(3).fetching(), b.group(3).unfound().len()), (2, 0, 0));
        b.pass(ms(1000));
        members(&mut b);
        b.hears(3, 4, none("a", 1));
        assert_eq!((b.asked(4).len(), b.group(3).unfound().len()), (1, 1));
        // Nor has one on a node that the map has down, which is not asked
        group.down.insert(n(4));
        b.at(3, |replica, now, _, out| replica.configure(now, group, out));
        assert_eq!(b.group(3).unfound().len(), 0);
        members(&mut b);
        assert_eq!((b.asked(4).len(), b.group(3).unfound().len()), (0, 0));
        // Its own node it does not wait for
        b.at(3, |replica, now, _, out| replica.configure(now, Config { down: [n(3)].into(), ..config(1) }, out));
        members(&mut b);
        assert_eq!(b.group(3).unfound().len(), 1);
    }

    #[test]
    fn an_object_is_not_unfound_while_a_member_has_yet_to_say_that_it_holds_none() {
        let mut b = Bench::new();
        b.ask(1, put("a", "x"));
        b.settle();
        (1..=3).for_each(|node| b.lose(node, "a"));
        // The second member hears nothing
        let apart = |b: &mut Bench| {
            for _ in 0..4 {
                b.take(2);
                b.run();
                [1, 3].into_iter().for_each(|node| b.hand(node));
            }
        };
        apart(&mut b);
        b.pass(ms(100));
        apart(&mut b);
        b.pass(ms(100));
        apart(&mut b);
        // 4.6: it may hold the object,
        assert_eq!((b.group(1).fetching(), told(&mut b, 2, read("a"))), (0, Some(Err(Error::Busy))));
        // and so may one on a node that the map has down
        b.at(1, |group, now, _, out| group.configure(now, Config { down: [n(2)].into(), ..config(1) }, out));
        apart(&mut b);
        assert_eq!((b.group(1).fetching(), told(&mut b, 3, read("a"))), (0, Some(Err(Error::Busy))));
        // It says that it holds none
        b.at(1, |group, now, _, out| group.configure(now, config(1), out));
        talk(&mut b);
        assert_eq!(told(&mut b, 4, read("a")), Some(Err(Error::Unfound)));
    }

    #[test]
    fn a_replica_that_has_applied_less_has_yet_to_say_that_it_holds_none() {
        let mut b = Bench::new();
        b.tell(3, append(0, 0, vec![write(1, "a", None), write(2, "a", None)], 2));
        assert_eq!(b.asked(1), [fetch("a")]);
        // 4.6: the second entry may be what gives the object back to the
        // primary. It is asked once more when it may have applied that,
        b.tell(3, none("a", 1));
        b.pass(ms(99));
        assert_eq!((b.asked(1), b.asked(2), b.group(3).fetching()), (vec![], vec![], 1));
        b.pass(ms(1));
        assert_eq!(b.asked(1), [fetch("a")]);
        // and then the next replica is. The object may yet come
        b.tell(3, none("a", 1));
        assert_eq!(b.asked(2), [fetch("a")]);
        b.hears(3, 2, none("a", 2));
        assert_eq!((b.group(3).fetching(), b.group(3).unfound().len()), (0, 0));
        // One that has applied as much has said that it holds none
        b.pass(ms(1000));
        assert_eq!(b.asked(1), [fetch("a")]);
        b.tell(3, none("a", 2));
        assert_eq!(b.asked(2), [fetch("a")]);
        b.hears(3, 2, none("a", 1));
        assert_eq!((b.asked(2), b.group(3).unfound().len()), (vec![], 0));
        b.pass(ms(100));
        assert_eq!(b.asked(2), [fetch("a")]);
        b.hears(3, 2, none("a", 3));
        assert_eq!((b.group(3).fetching(), b.group(3).unfound().len()), (0, 1));
    }

    #[test]
    fn a_replica_whose_piece_is_too_old_has_yet_to_say_that_it_holds_none() {
        let mut b = Bench::new();
        b.tell(3, append(0, 0, vec![write(1, "a", None), write(2, "a", None)], 2));
        assert_eq!(b.asked(1), [fetch("a")]);
        b.tell(3, piece("a", 1));
        b.hand(3);
        b.pass(ms(100));
        assert_eq!(b.asked(1), [fetch("a")]);
        b.tell(3, piece("a", 1));
        b.hand(3);
        // 4.6: the primary holds the object, as it was
        assert_eq!(b.asked(2), [fetch("a")]);
        b.hears(3, 2, none("a", 2));
        assert_eq!((b.group(3).fetching(), b.group(3).unfound().len()), (0, 0));
    }

    #[test]
    fn a_replica_that_holds_none_says_how_far_it_had_applied_when_its_store_was_asked() {
        let mut b = Bench::new();
        b.ask(1, put("a", "x"));
        b.settle();
        b.lose(1, "a");
        b.sent.clear();
        b.hears(1, 3, fetch("a"));
        // 4.6: what it applies before its store has answered may be what
        // gives it the object
        b.ask(2, put("a", "y"));
        b.settle();
        b.hand(1);
        assert!(b.take(3).contains(&none("a", 1)));
    }

    #[test]
    fn a_piece_of_the_group_as_it_was_leaves_no_object_unfound() {
        let mut b = Bench::new();
        let with = |epoch: u64, fifth: Role| {
            let mut group = config(epoch);
            group.replicas.insert(n(4), (Role::Learner, Incarnation(1)));
            group.replicas.insert(n(5), (fifth, Incarnation(1)));
            group
        };
        b.at(3, |replica, now, _, out| replica.configure(now, with(1, Role::Learner), out));
        b.tell(3, append(0, 0, vec![write(1, "a", None), write(2, "a", None)], 2));
        // The members hold none, and a learner what is too old
        b.tell(3, none("a", 2));
        b.hears(3, 2, none("a", 2));
        assert_eq!((b.asked(1), b.asked(4)), (vec![fetch("a")], vec![fetch("a")]));
        b.hears(3, 4, piece("a", 1));
        // 4.6: a member that the group has since then was not asked
        b.at(3, |replica, now, _, out| replica.configure(now, with(2, Role::InSync), out));
        b.hand(3);
        b.pass(ms(100));
        assert_eq!(b.asked(4), [fetch("a")]);
        b.hears(3, 4, none("a", 2));
        assert_eq!((b.group(3).fetching(), b.group(3).unfound.len()), (0, 0));
        // It is when the others have had their time
        b.pass(ms(1000));
        assert_eq!(b.asked(1), [fetch("a")]);
        b.tell(3, none("a", 2));
        b.hears(3, 2, none("a", 2));
        assert_eq!(b.asked(5), [fetch("a")]);
        b.hears(3, 5, piece("a", 2));
        b.hand(3);
        assert_eq!(b.missing(3), []);
    }

    #[test]
    fn a_primary_fetches_what_it_is_missing_and_holds_back_nothing() {
        let mut b = Bench::new();
        b.committed(1);
        b.lose(1, "a");
        assert_eq!((b.asked(2), b.missing(1)), (vec![fetch("a")], vec![blob("a")]));
        // The member has yet to learn that the entry is committed, and what it
        // has is too old
        b.gives(2, 1, "a");
        b.run();
        b.hand(1);
        assert_eq!((b.asked(2), b.missing(1)), (vec![], vec![blob("a")]));
        // 3.4: the reads are the primary's. It applies what is committed,
        // whatever it waits for
        b.ask(2, put("b", "y"));
        b.settle();
        assert_eq!((b.log(1).1, told(&mut b, 3, read("b")).map(|result| result.is_ok())), (2, Some(true)));
        assert_eq!(told(&mut b, 4, read("a")), Some(Err(Error::Busy)));
        // The member is asked once more when it has had the time to apply
        // what the primary had
        b.pass(ms(90));
        assert_eq!(b.asked(2), [fetch("a")]);
        b.gives(2, 1, "a");
        b.run();
        b.hand(1);
        assert_eq!((b.missing(1), told(&mut b, 5, read("a")).map(|result| result.is_ok())), (vec![], Some(true)));
    }

    #[test]
    fn a_replica_takes_no_change_of_part_of_a_blob_that_it_is_missing() {
        let mut b = Bench::new();
        b.ask(1, put("a", "x"));
        b.settle();
        b.lose(3, "a");
        assert_eq!(b.asked(1), [fetch("a")]);
        let part = |number: u64| {
            (Entry { action: Action::Write { at: 0 }, ..write(number, "a", None).0 }, Some(bytes("y")))
        };
        let other = |number: u64| write(number, "b", Some("x"));
        let acked = |b: &mut Bench| b.take(1).into_iter().rev().find(|body| matches!(body, Body::Ack { .. }));
        // G9: nor what follows it. Its acknowledgement shows where it stopped
        b.tell(3, append(1, 1, vec![other(2), part(3), other(4)], 1));
        b.flush(3);
        assert_eq!((b.log(3).0, acked(&mut b)), (vec![1, 2], Some(Body::Ack { end: 2, commit: 1, complete: false })));
        // With the blob whole again it takes them
        b.tell(3, piece("a", 1));
        b.hand(3);
        b.tell(3, append(2, 1, vec![part(3), other(4)], 1));
        assert_eq!((b.missing(3), b.log(3).0), (vec![], vec![1, 2, 3, 4]));

        // What is committed waits for no replica, and is taken as it comes
        b.lose(3, "a");
        b.tell(3, append(4, 1, vec![part(5), part(6)], 5));
        assert_eq!((b.missing(3), b.log(3).0), (vec![blob("a")], vec![1, 2, 3, 4, 5]));
        // 4.6: and so is a change of a blob that no replica holds, which no
        // fetch brings back
        b.tell(3, none("a", 1));
        let answers = b.replicas[&n(3)].answers.len();
        b.tell(3, append(5, 1, vec![part(6)], 5));
        // It takes nothing, and asks its store for nothing
        assert_eq!((b.log(3).0, b.replicas[&n(3)].answers.len()), (vec![1, 2, 3, 4, 5], answers));
        b.hears(3, 2, none("a", 1));
        b.tell(3, append(5, 1, vec![part(6)], 5));
        assert_eq!((b.missing(3), b.log(3).0), (vec![blob("a")], vec![1, 2, 3, 4, 5, 6]));
    }

    #[test]
    fn a_group_commits_a_change_of_part_of_a_blob_that_all_its_members_have_lost() {
        let mut b = Bench::new();
        b.ask(1, put("a", "x"));
        b.settle();
        // The others lose it, and then the primary, with the change in its
        // log
        b.lose(2, "a");
        b.lose(3, "a");
        b.ask(2, part("a"));
        b.lose(1, "a");
        talk(&mut b);
        assert_eq!((b.log(1).0, b.log(2).0, b.log(3).0), (vec![1, 2], vec![1], vec![1]));
        // 4.6: they find that no replica holds it, and take the change when
        // the primary sends it again
        b.pass(ms(100));
        b.settle();
        assert_eq!((b.log(2).0, b.log(3).0, b.replies.pop()), (vec![1, 2], vec![1, 2], Some((rid(2), written(1, 2)))));
        assert_eq!(told(&mut b, 3, read("a")), Some(Err(Error::Unfound)));
    }

    #[test]
    fn a_primary_changes_no_part_of_a_blob_that_it_is_missing() {
        let mut b = Bench::new();
        b.ask(1, put("a", "x"));
        b.settle();
        // A change that waits for room among the entries
        (2..=5).for_each(|number| b.ask(number, put("b", "x")));
        b.ask(6, part("a"));
        b.run();
        b.lose(1, "a");
        // G9: the client tries again, and finds the blob fetched
        assert_eq!(told(&mut b, 7, part("a")), Some(Err(Error::Busy)));
        b.take(2);
        b.settle();
        assert_eq!((b.log(1).0, b.replies.pop()), (vec![1, 2, 3, 4, 5], Some((rid(6), Err(Error::Busy)))));
        // What replaces the blob needs none of it
        b.ask(8, put("a", "z"));
        b.settle();
        assert_eq!((b.missing(1), b.replies.pop()), (vec![], Some((rid(8), written(1, 6)))));
        b.ask(9, part("a"));
        assert_eq!(b.log(1).0, [1, 2, 3, 4, 5, 8, 9]);
    }

    #[test]
    fn an_object_that_an_entry_makes_whole_is_not_waited_for() {
        let mut b = Bench::new();
        b.tell(3, append(0, 0, vec![write(1, "a", None), write(2, "b", None), write(3, "a", Some("x"))], 2));
        b.tell(3, append(3, 1, vec![], 3));
        assert_eq!((b.asked(1), b.log(3).1), (vec![fetch("a"), fetch("b")], 2));
        // The piece of the one takes the log to the entry that puts the
        // other
        b.tell(3, piece("b", 3));
        b.hand(3);
        assert_eq!((b.missing(3), b.group(3).deadline()), (vec![], None));
        // ... whose piece, if it comes, is of no use
        b.tell(3, piece("a", 3));
        assert_eq!(b.replicas[&n(3)].answers.len(), 0);
    }

    #[test]
    fn a_replica_that_becomes_primary_waits_for_no_piece() {
        let mut b = Bench::new();
        b.tell(2, append(0, 0, vec![write(1, "a", None), write(2, "b", Some("x"))], 1));
        b.tell(2, append(2, 1, vec![], 2));
        assert_eq!((b.group(2).commit(), b.log(2).1), (2, 1));
        assert_eq!(b.asked(1), [fetch("a")]);
        // 3.4: what a primary reads has every entry that is committed. It
        // asks the members for what it is missing
        b.at(2, |group, now, _, out| group.configure(now, Config { primary: Some(start(2)), ..config(2) }, out));
        assert_eq!((b.log(2).1, b.asked(1), b.asked(3)), (2, vec![fetch("a")], vec![]));
    }

    #[test]
    fn a_replica_is_complete_when_it_holds_every_object_as_its_log_leaves_it() {
        let mut b = Bench::new();
        // 4.1: an entry that came without the bytes of its write leaves its
        // object missing, which the store says when it has applied the
        // entry. A delete has no bytes to come without, and neither has
        // the entry of a write that was refused
        let gone = (Entry { action: Action::Delete { kind: Kind::Blob }, ..write(1, "c", None).0 }, None);
        let void = (Entry { action: Action::Refused { kind: Kind::Blob }, ..write(2, "c", None).0 }, None);
        b.tell(3, append(0, 0, vec![gone, void, write(3, "a", Some("x"))], 0));
        assert_eq!(b.complete(3, 3, 0), Some(true));
        b.tell(3, append(3, 1, vec![write(4, "b", None)], 0));
        assert_eq!((b.complete(3, 4, 0), b.complete(3, 4, 4)), (Some(false), Some(false)));
        b.hand(3);
        // Nor is it with an object missing, or with a piece on its way into
        // the store, where a crash could take it back
        assert_eq!(b.complete(3, 4, 4), Some(false));
        b.tell(3, piece("b", 4));
        assert_eq!((b.missing(3), b.complete(3, 4, 4)), (vec![], Some(false)));
        b.hand(3);
        assert_eq!(b.complete(3, 4, 4), Some(true));
    }

    #[test]
    fn what_an_entry_makes_whole_is_so_for_good_when_the_store_has_answered_the_apply() {
        let mut b = Bench::new();
        b.tell(3, append(0, 0, vec![write(1, "a", None)], 1));
        b.tell(3, append(1, 1, vec![write(2, "a", Some("y"))], 1));
        b.hand(3);
        // The piece is as of the entry that puts the object, and the store
        // has no use for it
        b.tell(3, piece("a", 2));
        b.tell(3, append(2, 1, vec![], 2));
        let answers = &mut b.replicas.get_mut(&n(3)).expect("a replica").answers;
        let (asked, refused) = answers.pop_back().expect("an answer");
        assert_eq!(refused, Answer::Installed(false));
        b.at(3, |group, now, lease, out| group.answer(now, lease, asked, refused, out));
        // 4.1: a crash could take back what the store has yet to answer
        assert_eq!((b.missing(3), b.complete(3, 2, 2)), (vec![], Some(false)));
        b.hand(3);
        assert_eq!(b.complete(3, 2, 2), Some(true));

        // Its answers come in no order: it has answered as far as the first
        // apply that it has yet to answer
        let mut b = Bench::new();
        let other = |number: u64| write(number, "b", Some("z"));
        b.tell(3, append(0, 0, vec![write(1, "a", None), write(2, "a", Some("y")), other(3), other(4)], 2));
        (3..=4).for_each(|commit| b.tell(3, append(4, 1, vec![], commit)));
        let answers = &mut b.replicas.get_mut(&n(3)).expect("a replica").answers;
        let (asked, second) = answers.remove(2).expect("the answer to the second of three applies");
        b.at(3, |group, now, lease, out| group.answer(now, lease, asked, second, out));
        assert_eq!((b.missing(3), b.complete(3, 4, 4)), (vec![], Some(false)));
        b.hand(3);
        assert_eq!(b.complete(3, 4, 4), Some(true));
    }

    #[test]
    fn a_tail_that_a_replica_has_not_compared_does_not_keep_it_from_being_complete() {
        let mut b = Bench::new();
        let entries = vec![write(1, "a", Some("x")), write(2, "b", Some("y")), write(3, "c", Some("z"))];
        b.tell(3, append(0, 0, entries, 1));
        b.hand(3);
        b.flush(3);
        // Which of its entries have their bytes a replica that starts does
        // not know. The primary of the next epoch has the first of them
        // alone: the others are never applied
        b.restart(3, learns(2));
        assert_eq!(b.complete(3, 1, 1), Some(true));
        // Entries that the primary has too are applied first
        assert_eq!((b.complete(3, 3, 1), b.complete(3, 3, 3)), (Some(false), Some(false)));
        b.hand(3);
        assert_eq!(b.complete(3, 3, 3), Some(true));
    }

    #[test]
    fn what_a_replica_says_that_it_is_complete_of_is_so_when_its_node_starts_again() {
        let mut b = Bench::new();
        b.tell(3, append(0, 0, vec![write(1, "a", None)], 1));
        b.flush(3);
        b.tell(3, append(1, 1, vec![write(2, "a", Some("y"))], 2));
        b.tell(3, piece("a", 2));
        b.hand(3);
        assert_eq!(b.complete(3, 2, 2), Some(true));
        // The store has made durable no more than it had to (store.md, the
        // seam)
        b.restart(3, config(1));
        assert_eq!((b.missing(3), b.log(3)), (vec![], (vec![1, 2], 2)));
    }

    #[test]
    fn a_request_that_comes_again_has_the_one_entry_and_its_answer() {
        let mut b = Bench::new();
        // 3.7: while its entry is on the way,
        b.ask(1, put("a", "x"));
        b.ask(1, put("a", "x"));
        b.run();
        assert_eq!((b.log(1).0, &b.replies), (vec![1], &vec![]));
        (1..=3).for_each(|node| b.flush(node));
        b.run();
        assert_eq!(b.replies, [(rid(1), written(1, 1))]);
        // and when it is committed
        b.ask(2, put("a", "y"));
        b.ask(1, put("a", "x"));
        assert_eq!((b.log(1).0, b.replies.len()), (vec![1, 2], 2));
        assert_eq!(b.replies[1], (rid(1), written(1, 1)));
    }

    #[test]
    fn writes_beyond_the_window_wait_and_beyond_those_are_told_to_come_again() {
        let mut b = Bench::new();
        (1..=7).for_each(|number| b.ask(number, put("a", "x")));
        // Four entries, two that wait, and one that is told
        assert_eq!((b.log(1).0, &b.replies), (vec![1, 2, 3, 4], &vec![(rid(7), Err(Error::Busy))]));
        // One that waits is not taken twice
        b.ask(5, put("a", "x"));
        b.ask(8, put("a", "x"));
        assert_eq!(b.replies.len(), 2);

        // They are entries when there is room, in the order they came
        b.run();
        (1..=3).for_each(|node| b.flush(node));
        b.run();
        assert_eq!((b.group(1).commit(), b.log(1).0), (4, vec![1, 2, 3, 4, 5, 6]));
        assert_eq!(b.replies[2..], (1..=4).map(|seq| (rid(seq), written(1, seq))).collect::<Vec<_>>());
    }

    #[test]
    fn the_window_is_of_bytes_too() {
        let mut b = Bench::new();
        let group = &mut b.replicas.get_mut(&n(1)).expect("the primary").group;
        group.tuning.bytes = 5;
        b.ask(1, put("a", "x"));
        b.ask(2, put("a", "four"));
        b.ask(3, put("a", "y"));
        // What is below the bound may reach it, or pass it, and then the
        // next waits
        assert_eq!(b.log(1).0, [1, 2]);

        // The first is committed, and its byte is the room that the third
        // wants
        b.deliver();
        b.deliver();
        (1..=3).for_each(|node| b.flush(node));
        b.take(2);
        b.take(3);
        b.run();
        assert_eq!((b.group(1).commit(), b.log(1).0), (1, vec![1, 2, 3]));
        assert_eq!(b.group(1).lead.as_ref().expect("it leads").bytes, 5);

        // A delete brings none
        b.pass(ms(100));
        b.run();
        (1..=3).for_each(|node| b.flush(node));
        b.run();
        b.ask(4, Op::Delete { object: ObjectId { kind: Kind::Blob, name: bytes("a") }, expect: None });
        assert_eq!((b.log(1).0, b.group(1).lead.as_ref().expect("it leads").bytes), (vec![1, 2, 3, 4], 0));
    }

    #[test]
    fn a_read_is_answered_from_what_is_applied_by_a_primary_that_still_leads() {
        let mut b = Bench::new();
        b.committed(1);
        b.replies.clear();
        let read = || Op::Read { name: bytes("a"), at: 0, len: 9 };
        let version = Version { epoch: Epoch(1), seq: 1 };

        // 3.4: the store is asked at once, and the answer is the reply
        b.ask(2, read());
        assert_eq!(b.replies, []);
        b.hand(1);
        assert_eq!(b.replies, [(rid(2), Ok(Done::Read { blob: Some((bytes("x"), 1, version)) }))]);
        b.ask(3, Op::Read { name: bytes("none"), at: 0, len: 9 });
        b.ask(4, Op::Stat { object: ObjectId { kind: Kind::Blob, name: bytes("a") } });
        b.hand(1);
        assert_eq!(b.replies[1..], [
            (rid(3), Ok(Done::Read { blob: None })),
            (rid(4), Ok(Done::Stat { object: Some((version, 1)) })),
        ]);

        // 10: with the lease run out while the store read, another may lead
        // by now and have written
        b.ask(5, read());
        b.lease = b.now;
        b.hand(1);
        assert_eq!(b.replies[3..], [(rid(5), Err(Error::Busy))]);
        // An answer that nobody waits for is nobody's
        b.at(1, |group, now, lease, out| group.answer(now, lease, 99, Answer::Done, out));
        assert_eq!(b.replies.len(), 4);
    }

    #[test]
    fn reads_beyond_those_that_the_store_may_have_are_told_to_come_again() {
        let mut b = Bench::new();
        b.committed(1);
        b.replies.clear();
        let read = || Op::Read { name: bytes("a"), at: 0, len: 9 };
        let blob = || Ok(Done::Read { blob: Some((bytes("x"), 1, Version { epoch: Epoch(1), seq: 1 })) });

        // Two at the store, and one that is told
        (2..=4).for_each(|number| b.ask(number, read()));
        assert_eq!(b.replies, [(rid(4), Err(Error::Busy))]);
        // One that comes again while the store has it is answered once,
        b.ask(2, read());
        b.hand(1);
        assert_eq!(b.replies[1..], [(rid(2), blob()), (rid(3), blob())]);
        // also where there is room for it
        b.ask(4, read());
        b.ask(4, read());
        b.hand(1);
        assert_eq!(b.replies[3..], [(rid(4), blob())]);
    }

    #[test]
    fn the_keys_of_a_map_are_written_and_read() {
        let mut b = Bench::new();
        let batch = [(bytes("k"), Some(bytes("v"))), (bytes("l"), Some(bytes("w")))];
        b.ask(1, Op::Batch { name: bytes("m"), batch: batch.into(), expect: None, keys: BTreeMap::new() });
        b.run();
        (1..=3).for_each(|node| b.flush(node));
        b.run();
        let version = Version { epoch: Epoch(1), seq: 1 };

        b.ask(2, Op::Get { name: bytes("m"), keys: vec![bytes("k"), bytes("none")] });
        b.ask(3, Op::Scan { name: bytes("m"), from: bytes("a"), to: None, limit: 1 });
        b.hand(1);
        let first = BTreeMap::from([(bytes("k"), (version, bytes("v")))]);
        assert_eq!(b.replies[1..], [
            (rid(2), Ok(Done::Got { values: Some(vec![Some((version, bytes("v"))), None]) })),
            (rid(3), Ok(Done::Keys { keys: Some((first, true)) })),
        ]);
    }

    fn v(seq: u64) -> Version {
        Version { epoch: Epoch(1), seq }
    }

    /// A put of @name that expects this of it.
    fn expects(name: &str, expect: Expect) -> Op {
        Op::Put { name: bytes(name), data: bytes("x"), expect: Some(expect) }
    }

    /// The requests in the primary's log whose writes were refused.
    fn refusals(b: &mut Bench) -> Vec<u64> {
        let Answer::Loaded(loaded) = b.store(1, Request::Load) else { panic!("no answer to a load") };
        let read = Request::ReadLog { after: loaded.base, upto: loaded.end, payloads: false };
        let Answer::Log(log) = b.store(1, read) else { panic!("no log") };
        let refused = |(entry, _): &(Entry, Option<Bytes>)| matches!(entry.action, Action::Refused { .. });
        log.into_iter().filter(refused).map(|(entry, _)| entry.request.number).collect()
    }

    /// Of the primary: the writes that wait for its store's word, those
    /// that wait for room, and the bytes that it counts.
    fn waits(b: &Bench) -> (usize, usize, usize) {
        let lead = b.group(1).lead.as_ref().expect("it leads");
        (lead.parked.len(), lead.waiting.len(), lead.bytes)
    }

    #[test]
    fn a_write_that_does_not_find_what_it_expects_gets_an_entry_that_changes_nothing() {
        let mut b = Bench::new();
        // 3.3: the store says what there is, and the write waits for that
        b.ask(1, expects("a", Expect::Absent));
        assert_eq!((b.log(1).0, waits(&b)), (vec![], (1, 0, 1)));
        b.hand(1);
        b.settle();
        assert_eq!((b.log(1), &b.replies), ((vec![1], 1), &vec![(rid(1), written(1, 1))]));

        b.ask(2, expects("a", Expect::Absent));
        b.hand(1);
        b.settle();
        // Every replica has the entry, and applies it
        assert_eq!((b.log(1), b.log(3), refusals(&mut b)), ((vec![1, 2], 2), (vec![1, 2], 2), vec![2]));
        assert_eq!(b.replies[1..], [(rid(2), Ok(Done::Refused))]);
        // 3.7: it is the one answer of the request
        b.ask(2, expects("a", Expect::Absent));
        assert_eq!(b.replies[2..], [(rid(2), Ok(Done::Refused))]);
        let blob = Some((bytes("x"), 1, v(1)));
        assert_eq!(told(&mut b, 3, read("a")), Some(Ok(Done::Read { blob })));
    }

    #[test]
    fn what_a_write_expects_is_held_against_the_entries_that_the_store_has_yet_to_apply() {
        let mut b = Bench::new();
        let delete = |expect| Op::Delete { object: blob("a"), expect: Some(expect) };
        // 3.3: none of these is committed, and the store is asked of none
        b.ask(1, put("a", "x"));
        b.ask(2, expects("a", Expect::Absent));
        b.ask(3, delete(Expect::At { version: v(1) }));
        b.ask(4, expects("a", Expect::Present));
        assert_eq!((b.log(1).0, refusals(&mut b), waits(&b).0), (vec![1, 2, 3, 4], vec![2, 4], 0));
        b.settle();

        // What is applied the store has
        b.ask(5, expects("a", Expect::Absent));
        assert_eq!(waits(&b).0, 1);
        b.hand(1);
        // A change of part of a blob makes it, and is its version
        b.ask(6, Op::Write { name: bytes("b"), at: 0, data: bytes("y"), expect: None });
        b.ask(7, expects("b", Expect::At { version: v(5) }));
        b.ask(8, expects("b", Expect::At { version: v(6) }));
        assert_eq!((b.log(1).0, refusals(&mut b), waits(&b).0), (vec![1, 2, 3, 4, 5, 6, 7, 8], vec![2, 4, 7], 0));
    }

    #[test]
    fn a_write_that_asked_the_store_is_held_against_what_the_store_has_applied_since() {
        let mut b = Bench::new();
        b.ask(1, put("a", "x"));
        b.settle();
        // The store says that the blob is there, as it was when it was asked
        b.ask(2, Op::Delete { object: blob("a"), expect: Some(Expect::Present) });
        b.ask(3, Op::Delete { object: blob("a"), expect: None });
        b.settle();
        assert_eq!((b.log(1), waits(&b).0), ((vec![1, 3], 2), 1));
        // 3.3: by then a delete has been written, committed and applied
        b.hand(1);
        b.settle();
        assert_eq!((b.log(1).0, refusals(&mut b)), (vec![1, 3, 2], vec![2]));
        assert_eq!(b.replies[2..], [(rid(2), Ok(Done::Refused))]);
        // Of what the store has applied, and has answered for, nothing is kept
        let lead = b.group(1).lead.as_ref().expect("it leads");
        assert!(lead.changed.is_empty() && lead.changes.is_empty());
    }

    #[test]
    fn what_an_entry_changed_is_known_when_the_log_has_dropped_the_entry() {
        let mut b = Bench::with(short());
        b.ask(1, expects("a", Expect::At { version: v(1) }));
        let primary = b.replicas.get_mut(&n(1)).expect("the primary");
        let (asked, word) = primary.answers.pop_back().expect("the word of the store");
        // While the write waits for that, the blob is put, and the head of the
        // log goes with the entry that put it (4.3)
        b.committed(2);
        for number in 3..=6 {
            b.ask(number, put("b", "x"));
            b.settle();
        }
        b.pass(ms(1000));
        b.hand(1);
        assert_eq!((b.begins(1), waits(&b).0), (3, 1));
        b.at(1, |group, now, lease, out| group.answer(now, lease, asked, word, out));
        b.settle();
        assert_eq!((b.log(1).0, refusals(&mut b)), (vec![5, 6, 1], vec![]));
    }

    #[test]
    fn of_what_two_entries_change_the_second_is_known_when_the_first_is_applied() {
        let mut b = Bench::new();
        b.ask(1, put("a", "x"));
        b.run();
        (1..=3).for_each(|node| b.flush(node));
        // The second is written before the primary learns that the first is
        // committed
        b.ask(2, put("a", "y"));
        b.run();
        assert_eq!((b.group(1).commit(), b.log(1)), (1, (vec![1, 2], 1)));
        b.ask(3, expects("a", Expect::At { version: v(1) }));
        b.ask(4, expects("a", Expect::At { version: v(2) }));
        assert_eq!((b.log(1).0, refusals(&mut b), waits(&b).0), (vec![1, 2, 3, 4], vec![3], 0));
    }

    #[test]
    fn a_write_that_waits_for_the_store_has_its_place_among_those_that_are_not_committed() {
        let mut b = Bench::new();
        let names = ["a", "b", "c", "d", "e"];
        (1..=5).for_each(|number| b.ask(number, expects(names[number as usize - 1], Expect::Absent)));
        assert_eq!((b.log(1).0, waits(&b)), (vec![], (4, 1, 4)));
        // A request that waits so is not taken twice
        b.ask(2, expects("b", Expect::Absent));
        assert_eq!(waits(&b), (4, 1, 4));
        // It is an entry when the store has answered, whatever came since
        b.hand(1);
        assert_eq!((b.log(1).0, waits(&b)), (vec![1, 2, 3, 4], (0, 1, 4)));
        b.settle();
        b.hand(1);
        assert_eq!(b.log(1).0, [1, 2, 3, 4, 5]);

        // Its bytes count as those of an entry do
        let mut b = Bench::new();
        b.replicas.get_mut(&n(1)).expect("the primary").group.tuning.bytes = 5;
        b.ask(1, Op::Put { name: bytes("a"), data: bytes("four"), expect: Some(Expect::Absent) });
        b.ask(2, expects("b", Expect::Absent));
        b.ask(3, put("c", "z"));
        assert_eq!((b.log(1).0, waits(&b)), (vec![], (2, 1, 5)));
        b.hand(1);
        assert_eq!((b.log(1).0, waits(&b)), (vec![1, 2], (0, 1, 5)));
        b.settle();
        assert_eq!((b.log(1).0, waits(&b)), (vec![1, 2, 3], (0, 0, 1)));
    }

    #[test]
    fn a_write_that_waits_for_the_store_waits_with_the_others_when_the_epoch_changes() {
        let mut b = Bench::new();
        b.replicas.get_mut(&n(1)).expect("the primary").group.tuning.window = 1;
        b.ask(1, expects("a", Expect::Absent));
        b.ask(2, put("b", "x"));
        (1..=3).for_each(|node| b.at(node, |group, now, _, out| group.configure(now, config(2), out)));
        // It is the first of them,
        assert_eq!(waits(&b), (0, 2, 0));
        b.pass(ms(0));
        assert_eq!(waits(&b), (1, 1, 1));
        // and the store is asked again: what it said in the epoch before is
        // dropped
        b.hand(1);
        b.settle();
        b.settle();
        assert_eq!(b.log(1).0, [1, 2]);
        assert_eq!(b.replies, [(rid(1), written(2, 1)), (rid(2), written(2, 2))]);

        // A primary that is one no more tells both to come again
        b.ask(3, expects("c", Expect::Absent));
        b.ask(4, put("d", "x"));
        let other = Config { primary: Some(start(2)), ..config(3) };
        b.at(1, |group, now, _, out| group.configure(now, other, out));
        assert_eq!(b.replies[2..], [(rid(3), Err(Error::Busy)), (rid(4), Err(Error::Busy))]);
        b.hand(1);
        assert_eq!((b.log(1).0, b.replies.len()), (vec![1, 2], 4));
    }

    #[test]
    fn a_write_that_waited_for_the_store_is_turned_away_as_one_that_comes_then() {
        let mut b = Bench::new();
        b.ask(1, put("a", "x"));
        b.settle();
        let (held, min) = (b.lease, b.replies.len());
        // P1: the lease has run out,
        b.ask(2, expects("a", Expect::Present));
        b.lease = b.now;
        b.hand(1);
        b.lease = held;
        // 3.5: too few members are up,
        b.ask(3, expects("a", Expect::Present));
        b.at(1, |group, now, _, out| group.configure(now, Config { down: [n(2), n(3)].into(), ..config(1) }, out));
        b.hand(1);
        b.at(1, |group, now, _, out| group.configure(now, config(1), out));
        // the primary is to let the group go,
        b.ask(4, expects("a", Expect::Present));
        b.at(1, |group, now, _, out| group.configure(now, Config { leave: true, ..config(1) }, out));
        b.pass(ms(0));
        b.hand(1);
        b.at(1, |group, now, _, out| group.configure(now, config(1), out));
        // G9: or the blob that it changes part of is whole no more
        b.ask(5, Op::Write { name: bytes("a"), at: 0, data: bytes("y"), expect: Some(Expect::Present) });
        b.lose(1, "a");
        b.hand(1);
        let told = [Error::Busy, Error::BelowMinimum, Error::Busy, Error::Busy];
        assert_eq!(b.replies[min..], [2, 3, 4, 5].map(|number| (rid(number), Err(told[number as usize - 2]))));
        assert_eq!((b.log(1).0, waits(&b)), (vec![1], (0, 0, 0)));
    }

    #[test]
    fn a_write_that_waits_for_room_has_that_of_one_that_the_store_cannot_answer() {
        let mut b = Bench::new();
        b.replicas.get_mut(&n(1)).expect("the primary").group.tuning.window = 1;
        b.ask(1, put("a", "x"));
        b.settle();
        b.lose(1, "a");
        b.ask(2, expects("a", Expect::Present));
        b.ask(3, put("b", "x"));
        assert_eq!((b.log(1).0, waits(&b)), (vec![1], (1, 1, 1)));
        b.hand(1);
        assert_eq!((b.log(1).0, waits(&b)), (vec![1, 3], (0, 0, 1)));
        assert_eq!(b.replies.last(), Some(&(rid(2), Err(Error::Busy))));
    }

    #[test]
    fn a_write_expects_nothing_of_an_object_that_is_not_whole_here() {
        let mut b = Bench::new();
        b.ask(1, put("a", "x"));
        b.settle();
        (1..=3).for_each(|node| b.lose(node, "a"));
        // The store cannot say what there is: until the blob is fetched,
        assert_eq!(told(&mut b, 2, expects("a", Expect::Present)), Some(Err(Error::Busy)));
        talk(&mut b);
        // or, with none to fetch it from, for good (4.6)
        assert_eq!(told(&mut b, 3, expects("a", Expect::Present)), Some(Err(Error::Unfound)));
        // What a put leaves, the entries say
        b.ask(4, put("a", "z"));
        b.ask(5, expects("a", Expect::Present));
        assert_eq!((b.log(1).0, refusals(&mut b), waits(&b).0), (vec![1, 4, 5], vec![], 0));
    }

    #[test]
    fn a_batch_is_held_against_the_keys_that_it_expects_something_of() {
        let mut b = Bench::new();
        let batch = |pairs: &[(&str, Option<&str>)], expect: Option<Expect>, keys: &[(&str, Expect)]| Op::Batch {
            name: bytes("m"),
            batch: pairs.iter().map(|(key, value)| (bytes(key), value.map(bytes))).collect(),
            expect,
            keys: keys.iter().map(|(key, expect)| (bytes(key), *expect)).collect(),
        };
        b.ask(1, batch(&[("k", Some("1")), ("p", Some("1"))], None, &[]));
        b.settle();
        // What is applied the store has, key by key
        b.ask(2, batch(&[("l", Some("2"))], None, &[("k", Expect::At { version: v(1) }), ("j", Expect::Absent)]));
        assert_eq!(waits(&b).0, 1);
        b.hand(1);
        // 3.3: what the entries since have set and deleted is known,
        b.ask(3, batch(&[("k", None)], None, &[("l", Expect::At { version: v(2) })]));
        b.ask(4, batch(&[("x", Some("y"))], None, &[("k", Expect::Present)]));
        // and so is that one thing is not as expected, whatever the rest is
        b.ask(5, batch(&[], Some(Expect::Absent), &[("u", Expect::Present)]));
        assert_eq!((b.log(1).0, refusals(&mut b), waits(&b).0), (vec![1, 2, 3, 4, 5], vec![4, 5], 0));
        b.settle();

        // The keys of a map that was deleted are gone, but for those that a
        // batch has set since
        b.ask(6, batch(&[("z", Some("1"))], None, &[]));
        b.ask(7, Op::Delete { object: ObjectId { kind: Kind::Map, name: bytes("m") }, expect: None });
        b.ask(8, batch(&[("l", Some("3"))], None, &[("z", Expect::Absent), ("p", Expect::Absent)]));
        b.ask(9, batch(&[], Some(Expect::At { version: v(8) }), &[("l", Expect::At { version: v(8) })]));
        assert_eq!((b.log(1).0, refusals(&mut b), waits(&b).0), ((1..=9).collect(), vec![4, 5], 0));
    }

    #[test]
    fn without_a_lease_a_primary_serves_nothing_and_commits_nothing() {
        let mut b = Bench::new();
        b.written(1);
        b.flush(1);
        b.flush(2);
        b.run();
        let held = b.lease;
        b.lease = b.now;

        // P1: no write, no read, no entry sent,
        b.ask(2, put("a", "y"));
        b.ask(3, Op::Read { name: bytes("a"), at: 0, len: 1 });
        assert_eq!(b.replies, [(rid(2), Err(Error::Busy)), (rid(3), Err(Error::Busy))]);
        assert_eq!((b.log(1).0, b.sent.len()), (vec![1], 0));
        b.pass(ms(100));
        assert_eq!(b.sent.len(), 0);
        // and no commit, with what every member has acknowledged
        b.flush(3);
        b.run();
        assert_eq!((b.group(1).commit(), b.replies.len()), (0, 2));

        // With the lease back, what waited for it goes on
        b.lease = held;
        b.pass(ms(0));
        assert_eq!((b.group(1).commit(), &b.replies[2..]), (1, &[(rid(1), written(1, 1))][..]));
    }

    #[test]
    fn below_the_minimum_a_group_takes_no_write_and_commits_nothing() {
        let mut b = Bench::new();
        b.written(1);
        b.flush(1);
        b.flush(2);
        b.run();
        // 3.5: the pool wants more in sync than the group has
        b.at(1, |group, now, _, out| group.configure(now, Config { min: 4, ..config(1) }, out));
        b.flush(3);
        b.run();
        assert_eq!((b.group(1).commit(), &b.replies), (0, &vec![]));
        b.ask(2, put("a", "y"));
        assert_eq!((b.log(1).0, &b.replies), (vec![1], &vec![(rid(2), Err(Error::BelowMinimum))]));
        // The request that has its entry waits for that
        b.ask(1, put("a", "x"));
        assert_eq!(b.replies.len(), 1);

        b.at(1, |group, now, _, out| group.configure(now, config(1), out));
        b.pass(ms(0));
        assert_eq!((b.group(1).commit(), &b.replies[1..]), (1, &[(rid(1), written(1, 1))][..]));
    }

    #[test]
    fn a_new_epoch_forgets_what_was_compared_and_acknowledged_before() {
        let mut b = Bench::new();
        b.committed(1);
        b.ask(2, put("a", "y"));
        b.run();
        b.flush(2);
        b.flush(3);
        b.sent.clear();
        (1..=3).for_each(|node| b.at(node, |group, now, _, out| group.configure(now, config(2), out)));

        // G7: a replica acknowledges nothing to the next primary that it
        // took from the one before,
        b.at(2, |group, now, lease, out| group.flushed(now, lease, 9, out));
        assert_eq!(b.sent.len(), 0);
        // and what that one was told is nothing to the next. Here that is
        // the same node, with an entry that every store has made durable
        b.flush(1);
        b.ask(3, put("a", "z"));
        assert_eq!((b.group(1).commit(), &b.replies[1..]), (1, &[(rid(3), Err(Error::Busy))][..]));
        // ... which is committed when the others have said so again
        b.pass(ms(0));
        b.run();
        assert_eq!((b.group(1).commit(), &b.replies[2..]), (2, &[(rid(2), written(1, 2))][..]));
    }

    #[test]
    fn a_primary_of_the_next_epoch_whose_log_is_committed_serves_at_once() {
        let mut b = Bench::new();
        b.committed(1);
        (1..=3).for_each(|node| b.at(node, |group, now, _, out| group.configure(now, config(2), out)));
        // It asks where the others are, since nothing they said before
        // counts
        assert_eq!(b.group(1).deadline(), Some(b.now));
        b.pass(ms(0));
        assert_eq!(b.take(2), [append(1, 1, vec![], 1)]);
        b.sent.clear();

        b.ask(2, put("a", "y"));
        b.run();
        (1..=3).for_each(|node| b.flush(node));
        b.run();
        assert_eq!(b.replies[1..], [(rid(2), written(2, 2))]);
        assert_eq!((b.log(2), b.group(2).epoch_at(1), b.group(2).epoch_at(2)), ((vec![1, 2], 1), Epoch(1), Epoch(2)));
    }

    #[test]
    fn a_replica_that_starts_again_has_its_log_and_what_it_had_applied() {
        let mut b = Bench::new();
        b.committed(1);
        b.ask(2, put("a", "y"));
        b.run();
        b.flush(2);
        b.sent.clear();

        // What was durable is there after a crash, and of the commit point
        // what the store had applied
        b.restart(2, config(1));
        let g = b.group(2);
        assert_eq!((g.end(), g.durable(), g.commit(), g.matched), (2, 2, 1, 0));
        assert_eq!(g.requests, BTreeMap::from([(rid(1), (1, false)), (rid(2), (2, false))]));

        // It joins where the primary sends from, and acknowledges what it
        // had: the store counts its changes from the start of the node
        b.tell(2, append(1, 1, vec![], 1));
        // 4.1: which of its entries came without their bytes it knows no
        // more, so it is complete when the store has applied all those that
        // it has compared
        let lacks = |end: u64, commit: u64| Body::Ack { end, commit, complete: false };
        assert_eq!((b.log(2).1, b.take(1)), (1, vec![ack(1, 1)]));
        b.tell(2, append(2, 1, vec![(Entry { request: rid(3), ..entry(1, 3).0 }, Some(bytes("z")))], 1));
        b.flush(2);
        assert_eq!(b.take(1), [lacks(2, 1), lacks(3, 1)]);
        b.tell(2, append(3, 1, vec![], 2));
        b.hand(2);
        b.tell(2, append(3, 1, vec![], 2));
        assert_eq!(b.take(1), [lacks(3, 2), ack(3, 2)]);
    }

    #[test]
    fn a_replica_that_starts_again_does_not_wait_for_what_the_primary_cuts_from_its_log() {
        let mut b = Bench::new();
        b.committed(1);
        b.ask(2, put("a", "y"));
        b.run();
        b.flush(2);
        b.sent.clear();
        b.restart(2, config(1));
        // 4.1: it is complete as the log leaves it that it has now
        let other = (Entry { request: rid(3), ..entry(2, 3).0 }, Some(bytes("z")));
        b.tell(2, append(1, 1, vec![other], 1));
        assert_eq!((b.log(2).0, b.take(1)), (vec![1, 3], vec![ack(1, 1)]));
    }

    /// The group with the second and the third replica learners.
    fn alone(epoch: u64, min: u8) -> Config {
        let mut config = Config { min, ..config(epoch) };
        config.replicas.extend((2..=3).map(|node| (n(node), (Role::Learner, Incarnation(1)))));
        config
    }

    #[test]
    fn a_new_primary_commits_the_log_that_it_starts_with_before_it_serves() {
        let mut b = Bench::new();
        b.committed(1);
        // Two entries of a primary that fails. The second replica has taken
        // both, the third the first of them
        b.ask(2, put("a", "y"));
        b.ask(3, put("a", "z"));
        (0..3).for_each(|_| b.deliver());
        b.flush(3);
        b.sent.clear();
        let failed = Config { primary: Some(start(2)), down: [n(1)].into(), ..config(2) };
        (1..=3).for_each(|node| b.at(node, |group, now, _, out| group.configure(now, failed.clone(), out)));
        let ask = |b: &mut Bench, number: u64, op: Op| {
            b.at(2, |group, now, lease, out| group.request(now, lease, rid(number), op, out));
        };

        // G8: until then it takes no write and no read,
        ask(&mut b, 4, put("a", "w"));
        ask(&mut b, 5, Op::Read { name: bytes("a"), at: 0, len: 9 });
        assert_eq!(b.replies[1..], [(rid(4), Err(Error::Busy)), (rid(5), Err(Error::Busy))]);
        assert!(!b.group(2).leads(b.now, b.lease));
        // and sends every other replica the entries after its commit point,
        // which its store has with their bytes
        b.pass(ms(0));
        assert_eq!(b.sent.len(), 0);
        b.hand(2);
        let tail = vec![(entry(1, 2).0, Some(bytes("y"))), (entry(1, 3).0, Some(bytes("z")))];
        assert_eq!(b.take(1), [append(1, 1, tail.clone(), 1)]);
        assert_eq!(b.sent, [(n(2), n(3), append(1, 1, tail, 1))]);

        // G4: every member is to have them, and the primary that failed is
        // one until the map says otherwise (3.5)
        b.run();
        b.flush(2);
        b.run();
        assert_eq!((b.group(2).commit(), b.replies.len(), &b.wants), (1, 3, &vec![(n(2), Want::Shrink(n(1)))]));
        let mut shrunk = Config { epoch: Epoch(3), ..failed };
        shrunk.replicas.insert(n(1), (Role::Learner, Incarnation(1)));
        (2..=3).for_each(|node| b.at(node, |group, now, _, out| group.configure(now, shrunk.clone(), out)));
        b.pass(ms(0));
        b.take(1);
        b.run();
        // What is committed before it serves is not answered: whoever asked
        // for it asks again (3.6)
        assert_eq!((b.group(2).commit(), b.group(2).leads(b.now, b.lease), b.replies.len()), (2, false, 3));
        b.flush(3);
        b.run();
        assert_eq!((b.group(2).commit(), b.group(2).leads(b.now, b.lease)), (3, true));
        assert_eq!(b.replies[3..], [(rid(3), written(1, 3))]);
        ask(&mut b, 2, put("a", "y"));
        assert_eq!(b.replies[4..], [(rid(2), written(1, 2))]);
        assert_eq!((b.log(2), b.log(3).0), ((vec![1, 2, 3], 3), vec![1, 2, 3]));
    }

    #[test]
    fn a_primary_alone_in_the_in_sync_set_commits_what_its_store_holds() {
        let held = held(Loaded { end: 2, applied: 1, ..NEW }, vec![entry(1, 1).0, entry(1, 2).0]);
        let (now, mut out) = (Instant::from_nanos(1), Out::default());
        let lease = now + ms(1000);
        let mut g = Group::new(tuning(), start(1), KEY, alone(2, 1), now, &held, &mut out);
        assert_eq!(out.ask, [(1, Request::ReadLog { after: 1, upto: 2, payloads: true })]);
        g.tick(now, lease, &mut out);
        assert_eq!((g.commit(), g.leads(now, lease)), (1, false));
        // An answer to something else is not the entries
        g.answer(now, lease, 1, Answer::Done, &mut out);
        g.answer(now, lease, 2, Answer::Log(vec![entry(1, 2)]), &mut out);
        assert_eq!((g.commit(), g.leads(now, lease)), (1, false));

        g.answer(now, lease, 1, Answer::Log(vec![entry(1, 2)]), &mut out);
        assert_eq!((g.commit(), g.leads(now, lease)), (2, true));
        assert_eq!(out.ask[1..], [(2, Request::Apply { upto: 2 })]);
        assert_eq!(out.reply, [(rid(2), written(1, 2))]);
        let lead = g.lead.as_ref().expect("it leads");
        assert_eq!((lead.held.len(), lead.bytes), (0, 0));
    }

    #[test]
    fn a_primary_that_stays_one_keeps_its_entries_and_the_writes_that_wait() {
        let mut b = Bench::new();
        // The window is full, and a write waits
        (1..=5).for_each(|number| b.ask(number, put("a", "x")));
        assert_eq!(b.log(1).0, [1, 2, 3, 4]);
        b.sent.clear();
        (1..=3).for_each(|node| b.at(node, |group, now, _, out| group.configure(now, config(2), out)));
        b.pass(ms(0));
        b.run();
        (1..=3).for_each(|node| b.flush(node));
        b.run();
        // Its store was asked for no entry
        assert!(b.replicas[&n(1)].answers.iter().all(|(_, answer)| *answer == Answer::Done));
        assert_eq!(b.replies, (1..=4).map(|seq| (rid(seq), written(1, seq))).collect::<Vec<_>>());

        // G1: an entry is of the epoch that it is written in
        (1..=3).for_each(|node| b.flush(node));
        b.run();
        assert_eq!(b.replies[4..], [(rid(5), written(2, 5))]);
    }

    #[test]
    fn a_write_that_waits_is_written_when_the_primary_serves() {
        let mut b = Bench::new();
        (1..=2).for_each(|number| b.ask(number, put("a", "x")));
        b.flush(1);
        (3..=5).for_each(|number| b.ask(number, put("a", "x")));
        b.sent.clear();
        (1..=3).for_each(|node| b.at(node, |group, now, _, out| group.configure(now, config(2), out)));
        b.pass(ms(0));
        b.run();
        b.flush(2);
        b.flush(3);
        b.run();
        // G8: two of its entries are committed, which leaves room for the
        // write, and two are not
        assert_eq!((b.group(1).commit(), b.log(1).0, &b.replies), (2, vec![1, 2, 3, 4], &vec![]));
        b.flush(1);
        b.run();
        assert_eq!(b.log(1).0, [1, 2, 3, 4, 5]);
    }

    #[test]
    fn a_write_that_waits_is_not_written_while_too_few_members_are_up() {
        let mut b = Bench::new();
        (1..=5).for_each(|number| b.ask(number, put("a", "x")));
        b.sent.clear();
        // The map has the others down, and they acknowledge all the same
        let down = |nodes: &[u32]| Config { down: nodes.iter().map(|node| n(*node)).collect(), ..config(2) };
        (1..=3).for_each(|node| b.at(node, |group, now, _, out| group.configure(now, down(&[2, 3]), out)));
        b.pass(ms(0));
        b.run();
        (1..=3).for_each(|node| b.flush(node));
        b.run();
        assert_eq!((b.group(1).commit(), b.log(1).0), (4, vec![1, 2, 3, 4]));

        b.at(1, |group, now, _, out| group.configure(now, down(&[3]), out));
        b.pass(ms(0));
        assert_eq!(b.log(1).0, [1, 2, 3, 4, 5]);
    }

    #[test]
    fn what_waited_for_a_primary_is_told_to_come_again_when_the_epoch_changes() {
        let mut b = Bench::new();
        (1..=5).for_each(|number| b.ask(number, put("a", "x")));
        b.ask(6, Op::Read { name: bytes("a"), at: 0, len: 9 });
        // 3.4: a read is answered in the epoch that it was asked in. The
        // write waits on, for a primary that stays one,
        b.at(1, |group, now, _, out| group.configure(now, config(2), out));
        assert_eq!(b.replies, [(rid(6), Err(Error::Busy))]);
        b.hand(1);
        assert_eq!(b.replies.len(), 1);
        // and not for one that is none
        b.at(1, |group, now, _, out| group.configure(now, Config { primary: Some(start(2)), ..config(3) }, out));
        assert_eq!(b.replies[1..], [(rid(5), Err(Error::Busy))]);
    }

    #[test]
    fn a_member_that_the_map_has_down_is_to_leave_the_in_sync_set() {
        let mut b = Bench::new();
        // Of a pool that asks for one in sync: the primary commits alone
        let down = |epoch: u64, learners: &[u32]| {
            let mut config = Config { down: [n(2), n(3)].into(), min: 1, ..config(epoch) };
            config.replicas.extend(learners.iter().map(|node| (n(*node), (Role::Learner, Incarnation(1)))));
            config
        };
        // P1: a primary without its lease asks for nothing
        let held = mem::replace(&mut b.lease, b.now);
        b.at(1, |group, now, _, out| group.configure(now, down(2, &[]), out));
        b.pass(ms(0));
        assert_eq!(b.wants, []);

        // 3.5: at once, and one change at a time
        b.lease = held;
        b.pass(ms(0));
        b.pass(ms(5000));
        assert_eq!(b.wants, [(n(1), Want::Shrink(n(2)))]);
        // The next epoch is the answer
        b.at(1, |group, now, _, out| group.configure(now, down(3, &[2]), out));
        b.pass(ms(0));
        assert_eq!(b.wants[1..], [(n(1), Want::Shrink(n(3)))]);
        // A learner is no member
        b.at(1, |group, now, _, out| group.configure(now, down(4, &[2, 3]), out));
        b.pass(ms(5000));
        assert_eq!(b.wants.len(), 2);
    }

    #[test]
    fn a_member_that_keeps_an_entry_waiting_for_too_long_is_to_leave_the_in_sync_set() {
        let mut b = Bench::new();
        let start = b.now;
        b.written(1);
        b.pass(ms(600));
        b.sent.clear();
        // A second entry, which the third replica does not get
        b.ask(2, put("a", "y"));
        b.pass(ms(100));
        b.take(3);
        b.run();

        // 3.5: the second replica makes both durable in time. The third does
        // so with the first, and has as long again for the next
        b.pass(ms(299));
        b.flush(2);
        b.flush(3);
        b.run();
        assert_eq!(b.group(1).deadline(), Some(start + ms(1099)));
        b.pass(ms(1));
        assert_eq!((b.wants.len(), b.group(1).deadline()), (0, Some(start + ms(1099))));
        b.sent.clear();
        b.pass(ms(998));
        assert_eq!((b.wants.len(), b.group(1).deadline()), (0, Some(start + ms(1999))));
        b.pass(ms(1));
        assert_eq!(b.wants, [(n(1), Want::Shrink(n(3)))]);
        // It is asked for once
        assert_eq!(b.group(1).deadline(), Some(start + ms(2098)));
        b.pass(ms(5000));
        assert_eq!(b.wants.len(), 1);
    }

    #[test]
    fn a_member_that_does_not_answer_a_primary_that_starts_is_to_leave_the_in_sync_set() {
        let mut b = Bench::new();
        b.committed(1);
        b.at(1, |group, now, _, out| group.configure(now, config(2), out));
        // G8: it has its log to compare with the primary's, also when the
        // primary has nothing to commit; and the third replica does
        b.pass(ms(0));
        b.take(2);
        b.run();
        b.pass(ms(999));
        assert_eq!(b.wants, []);
        b.pass(ms(1));
        assert_eq!(b.wants, [(n(1), Want::Shrink(n(2)))]);

        // A log with no entry is the same everywhere
        let mut b = Bench::new();
        b.at(1, |group, now, _, out| group.configure(now, config(2), out));
        b.pass(ms(5000));
        assert_eq!(b.wants, []);
    }

    #[test]
    fn a_learner_and_the_time_without_a_lease_keep_no_primary_waiting() {
        let mut b = Bench::new();
        b.learner(Config { min: 1, ..learns(2) });
        b.ask(1, put("a", "x"));
        b.take(3);
        b.run();

        // 3.5: a member is slow that keeps the primary waiting, not one that
        // the primary could send nothing
        let held = mem::replace(&mut b.lease, b.now);
        b.pass(ms(1000));
        b.lease = held;
        b.pass(ms(999));
        assert_eq!(b.wants, []);
        // ... and a learner is waited for by nobody
        b.pass(ms(1));
        assert_eq!(b.wants, [(n(1), Want::Shrink(n(2)))]);
    }

    #[test]
    fn a_member_that_the_group_would_not_commit_without_stays_in_the_in_sync_set() {
        let mut b = Bench::new();
        let down = |nodes: &[u32]| Config { down: nodes.iter().map(|node| n(*node)).collect(), ..config(2) };
        // 3.5: the pool asks for two in sync, and without either of the two
        // that are down the primary would be alone
        b.at(1, |group, now, _, out| group.configure(now, down(&[2, 3]), out));
        b.pass(ms(5000));
        assert_eq!(b.wants, []);
        // It takes no write, which it could not commit
        b.ask(1, put("a", "x"));
        assert_eq!((b.group(1).end(), &b.replies), (0, &vec![(rid(1), Err(Error::BelowMinimum))]));

        // With the second up again, in the same epoch, the third is to go
        b.at(1, |group, now, _, out| group.configure(now, down(&[3]), out));
        b.pass(ms(0));
        assert_eq!(b.wants, [(n(1), Want::Shrink(n(3)))]);

        // A member that is up and slow stays as well while it is needed,
        let mut b = Bench::new();
        let mut pair = config(2);
        pair.replicas.remove(&n(3));
        (1..=2).for_each(|node| b.at(node, |group, now, _, out| group.configure(now, pair.clone(), out)));
        b.pass(ms(0));
        b.run();
        b.written(1);
        b.pass(ms(5000));
        // and the primary does not wake for it
        assert_eq!((&b.wants, b.group(1).deadline() > Some(b.now)), (&vec![], true));
    }

    #[test]
    fn a_learner_that_is_complete_as_what_is_committed_leaves_it_is_to_come_into_the_in_sync_set() {
        let mut b = Bench::new();
        b.committed(1);
        b.learner(learns(2));
        b.ask(2, put("a", "y"));
        b.take(3);
        b.run();
        b.flush(1);
        b.flush(2);
        b.run();
        let says = |b: &mut Bench, end: u64, complete: bool| {
            let body = Body::Ack { end, commit: 0, complete };
            b.at(1, |group, now, lease, out| group.step(now, lease, n(3), Incarnation(1), body, out));
            b.wants.clone()
        };
        // 3.5: not one that lacks an entry that is committed, or that has yet
        // to hold every object (4.1),
        assert_eq!((b.group(1).commit(), says(&mut b, 1, true), says(&mut b, 2, false)), (2, vec![], vec![]));
        // nor one whose node the map has down, until it has it up again
        let down = Config { down: BTreeSet::from([n(3)]), ..learns(2) };
        b.at(1, |group, now, _, out| group.configure(now, down, out));
        assert_eq!(says(&mut b, 2, true), []);
        b.at(1, |group, now, _, out| group.configure(now, learns(2), out));
        b.pass(ms(0));
        assert_eq!(b.wants, [(n(1), Want::Promote(n(3)))]);
    }

    #[test]
    fn a_learner_counts_from_when_its_promotion_is_asked_for() {
        let mut b = Bench::new();
        (1..=3).for_each(|node| b.at(node, |group, now, _, out| group.configure(now, learns(2), out)));
        b.pass(ms(0));
        b.run();
        assert_eq!(b.wants, [(n(1), Want::Promote(n(3)))]);
        // G4: the map may have it in sync at any time from now
        b.ask(1, put("a", "x"));
        b.run();
        b.flush(1);
        b.flush(2);
        b.run();
        assert_eq!((b.group(1).commit(), b.replies.len()), (0, 0));
        b.flush(3);
        b.run();
        assert_eq!((b.group(1).commit(), &b.replies), (1, &vec![(rid(1), written(2, 1))]));
    }

    #[test]
    fn a_learner_is_asked_until_it_is_to_be_promoted() {
        let mut b = Bench::new();
        b.learner(learns(2));
        b.pass(ms(40));
        let says = |b: &mut Bench, complete: bool| {
            let body = Body::Ack { end: 0, commit: 0, complete };
            b.at(1, |group, now, lease, out| group.step(now, lease, n(3), Incarnation(1), body, out));
            b.group(1).deadline()
        };
        // 4.1: that it is complete it does not say unasked
        assert_eq!(says(&mut b, false), Some(b.now + ms(100)));
        says(&mut b, true);
        b.pass(ms(100));
        b.run();
        assert_eq!((&b.wants, b.group(1).deadline()), (&vec![(n(1), Want::Promote(n(3)))], None));
    }

    #[test]
    fn a_learner_whose_node_the_map_has_up_again_is_asked_again() {
        let mut b = Bench::new();
        b.learner(learns(2));
        b.pass(ms(40));
        // 4.1: one whose node the map has down, and that lacks no entry, is
        // not asked. It may be complete since, and does not say so unasked
        let down = Config { down: BTreeSet::from([n(3)]), ..learns(2) };
        b.at(1, |group, now, _, out| group.configure(now, down, out));
        let lacks = Body::Ack { end: 0, commit: 0, complete: false };
        b.at(1, |group, now, lease, out| group.step(now, lease, n(3), Incarnation(1), lacks, out));
        assert_eq!(b.group(1).deadline(), None);
        b.at(1, |group, now, _, out| group.configure(now, learns(2), out));
        b.pass(ms(0));
        b.run();
        assert_eq!(b.wants, [(n(1), Want::Promote(n(3)))]);
    }

    #[test]
    fn a_primary_that_has_yet_to_serve_promotes_a_learner_that_holds_its_whole_log() {
        let mut b = Bench::new();
        b.written(1);
        b.learner(learns(2));
        let says = |b: &mut Bench, end: u64| {
            b.at(1, |group, now, lease, out| group.step(now, lease, n(3), Incarnation(1), ack(end, 0), out));
            b.wants.clone()
        };
        // 3.5: the primary before it may have committed what this one has
        // yet to
        assert_eq!((b.group(1).commit(), says(&mut b, 0)), (0, vec![]));
        assert_eq!(says(&mut b, 1), [(n(1), Want::Promote(n(3)))]);
    }

    #[test]
    fn a_member_goes_out_before_a_learner_comes_in_and_the_group_is_let_go_last() {
        let mut b = Bench::new();
        b.learner(Config { min: 1, ..learns(2) });
        b.ask(1, put("a", "x"));
        b.take(3);
        b.run();
        // 3.5: one change of the group at a time. The second has kept an
        // entry waiting for too long when the learner is heard
        b.now = b.now + ms(1000);
        b.at(1, |group, now, lease, out| group.step(now, lease, n(3), Incarnation(1), ack(0, 0), out));
        assert_eq!(b.wants, [(n(1), Want::Shrink(n(2)))]);

        // The learner is up again as the group is to go to another node
        let mut b = Bench::new();
        b.learner(Config { down: BTreeSet::from([n(3)]), ..learns(2) });
        b.at(1, |group, now, lease, out| group.step(now, lease, n(3), Incarnation(1), ack(0, 0), out));
        b.at(1, |group, now, _, out| group.configure(now, Config { leave: true, ..learns(2) }, out));
        b.pass(ms(0));
        assert_eq!(b.wants, [(n(1), Want::Promote(n(3)))]);
    }

    #[test]
    fn a_primary_that_is_to_let_the_group_go_does_so_with_nothing_left_to_commit() {
        let mut b = Bench::new();
        b.written(1);
        b.at(1, |group, now, _, out| group.configure(now, Config { leave: true, ..config(1) }, out));
        b.pass(ms(0));
        // 5: it takes on nothing more, and reads as before
        b.ask(2, put("a", "y"));
        b.ask(3, Op::Read { name: bytes("none"), at: 0, len: 9 });
        b.hand(1);
        assert_eq!(b.replies, [(rid(2), Err(Error::Busy)), (rid(3), Ok(Done::Read { blob: None }))]);
        assert_eq!((b.log(1).0, &b.wants), (vec![1], &vec![]));

        (1..=3).for_each(|node| b.flush(node));
        b.run();
        assert_eq!((&b.replies[2..], &b.wants), (&[(rid(1), written(1, 1))][..], &vec![(n(1), Want::Release)]));
        b.pass(ms(5000));
        assert_eq!(b.wants.len(), 1);
    }

    #[test]
    fn a_primary_lets_the_group_go_when_it_has_been_as_it_is_for_a_while() {
        let leave = |epoch: u64| Config { leave: true, ..config(epoch) };
        let bench = || Bench::with(Tuning { steady: ms(500), ..tuning() });
        fn lets_go_after(b: &mut Bench, rest: u64) -> bool {
            b.pass(ms(rest - 1));
            let held = b.wants.is_empty();
            b.pass(ms(1));
            held && b.wants == [(n(1), Want::Release)]
        }

        // 5: until then it serves as before
        let mut b = bench();
        let start = b.now;
        b.settle();
        assert_eq!(b.group(1).deadline(), None);
        b.at(1, |group, now, _, out| group.configure(now, leave(1), out));
        assert_eq!(b.group(1).deadline(), Some(start + ms(500)));
        b.ask(1, put("a", "x"));
        b.settle();
        assert_eq!(b.replies, [(rid(1), written(1, 1))]);
        assert!(lets_go_after(&mut b, 480));
        assert_eq!(b.group(1).deadline(), None);

        // A member that has started again, or whose node is up again, may
        // not stay: the group is as it is from then on,
        let mut b = bench();
        b.at(1, |group, now, _, out| group.configure(now, leave(1), out));
        b.pass(ms(300));
        let mut again = leave(1);
        again.replicas.insert(n(2), (Role::InSync, Incarnation(2)));
        b.at(1, |group, now, _, out| group.configure(now, again, out));
        assert!(lets_go_after(&mut b, 500));

        let mut b = bench();
        let down = Config { down: [n(3)].into(), min: 3, ..leave(2) };
        b.at(1, |group, now, _, out| group.configure(now, down, out));
        b.pass(ms(300));
        b.at(1, |group, now, _, out| group.configure(now, Config { min: 3, ..leave(2) }, out));
        assert!(lets_go_after(&mut b, 500));

        // and so it is from the start of an epoch
        let mut b = bench();
        b.pass(ms(300));
        b.at(1, |group, now, _, out| group.configure(now, leave(2), out));
        assert!(lets_go_after(&mut b, 500));
    }

    #[test]
    fn below_the_minimum_a_primary_serves_reads_if_it_started_with_nothing_left_to_commit() {
        let read = || Op::Read { name: bytes("a"), at: 0, len: 9 };
        let version = Version { epoch: Epoch(1), seq: 1 };
        let mut b = Bench::new();
        b.committed(1);
        b.at(1, |group, now, _, out| group.configure(now, alone(2, 2), out));
        b.ask(2, read());
        b.ask(3, put("a", "y"));
        b.hand(1);
        let blob = Some((bytes("x"), 1, version));
        assert_eq!(b.replies[1..], [(rid(3), Err(Error::BelowMinimum)), (rid(2), Ok(Done::Read { blob }))]);

        // 3.5: with an entry left, it cannot commit it and serves nothing
        let mut b = Bench::new();
        b.committed(1);
        b.written(2);
        b.at(1, |group, now, _, out| group.configure(now, alone(2, 2), out));
        b.flush(1);
        b.pass(ms(0));
        b.ask(3, read());
        assert_eq!((b.group(1).commit(), &b.replies[1..]), (1, &[(rid(3), Err(Error::Busy))][..]));
    }

    /// A log that is kept short: two entries once they are applied, and
    /// those that a client may ask for again, which it does for a second.
    fn short() -> Tuning {
        Tuning { kept: 2, repeat: ms(1000), ..tuning() }
    }

    #[test]
    fn the_head_of_a_log_goes_when_the_store_has_applied_it() {
        let mut b = Bench::with(short());
        (1..=6).for_each(|number| b.committed(number));
        b.pass(ms(1000));
        // 4.3: of what is committed, the entries that the store has answered
        // to be applied, which are the first three
        (0..6).for_each(|_| assert!(b.hand_next(1)));
        assert_eq!(b.begins(1), 3);
        // More at a time than the replica keeps,
        b.hand(1);
        assert_eq!(b.begins(1), 3);
        // and never those that it keeps
        b.committed(7);
        b.committed(8);
        b.pass(ms(1000));
        b.hand(1);
        assert_eq!((b.begins(1), b.log(1)), (6, (vec![7, 8], 8)));
    }

    #[test]
    fn no_entry_goes_that_a_client_may_ask_for_again() {
        let mut b = Bench::with(short());
        (1..=4).for_each(|number| b.committed(number));
        b.pass(ms(500));
        (5..=8).for_each(|number| b.committed(number));
        b.pass(ms(499));
        b.hand(1);
        assert_eq!(b.begins(1), 0);
        // 3.7: a replica keeps an entry for as long as that by its own
        // clock, from when it wrote it
        b.pass(ms(1));
        b.committed(9);
        b.hand(1);
        assert_eq!(b.begins(1), 4);
        // What it keeps it answers as before, and what is gone it has never
        // seen
        b.replies.clear();
        b.ask(5, put("a", "x"));
        b.ask(4, put("a", "x"));
        let log = b.log(1).0;
        assert_eq!((&b.replies, log), (&vec![(rid(5), written(1, 5))], vec![5, 6, 7, 8, 9, 4]));
    }

    #[test]
    fn to_a_node_that_was_stopped_its_entries_are_as_old_as_the_next_that_it_writes() {
        let mut b = Bench::with(short());
        (1..=4).for_each(|number| b.committed(number));
        b.pass(ms(1000));
        // 3.7: what a client sent meanwhile has waited for the node
        b.at(1, |group, _, _, _| group.stopped());
        b.committed(5);
        b.hand(1);
        assert_eq!(b.begins(1), 0);
        b.pass(ms(1000));
        b.committed(6);
        b.hand(1);
        assert_eq!(b.begins(1), 4);
    }

    #[test]
    fn an_entry_that_takes_the_place_of_another_is_as_old_as_itself() {
        let mut b = Bench::with(short());
        b.tell(3, append(0, 0, (1..=4).map(|number| entry(1, number)).collect(), 2));
        b.pass(ms(900));
        b.at(3, |group, now, _, out| group.configure(now, config(2), out));
        b.tell(3, append(2, 1, (13..=16).map(|number| entry(2, number)).collect(), 6));
        b.pass(ms(100));
        b.hand(3);
        // 3.7: the first two are old enough, and none of those that came
        // for the two that were dropped
        assert_eq!(b.begins(3), 0);
        b.pass(ms(900));
        b.tell(3, append(6, 2, vec![entry(2, 17)], 7));
        b.hand(3);
        assert_eq!(b.begins(3), 5);
    }

    /// As behind(), in a group that keeps its logs short: of seven entries
    /// that are committed, the primary has dropped the first five.
    fn trimmed() -> Bench {
        let mut b = Bench::with(short());
        b.committed(1);
        b.learner(learns(2));
        (2..=6).for_each(|number| b.apart(number));
        b.hand(1);
        b.pass(ms(1000));
        b.apart(7);
        b.hand(1);
        b.take(3);
        (1..=3).for_each(|node| b.at(node, |group, now, _, out| group.configure(now, learns(3), out)));
        b.pass(ms(0));
        b
    }

    #[test]
    fn a_learner_whose_log_ends_before_the_primarys_begins_is_offered_a_backfill() {
        let mut b = trimmed();
        assert_eq!((b.begins(1), b.appends(3)), (5, vec![append(7, 2, vec![], 7)]));
        // P1: by a primary that has its lease
        let held = mem::replace(&mut b.lease, b.now);
        b.run();
        assert_eq!(b.take(3), []);
        b.lease = held;
        // 4.4: the logs join nowhere. The learner is offered the point where
        // this one begins, with the epoch of the entry there, for as long
        // as it is silent; and the store is asked for nothing
        let offer = Body::Offer { base: 5, epoch: Epoch(2) };
        b.pass(ms(100));
        let first = b.take(3);
        b.pass(ms(100));
        assert_eq!((first, b.take(3), b.replicas[&n(1)].answers.len()), (vec![offer.clone()], vec![offer], 0));
    }

    #[test]
    fn what_the_store_read_before_a_trim_is_sent_and_a_backfill_is_offered_for_the_rest() {
        let mut b = Bench::with(short());
        b.committed(1);
        b.learner(learns(2));
        (2..=6).for_each(|number| b.apart(number));
        b.hand(1);
        b.pass(ms(900));
        b.hand(1);
        b.take(3);
        b.apart(7);
        // The learner is silent, and the store is asked again for what
        // follows the first entry: after it is asked to apply the seventh,
        // which it answers first
        b.pass(ms(100));
        b.hand(1);
        // 4.3: with that answer the first five entries go, and the learner
        // is sent the entries as they were read
        assert_eq!((b.begins(1), b.take(3)), (5, vec![append(1, 1, vec![bare(2), bare(3)], 7)]));
        b.tell(3, append(1, 1, vec![bare(2), bare(3)], 7));
        (0..b.sent.len()).for_each(|_| b.deliver());
        // 4.4: what follows those the primary has no more
        assert_eq!(b.take(3), [Body::Offer { base: 5, epoch: Epoch(2) }]);
    }

    #[test]
    fn a_replica_whose_log_begins_after_what_it_is_sent_is_sent_from_where_the_logs_join() {
        let mut b = Bench::new();
        b.committed(1);
        b.learner(learns(2));
        (2..=3).for_each(|number| b.ask(number, put("a", "x")));
        b.sent.clear();
        (1..=3).for_each(|node| b.at(node, |group, now, _, out| group.configure(now, learns(3), out)));
        b.pass(ms(0));
        // It is taken to hold what is committed, and sent what follows
        assert_eq!(b.take(3), [append(1, 1, vec![entry(2, 2), entry(2, 3)], 1)]);
        let says = |b: &mut Bench, log: &[(u64, u64)]| {
            let body = Body::Position { end: 3, runs: runs(log) };
            b.at(1, |group, now, lease, out| group.step(now, lease, n(3), Incarnation(1), body, out));
            b.take(3)
        };
        // 4.3: one that holds no less has entries on their way, wherever its
        // log begins up to there;
        assert_eq!((says(&mut b, &[(0, 0), (1, 1), (2, 2)]), says(&mut b, &[(1, 1), (2, 2)])), (vec![], vec![]));
        // but one whose log begins later takes nothing that is sent from
        // there
        assert_eq!(says(&mut b, &[(2, 2)]), [append(3, 2, vec![], 1)]);
    }

    #[test]
    fn a_learner_begins_its_log_again_where_the_primary_offers() {
        let mut b = Bench::new();
        b.committed(1);
        b.learner(learns(2));
        b.tell(3, append(1, 1, vec![entry(2, 2)], 0));
        b.take(1);
        b.tell(3, Body::Offer { base: 5, epoch: Epoch(2) });
        // G10: its log is the primary's from there on, and what it holds
        // it has yet to hold against what the primary has
        let Answer::Loaded(loaded) = b.store(3, Request::Load) else { panic!("no answer to a load") };
        assert_eq!(loaded, Loaded { base: 5, base_epoch: Epoch(2), end: 5, applied: 5, cursor: Some(NameHash(0)) });
        assert_eq!(b.take(1), [Body::Scan { from: NameHash(0) }]);
        // G3: of the log as it is now nothing is durable, and an offer that
        // comes again has no answer. It has one when the store says so of
        // the new beginning, and not of the entry that the learner held
        // before
        b.tell(3, Body::Offer { base: 5, epoch: Epoch(2) });
        assert_eq!(b.take(1), []);
        let store = &mut b.replicas.get_mut(&n(3)).expect("a replica").store;
        store.flush(store.asked() - 1);
        b.told(3);
        assert_eq!(b.take(1), []);
        b.flush(3);
        assert_eq!(b.take(1), [Body::Ack { end: 5, commit: 5, complete: false }]);
        // And it takes what follows
        b.tell(3, append(5, 2, vec![entry(2, 6)], 5));
        assert_eq!(b.log(3), (vec![6], 5));
    }

    #[test]
    fn a_learner_takes_no_offer_of_a_point_where_its_log_joins_the_primarys() {
        let mut b = Bench::new();
        b.committed(1);
        b.learner(learns(2));
        b.tell(3, append(1, 1, vec![entry(2, 2), entry(2, 3)], 1));
        b.flush(3);
        b.hand(3);
        b.at(3, |group, now, _, out| group.configure(now, learns(3), out));
        b.take(1);
        let offers = |b: &mut Bench, to: u32, from: u32, start: u64, base: u64, epoch: u64| {
            let offer = Body::Offer { base, epoch: Epoch(epoch) };
            b.at(to, |group, now, lease, out| group.step(now, lease, n(from), Incarnation(start), offer, out));
            (b.begins(to), b.take(1))
        };
        // G11: it holds the entry there, and says so
        assert_eq!(offers(&mut b, 3, 1, 1, 2, 2), (0, vec![Body::Ack { end: 2, commit: 1, complete: true }]));
        // Another entry, where it knows what is committed, is not of the
        // primary's log (I3)
        b.tell(3, append(3, 2, vec![], 3));
        b.take(1);
        let all = Body::Position { end: 3, runs: runs(&[(0, 0), (1, 1), (2, 2)]) };
        assert_eq!(offers(&mut b, 3, 1, 1, 2, 1), (0, vec![all]));
        // Not from a replica that is not the primary, or from another start
        // of its node; and no member in sync takes one
        let deaf = [offers(&mut b, 3, 2, 1, 5, 2), offers(&mut b, 3, 1, 2, 5, 2), offers(&mut b, 2, 1, 1, 5, 2)];
        assert_eq!(deaf, [(0, vec![]), (0, vec![]), (0, vec![])]);
        // A point beyond its log it takes,
        assert_eq!(offers(&mut b, 3, 1, 1, 5, 2), (5, vec![Body::Scan { from: NameHash(0) }]));
        b.tell(3, append(5, 2, vec![entry(2, 6)], 5));
        b.flush(3);
        b.take(1);
        // and not a second time, or an older one after it: an offer that
        // comes twice, or late
        assert_eq!(offers(&mut b, 3, 1, 1, 5, 2), (5, vec![Body::Ack { end: 6, commit: 5, complete: false }]));
        let begun = Body::Position { end: 6, runs: runs(&[(5, 2)]) };
        assert_eq!(offers(&mut b, 3, 1, 1, 4, 2), (5, vec![begun.clone()]));
        // Never the point where its log begins, whatever entry is offered
        // there
        assert_eq!((offers(&mut b, 3, 1, 1, 5, 3), b.log(3).0), ((5, vec![begun]), vec![6]));
    }

    #[test]
    fn a_learner_that_holds_another_entry_where_the_primarys_log_begins_takes_the_offer() {
        let mut b = Bench::new();
        b.learner(learns(2));
        b.tell(3, append(0, 0, vec![entry(1, 1), entry(1, 2)], 0));
        b.tell(3, Body::Offer { base: 2, epoch: Epoch(2) });
        assert_eq!((b.begins(3), b.log(3)), (2, (vec![], 2)));
    }

    #[test]
    fn what_a_learner_dropped_when_it_began_its_log_again_it_has_never_seen() {
        let mut b = Bench::new();
        b.learner(learns(2));
        b.tell(3, append(0, 0, vec![entry(1, 1), entry(1, 2), entry(1, 3)], 0));
        b.tell(3, Body::Offer { base: 2, epoch: Epoch(2) });
        b.tell(3, append(2, 2, vec![entry(2, 11), entry(2, 12)], 4));
        // 3.7: a request of an entry that is gone is new to it when it
        // leads, also where it has another entry in the place of that one
        b.at(3, |group, now, _, out| group.configure(now, Config { primary: Some(start(3)), ..config(3) }, out));
        b.replies.clear();
        b.at(3, |group, now, lease, out| group.request(now, lease, rid(3), put("a", "x"), out));
        let log = b.log(3).0;
        assert_eq!((log, &b.replies), (vec![11, 12, 3], &vec![]));
    }

    #[test]
    fn what_a_learner_held_before_it_began_its_log_again_makes_no_entry_old() {
        let mut b = Bench::with(short());
        b.learner(learns(2));
        b.tell(3, append(0, 0, (1..=8).map(|number| entry(1, number)).collect(), 2));
        b.pass(ms(900));
        b.tell(3, Body::Offer { base: 3, epoch: Epoch(2) });
        b.tell(3, append(3, 2, (14..=20).map(|number| entry(2, number)).collect(), 10));
        b.pass(ms(100));
        b.hand(3);
        // 3.7: the entries that it has now it has held for a moment
        assert_eq!((b.begins(3), b.log(3).1), (3, 10));
    }

    /// Names of blobs, in the order of their hashes.
    fn names<const N: usize>() -> [&'static str; N] {
        let mut names = ["a", "b", "c", "d", "e", "f", "g"];
        names.sort_by_key(|name| blob(name).hash(&KEY));
        names[..N].try_into().expect("as many names")
    }

    fn hash(name: &str) -> NameHash {
        blob(name).hash(&KEY)
    }

    /// The third replica a learner that has put these blobs, and has then
    /// begun its log again after eight entries. That is durable, and it has
    /// asked the primary for the names that it has.
    fn refilled(holds: &[&str]) -> Bench {
        let mut b = Bench::new();
        b.learner(learns(2));
        let puts = (1..).zip(holds).map(|(number, name)| write(number, name, Some("x"))).collect();
        b.tell(3, append(0, 0, puts, holds.len() as u64));
        b.tell(3, Body::Offer { base: 8, epoch: Epoch(2) });
        b.flush(3);
        b.hand(3);
        assert!(b.take(1).contains(&Body::Scan { from: NameHash(0) }));
        b
    }

    /// The names that the primary has from @from on, up to @next, each with
    /// the entry that it is as of, when it has applied @as_of entries.
    fn records(from: NameHash, as_of: u64, objects: &[(&str, Option<u64>)], next: Option<NameHash>) -> Body {
        let version = |seq: u64| Version { epoch: Epoch(1), seq };
        let objects = objects.iter().map(|(name, seq)| (blob(name), seq.map(version))).collect();
        Body::Records { from, as_of, objects, next }
    }

    #[test]
    fn a_learner_that_is_backfilled_asks_the_primary_for_the_names_that_it_has() {
        let mut b = refilled(&[]);
        let scan = Body::Scan { from: NameHash(0) };
        // 4.4: from its cursor on, and again when the primary has been
        // silent for a while,
        assert_eq!(b.group(3).deadline(), Some(b.now + ms(100)));
        b.pass(ms(99));
        assert_eq!(b.take(1), []);
        b.pass(ms(1));
        let again = b.take(1);
        // and at once of the primary of another epoch
        b.at(3, |group, now, _, out| group.configure(now, Config { primary: Some(start(2)), ..learns(3) }, out));
        assert_eq!((again, b.take(2)), (vec![scan.clone()], vec![scan.clone()]));
        // With no primary there is nobody to ask
        b.at(3, |group, now, _, out| group.configure(now, Config { primary: None, ..learns(4) }, out));
        b.pass(ms(100));
        assert_eq!((b.take(1), b.take(2), b.group(3).deadline()), (vec![], vec![], None));
        b.at(3, |group, now, _, out| group.configure(now, learns(5), out));
        assert_eq!(b.take(1), [scan]);
    }

    #[test]
    fn what_the_primary_has_is_held_against_a_log_that_is_applied_as_far_as_its_was() {
        let mut b = refilled(&[]);
        let names = |from: u64, as_of: u64| records(NameHash(from), as_of, &[], None);
        // How often the store of the learner has been asked
        let asked = |b: &mut Bench, from: u32, body: Body| {
            b.at(3, |group, now, lease, out| group.step(now, lease, n(from), Incarnation(1), body, out));
            b.replicas[&n(3)].answers.len()
        };
        // G12: not what the primary had when it had applied less than this
        // log begins after. Not names from elsewhere than the cursor, and
        // none from a replica that is not the primary
        let deaf = [asked(&mut b, 1, names(0, 7)), asked(&mut b, 1, names(1, 8)), asked(&mut b, 2, names(0, 8))];
        assert_eq!(deaf, [0, 0, 0]);
        // What is ahead of the log waits for it,
        assert_eq!(asked(&mut b, 1, names(0, 10)), 0);
        assert_eq!(asked(&mut b, 1, append(8, 2, vec![entry(2, 9), entry(2, 10)], 9)), 2);
        // and then the store is asked for the names that it has, once
        assert_eq!(asked(&mut b, 1, append(10, 2, vec![], 10)), 4);
        assert_eq!(asked(&mut b, 1, names(0, 10)), 4);
    }

    #[test]
    fn a_learner_lists_as_missing_what_it_holds_otherwise_than_the_primary() {
        let [s0, s1, s2, s3, s4, s5, s6] = names();
        let mut b = refilled(&[s0, s1, s2, s4, s5, s6]);
        b.store(3, Request::Differs { object: blob(s4) });
        b.told(3);
        let scans = |b: &mut Bench| -> Vec<Body> {
            b.take(1).into_iter().filter(|body| matches!(body, Body::Scan { .. })).collect()
        };
        let missing = |b: &mut Bench, names: &[&str]| {
            let mut names: Vec<ObjectId> = names.iter().map(|name| blob(name)).collect();
            names.sort();
            assert_eq!(b.missing(3), names);
        };
        scans(&mut b);

        // 4.4: as far as both lists go, which is up to the second name. The
        // first is the same here and there
        b.tell(3, records(NameHash(0), 8, &[(s0, Some(1))], Some(hash(s1))));
        b.hand(3);
        missing(&mut b, &[s4]);
        assert_eq!(scans(&mut b), [Body::Scan { from: hash(s1) }]);

        // Up to where the learner's list stops, which is at the fifth name.
        // The second is not whole there, the third is another, and the
        // fourth is not here. The sixth is beyond
        b.tell(3, records(hash(s1), 8, &[(s1, None), (s2, Some(9)), (s3, Some(7)), (s5, Some(5))], None));
        b.hand(3);
        missing(&mut b, &[s1, s2, s3, s4]);
        assert_eq!(scans(&mut b), [Body::Scan { from: hash(s4) }]);

        // G12: what is listed as missing here is fetched, whatever the
        // primary has: of the store, only the move of the cursor is asked
        b.tell(3, records(hash(s4), 8, &[(s5, Some(5))], None));
        assert!(b.hand_next(3));
        assert_eq!(b.replicas[&n(3)].answers.len(), 1);
        b.hand(3);
        missing(&mut b, &[s1, s2, s3, s4]);
        assert_eq!(scans(&mut b), [Body::Scan { from: hash(s6) }]);

        // The last is here alone. With it the names are at their end
        b.tell(3, records(hash(s6), 8, &[], None));
        b.hand(3);
        missing(&mut b, &[s1, s2, s3, s4, s6]);
        assert_eq!(scans(&mut b), []);
    }

    #[test]
    fn a_learner_is_complete_when_its_backfill_has_reached_the_last_name() {
        let mut b = refilled(&[]);
        let complete = |b: &mut Bench| {
            b.tell(3, append(8, 2, vec![], 8));
            b.take(1).into_iter().rev().find_map(|body| match body {
                Body::Ack { complete, .. } => Some(complete),
                _ => None,
            })
        };
        // I14: not while there are names that it has not held against the
        // primary's, though it lists none as missing;
        assert_eq!((b.missing(3), complete(&mut b)), (vec![], Some(false)));
        b.tell(3, records(NameHash(0), 8, &[], None));
        assert!(b.hand_next(3));
        // and not before the store has the cursor at the end for good
        assert_eq!(complete(&mut b), Some(false));
        b.hand(3);
        assert_eq!(complete(&mut b), Some(true));
    }

    #[test]
    fn a_node_that_starts_again_goes_on_with_its_backfill_from_the_cursor() {
        let mut b = refilled(&[]);
        b.tell(3, records(NameHash(0), 8, &[], Some(NameHash(77))));
        b.hand(3);
        b.take(1);
        b.restart(3, learns(2));
        b.pass(ms(100));
        assert_eq!(b.take(1), [Body::Scan { from: NameHash(77) }]);
    }

    #[test]
    fn a_primary_answers_with_the_names_that_its_store_has() {
        let [first, second, third] = names();
        let mut b = Bench::new();
        for (number, name) in (1..).zip([first, second, third]) {
            b.ask(number, put(name, "x"));
            b.run();
            (1..=3).for_each(|node| b.flush(node));
            b.run();
        }
        b.hand(1);
        b.sent.clear();
        let asks = |b: &mut Bench, of: u32, from: u32, start: u64, cursor: NameHash| {
            let (from, start) = (n(from), Incarnation(start));
            b.at(of, |group, now, lease, out| group.step(now, lease, from, start, Body::Scan { from: cursor }, out));
            b.hand(of);
            b.take(from.0)
        };
        // 4.4: a few at a time, each with its version, and how far the store
        // had applied the log
        let page = records(NameHash(0), 3, &[(first, Some(1)), (second, Some(2))], Some(hash(third)));
        assert_eq!(asks(&mut b, 1, 3, 1, NameHash(0)), [page]);
        let last = records(hash(third), 3, &[(third, Some(3))], None);
        let rest = asks(&mut b, 1, 3, 1, hash(third));
        // Not another start of the node, a node that holds no replica, or a
        // replica that is not the primary
        let from = NameHash(0);
        let deaf = [asks(&mut b, 1, 3, 2, from), asks(&mut b, 1, 4, 1, from), asks(&mut b, 2, 3, 1, from)];
        assert_eq!(deaf, [vec![], vec![], vec![]]);
        // What entries that are committed left is that without a lease too
        b.lease = b.now;
        assert_eq!((rest, asks(&mut b, 1, 3, 1, hash(third))), (vec![last.clone()], vec![last]));
        // An object that is missing here has no version
        b.store(1, Request::Differs { object: blob(third) });
        let lost = records(hash(third), 3, &[(third, None)], None);
        assert_eq!(asks(&mut b, 1, 3, 1, hash(third)), [lost]);
        // What it was asked for in the epoch before it leaves unanswered:
        // the learner asks again
        b.at(1, |group, now, lease, out| {
            group.step(now, lease, n(3), Incarnation(1), Body::Scan { from: NameHash(0) }, out)
        });
        b.at(1, |group, now, _, out| group.configure(now, config(2), out));
        b.hand(1);
        assert_eq!(b.take(3), []);
    }

    #[test]
    fn a_message_is_what_it_was_when_it_has_crossed_the_wire() {
        let version = Version { epoch: Epoch(2), seq: 3 };
        let keys = Keys::from([(bytes("k"), (version, bytes("v")))]);
        let part = |data: &str, at: u64| Piece {
            from:    Place::Byte(at),
            content: Content::Blob(Some((version, bytes(data)))),
            next:    None,
        };
        let some = Content::Map(Some((version, keys.clone())));
        let some = Piece { from: Place::Key(bytes("k")), content: some, next: None };
        let bodies = [
            append(3, 2, vec![entry(2, 1), (entry(2, 2).0, None)], 1),
            ack(3, 2),
            Body::Position { end: 3, runs: runs(&[(0, 0), (2, 2)]) },
            fetch("a"),
            piece("a", 3),
            none("a", 3),
            Body::Piece { object: blob("a"), piece: Ok((3, whole(Content::Blob(None)))) },
            Body::Piece { object: blob("a"), piece: Ok((3, whole(Content::Map(Some((version, keys.clone())))))) },
            Body::Fetch { object: ObjectId { kind: Kind::Map, name: bytes("m") }, from: Place::Key(bytes("k")) },
            Body::Piece { object: blob("a"), piece: Ok((3, Piece { next: Some(Place::Byte(4)), ..part("wxyz", 0) })) },
            Body::Piece { object: blob("a"), piece: Ok((3, Piece { next: Some(Place::Key(bytes("l"))), ..some })) },
            Body::Offer { base: 3, epoch: Epoch(2) },
            Body::Scan { from: NameHash(7) },
            Body::Records { from: NameHash(7), as_of: 3, objects: vec![], next: None },
            Body::Records {
                from:    NameHash(7),
                as_of:   3,
                objects: vec![(blob("a"), Some(version)), (blob("b"), None)],
                next:    Some(NameHash(9)),
            },
        ];
        for body in bodies {
            let message = Message::Group { group: GROUP, epoch: Epoch(2), incarnation: Incarnation(3), body };
            assert_eq!(wire::decode::<Message>(&wire::encode(&message, wire::VERSION), wire::VERSION), Ok(message));
        }
    }
}
