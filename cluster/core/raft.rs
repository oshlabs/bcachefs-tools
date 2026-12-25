// SPDX-License-Identifier: GPL-2.0

//! Raft, for the authority (doc/cluster/protocol.md, 2.1): elections with a
//! pre-vote, replication, voters that change one at a time, learners, and
//! rounds by which a leader confirms that it still leads.
//!
//! The state machine is the caller's. It is handed each committed entry,
//! applies it, and says so with the records the entry changed; those go to
//! the store with the mark of how far the log is applied. The applied state
//! is thereby the snapshot, and the log before it can go.
//!
//! Every message goes through Io::send(), so nothing is said before it is
//! durable (io.rs): the node is one with a synchronous disk, which is the
//! model Raft's argument is made in.
//!
//! Beyond the paper:
//! - A node that heard a leader less than an election timeout ago neither
//!   votes nor takes a candidate's term, and a leader that hears from no
//!   quorum for that long steps down. So a node that was cut off deposes
//!   nobody, and a leader that only it can hear does not keep the others
//!   from electing one.
//! - A leader starts no change of the voters before an entry of its own term
//!   has committed: the fix to single-server changes.
//! - A node whose log holds a change of the voters that has not committed
//!   stands for election, voter or not: it may be the only node that holds
//!   the change (may_stand()).
//! - A leader hands the lead to a voter that holds its log (hand_over()).
//!   That voter stands at once, and says that it was asked to: those who
//!   hear the leader vote all the same. So a leader that is to give up its
//!   vote, or to stop, leaves nobody waiting for an election timeout.

use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::vec;
use alloc::vec::Vec;

use crate::ids::{id, NodeId};
use crate::io::Io;
use crate::msg;
use crate::rand::Rng;
use crate::record::{self, kind, RecordKey, RecordOp};
use crate::time::{Duration, Instant};
use crate::wire::{self, Bytes, DecodeError, Reader, Wire, Writer};
use crate::{wire_struct, wire_sum};

id! { Term(u64) }
id! { Index(u64) }

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Body {
    /// A leader's first entry: with it, what the leader inherited commits.
    Noop,
    Command(Bytes),
    /// The voters, from this entry on.
    Voters(BTreeSet<NodeId>),
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Entry {
    pub term: Term,
    pub body: Body,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Message {
    /// Would you vote for me in @term? Asked before the term is taken, so
    /// that asking in vain costs nobody anything.
    PreVote { term: Term, last: Index, last_term: Term },
    /// @term is the one asked about if granted, and the replier's if not.
    PreVoteReply { term: Term, granted: bool },
    /// @asked: the leader of the term before asked for it (Stand), and a node
    /// that hears that leader votes all the same.
    Vote { term: Term, last: Index, last_term: Term, asked: bool },
    VoteReply { term: Term, granted: bool },
    Append { term: Term, prev: Index, prev_term: Term, entries: Vec<Entry>, commit: Index, round: u64 },
    /// @index is how far the log is the leader's if @ok, and where the
    /// leader should try next if not.
    AppendReply { term: Term, ok: bool, index: Index, round: u64 },
    /// The state machine as of @index, for a node the log no longer serves.
    Snapshot { term: Term, index: Index, snap_term: Term, voters: BTreeSet<NodeId>, data: Bytes, round: u64 },
    /// To a leader of an earlier term: the term is now @term. Not an
    /// AppendReply, since it answers no round of @term, and the node it goes
    /// to may be leading @term by now.
    Stale { term: Term },
    /// From the leader of @term to a voter that holds its log: stand for
    /// election now.
    Stand { term: Term },
}

#[derive(Clone, Debug)]
pub struct Config {
    pub id:        NodeId,
    /// An election timeout is drawn from this to twice this.
    pub election:  Duration,
    pub heartbeat: Duration,
    /// Entries kept behind the applied one, for peers that fell behind.
    pub retain:    u64,
    /// Entries in one append.
    pub batch:     usize,
}

#[derive(Clone, PartialEq, Eq, Debug, Default)]
struct Hard {
    term:      Term,
    voted_for: Option<NodeId>,
}

/// How far the log is applied, and the voters as of there.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct Snap {
    pub index:  Index,
    pub term:   Term,
    pub voters: BTreeSet<NodeId>,
}

wire_struct!(Entry { term, body });
wire_struct!(Hard { term, voted_for });
wire_struct!(Snap { index, term, voters });

const HARD: RecordKey = RecordKey::new(kind::RAFT_HARD, 0, 0);
const SNAP: RecordKey = RecordKey::new(kind::RAFT_SNAP, 0, 0);

const fn log_key(i: Index) -> RecordKey {
    RecordKey::new(kind::RAFT_LOG, i.0, 0)
}

#[derive(Default)]
struct Peer {
    next:        Index,
    /// How far its log is known to be this leader's, durably.
    matched:     Index,
    /// The last of the entries that are on their way to it, and the round
    /// that they were sent in. It is sent no others until it has answered
    /// for these: each goes to it once, and again when it says that it does
    /// not hold them.
    flight:      Option<(Index, u64)>,
    /// The commit point that it has been sent.
    told:        Index,
    /// The last round it answered, and when it last answered anything.
    round:       u64,
    heard:       Instant,
    snapshot_at: Option<Instant>,
}

struct Lead {
    peers:     BTreeMap<NodeId, Peer>,
    /// The first entry of this term: once it has committed, so has all
    /// that this leader inherited.
    first:     Index,
    round:     u64,
    confirmed: u64,
    /// A voter has been asked to stand (Message::Stand). Until then, or
    /// until another node leads, nothing is proposed: with an entry more
    /// the log of that voter would be too short to win.
    heir:      Option<Instant>,
}

impl Lead {
    /// How far most of @voters have come: this node as far as @own, and a
    /// peer as far as @of says of it.
    fn reached<T: Ord + Copy + Default>(
        &self,
        voters: &BTreeSet<NodeId>,
        id: NodeId,
        own: T,
        of: impl Fn(&Peer) -> T,
    ) -> T {
        let peer = |n: &NodeId| if *n == id { own } else { self.peers.get(n).map_or(T::default(), &of) };
        let mut all: Vec<T> = voters.iter().map(peer).collect();
        all.sort_by(|a, b| b.cmp(a));
        all.get(voters.len() / 2).copied().unwrap_or_default()
    }
}

enum Role {
    Follower,
    PreCandidate(BTreeSet<NodeId>),
    /// The votes so far. The term and this node's own vote are not durable
    /// while @persist is set, and nothing is won before they are: a node
    /// that led, crashed and forgot the term would vote for another leader of
    /// it.
    Candidate { votes: BTreeSet<NodeId>, persist: Option<u64> },
    Leader(Lead),
}

/// A snapshot for the caller to install.
#[derive(Debug)]
pub struct Install {
    pub index:  Index,
    pub term:   Term,
    pub voters: BTreeSet<NodeId>,
    pub data:   Bytes,
    from:       NodeId,
    /// The sender's term and round, for the answer.
    at:         Term,
    round:      u64,
}

/// What a step leaves for the caller to do, before the next step.
#[derive(Default, Debug)]
pub struct Out {
    /// Entries that committed, in order: apply each, then applied().
    pub committed:     Vec<(Index, Entry)>,
    /// Install it, then installed().
    pub install:       Option<Install>,
    /// Peers that need the snapshot: send_snapshot() for each.
    pub want_snapshot: Vec<NodeId>,
}

pub struct Raft {
    cfg:  Config,
    rng:  Rng,
    hard: Hard,
    snap: Snap,

    /// The entries from @first on. Those up to snap.index are kept for peers
    /// only.
    log:   VecDeque<Entry>,
    first: Index,

    /// The voters as the log last says, committed or not, and where it says
    /// so.
    voters:    BTreeSet<NodeId>,
    voters_at: Index,
    /// The learners: who else gets the log.
    learners:  BTreeSet<NodeId>,

    role:   Role,
    leader: Option<NodeId>,
    commit: Index,
    /// The last entry given to the caller to apply.
    handed: Index,

    /// How far the log is durable, and the appends that are not yet, each
    /// with its persist and the log's end at the time.
    durable: Index,
    pending: VecDeque<(u64, Index)>,

    election_at:  Instant,
    heartbeat_at: Instant,
    heard_leader: Option<Instant>,
}

impl Raft {
    /// The records of a cluster's first node, its only voter.
    pub fn bootstrap(id: NodeId) -> Vec<RecordOp> {
        vec![record::put(SNAP, &Snap { voters: BTreeSet::from([id]), ..Snap::default() })]
    }

    /// The records of a node that joins, from what a member has applied.
    pub fn joined(snap: &Snap) -> Vec<RecordOp> {
        vec![record::put(SNAP, snap)]
    }

    /// A node as its records left it. With no records, one that has not
    /// joined: it votes for nobody and waits for a leader to find it.
    pub fn new(cfg: Config, seed: u64, now: Instant, records: &BTreeMap<RecordKey, Vec<u8>>) -> wire::Result<Self> {
        let hard: Hard = records.get(&HARD).map_or(Ok(Hard::default()), |v| record::get(v))?;
        let snap: Snap = records.get(&SNAP).map_or(Ok(Snap::default()), |v| record::get(v))?;

        let mut log = VecDeque::new();
        let mut first = Index(snap.index.0 + 1);
        for (k, v) in records.range(log_key(Index(0))..=log_key(Index(u64::MAX))) {
            if log.is_empty() {
                first = Index(k.a);
            } else if k.a != first.0 + log.len() as u64 {
                return Err(DecodeError::Invalid("a gap in the log"));
            }
            log.push_back(record::get::<Entry>(v)?);
        }
        let last = first.0 + log.len() as u64 - 1;
        if last < snap.index.0 {
            log.clear();
            first = Index(snap.index.0 + 1);
        } else if first.0 > snap.index.0 + 1 {
            return Err(DecodeError::Invalid("a gap after the snapshot"));
        }

        let mut raft = Raft {
            rng: Rng::new(seed),
            commit: snap.index,
            handed: snap.index,
            durable: Index(first.0 + log.len() as u64 - 1),
            cfg, hard, snap, log, first,
            voters: BTreeSet::new(),
            voters_at: Index(0),
            learners: BTreeSet::new(),
            role: Role::Follower,
            leader: None,
            pending: VecDeque::new(),
            election_at: now,
            heartbeat_at: now,
            heard_leader: None,
        };
        raft.read_voters();
        raft.reset_election(now);
        Ok(raft)
    }

    pub fn id(&self) -> NodeId {
        self.cfg.id
    }

    pub fn term(&self) -> Term {
        self.hard.term
    }

    pub fn is_leader(&self) -> bool {
        self.leading().is_some()
    }

    /// The leader of this term, if this node knows it.
    pub fn leader(&self) -> Option<NodeId> {
        self.leader
    }

    pub fn commit(&self) -> Index {
        self.commit
    }

    pub fn snap(&self) -> &Snap {
        &self.snap
    }

    pub fn voters(&self) -> &BTreeSet<NodeId> {
        &self.voters
    }

    /// True when the voters the log last names are committed ones.
    pub fn voters_settled(&self) -> bool {
        self.voters_at <= self.commit
    }

    pub fn last(&self) -> Index {
        Index(self.first.0 + self.log.len() as u64 - 1)
    }

    pub fn entry(&self, i: Index) -> Option<&Entry> {
        i.0.checked_sub(self.first.0).and_then(|at| self.log.get(at as usize))
    }

    /// The first entry still held.
    pub fn first(&self) -> Index {
        self.first
    }

    /// A leader's first entry of its term. When that is applied, so is all
    /// that the leader inherited.
    pub fn led_from(&self) -> Option<Index> {
        self.leading().map(|l| l.first)
    }

    /// A leader's last round, and the last one a quorum answered.
    pub fn rounds(&self) -> Option<(u64, u64)> {
        self.leading().map(|l| (l.round, l.confirmed))
    }

    /// As a leader knows a peer: how far its log matches, and when it last
    /// answered.
    pub fn peer(&self, n: NodeId) -> Option<(Index, Instant)> {
        self.leading()?.peers.get(&n).map(|p| (p.matched, p.heard))
    }

    /// Whether this node leads and has asked a voter to lead in its place
    /// (hand_over()).
    pub fn hands_over(&self) -> bool {
        self.leading().is_some_and(|l| l.heir.is_some())
    }

    pub fn deadline(&self) -> Option<Instant> {
        if self.is_leader() {
            Some(self.heartbeat_at)
        } else {
            self.may_stand().then_some(self.election_at)
        }
    }

    fn leading(&self) -> Option<&Lead> {
        match &self.role {
            Role::Leader(l) => Some(l),
            _               => None,
        }
    }

    fn is_voter(&self) -> bool {
        self.voters.contains(&self.cfg.id)
    }

    /// A voter stands for election. So does any node that holds a change of
    /// the voters that has not committed, since it may be the only one that
    /// does: a leader that removed itself and then crashed leaves voters who
    /// still count it, and who get no vote from it for their shorter logs.
    /// Such a node leads to commit the change, without a vote of its own.
    fn may_stand(&self) -> bool {
        self.is_voter() || !self.voters_settled()
    }

    fn own_vote(&self) -> BTreeSet<NodeId> {
        self.is_voter().then_some(self.cfg.id).into_iter().collect()
    }

    fn quorum(&self) -> usize {
        self.voters.len() / 2 + 1
    }

    fn term_of(&self, i: Index) -> Option<Term> {
        if i == self.snap.index {
            Some(self.snap.term)
        } else if i.0 == 0 {
            Some(Term(0))
        } else {
            self.entry(i).map(|e| e.term)
        }
    }

    fn last_term(&self) -> Term {
        self.term_of(self.last()).expect("the log's end has a term")
    }

    fn up_to_date(&self, last: Index, last_term: Term) -> bool {
        (last_term, last) >= (self.last_term(), self.last())
    }

    fn has_leader(&self, now: Instant) -> bool {
        self.is_leader() || self.heard_leader.is_some_and(|at| now - at < self.cfg.election)
    }

    fn reset_election(&mut self, now: Instant) {
        let t = self.cfg.election.nanos();
        self.election_at = now + Duration::from_nanos(t + self.rng.below(t));
    }

    fn read_voters(&mut self) {
        let found = (self.snap.index.0 + 1..=self.last().0).rev().find_map(|i| match &self.entry(Index(i))?.body {
            Body::Voters(v) => Some((v.clone(), Index(i))),
            _               => None,
        });
        (self.voters, self.voters_at) = found.unwrap_or_else(|| (self.snap.voters.clone(), self.snap.index));
    }

    fn send(&self, io: &mut Io, to: NodeId, m: Message) {
        io.send(to, msg::Message::Raft(m));
    }

    fn persist_hard(&self, io: &mut Io) -> u64 {
        io.persist(vec![record::put(HARD, &self.hard)])
    }

    fn follow(&mut self, now: Instant, term: Term, io: &mut Io) {
        if term > self.hard.term {
            self.hard = Hard { term, voted_for: None };
            self.persist_hard(io);
            self.leader = None;
        }
        if self.is_leader() {
            self.leader = None;
            self.reset_election(now);
        }
        self.role = Role::Follower;
    }

    fn hear_leader(&mut self, now: Instant, from: NodeId, term: Term, io: &mut Io) {
        debug_assert!(term > self.hard.term || !self.is_leader(), "two leaders in term {term:?}");
        self.follow(now, term, io);
        self.leader = Some(from);
        self.heard_leader = Some(now);
        self.reset_election(now);
    }

    pub fn step(&mut self, now: Instant, from: NodeId, m: Message, io: &mut Io, out: &mut Out) {
        match m {
            Message::PreVote { term, last, last_term } => {
                let granted = term > self.hard.term && !self.has_leader(now) && self.up_to_date(last, last_term);
                let term = if granted { term } else { self.hard.term };
                self.send(io, from, Message::PreVoteReply { term, granted });
            }
            Message::PreVoteReply { term, granted } => {
                if !granted {
                    if term > self.hard.term {
                        self.follow(now, term, io);
                    }
                    return;
                }
                let (asked, voter, quorum) = (Term(self.hard.term.0 + 1), self.voters.contains(&from), self.quorum());
                if let Role::PreCandidate(grants) = &mut self.role && term == asked && voter {
                    grants.insert(from);
                    if grants.len() >= quorum {
                        self.stand(now, false, io);
                    }
                }
            }
            Message::Vote { term, last, last_term, asked } => {
                if self.has_leader(now) && !asked {
                    return;
                }
                if term > self.hard.term {
                    self.follow(now, term, io);
                }
                let granted = term == self.hard.term
                    && self.hard.voted_for.is_none_or(|v| v == from)
                    && self.up_to_date(last, last_term);
                if granted && self.hard.voted_for.is_none() {
                    self.hard.voted_for = Some(from);
                    self.persist_hard(io);
                    self.reset_election(now);
                }
                self.send(io, from, Message::VoteReply { term: self.hard.term, granted });
            }
            Message::VoteReply { term, granted } => {
                if term > self.hard.term {
                    return self.follow(now, term, io);
                }
                let counts = granted && term == self.hard.term && self.voters.contains(&from);
                let quorum = self.quorum();
                if let Role::Candidate { votes, persist } = &mut self.role && counts {
                    votes.insert(from);
                    if votes.len() >= quorum && persist.is_none() {
                        self.lead(now, io, out);
                    }
                }
            }
            Message::Append { term, prev, prev_term, entries, commit, round } => {
                if term < self.hard.term {
                    return self.send(io, from, Message::Stale { term: self.hard.term });
                }
                self.hear_leader(now, from, term, io);
                let (ok, index) = self.append(prev, prev_term, entries, io);
                if ok {
                    self.commit_to(commit.min(index), out);
                }
                self.send(io, from, Message::AppendReply { term, ok, index, round });
            }
            Message::AppendReply { term, ok, index, round } => {
                if term > self.hard.term {
                    return self.follow(now, term, io);
                }
                let Role::Leader(l) = &mut self.role else { return };
                let Some(p) = l.peers.get_mut(&from) else { return };
                if term != self.hard.term {
                    return;
                }
                p.heard = now;
                p.round = p.round.max(round);
                if ok {
                    p.matched = p.matched.max(index);
                    p.next = p.next.max(Index(p.matched.0 + 1));
                    // The answer to an earlier append leaves on its way what is
                    p.flight.take_if(|(end, _)| index >= *end);
                } else if p.flight.is_none_or(|(_, sent)| round >= sent) {
                    // Where the peer says to try, and no further on. It may
                    // hold what came before the entries that it lacks
                    p.next = Index((index.0 + 1).min(p.next.0).max(p.matched.0 + 1));
                    p.flight = None;
                }
                self.advance(now, io, out);
                // A peer that needs the snapshot is asked nothing more until
                // it has it: what it would answer is known.
                if self.serves(from) {
                    self.replicate(now, from, false, io, out);
                }
            }
            Message::Snapshot { term, index, snap_term, voters, data, round } => {
                if term < self.hard.term {
                    return self.send(io, from, Message::Stale { term: self.hard.term });
                }
                self.hear_leader(now, from, term, io);
                let held = index <= self.commit || self.term_of(index) == Some(snap_term);
                if !held {
                    out.install = Some(Install { index, term: snap_term, voters, data, from, at: term, round });
                    return;
                }
                // The log holds the snapshot's last entry, and so all before
                // it: they are committed, and applied as any others.
                self.commit_to(index, out);
                self.send(io, from, Message::AppendReply { term, ok: true, index, round });
            }
            Message::Stale { term } => {
                if term > self.hard.term {
                    self.follow(now, term, io);
                }
            }
            Message::Stand { term } => {
                if term == self.hard.term && self.leader == Some(from) && self.may_stand() {
                    self.stand(now, true, io);
                }
            }
        }
    }

    pub fn tick(&mut self, now: Instant, io: &mut Io, out: &mut Out) {
        if let Role::Leader(l) = &mut self.role {
            // The voter that was asked to lead does not: this node goes on
            l.heir.take_if(|until| *until <= now);
            if now < self.heartbeat_at {
                return;
            }
            let heard = l.reached(&self.voters, self.cfg.id, now, |p| p.heard);
            if now - heard >= self.cfg.election {
                self.role = Role::Follower;
                self.leader = None;
                self.reset_election(now);
                return;
            }
            self.start_round(now, io, out);
        } else if self.may_stand() && now >= self.election_at {
            self.reset_election(now);
            self.leader = None;
            let own = self.own_vote();
            let elected = own.len() >= self.quorum();
            self.role = Role::PreCandidate(own);
            if elected {
                return self.stand(now, false, io);
            }
            let (term, last, last_term) = (Term(self.hard.term.0 + 1), self.last(), self.last_term());
            let m = Message::PreVote { term, last, last_term };
            for v in self.voters.iter().filter(|v| **v != self.cfg.id) {
                self.send(io, *v, m.clone());
            }
        }
    }

    fn stand(&mut self, now: Instant, asked: bool, io: &mut Io) {
        self.hard = Hard { term: Term(self.hard.term.0 + 1), voted_for: Some(self.cfg.id) };
        let persist = Some(self.persist_hard(io));
        self.reset_election(now);
        self.role = Role::Candidate { votes: BTreeSet::new(), persist };
        let m = Message::Vote { term: self.hard.term, last: self.last(), last_term: self.last_term(), asked };
        for v in self.voters.iter().filter(|v| **v != self.cfg.id) {
            self.send(io, *v, m.clone());
        }
    }

    fn lead(&mut self, now: Instant, io: &mut Io, out: &mut Out) {
        let first = Index(self.last().0 + 1);
        self.role = Role::Leader(Lead { peers: BTreeMap::new(), first, round: 0, confirmed: 0, heir: None });
        self.leader = Some(self.cfg.id);
        self.sync_peers(now);
        self.append_own(Body::Noop, io);
        self.start_round(now, io, out);
    }

    /// A leader's peers are the voters and the learners, as they now are.
    fn sync_peers(&mut self, now: Instant) {
        let next = Index(self.last().0 + 1);
        let Role::Leader(l) = &mut self.role else { return };
        let want: BTreeSet<NodeId> = self.voters.union(&self.learners).copied().filter(|n| *n != self.cfg.id).collect();
        l.peers.retain(|n, _| want.contains(n));
        for n in want {
            l.peers.entry(n).or_insert(Peer { next, heard: now, ..Peer::default() });
        }
    }

    /// Who gets the log beside the voters.
    pub fn set_learners(&mut self, now: Instant, learners: BTreeSet<NodeId>) {
        self.learners = learners;
        self.sync_peers(now);
    }

    fn append_own(&mut self, body: Body, io: &mut Io) -> Index {
        let index = Index(self.last().0 + 1);
        let e = Entry { term: self.hard.term, body };
        let seq = io.persist(vec![record::put(log_key(index), &e)]);
        if let Body::Voters(v) = &e.body {
            (self.voters, self.voters_at) = (v.clone(), index);
        }
        self.log.push_back(e);
        self.pending.push_back((seq, index));
        index
    }

    /// An entry for the state machine. None from a node that does not lead,
    /// or that hands the lead over.
    pub fn propose(&mut self, now: Instant, command: Bytes, io: &mut Io, out: &mut Out) -> Option<Index> {
        if !self.is_leader() || self.hands_over() {
            return None;
        }
        let index = self.append_own(Body::Command(command), io);
        self.replicate_all(now, false, io, out);
        Some(index)
    }

    /// A change of the voters by one node. None when this is not the moment:
    /// this node does not lead or hands the lead over, the change before is
    /// not committed, or nothing of this term is yet.
    pub fn propose_voters(
        &mut self,
        now: Instant,
        voters: BTreeSet<NodeId>,
        io: &mut Io,
        out: &mut Out,
    ) -> Option<Index> {
        let l = self.leading()?;
        if self.commit < l.first || !self.voters_settled() || l.heir.is_some() {
            return None;
        }
        if voters.is_empty() || voters.symmetric_difference(&self.voters).count() != 1 {
            return None;
        }
        let index = self.append_own(Body::Voters(voters), io);
        self.sync_peers(now);
        self.replicate_all(now, false, io, out);
        Some(index)
    }

    /// The lead goes to a voter that holds this leader's log, if there is
    /// one: the one that answered last is asked to stand. False when there
    /// is none, or when one has been asked. This node leads until another
    /// does, and proposes nothing for an election timeout; then it goes on
    /// as before.
    pub fn hand_over(&mut self, now: Instant, io: &mut Io) -> bool {
        let (last, term) = (self.last(), self.hard.term);
        let Role::Leader(l) = &mut self.role else { return false };
        if l.heir.is_some() {
            return false;
        }
        let holds = |(n, p): &(&NodeId, &Peer)| self.voters.contains(n) && p.matched == last;
        let Some(to) = l.peers.iter().filter(holds).max_by_key(|(_, p)| p.heard).map(|(n, _)| *n) else {
            return false;
        };
        l.heir = Some(now + self.cfg.election);
        self.send(io, to, Message::Stand { term });
        true
    }

    /// A new round, to every peer. A quorum's answers to it show that this
    /// node still led when it began (protocol.md, L2).
    pub fn start_round(&mut self, now: Instant, io: &mut Io, out: &mut Out) -> Option<u64> {
        let Role::Leader(l) = &mut self.role else { return None };
        l.round += 1;
        let round = l.round;
        self.heartbeat_at = now + self.cfg.heartbeat;
        self.replicate_all(now, true, io, out);
        self.advance(now, io, out);
        Some(round)
    }

    fn replicate_all(&mut self, now: Instant, round: bool, io: &mut Io, out: &mut Out) {
        let Some(l) = self.leading() else { return };
        for to in l.peers.keys().copied().collect::<Vec<_>>() {
            self.replicate(now, to, round, io, out);
        }
    }

    /// True if the log still holds what @to is to be sent next.
    fn serves(&self, to: NodeId) -> bool {
        let Some(p) = self.leading().and_then(|l| l.peers.get(&to)) else { return false };
        p.next >= self.first && self.term_of(Index(p.next.0 - 1)).is_some()
    }

    /// What @to has yet to be sent: the entries after those that it holds or
    /// that are on their way to it, and the commit point. With @round an
    /// append goes in any case, for the round to be answered.
    fn replicate(&mut self, now: Instant, to: NodeId, round: bool, io: &mut Io, out: &mut Out) {
        let Some(l) = self.leading() else { return };
        let Some(p) = l.peers.get(&to) else { return };
        let (prev, entries) = if !self.serves(to) {
            if p.snapshot_at.is_none_or(|at| now - at >= self.cfg.election) && !out.want_snapshot.contains(&to) {
                out.want_snapshot.push(to);
            }
            // Still a sign of life, and a round to answer
            (self.snap.index, Vec::new())
        } else if let Some((end, _)) = p.flight {
            // After those: its answer says whether it holds them
            (end, Vec::new())
        } else {
            let from = (p.next.0 - self.first.0) as usize;
            (Index(p.next.0 - 1), self.log.iter().skip(from).take(self.cfg.batch).cloned().collect())
        };
        let end = Index(prev.0 + entries.len() as u64);
        let (flight, told) = (p.flight.or((end > prev).then_some((end, l.round))), p.told.max(self.commit.min(end)));
        if entries.is_empty() && told == p.told && !round {
            return;
        }
        let prev_term = self.term_of(prev).expect("the log holds what a peer is sent from, or the snapshot ends there");
        let m = Message::Append { term: self.hard.term, prev, prev_term, entries, commit: self.commit, round: l.round };
        self.send(io, to, m);
        let Role::Leader(l) = &mut self.role else { return };
        let Some(p) = l.peers.get_mut(&to) else { return };
        (p.flight, p.told) = (flight, told);
    }

    /// The caller's snapshot of what it has applied, for a peer that
    /// want_snapshot named.
    pub fn send_snapshot(&mut self, now: Instant, to: NodeId, data: Bytes, io: &mut Io) {
        let Role::Leader(l) = &mut self.role else { return };
        let Some(p) = l.peers.get_mut(&to) else { return };
        p.snapshot_at = Some(now);
        let m = Message::Snapshot {
            term: self.hard.term, index: self.snap.index, snap_term: self.snap.term,
            voters: self.snap.voters.clone(), data, round: l.round,
        };
        self.send(io, to, m);
    }

    /// What a leader can conclude from its peers: how far the log is
    /// committed, and which round a quorum has answered.
    fn advance(&mut self, now: Instant, io: &mut Io, out: &mut Out) {
        let Role::Leader(l) = &mut self.role else { return };
        let matched = Index(l.reached(&self.voters, self.cfg.id, self.durable.0, |p| p.matched.0));
        let confirmed = l.reached(&self.voters, self.cfg.id, l.round, |p| p.round);
        l.confirmed = l.confirmed.max(confirmed);

        if matched <= self.commit || self.term_of(matched) != Some(self.hard.term) {
            return;
        }
        self.commit_to(matched, out);
        self.replicate_all(now, false, io, out);
        if !self.is_voter() && self.voters_settled() {
            // The change that removed this node has committed: its last act
            // as leader
            self.role = Role::Follower;
            self.leader = None;
        }
    }

    fn commit_to(&mut self, to: Index, out: &mut Out) {
        self.commit = self.commit.max(to);
        while self.handed < self.commit {
            self.handed.0 += 1;
            let e = self.entry(self.handed).expect("a committed entry that is not applied is in the log");
            out.committed.push((self.handed, e.clone()));
        }
    }

    /// Makes the log the leader's from @prev on. True and how far it then is
    /// the leader's, or false and where the leader should try instead.
    fn append(&mut self, prev: Index, prev_term: Term, entries: Vec<Entry>, io: &mut Io) -> (bool, Index) {
        if prev > self.last() {
            return (false, self.last());
        }
        // What is applied was committed, and a leader holds it as we do
        let agrees = prev <= self.snap.index || self.term_of(prev) == Some(prev_term);
        if !agrees {
            return (false, Index(prev.0 - 1));
        }

        let end = Index(prev.0 + entries.len() as u64);
        let mut ops = Vec::new();
        let mut voters = false;
        for (i, e) in (prev.0 + 1..).map(Index).zip(entries) {
            if i <= self.snap.index {
                continue;
            }
            match self.entry(i) {
                Some(have) if have.term == e.term => continue,
                Some(_) => {
                    assert!(i > self.commit, "the leader's entry {i:?} differs from a committed one");
                    self.truncate(i, &mut ops);
                    voters = true;
                }
                None => {}
            }
            voters |= matches!(e.body, Body::Voters(_));
            ops.push(record::put(log_key(i), &e));
            self.log.push_back(e);
        }
        if !ops.is_empty() {
            let seq = io.persist(ops);
            self.pending.push_back((seq, self.last()));
        }
        if voters {
            self.read_voters();
        }
        (true, end)
    }

    fn truncate(&mut self, from: Index, ops: &mut Vec<RecordOp>) {
        self.log.truncate((from.0 - self.first.0) as usize);
        ops.push(RecordOp::DeleteRange(log_key(from), log_key(Index(u64::MAX))));
        let kept = Index(from.0 - 1);
        self.durable = self.durable.min(kept);
        self.pending.iter_mut().for_each(|p| p.1 = p.1.min(kept));
    }

    /// The shell's word that persist @seq is durable. The caller has told
    /// its Io.
    pub fn persisted(&mut self, now: Instant, seq: u64, io: &mut Io, out: &mut Out) {
        while self.pending.front().is_some_and(|p| p.0 <= seq) {
            let (_, index) = self.pending.pop_front().expect("a front");
            self.durable = self.durable.max(index);
        }
        let (own, quorum) = (self.own_vote(), self.quorum());
        if let Role::Candidate { votes, persist } = &mut self.role && persist.is_some_and(|p| p <= seq) {
            *persist = None;
            votes.extend(own);
            if votes.len() >= quorum {
                self.lead(now, io, out);
            }
        }
        self.advance(now, io, out);
    }

    /// The caller has applied the entry at @index, which changed the records
    /// in @ops. They are persisted with the mark that the log is applied that
    /// far.
    pub fn applied(&mut self, index: Index, mut ops: Vec<RecordOp>, io: &mut Io) {
        let next = index.0 == self.snap.index.0 + 1 && index <= self.handed;
        assert!(next, "entries are applied in order, once committed");
        let e = self.entry(index).expect("an entry being applied is in the log");
        let (term, voters) = (e.term, match &e.body {
            Body::Voters(v) => Some(v.clone()),
            _               => None,
        });
        self.snap.index = index;
        self.snap.term = term;
        if let Some(v) = voters {
            self.snap.voters = v;
        }
        ops.push(record::put(SNAP, &self.snap));

        // The log is trimmed by a quarter of what it retains at a time, in
        // one delete, and not by an entry with every one that is applied
        let keep = Index(index.0.saturating_sub(self.cfg.retain) + 1);
        if keep.0 >= self.first.0 + (self.cfg.retain / 4).max(1) {
            ops.push(RecordOp::DeleteRange(log_key(self.first), log_key(Index(keep.0 - 1))));
            self.log.drain(..(keep.0 - self.first.0) as usize);
            self.first = keep;
        }
        io.persist(ops);
    }

    /// The caller has replaced its state by the snapshot, in the records of
    /// @ops. The log starts again after it.
    pub fn installed(&mut self, i: Install, mut ops: Vec<RecordOp>, io: &mut Io) {
        self.log.clear();
        self.first = Index(i.index.0 + 1);
        self.snap = Snap { index: i.index, term: i.term, voters: i.voters };
        (self.commit, self.handed) = (i.index, i.index);
        self.read_voters();

        ops.push(RecordOp::DeleteRange(log_key(Index(0)), log_key(Index(u64::MAX))));
        ops.push(record::put(SNAP, &self.snap));
        let seq = io.persist(ops);
        self.durable = Index(0);
        self.pending.clear();
        self.pending.push_back((seq, i.index));

        if i.at == self.hard.term {
            self.send(io, i.from, Message::AppendReply { term: i.at, ok: true, index: i.index, round: i.round });
        }
    }
}

impl core::fmt::Debug for Raft {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        let role = match &self.role {
            Role::Follower         => "follower",
            Role::PreCandidate(_)  => "pre-candidate",
            Role::Candidate { .. } => "candidate",
            Role::Leader(_)        => "leader",
        };
        let (voted, leader) = (self.hard.voted_for.map(|n| n.0), self.leader.map(|n| n.0));
        let voters: Vec<_> = self.voters.iter().map(|n| n.0).collect();
        write!(f, "{} {role} term {} voted {voted:?} leader {leader:?}", self.cfg.id.0, self.hard.term.0)?;
        write!(f, " voters {voters:?} at {} log {}..{}", self.voters_at.0, self.first.0, self.last().0)?;
        write!(f, " commit {} applied {} durable {}", self.commit.0, self.snap.index.0, self.durable.0)
    }
}

impl Wire for Body {
    fn enc(&self, w: &mut Writer) {
        match self {
            Body::Noop => 1u8.enc(w),
            Body::Command(c) => {
                2u8.enc(w);
                c.enc(w);
            }
            Body::Voters(v) => {
                3u8.enc(w);
                v.enc(w);
            }
        }
    }

    fn dec(r: &mut Reader<'_>) -> wire::Result<Self> {
        match u8::dec(r)? {
            1 => Ok(Body::Noop),
            2 => Ok(Body::Command(Wire::dec(r)?)),
            3 => Ok(Body::Voters(Wire::dec(r)?)),
            _ => Err(DecodeError::Invalid("entry")),
        }
    }
}

wire_sum!(Message {
    PreVote      = 1 { term, last, last_term },
    PreVoteReply = 2 { term, granted },
    Vote         = 3 { term, last, last_term, asked },
    VoteReply    = 4 { term, granted },
    Append       = 5 { term, prev, prev_term, entries, commit, round },
    AppendReply  = 6 { term, ok, index, round },
    Snapshot     = 7 { term, index, snap_term, voters, data, round },
    Stale        = 8 { term },
    Stand        = 9 { term },
});

#[cfg(test)]
mod tests {
    use super::*;

    const SM: RecordKey = RecordKey::new(200, 0, 0);

    struct Node {
        raft:    Raft,
        io:      Io,
        records: BTreeMap<RecordKey, Vec<u8>>,
        applied: Vec<Bytes>,
    }

    /// A cluster whose messages arrive at once and whose disks are instant.
    struct Cluster {
        now:   Instant,
        nodes: BTreeMap<NodeId, Node>,
        /// Nodes that neither send nor receive.
        cut:   BTreeSet<NodeId>,
    }

    fn config(id: NodeId) -> Config {
        Config { id, election: Duration::from_millis(1000), heartbeat: Duration::from_millis(100), retain: 4, batch: 3 }
    }

    impl Node {
        fn new(id: NodeId, now: Instant, records: BTreeMap<RecordKey, Vec<u8>>) -> Node {
            let applied = records.get(&SM).map_or(Vec::new(), |v| record::get(v).unwrap());
            let raft = Raft::new(config(id), id.0 as u64, now, &records).unwrap();
            Node { raft, io: Io::default(), records, applied }
        }

        fn after(&mut self, now: Instant, out: Out) {
            for (i, e) in out.committed {
                if let Body::Command(c) = e.body {
                    self.applied.push(c);
                }
                self.raft.applied(i, vec![record::put(SM, &self.applied)], &mut self.io);
            }
            if let Some(install) = out.install {
                self.applied = wire::decode(&install.data.0, wire::VERSION).unwrap();
                self.raft.installed(install, vec![record::put(SM, &self.applied)], &mut self.io);
            }
            for to in out.want_snapshot {
                self.raft.send_snapshot(now, to, Bytes(wire::encode(&self.applied, wire::VERSION)), &mut self.io);
            }
        }

        fn flush(&mut self, now: Instant) {
            while !self.io.persist.is_empty() {
                for p in core::mem::take(&mut self.io.persist) {
                    record::apply(&mut self.records, &p.ops);
                    self.io.persisted(p.seq);
                    let mut out = Out::default();
                    self.raft.persisted(now, p.seq, &mut self.io, &mut out);
                    self.after(now, out);
                }
            }
        }
    }

    impl Cluster {
        fn new(n: u32) -> Cluster {
            let now = Instant::default();
            let nodes = (1..=n).map(NodeId).map(|id| {
                let mut records = BTreeMap::new();
                if id.0 == 1 {
                    record::apply(&mut records, &Raft::bootstrap(id));
                }
                (id, Node::new(id, now, records))
            }).collect();
            Cluster { now, nodes, cut: BTreeSet::new() }
        }

        /// Delivers what is waiting. False when nothing was.
        fn round(&mut self) -> bool {
            let mut mail = Vec::new();
            for (id, n) in &mut self.nodes {
                n.flush(self.now);
                mail.extend(n.io.send.drain(..).map(|(to, m)| (*id, to, m)));
            }
            let any = !mail.is_empty();
            for (from, to, m) in mail {
                if self.cut.contains(&from) || self.cut.contains(&to) {
                    continue;
                }
                let msg::Message::Raft(m) = m else { unreachable!("Raft sends its own") };
                let n = self.nodes.get_mut(&to).unwrap();
                let mut out = Out::default();
                n.raft.step(self.now, from, m, &mut n.io, &mut out);
                n.after(self.now, out);
            }
            any
        }

        fn settle(&mut self) {
            let mut rounds = 0;
            while self.round() {
                rounds += 1;
                assert!(rounds < 10_000, "the nodes come to no rest");
            }
        }

        fn pass(&mut self, millis: u64) {
            for _ in 0..millis / 50 {
                self.now = self.now + Duration::from_millis(50);
                for n in self.nodes.values_mut() {
                    let mut out = Out::default();
                    n.raft.tick(self.now, &mut n.io, &mut out);
                    n.after(self.now, out);
                }
                self.settle();
            }
        }

        fn leader(&self) -> NodeId {
            let mut leaders = self.nodes.values().filter(|n| n.raft.is_leader() && !self.cut.contains(&n.raft.id()));
            let l = leaders.next().expect("a leader").raft.id();
            assert!(leaders.next().is_none(), "two leaders that can be heard");
            l
        }

        fn propose(&mut self, c: &[u8]) {
            let (l, now) = (self.leader(), self.now);
            let n = self.nodes.get_mut(&l).unwrap();
            let mut out = Out::default();
            n.raft.propose(now, Bytes(c.to_vec()), &mut n.io, &mut out).unwrap();
            n.after(now, out);
            self.settle();
        }

        fn voters(&mut self, v: &[u32]) {
            let (l, now) = (self.leader(), self.now);
            let n = self.nodes.get_mut(&l).unwrap();
            let mut out = Out::default();
            let voters = v.iter().copied().map(NodeId).collect();
            n.raft.propose_voters(now, voters, &mut n.io, &mut out).expect("the moment for a change");
            n.after(now, out);
            self.settle();
        }

        fn learners(&mut self, v: &[u32]) {
            let (l, now) = (self.leader(), self.now);
            self.nodes.get_mut(&l).unwrap().raft.set_learners(now, v.iter().copied().map(NodeId).collect());
        }

        fn applied(&self, id: u32) -> Vec<Vec<u8>> {
            self.nodes[&NodeId(id)].applied.iter().map(|b| b.0.clone()).collect()
        }

        fn restart(&mut self, id: u32) {
            let n = self.nodes.remove(&NodeId(id)).unwrap();
            self.nodes.insert(NodeId(id), Node::new(NodeId(id), self.now, n.records));
        }
    }

    #[test]
    fn one_node_leads_and_commits() {
        let mut c = Cluster::new(1);
        c.pass(2000);
        assert_eq!(c.leader(), NodeId(1));
        c.propose(b"a");
        c.propose(b"b");
        assert_eq!(c.applied(1), [b"a", b"b"]);
        c.restart(1);
        assert_eq!(c.applied(1), [b"a", b"b"]);
        c.pass(2000);
        c.propose(b"c");
        assert_eq!(c.applied(1), [b"a", b"b", b"c"]);
    }

    #[test]
    fn a_lone_voter_leads_once_its_vote_is_durable() {
        let mut c = Cluster::new(1);
        let now = c.now + Duration::from_millis(2000);
        let n = c.nodes.get_mut(&NodeId(1)).unwrap();
        n.raft.tick(now, &mut n.io, &mut Out::default());
        assert!(!n.raft.is_leader());
        n.flush(now);
        assert!(n.raft.is_leader());
    }

    #[test]
    fn an_answer_to_an_earlier_term_answers_no_round() {
        let mut c = Cluster::new(2);
        c.pass(2000);
        c.learners(&[2]);
        c.pass(200);
        c.voters(&[1, 2]);
        c.pass(200);
        let (now, term) = (c.now, c.nodes[&NodeId(1)].raft.term());
        let rounds = c.nodes[&NodeId(1)].raft.rounds();

        // An append of the leader's earlier term, long on its way
        let old = Message::Append {
            term: Term(term.0 - 1), prev: Index(0), prev_term: Term(0),
            entries: Vec::new(), commit: Index(0), round: 99,
        };
        let n = c.nodes.get_mut(&NodeId(2)).unwrap();
        n.raft.step(now, NodeId(1), old, &mut n.io, &mut Out::default());
        assert_eq!(n.io.send, [(NodeId(1), msg::Message::Raft(Message::Stale { term }))]);
        c.settle();
        assert_eq!(c.nodes[&NodeId(1)].raft.rounds(), rounds);
        assert_eq!(c.leader(), NodeId(1));
    }

    fn node_with(id: u32, voters: &[u32], log: &[Entry]) -> Node {
        let snap = Snap { voters: voters.iter().copied().map(NodeId).collect(), ..Snap::default() };
        let mut ops = vec![record::put(SNAP, &snap)];
        ops.extend(log.iter().enumerate().map(|(i, e)| record::put(log_key(Index(i as u64 + 1)), e)));
        let mut records = BTreeMap::new();
        record::apply(&mut records, &ops);
        Node::new(NodeId(id), Instant::default(), records)
    }

    fn sent(n: &mut Node) -> Vec<(NodeId, Message)> {
        let raft = |m| match m {
            msg::Message::Raft(m) => m,
            other => unreachable!("Raft sends its own, and this is {other:?}"),
        };
        n.io.send.drain(..).map(|(to, m)| (to, raft(m))).collect()
    }

    /// The appends that @n has for @to, each as where it starts, how many
    /// entries it carries and the commit point.
    fn appends(n: &mut Node, to: u32) -> Vec<(u64, usize, u64)> {
        let append = |(peer, m)| match m {
            Message::Append { prev, entries, commit, .. } if peer == NodeId(to) => {
                Some((prev.0, entries.len(), commit.0))
            }
            _ => None,
        };
        sent(n).into_iter().filter_map(append).collect()
    }

    /// A node that stands in the term after its own, on the pre-votes of
    /// @pre, its vote for itself on disk.
    fn candidate(id: u32, voters: &[u32], log: &[Entry], pre: &[u32]) -> (Node, Instant, Term) {
        let mut n = node_with(id, voters, log);
        let now = Instant::default() + Duration::from_millis(3000);
        let term = Term(n.raft.term().0 + 1);
        let out = &mut Out::default();
        n.raft.tick(now, &mut n.io, out);
        for from in pre {
            n.raft.step(now, NodeId(*from), Message::PreVoteReply { term, granted: true }, &mut n.io, out);
        }
        n.flush(now);
        sent(&mut n);
        (n, now, term)
    }

    /// Node 1 of three voters, leading, its first entry on its own disk only.
    fn leads(log: &[Entry]) -> (Node, Instant, Term) {
        let (mut n, now, term) = candidate(1, &[1, 2, 3], log, &[2]);
        n.raft.step(now, NodeId(2), Message::VoteReply { term, granted: true }, &mut n.io, &mut Out::default());
        n.flush(now);
        sent(&mut n);
        (n, now, term)
    }

    #[test]
    fn a_vote_outlives_a_crash() {
        let now = Instant::default();
        let mut n = node_with(3, &[1, 2, 3], &[]);
        let ask = Message::Vote { term: Term(5), last: Index(0), last_term: Term(0), asked: false };
        n.raft.step(now, NodeId(1), ask.clone(), &mut n.io, &mut Out::default());
        assert_eq!(sent(&mut n), [], "a vote is given once it is durable");
        n.flush(now);
        assert_eq!(sent(&mut n), [(NodeId(1), Message::VoteReply { term: Term(5), granted: true })]);

        let mut n = Node::new(NodeId(3), now, n.records);
        assert_eq!(n.raft.term(), Term(5));
        n.raft.step(now, NodeId(2), ask.clone(), &mut n.io, &mut Out::default());
        n.raft.step(now, NodeId(1), ask, &mut n.io, &mut Out::default());
        n.flush(now);
        assert_eq!(sent(&mut n), [
            (NodeId(2), Message::VoteReply { term: Term(5), granted: false }),
            (NodeId(1), Message::VoteReply { term: Term(5), granted: true }),
        ]);
    }

    #[test]
    fn a_vote_goes_to_no_shorter_log() {
        let now = Instant::default();
        let e = |t| Entry { term: Term(t), body: Body::Noop };
        let mut n = node_with(3, &[1, 2, 3], &[e(1), e(2)]);
        let asks = [
            (Index(5), Term(1), false), (Index(1), Term(2), false),
            (Index(2), Term(2), true), (Index(1), Term(3), true),
        ];
        for (term, (last, last_term, granted)) in (5..).map(Term).zip(asks) {
            n.raft.step(now, NodeId(1), Message::PreVote { term, last, last_term }, &mut n.io, &mut Out::default());
            let reply = sent(&mut n);
            assert!(matches!(reply[..], [(_, Message::PreVoteReply { granted: g, .. })] if g == granted), "{reply:?}");

            let vote = Message::Vote { term, last, last_term, asked: false };
            n.raft.step(now, NodeId(1), vote, &mut n.io, &mut Out::default());
            n.flush(now);
            assert_eq!(sent(&mut n), [(NodeId(1), Message::VoteReply { term, granted })]);
        }
    }

    #[test]
    fn a_follower_commits_no_further_than_the_leader_vouched() {
        let e = |t| Entry { term: Term(t), body: Body::Noop };
        let mut n = node_with(2, &[1, 2], &[e(1), e(1), e(1), e(1), e(1), e(1)]);
        // What the node holds after the third entry may be another leader's
        let m = Message::Append {
            term: Term(2), prev: Index(2), prev_term: Term(1), entries: vec![e(1)], commit: Index(6), round: 1,
        };
        n.raft.step(Instant::default(), NodeId(1), m, &mut n.io, &mut Out::default());
        assert_eq!(n.raft.commit(), Index(3));
    }

    #[test]
    fn a_node_that_hears_its_leader_gives_no_vote() {
        let mut c = Cluster::new(2);
        c.pass(2000);
        c.learners(&[2]);
        c.pass(200);
        c.voters(&[1, 2]);
        c.pass(200);
        let (now, term) = (c.now, c.nodes[&NodeId(2)].raft.term());
        let n = c.nodes.get_mut(&NodeId(2)).unwrap();
        let (next, last) = (Term(term.0 + 1), n.raft.last());
        let out = &mut Out::default();
        n.raft.step(now, NodeId(3), Message::PreVote { term: next, last, last_term: term }, &mut n.io, out);
        n.raft.step(now, NodeId(3), Message::Vote { term: next, last, last_term: term, asked: false }, &mut n.io, out);
        n.flush(now);
        assert_eq!(sent(n), [(NodeId(3), Message::PreVoteReply { term, granted: false })]);
        assert_eq!(n.raft.term(), term);

        // Its leader asked for this one
        n.raft.step(now, NodeId(3), Message::Vote { term: next, last, last_term: term, asked: true }, &mut n.io, out);
        n.flush(now);
        assert_eq!(sent(n), [(NodeId(3), Message::VoteReply { term: next, granted: true })]);
    }

    #[test]
    fn a_leader_counts_its_own_log_once_it_is_durable() {
        let e = |t| Entry { term: Term(t), body: Body::Noop };
        let mut n = node_with(1, &[1, 2, 3], &[e(1), e(1), e(1), e(1), e(1), e(1)]);
        let mut now = Instant::default();
        let out = &mut Out::default();

        // A leader of term 2 replaces the tail, which was durable
        let m = Message::Append {
            term: Term(2), prev: Index(3), prev_term: Term(1), entries: vec![e(2)], commit: Index(0), round: 1,
        };
        n.raft.step(now, NodeId(2), m, &mut n.io, out);
        n.flush(now);
        assert_eq!(n.raft.last(), Index(4));

        // The node comes to lead term 3
        now = now + Duration::from_millis(3000);
        n.raft.tick(now, &mut n.io, out);
        n.raft.step(now, NodeId(2), Message::PreVoteReply { term: Term(3), granted: true }, &mut n.io, out);
        n.flush(now);
        n.raft.step(now, NodeId(2), Message::VoteReply { term: Term(3), granted: true }, &mut n.io, out);
        let (round, _) = n.raft.rounds().expect("it leads");

        // Its first entry is on a peer, and not yet on its own disk
        let ack = Message::AppendReply { term: Term(3), ok: true, index: Index(5), round };
        n.raft.step(now, NodeId(2), ack, &mut n.io, out);
        assert_eq!(n.raft.commit(), Index(0));
        n.flush(now);
        assert_eq!(n.raft.commit(), Index(5));
    }

    #[test]
    fn a_snapshot_the_log_holds_is_not_installed() {
        let e = |t| Entry { term: Term(t), body: Body::Noop };
        let mut n = node_with(2, &[1, 2], &[e(1), e(1), e(1), e(1), e(1), e(1)]);
        let now = Instant::default();
        let m = Message::Snapshot {
            term: Term(2), index: Index(3), snap_term: Term(1), voters: BTreeSet::from([NodeId(1), NodeId(2)]),
            data: Bytes(Vec::new()), round: 7,
        };
        let mut out = Out::default();
        n.raft.step(now, NodeId(1), m, &mut n.io, &mut out);
        // Installed, it would cost the node the entries after the third,
        // which the leader may count on it for
        assert!(out.install.is_none());
        assert_eq!((out.committed.len(), n.raft.last()), (3, Index(6)));
        n.flush(now);
        let ack = Message::AppendReply { term: Term(2), ok: true, index: Index(3), round: 7 };
        assert_eq!(sent(&mut n), [(NodeId(1), ack)]);
    }

    /// The figure 8 of the Raft paper, up to where it would go wrong: a
    /// leader holds entries of the term before, which a quorum then holds
    /// too, and has no entry of its own on a quorum yet.
    #[test]
    fn a_leader_commits_what_it_inherited_with_an_entry_of_its_own() {
        let mut c = Cluster::new(3);
        c.pass(2000);
        c.learners(&[2, 3]);
        c.pass(200);
        c.voters(&[1, 2]);
        c.voters(&[1, 2, 3]);
        c.pass(200);
        c.cut.extend([NodeId(2), NodeId(3)]);
        for cmd in [b"a", b"b", b"c"] {
            c.propose(cmd);
        }
        let inherited = c.nodes[&NodeId(1)].raft.last();
        let before = Index(inherited.0 - 3);
        assert_eq!(c.nodes[&NodeId(1)].raft.commit(), before);

        // Everyone starts again, and 1 is first to stand
        c.cut.clear();
        for id in 1..=3 {
            c.restart(id);
        }
        c.now = c.now + Duration::from_millis(2000);
        let now = c.now;
        let n = c.nodes.get_mut(&NodeId(1)).unwrap();
        n.raft.tick(now, &mut n.io, &mut Out::default());
        while c.nodes[&NodeId(1)].raft.peer(NodeId(2)).is_none_or(|(matched, _)| matched < inherited) {
            assert!(c.round(), "1 leads, and its peers come to hold what it inherited");
        }
        let n = c.nodes.get_mut(&NodeId(1)).unwrap();
        assert_eq!(n.raft.peer(NodeId(3)).map(|p| p.0), Some(inherited));
        assert_eq!(n.raft.commit(), before);
        let fewer = BTreeSet::from([NodeId(1), NodeId(2)]);
        assert_eq!(n.raft.propose_voters(now, fewer, &mut n.io, &mut Out::default()), None);

        c.settle();
        let n = c.nodes.get_mut(&NodeId(1)).unwrap();
        assert_eq!(n.raft.commit(), Index(inherited.0 + 1));
        assert_eq!(c.applied(2), [b"a", b"b", b"c"]);
    }

    #[test]
    fn the_voters_change_by_one_node() {
        let mut c = Cluster::new(3);
        c.pass(2000);
        let now = c.now;
        let n = c.nodes.get_mut(&NodeId(1)).unwrap();
        for refused in [&[][..], &[1], &[2], &[1, 2, 3], &[2, 3]] {
            let voters = refused.iter().copied().map(NodeId).collect();
            assert_eq!(n.raft.propose_voters(now, voters, &mut n.io, &mut Out::default()), None, "{refused:?}");
        }
        let one_more = BTreeSet::from([NodeId(1), NodeId(2)]);
        assert!(n.raft.propose_voters(now, one_more, &mut n.io, &mut Out::default()).is_some());
    }

    #[test]
    fn a_node_that_has_not_joined_waits() {
        let mut c = Cluster::new(2);
        c.pass(5000);
        assert_eq!(c.leader(), NodeId(1));
        assert_eq!(c.nodes[&NodeId(2)].raft.term(), Term(0));
        assert_eq!(c.nodes[&NodeId(2)].raft.deadline(), None);
    }

    #[test]
    fn grows_to_three_and_survives_its_leader() {
        let mut c = Cluster::new(3);
        c.pass(2000);
        c.propose(b"a");
        c.learners(&[2, 3]);
        c.pass(200);
        assert_eq!(c.applied(2), [b"a"]);
        c.voters(&[1, 2]);
        c.voters(&[1, 2, 3]);
        c.propose(b"b");
        assert_eq!(c.applied(3), [b"a", b"b"]);

        c.cut.insert(NodeId(1));
        c.pass(4000);
        let l = c.leader();
        assert_ne!(l, NodeId(1));
        // Nobody answers the old leader: it has stepped down
        assert!(!c.nodes[&NodeId(1)].raft.is_leader());
        c.propose(b"c");
        c.cut.clear();
        c.pass(1000);
        assert_eq!(c.leader(), l);
        for id in 1..=3 {
            assert_eq!(c.applied(id), [b"a", b"b", b"c"]);
        }
    }

    #[test]
    fn no_second_change_before_the_first_commits() {
        let mut c = Cluster::new(3);
        c.pass(2000);
        c.learners(&[2, 3]);
        c.pass(200);
        c.cut.insert(NodeId(2));
        let now = c.now;
        let n = c.nodes.get_mut(&NodeId(1)).unwrap();
        let mut out = Out::default();
        let two = BTreeSet::from([NodeId(1), NodeId(2)]);
        assert!(n.raft.propose_voters(now, two.clone(), &mut n.io, &mut out).is_some());
        // more than one node at a time
        let three = BTreeSet::from([NodeId(1), NodeId(2), NodeId(3)]);
        assert!(n.raft.propose_voters(now, three, &mut n.io, &mut out).is_none());
        c.settle();
        // 2 does not answer, so the change cannot commit, nor can anything
        // else: the price of two voters
        let n = c.nodes.get_mut(&NodeId(1)).unwrap();
        assert!(!n.raft.voters_settled());
        assert!(n.raft.propose_voters(now, BTreeSet::from([NodeId(1)]), &mut n.io, &mut out).is_none());
        c.cut.clear();
        c.pass(300);
        assert!(c.nodes[&NodeId(1)].raft.voters_settled());
        assert_eq!(*c.nodes[&NodeId(2)].raft.voters(), two);
    }

    #[test]
    fn a_leader_removes_itself() {
        let mut c = Cluster::new(2);
        c.pass(2000);
        c.learners(&[2]);
        c.pass(200);
        c.voters(&[1, 2]);
        c.propose(b"a");
        c.voters(&[2]);
        assert!(!c.nodes[&NodeId(1)].raft.is_leader());
        c.pass(4000);
        assert_eq!(c.leader(), NodeId(2));
        c.learners(&[1]);
        c.propose(b"b");
        c.pass(200);
        assert_eq!(c.applied(1), [b"a", b"b"]);
        assert_eq!(c.nodes[&NodeId(1)].raft.deadline(), None);
    }

    #[test]
    fn a_leader_that_removed_itself_and_crashed_still_commits_it() {
        let mut c = Cluster::new(2);
        c.pass(2000);
        c.learners(&[2]);
        c.pass(200);
        c.voters(&[1, 2]);
        c.cut.insert(NodeId(2));
        let now = c.now;
        let n = c.nodes.get_mut(&NodeId(1)).unwrap();
        let mut out = Out::default();
        n.raft.propose_voters(now, BTreeSet::from([NodeId(2)]), &mut n.io, &mut out).unwrap();
        c.settle();
        c.restart(1);
        c.cut.clear();
        // 2 still counts 1, and 1 will not vote for a shorter log: only 1 can
        // bring the change to 2
        c.pass(8000);
        assert_eq!(c.leader(), NodeId(2));
        assert_eq!(*c.nodes[&NodeId(1)].raft.voters(), BTreeSet::from([NodeId(2)]));
        assert!(c.nodes[&NodeId(1)].raft.voters_settled());
    }

    /// Three voters, the first of them leading, and a learner.
    fn three() -> Cluster {
        let mut c = Cluster::new(4);
        c.pass(2000);
        c.learners(&[2, 3, 4]);
        c.pass(200);
        c.voters(&[1, 2]);
        c.voters(&[1, 2, 3]);
        c.pass(200);
        c
    }

    fn hand_over(c: &mut Cluster) -> bool {
        let (l, now) = (c.leader(), c.now);
        let n = c.nodes.get_mut(&l).unwrap();
        n.raft.hand_over(now, &mut n.io)
    }

    #[test]
    fn a_leader_hands_the_lead_to_a_voter_that_holds_its_log() {
        let mut c = three();
        c.propose(b"a");
        let (now, term) = (c.now, c.nodes[&NodeId(1)].raft.term());
        assert!(hand_over(&mut c));
        c.settle();
        // Nobody has waited for an election
        let heir = c.leader();
        assert_ne!(heir, NodeId(1));
        assert_eq!((c.now, c.nodes[&heir].raft.term()), (now, Term(term.0 + 1)));
        c.learners(&[4]);
        c.propose(b"b");
        c.pass(200);
        for id in 1..=4 {
            assert_eq!(c.applied(id), [b"a", b"b"]);
        }
    }

    #[test]
    fn the_lead_goes_to_the_voter_that_answered_last() {
        let mut c = three();
        c.cut.insert(NodeId(3));
        c.pass(200);
        c.cut.clear();
        assert!(hand_over(&mut c));
        c.settle();
        assert_eq!(c.leader(), NodeId(2));
    }

    #[test]
    fn the_lead_goes_to_none_but_a_voter_that_holds_the_log() {
        let mut c = three();
        // The last entry is with the learner alone, which has no vote
        c.cut.extend([NodeId(2), NodeId(3)]);
        c.propose(b"a");
        c.cut.clear();
        assert!(!hand_over(&mut c));
        assert!(!c.nodes[&NodeId(1)].raft.hands_over());

        c.pass(200);
        assert!(hand_over(&mut c));
        c.settle();
        assert_ne!(c.leader(), NodeId(1));
        let now = c.now;
        let n = c.nodes.get_mut(&NodeId(1)).unwrap();
        assert!(!n.raft.hand_over(now, &mut n.io), "it leads no more");
    }

    #[test]
    fn a_node_stands_when_its_leader_asks_it_to() {
        let now = Instant::default();
        let heartbeat = Message::Append {
            term: Term(5), prev: Index(0), prev_term: Term(0), entries: Vec::new(), commit: Index(0), round: 1,
        };
        // Node 2, which follows node 1 in term 5
        let asked = |from: u32, term: u64, voters: &[u32]| {
            let mut n = node_with(2, voters, &[]);
            let out = &mut Out::default();
            n.raft.step(now, NodeId(1), heartbeat.clone(), &mut n.io, out);
            n.flush(now);
            sent(&mut n);
            n.raft.step(now, NodeId(from), Message::Stand { term: Term(term) }, &mut n.io, out);
            n.flush(now);
            sent(&mut n)
        };
        // At once, with no pre-vote
        let vote = Message::Vote { term: Term(6), last: Index(0), last_term: Term(0), asked: true };
        assert_eq!(asked(1, 5, &[1, 2, 3]), [(NodeId(1), vote.clone()), (NodeId(3), vote)]);
        assert_eq!(asked(3, 5, &[1, 2, 3]), [], "node 3 is not its leader");
        assert_eq!(asked(1, 4, &[1, 2, 3]), [], "the leader of an earlier term");
        assert_eq!(asked(1, 6, &[1, 2, 3]), [], "a term that it has not heard of");
        assert_eq!(asked(1, 5, &[1, 3]), [], "it has no vote");
    }

    #[test]
    fn a_leader_proposes_nothing_while_it_hands_the_lead_over() {
        let mut c = three();
        // The voter that is asked does not hear of it
        c.cut.extend([NodeId(2), NodeId(3)]);
        assert!(hand_over(&mut c));
        c.settle();
        c.cut.clear();
        let tries = |c: &mut Cluster| {
            let now = c.now;
            let n = c.nodes.get_mut(&NodeId(1)).unwrap();
            let (out, voters) = (&mut Out::default(), BTreeSet::from([NodeId(1), NodeId(2)]));
            let entry = n.raft.propose(now, Bytes(vec![1]), &mut n.io, out).is_some();
            let change = n.raft.propose_voters(now, voters, &mut n.io, out).is_some();
            (entry, change, n.raft.hand_over(now, &mut n.io))
        };
        c.pass(950);
        assert!(c.nodes[&NodeId(1)].raft.hands_over());
        assert_eq!(tries(&mut c), (false, false, false));

        // An election timeout after it asked, it goes on
        c.pass(50);
        assert!(!c.nodes[&NodeId(1)].raft.hands_over());
        c.propose(b"a");
        c.voters(&[1, 2]);
        assert_eq!(c.leader(), NodeId(1));
        assert_eq!(c.applied(2), [b"a"]);
    }

    #[test]
    fn a_node_far_behind_gets_the_snapshot() {
        let mut c = Cluster::new(2);
        c.pass(2000);
        for i in 0..20u8 {
            c.propose(&[i]);
        }
        assert!(c.nodes[&NodeId(1)].raft.first() > Index(10));
        c.learners(&[2]);
        c.pass(300);
        assert_eq!(c.applied(2), c.applied(1));
        c.propose(b"z");
        c.pass(200);
        assert_eq!(c.applied(2), c.applied(1));
        c.restart(2);
        assert_eq!(c.applied(2), c.applied(1));
    }

    #[test]
    fn a_divergent_tail_is_dropped() {
        let mut c = Cluster::new(3);
        c.pass(2000);
        c.learners(&[2, 3]);
        c.pass(200);
        c.voters(&[1, 2]);
        c.voters(&[1, 2, 3]);
        let old = c.leader();
        c.cut.insert(old);
        // entries that reach nobody
        let now = c.now;
        let n = c.nodes.get_mut(&old).unwrap();
        let mut out = Out::default();
        n.raft.propose(now, Bytes(b"lost".to_vec()), &mut n.io, &mut out).unwrap();
        c.settle();
        c.pass(4000);
        c.propose(b"kept");
        c.cut.clear();
        c.pass(1000);
        for id in 1..=3 {
            assert_eq!(c.applied(id), [b"kept"]);
        }
    }

    #[test]
    fn an_election_waits_for_one_timeout_and_less_than_two() {
        let mut records = BTreeMap::new();
        record::apply(&mut records, &Raft::bootstrap(NodeId(1)));
        for seed in 0..100 {
            let raft = Raft::new(config(NodeId(1)), seed, Instant::default(), &records).unwrap();
            let wait = raft.deadline().expect("an election to wait for") - Instant::default();
            assert!((1000..2000).contains(&(wait.nanos() / 1_000_000)), "seed {seed} waits {wait:?}");
        }
    }

    #[test]
    fn a_pre_vote_is_for_a_later_term() {
        let now = Instant::default();
        let mut n = node_with(3, &[1, 2, 3], &[]);
        let out = &mut Out::default();
        let (term, last, last_term) = (Term(5), Index(0), Term(0));
        n.raft.step(now, NodeId(1), Message::Vote { term, last, last_term, asked: false }, &mut n.io, out);
        n.flush(now);
        sent(&mut n);
        // Node 2 has not heard of term 5, and asks before it takes it
        n.raft.step(now, NodeId(2), Message::PreVote { term, last, last_term }, &mut n.io, out);
        assert_eq!(sent(&mut n), [(NodeId(2), Message::PreVoteReply { term: Term(5), granted: false })]);
    }

    #[test]
    fn a_node_that_stands_by_itself_does_not_say_that_it_was_asked() {
        let mut n = node_with(1, &[1, 2, 3], &[]);
        let now = Instant::default() + Duration::from_millis(3000);
        let out = &mut Out::default();
        n.raft.tick(now, &mut n.io, out);
        n.raft.step(now, NodeId(2), Message::PreVoteReply { term: Term(1), granted: true }, &mut n.io, out);
        n.flush(now);
        let vote = Message::Vote { term: Term(1), last: Index(0), last_term: Term(0), asked: false };
        assert_eq!(sent(&mut n)[2..], [(NodeId(2), vote.clone()), (NodeId(3), vote)]);
    }

    #[test]
    fn a_refused_pre_vote_tells_of_a_later_term() {
        let now = Instant::default();
        let mut n = node_with(1, &[1, 2, 3], &[]);
        let refusal = Message::PreVoteReply { term: Term(7), granted: false };
        n.raft.step(now, NodeId(2), refusal, &mut n.io, &mut Out::default());
        assert_eq!(n.raft.term(), Term(7));
        n.flush(now);
        assert_eq!(Node::new(NodeId(1), now, n.records).raft.term(), Term(7));

        // One that names the leader's own term is no reason to stop leading
        let (mut n, now, term) = leads(&[]);
        n.raft.step(now, NodeId(3), Message::PreVoteReply { term, granted: false }, &mut n.io, &mut Out::default());
        assert!(n.raft.is_leader());
    }

    #[test]
    fn a_leader_silent_for_an_election_timeout_is_gone() {
        let mut n = node_with(3, &[1, 2, 3], &[]);
        let heard = Instant::default();
        let out = &mut Out::default();
        let heartbeat = Message::Append {
            term: Term(5), prev: Index(0), prev_term: Term(0), entries: Vec::new(), commit: Index(0), round: 1,
        };
        n.raft.step(heard, NodeId(2), heartbeat, &mut n.io, out);
        n.flush(heard);
        sent(&mut n);

        let ask = Message::PreVote { term: Term(6), last: Index(0), last_term: Term(0) };
        n.raft.step(heard + Duration::from_millis(999), NodeId(1), ask.clone(), &mut n.io, out);
        n.raft.step(heard + Duration::from_millis(1000), NodeId(1), ask, &mut n.io, out);
        assert_eq!(sent(&mut n), [
            (NodeId(1), Message::PreVoteReply { term: Term(5), granted: false }),
            (NodeId(1), Message::PreVoteReply { term: Term(6), granted: true }),
        ]);
    }

    #[test]
    fn a_vote_stands_when_the_leader_of_its_term_is_heard() {
        let mut now = Instant::default();
        let mut n = node_with(3, &[1, 2, 3, 4, 5], &[]);
        let out = &mut Out::default();
        let ask = Message::Vote { term: Term(5), last: Index(0), last_term: Term(0), asked: false };
        n.raft.step(now, NodeId(1), ask.clone(), &mut n.io, out);
        // Node 2 won the term without this node
        let heartbeat = Message::Append {
            term: Term(5), prev: Index(0), prev_term: Term(0), entries: Vec::new(), commit: Index(0), round: 1,
        };
        n.raft.step(now, NodeId(2), heartbeat, &mut n.io, out);
        n.flush(now);
        sent(&mut n);

        now = now + Duration::from_millis(5000);
        n.raft.step(now, NodeId(4), ask, &mut n.io, out);
        n.flush(now);
        assert_eq!(sent(&mut n), [(NodeId(4), Message::VoteReply { term: Term(5), granted: false })]);
    }

    #[test]
    fn a_refusal_uses_no_vote() {
        let now = Instant::default();
        let e = |t| Entry { term: Term(t), body: Body::Noop };
        let mut n = node_with(3, &[1, 2, 3], &[e(1), e(2)]);
        let out = &mut Out::default();
        let ask = |last, last_term| {
            Message::Vote { term: Term(5), last: Index(last), last_term: Term(last_term), asked: false }
        };
        n.raft.step(now, NodeId(1), ask(1, 1), &mut n.io, out);
        n.raft.step(now, NodeId(2), ask(2, 2), &mut n.io, out);
        n.flush(now);
        assert_eq!(sent(&mut n), [
            (NodeId(1), Message::VoteReply { term: Term(5), granted: false }),
            (NodeId(2), Message::VoteReply { term: Term(5), granted: true }),
        ]);
    }

    #[test]
    fn a_rival_of_its_term_ends_no_candidacy() {
        let (mut n, now, term) = candidate(1, &[1, 2, 3], &[], &[2]);
        let out = &mut Out::default();
        let rival = Message::Vote { term, last: Index(0), last_term: Term(0), asked: false };
        n.raft.step(now, NodeId(3), rival, &mut n.io, out);
        n.flush(now);
        assert_eq!(sent(&mut n), [(NodeId(3), Message::VoteReply { term, granted: false })]);
        n.raft.step(now, NodeId(2), Message::VoteReply { term, granted: true }, &mut n.io, out);
        assert!(n.raft.is_leader());
    }

    #[test]
    fn a_vote_counts_when_a_voter_grants_it_for_this_term() {
        let (mut n, now, term) = candidate(1, &[1, 2, 3], &[], &[2]);
        let out = &mut Out::default();
        let replies = [
            (2, Message::VoteReply { term, granted: false }),
            (9, Message::VoteReply { term, granted: true }),
            (3, Message::VoteReply { term: Term(term.0 - 1), granted: true }),
        ];
        for (from, m) in replies {
            n.raft.step(now, NodeId(from), m, &mut n.io, out);
            assert!(!n.raft.is_leader(), "it leads by the reply of node {from}");
        }
        n.raft.step(now, NodeId(3), Message::VoteReply { term, granted: true }, &mut n.io, out);
        assert!(n.raft.is_leader());
    }

    #[test]
    fn a_candidate_leads_with_the_votes_of_a_quorum() {
        let (mut n, now, term) = candidate(1, &[1, 2, 3, 4, 5], &[], &[2, 3]);
        let out = &mut Out::default();
        n.raft.step(now, NodeId(2), Message::VoteReply { term, granted: true }, &mut n.io, out);
        assert!(!n.raft.is_leader());
        n.raft.step(now, NodeId(3), Message::VoteReply { term, granted: true }, &mut n.io, out);
        assert!(n.raft.is_leader());
    }

    #[test]
    fn a_node_that_is_no_voter_has_no_vote_of_its_own() {
        let leaving = Entry { term: Term(1), body: Body::Voters(BTreeSet::from([NodeId(2), NodeId(3), NodeId(4)])) };
        let (mut n, now, term) = candidate(1, &[1, 2, 3, 4], &[leaving], &[2, 3]);
        let out = &mut Out::default();
        n.raft.step(now, NodeId(2), Message::VoteReply { term, granted: true }, &mut n.io, out);
        assert!(!n.raft.is_leader());
        n.raft.step(now, NodeId(3), Message::VoteReply { term, granted: true }, &mut n.io, out);
        assert!(n.raft.is_leader());
    }

    #[test]
    fn a_candidate_follows_a_later_term() {
        let (mut n, now, term) = candidate(1, &[1, 2, 3], &[], &[2]);
        let later = Term(term.0 + 3);
        let out = &mut Out::default();
        n.raft.step(now, NodeId(2), Message::VoteReply { term: later, granted: false }, &mut n.io, out);
        assert_eq!(n.raft.term(), later);
        n.raft.step(now, NodeId(3), Message::VoteReply { term, granted: true }, &mut n.io, out);
        assert!(!n.raft.is_leader());
    }

    #[test]
    fn a_leader_follows_a_later_term_and_no_earlier() {
        let later = |term: Term| Term(term.0 + 1);
        let told: [fn(Term) -> Message; 2] = [
            |term| Message::AppendReply { term, ok: false, index: Index(0), round: 0 },
            |term| Message::Stale { term },
        ];
        for tell in told {
            let (mut n, now, term) = leads(&[]);
            let out = &mut Out::default();
            n.raft.step(now, NodeId(2), Message::Stale { term: Term(term.0 - 1) }, &mut n.io, out);
            assert!(n.raft.is_leader());
            n.raft.step(now, NodeId(2), tell(later(term)), &mut n.io, out);
            assert!(!n.raft.is_leader());
            assert_eq!(n.raft.term(), later(term));
        }
    }

    #[test]
    fn an_answer_of_another_term_counts_for_nothing() {
        let (mut n, now, term) = leads(&[]);
        let (round, confirmed) = n.raft.rounds().expect("it leads");
        let out = &mut Out::default();
        let earlier = Message::AppendReply { term: Term(term.0 - 1), ok: true, index: Index(1), round };
        n.raft.step(now, NodeId(2), earlier, &mut n.io, out);
        assert_eq!((n.raft.commit(), n.raft.rounds()), (Index(0), Some((round, confirmed))));
        n.raft.step(now, NodeId(2), Message::AppendReply { term, ok: true, index: Index(1), round }, &mut n.io, out);
        assert_eq!((n.raft.commit(), n.raft.rounds()), (Index(1), Some((round, round))));
    }

    #[test]
    fn a_follower_keeps_a_tail_that_does_not_conflict() {
        let e = |t| Entry { term: Term(t), body: Body::Noop };
        let mut n = node_with(2, &[1, 2], &[e(1), e(1), e(1), e(1)]);
        // An append that was long on its way: the node has had it, and more
        let m = Message::Append {
            term: Term(1), prev: Index(1), prev_term: Term(1), entries: vec![e(1)], commit: Index(0), round: 1,
        };
        n.raft.step(Instant::default(), NodeId(1), m, &mut n.io, &mut Out::default());
        assert_eq!(n.raft.last(), Index(4));
    }

    #[test]
    fn a_follower_takes_no_entry_after_one_it_does_not_hold() {
        let e = |t| Entry { term: Term(t), body: Body::Noop };
        let mut n = node_with(2, &[1, 2], &[e(1), e(1)]);
        let now = Instant::default();
        // The leader's second entry is of term 2
        let m = Message::Append {
            term: Term(3), prev: Index(2), prev_term: Term(2), entries: vec![e(3)], commit: Index(0), round: 4,
        };
        n.raft.step(now, NodeId(1), m, &mut n.io, &mut Out::default());
        n.flush(now);
        let refusal = Message::AppendReply { term: Term(3), ok: false, index: Index(1), round: 4 };
        assert_eq!(sent(&mut n), [(NodeId(1), refusal)]);
        assert_eq!(n.raft.last(), Index(2));
    }

    #[test]
    fn a_refusal_steps_a_peer_back() {
        let e = |t| Entry { term: Term(t), body: Body::Noop };
        let (mut n, now, term) = leads(&[e(1), e(1), e(1), e(1), e(1), e(1)]);
        let out = &mut Out::default();
        let mut next = |ok, index| {
            let reply = Message::AppendReply { term, ok, index: Index(index), round: 1 };
            n.raft.step(now, NodeId(2), reply, &mut n.io, out);
            let to_peer = |(to, m)| match m {
                Message::Append { prev, entries, .. } if to == NodeId(2) && !entries.is_empty() => Some(prev.0 + 1),
                _ => None,
            };
            sent(&mut n).into_iter().find_map(to_peer)
        };
        // To where the peer says to try, and no further on,
        assert_eq!(next(false, 4), Some(5));
        assert_eq!(next(false, 6), Some(5));
        // and not to below what the peer is known to hold
        assert_eq!(next(true, 4), None);
        assert_eq!(next(false, 0), Some(5));
    }

    #[test]
    fn an_entry_goes_to_a_peer_once() {
        let (mut n, now, term) = leads(&[]);
        let out = &mut Out::default();
        // The leader's first entry is on its way. What is proposed meanwhile
        // waits for the answer,
        for c in [b"a", b"b", b"c", b"d", b"e"] {
            n.raft.propose(now, Bytes(c.to_vec()), &mut n.io, out);
            n.flush(now);
        }
        assert_eq!(appends(&mut n, 2), []);
        // and then goes in one append, as far as an append takes
        let ack = |index| Message::AppendReply { term, ok: true, index: Index(index), round: 1 };
        n.raft.step(now, NodeId(2), ack(1), &mut n.io, out);
        assert_eq!(appends(&mut n, 2), [(1, 3, 1)]);
        // An answer that comes twice sends nothing
        n.raft.step(now, NodeId(2), ack(1), &mut n.io, out);
        assert_eq!(appends(&mut n, 2), []);
        n.raft.step(now, NodeId(2), ack(4), &mut n.io, out);
        assert_eq!(appends(&mut n, 2), [(4, 2, 4)]);
        // An append that takes no entry leaves none on its way: the next
        // entry does not wait for its answer
        n.raft.step(now, NodeId(2), ack(6), &mut n.io, out);
        assert_eq!(appends(&mut n, 2), [(6, 0, 6)]);
        n.raft.propose(now, Bytes(b"f".to_vec()), &mut n.io, out);
        n.flush(now);
        assert_eq!(appends(&mut n, 2), [(6, 1, 6)]);
    }

    #[test]
    fn a_commit_is_told_to_a_peer_that_has_yet_to_answer() {
        let (mut n, now, term) = leads(&[]);
        let ack = Message::AppendReply { term, ok: true, index: Index(1), round: 1 };
        n.raft.step(now, NodeId(2), ack, &mut n.io, &mut Out::default());
        // After the entry that is on its way to it, and without it
        assert_eq!(appends(&mut n, 3), [(1, 0, 1)]);
    }

    #[test]
    fn what_a_peer_does_not_hold_is_sent_again() {
        let (mut n, now, term) = leads(&[]);
        let out = &mut Out::default();
        // A round asks after what is on its way
        n.raft.tick(now + Duration::from_millis(100), &mut n.io, out);
        assert_eq!(appends(&mut n, 2), [(1, 0, 0)]);
        let nothing = |round| Message::AppendReply { term, ok: false, index: Index(0), round };
        n.raft.step(now, NodeId(2), nothing(2), &mut n.io, out);
        assert_eq!(appends(&mut n, 2), [(0, 1, 0)]);
        // Once: what it said to the round before comes late, and is not
        // about these
        n.raft.step(now, NodeId(2), nothing(1), &mut n.io, out);
        assert_eq!(appends(&mut n, 2), []);
    }

    #[test]
    fn a_snapshot_is_offered_again_after_an_election_timeout() {
        let mut c = Cluster::new(1);
        c.pass(2000);
        for i in 0..10 {
            c.propose(&[i]);
        }
        c.cut.insert(NodeId(3));
        c.learners(&[3]);
        let (start, term) = (c.now, c.nodes[&NodeId(1)].raft.term());
        let n = c.nodes.get_mut(&NodeId(1)).unwrap();
        assert!(n.raft.first() > Index(1));

        // The learner holds nothing, and the log no longer starts there
        let nothing = Message::AppendReply { term, ok: false, index: Index(0), round: 0 };
        n.raft.step(start, NodeId(3), nothing, &mut n.io, &mut Out::default());
        let mut wanted = Vec::new();
        for millis in (100..=1200).step_by(100) {
            let now = start + Duration::from_millis(millis);
            let mut out = Out::default();
            n.raft.tick(now, &mut n.io, &mut out);
            wanted.extend(out.want_snapshot.iter().map(|_| millis));
            n.after(now, out);
        }
        assert_eq!(wanted, [100, 1100]);
    }

    #[test]
    fn a_snapshot_is_acknowledged_once_it_is_installed() {
        let mut n = node_with(2, &[1, 2], &[]);
        let now = Instant::default();
        let m = Message::Snapshot {
            term: Term(2), index: Index(9), snap_term: Term(1), voters: BTreeSet::from([NodeId(1), NodeId(2)]),
            data: Bytes(wire::encode(&Vec::<Bytes>::new(), wire::VERSION)), round: 7,
        };
        let mut out = Out::default();
        n.raft.step(now, NodeId(1), m, &mut n.io, &mut out);
        n.after(now, out);
        n.flush(now);
        let ack = Message::AppendReply { term: Term(2), ok: true, index: Index(9), round: 7 };
        assert_eq!(sent(&mut n), [(NodeId(1), ack)]);
        assert_eq!(n.raft.first(), Index(10));
    }

    #[test]
    #[should_panic(expected = "entries are applied in order")]
    fn an_entry_is_applied_once_and_in_its_turn() {
        let mut c = Cluster::new(1);
        c.pass(2000);
        c.propose(&[1]);
        let n = c.nodes.get_mut(&NodeId(1)).unwrap();
        n.raft.applied(Index(1), Vec::new(), &mut n.io);
    }

    #[test]
    fn the_log_is_trimmed_a_quarter_of_what_it_keeps_at_a_time() {
        let mut records = BTreeMap::new();
        record::apply(&mut records, &Raft::bootstrap(NodeId(1)));
        let cfg = Config { retain: 16, ..config(NodeId(1)) };
        let raft = Raft::new(cfg, 1, Instant::default(), &records).unwrap();
        let mut n = Node { raft, io: Io::default(), records, applied: Vec::new() };
        let now = Instant::default() + Duration::from_millis(3000);
        n.raft.tick(now, &mut n.io, &mut Out::default());
        n.flush(now);

        let mut first = n.raft.first();
        for i in 0..60 {
            let mut out = Out::default();
            let last = n.raft.propose(now, Bytes(vec![i]), &mut n.io, &mut out).expect("it leads");
            n.after(now, out);
            n.flush(now);

            let held = last.0 - n.raft.first().0 + 1;
            assert!(n.raft.first() == Index(1) || (16..20).contains(&held), "{held} entries held at {last:?}");
            assert!(n.raft.first() == first || n.raft.first().0 >= first.0 + 4, "a short trim at {last:?}");
            first = n.raft.first();
            let stored = n.records.range(log_key(Index(0))..=log_key(Index(u64::MAX))).map(|(k, _)| k.a);
            assert_eq!(stored.collect::<Vec<_>>(), (first.0..=last.0).collect::<Vec<_>>());
        }
        assert!(first > Index(1));
    }

    #[test]
    fn messages_round_trip() {
        let e = Entry { term: Term(3), body: Body::Voters(BTreeSet::from([NodeId(1), NodeId(2)])) };
        let all = [
            Message::PreVote { term: Term(1), last: Index(2), last_term: Term(3) },
            Message::PreVoteReply { term: Term(1), granted: true },
            Message::Vote { term: Term(1), last: Index(2), last_term: Term(3), asked: true },
            Message::VoteReply { term: Term(1), granted: false },
            Message::Append {
                term: Term(1), prev: Index(2), prev_term: Term(3), commit: Index(4), round: 5,
                entries: vec![
                    e,
                    Entry { term: Term(4), body: Body::Noop },
                    Entry { term: Term(4), body: Body::Command(Bytes(vec![1])) },
                ],
            },
            Message::AppendReply { term: Term(1), ok: true, index: Index(2), round: 3 },
            Message::Snapshot {
                term: Term(1), index: Index(2), snap_term: Term(3), voters: BTreeSet::from([NodeId(9)]),
                data: Bytes(vec![7; 9]), round: 4,
            },
            Message::Stale { term: Term(6) },
            Message::Stand { term: Term(7) },
        ];
        for m in all {
            let m = msg::Message::Raft(m);
            assert_eq!(wire::decode::<msg::Message>(&wire::encode(&m, wire::VERSION), wire::VERSION), Ok(m));
        }
    }
}
