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
use crate::{enc, wire_struct};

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
    Vote { term: Term, last: Index, last_term: Term },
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

struct Peer {
    next:        Index,
    /// How far its log is known to be this leader's, durably.
    matched:     Index,
    /// The last round it answered, and when it last answered anything.
    round:       u64,
    heard:       Instant,
    snapshot_at: Option<Instant>,
}

enum Role {
    Follower,
    PreCandidate(BTreeSet<NodeId>),
    /// The votes so far. The term and this node's own vote are not durable
    /// while @persist is set, and nothing is won before they are: a node
    /// that led, crashed and forgot the term would vote for another leader of
    /// it.
    Candidate { votes: BTreeSet<NodeId>, persist: Option<u64> },
    Leader {
        peers:     BTreeMap<NodeId, Peer>,
        /// The first entry of this term: once it has committed, so has all
        /// that this leader inherited.
        first:     Index,
        round:     u64,
        confirmed: u64,
    },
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
        matches!(self.role, Role::Leader { .. })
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

    /// A leader's last round, and the last one a quorum answered.
    pub fn rounds(&self) -> Option<(u64, u64)> {
        match &self.role {
            Role::Leader { round, confirmed, .. } => Some((*round, *confirmed)),
            _ => None,
        }
    }

    /// As a leader knows a peer: how far its log matches, and when it last
    /// answered.
    pub fn peer(&self, n: NodeId) -> Option<(Index, Instant)> {
        match &self.role {
            Role::Leader { peers, .. } => peers.get(&n).map(|p| (p.matched, p.heard)),
            _ => None,
        }
    }

    pub fn deadline(&self) -> Option<Instant> {
        match self.role {
            Role::Leader { .. }      => Some(self.heartbeat_at),
            _ if self.may_stand()    => Some(self.election_at),
            _                        => None,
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
        self.election_at = now + Duration::from_nanos(self.rng.range(t, 2 * t - 1));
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
                        self.stand(now, io);
                    }
                }
            }
            Message::Vote { term, last, last_term } => {
                if self.has_leader(now) {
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
                let last = self.last();
                let Role::Leader { peers, .. } = &mut self.role else { return };
                let Some(p) = peers.get_mut(&from) else { return };
                if term != self.hard.term {
                    return;
                }
                p.heard = now;
                p.round = p.round.max(round);
                if ok {
                    p.matched = p.matched.max(index);
                    p.next = p.next.max(Index(p.matched.0 + 1));
                } else {
                    p.next = Index((index.0 + 1).min(p.next.0 - 1).max(p.matched.0 + 1));
                }
                let more = !ok || p.next <= last;
                self.advance(now, io, out);
                // A peer that needs the snapshot is asked nothing more until
                // it has it: what it would answer is known.
                if more && self.serves(from) {
                    self.replicate(now, from, io, out);
                }
            }
            Message::Snapshot { term, index, snap_term, voters, data, round } => {
                if term < self.hard.term {
                    return self.send(io, from, Message::Stale { term: self.hard.term });
                }
                self.hear_leader(now, from, term, io);
                if index > self.commit && self.term_of(index) != Some(snap_term) {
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
        }
    }

    pub fn tick(&mut self, now: Instant, io: &mut Io, out: &mut Out) {
        if let Role::Leader { peers, .. } = &self.role {
            if now < self.heartbeat_at {
                return;
            }
            let mut heard: Vec<Instant> = self.voters.iter()
                .map(|v| if *v == self.cfg.id { now } else { peers.get(v).map_or(Instant::default(), |p| p.heard) })
                .collect();
            heard.sort_by(|a, b| b.cmp(a));
            if heard.get(self.quorum() - 1).is_none_or(|at| now - *at >= self.cfg.election) {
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
                return self.stand(now, io);
            }
            let (term, last, last_term) = (Term(self.hard.term.0 + 1), self.last(), self.last_term());
            let m = Message::PreVote { term, last, last_term };
            for v in self.voters.iter().filter(|v| **v != self.cfg.id) {
                self.send(io, *v, m.clone());
            }
        }
    }

    fn stand(&mut self, now: Instant, io: &mut Io) {
        self.hard = Hard { term: Term(self.hard.term.0 + 1), voted_for: Some(self.cfg.id) };
        let persist = Some(self.persist_hard(io));
        self.reset_election(now);
        self.role = Role::Candidate { votes: BTreeSet::new(), persist };
        let m = Message::Vote { term: self.hard.term, last: self.last(), last_term: self.last_term() };
        for v in self.voters.iter().filter(|v| **v != self.cfg.id) {
            self.send(io, *v, m.clone());
        }
    }

    fn lead(&mut self, now: Instant, io: &mut Io, out: &mut Out) {
        self.role = Role::Leader { peers: BTreeMap::new(), first: Index(self.last().0 + 1), round: 0, confirmed: 0 };
        self.leader = Some(self.cfg.id);
        self.sync_peers(now);
        self.append_own(Body::Noop, io);
        self.start_round(now, io, out);
    }

    /// A leader's peers are the voters and the learners, as they now are.
    fn sync_peers(&mut self, now: Instant) {
        let next = Index(self.last().0 + 1);
        let Role::Leader { peers, .. } = &mut self.role else { return };
        let want: BTreeSet<NodeId> = self.voters.union(&self.learners).copied().filter(|n| *n != self.cfg.id).collect();
        peers.retain(|n, _| want.contains(n));
        for n in want {
            peers.entry(n).or_insert(Peer { next, matched: Index(0), round: 0, heard: now, snapshot_at: None });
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

    /// An entry for the state machine. None from a node that does not lead.
    pub fn propose(&mut self, now: Instant, command: Bytes, io: &mut Io, out: &mut Out) -> Option<Index> {
        if !self.is_leader() {
            return None;
        }
        let index = self.append_own(Body::Command(command), io);
        self.replicate_all(now, io, out);
        Some(index)
    }

    /// A change of the voters by one node. None when this is not the moment:
    /// this node does not lead, the change before is not committed, or
    /// nothing of this term is yet.
    pub fn propose_voters(
        &mut self,
        now: Instant,
        voters: BTreeSet<NodeId>,
        io: &mut Io,
        out: &mut Out,
    ) -> Option<Index> {
        let Role::Leader { first, .. } = &self.role else { return None };
        if self.commit < *first || !self.voters_settled() {
            return None;
        }
        if voters.is_empty() || voters.symmetric_difference(&self.voters).count() != 1 {
            return None;
        }
        let index = self.append_own(Body::Voters(voters), io);
        self.sync_peers(now);
        self.replicate_all(now, io, out);
        Some(index)
    }

    /// A new round, to every peer. A quorum's answers to it show that this
    /// node still led when it began (protocol.md, L2).
    pub fn start_round(&mut self, now: Instant, io: &mut Io, out: &mut Out) -> Option<u64> {
        let Role::Leader { round, .. } = &mut self.role else { return None };
        *round += 1;
        let round = *round;
        self.heartbeat_at = now + self.cfg.heartbeat;
        self.replicate_all(now, io, out);
        self.advance(now, io, out);
        Some(round)
    }

    fn replicate_all(&mut self, now: Instant, io: &mut Io, out: &mut Out) {
        let Role::Leader { peers, .. } = &self.role else { return };
        for to in peers.keys().copied().collect::<Vec<_>>() {
            self.replicate(now, to, io, out);
        }
    }

    /// True if the log still holds what @to is to be sent next.
    fn serves(&self, to: NodeId) -> bool {
        let Role::Leader { peers, .. } = &self.role else { return false };
        peers.get(&to).is_some_and(|p| p.next >= self.first && self.term_of(Index(p.next.0 - 1)).is_some())
    }

    fn replicate(&mut self, now: Instant, to: NodeId, io: &mut Io, out: &mut Out) {
        let serves = self.serves(to);
        let Role::Leader { peers, round, .. } = &self.role else { return };
        let Some(p) = peers.get(&to) else { return };
        let (term, commit, round) = (self.hard.term, self.commit, *round);
        let m = if serves {
            let prev = Index(p.next.0 - 1);
            let prev_term = self.term_of(prev).expect("serves() saw it");
            let from = (p.next.0 - self.first.0) as usize;
            let entries = self.log.iter().skip(from).take(self.cfg.batch).cloned().collect();
            Message::Append { term, prev, prev_term, entries, commit, round }
        } else {
            if p.snapshot_at.is_none_or(|at| now - at >= self.cfg.election) && !out.want_snapshot.contains(&to) {
                out.want_snapshot.push(to);
            }
            // Still a sign of life, and a round to answer
            let (prev, prev_term) = (self.snap.index, self.snap.term);
            Message::Append { term, prev, prev_term, entries: Vec::new(), commit, round }
        };
        self.send(io, to, m);
    }

    /// The caller's snapshot of what it has applied, for a peer that
    /// want_snapshot named.
    pub fn send_snapshot(&mut self, now: Instant, to: NodeId, data: Bytes, io: &mut Io) {
        let Role::Leader { peers, round, .. } = &mut self.role else { return };
        let Some(p) = peers.get_mut(&to) else { return };
        p.snapshot_at = Some(now);
        let m = Message::Snapshot {
            term: self.hard.term, index: self.snap.index, snap_term: self.snap.term,
            voters: self.snap.voters.clone(), data, round: *round,
        };
        self.send(io, to, m);
    }

    /// What a leader can conclude from its peers: how far the log is
    /// committed, and which round a quorum has answered.
    fn advance(&mut self, now: Instant, io: &mut Io, out: &mut Out) {
        let quorum = self.quorum();
        let Role::Leader { peers, round, confirmed, .. } = &mut self.role else { return };
        let of = |own: u64, f: &dyn Fn(&Peer) -> u64| {
            let mut v: Vec<u64> = self.voters.iter()
                .map(|n| if *n == self.cfg.id { own } else { peers.get(n).map_or(0, f) })
                .collect();
            v.sort_by(|a, b| b.cmp(a));
            v.get(quorum - 1).copied().unwrap_or(0)
        };
        let matched = Index(of(self.durable.0, &|p| p.matched.0));
        *confirmed = (*confirmed).max(of(*round, &|p| p.round));

        if matched <= self.commit || self.term_of(matched) != Some(self.hard.term) {
            return;
        }
        self.commit_to(matched, out);
        if !self.is_voter() && self.voters_settled() {
            // The change that removed this node has committed: its last act
            // as leader
            self.replicate_all(now, io, out);
            self.role = Role::Follower;
            self.leader = None;
            return;
        }
        self.replicate_all(now, io, out);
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
        if prev > self.snap.index && self.term_of(prev) != Some(prev_term) {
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
            Role::Leader { .. }    => "leader",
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

impl Wire for Message {
    fn enc(&self, w: &mut Writer) {
        match self {
            Message::PreVote { term, last, last_term } => {
                1u8.enc(w);
                enc!(w; term, last, last_term);
            }
            Message::PreVoteReply { term, granted } => {
                2u8.enc(w);
                enc!(w; term, granted);
            }
            Message::Vote { term, last, last_term } => {
                3u8.enc(w);
                enc!(w; term, last, last_term);
            }
            Message::VoteReply { term, granted } => {
                4u8.enc(w);
                enc!(w; term, granted);
            }
            Message::Append { term, prev, prev_term, entries, commit, round } => {
                5u8.enc(w);
                enc!(w; term, prev, prev_term, entries, commit, round);
            }
            Message::AppendReply { term, ok, index, round } => {
                6u8.enc(w);
                enc!(w; term, ok, index, round);
            }
            Message::Snapshot { term, index, snap_term, voters, data, round } => {
                7u8.enc(w);
                enc!(w; term, index, snap_term, voters, data, round);
            }
            Message::Stale { term } => {
                8u8.enc(w);
                term.enc(w);
            }
        }
    }

    fn dec(r: &mut Reader<'_>) -> wire::Result<Self> {
        Ok(match u8::dec(r)? {
            1 => Message::PreVote { term: Wire::dec(r)?, last: Wire::dec(r)?, last_term: Wire::dec(r)? },
            2 => Message::PreVoteReply { term: Wire::dec(r)?, granted: Wire::dec(r)? },
            3 => Message::Vote { term: Wire::dec(r)?, last: Wire::dec(r)?, last_term: Wire::dec(r)? },
            4 => Message::VoteReply { term: Wire::dec(r)?, granted: Wire::dec(r)? },
            5 => Message::Append {
                term: Wire::dec(r)?, prev: Wire::dec(r)?, prev_term: Wire::dec(r)?,
                entries: Wire::dec(r)?, commit: Wire::dec(r)?, round: Wire::dec(r)?,
            },
            6 => Message::AppendReply {
                term: Wire::dec(r)?, ok: Wire::dec(r)?, index: Wire::dec(r)?, round: Wire::dec(r)?,
            },
            7 => Message::Snapshot {
                term: Wire::dec(r)?, index: Wire::dec(r)?, snap_term: Wire::dec(r)?,
                voters: Wire::dec(r)?, data: Wire::dec(r)?, round: Wire::dec(r)?,
            },
            8 => Message::Stale { term: Wire::dec(r)? },
            _ => return Err(DecodeError::Invalid("raft message")),
        })
    }
}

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
                let msg::Message::Raft(m) = m;
                let n = self.nodes.get_mut(&to).unwrap();
                let mut out = Out::default();
                n.raft.step(self.now, from, m, &mut n.io, &mut out);
                n.after(self.now, out);
            }
            any
        }

        fn settle(&mut self) {
            while self.round() {}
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
        n.io.send.drain(..).map(|(to, msg::Message::Raft(m))| (to, m)).collect()
    }

    #[test]
    fn a_vote_outlives_a_crash() {
        let now = Instant::default();
        let mut n = node_with(3, &[1, 2, 3], &[]);
        let ask = Message::Vote { term: Term(5), last: Index(0), last_term: Term(0) };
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

            n.raft.step(now, NodeId(1), Message::Vote { term, last, last_term }, &mut n.io, &mut Out::default());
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
        n.raft.step(now, NodeId(3), Message::Vote { term: next, last, last_term: term }, &mut n.io, out);
        n.flush(now);
        assert_eq!(sent(n), [(NodeId(3), Message::PreVoteReply { term, granted: false })]);
        assert_eq!(n.raft.term(), term);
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
    fn messages_round_trip() {
        let e = Entry { term: Term(3), body: Body::Voters(BTreeSet::from([NodeId(1), NodeId(2)])) };
        let all = [
            Message::PreVote { term: Term(1), last: Index(2), last_term: Term(3) },
            Message::PreVoteReply { term: Term(1), granted: true },
            Message::Vote { term: Term(1), last: Index(2), last_term: Term(3) },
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
        ];
        for m in all {
            let m = msg::Message::Raft(m);
            assert_eq!(wire::decode::<msg::Message>(&wire::encode(&m, wire::VERSION), wire::VERSION), Ok(m));
        }
    }
}
