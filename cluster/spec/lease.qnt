// -*- mode: Bluespec; -*-

// The leases of doc/cluster/protocol.md, 2.3, with their clocks. What this
// model shows is claim A, which the group model assumes.
//
// Time is real time, in ticks. In one tick each clock moves by anything from
// Slow to Fast. The authority changes its leader. Raft is not modelled beyond
// what L2 gives: a leader can acknowledge a heartbeat only if it arrived
// before the next leader was elected. The command that marks the node down
// is proposed first and committed later, by the leader that proposed it or
// by one that inherited it.
//
// A name in Flaws switches one rule off.
module lease {
  /// The length of a lease, on the node's clock.
  const D: int
  /// What a leader waits before it marks the node down, on its own clock.
  const W: int
  const Slow: int
  const Fast: int
  const Terms: int
  const Beats: int
  const MaxTime: int
  const Flaws: Set[str]

  type Arrival = { term: int, sent: int, at: int }

  type State = {
    now: int,
    nodeClock: int,
    // A leader's clock starts when it is elected.
    leaderClock: int -> int,
    term: int,
    // The heartbeats, by the node's clock when it sent them.
    sent: Set[int],
    arrived: Set[Arrival],
    acked: Set[int],
    // For each leader, when the last heartbeat it acknowledged arrived.
    lastAck: int -> int,
    leaseUntil: int,
    // A command to mark the node down is in the leader's log.
    pending: bool,
    // The leaders that may not acknowledge: the command is in their log, or
    // they know the node is down.
    silent: Set[int],
    down: bool,
  }

  var s: State

  pure def flaw(f: str): bool = Flaws.contains(f)
  pure def most(a: int, b: int): int = if (a > b) a else b

  action init = s' = {
    now: 0,
    nodeClock: 0,
    leaderClock: 1.to(Terms).mapBy(t => 0),
    term: 1,
    sent: Set(),
    arrived: Set(),
    acked: Set(),
    lastAck: 1.to(Terms).mapBy(t => 0),
    leaseUntil: 0,
    pending: false,
    silent: Set(),
    down: false,
  }

  action tick = {
    nondet n = Slow.to(Fast).oneOf()
    nondet l = 1.to(Terms).setOfMaps(Slow.to(Fast)).oneOf()
    all {
      s.now < MaxTime,
      s' = {
        ...s,
        now: s.now + 1,
        nodeClock: s.nodeClock + n,
        leaderClock: s.leaderClock.keys().mapBy(t =>
          if (t <= s.term) s.leaderClock.get(t) + l.get(t) else 0),
      },
    }
  }

  /// L1.
  action beat = all {
    s.sent.size() < Beats,
    not(s.sent.contains(s.nodeClock)),
    s' = { ...s, sent: s.sent.union(Set(s.nodeClock)) },
  }

  /// L2: a heartbeat is of use only to the leader it reaches while that one
  /// is the leader, since it has to confirm so afterwards. Only its first
  /// arrival counts here: a later copy would make the leader wait longer.
  action arrive = {
    nondet b = s.sent.oneOf()
    nondet t = 1.to(s.term).oneOf()
    all {
      t == s.term or flaw("unconfirmed"),
      not(s.arrived.exists(a => a.term == t and a.sent == b)),
      s' = { ...s, arrived: s.arrived.union(Set({ term: t, sent: b, at: s.leaderClock.get(t) })) },
    }
  }

  /// L2. The acknowledgement may leave after the leader has been replaced.
  action acknowledge = {
    nondet a = s.arrived.oneOf()
    all {
      not(s.silent.contains(a.term)) or flaw("acks-while-pending"),
      s' = {
        ...s,
        acked: s.acked.union(Set(a.sent)),
        lastAck: s.lastAck.set(a.term, most(s.lastAck.get(a.term), a.at)),
      },
    }
  }

  /// L3.
  action renew = {
    nondet b = s.acked.oneOf()
    s' = { ...s, leaseUntil: most(s.leaseUntil, b + D) }
  }

  /// L4. A leader's clock starts at its election, and so does its wait.
  action propose = all {
    not(s.pending),
    not(s.down),
    not(s.silent.contains(s.term)),
    s.leaderClock.get(s.term) >= s.lastAck.get(s.term) + W,
    s' = { ...s, pending: true, silent: s.silent.union(Set(s.term)) },
  }

  action commit = all {
    s.pending,
    s' = { ...s, pending: false, down: true },
  }

  /// The next leader has the pending command in its log, or it does not.
  action elect = {
    nondet kept = Set(false, true).oneOf()
    val inherits = s.pending and kept
    all {
      s.term < Terms,
      s' = {
        ...s,
        term: s.term + 1,
        pending: inherits,
        silent: if (inherits or s.down) s.silent.union(Set(s.term + 1)) else s.silent,
        lastAck: s.lastAck.set(s.term + 1, if (flaw("hasty-leader")) 0 - W else 0),
      },
    }
  }

  action step = any { tick, beat, arrive, acknowledge, renew, propose, commit, elect }

  /// Claim A.
  invariant downHasNoLease = s.down implies s.nodeClock >= s.leaseUntil

  observation wentDown = s.down
  observation downAfterLease = s.down and s.leaseUntil > 0
}
