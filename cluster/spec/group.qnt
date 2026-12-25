// -*- mode: Bluespec; -*-

// The group protocol of doc/cluster/protocol.md, sections 2 to 5.
//
// The authority is one atomic sequence of maps: Raft is not modelled. A lease
// is a flag. The timing behind it is in lease.qnt, and what that model shows
// (claim A) is what markDown assumes here.
//
// Messages are a set that only grows, and any of them may be delivered at any
// time: that is loss, delay, duplication and reordering.
//
// Rule and invariant numbers are those of protocol.md. A name in Flaws
// switches one rule off, to show which invariant that rule carries.
module group {
  const Nodes: Set[str]
  const Groups: Set[str]
  const Reqs: Set[str]
  /// The object a request writes.
  const ObjOf: str -> str
  /// The requests that change part of an object, and those that delete it.
  /// The others replace it whole.
  const Partial: Set[str]
  const Deletes: Set[str]
  const InitInSync: Set[str]
  const InitPrimary: str
  /// How many replicas the pool asks for.
  const Replicas: int
  const MinInSync: int
  const MaxEpoch: int
  /// P1 makes a primary act only under a lease. With false, only serving
  /// reads needs one: 3.8 claims that writes are safe with any clocks.
  const LeaseForWrites: bool
  const Flaws: Set[str]

  type Node = str
  type Group = str
  type Req = str
  type Obj = str

  type Entry = { epoch: int, req: Req }

  type Cfg = {
    // The map epoch that last changed the group.
    epoch: int,
    primary: Node,
    insync: Set[Node],
    learners: Set[Node],
    // The last node named primary, its incarnation then, and the epoch
    // that took the group from it (-1 while it has it): what P2 needs.
    last: Node,
    lastInc: int,
    released: int,
  }

  type NodeInfo = { inc: int, up: bool }
  type ClusterMap = { nodes: Node -> NodeInfo, groups: Group -> Cfg, by: str }

  type NodeState = { alive: bool, inc: int, applied: int, lease: bool }

  type Replica = {
    log: List[Entry],
    // The entries up to here are not held: they were trimmed (4.3), or a
    // backfill started the log here (4.4). The list keeps them, since the
    // invariants are about the whole log, but no rule reads them. The
    // epoch of the last one is the exception: a replica keeps that.
    base: int,
    // The entries, by seq, that came without their payload (4.3).
    nopay: Set[int],
    // The changes to part of an object, by seq, that it took when no replica
    // held the object (4.6).
    void: Set[int],
    // How much of the log is durable.
    flushed: int,
    applied: int,
    // For each object the writes its data reflects, by seq, since the last
    // one that replaced it. A negative number in front marks data that was
    // damaged, and tells how long the log was then.
    data: Obj -> List[int],
    missing: Set[Obj],
    // The objects a backfill has not reached: those ahead of its cursor.
    unscanned: Set[Obj],
    // What follows is lost in a crash.
    commit: int,
    // How far the log is known to equal that of the primary of this epoch.
    matched: int,
    phase: str,
    // As primary: what each replica acknowledged in this epoch, the
    // learners among them that know what they are missing (4.1), and those
    // whose promotion it has proposed.
    acked: Node -> int,
    explicit: Set[Node],
    proposed: Set[Node],
  }

  type Append = {
    group: Group, epoch: int, to: Node,
    prev: int, prevEpoch: int, entries: List[Entry], nopay: Set[int], commit: int,
  }
  /// explicit: the replica knows what it is missing, no backfill having
  /// objects left to reach (4.1).
  type Ack = { group: Group, epoch: int, from: Node, end: int, explicit: bool }
  type Promote = { group: Group, epoch: int, learner: Node }
  /// The offer of a backfill. prefix is not in the message: it is what the
  /// list of a replica that starts at base keeps of the entries before.
  type Start = {
    group: Group, epoch: int, to: Node,
    base: int, baseEpoch: int, prefix: List[Entry],
  }
  /// What a replica gives another of an object: its data, of which a scan
  /// compares only the version (4.4). asOf is how far the sender had applied
  /// its log.
  type Piece = { group: Group, from: Node, obj: Obj, data: List[int], asOf: int }
  type Net = {
    appends: Set[Append], acks: Set[Ack], promotes: Set[Promote], starts: Set[Start],
    pieces: Set[Piece],
  }

  /// What no node knows: the longest log prefix any primary committed, the
  /// fewest nodes that held an entry with its data when it was committed,
  /// the requests answered, the requests whose client has given up, the
  /// replicas that were backfilled, those that took an object from another,
  /// and whether a change to part of an object was committed with a replica
  /// that would not hold the object whole.
  type Ghost = {
    committed: Group -> List[Entry],
    forked: bool,
    fewest: int,
    replied: Set[(Group, Req)],
    expired: Set[(Group, Req)],
    adopted: Set[(Node, Group)],
    fetched: Set[(Node, Group)],
    short: bool,
  }

  var maps: List[ClusterMap]
  /// The authority: the map epoch each node reported in its last heartbeat.
  var seen: Node -> int
  var nodes: Node -> NodeState
  var replicas: (Node, Group) -> Replica
  var net: Net
  var ghost: Ghost

  pure val NoNode = "-"
  pure val Objs = Reqs.map(r => ObjOf.get(r))
  pure def flaw(f: str): bool = Flaws.contains(f)
  pure def least(a: int, b: int): int = if (a < b) a else b
  pure def most(a: int, b: int): int = if (a > b) a else b

  val epoch = maps.length() - 1
  val cur = maps[epoch]
  val canChange = epoch < MaxEpoch
  def cfgNow(g: Group): Cfg = cur.groups.get(g)
  /// The configuration of g in the map that n has applied.
  def cfgOf(n: Node, g: Group): Cfg = maps[nodes.get(n).applied].groups.get(g)

  action becomes(m: List[ClusterMap], s: Node -> int, n: Node -> NodeState,
                 r: (Node, Group) -> Replica, t: Net, h: Ghost): bool = all {
    maps' = m, seen' = s, nodes' = n, replicas' = r, net' = t, ghost' = h,
  }

  /// The authority gives g the configuration c: that is the next map.
  action decides(g: Group, c: Cfg, by: str): bool =
    becomes(maps.append({ ...cur, groups: cur.groups.set(g, c), by: by }),
            seen, nodes, replicas, net, ghost)

  /// Only n's replica of g changes.
  action stores(n: Node, g: Group, r: Replica): bool =
    becomes(maps, seen, nodes, replicas.set((n, g), r), net, ghost)

  // ---------------------------------------------------------------- objects

  pure def version(d: List[int]): int = if (d.length() == 0) 0 else d[d.length() - 1]

  /// Whether r does not hold o whole: it is in the missing set, or a
  /// backfill has not reached it (4.1).
  pure def lacks(r: Replica, o: Obj): bool = r.missing.contains(o) or r.unscanned.contains(o)

  /// The seq of the last entry that writes o, among those after lo and up
  /// to k.
  pure def versionAt(log: List[Entry], lo: int, k: int, o: Obj): int =
    range(lo, k).foldl(0, (v, i) => if (ObjOf.get(log[i].req) == o) i + 1 else v)

  /// The data of o once the first k entries are applied.
  pure def contentAt(log: List[Entry], k: int, o: Obj): List[int] =
    range(0, k).foldl([], (d, i) =>
      if (ObjOf.get(log[i].req) != o) d
      else if (Deletes.contains(log[i].req)) []
      else if (Partial.contains(log[i].req)) d.append(i + 1)
      else [i + 1])

  /// G5, for the next entry. A delete, and an entry that replaces its object
  /// and has its payload, leave the replica with the whole object. Without
  /// its payload an entry leaves the object missing (4.3). A change to part
  /// of an object that is missing, or that a backfill has not reached,
  /// changes nothing (4.5, 4.4).
  pure def applyNext(r: Replica): Replica = {
    val s = r.applied + 1
    val q = r.log[r.applied].req
    val o = ObjOf.get(q)
    val gone = lacks(r, o)
    val whole = {
      ...r,
      applied: s,
      missing: r.missing.exclude(Set(o)),
      unscanned: r.unscanned.exclude(Set(o)),
    }
    if (Deletes.contains(q))
      { ...whole, data: r.data.set(o, []) }
    else if (r.nopay.contains(s))
      { ...r, applied: s, missing: r.missing.union(Set(o)) }
    else if (not(Partial.contains(q)))
      { ...whole, data: r.data.set(o, [s]) }
    else if (gone)
      { ...r, applied: s }
    else
      { ...r, applied: s, data: r.data.set(o, r.data.get(o).append(s)) }
  }

  // -------------------------------------------------------------- authority

  /// c with primary p from epoch e on. Naming no node releases the group.
  pure def named(c: Cfg, e: int, p: Node, inc: int): Cfg =
    if (p == NoNode)
      { ...c, epoch: e, primary: NoNode, released: if (c.primary == NoNode) c.released else e }
    else
      { ...c, epoch: e, primary: p, last: p, lastInc: inc, released: -1 }

  /// 3.5: a group goes to a member that the map says is up.
  pure def heir(c: Cfg, info: Node -> NodeInfo, q: Node): bool =
    c.insync.contains(q) and (info.get(q).up or flaw("heir-down"))

  /// The in-sync members of g that the map says are up.
  pure def upInSync(m: ClusterMap, g: Group): Set[Node] =
    m.groups.get(g).insync.filter(n => m.nodes.get(n).up)

  /// c from epoch e on, with m a learner and no longer in sync.
  pure def demoted(c: Cfg, e: int, m: Node): Cfg = {
    ...c,
    epoch: e,
    insync: c.insync.exclude(Set(m)),
    learners: c.learners.union(Set(m)),
  }

  /// P2: the node that last had the group cannot act for it any more.
  def fenced(c: Cfg): bool =
    if (c.last == NoNode) true
    else or {
      not(cur.nodes.get(c.last).up),
      cur.nodes.get(c.last).inc > c.lastInc,
      seen.get(c.last) >= c.released,
    }

  /// What n's replicas become when it applies the map of epoch e. A role
  /// belongs to one epoch of the group (P1), also when the primary stays.
  def learnt(n: Node, e: int): (Node, Group) -> Replica =
    replicas.keys().mapBy(k => {
      val r = replicas.get(k)
      val c = maps[e].groups.get(k._2)
      if (k._1 != n or c.epoch == cfgOf(n, k._2).epoch) r
      else {
        ...r,
        matched: 0,
        phase: if (c.primary == n) "starting" else "none",
        acked: Nodes.mapBy(m => 0),
        explicit: Set(),
        proposed: Set(),
      }
    })

  /// L4 and claim A: the lease of a node that is marked down has run out.
  /// Every group it is a replica of gets a new epoch, so that what the
  /// group's primary proposed before lapses. It stays in the in-sync sets:
  /// only a shrink takes a member out (3.5). A group that was its own is
  /// given to another member, or to none yet.
  action markDownTo(n: Node, pick: Group -> Node): bool = {
    val e = epoch + 1
    val info = cur.nodes.setBy(n, i => { ...i, up: false })
    val groups = Groups.mapBy(g => {
      val c = cfgNow(g)
      val q = pick.get(g)
      if (not(c.insync.union(c.learners).contains(n))) c
      else if (c.primary != n) { ...c, epoch: e }
      else named(c, e, if (heir(c, info, q)) q else NoNode, info.get(q).inc)
    })
    all {
      canChange,
      cur.nodes.get(n).up,
      becomes(maps.append({ nodes: info, groups: groups, by: "down" }),
              seen,
              nodes.setBy(n, s => { ...s, lease: s.lease and flaw("lease") }),
              replicas, net, ghost),
    }
  }

  action markDown(n: Node): bool = {
    nondet pick = Groups.setOfMaps(Nodes).oneOf()
    markDownTo(n, pick)
  }

  action markUp(n: Node): bool = all {
    canChange,
    nodes.get(n).alive,
    not(cur.nodes.get(n).up),
    becomes(maps.append({ ...cur, nodes: cur.nodes.setBy(n, i => { ...i, up: true }), by: "up" }),
            seen, nodes, replicas, net, ghost),
  }

  /// L1 to L3 in one step: the authority notes the epoch the node reported,
  /// the node applies the deltas and then holds a lease.
  action heartbeat(n: Node): bool = all {
    nodes.get(n).alive,
    cur.nodes.get(n).up,
    becomes(maps, seen.set(n, nodes.get(n).applied),
            nodes.setBy(n, s => { ...s, applied: epoch, lease: true }),
            learnt(n, epoch), net, ghost),
  }

  /// The first half of a planned change of primary (P2).
  action release(g: Group): bool = all {
    canChange,
    cfgNow(g).primary != NoNode,
    decides(g, named(cfgNow(g), epoch + 1, NoNode, 0), "release"),
  }

  action name(g: Group, q: Node): bool = {
    val c = cfgNow(g)
    all {
      canChange,
      c.primary == NoNode,
      heir(c, cur.nodes, q),
      or { q == c.last, fenced(c), flaw("fence") },
      decides(g, named(c, epoch + 1, q, cur.nodes.get(q).inc), "name"),
    }
  }

  /// 3.5. Who asks, and why, does not matter to safety: the authority may
  /// take any member but the primary out of the in-sync set, at any time
  /// that leaves the minimum in sync and up. So the last member stays too.
  action shrink(g: Group, m: Node): bool = {
    val c = cfgNow(g)
    all {
      canChange,
      c.insync.contains(m),
      m != c.primary,
      upInSync(cur, g).exclude(Set(m)).size() >= MinInSync or flaw("shrink-below"),
      decides(g, demoted(c, epoch + 1, m), "shrink"),
    }
  }

  /// 3.5, on a proposal of the primary of the epoch the group is in (2.2).
  action promote: bool = {
    nondet p = net.promotes.oneOf()
    val c = cfgNow(p.group)
    val grown = {
      ...c,
      epoch: epoch + 1,
      insync: c.insync.union(Set(p.learner)),
      learners: c.learners.exclude(Set(p.learner)),
    }
    all {
      canChange,
      p.epoch == c.epoch or flaw("stale-proposal"),
      c.learners.contains(p.learner),
      cur.nodes.get(p.learner).up,
      decides(p.group, grown, "promote"),
    }
  }

  /// Section 5, step 1.
  action addLearner(g: Group, m: Node): bool = {
    val c = cfgNow(g)
    all {
      canChange,
      not(c.insync.union(c.learners).contains(m)),
      c.insync.union(c.learners).size() <= Replicas,
      decides(g, { ...c, epoch: epoch + 1, learners: c.learners.union(Set(m)) }, "add"),
    }
  }

  /// Section 5, step 3: a learner, or an in-sync replica that has been
  /// replaced: without it, as many members as the pool asks for are in sync
  /// and up.
  action remove(g: Group, m: Node): bool = {
    val c = cfgNow(g)
    val others = upInSync(cur, g).exclude(Set(m))
    val left = {
      ...c,
      epoch: epoch + 1,
      insync: c.insync.exclude(Set(m)),
      learners: c.learners.exclude(Set(m)),
    }
    all {
      canChange,
      m != c.primary,
      or {
        c.learners.contains(m),
        c.insync.contains(m) and (others.size() >= Replicas or flaw("remove-needed")),
      },
      c.insync.size() > 1 or not(c.insync.contains(m)),
      decides(g, left, "remove"),
    }
  }

  // ------------------------------------------------------------------ nodes

  pure def crashed(r: Replica): Replica = {
    ...r,
    log: r.log.slice(0, r.flushed),
    nopay: r.nopay.filter(s => s <= r.flushed),
    void: r.void.filter(s => s <= r.flushed),
    commit: r.applied,
    matched: 0,
    phase: "none",
    acked: Nodes.mapBy(m => 0),
    explicit: Set(),
    proposed: Set(),
  }

  /// What was not flushed is gone (section 1).
  action crash(n: Node): bool = all {
    nodes.get(n).alive,
    becomes(maps, seen,
            nodes.setBy(n, s => { ...s, alive: false, lease: false }),
            replicas.keys().mapBy(k => {
              val r = replicas.get(k)
              if (k._1 == n) crashed(r) else r
            }),
            net, ghost),
  }

  /// 2.4: a start registers a new incarnation, and every group the node was
  /// primary of gets a new epoch, with the node again, another member, or
  /// none yet. The node acts on nothing older than this map.
  action restartTo(n: Node, pick: Group -> Node): bool = {
    val e = epoch + 1
    val inc = nodes.get(n).inc + 1
    val info = cur.nodes.setBy(n, i => { ...i, inc: inc })
    val groups = Groups.mapBy(g => {
      val c = cfgNow(g)
      val q = pick.get(g)
      if (c.primary != n or flaw("resume")) c
      else named(c, e, if (heir(c, info, q)) q else NoNode, info.get(q).inc)
    })
    all {
      canChange,
      not(nodes.get(n).alive),
      becomes(maps.append({ nodes: info, groups: groups, by: "register" }),
              seen.set(n, -1),
              nodes.set(n, { alive: true, inc: inc, applied: e, lease: false }),
              replicas.keys().mapBy(k => {
                val r = replicas.get(k)
                if (k._1 != n) r
                else { ...r, phase: if (groups.get(k._2).primary == n) "starting" else "none" }
              }),
              net, ghost),
    }
  }

  action restart(n: Node): bool = {
    nondet pick = Groups.setOfMaps(Nodes).oneOf()
    restartTo(n, pick)
  }

  /// A lease runs out when the node's clock says so.
  action expire(n: Node): bool = all {
    nodes.get(n).lease,
    becomes(maps, seen, nodes.setBy(n, s => { ...s, lease: false }), replicas, net, ghost),
  }

  /// A node catches up on the map from anyone (section 8).
  action learn(n: Node): bool = {
    nondet e = (nodes.get(n).applied + 1).to(epoch).oneOf()
    all {
      nodes.get(n).alive,
      becomes(maps, seen, nodes.setBy(n, s => { ...s, applied: e }), learnt(n, e), net, ghost),
    }
  }

  // -------------------------------------------------------------- primaries

  /// P1.
  def acting(n: Node, g: Group): bool = and {
    nodes.get(n).alive,
    replicas.get((n, g)).phase != "none",
    nodes.get(n).lease or not(LeaseForWrites),
  }

  /// Whether r holds o whole as its log leaves it before entry s. An entry
  /// that came without its payload and is not applied yet will leave its
  /// object missing (4.3).
  pure def wholeBefore(r: Replica, o: Obj, s: int): bool = and {
    not(r.missing.contains(o)),
    not(r.unscanned.contains(o)),
    (r.applied + 1).to(s - 1).forall(j =>
      not(r.nopay.contains(j)) or ObjOf.get(r.log[j - 1].req) != o),
  }

  /// G9, which a replica keeps for itself. It takes entry s of its log, a
  /// change to part of an object, only if it will be able to apply it: it
  /// holds the object whole, and fetches it first if it does not (4.5). An
  /// entry that is committed needs no replica more to hold it, and is taken
  /// as it comes.
  pure def takes(r: Replica, s: int, commit: int): bool = or {
    not(Partial.contains(r.log[s - 1].req)),
    r.nopay.contains(s),
    s <= commit,
    wholeBefore(r, ObjOf.get(r.log[s - 1].req), s),
    flaw("take-short"),
  }

  /// 4.6: o is unfound, as n has the group: no replica holds it whole. A
  /// replica has the word of the others for that, which is taken for the
  /// truth here.
  def unfoundTo(n: Node, g: Group, o: Obj): bool = {
    val c = cfgOf(n, g)
    c.insync.union(c.learners).forall(m => lacks(replicas.get((m, g)), o))
  }

  /// Whether r lost o when its log held entry s (4.5).
  pure def lostSince(r: Replica, o: Obj, s: int): bool = {
    val d = r.data.get(o)
    d.length() > 0 and -d[0] > s
  }

  /// 3.3, step 2: G1, with the checks of 3.7, 3.5 and G9. The primary knows
  /// the requests of the entries it holds. A client has given up on a
  /// request by the time any replica trims its entry (3.7).
  action write(p: Node, g: Group, r: Req): bool = {
    val me = replicas.get((p, g))
    val c = cfgOf(p, g)
    val held = me.log.slice(me.base, me.log.length())
    all {
      acting(p, g),
      me.phase == "serving",
      held.select(x => x.req == r).length() == 0 or flaw("retry"),
      not(ghost.expired.contains((g, r))),
      upInSync(maps[nodes.get(p).applied], g).size() >= MinInSync or flaw("commit-below"),
      Partial.contains(r) implies
        (wholeBefore(me, ObjOf.get(r), me.log.length() + 1) or flaw("write-short")),
      stores(p, g, { ...me, log: me.log.append({ epoch: c.epoch, req: r }) }),
    }
  }

  action flush(n: Node, g: Group): bool = {
    val me = replicas.get((n, g))
    all {
      nodes.get(n).alive,
      me.flushed < me.log.length(),
      stores(n, g, { ...me, flushed: me.log.length() }),
    }
  }

  /// 4.2 and 4.3: the primary sends m the entries of its log after k, as far
  /// as j. A learner may get the entries the primary has applied without
  /// their payload. What is not committed yet always travels with it, or a
  /// commit would count a replica that does not hold the data. A delete has
  /// no payload to travel without.
  action sendPart(p: Node, g: Group, m: Node, k: int, j: int, strip: bool): bool = {
    val me = replicas.get((p, g))
    val c = cfgOf(p, g)
    val bare =
      if (not(strip and c.learners.contains(m))) Set()
      else 1.to(if (flaw("strip-any")) me.log.length() else me.applied)
    all {
      acting(p, g),
      m != p,
      c.insync.union(c.learners).contains(m),
      k >= me.base,
      k <= j,
      j <= me.log.length(),
      becomes(maps, seen, nodes, replicas,
              { ...net, appends: net.appends.union(Set({
                  group: g, epoch: c.epoch, to: m,
                  prev: k, prevEpoch: if (k == 0) -1 else me.log[k - 1].epoch,
                  entries: me.log.slice(k, j),
                  nopay: me.nopay.union(bare).filter(s =>
                    s > k and s <= j and not(Deletes.contains(me.log[s - 1].req))),
                  commit: me.commit,
                })) },
              ghost),
    }
  }

  action sendFrom(p: Node, g: Group, m: Node, k: int, strip: bool): bool =
    sendPart(p, g, m, k, replicas.get((p, g)).log.length(), strip)

  action send(p: Node, g: Group, m: Node): bool = {
    val len = replicas.get((p, g)).log.length()
    nondet k = replicas.get((p, g)).base.to(len).oneOf()
    nondet j = k.to(len).oneOf()
    nondet strip = Set(false, true).oneOf()
    sendPart(p, g, m, k, j, strip)
  }

  /// What a replica makes of an append. It takes it only from the primary
  /// of the epoch it is in and only if it holds the entry before (G2, G7),
  /// which for the last entry it does not hold means: knows its epoch.
  /// Of the entries that are new to it, it takes those before the first
  /// that it cannot apply (G9), unless that is a change to an object which
  /// is unfound: nothing brings it back, and the entry changes nothing
  /// (4.6). cut is the number of entries it keeps when it has to drop a
  /// tail.
  def taken(a: Append): { ok: bool, cut: int, rep: Replica } = {
    val me = replicas.get((a.to, a.group))
    val k = a.prev
    val n = a.entries.length()
    val len = me.log.length()
    val holdsPrev =
      if (k > len or k < me.base) false
      else if (k == 0) true
      else me.log[k - 1].epoch == a.prevEpoch
    // the first appended entry that is not in the log already
    val i = 0.to(n).fold(n, (best, j) =>
      if (j >= best) best
      else if (k + j >= len) j
      else if (me.log[k + j].epoch != a.entries[j].epoch) j
      else best)
    val grows = holdsPrev and i < n
    val full = {
      ...me,
      log: if (grows) me.log.slice(0, k + i).concat(a.entries.slice(i, n)) else me.log,
      nopay:
        if (grows) me.nopay.filter(s => s <= k + i).union(a.nopay.filter(s => s > k + i))
        else me.nopay,
    }
    def lost(s: int): bool = unfoundTo(a.to, a.group, ObjOf.get(full.log[s - 1].req))
    val end =
      if (not(grows)) k + n
      else (k + i + 1).to(k + n)
        .filter(s => not(takes(full, s, a.commit) or lost(s)))
        .fold(k + n + 1, (x, s) => least(x, s)) - 1
    val log = if (grows) full.log.slice(0, end) else me.log
    val nopay = if (grows) full.nopay.filter(s => s <= end) else me.nopay
    val void =
      if (not(grows)) me.void
      else me.void.filter(s => s <= k + i)
        .union((k + i + 1).to(end).filter(s => not(takes(full, s, a.commit))))
    val mine = cfgOf(a.to, a.group).epoch
    {
      ok: holdsPrev and (if (flaw("old-epoch")) mine >= a.epoch else mine == a.epoch),
      cut: if (grows and k + i < len) k + i else len,
      rep: {
        ...me,
        log: log,
        flushed: log.length(),
        nopay: nopay,
        void: void,
        matched: most(me.matched, end),
        commit: most(me.commit, least(a.commit, end)),
      },
    }
  }

  /// 3.3, step 3. The entries are durable before the acknowledgement (G3),
  /// which says how far the log is known to equal the primary's, and whether
  /// the replica knows what it is missing (4.1).
  action receive(a: Append): bool = {
    val t = taken(a)
    all {
      nodes.get(a.to).alive,
      t.ok,
      t.cut >= replicas.get((a.to, a.group)).commit,
      becomes(maps, seen, nodes, replicas.set((a.to, a.group), t.rep),
              { ...net, acks: net.acks.union(Set({
                  group: a.group, epoch: a.epoch, from: a.to,
                  end: if (flaw("ack-log-end")) t.rep.log.length() else t.rep.matched,
                  explicit: t.rep.unscanned == Set(),
                })) },
              ghost),
    }
  }

  /// Whether the primary of k's epoch learns from k: the replica has come
  /// further, or has come to know what it is missing.
  def news(k: Ack): bool = {
    val p = maps[k.epoch].groups.get(k.group).primary
    val me = replicas.get((p, k.group))
    and {
      p != NoNode,
      nodes.get(p).alive,
      me.phase != "none",
      cfgOf(p, k.group).epoch == k.epoch,
      or {
        k.end > me.acked.get(k.from),
        k.end == me.acked.get(k.from) and k.explicit and not(me.explicit.contains(k.from)),
      },
    }
  }

  action acknowledged(k: Ack): bool = {
    val p = maps[k.epoch].groups.get(k.group).primary
    val me = replicas.get((p, k.group))
    all {
      news(k),
      stores(p, k.group, {
        ...me,
        acked: me.acked.set(k.from, k.end),
        explicit:
          if (k.explicit) me.explicit.union(Set(k.from)) else me.explicit.exclude(Set(k.from)),
      }),
    }
  }

  /// The nodes on which the first s entries of log are durable, the last of
  /// them with its payload or with data that reflects it.
  def holders(g: Group, log: List[Entry], s: int): Set[Node] =
    Nodes.filter(n => {
      val it = replicas.get((n, g))
      if (it.flushed < s or it.log.slice(0, s) != log.slice(0, s)) false
      else not(it.nopay.contains(s)) or version(it.data.get(ObjOf.get(log[s - 1].req))) >= s
    })

  /// I15: whether m will hold what entry s of log makes of its object, once
  /// it has applied it. A replica that lost the object when it had the
  /// entry is not asked (4.5), nor one that took the entry when no replica
  /// held the object (4.6), and one that does not hold the entry is the
  /// business of I3.
  def keeps(g: Group, m: Node, log: List[Entry], s: int): bool = {
    val it = replicas.get((m, g))
    val o = ObjOf.get(log[s - 1].req)
    if (it.log.length() < s or it.log.slice(0, s) != log.slice(0, s)) true
    else or {
      not(Partial.contains(log[s - 1].req)),
      not(it.nopay.contains(s)) and wholeBefore(it, o, s),
      lostSince(it, o, s),
      it.void.contains(s),
    }
  }

  /// G4. Below the minimum of 3.5 nothing is committed.
  action commit(p: Node, g: Group): bool = {
    val me = replicas.get((p, g))
    val c = cfgOf(p, g)
    val others = (if (flaw("uncounted")) c.insync else c.insync.union(me.proposed)).exclude(Set(p))
    val own = if (flaw("unflushed")) me.log.length() else me.flushed
    val point = others.fold(own, (x, m) => least(x, me.acked.get(m)))
    val was = ghost.committed.get(g)
    val now = me.log.slice(0, point)
    val grows = point > was.length()
    val agree = if (grows) now.slice(0, was.length()) == was else was.slice(0, point) == now
    val fresh = (was.length() + 1).to(point)
    all {
      acting(p, g),
      point > me.commit,
      c.insync.size() >= MinInSync or flaw("commit-below"),
      becomes(maps, seen, nodes, replicas.set((p, g), { ...me, commit: point }), net,
              { ...ghost,
                committed: if (grows) ghost.committed.set(g, now) else ghost.committed,
                forked: ghost.forked or not(agree),
                fewest: fresh.fold(ghost.fewest, (x, s) => least(x, holders(g, now, s).size())),
                short: ghost.short or
                  fresh.exists(s => others.union(Set(p)).exists(m => not(keeps(g, m, now, s)))) }),
    }
  }

  /// G8.
  action serve(p: Node, g: Group): bool = {
    val me = replicas.get((p, g))
    all {
      acting(p, g),
      me.phase == "starting",
      flaw("serve-early") or (me.commit == me.log.length() and me.applied == me.commit),
      stores(p, g, { ...me, phase: "serving" }),
    }
  }

  /// 3.5. Only a primary that serves knows the commit point of the group.
  /// One that is still starting may have less committed than the primary
  /// before it had, so the learner has to hold its whole log. A learner
  /// that is being backfilled is not proposed (4.1): the primary has its
  /// word for it, in the acknowledgement.
  action propose(p: Node, g: Group, l: Node): bool = {
    val me = replicas.get((p, g))
    val c = cfgOf(p, g)
    val upTo = if (me.phase == "serving" or flaw("propose-early")) me.commit else me.log.length()
    val ask = { group: g, epoch: c.epoch, learner: l }
    all {
      acting(p, g),
      c.learners.contains(l),
      not(me.proposed.contains(l)),
      me.acked.get(l) >= upTo or flaw("propose-behind"),
      me.explicit.contains(l) or flaw("promote-scanning"),
      becomes(maps, seen, nodes,
              replicas.set((p, g), { ...me, proposed: me.proposed.union(Set(l)) }),
              { ...net, promotes: net.promotes.union(Set(ask)) },
              ghost),
    }
  }

  /// 4.4: a backfilled log starts where the primary's does, so that the
  /// learner knows the same requests as the primary (3.7).
  def latestBase(r: Replica): int =
    if (flaw("base-uncommitted")) r.log.length()
    else if (flaw("base-late")) r.commit
    else r.base

  /// 4.4: the primary offers a learner a backfill.
  action offerAt(p: Node, g: Group, l: Node, b: int): bool = {
    val me = replicas.get((p, g))
    val c = cfgOf(p, g)
    all {
      acting(p, g),
      c.learners.contains(l),
      b > 0,
      b >= me.base,
      b <= latestBase(me),
      becomes(maps, seen, nodes, replicas,
              { ...net, starts: net.starts.union(Set({
                  group: g, epoch: c.epoch, to: l,
                  base: b, baseEpoch: if (b == 0) -1 else me.log[b - 1].epoch,
                  prefix: me.log.slice(0, b),
                })) },
              ghost),
    }
  }

  action offer(p: Node, g: Group, l: Node): bool = {
    val me = replicas.get((p, g))
    nondet b = me.base.to(latestBase(me)).oneOf()
    offerAt(p, g, l, b)
  }

  pure def seqOf(log: List[Entry], r: Req): int =
    range(0, log.length()).foldl(0, (s, i) => if (log[i].req == r) i + 1 else s)

  /// G6: the answer to a client, also to one that asks again (3.7).
  action reply(p: Node, g: Group, r: Req): bool = {
    val me = replicas.get((p, g))
    val s = seqOf(me.log, r)
    all {
      acting(p, g),
      me.phase == "serving",
      s > me.base,
      s <= me.commit or flaw("reply-early"),
      not(ghost.replied.contains((g, r))),
      becomes(maps, seen, nodes, replicas, net,
              { ...ghost, replied: ghost.replied.union(Set((g, r))) }),
    }
  }

  // --------------------------------------------------------------- replicas

  /// G5.
  action apply(n: Node, g: Group): bool = {
    val me = replicas.get((n, g))
    all {
      nodes.get(n).alive,
      me.applied < me.commit,
      stores(n, g, applyNext(me)),
    }
  }

  /// 4.3: a replica may drop the oldest entries it has applied.
  def trimmable(r: Replica): int = if (flaw("trim-unapplied")) r.commit else r.applied

  /// The clients that sent the entries have given up by then (3.7).
  action trimTo(n: Node, g: Group, t: int): bool = {
    val me = replicas.get((n, g))
    val gone = (me.base + 1).to(t).map(s => (g, me.log[s - 1].req))
    all {
      nodes.get(n).alive,
      t > me.base,
      t <= trimmable(me),
      becomes(maps, seen, nodes,
              replicas.set((n, g), { ...me, base: t, applied: most(me.applied, t) }),
              net,
              { ...ghost,
                expired: if (flaw("trim-early")) ghost.expired else ghost.expired.union(gone) }),
    }
  }

  action trim(n: Node, g: Group): bool = {
    val me = replicas.get((n, g))
    nondet t = (me.base + 1).to(trimmable(me)).oneOf()
    trimTo(n, g, t)
  }

  /// 4.4. A learner starts its log again only where the log it has cannot
  /// be joined to the primary's: beyond its end, or where it holds another
  /// entry. Any other offer is stale, or was not needed. What the learner
  /// holds is unscanned from then on.
  action adopt(s: Start): bool = {
    val me = replicas.get((s.to, s.group))
    val joins =
      if (s.base > me.log.length()) false
      else me.log[s.base - 1].epoch == s.baseEpoch
    all {
      nodes.get(s.to).alive,
      cfgOf(s.to, s.group).epoch == s.epoch,
      flaw("adopt-any") or (s.base > me.base and not(joins)),
      becomes(maps, seen, nodes,
              replicas.set((s.to, s.group), {
                ...me,
                log: s.prefix, base: s.base, nopay: Set(), void: Set(), flushed: s.base,
                applied: s.base, commit: s.base, matched: s.base,
                unscanned: Objs,
              }),
              { ...net, acks: net.acks.union(Set({
                  group: s.group, epoch: s.epoch, from: s.to, end: s.base,
                  explicit: Objs == Set(),
                })) },
              { ...ghost, adopted: ghost.adopted.union(Set((s.to, s.group))) }),
    }
  }

  /// 4.5: the store knows exactly what it lost.
  action damage(n: Node, g: Group, o: Obj): bool = {
    val me = replicas.get((n, g))
    all {
      nodes.get(n).alive,
      not(me.missing.contains(o)),
      me.data.get(o) != [],
      stores(n, g, {
        ...me,
        data: me.data.set(o, [-(me.log.length() + 1)].concat(me.data.get(o))),
        missing: me.missing.union(Set(o)),
      }),
    }
  }

  /// What from gives of o, as its replica stands.
  def piece(from: Node, g: Group, o: Obj): Piece = {
    val it = replicas.get((from, g))
    { group: g, from: from, obj: o, data: it.data.get(o), asOf: it.applied }
  }

  /// 4.1: a replica gives another only what it holds whole. It is asked by
  /// one that lacks the object.
  action give(from: Node, g: Group, o: Obj): bool = all {
    nodes.get(from).alive,
    not(lacks(replicas.get((from, g)), o)) or flaw("fetch-missing"),
    Nodes.exists(n => n != from and lacks(replicas.get((n, g)), o)),
    not(net.pieces.contains(piece(from, g, o))),
    becomes(maps, seen, nodes, replicas,
            { ...net, pieces: net.pieces.union(Set(piece(from, g, o))) },
            ghost),
  }

  /// Whether p is what my log gives its object (G5, G12, 4.3): I have
  /// applied as far as the sender had, the sender had applied all that my
  /// log no longer holds, and I have applied no entry to the object since.
  /// ahead names the flaw that lets a piece in before my log is there.
  def fits(me: Replica, p: Piece, ahead: str): bool = and {
    p.asOf <= me.applied or flaw(ahead),
    p.asOf >= me.base or flaw("scan-behind"),
    versionAt(me.log, me.base, me.applied, p.obj) <= p.asOf or flaw("fetch-old"),
  }

  action fetch(n: Node, p: Piece): bool = {
    val me = replicas.get((n, p.group))
    all {
      nodes.get(n).alive,
      net.pieces.contains(p),
      n != p.from,
      lacks(me, p.obj),
      fits(me, p, "fetch-ahead"),
      becomes(maps, seen, nodes,
              replicas.set((n, p.group), {
                ...me,
                data: me.data.set(p.obj, p.data),
                missing: me.missing.exclude(Set(p.obj)),
                unscanned: me.unscanned.exclude(Set(p.obj)),
              }),
              net,
              { ...ghost, fetched: ghost.fetched.union(Set((n, p.group))) }),
    }
  }

  /// 4.4: the scan finds the same version here as there, and nothing is
  /// fetched. That says nothing about data that is known to be lost.
  action confirm(n: Node, p: Piece): bool = {
    val me = replicas.get((n, p.group))
    all {
      nodes.get(n).alive,
      net.pieces.contains(p),
      n != p.from,
      me.unscanned.contains(p.obj),
      not(me.missing.contains(p.obj)) or flaw("confirm-missing"),
      fits(me, p, "confirm-ahead"),
      version(me.data.get(p.obj)) == version(p.data) or flaw("confirm-any"),
      stores(n, p.group, {
        ...me,
        missing: me.missing.exclude(Set(p.obj)),
        unscanned: me.unscanned.exclude(Set(p.obj)),
      }),
    }
  }

  /// For the tests: the append that m can take, the backfill it is offered,
  /// and m's acknowledgement in the epoch the group is in.
  action deliver(m: Node, g: Group): bool = {
    nondet a = net.appends.filter(a => a.to == m and a.group == g and taken(a).ok).oneOf()
    receive(a)
  }

  action begin(l: Node, g: Group): bool = {
    nondet s = net.starts.filter(s => s.to == l and s.group == g).oneOf()
    adopt(s)
  }

  action hear(m: Node, g: Group): bool = {
    nondet k = net.acks
      .filter(k => k.from == m and k.group == g and k.epoch == cfgNow(g).epoch and news(k))
      .oneOf()
    acknowledged(k)
  }

  // ------------------------------------------------------------------ steps

  action init = {
    val c = {
      epoch: 0, primary: InitPrimary, insync: InitInSync, learners: Set(),
      last: InitPrimary, lastInc: 1, released: -1,
    }
    all {
      maps' = [{
        nodes: Nodes.mapBy(n => { inc: 1, up: true }),
        groups: Groups.mapBy(g => c),
        by: "init",
      }],
      seen' = Nodes.mapBy(n => 0),
      nodes' = Nodes.mapBy(n => { alive: true, inc: 1, applied: 0, lease: false }),
      replicas' = tuples(Nodes, Groups).mapBy(k => {
        log: [], base: 0, nopay: Set(), void: Set(), flushed: 0, applied: 0,
        data: Objs.mapBy(o => []), missing: Set(), unscanned: Set(),
        commit: 0, matched: 0,
        phase: if (k._1 == InitPrimary) "starting" else "none",
        acked: Nodes.mapBy(m => 0), explicit: Set(), proposed: Set(),
      }),
      net' = { appends: Set(), acks: Set(), promotes: Set(), starts: Set(), pieces: Set() },
      ghost' = {
        committed: Groups.mapBy(g => []), forked: false, fewest: Nodes.size(),
        replied: Set(), expired: Set(), adopted: Set(), fetched: Set(), short: false,
      },
    }
  }

  /// What goes wrong.
  action trouble = {
    nondet n = Nodes.oneOf()
    nondet g = Groups.oneOf()
    nondet o = Objs.oneOf()
    any { crash(n), expire(n), markDown(n), damage(n, g, o) }
  }

  /// What the authority decides.
  action change = {
    nondet n = Nodes.oneOf()
    nondet g = Groups.oneOf()
    any {
      restart(n), markUp(n), release(g), name(g, n),
      shrink(g, n), addLearner(g, n), remove(g, n), promote,
    }
  }

  /// What nodes do. A message that would be refused is not delivered: the
  /// state would be the same.
  action work = any {
    { nondet n = Nodes.filter(n => nodes.get(n).alive).oneOf()
      any { heartbeat(n), learn(n) } },
    { nondet g = Groups.oneOf()
      nondet p = Nodes.filter(n => acting(n, g)).oneOf()
      nondet m = Nodes.oneOf()
      nondet r = Reqs.oneOf()
      any {
        write(p, g, r), reply(p, g, r), send(p, g, m),
        commit(p, g), serve(p, g), propose(p, g, m), offer(p, g, m),
      } },
    { nondet a = net.appends.filter(a => nodes.get(a.to).alive and taken(a).ok).oneOf()
      receive(a) },
    { nondet k = net.acks.oneOf()
      acknowledged(k) },
    { nondet s = net.starts.oneOf()
      adopt(s) },
    { nondet g = Groups.oneOf()
      nondet n = Nodes.filter(n => nodes.get(n).alive).oneOf()
      nondet o = Objs.oneOf()
      any { apply(n, g), flush(n, g), give(n, g, o) } },
    { nondet n = Nodes.filter(n => nodes.get(n).alive).oneOf()
      nondet p = net.pieces.filter(p => {
        val me = replicas.get((n, p.group))
        lacks(me, p.obj) and (fits(me, p, "fetch-ahead") or fits(me, p, "confirm-ahead"))
      }).oneOf()
      any { fetch(n, p), confirm(n, p) } },
  }

  /// What time does to a log.
  action age = {
    nondet g = Groups.oneOf()
    nondet n = Nodes.oneOf()
    trim(n, g)
  }

  action step = any { trouble, change, work, age }

  /// The same steps, for the simulator: with trouble as likely as work it
  /// seldom gets far.
  action calm = {
    nondet dice = 0.to(19).oneOf()
    any {
      all { dice == 0, trouble },
      all { dice <= 2, change },
      all { dice == 3, age },
      work,
    }
  }

  /// As calm, with damage for trouble: what G9 is for takes a replica that
  /// has lost an object, which the trouble of calm seldom leaves in time.
  action sore = {
    nondet dice = 0.to(19).oneOf()
    nondet n = Nodes.oneOf()
    nondet g = Groups.oneOf()
    nondet o = Objs.oneOf()
    any {
      all { dice <= 1, damage(n, g, o) },
      work,
    }
  }

  // ------------------------------------------------------------- invariants

  def serves(n: Node, g: Group): bool = and {
    nodes.get(n).alive,
    nodes.get(n).lease,
    replicas.get((n, g)).phase != "none",
  }

  pure def isPrefix(a: List[Entry], b: List[Entry]): bool =
    a.length() <= b.length() and b.slice(0, a.length()) == a

  /// I1.
  invariant oneServes =
    Groups.forall(g => Nodes.filter(n => serves(n, g)).size() <= 1)

  /// I2.
  invariant logsMatch =
    Groups.forall(g => tuples(Nodes, Nodes).forall(k => {
      val x = replicas.get((k._1, g)).log
      val y = replicas.get((k._2, g)).log
      x.indices().forall(i =>
        if (i >= y.length()) true
        else x[i].epoch != y[i].epoch or x.slice(0, i + 1) == y.slice(0, i + 1))
    }))

  /// I3: what was committed is durable on every in-sync member of the
  /// configuration the group has now, and no commit point contradicts it.
  invariant committedStays = and {
    not(ghost.forked),
    Groups.forall(g => cfgNow(g).insync.forall(m => {
      val r = replicas.get((m, g))
      isPrefix(ghost.committed.get(g), r.log.slice(0, r.flushed))
    })),
  }

  /// G2 never has to refuse: no append asks a replica to drop an entry at or
  /// below the commit point the replica knows.
  invariant keepsCommitted =
    net.appends.forall(a =>
      not(taken(a).ok) or taken(a).cut >= replicas.get((a.to, a.group)).commit)

  /// I4, and what a replica takes for committed is committed.
  invariant appliedIsCommitted =
    tuples(Nodes, Groups).forall(k => {
      val r = replicas.get(k)
      val c = ghost.committed.get(k._2)
      and {
        r.base <= r.applied,
        r.applied <= r.commit,
        r.commit <= r.flushed,
        r.commit <= c.length(),
        r.log.slice(0, r.commit) == c.slice(0, r.commit),
      }
    })

  /// I5, with I1 and G6: the one node that serves has the whole committed
  /// log committed, so a read that waits for it to be applied (3.4) sees
  /// every write that was answered and nothing that can be taken back.
  invariant servesAllCommitted =
    tuples(Nodes, Groups).forall(k => {
      val r = replicas.get(k)
      (serves(k._1, k._2) and r.phase == "serving") implies
        r.commit == ghost.committed.get(k._2).length()
    })

  /// I6.
  invariant requestOnce =
    tuples(Nodes, Groups).forall(k => {
      val log = replicas.get(k).log
      log.indices().forall(i => log.indices().forall(j => i == j or log[i].req != log[j].req))
    })

  /// I7.
  invariant inSyncSets =
    maps.indices().forall(e => Groups.forall(g => {
      val c = maps[e].groups.get(g)
      and {
        c.insync.size() > 0,
        c.insync.intersect(c.learners) == Set(),
        c.primary == NoNode or c.insync.contains(c.primary),
        if (e == 0 or c.primary == NoNode) true
        else {
          val was = maps[e - 1].groups.get(g)
          was.primary == c.primary or was.insync.contains(c.primary)
        },
      }
    }))

  /// I8, and I9 for what a fetch takes: the data a replica holds for an
  /// object that is not in its missing set, and that no backfill has still
  /// to reach, is what the entries it has applied give the object.
  invariant objectsRight =
    tuples(Nodes, Groups).forall(k => {
      val r = replicas.get(k)
      Objs.forall(o =>
        lacks(r, o) or r.data.get(o) == contentAt(ghost.committed.get(k._2), r.applied, o))
    })

  /// I10.
  invariant epochsGrow = and {
    Nodes.forall(n => nodes.get(n).applied <= epoch),
    maps.indices().forall(e => Groups.forall(g => {
      val c = maps[e].groups.get(g)
      if (e == 0) c.epoch == 0 else (c == maps[e - 1].groups.get(g) or c.epoch == e)
    })),
  }

  /// I11, of the in-sync members that are up.
  invariant placementKeepsCopies =
    maps.indices().forall(e => Groups.forall(g =>
      if (e == 0 or not(Set("add", "promote", "remove").contains(maps[e].by))) true
      else {
        val copies = upInSync(maps[e], g).size()
        copies >= upInSync(maps[e - 1], g).size() or copies >= Replicas
      }))

  /// I12, what the minimum of 3.5 is for: when an entry was committed, at
  /// least that many nodes held it with its data.
  invariant committedIsDurable = ghost.fewest >= MinInSync

  /// G6.
  invariant repliedIsCommitted =
    ghost.replied.forall(k => ghost.committed.get(k._1).select(x => x.req == k._2).length() == 1)

  /// I15: when a change to part of an object is committed, every replica
  /// that counted for it holds the object whole, or lost it since it took
  /// the change, or took the change when no replica held the object.
  invariant partsMeetWholes = not(ghost.short)

  /// I13: the primary that the map names is up.
  invariant primaryIsUp =
    Groups.forall(g => cfgNow(g).primary == NoNode or cur.nodes.get(cfgNow(g).primary).up)

  /// I14: a replica that is being backfilled is not in sync (4.1).
  invariant inSyncAreFilled =
    Groups.forall(g => cfgNow(g).insync.forall(m => replicas.get((m, g)).unscanned == Set()))

  /// I16: no change makes an in-sync set smaller than the minimum. With I3,
  /// a group that has the minimum in sync keeps that many nodes, known to
  /// the map, whose logs hold what was committed.
  invariant minimumStays =
    maps.indices().forall(e => Groups.forall(g => {
      val members = maps[e].groups.get(g).insync.size()
      e == 0 or members >= MinInSync or members >= maps[e - 1].groups.get(g).insync.size()
    }))

  // ----------------------------------------------------------- observations

  observation twoCommitted = Groups.exists(g => ghost.committed.get(g).length() >= 2)
  observation answered = ghost.replied.size() > 0
  observation primaryChanged =
    Groups.exists(g => cfgNow(g).primary != NoNode and cfgNow(g).primary != InitPrimary
      and ghost.committed.get(g).select(x => x.epoch == cfgNow(g).epoch).length() > 0)
  observation promoted = maps.indices().exists(e => maps[e].by == "promote")
  observation tailDropped =
    net.appends.exists(a =>
      taken(a).ok and taken(a).cut < replicas.get((a.to, a.group)).log.length())
  observation fetched = ghost.fetched.size() > 0
  observation pieceWaits =
    net.pieces.exists(p => Nodes.exists(n => {
      val r = replicas.get((n, p.group))
      n != p.from and lacks(r, p.obj) and r.applied < p.asOf
    }))
  observation trimmed = tuples(Nodes, Groups).exists(k => replicas.get(k).base > 0)
  observation backfilled = ghost.adopted.size() > 0
  observation backfilledInSync =
    ghost.adopted.exists(k => cfgNow(k._2).insync.contains(k._1))
  observation backfilledLeads =
    ghost.adopted.exists(k =>
      cfgNow(k._2).primary == k._1 and replicas.get(k).phase == "serving")
  observation unfound =
    Groups.exists(g => Objs.exists(o =>
      cfgNow(g).insync.forall(m => replicas.get((m, g)).missing.contains(o))))
  observation tookUnfound =
    tuples(Nodes, Groups).exists(k => {
      val r = replicas.get(k)
      r.void.exists(s => s <= r.commit)
    })
}
