// -*- mode: Bluespec; -*-

// The bounds the models are checked in.

/// Three replicas of one group, in sync from the start.
module three {
  import group(
    Nodes = Set("a", "b", "c"),
    Groups = Set("g"),
    Reqs = Set("w1", "w2", "p1"),
    ObjOf = Map("w1" -> "x", "w2" -> "y", "p1" -> "x"),
    Partial = Set("p1"),
    Deletes = Set(),
    InitInSync = Set("a", "b", "c"),
    InitPrimary = "a",
    Replicas = 3,
    MinInSync = 2,
    MaxEpoch = 12,
    LeaseForWrites = true,
    Flaws = Set()
  ).* from "./group"

  def at(n: str): Replica = replicas.get((n, "g"))

  /// Of the appends that n can take, the one with p's commit point.
  action catchUp(p: str, n: str): bool = {
    nondet a = net.appends
      .filter(a => a.to == n and taken(a).ok and a.commit == at(p).commit)
      .oneOf()
    receive(a)
  }

  /// Of the appends that n can take, one that changes its log.
  action extend(n: str): bool = {
    nondet a = net.appends
      .filter(a => a.to == n and taken(a).ok and taken(a).rep.log != at(n).log)
      .oneOf()
    receive(a)
  }

  /// 3.3: a write, from the request to the answer.
  run writeTest =
    init
      .then(heartbeat("a"))
      .then(serve("a", "g"))
      .then(write("a", "g", "w1"))
      .then(flush("a", "g"))
      .then(sendFrom("a", "g", "b", 0, false))
      .then(sendFrom("a", "g", "c", 0, false))
      .then(deliver("b", "g"))
      .then(hear("b", "g"))
      .expect(at("a").commit == 0)
      .then(deliver("c", "g"))
      .then(hear("c", "g"))
      .then(commit("a", "g"))
      .then(apply("a", "g"))
      .then(reply("a", "g", "w1"))
      .expect(ghost.replied == Set(("g", "w1")) and ghost.fewest == 3)
      .expect(at("a").data.get("x") == [1])

  /// 2.4 and G2: a primary dies with an entry it had sent but not flushed.
  /// The next primary has it taken out of the set (3.5). It never saw the
  /// entry, and the replica that holds it drops it.
  run lostTail =
    init
      .then(heartbeat("a"))
      .then(serve("a", "g"))
      .then(write("a", "g", "w1"))
      .then(sendFrom("a", "g", "b", 0, false))
      .then(deliver("b", "g"))
      .then(crash("a"))
      .expect(at("a").log == [] and at("b").log == [{ epoch: 0, req: "w1" }])
      .then(markDownTo("a", Map("g" -> "c")))
      .expect(cfgNow("g").primary == "c" and cfgNow("g").insync == Set("a", "b", "c"))
      .then(shrink("g", "a"))
      .expect(cfgNow("g").insync == Set("b", "c"))
      .then(heartbeat("c"))
      .then(serve("c", "g"))
      .then(heartbeat("b"))
      .then(write("c", "g", "w2"))
      .then(flush("c", "g"))
      .then(sendFrom("c", "g", "b", 0, false))
      .then(deliver("b", "g"))
      .expect(at("b").log == [{ epoch: 2, req: "w2" }])
      .then(hear("b", "g"))
      .then(commit("c", "g"))
      .then(apply("c", "g"))

  run lostTailTest =
    lostTail.expect(ghost.committed.get("g") == [{ epoch: 2, req: "w2" }] and ghost.fewest == 2)

  /// 4.3 and 3.5: the node returns, gets the log without the payload, is
  /// promoted, and fetches what it lacks.
  run recoverTest =
    lostTail
      .then(restartTo("a", Map("g" -> "a")))
      .then(markUp("a"))
      .then(heartbeat("a"))
      .then(sendFrom("c", "g", "a", 0, true))
      .then(deliver("a", "g"))
      .expect(at("a").log == at("c").log and at("a").nopay == Set(1))
      .then(hear("a", "g"))
      .then(propose("c", "g", "a"))
      .then(promote)
      .expect(cfgNow("g").insync == Set("a", "b", "c"))
      .then(apply("a", "g"))
      .expect(at("a").missing == Set("y"))
      .then(give("c", "g", "y"))
      .then(fetch("a", piece("c", "g", "y")))
      .expect(at("a").missing == Set() and at("a").data.get("y") == [1])

  /// 4.6 and G9: every replica loses an object, the primary last and with a
  /// change to part of it in its log. The others do not take the change
  /// while the primary holds the object, and take it when nobody does: no
  /// fetch brings the object back, and the group would wait for good.
  run unfoundTest =
    init
      .then(heartbeat("a"))
      .then(serve("a", "g"))
      .then(write("a", "g", "w1"))
      .then(flush("a", "g"))
      .then(sendFrom("a", "g", "b", 0, false))
      .then(sendFrom("a", "g", "c", 0, false))
      .then(deliver("b", "g"))
      .then(hear("b", "g"))
      .then(deliver("c", "g"))
      .then(hear("c", "g"))
      .then(commit("a", "g"))
      .then(apply("a", "g"))
      .then(sendFrom("a", "g", "b", 1, false))
      .then(sendFrom("a", "g", "c", 1, false))
      .then(catchUp("a", "b"))
      .then(catchUp("a", "c"))
      .then(apply("b", "g"))
      .then(apply("c", "g"))
      .then(damage("b", "g", "x"))
      .then(damage("c", "g", "x"))
      .then(write("a", "g", "p1"))
      .then(flush("a", "g"))
      .then(sendFrom("a", "g", "b", 1, false))
      .then(sendFrom("a", "g", "c", 1, false))
      .expect(net.appends.forall(m => taken(m).rep.log == at(m.to).log))
      .then(damage("a", "g", "x"))
      .then(extend("b"))
      .expect(at("b").log.length() == 2 and at("b").void == Set(2))
      .then(hear("b", "g"))
      .then(extend("c"))
      .then(hear("c", "g"))
      .then(commit("a", "g"))
      .then(apply("a", "g"))
      .then(reply("a", "g", "p1"))
      .expect(ghost.committed.get("g").length() == 2 and not(ghost.short))
      .expect(at("a").missing == Set("x") and at("a").data.get("x") == [-3, 1])

  /// 3.5: all three fail, one after the other. Each stays in sync, so the
  /// group waits for any of them, and not for the one that failed last.
  run allDown =
    init
      .then(heartbeat("a"))
      .then(serve("a", "g"))
      .then(write("a", "g", "w1"))
      .then(flush("a", "g"))
      .then(sendFrom("a", "g", "b", 0, false))
      .then(sendFrom("a", "g", "c", 0, false))
      .then(deliver("b", "g"))
      .then(hear("b", "g"))
      .then(deliver("c", "g"))
      .then(hear("c", "g"))
      .then(commit("a", "g"))
      .then(crash("a"))
      .then(crash("b"))
      .then(crash("c"))
      .then(markDownTo("a", Map("g" -> "b")))
      .then(markDownTo("b", Map("g" -> "c")))
      .then(markDownTo("c", Map("g" -> "a")))

  /// The first to fail returns first. It is named, and holds what the three
  /// had committed.
  run alone =
    allDown
      .expect(cfgNow("g").primary == NoNode and cfgNow("g").insync == Set("a", "b", "c"))
      .then(restartTo("a", Map("g" -> "a")))
      .then(markUp("a"))
      .then(name("g", "a"))
      .then(heartbeat("a"))
      .expect(cfgNow("g").primary == "a")
      .expect(at("a").log == ghost.committed.get("g") and at("a").log.length() == 1)

  /// It has neither of the others taken out: the pool asks for two in sync,
  /// and one would be left.
  run aloneTest = alone.then(shrink("g", "b")).fail()

  /// When a second is back the third is taken out, and the two go on.
  run secondTest =
    alone
      .then(restartTo("b", Map("g" -> "a")))
      .then(markUp("b"))
      .then(shrink("g", "c"))
      .expect(cfgNow("g").insync == Set("a", "b"))
      .then(heartbeat("a"))
      .then(heartbeat("b"))
      .then(sendFrom("a", "g", "b", 0, false))
      .then(deliver("b", "g"))
      .then(hear("b", "g"))
      .then(commit("a", "g"))
      .then(apply("a", "g"))
      .then(serve("a", "g"))
      .then(write("a", "g", "w2"))
      .then(flush("a", "g"))
      .then(sendFrom("a", "g", "b", 1, false))
      .then(extend("b"))
      .then(hear("b", "g"))
      .then(commit("a", "g"))
      .then(apply("a", "g"))
      .then(reply("a", "g", "w2"))
      .expect(ghost.replied == Set(("g", "w2")) and ghost.fewest == 2)

  /// c is away for a write to x, returns, gets the entry without its
  /// payload and is promoted: in sync, and without x.
  run short =
    init
      .then(heartbeat("a"))
      .then(serve("a", "g"))
      .then(crash("c"))
      .then(markDownTo("c", Map("g" -> "a")))
      .then(shrink("g", "c"))
      .then(heartbeat("a"))
      .then(heartbeat("b"))
      .then(serve("a", "g"))
      .then(write("a", "g", "w1"))
      .then(flush("a", "g"))
      .then(sendFrom("a", "g", "b", 0, false))
      .then(deliver("b", "g"))
      .then(hear("b", "g"))
      .then(commit("a", "g"))
      .then(apply("a", "g"))
      .then(restartTo("c", Map("g" -> "a")))
      .then(markUp("c"))
      .then(heartbeat("c"))
      .then(sendFrom("a", "g", "c", 0, true))
      .then(deliver("c", "g"))
      .then(hear("c", "g"))
      .then(propose("a", "g", "c"))
      .then(promote)
      .then(heartbeat("a"))
      .then(heartbeat("b"))
      .then(heartbeat("c"))
      .then(serve("a", "g"))
      .then(apply("c", "g"))
      .expect(cfgNow("g").insync == Set("a", "b", "c") and at("c").missing == Set("x"))

  /// G9: the primary writes part of x all the same, and c does not take
  /// the entry while it has no x to apply it to. So it is not committed.
  run stalled =
    short
      .then(write("a", "g", "p1"))
      .then(flush("a", "g"))
      .then(sendFrom("a", "g", "b", 1, false))
      .then(deliver("b", "g"))
      .then(hear("b", "g"))
      .then(sendFrom("a", "g", "c", 1, false))
      .then(deliver("c", "g"))
      .then(hear("c", "g"))
      .expect(at("b").log.length() == 2 and at("c").log.length() == 1)
      .expect(at("a").acked.get("b") == 2 and at("a").acked.get("c") == 1)

  run stalledTest =
    stalled
      .then(commit("a", "g"))
      .fail()

  /// When c has fetched x it takes the entry, and applies it to the whole.
  run wholeTest =
    stalled
      .then(give("a", "g", "x"))
      .then(fetch("c", piece("a", "g", "x")))
      .then(extend("c"))
      .then(hear("c", "g"))
      .then(commit("a", "g"))
      .then(apply("a", "g"))
      .then(sendFrom("a", "g", "c", 2, false))
      .then(catchUp("a", "c"))
      .then(apply("c", "g"))
      .expect(at("c").data.get("x") == [1, 2] and not(ghost.short) and ghost.fewest == 2)

  /// The primary fails instead, and c leads. Its log holds nothing that it
  /// could not apply, so it serves at once. It does not write part of x
  /// either, while it has no x.
  run inherits =
    stalled
      .then(crash("a"))
      .then(markDownTo("a", Map("g" -> "c")))
      .then(shrink("g", "a"))
      .then(heartbeat("b"))
      .then(heartbeat("c"))
      .then(serve("c", "g"))

  run inheritsTest =
    inherits
      .then(write("c", "g", "p1"))
      .fail()

  /// The client asks again. c has fetched x by then, from b, and b drops
  /// what the old primary had sent it.
  run retriedTest =
    inherits
      .then(sendFrom("c", "g", "b", 1, false))
      .then(deliver("b", "g"))
      .then(hear("b", "g"))
      .then(apply("b", "g"))
      .then(give("b", "g", "x"))
      .then(fetch("c", piece("b", "g", "x")))
      .then(write("c", "g", "p1"))
      .then(flush("c", "g"))
      .then(sendFrom("c", "g", "b", 1, false))
      .then(extend("b"))
      .then(hear("b", "g"))
      .then(commit("c", "g"))
      .then(apply("c", "g"))
      .expect(at("c").data.get("x") == [1, 2] and at("b").log == at("c").log)
      .expect(not(ghost.short) and ghost.fewest == 2)
}

/// Two nodes, of which one is enough to write.
module two {
  import group(
    Nodes = Set("a", "b"),
    Groups = Set("g"),
    Reqs = Set("w1", "w2", "p1"),
    ObjOf = Map("w1" -> "x", "w2" -> "y", "p1" -> "x"),
    Partial = Set("p1"),
    Deletes = Set(),
    InitInSync = Set("a", "b"),
    InitPrimary = "a",
    Replicas = 2,
    MinInSync = 1,
    MaxEpoch = 12,
    LeaseForWrites = true,
    Flaws = Set()
  ).* from "./group"
}

/// One node that grows to three, and may shrink again.
module grow {
  import group(
    Nodes = Set("a", "b", "c"),
    Groups = Set("g"),
    Reqs = Set("w1", "w2", "p1"),
    ObjOf = Map("w1" -> "x", "w2" -> "y", "p1" -> "x"),
    Partial = Set("p1"),
    Deletes = Set(),
    InitInSync = Set("a"),
    InitPrimary = "a",
    Replicas = 3,
    MinInSync = 1,
    MaxEpoch = 14,
    LeaseForWrites = true,
    Flaws = Set()
  ).* from "./group"
}

/// One node of a pool that asks for two in sync, and a second that is
/// added: a group that starts below its minimum.
module under {
  import group(
    Nodes = Set("a", "b"),
    Groups = Set("g"),
    Reqs = Set("w1", "w2"),
    ObjOf = Map("w1" -> "x", "w2" -> "y"),
    Partial = Set(),
    Deletes = Set(),
    InitInSync = Set("a"),
    InitPrimary = "a",
    Replicas = 2,
    MinInSync = 2,
    MaxEpoch = 10,
    LeaseForWrites = true,
    Flaws = Set()
  ).* from "./group"

  /// 3.5: alone, the node takes no write.
  run aloneTest =
    init
      .then(heartbeat("a"))
      .then(serve("a", "g"))
      .then(write("a", "g", "w1"))
      .fail()

  /// With the second in sync the group writes, and commits on both.
  run joinedTest =
    init
      .then(heartbeat("a"))
      .then(addLearner("g", "b"))
      .then(heartbeat("a"))
      .then(heartbeat("b"))
      .then(sendFrom("a", "g", "b", 0, false))
      .then(deliver("b", "g"))
      .then(hear("b", "g"))
      .then(propose("a", "g", "b"))
      .then(promote)
      .expect(cfgNow("g").insync == Set("a", "b"))
      .then(heartbeat("a"))
      .then(heartbeat("b"))
      .then(serve("a", "g"))
      .then(write("a", "g", "w1"))
      .then(flush("a", "g"))
      .then(sendFrom("a", "g", "b", 0, false))
      .then(deliver("b", "g"))
      .then(hear("b", "g"))
      .then(commit("a", "g"))
      .expect(ghost.committed.get("g").length() == 1 and ghost.fewest == 2)
}

/// One node, and a second that is added when the first has trimmed its
/// log, and so has to be backfilled.
module fill {
  import group(
    Nodes = Set("a", "b"),
    Groups = Set("g"),
    Reqs = Set("w1", "w2", "p1"),
    ObjOf = Map("w1" -> "x", "w2" -> "y", "p1" -> "x"),
    Partial = Set("p1"),
    Deletes = Set(),
    InitInSync = Set("a"),
    InitPrimary = "a",
    Replicas = 2,
    MinInSync = 1,
    MaxEpoch = 10,
    LeaseForWrites = true,
    Flaws = Set()
  ).* from "./group"

  def at(n: str): Replica = replicas.get((n, "g"))

  /// 4.4: b's log starts where a's does.
  run offered =
    init
      .then(heartbeat("a"))
      .then(serve("a", "g"))
      .then(write("a", "g", "w1"))
      .then(flush("a", "g"))
      .then(commit("a", "g"))
      .then(apply("a", "g"))
      .then(trimTo("a", "g", 1))
      .expect(at("a").base == 1 and ghost.expired == Set(("g", "w1")))
      .then(addLearner("g", "b"))
      .then(heartbeat("a"))
      .then(serve("a", "g"))
      .then(heartbeat("b"))
      .then(offer("a", "g", "b"))
      .then(begin("b", "g"))
      .expect(at("b").base == 1 and at("b").unscanned == Set("x", "y"))
      .then(hear("b", "g"))

  /// 4.1: b is not promoted while the scan has objects to reach: its
  /// acknowledgement does not say that it knows what it is missing.
  run scanningTest = offered.then(propose("a", "g", "b")).fail()

  /// The scan finds y the same and fetches x. Then b is promoted.
  run joined =
    offered
      .then(give("a", "g", "y"))
      .then(confirm("b", piece("a", "g", "y")))
      .then(give("a", "g", "x"))
      .then(fetch("b", piece("a", "g", "x")))
      .expect(at("b").unscanned == Set() and at("b").data == at("a").data)
      .then(sendFrom("a", "g", "b", 1, false))
      .then(deliver("b", "g"))
      .then(hear("b", "g"))
      .then(propose("a", "g", "b"))
      .then(promote)
      .expect(cfgNow("g").insync == Set("a", "b"))

  run backfillTest = joined

  /// G5: a has applied a change to x that b has not. What a gives of x is
  /// ahead of b's log, and b does not take it.
  run ahead =
    offered
      .then(write("a", "g", "p1"))
      .then(flush("a", "g"))
      .then(commit("a", "g"))
      .then(apply("a", "g"))
      .then(give("a", "g", "x"))
      .expect(piece("a", "g", "x").asOf == 2 and at("b").applied == 1)

  run aheadTest = ahead.then(fetch("b", piece("a", "g", "x"))).fail()

  /// b takes it when its own log is there. The change did nothing to an
  /// object that the scan had not reached.
  run waitedTest =
    ahead
      .then(sendFrom("a", "g", "b", 1, false))
      .then(deliver("b", "g"))
      .then(apply("b", "g"))
      .expect(at("b").data.get("x") == [] and at("b").unscanned.contains("x"))
      .then(fetch("b", piece("a", "g", "x")))
      .expect(at("b").data.get("x") == [1, 2] and at("b").unscanned == Set("y"))

  run leads =
    joined
      .then(release("g"))
      .then(heartbeat("a"))
      .then(heartbeat("a"))
      .then(name("g", "b"))
      .then(heartbeat("b"))
      .then(serve("b", "g"))

  /// 3.7: b leads with the requests a held. It writes what is new,
  run leadsTest =
    leads
      .then(write("b", "g", "w2"))
      .then(flush("b", "g"))
      .then(heartbeat("a"))
      .then(sendFrom("b", "g", "a", 1, false))
      .then(deliver("a", "g"))
      .then(hear("a", "g"))
      .then(commit("b", "g"))
      .then(apply("b", "g"))
      .then(reply("b", "g", "w2"))
      .expect(ghost.replied == Set(("g", "w2")) and at("b").data.get("y") == [2])

  /// and it is not asked again for what a's log no longer held.
  run expiredTest = leads.then(write("b", "g", "w1")).fail()
}

/// As fill, with one object, which is written, changed in part and deleted.
module gone {
  import group(
    Nodes = Set("a", "b"),
    Groups = Set("g"),
    Reqs = Set("w1", "p1", "d1"),
    ObjOf = Map("w1" -> "x", "p1" -> "x", "d1" -> "x"),
    Partial = Set("p1"),
    Deletes = Set("d1"),
    InitInSync = Set("a"),
    InitPrimary = "a",
    Replicas = 2,
    MinInSync = 1,
    MaxEpoch = 10,
    LeaseForWrites = true,
    Flaws = Set()
  ).* from "./group"

  def at(n: str): Replica = replicas.get((n, "g"))

  /// b is backfilled from where a has x, and has none. Then a deletes x.
  run deleted =
    init
      .then(heartbeat("a"))
      .then(serve("a", "g"))
      .then(write("a", "g", "w1"))
      .then(flush("a", "g"))
      .then(commit("a", "g"))
      .then(apply("a", "g"))
      .then(trimTo("a", "g", 1))
      .then(addLearner("g", "b"))
      .then(heartbeat("a"))
      .then(serve("a", "g"))
      .then(heartbeat("b"))
      .then(offer("a", "g", "b"))
      .then(begin("b", "g"))
      .then(write("a", "g", "d1"))
      .then(flush("a", "g"))
      .then(commit("a", "g"))
      .then(apply("a", "g"))
      .then(give("a", "g", "x"))
      .expect(at("a").data.get("x") == [] and at("b").data.get("x") == [])
      .expect(piece("a", "g", "x").asOf == 2 and at("b").applied == 1)

  /// G12: a scan finds none on either side. But b's log has x until it has
  /// applied the delete, and b does not compare before.
  run comparedTest = deleted.then(confirm("b", piece("a", "g", "x"))).fail()

  /// The delete itself leaves b with the whole of x, which is none.
  run deletedTest =
    deleted
      .then(sendFrom("a", "g", "b", 1, false))
      .then(deliver("b", "g"))
      .then(apply("b", "g"))
      .expect(at("b").unscanned == Set() and at("b").data.get("x") == [])
}

/// Two groups on the same three nodes: they share incarnations, leases and
/// the epochs of the map.
module groups {
  import group(
    Nodes = Set("a", "b", "c"),
    Groups = Set("g", "h"),
    Reqs = Set("w1", "p1"),
    ObjOf = Map("w1" -> "x", "p1" -> "x"),
    Partial = Set("p1"),
    Deletes = Set(),
    InitInSync = Set("a", "b", "c"),
    InitPrimary = "a",
    Replicas = 3,
    MinInSync = 2,
    MaxEpoch = 12,
    LeaseForWrites = true,
    Flaws = Set()
  ).* from "./group"
}

/// Three replicas whose primaries write without a lease: 3.8 says that
/// acknowledged writes survive with any clocks.
module clockless {
  import group(
    Nodes = Set("a", "b", "c"),
    Groups = Set("g"),
    Reqs = Set("w1", "w2", "p1"),
    ObjOf = Map("w1" -> "x", "w2" -> "y", "p1" -> "x"),
    Partial = Set("p1"),
    Deletes = Set(),
    InitInSync = Set("a", "b", "c"),
    InitPrimary = "a",
    Replicas = 3,
    MinInSync = 2,
    MaxEpoch = 12,
    LeaseForWrites = false,
    Flaws = Set()
  ).* from "./group"
}

/// Two nodes, one request and two changes of the map: small enough to visit
/// every state.
module tiny {
  import group(
    Nodes = Set("a", "b"),
    Groups = Set("g"),
    Reqs = Set("w1"),
    ObjOf = Map("w1" -> "x"),
    Partial = Set(),
    Deletes = Set(),
    InitInSync = Set("a", "b"),
    InitPrimary = "a",
    Replicas = 2,
    MinInSync = 1,
    MaxEpoch = 2,
    LeaseForWrites = true,
    Flaws = Set()
  ).* from "./group"
}

/// A clock runs at half to full speed: rho is a third, and W = 2 D.
module leases {
  import lease(
    D = 3, W = 6, Slow = 1, Fast = 2, Terms = 3, Beats = 3, MaxTime = 14,
    Flaws = Set()
  ).* from "./lease"
}

/// The leader waits only as long as the lease lasts.
module leasesShortWait {
  import lease(
    D = 3, W = 3, Slow = 1, Fast = 2, Terms = 3, Beats = 3, MaxTime = 14,
    Flaws = Set()
  ).* from "./lease"
}

/// The same, small enough to visit every state.
module leasesSmall {
  import lease(
    D = 2, W = 4, Slow = 1, Fast = 2, Terms = 2, Beats = 2, MaxTime = 9,
    Flaws = Set()
  ).* from "./lease"
}
