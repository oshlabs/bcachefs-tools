# The specification

Quint models of [the protocol](../../doc/cluster/protocol.md). They are
checked before the protocol is coded, and a change to the protocol is made
here first. Rule and invariant numbers are the protocol's.

| File | What |
|---|---|
| `group.qnt` | The group protocol: the map and its epochs, primaries, in-sync sets and learners, the log and its commit point, its trimming, recovery from the log, backfill, missing sets. |
| `lease.qnt` | Leases with their clocks, under a leader that changes. |
| `models.qnt` | The bounds both are checked in, and scenarios as tests. |
| `check.sh` | Runs the checks. |

## What is modelled

- **The authority** is one sequence of maps. A command makes the next map in
  one step, so Raft is not modelled. Every command of protocol 2.2 that
  touches a group is there, but for a pool's policy; a shrink may happen
  whenever it leaves the group its minimum in sync and up, whoever asks.
- **A lease** is, in `group.qnt`, a flag. A node gets it with a heartbeat,
  which also brings it the current map, and loses it when its own clock says
  so, at the latest when the authority marks the node down. That last part
  is claim A. `lease.qnt` is where it is shown, with real time in ticks,
  clocks that run at different rates, and a command to mark the node down
  that is proposed by one leader and may be committed by the next.
- **Messages** are a set that only grows. Any message may be delivered at
  any time, and more than once; none has to be. An append carries any
  number of entries that follow one another in the primary's log. An
  acknowledgement does not say which start of its node sent it: one that
  a replica sent before a crash counts here, and not in the code.
- **A crash** loses what a node had not flushed, and everything it kept in
  memory: its role, what its replicas acknowledged, the commit point beyond
  what it applied.
- **An object** is the list of the writes its data reflects. A write
  replaces the object, changes part of it, or deletes it. A replica can
  lose an object (4.5), receive an entry without its payload (4.3), and
  fetch an object from another replica. What the other gives is a message
  as any other, and says how far its sender had applied its log: the
  replica takes it only when its own log is there (G5).
- **A log** loses its oldest entries when a replica trims what it has
  applied (4.3). A learner whose log cannot be joined to the primary's is
  backfilled (4.4): its log starts again where the primary's does, and
  each object it holds is unscanned until the scan has found it the same
  or fetched it. The list that stands for a log keeps the entries a
  replica no longer holds, since the invariants are about whole logs, but
  no rule reads them.
- **What a replica is missing** only the replica knows. It does not take
  an entry that changes part of an object it does not hold whole, unless
  the entry is committed or no replica of its group holds the object (G9,
  4.6), and its acknowledgement says whether it knows what it is missing
  (4.1). That no replica holds an object the model takes for known. A
  replica has the word of the others for it, which is of a moment: the
  simulator of the code is where that is checked.
- **Clients** are not modelled. Any request may reach a primary at any
  time, again and again, until some replica trims its entry: by then its
  client has given up (3.7). A primary knows the requests of the entries
  it holds.
- **What no node knows** is kept beside the state: the longest log prefix
  any primary committed, how many nodes held each entry when it was
  committed, the requests that were answered, those whose clients have
  given up, and whether a change to part of an object was committed with a
  replica that would not hold the object whole. The invariants compare the
  nodes with it.

Not modelled: the operator's overrides (3.5, 2.5), a pool's policy that
changes (3.5: the minimum is one for a run), splitting a group (6), the
voters of the authority (2.5), preconditions and the entries of refused
operations (3.3), the pieces that an object is fetched in (4.3), and
anything about progress. The models check safety only. The lease model
follows a node until it is marked down, not beyond.

## Invariants

| Protocol | In the model | Says |
|---|---|---|
| I1 | `oneServes` | At most one node acts as primary of a group under a lease. |
| I2 | `logsMatch` | Two logs that hold the same entry id are equal up to it. |
| I3 | `committedStays`, `keepsCommitted` | What was committed is durable on every in-sync member of the group's configuration, and no append asks a replica to drop it. |
| I4 | `appliedIsCommitted` | What a replica applied, or takes for committed, is committed. |
| I5 | `servesAllCommitted` | The node that serves has the whole committed log committed, so a read sees every answered write. |
| I6 | `requestOnce` | A request is in a log once. |
| I7 | `inSyncSets` | No in-sync set is empty, and a new primary was in sync before. |
| I8, I9 | `objectsRight` | The data a replica holds for an object outside its missing set is what the entries it has applied give the object. |
| I10 | `epochsGrow` | A group's epoch is the epoch of the map that changed it. |
| I11 | `placementKeepsCopies` | A placement step does not lower the in-sync copies on nodes that are up. |
| I12 | `committedIsDurable` | When an entry was committed, at least the minimum number of nodes held it with its data. |
| I13 | `primaryIsUp` | The primary that the map names for a group is a node the map says is up. |
| I14 | `inSyncAreFilled` | No in-sync member is being backfilled. |
| G6 | `repliedIsCommitted` | An answered request is committed. |
| I15 | `partsMeetWholes` | When a change to part of an object is committed, every replica that counted for it holds the object whole, or lost it since it took the change, or took the change when no replica held the object. |
| I16 | `minimumStays` | No change of a group makes its in-sync set smaller than the minimum. |
| Claim A | `downHasNoLease`, in `lease.qnt` | A node the map says is down holds no lease. |

I5 is linearizability, which these models do not state as such. Its parts
are here: one primary at a time (I1), which holds every committed entry
before it serves, and a request that takes effect once (I6). The histories
are for the simulator to check.

## Flaws

A model that holds proves little if its invariants could not fail. Each
name below, put in `Flaws`, switches one rule off, and `check.sh all`
expects the simulator to find a run that breaks an invariant. The last
column says which it finds. Most flaws are tried in the bound `three`;
`unflushed` and `resume` in `two`, the three about fetching and
`write-short` in `grow`, and those about trimming and backfill in `fill`,
where the simulator reaches them far sooner. `take-short` needs a replica
that has lost an object when a change to part of it arrives, which the
usual steps seldom leave: it is tried in `two` with the steps of `sore`,
whose only trouble is damage. `confirm-ahead` needs an object that is
deleted, which the bound `gone` has, and `commit-below` a group below its
minimum. No shrink leaves one there, so the bound `under` starts with one.

| Flaw | The rule it switches off | Breaks |
|---|---|---|
| `ack-log-end` | G3: an acknowledgement says how far the log equals the primary's, not where it ends | I3, I12 |
| `old-epoch` | G2, G7: a replica takes appends only in the epoch it is in | I2, I3, I12 |
| `take-short` | G9: a replica takes a change to part of an object, unless it is committed or the object is unfound, only when it holds the object whole | I15 |
| `write-short` | G9: so does the primary that appends it | I15 |
| `unflushed` | G4: the commit point is durable on the primary | I3, I4, I12 |
| `uncounted` | 3.5: a learner counts in G4 once its promotion is proposed | I3 |
| `commit-below` | 3.5: nothing is written or committed below the minimum | I12 |
| `serve-early` | G8: a new primary commits its log before it serves | I5 |
| `reply-early` | G6 | G6 |
| `retry` | 3.7: a request that is in the log is not appended again | I6 |
| `resume` | 2.4: a start gives the groups the node led a new epoch | I1, I2 |
| `lease` | Claim A | I1 |
| `fence` | P2 | I1 |
| `shrink-below` | 3.5: a member is taken out only if the minimum stays in sync and up | I16 |
| `heir-down` | 3.5: a group goes only to a member that the map says is up | I13 |
| `stale-proposal` | 2.2: a command names the epoch it was computed against | I3 |
| `propose-early` | 3.5: a primary that is still starting proposes only a learner that holds its whole log | I3 |
| `propose-behind` | 3.5: a learner is proposed when its log matches | I3 |
| `strip-any` | 4.3: only applied entries travel without their payload | I12, I15 |
| `fetch-ahead` | G5: a replica takes what it fetched only when it has applied its log as far as the sender had | I8 |
| `fetch-old` | 4.3: and only if it has applied no entry to the object after that point | I8 |
| `fetch-missing` | I9 | I8 |
| `remove-needed` | 5: an in-sync replica is removed once it is replaced | I11 |
| `trim-unapplied` | 4.3: a replica trims only entries it has applied | I8 |
| `trim-early` | 3.7: an entry stays while its request can be repeated | I6 |
| `base-late` | G10: a backfilled log starts where the primary's does | I6 |
| `base-uncommitted` | G10, with a start beyond the commit point | I4 |
| `adopt-any` | G11: a learner starts its log again only where it cannot be joined | I3, I14 |
| `scan-behind` | G12: the other replica has applied up to the start of the log here | I8 |
| `confirm-ahead` | G12: a scan record is compared only when the log here is applied as far as the sender's was | I8 |
| `confirm-any` | G12: the scan keeps an object only at the same version | I8 |
| `confirm-missing` | G12: equal versions say nothing for data recorded as lost | I8 |
| `promote-scanning` | 4.1: a replica that is being backfilled is not promoted | I14 |

Two rules of 3.5 have no flaw here: marking a node down gives a new epoch
also to the groups that it does not lead, and the authority promotes no
learner that is down. With a node that is marked down staying in the
in-sync sets, neither keeps an invariant. They keep a group from waiting
for a member it need not have, which is progress, and the models check
safety only. The same goes for half of the rule about a shrink: I16
counts the members that stay, up or down, and that they are up is what
lets the group go on.

In `lease.qnt`: `unconfirmed` (L2: a leader that was replaced
acknowledges a heartbeat that reached it afterwards), `acks-while-pending`
(L4: a leader acknowledges a node whose mark-down is in its log),
`hasty-leader` (L4: a new leader does not wait), and the bound
`leasesShortWait`, where the leader waits only as long as a lease lasts.
Each breaks claim A.

## Running

    npm ci
    ./check.sh          # about three minutes on 32 cores
    ./check.sh all      # every flaw, and Apalache: about an hour

Apalache needs the `java` on the path to be Java 17 or later; `JAVA_HOME`
is not looked at. Quint fetches Apalache and its own simulator into
`~/.quint` when they are first used.

The simulator tries random runs: `calm` is the step of `group.qnt` in
which trouble is rare enough for runs to get far, `sore` one whose only
trouble is damage, and `step` is the plain one, for a model checker. To
look at one run:

    node_modules/.bin/quint run models.qnt --main=three --step=calm \
        --max-steps=120 --seed=0x... --verbosity=3

`quint verify` checks every execution up to a number of steps with
Apalache, or every state with `--backend=tlc`. Only `leasesSmall` is
small enough for that to end soon; `tiny` is the bound to try the group
model with.
