# Verification

Status: *proposed*.

Evidence comes before features, and each layer has its own. One model of
the store is shared by the store's tests and the simulator.

## 1. Specification

Written before the group code, checked by a model checker.

- **What it covers.** The group protocol with its configuration changes,
  recovery and missing sets (sections 3 to 5 of
  [protocol.md](protocol.md)), over an abstract authority: an atomic
  sequence of map changes, plus leases with their timing. Raft itself is
  not specified again; our implementation of it is tested in the simulator.
- **Properties.** The invariants I1 to I15, and claim A for the leases.
  Linearizability (I5) is checked through its parts: one primary at a time,
  which holds every committed entry before it serves, and a request that
  takes effect once. The histories themselves are the simulator's to check.
- **Bounds.** Two or three nodes, one or two groups, two objects, three
  requests and up to fourteen changes of the map, with crashes, restarts,
  lost, repeated and reordered messages, lapsing leases, logs that are
  trimmed and local damage as actions.
- **Language.** Quint. It is typed and reads much like the
  Rust it describes; it has a simulator and a bounded model checker, and
  translates to TLA+ for TLC's exhaustive search. Its traces can be replayed
  against the Rust cores, which keeps the specification and the code from
  drifting apart.
- **Where.** `cluster/spec/`. Its README says what is modelled and how to
  run the checks.
- **Flaws.** A model that holds proves little if its invariants could not
  fail. Each rule that carries an invariant can be switched off, and the
  checks expect the invariant to break when it is.
- **State.** Two models are checked: the group protocol, in which a lease
  is a flag, and the leases with their clocks under a leader that changes.
  The simulator finds no run that breaks an invariant, and it breaks one
  for each of the 36 rules that can be switched off. In the smallest bound
  of the lease model Apalache finds no execution of up to twelve steps
  that breaks claim A. The group model is too large to search completely:
  before trimming and backfill were added to it, TLC visited 55 million
  states of its smallest bound, to a depth of about twenty steps, without
  finishing. Not modelled: the operator's overrides, the split of a group,
  the voters of the authority, and preconditions with the entries of
  refused operations. Nothing about progress is
  checked.

## 2. Deterministic simulator

The simulator runs the real cores, single-threaded, from a seed.

- **Virtual time**, with a rate error per node inside the bound, and pauses.
- **Virtual network**: delay, loss, duplication, reordering, partitions,
  also one-way.
- **Virtual stores**: the model `LocalStore`. Unflushed operations are lost
  at a crash. A store has several disks, so a dead disk, a media error and a
  slow disk are faults like any other.
- **Workload**: random operations on blobs and maps, while nodes join,
  drain, leave and are promoted, and pools change.

Checkers:

- linearizability of the history of each object;
- the invariants, asserted over the state of all nodes, which only a
  simulator can see at once;
- no acknowledged write lost;
- convergence: when faults stop, every group is served, every missing set
  empties, and replicas are identical.

A failing seed replays exactly. `cargo test` runs a few hundred seeds, and
the long runs are made by hand when a phase ends. Still to come: a job that
runs seeds on a schedule, and a tool that shrinks the fault schedule of a
seed that fails.

- **State.** The cores of the authority run under it, in `cluster/sim/`:
  Raft; the map, fed changes that a seed makes up; and the authority, which
  is the two together with the leases, the joins and the voters. For the
  authority a cluster grows from one node to as many as six while nodes
  crash, pause, stall on their disks and lose their links, on clocks that
  drift as far as the bound allows. After every event each node is held
  against the map that the log makes, and the nodes against each other:
  claim A, and that no two nodes would act as the primary of a group. When
  the faults end the cluster has to settle and to answer whoever asks, and
  once more after fewer than half of the voters have gone for good. So it
  is shown safe throughout and live at its quiet ends, not among the
  faults. Raft and the authority have each passed a million seeds, as
  release builds with debug assertions on.
  Where the group cores of phase 2 will be, the simulator stands in for
  them: a store raises its copies as its target has them, and a primary
  promotes the learners that it would have filled and lets go of a group
  that placement takes from it. At the quiet ends every group then has to
  have the target that placement gives it, and no step may be left to take
  for a group whose primary lives; 200 000 seeds have passed so. Three
  scenarios are an operator's steps under the same faults, with a rest
  after each step (`operator.rs`): a cluster grows from one node to three
  and shrinks back, its three copies placed at every rest as the table in
  architecture.md has them; of two stores with a witness one goes for
  good, and the other leads every group without anyone's doing; and of two
  stores without one, the store that has no vote changes nothing and
  serves nothing while the other is away. Each has passed 50 000 seeds. In
  the second the store is lost while nothing else is wrong: two copies are
  for one fault at a time (protocol.md, 3.5).
  The cores of a group, of a node and of a client run under it too
  (`cluster.rs`): one to three stores, with a witness beside two and
  perhaps beside three, each a node on a store in memory of its own, with
  a pool of two groups and three clients. The clients write, delete and
  read blobs and maps while messages are late, lost and repeated. The
  nodes have the faults of the authority's simulator: they crash, pause,
  stall and are cut off, for a moment or for longer than the map waits
  for them, and a crash leaves a store what it had flushed and a part of
  the rest. An operator drains a store and takes it back. So leases run
  out, nodes are marked down, groups go to other nodes, members are taken
  out of the in-sync sets where their groups commit without them, and
  primaries let groups go. After every event, what a primary has committed
  has to be durable on every member of the in-sync set, with its bytes
  (I12), and that set no smaller than the pool's minimum; no group may be
  left with fewer members in sync than that (I16); no replica may have
  applied more, or hold another entry in its place (I3, I4); no two nodes
  may lead a group at one time (I1); and a group has to be the same in one
  epoch to every node. When the faults end, every operation has to come to
  its outcome, and every group has to do what is asked of it then, and its
  members to hold the same objects (I8). The history is checked
  (`history.rs`). The logs are the order of the writes, so no order is
  searched for: every entry was asked for, once (I6); a write was answered
  after its entry was committed (G6); and a read was told its object as the
  entries left it at some point between its being asked and its being
  answered (I5). 200 000 seeds have passed so. A member that is taken out
  of an in-sync set stays out, since nothing brings a learner up to date
  yet. Two of the three scenarios run with groups and clients as well: the
  store that leads is lost and the other serves alone, and the store
  without a vote serves nothing while the other is away. A third is of the
  groups alone: with a pool that asks for both copies in sync, the store
  that is left takes the lost one out of no set and commits nothing, and
  goes on with both when the first is back. Each has passed 50 000 seeds.
- **Flaws.** As for the specification, a run that passes proves little if
  it could not fail. So the code of a core is changed into code that
  breaks a rule, and a unit test has to fail. A tool, cargo-mutants, makes
  the changes that need no knowledge of the code, some fourteen hundred
  of them: one operator for another, the body of a function for a value.
  What it does not cover is written out in tables, each rule with the edit
  that breaks it, mostly a statement taken out, a value in the place of
  another or half of a condition. Those are about 350, most of them the
  authority's, the map's and the group's. The unit tests catch every rule
  of the tables and every change of the tool, but for a few of the tool's
  that break no rule and are listed with the reason. Both are in
  `cluster/rules`, which says how they are run, and both are run when a
  phase ends. The simulators are run against the tables too, which shows
  what they can see. Those of phase 1 noticed more than half of the rules
  of their cores within five thousand seeds, and the map's most. The
  authority's does not see stores that are copied or records that are
  damaged, which it does not make; rules that only cost time; or a wrong
  choice of voters or of targets, where it asks the code which choice is
  right. The scenarios see some of those choices, since they say where
  the copies and the votes are to be. The simulator of the cluster, its
  scenarios included, notices 57 of the 100 rules of the group, the node
  and the client. Of the 43 others, 20 only cost time or messages.
  Twenty stand behind another rule or change nothing that a client can
  tell: a read passes the lease twice, when it is taken and when it is
  answered, and a stale read shows only with both checks taken out,
  within a few hundred seeds then; and no run has a group with fewer
  members in sync than its pool asks for, so what such a group may not
  do is left to the unit tests and to the specification. The last three
  are a fault of a store, which the simulator does not make, and two
  rules that need a coincidence which five thousand seeds do not bring.
  Of the rules of the store in memory it notices those of flush and
  crash, 6 of 36: the rest are for learners, and what a store answers is
  held against a store of the same code.

## 3. The store

- **Differential tests.** Random operation sequences run against the model
  and against the native store on image files; results and final states
  must agree.
- **Crashes.** The same, killed at random points and reopened. The state
  must be one the model allows: every flushed operation present, and
  nothing out of order.
- **fsck.** Every test ends with a clean fsck. Each fsck error has a test
  that injects the corruption with kvdb and checks the repair.
- **Dead disks and media errors.** A device is removed from a multi-device
  instance under load; bits are flipped in data buckets. The report of what
  is missing must match the model exactly.
- **Background work.** copygc and reconcile run over object data under
  load, with tiering and compression.
- **ktest.** The module builds, and the existing tests pass with the feature
  off and on.

How, as proposed after the spikes:

- **A plan for a device**, set by a test, in the userspace port's block
  layer, where every bio passes. It fails reads or writes, before they
  are issued; it delays them; or it forgets writes until the device's
  next flush.
- **Tests in one process** format and open an instance on image files,
  run against the model, and end with fsck.
- **Crash tests** run the workload in a child process on devices that
  forget, kill it, reopen, and check the state against what the model
  allows for the operations that were acknowledged. A process killed on
  plain files tests less than it seems: every write that completed is in
  the file, flushed or not.
- **A stall report.** When nothing commits for some seconds, a test
  prints the journal, every transaction and the scheduler's state.

## 4. System tests

- Real daemons on loopback, with faults from a proxy or netem, `kill -9`
  and `SIGSTOP`.
- Several virtual machines under ktest, later.
- The same linearizability checker over histories recorded from real
  clients.
- S3: the pinned s3-tests subset, warp.
- Block: fio with verification, and filesystem tests in a guest on the
  device.

## 5. Proofs

`verus-proofs/` already holds proofs for parts of bcachefs. Candidates
here are the pure pieces: that the compiled placement keeps copies apart as
the policy says, that map deltas apply to the same map everywhere, the
ordered map's structure, log matching on the log type, and that wire
encoding round-trips. Proofs grow with the code and gate no phase.

## 6. What gates what

| Before | There must be |
|---|---|
| Group code | The specification, checked. |
| Closing a phase that changed a core | No change of cargo-mutants missed, and every rule of the tables caught (2, Flaws). |
| The node daemon on real disks | Simulator runs clean with growing, shrinking and faults. |
| The store reaching the integration branch | Differential and crash tests clean; fsck clean; a test for each fsck error. |
| The S3 gateway being called an MVP | The pinned s3-tests subset passing on three nodes with faults injected. |
| Any data anyone cares about | All of the above, and ids reserved upstream. |
