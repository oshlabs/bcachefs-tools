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
  against the Rust cores, which shows whether the specification and the
  code have drifted apart.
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
  the voters of the authority, preconditions with the entries of refused
  operations, and the pieces that an object is fetched in. Nothing about
  progress is checked.
- **Traces.** When phase 2 ended, runs of the group model were replayed
  against the group core, once and by hand. Each step of a run is handed
  to replicas of the code on model stores, and after it their logs, what
  is durable, committed and applied, their objects and the learners that
  their primary proposes are compared with the model; for part of the
  runs, what they send and answer was also held against what the model
  allows. With crashes, restarts, leases that run out and changes of the
  group, 373 776 steps of 960 runs showed no difference. Entries without
  their payload, backfill, local damage and trimming were left out, and a
  run of the model never offers the code what it has to refuse. Two places
  are known where the model allows more than the code does. It proposes a
  learner as soon as no backfill is under way, where the code waits until
  the learner is complete (4.1 of protocol.md says why): 41 of the runs
  ended there. And its acknowledgements do not say which start of a node
  sent them. Beyond that, replaying says little about the code: of the 237
  rules of the group's table (section 2) it notices 35 at the most when
  they are broken, since most of them are about what the model leaves
  out. The driver is not in the tree (branch `spike/replay`, in
  `cluster/spike/replay`).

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

- **State.** The cores of the authority run under it, in
  `cluster/sim/`: Raft; the map, fed changes that a seed makes up; and
  the authority, which is the two together with the leases, the joins
  and the voters. For the authority a cluster grows from one node to as
  many as six while nodes crash, are stopped on purpose, pause, stall on
  their disks and lose their links, on clocks that drift as far as the
  bound allows. After every event each node is held against the map that
  the log makes, and the nodes against each other: claim A, and that no
  two nodes would act as the primary of a group. When the faults end the
  cluster has to settle and to answer whoever asks, and once more after
  fewer than half of the voters have gone for good. So it is shown safe
  throughout and live at its quiet ends, not among the faults. A leader
  of Raft is held to send an entry to a member once, and again only when
  the member has said that it does not hold what it was sent
  (protocol.md, 2.1). Now and then it hands the lead over; and on a
  network that loses nothing, in a scenario of its own, another node
  then leads the next term in a quarter of the least that an election
  waits, eight times in a run, with no leader in a term beside those.
  Raft and the authority have each passed a million seeds, as release
  builds with debug assertions on.
  Where the group cores would be, this simulator stands in for them: a
  store raises its copies as its target has them, and a primary promotes
  the learners that it would have filled and lets go of a group that
  another member is to lead before it. What they ask for has to be made
  unless the group has changed by then, and the map by itself is held to
  the same: a change that it would make for a primary, it has to make
  for as long as the group stays at its epoch (I17). At the quiet ends
  every group then has to have the target that placement gives it, and
  no step may be left to take for a group whose primary lives, so that
  each is led from where its target has it led; a million seeds have
  passed so. The pools of these runs have four groups at the most, and
  each start of a node draws how many changes it puts into a command
  when it leads, from one to four (protocol.md, 9). So what placement
  names goes into the map at once under one leader and with several
  commands under another, and about once in three runs something else
  changes what the targets depend on before the rest is written
  (protocol.md, 5). A leader that reads the targets anew for every
  command, or that writes the rest of a reading that is void, is
  noticed within five thousand seeds; while a command took 256 changes
  here as well, neither was. Three scenarios are an operator's steps
  under the same faults, with a rest after each step (`operator.rs`): a
  cluster grows from one node to three and shrinks back, its three
  copies placed at every rest as the table in architecture.md has them,
  and no store leading two groups more than another; of two stores with
  a witness one goes for good, and the other leads every group without
  anyone's doing; and of two stores without one, the store that has no
  vote changes nothing and serves nothing while the other is away. Each
  has passed a million seeds. In the second the store is lost while
  nothing else is wrong: two copies are for one fault at a time
  (protocol.md, 3.5).
  The cores of a group, of a node and of a client run under it too
  (`cluster.rs`): one to three stores, with a witness beside two and
  perhaps beside three, each a node on a store in memory of its own, with
  one disk or two, with a pool of two groups that wants a copy on every
  store or on fewer, and three clients. The clients write, delete and
  read blobs and maps while messages are late, lost and repeated. One
  write in three expects something of its object, and one batch in two
  of a key or two: that it is absent, present, or at a version that it had
  (3.3). The nodes have the faults of the authority's simulator: they
  crash, pause, stall and are cut off, for a moment or for longer than the
  map waits for them, and a crash leaves a store what it had flushed and a
  part of the rest. The disks have theirs: one dies, but not the last of
  its store, an empty one takes the place of one that died, and a blob
  meets a media error. An operator drains a store and takes it back, and in
  half of the runs that have a witness the last store joins while that
  goes on. So leases run out, nodes are marked down, groups go to other
  nodes, members are taken out of the in-sync sets where their groups
  commit without them, and primaries let groups go. A member that was
  taken out is a learner when it is back: it is sent the entries that it
  missed, without their bytes, asks the other replicas in turn for the
  objects that they touch, and is promoted when it holds them. What the
  disks of a store lose its replicas ask the others for in the same way,
  a member in sync and a primary as well. An object comes in pieces of
  twelve bytes, fewer than most have: it is put together from several,
  of more than one replica and as of more than one entry, and is begun
  anew when a crash or a fault has taken what was filled (4.3). What none
  of them holds is unfound, and a read of it fails with an error of its own
  until a client puts or deletes the object (4.6). The logs are kept short:
  four entries, and those that a client may still ask for again. In half of
  the runs the clients give up after little more than a second, and a
  store that was away for a few seconds is behind what the others have
  kept. It begins its logs again where the primary's begin, and holds the
  names that it has against the primary's (4.4). The time for which the
  nodes keep an entry is the least that 3.7 allows, so that a request
  which comes later than is argued there is written twice, and the
  history shows it. Placement takes its steps with the groups themselves:
  a store that it gives a replica fills it as a learner, a store that is
  to keep more copies on its own disks makes them and says so, and a
  store drops the replica that placement takes from it (5). The
  targets of the two groups go into the map with one command or with
  two, as the start of the leader has drawn. A node may have three
  objects under way at a time, fewer than its two replicas ask for,
  and a primary four reads at its store (3.4). After every event, what
  a primary has committed has to be durable on every member of the in-sync
  set, in its log with the bytes or applied (I12), but for a member whose
  replica the map has taken from it since, and that set no smaller than the
  pool's minimum; no group may be left with fewer members in sync than that
  (I16); what a primary asks for its group, or a store of its
  copies, may be refused only because the group has changed (I17);
  no replica may have applied more, or hold another entry in its
  place (I3, I4); what a replica holds of an object, unless it lists the
  object as missing or a backfill has yet to reach it, has to be what the
  entries that it has applied make of it (I8); a member in sync may list
  only what a fault took from it and it has not got back, and may be in no
  backfill, on a store that runs or on one whose node is down (4.1, I14); it
  may have taken no change of part of a blob that it is missing, unless it
  lost the blob with the entry in its log or the blob is unfound to it (G9);
  what it took as unfound no other member in sync may hold, unless that
  one got it as a piece since, which a few runs in a million show (4.6);
  a client may be told that an object is unfound only if a fault took it
  from a replica; the map may have no more copies of a member than its
  store keeps (5); a node may have no more objects under way than its
  bound (4.3); no two nodes may lead a group at one time (I1); and a
  group has to be the same in one epoch to every node. When the faults
  end, an empty disk takes the place of each that died, and every
  operation has to come to its outcome. Every member in sync has to come
  to hold what another member of its group holds, and a client deletes
  what none of them holds, as an operator would who has nothing to bring
  it back from. With nothing asked of them the groups have to come to be
  where placement has them, and every replica to be in sync: a group that
  nobody writes to has to get there as well. Then every group has to do
  what is asked of it, every replica has to hold the same objects, and no
  store may keep a replica or a copy that the map does not give it. No
  run may have more than 100 000 events in a millisecond, which machines
  that answer each other with ever more messages come to; the most that
  these runs have is some nine hundred. The history is checked
  (`history.rs`). The logs are the order of the writes, so no order is
  searched for: every entry was asked for, once (I6); a write was
  answered after its entry was committed (G6); its entry is a refusal
  exactly when the object, as the entries before it left it, was not
  what the write expects (3.3); and a read was told its object as the
  entries left it at some point between its being asked and its being
  answered (I5). A million seeds have passed so. The scenarios run with
  groups and clients as well. A cluster grows from one store to three
  and shrinks under load: a pool of one copy or of two begins on one
  store, which has two disks and keeps both copies while it is alone; a
  store that joins is given its share, and a store that leaves is
  drained, stopped when the map has it with no replica and no vote, and
  removed. After each step every group has its copies where placement
  has them, in sync, no store leads two groups more than another, and
  the store that left holds nothing. The cluster ends on the store that
  it began on. Of two stores with a witness, each has come to lead a
  group; then one is lost and the other serves alone, and when the first
  is back it is filled and in sync again, from the log, or by a backfill
  when it was away until the other had dropped what follows its last
  entries, and leads its group again. Of two stores without one, the
  store without a vote serves nothing while the other is away. One is of
  the groups alone: with a pool that asks for both copies in sync, the
  store that is left takes the lost one out of no set and commits
  nothing, and goes on with both when the first is back. In another the
  first stays away, and the operator has the pool commit with one store:
  the second has the first taken out and goes on alone, the minimum is
  not raised while a group has one member, and it is when the first is
  back and in sync. And one is of the disks: of three stores with a copy
  each, a disk dies on one that has two, and is replaced; then a disk of
  one that leads a group; then a blob meets a media error on each store
  in turn. No client is told that an object is unfound, and in the end
  no replica is missing anything: a disk that dies under single local
  copies heals from the other stores. Each has passed 100 000 seeds.
- **Flaws.** As for the specification, a run that passes proves little if
  it could not fail. So the code of a core is changed into code that
  breaks a rule, and a unit test has to fail. A tool, cargo-mutants, makes
  the changes that need no knowledge of the code, some two thousand
  of them: one operator for another, the body of a function for a value.
  What it does not cover is written out in tables, each rule with the edit
  that breaks it, mostly a statement taken out, a value in the place of
  another or half of a condition. Those are some 670, most of them the
  group's, the authority's and the map's. The unit tests catch every rule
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
  scenarios included, noticed 57 of the 100 rules that the group, the
  node and the client had before a replica that returns was brought up to
  date. Of the 43 others, 20 only cost time or messages.
  Twenty stand behind another rule or change nothing that a client can
  tell: a read passes the lease twice, when it is taken and when it is
  answered, and a stale read shows only with both checks taken out,
  within a few hundred seeds then; and no run has a group with fewer
  members in sync than its pool asks for, so what such a group may not
  do is left to the unit tests and to the specification. The last three
  are a fault of a store, which the simulator did not make then, and two
  rules that need a coincidence which five thousand seeds do not bring.
  Of the 36 rules that the store in memory had then it noticed those of
  flush and crash, 6: what a store answers is held against a store of the
  same code. The rules written since, of the log that is sent from where
  it joins, of the objects that are fetched, of the promotion, of the
  short logs, of the backfill, of the drop, of the room that a node has
  for what it fetches, of the group at rest, of the disks, of the replicas
  that are asked in turn, of what is unfound, of what a write expects, of
  the pieces that an object comes in and of the reads at a store, have
  yet to be run against the simulator. Three of them were tried by hand.
  A replica that says it is complete while it lacks objects is noticed
  within a few hundred seeds. A store that answers an apply which makes
  an object whole before that is durable is not noticed in twenty
  thousand: the stores of the simulator flush within milliseconds, and a
  promotion takes longer than that. The unit tests hold that rule, on the
  side of the store and on the side of the replica. A replica that starts
  with objects missing and asks for none until it is spoken to is not
  noticed in twelve thousand either: whatever is said to a replica gives
  it its turn, and a primary asks a learner at intervals whether it is
  complete. The unit tests of the node hold that rule.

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
