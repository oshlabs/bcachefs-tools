# Implementation plan

Status: phase 1 is done; phase 2 is built and waits for its review; of
phase 0, the measurements and the test infrastructure wait for phase 3.
The phases after that are *proposed*. Phases are ordered, not scheduled.

## Shape

Two tracks run side by side and meet in phase 4:

```
phase 0   groundwork: documents, specification, spikes
              |
      +-------+--------+
      |                |
phase 1  map, Raft,    phase 3  native store in fs/
         simulator              (kernel-grade, small patches)
      |                |
phase 2  groups,       |
         client        |
      +-------+--------+
              |
phase 4   node daemon and CLI: one node, then three
              |
      +-------+--------+-----------+
      |                |           |
phase 5  S3       phase 6  operations   phase 7  block device
                       |
                  phase 8  kernel coexistence
```

The protocol track (`cluster/`) has no dependency on `fs/`: it runs against
the model store. The store track is tested against the same model. They
meet behind the `LocalStore` trait.

## The proof of concept

Decided: the first goal is to see the design work end to end, before
anyone else is asked to care about it. The proof of concept is phases 1 to
5 and the node changes of phase 6, all in userspace:

- three hosts, each with one instance that serves a local POSIX mount and
  the cluster from the same disks;
- S3 through the gateway;
- the cluster grown from one node to three and shrunk again, under load;
- a node killed and a disk pulled, under load, with no acknowledged write
  lost and the cluster healing by itself;
- every instance clean under fsck afterwards.

The disks are image files, as in every phase before it: a pulled disk is a
device that fails all its IO from then on
([verification.md](verification.md#3-the-store)). Raw devices and real
hardware come after.

Upstream is approached then, with these documents, the series and the test
results, and whether to merge is decided again in that light. Until then
the cost of the choice is ours: ids stay unreserved, every instance with
the feature holds test data only, and the series is rebased onto a tree
whose maintainer does not know it exists.

## Phase 0: groundwork

- Done: the `cluster` branch on upstream master, the upstream remote, the
  notes directory.
- Done: these documents. [store.md](store.md) is agreed as the basis for
  the work in `fs/`; the rest is still to be argued with.
- **Upstream waits.** Decided: nothing is raised with the maintainer until
  the [proof of concept](#the-proof-of-concept) works. The series is kept
  in a shape that can be shown then.
- Done: **the specification** of the group protocol, in Quint
  ([verification.md](verification.md)). It is in `cluster/spec`, and what
  it changed is in [protocol.md](protocol.md): the minimum now governs the
  commit, and with it reads below the minimum; a backfilled log starts
  where the primary's does; and an entry outlives the retries of its
  request.
- **Three spikes**, on throwaway branches, each written up in the notes
  with a verdict on the assumptions it tested:
  1. *A third data btree, end to end.* Done: the store's design holds
     ([store.md](store.md#what-the-first-spike-found)). The generic code
     writes, reads, moves, checks and loses object data once the places
     in store.md's table have learned the btree, in about 250 lines. Six
     things the table did not have turned up, one of them a fsck repair
     that fails on object data.
  2. *Sockets on the executors.* Done: a transport fits on the executors
     as they are ([architecture.md](architecture.md#the-socket-port)). A
     connection is two kthreads of blocking code; an operation takes a
     deadline; `shutdown()` ends what is blocked. A request that commits
     and waits for the journal crosses a socket in 1.5 ms on a file on
     an NVMe disk, 0.1 ms of it network and scheduler.
  3. *The ordered map.* Done: the burst trie on a model of the btree, with
     ten million keys shaped like S3's. It holds, with three changes that
     are now in [store.md](store.md#ordered-maps).
- **Measurements**: a disk pulled under load; repair time on a filled
  instance; where one journal limits an all-flash host. Still to do, and
  on image files like the spikes: they wait for the plan for a device of
  the test infrastructure below, which fails a device and delays it.
  Repair is then timed for a million objects and for a GiB, and the
  journal's limit is commits a second against a delay on every flush,
  where one drive would give one figure.
- **Test infrastructure.** No cargo test opens an instance today, and the
  tree has no block device that simulates a crash or injects errors. Both
  are needed in phase 3. Their shape is proposed in
  [verification.md](verification.md#3-the-store): a plan for a device,
  set by a test, in `os/linux_user/blkdev.rs`, where every bio passes.

Exit: the documents agreed; the specification checked; each spike's verdict
in the notes.

## Phase 1: types, wire, map, Raft, simulator

- The core crate: ids and types, the wire encoding with versions.
- The cluster map: its structure, deltas, the policy compiler, the
  balancer.
- Raft: election with pre-vote, replication, snapshots, single-server
  membership changes, non-voters, leadership confirmation.
- Leases and the node life cycle (protocol.md, section 2).
- The simulator: virtual time, network and stores; seeds; fault schedules;
  the map's invariants as checkers.

Exit: in the simulator a cluster goes from one node to two, to three, back
to two and to one, with crashes and partitions throughout, and the map's
invariants hold over thousands of seeds. Two nodes with a witness fail over
by themselves. Of two nodes without one, the node that has no vote stops
when the other is lost, and goes on when it is back.

Done. Each sentence of the exit is a scenario of the simulator, run over a
million seeds ([verification.md](verification.md#2-deterministic-simulator)).

## Phase 2: groups and the client

- Objects and their operations; the seam to the store; the model store:
  the `LocalStore` trait and its in-memory implementation with flush,
  crash, dead-disk and media-error behaviour.
- The group core: append, commit, apply; starting as primary; shrink and
  promote; the stream; recovery from the log; backfill; missing sets;
  damage.
- The client core: the map, targeting, resend, request ids. The node core:
  the authority and the group replicas of one node.
- Checkers: linearizability, the group invariants, convergence.
- Preconditions and their refusals, maps by key, large objects in pieces.
- What phase 1 left for the authority: a pool's policy changed, the lead
  handed over, primaries spread evenly, the cost of placement measured.
- Traces from the specification replayed against the cores: last, and in
  a fixed time.

Exit: linearizable through crashes, partitions and dead disks while the
cluster grows and shrinks. A disk that dies under single local copies heals
from peers.

Built, and to be reviewed. The exit is the simulator of the cluster
([verification.md](verification.md#2-deterministic-simulator)): its random
runs over a million seeds, and over 100 000 each the scenarios of a cluster
that grows from one store to three and shrinks under load, and of a disk
that dies. The traces of the specification were replayed in their fixed
time and showed no difference; the driver is not in the tree
(verification.md, section 1).

## Phase 3: the native store

In `fs/`, so: design discussed first, then small patches, each building and
passing the tests by itself. In this order:

1. The patches that stand on their own (promote's btree, the lists that
   should go by flag). They stay at the bottom of the series, ready to go
   upstream first.
2. The generic enablers: reconcile positions and cookies, the pool mode of
   `get_io_opts()`, the optional inode step in `extent_update()`, the write
   and read entry points.
3. The feature bit and the formats: btrees, key types, validation, text.
4. The store's transactions: stage, persist, apply, read, drop a tail,
   install.
5. Loss: the hook in device drop and in the read path, the missing index.
6. Accounting and the capacity cap.
7. fsck: the passes, their errors, a test for each.
8. kvdb support for the new keys; the differential and crash tests.

Exit: differential and crash tests clean against the model; fsck clean
after every test; copygc and reconcile move object data; a pulled disk is
reported exactly; the module builds under ktest with the feature off and
on.

## Phase 4: node daemon and CLI

- The runtime: a kthread made on a chosen executor, since today all that
  a command starts runs on one; and the fixes of risk 12, where upstream
  has not made them.
- The socket port in `os/`; connections, framing, the cluster secret.
- The node shell: timers, store calls, one executor per group shard, with
  a connection of its own to each peer, so that a group's messages stay
  on one executor.
- The adapter from `LocalStore` to `fs/cluster/`.
- `bcachefs cluster`: init, join, node, witness, status, pool. A second
  store joins only where there is a witness, unless it is forced; status
  says so of a cluster that has two stores and none. A request is sent
  again until it is answered, so a change can meet the map twice: before
  the command line reports a refusal, such as a pool name that is taken,
  it looks whether its own first try made it so.
- The POSIX side mounted through FUSE from inside the daemon.
- Tests with real daemons on loopback.

Exit: one node serving objects and a POSIX mount from the same disks; then
three nodes on loopback surviving the simulator's faults for real; a pulled
disk heals from peers.

## Phase 5: S3 gateway MVP

The gateway as in [frontends.md](frontends.md); users and buckets through
the CLI; the pinned s3-tests subset; warp.

Exit: the subset passes on three nodes with faults injected.

## Phase 6: operations

Adding and removing nodes and disks on a live cluster, throttled
rebalancing, scrub and repair across replicas, the witness, rolling
upgrades, health reporting and metrics. Recovery of a cluster whose voters
are lost for good (protocol.md, 2.5).

## Phase 7: block device

Client credentials first. Then images, the lease, the ublk server, and
after it vhost-user-blk. With them a primary that knows what its members
are missing, so that a write to part of a blob that a member is fetching
holds back that blob and not the group (protocol.md, 4.5).

## Phase 8: kernel coexistence

The instance opened by the kernel, its POSIX side mounted natively, the
daemon attached through a narrow interface. Measure before deciding whether
anything else moves in.

## Phase 9: later

Mutual TLS, erasure coding across hosts, indexes sharded by key range,
group splitting, object clones, S3 versioning and lifecycle, a POSIX front
end, multi-site.

## Working method

- **Branches.** `cluster` is the integration branch, on top of upstream
  master. It is rebased at least weekly; upstream moved 81 commits in the
  day before the branch was made, most of them in `fs/`. The `fs/` work
  stays a tidy series so that a rebase is tractable. Spikes live on
  throwaway branches.
- **Ids.** Numbered per table as [store.md](store.md#ids-and-the-feature-gate)
  says, and renumbered when a rebase collides, until upstream reserves
  them.
- **fs/ is kernel-grade.** Research, then design discussion, then small
  patches. Error paths, transaction restarts and locking get the care the
  rest of `fs/` gets.
- **Notes** go in `.claude/`, dated. Decisions go into these documents.
- **A phase that changed a core ends** with the tests shown able to fail
  ([verification.md](verification.md#2-deterministic-simulator), Flaws):
  cargo-mutants with no change missed, and the tables of `cluster/rules`
  with every rule caught. A rule that the phase brought has a unit test,
  and a line in a table where the tool has no change for it.
- **One node is first class** from phase 1: the same code path with an
  in-sync set of one.

## Risks

1. **Upstream.** Acceptance is unknown, and by decision unasked until the
   proof of concept works. The work may have to change shape then, or live
   as a fork. Until ids are reserved no instance may hold data anyone cares
   about.
2. **Rebase load.** Upstream changes `fs/` fast, and the enablers touch its
   hottest paths: write, read, extent update, IO options.
3. **Protocol correctness.** Answered by the specification and the
   simulator, before real IO exists.
4. **The store is filesystem code.** Slow, careful work; its fsck and
   repair are ours to write.
5. **Scarce ids.** 22 key types, 12 pass slots and 64 error ids are left
   in the whole filesystem. The design spends 5, 3 and about 16.
6. **One instance per host.** A fault of the instance is a host wide.
7. **In sync but incomplete.** A richer replica state than Ceph's. The
   specification has to cover it first.
8. **Ordered maps.** A data structure of our own. Spike first.
9. **Test infrastructure.** Crash simulation and in-test instances do not
   exist yet.
10. **Timing.** Reads at a primary rely on bounded clock rates and on a
    paused node noticing the pause.
11. **S3 breadth.** Pin the s3-tests subset early.
12. **The userspace runtime.** Upstream reworked it in December 2026, and
    the two spikes found two bugs in it under load: an executor that
    sleeps with work queued, and an allocation that sleeps where it must
    not. The daemon lives on it, and the fixes are ours to carry until
    upstream has them.

## Questions for now

- Scale and horizon are still assumptions: small clusters first, no fixed
  date.
