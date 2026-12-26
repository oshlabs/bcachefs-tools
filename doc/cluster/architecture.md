# Architecture

Status: *proposed*, except where a decision from [README.md](README.md) is
cited.

## The parts

```
   S3 clients            VMs (QEMU, Firecracker)
       |                        |
  +----------+          +--------------+
  | S3       |          | block client |     front ends: stateless,
  | gateway  |          | (ublk, vhost)|     userspace, link the client core
  +----+-----+          +------+-------+
       |                       |
       +-----------+-----------+
                   |   cluster protocol (TCP)
     +-------------+-------------+---------------------+
     |                           |                     |
+----+---------+        +--------+-----+       +-------+------+
| node daemon  |        | node daemon  |       | node daemon  |    (+ witness:
|  authority   |<------>|  authority   |<----->|  authority   |     votes only)
|  groups      |        |  groups      |       |  groups      |
+------+-------+        +------+-------+       +------+-------+
       | LocalStore            |                      |
+------+-------+        +------+-------+       +------+-------+
|  instance    |        |  instance    |       |  instance    |
| POSIX|cluster|        | POSIX|cluster|       | POSIX|cluster|
+--------------+        +--------------+       +--------------+
 all the host's disks
```

- **Instance.** One per host, over all its disks (decision 2). It carries
  two personalities: the POSIX filesystem, which can be mounted locally, and
  the cluster store. They share the allocator and free space.
- **Node daemon.** One per host. It opens the instance, serves the cluster
  protocol, and runs the replication of every group that has a replica on
  this host. It also takes part in the authority.
- **Authority.** A Raft group among the node daemons (and a witness, if
  there is one). Its state machine is the cluster map.
- **Witness.** A tiny daemon with no store. It only votes in the authority,
  so that a two-node cluster can fail over by itself. Two stores are not
  run without one (protocol.md, 2.5).
- **Clients.** The S3 gateway, the block client and the CLI. They link the
  client core, cache the map, and talk to group primaries directly.

## Data model

A **pool** holds objects under one redundancy policy. An **object** is one
of two kinds:

- a **blob**: a byte array, read and written by range;
- a **map**: an ordered map from byte-string keys to small values, with
  point reads, range scans and atomic batches of updates.

It is named by a short byte string, unique in its pool among the objects
of its kind: blobs and maps are two name spaces. The S3 index, block image
metadata and, later, POSIX metadata are maps. Object data and block image
contents are blobs.

Every object belongs to one **group** of its pool, chosen by a hash of its
kind and name under a key of the pool's: the group is the top bits of the
hash. A pool has a power-of-two
number of groups, fixed when the pool is created in the first version.
Because objects are stored in hash order, a group is a key range in the
store, and splitting a group later moves no data.

Every object carries a **version**: the id of the log entry that last
changed it. A key of a map carries the version of the batch that set it.

A write may come with a **precondition**: that its object is absent, that
it is present, or that it is at a given version. A batch may say the same
of keys of its map, of those that it changes and of others. A write whose
precondition does not hold changes nothing, and its client is told so.
Conditional requests of S3 and the exclusive use of a block image are made
of these.

Operations are atomic per object. There are no transactions across objects
in the first version; S3 and the block device do not need them. A batch of
updates inside one map is atomic, because a map lives in one group.

## The cluster map

The map is small and every node and client holds a copy. It contains:

- the cluster id and settings;
- **nodes**: id, addresses, labels (host, rack), kind (store or witness),
  incarnation, whether the node is up or down, and whether its store is in,
  draining or out; for stores, capacity and use;
- **pools**: id, name, number of groups, the key of its placement hash,
  policy (copies, the least number of stores in sync that still accepts
  writes, what copies are kept apart by), and the IO options of its data
  (compression, checksum, target);
- **groups**: for each, its configuration epoch, its replicas with their
  role (in-sync or learner) and local copy count, its primary, and the
  replica list placement is steering towards.

Every committed change gives the map a new **epoch**. A group's
configuration epoch is the map epoch of its last change, so all epochs are
comparable.

Every message carries the sender's map epoch. The nodes follow the
authority's log, with a vote or without, so the leader brings every epoch
to each of them. A client that sees a newer epoch fetches the missing
deltas from the node that showed it.

## Placement

Placement is by table, not by function. The authority computes which stores
hold each group and records the answer in the map.

**Policy.** A pool says: *N copies, kept apart by disk, host or rack*. The
authority compiles that, for each group, into a list of stores and the
number of local copies each store keeps. Inside a store, bcachefs chooses
the disks.

| Hosts | copies = 2 | copies = 3 |
|---|---|---|
| 1 | 2 local copies, on two disks | 3 local copies, on three disks |
| 2 | 1 + 1 | 2 + 1 |
| 3 and up | 1 + 1, on two hosts | 1 + 1 + 1 |

A layout that cannot be satisfied (two local copies on a host with one disk)
is reported as degraded by policy, not silently accepted.

The table is of a pool that keeps hosts apart. What a pool keeps apart is
a bound: while there are racks or hosts enough, each has one copy of a
group at most, and when there are not, the copies go over those there are
as evenly as they can. What the bound leaves open the balance decides. A
pool that keeps only disks apart may so have two copies of a group on one
large host, which lets it fill hosts of unequal size; one that keeps hosts
apart can give a host no more than one copy of each group, however large
the host.

A pool's minimum counts stores: the copies on one host are lost together.
So a group is placed on as many stores as its pool's minimum where there
are that many, also in a pool that keeps only disks apart. The operator
can change what a pool keeps, and placement then takes its groups there;
a minimum is raised only when every group has that many stores in sync.

**Tables.** For each group the map lists its replicas. When nodes or weights
change, the authority leader computes a new target that keeps the policy,
balances stores by capacity, balances primaries, and moves as little as
possible. It then proposes the moves one at a time, as ordinary map
commands, throttled. Only the moves are replicated; the algorithm that
chose them is not part of the map and can change freely between releases.

A target says which of its stores is to lead the group, too. Each store
leads a share of a pool's groups that is its share of the pool's copies.
A group goes to the store that is to lead it when that store is in sync
and has stayed up for a while, so a store that fails again and again
leaves its groups with the others.

Explicit tables give exact balance on small clusters, where a hash function
gives poor balance, and leave nothing to keep compatible.

**Cost.** The leader computes the targets of all groups when a store or a
policy changes, and once more when it has written them into the map: the
targets that the map has are part of what a computation goes by, and the
second names nothing. A computation looks at every group once and, for a
copy that is to go to another store, at few stores. At rest it takes
about half a microsecond for a group, whatever the number of stores. The
measure is the leader's heartbeat: a computation is to keep the leader
from its other work for less than a tenth of the second between two.

| Stores | Groups | At rest | A store joins | A store drains | A copy more |
|---|---|---|---|---|---|
| 4 | 1,024 | 0.4 ms | 0.9 ms | 0.5 ms | 0.6 ms |
| 16 | 4,096 | 2.0 ms | 3.0 ms | 3.0 ms | 3.8 ms |
| 64 | 16,384 | 8.3 ms | 11 ms | 12 ms | 17 ms |
| 256 | 65,536 | 42 ms | 55 ms | 52 ms | 76 ms |
| 4 | 65,536 | 29 ms | 56 ms | 37 ms | 41 ms |

The times are of the computation that names the targets, on one core of a
desktop processor, for a pool of three copies that keeps hosts apart. A
pool has 65,536 groups at the most. One that keeps racks or disks apart
costs the same. One case is over the measure: where the racks are of
unequal size and no more than the copies, the stores of the small racks
stay above their shares, and the leader looks through their groups in
vain. That takes up to 135 ms for 65,536 groups on 256 stores, and 30 ms
for 16,384. An example of the simulator measures all of this, and what
moves:

    cargo run --release -p bcachefs-cluster-sim --example placement -- \
        256 65536 3 host

**Growing and shrinking.** A move never reduces the number of real copies:
the new replica is added as a learner, filled, and brought into the in-sync
set before the old one is dropped. Growing from one host works the same
way: the second host's replicas fill, join, and only then does the first
host's local copy count drop.

## Hosts, disks and failure domains

Decided: one instance per host. The map's hierarchy is rack, then host, and
it never looks inside a host.

- With several hosts a store keeps one local copy of pool data, so nothing
  is stored twice over.
- Metadata (btrees and journal) has two copies whenever the host has more
  than one disk, preferably on its fast devices.
- A dead data disk does not take the node down. The instance takes the disk
  out of service; the extents it held are reported lost, exactly; the node
  fetches one disk's worth of data from its peers onto its other disks.
  See [store.md](store.md#dead-disks-and-media-errors).
- Adding or removing a disk is local to the host. The map sees only a new
  capacity.
- The price: a fault of the instance itself is a host wide. An offline
  repair is a host outage, which the cluster handles like any other; an
  instance beyond repair is a host refilled from its peers.

## Guarantees

- **Linearizable per object.** Every operation on an object appears to
  happen at one instant between its start and its reply.
- **Durable before acknowledged.** A write is acknowledged only when every
  replica in the group's in-sync set has it on stable storage.
- **No lost acknowledged writes** as long as, between two changes of a
  group's in-sync set, at least one member of the set survives with its
  storage.
- **Writes need enough copies.** A group with fewer members in sync and up
  than the pool's minimum refuses writes, and goes on serving reads if it
  had nothing left to commit. It waits for its members and takes none out
  of the in-sync set, which so never has fewer members than the minimum.
- **Exactly once.** A retried request with the same request id takes effect
  once, within a bounded window.

The failure model: nodes crash and restart, keeping what they flushed;
the network loses, delays, duplicates and reorders messages and partitions,
also in one direction; clocks are not synchronised and only their rates are
bounded; disks return what was written or an error. No Byzantine faults.
The safety of writes does not depend on clocks. Reads at a primary and the
speed of failover depend on leases, and so on bounded clock rates. See
[protocol.md](protocol.md).

## Sans-IO split and code layout

The distributed logic is written as **cores**: pure state machines with no
clocks, threads or sockets, built `no_std` with `alloc`. A core takes an
event (a message arrived, a timer fired, a store operation completed, the
time is now *t*) and returns actions (send this, set that timer, ask the
store for this). The cores are the wire encoding, the map and placement,
Raft, the group state machine, leases, the client's targeting and resend,
and the ordered map's structure.

Around them:

- the **node shell**: sockets, timers and store calls, written against the
  `os/` ports plus a new socket port, so that it can later be built into the
  kernel module as well;
- the **simulator**: virtual time, network and disks driving the same cores;
- one seam to storage, the `LocalStore` trait, with an in-memory model
  (which is also the specification of the store) and the native store
  behind it.

### The socket port

Proposed, after the second spike in [plan.md](plan.md), which ran it in
userspace:

| Call | Result |
|---|---|
| `Listener::bind(addr, backlog)` | A listener. |
| `Listener::accept(deadline)` | A stream. |
| `Stream::connect(addr, deadline)` | A stream. |
| `Stream::recv(buf, deadline)` | The bytes received; none at the end of the stream. |
| `Stream::send(buf, deadline)` | The bytes sent. |
| `shutdown()` on either | Ends what is blocked on it, from any kthread. |

- A call blocks its kthread, not its executor. A connection is two
  kthreads, one that receives and one that sends. A kthread costs 4 KiB,
  and 8 microseconds to make.
- A deadline that passes is a timeout. What was moved before it is the
  result, and nothing is lost.
- In userspace the port is the ring each executor has, and a deadline a
  timeout linked to the operation. In the kernel it is the kernel's
  socket calls, with the socket's own timeouts. The same kernel code is
  under both.
- Framing, authentication and the cluster secret are above the port, and
  shared by both builds.

One executor serves about 170 000 small requests a second. A wake that
crosses executors costs 5 microseconds, one that stays 0.1: a group's
work belongs on one executor, connections included.

### Layout

Proposed layout. The four directories of `cluster/` from `core` to
`rules` exist; the other rows are to come.

| Path | Content |
|---|---|
| `fs/cluster/` | The native store: formats, transactions, triggers, fsck. Part of the `fs` crate, as `fs/posix/` is. |
| `cluster/core/` | The cores, and the model store, which their own tests need. `no_std`, no dependency on `fs`. |
| `cluster/sim/` | The simulator and the checkers. |
| `cluster/spec/` | The specification of the group protocol. |
| `cluster/rules/` | The changes to the cores that the tests have to catch: a tool's, and tables of ours. |
| `cluster/node/` | The node shell and the adapter from `LocalStore` to `fs/cluster/`. |
| `cluster/s3/` | The S3 gateway: a separate binary, the only place for tokio, hyper and rustls. |
| `src/commands/cluster.rs` | `bcachefs cluster ...`: the daemon, the witness and the admin commands. |

One crate for the cores to begin with; it splits when something needs only
part of it.

## Security

Proposed for the MVP: one cluster secret, 32 random bytes in a root-only
file on every node and gateway host. Every connection is mutually
authenticated with it and its frames are sealed. Authentication sits behind
one interface, so that mutual TLS with per-node certificates replaces the
secret later without a change to the protocol above it. In the kernel that
can be kernel TLS with a userspace handshake, as NFS and NVMe over TCP do.

Open: client credentials with per-pool rights. The S3 gateway is a trusted
component and can hold the cluster secret; a hypervisor attaching block
images should not. This has to be settled before the block device ships.

S3 users and their keys are separate from this: they live in a map in the
cluster and are managed through the CLI.

## Kernel path

1. **Userspace.** The node daemon opens the instance as a library. An open
   is exclusive, so if the POSIX side is to be mounted, the daemon serves
   that mount itself through FUSE, with the code `bcachefs fusemount` uses.
2. **The store is in the module from its first commit.** It is part of the
   `fs` crate and needs no port.
3. **First kernel milestone.** The kernel has the instance open and may
   mount its POSIX side natively. The daemon stays in userspace and reaches
   the store through a narrow interface, ioctls or io_uring commands. That
   is a third implementation of `LocalStore`; the cores do not change.
4. **Only if measurements ask for it:** the node shell and the cores in the
   kernel too. The authority's administration and the S3 gateway never move
   in. A block client can, as krbd does.

## What is deliberately different from Ceph

| Ceph | Here | Why |
|---|---|---|
| An OSD per disk | A store per host | bcachefs spans disks: one journal, one set of metadata, one pool of free space, and a local mount on the same disks. |
| CRUSH | Tables computed by the authority | Exact balance on small clusters; no algorithm to keep compatible. Ceph's own upmap balancer is a table of exceptions to CRUSH. |
| Peering over past intervals | The in-sync set is recorded in the map | Any member of the recorded set has every acknowledged write, so there is nothing to reconstruct. |
| Apply, then roll back a divergent write | Apply after commit | A divergent tail of the log is dropped; nothing was applied from it. |
| Monitors as separate daemons | Raft inside the node daemons, plus a witness | One daemon per host. One node is a cluster. |
| BlueStore on RocksDB | bcachefs btrees | Transactions, checksums, compression, tiering, copygc, scrub and fsck are already there. |
| omap in RocksDB | Ordered maps in btrees | Same engine as everything else; recovery per key. |
