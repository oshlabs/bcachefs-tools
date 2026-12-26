# bcachefs cluster: design

**Status: a design, built in part.** The protocol exists as code that runs
in a simulator: the cores of `cluster/core`, checked by `cluster/sim` and
against the specification in `cluster/spec` (phases 1 and 2 of
[plan.md](plan.md)). The store in `fs/`, the node daemon and the front ends
are not implemented yet. These documents exist to be argued with. Each
section says whether its content is *decided*, *proposed* or *open*.

## What this is

A distributed object store built on bcachefs: data replicated across hosts,
with an S3 gateway and a block device as front ends. It is a second
*personality* of a bcachefs instance, beside the POSIX filesystem and on the
same btree engine, journal, allocator and data path. The same disks serve a
local POSIX mount and the cluster at once.

The features are Ceph's. The design is not: see
[architecture.md](architecture.md#what-is-deliberately-different-from-ceph).

## Goals

- Works on one node, on two with a witness, on three and up. A one-node
  cluster grows by adding nodes; a node can be removed.
- A local POSIX mount and the cluster store share one instance, its disks and
  its free space.
- Userspace first, with bcachefs as a library. In-kernel coexistence later.
  The distributed logic is Sans-IO from the start so that it can move.
- Front ends: an S3 gateway first, a block device second (for QEMU and
  Firecracker), a POSIX filesystem perhaps later.
- Correctness before features: a specification, deterministic simulation,
  differential tests against a model, and fsck for everything on disk.
- Built to be merged upstream.

## Not goals, for now

- Erasure coding across hosts, multi-site replication, tiering between
  clusters.
- Authentication beyond a shared cluster secret. Mutual TLS comes after the
  MVP.
- Compatibility with Ceph: no CRUSH, no Ceph wire protocol, no RADOS API.
- S3 beyond the MVP list in [frontends.md](frontends.md).
- Large scale. The first target is one to about ten hosts; nothing in the
  design should rule out a hundred.

## Terms

| Term | Meaning |
|---|---|
| Instance | One formatted set of disks with its superblock, journal, allocator and btrees. The code calls it `Fs` and bcachefs calls it a filesystem. It is not a POSIX filesystem. |
| Personality | A user of an instance's btrees. POSIX (inodes, directories, the mount) is one; the cluster store is the other. They sit side by side. |
| Store | A host's instance as the cluster sees it. One per host. |
| Node | A daemon taking part in the cluster. A store node serves a store; a witness only votes. |
| Authority | The small Raft group, embedded in the node daemons, that owns the cluster map. |
| Map | The cluster's configuration: nodes, pools, and each group's replicas, in-sync set and primary. Every change gives it a new epoch. |
| Pool | A set of groups with one redundancy policy. |
| Group | A placement group: the unit of replication. A slice of a pool's objects by hash, kept on a few stores. |
| Object | What a pool holds. A *blob* is a byte array; a *map* is an ordered key-value map. |
| Primary | The one replica of a group that orders its operations. |
| In-sync set | The replicas of a group that hold its whole log. A write is acknowledged once all of them have it. |
| Learner | A replica that is catching up and does not count yet. |

## Decisions

These are settled. Changing one means changing these documents first.

1. The cluster store is native: a second personality in `fs/`, with its own
   btrees. Nothing of POSIX lies under it.
2. One instance per host, over all of the host's disks. The cluster places
   copies on stores and never on disks.
3. Built to merge upstream. The branch is rebased on Kent Overstreet's tree
   frequently, and ids in upstream-numbered tables are ours to renumber
   until they are reserved. Upstream is approached once a proof of concept
   works ([plan.md](plan.md#the-proof-of-concept)), not before.
4. Userspace first. The first kernel target is a userspace daemon on a
   kernel-opened instance.
5. The distributed logic is Sans-IO: cores take events and return actions.
6. The cluster map lives in a Raft group of our own, embedded in the node
   daemons.
7. Redundancy takes three parties: three stores, or two stores and a small
   witness that only votes. Two stores without a witness are not a
   supported cluster. Nothing promotes a store by hand: the one that has
   no vote stops when the other is lost, and goes on when it is back.
8. Replication first. Erasure coding across hosts later.
9. S3 first and generic, with room kept for versioning, lifecycle, object
   lock and policies. Block second, for QEMU and Firecracker.
10. A cluster secret for the MVP; mutual TLS after it.
11. tokio, hyper and rustls only in the S3 gateway, never near `fs/`.
12. No bcachefs snapshots under object data in the first version. Object
    clones through reflink later.
13. An instance with the cluster feature enabled is not for stock bcachefs.

## Documents

| Document | Content |
|---|---|
| [architecture.md](architecture.md) | The parts, the data model, the map, placement, guarantees, code layout. |
| [protocol.md](protocol.md) | The authority, group replication, recovery, reconfiguration, invariants. |
| [store.md](store.md) | The native store in `fs/`: btrees, keys, transactions, repair, fsck. |
| [frontends.md](frontends.md) | The S3 gateway, the block device, POSIX later. |
| [verification.md](verification.md) | Specification, simulator, tests, proofs. |
| [plan.md](plan.md) | Phases, exit criteria, patch order, working method, risks. |
