# The native store

Status: *agreed as the basis for the work in `fs/`*. This is kernel-grade
code. Statements about existing code were read at upstream commit
3be67b523 (December 2026) and name functions, not lines, because the tree
moves fast. The first spike in [plan.md](plan.md) ran the design on that
commit: [what it found](#what-the-first-spike-found).

## Principles

- The store is a **second personality**: a user of an instance's btrees,
  beside POSIX, in `fs/cluster/` as POSIX is in `fs/posix/`. Nothing of
  POSIX is under it: no inodes, no directories, no subvolumes, no VFS.
- It shares everything below: allocator, write points, checksums,
  compression, encryption, replicas and erasure coding across disks,
  tiering, copygc, reconcile, backpointers, scrub, device add and remove.
- **A log entry never exists without its data**, and an entry is applied
  all or not at all. Both are transactions of the one btree engine, which
  is what the native form buys.
- Ids are scarce and numbered upstream, so the design spends few of them.
- Everything on disk has validation, a text form, and fsck.

## Identities

- **Pool id**: 15 bits.
- **Object**: a blob or a map, named by a byte string of up to 255 bytes.
  A name is unique in its pool among the objects of its kind: a blob and a
  map may have the same name, and are two objects.
- **Placement hash**: the top 48 bits of SipHash-2-4 of the kind and the
  name, under a key that the pool was given when it was made and that the
  cluster map holds. Its top bits are the group.
- **Slot**: the hash plus a 16-bit number that tells apart names with the
  same hash. An object's header is at its slot. An object is found by
  scanning the few keys of its hash and comparing names; there are no probe
  chains and no whiteouts.
- **Data id**: a 32-bit number that names one set of extents under a hash:
  an object's live data, data staged for a log entry that is not applied
  yet, or data being deleted.
- **Node number**: a 24-bit number that names one node of an ordered map,
  among the nodes of the maps whose hashes share their top 24 bits.

Slots, data ids and node numbers are local to a replica. Between replicas
an object is named by its pool and name. Nothing is allocated from a global
counter: a data id is drawn at random and reserved by the record that
stages it, a node number by the first item written to its node.

## Btrees

Six, all new. Every one is ordered by pool and then by hash or group, so a
group is one key range in each. Dropping a group's replica, scanning a
group and, later, splitting one are range operations.

| Btree | Key (inode : offset) | Holds | Notes |
|---|---|---|---|
| `objects` | pool : hash, slot number | object headers | Transactional triggers. |
| `object_data` | 1, pool, hash : data id, sector | extents, error keys | An extents btree with data pointers, flagged like reflink's: no snapshots. |
| `objects_missing` | as `objects` | set bits | Index of incomplete objects, kept by the header's trigger, as `deleted_inodes` is kept for inodes. |
| `cluster_log` | pool, group : sequence, chunk | log entries | Appended in order per group; trimmed by range. Also holds staging and deletion records, at pool, hash : data id. |
| `cluster_state` | kind, pool, group : subkey | group state, opaque records | A candidate for the key cache: the same few keys are updated by every write. |
| `cluster_maps` | pool, top 24 bits of the hash, node number : key segment | map containers and pointers | The ordered maps. |

**The data key names its owner.** The inode field of a data extent is the
pool and hash with bit 63 set. From an extent's position alone the store
knows its pool and its group, and finds its object among the few headers of
that hash. That gives, without any extra index:

- pool options and local copy counts for background work;
- accounting per pool in the extent trigger;
- the exact object and range when an extent is lost;
- an fsck that checks data against headers by walking both in step.

**Bit 63** keeps object data apart from POSIX inode numbers wherever a
number alone names data: reconcile's work positions and scan cookies. The
inode allocator hands out numbers below 2^63 (`cursor_range()`), but
nothing validates that today; a validation rule makes it a guarantee.

A blob is limited to just under 2^32 sectors (2 TiB): the offset field
holds the data id and a 32-bit sector.

## Key types

Five new ones, of 22 free (key type ids end at 63).

| Type | In | Content |
|---|---|---|
| `object` | `objects` | Name, kind (blob or map), version, size, live data id or map root, flags, and what is missing (all, or a short list of ranges) with the last log entry that it did not get and how far pieces have filled it. |
| `cluster_log` | `cluster_log` | An entry: epoch, operation, object, new version, request id, the data id its payload was staged under; or a chunk of its inline payload. |
| `cluster_group` | `cluster_state` | A group replica's state: epoch, role, end of log, commit point, applied point, backfill cursor. |
| `cluster_record` | `cluster_state` | Bytes the store does not interpret: the node's identity, the map, Raft state, pool settings. |
| `cluster_map` | `cluster_maps` | A container of an ordered map, or a pointer to a child node. |

Existing types serve the rest: extents and error keys in `object_data`, and
`set` for the missing index and for staging and deletion records.

No logged operations: work too large for one transaction is driven by the
store's own records, as described below, and needs no entry in the engine's
table of them.

## Writes

A group replica does three things with an entry. It **stages** the entry's
data, in parallel with other entries and in any order. It **persists** the
entry in the log, in order, and acknowledges once the journal has flushed.
After the entry is committed it **applies** it. See
[protocol.md](protocol.md), rules G3 and G5.

At every moment a set of extents has exactly one owner: a staging record, a
log entry that is not applied yet, a header, or a deletion record. Each
step below moves ownership in one transaction.

### Replacing a whole object

1. *Stage.* The data path writes the payload to buckets and inserts its
   extents under a fresh data id. It indexes a large write in batches, a
   transaction each, and lets go of a batch's buckets once the batch is
   indexed (`write_batch()`, `index_keys()`); so staged data appears over
   several transactions. The first of them inserts the staging record.
2. *Persist.* One transaction for as many entries as are ready, in log
   order: the entries, each naming its data id; the removal of their staging
   records; the group's new end of log. One journal flush then covers all of
   them, and the waiting entries of every other group on the host. A flush
   reaches every disk with unflushed writes, so the staged data is durable
   with it. Nothing waits for the flush with its transaction still locked:
   the leaf it wrote stays locked, and the journal then writes an entry a
   commit.
3. *Apply.* One transaction: the header takes the new version, size and
   data id; a deletion record takes the old data; the group's applied point
   advances. The old extents are deleted in the background, and the record
   with the last of them.

Nothing is overwritten and nothing has to be undone. If the entry never
commits, its data goes to a deletion record with it. After a crash,
whatever a staging record owns was never persisted, and is deleted.

When the replica is the group's only in-sync member, as on a one-node
cluster, an entry is committed as soon as it is durable, and steps 2 and 3
are one transaction.

An operation's payload is limited (proposed: 8 MiB), so that an entry is a
bounded unit on the wire, in memory and to apply. Larger objects are built
from several operations. What a read brings back is bounded likewise: of a
blob no more bytes than a payload has, and of a map no more than 1024 keys
at a time.

### Changing part of a blob

Staged and persisted in the same way. To apply it, the staged extents are
moved to their place in the live data, replacing what is there. Moving an
extent is a change of its key only: the engine already does this for insert
and collapse range, running insert triggers before overwrite triggers so
that no reference is dropped on the way.

A move too large for one transaction takes several. The log entry is its
own redo record: the applied point advances with the last of them, a crash
in between leaves the entry unapplied, and applying it again moves what is
left. Reads of the object wait for the entry to be applied in any case.

### Small changes ride the journal

A small payload can be carried in the log entry itself, in chunk keys. Then
there is nothing to stage, and persisting is one journal write. Applying
the entry writes the data through the data path; that write's index update
is the apply transaction, and drops the chunks.

On hosts with the journal on fast devices and data on slow ones this turns
a small synchronous write into one sequential journal write. The threshold
is a pool option; its default is to be measured, and may be zero on
all-flash hosts. A journal reservation is limited to 2^16 u64s and a
transaction's memory to 256 KiB, which bounds it well above any useful
value.

### Maps

A batch of sets and deletes on a map is one log entry, with nothing to
stage. Applying it changes the containers it touches and the header, in one
transaction, so a batch is limited too (proposed: 64 KiB as it travels).
See [Ordered maps](#ordered-maps).

### Dropping a divergent tail

Removing entries (rule G2) deletes their keys and hands their data to
deletion records. None of it was applied.

### After a crash

The journal is replayed, as for any bcachefs instance. Each group then
finds its state as of some flushed transaction: entries up to the applied
point are in the headers, later ones are in the log with their data under
their data ids, and staging and deletion records name what is to be
deleted. No entry is seen half applied.

## Reads

A read finds the header by name, takes its live data id, and reads the
range through the data path. Sectors with no extent read as zeros.

A read that meets an error key, a poisoned extent, a checksum error with
no good copy, or no device to read from, marks the range missing in the
header and returns "missing". The group layer fetches it from a peer
([protocol.md](protocol.md), 4.5).

## Dead disks and media errors

Run in the first spike on image files: a device that fails its IO, a
device taken offline, a device removed, and copies corrupted. Not yet run
with a real disk pulled.

- **The instance survives.** When the kernel reports a disk dead
  (`mark_dead()`), the device goes offline if `dev_may_offline()` allows it.
  On the current format that check consults journal and btree replicas
  only; user data replicas are no longer kept in the superblock
  (`no_sb_user_data_replicas`, 1.36). In userspace the path is IO errors:
  after `write_error_timeout` of failing writes the device is set read-only
  (`io_error_work()`). So with metadata on two devices, a dead data disk
  leaves the instance running. Nothing sets the device read-write again;
  that is for whoever replaces the disk.
- **Reads fail one by one.** `pick_read_device()` returns
  `no_device_to_read_from` for an extent whose only copy is on the missing
  device. The read succeeds again when the device is back.
- **Writes in flight fail.** A write whose only replica failed is an error
  (`write_io_error_keys()`) and leaves nothing behind. The store retries
  it. The allocator goes on offering the device until it is read-only, so
  one retry is not enough: the store retries until then, or names the
  failed device to the allocator.
- **Dropping the device turns its extents into error keys** with reason
  `device_removed` (`drop_ptrs()`). They are found by walking the btrees
  (`dev_data_drop()`) or through backpointers; both are metadata and
  survive the disk. Without force, a removal that would lose data is
  refused and leaves the device evacuating: reconcile moves its data off,
  and the removal then succeeds.
- **A bad copy heals itself** where there is another: the read is retried
  on the other copy, and promote rewrites the bad one.
- **Reopening** with the device missing needs `degraded=very`, which the
  daemon passes.

What the store adds:

- A hook where data loss is recorded. Today `damage::record_key()` records
  loss for the extents btree only, by inode: after a forced removal,
  object data has its error keys and no other record. For `object_data`
  the transaction that makes an error key marks the object's header
  missing for that range. If the data is staged rather than live, the
  error key travels with it, and the transaction that applies the entry
  marks the header.
- The header's trigger keeps `objects_missing` in step, so the group layer
  can list what to fetch without scanning headers.
- `drop_ptrs()` judges durability by the instance's `data_replicas`, and
  refuses to drop a device's last copy of anything unless forced. Object
  data has to be judged by the pool's local copy count, and may be dropped
  as lost without the force that POSIX data keeps needing: the cluster
  holds its other copies.

Repair writes the fetched bytes like any other write, staged and then
applied, and the transaction that applies them clears the mark.

The model store has the rule and no more. It has disks; the bytes of a
blob are on as many of them as its group keeps local copies; and a blob
whose last disk dies, or that meets a media error with no good copy, is
missing as of what the replica had applied. What a dead disk leaves short
of a copy is copied again at once. Maps, headers and the log are on no
disk of the model: they are metadata, and a store that loses its metadata
is a node that is gone.

## What the generic code has to learn

A third data btree mostly works: device removal, gc of bucket generations,
backpointer checks and data moves go by the btree's flags or by
backpointers. These places name the data btrees and need a change. The
first spike made all but the last three, in about 250 lines. The first
group are small and stand on their own.

| Where | Today | Change |
|---|---|---|
| `promote_alloc()` | Takes the btree from the key type: reflink or extents | Take it from the read. As it is, a promote or self-heal of an object extent would run against the wrong btree. |
| `commit_has_extents()`, `verify_disk_res()` | List extents, reflink, stripes | Go by the data flag. The first decides whether a commit's open buckets wait for the journal: correctness, not an assertion. |
| Reconcile scan, backpointer check, the lists of data btrees in reconcile's fsck | Leaves of extents and reflink only | Go by the data flag. |
| `lost_data_passes()` | Per btree | An entry for `object_data`. |
| `check_reconcile_work` | Walks every work btree to `SPOS_MAX` | To `POS_MAX` where the btree has no snapshots. As it is, fsck panics. |
| `check_bp_dup()` | Two keys that claim one space are two versions of one extent, or are made indirect through reflink | Object data gives the space up: see [fsck](#fsck). As it is, the repair deletes one of two objects' keys, or writes a reflink pointer into `object_data` and the instance goes read-only. |
| `data_to_rb_work_pos()` and back | Stripes at inode 0, reflink below 4096, extents above, unbounded | Bound extents below 2^63; an arm for bit 63. |
| Reconcile scan cookies | fs, metadata, devices, inodes | No new kind. An inode cookie at the first position of a pool or a group is that range's. `new_needs_rb_allowed()` has to look it up, and not through its cache of one inode. |
| `get_io_opts()` | Mode from the key type; a user data key with snapshot 0 logs an error and gets filesystem options | A pool mode, chosen by the key itself: an extent with snapshot 0 and bit 63 set. It reads the options from the pool and group the key's position names. No caller changes. |
| `extent_update()` | Always reads and updates the inode | The inode step optional; options from the caller. |
| `write()`, `WriteFor` | Index update is POSIX's, or a data move's | A variant carrying the btree and the caller's index update. |
| `read()`, `Locate`, `extent_of()` | By subvolume and inode; the retry path looks up by inode | A walk and a lookup by btree and position, with no subvolume. |
| Extent trigger | Counts every leaf extent under `Inum` by its inode field: an accounting key an object | Count object data under a pool type instead: one accounting key per pool. |
| `damage::record_key()` | Extents btree only | The hook described above. |
| `drop_ptrs()` | Durability against `data_replicas`; losing the last copy needs force | Against the key's options; object data may be lost without force. |
| Messages | A read error names an inode and an offset; a pool's scan cookie prints an empty path | Name the pool and the hash. |

Not needed: nocow, inline data keys, and snapshots stay off for object
data. A range delete is `btree_delete_range()` as it is: with no snapshots
there is nothing of `fpunch_snapshot()` to copy. Reflink is deeply tied to
inodes and subvolumes (`remap_range()`); object clones through it are a
later project.

## Options, local copies and reconcile

A write is given its options by the store: compression, checksum and
target from the pool, and the number of replicas from the group's local
copy count on this store. Background work (reconcile, copygc, data moves)
has to find the same options from a key alone, which is what the pool mode
of `get_io_opts()` does: the key's position gives pool and group, and their
settings are small records in `cluster_state`.

When a group's local copy count changes, the store sets a scan cookie for
the group's range and reconcile rewrites the data, as it does for an inode
whose options changed. Where the node asks for it, the store says when
that is done.

## Ordered maps

A map's keys are byte strings; btree keys are fixed width. The structure is
a burst trie whose nodes are ranges of the btree.

- A **node** is a key range: the pool, the top 24 bits of the map's hash,
  and a node number. The offset field holds the next eight bytes of the
  map key at the node's depth, its **segment**
  ([why eight](#the-key-of-cluster_maps)).
- A node holds **containers**: values of up to 2000 bytes, each a sorted,
  prefix-compressed run of entries covering the map keys from its position
  up to the next item's.
- A lookup finds the last item at or before the search key's segment: a
  container is searched, a pointer is followed. A scan walks items in
  btree order.
- A container is **cut** at a segment boundary once it passes about 500
  bytes: an update rewrites its container, and small containers keep that
  cheap in the journal. Entries that share a segment stay together up to
  the 2000-byte limit. Past it they **burst**: they move to a child node,
  and a pointer takes their place.
- A **pointer** carries the bytes its child's keys share, so chains of
  single children collapse and a long common prefix costs one level. A key
  that later leaves those bytes puts a node in between.

A map with well-spread keys is one node, and a lookup is one btree lookup.
It deepens only where many keys share a segment. An entry, key and value
together, has to fit a container: about 1.9 KiB.

Each entry carries the version that last set it, and can be marked stale,
which is how a map records what it is missing key by key.

### What the spike found

The third spike built this on a model of the btree and ran it with ten
million keys shaped like S3's (branch `spike/ordered-map`, in
`cluster/spike/ordmap`). Sizes are estimates; nothing ran on the engine.
Btree lookups for one get:

| Keys | 5 key bytes a level | 8 | 12 |
|---|---|---|---|
| Random names of 36 hex characters | 1.6, in 540 000 nodes | 1, in one node | 1, in one node |
| A counter under a fixed prefix | 3 | 2 | 2 |
| An eight-level hierarchy, arriving in no order | 4.3 | 3.2 | 3.2 |
| The same, arriving sorted | 5.8 | 5.1 | 3.5 |

- A listing page of 1000 keys costs 11 to 37 lookups and reads 460 to 620
  items in btree order. Skipping a directory in a delimiter listing is one
  descent, whatever the directory holds.
- With eight key bytes or more, an insert puts 300 to 640 bytes in the
  journal when containers are cut at 500 bytes, and 1.0 to 1.7 KiB when
  they are filled to 2000. The smaller cut costs four to eight points of
  space.
- Deleting every entry leaves the btree empty. A node goes only when it is
  empty, so a map that thins out keeps its depth.
- Keys that arrive sorted, as a bulk upload's and a backfill's do, give the
  deepest shape. The shape is local to a replica.

### The key of `cluster_maps`

The node number is in the inode field, beside the pool and the top 24 bits
of the hash, and the whole offset field is the segment. The first design
had the node number in the offset field, which left five key bytes a
level; the spike found that too few.

| | Inode | Offset | Key bytes a level |
|---|---|---|---|
| First design | pool, hash | node number (24 bits), segment | 5 |
| Chosen | pool, top 24 bits of the hash, node number (24 bits) | segment | 8 |

The snapshot field can add four key bytes: the first spike found it an
ordinary key field on a transactional btree, through journal replay and
fsck. Twelve bytes a level matter where keys arrive sorted, as a
backfill's do: 5.1 lookups become 3.5 in the table above. Proposed: the
segment is twelve bytes, its last four in the snapshot field.

What it costs:

- A pool has at most 2^24 groups, so that a group stays one key range.
- Maps under one hash prefix share node numbers. A node number is drawn at
  random and checked free in the transaction that writes the node's first
  item, as a data id is.
- A node's key no longer names its map. fsck finds a map's nodes by
  walking from the root in its header, and what nothing reaches is an
  orphan. Deleting a map walks its pointers. The first design needed both
  as well, for two maps with the same hash.

## fsck

Two or three passes (run-order slots are scarce: 12 of 64 are free), all
able to run online, and a small budget of error ids (64 of 512 are free).

Checked:

- every header: valid, at a slot of the hash of its name, group in range;
- every set of extents in `object_data` has exactly one owner, and nothing
  reaches past the size its owner gives it;
- `objects_missing` agrees with the headers;
- every log is contiguous, and each group's state satisfies
  applied <= commit <= end of log;
- every map is well formed: containers sorted, ranges disjoint, pointers
  reach nodes, entries counted, and every node reached from one header.

Repair never invents data. Where a local repair cannot be exact, the object
is marked missing and fetched from a peer. On a one-node cluster it is
reported damaged.

Two keys that claim one space are such a case: the keys do not say which
of them was written last. Object data gives the space up. Both keys become
error keys and both objects are marked missing; if the other key is a
file's, the file keeps the space.

## Accounting and capacity

One new accounting type, per pool: objects, bytes, sectors on disk. Headers
feed the first two through their trigger, extents the third. The spike
counted extents under `Inum` at the pool's first position instead, which
needs no new type and agrees with fsck's recount, but has no place for
objects and bytes.

Both personalities draw on one allocator. A cap on the cluster side is an
option of the instance; the store reports the smaller of the cap's
remainder and the free space as its capacity.

## Ids and the feature gate

| Table | Free | Used here | Numbering until reserved |
|---|---|---|---|
| Btree ids | 34 (29 to 62) | 6 | Next free, renumbered at each rebase. Gaps cost a root slot each and break `Btree::from_raw()`. |
| Key types | 22 (42 to 63) | 5 | From 63 down. Gaps are free. |
| Recovery passes | 12 run-order slots; stable ids to 127 | 2 or 3 | Stable ids from 127 down. |
| fsck error ids | 64 (448 to 511) | about 16 | From 511 down. |
| Accounting types | 19 (13 to 31) | 1 | Next free. The reader stops at the first unknown type, so a gap would hide ours. |
| Feature | bit 63, or `features_hi` | 1 | A bit, not a metadata version: versions are one line and upstream owns the next. |

The feature bit makes stock bcachefs refuse the instance, which is right:
it would not know the new btrees' triggers or how to drop a device holding
object data. Until upstream reserves the ids, an instance with the feature
does not survive a renumbering and holds test data only.

## The seam: LocalStore

A core does no input or output: it hands requests to its shell and is
handed the answers. The node shell and the simulator reach storage through
one trait, which the stores implement; how its calls are spread over
threads is the shell's business. Rules and sections named here are those
of [protocol.md](protocol.md).

What a group replica asks:

- **Changes**, which take effect in the order they are issued: append
  entries after the end of the log, each with its payload inline, staged
  or absent; drop the tail (G2); start the log again at a point, which
  leaves all the group's data unscanned (4.4); apply up to a commit point;
  note that an object is not as a complete replica has it, which lists it
  as missing; install a piece of an object as of an entry, which the store
  takes or refuses; move the backfill cursor; trim applied entries from
  the head; make the replica, set its local copies, drop it.
- **Staging** a payload, outside that order: it is slow, and must not hold
  up the log of its group.
- **Reads**: the log, to send it again and for its request ids; for
  clients a range of a blob, an object's version and size, keys of a map;
  for a write with a precondition the version of its object, and of the
  keys that it names (3.3); for another replica the piece of an object
  that begins at a place in it, a byte of a blob or a key of a map, and is
  no larger than asked, with the object's version, where the next piece
  begins and how far this replica has applied, or the answer that the
  object is missing here, and the names and versions in a range of hashes;
  the names that are missing.

What the store tells unasked: how much of the log is durable; that an
object stopped or started being whole; that the local copies it was asked
for are in place; a device changing state; capacity.

The node's own state, bytes that the store does not interpret, is put,
deleted and read back as records.

The contract:

1. **Order.** A group's changes take effect in the order issued, and a read
   reflects every change issued before it.
2. **Reads are atomic.** A read shows an object as some applied point left
   it, never between two entries or inside one.
3. **Durability.** The store reports in order how many of the appends, tail
   drops and restarts that a replica asked for since the node started are
   durable. A move of the cursor and a change of the local copies are
   answered when they are durable, and so is an install that makes an
   object whole and an apply that leaves an object missing or makes one
   whole: a replica says that it is whole, or done with its backfill, or
   that it keeps more copies, only of what a crash cannot take back. A drop
   is answered when it is durable, and the store reports nothing of the
   replica after that: one that is made again in its place counts from
   nothing. Nothing waits for another apply, for a piece that is not the
   last of its object, or for a trim, to be durable.
4. **A crash** keeps the changes up to some point of their order, and at
   least those reported durable. Staged data that no durable entry names
   is gone.
5. **The rules about data are the store's**, kept in one step with the
   data. An entry without payload leaves what it touches missing. A change
   to part of a blob that is missing, or that a backfill has not reached,
   leaves it missing, and changes of it only what pieces have filled (4.3
   to 4.5); a map takes the keys of a batch in any case (G9), and what was
   missing of it stays missing. With what is missing the store notes the
   last entry of it that the log has passed. An install is as of an entry
   that the replica has applied: the core keeps what it fetched until its
   log is there, and an install ahead of the log is a bug of the core
   (G5). The store takes an install only for what the missing set lists,
   and only if it is as of the noted entry or a later one (4.3, G12). An
   object is installed in pieces, and the store keeps with what is missing
   how far it is filled: it takes the first piece whatever it holds of the
   object, in the place of that, and another only where the one before it
   ended, added to it. What it holds of such an object is the object as
   the entries that it has applied leave it, as far as it is filled, and a
   piece that it takes after the first is of that version. With the last
   piece the object is whole. An entry without payload, damage and a log
   that starts again leave nothing filled. What a backfill has not reached
   is not listed: an object there that a scan finds to differ is noted
   first, and is then missing as of what the replica has applied. Where a
   log starts again, what was listed before is missing as of the point
   where it starts. What damage takes is missing as of what the replica
   has applied then, and is recorded after all that was asked before. So
   what a replica holds whole is at every moment the object as the entries
   it has applied leave it (I8).
6. **Completeness.** The store says when an object stops or starts being
   whole, whatever the cause: damage, an entry applied, a note, an install.
   It says so in the order of the changes, and of what a change does before
   it answers that change. Of damage it says so before the core issues its
   next change: a replica that takes an entry for part of a blob has to
   know whether it holds the blob (G9). So damage is recorded as a step of
   the node's loop, and not beside it: a read that finds a media error
   hands it to the loop. A core keeps its replica's missing set in memory
   from that, and reads it once when the node starts: with the answer to
   an apply, it knows the set as the entries up to there leave it.
7. **Local copies.** A change of the count may come with an epoch. The
   store then says, once, when the bytes of every blob that the replica
   holds are in that many copies, and gives the epoch back; where they are
   so already it says it at once. Of a count that a later change has
   replaced it says nothing. The node takes the word for the count that it
   asked at that epoch, and for no other (protocol.md, 5).
8. **Failure.** A change that the store cannot make is the end of the node.
   Staging can fail: no space, no device to write to.

The rules of point 5 hold an entry or an install against the data it
meets, which has to be one step with the change. A core cannot make it
one: applying goes on between its question and the answer. So the model
store is the specification of these rules.

Three implementations: the in-memory model, which is also the specification
the native store is tested against; the native store called directly; and
later the native store reached through the kernel.

The shell waits for the journal after a commit: the transaction's
`journal_res_seq()`, then `flush_seq()`, with the transaction unlocked.
The first spike did so from outside the journal code. That blocks a
kthread, which costs 4 KiB while it waits. The form that blocks nothing
is a `FlushWait` attached to the flush (`Flush::attach()`): read, not run.

## What the first spike found

The spike declared `object_data` and ran the design on image files: three
devices, metadata twice (branch `spike/object-data`). The generic code
writes, reads, compresses and encrypts object data, copygc and reconcile
move it, fsck checks it and it is lost with a device, once the places in
[the table](#what-the-generic-code-has-to-learn) have learned the btree.

- A staged write of 512 MiB is 35 batches and 2048 transactions. The
  staging record is in the first of them, every time. After a kill in the
  middle, the record owns a run of extents with no hole in it.
- Extent nonces are unique under encryption, also after a crash, where
  key versions go on 65536 higher.
- A pool's scan cookie makes reconcile rewrite that pool and no other.
- The snapshot field is an ordinary key field on a transactional btree.
- One journal flush covers many commits without help from the store. With
  every commit waiting for its flush, on a file on an NVMe disk:

  | Committers | Commits a second | Commits a journal write |
  |---|---|---|
  | 1 | 703 | 1 |
  | 8 | 2 858 | 4.4 |
  | 64 | 18 479 | 33 |
  | 256 | 68 043 | 129 |
  | 64, waiting with the transaction locked | 632 | 1 |

Not run: a raw device, a real disk pulled, erasure-coded object data.

## Open

- Whether small objects live in their header.
- Whether the group state belongs in the key cache.
- The default threshold for writes that ride the journal.
- Whether one apply transaction may carry several entries.
- How a group is named in keys, so that a split needs no rewriting.
- Where exactly loss is recorded: where an error key is made, and in the
  read path for what never becomes one. The generic code records nothing
  for object data today.
- Retries of a failed stage: how many, or the failed device named to the
  allocator; and who sets a device read-write again.
- A checksum of an object's data in its header. It would say which of two
  objects that claim one space is right.
- A staged payload that a disk takes before its entry is applied. The
  replica that applies the entry is left with its object missing, which is
  the rule above. A primary that has to send the entry to a member cannot,
  and committing without that member would commit a write that nobody
  holds: it has to let the group go to a member that lacks the entry, which
  leads without it. The cores stage nothing yet, and the model keeps every
  payload with the log.
