# Front ends

Status: *proposed*. The S3 gateway is phase 5 of [plan.md](plan.md), the
block device phase 7. A POSIX front end is later and only sketched.

Front ends are clients. They link the client core, hold no state of their
own that matters, and can run in any number.

## S3 gateway

### Scope

Decided: generic S3 first, with room kept in the formats for the rest.

| In the MVP | Later, formats leave room |
|---|---|
| Buckets: create, delete, list, head | Versioning |
| Objects: PUT, GET with ranges, HEAD, DELETE, multi-delete | Lifecycle rules |
| CopyObject, by copying the data | Object lock and retention |
| ListObjectsV2 and V1: prefix, delimiter, continuation | Bucket policies, ACLs |
| Multipart: create, upload part, complete, abort, list | Tagging, CORS, website |
| Signature V4 in headers and in the query (presigned URLs) | Server-side encryption with customer or KMS keys |
| Streaming chunked uploads | Replication, notifications |
| Conditional requests, user metadata, standard headers | STS and IAM |
| Path-style and virtual-hosted addressing, TLS | Storage classes mapped to pools |

The MVP is defined by a pinned subset of Ceph's s3-tests, chosen when phase
5 starts. Load is tested with warp.

### Layout in the cluster

Three pools to begin with: `s3.meta` and `s3.index` hold maps, `s3.data`
holds blobs.

| What | Where | Key and value |
|---|---|---|
| Users | one map in `s3.meta` | access key to user, sealed secret, status |
| Buckets | one map in `s3.meta` | bucket name to bucket id, owner, shard count, data pool, flags |
| A bucket's index | *n* maps in `s3.index`, named by bucket id and shard number | S3 key to index record |
| Object data | blobs in `s3.data`, named by bucket id, upload id and stripe number | bytes |

An S3 key is hashed to one of the bucket's shards. The shard count is fixed
when the bucket is made in the MVP.

Inside a shard map, keys carry a one-byte namespace: objects, pending
uploads, multipart uploads, and blobs waiting to be deleted.

### The index record

One versioned record per S3 key:

- record format version;
- the upload id that wrote it, which also names its blobs;
- size, ETag, modification time, content type and the standard headers;
- user metadata, inline when small, otherwise in a blob;
- stripe size and, for a multipart object, its list of parts, inline when
  small, otherwise in a manifest blob;
- flags, with room for delete markers and a version chain.

A single-part object needs no list of blobs: their names follow from the
upload id and the stripe size. A stripe is at most one operation's payload
(8 MiB proposed, see [store.md](store.md#writes)), so that every stripe is
written by replacing a whole blob. Very small objects are stored in the
record itself.

### PUT

1. Authenticate. Choose a random upload id.
2. Note the upload as pending in the shard. In parallel, stream the body
   into blobs, stripe by stripe, a bounded number at a time, while computing
   the ETag and checking the payload hash.
3. One atomic batch on the shard: set the key to the new record, drop the
   pending note, and, if the key had a record, queue its blobs for deletion.
4. Reply.

A PUT is two replicated round trips after the data: the pending note runs
beside the data, and the batch commits the object. An object small enough
to live in its record is one round trip.

Blob writes replace whole objects, so they need no existing data and no
recovery step first (rule G9 in [protocol.md](protocol.md)).

A sweeper deletes the blobs of pending uploads that are older than a
deadline, and the blobs queued for deletion after a grace period long
enough for readers of the old version to finish. Any gateway may sweep a
shard; they take turns by a lease kept in the shard.

### GET, HEAD, DELETE

GET reads the record from the shard's primary, then the stripes the
requested range covers, and streams them. HEAD reads the record. DELETE is
one batch: remove the key, queue its blobs.

### LIST

A listing merges ordered range scans of the bucket's shards. With a
delimiter it skips: after reporting a common prefix it seeks every shard
past that prefix. The cost of a page grows with the number of shards, which
is why the count is modest by default. Indexes sharded by key range, where
a listing touches one shard, are a later phase.

### Multipart

- *Create* notes the upload in the shard.
- *UploadPart* writes the part's blobs and sets a part entry; a part
  uploaded again queues the earlier attempt's blobs.
- *Complete* is one batch: set the key to a record with the parts, drop the
  upload's entries, queue the old record's blobs. If the part list is too
  large for a record it goes into a manifest blob first.
- *Abort* queues everything.

### Consistency

S3's read-after-write and list-after-write consistency follow from
linearizable map operations. Concurrent PUTs to one key leave one winner
and never a mix, because each record names its own blobs.

### Errors

What the cluster cannot do now is an error of the server, 503, and never
an answer about the key. That holds for an object that is unfound
([protocol.md](protocol.md), 4.6): while the stores that may hold a record
or a stripe are away, a GET fails. It is not told "no such key", which
would say that there is nothing to wait for.

### The process

A separate binary, built on tokio, hyper and rustls (decision 11), linking
only the client core. It is configured with cluster addresses, the cluster
secret, a listen address and a certificate. Users and buckets are managed
with `bcachefs cluster s3 ...`.

## Block device

Decided: for QEMU and Firecracker first.

- **Images.** An image's metadata is in a map: name, id, size, object size
  (4 MiB by default). Its data is in blobs named by image id and object
  number. Objects that were never written do not exist and read as zeros.
- **I/O.** A write is a partial overwrite of one or two objects; a discard
  truncates or deletes. Every acknowledged write is durable, so a guest's
  flush only has to wait for writes in flight. Small writes ride the journal
  ([store.md](store.md#writes)).
- **Errors.** An object that is unfound ([protocol.md](protocol.md), 4.6)
  is an I/O error to the guest, for a read of it and for a write to part of
  it. It never reads as zeros: that is what an object that does not exist
  reads as.
- **One writer.** An image is open for writing by one client at a time,
  through a lease recorded in the image's metadata. Taking the lease from a
  holder that may still be alive needs that holder fenced: the authority
  blocks its client id in the map, and primaries refuse blocked
  clients. To be designed in detail before phase 7, together with client
  credentials ([architecture.md](architecture.md#security)).
- **ublk first.** A ublk server on the client core gives the host a block
  device that both QEMU and Firecracker can use as a drive.
- **vhost-user-blk next**, for speed and to skip the host block layer. QEMU
  supports it fully. Firecracker's vhost-user block support was still marked
  developer preview when checked in December 2026.
- **Snapshots and clones later**, through reflink in the store.

## POSIX, later

A POSIX front end would be a cluster client like the others, not the local
POSIX personality: directories and inodes in maps, file data in blobs. It
needs atomic changes across maps (rename), at least within a group. Object
versions and conditional batches are the pieces it would be built from; the
core must not rule it out. There is no design yet.
