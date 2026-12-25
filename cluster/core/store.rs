// SPDX-License-Identifier: GPL-2.0

//! What a group replica asks of the store under it, and what it is told
//! (doc/cluster/store.md, The seam, has the contract). A core calls nothing:
//! it hands its shell a Request and is handed the Answer, and the Events.
//!
//! A position in a log is a seq. A log holds the entries after its base, up
//! to its end.

use alloc::vec::Vec;

use crate::ids::{Epoch, GroupId};
use crate::object::{Action, HashKey, Keys, NameHash, ObjectId, RequestId, Version};
use crate::wire::{self, Bytes, DecodeError, Reader, Wire, Writer};
use crate::wire_struct;

/// A log entry, without the bytes of its write.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Entry {
    pub epoch:   Epoch,
    pub request: RequestId,
    pub name:    Bytes,
    pub action:  Action,
}

wire_struct!(Entry { epoch, request, name, action });

impl Entry {
    pub fn object(&self) -> ObjectId {
        ObjectId { kind: self.action.kind(), name: self.name.clone() }
    }
}

/// Names staged bytes to the replica that staged them.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct DataId(pub u32);

/// Where an appended entry has the bytes of its write.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Payload {
    Inline(Bytes),
    Staged(DataId),
    /// A delete has none. Any other entry came without them, and what it
    /// touches is to be fetched.
    Absent,
}

/// An object as one replica gives it to another, with its version. None
/// where there is no such object.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Content {
    Blob(Option<(Version, Bytes)>),
    Map(Option<(Version, Keys)>),
}

impl Wire for Content {
    fn enc(&self, w: &mut Writer) {
        match self {
            Content::Blob(blob) => {
                1u8.enc(w);
                blob.enc(w);
            }
            Content::Map(map) => {
                2u8.enc(w);
                map.enc(w);
            }
        }
    }

    fn dec(r: &mut Reader<'_>) -> wire::Result<Self> {
        match u8::dec(r)? {
            1 => Ok(Content::Blob(Wire::dec(r)?)),
            2 => Ok(Content::Map(Wire::dec(r)?)),
            _ => Err(DecodeError::Invalid("Content")),
        }
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Request {
    // Changes, which take effect in the order they are issued.
    /// A replica with an empty log and no objects, in a pool of this key,
    /// that keeps the bytes of a blob in so many local copies.
    Create { key: HashKey, copies: u8 },
    Drop,
    /// The local copies that it keeps from here on. With @say, the store
    /// says when they are in place, and with that epoch.
    Copies { copies: u8, say: Option<Epoch> },
    /// After the end of the log.
    Append { entries: Vec<(Entry, Payload)> },
    /// The entries after @end go (G2). None of them is applied.
    Truncate { end: u64 },
    /// The log goes, to begin again after @base, an entry of @epoch. What
    /// the replica holds is unscanned from here on (4.4).
    Restart { base: u64, epoch: Epoch },
    Apply { upto: u64 },
    /// The object is not as a replica that is whole has it. It is missing
    /// from here on.
    Differs { object: ObjectId },
    /// What a fetch brought: the object as its source had it, having applied
    /// up to @as_of. This replica has applied that far too (G5).
    Install { name: Bytes, as_of: u64, content: Content },
    /// What hashes below @upto is scanned, or with none, everything.
    Scanned { upto: Option<NameHash> },
    /// The entries up to @upto go from the head. All of them are applied.
    Trim { upto: u64 },

    /// Bytes for an entry on @object that is yet to be appended. Not in the
    /// order of the changes: it takes long, and nothing waits for it.
    Stage { object: ObjectId, payload: Bytes },

    // Reads, each of what the changes issued before it have made.
    Load,
    /// The entries after @after up to @upto, with the bytes they still have
    /// if @payloads.
    ReadLog { after: u64, upto: u64, payloads: bool },
    Read { name: Bytes, at: u64, len: u64 },
    Stat { object: ObjectId },
    /// For what a write expects (3.3): the version of the object, and of
    /// each of @keys if it is a map.
    Versions { object: ObjectId, keys: Vec<Bytes> },
    Get { name: Bytes, keys: Vec<Bytes> },
    /// The keys from @from to before @to, @limit at most.
    ScanKeys { name: Bytes, from: Bytes, to: Option<Bytes>, limit: u32 },
    Fetch { object: ObjectId },
    /// The objects in the order of their hashes, from @from on: @limit of
    /// them, and then those that hash as the last one does. A backfill's
    /// cursor does not matter here: what is beyond it comes as it is held.
    Scan { from: NameHash, limit: u32 },
    /// As Scan, of the names that are missing.
    Missing { from: NameHash, limit: u32 },
}

/// The object is not whole here.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Missing;

/// Staging found no space.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct NoSpace;

/// What a read finds of an object: it, or that there is none.
pub type Found<T> = Result<Option<T>, Missing>;

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Loaded {
    pub base:       u64,
    pub base_epoch: Epoch,
    pub end:        u64,
    pub applied:    u64,
    /// Of a backfill, if one is under way.
    pub cursor:     Option<NameHash>,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Answer {
    Done,
    /// Whether the install was taken.
    Installed(bool),
    Staged(Result<DataId, NoSpace>),
    Loaded(Loaded),
    Log(Vec<(Entry, Option<Bytes>)>),
    /// The bytes, and the blob's size and version.
    Read(Found<(Bytes, u64, Version)>),
    /// The version, and the size: the bytes of a blob, the keys of a map.
    Stat(Found<(Version, u64)>),
    /// The version, and that of each key asked for.
    Versions(Found<(Version, Vec<Option<Version>>)>),
    /// What each key asked for has.
    Got(Found<Vec<Option<(Version, Bytes)>>>),
    /// The keys, and whether there are more before @to.
    Keys(Found<(Keys, bool)>),
    /// How far the replica has applied, and the object as that leaves it.
    Fetched(Result<(u64, Content), Missing>),
    /// How far the replica has applied, the objects with the versions of
    /// those that are whole, and the hash to go on from if there are more.
    Scan { as_of: u64, objects: Vec<(ObjectId, Result<Version, Missing>)>, next: Option<NameHash> },
    /// The names, and the hash to go on from if there are more.
    Missing(Vec<ObjectId>, Option<NameHash>),
}

/// What the store tells unasked.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Event {
    /// The persist of this number is durable, and so is every one before.
    Persisted(u64),
    /// Of the appends, truncations and restarts that the group was asked
    /// for since the node started, the first so many are durable.
    Flushed(GroupId, u64),
    /// An object was listed as missing, or is whole again.
    Whole(GroupId, ObjectId, bool),
    /// The bytes of every blob that the replica holds are in the local copies
    /// that it was asked to keep with this epoch.
    Copies(GroupId, Epoch),
}
