// SPDX-License-Identifier: GPL-2.0

//! What a group replica asks of the store under it, and what it is told
//! (doc/cluster/store.md, The seam, has the contract). A core calls nothing:
//! it hands its shell a Request and is handed the Answer, and the Events.
//!
//! A position in a log is a seq. A log holds the entries after its base, up
//! to its end.

use alloc::vec::Vec;

use crate::ids::{Epoch, GroupId};
use crate::object::{Action, HashKey, Keys, Kind, NameHash, ObjectId, RequestId, Version};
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

impl Content {
    pub fn kind(&self) -> Kind {
        match self {
            Content::Blob(_) => Kind::Blob,
            Content::Map(_) => Kind::Map,
        }
    }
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

/// Where a piece of an object begins: at a byte of a blob, or at a key of a
/// map.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Place {
    Byte(u64),
    Key(Bytes),
}

impl Place {
    /// Where the first piece begins.
    pub fn start(kind: Kind) -> Place {
        match kind {
            Kind::Blob => Place::Byte(0),
            Kind::Map => Place::Key(Bytes(Vec::new())),
        }
    }

    pub fn kind(&self) -> Kind {
        match self {
            Place::Byte(_) => Kind::Blob,
            Place::Key(_) => Kind::Map,
        }
    }
}

impl Wire for Place {
    fn enc(&self, w: &mut Writer) {
        match self {
            Place::Byte(at) => {
                1u8.enc(w);
                at.enc(w);
            }
            Place::Key(key) => {
                2u8.enc(w);
                key.enc(w);
            }
        }
    }

    fn dec(r: &mut Reader<'_>) -> wire::Result<Self> {
        match u8::dec(r)? {
            1 => Ok(Place::Byte(Wire::dec(r)?)),
            2 => Ok(Place::Key(Wire::dec(r)?)),
            _ => Err(DecodeError::Invalid("Place")),
        }
    }
}

/// A part of an object as one replica gives it to another (4.3): what the
/// object has from @from up to @next, or with none to its end, under the
/// version of the whole. An object that is not there is one piece.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Piece {
    pub from:    Place,
    pub content: Content,
    pub next:    Option<Place>,
}

impl Piece {
    /// Whether it is as a store gives one. A store that is asked to take a
    /// piece is asked to take none that is not.
    fn sound(&self) -> bool {
        match (&self.from, &self.content, &self.next) {
            (from, Content::Blob(None) | Content::Map(None), None) => from.kind() == self.content.kind(),
            (Place::Byte(_), Content::Blob(Some(_)), None) => true,
            (Place::Byte(at), Content::Blob(Some((_, bytes))), Some(Place::Byte(next))) => {
                !bytes.0.is_empty() && at.checked_add(bytes.0.len() as u64) == Some(*next)
            }
            (Place::Key(from), Content::Map(Some((_, keys))), next) => {
                let follows = |next: &Place| match (next, keys.last_key_value()) {
                    (Place::Key(next), Some((last, _))) => last < next,
                    _ => false,
                };
                keys.first_key_value().is_none_or(|(first, _)| from <= first) && next.as_ref().is_none_or(follows)
            }
            _ => false,
        }
    }
}

impl Wire for Piece {
    fn enc(&self, w: &mut Writer) {
        self.from.enc(w);
        self.content.enc(w);
        self.next.enc(w);
    }

    fn dec(r: &mut Reader<'_>) -> wire::Result<Self> {
        let piece = Piece { from: Wire::dec(r)?, content: Wire::dec(r)?, next: Wire::dec(r)? };
        if piece.sound() { Ok(piece) } else { Err(DecodeError::Invalid("Piece")) }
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
    /// What a fetch brought: a piece of the object as its source had it,
    /// having applied up to @as_of. This replica has applied that far too
    /// (G5).
    Install { name: Bytes, as_of: u64, piece: Piece },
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
    /// The piece of the object that begins at @from: @limit bytes of a blob
    /// at the most; of a map the keys whose bytes, with those of their
    /// values, are no more than that, and one key at the least.
    Fetch { object: ObjectId, from: Place, limit: u32 },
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
    /// How far the replica has applied, and the piece as that leaves it.
    Fetched(Result<(u64, Piece), Missing>),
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

#[cfg(test)]
mod tests {
    use super::*;

    const V: Version = Version { epoch: Epoch(1), seq: 1 };

    fn bytes(of: &str) -> Bytes {
        Bytes(of.as_bytes().to_vec())
    }

    fn blob(at: u64, data: &str, next: Option<u64>) -> Piece {
        Piece { from: Place::Byte(at), content: Content::Blob(Some((V, bytes(data)))), next: next.map(Place::Byte) }
    }

    fn map(from: &str, keys: &[&str], next: Option<&str>) -> Piece {
        let keys = keys.iter().map(|key| (bytes(key), (V, bytes("v")))).collect();
        let next = next.map(|key| Place::Key(bytes(key)));
        Piece { from: Place::Key(bytes(from)), content: Content::Map(Some((V, keys))), next }
    }

    fn none(from: Place, content: Content) -> Piece {
        Piece { from, content, next: None }
    }

    fn crosses(piece: &Piece) -> bool {
        match wire::decode::<Piece>(&wire::encode(piece, wire::VERSION), wire::VERSION) {
            Ok(crossed) => {
                assert_eq!(crossed, *piece);
                true
            }
            Err(error) => {
                assert_eq!(error, DecodeError::Invalid("Piece"));
                false
            }
        }
    }

    #[test]
    fn a_piece_crosses_the_wire_if_it_is_as_a_store_gives_one() {
        let given = [
            blob(0, "", None),
            blob(0, "abc", None),
            blob(0, "abc", Some(3)),
            blob(3, "de", Some(5)),
            blob(7, "", None),
            map("", &[], None),
            map("", &["a", "b"], None),
            map("", &["a", "b"], Some("c")),
            map("b", &["b"], Some("b0")),
            map("c", &[], None),
            none(Place::Byte(0), Content::Blob(None)),
            none(Place::Byte(4), Content::Blob(None)),
            none(Place::Key(bytes("k")), Content::Map(None)),
        ];
        for piece in &given {
            assert!(crosses(piece), "{piece:?}");
        }

        let never = [
            // One that is not the last has bytes, and the next begins where
            // they end
            blob(0, "", Some(0)),
            blob(0, "abc", Some(2)),
            blob(0, "abc", Some(4)),
            blob(u64::MAX, "a", Some(0)),
            // Its keys are from where it begins on, and the next begins after
            // the last of them
            map("b", &["a", "b"], None),
            map("", &[], Some("a")),
            map("", &["a", "b"], Some("b")),
            map("", &["a", "b"], Some("a")),
            // A blob has no keys, and a map no bytes
            Piece { next: Some(Place::Key(bytes("c"))), ..blob(0, "abc", None) },
            Piece { from: Place::Key(bytes("")), ..blob(0, "abc", None) },
            Piece { from: Place::Byte(0), ..map("", &["a"], None) },
            Piece { next: Some(Place::Byte(1)), ..map("", &["a"], None) },
            none(Place::Key(bytes("")), Content::Blob(None)),
            none(Place::Byte(0), Content::Map(None)),
            // What is not there has no more to come
            Piece { next: Some(Place::Byte(1)), ..none(Place::Byte(0), Content::Blob(None)) },
            Piece { next: Some(Place::Key(bytes("a"))), ..none(Place::Key(bytes("")), Content::Map(None)) },
        ];
        for piece in &never {
            assert!(!crosses(piece), "{piece:?}");
        }
    }

    #[test]
    fn a_place_is_a_byte_of_a_blob_or_a_key_of_a_map() {
        for place in [Place::Byte(0), Place::Byte(u64::MAX), Place::Key(bytes("")), Place::Key(bytes("k"))] {
            assert_eq!(wire::decode::<Place>(&wire::encode(&place, wire::VERSION), wire::VERSION), Ok(place));
        }
        let other = wire::encode(&(3u8, 0u64), wire::VERSION);
        assert_eq!(wire::decode::<Place>(&other, wire::VERSION), Err(DecodeError::Invalid("Place")));
        assert_eq!((Place::start(Kind::Blob), Place::start(Kind::Map)), (Place::Byte(0), Place::Key(bytes(""))));
        assert_eq!((Place::Byte(7).kind(), Place::Key(bytes("k")).kind()), (Kind::Blob, Kind::Map));
    }
}
