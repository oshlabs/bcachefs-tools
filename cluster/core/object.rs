// SPDX-License-Identifier: GPL-2.0

//! Objects, and what a write does to one (doc/cluster/architecture.md, Data
//! model; doc/cluster/store.md, Identities).

use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use core::iter;

use crate::ids::Epoch;
use crate::wire::{self, Bytes, Reader, Result, Wire, Writer};
use crate::{wire_enum, wire_struct, wire_sum};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum Kind {
    Blob,
    Map,
}

wire_enum!(Kind { Blob = 1, Map = 2 });

/// An object of a pool. Blobs and maps are two name spaces.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct ObjectId {
    pub kind: Kind,
    pub name: Bytes,
}

wire_struct!(ObjectId { kind, name });

/// The log entry that last changed an object, or a key of a map. The entries
/// of a group are in the order of their seq, and so in this order.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Version {
    pub epoch: Epoch,
    pub seq:   u64,
}

wire_struct!(Version { epoch, seq });

/// What a client calls one of its operations: the number it drew when it
/// started, and a count (doc/cluster/protocol.md, 3.7).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct RequestId {
    pub client: u64,
    pub number: u64,
}

wire_struct!(RequestId { client, number });

/// What a write does to its object. The bytes it does it with travel beside
/// it, as its payload: a blob's data, or a packed Batch.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Action {
    /// Replaces a blob whole, or makes it.
    Put,
    /// Changes a blob from @at on. Makes it, and extends it with zeroes.
    Write { at: u64 },
    Delete { kind: Kind },
    /// Sets and deletes keys of a map, all or none. Makes it.
    Batch,
    /// Nothing: the write did not find what it expected
    /// (doc/cluster/protocol.md, 3.3).
    Refused { kind: Kind },
}

wire_sum!(Action { Put = 1 {}, Write = 2 { at }, Delete = 3 { kind }, Batch = 4 {}, Refused = 5 { kind } });

impl Action {
    pub fn kind(&self) -> Kind {
        match self {
            Action::Put | Action::Write { .. } => Kind::Blob,
            Action::Delete { kind } | Action::Refused { kind } => *kind,
            Action::Batch => Kind::Map,
        }
    }
}

/// What a write expects of its object, or of a key of a map, as the writes
/// before it leave it. If it is not so, the write changes nothing.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Expect {
    Absent,
    Present,
    /// It is there, and this is the write that changed it last.
    At { version: Version },
}

wire_sum!(Expect { Absent = 1 {}, Present = 2 {}, At = 3 { version } });

impl Expect {
    /// Whether it is so of what is at version @is, or with none is not there.
    pub fn holds(&self, is: Option<Version>) -> bool {
        match self {
            Expect::Absent => is.is_none(),
            Expect::Present => is.is_some(),
            Expect::At { version } => is == Some(*version),
        }
    }
}

/// For each key a batch names, the value to set, or none to delete the key.
pub type Batch = BTreeMap<Bytes, Option<Bytes>>;

/// The keys of a map, each with the version that set it, and its value.
pub type Keys = BTreeMap<Bytes, (Version, Bytes)>;

/// What a client asks of an object (doc/cluster/architecture.md, Data
/// model): the four writes, and the four reads. A write may say what it
/// expects of its object, and a batch of keys of its map as well: of those
/// that it changes, or of others.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Op {
    Put { name: Bytes, data: Bytes, expect: Option<Expect> },
    Write { name: Bytes, at: u64, data: Bytes, expect: Option<Expect> },
    Delete { object: ObjectId, expect: Option<Expect> },
    Batch { name: Bytes, batch: Batch, expect: Option<Expect>, keys: BTreeMap<Bytes, Expect> },
    /// The bytes of a blob from @at on, @len at most.
    Read { name: Bytes, at: u64, len: u64 },
    Stat { object: ObjectId },
    Get { name: Bytes, keys: Vec<Bytes> },
    /// The keys of a map from @from to before @to, @limit at most.
    Scan { name: Bytes, from: Bytes, to: Option<Bytes>, limit: u32 },
}

wire_sum!(Op {
    Put    = 1 { name, data, expect },
    Write  = 2 { name, at, data, expect },
    Delete = 3 { object, expect },
    Batch  = 4 { name, batch, expect, keys },
    Read   = 5 { name, at, len },
    Stat   = 6 { object },
    Get    = 7 { name, keys },
    Scan   = 8 { name, from, to, limit },
});

impl Op {
    pub fn object(&self) -> ObjectId {
        let (kind, name) = match self {
            Op::Put { name, .. } | Op::Write { name, .. } | Op::Read { name, .. } => (Kind::Blob, name),
            Op::Batch { name, .. } | Op::Get { name, .. } | Op::Scan { name, .. } => (Kind::Map, name),
            Op::Delete { object, .. } | Op::Stat { object } => return object.clone(),
        };
        ObjectId { kind, name: name.clone() }
    }
}

/// What an operation gave. Of a read, nothing where there is no such
/// object.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Done {
    /// The entry of the write: the object is at this version from it on.
    Written { version: Version },
    /// The write did not find what it expected, and changed nothing.
    Refused,
    /// The bytes, and the blob's size and version.
    Read { blob: Option<(Bytes, u64, Version)> },
    /// The version, and the size: the bytes of a blob, the keys of a map.
    Stat { object: Option<(Version, u64)> },
    /// What each key asked for has.
    Got { values: Option<Vec<Option<(Version, Bytes)>>> },
    /// The keys, and whether there are more before the end asked for.
    Keys { keys: Option<(Keys, bool)> },
}

wire_sum!(Done {
    Written = 1 { version },
    Read    = 2 { blob },
    Stat    = 3 { object },
    Got     = 4 { values },
    Keys    = 5 { keys },
    Refused = 6 {},
});

/// Why an operation was not carried out. A write that is told so may be
/// carried out all the same, by a copy of it that is still on its way: only
/// TooLarge is the answer to every copy.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Error {
    /// The node is not the group's primary by its map, which is at @epoch.
    NotPrimary { epoch: Epoch },
    /// Not now. Whoever asked asks again.
    Busy,
    /// The group has fewer copies in sync than its pool's minimum
    /// (doc/cluster/protocol.md, 3.5).
    BelowMinimum,
    TooLarge,
    /// The object is not whole on the primary, and every other replica of
    /// the group has told it that it holds none (doc/cluster/protocol.md,
    /// 4.6). What replaces it whole, or deletes it, is carried out.
    Unfound,
}

wire_sum!(Error { NotPrimary = 1 { epoch }, Busy = 2 {}, BelowMinimum = 3 {}, TooLarge = 4 {}, Unfound = 5 {} });

/// How much an operation may carry (doc/cluster/store.md, Identities and
/// Writes), in bytes.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub name:    usize,
    /// What a put or a write brings, and what a read takes away.
    pub payload: usize,
    pub blob:    u64,
    /// A batch as it is packed,
    pub batch:   usize,
    /// and a key with its value.
    pub pair:    usize,
    /// How many keys a get or a scan takes away, and a batch expects
    /// something of.
    pub keys:    usize,
}

impl Default for Limits {
    fn default() -> Self {
        Limits { name: 255, payload: 8 << 20, blob: (u32::MAX as u64) << 9, batch: 64 << 10, pair: 1900, keys: 1024 }
    }
}

impl Limits {
    pub fn allow(&self, op: &Op) -> bool {
        let pair = |key: &Bytes, value: usize| key.0.len() + value <= self.pair;
        let fits = match op {
            Op::Put { data, .. } => data.0.len() <= self.payload,
            Op::Write { at, data, .. } => {
                data.0.len() <= self.payload && at.checked_add(data.0.len() as u64).is_some_and(|end| end <= self.blob)
            }
            Op::Delete { .. } | Op::Stat { .. } => true,
            Op::Batch { batch, keys, .. } => {
                let pairs = batch.iter().all(|(key, value)| pair(key, value.as_ref().map_or(0, |v| v.0.len())));
                let expected = keys.len() <= self.keys && keys.keys().all(|key| pair(key, 0));
                pairs && expected && wire::encode(batch, wire::VERSION).len() <= self.batch
            }
            Op::Read { len, .. } => *len <= self.payload as u64,
            Op::Get { keys, .. } => keys.len() <= self.keys && keys.iter().all(|key| pair(key, 0)),
            Op::Scan { from, to, limit, .. } => {
                *limit as usize <= self.keys && pair(from, 0) && to.as_ref().is_none_or(|to| pair(to, 0))
            }
        };
        fits && op.object().name.0.len() <= self.name
    }
}

/// The key of a pool's placement hash, which the map holds.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct HashKey(pub [u8; 16]);

impl Wire for HashKey {
    fn enc(&self, w: &mut Writer) {
        self.0.enc(w);
    }

    fn dec(r: &mut Reader<'_>) -> Result<Self> {
        Ok(HashKey(Wire::dec(r)?))
    }
}

/// Where an object lies among those of its pool: the top 48 bits of the
/// placement hash. The 16 below are zero: a store tells names that hash
/// alike apart there.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct NameHash(pub u64);

impl Wire for NameHash {
    fn enc(&self, w: &mut Writer) {
        self.0.enc(w);
    }

    fn dec(r: &mut Reader<'_>) -> Result<Self> {
        Ok(NameHash(Wire::dec(r)?))
    }
}

impl NameHash {
    /// Which of a pool's groups, a power of two of them, the object is in.
    pub fn group(self, groups: u32) -> u32 {
        self.0.checked_shr(64 - groups.trailing_zeros()).unwrap_or(0) as u32
    }
}

impl ObjectId {
    /// The bytes hashed are the kind as it goes over the wire, then the name.
    pub fn hash(&self, key: &HashKey) -> NameHash {
        let kind = match self.kind {
            Kind::Blob => 1,
            Kind::Map  => 2,
        };
        NameHash(siphash24(key, iter::once(kind).chain(self.name.0.iter().copied())) & !0xffff)
    }
}

/// SipHash-2-4 (Aumasson and Bernstein), with which bcachefs hashes names.
fn siphash24(key: &HashKey, bytes: impl Iterator<Item = u8>) -> u64 {
    fn round(v: &mut [u64; 4]) {
        v[0] = v[0].wrapping_add(v[1]);
        v[1] = v[1].rotate_left(13) ^ v[0];
        v[0] = v[0].rotate_left(32);
        v[2] = v[2].wrapping_add(v[3]);
        v[3] = v[3].rotate_left(16) ^ v[2];
        v[0] = v[0].wrapping_add(v[3]);
        v[3] = v[3].rotate_left(21) ^ v[0];
        v[2] = v[2].wrapping_add(v[1]);
        v[1] = v[1].rotate_left(17) ^ v[2];
        v[2] = v[2].rotate_left(32);
    }

    fn block(v: &mut [u64; 4], m: u64) {
        v[3] ^= m;
        round(v);
        round(v);
        v[0] ^= m;
    }

    let half = |at: usize| u64::from_le_bytes(key.0[at..at + 8].try_into().expect("8 bytes"));
    let (k0, k1) = (half(0), half(8));
    let mut v = [
        k0 ^ 0x736f_6d65_7073_6575,
        k1 ^ 0x646f_7261_6e64_6f6d,
        k0 ^ 0x6c79_6765_6e65_7261,
        k1 ^ 0x7465_6462_7974_6573,
    ];

    let (mut m, mut len) = (0u64, 0u64);
    for b in bytes {
        m |= u64::from(b) << (8 * (len % 8));
        len += 1;
        if len % 8 == 0 {
            block(&mut v, m);
            m = 0;
        }
    }
    block(&mut v, m | len << 56);

    v[2] ^= 0xff;
    (0..4).for_each(|_| round(&mut v));
    v[0] ^ v[1] ^ v[2] ^ v[3]
}

#[cfg(test)]
mod tests {
    #[allow(deprecated)]
    use std::hash::{Hasher, SipHasher};

    use super::*;
    use crate::rand::Rng;
    use crate::wire::{VERSION, encode};

    fn object(kind: Kind, name: &[u8]) -> ObjectId {
        ObjectId { kind, name: Bytes(name.to_vec()) }
    }

    #[test]
    fn the_hash_is_siphash_2_4() {
        // the example of the paper's appendix A: the key 00 to 0f, the message 00 to 0e
        let key = HashKey(core::array::from_fn(|i| i as u8));
        assert_eq!(siphash24(&key, 0..15), 0xa129_ca61_49be_45e5);

        let mut r = Rng::new(1);
        for len in 0..200 {
            let key = HashKey(core::array::from_fn(|_| r.u64() as u8));
            let bytes: Vec<u8> = (0..len).map(|_| r.u64() as u8).collect();
            let half = |at: usize| u64::from_le_bytes(key.0[at..at + 8].try_into().unwrap());
            #[allow(deprecated)]
            let mut theirs = SipHasher::new_with_keys(half(0), half(8));
            theirs.write(&bytes);
            assert_eq!(siphash24(&key, bytes.iter().copied()), theirs.finish(), "{len} bytes");
        }
    }

    #[test]
    fn an_object_is_hashed_as_its_kind_and_then_its_name() {
        let key = HashKey([7; 16]);
        for kind in [Kind::Blob, Kind::Map] {
            let hashed = encode(&kind, VERSION).into_iter().chain(*b"name");
            assert_eq!(object(kind, b"name").hash(&key), NameHash(siphash24(&key, hashed) & !0xffff));
        }
        assert_ne!(object(Kind::Blob, b"name").hash(&key), object(Kind::Map, b"name").hash(&key));
        assert_ne!(object(Kind::Blob, b"name").hash(&key), object(Kind::Blob, b"name").hash(&HashKey([8; 16])));
    }

    #[test]
    fn the_group_is_the_top_bits_of_the_hash() {
        let hash = NameHash(0xa5a5_0000_0000_0000);
        assert_eq!([1, 2, 4, 16, 1 << 16].map(|groups| hash.group(groups)), [0, 1, 2, 0xa, 0xa5a5]);
        assert_eq!(NameHash(!0xffff).group(1 << 16), 0xffff);
    }

    #[test]
    fn an_action_is_on_one_kind_of_object() {
        let kinds = [Action::Put, Action::Write { at: 0 }, Action::Batch].map(|a| a.kind());
        assert_eq!(kinds, [Kind::Blob, Kind::Blob, Kind::Map]);
        assert_eq!([Kind::Blob, Kind::Map].map(|kind| Action::Delete { kind }.kind()), [Kind::Blob, Kind::Map]);
        assert_eq!([Kind::Blob, Kind::Map].map(|kind| Action::Refused { kind }.kind()), [Kind::Blob, Kind::Map]);
    }

    #[test]
    fn what_a_write_expects_is_held_against_a_version_or_none() {
        let (v, other) = (Version { epoch: Epoch(3), seq: 9 }, Version { epoch: Epoch(3), seq: 8 });
        let holds = |expect: Expect| [None, Some(v), Some(other)].map(|is| expect.holds(is));
        assert_eq!(holds(Expect::Absent), [true, false, false]);
        assert_eq!(holds(Expect::Present), [false, true, true]);
        assert_eq!(holds(Expect::At { version: v }), [false, true, false]);
    }

    fn b(s: &str) -> Bytes {
        Bytes(s.as_bytes().to_vec())
    }

    #[test]
    fn an_operation_is_on_one_object() {
        let (blob, map) = (object(Kind::Blob, b"a"), object(Kind::Map, b"a"));
        let on_blob = [
            Op::Put { name: b("a"), data: b("x"), expect: None },
            Op::Write { name: b("a"), at: 1, data: b("x"), expect: None },
            Op::Read { name: b("a"), at: 0, len: 1 },
            Op::Delete { object: blob.clone(), expect: None },
            Op::Stat { object: blob.clone() },
        ];
        assert!(on_blob.iter().all(|op| op.object() == blob));
        let on_map = [
            Op::Batch { name: b("a"), batch: Batch::new(), expect: None, keys: BTreeMap::new() },
            Op::Get { name: b("a"), keys: vec![] },
            Op::Scan { name: b("a"), from: b(""), to: None, limit: 1 },
            Op::Delete { object: map.clone(), expect: None },
            Op::Stat { object: map.clone() },
        ];
        assert!(on_map.iter().all(|op| op.object() == map));
    }

    #[test]
    fn an_operation_and_what_comes_of_it_cross_the_wire() {
        fn crosses<T: Wire + PartialEq + core::fmt::Debug>(values: impl IntoIterator<Item = T>) {
            for value in values {
                assert_eq!(wire::decode::<T>(&encode(&value, VERSION), VERSION).as_ref(), Ok(&value));
            }
        }
        let version = Version { epoch: Epoch(3), seq: 9 };
        let batch = Batch::from([(b("k"), Some(b("v"))), (b("l"), None)]);
        let keys = BTreeMap::from([(b("k"), Expect::Absent), (b("j"), Expect::At { version })]);
        crosses([
            Op::Put { name: b("a"), data: b("x"), expect: None },
            Op::Write { name: b("a"), at: 7, data: b("x"), expect: Some(Expect::Present) },
            Op::Delete { object: object(Kind::Map, b"m"), expect: Some(Expect::At { version }) },
            Op::Batch { name: b("m"), batch, expect: Some(Expect::Absent), keys },
            Op::Read { name: b("a"), at: 1, len: 2 },
            Op::Stat { object: object(Kind::Blob, b"a") },
            Op::Get { name: b("m"), keys: vec![b("k"), b("l")] },
            Op::Scan { name: b("m"), from: b("k"), to: Some(b("l")), limit: 5 },
        ]);
        crosses([
            Done::Written { version },
            Done::Read { blob: Some((b("x"), 1, version)) },
            Done::Read { blob: None },
            Done::Stat { object: Some((version, 4)) },
            Done::Got { values: Some(vec![Some((version, b("v"))), None]) },
            Done::Keys { keys: Some((Keys::from([(b("k"), (version, b("v")))]), true)) },
            Done::Refused,
        ]);
        crosses([Error::NotPrimary { epoch: Epoch(4) }, Error::Busy, Error::BelowMinimum, Error::TooLarge]);
        crosses([Action::Put, Action::Write { at: 7 }, Action::Batch, Action::Refused { kind: Kind::Map }]);
    }

    #[test]
    fn an_operation_is_allowed_up_to_each_limit() {
        let limits = Limits { name: 3, payload: 4, blob: 10, batch: 1 << 10, pair: 6, keys: 2 };
        let allow = |op: Op| limits.allow(&op);

        assert!(allow(Op::Delete { object: object(Kind::Blob, b"abc"), expect: None }));
        assert!(!allow(Op::Delete { object: object(Kind::Blob, b"abcd"), expect: None }));
        assert!(!allow(Op::Stat { object: object(Kind::Map, b"abcd") }));

        let put = |name: &str, data: &str| Op::Put { name: b(name), data: b(data), expect: None };
        assert!(allow(put("a", "1234")));
        assert!(!allow(put("a", "12345")));
        assert!(!allow(put("abcd", "1")));

        // A write of a part ends within what a blob may be
        let write = |at: u64, data: &str| Op::Write { name: b("a"), at, data: b(data), expect: None };
        assert!(allow(write(6, "1234")));
        assert!(!allow(write(7, "1234")));
        assert!(!allow(write(0, "12345")));
        assert!(!allow(write(u64::MAX, "1")));

        assert!(allow(Op::Read { name: b("a"), at: 99, len: 4 }));
        assert!(!allow(Op::Read { name: b("a"), at: 0, len: 5 }));

        let expects = |keys: &[&str]| keys.iter().map(|key| (b(key), Expect::Present)).collect();
        let batch = |pairs: &[(&str, Option<&str>)], keys: &[&str]| {
            let batch = pairs.iter().map(|(key, value)| (b(key), value.map(b))).collect();
            Op::Batch { name: b("m"), batch, expect: None, keys: expects(keys) }
        };
        assert!(allow(batch(&[("key", Some("val")), ("keykey", None)], &[])));
        assert!(!allow(batch(&[("key", Some("val")), ("key2", Some("val"))], &[])));
        assert!(!allow(batch(&[("keykeyk", None)], &[])));
        // Of as many keys as a read takes away, it may expect something
        assert!(allow(batch(&[], &["keykey", "l"])));
        assert!(!allow(batch(&[], &["k", "l", "m"])));
        assert!(!allow(batch(&[], &["keykeyk"])));
        let pairs = batch(&[("k1", Some("v")), ("k2", Some("v")), ("k3", None)], &[]);
        let Op::Batch { batch: packed, .. } = &pairs else { unreachable!() };
        let size = encode(packed, VERSION).len();
        assert!(Limits { batch: size, ..limits }.allow(&pairs));
        assert!(!Limits { batch: size - 1, ..limits }.allow(&pairs));

        assert!(allow(Op::Get { name: b("m"), keys: vec![b("keykey"), b("l")] }));
        assert!(!allow(Op::Get { name: b("m"), keys: vec![b("k"), b("l"), b("m")] }));
        assert!(!allow(Op::Get { name: b("m"), keys: vec![b("keykeyk")] }));

        let scan =
            |from: &str, to: Option<&str>, limit: u32| Op::Scan { name: b("m"), from: b(from), to: to.map(b), limit };
        assert!(allow(scan("keykey", Some("keykez"), 2)));
        assert!(allow(scan("", None, 2)));
        assert!(!allow(scan("", None, 3)));
        assert!(!allow(scan("keykeyk", None, 1)));
        assert!(!allow(scan("", Some("keykeyk"), 1)));
    }

    #[test]
    fn the_limits_are_those_of_the_documents() {
        let limits = Limits::default();
        assert_eq!((limits.name, limits.payload, limits.batch), (255, 8 * 1024 * 1024, 64 * 1024));
        // Just under 2^32 sectors
        assert_eq!(limits.blob / 512, (1 << 32) - 1);
        assert_eq!((limits.pair, limits.keys), (1900, 1024));
    }
}
