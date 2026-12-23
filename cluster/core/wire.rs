// SPDX-License-Identifier: GPL-2.0

//! The encoding of what goes over the wire and into records: integers little
//! endian at their width, a count or a length as a u32, and nothing else - no
//! tags and no padding. The order of fields is the order of the code.
//!
//! A value has one encoding, so two nodes with equal state have equal bytes:
//! maps and sets are written in key order and read back only in that order.
//!
//! Both ends of a connection settle on a version (each announces the range it
//! speaks), and a record carries the version it was written at. A reader and
//! a writer know theirs, and a field that came later is written and read only
//! from its version on. That is how a cluster is upgraded one node at a time
//! (doc/cluster/protocol.md, 8).
//!
//! Decoding takes bytes from a peer or from a disk: it fails, and neither
//! panics nor allocates out of proportion to its input.

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::string::String;
use alloc::vec::Vec;

pub const VERSION_MIN: u16 = 1;
pub const VERSION: u16 = 1;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum DecodeError {
    /// The input ends inside a value.
    Truncated,
    /// Input is left after the value.
    Trailing,
    /// Bytes that no writer of this version produces, and what was read.
    Invalid(&'static str),
}

pub type Result<T> = core::result::Result<T, DecodeError>;

pub trait Wire: Sized {
    fn enc(&self, w: &mut Writer);
    fn dec(r: &mut Reader<'_>) -> Result<Self>;
}

pub fn encode<T: Wire>(v: &T, version: u16) -> Vec<u8> {
    let mut w = Writer::new(version);
    v.enc(&mut w);
    w.finish()
}

/// @buf as one T and nothing more.
pub fn decode<T: Wire>(buf: &[u8], version: u16) -> Result<T> {
    if !(VERSION_MIN..=VERSION).contains(&version) {
        return Err(DecodeError::Invalid("version"));
    }
    let mut r = Reader::new(buf, version);
    let v = T::dec(&mut r)?;
    r.end()?;
    Ok(v)
}

/// @v behind the version it is written at: for bytes that are kept, in a
/// record or in the log, and read by a release that came later.
pub fn pack<T: Wire>(v: &T) -> Vec<u8> {
    let mut w = Writer::new(VERSION);
    VERSION.enc(&mut w);
    v.enc(&mut w);
    w.finish()
}

pub fn unpack<T: Wire>(buf: &[u8]) -> Result<T> {
    let (version, rest) = buf.split_at_checked(2).ok_or(DecodeError::Truncated)?;
    decode(rest, u16::dec(&mut Reader::new(version, VERSION))?)
}

pub struct Writer {
    buf:     Vec<u8>,
    version: u16,
}

impl Writer {
    pub fn new(version: u16) -> Self {
        Writer { buf: Vec::new(), version }
    }

    pub fn version(&self) -> u16 {
        self.version
    }

    pub fn raw(&mut self, b: &[u8]) {
        self.buf.extend_from_slice(b);
    }

    pub fn count(&mut self, n: usize) {
        (u32::try_from(n).expect("a count fits a u32")).enc(self);
    }

    pub fn bytes(&mut self, b: &[u8]) {
        self.count(b.len());
        self.raw(b);
    }

    pub fn finish(self) -> Vec<u8> {
        self.buf
    }
}

pub struct Reader<'a> {
    buf:     &'a [u8],
    version: u16,
}

impl<'a> Reader<'a> {
    pub fn new(buf: &'a [u8], version: u16) -> Self {
        Reader { buf, version }
    }

    pub fn version(&self) -> u16 {
        self.version
    }

    pub fn raw(&mut self, n: usize) -> Result<&'a [u8]> {
        let (head, rest) = self.buf.split_at_checked(n).ok_or(DecodeError::Truncated)?;
        self.buf = rest;
        Ok(head)
    }

    /// A count of things that each take a byte at least: one that the rest of
    /// the input cannot hold is refused before anything is allocated for it.
    pub fn count(&mut self) -> Result<usize> {
        let n = u32::dec(self)? as usize;
        if n > self.buf.len() {
            return Err(DecodeError::Truncated);
        }
        Ok(n)
    }

    pub fn bytes(&mut self) -> Result<&'a [u8]> {
        let n = self.count()?;
        self.raw(n)
    }

    pub fn end(&self) -> Result<()> {
        if self.buf.is_empty() { Ok(()) } else { Err(DecodeError::Trailing) }
    }
}

macro_rules! int {
    ($($t:ty),*) => {$(
        impl Wire for $t {
            fn enc(&self, w: &mut Writer) {
                w.raw(&self.to_le_bytes());
            }

            fn dec(r: &mut Reader<'_>) -> Result<Self> {
                let b = r.raw(size_of::<$t>())?;
                Ok(<$t>::from_le_bytes(b.try_into().expect("raw() gives the length asked for")))
            }
        }
    )*};
}

int!(u8, u16, u32, u64);

impl Wire for bool {
    fn enc(&self, w: &mut Writer) {
        (*self as u8).enc(w);
    }

    fn dec(r: &mut Reader<'_>) -> Result<Self> {
        match u8::dec(r)? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(DecodeError::Invalid("bool")),
        }
    }
}

impl<T: Wire> Wire for Option<T> {
    fn enc(&self, w: &mut Writer) {
        self.is_some().enc(w);
        if let Some(v) = self {
            v.enc(w);
        }
    }

    fn dec(r: &mut Reader<'_>) -> Result<Self> {
        Ok(if bool::dec(r)? { Some(T::dec(r)?) } else { None })
    }
}

impl<T: Wire, E: Wire> Wire for core::result::Result<T, E> {
    fn enc(&self, w: &mut Writer) {
        self.is_ok().enc(w);
        match self {
            Ok(v)  => v.enc(w),
            Err(e) => e.enc(w),
        }
    }

    fn dec(r: &mut Reader<'_>) -> Result<Self> {
        Ok(if bool::dec(r)? { Ok(T::dec(r)?) } else { Err(E::dec(r)?) })
    }
}

impl Wire for () {
    fn enc(&self, _: &mut Writer) {}

    fn dec(_: &mut Reader<'_>) -> Result<Self> {
        Ok(())
    }
}

impl<A: Wire, B: Wire> Wire for (A, B) {
    fn enc(&self, w: &mut Writer) {
        self.0.enc(w);
        self.1.enc(w);
    }

    fn dec(r: &mut Reader<'_>) -> Result<Self> {
        Ok((A::dec(r)?, B::dec(r)?))
    }
}

impl<A: Wire, B: Wire, C: Wire> Wire for (A, B, C) {
    fn enc(&self, w: &mut Writer) {
        self.0.enc(w);
        self.1.enc(w);
        self.2.enc(w);
    }

    fn dec(r: &mut Reader<'_>) -> Result<Self> {
        Ok((A::dec(r)?, B::dec(r)?, C::dec(r)?))
    }
}

impl<const N: usize> Wire for [u8; N] {
    fn enc(&self, w: &mut Writer) {
        w.raw(self);
    }

    fn dec(r: &mut Reader<'_>) -> Result<Self> {
        Ok(r.raw(N)?.try_into().expect("raw() gives the length asked for"))
    }
}

impl<T: Wire> Wire for Vec<T> {
    fn enc(&self, w: &mut Writer) {
        w.count(self.len());
        self.iter().for_each(|v| v.enc(w));
    }

    fn dec(r: &mut Reader<'_>) -> Result<Self> {
        (0..r.count()?).map(|_| T::dec(r)).collect()
    }
}

/// A byte string. A Vec<u8> is a Vec of anything, a byte at a time.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
pub struct Bytes(pub Vec<u8>);

impl Wire for Bytes {
    fn enc(&self, w: &mut Writer) {
        w.bytes(&self.0);
    }

    fn dec(r: &mut Reader<'_>) -> Result<Self> {
        Ok(Bytes(r.bytes()?.to_vec()))
    }
}

impl Wire for String {
    fn enc(&self, w: &mut Writer) {
        w.bytes(self.as_bytes());
    }

    fn dec(r: &mut Reader<'_>) -> Result<Self> {
        let s = core::str::from_utf8(r.bytes()?).map_err(|_| DecodeError::Invalid("string"))?;
        Ok(String::from(s))
    }
}

impl<T: Wire + Ord> Wire for BTreeSet<T> {
    fn enc(&self, w: &mut Writer) {
        w.count(self.len());
        self.iter().for_each(|v| v.enc(w));
    }

    fn dec(r: &mut Reader<'_>) -> Result<Self> {
        let mut set = BTreeSet::new();
        for _ in 0..r.count()? {
            let v = T::dec(r)?;
            if set.last().is_some_and(|last| *last >= v) {
                return Err(DecodeError::Invalid("set order"));
            }
            set.insert(v);
        }
        Ok(set)
    }
}

impl<K: Wire + Ord, V: Wire> Wire for BTreeMap<K, V> {
    fn enc(&self, w: &mut Writer) {
        w.count(self.len());
        for (k, v) in self {
            k.enc(w);
            v.enc(w);
        }
    }

    fn dec(r: &mut Reader<'_>) -> Result<Self> {
        let mut map = BTreeMap::new();
        for _ in 0..r.count()? {
            let k = K::dec(r)?;
            if map.last_key_value().is_some_and(|(last, _)| *last >= k) {
                return Err(DecodeError::Invalid("map order"));
            }
            map.insert(k, V::dec(r)?);
        }
        Ok(map)
    }
}

/// Wire for a struct: its fields, in the order given.
#[macro_export]
macro_rules! wire_struct {
    ($name:ident { $($field:ident),* $(,)? }) => {
        impl $crate::wire::Wire for $name {
            fn enc(&self, w: &mut $crate::wire::Writer) {
                $( $crate::wire::Wire::enc(&self.$field, w); )*
            }

            fn dec(r: &mut $crate::wire::Reader<'_>) -> $crate::wire::Result<Self> {
                Ok($name { $( $field: $crate::wire::Wire::dec(r)?, )* })
            }
        }
    };
}

/// Wire for an enum without fields: a byte, as numbered here.
#[macro_export]
macro_rules! wire_enum {
    ($name:ident { $($variant:ident = $tag:literal),* $(,)? }) => {
        impl $crate::wire::Wire for $name {
            fn enc(&self, w: &mut $crate::wire::Writer) {
                let tag: u8 = match self { $( $name::$variant => $tag, )* };
                $crate::wire::Wire::enc(&tag, w);
            }

            fn dec(r: &mut $crate::wire::Reader<'_>) -> $crate::wire::Result<Self> {
                match <u8 as $crate::wire::Wire>::dec(r)? {
                    $( $tag => Ok($name::$variant), )*
                    _ => Err($crate::wire::DecodeError::Invalid(stringify!($name))),
                }
            }
        }
    };
}

/// Wire for an enum whose variants have named fields: a byte, as numbered
/// here, and then the fields in the order given.
#[macro_export]
macro_rules! wire_sum {
    ($name:ident { $($variant:ident = $tag:literal { $($field:ident),* $(,)? }),* $(,)? }) => {
        impl $crate::wire::Wire for $name {
            fn enc(&self, w: &mut $crate::wire::Writer) {
                match self {
                    $( $name::$variant { $($field),* } => {
                        let tag: u8 = $tag;
                        $crate::wire::Wire::enc(&tag, w);
                        $( $crate::wire::Wire::enc($field, w); )*
                    } )*
                }
            }

            fn dec(r: &mut $crate::wire::Reader<'_>) -> $crate::wire::Result<Self> {
                match <u8 as $crate::wire::Wire>::dec(r)? {
                    $( $tag => Ok($name::$variant { $( $field: $crate::wire::Wire::dec(r)?, )* }), )*
                    _ => Err($crate::wire::DecodeError::Invalid(stringify!($name))),
                }
            }
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rand::Rng;

    #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
    enum Kind {
        Store,
        Witness,
    }

    wire_enum!(Kind { Store = 1, Witness = 2 });

    #[derive(Clone, PartialEq, Eq, Debug)]
    struct Sample {
        a:    u8,
        b:    u16,
        c:    u32,
        d:    u64,
        flag: bool,
        opt:  Option<u32>,
        list: Vec<(u16, Kind)>,
        trio: (u8, Kind, u16),
        blob: Bytes,
        name: String,
        uuid: [u8; 16],
        set:  BTreeSet<u32>,
        map:  BTreeMap<u32, Vec<String>>,
        fate: core::result::Result<(), Kind>,
    }

    wire_struct!(Sample { a, b, c, d, flag, opt, list, trio, blob, name, uuid, set, map, fate });

    fn sample(r: &mut Rng) -> Sample {
        let n = |r: &mut Rng| r.below(4) as usize;
        let kind = |r: &mut Rng| if r.chance(1, 2) { Kind::Store } else { Kind::Witness };
        Sample {
            a:    r.u64() as u8,
            b:    r.u64() as u16,
            c:    r.u64() as u32,
            d:    r.u64(),
            flag: r.chance(1, 2),
            opt:  r.chance(1, 2).then(|| r.u64() as u32),
            list: (0..n(r)).map(|_| (r.u64() as u16, kind(r))).collect(),
            trio: (r.u64() as u8, kind(r), r.u64() as u16),
            blob: Bytes((0..n(r) * 7).map(|_| r.u64() as u8).collect()),
            name: (0..n(r)).map(|_| char::from(b'a' + r.below(26) as u8)).collect(),
            uuid: core::array::from_fn(|_| r.u64() as u8),
            set:  (0..n(r)).map(|_| r.u64() as u32).collect(),
            map:  (0..n(r)).map(|_| (r.u64() as u32, (0..n(r)).map(|i| i.to_string()).collect())).collect(),
            fate: if r.chance(1, 2) { Ok(()) } else { Err(kind(r)) },
        }
    }

    #[test]
    fn layout() {
        let v = (0x0102u16, Some(Bytes(vec![9, 8])));
        assert_eq!(encode(&v, VERSION), [2, 1, 1, 2, 0, 0, 0, 9, 8]);
        assert_eq!(encode(&Ok::<(), u8>(()), VERSION), [1]);
        assert_eq!(encode(&Err::<(), u8>(7), VERSION), [0, 7]);
    }

    #[test]
    fn what_is_kept_says_its_version() {
        let v = (7u8, Bytes(vec![1]));
        let kept = pack(&v);
        assert_eq!(kept, [VERSION.to_le_bytes().as_slice(), &encode(&v, VERSION)].concat());
        assert_eq!(unpack(&kept), Ok(v));
        assert_eq!(unpack::<u8>(&[VERSION as u8 + 1, 0, 7]), Err(DecodeError::Invalid("version")));
        assert_eq!(unpack::<u8>(&[1]), Err(DecodeError::Truncated));
    }

    /// A value that has a field more from version 2 on.
    #[derive(PartialEq, Eq, Debug)]
    struct Grown {
        first: u8,
        later: u8,
    }

    impl Wire for Grown {
        fn enc(&self, w: &mut Writer) {
            self.first.enc(w);
            if w.version() >= 2 {
                self.later.enc(w);
            }
        }

        fn dec(r: &mut Reader<'_>) -> Result<Self> {
            let first = u8::dec(r)?;
            Ok(Grown { first, later: if r.version() >= 2 { u8::dec(r)? } else { 0 } })
        }
    }

    #[test]
    fn a_field_that_came_later_is_written_and_read_from_its_version_on() {
        let v = Grown { first: 1, later: 2 };
        assert_eq!((encode(&v, 1), encode(&v, 2)), (vec![1], vec![1, 2]));
        assert_eq!(Grown::dec(&mut Reader::new(&[1], 1)), Ok(Grown { first: 1, later: 0 }));
        assert_eq!(Grown::dec(&mut Reader::new(&[1, 2], 2)), Ok(v));
    }

    #[test]
    fn round_trip_and_every_prefix_fails() {
        let mut r = Rng::new(1);
        for _ in 0..500 {
            let v = sample(&mut r);
            let bytes = encode(&v, VERSION);
            assert_eq!(decode::<Sample>(&bytes, VERSION), Ok(v));
            for cut in 0..bytes.len() {
                assert_eq!(decode::<Sample>(&bytes[..cut], VERSION), Err(DecodeError::Truncated));
            }
            let mut longer = bytes;
            longer.push(0);
            assert_eq!(decode::<Sample>(&longer, VERSION), Err(DecodeError::Trailing));
        }
    }

    #[test]
    fn damage_never_panics() {
        let mut r = Rng::new(2);
        for _ in 0..2000 {
            let mut bytes = encode(&sample(&mut r), VERSION);
            for _ in 0..=r.below(3) {
                let at = r.below(bytes.len() as u64) as usize;
                bytes[at] = r.u64() as u8;
            }
            if let Ok(v) = decode::<Sample>(&bytes, VERSION) {
                assert_eq!(encode(&v, VERSION), bytes);
            }
        }
        for _ in 0..2000 {
            let bytes: Vec<u8> = (0..r.below(64)).map(|_| r.u64() as u8).collect();
            let _ = decode::<Sample>(&bytes, VERSION);
        }
    }

    #[test]
    fn one_encoding_a_value() {
        let unordered = [2u8, 0, 0, 0, 7, 0, 0, 0, 3, 0, 0, 0];
        assert_eq!(decode::<BTreeSet<u32>>(&unordered, VERSION), Err(DecodeError::Invalid("set order")));
        let twice = [2u8, 0, 0, 0, 3, 0, 0, 0, 1, 3, 0, 0, 0, 1];
        assert_eq!(decode::<BTreeMap<u32, u8>>(&twice, VERSION), Err(DecodeError::Invalid("map order")));
        assert_eq!(decode::<bool>(&[2], VERSION), Err(DecodeError::Invalid("bool")));
        assert_eq!(decode::<Kind>(&[0], VERSION), Err(DecodeError::Invalid("Kind")));
        assert_eq!(decode::<String>(&[1, 0, 0, 0, 0xff], VERSION), Err(DecodeError::Invalid("string")));
    }

    #[test]
    fn a_count_the_input_cannot_hold() {
        let huge = [0xff, 0xff, 0xff, 0xff, 1, 2, 3];
        assert_eq!(decode::<Vec<u64>>(&huge, VERSION), Err(DecodeError::Truncated));
        assert_eq!(decode::<Bytes>(&huge, VERSION), Err(DecodeError::Truncated));
    }

    #[test]
    fn versions() {
        assert_eq!(decode::<u8>(&[1], VERSION + 1), Err(DecodeError::Invalid("version")));
        assert_eq!(decode::<u8>(&[1], VERSION_MIN - 1), Err(DecodeError::Invalid("version")));
    }
}
