// SPDX-License-Identifier: GPL-2.0

//! What a core keeps across a restart. A record is a value under a small key;
//! a persist is a list of changes to records that the store makes durable
//! together. Persists are numbered, issued in order and completed in order,
//! as a journal does it.
//!
//! The key is three integers because it has to become a position in a btree
//! (doc/cluster/store.md, cluster_state). The value is as long as it needs
//! to be: the store cuts it up.

use alloc::collections::BTreeMap;
use alloc::vec::Vec;

use crate::wire::{self, DecodeError, Reader, Wire, Writer};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct RecordKey {
    pub kind: u8,
    pub a:    u64,
    pub b:    u64,
}

impl RecordKey {
    pub const fn new(kind: u8, a: u64, b: u64) -> Self {
        RecordKey { kind, a, b }
    }
}

pub mod kind {
    pub const RAFT_HARD: u8 = 1;
    pub const RAFT_SNAP: u8 = 2;
    pub const RAFT_LOG:  u8 = 3;

    /// The map's: one, one a node, one a pool, one a group. Nothing else is
    /// numbered between them, so that one range holds a map.
    pub const MAP:       u8 = 10;
    pub const MAP_NODE:  u8 = 11;
    pub const MAP_POOL:  u8 = 12;
    pub const MAP_GROUP: u8 = 13;
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum RecordOp {
    Put(RecordKey, Vec<u8>),
    Delete(RecordKey),
    /// From the first key to the second, both included.
    DeleteRange(RecordKey, RecordKey),
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Persist {
    pub seq: u64,
    pub ops: Vec<RecordOp>,
}

/// A record holds the version it was written at, then the value.
pub fn put<T: Wire>(key: RecordKey, v: &T) -> RecordOp {
    let mut w = Writer::new(wire::VERSION);
    wire::VERSION.enc(&mut w);
    v.enc(&mut w);
    RecordOp::Put(key, w.finish())
}

pub fn get<T: Wire>(value: &[u8]) -> wire::Result<T> {
    let (version, rest) = value.split_at_checked(2).ok_or(DecodeError::Truncated)?;
    let version = u16::dec(&mut Reader::new(version, wire::VERSION))?;
    wire::decode(rest, version)
}

/// What a persist does to the records: the store, as a model of it.
pub fn apply(records: &mut BTreeMap<RecordKey, Vec<u8>>, ops: &[RecordOp]) {
    for op in ops {
        match op {
            RecordOp::Put(k, v) => {
                records.insert(*k, v.clone());
            }
            RecordOp::Delete(k) => {
                records.remove(k);
            }
            RecordOp::DeleteRange(from, to) => records.retain(|k, _| k < from || k > to),
        }
    }
}
