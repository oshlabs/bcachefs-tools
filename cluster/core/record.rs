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

use crate::wire::{self, Wire};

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

    /// What a node is to its cluster, and how often it has started.
    pub const OWN:       u8 = 20;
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
    RecordOp::Put(key, wire::pack(v))
}

pub fn get<T: Wire>(value: &[u8]) -> wire::Result<T> {
    wire::unpack(value)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_range_goes_with_both_its_ends() {
        let key = |a| RecordKey::new(kind::RAFT_LOG, a, 0);
        let mut records: BTreeMap<RecordKey, Vec<u8>> = (1..=5).map(|a| (key(a), Vec::new())).collect();
        apply(&mut records, &[RecordOp::DeleteRange(key(2), key(4))]);
        assert_eq!(records.into_keys().collect::<Vec<_>>(), [key(1), key(5)]);
    }
}
