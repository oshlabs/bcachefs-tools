// SPDX-License-Identifier: GPL-2.0

//! The numbers that name things in a cluster.

use core::fmt;

use crate::wire::{Reader, Result, Wire, Writer};
use crate::wire_struct;

macro_rules! id {
    ($(#[$doc:meta])* $name:ident($int:ty)) => {
        $(#[$doc])*
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
        pub struct $name(pub $int);

        impl $crate::wire::Wire for $name {
            fn enc(&self, w: &mut $crate::wire::Writer) {
                $crate::wire::Wire::enc(&self.0, w);
            }

            fn dec(r: &mut $crate::wire::Reader<'_>) -> $crate::wire::Result<Self> {
                Ok($name($crate::wire::Wire::dec(r)?))
            }
        }
    };
}

pub(crate) use id;

id! {
    /// A node, a store or a witness. The authority gives the number when the
    /// node joins and never gives it again.
    NodeId(u32)
}

id! {
    /// A version of the map: the index of the entry of the authority's log
    /// that made it. A group's epoch is the map's as of the group's last
    /// change, so any two epochs compare.
    Epoch(u64)
}

id! {
    /// A start of a node's daemon, as the authority counts them.
    Incarnation(u64)
}

id! { PoolId(u32) }

/// A group of a pool: the objects whose names hash into its part of the
/// range.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct GroupId {
    pub pool:  PoolId,
    pub index: u32,
}

wire_struct!(GroupId { pool, index });

impl fmt::Debug for GroupId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "GroupId({}.{})", self.pool.0, self.index)
    }
}

/// Of a cluster, or of an instance.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Uuid(pub [u8; 16]);

impl Wire for Uuid {
    fn enc(&self, w: &mut Writer) {
        self.0.enc(w);
    }

    fn dec(r: &mut Reader<'_>) -> Result<Self> {
        Ok(Uuid(Wire::dec(r)?))
    }
}

impl fmt::Debug for Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|b| write!(f, "{b:02x}"))
    }
}
