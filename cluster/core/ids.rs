// SPDX-License-Identifier: GPL-2.0

//! The numbers that name things in a cluster.

use crate::wire::{Reader, Result, Wire, Writer};

macro_rules! id {
    ($(#[$doc:meta])* $name:ident($int:ty)) => {
        $(#[$doc])*
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
        pub struct $name(pub $int);

        impl Wire for $name {
            fn enc(&self, w: &mut Writer) {
                self.0.enc(w);
            }

            fn dec(r: &mut Reader<'_>) -> Result<Self> {
                Ok($name(Wire::dec(r)?))
            }
        }
    };
}

id! {
    /// A node, a store or a witness. The authority gives the number when the
    /// node joins and never gives it again.
    NodeId(u32)
}
