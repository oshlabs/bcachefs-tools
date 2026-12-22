// SPDX-License-Identifier: GPL-2.0

//! The numbers that name things in a cluster.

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
