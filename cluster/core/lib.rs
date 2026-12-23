// SPDX-License-Identifier: GPL-2.0

//! The cluster's logic as cores: state machines that are handed events and the
//! time, and hand back what to send and what to persist. They have no clocks,
//! threads, sockets or disks, so the simulator, the node daemon and later the
//! kernel run the same code. doc/cluster/architecture.md has the design.

#![cfg_attr(not(test), no_std)]

extern crate alloc;

pub mod authority;
pub mod client;
pub mod group;
pub mod ids;
pub mod io;
pub mod map;
#[cfg(any(test, feature = "model"))]
pub mod model;
pub mod msg;
pub mod node;
pub mod object;
pub mod placement;
pub mod raft;
pub mod rand;
pub mod record;
pub mod store;
pub mod time;
pub mod voters;
pub mod wire;
