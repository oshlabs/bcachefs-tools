// SPDX-License-Identifier: GPL-2.0

//! What a node's cores hand to their shell after a step: persists, messages,
//! and what its groups ask of the store.
//!
//! A message sent with send() leaves only when every persist issued before it
//! has completed; until then it waits here. To its peers the node is then one
//! whose disk is synchronous: it never speaks of a vote, a term or an entry
//! that a crash could take back. A crash loses the messages that wait, and
//! they were never sent.

use alloc::collections::VecDeque;
use alloc::vec::Vec;

use crate::ids::{GroupId, NodeId};
use crate::msg::Message;
use crate::record::{Persist, RecordOp};
use crate::store;

#[derive(Default)]
pub struct Io {
    issued: u64,
    done:   u64,
    held:   VecDeque<(u64, NodeId, Message)>,

    /// For the shell to take, in order: to the store,
    pub persist: Vec<Persist>,
    /// and to the network.
    pub send:    Vec<(NodeId, Message)>,
    /// What the groups ask of the store, each with the number that its
    /// answer comes back under,
    pub ask:     Vec<(GroupId, u64, store::Request)>,
    /// and what goes to clients, by the number that each has drawn.
    pub reply:   Vec<(u64, Message)>,
}

impl Io {
    pub fn persist(&mut self, ops: Vec<RecordOp>) -> u64 {
        self.issued += 1;
        self.persist.push(Persist { seq: self.issued, ops });
        self.issued
    }

    pub fn send(&mut self, to: NodeId, msg: Message) {
        if self.issued == self.done {
            self.send.push((to, msg));
        } else {
            self.held.push_back((self.issued, to, msg));
        }
    }

    /// For what speaks of nothing durable.
    pub fn send_now(&mut self, to: NodeId, msg: Message) {
        self.send.push((to, msg));
    }

    /// The shell's word that persist @seq, and so every one before it, is
    /// durable.
    pub fn persisted(&mut self, seq: u64) {
        self.done = self.done.max(seq);
        while self.held.front().is_some_and(|(needs, ..)| *needs <= self.done) {
            let (_, to, msg) = self.held.pop_front().expect("a front");
            self.send.push((to, msg));
        }
    }
}
