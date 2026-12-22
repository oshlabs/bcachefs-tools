// SPDX-License-Identifier: GPL-2.0

//! The messages between nodes (doc/cluster/protocol.md, 8).

use crate::wire::{DecodeError, Reader, Result, Wire, Writer};
use crate::{authority, raft};

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Message {
    Raft(raft::Message),
    Authority(authority::Message),
}

impl Wire for Message {
    fn enc(&self, w: &mut Writer) {
        match self {
            Message::Raft(m) => {
                1u8.enc(w);
                m.enc(w);
            }
            Message::Authority(m) => {
                2u8.enc(w);
                m.enc(w);
            }
        }
    }

    fn dec(r: &mut Reader<'_>) -> Result<Self> {
        match u8::dec(r)? {
            1 => Ok(Message::Raft(Wire::dec(r)?)),
            2 => Ok(Message::Authority(Wire::dec(r)?)),
            _ => Err(DecodeError::Invalid("message")),
        }
    }
}
