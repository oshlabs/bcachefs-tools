// SPDX-License-Identifier: GPL-2.0

//! The messages between nodes, and between a node and a client
//! (doc/cluster/protocol.md, 8).

use crate::ids::{Epoch, GroupId, Incarnation};
use crate::wire::{DecodeError, Reader, Result, Wire, Writer};
use crate::{authority, client, group, raft};

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Message {
    Raft(raft::Message),
    Authority(authority::Message),
    /// Between the replicas of @group while it is in @epoch, from the start
    /// of the sender's node that is @incarnation.
    Group { group: GroupId, epoch: Epoch, incarnation: Incarnation, body: group::Body },
    Client(client::Message),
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
            Message::Group { group, epoch, incarnation, body } => {
                3u8.enc(w);
                group.enc(w);
                epoch.enc(w);
                incarnation.enc(w);
                body.enc(w);
            }
            Message::Client(m) => {
                4u8.enc(w);
                m.enc(w);
            }
        }
    }

    fn dec(r: &mut Reader<'_>) -> Result<Self> {
        match u8::dec(r)? {
            1 => Ok(Message::Raft(Wire::dec(r)?)),
            2 => Ok(Message::Authority(Wire::dec(r)?)),
            3 => Ok(Message::Group {
                group:       Wire::dec(r)?,
                epoch:       Wire::dec(r)?,
                incarnation: Wire::dec(r)?,
                body:        Wire::dec(r)?,
            }),
            4 => Ok(Message::Client(Wire::dec(r)?)),
            _ => Err(DecodeError::Invalid("message")),
        }
    }
}
