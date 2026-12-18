//! Frames on a client connection (payloads of the framing in `crate::frame`),
//! over an engine's request, reply and push types.

use crate::codec::{put_slice, put_tag, DecodeError, Reader, Wire};
use plinth_core::limits::{CLIENT_BATCH_MAX_ITEMS, PUSH_EVENTS_MAX, SUBSCRIBE_GROUPS_MAX};
use plinth_core::{GroupId, NodeId};

/// A frame on a client connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientFrame<Req, Rep, Push> {
    /// Client -> engine. `id` is chosen by the client, unique per connection.
    Request {
        /// Correlation id.
        id: u64,
        /// The request.
        request: Req,
    },
    /// Engine -> client. Replies may come in any order.
    Reply {
        /// Correlation id of the request.
        id: u64,
        /// The reply.
        reply: Rep,
    },
    /// Client -> engine: several requests in one frame. Each item is
    /// handled exactly like a `Request` with that id.
    RequestBatch {
        /// (id, request) pairs; 1 to `CLIENT_BATCH_MAX_ITEMS` of them.
        items: Vec<(u64, Req)>,
    },
    /// Engine -> client: several replies in one frame, any order.
    ReplyBatch {
        /// (id, reply) pairs; 1 to `CLIENT_BATCH_MAX_ITEMS` of them.
        items: Vec<(u64, Rep)>,
    },
    // CONTRACT: added (push of delivered copies).
    /// Engine -> client, unasked: the copies applied in the connection's
    /// subscribed groups in one engine turn, in apply order.
    /// Sent on the connection's bulk lane: a reader that does not read
    /// loses whole frames, never the connection.
    Pushed {
        /// Events this connection was given so far, this frame's and any
        /// dropped ones included. The client expects its own count plus
        /// `events.len()`; more means events were lost.
        next: u64,
        /// 0 to `PUSH_EVENTS_MAX` events.
        events: Vec<Push>,
    },
    // CONTRACT: added (push of delivered copies).
    /// Engine -> client, unasked: this engine stopped leading these
    /// subscribed groups (with the leader it knows of, if any), and their
    /// subscriptions on this connection ended. Sent on the reliable lane.
    Ended {
        /// (group, leader hint); 1 to `SUBSCRIBE_GROUPS_MAX` of them.
        groups: Vec<(GroupId, Option<NodeId>)>,
    },
    /// Engine -> client, unasked, on a `SubscribeLed` connection: this
    /// engine started serving these groups as their leader, and pushes
    /// them from now on. What was applied in them before may not have been
    /// pushed by anyone. Sent on the reliable lane, before their pushes.
    Started {
        /// 1 to `SUBSCRIBE_GROUPS_MAX` groups.
        groups: Vec<GroupId>,
    },
}

/// Tag 0 = request, 1 = reply: the `u64` id follows the tag, so in a
/// `to_bytes` payload it is at bytes 2..10.
/// Tag 2 = request batch, 3 = reply batch: a u32 count, then each item as
/// (id u64, value). Encoding cannot fail, so senders must not build an
/// empty batch or one over `CLIENT_BATCH_MAX_ITEMS`: decoding refuses both.
/// Tag 4 = pushed (u64 `next`, then the events), 5 = ended (the groups),
/// 6 = started (the groups).
impl<Req: Wire, Rep: Wire, Push: Wire> Wire for ClientFrame<Req, Rep, Push> {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            ClientFrame::Request { id, request } => {
                put_tag(out, 0);
                id.encode(out);
                request.encode(out);
            }
            ClientFrame::Reply { id, reply } => {
                put_tag(out, 1);
                id.encode(out);
                reply.encode(out);
            }
            ClientFrame::RequestBatch { items } => {
                put_tag(out, 2);
                put_slice(out, items);
            }
            ClientFrame::ReplyBatch { items } => {
                put_tag(out, 3);
                put_slice(out, items);
            }
            ClientFrame::Pushed { next, events } => {
                put_tag(out, 4);
                next.encode(out);
                put_slice(out, events);
            }
            ClientFrame::Ended { groups } => {
                put_tag(out, 5);
                put_slice(out, groups);
            }
            ClientFrame::Started { groups } => {
                put_tag(out, 6);
                put_slice(out, groups);
            }
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match r.u8()? {
            0 => Ok(ClientFrame::Request { id: r.u64()?, request: Req::decode(r)? }),
            1 => Ok(ClientFrame::Reply { id: r.u64()?, reply: Rep::decode(r)? }),
            2 => Ok(ClientFrame::RequestBatch { items: batch_items(r)? }),
            3 => Ok(ClientFrame::ReplyBatch { items: batch_items(r)? }),
            4 => Ok(ClientFrame::Pushed { next: r.u64()?, events: r.vec("ClientFrame.events", PUSH_EVENTS_MAX)? }),
            5 => {
                let groups = r.vec("ClientFrame.groups", SUBSCRIBE_GROUPS_MAX)?;
                if groups.is_empty() {
                    return Err(DecodeError::Invalid("empty ended list"));
                }
                Ok(ClientFrame::Ended { groups })
            }
            6 => {
                let groups = r.vec("ClientFrame.groups", SUBSCRIBE_GROUPS_MAX)?;
                if groups.is_empty() {
                    return Err(DecodeError::Invalid("empty started list"));
                }
                Ok(ClientFrame::Started { groups })
            }
            tag => Err(DecodeError::BadTag { what: "ClientFrame", tag }),
        }
    }
}

/// The items of a batch frame: at least one, at most `CLIENT_BATCH_MAX_ITEMS`.
fn batch_items<T: Wire>(r: &mut Reader<'_>) -> Result<Vec<(u64, T)>, DecodeError> {
    let items = r.vec("ClientFrame.items", CLIENT_BATCH_MAX_ITEMS)?;
    if items.is_empty() {
        return Err(DecodeError::Invalid("empty client batch"));
    }
    Ok(items)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{from_bytes, to_bytes};

    type Frame = ClientFrame<u8, u8, u8>;

    #[test]
    fn a_started_frame_round_trips_and_is_never_empty() {
        let started = Frame::Started { groups: vec![GroupId(3), GroupId(9)] };
        let bytes = to_bytes(&started);
        assert_eq!(bytes[1], 6, "tag 6 after the version byte");
        assert_eq!(from_bytes::<Frame>(&bytes), Ok(started));
        let empty = to_bytes(&Frame::Started { groups: Vec::new() });
        assert_eq!(from_bytes::<Frame>(&empty), Err(DecodeError::Invalid("empty started list")));
    }
}
