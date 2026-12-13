//! Frames between engine processes (`plinth_core::peer`).

use super::{put_bytes, put_slice, put_tag, DecodeError, Reader, Wire};
use plinth_core::peer::{MovedUnit, PeerMsg};
use plinth_core::{Key, DcId, GroupId, MoveUnit, NodeId, StreamKey, StreamSeq};

impl<I: Wire> Wire for PeerMsg<I> {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            PeerMsg::Hello { node } => {
                put_tag(out, 0);
                node.encode(out);
            }
            PeerMsg::Raft { group, msg } => {
                put_tag(out, 1);
                group.encode(out);
                put_bytes(out, msg);
            }
            PeerMsg::Deliveries { stream, acked, epoch, bases, entries } => {
                put_tag(out, 2);
                stream.encode(out);
                acked.encode(out);
                epoch.encode(out);
                put_slice(out, bases);
                put_slice(out, entries);
            }
            PeerMsg::Ack { stream, applied, epoch, bounced, moved } => {
                put_tag(out, 3);
                stream.encode(out);
                applied.encode(out);
                epoch.encode(out);
                put_slice(out, bounced);
                put_slice(out, moved);
            }
            PeerMsg::NotHere { stream } => {
                put_tag(out, 4);
                stream.encode(out);
            }
            PeerMsg::Resume { stream, applied, epoch } => {
                put_tag(out, 5);
                stream.encode(out);
                applied.encode(out);
                epoch.encode(out);
            }
            PeerMsg::Paused { stream, ms } => {
                put_tag(out, 6);
                stream.encode(out);
                ms.encode(out);
            }
            PeerMsg::DrainQuery { group, unit, asker } => {
                put_tag(out, 7);
                group.encode(out);
                unit.encode(out);
                asker.encode(out);
            }
            PeerMsg::Drained { asker, unit, drained } => {
                put_tag(out, 8);
                asker.encode(out);
                unit.encode(out);
                drained.encode(out);
            }
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match r.u8()? {
            0 => Ok(PeerMsg::Hello { node: NodeId::decode(r)? }),
            // A Raft message carries whole batches: bounded by the peer frame only.
            1 => Ok(PeerMsg::Raft { group: GroupId::decode(r)?, msg: r.bytes("PeerMsg.msg", usize::MAX)? }),
            2 => Ok(PeerMsg::Deliveries {
                stream: StreamKey::decode(r)?,
                acked: StreamSeq::decode(r)?,
                epoch: r.u64()?,
                bases: r.vec("PeerMsg.bases", usize::MAX)?,
                entries: r.vec("PeerMsg.entries", usize::MAX)?,
            }),
            3 => Ok(PeerMsg::Ack {
                stream: StreamKey::decode(r)?,
                applied: StreamSeq::decode(r)?,
                epoch: r.u64()?,
                bounced: r.vec("PeerMsg.bounced", usize::MAX)?,
                moved: r.vec("PeerMsg.moved", usize::MAX)?,
            }),
            4 => Ok(PeerMsg::NotHere { stream: StreamKey::decode(r)? }),
            5 => Ok(PeerMsg::Resume { stream: StreamKey::decode(r)?, applied: StreamSeq::decode(r)?, epoch: r.u64()? }),
            6 => Ok(PeerMsg::Paused { stream: StreamKey::decode(r)?, ms: r.u32()? }),
            7 => Ok(PeerMsg::DrainQuery { group: GroupId::decode(r)?, unit: MoveUnit::decode(r)?, asker: GroupId::decode(r)? }),
            8 => Ok(PeerMsg::Drained { asker: GroupId::decode(r)?, unit: MoveUnit::decode(r)?, drained: r.bool()? }),
            tag => Err(DecodeError::BadTag { what: "PeerMsg", tag }),
        }
    }
}

impl Wire for MovedUnit {
    fn encode(&self, out: &mut Vec<u8>) {
        self.key.encode(out);
        self.home.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(MovedUnit { key: Key::decode(r)?, home: DcId::decode(r)? })
    }
}

