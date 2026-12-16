//! Frames between engine processes (`plinth_core::peer`).

use super::{put_bytes, put_slice, put_tag, DecodeError, Reader, Wire};
use plinth_core::peer::{DurableMark, MovedUnit, PeerMsg};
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
            PeerMsg::Deliveries { stream, acked, epoch, bases, entries, skipped } => {
                // A frame with skipped sequences has its own tag; the rest
                // keep plinth 1.1's.
                put_tag(out, if skipped.is_empty() { 2 } else { 9 });
                stream.encode(out);
                acked.encode(out);
                epoch.encode(out);
                put_slice(out, bases);
                put_slice(out, entries);
                if !skipped.is_empty() {
                    put_slice(out, skipped);
                }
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
            PeerMsg::Durable { marks } => {
                put_tag(out, 10);
                put_slice(out, marks);
            }
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match r.u8()? {
            0 => Ok(PeerMsg::Hello { node: NodeId::decode(r)? }),
            // A Raft message carries whole batches: bounded by the peer frame only.
            1 => Ok(PeerMsg::Raft { group: GroupId::decode(r)?, msg: r.bytes("PeerMsg.msg", usize::MAX)? }),
            tag @ (2 | 9) => {
                let (stream, acked, epoch) = (StreamKey::decode(r)?, StreamSeq::decode(r)?, r.u64()?);
                let bases = r.vec("PeerMsg.bases", usize::MAX)?;
                let entries = r.vec("PeerMsg.entries", usize::MAX)?;
                let skipped = if tag == 9 { r.vec("PeerMsg.skipped", usize::MAX)? } else { Vec::new() };
                Ok(PeerMsg::Deliveries { stream, acked, epoch, bases, entries, skipped })
            }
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
            10 => Ok(PeerMsg::Durable { marks: r.vec("PeerMsg.marks", usize::MAX)? }),
            tag => Err(DecodeError::BadTag { what: "PeerMsg", tag }),
        }
    }
}

impl Wire for DurableMark {
    fn encode(&self, out: &mut Vec<u8>) {
        self.group.encode(out);
        self.index.encode(out);
        self.term.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(DurableMark { group: GroupId::decode(r)?, index: r.u64()?, term: r.u64()? })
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


#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::engine::StreamEntry;

    fn frame(skipped: Vec<StreamSeq>) -> PeerMsg<u32> {
        let stream = StreamKey { src_dc: DcId(1), src_group: GroupId(1), dst_dc: DcId(2), dst_group: GroupId(2) };
        let entry = StreamEntry { seq: StreamSeq(5), key: Key::new(0, 3), item: 7u32, unblocks: false };
        PeerMsg::Deliveries { stream, acked: StreamSeq(2), epoch: 4, bases: vec![(4, StreamSeq(1))], entries: vec![entry], skipped }
    }

    /// A frame without skipped sequences keeps tag 2 and its bytes; one
    /// with them is tag 9, the same fields, then the skipped list. Both
    /// round-trip.
    #[test]
    fn a_frame_with_skipped_sequences_has_its_own_tag() {
        let plain = frame(Vec::new());
        let mut out = Vec::new();
        plain.encode(&mut out);
        assert_eq!(out[0], 2);
        assert_eq!(PeerMsg::<u32>::decode(&mut Reader::new(&out)), Ok(plain));
        let merged = frame(vec![StreamSeq(3), StreamSeq(4)]);
        let mut with = Vec::new();
        merged.encode(&mut with);
        assert_eq!(with[0], 9);
        // Same fields as tag 2, then the count and the sequences.
        assert_eq!(&with[1..out.len()], &out[1..]);
        assert_eq!(&with[out.len()..out.len() + 4], &[2, 0, 0, 0]);
        let mut r = Reader::new(&with);
        assert_eq!(PeerMsg::<u32>::decode(&mut r), Ok(merged));
        assert_eq!(r.finish(), Ok(()));
        // Tag 9 always carries the list (empty is read as empty).
        let mut empty = with[..out.len()].to_vec();
        empty.extend_from_slice(&[0, 0, 0, 0]);
        assert_eq!(PeerMsg::<u32>::decode(&mut Reader::new(&empty)), Ok(frame(Vec::new())));
        assert_eq!(PeerMsg::<u32>::decode(&mut Reader::new(&[11])), Err(DecodeError::BadTag { what: "PeerMsg", tag: 11 }));
    }

    /// A durable report round-trips under tag 10: the count, then each
    /// mark's group, index and term.
    #[test]
    fn a_durable_report_round_trips() {
        let marks = vec![DurableMark { group: GroupId(3), index: 9, term: 2 }, DurableMark { group: GroupId(5), index: 1, term: 1 }];
        let msg = PeerMsg::<u32>::Durable { marks };
        let mut out = Vec::new();
        msg.encode(&mut out);
        assert_eq!(&out[..5], &[10, 2, 0, 0, 0]);
        let mut r = Reader::new(&out);
        assert_eq!(PeerMsg::<u32>::decode(&mut r), Ok(msg));
        assert_eq!(r.finish(), Ok(()));
        assert!(PeerMsg::<u32>::decode(&mut Reader::new(&out[..out.len() - 1])).is_err(), "a cut mark");
    }
}
