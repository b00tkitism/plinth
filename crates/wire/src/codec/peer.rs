//! Frames between engine processes (`plinth_core::peer`).

use super::{put_bytes, put_slice, put_tag, DecodeError, Reader, Wire};
use plinth_core::peer::{DurableMark, MovedUnit, Owner, PeerMsg, Restore};

/// Most restores one frame names: restores are rare operator steps, and a
/// chain of them is short.
pub const RESTORES_MAX: usize = 4_096;
/// The tag of `PeerMsg::Forward`.
const FORWARD: u8 = 13;
use plinth_core::config::FollowerApply;
use plinth_core::control::DiskSpace;
use plinth_core::{Key, DcId, GroupId, LogTime, MapEpoch, MoveUnit, NodeId, StreamKey, StreamSeq, VShardId};

impl<I: Wire> Wire for PeerMsg<I> {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            PeerMsg::Hello { node, addr } => {
                put_tag(out, 0);
                node.encode(out);
                addr.encode(out);
            }
            PeerMsg::Raft { group, msg } => {
                put_tag(out, 1);
                group.encode(out);
                put_bytes(out, msg);
            }
            PeerMsg::Deliveries { stream, acked, epoch, bases, entries, skipped, restores } => {
                // A frame with skipped sequences has its own tag.
                put_tag(out, if skipped.is_empty() { 2 } else { 9 });
                stream.encode(out);
                acked.encode(out);
                epoch.encode(out);
                put_slice(out, bases);
                put_slice(out, entries);
                if !skipped.is_empty() {
                    put_slice(out, skipped);
                }
                put_slice(out, restores);
            }
            PeerMsg::Ack { stream, applied, epoch, bounced, moved, owners, restores } => {
                put_tag(out, 3);
                stream.encode(out);
                applied.encode(out);
                epoch.encode(out);
                put_slice(out, bounced);
                put_slice(out, moved);
                put_slice(out, owners);
                put_slice(out, restores);
            }
            PeerMsg::NotHere { stream } => {
                put_tag(out, 4);
                stream.encode(out);
            }
            PeerMsg::Restored { stream, restores } => {
                put_tag(out, 14);
                stream.encode(out);
                put_slice(out, restores);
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
            PeerMsg::DrainQuery { group, unit, asker, ctx } => {
                put_tag(out, 7);
                group.encode(out);
                unit.encode(out);
                asker.encode(out);
                ctx.encode(out);
            }
            PeerMsg::Drained { asker, unit, ctx, drained, let_go } => {
                put_tag(out, 8);
                asker.encode(out);
                unit.encode(out);
                ctx.encode(out);
                drained.encode(out);
                let_go.encode(out);
            }
            PeerMsg::Durable { marks } => {
                put_tag(out, 10);
                put_slice(out, marks);
            }
            PeerMsg::Locate { asker, vshards } => {
                put_tag(out, 11);
                asker.encode(out);
                put_slice(out, vshards);
            }
            PeerMsg::Located { asker, dc, owners, restores } => {
                put_tag(out, 12);
                asker.encode(out);
                dc.encode(out);
                put_slice(out, owners);
                put_slice(out, restores);
            }
            PeerMsg::ReadAsk { group, ctx } => {
                put_tag(out, 15);
                group.encode(out);
                ctx.encode(out);
            }
            PeerMsg::ReadAnswer { group, ctx, term, index, time } => {
                put_tag(out, 16);
                group.encode(out);
                ctx.encode(out);
                term.encode(out);
                index.encode(out);
                time.encode(out);
            }
            PeerMsg::ReadRefused { group, ctx, hint } => {
                put_tag(out, 17);
                group.encode(out);
                ctx.encode(out);
                hint.encode(out);
            }
            PeerMsg::NotMember { group, ctx } => {
                put_tag(out, 21);
                group.encode(out);
                ctx.encode(out);
            }
            PeerMsg::MemberAsk { group, ctx } => {
                put_tag(out, 22);
                group.encode(out);
                ctx.encode(out);
            }
            PeerMsg::LoadAsk { group } => {
                put_tag(out, 24);
                group.encode(out);
            }
            PeerMsg::LoadsAlone { group } => {
                put_tag(out, 25);
                group.encode(out);
            }
            PeerMsg::Member { group, ctx, term } => {
                put_tag(out, 23);
                group.encode(out);
                ctx.encode(out);
                term.encode(out);
            }
            PeerMsg::Follow { group, term, mode, durable } => {
                put_tag(out, 18);
                group.encode(out);
                term.encode(out);
                mode.encode(out);
                durable.encode(out);
            }
            PeerMsg::Standby { group } => {
                put_tag(out, 19);
                group.encode(out);
            }
            PeerMsg::Beat { disk, slow, unfit, clock_ms, periodic } => {
                put_tag(out, 20);
                disk.encode(out);
                slow.encode(out);
                unfit.encode(out);
                clock_ms.encode(out);
                periodic.encode(out);
            }
            PeerMsg::Forward { origin, addr, hops, frame } => {
                put_tag(out, FORWARD);
                origin.encode(out);
                addr.encode(out);
                hops.encode(out);
                frame.encode(out);
            }
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match r.u8()? {
            0 => Ok(PeerMsg::Hello { node: NodeId::decode(r)?, addr: String::decode(r)? }),
            // A Raft message carries whole batches: bounded by the peer frame only.
            1 => Ok(PeerMsg::Raft { group: GroupId::decode(r)?, msg: r.bytes("PeerMsg.msg", usize::MAX)? }),
            tag @ (2 | 9) => {
                let (stream, acked, epoch) = (StreamKey::decode(r)?, StreamSeq::decode(r)?, r.u128()?);
                let bases = r.vec("PeerMsg.bases", usize::MAX)?;
                let entries = r.vec("PeerMsg.entries", usize::MAX)?;
                let skipped = if tag == 9 { r.vec("PeerMsg.skipped", usize::MAX)? } else { Vec::new() };
                let restores = r.vec("PeerMsg.restores", RESTORES_MAX)?;
                Ok(PeerMsg::Deliveries { stream, acked, epoch, bases, entries, skipped, restores })
            }
            3 => Ok(PeerMsg::Ack {
                stream: StreamKey::decode(r)?,
                applied: StreamSeq::decode(r)?,
                epoch: r.u128()?,
                bounced: r.vec("PeerMsg.bounced", usize::MAX)?,
                moved: r.vec("PeerMsg.moved", usize::MAX)?,
                owners: r.vec("PeerMsg.owners", usize::MAX)?,
                restores: r.vec("PeerMsg.restores", RESTORES_MAX)?,
            }),
            4 => Ok(PeerMsg::NotHere { stream: StreamKey::decode(r)? }),
            5 => Ok(PeerMsg::Resume { stream: StreamKey::decode(r)?, applied: StreamSeq::decode(r)?, epoch: r.u128()? }),
            6 => Ok(PeerMsg::Paused { stream: StreamKey::decode(r)?, ms: r.u32()? }),
            7 => Ok(PeerMsg::DrainQuery { group: GroupId::decode(r)?, unit: MoveUnit::decode(r)?, asker: GroupId::decode(r)?, ctx: r.u64()? }),
            8 => Ok(PeerMsg::Drained { asker: GroupId::decode(r)?, unit: MoveUnit::decode(r)?, ctx: r.u64()?, drained: r.bool()?, let_go: r.bool()? }),
            10 => Ok(PeerMsg::Durable { marks: r.vec("PeerMsg.marks", usize::MAX)? }),
            15 => Ok(PeerMsg::ReadAsk { group: GroupId::decode(r)?, ctx: r.u64()? }),
            16 => Ok(PeerMsg::ReadAnswer { group: GroupId::decode(r)?, ctx: r.u64()?, term: r.u64()?, index: r.u64()?, time: LogTime::decode(r)? }),
            17 => Ok(PeerMsg::ReadRefused { group: GroupId::decode(r)?, ctx: r.u64()?, hint: Option::<NodeId>::decode(r)? }),
            21 => Ok(PeerMsg::NotMember { group: GroupId::decode(r)?, ctx: r.u64()? }),
            22 => Ok(PeerMsg::MemberAsk { group: GroupId::decode(r)?, ctx: r.u64()? }),
            23 => Ok(PeerMsg::Member { group: GroupId::decode(r)?, ctx: r.u64()?, term: r.u64()? }),
            24 => Ok(PeerMsg::LoadAsk { group: GroupId::decode(r)? }),
            25 => Ok(PeerMsg::LoadsAlone { group: GroupId::decode(r)? }),
            18 => Ok(PeerMsg::Follow { group: GroupId::decode(r)?, term: r.u64()?, mode: FollowerApply::decode(r)?, durable: r.u64()? }),
            19 => Ok(PeerMsg::Standby { group: GroupId::decode(r)? }),
            20 => Ok(PeerMsg::Beat { disk: DiskSpace::decode(r)?, slow: r.bool()?, unfit: r.bool()?, clock_ms: r.u64()?, periodic: r.bool()? }),
            // A vshard list is bounded by the vshards of one DC.
            11 => Ok(PeerMsg::Locate { asker: GroupId::decode(r)?, vshards: r.vec("PeerMsg.vshards", plinth_core::VSHARDS as usize)? }),
            12 => Ok(PeerMsg::Located {
                asker: GroupId::decode(r)?,
                dc: DcId::decode(r)?,
                owners: r.vec("PeerMsg.owners", plinth_core::VSHARDS as usize)?,
                restores: r.vec("PeerMsg.restores", RESTORES_MAX)?,
            }),
            FORWARD => {
                let (origin, addr, hops) = (NodeId::decode(r)?, String::decode(r)?, r.u8()?);
                let refused = DecodeError::BadTag { what: "PeerMsg.Forward", tag: FORWARD };
                // A `Forward` is not forwarded, so there is no nesting. Not
                // even decoded: each level would take its share of the stack.
                if r.peek() == Some(FORWARD) {
                    return Err(refused);
                }
                let frame = PeerMsg::decode(r)?;
                match frame.forwarded_to() {
                    Some(_) => Ok(PeerMsg::Forward { origin, addr, hops, frame: Box::new(frame) }),
                    None => Err(refused),
                }
            }
            14 => Ok(PeerMsg::Restored { stream: StreamKey::decode(r)?, restores: r.vec("PeerMsg.restores", RESTORES_MAX)? }),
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

impl Wire for Restore {
    fn encode(&self, out: &mut Vec<u8>) {
        self.from.encode(out);
        self.to.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Restore { from: GroupId::decode(r)?, to: GroupId::decode(r)? })
    }
}

impl Wire for Owner {
    fn encode(&self, out: &mut Vec<u8>) {
        self.vshard.encode(out);
        self.group.encode(out);
        self.epoch.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Owner { vshard: VShardId::decode(r)?, group: GroupId::decode(r)?, epoch: MapEpoch::decode(r)? })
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
        PeerMsg::Deliveries { stream, acked: StreamSeq(2), epoch: 4 << 64, bases: vec![(4 << 64, StreamSeq(1))], entries: vec![entry], skipped, restores: Vec::new() }
    }

    /// The front-door frames round-trip; a forwarded frame is a delivery
    /// frame, a drain question or a standby's only (a `Forward` of anything
    /// else is refused, so there is no nesting).
    #[test]
    fn front_door_frames_round_trip_and_forward_carries_only_its_three_kinds() {
        let far = GroupId::in_dc(DcId::MAX, (1 << 40) + 3).unwrap();
        let owner = Owner { vshard: VShardId(16_383), group: far, epoch: MapEpoch(u64::MAX) };
        let msgs: Vec<PeerMsg<u32>> = vec![
            PeerMsg::Hello { node: NodeId(u64::MAX), addr: "10.0.0.1:7000".into() },
            PeerMsg::Locate { asker: far, vshards: vec![VShardId(0), VShardId(16_383)] },
            PeerMsg::Located { asker: far, dc: DcId::MAX, owners: vec![owner], restores: Vec::new() },
            PeerMsg::Located { asker: far, dc: DcId::MAX, owners: vec![owner], restores: vec![Restore { from: GroupId(5), to: far }] },
            PeerMsg::Deliveries {
                stream: StreamKey { src_dc: DcId(2), src_group: far, dst_dc: DcId(1), dst_group: GroupId(1) },
                acked: StreamSeq(0),
                epoch: 1,
                bases: vec![],
                entries: vec![],
                skipped: vec![],
                restores: vec![Restore { from: GroupId(5), to: far }],
            },
            PeerMsg::Restored { stream: StreamKey { src_dc: DcId(1), src_group: GroupId(1), dst_dc: DcId(2), dst_group: far }, restores: vec![Restore { from: GroupId(5), to: far }, Restore { from: GroupId(6), to: far }] },
            PeerMsg::Forward { origin: NodeId(4), addr: "a:1".into(), hops: 2, frame: Box::new(frame(vec![StreamSeq(4)])) },
            PeerMsg::Forward {
                origin: NodeId(4),
                addr: "a:1".into(),
                hops: 0,
                frame: Box::new(PeerMsg::DrainQuery { group: far, unit: MoveUnit::VShard(VShardId(2)), asker: GroupId(1), ctx: 9 }),
            },
            PeerMsg::Forward { origin: NodeId(4), addr: "a:1".into(), hops: 1, frame: Box::new(PeerMsg::Standby { group: far }) },
            PeerMsg::Beat { disk: DiskSpace::Low, slow: true, unfit: true, clock_ms: 1_800_000_000_000, periodic: true },
            PeerMsg::Ack { stream: StreamKey { src_dc: DcId(1), src_group: GroupId(1), dst_dc: DcId(2), dst_group: far }, applied: StreamSeq(3), epoch: 1, bounced: vec![], moved: vec![], owners: vec![owner], restores: vec![Restore { from: GroupId(5), to: far }] },
        ];
        for m in msgs {
            let bytes = crate::to_bytes(&m);
            assert_eq!(crate::from_bytes::<PeerMsg<u32>>(&bytes), Ok(m));
        }
        let mut bad = Vec::new();
        put_tag(&mut bad, 13);
        NodeId(4).encode(&mut bad);
        String::from("a:1").encode(&mut bad);
        0u8.encode(&mut bad);
        PeerMsg::<u32>::Locate { asker: far, vshards: vec![] }.encode(&mut bad);
        assert_eq!(PeerMsg::<u32>::decode(&mut Reader::new(&bad)), Err(DecodeError::BadTag { what: "PeerMsg.Forward", tag: 13 }));
    }

    /// A frame of nothing but the heads of `Forward`s, one in the other, is
    /// refused at the second, however many there are.
    #[test]
    fn nested_forwards_are_refused_at_the_second() {
        let mut head = Vec::new();
        put_tag(&mut head, 13);
        NodeId(4).encode(&mut head);
        String::new().encode(&mut head);
        0u8.encode(&mut head);
        for n in [plinth_core::limits::PEER_FRAME_MAX / head.len(), 2] {
            let bytes = head.repeat(n);
            assert_eq!(PeerMsg::<u32>::decode(&mut Reader::new(&bytes)), Err(DecodeError::BadTag { what: "PeerMsg.Forward", tag: 13 }), "{n}");
        }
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
        // Same fields as tag 2, then the count and the sequences, then
        // the restores (none: a count of 0).
        let fields = out.len() - 4;
        assert_eq!(&with[1..fields], &out[1..fields]);
        assert_eq!(&with[fields..fields + 4], &[2, 0, 0, 0]);
        assert_eq!(&with[with.len() - 4..], &[0, 0, 0, 0]);
        let mut r = Reader::new(&with);
        assert_eq!(PeerMsg::<u32>::decode(&mut r), Ok(merged));
        assert_eq!(r.finish(), Ok(()));
        // Tag 9 always carries the list (empty is read as empty).
        let mut empty = with[..fields].to_vec();
        empty.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(PeerMsg::<u32>::decode(&mut Reader::new(&empty)), Ok(frame(Vec::new())));
        assert_eq!(PeerMsg::<u32>::decode(&mut Reader::new(&[26])), Err(DecodeError::BadTag { what: "PeerMsg", tag: 26 }));
    }

    #[test]
    fn a_leaders_questions_and_their_answers_round_trip() {
        let (group, ctx) = (GroupId(3), u64::MAX);
        let member = [PeerMsg::MemberAsk { group, ctx }, PeerMsg::Member { group, ctx, term: 9 }, PeerMsg::NotMember { group, ctx }];
        for m in member.into_iter().chain([PeerMsg::LoadAsk { group }, PeerMsg::LoadsAlone { group }]) {
            let bytes = crate::to_bytes::<PeerMsg<u32>>(&m);
            assert!((0..bytes.len()).all(|n| crate::from_bytes::<PeerMsg<u32>>(&bytes[..n]).is_err()));
            assert_eq!(crate::from_bytes(&bytes), Ok(m));
        }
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
