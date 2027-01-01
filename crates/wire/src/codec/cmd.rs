//! Log command parts every engine shares (`plinth_core::cmd`), and the
//! batch and entry around an engine's commands.

use super::{put_bytes, put_slice, put_tag, DecodeError, Reader, Wire};
use plinth_core::cmd::{Batch, KeyMerge, CarriedFile, CarriedRun, CoreCmd, CoreCmdRef, CursorCmd, DeliveryAck, EntryData, ForgetStreams, StreamEpoch, HeldKey, HeldRecord, IndexMerge, MoveCmd, ObjectRef, PagesFreed, RecordAt, Requeue, RunFile, RunRef, Slice};
use plinth_core::cold::FileId;
use plinth_core::config::{FollowerApply, GroupTune};
use plinth_core::engine::StreamEntry;
use plinth_core::limits::CURSOR_NAME_MAX;
use plinth_core::{Key, DcId, GroupId, LogIndex, LogTime, MoveUnit, StreamKey, StreamSeq};

/// Encode a core command with its tag, inside an engine's command encoding.
pub fn put_core_cmd(out: &mut Vec<u8>, cmd: CoreCmdRef<'_>) {
    match cmd {
        CoreCmdRef::Slice(c) => {
            put_tag(out, CoreCmd::SLICE);
            c.encode(out);
        }
        CoreCmdRef::Move(c) => {
            put_tag(out, CoreCmd::MOVE);
            c.encode(out);
        }
        CoreCmdRef::Cursor(c) => {
            put_tag(out, CoreCmd::CURSOR);
            c.encode(out);
        }
        CoreCmdRef::SetGroupTune(c) => {
            put_tag(out, CoreCmd::SET_GROUP_TUNE);
            c.encode(out);
        }
        CoreCmdRef::Requeue(c) => {
            put_tag(out, CoreCmd::REQUEUE);
            c.encode(out);
        }
        CoreCmdRef::ForgetStreams(c) => {
            put_tag(out, CoreCmd::FORGET_STREAMS);
            c.encode(out);
        }
        CoreCmdRef::StreamEpoch(c) => {
            put_tag(out, CoreCmd::STREAM_EPOCH);
            c.encode(out);
        }
    }
}

/// Decode the payload of the core command whose tag (already read) is
/// `tag`; `None` if the tag is not the core's.
pub fn get_core_cmd(tag: u8, r: &mut Reader<'_>) -> Option<Result<CoreCmd, DecodeError>> {
    let cmd = match tag {
        CoreCmd::SLICE => Slice::decode(r).map(CoreCmd::Slice),
        CoreCmd::MOVE => MoveCmd::decode(r).map(CoreCmd::Move),
        CoreCmd::CURSOR => CursorCmd::decode(r).map(CoreCmd::Cursor),
        CoreCmd::SET_GROUP_TUNE => GroupTune::decode(r).map(CoreCmd::SetGroupTune),
        CoreCmd::REQUEUE => Requeue::decode(r).map(CoreCmd::Requeue),
        CoreCmd::FORGET_STREAMS => ForgetStreams::decode(r).map(CoreCmd::ForgetStreams),
        CoreCmd::STREAM_EPOCH => StreamEpoch::decode(r).map(CoreCmd::StreamEpoch),
        _ => return None,
    };
    Some(cmd)
}

impl Wire for HeldKey {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            HeldKey::Src(unit) => {
                put_tag(out, 0);
                unit.encode(out);
            }
            HeldKey::Dst(dc, unit) => {
                put_tag(out, 1);
                dc.encode(out);
                unit.encode(out);
            }
            HeldKey::Dc(dc) => {
                put_tag(out, 2);
                dc.encode(out);
            }
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match r.u8()? {
            0 => Ok(HeldKey::Src(MoveUnit::decode(r)?)),
            1 => Ok(HeldKey::Dst(DcId::decode(r)?, MoveUnit::decode(r)?)),
            2 => Ok(HeldKey::Dc(DcId::decode(r)?)),
            tag => Err(DecodeError::BadTag { what: "HeldKey", tag }),
        }
    }
}

impl Wire for Requeue {
    fn encode(&self, out: &mut Vec<u8>) {
        put_slice(out, &self.keys);
        put_slice(out, &self.records);
        put_slice(out, &self.owners);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        // One leader tick's keys: bounded by the entry.
        Ok(Requeue {
            keys: r.vec("Requeue.keys", usize::MAX)?,
            records: r.vec("Requeue.records", usize::MAX)?,
            owners: r.vec("Requeue.owners", usize::MAX)?,
        })
    }
}

impl Wire for HeldRecord {
    fn encode(&self, out: &mut Vec<u8>) {
        self.at.encode(out);
        put_bytes(out, &self.bytes);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(HeldRecord { at: RecordAt::decode(r)?, bytes: r.bytes("HeldRecord.bytes", usize::MAX)? })
    }
}

impl Wire for ForgetStreams {
    fn encode(&self, out: &mut Vec<u8>) {
        put_slice(out, &self.groups);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(ForgetStreams { groups: r.vec("ForgetStreams.groups", usize::MAX)? })
    }
}

impl Wire for StreamEpoch {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            StreamEpoch::Start { term } => {
                put_tag(out, 0);
                term.encode(out);
            }
            StreamEpoch::Rebase { stream, epoch, base } => {
                put_tag(out, 1);
                stream.encode(out);
                epoch.encode(out);
                base.encode(out);
            }
            StreamEpoch::Raise { stream, applied } => {
                put_tag(out, 2);
                stream.encode(out);
                applied.encode(out);
            }
            StreamEpoch::Retarget { from, to } => {
                put_tag(out, 3);
                from.encode(out);
                to.encode(out);
            }
            StreamEpoch::Skip { stream, first, last, acked } => {
                put_tag(out, 4);
                stream.encode(out);
                first.encode(out);
                last.encode(out);
                acked.encode(out);
            }
            StreamEpoch::Adopt { to, bases, left } => {
                put_tag(out, 5);
                to.encode(out);
                put_slice(out, bases);
                put_slice(out, left);
            }
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match r.u8()? {
            0 => Ok(StreamEpoch::Start { term: r.u64()? }),
            1 => Ok(StreamEpoch::Rebase { stream: StreamKey::decode(r)?, epoch: r.u128()?, base: Option::decode(r)? }),
            2 => Ok(StreamEpoch::Raise { stream: StreamKey::decode(r)?, applied: StreamSeq::decode(r)? }),
            3 => Ok(StreamEpoch::Retarget { from: GroupId::decode(r)?, to: GroupId::decode(r)? }),
            5 => Ok(StreamEpoch::Adopt {
                to: GroupId::decode(r)?,
                bases: r.vec("StreamEpoch.bases", usize::MAX)?,
                left: r.vec("StreamEpoch.left", usize::MAX)?,
            }),
            4 => Ok(StreamEpoch::Skip {
                stream: StreamKey::decode(r)?,
                first: StreamSeq::decode(r)?,
                last: StreamSeq::decode(r)?,
                acked: StreamSeq::decode(r)?,
            }),
            tag => Err(DecodeError::BadTag { what: "StreamEpoch", tag }),
        }
    }
}

impl Wire for GroupTune {
    fn encode(&self, out: &mut Vec<u8>) {
        self.dedup_window_ms.encode(out);
        self.outbox_ram_cap.encode(out);
        self.outbox_disk_cap_per_dst.encode(out);
        self.feed.encode(out);
        self.slice_step_bytes.encode(out);
        self.followers.encode(out);
        self.replicas.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(GroupTune {
            dedup_window_ms: u64::decode(r)?,
            outbox_ram_cap: u32::decode(r)?,
            outbox_disk_cap_per_dst: u64::decode(r)?,
            feed: bool::decode(r)?,
            slice_step_bytes: u32::decode(r)?,
            followers: FollowerApply::decode(r)?,
            replicas: r.u8()?,
        })
    }
}

impl Wire for FollowerApply {
    fn encode(&self, out: &mut Vec<u8>) {
        let tag: u8 = match self {
            FollowerApply::Off => 0,
            FollowerApply::Spare => 1,
            FollowerApply::Full => 2,
        };
        tag.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match r.u8()? {
            0 => Ok(FollowerApply::Off),
            1 => Ok(FollowerApply::Spare),
            2 => Ok(FollowerApply::Full),
            tag => Err(DecodeError::BadTag { what: "FollowerApply", tag }),
        }
    }
}

impl Wire for Slice {
    fn encode(&self, out: &mut Vec<u8>) {
        self.close.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Slice { close: bool::decode(r)? })
    }
}

impl Wire for RunFile {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            RunFile::Warm { group, seg } => {
                put_tag(out, 0);
                group.encode(out);
                seg.encode(out);
            }
            RunFile::Merged(object) => {
                put_tag(out, 1);
                object.encode(out);
            }
            RunFile::Carried(c) => {
                put_tag(out, 2);
                c.file.encode(out);
                c.record.encode(out);
            }
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match r.u8()? {
            0 => Ok(RunFile::Warm { group: GroupId::decode(r)?, seg: LogIndex::decode(r)? }),
            1 => Ok(RunFile::Merged(ObjectRef::decode(r)?)),
            2 => Ok(RunFile::Carried(Box::new(CarriedFile { file: ObjectRef::decode(r)?, record: RecordAt::decode(r)? }))),
            tag => Err(DecodeError::BadTag { what: "RunFile", tag }),
        }
    }
}

impl Wire for RecordAt {
    fn encode(&self, out: &mut Vec<u8>) {
        self.group.encode(out);
        self.seg.encode(out);
        self.offset.encode(out);
        self.len.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(RecordAt { group: GroupId::decode(r)?, seg: LogIndex::decode(r)?, offset: r.u64()?, len: r.u32()? })
    }
}

impl Wire for RunRef {
    fn encode(&self, out: &mut Vec<u8>) {
        self.file.encode(out);
        self.offset.encode(out);
        self.len.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(RunRef { file: RunFile::decode(r)?, offset: r.u64()?, len: r.u64()? })
    }
}

impl Wire for IndexMerge {
    fn encode(&self, out: &mut Vec<u8>) {
        self.merged.encode(out);
        put_slice(out, &self.keys);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(IndexMerge {
            merged: ObjectRef::decode(r)?,
            // One group's merge job: bounded by the log entry, like a batch.
            keys: r.vec("IndexMerge.keys", usize::MAX)?,
        })
    }
}

impl Wire for KeyMerge {
    fn encode(&self, out: &mut Vec<u8>) {
        self.key.encode(out);
        put_slice(out, &self.replaces);
        self.offset.encode(out);
        self.len.encode(out);
        self.sealed.encode(out);
        put_slice(out, &self.freed);
        put_slice(out, &self.carried);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(KeyMerge {
            key: Key::decode(r)?,
            replaces: r.vec("BoxMerge.replaces", usize::MAX)?,
            offset: r.u64()?,
            len: r.u64()?,
            sealed: r.u64()?,
            // One entry per file of the old block: bounded by the frame.
            freed: r.vec("BoxMerge.freed", usize::MAX)?,
            // One entry per run replaced: bounded by the frame.
            carried: r.vec("BoxMerge.carried", usize::MAX)?,
        })
    }
}

impl Wire for CarriedRun {
    fn encode(&self, out: &mut Vec<u8>) {
        self.offset.encode(out);
        self.record.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(CarriedRun { offset: r.u64()?, record: r.u32()? })
    }
}

impl Wire for PagesFreed {
    fn encode(&self, out: &mut Vec<u8>) {
        self.file.encode(out);
        self.bytes.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(PagesFreed { file: FileId::decode(r)?, bytes: r.u64()? })
    }
}

impl Wire for ObjectRef {
    fn encode(&self, out: &mut Vec<u8>) {
        self.key.encode(out);
        self.len.encode(out);
        self.crc.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(ObjectRef { key: String::decode(r)?, len: r.u64()?, crc: r.u32()? })
    }
}

impl Wire for MoveCmd {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            MoveCmd::Freeze { unit, epoch } => {
                put_tag(out, 0);
                unit.encode(out);
                epoch.encode(out);
            }
            MoveCmd::Import { unit, object } => {
                put_tag(out, 1);
                unit.encode(out);
                object.encode(out);
            }
            MoveCmd::Activate { unit, epoch } => {
                put_tag(out, 2);
                unit.encode(out);
                epoch.encode(out);
            }
            MoveCmd::Release { unit, home, epoch } => {
                put_tag(out, 3);
                unit.encode(out);
                home.encode(out);
                epoch.encode(out);
            }
            MoveCmd::Unfreeze { unit, epoch } => {
                put_tag(out, 4);
                unit.encode(out);
                epoch.encode(out);
            }
            MoveCmd::DropImport { unit, epoch } => {
                put_tag(out, 5);
                unit.encode(out);
                epoch.encode(out);
            }
            MoveCmd::ImportDelta { unit, object, epoch } => {
                put_tag(out, 6);
                unit.encode(out);
                object.encode(out);
                epoch.encode(out);
            }
            MoveCmd::FreezeStray { unit, epoch } => {
                put_tag(out, 7);
                unit.encode(out);
                epoch.encode(out);
            }
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match r.u8()? {
            0 => Ok(MoveCmd::Freeze { unit: MoveUnit::decode(r)?, epoch: r.u64()? }),
            1 => Ok(MoveCmd::Import { unit: MoveUnit::decode(r)?, object: ObjectRef::decode(r)? }),
            2 => Ok(MoveCmd::Activate { unit: MoveUnit::decode(r)?, epoch: r.u64()? }),
            3 => Ok(MoveCmd::Release { unit: MoveUnit::decode(r)?, home: DcId::decode(r)?, epoch: r.u64()? }),
            4 => Ok(MoveCmd::Unfreeze { unit: MoveUnit::decode(r)?, epoch: r.u64()? }),
            5 => Ok(MoveCmd::DropImport { unit: MoveUnit::decode(r)?, epoch: r.u64()? }),
            6 => Ok(MoveCmd::ImportDelta { unit: MoveUnit::decode(r)?, object: ObjectRef::decode(r)?, epoch: r.u64()? }),
            7 => Ok(MoveCmd::FreezeStray { unit: MoveUnit::decode(r)?, epoch: r.u64()? }),
            tag => Err(DecodeError::BadTag { what: "MoveCmd", tag }),
        }
    }
}

/// Cursor names are short identifiers chosen by operators.
fn cursor_name(r: &mut Reader<'_>) -> Result<String, DecodeError> {
    r.string("cursor name", CURSOR_NAME_MAX)
}

impl Wire for CursorCmd {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            CursorCmd::Register { name } => {
                put_tag(out, 0);
                name.encode(out);
            }
            CursorCmd::Advance { name, index } => {
                put_tag(out, 1);
                name.encode(out);
                index.encode(out);
            }
            CursorCmd::Remove { name } => {
                put_tag(out, 2);
                name.encode(out);
            }
            CursorCmd::Invalidate { name } => {
                put_tag(out, 3);
                name.encode(out);
            }
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match r.u8()? {
            0 => Ok(CursorCmd::Register { name: cursor_name(r)? }),
            1 => Ok(CursorCmd::Advance { name: cursor_name(r)?, index: LogIndex::decode(r)? }),
            2 => Ok(CursorCmd::Remove { name: cursor_name(r)? }),
            3 => Ok(CursorCmd::Invalidate { name: cursor_name(r)? }),
            tag => Err(DecodeError::BadTag { what: "CursorCmd", tag }),
        }
    }
}

impl<I: Wire> Wire for StreamEntry<I> {
    fn encode(&self, out: &mut Vec<u8>) {
        self.seq.encode(out);
        self.key.encode(out);
        self.item.encode(out);
        self.unblocks.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(StreamEntry { seq: StreamSeq::decode(r)?, key: Key::decode(r)?, item: I::decode(r)?, unblocks: r.bool()? })
    }
}

/// Tag of `EntryData::Trim`.
const ENTRY_TRIM: u8 = 1;
/// Tag of `EntryData::Batch`.
const ENTRY_BATCH: u8 = 2;
const ENTRY_BATCH_V18: u8 = 3;

/// Encode a batch with the engine's apply generation. Legacy voters can
/// continue writing generation 1.7 during the first pass of an upgrade.
pub fn encode_batch<C: Wire>(batch: &Batch<C>, versioned: bool, out: &mut Vec<u8>) {
    out.push(crate::VERSION);
    put_tag(out, if versioned { ENTRY_BATCH_V18 } else { ENTRY_BATCH });
    batch.encode(out);
}

/// Whether an already validated log batch uses the 1.7 apply rules.
pub fn legacy_batch(data: &[u8]) -> bool {
    data.get(1) == Some(&ENTRY_BATCH)
}


impl<C: Wire> Wire for EntryData<C> {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            EntryData::Batch(batch) => {
                put_tag(out, ENTRY_BATCH);
                batch.encode(out);
            }
            EntryData::Trim { below, snapshot_index, snapshot_term } => {
                put_tag(out, ENTRY_TRIM);
                below.encode(out);
                snapshot_index.encode(out);
                snapshot_term.encode(out);
            }
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match r.u8()? {
            ENTRY_BATCH | ENTRY_BATCH_V18 => Ok(EntryData::Batch(Batch::decode(r)?)),
            ENTRY_TRIM => Ok(EntryData::Trim {
                below: LogIndex::decode(r)?,
                snapshot_index: LogIndex::decode(r)?,
                snapshot_term: r.u64()?,
            }),
            tag => Err(DecodeError::BadTag { what: "EntryData", tag }),
        }
    }
}

impl<I: Wire> Wire for DeliveryAck<I> {
    fn encode(&self, out: &mut Vec<u8>) {
        self.stream.encode(out);
        self.applied.encode(out);
        self.epoch.encode(out);
        put_slice(out, &self.bounced);
        put_slice(out, &self.moved);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(DeliveryAck {
            stream: StreamKey::decode(r)?,
            applied: StreamSeq::decode(r)?,
            epoch: r.u128()?,
            // Bounded by the entries in flight on one stream: by the entry.
            bounced: r.vec("DeliveryAck.bounced", usize::MAX)?,
            moved: r.vec("DeliveryAck.moved", usize::MAX)?,
        })
    }
}

impl<C: Wire> Wire for Batch<C> {
    fn encode(&self, out: &mut Vec<u8>) {
        self.time.encode(out);
        put_slice(out, &self.cmds);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        // The number of commands is bounded by the batch size, i.e. the input.
        Ok(Batch { time: LogTime::decode(r)?, cmds: r.vec("Batch.cmds", usize::MAX)? })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::{DirEpoch, LeftKey, VShardId};

    fn every_core_cmd() -> Vec<CoreCmd> {
        vec![
            CoreCmd::Slice(Slice { close: true }),
            CoreCmd::Move(MoveCmd::Unfreeze { unit: MoveUnit::Key(Key::new(0, 7)), epoch: 3 }),
            CoreCmd::Cursor(CursorCmd::Remove { name: "c".to_string() }),
            CoreCmd::SetGroupTune(GroupTune::default()),
            CoreCmd::Requeue(Requeue {
                keys: vec![(HeldKey::Src(MoveUnit::Key(Key::new(0, 1))), Some(GroupId(2))), (HeldKey::Dc(DcId(3)), None)],
                records: vec![HeldRecord { at: RecordAt { group: GroupId(1), seg: LogIndex(2), offset: 3, len: 4 }, bytes: vec![5; 4] }],
                owners: vec![(DcId(3), VShardId(6), GroupId(7))],
            }),
            CoreCmd::ForgetStreams(ForgetStreams { groups: vec![(DcId(1), GroupId(4))] }),
            CoreCmd::StreamEpoch(StreamEpoch::Start { term: 9 }),
        ]
    }

    fn as_ref(cmd: &CoreCmd) -> CoreCmdRef<'_> {
        match cmd {
            CoreCmd::Slice(c) => CoreCmdRef::Slice(c),
            CoreCmd::Move(c) => CoreCmdRef::Move(c),
            CoreCmd::Cursor(c) => CoreCmdRef::Cursor(c),
            CoreCmd::SetGroupTune(c) => CoreCmdRef::SetGroupTune(c),
            CoreCmd::Requeue(c) => CoreCmdRef::Requeue(c),
            CoreCmd::ForgetStreams(c) => CoreCmdRef::ForgetStreams(c),
            CoreCmd::StreamEpoch(c) => CoreCmdRef::StreamEpoch(c),
        }
    }

    #[test]
    fn the_core_owns_exactly_its_frozen_tags() {
        let owned: Vec<u8> = (0..=u8::MAX).filter(|t| CoreCmd::owns(*t)).collect();
        assert_eq!(owned, vec![11, 12, 13, 19, 20, 32, 240]);
        let mut written: Vec<u8> = every_core_cmd()
            .iter()
            .map(|c| {
                let mut out = Vec::new();
                put_core_cmd(&mut out, as_ref(c));
                out[0]
            })
            .collect();
        written.sort_unstable();
        assert_eq!(written, owned, "every owned tag is written");
    }

    #[test]
    fn core_commands_round_trip_after_their_tag() {
        for cmd in every_core_cmd() {
            let mut out = Vec::new();
            put_core_cmd(&mut out, as_ref(&cmd));
            let mut r = Reader::new(&out[1..]);
            assert_eq!(get_core_cmd(out[0], &mut r), Some(Ok(cmd.clone())));
            assert_eq!(r.finish(), Ok(()));
        }
    }

    /// The batch and entry around any engine's commands: tag, time, then
    /// the counted commands in that engine's encoding (u32 stands for one).
    #[test]
    fn a_batch_and_a_trim_encode_around_any_command_type() {
        let batch = EntryData::Batch(Batch { time: LogTime(7), cmds: vec![5u32, 6] });
        let mut out = Vec::new();
        batch.encode(&mut out);
        assert_eq!(out, [2, 7, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 5, 0, 0, 0, 6, 0, 0, 0]);
        let EntryData::Batch(ref inner) = batch else { unreachable!() };
        for versioned in [false, true] {
            let mut framed = Vec::new();
            encode_batch(inner, versioned, &mut framed);
            assert_eq!(legacy_batch(&framed), !versioned);
            if !versioned { assert_eq!(framed, crate::to_bytes(&batch)); }
            assert_eq!(crate::from_bytes(&framed), Ok(batch.clone()));
        }
        assert_eq!(EntryData::<u32>::decode(&mut Reader::new(&out)), Ok(batch));
        let trim = EntryData::<u32>::Trim { below: LogIndex(3), snapshot_index: LogIndex(2), snapshot_term: 1 };
        let mut out = Vec::new();
        trim.encode(&mut out);
        assert_eq!(out[0], 1);
        assert_eq!(EntryData::<u32>::decode(&mut Reader::new(&out)), Ok(trim));
        assert_eq!(EntryData::<u32>::decode(&mut Reader::new(&[0])), Err(DecodeError::BadTag { what: "EntryData", tag: 0 }));
        assert_eq!(EntryData::<u32>::decode(&mut Reader::new(&[3])), Err(DecodeError::BadTag { what: "EntryData", tag: 3 }));
    }

    /// Every move step round-trips; an unknown step tag is refused.
    #[test]
    fn move_steps_round_trip() {
        let (unit, epoch) = (MoveUnit::VShard(VShardId(5)), 3);
        let object = ObjectRef { key: "o".to_string(), len: 9, crc: 7 };
        let steps = [
            MoveCmd::Freeze { unit, epoch },
            MoveCmd::Import { unit, object: object.clone() },
            MoveCmd::Activate { unit, epoch },
            MoveCmd::Release { unit, home: DcId(2), epoch },
            MoveCmd::Unfreeze { unit, epoch },
            MoveCmd::DropImport { unit, epoch },
            MoveCmd::ImportDelta { unit, object, epoch },
            MoveCmd::FreezeStray { unit, epoch },
        ];
        for (tag, step) in (0u8..).zip(steps) {
            let mut out = Vec::new();
            step.encode(&mut out);
            assert_eq!(out[0], tag);
            let mut r = Reader::new(&out);
            assert_eq!(MoveCmd::decode(&mut r), Ok(step));
            assert_eq!(r.finish(), Ok(()));
        }
        assert_eq!(MoveCmd::decode(&mut Reader::new(&[8])), Err(DecodeError::BadTag { what: "MoveCmd", tag: 8 }));
    }

    /// Every stream epoch step round-trips; an unknown step tag is refused.
    #[test]
    fn stream_epoch_steps_round_trip() {
        let stream = StreamKey { src_dc: DcId(1), src_group: GroupId(1), dst_dc: DcId(2), dst_group: GroupId(2) };
        for step in [
            StreamEpoch::Start { term: 9 },
            StreamEpoch::Rebase { stream, epoch: 9 << 64 | 2, base: Some(StreamSeq(4)) },
            StreamEpoch::Rebase { stream, epoch: 10, base: None },
            StreamEpoch::Raise { stream, applied: StreamSeq(7) },
            StreamEpoch::Retarget { from: GroupId(3), to: GroupId(7) },
            StreamEpoch::Skip { stream, first: StreamSeq(3), last: StreamSeq(5), acked: StreamSeq(1) },
            StreamEpoch::Adopt {
                to: GroupId(7),
                bases: vec![(stream, StreamSeq(4))],
                left: vec![LeftKey { key: Key::new(1, 3), dc: DcId(2), epoch: DirEpoch(5) }],
            },
        ] {
            let mut out = Vec::new();
            step.encode(&mut out);
            assert_eq!(StreamEpoch::decode(&mut Reader::new(&out)), Ok(step));
        }
        assert_eq!(StreamEpoch::decode(&mut Reader::new(&[6])), Err(DecodeError::BadTag { what: "StreamEpoch", tag: 6 }));
    }

    /// A skip is step 4 under the core's `StreamEpoch` tag: stream, first,
    /// last, then the source's mark, each fixed-size.
    #[test]
    fn a_skip_is_stream_epoch_step_4() {
        let stream = StreamKey { src_dc: DcId(1), src_group: GroupId(1), dst_dc: DcId(2), dst_group: GroupId(2) };
        let skip = CoreCmd::StreamEpoch(StreamEpoch::Skip { stream, first: StreamSeq(3), last: StreamSeq(5), acked: StreamSeq(1) });
        let mut out = Vec::new();
        put_core_cmd(&mut out, as_ref(&skip));
        let mut want = vec![CoreCmd::STREAM_EPOCH, 4];
        stream.encode(&mut want);
        for s in [3u64, 5, 1] {
            StreamSeq(s).encode(&mut want);
        }
        assert_eq!(out, want);
        let mut r = Reader::new(&out[1..]);
        assert_eq!(get_core_cmd(out[0], &mut r), Some(Ok(skip)));
    }

    /// An acknowledgement around any engine's items: stream, mark, then
    /// the counted bounced entries and moved units.
    #[test]
    fn a_delivery_ack_encodes_around_any_item_type() {
        let entry = StreamEntry { seq: StreamSeq(2), key: Key::new(0, 3), item: 7u32, unblocks: true };
        let moved = plinth_core::peer::MovedUnit { key: Key::new(0, 3), home: DcId(2) };
        let stream = StreamKey { src_dc: DcId(1), src_group: GroupId(1), dst_dc: DcId(2), dst_group: GroupId(2) };
        let ack = DeliveryAck { stream, applied: StreamSeq(2), epoch: 5, bounced: vec![entry.clone()], moved: vec![moved] };
        let mut out = Vec::new();
        ack.encode(&mut out);
        let mut want = Vec::new();
        stream.encode(&mut want);
        StreamSeq(2).encode(&mut want);
        5u128.encode(&mut want);
        want.extend_from_slice(&[1, 0, 0, 0]);
        entry.encode(&mut want);
        want.extend_from_slice(&[1, 0, 0, 0]);
        moved.encode(&mut want);
        assert_eq!(out, want);
        assert_eq!(DeliveryAck::<u32>::decode(&mut Reader::new(&out)), Ok(ack));
    }

    #[test]
    fn other_tags_are_left_to_the_engine() {
        let mut r = Reader::new(&[1, 2, 3]);
        for tag in [0, 9, 10, 14, 16, 18, 21, 31, 255] {
            assert!(get_core_cmd(tag, &mut r).is_none(), "tag {tag}");
        }
        assert_eq!(r.remaining(), 3, "nothing read for a tag that is not the core's");
    }
}
