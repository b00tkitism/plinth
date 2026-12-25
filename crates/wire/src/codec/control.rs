//! Engine <-> helper messages (`plinth_core::control`).

use super::{put_slice, put_tag, DecodeError, Reader, Wire};
use plinth_core::cmd::{ObjectRef, RunRef};
use plinth_core::cold::FileId;
use plinth_core::config::{FollowerApply, Voters};
use plinth_core::control::{Admin, AdminError, BlockLimits, DiskSpace, FromEngine, GroupStatus, Members, Role, ToEngine, Uploaded, DRAIN_ASK_FILES};
use plinth_core::{Key, DcId, GroupId, LogIndex, LogTime, MapEpoch, MoveUnit, NodeId, VSHARDS};

/// Most vshards in a map message: the map lists every vshard once.
const MAP_ENTRIES_MAX: usize = VSHARDS as usize;
use plinth_core::control::FRONT_DOORS_MAX;

impl Wire for DiskSpace {
    fn encode(&self, out: &mut Vec<u8>) {
        let tag: u8 = match self {
            DiskSpace::Ok => 0,
            DiskSpace::Low => 1,
            DiskSpace::Stop => 2,
        };
        tag.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match r.u8()? {
            0 => Ok(DiskSpace::Ok),
            1 => Ok(DiskSpace::Low),
            2 => Ok(DiskSpace::Stop),
            tag => Err(DecodeError::BadTag { what: "DiskSpace", tag }),
        }
    }
}

impl Wire for ToEngine {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            ToEngine::Map { dc, epoch, entries } => {
                put_tag(out, 0);
                dc.encode(out);
                epoch.encode(out);
                put_slice(out, entries);
            }
            ToEngine::PeerAddr { node, addr } => {
                put_tag(out, 1);
                node.encode(out);
                addr.encode(out);
            }
            ToEngine::Members { dc, group, voters } => {
                put_tag(out, 2);
                dc.encode(out);
                group.encode(out);
                put_slice(out, voters);
            }
            ToEngine::Verified { group, object, dc } => {
                put_tag(out, 3);
                group.encode(out);
                object.encode(out);
                dc.encode(out);
            }
            ToEngine::Fetched { request, result, covers } => {
                put_tag(out, 4);
                request.encode(out);
                result.encode(out);
                covers.encode(out);
            }
            ToEngine::Admin(admin) => {
                put_tag(out, 5);
                admin.encode(out);
            }
            ToEngine::FileChanged { path } => {
                put_tag(out, 6);
                path.encode(out);
            }
            ToEngine::MapChanges { dc, epoch, entries } => {
                put_tag(out, 7);
                dc.encode(out);
                epoch.encode(out);
                put_slice(out, entries);
            }
            ToEngine::NotHealed { path, why } => {
                put_tag(out, 14);
                path.encode(out);
                why.encode(out);
            }
            ToEngine::Stored { request } => {
                put_tag(out, 15);
                request.encode(out);
            }
            ToEngine::PeerGone { node } => {
                put_tag(out, 8);
                node.encode(out);
            }
            ToEngine::KeepAlive { silence_ms } => {
                put_tag(out, 9);
                silence_ms.encode(out);
            }
            ToEngine::InTouch => put_tag(out, 17),
            ToEngine::NextSegment { request, result } => {
                put_tag(out, 11);
                request.encode(out);
                result.encode(out);
            }
            ToEngine::DrainKeys { group, keys } => {
                put_tag(out, 10);
                group.encode(out);
                put_slice(out, keys);
            }
            ToEngine::IndexRunsFailed { group, keys, over } => {
                put_tag(out, 16);
                group.encode(out);
                put_slice(out, keys);
                over.encode(out);
            }
            ToEngine::Dc { dc, doors } => {
                put_tag(out, 12);
                dc.encode(out);
                put_slice(out, doors);
            }
            ToEngine::DiskSpace(level) => {
                put_tag(out, 13);
                level.encode(out);
            }
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match r.u8()? {
            0 => Ok(ToEngine::Map {
                dc: DcId::decode(r)?,
                epoch: MapEpoch::decode(r)?,
                entries: r.vec("ToEngine.entries", MAP_ENTRIES_MAX)?,
            }),
            1 => Ok(ToEngine::PeerAddr { node: NodeId::decode(r)?, addr: String::decode(r)? }),
            // Member lists come from the trusted helper: bounded by the frame.
            2 => Ok(ToEngine::Members {
                dc: DcId::decode(r)?,
                group: GroupId::decode(r)?,
                voters: r.vec("ToEngine.voters", usize::MAX)?,
            }),
            3 => Ok(ToEngine::Verified {
                group: GroupId::decode(r)?,
                object: Uploaded::decode(r)?,
                dc: DcId::decode(r)?,
            }),
            4 => Ok(ToEngine::Fetched {
                request: r.u64()?,
                result: Result::<String, String>::decode(r)?,
                covers: Option::<LogIndex>::decode(r)?,
            }),
            5 => Ok(ToEngine::Admin(Admin::decode(r)?)),
            6 => Ok(ToEngine::FileChanged { path: String::decode(r)? }),
            7 => Ok(ToEngine::MapChanges {
                dc: DcId::decode(r)?,
                epoch: MapEpoch::decode(r)?,
                entries: r.vec("ToEngine.entries", MAP_ENTRIES_MAX)?,
            }),
            8 => Ok(ToEngine::PeerGone { node: NodeId::decode(r)? }),
            9 => Ok(ToEngine::KeepAlive { silence_ms: r.u64()? }),
            17 => Ok(ToEngine::InTouch),
            // At most the `max` the engine asked for: bounded by the frame.
            10 => Ok(ToEngine::DrainKeys { group: GroupId::decode(r)?, keys: r.vec("ToEngine.keys", usize::MAX)? }),
            11 => Ok(ToEngine::NextSegment { request: r.u64()?, result: Result::<Option<LogIndex>, String>::decode(r)? }),
            // A DC's front doors are bounded by its discovery entry.
            12 => Ok(ToEngine::Dc { dc: DcId::decode(r)?, doors: r.vec("ToEngine.doors", FRONT_DOORS_MAX)? }),
            13 => Ok(ToEngine::DiskSpace(DiskSpace::decode(r)?)),
            14 => Ok(ToEngine::NotHealed { path: String::decode(r)?, why: String::decode(r)? }),
            15 => Ok(ToEngine::Stored { request: r.u64()? }),
            // Keys of one job: bounded by the frame.
            16 => Ok(ToEngine::IndexRunsFailed { group: GroupId::decode(r)?, keys: r.vec("ToEngine.keys", usize::MAX)?, over: bool::decode(r)? }),
            tag => Err(DecodeError::BadTag { what: "ToEngine", tag }),
        }
    }
}

impl Wire for Admin {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Admin::CreateGroup { group, voters, learners } => {
                put_tag(out, 0);
                group.encode(out);
                put_slice(out, voters);
                put_slice(out, learners);
            }
            Admin::JoinGroup { group } => {
                put_tag(out, 1);
                group.encode(out);
            }
            Admin::ChangeMembers { group, voters, learners } => {
                put_tag(out, 2);
                group.encode(out);
                put_slice(out, voters);
                put_slice(out, learners);
            }
            Admin::TransferLeader { group, to } => {
                put_tag(out, 3);
                group.encode(out);
                to.encode(out);
            }
            Admin::Freeze { group, unit, epoch } => {
                put_tag(out, 4);
                group.encode(out);
                unit.encode(out);
                epoch.encode(out);
            }
            Admin::Export { group, unit, epoch } => {
                put_tag(out, 5);
                group.encode(out);
                unit.encode(out);
                epoch.encode(out);
            }
            Admin::Import { group, unit, object } => {
                put_tag(out, 6);
                group.encode(out);
                unit.encode(out);
                object.encode(out);
            }
            Admin::Activate { group, unit, epoch } => {
                put_tag(out, 7);
                group.encode(out);
                unit.encode(out);
                epoch.encode(out);
            }
            Admin::Release { group, unit, home, epoch } => {
                put_tag(out, 8);
                group.encode(out);
                unit.encode(out);
                home.encode(out);
                epoch.encode(out);
            }
            Admin::Unfreeze { group, unit, epoch } => {
                put_tag(out, 9);
                group.encode(out);
                unit.encode(out);
                epoch.encode(out);
            }
            Admin::DropImport { group, unit, epoch } => {
                put_tag(out, 10);
                group.encode(out);
                unit.encode(out);
                epoch.encode(out);
            }
            Admin::IndexMerge { group, merged, keys } => {
                put_tag(out, 11);
                group.encode(out);
                merged.encode(out);
                put_slice(out, keys);
            }
            Admin::ExportLive { group, unit, epoch, base } => {
                put_tag(out, 12);
                group.encode(out);
                unit.encode(out);
                epoch.encode(out);
                base.encode(out);
            }
            Admin::ImportDelta { group, unit, object, epoch } => {
                put_tag(out, 13);
                group.encode(out);
                unit.encode(out);
                object.encode(out);
                epoch.encode(out);
            }
            Admin::RestoreGroup { group, from, index, term } => {
                put_tag(out, 14);
                group.encode(out);
                from.encode(out);
                index.encode(out);
                term.encode(out);
            }
            Admin::DropGroup { group, to } => {
                put_tag(out, 15);
                group.encode(out);
                to.encode(out);
            }
            Admin::SetFollowers { group, mode } => {
                put_tag(out, 16);
                group.encode(out);
                mode.encode(out);
            }
            Admin::SetReplicas { group, count } => {
                put_tag(out, 17);
                group.encode(out);
                count.encode(out);
            }
            Admin::Kept { group, unit, epoch } => {
                put_tag(out, 18);
                group.encode(out);
                unit.encode(out);
                epoch.encode(out);
            }
            Admin::FreezeStray { group, unit, epoch } => {
                put_tag(out, 19);
                group.encode(out);
                unit.encode(out);
                epoch.encode(out);
            }
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match r.u8()? {
            0 => Ok(Admin::CreateGroup {
                group: GroupId::decode(r)?,
                voters: r.vec("Admin.voters", usize::MAX)?,
                learners: r.vec("Admin.learners", usize::MAX)?,
            }),
            1 => Ok(Admin::JoinGroup { group: GroupId::decode(r)? }),
            2 => Ok(Admin::ChangeMembers {
                group: GroupId::decode(r)?,
                voters: r.vec("Admin.voters", usize::MAX)?,
                learners: r.vec("Admin.learners", usize::MAX)?,
            }),
            3 => Ok(Admin::TransferLeader { group: GroupId::decode(r)?, to: NodeId::decode(r)? }),
            4 => Ok(Admin::Freeze { group: GroupId::decode(r)?, unit: MoveUnit::decode(r)?, epoch: r.u64()? }),
            5 => Ok(Admin::Export { group: GroupId::decode(r)?, unit: MoveUnit::decode(r)?, epoch: u64::decode(r)? }),
            6 => Ok(Admin::Import {
                group: GroupId::decode(r)?,
                unit: MoveUnit::decode(r)?,
                object: ObjectRef::decode(r)?,
            }),
            7 => Ok(Admin::Activate {
                group: GroupId::decode(r)?,
                unit: MoveUnit::decode(r)?,
                epoch: r.u64()?,
            }),
            8 => Ok(Admin::Release {
                group: GroupId::decode(r)?,
                unit: MoveUnit::decode(r)?,
                home: DcId::decode(r)?,
                epoch: r.u64()?,
            }),
            9 => Ok(Admin::Unfreeze {
                group: GroupId::decode(r)?,
                unit: MoveUnit::decode(r)?,
                epoch: r.u64()?,
            }),
            10 => Ok(Admin::DropImport { group: GroupId::decode(r)?, unit: MoveUnit::decode(r)?, epoch: r.u64()? }),
            // Key lists come from the trusted helper: bounded by the frame.
            11 => Ok(Admin::IndexMerge {
                group: GroupId::decode(r)?,
                merged: ObjectRef::decode(r)?,
                keys: r.vec("Admin.keys", usize::MAX)?,
            }),
            12 => Ok(Admin::ExportLive {
                group: GroupId::decode(r)?,
                unit: MoveUnit::decode(r)?,
                epoch: u64::decode(r)?,
                base: Option::<ObjectRef>::decode(r)?,
            }),
            13 => Ok(Admin::ImportDelta {
                group: GroupId::decode(r)?,
                unit: MoveUnit::decode(r)?,
                object: ObjectRef::decode(r)?,
                epoch: r.u64()?,
            }),
            14 => Ok(Admin::RestoreGroup { group: GroupId::decode(r)?, from: GroupId::decode(r)?, index: LogIndex::decode(r)?, term: r.u64()? }),
            15 => Ok(Admin::DropGroup { group: GroupId::decode(r)?, to: GroupId::decode(r)? }),
            16 => Ok(Admin::SetFollowers { group: GroupId::decode(r)?, mode: FollowerApply::decode(r)? }),
            17 => Ok(Admin::SetReplicas { group: GroupId::decode(r)?, count: r.u8()? }),
            18 => Ok(Admin::Kept { group: GroupId::decode(r)?, unit: MoveUnit::decode(r)?, epoch: r.u64()? }),
            19 => Ok(Admin::FreezeStray { group: GroupId::decode(r)?, unit: MoveUnit::decode(r)?, epoch: r.u64()? }),
            tag => Err(DecodeError::BadTag { what: "Admin", tag }),
        }
    }
}

impl Wire for Uploaded {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Uploaded::Snapshot { index } => {
                put_tag(out, 0);
                index.encode(out);
            }
            Uploaded::Warm { index } => {
                put_tag(out, 1);
                index.encode(out);
            }
            Uploaded::Export { unit } => {
                put_tag(out, 2);
                unit.encode(out);
            }
            Uploaded::Side { index, time } => {
                put_tag(out, 3);
                index.encode(out);
                time.encode(out);
            }
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match r.u8()? {
            0 => Ok(Uploaded::Snapshot { index: LogIndex::decode(r)? }),
            1 => Ok(Uploaded::Warm { index: LogIndex::decode(r)? }),
            2 => Ok(Uploaded::Export { unit: MoveUnit::decode(r)? }),
            3 => Ok(Uploaded::Side { index: LogIndex::decode(r)?, time: LogTime::decode(r)? }),
            tag => Err(DecodeError::BadTag { what: "Uploaded", tag }),
        }
    }
}

impl Wire for FromEngine {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            FromEngine::Hello { node, voters } => {
                put_tag(out, 0);
                node.encode(out);
                u64::from(*voters).encode(out);
            }
            FromEngine::Upload { group, object, path, sum } => {
                put_tag(out, 1);
                group.encode(out);
                object.encode(out);
                path.encode(out);
                sum.encode(out);
            }
            FromEngine::Fetch { request, group, object, key } => {
                put_tag(out, 2);
                request.encode(out);
                group.encode(out);
                object.encode(out);
                key.encode(out);
            }
            FromEngine::Status(groups) => {
                put_tag(out, 3);
                put_slice(out, groups);
            }
            FromEngine::IndexRuns { group, gen, limits, drain, jobs, carry } => {
                put_tag(out, 4);
                group.encode(out);
                gen.encode(out);
                limits.encode(out);
                put_slice(out, drain);
                put_slice(out, jobs);
                put_slice(out, carry);
            }
            FromEngine::DrainKeys { group, files, max, after } => {
                put_tag(out, 6);
                group.encode(out);
                put_slice(out, files);
                max.encode(out);
                after.encode(out);
            }
            FromEngine::AdminDone { admin, result } => {
                put_tag(out, 5);
                admin.encode(out);
                result.encode(out);
            }
            FromEngine::NextSegment { request, group, after, read, below } => {
                put_tag(out, 7);
                request.encode(out);
                group.encode(out);
                after.encode(out);
                read.encode(out);
                below.encode(out);
            }
            FromEngine::Discover { dc, fresh } => {
                put_tag(out, 8);
                dc.encode(out);
                fresh.encode(out);
            }
            FromEngine::Leaving { request, group } => {
                put_tag(out, 10);
                request.encode(out);
                group.encode(out);
            }
            FromEngine::Damaged { path } => {
                put_tag(out, 9);
                path.encode(out);
            }
            FromEngine::KeptBlocks { group, below, after, files, more } => {
                put_tag(out, 11);
                group.encode(out);
                below.encode(out);
                after.encode(out);
                put_slice(out, files);
                more.encode(out);
            }
            FromEngine::NewerMap { entries } => {
                put_tag(out, 13);
                put_slice(out, entries);
            }
            FromEngine::KeptAlive { silence_ms } => {
                put_tag(out, 12);
                silence_ms.encode(out);
            }
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match r.u8()? {
            0 => Ok(FromEngine::Hello { node: NodeId::decode(r)?, voters: Voters::try_from(r.u64()?).map_err(|_| DecodeError::Invalid("voters"))? }),
            1 => Ok(FromEngine::Upload {
                group: GroupId::decode(r)?,
                object: Uploaded::decode(r)?,
                path: String::decode(r)?,
                sum: Option::<(u64, u32)>::decode(r)?,
            }),
            2 => Ok(FromEngine::Fetch {
                request: r.u64()?,
                group: GroupId::decode(r)?,
                object: Uploaded::decode(r)?,
                key: Option::<ObjectRef>::decode(r)?,
            }),
            3 => Ok(FromEngine::Status(r.vec("FromEngine.status", usize::MAX)?)),
            // Jobs and their run lists: bounded by the frame.
            4 => Ok(FromEngine::IndexRuns {
                group: GroupId::decode(r)?,
                gen: LogIndex::decode(r)?,
                limits: BlockLimits::decode(r)?,
                // At most `DRAIN_FILES_MAX` from the local engine: bounded by the frame.
                drain: r.vec("FromEngine.drain", usize::MAX)?,
                jobs: r.vec::<(Key, Vec<RunRef>)>("FromEngine.jobs", usize::MAX)?,
                // A subset of the jobs' keys: bounded by the frame.
                carry: r.vec("FromEngine.carry", usize::MAX)?,
            }),
            5 => Ok(FromEngine::AdminDone {
                admin: Admin::decode(r)?,
                result: Result::<(), AdminError>::decode(r)?,
            }),
            6 => Ok(FromEngine::DrainKeys {
                group: GroupId::decode(r)?,
                files: r.vec("FromEngine.files", DRAIN_ASK_FILES)?,
                max: r.u32()?,
                after: Option::<Key>::decode(r)?,
            }),
            7 => Ok(FromEngine::NextSegment {
                request: r.u64()?,
                group: GroupId::decode(r)?,
                after: LogIndex::decode(r)?,
                read: LogIndex::decode(r)?,
                below: Option::<LogIndex>::decode(r)?,
            }),
            8 => Ok(FromEngine::Discover { dc: DcId::decode(r)?, fresh: r.bool()? }),
            9 => Ok(FromEngine::Damaged { path: String::decode(r)? }),
            10 => Ok(FromEngine::Leaving { request: r.u64()?, group: GroupId::decode(r)? }),
            11 => Ok(FromEngine::KeptBlocks {
                group: GroupId::decode(r)?,
                below: LogIndex::decode(r)?,
                after: Option::<FileId>::decode(r)?,
                // In parts from the local engine: bounded by the frame.
                files: r.vec("FromEngine.kept", usize::MAX)?,
                more: r.bool()?,
            }),
            12 => Ok(FromEngine::KeptAlive { silence_ms: r.u64()? }),
            13 => Ok(FromEngine::NewerMap { entries: Vec::decode(r)? }),
            tag => Err(DecodeError::BadTag { what: "FromEngine", tag }),
        }
    }
}

impl Wire for FileId {
    fn encode(&self, out: &mut Vec<u8>) {
        self.group.encode(out);
        self.gen.encode(out);
        self.crc.encode(out);
        self.len.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(FileId { group: GroupId::decode(r)?, gen: LogIndex::decode(r)?, crc: r.u32()?, len: r.u64()? })
    }
}

impl Wire for AdminError {
    fn encode(&self, out: &mut Vec<u8>) {
        let (tag, why) = match self {
            AdminError::Refused(why) => (0, why),
            AdminError::Unknown(why) => (1, why),
        };
        put_tag(out, tag);
        why.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match r.u8()? {
            0 => Ok(AdminError::Refused(String::decode(r)?)),
            1 => Ok(AdminError::Unknown(String::decode(r)?)),
            tag => Err(DecodeError::BadTag { what: "AdminError", tag }),
        }
    }
}

impl Wire for GroupStatus {
    fn encode(&self, out: &mut Vec<u8>) {
        self.group.encode(out);
        self.role.encode(out);
        self.term.encode(out);
        self.commit.encode(out);
        self.applied.encode(out);
        self.first_index.encode(out);
        self.learner_match.encode(out);
        self.loading.encode(out);
        self.load.encode(out);
        put_slice(out, &self.hot);
        put_slice(out, &self.keep_warm);
        self.warm_floor.encode(out);
        self.snap_floor.encode(out);
        self.snap_whole.encode(out);
        self.dead_blocks.encode(out);
        self.dead_goes_on.encode(out);
        self.trim_stopped.encode(out);
        self.state_bytes.encode(out);
        self.tail_guard.encode(out);
        self.tail_unguarded.encode(out);
        self.applies.encode(out);
        self.replicas.encode(out);
        self.members.encode(out);
        put_slice(out, &self.frozen);
        put_slice(out, &self.strays);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(GroupStatus {
            group: GroupId::decode(r)?,
            role: Role::decode(r)?,
            term: r.u64()?,
            commit: LogIndex::decode(r)?,
            applied: LogIndex::decode(r)?,
            first_index: LogIndex::decode(r)?,
            learner_match: Option::<LogIndex>::decode(r)?,
            loading: r.bool()?,
            load: r.u32()?,
            // Status comes from the local engine: bounded by the frame.
            hot: r.vec("GroupStatus.hot", usize::MAX)?,
            keep_warm: r.vec("GroupStatus.keep_warm", usize::MAX)?,
            warm_floor: Option::<LogIndex>::decode(r)?,
            snap_floor: Option::<LogIndex>::decode(r)?,
            snap_whole: Option::<LogIndex>::decode(r)?,
            dead_blocks: Option::<Vec<String>>::decode(r)?,
            dead_goes_on: r.bool()?,
            trim_stopped: r.bool()?,
            state_bytes: r.u64()?,
            tail_guard: r.bool()?,
            tail_unguarded: r.u32()?,
            applies: r.bool()?,
            replicas: r.u8()?,
            members: Option::<Members>::decode(r)?,
            frozen: r.vec("GroupStatus.frozen", usize::MAX)?,
            strays: r.vec("GroupStatus.strays", usize::MAX)?,
        })
    }
}

impl Wire for Members {
    fn encode(&self, out: &mut Vec<u8>) {
        put_slice(out, &self.voters);
        put_slice(out, &self.learners);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Members { voters: r.vec("Members.voters", usize::MAX)?, learners: r.vec("Members.learners", usize::MAX)? })
    }
}

impl Wire for Role {
    fn encode(&self, out: &mut Vec<u8>) {
        put_tag(
            out,
            match self {
                Role::Leader => 0,
                Role::Keeper => 1,
                Role::NoLeader => 2,
                Role::Learner => 3,
            },
        );
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match r.u8()? {
            0 => Ok(Role::Leader),
            1 => Ok(Role::Keeper),
            2 => Ok(Role::NoLeader),
            3 => Ok(Role::Learner),
            tag => Err(DecodeError::BadTag { what: "Role", tag }),
        }
    }
}

impl Wire for BlockLimits {
    fn encode(&self, out: &mut Vec<u8>) {
        self.head_max.encode(out);
        self.page_max.encode(out);
        self.pts_since.encode(out);
        self.rid_since.encode(out);
        self.act_since.encode(out);
        self.compress.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(BlockLimits {
            head_max: u32::decode(r)?,
            page_max: u32::decode(r)?,
            pts_since: LogTime::decode(r)?,
            rid_since: LogTime::decode(r)?,
            act_since: LogTime::decode(r)?,
            compress: bool::decode(r)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::VShardId;
    use crate::{from_bytes, to_bytes};

    fn round<T: Wire + PartialEq + std::fmt::Debug>(v: T) {
        let bytes = to_bytes(&v);
        assert_eq!(from_bytes::<T>(&bytes), Ok(v));
    }

    fn file(gen: u64) -> FileId {
        FileId { group: GroupId(3), gen: LogIndex(gen), crc: 7, len: 1 << 40 }
    }

    #[test]
    fn a_damaged_file_and_the_answer_round_trip() {
        let path = || "warm/3/00000000000000000042.seg".to_string();
        round(FromEngine::Damaged { path: path() });
        round(ToEngine::NotHealed { path: path(), why: "in no store".into() });
        // Cut anywhere, neither decodes.
        let (ask, answer) = (to_bytes(&FromEngine::Damaged { path: path() }), to_bytes(&ToEngine::NotHealed { path: path(), why: "x".into() }));
        assert!((0..ask.len()).all(|n| from_bytes::<FromEngine>(&ask[..n]).is_err()));
        assert!((0..answer.len()).all(|n| from_bytes::<ToEngine>(&answer[..n]).is_err()));
    }

    #[test]
    fn leaving_round_trip() {
        round(FromEngine::Leaving { request: u64::MAX, group: GroupId(3) });
        round(FromEngine::NewerMap { entries: vec![(VShardId(7), GroupId(3), MapEpoch(9))] });
        round(ToEngine::Stored { request: 7 });
    }

    #[test]
    fn kept_blocks_round_trip() {
        round(FromEngine::KeptBlocks { group: GroupId(3), below: LogIndex(8), after: None, files: vec![file(1), file(2)], more: true });
        round(FromEngine::KeptBlocks { group: GroupId(3), below: LogIndex(u64::MAX), after: Some(file(2)), files: vec![], more: false });
    }

    #[test]
    fn drain_keys_round_trip() {
        round(FromEngine::DrainKeys { group: GroupId(3), files: vec![file(1), file(9)], max: 1_024, after: None });
        round(FromEngine::DrainKeys { group: GroupId(3), files: vec![], max: 0, after: Some(Key::new(1, 9)) });
        round(ToEngine::DrainKeys { group: GroupId(3), keys: vec![Key::new(1, 2), Key::new(1, 5)] });
        round(ToEngine::DrainKeys { group: GroupId(3), keys: vec![] });
        round(ToEngine::IndexRunsFailed { group: GroupId(3), keys: vec![Key::new(1, 2)], over: false });
        round(ToEngine::IndexRunsFailed { group: GroupId(3), keys: vec![], over: true });
    }

    #[test]
    fn next_segment_round_trip() {
        round(FromEngine::NextSegment { request: 9, group: GroupId(3), after: LogIndex(0), read: LogIndex(0), below: None });
        round(FromEngine::NextSegment { request: u64::MAX, group: GroupId(3), after: LogIndex(41), read: LogIndex(57), below: Some(LogIndex(100)) });
        round(ToEngine::NextSegment { request: 9, result: Ok(Some(LogIndex(42))) });
        round(ToEngine::NextSegment { request: 9, result: Ok(None) });
        round(ToEngine::NextSegment { request: 9, result: Err("s3 down".into()) });
        // Cut anywhere, it does not decode.
        let bytes = to_bytes(&FromEngine::NextSegment { request: 9, group: GroupId(3), after: LogIndex(41), read: LogIndex(57), below: Some(LogIndex(100)) });
        for cut in 0..bytes.len() {
            assert!(from_bytes::<FromEngine>(&bytes[..cut]).is_err(), "cut at {cut}");
        }
    }

    #[test]
    fn a_drain_ask_past_its_file_bound_does_not_decode() {
        let ask = |n: usize| to_bytes(&FromEngine::DrainKeys { group: GroupId(3), files: (0..n as u64).map(file).collect(), max: 1, after: None });
        assert!(from_bytes::<FromEngine>(&ask(DRAIN_ASK_FILES)).is_ok());
        assert!(from_bytes::<FromEngine>(&ask(DRAIN_ASK_FILES + 1)).is_err());
    }

    #[test]
    fn the_restore_admin_steps_round_trip() {
        let kept = |unit| Admin::Kept { group: GroupId(7), unit, epoch: 4 };
        for admin in [
            Admin::RestoreGroup { group: GroupId(7), from: GroupId(3), index: LogIndex(40), term: 6 },
            Admin::DropGroup { group: GroupId(3), to: GroupId(7) },
            kept(MoveUnit::VShard(plinth_core::VShardId(9))),
            kept(MoveUnit::Key(Key { kind: 1, id: 5 })),
            Admin::FreezeStray { group: GroupId(7), unit: MoveUnit::Key(Key { kind: 1, id: 5 }), epoch: 4 },
        ] {
            assert_eq!(from_bytes::<Admin>(&to_bytes(&admin)), Ok(admin.clone()));
            assert!(from_bytes::<Admin>(&to_bytes(&admin)[..2]).is_err(), "cut short: {admin:?}");
        }
        assert_eq!(from_bytes::<ToEngine>(&to_bytes(&ToEngine::InTouch)).unwrap(), ToEngine::InTouch);
        let keep = ToEngine::KeepAlive { silence_ms: 15_000 };
        assert_eq!(from_bytes::<ToEngine>(&to_bytes(&keep)), Ok(keep));
        let kept = FromEngine::KeptAlive { silence_ms: 15_000 };
        assert_eq!(from_bytes::<FromEngine>(&to_bytes(&kept)), Ok(kept));
    }

    #[test]
    fn an_engine_says_how_many_voters_its_groups_have() {
        for voters in [Voters::ONE, Voters::THREE] {
            let hello = FromEngine::Hello { node: NodeId(4), voters };
            assert_eq!(from_bytes::<FromEngine>(&to_bytes(&hello)), Ok(hello));
        }
        let mut two = vec![0];
        NodeId(4).encode(&mut two);
        2u64.encode(&mut two);
        assert_eq!(FromEngine::decode(&mut Reader::new(&two)), Err(DecodeError::Invalid("voters")));
    }

    #[test]
    fn the_disk_levels_round_trip() {
        for level in [DiskSpace::Ok, DiskSpace::Low, DiskSpace::Stop] {
            let m = ToEngine::DiskSpace(level);
            assert_eq!(from_bytes::<ToEngine>(&to_bytes(&m)), Ok(m));
        }
        assert_eq!(DiskSpace::decode(&mut Reader::new(&[3])), Err(DecodeError::BadTag { what: "DiskSpace", tag: 3 }));
    }
}
