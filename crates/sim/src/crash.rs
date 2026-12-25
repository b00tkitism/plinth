//! Crash points: a named list of every durable step.
//!
//! The sim sees each durable step at one place: an engine disk operation
//! landing, a helper action (S3, installs, removals) or an admin step's
//! answer. Each is classified as a [`Point`] and counted. A run armed with
//! [`CrashAt`]s crashes the node (process crash or power loss) at the
//! `nth` time each point is reached, right after the step's effect lands
//! and before anyone learns of it; each crash is armed once the one
//! before it fired (a step only recovery makes, such as the start-up
//! sweep's removal, is reached after a first crash). The engine has no
//! hook: a point costs nothing outside the sim.
//!
//! A durable disk operation no point names is recorded in
//! [`Tally::unknown`]; the registry test fails on any.

use plinth_core::control::Admin;
use plinth_core::MoveUnit;
use std::collections::{BTreeMap, BTreeSet};

/// Every durable step the sweep crashes at.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Point {
    // ----- Raft log (`log/<group>/`) -----
    /// A log segment file is created.
    LogCreate,
    /// Log entries are written.
    LogAppend,
    /// A log segment is synced (the commit's durability).
    LogSync,
    /// The log directory is synced (a new segment's name).
    LogDirSync,
    /// Periodic mode: the engine's syncfs landed (every log write before
    /// its issue is durable).
    LogSyncFs,
    /// Periodic mode: a syncfs is issued and still in flight (a power
    /// loss now may lose the writes it was to cover).
    LogSyncFsInFlight,
    /// A log segment is removed (trim below a snapshot).
    LogTrim,
    // ----- Snapshot (`snap/<group>/<index>.snap`) -----
    /// A snapshot's temporary file is created.
    SnapshotCreate,
    /// A snapshot chunk is written.
    SnapshotWrite,
    /// The snapshot's temporary file is synced.
    SnapshotSync,
    /// The snapshot is renamed into place.
    SnapshotInstall,
    /// The snapshot directory is synced.
    SnapshotDirSync,
    /// A stale temporary snapshot file is removed.
    SnapshotTmpRemove,
    // ----- Side part (`snap/<group>/<index>.sec`, written first) -----
    /// A side part's temporary file is created.
    SideCreate,
    /// A side part chunk is written.
    SideWrite,
    /// The side part is synced.
    SideSync,
    /// The side part is renamed into place.
    SideInstall,
    /// A stale temporary side part is removed.
    SideTmpRemove,
    // ----- Warm segments (`warm/<group>/<index>.seg`) -----
    /// A warm segment is created.
    WarmCreate,
    /// A slice is appended to the open warm segment.
    WarmAppend,
    /// The write that closes a warm segment (its trailer).
    WarmClose,
    /// A warm segment is synced.
    WarmSync,
    /// The warm directory is synced.
    WarmDirSync,
    /// The start-up sweep removes a stale warm segment.
    WarmRemove,
    // ----- Move exports (`move/<unit>.exp`) -----
    /// An export's temporary file is created.
    ExportCreate,
    /// An export chunk is written.
    ExportWrite,
    /// The export is synced.
    ExportSync,
    /// The export is renamed into place.
    ExportInstall,
    /// The move directory is synced.
    ExportDirSync,
    /// A stale temporary export is removed.
    ExportTmpRemove,
    // ----- Helper -----
    /// An uploaded file is stored in S3; no voter has its copy and the
    /// engine is not told.
    S3Upload,
    /// Every voter has its copy; the engine is not told it is verified.
    S3Verify,
    /// A reindex block file is in S3 and on every voter; the swap is not
    /// asked for.
    BlockWrite,
    /// A merged base (snapshot chain) is on disk for a fetch; the engine
    /// is not told.
    MergeFetch,
    /// The helper's local merge for a RAM-cache leader: the new base is in
    /// place and its `.pidx` sidecar is not (or only its temporary file);
    /// the engine is not told. The sim's helper merges no local bases, so
    /// the sim never reaches it: the helper's own crash test covers it
    /// (`a_crash_between_a_merged_base_and_its_sidecar_heals_at_the_next_merge`).
    MergePidx,
    /// GC removed a dead block file or a covered warm segment from a voter.
    GcDelete,
    /// GC removed a snapshot file below the trimmed one.
    SnapshotPrune,
    /// An old snapshot was deleted from S3.
    StoredPrune,
    /// An engine that is no member of a group any more removed one of its
    /// snapshots or block files, or their directory, or synced that this is
    /// gone (`plinth-node` leave.rs; the rest of the group's files are
    /// `LogTrim`, `WarmRemove` and the syncs of those directories).
    LeaveRemove,
    /// The log of a lost group's last copy became the log of the group it is
    /// restored as (`plinth-node` takeover.rs).
    LogTakeOver,
    // ----- Admin steps, after the group applied them -----
    /// A group was created on its members.
    CreateGroup,
    /// A member joined a group.
    JoinGroup,
    /// Group members changed.
    ChangeMembers,
    /// Leadership was handed over.
    TransferLeader,
    /// The reindex swap (`IndexMerge`) applied.
    ReindexSwap,
    /// A vshard was frozen on its source.
    VShardFreeze,
    /// A live export (base or delta) of a vshard was written.
    VShardExportLive,
    /// A frozen vshard was exported.
    VShardExport,
    /// A vshard's export was imported on the target.
    VShardImport,
    /// A vshard's delta was imported on the target.
    VShardImportDelta,
    /// A vshard was activated on its target (or first assigned).
    VShardActivate,
    /// A vshard was released on its source.
    VShardRelease,
    /// An aborted vshard move was unfrozen on its source.
    VShardUnfreeze,
    /// An aborted vshard move's import was dropped on the target.
    VShardDropImport,
    /// The mover's commit: the map compare-and-swap (the mover crashes).
    MoveSwap,
    /// A key was frozen for its home move.
    KeyFreeze,
    /// A key was exported for its home move.
    KeyExport,
    /// A key was imported in its new home DC.
    KeyImport,
    /// A key was activated in its new home DC.
    KeyActivate,
    /// A key was released by its old home DC.
    KeyRelease,
    /// An aborted home move was unfrozen.
    KeyUnfreeze,
    /// An aborted home move's import was dropped.
    KeyDropImport,
    /// The home mover's commit: the directory compare-and-swap.
    KeySwap,
    /// The new group has the vshard where one engine's loss cannot take it
    /// (`Admin::Kept`): the old one may let it go.
    VShardKept,
    /// The same for a key.
    KeyKept,
    /// A 1-voter group was started from a snapshot on its new engine
    /// (`Admin::RestoreGroup`).
    RestoreGroup,
    /// A restored group's old member was dropped (`Admin::DropGroup`).
    DropGroup,
    /// A group's follower setting applied (`Admin::SetFollowers`).
    SetFollowers,
    /// A group's read replicas setting applied (`Admin::SetReplicas`).
    SetReplicas,
}

impl Point {
    /// Every point, in declaration order.
    pub const ALL: [Point; 69] = {
        use Point::*;
        [
            LogCreate, LogAppend, LogSync, LogDirSync, LogSyncFs, LogSyncFsInFlight, LogTrim,
            SnapshotCreate, SnapshotWrite, SnapshotSync, SnapshotInstall, SnapshotDirSync, SnapshotTmpRemove,
            SideCreate, SideWrite, SideSync, SideInstall, SideTmpRemove,
            WarmCreate, WarmAppend, WarmClose, WarmSync, WarmDirSync, WarmRemove,
            ExportCreate, ExportWrite, ExportSync, ExportInstall, ExportDirSync, ExportTmpRemove,
            S3Upload, S3Verify, BlockWrite, MergeFetch, MergePidx, GcDelete, SnapshotPrune, StoredPrune, LeaveRemove, LogTakeOver,
            CreateGroup, JoinGroup, ChangeMembers, TransferLeader, ReindexSwap,
            VShardFreeze, VShardExportLive, VShardExport, VShardImport, VShardImportDelta, VShardActivate,
            VShardRelease, VShardUnfreeze, VShardDropImport, MoveSwap,
            KeyFreeze, KeyExport, KeyImport, KeyActivate, KeyRelease, KeyUnfreeze, KeyDropImport, KeySwap,
            VShardKept, KeyKept,
            RestoreGroup, DropGroup, SetFollowers, SetReplicas,
        ]
    };

    /// The point of an admin step that applied. Exhaustive on purpose: a
    /// new admin step does not compile until it has a point.
    pub fn of_admin(admin: &Admin) -> Point {
        let home = |unit: &MoveUnit| matches!(unit, MoveUnit::Key(_));
        let pick = |unit: &MoveUnit, v: Point, b: Point| if home(unit) { b } else { v };
        match admin {
            Admin::CreateGroup { .. } => Point::CreateGroup,
            Admin::JoinGroup { .. } => Point::JoinGroup,
            Admin::ChangeMembers { .. } => Point::ChangeMembers,
            Admin::TransferLeader { .. } => Point::TransferLeader,
            Admin::IndexMerge { .. } => Point::ReindexSwap,
            Admin::Freeze { unit, .. } | Admin::FreezeStray { unit, .. } => pick(unit, Point::VShardFreeze, Point::KeyFreeze),
            Admin::ExportLive { .. } => Point::VShardExportLive,
            Admin::Export { unit, .. } => pick(unit, Point::VShardExport, Point::KeyExport),
            Admin::Import { unit, .. } => pick(unit, Point::VShardImport, Point::KeyImport),
            Admin::ImportDelta { .. } => Point::VShardImportDelta,
            Admin::Activate { unit, .. } => pick(unit, Point::VShardActivate, Point::KeyActivate),
            Admin::Release { unit, .. } => pick(unit, Point::VShardRelease, Point::KeyRelease),
            Admin::Unfreeze { unit, .. } => pick(unit, Point::VShardUnfreeze, Point::KeyUnfreeze),
            Admin::DropImport { unit, .. } => pick(unit, Point::VShardDropImport, Point::KeyDropImport),
            Admin::Kept { unit, .. } => pick(unit, Point::VShardKept, Point::KeyKept),
            Admin::RestoreGroup { .. } => Point::RestoreGroup,
            Admin::DropGroup { .. } => Point::DropGroup,
            Admin::SetFollowers { .. } => Point::SetFollowers,
            Admin::SetReplicas { .. } => Point::SetReplicas,
        }
    }

    /// The point of the mover's commit for `unit`.
    pub fn of_swap(unit: MoveUnit) -> Point {
        match unit {
            MoveUnit::VShard(_) => Point::MoveSwap,
            MoveUnit::Key(_) => Point::KeySwap,
        }
    }

    /// The point of an engine disk operation on `path` (for a rename, its
    /// target). `closes`: a warm write after which the segment is closed.
    /// `None`: no point names it (the registry test fails on any).
    pub fn of_disk(op: DiskOp, path: &str, closes: bool) -> Option<Point> {
        use DiskOp::*;
        use Point::*;
        let tmp = path.ends_with(".tmp");
        let area = path.split('/').next().unwrap_or("");
        let side = path.ends_with(".sec") || path.ends_with(".sec.tmp");
        Some(match (area, op) {
            ("log", Create) => LogCreate,
            ("log", Write) => LogAppend,
            ("log", Sync) => LogSync,
            ("log", SyncDir) => LogDirSync,
            ("log", SyncFs) => LogSyncFs,
            ("log", Remove) => LogTrim,
            ("log", Rename) => LogTakeOver,
            ("snap", Create) if side => SideCreate,
            ("snap", Write) if side => SideWrite,
            ("snap", Sync) if side => SideSync,
            ("snap", Rename) if side => SideInstall,
            ("snap", Remove) if side && tmp => SideTmpRemove,
            ("snap", Create) => SnapshotCreate,
            ("snap", Write) => SnapshotWrite,
            ("snap", Sync) => SnapshotSync,
            ("snap", Rename) => SnapshotInstall,
            ("snap", SyncDir) => SnapshotDirSync,
            ("snap", Remove) if tmp => SnapshotTmpRemove,
            ("snap", Remove) | ("runs", Remove | SyncDir) => LeaveRemove,
            ("warm", Create) => WarmCreate,
            ("warm", Write) if closes => WarmClose,
            ("warm", Write) => WarmAppend,
            ("warm", Sync) => WarmSync,
            ("warm", SyncDir) => WarmDirSync,
            ("warm", Remove) => WarmRemove,
            ("move", Create) => ExportCreate,
            ("move", Write) => ExportWrite,
            ("move", Sync) => ExportSync,
            ("move", Rename) => ExportInstall,
            ("move", SyncDir) => ExportDirSync,
            ("move", Remove) if tmp => ExportTmpRemove,
            _ => return None,
        })
    }
}

/// A durable engine disk operation, as crash points see it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiskOp {
    /// Open with create.
    Create,
    /// Write.
    Write,
    /// File sync.
    Sync,
    /// Remove a name.
    Remove,
    /// Rename.
    Rename,
    /// Directory sync.
    SyncDir,
    /// syncfs of the engine's filesystem.
    SyncFs,
}

/// One crash of a run: at the `nth` (from 1) time `point` is reached,
/// counted from the start of the run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CrashAt {
    /// The step.
    pub point: Point,
    /// Which time it is reached.
    pub nth: u64,
    /// Power loss (unsynced writes may go) rather than a process crash.
    pub power: bool,
}

/// What a run reached.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Tally {
    /// How many times each point was reached.
    pub counts: BTreeMap<Point, u64>,
    /// Durable disk operations no point names: "op path".
    pub unknown: BTreeSet<String>,
    /// How many of the armed crashes happened (in order).
    pub fired: usize,
}

impl Tally {
    /// Count `point`; the armed crash due now, if any (the first of
    /// `arms` not fired yet). The caller crashes and counts it fired.
    pub(crate) fn reach(&mut self, arms: &[CrashAt], point: Point) -> Option<CrashAt> {
        let n = self.counts.entry(point).or_default();
        *n += 1;
        arms.get(self.fired).copied().filter(|a| a.point == point && a.nth == *n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_lists_every_point_once() {
        let set: BTreeSet<Point> = Point::ALL.iter().copied().collect();
        assert_eq!(set.len(), Point::ALL.len());
    }

    #[test]
    fn disk_paths_name_their_step() {
        use DiskOp::*;
        let cases = [
            (Write, "log/1/00000000000000000001.log", false, Some(Point::LogAppend)),
            (Remove, "log/1/00000000000000000001.log", false, Some(Point::LogTrim)),
            (Rename, "log/3", false, Some(Point::LogTakeOver)),
            (Write, "snap/1/00000000000000000009.sec.tmp", false, Some(Point::SideWrite)),
            (Rename, "snap/1/00000000000000000009.sec", false, Some(Point::SideInstall)),
            (Rename, "snap/1/00000000000000000009.snap", false, Some(Point::SnapshotInstall)),
            (Remove, "snap/1/00000000000000000009.snap.tmp", false, Some(Point::SnapshotTmpRemove)),
            (Write, "warm/1/00000000000000000001.seg", true, Some(Point::WarmClose)),
            (Write, "warm/1/00000000000000000001.seg", false, Some(Point::WarmAppend)),
            (Rename, "move/vshard-3.exp", false, Some(Point::ExportInstall)),
            // Only a group the engine left: the helper prunes the others.
            (Remove, "snap/1/00000000000000000009.snap", false, Some(Point::LeaveRemove)),
            (Remove, "snap/1/00000000000000000009.sec", false, Some(Point::LeaveRemove)),
            (Remove, "runs/1", false, Some(Point::LeaveRemove)),
            (SyncDir, "runs", false, Some(Point::LeaveRemove)),
            (Write, "runs/1/a.blk", false, None),
            (Write, "elsewhere/x", false, None),
        ];
        for (op, path, closes, want) in cases {
            assert_eq!(Point::of_disk(op, path, closes), want, "{op:?} {path}");
        }
    }

    #[test]
    fn armed_crashes_fire_in_order_each_once_at_its_nth_reach() {
        let first = CrashAt { point: Point::LogSync, nth: 2, power: false };
        let then = CrashAt { point: Point::WarmRemove, nth: 1, power: true };
        let arms = [first, then];
        let mut t = Tally::default();
        assert_eq!(t.reach(&arms, Point::WarmRemove), None, "the second waits for the first");
        assert_eq!(t.reach(&arms, Point::LogSync), None);
        assert_eq!(t.reach(&arms, Point::LogAppend), None);
        assert_eq!(t.reach(&arms, Point::LogSync), Some(first));
        t.fired = 1;
        assert_eq!(t.reach(&arms, Point::LogSync), None, "fired once");
        assert_eq!(t.reach(&arms, Point::WarmRemove), None, "counted from the start: this is its second");
        let late = [first, CrashAt { nth: 3, ..then }];
        assert_eq!(t.reach(&late, Point::WarmRemove), Some(CrashAt { nth: 3, ..then }));
        assert_eq!(t.counts[&Point::LogSync], 3);
    }
}
