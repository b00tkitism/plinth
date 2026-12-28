//! The helper's decision logic, free of IO: events in, actions out.
//!
//! The runtime (`lib.rs`) feeds it engine messages, admin calls and job
//! completions, and carries out the actions it returns (send to the
//! engine, start uploads, fetches, merges, reindex jobs, cleanups).
//! Keeping this pure means every branch is unit-tested without sockets or
//! S3.

use crate::heal;
use crate::heal::Gap;
use crate::homemove::FrozenFor;
use crate::jobs::{FetchFailed, KeptBlocks};
use crate::files::{export_prefix, local_path, object_key, object_prefix, safe_relative, side_key, Kind};
use crate::proto::{AdminCall, AdminReply, AdminRequest, FreeId, SnapEnd};
use plinth_core::cmd::{KeyMerge, ObjectRef, RunRef};
use plinth_core::control::{Admin, AdminError, BlockLimits, FromEngine, GroupStatus, Members, Role, ToEngine, Uploaded};
use plinth_core::cold::FileId;
use plinth_core::{DcId, GroupId, Key, LogIndex, LogTime, MapEpoch, MoveUnit, NodeId, VShardId};
use plinth_directory::keys::unit_name;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use tokio::sync::oneshot;

/// Most admin requests waiting for the engine at once.
pub const PENDING_MAX: usize = 1_024;
/// Most groups with a reindex job running or waiting for the engine's
/// answer at once (one job per group). The engine is told of one refused, and
/// asks for that group again after a pause.
pub const REINDEX_JOBS_MAX: usize = 64;
/// Ticks (seconds) a reindex waits for the engine's `AdminDone` before the
/// group is free again (e.g. the leader moved on). Its file is then kept:
/// whether the merge applied is not known.
pub const REINDEX_WAIT_TICKS: u32 = 60;
/// Least log time between two `Action::PruneStored` of a group and store: a
/// busy group stores a side part a minute, and each would ask for listings.
pub const PRUNE_EVERY_MS: u64 = 3_600_000;

/// An engine refusal as the admin tool shows it.
fn admin_error_text(e: AdminError) -> String {
    match e {
        AdminError::Refused(why) => why,
        AdminError::Unknown(why) => format!("outcome not known (it may still apply): {why}"),
    }
}

/// A leader sends its dead block list only every 30 s (`None` in the
/// statuses between), and the GC pass reads the newest status at its own
/// pace: a leader status without a list keeps the last one of the same
/// leader term, so GC never misses a list, and one that brings the next part
/// of a long list adds it.
fn carry_dead_lists(previous: &[GroupStatus], list: &mut [GroupStatus]) {
    let last: BTreeMap<GroupId, &GroupStatus> = previous.iter().filter(|p| p.role == Role::Leader && p.dead_blocks.is_some()).map(|p| (p.group, p)).collect();
    for s in list.iter_mut().filter(|s| s.role == Role::Leader && (s.dead_blocks.is_none() || s.dead_goes_on)) {
        if let Some(p) = last.get(&s.group).filter(|p| p.term == s.term) {
            let part = s.dead_blocks.take().unwrap_or_default();
            s.dead_blocks = p.dead_blocks.clone();
            s.dead_blocks.get_or_insert_default().extend(part);
        }
    }
}

/// `statuses` as another process gets them: without the dead files, which only
/// this helper's GC reads. The parts of all lists may be more than fits in a
/// frame; the rest came from the engine in one.
fn without_dead_lists(statuses: &[GroupStatus]) -> Vec<GroupStatus> {
    let without = |s: &GroupStatus| GroupStatus { dead_blocks: None, dead_goes_on: false, ..s.clone() };
    statuses.iter().map(without).collect()
}

/// What a reindex job built (`jobs::reindex`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reindexed {
    /// The block file, verified in the home store and published locally.
    pub merged: ObjectRef,
    /// The keys built (failed ones left out).
    pub keys: Vec<KeyMerge>,
}

/// Something that happened, for the core.
pub enum CoreEvent {
    /// The engine connected and said hello.
    EngineUp,
    /// The engine connection broke.
    EngineDown,
    /// A message from the engine.
    Engine(FromEngine),
    /// A request from the admin listener.
    Admin(AdminCall),
    /// An upload job ended: verified (len, crc) or why not.
    UploadDone {
        /// The job.
        job: UploadJob,
        /// Result.
        result: Result<(u64, u32), String>,
    },
    /// A fetch job ended with the relative path or an error.
    FetchDone {
        /// From the engine's request.
        request: u64,
        /// The relative path, and for a snapshot the index its base covers;
        /// or the error.
        result: Result<(String, Option<LogIndex>), FetchFailed>,
    },
    /// The check of a file that a read or an upload failed on ended (`Action::Heal`):
    /// it is whole now, or why not.
    HealDone {
        /// Relative path.
        path: String,
        /// Result.
        result: Result<(), FetchFailed>,
    },
    /// The keeper found these in the store.
    Gaps(BTreeSet<Gap>),
    /// `Action::StoreAgain` ended.
    StoredAgain {
        /// What was missing.
        gap: Gap,
        /// Index into the helper's store list.
        store: usize,
    },
    /// `Action::StoreHistory` ended; the engine asks again if not `stored`.
    HistoryStored {
        /// The engine's question.
        request: u64,
        /// Group.
        group: GroupId,
        /// Every store holds the files.
        stored: bool,
    },
    /// A merge job ended: the new base's index, `None` if not due.
    MergeDone {
        /// Group.
        group: GroupId,
        /// Result.
        result: Result<Option<LogIndex>, String>,
    },
    /// A group's reindex job ended: the block file, verified in the home store
    /// and published locally, with the keys built (failed ones left out);
    /// or why none was.
    ReindexDone {
        /// Group.
        group: GroupId,
        /// Result.
        result: Result<Reindexed, String>,
        /// The keys it could not build (`jobs::Unread`).
        failed: Vec<Key>,
        /// The files it lacked that S3 does not give (`jobs::Unread`).
        lost: BTreeSet<Gap>,
    },
    /// What is known of the move `epoch` that `unit` is frozen for
    /// (`Action::FindMove`).
    MoveFound {
        /// Group.
        group: GroupId,
        /// The key or vshard.
        unit: MoveUnit,
        /// The move's epoch.
        epoch: u64,
        /// What etcd has.
        found: FrozenFor,
    },
    /// An orphaned job file of this group is removed (`Action::RemoveOrphan`).
    OrphanRemoved(GroupId),
    /// A restored base was stored (`Action::RestoreBase`): where it ends,
    /// or why not.
    RestoreBaseDone {
        /// The group whose voter is gone.
        from: GroupId,
        /// The new group.
        to: GroupId,
        /// Result.
        result: Result<SnapEnd, String>,
    },
    /// The free group id asked for (`Action::FreeGroup`).
    FreeGroupFound(FreeId, Result<GroupId, String>),
    /// Background jobs created, replaced or removed these files under the
    /// engine's data directory (relative paths): the engine drops cached
    /// read handles of them.
    FilesChanged(Vec<String>),
    /// A `FromEngine::DrainKeys` scan ended (`Action::DrainKeys`): the
    /// keys found (none if the scan failed).
    DrainKeysDone {
        /// Group.
        group: GroupId,
        /// The keys found.
        keys: Vec<Key>,
    },
    /// A non-home (`store > 0`) start-up upload sweep finished.
    BackupSweepDone {
        /// Index into the helper's store list.
        store: usize,
        /// Non-open local warm segments the store still lacked after the sweep.
        lacking_warm: BTreeSet<(GroupId, LogIndex)>,
        /// Snapshot side parts the store still lacked after the sweep.
        missing_sides: BTreeSet<(GroupId, LogIndex)>,
    },
    /// Periodic housekeeping.
    Tick,
}

impl From<AdminCall> for CoreEvent {
    fn from(c: AdminCall) -> Self {
        CoreEvent::Admin(c)
    }
}

/// What an upload is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UploadWhat {
    /// A file the engine announced; verified per DC to the engine.
    Engine(Uploaded),
    /// A snapshot base the helper merged.
    Base(LogIndex),
    /// The other stores' copy of a block file, which the home store has.
    Block,
}

/// One file to one store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UploadJob {
    /// Group.
    pub group: GroupId,
    /// What it is.
    pub what: UploadWhat,
    /// Relative path.
    pub path: String,
    /// Length and CRC the engine reported (checked against the file).
    pub expect: Option<(u64, u32)>,
    /// S3 key.
    pub key: String,
    /// Index into the helper's store list.
    pub store: usize,
    /// What a move waits for with its unit frozen: while one takes from this
    /// group (`Core::moving`), the upload may take a slot kept for moves.
    pub of_move: bool,
}

/// One download for the engine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchJob {
    /// From the engine's request.
    pub request: u64,
    /// Keys to try, in order.
    pub keys: Vec<String>,
    /// The length and CRC the download must have: those a block file's
    /// name states (a copy that differs is never handed to the engine).
    pub expect: Option<(u64, u32)>,
    /// A snapshot: hand the engine a whole state (a base) of this group
    /// ending at the first snapshot index at or after this one (`needed`),
    /// never a lone delta (`jobs::fetch_base`).
    pub base: Option<(GroupId, LogIndex)>,
    /// The side part of this group's snapshot at this index, or an empty
    /// file when no store holds one (`jobs::fetch_side`).
    pub side: Option<(GroupId, LogIndex)>,
}

/// What the runtime must do.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Send to the engine.
    ToEngine(ToEngine),
    /// Look for the move that a key or a vshard is frozen for
    /// (`homemove::frozen_for`), then `CoreEvent::MoveFound`. A move is recorded
    /// before it freezes anything, and until its last step is done.
    FindMove {
        /// Group.
        group: GroupId,
        /// The key or vshard.
        unit: MoveUnit,
        /// The move's epoch.
        epoch: u64,
    },
    /// See that etcd's map has these entries, which the engine holds at a
    /// higher epoch than etcd said (`mover::raise_map`).
    RaiseMap(Vec<(VShardId, GroupId, MapEpoch)>),
    /// Look up `dc`'s discovery entry and answer `ToEngine::Dc`
    /// (`discovery::Discovery::lookup`).
    Discover {
        /// The DC.
        dc: DcId,
        /// Skip the cache.
        fresh: bool,
    },
    /// Scan the group's local snapshot files for the keys referring to
    /// draining `files`, after `after`, at most `max` (`jobs::drain_keys`),
    /// and answer `CoreEvent::DrainKeysDone`.
    DrainKeys {
        /// Group.
        group: GroupId,
        /// The draining files.
        files: Vec<FileId>,
        /// The most keys.
        max: u32,
        /// Only keys after this one.
        after: Option<Key>,
    },
    /// Name the group's warm segment where a feed reader goes on
    /// (`jobs::next_segment`), from the local folder and the S3 listing
    /// under `prefix`, and answer `ToEngine::NextSegment`.
    NextSegment {
        /// Echoed.
        request: u64,
        /// Whose segments.
        group: GroupId,
        /// S3 prefix of the group's warm segments.
        prefix: String,
        /// Only after this index.
        after: LogIndex,
        /// The reader's last feed record.
        read: LogIndex,
        /// Only below this index.
        below: Option<LogIndex>,
    },
    /// Start an upload.
    Upload(UploadJob),
    /// Start a download.
    Fetch(FetchJob),
    /// Check this local file and replace it if it is damaged (`heal::heal`).
    Heal {
        /// Relative path.
        path: String,
    },
    /// The store does not give a file of a group: ask the group's helpers,
    /// this one too, to store again what they hold.
    AskMembers(Gap),
    /// Send one store what it lacks of the group's files here
    /// (`heal::store_again`), or replace the damaged object there
    /// (`heal::replace_damaged`).
    StoreAgain {
        /// What is missing.
        gap: Gap,
        /// Index into the helper's store list.
        store: usize,
    },
    /// Send every store what it lacks of the history files here of a group
    /// this engine left (`heal::store_history`).
    StoreHistory {
        /// The engine's question.
        request: u64,
        /// Group.
        group: GroupId,
    },
    /// Merge the group's snapshot deltas up to this index, just verified,
    /// if enough have piled up.
    Merge(GroupId, LogIndex),
    /// Store the base of group `to` restored from group `from`'s chain
    /// (`restore::store_base`), then report `CoreEvent::RestoreBaseDone`.
    RestoreBase {
        /// The group whose voter is gone.
        from: GroupId,
        /// The new group.
        to: GroupId,
        /// The new group of a claim this one replaces: its S3 objects are
        /// deleted first.
        replaces: Option<GroupId>,
    },
    /// Look in the stores for this free group id (`restore::free_group_id`),
    /// then report `CoreEvent::FreeGroupFound`.
    FreeGroup(FreeId),
    /// Delete the snapshots and side parts of `group` in store `store` that
    /// the part at `index` (log time `time`), just verified there, makes
    /// old (`jobs::prune_stored`).
    PruneStored {
        /// Group.
        group: GroupId,
        /// The store (index into the helper's stores).
        store: usize,
        /// The verified part's index.
        index: LogIndex,
        /// Its log time.
        time: LogTime,
    },
    /// Remove local snapshot files superseded by this base (after the grace time).
    Cleanup {
        /// Group.
        group: GroupId,
        /// The verified base.
        base: LogIndex,
    },
    /// Publish the engine's latest status to the keeper task.
    Statuses(Vec<GroupStatus>),
    /// Remove the block files of a group led here that its members do not
    /// keep, and tell the other members.
    KeptBlocks(GroupId, KeptBlocks),
    /// Build a group's reindex job into one block file, store it and
    /// verify it (`jobs::reindex`).
    Reindex {
        /// Group.
        group: GroupId,
        /// Names the block file.
        gen: LogIndex,
        /// The builder's sizes and windows.
        limits: BlockLimits,
        /// Gens of the group's block files to empty (`IndexRuns::drain`).
        drain: Vec<LogIndex>,
        /// Per key, its runs, oldest first (its block first).
        jobs: Vec<(Key, Vec<RunRef>)>,
        /// The keys whose runs are carried, not folded, sorted
        /// (`IndexRuns::carry`).
        carry: Vec<Key>,
    },
    /// Remove a local block file whose `IndexMerge` never applied (not
    /// sent, or refused): no state refers to it or ever lists it dead. S3
    /// keeps its copy; the members that mirrored it drop theirs as no list
    /// says to keep it (`KeptBlocks`). The group runs no new job until
    /// `OrphanRemoved`, so the removal never meets a new file of the same
    /// name.
    RemoveOrphan {
        /// Group.
        group: GroupId,
        /// The file (its path and S3 key).
        key: String,
    },
    /// Log a problem.
    Log(String),
}

enum Pending {
    Done(oneshot::Sender<AdminReply>),
    /// An export step, and the step's name in its object's key.
    ThenExport((GroupId, MoveUnit), String, oneshot::Sender<AdminReply>),
    /// The helper's own `Admin::IndexMerge` (a reindex); counts the ticks
    /// waited.
    Reindex(u32),
}

impl Pending {
    fn is_closed(&self) -> bool {
        match self {
            Pending::Done(r) | Pending::ThenExport(_, _, r) => r.is_closed(),
            Pending::Reindex(waited) => *waited >= REINDEX_WAIT_TICKS,
        }
    }

    fn fail(self, e: &str) {
        let _ = match self {
            Pending::Done(r) => r.send(AdminReply::Done(Err(e.to_string()))),
            Pending::ThenExport(_, _, r) => r.send(AdminReply::Exported(Err(e.to_string()))),
            Pending::Reindex(_) => Ok(()),
        };
    }
}

/// After a store lacked a file of a group, its helpers are asked to store
/// its files again at most this often (`CoreEvent::Tick`s, a second each): each
/// lists what the store holds of the group. The same for each damaged object,
/// which each reads.
const ASK_AGAIN_TICKS: u32 = 30;

/// An engine sends its status every second. After this many ticks without one
/// it counts as one that does not answer.
const STATUS_AGE_MAX: u32 = 10;

/// A unit that is frozen for no known move is told of once per this many
/// statuses: a minute.
const UNKNOWN_MOVE_EVERY: u32 = 60;

/// The last export step of a unit that the engine finished.
struct ExportStep {
    /// Its name in its object's key.
    name: String,
    /// Its move's epoch.
    epoch: u64,
    /// The unit is frozen since: all but a live move's base.
    frozen: bool,
    /// The engine finished the step and its home upload has not completed or
    /// failed yet (cleared on disconnect so a retry after restart re-forwards).
    awaiting_upload: bool,
}

/// Most side-part indices remembered per `(store, group)` for backup
/// side-missing / side-verified tracking.
const BACKUP_SIDE_TRACK_MAX: usize = 64;

/// Held non-home (`store > 0`) snapshot and merged-base uploads for one
/// `(store, group)` waiting for `backup_warm_pending`, `backup_warm_retry`,
/// `backup_side_pending`, startup `backup_sweeping`, or a free queue slot once
/// unblocked.
#[derive(Default)]
struct BackupHeldGroup {
    snaps: BTreeMap<LogIndex, UploadJob>,
    base: Option<(LogIndex, UploadJob)>,
}

/// A non-home (`store > 0`) warm segment upload that was refused (queue full)
/// or failed, kept by `Core` so it still gates `Snapshot(>= index)` /
/// `Base(>= index)` and is retried by the helper even when a non-learner
/// engine drops retries after `home_s3` verification.
struct BackupWarmRetry {
    job: UploadJob,
    /// Ticks remaining before the helper retries the upload on `store`
    /// (`0` means dispatch as soon as a backup upload slot is free).
    wait_ticks: u32,
    /// True if a `CoreEvent::HealDone { path, result: Ok(()) }` should
    /// clear `wait_ticks` immediately once after a failure.
    retry_on_heal: bool,
}

/// Per `(store, group)` tracking of non-home side parts that failed or were
/// refused on `store`, so a retried `Snapshot(i)` or `Base(i)` never uploads
/// to `store` without its missing `Side(i)`, even after a newer `Base`
/// succeeds on `store`. Bounded to `BACKUP_SIDE_TRACK_MAX` entries per set.
#[derive(Default)]
struct BackupSideState {
    missing: BTreeSet<LogIndex>,
    missing_floor: Option<LogIndex>,
    verified: BTreeSet<LogIndex>,
}

impl BackupSideState {
    fn mark_refused(&mut self, index: LogIndex) {
        if self.verified.contains(&index) {
            return;
        }
        self.record_missing(index);
    }

    fn mark_failed(&mut self, index: LogIndex) {
        self.verified.remove(&index);
        self.record_missing(index);
    }

    fn record_missing(&mut self, index: LogIndex) {
        self.missing.insert(index);
        while self.missing.len() > BACKUP_SIDE_TRACK_MAX {
            if let Some(oldest) = self.missing.pop_first() {
                self.missing_floor = Some(self.missing_floor.map_or(oldest, |f| f.max(oldest)));
            }
        }
    }

    fn mark_verified(&mut self, index: LogIndex) {
        self.missing.remove(&index);
        self.verified.insert(index);
        while self.verified.len() > BACKUP_SIDE_TRACK_MAX {
            self.verified.pop_first();
        }
    }

    fn is_missing(&self, index: LogIndex) -> bool {
        self.missing.contains(&index) || (self.missing_floor.is_some_and(|f| index <= f) && !self.verified.contains(&index))
    }
}

/// The helper core.
pub struct Core {
    /// DC of each configured store, by index.
    store_dcs: Vec<DcId>,
    queue_max: usize,
    engine_up: bool,
    pending: VecDeque<(Admin, Pending)>,
    /// Each unit's last export step the engine finished. The step's file
    /// replaced any earlier one's then, and its upload follows. This and
    /// `exports`, `export_waits` and `held_exports` are kept until the move ends
    /// (`move_ended`), or the engine leads the group no longer (`exports_led`).
    export_steps: BTreeMap<(GroupId, MoveUnit), ExportStep>,
    exports: BTreeMap<(GroupId, MoveUnit), ObjectRef>,
    export_waiters: Vec<((GroupId, MoveUnit), String, oneshot::Sender<AdminReply>)>,
    /// Warm segments (group, index) whose home-store upload runs.
    home_warm: BTreeSet<(GroupId, LogIndex)>,
    /// Non-home (`store > 0`) stores whose startup `upload_sweep` is still
    /// running: snapshots and merged bases wait for it so pre-restart warm
    /// segments and side parts reach the backup store first.
    backup_sweeping: BTreeSet<usize>,
    /// Non-home (`store > 0`) warm segments currently uploading to that store
    /// (1-to-1 with in-flight `Warm` jobs in `uploading`): snapshots and merged
    /// bases at or above their index wait for them.
    backup_warm_pending: BTreeSet<(usize, GroupId, LogIndex)>,
    /// Non-home (`store > 0`) warm segments that were refused (queue full),
    /// failed, or lacked after startup sweep and await helper-side retry.
    /// Bounded to `BACKUP_SIDE_TRACK_MAX` entries per `(store, group)`.
    backup_warm_retry: BTreeMap<(usize, GroupId, LogIndex), BackupWarmRetry>,
    /// Recently verified warm segment indices per `(store, group)` (bounded to
    /// `BACKUP_SIDE_TRACK_MAX`) so a stale `BackupSweepDone` never re-blocks a
    /// segment that already verified on `store`.
    backup_warm_verified: BTreeMap<(usize, GroupId), BTreeSet<LogIndex>>,
    /// Lowest warm segment index dropped if `backup_warm_retry` for
    /// `(store, group)` hit `BACKUP_SIDE_TRACK_MAX`.
    backup_warm_overflow: BTreeMap<(usize, GroupId), LogIndex>,
    /// Per `(store, group, index)` cooldown ticks before another immediate
    /// heal-triggered retry is allowed (prevents tight retry loops on missing
    /// local files).
    backup_warm_retried: BTreeMap<(usize, GroupId, LogIndex), u32>,
    /// Non-home (`store > 0`) side parts currently uploading to that store
    /// (1-to-1 with in-flight `Side` jobs in `uploading`): the snapshot and
    /// merged base at the same index wait for them.
    backup_side_pending: BTreeSet<(usize, GroupId, LogIndex)>,
    /// Non-home (`store > 0`) side parts known missing/unverified in that store.
    backup_side_state: BTreeMap<(usize, GroupId), BackupSideState>,
    /// Non-home (`store > 0`) snapshot and merged-base uploads held per
    /// `(store, group)`, bounded per store by `store_queue_max()`.
    backup_held: BTreeMap<(usize, GroupId), BackupHeldGroup>,
    /// Count of held snapshots per store (`backup_held`).
    backup_held_snaps: Vec<usize>,
    /// Count of held bases per store (`backup_held`).
    backup_held_bases: Vec<usize>,
    /// Per store: FIFO of groups with unblocked held backup uploads awaiting
    /// dispatch (`release_backup_uploads`).
    backup_ready: Vec<VecDeque<GroupId>>,
    /// Deduplication set for `backup_ready`.
    backup_ready_set: BTreeSet<(usize, GroupId)>,
    /// Per export announced, the home warm uploads of its group that ran
    /// then: the export is handed out only after them (a mover then
    /// finds every segment the export's keys read in the home store).
    export_waits: BTreeMap<(GroupId, MoveUnit), BTreeSet<LogIndex>>,
    /// Exports verified in the home store, waiting for `export_waits`.
    held_exports: BTreeMap<(GroupId, MoveUnit), ObjectRef>,
    statuses: Vec<GroupStatus>,
    /// What is frozen for a move that etcd does not know, and how often that was
    /// found so (`CoreEvent::MoveFound`).
    unknown_moves: BTreeMap<(GroupId, MoveUnit, u64), u32>,
    /// Frozen `(unit, epoch)` entries already present when this helper first
    /// saw `group` leading and loaded (`!loading`), minus any `Freeze` /
    /// `FreezeStray` forwarded through this helper: only those can have come
    /// from a restored snapshot rather than a live home move started after
    /// serving.
    restored_frozen: BTreeMap<GroupId, BTreeSet<(MoveUnit, u64)>>,
    /// Freezes forwarded through this helper for groups not yet seen live.
    local_freezes: BTreeSet<(GroupId, MoveUnit, u64)>,
    /// Ticks since then; none since the engine connected: `None`.
    status_age: Option<u32>,
    /// Uploads waiting or running, per store (index as `store_dcs`): one
    /// store's backlog never refuses another store's uploads.
    uploads_in_flight: Vec<usize>,
    /// Uploads waiting or running, by store and key (not of merged bases):
    /// the engine sends an unanswered upload again on a timer, and one still
    /// here is not queued twice.
    uploading: BTreeSet<(usize, String)>,
    /// Fetches waiting or running, by request: one the engine asks again
    /// meanwhile is not run twice (both would write the same file). With
    /// the group whose file it is, if its helpers may have it.
    fetching: BTreeMap<u64, Option<GroupId>>,
    /// Files being checked (`Action::Heal`).
    healing: BTreeSet<String>,
    /// What a group's helpers were asked to store again, and for how many
    /// more ticks they are not asked again.
    asked: BTreeMap<Gap, u32>,
    /// What is being stored again (`Action::StoreAgain`), and in which store:
    /// one that refuses it for days holds up no other.
    storing: BTreeSet<(usize, Gap)>,
    /// Groups with an `Action::StoreHistory` under way.
    leaving: BTreeSet<GroupId>,
    merging: BTreeMap<GroupId, ()>,
    /// Merged bases awaiting verification on these store indices before
    /// `Action::Cleanup` runs; abandoned/superseded/failed bases are removed
    /// so stale completions never leak entries.
    base_pending_stores: BTreeMap<(GroupId, LogIndex), BTreeSet<usize>>,
    /// Per group and store: the log time of the last `Action::PruneStored`.
    pruned: BTreeMap<(GroupId, usize), LogTime>,
    /// Groups with a reindex job running, or its merge waiting for the
    /// engine, or its unused file being removed, and the job's gen.
    reindexing: BTreeMap<GroupId, LogIndex>,
    /// Lists of block files to keep whose parts are still coming.
    kept: BTreeMap<GroupId, KeptBlocks>,
    /// Restored bases being stored, (from, to).
    restoring: BTreeSet<(GroupId, GroupId)>,
    /// Who waits for each: whoever asked may have left, and the job goes on.
    restore_waiters: Vec<((GroupId, GroupId), oneshot::Sender<AdminReply>)>,
    /// Requests waiting for a free group id, by the id asked from.
    free_waiters: Vec<(FreeId, oneshot::Sender<AdminReply>)>,
    /// Groups whose `FromEngine::DrainKeys` scan runs.
    drain_scans: BTreeSet<GroupId>,
}

/// Tell the engine a file under its data directory was created, replaced
/// or removed by the helper (it caches open read handles).
fn file_changed(path: String) -> Action {
    Action::ToEngine(ToEngine::FileChanged { path })
}

impl Core {
    /// A core with these stores (home first), by their DCs.
    pub fn new(store_dcs: Vec<DcId>, queue_max: usize) -> Self {
        let stores = store_dcs.len();
        Self {
            store_dcs,
            queue_max,
            engine_up: false,
            pending: VecDeque::new(),
            export_steps: BTreeMap::new(),
            exports: BTreeMap::new(),
            export_waiters: Vec::new(),
            home_warm: BTreeSet::new(),
            backup_sweeping: BTreeSet::new(),
            backup_warm_pending: BTreeSet::new(),
            backup_warm_retry: BTreeMap::new(),
            backup_warm_verified: BTreeMap::new(),
            backup_warm_overflow: BTreeMap::new(),
            backup_warm_retried: BTreeMap::new(),
            backup_side_pending: BTreeSet::new(),
            backup_side_state: BTreeMap::new(),
            backup_held: BTreeMap::new(),
            backup_held_snaps: vec![0; stores],
            backup_held_bases: vec![0; stores],
            backup_ready: vec![VecDeque::new(); stores],
            backup_ready_set: BTreeSet::new(),
            export_waits: BTreeMap::new(),
            held_exports: BTreeMap::new(),
            statuses: Vec::new(),
            unknown_moves: BTreeMap::new(),
            restored_frozen: BTreeMap::new(),
            local_freezes: BTreeSet::new(),
            status_age: None,
            uploads_in_flight: vec![0; stores],
            uploading: BTreeSet::new(),
            fetching: BTreeMap::new(),
            healing: BTreeSet::new(),
            asked: BTreeMap::new(),
            storing: BTreeSet::new(),
            leaving: BTreeSet::new(),
            merging: BTreeMap::new(),
            base_pending_stores: BTreeMap::new(),
            pruned: BTreeMap::new(),
            reindexing: BTreeMap::new(),
            kept: BTreeMap::new(),
            restoring: BTreeSet::new(),
            restore_waiters: Vec::new(),
            free_waiters: Vec::new(),
            drain_scans: BTreeSet::new(),
        }
    }

    /// Hold non-home (`store > 0`) snapshot and merged-base uploads until each
    /// backup store's start-up `upload_sweep` finishes (`CoreEvent::BackupSweepDone`),
    /// so pre-restart warm segments and side parts reach backup stores first.
    pub fn wait_for_backup_sweeps(&mut self) {
        self.backup_sweeping.extend(1..self.store_dcs.len());
    }

    /// The groups that moves under way take a unit from, each since its first
    /// export was asked for. A `Freeze` says nothing of a move: some only ask
    /// whether the unit is still there.
    pub fn moving(&self) -> BTreeSet<GroupId> {
        let asked = self.pending.iter().filter_map(|(_, waiting)| match waiting {
            Pending::ThenExport((group, _), ..) => Some(*group),
            _ => None,
        });
        self.export_steps.keys().map(|(group, _)| *group).chain(asked).collect()
    }

    /// Handle one event.
    pub fn handle(&mut self, event: CoreEvent) -> Vec<Action> {
        match event {
            CoreEvent::EngineUp => {
                self.engine_up = true;
                vec![]
            }
            CoreEvent::EngineDown => {
                self.status_age = None;
                self.engine_down();
                vec![]
            }
            CoreEvent::Engine(msg) => self.on_engine(msg),
            CoreEvent::Admin((request, reply)) => self.on_admin(request, reply),
            CoreEvent::UploadDone { job, result } => self.on_upload_done(job, result),
            CoreEvent::FetchDone { request, result } => {
                let owner = self.fetching.remove(&request).flatten();
                let covers = result.as_ref().ok().and_then(|(_, covers)| *covers);
                let gap = owner.zip(result.as_ref().err()).and_then(|(group, why)| Gap::of(group, why));
                let result = result.map(|(path, _)| path).map_err(|e| e.to_string());
                let mut out = vec![Action::ToEngine(ToEngine::Fetched { request, result, covers })];
                out.extend(gap.and_then(|gap| self.ask_members(gap)));
                out
            }
            CoreEvent::HealDone { path, result } => {
                self.healing.remove(&path);
                match result {
                    Ok(()) => {
                        let mut out = vec![file_changed(path.clone())];
                        let mut wake_stores = BTreeSet::new();
                        let mut ready_groups = Vec::new();
                        for (&(store, group, index), retry) in self.backup_warm_retry.iter_mut() {
                            if retry.retry_on_heal && retry.job.path == path {
                                retry.wait_ticks = 0;
                                retry.retry_on_heal = false;
                                self.backup_warm_retried.insert((store, group, index), ASK_AGAIN_TICKS);
                                ready_groups.push((store, group));
                                wake_stores.insert(store);
                            }
                        }
                        for (store, group) in ready_groups {
                            self.note_backup_group_ready(store, group);
                        }
                        for store in wake_stores {
                            self.release_backup_uploads(store, &mut out);
                        }
                        out
                    }
                    Err(FetchFailed::NotChecked(why)) => vec![Action::Log(why)],
                    Err(why) => {
                        let gap = heal::group_of(&path).map(|group| Gap::of(group, &why).unwrap_or(Gap::lost(group)));
                        let ask = gap.and_then(|gap| self.ask_members(gap));
                        std::iter::once(Action::ToEngine(ToEngine::NotHealed { path, why: why.to_string() })).chain(ask).collect()
                    }
                }
            }
            CoreEvent::Gaps(gaps) => gaps.into_iter().filter_map(|gap| self.ask_members(gap)).collect(),
            CoreEvent::StoredAgain { gap, store } => {
                let group = gap.group;
                self.storing.remove(&(store, gap));
                let mut out = Vec::new();
                if store > 0 && store < self.store_dcs.len() {
                    let mut woke = false;
                    for (_, retry) in self
                        .backup_warm_retry
                        .range_mut((store, group, LogIndex(0))..=(store, group, LogIndex(u64::MAX)))
                    {
                        retry.wait_ticks = 0;
                        woke = true;
                    }
                    if woke {
                        self.note_backup_group_ready(store, group);
                        self.release_backup_uploads(store, &mut out);
                    }
                }
                out
            }
            CoreEvent::HistoryStored { request, group, stored } => {
                self.leaving.remove(&group);
                if stored {
                    self.forget_backup_group(group);
                }
                stored.then_some(Action::ToEngine(ToEngine::Stored { request })).into_iter().collect()
            }
            CoreEvent::BackupSweepDone { store, lacking_warm, missing_sides } => {
                self.backup_sweeping.remove(&store);
                let mut out = Vec::new();
                if store > 0 && store < self.store_dcs.len() {
                    for (group, index) in lacking_warm {
                        if self.backup_warm_pending.contains(&(store, group, index))
                            || self.backup_warm_verified.get(&(store, group)).is_some_and(|v| v.contains(&index))
                        {
                            continue;
                        }
                        let path = local_path(group, Kind::Warm, index);
                        let key = object_key(group, Kind::Warm, index);
                        let job = UploadJob {
                            group,
                            what: UploadWhat::Engine(Uploaded::Warm { index }),
                            path: path.clone(),
                            expect: None,
                            key,
                            store,
                            of_move: true,
                        };
                        let retry_on_heal = !self.backup_warm_retried.contains_key(&(store, group, index));
                        self.record_backup_warm_retry(index, job, ASK_AGAIN_TICKS, retry_on_heal);
                        out.extend(self.check_file(path));
                        out.extend(self.ask_members(Gap::lost(group)));
                    }
                    for (group, index) in missing_sides {
                        self.backup_side_state.entry((store, group)).or_default().mark_refused(index);
                        if self.backup_side_missing_only(store, group, index) {
                            self.drop_held_for_missing_side(store, group, index);
                            out.extend(self.check_file(local_path(group, Kind::Sec, index)));
                            out.extend(self.ask_members(Gap::lost(group)));
                        }
                    }
                    let groups: Vec<GroupId> = self
                        .backup_held
                        .range((store, GroupId(0))..=(store, GroupId(u64::MAX)))
                        .map(|(&(_, g), _)| g)
                        .collect();
                    for g in groups {
                        self.note_backup_group_ready(store, g);
                    }
                    self.release_backup_uploads(store, &mut out);
                }
                out
            }
            CoreEvent::MergeDone { group, result } => self.on_merge_done(group, result),
            CoreEvent::ReindexDone { group, result, failed, lost } => {
                let mut out = self.on_reindex_done(group, result, failed);
                out.extend(lost.into_iter().filter_map(|gap| self.ask_members(gap)));
                out
            }
            CoreEvent::DrainKeysDone { group, keys } => {
                self.drain_scans.remove(&group);
                vec![Action::ToEngine(ToEngine::DrainKeys { group, keys })]
            }
            CoreEvent::FilesChanged(paths) => paths.into_iter().map(file_changed).collect(),
            // The step that ended the move is among the writes a restore
            // lost. Only freezes already present when this group first became
            // live (and not forwarded locally) may be auto-unfrozen; any later
            // freeze is treated as an unknown move ("An older etcd").
            CoreEvent::MoveFound { group, unit, epoch, found: FrozenFor::Undone }
                if self.restored_frozen.get(&group).is_some_and(|set| set.contains(&(unit, epoch))) =>
            {
                let unfreeze = Admin::Unfreeze { group, unit, epoch };
                vec![
                    Action::Log(format!("ALARM: {} was frozen in group {} for a move that was undone; served again", unit_name(unit), group.0)),
                    Action::ToEngine(ToEngine::Admin(unfreeze)),
                ]
            }
            CoreEvent::MoveFound { group, unit, epoch, found: FrozenFor::Unknown | FrozenFor::Undone } => {
                let looks = self.unknown_moves.entry((group, unit, epoch)).or_default();
                *looks += 1;
                // There is a look for each status, once a second. The first
                // status may be from just before the move ended.
                if *looks % UNKNOWN_MOVE_EVERY != 2 {
                    return vec![];
                }
                vec![Action::Log(format!(
                    "ALARM: {} is frozen in group {} for a move from epoch {} on that etcd does not know: nobody serves it here (docs/DESIGN.md, \"An older etcd\")",
                    unit_name(unit), group.0, epoch.saturating_sub(1)
                ))]
            }
            CoreEvent::MoveFound { found: FrozenFor::Move, .. } => vec![],
            CoreEvent::OrphanRemoved(group) => {
                self.reindexing.remove(&group);
                vec![]
            }
            CoreEvent::RestoreBaseDone { from, to, result } => {
                self.restoring.remove(&(from, to));
                let (done, waiting) = std::mem::take(&mut self.restore_waiters).into_iter().partition(|(job, _)| *job == (from, to));
                self.restore_waiters = waiting;
                for (_, reply) in done {
                    let _ = reply.send(AdminReply::Restored(result.clone()));
                }
                vec![]
            }
            CoreEvent::FreeGroupFound(ask, result) => {
                let (done, waiting) = std::mem::take(&mut self.free_waiters).into_iter().partition(|(asked, _)| *asked == ask);
                self.free_waiters = waiting;
                for (_, reply) in done {
                    let _ = reply.send(AdminReply::Free(result.clone()));
                }
                vec![]
            }
            CoreEvent::Tick => {
                self.status_age = self.status_age.map(|age| age.saturating_add(1));
                for (_, p) in self.pending.iter_mut() {
                    if let Pending::Reindex(waited) = p {
                        *waited += 1;
                    }
                }
                let (stale, keep): (Vec<_>, Vec<_>) = self.pending.drain(..).partition(|(_, p)| p.is_closed());
                self.pending = keep.into();
                for (admin, _) in stale {
                    if let Admin::IndexMerge { group, .. } = admin {
                        self.reindexing.remove(&group);
                    }
                }
                self.export_waiters.retain(|(_, _, r)| !r.is_closed());
                self.asked.retain(|_, ticks| {
                    *ticks -= 1;
                    *ticks > 0
                });
                self.backup_warm_retried.retain(|_, ticks| {
                    *ticks -= 1;
                    *ticks > 0
                });
                let mut wake_stores = BTreeSet::new();
                let mut ready_groups = Vec::new();
                for (&(store, group, _), retry) in self.backup_warm_retry.iter_mut() {
                    if retry.wait_ticks > 0 {
                        retry.wait_ticks -= 1;
                        if retry.wait_ticks == 0 {
                            ready_groups.push((store, group));
                            wake_stores.insert(store);
                        }
                    }
                }
                let mut out = Vec::new();
                for (store, group) in ready_groups {
                    self.note_backup_group_ready(store, group);
                }
                for store in wake_stores {
                    self.release_backup_uploads(store, &mut out);
                }
                out
            }
        }
    }

    /// Have `path` checked and healed, unless it is being checked.
    fn check_file(&mut self, path: String) -> Option<Action> {
        (heal::group_of(&path).is_some() && self.healing.insert(path.clone())).then_some(Action::Heal { path })
    }

    /// Ask the group's helpers to store again what the store does not give,
    /// unless they were asked a moment ago.
    fn ask_members(&mut self, gap: Gap) -> Option<Action> {
        if self.asked.contains_key(&gap) {
            return None;
        }
        self.asked.insert(gap.clone(), ASK_AGAIN_TICKS);
        Some(Action::AskMembers(gap))
    }

    fn engine_down(&mut self) {
        self.engine_up = false;
        // The next engine numbers its requests afresh: a running fetch
        // never stands for one of them.
        self.fetching.clear();
        self.kept.clear();
        for (admin, p) in self.pending.drain(..) {
            // Its answer never comes. A job that still runs keeps its group:
            // a second one would build the same file.
            if let Admin::IndexMerge { group, .. } = admin {
                self.reindexing.remove(&group);
            }
            p.fail("engine disconnected");
        }
        for (_, _, r) in self.export_waiters.drain(..) {
            let _ = r.send(AdminReply::Exported(Err("engine disconnected".into())));
        }
        for step in self.export_steps.values_mut() {
            step.awaiting_upload = false;
        }
    }

    fn on_engine(&mut self, msg: FromEngine) -> Vec<Action> {
        match msg {
            // The link consumed the first hello; a repeat changes nothing.
            // Keep-alives are the link's too.
            FromEngine::Hello { .. } | FromEngine::KeptAlive { .. } => vec![],
            FromEngine::Upload { group, object, path, sum } => self.on_upload(group, object, path, sum),
            FromEngine::Fetch { request, group, object, key } => {
                if self.fetching.contains_key(&request) {
                    return vec![];
                }
                let owner = match (&key, &object) {
                    (Some(o), _) => heal::group_of(&o.key),
                    (None, Uploaded::Export { .. }) => None,
                    (None, _) => Some(group),
                };
                self.fetching.insert(request, owner);
                vec![Action::Fetch(self.fetch_job(request, group, &object, key.as_ref()))]
            }
            FromEngine::Damaged { path } => self.check_file(path).into_iter().collect(),
            FromEngine::Leaving { request, group } => {
                self.leaving.insert(group).then_some(Action::StoreHistory { request, group }).into_iter().collect()
            }
            FromEngine::NextSegment { request, group, after, read, below } => {
                vec![Action::NextSegment { request, group, prefix: object_prefix(group, Kind::Warm), after, read, below }]
            }
            FromEngine::Discover { dc, fresh } => vec![Action::Discover { dc, fresh }],
            FromEngine::NewerMap { entries } => vec![Action::RaiseMap(entries)],
            FromEngine::Status(mut list) => {
                carry_dead_lists(&self.statuses, &mut list);
                let mut out = Vec::new();
                self.statuses = list.clone();
                self.status_age = Some(0);
                self.exports_led(&list);
                self.unknown_moves.retain(|(group, unit, epoch), _| list.iter().any(|s| s.group == *group && s.frozen.contains(&(*unit, *epoch))));
                for s in &list {
                    if s.role == Role::Leader && !s.loading {
                        let entry = self.restored_frozen.entry(s.group).or_insert_with(|| {
                            s.frozen.iter().copied().filter(|&(unit, epoch)| !self.local_freezes.contains(&(s.group, unit, epoch))).collect()
                        });
                        entry.retain(|pair| s.frozen.contains(pair));
                        self.local_freezes.retain(|(g, _, _)| *g != s.group);
                    }
                    out.extend(s.frozen.iter().map(|(unit, epoch)| Action::FindMove { group: s.group, unit: *unit, epoch: *epoch }));
                }
                out.push(Action::Statuses(list));
                out
            }
            FromEngine::AdminDone { admin, result } => {
                if let (Admin::Release { group, unit, epoch, .. } | Admin::Unfreeze { group, unit, epoch }, Ok(())) = (&admin, &result) {
                    self.move_ended((*group, *unit), *epoch);
                }
                if let (Admin::DropGroup { group, .. }, Ok(())) = (&admin, &result) {
                    self.forget_backup_group(*group);
                }
                self.on_admin_done(&admin, result)
            }
            FromEngine::IndexRuns { group, gen, limits, drain, jobs, carry } => self.on_index_runs(group, gen, limits, drain, jobs, carry),
            FromEngine::KeptBlocks { group, below, after, files, more } => self.on_kept_blocks(group, below, after, files, more),
            // One scan per group at a time; an ask meanwhile is dropped
            // (the engine asks again).
            FromEngine::DrainKeys { group, files, max, after } => match self.drain_scans.insert(group) {
                true => vec![Action::DrainKeys { group, files, max, after }],
                false => vec![],
            },
        }
    }

    /// A part of the list of a group's block files to keep. One that does not
    /// go on where the part before ended is of a list that began while the
    /// link was down: the next list is a whole one.
    ///
    /// A job goes on over a restart of its engine and a change of leader, and
    /// the leader of the list may know nothing of it. Its file may still
    /// become the state's, so a list that began before the job is settled is
    /// one from before the job.
    fn on_kept_blocks(&mut self, group: GroupId, below: LogIndex, after: Option<FileId>, files: Vec<FileId>, more: bool) -> Vec<Action> {
        let before = self.kept.remove(&group);
        let mut kept = match after {
            None => KeptBlocks { below: self.reindexing.get(&group).map_or(below, |gen| below.min(*gen)), files: Vec::new() },
            Some(last) => match before.filter(|k| k.files.last() == Some(&last)) {
                Some(kept) => kept,
                None => return vec![],
            },
        };
        kept.files.extend(files);
        if more {
            self.kept.insert(group, kept);
            return vec![];
        }
        vec![Action::KeptBlocks(group, kept)]
    }

    /// One job per group at a time; repeats while it runs are ignored.
    fn on_index_runs(
        &mut self,
        group: GroupId,
        gen: LogIndex,
        limits: BlockLimits,
        drain: Vec<LogIndex>,
        jobs: Vec<(Key, Vec<RunRef>)>,
        carry: Vec<Key>,
    ) -> Vec<Action> {
        if jobs.is_empty() || self.reindexing.contains_key(&group) {
            return vec![];
        }
        if self.reindexing.len() >= REINDEX_JOBS_MAX {
            return vec![Action::ToEngine(ToEngine::IndexRunsFailed { group, keys: vec![], over: true })];
        }
        self.reindexing.insert(group, gen);
        vec![Action::Reindex { group, gen, limits, drain, jobs, carry }]
    }

    fn on_reindex_done(&mut self, group: GroupId, result: Result<Reindexed, String>, failed: Vec<Key>) -> Vec<Action> {
        let left_out = |keys, over| Action::ToEngine(ToEngine::IndexRunsFailed { group, keys, over });
        let Reindexed { merged, keys } = match result {
            Ok(done) => done,
            Err(e) => {
                self.reindexing.remove(&group);
                return vec![Action::Log(format!("reindex of group {}: {e}", group.0)), left_out(failed, true)];
            }
        };
        // The job published the block file locally, whatever happens next.
        let mut out = vec![file_changed(merged.key.clone())];
        if let Err(e) = self.can_forward() {
            // Never sent: the file is no state's. The engine asks again.
            out.push(Action::Log(format!("reindex of group {} not sent: {e}", group.0)));
            out.push(Action::RemoveOrphan { group, key: merged.key });
            out.push(left_out(Vec::new(), true));
            return out;
        }
        if !failed.is_empty() {
            out.push(left_out(failed, false));
        }
        let copies = self.copy_block(group, &merged);
        let admin = Admin::IndexMerge { group, merged, keys };
        self.pending.push_back((admin.clone(), Pending::Reindex(0)));
        out.push(Action::ToEngine(ToEngine::Admin(admin)));
        out.extend(copies);
        out
    }

    /// The other stores get a new block file from here, each in its own time.
    /// One whose queue is full gets it with the hourly comparison.
    fn copy_block(&mut self, group: GroupId, block: &ObjectRef) -> Vec<Action> {
        let share = self.store_queue_max();
        let mut out = Vec::new();
        for (store, queued) in self.uploads_in_flight.iter_mut().enumerate().skip(1) {
            if *queued < share && self.uploading.insert((store, block.key.clone())) {
                *queued += 1;
                let (path, key) = (block.key.clone(), block.key.clone());
                out.push(Action::Upload(UploadJob { group, what: UploadWhat::Block, path, expect: Some((block.len, block.crc)), key, store, of_move: false }));
            }
        }
        out
    }

    /// The S3 key of an engine upload.
    fn upload_key(&self, group: GroupId, object: &Uploaded, (len, crc): (u64, u32)) -> String {
        match object {
            Uploaded::Snapshot { index } => object_key(group, Kind::Snap, *index),
            Uploaded::Warm { index } => object_key(group, Kind::Warm, *index),
            Uploaded::Side { index, time } => side_key(group, *index, *time),
            // The mover names the step, and the engine's `AdminDone` binds
            // the name: a file nobody asked for, or of an earlier step (the
            // engine sends an unverified one again), is an `x`. The contents
            // end the key: leaders asked in turn for one step never write
            // each other's object.
            Uploaded::Export { unit } => {
                let step = self.export_steps.get(&(group, *unit)).map(|step| step.name.clone()).unwrap_or_else(|| format!("{}{}/x", export_prefix(group), unit_name(*unit)));
                format!("{step}-{len}-{crc}")
            }
        }
    }

    fn on_upload(&mut self, group: GroupId, object: Uploaded, path: String, sum: Option<(u64, u32)>) -> Vec<Action> {
        if !safe_relative(&path) {
            return vec![Action::Log(format!("engine asked to upload unsafe path {path:?}"))];
        }
        let key = self.upload_key(group, &object, sum.unwrap_or_default());
        // An export of a frozen unit, and the segments it waits for
        // (`export_waits`).
        let of_move = match &object {
            Uploaded::Export { unit } => self.export_steps.get(&(group, *unit)).is_some_and(|step| step.frozen),
            Uploaded::Warm { .. } => true,
            _ => false,
        };
        let share = self.store_queue_max();
        let (mut out, mut refused) = (Vec::new(), Vec::new());
        for store in 0..self.store_dcs.len() {
            if self.uploading.contains(&(store, key.clone())) {
                continue;
            }
            if store > 0 {
                if let Uploaded::Snapshot { index } = &object {
                    if self.backup_side_missing_only(store, group, *index) {
                        continue;
                    }
                    if self.backup_snap_waits(store, group, *index) {
                        let what = UploadWhat::Engine(object.clone());
                        let job = UploadJob { group, what, path: path.clone(), expect: sum, key: key.clone(), store, of_move };
                        if !self.hold_backup_snap(store, group, *index, job) {
                            refused.push(store);
                        }
                        continue;
                    }
                }
            }
            if self.uploads_in_flight[store] >= share {
                if store > 0 {
                    match &object {
                        Uploaded::Side { index, .. } => {
                            self.backup_side_state.entry((store, group)).or_default().mark_refused(*index);
                        }
                        Uploaded::Warm { index } => {
                            let what = UploadWhat::Engine(object.clone());
                            let job = UploadJob { group, what, path: path.clone(), expect: sum, key: key.clone(), store, of_move };
                            self.record_backup_warm_retry(*index, job, 0, false);
                            self.note_backup_group_ready(store, group);
                        }
                        _ => {}
                    }
                }
                refused.push(store);
                continue;
            }
            if store > 0 {
                match &object {
                    Uploaded::Warm { index } => {
                        self.backup_warm_retry.remove(&(store, group, *index));
                        self.backup_warm_pending.insert((store, group, *index));
                    }
                    Uploaded::Side { index, .. } => {
                        self.backup_side_pending.insert((store, group, *index));
                    }
                    Uploaded::Snapshot { index } => {
                        self.remove_held_snap(store, group, *index);
                    }
                    Uploaded::Export { .. } => {}
                }
            }
            self.uploads_in_flight[store] += 1;
            self.uploading.insert((store, key.clone()));
            let what = UploadWhat::Engine(object.clone());
            out.push(Action::Upload(UploadJob { group, what, path: path.clone(), expect: sum, key: key.clone(), store, of_move }));
        }
        if !refused.is_empty() {
            // The engine sends it again on its timer.
            out.push(Action::Log(format!("upload queue full for stores {refused:?}, refusing {path} there for now")));
        }
        // The home store's bookkeeping is done once, when its job is
        // queued (a duplicate keeps the first one's).
        let home = out.iter().any(|a| matches!(a, Action::Upload(j) if j.store == 0));
        match object {
            Uploaded::Warm { index } if home => {
                self.home_warm.insert((group, index));
            }
            Uploaded::Export { unit } if home => {
                let earlier = self.home_warm.range((group, LogIndex(0))..=(group, LogIndex(u64::MAX))).map(|(_, i)| *i).collect();
                self.export_waits.insert((group, unit), earlier);
            }
            _ => {}
        }
        out
    }

    /// Uploads one store may have waiting or running: an equal share of
    /// `queue_max`.
    fn store_queue_max(&self) -> usize {
        (self.queue_max / self.store_dcs.len().max(1)).max(1)
    }

    /// Record a refused, failed, or startup-lacking backup warm upload for
    /// helper-side retry (bounded per `(store, group)` by `BACKUP_SIDE_TRACK_MAX`).
    fn record_backup_warm_retry(&mut self, index: LogIndex, job: UploadJob, wait_ticks: u32, retry_on_heal: bool) {
        let (store, group) = (job.store, job.group);
        let key = (store, group, index);
        if let Some(existing) = self.backup_warm_retry.get_mut(&key) {
            existing.job = job;
            existing.wait_ticks = existing.wait_ticks.min(wait_ticks);
            existing.retry_on_heal |= retry_on_heal;
            return;
        }
        let count = self
            .backup_warm_retry
            .range((store, group, LogIndex(0))..=(store, group, LogIndex(u64::MAX)))
            .count();
        if count >= BACKUP_SIDE_TRACK_MAX {
            self.backup_warm_overflow
                .entry((store, group))
                .and_modify(|low| *low = (*low).min(index))
                .or_insert(index);
            return;
        }
        self.backup_warm_retry.insert(key, BackupWarmRetry { job, wait_ticks, retry_on_heal });
    }

    /// Lowest unverified warm segment index on `(store, group)` (in flight,
    /// queued for helper-side retry, or overflowed), if any.
    fn backup_warm_limit(&self, store: usize, group: GroupId) -> Option<LogIndex> {
        let pending = self
            .backup_warm_pending
            .range((store, group, LogIndex(0))..=(store, group, LogIndex(u64::MAX)))
            .next()
            .map(|&(_, _, index)| index);
        let retry = self
            .backup_warm_retry
            .range((store, group, LogIndex(0))..=(store, group, LogIndex(u64::MAX)))
            .next()
            .map(|(&(_, _, index), _)| index);
        let overflow = self.backup_warm_overflow.get(&(store, group)).copied();
        [pending, retry, overflow].into_iter().flatten().min()
    }

    /// True when `Side(index)` is known missing on `(store, group)` and no
    /// upload for it is currently running: `Snapshot(index)` / `Base(index)`
    /// must neither upload without it nor park indefinitely in `backup_held`.
    fn backup_side_missing_only(&self, store: usize, group: GroupId, index: LogIndex) -> bool {
        !self.backup_side_pending.contains(&(store, group, index))
            && self.backup_side_state.get(&(store, group)).is_some_and(|s| s.is_missing(index))
    }

    /// Whether a snapshot or merged base at `index` of `group` must wait
    /// before uploading to non-home `store` (`store > 0`): startup sweep is
    /// still running, or an unverified warm segment (`<= index`) or in-flight
    /// side part (`== index`) has not yet finished on that store.
    fn backup_snap_waits(&self, store: usize, group: GroupId, index: LogIndex) -> bool {
        self.backup_sweeping.contains(&store)
            || self.backup_warm_limit(store, group).is_some_and(|w| w <= index)
            || self.backup_side_pending.contains(&(store, group, index))
    }

    /// Hold a snapshot for `(store, group)`, capped at `store_queue_max()` per
    /// store. Returns `true` if held, `false` if refused (queue full).
    fn hold_backup_snap(&mut self, store: usize, group: GroupId, index: LogIndex, job: UploadJob) -> bool {
        let share = self.store_queue_max();
        if let Some(held) = self.backup_held.get_mut(&(store, group)) {
            match held.snaps.entry(index) {
                std::collections::btree_map::Entry::Occupied(mut e) => {
                    e.insert(job);
                    return true;
                }
                std::collections::btree_map::Entry::Vacant(e) => {
                    if self.backup_held_snaps[store] >= share {
                        return false;
                    }
                    e.insert(job);
                    self.backup_held_snaps[store] += 1;
                    return true;
                }
            }
        }
        if self.backup_held_snaps[store] >= share {
            return false;
        }
        let mut held = BackupHeldGroup::default();
        held.snaps.insert(index, job);
        self.backup_held.insert((store, group), held);
        self.backup_held_snaps[store] += 1;
        true
    }

    /// Hold a merged base for `(store, group)`, coalescing so at most one
    /// (the newest) base is held per `(store, group)` and at most
    /// `store_queue_max()` held bases exist per store.
    fn hold_backup_base(&mut self, store: usize, group: GroupId, index: LogIndex, job: UploadJob) -> bool {
        let share = self.store_queue_max();
        if let Some(held) = self.backup_held.get_mut(&(store, group)) {
            if let Some(old_idx) = held.base.as_ref().map(|(i, _)| *i) {
                if old_idx > index {
                    return false;
                }
                if old_idx < index {
                    self.base_pending_stores.remove(&(group, old_idx));
                }
                held.base = Some((index, job));
                return true;
            }
            if self.backup_held_bases[store] >= share {
                return false;
            }
            held.base = Some((index, job));
            self.backup_held_bases[store] += 1;
            return true;
        }
        if self.backup_held_bases[store] >= share {
            return false;
        }
        let held = BackupHeldGroup { snaps: BTreeMap::new(), base: Some((index, job)) };
        self.backup_held.insert((store, group), held);
        self.backup_held_bases[store] += 1;
        true
    }

    /// Remove a held snapshot of `(store, group)` at `index`, if present.
    fn remove_held_snap(&mut self, store: usize, group: GroupId, index: LogIndex) {
        let empty = if let Some(held) = self.backup_held.get_mut(&(store, group)) {
            if held.snaps.remove(&index).is_some() {
                self.backup_held_snaps[store] = self.backup_held_snaps[store].saturating_sub(1);
            }
            held.snaps.is_empty() && held.base.is_none()
        } else {
            false
        };
        if empty {
            self.backup_held.remove(&(store, group));
        }
    }

    /// Drop any held snapshot or merged base at `index` after its `Side(index)`
    /// upload failed on `store`, so neither uploads without its side part nor
    /// leaks in `backup_held` / `base_pending_stores`.
    fn drop_held_for_missing_side(&mut self, store: usize, group: GroupId, index: LogIndex) {
        let empty = if let Some(held) = self.backup_held.get_mut(&(store, group)) {
            if held.snaps.remove(&index).is_some() {
                self.backup_held_snaps[store] = self.backup_held_snaps[store].saturating_sub(1);
            }
            if held.base.as_ref().is_some_and(|(i, _)| *i == index) {
                held.base = None;
                self.backup_held_bases[store] = self.backup_held_bases[store].saturating_sub(1);
                self.base_pending_stores.remove(&(group, index));
            }
            held.snaps.is_empty() && held.base.is_none()
        } else {
            false
        };
        if empty {
            self.backup_held.remove(&(store, group));
        }
    }

    /// Whether `(store, group)` has any backup warm retry ready to dispatch
    /// immediately (`wait_ticks == 0`).
    fn backup_group_has_warm_ready(&self, store: usize, group: GroupId) -> bool {
        self.backup_warm_retry
            .range((store, group, LogIndex(0))..=(store, group, LogIndex(u64::MAX)))
            .any(|(_, r)| r.wait_ticks == 0)
    }

    /// Whether `(store, group)` has any held upload whose prerequisites are
    /// satisfied and is ready to dispatch when a slot is free.
    fn backup_group_has_ready(&self, store: usize, group: GroupId) -> bool {
        if self.backup_group_has_warm_ready(store, group) {
            return true;
        }
        if self.backup_sweeping.contains(&store) {
            return false;
        }
        let Some(held) = self.backup_held.get(&(store, group)) else { return false };
        let warm_limit = self.backup_warm_limit(store, group);
        if let Some(idx) = held.base.as_ref().map(|(i, _)| *i) {
            if warm_limit.is_none_or(|w| idx < w) && !self.backup_side_pending.contains(&(store, group, idx)) {
                return true;
            }
        }
        held.snaps
            .keys()
            .take_while(|idx| warm_limit.is_none_or(|w| **idx < w))
            .any(|idx| !self.backup_side_pending.contains(&(store, group, *idx)))
    }

    /// Record `(store, group)` in `backup_ready[store]` if it currently has
    /// unblocked held uploads awaiting dispatch.
    fn note_backup_group_ready(&mut self, store: usize, group: GroupId) {
        if store == 0 || store >= self.store_dcs.len() {
            return;
        }
        if self.backup_group_has_ready(store, group) && self.backup_ready_set.insert((store, group)) {
            self.backup_ready[store].push_back(group);
        }
    }

    /// Clear all backup gating/hold state for a left or dropped group.
    fn forget_backup_group(&mut self, group: GroupId) {
        self.backup_warm_pending.retain(|&(_, g, _)| g != group);
        self.backup_warm_retry.retain(|&(_, g, _), _| g != group);
        self.backup_warm_verified.retain(|&(_, g), _| g != group);
        self.backup_warm_overflow.retain(|&(_, g), _| g != group);
        self.backup_warm_retried.retain(|&(_, g, _), _| g != group);
        self.backup_side_pending.retain(|&(_, g, _)| g != group);
        self.backup_side_state.retain(|&(_, g), _| g != group);
        self.base_pending_stores.retain(|&(g, _), _| g != group);
        for store in 1..self.store_dcs.len() {
            if let Some(held) = self.backup_held.remove(&(store, group)) {
                self.backup_held_snaps[store] = self.backup_held_snaps[store].saturating_sub(held.snaps.len());
                if held.base.is_some() {
                    self.backup_held_bases[store] = self.backup_held_bases[store].saturating_sub(1);
                }
            }
            if self.backup_ready_set.remove(&(store, group)) {
                self.backup_ready[store].retain(|&g| g != group);
            }
        }
    }

    /// Dispatch ready non-home warm retries and unblocked snapshot/base uploads
    /// for `store`, bounded by `store_queue_max()` and in O(1) amortized per
    /// completion via `backup_ready[store]`.
    fn release_backup_uploads(&mut self, store: usize, out: &mut Vec<Action>) {
        if store == 0 || store >= self.store_dcs.len() {
            return;
        }
        let share = self.store_queue_max();
        while self.uploads_in_flight[store] < share {
            let Some(group) = self.backup_ready[store].pop_front() else { break };
            self.backup_ready_set.remove(&(store, group));
            // Dispatch ready backup warm retries first (even during startup sweep).
            let avail = share.saturating_sub(self.uploads_in_flight[store]);
            let ready_warms: Vec<LogIndex> = self
                .backup_warm_retry
                .range((store, group, LogIndex(0))..=(store, group, LogIndex(u64::MAX)))
                .filter(|(_, r)| r.wait_ticks == 0)
                .take(avail)
                .map(|(&(_, _, idx), _)| idx)
                .collect();
            for idx in ready_warms {
                let Some(retry) = self.backup_warm_retry.remove(&(store, group, idx)) else { continue };
                if self.uploading.insert((store, retry.job.key.clone())) {
                    self.uploads_in_flight[store] += 1;
                    self.backup_warm_pending.insert((store, group, idx));
                    out.push(Action::Upload(retry.job));
                }
            }
            if !self.backup_sweeping.contains(&store) {
                let warm_limit = self.backup_warm_limit(store, group);
                let empty = if let Some(held) = self.backup_held.get_mut(&(store, group)) {
                    let avail = share.saturating_sub(self.uploads_in_flight[store]);
                    let mut ready_snaps = Vec::new();
                    for &idx in held.snaps.keys().take_while(|idx| warm_limit.is_none_or(|w| **idx < w)) {
                        if ready_snaps.len() >= avail {
                            break;
                        }
                        if !self.backup_side_pending.contains(&(store, group, idx)) {
                            ready_snaps.push(idx);
                        }
                    }
                    for idx in ready_snaps {
                        let Some(job) = held.snaps.remove(&idx) else { continue };
                        self.backup_held_snaps[store] = self.backup_held_snaps[store].saturating_sub(1);
                        if self.uploading.insert((store, job.key.clone())) {
                            self.uploads_in_flight[store] += 1;
                            out.push(Action::Upload(job));
                        }
                    }
                    if self.uploads_in_flight[store] < share {
                        if let Some(idx) = held.base.as_ref().map(|(i, _)| *i) {
                            if warm_limit.is_none_or(|w| idx < w) && !self.backup_side_pending.contains(&(store, group, idx)) {
                                if let Some((_, job)) = held.base.take() {
                                    self.backup_held_bases[store] = self.backup_held_bases[store].saturating_sub(1);
                                    self.uploads_in_flight[store] += 1;
                                    out.push(Action::Upload(job));
                                }
                            }
                        }
                    }
                    held.snaps.is_empty() && held.base.is_none()
                } else {
                    false
                };
                if empty {
                    self.backup_held.remove(&(store, group));
                }
            }
            if self.backup_group_has_ready(store, group) {
                self.note_backup_group_ready(store, group);
            }
        }
    }

    fn on_upload_done(&mut self, job: UploadJob, result: Result<(u64, u32), String>) -> Vec<Action> {
        let store = job.store;
        if let Some(queued) = self.uploads_in_flight.get_mut(store) {
            *queued = queued.saturating_sub(1);
        }
        self.uploading.remove(&(store, job.key.clone()));
        if store == 0 {
            // Ended either way: a failed segment never comes, and a mover
            // that needs it fails on its copy and aborts (safe).
            match &job.what {
                UploadWhat::Engine(Uploaded::Warm { index }) => self.home_warm_done(job.group, *index),
                UploadWhat::Engine(Uploaded::Export { unit }) if result.is_err() => {
                    self.export_waits.remove(&(job.group, *unit));
                    if let Some(step) = self.export_steps.get_mut(&(job.group, *unit)).filter(|s| is_of_step(&job.key, &s.name)) {
                        step.awaiting_upload = false;
                    }
                }
                _ => {}
            }
        } else if store < self.store_dcs.len() {
            match &job.what {
                UploadWhat::Engine(Uploaded::Warm { index }) => {
                    self.backup_warm_pending.remove(&(store, job.group, *index));
                    if result.is_ok() {
                        self.backup_warm_retry.remove(&(store, job.group, *index));
                        self.backup_warm_retried.remove(&(store, job.group, *index));
                        let verified = self.backup_warm_verified.entry((store, job.group)).or_default();
                        verified.insert(*index);
                        while verified.len() > BACKUP_SIDE_TRACK_MAX {
                            verified.pop_first();
                        }
                        self.note_backup_group_ready(store, job.group);
                    } else {
                        if let Some(verified) = self.backup_warm_verified.get_mut(&(store, job.group)) {
                            verified.remove(index);
                        }
                        let retry_on_heal = !self.backup_warm_retried.contains_key(&(store, job.group, *index));
                        self.record_backup_warm_retry(*index, job.clone(), ASK_AGAIN_TICKS, retry_on_heal);
                        self.note_backup_group_ready(store, job.group);
                    }
                }
                UploadWhat::Engine(Uploaded::Side { index, .. }) => {
                    self.backup_side_pending.remove(&(store, job.group, *index));
                    if result.is_ok() {
                        self.backup_side_state.entry((store, job.group)).or_default().mark_verified(*index);
                        self.note_backup_group_ready(store, job.group);
                    } else {
                        self.backup_side_state.entry((store, job.group)).or_default().mark_failed(*index);
                        self.drop_held_for_missing_side(store, job.group, *index);
                    }
                }
                _ => {}
            }
        }
        let (len, crc) = match result {
            Ok(v) => v,
            Err(e) => {
                if let UploadWhat::Base(index) = job.what {
                    self.base_pending_stores.remove(&(job.group, index));
                }
                let mut out = vec![Action::Log(format!("upload of {} to store {} failed: {e}", job.path, store))];
                // Damaged here before the store had it, or lost there since:
                // the engine sends it again for ever, and trims no log until
                // the store has it.
                if matches!(job.what, UploadWhat::Engine(Uploaded::Warm { .. } | Uploaded::Snapshot { .. } | Uploaded::Side { .. })) {
                    out.extend(self.check_file(job.path));
                    out.extend(self.ask_members(Gap::lost(job.group)));
                } else if job.what == UploadWhat::Block {
                    // The home store has it whole; the comparison sends it.
                    out.extend(self.check_file(job.path));
                }
                if store > 0 {
                    self.release_backup_uploads(store, &mut out);
                }
                return out;
            }
        };
        let Some(dc) = self.store_dcs.get(store).copied() else { return vec![] };
        let home = store == 0;
        let mut out = match job.what {
            UploadWhat::Engine(object) => {
                let mut out = vec![Action::ToEngine(ToEngine::Verified { group: job.group, object: object.clone(), dc })];
                // Found damaged here, and S3 has it: healed from there.
                if job.expect.is_none() {
                    out.extend(self.check_file(job.path));
                }
                match object {
                    // The export of an earlier move that ends late answers
                    // nobody: its unit has taken writes since.
                    Uploaded::Export { unit } if home && self.export_steps.get(&(job.group, unit)).is_some_and(|step| is_of_step(&job.key, &step.name)) => {
                        if let Some(step) = self.export_steps.get_mut(&(job.group, unit)) {
                            step.awaiting_upload = false;
                        }
                        self.held_exports.insert((job.group, unit), ObjectRef { key: job.key, len, crc });
                        self.release_exports(job.group);
                    }
                    Uploaded::Snapshot { index } if home && !self.merging.contains_key(&job.group) => {
                        self.merging.insert(job.group, ());
                        out.push(Action::Merge(job.group, index));
                    }
                    Uploaded::Side { index, time } => {
                        let last = self.pruned.entry((job.group, store)).or_default();
                        if last.0 == 0 || time.0.saturating_sub(last.0) >= PRUNE_EVERY_MS {
                            *last = time;
                            out.push(Action::PruneStored { group: job.group, store, index, time });
                        }
                    }
                    _ => {}
                }
                out
            }
            UploadWhat::Base(index) => {
                if !home {
                    let empty = if let Some(held) = self.backup_held.get_mut(&(store, job.group)) {
                        let before = held.snaps.len();
                        held.snaps.retain(|&i, _| i >= index);
                        let removed = before.saturating_sub(held.snaps.len());
                        self.backup_held_snaps[store] = self.backup_held_snaps[store].saturating_sub(removed);
                        if let Some(old_idx) = held.base.as_ref().map(|(i, _)| *i) {
                            if old_idx < index {
                                held.base = None;
                                self.backup_held_bases[store] = self.backup_held_bases[store].saturating_sub(1);
                                self.base_pending_stores.remove(&(job.group, old_idx));
                            }
                        }
                        held.snaps.is_empty() && held.base.is_none()
                    } else {
                        false
                    };
                    if empty {
                        self.backup_held.remove(&(store, job.group));
                    }
                }
                let cleanup = if let Some(pending) = self.base_pending_stores.get_mut(&(job.group, index)) {
                    pending.remove(&store);
                    pending.is_empty()
                } else {
                    false
                };
                if cleanup {
                    self.base_pending_stores.retain(|&(g, i), _| g != job.group || i > index);
                    vec![Action::Cleanup { group: job.group, base: index }]
                } else {
                    vec![]
                }
            }
            UploadWhat::Block => vec![],
        };
        if !home {
            self.release_backup_uploads(store, &mut out);
        }
        out
    }

    fn on_merge_done(&mut self, group: GroupId, result: Result<Option<LogIndex>, String>) -> Vec<Action> {
        self.merging.remove(&group);
        match result {
            Ok(None) => vec![],
            Ok(Some(index)) => {
                let path = local_path(group, Kind::Base, index);
                let key = object_key(group, Kind::Base, index);
                // The merge wrote a new base file.
                let mut out = vec![file_changed(path.clone())];
                let share = self.store_queue_max();
                let mut all_stores = true;
                for store in 0..self.store_dcs.len() {
                    let job = UploadJob { group, what: UploadWhat::Base(index), path: path.clone(), expect: None, key: key.clone(), store, of_move: false };
                    if store == 0 {
                        self.uploads_in_flight[store] += 1;
                        out.push(Action::Upload(job));
                        continue;
                    }
                    if self.backup_side_missing_only(store, group, index) {
                        all_stores = false;
                        continue;
                    }
                    let waits = self.backup_snap_waits(store, group, index);
                    if waits || self.uploads_in_flight[store] >= share {
                        if self.hold_backup_base(store, group, index, job) {
                            if !waits {
                                self.note_backup_group_ready(store, group);
                            }
                        } else {
                            all_stores = false;
                            out.push(Action::Log(format!("backup base hold queue full for store {store}, skipping {path} there for now")));
                        }
                    } else {
                        let mut skip = false;
                        let empty = if let Some(held) = self.backup_held.get_mut(&(store, group)) {
                            if let Some(old_idx) = held.base.as_ref().map(|(i, _)| *i) {
                                if old_idx >= index {
                                    skip = true;
                                } else {
                                    held.base = None;
                                    self.backup_held_bases[store] = self.backup_held_bases[store].saturating_sub(1);
                                    self.base_pending_stores.remove(&(group, old_idx));
                                }
                            }
                            held.snaps.is_empty() && held.base.is_none()
                        } else {
                            false
                        };
                        if empty {
                            self.backup_held.remove(&(store, group));
                        }
                        if skip {
                            all_stores = false;
                            continue;
                        }
                        self.uploads_in_flight[store] += 1;
                        out.push(Action::Upload(job));
                    }
                }
                if all_stores {
                    self.base_pending_stores.insert((group, index), (0..self.store_dcs.len()).collect());
                }
                out
            }
            Err(e) => vec![Action::Log(format!("merge of group {} failed: {e}", group.0))],
        }
    }

    fn fetch_job(&self, request: u64, group: GroupId, object: &Uploaded, exact: Option<&ObjectRef>) -> FetchJob {
        let mut keys = Vec::new();
        // The engine names the object when it knows it (imports).
        if let Some(o) = exact {
            let expect = plinth_core::cold::FileId::parse(&o.key).map(|id| (id.len, id.crc));
            return FetchJob { request, keys: vec![o.key.clone()], expect, base: None, side: None };
        }
        match object {
            // A delta holds only the keys changed since the snapshot before
            // it: restored alone it loses every other key (sim seed
            // 4302100). The job finds or merges a base instead.
            Uploaded::Snapshot { index } => return FetchJob { request, keys, expect: None, base: Some((group, *index)), side: None },
            Uploaded::Side { index, .. } => {
                return FetchJob { request, keys, expect: None, base: None, side: Some((group, *index)) };
            }
            Uploaded::Warm { index } => {
                keys.push(object_key(group, Kind::Warm, *index));
            }
            // The engine always names the export it imports.
            Uploaded::Export { .. } => {}
        }
        FetchJob { request, keys, expect: None, base: None, side: None }
    }

    fn on_admin(&mut self, request: AdminRequest, reply: oneshot::Sender<AdminReply>) -> Vec<Action> {
        match request {
            AdminRequest::Status => {
                // What a dead engine said last is no answer for it.
                let _ = reply.send(match self.status_age {
                    Some(0..STATUS_AGE_MAX) => AdminReply::Status(without_dead_lists(&self.statuses)),
                    _ => AdminReply::Done(Err("the engine sends no status".into())),
                });
                vec![]
            }
            AdminRequest::Engine(admin) => {
                if let Err(e) = self.can_forward() {
                    let _ = reply.send(AdminReply::Done(Err(e)));
                    return vec![];
                }
                if let Admin::Freeze { group, unit, epoch } | Admin::FreezeStray { group, unit, epoch } = &admin {
                    match self.restored_frozen.get_mut(group) {
                        Some(set) => {
                            set.remove(&(*unit, *epoch));
                        }
                        None => {
                            self.local_freezes.insert((*group, *unit, *epoch));
                        }
                    }
                }
                self.pending.push_back((admin.clone(), Pending::Done(reply)));
                vec![Action::ToEngine(ToEngine::Admin(admin))]
            }
            AdminRequest::Export { step, key } => self.export(step, key, reply),
            AdminRequest::StoreAgain(gap) => {
                let _ = reply.send(AdminReply::Done(Ok(())));
                let idle = (0..self.store_dcs.len()).filter(|store| self.storing.insert((*store, gap.clone())));
                idle.map(|store| Action::StoreAgain { gap: gap.clone(), store }).collect()
            }
            AdminRequest::FreeGroup(ask) => {
                self.free_waiters.push((ask, reply));
                vec![Action::FreeGroup(ask)]
            }
            // One job per restore; a repeat while it runs waits for it.
            AdminRequest::RestoreBase { from, to, replaces } => {
                self.restore_waiters.retain(|(_, r)| !r.is_closed());
                self.restore_waiters.push(((from, to), reply));
                match self.restoring.insert((from, to)) {
                    true => vec![Action::RestoreBase { from, to, replaces }],
                    false => vec![],
                }
            }
        }
    }

    /// An export step (`Admin::Export` or `ExportLive`) of `admin`'s unit,
    /// uploaded under `key` and its contents (`upload_key`); answered with
    /// the verified object. A repeat of a finished one under the same key
    /// gets the same object.
    fn export(&mut self, admin: Admin, key: String, reply: oneshot::Sender<AdminReply>) -> Vec<Action> {
        let (Admin::Export { group, unit, .. } | Admin::ExportLive { group, unit, .. }) = &admin else {
            let _ = reply.send(AdminReply::Exported(Err("not an export step".into())));
            return vec![];
        };
        let (group, unit) = (*group, *unit);
        if let Some(o) = self.exports.get(&(group, unit)).filter(|o| is_of_step(&o.key, &key)) {
            let _ = reply.send(AdminReply::Exported(Ok(o.clone())));
            return vec![];
        }
        let held = self.held_exports.get(&(group, unit)).is_some_and(|o| is_of_step(&o.key, &key));
        let in_flight = self.export_steps.get(&(group, unit)).is_some_and(|s| {
            s.name == key && (s.awaiting_upload || self.uploading.iter().any(|(store, k)| *store == 0 && is_of_step(k, &key)))
        });
        if held || in_flight {
            self.export_waiters.retain(|(_, _, r)| !r.is_closed());
            self.export_waiters.push(((group, unit), key, reply));
            return vec![];
        }
        if let Err(e) = self.can_forward() {
            let _ = reply.send(AdminReply::Exported(Err(e)));
            return vec![];
        }
        self.exports.remove(&(group, unit));
        self.held_exports.remove(&(group, unit));
        self.pending.push_back((admin.clone(), Pending::ThenExport((group, unit), key, reply)));
        vec![Action::ToEngine(ToEngine::Admin(admin))]
    }

    fn can_forward(&self) -> Result<(), String> {
        if !self.engine_up {
            Err("engine not connected".into())
        } else if self.pending.len() >= PENDING_MAX {
            Err("helper busy".into())
        } else {
            Ok(())
        }
    }

    /// The engine changed a group's members: whoever hears that never sees a
    /// status from before it.
    fn members_changed(&mut self, group: GroupId, voters: &[NodeId], learners: &[NodeId]) {
        let sorted = |nodes: &[NodeId]| {
            let mut nodes = nodes.to_vec();
            nodes.sort_unstable();
            nodes
        };
        if let Some(members) = self.statuses.iter_mut().find(|s| s.group == group).and_then(|s| s.members.as_mut()) {
            *members = Members { voters: sorted(voters), learners: sorted(learners) };
        }
    }

    fn on_admin_done(&mut self, admin: &Admin, result: Result<(), AdminError>) -> Vec<Action> {
        let Some(pos) = self.pending.iter().position(|(a, _)| a == admin) else { return vec![] };
        let Some((_, pending)) = self.pending.remove(pos) else { return vec![] };
        let job = match admin {
            Admin::IndexMerge { group, .. } => self.reindexing.remove_entry(group),
            _ => None,
        };
        match (pending, result) {
            // An error drops the job; the engine asks again if still due.
            // A refused merge never applies, so its file is no state's. One
            // proposed before the leadership was lost may still commit
            // through the next leader: kept (then the state lists it dead if
            // no key took it). If it never does, no list says to keep it
            // (`KeptBlocks`).
            (Pending::Reindex(_), Err(AdminError::Unknown(e))) => {
                return vec![Action::Log(format!("reindex outcome not known (kept): {e}"))];
            }
            (Pending::Reindex(_), Err(AdminError::Refused(e))) => {
                let mut out = vec![Action::Log(format!("reindex refused by the engine: {e}"))];
                if let Admin::IndexMerge { group, merged, .. } = admin {
                    self.reindexing.extend(job);
                    out.push(Action::RemoveOrphan { group: *group, key: merged.key.clone() });
                }
                return out;
            }
            // Applied; keys whose run lists changed meanwhile (moved,
            // reindexed already) were skipped and are listed again; a file
            // no key took is listed dead by the state.
            (Pending::Reindex(_), Ok(())) => {}
            (Pending::Done(r), result) => {
                if let (Admin::ChangeMembers { group, voters, learners }, Ok(())) = (admin, &result) {
                    self.members_changed(*group, voters, learners);
                }
                let _ = r.send(AdminReply::Done(result.map_err(admin_error_text)));
            }
            // Its mover gave up, and may have ended the move since.
            (Pending::ThenExport(_, _, r), _) if r.is_closed() => {}
            (Pending::ThenExport(_, _, r), Err(e)) => {
                let _ = r.send(AdminReply::Exported(Err(admin_error_text(e))));
            }
            (Pending::ThenExport(unit, key, r), Ok(())) => match self.exports.get(&unit).filter(|o| is_of_step(&o.key, &key)) {
                // A repeat of a step whose upload is done.
                Some(o) => {
                    let _ = r.send(AdminReply::Exported(Ok(o.clone())));
                }
                None => {
                    // An earlier step's export still held answers nobody: its
                    // unit has taken writes since. Fail any waiter still parked
                    // on an earlier step so it is never woken by this one.
                    self.held_exports.retain(|u, o| *u != unit || is_of_step(&o.key, &key));
                    let (stale, keep): (Vec<_>, Vec<_>) = self.export_waiters.drain(..).partition(|(u, k, _)| *u == unit && *k != key);
                    self.export_waiters = keep;
                    for (_, _, stale_r) in stale {
                        let _ = stale_r.send(AdminReply::Exported(Err("export superseded".into())));
                    }
                    let awaiting_upload = !self.held_exports.get(&unit).is_some_and(|o| is_of_step(&o.key, &key));
                    if let Admin::Export { epoch, .. } | Admin::ExportLive { epoch, .. } = admin {
                        let frozen = !matches!(admin, Admin::ExportLive { base: None, .. });
                        self.export_steps.insert(unit, ExportStep { name: key.clone(), epoch: *epoch, frozen, awaiting_upload });
                    }
                    self.export_waiters.push((unit, key, r));
                }
            },
        }
        vec![]
    }

    /// The move of `unit` at `epoch` is over: its exports answer nobody any
    /// more (the engine refuses a late repeat of a step). A late repeat of an
    /// earlier move's end leaves those of the move under way.
    fn move_ended(&mut self, unit: (GroupId, MoveUnit), epoch: u64) {
        if self.export_steps.get(&unit).is_none_or(|step| step.epoch <= epoch) {
            self.forget_exports(|u| *u == unit);
        }
    }

    /// The moves of a group go on at its leader, which exports anew: what is
    /// kept for groups this engine does not lead goes, unless a mover still
    /// waits for the upload.
    fn exports_led(&mut self, list: &[GroupStatus]) {
        if self.export_steps.is_empty() && self.export_waits.is_empty() {
            return;
        }
        let led: BTreeSet<GroupId> = list.iter().filter(|s| s.role == Role::Leader).map(|s| s.group).collect();
        let waited: BTreeSet<(GroupId, MoveUnit)> = self.export_waiters.iter().map(|(u, _, _)| *u).collect();
        self.forget_exports(|u| !led.contains(&u.0) && !waited.contains(u));
    }

    fn forget_exports(&mut self, over: impl Fn(&(GroupId, MoveUnit)) -> bool) {
        self.export_steps.retain(|u, _| !over(u));
        self.exports.retain(|u, _| !over(u));
        self.held_exports.retain(|u, _| !over(u));
        self.export_waits.retain(|u, _| !over(u));
        let (gone, keep): (Vec<_>, Vec<_>) = self.export_waiters.drain(..).partition(|(u, _, _)| over(u));
        self.export_waiters = keep;
        for (_, _, r) in gone {
            let _ = r.send(AdminReply::Exported(Err("move ended".into())));
        }
    }

    /// A home warm upload of `group` ended: exports waiting only for it go out.
    fn home_warm_done(&mut self, group: GroupId, index: LogIndex) {
        self.home_warm.remove(&(group, index));
        for (_, waits) in self.export_waits.range_mut((group, MoveUnit::VShard(plinth_core::VShardId(0)))..).take_while(|((g, _), _)| *g == group) {
            waits.remove(&index);
        }
        self.release_exports(group);
    }

    /// Hand out `group`'s held exports that wait for no warm upload.
    fn release_exports(&mut self, group: GroupId) {
        let ready: Vec<(GroupId, MoveUnit)> = self
            .held_exports
            .keys()
            .filter(|(g, _)| *g == group)
            .filter(|u| self.export_waits.get(*u).is_none_or(BTreeSet::is_empty))
            .copied()
            .collect();
        for unit in ready {
            let Some(o) = self.held_exports.remove(&unit) else { continue };
            self.export_waits.remove(&unit);
            self.exports.insert(unit, o.clone());
            self.wake_export_waiters(unit, &o);
        }
    }

    fn wake_export_waiters(&mut self, unit: (GroupId, MoveUnit), o: &ObjectRef) {
        let (ready, rest): (Vec<_>, Vec<_>) = self.export_waiters.drain(..).partition(|(u, k, _)| *u == unit && is_of_step(&o.key, k));
        self.export_waiters = rest;
        for (_, _, r) in ready {
            let _ = r.send(AdminReply::Exported(Ok(o.clone())));
        }
    }

    /// Uploads waiting or running.
    pub fn uploads_in_flight(&self) -> usize {
        self.uploads_in_flight.iter().sum()
    }
}

/// Whether the export at `key` was made for the step named `step`
/// (`Core::upload_key`).
fn is_of_step(key: &str, step: &str) -> bool {
    key.strip_prefix(step).is_some_and(|contents| contents.starts_with('-'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::cmd::{PagesFreed, RunFile};
    use plinth_core::control::Role;
    use plinth_core::VShardId;

    fn core() -> Core {
        let mut c = Core::new(vec![DcId(1), DcId(2)], 10);
        c.handle(CoreEvent::EngineUp);
        c
    }

    fn call(c: &mut Core, req: AdminRequest) -> (Vec<Action>, oneshot::Receiver<AdminReply>) {
        let (tx, rx) = oneshot::channel();
        (c.handle(CoreEvent::Admin((req, tx))), rx)
    }

    const V: MoveUnit = MoveUnit::VShard(VShardId(4));
    const EXPORT: Admin = Admin::Export { group: GroupId(1), unit: V, epoch: 3 };

    /// A restored base is stored by one job: a repeat while it runs waits for
    /// it, and every caller gets its result; another restore runs its own.
    #[test]
    fn restore_base_runs_one_job_and_answers_every_caller() {
        let mut c = core();
        let req = AdminRequest::RestoreBase { from: GroupId(1), to: GroupId(3), replaces: None };
        let (a, mut first) = call(&mut c, req.clone());
        assert_eq!(a, vec![Action::RestoreBase { from: GroupId(1), to: GroupId(3), replaces: None }]);
        let (a, mut second) = call(&mut c, req);
        assert!(a.is_empty(), "the running job serves the repeat");
        let (a, mut other) = call(&mut c, AdminRequest::RestoreBase { from: GroupId(2), to: GroupId(4), replaces: None });
        assert_eq!(a.len(), 1);
        c.handle(CoreEvent::RestoreBaseDone { from: GroupId(1), to: GroupId(3), result: Ok((LogIndex(40), 4)) });
        assert_eq!(first.try_recv(), Ok(AdminReply::Restored(Ok((LogIndex(40), 4)))));
        assert_eq!(second.try_recv(), Ok(AdminReply::Restored(Ok((LogIndex(40), 4)))));
        assert!(other.try_recv().is_err(), "still running");
        c.handle(CoreEvent::RestoreBaseDone { from: GroupId(2), to: GroupId(4), result: Err("no snapshot".into()) });
        assert_eq!(other.try_recv(), Ok(AdminReply::Restored(Err("no snapshot".into()))));
    }

    /// The store is slow: whoever asked for a base gave up, asks for that of
    /// another group, and then for the first again. The first job still runs.
    #[test]
    fn a_base_nobody_waits_for_is_not_made_twice() {
        let mut c = core();
        let ask = |from| AdminRequest::RestoreBase { from: GroupId(from), to: GroupId(from + 2), replaces: None };
        for from in [1, 2] {
            assert_eq!(call(&mut c, ask(from)).0.len(), 1);
        }
        let (a, mut first) = call(&mut c, ask(1));
        assert_eq!(a, vec![], "it runs");
        c.handle(CoreEvent::RestoreBaseDone { from: GroupId(1), to: GroupId(3), result: Ok((LogIndex(40), 4)) });
        assert_eq!(first.try_recv(), Ok(AdminReply::Restored(Ok((LogIndex(40), 4)))));
        assert_eq!(call(&mut c, ask(1)).0.len(), 1, "a new one");
    }

    /// Everyone who asked from the same id gets the answer.
    #[test]
    fn a_free_group_id_answers_who_asked() {
        let mut c = core();
        let ask = |id| FreeId { from: GroupId(id), restored: false };
        let (a, mut first) = call(&mut c, AdminRequest::FreeGroup(ask(3)));
        assert_eq!(a, vec![Action::FreeGroup(ask(3))]);
        let (_, mut second) = call(&mut c, AdminRequest::FreeGroup(ask(3)));
        let (_, mut other) = call(&mut c, AdminRequest::FreeGroup(ask(4)));
        c.handle(CoreEvent::FreeGroupFound(ask(3), Ok(GroupId(7))));
        assert_eq!(first.try_recv(), Ok(AdminReply::Free(Ok(GroupId(7)))));
        assert_eq!(second.try_recv(), Ok(AdminReply::Free(Ok(GroupId(7)))));
        assert!(other.try_recv().is_err());
        c.handle(CoreEvent::FreeGroupFound(ask(3), Ok(GroupId(7))));
        c.handle(CoreEvent::FreeGroupFound(ask(4), Err("no store".into())));
        assert_eq!(other.try_recv(), Ok(AdminReply::Free(Err("no store".into()))));
    }

    #[test]
    fn upload_makes_one_job_per_store_and_verifies_per_dc() {
        let mut c = core();
        let obj = Uploaded::Warm { index: LogIndex(9) };
        let a = c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: GroupId(281474976710658),
            object: obj.clone(),
            path: "warm/281474976710658/00000000000000000009.seg".into(),
            sum: Some((5, 6)),
        }));
        assert_eq!(a.len(), 2);
        let Action::Upload(job) = &a[1] else { panic!("{a:?}") };
        assert_eq!(job.key, "1/281474976710658/warm/00000000000000000009");
        assert_eq!(job.store, 1);
        assert_eq!(c.uploads_in_flight(), 2);
        let done = c.handle(CoreEvent::UploadDone { job: job.clone(), result: Ok((5, 6)) });
        assert_eq!(done, vec![Action::ToEngine(ToEngine::Verified { group: GroupId(281474976710658), object: obj, dc: DcId(2) })]);
        // Per-store slots: the other store's job is the one that fails.
        let Action::Upload(home) = &a[0] else { panic!("{a:?}") };
        assert_eq!(home.store, 0);
        let failed = c.handle(CoreEvent::UploadDone { job: home.clone(), result: Err("x".into()) });
        // Its file is checked, and another member may have it whole.
        assert!(matches!(failed.as_slice(), [Action::Log(_), Action::Heal { path }, Action::AskMembers(_)] if *path == home.path), "{failed:?}");
        assert_eq!(c.uploads_in_flight(), 0);
    }

    #[test]
    fn unsafe_paths_and_full_queue_are_refused() {
        let mut c = core();
        let up = |i: u64, path: &str| FromEngine::Upload {
            group: GroupId(1),
            object: Uploaded::Snapshot { index: LogIndex(i) },
            path: path.into(),
            sum: Some((1, 1)),
        };
        assert!(matches!(c.handle(CoreEvent::Engine(up(1, "../x"))).as_slice(), [Action::Log(_)]));
        for i in 1..=5 {
            assert_eq!(c.handle(CoreEvent::Engine(up(i, "snap/1/a.snap"))).len(), 2);
        }
        assert!(matches!(c.handle(CoreEvent::Engine(up(6, "snap/1/a.snap"))).as_slice(), [Action::Log(_)]));
    }

    #[test]
    fn an_upload_or_fetch_sent_again_while_in_flight_is_not_queued_twice() {
        // The engine sends an unanswered upload or fetch again on a timer.
        let mut c = core();
        let up = FromEngine::Upload { group: GroupId(1), object: Uploaded::Warm { index: LogIndex(4) }, path: "warm/1/4.seg".into(), sum: Some((1, 1)) };
        let a = c.handle(CoreEvent::Engine(up.clone()));
        assert_eq!(a.iter().filter(|x| matches!(x, Action::Upload(_))).count(), 2);
        assert!(c.handle(CoreEvent::Engine(up.clone())).is_empty(), "both stores' jobs still run");
        assert_eq!(c.uploads_in_flight(), 2);
        // The home job ended: sent again, it goes to that store only.
        let Action::Upload(home) = &a[0] else { panic!("{a:?}") };
        c.handle(CoreEvent::UploadDone { job: home.clone(), result: Err("x".into()) });
        let again = c.handle(CoreEvent::Engine(up));
        assert!(matches!(again.as_slice(), [Action::Upload(j)] if j.store == 0), "{again:?}");
        // An export sent again while its home job runs keeps the segments
        // it waited for when first queued.
        let export = FromEngine::Upload { group: GroupId(1), object: Uploaded::Export { unit: V }, path: "move/v.exp".into(), sum: Some((1, 1)) };
        c.handle(CoreEvent::Engine(export.clone()));
        let waits = c.export_waits.clone();
        assert_eq!(waits.get(&(GroupId(1), V)).map(|w| w.len()), Some(1), "waits for segment 4: {waits:?}");
        // Another segment starts uploading: an export queued now would
        // wait for it, the one already queued does not.
        c.handle(CoreEvent::Engine(FromEngine::Upload { group: GroupId(1), object: Uploaded::Warm { index: LogIndex(9) }, path: "warm/1/9.seg".into(), sum: Some((1, 1)) }));
        assert!(c.handle(CoreEvent::Engine(export)).is_empty(), "both export jobs still run");
        assert_eq!(c.export_waits, waits, "a duplicate does not recompute the wait");
        // A fetch asked again while it runs is not run twice; once it
        // ended, or the engine went away, it runs again.
        let f = FromEngine::Fetch { request: 7, group: GroupId(1), object: Uploaded::Warm { index: LogIndex(4) }, key: None };
        assert!(matches!(c.handle(CoreEvent::Engine(f.clone())).as_slice(), [Action::Fetch(_)]));
        assert!(c.handle(CoreEvent::Engine(f.clone())).is_empty());
        c.handle(CoreEvent::FetchDone { request: 7, result: Err(FetchFailed::Failed("no".into())) });
        assert!(matches!(c.handle(CoreEvent::Engine(f.clone())).as_slice(), [Action::Fetch(_)]));
        c.handle(CoreEvent::EngineDown);
        assert!(matches!(c.handle(CoreEvent::Engine(f)).as_slice(), [Action::Fetch(_)]));
    }

    #[test]
    fn a_stuck_store_never_refuses_the_other_stores_uploads() {
        // The backup store stops answering; its queue fills up, the
        // home store's uploads go on.
        let mut c = core();
        let up = |i: u64| FromEngine::Upload {
            group: GroupId(1),
            object: Uploaded::Warm { index: LogIndex(i) },
            path: format!("warm/1/{i:020}.seg"),
            sum: Some((1, 1)),
        };
        for i in 1..=20 {
            let a = c.handle(CoreEvent::Engine(up(i)));
            let home = a.iter().find_map(|x| match x {
                Action::Upload(j) if j.store == 0 => Some(j.clone()),
                _ => None,
            });
            let home = home.unwrap_or_else(|| panic!("upload {i}: no home job: {a:?}"));
            // Home answers at once; the backup never does.
            assert_eq!(c.handle(CoreEvent::UploadDone { job: home, result: Ok((1, 1)) }).len(), 1);
            let backup = a.iter().any(|x| matches!(x, Action::Upload(j) if j.store == 1));
            assert_eq!(backup, i <= 5, "upload {i}: the backup's share is 5: {a:?}");
            assert_eq!(a.iter().any(|x| matches!(x, Action::Log(_))), i > 5);
        }
        assert_eq!(c.uploads_in_flight(), 5);
    }

    #[test]
    fn verified_home_snapshot_triggers_one_merge() {
        let mut c = core();
        let job = UploadJob {
            group: GroupId(3),
            what: UploadWhat::Engine(Uploaded::Snapshot { index: LogIndex(8) }),
            path: "snap/3/x.snap".into(),
            expect: Some((1, 1)),
            key: "k".into(),
            store: 0,
            of_move: false,
        };
        let a = c.handle(CoreEvent::UploadDone { job: job.clone(), result: Ok((1, 1)) });
        assert!(a.contains(&Action::Merge(GroupId(3), LogIndex(8))));
        let b = c.handle(CoreEvent::UploadDone { job, result: Ok((1, 1)) });
        assert!(!b.iter().any(|x| matches!(x, Action::Merge(..))), "already merging");
        assert!(c.handle(CoreEvent::MergeDone { group: GroupId(3), result: Ok(None) }).is_empty());
    }

    #[test]
    fn merged_base_is_uploaded_and_cleaned_after_all_stores() {
        let mut c = core();
        let a = c.handle(CoreEvent::MergeDone { group: GroupId(281474976710659), result: Ok(Some(LogIndex(20))) });
        assert_eq!(a.len(), 3, "the new file's notice and two uploads");
        let jobs: Vec<UploadJob> = a
            .into_iter()
            .skip(1)
            .map(|x| match x {
                Action::Upload(j) => j,
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(jobs[0].key, "1/281474976710659/base/00000000000000000020");
        assert_eq!(jobs[0].path, "snap/281474976710659/00000000000000000020.base");
        assert!(c.handle(CoreEvent::UploadDone { job: jobs[0].clone(), result: Ok((1, 1)) }).is_empty());
        assert_eq!(
            c.handle(CoreEvent::UploadDone { job: jobs[1].clone(), result: Ok((1, 1)) }),
            vec![Action::Cleanup { group: GroupId(281474976710659), base: LogIndex(20) }]
        );
        let e = c.handle(CoreEvent::MergeDone { group: GroupId(281474976710659), result: Err("bad".into()) });
        assert!(matches!(e.as_slice(), [Action::Log(_)]));
    }

    #[test]
    fn a_segment_lookup_lists_the_groups_warm_prefix() {
        let mut c = core();
        let a = c.handle(CoreEvent::Engine(FromEngine::NextSegment { request: 4, group: GroupId(2), after: LogIndex(9), read: LogIndex(8), below: Some(LogIndex(20)) }));
        let prefix = object_prefix(GroupId(2), Kind::Warm);
        assert_eq!(a, vec![Action::NextSegment { request: 4, group: GroupId(2), prefix, after: LogIndex(9), read: LogIndex(8), below: Some(LogIndex(20)) }]);
        let a = c.handle(CoreEvent::Engine(FromEngine::Discover { dc: DcId(9), fresh: true }));
        assert_eq!(a, vec![Action::Discover { dc: DcId(9), fresh: true }]);
    }

    #[test]
    fn snapshot_fetches_ask_for_a_base() {
        let mut c = core();
        let a = c.handle(CoreEvent::Engine(FromEngine::Fetch { request: 7, group: GroupId(1), object: Uploaded::Snapshot { index: LogIndex(3) }, key: None }));
        let [Action::Fetch(f)] = a.as_slice() else { panic!("{a:?}") };
        assert_eq!((f.keys.len(), f.base), (0, Some((GroupId(1), LogIndex(3)))), "a base, never a delta");
        let a = c.handle(CoreEvent::Engine(FromEngine::Fetch { request: 8, group: GroupId(1), object: Uploaded::Export { unit: V }, key: None }));
        let [Action::Fetch(f)] = a.as_slice() else { panic!() };
        assert!(f.keys.is_empty(), "an export nobody named: none is guessed");
        let done = c.handle(CoreEvent::FetchDone { request: 8, result: Err(FetchFailed::Failed("no".into())) });
        assert_eq!(done, vec![Action::ToEngine(ToEngine::Fetched { request: 8, result: Err("no".into()), covers: None })]);
        let base = c.handle(CoreEvent::FetchDone { request: 7, result: Ok(("fetch/7".into(), Some(LogIndex(9)))) });
        assert_eq!(base, vec![Action::ToEngine(ToEngine::Fetched { request: 7, result: Ok("fetch/7".into()), covers: Some(LogIndex(9)) })]);
    }

    #[test]
    fn engine_named_key_is_fetched_directly() {
        let mut c = core();
        let key = Some(ObjectRef { key: "move/v4/9".into(), len: 1, crc: 2 });
        let a = c.handle(CoreEvent::Engine(FromEngine::Fetch { request: 3, group: GroupId(2), object: Uploaded::Export { unit: V }, key }));
        let [Action::Fetch(f)] = a.as_slice() else { panic!("{a:?}") };
        assert_eq!(f.keys, vec!["move/v4/9".to_string()]);
        assert_eq!(f.expect, None, "only a block file's name states its length and CRC");
        // A block file (a read's S3 fallback): checked against its name.
        let blk = "runs/1/00000000000000000040-0000002a-9.blk";
        let key = Some(ObjectRef { key: blk.into(), len: 9, crc: 42 });
        let a = c.handle(CoreEvent::Engine(FromEngine::Fetch { request: 4, group: GroupId(1), object: Uploaded::Warm { index: LogIndex(1) }, key }));
        let [Action::Fetch(f)] = a.as_slice() else { panic!("{a:?}") };
        assert_eq!((f.keys.clone(), f.expect), (vec![blk.to_string()], Some((9, 42))));
    }

    #[test]
    fn admin_is_forwarded_and_answered() {
        let mut c = core();
        let admin = Admin::Freeze { group: GroupId(1), unit: V, epoch: 1 };
        let (a, mut rx) = call(&mut c, AdminRequest::Engine(admin.clone()));
        assert_eq!(a, vec![Action::ToEngine(ToEngine::Admin(admin.clone()))]);
        assert!(rx.try_recv().is_err());
        c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin: admin.clone(), result: Err(AdminError::Refused("not leader".into())) }));
        assert_eq!(rx.try_recv(), Ok(AdminReply::Done(Err("not leader".into()))));
        let (_, mut rx) = call(&mut c, AdminRequest::Engine(admin.clone()));
        c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin: admin.clone(), result: Err(AdminError::Unknown("leadership lost".into())) }));
        assert_eq!(rx.try_recv(), Ok(AdminReply::Done(Err("outcome not known (it may still apply): leadership lost".into()))));
        // An answer nobody waits for is ignored.
        assert!(c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin, result: Ok(()) })).is_empty());
    }

    #[test]
    fn admin_without_engine_fails_at_once() {
        let mut c = Core::new(vec![DcId(1)], 10);
        let (a, mut rx) = call(&mut c, AdminRequest::Engine(Admin::JoinGroup { group: GroupId(1) }));
        assert!(a.is_empty());
        assert_eq!(rx.try_recv(), Ok(AdminReply::Done(Err("engine not connected".into()))));
        let (_, mut rx) = call(&mut c, AdminRequest::Export { step: EXPORT, key: "k".into() });
        assert!(matches!(rx.try_recv(), Ok(AdminReply::Exported(Err(_)))));
    }

    #[test]
    fn engine_down_fails_everything_pending() {
        let mut c = core();
        let (_, mut a) = call(&mut c, AdminRequest::Engine(Admin::JoinGroup { group: GroupId(1) }));
        let (_, mut b) = call(&mut c, AdminRequest::Export { step: EXPORT, key: "k".into() });
        c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin: EXPORT, result: Ok(()) }));
        c.handle(CoreEvent::EngineDown);
        assert!(matches!(a.try_recv(), Ok(AdminReply::Done(Err(_)))));
        assert!(matches!(b.try_recv(), Ok(AdminReply::Exported(Err(_)))));
    }

    fn export_upload_done(c: &mut Core, key: &str) -> Vec<Action> {
        let job = UploadJob {
            group: GroupId(1),
            what: UploadWhat::Engine(Uploaded::Export { unit: V }),
            path: "move/v4.exp".into(),
            expect: Some((10, 11)),
            key: format!("{key}-10-11"),
            store: 0,
            of_move: false,
        };
        c.handle(CoreEvent::UploadDone { job, result: Ok((10, 11)) })
    }

    #[test]
    fn an_export_is_answered_once_it_is_stored() {
        let mut c = core();
        let (a, mut rx) = call(&mut c, AdminRequest::Export { step: EXPORT, key: "move/v4/3".into() });
        assert_eq!(a, vec![Action::ToEngine(ToEngine::Admin(EXPORT))]);
        c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin: EXPORT, result: Ok(()) }));
        let up = c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: GroupId(1),
            object: Uploaded::Export { unit: V },
            path: "move/v4.exp".into(),
            sum: Some((10, 11)),
        }));
        let Action::Upload(j) = &up[0] else { panic!() };
        assert_eq!(j.key, "move/v4/3-10-11");
        assert!(rx.try_recv().is_err());
        export_upload_done(&mut c, "move/v4/3");
        assert_eq!(rx.try_recv(), Ok(AdminReply::Exported(Ok(ObjectRef { key: "move/v4/3-10-11".into(), len: 10, crc: 11 }))));
        // Asking again for the same key answers from memory.
        let (a, mut rx) = call(&mut c, AdminRequest::Export { step: EXPORT, key: "move/v4/3".into() });
        assert!(a.is_empty());
        assert!(matches!(rx.try_recv(), Ok(AdminReply::Exported(Ok(_)))));

        // A repeat of the step while its object is uploading: that one
        // answers both.
        let mut c = core();
        let mut first = export_announced(&mut c, "move/v4/5");
        let (_, mut rx) = call(&mut c, AdminRequest::Export { step: EXPORT, key: "move/v4/5".into() });
        export_upload_done(&mut c, "move/v4/5");
        assert!(matches!(first.try_recv(), Ok(AdminReply::Exported(Ok(_)))));
        c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin: EXPORT, result: Ok(()) }));
        assert!(matches!(rx.try_recv(), Ok(AdminReply::Exported(Ok(_)))));
    }

    #[test]
    fn a_late_upload_of_an_earlier_move_does_not_answer_the_next_one() {
        // The store was slow: the first move gave up while its export was
        // uploading, and its key took writes again. The next move freezes
        // the key again and asks under its own name; what the first upload
        // left behind is without those writes.
        let mut c = core();
        let _gave_up = export_announced(&mut c, "move/v4/3");
        let mut next = export_announced(&mut c, "move/v4/4");
        export_upload_done(&mut c, "move/v4/3");
        assert_eq!(next.try_recv(), Err(oneshot::error::TryRecvError::Empty), "the next move got the first one's export");
        export_upload_done(&mut c, "move/v4/4");
        assert_eq!(next.try_recv(), Ok(AdminReply::Exported(Ok(ObjectRef { key: "move/v4/4-10-11".into(), len: 10, crc: 11 }))));
    }

    /// A key's home move was given up while its export was uploading, and the
    /// key took writes again. The next move freezes it and asks under its own
    /// name: it gets its own export, never the first one's, which lacks those
    /// writes. The first one's upload ends before the next move asks, before
    /// the engine wrote the next file, or after that; or the engine sends the
    /// first file again before the new one replaced it.
    #[test]
    fn a_move_never_gets_an_earlier_moves_export() {
        const G: GroupId = GroupId(1);
        const U: MoveUnit = MoveUnit::Key(plinth_core::Key::new(0, 5));
        let step = |epoch| Admin::Export { group: G, unit: U, epoch };
        let ask = |c: &mut Core, epoch: u64| call(c, AdminRequest::Export { step: step(epoch), key: format!("move/u5/{epoch}") }).1;
        let written = |c: &mut Core, epoch: u64| c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin: step(epoch), result: Ok(()) }));
        // The home store's job for a file of `len` bytes, if one starts.
        let upload = |c: &mut Core, len: u64| {
            let a = c.handle(CoreEvent::Engine(FromEngine::Upload { group: G, object: Uploaded::Export { unit: U }, path: "move/kind0-5.exp".into(), sum: Some((len, 1)) }));
            a.into_iter().find_map(|a| if let Action::Upload(j) = a { (j.store == 0).then_some(j) } else { None })
        };
        let stored = |c: &mut Core, job: UploadJob| {
            let result = Ok(job.expect.expect("the engine's length and CRC"));
            c.handle(CoreEvent::UploadDone { job, result });
        };
        for (ends, sent_again) in [("before the ask", false), ("before the write", false), ("after the write", false), ("after the write", true)] {
            let mut c = core();
            drop(ask(&mut c, 3));
            written(&mut c, 3);
            let mut first = upload(&mut c, 10);
            assert!(first.is_some(), "a job");
            let mut first_ends = |c: &mut Core, now: &str| {
                if let Some(job) = first.take_if(|_| now == ends) {
                    stored(c, job);
                }
            };
            first_ends(&mut c, "before the ask");
            let mut next = ask(&mut c, 4);
            let mut waits = |at: &str| assert_eq!(next.try_recv(), Err(oneshot::error::TryRecvError::Empty), "{at}; the first ends {ends}, sent again: {sent_again}");
            waits("asked");
            if sent_again {
                if let Some(job) = upload(&mut c, 10) {
                    stored(&mut c, job);
                }
            }
            first_ends(&mut c, "before the write");
            waits("before the write");
            written(&mut c, 4);
            waits("written");
            first_ends(&mut c, "after the write");
            waits("the first one's upload ended");
            let own = upload(&mut c, 20).expect("a job");
            stored(&mut c, own);
            assert_eq!(next.try_recv(), Ok(AdminReply::Exported(Ok(ObjectRef { key: "move/u5/4-20-1".into(), len: 20, crc: 1 }))));
        }
    }

    /// Group 1's warm segment `i` announced: its two upload jobs (home first).
    fn warm_jobs(c: &mut Core, i: u64) -> (UploadJob, UploadJob) {
        let a = c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: GroupId(1),
            object: Uploaded::Warm { index: LogIndex(i) },
            path: format!("warm/1/{i:020}.seg"),
            sum: Some((1, 1)),
        }));
        let [Action::Upload(home), Action::Upload(backup)] = a.as_slice() else { panic!("{a:?}") };
        (home.clone(), backup.clone())
    }

    /// An export of `V` asked for, done and announced by the engine.
    fn export_announced(c: &mut Core, key: &str) -> oneshot::Receiver<AdminReply> {
        let (_, rx) = call(c, AdminRequest::Export { step: EXPORT, key: key.into() });
        c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin: EXPORT, result: Ok(()) }));
        c.handle(CoreEvent::Engine(FromEngine::Upload { group: GroupId(1), object: Uploaded::Export { unit: V }, path: "move/v4.exp".into(), sum: Some((10, 11)) }));
        rx
    }

    #[test]
    fn an_export_is_handed_out_only_after_the_earlier_warm_uploads() {
        // A mover copies the segments the export's keys read from
        // the home store: the export waits for the warm uploads before it.
        let mut c = core();
        let (home7, backup7) = warm_jobs(&mut c, 7);
        let mut rx = export_announced(&mut c, "move/v4/3");
        // A later segment does not hold it.
        let (home9, _) = warm_jobs(&mut c, 9);
        export_upload_done(&mut c, "move/v4/3");
        assert!(rx.try_recv().is_err(), "segment 7 is not in the home store yet");
        // Only the home store counts.
        c.handle(CoreEvent::UploadDone { job: backup7, result: Ok((1, 1)) });
        assert!(rx.try_recv().is_err());
        c.handle(CoreEvent::UploadDone { job: home7, result: Ok((1, 1)) });
        assert_eq!(rx.try_recv(), Ok(AdminReply::Exported(Ok(ObjectRef { key: "move/v4/3-10-11".into(), len: 10, crc: 11 }))));
        // Asking again answers from memory; segment 9 is still uploading.
        let (a, mut rx) = call(&mut c, AdminRequest::Export { step: EXPORT, key: "move/v4/3".into() });
        assert!(a.is_empty());
        assert!(matches!(rx.try_recv(), Ok(AdminReply::Exported(Ok(_)))));
        c.handle(CoreEvent::UploadDone { job: home9, result: Ok((1, 1)) });
    }

    #[test]
    fn a_failed_warm_upload_releases_the_export() {
        // The mover then finds the segment missing and aborts the move.
        let mut c = core();
        let (home7, _) = warm_jobs(&mut c, 7);
        let mut rx = export_announced(&mut c, "move/v4/3");
        export_upload_done(&mut c, "move/v4/3");
        assert!(rx.try_recv().is_err());
        c.handle(CoreEvent::UploadDone { job: home7, result: Err("gone".into()) });
        assert!(matches!(rx.try_recv(), Ok(AdminReply::Exported(Ok(_)))));
    }

    /// The changes of a frozen vshard waited in one queue with the snapshots of
    /// all groups and the merged bases, and nobody served it meanwhile.
    #[test]
    fn what_a_frozen_unit_waits_for_does_not_queue_with_the_other_uploads() {
        const G: GroupId = GroupId(1);
        let mut c = core();
        // Whether it may take a slot kept for moves.
        let upload = |c: &mut Core, group, object| -> bool {
            let path = match &object {
                Uploaded::Warm { index } => local_path(group, Kind::Warm, *index),
                _ => "move/v4.exp".to_string(),
            };
            let out = c.handle(CoreEvent::Engine(FromEngine::Upload { group, object, path, sum: Some((10, 11)) }));
            let own: Vec<bool> = out.iter().filter_map(|a| if let Action::Upload(j) = a { Some(j.of_move) } else { None }).collect();
            assert!(own.len() == 2 && own[0] == own[1], "to both stores: {own:?}");
            for a in out {
                let Action::Upload(job) = a else { continue };
                c.handle(CoreEvent::UploadDone { job, result: Ok((10, 11)) });
            }
            own[0] && c.moving().contains(&group)
        };
        let warm = |i| Uploaded::Warm { index: LogIndex(i) };
        let done = |c: &mut Core, admin: Admin| c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin, result: Ok(()) }));
        assert!(!upload(&mut c, G, warm(1)));
        // The base: the vshard is still served, so it queues. A segment closed
        // from here on is one that the changes wait for.
        let base = Admin::ExportLive { group: G, unit: V, epoch: 4, base: None };
        let (_, _base) = call(&mut c, AdminRequest::Export { step: base.clone(), key: "move/v4/4b".into() });
        done(&mut c, base);
        assert!(!upload(&mut c, G, Uploaded::Export { unit: V }));
        assert!(upload(&mut c, G, warm(2)));
        assert!(!upload(&mut c, GroupId(2), warm(2)), "of another group");
        let freeze = Admin::Freeze { group: G, unit: V, epoch: 4 };
        let (_, _frozen) = call(&mut c, AdminRequest::Engine(freeze.clone()));
        done(&mut c, freeze);
        assert!(upload(&mut c, G, warm(3)));
        let changes = Admin::ExportLive { group: G, unit: V, epoch: 4, base: Some(ObjectRef { key: "move/v4/4b-10-11".into(), len: 10, crc: 11 }) };
        let (_, _changes) = call(&mut c, AdminRequest::Export { step: changes.clone(), key: "move/v4/4d".into() });
        done(&mut c, changes);
        assert!(upload(&mut c, G, Uploaded::Export { unit: V }));
        done(&mut c, Admin::Release { group: G, unit: V, home: DcId(1), epoch: 4 });
        assert!(!upload(&mut c, G, warm(4)), "over");
    }

    /// A group is one that a move takes from as long as one does, whatever
    /// becomes of the others: from the first export asked for until the unit is
    /// let go or served again, or the export is refused, or its mover gives up,
    /// or the engine ends or leads the group no longer.
    #[test]
    fn the_groups_that_moves_take_from() {
        const G: GroupId = GroupId(1);
        let unit = |i| MoveUnit::Key(Key::new(0, i));
        let step = |i| Admin::Export { group: G, unit: unit(i), epoch: 4 };
        let ask = |c: &mut Core, i| call(c, AdminRequest::Export { step: step(i), key: format!("move/u{i}/4") }).1;
        let done = |c: &mut Core, admin, result| c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin, result }));
        let (none, one) = (BTreeSet::new(), BTreeSet::from([G]));
        let mut c = core();
        // Two moves, and the freeze of the first comes again after its end.
        let _waiting = [ask(&mut c, 1), ask(&mut c, 2)];
        assert_eq!(c.moving(), one);
        done(&mut c, step(1), Ok(()));
        done(&mut c, step(2), Ok(()));
        done(&mut c, Admin::Release { group: G, unit: unit(1), home: DcId(2), epoch: 4 }, Ok(()));
        call(&mut c, AdminRequest::Engine(Admin::Freeze { group: G, unit: unit(1), epoch: 4 }));
        assert_eq!(c.moving(), one, "the second goes on");
        done(&mut c, Admin::Unfreeze { group: G, unit: unit(2), epoch: 4 }, Ok(()));
        assert_eq!(c.moving(), none);
        // Refused, and given up before the engine answered.
        let refused = ask(&mut c, 3);
        done(&mut c, step(3), Err(AdminError::Refused("only a frozen key is exported".into())));
        assert_eq!(c.moving(), none);
        drop((refused, ask(&mut c, 4)));
        c.handle(CoreEvent::Tick);
        assert_eq!(c.moving(), none);
        // Its mover ends the move while the engine still writes the export.
        drop(ask(&mut c, 4));
        done(&mut c, Admin::Unfreeze { group: G, unit: unit(4), epoch: 4 }, Ok(()));
        done(&mut c, step(4), Ok(()));
        assert_eq!(c.moving(), none, "a step that ends after its move");
        // The engine ends, and another one leads the group.
        let _waiting = [ask(&mut c, 5), ask(&mut c, 6)];
        done(&mut c, step(5), Ok(()));
        c.handle(CoreEvent::EngineDown);
        c.handle(CoreEvent::EngineUp);
        assert_eq!(c.moving(), one, "the first is exported, and the group may still be led here");
        c.handle(CoreEvent::Engine(FromEngine::Status(vec![keeper_status()])));
        assert_eq!(c.moving(), none);
    }

    /// Exports of many units, each stored and handed out: nothing of them is
    /// kept once their moves ended (either way), or their group is led
    /// elsewhere. Until then a repeat gets the same object, also after a late
    /// repeat of the end of an earlier move.
    #[test]
    fn the_exports_of_a_move_are_forgotten_when_it_ends() {
        const G: GroupId = GroupId(1);
        let unit = |i: u64| MoveUnit::Key(Key::new(0, i));
        let step = |i| Admin::Export { group: G, unit: unit(i), epoch: 4 };
        let ask = |c: &mut Core, i: u64| call(c, AdminRequest::Export { step: step(i), key: format!("move/u{i}/4") });
        let done = |c: &mut Core, admin: Admin, result| c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin, result }));
        let export = |c: &mut Core, i: u64| {
            let (_, mut rx) = ask(c, i);
            done(c, step(i), Ok(()));
            let up = c.handle(CoreEvent::Engine(FromEngine::Upload { group: G, object: Uploaded::Export { unit: unit(i) }, path: format!("move/{i}.exp"), sum: Some((10, 11)) }));
            for a in up {
                let Action::Upload(job) = a else { panic!("{a:?}") };
                c.handle(CoreEvent::UploadDone { job, result: Ok((10, 11)) });
            }
            assert!(matches!(rx.try_recv(), Ok(AdminReply::Exported(Ok(_)))));
        };
        let kept = |c: &Core| [c.export_steps.len().max(c.moving().len()), c.exports.len(), c.held_exports.len(), c.export_waits.len()];
        let release = |i, epoch| Admin::Release { group: G, unit: unit(i), home: DcId(2), epoch };
        let mut c = core();
        for i in 0..1_000 {
            export(&mut c, i);
            done(&mut c, release(i, 3), Ok(()));
            done(&mut c, release(i, 4), Err(AdminError::Refused("not frozen".into())));
            c.handle(CoreEvent::Engine(FromEngine::Status(vec![group_status(1, Role::Leader, 50, 10)])));
            let (a, mut rx) = ask(&mut c, i);
            assert!(a.is_empty() && matches!(rx.try_recv(), Ok(AdminReply::Exported(Ok(_)))), "its move goes on");
            done(&mut c, if i % 2 == 0 { release(i, 4) } else { Admin::Unfreeze { group: G, unit: unit(i), epoch: 4 } }, Ok(()));
            assert_eq!(kept(&c), [0; 4], "export {i}");
        }
        // Led elsewhere; one is still uploading for a mover that waits.
        export(&mut c, 1);
        let (_, mut rx) = ask(&mut c, 2);
        done(&mut c, step(2), Ok(()));
        let follows = |c: &mut Core| c.handle(CoreEvent::Engine(FromEngine::Status(vec![keeper_status()])));
        follows(&mut c);
        assert_eq!(kept(&c), [1, 0, 0, 0], "the mover's");
        rx.close();
        c.handle(CoreEvent::Tick);
        follows(&mut c);
        assert_eq!(kept(&c), [0; 4]);
    }

    /// A given-up move's export is stored while the engine still writes the
    /// next move's, and waits for a warm upload: it never answers the next
    /// move. The unit took writes between the two, which it lacks.
    #[test]
    fn a_held_export_of_an_earlier_move_answers_no_later_one() {
        let mut c = core();
        let (home7, _) = warm_jobs(&mut c, 7);
        // Move 1 gives up while its export (step 3) uploads.
        drop(export_announced(&mut c, "move/v4/3"));
        let step = Admin::Export { group: GroupId(1), unit: V, epoch: 5 };
        let (_, mut next) = call(&mut c, AdminRequest::Export { step: step.clone(), key: "move/v4/5".into() });
        export_upload_done(&mut c, "move/v4/3");
        c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin: step, result: Ok(()) }));
        c.handle(CoreEvent::UploadDone { job: home7, result: Ok((1, 1)) });
        assert_eq!(next.try_recv(), Err(oneshot::error::TryRecvError::Empty), "move 2 got move 1's export");
        // Its own is handed out.
        c.handle(CoreEvent::Engine(FromEngine::Upload { group: GroupId(1), object: Uploaded::Export { unit: V }, path: "move/v4.exp".into(), sum: Some((10, 11)) }));
        export_upload_done(&mut c, "move/v4/5");
        assert_eq!(next.try_recv(), Ok(AdminReply::Exported(Ok(ObjectRef { key: "move/v4/5-10-11".into(), len: 10, crc: 11 }))));
    }

    #[test]
    fn export_failure_is_reported() {
        let mut c = core();
        let (_, mut rx) = call(&mut c, AdminRequest::Export { step: EXPORT, key: "k".into() });
        c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin: EXPORT, result: Err(AdminError::Refused("not frozen".into())) }));
        assert_eq!(rx.try_recv(), Ok(AdminReply::Exported(Err("not frozen".into()))));
    }

    fn group_status(group: u64, role: Role, applied: u64, first_index: u64) -> GroupStatus {
        GroupStatus {
            group: GroupId(group),
            role,
            term: 1,
            commit: LogIndex(applied),
            applied: LogIndex(applied),
            first_index: LogIndex(first_index),
            learner_match: None,
            loading: false,
            load: 0,
            hot: vec![],
            keep_warm: vec![],
            warm_floor: None,
            snap_floor: None,
            snap_whole: None,
            dead_blocks: None,
            dead_goes_on: false,
            trim_stopped: false,
            tail_guard: false,
            tail_unguarded: 0,
            applies: false,
            replicas: 0,
            members: None,
            frozen: vec![],
            strays: vec![],
            state_bytes: 0,
        }
    }

    #[test]
    fn a_verified_side_part_prunes_the_old_ones_of_its_store() {
        let mut c = core();
        let obj = Uploaded::Side { index: LogIndex(9), time: plinth_core::LogTime(77) };
        let path = "snap/281474976710658/00000000000000000009.sec".to_string();
        let a = c.handle(CoreEvent::Engine(FromEngine::Upload { group: GroupId(281474976710658), object: obj.clone(), path, sum: Some((5, 6)) }));
        let Action::Upload(job) = &a[1] else { panic!("{a:?}") };
        assert_eq!(job.key, "1/281474976710658/sec/00000000000000000009-00000000000000000077");
        assert_eq!(crate::jobs::put_rule(&job.what), crate::jobs::PutRule::CreateOnly);
        let done = c.handle(CoreEvent::UploadDone { job: job.clone(), result: Ok((5, 6)) });
        assert_eq!(
            done,
            vec![
                Action::ToEngine(ToEngine::Verified { group: GroupId(281474976710658), object: obj, dc: DcId(2) }),
                Action::PruneStored { group: GroupId(281474976710658), store: 1, index: LogIndex(9), time: plinth_core::LogTime(77) },
            ]
        );
        // Another within the hour prunes nothing, one after it does.
        let mut prunes = |ms: u64, store: usize| {
            let what = UploadWhat::Engine(Uploaded::Side { index: LogIndex(10), time: plinth_core::LogTime(77 + ms) });
            let job = UploadJob { what, store, ..job.clone() };
            c.handle(CoreEvent::UploadDone { job, result: Ok((5, 6)) }).iter().any(|a| matches!(a, Action::PruneStored { .. }))
        };
        assert_eq!([(PRUNE_EVERY_MS - 1, 1), (PRUNE_EVERY_MS, 1), (PRUNE_EVERY_MS + 1, 1), (1, 0)].map(|(ms, store)| prunes(ms, store)), [false, true, false, true]);
        // A failed upload prunes nothing.
        let failed = c.handle(CoreEvent::UploadDone { job: job.clone(), result: Err("x".into()) });
        assert!(matches!(failed.as_slice(), [Action::Log(_), Action::Heal { path }, Action::AskMembers(_)] if *path == job.path), "{failed:?}");
    }

    #[test]
    fn a_side_part_fetch_asks_for_that_index() {
        let mut c = core();
        let object = Uploaded::Side { index: LogIndex(9), time: plinth_core::LogTime(0) };
        let a = c.handle(CoreEvent::Engine(FromEngine::Fetch { request: 3, group: GroupId(2), object, key: None }));
        let [Action::Fetch(job)] = a.as_slice() else { panic!("{a:?}") };
        assert_eq!((job.side, job.base, job.keys.len()), (Some((GroupId(2), LogIndex(9))), None, 0));
    }

    /// A move is over and the leader trimmed its log past the import. Another
    /// member may still have to replay it: nothing here deletes the export.
    #[test]
    fn a_moves_export_outlives_the_leaders_trim() {
        let mut c = core();
        let (group, unit) = (GroupId(2), V);
        let object = ObjectRef { key: "move/2/v4/6b".into(), len: 1, crc: 2 };
        for step in [Admin::Import { group, unit, object }, Admin::Activate { group, unit, epoch: 6 }] {
            call(&mut c, AdminRequest::Engine(step.clone()));
            c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin: step, result: Ok(()) }));
        }
        for (applied, first_index) in [(50, 10), (60, 51), (70, 70)] {
            let a = c.handle(CoreEvent::Engine(FromEngine::Status(vec![group_status(2, Role::Leader, applied, first_index)])));
            assert!(matches!(a.as_slice(), [Action::Statuses(_)]), "first index {first_index}: {a:?}");
        }
    }

    #[test]
    fn unrequested_export_gets_a_content_key() {
        let c = core();
        let k = c.upload_key(GroupId(1), &Uploaded::Export { unit: V }, (10, 11));
        assert_eq!(k, "move/1/v4/x-10-11");
    }

    /// A key frozen for a move that was undone is served again. While the move
    /// is recorded, the mover ends it.
    #[test]
    fn a_key_whose_move_was_undone_is_served_again() {
        let mut c = core();
        let (group, unit) = (GroupId(1), MoveUnit::Key(Key::new(0, 7)));
        let status = GroupStatus { role: Role::Leader, frozen: vec![(unit, 3)], ..keeper_status() };
        let out = c.handle(CoreEvent::Engine(FromEngine::Status(vec![status.clone()])));
        assert_eq!(out, vec![Action::FindMove { group: status.group, unit, epoch: 3 }, Action::Statuses(vec![status])]);
        let out = c.handle(CoreEvent::MoveFound { group, unit, epoch: 3, found: FrozenFor::Undone });
        assert_eq!(out.last(), Some(&Action::ToEngine(ToEngine::Admin(Admin::Unfreeze { group, unit, epoch: 3 }))));
        assert_eq!(c.handle(CoreEvent::MoveFound { group, unit, epoch: 3, found: FrozenFor::Move }), vec![]);
    }

    #[test]
    fn what_is_frozen_for_a_move_that_etcd_does_not_know_stays_so_with_an_alarm_a_minute() {
        let mut c = core();
        let (group, unit) = (GroupId(1), MoveUnit::Key(Key::new(0, 7)));
        let status = |frozen| CoreEvent::Engine(FromEngine::Status(vec![GroupStatus { role: Role::Leader, frozen, ..keeper_status() }]));
        let looked = |c: &mut Core| {
            c.handle(status(vec![(unit, 3)]));
            c.handle(CoreEvent::MoveFound { group, unit, epoch: 3, found: FrozenFor::Unknown })
        };
        assert_eq!(looked(&mut c), vec![], "that status may be from before the move's end");
        let out = looked(&mut c);
        assert!(matches!(&out[..], [Action::Log(l)] if l.starts_with("ALARM") && l.contains("in group 1") && l.contains("epoch 2")), "{out:?}");
        let told: usize = (0..120).map(|_| looked(&mut c).len()).sum();
        assert_eq!(told, 2, "once a minute");
        // It ended: a later one begins anew.
        c.handle(status(vec![]));
        assert_eq!(looked(&mut c), vec![]);
    }

    /// A key that became frozen only after `Core` already saw the group leading
    /// and loaded (or after `Core` forwarded `Admin::Freeze`) did not come from
    /// a restored snapshot: even if `MoveFound` reports `FrozenFor::Undone`,
    /// `Core` must refuse to send `Admin::Unfreeze` and treat it as an unknown
    /// move ("An older etcd").
    #[test]
    fn a_key_frozen_after_a_group_was_live_is_not_unfrozen_as_undone() {
        let mut c = core();
        let (group, unit) = (GroupId(1), MoveUnit::Key(Key::new(0, 7)));
        let live = |frozen| CoreEvent::Engine(FromEngine::Status(vec![GroupStatus { role: Role::Leader, frozen, ..keeper_status() }]));
        // Group 1 is already leading and serving with nothing frozen.
        c.handle(live(vec![]));
        // Later, a home move freezes `unit` at epoch 5.
        c.handle(live(vec![(unit, 5)]));
        let first = c.handle(CoreEvent::MoveFound { group, unit, epoch: 5, found: FrozenFor::Undone });
        assert!(!first.iter().any(|a| matches!(a, Action::ToEngine(ToEngine::Admin(Admin::Unfreeze { .. })))), "{first:?}");
        let second = c.handle(CoreEvent::MoveFound { group, unit, epoch: 5, found: FrozenFor::Undone });
        assert!(matches!(&second[..], [Action::Log(l)] if l.starts_with("ALARM") && l.contains("An older etcd")), "{second:?}");

        // Even before the first status, a freeze forwarded by this helper is
        // never treated as a restored snapshot's undone move.
        let mut c2 = core();
        let (tx, _rx) = oneshot::channel();
        let freeze = Admin::Freeze { group, unit, epoch: 6 };
        c2.handle(CoreEvent::Admin((AdminRequest::Engine(freeze), tx)));
        c2.handle(live(vec![(unit, 6)]));
        let out = c2.handle(CoreEvent::MoveFound { group, unit, epoch: 6, found: FrozenFor::Undone });
        assert!(!out.iter().any(|a| matches!(a, Action::ToEngine(ToEngine::Admin(Admin::Unfreeze { .. })))), "{out:?}");
    }

    #[test]
    fn newer_entries_of_the_engine_are_raised_in_etcd() {
        let newer = vec![(VShardId(1), GroupId(2), MapEpoch(4))];
        assert_eq!(core().handle(CoreEvent::Engine(FromEngine::NewerMap { entries: newer.clone() })), vec![Action::RaiseMap(newer)]);
    }

    fn keeper_status() -> GroupStatus {
        GroupStatus {
            group: GroupId(1),
            role: Role::Keeper,
            term: 1,
            commit: LogIndex(1),
            applied: LogIndex(0),
            first_index: LogIndex(1),
            learner_match: None,
            loading: false,
            load: 0,
            hot: vec![],
            keep_warm: vec![],
            warm_floor: None,
            snap_floor: None,
            snap_whole: None,
            dead_blocks: None,
            dead_goes_on: false,
            trim_stopped: false,
            tail_guard: false,
            tail_unguarded: 0,
            applies: false,
            replicas: 0,
            members: None,
            frozen: vec![],
            strays: vec![],
            state_bytes: 0,
        }
    }

    #[test]
    fn status_is_cached_and_published() {
        let mut c = core();
        let s = keeper_status();
        assert_eq!(c.handle(CoreEvent::Engine(FromEngine::Status(vec![s.clone()]))), vec![Action::Statuses(vec![s.clone()])]);
        let ask = |c: &mut Core| call(c, AdminRequest::Status).1.try_recv().unwrap();
        let none = AdminReply::Done(Err("the engine sends no status".into()));
        assert_eq!(ask(&mut c), AdminReply::Status(vec![s.clone()]));
        for _ in 1..STATUS_AGE_MAX {
            c.handle(CoreEvent::Tick);
        }
        assert_eq!(ask(&mut c), AdminReply::Status(vec![s.clone()]));
        c.handle(CoreEvent::Tick);
        assert_eq!(ask(&mut c), none, "it hangs");
        c.handle(CoreEvent::Engine(FromEngine::Status(vec![s.clone()])));
        assert_eq!(ask(&mut c), AdminReply::Status(vec![s.clone()]));
        c.handle(CoreEvent::EngineDown);
        c.handle(CoreEvent::EngineUp);
        assert_eq!(ask(&mut c), none, "what it said before it ended");
        assert_eq!(call(&mut core(), AdminRequest::Status).1.try_recv().unwrap(), none);
    }

    /// The next status of the engine is up to a second away.
    #[test]
    fn a_status_is_never_older_than_a_change_of_members_that_is_done() {
        let mut c = core();
        let members = |voters: &[u64], learners: &[u64]| Members { voters: voters.iter().map(|n| NodeId(*n)).collect(), learners: learners.iter().map(|n| NodeId(*n)).collect() };
        let status = GroupStatus { role: Role::Leader, members: Some(members(&[1, 2, 3], &[4])), ..keeper_status() };
        c.handle(CoreEvent::Engine(FromEngine::Status(vec![status.clone()])));
        let admin = Admin::ChangeMembers { group: status.group, voters: vec![NodeId(4), NodeId(1), NodeId(2)], learners: vec![] };
        let mut said = |result| {
            call(&mut c, AdminRequest::Engine(admin.clone()));
            c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin: admin.clone(), result }));
            match call(&mut c, AdminRequest::Status).1.try_recv() {
                Ok(AdminReply::Status(list)) => list[0].members.clone(),
                other => panic!("{other:?}"),
            }
        };
        assert_eq!(said(Err(AdminError::Refused("no".into()))), Some(members(&[1, 2, 3], &[4])));
        assert_eq!(said(Ok(())), Some(members(&[1, 2, 4], &[])));
    }

    #[test]
    fn a_leaders_last_dead_list_is_carried_until_the_next() {
        let mut c = core();
        let status = |g, role, term, dead: Option<Vec<String>>| GroupStatus {
            group: GroupId(g),
            role,
            term,
            commit: LogIndex(1),
            applied: LogIndex(1),
            first_index: LogIndex(1),
            learner_match: None,
            loading: false,
            load: 0,
            hot: vec![],
            keep_warm: vec![],
            warm_floor: Some(LogIndex(4)),
            snap_floor: None,
            snap_whole: None,
            dead_blocks: dead,
            dead_goes_on: false,
            trim_stopped: false,
            tail_guard: false,
            tail_unguarded: 0,
            applies: false,
            replicas: 0,
            members: None,
            frozen: vec![],
            strays: vec![],
            state_bytes: 0,
        };
        let list = Some(vec!["runs/1/a.blk".to_string()]);
        let published = |a: Vec<Action>| match a.as_slice() {
            [Action::Statuses(l)] => l.iter().map(|s| s.dead_blocks.clone()).collect::<Vec<_>>(),
            _ => panic!("{a:?}"),
        };
        let first = c.handle(CoreEvent::Engine(FromEngine::Status(vec![status(1, Role::Leader, 3, list.clone()), status(2, Role::Leader, 3, None)])));
        assert_eq!(published(first), vec![list.clone(), None]);
        // The statuses between lists carry the last one; an empty list is a list.
        let between = c.handle(CoreEvent::Engine(FromEngine::Status(vec![status(1, Role::Leader, 3, None)])));
        assert_eq!(published(between), vec![list.clone()]);
        let empty = c.handle(CoreEvent::Engine(FromEngine::Status(vec![status(1, Role::Leader, 3, Some(vec![]))])));
        assert_eq!(published(empty), vec![Some(vec![])]);
        let after = c.handle(CoreEvent::Engine(FromEngine::Status(vec![status(1, Role::Leader, 3, None)])));
        assert_eq!(published(after), vec![Some(vec![])]);
        // A long list comes in parts; the next list replaces all of them.
        let names = |n: &[&str]| Some(n.iter().map(|s| s.to_string()).collect::<Vec<_>>());
        let mut part = |files, dead_goes_on| {
            let st = GroupStatus { dead_goes_on, ..status(1, Role::Leader, 3, files) };
            published(c.handle(CoreEvent::Engine(FromEngine::Status(vec![st]))))
        };
        part(names(&["a", "b"]), false);
        assert_eq!(part(names(&["c"]), true), vec![names(&["a", "b", "c"])]);
        assert_eq!(part(None, false), vec![names(&["a", "b", "c"])]);
        assert_eq!(part(names(&["d"]), true), vec![names(&["a", "b", "c", "d"])]);
        assert_eq!(part(names(&["b"]), false), vec![names(&["b"])]);
        // Another term (a new leader sends its own at once), or not leading: nothing carried.
        c.handle(CoreEvent::Engine(FromEngine::Status(vec![status(1, Role::Leader, 3, list.clone())])));
        let new_term = c.handle(CoreEvent::Engine(FromEngine::Status(vec![status(1, Role::Leader, 4, None)])));
        assert_eq!(published(new_term), vec![None]);
        c.handle(CoreEvent::Engine(FromEngine::Status(vec![status(1, Role::Leader, 4, list.clone())])));
        let keeper = c.handle(CoreEvent::Engine(FromEngine::Status(vec![status(1, Role::Keeper, 4, None)])));
        assert_eq!(published(keeper), vec![None]);
    }

    /// More files died at the same time than names fit in a frame. The GC gets
    /// them all; who asks for the status gets an answer.
    #[test]
    fn a_status_answer_fits_a_frame_however_many_files_are_dead() {
        use plinth_core::limits::CLIENT_FRAME_MAX;
        let mut c = core();
        let mut published = vec![];
        for part in 0..16_u64 {
            let names = (0..15_000).map(|n| FileId { group: GroupId(1), gen: LogIndex(part * 15_000 + n), crc: u32::MAX, len: 1 << 40 }.key()).collect();
            let status = GroupStatus { role: Role::Leader, dead_blocks: Some(names), dead_goes_on: part > 0, ..keeper_status() };
            published = c.handle(CoreEvent::Engine(FromEngine::Status(vec![status])));
        }
        let [Action::Statuses(all)] = published.as_slice() else { panic!("{} actions", published.len()) };
        assert_eq!(all[0].dead_blocks.as_ref().map(Vec::len), Some(240_000));
        let answer = call(&mut c, AdminRequest::Status).1.try_recv().unwrap();
        let bytes = plinth_wire::to_bytes(&answer).len();
        assert!(bytes < CLIENT_FRAME_MAX, "an answer of {bytes} bytes");
        assert_eq!(answer, AdminReply::Status(vec![GroupStatus { role: Role::Leader, ..keeper_status() }]));
    }

    #[test]
    fn tick_drops_abandoned_requests() {
        let mut c = core();
        let (_, rx) = call(&mut c, AdminRequest::Engine(Admin::JoinGroup { group: GroupId(1) }));
        drop(rx);
        c.handle(CoreEvent::Tick);
        assert!(c.pending.is_empty());
    }

    #[test]
    fn pending_is_bounded() {
        let mut c = core();
        let mut keep = Vec::new();
        for _ in 0..PENDING_MAX {
            keep.push(call(&mut c, AdminRequest::Engine(Admin::JoinGroup { group: GroupId(1) })).1);
        }
        let (_, mut rx) = call(&mut c, AdminRequest::Engine(Admin::JoinGroup { group: GroupId(1) }));
        assert_eq!(rx.try_recv(), Ok(AdminReply::Done(Err("helper busy".into()))));
    }
    fn runs(n: u64) -> Vec<RunRef> {
        (0..n).map(|i| RunRef { file: RunFile::Warm { group: GroupId(1), seg: LogIndex(i + 1) }, offset: 0, len: 10 }).collect()
    }

    fn jobs(keys: &[u64]) -> Vec<(Key, Vec<RunRef>)> {
        keys.iter().map(|b| (Key::new(0, *b), runs(2))).collect()
    }

    const LIMITS: BlockLimits = BlockLimits { head_max: 4096, page_max: 1024, pts_since: plinth_core::LogTime(1), rid_since: plinth_core::LogTime(2), act_since: plinth_core::LogTime(3), compress: true };

    fn index_runs(g: u64, keys: &[u64]) -> CoreEvent {
        let carry = vec![Key::new(0, 6)];
        CoreEvent::Engine(FromEngine::IndexRuns { group: GroupId(g), gen: LogIndex(40), limits: LIMITS, drain: vec![LogIndex(7)], jobs: jobs(keys), carry })
    }

    fn changed(path: &str) -> Action {
        Action::ToEngine(ToEngine::FileChanged { path: path.into() })
    }

    /// The parts of a list of kept block files make one list. One of a list
    /// whose first part is not there says nothing.
    #[test]
    fn the_parts_of_a_list_of_kept_blocks_are_put_together() {
        let mut c = core();
        let file = |gen| FileId { group: GroupId(1), gen: LogIndex(gen), crc: 1, len: 4 };
        let part = |after: Option<u64>, gens: &[u64], more| {
            let files = gens.iter().map(|gen| file(*gen)).collect();
            CoreEvent::Engine(FromEngine::KeptBlocks { group: GroupId(1), below: LogIndex(100), after: after.map(file), files, more })
        };
        let list = |below, gens: &[u64]| vec![Action::KeptBlocks(GroupId(1), KeptBlocks { below: LogIndex(below), files: gens.iter().map(|gen| file(*gen)).collect() })];
        assert_eq!(c.handle(part(None, &[1, 2], true)), vec![]);
        assert_eq!(c.handle(part(Some(2), &[5], true)), vec![]);
        assert_eq!(c.handle(part(Some(5), &[8], false)), list(100, &[1, 2, 5, 8]));
        // The start of this one is another's; this one lost its start with the link.
        assert_eq!(c.handle(part(None, &[1], true)), vec![]);
        assert_eq!(c.handle(part(Some(2), &[3], false)), vec![]);
        assert_eq!(c.handle(part(None, &[1], true)), vec![]);
        c.handle(CoreEvent::EngineDown);
        c.handle(CoreEvent::EngineUp);
        assert_eq!(c.handle(part(Some(1), &[3], false)), vec![]);
        assert_eq!(c.handle(part(None, &[], false)), list(100, &[]), "a group without files");
    }

    /// A reindex job goes on over a restart of the engine, and the leader that
    /// follows knows nothing of it. Until its merge is settled no list says
    /// that its file goes, not even one that only began before.
    #[test]
    fn a_list_of_kept_blocks_is_from_before_the_job_that_runs() {
        let mut c = core();
        let file = FileId { group: GroupId(1), gen: LogIndex(7), crc: 1, len: 4 };
        let part = |after, files, more| CoreEvent::Engine(FromEngine::KeptBlocks { group: GroupId(1), below: LogIndex(150), after, files, more });
        let below = |out: Vec<Action>| match &out[..] {
            [Action::KeptBlocks(_, kept)] => kept.below.0,
            _ => panic!("{out:?}"),
        };
        assert_eq!(c.handle(index_runs(1, &[5])).len(), 1);
        c.handle(CoreEvent::EngineDown);
        c.handle(CoreEvent::EngineUp);
        assert_eq!(below(c.handle(part(None, vec![file], false))), 40, "the job's gen");
        assert_eq!(c.handle(part(None, vec![file], true)), vec![]);
        let done = c.handle(CoreEvent::ReindexDone { group: GroupId(1), result: Ok(built(vec![key_merge(5, runs(2))])), failed: Vec::new(), lost: BTreeSet::new() });
        let Action::ToEngine(ToEngine::Admin(admin)) = &done[1] else { panic!("{done:?}") };
        let settled = CoreEvent::Engine(FromEngine::AdminDone { admin: admin.clone(), result: Ok(()) });
        c.handle(settled);
        assert_eq!(below(c.handle(part(Some(file), vec![], false))), 40, "the job ran as it began");
        assert_eq!(below(c.handle(part(None, vec![file], false))), 150);
    }

    #[test]
    fn changed_files_are_told_to_the_engine_once_each() {
        let mut c = core();
        let paths = vec!["warm/1/00000000000000000003.seg".to_string(), "snap/1/00000000000000000004.snap".into()];
        assert_eq!(c.handle(CoreEvent::FilesChanged(paths)), vec![changed("warm/1/00000000000000000003.seg"), changed("snap/1/00000000000000000004.snap")]);
        assert!(c.handle(CoreEvent::FilesChanged(vec![])).is_empty());
        // A snapshot merge wrote a new base: one notice, then its uploads.
        let a = c.handle(CoreEvent::MergeDone { group: GroupId(3), result: Ok(Some(LogIndex(20))) });
        assert_eq!(a.iter().filter(|x| matches!(x, Action::ToEngine(ToEngine::FileChanged { .. }))).count(), 1);
        assert_eq!(a[0], changed("snap/3/00000000000000000020.base"));
        assert!(c.handle(CoreEvent::MergeDone { group: GroupId(3), result: Ok(None) }).is_empty(), "nothing written");
    }

    const BLK: &str = "runs/1/00000000000000000040-0000002a-9.blk";

    /// A drain ask becomes a scan; its result goes to the engine as asked.
    #[test]
    fn a_drain_ask_is_scanned_and_answered() {
        let mut c = core();
        let files = vec![FileId { group: GroupId(1), gen: LogIndex(7), crc: 1, len: 100 }];
        let ask = || CoreEvent::Engine(FromEngine::DrainKeys { group: GroupId(1), files: files.clone(), max: 5, after: None });
        assert_eq!(c.handle(ask()), vec![Action::DrainKeys { group: GroupId(1), files: files.clone(), max: 5, after: None }]);
        assert!(c.handle(ask()).is_empty(), "one scan per group at a time");
        let keys = vec![Key::new(1, 2)];
        let got = c.handle(CoreEvent::DrainKeysDone { group: GroupId(1), keys: keys.clone() });
        assert_eq!(got, vec![Action::ToEngine(ToEngine::DrainKeys { group: GroupId(1), keys })]);
        assert_eq!(c.handle(ask()).len(), 1, "the scan ended: the next ask scans");
    }

    fn merged(key: &str) -> ObjectRef {
        ObjectRef { key: key.into(), len: 9, crc: 42 }
    }

    fn built(keys: Vec<KeyMerge>) -> Reindexed {
        Reindexed { merged: merged(BLK), keys }
    }

    fn key_merge(b: u64, replaces: Vec<RunRef>) -> KeyMerge {
        let freed = vec![PagesFreed { file: FileId { group: GroupId(1), gen: LogIndex(7), crc: 1, len: 9 }, bytes: 3 }];
        KeyMerge { key: Key::new(0, b), replaces, offset: 0, len: 1, sealed: 2, freed, carried: vec![] }
    }

    fn left_out(keys: Vec<Key>, over: bool) -> Action {
        Action::ToEngine(ToEngine::IndexRunsFailed { group: GroupId(1), keys, over })
    }

    #[test]
    fn reindex_runs_once_per_group_and_answers_the_engine() {
        let mut c = core();
        let a = c.handle(index_runs(1, &[5, 6]));
        let carry = vec![Key::new(0, 6)];
        assert_eq!(a, vec![Action::Reindex { group: GroupId(1), gen: LogIndex(40), limits: LIMITS, drain: vec![LogIndex(7)], jobs: jobs(&[5, 6]), carry }]);
        assert!(c.handle(index_runs(1, &[7])).is_empty(), "one job per group");
        assert_eq!(c.handle(index_runs(2, &[5])).len(), 1, "other groups run alongside");
        assert!(c.handle(CoreEvent::Engine(FromEngine::IndexRuns { group: GroupId(3), gen: LogIndex(1), limits: LIMITS, drain: vec![], jobs: vec![], carry: vec![] })).is_empty());
        // Key 6 failed in the job: the admin lists key 5 only, and the engine
        // hears why. The file was published before it hears of it.
        let keys = vec![key_merge(5, runs(2))];
        let done = c.handle(CoreEvent::ReindexDone { group: GroupId(1), result: Ok(built(keys.clone())), failed: vec![Key::new(0, 6)], lost: BTreeSet::new() });
        let admin = Admin::IndexMerge { group: GroupId(1), merged: merged(BLK), keys };
        assert_eq!(done[..3], [changed(BLK), left_out(vec![Key::new(0, 6)], false), Action::ToEngine(ToEngine::Admin(admin.clone()))]);
        assert!(c.handle(index_runs(1, &[5])).is_empty(), "still waiting for the engine");
        assert!(c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin, result: Ok(()) })).is_empty());
        assert_eq!(c.handle(index_runs(1, &[5])).len(), 1, "free again once applied");
    }

    /// The home store has a job's block file when the job ends. The other
    /// one gets it from here, once at a time and within its share of the queue.
    #[test]
    fn the_other_stores_get_a_new_block_file_after_the_job() {
        let mut c = core();
        let built_again = |c: &mut Core| {
            c.handle(index_runs(1, &[5]));
            let done = c.handle(CoreEvent::ReindexDone { group: GroupId(1), result: Ok(built(vec![key_merge(5, runs(2))])), failed: vec![], lost: BTreeSet::new() });
            let Action::ToEngine(ToEngine::Admin(admin)) = done[1].clone() else { panic!("{done:?}") };
            c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin, result: Ok(()) }));
            done[2..].to_vec()
        };
        let job = UploadJob { group: GroupId(1), what: UploadWhat::Block, path: BLK.into(), expect: Some((9, 42)), key: BLK.into(), store: 1, of_move: false };
        assert_eq!(built_again(&mut c), vec![Action::Upload(job.clone())]);
        assert_eq!(built_again(&mut c), vec![], "under way");
        assert_eq!(c.handle(CoreEvent::UploadDone { job: job.clone(), result: Ok((9, 42)) }), vec![]);
        assert_eq!(c.uploads_in_flight(), 0);
        // Damaged here before that store had it: healed from the home store.
        assert_eq!(built_again(&mut c), vec![Action::Upload(job.clone())]);
        let failed = c.handle(CoreEvent::UploadDone { job, result: Err("differs".into()) });
        assert!(matches!(failed.as_slice(), [Action::Log(_), Action::Heal { path }] if path == BLK), "{failed:?}");
        // The queue is full: the job ends all the same.
        c.uploads_in_flight[1] = c.store_queue_max();
        assert_eq!(built_again(&mut c), vec![]);
    }

    #[test]
    fn a_swap_that_races_a_key_move_frees_the_group_and_removes_only_refused_files() {
        let mut c = core();
        // The key moved while its block was built: the engine refuses the
        // swap (or skips the key and applies the rest). Either way the
        // group is free again. A refused merge never applies: its file is
        // removed. An applied one stays (the state lists it dead if no key
        // took it), as does one whose outcome is not known.
        let orphan = Action::RemoveOrphan { group: GroupId(1), key: BLK.into() };
        for result in [Err(AdminError::Refused("key moved".into())), Ok(()), Err(AdminError::Unknown("leadership lost".into()))] {
            assert_eq!(c.handle(index_runs(1, &[5])).len(), 1);
            let done = c.handle(CoreEvent::ReindexDone { group: GroupId(1), result: Ok(built(vec![key_merge(5, runs(2))])), failed: vec![], lost: BTreeSet::new() });
            let Action::ToEngine(ToEngine::Admin(admin)) = &done[1] else { panic!("{done:?}") };
            let answer = c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin: admin.clone(), result: result.clone() }));
            match result {
                Err(AdminError::Refused(_)) => {
                    assert!(matches!(answer.as_slice(), [Action::Log(_), o] if *o == orphan), "{answer:?}");
                    assert!(c.handle(index_runs(1, &[5])).is_empty(), "no new job before the file is gone");
                    assert!(c.handle(CoreEvent::OrphanRemoved(GroupId(1))).is_empty());
                }
                Err(AdminError::Unknown(_)) => assert!(matches!(answer.as_slice(), [Action::Log(_)]), "{answer:?}"),
                Ok(()) => assert!(answer.is_empty()),
            }
        }
        assert_eq!(c.handle(index_runs(1, &[5])).len(), 1, "the engine lists the key again");
    }

    #[test]
    fn failed_or_orphaned_reindex_jobs_free_the_group() {
        let mut c = core();
        c.handle(index_runs(1, &[5]));
        let failed = c.handle(CoreEvent::ReindexDone { group: GroupId(1), result: Err("no key built".into()), failed: vec![Key::new(0, 5)], lost: BTreeSet::new() });
        assert!(matches!(failed.as_slice(), [Action::Log(_), told] if *told == left_out(vec![Key::new(0, 5)], true)), "the engine hears that the job is over: {failed:?}");
        assert_eq!(c.handle(index_runs(1, &[5])).len(), 1);
        // The engine is away when the job ends: its answer is dropped.
        c.handle(CoreEvent::EngineDown);
        let orphan = c.handle(CoreEvent::ReindexDone { group: GroupId(1), result: Ok(built(vec![])), failed: vec![], lost: BTreeSet::new() });
        let removed = Action::RemoveOrphan { group: GroupId(1), key: BLK.into() };
        assert!(matches!(orphan.as_slice(), [file, Action::Log(_), o, told] if *file == changed(BLK) && *o == removed && *told == left_out(vec![], true)), "published, never sent: removed: {orphan:?}");
        c.handle(CoreEvent::OrphanRemoved(GroupId(1)));
        // No AdminDone ever comes (leader moved on): free after the wait.
        c.handle(CoreEvent::EngineUp);
        c.handle(index_runs(1, &[5]));
        let sent = c.handle(CoreEvent::ReindexDone { group: GroupId(1), result: Ok(built(vec![])), failed: vec![], lost: BTreeSet::new() });
        assert!(matches!(sent[..], [_, Action::ToEngine(ToEngine::Admin(_)), Action::Upload(_)]), "{sent:?}");
        for _ in 0..REINDEX_WAIT_TICKS - 1 {
            c.handle(CoreEvent::Tick);
        }
        assert!(c.handle(index_runs(1, &[5])).is_empty(), "still waiting");
        assert!(c.handle(CoreEvent::Tick).is_empty(), "outcome not known: the file is kept");
        assert_eq!(c.handle(index_runs(1, &[5])).len(), 1, "freed by the wait limit");
    }

    /// The engine's link breaks while a job waits for a store, and the engine
    /// asks for the same again: a second job would build the same file, and
    /// remove it as nobody's after the first one's merge made it the state's.
    #[test]
    fn a_merged_file_is_not_removed_after_the_link_broke_during_its_job() {
        let mut c = core();
        let mut running = c.handle(index_runs(1, &[5])).len();
        c.handle(CoreEvent::EngineDown);
        c.handle(CoreEvent::EngineUp);
        running += c.handle(index_runs(1, &[5])).len();
        let mut merges = 0;
        for _ in 0..running {
            let done = c.handle(CoreEvent::ReindexDone { group: GroupId(1), result: Ok(built(vec![key_merge(5, runs(2))])), failed: vec![], lost: BTreeSet::new() });
            assert!(!done.iter().any(|a| matches!(a, Action::RemoveOrphan { .. })), "{done:?}");
            for a in done {
                if let Action::ToEngine(ToEngine::Admin(admin)) = a {
                    merges += 1;
                    c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin, result: Ok(()) }));
                }
            }
        }
        assert_eq!(merges, 1, "the job's file is used");
        assert_eq!(c.handle(index_runs(1, &[5])).len(), 1, "free again");
        // A break while the merge waits for its answer frees the group: no
        // answer comes.
        assert_eq!(c.handle(CoreEvent::ReindexDone { group: GroupId(1), result: Ok(built(vec![key_merge(5, runs(2))])), failed: vec![], lost: BTreeSet::new() }).len(), 2);
        c.handle(CoreEvent::EngineDown);
        c.handle(CoreEvent::EngineUp);
        assert_eq!(c.handle(index_runs(1, &[5])).len(), 1);
    }

    #[test]
    fn a_reindex_that_cannot_be_sent_frees_the_group() {
        let mut c = core();
        c.handle(index_runs(1, &[5]));
        let mut keep = Vec::new();
        for _ in 0..PENDING_MAX {
            keep.push(call(&mut c, AdminRequest::Engine(Admin::JoinGroup { group: GroupId(1) })).1);
        }
        let done = c.handle(CoreEvent::ReindexDone { group: GroupId(1), result: Ok(built(vec![key_merge(5, runs(2))])), failed: vec![], lost: BTreeSet::new() });
        assert!(matches!(done.as_slice(), [Action::ToEngine(ToEngine::FileChanged { .. }), Action::Log(_), Action::RemoveOrphan { key, .. }, told] if key == BLK && *told == left_out(vec![], true)), "{done:?}");
        assert!(c.handle(index_runs(1, &[5])).is_empty(), "busy until the file is gone");
        c.handle(CoreEvent::OrphanRemoved(GroupId(1)));
        assert_eq!(c.handle(index_runs(1, &[5])).len(), 1);
    }

    /// The engine heard nothing of a job past the bound, and took ten minutes to
    /// ask again: after a restart most of a thousand groups waited for hours.
    #[test]
    fn reindex_jobs_are_bounded() {
        let mut c = core();
        for g in 1..=REINDEX_JOBS_MAX as u64 {
            assert!(matches!(c.handle(index_runs(g, &[1]))[..], [Action::Reindex { .. }]));
        }
        let refused = ToEngine::IndexRunsFailed { group: GroupId(9_999), keys: vec![], over: true };
        assert_eq!(c.handle(index_runs(9_999, &[1])), vec![Action::ToEngine(refused)]);
        assert_eq!(c.handle(index_runs(1, &[1])), vec![], "its job goes on");
    }

    #[test]
    fn a_damaged_file_is_checked_once_and_the_engine_hears_how_it_ended() {
        let mut c = core();
        let path = "warm/1/00000000000000000004.seg".to_string();
        let damaged = |c: &mut Core, path: &str| c.handle(CoreEvent::Engine(FromEngine::Damaged { path: path.into() }));
        assert_eq!(damaged(&mut c, &path), vec![Action::Heal { path: path.clone() }]);
        assert_eq!(damaged(&mut c, &path), vec![], "its check runs");
        assert_eq!(damaged(&mut c, "log/1/00000000000000000001.log"), vec![], "not the helper's");
        let done = c.handle(CoreEvent::HealDone { path: path.clone(), result: Ok(()) });
        assert_eq!(done, vec![file_changed(path.clone())]);
        // No copy: the engine hands its group over, and the members are asked
        // to give the store theirs, not again for a while.
        for ask in [true, false] {
            assert_eq!(damaged(&mut c, &path), vec![Action::Heal { path: path.clone() }]);
            let mut done = c.handle(CoreEvent::HealDone { path: path.clone(), result: Err(FetchFailed::Missing("in no store".into())) });
            assert_eq!(done.remove(0), Action::ToEngine(ToEngine::NotHealed { path: path.clone(), why: "in no store".into() }));
            assert_eq!(done, if ask { vec![Action::AskMembers(Gap::lost(GroupId(1)))] } else { vec![] });
        }
        // Damaged there too: the members are asked for that object.
        damaged(&mut c, &path);
        let result = Err(FetchFailed::Damaged { key: "k".into(), why: "its CRC".into() });
        let done = c.handle(CoreEvent::HealDone { path, result });
        assert_eq!(done[1..], [Action::AskMembers(Gap { group: GroupId(1), damaged: Some("k".into()) })]);
    }

    /// The engine found a closed segment damaged at its start: once the
    /// store has it, it is healed from there too.
    #[test]
    fn a_segment_announced_without_its_sum_is_healed_once_it_is_stored() {
        let mut c = core();
        let path = "warm/1/00000000000000000004.seg".to_string();
        let up = |sum| CoreEvent::Engine(FromEngine::Upload { group: GroupId(1), object: Uploaded::Warm { index: LogIndex(4) }, path: path.clone(), sum });
        let stored = |c: &mut Core, sum| {
            let Action::Upload(job) = c.handle(up(sum)).remove(0) else { panic!("no upload") };
            assert_eq!(job.expect, sum);
            c.handle(CoreEvent::UploadDone { job, result: Ok((1, 1)) })
        };
        let out = stored(&mut c, None);
        assert!(matches!(&out[0], Action::ToEngine(ToEngine::Verified { .. })));
        assert_eq!(out[1..], [Action::Heal { path: path.clone() }]);
        assert_eq!(stored(&mut c, Some((1, 1))).len(), 1);
    }

    #[test]
    fn an_engine_that_leaves_hears_once_its_files_are_stored() {
        let mut c = core();
        let ask = |c: &mut Core, request| c.handle(CoreEvent::Engine(FromEngine::Leaving { request, group: GroupId(1) }));
        let ended = |c: &mut Core, request, stored| c.handle(CoreEvent::HistoryStored { request, group: GroupId(1), stored });
        let job = |request| vec![Action::StoreHistory { request, group: GroupId(1) }];
        assert_eq!(ask(&mut c, 5), job(5));
        assert_eq!(ask(&mut c, 5), vec![], "one at a time");
        assert_eq!(ended(&mut c, 5, false), vec![], "a store failed: not yet");
        assert_eq!(ask(&mut c, 5), job(5));
        assert_eq!(ended(&mut c, 5, true), vec![Action::ToEngine(ToEngine::Stored { request: 5 })]);
    }

    #[test]
    fn a_file_missing_in_the_store_is_asked_from_the_groups_members() {
        let mut c = core();
        let warm = |group: u64| (GroupId(group), Uploaded::Warm { index: LogIndex(4) }, None);
        let block = FileId { group: GroupId(3), gen: LogIndex(1), crc: 5, len: 9 };
        let named = |key: String| Some(ObjectRef { key, len: 9, crc: 5 });
        let missed = |c: &mut Core, request, (group, object, key): (GroupId, Uploaded, Option<ObjectRef>), why| {
            c.handle(CoreEvent::Engine(FromEngine::Fetch { request, group, object, key }));
            let mut out = c.handle(CoreEvent::FetchDone { request, result: Err(why) });
            assert!(matches!(out.remove(0), Action::ToEngine(ToEngine::Fetched { result: Err(_), .. })));
            out
        };
        let missing = || FetchFailed::Missing("none".into());
        assert_eq!(missed(&mut c, 1, warm(1), FetchFailed::Failed("timeout".into())), vec![], "the store may have it");
        assert_eq!(missed(&mut c, 2, warm(1), missing()), vec![Action::AskMembers(Gap::lost(GroupId(1)))]);
        assert_eq!(missed(&mut c, 3, warm(1), missing()), vec![], "asked a moment ago");
        assert_eq!(missed(&mut c, 4, warm(2), missing()), vec![Action::AskMembers(Gap::lost(GroupId(2)))]);
        // A block file's group is in its name; nobody holds an export.
        let (g9, any) = (GroupId(9), Uploaded::Warm { index: LogIndex(0) });
        assert_eq!(missed(&mut c, 5, (g9, any, named(block.key())), missing()), vec![Action::AskMembers(Gap::lost(GroupId(3)))]);
        assert_eq!(missed(&mut c, 6, (g9, Uploaded::Export { unit: V }, named("move/v4/3".into())), missing()), vec![]);
        for _ in 0..ASK_AGAIN_TICKS {
            assert_eq!(missed(&mut c, 7, warm(1), missing()), vec![]);
            c.handle(CoreEvent::Tick);
        }
        assert_eq!(missed(&mut c, 8, warm(1), missing()), vec![Action::AskMembers(Gap::lost(GroupId(1)))], "again");
        // A damaged object: each has its own question, by its key.
        let damaged = |key: &str| FetchFailed::Damaged { key: key.into(), why: "its CRC".into() };
        let ask = |key: &str| vec![Action::AskMembers(Gap { group: GroupId(1), damaged: Some(key.into()) })];
        assert_eq!(missed(&mut c, 9, warm(1), damaged("a")), ask("a"));
        assert_eq!(missed(&mut c, 10, warm(1), damaged("b")), ask("b"));
        assert_eq!(missed(&mut c, 11, warm(1), damaged("a")), vec![]);
        // The keeper met one.
        let met = ["b", "c"].map(|key| Gap { group: GroupId(1), damaged: Some(key.into()) });
        assert_eq!(c.handle(CoreEvent::Gaps(met.into())), ask("c"));
        // A reindex job lacked files of two groups.
        let lost = [1, 5].map(|g| Gap::lost(GroupId(g))).into();
        let mut out = c.handle(CoreEvent::ReindexDone { group: GroupId(9), result: Err("no key built".into()), failed: vec![], lost });
        assert!(matches!(out.remove(0), Action::Log(_)));
        let over = Action::ToEngine(ToEngine::IndexRunsFailed { group: GroupId(9), keys: vec![], over: true });
        assert_eq!(out, vec![over, Action::AskMembers(Gap::lost(GroupId(5)))], "1 was asked a moment ago");
    }

    /// One job a store: the one that refuses the files holds up no other.
    #[test]
    fn a_groups_files_are_stored_again_by_one_job_at_a_time_in_each_store() {
        let mut c = core();
        let gap = || Gap::lost(GroupId(1));
        let ask = |c: &mut Core| {
            let (a, mut rx) = call(c, AdminRequest::StoreAgain(gap()));
            assert_eq!(rx.try_recv(), Ok(AdminReply::Done(Ok(()))));
            a
        };
        let again = |store| Action::StoreAgain { gap: gap(), store };
        assert_eq!(ask(&mut c), vec![again(0), again(1)]);
        assert_eq!(ask(&mut c), vec![], "they run");
        c.handle(CoreEvent::StoredAgain { gap: gap(), store: 0 });
        assert_eq!(ask(&mut c), vec![again(0)]);
        c.handle(CoreEvent::StoredAgain { gap: gap(), store: 1 });
        assert_eq!(ask(&mut c), vec![again(1)]);
    }

    /// Retrying the same export step while its verified object is waiting in
    /// `held_exports` for a `home_warm` upload, or while its home upload is
    /// still in flight, must attach to the existing export without dropping
    /// `held_exports` or re-forwarding the admin step to the engine.
    #[test]
    fn duplicate_export_waits_for_held_or_in_flight_upload_without_reforwarding() {
        // Case 1: live-move delta verified in `held_exports`, waiting on `home_warm`.
        let mut c = core();
        let (home7, _) = warm_jobs(&mut c, 7);
        let delta = Admin::ExportLive {
            group: GroupId(1),
            unit: V,
            epoch: 4,
            base: Some(ObjectRef { key: "move/v4/4b-10-11".into(), len: 10, crc: 11 }),
        };
        let (a, rx1) = call(&mut c, AdminRequest::Export { step: delta.clone(), key: "move/v4/4d".into() });
        assert_eq!(a, vec![Action::ToEngine(ToEngine::Admin(delta.clone()))]);
        c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin: delta.clone(), result: Ok(()) }));
        c.handle(CoreEvent::Engine(FromEngine::Upload { group: GroupId(1), object: Uploaded::Export { unit: V }, path: "move/v4.exp".into(), sum: Some((10, 11)) }));
        export_upload_done(&mut c, "move/v4/4d");
        drop(rx1);
        let (a, mut rx2) = call(&mut c, AdminRequest::Export { step: delta, key: "move/v4/4d".into() });
        assert!(a.is_empty(), "must not re-forward while waiting in held_exports: {a:?}");
        assert!(rx2.try_recv().is_err(), "still waiting on warm segment 7");
        c.handle(CoreEvent::UploadDone { job: home7, result: Ok((1, 1)) });
        assert_eq!(rx2.try_recv(), Ok(AdminReply::Exported(Ok(ObjectRef { key: "move/v4/4d-10-11".into(), len: 10, crc: 11 }))));

        // Case 2: export retry while its home S3 upload is still in flight.
        let mut c = core();
        let rx1 = export_announced(&mut c, "move/v4/3");
        drop(rx1);
        let (a, mut rx2) = call(&mut c, AdminRequest::Export { step: EXPORT, key: "move/v4/3".into() });
        assert!(a.is_empty(), "must not re-forward while home upload is in flight: {a:?}");
        export_upload_done(&mut c, "move/v4/3");
        assert_eq!(rx2.try_recv(), Ok(AdminReply::Exported(Ok(ObjectRef { key: "move/v4/3-10-11".into(), len: 10, crc: 11 }))));

        // Case 3: if the home upload fails, a retry re-forwards to the engine.
        let mut c = core();
        let rx1 = export_announced(&mut c, "move/v4/6");
        drop(rx1);
        let failed = UploadJob {
            group: GroupId(1),
            what: UploadWhat::Engine(Uploaded::Export { unit: V }),
            path: "move/v4.exp".into(),
            expect: Some((10, 11)),
            key: "move/v4/6-10-11".into(),
            store: 0,
            of_move: true,
        };
        c.handle(CoreEvent::UploadDone { job: failed, result: Err("replaced".into()) });
        let (a, _rx2) = call(&mut c, AdminRequest::Export { step: EXPORT, key: "move/v4/6".into() });
        assert_eq!(a, vec![Action::ToEngine(ToEngine::Admin(EXPORT))]);

        // Case 4: if the engine disconnects before upload starts and reconnects,
        // a retry re-forwards to the restarted engine.
        let mut c = core();
        let (_, _rx1) = call(&mut c, AdminRequest::Export { step: EXPORT, key: "move/v4/7".into() });
        c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin: EXPORT, result: Ok(()) }));
        c.handle(CoreEvent::EngineDown);
        c.handle(CoreEvent::EngineUp);
        let (a, _rx2) = call(&mut c, AdminRequest::Export { step: EXPORT, key: "move/v4/7".into() });
        assert_eq!(a, vec![Action::ToEngine(ToEngine::Admin(EXPORT))]);
    }

    /// When a move ends (`Unfreeze` or `Release`) or is superseded by a later
    /// export step, any stale waiter in `export_waiters` must be failed and
    /// never woken with the later move's export object.
    #[test]
    fn stale_export_waiter_is_failed_when_move_ends_and_never_woken_by_later_move() {
        // Case 1: Move 1's export upload stalls; Move 1 is aborted via Unfreeze;
        // Move 2 exports at a higher epoch. Move 1's waiter must fail on Unfreeze
        // and never receive Move 2's export.
        let mut c = core();
        let unit = MoveUnit::Key(Key::new(0, 5));
        let exp1 = Admin::Export { group: GroupId(1), unit, epoch: 4 };
        let (_, mut rx1) = call(&mut c, AdminRequest::Export { step: exp1.clone(), key: "move/1/k5/4".into() });
        c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin: exp1, result: Ok(()) }));
        c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: GroupId(1),
            object: Uploaded::Export { unit },
            path: "move/k5.exp".into(),
            sum: Some((10, 11)),
        }));
        c.handle(CoreEvent::Engine(FromEngine::AdminDone {
            admin: Admin::Unfreeze { group: GroupId(1), unit, epoch: 4 },
            result: Ok(()),
        }));
        assert!(matches!(rx1.try_recv(), Ok(AdminReply::Exported(Err(_)))), "ended move must fail its waiting exporter");

        let exp2 = Admin::Export { group: GroupId(1), unit, epoch: 5 };
        let (_, mut rx2) = call(&mut c, AdminRequest::Export { step: exp2.clone(), key: "move/1/k5/5".into() });
        c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin: exp2, result: Ok(()) }));
        let up = c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: GroupId(1),
            object: Uploaded::Export { unit },
            path: "move/k5.exp".into(),
            sum: Some((20, 22)),
        }));
        let home = up
            .into_iter()
            .find_map(|a| match a {
                Action::Upload(j) if j.store == 0 => Some(j),
                _ => None,
            })
            .expect("home upload");
        c.handle(CoreEvent::UploadDone { job: home, result: Ok((20, 22)) });
        assert_eq!(rx2.try_recv(), Ok(AdminReply::Exported(Ok(ObjectRef { key: "move/1/k5/5-20-22".into(), len: 20, crc: 22 }))));

        // Case 2: A newer export step supersedes an earlier waiter without
        // Unfreeze/Release passing through this helper; the older waiter must
        // fail and never receive the newer step's export.
        let mut c = core();
        let mut rx1 = export_announced(&mut c, "move/v4/3");
        let exp2 = Admin::Export { group: GroupId(1), unit: V, epoch: 4 };
        let (_, mut rx2) = call(&mut c, AdminRequest::Export { step: exp2.clone(), key: "move/v4/4".into() });
        c.handle(CoreEvent::Engine(FromEngine::AdminDone { admin: exp2, result: Ok(()) }));
        c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: GroupId(1),
            object: Uploaded::Export { unit: V },
            path: "move/v4.exp".into(),
            sum: Some((10, 11)),
        }));
        export_upload_done(&mut c, "move/v4/4");
        assert!(
            matches!(rx1.try_recv(), Ok(AdminReply::Exported(Err(_)))),
            "superseded export waiter must never receive a later move's export"
        );
        assert_eq!(rx2.try_recv(), Ok(AdminReply::Exported(Ok(ObjectRef { key: "move/v4/4-10-11".into(), len: 10, crc: 11 }))));
    }

    /// A backup store (`store > 0`) must never receive a `Snapshot` or merged
    /// `Base` upload at index `I` while any `Warm` segment `<= I` or `.sec`
    /// side part at `I` for that group has not yet succeeded on that store.
    #[test]
    fn backup_snapshot_and_base_wait_for_backup_warm_and_side_uploads() {
        let mut c = core();
        let g = GroupId(1);
        let split = |actions: Vec<Action>| -> (Option<UploadJob>, Option<UploadJob>) {
            let mut home = None;
            let mut backup = None;
            for a in actions {
                let Action::Upload(j) = a else { continue };
                if j.store == 0 {
                    home = Some(j);
                } else if j.store == 1 {
                    backup = Some(j);
                }
            }
            (home, backup)
        };

        let (warm_home, warm_backup) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Warm { index: LogIndex(45) },
            path: local_path(g, Kind::Warm, LogIndex(45)),
            sum: Some((10, 1)),
        })));
        let (warm_home, warm_backup) = (warm_home.expect("warm home"), warm_backup.expect("warm backup"));

        let (side_home, side_backup) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Side { index: LogIndex(50), time: LogTime(100) },
            path: local_path(g, Kind::Sec, LogIndex(50)),
            sum: Some((20, 2)),
        })));
        let (side_home, side_backup) = (side_home.expect("side home"), side_backup.expect("side backup"));

        // Home verifies Warm(45) and Side(50) while backup has not finished either.
        c.handle(CoreEvent::UploadDone { job: warm_home, result: Ok((10, 1)) });
        c.handle(CoreEvent::UploadDone { job: side_home, result: Ok((20, 2)) });

        // Engine releases Snapshot(50): home uploads immediately, backup holds.
        let (snap_home, snap_backup_early) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Snapshot { index: LogIndex(50) },
            path: local_path(g, Kind::Snap, LogIndex(50)),
            sum: Some((30, 3)),
        })));
        let snap_home = snap_home.expect("snap home");
        assert!(snap_backup_early.is_none(), "backup must hold Snapshot(50) until Warm(45) and Side(50) reach backup");

        // Home verifies Snapshot(50) -> merge produces Base(50): home uploads immediately, backup holds.
        let done = c.handle(CoreEvent::UploadDone { job: snap_home, result: Ok((30, 3)) });
        assert!(done.contains(&Action::Merge(g, LogIndex(50))));
        let (base_home, base_backup_early) = split(c.handle(CoreEvent::MergeDone { group: g, result: Ok(Some(LogIndex(50))) }));
        let base_home = base_home.expect("base home");
        assert!(base_backup_early.is_none(), "backup must hold Base(50) until Warm(45) and Side(50) reach backup");
        assert!(c.handle(CoreEvent::UploadDone { job: base_home, result: Ok((40, 4)) }).is_empty());

        // Transient failure of Warm(45) on backup must not release Snapshot(50) or Base(50).
        let failed = c.handle(CoreEvent::UploadDone { job: warm_backup, result: Err("timeout".into()) });
        assert!(!failed.iter().any(|a| matches!(a, Action::Upload(j) if j.store == 1)), "failed warm must not release backup snap/base: {failed:?}");

        // Engine retries Warm(45); it succeeds on backup, but Side(50) is still pending on backup.
        let (warm_home_retry, warm_backup_retry) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Warm { index: LogIndex(45) },
            path: local_path(g, Kind::Warm, LogIndex(45)),
            sum: Some((10, 1)),
        })));
        if let Some(j) = warm_home_retry {
            c.handle(CoreEvent::UploadDone { job: j, result: Ok((10, 1)) });
        }
        let after_warm = c.handle(CoreEvent::UploadDone { job: warm_backup_retry.expect("warm retry"), result: Ok((10, 1)) });
        assert!(!after_warm.iter().any(|a| matches!(a, Action::Upload(j) if j.store == 1)), "Side(50) still pending on backup: {after_warm:?}");

        // Once Side(50) succeeds on backup, both Snapshot(50) and Base(50) are released to backup.
        let after_side = c.handle(CoreEvent::UploadDone { job: side_backup, result: Ok((20, 2)) });
        let mut snap_backup = None;
        let mut base_backup = None;
        for a in after_side {
            let Action::Upload(j) = a else { continue };
            if j.store != 1 {
                continue;
            }
            match j.what {
                UploadWhat::Engine(Uploaded::Snapshot { index: LogIndex(50) }) => snap_backup = Some(j),
                UploadWhat::Base(LogIndex(50)) => base_backup = Some(j),
                other => panic!("unexpected backup upload: {other:?}"),
            }
        }
        let snap_backup = snap_backup.expect("Snapshot(50) released to backup");
        let base_backup = base_backup.expect("Base(50) released to backup");
        c.handle(CoreEvent::UploadDone { job: snap_backup, result: Ok((30, 3)) });
        let cleanup = c.handle(CoreEvent::UploadDone { job: base_backup, result: Ok((40, 4)) });
        assert_eq!(cleanup, vec![Action::Cleanup { group: g, base: LogIndex(50) }]);
        assert_eq!(c.uploads_in_flight(), 0);
    }

    /// A queue-full refusal or failed upload of a `Warm` segment on `backup_s3`
    /// must never strand `backup_warm_pending` and permanently wedge future
    /// `Snapshot`/`Base` uploads or `Action::Cleanup` when the engine stops
    /// retrying (e.g. non-learner group `!wants_copy_elsewhere`). Likewise, a
    /// failed `Side(10)` must not release `Snapshot(10)` without its side part,
    /// yet must not wedge later `Snapshot(20)`/`Base(20)`/`Action::Cleanup(20)`.
    #[test]
    fn refused_or_failed_backup_warm_never_wedges_future_snapshots_or_cleanup() {
        let split = |actions: Vec<Action>| -> (Option<UploadJob>, Option<UploadJob>) {
            let mut home = None;
            let mut backup = None;
            for a in actions {
                let Action::Upload(j) = a else { continue };
                if j.store == 0 {
                    home = Some(j);
                } else if j.store == 1 {
                    backup = Some(j);
                }
            }
            (home, backup)
        };
        let g = GroupId(1);

        // Case A: queue-full refusal of Warm(10) on backup_s3.
        let mut c = Core::new(vec![DcId(1), DcId(2)], 4); // share = 2 per store
        c.handle(CoreEvent::EngineUp);
        let mut filler_backups = Vec::new();
        for i in 1..=2 {
            let (h, b) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
                group: GroupId(99),
                object: Uploaded::Warm { index: LogIndex(i) },
                path: local_path(GroupId(99), Kind::Warm, LogIndex(i)),
                sum: Some((10, i as u32)),
            })));
            c.handle(CoreEvent::UploadDone { job: h.expect("filler home"), result: Ok((10, i as u32)) });
            filler_backups.push(b.expect("filler backup"));
        }
        // Backup queue is full (2/2); Warm(10) of group 1 is queued on home and refused on backup.
        let acts = c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Warm { index: LogIndex(10) },
            path: local_path(g, Kind::Warm, LogIndex(10)),
            sum: Some((10, 10)),
        }));
        assert!(acts.iter().any(|a| matches!(a, Action::Log(_))), "expected queue-full refusal log: {acts:?}");
        let (warm10_home, warm10_backup) = split(acts);
        assert!(warm10_backup.is_none(), "backup must refuse Warm(10) when queue is full");
        c.handle(CoreEvent::UploadDone { job: warm10_home.expect("warm10 home"), result: Ok((10, 10)) });
        // Drain backup fillers; engine drops Warm(10) (!wants_copy_elsewhere) and never retries it.
        // The helper must automatically dispatch the refused Warm(10) once a backup slot frees.
        let mut warm10_b_retried = None;
        for b in filler_backups {
            let released = c.handle(CoreEvent::UploadDone { job: b, result: Ok((10, 1)) });
            for a in released {
                if let Action::Upload(j) = a {
                    if j.store == 1 && j.what == UploadWhat::Engine(Uploaded::Warm { index: LogIndex(10) }) {
                        warm10_b_retried = Some(j);
                    }
                }
            }
        }
        let warm10_b_retried = warm10_b_retried.expect("helper must auto-dispatch refused Warm(10) once a backup slot frees");
        // Later Side(20), Snapshot(20), and Base(20): Snapshot(20) and Base(20) wait for
        // the helper-retried Warm(10), then release and trigger Cleanup(20) with zero engine retries.
        let (s20_h, s20_b) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Side { index: LogIndex(20), time: LogTime(200) },
            path: local_path(g, Kind::Sec, LogIndex(20)),
            sum: Some((20, 2)),
        })));
        c.handle(CoreEvent::UploadDone { job: s20_h.expect("side20 home"), result: Ok((20, 2)) });
        c.handle(CoreEvent::UploadDone { job: s20_b.expect("side20 backup"), result: Ok((20, 2)) });
        let (snap20_h, snap20_b_early) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Snapshot { index: LogIndex(20) },
            path: local_path(g, Kind::Snap, LogIndex(20)),
            sum: Some((30, 3)),
        })));
        assert!(snap20_b_early.is_none(), "Snapshot(20) must wait until helper-retried Warm(10) succeeds on backup");
        c.handle(CoreEvent::UploadDone { job: snap20_h.expect("snap20 home"), result: Ok((30, 3)) });
        let (base20_h, base20_b_early) = split(c.handle(CoreEvent::MergeDone { group: g, result: Ok(Some(LogIndex(20))) }));
        assert!(base20_b_early.is_none(), "Base(20) must wait until helper-retried Warm(10) succeeds on backup");
        assert!(c.handle(CoreEvent::UploadDone { job: base20_h.expect("base20 home"), result: Ok((40, 4)) }).is_empty());
        let after_warm10 = c.handle(CoreEvent::UploadDone { job: warm10_b_retried, result: Ok((10, 10)) });
        let mut snap20_b = None;
        let mut base20_b = None;
        for a in after_warm10 {
            let Action::Upload(j) = a else { continue };
            if j.store != 1 {
                continue;
            }
            match j.what {
                UploadWhat::Engine(Uploaded::Snapshot { index: LogIndex(20) }) => snap20_b = Some(j),
                UploadWhat::Base(LogIndex(20)) => base20_b = Some(j),
                other => panic!("unexpected backup upload: {other:?}"),
            }
        }
        c.handle(CoreEvent::UploadDone { job: snap20_b.expect("Snapshot(20) released after Warm(10)"), result: Ok((30, 3)) });
        assert_eq!(
            c.handle(CoreEvent::UploadDone { job: base20_b.expect("Base(20) released after Warm(10)"), result: Ok((40, 4)) }),
            vec![Action::Cleanup { group: g, base: LogIndex(20) }]
        );
        assert_eq!(c.uploads_in_flight(), 0);

        // Case B: failed Warm(10) on backup_s3 when engine never retries it.
        // Dependent Snapshot(20)/Base(20) wait while helper heals and retries Warm(10),
        // then release cleanly without wedging.
        let mut c = core();
        let warm10_path = local_path(g, Kind::Warm, LogIndex(10));
        let (w10_h, w10_b) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Warm { index: LogIndex(10) },
            path: warm10_path.clone(),
            sum: Some((10, 10)),
        })));
        c.handle(CoreEvent::UploadDone { job: w10_h.expect("warm10 home"), result: Ok((10, 10)) });
        let fail_acts = c.handle(CoreEvent::UploadDone { job: w10_b.expect("warm10 backup"), result: Err("missing".into()) });
        assert!(!c.backup_warm_pending.contains(&(1, g, LogIndex(10))), "the failed attempt is no longer in flight");
        assert!(fail_acts.contains(&Action::Heal { path: warm10_path.clone() }), "failed Warm(10) must trigger Heal: {fail_acts:?}");
        let (s20_h, s20_b) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Side { index: LogIndex(20), time: LogTime(200) },
            path: local_path(g, Kind::Sec, LogIndex(20)),
            sum: Some((20, 2)),
        })));
        c.handle(CoreEvent::UploadDone { job: s20_h.expect("side20 home"), result: Ok((20, 2)) });
        c.handle(CoreEvent::UploadDone { job: s20_b.expect("side20 backup"), result: Ok((20, 2)) });
        let (snap20_h, snap20_b_early) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Snapshot { index: LogIndex(20) },
            path: local_path(g, Kind::Snap, LogIndex(20)),
            sum: Some((30, 3)),
        })));
        assert!(snap20_b_early.is_none(), "Snapshot(20) must not upload to backup before failed Warm(10) succeeds");
        c.handle(CoreEvent::UploadDone { job: snap20_h.expect("snap20 home"), result: Ok((30, 3)) });
        let (base20_h, base20_b_early) = split(c.handle(CoreEvent::MergeDone { group: g, result: Ok(Some(LogIndex(20))) }));
        assert!(base20_b_early.is_none(), "Base(20) must not upload to backup before failed Warm(10) succeeds");
        assert!(c.handle(CoreEvent::UploadDone { job: base20_h.expect("base20 home"), result: Ok((40, 4)) }).is_empty());
        // Healing finishes -> helper retries Warm(10) on backup with zero engine retries.
        let heal_acts = c.handle(CoreEvent::HealDone { path: warm10_path, result: Ok(()) });
        let (_, w10_b_retry) = split(heal_acts);
        let w10_b_retry = w10_b_retry.expect("HealDone must trigger helper-side retry of failed backup Warm(10)");
        assert_eq!(w10_b_retry.what, UploadWhat::Engine(Uploaded::Warm { index: LogIndex(10) }));
        let after_warm10 = c.handle(CoreEvent::UploadDone { job: w10_b_retry, result: Ok((10, 10)) });
        let mut snap20_b = None;
        let mut base20_b = None;
        for a in after_warm10 {
            let Action::Upload(j) = a else { continue };
            if j.store != 1 {
                continue;
            }
            match j.what {
                UploadWhat::Engine(Uploaded::Snapshot { index: LogIndex(20) }) => snap20_b = Some(j),
                UploadWhat::Base(LogIndex(20)) => base20_b = Some(j),
                other => panic!("unexpected backup upload: {other:?}"),
            }
        }
        c.handle(CoreEvent::UploadDone { job: snap20_b.expect("Snapshot(20) released after healed Warm(10)"), result: Ok((30, 3)) });
        assert_eq!(
            c.handle(CoreEvent::UploadDone { job: base20_b.expect("Base(20) released after healed Warm(10)"), result: Ok((40, 4)) }),
            vec![Action::Cleanup { group: g, base: LogIndex(20) }]
        );
        assert_eq!(c.uploads_in_flight(), 0);

        // Case C: failed Side(10) must not release Snapshot(10) without Side(10),
        // yet later Side(20)/Snapshot(20)/Base(20)/Cleanup(20) succeed cleanly.
        let mut c = core();
        let (s10_h, s10_b) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Side { index: LogIndex(10), time: LogTime(100) },
            path: local_path(g, Kind::Sec, LogIndex(10)),
            sum: Some((20, 1)),
        })));
        c.handle(CoreEvent::UploadDone { job: s10_h.expect("side10 home"), result: Ok((20, 1)) });
        let (snap10_h, snap10_b) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Snapshot { index: LogIndex(10) },
            path: local_path(g, Kind::Snap, LogIndex(10)),
            sum: Some((30, 1)),
        })));
        assert!(snap10_b.is_none());
        c.handle(CoreEvent::UploadDone { job: snap10_h.expect("snap10 home"), result: Ok((30, 1)) });
        let after_fail = c.handle(CoreEvent::UploadDone { job: s10_b.expect("side10 backup"), result: Err("damaged".into()) });
        assert!(
            !after_fail.iter().any(|a| matches!(a, Action::Upload(j) if j.store == 1)),
            "failed Side(10) must never release Snapshot(10) to backup: {after_fail:?}"
        );
        let (s20_h, s20_b) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Side { index: LogIndex(20), time: LogTime(200) },
            path: local_path(g, Kind::Sec, LogIndex(20)),
            sum: Some((20, 2)),
        })));
        c.handle(CoreEvent::UploadDone { job: s20_h.expect("side20 home"), result: Ok((20, 2)) });
        c.handle(CoreEvent::UploadDone { job: s20_b.expect("side20 backup"), result: Ok((20, 2)) });
        let (snap20_h, snap20_b) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Snapshot { index: LogIndex(20) },
            path: local_path(g, Kind::Snap, LogIndex(20)),
            sum: Some((30, 2)),
        })));
        c.handle(CoreEvent::UploadDone { job: snap20_h.expect("snap20 home"), result: Ok((30, 2)) });
        c.handle(CoreEvent::UploadDone { job: snap20_b.expect("snap20 backup"), result: Ok((30, 2)) });
        let (base20_h, base20_b) = split(c.handle(CoreEvent::MergeDone { group: g, result: Ok(Some(LogIndex(20))) }));
        assert!(c.handle(CoreEvent::UploadDone { job: base20_h.expect("base20 home"), result: Ok((40, 2)) }).is_empty());
        assert_eq!(c.handle(CoreEvent::UploadDone { job: base20_b.expect("base20 backup"), result: Ok((40, 2)) }), vec![Action::Cleanup { group: g, base: LogIndex(20) }]);
        assert_eq!(c.uploads_in_flight(), 0);
    }

    /// During a prolonged backup stall, held backup snapshots must stay bounded
    /// by `store_queue_max()` (refusing overflow rather than growing unboundedly),
    /// superseded held bases for a group must coalesce to the newest base, and
    /// releasing held uploads must respect `store_queue_max()`.
    #[test]
    fn backup_held_bounds_snapshots_and_coalesces_superseded_bases() {
        let mut c = Core::new(vec![DcId(1), DcId(2)], 6); // share = 3 per store
        c.handle(CoreEvent::EngineUp);
        let g = GroupId(1);
        let split = |actions: Vec<Action>| -> (Option<UploadJob>, Option<UploadJob>) {
            let mut home = None;
            let mut backup = None;
            for a in actions {
                let Action::Upload(j) = a else { continue };
                if j.store == 0 {
                    home = Some(j);
                } else if j.store == 1 {
                    backup = Some(j);
                }
            }
            (home, backup)
        };

        let (warm_h, warm_b) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Warm { index: LogIndex(1) },
            path: local_path(g, Kind::Warm, LogIndex(1)),
            sum: Some((10, 1)),
        })));
        c.handle(CoreEvent::UploadDone { job: warm_h.expect("warm home"), result: Ok((10, 1)) });
        let warm_b = warm_b.expect("warm backup");

        // Send 10 snapshots while Warm(1) is stuck on backup: backup hold queue must cap at share (3).
        let mut refused_logs = 0usize;
        for i in 2..=11u64 {
            let acts = c.handle(CoreEvent::Engine(FromEngine::Upload {
                group: g,
                object: Uploaded::Snapshot { index: LogIndex(i) },
                path: local_path(g, Kind::Snap, LogIndex(i)),
                sum: Some((30, i as u32)),
            }));
            if acts.iter().any(|a| matches!(a, Action::Log(_))) {
                refused_logs += 1;
            }
            let (h, b) = split(acts);
            assert!(b.is_none(), "Snapshot({i}) must wait for Warm(1)");
            c.handle(CoreEvent::UploadDone { job: h.expect("snap home"), result: Ok((30, i as u32)) });
        }
        assert_eq!(refused_logs, 7, "snapshots beyond share (3) must be refused while held");

        // Merge 6 successive bases while Warm(1) is stuck: superseded bases must coalesce to Base(60).
        for idx in [10u64, 20, 30, 40, 50, 60] {
            let (h, b) = split(c.handle(CoreEvent::MergeDone { group: g, result: Ok(Some(LogIndex(idx))) }));
            assert!(b.is_none(), "Base({idx}) must wait for Warm(1)");
            c.handle(CoreEvent::UploadDone { job: h.expect("base home"), result: Ok((40, idx as u32)) });
        }

        // Complete Warm(1) on backup and drain every released backup upload.
        let mut pending: VecDeque<UploadJob> = VecDeque::new();
        let mut released_snaps = Vec::new();
        let mut released_bases = Vec::new();
        let mut cleanups = Vec::new();
        let collect = |acts: Vec<Action>,
                       in_flight: usize,
                       pending: &mut VecDeque<UploadJob>,
                       released_snaps: &mut Vec<LogIndex>,
                       released_bases: &mut Vec<LogIndex>,
                       cleanups: &mut Vec<LogIndex>| {
            assert!(in_flight <= 3, "backup release must respect store_queue_max (3), got {in_flight}");
            for a in acts {
                match a {
                    Action::Upload(j) if j.store == 1 => {
                        match j.what {
                            UploadWhat::Engine(Uploaded::Snapshot { index }) => released_snaps.push(index),
                            UploadWhat::Base(index) => released_bases.push(index),
                            other => panic!("unexpected backup upload: {other:?}"),
                        }
                        pending.push_back(j);
                    }
                    Action::Cleanup { base, .. } => cleanups.push(base),
                    _ => {}
                }
            }
        };
        let acts = c.handle(CoreEvent::UploadDone { job: warm_b, result: Ok((10, 1)) });
        collect(acts, c.uploads_in_flight(), &mut pending, &mut released_snaps, &mut released_bases, &mut cleanups);
        while let Some(job) = pending.pop_front() {
            let acts = c.handle(CoreEvent::UploadDone { job, result: Ok((40, 1)) });
            collect(acts, c.uploads_in_flight(), &mut pending, &mut released_snaps, &mut released_bases, &mut cleanups);
        }
        assert_eq!(released_snaps.len(), 3, "only share (3) held snapshots should have been kept: {released_snaps:?}");
        assert_eq!(released_bases, vec![LogIndex(60)], "superseded held bases must coalesce to the newest base");
        assert_eq!(cleanups, vec![LogIndex(60)]);
        assert_eq!(c.uploads_in_flight(), 0);
    }

    /// Completing a newer `Base(100)` on `backup_s3` must never clear pending or
    /// missing tracking for an older `Side(50)` in a way that lets a subsequent
    /// engine retry upload `Snapshot(50)` to `backup_s3` without `Side(50)`.
    #[test]
    fn backup_base_completion_never_unblocks_retried_snapshot_with_missing_side() {
        let split = |actions: Vec<Action>| -> (Option<UploadJob>, Option<UploadJob>) {
            let mut home = None;
            let mut backup = None;
            for a in actions {
                let Action::Upload(j) = a else { continue };
                if j.store == 0 {
                    home = Some(j);
                } else if j.store == 1 {
                    backup = Some(j);
                }
            }
            (home, backup)
        };
        let g = GroupId(1);

        // Case A: Side(50) is still in flight on backup when Base(100) succeeds on backup.
        let mut c = core();
        let (s50_h, s50_b) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Side { index: LogIndex(50), time: LogTime(500) },
            path: local_path(g, Kind::Sec, LogIndex(50)),
            sum: Some((20, 50)),
        })));
        c.handle(CoreEvent::UploadDone { job: s50_h.expect("side50 home"), result: Ok((20, 50)) });
        let s50_b = s50_b.expect("side50 backup");
        let (snap50_h, snap50_b) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Snapshot { index: LogIndex(50) },
            path: local_path(g, Kind::Snap, LogIndex(50)),
            sum: Some((30, 50)),
        })));
        assert!(snap50_b.is_none());
        c.handle(CoreEvent::UploadDone { job: snap50_h.expect("snap50 home"), result: Ok((30, 50)) });
        // Side(100) and Base(100) succeed on both stores.
        let (s100_h, s100_b) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Side { index: LogIndex(100), time: LogTime(1000) },
            path: local_path(g, Kind::Sec, LogIndex(100)),
            sum: Some((20, 100)),
        })));
        c.handle(CoreEvent::UploadDone { job: s100_h.expect("side100 home"), result: Ok((20, 100)) });
        c.handle(CoreEvent::UploadDone { job: s100_b.expect("side100 backup"), result: Ok((20, 100)) });
        let (b100_h, b100_b) = split(c.handle(CoreEvent::MergeDone { group: g, result: Ok(Some(LogIndex(100))) }));
        c.handle(CoreEvent::UploadDone { job: b100_h.expect("base100 home"), result: Ok((40, 100)) });
        c.handle(CoreEvent::UploadDone { job: b100_b.expect("base100 backup"), result: Ok((40, 100)) });
        // Engine retries Snapshot(50) while Side(50) has still not reached backup.
        let (_, snap50_b_retry) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Snapshot { index: LogIndex(50) },
            path: local_path(g, Kind::Snap, LogIndex(50)),
            sum: Some((30, 50)),
        })));
        assert!(snap50_b_retry.is_none(), "Base(100) must not allow retried Snapshot(50) onto backup while Side(50) is pending");
        // Completing Side(50) releases the held Snapshot(50).
        let after_s50 = c.handle(CoreEvent::UploadDone { job: s50_b, result: Ok((20, 50)) });
        assert!(
            after_s50.iter().any(|a| matches!(a, Action::Upload(j) if j.store == 1 && j.what == UploadWhat::Engine(Uploaded::Snapshot { index: LogIndex(50) }))),
            "Snapshot(50) should release once Side(50) succeeds: {after_s50:?}"
        );

        // Case B: Side(50) failed on backup before Base(100) succeeded on backup.
        let mut c = core();
        let (s50_h, s50_b) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Side { index: LogIndex(50), time: LogTime(500) },
            path: local_path(g, Kind::Sec, LogIndex(50)),
            sum: Some((20, 50)),
        })));
        c.handle(CoreEvent::UploadDone { job: s50_h.expect("side50 home"), result: Ok((20, 50)) });
        c.handle(CoreEvent::UploadDone { job: s50_b.expect("side50 backup"), result: Err("damaged".into()) });
        let (s100_h, s100_b) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Side { index: LogIndex(100), time: LogTime(1000) },
            path: local_path(g, Kind::Sec, LogIndex(100)),
            sum: Some((20, 100)),
        })));
        c.handle(CoreEvent::UploadDone { job: s100_h.expect("side100 home"), result: Ok((20, 100)) });
        c.handle(CoreEvent::UploadDone { job: s100_b.expect("side100 backup"), result: Ok((20, 100)) });
        let (b100_h, b100_b) = split(c.handle(CoreEvent::MergeDone { group: g, result: Ok(Some(LogIndex(100))) }));
        c.handle(CoreEvent::UploadDone { job: b100_h.expect("base100 home"), result: Ok((40, 100)) });
        c.handle(CoreEvent::UploadDone { job: b100_b.expect("base100 backup"), result: Ok((40, 100)) });
        let (snap50_h, snap50_b_retry) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Snapshot { index: LogIndex(50) },
            path: local_path(g, Kind::Snap, LogIndex(50)),
            sum: Some((30, 50)),
        })));
        assert!(snap50_b_retry.is_none(), "Base(100) must not allow retried Snapshot(50) onto backup after Side(50) failed");
        if let Some(h) = snap50_h {
            c.handle(CoreEvent::UploadDone { job: h, result: Ok((30, 50)) });
        }
        // Once Side(50) is retried and succeeds on backup, a subsequent Snapshot(50) retry succeeds.
        let (s50_h2, s50_b2) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Side { index: LogIndex(50), time: LogTime(500) },
            path: local_path(g, Kind::Sec, LogIndex(50)),
            sum: Some((20, 50)),
        })));
        if let Some(h) = s50_h2 {
            c.handle(CoreEvent::UploadDone { job: h, result: Ok((20, 50)) });
        }
        c.handle(CoreEvent::UploadDone { job: s50_b2.expect("side50 retry"), result: Ok((20, 50)) });
        let (_, snap50_b_ok) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Snapshot { index: LogIndex(50) },
            path: local_path(g, Kind::Snap, LogIndex(50)),
            sum: Some((30, 50)),
        })));
        assert!(snap50_b_ok.is_some(), "Snapshot(50) should upload once Side(50) succeeds on backup");
    }

    /// After a helper restart (`wait_for_backup_sweeps`), post-restart backup
    /// `Snapshot`/`Base` uploads for non-learner groups wait until
    /// `CoreEvent::BackupSweepDone` signals that pre-restart `Warm`/`Side`
    /// files have been swept to the backup store.
    #[test]
    fn backup_snapshots_and_bases_wait_for_startup_backup_sweep() {
        let mut c = core();
        c.wait_for_backup_sweeps();
        let g = GroupId(1);
        let split = |actions: Vec<Action>| -> (Option<UploadJob>, Option<UploadJob>) {
            let mut home = None;
            let mut backup = None;
            for a in actions {
                let Action::Upload(j) = a else { continue };
                if j.store == 0 {
                    home = Some(j);
                } else if j.store == 1 {
                    backup = Some(j);
                }
            }
            (home, backup)
        };

        // Reconnected non-learner engine resends only Snapshot(50) (Warm/Side dropped).
        let (snap_h, snap_b_early) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Snapshot { index: LogIndex(50) },
            path: local_path(g, Kind::Snap, LogIndex(50)),
            sum: Some((30, 50)),
        })));
        assert!(snap_b_early.is_none(), "backup must hold Snapshot(50) until startup backup sweep completes");
        c.handle(CoreEvent::UploadDone { job: snap_h.expect("snap home"), result: Ok((30, 50)) });
        let (base_h, base_b_early) = split(c.handle(CoreEvent::MergeDone { group: g, result: Ok(Some(LogIndex(50))) }));
        assert!(base_b_early.is_none(), "backup must hold Base(50) until startup backup sweep completes");
        assert!(c.handle(CoreEvent::UploadDone { job: base_h.expect("base home"), result: Ok((40, 50)) }).is_empty());

        // Startup sweep finishes on store 1 -> both Snapshot(50) and Base(50) release.
        let released = c.handle(CoreEvent::BackupSweepDone { store: 1, lacking_warm: BTreeSet::new(), missing_sides: BTreeSet::new() });
        let mut snap_b = None;
        let mut base_b = None;
        for a in released {
            let Action::Upload(j) = a else { continue };
            if j.store != 1 {
                continue;
            }
            match j.what {
                UploadWhat::Engine(Uploaded::Snapshot { index: LogIndex(50) }) => snap_b = Some(j),
                UploadWhat::Base(LogIndex(50)) => base_b = Some(j),
                other => panic!("unexpected backup upload: {other:?}"),
            }
        }
        c.handle(CoreEvent::UploadDone { job: snap_b.expect("snap backup"), result: Ok((30, 50)) });
        assert_eq!(
            c.handle(CoreEvent::UploadDone { job: base_b.expect("base backup"), result: Ok((40, 50)) }),
            vec![Action::Cleanup { group: g, base: LogIndex(50) }]
        );
        assert_eq!(c.uploads_in_flight(), 0);
    }

    /// A failed or queue-refused backup `Warm` upload must never release held
    /// dependent `Snapshot(>= index)` or `Base(>= index)` uploads to `backup_s3`
    /// even when `Side(index)` has already verified on `backup_s3`.
    #[test]
    fn failed_or_refused_backup_warm_never_releases_dependent_snapshot_or_base() {
        let split = |actions: Vec<Action>| -> (Option<UploadJob>, Option<UploadJob>) {
            let mut home = None;
            let mut backup = None;
            for a in actions {
                let Action::Upload(j) = a else { continue };
                if j.store == 0 {
                    home = Some(j);
                } else if j.store == 1 {
                    backup = Some(j);
                }
            }
            (home, backup)
        };
        let g = GroupId(1);

        // Path A: Side(50) already verified on backup while Warm(45) is still
        // uploading; Snapshot(50) and Base(50) are held. When Warm(45) fails on
        // backup, neither Snapshot(50) nor Base(50) may release until Warm(45)
        // is healed, retried, and verified on backup.
        let mut c = core();
        let warm45_path = local_path(g, Kind::Warm, LogIndex(45));
        let (w45_h, w45_b) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Warm { index: LogIndex(45) },
            path: warm45_path.clone(),
            sum: Some((10, 1)),
        })));
        c.handle(CoreEvent::UploadDone { job: w45_h.expect("warm45 home"), result: Ok((10, 1)) });
        let (s50_h, s50_b) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Side { index: LogIndex(50), time: LogTime(100) },
            path: local_path(g, Kind::Sec, LogIndex(50)),
            sum: Some((20, 2)),
        })));
        c.handle(CoreEvent::UploadDone { job: s50_h.expect("side50 home"), result: Ok((20, 2)) });
        c.handle(CoreEvent::UploadDone { job: s50_b.expect("side50 backup"), result: Ok((20, 2)) });
        // Side(50) is verified on backup (backup_side_pending empty); Snapshot(50) and Base(50) wait on Warm(45).
        let (snap50_h, snap50_b_early) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Snapshot { index: LogIndex(50) },
            path: local_path(g, Kind::Snap, LogIndex(50)),
            sum: Some((30, 3)),
        })));
        assert!(snap50_b_early.is_none());
        c.handle(CoreEvent::UploadDone { job: snap50_h.expect("snap50 home"), result: Ok((30, 3)) });
        let (base50_h, base50_b_early) = split(c.handle(CoreEvent::MergeDone { group: g, result: Ok(Some(LogIndex(50))) }));
        assert!(base50_b_early.is_none());
        assert!(c.handle(CoreEvent::UploadDone { job: base50_h.expect("base50 home"), result: Ok((40, 4)) }).is_empty());

        let failed = c.handle(CoreEvent::UploadDone { job: w45_b.expect("warm45 backup"), result: Err("damaged".into()) });
        assert!(
            !failed.iter().any(|a| matches!(a, Action::Upload(j) if j.store == 1)),
            "failed Warm(45) must never release Snapshot(50) or Base(50) to backup: {failed:?}"
        );
        assert!(failed.contains(&Action::Heal { path: warm45_path.clone() }));

        let heal_acts = c.handle(CoreEvent::HealDone { path: warm45_path, result: Ok(()) });
        let (_, w45_b_retry) = split(heal_acts);
        let w45_b_retry = w45_b_retry.expect("HealDone must retry Warm(45) on backup");
        let released = c.handle(CoreEvent::UploadDone { job: w45_b_retry, result: Ok((10, 1)) });
        let mut snap50_b = None;
        let mut base50_b = None;
        for a in released {
            let Action::Upload(j) = a else { continue };
            if j.store != 1 {
                continue;
            }
            match j.what {
                UploadWhat::Engine(Uploaded::Snapshot { index: LogIndex(50) }) => snap50_b = Some(j),
                UploadWhat::Base(LogIndex(50)) => base50_b = Some(j),
                other => panic!("unexpected backup upload: {other:?}"),
            }
        }
        c.handle(CoreEvent::UploadDone { job: snap50_b.expect("Snapshot(50) released"), result: Ok((30, 3)) });
        assert_eq!(
            c.handle(CoreEvent::UploadDone { job: base50_b.expect("Base(50) released"), result: Ok((40, 4)) }),
            vec![Action::Cleanup { group: g, base: LogIndex(50) }]
        );
        assert_eq!(c.uploads_in_flight(), 0);

        // Path B: queue-full refusal of Warm(100) on backup_s3 must keep
        // Snapshot(120) held behind Warm(100) until Warm(100) is dispatched
        // and verified on backup.
        let mut c = Core::new(vec![DcId(1), DcId(2)], 4); // share = 2 per store
        c.handle(CoreEvent::EngineUp);
        let mut fillers = Vec::new();
        for i in 1..=2u64 {
            let (h, b) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
                group: GroupId(99),
                object: Uploaded::Warm { index: LogIndex(i) },
                path: local_path(GroupId(99), Kind::Warm, LogIndex(i)),
                sum: Some((10, i as u32)),
            })));
            c.handle(CoreEvent::UploadDone { job: h.expect("filler home"), result: Ok((10, i as u32)) });
            fillers.push(b.expect("filler backup"));
        }
        let (w100_h, w100_b) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Warm { index: LogIndex(100) },
            path: local_path(g, Kind::Warm, LogIndex(100)),
            sum: Some((10, 100)),
        })));
        assert!(w100_b.is_none(), "Warm(100) refused on full backup queue");
        c.handle(CoreEvent::UploadDone { job: w100_h.expect("warm100 home"), result: Ok((10, 100)) });
        let (snap120_h, snap120_b_early) = split(c.handle(CoreEvent::Engine(FromEngine::Upload {
            group: g,
            object: Uploaded::Snapshot { index: LogIndex(120) },
            path: local_path(g, Kind::Snap, LogIndex(120)),
            sum: Some((30, 120)),
        })));
        assert!(snap120_b_early.is_none(), "Snapshot(120) must be held behind refused Warm(100)");
        c.handle(CoreEvent::UploadDone { job: snap120_h.expect("snap120 home"), result: Ok((30, 120)) });

        // First filler completes -> Warm(100) dispatches first, never Snapshot(120).
        let after_f1 = c.handle(CoreEvent::UploadDone { job: fillers.remove(0), result: Ok((10, 1)) });
        assert!(
            !after_f1.iter().any(|a| matches!(a, Action::Upload(j) if j.store == 1 && matches!(j.what, UploadWhat::Engine(Uploaded::Snapshot { .. })))),
            "Snapshot(120) must not dispatch before Warm(100): {after_f1:?}"
        );
        let (_, w100_b_dispatched) = split(after_f1);
        let w100_b_dispatched = w100_b_dispatched.expect("Warm(100) must dispatch when first slot opens");
        assert_eq!(w100_b_dispatched.what, UploadWhat::Engine(Uploaded::Warm { index: LogIndex(100) }));

        // Second filler completes -> Snapshot(120) still waits while Warm(100) is in flight.
        let after_f2 = c.handle(CoreEvent::UploadDone { job: fillers.remove(0), result: Ok((10, 2)) });
        assert!(
            !after_f2.iter().any(|a| matches!(a, Action::Upload(j) if j.store == 1)),
            "Snapshot(120) must still wait while Warm(100) is in flight: {after_f2:?}"
        );

        // Warm(100) finishes -> Snapshot(120) now releases to backup.
        let (_, snap120_b) = split(c.handle(CoreEvent::UploadDone { job: w100_b_dispatched, result: Ok((10, 100)) }));
        let snap120_b = snap120_b.expect("Snapshot(120) releases once Warm(100) succeeds");
        assert_eq!(snap120_b.what, UploadWhat::Engine(Uploaded::Snapshot { index: LogIndex(120) }));
        c.handle(CoreEvent::UploadDone { job: snap120_b, result: Ok((30, 120)) });
        assert_eq!(c.uploads_in_flight(), 0);
    }
}
