//! Messages between an engine process and its local helper process.
//!
//! The engine never talks to etcd or S3 itself: the helper (async, may use
//! threads) does, and tells the engine what it learned over a local TCP
//! connection. Encoded by `plinth-wire`.

use crate::cmd::{KeyMerge, ObjectRef, RunRef};
use crate::config::{FollowerApply, Voters};
use crate::{
    DcId, GroupId, LogIndex, LogTime, MapEpoch, MoveUnit, NodeId, VShardId,
};

/// The file in its data directory that a running engine holds locked (`flock`):
/// so the helper sees whether it is the engine's directory.
pub const ENGINE_LOCK: &str = "LOCK";

/// Most front doors a DC's discovery entry lists: enough to survive many
/// failed nodes, few enough that the entry stays small.
pub const FRONT_DOORS_MAX: usize = 16;

/// The room left on the disk that holds an engine's data directory, by its
/// helper's marks (docs/DESIGN.md, "A disk that fills up").
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum DiskSpace {
    /// Enough.
    #[default]
    Ok,
    /// Nothing new is placed on the engine.
    Low,
    /// The engine gives its leaderships away, and a group with too few
    /// voters below this level takes no new writes.
    Stop,
}

/// Helper -> engine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ToEngine {
    /// Full vshard map of one DC (this one and every other DC, so the
    /// outbox can reach keys homed elsewhere). Sent on connect and after
    /// every change.
    Map {
        /// Which DC's map.
        dc: DcId,
        /// Map version (the highest epoch in it).
        epoch: MapEpoch,
        /// (vshard, owning group, epoch of that entry), sorted by vshard, all vshards.
        entries: Vec<(VShardId, GroupId, MapEpoch)>,
    },
    // CONTRACT: added (a map change sends only what changed).
    /// Entries of one DC's map that changed since the last `Map` or
    /// `MapChanges` of that DC on this connection (an entry that went away
    /// is sent as a whole `Map`). Refused without an earlier `Map`. Of each
    /// vshard's entries the engine goes by the one with the highest epoch, here
    /// as in `Map` (`FromEngine::NewerMap`).
    MapChanges {
        /// Which DC's map.
        dc: DcId,
        /// Map version after the changes (the highest epoch in it).
        epoch: MapEpoch,
        /// (vshard, owning group, epoch of that entry), changed ones only.
        entries: Vec<(VShardId, GroupId, MapEpoch)>,
    },
    /// Address of a peer engine process. The engine's own too: it tells
    /// other DCs' engines where to answer it.
    PeerAddr {
        /// Process.
        node: NodeId,
        /// "host:port".
        addr: String,
    },
    /// Voters of a group (of any DC; group ids are unique across DCs). Sent for every group on
    /// connect and after every change, so the outbox can find the leader of
    /// a destination group this node is not a member of.
    Members {
        /// The group's DC.
        dc: DcId,
        /// Group.
        group: GroupId,
        /// Its voters.
        voters: Vec<NodeId>,
    },
    /// An uploaded file was verified in S3.
    Verified {
        /// Group.
        group: GroupId,
        /// What was verified.
        object: Uploaded,
        /// In which DC's S3.
        dc: DcId,
    },
    /// A file the engine asked for is now on local disk.
    Fetched {
        /// From `FromEngine::Fetch`.
        request: u64,
        /// Relative path, or the error.
        result: Result<String, String>,
        // CONTRACT: added (whole snapshot chains): the base's index.
        /// A snapshot fetch: the index the fetched base covers, the first
        /// snapshot index at or above the one asked for (the engine
        /// restores it and replays the log after it). `None` otherwise.
        covers: Option<LogIndex>,
    },
    /// An operator or orchestration step.
    Admin(Admin),
    // CONTRACT: added (the applied-change feed).
    /// The answer to `FromEngine::NextSegment`: the segment's index, `None`
    /// if there is none (yet), or why it could not be looked up.
    NextSegment {
        /// From `FromEngine::NextSegment`.
        request: u64,
        /// The next segment, or the error.
        result: Result<Option<LogIndex>, String>,
    },
    // CONTRACT: added (fd cache). Sent by the helper after it creates,
    // replaces (rename over) or removes a file in the engine's data
    // directory: uploads installed on other voters, keeper downloads,
    // merged runs, run drops. Not needed for `fetch/<request>` (answered
    // by `Fetched`). The engine drops a cached read handle of `path`, so it
    // never keeps reading a file replaced underneath it. A notice lost
    // with the connection is covered: the engine drops every cached handle
    // when a helper connects.
    /// A file in the data directory was created, replaced or removed by the helper.
    FileChanged {
        /// Relative path.
        path: String,
    },
    /// The file of `FromEngine::Damaged` is damaged, and no copy to put in
    /// its place was found: another member should lead its group. It holds
    /// a copy, or writes the file again from the log.
    NotHealed {
        /// Relative path.
        path: String,
        /// Why there is no copy.
        why: String,
    },
    /// Every store holds what is whole here of the history files of the
    /// group of `FromEngine::Leaving`: they may go.
    Stored {
        /// From the question.
        request: u64,
    },
    /// A peer engine process left every DC's view: drop its link and what
    /// is queued for it. A peer that comes back gets a new `PeerAddr`.
    PeerGone {
        /// Process.
        node: NodeId,
    },
    /// The helper is up and its etcd registration was renewed lately: sent
    /// about every second. A 1-voter engine that got none for more than
    /// `silence_ms`, whatever else came, fences itself: it serves nothing,
    /// proposes nothing and uploads nothing until a fresh `Map` of its DC,
    /// sent on a new connection (`docs/DESIGN.md`, "Self-fence"). 0: never.
    KeepAlive {
        /// The silence after which the engine fences itself.
        silence_ms: u64,
    },
    /// The helper reached etcd and the home S3 store lately: sent about every
    /// second. An engine that got none for `UNFIT_MS` (`plinth_node`) hands its
    /// leaderships to engines that do: it works with old members and an old map,
    /// or no snapshot of its groups is stored and no member trims its log.
    InTouch,
    // CONTRACT: added (RAM cache, owner Q14).
    /// Answer to `FromEngine::DrainKeys`: keys of `group` whose newest
    /// record in the local snapshot files refers to one of the files asked
    /// for, after the `after` asked for, at most the `max` asked for, in
    /// unit order (vshard, key). The leader reads back those out of RAM, so
    /// its reindex jobs move them out of the draining files.
    DrainKeys {
        /// Group.
        group: GroupId,
        /// The keys found.
        keys: Vec<crate::Key>,
    },
    /// The job of `FromEngine::IndexRuns` left these keys out: they could not
    /// be built. The leader lists them again after a while only, so they
    /// hold back no other key.
    IndexRunsFailed {
        /// Group.
        group: GroupId,
        /// The keys. Empty: the job failed by no key's fault.
        keys: Vec<crate::Key>,
        /// No `Admin::IndexMerge` follows: the job is over.
        over: bool,
    },
    /// The answer to `FromEngine::Discover`: the front doors of `dc` from
    /// its discovery entry (node, peer address). Empty: no entry, or
    /// discovery could not be read; the engine asks again later.
    Dc {
        /// The DC.
        dc: DcId,
        /// Its front doors.
        doors: Vec<(NodeId, String)>,
    },
    /// The room on the engine's disk: sent on every connection and at each
    /// change. An engine keeps the last one while its helper is away.
    DiskSpace(DiskSpace),
}

// CONTRACT: added (typed outcome of `FromEngine::AdminDone`).
/// Why an admin step was not done.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdminError {
    /// Not done, and this request never will be (refused, or dropped
    /// before it was proposed): retry or clean up.
    Refused(String),
    /// Proposed to the group's log, but leadership was lost before it
    /// applied: it may still apply through the next leader.
    Unknown(String),
}

/// Operator or orchestration steps. Each is idempotent and answered with
/// `FromEngine::AdminDone`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Admin {
    /// Bootstrap a new group with these voters (only on an empty member). A
    /// learner added to a running group starts with it too, with the
    /// members the change makes: it then takes the log from any entry.
    /// This, `JoinGroup` and `RestoreGroup` are done once they are on disk;
    /// a repeat before that is refused.
    CreateGroup {
        /// Group.
        group: GroupId,
        /// Voters.
        voters: Vec<NodeId>,
        /// Learners (standby DC).
        learners: Vec<NodeId>,
    },
    /// Join an existing group as an empty member. It knows no members, and
    /// never campaigns, until the leader names them: beside its log's first
    /// entry, or in a snapshot.
    JoinGroup {
        /// Group.
        group: GroupId,
    },
    /// Raft membership change, proposed by the leader. A new voter that does
    /// not hold the log is added as a learner first, and the change refused
    /// until it caught up: repeat it until it is done. A change is refused
    /// too if most of the voters it names did not answer the leader lately:
    /// the group could not go on.
    ChangeMembers {
        /// Group.
        group: GroupId,
        /// New voters.
        voters: Vec<NodeId>,
        /// New learners.
        learners: Vec<NodeId>,
    },
    /// Leadership transfer.
    TransferLeader {
        /// Group.
        group: GroupId,
        /// Target.
        to: NodeId,
    },
    /// Move step: freeze (proposed on the source group's leader).
    Freeze {
        /// Group.
        group: GroupId,
        /// Unit.
        unit: MoveUnit,
        /// The move's epoch (the one its `Activate` or `Unfreeze` uses):
        /// refused once the unit holds it or a later one.
        epoch: u64,
    },
    /// Restore step: freeze a key that a recorded move takes to another DC. The
    /// state this group was restored from may be from before that move, so
    /// nothing in it refuses the freeze (`MoveCmd::FreezeStray`).
    FreezeStray {
        /// Group.
        group: GroupId,
        /// The key.
        unit: MoveUnit,
        /// The move's epoch, as in `Freeze`.
        epoch: u64,
    },
    /// Move step: export the frozen unit to a local file and report it.
    /// An export still being written for another epoch refuses it: that
    /// file may lack writes the unit took between the two moves.
    Export {
        /// Group.
        group: GroupId,
        /// Unit.
        unit: MoveUnit,
        /// The move's epoch.
        epoch: u64,
    },
    /// Move step: import (on the target group's leader).
    Import {
        /// Group.
        group: GroupId,
        /// Unit.
        unit: MoveUnit,
        /// The uploaded export.
        object: ObjectRef,
    },
    /// Move step: activate after the swap.
    Activate {
        /// Group.
        group: GroupId,
        /// Unit.
        unit: MoveUnit,
        /// New epoch.
        epoch: u64,
    },
    /// Move step: release after the swap.
    Release {
        /// Group.
        group: GroupId,
        /// Unit.
        unit: MoveUnit,
        /// The unit's home DC from now on.
        home: DcId,
        /// The move's epoch: refused once the unit holds it or a later one.
        epoch: u64,
    },
    /// Move step: unfreeze after the abort swap.
    Unfreeze {
        /// Group.
        group: GroupId,
        /// Unit.
        unit: MoveUnit,
        /// New epoch.
        epoch: u64,
    },
    /// Move step: drop an inactive import after an abort.
    DropImport {
        /// Group.
        group: GroupId,
        /// Unit.
        unit: MoveUnit,
        /// The aborted move's epoch: refused once the unit holds it or a
        /// later one.
        epoch: u64,
    },
    // CONTRACT: added (item 38, live vshard moves; wire tag 12).
    /// Move step of a live vshard move: with no `base`, export the vshard
    /// while it is served (the base, a fuzzy copy: the delta resends
    /// every key changed after it began); with `base` (the uploaded base),
    /// export the frozen vshard's changes since that base (the delta).
    /// The leader refuses a delta for a base it did not export in this
    /// leadership, or whose changes it no longer tracks.
    ExportLive {
        /// Group.
        group: GroupId,
        /// Unit (a vshard).
        unit: MoveUnit,
        /// The move's epoch (as in `Export`).
        epoch: u64,
        /// The base the delta is against; `None`: export the base.
        base: Option<ObjectRef>,
    },
    // CONTRACT: added (item 38, live vshard moves; wire tag 13).
    /// Move step: apply a delta export to the inactive base (on the target
    /// group's leader; proposes `MoveCmd::ImportDelta`).
    ImportDelta {
        /// Group.
        group: GroupId,
        /// Unit (a vshard).
        unit: MoveUnit,
        /// The uploaded delta.
        object: ObjectRef,
        /// The move's epoch.
        epoch: u64,
    },
    // CONTRACT: per group (one file for many keys); since blocks
    // the file is a block file.
    /// Reindex step: the helper built a new block for every key of one
    /// `FromEngine::IndexRuns` into one block file, wrote it under the data
    /// directory at `merged.key` (`plinth_core::cold::FileId::key`) and verified it in
    /// S3. The leader proposes `cmd::IndexMerge`.
    IndexMerge {
        /// Group.
        group: GroupId,
        /// The block file.
        merged: ObjectRef,
        /// Per key: the runs folded (a prefix of its list, as received) and
        /// its head region's place in the file.
        keys: Vec<KeyMerge>,
    },
    // CONTRACT: added (restore of 1-voter groups; wire tag 14).
    /// Restore step, on the engine the helper picked: start `group`, a new
    /// group with this engine as its lone voter, from the snapshot at
    /// `index` of group `from`, whose voter is gone (`voters = 1`) or all of
    /// whose voters but this engine are (`voters = 3`, an operator's
    /// rescue). The helper stored that state in S3 as `group`'s base at
    /// `index` (`snapfile::regroup`); the leader fetches it, as after any
    /// trim. `voters = 1`: the engine persists a raft snapshot marker at
    /// `index` and a commit there. `voters = 3`: it takes over `from`'s log
    /// if it has it, dropped (`DropGroup`), and the log goes on from that
    /// snapshot: every entry in it is `group`'s; else a marker too. Refused
    /// while `from` is not dropped here yet. Done at once on an engine that
    /// has `group`.
    RestoreGroup {
        /// The new group.
        group: GroupId,
        /// The group it is restored from.
        from: GroupId,
        /// The snapshot index restored.
        index: LogIndex,
        /// The term of the old group's entry at `index`.
        term: u64,
    },
    // CONTRACT: added (restore of 1-voter groups; wire tag 15).
    /// Drop this engine's member of `group`, which was restored as group
    /// `to`: it stops at once, the marker `log/<group>.dropped` is written
    /// (it never starts again; its files stay for an operator, or for `to`
    /// to take its log over) and its files are closed. Done at once on an
    /// engine without `group`. Every engine gets it, and from then on
    /// hands its streams with `group` to `to` (`StreamEpoch::Retarget`).
    DropGroup {
        /// Group.
        group: GroupId,
        /// The group it was restored as.
        to: GroupId,
    },
    // CONTRACT: added (follower apply; wire tag 16).
    /// Set whether the group's followers apply its log
    /// (`GroupTune::followers`), proposed by the leader. Refused for an
    /// engine whose units can leave RAM (`Unit::EVICT`): its followers
    /// keep the log only.
    SetFollowers {
        /// Group.
        group: GroupId,
        /// The new setting.
        mode: FollowerApply,
    },
    // CONTRACT: added (read replicas; wire tag 17).
    /// Set how many read replicas the group wants (`GroupTune::replicas`),
    /// proposed by the leader. The planner adds or removes learners on
    /// read-only engines to match. Refused for an engine whose units can
    /// leave RAM (`Unit::EVICT`).
    SetReplicas {
        /// Group.
        group: GroupId,
        /// Read replicas wanted (0: none).
        count: u8,
    },
    /// Move step: has the group `unit` at `epoch` or later, where the loss of
    /// one engine cannot take it? A group of several voters has once that is
    /// committed; one of a single voter once a stored snapshot holds the unit.
    /// The first ask has it take one at once. Refused until then: ask again.
    /// The group that had the unit before keeps its copy until this is done.
    Kept {
        /// Group.
        group: GroupId,
        /// Unit.
        unit: MoveUnit,
        /// The epoch of the map or directory that names the group.
        epoch: u64,
    },
}

impl Admin {
    /// The group the step is about.
    pub fn group(&self) -> GroupId {
        match self {
            Admin::CreateGroup { group, .. }
            | Admin::JoinGroup { group }
            | Admin::RestoreGroup { group, .. }
            | Admin::DropGroup { group, .. }
            | Admin::ChangeMembers { group, .. }
            | Admin::TransferLeader { group, .. }
            | Admin::Freeze { group, .. }
            | Admin::FreezeStray { group, .. }
            | Admin::Export { group, .. }
            | Admin::Import { group, .. }
            | Admin::Activate { group, .. }
            | Admin::Release { group, .. }
            | Admin::Unfreeze { group, .. }
            | Admin::DropImport { group, .. }
            | Admin::ExportLive { group, .. }
            | Admin::ImportDelta { group, .. }
            | Admin::IndexMerge { group, .. }
            | Admin::SetFollowers { group, .. }
            | Admin::SetReplicas { group, .. }
            | Admin::Kept { group, .. } => *group,
        }
    }

    /// A step that ends a move, for group `to` in place of the one it names
    /// (that one was restored as `to`). Other steps stay as they are: a move
    /// does not go on with a restored group, which may lack the import. An
    /// `Activate` of a vshard would make a new, empty one there.
    pub fn for_group(mut self, to: GroupId) -> Self {
        if let Admin::Release { group, .. } | Admin::Unfreeze { group, .. } | Admin::DropImport { group, .. } = &mut self {
            *group = to;
        }
        self
    }
}

/// A file the engine wrote and the helper uploads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Uploaded {
    /// Snapshot covering the log up to `index`.
    Snapshot {
        /// Covered index.
        index: LogIndex,
    },
    /// Closed warm segment opened by the slice at log `index`.
    Warm {
        /// The segment's first slice's index.
        index: LogIndex,
    },
    /// Move export.
    Export {
        /// Unit.
        unit: MoveUnit,
    },
    // CONTRACT: added (side data).
    /// The side part of the snapshot at `index` (engine per-key side state).
    /// Written and verified before that snapshot is uploaded.
    Side {
        /// The snapshot's index.
        index: LogIndex,
        /// Log time of the snapshot: the helper deletes a part once a
        /// verified newer one is more than 8 days of log time younger.
        time: LogTime,
    },
}

/// Engine -> helper.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FromEngine {
    /// Sent on connect: who this is.
    Hello {
        /// This process.
        node: NodeId,
        /// Its `EngineConfig::voters`.
        voters: Voters,
    },
    /// Answer of a 1-voter engine to each `ToEngine::KeepAlive`: from now on
    /// it fences itself after that silence, no longer after one it was told
    /// before.
    KeptAlive {
        /// From the keep-alive.
        silence_ms: u64,
    },
    /// Entries of this DC's map that the engine holds at a higher epoch than
    /// `ToEngine::Map` or `ToEngine::MapChanges` named, and goes by: an entry's
    /// epoch only rises, so etcd was put back from an older copy (or the
    /// helper's view lags behind). Please see that etcd has them.
    NewerMap {
        /// As in `ToEngine::Map`.
        entries: Vec<(VShardId, GroupId, MapEpoch)>,
    },
    /// A closed file is ready to upload.
    Upload {
        /// Group.
        group: GroupId,
        /// What it is.
        object: Uploaded,
        /// Relative path under the data directory.
        path: String,
        /// Length and CRC32C of the file. `None`: a closed segment that is
        /// damaged here, as the engine found it at its start: S3 may lack
        /// it. `ToEngine::Verified` once S3 has it, by another member's
        /// copy too.
        sum: Option<(u64, u32)>,
    },
    /// Please download an object to local disk.
    Fetch {
        /// Echoed in `ToEngine::Fetched`.
        request: u64,
        /// Group.
        group: GroupId,
        /// What.
        object: Uploaded,
        /// The exact S3 object when the engine knows it (imports).
        key: Option<ObjectRef>,
    },
    /// A read of this file under the data directory found damage: please
    /// check it whole, put a good copy in its place if it is damaged, and
    /// answer `ToEngine::FileChanged`, or `ToEngine::NotHealed`. Asked again
    /// while its reads fail.
    Damaged {
        /// Relative path.
        path: String,
    },
    /// This engine is no member of `group` any more and is to remove its
    /// files. A segment or block file here may be the last copy of one that
    /// a store lost: please send each store what it lacks, and answer
    /// `ToEngine::Stored`. Asked again until answered.
    Leaving {
        /// The engine's id for the question.
        request: u64,
        /// Group.
        group: GroupId,
    },
    /// Periodic status, once per second.
    Status(Vec<GroupStatus>),
    // CONTRACT: changed: a reindex job.
    /// Leader: please reindex each listed key: fold its runs, oldest first
    /// (its block first, if it has one, then its slice runs), into a new
    /// block (`the engine's block builder`), every key into one
    /// block file named by `gen` (`plinth_core::cold::FileId`), and answer with
    /// `Admin::IndexMerge`, and `ToEngine::IndexRunsFailed` for the keys left
    /// out. Repeated until applied; the helper runs one job per group at a
    /// time.
    IndexRuns {
        /// Group.
        group: GroupId,
        /// The leader's last applied entry when it listed the job: orders
        /// the group's block files (`plinth_core::cold::FileId::gen`).
        gen: LogIndex,
        /// Sizes and windows for the builder (`block::Limits`).
        limits: BlockLimits,
        /// Gens of this group's block files to empty: the builder rewrites
        /// their pages into the new file (`block::BlockInput::drain`;
        /// `State::cold_jobs_due`). Sorted.
        drain: Vec<LogIndex>,
        /// Per key, its runs from the first one, oldest first; a key in
        /// `carry` lists only the slice runs to carry. The node may cut a
        /// list's tail (runs past the writer's synced end of the open
        /// segment), never its start.
        jobs: Vec<(crate::Key, Vec<RunRef>)>,
        // CONTRACT: added (`State::cold_jobs_due`).
        /// Keys of `jobs` whose runs are carried, not folded: each listed
        /// run is copied into the block file as it is, with the warm record
        /// it names (`the engine's `carry_run``), and answered in
        /// `KeyMerge::carried`. Sorted.
        carry: Vec<crate::Key>,
    },
    // CONTRACT: added (RAM cache, owner Q14).
    /// Leader with a RAM cache (`Unit::EVICT`): keys referring to the
    /// draining block files `files` left RAM, so their reindex jobs are not
    /// listed. Please scan the group's local snapshot files (the newest
    /// base and the deltas after it, newest record per key,
    /// `EngineFiles::unit_cold_files`) and answer `ToEngine::DrainKeys`.
    DrainKeys {
        /// Group.
        group: GroupId,
        /// The draining files (at most `DRAIN_ASK_FILES`).
        files: Vec<crate::cold::FileId>,
        /// The most keys to answer with.
        max: u32,
        /// Only keys after this one in unit order (vshard, key): the last
        /// key of a full answer before (`None`: from the first).
        after: Option<crate::Key>,
    },
    /// Leader: the block files of `group` that every member keeps a copy of,
    /// sorted, as its state tells: when it begins to lead, then once an hour,
    /// a long list in parts. Any other file of the group from before `below`
    /// goes, here and on the other members: one that died and one of a job
    /// that never applied, however long S3, a member or a helper was away.
    KeptBlocks {
        /// Group.
        group: GroupId,
        /// A file from there on (`plinth_core::cold::FileId::gen`) may be of
        /// a job the list knows nothing of: the last entry applied when it
        /// began, or the job that ran then. The helper lowers it to the gen
        /// of a job of an earlier leadership that it still runs.
        below: LogIndex,
        /// The last file of the part before; `None`: the first part.
        after: Option<crate::cold::FileId>,
        /// The files.
        files: Vec<crate::cold::FileId>,
        /// Another part follows.
        more: bool,
    },
    // CONTRACT: added (the applied-change feed).
    /// Leader: please name the warm segment of `group` where a feed reader
    /// goes on after segment `after` (exclusive), and answer
    /// `ToEngine::NextSegment`: the first in the local `warm/<group>/`
    /// folder, without asking S3, if its header says that no feed record
    /// after `read` lies before it; else the lower of it and the first in
    /// S3 (the local folder may lack segments another leader closed). With `below`,
    /// only segments named below it (exclusive) count: a restored group
    /// reads its old group's segments only up to its restore point.
    NextSegment {
        /// Echoed in `ToEngine::NextSegment`.
        request: u64,
        /// Whose segments.
        group: GroupId,
        /// Only segments named after this index (0: the first).
        after: LogIndex,
        /// The last feed record the reader has read (0: none).
        read: LogIndex,
        /// Only segments named below this index.
        below: Option<LogIndex>,
    },
    /// Look up another DC's discovery entry (`ToEngine::Dc`): asked the
    /// first time the engine needs that DC, and again when every front
    /// door it was given failed (`fresh`: read it again, not the cache).
    Discover {
        /// The DC.
        dc: DcId,
        /// Skip the helper's cache.
        fresh: bool,
    },
    /// An admin step finished.
    AdminDone {
        /// Which step (echo of the request).
        admin: Admin,
        // CONTRACT: changed (typed outcome; was `Result<(), String>`).
        /// Result.
        result: Result<(), AdminError>,
    },
}

/// Draining files one `FromEngine::DrainKeys` names at most.
pub const DRAIN_ASK_FILES: usize = 64;

/// Sizes and windows of one reindex job (`the engine's limits`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlockLimits {
    /// The head region stays under this (`Tune::block_head_max`).
    pub head_max: u32,
    /// Pages are sealed at this size (`Tune::block_page_max`).
    pub page_max: u32,
    /// Update records older than this leave the block (the update window:
    /// `difference` from before it answers `TooLong`).
    pub pts_since: LogTime,
    /// Rows of the engine's first windowed kind older than this leave the
    /// block (`ShellEngine::BLOCK_WINDOWS_MS`).
    pub rid_since: LogTime,
    /// Rows of the engine's second windowed kind older than this leave the
    /// block.
    pub act_since: LogTime,
    // CONTRACT: added (compression).
    /// Sealed data pages are stored packed (LZ4) when that saves enough
    /// (`Tune::block_compress`).
    pub compress: bool,
}

/// One group as seen by this member.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupStatus {
    /// Group.
    pub group: GroupId,
    /// Raft role.
    pub role: Role,
    /// Raft term.
    pub term: u64,
    /// Commit index.
    pub commit: LogIndex,
    /// Applied index (0 on keepers).
    pub applied: LogIndex,
    /// First index still in the local log.
    pub first_index: LogIndex,
    /// Lowest learner match index (None = no learners).
    pub learner_match: Option<LogIndex>,
    /// True while loading state.
    pub loading: bool,
    /// Leader: commands applied in the last status interval (0 elsewhere).
    pub load: u32,
    /// Leader: the (at most 8) vshards with the most applied commands in the
    /// last status interval, most first.
    pub hot: Vec<(VShardId, u32)>,
    /// Leader: warm segments of this group (by first slice index) that hold
    /// outbox entries not yet delivered; the local archive keeps them.
    pub keep_warm: Vec<LogIndex>,
    /// Leader: every warm segment of this group named below this index is
    /// covered by blocks (`State::warm_floor`). `None` (other roles, or
    /// loading) is unknown: delete nothing by it.
    pub warm_floor: Option<LogIndex>,
    /// Leader with a RAM cache (`Unit::EVICT`): the oldest local snapshot
    /// file a unit read may still need. Pruning keeps every file at or
    /// above it. `None`: no cache, or not a leader (prune as before).
    pub snap_floor: Option<LogIndex>,
    /// Leader: the newest whole snapshot this leadership wrote here (`None`:
    /// none yet). This member restores from it, so the older snapshot files
    /// go, even while the stores have not verified it and the log still
    /// reaches back before them.
    pub snap_whole: Option<LogIndex>,
    /// Leader, at a slow cadence: the full current list of local block
    /// files of this group no block is in any more, past their grace
    /// (`State::block_files_dead`, paths under the data directory; possibly
    /// empty). `None`: not sent in this status (no change). Deleting is
    /// idempotent.
    pub dead_blocks: Option<Vec<String>>,
    /// `dead_blocks` goes on from the list in the statuses before: a long
    /// one comes in parts, each in its own status.
    pub dead_goes_on: bool,
    /// Leader: its trim tracker is full (the helper has not verified its
    /// uploads for a long time) and log trimming stopped. Operator action:
    /// fix the uploads, then transfer the group's leadership.
    pub trim_stopped: bool,
    // CONTRACT: added (: group sizing).
    /// Leader: bytes of state a new leader loads (`State::ram_bytes`); 0
    /// elsewhere. The planner keeps groups under `max_group_state_mib`.
    pub state_bytes: u64,
    // CONTRACT: added (periodic sync).
    /// This member restarted after a power loss in periodic-sync mode and
    /// has not caught up with a leader yet: its votes are weak.
    pub tail_guard: bool,
    /// Times since this process started that this member voted or led
    /// without proof that a quorum held every acknowledged write: its
    /// guard ran out before it caught up, or it won an election only with
    /// the votes of every member, some of which restarted after a power
    /// loss. Writes acked in the last `periodic_sync_ms` before two
    /// members lost power together may then be lost. Operator alarm.
    pub tail_unguarded: u32,
    // CONTRACT: added (follower apply, plinth 1.4).
    /// A follower that keeps its own copy of the state
    /// (`GroupTune::followers`): it writes the group's warm segments
    /// itself, so the keeper downloads none.
    pub applies: bool,
    /// Leader: read replicas the group wants (`GroupTune::replicas`; 0
    /// elsewhere).
    pub replicas: u8,
    /// Leader: the group's members, `None` while they change. The group
    /// decides who they are, and etcd's record follows. A copy that hears no
    /// leader: the members it knows. `None` elsewhere.
    pub members: Option<Members>,
    /// Leader: what is frozen for a move, a key to another DC or a vshard to
    /// another group, each with the epoch of that move. A key whose move was
    /// undone is served again.
    pub frozen: Vec<(MoveUnit, u64)>,
    /// Leader of a restored group: vshards it still has, from before the old
    /// group gave them away. It serves none. The planner has each let go once
    /// the group the map names has it for good (`Admin::Kept`).
    pub strays: Vec<VShardId>,
}

/// The members of a group, each list sorted.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Members {
    /// Voters.
    pub voters: Vec<NodeId>,
    /// Learners: read replicas, copies on their way in, and those of other
    /// DCs.
    pub learners: Vec<NodeId>,
}

/// Raft role of a member.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    /// Leader (applies, serves).
    Leader,
    /// Voter, stores the log only.
    Keeper,
    /// Hears no leader: a voter that asks for votes, or a copy that may not
    /// (its log, damaged perhaps, does not make it a voter).
    NoLeader,
    /// Non-voting standby-DC copy.
    Learner,
}
