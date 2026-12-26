//! The fake helper of each simulated node, the simulated S3 and etcd map,
//! bootstrap admin steps, the simulated shard mover, and the restore of a
//! 1-voter group as a new group on another engine.
//!
//! The mover moves vshards between groups of one DC and key homes between
//! DCs (the steps of `plinth-helper`'s `Mover` and
//! `HomeMover`, with the map or directory entry as the commit point), and
//! sometimes aborts a move on purpose. Group members change too: a voter
//! is removed and later added back (`ChangeMembers`).
//!
//! It speaks the real control protocol (`ToEngine`/`FromEngine` frames) so
//! the engine cannot tell it from the real helper. Like the real helper it
//! gives every engine the maps and group members of every DC, so outboxes
//! can deliver across DCs. It copies every uploaded snapshot and warm
//! segment to the group's other voters, as keepers' helpers download them
//! in production, and builds blocks with the real builder.

use plinth_core::engine::EngineFiles;
use crate::world::{addr, End, Event, World, SimEngine, SimMachine};
use plinth_core::engine::BlockDone;
use plinth_core::cmd::{KeyMerge, CarriedRun, ObjectRef, PagesFreed, RunFile, RunRef};
use plinth_core::config::FollowerApply;
use plinth_core::control::{Admin, AdminError, BlockLimits, FromEngine, GroupStatus, Role, ToEngine, Uploaded};
use plinth_core::io::{Input, Listener};
use plinth_core::limits::CLIENT_FRAME_MAX;
use crate::crash::Point;
use plinth_core::{Key, DcId, DirEpoch, GroupId, LeftKey, LogIndex, LogTime, MapEpoch, MoveUnit, NodeId, VShardId};
use plinth_core::cold::FileId;
use plinth_wire::{frame_into, FrameReader};
use rand::Rng;
use std::collections::{BTreeMap, BTreeSet};

/// A built key: head region offset and length, sealed page bytes, pages freed per file.
type BuiltKey = (u64, u64, u64, Vec<(FileId, u64)>);

const MS: u64 = 1_000_000;
/// How long one move step may take before the mover is treated as crashed.
const STEP_TIMEOUT: u64 = 20_000 * MS;
/// Share of moves the mover aborts on purpose at the commit point.
const ABORT_SHARE: f64 = 0.2;
/// Share of vshard moves that move live (the rest freeze first).
const LIVE_SHARE: f64 = 0.75;
/// At most this many member changes per run.
const MAX_MEMBER_CHANGES: u32 = 3;
/// A voter that still leads this long into its removal is asked to hand
/// leadership over (an engine may refuse to remove its leader).
const TRANSFER_AFTER: u64 = 2_000 * MS;

/// One node's fake helper.
pub(crate) struct HelperState {
    /// Current control connection (helper side).
    pub conn: Option<u64>,
    frames: FrameReader,
    /// The engine said hello on `conn`.
    pub ready: bool,
    /// Raft role per group from the last status.
    pub roles: BTreeMap<GroupId, Role>,
    /// The last full status per group.
    pub status: BTreeMap<GroupId, GroupStatus>,
    /// When it came on `conn`.
    pub status_at: Option<u64>,
    /// Per group, the files so far of a `FromEngine::KeptBlocks` whose other
    /// parts are still coming.
    kept: BTreeMap<GroupId, Vec<FileId>>,
}

impl Default for HelperState {
    fn default() -> Self {
        Self {
            conn: None,
            frames: FrameReader::new(CLIENT_FRAME_MAX),
            ready: false,
            roles: BTreeMap::new(),
            status: BTreeMap::new(),
            status_at: None,
            kept: BTreeMap::new(),
        }
    }
}

/// An admin step sent until a member reports it done.
pub(crate) struct AdminTask {
    admin: Admin,
    nodes: Vec<usize>,
    /// Every node must report it (group creation), not just one (leader steps).
    every_node: bool,
    /// Part of cluster bootstrap (group creation, first activation).
    bootstrap: bool,
    done_nodes: BTreeSet<usize>,
    done: bool,
    /// Last refusal noted (trace aid: each new error text is noted once).
    last_err: Option<String>,
}

/// How an engine refuses to freeze a unit it has nothing of, or only an
/// import from another move (`cluster::CAME`).
const NOT_FROZEN: [&str; 3] = ["unknown vshard", "WrongDc", "cannot be frozen"];

/// How it refuses to freeze a leaving key that it does not have
/// (`restore::freeze_leaving_keys`).
const NOT_THERE: [&str; 4] = ["stale freeze", "WrongDc", "cannot be frozen", "Moved {"];

/// Stage of the simulated move.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stage {
    /// Live vshard moves (item 38): the base, copied while served...
    Base,
    UploadBase,
    ImportBase,
    Freeze,
    /// ...then, frozen, only what changed since the base.
    Delta,
    UploadDelta,
    ImportDelta,
    Export,
    Upload,
    Import,
    Swap,
    Activate,
    /// The source releases the unit once the target has it for good.
    Kept,
    Release,
    Unfreeze,
    DropImport,
    /// Committed, and the target group was lost: whether the group it is
    /// restored as has what the move brought...
    Came,
    /// ...then it has to serve the unit before the source releases it.
    Serve,
}

/// The move in progress: a vshard between two groups of one DC, or a
/// key's home between two DCs.
pub(crate) struct SimMove {
    unit: MoveUnit,
    /// The DC the unit leaves (a vshard stays in it).
    src_dc: DcId,
    /// The DC the unit goes to (`src_dc` for a vshard).
    dst_dc: DcId,
    from: GroupId,
    to: GroupId,
    /// The map entry's epoch (vshard) or directory entry's epoch (key)
    /// when the move started; later that of the restore it goes on from.
    epoch: u64,
    /// The epoch it started from: that of its import.
    began: u64,
    stage: Stage,
    object: Option<ObjectRef>,
    /// A live vshard move's uploaded base (its delta is against it).
    base: Option<ObjectRef>,
    /// When the source froze (item 38: the pause runs to the activation).
    frozen_at: Option<u64>,
    /// The group its source was restored as froze the key too, or the target
    /// its old copy.
    refrozen: bool,
    /// The target, a restored group, holds no import but a copy from before
    /// it gave the unit away once.
    old_copy: bool,
    /// A live vshard move (base, freeze, delta); otherwise frozen first
    /// and exported whole (every key move, some vshard moves).
    live: bool,
    stage_started: u64,
    task: Option<usize>,
}

impl SimMove {
    #[cfg(test)]
    pub(crate) fn stage(&self) -> Stage {
        self.stage
    }
}

/// Where a move stands, from the map (vshard) or directory (key) alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Commit {
    /// Still at the source at the old epoch: not committed.
    Before,
    /// Swapped to the target: committed.
    Moved,
    /// Swapped back to the source at the next epoch: aborted.
    Aborted,
    /// As `Moved`, and the target was lost: this group, which it is restored
    /// as, serves the unit from this epoch on.
    MovedTo(GroupId, u64),
    /// As `Aborted`: at this group, which the source was restored as, at
    /// this epoch.
    AbortedTo(GroupId, u64),
    /// Anything else (another move changed it).
    Unknown,
}

/// A read replica change in progress (`World::drive_replicas`): the
/// setting and the start of the group on each added replica, then the
/// members changed to `learners`.
pub(crate) struct ReplicaChange {
    group: GroupId,
    learners: Vec<usize>,
    changing: bool,
    tasks: Vec<usize>,
    started: u64,
}

/// With `Extra::copies`: a change of read replicas is given up after this
/// long, as the planner does, and tried again (the group's voters may have
/// changed under it).
const REPLICA_CHANGE_MAX: u64 = 20_000 * MS;
/// Log time the sim's S3 keeps snapshots for (ms): two at the default
/// interval.
const STORED_KEEP_MS: u64 = 10_000;

/// A member change in progress: one voter is removed, then added back.
pub(crate) struct MemberChange {
    group: GroupId,
    /// The voter removed (node index).
    victim: usize,
    /// The voters before the change (restored at the end).
    full: Vec<usize>,
    stage: MemberStage,
    stage_started: u64,
    task: Option<usize>,
}

/// Steps of a member change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MemberStage {
    /// `ChangeMembers` without the victim.
    Remove,
    /// The group runs without it until this time.
    Hold(u64),
    /// `JoinGroup` on the victim (it may have kept the group's state).
    Join,
    /// `ChangeMembers` with every voter again.
    AddBack,
}

/// The restore of a 1-voter group as a new group on another engine, the
/// steps of `plinth-helper`'s `restore` after its claim: the new group's
/// base, the fence, its start on the new engine, then its vshards.
pub(crate) struct SimRestore {
    from: GroupId,
    to: GroupId,
    /// The new group's engine.
    node: usize,
    stage: RestoreStage,
    /// The admin steps of the stage.
    tasks: Vec<usize>,
}

/// A vshard that a restored group still has and another serves
/// (`GroupStatus::strays`), on its way out as the planner's `settle_strays`
/// has it.
pub(crate) struct SimStray {
    /// The map entry its steps are for.
    at: (GroupId, MapEpoch),
    /// The step asked for: whether that group has the vshard for good, then
    /// that this one lets it go.
    task: usize,
}

/// Steps of a restore.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RestoreStage {
    /// Store the new group's base at the old group's newest snapshot in
    /// S3, then fence the old group.
    Base,
    /// `RestoreGroup` on the new engine.
    Start,
    /// The key whose move out of the DC is not over is frozen there
    /// (`restore::freeze_leaving_keys`).
    Hold,
    /// The old group's vshards at the next epoch in the new group, each
    /// served from its `Unfreeze`.
    Serve,
}

/// True if warm segment `bytes` hold a feed record.
fn holds_feed(bytes: &[u8]) -> bool {
    let mut at = 0;
    while let Some(Ok(f)) = plinth_state::feed::next_frame(bytes, at) {
        if f.payload.first() == Some(&plinth_state::feed::REC_FEED) {
            return true;
        }
        at += f.frame.len();
    }
    false
}

/// What every key of one reindex job is built with.
#[derive(Clone, Copy)]
pub(crate) struct Job<'a> {
    group: GroupId,
    limits: BlockLimits,
    /// Gens of the group's block files to empty (`IndexRuns::drain`).
    drain: &'a [LogIndex],
}

/// Path of a run's file under a data directory.
fn run_path(run: &RunRef) -> String {
    match &run.file {
        RunFile::Warm { group, seg } => format!("warm/{}/{:020}.seg", group.0, seg.0),
        RunFile::Merged(o) => o.key.clone(),
        RunFile::Carried(c) => c.file.key.clone(),
    }
}

/// The DC a group id names. Every group the simulator makes is in a DC's
/// range, so a group outside every range is a bug of the test.
pub(crate) fn dc_of(group: GroupId) -> DcId {
    group.dc().unwrap_or_else(|| panic!("group {} is in no DC's range", group.0))
}

/// S3 key of an uploaded object (`<dc>/<group>/<kind>/<index:020>`), the
/// DC taken from the group id.
pub(crate) fn object_key<E: SimEngine>(group: GroupId, object: &Uploaded, map_epoch: u64) -> String {
    let dc = dc_of(group);
    match object {
        Uploaded::Snapshot { index } => format!("{}/{}/snap/{:020}", dc.0, group.0, index.0),
        Uploaded::Warm { index } => format!("{}/{}/warm/{:020}", dc.0, group.0, index.0),
        Uploaded::Export { unit } => export_key::<E>(dc, *unit, map_epoch),
        Uploaded::Side { index, time } => format!("{}{:020}", side_prefix(group, *index), time.0),
    }
}

/// The group of the history file at `path` (`<kind>/<group>/<name>`).
pub(crate) fn group_of(path: &str) -> Option<GroupId> {
    let mut parts = path.split('/');
    let kind = parts.next()?;
    let group = parts.next()?.parse().ok().map(GroupId)?;
    ["warm", "runs", "snap"].contains(&kind).then_some(group)
}

/// S3 key prefix of the side part of the snapshot at `index`.
pub(crate) fn side_prefix(group: GroupId, index: LogIndex) -> String {
    format!("{}/{}/sec/{:020}-", dc_of(group).0, group.0, index.0)
}

/// S3 key of an export (`move/<unit>/<epoch>`). Each DC has its
/// own S3 in production; the sim keeps all of them in one map, so the key
/// starts with a `dc<id>:` bucket name (vshard ids repeat per DC).
/// A key's export names the key by its kind's letter where the engine has
/// one (`u4`), else by the kind's number (`k7.4`).
pub(crate) fn export_key<E: SimEngine>(dc: DcId, unit: MoveUnit, epoch: u64) -> String {
    match unit {
        MoveUnit::VShard(v) => format!("dc{}:move/v{}/{epoch}", dc.0, v.0),
        MoveUnit::Key(b) => match E::kind_letter(b.kind) {
            Some(letter) => format!("dc{}:move/{letter}{}/{epoch}", dc.0, b.id),
            None => format!("dc{}:move/k{}.{}/{epoch}", dc.0, b.kind, b.id),
        },
    }
}

impl<M: SimMachine, E: SimEngine> World<M, E> {
    // ----- control connection -------------------------------------------

    pub(crate) fn helper_connect(&mut self, i: usize) {
        if self.helpers[i].conn.is_some() || !self.node_up(i) {
            return;
        }
        let (h, e) = self.new_link(End::Helper(i), End::Node(i));
        let at = self.now + self.net_delay(i);
        self.input_at(i, at, Input::Accepted { conn: plinth_core::io::ConnId(e), listener: Listener::Control });
        self.set_next_at(h, at);
        self.set_next_at(e, at);
        let state = &mut self.helpers[i];
        state.conn = Some(h);
        state.frames = FrameReader::new(CLIENT_FRAME_MAX);
        state.ready = false;
        state.status_at = None;
        state.kept.clear();
    }

    pub(crate) fn helper_net(&mut self, i: usize, conn: u64, data: Option<Vec<u8>>) {
        if self.helpers[i].conn != Some(conn) {
            return;
        }
        let Some(data) = data else {
            self.helpers[i].conn = None;
            self.helpers[i].ready = false;
            self.helpers[i].status_at = None;
            let d = self.rng.gen_range(10..60) * MS;
            self.schedule_in(d, Event::HelperConnect { node: i });
            return;
        };
        self.helpers[i].frames.push(&data);
        loop {
            // Decoded before handling: the payload borrows the reader.
            let next = self.helpers[i].frames.next_payload().map(|p| p.map(plinth_wire::from_bytes::<FromEngine>));
            match next {
                Ok(Some(decoded)) => match decoded {
                    Ok(msg) => self.on_from_engine(i, msg),
                    Err(e) => {
                        self.note(format!("helper {}: bad frame from engine: {e:?}", i + 1));
                        self.close(conn);
                        return;
                    }
                },
                Ok(None) => return,
                Err(e) => {
                    self.note(format!("helper {}: frame error {e:?}", i + 1));
                    self.close(conn);
                    return;
                }
            }
        }
    }

    pub(crate) fn helper_send(&mut self, i: usize, msg: &ToEngine) {
        let Some(conn) = self.helpers[i].conn else { return };
        let mut bytes = Vec::new();
        frame_into(&plinth_wire::to_bytes(msg), &mut bytes);
        self.send(conn, bytes);
    }

    fn on_from_engine(&mut self, i: usize, msg: FromEngine) {
        match msg {
            // It answers keep-alives, which are not simulated.
            FromEngine::KeptAlive { .. } => {}
            // This etcd is never put back from an older copy.
            FromEngine::NewerMap { .. } => {}
            FromEngine::Hello { .. } => {
                self.helpers[i].ready = true;
                // Its own DC only, as the real helper: no other DC's map,
                // members, addresses or restores (docs/SCALE.md).
                let own = self.node_dc(i);
                // Before the map, as the real helper: a restored group's
                // old member drops it before it serves anything.
                let drops: Vec<ToEngine> =
                    self.restored.iter().filter(|(g, _)| g.is_in(own)).map(|(g, to)| ToEngine::Admin(Admin::DropGroup { group: *g, to: *to })).collect();
                for d in &drops {
                    self.helper_send(i, d);
                }
                let map = self.map_message(own);
                self.helper_send(i, &map);
                let members: Vec<ToEngine> = self
                    .groups
                    .iter()
                    .filter(|(g, _)| self.group_dc.get(g) == Some(&own))
                    .map(|(g, voters)| ToEngine::Members {
                        dc: self.group_dc.get(g).copied().unwrap_or(DcId(1)),
                        group: *g,
                        voters: self.node_ids(voters),
                    })
                    .collect();
                for m in &members {
                    self.helper_send(i, m);
                }
                let addrs: Vec<ToEngine> =
                    (0..self.nodes.len()).filter(|j| self.node_dc(*j) == own).map(|j| ToEngine::PeerAddr { node: self.node_id(j), addr: addr(j, "peer") }).collect();
                for m in &addrs {
                    self.helper_send(i, m);
                }
                let room = self.nodes[i].room;
                self.helper_send(i, &ToEngine::DiskSpace(room));
            }
            FromEngine::Discover { dc, .. } => {
                let doors = self.discovery_entry(dc);
                self.helper_send(i, &ToEngine::Dc { dc, doors });
            }
            FromEngine::Upload { group, object, path, sum } => self.on_upload(i, group, object, &path, sum),
            FromEngine::Fetch { request, group, object, key } => self.on_fetch(i, request, group, &object, key),
            FromEngine::NextSegment { request, group, after, read, below } => {
                let result = Ok(self.next_segment(i, group, after, read, below));
                self.helper_send(i, &ToEngine::NextSegment { request, result });
            }
            FromEngine::Status(list) => {
                self.helper_send(i, &ToEngine::InTouch);
                for s in list.iter().filter(|s| s.role == Role::Leader) {
                    self.collect(i, s);
                }
                for s in &list {
                    self.prune_snapshots(i, s);
                }
                // As `homemove::frozen_for`: only a group that another was
                // restored as can have lost the step that ends a move.
                for (group, (unit, epoch)) in list.iter().flat_map(|s| s.frozen.iter().map(move |f| (s.group, *f))) {
                    let (dc, MoveUnit::Key(key)) = (self.node_dc(i), unit) else { continue };
                    let restored = self.restored.values().any(|to| *to == group);
                    if restored && !self.left.contains_key(&(dc, key)) && self.moving.as_ref().is_none_or(|m| m.unit != unit) {
                        self.note(format!("{unit:?} is frozen in group {} for a move that was undone: served again", group.0));
                        self.helper_send(i, &ToEngine::Admin(Admin::Unfreeze { group, unit, epoch }));
                    }
                }
                self.helpers[i].roles = list.iter().map(|s| (s.group, s.role)).collect();
                self.helpers[i].status = list.into_iter().map(|s| (s.group, s)).collect();
                self.helpers[i].status_at = Some(self.now);
            }
            FromEngine::AdminDone { admin, result } => match result {
                Ok(()) => {
                    // Applied; nobody learns it if the node crashes here.
                    if self.reach(i, Point::of_admin(&admin)) {
                        return;
                    }
                    if matches!(admin, Admin::IndexMerge { .. }) {
                        self.blocks.swaps += 1;
                    }
                    // As the real helper: the file announced next is this
                    // step's (named by the map's epoch before the move).
                    if let Admin::Export { unit, epoch, .. } | Admin::ExportLive { unit, epoch, .. } = &admin {
                        self.export_epochs.insert((i, *unit), epoch - 1);
                    }
                    // As the real helper: no status it shows is from before
                    // the change.
                    if let Admin::ChangeMembers { group, voters, learners } = &admin {
                        if let Some(m) = self.helpers[i].status.get_mut(group).and_then(|s| s.members.as_mut()) {
                            (m.voters, m.learners) = (voters.clone(), learners.clone());
                        }
                    }
                    self.admin_done(i, &admin);
                    self.copy_step_answered(i, &admin, true);
                }
                Err(e) => {
                    // As the real helper: a refused merge never applies, so
                    // its file is no state's; one whose outcome is not known
                    // may still apply through the next leader and stays. Only
                    // its own copy goes: the next leader may have made the
                    // same file, and that one is in use.
                    if let (Admin::IndexMerge { merged, .. }, AdminError::Refused(_)) = (&admin, &e) {
                        self.drop_file(i, &merged.key);
                    }
                    let why = match e {
                        AdminError::Refused(why) => why,
                        AdminError::Unknown(why) => format!("outcome not known: {why}"),
                    };
                    self.admin_refused(i, &admin, why);
                    self.copy_step_answered(i, &admin, false);
                }
            },
            FromEngine::KeptBlocks { group, below, after, files, more } => {
                let list = &mut self.helpers[i].kept;
                if after.is_none() {
                    list.insert(group, Vec::new());
                }
                // A list that began on another connection says nothing.
                let Some(kept) = list.get_mut(&group) else { return };
                kept.extend(files);
                if !more {
                    let kept = list.remove(&group).unwrap_or_default();
                    self.drop_unkept(i, group, below, &kept);
                }
            }
            FromEngine::IndexRuns { group, gen, limits, drain, jobs, carry } => self.on_index_runs(i, group, gen, limits, &drain, jobs, &carry),
            FromEngine::Leaving { request, group } => {
                self.store_again_from(i, group);
                self.helper_send(i, &ToEngine::Stored { request });
            }
            FromEngine::Damaged { path } => {
                self.blocks.named += 1;
                self.check_file(i, &path);
            }
            FromEngine::DrainKeys { group, files, max, after } => {
                let keys = self.drain_keys(i, group, (&files, after, max as usize)).unwrap_or_else(|| {
                    self.heal_snapshots(i, group);
                    Vec::new()
                });
                self.helper_send(i, &ToEngine::DrainKeys { group, keys });
            }
        }
    }

    /// As the real helper's `heal::heal`: node `i`'s file at `path`, which a
    /// read or its upload failed on, is replaced by S3's copy if it is
    /// damaged; with none there the engine is told, and the group's helpers
    /// store again what S3 lacks.
    fn check_file(&mut self, i: usize, path: &str) {
        let Some(group) = group_of(path) else { return };
        let whole = self.nodes[i].disk.read_whole(path).is_none_or(|b| b.is_ok_and(|b| self.is_whole(path, &b)));
        if whole {
            self.helper_send(i, &ToEngine::FileChanged { path: path.to_string() });
            return;
        }
        if let Some(bytes) = self.stored_copy(path) {
            self.note(format!("helper {}: {path} was damaged, replaced by S3's copy", i + 1));
            self.blocks.healed += 1;
            self.install(i, path, bytes);
            return;
        }
        self.note(format!("helper {}: {path} is damaged and S3 has no copy", i + 1));
        self.blocks.not_healed += 1;
        self.helper_send(i, &ToEngine::NotHealed { path: path.to_string(), why: "no copy".into() });
        self.store_again(group);
    }

    /// As the real helper's `heal::heal_into`: a job could not use node
    /// `i`'s file at `path`. If it is damaged S3's copy is put in its place;
    /// the engine is told of nothing else. False if it is damaged or gone
    /// and S3 has no copy.
    fn heal_job_file(&mut self, i: usize, path: &str) -> bool {
        let here = self.nodes[i].disk.read_whole(path);
        if here.as_ref().is_some_and(|b| b.as_ref().is_ok_and(|b| self.is_whole(path, b))) {
            return true;
        }
        let Some(bytes) = self.stored_copy(path) else { return false };
        if here.is_some() {
            self.note(format!("helper {}: {path} was damaged, replaced by S3's copy", i + 1));
            self.blocks.healed += 1;
            self.install(i, path, bytes);
        }
        true
    }

    /// As the real helper's `heal::heal_snapshots`.
    fn heal_snapshots(&mut self, i: usize, group: GroupId) {
        let dir = format!("snap/{}", group.0);
        for name in self.nodes[i].disk.list(&dir).unwrap_or_default() {
            if name.ends_with(".snap") || name.ends_with(".base") {
                self.heal_job_file(i, &format!("{dir}/{name}"));
            }
        }
    }

    /// Whether `bytes`, the history file at `path`, pass their own check.
    pub(crate) fn is_whole(&self, path: &str, bytes: &[u8]) -> bool {
        if let Some(id) = FileId::parse(path) {
            return (id.len, id.crc) == (bytes.len() as u64, crc32c::crc32c(bytes));
        }
        match path.rsplit('.').next() {
            Some("seg") => plinth_state::segment::closed(bytes).is_some(),
            Some("sec") => E::Files::verify_side(&mut &bytes[..]).is_ok(),
            Some("snap" | "base") => plinth_state::snapfile::verify(&mut &bytes[..]).is_ok(),
            _ => true,
        }
    }

    /// S3's copy of the history file at `path`: a base is merged again from
    /// the snapshots up to its index.
    pub(crate) fn stored_copy(&self, path: &str) -> Option<Vec<u8>> {
        if let Some(key) = self.s3_key(path) {
            return self.s3.get(&key).cloned();
        }
        let group = group_of(path)?;
        let (stem, kind) = path.rsplit('/').next()?.split_once('.')?;
        let index = LogIndex(stem.parse().ok()?);
        match kind {
            "snap" => self.s3.get(&object_key::<E>(group, &Uploaded::Snapshot { index }, 0)).cloned(),
            "base" => self.base_at(group, index).ok().filter(|(at, _)| *at == index).map(|(_, bytes)| bytes),
            _ => None,
        }
    }

    /// As the real helpers' `heal::store_again`, asked by one that found a
    /// file of `group` missing in S3: each voter stores what S3 lacks of its
    /// closed segments and block files.
    fn store_again(&mut self, group: GroupId) {
        // As `HelperCluster::store_again`: of a restored group too.
        for j in self.groups.get(&self.restored_as(group)).cloned().unwrap_or_default() {
            self.store_again_from(j, group);
        }
    }

    /// Node `j` stores what S3 lost of `group`: also as the real helpers'
    /// `heal::store_history`, before an engine that left removes its files.
    fn store_again_from(&mut self, j: usize, group: GroupId) {
        for top in ["warm", "runs"] {
            let dir = format!("{top}/{}", group.0);
            for path in self.nodes[j].disk.list(&dir).unwrap_or_default().into_iter().map(|name| format!("{dir}/{name}")) {
                let Some(key) = self.s3_key(&path).filter(|k| self.lost.contains(&path) && !self.s3.contains_key(k)) else { continue };
                let Some(Ok(bytes)) = self.nodes[j].disk.read_whole(&path) else { continue };
                if self.is_whole(&path, &bytes) {
                    self.note(format!("helper {}: {key} stored again", j + 1));
                    self.s3.insert(key, bytes);
                    self.lost.remove(&path);
                    self.blocks.stored_again += 1;
                }
            }
        }
    }

    /// The real helper's `jobs::drain_keys`: the keys whose newest record
    /// in node `i`'s local chain (its newest base, else its first delta,
    /// and the deltas after it) refers to one of `files`. None if the chain
    /// does not read.
    fn drain_keys(&self, i: usize, group: GroupId, ask: (&[FileId], Option<Key>, usize)) -> Option<Vec<Key>> {
        let dir = format!("snap/{}", group.0);
        let mut chain: Vec<(LogIndex, bool, String)> = self.nodes[i]
            .disk
            .list(&dir)
            .unwrap_or_default()
            .into_iter()
            .filter_map(|name| {
                let (stem, base) = match name.strip_suffix(".base") {
                    Some(stem) => (stem, true),
                    None => (name.strip_suffix(".snap")?, false),
                };
                Some((LogIndex(stem.parse().ok()?), base, format!("{dir}/{name}")))
            })
            .collect();
        chain.sort();
        if let Some(at) = chain.iter().rev().find(|(_, base, _)| *base).map(|(x, ..)| *x) {
            chain.retain(|(x, base, _)| if *base { *x == at } else { *x > at });
        }
        let bytes: Vec<Vec<u8>> = chain.iter().map(|(.., path)| self.nodes[i].disk.read_whole(path)?.ok()).collect::<Option<_>>()?;
        let Some((first, rest)) = bytes.split_first() else { return Some(Vec::new()) };
        let mut base = first.as_slice();
        let mut rest: Vec<&[u8]> = rest.iter().map(Vec::as_slice).collect();
        let mut deltas: Vec<&mut dyn std::io::Read> = rest.iter_mut().map(|r| r as &mut dyn std::io::Read).collect();
        plinth_state::snapfile::keys_referring::<E::Files>(group, &mut base, &mut deltas, ask).ok()
    }

    /// The real helper's reindex job (`jobs::reindex`), at once and with the
    /// same builder: build every key's block (or carry its runs:
    /// `carry`) into one block file named by `gen`, store it in S3 and then
    /// on every voter, and ask the leader to swap the keys built (failed
    /// ones left out). The engine repeats the request until a reindex
    /// applies.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn on_index_runs(
        &mut self,
        i: usize,
        group: GroupId,
        gen: LogIndex,
        limits: BlockLimits,
        drain: &[LogIndex],
        jobs: Vec<(Key, Vec<RunRef>)>,
        carry: &[Key],
    ) {
        let mut out = Vec::new();
        let mut keys = Vec::new();
        let job = Job { group, limits, drain };
        // The keys that could not be built, and their files.
        let (mut failed, mut suspects) = (Vec::new(), BTreeSet::new());
        for (key, runs) in &jobs {
            let at = out.len();
            let mut files = BTreeSet::new();
            if carry.binary_search(key).is_ok() {
                match self.carry_key(i, runs, &mut out, &mut files) {
                    Ok(carried) => {
                        self.blocks.carried += 1;
                        let (offset, len, sealed, freed) = (0, 0, 0, Vec::new());
                        keys.push(KeyMerge { key: *key, replaces: runs.clone(), offset, len, sealed, freed, carried });
                    }
                    Err(e) => {
                        out.truncate(at);
                        failed.push(*key);
                        suspects.append(&mut files);
                        self.note(format!("helper {}: carry of {key:?} in {group:?}: {e}", i + 1));
                    }
                }
                continue;
            }
            match self.build_key(i, job, runs, &mut out, &mut files) {
                Ok((offset, len, sealed, freed)) => {
                    let freed = freed.into_iter().map(|(file, bytes)| PagesFreed { file, bytes }).collect();
                    keys.push(KeyMerge { key: *key, replaces: runs.clone(), offset, len, sealed, freed, carried: Vec::new() });
                }
                Err(e) => {
                    // A failed build may have written part of its block.
                    out.truncate(at);
                    failed.push(*key);
                    suspects.append(&mut files);
                    self.note(format!("helper {}: reindex of {key:?} in {group:?}: {e}", i + 1));
                }
            }
        }
        // As the real helper: they are checked, and the members of a group
        // that S3 lost one of store it again (`jobs::Unread`).
        for path in &suspects {
            if !self.heal_job_file(i, path) {
                group_of(path).into_iter().for_each(|group| self.store_again(group));
            }
        }
        if !failed.is_empty() {
            self.helper_send(i, &ToEngine::IndexRunsFailed { group, keys: failed, over: keys.is_empty() });
        }
        if keys.is_empty() {
            return;
        }
        E::Files::finish_file(&mut out);
        let id = FileId::of(group, gen, &out);
        let merged = ObjectRef { key: id.key(), len: id.len, crc: id.crc };
        // Uploaded before it is published, as the real helper does.
        self.s3.insert(id.key(), out.clone());
        let mut holders = self.groups.get(&group).cloned().unwrap_or_default();
        holders.push(i);
        for h in holders {
            self.install(h, &id.key(), out.clone());
        }
        self.blocks.jobs += 1;
        if self.reach(i, Point::BlockWrite) {
            return;
        }
        self.helper_send(i, &ToEngine::Admin(Admin::IndexMerge { group, merged, keys }));
    }

    /// The real helper's GC (`jobs::Collector`, its keepers and
    /// `jobs::archive`), at once, for a group node `i` leads: remove the
    /// block files its state lists as dead (when the status carries the
    /// list), and the warm segments below its
    /// floor whose S3 copy matches (never one in `keep_warm`, nor the
    /// newest), from every voter. S3 keeps everything, so a read that
    /// started before the removal fetches the file from it. Production
    /// keepers follow the floor lowered to `keep_warm`; here every voter
    /// follows the leader's own rule, which removes at least as much.
    fn collect(&mut self, i: usize, s: &GroupStatus) {
        let dead: Vec<String> = s.dead_blocks.iter().flatten().filter(|k| FileId::parse(k).is_some_and(|id| id.group == s.group)).cloned().collect();
        let mut paths = Vec::new();
        let dir = format!("warm/{}", s.group.0);
        // A loading state's floor means nothing yet.
        let listed = if s.loading { Vec::new() } else { self.nodes[i].disk.list(&dir).unwrap_or_default() };
        let segs: Vec<(LogIndex, String)> = listed
            .into_iter()
            .filter_map(|name| Some((LogIndex(name.strip_suffix(".seg")?.parse().ok()?), format!("{dir}/{name}"))))
            .collect();
        let newest = segs.iter().map(|(seg, _)| *seg).max();
        for (seg, path) in segs {
            let covered = s.warm_floor.is_none_or(|f| seg < f);
            if !covered || Some(seg) == newest || s.keep_warm.contains(&seg) {
                continue;
            }
            let archived = self.s3_key(&path).and_then(|k| self.s3.get(&k));
            if archived.is_some_and(|a| self.nodes[i].disk.read_whole(&path).is_some_and(|b| b.is_ok_and(|b| b == *a))) {
                paths.push(path);
            }
        }
        let holders = self.holders(i, s.group);
        if !self.drop_blocks(&holders, &dead) {
            return;
        }
        for path in &paths {
            for &j in &holders {
                if self.drop_file(j, path) && self.reach(j, Point::GcDelete) {
                    return;
                }
            }
        }
    }

    /// The nodes with files of `group`: node `i`, which leads it, and its
    /// voters.
    fn holders(&self, i: usize, group: GroupId) -> Vec<usize> {
        let mut holders = self.groups.get(&group).cloned().unwrap_or_default();
        holders.push(i);
        holders.sort_unstable();
        holders.dedup();
        holders
    }

    /// Remove the block files `paths` from the `holders`. False if one of
    /// them crashed over it.
    fn drop_blocks(&mut self, holders: &[usize], paths: &[String]) -> bool {
        for path in paths {
            let mut removed = false;
            for &j in holders {
                let gone = self.stored_before_drop(j, path) && self.drop_file(j, path);
                removed |= gone;
                if gone && self.reach(j, Point::GcDelete) {
                    return false;
                }
            }
            if removed {
                self.blocks.freed += 1;
            }
        }
        true
    }

    /// As the real helper with a whole `FromEngine::KeptBlocks`, on the
    /// leader `i` and the keepers at once: block files of `group` from before
    /// `below` that are not in `kept` go.
    fn drop_unkept(&mut self, i: usize, group: GroupId, below: LogIndex, kept: &[FileId]) {
        let holders = self.holders(i, group);
        let dir = format!("runs/{}", group.0);
        let mut unkept = BTreeSet::new();
        for &j in &holders {
            let names = self.nodes[j].disk.list(&dir).unwrap_or_default();
            let ids = names.iter().filter_map(|name| FileId::parse(&format!("{dir}/{name}")));
            unkept.extend(ids.filter(|id| id.gen < below && kept.binary_search(id).is_err()));
        }
        let paths: Vec<String> = unkept.iter().map(FileId::key).collect();
        self.drop_blocks(&holders, &paths);
    }

    /// As the real helper's `jobs::remove_dead_file`: whether S3 holds the
    /// dead block file `path`, stored again first from node `j`'s copy if it
    /// was lost. Not if that copy is damaged: node `j` keeps it.
    fn stored_before_drop(&mut self, j: usize, path: &str) -> bool {
        let Some(key) = self.s3_key(path).filter(|k| !self.s3.contains_key(k)) else { return true };
        let Some(Ok(bytes)) = self.nodes[j].disk.read_whole(path) else { return true };
        if !self.is_whole(path, &bytes) {
            return false;
        }
        self.note(format!("helper {}: {key} stored again before its copy goes", j + 1));
        self.s3.insert(key, bytes);
        self.lost.remove(path);
        self.blocks.stored_again += 1;
        true
    }

    /// Remove `path` from node `j`'s disk durably, count it and tell the
    /// engine (it drops a cached read handle). A file already gone is
    /// fine: the state lists a dead file for an hour. True if it was there.
    fn drop_file(&mut self, j: usize, path: &str) -> bool {
        let removed = self.remove_file(j, path);
        if removed {
            self.blocks.dropped += 1;
        }
        removed
    }

    /// Remove `path` from node `j`'s disk durably and tell its engine.
    fn remove_file(&mut self, j: usize, path: &str) -> bool {
        if !self.nodes[j].disk.remove_durable(path) {
            return false;
        }
        self.helper_send(j, &ToEngine::FileChanged { path: path.to_string() });
        true
    }

    /// As the real helper's `jobs::prune_snapshots`: remove node `i`'s
    /// snapshot files of `s.group` below the newest base or whole delta
    /// the log is trimmed past (S3 keeps them), or below the leader's newest
    /// whole one, and their side parts.
    /// Side parts first, then deltas newest first, then bases, so what is
    /// left at any point still restores. Not while the engine loads (it
    /// reads its chain). Returns how many went.
    pub(crate) fn prune_snapshots(&mut self, i: usize, s: &GroupStatus) -> usize {
        let limit = s.first_index.0.saturating_sub(1).max(s.snap_whole.map_or(0, |w| w.0));
        if s.loading {
            return 0;
        }
        let dir = format!("snap/{}", s.group.0);
        let mut files: Vec<(LogIndex, bool, String)> = self.nodes[i]
            .disk
            .list(&dir)
            .unwrap_or_default()
            .into_iter()
            .filter_map(|name| {
                let (stem, base) = match name.strip_suffix(".base") {
                    Some(stem) => (stem, true),
                    None => (name.strip_suffix(".snap")?, false),
                };
                Some((LogIndex(stem.parse().ok()?), base, format!("{dir}/{name}")))
            })
            .collect();
        files.sort();
        let disk = &self.nodes[i].disk;
        let whole = |path: &str| disk.read_path(path).is_some_and(|b| plinth_state::snapfile::since(&mut b.as_slice()).is_ok_and(|x| x == LogIndex(0)));
        let start = files.iter().rev().filter(|(x, ..)| x.0 <= limit).find(|(_, base, path)| *base || whole(path)).map(|(x, ..)| *x);
        let Some(start) = start else { return 0 };
        let sides = disk.list(&dir).unwrap_or_default().into_iter().filter(|name| {
            let at = name.strip_suffix(".sec").and_then(|stem| stem.parse().ok()).map(LogIndex);
            at.is_some_and(|x| x < start)
        });
        let sides: Vec<String> = sides.map(|name| format!("{dir}/{name}")).collect();
        // A RAM cache still reads those from its floor on.
        let end = s.snap_floor.map_or(start, |floor| floor.min(start));
        let below = |base: bool| files.iter().rev().filter(move |(x, b, _)| *x < end && *b == base).map(|(.., p)| p.clone());
        let dead: Vec<String> = sides.into_iter().chain(below(false)).chain(below(true)).collect();
        let mut removed = 0;
        for path in &dead {
            if self.remove_file(i, path) {
                removed += 1;
                if self.reach(i, Point::SnapshotPrune) {
                    break;
                }
            }
        }
        removed
    }

    /// The real helper's carry (`jobs::carry_key`): each of `runs` after
    /// the record it names, into `out`, as they are, read from node `i`'s
    /// files (else S3), whose names go to `files`.
    fn carry_key(&self, i: usize, runs: &[RunRef], out: &mut Vec<u8>, files: &mut BTreeSet<String>) -> Result<Vec<CarriedRun>, String> {
        let mut read = |path: &str, offset: u64, len: u64| {
            files.insert(path.to_string());
            self.file_range(i, path, offset, len).ok_or_else(|| format!("{path} not readable"))
        };
        let mut carried = Vec::with_capacity(runs.len());
        for r in runs {
            let run = read(&run_path(r), r.offset, r.len)?;
            let record = match E::Files::run_record(r, &run)? {
                Some(n) => {
                    let (path, offset, len) = E::Files::need_range(&n);
                    Some(read(path, offset, len)?)
                }
                None => None,
            };
            carried.push(E::Files::carry_run(&run, record.as_deref(), out)?);
        }
        Ok(carried)
    }

    /// One key's block, built into `out` from node `i`'s files (else S3):
    /// its old block (its first run, if in a block file) and slice runs,
    /// then what the builder asks for, round by round; a carried run's
    /// record is read from its copy (`EngineFiles::carried_record`). Returns the head
    /// region's offset and length, the sealed page bytes and the old pages
    /// freed per file (`BlockDone`).
    fn build_key(&self, i: usize, job: Job<'_>, runs: &[RunRef], out: &mut Vec<u8>, files: &mut BTreeSet<String>) -> Result<BuiltKey, String> {
        let mut read = |path: &str, offset: u64, len: u64| {
            files.insert(path.to_string());
            self.file_range(i, path, offset, len).ok_or_else(|| format!("{path} not readable"))
        };
        let old = match runs.first().map(|r| (&r.file, r)) {
            Some((RunFile::Merged(o), r)) => Some((FileId::parse(&o.key).ok_or("not a block file")?, r.offset, read(&o.key, r.offset, r.len)?)),
            _ => None,
        };
        let slices = runs.get(usize::from(old.is_some())..).unwrap_or_default();
        let inputs = slices.iter().map(|r| read(&run_path(r), r.offset, r.len)).collect::<Result<Vec<_>, _>>()?;
        let old = old.as_ref().map(|(file, at, region)| E::Files::old_block(*file, *at, region));
        let input = E::Files::input(job.group, old, &inputs, job.drain, job.limits);
        let copies: BTreeMap<<E::Files as EngineFiles>::Need, <E::Files as EngineFiles>::Need> = slices.iter().filter_map(E::Files::carried_record).collect();
        let mut got = BTreeMap::new();
        loop {
            match E::Files::built(E::Files::build(&input, &got, out)?) {
                Ok(BlockDone { offset, len, sealed, freed }) => return Ok((offset, len, sealed, freed)),
                Err(needs) => {
                    let before = got.len();
                    for n in needs {
                        if let std::collections::btree_map::Entry::Vacant(slot) = got.entry(n) {
                            let (path, offset, len) = E::Files::need_range(copies.get(slot.key()).unwrap_or(slot.key()));
                            let bytes = read(path, offset, len)?;
                            slot.insert(bytes);
                        }
                    }
                    if got.len() == before {
                        return Err("the builder asked again for what it was given".into());
                    }
                }
            }
        }
    }

    /// Bytes of a warm segment or block file (by path) from node `i`'s
    /// disk, else from S3.
    fn file_range(&self, i: usize, path: &str, offset: u64, len: u64) -> Option<Vec<u8>> {
        let file = match self.nodes[i].disk.read_whole(path) {
            Some(read) => read.ok()?,
            None => self.s3.get(&self.s3_key(path)?).cloned()?,
        };
        let start = usize::try_from(offset).ok()?;
        let end = start.checked_add(usize::try_from(len).ok()?)?;
        file.get(start..end).map(<[u8]>::to_vec)
    }

    /// The S3 key of a file under a data directory: a block file's path is
    /// its key; a warm segment is under its group's DC.
    pub(crate) fn s3_key(&self, path: &str) -> Option<String> {
        if FileId::parse(path).is_some() {
            return Some(path.to_string());
        }
        let (group, name) = path.strip_prefix("warm/")?.split_once('/')?;
        let group = GroupId(group.parse().ok()?);
        let seg = LogIndex(name.strip_suffix(".seg")?.parse().ok()?);
        Some(object_key::<E>(group, &Uploaded::Warm { index: seg }, 0))
    }

    /// Put a file on node `j`'s disk as the real helper does (a new file
    /// renamed over the name) and tell its engine (`FileChanged`), which
    /// drops a cached read handle of the old file. A notice that finds no
    /// helper connection is covered by the engine dropping every handle
    /// when its helper connects.
    fn install(&mut self, j: usize, path: &str, bytes: Vec<u8>) {
        self.nodes[j].disk.put_durable(path, bytes);
        self.helper_send(j, &ToEngine::FileChanged { path: path.to_string() });
    }

    fn on_upload(&mut self, i: usize, group: GroupId, object: Uploaded, path: &str, sum: Option<(u64, u32)>) {
        // As the real helper: nothing of a restored group is uploaded (its
        // old member may come back before it drops it).
        if self.restored.contains_key(&group) {
            self.note(format!("helper {}: upload of {path} refused: group {} was restored", i + 1, group.0));
            return;
        }
        // As the real helper with its queue full: refused, the engine
        // sends it again on its timer.
        if self.cfg.upload_refusals > 0.0 && self.rng.gen_bool(self.cfg.upload_refusals.min(1.0)) {
            self.note(format!("helper {}: upload queue full, refusing {path} for now", i + 1));
            return;
        }
        let dc = self.node_dc(i);
        // As the real helper: an export goes under the name of the move whose
        // step the engine answered last.
        let epoch = match &object {
            Uploaded::Export { unit } => self.export_epochs.get(&(i, *unit)).copied().unwrap_or(0),
            _ => 0,
        };
        let mut key = object_key::<E>(group, &object, epoch);
        if matches!(object, Uploaded::Export { .. }) {
            // Leaders asked in turn for one export, and a live move's base
            // and delta, each write their own object.
            key = format!("{key}-{:08x}", sum.unwrap_or_default().1);
        }
        // As the real helper: a file that is gone, is not what the engine
        // reported, or is an open or partial segment (a crashed leader's) is
        // never uploaded; it is stored if S3 has what the engine reported,
        // or has the segment, if the engine found it damaged.
        let same = |b: &[u8]| sum.is_none_or(|(len, crc)| b.len() as u64 == len && crc32c::crc32c(b) == crc);
        let (bytes, why) = match self.nodes[i].disk.read_whole(path) {
            None => (None, "file missing"),
            Some(Err(_)) => (None, "file not readable"),
            Some(Ok(b)) if !same(&b) => (None, "file does not match its len/crc"),
            Some(Ok(b)) if matches!(object, Uploaded::Warm { .. }) && plinth_state::segment::closed(&b).is_none() => (None, "not a closed segment"),
            Some(Ok(b)) => (Some(b), ""),
        };
        let Some(bytes) = bytes else {
            if self.s3.get(&key).is_some_and(|b| same(b)) {
                self.helper_send(i, &ToEngine::Verified { group, object, dc });
                if sum.is_none() {
                    self.check_file(i, path);
                }
            } else {
                self.note(format!("helper {}: upload of {path} refused: {why}", i + 1));
                if !matches!(object, Uploaded::Export { .. }) {
                    self.check_file(i, path);
                    self.store_again(group);
                }
            }
            return;
        };
        // Which reach of the upload's crash point holds feed records (the
        // feed's crash cases aim at one).
        let fed = matches!(object, Uploaded::Warm { .. }) && holds_feed(&bytes);
        let nth = self.points.counts.get(&Point::S3Upload).copied().unwrap_or(0) + 1;
        let fed = fed.then(|| format!("helper {}: {key} holds feed records (S3Upload #{nth})", i + 1));
        // As the real helper: every object is created once, and an existing
        // one must be identical.
        match self.s3.get(&key) {
            Some(old) if *old != bytes => {
                self.note(format!("helper {}: ALARM: {key} exists with other contents; {path} not uploaded", i + 1));
                return;
            }
            Some(_) => {}
            None => {
                self.s3.insert(key, bytes.clone());
            }
        }
        if let Some(line) = fed {
            self.note(line);
        }
        if self.reach(i, Point::S3Upload) {
            return;
        }
        if !matches!(object, Uploaded::Export { .. }) {
            let voters = self.groups.get(&group).cloned().unwrap_or_default();
            for j in voters.into_iter().filter(|j| *j != i) {
                self.install(j, path, bytes.clone());
            }
        }
        if self.reach(i, Point::S3Verify) {
            return;
        }
        self.helper_send(i, &ToEngine::Verified { group, object: object.clone(), dc });
        if let Uploaded::Side { index, time } = object {
            self.prune_stored(i, group, index, time);
        }
    }

    /// As the real helper's `jobs::prune_stored`, but at every side part and
    /// after `STORED_KEEP_MS`: node `i`'s helper deletes from S3 the
    /// snapshots of `group` below the newest whole one (the real helper's
    /// newest base) that every snapshot of that time restores from. Newest
    /// delta first, so what is left at any point still restores. (Side
    /// parts live 8 days: never deleted here.)
    fn prune_stored(&mut self, i: usize, group: GroupId, index: LogIndex, time: LogTime) {
        let Some(status) = self.helpers[i].status.get(&group).filter(|s| !s.loading) else { return };
        let floor = status.snap_floor;
        let prefix = format!("{}/{}/sec/", dc_of(group).0, group.0);
        let sides = self.s3.range(prefix.clone()..).map_while(|(k, _)| k.strip_prefix(&prefix)?.split_once('-'));
        let sides = sides.filter_map(|(i, t)| Some((LogIndex(i.parse().ok()?), t.parse::<u64>().ok()?)));
        let cut = sides.take_while(|(i, t)| *i < index && t.saturating_add(STORED_KEEP_MS) < time.0).map(|(i, _)| i).last();
        let Some(cut) = cut.map(|c| floor.map_or(c, |f| c.min(f))) else { return };
        let key = |index| object_key::<E>(group, &Uploaded::Snapshot { index }, 0);
        let old: Vec<String> = self.s3.range(key(LogIndex(0))..=key(cut)).map(|(k, _)| k.clone()).collect();
        let whole = |k: &String| self.s3.get(k).is_some_and(|b| plinth_state::snapfile::since(&mut b.as_slice()).is_ok_and(|s| s == LogIndex(0)));
        let Some(start) = old.iter().rposition(whole) else { return };
        let Some(base) = old[start].rsplit('/').next().and_then(|n| n.parse().ok()).map(LogIndex) else { return };
        if start == 0 {
            return;
        }
        self.oldest_base.insert(group, base);
        for key in old[..start].iter().rev() {
            self.s3.remove(key);
            self.blocks.pruned += 1;
            if self.reach(i, Point::StoredPrune) {
                return;
            }
        }
    }

    /// As the real helper (`jobs::next_segment`): the first segment of
    /// `group` after `after` and below `below` in the node's local folder if
    /// it follows the record at `read`, else the lower of it and S3's.
    pub(crate) fn next_segment(&self, i: usize, group: GroupId, after: LogIndex, read: LogIndex, below: Option<LogIndex>) -> Option<LogIndex> {
        let counts = |x: &LogIndex| *x > after && below.is_none_or(|b| *x < b);
        let names = self.nodes[i].disk.list(&format!("warm/{}", group.0)).unwrap_or_default();
        let index = |n: &String| n.strip_suffix(".seg").filter(|d| d.len() == 20).and_then(|d| d.parse().ok()).map(LogIndex);
        let local = names.iter().filter_map(index).filter(counts).min();
        let head = |seg| self.nodes[i].disk.read_path(&plinth_state::warm::segment_path(group, seg));
        if local.and_then(head).is_some_and(|file| plinth_state::warm::follows(&file, read)) {
            return local;
        }
        let prefix = format!("{}/{}/warm/", dc_of(group).0, group.0);
        let start = object_key::<E>(group, &Uploaded::Warm { index: after }, 0);
        let stored = self
            .s3
            .range(start..)
            .take_while(|(k, _)| k.starts_with(&prefix))
            .filter_map(|(k, _)| k[prefix.len()..].parse::<u64>().ok().map(LogIndex))
            .find(|x| *x > after)
            .filter(counts);
        match (local, stored) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    fn on_fetch(&mut self, i: usize, request: u64, group: GroupId, object: &Uploaded, exact: Option<ObjectRef>) {
        if let (Uploaded::Snapshot { index }, None) = (object, &exact) {
            let (result, covers) = match self.base_at(group, *index) {
                Ok((at, bytes)) => {
                    let path = format!("fetch/{request}");
                    self.nodes[i].disk.put_durable(&path, bytes);
                    (Ok(path), Some(at))
                }
                Err(e) => (Err(e), None),
            };
            if result.is_ok() && self.reach(i, Point::MergeFetch) {
                return;
            }
            self.note(format!("helper {}: fetch {request} of {group:?} base from {index:?}: {covers:?} {result:?}", i + 1));
            self.helper_send(i, &ToEngine::Fetched { request, result, covers });
            return;
        }
        if let Uploaded::Side { index, .. } = object {
            // As the real helper: the part at exactly `index`. (None is ever
            // old enough here for an empty file in its place.)
            let prefix = side_prefix(group, *index);
            let bytes = self.s3.range(prefix.clone()..).next().filter(|(k, _)| k.starts_with(&prefix)).map(|(_, v)| v.clone());
            self.note(format!("helper {}: fetch {request} of {group:?} side part {index:?}: {}", i + 1, if bytes.is_some() { "ok" } else { "none" }));
            let result = bytes.ok_or("no side part in S3".to_string()).map(|bytes| {
                let path = format!("fetch/{request}");
                self.nodes[i].disk.put_durable(&path, bytes);
                path
            });
            self.helper_send(i, &ToEngine::Fetched { request, result, covers: None });
            return;
        }
        let asked = match (&exact, object) {
            (Some(o), _) => Some(o.key.clone()),
            (None, Uploaded::Warm { index }) => Some(plinth_state::warm::segment_path(group, *index)),
            _ => None,
        };
        let key = match object {
            // The engine names the export it imports.
            _ if exact.is_some() => exact.map(|o| o.key),
            Uploaded::Export { .. } => None,
            other => Some(object_key::<E>(group, other, 0)),
        };
        let result = match key.and_then(|k| self.s3.get(&k).cloned()) {
            Some(bytes) => {
                let path = format!("fetch/{request}");
                self.nodes[i].disk.put_durable(&path, bytes);
                Ok(path)
            }
            None => {
                if let Some(group) = asked.as_deref().and_then(group_of) {
                    self.store_again(group);
                }
                Err("not found in S3".to_string())
            }
        };
        let what = asked.unwrap_or_else(|| format!("{object:?}"));
        self.note(format!("helper {}: fetch {request} of {group:?} {what}: {}", i + 1, if result.is_ok() { "ok" } else { "missing" }));
        self.helper_send(i, &ToEngine::Fetched { request, result, covers: None });
    }

    /// A whole snapshot (a base) of `group`, as the real helper's
    /// `jobs::fetch_base` serves it: ending at the first snapshot index S at
    /// or after `needed`, the group's deltas in S3 from its first (which
    /// holds every key, or its `oldest_base`) up to S, merged; with S. The
    /// sim keeps no other bases.
    /// Never a lone delta (it holds only the keys changed since the
    /// snapshot before, sim seed 4302100), never one ending below `needed`:
    /// "not yet" if no snapshot reaches it (the engine asks again).
    pub(crate) fn base_at(&self, group: GroupId, needed: LogIndex) -> Result<(LogIndex, Vec<u8>), String> {
        let key = |index| object_key::<E>(group, &Uploaded::Snapshot { index }, 0);
        // Below it no chain has a start: a deposed leader may have stored a
        // lone old delta again.
        let oldest = self.oldest_base.get(&group).copied().unwrap_or_default();
        let (first, from, end) = (key(oldest), key(needed.max(oldest)), key(LogIndex(u64::MAX)));
        let Some(last) = self.s3.range(from..=end).next().map(|(k, _)| k.clone()) else {
            return Err(format!("not yet: no snapshot at or after {}", needed.0));
        };
        let index = last.rsplit('/').next().and_then(|n| n.parse().ok()).map_or(needed, LogIndex);
        let mut files = self.s3.range(first..=last).map(|(_, v)| v.as_slice());
        let Some(mut base) = files.next() else { return Err(format!("no snapshot at {}", index.0)) };
        let mut deltas: Vec<&[u8]> = files.collect();
        let mut readers: Vec<&mut dyn std::io::Read> = deltas.iter_mut().map(|d| d as &mut dyn std::io::Read).collect();
        let mut out = Vec::new();
        plinth_state::snapfile::merge(&mut base, &mut readers, &mut out).map_err(|e| format!("merge up to {}: {e}", index.0))?;
        Ok((index, out))
    }

    /// One DC's map, for every engine of every DC.
    pub(crate) fn map_message(&self, dc: DcId) -> ToEngine {
        let entries: Vec<_> = self.maps.get(&dc).map(|m| m.iter().map(|(v, (g, e))| (*v, *g, *e)).collect()).unwrap_or_default();
        let epoch = entries.iter().map(|(_, _, e)| *e).max().unwrap_or_default();
        ToEngine::Map { dc, epoch, entries }
    }

    fn broadcast_map(&mut self, dc: DcId) {
        let msg = self.map_message(dc);
        self.broadcast_in(dc, &msg);
    }

    /// `dc`'s discovery entry: its first `FRONT_DOORS_MAX` nodes as front
    /// doors. Empty while discovery is down (`discovery_down`), as the
    /// real helper answers when the global etcd cannot be read.
    pub(crate) fn discovery_entry(&self, dc: DcId) -> Vec<(NodeId, String)> {
        if self.discovery_down {
            return Vec::new();
        }
        (0..self.nodes.len())
            .filter(|j| self.node_dc(*j) == dc)
            .take(plinth_core::control::FRONT_DOORS_MAX)
            .map(|j| (self.node_id(j), addr(j, "peer")))
            .collect()
    }

    /// Send `msg` to every engine of `dc` whose helper is connected.
    fn broadcast_in(&mut self, dc: DcId, msg: &ToEngine) {
        for i in 0..self.nodes.len() {
            if self.helpers[i].ready && self.node_dc(i) == dc {
                self.helper_send(i, msg);
            }
        }
    }

    /// Tell every engine the voters of `g` (after a member change).
    fn broadcast_members(&mut self, g: GroupId) {
        let voters = self.node_ids(&self.groups.get(&g).cloned().unwrap_or_default());
        let dc = self.group_dc.get(&g).copied().unwrap_or(DcId(1));
        self.broadcast_in(dc, &ToEngine::Members { dc, group: g, voters });
    }

    // ----- admin steps ----------------------------------------------------

    pub(crate) fn add_task(&mut self, admin: Admin, nodes: Vec<usize>, every_node: bool, bootstrap: bool) -> usize {
        self.tasks.push(AdminTask { admin, nodes, every_node, bootstrap, done_nodes: BTreeSet::new(), done: false, last_err: None });
        self.tasks.len() - 1
    }

    fn activation_done(&self) -> bool {
        self.activation_added && self.tasks.iter().filter(|t| t.bootstrap).all(|t| t.done)
    }

    pub(crate) fn task_done(&self, t: usize) -> bool {
        self.tasks.get(t).is_some_and(|t| t.done)
    }

    /// Note a refusal of an unfinished step once per distinct error text.
    fn admin_refused(&mut self, i: usize, admin: &Admin, e: String) {
        let mut notes = Vec::new();
        if e.contains("only an inactive import is dropped") {
            self.stray_is_no_import(admin);
        }
        // As the real `restore::serve`: an import whose move was committed is
        // activated, and a vshard the state lacks is left unserved. A move
        // whose import is lost goes back, also a key's (`HomeMover::resolve`).
        self.came_refused(admin, &e);
        let step = self.moving.as_ref().filter(|m| matches!(m.stage, Stage::Serve | Stage::Unfreeze | Stage::Release | Stage::DropImport)).and_then(|m| m.task);
        let (mut back, mut let_go, mut old_copy) = (false, false, false);
        let moving_to = self.moving.as_ref().map(|m| (m.unit, self.restored_as(m.to)));
        let source = self.moving.as_ref().and_then(|m| match m.unit {
            MoveUnit::VShard(v) => self.holds(self.restored_as(m.from), v),
            MoveUnit::Key(_) => None,
        });
        let undone = self.moving.as_ref().is_some_and(|m| m.stage == Stage::Unfreeze);
        let one_restored = self.moving.as_ref().is_some_and(|m| [m.from, m.to].iter().any(|g| self.was_restored(*g)));
        for t in self.restoring.iter().flat_map(|r| r.tasks.iter().copied()).chain(step) {
            let task = &mut self.tasks[t];
            if task.done || task.admin != *admin {
                continue;
            }
            if matches!(task.admin, Admin::Freeze { .. }) {
                let gone = ["WrongDc", "Moved {"].iter().any(|r| e.contains(r));
                (task.done, let_go) = (gone, let_go || gone);
            }
            if matches!(task.admin, Admin::FreezeStray { .. }) {
                if Some(t) == step {
                    let gone = ["WrongDc", "Moved {"].iter().any(|r| e.contains(r));
                    (task.done, let_go) = (gone, let_go || gone);
                } else {
                    task.done = NOT_THERE.iter().any(|r| e.contains(r));
                }
            }
            if let (Admin::DropImport { unit, .. }, true) = (&task.admin, e.contains("only an inactive import is dropped")) {
                // As the two movers: a vshard's older copy is a stray
                // (`drive_strays`). A key's goes now, if the source has the key.
                old_copy = matches!(unit, MoveUnit::Key(_)) && !self.history.unserved.contains(unit);
                task.done = !old_copy;
            }
            if e.contains("activate needs an imported key") {
                task.done = true;
                back = true;
            }
            let Admin::Unfreeze { group, unit, epoch } = task.admin else { continue };
            // Only the base of a live move: its mover asks the source, which
            // has all of it until it lets the vshard go.
            let base = e.contains("found an import without its delta");
            let nothing = e.contains("found None");
            let mut goes_back = false;
            if nothing && Some(t) == step && undone {
                // As the real `Mover::undone`. Without a restore it must have it.
                if one_restored {
                    notes.push(format!("{unit:?} is not in group {}: left unserved", group.0));
                    self.history.unserved.insert(unit);
                    task.done = true;
                }
                continue;
            }
            if (base || nothing) && Some(t) == step {
                match source {
                    None => continue, // No leader now: asked again.
                    Some(has) => goes_back = has,
                }
            } else if base && moving_to == Some((unit, group)) {
                task.done = true;
                continue;
            }
            if e.contains("found Some((Inactive") || (base && !goes_back) {
                notes.push(format!("{unit:?} is an import in group {}: activated", group.0));
                task.admin = Admin::Activate { group, unit, epoch };
            } else if nothing || goes_back {
                notes.push(format!("{unit:?} is not in group {}: left unserved", group.0));
                task.done = true;
                match unit {
                    _ if Some(t) == step && goes_back => back = true,
                    MoveUnit::VShard(_) => {
                        self.history.unserved.insert(unit);
                        // Nobody has it: the move ends too.
                        let_go |= Some(t) == step;
                    }
                    MoveUnit::Key(_) => {}
                }
            }
        }
        if back {
            self.give_back();
        }
        if let_go {
            self.finish_move();
        }
        if old_copy {
            self.set_stage(Stage::DropImport);
            self.moving.iter_mut().for_each(|m| m.old_copy = true);
        }
        for t in self.tasks.iter_mut().filter(|t| !t.done && t.admin == *admin && t.nodes.contains(&i)) {
            if t.last_err.as_deref() != Some(e.as_str()) {
                notes.push(format!("helper {}: {:?} refused: {}", i + 1, admin, e));
                t.last_err = Some(e.clone());
            }
        }
        for n in notes {
            self.note(n);
        }
    }

    /// The answer to `Stage::Came`: refused as stale, it came (`cluster::CAME`).
    fn came_refused(&mut self, admin: &Admin, e: &str) {
        let Some(task) = self.moving.as_ref().filter(|m| m.stage == Stage::Came).and_then(|m| m.task) else { return };
        if self.tasks[task].admin != *admin {
            return;
        }
        if e.contains("stale freeze") {
            self.set_stage(Stage::Serve);
        } else if NOT_FROZEN.iter().any(|r| e.contains(r)) {
            self.never_came();
        }
    }

    /// Whether `g` holds `v`; `None` while no node that is up leads it.
    fn holds(&self, g: GroupId, v: VShardId) -> Option<bool> {
        self.nodes.iter().filter_map(|n| n.machine.as_ref()).find_map(|m| m.debug_holds(g, v))
    }

    fn admin_done(&mut self, i: usize, admin: &Admin) {
        for t in self.tasks.iter_mut().filter(|t| !t.done && t.admin == *admin && t.nodes.contains(&i)) {
            t.done_nodes.insert(i);
            t.done = !t.every_node || t.nodes.iter().all(|n| t.done_nodes.contains(n));
        }
    }

    /// Resend every unfinished step; drive bootstrap and moves.
    pub(crate) fn admin_tick(&mut self) {
        if self.tasks.is_empty() {
            self.add_bootstrap_tasks();
        }
        if self.bootstrap_groups_done() && !self.activation_added {
            self.activation_added = true;
            // First assignment of a vshard: Activate at epoch 1 without an
            // Import, in every DC.
            let entries: Vec<_> = self.maps.values().flat_map(|m| m.iter().map(|(v, (g, _))| (*v, *g))).collect();
            for (v, g) in entries {
                let nodes = self.groups.get(&g).cloned().unwrap_or_default();
                self.add_task(Admin::Activate { group: g, unit: MoveUnit::VShard(v), epoch: 1 }, nodes, false, true);
            }
        }
        let mut sends = Vec::new();
        for t in self.tasks.iter().filter(|t| !t.done) {
            for n in t.nodes.iter().filter(|n| !t.done_nodes.contains(n)) {
                sends.push((*n, ToEngine::Admin(t.admin.clone())));
            }
        }
        for (n, m) in sends {
            if self.helpers[n].ready {
                self.helper_send(n, &m);
            }
        }
        self.drive_move();
        self.drive_members();
        self.drive_restore();
        self.drive_strays();
        self.drive_followers();
        self.drive_replicas();
        self.drive_growth();
        self.drive_copies();
        if !self.finished {
            self.schedule_in(300 * MS, Event::AdminTick);
        }
    }

    fn add_bootstrap_tasks(&mut self) {
        let groups: Vec<_> = self.groups.iter().map(|(g, v)| (*g, v.clone())).collect();
        for (g, voters) in groups {
            let ids = self.node_ids(&voters);
            self.add_task(Admin::CreateGroup { group: g, voters: ids, learners: vec![] }, voters, true, true);
        }
    }

    fn bootstrap_groups_done(&self) -> bool {
        self.tasks.iter().filter(|t| matches!(t.admin, Admin::CreateGroup { .. })).all(|t| t.done)
    }

    /// True once every bootstrap step is done (clients may start earlier and retry).
    pub(crate) fn bootstrapped(&self) -> bool {
        self.activation_done()
    }

    // ----- follower apply settings ------------------------------------------

    /// `SimConfig::followers`: once the groups are up, draw each group's
    /// setting and maybe a switch to another one during the workload
    /// (both directions are switched at runtime); give each through its
    /// members when due. A fixed `Off` gives nothing.
    fn drive_followers(&mut self) {
        if self.cfg.followers == Some(FollowerApply::Off) || !self.bootstrapped() {
            return;
        }
        if self.follower_plan.is_none() {
            let may = self.nodes.iter().filter_map(|n| n.machine.as_ref()).all(|m| m.followers_may_apply());
            let mut plan = Vec::new();
            if may {
                let modes = [FollowerApply::Off, FollowerApply::Spare, FollowerApply::Full];
                let groups: Vec<GroupId> = self.groups.keys().copied().collect();
                for g in groups {
                    let first = self.cfg.followers.unwrap_or_else(|| modes[self.rng.gen_range(0..3)]);
                    plan.push((self.now, g, first));
                    if self.cfg.followers.is_none() && self.rng.gen_bool(0.5) {
                        let at = self.now + self.rng.gen_range(0..self.cfg.duration_ms.max(1)) * MS;
                        plan.push((at, g, modes[self.rng.gen_range(0..3)]));
                    }
                }
            }
            plan.sort_by_key(|p| std::cmp::Reverse(p.0));
            self.follower_plan = Some(plan);
        }
        let now = self.now;
        while let Some((at, g, mode)) = self.follower_plan.as_ref().and_then(|p| p.last().copied()) {
            if at > now {
                break;
            }
            if let Some(p) = self.follower_plan.as_mut() {
                p.pop();
            }
            let g = self.restored_as(g);
            let voters = self.groups.get(&g).cloned().unwrap_or_default();
            self.note(format!("group {} followers {}", g.0, mode.name()));
            self.add_task(Admin::SetFollowers { group: g, mode }, voters, false, false);
        }
    }

    // ----- read replicas ------------------------------------------------------

    /// `SimConfig::readers`: once the groups are up, draw each 3-voter
    /// group's replica count (0 to `readers`) and maybe a change during
    /// the workload. Each is carried out as the real planner does, one at a
    /// time and never during a member change: the setting through the log
    /// and the group started on each added replica as a learner, then the
    /// members changed.
    fn drive_replicas(&mut self) {
        if self.cfg.readers == 0 || !self.bootstrapped() {
            return;
        }
        if self.replica_plan.is_none() {
            let may = self.nodes.iter().filter_map(|n| n.machine.as_ref()).all(|m| m.followers_may_apply());
            let mut plan = Vec::new();
            if may {
                let groups: Vec<GroupId> = self.groups.iter().filter(|(_, v)| v.len() >= 3).map(|(g, _)| *g).collect();
                for g in groups {
                    let count = |w: &mut Self| w.rng.gen_range(0..=w.cfg.readers) as u8;
                    let first = count(self);
                    plan.push((self.now, g, first));
                    if self.rng.gen_bool(0.5) {
                        let at = self.now + self.rng.gen_range(0..self.cfg.duration_ms.max(1)) * MS;
                        let next = count(self);
                        plan.push((at, g, next));
                    }
                }
            }
            plan.sort_by_key(|p| std::cmp::Reverse(p.0));
            self.replica_plan = Some(plan);
        }
        if let Some(rc) = self.replica_change.as_ref() {
            let (g, learners, changing, started) = (rc.group, rc.learners.clone(), rc.changing, rc.started);
            let done = rc.tasks.iter().all(|t| self.task_done(*t));
            if self.restored.contains_key(&g) || self.groups.get(&g).is_none_or(|v| v.len() < 3) {
                if let Some(rc) = self.replica_change.take() {
                    for t in rc.tasks {
                        self.tasks[t].done = true;
                    }
                }
                return;
            }
            if !done {
                if self.cfg.extra.copies && self.now.saturating_sub(started) > REPLICA_CHANGE_MAX {
                    self.give_up_replicas();
                }
                return;
            }
            if changing {
                self.note(format!("group {} has read replicas {:?}", g.0, learners.iter().map(|n| n + 1).collect::<Vec<_>>()));
                self.replicas.insert(g, learners);
                self.replica_change = None;
            } else {
                let voters = self.groups.get(&g).cloned().unwrap_or_default();
                let admin = Admin::ChangeMembers { group: g, voters: self.node_ids(&voters), learners: self.node_ids(&learners) };
                let t = self.add_task(admin, voters, false, false);
                self.replica_change = Some(ReplicaChange { group: g, learners, changing: true, tasks: vec![t], started });
            }
            return;
        }
        while let Some((at, g, count)) = self.replica_plan.as_ref().and_then(|p| p.last().copied()) {
            if at > self.now || self.member_change.is_some() || self.planner.works() {
                return;
            }
            if self.restored.contains_key(&g) || self.groups.get(&g).is_none_or(|v| v.len() < 3) {
                if let Some(p) = self.replica_plan.as_mut() {
                    p.pop();
                }
                continue;
            }
            if self.copy_on_its_way(g) {
                return;
            }
            if let Some(p) = self.replica_plan.as_mut() {
                p.pop();
            }
            self.follow_members_of(g);
            let voters = self.groups.get(&g).cloned().unwrap_or_default();
            if self.restored.contains_key(&g) || voters.len() < 3 {
                continue;
            }
            let mut learners = self.replicas.get(&g).cloned().unwrap_or_default();
            learners.truncate(usize::from(count));
            let dc = self.group_dc.get(&g).copied().unwrap_or(DcId(1));
            // Added on the readers with the fewest replicas, as the planner.
            let mut free: Vec<usize> = self.readers_in(dc).into_iter().filter(|r| !learners.contains(r)).collect();
            free.sort_by_key(|r| (self.replicas.values().filter(|l| l.contains(r)).count(), *r));
            let added: Vec<usize> = free.into_iter().take(usize::from(count).saturating_sub(learners.len())).collect();
            learners.extend(&added);
            self.note(format!("group {} read replicas {count}", g.0));
            let mut tasks = vec![self.add_task(Admin::SetReplicas { group: g, count }, voters.clone(), false, false)];
            let start = Admin::CreateGroup { group: g, voters: self.node_ids(&voters), learners: self.node_ids(&learners) };
            for r in added {
                tasks.push(self.add_task(start.clone(), vec![r], false, false));
            }
            self.replica_change = Some(ReplicaChange { group: g, learners, changing: false, tasks, started: self.now });
            return;
        }
    }

    /// The change of read replicas under way is dropped, and planned again.
    fn give_up_replicas(&mut self) {
        let Some(rc) = self.replica_change.take() else { return };
        for t in rc.tasks {
            self.tasks[t].done = true;
        }
        self.note(format!("group {}: the change of read replicas is given up for now", rc.group.0));
        if self.restored.contains_key(&rc.group) || self.groups.get(&rc.group).is_none_or(|v| v.len() < 3) {
            return;
        }
        let plan = self.replica_plan.get_or_insert_with(Vec::new);
        plan.push((self.now + 2_000 * MS, rc.group, rc.learners.len() as u8));
        plan.sort_by_key(|p| std::cmp::Reverse(p.0));
    }

    /// Whether a member of `g` says it is a learner on an engine for voters.
    fn copy_on_its_way(&self, g: GroupId) -> bool {
        (0..self.nodes.len()).any(|i| !self.is_reader(i) && self.helpers[i].roles.get(&g) == Some(&Role::Learner))
    }

    /// The groups of the vshard move that runs, if one does.
    pub(crate) fn moving_groups(&self) -> Vec<GroupId> {
        self.moving.iter().filter(|m| matches!(m.unit, MoveUnit::VShard(_))).flat_map(|m| [m.from, m.to]).collect()
    }

    /// `g` has these voters now: every engine is told, and the unfinished
    /// steps its leader is asked for are asked of them.
    pub(crate) fn voters_changed(&mut self, g: GroupId, voters: Vec<usize>) {
        let old = self.groups.insert(g, voters.clone()).unwrap_or_default();
        for t in self.tasks.iter_mut().filter(|t| !t.done && !t.every_node && t.nodes == old && t.admin.group() == g) {
            t.nodes.clone_from(&voters);
        }
        self.broadcast_members(g);
    }

    /// The node ids of `g`'s read replicas.
    pub(crate) fn replica_ids(&self, g: GroupId) -> Vec<NodeId> {
        self.node_ids(&self.replicas.get(&g).cloned().unwrap_or_default())
    }

    // ----- the simulated mover --------------------------------------------

    fn maybe_start_move(&mut self) {
        let eligible = self.cfg.moves && self.faults_on_or_workload() && self.moves_done < self.cfg.max_moves && self.bootstrapped();
        if !eligible || !self.rng.gen_bool(0.2) {
            return;
        }
        let dcs: Vec<DcId> = self.maps.keys().copied().collect();
        let vshard_ok = dcs.iter().any(|dc| self.group_dc.values().filter(|d| *d == dc).count() >= 2);
        let home_ok = dcs.len() >= 2;
        match (vshard_ok, home_ok) {
            (true, true) if self.rng.gen_bool(0.5) => self.start_home_move(),
            (true, _) => self.start_vshard_move(),
            (false, true) => self.start_home_move(),
            (false, false) => {}
        }
    }

    /// Move a random vshard of a random DC to another group of that DC.
    fn start_vshard_move(&mut self) {
        let dcs: Vec<DcId> = self.maps.keys().copied().collect();
        if dcs.is_empty() {
            return;
        }
        let dc = dcs[self.rng.gen_range(0..dcs.len())];
        let vs: Vec<_> = self.maps.get(&dc).map(|m| m.iter().map(|(v, (g, e))| (*v, *g, *e)).collect()).unwrap_or_default();
        if vs.is_empty() {
            return;
        }
        let (v, from, e) = vs[self.rng.gen_range(0..vs.len())];
        // Shard moves stay inside one DC.
        let others: Vec<GroupId> = self.group_dc.iter().filter(|(g, d)| **d == dc && self.restored_as(**g) != self.restored_as(from) && !self.restored.contains_key(g)).map(|(g, _)| *g).collect();
        if others.is_empty() {
            return;
        }
        let to = others[self.rng.gen_range(0..others.len())];
        // Most vshards move live (item 38); some frozen, as an operator's
        // `Export` request moves one (crash points need both paths).
        let live = self.rng.gen_bool(LIVE_SHARE);
        let how = if live { "live" } else { "frozen" };
        self.note(format!("move DC{} v{} from group {} to {} at epoch {} ({how})", dc.0, v.0, from.0, to.0, e.0));
        self.begin_move(MoveUnit::VShard(v), (dc, dc), (from, to), e.0, live);
    }

    /// Move a random key's home to another DC (`HomeMover`): from the group
    /// serving its vshard in its home DC to the one serving it there. As
    /// the application does: only an idle key (rule 2: no write
    /// to or from it in flight, not in a quiet window), and from now until
    /// the window after the move ends, no write to or from it starts
    /// (rule 1: `home_quiet`).
    fn start_home_move(&mut self) {
        let keys: Vec<Key> = self.keys().into_iter().filter(|b| E::key_idle(self, *b)).collect();
        if keys.is_empty() {
            return;
        }
        let b = keys[self.rng.gen_range(0..keys.len())];
        let Some((src_dc, epoch)) = self.homes.get(&b).copied() else { return };
        let others: Vec<DcId> = self.maps.keys().copied().filter(|d| *d != src_dc).collect();
        if others.is_empty() {
            return;
        }
        let dst_dc = others[self.rng.gen_range(0..others.len())];
        let (Some(from), Some(to)) = (self.group_in(src_dc, b), self.group_in(dst_dc, b)) else { return };
        self.note(format!(
            "home move of {b:?} from DC{} group {} to DC{} group {} at epoch {}",
            src_dc.0, from.0, dst_dc.0, to.0, epoch.0
        ));
        self.begin_move(MoveUnit::Key(b), (src_dc, dst_dc), (from, to), epoch.0, false);
    }

    pub(crate) fn begin_move(&mut self, unit: MoveUnit, (src_dc, dst_dc): (DcId, DcId), (from, to): (GroupId, GroupId), epoch: u64, live: bool) {
        let now = self.now;
        // Only a vshard moves live (item 38); a key's home as before.
        let live = live && matches!(unit, MoveUnit::VShard(_));
        let stage = if live { Stage::Base } else { Stage::Freeze };
        self.moving = Some(SimMove {
            unit,
            src_dc,
            dst_dc,
            from,
            to,
            epoch,
            began: epoch,
            stage,
            object: None,
            base: None,
            frozen_at: None,
            refrozen: false,
            old_copy: false,
            live,
            stage_started: now,
            task: None,
        });
    }

    /// An export of the move's unit uploaded at this epoch, other than `not`
    /// (a live move's base, when looking for the delta).
    fn uploaded(&self, dc: DcId, unit: MoveUnit, epoch: u64, not: Option<&ObjectRef>) -> Option<ObjectRef> {
        let prefix = format!("{}-", export_key::<E>(dc, unit, epoch));
        self.s3
            .range(prefix.clone()..)
            .take_while(|(k, _)| k.starts_with(&prefix))
            .find(|(k, _)| not.is_none_or(|o| o.key != **k))
            .map(|(k, bytes)| ObjectRef { key: k.clone(), len: bytes.len() as u64, crc: crc32c::crc32c(bytes) })
    }

    fn faults_on_or_workload(&self) -> bool {
        self.faults_on || (self.workload_in_flight() && !self.probing)
    }

    /// Enter `stage`. The previous step's task stops being resent: it is
    /// either done or abandoned by a crashed mover (a resent stale `Freeze`
    /// would freeze the vshard again after an abort).
    fn set_stage(&mut self, stage: Stage) {
        let now = self.now;
        let Some(m) = self.moving.as_mut() else { return };
        if let Some(t) = m.task.take() {
            if let Some(task) = self.tasks.get_mut(t) {
                task.done = true;
            }
        }
        m.stage = stage;
        m.stage_started = now;
    }

    /// Run the current admin step of the move; returns true when it is done.
    fn move_step(&mut self, admin: Admin, group: GroupId) -> bool {
        let Some(m) = self.moving.as_ref() else { return false };
        match m.task {
            Some(t) => self.task_done(t),
            None => {
                // As `cluster::step`: a restored group is followed.
                let now = self.restored_as(group);
                let nodes = self.groups.get(&now).cloned().unwrap_or_default();
                let t = self.add_task(admin.for_group(now), nodes, false, false);
                if let Some(m) = self.moving.as_mut() {
                    m.task = Some(t);
                }
                false
            }
        }
    }

    fn drive_move(&mut self) {
        let Some(m) = self.moving.as_ref() else {
            self.maybe_start_move();
            return;
        };
        let (unit, src_dc, dst_dc, from, to, epoch, stage, started) =
            (m.unit, m.src_dc, m.dst_dc, m.from, m.to, m.epoch, m.stage, m.stage_started);
        if self.now.saturating_sub(started) > STEP_TIMEOUT {
            self.crash_mover();
            return;
        }
        let base = self.moving.as_ref().and_then(|m| m.base.clone());
        match stage {
            Stage::Base => {
                if self.move_step(Admin::ExportLive { group: from, unit, epoch: epoch + 1, base: None }, from) {
                    self.set_stage(Stage::UploadBase);
                }
            }
            Stage::UploadBase => {
                if let Some(o) = self.uploaded(src_dc, unit, epoch, None) {
                    if let Some(m) = self.moving.as_mut() {
                        m.base = Some(o);
                    }
                    self.set_stage(Stage::ImportBase);
                }
            }
            Stage::ImportBase => {
                let Some(object) = base else { return self.set_stage(Stage::UploadBase) };
                if self.move_step(Admin::Import { group: to, unit, object }, to) {
                    self.set_stage(Stage::Freeze);
                }
            }
            Stage::Freeze => {
                if self.move_step(Admin::Freeze { group: from, unit, epoch: epoch + 1 }, from) {
                    let now = self.now;
                    if let Some(m) = self.moving.as_mut() {
                        m.frozen_at = Some(now);
                    }
                    let live = self.moving.as_ref().is_some_and(|m| m.live);
                    self.set_stage(if live { Stage::Delta } else { Stage::Export });
                }
            }
            Stage::Delta => {
                if self.move_step(Admin::ExportLive { group: from, unit, epoch: epoch + 1, base: base.clone() }, from) {
                    self.set_stage(Stage::UploadDelta);
                }
            }
            Stage::UploadDelta => {
                if let Some(o) = self.uploaded(src_dc, unit, epoch, base.as_ref()) {
                    if let Some(m) = self.moving.as_mut() {
                        m.object = Some(o);
                    }
                    self.set_stage(Stage::ImportDelta);
                }
            }
            Stage::ImportDelta => {
                let Some(object) = self.moving.as_ref().and_then(|m| m.object.clone()) else {
                    return self.set_stage(Stage::UploadDelta);
                };
                if self.move_step(Admin::ImportDelta { group: to, unit, object, epoch: epoch + 1 }, to) {
                    self.set_stage(Stage::Swap);
                }
            }
            Stage::Export => {
                if self.move_step(Admin::Export { group: from, unit, epoch: epoch + 1 }, from) {
                    self.set_stage(Stage::Upload);
                }
            }
            Stage::Upload => {
                // One S3 holds every DC's objects here, so the target DC
                // reads the export (and the key's files) where the source
                // put them; `HomeMover` copies them between DCs first.
                if let Some(object) = self.uploaded(src_dc, unit, epoch, None) {
                    if let Some(m) = self.moving.as_mut() {
                        m.object = Some(object);
                    }
                    self.set_stage(Stage::Import);
                }
            }
            Stage::Import => {
                let Some(object) = self.moving.as_ref().and_then(|m| m.object.clone()) else {
                    self.set_stage(Stage::Upload);
                    return;
                };
                if self.move_step(Admin::Import { group: to, unit, object }, to) {
                    self.set_stage(Stage::Swap);
                }
            }
            Stage::Swap => {
                if self.rng.gen_bool(ABORT_SHARE) {
                    self.note(format!("mover aborts the move of {unit:?}"));
                    self.abort_swap();
                    return;
                }
                if self.commit_state() != Commit::Before {
                    self.crash_mover();
                    return;
                }
                // The commit point: one compare-and-swap of the map or the
                // directory entry.
                match unit {
                    MoveUnit::VShard(v) => {
                        self.maps.entry(src_dc).or_default().insert(v, (to, MapEpoch(epoch + 1)));
                        self.note(format!("map DC{} v{} -> group {} epoch {}", src_dc.0, v.0, to.0, epoch + 1));
                        self.broadcast_map(src_dc);
                    }
                    MoveUnit::Key(b) => {
                        self.homes.insert(b, (dst_dc, DirEpoch(epoch + 1)));
                        self.history.moved_homes.insert(b);
                        self.history.key_homes.entry(b).or_default().push((self.now, dst_dc));
                        self.note(format!("directory {b:?} -> DC{} epoch {}", dst_dc.0, epoch + 1));
                    }
                }
                if self.reach_mover(Point::of_swap(unit)) {
                    return;
                }
                self.set_stage(Stage::Activate);
            }
            Stage::Activate => {
                if self.move_step(Admin::Activate { group: to, unit, epoch: epoch + 1 }, to) {
                    if let Some(at) = self.moving.as_ref().and_then(|m| m.frozen_at) {
                        let ms = self.now.saturating_sub(at) / MS;
                        self.note(format!("move of {unit:?} paused {ms} ms (frozen to active)"));
                        self.move_pause_max_ms = self.move_pause_max_ms.max(ms);
                    }
                    self.set_stage(Stage::Kept);
                }
            }
            Stage::Kept => {
                if self.move_step(Admin::Kept { group: to, unit, epoch: epoch + 1 }, to) {
                    self.set_stage(Stage::Release);
                }
            }
            Stage::Release => {
                if let MoveUnit::Key(key) = unit {
                    // As `HomeMover::note_left` and `HomeMover::arrived`.
                    self.left.insert((src_dc, key), LeftKey { key, dc: dst_dc, epoch: DirEpoch(epoch + 1) });
                    self.left.remove(&(dst_dc, key));
                }
                // As `HomeMover::release`: a restored source may serve the key.
                let heir = self.restored_as(from);
                let again = heir != from && matches!(unit, MoveUnit::Key(_));
                if again && !self.moving.as_ref().is_some_and(|m| m.refrozen) {
                    if self.move_step(Admin::FreezeStray { group: heir, unit, epoch: epoch + 1 }, heir) {
                        self.set_stage(Stage::Release);
                        self.moving.iter_mut().for_each(|m| m.refrozen = true);
                    }
                    return;
                }
                if self.move_step(Admin::Release { group: from, unit, home: dst_dc, epoch: epoch + 1 }, from) {
                    self.finish_move();
                }
            }
            Stage::Unfreeze => {
                if self.move_step(Admin::Unfreeze { group: from, unit, epoch: epoch + 1 }, from) {
                    self.set_stage(Stage::DropImport);
                }
            }
            Stage::DropImport if self.moving.as_ref().is_some_and(|m| m.old_copy) => {
                // As `cluster::let_go`.
                let heir = self.restored_as(to);
                if !self.moving.as_ref().is_some_and(|m| m.refrozen) {
                    if self.move_step(Admin::Freeze { group: heir, unit, epoch: epoch + 1 }, heir) {
                        self.set_stage(Stage::DropImport);
                        self.moving.iter_mut().for_each(|m| m.refrozen = true);
                    }
                } else if self.move_step(Admin::Release { group: heir, unit, home: src_dc, epoch: epoch + 1 }, heir) {
                    self.finish_move();
                }
            }
            Stage::DropImport => {
                if self.move_step(Admin::DropImport { group: to, unit, epoch: epoch + 1 }, to) {
                    self.finish_move();
                }
            }
            Stage::Serve => {
                let admin = match unit {
                    MoveUnit::VShard(_) => Admin::Unfreeze { group: to, unit, epoch: epoch + 1 },
                    MoveUnit::Key(_) => Admin::Activate { group: to, unit, epoch: epoch + 1 },
                };
                if self.move_step(admin, to) {
                    self.set_stage(Stage::Kept);
                }
            }
            // As `cluster::came`: done, it had an old copy.
            Stage::Came => {
                let began = self.moving.as_ref().map_or(0, |m| m.began);
                let heir = self.restored_as(to);
                if self.move_step(Admin::FreezeStray { group: heir, unit, epoch: began }, heir) {
                    self.never_came();
                }
            }
        }
    }

    /// The restored target of the move lacks what the move brought: the unit
    /// goes back to the source while that has it.
    fn never_came(&mut self) {
        let has = self.moving.as_ref().and_then(|m| match m.unit {
            MoveUnit::VShard(v) => self.holds(self.restored_as(m.from), v),
            // Refused there, the source lets nobody serve an empty one.
            MoveUnit::Key(_) => Some(true),
        });
        match has {
            None => self.set_stage(Stage::Came), // No leader now: asked again.
            Some(true) => self.give_back(),
            Some(false) => self.set_stage(Stage::Serve),
        }
    }

    /// Where the move stands, from the map or directory alone.
    fn commit_state(&self) -> Commit {
        let Some(m) = self.moving.as_ref() else { return Commit::Unknown };
        let (e, next) = (m.epoch, m.epoch + 1);
        match m.unit {
            MoveUnit::VShard(v) => match self.maps.get(&m.src_dc).and_then(|x| x.get(&v)).copied() {
                Some((g, MapEpoch(x))) if g == m.to && x == next && self.restored_as(g) != g => Commit::MovedTo(self.restored_as(g), next + 1),
                Some((g, MapEpoch(x))) if g == m.from && x == e => Commit::Before,
                Some((g, MapEpoch(x))) if g == m.to && x == next => Commit::Moved,
                Some((g, MapEpoch(x))) if g == m.from && x == next => Commit::Aborted,
                Some((g, MapEpoch(x))) if g == self.restored_as(m.to) && g != m.to => Commit::MovedTo(g, x),
                Some((g, MapEpoch(x))) if g == self.restored_as(m.from) && g != m.from => Commit::AbortedTo(g, x),
                _ => Commit::Unknown,
            },
            MoveUnit::Key(b) => match self.homes.get(&b).copied() {
                Some((dc, DirEpoch(x))) if dc == m.src_dc && x == e => Commit::Before,
                Some((dc, DirEpoch(x))) if dc == m.dst_dc && x == next => match self.restored_as(m.to) {
                    heir if heir != m.to => Commit::MovedTo(heir, next),
                    _ => Commit::Moved,
                },
                Some((dc, DirEpoch(x))) if dc == m.src_dc && x == next => Commit::Aborted,
                _ => Commit::Unknown,
            },
        }
    }

    /// The abort swap: the unit stays at the source at the next epoch
    /// (the source unfreezes, the target drops its import).
    fn abort_swap(&mut self) {
        let Some(m) = self.moving.as_ref() else { return };
        let (unit, dc, from, next) = (m.unit, m.src_dc, m.from, m.epoch + 1);
        match unit {
            MoveUnit::VShard(v) => {
                self.maps.entry(dc).or_default().insert(v, (from, MapEpoch(next)));
                self.note(format!("map DC{} v{} abort swap to group {} epoch {next}", dc.0, v.0, from.0));
                self.broadcast_map(dc);
            }
            MoveUnit::Key(b) => {
                self.homes.insert(b, (dc, DirEpoch(next)));
                self.note(format!("directory {b:?} abort swap to DC{} epoch {next}", dc.0));
            }
        }
        self.set_stage(Stage::Unfreeze);
    }

    /// The vshard on its way is group `g`'s from `epoch` on, if it is not
    /// yet.
    fn give_moved(&mut self, g: GroupId, epoch: u64) {
        let Some((dc, MoveUnit::VShard(v))) = self.moving.as_ref().map(|m| (m.src_dc, m.unit)) else { return };
        if self.maps.entry(dc).or_default().insert(v, (g, MapEpoch(epoch))) != Some((g, MapEpoch(epoch))) {
            self.note(format!("map DC{} v{} -> group {} epoch {epoch} (its group was lost)", dc.0, v.0, g.0));
            self.broadcast_map(dc);
        }
    }

    /// The restored target of the move never got the import: the source,
    /// which still has the vshard, serves it again.
    fn give_back(&mut self) {
        let Some(from) = self.moving.as_ref().map(|m| self.restored_as(m.from)) else { return };
        let Some(m) = self.moving.as_mut() else { return };
        m.from = from;
        m.epoch += 1;
        let (unit, dc, epoch) = (m.unit, m.src_dc, m.epoch + 1);
        if let MoveUnit::Key(b) = unit {
            self.left.remove(&(dc, b));
            self.homes.insert(b, (dc, DirEpoch(epoch)));
            self.history.key_homes.entry(b).or_default().push((self.now, dc));
            self.note(format!("directory {b:?} back to DC{} epoch {epoch} (its group was lost)", dc.0));
        }
        self.give_moved(from, epoch);
        self.set_stage(Stage::Unfreeze);
    }

    pub(crate) fn finish_move(&mut self) {
        if let Some(m) = self.moving.take() {
            self.note(format!("move of {:?} finished", m.unit));
            if let MoveUnit::Key(key) = m.unit {
                if self.home_of(key) == m.dst_dc {
                    self.note_came(key, self.restored_as(m.to));
                }
            }
            self.start_quiet_window(m.unit);
        }
        self.moves_done += 1;
    }

    /// A home move of `unit` ended (moved, aborted or left): its key stays
    /// quiet for `HOME_MOVE_GRACE_MS` more (rule 1), longer with added faults.
    fn start_quiet_window(&mut self, unit: MoveUnit) {
        let now = self.now;
        self.quiet_until.retain(|_, until| *until > now);
        if let MoveUnit::Key(b) = unit {
            let grace = crate::world::HOME_MOVE_GRACE_MS + self.cfg.extra.delivery_lag_ms();
            self.quiet_until.insert(b, now + grace * MS);
        }
    }

    /// True while key `b` is in a home move's quiet window (rule 1).
    pub fn home_quiet(&self, b: Key) -> bool {
        self.moving.as_ref().is_some_and(|m| m.unit == MoveUnit::Key(b)) || self.quiet_until.get(&b).is_some_and(|until| self.now < *until)
    }

    /// The mover dies; a new one resolves the move from the map or
    /// directory alone: still (A, e) -> abort by swapping to
    /// (A, e+1); (B, e+1) -> finish; (A, e+1) -> the abort swap already
    /// happened.
    pub(crate) fn crash_mover(&mut self) {
        let Some(m) = self.moving.as_ref() else { return };
        let (unit, stage) = (m.unit, m.stage);
        self.note(format!("mover crashes during {stage:?} of {unit:?}"));
        match self.commit_state() {
            Commit::Before => self.abort_swap(),
            // `m.to` is the restored group already.
            Commit::Moved if matches!(stage, Stage::Came | Stage::Serve) => self.set_stage(Stage::Came),
            Commit::Moved => self.set_stage(Stage::Activate),
            Commit::Aborted => self.set_stage(Stage::Unfreeze),
            // The map's later epoch is the move's from here on.
            Commit::MovedTo(g, x) => {
                if let Some(m) = self.moving.as_mut() {
                    (m.to, m.epoch) = (g, x - 1);
                }
                self.give_moved(g, x);
                self.set_stage(Stage::Came);
            }
            Commit::AbortedTo(g, x) => {
                if let Some(m) = self.moving.as_mut() {
                    (m.from, m.epoch) = (g, x - 1);
                }
                self.set_stage(Stage::Unfreeze);
            }
            Commit::Unknown => {
                self.note(format!("move of {unit:?} left in an unknown map or directory state"));
                self.set_stage(Stage::Freeze);
                self.moving = None;
                self.start_quiet_window(unit);
            }
        }
    }

    // ----- member changes ---------------------------------------------------

    fn maybe_change_members(&mut self) {
        let eligible = self.cfg.members
            && !self.cfg.extra.copies
            && self.replica_change.is_none()
            && self.faults_on_or_workload()
            && self.member_changes_done < MAX_MEMBER_CHANGES
            && self.bootstrapped();
        if !eligible || !self.rng.gen_bool(0.1) {
            return;
        }
        let groups: Vec<(GroupId, Vec<usize>)> = self.groups.iter().filter(|(_, v)| v.len() >= 3).map(|(g, v)| (*g, v.clone())).collect();
        if groups.is_empty() {
            return;
        }
        let (group, full) = groups[self.rng.gen_range(0..groups.len())].clone();
        let victim = full[self.rng.gen_range(0..full.len())];
        self.note(format!("member change: group {} removes node {} for a while", group.0, victim + 1));
        let now = self.now;
        self.member_change = Some(MemberChange { group, victim, full, stage: MemberStage::Remove, stage_started: now, task: None });
    }

    fn set_member_stage(&mut self, stage: MemberStage) {
        let now = self.now;
        let Some(mc) = self.member_change.as_mut() else { return };
        if let Some(t) = mc.task.take() {
            if let Some(task) = self.tasks.get_mut(t) {
                task.done = true;
            }
        }
        mc.stage = stage;
        mc.stage_started = now;
    }

    /// Run the current admin step of the member change on `nodes`; true
    /// when one of them reported it done.
    fn member_step(&mut self, admin: Admin, nodes: Vec<usize>) -> bool {
        let Some(mc) = self.member_change.as_ref() else { return false };
        match mc.task {
            Some(t) => self.task_done(t),
            None => {
                let t = self.add_task(admin, nodes, false, false);
                if let Some(mc) = self.member_change.as_mut() {
                    mc.task = Some(t);
                }
                false
            }
        }
    }

    /// Drive the member change: remove the victim (the leader proposes;
    /// `World::groups` follows once it is done), hold, join it again, add
    /// it back. A victim that keeps leading is asked to hand over.
    fn drive_members(&mut self) {
        let Some(mc) = self.member_change.as_ref() else {
            self.maybe_change_members();
            return;
        };
        let (g, victim, full, stage, started) = (mc.group, mc.victim, mc.full.clone(), mc.stage, mc.stage_started);
        let without: Vec<usize> = full.iter().copied().filter(|n| *n != victim).collect();
        match stage {
            MemberStage::Remove => {
                let admin = Admin::ChangeMembers { group: g, voters: self.node_ids(&without), learners: self.replica_ids(g) };
                if self.member_step(admin, full.clone()) {
                    self.behind.retain(|(h, n), _| *h != g || without.contains(n));
                    self.groups.insert(g, without);
                    self.broadcast_members(g);
                    self.note(format!("group {} runs without node {}", g.0, victim + 1));
                    let until = self.now + self.rng.gen_range(2_000..8_000) * MS;
                    self.set_member_stage(MemberStage::Hold(until));
                } else if self.now.saturating_sub(started) > TRANSFER_AFTER && self.helpers[victim].roles.get(&g) == Some(&Role::Leader) {
                    let to = self.node_ids(&without)[self.rng.gen_range(0..without.len())];
                    self.helper_send(victim, &ToEngine::Admin(Admin::TransferLeader { group: g, to }));
                }
            }
            MemberStage::Hold(until) => {
                if self.now >= until {
                    let added = self.next_voter(g, victim);
                    if let Some(mc) = self.member_change.as_mut().filter(|_| added != victim) {
                        mc.full = without.into_iter().chain([added]).collect();
                        mc.victim = added;
                    }
                    self.set_member_stage(MemberStage::Join);
                }
            }
            MemberStage::Join => {
                if self.member_step(Admin::JoinGroup { group: g }, vec![victim]) {
                    self.set_member_stage(MemberStage::AddBack);
                }
            }
            MemberStage::AddBack => {
                // Asked of every member: once the change applied, the node
                // added back may lead, and only the leader answers (sim
                // seed 5357 waited forever on the other two).
                let admin = Admin::ChangeMembers { group: g, voters: self.node_ids(&full), learners: self.replica_ids(g) };
                if self.member_step(admin, full.clone()) {
                    self.behind.retain(|(h, n), _| *h != g || full.contains(n));
                    self.groups.insert(g, full);
                    self.broadcast_members(g);
                    self.note(format!("group {} has node {} back", g.0, victim + 1));
                    self.set_member_stage(MemberStage::Remove);
                    self.member_change = None;
                    self.member_changes_done += 1;
                } else {
                    // Joined again meanwhile: it may hear only now that it
                    // was removed, and remove its files.
                    self.helper_send(victim, &ToEngine::Admin(Admin::JoinGroup { group: g }));
                }
            }
        }
    }

    // ----- restores of 1-voter groups -----------------------------------------

    /// Restore 1-voter group `from` as a new group on node `node`, as the
    /// planner does once its voter is gone (the caller says when: the
    /// detector is not simulated). The admin ticks run its steps. The new
    /// group's id, the first free one of `from`'s DC; `None` while another
    /// restore runs.
    pub fn restore_group(&mut self, from: GroupId, node: usize) -> Option<GroupId> {
        if self.restoring.is_some() {
            return None;
        }
        let dc = self.group_dc.get(&from).copied().unwrap_or(DcId(1));
        let to = (1..=GroupId::IN_DC_MAX).filter_map(|n| GroupId::in_dc(dc, n)).find(|g| !self.groups.contains_key(g))?;
        self.note(format!("restore of group {} as group {} on node {}", from.0, to.0, node + 1));
        self.restoring = Some(SimRestore { from, to, node, stage: RestoreStage::Base, tasks: Vec::new() });
        Some(to)
    }

    /// The group that serves `g` now: `g`, or the last group of its
    /// restores.
    pub(crate) fn restored_as(&self, mut g: GroupId) -> GroupId {
        while let Some(to) = self.restored.get(&g) {
            g = *to;
        }
        g
    }

    /// Whether `g` was lost and restored, or is what one was restored as.
    fn was_restored(&self, g: GroupId) -> bool {
        self.restored.iter().any(|(old, new)| [*old, *new].contains(&g))
    }

    /// The newest snapshot index of `group` in S3.
    pub(crate) fn newest_snapshot(&self, group: GroupId) -> Option<LogIndex> {
        let dc = self.group_dc.get(&group).copied().unwrap_or(DcId(1));
        let prefix = format!("{}/{}/snap/", dc.0, group.0);
        self.s3.range(prefix.clone()..).take_while(|(k, _)| k.starts_with(&prefix)).filter_map(|(k, _)| k[prefix.len()..].parse::<u64>().ok()).max().map(LogIndex)
    }

    /// Drive the restore: its steps in order, each once the one before is
    /// done.
    fn drive_restore(&mut self) {
        let Some(r) = self.restoring.as_ref() else { return };
        let (from, to, node, stage) = (r.from, r.to, r.node, r.stage);
        let done = r.tasks.iter().all(|t| self.task_done(*t));
        match stage {
            // The last copy says what it holds (`note_rescue`). One that does
            // not say so now hears a leader again, perhaps: the attempt ends,
            // as `restore::check_rescue` ends it, and other groups get theirs.
            RestoreStage::Base if self.cfg.extra.rescues && self.last_copy(from, node).is_none() => {
                self.note(format!("restore of group {} stopped: node {} hears a leader or is down", from.0, node + 1));
                self.restoring = None;
            }
            RestoreStage::Base => match self.store_restored_base(from, to) {
                Ok((index, term)) => {
                    if self.cfg.extra.rescues {
                        self.note_rescue(from, to, node, index);
                    }
                    self.restore_fence(from, to, node);
                    let t = self.add_task(Admin::RestoreGroup { group: to, from, index, term }, vec![node], false, false);
                    self.set_restore(RestoreStage::Start, vec![t]);
                }
                Err(e) => {
                    self.note(format!("restore of group {} stopped: {e}", from.0));
                    self.restoring = None;
                }
            },
            RestoreStage::Start if done => {
                let leaving = self.moving.as_ref().filter(|m| m.src_dc != m.dst_dc && self.restored_as(m.from) == to).map(|m| (m.unit, m.epoch + 1));
                let tasks = leaving.map(|(unit, epoch)| self.add_task(Admin::FreezeStray { group: to, unit, epoch }, vec![node], false, false));
                self.set_restore(RestoreStage::Hold, tasks.into_iter().collect());
            }
            RestoreStage::Hold if done => {
                let tasks = self.restore_map(from, to, node);
                self.set_restore(RestoreStage::Serve, tasks);
            }
            RestoreStage::Serve if done => {
                self.note(format!("restore of group {} as group {} finished", from.0, to.0));
                self.restoring = None;
                // The planner ends the moves of the group (`take_moves_of`).
                if self.moving.as_ref().is_some_and(|m| [m.from, m.to].iter().any(|g| self.restored_as(*g) == to)) {
                    self.crash_mover();
                }
            }
            RestoreStage::Start | RestoreStage::Hold | RestoreStage::Serve => {}
        }
    }

    /// Each stray vshard goes once the group the map names has it for good. A
    /// move of it that runs, or a newer map entry, ends the steps.
    fn drive_strays(&mut self) {
        let lists = self.helpers.iter().flat_map(|h| h.status.values()).filter(|s| s.role == Role::Leader);
        let found: BTreeSet<(GroupId, VShardId)> = lists.flat_map(|s| s.strays.iter().map(|v| (s.group, *v))).collect();
        let mut old = std::mem::take(&mut self.letting_go);
        for (group, v) in found {
            let Some(at) = self.stray_owner(group, v) else { continue };
            let unit = MoveUnit::VShard(v);
            let last = old.get(&(group, v)).filter(|s| s.at == at).map(|s| s.task);
            let task = match last.map(|t| (t, self.task_done(t), &self.tasks[t].admin)) {
                Some((t, false, _)) => t,
                Some((_, true, Admin::Kept { .. })) => self.group_task(group, Admin::DropImport { group, unit, epoch: at.1 .0 }),
                _ => self.group_task(at.0, Admin::Kept { group: at.0, unit, epoch: at.1 .0 }),
            };
            if last == Some(task) {
                old.remove(&(group, v));
            }
            self.letting_go.insert((group, v), SimStray { at, task });
        }
        for s in old.into_values() {
            self.tasks[s.task].done = true;
        }
    }

    /// A step for `group`'s leader.
    fn group_task(&mut self, group: GroupId, admin: Admin) -> usize {
        let nodes = self.groups.get(&group).cloned().unwrap_or_default();
        self.add_task(admin, nodes, false, false)
    }

    /// The map entry of `v`, which `group` still has and does not serve;
    /// `None` if that is its own or a move of `v` runs.
    fn stray_owner(&self, group: GroupId, v: VShardId) -> Option<(GroupId, MapEpoch)> {
        let dc = *self.group_dc.get(&group)?;
        let moving = self.moving.as_ref().is_some_and(|m| (m.src_dc, m.unit) == (dc, MoveUnit::VShard(v)));
        let entry = self.maps.get(&dc)?.get(&v).copied()?;
        (!moving && entry.0 != group && !self.restored.contains_key(&group)).then_some(entry)
    }

    /// `admin` was refused as the first step of `cluster::let_go`: the vshard is
    /// no import. Its leader froze it already (`freeze_strays`).
    fn stray_is_no_import(&mut self, admin: &Admin) {
        for s in self.letting_go.values() {
            let task = &mut self.tasks[s.task];
            let Admin::DropImport { group, unit, epoch } = task.admin else { continue };
            if task.admin == *admin {
                task.admin = Admin::Release { group, unit, home: group.dc().unwrap_or(DcId(1)), epoch };
            }
        }
    }

    fn set_restore(&mut self, stage: RestoreStage, tasks: Vec<usize>) {
        if let Some(r) = self.restoring.as_mut() {
            r.stage = stage;
            r.tasks = tasks;
        }
    }

    /// The real helper's `restore::store_base`: `from`'s chain in S3 merged
    /// up to its newest snapshot S, stored as `to`'s base at S, and `from`'s
    /// side part at S copied under `to`. Returns S and the term of its last
    /// entry.
    fn store_restored_base(&mut self, from: GroupId, to: GroupId) -> Result<(LogIndex, u64), String> {
        let newest = self.newest_snapshot(from).ok_or_else(|| format!("group {} has no snapshot: nothing to restore from", from.0))?;
        let (index, merged) = self.base_at(from, newest)?;
        let end = plinth_state::snapfile::end(&mut merged.as_slice()).map_err(|e| format!("group {}'s snapshot at {}: {e}", from.0, index.0))?;
        let home = self.group_dc.get(&from).copied().unwrap_or(DcId(1));
        let left = self.keys_elsewhere(home);
        let mut base = Vec::new();
        plinth_state::snapfile::regroup(&mut merged.as_slice(), to, &left, &mut base).map_err(|e| format!("regroup of group {}'s snapshot at {}: {e}", from.0, index.0))?;
        self.s3.insert(object_key::<E>(to, &Uploaded::Snapshot { index }, 0), base);
        let side = side_prefix(from, index);
        let part = self.s3.range(side.clone()..).next().filter(|(k, _)| k.starts_with(&side)).map(|(k, v)| (k[side.len()..].to_string(), v.clone()));
        if let Some((time, bytes)) = part {
            self.s3.insert(format!("{}{time}", side_prefix(to, index)), bytes);
        }
        Ok(end)
    }

    /// As `homemove::keys_elsewhere`: the keys noted as gone from `dc`, and the
    /// one whose move there is not over.
    fn keys_elsewhere(&self, dc: DcId) -> Vec<LeftKey> {
        let mut away: BTreeMap<Key, LeftKey> = self.left.iter().filter(|((d, _), _)| *d == dc).map(|((_, key), l)| (*key, *l)).collect();
        if let Some(m) = self.moving.as_ref().filter(|m| m.dst_dc == dc) {
            if let MoveUnit::Key(key) = m.unit {
                away.insert(key, LeftKey { key, dc: m.src_dc, epoch: DirEpoch(m.began) });
            }
        }
        away.into_values().collect()
    }

    /// The fence: `from` loses its voter and names `to`, every engine of
    /// its DC hears `DropGroup { from, to }`, and `to` gets `node` as its voter.
    fn restore_fence(&mut self, from: GroupId, to: GroupId, node: usize) {
        let dc = self.group_dc.get(&from).copied().unwrap_or(DcId(1));
        self.behind.retain(|(g, _), _| *g != from);
        self.groups.insert(from, Vec::new());
        self.restored.insert(from, to);
        self.broadcast_members(from);
        // Its own DC only: other DCs learn it from the restored group's
        // frames (docs/SCALE.md, "Restores").
        self.broadcast_in(dc, &ToEngine::Admin(Admin::DropGroup { group: from, to }));
        self.groups.insert(to, vec![node]);
        self.group_dc.insert(to, dc);
        // The mover's step goes on in the new group; other steps end.
        let step = self.moving.as_ref().and_then(|m| m.task);
        for (n, t) in self.tasks.iter_mut().enumerate().filter(|(_, t)| !t.done && t.admin.group() == from) {
            if Some(n) == step {
                (t.admin, t.nodes) = (t.admin.clone().for_group(to), vec![node]);
            } else {
                t.done = true;
            }
        }
        self.broadcast_members(to);
        self.note(format!("group {} fenced, restored as group {}", from.0, to.0));
    }

    /// Each vshard `from` serves goes to `to` at the next epoch (the map's
    /// compare-and-swap) and is served from its `Unfreeze` there: the
    /// tasks of those steps.
    fn restore_map(&mut self, from: GroupId, to: GroupId, node: usize) -> Vec<usize> {
        let dc = self.group_dc.get(&from).copied().unwrap_or(DcId(1));
        let moved: Vec<(VShardId, u64)> =
            self.maps.get(&dc).map(|m| m.iter().filter(|(_, (g, _))| *g == from).map(|(v, (_, e))| (*v, e.0 + 1)).collect()).unwrap_or_default();
        let map = self.maps.entry(dc).or_default();
        for (v, e) in &moved {
            map.insert(*v, (to, MapEpoch(*e)));
        }
        self.note(format!("map DC{}: the {} vshards of group {} -> group {}", dc.0, moved.len(), from.0, to.0));
        self.broadcast_map(dc);
        // One on its way here is its mover's: what the snapshot has of it may
        // be from before the move.
        let coming = self.moving.as_ref().filter(|m| self.restored_as(m.to) == to).map(|m| m.unit);
        let mut tasks = Vec::new();
        for (v, e) in moved.into_iter().filter(|(v, _)| coming != Some(MoveUnit::VShard(*v))) {
            tasks.push(self.add_task(Admin::Unfreeze { group: to, unit: MoveUnit::VShard(v), epoch: e }, vec![node], false, false));
        }
        tasks
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Groups 1 and 2 of DC 1, as the simulator names them (group 1 is
    /// 281474976710657 = 1 << 48 | 1 in file names).
    fn g1() -> GroupId {
        GroupId::in_dc(DcId(1), 1).unwrap()
    }
    fn g2() -> GroupId {
        GroupId::in_dc(DcId(1), 2).unwrap()
    }

    use crate::kv::KvSim;

    #[test]
    fn export_keys_name_a_kind_by_its_letter_or_its_number() {
        let at = |key| export_key::<KvSim>(DcId(1), MoveUnit::Key(key), 4);
        assert_eq!(at(plinth_kvtest::key(3)), "dc1:move/k3/4");
        assert_eq!(at(Key { kind: 1, id: 3 }), "dc1:move/k1.3/4");
    }
    use crate::SimConfig;
    use plinth_core::{Key, LogIndex};

    #[test]
    fn gc_drops_dead_blocks_and_covered_segments_on_every_voter() {
        let mut w = crate::kv::two_dc_world();
        let mut holders = w.groups.get(&g1()).cloned().unwrap_or_default();
        holders.push(0);
        holders.sort_unstable();
        holders.dedup();
        let blk = |g, gen| FileId { group: GroupId::in_dc(DcId(1), g).unwrap(), gen: LogIndex(gen), crc: 1, len: 4 }.key();
        let seg = |i: u64| format!("warm/281474976710657/{i:020}.seg");
        for &j in &holders {
            for path in [blk(1, 5), blk(1, 6), blk(2, 5)] {
                w.nodes[j].disk.put_durable(&path, b"blk".to_vec());
            }
            for i in 1..=5 {
                w.nodes[j].disk.put_durable(&seg(i), format!("s{i}").into_bytes());
            }
        }
        for i in 1..=5 {
            // Segment 3's S3 copy is not this one: never removed.
            let bytes = if i == 3 { b"other".to_vec() } else { format!("s{i}").into_bytes() };
            w.s3.insert(object_key::<KvSim>(g1(), &Uploaded::Warm { index: LogIndex(i) }, 0), bytes);
        }
        w.s3.insert(blk(1, 5), b"blk".to_vec());
        let mut st = GroupStatus {
            group: g1(),
            role: Role::Leader,
            term: 1,
            commit: LogIndex(1),
            applied: LogIndex(1),
            first_index: LogIndex(1),
            learner_match: None,
            loading: false,
            load: 0,
            hot: vec![],
            keep_warm: vec![LogIndex(2)],
            warm_floor: Some(LogIndex(4)),
            snap_floor: None,
            snap_whole: None,
            dead_blocks: Some(vec![blk(1, 5), blk(1, 7), blk(2, 5)]),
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
        let has = |w: &crate::kv::KvWorld, path: &str| holders.iter().filter(|j| w.nodes[**j].disk.read_path(path).is_some()).count();
        w.collect(0, &st);
        // The dead block (another group's is not ours) and segment 1 (below
        // the floor, archived, not kept) go from every holder.
        assert_eq!(w.blocks.dropped, 2 * holders.len() as u64);
        assert_eq!(w.blocks.freed, 1, "one dead block file (blk 1/7 was nowhere)");
        assert_eq!((has(&w, &blk(1, 5)), has(&w, &seg(1))), (0, 0));
        for path in [blk(1, 6), blk(2, 5), seg(2), seg(3), seg(4), seg(5)] {
            assert_eq!(has(&w, &path), holders.len(), "{path}");
        }
        // Listed again (the state keeps a dead file for an hour): nothing
        // more to drop.
        w.collect(0, &st);
        assert_eq!((w.blocks.dropped, w.blocks.freed), (2 * holders.len() as u64, 1));
        // S3 lost two dead files: the whole one is stored again before it
        // goes, the damaged one stays.
        let whole = b"dead".to_vec();
        let lost = FileId::of(g1(), LogIndex(8), &whole).key();
        for &j in &holders {
            w.nodes[j].disk.put_durable(&lost, whole.clone());
        }
        st.dead_blocks = Some(vec![lost.clone(), blk(1, 6)]);
        w.collect(0, &st);
        assert_eq!((has(&w, &lost), has(&w, &blk(1, 6))), (0, holders.len()));
        assert_eq!((w.s3.get(&lost), w.s3.contains_key(&blk(1, 6)), w.blocks.stored_again), (Some(&whole), false, 1));
        // No key has a slice run: every closed segment is covered, but the
        // newest may be open.
        st.warm_floor = None;
        w.collect(0, &st);
        assert_eq!((has(&w, &seg(4)), has(&w, &seg(5))), (0, holders.len()));
        assert_eq!(has(&w, &seg(3)), holders.len());
        assert!(w.s3.len() >= 5, "S3 keeps everything");
        // While the leader loads, its floor is not known.
        let loading = GroupStatus { loading: true, dead_blocks: None, keep_warm: vec![], ..st };
        w.collect(0, &loading);
        assert_eq!(has(&w, &seg(2)), holders.len());
    }

    /// The list of the block files to keep, in two parts: what is older and
    /// not on it goes on every voter. Not by a part whose start is lost.
    #[test]
    fn block_files_nobody_keeps_go_on_every_voter() {
        let mut w = crate::kv::two_dc_world();
        let holders = w.holders(0, g1());
        let blk = |gen| FileId { group: g1(), gen: LogIndex(gen), crc: 1, len: 3 };
        for gen in 5..=9 {
            w.s3.insert(blk(gen).key(), b"blk".to_vec());
            for &j in &holders {
                w.nodes[j].disk.put_durable(&blk(gen).key(), b"blk".to_vec());
            }
        }
        let has = |w: &crate::kv::KvWorld| -> Vec<Vec<u64>> {
            holders.iter().map(|j| (5..=9).filter(|gen| w.nodes[*j].disk.read_path(&blk(*gen).key()).is_some()).collect()).collect()
        };
        let part = |after: Option<u64>, gens: &[u64], more| {
            let files = gens.iter().map(|gen| blk(*gen)).collect();
            FromEngine::KeptBlocks { group: g1(), below: LogIndex(9), after: after.map(blk), files, more }
        };
        w.on_from_engine(0, part(Some(6), &[], false));
        w.on_from_engine(0, part(None, &[6], true));
        assert_eq!(has(&w), vec![vec![5, 6, 7, 8, 9]; holders.len()]);
        w.on_from_engine(0, part(Some(6), &[8], false));
        assert_eq!(has(&w), vec![vec![6, 8, 9]; holders.len()]);
        assert_eq!((w.blocks.freed, w.s3.contains_key(&blk(5).key())), (2, true));
    }

    #[test]
    fn snapshot_fetches_get_the_merged_chain_never_a_lone_delta() {
        let mut w = crate::kv::two_dc_world();
        let mut st = plinth_kvtest::State::new(g1(), DcId(1), &plinth_core::config::Tune::default());
        let mut snap = || {
            st.snapshot_begin().unwrap();
            let mut out = Vec::new();
            while let Some(chunk) = st.snapshot_next(1 << 20) {
                out.extend_from_slice(&chunk);
            }
            out
        };
        let (first, second) = (snap(), snap());
        let key = |i| object_key::<KvSim>(g1(), &Uploaded::Snapshot { index: LogIndex(i) }, 0);
        w.s3.insert(key(2), first.clone());
        w.s3.insert(key(5), second.clone());
        let mut want = Vec::new();
        plinth_state::snapfile::merge(&mut &first[..], &mut [&mut &second[..] as &mut dyn std::io::Read], &mut want).unwrap();
        assert_eq!(w.base_at(g1(), LogIndex(5)), Ok((LogIndex(5), want.clone())));
        // The log may start below a snapshot index: the first one at or
        // after `needed` is served, never one ending below it.
        assert_eq!(w.base_at(g1(), LogIndex(3)), Ok((LogIndex(5), want)));
        let mut alone = Vec::new();
        plinth_state::snapfile::merge(&mut &first[..], &mut [], &mut alone).unwrap();
        assert_eq!(w.base_at(g1(), LogIndex(2)), Ok((LogIndex(2), alone)));
        assert!(w.base_at(g1(), LogIndex(6)).unwrap_err().starts_with("not yet"));
        // A chain that does not start whole is refused, never served.
        w.s3.insert(key(1), b"not whole".to_vec());
        assert!(w.base_at(g1(), LogIndex(5)).unwrap_err().contains("merge"));
    }

    #[test]
    fn snapshots_below_the_newest_trimmed_whole_file_are_pruned() {
        let mut w = crate::kv::two_dc_world();
        let mut st = plinth_kvtest::State::new(g1(), DcId(1), &plinth_core::config::Tune::default());
        st.snapshot_begin().unwrap();
        let mut whole = Vec::new();
        while let Some(chunk) = st.snapshot_next(1 << 20) {
            whole.extend_from_slice(&chunk);
        }
        let path = |i: u64, ext| format!("snap/281474976710657/{i:020}.{ext}");
        // Not snapshot files: deltas that are not whole.
        w.nodes[0].disk.put_durable(&path(2, "base"), b"b2".to_vec());
        w.nodes[0].disk.put_durable(&path(3, "snap"), b"d3".to_vec());
        w.nodes[0].disk.put_durable(&path(5, "snap"), whole.clone());
        w.nodes[0].disk.put_durable(&path(6, "snap"), b"d6".to_vec());
        let status = |first, loading| GroupStatus {
            group: g1(),
            role: Role::Keeper,
            term: 1,
            commit: LogIndex(9),
            applied: LogIndex(9),
            first_index: LogIndex(first),
            learner_match: None,
            loading,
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
        };
        assert_eq!(w.prune_snapshots(0, &status(5, false)), 0, "not trimmed past the whole file");
        assert_eq!(w.prune_snapshots(0, &status(9, true)), 0, "loading");
        assert_eq!(w.prune_snapshots(0, &status(9, false)), 2);
        let left: Vec<String> = w.nodes[0].disk.list("snap/281474976710657").unwrap();
        assert_eq!(left, vec![format!("{:020}.snap", 5), format!("{:020}.snap", 6)]);
        assert_eq!(w.prune_snapshots(0, &status(9, false)), 0);
    }

    #[test]
    fn a_refused_merge_drops_its_file_and_an_unknown_one_keeps_it() {
        let mut w = crate::kv::two_dc_world();
        let mut holders = w.groups.get(&g1()).cloned().unwrap_or_default();
        holders.push(0);
        holders.sort_unstable();
        holders.dedup();
        let merge = |gen| {
            let id = FileId { group: g1(), gen: LogIndex(gen), crc: 1, len: 3 };
            Admin::IndexMerge { group: g1(), merged: ObjectRef { key: id.key(), len: 3, crc: 1 }, keys: vec![] }
        };
        let key = |a: &Admin| match a {
            Admin::IndexMerge { merged, .. } => merged.key.clone(),
            _ => unreachable!("an IndexMerge"),
        };
        let (refused, unknown) = (merge(5), merge(6));
        for &j in &holders {
            for a in [&refused, &unknown] {
                w.nodes[j].disk.put_durable(&key(a), b"blk".to_vec());
            }
        }
        w.on_from_engine(0, FromEngine::AdminDone { admin: refused.clone(), result: Err(AdminError::Refused("key moved".into())) });
        w.on_from_engine(0, FromEngine::AdminDone { admin: unknown.clone(), result: Err(AdminError::Unknown("leadership lost".into())) });
        for &j in &holders {
            // The others keep it: one may have made the same file itself, for
            // a merge that applied.
            assert_eq!(w.nodes[j].disk.read_path(&key(&refused)).is_none(), j == 0, "refused: never applies, removed here");
            assert!(w.nodes[j].disk.read_path(&key(&unknown)).is_some(), "may still apply: kept");
        }
    }

    /// A reindex reads a file of another group that S3 lost: that group's
    /// members store it again, though no client reads it.
    #[test]
    fn a_reindex_has_a_lost_file_stored_again_by_its_group() {
        let mut w = crate::kv::two_dc_world();
        let other = *w.groups.keys().find(|g| !w.groups[g].contains(&0)).expect("a group of the other DC");
        let (holder, bytes) = (w.groups[&other][1], b"a block of the other group".to_vec());
        let id = FileId::of(other, LogIndex(4), &bytes);
        let path = id.key();
        w.nodes[holder].disk.put_durable(&path, bytes.clone());
        w.lost.insert(path.clone());
        let run = RunRef { file: RunFile::Merged(ObjectRef { key: path.clone(), len: id.len, crc: id.crc }), offset: 0, len: 8 };
        let since = plinth_core::LogTime(0);
        let limits = BlockLimits { head_max: 4096, page_max: 1024, pts_since: since, rid_since: since, act_since: since, compress: true };
        let key = plinth_kvtest::key(1);
        w.on_index_runs(0, g1(), LogIndex(9), limits, &[], vec![(key, vec![run])], &[key]);
        assert_eq!(w.s3.get(&path), Some(&bytes));
        assert_eq!((w.blocks.stored_again, w.blocks.named, w.blocks.not_healed), (1, 0, 0), "and the engine heard nothing");
    }

    /// A home move of key 1 from DC1 to DC2 that reached `stage`.
    fn home_move(w: &mut crate::kv::KvWorld, stage: Stage) -> Key {
        let b = plinth_kvtest::key(1);
        let (src, dst) = (w.home_of(b), if w.home_of(b) == DcId(1) { DcId(2) } else { DcId(1) });
        let (from, to) = (w.group_in(src, b).unwrap(), w.group_in(dst, b).unwrap());
        w.begin_move(MoveUnit::Key(b), (src, dst), (from, to), 0, false);
        w.set_stage(stage);
        b
    }

    /// Item 38: a vshard moves live (base first, unfrozen); the base and
    /// the delta of one epoch are told apart by key.
    #[test]
    fn a_vshard_move_starts_with_a_live_base() {
        let mut w = crate::kv::two_dc_world();
        let unit = MoveUnit::VShard(VShardId(3));
        w.begin_move(unit, (DcId(1), DcId(1)), (g1(), g2()), 4, true);
        assert_eq!(w.moving.as_ref().unwrap().stage, Stage::Base);
        assert_eq!(w.uploaded(DcId(1), unit, 4, None), None);
        let key = |crc: u32| format!("{}-{crc:08x}", export_key::<KvSim>(DcId(1), unit, 4));
        w.s3.insert(key(1), b"base".to_vec());
        let base = w.uploaded(DcId(1), unit, 4, None).unwrap();
        assert_eq!(base.key, key(1));
        assert_eq!(w.uploaded(DcId(1), unit, 4, Some(&base)), None, "the base is not its own delta");
        w.s3.insert(key(2), b"delta".to_vec());
        assert_eq!(w.uploaded(DcId(1), unit, 4, Some(&base)).unwrap().key, key(2));
        assert_eq!(w.uploaded(DcId(1), unit, 5, None), None, "another epoch's");
        // A key's home still moves frozen first, even if asked live.
        let b = plinth_kvtest::key(1);
        w.begin_move(MoveUnit::Key(b), (DcId(1), DcId(2)), (g1(), g2()), 0, true);
        assert_eq!(w.moving.as_ref().unwrap().stage, Stage::Freeze);
        // A frozen vshard move freezes first and finds its export by key.
        w.begin_move(unit, (DcId(1), DcId(1)), (g1(), g2()), 4, false);
        assert_eq!(w.moving.as_ref().unwrap().stage, Stage::Freeze);
    }

    /// Faulty runs move shards between groups and keys between DCs, to the
    /// end: a mover that never found a key's export only showed as moves
    /// given up.
    #[test]
    fn moves_of_both_kinds_complete_in_faulty_runs() {
        // About every second run completes one of a kind.
        let mut missing = vec!["move of VShard", "move of Key"];
        for seed in 9..=30 {
            let notes = crate::kv::run(SimConfig { seed, ..SimConfig::default() }).history.notes;
            missing.retain(|unit| !notes.iter().any(|n| n.contains(unit) && n.contains("frozen to active")));
            if missing.is_empty() {
                return;
            }
        }
        panic!("none completed: {missing:?}");
    }

    #[test]
    fn a_home_move_commits_in_the_directory() {
        let mut w = crate::kv::two_dc_world();
        let b = home_move(&mut w, Stage::Swap);
        let dst = w.moving.as_ref().unwrap().dst_dc;
        // The mover commits or aborts (drawn).
        w.drive_move();
        let m = w.moving.as_ref().unwrap();
        match m.stage {
            Stage::Activate => assert_eq!(w.homes[&b], (dst, DirEpoch(1))),
            Stage::Unfreeze => assert_eq!(w.homes[&b], (m.src_dc, DirEpoch(1)), "an abort keeps the home at the next epoch"),
            other => panic!("{other:?}"),
        }
        assert_eq!(w.group_of_key(b), w.group_in(w.homes[&b].0, b), "clients follow the directory");
    }

    #[test]
    fn the_mover_aborts_some_moves_on_purpose() {
        let (mut moved, mut aborted) = (0, 0);
        for seed in 0..40 {
            let mut w = crate::kv::world(SimConfig { seed, dcs: 2, nodes: 3, groups: 2, ..SimConfig::default() });
            home_move(&mut w, Stage::Swap);
            w.drive_move();
            match w.moving.as_ref().unwrap().stage {
                Stage::Activate => moved += 1,
                Stage::Unfreeze => aborted += 1,
                other => panic!("{other:?}"),
            }
        }
        assert!(moved > 0 && aborted > 0, "{moved} moved, {aborted} aborted");
    }

    #[test]
    fn a_new_mover_resolves_a_home_move_from_the_directory() {
        let mut w = crate::kv::two_dc_world();
        // Not committed: abort by swapping to the next epoch at the source.
        let b = home_move(&mut w, Stage::Import);
        let src = w.moving.as_ref().unwrap().src_dc;
        w.crash_mover();
        assert_eq!((w.moving.as_ref().unwrap().stage, w.homes[&b]), (Stage::Unfreeze, (src, DirEpoch(1))));
        // Already aborted: unfreeze again.
        w.crash_mover();
        assert_eq!(w.moving.as_ref().unwrap().stage, Stage::Unfreeze);
        // Committed: finish.
        let mut w = crate::kv::two_dc_world();
        let b = home_move(&mut w, Stage::Release);
        let dst = w.moving.as_ref().unwrap().dst_dc;
        w.homes.insert(b, (dst, DirEpoch(1)));
        w.crash_mover();
        assert_eq!(w.moving.as_ref().unwrap().stage, Stage::Activate);
        // Changed by someone else: given up.
        w.homes.insert(b, (dst, DirEpoch(5)));
        w.crash_mover();
        assert!(w.moving.is_none());
    }

    /// `Stage::Release` on a restored source group sends `Admin::FreezeStray`
    /// (not plain `Admin::Freeze`), finishes the move cleanly on `WrongDc` or
    /// `Moved {`, and advances to `Admin::Release` when `FreezeStray` succeeds.
    #[test]
    fn release_of_restored_source_sends_freeze_stray_and_finishes_on_not_here() {
        for refusal in ["WrongDc", "Moved { epoch: MapEpoch(1) }"] {
            let mut w = crate::kv::two_dc_world();
            let b = home_move(&mut w, Stage::Release);
            let m = w.moving.as_ref().unwrap();
            let (src_dc, from, epoch) = (m.src_dc, m.from, m.epoch);
            let heir = GroupId::in_dc(src_dc, 99).expect("restored source group id");
            let voters = w.groups[&from].clone();
            w.groups.insert(heir, voters.clone());
            w.restored.insert(from, heir);
            w.drive_move();
            let task = w.moving.as_ref().and_then(|m| m.task).expect("freeze task created");
            let expected = Admin::FreezeStray { group: heir, unit: MoveUnit::Key(b), epoch: epoch + 1 };
            assert_eq!(w.tasks[task].admin, expected, "Stage::Release must send FreezeStray to restored source");
            w.admin_refused(voters[0], &expected, refusal.into());
            assert!(w.moving.is_none(), "Stage::Release must finish move on {refusal}");
        }
        // When `FreezeStray` succeeds (e.g. vshard Frozen/Inactive in snapshot),
        // `Stage::Release` advances to `Admin::Release` on `heir`.
        let mut w = crate::kv::two_dc_world();
        let b = home_move(&mut w, Stage::Release);
        let m = w.moving.as_ref().unwrap();
        let (src_dc, dst_dc, from, epoch) = (m.src_dc, m.dst_dc, m.from, m.epoch);
        let heir = GroupId::in_dc(src_dc, 99).expect("restored source group id");
        let voters = w.groups[&from].clone();
        w.groups.insert(heir, voters.clone());
        w.restored.insert(from, heir);
        w.drive_move();
        let expected = Admin::FreezeStray { group: heir, unit: MoveUnit::Key(b), epoch: epoch + 1 };
        w.admin_done(voters[0], &expected);
        w.drive_move();
        assert!(w.moving.as_ref().is_some_and(|m| m.refrozen && m.stage == Stage::Release));
        w.drive_move();
        let rel_task = w.moving.as_ref().and_then(|m| m.task).expect("release task created");
        assert_eq!(w.tasks[rel_task].admin, Admin::Release { group: heir, unit: MoveUnit::Key(b), home: dst_dc, epoch: epoch + 1 });
    }

    /// `Stage::Came` sends `Admin::FreezeStray` (not plain `Admin::Freeze`) and
    /// does not treat `"still wait for an earlier move"` as `NOT_FROZEN`.
    #[test]
    fn stage_came_sends_freeze_stray_and_ignores_wait_refusal() {
        let mut w = crate::kv::two_dc_world();
        let b = home_move(&mut w, Stage::Came);
        let m = w.moving.as_ref().unwrap();
        let (to, began) = (m.to, m.began);
        let voter = w.groups[&to][0];
        w.drive_move();
        let task = w.moving.as_ref().and_then(|m| m.task).expect("came freeze task created");
        let expected = Admin::FreezeStray { group: to, unit: MoveUnit::Key(b), epoch: began };
        assert_eq!(w.tasks[task].admin, expected, "Stage::Came must send FreezeStray");
        // A wait-for-earlier-move refusal must NOT trigger `never_came` / rollback.
        w.admin_refused(voter, &expected, "Invalid(\"entries of the unit still wait for an earlier move\")".into());
        assert_eq!(w.moving.as_ref().map(|m| m.stage), Some(Stage::Came), "wait refusal must keep Stage::Came");
        // A `NOT_FROZEN` refusal (`WrongDc`) DOES trigger `never_came` -> `give_back` (`Stage::Unfreeze`).
        w.admin_refused(voter, &expected, "WrongDc".into());
        assert_eq!(w.moving.as_ref().map(|m| m.stage), Some(Stage::Unfreeze), "WrongDc must roll back via never_came");
    }

    #[test]
    fn a_member_change_removes_a_voter_then_adds_it_back() {
        let mut w = crate::kv::two_dc_world();
        let (g, full) = w.groups.iter().next().map(|(g, v)| (*g, v.clone())).unwrap();
        let victim = full[0];
        let without: Vec<usize> = full[1..].to_vec();
        w.member_change = Some(MemberChange { group: g, victim, full: full.clone(), stage: MemberStage::Remove, stage_started: 0, task: None });
        // Remove: the leader proposes; the groups follow once it is done.
        w.drive_members();
        let remove = Admin::ChangeMembers { group: g, voters: w.node_ids(&without), learners: vec![] };
        assert_eq!(w.groups[&g], full, "unchanged until done");
        w.admin_done(full[1], &remove);
        w.drive_members();
        assert_eq!(w.groups[&g], without);
        assert!(matches!(w.member_change.as_ref().unwrap().stage, MemberStage::Hold(_)));
        // Hold, then join the victim again and add it back.
        w.now += 10_000 * MS;
        w.drive_members();
        w.drive_members();
        w.admin_done(victim, &Admin::JoinGroup { group: g });
        w.drive_members();
        w.drive_members();
        let back = Admin::ChangeMembers { group: g, voters: w.node_ids(&full), learners: vec![] };
        w.admin_done(without[0], &back);
        w.drive_members();
        assert_eq!(w.groups[&g], full);
        assert!(w.member_change.is_none());
        assert_eq!(w.member_changes_done, 1);
    }

    /// On a healthy cluster a member change that never ends fails the run,
    /// though the group serves without the member it waits for.
    #[test]
    fn a_member_change_that_never_ends_fails_the_run() {
        let mut w = crate::kv::two_dc_world();
        w.cfg.probe_ops = 1;
        let (group, full) = w.groups.iter().next().map(|(g, v)| (*g, v.clone())).unwrap();
        w.member_change = Some(MemberChange { group, victim: full[0], full, stage: MemberStage::AddBack, stage_started: 0, task: None });
        w.final_reads();
        assert!(!w.probing && w.history.stuck.is_empty(), "waited for");
        w.now += crate::clients::FINAL_WAIT_MAX;
        w.final_reads();
        assert!(w.probing, "not for ever");
        w.final_reads();
        assert_eq!(w.history.stuck.len(), 1, "{:?}", w.history.stuck);
    }

    #[test]
    fn map_message_carries_one_dc() {
        let w = crate::kv::two_dc_world();
        for dc in [DcId(1), DcId(2)] {
            let ToEngine::Map { dc: got, epoch, entries } = w.map_message(dc) else { panic!("not a map") };
            assert_eq!(got, dc);
            assert_eq!(epoch, MapEpoch(1));
            assert!(!entries.is_empty());
            assert!(entries.iter().all(|(_, g, _)| w.group_dc[g] == dc));
        }
        let ToEngine::Map { entries, .. } = w.map_message(DcId(9)) else { panic!("not a map") };
        assert!(entries.is_empty());
    }

    /// The probe operations are to find a healthy cluster: no move and no
    /// member change starts beside them, as beside the workload.
    #[test]
    fn the_probe_operations_run_beside_no_move() {
        let mut w = crate::kv::two_dc_world();
        let key = w.keys()[0];
        w.start_op(0, plinth_kvtest::KvRequest::Get { key }, false, crate::OP_DEADLINE);
        assert!(w.faults_on_or_workload(), "a workload operation");
        w.probing = true;
        assert!(!w.faults_on_or_workload(), "a probe operation");
    }

    const LIMITS: BlockLimits = BlockLimits { head_max: 4096, page_max: 1024, pts_since: plinth_core::LogTime(0), rid_since: plinth_core::LogTime(0), act_since: plinth_core::LogTime(0), compress: true };

    #[test]
    fn unreadable_or_unbuildable_runs_store_nothing() {
        let mut w = crate::kv::two_dc_world();
        let warm = |seg| RunRef { file: RunFile::Warm { group: g1(), seg: LogIndex(seg) }, offset: 2, len: 4 };
        // Segment 1 is local, segment 2 only in S3; neither holds a run.
        w.nodes[0].disk.put_durable("warm/281474976710657/00000000000000000001.seg", b"..AAAA..".to_vec());
        w.s3.insert(object_key::<KvSim>(g1(), &Uploaded::Warm { index: LogIndex(2) }, 0), b"..BBBB".to_vec());
        let s3_before = w.s3.len();
        w.on_index_runs(0, g1(), LogIndex(9), LIMITS, &[], vec![(plinth_kvtest::key(5), vec![warm(1), warm(2)])], &[]);
        assert!(w.history.notes.iter().any(|n| n.contains("reindex of")), "{:?}", w.history.notes);
        // Past the end of the file, missing everywhere, or a first run that
        // is not in a block file: that key is left out.
        let not_block = RunRef { file: RunFile::Merged(ObjectRef { key: "runs/1/a-1.run".into(), len: 1, crc: 0 }), offset: 0, len: 1 };
        let bad = vec![(plinth_kvtest::key(6), vec![RunRef { offset: 6, ..warm(1) }]), (plinth_kvtest::key(7), vec![warm(3)]), (plinth_kvtest::key(8), vec![not_block])];
        let notes = w.history.notes.len();
        w.on_index_runs(0, g1(), LogIndex(9), LIMITS, &[], bad, &[]);
        // The files of a job that failed are checked too: segment 1 is none.
        let jobs: Vec<&String> = w.history.notes.iter().skip(notes).filter(|n| !n.contains("is damaged and S3 has no copy")).collect();
        assert_eq!(jobs.len(), 3, "{jobs:?}");
        assert!(jobs.iter().take(2).all(|n| n.contains("not readable")));
        assert!(jobs.last().is_some_and(|n| n.contains("not a block file")));
        assert_eq!(w.s3.len(), s3_before);
        assert!(w.nodes[0].disk.list("runs").unwrap_or_default().is_empty());
        // The readable bytes come back from disk or S3 (a segment under its
        // group's DC, a block file under its path).
        assert_eq!(w.file_range(0, "warm/281474976710657/00000000000000000002.seg", 2, 4), Some(b"BBBB".to_vec()));
        assert_eq!(w.file_range(0, "warm/281474976710657/00000000000000000001.seg", 2, 4), Some(b"AAAA".to_vec()));
        let blk = FileId { group: g1(), gen: LogIndex(3), crc: 1, len: 4 }.key();
        w.s3.insert(blk.clone(), b"HEAD".to_vec());
        assert_eq!(w.file_range(0, &blk, 1, 2), Some(b"EA".to_vec()));
        assert_eq!(w.s3_key("snap/1/x"), None);
        assert_eq!(w.s3_key("warm/1/x.seg"), None);
        assert_eq!(run_path(&warm(2)), "warm/281474976710657/00000000000000000002.seg");
    }

    /// A closed segment: `body` and its trailer (format of `state::warm`).
    fn sealed(body: &[u8]) -> Vec<u8> {
        let end = plinth_state::segment::SegmentEnd { len: body.len() as u64, records: 1, crc: crc32c::crc32c(body) };
        let mut out = body.to_vec();
        out.extend_from_slice(&plinth_state::segment::trailer_record(&end));
        out
    }

    #[test]
    fn uploads_need_closed_segments_and_never_overwrite() {
        let mut w = crate::kv::two_dc_world();
        let warm = Uploaded::Warm { index: LogIndex(10) };
        let key = object_key::<KvSim>(g1(), &warm, 0);
        let path = "warm/281474976710657/00000000000000000010.seg";
        let up = |w: &mut crate::kv::KvWorld, bytes: &[u8]| {
            w.nodes[0].disk.put_durable(path, bytes.to_vec());
            w.on_upload(0, g1(), warm.clone(), path, Some((bytes.len() as u64, crc32c::crc32c(bytes))));
        };
        let full = sealed(b"slices 10..19");
        // A partial segment (a crashed leader's) is refused.
        up(&mut w, &full[..9]);
        assert!(!w.s3.contains_key(&key));
        assert!(plinth_state::segment::closed(&full).is_some(), "test trailer matches the state's format");
        up(&mut w, &full);
        assert_eq!(w.s3.get(&key), Some(&full));
        // Identical again: fine. Different closed bytes: alarm, original kept.
        up(&mut w, &full);
        up(&mut w, &sealed(b"other"));
        assert_eq!(w.s3.get(&key), Some(&full));
        assert!(w.history.notes.last().is_some_and(|n| n.contains("ALARM")));

        // An export neither: its key ends in its contents.
        let unit = MoveUnit::VShard(VShardId(3));
        let (export, path) = (b"an export".to_vec(), "move/v3.exp");
        let crc = crc32c::crc32c(&export);
        let key = format!("{}-{crc:08x}", object_key::<KvSim>(g1(), &Uploaded::Export { unit }, 0));
        w.s3.insert(key.clone(), b"other contents".to_vec());
        w.nodes[0].disk.put_durable(path, export.clone());
        w.on_upload(0, g1(), Uploaded::Export { unit }, path, Some((export.len() as u64, crc)));
        assert_eq!(w.s3.get(&key).map(Vec::as_slice), Some(&b"other contents"[..]));
        assert!(w.history.notes.last().is_some_and(|n| n.contains("ALARM")));
    }

    /// A segment S3 has counts as uploaded though GC removed it here, or a
    /// part of it is here; another one is refused.
    #[test]
    fn an_archived_segment_counts_as_uploaded() {
        let mut w = crate::kv::two_dc_world();
        w.cfg.upload_refusals = 0.0;
        let warm = Uploaded::Warm { index: LogIndex(10) };
        let seg = sealed(b"slices 10..19");
        w.s3.insert(object_key::<KvSim>(g1(), &warm, 0), seg.clone());
        let path = "warm/281474976710657/00000000000000000010.seg";
        let refused = |w: &mut crate::kv::KvWorld, crc: u32, why: &str| {
            let before = w.history.notes.len();
            w.on_upload(0, g1(), warm.clone(), path, Some((seg.len() as u64, crc)));
            w.history.notes[before..].iter().any(|n| n.contains(why))
        };
        let crc = crc32c::crc32c(&seg);
        assert!(!refused(&mut w, crc, "refused"));
        assert!(refused(&mut w, crc ^ 1, "file missing"), "not what S3 has");
        // A read copy began to write it again.
        w.nodes[0].disk.put_durable(path, seg[..4].to_vec());
        assert!(!refused(&mut w, crc, "refused"));
        assert!(refused(&mut w, crc ^ 1, "len/crc"));
        assert!(w.nodes[0].disk.read_whole(path).is_some_and(|b| b.is_ok_and(|b| b == seg)), "healed from S3");
        // The engine found it damaged, so sent no sum: stored, and healed.
        w.nodes[0].disk.put_durable(path, seg[..4].to_vec());
        let stored = w.s3.clone();
        w.s3.clear();
        w.on_upload(0, g1(), warm.clone(), path, None);
        assert!(w.history.notes.iter().any(|n| n.contains("not a closed segment")), "S3 lacks it");
        w.s3 = stored;
        w.on_upload(0, g1(), warm.clone(), path, None);
        assert!(w.nodes[0].disk.read_whole(path).is_some_and(|b| b.is_ok_and(|b| b == seg)));
    }

    #[test]
    fn object_keys_follow_the_plan() {
        // The DC comes from the group id: group 7 of DC 1 and of DC 2.
        let (g1, g2) = (GroupId::in_dc(DcId(1), 7).unwrap(), GroupId::in_dc(DcId(2), 7).unwrap());
        assert_eq!(object_key::<KvSim>(g1, &Uploaded::Snapshot { index: LogIndex(5) }, 0), format!("1/{}/snap/00000000000000000005", g1.0));
        assert_eq!(object_key::<KvSim>(g2, &Uploaded::Warm { index: LogIndex(1) }, 0), format!("2/{}/warm/00000000000000000001", g2.0));
        assert_eq!(object_key::<KvSim>(g1, &Uploaded::Side { index: LogIndex(5), time: plinth_core::LogTime(3) }, 0), format!("{}00000000000000000003", side_prefix(g1, LogIndex(5))));
        assert!(side_prefix(g2, LogIndex(5)).starts_with("2/"));
        assert_eq!(object_key::<KvSim>(g1, &Uploaded::Export { unit: MoveUnit::VShard(VShardId(3)) }, 9), "dc1:move/v3/9");
        assert_eq!(object_key::<KvSim>(g2, &Uploaded::Export { unit: MoveUnit::VShard(VShardId(3)) }, 9), "dc2:move/v3/9");
        assert_eq!(export_key::<KvSim>(DcId(2), MoveUnit::Key(plinth_kvtest::key(4)), 1), "dc2:move/k4/1");
        // The same vshard id in two DCs never shares an export key.
        assert_ne!(export_key::<KvSim>(DcId(1), MoveUnit::VShard(VShardId(3)), 1), export_key::<KvSim>(DcId(2), MoveUnit::VShard(VShardId(3)), 1));
    }

    /// `drive_replicas` / `give_up_replicas` must drop fenced (rescued) groups
    /// instead of creating empty-voter tasks, and must not push timed-out
    /// entries back onto the LIFO top of `replica_plan` ahead of other due work.
    #[test]
    fn drive_replicas_skips_fenced_groups_and_does_not_starve_on_give_up() {
        let extra = crate::Extra { copies: true, rescues: true, ..crate::Extra::default() };
        let cfg = SimConfig { dcs: 1, nodes: 5, groups: 2, readers: 1, extra, ..SimConfig::default() };
        let mut w = crate::kv::world(cfg);
        w.activation_added = true;
        w.now = 10_000 * MS;

        let groups: Vec<GroupId> = w.groups.keys().copied().collect();
        let (ga, gb) = (groups[0], groups[1]);
        let rescued = GroupId::in_dc(DcId(1), 99).unwrap();

        // Fence `ga` as `rescued` (`voters = []`, `restored[ga] = rescued`).
        w.groups.insert(ga, Vec::new());
        w.restored.insert(ga, rescued);

        // 1. Popping a fenced group from `replica_plan` must skip it and start `gb`.
        w.replica_plan = Some(vec![(w.now, gb, 1), (w.now, ga, 1)]);
        let tasks_before = w.tasks.len();
        w.drive_replicas();
        assert_eq!(w.replica_change.as_ref().map(|rc| rc.group), Some(gb), "fenced ga must be skipped so gb runs");
        assert!(!w.tasks[tasks_before..].iter().any(|t| t.admin.group() == ga), "no task may be created for fenced ga");

        // 2. An in-flight `replica_change` whose group gets fenced must be dropped,
        // not advanced to `ChangeMembers` with empty voters.
        let done_task = w.add_task(Admin::SetReplicas { group: ga, count: 1 }, vec![], false, false);
        w.tasks[done_task].done = true;
        w.replica_change = Some(ReplicaChange { group: ga, learners: vec![5], changing: false, tasks: vec![done_task], started: w.now });
        let tasks_before = w.tasks.len();
        w.drive_replicas();
        assert!(w.replica_change.is_none(), "in-flight replica change for fenced group must be cleared");
        assert_eq!(w.tasks.len(), tasks_before, "must not add ChangeMembers for fenced group");

        // 3. `give_up_replicas` on a live group must not push it onto the LIFO
        // top ahead of another due entry (and must defer it past `self.now`).
        let stuck_task = w.add_task(Admin::SetReplicas { group: gb, count: 1 }, w.groups[&gb].clone(), false, false);
        let started = w.now;
        w.replica_change = Some(ReplicaChange { group: gb, learners: vec![5], changing: false, tasks: vec![stuck_task], started });
        let other = GroupId::in_dc(DcId(1), 3).unwrap();
        w.groups.insert(other, w.groups[&gb].clone());
        w.group_dc.insert(other, DcId(1));
        w.replica_plan = Some(vec![(started, other, 1)]);
        w.now = started + REPLICA_CHANGE_MAX + MS;
        w.drive_replicas();
        assert!(w.replica_change.is_none(), "timed-out replica change must be given up");
        let plan = w.replica_plan.as_ref().expect("replica_plan present");
        assert_eq!(plan.last().map(|&(_, g, _)| g), Some(other), "other due group must not be starved behind timed-out gb: {plan:?}");
        let gb_at = plan.iter().find(|&&(_, g, _)| g == gb).map(|&(at, _, _)| at).expect("live gb rescheduled");
        assert!(gb_at > w.now, "timed-out gb must be deferred past now ({}) so drive_copies is unblocked, got {gb_at}", w.now);
    }
}
