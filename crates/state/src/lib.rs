//! The state machine shell of one group.
//!
//! Pure and deterministic: no IO, no clocks, no randomness, no hash-map
//! iteration order in anything that reaches output (use `BTreeMap` or
//! sorted vectors where order matters). Applying the same batches in the
//! same order gives byte-identical snapshots, warm segments and results.
//!
//! Life cycle on a member that becomes leader:
//! `State::new` -> restore snapshot chunks -> `restore_finish` -> `apply`
//! every committed batch after the snapshot -> serve.
//!
//! Disk reads (warm segments, cold S3 copies fetched by the helper) are never
//! done here: a step that needs one returns `NeedRead` with the reads and a
//! continuation; the node performs them and calls `*_continue`.
//!
//! Module map (the shell every engine shares):
//! - [`hooks`]: the interfaces the shell calls its engine through;
//! - [`store`]: the units and their single mutation entry point (snapshot
//!   copy-on-write, dirty marks, RAM accounting); [`gc`]: cold-file
//!   liveness;
//! - [`streams`]: delivery streams per group pair (outbox, held entries,
//!   inbound marks) and per-vshard move status;
//! - [`core_apply`]: the core commands; [`warm`]: the segment format and
//!   `Slice`; [`codec`]: the encoding primitives;
//! - [`moves`]: freeze/import/activate/release and export/import files;
//! - [`snapshot`]: incremental snapshots, restore, and [`snapfile`].

#![forbid(unsafe_code)]
#![deny(missing_docs)]

pub mod cache;
pub mod codec;
pub mod core_apply;
pub mod gc;
pub mod feed;
pub mod hooks;
pub mod moves;
mod outbox;
pub mod inbound;
pub mod positions;
pub mod shell;
pub mod snapshot;
pub mod store;
pub mod streams;
#[cfg(test)]
mod tiny;
pub mod warm;

// Readers of stored bytes, for `cargo fuzz` and tests.
#[cfg(any(test, fuzzing, feature = "testkit"))]
#[doc(hidden)]
pub mod fuzz;

use std::collections::{BTreeMap, BTreeSet};

use plinth_core::cmd::{CoreCmd, CoreCmdRef, HeldKey, HeldRecord, LogCmd, Requeue, RunRef, StreamEpoch};
use plinth_core::config::{GroupTune, Tune};
use plinth_core::engine::{CoreError, Engine, Pace, StreamEntry, TimerId};
use plinth_core::feed::FeedPos;
use plinth_core::{
    KeyAt, DcId, FastMap, FastSet, GroupId, LeftKey, LogIndex, LogTime, MapEpoch, MoveUnit, SourceEpoch, StreamKey,
    StreamSeq, VShardId,
};

use crate::hooks::{ColdJobs, Due, LeaderEngine, ShellEngine};
use crate::store::UnitStatus;
use crate::store::{BKey, Units};
use crate::streams::VShard;

/// One read of a local file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileRead {
    /// Relative path under the data directory.
    pub path: String,
    /// Offset.
    pub offset: u64,
    /// Length.
    pub len: u32,
    // CONTRACT: added (the node's index cache).
    /// Index data at an immutable location (a block file, a closed warm
    /// segment of this group): the node may keep the bytes and answer the
    /// same read from RAM later. Never an open segment or engine records.
    pub keep: bool,
}

/// What an outbox stream sends next (`State::outbox_next`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutboxNext<I> {
    /// The next entries are on disk: perform this read, then call
    /// `State::outbox_spilled` with its bytes.
    Read(FileRead),
    /// The next entries in RAM (empty if none).
    Entries(Vec<StreamEntry<I>>),
}

/// The records of held entries the leader reads for the next `Requeue`
/// (`State::requeue_read`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HeldRead {
    /// The held keys, each with the group its entries go to.
    keys: Vec<(HeldKey, Option<GroupId>)>,
    /// Their next records, in order.
    records: Vec<warm::WarmRef>,
}

impl HeldRead {
    /// The reads: `State::requeue_records` takes their bytes in this order.
    pub fn reads(&self) -> Vec<FileRead> {
        self.records.iter().map(warm::WarmRef::read).collect()
    }

    /// The last key.
    fn last(&self) -> Option<HeldKey> {
        self.keys.last().map(|(key, _)| *key)
    }
}

/// Whose records of held entries the leader reads next
/// (`State::requeue_read`): the held keys take turns.
#[derive(Clone, Debug, Default)]
pub struct HeldTurns {
    /// The last key read for: the next read goes on after it.
    last: Option<HeldKey>,
    /// Keys whose last read failed, alone or with others: a record may be
    /// damaged, or its segment not to be had. In its turn each is read for
    /// alone, one record, until that works, so it holds up no other key and
    /// none of its own entries before the bad ones.
    failed: BTreeSet<HeldKey>,
}

/// Most records of held entries in one `Requeue`, and about how many bytes of
/// them: it is one entry of the log.
const HELD_READS_MAX: usize = 16;
const HELD_READ_BYTES: usize = 1 << 20;

/// Opaque continuation of a step that needed disk reads.
pub struct Continuation<E: LeaderEngine> {
    /// What is being resolved, what was learned so far, and the walks in flight.
    pub inner: E::Cont,
}

/// Result of `prepare`.
pub enum Prepared<E: LeaderEngine> {
    /// Propose this command.
    Command(E::Cmd),
    /// Answer without proposing (dedup hit, validation error, not served).
    Reply(E::Reply),
    /// Perform these reads (in any order) and call `prepare_continue` with
    /// their bytes in the same order as `reads`.
    NeedRead {
        /// Reads.
        reads: Vec<FileRead>,
        /// Continuation.
        cont: Continuation<E>,
    },
}

/// Result of `query`.
#[allow(clippy::large_enum_variant)] // returned by value once per query: boxing the reply would allocate per query
pub enum Queried<E: LeaderEngine> {
    /// The answer.
    Reply(E::Reply),
    /// As in [`Prepared::NeedRead`]; call `query_continue`.
    NeedRead {
        /// Reads.
        reads: Vec<FileRead>,
        /// Continuation.
        cont: Continuation<E>,
    },
}

// CONTRACT: `offset` and `close` added (slices append).
/// Bytes the state wants written to a warm segment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileWrite {
    /// Relative path under the data directory.
    pub path: String,
    /// Where `bytes` go in the file: the end of what earlier writes to this
    /// path put there. 0 starts the file: drop any old file of that name
    /// first (a partial segment of an earlier leadership).
    pub offset: u64,
    /// Content (may be empty for a close).
    pub bytes: Vec<u8>,
    /// The file is complete after this write: sync it and upload it.
    pub close: bool,
    /// CRC32C of the whole file after this write. The state computes it
    /// once (for the segment's trailer); the node does not again.
    pub crc: u32,
    /// The bytes hold a feed record with entries (not only marks): readers
    /// of the group's feed waiting for one wake once the write is done.
    pub fed: bool,
    /// The feed records among `bytes` in the wire form readers are sent,
    /// kept in RAM for the readers at the group's end
    /// (`State::keep_feed_tails`).
    pub tail: Option<feed::FeedTail>,
}

/// What applying one batch produced, besides the state change. The
/// replies, cache events and pushes are engine `E`'s; the rest is the
/// shell's.
pub struct Effects<E: Engine> {
    /// One reply per command of the batch, same order.
    pub results: Vec<E::Reply>,
    // CONTRACT: the stream and sequence only (the entry stays in the
    // state's outbox, read through `outbox_from`; it was a second copy).
    /// New outbox entries created by this batch, per stream in
    /// ascending sequence. The node sends them (`outbox_from`); the state
    /// keeps them for resends until the destination's `applied` mark
    /// covers them.
    pub outbox: Vec<(StreamKey, StreamSeq)>,
    /// Streams whose `applied` mark advanced in this batch (destination side);
    /// the node acknowledges them to the source. One for each run of a
    /// stream's deliveries: the last one of a stream has its mark.
    pub applied: Vec<(StreamKey, StreamSeq)>,
    /// Warm segment writes from `Slice` and `Freeze`, in order. Write them
    /// in order; a snapshot waits until every closed segment is uploaded.
    pub files: Vec<FileWrite>,
    /// Move steps that took effect in this batch.
    pub moves: Vec<MoveEvent>,
    // CONTRACT: added (node read cache).
    /// Key changes for the read cache. Units that move (`moves`) drop their
    /// keys' entries too.
    pub cache: Vec<E::CacheEvent>,
    // CONTRACT: added (push of delivered copies).
    /// Set by the caller before `apply`: a client is subscribed to this
    /// group. Without it nothing is pushed, so a group
    /// nobody subscribes to pays one flag test per copy.
    pub subscribed: bool,
    /// With `subscribed`: the copies this batch applied, in apply order: a new
    /// copy or a new revision of a copy delivered from another key (one
    /// per copy changed), and what a fired timer pushes. Bounced, forwarded and duplicate deliveries make none.
    pub push: Vec<E::Push>,
}

impl<E: Engine> Default for Effects<E> {
    fn default() -> Self {
        Self {
            results: Vec::new(),
            outbox: Vec::new(),
            applied: Vec::new(),
            files: Vec::new(),
            moves: Vec::new(),
            cache: Vec::new(),
            subscribed: false,
            push: Vec::new(),
        }
    }
}

/// A move step that took effect.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MoveEvent {
    /// The unit is now frozen (export may start).
    Frozen(MoveUnit),
    /// The unit is now served here.
    Activated(MoveUnit),
    /// The unit was dropped here.
    Released(MoveUnit),
    /// The unit is served again after an abort.
    Unfrozen(MoveUnit),
}

/// Result of `prepare_delivery`.
pub enum PreparedDelivery<E: LeaderEngine> {
    /// Propose this delivery command.
    Command(E::Cmd),
    /// Already applied (seq <= applied): acknowledge again, propose nothing.
    Duplicate,
    /// A gap (seq > applied + 1): ask the source to resume from applied + 1.
    Gap,
    /// The stream is not into this group: answer `NotHere`.
    NotHere,
    /// Not now (state loading, a read failed): answer `Paused`, the source
    /// sends it again later.
    Later,
    /// As in [`Prepared::NeedRead`]; call `prepare_delivery_continue`.
    NeedRead {
        /// Reads.
        reads: Vec<FileRead>,
        /// Continuation.
        cont: Continuation<E>,
    },
}

/// Status of a unit an `Import` needs.
pub enum ImportNeed {
    /// The staged data for this unit is ready, or the import is done
    /// already; the command can be applied.
    Ready,
    /// Stage it first (fetch the object, then `import_stage_*`).
    Missing(plinth_core::cmd::ObjectRef),
}

// CONTRACT: added: cursor positions for log trimming.
/// One change-stream cursor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorInfo {
    /// Name.
    pub name: String,
    /// Everything up to and including this index was consumed.
    pub index: LogIndex,
    /// Batch time of its last `Register` or `Advance` (the cursor cap
    /// counts from here).
    pub advanced_at: LogTime,
    /// Invalidated (fell behind the cursor cap).
    pub invalid: bool,
}

/// State of one cursor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorState {
    /// Everything up to and including this index was consumed.
    pub index: LogIndex,
    /// Batch time of its last `Register` or `Advance`.
    pub advanced_at: LogTime,
    /// Invalidated (fell behind the cursor cap).
    pub invalid: bool,
}

/// The state of one group: the shell every engine shares (units, outbox,
/// vshards, warm segments, snapshots, moves) and the engine's own.
pub struct State<E: ShellEngine> {
    /// The shell: what every engine shares.
    pub sh: Shell<E>,
    /// The engine's own state.
    pub eng: E,
}

/// The shell of a group's state.
pub struct Shell<E: ShellEngine> {
    /// This group.
    pub group: GroupId,
    /// This DC: the source DC of every outbox stream.
    pub dc: DcId,
    /// The node's config: only node-side values (slice timer, read cache)
    /// are read from it, never for state, replies or segment bytes (apply
    /// reads only `hot_*`, to tag its cache events).
    pub tune: Tune,
    /// The settings `apply` reads, as last set by `SetGroupTune` (defaults
    /// before any). Encoded in snapshots.
    pub group_tune: GroupTune,
    /// Last applied log index.
    pub applied: LogIndex,
    /// Newest batch time applied (the clock of every time rule).
    pub time: LogTime,
    /// Between the first restore chunk and `restore_finish`.
    pub loading: bool,
    /// The DC's map, as last installed (routing only, never used by `apply`).
    pub map_epoch: MapEpoch,
    /// The vshards the map gives this group (routing only).
    pub owned: FastSet<VShardId>,
    /// Vshards this log knows (encoded in id order).
    pub vshards: FastMap<VShardId, VShard>,
    /// Delivery streams of the group, held entries and their totals
    ///.
    pub outbox: outbox::Outbox<<E as Engine>::Item>,
    /// A restored group, until it takes over: keys the old one may have let go
    /// after the snapshot, for the leader's `Adopt` (`State::takeover`). Not
    /// encoded: no snapshot is taken before, and the base restored names them.
    pub(crate) left: Vec<LeftKey>,
    /// Every vshard this log ever had state for (guards bootstrap `Activate`).
    pub(crate) seen: BTreeSet<VShardId>,
    /// The engine's units, with their marks and cold files.
    pub units: Units<E::Unit>,
    /// Named log cursors (`CursorCmd`).
    pub cursors: BTreeMap<String, CursorState>,
    /// The warm segment slices append to (`None` after a close). Never open
    /// at a snapshot, so never encoded.
    pub seg: Option<warm::OpenSeg>,
    /// The last slice stopped at the group's `slice_step_bytes`: its pass
    /// goes on in the next one, whatever `slice_ms` says. Never set at a
    /// snapshot, so never encoded.
    pub(crate) slice_more: bool,
    /// The last slice stopped with more outbox entries in RAM than the cap
    /// (`spill_outbox`). A hint for the leader, not group state: a slice
    /// spills by the counts alone.
    pub(crate) spill_more: bool,
    /// Counts moves and other group-wide changes that may change what any
    /// index lookup sees; lookups started before the latest one are asked
    /// again (slices and merges count per key). Not encoded.
    pub data_gen: u64,
    /// Log index of the batch that opened the newest segment (its name).
    /// One batch opens at most one segment, so a name has one content.
    /// Not encoded: batches after a restore have higher indexes.
    pub(crate) opened_at: LogIndex,
    /// The position after the last feed record or mark written (segment 0:
    /// none): what the next segment opened says of those before it.
    pub(crate) last_fed: FeedPos,
    /// The newest segment this replica opened, and what it says of those
    /// before it. Not encoded.
    pub(crate) opened: Option<(LogIndex, FeedPos)>,
    /// The feed buffer each slice step lends its writer (`feed`): kept so
    /// steps reuse its capacity. Empty between steps; not encoded.
    pub(crate) feed: feed::FeedBuf,
    /// Bytes the last slice step wrote: the next one reserves at least as
    /// much (the engine's estimate may be short). Not encoded.
    pub(crate) step_bytes: usize,
    /// Slices keep their feed records in RAM (`State::keep_feed_tails`).
    pub(crate) feed_tails: bool,
    /// The end of the last feed record with entries this replica wrote:
    /// its segment and offset (only marks may lie after it).
    pub(crate) feed_end: Option<(LogIndex, u64)>,
    /// The terms applied and the groups restored from (`feed::FeedHistory`):
    /// tells a feed reader's position still in the history from a lost one.
    pub feed_history: feed::FeedHistory,
    /// Estimated RAM of the vshards (`VShard::fixed_ram`), kept so the RAM
    /// total is O(1).
    pub meta_bytes: usize,
    // Leader-local statistics, never encoded and not part of the state.
    /// Commands applied since the last `take_load`, per vshard.
    pub load: FastMap<VShardId, u32>,
    /// Commands applied since the last `take_load`.
    pub load_total: u32,
    // Runs in progress.
    /// The snapshot being written, if any.
    pub snap: Option<snapshot::SnapRun>,
    /// The restore in progress (between `restore_chunk` calls).
    pub restore: snapshot::RestoreRun,
    pub(crate) export: Option<moves::ExportRun>,
    /// The import being staged, if any.
    pub staged: Option<moves::Staged<E::Unit>>,
}

impl<E: ShellEngine> State<E> {
    /// Empty state for `group` in DC `dc`.
    pub fn new(group: GroupId, dc: DcId, tune: &Tune) -> Self {
        let mut sh = Shell {
            group,
            dc,
            tune: tune.clone(),
            group_tune: GroupTune::default(),
            applied: LogIndex(0),
            time: LogTime(0),
            loading: false,
            map_epoch: MapEpoch(0),
            owned: FastSet::default(),
            vshards: FastMap::default(),
            outbox: outbox::Outbox::new((dc, group)),
            left: Vec::new(),
            seen: BTreeSet::new(),
            units: E::new_units(group, tune),
            cursors: BTreeMap::new(),
            seg: None,
            slice_more: false,
            spill_more: false,
            data_gen: 0,
            opened_at: LogIndex(0),
            last_fed: FeedPos::default(),
            opened: None,
            feed: feed::FeedBuf::new(true),
            step_bytes: 0,
            feed_tails: false,
            feed_end: None,
            feed_history: feed::FeedHistory::default(),
            meta_bytes: 0,
            load: FastMap::default(),
            load_total: 0,
            snap: None,
            restore: snapshot::RestoreRun::default(),
            export: None,
            staged: None,
        };
        sh.outbox.tally.set_cap(sh.group_tune.outbox_ram_cap as usize);
        if <E::Unit as store::Unit>::EVICT != cache::Evict::Off {
            sh.units.set_cache_budget(usize::try_from(tune.units_ram_mib << 20).unwrap_or(usize::MAX));
        }
        Self { sh, eng: E::new(group, dc, tune) }
    }

    // ----- map / routing -----------------------------------------------

    /// Install the DC's vshard map. Requests for keys on vshards this group
    /// does not own (or owns but has not `Active` in its own log) get
    /// `Error::Moved`. The log, not the map, decides activity.
    pub fn set_map(&mut self, epoch: MapEpoch, owned: &[VShardId]) {
        self.sh.map_epoch = epoch;
        self.sh.owned = owned.iter().copied().collect();
    }

    /// Vshards active in this group's log, in id order.
    pub fn active_vshards(&self) -> Vec<VShardId> {
        let mut out: Vec<VShardId> = self.sh.vshards.iter().filter(|(_, v)| v.status == UnitStatus::Active).map(|(id, _)| *id).collect();
        out.sort_unstable();
        out
    }

    /// Every vshard here with its status and epoch.
    pub fn vshards(&self) -> impl Iterator<Item = (VShardId, UnitStatus, u64)> + '_ {
        self.sh.vshards.iter().map(|(v, vs)| (*v, vs.status, vs.epoch))
    }

    /// The vshards frozen here for a move to another group, and the keys for one
    /// to another DC, each with the epoch of that move.
    pub fn frozen_units(&self) -> Vec<(MoveUnit, u64)> {
        self.sh.outbox.streams.marks.iter().filter(|(unit, _)| self.frozen(**unit)).map(|(unit, m)| (*unit, m.epoch)).collect()
    }

    /// The step that serves `unit`, a key imported here whose old home let it
    /// go (`PeerMsg::Drained`). `None` if it is no import (any more). An import
    /// has the epoch its move started from.
    pub fn end_import(&self, unit: MoveUnit) -> Option<plinth_core::cmd::MoveCmd> {
        use crate::store::Unit as _;
        let MoveUnit::Key(k) = unit else { return None };
        let k = store::bkey(k);
        // First, as an import is always in RAM (`status_of`).
        if self.sh.units.status_of(k) != Some(UnitStatus::Inactive) {
            return None;
        }
        let epoch = self.sh.units.get(&k)?.epoch().saturating_add(1);
        Some(plinth_core::cmd::MoveCmd::Activate { unit, epoch })
    }

    /// Whether `unit` is a key that moved home from here to DC `home`, as far
    /// as is known here (`VShard::away`).
    pub fn let_go(&self, unit: MoveUnit, home: Option<DcId>) -> bool {
        matches!(unit, MoveUnit::Key(k) if home.is_some() && self.sh.moved_to(k) == home)
    }

    /// Imports a batch needs before it can be applied.
    pub fn import_needs(&self, cmds: &[E::Cmd]) -> Vec<(MoveUnit, ImportNeed)> {
        self.import_needs_impl(cmds)
    }

    /// Apply one committed batch. Never fails as a whole: an invalid command
    /// gets an error result and changes nothing. Panics only on a broken
    /// internal invariant (a bug), never on input.
    /// `term` is the raft term of the entry: feed records carry it.
    pub fn apply(&mut self, index: LogIndex, term: u64, time: LogTime, cmds: &[E::Cmd], fx: &mut Effects<E>) {
        self.apply_batch(index, term, time, cmds, fx);
    }

    /// The vshards the commands drop whole (`Release`, `DropImport`):
    /// every unit of each must be in RAM first (`unit_out`).
    pub fn drops_whole(&self, cmds: &[E::Cmd], mut f: impl FnMut(VShardId)) {
        for cmd in cmds {
            if let Some(CoreCmdRef::Move(plinth_core::cmd::MoveCmd::Release { unit: MoveUnit::VShard(v), .. } | plinth_core::cmd::MoveCmd::DropImport { unit: MoveUnit::VShard(v), .. })) = cmd.core() {
                f(*v);
            }
        }
    }

    /// Before a move of `unit` (every unit of it must be in RAM): pushes
    /// each unit of it out of RAM with its read onto `out`, and returns
    /// the read of its vshard's span of the base when that must be read
    /// too (`Units::load_span`).
    pub fn unit_out(&self, unit: MoveUnit, out: &mut Vec<(BKey, cache::SpanRead)>) -> Option<cache::SpanRead> {
        match unit {
            MoveUnit::Key(key) => {
                let k = store::bkey(key);
                if let Some(r) = self.sh.units.read_of(k) {
                    out.push((k, r));
                }
                None
            }
            MoveUnit::VShard(v) => self.sh.units.vshard_out(v, out),
        }
    }

    /// Clean units past the RAM budget leave it, at most `steps` looked
    /// at; units being moved stay.
    pub fn evict(&mut self, steps: usize) {
        let (vshards, export) = (&self.sh.vshards, self.sh.export.as_ref().map(|e| e.unit));
        self.sh.units.evict_keep(steps, |k| moving(vshards, export, k));
    }

    /// Clean units leave RAM until within the budget, if any is left to
    /// drop but the ones being moved (`Units::make_room_keep`). Returns
    /// true if within the budget.
    pub fn make_room(&mut self) -> bool {
        let (vshards, export) = (&self.sh.vshards, self.sh.export.as_ref().map(|e| e.unit));
        self.sh.units.make_room_keep(|k| moving(vshards, export, k))
    }

    /// Every clean unit leaves RAM but the ones being moved (the
    /// simulator's stress knob).
    pub fn evict_all_clean(&mut self) {
        let (vshards, export) = (&self.sh.vshards, self.sh.export.as_ref().map(|e| e.unit));
        self.sh.units.evict_all_clean_keep(|k| moving(vshards, export, k));
    }


    /// Every key the commands read or change when applied (`Unit::EVICT`
    /// on: the node puts each back in RAM first, so apply never meets a
    /// unit that left it). Keys may repeat.
    pub fn touches(&self, cmds: &[E::Cmd], mut f: impl FnMut(BKey)) {
        for cmd in cmds {
            match cmd.core() {
                Some(CoreCmdRef::Move(m)) => self.move_touches(m, &mut f),
                Some(CoreCmdRef::StreamEpoch(StreamEpoch::Adopt { left, .. })) => left.iter().for_each(|l| f(store::bkey(l.key))),
                Some(_) => {}
                None => E::cmd_touches(cmd, |k| f(store::bkey(k))),
            }
        }
    }

    /// The next file of a restore read newest first (`Unit::EVICT` on):
    /// its chunks follow through `restore_chunk`.
    pub fn restore_open(&mut self, file: cache::SnapFileId) {
        self.restore_open_impl(file);
    }

    /// A committed entry without a batch (a new leader's empty entry) at
    /// `index` under `term`: its term counts in the feed history
    /// from there, as a batch's does, so a record a lost window wrote at
    /// that index under an older term no longer holds (`FeedHistory::check`).
    pub fn note_entry(&mut self, index: LogIndex, term: u64) {
        self.sh.feed_history.note_since(index, term, self.sh.applied);
    }

    /// The group this end of its streams is: in a restored group the old
    /// one until it took them over (`StreamEpoch::Adopt`).
    pub fn stream_group(&self) -> GroupId {
        self.sh.outbox.me.1
    }

    /// Last applied index.
    pub fn applied(&self) -> LogIndex {
        self.sh.applied
    }

    // CONTRACT: added.
    /// Time of the last applied batch (restored from snapshots too). A new
    /// leader stamps its batches no earlier than this, so batch times never
    /// go backwards.
    pub fn last_time(&self) -> LogTime {
        self.sh.last_time()
    }

    // CONTRACT: replaces `due_warm_cut` and `warm_cut_at`.
    /// The `Slice` to propose at leader time `now`, if one is due: data in
    /// RAM and `tune.slice_ms` over since the last pass (`interval`) or
    /// `tune.slice_bytes` waiting, the outbox over its RAM cap, or expired
    /// dedup entries; always after a slice that stopped at the group's
    /// `slice_step_bytes`. The leader times the interval by its steady clock:
    /// the group's time stands still after a clock that was ahead.
    pub fn due_slice(&self, now: LogTime, interval: bool) -> Option<E::Cmd> {
        self.due_slice_impl(now, interval)
    }

    /// True if the last slice stopped at the group's `slice_step_bytes`, or
    /// before the outbox was under its RAM cap: the
    /// leader proposes the next one, which goes on there, at its next tick.
    pub fn slice_more(&self) -> bool {
        self.sh.slice_more || self.sh.spill_more
    }

    /// `slice_more`, and the group is behind: `tune.slice_bytes` wait, or the
    /// outbox is over its RAM cap. The next slice then goes out at once.
    pub fn slice_behind(&self) -> bool {
        self.slice_more() && (self.slice_big() || self.spill_due())
    }

    /// The group's settings `apply` reads (set by `SetGroupTune`).
    pub fn group_tune(&self) -> GroupTune {
        self.sh.group_tune
    }

    // CONTRACT: added. The leader proposes this (one at a time) when it
    // starts serving and whenever it returns `Some`.
    /// `SetGroupTune` with the node config's values, if they differ from
    /// the group's and are valid (`apply` would refuse invalid ones). The
    /// follower and replica settings are the group's own, not the node's:
    /// it carries them from `own` (the values last set, or ones proposed
    /// and not applied yet).
    pub fn tune_change(&self, own: &GroupTune) -> Option<E::Cmd> {
        let node = GroupTune::of(&self.sh.tune);
        let g = &self.sh.group_tune;
        let differs = GroupTune { followers: g.followers, replicas: g.replicas, ..node } != *g;
        (differs && node.valid()).then(|| CoreCmd::SetGroupTune(GroupTune { followers: own.followers, replicas: own.replicas, ..node }).into())
    }

    // CONTRACT: added. Propose `Slice { close: true }` while true before
    // taking a snapshot (`snapshot_begin` refuses while a segment is open).
    /// True while a warm segment is open (slices append to it).
    pub fn segment_open(&self) -> bool {
        self.sh.seg.is_some()
    }

    /// The warm segment slices append to, as applied so far (`None`
    /// between a close and the next slice).
    pub fn open_segment(&self) -> Option<warm::OpenSeg> {
        self.sh.seg
    }

    /// Keep each slice's feed records and what they attach in RAM
    /// (`FileWrite::tail`), or stop: a leader keeps them only while a
    /// reader waits at the group's end. Changes no bytes written.
    pub fn keep_feed_tails(&mut self, on: bool) {
        self.sh.feed_tails = on;
    }

    /// True if slices keep their feed records in RAM (`keep_feed_tails`).
    pub fn keeps_feed_tails(&self) -> bool {
        self.sh.feed_tails
    }

    /// The position after the history's last feed record or mark (segment
    /// 0: none): what the next segment opened will say of those before it.
    pub fn last_fed(&self) -> FeedPos {
        self.sh.last_fed
    }

    /// The newest segment this replica opened, if any, and what it says of
    /// those before it: the position after the last feed record in them.
    pub fn newest_opened(&self) -> Option<(LogIndex, FeedPos)> {
        self.sh.opened
    }

    /// The terms applied and the groups restored from: tells a feed
    /// reader's position still in the history from a lost one.
    pub fn feed_history(&self) -> &feed::FeedHistory {
        &self.sh.feed_history
    }

    // CONTRACT: added (GroupStatus.load / .hot).
    /// Commands applied since the last call, and the `top` vshards with the
    /// most of them (most first, then by id). Resets the counts.
    pub fn take_load(&mut self, top: usize) -> (u32, Vec<(VShardId, u32)>) {
        let total = std::mem::take(&mut self.sh.load_total);
        // Drained, not replaced: the table keeps its room for the next period.
        let mut per: Vec<(VShardId, u32)> = self.sh.load.drain().collect();
        per.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
        per.truncate(top);
        (total, per)
    }

    /// Leader: the sizes and windows of a reindex job
    /// (`FromEngine::IndexRuns::limits`). The windows start from the newest
    /// applied batch time, the clock reads judge them by, so a block never
    /// drops what a read still counts as inside.
    pub fn block_limits(&self) -> plinth_core::control::BlockLimits {
        plinth_core::control::BlockLimits {
            head_max: self.sh.tune.block_head_max,
            page_max: self.sh.tune.block_page_max,
            compress: self.sh.tune.block_compress,
            pts_since: self.sh.time.minus_ms(self.sh.tune.update_window_ms),
            rid_since: self.sh.time.minus_ms(E::BLOCK_WINDOWS_MS.0),
            act_since: self.sh.time.minus_ms(E::BLOCK_WINDOWS_MS.1),
        }
    }

    // CONTRACT: added (liveness GC).
    /// Leader: keys (= local paths) of this group's block files no block
    /// refers to (no head region, no page), for at least
    /// `tune.gc_grace_ms` before `now`, oldest first. A file stays listed
    /// until an hour after it died: deleting it again is a no-op. At most
    /// `max` of them, from the one after `after` on; also the last one, if
    /// there may be more.
    pub fn block_files_dead(&self, now: LogTime, after: Option<gc::DeadAt>, max: usize) -> (Vec<String>, Option<gc::DeadAt>) {
        let cutoff = now.minus_ms(self.sh.tune.gc_grace_ms);
        let mut last = None;
        let files: Vec<String> = self.sh.units.cold.dead_by(cutoff, after).take(max).inspect(|f| last = Some(*f)).map(|(_, f)| f.key()).collect();
        let more = files.len() == max;
        (files, last.filter(|_| more))
    }

    /// Leader: this group's block files that every member keeps a copy of,
    /// in order from the one after `after` on, at most `max`: all but those
    /// `block_files_dead` lists, or listed once.
    pub fn block_files_kept(&self, now: LogTime, after: Option<plinth_core::cold::FileId>, max: usize) -> Vec<plinth_core::cold::FileId> {
        self.sh.units.cold.kept(now.minus_ms(self.sh.tune.gc_grace_ms), after, max)
    }

    // ----- outbox (source side) ---------------------------------------

    /// Streams with entries not yet consumed by their destination.
    pub fn pending_streams(&self) -> Vec<StreamKey> {
        let mut out: Vec<StreamKey> = self.sh.outbox.streams.out.iter().filter(|(_, s)| s.last > s.applied).map(|(k, _)| *k).collect();
        out.sort();
        out
    }

    /// The last sequence outbox stream `stream` numbered (0 if none).
    pub fn outbox_last(&self, stream: StreamKey) -> StreamSeq {
        self.out_stream(stream).map_or(StreamSeq(0), |s| s.last)
    }

    /// Every outbox stream's last sequence. O(streams).
    pub fn outbox_lasts(&self) -> FastMap<StreamKey, StreamSeq> {
        self.sh.outbox.lasts()
    }

    /// The step with which this restored group takes over from the old one
    /// (`StreamEpoch::Adopt`), given what `outbox_lasts` was after the last
    /// entry the old group is known to have committed. O(streams).
    pub fn takeover(&self, shared: &FastMap<StreamKey, StreamSeq>) -> E::Cmd {
        let (bases, left) = (self.sh.outbox.bases_from(shared), self.sh.left.clone());
        CoreCmd::StreamEpoch(StreamEpoch::Adopt { to: self.sh.group, bases, left }).into()
    }

    /// Outbox entries of `stream` in RAM from `from`, at most `max`. Empty
    /// while `from` is in the part moved to disk: read that first through
    /// `outbox_spill_read` (so entries are never sent out of order).
    #[cfg(any(test, feature = "testkit"))]
    pub fn outbox_from(&self, stream: StreamKey, from: StreamSeq, max: usize) -> Vec<StreamEntry<<E as Engine>::Item>> {
        self.out_stream(stream).map_or_else(Vec::new, |s| ram_entries(s, from, max))
    }

    // CONTRACT: added (outbox spill).
    /// The read that holds entry `from` (or the next one) of `stream` if it
    /// is on disk. Perform it, then call `outbox_spilled` with its bytes.
    #[cfg(any(test, feature = "testkit"))]
    pub fn outbox_spill_read(&self, stream: StreamKey, from: StreamSeq) -> Option<FileRead> {
        spill_read(self.out_stream(stream)?, from)
    }

    /// What `stream` sends next from `from`, with one stream lookup: the
    /// read of its part on disk that holds `from` (or the next entry) if
    /// there is one, else its entries in RAM from `from`, at most `max`
    /// (`outbox_spill_read`, then `outbox_from`).
    pub fn outbox_next(&self, stream: StreamKey, from: StreamSeq, max: usize) -> OutboxNext<<E as Engine>::Item> {
        let Some(s) = self.out_stream(stream) else {
            return OutboxNext::Entries(Vec::new());
        };
        match spill_read(s, from) {
            Some(read) => OutboxNext::Read(read),
            None => OutboxNext::Entries(ram_entries(s, from, max)),
        }
    }

    /// True if `stream` still holds entries not consumed by its
    /// destination, in RAM or on disk. O(1), copies nothing.
    pub fn outbox_retained(&self, stream: StreamKey) -> bool {
        // Consumed entries leave the queue and wholly consumed spilled
        // records leave the list (`apply_ack`).
        self.out_stream(stream).is_some_and(|s| !s.entries.is_empty() || s.spilled.back().is_some_and(|r| r.last > s.applied))
    }

    /// The committed `applied` mark of outbox stream `stream` (0 if none):
    /// sent with every frame (`Deliveries.acked`) so the destination can
    /// drop the bounced entries this group has recorded.
    pub fn outbox_acked(&self, stream: StreamKey) -> StreamSeq {
        self.out_stream(stream).map_or(StreamSeq(0), |s| s.applied)
    }

    /// This group's source epoch (`StreamEpoch::Start`): every frame
    /// carries it, and only acknowledgements of it count.
    pub fn outbox_epoch(&self) -> SourceEpoch {
        self.sh.outbox.streams.epoch
    }

    /// `outbox_epoch` once a leader of `term` started its own.
    pub fn outbox_epoch_in(&self, term: u64) -> SourceEpoch {
        self.outbox_epoch().max(outbox::epoch_in_term(self.outbox_epoch(), term))
    }

    /// The epochs `stream`'s destination has not acknowledged, with their
    /// bases (`OutStream::epochs`): empty, without allocating, once it has.
    pub fn outbox_bases(&self, stream: StreamKey) -> Vec<(SourceEpoch, StreamSeq)> {
        self.out_stream(stream).map_or_else(Vec::new, |s| s.epochs.clone())
    }

    /// Whether a `StreamEpoch::Retarget` from group `g` applied here: it was
    /// restored, and nothing here names it any more.
    pub fn has_replaced(&self, g: GroupId) -> bool {
        self.sh.outbox.streams.replaced.contains_key(&g)
    }

    /// For checkers: whether a stream, held entry or position of this group
    /// names group `g`. O(the group's streams and held keys).
    pub fn names_group(&self, g: GroupId) -> bool {
        self.sh.outbox.streams.names(g)
    }

    /// True if inbound stream `stream` is known here.
    pub fn has_inbound(&self, stream: StreamKey) -> bool {
        self.sh.outbox.streams.inbound.contains_key(&stream)
    }

    /// The source epoch inbound `stream` rebased into (0: none).
    pub fn inbound_epoch(&self, stream: StreamKey) -> SourceEpoch {
        self.sh.outbox.streams.inbound.get(&stream).map_or(0, |s| s.epoch)
    }

    /// The outbox stream `stream`, if known.
    fn out_stream(&self, stream: StreamKey) -> Option<&streams::OutStream<<E as Engine>::Item>> {
        self.sh.outbox.streams.out.get(&stream)
    }

    // CONTRACT: added (outbox spill).
    /// Entries of `stream` from `from`, at most `max`, out of the bytes read
    /// for `outbox_spill_read(stream, from)`. `None` if the bytes are not
    /// that record (short, corrupt, or the stream moved on): retry later.
    pub fn outbox_spilled(&self, stream: StreamKey, from: StreamSeq, max: usize, bytes: &[u8]) -> Option<Vec<StreamEntry<<E as Engine>::Item>>> {
        let s = self.out_stream(stream)?;
        let from = from.max(StreamSeq(s.applied.0.saturating_add(1)));
        let r = s.spilled.get(s.spilled.partition_point(|r| r.last < from))?;
        let (key, entries) = warm::outbox_from_frame::<E>(bytes).ok()?;
        // A stream renamed by a restore (`Streams::rename`) keeps the
        // records it spilled under its old name: its DCs are the same.
        let matches = key.src_dc == stream.src_dc
            && key.dst_dc == stream.dst_dc
            && entries.first().map(|e| e.seq) == Some(r.first)
            && entries.last().map(|e| e.seq) == Some(r.last)
            && entries.windows(2).all(|w| w[1].seq.0 == w[0].seq.0.wrapping_add(1));
        if !matches {
            return None;
        }
        Some(entries.into_iter().filter(|e| e.seq >= from).take(max).collect())
    }

    // CONTRACT: changed (per destination group, was per vshard).
    /// True if new sends to group `dst_group` of DC `dst_dc` are refused:
    /// its entries in RAM, on disk and held reached the group's
    /// `outbox_disk_cap_per_dst`.
    pub fn outbox_full(&self, dst_dc: DcId, dst_group: GroupId) -> bool {
        self.sh.outbox_waiting((dst_dc, dst_group)) >= self.sh.group_tune.outbox_disk_cap_per_dst
    }

    // CONTRACT: added (GroupStatus.keep_warm).
    /// This group's warm segments that hold outbox entries not yet applied
    /// by their destination: the local archive must keep them.
    pub fn keep_warm(&self) -> Vec<LogIndex> {
        self.sh.outbox.tally.segments_of(self.sh.group)
    }

    // CONTRACT: changed (per destination group, held entries too).
    /// Outbox entries waiting for group `dst_group` of DC `dst_dc`: in RAM,
    /// on disk and held.
    pub fn outbox_len(&self, dst_dc: DcId, dst_group: GroupId) -> u64 {
        self.sh.outbox_waiting((dst_dc, dst_group))
    }

    // CONTRACT: added (a group with outbox entries may not be removed).
    /// Outbox entries of every stream not consumed yet, held ones included.
    pub fn outbox_total(&self) -> u64 {
        let queued: u64 = self.sh.outbox.streams.out.values().map(|s| s.last.0.saturating_sub(s.applied.0)).sum();
        queued.saturating_add(self.sh.outbox.tally.held_total())
    }

    // ----- held entries -----------------

    /// Every held key with the group a `Src` key's unit came from (ask it
    /// `DrainQuery`), unless its entries go already, in key order.
    pub fn held_keys(&self) -> Vec<(HeldKey, Option<GroupId>)> {
        self.sh.outbox.streams.held.iter().map(|(k, h)| (*k, h.from.filter(|_| !h.begun))).collect()
    }

    /// True if any entry is held here. O(1).
    pub fn has_held(&self) -> bool {
        !self.sh.outbox.streams.held.is_empty()
    }

    /// True if some of the entries held here are on disk. O(1).
    pub fn has_held_on_disk(&self) -> bool {
        self.sh.outbox.tally.held_in_ram() < self.sh.outbox.tally.held_total()
    }

    /// Goes up whenever entries become held under a key that held none.
    pub fn new_held(&self) -> u64 {
        self.sh.outbox.new_held
    }

    /// The first DC from `from` on that entries are held for (`Dst` keys).
    pub fn next_held_dc(&self, from: DcId) -> Option<DcId> {
        self.held_from(from).next().map(|(dc, _)| dc)
    }

    /// The destination of every `Dst` key held for `dc`.
    pub fn held_dsts(&self, dc: DcId) -> impl Iterator<Item = MoveUnit> + '_ {
        self.held_from(dc).take_while(move |(d, _)| *d == dc).map(|(_, unit)| unit)
    }

    /// The `Dst` keys held for `from` and the DCs after it.
    fn held_from(&self, from: DcId) -> impl Iterator<Item = (DcId, MoveUnit)> + '_ {
        let first = HeldKey::Dst(from, MoveUnit::VShard(VShardId(0)));
        self.sh.outbox.streams.held.range(first..).filter_map(|(k, _)| match *k {
            HeldKey::Dst(dc, unit) => Some((dc, unit)),
            HeldKey::Src(_) | HeldKey::Dc(_) => None,
        })
    }

    /// The `Requeue` the leader proposes now, if any: every `Dst` key whose
    /// vshard `group_of(dc, vshard)` finds in the leader's map, unless earlier
    /// entries are still on their way to another group (`Held::wait`), and
    /// every `Src` key whose unit is in
    /// `drained` (its old group said so) and served here. An inactive
    /// import keeps its key: nothing is held under it yet, and a live
    /// move's delta import checks it (the source is drained once it
    /// freezes, before the delta). At most `max` keys, and no more than one
    /// `Requeue` takes: the next one goes on. A key whose next entries are on
    /// disk waits for `requeue_read`.
    pub fn requeue_due(
        &self,
        group_of: impl Fn(DcId, VShardId) -> Option<GroupId>,
        drained: &[MoveUnit],
        max: usize,
    ) -> Option<E::Cmd> {
        let mut room = outbox::requeue_max();
        let mut keys = Vec::new();
        let mut lost = BTreeSet::new();
        // Drain `Src`, `Dst(VShard)` and `Dc` ahead of `Dst(Key)` so a
        // repeatedly bouncing moved key cannot starve a mixed list that blocks
        // its rehome.
        let mut by_key = Vec::new();
        for (key, h, group) in self.held_ready(&group_of, drained) {
            if h.next_records().next().is_some() && (h.begun || h.from.is_none()) {
                continue;
            }
            if matches!(key, HeldKey::Dst(_, MoveUnit::Key(_))) {
                if by_key.len() < max {
                    by_key.push((key, h, group));
                }
                continue;
            }
            if keys.len() >= max || room == 0 {
                break;
            }
            if group.is_none() {
                lost.extend(h.front().take(room).filter_map(no_group));
            }
            room = room.saturating_sub(h.front().take(room).count());
            keys.push((key, group));
        }
        for (key, h, group) in by_key {
            if keys.len() >= max || room == 0 {
                break;
            }
            room = room.saturating_sub(h.front().take(room).count());
            keys.push((key, group));
        }
        (!keys.is_empty()).then(|| CoreCmd::Requeue(Requeue { keys, records: Vec::new(), owners: owners(lost, group_of) }).into())
    }

    /// The records on disk that the next `Requeue` needs, if any: of the held
    /// keys whose entries may leave (`requeue_due`), as many as one takes, in
    /// turns. None while more entries are in RAM than the cap: the slices make
    /// room. `requeue_records` takes what came of it.
    pub fn requeue_read(&self, turns: &mut HeldTurns, group_of: impl Fn(DcId, VShardId) -> Option<GroupId>) -> Option<HeldRead> {
        if self.sh.outbox.tally.over_cap() {
            return None;
        }
        turns.failed.retain(|key| self.sh.outbox.streams.held.contains_key(key));
        let waiting: Vec<_> = self.held_ready(group_of, &[]).filter(|(_, h, _)| h.next_records().next().is_some()).collect();
        let turn = waiting.partition_point(|(key, ..)| Some(*key) <= turns.last);
        let mut read = HeldRead::default();
        let (mut entries, mut bytes) = (0, 0);
        let in_turn = waiting[turn..].iter().chain(&waiting[..turn]);
        for (key, group, r) in in_turn.flat_map(|(key, h, group)| h.next_records().map(|r| (*key, *group, r))) {
            entries += r.entries as usize;
            bytes += r.at.len as usize;
            let alone = [Some(key), read.last()].into_iter().flatten().any(|k| turns.failed.contains(&k));
            let full = entries > outbox::requeue_max() || bytes > HELD_READ_BYTES || read.records.len() == HELD_READS_MAX;
            if (alone || full) && !read.records.is_empty() {
                break;
            }
            if read.last() != Some(key) {
                read.keys.push((key, group));
            }
            read.records.push(r.at);
        }
        turns.last = read.last().or(turns.last);
        (!read.records.is_empty()).then_some(read)
    }

    /// The `Requeue` of `read`, with the bytes of its records in order (`None`:
    /// a read failed). `None` if one is not a whole record: each of these keys
    /// is read for alone in its next turn.
    pub fn requeue_records(
        &self,
        turns: &mut HeldTurns,
        read: HeldRead,
        bytes: Option<Vec<Vec<u8>>>,
        group_of: impl Fn(DcId, VShardId) -> Option<GroupId>,
    ) -> Option<E::Cmd> {
        let keys = read.keys.iter().map(|(key, _)| *key);
        let bytes = bytes.filter(|b| b.len() == read.records.len());
        let Some((bytes, lost)) = bytes.and_then(|b| lost_in::<E>(&b).map(|lost| (b, lost))) else {
            turns.failed.extend(keys);
            return None;
        };
        for key in keys {
            turns.failed.remove(&key);
        }
        let records = read.records.iter().zip(bytes).map(|(at, bytes)| HeldRecord { at: at.record_at(), bytes }).collect();
        Some(CoreCmd::Requeue(Requeue { keys: read.keys, records, owners: owners(lost, group_of) }).into())
    }

    /// The held keys whose entries may leave now, with the group a `Dst` key's
    /// go to (see `requeue_due`). A DC's queue: while the leader finds the
    /// groups of all but a few entries that came before.
    fn held_ready<'a>(
        &'a self,
        group_of: impl Fn(DcId, VShardId) -> Option<GroupId> + 'a,
        drained: &'a [MoveUnit],
    ) -> impl Iterator<Item = (HeldKey, &'a streams::Held<<E as Engine>::Item>, Option<GroupId>)> + 'a {
        let streams = &self.sh.outbox.streams;
        // Entries of no known group, by DC. The queues are the last keys.
        let mut lost: BTreeMap<DcId, u64> = BTreeMap::new();
        streams.held.iter().filter_map(move |(k, h)| {
            // Entries these wait for are still on the way (`Held::wait`).
            if streams.waits(h) {
                return None;
            }
            match *k {
                HeldKey::Src(u) => (h.begun || h.from.is_none() || (drained.contains(&u) && self.unit_served(u))).then_some((*k, h, None)),
                HeldKey::Dst(dc, u) => {
                    let group = group_of(dc, streams::unit_vshard(u));
                    if group.is_none() {
                        *lost.entry(dc).or_default() += h.len();
                    }
                    group.map(|g| (*k, h, Some(g)))
                }
                HeldKey::Dc(dc) => lost.get(&dc).is_none_or(|n| *n < self.sh.outbox.tally.apart_max()).then_some((*k, h, None)),
            }
        })
    }

    // CONTRACT: added (source-unit moves).
    /// Answer to `DrainQuery(unit)` from the unit's new group: true once
    /// the unit is not served here, every entry this group sequenced for
    /// it was consumed, and none of its entries (nor any of no known key)
    /// is held here. Of a held entry on disk only the vshard is known.
    pub fn drained(&self, unit: MoveUnit) -> bool {
        let served = self.unit_served(unit);
        let me = self.sh.me();
        let consumed = self.sh.outbox.streams.marks.get(&unit).is_none_or(|m| {
            m.at.iter().all(|(k, seq)| (k.src_dc, k.src_group) != me || !self.sh.outbox.streams.live(k, *seq))
        });
        !served && consumed && !self.sh.outbox.streams.holds_of(unit)
    }

    /// True if `unit` is frozen here: a move takes it away.
    pub fn frozen(&self, unit: MoveUnit) -> bool {
        match unit {
            MoveUnit::VShard(v) => self.sh.vshards.get(&v).is_some_and(|vs| vs.status == UnitStatus::Frozen),
            MoveUnit::Key(b) => self.sh.units.status_of(store::bkey(b)) == Some(UnitStatus::Frozen),
        }
    }

    /// True if `unit` is served here: its vshard active, or its key served.
    fn unit_served(&self, unit: MoveUnit) -> bool {
        match unit {
            MoveUnit::VShard(v) => self.sh.vshards.get(&v).is_some_and(|vs| vs.status == UnitStatus::Active),
            MoveUnit::Key(b) => self.sh.key_served(b),
        }
    }

    // ----- inbound streams (destination side) -------------------------

    /// Highest consumed sequence of an inbound stream (0 if none).
    pub fn inbound_applied(&self, stream: StreamKey) -> StreamSeq {
        self.sh.outbox.streams.inbound.get(&stream).map_or(StreamSeq(0), |s| s.applied)
    }

    /// What to acknowledge on inbound stream `stream`: the consumed mark and
    /// the bounced entries above `recorded`, the mark the source named last
    /// (they leave the state only with the next delivery). If those do not
    /// fit in `max_bytes` (at least one is sent), the mark stops before the
    /// first one left out: the source records it, and the next ack carries
    /// the rest.
    pub fn inbound_ack(&self, stream: StreamKey, recorded: StreamSeq, max_bytes: usize) -> (StreamSeq, Vec<StreamEntry<<E as Engine>::Item>>) {
        let Some(s) = self.sh.outbox.streams.inbound.get(&stream) else {
            return (StreamSeq(0), Vec::new());
        };
        let mut bytes = 0usize;
        let mut out = Vec::new();
        let new = s.bounced.partition_point(|e| e.seq <= recorded);
        for e in &s.bounced[new..] {
            bytes = bytes.saturating_add(streams::entry_ram(e));
            if !out.is_empty() && bytes > max_bytes {
                return (StreamSeq(e.seq.0.saturating_sub(1)), out);
            }
            out.push(e.clone());
        }
        (s.applied, out)
    }

    // CONTRACT: added (old marks are forgotten).
    /// Source groups this group keeps an inbound mark for, in order.
    pub fn inbound_groups(&self) -> Vec<(DcId, GroupId)> {
        let mut out: Vec<(DcId, GroupId)> = self.sh.outbox.streams.inbound.keys().map(|k| (k.src_dc, k.src_group)).collect();
        out.sort_unstable();
        out.dedup();
        out
    }

    // ----- cursors ------------------------------------------------------

    /// Every change-stream cursor, by name.
    pub fn cursors(&self) -> Vec<CursorInfo> {
        self.sh.cursors
            .iter()
            .map(|(name, c)| CursorInfo {
                name: name.clone(),
                index: c.index,
                advanced_at: c.advanced_at,
                invalid: c.invalid,
            })
            .collect()
    }

    // ----- snapshots ------------------------------------

    /// Make the next snapshot whole (every key, `since` 0): the node calls
    /// it when the previous snapshot is not this leadership's verified file,
    /// so the stored chain never has a gap.
    pub fn snapshot_whole(&mut self) {
        self.sh.units.mark_all_dirty();
    }

    // CONTRACT: added (follower apply).
    /// This state is never snapshotted (a follower's copy): stop keeping
    /// the marks a snapshot delta needs, so they do not grow to every unit.
    /// For good; `snapshot_begin` must not be called afterwards.
    pub fn never_snapshot(&mut self) {
        self.sh.units.stop_marks();
    }

    // CONTRACT: returns a Result now.
    /// Start an incremental snapshot as of `applied()`: every key changed
    /// since the previous snapshot is captured. Keys are copied on write
    /// if `apply` touches them before `snapshot_next` has written them.
    /// Refused while a warm segment is open (`segment_open`): propose
    /// `Slice { close: true }` first, so the snapshot refers only to
    /// closed segments. Refused too while a slice pass is under way
    /// (`slice_more`). Starting one confirms the previous snapshot as
    /// written: if any of its writes failed, call `snapshot_abort` first
    /// (an unfinished one is aborted here anyway).
    pub fn snapshot_begin(&mut self) -> Result<(), String> {
        if self.sh.seg.is_some() {
            return Err("a warm segment is open: close it with a slice first".into());
        }
        if self.sh.slice_more {
            return Err("a slice pass is under way: finish it first".into());
        }
        self.snapshot_begin_impl();
        Ok(())
    }

    /// The next chunk (about `max_bytes`), or `None` when done.
    pub fn snapshot_next(&mut self, max_bytes: usize) -> Option<Vec<u8>> {
        self.snapshot_next_impl(max_bytes)
    }

    /// `Unit::EVICT` on: the read a whole snapshot waits for before
    /// `snapshot_next` can go on (it merges units out of RAM from files).
    pub fn snapshot_read(&self) -> Option<cache::SpanRead> {
        self.sh.units.whole_wants()
    }

    /// The bytes of the read `snapshot_read` named.
    pub fn snapshot_feed(&mut self, read: &cache::SpanRead, bytes: &[u8]) -> Result<(), plinth_wire::DecodeError> {
        let res = self.sh.units.whole_feed(read, bytes);
        if let (Err(e), Some(run)) = (&res, self.sh.snap.as_mut()) {
            run.failed = Some(format!("{e:?}"));
        }
        res
    }

    /// Why the running snapshot cannot go on (a file it merges is bad):
    /// abort it (`snapshot_abort`).
    pub fn snapshot_failed(&self) -> Option<&str> {
        self.sh.snap.as_ref().and_then(|r| r.failed.as_deref())
    }

    /// The file of the snapshot begun at `index` is written and synced: it
    /// is confirmed now (a later `snapshot_abort` no longer brings its
    /// keys back), and what it kept for an abort is freed. No effect for
    /// another or an unfinished snapshot.
    pub fn snapshot_done(&mut self, index: LogIndex) {
        if self.sh.snap.is_none() {
            self.sh.units.snapshot_done(index);
        }
    }

    // CONTRACT: added (a failed snapshot write must not lose keys).
    /// The current snapshot's file was not written (a write or sync failed,
    /// even after `snapshot_next` returned `None`): forget it. Every key it
    /// covered, written into the failed file or not, goes into the next
    /// one, which is then exactly the delta this one would have been plus
    /// later changes. Then retry with `snapshot_begin`. No effect once a
    /// later `snapshot_begin` confirmed it.
    pub fn snapshot_abort(&mut self) {
        self.sh.snap = None;
        self.sh.outbox.streams.pending.snapshot_abort();
        self.eng.side_drop();
        self.sh.units.snapshot_abort();
    }

    // CONTRACT: changed (sim seed 4302100): the chain must start with a
    // whole state and have no gap (`snapfile::merge`), else an error.
    /// Restore: feed chunks of a base snapshot then of each delta, in order,
    /// then (if there is one) the side part of the last file. Without a
    /// side part any per-key side state restores empty.
    pub fn restore_chunk(&mut self, chunk: &[u8]) -> Result<(), plinth_wire::DecodeError> {
        self.restore_chunk_impl(chunk)
    }

    /// Restore finished; `index` is what the last snapshot covers.
    pub fn restore_finish(&mut self, index: LogIndex) -> Result<(), String> {
        self.restore_finish_impl(index)
    }

    // ----- moves ------------------------------------

    /// Start exporting the unit frozen for the move to `epoch`. One export
    /// at a time.
    pub fn export_begin(&mut self, unit: MoveUnit, epoch: u64) -> Result<(), String> {
        self.export_begin_impl(unit, epoch)
    }

    // CONTRACT: added (item 38, live vshard moves).
    /// Start exporting the base of a served vshard (a live move's first
    /// copy; see `moves`). Returns the index it begins at, which the
    /// delta names. One export at a time.
    pub fn export_base_begin(&mut self, unit: MoveUnit) -> Result<LogIndex, String> {
        self.export_base_begin_impl(unit)
    }

    // CONTRACT: added (item 38, live vshard moves).
    /// Start exporting the delta of a frozen vshard against a base that
    /// began at `base`. Refused if the changes since then are no longer
    /// known (a snapshot started after `base` completed).
    pub fn export_delta_begin(&mut self, unit: MoveUnit, base: LogIndex) -> Result<(), String> {
        self.export_delta_begin_impl(unit, base)
    }

    /// Next export chunk, `None` when done.
    pub fn export_next(&mut self, max_bytes: usize) -> Option<Vec<u8>> {
        self.export_next_impl(max_bytes)
    }

    /// The running export's file was not written: forget it, so that the
    /// repeat of its step, or the next move's, can start one.
    pub fn export_abort(&mut self) {
        self.sh.export = None;
    }

    /// True if the import step of `object` (`delta`: of a live move's delta)
    /// for `unit` is done and the unit does not serve yet: a repeat of it
    /// changes nothing.
    pub fn imported(&self, unit: MoveUnit, object: &plinth_core::cmd::ObjectRef, delta: bool) -> bool {
        self.imported_impl(unit, object, delta)
    }

    /// Start staging an import (before its `Import` command is applied).
    /// One staging at a time; starting a new one drops the previous one.
    pub fn import_stage_begin(&mut self, unit: MoveUnit) {
        self.sh.staged = Some(moves::Staged::new(unit));
    }

    // CONTRACT: changed (the staging slot is checked by unit).
    /// Feed one chunk of the export file of `unit`. Refused if the slot
    /// stages another unit.
    pub fn import_stage_chunk(&mut self, unit: MoveUnit, chunk: &[u8]) -> Result<(), plinth_wire::DecodeError> {
        self.import_stage_chunk_impl(unit, chunk)
    }

    /// Forget the import being staged: it failed, or its move was given up.
    pub fn import_stage_abort(&mut self) {
        self.sh.staged = None;
    }

    /// The import step of `object` for `unit` was answered: its staged copy
    /// goes, if it is still here. A copy of another export stays.
    pub fn import_stage_drop(&mut self, unit: MoveUnit, object: &plinth_core::cmd::ObjectRef) {
        self.sh.staged.take_if(|s| s.is_of(unit, object));
    }

    /// True if the staged import's units fit in the RAM cache's budget
    /// beside the units changed since the last snapshot (`Unit::EVICT`;
    /// always with no bound). O(units changed).
    pub fn import_fits(&self) -> bool {
        self.sh.units.fits(self.sh.staged.as_ref().map_or(0, |s| s.ram()))
    }

    // CONTRACT: changed.
    /// Finish staging `unit`; checks the whole-object CRC. Refused if the
    /// slot stages another unit.
    pub fn import_stage_finish(&mut self, unit: MoveUnit, crc: u32) -> Result<(), String> {
        self.import_stage_finish_impl(unit, crc)
    }
}

impl<E: LeaderEngine> State<E> {

    // ----- writes ------------------------------------------------------

    /// Validate and resolve a client write into a command (leader only).
    /// `now` is the leader's current wall time (only for early refusal; apply
    /// re-checks everything with the batch time). Never mutates state.
    // CONTRACT: takes the request by value: its body moves
    // into the command, never copied.
    pub fn prepare(&self, request: E::Request, now: LogTime) -> Prepared<E> {
        E::prepare(self, request, now)
    }

    /// Resolve an incoming delivery into a log command, or a reply that it is
    /// a duplicate / not served. Takes the entry by value: its body moves into
    /// the command, never copied.
    // CONTRACT: takes the entry by value (like `prepare`); was `&DeliveryEntry`.
    pub fn prepare_delivery(&self, stream: StreamKey, entry: StreamEntry<<E as Engine>::Item>) -> PreparedDelivery<E> {
        E::prepare_delivery(self, stream, entry)
    }

    /// Continue a `prepare_delivery` after reads.
    pub fn prepare_delivery_continue(&self, cont: Continuation<E>, data: Vec<Vec<u8>>) -> PreparedDelivery<E> {
        E::prepare_delivery_continue(self, cont, data)
    }

    /// Continue a `prepare` after reads.
    pub fn prepare_continue(&self, cont: Continuation<E>, data: Vec<Vec<u8>>) -> Prepared<E> {
        E::prepare_continue(self, cont, data)
    }

    // ----- reads -------------------------------------------------------

    /// Answer a read request.
    pub fn query(&self, request: &E::Request) -> Queried<E> {
        E::query(self, request)
    }

    /// Continue a query after reads.
    pub fn query_continue(&self, cont: Continuation<E>, data: Vec<Vec<u8>>) -> Queried<E> {
        E::query_continue(self, cont, data)
    }

    // ----- timers driven by the leader --------------------------------

    /// Leader: the engine's timers of kind `nth` of `pace` due at `now`
    /// (kinds count from 0 in the order to propose them), in the order to
    /// propose them, each with its prepared step (a command, `Reply` if
    /// there is nothing to do now, or reads first: `due_continue`). False
    /// if `pace` has no kind `nth`. Each kind is cut at the engine's own
    /// cap; a timer `busy` names (in flight) is passed over unprepared and
    /// still counts toward it. A repeated step is a no-op at apply.
    pub fn due(&self, pace: Pace, nth: usize, now: LogTime, busy: impl FnMut(TimerId) -> bool, out: &mut Vec<Due<E>>) -> bool {
        E::due(self, pace, nth, now, busy, out)
    }

    /// Continue a `due` step after reads. A failed read answers nothing:
    /// the next tick or pass asks again.
    pub fn due_continue(&self, cont: Continuation<E>, data: Vec<Vec<u8>>) -> Prepared<E> {
        E::due_continue(self, cont, data)
    }

    /// Fill in the group of each destination of a prepared write, a fired
    /// timer or a delivery that sends others on: `f` gets each destination and its group's slot (the
    /// slot holds `None`; `f` leaves it `None` if the map names no group).
    /// The groups go into the log, so apply routes the same way
    /// on every replica. A timer whose target is gone has none.
    pub fn dest_keys(&self, cmd: &mut E::Cmd, f: impl FnMut(KeyAt, &mut Option<GroupId>)) {
        E::dest_keys(self, cmd, f)
    }

    // ----- leader statistics (not logged) -------------------------------

    // CONTRACT: added (RAM policy).
    /// Leader: note a client read. Tracked reads of a key count towards
    /// making it hot for the node's read cache (`tune.hot_reads` within
    /// `tune.hot_read_window_ms`); other requests are ignored. Bounded: at
    /// most `tune.hot_read_keys_max` keys are tracked; expired entries make
    /// room in O(1) amortised time.
    pub fn note_read(&mut self, request: &E::Request, now: LogTime) {
        E::note_read(self, request, now)
    }

    // CONTRACT: added (blocks reindex jobs).
    /// Leader: the reindex jobs due, at most `max` units, as one
    /// `FromEngine::IndexRuns` takes them (with `block_limits`): per unit,
    /// the runs to fold. Units that `skip` names are passed over, and count
    /// for nothing. `cut` trims each list to the runs the segment
    /// writer has synced and drops a unit with none (returns false);
    /// `drain` and `carry` are then the engine's for the jobs that remain.
    /// The answer is one `IndexMerge` command. O(answer).
    pub fn cold_jobs_due(&self, max: usize, now: LogTime, skip: impl Fn(plinth_core::Key) -> bool, cut: impl FnMut(&mut Vec<RunRef>) -> bool) -> ColdJobs {
        E::cold_jobs_due(self, max, now, skip, cut)
    }

    // CONTRACT: added (liveness GC).
    /// Leader: this group's warm segments named below this index hold no
    /// live slice run (folded into blocks, or their keys moved out). It is
    /// never above the open segment (or, with none open, the next index,
    /// which names any segment opened later). `None` while loading: unknown,
    /// delete nothing. With `keep_warm` and the stores' copies, it says
    /// which local segments may go.
    pub fn warm_floor(&self) -> Option<LogIndex> {
        E::warm_floor(self)
    }

    // CONTRACT: added (the leader adds the groups after `prepare`).
    /// The outbox room check of a write command whose destination groups
    /// the leader has filled in (`Send`, `Edit`, `Delete`, `ReadMark`):
    /// `Err(RetryLater)` if a destination group is full. Advisory, as
    /// `prepare` is; `apply` checks again.
    pub fn outbox_check(&self, cmd: &E::Cmd) -> Result<(), CoreError> {
        E::outbox_check(self, cmd)
    }

    // CONTRACT: added (home move rules).
    /// The keys of `bounced` (an ack's, from `inbound_ack`) that moved home
    /// to another DC, with that DC, each once: the ack names them so the
    /// source sends their entries there. Empty, and
    /// free, when nothing bounced.
    pub fn moved_units(&self, bounced: &[StreamEntry<<E as Engine>::Item>]) -> Vec<plinth_core::peer::MovedUnit> {
        E::moved_units(self, bounced)
    }

    /// Capture the snapshot's side part: engine data kept in a file of its
    /// own (`<index>.sec`) so the object store can delete it 8 days after
    /// upload. Call right after
    /// `snapshot_begin` (same index); O(queued entries), refcounts only.
    /// A node that writes no part never calls it and pays nothing.
    /// Returns the part's index and log time (`Uploaded::Side`).
    pub fn side_begin(&mut self) -> (plinth_core::LogIndex, LogTime) {
        E::side_begin(self)
    }

    /// The next chunk of the side part (`side_begin`), or
    /// `None` when done. Write it after the snapshot file; a restore feeds
    /// it after the chain (`restore_chunk`).
    pub fn side_next(&mut self, max_bytes: usize) -> Option<Vec<u8>> {
        E::side_next(self, max_bytes)
    }

    // ----- memory ----------------------------------------

    /// Approximate bytes of RAM used: the sum of `ram_breakdown`.
    /// O(1), no allocation: every part is a kept total or a length.
    pub fn ram_bytes(&self) -> usize {
        E::ram_bytes(self)
    }

    // CONTRACT: added (RAM round).
    /// Estimated RAM per component, every component listed (zero too).
    /// Per-item sizes times real counts (kept totals, lengths): not RSS;
    /// allocator overhead and free capacity are not counted.
    pub fn ram_breakdown(&self) -> Vec<(&'static str, usize)> {
        E::ram_breakdown(self)
    }
}

/// Entries of outbox stream `s` in RAM from `from`, at most `max`. Empty
/// while `from` is in the part on disk (`State::outbox_from`).
fn ram_entries<I: Clone>(s: &streams::OutStream<I>, from: StreamSeq, max: usize) -> Vec<StreamEntry<I>> {
    if s.spilled.back().is_some_and(|r| r.last >= from && r.last > s.applied) {
        return Vec::new();
    }
    // Consecutive sequences: index directly, O(max).
    let first = s.entries.front().map_or(0, |e| e.entry.seq.0);
    let skip = usize::try_from(from.0.saturating_sub(first)).unwrap_or(usize::MAX).min(s.entries.len());
    s.entries.range(skip..).take(max).map(|e| e.entry.clone()).collect()
}

/// Where `e` goes, if its group is not known.
fn no_group<I>(e: &streams::HeldEntry<I>) -> Option<(DcId, VShardId)> {
    e.group.is_none().then(|| (e.to.dc, e.to.key.vshard()))
}

/// The destinations in these records whose groups are not known. `None` if one
/// is not a whole record.
fn lost_in<E: ShellEngine>(records: &[Vec<u8>]) -> Option<BTreeSet<(DcId, VShardId)>> {
    let mut lost = BTreeSet::new();
    for bytes in records {
        lost.extend(warm::held_from_frame::<E>(bytes).ok()?.iter().filter_map(no_group));
    }
    Some(lost)
}

/// `Requeue::owners` for the vshards `lost`.
fn owners(lost: BTreeSet<(DcId, VShardId)>, group_of: impl Fn(DcId, VShardId) -> Option<GroupId>) -> Vec<(DcId, VShardId, GroupId)> {
    lost.into_iter().filter_map(|(dc, v)| Some((dc, v, group_of(dc, v)?))).collect()
}

/// The read of outbox stream `s` that holds entry `from` (or the next one)
/// if it is on disk (`State::outbox_spill_read`).
fn spill_read<I>(s: &streams::OutStream<I>, from: StreamSeq) -> Option<FileRead> {
    let from = from.max(StreamSeq(s.applied.0.saturating_add(1)));
    let r = s.spilled.get(s.spilled.partition_point(|r| r.last < from))?;
    Some(r.at.read())
}

// CONTRACT: added (closed-segment trailer; node and helper use it).
/// Warm segment files, for the node and the helper: a segment is closed
/// (complete, safe to upload, serve and keep) only if it ends with a valid
/// trailer. Never upload, overwrite with, or serve as closed a file
/// without one: it is an open or partial segment (a crashed leader's).
pub mod segment {
    pub use crate::warm::{SegmentEnd, TRAILER_BYTES};

    /// Tag of the trailer record that ends a closed segment.
    pub const REC_SEG_TRAILER: u8 = crate::warm::REC_SEG_TRAILER;

    /// Tag of the header record a segment starts with.
    pub const REC_SEG_HEADER: u8 = crate::warm::REC_SEG_HEADER;

    /// The trailer of a whole segment file if it is a complete closed
    /// segment (trailer valid, its length and the CRC of all bytes before
    /// it match); `None` for an open, partial, grown or changed file.
    pub fn closed(file: &[u8]) -> Option<SegmentEnd> {
        crate::warm::segment_closed(file)
    }

    /// Cheap check from the file's last `TRAILER_BYTES` (`tail`) and its
    /// length: the trailer is valid and states that length. Does not check
    /// the CRC of the rest; use `closed` (or the stated `crc`) for that.
    pub fn trailer(tail: &[u8], file_len: u64) -> Option<SegmentEnd> {
        crate::warm::SegmentEnd::from_tail(tail, file_len)
    }

    /// The framed trailer record stating `end` (`TRAILER_BYTES` long), as a
    /// close appends it: for readers' tests.
    pub fn trailer_record(end: &SegmentEnd) -> Vec<u8> {
        let mut out = Vec::with_capacity(TRAILER_BYTES);
        crate::codec::put_record(&mut out, &end.payload());
        out
    }
}

/// RAM per entry of a `BTreeMap`/`BTreeSet` whose entries are `entry`
/// bytes: nodes hold 11 entries and are about two thirds full, plus the
/// node header. (A map of a few entries still allocates a whole node.)
pub const fn btree_entry_bytes(entry: usize) -> usize {
    entry * 3 / 2 + 8
}

/// RAM per entry of a `FastMap`/`FastSet` whose entries are `entry` bytes:
/// a slot plus its control byte, tables between 7/16 and 7/8 full (about
/// two thirds on average).
pub(crate) const fn hash_entry_bytes(entry: usize) -> usize {
    (entry + 1) * 3 / 2
}

/// Snapshot files, for the helper process (it merges deltas into a base
/// outside the engine loop). Pure functions over byte streams.
pub mod snapfile {
    use std::io::{Read, Write};

    // CONTRACT: changed (sim seed 4302100): chains are checked.
    /// Merge a base snapshot and later deltas (oldest first) into one base.
    /// The result restores to the same state as base + deltas. Refused
    /// unless the files cover every change: the first holds every key (a
    /// base, or a group's first delta) and each later one starts at or
    /// below the index of the one before. A restore checks the same, so a
    /// delta alone, or a chain missing a delta, is an error, never a state
    /// without the keys those files held. A later file that holds every
    /// key (a leadership's first snapshot) replaces the files before it.
    pub fn merge(base: &mut dyn Read, deltas: &mut [&mut dyn Read], out: &mut dyn Write) -> std::io::Result<()> {
        crate::snapshot::merge_files(base, deltas, out)
    }

    /// A whole state of some group as the base of group `to`, the 1-voter
    /// group restored from that group's chain (`Admin::RestoreGroup`). Its
    /// header also names the group whose side part goes with it; a delta
    /// is refused.
    ///
    /// `left`: keys that moved home to another DC. The snapshot may be from
    /// before the old group let them go; the new one does before it serves.
    pub fn regroup(base: &mut dyn Read, to: plinth_core::GroupId, left: &[plinth_core::LeftKey], out: &mut dyn Write) -> std::io::Result<()> {
        crate::snapshot::regroup_file(base, to, left, out)
    }

    /// The index a snapshot file covers the log up to, and the term of the
    /// entry there.
    pub fn end(file: &mut dyn Read) -> std::io::Result<(plinth_core::LogIndex, u64)> {
        crate::snapshot::file_end(file)
    }

    /// The log time a snapshot file was taken at.
    pub fn time(file: &mut dyn Read) -> std::io::Result<plinth_core::LogTime> {
        crate::snapshot::file_time(file)
    }

    /// The newest unit record of each key in a chain read as `merge`
    /// reads it (the same files, checked the same way): `f(key, unit
    /// bytes)` in key order, the bytes as `Unit::encode` wrote them; a key
    /// removed (its newest record a tombstone) is skipped. The helper finds
    /// the keys of a draining block file out of the leader's RAM with it
    /// (`EngineFiles::unit_cold_files`).
    pub fn newest_units(base: &mut dyn Read, deltas: &mut [&mut dyn Read], f: &mut dyn FnMut(plinth_core::Key, &[u8])) -> std::io::Result<()> {
        crate::snapshot::newest_units(base, deltas, f)
    }

    /// The keys whose newest record in the chain (`newest_units`) refers
    /// to one of `files` (`EngineFiles::unit_cold_files` for group `home`),
    /// after `after`, at most `max`, in unit order: the helper's answer to
    /// `FromEngine::DrainKeys`.
    pub fn keys_referring<F: plinth_core::engine::EngineFiles>(
        home: plinth_core::GroupId,
        base: &mut dyn Read,
        deltas: &mut [&mut dyn Read],
        (files, after, max): (&[plinth_core::cold::FileId], Option<plinth_core::Key>, usize),
    ) -> std::io::Result<Vec<plinth_core::Key>> {
        let mut found = Vec::new();
        let mut bad = None;
        let after = after.map(crate::store::bkey);
        newest_units(base, deltas, &mut |key, unit| {
            if found.len() >= max || bad.is_some() || after.is_some_and(|a| crate::store::bkey(key) <= a) {
                return;
            }
            let mut hit = false;
            match F::unit_cold_files(home, unit, &mut |f| hit |= files.contains(&f)) {
                Ok(()) if hit => found.push(key),
                Ok(()) => {}
                Err(e) => bad = Some(e),
            }
        })?;
        match bad {
            Some(e) => Err(std::io::Error::new(std::io::ErrorKind::InvalidData, e)),
            None => Ok(found),
        }
    }

    /// Check a snapshot file's structure and checksums without loading it.
    pub fn verify(file: &mut dyn Read) -> std::io::Result<()> {
        crate::snapshot::verify_file(file)
    }

    /// The index a snapshot file's changes start after: 0 for a file that
    /// holds every key (a base, or a leadership's first snapshot). Reads and
    /// checks only the header.
    pub fn since(file: &mut dyn Read) -> std::io::Result<plinth_core::LogIndex> {
        crate::snapshot::file_since(file)
    }
}

/// True if unit `k` is being moved: its vshard is not `Active` here, or
/// an export of it or of its vshard runs. It stays in RAM.
fn moving(vshards: &FastMap<VShardId, VShard>, export: Option<MoveUnit>, k: BKey) -> bool {
    vshards.get(&k.0).is_some_and(|v| v.status != UnitStatus::Active) || export == Some(MoveUnit::VShard(k.0)) || export == Some(MoveUnit::Key(k.1))
}
