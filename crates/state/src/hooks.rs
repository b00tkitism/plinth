//! What the shell asks of its engine (core/engine split, rec 2: these
//! traits stay in plinth-state). The shell owns the commands every
//! engine shares, the warm segment frame, the snapshot frame and moves;
//! the engine fills in its commands, its part of a slice, its side part
//! of a snapshot and the indexes it derives (`ShellEngine`). The leader
//! reaches the engine's own requests, timers and reads through
//! `LeaderEngine`. Every call is static (`State<E>` is generic over its
//! engine): no `dyn`, nothing boxed.

use plinth_core::engine::{CoreAnswer, CoreError, CoreReply, Engine, Item, Pace, StreamEntry, TimerId};
use plinth_core::cmd::{CoreCmdRef, CursorCmd, DeliveryAck, IndexMerge, MoveCmd, RunFile, RunRef, StreamEpoch};
use plinth_core::config::{LoadConfig, Tune};
use plinth_core::{KeyAt, Key, DcId, GroupId, LogIndex, LogTime, MoveUnit, NodeId, StreamKey, StreamSeq, VShardId};
use plinth_wire::DecodeError;

use crate::codec::{Dec, ItemCodec};
use crate::store::{BKey, Unit, Units};
use crate::core_apply::Ctx;
use crate::warm::SegmentWriter;
use crate::{Continuation, Effects, Prepared, PreparedDelivery, Queried, Shell, State};

/// Where a record of the engine's snapshot side part sits in it. The
/// shell keeps the part's place marks (it comes once, after the snapshot
/// chain, and its end counts its body records); the engine only decodes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SideTag {
    /// The part's first record (it starts the part, outside any file).
    Header,
    /// A record between the header and the end.
    Body,
    /// The part's last record.
    End,
}

/// The engine half of a group's state, as the shell calls it.
pub trait ShellEngine: Engine + ItemCodec<Item = <Self as Engine>::Item> {
    /// Opt in after every voter can decode both batch generations.
    const VERSIONED_BATCHES: bool = false;

    /// Select deterministic apply rules from the log, including on replay.
    fn apply_generation(&mut self, _legacy: bool) {}

    /// The engine's state of one key.
    type Unit: Unit;

    /// How long, in ms before the newest applied batch time, a reindex job
    /// keeps the engine's two windowed row kinds (`BlockLimits::rid_since`
    /// and `act_since`).
    const BLOCK_WINDOWS_MS: (u64, u64);

    /// The engine's empty half of the state of `group` in DC `dc`.
    fn new(group: GroupId, dc: DcId, tune: &Tune) -> Self;
    /// The group's empty units, with the engine's marks over them.
    fn new_units(home: GroupId, tune: &Tune) -> Units<Self::Unit>;

    /// The reply to a shared command (`LogCmd::core`), or to a request the
    /// node refuses itself.
    fn core_reply(r: CoreReply) -> Self::Reply;
    /// The reply to a request the node serves itself (`CoreRequest`).
    fn core_answer(a: CoreAnswer<Self::Cmd>) -> Self::Reply;

    // ----- apply -----------------------------------------------------------

    /// Count one applied command for the load stats (`take_load`).
    fn count_load(&mut self, sh: &mut Shell<Self>, cmd: &Self::Cmd);
    /// Apply one engine command (one that is not `LogCmd::core`).
    fn apply_cmd(&mut self, sh: &mut Shell<Self>, ctx: Ctx, cmd: &Self::Cmd, fx: &mut Effects<Self>) -> Self::Reply;
    /// The keys `cmd` reads or changes when applied (`Unit::EVICT` on:
    /// each is put back in RAM before it applies). An engine with eviction
    /// on must name every key its apply touches; with it off this is unused.
    fn cmd_touches(_cmd: &Self::Cmd, _f: impl FnMut(Key)) {}
    /// The keys `prepare`, `query` and `read` of `request` read
    /// (`Unit::EVICT` on: each is put back in RAM first).
    fn request_touches(_request: &Self::Request, _f: impl FnMut(Key)) {}

    // ----- slices ----------------------------------------------------------

    /// Whether any unit has data waiting for a slice, and about how many
    /// bytes it would write.
    fn slice_pending(&self, sh: &Shell<Self>) -> (bool, usize);
    /// Whether engine work a slice does on a timer is due at `now`.
    fn slice_timers_due(&self, sh: &Shell<Self>, now: LogTime) -> bool;
    /// Write active units' waiting data into `seg`, in key order. Stop
    /// before the next unit once `seg.full()` (each unit's data is written
    /// whole) and return true: the next slice, proposed at once, goes on
    /// there. The slices up to the one that returns false are one pass.
    /// `start` begins a pass, over all that waits now; a pass must end, so
    /// it takes each unit once, however often the unit changes meanwhile.
    fn slice_units(&mut self, sh: &mut Shell<Self>, time: LogTime, seg: &mut SegmentWriter, start: bool) -> bool;
    /// The slice's timed work, after the shell spilled the outbox.
    fn slice_after(&mut self, sh: &mut Shell<Self>, time: LogTime);

    // ----- snapshots and restore -------------------------------------------

    /// Whether `tag` is a record of the engine's side part, and which kind.
    fn side_tag(tag: u8) -> Option<SideTag>;
    /// Decode a side part's header record: the group and the index of the
    /// snapshot it follows.
    fn side_header(d: &mut Dec<'_>) -> Result<(GroupId, LogIndex), DecodeError>;
    /// Restore one body record of the side part (`side_tag` said `Body`).
    fn side_restore(&mut self, sh: &mut Shell<Self>, tag: u8, d: &mut Dec<'_>) -> Result<(), DecodeError>;
    /// Decode a side part's end record: its index and the body records it
    /// says the part held.
    fn side_end(d: &mut Dec<'_>) -> Result<(LogIndex, u64), DecodeError>;
    /// Forget a side part being written (its snapshot was begun again or aborted).
    fn side_drop(&mut self);
    /// Rebuild what the engine derives from the units (a restore ended).
    fn restored(&mut self, sh: &mut Shell<Self>);
    /// A restore placed unit `k` (`Unit::EVICT` on: called once per unit,
    /// before it may leave RAM, so the engine builds what it derives from
    /// every unit here rather than from `restored`, which sees only those
    /// still in RAM).
    fn unit_restored(&mut self, _k: BKey, _unit: &Self::Unit) {}

    // ----- moves -----------------------------------------------------------

    /// Unit `k`, imported, is about to be stored.
    fn unit_imported(&mut self, k: BKey, unit: &Self::Unit);
    /// Unit `k`, stored now, is about to be replaced or removed by an import.
    fn unit_replaced(&mut self, k: BKey, unit: &Self::Unit);
    /// Every unit for which `gone` is true was removed (a move ended).
    fn units_removed(&mut self, gone: impl Fn(BKey) -> bool);
}

/// A due engine timer and its prepared step (`LeaderEngine::due`).
pub struct Due<E: LeaderEngine> {
    /// Which timer.
    pub timer: TimerId,
    /// Its step: a command to propose, nothing to do, or reads first
    /// (`LeaderEngine::due_continue`).
    pub step: Prepared<E>,
}

/// The reindex jobs due (`LeaderEngine::cold_jobs_due`), as the leader
/// hands them to the helper (`FromEngine::IndexRuns`).
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ColdJobs {
    /// Per unit, the runs to fold, in order.
    pub jobs: Vec<(Key, Vec<RunRef>)>,
    /// The draining files whose pages the jobs' blocks move out.
    pub drain: Vec<LogIndex>,
    /// The units whose runs are carried, not folded, sorted.
    pub carry: Vec<Key>,
}

/// The read cache's counters since the last `cache_take_counts`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheCounts {
    /// Reads answered from the cache.
    pub hits: u64,
    /// Reads of hot units that went to the state.
    pub misses: u64,
    /// Entries filled.
    pub fills: u64,
    /// Entries dropped to stay within the budget.
    pub evicted: u64,
}

/// The leader's step for a client read (`LeaderEngine::read`).
pub enum ReadStep<E: LeaderEngine> {
    /// Answered from the read cache.
    Hit(E::Reply),
    /// The state answers `req` (maybe a part of the read); `then` is what
    /// its answer still does (`read_answered`). `fill`: first run this
    /// query too, to fill the cache, and hand its answer to
    /// `read_answered` with its `Then`, or `read_dropped` if its reads
    /// cannot start at once.
    Ask {
        /// The query.
        req: E::Request,
        /// What its answer still does.
        then: E::Then,
        /// A fill query and what its answer does.
        fill: Option<(E::Request, E::Then)>,
    },
}

/// The engine's part of the leader's work: its requests, the timers it
/// fires, its reads and its statistics. `State<E>` forwards each of its
/// methods of the same name here (documented there).
pub trait LeaderEngine: ShellEngine {
    /// A step's continuation while its reads run.
    type Cont;
    /// The engine's read cache (`cache_new`).
    type Cache;
    /// What a query's answer still does besides the reply (`read`,
    /// `read_answered`).
    type Then;
    /// The request source of the node's in-process load generator
    /// (`[load]`, benchmarks only; `load_new`).
    type Load;

    /// See `State::prepare`.
    fn prepare(state: &State<Self>, request: Self::Request, now: LogTime) -> Prepared<Self>;
    /// See `State::prepare_delivery`.
    fn prepare_delivery(state: &State<Self>, stream: StreamKey, entry: StreamEntry<<Self as Engine>::Item>) -> PreparedDelivery<Self>;
    /// See `State::prepare_delivery_continue`.
    fn prepare_delivery_continue(state: &State<Self>, cont: Continuation<Self>, data: Vec<Vec<u8>>) -> PreparedDelivery<Self>;
    /// See `State::prepare_continue`.
    fn prepare_continue(state: &State<Self>, cont: Continuation<Self>, data: Vec<Vec<u8>>) -> Prepared<Self>;
    /// See `State::query`.
    fn query(state: &State<Self>, request: &Self::Request) -> Queried<Self>;
    /// See `State::query_continue`.
    fn query_continue(state: &State<Self>, cont: Continuation<Self>, data: Vec<Vec<u8>>) -> Queried<Self>;
    /// See `State::due`.
    fn due(state: &State<Self>, pace: Pace, nth: usize, now: LogTime, busy: impl FnMut(TimerId) -> bool, out: &mut Vec<Due<Self>>) -> bool;
    /// See `State::due_continue`.
    fn due_continue(state: &State<Self>, cont: Continuation<Self>, data: Vec<Vec<u8>>) -> Prepared<Self>;

    // ----- the units these steps read (`Unit::EVICT` on) -----------------
    // The node puts each named key back in RAM before it runs the step,
    // and runs it again once they are in. With eviction off these are
    // unused. An engine with eviction on must name every unit the step
    // reads.

    /// The keys the `*_continue` call of `cont` reads.
    fn cont_touches(_cont: &Self::Cont, _f: impl FnMut(Key)) {}
    /// The keys `due(state, pace, nth, now, ..)` and its steps read.
    fn due_touches(_state: &State<Self>, _pace: Pace, _nth: usize, _now: LogTime, _f: impl FnMut(Key)) {}
    /// The keys `cold_jobs_due(state, max, now, skip, ..)` reads.
    fn cold_touches(_state: &State<Self>, _max: usize, _now: LogTime, _skip: impl Fn(Key) -> bool, _f: impl FnMut(Key)) {}
    /// See `State::dest_keys`.
    fn dest_keys(state: &State<Self>, cmd: &mut Self::Cmd, f: impl FnMut(KeyAt, &mut Option<GroupId>));
    /// About how many bytes `cmd` adds to a batch (the leader closes a
    /// batch by it): engines must include variable-sized shared commands via
    /// [`core_cmd_bytes`] (`Requeue` records/keys/owners, `StreamEpoch::Adopt`,
    /// `ForgetStreams`, etc.), [`delivery_ack_bytes`] (`DeliveryAck::bounced`
    /// and `moved`), and [`index_merge_bytes`] (`IndexMerge::keys`, `replaces`,
    /// `freed`, `carried`). No encoding or allocation.
    fn cmd_bytes(cmd: &Self::Cmd) -> usize;
    /// The destinations of write `request` (the leader checks their
    /// outboxes' room before `prepare`). O(1), no allocation.
    fn write_dests(request: &Self::Request) -> &[KeyAt];
    /// Whether the write lets the log be trimmed (a cursor that advances or
    /// goes): taken even while the group's disks are full.
    fn frees_disk(_request: &Self::Request) -> bool {
        false
    }
    /// The request to prepare again for `cmd` of an applied batch, if its
    /// result `reply` is a refusal because a fact its prepare read went
    /// stale; else `None`. No allocation unless it is one.
    fn retry_request(cmd: &Self::Cmd, reply: &Self::Reply) -> Option<Self::Request>;
    /// See `State::note_read`.
    fn note_read(state: &mut State<Self>, request: &Self::Request, now: LogTime);

    // ----- the read cache ------------------------
    // One per process, keyed by group inside; the node keeps its memory
    // budget, its disk read slots and the queries' reads.

    /// An empty read cache of `bytes` (`tune.cache_mib` share; at most
    /// `tune.cache_entries` entries per key).
    fn cache_new(bytes: usize, tune: &Tune) -> Self::Cache;
    /// Estimated bytes held. O(1).
    fn cache_bytes(c: &Self::Cache) -> usize;
    /// Units cached (the stats line).
    fn cache_len(c: &Self::Cache) -> usize;
    /// The size the cache keeps to (`cache_cap_to`).
    fn cache_cap(c: &Self::Cache) -> usize;
    /// Keep within `bytes` from now on (at most the budget), least
    /// recently used out.
    fn cache_cap_to(c: &mut Self::Cache, bytes: usize);
    /// Drop group `g`'s entries (its leadership ended).
    fn cache_drop_group(c: &mut Self::Cache, g: GroupId);
    /// Drop group `g`'s entries of `unit` (it moved).
    fn cache_drop_unit(c: &mut Self::Cache, g: GroupId, unit: MoveUnit);
    /// Keep group `g`'s entries in step with apply: one event of
    /// `Effects::cache`, in apply order. HOT.
    fn cache_on_event(c: &mut Self::Cache, g: GroupId, ev: <Self as Engine>::CacheEvent);
    /// Counters since the last call, then reset (the stats line).
    fn cache_take_counts(c: &mut Self::Cache) -> CacheCounts;
    /// The leader's step for client read `req` of group `g` whose read
    /// index is applied: answered from the cache, or the query to run (and
    /// first a fill query, `ReadStep::Ask::fill`). `now`: the leader's
    /// clock; `tune`: the engine's config; `reads_wait`: jobs wait for a
    /// disk read slot; `ours`: the routing map gives this vshard to `g`.
    /// HOT.
    // The inputs of one read, passed as they are: a struct would be built
    // per read on the hot path only to be taken apart again.
    #[allow(clippy::too_many_arguments)]
    fn read(state: &State<Self>, c: &mut Self::Cache, g: GroupId, req: Self::Request, now: LogTime, tune: &Tune, reads_wait: bool, ours: impl Fn(VShardId) -> bool) -> ReadStep<Self>;
    /// A query's answer `r`, after what `then` still does with it (fill the
    /// cache, merge the tops the cache knew). HOT.
    fn read_answered(state: &State<Self>, c: &mut Self::Cache, g: GroupId, then: Self::Then, r: Self::Reply) -> Self::Reply;
    /// A query's reads failed or a fill query was dropped: end what `then`
    /// started (a fill).
    fn read_dropped(c: &mut Self::Cache, g: GroupId, then: Self::Then);

    // ----- the load generator's requests --------------------------------
    // The node keeps the generator's clock, window, slots and results.

    /// The source for `cfg`, on node `me` in `dc`.
    fn load_new(cfg: &LoadConfig, me: NodeId, dc: DcId) -> Self::Load;
    /// The vshards led here now (every tick once started): requests go to
    /// their units only. Returns how many can take requests (0: none).
    fn load_serving(l: &mut Self::Load, serving: &[VShardId]) -> usize;
    /// The next request (`None`: nothing to send to).
    fn load_next(l: &mut Self::Load) -> Option<Self::Request>;
    /// The text of `reply`'s error (`None` for a success): admin answers
    /// carry it, and the load generator counts its first word.
    fn reply_error(reply: &Self::Reply) -> Option<String>;
    /// See `State::cold_jobs_due`.
    fn cold_jobs_due(state: &State<Self>, max: usize, now: LogTime, skip: impl Fn(Key) -> bool, cut: impl FnMut(&mut Vec<RunRef>) -> bool) -> ColdJobs;
    /// See `State::warm_floor`.
    fn warm_floor(state: &State<Self>) -> Option<LogIndex>;
    /// See `State::outbox_check`.
    fn outbox_check(state: &State<Self>, cmd: &Self::Cmd) -> Result<(), CoreError>;
    /// Add `entry` of `stream` to the delivery command `run` the leader
    /// proposes; `acked` is the source's recorded mark
    /// (`PeerMsg::Deliveries::acked`). With `None`, start one if the entry
    /// needs nothing from the state (it may follow an in-flight
    /// delivery); with a delivery command, extend it if the entry continues
    /// it within the limits. Otherwise hand the entry back. O(1); only
    /// starting a run allocates.
    #[allow(clippy::result_large_err)] // the entry is handed back by value: boxing would allocate per entry
    fn deliver_cmd(
        stream: StreamKey,
        entry: StreamEntry<<Self as Engine>::Item>,
        acked: StreamSeq,
        run: &mut Option<Self::Cmd>,
    ) -> Result<(), StreamEntry<<Self as Engine>::Item>>;
    /// See `State::moved_units`.
    fn moved_units(state: &State<Self>, bounced: &[StreamEntry<<Self as Engine>::Item>]) -> Vec<plinth_core::peer::MovedUnit>;
    /// See `State::side_begin`.
    fn side_begin(state: &mut State<Self>) -> (plinth_core::LogIndex, LogTime);
    /// See `State::side_next`.
    fn side_next(state: &mut State<Self>, max_bytes: usize) -> Option<Vec<u8>>;
    /// See `State::ram_bytes`.
    fn ram_bytes(state: &State<Self>) -> usize;
    /// See `State::ram_breakdown`.
    fn ram_breakdown(state: &State<Self>) -> Vec<(&'static str, usize)>;
}

/// Conservative wire-byte estimate for a shared [`CoreCmdRef`] (tag + fields),
/// with no encoding or allocation. Engines should include this from
/// [`LeaderEngine::cmd_bytes`].
pub fn core_cmd_bytes(cmd: CoreCmdRef<'_>) -> usize {
    match cmd {
        CoreCmdRef::Slice(_) => 2,
        CoreCmdRef::SetGroupTune(_) => 32,
        CoreCmdRef::Move(m) => match m {
            MoveCmd::Import { object, .. } => 28usize.saturating_add(object.key.len()),
            MoveCmd::ImportDelta { object, .. } => 36usize.saturating_add(object.key.len()),
            MoveCmd::Release { .. } => 22,
            MoveCmd::Freeze { .. }
            | MoveCmd::Activate { .. }
            | MoveCmd::Unfreeze { .. }
            | MoveCmd::DropImport { .. }
            | MoveCmd::FreezeStray { .. } => 20,
        },
        CoreCmdRef::Cursor(c) => match c {
            CursorCmd::Register { name } | CursorCmd::Remove { name } | CursorCmd::Invalidate { name } => 6usize.saturating_add(name.len()),
            CursorCmd::Advance { name, .. } => 14usize.saturating_add(name.len()),
        },
        CoreCmdRef::Requeue(r) => 13usize
            .saturating_add(r.keys.len().saturating_mul(24))
            .saturating_add(r.records.len().saturating_mul(32))
            .saturating_add(r.record_bytes())
            .saturating_add(r.owners.len().saturating_mul(12)),
        CoreCmdRef::ForgetStreams(f) => 5usize.saturating_add(f.groups.len().saturating_mul(10)),
        CoreCmdRef::StreamEpoch(se) => match se {
            StreamEpoch::Start { .. } => 10,
            StreamEpoch::Rebase { .. } => 47,
            StreamEpoch::Raise { .. } => 30,
            StreamEpoch::Retarget { .. } => 18,
            StreamEpoch::Skip { .. } => 46,
            StreamEpoch::Adopt { bases, left, .. } => 18usize
                .saturating_add(bases.len().saturating_mul(28))
                .saturating_add(left.len().saturating_mul(19)),
        },
    }
}

/// Conservative wire-byte estimate for a [`DeliveryAck`] (tag + header +
/// `bounced` entries + `moved` notes), with no encoding or allocation.
pub fn delivery_ack_bytes<I: Item>(ack: &DeliveryAck<I>) -> usize {
    let bounced: usize = ack
        .bounced
        .iter()
        .fold(0usize, |acc, e| acc.saturating_add(24usize.saturating_add(e.item.queue_bytes())));
    53usize
        .saturating_add(bounced)
        .saturating_add(ack.moved.len().saturating_mul(12))
}

/// Conservative wire-byte estimate for an [`IndexMerge`] (tag, merged object,
/// and per-key `replaces`, `freed`, and `carried` lists), with no encoding or
/// allocation.
pub fn index_merge_bytes(merge: &IndexMerge) -> usize {
    let mut bytes = 21usize.saturating_add(merge.merged.key.len());
    for km in &merge.keys {
        bytes = bytes.saturating_add(45);
        for r in &km.replaces {
            let run = match &r.file {
                RunFile::Warm { .. } => 33,
                RunFile::Merged(obj) => 33usize.saturating_add(obj.key.len()),
                RunFile::Carried(c) => 61usize.saturating_add(c.file.key.len()),
            };
            bytes = bytes.saturating_add(run);
        }
        bytes = bytes
            .saturating_add(km.freed.len().saturating_mul(36))
            .saturating_add(km.carried.len().saturating_mul(12));
    }
    bytes
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::cmd::{CarriedFile, CarriedRun, KeyMerge, ObjectRef, PagesFreed, RecordAt};
    use plinth_core::cold::FileId;
    use plinth_core::peer::MovedUnit;
    use plinth_core::{DirEpoch, LeftKey};

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct SizedItem(usize);

    impl Item for SizedItem {
        fn heap_bytes(&self) -> usize {
            self.0
        }
        fn queue_bytes(&self) -> usize {
            self.0
        }
    }

    #[test]
    fn delivery_ack_and_index_merge_bytes_account_for_large_payloads() {
        let stream = StreamKey { src_dc: DcId(1), src_group: GroupId(1), dst_dc: DcId(2), dst_group: GroupId(2) };
        let ack = DeliveryAck {
            stream,
            applied: StreamSeq(64),
            epoch: 1,
            bounced: (1..=64)
                .map(|i| StreamEntry { seq: StreamSeq(i), key: Key::new(0, i), item: SizedItem(64 << 10), unblocks: false })
                .collect(),
            moved: vec![MovedUnit { key: Key::new(0, 1), home: DcId(3) }; 16],
        };
        let ack_bytes = delivery_ack_bytes(&ack);
        assert!(ack_bytes >= 64 * (64 << 10), "bounced payload must be accounted for: {ack_bytes}");

        let merge = IndexMerge {
            merged: ObjectRef { key: "runs/1/00000000000000000010.blk".into(), len: 100, crc: 7 },
            keys: (0..1_024u64)
                .map(|i| KeyMerge {
                    key: Key::new(0, i),
                    replaces: vec![
                        RunRef { file: RunFile::Warm { group: GroupId(1), seg: LogIndex(1) }, offset: 0, len: 10 },
                        RunRef {
                            file: RunFile::Merged(ObjectRef { key: "runs/1/00000000000000000005.blk".into(), len: 50, crc: 3 }),
                            offset: 0,
                            len: 20,
                        },
                        RunRef {
                            file: RunFile::Carried(Box::new(CarriedFile {
                                file: ObjectRef { key: "runs/1/00000000000000000006.blk".into(), len: 60, crc: 4 },
                                record: RecordAt { group: GroupId(1), seg: LogIndex(2), offset: 8, len: 12 },
                            })),
                            offset: 0,
                            len: 30,
                        },
                    ],
                    offset: 0,
                    len: 40,
                    sealed: 0,
                    freed: vec![PagesFreed { file: FileId { group: GroupId(1), gen: LogIndex(5), crc: 3, len: 50 }, bytes: 4096 }],
                    carried: vec![CarriedRun { offset: 0, record: 12 }],
                })
                .collect(),
        };
        let merge_bytes = index_merge_bytes(&merge);
        assert!(merge_bytes >= 1_024 * 250, "IndexMerge keys/runs/freed/carried must be accounted for: {merge_bytes}");

        let adopt = StreamEpoch::Adopt {
            to: GroupId(5),
            bases: vec![(stream, StreamSeq(10)); 100],
            left: vec![LeftKey { key: Key::new(0, 1), dc: DcId(2), epoch: DirEpoch(1) }; 1_000],
        };
        let adopt_bytes = core_cmd_bytes(CoreCmdRef::StreamEpoch(&adopt));
        assert!(adopt_bytes >= 100 * 28 + 1_000 * 19, "Adopt bases/left must be accounted for: {adopt_bytes}");
    }
}
