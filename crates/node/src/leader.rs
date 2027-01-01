//! The leader role of one group: it holds the `State`, loads it, applies the
//! log into it, batches writes, serves reads through ReadIndex, runs the
//! outbox and the leader timers, and writes snapshot, warm and export files.
//!
//! Life cycle: `Loading` (list and restore snapshot files) -> `Replaying`
//! (apply the log up to the first entry of this term) -> `Serving`. Clients
//! get `NotReady` until `Serving`.
//!
//! A follower of a group whose followers apply (`GroupTune::followers`)
//! runs the same type with `follower` set (see `follow`): it loads,
//! applies and writes its own warm segments like a leader, does none of
//! the leader's duties, and serves reads at a read index it asks the
//! leader for.

use crate::ackgate::{AckGate, GatedAck};
use crate::admission::{self, Load};
use crate::batch::{Batcher, Close, Push, COMPANY_US};
use crate::clock::GroupTimes;
use crate::durable::DurableReports;
use crate::env::{Env, HeldAnswers, Raw};
use crate::fds::{Lane, READ_QUEUE_WAIT_MS};
use crate::group::standbys;
use crate::handed::Handed;
use crate::learned::LocateNow;
use crate::files::{self, WriteLane, FeedEvent, FileFeed, ReadDone, ReadFail, Reads, Round, WriteFailed, WriteKind, Written};
use crate::outbox::{self, InAction, Inbound, Outbox};
use crate::sink::{ClientRef, Sink, Waiter};
use crate::stats::{GroupStats, RamReport, Refusal};
use crate::sweep::SegSweep;
use crate::trim::{trim_point, Awaited, Standbys, TrimTracker};
use plinth_core::cmd::{CursorCmd, HeldKey, IndexMerge, KeyMerge, MoveCmd, ObjectRef, RunFile, RunRef, Slice};
use plinth_core::cmd::{Batch, CoreCmd, CoreCmdRef, EntryData, LogCmd, StreamEpoch};
use plinth_core::control::{Admin, FromEngine, GroupStatus, Uploaded};
use crate::{error_reply, NodeEngine};
use plinth_core::engine::{CoreError, Engine, Item, Pace, ReplyClass, StreamEntry, TimerId};
use plinth_core::io::{tag, FileId, Input, IoError, Output};
use plinth_core::limits::{CLIENT_FRAME_MAX, PEER_FRAME_MAX};
use crate::PeerFrame;
use plinth_core::peer::{MovedUnit, PeerMsg};
use plinth_core::{DcId, FastMap, FastSet, GroupId, Key, LogIndex, LogTime, MapEpoch, Mono, MoveUnit, NodeId, SourceEpoch, StreamKey, StreamSeq, VShardId};
use plinth_core::config::{FollowerApply, GroupTune, Tune, Voters};
use plinth_state::gc::DeadAt;
use plinth_state::hooks::{ColdJobs, Due, ReadStep};
use plinth_state::store::UnitStatus;
use plinth_state::{Continuation, Effects, HeldRead, HeldTurns, ImportNeed, MoveEvent, OutboxNext, Prepared, Queried, State};
use plinth_wire::{from_bytes, to_bytes, Wire};
use raft::eraftpb::{Entry, EntryType};
use raft::{ReadState, StateRole, Storage};
use crate::raft_id::{from_raft, to_raft};
use slog::{error, info, warn, Logger};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::RangeInclusive;

pub(crate) mod feed;
mod feed_info;
mod follow;
mod lookups;
mod units;
use crate::unitload::UnitLoads;
use units::{Got, Missing, UnitWaiter};

/// Most bytes of log applied per call; the rest continues on the next wake.
pub(crate) const APPLY_SLICE_BYTES: usize = 8 << 20;
/// Bytes of a log entry beyond its commands' estimate (version byte,
/// batch header).
const ENTRY_HEADER_BYTES: usize = 64;
/// Most encoded bytes one Raft `EntryData::Batch` may take so a single-entry
/// `PeerMsg::Raft` `MsgAppend` stays strictly below `PEER_FRAME_MAX` (8 MiB)
/// after peer framing and protobuf headers.
const RAFT_ENTRY_MAX: usize = PEER_FRAME_MAX - (64 << 10);
/// Most bytes fetched from the log per apply step (`apply_chunk_bytes`).
const APPLY_CHUNK_BYTES: usize = 4 << 20;
/// Time between passes of the engine's optional repairs (`Pace::Pass`):
/// a repair proposed in one pass is applied before the next looks again.
const REPAIR_EVERY_MS: u64 = 1_000;
/// How often the leader asks the state whether a `Slice` is due (the
/// default `slice_ms` is 1 s; `slice_bytes` may make one due sooner).
pub(crate) const SLICE_CHECK_MS: u64 = 100;
/// Wait before retrying a failed fetch (snapshot or import object).
const FETCH_RETRY_MS: u64 = 1_000;
/// When a client may try again a write refused for full disks: the levels
/// change once a second at most.
const DISK_FULL_RETRY_MS: u64 = 1_000;
/// First wait before retrying a failed snapshot write; it doubles per
/// failure in a row up to `SNAPSHOT_RETRY_MAX_MS` (a full disk may last).
const SNAPSHOT_RETRY_MS: u64 = 1_000;
/// Longest wait between snapshot write retries.
const SNAPSHOT_RETRY_MAX_MS: u64 = 60_000;
/// Most repeats of a running `Export`/`Import` step kept to answer together.
const REPEATS_MAX: usize = 64;
/// Vshards listed in `GroupStatus.hot`.
const HOT_VSHARDS_MAX: usize = 8;
/// Most keys in one group reindex job (`FromEngine::IndexRuns`).
const MERGE_JOB_KEYS: usize = 1_024;
/// Most bytes of runs in one: a quarter of a frame, since the answer repeats
/// them with where each went. The rest goes with the next jobs.
const MERGE_JOB_BYTES: usize = CLIENT_FRAME_MAX / 4;
/// Bytes of runs that all groups of an engine hand out in one second: after a
/// long outage each has a full job, and together they are more than the
/// helper's link takes (`SEND_QUEUE_MAX`).
pub(crate) const MERGE_ROOM: usize = 2 * MERGE_JOB_BYTES;
/// A reindex job with no answer for this long is handed out again (its
/// helper went). A key that a job could not build is left out of the jobs for
/// as long.
const MERGE_RETRY_MS: u64 = 600_000;
/// The wait after a reindex job that failed by no key's fault.
const MERGE_PAUSE_MS: u64 = 60_000;
/// Most keys left out of the reindex jobs at a time (`MergeJob::held`).
const MERGE_HELD_MAX: usize = 4 * MERGE_JOB_KEYS;
/// Time between two log lines of a leader about writes refused because a
/// destination's outbox is full: the log is written on the loop.
const CAP_LINE_EVERY_MS: u64 = 10_000;
/// How often the units held for another DC are looked at again for one with
/// no owner known while no new one is held (a learned owner may be evicted).
const LOCATE_LOOK_MS: u64 = 1_000;
/// Most held keys one `Requeue` names; the rest go next time.
const REQUEUE_KEYS_MAX: usize = 1_024;
/// Inbound marks of a source group absent from every map this long are
/// forgotten (`ForgetStreams`).
const FORGET_STREAMS_AFTER_MS: u64 = 7 * 24 * 3_600 * 1_000;
/// How often a leader looks at its source groups for that. There may be as many
/// as the DC has groups, and an engine leads hundreds: each group has a second
/// of its own (`Cadence::due_at`).
const FORGET_STREAMS_EVERY_MS: u64 = 3_600_000;
/// Most bytes of bounced entries one `Ack` carries (leaving wide margin under
/// `BATCH_CLOSE_MAX` and `PEER_FRAME_MAX` for wire framing); the rest goes
/// with the next ack.
const ACK_BOUNCED_BYTES_MAX: usize = 2 << 20;

/// How long a due snapshot waits for this leadership's previous one to be
/// verified in the stores before it is written whole instead. Without the
/// wait, uploads that lag one interval (a busy S3) made every snapshot
/// whole: the full state serialized each interval, and bigger uploads
/// lagging further (item 30, 10 s snapshots: -17 % on the bench).
const SNAPSHOT_VERIFY_WAIT_MS: u64 = 60_000;

/// The wait doubles up to this with each whole snapshot written over an
/// unverified one: while the stores are away a whole state is written ever
/// more rarely, not once a minute.
const SNAPSHOT_VERIFY_WAIT_MAX_MS: u64 = 3_600_000;

/// How long a load waits for an answer of the stores before another voter
/// may lead instead (`crate::handover`). A failed fetch does not wait.
const STORES_LATE_MS: u64 = 60_000;

/// How long the log is kept for a standby, or for another DC's store, that does
/// not get what it lacks while the disk of a voter fills up. Else it is
/// `Tune::cursor_cap_ms`.
const STANDBY_WAIT_SHORT_MS: u64 = 60_000;

/// Longest time a live move's base holds snapshots back (item 38): from
/// the base's start to its delta. Past it snapshots go on and the delta is
/// refused (the move aborts), so a stuck mover cannot stop snapshots.
const PRECOPY_HOLD_MS: u64 = 120_000;

/// How often the leader's status lists the dead block files: the list holds
/// up to an hour of deaths (thousands of keys), and a deleted file stays
/// listed, so a slow cadence loses nothing.
const DEAD_BLOCKS_EVERY_MS: u64 = 30_000;
/// Most dead block files a status names (about 1 MiB), so that it fits in a
/// frame. The rest of a group's list, and the other groups' lists, go with
/// the next statuses.
pub(crate) const DEAD_NAMES_MAX: usize = 1 << 14;
/// Most warm segment indexes a status names across all groups (512 KiB), so
/// `FromEngine::Status` stays well below `CLIENT_FRAME_MAX`; omitted segments
/// remain protected by lowering the group's `warm_floor`.
pub(crate) const KEEP_WARM_MAX: usize = 1 << 16;

/// How often a leader tells which block files the members keep. A dead file
/// is listed for an hour (`gc::DEAD_KEPT_MS`): a member that missed that
/// drops it by this.
const KEPT_BLOCKS_EVERY_MS: u64 = 3_600_000;
/// Most block files an engine tells of in one second (about half a MiB); the
/// rest of a group's list, and the other groups' lists, go in the next ones.
pub(crate) const KEPT_BLOCKS_MAX: usize = 1 << 14;

#[cfg(test)]
thread_local! {
    /// Held units `Leader::locate_dc` looked at.
    pub(crate) static HELD_WALKED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Source groups `Leader::forget_streams` looked at.
    pub(crate) static SOURCES_WALKED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Why a disk read was started; `T`: what a query's answer still does
/// (the engine's `LeaderEngine::Then`).
pub(crate) enum ReadFor<T> {
    /// A write whose `prepare` needed reads, and `next_apply` when `prepare` began.
    Prepare(Waiter, u64),
    /// A query, the disk reads it used so far, and what its answer does
    /// besides the reply.
    Query(ClientRef, Cost, T),
    /// A fill query of the engine's read cache, and what its answer does.
    Fill(T),
    /// An inbound delivery that needs disk reads before proposing.
    Delivery(StreamKey, StreamSeq),
    /// An optional repair of the engine's (`Pace::Pass`).
    Repair,
    /// A timer of the engine's that must fire (`Pace::Tick`).
    Timer(TimerId),
}


/// Disk reads and read rounds a query used so far (the cold-read stats).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Cost {
    /// Disk reads.
    pub reads: u32,
    /// Rounds of reads.
    pub rounds: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Loading,
    Replaying,
    Serving,
}

enum LoadStep {
    /// Listing `snap/<group>` (`token: None` while waiting for the next tick
    /// to retry after `EMFILE`/`ENFILE`).
    Listing { token: Option<u64>, fd_retries: u32 },
    /// A whole state (base) covering at least `needed` is being fetched
    /// from S3.
    Fetching { request: u64, needed: LogIndex },
    /// The fetched base is being renamed to `snap/<group>/<covered>.base`
    /// (`Rename` with this token).
    Keeping { token: u64, path: String, covered: LogIndex },
    /// The chain's files are known but the side part of its last
    /// snapshot is not local: it is being fetched.
    FetchingSide { request: u64, files: Vec<String>, index: LogIndex, chain: Chain },
    /// The fetched side part, at `part`, is being opened (`token: None`
    /// while waiting for the next tick to retry after `EMFILE`/`ENFILE`).
    OpeningSide { token: Option<u64>, part: String, files: Vec<String>, index: LogIndex, chain: Chain, fd_retries: u32 },
    /// Restoring a chain that covers the index.
    Feeding(FileFeed, LogIndex, Chain),
    Retry(Mono),
    Done,
}

/// The base of a live vshard move this leader exported (item 38).
struct Precopy {
    unit: MoveUnit,
    /// The index the base began at: the delta carries what changed after.
    index: LogIndex,
    /// The base file's `(crc, len)` once written: a delta request names
    /// the uploaded base, and only that one is answered.
    file: Option<(u32, u64)>,
    /// When it began (`PRECOPY_HOLD_MS`).
    at: Mono,
}

/// What a read of outbox records on disk is for.
enum SpillFor {
    /// A stream sends its entries from this one on.
    Stream(StreamKey, StreamSeq),
    /// The next `Requeue` puts held entries on streams.
    Held(HeldRead),
}

/// The held entries on their way back from disk: those of one `Requeue`
/// at a time.
enum HeldBack {
    /// None.
    Idle,
    /// Being read, or proposed and not applied yet.
    Out,
    /// Read: `requeue` parses them and resolves owners after `check_restores`.
    Read {
        read: HeldRead,
        reads: Vec<plinth_state::FileRead>,
        data: Vec<Vec<u8>>,
    },
}

/// Where a restored chain came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Chain {
    /// Local snapshot files. The state refuses a chain that does not start
    /// with a whole state or has a gap (a delta alone, a delta missed);
    /// then a base is fetched, or with the whole log here (`needed` 0) the
    /// log is replayed from an empty state.
    Local { needed: LogIndex },
    /// A fetched base alone: the log holds every entry after it.
    Base,
}

enum StageStep {
    Fetching(u64),
    Feeding(FileFeed),
    Retry(Mono),
}

enum AfterStage {
    /// Admin `Import`: propose it once staged.
    Propose(Admin),
    /// The applier needs it to apply a committed `Import`.
    Apply,
}

struct Staging {
    unit: MoveUnit,
    object: ObjectRef,
    then: AfterStage,
    step: StageStep,
    /// Repeats of the same `Import` step that arrived while staging; each
    /// is proposed too (applying an import twice is a no-op).
    also: Vec<Admin>,
}

/// Group-owned tune fields (`Admin::SetFollowers`, `Admin::SetReplicas`)
/// carried by an in-flight batch.
#[derive(Clone, Copy, Default)]
struct OwnTune {
    followers: Option<FollowerApply>,
    replicas: Option<u8>,
}

impl OwnTune {
    fn is_empty(self) -> bool {
        self.followers.is_none() && self.replicas.is_none()
    }

    fn observe(&mut self, waiter: &Waiter) {
        match waiter {
            Waiter::Admin(Admin::SetFollowers { mode, .. }) => self.followers = Some(*mode),
            Waiter::Admin(Admin::SetReplicas { count, .. }) => self.replicas = Some(*count),
            _ => {}
        }
    }

    fn of(waiters: &[Waiter]) -> Self {
        let mut own = Self::default();
        for w in waiters {
            own.observe(w);
        }
        own
    }

    fn apply_to(self, tune: &mut GroupTune) {
        if let Some(f) = self.followers {
            tune.followers = f;
        }
        if let Some(r) = self.replicas {
            tune.replicas = r;
        }
    }
}

struct Pending<C> {
    term: u64,
    waiters: Vec<Waiter>,
    /// When it was proposed.
    at: Mono,
    /// When Raft handed it out as committed (stats only).
    committed: Option<Mono>,
    bytes: usize,
    /// The proposed batch, applied as is once its entry commits in `term`
    /// (same index and term: the same entry), so the leader never decodes
    /// its own batches.
    batch: Option<Batch<C>>,
}

/// Our proposed entries not applied yet, by log index, oldest first. A
/// leader proposes at increasing indexes in its term and applies without
/// gaps, so the entry an apply looks for, if ours, is the oldest one.
struct Proposed<T> {
    queue: VecDeque<(u64, T)>,
}

impl<T> Proposed<T> {
    fn new() -> Self {
        Self { queue: VecDeque::new() }
    }

    /// Add the entry proposed at `index` (above every index held).
    fn push(&mut self, index: u64, item: T) {
        debug_assert!(self.queue.back().is_none_or(|(i, _)| *i < index), "proposals at increasing indexes");
        self.queue.push_back((index, item));
    }

    /// Ours at `index`, the next index to apply.
    fn get_mut(&mut self, index: u64) -> Option<&mut T> {
        self.queue.front_mut().filter(|(i, _)| *i == index).map(|(_, t)| t)
    }

    /// Take ours at `index`, the index just applied.
    fn remove(&mut self, index: u64) -> Option<T> {
        if self.queue.front().is_some_and(|(i, _)| *i == index) {
            self.queue.pop_front().map(|(_, t)| t)
        } else {
            None
        }
    }

    /// True if none is held: every entry we proposed has applied.
    fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    /// The oldest one.
    fn oldest(&self) -> Option<&T> {
        self.queue.front().map(|(_, t)| t)
    }

    /// The index of the oldest one.
    fn oldest_index(&self) -> Option<u64> {
        self.queue.front().map(|(i, _)| *i)
    }

    /// Take all, oldest first.
    fn drain(&mut self) -> impl Iterator<Item = T> + '_ {
        self.queue.drain(..).map(|(_, t)| t)
    }
}

impl<C> Proposed<Pending<C>> {
    /// Raft handed out entries up to `index` as committed at `now`: stamp
    /// ours. Commits come in index order, so the stamped ones are a prefix
    /// and only new ones are visited.
    fn committed(&mut self, index: u64, now: Mono) {
        let from = self.queue.partition_point(|(_, p)| p.committed.is_some());
        for (i, p) in self.queue.range_mut(from..) {
            if *i > index {
                break;
            }
            p.committed = Some(now);
        }
    }
}

/// What waits for a read index.
enum Asked<E: NodeEngine> {
    /// A read, served from the state then.
    Read(E::Request),
    /// A write's answer taken from the state, without the log.
    Answered(E::Reply),
}

/// Another engine's question, which only the group's leader of now may
/// answer: under its lease, or once a round confirmed that it still leads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Ask {
    from: NodeId,
    what: Question,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Question {
    /// `PeerMsg::ReadAsk`, by its `ctx`.
    ReadIndex(u64),
    /// `PeerMsg::MemberAsk`, by its `ctx`.
    Member(u64),
    /// `PeerMsg::DrainQuery` of group `asker`, by its `ctx`.
    Drained { unit: MoveUnit, asker: GroupId, ctx: u64 },
}

/// `R`: what waits (`Asked`).
struct RoundWait<R> {
    reqs: Vec<(ClientRef, R)>,
    /// Asks the round answers.
    asks: Vec<Ask>,
    at: Mono,
}

/// Reads waiting for ReadIndex rounds. Reads queued in a turn
/// share the round the group starts at the end of the turn (`start_round`);
/// several rounds may be out at once.
struct ReadQueue<R> {
    queued: Vec<(ClientRef, R)>,
    /// Rounds out, oldest first, with their contexts and the configuration
    /// epoch at which each may renew the read lease (`None` if not eligible).
    /// raft answers them in order, and its answer to one covers every older
    /// one.
    rounds: VecDeque<(u64, RoundWait<R>, Option<u64>)>,
    /// Reads in `rounds`.
    in_rounds: usize,
    /// Reads waiting for their read index to be applied, in index order,
    /// with when the index was known: rounds end in order, lease reads take
    /// the commit index (which never goes back), and a round that ends
    /// behind a lease read waits for that read's higher index (`end_round`),
    /// so `run_reads` takes ready ones from the front (O(ready) per apply).
    waiting: VecDeque<(u64, Mono, ClientRef, R)>,
}

impl<R> ReadQueue<R> {
    fn new() -> Self {
        Self { queued: Vec::new(), rounds: VecDeque::new(), in_rounds: 0, waiting: VecDeque::new() }
    }

    fn len(&self) -> usize {
        self.queued.len() + self.waiting.len() + self.in_rounds
    }

    /// A round with context `ctx` went out.
    fn push_round(&mut self, ctx: u64, round: RoundWait<R>) {
        self.push_round_for_lease(ctx, round, None);
    }

    /// A leader round with context `ctx` went out; `lease_epoch` is the
    /// configuration epoch at send time if it may renew the read lease.
    fn push_round_for_lease(&mut self, ctx: u64, round: RoundWait<R>, lease_epoch: Option<u64>) {
        self.in_rounds += round.reqs.len();
        self.rounds.push_back((ctx, round, lease_epoch));
    }

    /// raft (or the leader, for a follower's ask) confirmed the round with
    /// context `ctx` at read index `index` at `now`: its reads and those of
    /// every older round wait for `index` (it was confirmed after they
    /// arrived, and is at least their own index; raft may drop a round
    /// silently). The followers' asks of those rounds go to `asks`. Returns
    /// when that round was sent; nothing if it is not out (it expired).
    fn end_round(&mut self, ctx: u64, index: u64, now: Mono, asks: &mut Vec<Ask>) -> Option<Mono> {
        self.end_round_with_epoch(ctx, index, now, asks).map(|(at, _)| at)
    }

    /// As [`Self::end_round`], also returning the confirmed round's lease epoch.
    fn end_round_with_epoch(&mut self, ctx: u64, index: u64, now: Mono, asks: &mut Vec<Ask>) -> Option<(Mono, Option<u64>)> {
        let pos = self.rounds.iter().position(|(c, _, _)| *c == ctx)?;
        // A lease read queued meanwhile may wait for a higher index: wait
        // for it too (a higher index only adds), keeping the index order.
        let index = index.max(self.waiting.back().map_or(0, |(i, _, _, _)| *i));
        let mut at = None;
        let mut lease_epoch = None;
        for (_, r, epoch) in self.rounds.drain(..=pos) {
            self.in_rounds -= r.reqs.len();
            at = Some(r.at);
            lease_epoch = epoch;
            asks.extend(r.asks);
            for (c, req) in r.reqs {
                self.waiting.push_back((index, now, c, req));
            }
        }
        at.map(|at| (at, lease_epoch))
    }

    /// Take the round with context `ctx` out, unanswered.
    fn take_round(&mut self, ctx: u64) -> Option<RoundWait<R>> {
        let pos = self.rounds.iter().position(|(c, _, _)| *c == ctx)?;
        let (_, r, _) = self.rounds.remove(pos)?;
        self.in_rounds -= r.reqs.len();
        Some(r)
    }

    /// Take out the reads that waited at least `limit_ns` before `now` for
    /// their index to be applied.
    fn expire_waiting(&mut self, now: Mono, limit_ns: u64, out: &mut Vec<ClientRef>) {
        self.waiting.retain(|(_, at, c, _)| {
            let keep = now.since(*at) < limit_ns;
            if !keep {
                out.push(*c);
            }
            keep
        });
    }

    /// Take the oldest round if it was sent at least `limit_ns` before `now`.
    fn expire_oldest(&mut self, now: Mono, limit_ns: u64) -> Option<RoundWait<R>> {
        if !self.rounds.front().is_some_and(|(_, r, _)| now.since(r.at) >= limit_ns) {
            return None;
        }
        let (_, r, _) = self.rounds.pop_front()?;
        self.in_rounds -= r.reqs.len();
        Some(r)
    }

    /// Every read, and the followers' asks of the rounds out.
    fn drain_all(&mut self, asks: &mut Vec<Ask>) -> Vec<ClientRef> {
        let mut all: Vec<ClientRef> = self.queued.drain(..).map(|(c, _)| c).collect();
        all.extend(self.waiting.drain(..).map(|(_, _, c, _)| c));
        for (_, r, _) in self.rounds.drain(..) {
            all.extend(r.reqs.into_iter().map(|(c, _)| c));
            asks.extend(r.asks);
        }
        self.in_rounds = 0;
        all
    }
}

/// Bytes fetched from the log per apply step: the chunk being applied and
/// the one read ahead fit into the log's RAM budget together.
fn apply_chunk_bytes(tune: &Tune) -> usize {
    (tune.log_ram_bytes / 2).clamp(1, APPLY_CHUNK_BYTES)
}

/// A chunk of the log read from disk while the one before it is applied.
struct Ahead {
    request: u64,
    /// Index of its first entry.
    from: u64,
    /// Empty until the read is done.
    entries: Vec<Entry>,
}

/// When a new leader began to load, had its state, and had replayed the log
/// (`serve` logs it).
struct StartTimes {
    began: Mono,
    loaded: Mono,
    replayed: Mono,
    /// Log chunks read from disk for the replay.
    reads: u32,
    /// The time of the newest batch then, before any of this leader's own.
    had: Option<LogTime>,
}

/// The leader role of one group.
pub(crate) struct Leader<E: NodeEngine> {
    group: GroupId,
    term: u64,
    log: Logger,
    state: State<E>,
    phase: Phase,
    /// Too few voters have room on their disk (`set_disk_full`).
    disk_full: bool,
    /// Peer frames ignored because the leader was not serving (trace counter).
    unserved_frames: u64,
    /// First index of this term; serving starts once it is applied.
    ready_at: u64,
    load: LoadStep,
    /// When the load no longer waits for the stores alone (`None`: it asked
    /// them for nothing yet).
    stores_late_at: Option<Mono>,
    /// `Leader::refused_chain`.
    refused_chain: LogIndex,
    /// How the way to serving went, for the log.
    start: StartTimes,
    next_apply: u64,
    /// Committed entries from raft's Readies, applied from here.
    handed: Handed,
    apply_read: Option<u64>,
    /// The log read after that one (`read_ahead`).
    ahead: Option<Ahead>,
    /// What is left of the chunk being applied, from the entry that waits
    /// (`apply_chunk`).
    chunk_rest: VecDeque<Entry>,
    /// A slice of the snapshot being loaded that came when enough was taken
    /// in for one turn (`IoSink::catch_up_left`): its read's token and bytes.
    load_rest: Option<(u64, Vec<u8>)>,
    staging: Option<Staging>,
    map: Option<(MapEpoch, Vec<VShardId>)>,
    batcher: Batcher<E>,
    pending: Proposed<Pending<E::Cmd>>,
    /// At the last tick the oldest of `pending` had waited for the other
    /// voters past the admission budget (`tell_gate`).
    quorum_late: bool,
    unapplied_bytes: usize,
    /// Reads of queries and cache fills.
    prepares: Reads<ReadFor<E::Then>, Continuation<E>>,
    /// Reads of write prepares and inbound deliveries: their own lane,
    /// served before queries, so a burst of reads does not stall
    /// writes or make delivery sources time out.
    writes: Reads<ReadFor<E::Then>, Continuation<E>>,
    /// Reads of outbox records on disk.
    spill_reads: Reads<SpillFor, ()>,
    /// The held entries on their way back from disk.
    held_back: HeldBack,
    /// Whose are read next.
    held_turns: HeldTurns,
    /// Feed reads and segment lookups (`CoreRequest::ReadFeed`).
    feed: feed::FeedServe,
    reads: ReadQueue<Asked<E>>,
    /// Read lease: until this time no other leader can have been
    /// elected, so reads are answered without a ReadIndex round. `Mono(0)`
    /// before the first round.
    lease_until: Mono,
    /// Length of a lease (`group::lease_ns`); `None`: leases are off.
    lease_ns: Option<u64>,
    /// A read arrived since the last renewal round: keep the lease.
    lease_wanted: bool,
    /// Bumped whenever a configuration change is proposed or applied so
    /// pre-change leases and in-flight ReadIndex rounds cannot survive it.
    conf_epoch: u64,
    /// True while the applied Raft configuration is joint.
    conf_joint: bool,
    outbox: Outbox<<E as Engine>::Item>,
    inbound: Inbound<<E as Engine>::Item>,
    /// Spare buffer for the actions of inbound deliveries, so a frame or an
    /// applied batch allocates none; empty between uses.
    in_acts: Vec<InAction<State<E>>>,
    /// Gated (`gate`): acknowledgements of inbound streams wait until a
    /// quorum holds what they acknowledge on disk.
    acks: Option<AckGate>,
    /// Spare buffer of the acknowledgements `acks` lets go; empty between uses.
    acks_due: Vec<GatedAck>,
    /// Source units whose old group answered `Drained`: the
    /// next `Requeue` sends their held entries on.
    drained: Vec<MoveUnit>,
    /// `DrainQuery`s sent and not answered yet: `(unit, group, node)`. Still
    /// unanswered at the next round, the node is likely not the group's
    /// leader: the target moves on (`Routing::rotate_from`).
    drain_asked: Vec<(MoveUnit, GroupId, NodeId)>,
    /// Current `DrainQuery` context per held source unit: `(from_group, ctx)`.
    /// Allocated once per import/hold and cleared whenever the hold ends or
    /// changes so a late `PeerMsg::Drained` from an earlier move is ignored.
    drain_ctx: FastMap<MoveUnit, (GroupId, u64)>,
    /// When the log may say again that a destination's outbox is full.
    next_cap_line: Mono,
    /// `locate`'s buffer of vshards to ask about, kept between calls.
    locate_wanted: Vec<VShardId>,
    /// DCs whose held units all had an owner when they were looked at last:
    /// when, and `State::new_held` then.
    located: BTreeMap<DcId, (Mono, u64)>,
    /// A map or a unit changed: look for held keys to requeue at the next
    /// tick, not only at the once-a-second one.
    requeue_now: bool,
    /// Source groups this group keeps inbound marks for that no map lists,
    /// and since when (`ForgetStreams` after `FORGET_STREAMS_AFTER_MS`).
    absent: FastMap<(DcId, GroupId), Mono>,
    /// When it next looks for some (`forget_streams`).
    absent_look: Cadence,
    /// Spare `Effects` for applying batches: its lists keep their buffers
    /// from batch to batch (`clear_effects`); empty between uses.
    fx: Effects<E>,
    writer: files::Writer,
    /// Periodic sync: the syncfs calls issued when each writer lane's job
    /// began waiting for one, appends then files (`writer_syncfs`).
    syncfs_after: [Option<u64>; 2],
    /// How far this term's followers hold their logs on disk
    /// (`on_durable`).
    durable: DurableReports,
    /// Gated (`gate`): admin steps applied whose "done" waits until their
    /// entries are durable (`answer_admin`).
    held: Option<HeldAnswers>,
    /// Source cleanup waits for every voter. Never block ordinary
    /// quorum answers behind a slow or disconnected voter.
    kept_wait: VecDeque<(u64, Admin)>,
    /// Repeats of the running `Export` step, answered with its result.
    export_also: Vec<Admin>,
    /// The base of a live vshard move exported in this leadership (item
    /// 38): its delta is exported against it, and while it is open no
    /// snapshot starts (`snapshot_held`).
    precopy: Option<Precopy>,
    trim: TrimTracker,
    standbys: Standbys,
    /// The store of the standbys' DC.
    backup: Awaited,
    last_snapshot_at: Mono,
    /// After a failed snapshot write: when to try again, and the wait used
    /// (doubled on the next failure, cleared by a written snapshot).
    snapshot_retry: Option<(Mono, u64)>,
    /// The log index the next snapshot must cover, taken as soon as it
    /// may start, not at the interval (`snapshot_soon`).
    snapshot_past: Option<u64>,
    last_snapshot_index: LogIndex,
    /// When this leadership wrote its last snapshot (`None`: none yet; the
    /// last one is a restored file). Until it is verified in the stores
    /// the next one waits for it (`snapshot_wait_ms`).
    own_snapshot_at: Option<Mono>,
    /// How long it waits: `SNAPSHOT_VERIFY_WAIT_MS`, and longer while the
    /// stores verify none.
    snapshot_wait_ms: u64,
    /// `GroupStatus::snap_whole`.
    whole_snapshot: Option<LogIndex>,
    /// The engine's timers being fired (resolving or proposed): one step
    /// per timer at a time.
    timers: FastSet<TimerId>,
    /// Timer steps the engine prepared for this leader (tests).
    #[cfg(any(test, feature = "testkit"))]
    timer_steps: usize,
    /// Optional repairs waiting for disk reads (`Pace::Pass`): a new pass
    /// starts only when none is left.
    repairs: usize,
    /// When the next repair pass may run.
    next_repair: Mono,
    /// A `Slice` is proposed and not applied yet (one at a time).
    slice_inflight: bool,
    /// When the slice timer next asks `due_slice`.
    next_slice_check: Mono,
    /// When a slice begins the next pass (`Tune::slice_ms` after the last one
    /// did; at once on a new leader).
    next_slice_pass: Mono,
    /// A snapshot is due: slices close the segment, and the snapshot
    /// begins in the apply turn of the closing slice.
    snapshot_wanted: bool,
    /// The wanted snapshot is written whole (every key, from index 0): its
    /// predecessor is not known to be in the stores (`maybe_snapshot`).
    snapshot_whole: bool,
    invalidating: BTreeSet<String>,
    /// The group's index merge job handed to the helper.
    merges: MergeJob,
    /// When a status next lists the dead block files (`gc_status`).
    dead_blocks: Cadence,
    /// The last file listed, while the rest of the list is still to go.
    dead_listed: Option<DeadAt>,
    /// When the next list of the block files to keep begins (`kept_blocks`).
    kept_blocks: Cadence,
    /// The `below` and the last file of a list that goes on.
    kept_listed: Option<(LogIndex, plinth_core::cold::FileId)>,
    /// The stale-segment sweep run once before serving.
    sweep: Option<SegSweep>,
    /// First indexes of the closed local segments the sweep announces
    /// again: from the log's first index up to the snapshot restored from
    /// local files (`sweep` module).
    announce: Option<RangeInclusive<LogIndex>>,
    /// Rescued: the last entry the old group's last copy knew as committed
    /// (`TakeOver::committed`; 0: not known).
    pub old_commit: u64,
    /// While the streams are still the old group's: the last sequence of
    /// each after `old_commit`, or after the snapshot if that is later. What
    /// the replay adds may never have been committed (`adopt_streams`).
    shared: FastMap<StreamKey, StreamSeq>,
    /// The term whose source epoch to start in front
    /// of the first batch raft takes from this leader, so it comes before
    /// every entry this leader sequences (`StreamEpoch::Start`).
    epoch_due: Option<u64>,
    /// The term of this leader's source epoch (else
    /// 0). Until its `StreamEpoch::Start` applies, the state
    /// is still in an older epoch, and an ack of that epoch would apply
    /// after the start and be ignored (see [`Self::source_epoch`]).
    epoch_start: u64,
    /// `Routing::restored_gen` when this leader last looked for streams
    /// with a restored group (`retargets`).
    restored_seen: u64,
    /// This leader looked for vshards its group lost to others before it
    /// was restored (`freeze_strays`).
    strays_seen: bool,
    /// Those it found last (`GroupStatus::strays`).
    strays: Vec<VShardId>,
    /// The map still gives a vshard served here to a group this one was
    /// restored from, or is not known yet (`unsettled`).
    map_behind: bool,
    /// One of the strays is not frozen yet.
    stray_served: bool,
    /// Units asked after by `Admin::Kept` and not stored yet, each at its
    /// epoch with the log index a stored snapshot must cover: one per move
    /// that waits for its end.
    kept_past: BTreeMap<(MoveUnit, u64), u64>,
    /// Restored groups whose `StreamEpoch::Retarget` this leader proposed
    /// and that the state still names, with the group each was restored
    /// as. Until it applies, new entries for either group are held (their
    /// group is not filled in), so none reaches a stream of either name
    /// before the retarget renames the old one.
    retargeting: Vec<(GroupId, GroupId)>,
    /// Counters since the last `take_stats` (batches, refusals).
    stats: GroupStats,
    /// Close an idle client's batch before this input's Raft step. Other
    /// frames already in the same read can join without a timer.
    close_on_step: bool,
    /// Reads of units out of RAM (`Unit::EVICT`).
    loads: UnitLoads,
    /// Keys of the step being checked (reused, no allocation per step).
    touch_buf: Vec<plinth_state::store::BKey>,
    /// Units of a move out of RAM (reused).
    move_buf: Vec<(plinth_state::store::BKey, plinth_state::cache::SpanRead)>,
    /// Apply waits for these units to be read back...
    apply_wait: Option<units::Pinned>,
    /// ...up to this index (the last `apply` limit): it goes on as soon as
    /// they are in (pinned meanwhile).
    apply_limit: u64,
    /// Apply waits for every unit of this vshard to be in RAM (a release).
    apply_wait_vshard: Option<VShardId>,
    /// A move's step (an export, `Kept`) that waits for every unit it needs to
    /// be in RAM.
    units_wait: Option<Admin>,
    /// Requests and steps waiting for a unit to be read back.
    unit_waiters: Vec<(units::Pinned, UnitWaiter<E>)>,
    /// Leader jobs (timers, repairs, cold jobs) waiting for a unit.
    job_waits: Vec<(units::Pinned, units::Job)>,
    /// When the last `FromEngine::DrainKeys` went (one at a time; sent
    /// again once unanswered for `DRAIN_ASK_RETRY_MS`), or its empty
    /// answer came.
    drain_ask: Option<Mono>,
    /// Keys of draining files the helper found out of RAM
    /// (`ToEngine::DrainKeys`): read back before the next reindex jobs.
    drain_found: Vec<plinth_state::store::BKey>,
    /// The last key of the last full answer: the next ask goes on after it.
    drain_after: Option<Key>,
    /// Delivery streams whose next entry waits for a unit.
    unit_streams: Vec<(StreamKey, plinth_state::store::BKey)>,
    /// The newest base the helper merged whose sidecar is not read yet
    /// (told while loading, or while another sidecar was read).
    base_next: Option<LogIndex>,
    /// A base's sidecar read while a snapshot was being written: adopted
    /// on a tick once it is not (`Units::adopt_base`).
    base_wait: Option<(LogIndex, Vec<u8>)>,
    /// A RAM cache's restore: the snapshot files fed, newest first, and
    /// how many the state was told of (`State::restore_open`).
    restore_files: Vec<plinth_state::cache::SnapFileId>,
    restore_opened: usize,
    /// Leader: asks for the next round.
    asks: Vec<Ask>,
    /// Leader: the follower setting and quorum-durable index the voters
    /// were last told (`PeerMsg::Follow`), and when.
    follow_sent: Option<(FollowerApply, u64, Mono)>,
    /// Leader: the commit index after the last step in which someone kept a
    /// copy (0: nobody did). A follower may have served every entry up to
    /// it, also those this leader has not applied, for its own disk may be
    /// the slowest.
    shown: u64,
    /// Leader: group-owned settings (`Admin::SetFollowers`,
    /// `Admin::SetReplicas`) buffered in `batcher` (not yet proposed).
    batch_own: OwnTune,
    /// Leader: group-owned settings (`Admin::SetFollowers`,
    /// `Admin::SetReplicas`) in `pending`, by log index (oldest first).
    pending_own: VecDeque<(u64, OwnTune)>,
    /// Follower role, and its own state (`follow`).
    follow: Option<Box<follow::Follow>>,
}

impl<E: NodeEngine> Leader<E> {
    /// A new leader for `term`. `ready_at` is the index of the first entry
    /// of the term. Starts listing snapshot files.
    pub fn new(group: GroupId, term: u64, ready_at: u64, env: &Env<'_, E>, log: Logger, sink: &mut Sink<E>) -> Self {
        let tune = &env.cfg.tune;
        let token = sink.token(tag::SNAPSHOT, group);
        sink.out.push(Output::List { token, path: files::snap_dir(group) });
        Self {
            group,
            term,
            log,
            state: State::new(group, env.cfg.dc, tune),
            phase: Phase::Loading,
            start: StartTimes { began: sink.now, loaded: sink.now, replayed: sink.now, reads: 0, had: None },
            disk_full: false,
            unserved_frames: 0,
            ready_at,
            load: LoadStep::Listing { token: Some(token.seq), fd_retries: 0 },
            stores_late_at: None,
            refused_chain: LogIndex(0),
            next_apply: 1,
            handed: Handed::default(),
            apply_read: None,
            ahead: None,
            chunk_rest: VecDeque::new(),
            load_rest: None,
            staging: None,
            map: None,
            batcher: Batcher::new(tune.batch_close_bytes, LogTime(0)),
            pending: Proposed::new(),
            quorum_late: false,
            unapplied_bytes: 0,
            prepares: Reads::new(group, Lane::Prepares),
            writes: Reads::new(group, Lane::Writes),
            spill_reads: Reads::new(group, Lane::Spill),
            held_back: HeldBack::Idle,
            held_turns: HeldTurns::default(),
            feed: feed::FeedServe::new(group),
            reads: ReadQueue::new(),
            lease_until: Mono(0),
            lease_ns: crate::group::lease_ns(tune),
            lease_wanted: false,
            conf_epoch: 0,
            conf_joint: false,
            outbox: Outbox::new(),
            inbound: Inbound::new(),
            in_acts: Vec::new(),
            acks: None,
            acks_due: Vec::new(),
            drained: Vec::new(),
            drain_asked: Vec::new(),
            drain_ctx: FastMap::default(),
            next_cap_line: Mono(0),
            locate_wanted: Vec::new(),
            located: BTreeMap::new(),
            requeue_now: true,
            absent: FastMap::default(),
            absent_look: Cadence::default(),
            fx: Effects::default(),
            writer: files::Writer::with_sync(group, !env.cfg.sync_on_commit),
            syncfs_after: [None, None],
            durable: DurableReports::default(),
            held: None,
            kept_wait: VecDeque::new(),
            export_also: Vec::new(),
            precopy: None,
            trim: TrimTracker::new(),
            standbys: Standbys::default(),
            backup: Awaited::default(),
            last_snapshot_at: sink.now,
            snapshot_retry: None,
            snapshot_past: None,
            last_snapshot_index: LogIndex(0),
            own_snapshot_at: None,
            snapshot_wait_ms: SNAPSHOT_VERIFY_WAIT_MS,
            whole_snapshot: None,
            timers: FastSet::default(),
            #[cfg(any(test, feature = "testkit"))]
            timer_steps: 0,
            repairs: 0,
            next_repair: sink.now,
            slice_inflight: false,
            next_slice_check: sink.now,
            next_slice_pass: sink.now,
            snapshot_wanted: false,
            snapshot_whole: true,
            invalidating: BTreeSet::new(),
            merges: MergeJob::default(),
            dead_blocks: Cadence::default(),
            dead_listed: None,
            kept_blocks: Cadence::default(),
            kept_listed: None,
            sweep: None,
            announce: None,
            old_commit: 0,
            shared: FastMap::default(),
            epoch_due: None,
            epoch_start: 0,
            restored_seen: 0,
            strays_seen: false,
            strays: Vec::new(),
            map_behind: false,
            stray_served: false,
            kept_past: BTreeMap::new(),
            retargeting: Vec::new(),
            stats: GroupStats::default(),
            close_on_step: false,
            loads: UnitLoads::new(group),
            touch_buf: Vec::new(),
            move_buf: Vec::new(),
            apply_wait: None,
            apply_limit: 0,
            apply_wait_vshard: None,
            units_wait: None,
            unit_waiters: Vec::new(),
            job_waits: Vec::new(),
            drain_ask: None,
            drain_found: Vec::new(),
            drain_after: None,
            unit_streams: Vec::new(),
            base_next: None,
            base_wait: None,
            restore_files: Vec::new(),
            restore_opened: 0,
            asks: Vec::new(),
            follow_sent: None,
            shown: 0,
            batch_own: OwnTune::default(),
            pending_own: VecDeque::new(),
            follow: None,
        }
    }

    /// A voter syncs its log now and then, so an entry may be committed and
    /// on the disks of too few: from now on nothing that relies on an entry
    /// leaves before a quorum holds it on disk. What left until now was on
    /// a quorum's disks once it was committed.
    pub fn gate(&mut self) {
        let state = &self.state;
        self.outbox.gate(|stream| (state.outbox_last(stream), state.outbox_acked(stream)));
        self.acks = Some(AckGate::default());
        self.held = Some(HeldAnswers::default());
        self.writer.wait_for_quorum();
    }

    /// Gated from the first entry on, which starts a source epoch.
    pub fn start_gated(&mut self) {
        self.gate();
        self.start_source_epoch();
    }

    /// The term identifies the log that numbered deliveries, even with
    /// synchronous writes. A rescue can then recognize that log at a peer.
    pub fn start_source_epoch(&mut self) {
        self.epoch_due = Some(self.term);
        self.epoch_start = self.term;
    }

    pub fn is_gated(&self) -> bool {
        self.held.is_some()
    }

    /// Counters since the last call, then reset.
    pub fn take_stats(&mut self) -> GroupStats {
        let mut s = std::mem::take(&mut self.stats);
        s.leader = self.follow.is_none();
        s.reindex_in_flight = u64::from(self.merges.sent.is_some());
        s.reindex_keys = self.merges.keys as u64;
        s
    }

    /// The term this leadership belongs to.
    pub fn term(&self) -> u64 {
        self.term
    }

    /// True until the state is loaded and caught up.
    pub fn loading(&self) -> bool {
        self.phase != Phase::Serving
    }

    /// Replaying its log again, as after a restart, or (`false`) serving
    /// again with what it held: tests of what waits for `Phase::Serving`.
    #[cfg(test)]
    pub(crate) fn debug_replaying(&mut self, on: bool) {
        self.phase = if on { Phase::Replaying } else { Phase::Serving };
    }

    /// Applied index of the state.
    pub fn applied(&self) -> LogIndex {
        if self.phase == Phase::Loading {
            LogIndex(0)
        } else {
            LogIndex(self.next_apply - 1)
        }
    }

    /// Next index the state will apply (trims must not pass it).
    pub fn next_apply(&self) -> u64 {
        if self.phase == Phase::Loading {
            0
        } else {
            self.next_apply
        }
    }

    /// Commands applied since the last call and the hottest vshards
    /// (`GroupStatus.load` / `.hot`); resets the counts.
    pub fn take_load(&mut self) -> (u32, Vec<(VShardId, u32)>) {
        self.state.take_load(HOT_VSHARDS_MAX)
    }

    /// Warm segments holding undelivered outbox entries (`GroupStatus.keep_warm`).
    pub fn keep_warm(&self) -> Vec<LogIndex> {
        self.state.keep_warm()
    }

    /// The GC parts of a status (`GroupStatus.warm_floor`, `.dead_blocks`):
    /// the floor every time; the full list of dead block files (up to an
    /// hour of deaths, thousands of keys) once per `DEAD_BLOCKS_EVERY_MS`,
    /// `None` (not sent) between. `room`: how many files this status may
    /// still name; the rest of the list goes with the next ones.
    pub fn gc_status(&mut self, now: Mono, wall_ms: u64, room: &mut usize, warm_room: &mut usize, st: &mut GroupStatus) {
        let mut keep = self.keep_warm();
        let omitted = (keep.len() > *warm_room).then(|| keep.split_off(*warm_room).into_iter().min()).flatten();
        *warm_room -= keep.len();
        st.keep_warm = keep;
        st.warm_floor = self.state.warm_floor().into_iter().chain(omitted).min();
        let goes_on = self.dead_listed.is_some();
        if *room == 0 || !(goes_on || self.dead_blocks.due(now, DEAD_BLOCKS_EVERY_MS)) {
            return;
        }
        let (files, last) = self.state.block_files_dead(self.batcher.stamp(wall_ms), self.dead_listed, *room);
        *room -= files.len();
        self.dead_listed = last;
        (st.dead_blocks, st.dead_goes_on) = (Some(files), goes_on);
    }

    /// The next part of the list of the block files the members keep
    /// (`FromEngine::KeptBlocks`), if one is due: as this leader begins to
    /// serve, then every `KEPT_BLOCKS_EVERY_MS`. `room`: how many files may
    /// still be told of now.
    pub fn kept_blocks(&mut self, now: Mono, wall_ms: u64, room: &mut usize) -> Option<FromEngine> {
        let goes_on = self.kept_listed.is_some();
        if *room == 0 || self.phase != Phase::Serving || !(goes_on || self.kept_blocks.due(now, KEPT_BLOCKS_EVERY_MS)) {
            return None;
        }
        let begins = (self.merges.gen.unwrap_or(self.applied()), None);
        let (below, after) = self.kept_listed.map_or(begins, |(below, last)| (below, Some(last)));
        let files = self.state.block_files_kept(self.batcher.stamp(wall_ms), after, *room);
        let more = files.len() == *room;
        *room -= files.len();
        self.kept_listed = files.last().filter(|_| more).map(|last| (below, *last));
        Some(FromEngine::KeptBlocks { group: self.group, below, after, files, more })
    }

    /// Align the groups' passes on the same tick (tests).
    #[cfg(test)]
    pub fn slice_at(&mut self, now: Mono) {
        self.next_slice_check = now;
        self.next_slice_pass = now;
    }

    /// List the dead block files with the next status (tests).
    #[cfg(test)]
    pub fn list_dead_soon(&mut self) {
        self.dead_blocks = Cadence::default();
        self.kept_blocks = Cadence::default();
    }

    /// Approximate RAM of the leader: every part `ram_parts` reports (
    /// batches, outbox, inbound, read queue and file writes were left out,
    /// so the memory level missed them).
    pub fn ram_bytes(&self) -> usize {
        self.state.ram_bytes()
            + self.state.sh.units.cache_ram()
            + self.batcher.bytes()
            + self.unapplied_bytes
            + self.outbox.ram_bytes()
            + self.inbound.ram_bytes()
            + self.reads.len() * std::mem::size_of::<(ClientRef, E::Request)>()
            + self.writer.queued_bytes()
            + self.prepares.ram_bytes()
            + self.writes.ram_bytes()
            + self.spill_ram()
            + self.feed_ram()
            + self.handed.bytes()
    }

    /// RAM by part, for the periodic report.
    pub fn ram_parts(&self, r: &mut RamReport) {
        for (part, bytes) in self.state.ram_breakdown() {
            r.add(part, bytes);
        }
        r.add("unit cache tables", self.state.sh.units.cache_ram());
        r.add("write batches not applied", self.batcher.bytes().saturating_add(self.unapplied_bytes));
        r.add("outbox streams (est.)", self.outbox.ram_bytes());
        r.add("inbound deliveries (est.)", self.inbound.ram_bytes());
        r.add("read queue (est.)", self.reads.len() * std::mem::size_of::<(ClientRef, E::Request)>());
        r.add("file writes queued", self.writer.queued_bytes());
        r.add("read job buffers", self.prepares.ram_bytes() + self.writes.ram_bytes() + self.spill_ram() + self.feed_ram());
        r.add("committed entries held for apply", self.handed.bytes());
    }

    /// Bytes of outbox records read and not used yet.
    fn spill_ram(&self) -> usize {
        let held = match &self.held_back {
            HeldBack::Read { data, .. } => data.iter().map(Vec::len).sum(),
            HeldBack::Idle | HeldBack::Out => 0,
        };
        self.spill_reads.ram_bytes() + held
    }

    /// Reads came free for a job of `lane` this leader queued: start its
    /// first one (nothing if it was cancelled meanwhile), or answer it
    /// "retry later" if its request is too old to be read now.
    /// True if it was answered.
    pub fn start_queued_read(&mut self, lane: Lane, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> bool {
        match lane {
            Lane::Prepares => match self.prepares.start_next(&self.writer, env.disk, sink) {
                Some(done) => {
                    self.read_done(done, raw, env, sink);
                    true
                }
                None => false,
            },
            Lane::Writes => match self.writes.start_next(&self.writer, env.disk, sink) {
                Some(done) => {
                    self.read_done(done, raw, env, sink);
                    true
                }
                None => false,
            },
            Lane::Spill => match self.spill_reads.start_next(&self.writer, env.disk, sink) {
                Some(done) => {
                    self.spill_done(done, env, sink);
                    true
                }
                None => false,
            },
            Lane::Units => self.loads.start_next(env.disk, sink),
            Lane::Feed => self.feed_start_next(env, sink),
        }
    }

    /// For the simulator's stress knob: drop every clean unit from RAM
    /// now, and say the RAM cache's (loads, evictions, violations) so far.
    pub fn debug_evict(&mut self) -> (u64, u64, u64) {
        self.state.sh.units.set_strict(true);
        self.check_pins();
        self.evict_all_clean();
        self.state.sh.units.cache_counts()
    }

    /// `GroupStatus::frozen`.
    pub fn frozen_units(&self) -> Vec<(MoveUnit, u64)> {
        self.state.frozen_units()
    }

    /// `GroupStatus::strays`.
    pub fn strays(&self) -> Vec<VShardId> {
        self.strays.clone()
    }

    /// Whether the state holds `v` in any status, once it is loaded.
    pub fn holds_vshard(&self, v: VShardId) -> Option<bool> {
        (self.phase == Phase::Serving).then(|| self.state.vshards().any(|x| x.0 == v))
    }

    /// Vshards served (for simulation checkers).
    pub fn serving_vshards(&self) -> Vec<VShardId> {
        if self.phase == Phase::Serving {
            self.state.active_vshards()
        } else {
            Vec::new()
        }
    }

    /// Keys whose entries are held here (tests).
    #[cfg(test)]
    pub(crate) fn held_keys(&self) -> Vec<(plinth_core::cmd::HeldKey, Option<GroupId>)> {
        self.state.held_keys()
    }

    /// For simulation checkers: delivery streams with entries the
    /// destination has not applied, and keys held until a move is over.
    pub fn debug_deliveries(&self) -> usize {
        self.state.pending_streams().len() + self.state.held_keys().len()
    }

    /// Delivery streams, one line each (for simulation traces): source
    /// streams with entries the destination has not applied, every
    /// destination stream heard from, and reads waiting for files.
    pub fn debug_streams(&self) -> Vec<String> {
        let mut out = vec![format!(
            "phase {:?}, frames ignored while not serving {}, read jobs {} (and {} outbox), parked paths {:?}, writing {:?}",
            self.phase,
            self.unserved_frames,
            self.prepares.len() + self.writes.len(),
            self.spill_reads.len(),
            self.prepares.parked_paths().into_iter().chain(self.writes.parked_paths()).collect::<Vec<_>>(),
            self.writer.active_path()
        )];
        if Self::evicting() {
            out.push(format!(
                "units out of RAM: apply waits {}, {} requests, {} jobs and {} streams wait, writer waits for reads {}, cache {:?}",
                self.apply_wait.is_some(),
                self.unit_waiters.len(),
                self.job_waits.len(),
                self.unit_streams.len(),
                self.writer.waits_source(),
                self.state.sh.units.cache_counts()
            ));
        }
        for stream in self.state.pending_streams() {
            let (first, spilled) = match self.state.outbox_next(stream, StreamSeq(0), 1) {
                OutboxNext::Read(_) => (None, true),
                OutboxNext::Entries(e) => (e.first().map(|e| e.seq.0), false),
            };
            out.push(format!("out {:?}: first unacked entry {:?} (spilled to disk: {}), {}", stream, first, spilled, self.outbox.describe(stream)));
        }
        let held = self.state.held_keys();
        if !held.is_empty() {
            out.push(format!("held {held:?}"));
        }
        out.extend(self.inbound.describe(&self.state));
        out
    }

    /// A new map: tell the state which vshards the map gives this group.
    pub fn set_map(&mut self, epoch: MapEpoch, owned: Vec<VShardId>) {
        if self.phase != Phase::Loading {
            self.state.set_map(epoch, &owned);
        }
        self.map = Some((epoch, owned));
        self.requeue_now = true;
    }

    /// Some DC's map changed: held entries may have a group now.
    pub fn map_moved(&mut self) {
        self.requeue_now = true;
    }

    /// The front doors of DC `dc` arrived (`ToEngine::Dc`): what waited for
    /// them goes now, before a later answer evicts them (docs/SCALE.md,
    /// "Learned groups"): the streams to `dc` that found no route, the
    /// `Locate` for its vshards held here, and the drain questions to its
    /// groups.
    pub fn dc_found(&mut self, dc: DcId, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if self.phase != Phase::Serving || env.fenced || !env.routing.known() {
            return;
        }
        if self.outbox.route_found(dc) {
            self.pump(env, sink);
        }
        self.locate_in(Some(dc), env, sink);
        self.ask_drained(Some(dc), env, sink);
    }

    /// The process's `Locate` to `dc` is free (`Node::pass_locate`): the
    /// vshards of `dc` held here are asked for now, if any (a leader still
    /// loading holds none).
    pub fn locate_turn(&mut self, dc: DcId, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if self.phase != Phase::Serving || env.fenced || !env.routing.known() {
            return;
        }
        self.locate_in(Some(dc), env, sink);
    }

    // ----- loading ------------------------------------------------------

    fn on_listed(&mut self, result: Result<Vec<String>, IoError>, raw: &Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let fd_retries = match self.load {
            LoadStep::Listing { fd_retries, .. } => fd_retries,
            _ => 0,
        };
        let names = match result {
            Ok(n) => n,
            Err(IoError::NotFound) => Vec::new(),
            Err(e) if files::out_of_fds(&e) && fd_retries < files::FD_RETRIES_MAX => {
                env.disk.fds.shed(&mut sink.out);
                self.load = LoadStep::Listing { token: None, fd_retries: fd_retries + 1 };
                return;
            }
            Err(e) => {
                let why = format!("listing snapshots failed: {:?}", e);
                if let Some(f) = self.follow.as_mut() {
                    self.load = LoadStep::Done;
                    f.broken.get_or_insert(why);
                    return;
                }
                sink.fail(format!("group {}: {}", self.group.0, why));
                return;
            }
        };
        let (chain, index) = files::restore_chain(self.group, &names);
        // Entries below the log's first index exist only in a snapshot.
        let needed = LogIndex(raw.store().first_index().unwrap_or(1).saturating_sub(1));
        if index < needed {
            self.fetch_base(needed, sink);
            return;
        }
        match files::local_side(self.group, &names, index) {
            Some(part) => {
                let mut files = chain;
                files.push(part);
                self.start_feed(files, None, index, Chain::Local { needed }, env, sink);
            }
            None => self.fetch_side(chain, index, Chain::Local { needed }, env, sink),
        }
    }

    /// Ask the helper for the side part of the snapshot at `index` (the
    /// chain `files` ends there), then restore. The helper answers an
    /// empty file for a snapshot older than 8 days that has none in the
    /// stores: the log replayed after it brings the queues to the same state
    /// (every entry in it is swept by then). A group with no snapshot needs
    /// none.
    fn fetch_side(&mut self, files: Vec<String>, index: LogIndex, chain: Chain, env: &Env<'_, E>, sink: &mut Sink<E>) {
        if files.is_empty() {
            self.start_feed(files, None, index, chain, env, sink);
            return;
        }
        self.stores_late_at.get_or_insert(sink.now.plus_ms(STORES_LATE_MS));
        let request = sink.fetch(self.group, Uploaded::Side { index, time: LogTime(0) }, None);
        self.load = LoadStep::FetchingSide { request, files, index, chain };
    }

    /// The side part came, to `part`. It is read after the snapshots, which may
    /// take longer than a fetched file stays: opened now, it is there then.
    fn on_side_fetched(&mut self, part: String, files: Vec<String>, index: LogIndex, chain: Chain, sink: &mut Sink<E>) {
        let token = sink.token(tag::SNAPSHOT, self.group);
        sink.out.push(Output::Open { token, path: part.clone(), create: false });
        self.load = LoadStep::OpeningSide { token: Some(token.seq), part, files, index, chain, fd_retries: 0 };
    }

    /// The fetched side part is open (or not: the load starts over). It is
    /// kept beside its snapshot, so that the next start needs no store. Should
    /// that fail, the next start fetches it again. An empty one is not kept: it
    /// only says that nothing in the part counted when it was asked for.
    fn on_side_opened(&mut self, result: Result<(FileId, u64), IoError>, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let LoadStep::OpeningSide { part, files, index, chain, fd_retries, .. } = std::mem::replace(&mut self.load, LoadStep::Done) else { return };
        match result {
            Ok(side) => {
                if side.1 > 0 {
                    let token = sink.token(tag::SNAPSHOT, self.group);
                    sink.out.push(Output::Rename { token, from: part, to: files::side_path(self.group, index) });
                }
                self.start_feed(files, Some(side), index, chain, env, sink);
            }
            Err(e) if files::out_of_fds(&e) && fd_retries < files::FD_RETRIES_MAX => {
                env.disk.fds.shed(&mut sink.out);
                self.load = LoadStep::OpeningSide { token: None, part, files, index, chain, fd_retries: fd_retries + 1 };
            }
            Err(e) => {
                warn!(self.log, "opening the fetched side part failed, retrying"; "group" => self.group.0, "error" => format!("{:?}", e));
                self.load_again(sink);
            }
        }
    }

    /// The side part of the snapshot at `index` did not come. The whole log
    /// makes up for it, and a newer snapshot in the stores has its own part.
    fn side_failed(&mut self, index: LogIndex, chain: Chain, why: String, env: &Env<'_, E>, sink: &mut Sink<E>) {
        warn!(self.log, "side part fetch failed, looking for a newer snapshot"; "group" => self.group.0, "index" => index.0, "error" => why);
        self.stores_late_at = Some(sink.now);
        if chain == (Chain::Local { needed: LogIndex(0) }) {
            self.restored(LogIndex(0), env, sink);
        } else {
            self.fetch_base(LogIndex(index.0 + 1), sink);
        }
    }

    /// Ask the helper for a whole state covering at least `needed` (the
    /// log's entries start after it): it merges the group's S3 chain up to
    /// the first snapshot index at or above it and says which.
    fn fetch_base(&mut self, needed: LogIndex, sink: &mut Sink<E>) {
        self.stores_late_at.get_or_insert(sink.now.plus_ms(STORES_LATE_MS));
        let request = sink.fetch(self.group, Uploaded::Snapshot { index: needed }, None);
        self.load = LoadStep::Fetching { request, needed };
    }

    /// The base is fetched: keep it under `snap/` before restoring it, so
    /// the deltas this leader writes next chain onto it after a restart.
    /// The rename becomes durable with the directory sync of the next
    /// snapshot written there; lost before that, the chain is refused and
    /// a base fetched again.
    fn on_snapshot_fetched(&mut self, result: Result<(String, LogIndex), String>, sink: &mut Sink<E>) {
        match result {
            Ok((at, covered)) => {
                let token = sink.token(tag::SNAPSHOT, self.group);
                let path = files::base_path(self.group, covered);
                sink.out.push(Output::Rename { token, from: at, to: path.clone() });
                self.load = LoadStep::Keeping { token: token.seq, path, covered };
            }
            Err(e) => {
                warn!(self.log, "snapshot fetch failed, retrying"; "group" => self.group.0, "error" => e);
                self.load_again(sink);
            }
        }
    }

    /// The fetched base was renamed (or not: fetched again after a wait).
    fn on_base_kept(&mut self, result: Result<(), IoError>, env: &Env<'_, E>, sink: &mut Sink<E>) {
        let LoadStep::Keeping { path, covered, .. } = std::mem::replace(&mut self.load, LoadStep::Done) else { return };
        match result {
            Ok(()) => self.fetch_side(vec![path], covered, Chain::Base, env, sink),
            Err(e) => {
                warn!(self.log, "keeping the fetched snapshot failed, retrying"; "group" => self.group.0, "error" => format!("{:?}", e));
                self.load_again(sink);
            }
        }
    }

    /// What this load needs of the stores did not come: start over soon.
    fn load_again(&mut self, sink: &mut Sink<E>) {
        self.stores_late_at = Some(sink.now);
        self.load = LoadStep::Retry(sink.now.plus_ms(FETCH_RETRY_MS));
    }

    /// True if this member cannot load from its own disk, and the stores
    /// did not help it: better another voter leads, if one can load.
    pub fn stores_fail(&self, now: Mono) -> bool {
        let waits = matches!(self.load, LoadStep::Fetching { .. } | LoadStep::FetchingSide { .. } | LoadStep::Retry(_));
        waits && self.stores_late_at.is_some_and(|at| now >= at)
    }

    /// The index of the local snapshot chain this load refused (0: none).
    pub fn refused_chain(&self) -> LogIndex {
        self.refused_chain
    }

    /// Read `files`, then the open file `side`.
    fn start_feed(&mut self, files: Vec<String>, side: Option<(FileId, u64)>, index: LogIndex, chain: Chain, env: &Env<'_, E>, sink: &mut Sink<E>) {
        if files.is_empty() {
            // A group with no snapshot yet: the state starts empty and the
            // log replays from index 1. `restore_finish` is only for a state
            // that was fed snapshot chunks.
            self.load = LoadStep::Done;
            self.restored(LogIndex(0), env, sink);
            return;
        }
        let files = if Self::evicting() { self.newest_first(files) } else { files };
        let mut feed = FileFeed::new(self.group, files, side);
        let ev = feed.advance(sink);
        self.load = LoadStep::Feeding(feed, index, chain);
        if let Some(ev) = ev {
            self.on_feed_event(ev, env, sink);
        }
    }

    /// Restore the slice of the snapshot that waits, if any (every step).
    pub fn go_on_loading(&mut self, env: &Env<'_, E>, sink: &mut Sink<E>) {
        if self.load_rest.is_none() {
            return;
        }
        if sink.catch_up_left == 0 {
            sink.wake = true;
            return;
        }
        let (Some((seq, bytes)), LoadStep::Feeding(feed, ..)) = (self.load_rest.take(), &mut self.load) else { return };
        // The read of a load given up since is not this feed's.
        let ev = feed.owns(seq).then(|| feed.on_read(Ok(bytes), sink)).flatten();
        if let Some(ev) = ev {
            self.on_feed_event(ev, env, sink);
        }
    }

    fn on_feed_event(&mut self, mut ev: FeedEvent, env: &Env<'_, E>, sink: &mut Sink<E>) {
        loop {
            let LoadStep::Feeding(feed, index, chain) = &mut self.load else { return };
            let (index, chain) = (*index, *chain);
            if let FeedEvent::Chunk(bytes) = &ev {
                sink.catch_up(bytes.len());
                // A RAM cache's restore learns where each file starts.
                let opened = feed.opened().min(self.restore_files.len());
                for f in self.restore_files.get(self.restore_opened..opened).unwrap_or(&[]) {
                    self.state.restore_open(*f);
                }
                self.restore_opened = self.restore_opened.max(opened);
            }
            let refused = match ev {
                FeedEvent::Chunk(bytes) => match self.state.restore_chunk(&bytes) {
                    Ok(()) => match feed.advance(sink) {
                        Some(next) => {
                            ev = next;
                            continue;
                        }
                        None => return,
                    },
                    Err(e) => {
                        feed.close(sink);
                        format!("{:?}", e)
                    }
                },
                FeedEvent::Done => match self.state.restore_finish(index) {
                    Ok(()) => {
                        if let Chain::Local { needed } = chain {
                            self.announce = Some(LogIndex(needed.0 + 1)..=index);
                        }
                        self.load = LoadStep::Done;
                        self.restored(index, env, sink);
                        return;
                    }
                    Err(e) => e,
                },
                FeedEvent::Failed(why) => {
                    feed.close(sink);
                    why
                }
            };
            self.load = LoadStep::Done;
            self.restore_refused(chain, index, refused, env, sink);
            return;
        }
    }

    /// Restoring the chain covering `index` failed. A fetched base is
    /// final (the engine stops); a local chain is dropped for a base, or
    /// for the whole log when it is all here.
    fn restore_refused(&mut self, chain: Chain, index: LogIndex, why: String, env: &Env<'_, E>, sink: &mut Sink<E>) {
        let Chain::Local { needed } = chain else {
            if let Some(f) = self.follow.as_mut() {
                // Only this member's copy is lost: the group drops it.
                f.broken.get_or_insert(format!("restoring the fetched snapshot at {} failed: {}", index.0, why));
                return;
            }
            sink.fail(format!("group {}: restoring the fetched snapshot at {} failed: {}", self.group.0, index.0, why));
            return;
        };
        warn!(self.log, "local snapshot chain refused"; "group" => self.group.0, "index" => index.0, "why" => why);
        self.refused_chain = index;
        // The chunks fed so far are not a state to build on.
        self.state = State::new(self.group, env.cfg.dc, &env.cfg.tune);
        if self.follow.is_some() {
            self.state.never_snapshot();
        }
        if needed == LogIndex(0) {
            self.restored(LogIndex(0), env, sink);
        } else {
            self.fetch_base(needed, sink);
        }
    }

    /// The snapshot chain covering `index` is loaded (0: there was none;
    /// the state is the empty state of `State::new`).
    fn restored(&mut self, index: LogIndex, env: &Env<'_, E>, sink: &mut Sink<E>) {
        self.batcher.observe_time(self.state.last_time());
        if let Some((epoch, owned)) = &self.map {
            self.state.set_map(*epoch, owned);
        }
        if self.old_streams() {
            self.shared = self.state.outbox_lasts();
        }
        self.start.loaded = sink.now;
        self.next_apply = index.0 + 1;
        self.last_snapshot_index = index;
        self.phase = Phase::Replaying;
        self.caught_up(self.apply_limit);
        sink.wake = true;
        if self.next_apply > self.ready_at && !self.old_streams() {
            self.start.had.get_or_insert(self.state.last_time());
            self.start_serving(env, sink);
        }
    }

    // ----- applying -----------------------------------------------------

    /// Apply committed entries up to `limit` (what raft handed out as
    /// committed and locally persisted), at most about `budget` bytes of
    /// log (`APPLY_SLICE_BYTES` in a turn; a spare-time slice is smaller).
    pub fn apply(&mut self, raw: &mut Raw, limit: u64, budget: usize, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        self.apply_limit = limit;
        if env.fenced || self.apply_blocked() {
            return;
        }
        let waiting = sink.waiting_slices.len();
        let mut budget = budget;
        while self.next_apply <= limit && budget > 0 {
            if !self.chunk_rest.is_empty() {
                let rest = std::mem::take(&mut self.chunk_rest);
                let _ = self.apply_chunk(rest, raw, env, sink);
                break;
            }
            if let Some((e, from_read_back)) = self.take_held(limit) {
                budget = budget.saturating_sub(e.data.len().max(1));
                if !self.apply_entry(&e, raw, env, sink) {
                    self.put_back_held(e, from_read_back);
                    break;
                }
                continue;
            }
            if self.spare_gives_up_on_log() {
                break;
            }
            if sink.catch_up_left == 0 {
                break;
            }
            let entries = match self.take_ahead() {
                Some(Ahead { request, entries, .. }) if entries.is_empty() => {
                    self.apply_read = Some(request);
                    break;
                }
                Some(a) => {
                    self.read_ahead(&a.entries, raw, env, sink);
                    a.entries
                }
                None => {
                    let (from, to) = (LogIndex(self.next_apply), LogIndex(limit + 1));
                    let Some(entries) = raw.store().committed_in_ram(from, to, apply_chunk_bytes(&env.cfg.tune)) else {
                        self.apply_read = Some(self.read_log(from, raw, env, sink));
                        break;
                    };
                    entries
                }
            };
            if entries.is_empty() {
                break;
            }
            budget = budget.saturating_sub(entries.iter().map(|e| e.data.len().max(1)).sum());
            if !self.apply_chunk(entries.into(), raw, env, sink) {
                break;
            }
        }
        // Entries handed over by raft went past it.
        self.ahead.take_if(|a| a.from < self.next_apply);
        // A follower applying with spare time is called again by the
        // node when it has spare time (`Group::wants_spare`), not woken.
        // An ordinary slice waiting for its turn already asked for a
        // wake. Other work can still wake this group independently.
        if self.next_apply <= limit && !self.spare() && !self.apply_blocked() && sink.waiting_slices.len() == waiting {
            sink.wake = true;
        }
        self.caught_up(limit);
        self.after_apply(raw, env, sink);
    }

    /// Read committed entries from `from` on from disk; the request.
    fn read_log(&mut self, from: LogIndex, raw: &mut Raw, env: &Env<'_, E>, sink: &mut Sink<E>) -> u64 {
        let request = sink.next_id();
        raw.mut_store().read_committed(request, from, LogIndex(self.apply_limit + 1), apply_chunk_bytes(&env.cfg.tune), &mut sink.out);
        self.start.reads += 1;
        request
    }

    /// `entries` were read from disk and are applied next: read those behind
    /// them meanwhile, unless they are in RAM.
    fn read_ahead(&mut self, entries: &[Entry], raw: &mut Raw, env: &Env<'_, E>, sink: &mut Sink<E>) {
        let Some(from) = entries.last().map(|e| e.index + 1).filter(|from| *from <= self.apply_limit) else { return };
        if raw.store().committed_in_ram(LogIndex(from), LogIndex(from + 1), 1).is_none() {
            let request = self.read_log(LogIndex(from), raw, env, sink);
            self.ahead = Some(Ahead { request, from, entries: Vec::new() });
        }
    }

    /// The chunk read ahead, if apply goes on with it. A copy that applies
    /// with spare time takes less at once.
    fn take_ahead(&mut self) -> Option<Ahead> {
        let ahead = self.ahead.take();
        ahead.filter(|a| a.from == self.next_apply && !self.spare())
    }

    /// Log chunks read from disk for apply.
    #[cfg(test)]
    pub fn log_reads(&self) -> u32 {
        self.start.reads
    }

    /// Whether apply waits for units out of RAM.
    #[cfg(test)]
    pub fn apply_waits_for_units(&self) -> bool {
        self.apply_wait.is_some()
    }

    /// Whether a chunk read ahead waits in RAM.
    #[cfg(test)]
    pub fn has_read_ahead(&self) -> bool {
        self.ahead.as_ref().is_some_and(|a| !a.entries.is_empty())
    }

    /// Apply waits: for the load, a log read, an import to stage, or units
    /// to come back into RAM.
    fn apply_blocked(&self) -> bool {
        self.phase == Phase::Loading || self.apply_read.is_some() || self.staging_blocks_apply() || self.apply_wait.is_some() || self.apply_wait_vshard.is_some()
    }

    /// Committed entries of a Ready (after the group looked at them),
    /// held for apply (`Handed`); `now` stamps ours as committed.
    pub fn hand_committed(&mut self, entries: Vec<Entry>, now: Mono) {
        if let Some(last) = entries.last() {
            self.pending.committed(last.index, now);
        }
        self.note_behind(&entries, now);
        self.handed.offer(entries, self.next_apply);
    }

    /// Whether `request` is this copy's log read for apply.
    pub fn reads_log(&self, request: u64) -> bool {
        self.apply_read == Some(request)
    }

    /// Apply a chunk of the log, its slices without waiting: this member is
    /// behind. False if apply waits for something else, or enough was taken
    /// in this turn: the rest of the chunk is kept, and `apply` goes on with
    /// it.
    fn apply_chunk(&mut self, mut entries: VecDeque<Entry>, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> bool {
        while let Some(e) = entries.pop_front() {
            if sink.catch_up_left == 0 {
                sink.wake = true;
            } else {
                // Catch-up has its own byte budget. Ignore earlier slices
                // only while applying this entry. On every exit the next
                // group must still see any slice already taken this turn.
                let earlier = std::mem::take(&mut sink.slice_applied);
                let applied = self.apply_entry(&e, raw, env, sink);
                sink.slice_applied |= earlier;
                if applied {
                    sink.catch_up(e.data.len());
                    continue;
                }
            }
            entries.push_front(e);
            self.chunk_rest = entries;
            return false;
        }
        true
    }

    /// A `read_committed` finished. Returns false if it was not ours.
    pub fn on_log_read(&mut self, request: u64, entries: Vec<Entry>, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> bool {
        if let Some(mut a) = self.ahead.take_if(|a| a.request == request) {
            // Without an entry it is read again once apply is there.
            a.entries = entries;
            self.ahead = Some(a).filter(|a| !a.entries.is_empty());
            return true;
        }
        if self.apply_read != Some(request) {
            return false;
        }
        self.apply_read = None;
        if entries.is_empty() {
            sink.fail(format!("group {}: entry {} needed for apply was compacted", self.group.0, self.next_apply));
            return true;
        }
        if self.spare() {
            // Applied with spare time, like the rest of its backlog.
            self.hold_read_back(entries);
            return true;
        }
        if env.fenced {
            self.chunk_rest = entries.into();
            return true;
        }
        self.read_ahead(&entries, raw, env, sink);
        if self.apply_chunk(entries.into(), raw, env, sink) {
            sink.wake = true;
        }
        self.caught_up(self.apply_limit);
        self.after_apply(raw, env, sink);
        true
    }

    /// Apply one entry. Returns false if applying must stop here (an import
    /// must be staged first, a slice was already applied in this input, or
    /// a fatal error).
    fn apply_entry(&mut self, e: &Entry, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> bool {
        if e.index < self.next_apply {
            return true;
        }
        if e.index > self.next_apply {
            sink.fail(format!("group {}: apply gap at {} (got {})", self.group.0, self.next_apply, e.index));
            return false;
        }
        let mut results = Vec::new();
        let mut retries = Vec::new();
        if e.get_entry_type() == EntryType::EntryNormal && !e.data.is_empty() {
            let own = self.pending.get_mut(e.index).filter(|p| p.term == e.term).and_then(|p| p.batch.take());
            let decoded = match own {
                Some(batch) => Ok(EntryData::Batch(batch)),
                None => from_bytes::<EntryData<E::Cmd>>(&e.data),
            };
            match decoded {
                Ok(EntryData::Batch(batch)) => {
                    if has_slice(&batch.cmds) {
                        if sink.slice_applied {
                            // Keep the entry for a later input. A spare
                            // copy has its own queue. Ordinary copies and
                            // leaders share the node's slice turns.
                            if let Some(p) = self.pending.get_mut(e.index).filter(|p| p.term == e.term) {
                                p.batch = Some(batch);
                            }
                            self.stats.slice_waits += 1;
                            if self.spare() {
                                sink.wake = true;
                            } else {
                                sink.waiting_slices.push(self.group);
                            }
                            return false;
                        }
                        sink.slice_applied = true;
                        self.stats.slices += 1;
                    }
                    if let Some((unit, object)) = self.missing_import(&batch) {
                        self.start_staging(unit, object, AfterStage::Apply, sink);
                        // Applied again once staged: keep it undecoded.
                        if let Some(p) = self.pending.get_mut(e.index).filter(|p| p.term == e.term) {
                            p.batch = Some(batch);
                        }
                        return false;
                    }
                    if Self::evicting() {
                        if let Some(v) = self.batch_drops(&batch.cmds, env.disk, sink) {
                            // A release drops every unit of `v`: all in RAM first.
                            self.apply_wait_vshard = Some(v);
                            if let Some(p) = self.pending.get_mut(e.index).filter(|p| p.term == e.term) {
                                p.batch = Some(batch);
                            }
                            return false;
                        }
                        if let Some(p) = self.batch_units(&batch.cmds, env.disk, sink) {
                            // Applied again once its units are back.
                            self.apply_wait = Some(p);
                            if let Some(p) = self.pending.get_mut(e.index).filter(|p| p.term == e.term) {
                                p.batch = Some(batch);
                            }
                            return false;
                        }
                    }
                    let mut fx = std::mem::take(&mut self.fx);
                    // Copies are pushed only while serving: entries
                    // replayed before were the last leader's to push
                    //, and nobody subscribed costs nothing.
                    fx.subscribed = self.phase == Phase::Serving && self.follow.is_none() && env.subs.wants(self.group);
                    self.state.eng.apply_generation(plinth_wire::legacy_batch(&e.data));
                    self.state.apply(LogIndex(e.index), e.term, batch.time, &batch.cmds, &mut fx);
                    self.batcher.observe_time(batch.time);
                    if self.follow.is_none() {
                        if !self.drain_ctx.is_empty() || !self.drained.is_empty() || !self.drain_asked.is_empty() {
                            self.sync_drain_ctx(&batch.cmds);
                        }
                        retries = conflict_retries::<E>(&batch.cmds, &fx.results);
                        self.batcher.recycle_commands(batch.cmds);
                        results = std::mem::take(&mut fx.results);
                        self.effects(&mut fx, raw, env, sink);
                    } else {
                        self.follower_effects(&mut fx, env);
                    }
                    clear_effects(&mut fx);
                    self.fx = fx;
                }
                // A trim always follows its leader's empty entry, which
                // noted the term.
                Ok(EntryData::Trim { .. }) => {}
                Err(err) => {
                    sink.fail(format!("group {}: committed entry {} does not decode: {:?}", self.group.0, e.index, err));
                    return false;
                }
            }
        } else {
            self.state.note_entry(LogIndex(e.index), e.term);
        }
        self.next_apply = e.index + 1;
        self.applied_behind(e.data.len());
        self.settle(e.index, e.term, &mut results, retries, raw, env, sink);
        if results.capacity() > 0 && results.capacity().saturating_mul(std::mem::size_of::<E::Reply>()) <= 256 * 1024 {
            results.clear();
            self.fx.results = results;
        }
        if self.phase == Phase::Replaying {
            self.replayed(e.index, raw, env, sink);
        }
        true
    }

    /// Entry `index` applied before this leader serves.
    fn replayed(&mut self, index: u64, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let old_streams = self.old_streams();
        if index == self.old_commit && old_streams {
            self.shared = self.state.outbox_lasts();
        }
        if self.next_apply > self.ready_at {
            self.start.had.get_or_insert(self.state.last_time());
            if old_streams {
                self.adopt_streams(raw, env, sink);
            } else {
                self.start_serving(env, sink);
            }
        }
    }

    fn missing_import(&self, batch: &Batch<E::Cmd>) -> Option<(MoveUnit, ObjectRef)> {
        self.state.import_needs(&batch.cmds).into_iter().find_map(|(unit, need)| match need {
            ImportNeed::Missing(object) => Some((unit, object)),
            ImportNeed::Ready => None,
        })
    }

    /// Whether this leader's state still has the streams of the group it was
    /// restored from (a follower copy waits for its leader's step).
    fn old_streams(&self) -> bool {
        self.follow.is_none() && self.state.stream_group() != self.group
    }

    /// The old group's log is replayed: its streams become this group's
    /// (`StreamEpoch::Adopt`), which serves once that applied. The tick
    /// proposes it again in case raft dropped it. A key the old group froze
    /// for a move stays frozen: the move may be committed
    /// (`GroupStatus::frozen`). For a key it got by one, see
    /// `PeerMsg::Drained::let_go`. Entries of the log's end that the old
    /// group may never have committed are sent as new ones: its other
    /// copies may have gone on without them and used their sequences.
    fn adopt_streams(&mut self, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        warn!(self.log, "ALARM: restored group: what the old one acknowledged after this time and entry is missing";
            "group" => self.group.0, "old_group" => self.state.stream_group().0, "time_ms" => self.state.last_time().0, "entry" => self.ready_at.saturating_sub(1));
        self.propose(self.state.takeover(&self.shared), Waiter::Nobody, raw, env, sink);
    }

    /// Caught up: remove stale local segments first (`sweep`), then serve.
    fn start_serving(&mut self, env: &Env<'_, E>, sink: &mut Sink<E>) {
        if self.sweep.is_none() {
            self.start.replayed = sink.now;
            // The log still reaches below the snapshot restored from local
            // files, so S3 may never have got it: the process before this
            // one kept its upload in memory. With one voter nobody else
            // holds that log, and an idle group takes no other snapshot.
            if env.cfg.voters == Voters::ONE && self.announce.as_ref().is_some_and(|r| !r.is_empty()) {
                self.snapshot_soon(self.last_snapshot_index.0 + 1);
            }
            self.sweep = Some(SegSweep::start(self.group, self.announce.take(), sink));
        }
    }

    /// Every tick: the sweep asks again for what found no descriptor. If
    /// the writer holds all of that by now, the sweep ends here.
    fn retry_sweep(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if let Some(sw) = self.sweep.as_mut() {
            sw.retry(&|p| self.writer.holds(p), sink);
            self.end_sweep(env, sink);
        }
    }

    /// The sweep of stale segments answered `input`.
    fn on_sweep(&mut self, input: Input, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let Some(sw) = self.sweep.as_mut() else { return };
        let writer = &self.writer;
        let busy = |p: &str| writer.holds(p);
        if let Input::Listed { result: Err(e), .. } | Input::Opened { result: Err(e), .. } = &input {
            files::shed_if_out_of_fds(e, env.disk, sink);
        }
        match input {
            Input::Listed { result, .. } => sw.on_listed(result, &busy, sink),
            Input::Opened { token, result } => sw.on_opened(token.seq, result, &busy, sink),
            Input::Read { token, result } => sw.on_read(token.seq, result, &busy, sink),
            Input::Done { token, .. } => sw.on_done(token.seq, &busy, sink),
            _ => {}
        }
        self.end_sweep(env, sink);
    }

    /// Serve once the sweep is done.
    fn end_sweep(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let Some(sw) = self.sweep.as_ref().filter(|sw| self.phase != Phase::Serving && sw.done()) else { return };
        if !sw.removed().is_empty() {
            warn!(self.log, "stale warm segments removed"; "group" => self.group.0, "files" => format!("{:?}", sw.removed()));
        }
        // A follower uploads nothing: the leader's copies are the stored ones.
        let closed = if self.follow.is_some() { Vec::new() } else { sw.closed().to_vec() };
        // Closed here before this process, maybe never verified: tracked,
        // so no trim and no snapshot upload passes them before they are.
        for seg in closed {
            if self.trim.wrote_warm(seg.index) {
                self.trim_tracker_full();
            }
            let object = Uploaded::Warm { index: seg.index };
            sink.helper.push(FromEngine::Upload { group: self.group, object, path: seg.path, sum: seg.sum });
        }
        self.serve(env, sink);
    }

    fn serve(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        self.phase = Phase::Serving;
        // A follower copy serves reads only: no subscriptions, no outbox.
        if self.follow.is_some() {
            self.caught_up(self.apply_limit);
            return;
        }
        let StartTimes { began, loaded, replayed, reads, .. } = self.start;
        info!(self.log, "leads and serves"; "group" => self.group.0, "term" => self.term,
            "load_us" => loaded.since(began) / 1_000, "replay_us" => replayed.since(loaded) / 1_000, "sweep_us" => sink.now.since(replayed) / 1_000,
            "entries" => self.next_apply.saturating_sub(self.last_snapshot_index.0 + 1), "log_reads" => reads);
        // Pushed from now on: a led subscription hears it first.
        if !env.fenced && env.routing.known() {
            env.subs.started(self.group);
        }
        // Gated: what earlier terms sequenced and recorded waits until a quorum holds this leader's log up to here on disk.
        let applied = self.state.applied().0;
        for stream in self.state.pending_streams() {
            self.outbox.track(stream);
            self.outbox.wait_durable(stream, self.state.outbox_last(stream), self.state.outbox_acked(stream), applied);
        }
        self.last_snapshot_at = sink.now;
        sink.wake = true;
    }

    /// Route the results of one applied entry to its waiters. A client
    /// write in `retries` (by position) that answered `Conflict` the first
    /// time is prepared again instead.
    #[allow(clippy::too_many_arguments)] // reason: the entry's parts and the turn's context
    fn settle(
        &mut self,
        index: u64,
        term: u64,
        results: &mut Vec<E::Reply>,
        mut retries: Vec<(usize, E::Request)>,
        raw: &mut Raw,
        env: &mut Env<'_, E>,
        sink: &mut Sink<E>,
    ) {
        let Some(mut p) = self.pending.remove(index) else { return };
        if self.pending_own.front().is_some_and(|(i, _)| *i == index) {
            self.pending_own.pop_front();
        }
        self.unapplied_bytes = self.unapplied_bytes.saturating_sub(p.bytes);
        if p.term != term {
            // Our entry was replaced by another leader's; it never applied.
            for w in p.waiters {
                self.finish(w, error_reply::<E>(CoreError::NotLeader { hint: None }), env.routing, sink);
            }
            return;
        }
        let mut results = results.drain(..);
        let committed = p.committed.unwrap_or(sink.now);
        let mut newest = None;
        for (i, w) in p.waiters.drain(..).enumerate() {
            let r = results.next().unwrap_or_else(|| error_reply::<E>(CoreError::Invalid("no result for command".into())));
            // `retries` holds the commands refused as stale (`retry_request`).
            if let Waiter::Client(c, decoded) = &w {
                if let Some(at) = retries.iter().position(|(pos, _)| *pos == i) {
                    let (_, req) = retries.swap_remove(at);
                    self.retry_write(*c, *decoded, req, raw, env, sink);
                    continue;
                }
            }
            if let Waiter::Client(_, decoded) | Waiter::Retry(_, decoded) = w {
                self.stats.writes.record(decoded, p.at, committed, sink.now);
                newest = newest.max(Some(decoded));
            }
            self.finish(w, r, env.routing, sink);
        }
        self.batcher.recycle_waiters(p.waiters);
        // The one that waited least.
        if let Some(decoded) = newest.filter(|_| !self.quorum_late) {
            env.gate.completed(decoded, sink.now);
        }
    }

    /// Tell the engine's write gate of a batch that waits long, on the tick:
    /// the gate must not read the missing completions as no queue. Only of
    /// what waits for this engine, for its disk or, committed, for its loop:
    /// slow voters are this group's own trouble. (While the loop is busy,
    /// their answers may be what waits in it.)
    fn tell_gate(&mut self, raw: &Raw, env: &mut Env<'_, E>, now: Mono) {
        self.quorum_late = false;
        let (Some(index), Some(oldest)) = (self.pending.oldest_index(), self.pending.oldest()) else { return };
        let on_disk = index <= raw.raft.raft_log.persisted;
        let waits_here = if env.busy || !on_disk { Some(oldest.at) } else { oldest.committed };
        match waits_here {
            Some(since) => env.gate.unapplied(since, now),
            None => self.quorum_late = now.since(oldest.at) > env.cfg.tune.admission_budget_ms.saturating_mul(1_000_000),
        }
    }

    /// Deliver one command result.
    fn finish(&mut self, waiter: Waiter, reply: E::Reply, routing: &crate::routing::Routing, sink: &mut Sink<E>) {
        match waiter {
            Waiter::Client(c, _) | Waiter::Retry(c, _) => sink.replies.push((c, reply)),
            Waiter::Admin(a) => {
                if matches!(a, Admin::IndexMerge { .. }) {
                    // Answered: the next job may go out.
                    self.merges.answered();
                }
                match E::reply_error(&reply) {
                    Some(why) => {
                        // Dropped by raft: the import never applies.
                        if let Admin::Import { unit, object, .. } | Admin::ImportDelta { unit, object, .. } = &a {
                            self.state.import_stage_drop(*unit, object);
                        }
                        sink.admin_done(a, Err(why));
                    }
                    // A reply with no entry of its own answers the state
                    // applied so far.
                    None => self.answer_admin(a, self.state.applied().0, sink),
                }
            }
            Waiter::Deliver { stream, seq } => {
                // A failed one is resumed at the next tick.
                let applied = self.state.inbound_applied(stream);
                self.inbound.settled(stream, seq, applied);
            }
            Waiter::Timer(timer) => {
                self.timers.remove(&timer);
            }
            Waiter::Slice { snapshot } => {
                self.slice_inflight = false;
                // It may have made room in RAM for held entries on disk.
                self.requeue_now |= self.state.has_held_on_disk();
                if self.state.slice_more() {
                    // It stopped at its budget: the next one goes out at the
                    // next tick, so no write waits behind several in a row,
                    // or at the end of this apply when the group is behind
                    // (`after_apply`).
                    self.next_slice_check = sink.now;
                }
                // A refused closing slice closed nothing: the slice
                // timer tries again while the snapshot is wanted.
                // With entries of the outbox still to move to disk another
                // one closes later, so that the snapshot begins with few.
                if snapshot && E::reply_class(&reply) == ReplyClass::Ok && !self.state.slice_more() {
                    // Same apply turn as the closing slice: no other slice
                    // can have reopened a segment.
                    self.begin_snapshot(sink);
                }
            }
            Waiter::Requeue { records } => {
                self.requeue_now = true;
                if records {
                    self.held_back = HeldBack::Idle;
                }
            }
            Waiter::Invalidate(name) => {
                self.invalidating.remove(&name);
            }
            // The frame that started the rebase or raise was dropped, and
            // its entries may be ones held here already (they would have
            // been acked as duplicates): acknowledge the mark first, with
            // the bounced entries, then ask to resume after it. A resume
            // alone records nothing at the source, so its entries and the
            // bounced ones would wait for ever.
            Waiter::Rebase(stream) => {
                let (epoch, applied) = (self.state.inbound_epoch(stream), self.state.inbound_applied(stream));
                if let Some(to) = self.inbound.rebased(stream, epoch, applied) {
                    self.send_ack(to, stream, routing, sink);
                    sink.peer.push((to, PeerMsg::Resume { stream, applied, epoch }));
                }
            }
            Waiter::Raise(stream) => {
                let (epoch, applied) = (self.state.inbound_epoch(stream), self.state.inbound_applied(stream));
                if let Some(to) = self.inbound.raised(stream, applied) {
                    self.send_ack(to, stream, routing, sink);
                    sink.peer.push((to, PeerMsg::Resume { stream, applied, epoch }));
                }
            }
            Waiter::Recorded(stream) => {
                let mark = self.state.outbox_acked(stream);
                self.outbox.wait_durable(stream, StreamSeq(0), mark, self.state.applied().0);
            }
            Waiter::Nobody => {}
        }
    }

    /// Refuse a waiter that was not proposed yet because the engine fenced
    /// itself: client writes get `NotReady`, in-flight internal markers are
    /// cleared so work resumes if the fence ends, and no peer frame is sent.
    fn refuse_waiter(&mut self, waiter: Waiter, sink: &mut Sink<E>) {
        match waiter {
            Waiter::Client(c, _) | Waiter::Retry(c, _) => sink.replies.push((c, error_reply::<E>(CoreError::NotReady))),
            Waiter::Admin(a) => {
                if matches!(a, Admin::IndexMerge { .. }) {
                    self.merges.answered();
                }
                if let Admin::Import { unit, object, .. } | Admin::ImportDelta { unit, object, .. } = &a {
                    self.state.import_stage_drop(*unit, object);
                }
                sink.admin_done(a, Err("not ready".into()));
            }
            Waiter::Deliver { stream, seq } => {
                let applied = self.state.inbound_applied(stream);
                self.inbound.settled(stream, seq, applied);
            }
            Waiter::Timer(timer) => {
                self.timers.remove(&timer);
            }
            Waiter::Slice { .. } => {
                self.slice_inflight = false;
            }
            Waiter::Requeue { records } => {
                self.requeue_now = true;
                if records {
                    self.held_back = HeldBack::Idle;
                }
            }
            Waiter::Invalidate(name) => {
                self.invalidating.remove(&name);
            }
            Waiter::Rebase(stream) => {
                let (epoch, applied) = (self.state.inbound_epoch(stream), self.state.inbound_applied(stream));
                let _ = self.inbound.rebased(stream, epoch, applied);
            }
            Waiter::Raise(stream) => {
                let applied = self.state.inbound_applied(stream);
                let _ = self.inbound.raised(stream, applied);
            }
            Waiter::Recorded(_) | Waiter::Nobody => {}
        }
    }

    /// Abandon any commands buffered in the open batcher because the engine
    /// fenced itself: nothing is proposed, and waiters are refused instead
    /// of firing while fenced or stranding across a transient fence.
    pub fn refuse_open_batch(&mut self, sink: &mut Sink<E>) {
        self.close_on_step = false;
        self.batch_own = OwnTune::default();
        for w in self.batcher.abandon() {
            self.refuse_waiter(w, sink);
        }
    }

    /// Bytes of state a new leader of this group loads (O(1)); 0 while
    /// loading (a partial count would under-report).
    pub fn state_bytes(&self) -> u64 {
        if self.loading() {
            return 0;
        }
        self.state.ram_bytes() as u64
    }

    /// True if log trimming stopped for this leadership: the
    /// status's `trim_stopped`.
    pub fn trim_stopped(&self) -> bool {
        self.trim.is_full()
    }

    /// The trim tracker is full: the helper has not verified this
    /// leadership's uploads for a long time, and log trimming stopped until
    /// the leadership changes. Operator case: fix
    /// the uploads, then transfer the group's leadership.
    fn trim_tracker_full(&self) {
        error!(self.log, "ALARM: log trimming stopped (too many unverified uploads); fix the helper's uploads, then transfer this group's leadership";
            "group" => self.group.0);
    }

    /// Act on what applying a batch produced (besides results).
    fn effects(&mut self, fx: &mut Effects<E>, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if self.phase == Phase::Serving {
            self.outbox.track_new(&fx.outbox, self.state.applied().0, |stream| self.state.outbox_acked(stream));
        }
        for mut f in fx.files.drain(..) {
            if let Some(tail) = f.tail.take() {
                self.feed_tail_written(tail);
            }
            if f.offset == 0 {
                // A new segment: it must be verified before a trim past it.
                if let Some((_, first)) = files::warm_location(&f.path) {
                    if self.trim.wrote_warm(first) {
                        self.trim_tracker_full();
                    }
                }
            }
            self.writer.push_append(f, self.state.applied());
        }
        // Read cache: changes in apply order, then units that moved.
        for ev in fx.cache.drain(..) {
            E::cache_on_event(env.cache, self.group, ev);
        }
        if !fx.push.is_empty() {
            env.subs.push(self.group, &fx.push);
        }
        if !fx.moves.is_empty() {
            for m in &fx.moves {
                E::cache_drop_unit(env.cache, self.group, move_unit(m));
            }
            // A unit imported here may hold entries to ask about.
            self.requeue_now = true;
        }
        self.inbound.set_hold(admission::hold_background(&self.load(env)));
        let mut acts = std::mem::take(&mut self.in_acts);
        for (stream, seq) in fx.applied.drain(..) {
            self.inbound.on_applied(stream, seq, &self.state, &mut acts);
        }
        self.in_actions(&mut acts, None, raw, env, sink);
        self.in_acts = acts;
        // Entries for a vshard of another DC no group is learned for are
        // held: its front door is asked now, not at the next tick.
        self.locate(env, sink);
    }

    /// Whether a snapshot that this leader started from covers the log below
    /// `below`, or one that it wrote and knows to be stored: it proposes no
    /// trim before that.
    pub fn covers(&self, below: LogIndex) -> bool {
        let started_past = self.own_snapshot_at.is_none() && self.last_snapshot_index.0 + 1 >= below.0;
        started_past || self.trim.proposed_below() >= below
    }

    /// Work that follows applying: queued reads whose index is reached,
    /// and file writes.
    fn after_apply(&mut self, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        self.run_reads(raw, env, sink);
        self.kick_writer(raw, env, sink);
        if self.follow.is_none() {
            self.pump(env, sink);
            self.evict_some();
            if self.state.slice_behind() && self.phase == Phase::Serving && !env.fenced && env.routing.known() {
                self.slices(raw, env, sink);
            }
        }
    }

    // ----- writes -------------------------------------------------------

    fn load(&self, env: &Env<'_, E>) -> Load {
        Load {
            oldest_unapplied: self.pending.oldest().map(|p| p.at),
            unapplied_bytes: self.unapplied_bytes + self.batcher.bytes(),
            prepares: self.prepares.len() + self.writes.len(),
            memory: env.memory,
            disk_full: self.disk_full,
        }
    }

    /// Whether too few of the group's voters have room on their disk
    /// (`Disks::too_full`), as of this tick.
    pub fn set_disk_full(&mut self, full: bool) {
        if full != self.disk_full {
            warn!(self.log, "too few voters with room on their disk: new writes refused"; "group" => self.group.0, "refused" => full);
        }
        self.disk_full = full;
    }

    /// A client write (or cursor op) routed to this group.
    pub fn client_write(&mut self, c: ClientRef, req: E::Request, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if let Err((why, e)) = self.admit_write(&req, env, sink.now) {
            self.stats.refused.add(why);
            sink.replies.push((c, error_reply::<E>(e)));
            return;
        }
        self.client_write_ready(c, sink.now, req, raw, env, sink);
    }

    /// An admitted client write (admitted at `at`): prepare it once its
    /// units are in RAM.
    fn client_write_ready(&mut self, c: ClientRef, at: Mono, req: E::Request, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if Self::evicting() {
            match self.request_units(&req, env.disk, sink) {
                Missing::None => {}
                Missing::Wait(p) => return self.unit_waiters.push((p, UnitWaiter::Write(c, at, req, false))),
                Missing::Refused(why) => return self.units_refused(c, why, sink),
            }
        }
        let p = self.state.prepare(req, self.batcher.stamp(sink.wall_ms));
        self.prepared(p, Waiter::Client(c, at), Round::First, raw, env, sink);
    }

    /// Prepare a conflict retry (`Waiter::Retry`) once its units are in RAM.
    fn retry_write(&mut self, c: ClientRef, at: Mono, req: E::Request, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if Self::evicting() {
            match self.request_units(&req, env.disk, sink) {
                Missing::None => {}
                Missing::Wait(p) => return self.unit_waiters.push((p, UnitWaiter::Write(c, at, req, true))),
                Missing::Refused(why) => return self.units_refused(c, why, sink),
            }
        }
        let again = self.state.prepare(req, self.batcher.stamp(sink.wall_ms));
        self.prepared(again, Waiter::Retry(c, at), Round::First, raw, env, sink);
    }

    /// `Ok`, or why the write is refused and the reply.
    fn admit_write(&mut self, req: &E::Request, env: &mut Env<'_, E>, now: Mono) -> Result<(), (Refusal, CoreError)> {
        if self.phase != Phase::Serving {
            return Err((Refusal::NotReady, CoreError::NotReady));
        }
        // What lets the log be trimmed goes on: it makes room.
        if self.disk_full && !E::frees_disk(req) {
            return Err((Refusal::DiskFull, admission::retry(DISK_FULL_RETRY_MS)));
        }
        let t = &env.cfg.tune;
        if let Some(refused) = admission::write_refusal(&self.load(env), now, t.admission_budget_ms, env.batch_close_us()) {
            return Err(refused);
        }
        // A slow destination group holds back only sends to itself, once its
        // entries in RAM, on disk and held reach the cap.
        // Destinations whose group is not known are checked after
        // `prepare` (`outbox_check`).
        for d in E::write_dests(req) {
            let Some(g) = dest_group(env.routing, &self.retargeting, d.dc, d.key.vshard()) else { continue };
            if self.state.outbox_full(d.dc, g) {
                self.warn_outbox_full(d.dc, g, now);
                return Err((Refusal::OutboxCap, admission::retry(t.admission_budget_ms)));
            }
        }
        // The gate last: a write the fixed limits above refuse
        // takes no turn of the gate's evenly spread refusals.
        if env.gate.refuses(now) {
            return Err((Refusal::Queue, admission::retry(t.admission_interval_ms)));
        }
        Ok(())
    }

    /// A write to group `dst` of `dc` was refused at the outbox cap. Not
    /// every one makes a line, as clients try again all the time: how many
    /// there are is counted (`Refusal::OutboxCap`).
    fn warn_outbox_full(&mut self, dc: DcId, dst: GroupId, now: Mono) {
        if now >= self.next_cap_line {
            self.next_cap_line = now.plus_ms(CAP_LINE_EVERY_MS);
            warn!(self.log, "outbox cap reached"; "group" => self.group.0, "dst_dc" => dc.0, "dst_group" => dst.0);
        }
    }

    /// `round`: whether `p` continues a prepare that read before.
    fn prepared(&mut self, p: Prepared<E>, waiter: Waiter, round: Round, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        self.prepared_at(p, waiter, self.next_apply, round, raw, env, sink);
    }

    /// `prepared_next`: `self.next_apply` when `state.prepare` first ran.
    #[allow(clippy::too_many_arguments)]
    fn prepared_at(&mut self, p: Prepared<E>, waiter: Waiter, prepared_next: u64, round: Round, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if env.fenced {
            self.refuse_waiter(waiter, sink);
            return;
        }
        match p {
            Prepared::Command(mut cmd) => {
                // The destinations' groups go into the log, so
                // apply routes the same way on every replica.
                self.fill_groups(&mut cmd, raw, env, sink);
                if let Err(e) = self.state.outbox_check(&cmd) {
                    self.stats.refused.add(Refusal::OutboxCap);
                    self.finish(waiter, error_reply::<E>(e), env.routing, sink);
                    return;
                }
                self.propose(cmd, waiter, raw, env, sink)
            }
            Prepared::Reply(r) => match waiter {
                Waiter::Client(c, _) | Waiter::Retry(c, _) => self.answer_from_state(c, r, prepared_next, raw, env, sink),
                waiter => self.finish(waiter, r, env.routing, sink),
            },
            Prepared::NeedRead { reads, cont } => {
                if let Some(done) = self.writes.start(reads, cont, ReadFor::Prepare(waiter, prepared_next), round, &self.writer, env.disk, sink) {
                    self.read_done(done, raw, env, sink);
                }
            }
        }
    }

    /// Answer a client's write from the state alone, without the log. Like a
    /// read, the answer must not be older than what a client may have seen:
    /// what a follower serves (`shown`), or what another leader acknowledged
    /// since, which the lease or the next round rules out. `prepared_next` is
    /// `self.next_apply` when `state.prepare` first ran (before any `NeedRead`
    /// disk reads), so an apply completing during those reads cannot mask a
    /// stale reply.
    fn answer_from_state(&mut self, c: ClientRef, r: E::Reply, prepared_next: u64, raw: &Raw, env: &Env<'_, E>, sink: &mut Sink<E>) {
        if env.fenced {
            sink.replies.push((c, error_reply::<E>(CoreError::NotReady)));
            return;
        }
        if prepared_next <= self.shown {
            self.stats.refused.add(Refusal::Behind);
            sink.replies.push((c, error_reply::<E>(admission::retry(0))));
            return;
        }
        self.lease_wanted = true;
        if self.lease_holds(raw, sink.now) {
            sink.replies.push((c, r));
        } else if let Err(e) = admission::admit_read(self.reads.len(), env.cfg.tune.admission_budget_ms) {
            self.stats.refused.add(Refusal::ReadQueue);
            sink.replies.push((c, error_reply::<E>(e)));
        } else {
            self.reads.queued.push((c, Asked::Answered(r)));
        }
    }

    /// Add one command to the open batch. A batch opened while the group
    /// is idle (no batch of ours proposed and not yet applied) closes at
    /// once: nothing is in flight for it to wait behind, so a lone write
    /// does not wait `batch_close_us` for company. While one is in flight
    /// the batch collects behind it and closes by its timer or its size.
    fn propose(&mut self, cmd: E::Cmd, waiter: Waiter, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let bytes = E::cmd_bytes(&cmd);
        self.propose_sized(cmd, bytes, waiter, raw, env, sink);
    }

    /// As [`Self::propose`], with explicit size estimate `bytes` (closes the open
    /// non-empty batch first if adding `bytes` would exceed `close_bytes`).
    fn propose_sized(&mut self, cmd: E::Cmd, bytes: usize, waiter: Waiter, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if env.fenced {
            self.refuse_waiter(waiter, sink);
            return;
        }
        if self.batcher.would_overflow(bytes) {
            self.close_batch(Close::Full, raw, env, sink);
        }
        let client = matches!(waiter, Waiter::Client(..));
        self.batch_own.observe(&waiter);
        match self.batcher.push_sized(cmd, bytes, waiter) {
            Push::Opened if self.pending.is_empty() && client => self.close_on_step = true,
            Push::Opened if self.pending.is_empty() => self.close_batch(Close::Idle, raw, env, sink),
            Push::Opened => self.close_batch_at(sink.now.plus_us(env.batch_close_us()), sink),
            Push::Added | Push::Kept => {}
            Push::Full => self.close_batch(Close::Full, raw, env, sink),
        }
    }

    /// Add a command nobody waits for to the open batch (`waiter`: what
    /// follows once it applied), using size estimate `bytes`. Alone it starts
    /// no raft round: it leaves with the next command somebody waits for, or
    /// after `COMPANY_US`.
    fn propose_idle_sized(&mut self, cmd: E::Cmd, bytes: usize, waiter: Waiter, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if env.fenced {
            self.refuse_waiter(waiter, sink);
            return;
        }
        if self.batcher.would_overflow(bytes) {
            self.close_batch(Close::Full, raw, env, sink);
        }
        match self.batcher.push_idle_sized(cmd, bytes, waiter) {
            Push::Kept => self.close_batch_at(sink.now.plus_us(COMPANY_US), sink),
            Push::Added | Push::Opened => {}
            Push::Full => self.close_batch(Close::Full, raw, env, sink),
        }
    }

    /// Propose `Import`/`ImportDelta` admin step(s) and close the open batch
    /// immediately: `State` holds one staged import slot, so two distinct
    /// imports must never land in the same Raft `Batch`.
    fn propose_imports(&mut self, admins: impl IntoIterator<Item = Admin>, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        for admin in admins {
            let Some(cmd) = import_cmd(&admin) else { continue };
            self.propose(cmd.into(), Waiter::Admin(admin), raw, env, sink);
        }
        if !self.batcher.is_empty() {
            self.close_batch(Close::Other, raw, env, sink);
        }
    }

    /// Arm the open batch's close timer; one armed before is stale.
    fn close_batch_at(&mut self, at: Mono, sink: &mut Sink<E>) {
        let token = sink.token(tag::TIMER, self.group);
        self.batcher.set_timer(token.seq);
        sink.out.push(Output::SetTimer { token, at });
    }

    /// True if `seq` is the open batch's close timer.
    pub fn is_batch_timer(&self, seq: u64) -> bool {
        self.batcher.is_timer(seq)
    }

    /// The batch close timer fired. Returns false if `seq` is not ours.
    pub fn on_batch_timer(&mut self, seq: u64, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> bool {
        if !self.batcher.is_timer(seq) {
            return false;
        }
        if env.fenced {
            self.refuse_open_batch(sink);
            return true;
        }
        self.close_batch(Close::Window, raw, env, sink);
        true
    }

    /// Submit before polling Ready, including a single idle write.
    pub fn before_step(&mut self, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if self.close_on_step {
            self.close_batch(Close::Idle, raw, env, sink);
        }
    }

    /// Propose the open batch; `Close::Other` even with no commands.
    fn close_batch(&mut self, why: Close, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        self.close_on_step = false;
        if env.fenced {
            self.refuse_open_batch(sink);
            return;
        }
        // The batcher's size estimate: the encoding below then rarely grows
        // its buffer (a batch is up to `batch_close_bytes`).
        let estimate = self.batcher.bytes();
        let taken = if why == Close::Other { Some(self.batcher.take_any(sink.wall_ms)) } else { self.batcher.take(sink.wall_ms) };
        let Some((mut batch, mut waiters)) = taken else { return };
        let own = std::mem::take(&mut self.batch_own);
        let closed = &mut self.stats.closed;
        *match why {
            Close::Idle => &mut closed.idle,
            Close::Window => &mut closed.window,
            Close::Full => &mut closed.full,
            Close::Other => &mut closed.other,
        } += 1;
        // The restore epoch first (`adopt_streams`), then this leader's.
        let epoch = self.epoch_due.filter(|_| !self.old_streams());
        if let Some(term) = epoch {
            batch.cmds.insert(0, E::Cmd::from(CoreCmd::StreamEpoch(StreamEpoch::Start { term })));
            waiters.insert(0, Waiter::Nobody);
        }
        self.propose_batch(batch, waiters, epoch.is_some(), own, estimate, raw, env, sink);
    }

    /// Encode and propose `batch`, splitting multi-command batches that exceed
    /// `RAFT_ENTRY_MAX` so no Raft `MsgAppend` can ever exceed `PEER_FRAME_MAX`.
    #[allow(clippy::too_many_arguments)]
    fn propose_batch(
        &mut self,
        batch: Batch<E::Cmd>,
        mut waiters: Vec<Waiter>,
        has_epoch: bool,
        own: OwnTune,
        estimate: usize,
        raw: &mut Raw,
        env: &mut Env<'_, E>,
        sink: &mut Sink<E>,
    ) {
        let mut data = Vec::with_capacity(estimate.saturating_add(ENTRY_HEADER_BYTES));
        plinth_wire::encode_batch(&batch, E::VERSIONED_BATCHES, &mut data);
        let bytes = data.len();
        if bytes > RAFT_ENTRY_MAX {
            if batch.cmds.len() > 1 {
                let mut left = batch;
                let mid = left.cmds.len() / 2;
                let right_cmds = left.cmds.split_off(mid);
                let right_waiters = waiters.split_off(mid);
                let time = left.time;
                let half = bytes / 2;
                let (left_own, right_own) = if own.is_empty() {
                    (OwnTune::default(), OwnTune::default())
                } else {
                    (OwnTune::of(&waiters), OwnTune::of(&right_waiters))
                };
                self.propose_batch(left, waiters, has_epoch, left_own, half, raw, env, sink);
                self.propose_batch(Batch { time, cmds: right_cmds }, right_waiters, false, right_own, half, raw, env, sink);
                return;
            }
            // A single command exceeds `PEER_FRAME_MAX`: refusing it keeps the
            // group replicating instead of stalling forever on `TooLarge`.
            warn!(self.log, "refusing oversized raft entry"; "group" => self.group.0, "bytes" => bytes, "max" => RAFT_ENTRY_MAX);
            for w in waiters {
                self.finish(w, error_reply::<E>(CoreError::Invalid(format!("entry exceeds peer frame limit ({bytes} > {RAFT_ENTRY_MAX})"))), env.routing, sink);
            }
            return;
        }
        self.stats.batches += 1;
        self.stats.batch_cmds += batch.cmds.len() as u64;
        let before = raw.raft.raft_log.last_index();
        match raw.propose(Vec::new(), data) {
            Ok(()) if raw.raft.raft_log.last_index() > before => {
                if has_epoch {
                    self.epoch_due = None;
                }
                let index = raw.raft.raft_log.last_index();
                self.unapplied_bytes += bytes;
                if !own.is_empty() {
                    self.pending_own.push_back((index, own));
                }
                self.pending.push(index, Pending { term: raw.raft.term, waiters, at: sink.now, committed: None, bytes, batch: Some(batch) });
            }
            _ => {
                // Dropped by raft (leader transfer, or the uncommitted-size
                // cap): the pipeline is full, retry soon.
                let budget = env.cfg.tune.admission_budget_ms;
                self.stats.refused.add_n(Refusal::RaftDropped, waiters.len() as u64);
                for w in waiters {
                    self.finish(w, error_reply::<E>(admission::retry(budget)), env.routing, sink);
                }
            }
        }
    }

    // ----- reads --------------------------------------------------------

    /// A client read (the engine's read requests).
    pub fn client_read(&mut self, c: ClientRef, req: E::Request, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if self.phase != Phase::Serving {
            self.stats.refused.add(Refusal::NotReady);
            sink.replies.push((c, error_reply::<E>(CoreError::NotReady)));
            return;
        }
        if let Err(e) = admission::admit_read(self.reads.len(), env.cfg.tune.admission_budget_ms) {
            self.stats.refused.add(Refusal::ReadQueue);
            sink.replies.push((c, error_reply::<E>(e)));
            return;
        }
        // Reads that the engine tracks make a key hot (filled in the read cache).
        let now = self.batcher.stamp(sink.wall_ms);
        self.state.note_read(&req, now);
        self.lease_wanted = true;
        if self.lease_holds(raw, sink.now) {
            // Its read index is the commit index now, as a follower's ask
            // gets (`on_ask`): served at once if applied, else after the
            // apply (`run_reads`), with no round.
            let index = raw.raft.raft_log.committed;
            if index < self.next_apply {
                self.serve_read(c, req, raw, env, sink);
            } else {
                self.reads.waiting.push_back((index, sink.now, c, Asked::Read(req)));
            }
            return;
        }
        // It joins the round the group starts at the end of this turn.
        self.reads.queued.push((c, Asked::Read(req)));
    }

    /// A configuration change was proposed: drop any read lease from before
    /// it and advance the epoch so in-flight ReadIndex rounds cannot renew it.
    pub(crate) fn on_conf_proposed(&mut self) {
        self.lease_until = Mono(0);
        self.conf_epoch = self.conf_epoch.wrapping_add(1);
    }

    /// A configuration change applied (`joint`: still in a joint
    /// configuration): drop any read lease from the previous voter set and
    /// advance the epoch so rounds started before it cannot renew the lease.
    pub(crate) fn on_conf_change(&mut self, joint: bool) {
        self.lease_until = Mono(0);
        self.conf_joint = joint;
        self.conf_epoch = self.conf_epoch.wrapping_add(1);
    }

    /// Whether this member may hold or renew a lease: still raft's
    /// leader in our term and a voter, with no pending or joint
    /// configuration change and no leadership transfer in the term. The
    /// transferee campaigns past the followers' vote fence, even on a
    /// `MsgTimeoutNow` that arrives after the transfer was aborted here, so
    /// one transfer ends leases for the whole term. Checked on raft itself:
    /// it may have stepped down in this turn before the group drops the
    /// leader.
    fn lease_allowed(&self, raw: &Raw) -> bool {
        let r = &raw.raft;
        self.lease_ns.is_some()
            && r.state == StateRole::Leader
            && r.term == self.term
            && r.promotable()
            && r.lead_transferee.is_none()
            && !r.timeout_now_sent
            && !r.has_pending_conf()
            && !self.conf_joint
            && !r.prs().conf().auto_leave()
    }

    /// Whether a read arriving at `now` takes its read index from the
    /// lease. A lease exists only once a round of this term ended, and raft
    /// drops rounds until it committed an entry of this term, so the commit
    /// index then covers every earlier leader's entries. `now` is when the
    /// input that brought the read began, after the read arrived.
    fn lease_holds(&self, raw: &Raw, now: Mono) -> bool {
        now < self.lease_until && self.lease_allowed(raw)
    }

    /// A quorum answered a round sent at `at`: each of them heard us at or
    /// after `at` and ignores other candidates' votes for longer than a
    /// lease from then (`group::lease_ns`), so no other leader can be
    /// elected before `at` plus a lease.
    fn renew_lease(&mut self, at: Mono, raw: &Raw) {
        if let (Some(ns), true) = (self.lease_ns, self.lease_allowed(raw)) {
            self.lease_until = self.lease_until.max(Mono(at.0.saturating_add(ns)));
        }
    }

    /// While reads arrive, renew the lease once half of it is left, by an
    /// empty round when none is out (a read round renews it too). A group
    /// nobody reads sends none.
    fn keep_lease(&mut self, raw: &mut Raw, sink: &mut Sink<E>) {
        let Some(ns) = self.lease_ns else { return };
        if !self.lease_wanted || !self.reads.rounds.is_empty() || !self.lease_allowed(raw) {
            return;
        }
        if self.lease_until.since(sink.now) > ns / 2 {
            return;
        }
        self.lease_wanted = false;
        self.send_round(raw, sink);
    }

    /// Start a round for the queued reads, if any, whether or not other
    /// rounds are out (no read waits for an earlier round to end).
    pub fn start_round(&mut self, raw: &mut Raw, sink: &mut Sink<E>) {
        if !self.reads.queued.is_empty() || !self.asks.is_empty() {
            self.send_round(raw, sink);
        }
    }

    /// Send a ReadIndex round with the queued reads and followers' asks
    /// (none: a lease renewal).
    fn send_round(&mut self, raw: &mut Raw, sink: &mut Sink<E>) {
        let ctx = sink.next_id();
        raw.read_index(ctx.to_le_bytes().to_vec());
        let reqs = std::mem::take(&mut self.reads.queued);
        let asks = std::mem::take(&mut self.asks);
        let lease_epoch = self.lease_allowed(raw).then_some(self.conf_epoch);
        self.reads.push_round_for_lease(ctx, RoundWait { reqs, asks, at: sink.now }, lease_epoch);
    }

    /// A ReadIndex round finished: its reads wait for the index, and the
    /// followers that asked hear it.
    pub fn on_read_state(&mut self, rs: ReadState, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let Ok(ctx) = <[u8; 8]>::try_from(rs.request_ctx.as_slice()).map(u64::from_le_bytes) else { return };
        let mut asks = Vec::new();
        let Some((at, lease_epoch)) = self.reads.end_round_with_epoch(ctx, rs.index, sink.now, &mut asks) else { return };
        if lease_epoch == Some(self.conf_epoch) {
            self.renew_lease(at, raw);
        }
        self.answer_asks(asks, rs.index, raw, sink);
        self.run_reads(raw, env, sink);
    }

    fn run_reads(&mut self, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if self.phase != Phase::Serving || self.reads.waiting.is_empty() {
            return;
        }
        let applied = self.next_apply - 1;
        // A read whose index is not applied yet stops the walk: never served
        // early, even if an index were ever out of order behind it.
        while self.reads.waiting.front().is_some_and(|(i, _, _, _)| *i <= applied) {
            let Some((_, _, c, asked)) = self.reads.waiting.pop_front() else { break };
            if self.follow.is_some() {
                self.stats.follower_reads += 1;
            }
            match asked {
                Asked::Read(req) => self.serve_read(c, req, raw, env, sink),
                Asked::Answered(r) => sink.replies.push((c, r)),
            }
        }
    }

    /// Answer a read whose read index is applied: from the engine's read
    /// cache, or by a query (after the fill query the engine asks for, if
    /// any: a fill is optional work).
    fn serve_read(&mut self, c: ClientRef, req: E::Request, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if Self::evicting() {
            match self.request_units(&req, env.disk, sink) {
                Missing::None => {}
                Missing::Wait(p) => return self.unit_waiters.push((p, UnitWaiter::Read(c, req))),
                Missing::Refused(why) => return self.units_refused(c, why, sink),
            }
        }
        // A follower's clock is the leader's answer and the applied batches:
        // never its own wall clock.
        let now = self.batcher.stamp(if self.follow.is_some() { 0 } else { sink.wall_ms });
        let (group, routing) = (self.group, &*env.routing);
        let ours = |v: VShardId| routing.group_of(v) == Some(group);
        let reads_wait = env.disk.slots.queued() > 0;
        let (req, then) = match E::read(&self.state, env.cache, group, req, now, &env.cfg.tune, reads_wait, ours) {
            ReadStep::Hit(r) => {
                sink.replies.push((c, r));
                return;
            }
            ReadStep::Ask { req, then, fill } => {
                if let Some((page, fill)) = fill {
                    let q = self.state.query(&page);
                    self.fill_queried(q, fill, raw, env, sink);
                }
                (req, then)
            }
        };
        let q = self.state.query(&req);
        self.queried(q, c, Cost::default(), then, raw, env, sink);
    }

    /// A fill query's result: the engine fills its cache from the answer.
    /// A fill is optional work: a round whose reads would wait in the disk
    /// queue drops the fill.
    fn fill_queried(&mut self, q: Queried<E>, then: E::Then, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        match q {
            Queried::Reply(r) => {
                // A fill's own answer goes to no client.
                let _ = E::read_answered(&self.state, env.cache, self.group, then, r);
            }
            Queried::NeedRead { reads, cont } => {
                if !env.disk.slots.free_now(reads.len()) {
                    E::read_dropped(env.cache, self.group, then);
                    return;
                }
                if let Some(done) = self.prepares.start(reads, cont, ReadFor::Fill(then), Round::First, &self.writer, env.disk, sink) {
                    self.read_done(done, raw, env, sink);
                }
            }
        }
    }

    /// A query's answer, or its next round of reads (`cost`: what it read
    /// so far; a query that read the disk counts in the cold-read stats).
    #[allow(clippy::too_many_arguments)] // the query, what it is for, and the leader's context
    fn queried(&mut self, q: Queried<E>, c: ClientRef, mut cost: Cost, then: E::Then, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if env.fenced {
            E::read_dropped(env.cache, self.group, then);
            sink.replies.push((c, error_reply::<E>(CoreError::NotReady)));
            return;
        }
        match q {
            Queried::Reply(r) => {
                if cost.rounds > 0 {
                    self.stats.cold_read(cost.reads, cost.rounds);
                }
                let r = E::read_answered(&self.state, env.cache, self.group, then, r);
                sink.replies.push((c, r));
            }
            Queried::NeedRead { reads, cont } => {
                let round = if cost.rounds == 0 { Round::First } else { Round::Later };
                cost.reads = cost.reads.saturating_add(u32::try_from(reads.len()).unwrap_or(u32::MAX));
                cost.rounds = cost.rounds.saturating_add(1);
                if let Some(done) = self.prepares.start(reads, cont, ReadFor::Query(c, cost, then), round, &self.writer, env.disk, sink) {
                    self.read_done(done, raw, env, sink);
                }
            }
        }
    }

    fn read_done(&mut self, done: ReadDone<ReadFor<E::Then>, Continuation<E>>, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let ReadDone { purpose, cont, reads, result } = done;
        let data = match result {
            Ok(d) => d,
            Err(why) => {
                if env.fenced {
                    self.drop_read_fenced(purpose, env, sink);
                    return;
                }
                // Busy and Expired are load (the engine's read queue is
                // full or past capacity, or no descriptor came free), Away
                // a file on its way from S3: counted, not logged; the
                // client waits about as long as the queue holds a job
                // before asking again.
                let (refusal, retry_ms) = match why {
                    ReadFail::Busy => (Refusal::ReadQueue, READ_QUEUE_WAIT_MS),
                    ReadFail::Expired => (Refusal::ReadExpired, READ_QUEUE_WAIT_MS),
                    ReadFail::Away => (Refusal::Download, READ_QUEUE_WAIT_MS),
                    ReadFail::Io(why) => {
                        warn!(self.log, "disk read failed"; "group" => self.group.0, "error" => why);
                        (Refusal::ReadFailed, env.cfg.tune.admission_budget_ms)
                    }
                };
                let retry = admission::retry(retry_ms);
                match purpose {
                    ReadFor::Prepare(w, _) => {
                        self.stats.refused.add(refusal);
                        self.finish(w, error_reply::<E>(retry), env.routing, sink);
                    }
                    ReadFor::Query(c, _, then) => {
                        E::read_dropped(env.cache, self.group, then);
                        self.stats.refused.add(refusal);
                        sink.replies.push((c, error_reply::<E>(retry)));
                    }
                    ReadFor::Fill(then) => E::read_dropped(env.cache, self.group, then),
                    ReadFor::Repair => self.repairs = self.repairs.saturating_sub(1),
                    // The next tick asks again.
                    ReadFor::Timer(timer) => {
                        self.timers.remove(&timer);
                    }
                    ReadFor::Delivery(stream, _) => {
                        let applied = self.state.inbound_applied(stream);
                        if let Some(to) = self.inbound.read_failed(stream, applied) {
                            // The whole stream waits. Silence made the
                            // source time out and move away from a healthy
                            // leader; `Resume` would resend at once into
                            // the same full queue, or the same bad file.
                            sink.peer.push((to, PeerMsg::Paused { stream, ms: outbox::LOAD_PAUSE_MS }));
                        }
                    }
                }
                return;
            }
        };
        self.read_continue(purpose, cont, (reads, data), raw, env, sink);
    }

    /// Drop an in-flight read completion because the engine fenced itself.
    fn drop_read_fenced(&mut self, purpose: ReadFor<E::Then>, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        match purpose {
            ReadFor::Prepare(w, _) => self.refuse_waiter(w, sink),
            ReadFor::Query(c, _, then) => {
                E::read_dropped(env.cache, self.group, then);
                sink.replies.push((c, error_reply::<E>(CoreError::NotReady)));
            }
            ReadFor::Fill(then) => E::read_dropped(env.cache, self.group, then),
            ReadFor::Repair => self.repairs = self.repairs.saturating_sub(1),
            ReadFor::Timer(timer) => {
                self.timers.remove(&timer);
            }
            ReadFor::Delivery(stream, _) => {
                let applied = self.state.inbound_applied(stream);
                let _ = self.inbound.read_failed(stream, applied);
            }
        }
    }

    /// A step's reads are back: continue it, once the units it reads are
    /// in RAM (`Unit::EVICT`; else it waits for them and runs here again).
    pub(super) fn read_continue(&mut self, purpose: ReadFor<E::Then>, cont: Continuation<E>, got: Got, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if env.fenced {
            for b in got.1 {
                plinth_core::buf::recycle(b);
            }
            self.drop_read_fenced(purpose, env, sink);
            return;
        }
        if Self::evicting() {
            if let Some(p) = self.cont_units(&cont, env.disk, sink) {
                self.unit_waiters.push((p, UnitWaiter::Cont(purpose, cont, got)));
                return;
            }
        }
        let (reads, data) = got;
        env.disk.begin_step(reads, sink);
        self.read_step(purpose, cont, data, raw, env, sink);
        env.disk.end_step(sink);
    }

    fn read_step(&mut self, purpose: ReadFor<E::Then>, cont: Continuation<E>, data: Vec<Vec<u8>>, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        match purpose {
            ReadFor::Prepare(w, prepared_next) => {
                let p = self.state.prepare_continue(cont, data);
                self.prepared_at(p, w, prepared_next, Round::Later, raw, env, sink);
            }
            ReadFor::Query(c, cost, then) => {
                let q = self.state.query_continue(cont, data);
                self.queried(q, c, cost, then, raw, env, sink);
            }
            ReadFor::Fill(then) => {
                let q = self.state.query_continue(cont, data);
                self.fill_queried(q, then, raw, env, sink);
            }
            ReadFor::Repair => {
                self.repairs = self.repairs.saturating_sub(1);
                let p = self.state.due_continue(cont, data);
                self.repaired(p, raw, env, sink);
            }
            ReadFor::Timer(timer) => {
                let p = self.state.due_continue(cont, data);
                self.timer_step(timer, p, raw, env, sink);
            }
            ReadFor::Delivery(stream, seq) => {
                let prep = outbox::from_prepared(self.state.prepare_delivery_continue(cont, data));
                let mut acts = std::mem::take(&mut self.in_acts);
                self.inbound.resolved(stream, seq, prep, &self.state, &mut acts);
                self.in_actions(&mut acts, Some((stream, seq)), raw, env, sink);
                self.in_acts = acts;
            }
        }
    }

    // ----- delivery streams ---------------------------------------------

    /// A delivery-stream frame for a stream this group is the source or the
    /// destination of.
    pub fn on_peer(&mut self, from: NodeId, msg: PeerFrame<E>, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if self.phase != Phase::Serving {
            // Not loaded yet: the source resends after its timeout.
            self.unserved_frames = self.unserved_frames.saturating_add(1);
            return;
        }
        match msg {
            PeerMsg::Deliveries { stream, acked, epoch, bases, entries, skipped, .. } => {
                self.on_deliveries(from, stream, (acked, epoch, &bases), (entries, skipped), raw, env, sink)
            }
            PeerMsg::Ack { stream, applied, epoch, bounced, moved, owners, .. } => {
                // A destination of another DC: it leads the group, and names
                // the groups serving its bounced vshards now, learned before
                // the bounce is requeued.
                if stream.dst_dc != env.routing.my_dc() {
                    env.routing.learned.set_leader(stream.dst_group, from);
                    let changed = env.routing.learned.learn(stream.dst_dc, &owners);
                    if changed {
                        self.requeue_now = true;
                    }
                    if !bounced.is_empty() {
                        env.routing.learned.bounced(changed);
                    }
                }
                let current = self.source_epoch(raw, env, sink);
                // Bounced entries wait to be sent again.
                let awaited = !bounced.is_empty() || !moved.is_empty();
                let est = ack_cmd_bytes(&bounced, &moved);
                if let Some(cmd) = self.outbox.on_ack(stream, epoch, current, applied, bounced, moved) {
                    let bytes = E::cmd_bytes(&cmd).max(est);
                    let waiter = Waiter::Recorded(stream);
                    if awaited {
                        self.propose_sized(cmd, bytes, waiter, raw, env, sink);
                    } else {
                        self.propose_idle_sized(cmd, bytes, waiter, raw, env, sink);
                    }
                }
                self.pump(env, sink);
            }
            // A `Restored`'s restores were noted by the node
            // (`Node::learn_restores`): `check_restores` retargets the
            // stream; until then it is refused as by `NotHere`.
            PeerMsg::NotHere { stream } | PeerMsg::Restored { stream, .. } => {
                let sent_to = self.outbox.on_not_here(stream, sink.now);
                // Only a refusal by the member we target moves the target,
                // once (see `Routing::rotate_from`).
                env.routing.rotate_from(stream.dst_group, from);
                // Of another DC: the next frame goes through a front door, the
                // next one if a door passed this one on to nobody who leads.
                env.routing.learned.leader_failed(stream.dst_group, from);
                if let Some(door) = sent_to {
                    env.routing.learned.door_refused(stream.dst_dc, door);
                }
            }
            PeerMsg::Paused { stream, ms } => {
                if stream.dst_dc != env.routing.my_dc() {
                    env.routing.learned.set_leader(stream.dst_group, from);
                }
                // The leader is right but busy: same member later.
                self.outbox.on_paused(stream, ms, sink.now);
            }
            // Only a destination in our epoch (another's mark may count
            // entries of a lost window).
            PeerMsg::Resume { stream, applied, epoch } => {
                if epoch == self.source_epoch(raw, env, sink) {
                    self.outbox.on_resume(stream, applied);
                    self.pump(env, sink);
                }
            }
            PeerMsg::DrainQuery { unit, asker, ctx, .. } => self.ask(Ask { from, what: Question::Drained { unit, asker, ctx } }, raw, sink),
            PeerMsg::Drained { unit, ctx, drained, let_go, .. } => {
                let Some(&(group, want_ctx)) = self.drain_ctx.get(&unit) else { return };
                if ctx != want_ctx {
                    return;
                }
                // An old group of another DC answered from its leader: the
                // next question goes there direct.
                let me = env.routing.my_dc();
                if group.dc().is_some_and(|dc| dc != me) {
                    env.routing.learned.set_leader(group, from);
                }
                self.drain_asked.retain(|(u, _, _)| *u != unit);
                // The move is over, and the step that served the key here was
                // lost with the group this one is restored from.
                if let Some(step) = self.state.end_import(unit).filter(|_| let_go) {
                    self.propose(E::Cmd::from(CoreCmd::Move(step)), Waiter::Nobody, raw, env, sink);
                }
                if drained && !self.drained.contains(&unit) {
                    self.drained.push(unit);
                    self.requeue_now = true;
                }
            }
            // A front door named new groups for vshards held here (the
            // node learned them, `Node::peer_msg`): the entries held for
            // them are requeued at once, every vshard it names, though a
            // small table may keep only some.
            PeerMsg::Located { dc, ref owners, .. } => self.requeue(false, Some((dc, owners)), raw, env, sink),
            // The node handles these (`Group::on_durable`, front doors,
            // `Group::on_follower_msg`).
            PeerMsg::Hello { .. }
            | PeerMsg::Raft { .. }
            | PeerMsg::Durable { .. }
            | PeerMsg::Locate { .. }
            | PeerMsg::Standby { .. }
            | PeerMsg::Beat { .. }
            | PeerMsg::Forward { .. }
            | PeerMsg::ReadAsk { .. }
            | PeerMsg::ReadAnswer { .. }
            | PeerMsg::ReadRefused { .. }
            | PeerMsg::MemberAsk { .. }
            | PeerMsg::Member { .. }
            | PeerMsg::NotMember { .. }
            | PeerMsg::LoadAsk { .. }
            | PeerMsg::LoadsAlone { .. }
            | PeerMsg::Follow { .. } => {}
        }
    }

    /// Acknowledge inbound `stream` to `to`: at once, or gated once a quorum holds the state applied so far on disk,
    /// with the mark the stream has now (`AckGate`).
    fn send_ack(&mut self, to: NodeId, stream: StreamKey, routing: &crate::routing::Routing, sink: &mut Sink<E>) {
        let Some(gate) = self.acks.as_mut() else {
            sink.peer.push((to, self.ack_msg(stream, None, routing)));
            return;
        };
        let (applied, epoch) = (self.state.inbound_applied(stream), self.state.inbound_epoch(stream));
        gate.wait(GatedAck { index: self.state.applied().0, stream, to, applied, epoch });
    }

    /// The acknowledgement of inbound `stream`: its applied mark (at most
    /// `upto`) and epoch, with the entries bounced here that the source has
    /// not recorded, up to the mark.
    /// A source of another DC also hears, for each bounced vshard
    /// another group of this DC serves now, that group (`owners`): it holds
    /// no map of this DC. Empty (no allocation) for most acks.
    fn ack_msg(&self, stream: StreamKey, upto: Option<StreamSeq>, routing: &crate::routing::Routing) -> PeerMsg<<E as Engine>::Item> {
        let (mut applied, mut bounced) = self.state.inbound_ack(stream, self.inbound.recorded(stream), ACK_BOUNCED_BYTES_MAX);
        if let Some(upto) = upto.filter(|u| *u < applied) {
            applied = upto;
            bounced.retain(|e| e.seq <= upto);
        }
        let moved = self.state.moved_units(&bounced);
        let epoch = self.state.inbound_epoch(stream);
        let (owners, restores) = if stream.src_dc != routing.my_dc() && !bounced.is_empty() {
            routing.owners_with_restores(bounced.iter().map(|e| e.key.vshard()), Some(stream.dst_group), plinth_wire::RESTORES_MAX, false)
        } else {
            (Vec::new(), Vec::new())
        };
        PeerMsg::Ack { stream, applied, epoch, bounced, moved, owners, restores }
    }

    /// Propose a `StreamEpoch::Retarget` for every group newly known as
    /// restored (`Routing::restored_gen`) that the state does not know as
    /// such, behind everything proposed so far: every entry made before goes
    /// to the old group and is renamed with it, and every entry made after is
    /// held until the retarget applied (`retargeting`). Also if the state
    /// does not name the old group: a later leader may not know of the
    /// restore, and would send to it. Called before each command's
    /// destinations are filled in (`fill_groups`), and by the tick.
    /// O(restored groups), only when a restore is learned of.
    fn check_restores(&mut self, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let gen = env.routing.restored_gen();
        if gen == self.restored_seen {
            return;
        }
        self.restored_seen = gen;
        for (from, to) in env.routing.restores() {
            if from != self.group && !self.retargeting.contains(&(from, to)) && !self.state.has_replaced(from) {
                self.retargeting.push((from, to));
                self.propose_retarget(from, to, raw, env, sink);
            }
        }
    }

    /// Fill in the groups `cmd` sends to, behind the retargets of all restores
    /// known by now.
    fn fill_groups(&mut self, cmd: &mut E::Cmd, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        self.check_restores(raw, env, sink);
        fill_groups(&self.state, cmd, env.routing, &self.retargeting);
    }

    fn propose_retarget(&mut self, from: GroupId, to: GroupId, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let cmd = E::Cmd::from(CoreCmd::StreamEpoch(StreamEpoch::Retarget { from, to }));
        self.propose(cmd, Waiter::Nobody, raw, env, sink);
    }

    /// A restored group may hold vshards that the old one gave to others
    /// after the state it was restored from: the map names another group at
    /// an epoch above the one here. Their moves are over, so no step comes
    /// for them any more: this leader freezes them, and nothing reaches the old
    /// copies before that applied (`unsettled`). It lets none go by itself: the
    /// new group may have lost its copy, and this is the last one then
    /// (`GroupStatus::strays`). Looked for again every second (`again`): the map
    /// may be from before a move, and raft may drop a freeze.
    fn freeze_strays(&mut self, again: bool, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let propose = again || !self.strays_seen || self.map_behind;
        self.strays_seen = true;
        self.strays.clear();
        let old = self.state.feed_history().restored();
        if old.is_empty() && env.routing.known() {
            for (v, status, here) in self.state.vshards() {
                if status == UnitStatus::Inactive && env.routing.owner_entry(v).is_some_and(|o| o.group != self.group && o.epoch.0 > here) {
                    self.strays.push(v);
                }
            }
        }
        if old.is_empty() {
            return;
        }
        self.map_behind = !env.routing.known();
        let mut steps = Vec::new();
        for (v, status, here) in self.state.vshards() {
            let (served, named) = (status == UnitStatus::Active, env.routing.group_of(v));
            if named.is_some_and(|g| old.iter().any(|r| r.group == g) || (g != self.group && env.routing.successor(g) == self.group)) {
                self.map_behind |= served;
                continue;
            }
            let Some(o) = env.routing.owner_entry(v).filter(|o| o.group != self.group && o.epoch.0 > here) else { continue };
            self.strays.push(v);
            if served {
                steps.push(MoveCmd::FreezeStray { unit: MoveUnit::VShard(v), epoch: o.epoch.0 });
            }
        }
        self.stray_served = !steps.is_empty();
        for step in steps.into_iter().filter(|_| propose) {
            self.propose(E::Cmd::from(CoreCmd::Move(step)), Waiter::Nobody, raw, env, sink);
        }
    }

    /// The tick's part: retargets that applied end their hold; once a
    /// second (`again`) the others are proposed again, in case raft dropped
    /// them (a second retarget changes nothing).
    fn retarget_tick(&mut self, again: bool, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        self.check_restores(raw, env, sink);
        if self.retargeting.is_empty() {
            return;
        }
        let state = &self.state;
        let before = self.retargeting.len();
        self.retargeting.retain(|(from, _)| !state.has_replaced(*from));
        if self.retargeting.len() < before {
            self.requeue_now = true;
        }
        if again {
            for (from, to) in self.retargeting.clone() {
                self.propose_retarget(from, to, raw, env, sink);
            }
        }
    }

    /// Whether this group, restored from an older copy, may still serve what
    /// another one has by now. What a delivery or a timer did to that would go
    /// with it, so all of them wait: for the map to give this group the old
    /// one's vshards (before that the restore freezes the keys on their way to
    /// another DC, and a move from the old group may still be committed), then
    /// for the freeze of the strays (`freeze_strays`).
    fn unsettled(&self) -> bool {
        self.map_behind || self.stray_served || (!self.strays_seen && !self.state.feed_history().restored().is_empty())
    }

    /// Whether a delivery on `stream` must wait: from a group restored as
    /// another (it sends nothing any more: a late frame would open its
    /// stream again from 0), or on a stream not known here from a group
    /// whose voters are not known yet or that was restored from one this
    /// group's state still takes for alive (its `Retarget` has not applied:
    /// the frame would open the stream at 0 and apply again what the old
    /// stream applied). A restored group waits with all while it is
    /// `unsettled`. The source sends again after its timeout.
    fn delivery_waits(&self, stream: StreamKey, env: &Env<'_, E>) -> bool {
        if self.unsettled() {
            return true;
        }
        let (routing, src) = (&env.routing, stream.src_group);
        let restores = routing.any_restored();
        if restores && routing.is_restored(src) {
            return true;
        }
        if self.state.has_inbound(stream) {
            return false;
        }
        // A source of another DC has no members here: only this DC's are
        // checked for a route.
        let unknown = stream.src_dc == routing.my_dc() && routing.target(src).is_none();
        unknown || (restores && routing.restored_into(src).any(|g| !self.state.has_replaced(g)))
    }

    /// The source epoch an ack or resume must be of: this leader's own
    /// once its start is due or in flight, as the ack's `DeliveryAck`
    /// applies after the start (one of the older epoch is then ignored,
    /// and its entries would wait for ever). An older one changes nothing
    /// here: the source resends after its timeout, in our epoch once the
    /// start applied. A start still due opens a batch now, so an idle
    /// leader does not wait for client traffic to start it (an idle group
    /// proposes that batch at once; `close_batch` still puts one in front,
    /// the second start of an epoch changes nothing, and `epoch_due` stays
    /// until a batch is taken by raft).
    fn source_epoch(&mut self, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> SourceEpoch {
        if let Some(term) = self.epoch_due.filter(|_| self.batcher.is_empty()) {
            let cmd = E::Cmd::from(CoreCmd::StreamEpoch(StreamEpoch::Start { term }));
            self.propose(cmd, Waiter::Nobody, raw, env, sink);
        }
        self.state.outbox_epoch_in(self.epoch_start)
    }

    #[allow(clippy::too_many_arguments)]
    fn on_deliveries(
        &mut self,
        from: NodeId,
        stream: StreamKey,
        (acked, epoch, bases): (StreamSeq, SourceEpoch, &[(SourceEpoch, StreamSeq)]),
        (entries, skipped): (Vec<StreamEntry<<E as Engine>::Item>>, Vec<StreamSeq>),
        raw: &mut Raw,
        env: &mut Env<'_, E>,
        sink: &mut Sink<E>,
    ) {
        // Keys and vshards not served here are the state's to bounce; a
        // stream into another group is a routing mistake of the source.
        if stream.dst_dc != env.routing.my_dc() || stream.dst_group != self.group {
            sink.peer.push((from, PeerMsg::NotHere { stream }));
            return;
        }
        if self.delivery_waits(stream, env) {
            return;
        }
        let mut acts = std::mem::take(&mut self.in_acts);
        self.inbound.set_hold(admission::hold_background(&self.load(env)));
        self.inbound.on_deliveries(stream, acked, epoch, bases, entries, skipped, from, &self.state, &mut acts);
        self.in_actions(&mut acts, None, raw, env, sink);
        self.in_acts = acts;
    }

    /// Carry out `acts`, leaving it empty (callers take `in_acts` and put it
    /// back; a nested call, for a read that finished at once, uses a new
    /// one). `resolving`: the delivery entry whose read just finished; a
    /// read for it again is a later round.
    fn in_actions(
        &mut self,
        acts: &mut Vec<InAction<State<E>>>,
        resolving: Option<(StreamKey, StreamSeq)>,
        raw: &mut Raw,
        env: &mut Env<'_, E>,
        sink: &mut Sink<E>,
    ) {
        for a in acts.drain(..) {
            match a {
                InAction::Load { stream, key } => self.delivery_unit(stream, key, raw, env, sink),
                InAction::Propose { stream, seq, mut cmd } => {
                    self.stats.delivers += 1;
                    self.stats.delivered += cmd.delivery().map_or(1, |d| d.count());
                    // A delivery may send others on in its turn.
                    self.fill_groups(&mut cmd, raw, env, sink);
                    self.propose(cmd, Waiter::Deliver { stream, seq }, raw, env, sink)
                }
                // Always sent: a duplicate's re-ack replaces an ack the
                // source may have lost. The state's mark and bounced
                // entries, not the action's: they are what was consumed.
                InAction::Ack { to, stream, .. } => self.send_ack(to, stream, env.routing, sink),
                InAction::Resume { to, stream, applied } => {
                    sink.peer.push((to, PeerMsg::Resume { stream, applied, epoch: self.state.inbound_epoch(stream) }));
                }
                InAction::Rebase { stream, epoch, base } => {
                    let cmd = E::Cmd::from(CoreCmd::StreamEpoch(StreamEpoch::Rebase { stream, epoch, base }));
                    self.propose(cmd, Waiter::Rebase(stream), raw, env, sink);
                }
                InAction::Raise { stream, applied } => {
                    let cmd = E::Cmd::from(CoreCmd::StreamEpoch(StreamEpoch::Raise { stream, applied }));
                    self.propose(cmd, Waiter::Raise(stream), raw, env, sink);
                }
                InAction::NotHere { to, stream } => sink.peer.push((to, PeerMsg::NotHere { stream })),
                InAction::Paused { to, stream, ms } => sink.peer.push((to, PeerMsg::Paused { stream, ms })),
                InAction::Read { stream, seq, reads, cont } => {
                    self.stats.delivery_reads += reads.len() as u64;
                    let round = if resolving == Some((stream, seq)) { Round::Later } else { Round::First };
                    if let Some(done) = self.writes.start(reads, cont, ReadFor::Delivery(stream, seq), round, &self.writer, env.disk, sink) {
                        self.read_done(done, raw, env, sink);
                    }
                }
            }
        }
    }

    /// Send outbox entries the windows allow.
    fn pump(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if self.phase != Phase::Serving || env.fenced || !env.routing.known() || !self.outbox.has_ready() {
            return;
        }
        for (stream, entries) in self.outbox.pump(&self.state, sink.now) {
            self.send_frame(stream, entries, env, sink);
        }
        for (stream, from, read) in self.outbox.take_reads() {
            if let Some(done) = self.spill_reads.start(vec![read], (), SpillFor::Stream(stream, from), Round::First, &self.writer, env.disk, sink) {
                self.spill_done(done, env, sink);
            }
        }
        if self.outbox.has_ready() {
            sink.wake = true;
        }
    }

    fn send_frame(&mut self, stream: StreamKey, mut entries: Vec<StreamEntry<<E as Engine>::Item>>, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let (target, via_door) = route(stream.dst_dc, stream.dst_group, env, sink);
        self.outbox.sent_to(stream, target);
        // No route yet: the resend timer retries once the members (or
        // the DC's front doors) are known.
        if let Some(to) = target {
            // Older entries a newer one of the frame replaces go as
            // skipped sequences (`Item::merge_key`).
            let skipped = self.outbox.merge(&mut entries);
            self.stats.skipped += skipped.len() as u64;
            let acked = self.outbox.named_mark(stream).unwrap_or_else(|| self.state.outbox_acked(stream));
            let (epoch, bases) = (self.state.outbox_epoch(), self.state.outbox_bases(stream));
            // To another DC a restored group names what it replaces
            // (none of this DC's groups restored: no allocation).
            let restores = if stream.dst_dc == env.routing.my_dc() { Vec::new() } else { env.routing.restores_into(&[self.group]) };
            let frame = PeerMsg::Deliveries { stream, acked, epoch, bases, entries, skipped, restores };
            sink.peer.push((to, through_door(via_door, frame, env)));
        }
    }

    /// A read of outbox records finished: send what a stream's holds, or
    /// keep held entries for the next `Requeue`.
    fn spill_done(&mut self, done: ReadDone<SpillFor, ()>, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let ReadDone { purpose, reads, result, .. } = done;
        if env.fenced {
            if let Ok(data) = result {
                for b in data {
                    plinth_core::buf::recycle(b);
                }
            }
            match purpose {
                SpillFor::Stream(stream, _) => self.outbox.cancel_spill_read(stream),
                SpillFor::Held(_) => self.held_back = HeldBack::Idle,
            }
            return;
        }
        // Refused under load: that says nothing of the records.
        let refused = matches!(result, Err(ReadFail::Busy | ReadFail::Expired));
        let data = match result {
            Ok(data) => Some(data),
            // Read again later either way.
            Err(ReadFail::Busy | ReadFail::Expired | ReadFail::Away) => None,
            Err(ReadFail::Io(why)) => {
                warn!(self.log, "outbox read failed"; "group" => self.group.0, "error" => why);
                None
            }
        };
        let (stream, from) = match purpose {
            SpillFor::Stream(stream, from) => (stream, from),
            SpillFor::Held(read) => {
                match data {
                    Some(data) => {
                        self.requeue_now = true;
                        self.held_back = HeldBack::Read { read, reads, data };
                    }
                    None => {
                        if !refused {
                            let _ = self.state.requeue_records(&mut self.held_turns, read, None, |_, _| None);
                        }
                        self.held_back = HeldBack::Idle;
                    }
                }
                return;
            }
        };
        env.disk.begin_step(reads, sink);
        let bytes = data.and_then(|mut data| data.pop());
        let entries = self.outbox.on_spill_read(stream, from, bytes.as_deref(), &self.state, sink.now);
        env.disk.end_step(sink);
        if let Some(entries) = entries {
            self.send_frame(stream, entries, env, sink);
        }
        if let Some(b) = bytes {
            plinth_core::buf::recycle(b);
        }
        if self.outbox.has_ready() {
            sink.wake = true;
        }
    }

    // ----- timers -------------------------------------------------------

    /// Periodic leader work (every Raft tick). `trim_due` is true about
    /// once per second.
    pub fn tick(&mut self, raw: &mut Raw, trim_due: bool, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        self.retry_fetches(sink);
        self.retry_sweep(env, sink);
        self.writer.retry_opens(sink);
        self.prepares.retry_opens(&self.writer, env.disk, sink);
        self.writes.retry_opens(&self.writer, env.disk, sink);
        self.spill_reads.retry_opens(&self.writer, env.disk, sink);
        self.loads.retry_opens(env.disk, sink);
        self.feed_tick(env, sink);
        if self.phase != Phase::Serving {
            if trim_due && self.phase == Phase::Replaying && self.next_apply > self.ready_at && self.old_streams() {
                self.adopt_streams(raw, env, sink);
            }
            return;
        }
        if !env.routing.known() {
            return;
        }
        self.tell_gate(raw, env, sink.now);
        self.expire_rounds(raw, env, sink);
        self.retarget_tick(trim_due, raw, env, sink);
        if trim_due || !self.strays_seen || self.unsettled() {
            self.freeze_strays(trim_due, raw, env, sink);
        }
        for (stream, to) in self.outbox.tick(sink.now, &self.state) {
            let Some(to) = to else { continue };
            if stream.dst_dc == env.routing.my_dc() {
                env.routing.rotate_from(stream.dst_group, to);
            } else {
                remote_failed(stream.dst_dc, stream.dst_group, to, env, sink);
            }
        }
        self.inbound_tick(raw, env, sink);
        if trim_due || self.requeue_now {
            self.requeue(trim_due, None, raw, env, sink);
        }
        self.locate(env, sink);
        if trim_due {
            self.forget_streams(raw, env, sink);
        }
        self.fire_timers(raw, env, sink);
        self.repair(raw, env, sink);
        self.request_peer_snapshots(raw);
        self.fill_past(raw, env, sink);
        self.maybe_snapshot(raw, env, sink);
        self.adopt_waiting(sink);
        self.slices(raw, env, sink);
        if trim_due {
            self.trim_check(raw, env, sink);
            self.send_index_merges(env, sink);
            self.close_replaced_files(env.disk, sink);
        }
        // A bounded slice per tick (it goes round), not every stream at once.
        self.inbound.forget_idle();
        self.kick_writer(raw, env, sink);
        self.pump(env, sink);
    }

    /// Requests that waited too long for a file from S3 are answered "retry
    /// later". Every tick, also of a fenced engine: the helper it hears
    /// nothing from is the one that downloads.
    pub fn expire_downloads(&mut self, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let mut late = self.prepares.expire_downloads(env.disk, sink.now);
        late.extend(self.writes.expire_downloads(env.disk, sink.now));
        for d in late {
            self.read_done(d, raw, env, sink);
        }
        for d in self.spill_reads.expire_downloads(env.disk, sink.now) {
            self.spill_done(d, env, sink);
        }
        self.feed_expire_downloads(env, sink);
    }

    /// Inbound work the tick retries: proposals held under load
    /// once the load is gone, and the `Resume`s of failed proposals.
    fn inbound_tick(&mut self, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let mut acts = std::mem::take(&mut self.in_acts);
        self.inbound.set_hold(admission::hold_background(&self.load(env)));
        self.inbound.release(&self.state, &mut acts);
        self.inbound.tick_resumes(&self.state, &mut acts);
        self.in_actions(&mut acts, None, raw, env, sink);
        self.in_acts = acts;
    }

    /// Send held entries on: propose a `Requeue` for every held
    /// key whose group the map names now, or whose source unit its old
    /// group said is drained. `ask`: also ask the old groups of the held
    /// source units whether they are drained (once a second). `located`:
    /// the owners a front door of that DC just named, used where the
    /// learned table holds none (at a small cap each evicts the one
    /// before, and only the last would be requeued: one round per vshard,
    /// and the same last one could win every round while other leaders'
    /// answers evict the table between them). Entries on disk are read
    /// first, some records at a time; if that fails, again a second later.
    fn requeue(&mut self, ask: bool, located: Option<(DcId, &[plinth_core::peer::Owner])>, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        self.requeue_now = false;
        self.check_restores(raw, env, sink);
        let routing = &env.routing;
        let drained = std::mem::take(&mut self.drained);
        let retargeting = &self.retargeting;
        let group_of = |dc, v| usable(retargeting, routing.dest_group(dc, v).or_else(|| located_group(routing, located, dc, v))?);
        let due = self.state.requeue_due(group_of, &drained, REQUEUE_KEYS_MAX);
        let read = matches!(self.held_back, HeldBack::Idle).then(|| self.state.requeue_read(&mut self.held_turns, group_of)).flatten();
        if let Some(cmd) = due {
            self.propose(cmd, Waiter::Requeue { records: false }, raw, env, sink);
        }
        if let Some(read) = read {
            self.held_back = HeldBack::Out;
            if let Some(done) = self.spill_reads.start(read.reads(), (), SpillFor::Held(read), Round::First, &self.writer, env.disk, sink) {
                self.spill_done(done, env, sink);
            }
        }
        match std::mem::replace(&mut self.held_back, HeldBack::Out) {
            HeldBack::Read { read, reads, data } => {
                env.disk.begin_step(reads, sink);
                let group_of = |dc, v| usable(&self.retargeting, env.routing.dest_group(dc, v).or_else(|| located_group(env.routing, located, dc, v))?);
                let cmd = self.state.requeue_records(&mut self.held_turns, read, Some(data), group_of);
                env.disk.end_step(sink);
                match cmd {
                    Some(cmd) if !self.requeue_blocked(&cmd) => self.propose(cmd, Waiter::Requeue { records: true }, raw, env, sink),
                    Some(_) => {
                        self.held_back = HeldBack::Idle;
                        self.requeue_now = true;
                    }
                    None => self.held_back = HeldBack::Idle,
                }
            }
            other => self.held_back = other,
        }
        if !ask {
            return;
        }
        // Unanswered since the last round: the next member, leader or
        // front door is asked.
        let me = env.routing.my_dc();
        for (_, group, node) in self.drain_asked.drain(..) {
            match group.dc().filter(|dc| *dc != me) {
                Some(dc) => remote_failed(dc, group, node, env, sink),
                None => env.routing.rotate_from(group, node),
            }
        }
        self.ask_drained(None, env, sink);
    }

    /// True if a `Requeue` names a `HeldKey::Dst` target group currently in
    /// `self.retargeting` (the spill read captured that group before
    /// `check_restores` learned the restore).
    fn requeue_blocked(&self, cmd: &E::Cmd) -> bool {
        if self.retargeting.is_empty() {
            return false;
        }
        let Some(CoreCmdRef::Requeue(req)) = cmd.core() else { return false };
        req.keys.iter().any(|(key, group)| {
            matches!(key, HeldKey::Dst(..))
                && group.is_some_and(|g| {
                    let g = self.state.sh.outbox.streams.replaced.get(&g).copied().unwrap_or(g);
                    usable(&self.retargeting, g).is_none()
                })
        })
    }

    /// Invalidate cached `DrainQuery` contexts when an import/drop/release,
    /// requeue, or retarget changes `HeldKey::Src`.
    fn sync_drain_ctx(&mut self, cmds: &[E::Cmd]) {
        let mut prune = false;
        for cmd in cmds {
            match cmd.core() {
                Some(CoreCmdRef::Move(MoveCmd::Import { unit, .. } | MoveCmd::DropImport { unit, .. } | MoveCmd::Release { unit, .. })) => {
                    self.drain_ctx.remove(unit);
                    self.drain_asked.retain(|(u, _, _)| u != unit);
                    self.drained.retain(|u| u != unit);
                }
                Some(CoreCmdRef::Requeue(_) | CoreCmdRef::StreamEpoch(_)) => prune = true,
                _ => {}
            }
        }
        if prune {
            let held = &self.state.sh.outbox.streams.held;
            self.drain_ctx.retain(|u, (g, _)| held.get(&HeldKey::Src(*u)).and_then(|h| h.from.filter(|_| !h.begun)) == Some(*g));
        }
    }

    /// Ask the old groups of the held source units whether they are
    /// drained (`PeerMsg::DrainQuery`); with `only`, those of that DC alone.
    fn ask_drained(&mut self, only: Option<DcId>, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let held = &self.state.sh.outbox.streams.held;
        self.drain_ctx.retain(|u, (g, _)| held.get(&HeldKey::Src(*u)).and_then(|h| h.from.filter(|_| !h.begun)) == Some(*g));
        let me = env.routing.my_dc();
        for (key, from) in self.state.held_keys() {
            let (HeldKey::Src(unit), Some(group)) = (key, from) else { continue };
            // An old group of another DC is asked as a stream's
            // destination there is reached: its leader, else a front door.
            let dc = group.dc().unwrap_or(me);
            if only.is_some_and(|o| o != dc) {
                continue;
            }
            let (target, via_door) = route(dc, group, env, sink);
            if let Some(to) = target {
                let ctx = match self.drain_ctx.get(&unit) {
                    Some(&(g, ctx)) if g == group => ctx,
                    _ => {
                        let ctx = sink.next_id();
                        self.drain_ctx.insert(unit, (group, ctx));
                        ctx
                    }
                };
                let ask = PeerMsg::DrainQuery { group, unit, asker: self.group, ctx };
                sink.peer.push((to, through_door(via_door, ask, env)));
                self.drain_asked.push((unit, group, to));
            }
        }
    }

    /// Ask a front door of each other DC for the groups serving the
    /// vshards whose entries are held here because no group is learned for
    /// them (`PeerMsg::Locate`; the answer requeues them). Called after
    /// every applied batch and every tick while anything is held: a first
    /// `Locate` goes at once, one without an answer again after a short
    /// backoff to the next door (`Learned::locate`); a DC with no front
    /// door known is looked up (`FromEngine::Discover`).
    fn locate(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        self.locate_in(None, env, sink);
    }

    /// `locate`, for DC `only` alone if given.
    fn locate_in(&mut self, only: Option<DcId>, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if !self.state.has_held() {
            return;
        }
        if let Some(dc) = only {
            self.locate_dc(dc, env, sink);
            return;
        }
        let mut next = self.state.next_held_dc(DcId(0));
        while let Some(dc) = next {
            self.locate_dc(dc, env, sink);
            next = dc.0.checked_add(1).and_then(|n| self.state.next_held_dc(DcId(n)));
        }
    }

    /// `locate`, for `dc`. The units held for it are looked at only when
    /// something may come of it, as there may be thousands: not while the
    /// DC has yet to answer, nor right after each of them had an owner.
    fn locate_dc(&mut self, dc: DcId, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if dc == env.routing.my_dc() || env.routing.learned.locate_waits(dc, sink.now) {
            return;
        }
        let held = self.state.new_held();
        if self.located.get(&dc).is_some_and(|(at, seen)| *seen == held && sink.now.since(*at) < LOCATE_LOOK_MS * 1_000_000) {
            return;
        }
        let mut wanted = std::mem::take(&mut self.locate_wanted);
        wanted.clear();
        for unit in self.state.held_dsts(dc) {
            #[cfg(test)]
            HELD_WALKED.set(HELD_WALKED.get() + 1);
            let v = match unit {
                MoveUnit::VShard(v) => v,
                MoveUnit::Key(k) => k.vshard(),
            };
            if env.routing.dest_group(dc, v).is_none() {
                wanted.push(v);
            }
        }
        wanted.sort_unstable();
        wanted.dedup();
        if wanted.is_empty() {
            self.located.insert(dc, (sink.now, held));
        } else {
            self.located.remove(&dc);
            self.ask_located(dc, &wanted, env, sink);
        }
        self.locate_wanted = wanted;
    }

    /// Ask `dc` for the owners of `wanted`, if its turn has come.
    fn ask_located(&mut self, dc: DcId, wanted: &[VShardId], env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        match env.routing.learned.locate(dc, sink.now) {
            LocateNow::Ask { door, rediscover } => {
                if rediscover {
                    discover(dc, true, env, sink);
                }
                sink.peer.push((door, PeerMsg::Locate { asker: self.group, vshards: wanted.to_vec() }));
            }
            LocateNow::Wait => {}
            LocateNow::Discover => discover(dc, false, env, sink),
        }
    }

    /// Forget the inbound marks of source groups no map has listed for
    /// `FORGET_STREAMS_AFTER_MS`. Absence is timed by this
    /// leader: a new leader starts the wait again (only later, never
    /// sooner). A DC whose map is not known forgets nothing.
    fn forget_streams(&mut self, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let turn = (self.group.0 % (FORGET_STREAMS_EVERY_MS / 1_000)) * 1_000;
        if !self.absent_look.due_at(sink.now, turn, FORGET_STREAMS_EVERY_MS) {
            return;
        }
        let sources = self.state.inbound_groups();
        #[cfg(test)]
        SOURCES_WALKED.set(SOURCES_WALKED.get() + sources.len());
        let mut gone = Vec::new();
        let now = sink.now;
        for (dc, g) in &sources {
            // The node keeps each DC's group list as its map changes.
            let Some(listed) = env.routing.groups_in(*dc) else { continue };
            if listed.contains(g) {
                self.absent.remove(&(*dc, *g));
                continue;
            }
            let since = *self.absent.entry((*dc, *g)).or_insert(now);
            if now.since(since) >= FORGET_STREAMS_AFTER_MS.saturating_mul(1_000_000) {
                gone.push((*dc, *g));
            }
        }
        // Entries of groups no longer kept go too.
        self.absent.retain(|k, _| sources.binary_search(k).is_ok());
        if !gone.is_empty() {
            for k in &gone {
                self.absent.remove(k);
            }
            let cmd = E::Cmd::from(CoreCmd::ForgetStreams(plinth_core::cmd::ForgetStreams { groups: gone }));
            self.propose(cmd, Waiter::Nobody, raw, env, sink);
        }
    }

    /// Hand the helper the reindex jobs that are due, if none is in flight
    /// (`FromEngine::IndexRuns`): per key, its
    /// block and slice runs, cut before the first run our writer has not
    /// written yet, and to what fits in one job (`MERGE_JOB_BYTES`). `gen`, the
    /// index of the last entry applied, orders the output files. It is past the
    /// empty entry this leadership began with, which the state does not count,
    /// so no two leaderships write a file of the same name: a job of an earlier
    /// one that ends now has a file no state refers to (`remove_orphan`).
    /// `limits` bound the block's head and pages; `drain` names the
    /// draining files whose pages the jobs' blocks move out (computed after
    /// the cut, from the keys actually sent); `carry` the keys whose runs
    /// are carried, not folded. The answer is `Admin::IndexMerge`.
    pub(super) fn send_index_merges(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        // Whoever finds too little room has its turn in the next seconds: the
        // others have a job in flight then.
        if !self.merges.free(sink.now) || *env.merge_room < MERGE_JOB_BYTES {
            return;
        }
        let now = self.batcher.stamp(sink.wall_ms);
        if Self::evicting() && (self.drain_wait(env.disk, sink) || self.cold_wait(now, env.disk, sink)) {
            return;
        }
        // One lookup per segment, not per run: a job's runs share a few.
        let (group, writer) = (self.group, &self.writer);
        let mut seen: Option<(LogIndex, Option<u64>)> = None;
        let mut written = |seg: LogIndex| match seen {
            Some((s, w)) if s == seg => w,
            _ => {
                let w = writer.warm_written(seg);
                seen = Some((seg, w));
                w
            }
        };
        let mut room = JobRoom { left: MERGE_JOB_BYTES, buf: Vec::new() };
        let (merges, at) = (&self.merges, sink.now);
        let ColdJobs { jobs, drain, carry } = self.state.cold_jobs_due(MERGE_JOB_KEYS, now, |k| merges.holds(k, at), |runs| cut_unwritten(group, runs, &mut written) && room.cut(runs));
        if jobs.is_empty() {
            return;
        }
        let (gen, limits) = (self.applied(), self.state.block_limits());
        self.merges.sent(sink.now, jobs.len(), gen);
        *env.merge_room -= MERGE_JOB_BYTES - room.left;
        sink.helper.push(FromEngine::IndexRuns { group: self.group, gen, limits, drain, jobs, carry });
    }

    /// The helper could not build `keys` of the reindex job
    /// (`ToEngine::IndexRunsFailed`).
    pub fn index_runs_failed(&mut self, keys: Vec<Key>, over: bool, now: Mono) {
        // Most groups of an engine ask in the same second after its helper
        // came back, and the helper takes some: the others come back one after
        // another.
        let pause_ms = MERGE_PAUSE_MS / 2 + self.group.0 % (MERGE_PAUSE_MS / 1_000) * 1_000;
        self.merges.failed(now, keys, over, pause_ms);
    }

    fn retry_fetches(&mut self, sink: &mut Sink<E>) {
        match &mut self.load {
            LoadStep::Listing { token, .. } if token.is_none() => {
                let t = sink.token(tag::SNAPSHOT, self.group);
                sink.out.push(Output::List { token: t, path: files::snap_dir(self.group) });
                *token = Some(t.seq);
            }
            LoadStep::OpeningSide { token, part, .. } if token.is_none() => {
                let t = sink.token(tag::SNAPSHOT, self.group);
                sink.out.push(Output::Open { token: t, path: part.clone(), create: false });
                *token = Some(t.seq);
            }
            LoadStep::Feeding(feed, ..) => feed.retry_opens(sink),
            _ => {}
        }
        if let LoadStep::Retry(at) = self.load {
            if sink.now >= at {
                let token = sink.token(tag::SNAPSHOT, self.group);
                sink.out.push(Output::List { token, path: files::snap_dir(self.group) });
                self.load = LoadStep::Listing { token: Some(token.seq), fd_retries: 0 };
            }
        }
        if let Some(st) = &mut self.staging {
            if let StageStep::Feeding(feed) = &mut st.step {
                feed.retry_opens(sink);
            } else if let StageStep::Retry(at) = st.step {
                if sink.now >= at {
                    let request = sink.fetch(self.group, Uploaded::Export { unit: st.unit }, Some(st.object.clone()));
                    st.step = StageStep::Fetching(request);
                }
            }
        }
    }

    fn expire_rounds(&mut self, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        // raft drops a ReadIndex silently in some cases (leadership
        // changing); a round older than an election timeout will not come.
        let limit_ns = env.cfg.tune.election_ms.saturating_mul(1_000_000);
        while let Some(r) = self.reads.expire_oldest(sink.now, limit_ns) {
            self.stats.refused.add_n(Refusal::RoundExpired, r.reqs.len() as u64);
            for (c, _) in r.reqs {
                sink.replies.push((c, error_reply::<E>(admission::retry(env.cfg.tune.admission_budget_ms))));
            }
            self.refuse_asks(r.asks, None, sink);
        }
        // Rounds start at the end of each turn (`Group::step`); this one
        // only backs that up.
        self.start_round(raw, sink);
        self.keep_lease(raw, sink);
    }

    /// Fire the engine's due timers (`Pace::Tick`), kind by kind in the engine's
    /// order: each timer's step proposed, or its reads started, one step
    /// per timer at a time (`timers`). A step whose reads would not start
    /// at once is left for the next tick. Nothing is prepared while the
    /// pipeline or memory is at its limit, checked before each kind:
    /// one kind's proposals may fill the pipeline; none while the group is
    /// `unsettled`. Apply fires a timer once, so a repeat (a new leader) is a
    /// no-op.
    pub(super) fn fire_timers(&mut self, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if self.unsettled() {
            return;
        }
        let now = self.batcher.stamp(sink.wall_ms);
        for nth in 0.. {
            if admission::hold_background(&self.load(env)) {
                return;
            }
            if Self::evicting() && self.due_wait(Pace::Tick, nth, now, env.disk, sink) {
                return;
            }
            // No allocation when nothing is due.
            let mut due = Vec::new();
            let timers = &self.timers;
            if !self.state.due(Pace::Tick, nth, now, |t| timers.contains(&t), &mut due) {
                return;
            }
            #[cfg(any(test, feature = "testkit"))]
            {
                self.timer_steps += due.len();
            }
            for Due { timer, step } in due {
                if let Prepared::NeedRead { reads, .. } = &step {
                    if !env.disk.slots.free_now(reads.len()) {
                        continue;
                    }
                }
                if self.timers.insert(timer) {
                    self.timer_step(timer, step, raw, env, sink);
                }
            }
        }
    }

    /// The time of the last batch applied.
    pub(crate) fn applied_time(&self) -> LogTime {
        self.state.last_time()
    }

    /// Add to `times` what the group of this leader, which serves, tells of
    /// the time: nothing before its first batch.
    pub(crate) fn tell_times(&self, times: &mut GroupTimes) {
        if self.applied_time() > LogTime(0) {
            let had = self.start.had.unwrap_or(LogTime(0));
            times.serves(self.start.replayed, (had.0, self.start.began));
        }
    }

    /// Timers in flight (tests).
    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn timers_len(&self) -> usize {
        self.timers.len()
    }

    /// Timer steps the engine has prepared for this leader (tests).
    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn timer_steps(&self) -> usize {
        self.timer_steps
    }

    /// Count `bytes` more (or, negative, fewer) as proposed and not applied
    /// (tests: the pipeline's hold at its limit).
    /// Bound a RAM cache's units to `bytes` (tests: `units_ram_mib` to the byte).
    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn set_units_budget(&mut self, bytes: usize) {
        self.state.sh.units.set_cache_budget(bytes);
    }

    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn add_unapplied(&mut self, bytes: isize) {
        self.unapplied_bytes = self.unapplied_bytes.saturating_add_signed(bytes);
    }

    /// The group's state (tests).
    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn state(&self) -> &State<E> {
        &self.state
    }

    /// The state, to set up a test case.
    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn state_mut(&mut self) -> &mut State<E> {
        &mut self.state
    }

    /// A timer's next step: propose (its destinations' groups filled in),
    /// nothing to do, or its reads.
    fn timer_step(&mut self, timer: TimerId, p: Prepared<E>, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        match p {
            Prepared::Command(cmd) => {
                if !self.propose_own(cmd, Waiter::Timer(timer), raw, env, sink) {
                    self.timers.remove(&timer);
                }
            }
            Prepared::Reply(_) => {
                self.timers.remove(&timer);
            }
            Prepared::NeedRead { reads, cont } => {
                if let Some(done) = self.prepares.start(reads, cont, ReadFor::Timer(timer), Round::First, &self.writer, env.disk, sink) {
                    self.read_done(done, raw, env, sink);
                }
            }
        }
    }

    /// Propose a timer's or a repair's command, its destinations' groups
    /// filled in. False if a destination has no room in the outbox: apply
    /// would refuse it, so it costs no log write; its turn comes again.
    fn propose_own(&mut self, mut cmd: E::Cmd, waiter: Waiter, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> bool {
        self.fill_groups(&mut cmd, raw, env, sink);
        let room = self.state.outbox_check(&cmd).is_ok();
        if room {
            self.propose(cmd, waiter, raw, env, sink);
        }
        room
    }

    /// The engine's optional repairs (`Pace::Pass`). Optional work, like a cache fill:
    /// one pass every `REPAIR_EVERY_MS` once the last pass's reads are
    /// done, bounded per pass by the engine, and a repair whose reads would
    /// not start at once is left for the next pass. A repeated proposal is
    /// a no-op at apply.
    fn repair(&mut self, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if self.unsettled() || self.repairs > 0 || sink.now < self.next_repair {
            return;
        }
        self.next_repair = sink.now.plus_ms(REPAIR_EVERY_MS);
        self.repair_pass(raw, env, sink);
    }

    /// One pass of `repair`.
    pub(super) fn repair_pass(&mut self, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if self.unsettled() {
            return;
        }
        let now = self.batcher.stamp(sink.wall_ms);
        for nth in 0.. {
            if Self::evicting() && self.due_wait(Pace::Pass, nth, now, env.disk, sink) {
                return;
            }
            let mut due = Vec::new();
            if !self.state.due(Pace::Pass, nth, now, |_| false, &mut due) {
                return;
            }
            for Due { step, .. } in due {
                if let Prepared::NeedRead { reads, .. } = &step {
                    if !env.disk.slots.free_now(reads.len()) {
                        continue;
                    }
                }
                self.repaired(step, raw, env, sink);
            }
        }
    }

    /// A repair's next step: propose (its destinations' groups filled in),
    /// nothing to do, or its reads (a later round queues like a fill's:
    /// behind every waiting client).
    fn repaired(&mut self, p: Prepared<E>, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        match p {
            Prepared::Command(cmd) => {
                self.propose_own(cmd, Waiter::Nobody, raw, env, sink);
            }
            Prepared::Reply(_) => {}
            Prepared::NeedRead { reads, cont } => {
                self.repairs += 1;
                if let Some(done) = self.prepares.start(reads, cont, ReadFor::Repair, Round::First, &self.writer, env.disk, sink) {
                    self.read_done(done, raw, env, sink);
                }
            }
        }
    }

    /// The group's applied `GroupTune` overlaid with any in-flight
    /// `Admin::SetFollowers` / `Admin::SetReplicas` steps in `pending` or
    /// `batcher`.
    fn own_tune(&self) -> GroupTune {
        let mut tune = self.state.group_tune();
        for (_, own) in &self.pending_own {
            own.apply_to(&mut tune);
        }
        self.batch_own.apply_to(&mut tune);
        tune
    }

    /// The slice timer: every `SLICE_CHECK_MS`, propose the
    /// config's group settings if they changed, else the due
    /// `Slice`, one at a time. While a snapshot is wanted the slice
    /// closes the open segment; with nothing open the snapshot begins now.
    fn slices(&mut self, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if self.slice_inflight || sink.now < self.next_slice_check {
            return;
        }
        self.next_slice_check = sink.now.plus_ms(SLICE_CHECK_MS);
        // The config's group settings reach `apply` only through the log
        //: proposed on the first tick after this leader starts
        // and again whenever they differ. Shares the slice's one slot.
        if !self.batch_own.is_empty() && self.state.tune_change(&self.state.group_tune()).is_some() {
            self.close_batch(Close::Other, raw, env, sink);
        }
        let own = self.own_tune();
        if let Some(cmd) = self.state.tune_change(&own) {
            self.slice_inflight = true;
            self.propose(cmd, Waiter::Slice { snapshot: false }, raw, env, sink);
            return;
        }
        let now = self.batcher.stamp(sink.wall_ms);
        let due = self.state.due_slice(now, sink.now >= self.next_slice_pass);
        let begins = !self.state.slice_more();
        // A closing slice writes everything: the budgeted ones go first.
        let snapshot = self.snapshot_wanted && !self.snapshot_held(sink.now) && begins;
        let cmd = match (due, snapshot) {
            (Some(_), true) => E::Cmd::from(CoreCmd::Slice(Slice { close: true })),
            (None, true) if self.state.segment_open() => E::Cmd::from(CoreCmd::Slice(Slice { close: true })),
            (None, true) => {
                self.begin_snapshot(sink);
                return;
            }
            (Some(cmd), false) => cmd,
            (None, false) => return,
        };
        if begins {
            self.next_slice_pass = sink.now.plus_ms(env.cfg.tune.slice_ms);
        }
        self.slice_inflight = true;
        self.propose(cmd, Waiter::Slice { snapshot }, raw, env, sink);
    }

    /// Begin the wanted snapshot now if no segment is open (else the next
    /// slice closes it and this runs again).
    fn begin_snapshot(&mut self, sink: &mut Sink<E>) {
        if self.snapshot_held(sink.now) {
            // `slices` asks again once the base is done.
            return;
        }
        if self.snapshot_whole {
            self.state.snapshot_whole();
        }
        match self.state.snapshot_begin() {
            Ok(()) => {
                self.snapshot_wanted = false;
                self.last_snapshot_at = sink.now;
                // The side part first: no snapshot file without it.
                let (index, time) = self.state.side_begin();
                self.writer.push_side(index, time);
                self.writer.push_snapshot(self.state.applied(), self.snapshot_whole);
            }
            // Still open (a `Freeze` or a closing slice was refused): the
            // timer proposes another closing slice.
            Err(why) => warn!(self.log, "snapshot not begun"; "group" => self.group.0, "why" => why),
        }
    }

    /// Commands wait in the open batch (tests).
    #[cfg(test)]
    pub(crate) fn batch_open(&self) -> bool {
        !self.batcher.is_empty()
    }

    /// Until when the read lease holds (tests).
    #[cfg(test)]
    pub(crate) fn lease_until(&self) -> Mono {
        self.lease_until
    }

    /// ReadIndex rounds out (tests).
    #[cfg(test)]
    pub(crate) fn rounds_out(&self) -> usize {
        self.reads.rounds.len()
    }

    /// While a live move's base is open (at most `PRECOPY_HOLD_MS`), no
    /// snapshot starts (item 38): one that started after the base began and
    /// completed would forget the changes the delta must carry. Snapshots
    /// already running go on (their marks still count).
    pub(crate) fn snapshot_held(&self, now: Mono) -> bool {
        self.precopy.as_ref().is_some_and(|p| now.since(p.at) < PRECOPY_HOLD_MS.saturating_mul(1_000_000))
    }

    /// The index the base `base` of `unit` began at, if this leader
    /// exported that base and still holds its changes.
    fn precopy_base(&self, unit: MoveUnit, base: &ObjectRef, now: Mono) -> Option<LogIndex> {
        let p = self.precopy.as_ref()?;
        let ours = p.unit == unit && p.file == Some((base.crc, base.len));
        (ours && self.snapshot_held(now)).then_some(p.index)
    }

    /// Want a snapshot when one is due. It is a delta (keys changed since
    /// the previous one) only if that previous one is this leader's and
    /// verified in the stores; otherwise it is whole. So a stored chain
    /// never has a gap: a delta's predecessor is always stored, and a new
    /// leader (whose restored chain may hold files never uploaded) starts
    /// with a whole file. While this leadership's previous snapshot is
    /// still uploading, the due one waits for it (`snapshot_wait_ms`), so
    /// lagging uploads never turn every snapshot whole.
    fn maybe_snapshot(&mut self, raw: &Raw, env: &Env<'_, E>, sink: &mut Sink<E>) {
        let due = match self.snapshot_retry {
            Some((at, _)) => sink.now >= at,
            None => {
                let mut ms = env.cfg.tune.snapshot_interval_ms;
                let spread = (ms / 8).min(10_000);
                // Closing a segment writes everything left in it. Keep the
                // short cadence if the window cannot fit even one normal
                // slice period before that close.
                if self.own_snapshot_at.is_none() && spread >= env.cfg.tune.slice_ms.max(SLICE_CHECK_MS) {
                    // After a shared restart, spread the first closing slices
                    // and whole snapshots over the last eighth of the interval.
                    // Fibonacci hashing spreads consecutive group ids. The high
                    // 32 bits times at most 10,000 fit in u64. Only advance a
                    // deadline, so we never add to the normal replay window.
                    let fraction = self.group.0.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32;
                    ms -= (fraction * spread) >> 32;
                }
                sink.now.since(self.last_snapshot_at) >= ms.saturating_mul(1_000_000)
            }
        };
        // A RAM cache past its budget with only changed units left: a
        // snapshot makes them clean, so they may leave RAM (still respects
        // retry backoff after a failed snapshot write).
        let cache_full = Self::evicting() && self.state.sh.units.over_budget();
        let due = due || (cache_full && self.snapshot_retry.is_none());
        // Asked for soon (not while a failed write waits out its retry),
        // once a batch past the index applied (`fill_past`).
        let soon = self.snapshot_past.is_some_and(|p| self.state.applied().0 >= p) && self.snapshot_retry.is_none();
        let due = due || soon;
        if due && !self.snapshot_wanted && !self.writer.has_snapshot() && self.state.applied() > self.last_snapshot_index {
            let backup = self.needs_backup(raw, env);
            let verified = self.trim.snapshot_verified(self.last_snapshot_index, env.cfg.dc, backup);
            // Our own previous snapshot still uploading: its delta follows
            // once it is stored, rather than a whole one now.
            let wait = if cache_full { SNAPSHOT_VERIFY_WAIT_MS } else { self.snapshot_wait_ms };
            if !verified && self.own_snapshot_at.is_some_and(|at| sink.now.since(at) < wait.saturating_mul(1_000_000)) {
                return;
            }
            // An earlier leader may have written one at an index before our
            // first batch, and a stored one is never overwritten: ours
            // waits for a batch of our own (`fill_past`).
            if self.state.applied().0 <= self.ready_at {
                self.snapshot_soon(self.ready_at + 1);
                return;
            }
            self.snapshot_whole = !verified;
            self.snapshot_wanted = true;
            if soon {
                self.snapshot_past = None;
            }
        }
    }

    /// A peer rejected an append at a compacted boundary and waits for a
    /// snapshot at or above `pending_request_snapshot` (`RaftLog::snapshot`):
    /// ask for one soon so an idle leader (or one whose applied index lags
    /// the request) produces and trims to a snapshot that unblocks it.
    fn request_peer_snapshots(&mut self, raw: &Raw) {
        if self.snapshot_wanted || self.writer.has_snapshot() {
            return;
        }
        let own = self.own_snapshot_at.map_or(0, |_| self.last_snapshot_index.0);
        let need = raw
            .raft
            .prs()
            .iter()
            .filter_map(|(&id, pr)| {
                let req = pr.pending_request_snapshot;
                (req > own && raw.store().snapshot(req, id).is_err()).then_some(req)
            })
            .max();
        if let Some(req) = need {
            self.snapshot_soon(req);
        }
    }

    /// Snapshot as soon as one may start: the trim that follows once it is
    /// verified in S3 compacts the log past the newest member change, so
    /// the lost-tail guard stops waiting for the members it removed
    /// (periodic sync; `group::removed_by_newest_change`).
    /// `past`: the change's log index, or one at or above it.
    pub(crate) fn snapshot_soon(&mut self, past: u64) {
        self.snapshot_past = Some(self.snapshot_past.map_or(past, |p| p.max(past)));
    }

    /// Check the epoch. With several voters, release_answers also waits
    /// until all voters have it on disk. A lone voter needs a stored snapshot.
    fn kept(&mut self, unit: MoveUnit, epoch: u64, raw: &Raw, env: &Env<'_, E>) -> Result<(), String> {
        if self.state.unit_epoch(unit).is_none_or(|e| e < epoch) {
            return Err(format!("not here at epoch {epoch}"));
        }
        if raw.raft.prs().conf().voters().ids().iter().count() > 1 {
            return Ok(());
        }
        let stored = self.trim.safe_snapshot(env.cfg.dc, self.needs_backup(raw, env)).map_or(0, |i| i.0);
        let asked = (unit, epoch);
        let past = match self.kept_past.get(&asked).copied() {
            Some(past) if stored >= past => {
                self.kept_past.remove(&asked);
                return Ok(());
            }
            Some(past) => past,
            None => {
                let past = self.state.applied().0;
                self.kept_past.insert(asked, past);
                self.snapshot_soon(past);
                past
            }
        };
        Err(format!("no stored snapshot covers entry {past} yet; ask again"))
    }

    /// A snapshot is taken at the last applied batch, so one asked to
    /// cover an index past it (a member change, an empty entry) needs a
    /// batch there: with none in flight, an empty one is proposed. So does
    /// one where the last snapshot is: this leader started from it, and never
    /// hears that it is in S3.
    fn fill_past(&mut self, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let short = self.snapshot_past.is_some_and(|p| self.state.applied().0 < p.max(self.last_snapshot_index.0 + 1));
        if short && self.pending.is_empty() {
            self.close_batch(Close::Other, raw, env, sink);
        }
    }

    /// The lowest entry that a standby the log is kept for still needs is the
    /// one after this. Standbys are the group's copies in other DCs; a read
    /// replica holds nothing back, one behind the trim gets a snapshot.
    fn standby_match(&self, raw: &Raw, env: &Env<'_, E>) -> Option<LogIndex> {
        let all = standbys(raw, self.group, env.cfg.node.dc());
        all.into_iter().filter(|(node, _)| self.standbys.holds(*node)).map(|(_, matched)| matched).min()
    }

    /// Whether trims wait for copies of the files in another DC's store too:
    /// the group has standbys that the log is kept for, and it is kept for that
    /// store.
    fn needs_backup(&self, raw: &Raw, env: &Env<'_, E>) -> bool {
        self.backup.holds() && self.standby_match(raw, env).is_some()
    }

    /// How long the log is kept for what another DC lacks, and whether that is
    /// short because the disk of a voter fills up.
    fn other_dc_wait(&self, raw: &Raw, env: &Env<'_, E>) -> (u64, bool) {
        let cap_ms = env.cfg.tune.cursor_cap_ms;
        let short = env.disks.one_short(self.group, raw.raft.prs());
        (if short { cap_ms.min(STANDBY_WAIT_SHORT_MS) } else { cap_ms }, short)
    }

    /// Let go of standbys that did not take in time what they lacked: they get
    /// a snapshot if they need one.
    fn watch_standbys(&mut self, raw: &Raw, env: &Env<'_, E>, sink: &Sink<E>) {
        let (wait_ms, short) = self.other_dc_wait(raw, env);
        let all = standbys(raw, self.group, env.cfg.node.dc());
        let last = LogIndex(raw.raft.raft_log.last_index());
        for (node, held) in self.standbys.look(&all, last, wait_ms, sink.now) {
            if held {
                info!(self.log, "a copy in another DC has what it lacked: the log is kept for it again"; "group" => self.group.0, "node" => node.0);
            } else {
                warn!(self.log, "ALARM: a copy in another DC does not take entries, or fewer than are written: the log is no longer kept for it, and it gets a snapshot if it needs one";
                    "group" => self.group.0, "node" => node.0, "disk_fills_up" => short);
            }
        }
    }

    /// The newest snapshot that may cover a trim. The files of a group with
    /// standbys are to be in another DC's store too, as long as the log is kept
    /// for that. What it lacks afterwards its helper sends later.
    fn trim_snapshot(&mut self, raw: &Raw, env: &Env<'_, E>, sink: &Sink<E>) -> Option<LogIndex> {
        let here = self.trim.safe_snapshot(env.cfg.dc, false);
        let dcs: BTreeSet<Option<DcId>> = standbys(raw, self.group, env.cfg.node.dc()).iter().map(|(node, _)| node.dc()).collect();
        if dcs.is_empty() {
            self.backup = Awaited::default();
            return here;
        }
        let elsewhere = self.trim.safe_snapshot(env.cfg.dc, true);
        let (wait_ms, short) = self.other_dc_wait(raw, env);
        match self.backup.look(elsewhere.unwrap_or(LogIndex(0)), here.unwrap_or(LogIndex(0)), wait_ms, sink.now) {
            Some(true) => info!(self.log, "another DC's store has the group's files again: the log is kept for it"; "group" => self.group.0, "dcs" => ?dcs),
            Some(false) => warn!(self.log, "ALARM: another DC's store does not take the group's files, or fewer than are written: the log is no longer kept for it, and it gets them later";
                "group" => self.group.0, "dcs" => ?dcs, "disk_fills_up" => short),
            None => {}
        }
        if self.needs_backup(raw, env) { elsewhere } else { here }
    }

    fn trim_check(&mut self, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        self.watch_standbys(raw, env, sink);
        let learners = self.standby_match(raw, env);
        let Some(snapshot) = self.trim_snapshot(raw, env, sink) else { return };
        let now = self.batcher.stamp(sink.wall_ms);
        let cap = now.minus_ms(env.cfg.tune.cursor_cap_ms);
        let mut floor: Option<LogIndex> = None;
        for c in self.state.cursors() {
            if c.invalid {
                // Its consumer restarts from a snapshot; it holds nothing back.
                continue;
            }
            let (name, index) = (c.name, c.index);
            if c.advanced_at < cap && index < snapshot && !self.invalidating.contains(&name) {
                warn!(self.log, "invalidating stuck cursor"; "group" => self.group.0, "cursor" => &name);
                self.invalidating.insert(name.clone());
                let cmd = E::Cmd::from(CoreCmd::Cursor(CursorCmd::Invalidate { name: name.clone() }));
                self.propose(cmd, Waiter::Invalidate(name), raw, env, sink);
            }
            floor = Some(floor.map_or(index, |f| f.min(index)));
        }
        let first = LogIndex(raw.store().first_index().unwrap_or(1));
        let Some(below) = trim_point(snapshot, learners, floor, first, self.trim.proposed_below()) else { return };
        let Ok(snapshot_term) = raw.raft.raft_log.term(snapshot.0) else { return };
        let data = to_bytes(&EntryData::<E::Cmd>::Trim { below, snapshot_index: snapshot, snapshot_term });
        if raw.propose(Vec::new(), data).is_ok() {
            self.trim.proposed(below);
        }
    }

    // ----- files --------------------------------------------------------

    /// A file-IO completion with a group token. Returns false if not ours.
    pub fn on_io(&mut self, input: Input, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> bool {
        let seq = match &input {
            Input::Opened { token, .. }
            | Input::Written { token, .. }
            | Input::Synced { token, .. }
            | Input::Read { token, .. }
            | Input::Listed { token, .. }
            | Input::Done { token, .. } => token.seq,
            _ => return false,
        };
        if let LoadStep::Listing { token: Some(s), .. } = self.load {
            if s == seq {
                if let Input::Listed { result, .. } = input {
                    self.on_listed(result, raw, env, sink);
                }
                return true;
            }
        }
        if self.sweep.as_ref().is_some_and(|sw| sw.owns(seq)) {
            self.on_sweep(input, env, sink);
            return true;
        }
        if let LoadStep::Keeping { token, .. } = self.load {
            if token == seq {
                if let Input::Done { result, .. } = input {
                    self.on_base_kept(result, env, sink);
                }
                return true;
            }
        }
        if matches!(self.load, LoadStep::OpeningSide { token: Some(t), .. } if t == seq) {
            if let Input::Opened { result, .. } = input {
                self.on_side_opened(result, env, sink);
            }
            return true;
        }
        if let LoadStep::Feeding(feed, ..) = &mut self.load {
            if feed.owns(seq) {
                let ev = match input {
                    Input::Opened { result: Err(e), .. } if feed.retry_open(&e, env.disk, sink) => None,
                    Input::Opened { result, .. } => feed.on_opened(result, sink),
                    Input::Read { result: Ok(bytes), .. } if sink.catch_up_left == 0 => {
                        self.load_rest = Some((seq, bytes));
                        None
                    }
                    Input::Read { result, .. } => feed.on_read(result, sink),
                    _ => None,
                };
                if let Some(ev) = ev {
                    self.on_feed_event(ev, env, sink);
                }
                return true;
            }
        }
        if let Some(Staging { step: StageStep::Feeding(feed), .. }) = &mut self.staging {
            if feed.owns(seq) {
                let ev = match input {
                    Input::Opened { result: Err(e), .. } if feed.retry_open(&e, env.disk, sink) => None,
                    Input::Opened { result, .. } => feed.on_opened(result, sink),
                    Input::Read { result, .. } => feed.on_read(result, sink),
                    _ => None,
                };
                if let Some(ev) = ev {
                    self.on_stage_event(ev, raw, env, sink);
                }
                return true;
            }
        }
        if self.loads.owns(seq) {
            return self.on_load_io(seq, input, raw, env, sink);
        }
        if self.prepares.owns(seq) {
            let done = match input {
                Input::Opened { result, .. } => self.prepares.on_opened(seq, result, env.disk, sink),
                Input::Read { result, .. } => self.prepares.on_read(seq, result, env.disk, sink).into_iter().collect(),
                _ => Vec::new(),
            };
            for done in done {
                self.read_done(done, raw, env, sink);
            }
            return true;
        }
        if self.writes.owns(seq) {
            let done = match input {
                Input::Opened { result, .. } => self.writes.on_opened(seq, result, env.disk, sink),
                Input::Read { result, .. } => self.writes.on_read(seq, result, env.disk, sink).into_iter().collect(),
                _ => Vec::new(),
            };
            for done in done {
                self.read_done(done, raw, env, sink);
            }
            return true;
        }
        if self.feed_owns(seq) {
            self.feed_io(seq, input, env, sink);
            return true;
        }
        if self.spill_reads.owns(seq) {
            let done = match input {
                Input::Opened { result, .. } => self.spill_reads.on_opened(seq, result, env.disk, sink),
                Input::Read { result, .. } => self.spill_reads.on_read(seq, result, env.disk, sink).into_iter().collect(),
                _ => Vec::new(),
            };
            for done in done {
                self.spill_done(done, env, sink);
            }
            return true;
        }
        if self.writer.owns(seq) {
            let res = match input {
                Input::Opened { result: Err(e), .. } if self.writer.retry_open(seq, &e, env.disk, sink) => None,
                Input::Opened { result, .. } => self.writer.on_opened(seq, result, &mut self.state, sink),
                Input::Written { result, .. } => self.writer.on_written(seq, result, &mut self.state, sink),
                Input::Synced { result, .. } => self.writer.on_synced(seq, result, sink),
                Input::Done { result, .. } => self.writer.on_done(seq, result, sink),
                _ => None,
            };
            if let Some(res) = res {
                self.write_result(res, raw, env, sink);
                self.kick_writer(raw, env, sink);
            } else if let Some(path) = self.writer.append_path() {
                // A closing segment's bytes are written before its syncs end.
                self.prepares.on_landed(path, &self.writer, env.disk, sink);
                self.writes.on_landed(path, &self.writer, env.disk, sink);
                self.spill_reads.on_landed(path, &self.writer, env.disk, sink);
            }
            self.whole_reads(env.disk, sink);
            return true;
        }
        false
    }

    /// Periodic sync: a written snapshot is made durable by a syncfs issued
    /// after its writes, which makes the entries it holds durable too, and
    /// a segment is closed only after one issued after its close was
    /// applied (`files::Writer::waits_syncfs`). For each lane that waits,
    /// ask for one, note the calls issued so far, and go on once a later
    /// one landed.
    ///
    /// Then, gated or in a follower's copy, a closing segment or a whole
    /// file goes on only once the quorum-durable index (`durable`; `own` is
    /// this member's durable index and its entry's term) reaches the
    /// entries it holds.
    pub(crate) fn writer_syncfs(&mut self, raw: &mut Raw, own: (u64, u64), env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let told = self.follow.as_ref().map(|f| f.quorum_mark(raw.raft.term));
        if let Some(mark) = told {
            self.writer.lower_durable(LogIndex(mark));
        }
        let mut went_on = false;
        for (lane, after) in [(WriteLane::Append, 0), (WriteLane::File, 1)] {
            if !self.writer.waits_syncfs(lane) {
                self.syncfs_after[after] = None;
                continue;
            }
            if !env.syncfs.landed_since(&mut self.syncfs_after[after], self.group) {
                *env.sync_wanted = true;
                continue;
            }
            went_on = true;
            if let Some(res) = self.writer.syncfs_landed(lane, &mut self.state, sink) {
                self.write_result(res, raw, env, sink);
            }
        }
        for lane in [WriteLane::Append, WriteLane::File] {
            if !self.writer.waits_quorum(lane) {
                continue;
            }
            // A follower goes by what the leader says a quorum holds.
            let mark = told.unwrap_or_else(|| self.quorum_durable(raw, own, env));
            if let Some(res) = self.writer.set_durable(LogIndex(mark), lane, &mut self.state, sink) {
                self.write_result(res, raw, env, sink);
            }
            if told.is_none() && self.writer.waits_quorum(lane) {
                env.wait_for_syncfs(self.group);
            }
            went_on |= !self.writer.waits_quorum(lane);
        }
        if went_on {
            self.kick_writer(raw, env, sink);
        }
    }

    /// The highest index a quorum of the voters holds on disk: this
    /// member's `own`, the followers' reports, each counted only as an
    /// entry of this term. Its own durable index may be of a tail it held
    /// as a follower and the log has since replaced; an entry of its own
    /// term is in its log. A member that syncs on commit holds what raft
    /// counts as persisted.
    fn quorum_durable(&self, raw: &Raw, own: (u64, u64), env: &Env<'_, E>) -> u64 {
        let own = if env.cfg.sync_on_commit { (raw.raft.raft_log.persisted, self.term) } else { own };
        let prs = raw.raft.prs();
        let periodic = |id| env.periodic.contains(from_raft(self.group, id));
        self.durable.mark(to_raft(self.group, env.cfg.node), own, self.term, prs.conf().voters(), periodic, |id| prs.get(id).map_or(0, |p| p.matched))
    }

    /// The engine of `node` started again and syncs otherwise than before
    /// (`PeerMsg::Beat`).
    pub(crate) fn sync_changed(&mut self, node: NodeId, periodic: bool, raw: &Raw) {
        let id = to_raft(self.group, node);
        self.durable.sync_changed(id, periodic, raw.raft.prs().get(id).map_or(0, |p| p.matched));
    }

    /// Follower `from` holds its log up to `index`, an
    /// entry of `term`, on disk (`PeerMsg::Durable`).
    pub(crate) fn on_durable(&mut self, from: NodeId, index: u64, term: u64) {
        self.durable.report(to_raft(self.group, from), index, term, self.term);
    }

    /// Something waits for the quorum-durable index.
    fn waits_durable(&self) -> bool {
        self.outbox.waits_durable() || self.acks.as_ref().is_some_and(AckGate::waits)
    }

    /// Gated: let the outbox send the entries the quorum-durable
    /// index now covers and send the acknowledgements it covers (`own` is
    /// this member's durable index and its entry's term), and ask for a
    /// syncfs while any waits. An acknowledgement of an epoch the stream
    /// has left since is dropped: the source takes none of it.
    pub(crate) fn open_durable(&mut self, raw: &Raw, own: (u64, u64), env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if !self.waits_durable() {
            return;
        }
        let quorum = self.quorum_durable(raw, own, env);
        if self.outbox.durable(quorum) {
            sink.wake = true;
        }
        if let Some(gate) = self.acks.as_mut() {
            let mut due = std::mem::take(&mut self.acks_due);
            gate.durable(quorum, &mut due);
            for a in due.drain(..) {
                if a.epoch == self.state.inbound_epoch(a.stream) {
                    sink.peer.push((a.to, self.ack_msg(a.stream, Some(a.applied), env.routing)));
                }
            }
            self.acks_due = due;
        }
        if self.waits_durable() {
            env.wait_for_syncfs(self.group);
        }
    }

    /// Answer "done" to `admin`, applied at log index `index` or answered from
    /// the state as of it: at once, or gated once a quorum holds
    /// the entry on disk, as a power loss would take back the step with its
    /// sync window after the helper went on with the next one
    /// (`release_answers`).
    pub(crate) fn answer_admin(&mut self, admin: Admin, index: u64, sink: &mut Sink<E>) {
        match self.held.as_mut() {
            Some(held) => held.hold(admin, index),
            None => sink.admin_done(admin, Ok(())),
        }
    }

    /// Gated: send the held answers the quorum-durable index
    /// covers (`own` is this member's durable index and its entry's term),
    /// and ask for a syncfs while any waits.
    pub(crate) fn release_answers(&mut self, raw: &Raw, own: (u64, u64), env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if !self.kept_wait.is_empty() {
            let prs = raw.raft.prs();
            let voters = prs.conf().voters();
            if voters.ids().iter().count() <= 1 {
                // Now a snapshot is needed. A retry takes the single-voter path.
                for (_, admin) in self.kept_wait.drain(..) {
                    sink.admin_done(admin, Err("membership changed; check the stored snapshot again".into()));
                }
            } else {
                let local = if env.cfg.sync_on_commit { (raw.raft.raft_log.persisted, self.term) } else { own };
                let all = self.durable.all(to_raft(self.group, env.cfg.node), local, self.term, voters,
                    |id| env.periodic.contains(from_raft(self.group, id)), |id| prs.get(id).map_or(0, |p| p.matched));
                while self.kept_wait.front().is_some_and(|(index, _)| *index <= all) {
                    if let Some((_, admin)) = self.kept_wait.pop_front() {
                        sink.admin_done(admin, Ok(()));
                    }
                }
                if self.kept_wait.back().is_some_and(|(index, _)| local.1 != self.term || local.0 < *index) {
                    env.wait_for_syncfs(self.group);
                }
            }
        }
        if self.held.as_ref().is_none_or(HeldAnswers::is_empty) {
            return;
        }
        let quorum = self.quorum_durable(raw, own, env);
        let Some(held) = self.held.as_mut() else { return };
        let mut done = Vec::new();
        held.release(quorum, &mut done);
        if !held.is_empty() {
            env.wait_for_syncfs(self.group);
        }
        for admin in done {
            sink.admin_done(admin, Ok(()));
        }
    }

    /// Start the writer's next job; an append that fails at once is
    /// handled like any failed write.
    fn kick_writer(&mut self, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if let Some(mark) = self.follow.as_ref().map(|f| f.quorum_mark(raw.raft.term)) {
            self.writer.lower_durable(LogIndex(mark));
        }
        // Each failed start drops its job, so this ends.
        while let Some(res) = self.writer.kick(&mut self.state, sink) {
            self.write_result(res, raw, env, sink);
        }
        self.whole_reads(env.disk, sink);
    }

    /// A write finished: reads parked behind its bytes open now, or fail
    /// with it.
    fn write_result(&mut self, res: Result<Written, WriteFailed>, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let (failed, spill_failed) = match &res {
            Ok(w) if self.writer.writing(&w.path) => {
                self.feed_written(w, sink);
                self.prepares.on_landed(&w.path, &self.writer, env.disk, sink);
                self.writes.on_landed(&w.path, &self.writer, env.disk, sink);
                self.spill_reads.on_landed(&w.path, &self.writer, env.disk, sink);
                (Vec::new(), Vec::new())
            }
            Ok(w) => {
                self.feed_written(w, sink);
                self.prepares.on_file_written(&w.path, env.disk, sink);
                self.writes.on_file_written(&w.path, env.disk, sink);
                self.spill_reads.on_file_written(&w.path, env.disk, sink);
                (Vec::new(), Vec::new())
            }
            Err(f) => {
                let mut failed = self.prepares.on_file_failed(&f.path, &f.why, env.disk);
                failed.extend(self.writes.on_file_failed(&f.path, &f.why, env.disk));
                (failed, self.spill_reads.on_file_failed(&f.path, &f.why, env.disk))
            }
        };
        self.file_written(res, sink);
        for done in failed {
            self.read_done(done, raw, env, sink);
        }
        for done in spill_failed {
            self.spill_done(done, env, sink);
        }
    }

    /// The snapshot at `index` is durable here.
    fn snapshot_written(&mut self, index: LogIndex, now: Mono) {
        self.state.snapshot_done(index);
        if self.trim.wrote_snapshot(index) {
            self.trim_tracker_full();
        }
        // Whole after one of ours: that one was not verified in time.
        let unverified = self.snapshot_whole && self.own_snapshot_at.is_some();
        self.snapshot_wait_ms = if unverified { self.snapshot_wait_ms.saturating_mul(2).min(SNAPSHOT_VERIFY_WAIT_MAX_MS) } else { SNAPSHOT_VERIFY_WAIT_MS };
        if self.snapshot_whole {
            self.whole_snapshot = Some(index);
        }
        self.last_snapshot_index = index;
        self.own_snapshot_at = Some(now);
        self.snapshot_retry = None;
    }

    /// `GroupStatus::snap_whole`.
    pub fn whole_snapshot(&self) -> Option<LogIndex> {
        self.whole_snapshot
    }

    fn file_written(&mut self, res: Result<Written, WriteFailed>, sink: &mut Sink<E>) {
        if let Some(f) = self.follow.as_mut() {
            // A follower uploads nothing. Without a segment it cannot serve
            // those entries: the group drops this copy (`Follow::broken`).
            if let Err(e) = res {
                f.broken.get_or_insert(format!("writing {} failed: {}", e.path, e.why));
            }
            return;
        }
        match res {
            // An append that leaves the segment open: nothing to upload yet.
            Ok(w) if !w.closed => {}
            Ok(w) => {
                let object = match &w.kind {
                    WriteKind::Snapshot => {
                        self.snapshot_written(w.index, sink.now);
                        Uploaded::Snapshot { index: w.index }
                    }
                    WriteKind::Side(time) => {
                        if self.trim.wrote_side(w.index) {
                            self.trim_tracker_full();
                        }
                        Uploaded::Side { index: w.index, time: *time }
                    }
                    WriteKind::Warm(i) => Uploaded::Warm { index: *i },
                    WriteKind::Export { unit, admin } => {
                        match admin {
                            // The base is out: its delta may be asked for.
                            Admin::ExportLive { base: None, .. } => {
                                if let Some(p) = self.precopy.as_mut().filter(|p| p.unit == *unit) {
                                    p.file = Some((w.crc, w.len));
                                }
                            }
                            // The move's last export: snapshots go on.
                            Admin::ExportLive { base: Some(_), .. } => self.precopy = None,
                            _ => {}
                        }
                        sink.admin_done(admin.clone(), Ok(()));
                        for a in std::mem::take(&mut self.export_also) {
                            sink.admin_done(a, Ok(()));
                        }
                        Uploaded::Export { unit: *unit }
                    }
                };
                sink.helper.push(FromEngine::Upload { group: self.group, object, path: w.path, sum: Some((w.len, w.crc)) });
            }
            Err(f) => match f.kind {
                // The slice already left RAM: without the segment this
                // leader cannot serve those entries. A new leader rebuilds
                // it by replaying the log.
                WriteKind::Warm(i) => sink.fail(format!("group {}: writing warm segment {} failed: {}", self.group.0, i.0, f.why)),
                // Every key the snapshot covered, written into the failed
                // file or not, goes into the next one (`snapshot_abort`),
                // so the delta chain has no hole. Retried after a backoff:
                // a full disk is a fault the engine survives.
                // The snapshot queued after it goes too: a snapshot file
                // never exists without its part.
                WriteKind::Snapshot | WriteKind::Side(_) => {
                    // It reads the units out of RAM from the files before it.
                    // With a bad one no snapshot would ever end: a new start
                    // fetches that file again.
                    if let Some(why) = self.state.snapshot_failed() {
                        return sink.fail(format!("group {}: a snapshot file on this disk does not decode: {why}", self.group.0));
                    }
                    self.writer.drop_queued_snapshot();
                    self.state.snapshot_abort();
                    let wait = self.snapshot_retry.map_or(SNAPSHOT_RETRY_MS, |(_, w)| w.saturating_mul(2)).min(SNAPSHOT_RETRY_MAX_MS);
                    self.snapshot_retry = Some((sink.now.plus_ms(wait), wait));
                    warn!(self.log, "snapshot write failed; retrying"; "group" => self.group.0, "error" => f.why, "in_ms" => wait);
                }
                WriteKind::Export { admin, .. } => {
                    self.state.export_abort();
                    if matches!(admin, Admin::ExportLive { base: None, .. }) {
                        self.precopy = None;
                    }
                    for a in std::mem::take(&mut self.export_also) {
                        sink.admin_done(a, Err(f.why.clone()));
                    }
                    sink.admin_done(admin, Err(f.why));
                }
            },
        }
    }

    /// The helper verified an upload.
    pub fn on_verified(&mut self, object: &Uploaded, dc: DcId) {
        self.trim.verified(object, dc);
    }

    /// True while a move may still read an export of `unit` made here: the
    /// unit is frozen for it, or its live base is open.
    pub fn export_wanted(&self, unit: MoveUnit, now: Mono) -> bool {
        self.state.frozen(unit) || (self.snapshot_held(now) && self.precopy.as_ref().is_some_and(|p| p.unit == unit))
    }

    /// True if the trims wait for `object`'s copy in a DC other than
    /// `home` (see `TrimTracker::awaits_elsewhere`).
    pub fn awaits_copy_elsewhere(&self, object: &Uploaded, home: DcId) -> bool {
        self.trim.awaits_elsewhere(object, home)
    }

    /// A helper fetch finished. Returns false if not ours.
    pub fn on_fetched(&mut self, request: u64, result: Result<String, String>, covers: Option<LogIndex>, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> bool {
        if matches!(self.load, LoadStep::FetchingSide { request: r, .. } if r == request) {
            let LoadStep::FetchingSide { files, index, chain, .. } = std::mem::replace(&mut self.load, LoadStep::Done) else { return true };
            match result {
                Ok(part) => self.on_side_fetched(part, files, index, chain, sink),
                Err(e) => self.side_failed(index, chain, e, env, sink),
            }
            return true;
        }
        if let LoadStep::Fetching { request: r, needed } = self.load {
            if r == request {
                let last = LogIndex(raw.raft.raft_log.last_index());
                self.on_snapshot_fetched(result.and_then(|at| base_at(at, covers, needed, last)), sink);
                return true;
            }
        }
        if let Some(st) = &mut self.staging {
            if st.step_is_fetch(request) {
                match result {
                    Ok(path) => {
                        self.state.import_stage_begin(st.unit);
                        let mut feed = FileFeed::new(self.group, vec![path], None);
                        let ev = feed.advance(sink);
                        st.step = StageStep::Feeding(feed);
                        if let Some(ev) = ev {
                            self.on_stage_event(ev, raw, env, sink);
                        }
                    }
                    Err(e) => self.stage_failed(e, sink),
                }
                return true;
            }
        }
        false
    }

    /// The download of `path` ended (`copy`: where its copy is): the reads
    /// waiting for it go on.
    pub fn on_downloaded(&mut self, path: &str, copy: &Result<String, String>, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let mut done = self.prepares.on_downloaded(path, copy, env.disk, sink);
        done.extend(self.writes.on_downloaded(path, copy, env.disk, sink));
        for d in done {
            self.read_done(d, raw, env, sink);
        }
        for d in self.spill_reads.on_downloaded(path, copy, env.disk, sink) {
            self.spill_done(d, env, sink);
        }
        self.feed_downloaded(path, copy, env, sink);
    }

    // ----- import staging -----------------------------------------------

    fn staging_blocks_apply(&self) -> bool {
        matches!(&self.staging, Some(Staging { then: AfterStage::Apply, .. }))
    }

    fn start_staging(&mut self, unit: MoveUnit, object: ObjectRef, then: AfterStage, sink: &mut Sink<E>) {
        self.drop_staging(sink);
        let request = sink.fetch(self.group, Uploaded::Export { unit }, Some(object.clone()));
        self.staging = Some(Staging { unit, object, then, step: StageStep::Fetching(request), also: Vec::new() });
    }

    /// End a staging that is replaced, or whose move aborts, before it
    /// finished: close its file, forget what was read and answer its admin
    /// steps "retry later".
    fn drop_staging(&mut self, sink: &mut Sink<E>) {
        let Some(st) = self.staging.take() else { return };
        if let StageStep::Feeding(mut feed) = st.step {
            feed.close(sink);
            self.state.import_stage_abort();
        }
        if let AfterStage::Propose(admin) = st.then {
            for a in std::iter::once(admin).chain(st.also) {
                sink.admin_done(a, Err("import staging replaced; retry later".into()));
            }
        }
    }

    fn on_stage_event(&mut self, mut ev: FeedEvent, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        loop {
            let Some(Staging { step: StageStep::Feeding(feed), unit, .. }) = &mut self.staging else { return };
            match ev {
                FeedEvent::Chunk(bytes) => {
                    if let Err(e) = self.state.import_stage_chunk(*unit, &bytes) {
                        feed.close(sink);
                        self.stage_failed(format!("{:?}", e), sink);
                        return;
                    }
                    match feed.advance(sink) {
                        Some(next) => ev = next,
                        None => return,
                    }
                }
                FeedEvent::Failed(why) => {
                    feed.close(sink);
                    self.stage_failed(why, sink);
                    return;
                }
                FeedEvent::Done => {
                    let Some(st) = self.staging.take() else { return };
                    let proposing = matches!(st.then, AfterStage::Propose(_));
                    match self.state.import_stage_finish(st.unit, st.object.crc) {
                        // Imported units stay in RAM until the next snapshot:
                        // past the RAM cache's budget the move aborts.
                        Ok(()) if Self::evicting() && proposing && !self.state.import_fits() => {
                            self.staging = Some(st);
                            self.stage_failed("units full: the import's units do not fit in units_ram_mib beside the changed ones; abort the move".into(), sink);
                        }
                        Ok(()) => match st.then {
                            AfterStage::Propose(admin) => {
                                self.propose_imports(std::iter::once(admin).chain(st.also), raw, env, sink);
                            }
                            AfterStage::Apply => sink.wake = true,
                        },
                        Err(e) => {
                            self.staging = Some(st);
                            self.stage_failed(e, sink);
                        }
                    }
                    return;
                }
            }
        }
    }

    fn stage_failed(&mut self, why: String, sink: &mut Sink<E>) {
        let Some(st) = self.staging.take() else { return };
        // A staging that is still fetching has no copy yet: one that is here is
        // another import's, whose entry is still to be applied.
        if matches!(st.step, StageStep::Feeding(_)) {
            self.state.import_stage_abort();
        }
        match st.then {
            AfterStage::Propose(admin) => {
                for a in st.also {
                    sink.admin_done(a, Err(why.clone()));
                }
                sink.admin_done(admin, Err(why));
            }
            AfterStage::Apply => {
                // The log needs this object; keep trying (S3 may be back).
                warn!(self.log, "import staging failed, retrying"; "group" => self.group.0, "error" => why);
                let step = StageStep::Retry(sink.now.plus_ms(FETCH_RETRY_MS));
                self.staging = Some(Staging { unit: st.unit, object: st.object, then: AfterStage::Apply, step, also: Vec::new() });
            }
        }
    }

    // ----- admin --------------------------------------------------------

    /// A leader-only admin step.
    pub fn admin(&mut self, admin: Admin, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if self.phase != Phase::Serving {
            sink.admin_done(admin, Err("leader is loading".into()));
            return;
        }
        // The helper merged runs we listed in `IndexRuns`; apply checks
        // they are still the key's runs. Handled before `match &admin` so
        // `admin` moves into `Waiter::Admin` without cloning `keys` twice.
        if let Admin::IndexMerge { merged, keys, .. } = &admin {
            let est = index_merge_bytes(merged, keys);
            let cmd = E::Cmd::from(IndexMerge { merged: merged.clone(), keys: keys.clone() });
            let bytes = E::cmd_bytes(&cmd).max(est);
            self.propose_sized(cmd, bytes, Waiter::Admin(admin), raw, env, sink);
            return;
        }
        let mv = |cmd: MoveCmd| Some(E::Cmd::from(CoreCmd::Move(cmd)));
        let cmd = match &admin {
            // The map is past the epoch it names: a mover asks a group restored
            // from an older copy for what a move brought (`cluster::came` of the
            // helper). A copy from before that move went since, too.
            Admin::Freeze { unit: unit @ MoveUnit::VShard(v), epoch, .. } if env.routing.owner_entry(*v).is_some_and(|o| o.epoch.0 > *epoch) => {
                mv(MoveCmd::FreezeStray { unit: *unit, epoch: *epoch })
            }
            Admin::FreezeStray { unit, epoch, .. } => mv(MoveCmd::FreezeStray { unit: *unit, epoch: *epoch }),
            Admin::Freeze { unit, epoch, .. } => mv(MoveCmd::Freeze { unit: *unit, epoch: *epoch }),
            Admin::Activate { unit, epoch, .. } => mv(MoveCmd::Activate { unit: *unit, epoch: *epoch }),
            Admin::Release { unit, home, epoch, .. } => mv(MoveCmd::Release { unit: *unit, home: *home, epoch: *epoch }),
            Admin::Unfreeze { unit, epoch, .. } => {
                // The move was given up, before or after its freeze: no
                // delta comes, and its base holds snapshots no longer.
                if self.precopy.as_ref().is_some_and(|p| p.unit == *unit) {
                    self.precopy = None;
                }
                mv(MoveCmd::Unfreeze { unit: *unit, epoch: *epoch })
            }
            Admin::DropImport { unit, epoch, .. } => {
                // Its import may still be staged: proposed after this drop,
                // the copy would stay, owned by no move.
                if self.staging.as_ref().is_some_and(|st| st.unit == *unit && matches!(st.then, AfterStage::Propose(_))) {
                    self.drop_staging(sink);
                }
                mv(MoveCmd::DropImport { unit: *unit, epoch: *epoch })
            }
            Admin::Export { unit, .. } | Admin::ExportLive { unit, .. } => {
                if self.writer.export_admin() == Some(&admin) && self.export_also.len() < REPEATS_MAX {
                    // A retry of the running export: same answer when done.
                    self.export_also.push(admin.clone());
                } else if self.writer.has_export() {
                    sink.admin_done(admin.clone(), Err("an export is already running".into()));
                } else if Self::evicting() && !self.move_ready(*unit, env.disk, sink) {
                    // Every unit it exports must be in RAM: it starts once
                    // they are (`move_loads_in`).
                    self.wait_for_units(admin.clone(), sink);
                } else {
                    match self.begin_export(&admin, *unit, sink.now) {
                        Ok(()) => {
                            self.writer.push_export(*unit, admin.clone(), files::export_path::<E>(*unit), self.state.applied());
                            self.kick_writer(raw, env, sink);
                        }
                        Err(e) => sink.admin_done(admin.clone(), Err(e)),
                    }
                }
                None
            }
            Admin::Import { unit, object, .. } | Admin::ImportDelta { unit, object, .. }
                if self.state.imported(*unit, object, matches!(admin, Admin::ImportDelta { .. })) =>
            {
                // Its first answer was lost, or waits for a quorum's disks as
                // this one does.
                self.answer_admin(admin.clone(), self.state.applied().0, sink);
                None
            }
            Admin::Import { unit, object, .. } | Admin::ImportDelta { unit, object, .. } => {
                let same = self.staging.as_ref().filter(|st| st.unit == *unit && st.object == *object);
                if let Some(applying) = same.map(|st| matches!(st.then, AfterStage::Apply)) {
                    if applying {
                        // The log already holds this import; propose the
                        // repeat behind it (a no-op once applied), closing
                        // the batch at once so no second import shares it.
                        self.propose_imports(std::iter::once(admin.clone()), raw, env, sink);
                    } else if let Some(st) = self.staging.as_mut().filter(|st| st.also.len() < REPEATS_MAX) {
                        // A retry of the import being staged.
                        st.also.push(admin.clone());
                    } else {
                        sink.admin_done(admin.clone(), Err("too many repeats; retry later".into()));
                    }
                } else if self.staging.is_some() {
                    sink.admin_done(admin.clone(), Err("an import is already staging".into()));
                } else if let Some(why) = self.import_refused(&admin) {
                    // The mover repeats a refused step until its time is over:
                    // its export is not fetched, and by every member, each time.
                    sink.admin_done(admin.clone(), Err(why));
                } else {
                    self.start_staging(*unit, object.clone(), AfterStage::Propose(admin.clone()), sink);
                }
                None
            }
            Admin::SetFollowers { mode, .. } => {
                if Self::evicting() {
                    // A follower's changed units could never leave RAM: it
                    // writes no snapshot they could be clean in.
                    sink.admin_done(admin.clone(), Err("followers of an engine with evicting units keep the log only".into()));
                    None
                } else {
                    if !self.batch_own.is_empty() {
                        self.close_batch(Close::Other, raw, env, sink);
                    }
                    let tune = GroupTune { followers: *mode, ..self.own_tune() };
                    Some(E::Cmd::from(CoreCmd::SetGroupTune(tune)))
                }
            }
            Admin::SetReplicas { count, .. } => {
                if Self::evicting() {
                    // A replica's changed units could never leave RAM: it
                    // writes no snapshot they could be clean in.
                    sink.admin_done(admin.clone(), Err("an engine with evicting units has no read replicas".into()));
                    None
                } else if *count > 0 && env.cfg.voters == Voters::ONE {
                    // Its groups have no learners (`members_fit`).
                    sink.admin_done(admin.clone(), Err("a 1-voter group has no read replicas".into()));
                    None
                } else {
                    if !self.batch_own.is_empty() {
                        self.close_batch(Close::Other, raw, env, sink);
                    }
                    let tune = GroupTune { replicas: *count, ..self.own_tune() };
                    Some(E::Cmd::from(CoreCmd::SetGroupTune(tune)))
                }
            }
            // The epoch of a key out of RAM is not known.
            Admin::Kept { unit, .. } if Self::evicting() && matches!(unit, MoveUnit::Key(_)) && !self.move_ready(*unit, env.disk, sink) => {
                self.wait_for_units(admin.clone(), sink);
                None
            }
            Admin::Kept { unit, epoch, .. } => {
                match self.kept(*unit, *epoch, raw, env) {
                    Ok(()) if raw.raft.prs().conf().voters().ids().iter().count() > 1 => {
                        // A helper may time out and ask again while a voter is down.
                        if self.kept_wait.len() >= 4096 || self.kept_wait.iter().any(|(_, a)| a == &admin) {
                            sink.admin_done(admin.clone(), Err("waiting for all voters".into()));
                        } else {
                            self.kept_wait.push_back((self.state.applied().0, admin.clone()));
                        }
                    }
                    Ok(()) => self.answer_admin(admin.clone(), self.state.applied().0, sink),
                    Err(why) => sink.admin_done(admin.clone(), Err(why)),
                }
                None
            }
            _ => {
                sink.admin_done(admin.clone(), Err("not a leader step".into()));
                None
            }
        };
        if let Some(cmd) = cmd {
            self.propose(cmd, Waiter::Admin(admin), raw, env, sink);
        }
    }

    /// Why the import step `admin` would be refused now, whatever its export
    /// holds. (That of a delta depends on it.)
    fn import_refused(&self, admin: &Admin) -> Option<String> {
        let Admin::Import { unit, .. } = admin else { return None };
        let why = self.state.import_allowed(*unit).err()?;
        E::reply_error(&error_reply::<E>(why))
    }

    /// `admin` starts again once the units it needs are in RAM
    /// (`move_loads_in`).
    fn wait_for_units(&mut self, admin: Admin, sink: &mut Sink<E>) {
        if let Some(old) = self.units_wait.replace(admin.clone()).filter(|old| *old != admin) {
            sink.admin_done(old, Err("another move's step came first".into()));
        }
    }

    /// Start the state's export for an `Export` or `ExportLive` step.
    fn begin_export(&mut self, admin: &Admin, unit: MoveUnit, now: Mono) -> Result<(), String> {
        match admin {
            Admin::ExportLive { base: None, .. } => {
                let index = self.state.export_base_begin(unit)?;
                self.precopy = Some(Precopy { unit, index, file: None, at: now });
                Ok(())
            }
            Admin::ExportLive { base: Some(base), .. } => match self.precopy_base(unit, base, now) {
                Some(index) => self.state.export_delta_begin(unit, index),
                None => Err("this leader holds no open base of that unit (exported by another leadership, or past its hold); abort the move".into()),
            },
            Admin::Export { epoch, .. } => self.state.export_begin(unit, *epoch),
            _ => Err("not an export".into()),
        }
    }

    // ----- end ----------------------------------------------------------

    /// Refuse every read waiting here with `err`, and every follower's ask.
    pub fn refuse_reads(&mut self, err: &CoreError, hint: Option<NodeId>, sink: &mut Sink<E>) {
        let mut asks = std::mem::take(&mut self.asks);
        for c in self.reads.drain_all(&mut asks) {
            sink.replies.push((c, error_reply::<E>(err.clone())));
        }
        self.refuse_asks(asks, hint, sink);
    }

    /// Leadership is over: fail everything waiting with `NotLeader`, answer
    /// waiting admin steps, and close files.
    pub fn abandon(mut self, hint: Option<NodeId>, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let err = CoreError::NotLeader { hint };
        let parked = self.unit_loads_end(&err, env.disk, sink);
        // Subscribers move to the next leader (a follower copy has none).
        if self.follow.is_none() {
            env.subs.ended(self.group, hint);
        }
        // The open batch was never proposed; pending ones were.
        let mut waiters = self.batcher.abandon();
        let proposed: Vec<Waiter> = self.pending.drain().flat_map(|p| p.waiters).collect();
        // Outbox reads need no answer: the next leader sends from its state.
        self.spill_reads.cancel_all(env.disk, sink);
        self.feed_abandon(hint, env, sink);
        if let Some(sw) = self.sweep.take() {
            sw.cancel(sink);
        }
        let mut cancelled = self.prepares.cancel_all(env.disk, sink);
        cancelled.extend(self.writes.cancel_all(env.disk, sink));
        cancelled.extend(parked);
        for purpose in cancelled {
            match purpose {
                ReadFor::Prepare(w, _) => waiters.push(w),
                ReadFor::Query(c, ..) => sink.replies.push((c, error_reply::<E>(err.clone()))),
                // The group's cache entries and fills are dropped with it.
                ReadFor::Fill(..) => {}
                ReadFor::Delivery(..) => {}
                ReadFor::Repair => {}
                ReadFor::Timer(_) => {}
            }
        }
        self.refuse_reads(&err, hint, sink);
        for w in waiters {
            match w {
                Waiter::Client(c, _) | Waiter::Retry(c, _) => sink.replies.push((c, error_reply::<E>(err.clone()))),
                Waiter::Admin(a) => sink.admin_done(a, Err("leadership lost before it was proposed".into())),
                _ => {}
            }
        }
        for w in proposed {
            match w {
                Waiter::Client(c, _) | Waiter::Retry(c, _) => sink.replies.push((c, error_reply::<E>(err.clone()))),
                Waiter::Admin(a) => sink.admin_unknown(a),
                _ => {}
            }
        }
        // Applied, but not yet durable: the step may still be lost.
        for (_, a) in self.kept_wait.drain(..) {
            sink.admin_unknown(a);
        }
        for a in self.held.iter_mut().flat_map(HeldAnswers::drain) {
            sink.admin_unknown(a);
        }
        for a in self.writer.cancel_all(sink).into_iter().chain(std::mem::take(&mut self.export_also)) {
            sink.admin_done(a, Err("leadership lost".into()));
        }
        if let Some(mut st) = self.staging.take() {
            if let StageStep::Feeding(feed) = &mut st.step {
                feed.close(sink);
            }
            if let AfterStage::Propose(a) = st.then {
                sink.admin_done(a, Err("leadership lost".into()));
            }
            for a in st.also {
                sink.admin_done(a, Err("leadership lost".into()));
            }
        }
        if let LoadStep::Feeding(feed, ..) = &mut self.load {
            feed.close(sink);
        }
    }
}

impl Staging {
    fn step_is_fetch(&self, request: u64) -> bool {
        matches!(self.step, StageStep::Fetching(r) if r == request)
    }
}

/// The group's reindex job (one in flight per group):
/// when it was handed to the helper. Unanswered for `MERGE_RETRY_MS`, it
/// is handed out again. A key it could not build waits that long, not the
/// others.
#[derive(Default)]
struct MergeJob {
    sent: Option<Mono>,
    /// Keys in the job in flight.
    keys: usize,
    /// The `gen` of the first job handed out since the last answer: the
    /// state does not know the files from there on yet.
    gen: Option<LogIndex>,
    /// No job goes out before this.
    paused: Mono,
    /// The keys that could not be built, with when the jobs list each again.
    held: BTreeMap<Key, Mono>,
}

impl MergeJob {
    /// True if a new job may go out now.
    fn free(&self, now: Mono) -> bool {
        now >= self.paused && self.sent.is_none_or(|at| now.since(at) >= MERGE_RETRY_MS.saturating_mul(1_000_000))
    }

    /// True if `key` is left out of the jobs now.
    fn holds(&self, key: Key, now: Mono) -> bool {
        self.held.get(&key).is_some_and(|until| now < *until)
    }

    /// Job `gen`, of `keys` keys, went out.
    fn sent(&mut self, now: Mono, keys: usize, gen: LogIndex) {
        self.sent = Some(now);
        self.keys = keys;
        self.gen.get_or_insert(gen);
    }

    /// The helper's `IndexMerge` was settled.
    fn answered(&mut self) {
        (self.sent, self.keys, self.gen) = (None, 0, None);
    }

    /// The job could not build `keys`, and is `over` if none was built. The
    /// next one goes out at once if these keys were the reason and all of them
    /// are left out of it, else after `pause_ms`.
    fn failed(&mut self, now: Mono, keys: Vec<Key>, over: bool, pause_ms: u64) {
        self.held.retain(|_, until| now < *until);
        let room = MERGE_HELD_MAX.saturating_sub(self.held.len());
        let without_them = !keys.is_empty() && keys.len() <= room;
        self.held.extend(keys.into_iter().take(room).map(|k| (k, now.plus_ms(MERGE_RETRY_MS))));
        if over {
            self.answered();
            if !without_them {
                self.paused = now.plus_ms(pause_ms);
            }
        }
    }
}

/// The fetched base `at` with the index it covers, if usable: at or above
/// `needed` (the log holds every entry after that) and within the log
/// (`last`). A leader's log holds every committed entry, so a snapshot
/// index past it cannot come from this group's chain; it is refused (and
/// fetched again) rather than cutting the leader's log.
fn base_at(at: String, covers: Option<LogIndex>, needed: LogIndex, last: LogIndex) -> Result<(String, LogIndex), String> {
    match covers {
        Some(s) if s >= needed && s <= last => Ok((at, s)),
        Some(s) => Err(format!("fetched base at {} is outside {}..={}", s.0, needed.0, last.0)),
        None => Err("the fetched base has no index".into()),
    }
}

/// A slow cadence: due at the first call, then once per period.
#[derive(Debug, Default)]
struct Cadence {
    next: Mono,
}

impl Cadence {
    /// True if due at `now` (then the next is `every_ms` later).
    fn due(&mut self, now: Mono, every_ms: u64) -> bool {
        if now < self.next {
            return false;
        }
        self.next = now.plus_ms(every_ms);
        true
    }

    /// As `due`, but first due `turn_ms` after the first call: many that begin
    /// at once then do not all come due together.
    fn due_at(&mut self, now: Mono, turn_ms: u64, every_ms: u64) -> bool {
        if self.next == Mono::default() {
            self.next = now.plus_ms(turn_ms);
        }
        self.due(now, every_ms)
    }
}

/// Cut a key's listed runs (its block first, then slice runs, oldest
/// first) before the first run of this group's warm segments that is not
/// fully written (`written`: a segment's written bytes if our writer still
/// writes it). The helper reads those bytes from the local file, so only
/// written ones may go; they never change (replay writes the same bytes).
/// False if the cut left nothing to fold: no run, or the key's block
/// alone. A list that was a block alone to begin with (a key moved in with
/// its block in another group's file) is uncut and sent as is.
fn cut_unwritten(group: GroupId, runs: &mut Vec<RunRef>, mut written: impl FnMut(LogIndex) -> Option<u64>) -> bool {
    let unwritten = runs.iter().position(|r| match r.file {
        RunFile::Warm { group: g, seg } if g == group => written(seg).is_some_and(|w| r.offset.saturating_add(r.len) > w),
        _ => false,
    });
    let Some(n) = unwritten else { return !runs.is_empty() };
    cut_at(runs, n)
}

/// Keep the first `n` of a key's runs, fewer than there are. False if that
/// leaves nothing to fold (`cut_unwritten`).
fn cut_at(runs: &mut Vec<RunRef>, n: usize) -> bool {
    runs.truncate(n);
    !matches!(runs.as_slice(), [] | [RunRef { file: RunFile::Merged(_), .. }])
}

/// The room left in a reindex job.
struct JobRoom {
    left: usize,
    /// Where a run is encoded to know its size.
    buf: Vec<u8>,
}

impl JobRoom {
    /// Cut a key's runs to those that fit. Once one did not, the job is
    /// full: later keys wait for the next. As `cut_unwritten` otherwise.
    fn cut(&mut self, runs: &mut Vec<RunRef>) -> bool {
        for n in 0..runs.len() {
            self.buf.clear();
            runs[n].encode(&mut self.buf);
            if self.buf.len() > self.left {
                self.left = 0;
                return cut_at(runs, n);
            }
            self.left -= self.buf.len();
        }
        true
    }
}

/// True if a batch holds a `Slice`.
fn has_slice<C: LogCmd>(cmds: &[C]) -> bool {
    cmds.iter().any(|c| matches!(c.core(), Some(CoreCmdRef::Slice(_))))
}

/// The log command an import step proposes (`Import` or `ImportDelta`).
fn import_cmd(admin: &Admin) -> Option<CoreCmd> {
    match admin {
        Admin::Import { unit, object, .. } => Some(CoreCmd::Move(MoveCmd::Import { unit: *unit, object: object.clone() })),
        Admin::ImportDelta { unit, object, epoch, .. } => {
            Some(CoreCmd::Move(MoveCmd::ImportDelta { unit: *unit, object: object.clone(), epoch: *epoch }))
        }
        _ => None,
    }
}

/// Wire-size estimate of a `DeliveryAck` command (bounced bodies + moved units).
fn ack_cmd_bytes<I: Item>(bounced: &[StreamEntry<I>], moved: &[MovedUnit]) -> usize {
    let items: usize = bounced.iter().map(|e| e.item.queue_bytes().saturating_add(32)).sum();
    items.saturating_add(moved.len().saturating_mul(24)).saturating_add(64)
}

/// Wire-size estimate of an `IndexMerge` command.
fn index_merge_bytes(merged: &ObjectRef, keys: &[KeyMerge]) -> usize {
    let mut bytes = 32usize.saturating_add(merged.key.len());
    for k in keys {
        bytes = bytes.saturating_add(48);
        for r in &k.replaces {
            bytes = bytes.saturating_add(match &r.file {
                RunFile::Warm { .. } => 33,
                RunFile::Merged(o) => 33usize.saturating_add(o.key.len()),
                RunFile::Carried(c) => 61usize.saturating_add(c.file.key.len()),
            });
        }
        bytes = bytes.saturating_add(k.freed.len().saturating_mul(32));
        bytes = bytes.saturating_add(k.carried.len().saturating_mul(12));
    }
    bytes
}

/// The unit a move step is about.
fn move_unit(m: &MoveEvent) -> MoveUnit {
    match m {
        MoveEvent::Frozen(u) | MoveEvent::Activated(u) | MoveEvent::Released(u) | MoveEvent::Unfrozen(u) => *u,
    }
}

/// The client writes of an applied batch to prepare again, by position:
/// those the engine says were refused because a fact their prepare read
/// went stale (`LeaderEngine::retry_request`). Empty (no allocation) when none was.
fn conflict_retries<E: NodeEngine>(cmds: &[E::Cmd], results: &[E::Reply]) -> Vec<(usize, E::Request)> {
    cmds.iter().zip(results).enumerate().filter_map(|(i, (cmd, reply))| E::retry_request(cmd, reply).map(|req| (i, req))).collect()
}

/// Add each destination's group, from the DC maps, to a prepared write, a
/// fired schedule or a delivery that sends others on (they go out at once
/// instead of waiting in held). `None`: the map does not name one; apply holds the entry until
/// the leader's `Requeue` names it. O(1) per destination.
#[inline]
fn fill_groups<E: NodeEngine>(state: &State<E>, cmd: &mut E::Cmd, routing: &crate::routing::Routing, retargeting: &[(GroupId, GroupId)]) {
    state.dest_keys(cmd, |d, group| *group = dest_group(routing, retargeting, d.dc, d.key.vshard()));
}

/// The group an outbox entry for `vshard` of `dc` goes to
/// (`Routing::dest_group`), or `None` (held) while a retarget from or to
/// it has not applied (`Leader::retargeting`).
#[inline]
fn dest_group(routing: &crate::routing::Routing, retargeting: &[(GroupId, GroupId)], dc: DcId, vshard: VShardId) -> Option<GroupId> {
    usable(retargeting, routing.dest_group(dc, vshard)?)
}

/// The group a `Located` of `located`'s DC names for `vshard` of `dc`,
/// followed to its successor if restored (as `Routing::dest_group`).
fn located_group(routing: &crate::routing::Routing, located: Option<(DcId, &[plinth_core::peer::Owner])>, dc: DcId, vshard: VShardId) -> Option<GroupId> {
    let (_, owners) = located.filter(|(at, _)| *at == dc)?;
    owners.iter().find(|o| o.vshard == vshard).map(|o| routing.successor(o.group))
}

/// `g`, unless a retarget from or to it has not applied.
#[inline]
fn usable(retargeting: &[(GroupId, GroupId)], g: GroupId) -> Option<GroupId> {
    (retargeting.is_empty() || !retargeting.iter().any(|(from, to)| g == *from || g == *to)).then_some(g)
}

/// Ask the helper for `dc`'s discovery entry (`FromEngine::Discover`), at
/// most once a second per DC for the whole process.
fn discover<E: NodeEngine>(dc: DcId, fresh: bool, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
    if env.routing.learned.may_discover(dc, sink.now) {
        sink.helper.push(FromEngine::Discover { dc, fresh });
    }
}

/// Where a frame for `group` of `dc` goes, and whether through a front
/// door: in this DC a member of the group; in another the leader that
/// answered last, else a front door of that DC, which forwards it (with
/// none known, the DC's entry is asked for).
fn route<E: NodeEngine>(dc: DcId, group: GroupId, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> (Option<NodeId>, bool) {
    if dc == env.routing.my_dc() {
        return (env.routing.target(group), false);
    }
    if let Some(leader) = env.routing.learned.leader(group) {
        return (Some(leader), false);
    }
    let door = env.routing.learned.door(dc);
    if door.is_none() {
        discover(dc, false, env, sink);
    }
    (door, true)
}

/// `frame` as sent: wrapped in a `Forward` naming this process if it goes
/// through a front door.
fn through_door<E: NodeEngine>(via_door: bool, frame: PeerMsg<<E as Engine>::Item>, env: &Env<'_, E>) -> PeerMsg<<E as Engine>::Item> {
    if via_door {
        PeerMsg::Forward { origin: env.cfg.node, addr: env.my_addr.to_string(), hops: 0, frame: Box::new(frame) }
    } else {
        frame
    }
}

/// A standby of `group` of another DC `dc` hears no leader: the leader's
/// node may not have its address (only a `Hello` or a forwarded frame
/// brings it). It names itself through a front door, the next one at each
/// of its `tries`; after a round of them, or with none known, the DC's entry
/// is read again.
pub(crate) fn ask_for_leader<E: NodeEngine>(group: GroupId, dc: DcId, tries: usize, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
    let doors = env.routing.learned.doors(dc);
    let (at, door) = match doors.len() {
        0 => (0, None),
        n => (tries % n, Some(doors[tries % n].0)),
    };
    if at == 0 {
        discover(dc, door.is_some(), env, sink);
    }
    if let Some(door) = door {
        sink.peer.push((door, through_door(true, PeerMsg::Standby { group }, env)));
    }
}

/// This engine hears no leader of `group`: it asks for one whether it still
/// is a member (`PeerMsg::MemberAsk` with `ctx`). In its own DC it asks every
/// voter the map names, of which one leads; in another DC a front door
/// passes it on, a different one each time.
pub(crate) fn ask_if_member<E: NodeEngine>(group: GroupId, ctx: u64, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
    match group.dc() {
        Some(dc) if dc != env.cfg.dc => {
            let doors = env.routing.learned.doors(dc);
            match doors.iter().cycle().nth(ctx as usize % doors.len().max(1)).map(|d| d.0) {
                Some(door) => sink.peer.push((door, through_door(true, PeerMsg::MemberAsk { group, ctx }, env))),
                None => discover(dc, false, env, sink),
            }
        }
        _ => {
            let others = env.routing.members(group).iter().filter(|n| **n != env.cfg.node);
            sink.peer.extend(others.map(|n| (*n, PeerMsg::MemberAsk { group, ctx })));
        }
    }
}

/// A frame to `group` of another DC `dc`, sent to `to`, was not answered:
/// if `to` was its leader, the next frame goes through a front door; if it
/// was a front door, the next door is used, and once every door failed the
/// DC's entry is read again.
fn remote_failed<E: NodeEngine>(dc: DcId, group: GroupId, to: NodeId, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
    let learned = &mut env.routing.learned;
    if learned.leader(group) == Some(to) {
        learned.leader_failed(group, to);
    } else if learned.door_failed(dc, to) {
        discover(dc, true, env, sink);
    }
}

/// Empty every list of `fx`, keeping its buffer for the next batch.
fn clear_effects<E: NodeEngine>(fx: &mut Effects<E>) {
    let Effects { results, outbox, applied, files, moves, cache, subscribed, push } = fx;
    results.clear();
    outbox.clear();
    applied.clear();
    files.clear();
    moves.clear();
    cache.clear();
    *subscribed = false;
    push.clear();
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::KeyAt;
    use plinth_kvtest::{key, Kv, KvCmd, KvReply, KvRequest};

    #[test]
    fn cleared_effects_keep_their_buffers() {
        let stream = StreamKey { src_dc: DcId(1), src_group: GroupId(1), dst_dc: DcId(1), dst_group: GroupId(2) };
        let mut fx = Effects::<Kv>::default();
        fx.results.push(KvReply::Done { version: 1 });
        fx.outbox.push((stream, StreamSeq(1)));
        fx.applied.push((stream, StreamSeq(1)));
        fx.files.push(plinth_state::FileWrite { path: "warm/1/x.seg".into(), offset: 0, bytes: vec![1], close: false, crc: crc32c::crc32c(&[1]), fed: false, tail: None });
        fx.moves.push(MoveEvent::Frozen(MoveUnit::VShard(VShardId(2))));
        fx.cache.push(());
        fx.subscribed = true;
        fx.push.push(());
        clear_effects(&mut fx);
        let lens = [fx.results.len(), fx.outbox.len(), fx.applied.len(), fx.files.len(), fx.moves.len(), fx.cache.len(), fx.push.len()];
        let caps = [
            fx.results.capacity(),
            fx.outbox.capacity(),
            fx.applied.capacity(),
            fx.files.capacity(),
            fx.moves.capacity(),
            fx.cache.capacity(),
            fx.push.capacity(),
        ];
        assert_eq!(lens, [0; 7]);
        assert!(caps.iter().all(|c| *c > 0), "{caps:?}");
        assert!(!fx.subscribed, "the next batch asks again");
    }

    #[test]
    fn proposals_are_found_at_the_front_only() {
        let mut p = Proposed::new();
        // 11 is not ours (another kind of entry between two of ours).
        p.push(10, 'a');
        p.push(12, 'c');
        assert_eq!(p.oldest(), Some(&'a'));
        assert_eq!(p.get_mut(10).copied(), Some('a'));
        assert_eq!(p.get_mut(12), None, "not the next to apply");
        assert_eq!(p.remove(10), Some('a'));
        assert_eq!(p.get_mut(11), None);
        assert_eq!(p.remove(11), None, "a foreign index takes nothing");
        assert_eq!(p.oldest(), Some(&'c'));
        if let Some(c) = p.get_mut(12) {
            *c = 'C';
        }
        p.push(13, 'd');
        assert_eq!(p.drain().collect::<String>(), "Cd", "oldest first");
        assert_eq!(p.oldest(), None);
        assert_eq!(p.remove(12), None);
    }

    #[test]
    fn commits_stamp_only_new_proposals_up_to_the_index() {
        let pending = || Pending { term: 1, waiters: Vec::new(), at: Mono(0), committed: None, bytes: 0, batch: None };
        let mut p = Proposed::new();
        for index in [10, 12, 13] {
            p.push(index, pending());
        }
        let stamps = |p: &Proposed<Pending<KvCmd>>| p.queue.iter().map(|(_, x)| x.committed).collect::<Vec<_>>();
        p.committed(12, Mono(5));
        assert_eq!(stamps(&p), vec![Some(Mono(5)), Some(Mono(5)), None]);
        // A later commit keeps the earlier stamps.
        p.committed(13, Mono(9));
        assert_eq!(stamps(&p), vec![Some(Mono(5)), Some(Mono(5)), Some(Mono(9))]);
        // Below every unstamped one: nothing changes.
        p.push(20, pending());
        p.committed(15, Mono(11));
        assert_eq!(stamps(&p)[3], None);
    }

    fn reqs(ids: &[u64]) -> Vec<(ClientRef, KvRequest)> {
        ids.iter().map(|id| (ClientRef { conn: plinth_core::io::ConnId(1), id: *id }, KvRequest::Get { key: key(1) })).collect()
    }

    fn waiting_ids(q: &ReadQueue<KvRequest>) -> Vec<(u64, u64)> {
        q.waiting.iter().map(|(i, _, c, _)| (*i, c.id)).collect()
    }

    #[test]
    fn a_read_state_ends_its_round_and_every_older_one() {
        let mut q = ReadQueue::new();
        assert!(q.end_round(5, 10, Mono(0), &mut Vec::new()).is_none());
        q.push_round(4, RoundWait { reqs: reqs(&[1]), asks: Vec::new(), at: Mono(1) });
        q.push_round(5, RoundWait { reqs: reqs(&[]), asks: Vec::new(), at: Mono(2) });
        q.push_round(6, RoundWait { reqs: reqs(&[2, 3]), asks: Vec::new(), at: Mono(3) });
        assert_eq!(q.len(), 3);
        assert!(q.end_round(9, 10, Mono(0), &mut Vec::new()).is_none(), "a stale context (an expired round) is ignored");
        assert_eq!(q.len(), 3);
        // raft dropped round 4: round 5's answer covers it.
        assert_eq!(q.end_round(5, 10, Mono(0), &mut Vec::new()), Some(Mono(2)), "the time round 5 was sent");
        assert_eq!(waiting_ids(&q), vec![(10, 1)]);
        assert_eq!((q.rounds.len(), q.in_rounds, q.len()), (1, 2, 3));
        assert_eq!(q.end_round(6, 12, Mono(0), &mut Vec::new()), Some(Mono(3)));
        assert_eq!(waiting_ids(&q), vec![(10, 1), (12, 2), (12, 3)], "in index order");
        assert!(q.end_round(6, 12, Mono(0), &mut Vec::new()).is_none(), "ends once");
        assert_eq!((q.rounds.len(), q.in_rounds, q.len()), (0, 0, 3));
    }

    #[test]
    fn a_round_that_ends_behind_a_lease_read_waits_for_its_higher_index() {
        let mut q = ReadQueue::new();
        q.push_round(4, RoundWait { reqs: reqs(&[2]), asks: Vec::new(), at: Mono(1) });
        // A lease read took the commit index 10 while the round was out.
        let (c, req) = reqs(&[1]).remove(0);
        q.waiting.push_back((10, Mono(2), c, req));
        assert_eq!(q.end_round(4, 7, Mono(3), &mut Vec::new()), Some(Mono(1)));
        assert_eq!(waiting_ids(&q), vec![(10, 1), (10, 2)], "kept in index order");
    }

    #[test]
    fn a_round_hands_its_follower_asks_and_those_of_older_rounds_to_its_end() {
        let mut q = ReadQueue::new();
        let ask = |from, ctx| Ask { from: NodeId(from), what: Question::ReadIndex(ctx) };
        q.push_round(1, RoundWait { reqs: reqs(&[1]), asks: vec![ask(2, 11)], at: Mono(1) });
        q.push_round(2, RoundWait { reqs: Vec::new(), asks: vec![ask(3, 12), ask(2, 13)], at: Mono(2) });
        q.push_round(3, RoundWait { reqs: reqs(&[2]), asks: vec![ask(3, 14)], at: Mono(3) });
        let mut asks = Vec::new();
        assert_eq!(q.end_round(2, 40, Mono(9), &mut asks), Some(Mono(2)));
        assert_eq!(asks, vec![ask(2, 11), ask(3, 12), ask(2, 13)], "round 1's ask is covered by round 2's index");
        assert_eq!(q.waiting.front().map(|w| (w.0, w.1)), Some((40, Mono(9))), "reads wait with the time the index was known");
        let mut rest = Vec::new();
        assert_eq!(q.drain_all(&mut rest).len(), 2);
        assert_eq!(rest, vec![ask(3, 14)], "a leadership that ends refuses the asks still out");
    }

    #[test]
    fn a_refused_ask_takes_only_its_own_round_out() {
        let mut q = ReadQueue::new();
        q.push_round(1, RoundWait { reqs: reqs(&[1, 2]), asks: Vec::new(), at: Mono(1) });
        q.push_round(2, RoundWait { reqs: reqs(&[3]), asks: Vec::new(), at: Mono(2) });
        assert!(q.take_round(9).is_none());
        assert_eq!(q.take_round(1).map(|r| r.reqs.len()), Some(2));
        assert_eq!((q.rounds.len(), q.in_rounds, q.len()), (1, 1, 1));
        assert!(q.end_round(1, 5, Mono(3), &mut Vec::new()).is_none(), "a refused round is not answered later");
    }

    #[test]
    fn reads_that_waited_too_long_for_their_index_are_taken_out() {
        let mut q = ReadQueue::new();
        q.push_round(1, RoundWait { reqs: reqs(&[1]), asks: Vec::new(), at: Mono(0) });
        q.end_round(1, 5, Mono(100), &mut Vec::new());
        q.push_round(2, RoundWait { reqs: reqs(&[2]), asks: Vec::new(), at: Mono(0) });
        q.end_round(2, 6, Mono(130), &mut Vec::new());
        let mut late = Vec::new();
        q.expire_waiting(Mono(149), 50, &mut late);
        assert!(late.is_empty(), "both younger than the limit");
        q.expire_waiting(Mono(150), 50, &mut late);
        assert_eq!(late.iter().map(|c| c.id).collect::<Vec<_>>(), vec![1]);
        assert_eq!(waiting_ids(&q), vec![(6, 2)]);
    }

    #[test]
    fn rounds_expire_oldest_first() {
        let mut q = ReadQueue::new();
        q.push_round(1, RoundWait { reqs: reqs(&[1, 2]), asks: Vec::new(), at: Mono(100) });
        q.push_round(2, RoundWait { reqs: reqs(&[3]), asks: Vec::new(), at: Mono(150) });
        assert!(q.expire_oldest(Mono(199), 100).is_none(), "younger than the limit");
        let r = q.expire_oldest(Mono(200), 100).map(|r| r.reqs.len());
        assert_eq!(r, Some(2));
        assert_eq!((q.in_rounds, q.len()), (1, 1));
        assert!(q.expire_oldest(Mono(249), 100).is_none());
        assert!(q.expire_oldest(Mono(250), 100).is_some());
        assert!(q.expire_oldest(Mono(999), 100).is_none(), "none left");
        assert!(q.end_round(2, 5, Mono(0), &mut Vec::new()).is_none(), "an expired round is not answered again");
        assert_eq!(q.len(), 0);
    }

    #[test]
    fn drain_all_answers_queued_out_and_waiting_reads() {
        let mut q = ReadQueue::new();
        q.queued.extend(reqs(&[1]));
        q.push_round(7, RoundWait { reqs: reqs(&[2]), asks: Vec::new(), at: Mono(0) });
        q.push_round(8, RoundWait { reqs: reqs(&[3]), asks: Vec::new(), at: Mono(0) });
        q.end_round(7, 4, Mono(0), &mut Vec::new());
        let mut ids: Vec<u64> = q.drain_all(&mut Vec::new()).iter().map(|c| c.id).collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![1, 2, 3]);
        assert_eq!(q.len(), 0);
        assert!(q.rounds.is_empty());
    }

    #[test]
    fn one_merge_job_in_flight_until_answered_or_expired() {
        let mut m = MergeJob::default();
        let t0 = Mono(1);
        assert!(m.free(t0));
        m.sent(t0, 3, LogIndex(7));
        assert!(!m.free(t0.plus_ms(1_000)), "one in flight");
        assert_eq!(m.keys, 3);
        assert!(m.free(t0.plus_ms(MERGE_RETRY_MS)), "unanswered: sent again");
        m.sent(t0.plus_ms(MERGE_RETRY_MS), 5, LogIndex(9));
        assert_eq!(m.gen, Some(LogIndex(7)), "the first may still run");
        m.answered();
        assert!(m.free(t0.plus_ms(MERGE_RETRY_MS)));
        assert_eq!((m.keys, m.gen), (0, None));
    }

    #[test]
    fn a_key_that_cannot_be_folded_holds_back_no_other() {
        let mut m = MergeJob::default();
        let (t0, k) = (Mono(1), |id| Key::new(1, id));
        // Some keys of the job failed: its `IndexMerge` still comes.
        m.sent(t0, 3, LogIndex(7));
        m.failed(t0, vec![k(1)], false, MERGE_PAUSE_MS);
        assert!(!m.free(t0) && m.holds(k(1), t0) && !m.holds(k(2), t0));
        m.answered();
        assert!(m.free(t0) && m.holds(k(1), t0), "an answer for the others changes nothing for it");
        // None was built: the next job goes out at once, without them.
        m.sent(t0, 1, LogIndex(8));
        m.failed(t0, vec![k(2)], true, MERGE_PAUSE_MS);
        assert!(m.free(t0) && m.holds(k(2), t0));
        assert_eq!((m.keys, m.gen), (0, None));
        let later = t0.plus_ms(MERGE_RETRY_MS);
        assert!(!m.holds(k(1), later) && !m.holds(k(2), later), "listed again after a while");
        // No key's fault: a short wait for the whole group.
        m.sent(later, 1, LogIndex(9));
        m.failed(later, vec![], true, MERGE_PAUSE_MS);
        assert!(!m.free(later) && m.free(later.plus_ms(MERGE_PAUSE_MS)));
        assert!(m.held.is_empty(), "keys listed again are forgotten");
        // So many keys fail that it cannot be theirs: the same wait, and no
        // more are kept than `MERGE_HELD_MAX`.
        let many = later.plus_ms(MERGE_PAUSE_MS);
        m.sent(many, 1, LogIndex(10));
        m.failed(many, (0..MERGE_HELD_MAX as u64 + 1).map(k).collect(), true, MERGE_PAUSE_MS);
        assert!(!m.free(many) && m.free(many.plus_ms(MERGE_PAUSE_MS)));
        assert_eq!(m.held.len(), MERGE_HELD_MAX);
    }

    #[test]
    fn a_fetched_base_covers_needed_and_stays_within_the_log() {
        let ok = |s: u64| base_at("f".into(), Some(LogIndex(s)), LogIndex(10), LogIndex(30));
        assert_eq!(ok(10), Ok(("f".to_string(), LogIndex(10))));
        assert_eq!(ok(25), Ok(("f".to_string(), LogIndex(25))), "above needed: replay after it");
        assert_eq!(ok(30), Ok(("f".to_string(), LogIndex(30))));
        assert!(ok(9).is_err(), "below needed: entries missing");
        assert!(ok(31).is_err(), "past the log");
        assert!(base_at("f".into(), None, LogIndex(10), LogIndex(30)).is_err());
    }

    #[test]
    fn dead_blocks_go_at_a_slow_cadence() {
        let mut c = Cadence::default();
        let t0 = Mono(5);
        assert!(c.due(t0, DEAD_BLOCKS_EVERY_MS), "a new leader lists them at once");
        assert!(!c.due(t0.plus_ms(DEAD_BLOCKS_EVERY_MS - 1), DEAD_BLOCKS_EVERY_MS));
        assert!(c.due(t0.plus_ms(DEAD_BLOCKS_EVERY_MS), DEAD_BLOCKS_EVERY_MS));
        assert!(!c.due(t0.plus_ms(DEAD_BLOCKS_EVERY_MS + 1), DEAD_BLOCKS_EVERY_MS));
    }

    #[test]
    fn reindex_jobs_stop_before_unwritten_runs() {
        let g = GroupId(1);
        let block = RunRef { file: RunFile::Merged(ObjectRef { key: "runs/1/x.blk".into(), len: 9, crc: 1 }), offset: 0, len: 9 };
        let warm = |seg: u64, offset: u64| RunRef { file: RunFile::Warm { group: g, seg: LogIndex(seg) }, offset, len: 10 };
        // Segment 5 is closed (not held); 7 is open, written up to 20.
        let written = |seg: LogIndex| (seg == LogIndex(7)).then_some(20);
        let mut runs = vec![block.clone(), warm(5, 0), warm(7, 0), warm(7, 10), warm(7, 20), warm(7, 30)];
        assert!(cut_unwritten(g, &mut runs, written));
        assert_eq!(runs, vec![block.clone(), warm(5, 0), warm(7, 0), warm(7, 10)]);
        // Another group's segment (an imported key) is never ours to cut.
        let other = RunRef { file: RunFile::Warm { group: GroupId(2), seg: LogIndex(7) }, offset: 90, len: 10 };
        let mut runs = vec![block.clone(), other.clone()];
        assert!(cut_unwritten(g, &mut runs, written));
        assert_eq!(runs.len(), 2);
        // Cut down to nothing to fold: the block alone, or no run at all.
        let mut runs = vec![block.clone(), warm(7, 20)];
        assert!(!cut_unwritten(g, &mut runs, written));
        let mut runs = vec![warm(7, 25)];
        assert!(!cut_unwritten(g, &mut runs, written));
        // A block alone from the start (moved in) goes as is.
        let mut runs = vec![block.clone()];
        assert!(cut_unwritten(g, &mut runs, written));
        assert_eq!(runs, vec![block.clone()]);
        assert!(!cut_unwritten(g, &mut Vec::new(), written));
        // A slice run alone (no block yet) is folded into the first block.
        let mut runs = vec![warm(7, 0)];
        assert!(cut_unwritten(g, &mut runs, written));
    }

    /// G4: the leader fills each destination's group from its map
    /// (`fill_groups`); a DC the map does not name stays `None`.
    /// What a `Located` names is used for its own DC only, for the
    /// vshards it names, and a restored group is followed to its successor.
    #[test]
    fn a_located_names_groups_of_its_own_dc_followed_to_their_successors() {
        use plinth_core::peer::Owner;
        let g = |n: u64| GroupId::in_dc(DcId(2), n).unwrap();
        let mut routing = crate::routing::Routing::new(DcId(1), crate::learned::Caps::of(1));
        let owners = [Owner { vshard: VShardId(4), group: g(1), epoch: MapEpoch(1) }];
        let located = Some((DcId(2), &owners[..]));
        assert_eq!(located_group(&routing, located, DcId(2), VShardId(4)), Some(g(1)));
        assert_eq!(located_group(&routing, located, DcId(3), VShardId(4)), None, "another DC");
        assert_eq!(located_group(&routing, located, DcId(2), VShardId(5)), None, "not named");
        assert_eq!(located_group(&routing, None, DcId(2), VShardId(4)), None, "no answer");
        routing.learn_restores(DcId(2), &[plinth_core::peer::Restore { from: g(1), to: g(2) }]);
        assert_eq!(located_group(&routing, located, DcId(2), VShardId(4)), Some(g(2)), "restored");
    }

    #[test]
    fn destination_groups_are_filled_from_the_map() {
        let mut routing = crate::routing::Routing::new(DcId(1), crate::learned::Caps::of(1024));
        let epoch = plinth_core::MapEpoch(1);
        routing.set_map(DcId(1), epoch, &[(key(2).vshard(), GroupId(4), epoch)]).unwrap();
        let state = State::<Kv>::new(GroupId(1), DcId(1), &plinth_core::config::Tune::default());
        let debit = |dc| KvCmd::Debit { from: key(1), to: KeyAt { key: key(2), dc: DcId(dc) }, group: None, amount: 1 };
        let mut here = debit(1);
        fill_groups(&state, &mut here, &routing, &[]);
        assert!(matches!(here, KvCmd::Debit { group: Some(GroupId(4)), .. }), "{here:?}");
        let mut elsewhere = debit(2);
        fill_groups(&state, &mut elsewhere, &routing, &[]);
        assert!(matches!(elsewhere, KvCmd::Debit { group: None, .. }), "{elsewhere:?}");
    }

    /// Minimal `Env` backing fields for `Leader<Kv>` unit tests.
    struct TestEnv {
        cfg: plinth_core::config::EngineConfig,
        routing: crate::routing::Routing,
        disks: crate::space::Disks,
        gate: crate::admission::WriteGate,
        cache: (),
        disk: crate::fds::DiskReads,
        subs: crate::subs::Subs<()>,
        sync_wanted: bool,
        syncfs: crate::env::SyncFsMarks,
        periodic: crate::durable::PeriodicNodes,
        merge_room: usize,
        leaves: crate::leave::Leaves,
    }

    impl TestEnv {
        fn new(tune: Tune) -> Self {
            let mut cfg = crate::tests::config(1);
            cfg.tune = tune;
            Self {
                cfg,
                routing: crate::routing::Routing::new(DcId(1), crate::learned::Caps::of(1024)),
                disks: crate::space::Disks::default(),
                gate: crate::admission::WriteGate::new(0, 0),
                cache: (),
                disk: crate::fds::DiskReads::new(),
                subs: crate::subs::Subs::default(),
                sync_wanted: false,
                syncfs: crate::env::SyncFsMarks::default(),
                periodic: crate::durable::PeriodicNodes::default(),
                merge_room: 0,
                leaves: crate::leave::Leaves::default(),
            }
        }

        fn env(&mut self) -> Env<'_, Kv> {
            self.env_of()
        }

        fn env_of<E: NodeEngine<Cache = (), Push = ()>>(&mut self) -> Env<'_, E> {
            Env {
                cfg: &self.cfg,
                routing: &mut self.routing,
                memory: crate::admission::MemoryLevel::Normal,
                disks: &self.disks,
                gate: &mut self.gate,
                cache: &mut self.cache,
                disk: &mut self.disk,
                subs: &mut self.subs,
                sync_wanted: &mut self.sync_wanted,
                syncfs: &mut self.syncfs,
                periodic: &self.periodic,
                fenced: false,
                clock_checked: true,
                busy: false,
                merge_room: &mut self.merge_room,
                my_addr: "",
                leaves: &self.leaves,
            }
        }
    }

    fn discard_log() -> Logger {
        Logger::root(slog::Discard, slog::o!())
    }

    fn test_raw(group: GroupId) -> Raw {
        let mut log = plinth_log::RaftLog::new(group, &Tune::default(), true);
        let mut out = Vec::new();
        log.start(Mono(0), &mut out);
        let token = match out.pop() {
            Some(Output::List { token, .. }) => token,
            other => panic!("expected List, got {other:?}"),
        };
        log.on_input(Mono(0), Input::Listed { token, result: Ok(Vec::new()) }, &mut out);
        let me = to_raft(group, crate::tests::nid(1));
        log.set_conf_state(LogIndex(0), raft::eraftpb::ConfState { voters: vec![me], ..Default::default() }, &mut out);
        let cfg = raft::Config { id: me, ..raft::Config::default() };
        let mut raw = raft::RawNode::new(&cfg, log, &discard_log()).expect("raw");
        raw.raft.become_candidate();
        raw.raft.become_leader();
        raw
    }

    #[test]
    fn ack_msg_caps_restores_within_wire_limit() {
        const COUNT: usize = 4_200;
        let g_here = GroupId::in_dc(DcId(1), 10_000).unwrap();
        let g_src = GroupId::in_dc(DcId(7), 1).unwrap();
        let stream = StreamKey { src_dc: DcId(7), src_group: g_src, dst_dc: DcId(1), dst_group: g_here };
        let mut te = TestEnv::new(Tune::default());
        let mut sink = Sink::new(Mono(0), 0, 1);
        let mut leader = Leader::<Kv>::new(g_here, 1, 1, &te.env(), discard_log(), &mut sink);
        let mut seen = BTreeSet::new();
        let mut entries = Vec::with_capacity(COUNT);
        let mut bounced = Vec::with_capacity(COUNT);
        for id in 1u64.. {
            let k = key(id);
            let v = k.vshard();
            if !seen.insert(v) {
                continue;
            }
            let i = entries.len() as u64;
            let from = GroupId::in_dc(DcId(1), i + 1).unwrap();
            let to = GroupId::in_dc(DcId(1), COUNT as u64 + i + 1).unwrap();
            entries.push((v, from, MapEpoch(1)));
            te.routing.set_restored(from, to);
            bounced.push(StreamEntry { seq: StreamSeq(i + 1), key: k, item: plinth_kvtest::KvItem::Refund { amount: 1 }, unblocks: false });
            if entries.len() == COUNT {
                break;
            }
        }
        te.routing.set_map(DcId(1), MapEpoch(1), &entries).unwrap();
        leader.state.sh.outbox.streams.inbound.insert(
            stream,
            plinth_state::streams::InStream { applied: StreamSeq(COUNT as u64), bounced, drop_at: None, blocked: BTreeMap::new(), epoch: 1 },
        );
        let msg = leader.ack_msg(stream, None, &te.routing);
        let bytes = to_bytes(&msg);
        let decoded: PeerMsg<plinth_kvtest::KvItem> = from_bytes(&bytes).expect("Ack must fit wire RESTORES_MAX");
        let PeerMsg::Ack { owners, restores, .. } = decoded else { panic!("expected Ack, got {decoded:?}") };
        assert!(!owners.is_empty(), "Ack should still include owners within the restores cap");
        let restored_tos: BTreeSet<GroupId> = restores.iter().map(|r| r.to).collect();
        for o in &owners {
            assert!(restored_tos.contains(&o.group), "owner {:?} missing its restore", o.group);
        }
    }

    #[test]
    fn spill_done_defers_requeue_owner_resolution_until_check_restores() {
        let g1 = GroupId::in_dc(DcId(1), 1).unwrap();
        let dst_dc = DcId(2);
        let g2 = GroupId::in_dc(dst_dc, 2).unwrap();
        let g3 = GroupId::in_dc(dst_dc, 3).unwrap();
        let g_other = GroupId::in_dc(dst_dc, 99).unwrap();
        let mut te = TestEnv::new(Tune { outbox_ram_cap: 4, ..Tune::default() });
        let mut sink = Sink::new(Mono(0), 0, 1);
        let mut raw = test_raw(g1);
        let mut leader = Leader::<Kv>::new(g1, 1, 1, &te.env(), discard_log(), &mut sink);
        leader.phase = Phase::Serving;
        leader.state.sh.group_tune.outbox_ram_cap = 4;
        leader.state.sh.outbox.tally.set_cap(4);

        let k_stream = key(1);
        let k_hold = key(2);
        let k_dc = (3u64..).map(key).find(|k| k.vshard() != k_hold.vshard()).unwrap();
        leader.state.sh.outbox.enqueue(key(100), KeyAt { key: k_stream, dc: dst_dc }, Some(g2), plinth_kvtest::KvItem::Refund { amount: 1 }, &mut Vec::new());
        leader.state.sh.outbox.enqueue(key(101), KeyAt { key: k_hold, dc: dst_dc }, None, plinth_kvtest::KvItem::Refund { amount: 2 }, &mut Vec::new());
        for n in 0..4u64 {
            leader.state.sh.outbox.enqueue(key(102 + n), KeyAt { key: k_dc, dc: dst_dc }, None, plinth_kvtest::KvItem::Refund { amount: 3 + n }, &mut Vec::new());
        }
        let mut fx = Effects::default();
        leader.state.apply(LogIndex(1), 1, LogTime(1_000), &[KvCmd::Core(CoreCmd::Slice(Slice { close: true }))], &mut fx);
        let mut files: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        for f in fx.files.drain(..) {
            files.entry(f.path).or_default().extend_from_slice(&f.bytes);
        }

        te.routing.learned.learn(dst_dc, &[plinth_core::peer::Owner { vshard: k_hold.vshard(), group: g_other, epoch: MapEpoch(1) }]);
        let read = leader.state.requeue_read(&mut leader.held_turns, |dc, v| te.routing.dest_group(dc, v)).expect("held record on disk");
        let records: Vec<Vec<u8>> = read.reads().iter().map(|r| files[&r.path][r.offset as usize..][..r.len as usize].to_vec()).collect();
        leader.held_back = HeldBack::Out;

        // While the spill read is in flight, G2 -> G3 is learned before `check_restores` runs.
        te.routing.learn_restores(dst_dc, &[plinth_core::peer::Restore { from: g2, to: g3 }]);
        te.routing.learned.learn(dst_dc, &[plinth_core::peer::Owner { vshard: k_dc.vshard(), group: g2, epoch: MapEpoch(1) }]);
        let done = ReadDone { purpose: SpillFor::Held(read), cont: (), reads: Vec::new(), result: Ok(records) };
        {
            let mut env = te.env();
            leader.spill_done(done, &mut env, &mut sink);
            leader.requeue(false, None, &mut raw, &mut env, &mut sink);
            leader.close_batch(Close::Window, &mut raw, &mut env, &mut sink);
        }

        let mut record_requeue = None;
        for p in leader.pending.drain() {
            for cmd in p.batch.into_iter().flat_map(|b| b.cmds) {
                match cmd {
                    KvCmd::Core(CoreCmd::Requeue(ref req)) if !req.records.is_empty() => {
                        assert!(
                            req.owners.iter().all(|(_, _, g)| *g != g3),
                            "Requeue must not name {g3:?} while retargeting ({g2:?} -> {g3:?}): {:?}",
                            req.owners
                        );
                        record_requeue = Some(cmd);
                    }
                    _ => {}
                }
            }
        }
        let requeue_cmd = record_requeue.expect("requeue for spilled records proposed");
        let retarget_cmd = KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Retarget { from: g2, to: g3 }));
        let mut fx = Effects::default();
        // Even if Retarget was dropped and Requeue applies first, Retarget must still succeed afterwards.
        leader.state.apply(LogIndex(2), 1, LogTime(2_000), &[requeue_cmd, retarget_cmd], &mut fx);
        assert!(leader.state.has_replaced(g2), "Retarget must succeed instead of colliding with an early stream to {g3:?}");
    }

    #[test]
    fn prepared_retry_reply_uses_answer_from_state() {
        let g = GroupId::in_dc(DcId(1), 1).unwrap();
        let mut te = TestEnv::new(Tune::default());
        let mut sink = Sink::new(Mono(1_000_000_000), 1_000, 1);
        let mut raw = test_raw(g);
        let mut leader = Leader::<Kv>::new(g, 1, 1, &te.env(), discard_log(), &mut sink);
        leader.phase = Phase::Serving;
        let c1 = ClientRef { conn: plinth_core::io::ConnId(1), id: 1 };
        let c2 = ClientRef { conn: plinth_core::io::ConnId(1), id: 2 };
        let reply = KvReply::Done { version: 1 };

        // Case 1: leader is behind what followers already served (`next_apply <= shown`).
        leader.next_apply = 5;
        leader.shown = 10;
        {
            let mut env = te.env();
            leader.prepared(Prepared::Reply(reply.clone()), Waiter::Retry(c1, Mono(0)), Round::First, &mut raw, &mut env, &mut sink);
        }
        assert_eq!(sink.replies.len(), 1);
        assert_eq!(sink.replies[0].0, c1);
        assert!(
            matches!(sink.replies[0].1, KvReply::Err(CoreError::RetryLater { .. })),
            "stale retry reply must be refused as Behind, got {:?}",
            sink.replies[0].1
        );

        // Case 2: caught up with `shown`, but read lease is expired (must wait for a ReadIndex round).
        sink.replies.clear();
        leader.next_apply = 11;
        leader.shown = 10;
        leader.lease_until = Mono(0);
        {
            let mut env = te.env();
            leader.prepared(Prepared::Reply(reply), Waiter::Retry(c2, Mono(0)), Round::First, &mut raw, &mut env, &mut sink);
        }
        assert!(sink.replies.is_empty(), "without a lease, retry reply must not be sent before ReadIndex: {:?}", sink.replies);
        assert_eq!(leader.reads.queued.len(), 1, "retry reply must queue a ReadIndex round");
    }

    fn slice_for_turn(index: u64) -> Entry {
        let batch = EntryData::Batch(Batch { time: LogTime(index * 1_000), cmds: vec![KvCmd::Core(CoreCmd::Slice(Slice { close: false }))] });
        Entry { index, term: 1, data: to_bytes(&batch).into(), ..Default::default() }
    }

    #[test]
    fn paused_catch_up_does_not_grant_another_slice() {
        let mut te = TestEnv::new(Tune::default());
        let mut sink = Sink::new(Mono(1_000_000_000), 1_000, 1);
        let mut make = |n| {
            let g = GroupId::in_dc(DcId(1), n).unwrap();
            let mut f = Leader::<Kv>::follower(g, 1, FollowerApply::Full, &te.env(), discard_log(), &mut sink);
            f.phase = Phase::Serving;
            f.next_apply = 2;
            f.caught_up(1);
            (f, test_raw(g))
        };
        let (mut first, mut a) = make(1);
        let (mut behind, mut b) = make(2);
        let (mut last, mut c) = make(3);
        first.hand_committed(vec![slice_for_turn(2)], sink.now);
        last.hand_committed(vec![slice_for_turn(2)], sink.now);
        first.apply(&mut a, 2, usize::MAX, &mut te.env(), &mut sink);
        assert_eq!(first.next_apply, 3);
        assert!(sink.slice_applied);
        // A different group uses up the catch-up budget between the
        // two ordinary slices. One entry remains in its chunk.
        behind.chunk_rest = (2..=3).map(|index| Entry { index, term: 1, ..Default::default() }).collect();
        sink.catch_up_left = 1;
        behind.apply(&mut b, 3, usize::MAX, &mut te.env(), &mut sink);
        assert_eq!((behind.next_apply, behind.chunk_rest.len()), (3, 1));
        assert!(sink.wake);
        last.apply(&mut c, 2, usize::MAX, &mut te.env(), &mut sink);
        assert_eq!(last.next_apply, 2, "second ordinary slice in one turn");
        sink.slice_applied = false;
        sink.catch_up_left = usize::MAX;
        last.apply(&mut c, 2, usize::MAX, &mut te.env(), &mut sink);
        behind.apply(&mut b, 3, usize::MAX, &mut te.env(), &mut sink);
        assert_eq!((last.next_apply, behind.next_apply), (3, 4));
        assert!(behind.chunk_rest.is_empty());
    }

    #[test]
    fn catch_up_remembers_a_slice_before_the_last_entry() {
        let g = GroupId::in_dc(DcId(1), 1).unwrap();
        let mut te = TestEnv::new(Tune::default());
        let mut sink = Sink::new(Mono(1_000_000_000), 1_000, 1);
        let mut raw = test_raw(g);
        let mut f = Leader::<Kv>::follower(g, 1, FollowerApply::Full, &te.env(), discard_log(), &mut sink);
        f.phase = Phase::Serving;
        f.next_apply = 2;
        f.caught_up(1);
        let end = Entry { index: 4, term: 1, ..Default::default() };
        f.chunk_rest = [slice_for_turn(2), slice_for_turn(3), end].into();
        f.apply(&mut raw, 4, usize::MAX, &mut te.env(), &mut sink);
        assert_eq!(f.next_apply, 5, "catch-up still takes both slices");
        assert_eq!(f.stats.slices, 2);
        assert!(sink.slice_applied, "the last entry erased an earlier slice");
    }

    #[test]
    fn spare_follower_keeps_deferred_held_entry_without_giving_up() {
        let g = GroupId::in_dc(DcId(1), 1).unwrap();
        let mut te = TestEnv::new(Tune::default());
        let mut sink = Sink::new(Mono(1_000_000_000), 1_000, 1);
        let mut raw = test_raw(g);
        let mut follower = Leader::<Kv>::follower(g, 1, FollowerApply::Spare, &te.env(), discard_log(), &mut sink);
        follower.phase = Phase::Serving;
        follower.next_apply = 2;
        follower.caught_up(1);

        let slice_entry = |index| {
            let batch = EntryData::Batch(Batch { time: LogTime(index * 1_000), cmds: vec![KvCmd::Core(CoreCmd::Slice(Slice { close: false }))] });
            Entry { index, term: 1, data: to_bytes(&batch).into(), ..Default::default() }
        };

        // Case 1: two Slice entries in `handed` — the second defers on `sink.slice_applied`
        // and must stay in `handed` instead of tripping `spare_gives_up_on_log`.
        follower.hand_committed(vec![slice_entry(2), slice_entry(3)], sink.now);
        {
            let mut env = te.env();
            follower.apply(&mut raw, 3, usize::MAX, &mut env, &mut sink);
        }
        assert_eq!(follower.next_apply, 3, "first slice applied, second deferred");
        assert!(!follower.gives_up(sink.now, u64::MAX), "deferred slice must not give up");

        sink.slice_applied = false;
        {
            let mut env = te.env();
            follower.apply(&mut raw, 3, usize::MAX, &mut env, &mut sink);
        }
        assert!(!follower.gives_up(sink.now, u64::MAX), "second turn must apply held slice instead of giving up");
        assert_eq!(follower.next_apply, 4, "deferred slice applied on next spare turn");

        // Case 2: two Slice entries in `Follow::read_back` — second defers and must stay in `read_back`.
        follower.set_handed_max(0);
        let (e4, e5) = (slice_entry(4), slice_entry(5));
        follower.hand_committed(vec![e4.clone(), e5.clone()], sink.now);
        follower.hold_read_back(vec![e4, e5]);
        sink.slice_applied = false;
        {
            let mut env = te.env();
            follower.apply(&mut raw, 5, usize::MAX, &mut env, &mut sink);
        }
        assert_eq!(follower.next_apply, 5, "first read_back slice applied, second deferred");
        sink.slice_applied = false;
        {
            let mut env = te.env();
            follower.apply(&mut raw, 5, usize::MAX, &mut env, &mut sink);
        }
        assert!(!follower.gives_up(sink.now, u64::MAX), "deferred read_back slice must not give up");
        assert_eq!(follower.next_apply, 6, "deferred read_back slice applied on next spare turn");
    }

    fn drive_disk_io<E: NodeEngine<Cache = (), Push = ()>>(
        leader: &mut Leader<E>,
        dirs: &BTreeMap<String, Vec<String>>,
        files: &BTreeMap<String, Vec<u8>>,
        raw: &mut Raw,
        te: &mut TestEnv,
        sink: &mut Sink<E>,
    ) {
        let mut open: BTreeMap<FileId, String> = BTreeMap::new();
        let mut next_fd = 1u64;
        loop {
            let outs = std::mem::take(&mut sink.out);
            let mut progressed = false;
            for out in outs {
                match out {
                    Output::List { token, path } => {
                        let names = dirs.get(&path).cloned().unwrap_or_default();
                        let mut env = te.env_of();
                        leader.on_io(Input::Listed { token, result: Ok(names) }, raw, &mut env, sink);
                        progressed = true;
                    }
                    Output::Open { token, path, .. } => {
                        let res = match files.get(&path) {
                            Some(b) => {
                                let id = FileId(next_fd);
                                next_fd += 1;
                                open.insert(id, path);
                                Ok((id, b.len() as u64))
                            }
                            None => Err(IoError::NotFound),
                        };
                        let mut env = te.env_of();
                        leader.on_io(Input::Opened { token, result: res }, raw, &mut env, sink);
                        progressed = true;
                    }
                    Output::Read { token, file, offset, len } => {
                        let res = match open.get(&file).and_then(|p| files.get(p)) {
                            Some(b) => {
                                let start = offset as usize;
                                let end = (start + len as usize).min(b.len());
                                Ok(b[start..end].to_vec())
                            }
                            None => Err(IoError::NotFound),
                        };
                        let mut env = te.env_of();
                        leader.on_io(Input::Read { token, result: res }, raw, &mut env, sink);
                        progressed = true;
                    }
                    _ => {}
                }
            }
            if !progressed {
                break;
            }
        }
    }

    #[test]
    fn spill_done_blocks_stale_dst_group_requeue_during_retarget() {
        let g1 = GroupId::in_dc(DcId(1), 1).unwrap();
        let dst_dc = DcId(2);
        let g2 = GroupId::in_dc(dst_dc, 2).unwrap();
        let g3 = GroupId::in_dc(dst_dc, 3).unwrap();
        let mut te = TestEnv::new(Tune { outbox_ram_cap: 1, ..Tune::default() });
        let mut sink = Sink::new(Mono(0), 0, 1);
        let mut raw = test_raw(g1);
        let mut leader = Leader::<Kv>::new(g1, 1, 1, &te.env(), discard_log(), &mut sink);
        leader.phase = Phase::Serving;
        leader.state.sh.group_tune.outbox_ram_cap = 1;
        leader.state.sh.outbox.tally.set_cap(1);

        let k_stream = key(1);
        let k_hold = (2u64..).map(key).find(|k| k.vshard() != k_stream.vshard()).unwrap();
        leader.state.sh.outbox.enqueue(key(100), KeyAt { key: k_stream, dc: dst_dc }, Some(g2), plinth_kvtest::KvItem::Refund { amount: 1 }, &mut Vec::new());
        leader.state.sh.outbox.enqueue(key(101), KeyAt { key: k_hold, dc: dst_dc }, None, plinth_kvtest::KvItem::Refund { amount: 2 }, &mut Vec::new());
        let mut fx = Effects::default();
        leader.state.apply(LogIndex(1), 1, LogTime(1_000), &[KvCmd::Core(CoreCmd::Slice(Slice { close: true }))], &mut fx);
        let mut files: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        for f in fx.files.drain(..) {
            files.entry(f.path).or_default().extend_from_slice(&f.bytes);
        }

        // Before `g2 -> g3` is in `routing.restored`, `requeue_read` captures `(HeldKey::Dst(..), Some(g3))`.
        te.routing.learned.learn(dst_dc, &[plinth_core::peer::Owner { vshard: k_hold.vshard(), group: g3, epoch: MapEpoch(1) }]);
        let read = leader.state.requeue_read(&mut leader.held_turns, |dc, v| te.routing.dest_group(dc, v)).expect("held Dst record on disk");
        let records: Vec<Vec<u8>> = read.reads().iter().map(|r| files[&r.path][r.offset as usize..][..r.len as usize].to_vec()).collect();
        leader.held_back = HeldBack::Out;

        // While the spill read is in flight, `g2 -> g3` is learned.
        te.routing.learn_restores(dst_dc, &[plinth_core::peer::Restore { from: g2, to: g3 }]);
        let done = ReadDone { purpose: SpillFor::Held(read), cont: (), reads: Vec::new(), result: Ok(records) };
        {
            let mut env = te.env();
            leader.spill_done(done, &mut env, &mut sink);
            leader.requeue(false, None, &mut raw, &mut env, &mut sink);
            leader.close_batch(Close::Window, &mut raw, &mut env, &mut sink);
        }

        let mut requeues = Vec::new();
        for p in leader.pending.drain() {
            for cmd in p.batch.into_iter().flat_map(|b| b.cmds) {
                if let KvCmd::Core(CoreCmd::Requeue(ref req)) = cmd {
                    assert!(
                        req.keys.iter().all(|(k, g)| !matches!(k, HeldKey::Dst(..)) || *g != Some(g3)),
                        "Requeue must not carry stale HeldKey::Dst target {g3:?} while retargeting ({g2:?} -> {g3:?}): {:?}",
                        req.keys
                    );
                    requeues.push(cmd);
                }
            }
        }
        // Even if Retarget was dropped and any proposed Requeue applied first, Retarget must still succeed.
        requeues.push(KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Retarget { from: g2, to: g3 })));
        let mut fx = Effects::default();
        leader.state.apply(LogIndex(2), 1, LogTime(2_000), &requeues, &mut fx);
        assert!(leader.state.has_replaced(g2), "Retarget must succeed without colliding with an early stream to {g3:?}");
    }

    #[test]
    fn follower_restoring_at_committed_reaches_serving_without_new_writes() {
        let g = GroupId::in_dc(DcId(1), 1).unwrap();
        let mut te = TestEnv::new(Tune::default());
        let mut sink = Sink::new(Mono(1_000_000_000), 1_000, 1);
        let mut raw = test_raw(g);

        // Case 1: new group at committed == 0 with no snapshot (Spare follower).
        let mut spare = Leader::<Kv>::follower(g, 0, FollowerApply::Spare, &te.env(), discard_log(), &mut sink);
        let empty_dirs = BTreeMap::new();
        let empty_files = BTreeMap::new();
        drive_disk_io(&mut spare, &empty_dirs, &empty_files, &mut raw, &mut te, &mut sink);
        assert_eq!(spare.phase, Phase::Serving, "spare follower at committed == 0 must reach Serving");
        assert!(spare.fresh(sink.now, 1_000_000), "spare follower at committed == 0 must be fresh");
        let c = ClientRef { conn: plinth_core::io::ConnId(1), id: 1 };
        {
            let mut env = te.env();
            spare.follower_read(c, KvRequest::Get { key: key(1) }, Some(NodeId(1)), &mut env, &mut sink);
        }
        assert!(sink.replies.is_empty(), "serving follower must accept reads instead of replying NotLeader: {:?}", sink.replies);
        assert_eq!(spare.reads.queued.len(), 1);
        // A later entry handed long after restore must not inherit a stale pre-restore stamp.
        let later = Mono(61_000_000_000);
        spare.hand_committed(vec![Entry { index: 1, term: 1, ..Default::default() }], later);
        assert_eq!(spare.staleness_ns(later), 0, "pre-restore stamp must be cleared when snapshot covers committed");

        // Case 2: existing group at committed == 5 restoring a snapshot covering index 5 (Full follower).
        let mut src = State::<Kv>::new(g, DcId(1), &Tune::default());
        src.apply(LogIndex(5), 1, LogTime(1_000), &[], &mut Effects::default());
        src.snapshot_whole();
        src.snapshot_begin().unwrap();
        let mut snap = Vec::new();
        while let Some(chunk) = src.snapshot_next(4_096) {
            snap.extend_from_slice(&chunk);
        }
        src.snapshot_done(LogIndex(5));

        let mut dirs = BTreeMap::new();
        dirs.insert(files::snap_dir(g), vec![format!("{:020}.snap", 5), format!("{:020}.sec", 5)]);
        let mut files = BTreeMap::new();
        files.insert(files::snap_path(g, LogIndex(5)), snap);
        files.insert(files::side_path(g, LogIndex(5)), Vec::new());

        let mut full = Leader::<Kv>::follower(g, 5, FollowerApply::Full, &te.env(), discard_log(), &mut sink);
        drive_disk_io(&mut full, &dirs, &files, &mut raw, &mut te, &mut sink);
        {
            let mut env = te.env();
            full.apply(&mut raw, 5, usize::MAX, &mut env, &mut sink);
        }
        assert_eq!(full.phase, Phase::Serving, "follower restoring a snapshot at committed must reach Serving without a new write");
        assert_eq!(full.next_apply, 6);
    }

    #[test]
    fn apply_and_on_log_read_serve_ready_reads_when_later_entry_blocks() {
        let g = GroupId::in_dc(DcId(1), 1).unwrap();
        let mut te = TestEnv::new(Tune::default());
        let t0 = Mono(1_000_000_000);
        let t1 = Mono(2_000_000_000);
        let mut sink = Sink::new(t0, 1_000, 1);
        let mut raw = test_raw(g);

        let ok_entry = |index| Entry { index, term: 1, ..Default::default() };
        let block_entry = |index| {
            let import = MoveCmd::Import {
                unit: MoveUnit::VShard(VShardId(0)),
                object: ObjectRef { key: "move/missing.exp".into(), len: 10, crc: 1 },
            };
            let batch = EntryData::Batch(Batch { time: LogTime(index * 1_000), cmds: vec![KvCmd::Core(CoreCmd::Move(import))] });
            Entry { index, term: 1, data: to_bytes(&batch).into(), ..Default::default() }
        };

        // Part 1: Leader::apply applies entry 1 and blocks on entry 2 (missing import).
        let mut leader = Leader::<Kv>::new(g, 1, 1, &te.env(), discard_log(), &mut sink);
        leader.phase = Phase::Serving;
        leader.next_apply = 1;
        let c1 = ClientRef { conn: plinth_core::io::ConnId(1), id: 1 };
        leader.reads.waiting.push_back((1, t0, c1, Asked::Answered(KvReply::Done { version: 11 })));
        leader.hand_committed(vec![ok_entry(1), block_entry(2)], t0);
        {
            let mut env = te.env();
            leader.apply(&mut raw, 2, usize::MAX, &mut env, &mut sink);
        }
        assert_eq!(leader.next_apply, 2, "entry 1 applied before entry 2 blocked");
        assert!(leader.staging_blocks_apply(), "entry 2 must block apply on missing import");
        assert_eq!(sink.replies, vec![(c1, KvReply::Done { version: 11 })], "ready read at index 1 must be served when entry 2 blocks");
        assert!(leader.reads.waiting.is_empty());

        // Part 2: Leader::on_log_read applies entry 1 and blocks on entry 2 (missing import).
        sink.replies.clear();
        let mut follower = Leader::<Kv>::follower(g, 0, FollowerApply::Full, &te.env(), discard_log(), &mut sink);
        follower.phase = Phase::Serving;
        follower.next_apply = 1;
        follower.caught_up(0);
        follower.set_handed_max(0);
        follower.hand_committed(vec![ok_entry(1)], t0);
        follower.hand_committed(vec![block_entry(2)], t1);
        sink.now = t1;
        let c2 = ClientRef { conn: plinth_core::io::ConnId(1), id: 2 };
        follower.reads.waiting.push_back((1, t1, c2, Asked::Answered(KvReply::Done { version: 22 })));
        follower.apply_limit = 2;
        follower.apply_read = Some(77);
        {
            let mut env = te.env();
            assert!(follower.on_log_read(77, vec![ok_entry(1), block_entry(2)], &mut raw, &mut env, &mut sink));
        }
        assert_eq!(follower.next_apply, 2);
        assert_eq!(sink.replies, vec![(c2, KvReply::Done { version: 22 })], "on_log_read must serve ready reads when a later entry blocks");
        assert_eq!(follower.staleness_ns(t1), 0, "caught_up must clear stamp of already-applied entry 1");
    }

    #[test]
    fn conflict_retry_loads_evicted_request_units_before_prepare() {
        let g = GroupId::in_dc(DcId(1), 1).unwrap();
        let mut te = TestEnv::new(Tune::default());
        let mut sink = Sink::new(Mono(1_000_000_000), 1_000, 1);
        let mut raw = test_raw(g);
        let mut leader = Leader::<plinth_kvtest::KvCache>::new(g, 1, 1, &te.env_of(), discard_log(), &mut sink);
        leader.phase = Phase::Serving;
        sink.out.clear();

        let k = key(1);
        let mut fx = Effects::default();
        leader.state.apply(
            LogIndex(1),
            1,
            LogTime(1_000),
            &[
                KvCmd::Core(CoreCmd::Move(MoveCmd::Activate { unit: MoveUnit::VShard(k.vshard()), epoch: 1 })),
                KvCmd::Put { key: k, value: 10, if_version: None },
            ],
            &mut fx,
        );
        leader.state.snapshot_whole();
        leader.state.snapshot_begin().unwrap();
        let mut snap_bytes = Vec::new();
        while let Some(chunk) = leader.state.snapshot_next(4_096) {
            snap_bytes.extend_from_slice(&chunk);
        }
        leader.state.snapshot_done(LogIndex(1));
        leader.state.sh.units.evict_all_clean();
        assert!(matches!(leader.state.sh.units.locate(plinth_state::store::bkey(k)), plinth_state::cache::Locate::Read(_)));

        let c = ClientRef { conn: plinth_core::io::ConnId(1), id: 1 };
        let req = KvRequest::Put { key: k, value: 20, if_version: Some(1) };
        leader.pending.push(2, Pending { term: 1, waiters: vec![Waiter::Client(c, Mono(0))], at: Mono(0), committed: Some(Mono(0)), bytes: 1, batch: None });
        {
            let mut env = te.env_of();
            leader.settle(2, 1, &mut vec![KvReply::Conflict { version: 1 }], vec![(0, req)], &mut raw, &mut env, &mut sink);
        }
        assert_eq!(leader.unit_waiters.len(), 1, "conflict retry must wait for evicted request_touches unit");
        assert!(leader.pending.is_empty(), "conflict retry must not prepare or propose while unit is out of RAM");

        let dirs = BTreeMap::new();
        let mut files = BTreeMap::new();
        files.insert(files::snap_path(g, LogIndex(1)), snap_bytes);
        drive_disk_io(&mut leader, &dirs, &files, &mut raw, &mut te, &mut sink);
        assert!(sink.fatal.is_none(), "unit load failed: {:?}", sink.fatal);
        assert!(leader.unit_waiters.is_empty(), "retry waiter must resume once unit loads");
        assert!(matches!(leader.state.sh.units.locate(plinth_state::store::bkey(k)), plinth_state::cache::Locate::Ram));
        leader.check_pins();
        assert_eq!(leader.state.sh.units.cache_violations(), 0, "no cache or pin violations");
        let proposed = leader.pending.oldest().expect("retry must be proposed once unit is back in RAM");
        assert!(
            matches!(proposed.waiters.as_slice(), [Waiter::Retry(who, _)] if *who == c),
            "re-prepared conflict retry must keep Waiter::Retry, got {:?}",
            proposed.waiters
        );
    }

    #[test]
    fn first_snapshot_spread_after_a_simultaneous_start() {
        let interval = 60_000;
        let mut te = TestEnv::new(Tune { snapshot_interval_ms: interval, ..Tune::default() });
        let mut checks = std::collections::BTreeMap::new();
        // Measure the actual request path, with clocks starting at zero.
        for n in 1..=128 {
            let g = GroupId::in_dc(DcId(1), n).unwrap();
            let raw = test_raw(g);
            let mut sink = Sink::new(Mono(0), 1_000, 1);
            let env = te.env();
            let mut leader = Leader::<Kv>::new(g, raw.raft.term, 0, &env, discard_log(), &mut sink);
            leader.phase = Phase::Serving;
            leader.state.apply(LogIndex(5), raw.raft.term, LogTime(1_000), &[], &mut Effects::default());
            for step in 0..=interval / SLICE_CHECK_MS {
                let ms = step * SLICE_CHECK_MS;
                sink.now = Mono(0).plus_ms(ms);
                leader.maybe_snapshot(&raw, &env, &mut sink);
                if leader.snapshot_wanted {
                    assert!(ms >= interval - interval / 8, "too early at {ms} ms");
                    *checks.entry(ms).or_insert(0_u32) += 1;
                    break;
                }
            }
            assert!(leader.snapshot_wanted, "a group missed the normal interval");
        }
        let peak = checks.values().copied().max().unwrap();
        assert!(peak <= 4, "{peak} snapshots on one check");
        assert!(checks.len() >= 50, "only {} distinct snapshot times", checks.len());
    }

    #[test]
    fn first_snapshot_spread_needs_a_full_slice_period() {
        // Do not schedule an early close when the entire window
        // is shorter than one ordinary slice period.
        for (interval, slice_ms) in [(5_000, 1_000), (24_000, 4_000), (60_000, 10_000)] {
            let mut te = TestEnv::new(Tune { snapshot_interval_ms: interval, slice_ms, ..Tune::default() });
            for n in 1..=16 {
                let g = GroupId::in_dc(DcId(1), n).unwrap();
                let raw = test_raw(g);
                let mut sink = Sink::new(Mono(0), 1_000, 1);
                let env = te.env();
                let mut leader = Leader::<Kv>::new(g, raw.raft.term, 0, &env, discard_log(), &mut sink);
                leader.phase = Phase::Serving;
                leader.state.apply(LogIndex(5), raw.raft.term, LogTime(1_000), &[], &mut Effects::default());
                sink.now = Mono(0).plus_ms(interval - SLICE_CHECK_MS);
                leader.maybe_snapshot(&raw, &env, &mut sink);
                assert!(!leader.snapshot_wanted, "advanced a short interval of {interval} ms with {slice_ms} ms slices");
                sink.now = Mono(0).plus_ms(interval);
                leader.maybe_snapshot(&raw, &env, &mut sink);
                assert!(leader.snapshot_wanted);
            }
        }
    }

    #[test]
    fn first_snapshot_spread_preserves_retries_requests_and_later_intervals() {
        let g = GroupId::in_dc(DcId(1), 17).unwrap();
        let raw = test_raw(g);
        let interval = 60_000;
        let mut te = TestEnv::new(Tune { snapshot_interval_ms: interval, ..Tune::default() });
        let env = te.env();
        let t0 = Mono(1_000_000_000);
        let mut sink = Sink::new(t0, 1_000, 1);
        let mut leader = Leader::<Kv>::new(g, raw.raft.term, 0, &env, discard_log(), &mut sink);
        leader.phase = Phase::Serving;
        leader.state.apply(LogIndex(5), raw.raft.term, LogTime(1_000), &[], &mut Effects::default());
        leader.snapshot_soon(5);
        leader.maybe_snapshot(&raw, &env, &mut sink);
        assert!(leader.snapshot_wanted, "urgent snapshot must not wait for a timer");

        leader.snapshot_wanted = false;
        leader.snapshot_retry = Some((t0.plus_ms(interval + 1), SNAPSHOT_RETRY_MS));
        sink.now = t0.plus_ms(interval);
        leader.maybe_snapshot(&raw, &env, &mut sink);
        assert!(!leader.snapshot_wanted, "retried before the retry timer");
        sink.now = sink.now.plus_ms(1);
        leader.maybe_snapshot(&raw, &env, &mut sink);
        assert!(leader.snapshot_wanted, "missed the retry timer");

        leader.snapshot_wanted = false;
        leader.snapshot_retry = None;
        leader.snapshot_wait_ms = 0;
        leader.last_snapshot_at = sink.now;
        leader.own_snapshot_at = Some(sink.now);
        sink.now = sink.now.plus_ms(interval - 1);
        leader.maybe_snapshot(&raw, &env, &mut sink);
        assert!(!leader.snapshot_wanted, "shortened a later interval");
        sink.now = sink.now.plus_ms(1);
        leader.maybe_snapshot(&raw, &env, &mut sink);
        assert!(leader.snapshot_wanted);
    }

    #[test]
    fn leader_tick_requests_snapshot_for_peer_pending_request_snapshot() {
        let g = GroupId::in_dc(DcId(1), 1).unwrap();
        let mut te = TestEnv::new(Tune::default());
        te.routing.set_map(DcId(1), MapEpoch(1), &[(VShardId(0), g, MapEpoch(1))]).unwrap();
        let mut sink = Sink::new(Mono(1_000_000_000), 1_000, 1);
        let mut raw = test_raw(g);
        let peer = to_raft(g, crate::tests::nid(2));
        let mut cs = raw.raft.prs().conf().to_conf_state();
        cs.voters.push(peer);
        raw.raft.lower_conf(&cs).expect("add peer");
        raw.raft.mut_prs().get_mut(peer).expect("peer pr").pending_request_snapshot = 10;

        // Idle leader whose applied index (5) lags the peer's requested snapshot (10).
        let mut leader = Leader::<Kv>::new(g, raw.raft.term, 2, &te.env(), discard_log(), &mut sink);
        leader.phase = Phase::Serving;
        leader.last_snapshot_at = sink.now;
        leader.state.apply(LogIndex(5), raw.raft.term, LogTime(1_000), &[], &mut Effects::default());
        assert_eq!(leader.snapshot_past, None);

        {
            let mut env = te.env();
            leader.tick(&mut raw, false, &mut env, &mut sink);
        }
        assert_eq!(leader.snapshot_past, Some(10), "tick must schedule snapshot_soon for peer pending_request_snapshot");
        assert!(!leader.pending.is_empty(), "fill_past must propose an empty batch to advance an idle leader toward 10");

        // Once applied reaches 10 (past ready_at), tick must arm the snapshot
        // immediately even though snapshot_interval_ms has not elapsed.
        for _ in leader.pending.drain() {}
        leader.state.apply(LogIndex(10), raw.raft.term, LogTime(2_000), &[], &mut Effects::default());
        {
            let mut env = te.env();
            leader.tick(&mut raw, false, &mut env, &mut sink);
        }
        assert!(leader.snapshot_wanted || leader.writer.has_snapshot(), "tick must trigger snapshot once applied >= pending_request_snapshot");

        // After this leader finishes writing a snapshot at 10, a subsequent tick
        // must not re-arm snapshot_past and loop extra snapshots while awaiting trim.
        leader.snapshot_wanted = false;
        leader.snapshot_written(LogIndex(10), sink.now);
        assert_eq!(leader.snapshot_past, None);
        {
            let mut env = te.env();
            leader.tick(&mut raw, false, &mut env, &mut sink);
        }
        assert_eq!(leader.snapshot_past, None, "must not re-arm snapshot_past after leader already wrote a snapshot >= req");
        assert!(leader.pending.is_empty(), "must not propose extra empty batches after writing snapshot >= req");
    }

    #[test]
    fn maybe_snapshot_respects_retry_backoff_when_evicting_cache_full() {
        let g = GroupId::in_dc(DcId(1), 1).unwrap();
        let mut te = TestEnv::new(Tune::default());
        let t0 = Mono(1_000_000_000);
        let mut sink = Sink::new(t0, 1_000, 1);
        let raw = test_raw(g);
        let mut leader = Leader::<plinth_kvtest::KvCache>::new(g, 1, 0, &te.env_of(), discard_log(), &mut sink);
        leader.phase = Phase::Serving;
        leader.last_snapshot_at = t0;
        leader.set_units_budget(1);

        let k = key(1);
        let mut fx = Effects::default();
        leader.state.apply(
            LogIndex(1),
            1,
            LogTime(1_000),
            &[
                KvCmd::Core(CoreCmd::Move(MoveCmd::Activate { unit: MoveUnit::VShard(k.vshard()), epoch: 1 })),
                KvCmd::Put { key: k, value: 10, if_version: None },
            ],
            &mut fx,
        );
        assert!(leader.state.sh.units.over_budget(), "dirty unit must push evicting cache over budget");

        // Simulate a failed snapshot write setting retry backoff.
        leader.snapshot_retry = Some((t0.plus_ms(SNAPSHOT_RETRY_MS), SNAPSHOT_RETRY_MS));
        sink.now = t0.plus_ms(50);
        {
            let env = te.env_of();
            leader.maybe_snapshot(&raw, &env, &mut sink);
        }
        assert!(
            !leader.snapshot_wanted,
            "maybe_snapshot must respect snapshot_retry backoff even when evicting cache is over budget"
        );

        // Once the retry deadline passes, maybe_snapshot must retry.
        sink.now = t0.plus_ms(SNAPSHOT_RETRY_MS);
        {
            let env = te.env_of();
            leader.maybe_snapshot(&raw, &env, &mut sink);
        }
        assert!(leader.snapshot_wanted, "maybe_snapshot must retry once snapshot_retry deadline passes");
    }

    #[test]
    fn duplicate_client_ref_does_not_steal_retry_unit_waiter() {
        let g = GroupId::in_dc(DcId(1), 1).unwrap();
        let mut te = TestEnv::new(Tune::default());
        let mut sink = Sink::new(Mono(1_000_000_000), 1_000, 1);
        let mut raw = test_raw(g);
        let mut leader = Leader::<plinth_kvtest::KvCache>::new(g, 1, 1, &te.env_of(), discard_log(), &mut sink);
        leader.phase = Phase::Serving;
        sink.out.clear();

        let (k1, k2) = (key(1), key(2));
        let mut init = vec![
            KvCmd::Core(CoreCmd::Move(MoveCmd::Activate { unit: MoveUnit::VShard(k1.vshard()), epoch: 1 })),
            KvCmd::Put { key: k1, value: 10, if_version: None },
        ];
        if k2.vshard() != k1.vshard() {
            init.push(KvCmd::Core(CoreCmd::Move(MoveCmd::Activate { unit: MoveUnit::VShard(k2.vshard()), epoch: 1 })));
        }
        let mut fx = Effects::default();
        leader.state.apply(LogIndex(1), 1, LogTime(1_000), &init, &mut fx);
        leader.state.snapshot_whole();
        leader.state.snapshot_begin().unwrap();
        let mut snap_bytes = Vec::new();
        while let Some(chunk) = leader.state.snapshot_next(4_096) {
            snap_bytes.extend_from_slice(&chunk);
        }
        leader.state.snapshot_done(LogIndex(1));
        leader.state.sh.units.evict_all_clean();
        // Keep k2 in RAM (dirty) while k1 stays evicted.
        leader.state.apply(LogIndex(2), 1, LogTime(2_000), &[KvCmd::Put { key: k2, value: 30, if_version: None }], &mut fx);
        assert!(matches!(leader.state.sh.units.locate(plinth_state::store::bkey(k1)), plinth_state::cache::Locate::Read(_)));
        assert!(matches!(leader.state.sh.units.locate(plinth_state::store::bkey(k2)), plinth_state::cache::Locate::Ram));

        let c = ClientRef { conn: plinth_core::io::ConnId(1), id: 7 };
        let req1 = KvRequest::Put { key: k1, value: 20, if_version: Some(1) };
        let req2 = KvRequest::Put { key: k2, value: 40, if_version: None };
        leader.pending.push(3, Pending { term: 1, waiters: vec![Waiter::Client(c, Mono(0))], at: Mono(0), committed: Some(Mono(0)), bytes: 1, batch: None });
        {
            let mut env = te.env_of();
            leader.settle(3, 1, &mut vec![KvReply::Conflict { version: 1 }], vec![(0, req1)], &mut raw, &mut env, &mut sink);
            leader.client_write(c, req2, &mut raw, &mut env, &mut sink);
            leader.before_step(&mut raw, &mut env, &mut sink);
        }
        let fresh = leader.pending.oldest().expect("in-RAM write must be proposed immediately");
        assert!(
            matches!(fresh.waiters.as_slice(), [Waiter::Client(who, _)] if *who == c),
            "concurrent write reusing ClientRef must keep Waiter::Client instead of stealing retry, got {:?}",
            fresh.waiters
        );
        for _ in leader.pending.drain() {}

        let dirs = BTreeMap::new();
        let mut files = BTreeMap::new();
        files.insert(files::snap_path(g, LogIndex(1)), snap_bytes);
        drive_disk_io(&mut leader, &dirs, &files, &mut raw, &mut te, &mut sink);
        let retried = leader.pending.oldest().expect("waiting conflict retry must be proposed once k1 loads");
        assert!(
            matches!(retried.waiters.as_slice(), [Waiter::Retry(who, _)] if *who == c),
            "waiting conflict retry must still run as Waiter::Retry, got {:?}",
            retried.waiters
        );
    }

    #[test]
    fn snapshot_list_emfile_sheds_and_retries_and_follower_breaks_without_fatal() {
        let g = GroupId::in_dc(DcId(1), 1).unwrap();
        let emfile = IoError::Os(24);
        let enfile = IoError::Os(23);

        // Leader: transient EMFILE on Output::List sheds FdCache, retries on
        // next tick, and succeeds without calling sink.fail.
        {
            let mut te = TestEnv::new(Tune::default());
            let mut sink = Sink::new(Mono(1_000_000_000), 1_000, 1);
            let mut raw = test_raw(g);
            let mut leader = Leader::<Kv>::new(g, 1, 1, &te.env(), discard_log(), &mut sink);
            let token = sink
                .out
                .iter()
                .find_map(|o| if let Output::List { token, .. } = o { Some(*token) } else { None })
                .expect("initial Output::List");
            let idle = te.disk.fds.opened("idle/a", FileId(77), false, &mut sink.out);
            te.disk.fds.unpin(idle, &mut sink.out);
            sink.out.clear();

            {
                let mut env = te.env();
                assert!(leader.on_io(Input::Listed { token, result: Err(emfile.clone()) }, &mut raw, &mut env, &mut sink));
            }
            assert!(sink.fatal.is_none(), "transient EMFILE on snapshot list must not fail fatally: {:?}", sink.fatal);
            assert!(sink.out.contains(&Output::CloseFile { file: FileId(77) }), "must shed idle cached FD on EMFILE: {:?}", sink.out);
            assert_eq!(te.disk.fds.take_counts().fd_limit, 1);

            sink.out.clear();
            {
                let mut env = te.env();
                leader.tick(&mut raw, false, &mut env, &mut sink);
            }
            let retry_tok = sink
                .out
                .iter()
                .find_map(|o| if let Output::List { token, .. } = o { Some(*token) } else { None })
                .expect("tick must retry Output::List after EMFILE");
            {
                let mut env = te.env();
                assert!(leader.on_io(Input::Listed { token: retry_tok, result: Ok(Vec::new()) }, &mut raw, &mut env, &mut sink));
            }
            assert!(sink.fatal.is_none(), "recovered snapshot list must not fail: {:?}", sink.fatal);
            assert_ne!(leader.phase, Phase::Loading, "leader must finish loading after retry succeeds");
        }

        // Leader: persistent EMFILE exhausts FD_RETRIES_MAX and then fails fatally.
        {
            let mut te = TestEnv::new(Tune::default());
            let mut sink = Sink::new(Mono(1_000_000_000), 1_000, 1);
            let mut raw = test_raw(g);
            let mut leader = Leader::<Kv>::new(g, 1, 1, &te.env(), discard_log(), &mut sink);
            let mut token = sink
                .out
                .iter()
                .find_map(|o| if let Output::List { token, .. } = o { Some(*token) } else { None })
                .expect("initial Output::List");
            for attempt in 0..files::FD_RETRIES_MAX {
                sink.out.clear();
                let mut env = te.env();
                assert!(leader.on_io(Input::Listed { token, result: Err(emfile.clone()) }, &mut raw, &mut env, &mut sink));
                assert!(sink.fatal.is_none(), "attempt {attempt} must retry before exhausting FD_RETRIES_MAX");
                sink.out.clear();
                leader.tick(&mut raw, false, &mut env, &mut sink);
                token = sink
                    .out
                    .iter()
                    .find_map(|o| if let Output::List { token, .. } = o { Some(*token) } else { None })
                    .expect("tick must emit retried Output::List");
            }
            {
                let mut env = te.env();
                assert!(leader.on_io(Input::Listed { token, result: Err(emfile.clone()) }, &mut raw, &mut env, &mut sink));
            }
            assert!(sink.fatal.is_some(), "leader must fail fatally after exhausting FD_RETRIES_MAX");
        }

        // Follower copy: ENFILE sheds & retries on follower_tick without fatal,
        // and non-transient IO errors (or exhausted retries) only mark the copy broken.
        {
            let mut te = TestEnv::new(Tune::default());
            let mut sink = Sink::new(Mono(1_000_000_000), 1_000, 1);
            let mut raw = test_raw(g);
            let mut follower = Leader::<Kv>::follower(g, 0, FollowerApply::Full, &te.env(), discard_log(), &mut sink);
            let token = sink
                .out
                .iter()
                .find_map(|o| if let Output::List { token, .. } = o { Some(*token) } else { None })
                .expect("follower Output::List");
            let idle = te.disk.fds.opened("idle/b", FileId(88), false, &mut sink.out);
            te.disk.fds.unpin(idle, &mut sink.out);
            sink.out.clear();

            {
                let mut env = te.env();
                assert!(follower.on_io(Input::Listed { token, result: Err(enfile) }, &mut raw, &mut env, &mut sink));
            }
            assert!(sink.fatal.is_none(), "follower ENFILE on list must not fail fatally: {:?}", sink.fatal);
            assert!(follower.take_broken().is_none(), "transient ENFILE must retry before breaking follower copy");
            assert!(sink.out.contains(&Output::CloseFile { file: FileId(88) }), "follower list ENFILE must shed FdCache");

            sink.out.clear();
            {
                let mut env = te.env();
                follower.follower_tick(None, &mut raw, &mut env, &mut sink);
            }
            let retry_tok = sink
                .out
                .iter()
                .find_map(|o| if let Output::List { token, .. } = o { Some(*token) } else { None })
                .expect("follower_tick must retry Output::List after ENFILE");
            {
                let mut env = te.env();
                assert!(follower.on_io(Input::Listed { token: retry_tok, result: Err(IoError::Os(5)) }, &mut raw, &mut env, &mut sink));
            }
            assert!(sink.fatal.is_none(), "optional follower copy list failure must never call sink.fail: {:?}", sink.fatal);
            assert!(follower.take_broken().is_some(), "failed follower copy list must set broken");
        }
    }

    #[test]
    fn snapshot_feed_and_side_open_emfile_sheds_and_retries() {
        let g = GroupId::in_dc(DcId(1), 1).unwrap();
        let emfile = IoError::Os(24);
        let enfile = IoError::Os(23);

        // Part 1: on_side_opened (EMFILE) and LoadStep::Feeding (ENFILE) both
        // shed FdCache and retry on next tick without refusing the chain or
        // marking stores late.
        {
            let mut te = TestEnv::new(Tune::default());
            let mut sink = Sink::new(Mono(1_000_000_000), 1_000, 1);
            let mut raw = test_raw(g);
            let mut leader = Leader::<Kv>::new(g, 1, 1, &te.env(), discard_log(), &mut sink);
            let list_tok = sink
                .out
                .iter()
                .find_map(|o| if let Output::List { token, .. } = o { Some(*token) } else { None })
                .expect("initial Output::List");
            sink.out.clear();
            sink.helper.clear();

            {
                let mut env = te.env();
                assert!(leader.on_io(
                    Input::Listed { token: list_tok, result: Ok(vec!["00000000000000000001.base".into()]) },
                    &mut raw,
                    &mut env,
                    &mut sink,
                ));
            }
            let fetch_req = sink
                .helper
                .iter()
                .find_map(|m| if let FromEngine::Fetch { request, .. } = m { Some(*request) } else { None })
                .expect("missing local side part must emit Fetch");
            sink.out.clear();
            {
                let mut env = te.env();
                assert!(leader.on_fetched(fetch_req, Ok("tmp/side.sec".into()), None, &mut raw, &mut env, &mut sink));
            }
            let side_tok = sink
                .out
                .iter()
                .find_map(|o| if let Output::Open { token, path, .. } = o { (path == "tmp/side.sec").then_some(*token) } else { None })
                .expect("on_side_fetched must emit Output::Open");
            let idle1 = te.disk.fds.opened("idle/side", FileId(71), false, &mut sink.out);
            te.disk.fds.unpin(idle1, &mut sink.out);
            sink.out.clear();

            // EMFILE on OpeningSide must shed FdCache and retry opening the same side file.
            {
                let mut env = te.env();
                assert!(leader.on_io(Input::Opened { token: side_tok, result: Err(emfile.clone()) }, &mut raw, &mut env, &mut sink));
            }
            assert!(sink.out.contains(&Output::CloseFile { file: FileId(71) }), "on_side_opened EMFILE must shed FdCache");
            assert!(!leader.stores_fail(sink.now), "transient EMFILE on side open must not mark stores failed");

            sink.out.clear();
            {
                let mut env = te.env();
                leader.tick(&mut raw, false, &mut env, &mut sink);
            }
            let side_tok2 = sink
                .out
                .iter()
                .find_map(|o| if let Output::Open { token, path, .. } = o { (path == "tmp/side.sec").then_some(*token) } else { None })
                .expect("tick must retry opening the fetched side file");
            sink.out.clear();

            // Side open succeeds (empty) -> LoadStep::Feeding opens the local base file.
            {
                let mut env = te.env();
                assert!(leader.on_io(Input::Opened { token: side_tok2, result: Ok((FileId(50), 0)) }, &mut raw, &mut env, &mut sink));
            }
            let base_path = files::base_path(g, LogIndex(1));
            let base_tok = sink
                .out
                .iter()
                .find_map(|o| if let Output::Open { token, path, .. } = o { (*path == base_path).then_some(*token) } else { None })
                .expect("FileFeed must emit Output::Open for local base");
            let idle2 = te.disk.fds.opened("idle/base", FileId(72), false, &mut sink.out);
            te.disk.fds.unpin(idle2, &mut sink.out);
            sink.out.clear();

            // ENFILE on LoadStep::Feeding open must shed FdCache and retry instead of refusing local chain.
            {
                let mut env = te.env();
                assert!(leader.on_io(Input::Opened { token: base_tok, result: Err(enfile) }, &mut raw, &mut env, &mut sink));
            }
            assert!(sink.fatal.is_none(), "transient ENFILE in snapshot FileFeed must not fail fatally: {:?}", sink.fatal);
            assert_eq!(leader.refused_chain(), LogIndex(0), "healthy local snapshot chain must not be refused on transient ENFILE");
            assert!(sink.out.contains(&Output::CloseFile { file: FileId(72) }), "FileFeed ENFILE must shed FdCache");

            sink.out.clear();
            {
                let mut env = te.env();
                leader.tick(&mut raw, false, &mut env, &mut sink);
            }
            assert!(
                sink.out.iter().any(|o| matches!(o, Output::Open { path, .. } if *path == base_path)),
                "tick must retry opening the snapshot base file: {:?}",
                sink.out
            );
        }

        // Part 2: StageStep::Feeding (Admin::Import) sheds FdCache and retries
        // on transient EMFILE instead of failing the import admin step.
        {
            let mut te = TestEnv::new(Tune::default());
            let mut sink = Sink::new(Mono(1_000_000_000), 1_000, 1);
            let mut raw = test_raw(g);
            let mut leader = Leader::<Kv>::new(g, 1, 1, &te.env(), discard_log(), &mut sink);
            leader.phase = Phase::Serving;
            sink.out.clear();
            sink.helper.clear();

            let unit = MoveUnit::VShard(VShardId(1));
            let object = ObjectRef { key: "exp".into(), len: 10, crc: 1 };
            let admin = Admin::Import { group: g, unit, object: object.clone() };
            leader.start_staging(unit, object, AfterStage::Propose(admin), &mut sink);
            let fetch_req = sink
                .helper
                .iter()
                .find_map(|m| if let FromEngine::Fetch { request, .. } = m { Some(*request) } else { None })
                .expect("start_staging must emit Fetch");
            sink.out.clear();
            sink.helper.clear();

            {
                let mut env = te.env();
                assert!(leader.on_fetched(fetch_req, Ok("tmp/exp".into()), None, &mut raw, &mut env, &mut sink));
            }
            let imp_tok = sink
                .out
                .iter()
                .find_map(|o| if let Output::Open { token, path, .. } = o { (path == "tmp/exp").then_some(*token) } else { None })
                .expect("StageStep::Feeding must emit Output::Open");
            let idle3 = te.disk.fds.opened("idle/imp", FileId(73), false, &mut sink.out);
            te.disk.fds.unpin(idle3, &mut sink.out);
            sink.out.clear();

            {
                let mut env = te.env();
                assert!(leader.on_io(Input::Opened { token: imp_tok, result: Err(emfile) }, &mut raw, &mut env, &mut sink));
            }
            assert!(sink.helper.is_empty(), "transient EMFILE on StageStep::Feeding must not fail Admin::Import: {:?}", sink.helper);
            assert!(sink.out.contains(&Output::CloseFile { file: FileId(73) }), "StageStep::Feeding EMFILE must shed FdCache");

            sink.out.clear();
            {
                let mut env = te.env();
                leader.tick(&mut raw, false, &mut env, &mut sink);
            }
            assert!(
                sink.out.iter().any(|o| matches!(o, Output::Open { path, .. } if path == "tmp/exp")),
                "tick must retry opening the staged import file: {:?}",
                sink.out
            );
        }
    }

    #[test]
    fn on_ask_and_answer_asks_advance_shown_when_followers_off() {
        let g = GroupId::in_dc(DcId(1), 1).unwrap();
        let mut te = TestEnv::new(Tune::default());
        let now = Mono(1_000_000_000);
        let mut sink = Sink::new(now, 1_000, 1);
        let mut raw = test_raw(g);
        let mut leader = Leader::<Kv>::new(g, raw.raft.term, 1, &te.env(), discard_log(), &mut sink);
        leader.phase = Phase::Serving;
        leader.lease_until = now.plus_ms(5_000);
        assert!(leader.lease_holds(&raw, now), "lease must hold");
        assert_eq!(leader.followers_setting(), FollowerApply::Off);
        assert_eq!(leader.follow_sent, None);

        // Part 1: lease-backed `on_ask` when `mode == Off && replicas.is_empty()` and
        // `follow_sent == None`. `committed == 101`, leader has not applied 101 yet
        // (`next_apply == 101`, `shown == 100`).
        raw.raft.raft_log.committed = 101;
        leader.next_apply = 101;
        leader.shown = 100;
        let follower = crate::tests::nid(2);
        leader.on_ask(follower, 7, &mut raw, &mut sink);
        assert!(
            sink.peer.iter().any(|(to, msg)| *to == follower && matches!(msg, PeerMsg::ReadAnswer { ctx: 7, index: 101, .. })),
            "on_ask under lease must emit ReadAnswer at committed=101: {:?}",
            sink.peer
        );
        // `send_follow` returns early on `follow_sent == None`.
        {
            let env = te.env();
            leader.send_follow(&raw, (101, raw.raft.term), &env, &mut sink);
        }
        assert!(leader.shown >= 101, "answering ReadAsk at 101 must advance shown (got {})", leader.shown);

        // A direct-from-state write reply while `next_apply == 101` must be refused as Behind,
        // not served from stale pre-101 state under the lease.
        let c1 = ClientRef { conn: plinth_core::io::ConnId(1), id: 1 };
        {
            let mut env = te.env();
            leader.prepared(
                Prepared::Reply(KvReply::Done { version: 1 }),
                Waiter::Client(c1, now),
                Round::First,
                &mut raw,
                &mut env,
                &mut sink,
            );
        }
        assert_eq!(sink.replies.len(), 1);
        assert!(
            matches!(sink.replies[0].1, KvReply::Err(CoreError::RetryLater { .. })),
            "stale Prepared::Reply after ReadAnswer(101) must be refused as Behind, got {:?}",
            sink.replies[0].1
        );

        // Part 2: ReadIndex round path (`answer_asks` via `on_read_state`) without lease.
        sink.peer.clear();
        sink.replies.clear();
        leader.lease_until = Mono(0);
        leader.next_apply = 105;
        leader.shown = 101;
        raw.raft.raft_log.committed = 105;
        leader.on_ask(follower, 8, &mut raw, &mut sink);
        assert!(sink.peer.is_empty(), "without lease, on_ask queues for ReadIndex round");
        leader.start_round(&mut raw, &mut sink);
        let ctx = leader.reads.rounds.front().expect("ReadIndex round started").0;
        {
            let mut env = te.env();
            leader.on_read_state(
                ReadState { index: 105, request_ctx: ctx.to_le_bytes().to_vec() },
                &mut raw,
                &mut env,
                &mut sink,
            );
        }
        assert!(
            sink.peer.iter().any(|(to, msg)| *to == follower && matches!(msg, PeerMsg::ReadAnswer { ctx: 8, index: 105, .. })),
            "ReadIndex round must emit ReadAnswer at 105: {:?}",
            sink.peer
        );
        assert!(leader.shown >= 105, "ReadIndex ReadAnswer at 105 must advance shown (got {})", leader.shown);
    }

    #[test]
    fn answer_from_state_checks_shown_against_prepare_index_after_need_read() {
        let g = GroupId::in_dc(DcId(1), 1).unwrap();
        let mut te = TestEnv::new(Tune::default());
        let now = Mono(1_000_000_000);
        let mut sink = Sink::new(now, 1_000, 1);
        let mut raw = test_raw(g);
        let mut leader = Leader::<Kv>::new(g, raw.raft.term, 1, &te.env(), discard_log(), &mut sink);
        leader.phase = Phase::Serving;
        leader.lease_until = now.plus_ms(5_000);
        assert!(leader.lease_holds(&raw, now), "lease must hold");
        sink.out.clear();

        let dirs = BTreeMap::new();
        let mut files = BTreeMap::new();
        for name in ["kvprobe1", "kvprobe2", "kvprobe3"] {
            files.insert(name.to_string(), vec![42u8]);
        }
        let need_read = |name: &str| Prepared::NeedRead {
            reads: vec![plinth_state::FileRead { path: name.into(), offset: 0, len: 1, keep: false }],
            cont: Continuation { inner: plinth_kvtest::KvCont::Prepare(KvRequest::Get { key: key(1) }) },
        };

        // Case 1: write prepared when `next_apply (100) <= shown (100)` returns `NeedRead`.
        // While the disk read is in flight, apply advances `next_apply` to `101 (> shown)`.
        // When `prepare_continue` returns `Prepared::Reply`, `answer_from_state` must still
        // refuse with `Refusal::Behind` (`RetryLater`) rather than sending the stale reply.
        leader.next_apply = 100;
        leader.shown = 100;
        let c1 = ClientRef { conn: plinth_core::io::ConnId(1), id: 1 };
        {
            let mut env = te.env();
            leader.prepared(need_read("kvprobe1"), Waiter::Client(c1, now), Round::First, &mut raw, &mut env, &mut sink);
        }
        assert!(sink.replies.is_empty(), "NeedRead must wait for disk IO");
        assert!(!sink.out.is_empty(), "NeedRead must emit disk read IO");

        leader.next_apply = 101;
        drive_disk_io(&mut leader, &dirs, &files, &mut raw, &mut te, &mut sink);
        assert_eq!(sink.replies.len(), 1, "completed NeedRead must reply");
        assert_eq!(sink.replies[0].0, c1);
        assert!(
            matches!(sink.replies[0].1, KvReply::Err(CoreError::RetryLater { .. })),
            "Prepared::Reply from pre-100 NeedRead must be refused as Behind, got {:?}",
            sink.replies[0].1
        );

        // Case 2: `shown` was below `next_apply` (99 < 100) when `prepare` started, then a
        // follower served index 100 (`shown = 100`) and leader applied 100 (`next_apply = 101`)
        // while `NeedRead` was in flight (`Waiter::Retry` path too).
        sink.replies.clear();
        sink.out.clear();
        leader.next_apply = 100;
        leader.shown = 99;
        let c2 = ClientRef { conn: plinth_core::io::ConnId(1), id: 2 };
        {
            let mut env = te.env();
            leader.prepared(need_read("kvprobe2"), Waiter::Retry(c2, now), Round::First, &mut raw, &mut env, &mut sink);
        }
        leader.shown = 100;
        leader.next_apply = 101;
        drive_disk_io(&mut leader, &dirs, &files, &mut raw, &mut te, &mut sink);
        assert_eq!(sink.replies.len(), 1);
        assert_eq!(sink.replies[0].0, c2);
        assert!(
            matches!(sink.replies[0].1, KvReply::Err(CoreError::RetryLater { .. })),
            "Retry Prepared::Reply prepared before shown reached 100 must be refused as Behind, got {:?}",
            sink.replies[0].1
        );

        // Case 3: write prepared after `next_apply (101) > shown (100)` returns its
        // `Prepared::Reply` normally rather than refusing as Behind.
        sink.replies.clear();
        sink.out.clear();
        leader.next_apply = 101;
        leader.shown = 100;
        let c3 = ClientRef { conn: plinth_core::io::ConnId(1), id: 3 };
        {
            let mut env = te.env();
            leader.prepared(need_read("kvprobe3"), Waiter::Client(c3, now), Round::First, &mut raw, &mut env, &mut sink);
        }
        drive_disk_io(&mut leader, &dirs, &files, &mut raw, &mut te, &mut sink);
        assert_eq!(sink.replies.len(), 1);
        assert_eq!(sink.replies[0].0, c3);
        assert!(
            matches!(sink.replies[0].1, KvReply::Err(CoreError::Invalid(_))),
            "non-stale NeedRead Prepared::Reply must not be refused as Behind, got {:?}",
            sink.replies[0].1
        );
    }

    #[test]
    fn follower_closing_slice_waits_for_quorum_after_term_change_or_lowered_durable() {
        let g = GroupId::in_dc(DcId(1), 1).unwrap();
        let mut te = TestEnv::new(Tune { outbox_ram_cap: 1, ..Tune::default() });
        assert!(te.cfg.sync_on_commit, "test requires sync-on-commit follower");
        let now = Mono(1_000_000_000);
        let mut sink = Sink::new(now, 1_000, 1);
        let mut raw = test_raw(g);
        let mut follower = Leader::<Kv>::follower(g, 1, FollowerApply::Full, &te.env(), discard_log(), &mut sink);
        follower.phase = Phase::Serving;
        follower.next_apply = 2;
        follower.state.sh.group_tune.outbox_ram_cap = 1;
        follower.state.sh.outbox.tally.set_cap(1);
        sink.out.clear();

        let enqueue_spill = |f: &mut Leader<Kv>, seq: u64| {
            let dst_dc = DcId(2);
            let g2 = GroupId::in_dc(dst_dc, 2).unwrap();
            f.state.sh.outbox.enqueue(key(100 + seq), KeyAt { key: key(1), dc: dst_dc }, Some(g2), plinth_kvtest::KvItem::Refund { amount: 1 }, &mut Vec::new());
            f.state.sh.outbox.enqueue(key(200 + seq), KeyAt { key: key(2), dc: dst_dc }, Some(g2), plinth_kvtest::KvItem::Refund { amount: 2 }, &mut Vec::new());
        };
        let closing_slice = |index: u64, term: u64| {
            let batch = EntryData::Batch(Batch { time: LogTime(index * 1_000), cmds: vec![KvCmd::Core(CoreCmd::Slice(Slice { close: true }))] });
            Entry { index, term, data: to_bytes(&batch).into(), ..Default::default() }
        };
        let mut next_fd = 1u64;
        let mut drive_writer = |f: &mut Leader<Kv>, raw: &mut Raw, te: &mut TestEnv, sink: &mut Sink<Kv>| {
            loop {
                let outs = std::mem::take(&mut sink.out);
                let mut progressed = false;
                for out in outs {
                    let input = match out {
                        Output::Open { token, .. } => {
                            let fd = FileId(next_fd);
                            next_fd += 1;
                            Input::Opened { token, result: Ok((fd, 0)) }
                        }
                        Output::Write { token, .. } => Input::Written { token, result: Ok(()) },
                        Output::Sync { token, .. } => Input::Synced { token, result: Ok(()) },
                        Output::SyncDir { token, .. } => Input::Done { token, result: Ok(()) },
                        _ => continue,
                    };
                    let mut env = te.env();
                    f.on_io(input, raw, &mut env, sink);
                    progressed = true;
                }
                if !progressed {
                    break;
                }
            }
        };

        // Term 1: sync-on-commit leader reports `durable == u64::MAX`. Closing slice at index 2
        // passes through `writer_syncfs`, setting `writer.durable = LogIndex(u64::MAX)`.
        let t1 = raw.raft.term;
        follower.set_quorum_mark(t1, u64::MAX);
        enqueue_spill(&mut follower, 1);
        follower.hand_committed(vec![closing_slice(2, t1)], now);
        {
            let mut env = te.env();
            follower.apply(&mut raw, 2, usize::MAX, &mut env, &mut sink);
            follower.writer_syncfs(&mut raw, (0, 0), &mut env, &mut sink);
        }
        assert!(!follower.writer.waits_quorum(WriteLane::Append), "term 1 u64::MAX releases closing slice 2");
        drive_writer(&mut follower, &mut raw, &mut te, &mut sink);
        assert!(follower.writer.append_path().is_none(), "warm segment 2 finished");

        // Case (a): term advances to `t1 + 1` with no `Follow` from the new leader yet.
        // Applying a closing slice at index 3 (before `writer_syncfs`, matching `Group::step`)
        // must park at `Stage::Quorum` instead of reusing stale `writer.durable == u64::MAX`.
        let t2 = t1 + 1;
        raw.raft.term = t2;
        sink.slice_applied = false;
        sink.out.clear();
        enqueue_spill(&mut follower, 2);
        follower.hand_committed(vec![closing_slice(3, t2)], now);
        {
            let mut env = te.env();
            follower.apply(&mut raw, 3, usize::MAX, &mut env, &mut sink);
        }
        assert!(
            follower.writer.waits_quorum(WriteLane::Append),
            "term change must lower writer.durable so closing slice 3 waits at Stage::Quorum"
        );
        assert!(
            !sink.out.iter().any(|o| matches!(o, Output::Open { .. })),
            "closing slice 3 above quorum mark must not start warm segment IO: {:?}",
            sink.out
        );

        // Once the term-2 leader reports `durable == u64::MAX`, `writer_syncfs` releases slice 3
        // and sets `writer.durable` back to `u64::MAX`.
        follower.set_quorum_mark(t2, u64::MAX);
        {
            let mut env = te.env();
            follower.writer_syncfs(&mut raw, (0, 0), &mut env, &mut sink);
        }
        assert!(!follower.writer.waits_quorum(WriteLane::Append), "term 2 u64::MAX releases closing slice 3");
        assert!(sink.out.iter().any(|o| matches!(o, Output::Open { .. })), "released slice 3 opens warm segment");
        drive_writer(&mut follower, &mut raw, &mut te, &mut sink);
        assert!(follower.writer.append_path().is_none(), "warm segment 3 finished");

        // Case (b): same term `t2`, leader transitions from `u64::MAX` to gated `durable = 3`.
        // Applying a closing slice at index 4 before `writer_syncfs` must park at `Stage::Quorum`.
        sink.slice_applied = false;
        sink.out.clear();
        follower.set_quorum_mark(t2, 3);
        enqueue_spill(&mut follower, 3);
        follower.hand_committed(vec![closing_slice(4, t2)], now);
        {
            let mut env = te.env();
            follower.apply(&mut raw, 4, usize::MAX, &mut env, &mut sink);
        }
        assert!(
            follower.writer.waits_quorum(WriteLane::Append),
            "lowered Follow::durable=3 must make closing slice 4 wait at Stage::Quorum"
        );
        assert!(
            !sink.out.iter().any(|o| matches!(o, Output::Open { .. })),
            "closing slice 4 above lowered durable=3 must not start warm segment IO: {:?}",
            sink.out
        );

        // Raising durable to 4 releases slice 4 cleanly.
        follower.set_quorum_mark(t2, 4);
        {
            let mut env = te.env();
            follower.writer_syncfs(&mut raw, (0, 0), &mut env, &mut sink);
        }
        assert!(!follower.writer.waits_quorum(WriteLane::Append), "durable=4 releases closing slice 4");
        assert!(sink.out.iter().any(|o| matches!(o, Output::Open { .. })));
        drive_writer(&mut follower, &mut raw, &mut te, &mut sink);
        assert!(sink.fatal.is_none(), "unexpected fatal: {:?}", sink.fatal);
        assert!(follower.take_broken().is_none(), "follower must stay healthy");
    }

    #[test]
    fn fenced_leader_does_not_propose_on_batch_timer_prepare_read_or_announce_serve() {
        let g = GroupId::in_dc(DcId(1), 1).unwrap();
        let mut te = TestEnv::new(Tune::default());
        let now = Mono(1_000_000_000);
        let mut sink = Sink::new(now, 1_000, 1);
        let mut raw = test_raw(g);
        let mut leader = Leader::<Kv>::new(g, raw.raft.term, 1, &te.env(), discard_log(), &mut sink);
        leader.phase = Phase::Serving;

        // 1. `on_batch_timer` while fenced must refuse the open batch with
        // `NotReady` and must not call `raw.propose`.
        let c1 = ClientRef { conn: plinth_core::io::ConnId(1), id: 1 };
        let cmd = KvCmd::Put { key: key(1), value: 7, if_version: None };
        let _ = leader.batcher.push(cmd, Waiter::Client(c1, now));
        leader.batcher.set_timer(42);
        let before = raw.raft.raft_log.last_index();
        sink.replies.clear();
        {
            let mut env = te.env();
            env.fenced = true;
            assert!(leader.on_batch_timer(42, &mut raw, &mut env, &mut sink));
        }
        assert_eq!(raw.raft.raft_log.last_index(), before, "on_batch_timer proposed while fenced");
        assert_eq!(sink.replies, vec![(c1, KvReply::Err(CoreError::NotReady))]);

        // 2. `read_continue` for `ReadFor::Prepare` while fenced must refuse
        // client writes with `NotReady` without calling `raw.propose`.
        let c2 = ClientRef { conn: plinth_core::io::ConnId(1), id: 2 };
        let put_cont = Continuation { inner: plinth_kvtest::KvCont::Prepare(KvRequest::Put { key: key(1), value: 8, if_version: None }) };
        sink.replies.clear();
        {
            let mut env = te.env();
            env.fenced = true;
            leader.read_continue(ReadFor::Prepare(Waiter::Client(c2, now), 1), put_cont, (Vec::new(), Vec::new()), &mut raw, &mut env, &mut sink);
        }
        assert_eq!(raw.raft.raft_log.last_index(), before, "ReadFor::Prepare proposed while fenced");
        assert_eq!(sink.replies, vec![(c2, KvReply::Err(CoreError::NotReady))]);

        // 3. `Leader::serve` while fenced or before the first map must not
        // announce `Started` to `SubscribeLed` connections.
        let sub_conn = plinth_core::io::ConnId(9);
        te.subs.subscribe_led(sub_conn, []);
        for (known, fenced) in [(true, true), (false, false)] {
            if known {
                te.routing.set_map(DcId(1), MapEpoch(1), &[]).unwrap();
            } else {
                te.routing = crate::routing::Routing::new(DcId(1), crate::learned::Caps::of(1024));
            }
            {
                let mut env = te.env();
                env.fenced = fenced;
                leader.serve(&mut env, &mut sink);
            }
            let mut frames = Vec::new();
            te.subs.take_frames(|_, f, _| frames.push(f.clone()));
            assert!(frames.is_empty(), "serve announced Started with known={known}, fenced={fenced}: {frames:?}");
        }
    }

    fn take_admin_done(sink: &mut Sink<Kv>) -> Vec<(Admin, Result<(), plinth_core::control::AdminError>)> {
        let mut out = Vec::new();
        sink.helper.retain(|msg| match msg {
            FromEngine::AdminDone { admin, result } => {
                out.push((admin.clone(), result.clone()));
                false
            }
            _ => true,
        });
        out
    }

    fn apply_up_to(leader: &mut Leader<Kv>, raw: &mut Raw, upto: u64, te: &mut TestEnv, sink: &mut Sink<Kv>) {
        if leader.next_apply <= upto {
            let entries = raw
                .raft
                .raft_log
                .slice(leader.next_apply, upto + 1, None, raft::GetEntriesContext::empty(false))
                .expect("raft_log slice");
            leader.hand_committed(entries, sink.now);
            let mut env = te.env();
            leader.apply(raw, upto, usize::MAX, &mut env, sink);
            assert_eq!(leader.next_apply, upto + 1, "expected entries up to {upto} to apply");
        }
    }

    #[test]
    fn refused_set_followers_and_set_replicas_do_not_latch_into_later_tune_updates() {
        use plinth_core::control::AdminError;

        let g = GroupId::in_dc(DcId(1), 1).unwrap();
        let mut te = TestEnv::new(Tune::default());
        let now = Mono(1_000_000_000);
        let mut sink = Sink::new(now, 1_000, 1);
        let mut raw = test_raw(g);
        let mut leader = Leader::<Kv>::new(g, raw.raft.term, 1, &te.env(), discard_log(), &mut sink);
        leader.phase = Phase::Serving;
        leader.next_apply = raw.raft.raft_log.last_index() + 1;
        sink.helper.clear();

        // 1. `SetFollowers(Full)` dropped by Raft (`ProposalDropped`), followed
        // by an unrelated `SetReplicas(1)`. The refused follower setting must
        // not be carried into the later `SetGroupTune`.
        let before = raw.raft.raft_log.last_index();
        raw.raft.lead_transferee = Some(raw.raft.id + 1);
        let set_full = Admin::SetFollowers { group: g, mode: FollowerApply::Full };
        {
            let mut env = te.env();
            leader.admin(set_full.clone(), &mut raw, &mut env, &mut sink);
        }
        assert_eq!(raw.raft.raft_log.last_index(), before, "dropped SetFollowers must not append");
        let done = take_admin_done(&mut sink);
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].0, set_full);
        assert!(matches!(done[0].1, Err(AdminError::Refused(_))), "expected Refused, got {:?}", done[0].1);

        raw.raft.lead_transferee = None;
        let set_rep1 = Admin::SetReplicas { group: g, count: 1 };
        {
            let mut env = te.env();
            leader.admin(set_rep1.clone(), &mut raw, &mut env, &mut sink);
        }
        let last = raw.raft.raft_log.last_index();
        assert_eq!(last, before + 1);
        apply_up_to(&mut leader, &mut raw, last, &mut te, &mut sink);
        assert_eq!(take_admin_done(&mut sink), vec![(set_rep1, Ok(()))]);
        assert_eq!(leader.state.group_tune().replicas, 1);
        assert_eq!(
            leader.state.group_tune().followers,
            FollowerApply::Off,
            "refused SetFollowers(Full) must not latch into subsequent SetReplicas"
        );

        // 2. `SetReplicas(2)` dropped by Raft (`ProposalDropped`), followed by
        // `slices()` propagating a node `Tune` change.
        let before = raw.raft.raft_log.last_index();
        raw.raft.lead_transferee = Some(raw.raft.id + 1);
        let set_rep2 = Admin::SetReplicas { group: g, count: 2 };
        {
            let mut env = te.env();
            leader.admin(set_rep2.clone(), &mut raw, &mut env, &mut sink);
        }
        assert_eq!(raw.raft.raft_log.last_index(), before, "dropped SetReplicas must not append");
        let done = take_admin_done(&mut sink);
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].0, set_rep2);
        assert!(matches!(done[0].1, Err(AdminError::Refused(_))), "expected Refused, got {:?}", done[0].1);

        raw.raft.lead_transferee = None;
        let new_feed = !leader.state.group_tune().feed;
        leader.state.sh.tune.feed = new_feed;
        leader.next_slice_check = sink.now;
        {
            let mut env = te.env();
            leader.slices(&mut raw, &mut env, &mut sink);
        }
        let last = raw.raft.raft_log.last_index();
        assert_eq!(last, before + 1, "slices() must propose tune_change");
        apply_up_to(&mut leader, &mut raw, last, &mut te, &mut sink);
        assert_eq!(leader.state.group_tune().feed, new_feed);
        assert_eq!(
            leader.state.group_tune().replicas,
            1,
            "refused SetReplicas(2) must not latch into subsequent slices() tune_change"
        );

        // 3. `SetFollowers(Spare)` refused immediately because `env.fenced`.
        let set_spare = Admin::SetFollowers { group: g, mode: FollowerApply::Spare };
        {
            let mut env = te.env();
            env.fenced = true;
            leader.admin(set_spare.clone(), &mut raw, &mut env, &mut sink);
        }
        let done = take_admin_done(&mut sink);
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].0, set_spare);
        assert!(matches!(done[0].1, Err(AdminError::Refused(_))), "expected Refused while fenced, got {:?}", done[0].1);

        let set_rep0 = Admin::SetReplicas { group: g, count: 0 };
        {
            let mut env = te.env();
            leader.admin(set_rep0.clone(), &mut raw, &mut env, &mut sink);
        }
        let last = raw.raft.raft_log.last_index();
        apply_up_to(&mut leader, &mut raw, last, &mut te, &mut sink);
        assert_eq!(take_admin_done(&mut sink), vec![(set_rep0, Ok(()))]);
        assert_eq!(leader.state.group_tune().replicas, 0);
        assert_eq!(
            leader.state.group_tune().followers,
            FollowerApply::Off,
            "fenced SetFollowers(Spare) must not latch into subsequent SetReplicas"
        );

        // 4. `SetFollowers(Full)` buffered in `batcher` while another write is
        // pending, then refused by a transient fence (`refuse_open_batch`).
        {
            let mut env = te.env();
            leader.propose(KvCmd::Put { key: key(1), value: 1, if_version: None }, Waiter::Nobody, &mut raw, &mut env, &mut sink);
        }
        let dummy_idx = raw.raft.raft_log.last_index();
        assert!(!leader.pending.is_empty());
        {
            let mut env = te.env();
            leader.admin(set_full.clone(), &mut raw, &mut env, &mut sink);
        }
        assert!(leader.batch_open(), "SetFollowers must buffer in open batch while pending is non-empty");
        leader.refuse_open_batch(&mut sink);
        assert!(!leader.batch_open());
        let done = take_admin_done(&mut sink);
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].0, set_full);
        assert!(matches!(done[0].1, Err(AdminError::Refused(_))), "expected Refused from refuse_open_batch, got {:?}", done[0].1);

        apply_up_to(&mut leader, &mut raw, dummy_idx, &mut te, &mut sink);
        let set_rep1 = Admin::SetReplicas { group: g, count: 1 };
        {
            let mut env = te.env();
            leader.admin(set_rep1.clone(), &mut raw, &mut env, &mut sink);
        }
        let last = raw.raft.raft_log.last_index();
        apply_up_to(&mut leader, &mut raw, last, &mut te, &mut sink);
        assert_eq!(take_admin_done(&mut sink), vec![(set_rep1, Ok(()))]);
        assert_eq!(leader.state.group_tune().replicas, 1);
        assert_eq!(
            leader.state.group_tune().followers,
            FollowerApply::Off,
            "refuse_open_batch SetFollowers(Full) must not latch into subsequent SetReplicas"
        );
    }

    #[test]
    fn in_flight_set_followers_and_set_replicas_survive_refused_followups_and_oscillation() {
        use plinth_core::control::AdminError;

        let g = GroupId::in_dc(DcId(1), 1).unwrap();
        let now = Mono(1_000_000_000);

        // Case A: accepted `SetFollowers(Full)` in `pending`, then refused
        // `SetReplicas(2)` (fenced), then `slices()` `tune_change` before apply
        // must preserve `Full` without leaking `replicas = 2`.
        {
            let mut te = TestEnv::new(Tune::default());
            let mut sink = Sink::new(now, 1_000, 1);
            let mut raw = test_raw(g);
            let mut leader = Leader::<Kv>::new(g, raw.raft.term, 1, &te.env(), discard_log(), &mut sink);
            leader.phase = Phase::Serving;
            leader.next_apply = raw.raft.raft_log.last_index() + 1;
            sink.helper.clear();

            let set_full = Admin::SetFollowers { group: g, mode: FollowerApply::Full };
            {
                let mut env = te.env();
                leader.admin(set_full.clone(), &mut raw, &mut env, &mut sink);
            }
            let i1 = raw.raft.raft_log.last_index();
            let set_rep2 = Admin::SetReplicas { group: g, count: 2 };
            {
                let mut env = te.env();
                env.fenced = true;
                leader.admin(set_rep2.clone(), &mut raw, &mut env, &mut sink);
            }
            let done = take_admin_done(&mut sink);
            assert_eq!(done.len(), 1);
            assert_eq!(done[0].0, set_rep2);
            assert!(matches!(done[0].1, Err(AdminError::Refused(_))));

            let new_feed = !leader.state.group_tune().feed;
            leader.state.sh.tune.feed = new_feed;
            leader.next_slice_check = sink.now;
            {
                let mut env = te.env();
                leader.slices(&mut raw, &mut env, &mut sink);
                leader.close_batch(Close::Window, &mut raw, &mut env, &mut sink);
            }
            let i2 = raw.raft.raft_log.last_index();
            assert_eq!(i2, i1 + 1);
            apply_up_to(&mut leader, &mut raw, i2, &mut te, &mut sink);
            assert_eq!(take_admin_done(&mut sink), vec![(set_full, Ok(()))]);
            assert_eq!(leader.state.group_tune().followers, FollowerApply::Full, "accepted in-flight SetFollowers must survive refused SetReplicas");
            assert_eq!(leader.state.group_tune().replicas, 0, "refused SetReplicas must not leak into tune_change");
            assert_eq!(leader.state.group_tune().feed, new_feed);

            // Case B: accepted `SetFollowers(Spare)` in `pending`, then refused
            // `SetFollowers(Off)` (fenced), then accepted `SetReplicas(1)`
            // before apply must preserve `Spare` (neither `Full` nor `Off`).
            let set_spare = Admin::SetFollowers { group: g, mode: FollowerApply::Spare };
            {
                let mut env = te.env();
                leader.admin(set_spare.clone(), &mut raw, &mut env, &mut sink);
            }
            let set_off = Admin::SetFollowers { group: g, mode: FollowerApply::Off };
            {
                let mut env = te.env();
                env.fenced = true;
                leader.admin(set_off.clone(), &mut raw, &mut env, &mut sink);
            }
            let done = take_admin_done(&mut sink);
            assert_eq!(done.len(), 1);
            assert_eq!(done[0].0, set_off);
            assert!(matches!(done[0].1, Err(AdminError::Refused(_))));

            let set_rep1 = Admin::SetReplicas { group: g, count: 1 };
            {
                let mut env = te.env();
                leader.admin(set_rep1.clone(), &mut raw, &mut env, &mut sink);
                leader.close_batch(Close::Window, &mut raw, &mut env, &mut sink);
            }
            let last = raw.raft.raft_log.last_index();
            apply_up_to(&mut leader, &mut raw, last, &mut te, &mut sink);
            assert_eq!(take_admin_done(&mut sink), vec![(set_spare, Ok(())), (set_rep1, Ok(()))]);
            assert_eq!(leader.state.group_tune().followers, FollowerApply::Spare);
            assert_eq!(leader.state.group_tune().replicas, 1);
        }

        // Case C: `Off -> Full -> Off` both accepted in `pending`, `send_follow`
        // runs while `applied == Off`, then `Full` applies and `SetReplicas(2)`
        // arrives before `Off` applies. `SetReplicas(2)` must still carry `Off`.
        {
            let mut te = TestEnv::new(Tune::default());
            let mut sink = Sink::new(now, 1_000, 1);
            let mut raw = test_raw(g);
            let mut leader = Leader::<Kv>::new(g, raw.raft.term, 1, &te.env(), discard_log(), &mut sink);
            leader.phase = Phase::Serving;
            leader.next_apply = raw.raft.raft_log.last_index() + 1;
            sink.helper.clear();

            let set_full = Admin::SetFollowers { group: g, mode: FollowerApply::Full };
            let set_off = Admin::SetFollowers { group: g, mode: FollowerApply::Off };
            let set_rep2 = Admin::SetReplicas { group: g, count: 2 };
            {
                let mut env = te.env();
                leader.admin(set_full.clone(), &mut raw, &mut env, &mut sink);
            }
            let i1 = raw.raft.raft_log.last_index();
            {
                let mut env = te.env();
                leader.admin(set_off.clone(), &mut raw, &mut env, &mut sink);
                leader.close_batch(Close::Window, &mut raw, &mut env, &mut sink);
            }
            let i2 = raw.raft.raft_log.last_index();
            assert_eq!(i2, i1 + 1);
            {
                let env = te.env();
                leader.send_follow(&raw, (i2, raw.raft.term), &env, &mut sink);
            }
            apply_up_to(&mut leader, &mut raw, i1, &mut te, &mut sink);
            assert_eq!(leader.state.group_tune().followers, FollowerApply::Full);
            {
                let mut env = te.env();
                leader.admin(set_rep2.clone(), &mut raw, &mut env, &mut sink);
                leader.close_batch(Close::Window, &mut raw, &mut env, &mut sink);
            }
            let i3 = raw.raft.raft_log.last_index();
            assert_eq!(i3, i2 + 1);
            apply_up_to(&mut leader, &mut raw, i3, &mut te, &mut sink);
            assert_eq!(take_admin_done(&mut sink), vec![(set_full, Ok(())), (set_off, Ok(())), (set_rep2, Ok(()))]);
            assert_eq!(leader.state.group_tune().followers, FollowerApply::Off, "SetReplicas must not clobber in-flight SetFollowers(Off)");
            assert_eq!(leader.state.group_tune().replicas, 2);
        }

        // Case D: `SetFollowers(Full)` buffered in `batcher` is dropped when a
        // subsequent `SetReplicas(1)` flushes the open batch; `SetReplicas(1)`
        // later succeeds and must not carry the refused `Full`.
        {
            let one_cmd = std::mem::size_of::<KvCmd>();
            let mut te = TestEnv::new(Tune { batch_close_bytes: one_cmd + 1, ..Tune::default() });
            let mut sink = Sink::new(now, 1_000, 1);
            let mut raw = test_raw(g);
            let mut leader = Leader::<Kv>::new(g, raw.raft.term, 1, &te.env(), discard_log(), &mut sink);
            leader.phase = Phase::Serving;
            leader.next_apply = raw.raft.raft_log.last_index() + 1;
            sink.helper.clear();

            {
                let mut env = te.env();
                leader.propose(KvCmd::Put { key: key(1), value: 1, if_version: None }, Waiter::Nobody, &mut raw, &mut env, &mut sink);
            }
            let set_full = Admin::SetFollowers { group: g, mode: FollowerApply::Full };
            {
                let mut env = te.env();
                leader.admin(set_full.clone(), &mut raw, &mut env, &mut sink);
            }
            assert!(leader.batch_open());

            raw.raft.lead_transferee = Some(raw.raft.id + 1);
            let set_rep1 = Admin::SetReplicas { group: g, count: 1 };
            {
                let mut env = te.env();
                leader.admin(set_rep1.clone(), &mut raw, &mut env, &mut sink);
            }
            let done = take_admin_done(&mut sink);
            assert_eq!(done.len(), 1);
            assert_eq!(done[0].0, set_full);
            assert!(matches!(done[0].1, Err(AdminError::Refused(_))), "flushed SetFollowers must be refused, got {:?}", done[0].1);
            assert!(leader.batch_open(), "SetReplicas should remain buffered while dummy write is pending");

            raw.raft.lead_transferee = None;
            {
                let mut env = te.env();
                leader.close_batch(Close::Window, &mut raw, &mut env, &mut sink);
            }
            let last = raw.raft.raft_log.last_index();
            apply_up_to(&mut leader, &mut raw, last, &mut te, &mut sink);
            assert_eq!(take_admin_done(&mut sink), vec![(set_rep1, Ok(()))]);
            assert_eq!(leader.state.group_tune().replicas, 1);
            assert_eq!(
                leader.state.group_tune().followers,
                FollowerApply::Off,
                "SetReplicas must not commit a SetFollowers dropped during its batch flush"
            );
        }
    }

    /// On a periodic-sync leader (`sync_on_commit = false`), `WriteKind::Side`
    /// and `WriteKind::Export` enter `Stage::Quorum` directly from `Output::Sync`
    /// without going through `Stage::SyncFs`. While such a file job remains in
    /// `Stage::Quorum`, `Leader::writer_syncfs` must register the group via
    /// `env.wait_for_syncfs(self.group)` so `Node::syncfs_done` wakes it
    /// immediately instead of stalling until the next Raft tick.
    #[test]
    fn writer_syncfs_waits_for_syncfs_while_leader_file_job_waits_quorum() {
        let g = GroupId::in_dc(DcId(1), 1).unwrap();
        let mut te = TestEnv::new(Tune::default());
        te.cfg.sync_on_commit = false;
        te.periodic.set(crate::tests::nid(1), true);
        let now = Mono(1_000_000_000);
        let mut sink = Sink::new(now, 1_000, 1);
        let mut raw = test_raw(g);
        let term = raw.raft.term;
        let mut leader = Leader::<Kv>::new(g, term, 1, &te.env(), discard_log(), &mut sink);
        leader.gate();

        let unit = MoveUnit::VShard(VShardId(0));
        leader.state.apply(
            LogIndex(5),
            term,
            LogTime(1_000),
            &[KvCmd::Core(CoreCmd::Move(MoveCmd::Activate { unit, epoch: 1 }))],
            &mut Effects::default(),
        );

        let mut next_fd = 1u64;
        let mut drive_io = |l: &mut Leader<Kv>, raw: &mut Raw, te: &mut TestEnv, sink: &mut Sink<Kv>| {
            loop {
                let outs = std::mem::take(&mut sink.out);
                let mut progressed = false;
                for out in outs {
                    let input = match out {
                        Output::Remove { token, .. } | Output::Rename { token, .. } | Output::SyncDir { token, .. } => {
                            Input::Done { token, result: Ok(()) }
                        }
                        Output::Open { token, .. } => {
                            let fd = FileId(next_fd);
                            next_fd += 1;
                            Input::Opened { token, result: Ok((fd, 0)) }
                        }
                        Output::Write { token, .. } => Input::Written { token, result: Ok(()) },
                        Output::Sync { token, .. } => Input::Synced { token, result: Ok(()) },
                        _ => continue,
                    };
                    let mut env = te.env();
                    l.on_io(input, raw, &mut env, sink);
                    progressed = true;
                }
                if !progressed {
                    break;
                }
            }
        };

        // 1. `WriteKind::Side` covering index 5 stalls in `Stage::Quorum` while own durable is 0.
        let (side_idx, side_time) = leader.state.side_begin();
        assert_eq!(side_idx, LogIndex(5));
        leader.writer.push_side(side_idx, side_time);
        {
            let mut env = te.env();
            leader.kick_writer(&mut raw, &mut env, &mut sink);
        }
        drive_io(&mut leader, &mut raw, &mut te, &mut sink);
        assert!(leader.writer.waits_quorum(WriteLane::File), "Side job must park in Stage::Quorum");
        assert!(!leader.writer.waits_syncfs(WriteLane::File), "Side job does not use Stage::SyncFs");

        te.syncfs.waiting.clear();
        te.sync_wanted = false;
        {
            let mut env = te.env();
            leader.writer_syncfs(&mut raw, (0, term), &mut env, &mut sink);
        }
        assert!(leader.writer.waits_quorum(WriteLane::File));
        assert_eq!(te.syncfs.waiting, vec![g], "writer_syncfs must register group for syncfs_done wakeup while Side waits quorum");
        assert!(te.sync_wanted, "writer_syncfs must arm sync_wanted while Side waits quorum");

        // Once own syncfs lands at index 5, `writer_syncfs` releases Side without re-arming syncfs.
        te.syncfs.waiting.clear();
        te.sync_wanted = false;
        sink.out.clear();
        {
            let mut env = te.env();
            leader.writer_syncfs(&mut raw, (5, term), &mut env, &mut sink);
        }
        assert!(!leader.writer.waits_quorum(WriteLane::File), "Side must leave Stage::Quorum once quorum reaches 5");
        assert!(sink.out.iter().any(|o| matches!(o, Output::Rename { .. })), "released Side must rename into place");
        assert!(te.syncfs.waiting.is_empty(), "released Side must not leave group in syncfs.waiting");
        assert!(!te.sync_wanted, "released Side must not re-arm sync_wanted");
        drive_io(&mut leader, &mut raw, &mut te, &mut sink);

        // 2. `WriteKind::Export` covering index 6 stalls in `Stage::Quorum` while own durable is 5.
        leader.state.apply(LogIndex(6), term, LogTime(2_000), &[], &mut Effects::default());
        leader.state.export_base_begin(unit).expect("export base");
        let export_admin = Admin::ExportLive { group: g, unit, epoch: 1, base: None };
        leader.writer.push_export(unit, export_admin, files::export_path::<Kv>(unit), LogIndex(6));
        {
            let mut env = te.env();
            leader.kick_writer(&mut raw, &mut env, &mut sink);
        }
        drive_io(&mut leader, &mut raw, &mut te, &mut sink);
        assert!(leader.writer.waits_quorum(WriteLane::File), "Export job must park in Stage::Quorum");
        assert!(!leader.writer.waits_syncfs(WriteLane::File), "Export job does not use Stage::SyncFs");

        te.syncfs.waiting.clear();
        te.sync_wanted = false;
        {
            let mut env = te.env();
            leader.writer_syncfs(&mut raw, (5, term), &mut env, &mut sink);
        }
        assert!(leader.writer.waits_quorum(WriteLane::File));
        assert_eq!(te.syncfs.waiting, vec![g], "writer_syncfs must register group for syncfs_done wakeup while Export waits quorum");
        assert!(te.sync_wanted, "writer_syncfs must arm sync_wanted while Export waits quorum");

        // Once own syncfs lands at index 6, `writer_syncfs` releases Export without re-arming syncfs.
        te.syncfs.waiting.clear();
        te.sync_wanted = false;
        sink.out.clear();
        {
            let mut env = te.env();
            leader.writer_syncfs(&mut raw, (6, term), &mut env, &mut sink);
        }
        assert!(!leader.writer.waits_quorum(WriteLane::File), "Export must leave Stage::Quorum once quorum reaches 6");
        assert!(sink.out.iter().any(|o| matches!(o, Output::Rename { .. })), "released Export must rename into place");
        assert!(te.syncfs.waiting.is_empty(), "released Export must not leave group in syncfs.waiting");
        assert!(!te.sync_wanted, "released Export must not re-arm sync_wanted");
    }

    /// A gated leader replaying a stream that was already drained before
    /// `Phase::Serving` must not leave a stale `mark = 0` entry in `outbox`.
    /// When a later entry is sequenced on that stream, its `PeerMsg::Deliveries`
    /// frame must carry the post-replay `acked` mark so a rolled-back
    /// destination raises its applied mark instead of livelocking on `Resume(0)`.
    #[test]
    fn gated_leader_replaying_drained_stream_names_acked_mark_on_next_entry() {
        let g_src = GroupId::in_dc(DcId(1), 1).unwrap();
        let g_dst = GroupId::in_dc(DcId(1), 2).unwrap();
        let stream = StreamKey { src_dc: DcId(1), src_group: g_src, dst_dc: DcId(1), dst_group: g_dst };
        let from = key(1);
        let to_key = (2u64..).map(key).find(|k| k.vshard() != from.vshard()).unwrap();
        let to = KeyAt { key: to_key, dc: DcId(1) };

        let mut te = TestEnv::new(Tune::default());
        te.cfg.sync_on_commit = false;
        te.periodic.set(crate::tests::nid(1), true);
        te.routing
            .set_map(DcId(1), MapEpoch(1), &[(from.vshard(), g_src, MapEpoch(1)), (to_key.vshard(), g_dst, MapEpoch(1))])
            .unwrap();
        te.routing.set_members(g_dst, vec![crate::tests::nid(2)]);

        let now = Mono(1_000_000_000);
        let mut sink = Sink::new(now, 1_000, 1);
        let mut raw = test_raw(g_src);
        let term = raw.raft.term;
        let mut leader = Leader::<Kv>::new(g_src, term, 3, &te.env(), discard_log(), &mut sink);
        leader.start_gated();
        leader.phase = Phase::Replaying;
        leader.set_map(MapEpoch(1), vec![from.vshard()]);
        leader.next_apply = 1;

        let batch_entry = |index: u64, cmds: Vec<KvCmd>| {
            let batch = EntryData::Batch(Batch { time: LogTime(index * 1_000), cmds });
            Entry { index, term, data: to_bytes(&batch).into(), ..Default::default() }
        };

        // Replay earlier leader's log: Activate + Put(from), Debit (seq 1 on
        // `stream`), and DeliveryAck(1) draining `stream`.
        let ack = KvCmd::Ack(plinth_core::cmd::DeliveryAck {
            stream,
            applied: StreamSeq(1),
            epoch: 0,
            bounced: Vec::new(),
            moved: Vec::new(),
        });
        leader.hand_committed(
            vec![
                batch_entry(
                    1,
                    vec![
                        KvCmd::Core(CoreCmd::Move(MoveCmd::Activate { unit: MoveUnit::VShard(from.vshard()), epoch: 1 })),
                        KvCmd::Put { key: from, value: 1, if_version: None },
                    ],
                ),
                batch_entry(2, vec![KvCmd::Debit { from, to, group: Some(g_dst), amount: 1 }]),
                batch_entry(3, vec![ack]),
            ],
            sink.now,
        );
        {
            let mut env = te.env();
            leader.apply(&mut raw, 3, usize::MAX, &mut env, &mut sink);
        }
        assert_eq!(leader.next_apply, 4);
        assert_eq!(leader.state.outbox_acked(stream), StreamSeq(1));
        assert!(leader.state.pending_streams().is_empty(), "stream is drained after replay");

        // Enter `Phase::Serving`, open durability up to 3, pump, and tick past quiet window.
        leader.sweep = None;
        {
            let mut env = te.env();
            leader.serve(&mut env, &mut sink);
            leader.open_durable(&raw, (3, term), &mut env, &mut sink);
            leader.pump(&mut env, &mut sink);
            sink.now = sink.now.plus_ms(outbox::STREAM_QUIET_MS);
            leader.tick(&mut raw, false, &mut env, &mut sink);
        }

        // Now in `Phase::Serving`, sequence entry 2 on `stream` at index 4.
        leader.hand_committed(
            vec![batch_entry(4, vec![KvCmd::Debit { from, to, group: Some(g_dst), amount: 1 }])],
            sink.now,
        );
        sink.peer.clear();
        {
            let mut env = te.env();
            leader.apply(&mut raw, 4, usize::MAX, &mut env, &mut sink);
            leader.open_durable(&raw, (4, term), &mut env, &mut sink);
            leader.pump(&mut env, &mut sink);
        }

        let deliveries: Vec<(StreamSeq, Vec<StreamSeq>)> = sink
            .peer
            .iter()
            .filter_map(|(_, msg)| match msg {
                PeerMsg::Deliveries { stream: s, acked, entries, .. } if *s == stream => {
                    Some((*acked, entries.iter().map(|e| e.seq).collect()))
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            deliveries,
            vec![(StreamSeq(1), vec![StreamSeq(2)])],
            "new entry on previously drained stream must carry acked=1, not stale acked=0"
        );
    }

    /// An in-flight outbox spill read completing while the leader is fenced
    /// must not transmit `PeerMsg::Deliveries` over the network (and for a
    /// held spill read must reset `held_back` to `Idle` without staging
    /// `HeldBack::Read` or arming `requeue_now`). Once the fence lifts, the
    /// stream resumes reading and delivers its spilled entries.
    #[test]
    fn fenced_leader_spill_done_does_not_send_deliveries_or_stage_held() {
        let g1 = GroupId::in_dc(DcId(1), 1).unwrap();
        let g2 = GroupId::in_dc(DcId(1), 2).unwrap();
        let dst_dc = DcId(1);
        let stream = StreamKey { src_dc: DcId(1), src_group: g1, dst_dc, dst_group: g2 };

        let mut te = TestEnv::new(Tune { outbox_ram_cap: 1, ..Tune::default() });
        te.routing.set_map(DcId(1), MapEpoch(1), &[]).unwrap();
        te.routing.set_members(g2, vec![crate::tests::nid(2)]);

        let now = Mono(1_000_000_000);
        let mut sink = Sink::new(now, 1_000, 1);
        let mut raw = test_raw(g1);
        let mut leader = Leader::<Kv>::new(g1, raw.raft.term, 1, &te.env(), discard_log(), &mut sink);
        leader.phase = Phase::Serving;
        leader.state.sh.group_tune.outbox_ram_cap = 1;
        leader.state.sh.outbox.tally.set_cap(1);

        let k_stream = key(1);
        let k_hold = (2u64..).map(key).find(|k| k.vshard() != k_stream.vshard()).unwrap();
        leader.state.sh.outbox.enqueue(key(100), KeyAt { key: k_stream, dc: dst_dc }, Some(g2), plinth_kvtest::KvItem::Refund { amount: 1 }, &mut Vec::new());
        leader.state.sh.outbox.enqueue(key(101), KeyAt { key: k_stream, dc: dst_dc }, Some(g2), plinth_kvtest::KvItem::Refund { amount: 2 }, &mut Vec::new());
        leader.state.sh.outbox.enqueue(key(102), KeyAt { key: k_hold, dc: dst_dc }, None, plinth_kvtest::KvItem::Refund { amount: 3 }, &mut Vec::new());
        let mut fx = Effects::default();
        leader.state.apply(LogIndex(1), 1, LogTime(1_000), &[KvCmd::Core(CoreCmd::Slice(Slice { close: true }))], &mut fx);
        let mut files: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        for f in fx.files.drain(..) {
            files.entry(f.path).or_default().extend_from_slice(&f.bytes);
        }

        // Start a `SpillFor::Stream` read before fencing.
        leader.outbox.track(stream);
        sink.out.clear();
        sink.peer.clear();
        {
            let mut env = te.env();
            leader.pump(&mut env, &mut sink);
        }
        assert!(sink.peer.is_empty(), "spilled stream must read from disk before sending");
        assert!(sink.out.iter().any(|o| matches!(o, Output::Open { .. })), "pump must start a spill read");

        // Complete the in-flight spill read via `on_io` while fenced.
        let mut open: BTreeMap<FileId, String> = BTreeMap::new();
        let mut next_fd = 1u64;
        let mut drive_reads = |leader: &mut Leader<Kv>, raw: &mut Raw, te: &mut TestEnv, sink: &mut Sink<Kv>, fenced: bool| {
            loop {
                let outs = std::mem::take(&mut sink.out);
                let mut progressed = false;
                for out in outs {
                    match out {
                        Output::Open { token, path, .. } => {
                            let res = match files.get(&path) {
                                Some(b) => {
                                    let id = FileId(next_fd);
                                    next_fd += 1;
                                    open.insert(id, path);
                                    Ok((id, b.len() as u64))
                                }
                                None => Err(IoError::NotFound),
                            };
                            let mut env = te.env();
                            env.fenced = fenced;
                            leader.on_io(Input::Opened { token, result: res }, raw, &mut env, sink);
                            progressed = true;
                        }
                        Output::Read { token, file, offset, len } => {
                            let res = match open.get(&file).and_then(|p| files.get(p)) {
                                Some(b) => {
                                    let start = offset as usize;
                                    let end = (start + len as usize).min(b.len());
                                    Ok(b[start..end].to_vec())
                                }
                                None => Err(IoError::NotFound),
                            };
                            let mut env = te.env();
                            env.fenced = fenced;
                            leader.on_io(Input::Read { token, result: res }, raw, &mut env, sink);
                            progressed = true;
                        }
                        _ => {}
                    }
                }
                if !progressed {
                    break;
                }
            }
        };

        drive_reads(&mut leader, &mut raw, &mut te, &mut sink, true);
        assert!(sink.peer.is_empty(), "fenced spill_done must not emit PeerMsg::Deliveries: {:?}", sink.peer);
        assert!(leader.outbox.has_ready(), "fenced spill_done must clear reading and re-ready stream");

        // Once the fence lifts, `pump` resumes reading and emits `Deliveries`.
        {
            let mut env = te.env();
            leader.pump(&mut env, &mut sink);
        }
        drive_reads(&mut leader, &mut raw, &mut te, &mut sink, false);
        let sent_seqs: Vec<StreamSeq> = sink
            .peer
            .iter()
            .filter_map(|(_, msg)| match msg {
                PeerMsg::Deliveries { stream: s, entries, .. } if *s == stream => Some(entries.iter().map(|e| e.seq).collect::<Vec<_>>()),
                _ => None,
            })
            .flatten()
            .collect();
        assert_eq!(sent_seqs, vec![StreamSeq(1), StreamSeq(2)], "unfenced leader must resume and deliver spilled entries");

        // `SpillFor::Held` completing while fenced must reset `held_back` to
        // `Idle` without staging `HeldBack::Read` or setting `requeue_now`.
        te.routing.set_map(DcId(1), MapEpoch(2), &[(k_hold.vshard(), g2, MapEpoch(2))]).unwrap();
        let read = leader
            .state
            .requeue_read(&mut leader.held_turns, |dc, v| te.routing.dest_group(dc, v))
            .expect("held record on disk");
        let records: Vec<Vec<u8>> = read.reads().iter().map(|r| files[&r.path][r.offset as usize..][..r.len as usize].to_vec()).collect();
        leader.held_back = HeldBack::Out;
        leader.requeue_now = false;
        let done = ReadDone { purpose: SpillFor::Held(read), cont: (), reads: Vec::new(), result: Ok(records) };
        {
            let mut env = te.env();
            env.fenced = true;
            leader.spill_done(done, &mut env, &mut sink);
        }
        assert!(matches!(leader.held_back, HeldBack::Idle), "fenced Held spill_done must reset held_back to Idle");
        assert!(!leader.requeue_now, "fenced Held spill_done must not set requeue_now");
    }

    /// `Leader::repair` and `Leader::repair_pass` must not execute `Pace::Pass`
    /// engine repairs while `Leader::unsettled()` is true (e.g. a restored
    /// group whose map is still behind or whose stray vshards have not been
    /// frozen yet), and must run them once the group settles.
    #[test]
    fn repair_pass_does_not_run_while_unsettled() {
        type Timed = plinth_kvtest::KvProbe<true, { plinth_kvtest::DUE }>;
        let g = GroupId::in_dc(DcId(1), 2).unwrap();
        let mut te = TestEnv::new(Tune::default());
        let now = Mono(1_000_000_000);
        let mut sink = Sink::<Timed>::new(now, 1_000, 1);
        let mut raw = test_raw(g);
        let term = raw.raft.term;
        let mut leader = Leader::<Timed>::new(g, term, 1, &te.env_of(), discard_log(), &mut sink);
        let k = key(42);
        let unit = MoveUnit::VShard(k.vshard());
        leader.state.apply(
            LogIndex(2),
            term,
            LogTime(1_000),
            &[
                KvCmd::Core(CoreCmd::Move(MoveCmd::Activate { unit, epoch: 1 })),
                KvCmd::Put { key: k, value: 1, if_version: None },
            ],
            &mut Effects::default(),
        );

        for (map_behind, stray_served) in [(true, false), (false, true)] {
            leader.map_behind = map_behind;
            leader.stray_served = stray_served;
            leader.next_repair = now;
            assert!(leader.unsettled());
            sink.out.clear();
            {
                let mut env = te.env_of();
                leader.repair(&mut raw, &mut env, &mut sink);
                leader.repair_pass(&mut raw, &mut env, &mut sink);
            }
            assert_eq!(leader.repairs, 0, "Pace::Pass repair started while unsettled (map_behind={map_behind}, stray_served={stray_served})");
            assert!(
                !sink.out.iter().any(|o| matches!(o, Output::Open { path, .. } if path == plinth_kvtest::PROBE_PATH)),
                "Pace::Pass repair issued disk read while unsettled (map_behind={map_behind}, stray_served={stray_served})"
            );
            assert_eq!(leader.next_repair, now, "unsettled repair must not advance next_repair");
        }

        // Once settled, `repair` runs `repair_pass` immediately and starts the probe read.
        leader.map_behind = false;
        leader.stray_served = false;
        assert!(!leader.unsettled());
        sink.out.clear();
        {
            let mut env = te.env_of();
            leader.repair(&mut raw, &mut env, &mut sink);
        }
        assert_eq!(leader.repairs, 1, "Pace::Pass repair should run once settled");
        assert!(
            sink.out.iter().any(|o| matches!(o, Output::Open { path, .. } if path == plinth_kvtest::PROBE_PATH)),
            "settled repair should issue probe read"
        );
    }
}
