//! The simulated world: event queue, clock, nodes, disks, network, faults.
//!
//! Everything happens through one priority queue ordered by (time, seq),
//! and every random choice comes from one ChaCha RNG, so a seed fully
//! determines a run. Only ordered maps are iterated.

use crate::disk::{SimDisk, EOPNOTSUPP};
use crate::helper::{HelperState, MemberChange, SimMove, SimRestore, SimStray};
use crate::history::{ActiveSample, AllowedLoss, History, Violation};
use plinth_core::engine::EngineFiles;
use plinth_core::control::{DiskSpace, ToEngine};
use plinth_core::config::{EngineConfig, FollowerApply, Tune, Voters, MEMORY_MIB_MIN};
use plinth_core::io::{ConnId, Input, IoError, Listener, Machine, Output, Token};
use plinth_core::{Key, DcId, DirEpoch, GroupId, LeftKey, LogIndex, LogTime, MapEpoch, Mono, MoveUnit, NodeId, VShardId};
use plinth_core::request::CoreRequest;
use plinth_wire::{FeedAnswer, Wire};
use std::fmt::Debug;
pub use crate::clients::{Client, Op, Retry};
pub use extra::Extra;
use extra::draw_drift;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};

/// The engine a simulation runs, besides its machine: its files (for the
/// fake helper's block jobs) and its client workload. The harness carries
/// the workload's requests (`crate::clients`) and the engine makes them,
/// records their outcomes and judges the records with its checkers. Every
/// call is static; the harness keeps the one rng and calls them at fixed
/// points, so a seed still fixes the run.
pub trait SimEngine: Sized {
    /// The engine's file code (block jobs, export files, side parts).
    type Files: EngineFiles;
    /// A client request.
    type Request: Wire + Clone;
    /// A reply.
    type Reply: Wire;
    /// A refusal kept for a timeout report.
    type Error: Debug;
    /// Why an operation runs: the workload (`WORKLOAD`) or a final read.
    type Purpose;
    /// What the workload knows across clients.
    type Work: Default;
    /// One recorded operation (`History::ops`).
    type Record;
    /// One key's final reads (`History::finals`).
    type Final;

    /// The purpose of a workload operation.
    const WORKLOAD: Self::Purpose;

    /// The request every new client connection sends first, unanswered
    /// by the sim (`CoreRequest::Hello` for an engine with a wire
    /// version); `None`: nothing.
    fn hello() -> Option<Self::Request> {
        None
    }

    /// The next workload request (the harness checks the client has one
    /// left).
    fn next_request<M: SimMachine>(w: &mut World<M, Self>) -> Self::Request;
    /// The key a request routes by; `None`: the request is not sent.
    fn key_of(request: &Self::Request) -> Option<Key>;
    /// True for a read any voter may answer (a follower read), when the
    /// group's followers apply.
    fn is_read(_request: &Self::Request) -> bool {
        false
    }
    /// A refusal the client acts on (the error kept, and what to do), or
    /// `None` for an answer.
    fn refused(reply: &Self::Reply) -> Option<(Self::Error, Retry)>;
    /// True for a final read's purpose (not the workload's).
    fn is_final(purpose: &Self::Purpose) -> bool;
    /// Record workload operation `id`, ended with `reply` (`None`: not
    /// known).
    fn record<M: SimMachine>(w: &mut World<M, Self>, id: u64, op: Op<Self>, reply: Option<Self::Reply>);
    /// Start the final reads (the workload, moves and member changes are
    /// over); call `World::finish` after the last.
    fn start_final_reads<M: SimMachine>(w: &mut World<M, Self>);
    /// A final read ended with `reply` (`None`: it timed out).
    fn final_step<M: SimMachine>(w: &mut World<M, Self>, op: Op<Self>, reply: Option<Self::Reply>);
    /// True if no workload write to or from key `b` is in flight (a home
    /// move takes only idle keys).
    fn key_idle<M: SimMachine>(w: &World<M, Self>, b: Key) -> bool;
    /// Put the recorded operations in their final order.
    fn finish(h: &mut History<Self::Record, Self::Final>);
    /// Every checker over a finished run.
    fn check(h: &History<Self::Record, Self::Final>) -> Vec<Violation>;
    /// The checkers no allowed loss excuses (`RunResult::allowed`): what
    /// losing a sync window cannot cause, such as one stream entry applied
    /// twice. A lossy rescue (`History::lossy_rescue`) can cause more, which
    /// they leave out then. Not part of `check`. None by default.
    fn check_exact(_h: &History<Self::Record, Self::Final>) -> Vec<Violation> {
        Vec::new()
    }
    /// Split `check`'s findings into failures and those an allowed loss
    /// explains (`RunResult::allowed`); called only after one. By default
    /// every finding but an unallowed lost commit is explained.
    fn split_allowed(h: &History<Self::Record, Self::Final>, found: Vec<Violation>) -> (Vec<Violation>, Vec<Violation>) {
        found.into_iter().partition(|v| h.lost_commits.contains(v))
    }
    /// Every key (key) the workload touches.
    fn keys(cfg: &SimConfig) -> Vec<Key>;
    /// The letter export object keys give a key of `kind` (`None`: the
    /// kind's number).
    fn kind_letter(kind: u8) -> Option<char>;
    /// A core request as the engine's request; `None` (the default): the
    /// engine does not take them, and the run has no feed reader.
    fn core_request(_request: CoreRequest) -> Option<Self::Request> {
        None
    }
    /// A `ReadFeed` reply: its chunks, redirects and rewinds, or what to
    /// do about a refusal.
    fn feed_answer(_reply: Self::Reply) -> Result<FeedAnswer, Retry> {
        Err(Retry::No)
    }
    /// A `FeedInfo` reply (the feed relay's ask), or what to do instead.
    fn feed_info_answer(_reply: Self::Reply) -> Result<plinth_wire::FeedInfoAnswer, Retry> {
        Err(Retry::No)
    }
    /// One feed entry (its bytes and attachments): the unit it is about,
    /// the value that orders the unit's states (higher is newer) and the
    /// state, as its final read would show it. `None`: not readable.
    fn feed_entry(_bytes: &[u8], _attached: &[&[u8]]) -> Option<(Key, u64, Self::Final)> {
        None
    }
    /// True if a unit's state from the feed equals its final read.
    fn feed_matches(_state: &Self::Final, _read: &Self::Final) -> bool {
        false
    }
    /// True if a final read shows a unit no change ever reached (so the
    /// feed has nothing of it).
    fn feed_untouched(_read: &Self::Final) -> bool {
        true
    }
}

/// What the simulator needs from an engine besides `Machine`.
pub trait SimMachine: Machine {
    /// (group, vshard) pairs this machine serves as leader with the vshard
    /// `Active` in that group's log.
    fn debug_active(&self) -> Vec<(GroupId, VShardId)>;
    /// Whether `group` holds `v` in any status, if this machine leads it.
    fn debug_holds(&self, _group: GroupId, _v: VShardId) -> Option<bool> {
        None
    }
    /// Unfinished delivery streams and held keys of the groups this machine
    /// leads.
    fn debug_deliveries(&self) -> usize {
        0
    }
    /// Busy delivery streams, one line each, for `--trace` notes.
    fn debug_streams(&self) -> Vec<String> {
        Vec::new()
    }
    /// Every running group's Raft view (leader completeness checker).
    fn debug_raft(&self) -> Vec<(GroupId, RaftView)> {
        Vec::new()
    }
    /// Applied non-joint voters of `group` on this machine.
    fn debug_voters(&self, _group: GroupId) -> Vec<NodeId> {
        Vec::new()
    }
    /// The term of `group`'s entry at `index`, if this machine holds it.
    fn debug_term(&self, _group: GroupId, _index: u64) -> Option<u64> {
        None
    }
    /// `SimConfig::evict_stress`: drop every clean unit from RAM; the
    /// RAM cache's (loads, evictions, violations) so far.
    fn debug_evict(&mut self) -> (u64, u64, u64) {
        (0, 0, 0)
    }
    /// Feed asks held (in flight or parked), for the feed relay's check.
    fn debug_feed_asks(&self) -> usize {
        0
    }
    /// Group and path of each upload not verified in this machine's DC yet.
    fn debug_uploads_waiting(&self) -> Vec<(GroupId, String)> {
        Vec::new()
    }
    /// Spare follower copies given up and built again (`Group::copy_give_ups`).
    fn debug_copy_give_ups(&self) -> (u64, u64) {
        (0, 0)
    }
    /// What this machine's tables of other DCs evicted, and the bounces
    /// they learned from, since it started.
    fn debug_learned_counts(&self) -> plinth_node::LearnedCounts {
        plinth_node::LearnedCounts::default()
    }
    /// True if followers may apply (`Admin::SetFollowers`): engines whose
    /// units leave RAM keep the log only on followers.
    fn followers_may_apply(&self) -> bool {
        true
    }
}

/// A member's Raft state as the checkers see it.
pub use plinth_node::RaftView;

/// The highest entry a leader of a group reported committed.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Committed {
    index: u64,
    /// The entry's term.
    term: u64,
    /// The term of the leader that reported it: every leader of a later
    /// term must hold the entry.
    leader_term: u64,
    /// When the checker first saw it committed.
    at: u64,
}

/// A crashed node comes back within this.
const RESTART_MAX_MS: u64 = 3_000;

/// A sync's own time beyond the sync period (a write and an fdatasync of
/// the sim disk take at most about 2 ms).
const SYNC_LATENCY_MS: u64 = 5;

/// How long before the checker sees an entry committed its copies may be
/// written (replication, slow links); more with some faults
/// (`Extra::commit_lag_ms`).
const COMMIT_SEEN_MS: u64 = 100;

/// Builds a machine from its config and a seed.
pub type Factory<M> = Box<dyn Fn(EngineConfig, u64) -> M>;

/// Settings of one run.
#[derive(Clone, Debug)]
pub struct SimConfig {
    /// The seed every random choice comes from.
    pub seed: u64,
    /// DCs (1 or more). Keys are homed round robin over the DCs; sends
    /// between keys of different DCs cross the WAN.
    pub dcs: u16,
    /// Engine processes per DC (one per simulated server).
    pub nodes: usize,
    /// Raft groups per DC (members spread over the DC's nodes, at most
    /// `voters` each). Group ids are unique across DCs.
    pub groups: u32,
    /// Keys of the workload's first set (ids 1..=keys; the engine's
    /// `SimEngine::keys` says what they are).
    pub keys: u64,
    /// Keys of the workload's second set (ids 1..=second_keys).
    pub second_keys: u64,
    /// Concurrent simulated clients.
    pub clients: usize,
    /// Operations per client.
    pub ops_per_client: usize,
    /// Inject faults.
    pub faults: bool,
    /// Most nodes crashed or cut off (partitioned) at once. 2 lets a
    /// group lose its quorum and lets two members crash together.
    pub max_out: usize,
    /// `sync_on_commit` of every engine; `None` draws it per seed. Both
    /// modes get power losses, of one member and of two together; with
    /// periodic sync only the second may lose acknowledged writes, and the
    /// leader completeness checker allows only that.
    pub sync_on_commit: Option<bool>,
    /// Voters per group, and every engine's `voters`. Never drawn from the
    /// seed, so 3-voter runs replay unchanged. With 1 there are no member
    /// changes (a lone voter cannot be replaced) and every engine syncs on
    /// commit (`draw_sync`; the engine refuses periodic sync).
    pub voters: Voters,
    /// Memory budget of every engine in MiB (the engine refuses less than
    /// `MEMORY_MIB_MIN`, the default).
    pub memory_mib: u64,
    /// Move vshards between groups and key homes between DCs during the
    /// run (vshard moves need >= 2 groups in a DC, home moves >= 2 DCs).
    pub moves: bool,
    /// Most moves (vshard and home) per run.
    pub max_moves: u32,
    /// Change group members during the run (remove a voter, add it back).
    pub members: bool,
    /// Longest workload phase, in simulated ms.
    pub duration_ms: u64,
    /// Quiet time after faults stop, before final reads.
    pub settle_ms: u64,
    /// Stop after this many events (a livelock guard).
    pub max_events: u64,
    /// Engine tunables.
    pub tune: Tune,
    /// Crash at these durable steps, in order (the crash-point sweep).
    pub crash_at: Vec<crate::crash::CrashAt>,
    /// After every event each leader drops every clean unit from RAM, so
    /// an engine with a RAM cache (`Unit::EVICT`) reads units back all the
    /// time.
    pub evict_stress: bool,
    /// Files put on every node's disk before the run (path, bytes).
    pub disk_files: Vec<(String, Vec<u8>)>,
    /// Follow every group's applied-change feed with a reader and check
    /// it (`world::feed`), if the engine serves it.
    pub feed: bool,
    /// With `feed`: several readers, all through one feed relay
    /// (`plinth_feedrelay`, `world::relay`), which reads each group from
    /// its leader once and old positions from S3.
    pub relay: bool,
    /// Share of engine uploads the fake helper refuses as its queue were
    /// full (the engine sends them again).
    pub upload_refusals: f64,
    /// With faults: a DC's first front door (its first node, which every
    /// other DC asks first) crashes now and then, on top of the random
    /// faults.
    pub door_faults: bool,
    /// With faults: global discovery goes down now and then for a few
    /// seconds (`discovery_down`): DCs already known keep working.
    pub discovery_outages: bool,
    /// Every group's follower apply setting (`Admin::SetFollowers`);
    /// `None` draws one per group, and maybe a switch during the run, per
    /// seed (`World::drive_followers`). With a setting other than `Off`
    /// clients send some reads to any voter. `Off` (the default) runs as
    /// before follower reads, event for event.
    pub followers: Option<FollowerApply>,
    /// Read-only engines per DC, after every DC's voting nodes: they hold
    /// read replicas only. With some, each 3-voter group draws 0 to
    /// `readers` replicas per seed (and maybe a change during the run),
    /// and clients send some reads to them. 0 (the default) runs as
    /// before read replicas, event for event.
    pub readers: usize,
    /// Longest pause of a client between two operations, in ms (0: none).
    pub think_ms: u64,
    /// Operations each client makes once faults have stopped and the
    /// cluster settled, before the final reads: one without an answer is a
    /// stuck group (`History::stuck`). 0: none.
    pub probe_ops: usize,
    /// Share of the attempts sent to any voter, not to the leader the client
    /// knows (0, the default: none), as by clients that just started: they
    /// find a new leader while others still ask the old one.
    pub stray: f64,
    /// Faults beyond the default plan (`world::extra`), all off by default.
    pub extra: Extra,
}

impl Default for SimConfig {
    fn default() -> Self {
        Self {
            seed: 1,
            dcs: 2,
            nodes: 3,
            groups: 2,
            keys: 16,
            second_keys: 4,
            clients: 4,
            ops_per_client: 60,
            faults: true,
            max_out: 2,
            sync_on_commit: None,
            voters: Voters::THREE,
            memory_mib: MEMORY_MIB_MIN,
            moves: true,
            max_moves: 6,
            members: true,
            duration_ms: 60_000,
            settle_ms: 10_000,
            max_events: 50_000_000,
            // Small reindex trigger and block sizes: blocks form, seal pages
            // and fold again many times in a run, racing moves and faults.
            tune: Tune {
                slice_ms: 1_000,
                cache_entries: 20,
                snapshot_interval_ms: 5_000,
                reindex_runs: 4,
                reindex_ms: 10_000,
                block_head_max: 4096,
                block_page_max: 1024,
                // Dead block files go within a run (the default waits
                // 10 min), and floor keys reindex soon after their runs.
                gc_grace_ms: 2_000,
                warm_hold_ms: 5_000,
                // Links to other DCs close when idle within a run, so
                // closing and opening them again is exercised.
                learned_idle_ms: 1_500,
                // Above the longest restart and partition (3 s each), so
                // one power loss never lets a member vote before it caught
                // up; short enough that a double power loss heals inside
                // the settle time.
                lost_tail_grace_ms: 4_000,
                // Spare copies starved for a while (`NodeSlot::starved_until`)
                // give up within a run.
                follower_give_up_ms: 3_000,
                ..Tune::default()
            },
            crash_at: Vec::new(),
            evict_stress: false,
            disk_files: Vec::new(),
            feed: false,
            relay: false,
            upload_refusals: 0.0,
            door_faults: false,
            discovery_outages: false,
            followers: Some(FollowerApply::Off),
            readers: 0,
            think_ms: 20,
            probe_ops: 0,
            stray: 0.0,
            extra: Extra::default(),
        }
    }
}

/// Blocks a run made and used (proof that seeds exercise them).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BlockStats {
    /// Reindex jobs the sim helpers finished (a block file stored, the swap asked for).
    pub jobs: u64,
    /// Keys whose slice runs the sim helpers carried into a job's file
    /// as they are.
    pub carried: u64,
    /// Swaps (`IndexMerge`) the engines applied.
    pub swaps: u64,
    /// Engine reads from block files.
    pub reads: u64,
    /// Local files GC removed (dead block files and covered warm
    /// segments, once per node holding a copy).
    pub dropped: u64,
    /// Block files GC removed as dead (no byte of them used: emptied by
    /// reindexing or compaction), once per file.
    pub freed: u64,
    /// History files damaged on a node's disk.
    pub damaged: u64,
    /// Files an engine named as damaged (a file more than once).
    pub named: u64,
    /// Damaged files replaced by S3's copy.
    pub healed: u64,
    /// Damaged files S3 had no copy of: the engine was told.
    pub not_healed: u64,
    /// Objects S3 lost.
    pub lost: u64,
    /// Of those, stored again from a member's copy.
    pub stored_again: u64,
    /// Old snapshots deleted from S3.
    pub pruned: u64,
}

/// Simulated time of the Unix epoch offset used for wall clocks.
pub const WALL_BASE_MS: u64 = 1_765_000_000_000;
const MS: u64 = 1_000_000;
/// A restored group lets go of vshards that are another's within this time.
const LET_GO_MAX: u64 = 5_000 * MS;
/// Extra one-way delay between DCs, in ms (a range).
const WAN_MS: std::ops::Range<u64> = 5..30;
/// Home move rule 1: after a home move ends, its key stays quiet this long
/// (the grace G: the application's directory caches are younger).
pub(crate) const HOME_MOVE_GRACE_MS: u64 = 5_000;

/// One endpoint of a simulated TCP connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum End {
    /// An engine.
    Node(usize),
    /// A node's fake helper.
    Helper(usize),
    /// A simulated client.
    Client(usize),
    /// A feed reader's connection for a group.
    Feed(usize, GroupId),
    /// One of the feed relay's connections to a node.
    Relay,
}

/// One direction-owner of a connection. Each connection is two links.
#[derive(Clone, Debug)]
pub(crate) struct Link {
    /// Who reads from this link.
    pub owner: End,
    /// Owner's node incarnation when the link was made (nodes and helpers).
    pub inc: u64,
    /// The other side.
    pub peer: u64,
    /// The owner may still send.
    pub open: bool,
    /// The owner has been told the link closed.
    pub closed_seen: bool,
    /// Data to this owner is delivered no earlier than this (FIFO).
    pub next_at: u64,
}

/// Something scheduled to happen.
#[derive(Clone, Debug)]
pub(crate) enum Event {
    /// An input for a node, valid only for that incarnation.
    Input { node: usize, inc: u64, input: Input },
    /// A node's timer, due at `at` of the node's own clock.
    Timer { node: usize, inc: u64, token: Token, at: Mono },
    /// A disk operation of a node completes: its effect lands now, then
    /// the node learns it (valid only for that incarnation).
    Disk { node: usize, inc: u64, id: u64 },
    /// Bytes (or, with `None`, a close) arriving at the owner of `conn`.
    Net { conn: u64, data: Option<Vec<u8>> },
    /// A crashed node comes back.
    Restart { node: usize },
    /// A helper (re)connects to its engine.
    HelperConnect { node: usize },
    /// A client starts its next operation.
    ClientNext { client: usize },
    /// Retry an operation's attempt.
    OpRetry { op: u64, attempt: u32 },
    /// An attempt got no answer in time.
    OpTimeout { op: u64, attempt: u32 },
    /// Inject the next fault.
    Fault,
    /// Undo a fault.
    Heal(Heal),
    /// The next door fault or discovery outage (`SimConfig::door_faults`,
    /// `discovery_outages`).
    ScaleFault,
    /// The next fault of `SimConfig::extra`.
    ExtraFault,
    /// Global discovery comes back.
    DiscoveryUp,
    /// Sample active vshards.
    Sample,
    /// Drive admin steps (bootstrap, moves).
    AdminTick,
    /// Faults stop; the cluster heals.
    EndFaults,
    /// Final reads start.
    FinalReads,
    /// A syncfs of a node was issued (disk operation `id`): while it is
    /// still in flight, its crash point (`Point::LogSyncFsInFlight`).
    SyncFsIssued { node: usize, inc: u64, id: u64 },
    /// The feed reader asks for a group's next records (its `ask`-th).
    FeedAsk { reader: usize, group: GroupId, ask: u64 },
    /// The feed reader's ask got no answer in time.
    FeedTimeout { reader: usize, group: GroupId, ask: u64 },
    /// A second feed reader starts from every group's start.
    FeedOver,
    /// An S3 answer reaches the feed relay.
    RelayIn(Box<plinth_feedrelay::In>),
    /// The feed relay's clock ticks (its waits end).
    RelayTick,
    /// The feed reader drains after the final reads.
    FeedDrain,
    /// A node has spare time (`Machine::idle`; valid only for that
    /// incarnation).
    Idle { node: usize, inc: u64 },
}

/// A fault to undo.
#[derive(Clone, Debug)]
pub(crate) enum Heal {
    /// Reconnect these pairs of nodes (one partition's cuts); the nodes
    /// it counted as cut off.
    Partition(Vec<(usize, usize)>, Vec<usize>),
    /// Speed a slow node up again.
    Slow(usize),
    /// Speed a node's syncs up again (`Extra::slow_sync_ms`).
    SlowSync(usize),
    /// A node's disk has room again.
    Room(usize),
}

#[derive(Debug)]
struct Scheduled {
    at: u64,
    seq: u64,
    event: Event,
}

impl PartialEq for Scheduled {
    fn eq(&self, o: &Self) -> bool {
        (self.at, self.seq) == (o.at, o.seq)
    }
}
impl Eq for Scheduled {}
impl PartialOrd for Scheduled {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Scheduled {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        (self.at, self.seq).cmp(&(o.at, o.seq))
    }
}

/// One simulated server.
pub(crate) struct NodeSlot<M> {
    pub machine: Option<M>,
    pub inc: u64,
    pub disk: SimDisk,
    pub config: EngineConfig,
    /// Monotonic clock = sim time + offset (machines boot at different times),
    /// at the node's own rate (`NodeSlot::mono`).
    pub mono_offset: u64,
    /// How much faster (or slower) its clock runs, in parts per million.
    pub drift_ppm: i64,
    /// Time its clock stood still (`Extra::freeze_ms`), in ns.
    pub frozen_ns: u64,
    /// It handles nothing before this (sim ns): the process or the whole
    /// machine stands still (`Extra::pause_ms`, `freeze_ms`).
    pub paused_until: u64,
    /// Its syncs take up to this much longer (`Extra::slow_sync_ms`), ns.
    pub slow_sync_ns: u64,
    /// The room on its disk, as its helper tells the engine.
    pub room: DiskSpace,
    /// History files of its disk damaged, less the times its engine ended
    /// over one after the faults did.
    pub damaged: u64,
    /// Wall clock skew in ms: bounded, and it moves (backwards too) only by
    /// `Extra::wall_step_ms`.
    pub wall_skew_ms: i64,
    /// When a wrong wall clock was last set right.
    pub wall_right_at: Option<u64>,
    /// Extra network delay while slow.
    pub slow_ns: u64,
    /// Disk operations submitted and not completed, by id.
    pub pending: BTreeMap<u64, PendingIo>,
    /// An `Event::Idle` is scheduled for this incarnation.
    pub idle_armed: bool,
    /// No spare time before this (sim ns): a spell at peak load, so spare
    /// follower copies go stale, give up and are built again later.
    pub starved_until: u64,
}

/// A disk operation in flight. Its effect lands when it completes (a
/// kernel runs it some time before the completion), so operations in
/// flight together land in any order, as io_uring may run them.
#[derive(Clone, Debug)]
pub(crate) struct PendingIo {
    token: Token,
    op: IoOp,
}

/// What a pending disk operation does. File operations hold the inode
/// their file id named at submission (or the submission's error): the
/// kernel keeps the file alive for an operation in flight.
#[derive(Clone, Debug)]
enum IoOp {
    Open { path: String, create: bool },
    Write { inode: Result<u64, IoError>, offset: u64, data: Vec<u8>, path: Option<String> },
    /// `fail`: an injected "not supported" answer (faults on).
    Allocate { inode: Result<u64, IoError>, fail: bool },
    Sync { inode: Result<u64, IoError>, path: Option<String> },
    Read { inode: Result<u64, IoError>, offset: u64, len: u32 },
    Remove { path: String },
    RemoveDir { path: String },
    Rename { from: String, to: String },
    SyncDir { path: String },
    /// Periodic mode's syncfs: at completion every write up to `mark` (the
    /// disk's writes completed at issue) becomes durable.
    SyncFs { mark: u64 },
}

impl IoOp {
    /// The crash-point view of a durable operation: what it does and the
    /// path it acts on (a rename's target). `None` for reads, plain opens
    /// and reservations.
    fn durable(&self) -> Option<(crate::crash::DiskOp, String)> {
        use crate::crash::DiskOp;
        match self {
            IoOp::Open { path, create: true } => Some((DiskOp::Create, path.clone())),
            IoOp::Write { path, .. } => Some((DiskOp::Write, path.clone().unwrap_or_default())),
            IoOp::Sync { path, .. } => Some((DiskOp::Sync, path.clone().unwrap_or_default())),
            IoOp::Remove { path } | IoOp::RemoveDir { path } => Some((DiskOp::Remove, path.clone())),
            IoOp::Rename { to, .. } => Some((DiskOp::Rename, to.clone())),
            IoOp::SyncDir { path } => Some((DiskOp::SyncDir, path.clone())),
            // It syncs the log writes (the only ones periodic mode leaves
            // unsynced): the log's point.
            IoOp::SyncFs { .. } => Some((DiskOp::SyncFs, "log".to_string())),
            IoOp::Open { create: false, .. } | IoOp::Allocate { .. } | IoOp::Read { .. } => None,
        }
    }
}

/// Carry out a pending operation on `disk`; the input that reports it.
fn complete_io(disk: &mut SimDisk, p: PendingIo) -> Input {
    let token = p.token;
    match p.op {
        IoOp::Open { path, create } => Input::Opened { token, result: disk.open(&path, create) },
        IoOp::Write { inode, offset, data, .. } => Input::Written { token, result: inode.and_then(|n| disk.write_inode(n, offset, &data)) },
        IoOp::Allocate { inode, fail } => {
            let mut result = inode.and_then(|n| disk.allocate_inode(n));
            // A failed reservation must be harmless.
            if result.is_ok() && fail {
                result = Err(IoError::Os(EOPNOTSUPP));
            }
            Input::Allocated { token, result }
        }
        IoOp::Sync { inode, .. } => Input::Synced { token, result: inode.and_then(|n| disk.sync_inode(n)) },
        IoOp::Read { inode, offset, len } => Input::Read { token, result: inode.and_then(|n| disk.read_inode(n, offset, len)) },
        IoOp::Remove { path } => Input::Done { token, result: disk.remove(&path) },
        IoOp::RemoveDir { path } => Input::Done { token, result: disk.remove_dir(&path) },
        IoOp::Rename { from, to } => Input::Done { token, result: disk.rename(&from, &to) },
        IoOp::SyncDir { path } => Input::Done { token, result: disk.sync_dir(&path) },
        IoOp::SyncFs { mark } => {
            disk.syncfs(mark);
            Input::Synced { token, result: Ok(()) }
        }
    }
}

/// The whole simulated cluster.
pub struct World<M, E: SimEngine> {
    /// The run's settings.
    pub cfg: SimConfig,
    /// The one rng every random choice comes from.
    pub rng: ChaCha8Rng,
    /// The simulated clock, in ns.
    pub now: u64,
    seq: u64,
    queue: BinaryHeap<Reverse<Scheduled>>,
    factory: Factory<M>,
    pub(crate) nodes: Vec<NodeSlot<M>>,
    /// `SimConfig::evict_stress`: the most RAM-cache (loads, violations)
    /// any node had at once.
    pub cache_seen: (u64, u64),
    /// `SimMachine::debug_learned_counts` of every machine that crashed,
    /// summed (`learned_counts` adds the running ones).
    learned_gone: plinth_node::LearnedCounts,
    /// `SimMachine::debug_copy_give_ups` of every machine that crashed.
    give_ups_gone: (u64, u64),
    pub(crate) links: BTreeMap<u64, Link>,
    next_conn: u64,
    next_io: u64,
    /// Pairs of nodes (lower index first) that cannot talk, with how many
    /// partitions cut each.
    pub(crate) cuts: BTreeMap<(usize, usize), u32>,
    /// Nodes a partition cut off (from all, or from some nodes), with how
    /// many partitions count each: they count toward `max_out`.
    cut_off: BTreeMap<usize, u32>,
    /// One-way silences (`Extra::stall_ms`): what node `.0` sends node `.1`
    /// arrives no earlier than this (sim ns).
    stalls: BTreeMap<(usize, usize), u64>,
    pub(crate) helpers: Vec<HelperState>,
    /// Simulated S3: key -> bytes.
    pub(crate) s3: BTreeMap<String, Vec<u8>>,
    /// The oldest whole snapshot S3 kept of each group whose older ones were
    /// deleted (`prune_stored`): the real helper's oldest base.
    pub(crate) oldest_base: BTreeMap<GroupId, LogIndex>,
    /// Each DC's etcd map: vshard -> (group, entry epoch).
    pub(crate) maps: BTreeMap<DcId, BTreeMap<VShardId, (GroupId, MapEpoch)>>,
    /// group -> voter node indexes (all in the group's DC).
    pub(crate) groups: BTreeMap<GroupId, Vec<usize>>,
    /// Voters removed from `World::groups` that have not since been re-added
    /// to `World::groups`, mapped to the highest `commit` index known at removal.
    removed_voters: BTreeMap<(GroupId, usize), u64>,
    /// The feed readers (`SimConfig::feed`): one, or `relay::READERS`
    /// through the relay.
    pub(crate) feeds: Vec<feed::FeedReader<E::Final>>,
    /// The readers drain since (the final reads are done).
    feed_drain_since: Option<u64>,
    /// The feed relay the readers ask (`SimConfig::relay`).
    relay: Option<relay::SimRelay>,
    /// group -> its DC.
    pub(crate) group_dc: BTreeMap<GroupId, DcId>,
    /// The directory: each key's home DC and entry epoch.
    pub homes: BTreeMap<Key, (DcId, DirEpoch)>,
    /// Each DC's etcd: the keys noted as gone to another DC.
    pub(crate) left: BTreeMap<(DcId, Key), LeftKey>,
    /// This seed's `sync_on_commit` (drawn or pinned), if every engine
    /// keeps it; false if they change it (`Extra::sync_changes`).
    pub(crate) sync_on_commit: bool,
    /// The engines' memory budget in MiB.
    pub(crate) memory_mib: u64,
    pub(crate) clients: Vec<Client>,
    /// What the engine's workload knows.
    pub work: E::Work,
    /// Operations in flight.
    pub ops: BTreeMap<u64, Op<E>>,
    pub(crate) next_op: u64,
    /// What happened, for the checkers.
    pub history: History<E::Record, E::Final>,
    /// Block activity, for the seed's result line.
    pub(crate) blocks: BlockStats,
    /// Crash points reached.
    pub(crate) points: crate::crash::Tally,
    pub(crate) moving: Option<SimMove>,
    /// The map epoch before the move whose export of a unit a node's
    /// engine answered last (it names the upload).
    pub(crate) export_epochs: BTreeMap<(usize, MoveUnit), u64>,
    /// The restore of a 1-voter group in progress (the scripted tests
    /// start it).
    pub(crate) restoring: Option<SimRestore>,
    /// The steps that take vshards from restored groups that no longer own
    /// them.
    pub(crate) letting_go: BTreeMap<(GroupId, VShardId), SimStray>,
    /// 1-voter groups restored, each with the group it was restored as.
    pub(crate) restored: BTreeMap<GroupId, GroupId>,
    /// Keys whose home move ended, with the time their quiet window ends
    /// (rule 1; while the move runs its key is quiet too: `home_quiet`).
    pub quiet_until: BTreeMap<Key, u64>,
    pub(crate) moves_done: u32,
    /// The longest pause of a committed vshard move, frozen to active (ms).
    pub(crate) move_pause_max_ms: u64,
    pub(crate) member_change: Option<MemberChange>,
    pub(crate) member_changes_done: u32,
    pub(crate) planner: copies::SimPlanner,
    /// When the next engine gets to three voters per group (`Extra::grows`).
    grows_at: u64,
    /// When final reads were first due (they wait, bounded, for a move or
    /// member change to finish).
    pub(crate) final_due: Option<u64>,
    /// Since when they wait for deliveries only.
    pub(crate) deliveries_due: Option<u64>,
    /// When the faults ended.
    ended_at: Option<u64>,
    pub(crate) tasks: Vec<crate::helper::AdminTask>,
    pub(crate) activation_added: bool,
    /// Files whose S3 object was lost (`lose_object`).
    pub(crate) lost: BTreeSet<String>,
    pub(crate) faults_on: bool,
    /// The global discovery etcd cannot be read: lookups answer nothing.
    pub(crate) discovery_down: bool,
    pub(crate) finished: bool,
    /// No new workload operations start (faults ended).
    pub(crate) closed: bool,
    /// The probe operations run (`SimConfig::probe_ops`).
    pub(crate) probing: bool,
    /// They ran: the final reads come next.
    pub(crate) probed: bool,
    last_active: Vec<(NodeId, DcId, GroupId, VShardId)>,
    /// Since when a restored group serves a vshard that is another's.
    strays: BTreeMap<(GroupId, VShardId), u64>,
    /// Leader completeness: the highest committed entry seen per group.
    committed: BTreeMap<GroupId, Committed>,
    /// Monotonic high-water commit index seen per group (never cleared or
    /// lowered on allowed losses or rescues): bounds feed records.
    max_committed: BTreeMap<GroupId, u64>,
    /// Keys whose home move into a group ended: the group, and what a leader
    /// of it had reported committed by then.
    came: BTreeMap<Key, (GroupId, LogIndex)>,
    /// Per node: when it lost power.
    power_losses: Vec<Vec<u64>>,
    /// Voters that lost power and have not caught up with a leader since
    /// (`RaftView::guarded`): when they lost it.
    pub(crate) behind: BTreeMap<(GroupId, usize), Vec<u64>>,
    /// Power losses of two voters of a group, the second while the first
    /// was `behind`: when each was.
    double_losses: BTreeMap<GroupId, Vec<(u64, u64)>>,
    /// Groups a member of which counted a guard expiry
    /// (`GroupStatus::tail_unguarded`).
    unguarded: BTreeSet<GroupId>,
    /// The latest batch time seen of each group, and when it was first seen.
    times: BTreeMap<GroupId, (LogTime, u64)>,
    /// The latest term a leader of each group was seen in, and since when.
    led_since: BTreeMap<GroupId, (u64, u64)>,
    /// `SimConfig::followers`: the settings still to give, by when
    /// (drawn once the groups are up).
    pub(crate) follower_plan: Option<Vec<(u64, GroupId, FollowerApply)>>,
    /// Reads a member other than the leader answered (follower reads).
    pub(crate) follower_reads: u64,
    /// `SimConfig::readers`: replica counts still to give, by when (drawn
    /// once the groups are up).
    pub(crate) replica_plan: Option<Vec<(u64, GroupId, u8)>>,
    /// The replica change running (one at a time, never with a member
    /// change).
    pub(crate) replica_change: Option<crate::helper::ReplicaChange>,
    /// Each group's read replicas (node indexes) once added.
    pub(crate) replicas: BTreeMap<GroupId, Vec<usize>>,
    /// Reads a read replica answered.
    pub(crate) replica_reads: u64,
}

impl<M: SimMachine, E: SimEngine> World<M, E> {
    /// A world ready to run `cfg` with machines from `factory`.
    pub fn new(mut cfg: SimConfig, factory: Factory<M>) -> Self {
        if cfg.extra.copies || cfg.members {
            // One copy gone for good or removed for a while and another
            // damaged: the group waits this long, and by default longer than a
            // run lasts.
            cfg.tune.lost_tail_alone_ms = cfg.tune.lost_tail_alone_ms.min(60_000);
        }
        if cfg.extra.grows {
            cfg.voters = Voters::ONE;
        }
        let mut rng = ChaCha8Rng::seed_from_u64(cfg.seed);
        let sync_on_commit = if cfg.extra.grows {
            draw_sync(&SimConfig { voters: Voters::THREE, ..cfg.clone() })
        } else {
            draw_sync(&cfg)
        };
        let memory_mib = cfg.memory_mib;
        let always_synced = sync_on_commit && !cfg.extra.sync_changes;
        let (dcs, per_dc) = (cfg.dcs.max(1), cfg.nodes.max(1));
        let voting = per_dc * usize::from(dcs);
        let first = grow::first_servers(&cfg);
        let new = |i: usize| cfg.extra.grows && (i >= voting || i % per_dc >= first);
        let voters_of = |i: usize| if new(i) { Voters::THREE } else { cfg.voters };
        let mut nodes = (0..voting + cfg.readers * usize::from(dcs))
            .map(|i| NodeSlot {
                machine: None,
                inc: 0,
                disk: SimDisk::new(),
                config: EngineConfig {
                    read_only: i >= voting,
                    ..engine_config(i, node_id_in(i, per_dc, dcs, cfg.readers), &cfg.tune, sync_on_commit || (cfg.extra.grows && voters_of(i) == Voters::ONE), memory_mib, voters_of(i))
                },
                mono_offset: rng.gen_range(0..1_000_000) * MS,
                wall_skew_ms: rng.gen_range(0..50),
                wall_right_at: None,
                drift_ppm: draw_drift(&mut rng, cfg.extra.drift_ppm),
                frozen_ns: 0,
                paused_until: 0,
                slow_sync_ns: 0,
                room: DiskSpace::Ok,
                damaged: 0,
                slow_ns: 0,
                pending: BTreeMap::new(),
                idle_armed: false,
                starved_until: 0,
            })
            .collect::<Vec<_>>();
        for slot in &mut nodes {
            for (path, bytes) in &cfg.disk_files {
                slot.disk.put_durable(path, bytes.clone());
            }
        }
        let n = nodes.len();
        let per_group = cfg.groups.max(1);
        let mut groups = BTreeMap::new();
        let mut group_dc = BTreeMap::new();
        for d in 0..dcs {
            let base = usize::from(d) * per_dc;
            for g in 1..=per_group {
                let id = GroupId::in_dc(DcId(d + 1), u64::from(g)).expect("a sim DC's group ids fit its range");
                let voters: Vec<usize> = (0..per_dc.min(cfg.voters.get())).map(|k| base + (g as usize - 1 + k) % first).collect();
                groups.insert(id, voters);
                group_dc.insert(id, DcId(d + 1));
            }
        }
        let helpers = (0..n).map(|_| HelperState::default()).collect();
        let clients = (0..=cfg.clients).map(|_| Client::default()).collect();
        let mut w = World {
            cfg,
            rng,
            now: 0,
            seq: 0,
            queue: BinaryHeap::new(),
            factory,
            nodes,
            cache_seen: (0, 0),
            learned_gone: plinth_node::LearnedCounts::default(),
            give_ups_gone: (0, 0),
            links: BTreeMap::new(),
            next_conn: 0,
            next_io: 0,
            cuts: BTreeMap::new(),
            cut_off: BTreeMap::new(),
            stalls: BTreeMap::new(),
            helpers,
            s3: BTreeMap::new(),
            oldest_base: BTreeMap::new(),
            maps: BTreeMap::new(),
            groups,
            removed_voters: BTreeMap::new(),
            feeds: Vec::new(),
            feed_drain_since: None,
            relay: None,
            group_dc,
            homes: BTreeMap::new(),
            left: BTreeMap::new(),
            sync_on_commit: always_synced,
            memory_mib,
            clients,
            work: E::Work::default(),
            ops: BTreeMap::new(),
            next_op: 1,
            history: History::default(),
            blocks: BlockStats::default(),
            points: crate::crash::Tally::default(),
            moving: None,
            export_epochs: BTreeMap::new(),
            restoring: None,
            letting_go: BTreeMap::new(),
            restored: BTreeMap::new(),
            quiet_until: BTreeMap::new(),
            moves_done: 0,
            move_pause_max_ms: 0,
            member_change: None,
            member_changes_done: 0,
            planner: copies::SimPlanner::default(),
            grows_at: 5_000 * MS,
            final_due: None,
            deliveries_due: None,
            ended_at: None,
            tasks: Vec::new(),
            activation_added: false,
            discovery_down: false,
            lost: BTreeSet::new(),
            faults_on: false,
            finished: false,
            closed: false,
            probing: false,
            probed: false,
            last_active: Vec::new(),
            strays: BTreeMap::new(),
            committed: BTreeMap::new(),
            max_committed: BTreeMap::new(),
            came: BTreeMap::new(),
            power_losses: vec![Vec::new(); n],
            behind: BTreeMap::new(),
            double_losses: BTreeMap::new(),
            unguarded: BTreeSet::new(),
            times: BTreeMap::new(),
            led_since: BTreeMap::new(),
            follower_plan: None,
            follower_reads: 0,
            replica_plan: None,
            replica_change: None,
            replicas: BTreeMap::new(),
            replica_reads: 0,
        };
        w.homes = w.keys().into_iter().map(|b| (b, (home_dc(b, w.cfg.dcs), DirEpoch(0)))).collect();
        w.history.key_homes = w.homes.iter().map(|(b, (dc, _))| (*b, vec![(0, *dc)])).collect();
        w.assign_vshards();
        w
    }

    /// In each DC, give every vshard the workload's keys use to one of the
    /// DC's groups, round robin. Every DC serves every such vshard, so a
    /// key can move its home to any DC (a key import needs its vshard
    /// active in the target group).
    fn assign_vshards(&mut self) {
        let used: BTreeSet<VShardId> = self.keys().into_iter().map(|b| b.vshard()).collect();
        for d in 1..=self.cfg.dcs.max(1) {
            let dc = DcId(d);
            let groups: Vec<GroupId> = self.group_dc.iter().filter(|(_, x)| **x == dc).map(|(g, _)| *g).collect();
            let map = self.maps.entry(dc).or_default();
            for (i, v) in used.iter().enumerate() {
                map.insert(*v, (groups[i % groups.len()], MapEpoch(1)));
            }
        }
    }

    /// The home DC of a key, as the directory says now (round robin by id
    /// until a home move).
    pub fn home_of(&self, b: Key) -> DcId {
        self.homes.get(&b).map_or_else(|| home_dc(b, self.cfg.dcs), |h| h.0)
    }

    /// The group serving `b`'s vshard in DC `dc`.
    pub(crate) fn group_in(&self, dc: DcId, b: Key) -> Option<GroupId> {
        self.maps.get(&dc)?.get(&b.vshard()).map(|(g, _)| *g)
    }

    /// The group serving a key in its home DC.
    pub fn group_of_key(&self, b: Key) -> Option<GroupId> {
        self.group_in(self.home_of(b), b)
    }

    /// The DC of node `i`.
    pub(crate) fn node_dc(&self, i: usize) -> DcId {
        self.node_id(i).dc().expect("a node id holds its DC")
    }

    /// The node id of node `i`: its number inside its DC, from 1, in its
    /// DC's range (`NodeId::in_dc`), so DCs reuse numbers.
    pub(crate) fn node_id(&self, i: usize) -> NodeId {
        node_id_in(i, self.cfg.nodes.max(1), self.cfg.dcs.max(1), self.cfg.readers)
    }

    /// True if node `i` is a read-only engine (`SimConfig::readers`).
    pub(crate) fn is_reader(&self, i: usize) -> bool {
        i >= self.cfg.nodes.max(1) * usize::from(self.cfg.dcs.max(1))
    }

    /// The read-only engines of DC `dc`.
    pub(crate) fn readers_in(&self, dc: DcId) -> Vec<usize> {
        (0..self.nodes.len()).filter(|i| self.is_reader(*i) && self.node_dc(*i) == dc).collect()
    }

    /// The node index of `n`, if it is one of this world's nodes.
    pub(crate) fn node_index(&self, n: NodeId) -> Option<usize> {
        (0..self.nodes.len()).find(|i| self.node_id(*i) == n)
    }

    /// The node a `NotLeader` hint from node `asked` names: `None` if it
    /// names none of this world's nodes, or `asked` itself.
    pub(crate) fn hinted_node(&self, hint: Option<NodeId>, asked: Option<usize>) -> Option<usize> {
        hint.and_then(|h| self.node_index(h)).filter(|h| Some(*h) != asked)
    }

    /// Node ids of node indexes.
    pub(crate) fn node_ids(&self, nodes: &[usize]) -> Vec<NodeId> {
        nodes.iter().map(|n| self.node_id(*n)).collect()
    }

    /// Every key the workload touches.
    pub fn keys(&self) -> Vec<Key> {
        E::keys(&self.cfg)
    }

    /// Run to the end. Returns the number of events processed.
    pub fn run(&mut self) -> u64 {
        self.note(format!(
            "config: sync_on_commit={} memory_mib={} max_out={} moves={} members={}",
            self.sync_on_commit, self.memory_mib, self.cfg.max_out, self.cfg.moves, self.cfg.members
        ));
        for i in 0..self.nodes.len() {
            self.start_node(i);
        }
        self.schedule(MS, Event::AdminTick);
        self.schedule(MS, Event::Sample);
        self.feed_start();
        if !self.feeds.is_empty() && !self.cfg.relay {
            self.schedule((2_000 + self.cfg.duration_ms / 2) * MS, Event::FeedOver);
        }
        self.schedule(2_000 * MS, Event::ClientNext { client: 0 });
        for c in 1..self.cfg.clients {
            self.schedule(2_000 * MS + c as u64 * MS, Event::ClientNext { client: c });
        }
        if self.cfg.faults {
            self.faults_on = true;
            self.schedule(3_000 * MS, Event::Fault);
            if self.cfg.door_faults || self.cfg.discovery_outages {
                self.schedule(3_500 * MS, Event::ScaleFault);
            }
        }
        if self.cfg.faults && self.cfg.extra.any_fault() {
            self.schedule(2_500 * MS, Event::ExtraFault);
        }
        self.schedule((2_000 + self.cfg.duration_ms) * MS, Event::EndFaults);
        let mut events = 0u64;
        while !self.finished {
            let Some(Reverse(s)) = self.queue.pop() else { break };
            self.now = s.at;
            self.handle(s.event);
            events += 1;
            if self.cfg.evict_stress {
                self.evict_stress();
            }
            if events >= self.cfg.max_events {
                self.note("event cap reached".to_string());
                break;
            }
        }
        events
    }

    /// `SimConfig::evict_stress`, after one event.
    fn evict_stress(&mut self) {
        for slot in &mut self.nodes {
            if let Some(m) = slot.machine.as_mut() {
                let (loads, _, violations) = m.debug_evict();
                self.cache_seen = (self.cache_seen.0.max(loads), self.cache_seen.1.max(violations));
            }
        }
    }

    /// Every file of every node's disk and of S3, as (count, CRC32C over path
    /// and bytes in path order) per area: the first path component and the
    /// file name's extension (`snap/.sec`), S3 keys under `s3:`. Pins what
    /// the engines write.
    pub fn files_fingerprint(&self) -> BTreeMap<String, (u32, u32)> {
        fn area(path: &str) -> String {
            let dir = path.split('/').next().unwrap_or("");
            let name = path.rsplit('/').next().unwrap_or("");
            let ext = name.split_once('.').map_or("", |(_, e)| e);
            format!("{dir}/.{ext}")
        }
        let mut out: BTreeMap<String, (u32, u32)> = BTreeMap::new();
        let mut add = |area: String, path: &str, bytes: &[u8]| {
            let (count, crc) = out.entry(area).or_insert((0, 0));
            *count += 1;
            *crc = crc32c::crc32c_append(crc32c::crc32c_append(*crc, path.as_bytes()), bytes);
        };
        for (i, slot) in self.nodes.iter().enumerate() {
            for path in slot.disk.paths() {
                let bytes = slot.disk.read_path(path).unwrap_or_default();
                add(area(path), &format!("{i}:{path}"), &bytes);
            }
        }
        for (key, bytes) in &self.s3 {
            let path = key.split_once(':').map_or(key.as_str(), |(_, p)| p);
            add(format!("s3:{}", area(path)), key, bytes);
        }
        out
    }

    /// The recorded history (ops sorted by id).
    pub fn into_history(mut self) -> History<E::Record, E::Final> {
        E::finish(&mut self.history);
        self.history.keys = self.keys();
        self.history
    }

    /// Add a note to the history (with the time).
    pub fn note(&mut self, s: String) {
        let t = self.now / MS;
        // `PLINTH_SIM_LIVE`: also print each note as it happens (a run
        // that panics never reaches the end-of-run trace).
        if std::env::var_os("PLINTH_SIM_LIVE").is_some() {
            eprintln!("seed {}: t={t}ms {s}", self.cfg.seed);
        }
        self.history.notes.push(format!("t={t}ms {s}"));
    }

    pub(crate) fn schedule(&mut self, at: u64, event: Event) {
        self.seq += 1;
        self.queue.push(Reverse(Scheduled { at: at.max(self.now), seq: self.seq, event }));
    }

    pub(crate) fn schedule_in(&mut self, delay: u64, event: Event) {
        self.schedule(self.now.saturating_add(delay), event);
    }

    fn handle(&mut self, event: Event) {
        match event {
            Event::Input { node, inc, input } => self.deliver(node, inc, input),
            Event::Timer { node, inc, token, at } => self.timer_due(node, inc, token, at),
            Event::Disk { node, inc, id } => {
                let step = self.nodes[node].pending.get(&id).filter(|_| self.nodes[node].inc == inc).and_then(|p| p.op.durable());
                if let Some(input) = self.finish_io(node, inc, id) {
                    if let Some((op, path)) = step {
                        if self.disk_step(node, op, &path) {
                            return;
                        }
                    }
                    self.deliver(node, inc, input);
                }
            }
            Event::Net { conn, data } => self.on_net(conn, data),
            Event::Restart { node } => match self.planner.dead_until(node, self.now) {
                None => self.start_node(node),
                Some(u64::MAX) => {}
                Some(until) => self.schedule(until, Event::Restart { node }),
            },
            Event::HelperConnect { node } => self.helper_connect(node),
            Event::ClientNext { client } => self.client_next(client),
            Event::OpRetry { op, attempt } => self.op_retry(op, attempt),
            Event::OpTimeout { op, attempt } => self.op_timeout(op, attempt),
            Event::Fault => self.inject_fault(),
            Event::Heal(h) => self.heal(h),
            Event::ScaleFault => self.scale_fault(),
            Event::ExtraFault => self.extra_fault(),
            Event::DiscoveryUp => {
                self.discovery_down = false;
                self.note("discovery is back".to_string());
            }
            Event::Sample => self.sample(),
            Event::AdminTick => self.admin_tick(),
            Event::EndFaults => self.end_faults(),
            Event::FinalReads => self.final_reads(),
            Event::FeedAsk { reader, group, ask } => self.feed_ask(reader, group, ask),
            Event::FeedTimeout { reader, group, ask } => self.feed_timeout(reader, group, ask),
            Event::RelayIn(input) => self.relay_in(*input),
            Event::RelayTick => self.relay_tick(),
            Event::FeedOver => self.feed_over(),
            Event::FeedDrain => self.feed_drain(),
            Event::Idle { node, inc } => self.idle(node, inc),
            Event::SyncFsIssued { node, inc, id } => {
                if self.nodes[node].inc == inc && self.nodes[node].pending.contains_key(&id) {
                    self.reach(node, crate::crash::Point::LogSyncFsInFlight);
                }
            }
        }
    }

    // ----- nodes ---------------------------------------------------------

    pub(crate) fn node_up(&self, i: usize) -> bool {
        self.nodes.get(i).is_some_and(|n| n.machine.is_some())
    }

    fn start_node(&mut self, i: usize) {
        let seed = self.rng.gen();
        let slot = &mut self.nodes[i];
        slot.machine = Some((self.factory)(slot.config.clone(), seed));
        slot.inc += 1;
        slot.idle_armed = false;
        let inc = slot.inc;
        self.note(format!("node {} starts", i + 1));
        self.deliver(i, inc, Input::Start);
        let d = self.rng.gen_range(1..20) * MS;
        self.schedule_in(d, Event::HelperConnect { node: i });
    }

    /// Hand one input to a node and carry out what it asks for.
    fn deliver(&mut self, i: usize, inc: u64, input: Input) {
        let slot = &mut self.nodes[i];
        if slot.inc != inc {
            return;
        }
        if self.now < slot.paused_until {
            let at = slot.paused_until;
            self.schedule(at, Event::Input { node: i, inc, input });
            return;
        }
        let mono = slot.mono(self.now);
        let wall = slot.wall(self.now);
        let Some(m) = slot.machine.as_mut() else { return };
        let mut out = Vec::new();
        m.handle(mono, wall, input, &mut out);
        self.after_turn(i, out);
    }

    /// Carry out what a node's turn (`handle` or `idle`) asked for, and
    /// give it spare time later if it wants some.
    fn after_turn(&mut self, i: usize, out: Vec<Output>) {
        let exit = self.nodes[i].machine.as_ref().is_some_and(|m| m.should_exit());
        // Before its replies leave: a commit is seen before any client
        // hears of it, and before a power loss can take it.
        self.check_leader_completeness(i);
        self.check_times(i);
        for o in out {
            self.execute(i, o);
        }
        if exit {
            let what = format!("node {} exits after a fatal error", i + 1);
            // Its group serves without it, so no read would fail. An engine
            // the last fault put down may still find what it left. One that
            // meets a damaged file late may end once over it, not again.
            if self.ended_at.is_some_and(|t| self.now > t + RESTART_MAX_MS * MS) {
                match self.nodes[i].damaged.checked_sub(1) {
                    Some(left) => self.nodes[i].damaged = left,
                    None => self.history.stuck.push(Violation(format!("{what} in a healthy cluster"))),
                }
            }
            self.note(what);
            self.crash(i, false);
            return;
        }
        self.arm_idle(i);
    }

    /// Schedule spare time for node `i` if it wants some: mostly soon,
    /// sometimes only after a long busy spell (a node at peak load), so
    /// spare-time work falls behind and catches up again.
    fn arm_idle(&mut self, i: usize) {
        let slot = &self.nodes[i];
        if slot.idle_armed || !slot.machine.as_ref().is_some_and(|m| m.wants_idle()) {
            return;
        }
        let inc = slot.inc;
        self.nodes[i].idle_armed = true;
        if self.rng.gen_bool(0.001) {
            self.nodes[i].starved_until = self.now + self.rng.gen_range(2_000..12_000) * MS;
        }
        let delay = if self.rng.gen_bool(0.05) { self.rng.gen_range(50..2_000) * MS } else { self.rng.gen_range(0..2_000) * 1_000 };
        let delay = delay.max(self.nodes[i].starved_until.saturating_sub(self.now));
        self.schedule_in(delay, Event::Idle { node: i, inc });
    }

    /// Node `i`'s spare time (`Event::Idle`).
    fn idle(&mut self, i: usize, inc: u64) {
        let slot = &mut self.nodes[i];
        if slot.inc != inc {
            return;
        }
        if self.now < slot.paused_until {
            let at = slot.paused_until;
            self.schedule(at, Event::Idle { node: i, inc });
            return;
        }
        slot.idle_armed = false;
        let mono = slot.mono(self.now);
        let wall = slot.wall(self.now);
        let Some(m) = slot.machine.as_mut().filter(|m| m.wants_idle()) else { return };
        let mut out = Vec::new();
        m.idle(mono, wall, &mut out);
        self.after_turn(i, out);
    }

    pub(crate) fn input_at(&mut self, i: usize, at: u64, input: Input) {
        let inc = self.nodes[i].inc;
        self.schedule(at, Event::Input { node: i, inc, input });
    }

    fn disk_delay(&mut self, sync: bool) -> u64 {
        if sync {
            self.rng.gen_range(100..2_000) * 1_000
        } else {
            self.rng.gen_range(10..200) * 1_000
        }
    }

    fn execute(&mut self, i: usize, o: Output) {
        let now = self.now;
        match o {
            Output::Connect { token, addr } => {
                let d = self.net_delay(i) + resolve(&addr).map_or(0, |(j, _)| self.wan_delay(i, j));
                match resolve(&addr) {
                    Some((j, Listener::Peer)) if self.node_up(j) && !self.cut(i, j) => {
                        let (a, b) = self.new_link(End::Node(i), End::Node(j));
                        let t = now + d;
                        self.input_at(j, t, Input::Accepted { conn: ConnId(b), listener: Listener::Peer });
                        self.input_at(i, t, Input::Connected { token, conn: ConnId(a) });
                        self.set_next_at(a, t);
                        self.set_next_at(b, t);
                    }
                    _ => self.input_at(i, now + d, Input::ConnectFailed { token }),
                }
            }
            // Bytes arrive in the order sent (control frames never
            // overtake bulk ones here; the runtime only may).
            Output::Send { conn, data } | Output::SendBulk { conn, data } => self.send(conn.0, data),
            Output::Close { conn } => self.close(conn.0),
            Output::Open { token, path, create } => {
                self.submit_io(i, token, IoOp::Open { path, create }, false);
            }
            Output::Write { token, file, offset, data } => {
                let inode = self.nodes[i].disk.inode_of(file);
                let path = self.nodes[i].disk.path_of(file);
                self.submit_io(i, token, IoOp::Write { inode, offset, data, path }, false);
            }
            Output::Allocate { token, file, .. } => {
                let inode = self.nodes[i].disk.inode_of(file);
                // While faults run, some fail as if the filesystem did not
                // support it.
                let fail = self.faults_on && self.rng.gen_bool(0.05);
                self.submit_io(i, token, IoOp::Allocate { inode, fail }, false);
            }
            Output::Sync { token, file } => {
                let inode = self.nodes[i].disk.inode_of(file);
                let path = self.nodes[i].disk.path_of(file);
                self.submit_io(i, token, IoOp::Sync { inode, path }, true);
            }
            Output::Read { token, file, offset, len } => {
                if self.nodes[i].disk.is_block(file) {
                    self.blocks.reads += 1;
                }
                let inode = self.nodes[i].disk.inode_of(file);
                self.submit_io(i, token, IoOp::Read { inode, offset, len }, false);
            }
            Output::CloseFile { file } => self.nodes[i].disk.close(file),
            Output::List { token, path } => {
                // The runtime lists at once (not through the ring): the
                // answer is the directory as of now.
                let result = self.nodes[i].disk.list(&path);
                let d = self.disk_delay(false);
                self.input_at(i, now + d, Input::Listed { token, result });
            }
            Output::Remove { token, path } => {
                self.submit_io(i, token, IoOp::Remove { path }, false);
            }
            Output::RemoveDir { token, path } => {
                self.submit_io(i, token, IoOp::RemoveDir { path }, false);
            }
            Output::Rename { token, from, to } => {
                self.submit_io(i, token, IoOp::Rename { from, to }, false);
            }
            Output::SyncDir { token, path } => {
                self.submit_io(i, token, IoOp::SyncDir { path }, true);
            }
            Output::SyncFs { token } => {
                let mark = self.nodes[i].disk.syncfs_mark();
                let id = self.submit_io(i, token, IoOp::SyncFs { mark }, true);
                // Its in-flight crash point comes before it lands (a sync
                // takes at least 100 us), never inside this output loop.
                let inc = self.nodes[i].inc;
                self.schedule_in(0, Event::SyncFsIssued { node: i, inc, id });
            }
            Output::SetTimer { token, at } => {
                let mut t = self.nodes[i].sim_time(at);
                if t <= now {
                    t = now + self.turn_delay();
                }
                let inc = self.nodes[i].inc;
                self.schedule(t, Event::Timer { node: i, inc, token, at });
            }
        }
    }

    /// Queue a disk operation of node `i`; it lands when it completes.
    /// Its id.
    fn submit_io(&mut self, i: usize, token: Token, op: IoOp, sync: bool) -> u64 {
        self.next_io += 1;
        let id = self.next_io;
        let inc = self.nodes[i].inc;
        self.nodes[i].pending.insert(id, PendingIo { token, op });
        let d = self.disk_delay(sync) + self.slow_sync(i, sync);
        self.schedule_in(d, Event::Disk { node: i, inc, id });
        id
    }

    /// Disk operation `id` of node `i` completes: its effect lands and
    /// the input reporting it is returned. `None` if the node crashed
    /// since (the crash settled the operation).
    pub(crate) fn finish_io(&mut self, i: usize, inc: u64, id: u64) -> Option<Input> {
        let slot = &mut self.nodes[i];
        if slot.inc != inc {
            return None;
        }
        let p = slot.pending.remove(&id)?;
        Some(complete_io(&mut slot.disk, p))
    }

    /// A durable disk operation of node `i` on `path` landed: count its
    /// crash point (an unnamed one is recorded) and crash the node if the
    /// armed crash is due. True if it crashed.
    fn disk_step(&mut self, i: usize, op: crate::crash::DiskOp, path: &str) -> bool {
        let closes = op == crate::crash::DiskOp::Write
            && path.starts_with("warm/")
            && self.nodes[i].disk.read_path(path).is_some_and(|b| plinth_state::segment::closed(&b).is_some());
        match crate::crash::Point::of_disk(op, path, closes) {
            Some(point) => self.reach(i, point),
            None => {
                self.points.unknown.insert(format!("{op:?} {path}"));
                false
            }
        }
    }

    /// Node `i` reached crash point `point` (its effect landed, nobody
    /// learned of it yet): count it, and crash the node if the armed
    /// crash is due. True if it crashed.
    pub(crate) fn reach(&mut self, i: usize, point: crate::crash::Point) -> bool {
        let Some(arm) = self.points.reach(&self.cfg.crash_at, point) else {
            return false;
        };
        let power = arm.power;
        self.points.fired += 1;
        self.note(format!("crash point {point:?} #{}", self.points.counts[&point]));
        self.crash(i, power);
        true
    }

    /// The mover reached crash point `point` (its commit landed): count
    /// it, and crash the mover if the armed crash is due. True if it did.
    pub(crate) fn reach_mover(&mut self, point: crate::crash::Point) -> bool {
        if self.points.reach(&self.cfg.crash_at, point).is_none() {
            return false;
        }
        self.points.fired += 1;
        self.note(format!("crash point {point:?} #{}", self.points.counts[&point]));
        self.crash_mover();
        true
    }

        /// Kill a node: its machine and connections go. `power`: a power loss
    /// (operations in flight die, unsynced data may be lost); otherwise
    /// the process dies alone: the kernel finishes or cancels each
    /// operation in flight, and everything written stays (unsynced).
    pub(crate) fn crash(&mut self, i: usize, power: bool) {
        if !self.node_up(i) {
            return;
        }
        let how = if power { "power loss" } else { "process killed" };
        self.note(format!("node {} crashes ({how})", i + 1));
        if power {
            // A loss this allows is looked up by what its group served
            // (`History::active`): also what it served for less than the
            // time between two samples.
            self.record_active();
            self.note_power_loss(i);
        }
        let voting = self.votes_in(i);
        if let Some(m) = self.nodes[i].machine.take() {
            self.learned_gone.add(m.debug_learned_counts());
            let (g, r) = m.debug_copy_give_ups();
            self.give_ups_gone = (self.give_ups_gone.0 + g, self.give_ups_gone.1 + r);
        }
        self.nodes[i].inc += 1;
        let owned: Vec<u64> = self
            .links
            .iter()
            .filter(|(_, l)| l.owner == End::Node(i))
            .map(|(c, _)| *c)
            .collect();
        for c in owned {
            self.drop_link(c);
        }
        let pending = std::mem::take(&mut self.nodes[i].pending);
        if power {
            let tear = self.rng.gen_bool(0.5);
            let mut rng = ChaCha8Rng::seed_from_u64(self.rng.gen());
            self.nodes[i].disk.power_loss(&mut rng, tear);
            // The machine boots again: a new boot id.
            self.nodes[i].config.boot_id += 1;
        } else {
            for (_, p) in pending {
                if self.rng.gen_bool(0.5) {
                    complete_io(&mut self.nodes[i].disk, p);
                }
            }
            self.nodes[i].disk.process_crash();
        }
        if self.cfg.extra.sync_changes && !self.runs_one(i) && self.rng.gen_bool(0.5) {
            let sync = &mut self.nodes[i].config.sync_on_commit;
            *sync = !*sync;
            self.note(format!("node {} comes back with sync_on_commit={}", i + 1, self.nodes[i].config.sync_on_commit));
        }
        self.damage_log_with(i, &voting);
        let quick = if power { None } else { self.quick_restart() };
        let back = quick.unwrap_or_else(|| self.rng.gen_range(100..RESTART_MAX_MS) * MS);
        self.schedule_in(back, Event::Restart { node: i });
    }

    /// Now and then a file of node `i`, which just ended, is damaged: the
    /// log of a group whose other members hold all they ever did, so
    /// nothing may be lost. With `Extra::grows` none a second time before it
    /// is whole again: what is left may be from when it was the only copy.
    #[cfg_attr(not(test), allow(dead_code))]
    fn damage_log(&mut self, i: usize) {
        let voting = self.votes_in(i);
        self.damage_log_with(i, &voting);
    }

    fn damage_log_with(&mut self, i: usize, voting: &BTreeSet<GroupId>) {
        // Numbers of its own: a seed without damage runs as before.
        let mut rng = ChaCha8Rng::seed_from_u64(self.cfg.seed ^ DAMAGE_SALT ^ self.now);
        if !self.faults_on || (self.cfg.voters == Voters::ONE && !self.cfg.extra.grows) || !rng.gen_bool(0.15) {
            return;
        }
        let group = |p: &str| p.strip_prefix("log/")?.split_once('/')?.0.parse().ok().map(GroupId);
        let logs: Vec<(GroupId, String)> = self.nodes[i].disk.paths().filter_map(|p| Some((group(p)?, p.to_string()))).filter(|(g, _)| self.others_whole(*g, i) && !(self.cfg.extra.grows && self.behind.contains_key(&(*g, i)))).collect();
        let Some((g, path)) = logs.get(rng.gen_range(0..logs.len().max(1))) else { return };
        if let Some(what) = self.nodes[i].disk.damage(path, &mut rng) {
            self.note(format!("node {} file {path} damaged: {what}", i + 1));
            if voting.contains(g) {
                self.behind.entry((*g, i)).or_default().push(self.now);
            }
        }
    }

    /// Whether every member of `g` but node `i` holds all it ever did. A
    /// group with fewer than two other voters, mid-member-change, or whose
    /// surviving voters have not yet applied a three-voter configuration has
    /// no spare copy to lose.
    fn others_whole(&self, g: GroupId, i: usize) -> bool {
        if self.restored.contains_key(&g) || self.member_change.as_ref().is_some_and(|mc| mc.group == g) {
            return false;
        }
        let Some(voters) = self.groups.get(&g) else {
            return false;
        };
        let others: Vec<usize> = voters.iter().copied().filter(|&n| n != i).collect();
        if others.len() < 2 {
            return false;
        }
        let strict = self.cfg.extra.grows || self.restored.values().any(|to| *to == g) || voters.len() < 3;
        let applied_three = |m: &M| {
            m.debug_voters(g).len() >= 3 && m.debug_raft().into_iter().any(|(h, r)| h == g && r.voter)
        };
        let survivors_ready = others.iter().all(|&n| match self.nodes[n].machine.as_ref() {
            Some(m) => applied_three(m),
            None => !strict,
        });
        if !survivors_ready {
            return false;
        }
        self.behind.range((g, 0)..=(g, usize::MAX)).all(|((_, n), _)| *n == i)
    }

    // ----- network -------------------------------------------------------

    pub(crate) fn net_delay(&mut self, i: usize) -> u64 {
        let slow = self.nodes.get(i).map(|n| n.slow_ns).unwrap_or(0);
        self.rng.gen_range(50..600) * 1_000 + slow
    }

    /// Extra delay between nodes of different DCs.
    pub(crate) fn wan_delay(&mut self, a: usize, b: usize) -> u64 {
        if self.node_dc(a) == self.node_dc(b) {
            0
        } else {
            self.rng.gen_range(WAN_MS) * MS
        }
    }

    /// True if nodes `a` and `b` cannot talk.
    pub(crate) fn cut(&self, a: usize, b: usize) -> bool {
        a != b && self.cuts.contains_key(&pair(a, b))
    }

    /// Make a connection: returns (link owned by `a`, link owned by `b`).
    pub(crate) fn new_link(&mut self, a: End, b: End) -> (u64, u64) {
        let inc_of = |w: &Self, e: End| match e {
            End::Node(i) | End::Helper(i) => w.nodes[i].inc,
            End::Client(_) | End::Feed(_, _) | End::Relay => 0,
        };
        let (ia, ib) = (inc_of(self, a), inc_of(self, b));
        self.next_conn += 2;
        let (ca, cb) = (self.next_conn - 1, self.next_conn);
        let link = |owner, inc, peer| Link { owner, inc, peer, open: true, closed_seen: false, next_at: 0 };
        self.links.insert(ca, link(a, ia, cb));
        self.links.insert(cb, link(b, ib, ca));
        (ca, cb)
    }

    pub(crate) fn set_next_at(&mut self, conn: u64, t: u64) {
        if let Some(l) = self.links.get_mut(&conn) {
            l.next_at = l.next_at.max(t);
        }
    }

    fn end_node(e: End) -> Option<usize> {
        match e {
            End::Node(i) => Some(i),
            _ => None,
        }
    }

    /// Send on `conn` to its peer, in order after earlier sends.
    pub(crate) fn send(&mut self, conn: u64, data: Vec<u8>) {
        let Some(link) = self.links.get(&conn) else { return };
        if !link.open {
            return;
        }
        let (owner, peer) = (link.owner, link.peer);
        let Some(peer_owner) = self.links.get(&peer).map(|p| p.owner) else { return };
        let nodes = (Self::end_node(owner), Self::end_node(peer_owner));
        if let (Some(a), Some(b)) = nodes {
            if self.cut(a, b) {
                // A partition breaks the TCP connection rather than
                // silently losing bytes in the middle of a stream.
                self.close(conn);
                return;
            }
        }
        let from = match owner {
            End::Node(i) | End::Helper(i) => i,
            End::Client(_) | End::Feed(_, _) | End::Relay => usize::MAX,
        };
        let wan = match nodes {
            (Some(a), Some(b)) => self.wan_delay(a, b),
            _ => 0,
        };
        let d = self.net_delay(from) + wan;
        let next_at = self.links.get(&peer).map_or(0, |p| p.next_at);
        let at = fifo_at(self.now, d, next_at).max(self.stalled_until(nodes));
        self.set_next_at(peer, at);
        self.schedule(at, Event::Net { conn: peer, data: Some(data) });
    }

    /// Close `conn`: its owner and the peer both learn it.
    pub(crate) fn close(&mut self, conn: u64) {
        let Some(link) = self.links.get_mut(&conn) else { return };
        if !link.open {
            return;
        }
        link.open = false;
        let peer = link.peer;
        // After anything still due on this link (e.g. its `Connected`): a
        // real runtime never reports a close before the connect result.
        let at = fifo_at(self.now, 0, link.next_at);
        self.schedule(at, Event::Net { conn, data: None });
        self.close_peer(peer);
    }

    fn close_peer(&mut self, peer: u64) {
        let d = self.rng.gen_range(50..600) * 1_000;
        let Some(p) = self.links.get_mut(&peer) else { return };
        if p.open {
            p.open = false;
            let at = fifo_at(self.now, d, p.next_at);
            self.schedule(at, Event::Net { conn: peer, data: None });
        }
    }

    /// The owner of `conn` is gone: it needs no notice; the peer gets one.
    fn drop_link(&mut self, conn: u64) {
        let Some(link) = self.links.get_mut(&conn) else { return };
        link.open = false;
        link.closed_seen = true;
        let peer = link.peer;
        self.close_peer(peer);
    }

    fn on_net(&mut self, conn: u64, data: Option<Vec<u8>>) {
        let Some(link) = self.links.get_mut(&conn) else { return };
        if link.closed_seen {
            return;
        }
        let closing = data.is_none();
        if closing {
            link.closed_seen = true;
            link.open = false;
        }
        let (owner, inc, peer) = (link.owner, link.inc, link.peer);
        if closing && self.links.get(&peer).is_some_and(|p| p.closed_seen) {
            self.links.remove(&conn);
            self.links.remove(&peer);
        }
        match owner {
            End::Node(i) => {
                let input = match data {
                    Some(data) => Input::Received { conn: ConnId(conn), data },
                    None => Input::Closed { conn: ConnId(conn) },
                };
                self.deliver(i, inc, input);
            }
            // The helper outlives engine restarts; it ignores links that are
            // not its current one.
            End::Helper(i) => self.helper_net(i, conn, data),
            End::Client(c) => self.client_net(c, conn, data),
            End::Feed(reader, g) => self.feed_net(reader, g, conn, data),
            End::Relay => self.relay_net(conn, data),
        }
    }

    // ----- faults --------------------------------------------------------

    /// Nodes crashed or cut off by a partition.
    pub(crate) fn out_nodes(&self) -> BTreeSet<usize> {
        // A dead one no group counts on any more is no fault.
        let missed = |i: &usize| !self.planner.is_dead(*i) || self.groups.values().any(|v| v.contains(i));
        let down = (0..self.nodes.len()).filter(|i| !self.node_up(*i)).filter(missed);
        down.chain(self.cut_off.keys().copied()).collect()
    }

    /// A node of `i`'s DC, other than `i`, that is neither down nor cut
    /// off (so a second fault there hits the same groups' quorum).
    fn partner(&mut self, i: usize, out: &BTreeSet<usize>, same_dc: bool) -> Option<usize> {
        let dc = self.node_dc(i);
        let free: Vec<usize> =
            (0..self.nodes.len()).filter(|j| *j != i && !out.contains(j) && (!same_dc || self.node_dc(*j) == dc)).collect();
        (!free.is_empty()).then(|| free[self.rng.gen_range(0..free.len())])
    }

    /// Now and then a history file of a node, up or down, is damaged: one a
    /// good copy of which is in S3, or that another member can write again
    /// (nothing it needs is trimmed before S3 has the file). Several nodes may
    /// have such files at once, of one group too.
    fn damage_history(&mut self) {
        // Numbers of its own: a seed without damage runs as before.
        let mut rng = ChaCha8Rng::seed_from_u64(self.cfg.seed ^ DAMAGE_SALT ^ self.now.rotate_left(32));
        if !rng.gen_bool(0.2) {
            return;
        }
        if rng.gen_bool(0.3) {
            return self.lose_object(&mut rng);
        }
        let i = rng.gen_range(0..self.nodes.len());
        let kinds = ["warm/", "runs/", "snap/"];
        let kind = kinds[rng.gen_range(0..kinds.len())];
        let lone = self.cfg.voters == Voters::ONE;
        let files: Vec<String> = self.nodes[i].disk.paths().filter(|p| p.starts_with(kind) && !self.lost.contains(*p) && (!lone || self.stored_copy(p).is_some())).map(str::to_string).collect();
        let Some(path) = files.get(rng.gen_range(0..files.len().max(1))) else { return };
        if let Some(what) = self.nodes[i].disk.damage_checked(path, &mut rng) {
            self.note(format!("node {} file {path} damaged: {what}", i + 1));
            self.nodes[i].damaged += 1;
            self.blocks.damaged += 1;
        }
    }

    /// S3 loses a segment or a block file that a voter of its group holds
    /// whole. That copy is spared from damage: it is the only one.
    fn lose_object(&mut self, rng: &mut ChaCha8Rng) {
        let mut files = Vec::new();
        for voters in self.groups.values() {
            for path in voters.iter().flat_map(|j| self.nodes[*j].disk.paths()) {
                if self.s3_key(path).is_some_and(|k| self.s3.contains_key(&k)) {
                    files.push(path.to_string());
                }
            }
        }
        files.sort();
        files.dedup();
        let Some(path) = files.get(rng.gen_range(0..files.len().max(1))) else { return };
        let Some(key) = self.s3_key(path).filter(|_| self.held(path, &[])) else { return };
        self.s3.remove(&key);
        self.note(format!("S3 lost {key}"));
        self.lost.insert(path.clone());
        self.blocks.lost += 1;
    }

    /// Whether a voter of its group, or of the one it was restored as, that
    /// is not dead and not one of `but`, has the file `path` whole, also
    /// after a power loss (a start may write good bytes over a damaged file
    /// that it does not sync).
    fn held(&self, path: &str, but: &[usize]) -> bool {
        let read = |j: usize| self.nodes[j].disk.read_whole(path).is_some_and(|b| b.is_ok_and(|b| self.is_whole(path, &b)));
        let whole = |j: usize| self.nodes[j].disk.is_durable(path) && read(j);
        let voters = crate::helper::group_of(path).and_then(|g| self.groups.get(&self.restored_as(g)));
        voters.is_some_and(|v| v.iter().any(|j| !but.contains(j) && !self.planner.is_dead(*j) && whole(*j)))
    }

    /// Whether `nodes` have the last copies of a file that S3 lost.
    fn have_a_last_copy(&self, nodes: &[usize]) -> bool {
        let gone = |p: &&String| self.s3_key(p).is_some_and(|k| !self.s3.contains_key(&k));
        self.lost.iter().filter(gone).any(|p| !self.held(p, nodes))
    }

    fn inject_fault(&mut self) {
        if !self.faults_on {
            return;
        }
        self.damage_history();
        let n = self.nodes.len();
        let out = self.out_nodes();
        // How many more nodes may go out: up to `max_out` at once, so two
        // can be down or cut off together (a group may lose its quorum).
        let room = self.cfg.max_out.saturating_sub(out.len());
        let i = self.rng.gen_range(0..n);
        let free = !out.contains(&i);
        let kind = self.rng.gen_range(0..100);
        match kind {
            0..=21 if free && room >= 1 => {
                let power = self.rng.gen_bool(0.5);
                self.crash(i, power);
            }
            // Two members of one DC crash at the same instant (a shared
            // power feed, or a kill of both).
            22..=27 if free && room >= 2 => {
                if let Some(j) = self.partner(i, &out, true) {
                    let power = self.rng.gen_bool(0.5);
                    self.crash(i, power);
                    self.crash(j, power);
                }
            }
            28..=39 if free && room >= 1 && n > 1 => {
                let pairs = (0..n).filter(|j| *j != i).map(|j| pair(i, j)).collect();
                self.partition(pairs, vec![i], format!("node {} isolated", i + 1));
            }
            // Two nodes cut off together from the rest (they still talk).
            40..=44 if free && room >= 2 && n > 2 => {
                if let Some(j) = self.partner(i, &out, false) {
                    let pairs = (0..n).filter(|k| *k != i && *k != j).flat_map(|k| [pair(i, k), pair(j, k)]).collect();
                    self.partition(pairs, vec![i, j], format!("nodes {} and {} cut off from the rest", i + 1, j + 1));
                }
            }
            // One link between two nodes breaks; both still reach the rest.
            45..=49 if free && room >= 2 && n > 1 => {
                if let Some(j) = self.partner(i, &out, false) {
                    self.partition(vec![pair(i, j)], vec![i, j], format!("link between nodes {} and {} cut", i + 1, j + 1));
                }
            }
            // Disks fill up together, as the copies of a group do: up to
            // every node of one DC is out of room for a while.
            66..=69 => {
                let dc = self.node_dc(i);
                let share = self.rng.gen_range(0.3..1.0);
                for j in 0..n {
                    if self.node_dc(j) != dc || (j != i && !self.rng.gen_bool(share)) {
                        continue;
                    }
                    let level = if self.rng.gen_bool(0.8) { DiskSpace::Stop } else { DiskSpace::Low };
                    self.note(format!("node {} disk level {level:?}", j + 1));
                    self.set_room(j, level);
                    let d = self.rng.gen_range(500..5_000) * MS;
                    self.schedule_in(d, Event::Heal(Heal::Room(j)));
                }
            }
            50..=65 => {
                self.note(format!("node {} slow", i + 1));
                self.nodes[i].slow_ns = self.rng.gen_range(5..60) * MS;
                let d = self.rng.gen_range(500..4_000) * MS;
                self.schedule_in(d, Event::Heal(Heal::Slow(i)));
            }
            80..=84 if self.node_up(i) => {
                self.note(format!("node {} disk full", i + 1));
                self.nodes[i].disk.full = true;
            }
            85..=92 => self.crash_mover(),
            _ => {
                if let Some(c) = self.helpers[i].conn {
                    self.note(format!("helper {} reconnects", i + 1));
                    self.close(c);
                }
            }
        }
        let next = self.rng.gen_range(100..800) * MS;
        self.schedule_in(next, Event::Fault);
    }

    /// The helper of node `i` finds its disk at `level` and tells the engine.
    fn set_room(&mut self, i: usize, level: DiskSpace) {
        self.nodes[i].room = level;
        if self.helpers[i].ready {
            self.helper_send(i, &ToEngine::DiskSpace(level));
        }
    }

    /// Cut `pairs` of nodes apart for a while: their connections break (a
    /// partition breaks TCP rather than losing bytes mid-stream) and new
    /// ones fail until the heal.
    pub(crate) fn partition(&mut self, pairs: Vec<(usize, usize)>, nodes: Vec<usize>, what: String) {
        self.note(what);
        for p in &pairs {
            *self.cuts.entry(*p).or_insert(0) += 1;
        }
        for n in &nodes {
            *self.cut_off.entry(*n).or_insert(0) += 1;
        }
        let doomed: Vec<u64> = self
            .links
            .iter()
            .filter(|(_, l)| l.open)
            .filter_map(|(c, l)| {
                let End::Node(a) = l.owner else { return None };
                let End::Node(b) = self.links.get(&l.peer)?.owner else { return None };
                self.cut(a, b).then_some(*c)
            })
            .collect();
        for c in doomed {
            self.close(c);
        }
        let d = self.rng.gen_range(200..3_000) * MS;
        self.schedule_in(d, Event::Heal(Heal::Partition(pairs, nodes)));
    }

    /// Take one count off each key of `counts` in `keys`; the keys whose
    /// count reached zero (they are removed).
    fn uncount<K: Ord + Copy>(counts: &mut BTreeMap<K, u32>, keys: &[K]) -> Vec<K> {
        let mut gone = Vec::new();
        for k in keys {
            if let std::collections::btree_map::Entry::Occupied(mut e) = counts.entry(*k) {
                *e.get_mut() -= 1;
                if *e.get() == 0 {
                    e.remove();
                    gone.push(*k);
                }
            }
        }
        gone
    }

    fn heal(&mut self, h: Heal) {
        match h {
            Heal::Partition(pairs, nodes) => {
                let healed = Self::uncount(&mut self.cuts, &pairs);
                Self::uncount(&mut self.cut_off, &nodes);
                if !healed.is_empty() {
                    let names: Vec<String> = healed.iter().map(|(a, b)| format!("{}-{}", a + 1, b + 1)).collect();
                    self.note(format!("links {} heal", names.join(" ")));
                }
            }
            Heal::Slow(i) => self.nodes[i].slow_ns = 0,
            Heal::SlowSync(i) => self.nodes[i].slow_sync_ns = 0,
            Heal::Room(i) => self.set_room(i, DiskSpace::Ok),
        }
    }

    /// A door fault or a discovery outage, whichever are on, then the next
    /// in 1 to 4 s. A door fault crashes the first node of a DC (every
    /// other DC tries it first) within `max_out`; it restarts as any crash.
    fn scale_fault(&mut self) {
        if !self.faults_on {
            return;
        }
        let per_dc = self.cfg.nodes.max(1);
        if self.cfg.door_faults && self.rng.gen_bool(0.5) {
            let door = self.rng.gen_range(0..usize::from(self.cfg.dcs.max(1))) * per_dc;
            let out = self.out_nodes();
            if !out.contains(&door) && out.len() < self.cfg.max_out {
                self.note(format!("front door node {} of DC {} fails", door + 1, self.node_dc(door).0));
                let power = self.rng.gen_bool(0.5);
                self.crash(door, power);
            }
        }
        if self.cfg.discovery_outages && !self.discovery_down && self.rng.gen_bool(0.5) {
            self.discovery_down = true;
            self.note("discovery goes down".to_string());
            let d = self.rng.gen_range(1_000..6_000) * MS;
            self.schedule_in(d, Event::DiscoveryUp);
        }
        let next = self.rng.gen_range(1_000..4_000) * MS;
        self.schedule_in(next, Event::ScaleFault);
    }

    fn end_faults(&mut self) {
        self.note("faults stop".to_string());
        self.ended_at = Some(self.now);
        self.faults_on = false;
        self.discovery_down = false;
        self.closed = true;
        self.cuts.clear();
        self.cut_off.clear();
        self.stalls.clear();
        for i in 0..self.nodes.len() {
            self.nodes[i].slow_ns = 0;
            self.nodes[i].slow_sync_ns = 0;
            self.set_clock_right(i);
            self.nodes[i].disk.full = false;
            self.set_room(i, DiskSpace::Ok);
        }
        let settle = self.cfg.settle_ms * MS;
        self.schedule_in(settle, Event::FinalReads);
    }

    // ----- active-vshard sampling ---------------------------------------

    /// Can node `i` reach a majority of `g`'s voters (itself included)?
    fn has_quorum(&self, i: usize, g: GroupId) -> bool {
        let Some(voters) = self.groups.get(&g) else { return false };
        let reachable = voters.iter().filter(|j| self.node_up(**j) && !self.cut(i, **j)).count();
        reachable * 2 > voters.len()
    }

    fn sample(&mut self) {
        self.record_active();
        if !self.finished {
            self.schedule_in(20 * MS, Event::Sample);
        }
    }

    /// Whether `g`, a restored group, still has to let go of `v`: the old
    /// one gave it away after the state `g` was restored from. The map names
    /// the other group, so no request comes here, and the leader freezes it
    /// first thing.
    fn lets_go(&mut self, dc: DcId, g: GroupId, v: VShardId) -> bool {
        let owner = self.maps.get(&dc).and_then(|m| m.get(&v)).map(|(o, _)| *o);
        if !self.restored.values().any(|r| *r == g) || owner.is_none_or(|o| self.restored_as(o) == g) {
            return false;
        }
        self.now - *self.strays.entry((g, v)).or_insert(self.now) < LET_GO_MAX
    }

    /// The vshards every leader serves now, if they changed.
    fn record_active(&mut self) {
        let mut active = Vec::new();
        for i in 0..self.nodes.len() {
            let Some(m) = self.nodes[i].machine.as_ref() else { continue };
            for (g, v) in m.debug_active() {
                // A leader cut off from its majority may still believe it
                // leads; it cannot commit or serve linearizable reads, so it
                // does not count.
                let dc = self.group_dc.get(&g).copied().unwrap_or(DcId(0));
                if self.has_quorum(i, g) && !self.lets_go(dc, g, v) {
                    active.push((self.node_id(i), dc, g, v));
                }
            }
        }
        active.sort();
        if active != self.last_active {
            self.history.active.push(ActiveSample { at_ns: self.now, active: active.clone() });
            self.last_active = active;
        }
    }

    /// End the run (the engine's last final read is done), once the
    /// feed reader, if there is one, has read everything.
    pub fn finish(&mut self) {
        self.feed_drain();
    }

    /// What every machine's tables of other DCs evicted and the bounces
    /// they learned from, over the whole run (crashed machines included).
    pub fn learned_counts(&self) -> plinth_node::LearnedCounts {
        let mut sum = self.learned_gone;
        for m in self.nodes.iter().filter_map(|n| n.machine.as_ref()) {
            sum.add(m.debug_learned_counts());
        }
        sum
    }

    /// Spare follower copies given up and built again over the whole run
    /// (crashed machines included).
    pub fn copy_give_ups(&self) -> (u64, u64) {
        let live = self.nodes.iter().filter_map(|n| n.machine.as_ref()).map(|m| m.debug_copy_give_ups());
        live.fold(self.give_ups_gone, |a, b| (a.0 + b.0, a.1 + b.1))
    }

    /// The highest index any leader of group `g` ever reported committed
    /// (monotonic: never cleared or lowered on an allowed loss or rescue).
    fn committed_index(&self, g: GroupId) -> Option<u64> {
        self.max_committed.get(&g).copied()
    }

    /// Leader completeness: an entry a leader reported committed is in
    /// the log of every leader of a later term. A miss is a lost
    /// acknowledged write; it is allowed only after two of the group's
    /// members lost power, the second before the first had caught up, and
    /// a member counted it (`double_loss_allowed`).
    /// Checked on node `i` after each input it handled.
    fn check_leader_completeness(&mut self, i: usize) {
        let mut lost = Vec::new();
        {
            let Some(m) = self.nodes[i].machine.as_ref() else { return };
            for (g, v) in m.debug_raft() {
                if v.unguarded > 0 {
                    self.unguarded.insert(g);
                }
                if !v.guarded {
                    self.behind.remove(&(g, i));
                }
                let max = self.max_committed.entry(g).or_insert(0);
                if !v.leader {
                    continue;
                }
                *max = (*max).max(v.commit);
                let held = self.committed.get(&g).copied();
                if let Some(c) = held.filter(|c| v.term > c.leader_term) {
                    let has = if v.last_index < c.index { Some(0) } else { m.debug_term(g, c.index) };
                    // None: compacted, so applied and covered by its snapshot.
                    if has.is_some_and(|t| t != c.term) {
                        let found = format!(
                            "t={}ms group {}: leader node {} of term {} lacks committed entry {} (term {}, committed under term {}); its last index {}",
                            self.now / MS, g.0, i + 1, v.term, c.index, c.term, c.leader_term, v.last_index
                        );
                        lost.push((g, found, c.at));
                        self.committed.remove(&g);
                        continue;
                    }
                }
                if v.commit > held.map_or(0, |c| c.index) {
                    if let Some(term) = m.debug_term(g, v.commit) {
                        self.committed.insert(g, Committed { index: v.commit, term, leader_term: v.term, at: self.now });
                    }
                } else if let Some(c) = held.filter(|c| v.term > c.leader_term) {
                    // A new leader's own commit index starts lower: the
                    // entry, which it holds, stays committed.
                    self.committed.insert(g, Committed { leader_term: v.term, ..c });
                }
            }
        }
        for (g, mut found, at) in lost {
            let losses: Vec<String> = self.groups.get(&g).into_iter().flatten().flat_map(|n| {
                self.power_losses[*n].iter().filter(|t| **t + 1000 * MS >= at).map(move |t| format!("node {} {:+}ms", n + 1, (*t as i64 - at as i64) / MS as i64))
            }).collect();
            found.push_str(&format!("; committed by {}ms; voters' power losses since 1 s before: [{}]", at / MS, losses.join(", ")));
            if self.double_loss_allowed(g, at) {
                self.note(format!("allowed loss: {found}"));
                self.history.allowed_losses.push(AllowedLoss { group: g, at_ns: self.now, what: found });
            } else {
                self.history.lost_commits.push(Violation(found));
            }
        }
    }

    /// Node `i` loses power: it is a voter that lost its tail in every
    /// group it votes in, by its own view, the world's, or before an
    /// earlier loss it did not recover from.
    fn note_power_loss(&mut self, i: usize) {
        self.power_losses[i].push(self.now);
        let still = self.behind.keys().filter(|(_, n)| *n == i).map(|(g, _)| *g);
        let groups: BTreeSet<GroupId> = self.votes_in(i).into_iter().chain(still).collect();
        for g in groups {
            let first = self.behind.range((g, 0)..=(g, usize::MAX)).filter(|((_, n), _)| *n != i).flat_map(|(_, at)| at);
            let pairs: Vec<(u64, u64)> = first.map(|at| (*at, self.now)).collect();
            self.double_losses.entry(g).or_default().extend(pairs);
            self.behind.entry((g, i)).or_default().push(self.now);
        }
    }

    /// Record `g`'s voters in `World::groups`, remembering any dropped voters
    /// with the highest `commit` index known for `g` so a partitioned or
    /// lagging member still reporting the old membership is distinguished from
    /// a newly promoted voter.
    pub(crate) fn set_group_voters(&mut self, g: GroupId, voters: Vec<usize>) -> Vec<usize> {
        let old = self.groups.insert(g, voters.clone()).unwrap_or_default();
        let commit = voters
            .iter()
            .chain(old.iter())
            .filter_map(|&n| {
                let m = self.nodes[n].machine.as_ref()?;
                m.debug_raft().into_iter().find_map(|(h, v)| (h == g).then_some(v.commit))
            })
            .chain(self.committed.get(&g).map(|c| c.index))
            .max()
            .unwrap_or(0);
        for &n in &old {
            if !voters.contains(&n) {
                self.removed_voters.insert((g, n), commit);
            }
        }
        for &n in &voters {
            self.removed_voters.remove(&(g, n));
        }
        old
    }

    /// The groups node `i` votes in: every group whose world membership lists
    /// `i`, plus any un-restored group whose Raft state on `i` already reports
    /// `i` as a voter (promoted before `World::groups` recorded it) or whose
    /// most up-to-date live peer already lists `i` as a voter, excluding
    /// voters already removed from `g`.
    fn votes_in(&self, i: usize) -> BTreeSet<GroupId> {
        let mut groups: BTreeSet<GroupId> = self.groups.iter().filter(|(_, voters)| voters.contains(&i)).map(|(g, _)| *g).collect();
        if let Some(m) = self.nodes[i].machine.as_ref() {
            for (g, v) in m.debug_raft() {
                if v.voter && !groups.contains(&g) && !self.restored.contains_key(&g) && self.promoted_voter(g, i, v) {
                    groups.insert(g);
                }
            }
        }
        for (&g, voters) in &self.groups {
            if !groups.contains(&g) && !self.restored.contains_key(&g) && !voters.is_empty() && self.peer_counts_voter(g, i) {
                groups.insert(g);
            }
        }
        groups
    }

    /// Whether the most up-to-date live peer in `World::groups[&g]` (strictly
    /// past `rem_commit`, if `i` was previously removed from `g`) lists `i` in
    /// its applied non-joint `debug_voters(g)`.
    fn peer_counts_voter(&self, g: GroupId, i: usize) -> bool {
        let Some(voters) = self.groups.get(&g).filter(|v| !v.is_empty()) else {
            return false;
        };
        let id = self.node_id(i);
        let removed_at = self.removed_voters.get(&(g, i)).copied();
        voters
            .iter()
            .filter_map(|&n| {
                let m = self.nodes[n].machine.as_ref()?;
                let rv = m.debug_raft().into_iter().find_map(|(h, v)| (h == g).then_some(v))?;
                let v = m.debug_voters(g);
                (!v.is_empty() && removed_at.is_none_or(|c| rv.commit > c)).then_some((rv, v))
            })
            .max_by_key(|(rv, v)| (rv.commit, rv.leader, rv.leader.then_some(rv.term), removed_at.is_none() && v.contains(&id)))
            .is_some_and(|(_, v)| v.contains(&id))
    }

    /// Whether node `i` (absent from `World::groups[&g]`, reporting
    /// `view.voter == true`) is a newly promoted voter rather than a stale
    /// voter already removed from `g`.
    fn promoted_voter(&self, g: GroupId, i: usize, view: RaftView) -> bool {
        let Some(voters) = self.groups.get(&g).filter(|v| !v.is_empty()) else {
            return false;
        };
        let id = self.node_id(i);
        if let Some(&rem_commit) = self.removed_voters.get(&(g, i)) {
            let confirmed_by_peer = self.peer_counts_voter(g, i);
            let past_removal = rem_commit > 0 && view.commit > rem_commit;
            if !confirmed_by_peer && !past_removal {
                return false;
            }
        }
        let excluded_by_leader = voters
            .iter()
            .filter_map(|&n| {
                let m = self.nodes[n].machine.as_ref()?;
                let rv = m.debug_raft().into_iter().find_map(|(h, v)| (h == g && v.leader).then_some(v))?;
                Some((rv, m.debug_voters(g)))
            })
            .max_by_key(|(rv, _)| (rv.commit, rv.term))
            .is_some_and(|(rv, v)| !v.is_empty() && !v.contains(&id) && rv.commit >= view.commit);
        !excluded_by_leader
    }

    /// Two of `g`'s voters lost power, the second before the first had
    /// caught up; one of them within a sync period of the lost entry's
    /// commit at `at` (only an unsynced write may go); and a member counted
    /// an unguarded vote or an election by every voter.
    fn double_loss_allowed(&self, g: GroupId, at: u64) -> bool {
        if self.sync_on_commit || !self.unguarded.contains(&g) {
            return false;
        }
        let period = self.nodes.first().map_or(0, |n| n.config.periodic_sync_ms) + self.cfg.extra.sync_lag_ms();
        let seen = COMMIT_SEEN_MS + self.cfg.extra.commit_lag_ms();
        let fresh = at.saturating_sub(seen * MS)..=at + (period + SYNC_LATENCY_MS) * MS;
        self.double_losses.get(&g).is_some_and(|d| d.iter().any(|(a, b)| fresh.contains(a) || fresh.contains(b)))
    }
}

/// A pair of nodes, lower index first (the key of `World::cuts`).
pub(crate) fn pair(a: usize, b: usize) -> (usize, usize) {
    (a.min(b), a.max(b))
}

/// Salt of the RNG the per-seed engine settings come from (apart from the
/// world's, so pinning one setting replays the rest of the seed unchanged).
const KNOB_SALT: u64 = 0x5EED_C0F1_6000_0001;
/// Salt of the RNG that damages files.
const DAMAGE_SALT: u64 = 0xDA3A_6ED0_F11E_0001;
/// This seed's `sync_on_commit`: drawn from the seed, unless `cfg` pins it.
/// One voter always syncs on commit (the engine refuses periodic sync).
pub(crate) fn draw_sync(cfg: &SimConfig) -> bool {
    let mut rng = ChaCha8Rng::seed_from_u64(cfg.seed ^ KNOB_SALT);
    let sync = rng.gen_bool(0.7) || cfg.voters == Voters::ONE;
    cfg.sync_on_commit.unwrap_or(sync)
}

/// When data sent now with `delay` arrives, given the link's FIFO floor.
pub(crate) fn fifo_at(now: u64, delay: u64, next_at: u64) -> u64 {
    now.saturating_add(delay).max(next_at)
}

/// Address naming: `n<id>:client`, `n<id>:peer`, `n<id>:control`.
pub(crate) fn addr(i: usize, kind: &str) -> String {
    format!("n{}:{kind}", i + 1)
}

/// Which node and listener an address names.
pub(crate) fn resolve(a: &str) -> Option<(usize, Listener)> {
    let rest = a.strip_prefix('n')?;
    let (id, kind) = rest.split_once(':')?;
    let id: usize = id.parse().ok()?;
    let listener = match kind {
        "client" => Listener::Client,
        "peer" => Listener::Peer,
        "control" => Listener::Control,
        _ => return None,
    };
    id.checked_sub(1).map(|i| (i, listener))
}

/// Home DC of a key among `dcs` DCs (ids from 1).
pub(crate) fn home_dc(b: Key, dcs: u16) -> DcId {
    let dcs = u64::from(dcs.max(1));
    // `% dcs` < 65536, so the conversion cannot fail.
    DcId(u16::try_from(b.id.saturating_sub(1) % dcs).unwrap_or(0) + 1)
}

/// DC of node index `i` when every DC has `per_dc` nodes.
pub(crate) fn dc_of_node(i: usize, per_dc: usize) -> DcId {
    DcId(u16::try_from(i / per_dc.max(1)).unwrap_or(u16::MAX - 1) + 1)
}

/// Node `i`'s id (`World::node_id`): the `per_dc` voting nodes of every
/// DC come first, then the `readers` read-only engines of every DC,
/// numbered in their DC after its voting nodes.
pub(crate) fn node_id_in(i: usize, per_dc: usize, dcs: u16, readers: usize) -> NodeId {
    let voting = per_dc.max(1) * usize::from(dcs.max(1));
    if i < voting || readers == 0 {
        return node_id_of(i, per_dc);
    }
    let r = i - voting;
    let dc = DcId(u16::try_from(r / readers).unwrap_or(u16::MAX - 1) + 1);
    NodeId::in_dc(dc, (per_dc.max(1) + r % readers) as u64 + 1).expect("a DC has fewer than 2^48 nodes")
}

/// Node `i`'s id with `per_dc` nodes per DC (`World::node_id`).
pub(crate) fn node_id_of(i: usize, per_dc: usize) -> NodeId {
    let per_dc = per_dc.max(1);
    NodeId::in_dc(dc_of_node(i, per_dc), (i % per_dc) as u64 + 1).expect("a DC has fewer than 2^48 nodes")
}

fn engine_config(i: usize, node: NodeId, tune: &Tune, sync_on_commit: bool, memory_mib: u64, voters: Voters) -> EngineConfig {
    EngineConfig {
        node,
        dc: node.dc().expect("a node id holds its DC"),
        data_dir: format!("/sim/n{}", i + 1),
        core: None,
        client_addr: addr(i, "client"),
        peer_addr: addr(i, "peer"),
        control_addr: addr(i, "control"),
        sync_on_commit,
        periodic_sync_ms: 10,
        voters,
        boot_id: 1,
        memory_mib,
        read_only: false,
        tune: tune.clone(),
        load: None,
    }
}

mod clocks;
mod copies;
mod extra;
mod feed;
mod grow;
mod relay;

#[cfg(test)]
mod completeness_tests;

#[cfg(test)]
mod lost_window_tests;

#[cfg(test)]
mod restore_tests;

#[cfg(test)]
mod cross_dc_restore_tests;

#[cfg(test)]
mod one_voter_move_tests;

#[cfg(test)]
mod grow_tests;

#[cfg(test)]
mod feed_crash_tests;

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn fifo_never_reorders_one_link() {
        assert_eq!(fifo_at(10, 5, 0), 15);
        assert_eq!(fifo_at(10, 5, 40), 40);
        assert_eq!(fifo_at(u64::MAX, 5, 0), u64::MAX);
    }

    #[test]
    fn addresses_resolve() {
        assert_eq!(resolve(&addr(0, "peer")), Some((0, Listener::Peer)));
        assert_eq!(resolve("n3:client"), Some((2, Listener::Client)));
        assert_eq!(resolve("n2:control"), Some((1, Listener::Control)));
        assert_eq!(resolve("n0:peer"), None);
        assert_eq!(resolve("n1:other"), None);
        assert_eq!(resolve("x1:peer"), None);
        assert_eq!(resolve("n1peer"), None);
    }

    #[test]
    fn a_hint_names_the_node_of_its_id_in_its_dc() {
        let w = crate::kv::world(SimConfig { dcs: 2, nodes: 3, ..SimConfig::default() });
        let last = w.node_id(5);
        assert_eq!(last, NodeId::in_dc(DcId(2), 3).unwrap());
        assert_eq!(w.hinted_node(Some(last), Some(0)), Some(5));
        assert_eq!(w.hinted_node(Some(last), None), Some(5));
        assert_eq!(w.hinted_node(Some(last), Some(5)), None, "the node asked itself");
        assert_eq!(w.hinted_node(Some(NodeId(6)), Some(0)), None, "an id of no node here, though 6 nodes run");
        assert_eq!(w.hinted_node(None, Some(0)), None);
    }

    #[test]
    fn engine_config_names_its_listeners() {
        let c = engine_config(1, node_id_of(1, 1), &Tune::default(), true, 1024, Voters::THREE);
        assert_eq!(c.node, NodeId::in_dc(DcId(2), 1).unwrap(), "the first node of DC 2");
        assert_eq!(c.dc, DcId(2));
        assert_eq!(c.peer_addr, "n2:peer");
        assert!(c.sync_on_commit);
        assert_eq!((c.memory_mib, c.tune.log_ram_bytes), (1024, Tune::default().log_ram_bytes));
    }

    #[test]
    fn sync_is_drawn_per_seed_unless_pinned_and_memory_is_the_configured_budget() {
        let cfg = |seed, sync, memory| SimConfig { seed, sync_on_commit: sync, memory_mib: memory, ..SimConfig::default() };
        assert_eq!(SimConfig::default().memory_mib, MEMORY_MIB_MIN, "the sim runs at the floor");
        let drawn: Vec<bool> = (1..=200).map(|s| draw_sync(&cfg(s, None, MEMORY_MIB_MIN))).collect();
        assert!(drawn.iter().any(|k| *k) && drawn.iter().any(|k| !k), "both sync modes occur");
        for (s, sync) in (1..=200).zip(&drawn) {
            assert_eq!(draw_sync(&cfg(s, Some(!sync), MEMORY_MIB_MIN)), !sync, "a pin wins");
            assert_eq!(draw_sync(&cfg(s, None, 4096)), *sync, "the budget does not change the draw");
        }
        let w = crate::kv::world(cfg(5, Some(false), 2048));
        assert!(w.nodes.iter().all(|n| !n.config.sync_on_commit && n.config.memory_mib == 2048));
    }

    /// `--copies --grows --sync off` must still give initial 1-voter engines
    /// `sync_on_commit = true` (since `Node::new` refuses 1-voter periodic
    /// sync) while 3-voter engines honor `sync_on_commit = false`.
    #[test]
    fn grows_with_sync_off_keeps_sync_on_commit_for_one_voter_engines() {
        let mut saw_one = false;
        let mut saw_three = false;
        for seed in 1..=10 {
            let mut w = crate::kv::world(SimConfig {
                seed,
                dcs: 1,
                nodes: 4,
                sync_on_commit: Some(false),
                extra: Extra { copies: true, grows: true, ..Extra::default() },
                ..SimConfig::default()
            });
            for i in 0..w.nodes.len() {
                if w.nodes[i].config.voters == Voters::ONE {
                    assert!(w.nodes[i].config.sync_on_commit, "seed {seed} node {i}: 1-voter engine must sync on commit");
                    if !saw_one {
                        w.start_node(i);
                        assert!(w.node_up(i), "seed {seed} node {i}: 1-voter engine must start without fatal exit");
                    }
                    saw_one = true;
                } else {
                    saw_three = true;
                    assert!(!w.nodes[i].config.sync_on_commit, "seed {seed} node {i}: 3-voter engine must honor sync_on_commit=false");
                }
            }
            if saw_one && saw_three {
                break;
            }
        }
        assert!(saw_one && saw_three, "expected both 1-voter and 3-voter initial engines");
    }

    /// With `Extra::grows`:
    /// - `World::sync_on_commit` (`always_synced`) must stay `true` when every
    ///   engine syncs on commit (pinned `Some(true)` or 3-voter random draw
    ///   `true`) and `!sync_changes`, so `double_loss_allowed` does not excuse
    ///   a lost commit on a synced run.
    /// - Under random sync (`sync_on_commit: None`), initial 3-voter engines
    ///   must follow the `Voters::THREE` draw (matching `drive_growth`), while
    ///   initial 1-voter engines keep `sync_on_commit = true`.
    #[test]
    fn grows_sync_mode_tracks_three_voter_draw_and_keeps_always_synced() {
        let mut w = crate::kv::world(SimConfig {
            seed: 1,
            dcs: 1,
            nodes: 4,
            sync_on_commit: Some(true),
            extra: Extra { copies: true, grows: true, ..Extra::default() },
            ..SimConfig::default()
        });
        assert!(w.sync_on_commit, "grows with sync_on_commit=true must keep World::sync_on_commit=true");
        assert!(w.nodes.iter().all(|n| n.config.sync_on_commit));
        let g = *w.groups.keys().next().unwrap();
        w.set_group_voters(g, vec![0, 1, 2]);
        w.unguarded.insert(g);
        w.now = 60_000 * MS;
        w.note_power_loss(0);
        w.now = 61_000 * MS;
        w.note_power_loss(1);
        assert!(!w.double_loss_allowed(g, 60_000 * MS), "grows with sync_on_commit=true must not excuse a lost commit");

        let w_chg = crate::kv::world(SimConfig {
            seed: 1,
            dcs: 1,
            nodes: 4,
            sync_on_commit: Some(true),
            extra: Extra { copies: true, grows: true, sync_changes: true, ..Extra::default() },
            ..SimConfig::default()
        });
        assert!(!w_chg.sync_on_commit, "sync_changes must still clear World::sync_on_commit");

        let mut saw_synced_three = false;
        let mut saw_periodic_three = false;
        let mut saw_periodic_one = false;
        for seed in 1..=100 {
            let three_sync = draw_sync(&SimConfig { seed, voters: Voters::THREE, ..SimConfig::default() });
            let w = crate::kv::world(SimConfig {
                seed,
                dcs: 1,
                nodes: 4,
                sync_on_commit: None,
                extra: Extra { copies: true, grows: true, ..Extra::default() },
                ..SimConfig::default()
            });
            assert_eq!(w.sync_on_commit, three_sync, "seed {seed}: World::sync_on_commit must match 3-voter draw");
            for (i, slot) in w.nodes.iter().enumerate() {
                if slot.config.voters == Voters::ONE {
                    assert!(slot.config.sync_on_commit, "seed {seed} node {i}: 1-voter engine must sync on commit");
                    if !three_sync {
                        saw_periodic_one = true;
                    }
                } else {
                    assert_eq!(slot.config.sync_on_commit, three_sync, "seed {seed} node {i}: initial 3-voter engine must follow 3-voter draw");
                    if three_sync {
                        saw_synced_three = true;
                    } else {
                        saw_periodic_three = true;
                    }
                }
            }
            if saw_synced_three && saw_periodic_three && saw_periodic_one {
                break;
            }
        }
        assert!(saw_synced_three && saw_periodic_three && saw_periodic_one, "expected both synced and periodic 3-voter draws");
    }

    /// (Seed 91404567: the first voter was back for 5 s, but cut off from
    /// every leader, when the second lost power.)
    #[test]
    fn a_lost_commit_is_allowed_only_after_overlapping_power_losses_a_member_counted() {
        let cfg = |sync| SimConfig { seed: 5, sync_on_commit: Some(sync), ..SimConfig::default() };
        let mut w = crate::kv::world(cfg(false));
        let g = *w.groups.keys().next().unwrap();
        let v = w.groups[&g].clone();
        w.unguarded.insert(g);
        let lose = |w: &mut World<_, _>, i: usize, at: u64| {
            w.now = at;
            w.note_power_loss(i);
        };
        let at = 60_000 * MS;
        assert!(!w.double_loss_allowed(g, at), "no power loss");
        lose(&mut w, v[0], MS);
        w.behind.clear();
        lose(&mut w, v[1], at);
        assert!(!w.double_loss_allowed(g, at), "the first had caught up");
        lose(&mut w, v[1], at + MS);
        assert!(!w.double_loss_allowed(g, at), "the same voter twice");
        lose(&mut w, v[0], at + 9_000 * MS);
        assert!(w.double_loss_allowed(g, at), "the second had not caught up, however long it took");
        assert!(!w.double_loss_allowed(g, at + 3_000 * MS), "older than a sync period: it was synced");
        // A member acked it and lost power; the leader stood still, or the
        // ack was held up, and it saw the commit only then.
        let late = at + 9_600 * MS;
        assert!(!w.double_loss_allowed(g, late), "nothing delays an ack that long");
        w.cfg.extra.pause_ms = 600;
        assert!(w.double_loss_allowed(g, late));
        w.unguarded.clear();
        assert!(!w.double_loss_allowed(g, late), "no member counted it");
        w.unguarded.insert(g);
        w.sync_on_commit = true;
        assert!(!w.double_loss_allowed(g, late), "sync on commit never loses an acked write");
    }

    #[test]
    fn one_voter_always_syncs_on_commit() {
        for seed in 1..=20 {
            let cfg = SimConfig { seed, voters: Voters::ONE, ..SimConfig::default() };
            assert!(draw_sync(&cfg), "seed {seed}");
        }
    }

    #[test]
    fn every_dc_serves_every_key_vshard_and_homes_follow_the_directory() {
        let mut w = two_dc_world();
        for b in w.keys() {
            for dc in [DcId(1), DcId(2)] {
                let g = w.group_in(dc, b).expect("served in every DC");
                assert_eq!(w.group_dc[&g], dc);
            }
        }
        let b = plinth_kvtest::key(1);
        assert_eq!(w.home_of(b), DcId(1));
        w.homes.insert(b, (DcId(2), DirEpoch(1)));
        assert_eq!(w.home_of(b), DcId(2));
        assert_eq!(w.group_of_key(b), w.group_in(DcId(2), b));
    }

    /// A batch written long before is late only if the group had a leader
    /// for a while when it applied.
    #[test]
    fn an_old_batch_a_new_leader_applies_is_not_late() {
        let late = |led_ms: u64| {
            let mut w = two_dc_world();
            let g = GroupId(1);
            w.times.insert(g, (LogTime(WALL_BASE_MS + 40_000), 100_000 * MS));
            w.led_since.insert(g, (2, led_ms * MS));
            w.check_last_times(60_000 * MS);
            w.history.wrong_times.len()
        };
        assert_eq!((late(99_000), late(90_000)), (0, 1));
    }

    #[test]
    fn homes_and_node_dcs() {
        assert_eq!(home_dc(Key::new(0, 1), 2), DcId(1));
        assert_eq!(home_dc(Key::new(0, 2), 2), DcId(2));
        assert_eq!(home_dc(Key::new(1, 3), 2), DcId(1));
        assert_eq!(home_dc(Key::new(0, 7), 1), DcId(1));
        assert_eq!(home_dc(Key::new(0, 7), 0), DcId(1));
        assert_eq!(dc_of_node(0, 3), DcId(1));
        assert_eq!(dc_of_node(2, 3), DcId(1));
        assert_eq!(dc_of_node(3, 3), DcId(2));
    }

    #[test]
    fn seeds_with_read_replicas_pass_and_replicas_answer_reads() {
        let mut replica_reads = 0;
        for seed in 1..=4 {
            let r = crate::kv::run(SimConfig { seed, readers: 2, ..SimConfig::default() });
            assert!(r.violations.is_empty(), "seed {seed}: {:?}", r.violations.first());
            assert!(r.history.notes.iter().any(|n| n.contains("read replicas")), "seed {seed}: no replica plan");
            replica_reads += r.replica_reads;
        }
        assert!(replica_reads > 0, "no read went to a replica");
    }

    /// `followers: Some(Off)` is a hard off: the helper never sets a
    /// group's followers, and no read is counted as a follower's (a read
    /// the leader answers is the leader's, whatever a helper last heard).
    #[test]
    fn followers_off_sends_no_follower_setting_and_counts_no_follower_read() {
        for seed in 1..=8 {
            let r = crate::kv::run(SimConfig { seed, sync_on_commit: Some(false), ..SimConfig::default() });
            assert_eq!(r.follower_reads, 0, "seed {seed}");
            assert!(!r.history.notes.iter().any(|n| n.contains(" followers ")), "seed {seed}: a follower setting was sent");
        }
    }

    #[test]
    fn read_only_engines_come_after_every_dcs_voting_nodes() {
        let id = |i| node_id_in(i, 3, 2, 2);
        assert_eq!(id(3), NodeId::in_dc(DcId(2), 1).unwrap(), "voting nodes as before");
        assert_eq!(id(6), NodeId::in_dc(DcId(1), 4).unwrap());
        assert_eq!(id(7), NodeId::in_dc(DcId(1), 5).unwrap());
        assert_eq!(id(8), NodeId::in_dc(DcId(2), 4).unwrap());
        assert_eq!(node_id_in(4, 3, 2, 0), node_id_of(4, 3));
        let w = crate::kv::world(SimConfig { readers: 2, ..SimConfig::default() });
        assert_eq!((w.nodes.len(), w.readers_in(DcId(2))), (10, vec![8, 9]));
        assert!(w.nodes[8].config.read_only && !w.nodes[5].config.read_only);
    }

    #[test]
    fn two_dc_world_has_disjoint_groups_and_per_dc_maps() {
        let w = two_dc_world();
        assert_eq!(w.nodes.len(), 6);
        assert_eq!(w.groups.len(), 4);
        for (g, voters) in &w.groups {
            let dc = w.group_dc[g];
            assert!(voters.iter().all(|n| w.node_dc(*n) == dc), "group {g:?} spans DCs");
        }
        for (dc, map) in &w.maps {
            assert!(map.values().all(|(g, e)| w.group_dc[g] == *dc && *e == MapEpoch(1)));
        }
        for b in w.keys() {
            let g = w.group_of_key(b).unwrap();
            assert_eq!(w.group_dc[&g], w.home_of(b));
        }
        assert_eq!(w.nodes[4].config.dc, DcId(2));
    }

    /// A two-DC world (machines are built only when it runs).
    fn two_dc_world() -> crate::kv::KvWorld {
        crate::kv::two_dc_world()
    }

    /// Run `Allocate` on node 0 and return its answer and when it comes.
    fn allocate(w: &mut crate::kv::KvWorld, file: plinth_core::io::FileId) -> (u64, Result<(), IoError>) {
        let token = plinth_core::io::Token { tag: 1, group: 0, seq: 7 };
        w.execute(0, Output::Allocate { token, file, len: 1 << 20 });
        let (at, input) = complete_next(w);
        match input {
            Input::Allocated { token: t, result } if t == token => (at, result),
            _ => panic!("not an Allocated input"),
        }
    }

    /// Pop the next event, a disk completion of node 0, and complete it:
    /// when it was due and the input it reports.
    fn complete_next(w: &mut crate::kv::KvWorld) -> (u64, Input) {
        let Some(Reverse(s)) = w.queue.pop() else { panic!("no completion scheduled") };
        let Event::Disk { node: 0, inc, id } = s.event else { panic!("not a disk completion: {:?}", s.event) };
        (s.at, w.finish_io(0, inc, id).expect("still pending"))
    }

    /// The pending disk events of the queue, in due order: (due, id).
    fn pending_disk(w: &mut crate::kv::KvWorld) -> Vec<(u64, u64, u64)> {
        let mut v: Vec<(u64, u64, u64)> = std::mem::take(&mut w.queue)
            .into_iter()
            .filter_map(|Reverse(s)| match s.event {
                Event::Disk { node: 0, inc, id } => Some((s.at, inc, id)),
                _ => None,
            })
            .collect();
        v.sort_unstable();
        v
    }

    fn token(seq: u64) -> Token {
        Token { tag: 1, group: 0, seq }
    }

    /// Effects used to land at submission, so a sync submitted
    /// after a write always covered it. Now a write lands only when it
    /// completes, and a sync that completes first does not cover it.
    #[test]
    fn a_write_lands_at_completion_and_an_earlier_sync_misses_it() {
        let mut w = two_dc_world();
        let (f, _) = w.nodes[0].disk.open("log/a", true).unwrap();
        w.nodes[0].disk.sync_dir("log").unwrap();
        w.execute(0, Output::Write { token: token(1), file: f, offset: 0, data: b"abc".to_vec() });
        assert_eq!(w.nodes[0].disk.read_path("log/a"), Some(vec![]), "nothing lands at submission");
        w.execute(0, Output::Sync { token: token(2), file: f });
        let mut due = pending_disk(&mut w);
        assert_eq!(due.len(), 2);
        // The sync completes first, then the write.
        due.sort_by_key(|(_, _, id)| std::cmp::Reverse(*id));
        let results: Vec<Input> = due.iter().map(|(_, inc, id)| w.finish_io(0, *inc, *id).unwrap()).collect();
        assert!(matches!(results[0], Input::Synced { result: Ok(()), .. }));
        assert!(matches!(results[1], Input::Written { result: Ok(()), .. }));
        assert_eq!(w.nodes[0].disk.read_path("log/a"), Some(b"abc".to_vec()), "readable once landed");
        let mut lost = false;
        for seed in 0..32 {
            let mut d = w.nodes[0].disk.clone();
            d.power_loss(&mut ChaCha8Rng::seed_from_u64(seed), false);
            lost |= d.read_path("log/a") == Some(vec![]);
        }
        assert!(lost, "the write was not covered by the sync that finished before it");
    }

    /// Periodic mode's syncfs covers the writes landed before it was
    /// issued, in every file, once it lands; not a write landing while it
    /// runs, and nothing while it is still in flight (a power cut then).
    #[test]
    fn a_syncfs_covers_what_landed_before_its_issue_once_it_lands() {
        // (syncfs lands before the power cut, file, survives in all seeds)
        let cases = [(true, "log/1/a", true), (true, "log/2/b", false), (false, "log/1/a", false)];
        for (lands, path, always) in cases {
            let mut survived = 0;
            for seed in 0..32 {
                let mut w = two_dc_world();
                let (a, _) = w.nodes[0].disk.open("log/1/a", true).unwrap();
                let (b, _) = w.nodes[0].disk.open("log/2/b", true).unwrap();
                w.nodes[0].disk.sync_dir("log/1").unwrap();
                w.nodes[0].disk.sync_dir("log/2").unwrap();
                w.execute(0, Output::Write { token: token(1), file: a, offset: 0, data: b"a".to_vec() });
                complete_next(&mut w);
                w.execute(0, Output::SyncFs { token: token(2) });
                // Lands while the syncfs runs.
                w.execute(0, Output::Write { token: token(3), file: b, offset: 0, data: b"b".to_vec() });
                // Submitted first, the syncfs has the lower id.
                let due = pending_disk(&mut w);
                assert_eq!(due.len(), 2);
                let inc = due[0].1;
                let syncfs = due.iter().map(|d| d.2).min().unwrap();
                let write = due.iter().map(|d| d.2).max().unwrap();
                w.finish_io(0, inc, write).unwrap();
                if lands {
                    assert!(matches!(w.finish_io(0, inc, syncfs), Some(Input::Synced { result: Ok(()), .. })));
                }
                w.nodes[0].disk.power_loss(&mut ChaCha8Rng::seed_from_u64(seed), false);
                survived += usize::from(w.nodes[0].disk.read_path(path).is_some_and(|d| !d.is_empty()));
            }
            if always {
                assert_eq!(survived, 32, "{path}: a write landed before the syncfs's issue was lost after it landed");
            } else {
                assert!(survived < 32, "{path} (syncfs landed: {lands}): durable without a syncfs covering it");
            }
        }
    }

    #[test]
    fn a_file_op_keeps_its_file_after_the_id_closes_and_renames_land_late() {
        let mut w = two_dc_world();
        let (f, _) = w.nodes[0].disk.open("d/x", true).unwrap();
        w.execute(0, Output::Write { token: token(1), file: f, offset: 0, data: b"z".to_vec() });
        w.execute(0, Output::CloseFile { file: f });
        let (_, input) = complete_next(&mut w);
        assert!(matches!(input, Input::Written { result: Ok(()), .. }), "{input:?}");
        assert_eq!(w.nodes[0].disk.read_path("d/x"), Some(b"z".to_vec()));
        w.execute(0, Output::Rename { token: token(2), from: "d/x".into(), to: "d/y".into() });
        assert!(w.nodes[0].disk.read_path("d/x").is_some(), "not renamed before completion");
        let (_, input) = complete_next(&mut w);
        assert!(matches!(input, Input::Done { result: Ok(()), .. }));
        assert!(w.nodes[0].disk.read_path("d/y").is_some());
        // An id that names nothing fails at completion, without effect.
        w.execute(0, Output::Read { token: token(3), file: f, offset: 0, len: 4 });
        let (_, input) = complete_next(&mut w);
        assert!(matches!(input, Input::Read { result: Err(IoError::Os(_)), .. }), "{input:?}");
    }

    #[test]
    fn a_crash_settles_operations_in_flight() {
        // A power loss drops them; a killed process leaves some landed.
        let mut landed = 0;
        for seed in 0..32 {
            for power in [true, false] {
                let mut w = crate::kv::world(SimConfig { seed, ..SimConfig::default() });
                w.start_node(0);
                let (f, _) = w.nodes[0].disk.open("log/b", true).unwrap();
                w.nodes[0].disk.sync_dir("log").unwrap();
                w.execute(0, Output::Write { token: token(1), file: f, offset: 0, data: b"q".to_vec() });
                let (inc, id) = (w.nodes[0].inc, w.next_io);
                w.crash(0, power);
                assert!(w.nodes[0].pending.is_empty());
                assert_eq!(w.finish_io(0, inc, id), None, "a stale completion does nothing");
                let got = w.nodes[0].disk.read_path("log/b");
                if power {
                    assert_eq!(got, Some(vec![]), "nothing in flight survives a power loss");
                } else {
                    landed += usize::from(got == Some(b"q".to_vec()));
                }
            }
        }
        assert!(landed > 0 && landed < 32, "a kill finishes some operations in flight, not all");
    }

    #[test]
    fn partitions_cut_pairs_and_heal_by_count() {
        let mut w = two_dc_world();
        for i in 0..w.nodes.len() {
            w.start_node(i);
        }
        w.partition(vec![pair(0, 1), pair(0, 2)], vec![0], "node 1 isolated".into());
        w.partition(vec![pair(1, 0)], vec![0, 1], "link 1-2".into());
        assert!(w.cut(0, 1) && w.cut(1, 0) && w.cut(2, 0) && !w.cut(1, 2) && !w.cut(0, 0));
        assert_eq!(w.out_nodes(), [0, 1].into_iter().collect(), "node 3 is not out: it only lost node 1");
        w.heal(Heal::Partition(vec![pair(0, 1), pair(0, 2)], vec![0]));
        assert!(w.cut(0, 1), "still cut by the second partition");
        assert!(!w.cut(0, 2));
        assert_eq!(w.out_nodes(), [0, 1].into_iter().collect());
        w.heal(Heal::Partition(vec![pair(0, 1)], vec![0, 1]));
        assert!(w.cuts.is_empty());
        assert!(w.out_nodes().is_empty());
    }

    #[test]
    fn faults_keep_at_most_max_out_nodes_out_and_reach_two() {
        for max_out in [1usize, 2] {
            let mut w = crate::kv::world(SimConfig { seed: 3, max_out, ..SimConfig::default() });
            for i in 0..w.nodes.len() {
                w.start_node(i);
            }
            w.faults_on = true;
            let mut most = 0;
            for _ in 0..3_000 {
                w.inject_fault();
                most = most.max(w.out_nodes().len());
                assert!(most <= max_out, "{most} nodes out with max_out {max_out}");
                // Heal and restart now and then, so faults keep coming.
                if w.rng.gen_bool(0.3) {
                    w.cuts.clear();
                    w.cut_off.clear();
                    for i in 0..w.nodes.len() {
                        if !w.node_up(i) {
                            w.start_node(i);
                        }
                    }
                }
            }
            assert_eq!(most, max_out, "max_out {max_out} is reached");
        }
    }

    #[test]
    fn allocate_answers_after_a_disk_delay_and_changes_nothing() {
        let mut w = two_dc_world();
        let (f, _) = w.nodes[0].disk.open("log/a", true).unwrap();
        w.nodes[0].disk.write(f, 0, b"abc").unwrap();
        let (at, result) = allocate(&mut w, f);
        assert_eq!(result, Ok(()));
        assert!(at > w.now, "answered after a delay");
        assert_eq!(w.nodes[0].disk.read(f, 0, 100).unwrap(), b"abc");
        // An unknown or closed file is an error, not a panic.
        let (_, unknown) = allocate(&mut w, plinth_core::io::FileId(999));
        assert!(unknown.is_err());
        w.nodes[0].disk.close(f);
        let (_, closed) = allocate(&mut w, f);
        assert!(closed.is_err());
    }

    #[test]
    fn allocate_sometimes_fails_while_faults_run() {
        let mut w = two_dc_world();
        let (f, _) = w.nodes[0].disk.open("log/a", true).unwrap();
        w.nodes[0].disk.write(f, 0, b"abc").unwrap();
        w.faults_on = true;
        let results: Vec<_> = (0..400).map(|_| allocate(&mut w, f).1).collect();
        assert!(results.contains(&Err(IoError::Os(EOPNOTSUPP))), "some fail");
        assert!(results.contains(&Ok(())), "most succeed");
        assert_eq!(w.nodes[0].disk.read(f, 0, 100).unwrap(), b"abc", "failures change nothing");
        w.faults_on = false;
        assert!((0..100).all(|_| allocate(&mut w, f).1.is_ok()), "no injected failures without faults");
    }

    #[test]
    fn wan_delay_only_between_dcs() {
        let mut w = two_dc_world();
        for _ in 0..50 {
            assert_eq!(w.wan_delay(0, 2), 0);
            let d = w.wan_delay(1, 4);
            assert!((WAN_MS.start * MS..WAN_MS.end * MS).contains(&d), "{d}");
        }
    }

    #[test]
    fn scheduled_orders_by_time_then_seq() {
        let a = Scheduled { at: 1, seq: 2, event: Event::Sample };
        let b = Scheduled { at: 1, seq: 3, event: Event::Sample };
        let c = Scheduled { at: 0, seq: 9, event: Event::Sample };
        assert!(a < b && c < a);
    }
}
