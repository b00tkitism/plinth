//! The engine process as a sans-IO machine.
//!
//! `Node` implements `plinth_core::io::Machine`. The runtime (io_uring) and
//! the simulator drive it identically: every input is handled to completion,
//! outputs are appended, nothing blocks and nothing reads a clock or a file.
//!
//! Layout:
//! - `lib.rs` (this file): inputs, connections, routing of requests and
//!   peer frames, the control channel, timers;
//! - `group`: one member of one Raft group; `leader`: the leader role with
//!   the state, batching, reads, outbox and files;
//! - small pure parts with their own tests: `batch`, `admission`,
//!   `routing`, `outbox`, `trim`, `files`, `fds`, `peers`, `conns`, `groups`,
//!   `uploads`.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

mod ackgate;
mod admission;
mod batch;
mod cache;
mod conns;
mod dirty;
mod durable;
mod env;
mod fds;
mod feed;
/// The segment scan a leader answers `ReadFeed` with, for a feed relay
/// that reads the same segments from S3 (`plinth-feedrelay`).
pub use feed::{scan, QuietSpans, Scanned, Stop, FEED_READ_MIN};
mod clock;
mod files;
mod framing;
mod group;
pub use group::RaftView;
pub use learned::LearnedCounts;
mod groups;
mod handed;
mod handover;
mod leader;
mod logging;
mod mirror;
mod outbox;
mod peers;
mod probes;
mod raft_id;
mod learned;
mod leave;
mod downloads;
mod routing;
mod load;
mod sink;
mod space;
mod spare;
mod stats;
mod subs;
mod sweep;
mod takeover;
mod trim;
mod unitload;
mod uploads;

#[cfg(test)]
mod cache_cluster_tests;
#[cfg(test)]
mod cluster_tests;
#[cfg(test)]
mod follower_tests;
#[cfg(test)]
mod lease_tests;
#[cfg(test)]
mod replica_tests;
#[cfg(test)]
mod lost_tail_tests;
#[cfg(test)]
mod mirror_tests;
#[cfg(test)]
mod mixed_sync_tests;
#[cfg(test)]
mod member_start_tests;
#[cfg(test)]
mod one_voter_tests;
#[cfg(test)]
mod scale_bench_tests;
#[cfg(test)]
mod leave_tests;
#[cfg(test)]
mod standby_tests;
#[cfg(test)]
mod stream_epoch_tests;

// The readers of incoming byte streams, for `cargo
// fuzz` and tests.
#[cfg(any(test, feature = "testkit"))]
#[doc(hidden)]
pub mod testkit;

#[cfg(any(test, fuzzing, feature = "testkit"))]
#[doc(hidden)]
pub mod fuzz;

use crate::admission::{cache_target, memory_level, MemoryLevel, WriteGate, CLIENT_INFLIGHT_MAX};
use crate::cache::{IndexCache, INDEX_SHARE};
use crate::clock::{Clock, GroupTimes, ServerClock};
use crate::conns::{Conns, Kind};
use crate::dirty::Dirty;
use crate::durable::PeriodicNodes;
use crate::env::{Env, SyncFsMarks};
use crate::fds::{fd_budget, DiskReads};
use crate::group::{conf_state, tick_ms, Group};
use crate::groups::Groups;
use crate::leave::{Leaves, Past, LEFT};
use crate::peers::Peers;
use crate::routing::Routing;
use crate::spare::{Slice, SpareQueues};
use crate::sink::{Class, ClientRef, Sink};
use crate::space::{Disks, SLOW_FOR_MS, SLOW_MS, UNFIT_LEAVES_MS, UNFIT_MS};
use crate::subs::Subs;
use crate::stats::{DiskBytes, NodeStats, RamReport, Refusal, WriteTimes};
use crate::takeover::{SnapEnd, TakeOver, Taken};
use crate::uploads::Uploads;
use std::fmt::Write as _;
use plinth_core::config::{EngineConfig, GroupTune, Voters, MEMORY_MIB_MIN};
use plinth_core::control::{Admin, DiskSpace, FromEngine, ToEngine, Uploaded};
use plinth_core::engine::{CoreAnswer, CoreError, Engine, ReplyClass, Route};
use plinth_state::hooks::LeaderEngine;
use plinth_core::io::{tag, ConnId, Input, IoError, Listener, Machine, Output, Token};
use plinth_core::limits::{BATCH_CLOSE_MAX, CLIENT_BATCH_MAX_ITEMS, CLIENT_FRAME_MAX};
use plinth_core::peer::{DurableMark, PeerMsg, Restore, FORWARD_HOPS_MAX};
use plinth_core::request::{ClientRequest, CoreRequestRef};
use plinth_core::{DcId, FastMap, GroupId, MapEpoch, Mono, NodeId, VShardId};
use plinth_core::feed::FeedFrom;
use plinth_wire::{from_bytes, ClientFrame, Wire};
use prost::Message as _;
use raft::eraftpb::{ConfState, Message as RaftMessage, MessageType};
use raft::StateRole;
use slog::{error, info, warn, Logger};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// Rounds of "step groups, route their output" per settle. Loopback traffic
/// (outbox frames to this same process) can create more work; anything
/// left continues on the next wake.
const SETTLE_ROUNDS_MAX: usize = 8;
/// Why a read-only engine (`EngineConfig::read_only`) refuses a group
/// that would make it a voter.
const READ_ONLY_VOTER: &str = "a read-only engine holds read replicas only, never a voter";
/// Why an engine of 1-voter groups refuses to join one.
const ONE_VOTER_JOINS: &str = "this engine runs voters = 1: a group has one voter, and no other engine joins it";
/// Bytes of log one spare-time slice applies (`Machine::idle`): small, so
/// an input that arrives meanwhile waits at most about one slice.
const SPARE_SLICE_BYTES: usize = 32 << 10;
/// Messages to the helper kept while it is disconnected (status excluded).
const HELPER_PENDING_MAX: usize = 65_536;
/// Status and memory accounting interval.
const STATUS_MS: u64 = 1_000;
/// Most senders counted in `peer_rx` (a trace counter; node ids are few).
const PEER_RX_TRACKED_MAX: usize = 4_096;
/// A connection's partial-frame buffer larger than this is freed once empty.
const PARTIAL_KEEP_MAX: usize = 1 << 20;

/// The engine a node runs (`Node<E>`, `Group<E>`, `Leader<E>`): any
/// leader engine; the node names none of its types.
pub trait NodeEngine:
    LeaderEngine + Engine<Request: Wire, Reply: Wire, Cmd: Wire, Item: Wire, Push: Wire + Clone>
{
}

impl<E> NodeEngine for E where E: LeaderEngine + Engine<Request: Wire, Reply: Wire, Cmd: Wire, Item: Wire, Push: Wire + Clone> {}

/// Engine `E`'s reply carrying an error the node answers with itself.
#[inline]
pub(crate) fn error_reply<E: NodeEngine>(e: CoreError) -> E::Reply {
    E::core_reply(Err(e))
}

/// Engine `E`'s reply to a request the node serves itself (`CoreRequest`).
#[inline]
pub(crate) fn answer_reply<E: NodeEngine>(r: Result<CoreAnswer<E::Cmd>, CoreError>) -> E::Reply {
    match r {
        Ok(answer) => E::core_answer(answer),
        Err(e) => error_reply::<E>(e),
    }
}

/// A peer frame carrying engine `E`'s stream items.
pub(crate) type PeerFrame<E> = PeerMsg<<E as plinth_core::engine::Engine>::Item>;

/// A client frame of engine `E`.
pub(crate) type ClientFrameFor<E> = ClientFrame<
    <E as plinth_core::engine::Engine>::Request,
    <E as plinth_core::engine::Engine>::Reply,
    <E as plinth_core::engine::Engine>::Push,
>;

/// A frame the engine sends with replies only (`Reply`, `ReplyBatch`):
/// the request and push types take no part in its bytes.
type ReplyFrame<R> = ClientFrame<(), R, ()>;

/// Engines asked for their clock at once (`Node::ask_for_clocks`).
const CLOCKS_ASKED: usize = 4;

/// One engine process, serving engine `E`.
pub struct Node<E: NodeEngine> {
    cfg: EngineConfig,
    seed: u64,
    log: Logger,
    exit: bool,
    start_error: Option<String>,
    seq: u64,
    conns: Conns<E::Reply>,
    peers: Peers,
    routing: Routing,
    memory: MemoryLevel,
    /// Refuses client writes while they queue, engine-wide.
    gate: WriteGate,
    /// The engine's read cache of every group this node leads.
    cache: E::Cache,
    /// Open read handles and read job slots of every group (one engine
    /// bound, not one per group).
    disk: DiskReads,
    /// Client push subscriptions.
    subs: Subs<E::Push>,
    /// The connections' feed asks (`CoreRequest::ReadFeed`).
    feeds: feed::FeedAsks,
    /// Spare lists `feed_flush` swaps with the sink's.
    feed_done_scratch: Vec<feed::PartDone>,
    feed_landed_scratch: Vec<GroupId>,
    periodic: PeriodicNodes,
    groups: Groups<Group<E>>,
    unread: Unread,
    dirty: Dirty,
    /// The groups a settle round steps (reused).
    dirty_scratch: Vec<GroupId>,
    /// Uploads until verified, fetches until answered (re-sent on reconnect).
    uploads: Uploads,
    /// `AdminDone` answers produced while the helper was disconnected.
    helper_pending: VecDeque<FromEngine>,
    loopback: VecDeque<PeerFrame<E>>,
    list_seq: Option<u64>,
    tick_seq: Option<u64>,
    /// Groups this engine left, whose files go.
    leaves: Leaves,
    /// Dropped groups' log renames and syncs in flight, by token sequence.
    drops: FastMap<u64, (GroupId, DropStep)>,
    /// Dropped groups on their way out, with the steps to answer.
    dropping: BTreeMap<GroupId, Vec<Admin>>,
    /// Dropped groups whose log is still here: a group restored from one of
    /// them on this engine takes it over.
    set_aside: BTreeSet<GroupId>,
    /// The takeover under way.
    takeover: Option<TakeOver>,
    /// Periodic sync (`sync_on_commit = false`): some log wrote since the
    /// last syncfs was issued (`LogEvent::SyncWanted`). When `sync_seq`,
    /// the engine's one sync timer, fires, one syncfs covers every log.
    sync_wanted: bool,
    /// `Env::merge_room`.
    merge_room: usize,
    sync_seq: Option<u64>,
    /// The syncfs in flight (its token sequence). At most one runs.
    syncfs_seq: Option<u64>,
    /// The sync timer fired while a syncfs ran: issue the next one as soon
    /// as it ends.
    sync_again: bool,
    /// The syncfs calls issued and landed, for leaders whose snapshot
    /// waits for one.
    syncfs_marks: SyncFsMarks,
    /// The logs the syncfs in flight makes durable, each to the index it
    /// had written when the call was issued.
    syncfs_covers: Vec<DurableMark>,
    /// Disk write bytes by stage since the last `take_stats`, and before.
    disk_period: DiskBytes,
    disk_total: DiskBytes,
    /// The armed wake timer: the next settle (see `handle`).
    wake_seq: Option<u64>,
    /// The replica flush timer (`arm_replica_flush`), while armed.
    replica_flush_seq: Option<u64>,
    /// The armed timer for the load generator's `RetryLater` wait (its
    /// input feeds the generator, as every input does).
    load_seq: Option<u64>,
    /// Something asked to be stepped again (`Sink::wake`) where the node
    /// cannot tell which group: the next settle steps every group. Where it
    /// can (a group's step, IO, timer or peer frame) only that group is
    /// marked.
    wake_all: bool,
    /// Groups whose step asked to be stepped again, marked dirty once the
    /// settle round ends (reused).
    woken: Vec<GroupId>,
    /// A burst of N groups with a slice due at once must not cost N
    /// retries on each of the next N wakes. Keep one turn per group.
    waiting_slices: BTreeSet<GroupId>,
    last_slice_turn: Option<GroupId>,
    /// The group that took in the last bytes the settle before allowed
    /// (`IoSink::catch_up_left`): the next one begins with the group after it.
    caught_up_last: Option<GroupId>,
    /// `sink::CATCH_UP_BYTES` (less in tests).
    catch_up_bytes: usize,
    /// Spare-time work: copies with a backlog they apply only with spare
    /// time (`FollowerApply::Spare`), and given-up copies to build again.
    spare_work: SpareQueues,
    /// A spare-time copy here was not fresh at the last tick (or one was
    /// just built again): no given-up copy is built until every one is.
    copies_behind: bool,
    /// Which group's tick is the first, from second to second another: the
    /// helper takes so many reindex jobs, and those that ask first get them.
    first_ticked: usize,
    next_status: Mono,
    /// Self-fence (1-voter engines): when the helper's last keep-alive
    /// came, how long the next may take (`ToEngine::KeepAlive`; 0 = no
    /// fence), and whether the engine is fenced now.
    kept_alive: Mono,
    helper_silence_ms: u64,
    fenced: bool,
    /// When the helper last was in touch with etcd and S3
    /// (`ToEngine::InTouch`); from the first tick on.
    in_touch: Option<Mono>,
    /// The loop is busy (`Input::Load`).
    busy: bool,
    /// What is known of this engine's disk and its peers'.
    disks: Disks,
    /// This engine's disk counts as slow until then (`watch_disk`).
    slow_until: Mono,
    /// The time of this engine's batches.
    clock: Clock,
    /// `Clock::checked` at the last tick.
    clock_checked: bool,
    /// The engine's own periodic ticks, counted, and when the last ran: a
    /// gap above half the allowed silence is a stall, and keep-alives
    /// read before the next tick after it do not count (`Node::keep_alive`).
    ticks: u64,
    last_tick: Option<Mono>,
    fresh_from_tick: u64,
    /// Peer messages received per sending node (trace counter).
    peer_rx: FastMap<NodeId, u64>,
    /// Counters since the last `take_stats`.
    stats: NodeStats,
    /// The in-process load generator (`[load]` in the config).
    load: Option<Box<load::LoadGen<E>>>,
    /// The sink of the last `handle` call, reused by the next one so its
    /// vectors keep their capacity (not grown again every call).
    spare: Option<Sink<E>>,
    /// Emptied vectors swapped with the sink's in `flush`, for the same reason.
    raft_scratch: Vec<(GroupId, RaftMessage)>,
    peer_scratch: Vec<(NodeId, PeerFrame<E>)>,
    reply_scratch: Vec<(ClientRef, E::Reply)>,
}

/// Logs read back at once at a start. Each one takes about 12 MiB of RAM
/// meanwhile, and a disk is as fast with this many as with thousands.
const LOGS_READ_MAX: usize = 16;

/// The groups found on the disk at the start whose logs are not read back
/// yet, lowest id first: every member of a group reads it at about the same
/// time, so the first groups serve long before the last log is read.
#[derive(Default)]
struct Unread {
    waiting: VecDeque<GroupId>,
    /// Being read now, at most `LOGS_READ_MAX`.
    reading: Vec<GroupId>,
}

/// Why the node refuses to start with `config`, if it does.
fn config_error(config: &EngineConfig) -> Option<String> {
    if let Err(e) = config.dc.check() {
        Some(e)
    } else if !config.node.is_in(config.dc) {
        // Raft's 'none' (0) is in no DC's range either.
        Some(format!("node id {} is not in DC {}'s range: node ids are dc << 48 | n, n from 1 (NodeId::in_dc)", config.node.0, config.dc.0))
    } else if config.memory_mib < MEMORY_MIB_MIN {
        Some(format!("memory_mib = {} is below the supported minimum of {} (budgets under 1 GiB are not supported)", config.memory_mib, MEMORY_MIB_MIN))
    } else if config.tune.batch_close_bytes > BATCH_CLOSE_MAX {
        Some(format!("batch_close_bytes = {} is above the most a peer frame has room for, {BATCH_CLOSE_MAX}", config.tune.batch_close_bytes))
    } else if let Some(name) = GroupTune::of(&config.tune).zero() {
        // Every group would go on with the settings it has.
        Some(format!("{name} = 0 is no usable group setting: it must be above 0"))
    } else if config.tune.admission_target_ms > 0 && config.tune.admission_interval_ms == 0 {
        Some("admission_interval_ms = 0 is not usable while admission_target_ms > 0: set admission_interval_ms >= 1 or admission_target_ms = 0".into())
    } else if config.voters == Voters::ONE && !config.sync_on_commit {
        // No other voter has the writes that one power loss would take.
        Some("voters = 1 needs sync_on_commit = true: periodic sync is for groups of 3 voters".into())
    } else {
        None
    }
}

impl<E: NodeEngine> Node<E> {
    /// A node with this configuration. `seed` feeds every random choice
    /// (raft election timeouts, the first id); the runtime passes OS
    /// randomness, the simulator a test seed.
    pub fn new(config: EngineConfig, seed: u64) -> Self {
        let start_error = config_error(&config);
        let me = config.node;
        let dc = config.dc;
        let learned_idle_ms = config.tune.learned_idle_ms;
        let load_cfg = config.load.clone();
        let cache_bytes = usize::try_from(config.tune.cache_mib.saturating_mul(1 << 20)).unwrap_or(usize::MAX);
        let cache = E::cache_new(cache_bytes, &config.tune);
        let gate = WriteGate::new(config.tune.admission_target_ms, config.tune.admission_interval_ms);
        let (caps, peer_addr) = (learned::Caps::of(config.memory_mib).at_most(config.tune.learned_cap), config.peer_addr.clone());
        let mut periodic = PeriodicNodes::default();
        periodic.set(me, !config.sync_on_commit);
        Self {
            cfg: config,
            seed,
            log: logging::node_logger(),
            exit: false,
            start_error,
            // Not 0: other processes may still answer what the process
            // before asked under its ids (`PeerMsg::ReadAnswer`, a fetch).
            seq: seed >> 1,
            conns: Conns::new(),
            // Up to `DOORS_KEPT` doors per DC held, each with its link.
            peers: Peers::new(me, peer_addr, caps.dcs.saturating_mul(learned::DOORS_KEPT), caps.link_queue_bytes, learned_idle_ms),
            routing: Routing::new(dc, caps),
            memory: MemoryLevel::Normal,
            disks: Disks::default(),
            slow_until: Mono(0),
            clock: Clock::default(),
            clock_checked: false,
            gate,
            cache,
            disk: DiskReads { index: IndexCache::new(cache_bytes / INDEX_SHARE), ..DiskReads::new() },
            subs: Subs::default(),
            feeds: feed::FeedAsks::default(),
            feed_done_scratch: Vec::new(),
            feed_landed_scratch: Vec::new(),
            periodic,
            groups: Groups::new(),
            unread: Unread::default(),
            dirty: Dirty::default(),
            dirty_scratch: Vec::new(),
            uploads: Uploads::new(dc),
            helper_pending: VecDeque::new(),
            loopback: VecDeque::new(),
            list_seq: None,
            leaves: Leaves::default(),
            drops: FastMap::default(),
            dropping: BTreeMap::new(),
            set_aside: BTreeSet::new(),
            takeover: None,
            tick_seq: None,
            sync_wanted: false,
            merge_room: 0,
            sync_seq: None,
            syncfs_seq: None,
            sync_again: false,
            syncfs_marks: SyncFsMarks::default(),
            syncfs_covers: Vec::new(),
            disk_period: DiskBytes::default(),
            disk_total: DiskBytes::default(),
            wake_seq: None,
            replica_flush_seq: None,
            load_seq: None,
            wake_all: false,
            woken: Vec::new(),
            waiting_slices: BTreeSet::new(),
            last_slice_turn: None,
            caught_up_last: None,
            catch_up_bytes: sink::CATCH_UP_BYTES,
            spare_work: SpareQueues::default(),
            copies_behind: false,
            first_ticked: 0,
            next_status: Mono(0),
            kept_alive: Mono(0),
            in_touch: None,
            helper_silence_ms: 0,
            fenced: false,
            busy: false,
            ticks: 0,
            last_tick: None,
            fresh_from_tick: 0,
            peer_rx: FastMap::default(),
            stats: NodeStats::default(),
            load: load_cfg.map(|cfg| Box::new(load::LoadGen::new(cfg, me, dc))),
            spare: None,
            raft_scratch: Vec::new(),
            peer_scratch: Vec::new(),
            reply_scratch: Vec::new(),
        }
    }

    /// The process may open `soft` descriptors (`RLIMIT_NOFILE`): size the
    /// read handle cache and the read job bound to leave most of them for
    /// sockets and writes (see `fds::fd_budget`). Call before the first
    /// input (nothing is open yet).
    pub fn set_fd_limit(&mut self, soft: u64) {
        let (handles, jobs) = fd_budget(soft);
        let index = std::mem::take(&mut self.disk.index);
        self.disk = DiskReads { index, ..DiskReads::with_bounds(handles, jobs) };
    }

    /// Counters since the last call, then reset: one line for the node,
    /// one for the stage times of its client writes, one per group member
    /// that did anything, and the RAM line. The runtime prints them
    /// periodically.
    pub fn take_stats(&mut self) -> Vec<String> {
        self.stats.gate_share = self.gate.share();
        let mut out = vec![std::mem::take(&mut self.stats).line()];
        let mut writes = WriteTimes::default();
        let mut copies = CopyCounts::default();
        for (id, g) in self.groups.iter_mut() {
            let role = g.role();
            let stats = g.take_stats();
            writes.merge(&stats.writes);
            copies.add(g.has_copy(), &stats);
            if let Some(line) = stats.line() {
                out.push(format!("group {} ({:?}): {}", id.0, role, line));
            }
        }
        // Right after the node line: the stage times of every group's
        // writes, then its follower copies.
        out.insert(1, writes.line());
        if let Some(line) = copies.line() {
            out.insert(2, line);
        }
        let mut ram = self.ram_report().line();
        let n = E::cache_take_counts(&mut self.cache);
        // Writing into a String cannot fail.
        let _ = write!(
            ram,
            "; read cache: {} keys, hits {} misses {} fills {} evicted {}",
            E::cache_len(&self.cache),
            n.hits,
            n.misses,
            n.fills,
            n.evicted
        );
        let p = self.subs.take_counts();
        let _ = write!(
            ram,
            "; pushes: {} subscribed connections, events {} in {} frames, dropped {}",
            self.subs.subscribers(),
            p.events,
            p.frames,
            p.dropped
        );
        let f = self.disk.fds.take_counts();
        let q = self.disk.slots.take_counts();
        let _ = write!(
            ram,
            "; read files: {} open ({} in use), hits {} misses {} evicted {} invalidated {} fd limit {}; read jobs: {} reads in flight, {} jobs queued (queued {} refused {} expired {}), disk reads {} ({} of blocks)",
            self.disk.fds.open_fds(),
            self.disk.fds.pinned(),
            f.hits,
            f.misses,
            f.evicted,
            f.invalidated,
            f.fd_limit,
            self.disk.slots.in_flight(),
            self.disk.slots.queued(),
            q.queued,
            q.refused,
            q.expired,
            q.reads,
            q.block_reads
        );
        self.disk_total.merge(&self.disk_period);
        out.push(std::mem::take(&mut self.disk_period).line("disk"));
        out.push(self.disk_total.line("disk since start"));
        out.push(ram);
        out
    }

    /// Where this node's RAM goes (the runtime adds RSS, the allocator's
    /// totals and its own buffers).
    fn ram_report(&self) -> RamReport {
        use std::mem::size_of;
        let mut r = RamReport::default();
        for g in self.groups.values() {
            g.ram_parts(&mut r);
        }
        r.add("read cache (est.)", E::cache_bytes(&self.cache));
        r.add("index cache (est.)", self.disk.index.bytes());
        r.add("conn partial frames", self.conns.partial_bytes());
        r.add("push queues", self.subs.ram_bytes());
        r.add("peer queues while down", self.peers.pending_bytes());
        r.add("peer links", self.peers.table_bytes());
        r.add("learned other DCs (groups, leaders, front doors)", self.routing.learned.ram_bytes());
        r.add("replies of this call (est.)", self.conns.reply_room() * size_of::<(u64, E::Reply)>());
        r.add("helper queue (est.)", self.helper_pending.len() * size_of::<FromEngine>());
        // Uploads until verified and fetches until answered, each with its
        // path and three map entries: S3 away for long grows this.
        r.add("helper uploads and fetches tracked (est.)", self.uploads.len() * (size_of::<FromEngine>() + 256));
        r.add("loopback queue (est.)", self.loopback.len() * size_of::<PeerFrame<E>>());
        let scratch = self.spare.as_ref().map_or(0, |s| s.ram_bytes())
            + self.raft_scratch.capacity() * size_of::<(GroupId, RaftMessage)>()
            + self.peer_scratch.capacity() * size_of::<(NodeId, PeerFrame<E>)>()
            + self.reply_scratch.capacity() * size_of::<(ClientRef, E::Reply)>();
        r.add("reused call vectors", scratch);
        r
    }

    /// For memory tests: what this process holds of other DCs: learned
    /// (vshard owners, group leaders, DCs with front doors), links to
    /// their nodes, and the bytes the RAM report counts for the tables,
    /// the links and their queues.
    pub fn debug_learned(&self) -> (usize, usize, usize, usize, usize) {
        let (owners, leaders, dcs) = self.routing.learned.counts();
        let bytes = self.routing.learned.ram_bytes() + self.peers.table_bytes() + self.peers.pending_bytes();
        (owners, leaders, dcs, self.peers.learned_links(), bytes)
    }

    /// For simulation checkers: what the tables of other DCs evicted and
    /// the bounces they learned from, since this process started.
    pub fn debug_learned_counts(&self) -> LearnedCounts {
        LearnedCounts { links_evicted: self.peers.learned_evicted(), ..self.routing.learned.counts_so_far() }
    }

    /// For simulations: the members of `group` as this node applied them.
    pub fn debug_members(&self, group: GroupId) -> Vec<NodeId> {
        self.groups.get(&group).map(|g| g.members()).unwrap_or_default()
    }

    /// For simulations: the applied non-joint voters of `group`.
    pub fn debug_voters(&self, group: GroupId) -> Vec<NodeId> {
        self.groups.get(&group).map(|g| g.debug_voters()).unwrap_or_default()
    }

    /// For simulations: spare copies this node gave up and built again.
    pub fn debug_copy_give_ups(&self) -> (u64, u64) {
        self.groups.values().map(|g| g.copy_give_ups()).fold((0, 0), |a, b| (a.0 + b.0, a.1 + b.1))
    }

    /// For simulation checkers: (group, vshard) pairs this node currently
    /// serves as leader with the vshard `Active` in that group's log.
    pub fn debug_active(&self) -> Vec<(GroupId, VShardId)> {
        self.groups.iter().flat_map(|(g, grp)| grp.serving().into_iter().map(move |v| (*g, v))).collect()
    }

    /// For the simulator's movers: whether `group` holds `v` in any status, if
    /// this node serves it as leader.
    pub fn debug_holds(&self, group: GroupId, v: VShardId) -> Option<bool> {
        self.groups.get(&group).and_then(|g| g.holds_vshard(v))
    }

    /// For the simulator's stress knob: every led group drops its clean
    /// units from RAM; the sum of their RAM caches' (loads, evictions,
    /// violations).
    pub fn debug_evict(&mut self) -> (u64, u64, u64) {
        self.groups.values_mut().map(|g| g.debug_evict()).fold((0, 0, 0), |a, b| (a.0 + b.0, a.1 + b.1, a.2 + b.2))
    }

    /// For simulation checkers: feed asks held (in flight or parked).
    pub fn debug_feed_asks(&self) -> usize {
        self.feeds.len()
    }

    /// For simulation checkers: the paths of the uploads not verified in
    /// this DC yet.
    pub fn debug_uploads_waiting(&self) -> Vec<(GroupId, String)> {
        self.uploads.waiting()
    }

    /// For simulation checkers: every running group's Raft view.
    pub fn debug_raft(&self) -> Vec<(GroupId, RaftView)> {
        self.groups.iter().filter_map(|(g, grp)| grp.debug_raft().map(|v| (*g, v))).collect()
    }

    /// For simulation checkers: the term of `group`'s entry at `index`, if
    /// this node's log still holds it.
    pub fn debug_term(&self, group: GroupId, index: u64) -> Option<u64> {
        self.groups.get(&group).and_then(|g| g.debug_term(index))
    }

    /// For simulation checkers: the unfinished delivery streams and the held
    /// keys of the groups this node leads.
    pub fn debug_deliveries(&self) -> usize {
        self.groups.values().map(|g| g.debug_deliveries()).sum()
    }

    /// For simulation traces: what every group this node leads has in its
    /// delivery streams that is not idle (see `Leader::debug_streams`).
    pub fn debug_streams(&self) -> Vec<String> {
        let mut out: Vec<String> = self.peers.describe().into_iter().map(|l| format!("peer {}", l)).collect();
        let mut rx: Vec<(u64, u64)> = self.peer_rx.iter().map(|(n, c)| (n.0, *c)).collect();
        rx.sort_unstable();
        out.push(format!("peer messages received by sender: {:?}", rx));
        out.push(format!(
            "read files {} open ({} in use); read jobs: {} reads in flight, {} jobs queued",
            self.disk.fds.open_fds(),
            self.disk.fds.pinned(),
            self.disk.slots.in_flight(),
            self.disk.slots.queued()
        ));
        out.extend(
            self.groups
                .iter()
                .flat_map(|(g, grp)| grp.debug_streams().into_iter().map(move |l| format!("group {}: {}", g.0, l))),
        );
        out
    }

    /// The shared context and the groups, borrowed together.
    /// `dc` answered `asker`'s `Locate`: the next one goes to the leaders
    /// after `asker` in group order, wrapping round; the first holding
    /// entries for vshards of `dc` asks at once. Without this, a leader
    /// whose batches come faster than `dc` answers took every turn, and the
    /// others here waited as long as it kept holding entries. The asker
    /// asks again at its next batch or tick. O(leaders here), once per
    /// answer.
    fn pass_locate(&mut self, dc: DcId, asker: GroupId, sink: &mut Sink<E>) {
        let (mut env, groups) = self.env();
        for after in [true, false] {
            let turns = groups.iter_mut().filter(|(id, _)| **id != asker && (**id > asker) == after);
            for l in turns.filter_map(|(_, g)| g.leader_mut()) {
                l.locate_turn(dc, &mut env, sink);
                if env.routing.learned.locating(dc) {
                    return;
                }
            }
        }
    }

    /// A given-up copy may be built now: every spare-time copy here was
    /// fresh at the last tick, and none was built since.
    fn may_rebuild(&self) -> bool {
        !self.copies_behind
    }

    fn env(&mut self) -> (Env<'_, E>, &mut Groups<Group<E>>) {
        let env = Env {
            cfg: &self.cfg,
            routing: &mut self.routing,
            memory: self.memory,
            disks: &self.disks,
            gate: &mut self.gate,
            cache: &mut self.cache,
            disk: &mut self.disk,
            subs: &mut self.subs,
            sync_wanted: &mut self.sync_wanted,
            syncfs: &mut self.syncfs_marks,
            periodic: &self.periodic,
            fenced: self.fenced,
            clock_checked: self.clock_checked,
            busy: self.busy,
            merge_room: &mut self.merge_room,
            my_addr: self.peers.my_addr(),
            leaves: &self.leaves,
        };
        (env, &mut self.groups)
    }

    // ----- dispatch -----------------------------------------------------

    fn dispatch(&mut self, input: Input, sink: &mut Sink<E>) {
        match input {
            Input::Start => self.start(sink),
            Input::Accepted { conn, listener } => self.accepted(conn, listener, sink),
            Input::Connected { token, conn } => {
                let beat = self.beat();
                if let Some(node) = self.peers.on_connected(token.seq, conn, &beat, sink) {
                    self.conns.add(conn, Kind::PeerOut { to: node });
                    self.report_durable_again(node, sink);
                }
            }
            Input::ConnectFailed { token } => {
                if let Some(node) = self.peers.on_connect_failed(token.seq, sink.now) {
                    self.unreachable(node);
                }
            }
            Input::Received { conn, data } => {
                self.received(conn, &data, sink);
                plinth_core::buf::recycle(data);
            }
            Input::Closed { conn } => {
                self.conns.remove(conn);
                self.subs.closed(conn);
                self.feeds.closed(conn);
                if let Some(node) = self.peers.on_closed(conn, sink.now) {
                    self.unreachable(node);
                }
            }
            Input::Timer { token } => self.timer(token, sink),
            Input::Load { busy } => self.busy = busy,
            io => self.io(io, sink),
        }
    }

    fn start(&mut self, sink: &mut Sink<E>) {
        if let Some(why) = self.start_error.take() {
            sink.fail(why);
            return;
        }
        let token = sink.token(tag::META, GroupId(0));
        self.list_seq = Some(token.seq);
        sink.out.push(Output::List { token, path: "log".into() });
        self.arm_tick(sink);
    }

    fn arm_tick(&mut self, sink: &mut Sink<E>) {
        let token = sink.token(tag::TIMER, GroupId(0));
        self.tick_seq = Some(token.seq);
        let at = sink.now.plus_ms(tick_ms(&self.cfg.tune));
        sink.out.push(Output::SetTimer { token, at });
    }

    /// Groups found on disk: every `log/<group>` directory.
    fn listed_groups(&mut self, result: Result<Vec<String>, IoError>, sink: &mut Sink<E>) {
        let names = match result {
            Ok(n) => n,
            Err(IoError::NotFound) => Vec::new(),
            Err(e) => {
                sink.fail(format!("listing log directory failed: {:?}", e));
                return;
            }
        };
        let marked = |suffix: &str| names.iter().filter_map(|n| n.strip_suffix(suffix)).collect::<BTreeSet<&str>>();
        let (dropped, left) = (marked(DROPPED), marked(LEFT));
        for (group, past) in names.iter().filter_map(|n| Past::of_name(n)) {
            self.leaves.found(group, past);
        }
        self.set_aside = names.iter().filter(|n| dropped.contains(n.as_str())).filter_map(|n| n.parse().ok()).map(GroupId).collect();
        let mut found = BTreeSet::new();
        for name in &names {
            if dropped.contains(name.as_str()) || left.contains(name.as_str()) || name.ends_with(DROPPED) || Past::of_name(name).is_some() {
                continue;
            }
            if let Some(id) = name.strip_suffix(LEFT).and_then(|n| n.parse().ok()) {
                // The process ended before the last file was gone.
                self.leaves.add(GroupId(id), Past::default(), sink);
                continue;
            }
            let Ok(id) = name.parse::<u64>() else {
                warn!(self.log, "ignoring unexpected entry in log/"; "name" => name);
                continue;
            };
            found.insert(GroupId(id));
        }
        // Drops that arrived before `log/` was listed wait in `self.dropping`.
        // Mark any matching group found on disk as dropped instead of
        // restarting it; answer the rest as done now.
        let pending_drops: Vec<GroupId> = self.dropping.keys().copied().collect();
        for id in pending_drops {
            if found.remove(&id) {
                warn!(self.log, "group restored as another: dropped before restart"; "group" => id.0);
                self.mark_dropped(id, sink);
            } else if !self.drops.values().any(|(g, _)| *g == id) {
                for admin in self.dropping.remove(&id).unwrap_or_default() {
                    sink.admin_done(admin, Ok(()));
                }
            }
        }
        for id in found {
            let (seed, log) = (self.seed, self.log.clone());
            let (env, groups) = self.env();
            groups.insert(id, Group::restart(id, &env, seed, log, sink));
            self.unread.waiting.push_back(id);
        }
        self.read_logs(sink);
    }

    /// Read back the next logs, once the ones before them are read
    /// (`Unread`).
    fn read_logs(&mut self, sink: &mut Sink<E>) {
        let (Unread { waiting, reading }, groups) = (&mut self.unread, &mut self.groups);
        reading.retain(|id| groups.get(id).is_some_and(Group::recovers_log));
        while reading.len() < LOGS_READ_MAX {
            let Some(id) = waiting.pop_front() else { return };
            // Gone, or its log closed, if it was dropped meanwhile.
            if let Some(group) = groups.get_mut(&id) {
                group.recover_log(sink);
                if group.recovers_log() {
                    reading.push(id);
                }
            }
        }
    }

    fn accepted(&mut self, conn: ConnId, listener: Listener, sink: &mut Sink<E>) {
        match listener {
            Listener::Client => self.conns.add(conn, Kind::Client),
            Listener::Peer => self.conns.add(conn, Kind::PeerIn { from: None }),
            Listener::Control => {
                // One helper at a time; a new connection replaces the old.
                if let Some(old) = self.conns.control() {
                    self.close(old, sink);
                }
                self.conns.add(conn, Kind::Control);
                // `FileChanged` notices sent while no helper was connected
                // are lost: drop every cached read handle (reopened by name).
                self.disk.fds.forget_all(&mut sink.out);
                self.send_helper(FromEngine::Hello { node: self.cfg.node, voters: self.cfg.voters }, sink);
                // The helper forgets queued work when its link breaks:
                // announce unverified files and ask pending fetches again
                // (a fenced engine does once its fence ends).
                if !self.fenced {
                    self.uploads.resend();
                    self.retry_helper_asks(sink);
                }
                while let Some(m) = self.helper_pending.pop_front() {
                    self.send_helper(m, sink);
                }
            }
        }
    }

    /// Bytes arrived on a connection. Complete frames are decoded straight
    /// from `data`; only the bytes of an unfinished frame are copied (into
    /// the connection's partial buffer), so a frame costs no buffer of its own.
    fn received(&mut self, conn: ConnId, data: &[u8], sink: &mut Sink<E>) {
        let Some((mut partial, max, kind)) = self.conns.take_partial(conn) else { return };
        let mut rest = data;
        if !partial.is_empty() {
            // Finish the frame begun earlier from the front of `data`; the
            // frames after it are read from `data` in place.
            let taken = match framing::finish_partial(&mut partial, data, max) {
                Ok(taken) => taken,
                Err(e) => {
                    self.bad_framing(conn, e, sink);
                    return;
                }
            };
            rest = &data[taken..];
            let Some(used) = self.frames(conn, kind, &partial, max, sink) else { return };
            // Either the whole frame was handled, or `data` ran out first.
            partial.drain(..used);
        }
        let Some(used) = self.frames(conn, kind, rest, max, sink) else { return };
        partial.extend_from_slice(&rest[used..]);
        if partial.is_empty() && partial.capacity() > PARTIAL_KEEP_MAX {
            // A big frame passed: do not keep its buffer for every connection.
            partial = Vec::new();
        }
        self.conns.put_partial(conn, partial);
    }

    /// Handle the complete frames at the start of `bytes`; how many bytes
    /// they took. `None` if the connection was closed (bad framing or a bad
    /// frame) or is gone: the rest is not read.
    #[inline(never)]
    fn frames(&mut self, conn: ConnId, kind: Kind, bytes: &[u8], max: usize, sink: &mut Sink<E>) -> Option<usize> {
        let mut ok = true;
        let split = framing::split_frames(bytes, max, |frame| {
            ok = self.frame(conn, kind, frame, sink);
            // Stop at once if the connection is gone.
            ok && self.conns.get(conn).is_some()
        });
        let used = match split {
            Ok(used) => used,
            Err(e) => {
                self.bad_framing(conn, e, sink);
                return None;
            }
        };
        if !ok {
            self.close(conn, sink);
            return None;
        }
        self.conns.get(conn).map(|_| used)
    }

    fn bad_framing(&mut self, conn: ConnId, e: framing::TooLarge, sink: &mut Sink<E>) {
        warn!(self.log, "closing connection: bad framing"; "conn" => conn.0, "error" => format!("{:?}", e));
        self.close(conn, sink);
    }

    /// One frame of a connection of `kind`; false if it must close.
    fn frame(&mut self, conn: ConnId, kind: Kind, frame: &[u8], sink: &mut Sink<E>) -> bool {
        match kind {
            Kind::Client => self.client_frame(conn, frame, sink),
            Kind::PeerIn { .. } => self.peer_frame(conn, frame, sink),
            // Our own links carry only the peer's `Hello` back.
            Kind::PeerOut { .. } => from_bytes::<PeerFrame<E>>(frame).is_ok(),
            Kind::Control => self.control_frame(frame, sink),
        }
    }

    fn close(&mut self, conn: ConnId, sink: &mut Sink<E>) {
        sink.close(conn);
        // `Closed` follows; until then ignore anything else from it.
        self.conns.remove(conn);
        self.subs.closed(conn);
        self.feeds.closed(conn);
    }

    // Keep the completion and periodic paths out of the input loop. With
    // profile-guided inlining, both can pull in the entire group and leader
    // paths, growing the loop from about 200 KiB to 2 MiB.
    #[inline(never)]
    fn io(&mut self, input: Input, sink: &mut Sink<E>) {
        let token = match &input {
            Input::Opened { token, .. }
            | Input::Written { token, .. }
            | Input::Synced { token, .. }
            | Input::Allocated { token, .. }
            | Input::Read { token, .. }
            | Input::Listed { token, .. }
            | Input::Done { token, .. } => *token,
            _ => return,
        };
        if let Some(t) = self.takeover.as_mut().filter(|t| t.owns(&token)) {
            let taken = t.on_input(input, sink);
            self.taken(taken, sink);
            return;
        }
        let orphan = match &input {
            Input::Opened { result: Ok((file, _)), .. } => Some(*file),
            _ => None,
        };
        if token.group == 0 {
            if self.syncfs_seq == Some(token.seq) {
                if let Input::Synced { result, .. } = input {
                    self.syncfs_done(result, sink);
                }
            } else if self.list_seq == Some(token.seq) {
                self.list_seq = None;
                if let Input::Listed { result, .. } = input {
                    self.listed_groups(result, sink);
                }
            } else if self.drops.contains_key(&token.seq) {
                let result = match input {
                    Input::Opened { result, .. } => result.map(|(file, _)| sink.out.push(Output::CloseFile { file })),
                    Input::Done { result, .. } => result,
                    _ => return,
                };
                self.drop_step_done(token.seq, result, sink);
            } else if self.leaves.owns(token.seq) {
                let result = match input {
                    Input::Opened { result, .. } => result.map(|(file, _)| sink.out.push(Output::CloseFile { file })).map(|()| Vec::new()),
                    Input::Listed { result, .. } => result,
                    Input::Done { result, .. } => result.map(|()| Vec::new()),
                    _ => return,
                };
                match self.leaves.done(result, sink) {
                    Ok(None) => {}
                    Ok(Some(group)) => info!(self.log, "every file of a group this engine left is gone"; "group" => group.0),
                    Err(why) => warn!(self.log, "removing the files of a group this engine left failed; trying again"; "why" => why),
                }
            } else if self.leaves.looks(token.seq) {
                if let Input::Listed { result, .. } = input {
                    let groups = &self.groups;
                    self.leaves.looked(result, |g| groups.contains_key(&g), sink);
                }
            } else if let Some(file) = orphan {
                sink.out.push(Output::CloseFile { file });
            }
            return;
        }
        let id = GroupId(token.group);
        self.dirty.insert(id);
        let earlier = std::mem::take(&mut sink.wake);
        let (mut env, groups) = self.env();
        let handled = match groups.get_mut(&id) {
            Some(group) if group.owns_log_token(&token) => {
                group.on_log_input(input, &mut env, sink);
                true
            }
            Some(group) => group.on_io(input, &mut env, sink),
            None => false,
        };
        // The group is dirty already: its own wake (e.g. a persisted Ready)
        // steps it alone, not every group.
        sink.wake = earlier;
        if !self.unread.reading.is_empty() {
            self.read_logs(sink);
        }
        if !handled {
            // The owner is gone (leadership ended): never leak a file.
            if let Some(file) = orphan {
                sink.out.push(Output::CloseFile { file });
            }
        }
    }

    // ----- timers -------------------------------------------------------

    fn timer(&mut self, token: Token, sink: &mut Sink<E>) {
        if let Some(t) = self.takeover.as_mut().filter(|t| t.owns(&token)) {
            let taken = t.on_input(Input::Timer { token }, sink);
            self.taken(taken, sink);
            return;
        }
        if token.group != 0 {
            let id = GroupId(token.group);
            // The timer of a batch that already closed (full) is stale: it
            // steps nothing.
            let current = self.groups.get(&id).is_some_and(|g| g.owns_log_token(&token) || g.is_batch_timer(token.seq));
            if !current {
                return;
            }
            self.dirty.insert(id);
            let earlier = std::mem::take(&mut sink.wake);
            let (mut env, groups) = self.env();
            if let Some(g) = groups.get_mut(&id) {
                if g.owns_log_token(&token) {
                    // The log delivers IO-free events through its own timers.
                    g.on_log_input(Input::Timer { token }, &mut env, sink);
                } else {
                    g.on_timer(token.seq, &mut env, sink);
                }
            }
            // Dirty already: its wake needs no step of every group.
            sink.wake = earlier;
            return;
        }
        if self.wake_seq == Some(token.seq) {
            self.wake_seq = None;
            if std::mem::take(&mut self.wake_all) {
                self.dirty.insert_all();
            }
            return;
        }
        if self.load_seq == Some(token.seq) {
            self.load_seq = None;
            return;
        }
        if self.replica_flush_seq == Some(token.seq) {
            self.replica_flush_seq = None;
            self.peers.flush_held(sink);
            return;
        }
        if self.sync_seq == Some(token.seq) {
            self.sync_seq = None;
            if self.syncfs_seq.is_some() {
                self.sync_again = true;
                self.stats.syncfs_waited += 1;
            } else {
                self.start_syncfs(sink);
            }
            return;
        }
        if self.tick_seq == Some(token.seq) {
            self.periodic(sink);
            self.feed_expire(sink);
            self.arm_tick(sink);
        }
    }

    /// The engine's periodic sync: one syncfs makes
    /// every log write completed before it durable, however many logs
    /// wrote, so its cost does not grow with the groups. Writes completing
    /// while it runs set `sync_wanted` again and get the next one.
    fn start_syncfs(&mut self, sink: &mut Sink<E>) {
        if !std::mem::take(&mut self.sync_wanted) {
            return;
        }
        let token = sink.token(tag::LOG, GroupId(0));
        self.syncfs_seq = Some(token.seq);
        self.syncfs_marks.issued += 1;
        self.stats.syncfs += 1;
        sink.out.push(Output::SyncFs { token });
        self.syncfs_covers.clear();
        for id in self.syncfs_marks.wrote.drain(..) {
            if let Some(mark) = self.groups.get_mut(&id).and_then(Group::written_mark) {
                self.syncfs_covers.push(mark);
            }
        }
    }

    /// The syncfs covering `syncfs_covers` landed: each log is durable to
    /// its mark. A leader here goes on with what waited for it; every
    /// other group's leader is told, in one frame per leader node.
    fn report_durable(&mut self, sink: &mut Sink<E>) {
        let mut to_nodes: BTreeMap<NodeId, Vec<DurableMark>> = BTreeMap::new();
        for mark in self.syncfs_covers.drain(..) {
            let Some(group) = self.groups.get_mut(&mark.group) else { continue };
            match group.durable_landed(mark) {
                Some(node) => to_nodes.entry(node).or_default().push(mark),
                None => self.dirty.insert(mark.group),
            }
        }
        for (node, marks) in to_nodes {
            sink.peer.push((node, PeerMsg::Durable { marks }));
        }
    }

    /// The link to `node` is up again: report again the durable index of
    /// every group it leads (a report lost with the link would wait for
    /// the group's next write).
    fn report_durable_again(&mut self, node: NodeId, sink: &mut Sink<E>) {
        let marks: Vec<DurableMark> = self.groups.values().filter_map(|g| g.durable_for(node, self.cfg.sync_on_commit)).collect();
        if !marks.is_empty() {
            sink.peer.push((node, PeerMsg::Durable { marks }));
        }
    }

    /// The syncfs ended. An error is a writeback error somewhere on the
    /// filesystem: an acknowledged write may be lost, so the engine stops,
    /// as for a failed fdatasync.
    fn syncfs_done(&mut self, result: Result<(), IoError>, sink: &mut Sink<E>) {
        self.syncfs_seq = None;
        if let Err(e) = result {
            sink.fail(format!("periodic syncfs failed: {e:?}"));
            return;
        }
        // One runs at a time: the one ending is the last issued.
        self.syncfs_marks.landed = self.syncfs_marks.issued;
        self.report_durable(sink);
        for g in self.syncfs_marks.waiting.drain(..) {
            self.dirty.insert(g);
        }
        if std::mem::take(&mut self.sync_again) {
            self.start_syncfs(sink);
        }
    }

    /// Add this call's disk writes to the stage counters: the files' were
    /// counted where they were issued, the logs' are their `LOG` writes.
    fn count_disk(&mut self, sink: &mut Sink<E>) {
        for o in &sink.out {
            if let Output::Write { token, data, .. } = o {
                if token.tag == tag::LOG {
                    self.disk_period.log += data.len() as u64;
                }
            }
        }
        self.disk_period.merge(&sink.disk);
        sink.disk = DiskBytes::default();
    }

    /// Arm the sync timer once a log asked for a sync: each written byte
    /// is synced at most `periodic_sync_ms` after it was reported.
    fn arm_sync(&mut self, sink: &mut Sink<E>) {
        if self.sync_seq.is_none() && self.sync_wanted && !self.sync_again {
            let token = sink.token(tag::TIMER, GroupId(0));
            self.sync_seq = Some(token.seq);
            let at = sink.now.plus_ms(self.cfg.periodic_sync_ms);
            sink.out.push(Output::SetTimer { token, at });
        }
    }

    #[inline(never)]
    fn periodic(&mut self, sink: &mut Sink<E>) {
        self.peers.tick(sink);
        // Keep-alives read in this tick after a stall do not count: only
        // from the next one.
        let stalled = self.stalled(sink.now);
        self.ticks += 1;
        if stalled {
            self.fresh_from_tick = self.ticks + 1;
        }
        self.last_tick = Some(sink.now);
        self.clock_checked = self.clock.checked(sink.now);
        self.fence_if_silent(sink);
        self.retry_helper_asks(sink);
        if let Some(started) = self.load.as_ref().map(|l| l.started()) {
            let ready = started || self.load_ready();
            let serving: Vec<VShardId> = self.debug_active().into_iter().map(|(_, v)| v).collect();
            if let Some(l) = self.load.as_mut() {
                for line in l.tick(sink.now, ready, &serving) {
                    // The benchmark script reads these lines from stderr.
                    eprintln!("{}", line);
                }
            }
        }
        let second = sink.now >= self.next_status;
        if second {
            self.next_status = sink.now.plus_ms(STATUS_MS);
            self.first_ticked = self.first_ticked.wrapping_add(1);
            self.merge_room = if self.conns.control().is_some() { leader::MERGE_ROOM } else { 0 };
            self.disk.drop_old_copies(sink.now, &mut sink.out);
            self.peers.close_idle(sink);
            self.look_at_helper(sink.now);
            self.send_beats(sink);
            self.ask_for_clocks(sink);
            self.correct_clock(sink);
            let groups: usize = self.groups.values().map(|g| g.ram_bytes()).sum();
            let base = groups.saturating_add(self.peers.pending_bytes()).saturating_add(self.subs.ram_bytes());
            let budget = usize::try_from(self.cfg.memory_mib.saturating_mul(1 << 20)).unwrap_or(usize::MAX);
            let caches = E::cache_bytes(&self.cache).saturating_add(self.disk.index.bytes());
            let used = base.saturating_add(caches);
            // The caches give way first; the level counts what
            // is left. Their caps are lowered to the target and stay there
            // (the read cache used to grow back and be trimmed every
            // second); they rise with the room the groups leave below 80 %
            // once the pressure ends. The index cache takes
            // its share of either.
            let (room, index_room) = cache::split_cap(cache::cache_room(base, budget));
            if memory_level(used, budget) != MemoryLevel::Normal {
                let (read, index) = cache::split_cap(cache_target(used, budget, caches));
                E::cache_cap_to(&mut self.cache, read);
                self.disk.index.cap_to(index);
            } else {
                if E::cache_cap(&self.cache) < room {
                    E::cache_cap_to(&mut self.cache, room);
                }
                if self.disk.index.cap() < index_room {
                    self.disk.index.cap_to(index_room);
                }
            }
            let used = base.saturating_add(E::cache_bytes(&self.cache)).saturating_add(self.disk.index.bytes());
            self.memory = memory_level(used, budget);
            if self.memory != MemoryLevel::Normal {
                warn!(self.log, "memory pressure"; "used" => used, "budget" => budget, "cache" => E::cache_bytes(&self.cache));
            }
            // Load counts reset when taken: take them only to send them.
            // Not before every group on the disk is known: one that is
            // missing in a status is not here. So is a member that waits for
            // its first step: the planner takes that step again only where
            // no member is.
            if self.conns.control().is_some() && self.list_seq.is_none() {
                let (now, wall_ms) = (sink.now, sink.wall_ms);
                let mut dead_room = leader::DEAD_NAMES_MAX;
                let mut warm_room = leader::KEEP_WARM_MAX;
                let status = self.groups.values_mut().filter(|g| !g.awaits_start()).map(|g| g.take_status(now, wall_ms, &mut dead_room, &mut warm_room)).collect();
                self.send_helper(FromEngine::Status(status), sink);
                let mut kept_room = leader::KEPT_BLOCKS_MAX;
                let kept: Vec<_> = self.groups.values_mut().filter_map(|g| g.leader_mut()?.kept_blocks(now, wall_ms, &mut kept_room)).collect();
                for list in kept {
                    self.send_helper(list, sink);
                }
            }
        }
        let first = self.first_ticked;
        let (mut env, groups) = self.env();
        let mut rebuild = Vec::new();
        let budget_ns = env.cfg.tune.admission_budget_ms.saturating_mul(1_000_000);
        let mut behind = false;
        let mut slow = false;
        let mut closed = Vec::new();
        for (id, g) in groups.iter_mut_from(first) {
            g.tick(second, &mut env, sink);
            if g.leaving() && g.close(&mut env, sink) {
                closed.push((*id, g.past()));
            }
            if !g.rebuild_queued && g.wants_rebuild(&env, sink.now) {
                g.rebuild_queued = true;
                rebuild.push(*id);
            }
            behind |= g.spare_copy_behind(sink.now, budget_ns);
            slow |= g.disk_is_slow();
        }
        self.copies_behind = behind;
        self.watch_disk(slow, sink);
        for (id, past) in closed {
            self.groups.remove(&id);
            self.waiting_slices.remove(&id);
            self.uploads.forget(id);
            if self.dropping.contains_key(&id) {
                self.mark_dropped(id, sink);
            } else {
                self.leaves.add(id, past, sink);
            }
        }
        let taken = self.takeover.as_mut().and_then(|t| t.tick(sink));
        self.taken(taken, sink);
        if second {
            self.leaves.start(sink);
            self.leaves.look(sink);
        }
        for question in self.leaves.questions(sink.now) {
            self.send_helper(question, sink);
        }
        for id in rebuild {
            self.spare_work.queue_rebuild(id);
        }
        // Every serving leader took the restores learned so far (unless
        // fenced, before the first map while groups exist here, or while a
        // leader here has not reached `Phase::Serving` and skipped
        // `retarget_tick`).
        let leaders_ready = self.groups.values().all(|g| (g.leads().is_err() && g.leader_side().is_none()) || g.serves());
        if !self.fenced && (self.routing.known() || self.groups.is_empty()) && leaders_ready {
            self.routing.trim_restores();
        }
        self.dirty.insert_all();
    }

    // ----- clients ------------------------------------------------------

    fn client_frame(&mut self, conn: ConnId, frame: &[u8], sink: &mut Sink<E>) -> bool {
        match from_bytes::<ClientFrameFor<E>>(frame) {
            Ok(ClientFrame::Request { id, request }) => self.client_item(conn, id, request, sink),
            Ok(ClientFrame::RequestBatch { items }) => {
                // The decoder already refuses these; a bad batch closes the
                // connection like any bad frame.
                if items.is_empty() || items.len() > CLIENT_BATCH_MAX_ITEMS {
                    return false;
                }
                items.into_iter().all(|(id, request)| self.client_item(conn, id, request, sink))
            }
            // Replies and pushes come from us, never from a client.
            Ok(ClientFrame::Reply { .. } | ClientFrame::ReplyBatch { .. } | ClientFrame::Pushed { .. } | ClientFrame::Ended { .. } | ClientFrame::Started { .. })
            | Err(_) => false,
        }
    }

    /// Why a request of a connection must wait for the wire hello, if it
    /// must: an engine with a wire version (`Engine::WIRE_VERSION` not 0)
    /// serves a connection only after a `Hello` of that version, except
    /// the feed requests (feed records carry their own format version).
    fn hello_missing(wire: u32, greeted: bool, core: Option<CoreRequestRef<'_>>) -> Option<String> {
        let feed = matches!(core, Some(CoreRequestRef::ReadFeed { .. } | CoreRequestRef::FeedInfo { .. }));
        (wire != 0 && !greeted && !feed).then(|| format!("send the wire hello first: this engine speaks wire version {wire}"))
    }

    /// One client request, alone or from a batch.
    fn client_item(&mut self, conn: ConnId, id: u64, request: E::Request, sink: &mut Sink<E>) -> bool {
        let c = ClientRef { conn, id };
        let Some(cn) = self.conns.get_mut(conn) else { return false };
        // Every request is answered exactly once, so `inflight` counts up
        // here and down in `reply`.
        cn.inflight += 1;
        if cn.inflight > CLIENT_INFLIGHT_MAX {
            self.stats.refused.add(Refusal::ClientInflight);
            sink.replies.push((c, error_reply::<E>(admission::retry(self.cfg.tune.admission_budget_ms))));
            return true;
        }
        let hello = match request.core() {
            Some(CoreRequestRef::Hello { wire }) => Some(wire),
            _ => None,
        };
        if let Some(wire) = hello {
            cn.greeted = wire == E::WIRE_VERSION;
            let answer = CoreAnswer::Hello { wire: E::WIRE_VERSION, release: E::RELEASE.to_string() };
            sink.replies.push((c, answer_reply::<E>(Ok(answer))));
            return true;
        }
        if let Some(why) = Self::hello_missing(E::WIRE_VERSION, cn.greeted, request.core()) {
            sink.replies.push((c, error_reply::<E>(CoreError::Invalid(why))));
            return true;
        }
        match request.core() {
            // Connection state, answered here: not routed to a group.
            Some(CoreRequestRef::SubscribeLed) => {
                if !self.routing.known() || self.fenced {
                    sink.replies.push((c, error_reply::<E>(CoreError::NotReady)));
                } else {
                    let serving = self.groups.iter().filter(|(_, g)| g.serves()).map(|(id, _)| *id);
                    self.subs.subscribe_led(conn, serving);
                    sink.replies.push((c, answer_reply::<E>(Ok(CoreAnswer::Subscribed { not_leader: Vec::new() }))));
                }
            }
            Some(CoreRequestRef::Subscribe { groups, replace }) => {
                let reply = self.subscribe(conn, groups, replace);
                sink.replies.push((c, reply));
            }
            Some(CoreRequestRef::Unsubscribe { groups }) => {
                let done = self.subs.unsubscribe(conn, groups).map(|()| CoreAnswer::Subscribed { not_leader: Vec::new() });
                sink.replies.push((c, answer_reply::<E>(done)));
            }
            Some(CoreRequestRef::ReadFeed { from, wait_ms, max_bytes }) => self.read_feed(c, from, wait_ms, max_bytes, sink),
            Some(CoreRequestRef::FeedInfo { groups }) => {
                let reply = self.feed_info(groups);
                sink.replies.push((c, reply));
            }
            _ => self.client_request(c, request, sink),
        }
        true
    }

    /// `Request::Subscribe` of `conn`: the groups this engine leads are
    /// subscribed; the others come back with the leader known here.
    fn subscribe(&mut self, conn: ConnId, groups: &[GroupId], replace: bool) -> E::Reply {
        if !self.routing.known() || self.fenced {
            return error_reply::<E>(CoreError::NotReady);
        }
        let local = &self.groups;
        // Raft's own leadership, not the role from the last handled Ready.
        let leads = |g: GroupId| local.get(&g).map_or(Err(None), |group| group.leads());
        let done = self.subs.subscribe(conn, groups, replace, leads).map(|not_leader| CoreAnswer::Subscribed { not_leader });
        answer_reply::<E>(done)
    }

    // ----- the feed ---------------------------------------------------

    /// `Request::ReadFeed` of `c.conn`: each position goes to the leader
    /// here that serves it; the answer comes once every part is in, or the
    /// ask parks until a group writes a feed record or its wait ends.
    fn read_feed(&mut self, c: ClientRef, from: &[FeedFrom], wait_ms: u32, max_bytes: u32, sink: &mut Sink<E>) {
        // As every request: nothing before the helper's first map, nor
        // while fenced (a group restored elsewhere may still be here).
        if !self.routing.known() || self.fenced {
            sink.replies.push((c, error_reply::<E>(CoreError::NotReady)));
            return;
        }
        if from.is_empty() {
            sink.replies.push((c, self.feed_reply(feed::FeedReply::Feed { chunks: Vec::new(), not_leader: Vec::new(), rewound: Vec::new() })));
            return;
        }
        let groups = &self.groups;
        // A group restored from `g` serves `g`'s old positions. A member of
        // it that does not lead names its leader, as for its own positions:
        // told of none, two readers' groups can miss their leaders for ever.
        let target = |g: GroupId| {
            let now = self.routing.successor(g);
            let here = [now, g].into_iter().find(|g| groups.contains_key(g));
            here.or_else(|| groups.iter().find(|(_, grp)| grp.feeds_for(g)).map(|(id, _)| *id))
        };
        let targets: Vec<Option<GroupId>> = from.iter().map(|f| target(f.pos.group)).collect();
        let Some(begun) = self.feeds.begin(c, from, targets, wait_ms, max_bytes, sink.now) else {
            self.stats.refused.add(Refusal::ReadFeed);
            sink.replies.push((c, error_reply::<E>(admission::retry(self.cfg.tune.admission_budget_ms))));
            return;
        };
        if let Some((old, reply)) = begun.replaced {
            self.feeds.answer(old, reply);
        }
        self.feed_parts(c.conn, None, sink);
    }

    /// `Request::FeedInfo`: each group led here with its info, the others
    /// with the leader known here. As every request: nothing before the
    /// helper's first map, nor while fenced. The reply is kept within
    /// `CLIENT_FRAME_MAX`: healthy led groups past the budget are omitted
    /// from both `infos` and `not_leader` so the relay re-asks for them
    /// without resetting them as failed leaders.
    fn feed_info(&self, groups: &[GroupId]) -> E::Reply {
        if !self.routing.known() || self.fenced {
            return error_reply::<E>(CoreError::NotReady);
        }
        // Reserve 17 bytes per requested group for a worst-case `not_leader`
        // entry (`GroupId` + `Some(NodeId)`) so the whole frame stays under
        // `CLIENT_FRAME_MAX`.
        let budget = feed::FEED_REPLY_MAX.saturating_sub(groups.len().saturating_mul(17));
        let cap_restored = (budget.saturating_sub(40) / 56).min(plinth_wire::FEED_INFO_ENTRIES_MAX);
        let mut used = 0usize;
        let (mut infos, mut not_leader) = (Vec::new(), Vec::new());
        for &g in groups {
            match self.groups.get(&g).map_or(Err(None), |grp| grp.feed_info(self.cfg.dc)) {
                Ok(mut info) => {
                    if info.restored.len() > cap_restored {
                        let drop = info.restored.len() - cap_restored;
                        info.restored.drain(..drop);
                    }
                    let base = 40 + info.restored.len().saturating_mul(56);
                    let cap_terms = (budget.saturating_sub(base) / 16).min(plinth_wire::FEED_INFO_ENTRIES_MAX);
                    if info.terms.len() > cap_terms {
                        let drop = info.terms.len() - cap_terms;
                        info.terms.drain(..drop);
                    }
                    let size = base + info.terms.len().saturating_mul(16);
                    if used.saturating_add(size) <= budget {
                        used += size;
                        infos.push(info);
                    } else {
                        // Healthy led group past the frame budget: omit from
                        // both `infos` and `not_leader` so the relay re-asks
                        // without wiping cache/tail or entering backoff.
                        continue;
                    }
                }
                Err(hint) => not_leader.push((g, hint)),
            }
        }
        answer_reply::<E>(Ok(CoreAnswer::FeedInfo { infos, not_leader }))
    }

    /// Start parts of `conn`'s ask (`None`: all of them).
    fn feed_parts(&mut self, conn: ConnId, idxs: Option<&[u32]>, sink: &mut Sink<E>) {
        for (part, from, target, share) in self.feeds.parts(conn, idxs) {
            let out = match target {
                None => Some(feed::PartOut::NotLeader(None)),
                Some(g) => {
                    let (mut env, groups) = self.env();
                    groups.get_mut(&g).and_then(|grp| grp.feed_part(part, &from, share, &mut env, sink))
                }
            };
            if let Some(out) = out {
                sink.feed_done.push(feed::PartDone { of: part, out });
            }
        }
    }

    /// Answer the parts that finished, and wake the parked asks of groups
    /// that wrote feed records.
    fn feed_flush(&mut self, sink: &mut Sink<E>) {
        if sink.feed_done.is_empty() && sink.feed_landed.is_empty() {
            self.feed_release(sink);
            return;
        }
        // Parts answered at once while waking push more: drain until none.
        // Each list is swapped with an emptied one, so both keep their
        // capacity across calls.
        let (mut done, mut landed) = (std::mem::take(&mut self.feed_done_scratch), std::mem::take(&mut self.feed_landed_scratch));
        while !sink.feed_done.is_empty() || !sink.feed_landed.is_empty() {
            std::mem::swap(&mut done, &mut sink.feed_done);
            std::mem::swap(&mut landed, &mut sink.feed_landed);
            for d in done.drain(..) {
                match self.feeds.part_done(d, sink.now) {
                    feed::Next::Answer(c, reply) => self.feeds.answer(c, reply),
                    feed::Next::Again(conn, idxs) => self.feed_parts(conn, Some(&idxs), sink),
                    feed::Next::Wait => {}
                }
            }
            for g in landed.drain(..) {
                if self.feeds.is_empty() {
                    continue;
                }
                for (conn, idxs) in self.feeds.landed(g) {
                    self.feed_parts(conn, Some(&idxs), sink);
                }
            }
        }
        self.feed_done_scratch = done;
        self.feed_landed_scratch = landed;
        self.feed_release(sink);
    }

    /// Send the feed answers this turn has room for (`FeedAsks::release`);
    /// the rest wait for the wake timer (`arm_wake`), which steps no group
    /// for them.
    fn feed_release(&mut self, sink: &mut Sink<E>) {
        for (c, reply) in self.feeds.release() {
            // Its size is known: its send buffer is sized once.
            let room = reply.frame_room();
            let reply = self.feed_reply(reply);
            self.reply(c, reply, room, sink);
        }
    }

    /// Answer the asks whose wait ended, and the stuck ones.
    fn feed_expire(&mut self, sink: &mut Sink<E>) {
        if self.feeds.is_empty() {
            return;
        }
        for (c, reply) in self.feeds.expire(sink.now) {
            self.feeds.answer(c, reply);
        }
        self.feed_release(sink);
    }

    fn feed_reply(&mut self, reply: feed::FeedReply) -> E::Reply {
        match reply {
            feed::FeedReply::Feed { .. } if self.fenced => error_reply::<E>(CoreError::NotReady),
            feed::FeedReply::Feed { chunks, not_leader, rewound } => answer_reply::<E>(Ok(CoreAnswer::Feed { chunks, not_leader, rewound })),
            feed::FeedReply::Retry => error_reply::<E>(admission::retry(self.cfg.tune.admission_budget_ms)),
            feed::FeedReply::TooLarge => error_reply::<E>(CoreError::Invalid("a feed record is larger than a reply frame".into())),
        }
    }

    fn client_request(&mut self, c: ClientRef, req: E::Request, sink: &mut Sink<E>) {
        let group = match self.route(&req) {
            Ok(g) => g,
            Err(e) => {
                sink.replies.push((c, error_reply::<E>(e)));
                return;
            }
        };
        self.dirty.insert(group);
        let (mut env, groups) = self.env();
        match groups.get_mut(&group) {
            Some(g) => g.client_request(c, req, &mut env, sink),
            None => sink.replies.push((c, error_reply::<E>(CoreError::Moved { epoch: env.routing.epoch() }))),
        }
    }

    /// The local group a request goes to, or why it cannot be served here.
    fn route(&self, req: &E::Request) -> Result<GroupId, CoreError> {
        let moved = || CoreError::Moved { epoch: self.routing.epoch() };
        let key = match E::route(req) {
            Route::Invalid(why) => return Err(CoreError::Invalid(why.into())),
            // Nothing is served before the helper's first map: it first
            // drops the groups restored elsewhere (`Admin::DropGroup`).
            _ if !self.routing.known() || self.fenced => return Err(CoreError::NotReady),
            Route::Key(key) => key,
            Route::Group(group) => return if self.groups.get(&group).is_some_and(|g| !g.leaving()) { Ok(group) } else { Err(moved()) },
        };
        // A key whose home moved away is refused by its group (`WrongDc`).
        match self.routing.group_of(key.vshard()) {
            Some(g) if self.groups.get(&g).is_some_and(|g| !g.leaving()) => Ok(g),
            _ => Err(moved()),
        }
    }

    // ----- peers --------------------------------------------------------

    fn peer_frame(&mut self, conn: ConnId, frame: &[u8], sink: &mut Sink<E>) -> bool {
        let Some(Kind::PeerIn { from }) = self.conns.get(conn).map(|c| c.kind) else { return false };
        // Raft traffic, the bulk: decoded in place, without first copying
        // the message out of the frame.
        if let Some((group, msg)) = framing::raft_in_place(frame) {
            let Some(node) = from else { return false };
            self.count_peer_rx(node);
            self.raft_in(node, group, msg, sink);
            return true;
        }
        let Ok(msg) = from_bytes::<PeerFrame<E>>(frame) else { return false };
        match (from, msg) {
            (None, PeerMsg::Hello { node, addr }) => {
                // One incoming link per peer: a new Hello replaces any older
                // connection from `node` so delayed frames from an earlier
                // process (such as a stale Beat carrying its old sync mode)
                // cannot arrive after the new link's Beat and overwrite it.
                if let Some(old) = self.conns.set_peer_in(conn, node) {
                    self.close(old, sink);
                }
                // A node of another DC is answered at the address it gave.
                self.peers.learn_addr(node, &addr, sink);
                self.peers.runs(node, sink);
                true
            }
            // Everything else needs a `Hello` first.
            (None, _) => false,
            (Some(_), PeerMsg::Hello { .. }) => true,
            (Some(node), msg) => {
                self.count_peer_rx(node);
                self.peer_msg(node, msg, sink);
                true
            }
        }
    }

    /// What this engine tells the others of its DC once a second.
    fn beat<I>(&self) -> PeerMsg<I> {
        let me = self.cfg.node;
        PeerMsg::Beat { disk: self.disks.level(me), slow: self.disks.is_slow(me), unfit: self.disks.is_unfit(me), clock_ms: self.clock.server_ms(), periodic: !self.cfg.sync_on_commit }
    }

    fn send_beats(&self, sink: &mut Sink<E>) {
        for node in self.peers.up().filter(|n| n.is_in(self.cfg.dc)) {
            sink.peer.push((node, self.beat()));
        }
    }

    /// Whether the helper reached etcd and S3 lately. The others hear of it
    /// with the beat that follows, before any group here hands over.
    fn look_at_helper(&mut self, now: Mono) {
        let silent_ms = now.since(*self.in_touch.get_or_insert(now)) / 1_000_000;
        let unfit = silent_ms >= UNFIT_MS;
        self.disks.leaves = silent_ms >= UNFIT_LEAVES_MS;
        if self.disks.set_unfit(self.cfg.node, unfit) {
            match unfit {
                true => warn!(self.log, "ALARM: this engine's helper is gone, or out of touch with etcd or S3: other engines are to take over its leaderships"; "ms" => silent_ms),
                false => info!(self.log, "this engine's helper is in touch again"),
            }
        }
    }

    /// `slow`: a log write here waits for the disk for long. The others hear
    /// of it at once: they may be about to hand their groups over to this one.
    fn watch_disk(&mut self, slow: bool, sink: &mut Sink<E>) {
        if slow {
            self.slow_until = sink.now.plus_ms(SLOW_FOR_MS);
        }
        let slow = sink.now < self.slow_until;
        if self.disks.set_slow(self.cfg.node, slow) {
            match slow {
                true => warn!(self.log, "ALARM: this engine's disk is slow, a log write waits for it"; "ms" => SLOW_MS),
                false => info!(self.log, "this engine's disk is no longer slow"),
            }
            self.send_beats(sink);
        }
    }

    /// A group here waits for another server's clock (`Group::needs_nobody`),
    /// and a link opens only if there is something to say: tell some engines
    /// there this one's, each second others.
    fn ask_for_clocks(&mut self, sink: &mut Sink<E>) {
        let waits = || self.groups.values().any(|g| g.needs_nobody(self.cfg.voters));
        if !self.clock.ask(sink.now, waits) {
            return;
        }
        let named = self.peers.on_other_servers();
        let turn = (sink.now.0 / 1_000_000_000) as usize * CLOCKS_ASKED;
        for i in 0..named.len().min(CLOCKS_ASKED) {
            sink.peer.push((named[(turn + i) % named.len()], self.beat()));
        }
    }

    /// Set the time again, for the rest of this turn too (`clock`).
    fn correct_clock(&mut self, sink: &mut Sink<E>) {
        // Groups of three voters hear another clock before they have a leader.
        let times = || (self.cfg.voters == Voters::ONE).then(|| {
            let mut times = GroupTimes::default();
            times.loading = self.list_seq.is_some();
            self.groups.values().for_each(|g| g.tell_times(&mut times));
            times
        });
        match self.clock.correct(sink.now, |node| self.peers.other_server(node), times) {
            ServerClock::Fine => {}
            ServerClock::Wrong(ahead_ms) => warn!(self.log, "ALARM: this server's clock is wrong, the other servers' is used"; "ahead_ms" => ahead_ms),
            ServerClock::Unclear { apart_ms, ahead_ms } => {
                warn!(self.log, "ALARM: the servers' clocks differ, and too few agree to tell which is wrong"; "apart_ms" => apart_ms, "this_ahead_of_the_time_used_ms" => ahead_ms);
            }
            ServerClock::RightAgain => info!(self.log, "this server's clock is used, and no other one contradicts it any more"),
        }
        sink.wall_ms = self.clock.time(sink.now, self.clock.server_ms());
    }

    fn count_peer_rx(&mut self, node: NodeId) {
        if self.peer_rx.len() < PEER_RX_TRACKED_MAX || self.peer_rx.contains_key(&node) {
            let n = self.peer_rx.entry(node).or_insert(0);
            *n = n.saturating_add(1);
        }
    }

    /// A Raft message for `group` from `from`.
    fn raft_in(&mut self, from: NodeId, group: GroupId, msg: &[u8], sink: &mut Sink<E>) {
        let Ok(m) = RaftMessage::decode(msg) else {
            warn!(self.log, "undecodable raft message"; "from" => from.0, "group" => group.0);
            return;
        };
        if let Some(g) = self.groups.get_mut(&group) {
            let named = if group::vote_request(&m) { self.routing.members(group) } else { &[] };
            g.on_raft_message(m, named, sink);
            self.dirty.insert(group);
        }
    }

    fn peer_msg(&mut self, from: NodeId, msg: PeerFrame<E>, sink: &mut Sink<E>) {
        match msg {
            // `forwarded` learned the standby's address, all it is for.
            PeerMsg::Hello { .. } | PeerMsg::Standby { .. } => {}
            PeerMsg::Beat { disk, slow, unfit, clock_ms, periodic } => {
                if from.is_in(self.cfg.dc) {
                    self.disks.set(from, disk);
                    self.disks.set_slow(from, slow);
                    self.disks.set_unfit(from, unfit);
                    if self.periodic.set(from, periodic) {
                        self.sync_changed(from, periodic);
                    }
                    if self.clock.heard(from, clock_ms, sink.now) {
                        self.correct_clock(sink);
                    }
                    // It may wait for this one's (`ask_for_clocks`), which
                    // goes to those a link is up to.
                    if !self.peers.is_up(from) {
                        sink.peer.push((from, self.beat()));
                    }
                }
            }
            // Fenced, or before this DC's first map (a restored 1-voter group
            // may still be here until the helper sends `DropGroup` + `Map`):
            // no delivery is taken (the source sends it again), and no stream
            // or drain message is acted on.
            PeerMsg::Deliveries { stream, .. } if self.fenced || !self.routing.known() => sink.peer.push((from, PeerMsg::NotHere { stream })),
            PeerMsg::Ack { .. }
            | PeerMsg::NotHere { .. }
            | PeerMsg::Restored { .. }
            | PeerMsg::Resume { .. }
            | PeerMsg::Paused { .. }
            | PeerMsg::DrainQuery { .. }
            | PeerMsg::Drained { .. }
                if self.fenced || !self.routing.known() => {}
            PeerMsg::Locate { .. }
            | PeerMsg::Located { .. }
            | PeerMsg::Forward { .. }
                if self.fenced => {}
            PeerMsg::Raft { group, msg } => self.raft_in(from, group, &msg, sink),
            PeerMsg::Deliveries { stream, acked, epoch, bases, entries, skipped, restores } => {
                // A restored source of another DC names what it replaces:
                // noted before its entries are looked at, so the
                // destination holds them until it retargeted
                // (`Leader::delivery_waits`).
                self.learn_restores(stream.src_dc, &restores);
                // Streams go group to group: the destination
                // group, if this node has it.
                let here = stream.dst_dc == self.cfg.dc;
                let target = Some(stream.dst_group).filter(|id| here && self.groups.contains_key(id));
                let handled = match target {
                    Some(id) => {
                        self.dirty.insert(id);
                        let earlier = std::mem::take(&mut sink.wake);
                        let msg = PeerMsg::Deliveries { stream, acked, epoch, bases, entries, skipped, restores };
                        let (mut env, groups) = self.env();
                        let handled = groups.get_mut(&id).is_some_and(|g| g.on_peer(from, msg, &mut env, sink));
                        // Dirty already: its wake steps it alone.
                        sink.wake = earlier;
                        handled
                    }
                    None => false,
                };
                if !handled {
                    sink.peer.push((from, self.not_here(stream)));
                }
            }
            PeerMsg::Ack { stream, .. } | PeerMsg::NotHere { stream } | PeerMsg::Restored { stream, .. } | PeerMsg::Resume { stream, .. } | PeerMsg::Paused { stream, .. } => {
                // These go to the source side: the source group.
                if stream.src_dc != self.cfg.dc {
                    return;
                }
                if let PeerMsg::Ack { restores, .. } | PeerMsg::Restored { restores, .. } = &msg {
                    self.learn_restores(stream.dst_dc, restores);
                }
                if let PeerMsg::Ack { owners, .. } = &msg {
                    self.routing.confirm_remote_owners(stream.dst_dc, owners);
                }
                self.group_peer_msg(stream.src_group, from, msg, sink);
            }
            // A front door: answered from this DC's own map; nothing is
            // written.
            PeerMsg::Locate { asker, vshards } => {
                let (owners, restores) = self.routing.owners_with_restores(vshards, None, plinth_wire::RESTORES_MAX, true);
                sink.peer.push((from, PeerMsg::Located { asker, dc: self.cfg.dc, owners, restores }));
            }
            // What a front door names is learned for the whole process:
            // every leader here may hold entries for those vshards (the
            // asker requeues at once, the others at their next tick). An
            // answer naming none of them leaves the Locate in flight, so
            // a door without a map is not asked again at every batch.
            PeerMsg::Located { asker, dc, ref owners, ref restores } => {
                // Restores first: an owner may be a group that replaced
                // one this process still names.
                let restored = self.learn_restores(dc, restores);
                let confirmed = self.routing.confirm_remote_owners(dc, owners);
                let answered = !owners.is_empty();
                if answered {
                    self.routing.learned.located(dc, from);
                }
                let learned = self.routing.learned.learn(dc, owners);
                if learned || confirmed || (restored && answered) {
                    for (id, g) in self.groups.iter_mut() {
                        if let Some(l) = g.leader_mut() {
                            l.map_moved();
                            self.dirty.insert(*id);
                        }
                    }
                    self.group_peer_msg(asker, from, msg, sink);
                }
                if answered {
                    self.pass_locate(dc, asker, sink);
                }
            }
            PeerMsg::Forward { origin, addr, hops, frame } => self.forwarded(from, (origin, addr, hops), *frame, sink),
            // A source unit's new group asks its old group.
            PeerMsg::DrainQuery { group, asker, .. } if !self.groups.contains_key(&group) => {
                sink.peer.extend(self.restored_since(group, asker).map(|answer| (from, answer)));
            }
            PeerMsg::DrainQuery { group, .. } => self.group_peer_msg(group, from, msg, sink),
            PeerMsg::Drained { asker, .. } => self.group_peer_msg(asker, from, msg, sink),
            // Counted even while fenced: it only lets files already
            // written go on.
            PeerMsg::Durable { marks } => {
                // Of an earlier process of it, on a link that ends.
                let stale = |m: &DurableMark| m.index == u64::MAX && self.periodic.contains(from);
                for m in marks.into_iter().filter(|m| !stale(m)) {
                    if let Some(g) = self.groups.get_mut(&m.group) {
                        g.on_durable(from, m.index, m.term);
                        self.dirty.insert(m.group);
                    }
                }
            }
            PeerMsg::ReadAsk { group, .. }
            | PeerMsg::ReadAnswer { group, .. }
            | PeerMsg::ReadRefused { group, .. }
            | PeerMsg::MemberAsk { group, .. }
            | PeerMsg::Member { group, .. }
            | PeerMsg::NotMember { group, .. }
            | PeerMsg::LoadAsk { group }
            | PeerMsg::LoadsAlone { group }
            | PeerMsg::Follow { group, .. } => {
                self.follower_peer_msg(group, from, msg, sink)
            }
        }
    }

    /// The engine of `node` syncs otherwise than before: every group led
    /// here may wait for its disk now, or no more.
    fn sync_changed(&mut self, node: NodeId, periodic: bool) {
        for (id, group) in self.groups.iter_mut() {
            group.sync_changed(node, periodic);
            self.dirty.insert(*id);
        }
    }

    /// A follower-read message for group `id`, whatever this member's role.
    fn follower_peer_msg(&mut self, id: GroupId, from: NodeId, msg: PeerFrame<E>, sink: &mut Sink<E>) {
        if !self.groups.contains_key(&id) {
            return;
        }
        self.dirty.insert(id);
        let earlier = std::mem::take(&mut sink.wake);
        let (mut env, groups) = self.env();
        if let Some(g) = groups.get_mut(&id) {
            g.on_follower_msg(from, msg, &mut env, sink);
        }
        // Dirty already: its wake steps it alone.
        sink.wake = earlier;
    }

    /// A delivery frame of another DC that came through a front door
    /// (`PeerMsg::Forward`, docs/SCALE.md). The group's leader here takes
    /// it as if `origin` sent it, so every answer goes to `origin` direct.
    /// Anywhere else it is passed on in memory, nothing written, to the
    /// leader this node knows (its own Raft's, if it is a member, else its
    /// routing target, past a member whose link is down), at most
    /// `FORWARD_HOPS_MAX` times; past
    /// that, or with no leader known, `origin` hears `NotHere` for a
    /// delivery frame and sends through a front door again (a drain
    /// question is dropped, but for a group restored as another: the asker
    /// asks again).
    fn forwarded(&mut self, from: NodeId, (origin, addr, hops): (NodeId, String, u8), frame: PeerFrame<E>, sink: &mut Sink<E>) {
        let Some(group) = frame.forwarded_to() else { return };
        self.peers.learn_addr(origin, &addr, sink);
        let here = group.dc() == Some(self.cfg.dc);
        let leads = here && self.groups.get_mut(&group).is_some_and(|g| g.leader_mut().is_some());
        if leads {
            self.count_peer_rx(origin);
            self.peer_msg(origin, frame, sink);
            return;
        }
        // A member here that does not lead knows the leader from its own
        // Raft: that is the next hop. (One that was removed hears nothing
        // more of the group: the leader it knows is an old one.) The
        // routing target may be this node itself (a resend timeout moves it
        // past the leader, round to the first member), and nothing it
        // forwards would move it.
        let me = self.cfg.node;
        let peers = &self.peers;
        let usable = |to: NodeId| here && to != me && to != from && hops < FORWARD_HOPS_MAX && !peers.is_gone(to);
        let raft_leader = self.groups.get(&group).filter(|g| g.is_member()).and_then(|g| g.leads().err().flatten()).filter(|&to| usable(to));
        // Nobody tells a node outside the group that its target died or lacks
        // a leader: skip down/unusable members and rotate across all members
        // per forward so retries reach a healthy leader.
        let next = raft_leader.or_else(|| {
            if !here || hops >= FORWARD_HOPS_MAX {
                return None;
            }
            self.routing.forward_target(group, usable, |to| peers.is_down(to))
        });
        match (next, &frame) {
            (Some(to), _) => sink.peer.push((to, PeerMsg::Forward { origin, addr, hops: hops + 1, frame: Box::new(frame) })),
            (None, PeerMsg::Deliveries { stream, .. }) => sink.peer.push((origin, self.not_here(*stream))),
            // A drain question or a standby's is asked again on the asker's
            // next round, through the next front door.
            (None, PeerMsg::DrainQuery { asker, .. }) => sink.peer.extend(self.restored_since(group, *asker).map(|answer| (origin, answer))),
            (None, _) => {}
        }
    }

    /// The answer to the drain question of `asker` for `group`, which is
    /// not here: if the group was restored as another, that one, to another
    /// DC (it holds no record of this DC's restores). The asker retargets
    /// what it holds and asks the new group.
    fn restored_since(&self, group: GroupId, asker: GroupId) -> Option<PeerFrame<E>> {
        if asker.dc() == Some(self.cfg.dc) || !self.routing.is_restored(group) {
            return None;
        }
        let restores = self.routing.restores_into(&[self.routing.successor(group)]);
        Some(PeerMsg::Located { asker, dc: self.cfg.dc, owners: Vec::new(), restores })
    }

    /// The refusal of a delivery on `stream` that no group here takes:
    /// `Restored` to a source of another DC if the destination was
    /// restored as another group (it holds no record of this DC's
    /// restores), else `NotHere`.
    fn not_here(&self, stream: plinth_core::StreamKey) -> PeerFrame<E> {
        if stream.src_dc != self.cfg.dc && self.routing.is_restored(stream.dst_group) {
            let restores = self.routing.restores_into(&[self.routing.successor(stream.dst_group)]);
            return PeerMsg::Restored { stream, restores };
        }
        PeerMsg::NotHere { stream }
    }

    /// Note restores of another DC `dc` that a node of it named; a new one
    /// wakes every leader here, which retargets its streams with it
    /// (`Leader::check_restores`) at its next step.
    fn learn_restores(&mut self, dc: DcId, restores: &[Restore]) -> bool {
        if !restores.is_empty() && self.routing.learn_restores(dc, restores) {
            for (id, g) in self.groups.iter_mut() {
                if g.leader_mut().is_some() {
                    self.dirty.insert(*id);
                }
            }
            return true;
        }
        false
    }

    /// Hand a delivery-control message to local group `id` (nothing if this
    /// node does not have it: the sender retries on its timer).
    fn group_peer_msg(&mut self, id: GroupId, from: NodeId, msg: PeerFrame<E>, sink: &mut Sink<E>) {
        if !self.routing.known() || !self.groups.contains_key(&id) {
            return;
        }
        self.dirty.insert(id);
        let earlier = std::mem::take(&mut sink.wake);
        let (mut env, groups) = self.env();
        if let Some(g) = groups.get_mut(&id) {
            g.on_peer(from, msg, &mut env, sink);
        }
        // Dirty already: its wake steps it alone.
        sink.wake = earlier;
    }

    fn unreachable(&mut self, node: NodeId) {
        for (id, g) in self.groups.iter_mut() {
            if g.members().contains(&node) {
                g.report_unreachable(node);
                self.dirty.insert(*id);
            }
        }
    }

    // ----- helper -------------------------------------------------------

    fn control_frame(&mut self, frame: &[u8], sink: &mut Sink<E>) -> bool {
        let Ok(msg) = from_bytes::<ToEngine>(frame) else { return false };
        self.control(msg, sink);
        true
    }

    /// The helper sees to it that etcd has the entries `newer`, too.
    fn tell_newer(&self, newer: Vec<(VShardId, GroupId, MapEpoch)>, sink: &mut Sink<E>) {
        if !newer.is_empty() {
            warn!(self.log, "the map from etcd is older than the one here"; "entries" => newer.len());
            sink.helper.push(FromEngine::NewerMap { entries: newer });
        }
    }

    /// `dc`'s map changed: this DC's map gives every leader and follower copy
    /// its vshards and the new epoch (one pass over the map for all groups).
    fn map_changed(&mut self, dc: DcId) {
        if dc != self.cfg.dc {
            // Another DC's map only routes delivery streams: held entries
            // may have a group now.
            for g in self.groups.values_mut() {
                if let Some(l) = g.leader_mut() {
                    l.map_moved();
                }
            }
            return;
        }
        let epoch = self.routing.epoch();
        let mut owned = self.routing.owned_all();
        for (id, g) in self.groups.iter_mut() {
            g.set_map(epoch, owned.remove(id).unwrap_or_default());
        }
    }

    fn control(&mut self, msg: ToEngine, sink: &mut Sink<E>) {
        match msg {
            ToEngine::Map { dc, epoch, entries } => {
                let first = dc == self.cfg.dc && !self.routing.known();
                match self.routing.set_map(dc, epoch, &entries) {
                    Ok(newer) => self.tell_newer(newer, sink),
                    Err(e) => {
                        warn!(self.log, "map rejected"; "dc" => dc.0, "error" => e);
                        return;
                    }
                }
                self.map_changed(dc);
                if dc == self.cfg.dc && self.fenced {
                    self.end_fence(sink);
                } else if first && !self.groups.is_empty() {
                    self.dirty.insert_all();
                }
            }
            // The only frame that holds off the self-fence: a helper cut off
            // from etcd goes on sending the others.
            ToEngine::KeepAlive { silence_ms } => {
                self.keep_alive(sink.now);
                self.helper_silence_ms = silence_ms;
                if self.cfg.voters == Voters::ONE {
                    sink.helper.push(FromEngine::KeptAlive { silence_ms });
                }
            }
            ToEngine::InTouch => self.in_touch = Some(sink.now),
            ToEngine::MapChanges { dc, epoch, entries } => {
                match self.routing.apply_changes(dc, epoch, &entries) {
                    Ok(newer) => self.tell_newer(newer, sink),
                    Err(e) => {
                        warn!(self.log, "map changes rejected"; "dc" => dc.0, "error" => e);
                        return;
                    }
                }
                self.map_changed(dc);
            }
            // The helper names this DC's nodes only; node ids hold their
            // DC, so one of another DC is a broken helper and is ignored.
            ToEngine::PeerAddr { node, addr } if node.is_in(self.cfg.dc) => {
                self.peers.set_addr(node, addr, sink);
                // Its clock may have come before: now its server is known.
                self.correct_clock(sink);
            }
            ToEngine::PeerAddr { node, .. } => warn!(self.log, "peer address of a node outside this DC ignored"; "node" => node.0),
            ToEngine::PeerGone { node } => {
                self.peers.remove(node, sink);
                self.disks.set(node, DiskSpace::Ok);
                self.disks.set_slow(node, false);
                self.disks.set_unfit(node, false);
            }
            ToEngine::DiskSpace(level) => {
                if self.disks.set(self.cfg.node, level) {
                    warn!(self.log, "room on the disk"; "level" => ?level);
                }
            }
            // Members of this DC's groups only: no other DC's are held.
            ToEngine::Members { dc, group, voters } => {
                if dc == self.cfg.dc {
                    self.routing.set_members(group, voters);
                }
            }
            ToEngine::Dc { dc, mut doors } => {
                // A door outside its DC's range is a broken entry.
                doors.retain(|(node, _)| node.is_in(dc) && dc != self.cfg.dc);
                if doors.is_empty() {
                    return;
                }
                // A door linked already follows a changed address; the
                // others get a link when a frame goes to them.
                for (node, addr) in doors.iter().take(learned::DOORS_KEPT) {
                    if self.peers.has_addr(*node) {
                        self.peers.learn_addr(*node, addr, sink);
                    }
                }
                self.routing.learned.set_doors(dc, doors);
                // Used at once, and sent before the next input: with more
                // DCs in use than the table holds, a later answer evicts
                // these doors, and they must not wait for a timer.
                let mut led = Vec::new();
                let (mut env, groups) = self.env();
                for (id, g) in groups.iter_mut() {
                    if let Some(l) = g.leader_mut() {
                        l.dc_found(dc, &mut env, sink);
                        led.push(*id);
                    }
                }
                for id in led {
                    self.dirty.insert(id);
                }
                self.flush(sink);
            }
            ToEngine::Verified { group, object, dc } => {
                let home = self.cfg.dc;
                let elsewhere = self.groups.get(&group).is_some_and(|g| g.wants_copy_elsewhere(&object, home));
                for m in self.uploads.verified(group, &object, dc, elsewhere, sink.now) {
                    self.send_helper(m, sink);
                }
                if let Some(l) = self.groups.get_mut(&group).and_then(|g| g.leader_mut()) {
                    l.on_verified(&object, dc);
                }
            }
            ToEngine::Fetched { request, result, covers } => {
                let Some(id) = self.uploads.fetched(request) else { return };
                if let Some((path, waiting)) = self.disk.downloads.ended(request, &result, sink.now) {
                    self.file_came(&path, &result, waiting, sink);
                    return;
                }
                self.dirty.insert(id);
                let (mut env, groups) = self.env();
                if let Some(g) = groups.get_mut(&id) {
                    g.on_fetched(request, result, covers, &mut env, sink);
                }
            }
            ToEngine::NextSegment { request, result } => {
                let Some(id) = self.uploads.fetched(request) else { return };
                let (mut env, groups) = self.env();
                if let Some(g) = groups.get_mut(&id) {
                    g.on_next_segment(request, result, &mut env, sink);
                }
            }
            ToEngine::Admin(admin) => self.admin(admin, sink),
            ToEngine::Stored { request } => self.leaves.stored(request, sink),
            ToEngine::NotHealed { path, why } => {
                warn!(self.log, "ALARM: a file is damaged and has no copy to replace it"; "path" => &path, "why" => why);
                let Some(id) = files::group_of(&path) else { return };
                self.dirty.insert(id);
                let leads = self.groups.get_mut(&id).is_some_and(|g| g.leader_mut().is_some());
                if let Some((_, index)) = files::snapshot_of(&path).filter(|_| !leads) {
                    for m in self.uploads.give_up(id, index, sink.now) {
                        self.send_helper(m, sink);
                    }
                }
                let (env, groups) = self.env();
                if let Some(g) = groups.get_mut(&id) {
                    g.hand_over(env.disks);
                }
            }
            ToEngine::DrainKeys { group, keys } => {
                if let Some(l) = self.groups.get_mut(&group).and_then(|g| g.leader_mut()) {
                    l.drain_keys_found(keys, sink.now);
                }
            }
            ToEngine::IndexRunsFailed { group, keys, over } => {
                if let Some(l) = self.groups.get_mut(&group).and_then(|g| g.leader_mut()) {
                    l.index_runs_failed(keys, over, sink.now);
                }
            }
            // The helper replaced or removed it: never read the old file.
            ToEngine::FileChanged { path } => {
                self.disk.invalidate(&path, &mut sink.out);
                if let Some(g) = files::group_of(&path).and_then(|id| self.groups.get_mut(&id)) {
                    g.file_changed(&path);
                }
                // A base the helper merged: a RAM cache's leader adopts it.
                if let Some((group, index)) = files::merged_base_of(&path) {
                    if let Some(l) = self.groups.get_mut(&group).and_then(|g| g.leader_mut()) {
                        l.base_merged(index, sink);
                    }
                }
            }
        }
    }

    /// The download of `path` ended (`copy`: where its copy is): the reads
    /// of the groups `waiting` for it go on.
    fn file_came(&mut self, path: &str, copy: &Result<String, String>, waiting: Vec<GroupId>, sink: &mut Sink<E>) {
        for id in waiting {
            self.dirty.insert(id);
            let (mut env, groups) = self.env();
            if let Some(g) = groups.get_mut(&id) {
                g.on_downloaded(path, copy, &mut env, sink);
            }
        }
    }

    fn admin(&mut self, admin: Admin, sink: &mut Sink<E>) {
        let seed = self.seed;
        let log = self.log.clone();
        match &admin {
            Admin::CreateGroup { group, .. } | Admin::JoinGroup { group } | Admin::RestoreGroup { group, .. }
                if self.routing.is_restored(*group) || self.set_aside.contains(group) =>
            {
                let why = format!("group {} was dropped here", group.0);
                sink.admin_done(admin, Err(why));
            }
            Admin::CreateGroup { group, .. } | Admin::JoinGroup { group } | Admin::RestoreGroup { group, .. } if !self.may_start(*group) => {
                let why = format!("group {}: files of an earlier member may still be here; retry", group.0);
                sink.admin_done(admin, Err(why));
            }
            Admin::CreateGroup { group, voters, learners } => {
                // A learner may start in a running group, which has two or
                // four voters while one is replaced.
                let had = usize::from(!voters.contains(&self.cfg.node)) * 2;
                if let Err(why) = group::members_fit(self.cfg.voters, voters.len(), learners.len(), had) {
                    sink.admin_done(admin.clone(), Err(why));
                    return;
                }
                if let Err(why) = raft_id::valid_members(*group, voters, learners) {
                    sink.admin_done(admin.clone(), Err(why));
                    return;
                }
                if self.cfg.read_only && voters.contains(&self.cfg.node) {
                    sink.admin_done(admin.clone(), Err(READ_ONLY_VOTER.into()));
                    return;
                }
                let (id, conf) = (*group, conf_state(*group, voters, learners));
                if self.start_again(id, &conf, None, &admin, sink) {
                    return;
                }
                let (env, groups) = self.env();
                let g = Group::create(id, conf, admin, &env, seed, log, sink);
                groups.insert(id, g);
            }
            Admin::JoinGroup { group } => {
                // It is to be a voter beside others.
                let never = match self.cfg.voters {
                    Voters::ONE => Some(format!("{ONE_VOTER_JOINS}; {}", group::TO_THREE)),
                    _ => self.cfg.read_only.then(|| READ_ONLY_VOTER.into()),
                };
                if let Some(why) = never {
                    sink.admin_done(admin.clone(), Err(why));
                    return;
                }
                let (id, conf) = (*group, ConfState::default());
                if self.start_again(id, &conf, None, &admin, sink) {
                    return;
                }
                let (env, groups) = self.env();
                let g = Group::create(id, conf, admin, &env, seed, log, sink);
                groups.insert(id, g);
            }
            Admin::RestoreGroup { group, from, index, term } => {
                if self.cfg.read_only {
                    sink.admin_done(admin.clone(), Err(READ_ONLY_VOTER.into()));
                    return;
                }
                let (id, end, conf) = (*group, (*index, *term), conf_state(*group, &[self.cfg.node], &[]));
                if self.start_again(id, &conf, Some(end), &admin, sink) {
                    return;
                }
                // On an engine of 3-voter groups the old group's log, if it
                // is here, is taken over whole: not before its member
                // stopped and was marked.
                if self.is_dropping(*from) || self.takeover.is_some() {
                    sink.admin_done(admin.clone(), Err(format!("group {} still stops here, or another log is taken over", from.0)));
                    return;
                }
                if self.cfg.voters != Voters::ONE && self.set_aside.contains(from) {
                    let log = group::new_log(*from, &self.cfg);
                    self.takeover = Some(TakeOver::start(*from, (id, end, raft_id::to_raft(id, self.cfg.node)), admin.clone(), log, sink));
                    return;
                }
                let (env, groups) = self.env();
                let g = Group::restore(id, end, admin, &env, seed, log, sink);
                groups.insert(id, g);
            }
            Admin::DropGroup { group, to } => {
                // Every engine hands its streams with the restored group
                // to the new one (`Leader::retargets`).
                self.routing.set_restored(*group, *to);
                self.drop_group(*group, admin.clone(), sink)
            }
            other => {
                let id = other.group();
                self.dirty.insert(id);
                let (mut env, groups) = self.env();
                match groups.get_mut(&id) {
                    Some(g) => g.admin(admin, &mut env, sink),
                    None => sink.admin_done(admin, Err(format!("group {} is not on this node", id.0))),
                }
            }
        }
    }

    /// The self-fence of a 1-voter engine: its helper sent no keep-alive for
    /// longer than they allow. Then the helper may be gone from etcd and
    /// this engine's groups restored elsewhere (the planner
    /// waits at least twice that long, see `docs/DESIGN.md`): it serves,
    /// proposes and uploads nothing, and closes the helper's connection, so
    /// only a new one (which drops restored groups before its map) ends
    /// the fence. Engines of 3-voter groups never fence.
    fn fence_if_silent(&mut self, sink: &mut Sink<E>) {
        let silent_ms = sink.now.since(self.kept_alive) / 1_000_000;
        if self.cfg.voters != Voters::ONE || self.fenced || self.helper_silence_ms == 0 || silent_ms <= self.helper_silence_ms {
            return;
        }
        warn!(self.log, "no keep-alive from the helper: fenced until a new map"; "silent_ms" => silent_ms, "allowed_ms" => self.helper_silence_ms);
        self.fenced = true;
        for c in self.feeds.refuse_parked() {
            sink.replies.push((c, error_reply::<E>(CoreError::NotReady)));
        }
        self.subs.end_all();
        for g in self.groups.values_mut() {
            g.on_fence(sink);
        }
        if let Some(conn) = self.conns.control() {
            self.close(conn, sink);
        }
    }

    /// Whether the engine's loop stalled: more than half the allowed
    /// silence (R/4) since its last tick. A keep-alive read then may have
    /// waited in the socket all that time.
    fn stalled(&self, now: Mono) -> bool {
        let gap_ms = self.last_tick.map_or(0, |t| now.since(t) / 1_000_000);
        self.helper_silence_ms > 0 && gap_ms > self.helper_silence_ms / 2
    }

    /// A keep-alive read now: it shows the helper alive for the self-fence,
    /// but not in a stalled wake-up, nor before the first normal tick after
    /// one. Returns whether it was accepted as fresh.
    fn keep_alive(&mut self, now: Mono) -> bool {
        if !self.stalled(now) && self.ticks >= self.fresh_from_tick {
            self.kept_alive = now;
            return true;
        }
        false
    }

    /// A fresh map of this DC ended the fence: serve again, and announce
    /// the files held back. The helper sends it only after a renewal of its
    /// registration, so it is as good as a keep-alive. A map read during a
    /// stalled wake-up (or before the first normal tick after one) may have
    /// waited in the socket through the stall, so the fence stays up and the
    /// helper connection is closed to force a fresh session.
    fn end_fence(&mut self, sink: &mut Sink<E>) {
        if !self.keep_alive(sink.now) {
            warn!(self.log, "ignoring map during stalled wake-up: staying fenced until a fresh helper connection");
            if let Some(conn) = self.conns.control() {
                self.close(conn, sink);
            }
            return;
        }
        info!(self.log, "fence ended by a new map");
        self.fenced = false;
        for (&id, g) in self.groups.iter() {
            if g.serves() {
                self.subs.started(id);
            }
        }
        self.dirty.insert_all();
        self.uploads.resend();
        self.retry_helper_asks(sink);
    }

    /// Whether a group may start here now: the groups on disk are known,
    /// it has not been dropped or restored elsewhere, no files of an earlier
    /// member of it are being removed or marked dropped, and no takeover
    /// involves it.
    fn may_start(&self, group: GroupId) -> bool {
        let busy = self.routing.is_restored(group)
            || self.set_aside.contains(&group)
            || self.leaves.contains(group)
            || self.groups.get(&group).is_some_and(Group::leaving)
            || self.dropping.contains_key(&group)
            || self.takeover.as_ref().is_some_and(|t| t.to == group || t.from == group);
        self.list_seq.is_none() && !busy
    }

    /// A create, join or restore of group `id`, which is here already: done,
    /// or run again on a member whose first write never landed
    /// (`Group::awaits_start`). Refused while it still starts: until its
    /// first write is there, a crash leaves no trace of it. False if the
    /// group is not here.
    fn start_again(&mut self, id: GroupId, conf: &ConfState, end: Option<SnapEnd>, admin: &Admin, sink: &mut Sink<E>) -> bool {
        let Some(group) = self.groups.get(&id) else { return false };
        if group.awaits_start() {
            self.dirty.insert(id);
            let (mut env, groups) = self.env();
            if let Some(g) = groups.get_mut(&id) {
                g.start_again(conf.clone(), end, admin.clone(), &mut env, sink);
            }
        } else {
            let running = group.is_running();
            sink.admin_done(admin.clone(), if running { Ok(()) } else { Err(format!("group {} still starts here", id.0)) });
        }
        true
    }

    /// `Admin::DropGroup`: stop the member at once and close its files; then
    /// create the marker `log/<group>.dropped`, which keeps every later
    /// start from starting the group, and sync it into the directory. Then
    /// the step is done. The files stay: for a group restored on this engine
    /// (`TakeOver`), or for an operator.
    fn drop_group(&mut self, group: GroupId, admin: Admin, sink: &mut Sink<E>) {
        if self.list_seq.is_some() {
            // The groups on disk are not known yet (`listed_groups`): hold
            // this drop until `Input::Listed` arrives so a group on disk is
            // marked dropped instead of restarted live.
            self.dropping.entry(group).or_default().push(admin);
            return;
        }
        if self.groups.contains_key(&group) {
            warn!(self.log, "group restored as another: dropped here"; "group" => group.0);
            let (mut env, groups) = self.env();
            if let Some(g) = groups.get_mut(&group) {
                g.retire(&mut env, sink);
            }
        } else if !self.is_dropping(group) {
            sink.admin_done(admin, Ok(()));
            return;
        }
        self.dropping.entry(group).or_default().push(admin);
    }

    /// Whether `group`'s member is here, being taken over into here, or was
    /// here and is not marked as dropped yet.
    fn is_dropping(&self, group: GroupId) -> bool {
        self.groups.contains_key(&group)
            || self.dropping.contains_key(&group)
            || self.takeover.as_ref().is_some_and(|t| t.to == group)
    }

    /// The member of a dropped group is closed: mark it.
    fn mark_dropped(&mut self, group: GroupId, sink: &mut Sink<E>) {
        let token = sink.token(tag::META, GroupId(0));
        sink.out.push(Output::Open { token, path: dropped_marker(group), create: true });
        self.drops.insert(token.seq, (group, DropStep::Creating));
    }

    /// A step of a dropped group's marker finished.
    fn drop_step_done(&mut self, seq: u64, result: Result<(), IoError>, sink: &mut Sink<E>) {
        let Some((group, step)) = self.drops.remove(&seq) else { return };
        if let Err(e) = result {
            sink.fail(format!("marking a restored group dropped: {e:?}"));
            return;
        }
        match step {
            DropStep::Creating => {
                let token = sink.token(tag::META, GroupId(0));
                sink.out.push(Output::SyncDir { token, path: "log".into() });
                self.drops.insert(token.seq, (group, DropStep::Syncing));
            }
            DropStep::Syncing => {
                self.set_aside.insert(group);
                for admin in self.dropping.remove(&group).unwrap_or_default() {
                    sink.admin_done(admin, Ok(()));
                }
            }
        }
    }

    /// The takeover came to an end, if `taken` is one: start the new group,
    /// or finish a `DropGroup` that arrived while it ran.
    fn taken(&mut self, taken: Option<Taken>, sink: &mut Sink<E>) {
        let Some(taken) = taken else { return };
        let Some(TakeOver { from, to, admin, end, committed, damage, .. }) = self.takeover.take() else { return };
        let (seed, log) = (self.seed, self.log.clone());
        if let Some(why) = damage {
            warn!(log, "ALARM: the last copy's log is damaged: writes it held behind the damage are lost"; "group" => to.0, "old_group" => from.0, "why" => why);
        }
        match taken {
            Taken::Failed(why) => {
                sink.admin_done(admin, Err(format!("taking over the log of group {}: {why}", from.0)));
                for drop in self.dropping.remove(&to).unwrap_or_default() {
                    sink.admin_done(drop, Err(format!("taking over the log of group {} failed: {why}", from.0)));
                }
                return;
            }
            Taken::Upto(last) => {
                self.set_aside.remove(&from);
                if self.dropping.contains_key(&to) {
                    warn!(log, "group dropped while taking over the log of the group it was restored from";
                        "group" => to.0, "old_group" => from.0);
                    sink.admin_done(admin, Err(format!("group {} was dropped while taking over group {}", to.0, from.0)));
                    self.mark_dropped(to, sink);
                    return;
                }
                warn!(log, "group goes on from the log of the group it was restored from";
                    "group" => to.0, "old_group" => from.0, "snapshot" => end.0.0, "last_entry" => last.0);
                let (env, groups) = self.env();
                groups.insert(to, Group::rescued(to, committed, &env, seed, log, sink));
                sink.admin_done(admin, Ok(()));
            }
            Taken::Nothing => {
                if self.dropping.contains_key(&to) {
                    warn!(log, "group dropped while taking over the log of the group it was restored from";
                        "group" => to.0, "old_group" => from.0);
                    sink.admin_done(admin, Err(format!("group {} was dropped while taking over group {}", to.0, from.0)));
                    for drop in self.dropping.remove(&to).unwrap_or_default() {
                        sink.admin_done(drop, Ok(()));
                    }
                    return;
                }
                warn!(log, "group goes on from a snapshot alone: no log of its old group goes on from there here"; "group" => to.0, "old_group" => from.0, "snapshot" => end.0.0);
                let (env, groups) = self.env();
                groups.insert(to, Group::restore(to, end, admin, &env, seed, log, sink));
            }
        }
        self.dirty.insert(to);
    }

    /// Uploads and fetches the helper has not answered in time, or has not
    /// heard of since its link came back, sent again, a batch at a time
    /// (`Uploads::due`): refused for a full queue, failed, or with the
    /// answer dropped, they never wait for a reconnect.
    fn retry_helper_asks(&mut self, sink: &mut Sink<E>) {
        let (groups, home) = (&self.groups, self.cfg.dc);
        let wanted = |g: GroupId, object: &Uploaded| groups.get(&g).is_some_and(|g| g.wants_copy_elsewhere(object, home));
        let unwanted = |g: GroupId, object: &Uploaded| groups.get(&g).is_some_and(|g| g.unwanted(object, sink.now));
        let again = self.uploads.due(sink.now, wanted, unwanted);
        for m in again {
            self.send_helper(m, sink);
        }
    }

    fn send_helper(&mut self, msg: FromEngine, sink: &mut Sink<E>) {
        // Fenced: uploads stay tracked, sent when the fence ends.
        if self.fenced && matches!(msg, FromEngine::Upload { .. }) {
            return;
        }
        match self.conns.control() {
            Some(conn) => sink.send_with(conn, |out| {
                framing::frame_value(&msg, out);
            }),
            None => {
                // Status is periodic, Hello is sent on every connect, and
                // uploads and fetches are re-sent from `uploads`: only admin
                // answers are worth keeping.
                if !matches!(msg, FromEngine::AdminDone { .. }) {
                    return;
                }
                if self.helper_pending.len() >= HELPER_PENDING_MAX {
                    warn!(self.log, "helper disconnected too long; dropping oldest message");
                    self.helper_pending.pop_front();
                }
                self.helper_pending.push_back(msg);
            }
        }
    }

    // ----- after each input ---------------------------------------------

    /// After an input that is not the wake timer: route what the input
    /// produced (replies, admin answers, released raft messages, peer
    /// frames) but leave group stepping to the wake, which the runtime fires
    /// once the inputs of this loop turn are handled. Several inputs that
    /// touch a group then make one Ready, and its messages go out together.
    fn defer(&mut self, sink: &mut Sink<E>) {
        self.flush(sink);
        self.send_replies(sink);
        self.arm_wake(sink);
    }

    /// Arm the wake timer (at "now") if anything waits for a settle.
    fn arm_wake(&mut self, sink: &mut Sink<E>) {
        if std::mem::take(&mut sink.wake) {
            self.wake_all = true;
        }
        let load = self.load.as_ref().is_some_and(|l| l.wants_more(sink.now));
        let pending = self.wake_all || load || !self.dirty.is_empty() || !self.waiting_slices.is_empty() || !self.loopback.is_empty() || self.feeds.answers_wait();
        if pending && self.wake_seq.is_none() {
            let token = sink.token(tag::TIMER, GroupId(0));
            self.wake_seq = Some(token.seq);
            let at = sink.now;
            sink.out.push(Output::SetTimer { token, at });
        }
        self.arm_load_retry(sink);
    }

    /// Arm a timer for when the load generator's `RetryLater` wait ends,
    /// unless one is armed (a later refusal moves the wait: that timer
    /// then finds nothing to send and arms the next).
    fn arm_load_retry(&mut self, sink: &mut Sink<E>) {
        if self.load_seq.is_some() {
            return;
        }
        let Some(at) = self.load.as_ref().and_then(|l| l.retry_at(sink.now)) else { return };
        let token = sink.token(tag::TIMER, GroupId(0));
        self.load_seq = Some(token.seq);
        sink.out.push(Output::SetTimer { token, at });
    }

    /// One group whose ordinary slice waited. Rotate so a group with
    /// more already committed cannot keep taking the first turn. This
    /// schedules a normal step, which checks the current role and fences.
    fn slice_turn(&mut self) -> Option<GroupId> {
        self.take_slice_turn(false)
    }

    fn take_slice_turn(&mut self, clean_only: bool) -> Option<GroupId> {
        use std::ops::Bound::{Excluded, Unbounded};
        if self.waiting_slices.is_empty() {
            return None;
        }
        let next = self.last_slice_turn.and_then(|id| self.waiting_slices.range((Excluded(id), Unbounded)).next());
        let id = next.or_else(|| self.waiting_slices.first()).copied()?;
        if clean_only && self.dirty.contains(&id) {
            return None;
        }
        self.waiting_slices.remove(&id);
        self.last_slice_turn = Some(id);
        Some(id)
    }

    /// One wake may follow hundreds of completions. A group that had
    /// already committed a slice need not wait for another whole batch
    /// of inputs. Use this input's turn only for a group with no new
    /// work to batch. Leave its normal wake and the other groups alone.
    fn resume_slice(&mut self, sink: &mut Sink<E>) {
        if sink.slice_applied || sink.wake || sink.fatal.is_some() || self.fenced || self.exit || self.wake_all || self.wake_seq.is_none() {
            return;
        }
        if sink.catch_up_left == 0 || self.caught_up_last.is_some() {
            return;
        }
        let Some(id) = self.take_slice_turn(true) else { return };
        let budget_ns = self.cfg.tune.admission_budget_ms.saturating_mul(1_000_000);
        let (mut env, groups) = self.env();
        let Some(g) = groups.get_mut(&id) else { return };
        // Same role, durability and fence checks as in settle. Never give
        // catch-up extra credit between wakes.
        g.step(&mut env, sink);
        if !g.spare_queued && g.wants_spare() {
            g.spare_queued = true;
            let fresh = g.copy_fresh(sink.now, budget_ns);
            self.spare_work.queue(id, fresh);
        }
        if sink.catch_up_left == 0 {
            self.caught_up_last = Some(id);
        }
        if std::mem::take(&mut sink.wake) {
            self.dirty.insert(id);
        }
        self.waiting_slices.extend(sink.waiting_slices.drain(..));
    }

    /// Step every touched group and route what they produced, until quiet
    /// (or `SETTLE_ROUNDS_MAX` rounds; what is left gets the next wake).
    #[inline(never)]
    fn settle(&mut self, sink: &mut Sink<E>) {
        self.stats.settles += 1;
        sink.catch_up_left = self.catch_up_bytes;
        let after = self.caught_up_last.take();
        let mut turn = if sink.slice_applied { None } else { self.slice_turn() };
        if let Some(id) = turn {
            self.dirty.insert(id);
        }
        let mut caught_up_last = None;
        let mut woken = std::mem::take(&mut self.woken);
        let mut spare = Vec::new();
        let budget_ns = self.cfg.tune.admission_budget_ms.saturating_mul(1_000_000);
        for _ in 0..SETTLE_ROUNDS_MAX {
            let mut dirty = std::mem::take(&mut self.dirty_scratch);
            self.dirty.take_into(self.groups.keys().copied(), &mut dirty);
            if let Some(after) = after {
                // The groups that load or are behind take turns.
                let next = dirty.partition_point(|id| *id <= after);
                dirty.rotate_left(next);
            } else if let Some(id) = turn.take() {
                // Keep the other groups in order. Their input and Raft
                // work proceeds even if their own slice has to wait.
                if let Ok(i) = dirty.binary_search(&id) {
                    dirty[..=i].rotate_right(1);
                }
            }
            {
                let earlier = std::mem::take(&mut sink.wake);
                let (mut env, groups) = self.env();
                for id in &dirty {
                    if let Some(g) = groups.get_mut(id) {
                        g.step(&mut env, sink);
                        if sink.catch_up_left == 0 {
                            caught_up_last.get_or_insert(*id);
                        }
                        // It stopped early to keep the turn short: step it
                        // (alone) on the next wake, not in this settle.
                        if std::mem::take(&mut sink.wake) {
                            woken.push(*id);
                        }
                        if !g.spare_queued && g.wants_spare() {
                            g.spare_queued = true;
                            spare.push((*id, g.copy_fresh(sink.now, budget_ns)));
                        }
                    }
                }
                sink.wake = earlier;
            }
            self.dirty_scratch = dirty;
            self.flush(sink);
            let me = self.cfg.node;
            while let Some(msg) = self.loopback.pop_front() {
                self.peer_msg(me, msg, sink);
            }
            if self.dirty.is_empty() && sink.raft.is_empty() && sink.peer.is_empty() {
                break;
            }
        }
        for id in woken.drain(..) {
            self.dirty.insert(id);
        }
        self.woken = woken;
        self.waiting_slices.extend(sink.waiting_slices.drain(..));
        self.caught_up_last = caught_up_last;
        for (id, fresh) in spare {
            self.spare_work.queue(id, fresh);
        }
        self.flush(sink);
        self.send_replies(sink);
        self.arm_wake(sink);
    }

    /// Route everything the groups produced.
    fn flush(&mut self, sink: &mut Sink<E>) {
        self.feed_flush(sink);
        // Each list is swapped with an emptied one and drained, so both keep
        // their capacity across calls.
        let mut raft = std::mem::take(&mut self.raft_scratch);
        std::mem::swap(&mut raft, &mut sink.raft);
        for (group, m) in raft.drain(..) {
            let to = raft_id::from_raft(group, m.to);
            let is_snapshot = m.get_msg_type() == MessageType::MsgSnapshot;
            self.stats.raft_out += 1;
            let hold = self.cfg.tune.replica_flush_ms > 0
                && self.groups.get(&group).is_some_and(|g| g.holds(to, m.get_msg_type()));
            let sent = if hold { self.peers.hold_raft(to, group, &m, sink) } else { self.peers.send_raft(to, group, &m, sink) };
            if is_snapshot {
                // Snapshots carry only a marker, so "queued on the link" is
                // as good as delivered; raft needs the report to resume. (A
                // marker the runtime drops at its queue cap is caught by the
                // follower's reject, and raft sends it again.)
                if let Some(g) = self.groups.get_mut(&group) {
                    g.report_snapshot(to, sent);
                    self.dirty.insert(group);
                }
            }
        }
        self.raft_scratch = raft;
        let mut peer = std::mem::take(&mut self.peer_scratch);
        std::mem::swap(&mut peer, &mut sink.peer);
        for (to, msg) in peer.drain(..) {
            if to == self.cfg.node {
                self.loopback.push_back(msg);
            } else {
                self.stats.peer_out += 1;
                // A front door's link is made when a frame goes to it: a
                // discovery entry names doors, not links in use.
                if !self.peers.has_addr(to) {
                    if let Some(addr) = self.routing.learned.door_addr(to) {
                        self.peers.learn_addr(to, addr, sink);
                    }
                }
                if self.holds_follow(to, &msg) {
                    self.peers.hold(to, &msg, sink);
                } else {
                    if matches!(msg, PeerMsg::ReadAnswer { .. }) {
                        // The read waits for the entries up to its index.
                        self.peers.flush_held_to(to, sink);
                    }
                    self.peers.send(to, &msg, sink);
                }
            }
        }
        self.peers.flushed();
        self.arm_replica_flush(sink);
        self.peer_scratch = peer;
        let mut replies = std::mem::take(&mut self.reply_scratch);
        std::mem::swap(&mut replies, &mut sink.replies);
        for (c, reply) in replies.drain(..) {
            self.reply(c, reply, 0, sink);
        }
        self.reply_scratch = replies;
        for msg in std::mem::take(&mut sink.helper) {
            // Uploads and fetches are tracked; a snapshot may be held back.
            if let Some(m) = self.uploads.outgoing(msg, sink.now) {
                self.send_helper(m, sink);
            }
        }
        for (request, group) in std::mem::take(&mut sink.fetch_requesters) {
            self.uploads.set_requester(request, group);
        }
        if let Some(why) = sink.fatal.take() {
            error!(self.log, "fatal error, exiting"; "error" => why);
            self.exit = true;
        }
    }

    /// True if `msg` is a leader's `Follow` to one of its group's read
    /// replicas: it waits for the next replica flush with the appends.
    fn holds_follow<I>(&self, to: NodeId, msg: &PeerMsg<I>) -> bool {
        let PeerMsg::Follow { group, .. } = msg else { return false };
        self.cfg.tune.replica_flush_ms > 0 && self.groups.get(group).is_some_and(|g| g.replica_peer(to))
    }

    /// Arm the replica flush timer once a frame is held: held frames go
    /// at most `Tune::replica_flush_ms` after the first of them.
    fn arm_replica_flush(&mut self, sink: &mut Sink<E>) {
        let Some(since) = self.peers.held_since() else { return };
        if self.replica_flush_seq.is_none() {
            let token = sink.token(tag::TIMER, GroupId(0));
            self.replica_flush_seq = Some(token.seq);
            let at = since.plus_ms(self.cfg.tune.replica_flush_ms);
            sink.out.push(Output::SetTimer { token, at });
        }
    }

    /// Route a reply to its connection (or the load generator). `room`:
    /// bytes its frame is known to need at least, 0 if not known.
    fn reply(&mut self, c: ClientRef, reply: E::Reply, room: usize, sink: &mut Sink<E>) {
        if c.conn == load::LOAD_CONN {
            self.count_reply(&reply);
            if let Some(l) = self.load.as_mut() {
                l.on_reply(c.id, &reply, sink.now);
            }
            return;
        }
        let Some(conn) = self.conns.get_mut(c.conn) else { return };
        if conn.kind != Kind::Client {
            return;
        }
        conn.inflight = conn.inflight.saturating_sub(1);
        self.count_reply(&reply);
        self.conns.queue_reply(c.conn, c.id, reply, room);
    }

    fn count_reply(&mut self, reply: &E::Reply) {
        match E::reply_class(reply) {
            ReplyClass::Ok => self.stats.replies_ok += 1,
            ReplyClass::RetryLater { .. } => self.stats.replies_retry += 1,
            ReplyClass::Err => self.stats.replies_err += 1,
        }
    }

    /// Start reads waiting while their reads fit, first in line first,
    /// whichever group queued them; a job whose request is too old is
    /// answered "retry later" instead. O(1) per started, answered or stale
    /// entry. True if a job was answered (its reply is in `sink`).
    fn start_queued_reads(&mut self, sink: &mut Sink<E>) -> bool {
        if self.fenced {
            return false;
        }
        let mut answered = false;
        while let Some((id, lane)) = self.disk.slots.next_waiter() {
            let (mut env, groups) = self.env();
            if let Some(g) = groups.get_mut(&id) {
                answered |= g.start_queued_read(lane, &mut env, sink);
            }
        }
        answered
    }

    /// Drop cached read handles of paths this call removes, renames over
    /// or creates (a rewrite from offset 0): a later read opens the file
    /// as it is then. O(1) per output.
    fn forget_changed_files(&mut self, sink: &mut Sink<E>) {
        let mut closes = Vec::new();
        for o in &sink.out {
            match o {
                Output::Remove { path, .. } | Output::Open { path, create: true, .. } | Output::Rename { to: path, .. } => {
                    self.disk.invalidate(path, &mut closes);
                }
                _ => {}
            }
        }
        sink.out.append(&mut closes);
    }

    /// Send the replies collected in this call: one `Send` per connection;
    /// then the pushes: per subscribed connection one
    /// `Ended` frame on the reliable lane and one `Pushed` frame on the bulk
    /// lane, which the runtime drops whole for a client that stopped reading.
    fn send_replies(&mut self, sink: &mut Sink<E>) {
        self.conns.take_replies(|conn, items, room| sink.send_room_with(conn, room, |out| push_replies(items, CLIENT_FRAME_MAX, out)));
        self.subs.take_frames(|conn, frame, bulk| {
            let class = if bulk { Class::Bulk } else { Class::Control };
            sink.send_class_with(conn, class, |out| {
                framing::frame_value(frame, out);
            });
        });
    }

    /// The load mode's start condition: this DC's map covers every vshard,
    /// and every vshard it gives to a group led here is active there.
    fn load_ready(&self) -> bool {
        self.routing.map_complete()
            && self.groups.iter().filter(|(_, g)| g.role() == StateRole::Leader).all(|(id, g)| {
                let served: BTreeSet<VShardId> = g.serving().into_iter().collect();
                self.routing.owned_by(*id).iter().all(|v| served.contains(v))
            })
    }

    /// Requests of the load generator, if it has free slots.
    fn feed_load(&mut self, sink: &mut Sink<E>) {
        let Some(l) = self.load.as_mut() else { return };
        for (id, request) in l.next_requests(sink.now) {
            self.client_request(ClientRef { conn: load::LOAD_CONN, id }, request, sink);
        }
    }
}

/// `push_replies` into a new buffer.
#[cfg(test)]
fn reply_frames<R: Wire>(mut items: Vec<(u64, R)>, max_bytes: usize) -> Vec<u8> {
    let mut data = Vec::new();
    push_replies(&mut items, max_bytes, &mut data);
    data
}

/// Append the framed replies for one connection to `data`, each frame
/// encoded in place: a single reply as `Reply`, more as `ReplyBatch`
/// frames of at most `CLIENT_BATCH_MAX_ITEMS` items and `max_bytes` payload
/// bytes (a batch over it is split in halves; a single reply goes out
/// whatever its size, as before batching).
fn push_replies<R: Wire>(items: &mut Vec<(u64, R)>, max_bytes: usize, data: &mut Vec<u8>) {
    if items.len() <= CLIENT_BATCH_MAX_ITEMS {
        push_reply_frames(items, max_bytes, data);
        return;
    }
    let mut pending = items.drain(..);
    while pending.len() > 0 {
        let mut batch = pending.by_ref().take(CLIENT_BATCH_MAX_ITEMS).collect();
        push_reply_frames(&mut batch, max_bytes, data);
    }
}

fn push_reply_frames<R: Wire>(items: &mut Vec<(u64, R)>, max_bytes: usize, data: &mut Vec<u8>) {
    if items.len() <= 1 {
        if let Some((id, reply)) = items.pop() {
            framing::frame_value(&ReplyFrame::Reply { id, reply }, data);
        }
        return;
    }
    let frame = ReplyFrame::ReplyBatch { items: std::mem::take(items) };
    let start = data.len();
    let len = framing::frame_value(&frame, data);
    let ReplyFrame::ReplyBatch { items: batch } = frame else { return };
    *items = batch;
    if len <= max_bytes {
        items.clear();
        return;
    }
    data.truncate(start);
    let mut back = items.split_off(items.len() / 2);
    push_reply_frames(items, max_bytes, data);
    push_reply_frames(&mut back, max_bytes, data);
}

impl<E: NodeEngine> Machine for Node<E> {
    fn handle(&mut self, now: Mono, wall_ms: u64, input: Input, out: &mut Vec<Output>) {
        if self.exit {
            return;
        }
        let wall_ms = self.clock.time(now, wall_ms);
        let mut sink = match self.spare.take() {
            Some(mut s) => {
                s.reset(now, wall_ms, self.seq);
                s
            }
            None => Sink::new(now, wall_ms, self.seq),
        };
        let wake = matches!(&input, Input::Timer { token } if token.group == 0 && self.wake_seq == Some(token.seq));
        self.feeds.new_turn();
        if !wake {
            self.stats.inputs += 1;
        }
        // Before the input: it may have waited in a socket through a pause
        // of the process that outlasted the silence allowed.
        self.fence_if_silent(&mut sink);
        self.dispatch(input, &mut sink);
        self.feed_load(&mut sink);
        if wake {
            self.settle(&mut sink);
        } else {
            if !self.waiting_slices.is_empty() {
                self.resume_slice(&mut sink);
            }
            self.defer(&mut sink);
        }
        if self.start_queued_reads(&mut sink) {
            // Route the answers of jobs dropped unread.
            self.defer(&mut sink);
        }
        self.forget_changed_files(&mut sink);
        self.arm_sync(&mut sink);
        self.count_disk(&mut sink);
        self.seq = sink.seq();
        out.append(&mut sink.out);
        self.spare = Some(sink);
    }

    fn should_exit(&self) -> bool {
        self.exit
    }

    fn wants_idle(&self) -> bool {
        !self.exit && self.spare_work.wants(self.may_rebuild())
    }


    /// Spare time: one slice of one group's follower backlog (fresh copies
    /// first, `spare::SpareQueues`) or one rebuild, then settle like the
    /// wake does.
    fn idle(&mut self, now: Mono, wall_ms: u64, out: &mut Vec<Output>) {
        if self.exit {
            return;
        }
        let wall_ms = self.clock.time(now, wall_ms);
        let mut sink = match self.spare.take() {
            Some(mut s) => {
                s.reset(now, wall_ms, self.seq);
                s
            }
            None => Sink::new(now, wall_ms, self.seq),
        };
        let budget_ns = self.cfg.tune.admission_budget_ms.saturating_mul(1_000_000);
        while let Some(slice) = self.spare_work.next(self.may_rebuild()) {
            let (mut env, groups) = self.env();
            match slice {
                Slice::Apply(id) => {
                    let Some(g) = groups.get_mut(&id) else { continue };
                    if !g.wants_spare() {
                        g.spare_queued = false;
                        continue;
                    }
                    g.spare_apply(SPARE_SLICE_BYTES, &mut env, &mut sink);
                    let again = g.wants_spare().then(|| g.copy_fresh(now, budget_ns));
                    g.spare_queued = again.is_some();
                    if let Some(fresh) = again {
                        self.spare_work.requeue(id, fresh);
                    }
                    self.dirty.insert(id);
                }
                Slice::Rebuild(id) => {
                    let Some(g) = groups.get_mut(&id) else { continue };
                    g.rebuild_queued = false;
                    g.spare_rebuild(&mut env, &mut sink);
                    // The new copy loads and catches up: not fresh.
                    self.copies_behind |= g.has_copy();
                    self.dirty.insert(id);
                }
            }
            break;
        }
        self.settle(&mut sink);
        self.forget_changed_files(&mut sink);
        self.arm_sync(&mut sink);
        self.count_disk(&mut sink);
        self.seq = sink.seq();
        out.append(&mut sink.out);
        self.spare = Some(sink);
    }
}

/// The follower copies of a node's groups, summed for its stats.
#[derive(Default)]
struct CopyCounts {
    kept: u64,
    give_ups: u64,
    rebuilds: u64,
    staleness: plinth_core::Hist,
}

impl CopyCounts {
    fn add(&mut self, kept: bool, s: &crate::stats::GroupStats) {
        self.kept += u64::from(kept);
        self.give_ups += s.follower_give_ups;
        self.rebuilds += s.follower_rebuilds;
        self.staleness.merge(&s.follower_staleness);
    }

    /// The line, if any copy was kept or dropped.
    fn line(&self) -> Option<String> {
        (self.kept > 0 || self.give_ups > 0 || self.rebuilds > 0).then(|| {
            format!("follower copies: kept {} given up {} rebuilt {}; staleness {}", self.kept, self.give_ups, self.rebuilds, self.staleness.describe())
        })
    }
}

/// Where an `Admin::DropGroup` is.
enum DropStep {
    /// Its marker is being created.
    Creating,
    /// The log directory is being synced.
    Syncing,
}

/// The marker of a group dropped from this engine: `log/<group>.dropped`.
fn dropped_marker(group: GroupId) -> String {
    format!("log/{}{DROPPED}", group.0)
}

/// The suffix of a dropped group's marker in `log/`.
const DROPPED: &str = ".dropped";

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::engine::{CoreError, StreamEntry};
    use plinth_core::request::CoreRequest;
    use plinth_kvtest::{key, Kv, KvItem, KvReply, KvRequest};
    type Sink = crate::sink::Sink<Kv>;
    /// The test engine's peer frames.
    type PeerMsg = plinth_core::peer::PeerMsg<KvItem>;
    /// The test engine's client frames.
    type ClientFrame = plinth_wire::ClientFrame<KvRequest, KvReply, ()>;
    type Request = KvRequest;
    type Reply = KvReply;
    use plinth_core::config::Tune;
    use plinth_core::Key;
    use plinth_core::io::FileId;
    use plinth_core::limits::PEER_FRAME_MAX;
    use plinth_core::{DcId, LogIndex, MapEpoch, MoveUnit, StreamKey, StreamSeq};
    use plinth_core::peer::Restore;
    use plinth_wire::{frame_into, to_bytes};

    /// The node with the test engine.
    type Node = crate::Node<Kv>;

    /// A test configuration for node `node`.
    /// Node `n` of DC 1 (`n` = 0 is in no DC's range).
    pub(crate) fn nid(n: u64) -> NodeId {
        NodeId(1 << GroupId::DC_SHIFT | n)
    }

    /// Node `n` of another DC `dc`.
    fn far(dc: DcId, n: u64) -> NodeId {
        NodeId::in_dc(dc, n).unwrap()
    }

    pub(crate) fn config(node: u64) -> EngineConfig {
        EngineConfig {
            node: nid(node),
            dc: DcId(1),
            data_dir: "data".into(),
            core: None,
            client_addr: "127.0.0.1:1".into(),
            peer_addr: format!("127.0.0.1:{}", 7000 + node),
            control_addr: "127.0.0.1:2".into(),
            sync_on_commit: true,
            periodic_sync_ms: 10,
            voters: Default::default(),
            boot_id: 1,
            memory_mib: 1024,
            read_only: false,
            tune: Tune::default(),
            load: None,
        }
    }

    fn run(n: &mut Node, input: Input) -> Vec<Output> {
        let mut out = Vec::new();
        n.handle(Mono(1_000_000), 1_000, input, &mut out);
        out
    }

    fn client(n: &mut Node, conn: u64) {
        run(n, Input::Accepted { conn: ConnId(conn), listener: Listener::Client });
    }

    fn request(n: &mut Node, conn: u64, id: u64, request: Request) -> Vec<Output> {
        let mut data = Vec::new();
        frame_into(&to_bytes(&ClientFrame::Request { id, request }), &mut data);
        run(n, Input::Received { conn: ConnId(conn), data })
    }

    /// Client replies found in `out`.
    pub(crate) fn replies(out: &[Output]) -> Vec<(u64, Reply)> {
        let mut r = Vec::new();
        for o in out {
            if let Output::Send { data, .. } = o {
                let mut fr = plinth_wire::FrameReader::new(1 << 24);
                fr.push(data);
                while let Ok(Some(f)) = fr.next_frame() {
                    match from_bytes::<ClientFrame>(&f) {
                        Ok(ClientFrame::Reply { id, reply }) => r.push((id, reply)),
                        Ok(ClientFrame::ReplyBatch { items }) => r.extend(items),
                        _ => {}
                    }
                }
            }
        }
        r
    }

    /// A read of `key`.
    fn get(key: Key) -> Request {
        KvRequest::Get { key }
    }

    fn sink() -> Sink {
        Sink::new(Mono(0), 0, 1_000_000)
    }

    #[test]
    fn slice_wakes_rotate_even_if_the_first_group_waits_again() {
        let mut n = Node::new(config(1), 1);
        let (a, b, c) = (GroupId(1), GroupId(2), GroupId(3));
        n.waiting_slices.extend([c, a, b, b]);
        assert_eq!(n.slice_turn(), Some(a));
        n.waiting_slices.insert(a);
        assert_eq!(n.slice_turn(), Some(b));
        assert_eq!(n.slice_turn(), Some(c));
        assert_eq!(n.slice_turn(), Some(a));
        assert_eq!(n.slice_turn(), None);
    }

    #[test]
    fn incoming_replication_does_not_read_the_voter_directory() {
        use raft::eraftpb::MessageType::*;
        let mut n = Node::new(config(1), 1);
        let mut s = sink();
        let id = GroupId(1);
        let log = n.log.clone();
        let (env, groups) = n.env();
        groups.insert(id, Group::restart(id, &env, 1, log, &s));
        n.routing.set_members(id, vec![nid(1), nid(2), nid(3)]);
        for (kind, expected) in [
            (MsgRequestPreVote, 1), (MsgRequestVote, 1),
            (MsgAppend, 0), (MsgAppendResponse, 0), (MsgHeartbeat, 0), (MsgHeartbeatResponse, 0),
        ] {
            let mut m = RaftMessage { from: 2, to: 1, term: 1, index: 2, ..Default::default() };
            m.set_msg_type(kind);
            n.routing.member_reads.set(0);
            n.raft_in(nid(2), id, &m.encode_to_vec(), &mut s);
            assert_eq!(n.routing.member_reads.get(), expected, "membership reads for {kind:?}");
        }
    }

    #[test]
    fn node_id_zero_exits_at_start() {
        let mut n = Node::new(config(0), 1);
        run(&mut n, Input::Start);
        assert!(n.should_exit());
    }

    #[test]
    fn a_budget_under_1_gib_exits_at_start() {
        let mut small = config(1);
        small.memory_mib = MEMORY_MIB_MIN - 1;
        let why = config_error(&small).expect("refused");
        assert!(why.contains("memory_mib = 1023") && why.contains("1024"), "{why}");
        let mut n = Node::new(small, 1);
        run(&mut n, Input::Start);
        assert!(n.should_exit());
        let mut floor = config(1);
        floor.memory_mib = MEMORY_MIB_MIN;
        assert_eq!(config_error(&floor), None, "the floor itself starts");
    }

    /// One append carries up to `batch_close_bytes` of entries, and a
    /// follower closes the link at a frame above `PEER_FRAME_MAX`.
    #[test]
    fn a_batch_size_no_peer_frame_holds_exits_at_start() {
        let with = |batch_close_bytes| EngineConfig { tune: Tune { batch_close_bytes, ..Tune::default() }, ..config(1) };
        let why = config_error(&with(PEER_FRAME_MAX)).expect("refused");
        assert!(why.contains("batch_close_bytes = 8388608"), "{why}");
        assert!(config_error(&with(BATCH_CLOSE_MAX + 1)).is_some());
        assert_eq!(config_error(&with(BATCH_CLOSE_MAX)), None);
    }

    /// No group would take any of the group settings with a zero among them.
    #[test]
    fn a_group_setting_of_zero_exits_at_start() {
        let base = || config(1).tune;
        assert_eq!(config_error(&config(1)), None);
        for (name, tune) in [
            ("dedup_window_ms", Tune { dedup_window_ms: 0, ..base() }),
            ("outbox_ram_cap", Tune { outbox_ram_cap: 0, ..base() }),
            ("outbox_disk_cap_per_dst", Tune { outbox_disk_cap_per_dst: 0, ..base() }),
            ("slice_step_bytes", Tune { slice_step_bytes: 0, ..base() }),
        ] {
            let zero = EngineConfig { tune, ..config(1) };
            let why = config_error(&zero).unwrap_or_else(|| panic!("{name} = 0 starts"));
            assert!(why.contains(&format!("{name} = 0")), "{why}");
            let mut n = Node::new(zero, 1);
            run(&mut n, Input::Start);
            assert!(n.should_exit());
        }
    }

    #[test]
    fn admission_interval_zero_with_target_nonzero_exits_at_start() {
        let base = || config(1).tune;
        let bad = EngineConfig { tune: Tune { admission_target_ms: 10, admission_interval_ms: 0, ..base() }, ..config(1) };
        let why = config_error(&bad).expect("admission_interval_ms = 0 with admission_target_ms > 0 must be refused");
        assert!(why.contains("admission_interval_ms = 0"), "{why}");
        let mut n = Node::new(bad, 1);
        run(&mut n, Input::Start);
        assert!(n.should_exit());
        let off = EngineConfig { tune: Tune { admission_target_ms: 0, admission_interval_ms: 0, ..base() }, ..config(1) };
        assert_eq!(config_error(&off), None, "zero interval is allowed when write gate is disabled");
    }

    #[test]
    fn periodic_memory_accounting_includes_peer_pending_queues() {
        let mut n = Node::new(EngineConfig { memory_mib: 1, ..config(1) }, 1);
        let mut s = sink();
        n.peers.set_addr(nid(2), "127.0.0.1:7102".into(), &mut s);
        let big = PeerMsg::Hello { node: nid(1), addr: "x".repeat(1 << 20) };
        assert!(n.peers.send(nid(2), &big, &mut s));
        assert!(n.peers.pending_bytes() >= 1 << 20);
        s.now = n.next_status;
        n.periodic(&mut s);
        assert_eq!(n.memory, MemoryLevel::Refuse, "pending peer queues must count toward memory pressure");
    }

    #[test]
    fn one_voter_with_periodic_sync_exits_at_start() {
        let mut lone = config(1);
        lone.voters = Voters::ONE;
        assert_eq!(config_error(&lone), None, "syncing on commit it starts");
        lone.sync_on_commit = false;
        let why = config_error(&lone).expect("refused");
        assert!(why.contains("voters = 1 needs sync_on_commit = true"), "{why}");
        let mut n = Node::new(lone, 1);
        run(&mut n, Input::Start);
        assert!(n.should_exit());
        let mut three = config(1);
        three.sync_on_commit = false;
        assert_eq!(config_error(&three), None, "3 voters may sync periodically");
    }

    #[test]
    fn dc_id_zero_exits_at_start() {
        let mut bad = config(1);
        bad.dc = DcId(0);
        let why = config_error(&bad).expect("refused");
        assert!(why.contains("DC id 0 is out of range"), "{why}");
        for dc in [DcId(256), DcId::MAX] {
            let mut ok = config(1);
            ok.dc = dc;
            assert!(config_error(&ok).unwrap().contains("not in DC"), "node 1 of DC 1 is not of {dc:?}");
            ok.node = NodeId::in_dc(dc, 1).unwrap();
            assert_eq!(config_error(&ok), None, "{dc:?}");
        }
    }

    #[test]
    fn start_lists_log_dir_and_arms_tick() {
        let mut n = Node::new(config(1), 1);
        let out = run(&mut n, Input::Start);
        assert!(out.iter().any(|o| matches!(o, Output::List { path, .. } if path == "log")));
        assert!(out.iter().any(|o| matches!(o, Output::SetTimer { .. })));
        assert!(!n.should_exit());
    }

    #[test]
    fn no_merge_budget_without_a_helper() {
        let mut n = Node::new(config(1), 1);
        run(&mut n, Input::Start);
        n.next_status = Mono(0);
        n.periodic(&mut sink());
        assert!(n.next_status > Mono(0));
        assert_eq!(n.merge_room, 0);
    }

    #[test]
    fn requests_before_map_are_not_ready() {
        let mut n = Node::new(config(1), 1);
        run(&mut n, Input::Start);
        client(&mut n, 5);
        let out = request(&mut n, 5, 9, get(key(1)));
        assert_eq!(replies(&out), vec![(9, KvReply::Err(CoreError::NotReady))]);
    }

    #[test]
    fn map_changes_update_routing() {
        // The helper sends only changed entries after the whole map.
        let mut n = Node::new(config(1), 1);
        run(&mut n, Input::Start);
        let key = key(1);
        let change = vec![(key.vshard(), GroupId(8), MapEpoch(5))];
        // Before this DC's whole map: refused, still no map.
        n.control(ToEngine::MapChanges { dc: DcId(1), epoch: MapEpoch(5), entries: change.clone() }, &mut sink());
        client(&mut n, 5);
        let out = request(&mut n, 5, 1, get(key));
        assert_eq!(replies(&out), vec![(1, KvReply::Err(CoreError::NotReady))]);
        n.control(ToEngine::Map { dc: DcId(1), epoch: MapEpoch(4), entries: vec![(key.vshard(), GroupId(9), MapEpoch(4))] }, &mut sink());
        n.control(ToEngine::MapChanges { dc: DcId(1), epoch: MapEpoch(5), entries: change }, &mut sink());
        let out = request(&mut n, 5, 2, get(key));
        assert_eq!(replies(&out), vec![(2, KvReply::Err(CoreError::Moved { epoch: MapEpoch(5) }))]);
    }

    #[test]
    fn requests_for_foreign_groups_are_moved() {
        let mut n = Node::new(config(1), 1);
        run(&mut n, Input::Start);
        let key = key(1);
        let entries = vec![(key.vshard(), GroupId(9), MapEpoch(4))];
        n.control(ToEngine::Map { dc: DcId(1), epoch: MapEpoch(4), entries }, &mut sink());
        client(&mut n, 5);
        let out = request(&mut n, 5, 1, get(key));
        assert_eq!(replies(&out), vec![(1, KvReply::Err(CoreError::Moved { epoch: MapEpoch(4) }))]);
        let out = request(&mut n, 5, 2, KvRequest::Core(CoreRequest::ReadLog { group: GroupId(3), after: Default::default(), max_bytes: 10 }));
        assert_eq!(replies(&out), vec![(2, KvReply::Err(CoreError::Moved { epoch: MapEpoch(4) }))]);
    }

    /// A request is routed by its engine's key (the first of several):
    /// a group that is not here answers `Moved`.
    #[test]
    fn a_transfer_is_routed_by_its_debited_key() {
        let mut n = Node::new(config(1), 1);
        run(&mut n, Input::Start);
        let from = key(8);
        let mut s = sink();
        n.control(ToEngine::Map { dc: DcId(1), epoch: MapEpoch(1), entries: vec![(from.vshard(), GroupId(9), MapEpoch(1))] }, &mut s);
        client(&mut n, 5);
        let to = plinth_core::KeyAt { key: key(9), dc: DcId(1) };
        let out = request(&mut n, 5, 1, KvRequest::Transfer { from, to, amount: 1 });
        // Group 9 is not here.
        assert_eq!(replies(&out), vec![(1, KvReply::Err(CoreError::Moved { epoch: MapEpoch(1) }))]);
    }

    #[test]
    fn malformed_client_frame_closes_connection() {
        let mut n = Node::new(config(1), 1);
        client(&mut n, 5);
        let mut data = Vec::new();
        frame_into(b"\x01\xff\xff", &mut data);
        let out = run(&mut n, Input::Received { conn: ConnId(5), data });
        assert!(out.contains(&Output::Close { conn: ConnId(5) }));
    }

    #[test]
    fn stats_end_with_the_ram_line() {
        let mut n = Node::new(config(1), 1);
        client(&mut n, 5);
        // Half a frame waits in the connection's partial buffer.
        run(&mut n, Input::Received { conn: ConnId(5), data: vec![100, 0, 0, 0, 1, 2] });
        let lines = n.take_stats();
        let ram = lines.last().expect("lines");
        assert!(ram.starts_with("ram: node parts "), "{}", ram);
        assert!(ram.contains("; conn partial frames "), "{}", ram);
        assert!(n.ram_report().line().contains("reused call vectors"));
        assert!(n.conns.partial_bytes() >= 6);
    }

    /// A feed answer's `frame_room` holds its whole reply frame, so its
    /// send buffer (`Sink::send_room_with`) never regrows: two groups'
    /// chunks of large records, a redirect and a rewind.
    #[test]
    fn a_feed_answers_frame_fits_the_room_it_asks_for() {
        use plinth_core::feed::{FeedBytes, FeedChunk, FeedMark, FeedPos, FeedRecords, FeedRewound};
        let pos = |g: u64, offset: u64| FeedPos { group: GroupId(g), seg: LogIndex(u64::MAX), offset, last: FeedMark { index: LogIndex(u64::MAX), term: u64::MAX } };
        let bytes = FeedBytes::new(vec![7; 370_000]);
        let mut records = FeedRecords::new();
        records.push(&bytes, 0..300_000, pos(4, 300_000));
        records.push(&bytes, 300_000..370_000, pos(4, 370_000));
        let mut other = FeedRecords::new();
        other.push(&bytes, 0..10, pos(5, 10));
        let chunks = vec![
            FeedChunk { group: GroupId(4), records, next: pos(4, 370_000), at_end: false },
            FeedChunk { group: GroupId(5), records: other, next: pos(5, 10), at_end: true },
        ];
        let reply = feed::FeedReply::Feed {
            chunks,
            not_leader: vec![(GroupId(6), Some(NodeId(u64::MAX)))],
            rewound: vec![FeedRewound { group: GroupId(7), to: pos(7, u64::MAX) }],
        };
        let room = reply.frame_room();
        let feed::FeedReply::Feed { chunks, not_leader, rewound } = reply else { unreachable!() };
        let mut out = Vec::new();
        push_replies(&mut vec![(u64::MAX, answer_reply::<Kv>(Ok(CoreAnswer::Feed { chunks, not_leader, rewound })))], CLIENT_FRAME_MAX, &mut out);
        assert!(out.len() > 370_000 && out.len() <= room, "frame {} bytes, room {room}", out.len());
        assert!(room - out.len() < 1_024, "room {room} far above the frame's {} bytes", out.len());
    }

    #[test]
    fn frames_split_across_receives_are_joined() {
        let mut n = Node::new(config(1), 1);
        run(&mut n, Input::Start);
        client(&mut n, 5);
        let mut data = Vec::new();
        for id in 1..=3 {
            frame_into(&to_bytes(&ClientFrame::Request { id, request: get(key(1)) }), &mut data);
        }
        // One and a half frames, then a few bytes, then the rest.
        let one = data.len() / 3;
        let cuts = [one + one / 2, one + one / 2 + 3, data.len()];
        let mut got = Vec::new();
        let mut from = 0;
        for to in cuts {
            let out = run(&mut n, Input::Received { conn: ConnId(5), data: data[from..to].to_vec() });
            assert!(!out.contains(&Output::Close { conn: ConnId(5) }));
            got.extend(replies(&out).into_iter().map(|(id, _)| id));
            from = to;
        }
        assert_eq!(got, vec![1, 2, 3]);
    }

    #[test]
    fn oversized_client_frame_closes_connection() {
        let mut n = Node::new(config(1), 1);
        client(&mut n, 5);
        let data = (u32::MAX).to_le_bytes().to_vec();
        let out = run(&mut n, Input::Received { conn: ConnId(5), data });
        assert!(out.contains(&Output::Close { conn: ConnId(5) }));
    }

    /// Every client frame in `data`, decoded.
    /// The frames in `data`, undecoded.
    fn raw_frames(data: &[u8]) -> Vec<Vec<u8>> {
        let mut fr = plinth_wire::FrameReader::new(1 << 24);
        fr.push(data);
        let mut frames = Vec::new();
        while let Ok(Some(f)) = fr.next_frame() {
            frames.push(f.to_vec());
        }
        frames
    }

    fn client_frames(data: &[u8]) -> Vec<ClientFrame> {
        let mut fr = plinth_wire::FrameReader::new(1 << 24);
        fr.push(data);
        let mut frames = Vec::new();
        while let Ok(Some(f)) = fr.next_frame() {
            frames.extend(from_bytes::<ClientFrame>(&f).ok());
        }
        frames
    }

    #[test]
    fn batch_request_gets_per_item_replies_in_one_frame() {
        let mut n = Node::new(config(1), 1);
        run(&mut n, Input::Start);
        client(&mut n, 5);
        let items: Vec<(u64, Request)> = (1..=3).map(|id| (id, get(key(id)))).collect();
        let mut data = Vec::new();
        frame_into(&to_bytes(&ClientFrame::RequestBatch { items }), &mut data);
        let out = run(&mut n, Input::Received { conn: ConnId(5), data });
        let sends: Vec<&Vec<u8>> = out.iter().filter_map(|o| if let Output::Send { conn: ConnId(5), data } = o { Some(data) } else { None }).collect();
        assert_eq!(sends.len(), 1, "one send per connection and call");
        let frames = client_frames(sends[0]);
        let expected: Vec<(u64, Reply)> = (1..=3).map(|id| (id, KvReply::Err(CoreError::NotReady))).collect();
        assert_eq!(frames, vec![ClientFrame::ReplyBatch { items: expected }]);
        assert_eq!(n.conns.get(ConnId(5)).map(|c| c.inflight), Some(0), "every item answered");
    }

    #[test]
    fn batch_over_the_item_cap_closes_connection() {
        let mut n = Node::new(config(1), 1);
        run(&mut n, Input::Start);
        client(&mut n, 5);
        // Encoding does not check the cap; decoding (and the node) refuse it.
        let items: Vec<(u64, Request)> = (0..=CLIENT_BATCH_MAX_ITEMS as u64).map(|id| (id, get(key(1)))).collect();
        let mut data = Vec::new();
        frame_into(&to_bytes(&ClientFrame::RequestBatch { items }), &mut data);
        let out = run(&mut n, Input::Received { conn: ConnId(5), data });
        assert!(out.contains(&Output::Close { conn: ConnId(5) }));
        assert!(replies(&out).is_empty());
    }

    #[test]
    fn reply_frames_respect_item_and_byte_caps() {
        let item = |id: u64| (id, KvReply::Err(CoreError::NotReady));
        // One reply: a plain `Reply` frame.
        assert_eq!(client_frames(&reply_frames(vec![item(7)], CLIENT_FRAME_MAX)), vec![ClientFrame::Reply { id: 7, reply: KvReply::Err(CoreError::NotReady) }]);
        // Item cap.
        let many: Vec<(u64, Reply)> = (0..2_500).map(item).collect();
        let sizes: Vec<usize> = client_frames(&reply_frames(many, CLIENT_FRAME_MAX))
            .into_iter()
            .map(|f| if let ClientFrame::ReplyBatch { items } = f { items.len() } else { 0 })
            .collect();
        assert_eq!(sizes, vec![CLIENT_BATCH_MAX_ITEMS, CLIENT_BATCH_MAX_ITEMS, 2_500 - 2 * CLIENT_BATCH_MAX_ITEMS]);
        // Byte cap: four items that fit only two per frame.
        let two = to_bytes(&ClientFrame::ReplyBatch { items: vec![item(1), item(2)] }).len();
        let frames = client_frames(&reply_frames((1..=4).map(item).collect(), two));
        let sizes: Vec<usize> = frames.iter().map(|f| if let ClientFrame::ReplyBatch { items } = f { items.len() } else { 0 }).collect();
        assert_eq!(sizes, vec![2, 2]);
    }

    #[test]
    fn load_starts_only_with_a_complete_map() {
        let mut cfg = config(1);
        cfg.load = Some(plinth_core::config::LoadConfig { keys: 100, ..Default::default() });
        let mut n = Node::new(cfg, 1);
        run(&mut n, Input::Start);
        let started = |n: &Node| n.load.as_ref().is_some_and(|l| l.started());
        n.control(ToEngine::Map { dc: DcId(1), epoch: MapEpoch(1), entries: vec![(VShardId(0), GroupId(9), MapEpoch(1))] }, &mut sink());
        n.periodic(&mut sink());
        assert!(!started(&n), "map covers one vshard");
        let all = (0..plinth_core::VSHARDS).map(|v| (VShardId(v as u16), GroupId(9), MapEpoch(2))).collect();
        n.control(ToEngine::Map { dc: DcId(1), epoch: MapEpoch(2), entries: all }, &mut sink());
        n.periodic(&mut sink());
        assert!(started(&n), "complete map, no group led here");
        // Leading nothing, it sends nothing.
        assert!(n.load.as_mut().is_some_and(|l| l.next_requests(Mono(1_000_000_000)).is_empty()));
    }

    /// Load requests that are all refused at once (no map yet) must not
    /// loop inside one `handle`: it returns, with one wake timer at most,
    /// and the generator is free to send again on the next turn.
    #[test]
    fn load_refused_at_once_returns_with_one_wake() {
        let mut cfg = config(1);
        cfg.load = Some(plinth_core::config::LoadConfig {
            concurrency: 64,
            start_delay_secs: 0,
            warmup_secs: 0,
            duration_secs: 10,
            keys: 100,
            ..Default::default()
        });
        let mut n = Node::new(cfg, 1);
        run(&mut n, Input::Start);
        let led: Vec<VShardId> = (1..=100).map(|id| key(id).vshard()).collect();
        if let Some(l) = n.load.as_mut() {
            assert_eq!(l.tick(Mono(1_000_000), true, &led).len(), 1, "start line");
        }
        let wakes = |out: &[Output]| out.iter().filter(|o| matches!(o, Output::SetTimer { at: Mono(1_000_000), .. })).count();
        let out = run(&mut n, Input::Timer { token: Token { tag: tag::TIMER, group: 0, seq: 999_999 } });
        assert_eq!(wakes(&out), 1, "{:?}", out);
        assert!(n.load.as_ref().is_some_and(|l| l.wants_more(Mono(1_000_000))), "every request came back at once");
        // A wake is already armed: the next turn does not add another.
        let out = run(&mut n, Input::Timer { token: Token { tag: tag::TIMER, group: 0, seq: 999_998 } });
        assert_eq!(wakes(&out), 0, "{:?}", out);
    }

    /// A load request refused with `RetryLater` arms no immediate wake for
    /// the generator (that spun at 100 % CPU): one timer at the end of the
    /// hint, armed once, after which the generator sends again.
    #[test]
    fn load_refused_with_a_hint_waits_for_it() {
        let mut cfg = config(1);
        cfg.load = Some(plinth_core::config::LoadConfig {
            concurrency: 4,
            start_delay_secs: 0,
            warmup_secs: 0,
            duration_secs: 10,
            keys: 100,
            ..Default::default()
        });
        let mut n = Node::new(cfg, 1);
        run(&mut n, Input::Start);
        let now = Mono(1_000_000);
        let led: Vec<VShardId> = (1..=100).map(|id| key(id).vshard()).collect();
        let retry = now.plus_ms(30);
        if let Some(l) = n.load.as_mut() {
            assert_eq!(l.tick(now, true, &led).len(), 1, "start line");
            let sent = l.next_requests(now);
            assert_eq!(sent.len(), 4);
            l.on_reply(sent[0].0, &KvReply::Err(CoreError::RetryLater { ms: 30 }), now);
        }
        let timers = |out: &[Output], at: Mono| out.iter().filter(|o| matches!(o, Output::SetTimer { at: t, .. } if *t == at)).count();
        let out = run(&mut n, Input::Timer { token: Token { tag: tag::TIMER, group: 0, seq: 999_999 } });
        assert_eq!(timers(&out, retry), 1, "{:?}", out);
        assert!(n.load.as_ref().is_some_and(|l| !l.wants_more(now)), "a refused slot is held for the hint");
        // Armed once.
        let out = run(&mut n, Input::Timer { token: Token { tag: tag::TIMER, group: 0, seq: 999_998 } });
        assert_eq!(timers(&out, retry), 0, "{:?}", out);
        // The timer fires at the end of the hint: the generator sends again.
        let seq = n.load_seq.expect("armed");
        let mut out = Vec::new();
        n.handle(retry, 1_000, Input::Timer { token: Token { tag: tag::TIMER, group: 0, seq } }, &mut out);
        assert_eq!(n.load_seq, None);
        assert!(n.load.as_ref().is_some_and(|l| l.retry_at(retry).is_none()));
    }

    #[test]
    fn too_many_inflight_requests_are_refused() {
        let mut n = Node::new(config(1), 1);
        run(&mut n, Input::Start);
        client(&mut n, 5);
        if let Some(c) = n.conns.get_mut(ConnId(5)) {
            c.inflight = CLIENT_INFLIGHT_MAX;
        }
        let out = request(&mut n, 5, 1, get(key(1)));
        assert!(matches!(replies(&out)[..], [(1, KvReply::Err(CoreError::RetryLater { .. }))]));
    }

    #[test]
    fn peer_frames_need_hello_first() {
        let mut n = Node::new(config(1), 1);
        run(&mut n, Input::Accepted { conn: ConnId(7), listener: Listener::Peer });
        let mut data = Vec::new();
        frame_into(&to_bytes(&PeerMsg::Raft { group: GroupId(1), msg: vec![] }), &mut data);
        let out = run(&mut n, Input::Received { conn: ConnId(7), data });
        assert!(out.contains(&Output::Close { conn: ConnId(7) }));
    }

    /// A `Located` is learned for the whole process. One naming no vshard
    /// (a door without a map yet) leaves the `Locate` in flight: the next
    /// waits its backoff instead of going at the next batch. One naming
    /// owners lets the next go at once.
    #[test]
    fn an_empty_located_keeps_the_locate_in_flight() {
        use crate::learned::LocateNow;
        use plinth_core::peer::Owner;
        let mut n = Node::new(config(1), 1);
        let mut s = sink();
        let dc = DcId(7);
        n.control(ToEngine::Dc { dc, doors: vec![(far(dc, 71), "far:71".into())] }, &mut s);
        let asker = GroupId::in_dc(DcId(1), 1).unwrap();
        assert_eq!(n.routing.learned.locate(dc, Mono(0)), LocateNow::Ask { door: far(dc, 71), rediscover: false });
        n.peer_msg(far(dc, 71), PeerMsg::Located { asker, dc, owners: Vec::new(), restores: Vec::new() }, &mut s);
        assert_eq!(n.routing.learned.locate(dc, Mono(1)), LocateNow::Wait, "still in flight");
        let owner = Owner { vshard: VShardId(3), group: GroupId::in_dc(dc, 2).unwrap(), epoch: MapEpoch(1) };
        n.peer_msg(far(dc, 71), PeerMsg::Located { asker, dc, owners: vec![owner], restores: Vec::new() }, &mut s);
        assert_eq!(n.routing.dest_group(dc, VShardId(3)), Some(owner.group), "learned with no group of the asker here");
        assert_eq!(n.routing.learned.locate(dc, Mono(2)), LocateNow::Ask { door: far(dc, 71), rediscover: false }, "answered");
    }

    /// One process talking to 10, 1,000 and 10,000 other DCs on a 1 GiB
    /// budget (docs/SCALE.md, "Memory"): per DC four front doors, 16
    /// vshard owners, 4 group leaders and a frame queued to each door while
    /// its link is down. The tables stay within their caps and everything
    /// held of other DCs (tables, links and their queues, as the RAM
    /// report counts them) within 2 % of the budget.
    #[test]
    fn memory_held_of_other_dcs_stays_within_two_percent_of_the_budget() {
        use plinth_core::peer::Owner;
        let budget = 1usize << 30;
        let caps = learned::Caps::of(1024);
        for dcs in [10u64, 1_000, 10_000] {
            let mut n = Node::new(EngineConfig { memory_mib: 1024, ..config(1) }, 1);
            let mut s = sink();
            let ask = PeerMsg::Locate { asker: GroupId::in_dc(DcId(1), 1).unwrap(), vshards: (0..16).map(VShardId).collect() };
            for d in 2..dcs + 2 {
                let dc = DcId(u16::try_from(d).unwrap());
                let doors: Vec<(NodeId, String)> = (0..4).map(|i| (NodeId::in_dc(dc, i + 1).unwrap(), format!("10.{}.{}.{i}:7000", d >> 8, d & 255))).collect();
                n.control(ToEngine::Dc { dc, doors: doors.clone() }, &mut s);
                let owners: Vec<Owner> = (0..16).map(|v| Owner { vshard: VShardId(v), group: GroupId::in_dc(dc, 1 + u64::from(v) / 4).unwrap(), epoch: MapEpoch(1) }).collect();
                n.routing.learned.learn(dc, &owners);
                for g in 1..=4 {
                    n.routing.learned.set_leader(GroupId::in_dc(dc, g).unwrap(), doors[0].0);
                }
                // Through the node, which links a door when a frame goes to it.
                s.peer.extend(doors.iter().map(|(node, _)| (*node, ask.clone())));
                n.flush(&mut s);
                s.out.clear();
            }
            let (owners, leaders, held_dcs, links, bytes) = n.debug_learned();
            assert!(owners <= caps.owners && leaders <= caps.leaders && held_dcs <= caps.dcs && links <= caps.dcs * learned::DOORS_KEPT, "{dcs} DCs: {owners} {leaders} {held_dcs} {links}");
            assert!(bytes * 50 <= budget, "{dcs} DCs: {bytes} bytes held of other DCs");
            assert!(n.peers.pending_bytes() <= caps.link_queue_bytes, "{dcs} DCs: queues {}", n.peers.pending_bytes());
            if dcs == 10 {
                assert_eq!((owners, leaders, held_dcs, links), (160, 40, 10, 40), "nothing dropped under the caps");
            }
        }
    }

    /// A front door (docs/SCALE.md): `Locate` is answered from this DC's
    /// own map; a forwarded frame for a group not led here goes on in
    /// memory to the leader this node knows, with one more hop; with no
    /// leader known, back to itself or past `FORWARD_HOPS_MAX`, the origin
    /// hears `NotHere` (a drain question is dropped). Another DC's front
    /// doors are kept with their addresses.
    #[test]
    fn a_front_door_locates_from_its_map_and_forwards_in_memory() {
        use plinth_core::peer::Owner;
        let (g8, g9) = (GroupId::in_dc(DcId(1), 8).unwrap(), GroupId::in_dc(DcId(1), 9).unwrap());
        let (g77, g78) = (GroupId::in_dc(DcId(7), 77).unwrap(), GroupId::in_dc(DcId(7), 78).unwrap());
        let mut n = Node::new(config(1), 1);
        let mut s = sink();
        n.control(ToEngine::Map { dc: DcId(1), epoch: MapEpoch(3), entries: vec![(VShardId(4), g8, MapEpoch(2))] }, &mut s);
        n.control(ToEngine::Members { dc: DcId(1), group: g8, voters: vec![nid(5)] }, &mut s);
        s.peer.clear();
        n.peer_msg(far(DcId(7), 70), PeerMsg::Locate { asker: g77, vshards: vec![VShardId(4), VShardId(5)] }, &mut s);
        let owner = Owner { vshard: VShardId(4), group: g8, epoch: MapEpoch(2) };
        assert_eq!(s.peer, vec![(far(DcId(7), 70), PeerMsg::Located { asker: g77, dc: DcId(1), owners: vec![owner], restores: Vec::new() })], "vshard 5 has no owner");
        let stream = StreamKey { src_dc: DcId(7), src_group: g77, dst_dc: DcId(1), dst_group: g8 };
        let frame = || Box::new(PeerMsg::Deliveries { stream, acked: StreamSeq(0), epoch: 0, bases: Vec::new(), entries: Vec::new(), skipped: Vec::new(), restores: Vec::new() });
        let fwd = |hops| PeerMsg::Forward { origin: far(DcId(7), 70), addr: "far:70".into(), hops, frame: frame() };
        s.peer.clear();
        n.peer_msg(far(DcId(7), 70), fwd(0), &mut s);
        assert_eq!(s.peer, vec![(nid(5), fwd(1))]);
        assert!(n.peers.has_addr(far(DcId(7), 70)), "the origin is answered at its address");
        for (from, hops) in [(far(DcId(7), 60), FORWARD_HOPS_MAX), (nid(5), 1)] {
            s.peer.clear();
            n.peer_msg(from, fwd(hops), &mut s);
            assert_eq!(s.peer, vec![(far(DcId(7), 70), PeerMsg::NotHere { stream })], "from {from:?} at hop {hops}");
        }
        s.peer.clear();
        n.peer_msg(far(DcId(7), 70), PeerMsg::Forward { origin: far(DcId(7), 70), addr: "far:70".into(), hops: 0, frame: Box::new(PeerMsg::Deliveries { stream: StreamKey { dst_group: g9, ..stream }, acked: StreamSeq(0), epoch: 0, bases: Vec::new(), entries: Vec::new(), skipped: Vec::new(), restores: Vec::new() }) }, &mut s);
        assert_eq!(s.peer, vec![(far(DcId(7), 70), PeerMsg::NotHere { stream: StreamKey { dst_group: g9, ..stream } })], "no leader known");
        // A drain question goes the same way; with no leader known it is
        // dropped (the asker asks again through the next door).
        let ask = |group, hops| PeerMsg::Forward { origin: far(DcId(7), 70), addr: "far:70".into(), hops, frame: Box::new(PeerMsg::DrainQuery { group, unit: MoveUnit::VShard(VShardId(4)), asker: g77, ctx: 1 }) };
        s.peer.clear();
        n.peer_msg(far(DcId(7), 70), ask(g8, 0), &mut s);
        assert_eq!(s.peer, vec![(nid(5), ask(g8, 1))]);
        s.peer.clear();
        n.peer_msg(far(DcId(7), 70), ask(g9, 0), &mut s);
        n.peer_msg(far(DcId(7), 70), ask(g78, 0), &mut s);
        assert_eq!(s.peer, vec![], "no leader known; a group of another DC");
        n.control(ToEngine::Dc { dc: DcId(7), doors: vec![(far(DcId(7), 71), "far:71".into())] }, &mut s);
        assert_eq!(n.routing.learned.door(DcId(7)), Some(far(DcId(7), 71)));
        assert!(!n.peers.has_addr(far(DcId(7), 71)), "a door is linked when a frame goes to it");
        s.peer.push((far(DcId(7), 71), PeerMsg::Locate { asker: g8, vshards: vec![VShardId(4)] }));
        n.flush(&mut s);
        assert!(n.peers.has_addr(far(DcId(7), 71)));
        // An entry read again with the door moved: its link follows.
        n.control(ToEngine::Dc { dc: DcId(7), doors: vec![(far(DcId(7), 71), "moved:71".into()), (far(DcId(7), 73), "far:73".into())] }, &mut s);
        assert_eq!(n.peers.addr_of(far(DcId(7), 71)), Some("moved:71"));
        assert!(!n.peers.has_addr(far(DcId(7), 73)), "no link made for a door not used");
        // An entry with no door in this DC's range changes nothing.
        n.control(ToEngine::Dc { dc: DcId(9), doors: vec![(far(DcId(7), 72), "far:72".into())] }, &mut s);
        assert_eq!(n.routing.learned.door(DcId(9)), None);
    }

    /// A restarted member hears its group's leader from Raft
    /// (`Routing::set_leader`, as the group's soft state calls it) before
    /// its helper names the group's members, the node itself first among
    /// them. As a front door it passes a forwarded delivery on to that
    /// leader; the leader used to be dropped, the target was the node
    /// itself, and every such frame was answered `NotHere`.
    #[test]
    fn a_front_door_forwards_to_a_leader_heard_before_the_members() {
        let g8 = GroupId::in_dc(DcId(1), 8).unwrap();
        let mut n = Node::new(config(1), 1);
        let mut s = sink();
        n.routing.set_leader(g8, nid(5));
        n.control(ToEngine::Members { dc: DcId(1), group: g8, voters: vec![nid(1), nid(5), nid(6)] }, &mut s);
        let stream = StreamKey { src_dc: DcId(7), src_group: GroupId::in_dc(DcId(7), 77).unwrap(), dst_dc: DcId(1), dst_group: g8 };
        let fwd = |hops| PeerMsg::Forward {
            origin: far(DcId(7), 70),
            addr: "far:70".into(),
            hops,
            frame: Box::new(PeerMsg::Deliveries { stream, acked: StreamSeq(0), epoch: 0, bases: Vec::new(), entries: Vec::new(), skipped: Vec::new(), restores: Vec::new() }),
        };
        s.peer.clear();
        n.peer_msg(far(DcId(7), 70), fwd(0), &mut s);
        assert_eq!(s.peer, vec![(nid(5), fwd(1))], "to the leader Raft named, not NotHere to the origin");
    }

    /// Restores across DCs (docs/SCALE.md, "Restores"). As DC 1's front
    /// door: a `Locate` names the group a restored one was restored as,
    /// with the restore; a delivery from another DC to the restored group
    /// is answered `Restored` (from this DC, `NotHere`), and a question for
    /// it whether a unit is drained, `Located` with the restore. As a node
    /// hearing DC 7: restores it names of its own groups are noted, and the owner
    /// learned for a vshard is followed to its successor; restores naming
    /// groups of another DC than the sender's are ignored.
    #[test]
    fn restores_reach_other_dcs_in_the_frames_that_need_them() {
        use plinth_core::peer::Owner;
        let (g1, g2) = (GroupId::in_dc(DcId(1), 1).unwrap(), GroupId::in_dc(DcId(1), 2).unwrap());
        let (a7, b7) = (GroupId::in_dc(DcId(7), 1).unwrap(), GroupId::in_dc(DcId(7), 2).unwrap());
        let door = far(DcId(7), 70);
        let mut n = Node::new(config(1), 1);
        let mut s = sink();
        n.control(ToEngine::Map { dc: DcId(1), epoch: MapEpoch(3), entries: vec![(VShardId(4), g1, MapEpoch(2))] }, &mut s);
        n.control(ToEngine::Admin(Admin::DropGroup { group: g1, to: g2 }), &mut s);
        s.peer.clear();
        let restored = vec![Restore { from: g1, to: g2 }];
        n.peer_msg(door, PeerMsg::Locate { asker: a7, vshards: vec![VShardId(4)] }, &mut s);
        let owner = Owner { vshard: VShardId(4), group: g2, epoch: MapEpoch(2) };
        assert_eq!(s.peer, vec![(door, PeerMsg::Located { asker: a7, dc: DcId(1), owners: vec![owner], restores: restored.clone() })]);
        s.peer.clear();
        let deliveries = |stream| PeerMsg::Deliveries { stream, acked: StreamSeq(0), epoch: 0, bases: Vec::new(), entries: Vec::new(), skipped: Vec::new(), restores: Vec::new() };
        let from_far = StreamKey { src_dc: DcId(7), src_group: a7, dst_dc: DcId(1), dst_group: g1 };
        let from_here = StreamKey { src_dc: DcId(1), src_group: GroupId::in_dc(DcId(1), 9).unwrap(), ..from_far };
        n.peer_msg(door, deliveries(from_far), &mut s);
        n.peer_msg(nid(2), deliveries(from_here), &mut s);
        let not_restored = StreamKey { dst_group: GroupId::in_dc(DcId(1), 5).unwrap(), ..from_far };
        n.peer_msg(door, deliveries(not_restored), &mut s);
        assert_eq!(
            s.peer,
            vec![
                (door, PeerMsg::Restored { stream: from_far, restores: restored.clone() }),
                (nid(2), PeerMsg::NotHere { stream: from_here }),
                (door, PeerMsg::NotHere { stream: not_restored }),
            ]
        );
        let ask = |group, asker| PeerMsg::DrainQuery { group, unit: MoveUnit::VShard(VShardId(4)), asker, ctx: 1 };
        let forward = |origin, frame| PeerMsg::Forward { origin, addr: String::new(), hops: 0, frame: Box::new(frame) };
        let located = PeerMsg::Located { asker: a7, dc: DcId(1), owners: Vec::new(), restores: restored.clone() };
        s.peer.clear();
        n.peer_msg(door, ask(g1, a7), &mut s);
        n.peer_msg(door, forward(door, ask(g1, a7)), &mut s);
        assert_eq!(s.peer, vec![(door, located.clone()), (door, located)]);
        s.peer.clear();
        n.peer_msg(nid(2), ask(g1, from_here.src_group), &mut s);
        n.peer_msg(door, ask(not_restored.dst_group, a7), &mut s);
        assert_eq!(s.peer, Vec::new(), "this DC knows its restores; no group to name");

        // DC 7 names its restores.
        let wrong_dc = Restore { from: GroupId::in_dc(DcId(8), 1).unwrap(), to: GroupId::in_dc(DcId(8), 2).unwrap() };
        let mine = Restore { from: g1, to: GroupId::in_dc(DcId(1), 3).unwrap() };
        let o7 = Owner { vshard: VShardId(4), group: a7, epoch: MapEpoch(1) };
        n.peer_msg(door, PeerMsg::Located { asker: g2, dc: DcId(7), owners: vec![o7], restores: vec![Restore { from: a7, to: b7 }, wrong_dc, mine] }, &mut s);
        assert!(n.routing.is_restored(a7) && !n.routing.is_restored(wrong_dc.from));
        assert_eq!(n.routing.successor(g1), g2, "this DC's restores come from its helper only");
        assert_eq!(n.routing.dest_group(DcId(7), VShardId(4)), Some(b7), "the learned owner is followed to its successor");
        assert_eq!(n.routing.restores_into(&[b7]), Vec::new(), "another DC's restores are not passed on");
    }

    /// A `Locate` covering more restored groups than the wire frame's
    /// restores cap returns a wire-valid `Located` subset whose restores
    /// cover every returned owner, so subsequent `Locate`s for the
    /// remaining unlearned vshards converge without a `TooLong` disconnect.
    #[test]
    fn located_caps_restores_within_wire_limit_and_converges() {
        const COUNT: usize = 4_200;
        let asker = GroupId::in_dc(DcId(7), 1).unwrap();
        let door = far(DcId(7), 70);
        let mut n = Node::new(config(1), 1);
        let mut s = sink();
        let mut entries = Vec::with_capacity(COUNT);
        for i in 0..COUNT {
            let from = GroupId::in_dc(DcId(1), i as u64 + 1).unwrap();
            let to = GroupId::in_dc(DcId(1), (COUNT + i) as u64 + 1).unwrap();
            entries.push((VShardId(i as u16), from, MapEpoch(1)));
            n.routing.set_restored(from, to);
        }
        n.control(ToEngine::Map { dc: DcId(1), epoch: MapEpoch(1), entries }, &mut s);
        let mut remaining: Vec<VShardId> = (0..COUNT).map(|i| VShardId(i as u16)).collect();
        let mut rounds = 0;
        while !remaining.is_empty() {
            rounds += 1;
            assert!(rounds <= 4, "did not converge in {rounds} rounds, {} left", remaining.len());
            s.peer.clear();
            n.peer_msg(door, PeerMsg::Locate { asker, vshards: remaining.clone() }, &mut s);
            assert_eq!(s.peer.len(), 1);
            let bytes = to_bytes(&s.peer[0].1);
            let decoded: PeerMsg = from_bytes(&bytes).expect("Located must fit wire RESTORES_MAX");
            let PeerMsg::Located { owners, restores, .. } = decoded else { panic!("expected Located, got {decoded:?}") };
            assert!(!owners.is_empty(), "must make forward progress");
            let restored_tos: BTreeSet<GroupId> = restores.iter().map(|r| r.to).collect();
            for o in &owners {
                assert!(restored_tos.contains(&o.group), "owner {:?} missing its restore", o.group);
            }
            let learned: BTreeSet<VShardId> = owners.iter().map(|o| o.vshard).collect();
            remaining.retain(|v| !learned.contains(v));
        }
        assert!(rounds >= 2, "expected multiple rounds for {COUNT} restores");
    }

    /// A peer's `Hello` and deliveries to two streams this node does not
    /// serve, as one byte stream, with the answers they get.
    fn unserved_deliveries() -> (Vec<u8>, Vec<(NodeId, PeerMsg)>) {
        let mut data = Vec::new();
        frame_into(&to_bytes(&PeerMsg::Hello { node: nid(2), addr: String::new() }), &mut data);
        let stream = StreamKey { src_dc: DcId(2), src_group: GroupId(1), dst_dc: DcId(1), dst_group: GroupId(2) };
        let other_dc = StreamKey { dst_dc: DcId(3), ..stream };
        let entry = StreamEntry { seq: StreamSeq(1), key: key(3), item: KvItem::Refund { amount: 1 }, unblocks: false };
        frame_into(&to_bytes(&PeerMsg::Deliveries { stream, acked: StreamSeq(0), epoch: 0, bases: Vec::new(), entries: vec![entry.clone()], skipped: Vec::new(), restores: Vec::new() }), &mut data);
        frame_into(&to_bytes(&PeerMsg::Deliveries { stream: other_dc, acked: StreamSeq(0), epoch: 0, bases: Vec::new(), entries: vec![entry], skipped: Vec::new(), restores: Vec::new() }), &mut data);
        let want = vec![(nid(2), PeerMsg::NotHere { stream }), (nid(2), PeerMsg::NotHere { stream: other_dc })];
        (data, want)
    }

    /// A node with peer connection 7 open, mapping this DC's vshard 2 to a
    /// group it does not have.
    fn node_with_peer(s: &mut Sink) -> Node {
        let mut n = Node::new(config(1), 1);
        run(&mut n, Input::Accepted { conn: ConnId(7), listener: Listener::Peer });
        n.control(ToEngine::Map { dc: DcId(1), epoch: MapEpoch(1), entries: vec![(VShardId(2), GroupId(5), MapEpoch(1))] }, s);
        n
    }

    #[test]
    fn deliveries_for_unserved_vshards_get_not_here() {
        let (data, want) = unserved_deliveries();
        let mut s = sink();
        let mut n = node_with_peer(&mut s);
        n.received(ConnId(7), &data, &mut s);
        assert_eq!(s.peer, want);
    }

    /// A durable report names groups this node does not have: nothing
    /// happens, the link stays up, and a syncfs with no log written since
    /// the last one reports nothing.
    #[test]
    fn a_durable_report_for_groups_not_here_is_ignored() {
        let mut s = sink();
        let mut n = node_with_peer(&mut s);
        let mut data = Vec::new();
        frame_into(&to_bytes(&PeerMsg::Hello { node: nid(2), addr: String::new() }), &mut data);
        let marks = vec![DurableMark { group: GroupId(9), index: 4, term: 1 }];
        frame_into(&to_bytes(&PeerMsg::Durable { marks }), &mut data);
        n.received(ConnId(7), &data, &mut s);
        assert!(!s.out.contains(&Output::Close { conn: ConnId(7) }), "the link stays up");
        assert!(s.peer.is_empty() && n.dirty.is_empty());
        n.syncfs_covers.push(DurableMark { group: GroupId(9), index: 4, term: 1 });
        n.report_durable(&mut s);
        n.report_durable_again(nid(2), &mut s);
        assert!(s.peer.is_empty() && n.syncfs_covers.is_empty());
    }

    /// A restarted peer opens a new incoming link with `Hello` and `Beat`
    /// carrying its new sync mode. Any older incoming connection from that
    /// peer is closed on the new `Hello` so a delayed `Beat` from the earlier
    /// process cannot flip `periodic` back and cause the new process's
    /// `u64::MAX` durable mark to be dropped as stale.
    #[test]
    fn a_new_peer_hello_closes_the_older_connection_so_a_stale_beat_is_ignored() {
        let mut s = sink();
        let mut n = node_with_peer(&mut s);
        run(&mut n, Input::Accepted { conn: ConnId(8), listener: Listener::Peer });
        let beat = |periodic| PeerMsg::Beat { disk: DiskSpace::Ok, slow: false, unfit: false, clock_ms: 1, periodic };

        let mut old_open = Vec::new();
        frame_into(&to_bytes(&PeerMsg::Hello { node: nid(2), addr: String::new() }), &mut old_open);
        frame_into(&to_bytes(&beat(true)), &mut old_open);
        n.received(ConnId(7), &old_open, &mut s);
        assert!(n.periodic.contains(nid(2)));

        let mut new_open = Vec::new();
        frame_into(&to_bytes(&PeerMsg::Hello { node: nid(2), addr: String::new() }), &mut new_open);
        frame_into(&to_bytes(&beat(false)), &mut new_open);
        n.received(ConnId(8), &new_open, &mut s);
        assert!(s.out.contains(&Output::Close { conn: ConnId(7) }), "the superseded link is closed");
        assert!(!n.periodic.contains(nid(2)), "the new process's sync mode took effect");

        // A delayed Beat from the dead process's link arrives after the new Hello.
        let mut stale_beat = Vec::new();
        frame_into(&to_bytes(&beat(true)), &mut stale_beat);
        n.received(ConnId(7), &stale_beat, &mut s);
        assert!(!n.periodic.contains(nid(2)), "stale Beat on the closed old link must not poison periodic");
    }

    #[test]
    fn frames_cut_anywhere_are_each_handled_once() {
        let (data, want) = unserved_deliveries();
        for cut in 0..=data.len() {
            let mut s = sink();
            let mut n = node_with_peer(&mut s);
            n.received(ConnId(7), &data[..cut], &mut s);
            n.received(ConnId(7), &data[cut..], &mut s);
            assert_eq!(s.peer, want, "cut at {cut}");
            let partial = n.conns.take_partial(ConnId(7)).map(|(p, _, _)| p);
            assert_eq!(partial, Some(Vec::new()), "cut at {cut}");
        }
        // Three pieces: the middle one alone does not finish its frame.
        let mut s = sink();
        let mut n = node_with_peer(&mut s);
        for piece in [&data[..10], &data[10..12], &data[12..]] {
            n.received(ConnId(7), piece, &mut s);
        }
        assert_eq!(s.peer, want);
    }

    #[test]
    fn a_frame_over_the_limit_closes_even_when_its_length_arrives_in_pieces() {
        let mut s = sink();
        let mut n = node_with_peer(&mut s);
        let max = n.conns.take_partial(ConnId(7)).map_or(0, |(_, max, _)| max);
        let len = u32::try_from(max + 1).unwrap_or(u32::MAX).to_le_bytes();
        n.received(ConnId(7), &len[..2], &mut s);
        assert!(!s.out.contains(&Output::Close { conn: ConnId(7) }));
        n.received(ConnId(7), &len[2..], &mut s);
        assert!(s.out.contains(&Output::Close { conn: ConnId(7) }));
    }

    #[test]
    fn loopback_peer_traffic_is_handled_in_process() {
        let mut n = Node::new(config(1), 1);
        let stream = StreamKey { src_dc: DcId(1), src_group: GroupId(1), dst_dc: DcId(1), dst_group: GroupId(2) };
        let mut s = sink();
        s.peer.push((nid(1), PeerMsg::Resume { stream, applied: StreamSeq(0), epoch: 0 }));
        n.flush(&mut s);
        assert_eq!(n.loopback.len(), 1);
        n.settle(&mut s);
        assert!(n.loopback.is_empty());
    }

    /// The messages to the helper sent on `conn`.
    fn frames(out: &[Output], conn: ConnId) -> Vec<FromEngine> {
        let mut v = Vec::new();
        for o in out {
            if let Output::Send { conn: c, data } = o {
                if *c != conn {
                    continue;
                }
                let mut fr = plinth_wire::FrameReader::new(1 << 24);
                fr.push(data);
                while let Ok(Some(f)) = fr.next_frame() {
                    if let Ok(m) = from_bytes::<FromEngine>(&f) {
                        v.push(m);
                    }
                }
            }
        }
        v
    }

    #[test]
    fn helper_reconnect_resends_uploads_fetches_and_answers() {
        let mut n = Node::new(config(1), 1);
        let mut s = sink();
        s.helper.push(FromEngine::Status(vec![]));
        s.helper.push(FromEngine::Fetch { request: 1, group: GroupId(1), object: Uploaded::Warm { index: LogIndex(1) }, key: None });
        let up = FromEngine::Upload { group: GroupId(1), object: Uploaded::Warm { index: LogIndex(4) }, path: "w".into(), sum: Some((1, 1)) };
        s.helper.push(up.clone());
        s.admin_done(Admin::JoinGroup { group: GroupId(1) }, Ok(()));
        n.flush(&mut s);
        assert_eq!(n.helper_pending.len(), 1, "only the admin answer is queued");
        let out = run(&mut n, Input::Accepted { conn: ConnId(3), listener: Listener::Control });
        let got = frames(&out, ConnId(3));
        assert_eq!(got.len(), 4, "hello, upload, fetch, admin answer: {:?}", got);
        assert!(matches!(got[0], FromEngine::Hello { .. }));
        assert!(got[2..].contains(&up) && matches!(got[1], FromEngine::Fetch { request: 1, .. }), "{got:?}");
        assert!(n.helper_pending.is_empty());
        // Verified: not announced again on the next reconnect.
        let mut s = sink();
        n.control(ToEngine::Verified { group: GroupId(1), object: Uploaded::Warm { index: LogIndex(4) }, dc: DcId(1) }, &mut s);
        n.control(ToEngine::Fetched { request: 1, result: Err("gone".into()), covers: None }, &mut s);
        let out = run(&mut n, Input::Accepted { conn: ConnId(4), listener: Listener::Control });
        assert_eq!(frames(&out, ConnId(4)).len(), 1, "only hello");
        assert_eq!(n.uploads.len(), 0);
    }

    /// After a long outage of S3 more files wait than one connection's send
    /// queue takes: sent at once they would close every new link. They go
    /// out over the next ticks, after a reconnect as after a fence.
    #[test]
    fn a_long_outages_uploads_never_overflow_the_helpers_link() {
        const FILES: u64 = 250_000;
        for fenced in [false, true] {
            let mut n = Node::new(config(1), 1);
            let mut s = sink();
            for i in 0..FILES {
                let path = format!("warm/281474976710657/{i:020}.seg");
                s.helper.push(FromEngine::Upload { group: GroupId(1), object: Uploaded::Warm { index: LogIndex(i) }, path, sum: Some((1, 1)) });
            }
            n.flush(&mut s);
            n.fenced = fenced;
            let conn = ConnId(3);
            let mut out = run(&mut n, Input::Accepted { conn, listener: Listener::Control });
            let mut told = BTreeSet::new();
            let mut sent = 0;
            // 250,000 in 25 s of ticks.
            for _ in 0..1_000 {
                let bytes: usize = out.iter().map(|o| if let Output::Send { data, .. } = o { data.len() } else { 0 }).sum();
                assert!(bytes <= plinth_core::limits::SEND_QUEUE_MAX, "fenced {fenced}: {bytes} bytes in one step");
                let uploads: Vec<FromEngine> = frames(&out, conn).into_iter().filter(|m| matches!(m, FromEngine::Upload { .. })).collect();
                sent += uploads.len();
                told.extend(uploads.into_iter().filter_map(|m| if let FromEngine::Upload { object: Uploaded::Warm { index }, .. } = m { Some(index) } else { None }));
                let mut s = Sink::new(Mono(1_000_000), 0, 1_000_000);
                if std::mem::take(&mut n.fenced) {
                    n.end_fence(&mut s);
                } else {
                    n.periodic(&mut s);
                }
                n.flush(&mut s);
                out = std::mem::take(&mut s.out);
            }
            assert_eq!((told.len() as u64, sent as u64), (FILES, FILES), "fenced {fenced}: each once");
        }
    }

    #[test]
    fn snapshot_upload_waits_for_warm_verification() {
        let mut n = Node::new(config(1), 1);
        run(&mut n, Input::Accepted { conn: ConnId(3), listener: Listener::Control });
        let mut s = sink();
        let warm = Uploaded::Warm { index: LogIndex(5) };
        s.helper.push(FromEngine::Upload { group: GroupId(1), object: warm.clone(), path: "w".into(), sum: Some((1, 1)) });
        s.helper.push(FromEngine::Upload { group: GroupId(1), object: Uploaded::Snapshot { index: LogIndex(9) }, path: "s".into(), sum: Some((1, 1)) });
        n.flush(&mut s);
        assert_eq!(s.out.iter().filter(|o| matches!(o, Output::Send { .. })).count(), 1, "only the warm file");
        let mut s = sink();
        n.control(ToEngine::Verified { group: GroupId(1), object: warm, dc: DcId(1) }, &mut s);
        assert_eq!(s.out.iter().filter(|o| matches!(o, Output::Send { .. })).count(), 1, "the snapshot");
    }

    #[test]
    fn second_control_connection_replaces_the_first() {
        let mut n = Node::new(config(1), 1);
        run(&mut n, Input::Accepted { conn: ConnId(3), listener: Listener::Control });
        let out = run(&mut n, Input::Accepted { conn: ConnId(4), listener: Listener::Control });
        assert!(out.contains(&Output::Close { conn: ConnId(3) }));
        assert_eq!(n.conns.control(), Some(ConnId(4)));
    }

    #[test]
    fn peer_addr_and_members_are_recorded() {
        let mut n = Node::new(config(1), 1);
        let mut s = sink();
        n.control(ToEngine::Members { dc: DcId(1), group: GroupId(8), voters: vec![nid(5)] }, &mut s);
        assert_eq!(n.routing.target(GroupId(8)), Some(nid(5)));
        // Another DC's members are not held.
        n.control(ToEngine::Members { dc: DcId(2), group: GroupId(9), voters: vec![nid(6)] }, &mut s);
        assert_eq!(n.routing.target(GroupId(9)), None);
        n.control(ToEngine::PeerAddr { node: nid(2), addr: "h:1".into() }, &mut s);
        assert!(!n.peers.is_up(nid(2)));
        assert_eq!(n.peers.describe().len(), 1);
        // A peer that left the view loses its link.
        n.control(ToEngine::PeerGone { node: nid(2) }, &mut s);
        assert!(n.peers.describe().is_empty());
    }

    /// The peer listener may listen on every address of the server: others
    /// are told the address the helper names for this engine.
    #[test]
    fn other_engines_are_told_the_address_the_helper_names() {
        let mut n = Node::new(EngineConfig { peer_addr: "0.0.0.0:7101".into(), ..config(1) }, 1);
        let (dc, door) = (DcId(7), far(DcId(7), 71));
        let mut s = sink();
        n.control(ToEngine::PeerAddr { node: nid(1), addr: "10.0.0.5:7101".into() }, &mut s);
        n.control(ToEngine::Dc { dc, doors: vec![(door, "10.7.0.71:7101".into())] }, &mut s);
        s.peer.clear();
        leader::ask_for_leader(GroupId::in_dc(dc, 9).unwrap(), dc, 0, &mut n.env().0, &mut s);
        let [(to, PeerMsg::Forward { origin, addr, .. })] = &s.peer[..] else { panic!("{:?}", s.peer) };
        assert_eq!((*to, *origin, addr.as_str()), (door, nid(1), "10.0.0.5:7101"));
        n.flush(&mut s);
        let Some(token) = s.out.iter().find_map(|o| if let Output::Connect { token, .. } = o { Some(*token) } else { None }) else { panic!("no connect") };
        let out = run(&mut n, Input::Connected { token, conn: ConnId(5) });
        let Some(Output::Send { data, .. }) = out.first() else { panic!("no hello: {out:?}") };
        let hello = PeerMsg::Hello { node: nid(1), addr: "10.0.0.5:7101".into() };
        assert_eq!(from_bytes::<PeerFrame<Kv>>(&raw_frames(data)[0]), Ok(hello));
    }

    /// A peer's clock can come before the helper named that peer. It counts
    /// once its server is known to be another one, and at once then: this
    /// engine may campaign as soon as it knows the peers.
    #[test]
    fn a_clock_heard_early_counts_once_its_server_is_known() {
        let day = 86_400_000;
        for (peer, right) in [("10.0.0.2:1", true), ("10.0.0.1:2", false)] {
            let mut n = Node::new(config(1), 1);
            // This server's clock is a day ahead.
            let ahead = n.clock.time(Mono(0), 2 * day);
            let mut s = sink();
            n.peer_msg(nid(2), PeerMsg::Beat { disk: DiskSpace::Ok, slow: false, unfit: false, clock_ms: day, periodic: false }, &mut s);
            assert_eq!((s.wall_ms, n.clock.checked(s.now)), (ahead, false), "whose clock is that?");
            n.control(ToEngine::PeerAddr { node: nid(1), addr: "10.0.0.1:1".into() }, &mut s);
            n.control(ToEngine::PeerAddr { node: nid(2), addr: peer.into() }, &mut s);
            assert_eq!((s.wall_ms, n.clock.checked(s.now)), (if right { day } else { ahead }, right), "{peer}");
        }
    }

    #[test]
    fn bad_map_is_ignored() {
        let mut n = Node::new(config(1), 1);
        let mut s = sink();
        n.control(ToEngine::Map { dc: DcId(1), epoch: MapEpoch(1), entries: vec![(VShardId(u16::MAX), GroupId(1), MapEpoch(1))] }, &mut s);
        assert!(!n.routing.known());
        // Another DC's map is refused: none is held.
        n.control(ToEngine::Map { dc: DcId(2), epoch: MapEpoch(1), entries: vec![(VShardId(0), GroupId(1), MapEpoch(1))] }, &mut s);
        assert!(!n.routing.known());
        assert_eq!(n.routing.dest_group(DcId(2), VShardId(0)), None);
    }

    #[test]
    fn admin_for_unknown_group_fails() {
        let mut n = Node::new(config(1), 1);
        let mut s = sink();
        n.control(ToEngine::Admin(Admin::TransferLeader { group: GroupId(4), to: nid(2) }), &mut s);
        assert!(matches!(s.helper.last(), Some(FromEngine::AdminDone { result: Err(_), .. })));
    }

    #[test]
    fn fetched_for_unknown_request_is_ignored() {
        let mut n = Node::new(config(1), 1);
        let mut s = sink();
        n.control(ToEngine::Fetched { request: 99, result: Ok("x".into()), covers: None }, &mut s);
        assert!(s.out.is_empty() && s.helper.is_empty());
    }

    #[test]
    fn admin_group_is_found() {
        assert_eq!(Admin::DropImport { group: GroupId(3), unit: MoveUnit::VShard(VShardId(1)), epoch: 1 }.group(), GroupId(3));
        let merge = Admin::IndexMerge { group: GroupId(4), merged: plinth_core::cmd::ObjectRef { key: "runs/4/x.blk".into(), len: 1, crc: 2 }, keys: vec![] };
        assert_eq!(merge.group(), GroupId(4));
    }

    #[test]
    fn orphan_opened_file_is_closed() {
        let mut n = Node::new(config(1), 1);
        let token = Token { tag: tag::QUERY, group: 42, seq: 1 };
        let out = run(&mut n, Input::Opened { token, result: Ok((FileId(3), 0)) });
        assert!(out.contains(&Output::CloseFile { file: FileId(3) }));
    }

    /// A path this call removes, renames over or creates (a rewrite from
    /// offset 0) loses its cached read handle; other paths keep theirs.
    #[test]
    fn changed_paths_drop_their_cached_read_handles() {
        let mut n = Node::new(config(1), 1);
        let mut out = Vec::new();
        for (i, p) in ["warm/1/a.seg", "runs/1/b.run", "warm/1/c.seg", "warm/1/d.seg"].into_iter().enumerate() {
            n.disk.fds.begin_open(p);
            let f = n.disk.fds.opened(p, FileId(i as u64 + 1), false, &mut out);
            n.disk.fds.unpin(f, &mut out);
        }
        assert!(out.is_empty());
        let token = Token { tag: tag::WARM, group: 1, seq: 1 };
        let mut s = sink();
        s.out.push(Output::Remove { token, path: "warm/1/a.seg".into() });
        s.out.push(Output::Rename { token, from: "runs/1/b.run.tmp".into(), to: "runs/1/b.run".into() });
        s.out.push(Output::Open { token, path: "warm/1/c.seg".into(), create: true });
        s.out.push(Output::Open { token, path: "warm/1/d.seg".into(), create: false });
        n.forget_changed_files(&mut s);
        let closed: Vec<FileId> = s.out.iter().filter_map(|o| match o { Output::CloseFile { file } => Some(*file), _ => None }).collect();
        assert_eq!(closed, vec![FileId(1), FileId(2), FileId(3)]);
        assert_eq!(n.disk.fds.get("warm/1/d.seg"), Some(FileId(4)));
        assert_eq!(n.disk.fds.get("warm/1/a.seg"), None);
    }

    /// The helper replaced a file under a cached read handle (an upload
    /// installed on this voter): its notice closes the handle, so the next
    /// read opens the new file. A helper that connects anew drops every
    /// handle, since notices sent while it was away are lost.
    #[test]
    fn helper_file_notices_and_reconnects_drop_cached_read_handles() {
        let mut n = Node::new(config(1), 1);
        let mut out = Vec::new();
        for (i, p) in ["warm/1/a.seg", "warm/1/b.seg", "runs/1/c.run"].into_iter().enumerate() {
            n.disk.fds.begin_open(p);
            let f = n.disk.fds.opened(p, FileId(i as u64 + 1), false, &mut out);
            n.disk.fds.unpin(f, &mut out);
        }
        let mut s = sink();
        n.control(ToEngine::FileChanged { path: "warm/1/a.seg".into() }, &mut s);
        assert_eq!(s.out, vec![Output::CloseFile { file: FileId(1) }]);
        assert_eq!(n.disk.fds.get("warm/1/a.seg"), None, "reopened by name");
        assert_eq!(n.disk.fds.get("warm/1/b.seg"), Some(FileId(2)));
        n.disk.fds.unpin(FileId(2), &mut out);
        let out = run(&mut n, Input::Accepted { conn: ConnId(3), listener: Listener::Control });
        assert!(out.contains(&Output::CloseFile { file: FileId(2) }) && out.contains(&Output::CloseFile { file: FileId(3) }), "{:?}", out);
        assert_eq!(n.disk.fds.open_fds(), 0);
    }

    #[test]
    fn stats_report_read_files_and_jobs() {
        let mut n = Node::new(config(1), 1);
        let ram = n.take_stats().last().cloned().unwrap_or_default();
        assert!(ram.contains("; read files: 0 open (0 in use)"), "{}", ram);
        assert!(ram.contains("; read jobs: 0 reads in flight, 0 jobs queued"), "{}", ram);
        n.set_fd_limit(1_024);
        assert!(n.disk.fds.get("x").is_none());
    }

    #[test]
    fn fatal_stops_the_machine() {
        let mut n = Node::new(config(1), 1);
        let mut s = sink();
        s.fail("disk".into());
        n.flush(&mut s);
        assert!(n.should_exit());
        let mut out = Vec::new();
        n.handle(Mono(0), 0, Input::Start, &mut out);
        assert!(out.is_empty(), "no work after exit");
    }

    // ----- push of delivered copies ----------------------

    fn subscribed(not_leader: Vec<(GroupId, Option<NodeId>)>) -> Reply {
        KvReply::Subscribed { not_leader }
    }

    #[test]
    fn subscribe_is_answered_by_the_node_and_goes_with_the_connection() {
        let mut n = Node::new(config(1), 1);
        run(&mut n, Input::Start);
        n.control(ToEngine::Map { dc: DcId(1), epoch: MapEpoch(1), entries: vec![] }, &mut sink());
        client(&mut n, 5);
        // No group here: not subscribed, no leader known.
        let out = request(&mut n, 5, 1, KvRequest::Core(CoreRequest::Subscribe { groups: vec![GroupId(3)], replace: false }));
        assert_eq!(replies(&out), vec![(1, subscribed(vec![(GroupId(3), None)]))]);
        assert!(!n.subs.wants(GroupId(3)));
        let out = request(&mut n, 5, 2, KvRequest::Core(CoreRequest::Unsubscribe { groups: vec![GroupId(3)] }));
        assert_eq!(replies(&out), vec![(2, subscribed(vec![]))]);
        assert_eq!(n.conns.get(ConnId(5)).map(|c| c.inflight), Some(0), "both answered");
        // A subscription goes when its connection closes...
        n.subs.subscribe(ConnId(5), &[GroupId(4)], false, |_| Ok(())).expect("subscribed");
        assert!(n.subs.wants(GroupId(4)));
        run(&mut n, Input::Closed { conn: ConnId(5) });
        assert!(!n.subs.wants(GroupId(4)));
        // ...or when the node closes it (a bad frame).
        client(&mut n, 6);
        n.subs.subscribe(ConnId(6), &[GroupId(4)], false, |_| Ok(())).expect("subscribed");
        let mut data = Vec::new();
        frame_into(b"\x01\xff\xff", &mut data);
        let out = run(&mut n, Input::Received { conn: ConnId(6), data });
        assert!(out.contains(&Output::Close { conn: ConnId(6) }));
        assert!(!n.subs.wants(GroupId(4)));
    }

    /// The wire hello is answered by the node, in any state (here with no
    /// group), with the engine's wire version and release, matched or
    /// not; it marks the connection greeted only if it matched.
    #[test]
    fn a_hello_is_answered_with_the_engines_wire_version() {
        let mut n = Node::new(config(1), 1);
        run(&mut n, Input::Start);
        client(&mut n, 5);
        let answer = KvReply::Hello { wire: Kv::WIRE_VERSION, release: Kv::RELEASE.to_string() };
        for (id, wire, greeted) in [(1, Kv::WIRE_VERSION + 1, false), (2, Kv::WIRE_VERSION, true)] {
            let out = request(&mut n, 5, id, KvRequest::Core(CoreRequest::Hello { wire }));
            assert_eq!(replies(&out), vec![(id, answer.clone())]);
            assert_eq!(n.conns.get(ConnId(5)).map(|c| c.greeted), Some(greeted), "wire {wire}");
        }
        let out = request(&mut n, 5, 3, KvRequest::Core(CoreRequest::Hello { wire: 9 }));
        assert_eq!(replies(&out), vec![(3, answer)]);
        assert_eq!(n.conns.get(ConnId(5)).map(|c| c.greeted), Some(false), "a later mismatch ungreets");
    }

    /// An engine with a wire version refuses what a connection sends
    /// before a matching hello, the feed requests excepted; one without
    /// (0, as the test engine) refuses nothing.
    #[test]
    fn requests_before_the_hello_are_refused_only_with_a_wire_version() {
        let groups = [GroupId(1)];
        let read = CoreRequestRef::ReadLog { group: GroupId(1), after: Default::default(), max_bytes: 1 };
        let feed = CoreRequestRef::FeedInfo { groups: &groups };
        let from = [];
        let read_feed = CoreRequestRef::ReadFeed { from: &from, wait_ms: 0, max_bytes: 1 };
        for core in [None, Some(read), Some(CoreRequestRef::SubscribeLed)] {
            assert_eq!(Node::hello_missing(0, false, core), None, "no wire version: {core:?}");
            assert_eq!(Node::hello_missing(2, true, core), None, "greeted: {core:?}");
            let why = Node::hello_missing(2, false, core);
            assert!(why.is_some_and(|w| w.contains("send the wire hello first") && w.contains("version 2")), "{core:?}");
        }
        for core in [Some(feed), Some(read_feed)] {
            assert_eq!(Node::hello_missing(2, false, core), None, "the feed needs none: {core:?}");
        }
    }

    /// `SubscribeLed` on a node leading nothing: answered at once, no
    /// group started, and the connection takes every group (it goes when
    /// the connection closes).
    #[test]
    fn subscribe_led_is_answered_by_the_node_and_goes_with_the_connection() {
        let mut n = Node::new(config(1), 1);
        run(&mut n, Input::Start);
        n.control(ToEngine::Map { dc: DcId(1), epoch: MapEpoch(1), entries: vec![] }, &mut sink());
        client(&mut n, 5);
        let out = request(&mut n, 5, 1, KvRequest::Core(CoreRequest::SubscribeLed));
        assert_eq!(replies(&out), vec![(1, subscribed(vec![]))]);
        let sent = out.iter().filter_map(|o| if let Output::Send { data, .. } = o { Some(client_frames(data)) } else { None }).flatten();
        assert!(sent.into_iter().all(|f| !matches!(f, ClientFrame::Started { .. })), "nothing led here");
        assert!(n.subs.wants(GroupId(3)));
        run(&mut n, Input::Closed { conn: ConnId(5) });
        assert!(!n.subs.wants(GroupId(3)));
    }

    #[test]
    fn a_client_sending_a_push_frame_is_closed() {
        let mut n = Node::new(config(1), 1);
        run(&mut n, Input::Start);
        for (conn, frame) in [
            (5, ClientFrame::Pushed { next: 0, events: vec![] }),
            (6, ClientFrame::Ended { groups: vec![(GroupId(1), None)] }),
            (7, ClientFrame::Started { groups: vec![GroupId(1)] }),
        ] {
            client(&mut n, conn);
            let mut data = Vec::new();
            frame_into(&to_bytes(&frame), &mut data);
            let out = run(&mut n, Input::Received { conn: ConnId(conn), data });
            assert!(out.contains(&Output::Close { conn: ConnId(conn) }), "{frame:?}");
        }
    }

    #[test]
    fn pushes_go_on_the_bulk_lane_and_ends_on_the_reliable_one() {
        let mut n = Node::new(config(1), 1);
        run(&mut n, Input::Start);
        client(&mut n, 5);
        n.subs.subscribe(ConnId(5), &[GroupId(4)], false, |_| Ok(())).expect("subscribed");
        // The test engine's push is `()`: one event.
        let ev = ();
        n.subs.push(GroupId(4), &[ev]);
        n.subs.ended(GroupId(4), Some(nid(2)));
        // Any input's turn sends them.
        let out = run(&mut n, Input::Received { conn: ConnId(5), data: Vec::new() });
        let mut bulk = Vec::new();
        let mut plain = Vec::new();
        for o in &out {
            match o {
                Output::SendBulk { conn: ConnId(5), data } => bulk.extend(raw_frames(data)),
                Output::Send { conn: ConnId(5), data } => plain.extend(client_frames(data)),
                _ => {}
            }
        }
        // Compared as bytes: a list of `()` events does not decode (its
        // count is bounded by the bytes left), and the test engine pushes `()`.
        assert_eq!(bulk, vec![to_bytes(&ClientFrame::Pushed { next: 1, events: vec![ev] })]);
        assert_eq!(plain, vec![ClientFrame::Ended { groups: vec![(GroupId(4), Some(nid(2)))] }]);
        let ram = n.take_stats().last().cloned().unwrap_or_default();
        assert!(ram.contains("; pushes: 0 subscribed connections, events 1 in 1 frames, dropped 0"), "{}", ram);
        assert!(n.ram_report().line().contains("push queues"));
    }

    // ----- periodic syncfs --------------------------

    /// A started periodic-mode engine; `nop` is an input that steps it.
    /// Only 1-voter engines fence themselves, and only past the silence their
    /// helper's last keep-alive allows; they say which that is. After a helper
    /// without restores none is too long.
    #[test]
    fn only_lone_voter_engines_fence_themselves_past_the_bound() {
        for voters in [Voters::THREE, Voters::ONE] {
            let mut n = Node::new(EngineConfig { voters, ..config(1) }, 1);
            run(&mut n, Input::Start);
            for silence_ms in [0, 1_000] {
                let mut s = sink();
                n.control(ToEngine::KeepAlive { silence_ms }, &mut s);
                let told = (voters == Voters::ONE).then_some(FromEngine::KeptAlive { silence_ms });
                assert_eq!(s.helper, Vec::from_iter(told), "{voters:?}");
            }
            let at = |ms| Sink::new(Mono(0).plus_ms(ms), 0, 1_000_000);
            n.fence_if_silent(&mut at(1_000));
            assert!(!n.fenced, "{voters:?}: at the bound");
            n.fence_if_silent(&mut at(1_001));
            assert_eq!(n.fenced, voters == Voters::ONE, "{voters:?}: past it");
            n.fenced = false;
            n.control(ToEngine::KeepAlive { silence_ms: 0 }, &mut sink());
            n.fence_if_silent(&mut at(1_000_000));
            assert!(!n.fenced, "{voters:?}: without restores");
        }
    }

    /// Etcd was put back from an older copy while the engine was fenced: it serves
    /// again, by the newer entries it holds, and names them to its helper.
    #[test]
    fn an_older_map_ends_the_fence_and_the_helper_hears_of_the_newer_entries() {
        let mut n = Node::new(EngineConfig { voters: Voters::ONE, ..config(1) }, 1);
        run(&mut n, Input::Start);
        let at = |v, g, e| (VShardId(v), GroupId(g), MapEpoch(e));
        let map = |epoch, entries| ToEngine::Map { dc: DcId(1), epoch: MapEpoch(epoch), entries };
        let mut s = sink();
        n.control(map(4, vec![at(1, 2, 4), at(2, 2, 1)]), &mut s);
        assert_eq!(s.helper, vec![], "all of it is new");
        n.fenced = true;
        n.control(map(3, vec![at(1, 1, 3), at(2, 2, 1)]), &mut s);
        assert_eq!((n.fenced, &s.helper), (false, &vec![FromEngine::NewerMap { entries: vec![at(1, 2, 4)] }]));
        n.control(ToEngine::MapChanges { dc: DcId(1), epoch: MapEpoch(3), entries: vec![at(1, 1, 3), at(2, 3, 2)] }, &mut s);
        assert_eq!(s.helper.len(), 2);
        assert_eq!([1, 2].map(|v| n.routing.group_of(VShardId(v))), [Some(GroupId(2)), Some(GroupId(3))]);
    }

    /// A destination answers the origin of a forwarded frame at the address
    /// the `Forward` named. At cap 1 (four links to other DCs) the next
    /// origins' `Forward`s do not evict a link whose reply waits for its
    /// connect: before, the fifth evicted the first with its reply, and an
    /// origin resending through a front door met the same churn every
    /// time. A refused origin is answered once it sends again.
    #[test]
    fn a_reply_to_an_origin_is_not_lost_to_the_next_origins_forwards() {
        let g8 = GroupId::in_dc(DcId(1), 8).unwrap();
        let mut n = Node::new(EngineConfig { tune: Tune { learned_cap: 1, ..Tune::default() }, ..config(1) }, 1);
        run(&mut n, Input::Start);
        let origin = |i: u16| far(DcId(10 + i), 1);
        let stream = |i: u16| StreamKey { src_dc: DcId(10 + i), src_group: GroupId::in_dc(DcId(10 + i), 1).unwrap(), dst_dc: DcId(1), dst_group: g8 };
        let forward = |i: u16| PeerMsg::Forward {
            origin: origin(i),
            addr: format!("far:{i}"),
            hops: 0,
            frame: Box::new(PeerMsg::Deliveries { stream: stream(i), acked: StreamSeq(0), epoch: 0, bases: Vec::new(), entries: Vec::new(), skipped: Vec::new(), restores: Vec::new() }),
        };
        // No leader of g8 here: each origin hears `NotHere` at once.
        let connects = |out: &[Output]| -> Vec<(Token, String)> {
            out.iter().filter_map(|o| if let Output::Connect { token, addr } = o { Some((*token, addr.clone())) } else { None }).collect()
        };
        let mut s = sink();
        let mut pending = Vec::new();
        for i in 0..5 {
            n.peer_msg(origin(i), forward(i), &mut s);
            n.flush(&mut s);
            pending.extend(connects(&s.out));
            s.out.clear();
        }
        assert_eq!(pending.iter().map(|(_, a)| a.as_str()).collect::<Vec<_>>(), ["far:0", "far:1", "far:2", "far:3"], "the fifth is not learned");
        assert!(!n.peers.has_addr(origin(4)));
        // The first origin's link comes up: its reply goes out after the hello.
        let (t0, _) = pending[0].clone();
        let out = run(&mut n, Input::Connected { token: t0, conn: ConnId(50) });
        assert_eq!(out.iter().filter(|o| matches!(o, Output::Send { conn: ConnId(50), .. })).count(), 2, "{out:?}");
        // The fifth sends again: the first's link is up, so it goes.
        n.peer_msg(origin(4), forward(4), &mut s);
        n.flush(&mut s);
        assert_eq!(connects(&s.out).iter().map(|(_, a)| a.as_str()).collect::<Vec<_>>(), ["far:4"]);
        assert!(!n.peers.has_addr(origin(0)) && n.peers.has_addr(origin(4)));
    }

    /// Other DCs' restores past the cap are dropped at the tick, once every
    /// leader took them, and not while the engine is fenced (no leader
    /// ticked).
    #[test]
    fn the_tick_trims_other_dcs_restores_unless_fenced() {
        let g = |n: u64| GroupId::in_dc(DcId(9), n).unwrap();
        let mut n = Node::new(EngineConfig { tune: Tune { learned_cap: 1, ..Tune::default() }, ..config(1) }, 1);
        run(&mut n, Input::Start);
        n.learn_restores(DcId(9), &[Restore { from: g(1), to: g(2) }, Restore { from: g(3), to: g(4) }]);
        n.fenced = true;
        n.periodic(&mut sink());
        assert_eq!(n.routing.restores().len(), 2, "fenced: kept");
        n.fenced = false;
        n.periodic(&mut sink());
        assert_eq!(n.routing.restores(), vec![(g(3), g(4))], "trimmed to the cap");
    }

    fn periodic_node() -> Node {
        let mut n = Node::new(EngineConfig { sync_on_commit: false, ..config(1) }, 1);
        run(&mut n, Input::Start);
        n
    }

    fn nop() -> Input {
        Input::Timer { token: Token { tag: tag::TIMER, group: 0, seq: 999_999 } }
    }

    /// A log write completed: what `LogEvent::SyncWanted` does.
    fn log_wrote(n: &mut Node) -> Vec<Output> {
        n.sync_wanted = true;
        run(n, nop())
    }

    fn fire_sync_timer(n: &mut Node) -> Vec<Output> {
        let seq = n.sync_seq.expect("the sync timer is armed");
        run(n, Input::Timer { token: Token { tag: tag::TIMER, group: 0, seq } })
    }

    fn syncfs_of(out: &[Output]) -> Vec<Token> {
        out.iter().filter_map(|o| if let Output::SyncFs { token } = o { Some(*token) } else { None }).collect()
    }

    #[test]
    fn a_log_write_arms_the_timer_and_it_issues_one_syncfs() {
        let mut n = periodic_node();
        let out = log_wrote(&mut n);
        let seq = n.sync_seq.expect("armed");
        assert!(out.iter().any(|o| matches!(o, Output::SetTimer { token, at } if token.seq == seq && *at == Mono(1_000_000).plus_ms(10))), "{out:?}");
        assert!(syncfs_of(&out).is_empty(), "not before the period ends");
        let out = fire_sync_timer(&mut n);
        assert_eq!(syncfs_of(&out).len(), 1, "{out:?}");
        assert!(!out.iter().any(|o| matches!(o, Output::Sync { .. })), "no per-file sync: {out:?}");
        assert!(n.sync_seq.is_none(), "nothing new: no timer");
    }

    #[test]
    fn an_idle_engine_never_syncs() {
        let mut n = periodic_node();
        let out = run(&mut n, nop());
        assert!(n.sync_seq.is_none());
        assert!(syncfs_of(&out).is_empty());
    }

    /// A tick while a syncfs runs starts no second one: it is issued as
    /// soon as the running one ends (it may not cover the writes that
    /// completed while it ran).
    #[test]
    fn a_tick_while_a_syncfs_runs_syncs_again_when_it_ends() {
        let mut n = periodic_node();
        log_wrote(&mut n);
        let first = syncfs_of(&fire_sync_timer(&mut n))[0];
        // A write completes while it runs: the timer is armed again.
        log_wrote(&mut n);
        let out = fire_sync_timer(&mut n);
        assert!(syncfs_of(&out).is_empty(), "a second syncfs while one runs: {out:?}");
        assert!(n.sync_seq.is_none(), "no timer: the end of the running one issues the next");
        let out = run(&mut n, Input::Synced { token: first, result: Ok(()) });
        let again = syncfs_of(&out);
        assert_eq!(again.len(), 1, "{out:?}");
        let out = run(&mut n, Input::Synced { token: again[0], result: Ok(()) });
        assert!(syncfs_of(&out).is_empty());
        assert!(n.sync_seq.is_none(), "all synced");
        assert!(n.take_stats().iter().any(|l| l.contains("periodic syncfs 2 (timer waited for a running one 1)")));
    }

    /// Writes completed while a syncfs runs are not counted as synced by
    /// it: they get the next one, a period later.
    #[test]
    fn writes_during_a_syncfs_wait_for_the_next_one() {
        let mut n = periodic_node();
        log_wrote(&mut n);
        let first = syncfs_of(&fire_sync_timer(&mut n))[0];
        log_wrote(&mut n);
        let out = run(&mut n, Input::Synced { token: first, result: Ok(()) });
        assert!(syncfs_of(&out).is_empty(), "the timer has not fired yet: {out:?}");
        assert!(n.sync_seq.is_some(), "still wanted");
        assert_eq!(syncfs_of(&fire_sync_timer(&mut n)).len(), 1);
    }

    /// syncfs reports a writeback error of any file on the filesystem: an
    /// acknowledged write may be gone, so the engine stops.
    #[test]
    fn a_syncfs_error_stops_the_engine() {
        let mut n = periodic_node();
        log_wrote(&mut n);
        let token = syncfs_of(&fire_sync_timer(&mut n))[0];
        assert!(!n.should_exit());
        run(&mut n, Input::Synced { token, result: Err(IoError::Os(5)) });
        assert!(n.should_exit());
    }

    /// Each syncfs is numbered as it is issued; one that lands records its
    /// number and steps the groups whose snapshot waits for one. One that
    /// fails records nothing.
    #[test]
    fn a_landed_syncfs_is_numbered_and_steps_the_waiting_groups() {
        let mut n = periodic_node();
        log_wrote(&mut n);
        let token = syncfs_of(&fire_sync_timer(&mut n))[0];
        n.syncfs_marks.waiting.push(GroupId(7));
        assert_eq!((n.syncfs_marks.issued, n.syncfs_marks.landed), (1, 0));
        run(&mut n, Input::Synced { token, result: Ok(()) });
        assert_eq!((n.syncfs_marks.issued, n.syncfs_marks.landed), (1, 1));
        assert!(n.syncfs_marks.waiting.is_empty());
        let mut f = periodic_node();
        log_wrote(&mut f);
        let token = syncfs_of(&fire_sync_timer(&mut f))[0];
        f.syncfs_marks.waiting.push(GroupId(7));
        run(&mut f, Input::Synced { token, result: Err(IoError::Os(5)) });
        assert_eq!((f.syncfs_marks.landed, f.syncfs_marks.waiting.len()), (0, 1));
    }

    /// A stale completion (not the running syncfs) is ignored.
    #[test]
    fn a_stale_engine_sync_completion_is_ignored() {
        let mut n = periodic_node();
        log_wrote(&mut n);
        let token = syncfs_of(&fire_sync_timer(&mut n))[0];
        let stale = Token { seq: token.seq + 1000, ..token };
        run(&mut n, Input::Synced { token: stale, result: Err(IoError::Os(5)) });
        assert!(!n.should_exit());
        assert_eq!(n.syncfs_seq, Some(token.seq));
    }

    /// After `trim_restores` evicts `G_old -> G_new`, `dest_group` hides the
    /// still-cached `Learned::owners` entry for `G_new` until a fresh `Located`
    /// brings `G_old -> G_new` back — even when `Located` carries the same
    /// owner epoch so `Learned::learn` itself returns false.
    #[test]
    fn located_relearns_evicted_restore_and_unblocks_cached_owner() {
        use plinth_core::peer::Owner;
        let g = |n: u64| GroupId::in_dc(DcId(2), n).unwrap();
        let (g_old, g_new, other_old, other_new) = (g(1), g(2), g(3), g(4));
        let asker = GroupId::in_dc(DcId(1), 1).unwrap();
        let door = far(DcId(2), 1);
        let v = VShardId(5);
        let mut n = Node::new(EngineConfig { tune: Tune { learned_cap: 1, ..Tune::default() }, ..config(1) }, 1);
        run(&mut n, Input::Start);
        let mut s = sink();
        n.control(ToEngine::Map { dc: DcId(1), epoch: MapEpoch(1), entries: vec![(VShardId(0), asker, MapEpoch(1))] }, &mut s);

        let owner = Owner { vshard: v, group: g_new, epoch: MapEpoch(1) };
        let r1 = Restore { from: g_old, to: g_new };
        n.peer_msg(door, PeerMsg::Located { asker, dc: DcId(2), owners: vec![owner], restores: vec![r1] }, &mut s);
        assert_eq!(n.routing.dest_group(DcId(2), v), Some(g_new));

        n.learn_restores(DcId(2), &[Restore { from: other_old, to: other_new }]);
        n.periodic(&mut s);
        assert!(!n.routing.is_restored(g_old), "trimmed past cap 1");
        assert_eq!(n.routing.learned.owner(DcId(2), v), Some(g_new));
        assert_eq!(n.routing.dest_group(DcId(2), v), None, "cached owner must wait for restore re-learn");

        n.peer_msg(door, PeerMsg::Located { asker, dc: DcId(2), owners: vec![owner], restores: vec![r1] }, &mut s);
        assert!(n.routing.is_restored(g_old));
        assert_eq!(n.routing.dest_group(DcId(2), v), Some(g_new));
    }

    /// `periodic` must not trim learned remote restores while any local leader
    /// is still loading/replaying and therefore skipped `retarget_tick`.
    #[test]
    fn periodic_does_not_trim_restores_while_a_leader_is_loading() {
        let g = |n: u64| GroupId::in_dc(DcId(9), n).unwrap();
        let (mut w, _) = crate::testkit::created_cluster_with::<Kv>(Tune { learned_cap: 1, ..Tune::default() });
        assert!(w.run_until(20_000, |w| w.leader().is_some()), "no leader elected: {}", w.describe());
        let l = w.leader().expect("leader");
        assert!(!w.serving(l), "freshly elected leader must start in Phase::Loading");
        w.nodes[l].learn_restores(DcId(9), &[Restore { from: g(1), to: g(2) }, Restore { from: g(3), to: g(4) }]);
        let mut s = sink();
        s.now = w.now;
        w.nodes[l].periodic(&mut s);
        assert!(!w.serving(l), "leader still loading after periodic tick");
        assert_eq!(w.nodes[l].routing.restores().len(), 2, "loading leader has not processed restores yet");
        assert!(w.run_until(10_000, |w| w.serving(l)), "leader never served: {}", w.describe());
        let mut s = sink();
        s.now = w.now;
        w.nodes[l].periodic(&mut s);
        assert_eq!(w.nodes[l].routing.restores(), vec![(g(3), g(4))], "trimmed once every leader serves");
    }

    /// `Admin::DropGroup` arriving before `Input::Listed` for `log/` must wait
    /// for the listing instead of replying `Ok(())` early; if the dropped group
    /// is found on disk, `listed_groups` must write `log/<group>.dropped` and
    /// sync `log/` instead of restarting the group live.
    #[test]
    fn drop_group_before_log_listing_marks_dropped_instead_of_restarting_live() {
        let g = |n: u64| GroupId::in_dc(DcId(1), n).unwrap();
        let (g1, g2, g_absent, g3, g_other) = (g(1), g(2), g(3), g(4), g(5));
        let mut cfg = config(1);
        cfg.voters = Voters::ONE;
        let mut n = Node::new(cfg, 1);
        let start_out = run(&mut n, Input::Start);
        let list_token = start_out
            .iter()
            .find_map(|o| match o {
                Output::List { token, path } if path == "log" => Some(*token),
                _ => None,
            })
            .expect("Start must list log/");
        assert_eq!(n.list_seq, Some(list_token.seq));

        let helper = ConnId(10);
        run(&mut n, Input::Accepted { conn: helper, listener: Listener::Control });

        let send_ctrl = |n: &mut Node, msg: &ToEngine| {
            let mut data = Vec::new();
            frame_into(&to_bytes(msg), &mut data);
            run(n, Input::Received { conn: helper, data })
        };
        let drop_g1 = Admin::DropGroup { group: g1, to: g2 };
        let drop_absent = Admin::DropGroup { group: g_absent, to: g3 };

        let out1 = send_ctrl(&mut n, &ToEngine::Admin(drop_g1.clone()));
        let out2 = send_ctrl(&mut n, &ToEngine::Admin(drop_absent.clone()));
        assert!(
            frames(&out1, helper).is_empty() && frames(&out2, helper).is_empty(),
            "DropGroup must not reply Ok(()) before log/ is listed: {:?} {:?}",
            frames(&out1, helper),
            frames(&out2, helper)
        );

        // Helper sends Map right after DropGroup, still before Input::Listed arrives.
        send_ctrl(&mut n, &ToEngine::Map { dc: DcId(1), epoch: MapEpoch(1), entries: vec![(VShardId(0), g2, MapEpoch(1))] });

        // Input::Listed reports g1 and g_other on disk (neither has .dropped yet).
        let listed_out = run(
            &mut n,
            Input::Listed {
                token: list_token,
                result: Ok(vec![g1.0.to_string(), g_other.0.to_string()]),
            },
        );
        assert!(!n.groups.contains_key(&g1), "dropped group must never restart live");
        assert!(n.groups.contains_key(&g_other), "non-dropped group restarts normally");

        // Absent group's DropGroup finishes immediately on listing; g1's waits for .dropped + SyncDir.
        let listed_msgs = frames(&listed_out, helper);
        assert_eq!(listed_msgs, vec![FromEngine::AdminDone { admin: drop_absent, result: Ok(()) }]);
        let marker = format!("log/{}.dropped", g1.0);
        let open_token = listed_out
            .iter()
            .find_map(|o| match o {
                Output::Open { token, path, create: true } if *path == marker => Some(*token),
                _ => None,
            })
            .expect("listed_groups must create log/<g1>.dropped");

        let opened_out = run(&mut n, Input::Opened { token: open_token, result: Ok((FileId(1), 0)) });
        assert!(opened_out.contains(&Output::CloseFile { file: FileId(1) }));
        let sync_token = opened_out
            .iter()
            .find_map(|o| match o {
                Output::SyncDir { token, path } if path == "log" => Some(*token),
                _ => None,
            })
            .expect("must sync log/ after creating .dropped");
        assert!(frames(&opened_out, helper).is_empty(), "DropGroup waits for SyncDir");

        let synced_out = run(&mut n, Input::Done { token: sync_token, result: Ok(()) });
        assert_eq!(frames(&synced_out, helper), vec![FromEngine::AdminDone { admin: drop_g1, result: Ok(()) }]);
        assert!(n.set_aside.contains(&g1));
        assert!(!n.groups.contains_key(&g1));
        assert!(!n.is_dropping(g1));
    }

    /// `Node::end_fence` must not clear `fenced` or resend uploads when
    /// `keep_alive` rejects the timestamp because the engine just woke from a
    /// stall or has not yet completed a normal tick (`ticks < fresh_from_tick`).
    /// Instead it stays fenced and closes the stale helper connection; a fresh
    /// helper connection after a normal tick ends the fence and stays open.
    #[test]
    fn end_fence_rejects_map_during_stall_or_unfresh_tick() {
        let ms = |n: u64| Mono(n * 1_000_000);
        let step = |n: &mut Node, at_ms: u64, input: Input| {
            let mut out = Vec::new();
            n.handle(ms(at_ms), at_ms, input, &mut out);
            out
        };
        let send_ctrl = |n: &mut Node, at_ms: u64, conn: ConnId, msg: &ToEngine| {
            let mut data = Vec::new();
            frame_into(&to_bytes(msg), &mut data);
            step(n, at_ms, Input::Received { conn, data })
        };
        let map = ToEngine::Map { dc: DcId(1), epoch: MapEpoch(1), entries: vec![(VShardId(0), GroupId(1), MapEpoch(1))] };

        let mut cfg = config(1);
        cfg.voters = Voters::ONE;
        let mut n = Node::new(cfg, 1);
        step(&mut n, 0, Input::Start);

        let c1 = ConnId(10);
        step(&mut n, 0, Input::Accepted { conn: c1, listener: Listener::Control });
        send_ctrl(&mut n, 0, c1, &ToEngine::KeepAlive { silence_ms: 2_000 });
        send_ctrl(&mut n, 0, c1, &map);

        // Track an unverified warm upload so we can verify end_fence does not
        // emit FromEngine::Upload while rejecting a stale Map.
        let mut s = sink();
        s.helper.push(FromEngine::Upload {
            group: GroupId(1),
            object: Uploaded::Warm { index: LogIndex(1) },
            path: "warm/1/00000000000000000001.seg".into(),
            sum: Some((1, 1)),
        });
        n.flush(&mut s);

        // Normal ticks (<= silence_ms / 2 = 1_000 ms apart) advance past the
        // 2_000 ms silence bound without stalling, fencing the engine.
        for t in [500, 1_000, 1_500, 2_000, 2_100] {
            let seq = n.tick_seq.expect("tick armed");
            step(&mut n, t, Input::Timer { token: Token { tag: tag::TIMER, group: 0, seq } });
        }
        assert!(n.fenced, "engine must be fenced past silence bound");
        assert_eq!(n.conns.control(), None, "old helper connection closed on fence");

        // Path A: helper reconnects on c2, then the engine stalls for > 1_000 ms
        // before draining c2's Map. end_fence must stay fenced, emit no Upload,
        // and close c2.
        let c2 = ConnId(11);
        step(&mut n, 2_200, Input::Accepted { conn: c2, listener: Listener::Control });
        let out_a = send_ctrl(&mut n, 4_700, c2, &map);
        assert!(n.fenced, "stalled Map must not end fence");
        assert!(out_a.contains(&Output::Close { conn: c2 }), "stalled helper conn must be closed: {out_a:?}");
        assert!(!frames(&out_a, c2).iter().any(|m| matches!(m, FromEngine::Upload { .. })), "must not emit Upload on stalled Map");

        // Path B: the stalled periodic tick runs at 4_700 ms and sets
        // fresh_from_tick = ticks + 1. A Map arriving in the same unfresh tick
        // must also stay fenced, emit no Upload, and close c3.
        let seq = n.tick_seq.expect("tick armed");
        step(&mut n, 4_700, Input::Timer { token: Token { tag: tag::TIMER, group: 0, seq } });
        assert!(n.ticks < n.fresh_from_tick, "stall tick must require one normal tick");
        let c3 = ConnId(12);
        step(&mut n, 4_705, Input::Accepted { conn: c3, listener: Listener::Control });
        let out_b = send_ctrl(&mut n, 4_705, c3, &map);
        assert!(n.fenced, "unfresh-tick Map must not end fence");
        assert!(out_b.contains(&Output::Close { conn: c3 }), "unfresh-tick helper conn must be closed: {out_b:?}");
        assert!(!frames(&out_b, c3).iter().any(|m| matches!(m, FromEngine::Upload { .. })), "must not emit Upload on unfresh-tick Map");

        // After one normal tick (ticks >= fresh_from_tick), a fresh helper
        // connection's Map legitimately ends the fence, refreshes kept_alive,
        // resends the pending upload, and stays unfenced on subsequent inputs.
        let seq = n.tick_seq.expect("tick armed");
        step(&mut n, 4_730, Input::Timer { token: Token { tag: tag::TIMER, group: 0, seq } });
        assert!(n.ticks >= n.fresh_from_tick);
        let c4 = ConnId(13);
        step(&mut n, 4_735, Input::Accepted { conn: c4, listener: Listener::Control });
        let out_ok = send_ctrl(&mut n, 4_735, c4, &map);
        assert!(!n.fenced, "fresh Map after normal tick must end fence");
        assert_eq!(n.kept_alive, ms(4_735));
        assert!(frames(&out_ok, c4).iter().any(|m| matches!(m, FromEngine::Upload { .. })), "fresh Map must resend pending Upload");
        let out_next = step(&mut n, 4_740, nop());
        assert!(!n.fenced, "engine must stay unfenced after fresh Map");
        assert!(!out_next.contains(&Output::Close { conn: c4 }), "healthy helper conn must stay open");
    }

    /// While a `TakeOver` for `G2` (from `G1`) is in flight, `CreateGroup` and
    /// `JoinGroup` for `G2` must be refused, and `DropGroup` for `G2` must wait
    /// for `TakeOver` instead of replying `Ok(())` early. When `TakeOver` ends:
    /// - `Taken::Upto`: `G2` must not start live; `log/<G2>.dropped` is created
    ///   and synced before `DropGroup` replies `Ok(())`.
    /// - `Taken::Nothing`: `G2` must not start live; `DropGroup` replies `Ok(())`.
    /// - `Taken::Failed`: `G2` must not start live; `DropGroup` replies `Err(_)`.
    #[test]
    fn drop_group_and_start_admins_respect_in_flight_takeover() {
        let g = |n: u64| GroupId::in_dc(DcId(1), n).unwrap();
        let (g1, g2, g3, g4, g5, g6, g7) = (g(1), g(2), g(3), g(4), g(5), g(6), g(7));
        let mut n = Node::new(config(1), 1);
        let start_out = run(&mut n, Input::Start);
        let list_token = start_out
            .iter()
            .find_map(|o| match o {
                Output::List { token, path } if path == "log" => Some(*token),
                _ => None,
            })
            .expect("Start must list log/");
        run(
            &mut n,
            Input::Listed {
                token: list_token,
                result: Ok(vec![g1.0.to_string(), format!("{}.dropped", g1.0)]),
            },
        );
        assert!(n.set_aside.contains(&g1));

        let helper = ConnId(10);
        run(&mut n, Input::Accepted { conn: helper, listener: Listener::Control });
        let send_ctrl = |n: &mut Node, msg: &ToEngine| {
            let mut data = Vec::new();
            frame_into(&to_bytes(msg), &mut data);
            run(n, Input::Received { conn: helper, data })
        };

        // Start TakeOver from g1 -> g2.
        let restore_g2 = Admin::RestoreGroup { group: g2, from: g1, index: LogIndex(8), term: 1 };
        let out = send_ctrl(&mut n, &ToEngine::Admin(restore_g2.clone()));
        assert!(frames(&out, helper).is_empty(), "RestoreGroup waits for TakeOver");
        assert!(n.takeover.is_some());

        // Concurrent CreateGroup and JoinGroup for g2 must be refused while TakeOver is in flight.
        let create_g2 = Admin::CreateGroup { group: g2, voters: vec![nid(1), nid(2), nid(3)], learners: vec![] };
        let create_out = send_ctrl(&mut n, &ToEngine::Admin(create_g2.clone()));
        assert!(
            matches!(frames(&create_out, helper).as_slice(), [FromEngine::AdminDone { admin, result: Err(_) }] if *admin == create_g2),
            "CreateGroup must be refused while TakeOver targets g2: {:?}",
            frames(&create_out, helper)
        );
        assert!(!n.groups.contains_key(&g2));

        let join_g2 = Admin::JoinGroup { group: g2 };
        let join_out = send_ctrl(&mut n, &ToEngine::Admin(join_g2.clone()));
        assert!(
            matches!(frames(&join_out, helper).as_slice(), [FromEngine::AdminDone { admin, result: Err(_) }] if *admin == join_g2),
            "JoinGroup must be refused while TakeOver targets g2: {:?}",
            frames(&join_out, helper)
        );
        assert!(!n.groups.contains_key(&g2));

        // DropGroup for g2 during in-flight TakeOver must wait, not reply Ok(()) early.
        let drop_g2 = Admin::DropGroup { group: g2, to: g3 };
        let drop_out = send_ctrl(&mut n, &ToEngine::Admin(drop_g2.clone()));
        assert!(
            frames(&drop_out, helper).is_empty(),
            "DropGroup must not reply Ok(()) while TakeOver for g2 is in flight: {:?}",
            frames(&drop_out, helper)
        );

        // Taken::Upto: log/<g1> was renamed to log/<g2>. Must not start g2 live;
        // must fail RestoreGroup and write+sync log/<g2>.dropped before DropGroup Ok(()).
        let mut s = Sink::new(Mono(1_000_000), 1_000, n.seq);
        n.taken(Some(Taken::Upto(LogIndex(10))), &mut s);
        n.flush(&mut s);
        n.seq = s.seq();
        assert!(!n.groups.contains_key(&g2), "dropped group must never start live after Taken::Upto");
        assert!(!n.set_aside.contains(&g1), "g1 was renamed to g2");
        let msgs = frames(&s.out, helper);
        assert!(
            matches!(msgs.as_slice(), [FromEngine::AdminDone { admin, result: Err(_) }] if *admin == restore_g2),
            "RestoreGroup must fail and DropGroup must wait for .dropped: {msgs:?}"
        );
        let marker = format!("log/{}.dropped", g2.0);
        let open_token = s
            .out
            .iter()
            .find_map(|o| match o {
                Output::Open { token, path, create: true } if *path == marker => Some(*token),
                _ => None,
            })
            .expect("Taken::Upto for a dropped target must create log/<g2>.dropped");
        let opened_out = run(&mut n, Input::Opened { token: open_token, result: Ok((FileId(1), 0)) });
        assert!(opened_out.contains(&Output::CloseFile { file: FileId(1) }));
        assert!(frames(&opened_out, helper).is_empty(), "DropGroup waits for SyncDir");
        let sync_token = opened_out
            .iter()
            .find_map(|o| match o {
                Output::SyncDir { token, path } if path == "log" => Some(*token),
                _ => None,
            })
            .expect("must sync log/ after creating .dropped");
        let synced_out = run(&mut n, Input::Done { token: sync_token, result: Ok(()) });
        assert_eq!(frames(&synced_out, helper), vec![FromEngine::AdminDone { admin: drop_g2, result: Ok(()) }]);
        assert!(n.set_aside.contains(&g2));
        assert!(!n.is_dropping(g2));

        // Taken::Nothing: g2 is now in set_aside; start TakeOver g2 -> g4 and drop g4.
        let restore_g4 = Admin::RestoreGroup { group: g4, from: g2, index: LogIndex(10), term: 1 };
        send_ctrl(&mut n, &ToEngine::Admin(restore_g4.clone()));
        assert!(n.takeover.is_some());
        let drop_g4 = Admin::DropGroup { group: g4, to: g5 };
        assert!(frames(&send_ctrl(&mut n, &ToEngine::Admin(drop_g4.clone())), helper).is_empty());
        let mut s = Sink::new(Mono(2_000_000), 2_000, n.seq);
        n.taken(Some(Taken::Nothing), &mut s);
        n.flush(&mut s);
        n.seq = s.seq();
        assert!(!n.groups.contains_key(&g4), "dropped group must never start live after Taken::Nothing");
        assert!(n.set_aside.contains(&g2), "g2 stays set aside on Taken::Nothing");
        assert!(!n.set_aside.contains(&g4), "no log/<g4> exists on Taken::Nothing");
        assert!(!s.out.iter().any(|o| matches!(o, Output::Open { .. })), "no .dropped needed on Taken::Nothing");
        let msgs = frames(&s.out, helper);
        assert_eq!(msgs.len(), 2, "{msgs:?}");
        assert!(matches!(&msgs[0], FromEngine::AdminDone { admin, result: Err(_) } if *admin == restore_g4));
        assert_eq!(msgs[1], FromEngine::AdminDone { admin: drop_g4, result: Ok(()) });
        assert!(!n.is_dropping(g4));

        // Taken::Failed: start TakeOver g2 -> g6 and drop g6.
        let restore_g6 = Admin::RestoreGroup { group: g6, from: g2, index: LogIndex(10), term: 1 };
        send_ctrl(&mut n, &ToEngine::Admin(restore_g6.clone()));
        assert!(n.takeover.is_some());
        let drop_g6 = Admin::DropGroup { group: g6, to: g7 };
        assert!(frames(&send_ctrl(&mut n, &ToEngine::Admin(drop_g6.clone())), helper).is_empty());
        let mut s = Sink::new(Mono(3_000_000), 3_000, n.seq);
        n.taken(Some(Taken::Failed("io error".into())), &mut s);
        n.flush(&mut s);
        n.seq = s.seq();
        assert!(!n.groups.contains_key(&g6));
        let msgs = frames(&s.out, helper);
        assert_eq!(msgs.len(), 2, "{msgs:?}");
        assert!(matches!(&msgs[0], FromEngine::AdminDone { admin, result: Err(_) } if *admin == restore_g6));
        assert!(matches!(&msgs[1], FromEngine::AdminDone { admin, result: Err(_) } if *admin == drop_g6));
        assert!(!n.is_dropping(g6));
    }

    /// A delayed or retried `CreateGroup`, `JoinGroup`, or `RestoreGroup` for a
    /// group already dropped (`routing.is_restored(g)` or `set_aside.contains(g)`)
    /// must be refused with `Err`, never starting or resurrecting the group live.
    #[test]
    fn delayed_start_admins_cannot_start_or_resurrect_dropped_group() {
        let g = |n: u64| GroupId::in_dc(DcId(1), n).unwrap();
        let (g0, g1, g2, g3, g4) = (g(10), g(11), g(12), g(13), g(14));
        let start_node = |listed: Vec<String>| {
            let mut n = Node::new(config(1), 1);
            let start_out = run(&mut n, Input::Start);
            let list_token = start_out
                .iter()
                .find_map(|o| match o {
                    Output::List { token, path } if path == "log" => Some(*token),
                    _ => None,
                })
                .expect("Start must list log/");
            run(&mut n, Input::Listed { token: list_token, result: Ok(listed) });
            let helper = ConnId(10);
            run(&mut n, Input::Accepted { conn: helper, listener: Listener::Control });
            (n, helper)
        };
        let send_ctrl = |n: &mut Node, helper: ConnId, msg: &ToEngine| {
            let mut data = Vec::new();
            frame_into(&to_bytes(msg), &mut data);
            run(n, Input::Received { conn: helper, data })
        };

        // Case A: `DropGroup` arrived for a group not on disk (`routing.is_restored(g1)`
        // is true, `set_aside` does not contain `g1`).
        let (mut n, helper) = start_node(vec![]);
        let drop_g1 = Admin::DropGroup { group: g1, to: g2 };
        let drop_out = send_ctrl(&mut n, helper, &ToEngine::Admin(drop_g1.clone()));
        assert_eq!(frames(&drop_out, helper), vec![FromEngine::AdminDone { admin: drop_g1, result: Ok(()) }]);
        assert!(n.routing.is_restored(g1) && !n.set_aside.contains(&g1));
        assert!(!n.may_start(g1), "restored group must not be startable");

        for admin in [
            Admin::CreateGroup { group: g1, voters: vec![nid(1), nid(2), nid(3)], learners: vec![] },
            Admin::JoinGroup { group: g1 },
            Admin::RestoreGroup { group: g1, from: g0, index: LogIndex(1), term: 1 },
        ] {
            let out = send_ctrl(&mut n, helper, &ToEngine::Admin(admin.clone()));
            let msgs = frames(&out, helper);
            assert!(
                matches!(msgs.as_slice(), [FromEngine::AdminDone { admin: a, result: Err(_) }] if *a == admin),
                "delayed {admin:?} after DropGroup must fail: {msgs:?}"
            );
            assert!(!n.groups.contains_key(&g1), "dropped group must never start live after {admin:?}");
        }

        // Case B: Restarted node finds `log/<g3>` + `log/<g3>.dropped` on disk
        // (`set_aside` contains `g3`, `routing.is_restored(g3)` is still false).
        let (mut n2, helper2) = start_node(vec![g3.0.to_string(), format!("{}.dropped", g3.0)]);
        assert!(n2.set_aside.contains(&g3) && !n2.routing.is_restored(g3));
        assert!(!n2.may_start(g3), "set-aside group must not be startable");

        for admin in [
            Admin::CreateGroup { group: g3, voters: vec![nid(1), nid(2), nid(3)], learners: vec![] },
            Admin::JoinGroup { group: g3 },
            Admin::RestoreGroup { group: g3, from: g0, index: LogIndex(1), term: 1 },
        ] {
            let out = send_ctrl(&mut n2, helper2, &ToEngine::Admin(admin.clone()));
            let msgs = frames(&out, helper2);
            assert!(
                matches!(msgs.as_slice(), [FromEngine::AdminDone { admin: a, result: Err(_) }] if *a == admin),
                "delayed {admin:?} for set-aside group must fail: {msgs:?}"
            );
            assert!(!n2.groups.contains_key(&g3), "set-aside group must never resurrect after {admin:?}");
        }

        // Sanity: restoring a fresh successor `g4` FROM set-aside `g3` still starts TakeOver.
        let restore_g4 = Admin::RestoreGroup { group: g4, from: g3, index: LogIndex(1), term: 1 };
        let out = send_ctrl(&mut n2, helper2, &ToEngine::Admin(restore_g4));
        assert!(frames(&out, helper2).is_empty(), "valid RestoreGroup from set-aside group waits for TakeOver");
        assert!(n2.takeover.is_some());
    }

    /// Cross-DC `Forward` when no Raft leader is known must rotate across all
    /// members on non-member front doors (without disturbing local `routing.target`),
    /// skip `self`, `from`, and down peers in one step, and forward every
    /// `forwarded_to` frame kind (`Deliveries`, `DrainQuery`, `Standby`, `MemberAsk`).
    #[test]
    fn front_door_and_member_without_leader_rotate_across_all_members() {
        let g8 = GroupId::in_dc(DcId(1), 8).unwrap();
        let g77 = GroupId::in_dc(DcId(7), 77).unwrap();
        let origin = far(DcId(7), 70);
        let stream = StreamKey { src_dc: DcId(7), src_group: g77, dst_dc: DcId(1), dst_group: g8 };
        let deliveries = || PeerMsg::Deliveries {
            stream,
            acked: StreamSeq(0),
            epoch: 0,
            bases: Vec::new(),
            entries: Vec::new(),
            skipped: Vec::new(),
            restores: Vec::new(),
        };
        let drain_q = || PeerMsg::DrainQuery { group: g8, unit: MoveUnit::VShard(VShardId(4)), asker: g77, ctx: 1 };
        let standby = || PeerMsg::Standby { group: g8 };
        let member_ask = || PeerMsg::MemberAsk { group: g8, ctx: 1 };
        let fwd = |hops, frame| PeerMsg::Forward { origin, addr: "far:70".into(), hops, frame: Box::new(frame) };

        // 1. Non-member front door (node 4) with all 3 members [1, 2, 3] up:
        // repeated forwards probe every member round-robin instead of pinning to members[0],
        // while leaving `routing.target(g8)` untouched for local traffic.
        let mut door = Node::new(config(4), 1);
        let mut s = sink();
        door.control(ToEngine::Members { dc: DcId(1), group: g8, voters: vec![nid(1), nid(2), nid(3)] }, &mut s);
        door.routing.set_leader(g8, nid(1));
        let mut got = Vec::new();
        for frame in [deliveries(), drain_q(), standby(), member_ask()] {
            s.peer.clear();
            door.peer_msg(origin, fwd(0, frame), &mut s);
            assert_eq!(s.peer.len(), 1, "expected single forwarded frame: {:?}", s.peer);
            assert!(matches!(&s.peer[0].1, PeerMsg::Forward { hops: 1, .. }));
            got.push(s.peer[0].0);
        }
        assert_eq!(got, vec![nid(1), nid(2), nid(3), nid(1)], "non-member front door must probe all members");
        assert_eq!(door.routing.target(g8), Some(nid(1)), "forwarding must not disturb local routing.target");

        // 2. Member without a Raft leader (node 1) whose `routing.target(g8)` is itself:
        // skips self (and `from`) instead of rejecting with NotHere / dropping.
        let mut m1 = Node::new(config(1), 1);
        s.peer.clear();
        m1.control(ToEngine::Members { dc: DcId(1), group: g8, voters: vec![nid(1), nid(2), nid(3)] }, &mut s);
        assert_eq!(m1.routing.target(g8), Some(nid(1)));
        let mut hop1 = Vec::new();
        for frame in [deliveries(), drain_q(), standby(), member_ask()] {
            s.peer.clear();
            m1.peer_msg(origin, fwd(0, frame), &mut s);
            assert_eq!(s.peer.len(), 1, "member without leader must forward past self: {:?}", s.peer);
            assert!(matches!(&s.peer[0].1, PeerMsg::Forward { hops: 1, .. }));
            hop1.push(s.peer[0].0);
        }
        assert_eq!(hop1, vec![nid(2), nid(3), nid(2), nid(3)], "member skips self and alternates across peers");

        // Received at hop 1 from member 2: skips both self (1) and `from` (2) -> forwards to 3.
        s.peer.clear();
        m1.peer_msg(nid(2), fwd(1, deliveries()), &mut s);
        assert_eq!(s.peer, vec![(nid(3), fwd(2, deliveries()))], "must skip self and sender to reach member 3");

        // 3. Down target followed by `from` on a front door: skips BOTH in one call.
        let mut door2 = Node::new(config(4), 1);
        let mut s2 = sink();
        door2.control(ToEngine::Members { dc: DcId(1), group: g8, voters: vec![nid(1), nid(2), nid(3)] }, &mut s2);
        door2.control(ToEngine::PeerAddr { node: nid(1), addr: "h:1".into() }, &mut s2);
        s2.peer.push((nid(1), standby()));
        door2.flush(&mut s2);
        let tok = s2
            .out
            .iter()
            .find_map(|o| if let Output::Connect { token, .. } = o { Some(*token) } else { None })
            .expect("connect to nid(1)");
        run(&mut door2, Input::ConnectFailed { token: tok });
        assert!(door2.peers.is_down(nid(1)));

        s2.peer.clear();
        door2.peer_msg(nid(2), fwd(1, deliveries()), &mut s2);
        assert_eq!(s2.peer, vec![(nid(3), fwd(2, deliveries()))], "must skip down nid(1) and sender nid(2) to reach nid(3)");

        // Respects FORWARD_HOPS_MAX.
        s2.peer.clear();
        door2.peer_msg(nid(2), fwd(FORWARD_HOPS_MAX, deliveries()), &mut s2);
        assert_eq!(s2.peer, vec![(origin, PeerMsg::NotHere { stream })]);
    }

    /// Cross-DC `Forward` skips same-DC peers marked gone via `PeerGone` or
    /// `close_idle` expiry instead of blackholing frames into `Peers::send`,
    /// resumes routing to them once `PeerAddr` returns, prefers a temporarily
    /// down peer over a gone one on fallback, and immediately replies
    /// `NotHere`/`Restored`/`Located` when no non-gone target exists.
    #[test]
    fn forwarded_skips_gone_peers_and_refuses_when_none_live() {
        let g8 = GroupId::in_dc(DcId(1), 8).unwrap();
        let g9 = GroupId::in_dc(DcId(1), 9).unwrap();
        let g77 = GroupId::in_dc(DcId(7), 77).unwrap();
        let origin = far(DcId(7), 70);
        let stream = StreamKey { src_dc: DcId(7), src_group: g77, dst_dc: DcId(1), dst_group: g8 };
        let deliveries = || PeerMsg::Deliveries {
            stream,
            acked: StreamSeq(0),
            epoch: 0,
            bases: Vec::new(),
            entries: Vec::new(),
            skipped: Vec::new(),
            restores: Vec::new(),
        };
        let drain_q = || PeerMsg::DrainQuery { group: g8, unit: MoveUnit::VShard(VShardId(4)), asker: g77, ctx: 1 };
        let standby = || PeerMsg::Standby { group: g8 };
        let member_ask = || PeerMsg::MemberAsk { group: g8, ctx: 1 };
        let fwd = |hops, frame| PeerMsg::Forward { origin, addr: "far:70".into(), hops, frame: Box::new(frame) };

        // 1. 3-voter group [1, 2, 3] on front door 4: nid(1) fails connect, then
        // leaves via PeerGone. Forwards must skip nid(1) and only hit [2, 3].
        let mut door = Node::new(config(4), 1);
        let mut s = sink();
        door.control(ToEngine::Members { dc: DcId(1), group: g8, voters: vec![nid(1), nid(2), nid(3)] }, &mut s);
        door.control(ToEngine::PeerAddr { node: nid(1), addr: "h:1".into() }, &mut s);
        s.peer.push((nid(1), standby()));
        door.flush(&mut s);
        let tok = s
            .out
            .iter()
            .find_map(|o| if let Output::Connect { token, .. } = o { Some(*token) } else { None })
            .expect("connect to nid(1)");
        run(&mut door, Input::ConnectFailed { token: tok });
        assert!(door.peers.is_down(nid(1)));
        door.control(ToEngine::PeerGone { node: nid(1) }, &mut s);
        assert!(door.peers.is_down(nid(1)), "PeerGone must keep nid(1) down");

        let mut got = Vec::new();
        for frame in [deliveries(), drain_q(), standby(), member_ask()] {
            s.peer.clear();
            door.peer_msg(origin, fwd(0, frame), &mut s);
            assert_eq!(s.peer.len(), 1, "expected single forwarded frame: {:?}", s.peer);
            assert!(matches!(&s.peer[0].1, PeerMsg::Forward { hops: 1, .. }));
            got.push(s.peer[0].0);
        }
        assert_eq!(got, vec![nid(2), nid(3), nid(2), nid(3)], "must skip gone nid(1)");

        // Returning peer via PeerAddr re-enters forward rotation.
        door.control(ToEngine::PeerAddr { node: nid(1), addr: "h:1b".into() }, &mut s);
        assert!(!door.peers.is_down(nid(1)));
        s.peer.clear();
        door.peer_msg(origin, fwd(0, deliveries()), &mut s);
        assert_eq!(s.peer, vec![(nid(1), fwd(1, deliveries()))], "returning peer must re-enter rotation");

        // 2. 3-voter group [1, 2, 3] at hop 1 on member 3 from member 2, with nid(1)
        // gone: no usable target remains, so Deliveries must get NotHere immediately
        // instead of forwarding into gone nid(1) to be silently dropped.
        let mut m3 = Node::new(config(3), 1);
        let mut s3 = sink();
        m3.control(ToEngine::Members { dc: DcId(1), group: g8, voters: vec![nid(1), nid(2), nid(3)] }, &mut s3);
        m3.control(ToEngine::PeerGone { node: nid(1) }, &mut s3);
        s3.peer.clear();
        m3.peer_msg(nid(2), fwd(1, deliveries()), &mut s3);
        assert_eq!(s3.peer, vec![(origin, PeerMsg::NotHere { stream })], "must refuse instead of blackholing to gone peer");

        // 3. 1-voter group [1] on front door 4 after PeerGone(1): replies NotHere
        // before restore, and Restored / Located immediately once restored.
        let mut one = Node::new(config(4), 1);
        let mut s1 = sink();
        one.control(ToEngine::Members { dc: DcId(1), group: g8, voters: vec![nid(1)] }, &mut s1);
        one.control(ToEngine::PeerGone { node: nid(1) }, &mut s1);
        s1.peer.clear();
        one.peer_msg(origin, fwd(0, deliveries()), &mut s1);
        assert_eq!(s1.peer, vec![(origin, PeerMsg::NotHere { stream })], "dead 1-voter group must reply NotHere");

        one.routing.set_restored(g8, g9);
        let restores = vec![Restore { from: g8, to: g9 }];
        s1.peer.clear();
        one.peer_msg(origin, fwd(0, deliveries()), &mut s1);
        assert_eq!(s1.peer, vec![(origin, PeerMsg::Restored { stream, restores: restores.clone() })]);
        s1.peer.clear();
        one.peer_msg(origin, fwd(0, drain_q()), &mut s1);
        assert_eq!(s1.peer, vec![(origin, PeerMsg::Located { asker: g77, dc: DcId(1), owners: Vec::new(), restores })]);

        // 4. Fallback prefers a temporarily down peer (nid(2)) over a gone peer
        // (nid(1)) when nid(3) is `from`.
        let mut fb = Node::new(config(4), 1);
        let mut sf = sink();
        fb.control(ToEngine::Members { dc: DcId(1), group: g8, voters: vec![nid(1), nid(2), nid(3)] }, &mut sf);
        fb.control(ToEngine::PeerGone { node: nid(1) }, &mut sf);
        fb.control(ToEngine::PeerAddr { node: nid(2), addr: "h:2".into() }, &mut sf);
        sf.peer.push((nid(2), standby()));
        fb.flush(&mut sf);
        let tok2 = sf
            .out
            .iter()
            .find_map(|o| if let Output::Connect { token, .. } = o { Some(*token) } else { None })
            .expect("connect to nid(2)");
        run(&mut fb, Input::ConnectFailed { token: tok2 });
        assert!(fb.peers.is_down(nid(1)) && fb.peers.is_down(nid(2)));
        sf.peer.clear();
        fb.peer_msg(nid(3), fwd(1, deliveries()), &mut sf);
        assert_eq!(sf.peer, vec![(nid(2), fwd(2, deliveries()))], "fallback must pick temporarily down peer, never gone peer");

        // 5. Startup address-less dead voter evicted by close_idle is also skipped.
        let mut idle = Node::new(config(4), 1);
        let mut si = sink();
        idle.control(ToEngine::Members { dc: DcId(1), group: g8, voters: vec![nid(1), nid(2), nid(3)] }, &mut si);
        si.peer.push((nid(1), standby()));
        idle.flush(&mut si);
        let mut si_late = Sink::new(Mono(10_000 * 1_000_000), 0, 2_000_000);
        idle.peers.close_idle(&mut si_late);
        assert!(idle.peers.is_down(nid(1)));
        let mut idle_got = Vec::new();
        for frame in [deliveries(), drain_q(), standby()] {
            si_late.peer.clear();
            idle.peer_msg(origin, fwd(0, frame), &mut si_late);
            assert_eq!(si_late.peer.len(), 1);
            idle_got.push(si_late.peer[0].0);
        }
        assert_eq!(idle_got, vec![nid(2), nid(3), nid(2)], "close_idle-evicted peer must be skipped");
    }
}
