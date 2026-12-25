//! The interface between the core and an engine.
//!
//! The core is generic over one `Engine` per process: every call is static
//! dispatch, monomorphized once in the binary, with no `dyn` on any path.
//! This holds the parts the node and the group shell use so far: where a
//! request goes and what it costs, the outbox item, the apply effects'
//! engine parts; the rest comes with the shell steps (S5b, S5c).

use crate::cmd::{Batch, CarriedRun, DeliveryAck, IndexMerge, LogCmd, RunRef};
use crate::request::ClientRequest;
use crate::cold::FileId;
use crate::control::BlockLimits;
use crate::{Key, GroupId, LogIndex, LogTime, MapEpoch, MoveUnit, NodeId, StreamSeq};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::io::{self, Read};

/// One engine: what its requests, replies and log commands are, and how the
/// core routes and admits its requests.
pub trait Engine: Sized + 'static {
    /// The engine's name in stats lines.
    const NAME: &'static str;
    /// The client wire version: bumped by the engine whenever the encoding
    /// of its requests, replies or pushes changes. 0: the engine has none,
    /// and needs no `CoreRequest::Hello`. Otherwise a client connection
    /// must send a `Hello` of this version before anything but the feed
    /// requests (`ReadFeed`, `FeedInfo`: feed records carry their own
    /// format version, and a feed relay reads no engine message).
    const WIRE_VERSION: u32 = 0;
    /// The engine's release, as the `Hello` answer names it ("" if none).
    const RELEASE: &'static str = "";
    /// Client requests the engine answers, the core's included (`ClientRequest`).
    type Request: ClientRequest;
    /// Its replies.
    type Reply;
    /// Its log commands, the core's included (`LogCmd`); a destination's
    /// acknowledgement and a finished reindex job (`IndexMerge`, the
    /// helper's answer to the leader's cold jobs) are among them.
    type Cmd: LogCmd + From<DeliveryAck<Self::Item>> + From<IndexMerge>;
    /// What one unit sends another through a delivery stream.
    type Item: Item;
    /// What apply tells the leader's read cache, in apply order.
    type CacheEvent;
    /// What apply pushes to subscribed clients.
    type Push;

    /// Where a request goes. O(1), no allocation: reads one field.
    fn route(req: &Self::Request) -> Route;

    /// How admission treats a request. O(1), no allocation.
    fn cost(req: &Self::Request) -> Cost;

    /// How the node counts a reply (its stats, the load generator's
    /// waits). O(1), no allocation.
    fn reply_class(reply: &Self::Reply) -> ReplyClass;

    /// The file-name word of a key kind the engine knows (`None`: the
    /// node writes `kind<n>`).
    fn kind_name(kind: u8) -> Option<&'static str>;
}

/// What a reply is, as the node counts it (`Engine::reply_class`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplyClass {
    /// A success.
    Ok,
    /// Refused for load: ask again after `ms`.
    RetryLater {
        /// The suggested wait.
        ms: u32,
    },
    /// Any other error.
    Err,
}

/// Which of its engine's timers the leader asks for (`LeaderEngine::due`):
/// the leader paces each kind, the engine says which timers are of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pace {
    /// Timers that must fire: asked every tick unless the pipeline or
    /// memory is at its limit. The leader keeps each step in flight once,
    /// by its `TimerId`, until its command applies, it answers nothing or
    /// its reads fail.
    Tick,
    /// Optional repairs: one pass every second, once the last pass's reads
    /// are done. Not kept in flight: a repeated one is a no-op at apply.
    Pass,
}

/// One engine timer: its unit, the engine's kind of timer and an id
/// within the kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TimerId {
    /// The unit it fires in.
    pub key: Key,
    /// The engine's kind of timer.
    pub kind: u8,
    /// Which timer of the kind in the unit (0 if a unit has one).
    pub id: u64,
}

/// Where a request goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Route {
    /// To the group serving this key's vshard.
    Key(Key),
    /// To this group (change-stream reads and cursors).
    Group(GroupId),
    /// Nowhere: answered `Invalid` with this reason.
    Invalid(&'static str),
}

/// How admission treats a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cost {
    /// Proposed through the log (write admission), or answered from the
    /// state (read lanes).
    pub write: bool,
}

/// An engine's outbox item. The shell keeps, spills and sends it without
/// looking inside; it only asks how much memory it holds.
pub trait Item: Clone + Debug + Eq {
    /// Heap bytes the item holds, for the state's outbox RAM tally. O(1).
    fn heap_bytes(&self) -> usize;
    /// Payload bytes a node keeps for it in a send or receive queue (the
    /// queue's byte limits and RAM line). O(1).
    fn queue_bytes(&self) -> usize;
    // CONTRACT: added (merged sends).
    /// A key for items that only the newest one counts of: within one
    /// frame to one destination stream, of the entries for the same
    /// destination key with the same `Some(key)`, only the newest carries
    /// its item; the older ones go as skipped sequences, which the
    /// destination consumes without its engine (`StreamEpoch::Skip`).
    /// Only for items whose effect a newer one with the same key fully
    /// replaces: a merge is not replicated, and a frame sent again after
    /// a leader change may carry them all. `None` (the default): never
    /// merged; a frame with no keyed entry costs one call per entry. O(1).
    #[inline]
    fn merge_key(&self) -> Option<u64> {
        None
    }
}

/// One outbox entry of a delivery stream: its place, its destination key
/// and the engine's item.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamEntry<I> {
    /// Sequence in the stream.
    pub seq: StreamSeq,
    /// Destination key.
    pub key: Key,
    /// What to do there.
    pub item: I,
    // CONTRACT: added (order after a bounce).
    /// Set on the first entry for its key among the bounced entries a
    /// requeue puts back, once every earlier entry for the key on its
    /// stream was consumed. The destination bounces every entry for a key
    /// after one of them bounced, until an entry with this set arrives: so
    /// no later entry overtakes it.
    pub unblocks: bool,
}

/// An error the core answers with itself: a shared command refused, a
/// unit not served here, or a request the node refuses before the engine
/// sees it. The engine's reply carries it (`ShellEngine::core_reply` in
/// plinth-state).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CoreError {
    /// This member is not the leader; retry at `hint` if given.
    NotLeader {
        /// Likely leader.
        hint: Option<NodeId>,
    },
    // CONTRACT: added (spare copies, plinth 1.5).
    /// A read sent to a follower that keeps no copy of the group's state:
    /// its followers apply with spare time, and only `copy` (one voter,
    /// `config::spare_holder`) keeps one. Send the group's reads to
    /// `leader` and `copy`.
    NoCopy {
        /// The group's leader.
        leader: NodeId,
        /// The voter that keeps the copy.
        copy: NodeId,
    },
    /// The member is loading state.
    NotReady,
    /// The unit is not served by this group; refresh the map (at least `epoch`).
    Moved {
        /// Map epoch the server knows.
        epoch: MapEpoch,
    },
    /// The unit's home is another DC.
    WrongDc,
    /// Overloaded; retry after this many milliseconds.
    RetryLater {
        /// Suggested wait.
        ms: u32,
    },
    /// The named thing does not exist.
    NotFound,
    /// The command breaks a limit or is malformed.
    Invalid(String),
}

/// What a shared command answers: done, or an error.
pub type CoreReply = Result<(), CoreError>;

/// A successful answer to a request the node serves itself
/// (`CoreRequest`), turned into the engine's reply by
/// `ShellEngine::core_answer` in plinth-state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CoreAnswer<C> {
    /// `Hello`: the engine's wire version and release (`Engine`). The
    /// connection may send other requests only if `wire` is the one the
    /// client sent.
    Hello {
        /// The engine's `Engine::WIRE_VERSION`.
        wire: u32,
        /// The engine's `Engine::RELEASE`.
        release: String,
    },
    /// `Subscribe`, `Unsubscribe`, `SubscribeLed`: done; the groups this engine does not
    /// lead were not subscribed, each with the leader known here.
    Subscribed {
        /// Groups not led here, with a likely leader.
        not_leader: Vec<(GroupId, Option<NodeId>)>,
    },
    /// `ReadLog`: committed batches in index order.
    Log {
        /// Committed batches in index order, without the commands the
        /// change stream hides (`LogCmd::in_change_stream`). Entries that
        /// are not batches are skipped.
        entries: Vec<(LogIndex, Batch<C>)>,
        /// The last entry read, for the next request.
        last: crate::feed::FeedMark,
        /// True if the log cannot go on after the entry asked for: that one was
        /// trimmed, or it is not in this log (the group lost its newest writes
        /// or was restored from before them). `last` is then where the log
        /// begins; the consumer reads the state anew and goes on from there.
        trimmed: bool,
    },
    /// `ReadFeed`: per group, its records, a redirect or a rewind.
    Feed {
        /// Groups led here with their records (possibly none). A chunk that
        /// neither moves the reader nor is at the end cannot be read now:
        /// ask that group again later. A group in no list had no room in
        /// the answer: ask it again.
        chunks: Vec<crate::feed::FeedChunk>,
        /// Groups not led here, with a likely leader.
        not_leader: Vec<(GroupId, Option<NodeId>)>,
        /// Groups whose feed went back (`crate::feed::FeedRewound`).
        rewound: Vec<crate::feed::FeedRewound>,
    },
    /// `FeedInfo`: per group led here, what a feed relay needs.
    FeedInfo {
        /// Groups led here.
        infos: Vec<crate::feed::FeedInfo>,
        /// Groups not led here, with a likely leader.
        not_leader: Vec<(GroupId, Option<NodeId>)>,
    },
}

/// A block build that finished (`EngineFiles::build`): where its head
/// region is in the file being written, the sealed page bytes written
/// before it, and per file of the group the old pages it no longer refers
/// to (sorted).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockDone {
    /// Offset of the head region.
    pub offset: u64,
    /// Length of the head region.
    pub len: u64,
    /// Bytes of the sealed pages written before it.
    pub sealed: u64,
    /// Per file of the group (sorted): old page bytes no longer referred to.
    pub freed: Vec<(FileId, u64)>,
}

/// What one unit of an export reads besides the export itself
/// (`EngineFiles::export_files`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnitFiles {
    /// The unit.
    pub key: Key,
    /// Its live block files: the one holding its head and those holding
    /// its sealed pages (sorted).
    pub blocks: Vec<FileId>,
    /// The warm segments of its slice runs, as (group that wrote it,
    /// segment index) (sorted).
    pub segments: Vec<(GroupId, LogIndex)>,
}

/// Root of the etcd keys of an engine that names none of its own.
pub const DEFAULT_ETCD_ROOT: &str = "/plinth/";

/// The engine's file code the helper runs: block builds and carries, the
/// block file trailer and check, an export's files and the snapshot's side
/// part. Static, no `self`: the helper is generic over it. Its values may
/// cross the helper's await points, so they are `Send`.
pub trait EngineFiles: 'static {
    /// Root of the deployment's etcd keys (`/name/`).
    const ETCD_ROOT: &'static str = DEFAULT_ETCD_ROOT;
    /// A unit's old block: its file, where its head region starts there,
    /// and the region's bytes.
    type Old<'a>: Send;
    /// What one build folds: the group, the old block, the slice runs, the
    /// files being drained and the builder's limits.
    type Input<'a>: Send;
    /// A read a build asks for (`need_range`).
    type Need: Ord + Send;
    /// What one build call did (`built`).
    type Built: Send;

    /// The old block at `at` in `file`, its head region `region`.
    fn old_block(file: FileId, at: u64, region: &[u8]) -> Self::Old<'_>;
    /// One build's input.
    fn input<'a>(group: GroupId, old: Option<Self::Old<'a>>, runs: &'a [Vec<u8>], drain: &'a [LogIndex], limits: BlockLimits) -> Self::Input<'a>;
    /// The read `need` names: path under the data directory, offset, length.
    fn need_range(need: &Self::Need) -> (&str, u64, u64);
    /// Build a unit's block into `out` from `input` and the reads `got` so
    /// far. Bytes taken over as they are must be checked first: the new
    /// file's checksum would cover up damage for good. A failed build has
    /// the files it read checked and healed, and is made again later.
    fn build(input: &Self::Input<'_>, got: &BTreeMap<Self::Need, Vec<u8>>, out: &mut Vec<u8>) -> Result<Self::Built, String>;
    /// A build's outcome: done, or the reads to make before calling again.
    fn built(built: Self::Built) -> Result<BlockDone, Vec<Self::Need>>;
    /// The record slice run `run` (its bytes `bytes`) needs to be carried,
    /// if any.
    fn run_record(run: &RunRef, bytes: &[u8]) -> Result<Option<Self::Need>, String>;
    /// Append a slice run's record, then the run, to `out` as they are,
    /// after a check of every byte of both (see `build`).
    fn carry_run(run: &[u8], record: Option<&[u8]>, out: &mut Vec<u8>) -> Result<CarriedRun, String>;
    /// For a carried run: the read of its record where it was written, and
    /// the read of its copy that replaces it.
    fn carried_record(run: &RunRef) -> Option<(Self::Need, Self::Need)>;
    /// Append the block file's trailer to `out`; the file's length and CRC.
    fn finish_file(out: &mut Vec<u8>) -> (u64, u32);
    /// Check a whole block file.
    fn check_file(bytes: &[u8]) -> Result<(), String>;
    /// The files each unit of a whole export of `unit` reads, in unit order.
    fn export_files(unit: MoveUnit, export: &[u8]) -> Result<Vec<UnitFiles>, String>;
    /// Check a snapshot's side part whole; its snapshot's index and time.
    fn verify_side(file: &mut dyn Read) -> io::Result<(LogIndex, LogTime)>;
    // CONTRACT: added (RAM cache, owner Q14). Required: a default naming
    // no file would leave a draining file's keys out of RAM undrained.
    /// Call `f` for each block file of group `home` that a unit refers to:
    /// the files `Unit::cold_refs(home, ..)` names for it (each at least
    /// once). `unit` is the unit's bytes as its snapshot record holds them
    /// (`Unit::encode`). The helper finds the keys of a draining file out
    /// of a RAM cache's RAM with it (`FromEngine::DrainKeys`).
    fn unit_cold_files(home: GroupId, unit: &[u8], f: &mut dyn FnMut(FileId)) -> Result<(), String>;
}
