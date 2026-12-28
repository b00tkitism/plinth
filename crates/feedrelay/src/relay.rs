//! The relay's state machine.
//!
//! A consumer's ask names positions in several groups; each is a *part*,
//! resolved on its own, in this order:
//! 1. **Cache.** A position the leader gave the relay (`cache`): its
//!    records; at the followed end (below) the part waits.
//! 2. **History.** The group's info from its leader (`FeedInfo`), asked
//!    once and shared by every part: `FeedHistory::check` as the leader
//!    runs it. A lost position is answered rewound (`rewind_to`); one past
//!    the applied end goes to the leader, which knows its raft log.
//! 3. **Restore limit.** A position of a group this one was restored from
//!    reads that group's segments only below its restore point S
//!    (`FeedSource`): a segment named above S, or a record past S, ends
//!    it, and the part goes on at the next group of the history.
//! 4. **S3.** A segment named at or below `stored` (the newest snapshot
//!    verified in S3: every segment of the history at or below it is
//!    there) or, for an old group, at or below S, is read from S3 and
//!    scanned as the leader scans it (`plinth_node::scan`), sending only
//!    records the history holds. The next segment is the first S3 lists
//!    below that bound; past it, the next segment may exist only on the
//!    leader's disk, not uploaded yet. A segment S3 lost is the leader's
//!    to find: one that is not there when read, or that the header of the
//!    segment after it tells of (`Stop::Gap`). Bytes a scan
//!    found no feed record in (a stretch written with the feed off) are
//!    noted (`QuietSpans`) and fetched once, not at every ask, and past the
//!    end of a segment without one the part is answered the start of the
//!    next, so a long stretch is crossed a segment an ask. A position is
//!    read once for every part at it; what a read finds after its asks were
//!    answered is kept in the cache for the next. While S3 fails, or does
//!    not answer within `S3_WAIT_MS`, the leader, whose disk holds the
//!    segments of the last days, is asked for what no copy kept here holds
//!    (`S3`).
//! 5. **Leader.** Anything else is asked of the group's leader, at most
//!    one position per group and lane at a time (`Lane::Back`,
//!    `Lane::Slow`), and its answer is kept for every part at that position.
//!
//! A part the leader has nothing for waits; the relay then keeps one parked
//! ask per leader (`Lane::Tail`) at each followed group's end, and wakes
//! every waiting part when that end moves. Parts may wait at several
//! positions of a group (marks, which wake no reader, may follow its last
//! record): the followed end is the furthest, and nothing but marks lies
//! between an earlier one and it, as the leader said.
//!
//! **"At the end" is the leader's word**, and holds for the consumer asks
//! that had come before the leader was asked (`Span::at_end`). To a later
//! one it is old: records may have been written since. It holds for every
//! ask only while the tail ask follows that end (`Group::tail_ends`). Parts
//! that come to an end not known to be one wait for the leader's word: the
//! next tail ask only looks (`Group::look`), so the leader answers at once.
//!
//! **No part holds up another.** An ask is answered once a part of it has
//! something to say, or its wait is over, and the reads of the others had
//! `SETTLE_MS` to join in; for a group whose leader is not found it does
//! not wait at all (`PartState::Held`). A part without an answer stays where
//! it is, not at its end. A position whose read failed, or that its leader
//! cannot read now (it is answered unmoved and not at its end), is read
//! again only after a pause of its own (`Refused`), with others like it on a
//! connection of theirs (`Lane::Slow`): the leader may wait for S3 each time.
//!
//! **What invalidates.** A group's info and cache hold while its leader
//! leads in the same term and the connection to it lives (a leader's
//! applied entries are never lost while its process runs). Not-leader,
//! a rewind of the relay's own position, a lost connection, a record of a
//! newer term, or info of another term drop both (`Group::reset`); parts
//! in flight then start again from step 1.

use crate::cache::{key, Cache, Hit, Key, Span};
use plinth_core::feed::{FeedChunk, FeedFrom, FeedInfo, FeedPos, FeedRecords, FeedRewound, FEED_WAIT_MS_MAX};
use plinth_core::limits::{CLIENT_FRAME_MAX, SUBSCRIBE_GROUPS_MAX};
use plinth_core::{GroupId, LogIndex, NodeId};
use plinth_node::{scan, QuietSpans, Scanned, Stop, FEED_READ_MIN};
use plinth_state::feed::{FeedCheck, FeedHistory, FeedSource};
use plinth_wire::{FeedAnswer, FeedInfoAnswer, FeedRecordRef};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

/// Most record bytes in one answer (the leader's reply cap).
pub const REPLY_MAX: usize = CLIENT_FRAME_MAX - (64 << 10);
/// A group's end is followed this long after a part last waited there.
const TAIL_KEEP_MS: u64 = 2 * FEED_WAIT_MS_MAX as u64;
/// Longest restore chain followed from a group to the one serving it.
const CHAIN_MAX: usize = 64;
/// A group's info is asked again when a part needs more than its
/// `stored` and it is this old: S3 holds more once the leader verified a
/// newer snapshot.
pub const INFO_REFRESH_MS: u64 = 1_000;
/// After a failed upstream ask (no leader found, a lost node, a leader
/// not serving yet), a group's next ask waits this long, doubling with each
/// failure in a row up to `BACKOFF_MAX_MS`; so does the next read of a
/// position after the leader said "retry later", and the next of S3 after
/// one failed.
pub const BACKOFF_MIN_MS: u64 = 10;
/// The longest wait between a group's failed upstream asks, a position's
/// failed reads, or failed reads of S3.
pub const BACKOFF_MAX_MS: u64 = 1_000;
/// A listing or read of S3 without an answer for this long has failed: the
/// parts waiting for it are asked of the leader. (A download that is only
/// slow goes on, and serves the next read of its segment.)
pub const S3_WAIT_MS: u64 = 5_000;
/// An ask still held this long after its wait ended (no leader of any of
/// its groups answers) is answered "retry later", as a leader does.
pub const STUCK_MS: u64 = 30_000;
/// A node that has not answered an ask this long after its wait ended hangs.
/// Longer than `STUCK_MS`: a leader gives up what it waits for by then, and
/// answers.
pub const HUNG_MS: u64 = STUCK_MS + 5_000;
/// An ask with something to say waits this much longer for the reads of
/// its other parts, so an answer holds what comes together.
pub const SETTLE_MS: u64 = 50;
/// Bytes a group's part of a reply counts besides its records (the
/// leader's own count).
const PART_OVERHEAD: usize = 64;
/// Most S3 segments the relay keeps a span without feed records of
/// (`QuietSpans`).
const QUIET_SEGMENTS_MAX: usize = 4_096;
/// The window in which a read goes on past bytes without a feed record
/// (at least the consumer's share): there may be a whole segment of them.
const QUIET_WINDOW: usize = 256 << 10;
/// A list of waiting parts is checked for parts no ask holds any more, and
/// a group's refused positions for forgotten ones, whenever its length reaches a power of two from this one on.
const COMPACT_FROM: usize = 16;

/// Most reads that ask S3 at once: each is a connection and an open file, and
/// after an outage every group may be behind. The others wait for a place.
pub const S3_JOBS_MAX: usize = 32;

/// Relay settings.
#[derive(Clone, Debug)]
pub struct Config {
    /// Record bytes cached per group.
    pub cache_bytes: usize,
    /// Bytes cached for all groups together, with what the records take
    /// beside their own bytes: past it, the groups read longest ago lose
    /// theirs.
    pub cache_total: usize,
    /// Most consumer asks held at once (one per connection); more are
    /// answered "retry later".
    pub asks_max: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self { cache_bytes: 8 << 20, cache_total: 2 << 30, asks_max: 100_000 }
    }
}

/// A group as the cluster view names it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupView {
    /// The group.
    pub group: GroupId,
    /// Its voters (where its leader is looked for first).
    pub voters: Vec<NodeId>,
    /// The group it was restored as, if any: that group serves its feed.
    pub restored_as: Option<GroupId>,
}

/// Which of the relay's connections to a leader a feed ask goes on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Lane {
    /// Parked asks at the followed groups' ends: tail `k` follows the
    /// `k`-th `SUBSCRIBE_GROUPS_MAX` of the node's followed groups (an
    /// engine keeps one ask per connection, of at most that many groups).
    Tail(u32),
    /// Positions neither the cache nor S3 answers, asked at once.
    Back,
    /// Those of them the leader could not read when last asked: it may wait
    /// for S3 again, and holds up only others like them.
    Slow,
}

/// Why an upstream ask got no answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Upstream {
    /// The engine said "retry later" (or is not ready).
    Retry,
    /// The connection went.
    Lost,
}

/// A consumer's answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer {
    /// The leader's `ReadFeed` answer.
    Feed(FeedAnswer),
    /// "Retry later".
    Retry,
}

/// What the relay is told.
#[derive(Clone, Debug)]
pub enum In {
    /// A consumer's `ReadFeed` (a new one on a connection answers the
    /// connection's held one).
    Ask {
        /// Consumer connection.
        conn: u64,
        /// Its frame id.
        id: u64,
        /// Positions.
        from: Vec<FeedFrom>,
        /// Longest wait.
        wait_ms: u32,
        /// Reply size cap.
        max_bytes: u32,
    },
    /// A consumer connection closed.
    Closed {
        /// Connection.
        conn: u64,
    },
    /// A leader answered `Out::Read`.
    Read {
        /// The ask's id.
        ask: u64,
        /// The answer.
        result: Result<FeedAnswer, Upstream>,
    },
    /// A node answered `Out::Info`.
    Info {
        /// The ask's id.
        ask: u64,
        /// The answer.
        result: Result<FeedInfoAnswer, Upstream>,
    },
    /// The connection to a node went: its info and asks are gone.
    NodeLost {
        /// Node.
        node: NodeId,
    },
    /// `Out::Fetch` finished: the bytes (fewer at the object's end), or
    /// `None` if S3 has no such object, or was not to be asked and no copy is
    /// kept.
    Fetched {
        /// Request.
        req: u64,
        /// S3 was asked: the result is its answer. (Not if a kept copy of
        /// the segment was read.)
        asked: bool,
        /// Bytes.
        result: Result<Option<Vec<u8>>, String>,
    },
    /// `Out::List` finished.
    Listed {
        /// Request.
        req: u64,
        /// The first segment found.
        result: Result<Option<LogIndex>, String>,
    },
    /// The cluster's groups (the whole set).
    Groups(Vec<GroupView>),
    /// Time passed (waits end).
    Tick,
}

/// What the relay asks to be done.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Out {
    /// Answer a consumer's ask.
    Answer {
        /// Connection.
        conn: u64,
        /// Frame id.
        id: u64,
        /// The answer.
        answer: Answer,
    },
    /// Send `ReadFeed` to `node` on `lane` (a new ask on a lane answers
    /// the lane's held one); answer with `In::Read`.
    Read {
        /// Ask id.
        ask: u64,
        /// Node.
        node: NodeId,
        /// Lane.
        lane: Lane,
        /// Positions, one per group.
        from: Vec<FeedFrom>,
        /// Longest wait.
        wait_ms: u32,
    },
    /// Send `FeedInfo` to `node`; answer with `In::Info`.
    Info {
        /// Ask id.
        ask: u64,
        /// Node.
        node: NodeId,
        /// Groups.
        groups: Vec<GroupId>,
    },
    /// Read `len` bytes at `offset` of `owner`'s warm segment `seg`, from a
    /// copy kept here or from S3.
    Fetch {
        /// Request.
        req: u64,
        /// S3 may be asked; if not, only a kept copy is read.
        ask: bool,
        /// The group that wrote it.
        owner: GroupId,
        /// Segment.
        seg: LogIndex,
        /// Offset.
        offset: u64,
        /// Length.
        len: u32,
    },
    /// The first warm segment of `owner` in S3 after `after` and below
    /// `below`.
    List {
        /// Request.
        req: u64,
        /// The group that wrote them.
        owner: GroupId,
        /// Exclusive lower bound.
        after: LogIndex,
        /// Exclusive upper bound.
        below: LogIndex,
    },
}

/// Counters.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// Parts answered from the cache.
    pub cache: u64,
    /// S3 reads that answered a position with records, or past marks.
    pub s3: u64,
    /// Parts rewound by the relay's own history check.
    pub rewound: u64,
    /// Positions sent to leaders, per lane.
    pub back_positions: u64,
    /// Tail positions sent to leaders.
    pub tail_positions: u64,
    /// Info asks sent.
    pub infos: u64,
    /// Group resets (info and cache dropped).
    pub resets: u64,
    /// Upstream asks and S3 reads that failed (each starts a backoff of the
    /// group or the position).
    pub failures: u64,
    /// Asks answered "retry later" because they were stuck.
    pub stuck: u64,
}

/// A group's info from its leader.
struct Info {
    /// When it came.
    at: u64,
    node: NodeId,
    term: u64,
    applied: LogIndex,
    stored: LogIndex,
    history: FeedHistory,
}

/// A part: an ask's position in one group, by connection, the ask's
/// generation on it and its index.
type PartId = (u64, u64, usize);

/// Whether S3 answers. After a failure it is left alone for a while
/// (`backoff`), then one read tries it: it is used again once it answers one.
#[derive(Default)]
struct S3 {
    /// Failures since it last answered.
    fails: u32,
    /// Until then the leaders are asked in its place.
    until: u64,
}

/// Whether a job may ask S3.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Use {
    /// It answers.
    Yes,
    /// It failed before: this job is the one that tries it.
    Try,
    /// No: only copies kept here are read, and the rest is the leader's.
    No,
}

impl S3 {
    /// Whether a job that begins now may ask S3. If S3 failed before, the job
    /// is the one that tries it, and the others leave it alone until that ends.
    fn usable(&mut self, now: u64) -> Use {
        if self.fails == 0 {
            return Use::Yes;
        }
        if now < self.until {
            return Use::No;
        }
        self.until = now + S3_WAIT_MS;
        Use::Try
    }

    /// The job that was to try S3 did not ask it: the next may.
    fn untried(&mut self, now: u64) {
        self.until = now;
    }

    fn failed(&mut self, now: u64) {
        self.until = now + backoff(self.fails);
        self.fails = self.fails.saturating_add(1);
    }
}

/// A position whose last read failed: the leader said "retry later".
#[derive(Default)]
struct Refused {
    /// How often in a row.
    fails: u32,
    /// Until then its parts are answered "retry later" without a read.
    until: u64,
}

#[derive(Default)]
struct Group {
    voters: Vec<NodeId>,
    restored_as: Option<GroupId>,
    leader: Option<NodeId>,
    info: Option<Info>,
    /// The node asked for the info and not heard from yet.
    info_at: Option<NodeId>,
    /// Bumped by every reset: work begun before it starts again.
    epoch: u64,
    cache: Option<Cache>,
    /// When a consumer last read from it.
    read_at: u64,
    /// Where the relay follows the group's end, and until when (`tick`).
    tail: Option<FeedPos>,
    /// Bumped whenever the followed end drops or moves to another node: a
    /// stale tail reply from an earlier follow cannot confirm `tail_ends`.
    tail_gen: u64,
    /// The answer to a tail ask said that nothing is written after `tail`,
    /// and it is asked there again since: what comes next is heard of.
    tail_ends: bool,
    /// Parts at `tail` wait to hear whether it is an end.
    look: bool,
    tail_until: u64,
    /// Positions to ask the leader, oldest first, with the parts waiting.
    back: Vec<(FeedFrom, Vec<PartId>)>,
    /// Positions being read from S3 (`Job::asked`), with the parts waiting.
    reading: BTreeMap<Key, Vec<PartId>>,
    /// The node whose back queue this group is in (`Relay::back_q`).
    back_at: Option<NodeId>,
    /// Positions the leader could not read: one that fails again and again
    /// (a segment S3 lost) must not take the others' answers with it.
    refused: BTreeMap<Key, Refused>,
    /// Parts waiting for the info.
    want_info: Vec<PartId>,
    /// Parts waiting at the end.
    parked: Vec<PartId>,
    /// Upstream asks that failed in a row, and when the next may go.
    fails: u32,
    retry_at: u64,
    /// In `Relay::changed`: looked at by the next pump.
    changed: bool,
    /// The node whose tail asks hold this group's end (`Relay::tails`).
    tail_at: Option<NodeId>,
}

impl Group {
    /// Follow the group's end at `pos`; `ends`: that it is one is known
    /// to hold for every consumer ask.
    fn follow(&mut self, pos: FeedPos, ends: bool) {
        self.tail = Some(pos);
        self.tail_ends = ends;
        self.look = false;
    }

    /// An upstream ask failed: the next waits (`BACKOFF_MIN_MS`, doubling),
    /// and until then the group's end is not followed.
    fn failed(&mut self, now: u64, stats: &mut Stats) {
        self.tail_ends = false;
        self.retry_at = now + backoff(self.fails);
        self.fails = self.fails.saturating_add(1);
        stats.failures += 1;
    }

    /// The read of `pos` failed: the next waits, as after `failed`. A
    /// position nobody asked for since its wait ended is forgotten.
    fn refuse(&mut self, pos: &FeedPos, now: u64, stats: &mut Stats) {
        if self.refused.len() >= COMPACT_FROM && self.refused.len().is_power_of_two() {
            self.refused.retain(|_, r| r.until + BACKOFF_MAX_MS > now);
        }
        let r = self.refused.entry(key(pos)).or_default();
        r.until = now + backoff(r.fails);
        r.fails = r.fails.saturating_add(1);
        stats.failures += 1;
    }

    /// A part waiting for this group's leader: held if none is known to
    /// answer.
    fn waiting(&self) -> PartState {
        if self.fails > 0 { PartState::Held } else { PartState::Pending }
    }

    /// The leader answered: no wait.
    fn answered(&mut self) {
        self.fails = 0;
        self.retry_at = 0;
    }

    /// Drop what is known of the group. Returns every part waiting here, to
    /// resolve again.
    #[must_use]
    fn reset(&mut self, stats: &mut Stats) -> Vec<PartId> {
        self.info = None;
        self.info_at = None;
        self.epoch += 1;
        if let Some(c) = self.cache.as_mut() {
            c.clear();
        }
        self.tail = None;
        self.tail_ends = false;
        self.look = false;
        self.refused.clear();
        stats.resets += 1;
        self.take_waiting()
    }

    /// The oldest position to ask the leader on `lane`.
    fn next_back(&self, lane: Lane) -> Option<&FeedFrom> {
        let slow = lane == Lane::Slow;
        self.back.iter().map(|(from, _)| from).find(|from| self.refused.contains_key(&key(&from.pos)) == slow)
    }

    /// The position asked of the leader and the parts waiting for its
    /// answer, taken out.
    fn take_back(&mut self, pos: &FeedPos) -> Option<(FeedFrom, Vec<PartId>)> {
        let i = self.back.iter().position(|(f, _)| f.pos == *pos)?;
        Some(self.back.remove(i))
    }

    /// Every part waiting here, taken out to resolve again.
    fn take_waiting(&mut self) -> Vec<PartId> {
        let mut all = std::mem::take(&mut self.want_info);
        all.append(&mut self.parked);
        for (_, parts) in self.back.drain(..) {
            all.extend(parts);
        }
        all.extend(std::mem::take(&mut self.reading).into_values().flatten());
        all
    }
}

enum PartState {
    /// Being read, or its group's leader asked.
    Pending,
    /// Its group's last upstream ask failed: no leader may answer for long.
    Held,
    /// At its group's end.
    Parked,
    Done(PartOut),
}

enum PartOut {
    Chunk(FeedChunk),
    Rewound(FeedPos),
    NotLeader(Option<NodeId>),
    Retry,
}

struct AskState {
    gen: u64,
    id: u64,
    from: Vec<FeedFrom>,
    states: Vec<PartState>,
    wait_until: u64,
    /// When its first part was done.
    first_done: Option<u64>,
    budget: usize,
    /// The reply's size cap (at most `REPLY_MAX`).
    max_bytes: usize,
}

impl AskState {
    /// Whether it is answered now: a part has something to say, or the wait
    /// is over for the ones at their groups' ends, and no part still being
    /// read may join in soon (`SETTLE_MS`).
    fn ready(&self, now: u64) -> bool {
        let any = |state: fn(&PartState) -> bool| self.states.iter().any(state);
        let over = self.wait_until <= now;
        let due = self.states.is_empty() || any(|s| matches!(s, PartState::Done(_))) || (over && any(|s| matches!(s, PartState::Parked)));
        let since = self.first_done.map_or(self.wait_until, |t| t.min(self.wait_until));
        due && (since + SETTLE_MS <= now || !any(|s| matches!(s, PartState::Pending)))
    }
}

/// An S3 read in flight for the parts at a position (`Group::reading`).
struct Job {
    group: GroupId,
    /// The group's epoch and the time when it began.
    epoch: u64,
    began: u64,
    /// The S3 request in flight has failed if it is not answered by then.
    until: u64,
    s3: Use,
    /// It has one of the `S3_JOBS_MAX` places.
    placed: bool,
    /// The position the parts asked at.
    asked: FeedPos,
    /// Where the read is.
    pos: FeedPos,
    /// The file offset the window is read from: `pos.offset`, or past the
    /// frames an earlier window passed without a feed record
    /// (`Scanned::passed`), the consumer staying at `pos`.
    at: u64,
    src: FeedSource,
    /// Segments named below this were all stored in S3.
    below: LogIndex,
    /// Record bytes to send at most.
    budget: usize,
    /// Bytes asked for in the last window.
    window: usize,
    step: Step,
}

enum Step {
    /// Listing the segment after `pos.seg` (its trailer, a stale record, or segment 0).
    Next,
    /// Reading a window at `pos`.
    Window,
    /// Reading the records that hold the scan's attachments.
    Holes(Box<Scanned>),
}

/// A group's part of an upstream ask.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Asked {
    /// The group that serves the position.
    group: GroupId,
    pos: FeedPos,
    /// The group's epoch then: an answer to an ask from before a reset is
    /// dropped.
    epoch: u64,
    /// The group's followed end then: "at the end" to an ask from before it
    /// moved may be from before the records that moved it.
    tail: Option<FeedPos>,
    /// The group's `tail_gen` when this ask was sent.
    tail_gen: u64,
    /// The newest consumer ask then (`Relay::gens`): "at the end" holds for
    /// the asks up to it.
    asks: u64,
}

/// An upstream ask in flight.
struct Upstreaming {
    node: NodeId,
    lane: Option<Lane>,
    /// The groups asked.
    parts: Vec<Asked>,
    /// How long the leader may hold it.
    wait_ms: u32,
    /// Not answered by then: the node is taken for lost.
    until: u64,
}

impl Upstreaming {
    /// An ask sent at `now`. Its read parts are sorted by the group their
    /// position names, for `part`; info parts keep their requested order so
    /// deferred groups can be re-enqueued fairly.
    fn new(node: NodeId, lane: Option<Lane>, mut parts: Vec<Asked>, wait_ms: u32, now: u64) -> Self {
        if lane.is_some() {
            parts.sort_unstable_by_key(|a| a.pos.group);
        }
        Self { node, lane, parts, wait_ms, until: now + u64::from(wait_ms) + HUNG_MS }
    }

    /// The part asked at a position of `group` (one per group).
    fn part(&self, group: GroupId) -> Option<Asked> {
        let i = self.parts.binary_search_by_key(&group, |a| a.pos.group).ok()?;
        Some(self.parts[i])
    }
}

/// Fair FIFO queue of groups waiting for a node's `FeedInfo` lane, with
/// deduplication so each group is queued at most once per node.
#[derive(Default)]
struct InfoQueue {
    order: VecDeque<GroupId>,
    queued: BTreeSet<GroupId>,
}

impl InfoQueue {
    fn push_back(&mut self, g: GroupId) {
        if self.queued.insert(g) {
            self.order.push_back(g);
        }
    }

    fn push_front(&mut self, g: GroupId) {
        if self.queued.insert(g) {
            self.order.push_front(g);
        }
    }

    fn pop_front(&mut self) -> Option<GroupId> {
        let g = self.order.pop_front()?;
        self.queued.remove(&g);
        Some(g)
    }

    fn is_empty(&self) -> bool {
        self.order.is_empty()
    }
}

/// The relay.
pub struct Relay {
    cfg: Config,
    now: u64,
    groups: BTreeMap<GroupId, Group>,
    asks: HashMap<u64, AskState>,
    gens: u64,
    jobs: HashMap<u64, Job>,
    upstream: HashMap<u64, Upstreaming>,
    /// The ask in flight per node and lane, and per node for info.
    lanes: HashMap<(NodeId, Option<Lane>), u64>,
    next_req: u64,
    /// Asks touched by the current input: answered if they are done.
    touched: Vec<u64>,
    /// Groups whose upstream asks may have changed since the last pump:
    /// a pump looks only at these, and at the nodes below.
    changed: Vec<GroupId>,
    /// Per node, the groups waiting for its info lane, and for its back
    /// lane in the order they came.
    info_q: BTreeMap<NodeId, InfoQueue>,
    back_q: BTreeMap<NodeId, VecDeque<GroupId>>,
    /// Nodes with groups newly queued or a lane just freed.
    ready: BTreeSet<NodeId>,
    /// Per node, the followed ends its tail asks should hold.
    tails: BTreeMap<NodeId, BTreeMap<GroupId, FeedPos>>,
    /// Nodes whose tail asks are to be checked against `tails`.
    tails_changed: BTreeSet<NodeId>,
    /// Groups in their backoff, by when it ends.
    cooling: BTreeSet<(u64, GroupId)>,
    /// Spans of S3 segments a scan found no feed record in: a part there
    /// is fetched from the span's end. S3's segments never change, so a
    /// span holds across leaders and resets.
    quiet: QuietSpans,
    s3: S3,
    /// The jobs with a place at S3, and those that wait for one, in order.
    placed: usize,
    unplaced: VecDeque<Job>,
    /// Bytes cached since the caches were last measured (`trim`).
    fresh: usize,
    stats: Stats,
}

impl Relay {
    /// A relay with no groups yet.
    pub fn new(cfg: Config) -> Self {
        Self {
            cfg,
            now: 0,
            groups: BTreeMap::new(),
            asks: HashMap::new(),
            gens: 0,
            jobs: HashMap::new(),
            upstream: HashMap::new(),
            lanes: HashMap::new(),
            next_req: 1,
            touched: Vec::new(),
            changed: Vec::new(),
            info_q: BTreeMap::new(),
            back_q: BTreeMap::new(),
            ready: BTreeSet::new(),
            tails: BTreeMap::new(),
            tails_changed: BTreeSet::new(),
            cooling: BTreeSet::new(),
            quiet: QuietSpans::new(QUIET_SEGMENTS_MAX),
            s3: S3::default(),
            placed: 0,
            unplaced: VecDeque::new(),
            fresh: 0,
            stats: Stats::default(),
        }
    }

    /// Counters so far.
    pub fn stats(&self) -> &Stats {
        &self.stats
    }

    /// Asks held.
    pub fn asks(&self) -> usize {
        self.asks.len()
    }

    /// Parts held in the groups' waiting lists (for the info, at the end,
    /// for the leader, for S3), live or not yet dropped.
    pub fn waiting(&self) -> usize {
        self.groups.values().map(|g| g.want_info.len() + g.parked.len() + g.back.iter().map(|(_, p)| p).chain(g.reading.values()).map(Vec::len).sum::<usize>()).sum()
    }

    /// Bytes cached for every group (`Cache::held`).
    pub fn cached_bytes(&self) -> usize {
        self.groups.values().filter_map(|g| g.cache.as_ref()).map(Cache::held).sum()
    }

    /// Handle one input at `now_ms`, appending what to do to `out`.
    pub fn handle(&mut self, input: In, now_ms: u64, out: &mut Vec<Out>) {
        self.now = self.now.max(now_ms);
        match input {
            In::Ask { conn, id, from, wait_ms, max_bytes } => self.ask(conn, id, from, wait_ms, max_bytes, out),
            In::Closed { conn } => {
                self.asks.remove(&conn);
            }
            In::Read { ask, result } => self.read_done(ask, result, out),
            In::Info { ask, result } => self.info_done(ask, result, out),
            In::NodeLost { node } => self.node_lost(node, out),
            In::Fetched { req, asked, result } => self.fetched(req, asked, result, out),
            In::Listed { req, result } => self.listed(req, result, out),
            In::Groups(view) => self.set_groups(view, out),
            In::Tick => self.tick(out),
        }
        self.place(out);
        self.answer_done(out);
        self.pump(out);
        self.trim();
    }

    /// Hold no more than `cache_total`: every sixteenth of it cached, the
    /// caches are measured and those read longest ago emptied.
    fn trim(&mut self) {
        let step = self.cfg.cache_total / 16;
        if self.fresh <= step {
            return;
        }
        self.fresh = 0;
        let mut held: Vec<(u64, GroupId, usize)> = self.groups.iter().filter_map(|(g, grp)| Some((grp.read_at, *g, grp.cache.as_ref()?.held()))).collect();
        let mut sum: usize = held.iter().map(|(_, _, n)| n).sum();
        held.sort_unstable();
        for (_, g, n) in held {
            if sum <= self.cfg.cache_total - step {
                return;
            }
            self.groups.get_mut(&g).and_then(|grp| grp.cache.as_mut()).expect("measured").clear();
            sum -= n;
        }
    }

    // ----- consumers ------------------------------------------------------

    /// Time passed: waits end, S3 reads that hang are given up, stuck asks
    /// are answered "retry later", and the ends nobody waits at any more are no longer followed.
    fn tick(&mut self, out: &mut Vec<Out>) {
        let now = self.now;
        // An engine that hangs keeps its connection: the kernel answers for
        // it, and nothing else ends an ask there.
        let hung: BTreeSet<NodeId> = self.upstream.values().filter(|u| u.until <= now).map(|u| u.node).collect();
        for node in hung {
            self.node_lost(node, out);
        }
        let mut late: Vec<u64> = self.jobs.iter().filter(|(_, j)| j.until <= now).map(|(req, _)| *req).collect();
        late.sort_unstable();
        for job in late.into_iter().filter_map(|req| self.take_job(req)).collect::<Vec<_>>() {
            if self.job_valid(&job) {
                self.job_failed(job);
            }
        }
        let mut stuck: Vec<u64> = self.asks.iter().filter(|(_, a)| a.wait_until + STUCK_MS <= now).map(|(c, _)| *c).collect();
        stuck.sort_unstable();
        for conn in stuck {
            let a = self.asks.remove(&conn).expect("held");
            self.stats.stuck += 1;
            out.push(Out::Answer { conn, id: a.id, answer: Answer::Retry });
        }
        let due = self.asks.iter().filter(|(_, a)| a.wait_until <= now || a.first_done.is_some()).map(|(c, _)| *c);
        self.touched.extend(due);
        while let Some(&(at, g)) = self.cooling.first().filter(|(at, _)| *at <= now) {
            self.cooling.remove(&(at, g));
            self.mark(g);
        }
        let followed: Vec<GroupId> = self.tails.values().flat_map(|t| t.keys().copied()).collect();
        for g in followed {
            let Some(grp) = self.groups.get_mut(&g).filter(|grp| grp.tail_until <= now) else { continue };
            grp.parked.retain(|p| holds(&self.asks, *p));
            if grp.parked.is_empty() {
                grp.tail = None;
            } else {
                // Waits are shorter than `TAIL_KEEP_MS`: these wait for the
                // leader's word.
                grp.tail_until = now + TAIL_KEEP_MS;
            }
            self.mark(g);
        }
    }

    /// Group `g`'s upstream asks may have changed: the next pump looks.
    fn mark(&mut self, g: GroupId) {
        if let Some(grp) = self.groups.get_mut(&g).filter(|grp| !grp.changed) {
            grp.changed = true;
            self.changed.push(g);
        }
    }

    fn ask(&mut self, conn: u64, id: u64, from: Vec<FeedFrom>, wait_ms: u32, max_bytes: u32, out: &mut Vec<Out>) {
        if let Some(old) = self.asks.remove(&conn) {
            out.push(Out::Answer { conn, id: old.id, answer: finish(old) });
        }
        if self.asks.len() >= self.cfg.asks_max || from.len() > SUBSCRIBE_GROUPS_MAX {
            out.push(Out::Answer { conn, id, answer: Answer::Retry });
            return;
        }
        self.gens += 1;
        let gen = self.gens;
        let n = from.len().max(1);
        // The leader splits the reply between the groups the same way.
        let budget = (max_bytes as usize).min(REPLY_MAX) / n;
        let wait_until = self.now + u64::from(wait_ms.min(FEED_WAIT_MS_MAX));
        let states = from.iter().map(|_| PartState::Pending).collect();
        let max_bytes = (max_bytes as usize).min(REPLY_MAX);
        self.asks.insert(conn, AskState { gen, id, from, states, wait_until, first_done: None, budget: budget.max(FEED_READ_MIN), max_bytes });
        for i in 0..n.min(self.asks[&conn].from.len()) {
            self.resolve((conn, gen, i), out);
        }
        self.touched.push(conn);
    }

    /// Answer the touched asks that are ready.
    fn answer_done(&mut self, out: &mut Vec<Out>) {
        let mut touched = std::mem::take(&mut self.touched);
        touched.sort_unstable();
        touched.dedup();
        for conn in touched.drain(..) {
            if self.asks.get(&conn).is_some_and(|a| a.ready(self.now)) {
                let a = self.asks.remove(&conn).expect("held");
                out.push(Out::Answer { conn, id: a.id, answer: finish(a) });
            }
        }
        self.touched = touched;
    }

    fn part(&self, p: PartId) -> Option<(FeedFrom, usize)> {
        let a = self.asks.get(&p.0).filter(|a| a.gen == p.1)?;
        match a.states.get(p.2)? {
            PartState::Done(_) => None,
            _ => Some((a.from[p.2].clone(), a.budget)),
        }
    }

    fn settle(&mut self, p: PartId, state: PartState) {
        if let Some(a) = self.asks.get_mut(&p.0).filter(|a| a.gen == p.1) {
            if matches!(state, PartState::Done(_)) {
                a.first_done.get_or_insert(self.now);
            }
            a.states[p.2] = state;
            self.touched.push(p.0);
        }
    }

    fn done(&mut self, p: PartId, out: PartOut) {
        self.settle(p, PartState::Done(out));
    }

    /// The group that serves `g`'s positions: `g`, or the group it was
    /// restored as (followed along a chain).
    fn serving(&self, g: GroupId) -> Option<GroupId> {
        let mut at = g;
        for _ in 0..CHAIN_MAX {
            match self.groups.get(&at)?.restored_as {
                Some(next) => at = next,
                None => return Some(at),
            }
        }
        None
    }

    /// Resolve a part (see the module's steps).
    fn resolve(&mut self, p: PartId, out: &mut Vec<Out>) {
        let Some((from, budget)) = self.part(p) else { return };
        let pos = from.pos;
        let Some(sg) = self.serving(pos.group) else { return self.done(p, PartOut::NotLeader(None)) };
        self.mark(sg);
        let now = self.now;
        let cache_bytes = self.cfg.cache_bytes;
        let grp = self.groups.get_mut(&sg).expect("serving");
        grp.read_at = now;
        let cache = grp.cache.get_or_insert_with(|| Cache::new(cache_bytes));
        match cache.after(&pos, budget) {
            Some(Hit::Records(records, next, asks)) => {
                self.stats.cache += 1;
                let at_end = p.1 <= asks || (grp.tail == Some(next) && grp.tail_ends);
                return self.done(p, PartOut::Chunk(FeedChunk { group: pos.group, records, next, at_end }));
            }
            // Followed from here on: the tail ask gets what came since. Not
            // if the leader could not read it last: it is no end then, and
            // is asked alone until the leader says what it is.
            Some(Hit::AtEnd) if grp.tail.is_none() && !grp.refused.contains_key(&key(&pos)) => grp.follow(pos, false),
            _ => {}
        }
        if grp.tail == Some(pos) {
            grp.tail_until = now + TAIL_KEEP_MS;
            return self.park(sg, p, 0);
        }
        if grp.leader.is_none() {
            // No voter known: nobody to ask.
            return self.done(p, PartOut::Retry);
        }
        let Some(info) = grp.info.as_ref() else {
            wait_in(&mut grp.want_info, p, &self.asks);
            let state = grp.waiting();
            return self.settle(p, state);
        };
        if grp.refused.get(&key(&pos)).is_some_and(|r| r.until > now) {
            return self.done(p, PartOut::Retry);
        }
        let (history, applied) = (&info.history, info.applied);
        match history.check(sg, applied, &pos) {
            FeedCheck::Holds => {}
            FeedCheck::Ahead => return self.back(sg, from, p, now),
            FeedCheck::Lost | FeedCheck::Foreign => {
                let to = history.rewind_to(sg, applied, &from);
                self.stats.rewound += 1;
                return self.done(p, PartOut::Rewound(to));
            }
        }
        let src = history.source_of(sg, pos.group).expect("a position the history holds names a group in it");
        if let (Some(hop), Some(below)) = (src.hop(pos), src.below()) {
            if pos.seg >= below {
                return self.done(p, PartOut::Chunk(FeedChunk { group: pos.group, records: FeedRecords::new(), next: hop, at_end: false }));
            }
        }
        // Below this, S3 holds every segment of the history: an old
        // group's below its restore point (restored from its snapshot
        // there), the group's own up to its newest stored snapshot.
        let stored = src.restore.map_or(info.stored, |(s, _)| s);
        let below = LogIndex(stored.0 + 1).min(src.below().unwrap_or(LogIndex(u64::MAX)));
        if pos.seg != LogIndex(0) && pos.seg >= below {
            return self.back(sg, from, p, now);
        }
        if let Some(parts) = grp.reading.get_mut(&key(&pos)) {
            // The read may be one that S3 does not answer.
            if self.s3.fails > 0 {
                return self.back(sg, from, p, 0);
            }
            wait_in(parts, p, &self.asks);
            return self.settle(p, PartState::Pending);
        }
        grp.reading.insert(key(&pos), vec![p]);
        let (at, trailer) = self.quiet.read_from(src.owner, pos);
        let s3 = self.s3.usable(now);
        // (S3 holds no more for a job that may not ask it: `back`.)
        let began = if s3 == Use::No { 0 } else { now };
        let job = Job { group: sg, epoch: grp.epoch, began, until: now, s3, placed: false, asked: pos, pos, at, src, below, budget, window: 0, step: Step::Window };
        self.settle(p, PartState::Pending);
        // The start, or nothing more in the segment: the next one.
        if pos.seg == LogIndex(0) || trailer {
            self.list(Job { step: Step::Next, ..job }, out);
        } else {
            self.fetch(job, budget, out);
        }
    }

    /// Part `p` waits at the end `sg` follows: at its end if that is known
    /// for the consumer asks up to number `known`, else for the leader's
    /// word.
    fn park(&mut self, sg: GroupId, p: PartId, known: u64) {
        let grp = self.groups.get_mut(&sg).expect("serving");
        wait_in(&mut grp.parked, p, &self.asks);
        if grp.tail_ends || p.1 <= known {
            return self.settle(p, PartState::Parked);
        }
        grp.look = true;
        self.tails_changed.extend(grp.tail_at);
        let state = grp.waiting();
        self.settle(p, state);
    }

    /// Ask the leader for `from` (deduplicated by position), unless the
    /// group's info was old already at `since`, when the part began to be
    /// resolved: S3 may hold more by now, so the part waits for the info
    /// first and is resolved again (`since` 0: not if it does).
    fn back(&mut self, sg: GroupId, from: FeedFrom, p: PartId, since: u64) {
        self.mark(sg);
        let grp = self.groups.get_mut(&sg).expect("serving");
        if grp.info.as_ref().is_some_and(|i| since >= i.at + INFO_REFRESH_MS) {
            wait_in(&mut grp.want_info, p, &self.asks);
        } else if let Some((_, parts)) = grp.back.iter_mut().find(|(f, _)| f.pos == from.pos) {
            wait_in(parts, p, &self.asks);
        } else {
            if grp.back.len() >= COMPACT_FROM && grp.back.len().is_power_of_two() {
                grp.back.retain(|(_, parts)| parts.iter().any(|q| holds(&self.asks, *q)));
            }
            grp.back.push((from, vec![p]));
        }
        let state = grp.waiting();
        self.settle(p, state);
    }

    /// The read of `pos` failed: `parts` are to be retried.
    fn refuse(&mut self, sg: GroupId, pos: &FeedPos, parts: Vec<PartId>) {
        if let Some(grp) = self.groups.get_mut(&sg) {
            grp.refuse(pos, self.now, &mut self.stats);
        }
        for p in parts {
            self.done(p, PartOut::Retry);
        }
    }

    // ----- S3 ---------------------------------------------------------------

    fn req(&mut self) -> u64 {
        self.next_req += 1;
        self.next_req
    }

    /// List the segment after `job.pos.seg`, or have the leader find it if
    /// S3 is not to be asked.
    fn list(&mut self, mut job: Job, out: &mut Vec<Out>) {
        if job.s3 == Use::No {
            return self.back_job(job);
        }
        if !self.take_place(&mut job) {
            return self.unplaced.push_back(job);
        }
        let req = self.req();
        job.until = self.now + S3_WAIT_MS;
        out.push(Out::List { req, owner: job.src.owner, after: job.pos.seg, below: job.below });
        self.jobs.insert(req, job);
    }

    /// A place at S3 for `job`, if one is free.
    fn take_place(&mut self, job: &mut Job) -> bool {
        job.placed = job.s3 != Use::No && self.placed < S3_JOBS_MAX;
        self.placed += usize::from(job.placed);
        job.placed
    }

    /// The job that request `req` is of, out of its place.
    fn take_job(&mut self, req: u64) -> Option<Job> {
        let job = self.jobs.remove(&req)?;
        self.placed -= usize::from(job.placed);
        Some(job)
    }

    /// The jobs that wait for a place at S3 go on, as far as there are free
    /// ones, or all at the leader once S3 fails.
    fn place(&mut self, out: &mut Vec<Out>) {
        while self.placed < S3_JOBS_MAX {
            let Some(job) = self.unplaced.pop_front() else { return };
            if !self.job_valid(&job) {
                if job.s3 == Use::Try {
                    self.s3.untried(self.now);
                }
            } else if job.s3 == Use::Yes && self.s3.fails > 0 {
                self.back_job(Job { began: 0, s3: Use::No, ..job });
            } else if matches!(job.step, Step::Next) {
                self.list(job, out);
            } else {
                let window = job.window;
                self.fetch(job, window, out);
            }
        }
    }

    /// Read `window` bytes of the job's segment (or its records' holes):
    /// from a copy kept here, or S3 if the job has a place there.
    fn fetch(&mut self, mut job: Job, window: usize, out: &mut Vec<Out>) {
        let req = self.req();
        job.window = window.min(REPLY_MAX);
        job.until = self.now + S3_WAIT_MS;
        let (offset, len) = match &job.step {
            Step::Holes(s) => (s.span.0, (s.span.1 - s.span.0) as u32),
            _ => (job.at, job.window as u32),
        };
        let ask = self.take_place(&mut job);
        out.push(Out::Fetch { req, ask, owner: job.src.owner, seg: job.pos.seg, offset, len });
        self.jobs.insert(req, job);
    }

    /// The job's group still holds the info it began with; if not, its
    /// parts were resolved again when that went.
    fn job_valid(&self, job: &Job) -> bool {
        self.groups.get(&job.group).is_some_and(|g| g.epoch == job.epoch && g.info.is_some())
    }

    /// The parts waiting for the job, which is over.
    fn take_readers(&mut self, job: &Job) -> Vec<PartId> {
        self.groups.get_mut(&job.group).and_then(|g| g.reading.remove(&key(&job.asked))).unwrap_or_default()
    }

    /// S3 failed, or did not answer in time (or, for a job that did not ask
    /// it, the copy kept here failed): the leader serves the job's parts.
    fn job_failed(&mut self, job: Job) {
        if job.s3 != Use::No {
            self.s3.failed(self.now);
        }
        self.stats.failures += 1;
        self.back_job(Job { began: 0, ..job });
    }

    /// The job is over: `chunk` answers its parts (S3 never tells the end).
    /// With none left (their asks were answered without them), it is kept
    /// for the asks that come next.
    fn job_done(&mut self, job: &Job, chunk: FeedChunk) {
        let mut parts = self.take_readers(job);
        parts.retain(|p| holds(&self.asks, *p));
        let Some(grp) = self.groups.get_mut(&job.group) else { return };
        grp.refused.remove(&key(&job.asked));
        let Some(last) = parts.pop() else {
            let span = Span { from: job.asked, records: chunk.records, next: chunk.next, at_end: 0 };
            self.fresh += span.held();
            return grp.cache.get_or_insert_with(|| Cache::new(self.cfg.cache_bytes)).insert(span);
        };
        for p in parts {
            self.done(p, PartOut::Chunk(chunk.clone()));
        }
        self.done(last, PartOut::Chunk(chunk));
    }

    /// The job passed bytes without a record: its parts go on at `next`.
    fn job_moved(&mut self, job: &Job, next: FeedPos) {
        self.job_done(job, FeedChunk { group: job.asked.group, records: FeedRecords::new(), next, at_end: false });
    }

    fn listed(&mut self, req: u64, result: Result<Option<LogIndex>, String>, out: &mut Vec<Out>) {
        let Some(mut job) = self.take_job(req) else { return };
        if result.is_ok() {
            self.s3 = S3::default();
        }
        if !self.job_valid(&job) {
            return;
        }
        match result {
            Err(_) => self.job_failed(job),
            Ok(Some(seg)) => {
                // As after a segment's end: its records (if any) were read.
                let passed = job.pos.seg != LogIndex(0);
                job.pos = FeedPos { seg, offset: 0, ..job.pos };
                if passed {
                    // Many segments may follow without a record.
                    return self.job_moved(&job, job.pos);
                }
                job.at = 0;
                job.step = Step::Window;
                let window = job.budget;
                self.fetch(job, window, out);
            }
            // Nothing below the bound: the next may be on the leader only.
            Ok(None) => self.back_job(job),
        }
    }

    /// The leader serves the parts from `job.pos`. If S3 already moved the
    /// readers on from the position they asked at, without a record (past
    /// marks), the consumers are answered that position first: the leader's
    /// answer is kept for the position it was asked at, and only a
    /// consumer's next ask, from there, finds it.
    fn back_job(&mut self, job: Job) {
        if job.pos != job.asked {
            return self.job_moved(&job, job.pos);
        }
        for p in self.take_readers(&job) {
            if let Some((from, _)) = self.part(p) {
                self.back(job.group, from, p, job.began);
            }
        }
    }

    fn fetched(&mut self, req: u64, asked: bool, result: Result<Option<Vec<u8>>, String>, out: &mut Vec<Out>) {
        let Some(mut job) = self.take_job(req) else { return };
        if !job.placed && job.s3 != Use::No && result == Ok(None) {
            // No copy is kept here.
            return self.unplaced.push_back(job);
        }
        if !asked {
            // A kept copy tells nothing of S3.
            if job.s3 == Use::Try {
                self.s3.untried(self.now);
            }
            if job.s3 == Use::Try || result.is_err() {
                job.s3 = Use::No;
            }
        } else if result.is_ok() {
            self.s3 = S3::default();
        }
        if !self.job_valid(&job) {
            return;
        }
        let bytes = match result {
            Err(_) => return self.job_failed(job),
            // The leader has its own copy, or tells what is left of it.
            Ok(None) => return self.back_job(job),
            Ok(Some(bytes)) => bytes,
        };
        let scanned = match std::mem::replace(&mut job.step, Step::Window) {
            Step::Holes(mut s) => {
                if !s.fill(&bytes) {
                    return self.back_job(job);
                }
                *s
            }
            _ => {
                let history = &self.groups[&job.group].info.as_ref().expect("valid").history;
                let held = |m: plinth_core::feed::FeedMark| history.term_at(m.index) == Some(m.term);
                let limit = job.src.restore.map(|(s, _)| s);
                let s = scan(&bytes, job.at, job.pos, limit, job.budget, &held);
                if s.records.is_empty() && s.next == job.pos {
                    self.quiet.note(job.src.owner, job.pos, &s);
                }
                if !s.holes.is_empty() {
                    job.step = Step::Holes(Box::new(s));
                    return self.fetch(job, 0, out);
                }
                s
            }
        };
        self.scanned(job, scanned, bytes.len(), out);
    }

    /// A window was scanned (its attachments filled): answer the part, or
    /// read on.
    fn scanned(&mut self, mut job: Job, s: Scanned, read: usize, out: &mut Vec<Out>) {
        let empty = s.records.is_empty();
        let next = s.next;
        match s.stop {
            // Read on in the next segment: after the trailer, or past a
            // record a lost window wrote (the segment holds nothing more
            // of the history).
            Stop::Trailer | Stop::Stale if empty => {
                job.pos = next;
                job.step = Step::Next;
                self.list(job, out)
            }
            // Read from its start as long as it says, or longer than any
            // record: the file ends inside it.
            Stop::Big { frame } if empty && (frame > REPLY_MAX as u64 || (s.passed == job.at && job.window as u64 >= frame)) => self.back_job(job),
            Stop::Big { frame } if empty => {
                // Read the record whole, from where it starts.
                job.pos = next;
                job.at = s.passed;
                job.step = Step::Window;
                self.fetch(job, frame as usize, out)
            }
            // A damaged frame, or a closed segment that ends without its
            // trailer: the leader's copy decides.
            // A segment before this one is missing: it has it found.
            Stop::Damaged | Stop::Gap { .. } if empty => self.back_job(job),
            // Only frames that are not the feed's: read on past them. The
            // consumer stays where it is until a feed record moves it.
            Stop::WindowEnd if empty && next == job.pos && read >= job.window && s.passed > job.at => {
                job.at = s.passed;
                let window = job.budget.max(QUIET_WINDOW);
                self.fetch(job, window, out)
            }
            Stop::WindowEnd if empty && (next == job.pos || read < job.window) => {
                job.pos = next;
                self.back_job(job)
            }
            stop => {
                let next = if stop == Stop::Restore { job.src.hop(next).unwrap_or(next) } else { next };
                self.stats.s3 += 1;
                self.job_done(&job, FeedChunk { group: job.pos.group, records: s.into_records(), next, at_end: false });
            }
        }
    }

    // ----- leaders ----------------------------------------------------------

    fn set_groups(&mut self, view: Vec<GroupView>, out: &mut Vec<Out>) {
        let mut again = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        for v in view {
            seen.insert(v.group);
            self.changed.push(v.group);
            let g = self.groups.entry(v.group).or_default();
            let left = g.leader.is_some_and(|l| !v.voters.contains(&l))
                || g.info.as_ref().is_some_and(|i| !v.voters.contains(&i.node))
                || g.info_at.is_some_and(|n| !v.voters.contains(&n));
            if left {
                again.extend(g.reset(&mut self.stats));
            }
            if g.leader.is_none_or(|l| !v.voters.contains(&l)) {
                g.leader = v.voters.first().copied();
            }
            g.voters = v.voters;
            g.restored_as = v.restored_as;
            g.changed = true;
        }
        let gone: Vec<GroupId> = self.groups.keys().filter(|g| !seen.contains(g)).copied().collect();
        for g in gone {
            if let Some(mut grp) = self.groups.remove(&g) {
                again.extend(grp.take_waiting());
                // Its end is followed no more: nobody would take the records,
                // and the same ones would be asked for at once, again and again.
                if let Some(n) = grp.tail_at {
                    self.tails.get_mut(&n).map(|t| t.remove(&g));
                    self.tails_changed.insert(n);
                }
            }
        }
        // A group restored as another: its waiting parts go there.
        let restored: Vec<GroupId> = self.groups.iter().filter(|(_, g)| g.restored_as.is_some()).map(|(id, _)| *id).collect();
        for g in restored {
            again.extend(self.groups.get_mut(&g).expect("held").take_waiting());
        }
        for p in again {
            self.resolve(p, out);
        }
    }

    /// Reset group `g` and resolve its waiting parts again. `leader`:
    /// where its leader is now (`Some(None)`: unknown, the next voter is
    /// tried). `failed`: the ask that found this failed, so the group's
    /// next ask waits (`Group::failed`).
    fn reset(&mut self, g: GroupId, leader: Option<Option<NodeId>>, failed: bool, out: &mut Vec<Out>) {
        self.mark(g);
        let Some(grp) = self.groups.get_mut(&g) else { return };
        let again = grp.reset(&mut self.stats);
        if failed {
            grp.failed(self.now, &mut self.stats);
        }
        if let Some(hint) = leader {
            grp.leader = hint.or_else(|| next_voter(&grp.voters, grp.leader));
        }
        self.resolve_all(again, out);
    }

    fn node_lost(&mut self, node: NodeId, out: &mut Vec<Out>) {
        self.lanes.retain(|(n, _), _| *n != node);
        self.ready.insert(node);
        self.tails_changed.insert(node);
        let lost: Vec<u64> = self.upstream.iter().filter(|(_, u)| u.node == node).map(|(a, _)| *a).collect();
        for a in lost {
            self.upstream.remove(&a);
        }
        // Also of a group led elsewhere by now (its voters changed).
        for g in self.groups.values_mut().filter(|g| g.info_at == Some(node)) {
            g.info_at = None;
        }
        let led: Vec<GroupId> = self.groups.iter().filter(|(_, g)| g.leader == Some(node) || g.info.as_ref().is_some_and(|i| i.node == node)).map(|(id, _)| *id).collect();
        for g in led {
            self.reset(g, Some(None), true, out);
        }
    }

    fn info_done(&mut self, ask: u64, result: Result<FeedInfoAnswer, Upstream>, out: &mut Vec<Out>) {
        let Some(up) = self.upstream.remove(&ask) else { return };
        self.lanes.remove(&(up.node, None));
        self.ready.insert(up.node);
        for a in &up.parts {
            self.mark(a.group);
        }
        let (infos, not_leader) = match result {
            Ok(a) => a,
            Err(Upstream::Lost) => return self.node_lost(up.node, out),
            // Not ready: the parts waiting are answered "retry later".
            Err(Upstream::Retry) => {
                for a in &up.parts {
                    // Another node is asked by now, or the group was reset: its answer counts.
                    let Some(grp) = self.groups.get_mut(&a.group).filter(|grp| grp.epoch == a.epoch && grp.info_at == Some(up.node)) else { continue };
                    grp.info_at = None;
                    grp.failed(self.now, &mut self.stats);
                    for p in std::mem::take(&mut grp.want_info) {
                        self.done(p, PartOut::Retry);
                    }
                }
                return;
            }
        };
        let asked: HashMap<GroupId, u64> = up.parts.iter().map(|a| (a.group, a.epoch)).collect();
        let current = |relay: &Self, g| asked.get(&g).is_some_and(|&epoch| relay.groups.get(&g).is_some_and(|grp| grp.epoch == epoch && grp.info_at == Some(up.node)));
        let mut answered = BTreeSet::new();
        for (g, hint) in not_leader {
            answered.insert(g);
            if !current(self, g) {
                continue;
            }
            // No hint, or itself (a leader not serving yet): wait first.
            let failed = hint.is_none_or(|h| h == up.node);
            self.reset(g, Some(hint), failed, out);
        }
        let any_info = !infos.is_empty();
        for info in infos {
            answered.insert(info.group);
            if current(self, info.group) {
                self.info(up.node, info, out);
            }
        }
        // Requested groups absent from both `infos` and `not_leader`: if the
        // leader returned at least one `FeedInfo`, it hit the reply budget and
        // deferred the rest — clear `info_at` and re-enqueue at the front of
        // `info_q` without resetting or backing off. If `infos` is empty, treat
        // omitted groups as failed/backoff to avoid a tight spin.
        let omitted: Vec<(GroupId, u64)> = up.parts.iter().filter(|a| !answered.contains(&a.group)).map(|a| (a.group, a.epoch)).collect();
        if !omitted.is_empty() {
            if any_info {
                for (g, epoch) in omitted.into_iter().rev() {
                    let Some(grp) = self.groups.get_mut(&g).filter(|grp| grp.epoch == epoch && grp.info_at == Some(up.node)) else { continue };
                    grp.info_at = None;
                    if grp.leader == Some(up.node) && !grp.want_info.is_empty() && grp.retry_at <= self.now {
                        self.info_q.entry(up.node).or_default().push_front(g);
                    }
                }
            } else {
                for (g, epoch) in omitted {
                    if self.groups.get(&g).is_some_and(|grp| grp.epoch == epoch && grp.info_at == Some(up.node)) {
                        self.reset(g, Some(Some(up.node)), true, out);
                    }
                }
            }
        }
    }

    fn info(&mut self, node: NodeId, info: FeedInfo, out: &mut Vec<Out>) {
        self.mark(info.group);
        let Some(grp) = self.groups.get_mut(&info.group) else { return };
        if grp.info.as_ref().is_some_and(|i| info.term < i.term) {
            if grp.info_at == Some(node) {
                grp.info_at = None;
                grp.failed(self.now, &mut self.stats);
            }
            return;
        }
        let Ok(history) = FeedHistory::from_parts(info.terms, info.restored) else { return };
        let other = grp.info.as_ref().is_some_and(|i| i.term != info.term || i.node != node);
        let again = if other { grp.reset(&mut self.stats) } else { std::mem::take(&mut grp.want_info) };
        grp.leader = Some(node);
        grp.info_at = None;
        grp.answered();
        grp.info = Some(Info { at: self.now, node, term: info.term, applied: info.applied, stored: info.stored, history });
        self.resolve_all(again, out);
    }

    fn read_done(&mut self, ask: u64, result: Result<FeedAnswer, Upstream>, out: &mut Vec<Out>) {
        let Some(up) = self.upstream.remove(&ask) else { return };
        let tail = matches!(up.lane, Some(Lane::Tail(_)));
        let active_ask = self.lanes.get(&(up.node, up.lane)).copied();
        let active = active_ask == Some(ask);
        if active {
            self.lanes.remove(&(up.node, up.lane));
        }
        if tail {
            self.tails_changed.insert(up.node);
        } else {
            self.ready.insert(up.node);
        }
        for a in &up.parts {
            self.mark(a.group);
        }
        let (chunks, not_leader, rewound) = match result {
            Ok(a) => a,
            Err(Upstream::Lost) => return self.node_lost(up.node, out),
            Err(Upstream::Retry) => {
                for asked in up.parts {
                    if self.groups.get(&asked.group).is_some_and(|grp| grp.leader == Some(up.node)) {
                        self.refused(asked, tail, true, out);
                    }
                }
                return;
            }
        };
        // Asked before the group was reset: its history may be gone.
        let current = |relay: &Self, g| {
            up.part(g).filter(|a| relay.groups.get(&a.group).is_some_and(|grp| grp.epoch == a.epoch && grp.leader == Some(up.node)))
        };
        for (g, hint) in not_leader {
            if let Some(asked) = current(self, g) {
                let failed = hint.is_none_or(|h| h == up.node);
                self.reset(asked.group, Some(hint), failed, out);
            }
        }
        for w in rewound {
            if let Some(asked) = current(self, w.group) {
                self.rewound(asked, w.to, tail, out);
            }
        }
        for c in chunks {
            if let Some(asked) = current(self, c.group) {
                let superseded_same_pos = tail
                    && !active
                    && active_ask.and_then(|a| self.upstream.get(&a)).is_some_and(|u| {
                        u.part(asked.pos.group).is_some_and(|a| {
                            a.group == asked.group
                                && a.pos == asked.pos
                                && a.epoch == asked.epoch
                                && a.tail_gen == asked.tail_gen
                        })
                    });
                self.chunk(asked, tail, active, superseded_same_pos, c, out);
            }
        }
    }

    /// The leader cannot read the position `asked` now, or refused the
    /// `whole` ask it was in. The parts waiting for its answer are to be
    /// retried. A followed end (`tail`) that cannot be read is followed no
    /// longer: the parts there are to be retried too, and ask for themselves
    /// then.
    fn refused(&mut self, asked: Asked, tail: bool, whole: bool, out: &mut Vec<Out>) {
        let Some(grp) = self.groups.get_mut(&asked.group).filter(|grp| grp.epoch == asked.epoch) else { return };
        if !tail {
            let parts = grp.take_back(&asked.pos).map_or(Vec::new(), |(_, parts)| parts);
            return self.refuse(asked.group, &asked.pos, parts);
        }
        if grp.tail != Some(asked.pos) {
            return;
        }
        // A leader refuses a new ask while it reads for the one before on
        // the connection: only a second refusal is about the position.
        let passes = whole && grp.fails == 0;
        grp.failed(self.now, &mut self.stats);
        if !passes {
            grp.refuse(&asked.pos, self.now, &mut self.stats);
            grp.tail = None;
            let again = std::mem::take(&mut grp.parked);
            self.resolve_all(again, out);
        }
    }

    /// The leader's history lost the position `asked`: the parts waiting
    /// for its answer are told where they read on. `to` was chosen from the
    /// checkpoints sent; a part with others asks with its own.
    fn rewound(&mut self, asked: Asked, to: FeedPos, tail: bool, out: &mut Vec<Out>) {
        let Some(grp) = self.groups.get_mut(&asked.group) else { return };
        grp.answered();
        let entry = if tail { None } else { grp.take_back(&asked.pos) };
        // One past the applied end may be another history's without the
        // info being wrong; any other rewind shows that it is.
        let known = !tail && grp.info.as_ref().is_some_and(|i| i.history.check(asked.group, i.applied, &asked.pos) == FeedCheck::Ahead);
        let mut others = Vec::new();
        if let Some((sent, parts)) = entry {
            for p in parts {
                match self.part(p) {
                    Some((from, _)) if from == sent => self.done(p, PartOut::Rewound(to)),
                    _ => others.push(p),
                }
            }
        }
        if !known {
            self.reset(asked.group, None, false, out);
        }
        self.resolve_all(others, out);
    }

    /// A leader's chunk for the position `asked` (`tail`: at a followed end;
    /// `active`: still the current ask on its lane; `superseded_same_pos`: a
    /// newer tail ask for this exact followed position is already active).
    fn chunk(&mut self, asked: Asked, tail: bool, active: bool, superseded_same_pos: bool, c: FeedChunk, out: &mut Vec<Out>) {
        let Some(grp) = self.groups.get_mut(&asked.group) else { return };
        grp.answered();
        let moved = !c.records.is_empty() || c.next != asked.pos;
        if !moved && !c.at_end {
            return self.refused(asked, tail, false, out);
        }
        grp.refused.remove(&key(&asked.pos));
        let mut again = if tail { Vec::new() } else { grp.take_back(&asked.pos).map_or(Vec::new(), |(_, parts)| parts) };
        if !moved {
            return if tail {
                if active {
                    self.tail_ends(asked);
                }
            } else {
                self.at_end(asked, again, out)
            };
        }
        // A record of a newer term than the info: a new leadership.
        let newer = c.records.iter().any(|r| FeedRecordRef::parse(r).is_ok_and(|r| grp.info.as_ref().is_some_and(|i| r.mark.term > i.term)));
        if newer {
            again.extend(grp.reset(&mut self.stats));
        }
        let mut pending = Vec::new();
        if grp.tail == Some(asked.pos) && superseded_same_pos && grp.parked.iter().any(|p| p.1 > asked.asks && holds(&self.asks, *p)) {
            // A newer tail ask for this exact followed position is already
            // active on this lane; clear any stale `tail_ends` for `asked.pos`,
            // wake consumers that arrived before this superseded ask, and keep
            // newer parked consumers pending until the active ask answers.
            grp.tail_ends = false;
            let (earlier, later): (Vec<_>, Vec<_>) = std::mem::take(&mut grp.parked).into_iter().partition(|p| p.1 <= asked.asks);
            again.extend(earlier);
            pending.extend(later.iter().copied().filter(|p| holds(&self.asks, *p)));
            grp.parked = later;
        } else if grp.tail.is_some_and(|t| t == asked.pos || later(grp, asked.group, &c.next, &t)) {
            let newer_parked = !active || grp.parked.iter().any(|p| p.1 > asked.asks && holds(&self.asks, *p));
            let same_follow = grp.tail_gen == asked.tail_gen;
            grp.follow(c.next, c.at_end && tail && same_follow && !newer_parked);
            again.append(&mut grp.parked);
        }
        let span = Span { from: asked.pos, records: c.records, next: c.next, at_end: if c.at_end { asked.asks } else { 0 } };
        self.fresh += span.held();
        grp.cache.get_or_insert_with(|| Cache::new(self.cfg.cache_bytes)).insert(span);
        for p in pending {
            self.settle(p, PartState::Pending);
        }
        self.resolve_all(again, out);
    }

    /// The leader has nothing after the followed end `asked`: the parts that
    /// arrived before `asked` was sent are at the end; if any later part waits
    /// here, another look must confirm the end for it first.
    fn tail_ends(&mut self, asked: Asked) {
        let Some(grp) = self.groups.get_mut(&asked.group).filter(|grp| grp.tail == Some(asked.pos) && grp.tail_gen == asked.tail_gen && !grp.tail_ends) else { return };
        grp.parked.retain(|p| holds(&self.asks, *p));
        let mut ready = Vec::new();
        let mut later = false;
        for &p in &grp.parked {
            if p.1 <= asked.asks {
                ready.push(p);
            } else {
                later = true;
            }
        }
        if !later {
            grp.tail_ends = true;
            grp.look = false;
        } else {
            grp.look = true;
            self.tails_changed.extend(grp.tail_at);
        }
        for p in ready {
            self.settle(p, PartState::Parked);
        }
    }

    /// The leader has nothing after the position `asked`: `parts` wait
    /// there, and the furthest such position is the end followed.
    fn at_end(&mut self, asked: Asked, parts: Vec<PartId>, out: &mut Vec<Out>) {
        let grp = self.groups.get_mut(&asked.group).expect("asked");
        if grp.tail != asked.tail {
            return self.resolve_all(parts, out);
        }
        grp.tail_until = self.now + TAIL_KEEP_MS;
        let mut again = Vec::new();
        if grp.tail.is_none_or(|t| later(grp, asked.group, &asked.pos, &t)) {
            // Records may lie between the end followed so far and this one:
            // the parts waiting there ask once more.
            grp.follow(asked.pos, false);
            again = std::mem::take(&mut grp.parked);
        }
        for p in parts {
            self.park(asked.group, p, asked.asks);
        }
        self.resolve_all(again, out);
    }

    fn resolve_all(&mut self, parts: Vec<PartId>, out: &mut Vec<Out>) {
        for p in parts {
            self.resolve(p, out);
        }
    }

    /// Send what waits, looking only at the groups changed and the nodes
    /// ready since the last pump: info asks, back positions and tail asks,
    /// one ask in flight per node and lane, each of at most
    /// `SUBSCRIBE_GROUPS_MAX` groups (the engine's limit). A group in its
    /// backoff waits for it to end (`cooling`).
    fn pump(&mut self, out: &mut Vec<Out>) {
        let now = self.now;
        for g in std::mem::take(&mut self.changed) {
            let Some(grp) = self.groups.get_mut(&g) else { continue };
            grp.changed = false;
            let cooling = grp.retry_at > now;
            if cooling {
                self.cooling.insert((grp.retry_at, g));
            }
            let leader = grp.leader.filter(|_| !cooling);
            if let Some(n) = leader {
                if !grp.want_info.is_empty() && grp.info_at != Some(n) {
                    self.info_q.entry(n).or_default().push_back(g);
                    self.ready.insert(n);
                }
                if !grp.back.is_empty() && grp.back_at != Some(n) {
                    grp.back_at = Some(n);
                    self.back_q.entry(n).or_default().push_back(g);
                    self.ready.insert(n);
                }
            }
            // Where the group's end should be followed, if anywhere. Only a
            // tick ends it for want of consumers. What an ask heard says
            // nothing about an end once it is held no more, or another node
            // is asked.
            let follow = leader.zip(grp.tail);
            let held = grp.tail_at.and_then(|n| Some((n, *self.tails.get(&n)?.get(&g)?)));
            grp.tail_ends &= follow.is_some_and(|(now, _)| held.is_none_or(|(before, _)| before == now));
            if follow.is_none_or(|(now, _)| held.is_some_and(|(before, _)| before != now)) {
                grp.tail_gen += 1;
            }
            if follow != held {
                if let Some(old) = grp.tail_at.take() {
                    self.tails.get_mut(&old).map(|t| t.remove(&g));
                    self.tails_changed.insert(old);
                }
                if let Some((n, t)) = follow {
                    self.tails.entry(n).or_default().insert(g, t);
                    self.tails_changed.insert(n);
                    grp.tail_at = Some(n);
                }
            }
        }
        for node in std::mem::take(&mut self.ready) {
            if !self.lanes.contains_key(&(node, None)) {
                let groups = self.take_info(node);
                if !groups.is_empty() {
                    self.send_info(node, groups, out);
                }
            }
            for lane in [Lane::Back, Lane::Slow] {
                if !self.lanes.contains_key(&(node, Some(lane))) {
                    let parts = self.take_back(node, lane);
                    if !parts.is_empty() {
                        self.send_read(node, lane, parts, 0, out);
                    }
                }
            }
        }
        for node in std::mem::take(&mut self.tails_changed) {
            self.send_tails(node, out);
        }
    }

    /// Up to `SUBSCRIBE_GROUPS_MAX` groups queued for `node`'s info lane
    /// that still want it; the others leave the queue (they are queued
    /// again when they do).
    fn take_info(&mut self, node: NodeId) -> Vec<GroupId> {
        let now = self.now;
        let Some(queue) = self.info_q.get_mut(&node) else { return Vec::new() };
        let mut groups = Vec::new();
        while groups.len() < SUBSCRIBE_GROUPS_MAX {
            let Some(g) = queue.pop_front() else { break };
            let wants = self.groups.get(&g).is_some_and(|grp| grp.leader == Some(node) && grp.retry_at <= now && !grp.want_info.is_empty() && grp.info_at != Some(node));
            if wants {
                groups.push(g);
            }
        }
        if queue.is_empty() {
            self.info_q.remove(&node);
        }
        groups
    }

    /// The positions of `node`'s next ask on `lane` (`Back` or `Slow`): the
    /// oldest of each group, the group that waited longest first, up to
    /// `SUBSCRIBE_GROUPS_MAX`. A group with a position left for the other
    /// lane, or for a later ask on this one, stays in the queue.
    fn take_back(&mut self, node: NodeId, lane: Lane) -> Vec<(GroupId, FeedFrom)> {
        let now = self.now;
        let other = if lane == Lane::Slow { Lane::Back } else { Lane::Slow };
        let (mut left, mut parts) = (VecDeque::new(), Vec::new());
        for g in self.back_q.remove(&node).unwrap_or_default() {
            // Of a leader elsewhere by now: queued there.
            let Some(grp) = self.groups.get_mut(&g).filter(|grp| grp.back_at == Some(node)) else { continue };
            let asks = grp.leader == Some(node) && grp.retry_at <= now;
            let next = grp.next_back(lane).filter(|_| asks);
            let taken = next.filter(|_| parts.len() < SUBSCRIBE_GROUPS_MAX).cloned();
            let stays = asks && (next.is_some() != taken.is_some() || grp.next_back(other).is_some());
            if stays {
                left.push_back(g);
            } else {
                grp.back_at = None;
            }
            parts.extend(taken.map(|from| (g, from)));
        }
        if !left.is_empty() {
            self.back_q.insert(node, left);
        }
        parts
    }

    fn send_info(&mut self, node: NodeId, groups: Vec<GroupId>, out: &mut Vec<Out>) {
        let mut asked = Vec::with_capacity(groups.len());
        for &g in &groups {
            let grp = self.groups.get_mut(&g).expect("held");
            grp.info_at = Some(node);
            asked.push(Asked { group: g, pos: FeedPos::start(g), epoch: grp.epoch, tail: None, tail_gen: 0, asks: 0 });
        }
        let ask = self.req();
        self.stats.infos += 1;
        self.lanes.insert((node, None), ask);
        self.upstream.insert(ask, Upstreaming::new(node, None, asked, 0, self.now));
        out.push(Out::Info { ask, node, groups });
    }

    /// `node`'s tail asks for its followed ends, `SUBSCRIBE_GROUPS_MAX`
    /// groups each: a held ask with the same groups at the same positions
    /// (and epochs) waits on; a changed one is replaced. One that looks
    /// whether an end is one (`Group::look`) does not wait at the leader, and
    /// is not replaced: its answer comes soon, and a leader refuses the next
    /// ask while it reads for one.
    fn send_tails(&mut self, node: NodeId, out: &mut Vec<Out>) {
        let ends: Vec<(GroupId, FeedFrom)> = self.tails.get(&node).into_iter().flatten().map(|(g, t)| (*g, FeedFrom { pos: *t, checkpoints: Vec::new() })).collect();
        for (k, parts) in ends.chunks(SUBSCRIBE_GROUPS_MAX).enumerate() {
            let lane = Lane::Tail(k as u32);
            let look = parts.iter().any(|(g, _)| self.groups.get(g).is_some_and(|grp| grp.look));
            let wait_ms = if look { 0 } else { FEED_WAIT_MS_MAX };
            let stays = self.lanes.get(&(node, Some(lane))).and_then(|a| self.upstream.get(a)).is_some_and(|u| {
                let held = |(g, f): &(GroupId, FeedFrom)| {
                    u.part(f.pos.group).is_some_and(|a| {
                        a.group == *g
                            && a.pos == f.pos
                            && self.groups.get(g).is_some_and(|grp| a.epoch == grp.epoch && a.tail_gen == grp.tail_gen)
                    })
                };
                u.wait_ms == 0 || (!look && u.parts.len() == parts.len() && parts.iter().all(held))
            });
            if !stays {
                self.send_read(node, lane, parts.to_vec(), wait_ms, out);
            }
        }
        if self.tails.get(&node).is_some_and(BTreeMap::is_empty) {
            self.tails.remove(&node);
        }
    }

    /// Send `parts` to `node` on `lane` (a new ask on a lane replaces the
    /// lane's held one).
    fn send_read(&mut self, node: NodeId, lane: Lane, parts: Vec<(GroupId, FeedFrom)>, wait_ms: u32, out: &mut Vec<Out>) {
        let ask = self.req();
        match lane {
            Lane::Tail(_) => self.stats.tail_positions += parts.len() as u64,
            Lane::Back | Lane::Slow => self.stats.back_positions += parts.len() as u64,
        }
        self.lanes.insert((node, Some(lane)), ask);
        let now_of = |g: &GroupId| self.groups.get(g).map_or((0, None, 0), |grp| (grp.epoch, grp.tail, grp.tail_gen));
        let asked = parts
            .iter()
            .map(|(g, f)| {
                let (epoch, tail, tail_gen) = now_of(g);
                Asked { group: *g, pos: f.pos, epoch, tail, tail_gen, asks: self.gens }
            })
            .collect();
        self.upstream.insert(ask, Upstreaming::new(node, Some(lane), asked, wait_ms, self.now));
        out.push(Out::Read { ask, node, lane, from: parts.into_iter().map(|(_, f)| f).collect(), wait_ms });
    }
}

/// Position of `g` along `sg`'s restore chain: restored-from groups in
/// chronological order (`1..=restored.len()`), and `sg` itself last.
fn restore_rank(grp: &Group, sg: GroupId, g: GroupId) -> usize {
    if g == sg {
        usize::MAX
    } else {
        grp.info
            .as_ref()
            .and_then(|i| i.history.restored().iter().position(|r| r.group == g))
            .map_or(0, |i| i + 1)
    }
}

/// True if `a` is further on in `sg`'s feed than `b`. A group further along
/// the restore chain is always later than an ancestor it was restored from,
/// even at the same entry index (e.g. a hop `(S, 0, 0)` after the ancestor's
/// `(S, seg, offset)`).
fn later(grp: &Group, sg: GroupId, a: &FeedPos, b: &FeedPos) -> bool {
    (restore_rank(grp, sg, a.group), a.last.index, a.seg, a.offset)
        > (restore_rank(grp, sg, b.group), b.last.index, b.seg, b.offset)
}

/// True if part `p` is still waiting in its ask (not answered, replaced or
/// closed).
fn holds(asks: &HashMap<u64, AskState>, p: PartId) -> bool {
    asks.get(&p.0).is_some_and(|a| a.gen == p.1 && a.states.get(p.2).is_some_and(|s| !matches!(s, PartState::Done(_))))
}

/// Add part `p` to a list of waiting parts. At each power-of-two length
/// from `COMPACT_FROM` on, the parts no ask holds any more are dropped
/// first: amortized O(1) a push, and a list holds at most about twice its
/// waiting parts.
fn wait_in(list: &mut Vec<PartId>, p: PartId, asks: &HashMap<u64, AskState>) {
    if list.len() >= COMPACT_FROM && list.len().is_power_of_two() {
        list.retain(|q| holds(asks, *q));
    }
    list.push(p);
}

/// The wait after an ask or read that failed, `fails` others in a row
/// before it.
fn backoff(fails: u32) -> u64 {
    BACKOFF_MIN_MS.saturating_mul(1 << fails.min(16)).min(BACKOFF_MAX_MS)
}

/// The next voter after `current` (a leader that went), round the list.
fn next_voter(voters: &[NodeId], current: Option<NodeId>) -> Option<NodeId> {
    let i = current.and_then(|c| voters.iter().position(|v| *v == c)).map_or(0, |i| i + 1);
    voters.get(i % voters.len().max(1)).copied()
}

/// An ask's answer: every part as settled, one at the end as the leader
/// answers a reader there, and one without an answer yet unmoved and not at
/// its end ("retry later" if there is nothing else to say), cut as the leader cuts: every part's
/// envelope counted first, records fill what is left of `max_bytes`, and
/// a chunk past it keeps its first records and goes on after the last
/// kept one (the first record of the answer is always sent).
fn finish(a: AskState) -> Answer {
    let retry = |s: &PartState| matches!(s, PartState::Done(PartOut::Retry));
    let says = |s: &PartState| matches!(s, PartState::Done(_)) && !retry(s);
    if a.states.iter().any(retry) && !a.states.iter().any(says) {
        return Answer::Retry;
    }
    let (mut chunks, mut not_leader, mut rewound) = (Vec::new(), Vec::new(), Vec::new());
    let mut used = PART_OVERHEAD * a.from.len();
    let mut sent = false;
    for (from, state) in a.from.iter().zip(a.states) {
        let pos = from.pos;
        match state {
            PartState::Done(PartOut::Chunk(mut c)) => {
                let mut keep = 0;
                for r in c.records.iter() {
                    if sent && used + r.len() > a.max_bytes {
                        break;
                    }
                    used += r.len();
                    keep += 1;
                    sent = true;
                }
                if keep < c.records.len() {
                    c.records.truncate(keep);
                    c.next = c.records.last_after().unwrap_or(pos);
                    c.at_end = false;
                }
                chunks.push(c);
            }
            PartState::Done(PartOut::Rewound(to)) => rewound.push(FeedRewound { group: pos.group, to }),
            PartState::Done(PartOut::NotLeader(hint)) => not_leader.push((pos.group, hint)),
            PartState::Parked => chunks.push(FeedChunk { group: pos.group, records: FeedRecords::new(), next: pos, at_end: true }),
            PartState::Pending | PartState::Held | PartState::Done(PartOut::Retry) => chunks.push(FeedChunk { group: pos.group, records: FeedRecords::new(), next: pos, at_end: false }),
        }
    }
    Answer::Feed((chunks, not_leader, rewound))
}

#[cfg(test)]
mod tail_confirmation_tests {
    use super::*;

    fn following() -> (Relay, GroupId, FeedPos) {
        let mut r = Relay::new(Config::default());
        let group = GroupId(1);
        r.handle(In::Groups(vec![GroupView { group, voters: vec![NodeId(1)], restored_as: None }]), 0, &mut Vec::new());
        let pos = FeedPos::start(group);
        r.groups.get_mut(&group).unwrap().follow(pos, false);
        (r, group, pos)
    }

    #[test]
    fn cooling_clears_an_end_even_before_the_next_consumer() {
        let (mut r, g, pos) = following();
        let grp = r.groups.get_mut(&g).unwrap();
        grp.follow(pos, true);
        grp.retry_at = 100;
        r.mark(g);
        r.pump(&mut Vec::new());
        assert!(!r.groups[&g].tail_ends);
    }

    #[test]
    fn superseded_ask_in_the_same_generation_cannot_confirm_the_end() {
        let (mut r, g, pos) = following();
        let grp = &r.groups[&g];
        let asked = Asked { group: g, pos, epoch: grp.epoch, tail: Some(pos), tail_gen: grp.tail_gen, asks: 0 };
        let chunk = FeedChunk { group: g, next: pos, at_end: true, records: FeedRecords::new() };
        r.chunk(asked, true, false, true, chunk, &mut Vec::new());
        assert!(!r.groups[&g].tail_ends);
    }
}
