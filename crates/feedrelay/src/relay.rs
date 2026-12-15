//! The relay's state machine.
//!
//! A consumer's ask names positions in several groups; each is a *part*,
//! resolved on its own, in this order:
//! 1. **Cache.** A position the leader gave the relay (`cache`): its
//!    records, or, at the end the leader had, the part waits there.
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
//!    below that bound, where S3 misses none; past it, the next segment
//!    may exist only on the leader's disk, not uploaded yet.
//! 5. **Leader.** Anything else is asked of the group's leader, at most
//!    one position per group at a time (`Lane::Back`), and its answer is
//!    kept for every part at that position.
//!
//! A part at the end waits; the relay then keeps one parked ask per
//! leader (`Lane::Tail`) at each followed group's end, and wakes every
//! waiting part when records come.
//!
//! **What invalidates.** A group's info and cache hold while its leader
//! leads in the same term and the connection to it lives (a leader's
//! applied entries are never lost while its process runs). Not-leader,
//! a rewind of the relay's own position, a lost connection, a record of a
//! newer term, or info of another term drop both (`Group::reset`); parts
//! in flight then start again from step 1.

use crate::cache::{Cache, Hit, Span};
use plinth_core::feed::{FeedChunk, FeedFrom, FeedInfo, FeedPos, FeedRecords, FeedRewound, FEED_WAIT_MS_MAX};
use plinth_core::limits::{CLIENT_FRAME_MAX, FEED_RECORD_MAX, SUBSCRIBE_GROUPS_MAX};
use plinth_core::{GroupId, LogIndex, NodeId};
use plinth_node::{scan, Scanned, Stop};
use plinth_state::feed::{FeedCheck, FeedHistory, FeedSource};
use plinth_wire::{FeedAnswer, FeedInfoAnswer, FeedRecordRef};
use std::collections::{BTreeMap, HashMap};

/// Most record bytes in one answer (the leader's reply cap).
pub const REPLY_MAX: usize = CLIENT_FRAME_MAX - (64 << 10);
/// The widest S3 read that fills a scan's attachments at once.
const COVER_SPAN_MAX: u64 = 4 * FEED_RECORD_MAX as u64;
/// A group's end is followed this long after a part last waited there.
const TAIL_KEEP_MS: u64 = 2 * FEED_WAIT_MS_MAX as u64;
/// Longest restore chain followed from a group to the one serving it.
const CHAIN_MAX: usize = 64;

/// Relay settings.
#[derive(Clone, Debug)]
pub struct Config {
    /// Record bytes cached per group.
    pub cache_bytes: usize,
    /// Most consumer asks held at once (one per connection); more are
    /// answered "retry later".
    pub asks_max: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self { cache_bytes: 8 << 20, asks_max: 100_000 }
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

/// Which of the relay's two connections to a leader an ask goes on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Lane {
    /// Parked asks at the followed groups' ends.
    Tail,
    /// Positions neither the cache nor S3 answers, asked at once.
    Back,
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
    /// `None` if S3 has no such object.
    Fetched {
        /// Request.
        req: u64,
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
    /// Read `len` bytes at `offset` of `owner`'s warm segment `seg` in S3.
    Fetch {
        /// Request.
        req: u64,
        /// The group that wrote it.
        owner: GroupId,
        /// Segment.
        seg: LogIndex,
        /// Offset.
        offset: u64,
        /// Length.
        len: u32,
    },
    /// The first warm segment of `owner` in S3 after `after` (or at it,
    /// with `inclusive`), below `below`.
    List {
        /// Request.
        req: u64,
        /// The group that wrote them.
        owner: GroupId,
        /// Lower bound.
        after: LogIndex,
        /// Count `after` itself.
        inclusive: bool,
        /// Exclusive upper bound.
        below: LogIndex,
    },
}

/// Counters.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// Parts answered from the cache.
    pub cache: u64,
    /// Parts answered from S3.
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
}

/// A group's info from its leader.
struct Info {
    node: NodeId,
    term: u64,
    applied: LogIndex,
    stored: LogIndex,
    history: FeedHistory,
}

/// A part: an ask's position in one group, by connection, the ask's
/// generation on it and its index.
type PartId = (u64, u64, usize);

#[derive(Default)]
struct Group {
    voters: Vec<NodeId>,
    restored_as: Option<GroupId>,
    leader: Option<NodeId>,
    info: Option<Info>,
    info_asked: bool,
    /// Bumped by every reset: work begun before it starts again.
    epoch: u64,
    cache: Option<Cache>,
    /// Where the relay follows the group's end, and until when.
    tail: Option<FeedPos>,
    tail_until: u64,
    /// Positions to ask the leader, oldest first, with the parts waiting.
    back: Vec<(FeedFrom, Vec<PartId>)>,
    /// Parts waiting for the info.
    want_info: Vec<PartId>,
    /// Parts waiting at the end.
    parked: Vec<PartId>,
}

impl Group {
    fn reset(&mut self, stats: &mut Stats) {
        self.info = None;
        self.info_asked = false;
        self.epoch += 1;
        if let Some(c) = self.cache.as_mut() {
            c.clear();
        }
        self.tail = None;
        stats.resets += 1;
    }

    /// Every part waiting here, taken out to resolve again.
    fn take_waiting(&mut self) -> Vec<PartId> {
        let mut all = std::mem::take(&mut self.want_info);
        all.append(&mut self.parked);
        for (_, parts) in self.back.drain(..) {
            all.extend(parts);
        }
        all
    }
}

enum PartState {
    Pending,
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
    budget: usize,
}

/// An S3 read in flight for a part.
struct Job {
    part: PartId,
    group: GroupId,
    epoch: u64,
    pos: FeedPos,
    src: FeedSource,
    /// Segments named below this are all in S3.
    below: LogIndex,
    budget: usize,
    step: Step,
}

enum Step {
    /// Listing the segment after `pos.seg` (its trailer, a stale record, or segment 0).
    Next,
    /// Listing at or after `pos.seg`, which S3 did not have.
    Gone,
    /// Reading a window at `pos`.
    Window,
    /// Reading the span from `lo` that fills the scan's attachments.
    Holes(Scanned, u64),
}

/// An upstream ask in flight.
struct Upstreaming {
    node: NodeId,
    lane: Option<Lane>,
    /// The groups asked: serving group, position asked, and the group's
    /// epoch then (an answer to an ask from before a reset is dropped).
    parts: Vec<(GroupId, FeedPos, u64)>,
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

    /// Record bytes cached in every group.
    pub fn cached_bytes(&self) -> usize {
        self.groups.values().filter_map(|g| g.cache.as_ref()).map(Cache::bytes).sum()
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
            In::Fetched { req, result } => self.fetched(req, result, out),
            In::Listed { req, result } => self.listed(req, result, out),
            In::Groups(view) => self.set_groups(view, out),
            In::Tick => {
                let expired: Vec<u64> = self.asks.iter().filter(|(_, a)| a.wait_until <= self.now).map(|(c, _)| *c).collect();
                self.touched.extend(expired);
            }
        }
        self.answer_done(out);
        self.pump(out);
    }

    // ----- consumers ------------------------------------------------------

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
        self.asks.insert(conn, AskState { gen, id, from, states, wait_until, budget: budget.max(1) });
        for i in 0..n.min(self.asks[&conn].from.len()) {
            self.resolve((conn, gen, i), out);
        }
        self.touched.push(conn);
    }

    /// Answer the touched asks whose parts are all settled: at once if a
    /// part has news or the wait is over, else they wait on.
    fn answer_done(&mut self, out: &mut Vec<Out>) {
        let mut touched = std::mem::take(&mut self.touched);
        touched.sort_unstable();
        touched.dedup();
        for conn in touched.drain(..) {
            let Some(a) = self.asks.get(&conn) else { continue };
            let settled = a.states.iter().all(|s| !matches!(s, PartState::Pending));
            let news = a.states.iter().any(|s| matches!(s, PartState::Done(_)));
            let over = a.wait_until <= self.now;
            if settled && (news || over || a.states.is_empty()) {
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
        let now = self.now;
        let cache_bytes = self.cfg.cache_bytes;
        let grp = self.groups.get_mut(&sg).expect("serving");
        let cache = grp.cache.get_or_insert_with(|| Cache::new(cache_bytes));
        match cache.after(&pos, budget) {
            Some(Hit::Records(records, next, at_end)) => {
                self.stats.cache += 1;
                return self.done(p, PartOut::Chunk(FeedChunk { group: pos.group, records, next, at_end }));
            }
            Some(Hit::AtEnd) => {
                grp.tail_until = now + TAIL_KEEP_MS;
                if grp.tail.is_none() {
                    grp.tail = Some(pos);
                }
                if grp.tail == Some(pos) {
                    grp.parked.push(p);
                    return self.settle(p, PartState::Parked);
                }
            }
            None => {}
        }
        if grp.leader.is_none() {
            // No voter known: nobody to ask.
            return self.done(p, PartOut::Retry);
        }
        let Some(info) = grp.info.as_ref() else {
            grp.want_info.push(p);
            return;
        };
        let (history, applied) = (&info.history, info.applied);
        match history.check(sg, applied, &pos) {
            FeedCheck::Holds => {}
            FeedCheck::Ahead => return self.back(sg, from, p),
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
            return self.back(sg, from, p);
        }
        let job = Job { part: p, group: sg, epoch: grp.epoch, pos, src, below, budget, step: Step::Window };
        if pos.seg == LogIndex(0) {
            self.list(Job { step: Step::Next, ..job }, out);
        } else {
            self.fetch(job, budget.min(REPLY_MAX) as u32, out);
        }
    }

    /// Ask the leader for `from` (deduplicated by position).
    fn back(&mut self, sg: GroupId, from: FeedFrom, p: PartId) {
        let grp = self.groups.get_mut(&sg).expect("serving");
        match grp.back.iter_mut().find(|(f, _)| f.pos == from.pos) {
            Some((_, parts)) => parts.push(p),
            None => grp.back.push((from, vec![p])),
        }
    }

    // ----- S3 ---------------------------------------------------------------

    fn req(&mut self) -> u64 {
        self.next_req += 1;
        self.next_req
    }

    fn list(&mut self, job: Job, out: &mut Vec<Out>) {
        let req = self.req();
        let inclusive = matches!(job.step, Step::Gone);
        out.push(Out::List { req, owner: job.src.owner, after: job.pos.seg, inclusive, below: job.below });
        self.jobs.insert(req, job);
    }

    fn fetch(&mut self, job: Job, len: u32, out: &mut Vec<Out>) {
        let req = self.req();
        let (offset, len) = match &job.step {
            Step::Holes(s, lo) => (*lo, (s.holes.iter().map(|h| h.offset + u64::from(h.len)).max().unwrap_or(*lo) - lo) as u32),
            _ => (job.pos.offset, len),
        };
        out.push(Out::Fetch { req, owner: job.src.owner, seg: job.pos.seg, offset, len });
        self.jobs.insert(req, job);
    }

    /// The job's group still holds the info it began with; if not, its
    /// part starts again.
    fn job_valid(&mut self, job: &Job, out: &mut Vec<Out>) -> bool {
        let valid = self.groups.get(&job.group).is_some_and(|g| g.epoch == job.epoch && g.info.is_some());
        if !valid {
            self.resolve(job.part, out);
        }
        valid
    }

    fn listed(&mut self, req: u64, result: Result<Option<LogIndex>, String>, out: &mut Vec<Out>) {
        let Some(mut job) = self.jobs.remove(&req) else { return };
        if !self.job_valid(&job, out) {
            return;
        }
        match (result, &job.step) {
            (Err(_), _) => self.done(job.part, PartOut::Retry),
            // The segment S3 lacked is named again: a fault that passes,
            // or not uploaded after all. The leader knows.
            (Ok(Some(seg)), Step::Gone) if seg == job.pos.seg => self.back_job(job),
            (Ok(Some(seg)), _) => {
                // As after a segment's end: its records (if any) were read.
                job.pos = FeedPos { seg, offset: 0, ..job.pos };
                job.step = Step::Window;
                let len = job.budget.min(REPLY_MAX) as u32;
                self.fetch(job, len, out);
            }
            // Nothing below the bound: the next may be on the leader only.
            (Ok(None), _) => self.back_job(job),
        }
    }

    fn back_job(&mut self, job: Job) {
        let from = match self.part(job.part) {
            Some((f, _)) => FeedFrom { pos: job.pos, checkpoints: f.checkpoints },
            None => return,
        };
        self.back(job.group, from, job.part);
    }

    fn fetched(&mut self, req: u64, result: Result<Option<Vec<u8>>, String>, out: &mut Vec<Out>) {
        let Some(mut job) = self.jobs.remove(&req) else { return };
        if !self.job_valid(&job, out) {
            return;
        }
        let bytes = match result {
            Err(_) => return self.done(job.part, PartOut::Retry),
            Ok(None) => {
                job.step = Step::Gone;
                return self.list(job, out);
            }
            Ok(Some(bytes)) => bytes,
        };
        let scanned = match std::mem::replace(&mut job.step, Step::Window) {
            Step::Holes(mut s, lo) => {
                if !s.fill(lo, &bytes) {
                    return self.back_job(job);
                }
                s
            }
            _ => {
                let history = &self.groups[&job.group].info.as_ref().expect("valid").history;
                let held = |m: plinth_core::feed::FeedMark| history.term_at(m.index) == Some(m.term);
                let limit = job.src.restore.map(|(s, _)| s);
                let s = scan(&bytes, job.pos, limit, job.budget, &held);
                if !s.holes.is_empty() {
                    let lo = s.holes.iter().map(|h| h.offset).min().expect("holes");
                    let hi = s.holes.iter().map(|h| h.offset + u64::from(h.len)).max().expect("holes");
                    if hi - lo > COVER_SPAN_MAX {
                        return self.back_job(job);
                    }
                    job.step = Step::Holes(s, lo);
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
            Stop::Big { frame } if empty => {
                job.step = Step::Window;
                self.fetch(job, frame.min(u64::from(u32::MAX)) as u32, out)
            }
            // A damaged frame, or a closed segment that ends without its
            // trailer: the leader's copy decides.
            Stop::Damaged if empty => self.back_job(job),
            Stop::WindowEnd if empty && (next == job.pos || read < job.budget.min(REPLY_MAX)) => {
                job.pos = next;
                self.back_job(job)
            }
            stop => {
                let next = if stop == Stop::Restore { job.src.hop(next).unwrap_or(next) } else { next };
                self.stats.s3 += 1;
                let chunk = FeedChunk { group: job.pos.group, records: s.into_records(), next, at_end: false };
                self.done(job.part, PartOut::Chunk(chunk));
            }
        }
    }

    // ----- leaders ----------------------------------------------------------

    fn set_groups(&mut self, view: Vec<GroupView>, out: &mut Vec<Out>) {
        let mut seen = std::collections::BTreeSet::new();
        for v in view {
            seen.insert(v.group);
            let g = self.groups.entry(v.group).or_default();
            if g.leader.is_none_or(|l| !v.voters.contains(&l)) {
                g.leader = v.voters.first().copied();
            }
            g.voters = v.voters;
            g.restored_as = v.restored_as;
        }
        let gone: Vec<GroupId> = self.groups.keys().filter(|g| !seen.contains(g)).copied().collect();
        let mut again = Vec::new();
        for g in gone {
            if let Some(mut grp) = self.groups.remove(&g) {
                again.extend(grp.take_waiting());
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

    /// Reset group `g` and resolve its waiting parts again.
    fn reset(&mut self, g: GroupId, leader: Option<Option<NodeId>>, out: &mut Vec<Out>) {
        let Some(grp) = self.groups.get_mut(&g) else { return };
        grp.reset(&mut self.stats);
        if let Some(hint) = leader {
            grp.leader = hint.or_else(|| next_voter(&grp.voters, grp.leader));
        }
        let again = grp.take_waiting();
        for p in again {
            self.resolve(p, out);
        }
    }

    fn node_lost(&mut self, node: NodeId, out: &mut Vec<Out>) {
        self.lanes.retain(|(n, _), _| *n != node);
        let lost: Vec<u64> = self.upstream.iter().filter(|(_, u)| u.node == node).map(|(a, _)| *a).collect();
        for a in lost {
            self.upstream.remove(&a);
        }
        let led: Vec<GroupId> = self.groups.iter().filter(|(_, g)| g.leader == Some(node) || g.info.as_ref().is_some_and(|i| i.node == node)).map(|(id, _)| *id).collect();
        for g in led {
            self.reset(g, Some(None), out);
        }
    }

    fn info_done(&mut self, ask: u64, result: Result<FeedInfoAnswer, Upstream>, out: &mut Vec<Out>) {
        let Some(up) = self.upstream.remove(&ask) else { return };
        self.lanes.remove(&(up.node, None));
        let (infos, not_leader) = match result {
            Ok(a) => a,
            Err(Upstream::Lost) => return self.node_lost(up.node, out),
            // Not ready: the parts waiting are answered "retry later".
            Err(Upstream::Retry) => {
                for (g, _, _) in up.parts {
                    let Some(grp) = self.groups.get_mut(&g) else { continue };
                    grp.info_asked = false;
                    for p in std::mem::take(&mut grp.want_info) {
                        self.done(p, PartOut::Retry);
                    }
                }
                return;
            }
        };
        for (g, hint) in not_leader {
            self.reset(g, Some(hint), out);
        }
        for info in infos {
            self.take_info(up.node, info, out);
        }
    }

    fn take_info(&mut self, node: NodeId, info: FeedInfo, out: &mut Vec<Out>) {
        let Some(grp) = self.groups.get_mut(&info.group) else { return };
        let Ok(history) = FeedHistory::from_parts(info.terms, info.restored) else { return };
        if grp.info.as_ref().is_some_and(|i| i.term != info.term || i.node != node) {
            grp.reset(&mut self.stats);
        }
        grp.leader = Some(node);
        grp.info_asked = false;
        grp.info = Some(Info { node, term: info.term, applied: info.applied, stored: info.stored, history });
        let again = std::mem::take(&mut grp.want_info);
        for p in again {
            self.resolve(p, out);
        }
    }

    fn read_done(&mut self, ask: u64, result: Result<FeedAnswer, Upstream>, out: &mut Vec<Out>) {
        let Some(up) = self.upstream.remove(&ask) else { return };
        if self.lanes.get(&(up.node, up.lane)) == Some(&ask) {
            self.lanes.remove(&(up.node, up.lane));
        }
        let (chunks, not_leader, rewound) = match result {
            Ok(a) => a,
            Err(Upstream::Lost) => return self.node_lost(up.node, out),
            Err(Upstream::Retry) => {
                // The leader is busy: the parts waiting on these
                // positions are answered "retry later", as it would.
                for (g, pos, _) in up.parts.iter().filter(|_| up.lane == Some(Lane::Back)) {
                    let Some(grp) = self.groups.get_mut(g) else { continue };
                    if let Some(i) = grp.back.iter().position(|(f, _)| f.pos == *pos) {
                        let (_, parts) = grp.back.remove(i);
                        for p in parts {
                            self.done(p, PartOut::Retry);
                        }
                    }
                }
                return;
            }
        };
        for (g, hint) in not_leader {
            if let Some(sg) = up.parts.iter().find(|(_, p, _)| p.group == g).map(|(sg, _, _)| *sg) {
                self.reset(sg, Some(hint), out);
            }
        }
        for w in rewound {
            if let Some(sg) = up.parts.iter().find(|(_, p, _)| p.group == w.group).map(|(sg, _, _)| *sg) {
                self.reset(sg, None, out);
            }
        }
        for c in chunks {
            let Some(&(sg, asked, epoch)) = up.parts.iter().find(|(_, p, _)| p.group == c.group) else { continue };
            // Asked before the group was reset: its history may be gone.
            if self.groups.get(&sg).is_some_and(|g| g.epoch == epoch) {
                self.chunk(sg, asked, up.lane, c, out);
            }
        }
    }

    /// A leader's chunk for the position `asked` of group `sg`.
    fn chunk(&mut self, sg: GroupId, asked: FeedPos, lane: Option<Lane>, c: FeedChunk, out: &mut Vec<Out>) {
        let Some(grp) = self.groups.get_mut(&sg) else { return };
        // A record of a newer term than the info: a new leadership.
        let newer = c.records.iter().any(|r| FeedRecordRef::parse(r).is_ok_and(|r| grp.info.as_ref().is_some_and(|i| r.mark.term > i.term)));
        if newer {
            grp.reset(&mut self.stats);
        }
        let span = Span { from: asked, records: c.records, next: c.next, at_end: c.at_end };
        let moved = !span.records.is_empty() || span.next != asked;
        if grp.tail == Some(asked) && moved {
            grp.tail = Some(span.next);
        }
        if lane == Some(Lane::Back) && span.at_end && span.records.is_empty() && grp.tail.is_none() {
            grp.tail = Some(asked);
        }
        grp.cache.get_or_insert_with(|| Cache::new(self.cfg.cache_bytes)).insert(span);
        let mut again = match grp.back.iter().position(|(f, _)| f.pos == asked) {
            Some(i) => grp.back.remove(i).1,
            None => Vec::new(),
        };
        if moved || newer {
            again.append(&mut grp.parked);
        }
        if newer {
            again.extend(grp.take_waiting());
        }
        for p in again {
            self.resolve(p, out);
        }
    }

    /// Send what waits: info asks, back positions, tail asks, one ask in
    /// flight per node and lane.
    fn pump(&mut self, out: &mut Vec<Out>) {
        let mut info: BTreeMap<NodeId, Vec<GroupId>> = BTreeMap::new();
        let mut back: BTreeMap<NodeId, Vec<(GroupId, FeedFrom)>> = BTreeMap::new();
        let mut tail: BTreeMap<NodeId, Vec<(GroupId, FeedFrom)>> = BTreeMap::new();
        let now = self.now;
        for (id, g) in &self.groups {
            let Some(node) = g.leader else { continue };
            if !g.want_info.is_empty() && !g.info_asked {
                info.entry(node).or_default().push(*id);
            }
            if let Some((f, _)) = g.back.first() {
                back.entry(node).or_default().push((*id, f.clone()));
            }
            if let Some(t) = g.tail.filter(|_| !g.parked.is_empty() || g.tail_until > now) {
                tail.entry(node).or_default().push((*id, FeedFrom { pos: t, checkpoints: Vec::new() }));
            }
        }
        for (node, groups) in info {
            if self.lanes.contains_key(&(node, None)) {
                continue;
            }
            for g in &groups {
                self.groups.get_mut(g).expect("held").info_asked = true;
            }
            let ask = self.req();
            self.stats.infos += 1;
            self.lanes.insert((node, None), ask);
            self.upstream.insert(ask, Upstreaming { node, lane: None, parts: groups.iter().map(|g| (*g, FeedPos::start(*g), 0)).collect() });
            out.push(Out::Info { ask, node, groups });
        }
        for (lane, wanted) in [(Lane::Back, back), (Lane::Tail, tail)] {
            for (node, parts) in wanted {
                if let Some(ask) = self.lanes.get(&(node, Some(lane))) {
                    // A tail ask held with the same groups at the same
                    // positions waits on; a changed set replaces it.
                    let same = self.upstream.get(ask).is_some_and(|u| u.parts.len() == parts.len() && u.parts.iter().zip(&parts).all(|(a, b)| a.0 == b.0 && a.1 == b.1.pos && a.2 == self.groups.get(&b.0).map_or(0, |g| g.epoch)));
                    if lane == Lane::Back || same {
                        continue;
                    }
                }
                let ask = self.req();
                let wait_ms = if lane == Lane::Tail { FEED_WAIT_MS_MAX } else { 0 };
                match lane {
                    Lane::Back => self.stats.back_positions += parts.len() as u64,
                    Lane::Tail => self.stats.tail_positions += parts.len() as u64,
                }
                self.lanes.insert((node, Some(lane)), ask);
                let epoch = |g: &GroupId| self.groups.get(g).map_or(0, |grp| grp.epoch);
                let asked = parts.iter().map(|(g, f)| (*g, f.pos, epoch(g))).collect();
                self.upstream.insert(ask, Upstreaming { node, lane: Some(lane), parts: asked });
                out.push(Out::Read { ask, node, lane, from: parts.into_iter().map(|(_, f)| f).collect(), wait_ms });
            }
        }
    }
}

/// The next voter after `current` (a leader that went), round the list.
fn next_voter(voters: &[NodeId], current: Option<NodeId>) -> Option<NodeId> {
    let i = current.and_then(|c| voters.iter().position(|v| *v == c)).map_or(0, |i| i + 1);
    voters.get(i % voters.len().max(1)).copied()
}

/// An ask's answer: every part as settled, a waiting one as the leader
/// answers a reader at the end.
fn finish(a: AskState) -> Answer {
    let (mut chunks, mut not_leader, mut rewound) = (Vec::new(), Vec::new(), Vec::new());
    for (from, state) in a.from.iter().zip(a.states) {
        let pos = from.pos;
        match state {
            PartState::Done(PartOut::Retry) => return Answer::Retry,
            PartState::Done(PartOut::Chunk(c)) => chunks.push(c),
            PartState::Done(PartOut::Rewound(to)) => rewound.push(FeedRewound { group: pos.group, to }),
            PartState::Done(PartOut::NotLeader(hint)) => not_leader.push((pos.group, hint)),
            PartState::Pending | PartState::Parked => chunks.push(FeedChunk { group: pos.group, records: FeedRecords::new(), next: pos, at_end: true }),
        }
    }
    Answer::Feed((chunks, not_leader, rewound))
}
