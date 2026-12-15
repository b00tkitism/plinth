//! A leader's part of the applied-change feed (`crate::feed`): one group's
//! records after a reader's position, read from its warm segments.
//!
//! - The open segment is read up to what the writer has written
//!   (`Writer::warm_written`), never past it, and never waits for a write
//!   in flight.
//! - A closed segment is read in windows; a short read that ends at the
//!   segment's trailer is its end. A segment gone from the local disk is
//!   fetched from S3 by the read path (`Reads`), under the group that wrote
//!   it: a restored group serves its old group's segments up to its
//!   restore point.
//! - The next segment after a closed one, or a group's first, is named by
//!   the helper (`FromEngine::NextSegment`).
//! - A segment that fails to read is looked up the same way, as the first
//!   at or after it: if the helper names a later one, a power loss took it
//!   whole (it held nothing of the history) and the reader goes on there;
//!   if it names the segment itself, the fault passes and the reader
//!   retries later.
//!
//! A reader at the end of what this leader has written gets an empty
//! answer at once, without a read: the end of the last landed write that
//! held a feed record (`fed_to`) says there is nothing newer.
//!
//! While a reader waits there, the group's slices keep their feed records
//! and what those attach in RAM (`FeedTail`, `State::keep_feed_tails`):
//! once the step's write lands, the readers at the group's end are
//! answered from it, as a scan of the segment would answer them, with no
//! read of the step's other records. A reader anywhere else, or a step
//! not kept, is read from the segment as before.

use super::*;
use crate::feed::{scan, scan_tail, waits, Outside, PartDone, PartOf, PartOut, Scanned, Stop, FEED_REPLY_MAX};
use plinth_core::feed::{FeedChunk, FeedFrom, FeedMark, FeedPos, FeedRecord, FEED_WAIT_MS_MAX};
use plinth_core::limits::FEED_RECORD_MAX;
use plinth_state::feed::{FeedCheck, FeedTail};
use plinth_state::warm::segment_path;
use plinth_state::FileRead;

/// Most feed read jobs and lookups in flight per group: more is refused
/// ("retry later", `Refusal::ReadFeed`).
pub(crate) const FEED_JOBS_MAX: usize = 1_024;
/// A lookup the helper never answered (its link went) is forgotten after
/// this long; the ask it was for is answered by its own timeout.
const LOOKUP_FORGET_MS: u64 = 60_000;
/// Slices keep their feed records in RAM this long after a reader last
/// asked at the group's end: past the longest wait, a reader still there
/// has asked again.
const TAIL_WATCH_MS: u64 = 2 * FEED_WAIT_MS_MAX as u64;
/// Most kept steps whose writes have not landed: more are dropped, oldest
/// first (their readers read the segment).
const TAILS_IN_FLIGHT_MAX: usize = 2;

/// The feed side of one leader.
pub(crate) struct FeedServe {
    reads: Reads<FeedJob, ()>,
    /// `NextSegment` requests in flight.
    lookups: FastMap<u64, Lookup>,
    /// Where the last landed write that held a feed record ended: its
    /// segment and the segment's length after it.
    fed_to: Option<(LogIndex, u64)>,
    /// The newest landed step's feed records, kept in RAM while a reader
    /// waits at the group's end.
    tail: Option<FeedTail>,
    /// Kept steps whose writes have not landed, oldest first.
    tails_written: VecDeque<FeedTail>,
    /// Until when slices keep their feed records (`TAIL_WATCH_MS` after a
    /// reader last asked at the end); `None`: they do not.
    watch_until: Option<Mono>,
}

/// Whose segments a part reads, and up to where.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Source {
    /// The group that wrote the segments.
    owner: GroupId,
    /// For a group this one was restored from: the restore point, and the
    /// group whose history goes on after it.
    restore: Option<(LogIndex, GroupId)>,
}

impl Source {
    fn below(&self) -> Option<LogIndex> {
        self.restore.map(|(s, _)| LogIndex(s.0 + 1))
    }

    /// The reader's position once this source has nothing more: the start
    /// of the next group of the history.
    fn hop(&self, pos: FeedPos) -> Option<FeedPos> {
        self.restore.map(|(_, next)| FeedPos { group: next, seg: LogIndex(0), offset: 0, last: pos.last })
    }
}

struct FeedJob {
    part: PartOf,
    pos: FeedPos,
    src: Source,
    budget: usize,
    /// Bytes asked for.
    asked: u32,
    /// The window reaches the end of what is written (the open segment).
    whole: bool,
    /// The records scanned, waiting for attachments outside their window.
    scanned: Option<Scanned>,
    /// The file offset of the one read that covers every attachment
    /// outside the window (`cover`); `None`: one read each.
    cover: Option<u64>,
    /// The window was a record's whole frame (`Stop::Big`).
    reread: bool,
}

/// Widest span of segment bytes read at once for the attachments outside
/// a window: a record's attachments usually lie just before it, so one
/// read takes them all and holds one read slot, not one per attachment.
const COVER_SPAN_MAX: u64 = 4 * FEED_RECORD_MAX as u64;

/// The reads for the attachments `outside` a window of segment `path`:
/// one covering them all if they span at most `COVER_SPAN_MAX` bytes
/// (and its offset), else one each.
fn outside_reads(path: &str, outside: &[Outside]) -> (Vec<FileRead>, Option<u64>) {
    let lo = outside.iter().map(|o| o.offset).min().unwrap_or(0);
    let hi = outside.iter().map(|o| o.offset + u64::from(o.len)).max().unwrap_or(0);
    if hi - lo <= COVER_SPAN_MAX {
        return (vec![FileRead { path: path.to_string(), offset: lo, len: (hi - lo) as u32, keep: false }], Some(lo));
    }
    (outside.iter().map(|o| FileRead { path: path.to_string(), offset: o.offset, len: o.len, keep: false }).collect(), None)
}

/// What a lookup asks the helper about the position's segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ask {
    /// The segment after it: its end was read (or the start, at 0).
    After,
    /// The first segment at or after it: its read failed, and this says
    /// whether it still exists.
    From,
}

struct Lookup {
    part: PartOf,
    /// The position whose segment ended (or the start, at segment 0), or
    /// whose read failed.
    pos: FeedPos,
    ask: Ask,
    src: Source,
    /// Records read before the segment's end, sent with the answer.
    records: Vec<FeedRecord>,
    at: Mono,
}

impl FeedServe {
    pub fn new(group: GroupId) -> Self {
        Self { reads: Reads::new(group, Lane::Feed).reading_written(), lookups: FastMap::default(), fed_to: None, tail: None, tails_written: VecDeque::new(), watch_until: None }
    }

    /// Jobs and lookups in flight.
    fn busy(&self) -> usize {
        self.reads.len() + self.lookups.len()
    }
}

/// Fill the attachments `scanned` lists as outside its window from
/// `span`, the segment's bytes from offset `lo` (`outside_reads`). False
/// if the span ends before one of them.
fn fill_from_span(scanned: &mut Scanned, lo: u64, span: &[u8]) -> bool {
    for o in &scanned.outside {
        let from = (o.offset - lo) as usize;
        let Some(bytes) = span.get(from..from + o.len as usize) else { return false };
        scanned.records[o.record].items[o.item].attached[o.attach] = bytes.to_vec();
    }
    true
}

/// `stop`'s slot in `FeedStats::stops` (`stats::STOPS` order).
fn stop_slot(stop: Stop) -> usize {
    match stop {
        Stop::WindowEnd => 0,
        Stop::Budget => 1,
        Stop::Trailer => 2,
        Stop::Restore => 3,
        Stop::Big { .. } => 4,
        Stop::Damaged => 5,
        Stop::Stale => 6,
    }
}

impl<E: NodeEngine> Leader<E> {
    /// One group's part of a `ReadFeed`: the position checked against the
    /// group's history first (`FeedHistory::check`). A position past the
    /// applied end is settled by the raft log (`term_at`): the same term at
    /// its index will be applied here, so it waits; another term, or none,
    /// means its records were lost. `Some` if answered at once, else the
    /// answer ends in `sink.feed_done`.
    pub(crate) fn feed_ask(&mut self, part: PartOf, from: &FeedFrom, budget: usize, term_at: impl Fn(LogIndex) -> Option<u64>, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> Option<PartOut> {
        let pos = from.pos;
        self.stats.feed.parts += 1;
        // Loading or replaying: the history is not all here yet.
        if self.phase != Phase::Serving {
            return Some(waits(pos));
        }
        let (me, applied) = (self.group, self.state.applied());
        let history = self.state.feed_history();
        let holds = match history.check(me, applied, &pos) {
            FeedCheck::Holds => true,
            FeedCheck::Ahead if term_at(pos.last.index) == Some(pos.last.term) => return Some(waits(pos)),
            FeedCheck::Ahead | FeedCheck::Lost | FeedCheck::Foreign => false,
        };
        if !holds {
            return Some(PartOut::Rewound(history.rewind_to(me, applied, from)));
        }
        self.feed_part(part, pos, budget, env, sink)
    }

    /// True if this leader serves `group`'s positions.
    pub(crate) fn feed_serves(&self, group: GroupId) -> bool {
        self.feed_source(group).is_some()
    }

    /// One group's part of a `ReadFeed`, after its position was found in
    /// the history.
    fn feed_part(&mut self, part: PartOf, pos: FeedPos, budget: usize, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> Option<PartOut> {
        let src = match self.feed_source(pos.group) {
            Some(s) => s,
            None => return Some(PartOut::NotLeader(None)),
        };
        // A segment is named by its first index: one the old group opened
        // past the restore point holds nothing of this history (and was
        // perhaps never closed, so never uploaded).
        if let (Some(hop), Some(below)) = (src.hop(pos), src.below()) {
            if pos.seg >= below {
                return Some(PartOut::Chunk(FeedChunk { group: pos.group, records: Vec::new(), next: hop, at_end: false }));
            }
        }
        if self.feed.busy() >= FEED_JOBS_MAX {
            self.stats.refused.add(Refusal::ReadFeed);
            return Some(PartOut::Busy);
        }
        if pos.seg == LogIndex(0) {
            self.feed_lookup(part, pos, src, Vec::new(), Ask::After, sink);
            return None;
        }
        let (asked, whole) = if src.owner == self.group {
            if pos.seg > self.state.applied() {
                self.stats.feed.waits += 1;
                return Some(waits(pos));
            }
            // Held by the writer, or open in the state: bounded by what is
            // written. Neither: closed, complete on disk or in S3.
            let open = self.state.open_segment().filter(|o| o.index == pos.seg).map(|o| o.len);
            match self.writer.warm_written(pos.seg).or(open) {
                Some(end) => {
                    // Past the last landed feed record: nothing newer to read.
                    let caught_up = self.feed.fed_to.is_some_and(|(seg, e)| seg == pos.seg && pos.offset >= e);
                    if pos.offset >= end || caught_up {
                        self.stats.feed.waits += 1;
                        self.feed_watch(sink.now);
                        return Some(waits(pos));
                    }
                    if let Some(out) = self.feed_from_tail(part, pos, budget, end, sink) {
                        return Some(out);
                    }
                    let left = end - pos.offset;
                    let window = left.min(budget.min(FEED_REPLY_MAX) as u64);
                    (window as u32, window == left)
                }
                None => (budget.min(FEED_REPLY_MAX) as u32, false),
            }
        } else {
            (budget.min(FEED_REPLY_MAX) as u32, false)
        };
        self.feed_read(FeedJob { part, pos, src, budget, asked, whole, scanned: None, cover: None, reread: false }, Round::First, env, sink)
    }

    /// A reader waits at the group's end: keep the slices' feed records in
    /// RAM for a while (`TAIL_WATCH_MS`).
    fn feed_watch(&mut self, now: Mono) {
        if self.feed.watch_until.is_none() {
            self.state.keep_feed_tails(true);
        }
        self.feed.watch_until = Some(now.plus_ms(TAIL_WATCH_MS));
    }

    /// Answer a part of this leader's own group at `pos` from the newest
    /// landed step kept in RAM, if it holds the position (`scan_tail`);
    /// `end` is how far the segment is written.
    fn feed_from_tail(&mut self, part: PartOf, pos: FeedPos, budget: usize, end: u64, sink: &mut Sink<E>) -> Option<PartOut> {
        let tail = self.feed.tail.as_ref()?;
        let history = self.state.feed_history();
        let held = |m: FeedMark| history.term_at(m.index) == Some(m.term);
        let scanned = scan_tail(tail, pos, budget.min(FEED_REPLY_MAX), &held)?;
        // A record the history does not hold: the segment's next one is
        // looked up, as a read of it would.
        if scanned.stop == Stop::Stale {
            return None;
        }
        self.stats.feed.tail_answers += 1;
        self.stats.feed.stops[stop_slot(scanned.stop)] += 1;
        self.feed_watch(sink.now);
        let src = Source { owner: self.group, restore: None };
        let whole = scanned.next.offset >= end;
        let job = FeedJob { part, pos, src, budget, asked: 0, whole, scanned: None, cover: None, reread: false };
        self.feed_answer(job, scanned, sink)
    }

    /// Where `group`'s segments come from for this leader: its own, or a
    /// group it was restored from. `None` if neither.
    fn feed_source(&self, group: GroupId) -> Option<Source> {
        if group == self.group {
            return Some(Source { owner: group, restore: None });
        }
        let from = self.state.feed_history().restored();
        let i = from.iter().position(|(g, _)| *g == group)?;
        let next = from.get(i + 1).map_or(self.group, |(g, _)| *g);
        Some(Source { owner: group, restore: Some((from[i].1, next)) })
    }

    fn feed_read(&mut self, job: FeedJob, round: Round, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> Option<PartOut> {
        let read = FileRead { path: segment_path(job.src.owner, job.pos.seg), offset: job.pos.offset, len: job.asked, keep: false };
        self.stats.feed.reads += 1;
        let done = self.feed.reads.start(vec![read], (), job, round, &self.writer, env.disk, sink)?;
        self.feed_read_done(done, env, sink)
    }

    /// A feed read finished (or was refused): answer its part, or read on.
    fn feed_read_done(&mut self, done: ReadDone<FeedJob, ()>, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> Option<PartOut> {
        let ReadDone { purpose: mut job, result, .. } = done;
        let mut data = match result {
            Ok(data) => data,
            Err(ReadFail::Busy | ReadFail::Expired) => {
                self.stats.refused.add(Refusal::ReadFeed);
                return Some(PartOut::Busy);
            }
            Err(ReadFail::Io(why)) => {
                warn!(self.log, "feed read failed"; "group" => self.group.0, "segment" => job.pos.seg.0, "error" => why);
                // Gone for good, or a fault that passes: the helper's
                // listing says which (`on_next_segment`).
                self.feed_lookup(job.part, job.pos, job.src, Vec::new(), Ask::From, sink);
                return None;
            }
        };
        if let Some(mut scanned) = job.scanned.take() {
            // The attachments outside the window, in `outside` order.
            match job.cover {
                Some(lo) => {
                    let span = data.pop().unwrap_or_default();
                    let filled = fill_from_span(&mut scanned, lo, &span);
                    plinth_core::buf::recycle(span);
                    if !filled {
                        // The segment is shorter than its records say.
                        warn!(self.log, "feed attachment past its segment's end"; "group" => self.group.0, "segment" => job.pos.seg.0);
                        return Some(PartOut::Busy);
                    }
                }
                None => {
                    for (o, bytes) in scanned.outside.iter().zip(data.drain(..)) {
                        scanned.records[o.record].items[o.item].attached[o.attach] = bytes;
                    }
                }
            }
            return self.feed_answer(job, scanned, sink);
        }
        let bytes = data.pop().unwrap_or_default();
        self.stats.feed.read_bytes += bytes.len() as u64;
        // A window shorter than asked: the file ends there (at its trailer).
        let whole = job.whole || bytes.len() < job.asked as usize;
        // A segment a lost window left closed may still be on disk or in
        // S3 under a name this history reuses later: its records are not
        // in the history (raft's log matching), so they are never served.
        let history = self.state.feed_history();
        let held = |m: FeedMark| history.term_at(m.index) == Some(m.term);
        let scanned = scan(&bytes, job.pos, job.src.restore.map(|(s, _)| s), job.budget, &held);
        plinth_core::buf::recycle(bytes);
        self.stats.feed.stops[stop_slot(scanned.stop)] += 1;
        match scanned.stop {
            Stop::Big { .. } if job.reread => {
                // Read whole and still cut: the file ends inside it.
                warn!(self.log, "feed record past its segment's end"; "group" => self.group.0, "segment" => job.pos.seg.0, "offset" => scanned.next.offset);
                Some(PartOut::Busy)
            }
            Stop::Big { frame } if frame <= FEED_REPLY_MAX as u64 => {
                // Read the record whole, from where it starts (the scan
                // passed the records before it).
                job.pos = scanned.next;
                job.asked = frame as u32;
                job.reread = true;
                job.whole = false;
                self.feed_read(job, Round::Later, env, sink)
            }
            Stop::Big { .. } => Some(PartOut::TooLarge),
            Stop::Damaged => {
                warn!(self.log, "feed record damaged"; "group" => self.group.0, "segment" => job.pos.seg.0, "offset" => scanned.next.offset);
                Some(PartOut::Busy)
            }
            _ if !scanned.outside.is_empty() => {
                let (reads, cover) = outside_reads(&segment_path(job.src.owner, job.pos.seg), &scanned.outside);
                self.stats.feed.attach_reads += reads.len() as u64;
                self.stats.feed.attach_bytes += reads.iter().map(|r| u64::from(r.len)).sum::<u64>();
                job.cover = cover;
                job.scanned = Some(scanned);
                job.whole = whole;
                let done = self.feed.reads.start(reads, (), job, Round::Later, &self.writer, env.disk, sink)?;
                self.feed_read_done(done, env, sink)
            }
            _ => {
                job.whole = whole;
                self.feed_answer(job, scanned, sink)
            }
        }
    }

    /// The part's answer from a scan: records and where to go on, or a
    /// lookup of the next segment first.
    fn feed_answer(&mut self, job: FeedJob, scanned: Scanned, sink: &mut Sink<E>) -> Option<PartOut> {
        let Scanned { records, next, stop, .. } = scanned;
        let sent: usize = records.iter().flat_map(|r| &r.items).map(|i| i.bytes.len() + i.attached.iter().map(Vec::len).sum::<usize>()).sum();
        self.stats.feed.sent_bytes += sent as u64;
        if records.is_empty() && next != job.pos && !matches!(stop, Stop::Trailer | Stop::Stale) {
            self.stats.feed.moved += 1;
        }
        let group = job.pos.group;
        let chunk = |records, next, at_end| Some(PartOut::Chunk(FeedChunk { group, records, next, at_end }));
        match stop {
            // Read on in the segment after this one.
            Stop::Trailer | Stop::Stale => {
                self.feed_lookup(job.part, next, job.src, records, Ask::After, sink);
                None
            }
            Stop::Restore => match job.src.hop(next) {
                Some(hop) => chunk(records, hop, false),
                None => chunk(records, next, true),
            },
            // Everything written was read: nothing more yet.
            Stop::WindowEnd => chunk(records, next, job.whole),
            _ => chunk(records, next, false),
        }
    }

    /// Ask the helper for the segment after `pos.seg` (the first at 0),
    /// or for the first at or after it (`Ask`).
    fn feed_lookup(&mut self, part: PartOf, pos: FeedPos, src: Source, records: Vec<FeedRecord>, ask: Ask, sink: &mut Sink<E>) {
        let after = match ask {
            Ask::After => pos.seg,
            // A segment read is never of segment 0 (that is a lookup).
            Ask::From => LogIndex(pos.seg.0 - 1),
        };
        let request = sink.next_segment(self.group, src.owner, after, src.below());
        self.feed.lookups.insert(request, Lookup { part, pos, ask, src, records, at: sink.now });
    }

    /// `ToEngine::NextSegment`. True if the request was ours.
    pub(crate) fn on_next_segment(&mut self, request: u64, result: Result<Option<LogIndex>, String>, sink: &mut Sink<E>) -> bool {
        let Some(l) = self.feed.lookups.remove(&request) else { return false };
        let group = l.pos.group;
        // The segment whose read failed still exists, or may: the fault
        // (disk, S3, the listing) passes, so retry later. Else it is gone:
        // read on in the next one, as after its end.
        if l.ask == Ask::From {
            let may_exist = match &result {
                Ok(next) => *next == Some(l.pos.seg),
                Err(why) => {
                    warn!(self.log, "failed feed segment not listed"; "group" => self.group.0, "of" => l.src.owner.0, "error" => why);
                    true
                }
            };
            if may_exist {
                sink.feed_done.push(PartDone { of: l.part, out: PartOut::Busy });
                return true;
            }
        }
        // A name this history has not written yet (a stale local file a
        // lost window left), or not after the position: nothing yet.
        let unwritten = |seg: LogIndex| seg <= l.pos.seg || (l.src.owner == self.group && seg > self.state.applied());
        let (next, at_end) = match result {
            Ok(Some(seg)) if unwritten(seg) => (l.pos, true),
            Ok(Some(seg)) => (FeedPos { group: l.src.owner, seg, offset: 0, last: l.pos.last }, false),
            Ok(None) => match l.src.hop(l.pos) {
                Some(hop) => (hop, false),
                // Nothing after it yet.
                None => (l.pos, true),
            },
            Err(why) => {
                warn!(self.log, "next feed segment unknown"; "group" => self.group.0, "of" => l.src.owner.0, "error" => why);
                (l.pos, true)
            }
        };
        if l.records.is_empty() && next != l.pos {
            self.stats.feed.moved += 1;
        }
        let out = PartOut::Chunk(FeedChunk { group, records: l.records, next, at_end });
        sink.feed_done.push(PartDone { of: l.part, out });
        true
    }

    /// True if IO token `seq` is a feed read's.
    pub(crate) fn feed_owns(&self, seq: u64) -> bool {
        self.feed.reads.owns(seq)
    }

    /// IO for a feed read (`feed_owns`).
    pub(crate) fn feed_io(&mut self, seq: u64, input: Input, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let done = match input {
            Input::Opened { result, .. } => self.feed.reads.on_opened(seq, result, env.disk, sink),
            Input::Read { result, .. } => self.feed.reads.on_read(seq, result, env.disk, sink).into_iter().collect(),
            _ => Vec::new(),
        };
        for d in done {
            self.feed_finished(d, env, sink);
        }
    }

    /// A fetch for a feed read came back. True if it was ours.
    pub(crate) fn feed_fetched(&mut self, request: u64, result: Result<String, String>, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> bool {
        if !self.feed.reads.owns_fetch(request) {
            return false;
        }
        if let Some(d) = self.feed.reads.on_fetched(request, result, env.disk, sink) {
            self.feed_finished(d, env, sink);
        }
        true
    }

    /// Reads came free: start the next queued feed read. True if one was
    /// answered.
    pub(crate) fn feed_start_next(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> bool {
        match self.feed.reads.start_next(&self.writer, env.disk, sink) {
            Some(d) => {
                self.feed_finished(d, env, sink);
                true
            }
            None => false,
        }
    }

    fn feed_finished(&mut self, done: ReadDone<FeedJob, ()>, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let part = done.purpose.part;
        if let Some(out) = self.feed_read_done(done, env, sink) {
            sink.feed_done.push(PartDone { of: part, out });
        }
    }

    /// Our writer finished a write of `path`; `fed`: it held a feed record.
    pub(crate) fn feed_written(&mut self, w: &Written, sink: &mut Sink<E>) {
        if let (WriteKind::Warm(seg), true) = (&w.kind, w.fed) {
            self.feed.fed_to = Some((*seg, w.len));
            self.feed_tail_landed(*seg, w.len);
            sink.feed_landed.push(self.group);
        }
    }

    /// A slice's write is handed to the writer with its feed records kept
    /// in RAM (`FileWrite::tail`): it serves readers once the write lands.
    pub(crate) fn feed_tail_written(&mut self, tail: FeedTail) {
        let kept = &mut self.feed.tails_written;
        if kept.len() >= TAILS_IN_FLIGHT_MAX {
            kept.pop_front();
        }
        kept.push_back(tail);
    }

    /// The write of segment `seg` up to `len` landed: the newest kept step
    /// it holds serves readers, older ones go. A step not kept leaves none:
    /// its readers read the segment.
    fn feed_tail_landed(&mut self, seg: LogIndex, len: u64) {
        let mut landed = None;
        while let Some(t) = self.feed.tails_written.front() {
            if t.seg > seg || (t.seg == seg && t.end() > len) {
                break;
            }
            landed = self.feed.tails_written.pop_front();
        }
        self.feed.tail = landed.filter(|t| t.seg == seg);
    }

    /// Stop keeping slices' feed records once no reader asked at the end
    /// for `TAIL_WATCH_MS`.
    fn feed_unwatch_idle(&mut self, now: Mono) {
        if self.feed.watch_until.is_some_and(|until| now >= until) {
            self.feed_unwatch();
        }
    }

    fn feed_unwatch(&mut self) {
        self.feed.watch_until = None;
        self.state.keep_feed_tails(false);
        self.feed.tail = None;
        self.feed.tails_written.clear();
    }

    /// Every tick: opens to send again, lookups the helper lost.
    pub(crate) fn feed_tick(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        self.feed.reads.retry_opens(&self.writer, env.disk, sink);
        let now = sink.now;
        self.feed.lookups.retain(|_, l| now.since(l.at) < LOOKUP_FORGET_MS.saturating_mul(1_000_000));
        self.feed_unwatch_idle(now);
    }

    /// Leadership is over: every part in flight is redirected.
    pub(crate) fn feed_abandon(&mut self, hint: Option<NodeId>, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let mut parts: Vec<PartOf> = self.feed.reads.cancel_all(env.disk, sink).into_iter().map(|j| j.part).collect();
        let mut lookups: Vec<(u64, PartOf)> = self.feed.lookups.drain().map(|(r, l)| (r, l.part)).collect();
        lookups.sort_unstable_by_key(|(r, _)| *r);
        parts.extend(lookups.into_iter().map(|(_, p)| p));
        for of in parts {
            sink.feed_done.push(PartDone { of, out: PartOut::NotLeader(hint) });
        }
        // Parked asks on this group run again and are redirected.
        sink.feed_landed.push(self.group);
        self.feed_unwatch();
    }

    /// Bytes the feed holds (reads in flight), for the RAM report.
    pub(crate) fn feed_ram(&self) -> usize {
        let tails = self.feed.tail.iter().chain(&self.feed.tails_written).map(FeedTail::ram_bytes).sum::<usize>();
        self.feed.reads.ram_bytes() + tails
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::feed::{FeedItem, FeedMark};
    use plinth_core::GroupId;

    fn outside(offset: u64, len: u32, attach: usize) -> Outside {
        Outside { record: 0, item: 0, attach, offset, len }
    }

    #[test]
    fn attachments_close_together_are_read_at_once_and_far_apart_one_by_one() {
        let near = [outside(100, 10, 0), outside(50, 5, 1)];
        let (reads, cover) = outside_reads("s", &near);
        assert_eq!(cover, Some(50));
        assert_eq!(reads.iter().map(|r| (r.offset, r.len)).collect::<Vec<_>>(), vec![(50, 60)]);
        let far = [outside(0, 10, 0), outside(COVER_SPAN_MAX, 5, 1)];
        let (reads, cover) = outside_reads("s", &far);
        assert_eq!(cover, None);
        assert_eq!(reads.iter().map(|r| (r.offset, r.len)).collect::<Vec<_>>(), vec![(0, 10), (COVER_SPAN_MAX, 5)]);
        // Exactly the widest span: still one read.
        assert_eq!(outside_reads("s", &[outside(0, 10, 0), outside(COVER_SPAN_MAX - 5, 5, 1)]).1, Some(0));
    }

    #[test]
    fn a_span_fills_each_attachment_or_says_it_is_short() {
        let pos = FeedPos::start(GroupId(1));
        let record = FeedRecord { mark: FeedMark::default(), closing: false, after: pos, items: vec![FeedItem { bytes: vec![], attached: vec![vec![], vec![]] }] };
        let mut scanned = Scanned { records: vec![record], next: pos, stop: Stop::WindowEnd, outside: vec![outside(12, 2, 0), outside(10, 3, 1)] };
        let span: Vec<u8> = (10..20).collect();
        assert!(fill_from_span(&mut scanned, 10, &span));
        assert_eq!(scanned.records[0].items[0].attached, vec![vec![12, 13], vec![10, 11, 12]]);
        assert!(!fill_from_span(&mut scanned, 10, &span[..3]), "a span cut short");
    }
}
