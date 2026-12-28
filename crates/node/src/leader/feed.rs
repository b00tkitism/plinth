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
//! - A reader that has read everything before the newest segment goes on
//!   there, and one that has read everything is at the end: the state knows
//!   (`feed_goes_on`), and no file or store is asked. Any other next
//!   segment is named by the helper (`FromEngine::NextSegment`), from the
//!   local disk without S3 if it can.
//! - A segment that fails to read is looked up the same way, as the first
//!   at or after it: if the helper names a later one, a power loss took it
//!   whole (it held nothing of the history) and the reader goes on there;
//!   if it names the segment itself, the fault passes and the reader
//!   retries later, as after any lookup that fails: it is told that it is at
//!   the end only when it is known to be.
//! - A segment missing from where the next one is looked up (S3 lost it) is
//!   noticed by the segment after it, whose header names the last feed
//!   record before it (`Stop::Gap`), and at the end by the state, which
//!   knows the newest segment: the reader is sent back to it once it can
//!   be read (`feed_back`), and retries until then.
//!
//! - Bytes a read found no feed record in (a stretch written with the
//!   feed off) are noted (`QuietSpans`): a later read for a reader there
//!   starts past them, and one at a closed segment's trailer goes to the
//!   next segment unread, so the stretch is read once a term, whatever
//!   refusals or readers come in between.
//!
//! A reader at the end of what this leader has written gets an empty
//! answer at once, without a read: the end of the last landed write that
//! held a feed record (`fed_to`) says there is nothing newer.
//!
//! While a reader waits there, the group's slices keep their feed records
//! in RAM in the wire form readers are sent (`FeedTail`,
//! `State::keep_feed_tails`): once the step's write lands, every reader at
//! the group's end is answered with ranges of those bytes, as a scan of
//! the segment would answer it, with nothing read, decoded or encoded per
//! reader. A reader anywhere else, or a step not kept, is answered from the
//! segment: its scan encodes the records it sends (`crate::feed::scan`).

use super::lookups::{Lookups, Question, Wanted};
use super::*;
use crate::feed::{scan, scan_tail, waits, PartDone, PartOf, PartOut, QuietSpans, Scanned, Stop, FEED_READ_MIN, FEED_REPLY_MAX};
use plinth_core::feed::{FeedChunk, FeedFrom, FeedMark, FeedPos, FeedRecords, FEED_WAIT_MS_MAX};
use plinth_state::codec::{FRAME_HEADER, RECORD_MAX};
use plinth_state::feed::{FeedCheck, FeedSource, FeedTail, REC_FEED};
use plinth_state::segment::{REC_SEG_HEADER, REC_SEG_TRAILER};
use plinth_state::warm::segment_path;
use plinth_state::FileRead;

/// Most feed read jobs and lookups in flight per group: more is refused
/// ("retry later", `Refusal::ReadFeed`).
pub(crate) const FEED_JOBS_MAX: usize = 1_024;
/// Slices keep their feed records in RAM this long after a reader last
/// asked at the group's end: past the longest wait, a reader still there
/// has asked again.
const TAIL_WATCH_MS: u64 = 2 * FEED_WAIT_MS_MAX as u64;
/// Most segments a leader keeps a span without feed records of
/// (`QuietSpans`).
const QUIET_SEGMENTS_MAX: usize = 64;
/// Most kept steps whose writes have not landed: more are dropped, oldest
/// first (their readers read the segment).
const TAILS_IN_FLIGHT_MAX: usize = 2;

/// The feed side of one leader.
pub(crate) struct FeedServe {
    reads: Reads<FeedJob, ()>,
    /// Next-segment lookups, and the parts that wait for them.
    lookups: Lookups<Lookup>,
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
    /// Spans of segments a read found no feed record in: a reader there is
    /// read on from the span's end (a stretch written with the feed off is
    /// read once this term).
    quiet: QuietSpans,
}

struct FeedJob {
    part: PartOf,
    pos: FeedPos,
    /// The file offset the window is read from: `pos.offset`, or past the
    /// frames an earlier window passed without a feed record
    /// (`Scanned::passed`), the reader staying at `pos`.
    at: u64,
    src: FeedSource,
    budget: usize,
    /// Bytes asked for.
    asked: u32,
    /// The window reaches the end of what is written (the open segment).
    whole: bool,
    /// The records scanned, waiting for attachments outside their window
    /// (`Scanned::holes`).
    scanned: Option<Scanned>,
    /// The window was a record's whole frame (`Stop::Big`).
    reread: bool,
    /// The read only asks whether `pos.seg` can be read, for a reader that
    /// goes back to it from a position in this group (`feed_back`).
    back: Option<GroupId>,
    /// Where the reader still is, in a segment that cannot be read, while
    /// the one after it is read from its start: its header tells whether
    /// the reader has read all of the one it is in.
    left: Option<FeedPos>,
    /// Streaming CRC verification of an oversized non-feed frame
    /// (`> FEED_REPLY_MAX`) in bounded chunks.
    big: Option<BigSkip>,
}

/// Streaming CRC verification of a cut non-feed frame longer than
/// `FEED_REPLY_MAX`: reads fixed-size chunks until `end`, checks the
/// payload's CRC32C, and only then advances past the frame.
struct BigSkip {
    /// File offset where the frame starts.
    start: u64,
    /// File offset where the frame ends (`start + frame`).
    end: u64,
    /// Expected CRC32C from the frame header.
    expected_crc: u32,
    /// Running CRC32C of payload bytes verified so far.
    crc: u32,
    /// First payload byte (record tag), once read.
    tag: Option<u8>,
}

/// True if `tag` names a record kind that can never validly exceed
/// `FEED_REPLY_MAX` (`REC_FEED`, `REC_SEG_HEADER`, `REC_SEG_TRAILER`).
fn is_small_only_tag(tag: u8) -> bool {
    matches!(tag, REC_FEED | REC_SEG_HEADER | REC_SEG_TRAILER)
}

/// Prepare streaming CRC verification for a cut frame at `at` of total length
/// `frame` (`> FEED_REPLY_MAX`), using the prefix already read in `bytes`.
/// Returns `None` if the frame cannot be a valid non-feed warm record.
fn init_big_skip(bytes: &[u8], at: u64, frame: u64) -> Option<BigSkip> {
    let payload_len = frame.checked_sub(FRAME_HEADER as u64)?;
    if payload_len == 0 || payload_len > RECORD_MAX as u64 {
        return None;
    }
    let head = bytes.get(..FRAME_HEADER)?;
    let expected_crc = u32::from_le_bytes([head[4], head[5], head[6], head[7]]);
    let first = bytes.get(FRAME_HEADER..)?;
    if first.len() as u64 >= payload_len {
        return None;
    }
    let tag = first.first().copied();
    if tag.is_some_and(is_small_only_tag) {
        return None;
    }
    let end = at.checked_add(frame)?;
    let crc = crc32c::crc32c_append(0, first);
    Some(BigSkip { start: at, end, expected_crc, crc, tag })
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
    src: FeedSource,
    /// Records read before the segment's end, sent with the answer.
    records: FeedRecords,
    /// The part's budget, to read on with.
    budget: usize,
}

impl FeedServe {
    pub fn new(group: GroupId) -> Self {
        Self { reads: Reads::new(group, Lane::Feed).reading_written(), lookups: Lookups::new(FEED_JOBS_MAX), fed_to: None, tail: None, tails_written: VecDeque::new(), watch_until: None, quiet: QuietSpans::new(QUIET_SEGMENTS_MAX) }
    }

    /// Parts being read, or waiting for a lookup.
    fn busy(&self) -> usize {
        self.reads.len() + self.lookups.waiting()
    }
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
        Stop::Gap { .. } => 7,
    }
}

/// The window of a read from file offset `at` of a segment written up to
/// `end`, within `budget`, and whether it reaches `end`.
fn window_to(end: u64, at: u64, budget: usize) -> (u32, bool) {
    let left = end.saturating_sub(at);
    let window = left.min(budget.min(FEED_REPLY_MAX) as u64);
    (window as u32, window == left)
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
        // Loading or replaying: the history is not all here yet, and nothing
        // tells what lies after the position.
        if self.phase != Phase::Serving {
            self.stats.refused.add(Refusal::ReadFeed);
            return Some(PartOut::Busy);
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
        if let Some((next, at_end)) = self.feed_goes_on(src, pos) {
            if at_end {
                self.stats.feed.waits += 1;
                self.feed_watch(sink.now);
            } else {
                self.stats.feed.moved += 1;
            }
            return Some(PartOut::Chunk(FeedChunk { group: pos.group, records: FeedRecords::new(), next, at_end }));
        }
        // A segment is named by its first index: one the old group opened
        // past the restore point, or a lost window past the applied end,
        // holds nothing of this history (and is perhaps in no store). The
        // reader lacks a record before it.
        if pos.seg >= src.below().unwrap_or(LogIndex(self.state.applied().0 + 1)) {
            self.stats.feed.moved += 1;
            let next = self.feed_newest(pos);
            return Some(PartOut::Chunk(FeedChunk { group: pos.group, records: FeedRecords::new(), next, at_end: false }));
        }
        if self.feed.busy() >= FEED_JOBS_MAX {
            self.stats.refused.add(Refusal::ReadFeed);
            return Some(PartOut::Busy);
        }
        if pos.seg == LogIndex(0) {
            return self.feed_lookup(Lookup { part, pos, ask: Ask::After, src, records: FeedRecords::new(), budget }, env, sink);
        }
        // Where reading starts: past bytes a read found no feed record in.
        let (at, trailer) = self.feed.quiet.read_from(src.owner, pos);
        let (asked, whole) = if src.owner == self.group {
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
                    // At the segment's start only for a reader that lacks
                    // no segment before it: else the header is read.
                    let linked = pos.offset > 0 || self.state.newest_opened().is_some_and(|(seg, before)| seg == pos.seg && pos.has_read(&before));
                    if let Some(out) = linked.then(|| self.feed_from_tail(part, pos, budget, end, env, sink)).flatten() {
                        return Some(out);
                    }
                    if at >= end {
                        self.stats.feed.waits += 1;
                        self.feed_watch(sink.now);
                        return Some(waits(pos));
                    }
                    window_to(end, at, budget)
                }
                None => (budget.min(FEED_REPLY_MAX) as u32, false),
            }
        } else {
            (budget.min(FEED_REPLY_MAX) as u32, false)
        };
        if trailer {
            // Nothing more in the segment: on in the next.
            return self.feed_lookup(Lookup { part, pos, ask: Ask::After, src, records: FeedRecords::new(), budget }, env, sink);
        }
        self.feed_read(FeedJob { part, pos, at, src, budget, asked, whole, scanned: None, reread: false, back: None, left: None, big: None }, Round::First, env, sink)
    }

    /// The position after the last feed record of `group`'s part of the
    /// history: its own, or an old group's up to its restore point.
    fn feed_end(&self, group: GroupId) -> FeedPos {
        self.state.feed_history().end_of(group).unwrap_or(self.state.last_fed())
    }

    /// Where a reader at `pos`, in the segments of `src`, goes on as far as
    /// the state alone tells, and whether that is the end: in the next group
    /// or at the end if it has read every record of this one, in the newest
    /// segment if it has read every record before that. `None`: it has
    /// something to read before. No file and no store is asked, so what the
    /// newest segment holds is read whatever S3 does.
    fn feed_goes_on(&self, src: FeedSource, pos: FeedPos) -> Option<(FeedPos, bool)> {
        if pos.has_read(&self.feed_end(pos.group)) {
            return Some(src.hop(pos).map_or((pos, true), |hop| (hop, false)));
        }
        let (seg, before) = self.state.newest_opened().filter(|(seg, _)| src.owner == self.group && *seg != pos.seg)?;
        pos.has_read(&before).then_some((FeedPos { group: pos.group, seg, offset: 0, last: pos.last }, false))
    }

    /// Where a reader at `pos` that lacks a record of its group's part of
    /// the history, and finds no segment to go on in, is sent: the segment
    /// of the last one, whose header tells of any missing before it.
    fn feed_newest(&self, pos: FeedPos) -> FeedPos {
        let end = self.feed_end(pos.group);
        self.whole_history(pos).unwrap_or(FeedPos { offset: 0, last: pos.last, ..end })
    }

    /// Bytes written of `seg` if it is this leader's open segment; `None`
    /// for closed segments or another group's segments.
    fn feed_open_end(&self, src: FeedSource, seg: LogIndex) -> Option<u64> {
        if src.owner != self.group {
            return None;
        }
        let open = self.state.open_segment().filter(|o| o.index == seg).map(|o| o.len);
        self.writer.warm_written(seg).or(open)
    }

    /// The window of a part's next read, from file offset `at` of segment
    /// `seg`: up to what is written of this leader's open segment
    /// (`whole`: it reaches that end), else the reply's share.
    fn feed_window(&self, src: FeedSource, seg: LogIndex, at: u64, budget: usize) -> (u32, bool) {
        match self.feed_open_end(src, seg) {
            Some(end) => window_to(end, at, budget),
            None => (budget.min(FEED_REPLY_MAX) as u32, false),
        }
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
    fn feed_from_tail(&mut self, part: PartOf, pos: FeedPos, budget: usize, end: u64, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> Option<PartOut> {
        let tail = self.feed.tail.as_ref()?;
        let history = self.state.feed_history();
        let held = |m: FeedMark| history.term_at(m.index) == Some(m.term);
        let (records, next, stop) = scan_tail(tail, pos, budget.min(FEED_REPLY_MAX), &held)?;
        // A record the history does not hold: the segment's next one is
        // looked up, as a read of it would.
        if stop == Stop::Stale {
            return None;
        }
        self.stats.feed.tail_answers += 1;
        self.stats.feed.stops[stop_slot(stop)] += 1;
        self.feed_watch(sink.now);
        let src = FeedSource { owner: self.group, restore: None };
        let whole = next.offset >= end;
        let job = FeedJob { part, pos, at: pos.offset, src, budget, asked: 0, whole, scanned: None, reread: false, back: None, left: None, big: None };
        self.feed_answer(job, records, next, stop, env, sink)
    }

    /// Where `group`'s segments come from for this leader: its own, or a
    /// group it was restored from. `None` if neither.
    fn feed_source(&self, group: GroupId) -> Option<FeedSource> {
        self.state.feed_history().source_of(self.group, group)
    }

    fn feed_read(&mut self, job: FeedJob, round: Round, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> Option<PartOut> {
        let read = FileRead { path: segment_path(job.src.owner, job.pos.seg), offset: job.at, len: job.asked, keep: false };
        self.stats.feed.reads += 1;
        let done = self.feed.reads.start(vec![read], (), job, round, &self.writer, env.disk, sink)?;
        self.feed_read_done(done, env, sink)
    }

    /// A feed read finished (or was refused): answer its part, or read on.
    fn feed_read_done(&mut self, done: ReadDone<FeedJob, ()>, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> Option<PartOut> {
        let ReadDone { purpose: mut job, result, .. } = done;
        if env.fenced {
            if let Ok(data) = result {
                data.into_iter().for_each(plinth_core::buf::recycle);
            }
            return Some(PartOut::Busy);
        }
        if let Some(group) = job.back {
            let Ok(data) = result else { return Some(PartOut::Busy) };
            data.into_iter().for_each(plinth_core::buf::recycle);
            return Some(PartOut::Chunk(FeedChunk { group, records: FeedRecords::new(), next: job.pos, at_end: false }));
        }
        let mut data = match result {
            Ok(data) => data,
            Err(ReadFail::Busy | ReadFail::Expired | ReadFail::Away) => {
                self.stats.refused.add(Refusal::ReadFeed);
                return Some(PartOut::Busy);
            }
            Err(ReadFail::Io(why)) => {
                warn!(self.log, "feed read failed"; "group" => self.group.0, "segment" => job.pos.seg.0, "error" => why);
                if job.left.is_some() {
                    // The segment after the one that cannot be read: nothing
                    // tells yet whether the reader may leave that one.
                    return Some(PartOut::Busy);
                }
                // Gone for good, or a fault that passes: the helper's
                // listing says which (`on_next_segment`).
                return self.feed_lookup(Lookup { part: job.part, pos: job.pos, ask: Ask::From, src: job.src, records: FeedRecords::new(), budget: job.budget }, env, sink);
            }
        };
        if let Some(mut scanned) = job.scanned.take() {
            let filled = data.first().is_some_and(|span| scanned.fill(span));
            data.drain(..).for_each(plinth_core::buf::recycle);
            if !filled {
                return Some(self.feed_damaged(&job, "a record that fails its check", env, sink));
            }
            let (next, stop) = (scanned.next, scanned.stop);
            return self.feed_answer(job, scanned.into_records(), next, stop, env, sink);
        }
        if let Some(mut big) = job.big.take() {
            let bytes = data.pop().unwrap_or_default();
            let got = bytes.len() as u64;
            self.stats.feed.read_bytes += got;
            let short = got != u64::from(job.asked);
            if big.tag.is_none() {
                big.tag = bytes.first().copied();
            }
            let bad_tag = big.tag.is_some_and(is_small_only_tag);
            if !short && !bad_tag {
                big.crc = crc32c::crc32c_append(big.crc, &bytes);
            }
            plinth_core::buf::recycle(bytes);
            if short || bad_tag {
                return Some(self.feed_damaged(&job, "a record past the segment's end", env, sink));
            }
            let next_at = job.at + got;
            if next_at < big.end {
                let left = big.end - next_at;
                job.at = next_at;
                job.asked = left.min(files::CHUNK_BYTES as u64) as u32;
                job.whole = false;
                job.reread = false;
                job.big = Some(big);
                return self.feed_read(job, Round::Later, env, sink);
            }
            if big.crc != big.expected_crc {
                return Some(self.feed_damaged(&job, "a record that fails its check", env, sink));
            }
            self.feed.quiet.note_span(job.src.owner, job.pos, big.start, big.end);
            (job.asked, job.whole) = self.feed_window(job.src, job.pos.seg, big.end, FEED_REPLY_MAX);
            if job.asked == 0 {
                self.stats.feed.waits += 1;
                self.feed_watch(sink.now);
                return Some(waits(job.pos));
            }
            job.at = big.end;
            job.reread = false;
            return self.feed_read(job, Round::Later, env, sink);
        }
        let bytes = data.pop().unwrap_or_default();
        let bytes_len = bytes.len() as u64;
        self.stats.feed.read_bytes += bytes_len;
        // A window shorter than asked: the closed file ends there.
        let cut = !job.whole && bytes.len() < job.asked as usize;
        let whole = job.whole || cut;
        // A segment a lost window left closed may still be on disk or in
        // S3 under a name this history reuses later: its records are not
        // in the history (raft's log matching), so they are never served.
        let history = self.state.feed_history();
        let held = |m: FeedMark| history.term_at(m.index) == Some(m.term);
        let scanned = scan(&bytes, job.at, job.pos, job.src.restore.map(|(s, _)| s), job.budget, &held);
        let big_init = match scanned.stop {
            Stop::Big { frame } if frame > FEED_REPLY_MAX as u64 => init_big_skip(&bytes, job.at, frame),
            _ => None,
        };
        plinth_core::buf::recycle(bytes);
        self.stats.feed.stops[stop_slot(scanned.stop)] += 1;
        let stays = job.left.take().is_some_and(|left| match scanned.before {
            Some(before) => held(before.last) && before.is_past(&left),
            // Only a damaged header says nothing (`feed_leave`).
            None => scanned.stop != Stop::Damaged,
        });
        if stays {
            return Some(PartOut::Busy);
        }
        // A closed file ends with its trailer: a scan that ran past its end
        // followed the length of a damaged frame. (Records it found are
        // answered first: the next read, from after them, ends here again.)
        let lost = cut && scanned.stop == Stop::WindowEnd;
        // An open segment (`job.whole`) is read to an exact frame boundary
        // (`warm_written` / `open_segment`): trailing unparsed bytes or a
        // short read mean a damaged or truncated frame at its end.
        let trailing = job.whole && scanned.stop == Stop::WindowEnd && (scanned.passed < job.at + bytes_len || bytes_len < u64::from(job.asked));
        if scanned.records.is_empty() && scanned.next == job.pos && !lost && !trailing {
            self.feed.quiet.note(job.src.owner, job.pos, &scanned);
        }
        if scanned.stop == Stop::Damaged {
            if scanned.records.is_empty() {
                return Some(self.feed_damaged(&job, "a record that fails its check", env, sink));
            }
            let _ = self.feed_damaged(&job, "a record that fails its check", env, sink);
        }
        if trailing {
            if scanned.records.is_empty() {
                return Some(self.feed_damaged(&job, "a record past the segment's end", env, sink));
            }
            let _ = self.feed_damaged(&job, "a record past the segment's end", env, sink);
        }
        match scanned.stop {
            Stop::Gap { prev } => self.feed_back(job.part, job.pos, prev, job.budget, env, sink),
            Stop::WindowEnd if lost && scanned.records.is_empty() => Some(self.feed_damaged(&job, "no trailer at the segment's end", env, sink)),
            // Read whole and still cut, or extends past the open segment's
            // written length: the file ends inside it.
            Stop::Big { frame } if job.reread || whole || self.feed_open_end(job.src, job.pos.seg).is_some_and(|end| job.at.checked_add(frame).is_none_or(|to| to > end)) => {
                Some(self.feed_damaged(&job, "a record past the segment's end", env, sink))
            }
            Stop::Big { frame } if frame > FEED_REPLY_MAX as u64 => {
                // Non-feed warm frames (unit records, index runs, outbox
                // spills) may exceed `FEED_REPLY_MAX`: stream-verify the full
                // payload's CRC32C in bounded chunks before skipping past it.
                let Some(big) = big_init else {
                    return Some(self.feed_damaged(&job, "a record past the segment's end", env, sink));
                };
                let next_at = job.at + bytes_len;
                let left = big.end - next_at;
                job.at = next_at;
                job.asked = left.min(files::CHUNK_BYTES as u64) as u32;
                job.whole = false;
                job.reread = false;
                job.big = Some(big);
                self.feed_read(job, Round::Later, env, sink)
            }
            Stop::Big { frame } => {
                // Read the record whole, from where it starts (the scan
                // passed the records before it).
                job.pos = scanned.next;
                job.at = scanned.passed;
                job.asked = frame as u32;
                job.reread = true;
                job.whole = false;
                self.feed_read(job, Round::Later, env, sink)
            }
            Stop::WindowEnd if scanned.records.is_empty() && scanned.next == job.pos && !whole && scanned.passed > job.at => {
                // Only frames that are not the feed's: read on past them, in
                // the widest window (a stretch written with the feed off has
                // no record to stop at). The reader stays where it is until
                // a feed record moves it.
                (job.asked, job.whole) = self.feed_window(job.src, job.pos.seg, scanned.passed, FEED_REPLY_MAX);
                if job.asked == 0 {
                    self.stats.feed.waits += 1;
                    self.feed_watch(sink.now);
                    return Some(waits(job.pos));
                }
                job.at = scanned.passed;
                job.reread = false;
                self.feed_read(job, Round::Later, env, sink)
            }
            _ if !scanned.holes.is_empty() => {
                let (lo, hi) = scanned.span;
                let read = FileRead { path: segment_path(job.src.owner, job.pos.seg), offset: lo, len: (hi - lo) as u32, keep: false };
                self.stats.feed.attach_reads += 1;
                self.stats.feed.attach_bytes += hi - lo;
                job.scanned = Some(scanned);
                job.whole = whole && !lost && !trailing;
                let done = self.feed.reads.start(vec![read], (), job, Round::Later, &self.writer, env.disk, sink)?;
                self.feed_read_done(done, env, sink)
            }
            _ => {
                job.whole = whole && !lost && !trailing;
                let (next, stop) = (scanned.next, scanned.stop);
                self.feed_answer(job, scanned.into_records(), next, stop, env, sink)
            }
        }
    }

    /// The segment `job` read is damaged: the helper puts a good copy in its
    /// place, and the reader asks again. What reads passed by the lengths
    /// of its frames is forgotten: one of those may be the damage.
    fn feed_damaged(&mut self, job: &FeedJob, what: &str, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> PartOut {
        warn!(self.log, "feed segment damaged: {}", what; "group" => self.group.0, "of" => job.src.owner.0, "segment" => job.pos.seg.0, "offset" => job.pos.offset);
        self.feed.quiet.forget(job.src.owner, job.pos.seg);
        env.disk.damaged(&segment_path(job.src.owner, job.pos.seg), sink);
        PartOut::Busy
    }

    /// Where a reader at `pos` that has read nothing yet is to start, if
    /// not in this group: at the history's start, in the oldest group this
    /// one was restored from.
    fn whole_history(&self, pos: FeedPos) -> Option<FeedPos> {
        let start = self.state.feed_history().start(self.group);
        (pos.last.index == LogIndex(0) && pos.group != start.group).then_some(start)
    }

    /// The segment at `pos` tells of a record before it that the reader
    /// has not read: the reader goes back to `prev`, the segment before it,
    /// once that can be read (its own header then tells whether another
    /// before it is missing too), and retries later until then: the read
    /// has it fetched, and a fetch that finds it in no store has the
    /// group's helpers store what they hold.
    fn feed_back(&mut self, part: PartOf, pos: FeedPos, prev: (GroupId, LogIndex), budget: usize, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> Option<PartOut> {
        if let Some(start) = self.whole_history(pos) {
            return Some(PartOut::Chunk(FeedChunk { group: pos.group, records: FeedRecords::new(), next: start, at_end: false }));
        }
        let Some(src) = self.feed_source(prev.0) else { return Some(PartOut::Busy) };
        let to = FeedPos { group: prev.0, seg: prev.1, offset: 0, last: pos.last };
        let job = FeedJob { part, pos: to, at: 0, src, budget, asked: FEED_READ_MIN as u32, whole: false, scanned: None, reread: false, back: Some(pos.group), left: None, big: None };
        self.feed_read(job, Round::Later, env, sink)
    }

    /// The segment of the reader's position (`l.pos`) is in no store: read
    /// on from `to`, the start of the next one, if that says that the
    /// reader has read all of the one it is in (`FeedJob::left`).
    fn feed_leave(&mut self, l: &Lookup, to: FeedPos, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> Option<PartOut> {
        let (asked, whole) = self.feed_window(l.src, to.seg, 0, l.budget);
        if asked == 0 {
            // Its first write has not landed.
            return Some(PartOut::Busy);
        }
        let job = FeedJob { part: l.part, pos: to, at: 0, src: l.src, budget: l.budget, asked, whole, scanned: None, reread: false, back: None, left: Some(l.pos), big: None };
        self.feed_read(job, Round::Later, env, sink)
    }

    /// The part's answer from a scan: records and where to go on, or a
    /// lookup of the next segment first.
    fn feed_answer(&mut self, job: FeedJob, records: FeedRecords, next: FeedPos, stop: Stop, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> Option<PartOut> {
        self.stats.feed.sent_bytes += records.wire_len() as u64;
        if records.is_empty() && next != job.pos && !matches!(stop, Stop::Trailer | Stop::Stale) {
            self.stats.feed.moved += 1;
        }
        let group = job.pos.group;
        let chunk = |records, next, at_end| Some(PartOut::Chunk(FeedChunk { group, records, next, at_end }));
        match stop {
            // Read on in the segment after this one.
            Stop::Trailer | Stop::Stale => {
                let l = Lookup { part: job.part, pos: next, ask: Ask::After, src: job.src, records, budget: job.budget };
                if let Some((next, at_end)) = self.feed_goes_on(l.src, l.pos) {
                    return Some(self.feed_moved(l, next, at_end));
                }
                self.feed_lookup(l, env, sink)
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

    /// Ask the helper for the segment after the lookup's `pos.seg` (the first at 0),
    /// or for the first at or after it (`Ask`). The part's answer if it is
    /// known already, or cannot be asked for now.
    fn feed_lookup(&mut self, lookup: Lookup, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> Option<PartOut> {
        let after = match lookup.ask {
            Ask::After => lookup.pos.seg,
            // A segment read is never of segment 0 (that is a lookup).
            Ask::From => LogIndex(lookup.pos.seg.0 - 1),
        };
        let q = Question { owner: lookup.src.owner, after, read: lookup.pos.last.index, below: lookup.src.below() };
        let (me, now) = (self.group, sink.now);
        match self.feed.lookups.want(q, lookup, now, || sink.next_segment(me, q.owner, q.after, q.read, q.below)) {
            Wanted::Waits => None,
            Wanted::Named(l, named) => self.feed_looked_up(l, &Ok(named), env, sink),
            Wanted::Full(l) => Some(self.feed_retry(l)),
        }
    }

    /// `ToEngine::NextSegment`. True if the request was ours.
    pub(crate) fn on_next_segment(&mut self, request: u64, result: Result<Option<LogIndex>, String>, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> bool {
        let Some(waiting) = self.feed.lookups.answered(request, &result, sink.now) else { return false };
        if let Err(why) = &result {
            warn!(self.log, "next feed segment unknown"; "group" => self.group.0, "error" => why);
        }
        for l in waiting {
            let of = l.part;
            if let Some(out) = self.feed_looked_up(l, &result, env, sink) {
                sink.feed_done.push(PartDone { of, out });
            }
        }
        true
    }

    /// The answer of a lookup's part, or a read of the segment it named
    /// first (`None`).
    fn feed_looked_up(&mut self, l: Lookup, result: &Result<Option<LogIndex>, String>, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> Option<PartOut> {
        let (group, owner) = (l.pos.group, l.src.owner);
        // Written since the lookup was sent.
        if let Some((next, at_end)) = self.feed_goes_on(l.src, l.pos) {
            return Some(self.feed_moved(l, next, at_end));
        }
        let Ok(named) = *result else { return Some(self.feed_retry(l)) };
        // The segment whose read failed still exists, or the segment holds a
        // record the reader lacks: the fault (disk, S3) passes, so retry
        // later. Else read on in the next one.
        if (l.ask == Ask::From && named == Some(l.pos.seg)) || self.feed_end(group).is_past(&l.pos) {
            return Some(self.feed_retry(l));
        }
        // A name this history has not written yet (a stale local file a
        // lost window left), or not after the position: none.
        let written = |seg: &LogIndex| *seg > l.pos.seg && (owner != self.group || *seg <= self.state.applied());
        match named.filter(written) {
            Some(seg) => {
                let start = FeedPos { group: owner, seg, offset: 0, last: l.pos.last };
                match l.ask {
                    Ask::After => Some(self.feed_moved(l, start, false)),
                    // The segment that is gone is another history's, or
                    // missing: the next one tells, before the reader leaves
                    // its position.
                    Ask::From => self.feed_leave(&l, start, env, sink),
                }
            }
            // Not on disk yet, or missing.
            None if l.ask == Ask::From => {
                let next = self.feed_newest(l.pos);
                if next.group == l.pos.group {
                    self.feed_leave(&l, next, env, sink)
                } else {
                    Some(self.feed_moved(l, next, false))
                }
            }
            None => {
                let next = self.feed_newest(l.pos);
                Some(self.feed_moved(l, next, false))
            }
        }
    }

    /// A looked-up part's answer: the records read before, on from `next`.
    fn feed_moved(&mut self, l: Lookup, next: FeedPos, at_end: bool) -> PartOut {
        if l.records.is_empty() && next != l.pos {
            self.stats.feed.moved += 1;
        }
        PartOut::Chunk(FeedChunk { group: l.pos.group, records: l.records, next, at_end })
    }

    /// Where a looked-up part goes on is not known now: the records read
    /// before are answered, and the position after them is to be retried
    /// later, as is a part without any.
    fn feed_retry(&mut self, l: Lookup) -> PartOut {
        if l.records.is_empty() {
            self.stats.refused.add(Refusal::ReadFeed);
            return PartOut::Busy;
        }
        PartOut::Chunk(FeedChunk { group: l.pos.group, records: l.records, next: l.pos, at_end: false })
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

    /// The download of `path` ended (`Leader::on_downloaded`).
    pub(crate) fn feed_downloaded(&mut self, path: &str, copy: &Result<String, String>, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        for d in self.feed.reads.on_downloaded(path, copy, env.disk, sink) {
            self.feed_finished(d, env, sink);
        }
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

    /// Reads that waited too long for a segment from S3, or for the
    /// helper to name the next one (`Leader::expire_downloads`).
    pub(crate) fn feed_expire_downloads(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        for d in self.feed.reads.expire_downloads(env.disk, sink.now) {
            self.feed_finished(d, env, sink);
        }
        for l in self.feed.lookups.expire(sink.now) {
            let of = l.part;
            let out = self.feed_retry(l);
            sink.feed_done.push(PartDone { of, out });
        }
    }

    /// Every tick: opens to send again.
    pub(crate) fn feed_tick(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        self.feed.reads.retry_opens(&self.writer, env.disk, sink);
        self.feed_unwatch_idle(sink.now);
    }

    /// Leadership is over: every part in flight is redirected.
    pub(crate) fn feed_abandon(&mut self, hint: Option<NodeId>, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let mut parts: Vec<PartOf> = self.feed.reads.cancel_all(env.disk, sink).into_iter().map(|j| j.part).collect();
        parts.extend(self.feed.lookups.abandon().into_iter().map(|l| l.part));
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
        self.feed.reads.ram_bytes() + tails + self.feed.quiet.ram_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster_tests::{activate, ask, send, ClientFrame, World};
    use crate::testkit::{client_replies, serving_cluster_with};
    use plinth_core::control::ToEngine;
    use plinth_core::io::Listener;
    use plinth_core::request::CoreRequest;
    use plinth_kvtest::{key, Kv, KvReply, KvRequest};
    use plinth_state::codec::{put_record, FRAME_HEADER};
    use plinth_state::feed::{next_frame, REC_FEED};
    use plinth_state::segment::{closed, trailer_record, SegmentEnd};
    use plinth_wire::decode_records;

    fn read_feed(pos: FeedPos, wait_ms: u32, max_bytes: u32) -> KvRequest {
        KvRequest::Core(CoreRequest::ReadFeed {
            from: vec![FeedFrom { pos, checkpoints: Vec::new() }],
            wait_ms,
            max_bytes,
        })
    }

    fn feed_payload(mark: FeedMark, closing: bool, body: &[u8]) -> Vec<u8> {
        let mut p = vec![REC_FEED, u8::from(closing)];
        p.extend_from_slice(&mark.index.0.to_le_bytes());
        p.extend_from_slice(&mark.term.to_le_bytes());
        p.extend_from_slice(&0u64.to_le_bytes());
        p.extend_from_slice(&0u32.to_le_bytes());
        p.extend_from_slice(&1u32.to_le_bytes());
        p.extend_from_slice(&0u32.to_le_bytes());
        p.extend_from_slice(&(body.len() as u32).to_le_bytes());
        p.extend_from_slice(body);
        p
    }

    fn frame_starts(bytes: &[u8]) -> Vec<usize> {
        let (mut at, mut out) = (0, Vec::new());
        while let Some(Ok(f)) = next_frame(bytes, at) {
            out.push(at);
            at += f.frame.len();
        }
        out
    }

    fn damaged_paths(w: &mut World, helper: u64) -> Vec<String> {
        w.take_frames(helper)
            .into_iter()
            .filter_map(|f| match from_bytes::<FromEngine>(&f) {
                Ok(FromEngine::Damaged { path }) => Some(path),
                _ => None,
            })
            .collect()
    }

    fn closed_segment_cluster() -> (World, Vec<u64>, usize, u64, LogIndex, String, FeedMark) {
        let tune = Tune { slice_ms: 200, snapshot_interval_ms: 600_000, ..Tune::default() };
        let (mut w, helpers, l) = serving_cluster_with::<Kv>(tune);
        let g = w.group;
        let k = key(42);
        activate(&mut w, helpers[l], k);
        let client = w.connect_test(l, Listener::Client);
        assert!(matches!(ask(&mut w, client, 1, send(k, 1)), KvReply::Done { .. }));
        assert!(
            w.run_until(5_000, |w| w.nodes[l].leader_state(g).and_then(|st| st.open_segment()).is_some()),
            "no open warm segment: {}",
            w.describe()
        );
        assert!(w.nodes[l].snapshot_soon(g, 0), "leader should schedule snapshot");
        let closed_seg = |w: &World| {
            if w.nodes[l].leader_state(g).and_then(|st| st.open_segment()).is_some() {
                return None;
            }
            w.disks[l]
                .files
                .iter()
                .find(|(p, b)| p.starts_with("warm/1/") && closed(b).is_some())
                .map(|(p, _)| p.clone())
        };
        let mut path = None;
        assert!(
            w.run_until(10_000, |w| {
                path = closed_seg(w);
                path.is_some()
            }),
            "no closed warm segment: {}",
            w.describe()
        );
        let path = path.expect("closed segment");
        let (_, seg) = files::warm_location(&path).expect("warm segment path");
        let end_mark = w.nodes[l].leader_state(g).expect("leader").last_fed().last;
        assert!(end_mark.index.0 > 0, "expected feed mark before close");
        w.run_until(50, |_| false);
        (w, helpers, l, client, seg, path, end_mark)
    }

    fn open_segment_cluster(writes: u64) -> (World, Vec<u64>, usize, u64, LogIndex, String) {
        let tune = Tune { slice_ms: 200, snapshot_interval_ms: 600_000, ..Tune::default() };
        let (mut w, helpers, l) = serving_cluster_with::<Kv>(tune);
        let g = w.group;
        let k = key(42);
        activate(&mut w, helpers[l], k);
        let client = w.connect_test(l, Listener::Client);
        let mut prev_len = 0u64;
        for n in 1..=writes {
            assert!(matches!(ask(&mut w, client, n, send(k, n)), KvReply::Done { .. }));
            assert!(
                w.run_until(5_000, |w| {
                    let Some(open) = w.nodes[l].leader_state(g).and_then(|st| st.open_segment()) else {
                        return false;
                    };
                    let path = segment_path(g, open.index);
                    open.len > prev_len && w.disks[l].files.get(&path).is_some_and(|b| b.len() as u64 == open.len)
                }),
                "write {n} did not land in open segment: {}",
                w.describe()
            );
            prev_len = w.nodes[l].leader_state(g).and_then(|st| st.open_segment()).expect("open segment").len;
        }
        let open = w.nodes[l].leader_state(g).and_then(|st| st.open_segment()).expect("open segment");
        let path = segment_path(g, open.index);
        w.run_until(50, |_| false);
        (w, helpers, l, client, open.index, path)
    }

    /// A valid non-feed warm frame larger than `FEED_REPLY_MAX` must be
    /// stream-CRC-verified and skipped so feed records after it are delivered;
    /// a bit flip in its tail past `FEED_REPLY_MAX` must still be caught and
    /// reported as damaged.
    #[test]
    fn oversized_non_feed_frame_is_crc_verified_and_skipped() {
        let (mut w, helpers, l, client, seg, path, end_mark) = closed_segment_cluster();
        let g = w.group;
        let orig = w.disks[l].files[&path].clone();
        let header = next_frame(&orig, 0).expect("header").expect("valid header").frame.to_vec();
        let big_at = header.len();
        let mut good = header;
        let mut big_payload = vec![0x5au8; FEED_REPLY_MAX + (256 << 10)];
        big_payload[0] = 1;
        put_record(&mut good, &big_payload);
        put_record(&mut good, &feed_payload(end_mark, true, b"after-big"));
        let body_len = good.len() as u64;
        let body_crc = crc32c::crc32c(&good);
        good.extend_from_slice(&trailer_record(&SegmentEnd { len: body_len, records: 3, crc: body_crc }));

        // Flip 1 bit past FEED_REPLY_MAX inside the oversized non-feed frame:
        // streaming CRC must catch it and report damage.
        let mut bad = good.clone();
        bad[big_at + FEED_REPLY_MAX + 100] ^= 1;
        w.disks[l].files.insert(path.clone(), bad);
        w.control(helpers[l], &ToEngine::FileChanged { path: path.clone() });
        w.run_until(50, |_| false);
        let _ = damaged_paths(&mut w, helpers[l]);

        let start = FeedPos { group: g, seg, offset: 0, last: FeedMark::default() };
        let reply = ask(&mut w, client, 10, read_feed(start, 0, 1 << 20));
        assert!(matches!(reply, KvReply::Err(CoreError::RetryLater { .. })), "corrupted tail must fail CRC: {reply:?}");
        assert_eq!(damaged_paths(&mut w, helpers[l]), vec![path.clone()], "corrupted oversized frame must report damaged");

        // Heal with the valid oversized non-feed frame: must stream-verify,
        // skip it, and deliver the feed record after it without reporting damage.
        w.disks[l].files.insert(path.clone(), good);
        w.control(helpers[l], &ToEngine::FileChanged { path: path.clone() });
        w.run_until(50, |_| false);
        let _ = damaged_paths(&mut w, helpers[l]);

        let reply = ask(&mut w, client, 11, read_feed(start, 0, 1 << 20));
        let KvReply::Feed { chunks, not_leader, rewound } = reply else {
            panic!("expected Feed reply past valid oversized non-feed frame, got {reply:?}");
        };
        assert!(not_leader.is_empty() && rewound.is_empty());
        assert_eq!(chunks.len(), 1);
        let recs = decode_records(&chunks[0].records).expect("records decode");
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].items.len(), 1);
        assert_eq!(recs[0].items[0].bytes, b"after-big");
        assert!(damaged_paths(&mut w, helpers[l]).is_empty(), "healthy oversized non-feed frame must not report damage");

        // A second read from offset 0 reuses the verified quiet span and also succeeds.
        let again = ask(&mut w, client, 12, read_feed(start, 0, 1 << 20));
        let KvReply::Feed { chunks, .. } = again else {
            panic!("expected cached-span Feed reply, got {again:?}");
        };
        let recs = decode_records(&chunks[0].records).expect("records decode");
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].items[0].bytes, b"after-big");
    }

    #[test]
    fn damage_invalidates_the_cached_span_before_a_repair() {
        let (mut w, helpers, l, client, seg, path, _) = closed_segment_cluster();
        let g = w.group;
        let pos = FeedPos { group: g, seg, offset: 0, last: FeedMark::default() };
        let mut bad = w.disks[l].files[&path].clone();
        let at = frame_starts(&bad)[1];
        bad[at + FRAME_HEADER] ^= 1;
        w.disks[l].files.insert(path.clone(), bad);
        w.control(helpers[l], &ToEngine::FileChanged { path: path.clone() });
        w.run_until(50, |_| false);
        let _ = damaged_paths(&mut w, helpers[l]);
        let quiet = &mut w.nodes[l].groups.get_mut(&g).unwrap().leader_mut().unwrap().feed.quiet;
        quiet.note_span(g, pos, 0, at as u64);
        assert_eq!(quiet.read_from(g, pos), (at as u64, false));
        let _ = ask(&mut w, client, 30, read_feed(pos, 0, 64 << 10));
        assert_eq!(damaged_paths(&mut w, helpers[l]), vec![path]);
        let quiet = &w.nodes[l].groups.get_mut(&g).unwrap().leader_mut().unwrap().feed.quiet;
        assert_eq!(quiet.read_from(g, pos), (0, false));
    }

    /// A corrupted offset-0 segment header whose length exceeds the read window
    /// and whose tag byte is corrupted (`!= REC_SEG_HEADER`) must report damage
    /// and answer `RetryLater` instead of livelocking with empty `at_end: false`
    /// chunks.
    #[test]
    fn corrupted_offset_zero_header_reports_damage_instead_of_livelocking() {
        let (mut w, helpers, l, client, seg, path, _end_mark) = closed_segment_cluster();
        let g = w.group;
        let mut bad = w.disks[l].files[&path].clone();
        if bad.len() < (64 << 10) {
            bad.resize(64 << 10, 0);
        }
        bad[0..4].copy_from_slice(&100_000u32.to_le_bytes());
        bad[FRAME_HEADER] = 0;
        w.disks[l].files.insert(path.clone(), bad);
        w.control(helpers[l], &ToEngine::FileChanged { path: path.clone() });
        w.run_until(50, |_| false);
        let _ = damaged_paths(&mut w, helpers[l]);

        let start = FeedPos { group: g, seg, offset: 0, last: FeedMark::default() };
        let reply = ask(&mut w, client, 20, read_feed(start, 0, 64 << 10));
        assert!(matches!(reply, KvReply::Err(CoreError::RetryLater { .. })), "corrupted offset-0 header must return RetryLater, got {reply:?}");
        assert_eq!(damaged_paths(&mut w, helpers[l]), vec![path], "corrupted offset-0 header must report damaged");
    }

    /// On an open segment (`job.whole == true`), a valid non-feed prefix frame
    /// followed by a trailing frame whose length extends past `open.len` must
    /// report damage and return `RetryLater` immediately instead of falsely
    /// parking the reader with `at_end: true`.
    #[test]
    fn open_segment_trailing_corrupted_cut_frame_reports_damage_instead_of_parking() {
        let (mut w, helpers, l, client, seg, path) = open_segment_cluster(1);
        let g = w.group;
        let orig = w.disks[l].files[&path].clone();
        let feed_at = frame_starts(&orig)
            .into_iter()
            .rfind(|&at| orig.get(at + FRAME_HEADER) == Some(&REC_FEED))
            .expect("trailing feed frame");
        assert!(feed_at > 0, "expected valid prefix frames before trailing feed frame");
        let mut bad = orig.clone();
        bad[feed_at..feed_at + 4].copy_from_slice(&((orig.len() as u32) + 5_000).to_le_bytes());
        w.disks[l].files.insert(path.clone(), bad);
        w.control(helpers[l], &ToEngine::FileChanged { path: path.clone() });
        w.run_until(50, |_| false);
        let _ = damaged_paths(&mut w, helpers[l]);

        let start = FeedPos { group: g, seg, offset: 0, last: FeedMark::default() };
        w.send_test(client, &to_bytes(&ClientFrame::Request { id: 30, request: read_feed(start, 5_000, 1 << 20) }));
        let mut got = None;
        assert!(
            w.run_until(1_000, |w| {
                got = client_replies(w, client).into_iter().find(|(id, _)| *id == 30).map(|(_, r)| r).or(got.take());
                got.is_some()
            }),
            "open-segment trailing corruption must not park reader for wait_ms: feed_asks={}",
            w.nodes[l].feed_asks()
        );
        let reply = got.expect("reply");
        assert!(matches!(reply, KvReply::Err(CoreError::RetryLater { .. })), "expected RetryLater on trailing open-segment corruption, got {reply:?}");
        assert_eq!(damaged_paths(&mut w, helpers[l]), vec![path], "trailing open-segment corruption must report damaged");
    }

    /// On an open segment (`job.whole == true`), a valid prefix feed record
    /// followed by a trailing length-corrupted cut frame must report damage
    /// immediately and return `at_end: false`.
    #[test]
    fn open_segment_trailing_corrupted_cut_frame_after_feed_record_reports_damage_and_not_at_end() {
        let (mut w, helpers, l, client, seg, path) = open_segment_cluster(2);
        let g = w.group;
        let orig = w.disks[l].files[&path].clone();
        let feed_frames: Vec<usize> = frame_starts(&orig)
            .into_iter()
            .filter(|&at| orig.get(at + FRAME_HEADER) == Some(&REC_FEED))
            .collect();
        assert!(feed_frames.len() >= 2, "expected at least 2 feed frames in open segment, got {}", feed_frames.len());
        let last_feed = *feed_frames.last().expect("second feed frame");
        let mut bad = orig.clone();
        bad[last_feed..last_feed + 4].copy_from_slice(&((orig.len() as u32) + 5_000).to_le_bytes());
        w.disks[l].files.insert(path.clone(), bad);
        w.control(helpers[l], &ToEngine::FileChanged { path: path.clone() });
        w.run_until(50, |_| false);
        let _ = damaged_paths(&mut w, helpers[l]);

        let start = FeedPos { group: g, seg, offset: 0, last: FeedMark::default() };
        let reply = ask(&mut w, client, 40, read_feed(start, 5_000, 1 << 20));
        let KvReply::Feed { chunks, .. } = reply else {
            panic!("expected prefix Feed reply, got {reply:?}");
        };
        assert_eq!(chunks.len(), 1);
        assert!(!chunks[0].records.is_empty(), "prefix feed record should be delivered");
        assert!(!chunks[0].at_end, "trailing cut frame on open segment must not claim at_end");
        assert_eq!(damaged_paths(&mut w, helpers[l]), vec![path], "trailing cut frame after prefix feed record must report damaged immediately");
    }
}
