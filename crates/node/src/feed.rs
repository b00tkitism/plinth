//! Serving the applied-change feed (`CoreRequest::ReadFeed`).
//!
//! A reader asks for several groups at once. Each group's *part* is
//! answered by the group's leader on this engine (`Leader::feed_part`):
//! from its warm segments, local or fetched from S3, after checking the
//! reader's position against the group's history. This module holds what
//! is not per group:
//! - [`scan`]: the feed records in a window of segment bytes, encoded in
//!   the wire form readers are sent; [`scan_tail`]: the same records of a
//!   step kept in RAM in that form, as ranges of its bytes;
//! - [`FeedAsks`]: the asks of the connections, one per connection, each
//!   waiting for its parts, then answered or *parked* until a group writes
//!   a feed record or the ask's wait runs out.
//!
//! The engine keeps no state per reader beyond its one ask in flight: the
//! positions belong to the reader.

use crate::sink::ClientRef;
use std::collections::VecDeque;
use std::ops::Range;
use plinth_core::feed::{FeedBytes, FeedChunk, FeedFrom, FeedMark, FeedPos, FeedRecords, FeedRewound, FEED_WAIT_MS_MAX};
use plinth_core::io::ConnId;
use plinth_core::limits::CLIENT_FRAME_MAX;
use plinth_core::{FastMap, GroupId, LogIndex, Mono, NodeId};
use plinth_state::codec::{FRAME_HEADER, RECORD_MAX};
use plinth_state::feed::{checked_records, feed_head, join, next_frame, put_wire_record, FeedHead, FeedTail, Hole, FEED_HEAD_BYTES, FEED_SPAN_MAX, REC_FEED};
use plinth_state::segment::REC_SEG_TRAILER;
use plinth_state::warm::fed_before;

/// Smallest read window of one group's part: enough for a usual step's
/// records, however many groups share the reply.
pub(crate) const FEED_PART_MIN: usize = 64 << 10;
/// Smallest read window at all, however small a reply was asked for: the
/// frame headers and the segment's header record that a read must hold to
/// get on (a scan takes at least one record whatever the budget).
pub const FEED_READ_MIN: usize = 512;
/// Bytes kept free in a reply frame for its envelope.
pub(crate) const FEED_SLACK: usize = 64 << 10;
/// Largest reply a reader can ask for.
pub(crate) const FEED_REPLY_MAX: usize = CLIENT_FRAME_MAX - FEED_SLACK;
/// Most record bytes the answers of one turn send (one call of the node's
/// `handle`): the rest wait for the next turn, so a write that lands for
/// many readers never holds the engine's loop for long. An ask's answer is
/// cut to it (`FeedAsks::begin`), so one answer fits one turn.
pub(crate) const FEED_TURN_BYTES: usize = 2 << 20;
/// An ask still reading this long after its wait ended (a helper lookup or
/// an S3 fetch that does not come back) is answered "retry later".
pub(crate) const FEED_STUCK_MS: u64 = 30_000;
/// An ask with something to say waits this much longer for the parts still
/// reading, longer than a read waits for the disk (`READ_QUEUE_WAIT_MS`):
/// the parts it leaves are fetches from S3, which go on without the ask.
pub(crate) const FEED_SETTLE_MS: u64 = 1_000;
/// An ask with parts to retry later and nothing new in the others is
/// answered after this much of its wait.
pub(crate) const FEED_RETRY_MS: u64 = 100;
/// Bytes a group's part of the reply counts besides its records, for the
/// reply budget: at least its encoded fields (a chunk's group, count,
/// position and flag; a redirect; a rewind). Records count their wire
/// bytes, exactly.
const PART_OVERHEAD: usize = 64;
/// Bytes of a reply frame besides its parts: the frame header, the reply
/// id and tags, an engine's own envelope, and the three list counts.
const REPLY_HEAD_ROOM: usize = 256;

/// Where one group's part of an ask goes back to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PartOf {
    /// The asking connection.
    pub conn: ConnId,
    /// The ask (a connection's later ask has a new id).
    pub ask: u64,
    /// The part's place in the ask's `from`.
    pub idx: u32,
}

/// One group's answer within an ask.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PartOut {
    /// Its records (possibly none) and where to go on.
    Chunk(FeedChunk),
    /// Not led here.
    NotLeader(Option<NodeId>),
    /// The position was lost: read on from here.
    Rewound(FeedPos),
    /// It cannot be read now (the disk reads at their cap, a segment that
    /// does not come): to be retried later. The other parts are answered.
    Busy,
}

/// A part answered after its reads (`Sink::feed_done`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PartDone {
    /// Whose.
    pub of: PartOf,
    /// The answer.
    pub out: PartOut,
}

/// The answer to an ask: what `CoreAnswer::Feed` holds, or "retry later".
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum FeedReply {
    /// `CoreAnswer::Feed`.
    Feed { chunks: Vec<FeedChunk>, not_leader: Vec<(GroupId, Option<NodeId>)>, rewound: Vec<FeedRewound> },
    /// Every part is to be retried later.
    Retry,
    /// A record does not fit a reply frame.
    TooLarge,
}

impl FeedReply {
    /// Bytes of the records it sends.
    fn record_bytes(&self) -> usize {
        match self {
            FeedReply::Feed { chunks, .. } => chunks.iter().map(|c| c.records.wire_len()).sum(),
            FeedReply::Retry | FeedReply::TooLarge => 0,
        }
    }

    /// Bytes its reply frame takes at most: its records, each part's
    /// envelope and the frame's own head (`REPLY_HEAD_ROOM`). What the
    /// node sizes the send buffer with, so the records are copied once.
    pub(crate) fn frame_room(&self) -> usize {
        match self {
            FeedReply::Feed { chunks, not_leader, rewound } => {
                self.record_bytes() + PART_OVERHEAD * (chunks.len() + not_leader.len() + rewound.len()) + REPLY_HEAD_ROOM
            }
            FeedReply::Retry | FeedReply::TooLarge => REPLY_HEAD_ROOM,
        }
    }
}

/// A part with nothing new: the reader waits at `pos`.
pub(crate) fn waits(pos: FeedPos) -> PartOut {
    PartOut::Chunk(FeedChunk { group: pos.group, records: FeedRecords::new(), next: pos, at_end: true })
}

// ----- scanning segment bytes ---------------------------------------------

/// Why a scan stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    /// The bytes ended (before the segment, if the window was cut).
    WindowEnd,
    /// The reply budget is spent.
    Budget,
    /// The segment's trailer: the segment is closed, read on in the next.
    Trailer,
    /// A record past the restore point of the group the reader follows
    /// (`limit`): this group's history goes on in the restored group.
    Restore,
    /// The first feed record is longer than the window: read it whole.
    Big {
        /// Its frame's length.
        frame: u64,
    },
    /// A frame failed its checks.
    Damaged,
    /// A feed record the group's history does not hold (`held`): the
    /// segment was written in a window a power loss took, and closed there.
    /// It is read no further; reading goes on in the segment after it.
    Stale,
    /// The segment's header names a feed record before it that the reader
    /// has not read: a segment between the two is missing where the reader
    /// looked for its next one.
    Gap {
        /// The segment of that record: the group that wrote it, its name.
        prev: (GroupId, LogIndex),
    },
}

/// What a scan found.
#[derive(Debug, PartialEq, Eq)]
pub struct Scanned {
    /// The records' wire bytes, back to back (`put_wire_record`).
    pub wire: Vec<u8>,
    /// Each record's range in `wire` and the position after it.
    pub records: Vec<(Range<usize>, FeedPos)>,
    /// Where the reader goes on.
    pub next: FeedPos,
    /// The file offset where the scan started (`at`).
    pub from: u64,
    /// The file offset up to which every frame was passed: where a read
    /// from `next` goes on, if the bytes held no feed record.
    pub passed: u64,
    /// Why it stopped.
    pub stop: Stop,
    /// Where the last feed record before the segment ends, if the segment's
    /// header was read (`fed_before`).
    pub before: Option<FeedPos>,
    /// Attachments outside the bytes scanned (records before them): read
    /// `span` and `fill` them before answering.
    pub holes: Vec<Hole>,
    /// The file offsets of whole records that hold every hole's bytes.
    pub span: (u64, u64),
}

impl Scanned {
    fn new(pos: FeedPos, at: u64) -> Self {
        Self { wire: Vec::new(), records: Vec::new(), next: pos, from: at, passed: at, stop: Stop::WindowEnd, before: None, holes: Vec::new(), span: (0, 0) }
    }

    /// Fill the holes from `bytes`, the segment's bytes in `span`. False if
    /// they are not whole or a record in them fails its check: what a
    /// reader is sent was checked, attachments included.
    pub fn fill(&mut self, bytes: &[u8]) -> bool {
        let (lo, hi) = self.span;
        if bytes.len() as u64 != hi - lo || !checked_records(bytes) {
            return false;
        }
        for h in &self.holes {
            // In the span: `put_wire_record`.
            let from = (h.offset - lo) as usize;
            self.wire[h.at..h.at + h.len as usize].copy_from_slice(&bytes[from..from + h.len as usize]);
        }
        true
    }

    /// The records, sharing one buffer (the holes filled).
    pub fn into_records(self) -> FeedRecords {
        let buf = FeedBytes::new(self.wire);
        let mut out = FeedRecords::new();
        for (range, after) in self.records {
            out.push(&buf, range, after);
        }
        out
    }
}

/// Scan `bytes`, segment `pos.seg` of `pos.group` from file offset `at`,
/// for the feed records of a reader at `pos`, encoding each in the wire
/// form readers are sent and spending at most `budget` of its bytes (the
/// first record always fits). Between `pos.offset` and `at` lie only
/// frames that are not feed records (`Scanned::passed` of an earlier scan
/// from `pos`). `limit`: records past this index are not this history's
/// (a restored group's old group); `held`: whether the history holds a
/// record's `(index, term)`.
///
/// The reader moves on only past a feed record, to the position after it,
/// marked with its entry: past a mark too (a record without entries,
/// never sent). So a position never lies past bytes of an entry it holds
/// no mark of, and a lost window that wrote them rewinds it
/// (`FeedHistory::check`). Other frames move only `passed`.
pub fn scan(bytes: &[u8], at: u64, pos: FeedPos, limit: Option<LogIndex>, budget: usize, held: &dyn Fn(FeedMark) -> bool) -> Scanned {
    let mut out = Scanned::new(pos, at);
    let start = at;
    let mut in_bytes = 0usize;
    loop {
        let frame = match next_frame(bytes, in_bytes) {
            Some(Ok(f)) => f,
            Some(Err(_)) => {
                out.stop = Stop::Damaged;
                return out;
            }
            None => {
                if at + in_bytes as u64 > 0 {
                    skip_cut_frame(bytes, in_bytes, &mut out);
                } else if bytes.len() >= FEED_READ_MIN {
                    // The header is never passed unread (it may tell of a
                    // gap), and is never this long.
                    out.stop = Stop::Damaged;
                }
                return out;
            }
        };
        let offset = start + in_bytes as u64;
        let end = start + (in_bytes + frame.frame.len()) as u64;
        if offset == 0 {
            out.before = fed_before(frame.payload);
            if let Some(unread) = out.before.filter(|b| b.last.index > pos.last.index) {
                // Its own history's, or a lost window's.
                out.stop = if held(unread.last) { Stop::Gap { prev: (unread.group, unread.seg) } } else { Stop::Stale };
                return out;
            }
        }
        match frame.payload.first().copied() {
            Some(REC_SEG_TRAILER) => {
                out.stop = Stop::Trailer;
                return out;
            }
            Some(REC_FEED) => {
                let head = match feed_head(frame.payload) {
                    Ok(h) if h.entries > 0 || frame.payload.len() == FEED_HEAD_BYTES => h,
                    _ => {
                        out.stop = Stop::Damaged;
                        return out;
                    }
                };
                if let Err(stop) = admit(head, limit, held) {
                    out.stop = stop;
                    return out;
                }
                let after = FeedPos { offset: end, last: FeedMark { index: head.index, term: head.term }, ..out.next };
                if head.entries > 0 {
                    let window = |off: u64, len: u32| {
                        let from = usize::try_from(off.checked_sub(start)?).ok()?;
                        bytes.get(from..from.checked_add(len as usize)?)
                    };
                    if out.wire.capacity() == 0 {
                        out.wire = plinth_core::buf::take(budget.min(bytes.len().max(frame.frame.len())));
                    }
                    let (from, from_holes) = (out.wire.len(), out.holes.len());
                    if put_wire_record(&mut out.wire, frame.payload, (pos.group, pos.seg), (offset, end), window, &mut out.holes).is_err() {
                        out.stop = Stop::Damaged;
                        return out;
                    }
                    let had = (from_holes > 0).then_some(out.span);
                    let span = join(had, out.holes.get(from_holes).map(|h| h.span)).unwrap_or_default();
                    if !out.records.is_empty() && (out.wire.len() > budget || span.1 - span.0 > FEED_SPAN_MAX) {
                        out.wire.truncate(from);
                        out.holes.truncate(from_holes);
                        out.stop = Stop::Budget;
                        return out;
                    }
                    out.span = span;
                    out.records.push((from..out.wire.len(), after));
                }
                out.next = after;
            }
            // Unit, run and outbox records are not the feed's.
            _ => {}
        }
        out.passed = end;
        in_bytes += frame.frame.len();
    }
}

/// Whether a record whose fixed part is `head` is sent: not past `limit`
/// (a restored group's old group) and held by the history.
fn admit(head: FeedHead, limit: Option<LogIndex>, held: &dyn Fn(FeedMark) -> bool) -> Result<(), Stop> {
    if limit.is_some_and(|s| head.index > s) {
        return Err(Stop::Restore);
    }
    if !held(FeedMark { index: head.index, term: head.term }) {
        return Err(Stop::Stale);
    }
    Ok(())
}

/// The records of `tail`, the feed records of a step this leader wrote,
/// for a reader at `pos`, as `scan` would find them in the segment: `None`
/// if the tail does not answer `pos` (another segment, before the tail's
/// start, past its end, or inside a record's frame); the caller reads the
/// segment instead. The records are ranges of the tail's own bytes: none
/// is copied. Every record of a tail is the leader's own group's, so there
/// is no restore limit.
pub(crate) fn scan_tail(tail: &FeedTail, pos: FeedPos, budget: usize, held: &dyn Fn(FeedMark) -> bool) -> Option<(FeedRecords, FeedPos, Stop)> {
    if pos.seg != tail.seg || pos.offset < tail.from || pos.offset >= tail.end() {
        return None;
    }
    let mut records = FeedRecords::new();
    let (mut next, mut stop) = (pos, Stop::WindowEnd);
    let mut used = 0usize;
    let (mut prev_end, mut first) = (tail.from, true);
    for r in &tail.records {
        if r.end <= pos.offset {
            prev_end = r.end;
            continue;
        }
        // The reader stands between the record before and this one: no
        // feed record lies there. Anywhere else is inside a frame.
        if first && (pos.offset < prev_end || pos.offset > r.at) {
            return None;
        }
        first = false;
        if !held(r.mark) {
            stop = Stop::Stale;
            break;
        }
        // A mark moves the reader on and is not sent.
        if r.empty {
            next = tail.after(r);
            continue;
        }
        let size = r.wire.1 - r.wire.0;
        if !records.is_empty() && used + size > budget {
            stop = Stop::Budget;
            break;
        }
        used += size;
        next = tail.after(r);
        records.push(&tail.bytes, r.wire.0..r.wire.1, next);
    }
    Some((records, next, stop))
}

/// The bytes end inside the frame at `at` (at file offset `out.passed`).
/// Never skip a cut frame by its unverified header: disk corruption on a cut
/// feed record's tag byte could otherwise disguise it as a non-feed record
/// and skip it without checking its CRC. When nothing has been passed or
/// returned yet, ask to read the frame whole (`Stop::Big`); otherwise return
/// `Stop::WindowEnd` at `out.passed` so the caller either returns prefix
/// records or reads a wider window from `at`.
fn skip_cut_frame(bytes: &[u8], at: usize, out: &mut Scanned) {
    out.stop = Stop::WindowEnd;
    let Some(head) = at.checked_add(FRAME_HEADER).and_then(|end| bytes.get(at..end)) else { return };
    let len = u64::from(u32::from_le_bytes([head[0], head[1], head[2], head[3]]));
    if len > RECORD_MAX as u64 {
        out.stop = Stop::Damaged;
        return;
    }
    if !out.records.is_empty() || out.passed > out.from {
        return;
    }
    let frame = FRAME_HEADER as u64 + len;
    out.stop = Stop::Big { frame };
}

// ----- spans without feed records ---------------------------------------------

/// Segment bytes a scan found no feed frame in, from a reader's position
/// (`from`, where a feed record ended or the segment starts) to the frame
/// boundary `to`; `trailer`: the segment's trailer starts at `to`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Quiet {
    from: u64,
    to: u64,
    trailer: bool,
    /// The last feed mark before the segment, for a span from its start: a
    /// reader there that has not read it is to read the header (`Stop::Gap`).
    before: FeedMark,
}

/// The spans without feed records scans found, at most one per segment
/// (named by the group that wrote it and its first index) and at most
/// `max` segments (past it, the lowest-named goes), so a reader in one is
/// read on from its end, not again from its position: a stretch written
/// with the feed off is read once, whatever the asks, refusals and
/// readers in between. A reader still never holds a position inside the
/// span; only where its reads start moves.
///
/// Valid while the bytes do not change: a leader keeps its spans for its
/// term (its open segment only grows, a closed one never changes), a
/// relay for the closed segments it reads from S3.
pub struct QuietSpans {
    spans: std::collections::BTreeMap<(GroupId, LogIndex), Quiet>,
    max: usize,
}

impl QuietSpans {
    /// No spans; at most `max` segments' at once.
    pub fn new(max: usize) -> Self {
        Self { spans: std::collections::BTreeMap::new(), max }
    }

    /// Where a read of segment `pos.seg` of group `owner` for a reader at
    /// `pos` starts (past the span holding its offset, if one does), and
    /// true if the segment's trailer starts there (nothing more to read
    /// in it).
    pub fn read_from(&self, owner: GroupId, pos: FeedPos) -> (u64, bool) {
        match self.spans.get(&(owner, pos.seg)) {
            Some(q) if (q.from..=q.to).contains(&pos.offset) && (pos.offset > 0 || q.before.index <= pos.last.index) => (q.to, q.trailer),
            _ => (pos.offset, false),
        }
    }

    /// The scan `s` for a reader at `pos` found no feed frame up to file
    /// offset `s.passed`. A span holding the position grows; one elsewhere
    /// in the segment is replaced.
    pub fn note(&mut self, owner: GroupId, pos: FeedPos, s: &Scanned) {
        let (to, trailer) = (s.passed, s.stop == Stop::Trailer);
        if to <= pos.offset && !trailer {
            return;
        }
        let key = (owner, pos.seg);
        let q = match self.spans.get(&key) {
            Some(q) if (q.from..=q.to).contains(&pos.offset) => Quiet { from: q.from, to: to.max(q.to), trailer: trailer || q.trailer, before: q.before },
            // A continuation window (`s.from > 0`) did not read the segment
            // header (`s.before` is `None`): never start a span at 0 with a
            // fabricated `before = 0`, which would skip `Stop::Gap`.
            _ if pos.offset == 0 && s.from > 0 => {
                if to <= s.from && !trailer {
                    return;
                }
                Quiet { from: s.from, to, trailer, before: FeedMark::default() }
            }
            _ => Quiet { from: pos.offset, to, trailer, before: s.before.unwrap_or_default().last },
        };
        if !self.spans.contains_key(&key) && self.spans.len() >= self.max {
            self.spans.pop_first();
        }
        self.spans.insert(key, q);
    }

    /// Note a verified non-feed span `[from..to)` for a reader at `pos`
    /// (after streaming-CRC verification of an oversized non-feed frame).
    pub(crate) fn note_span(&mut self, owner: GroupId, pos: FeedPos, from: u64, to: u64) {
        self.note(owner, pos, &Scanned { passed: to, ..Scanned::new(pos, from) });
    }

    /// Segment `seg` of `owner` is damaged: what was noted of it may be wrong.
    pub fn forget(&mut self, owner: GroupId, seg: LogIndex) {
        self.spans.remove(&(owner, seg));
    }

    /// Bytes held, for RAM reports.
    pub fn ram_bytes(&self) -> usize {
        self.spans.len() * (std::mem::size_of::<(GroupId, LogIndex)>() + std::mem::size_of::<Quiet>())
    }
}

#[cfg(test)]
mod quiet_tests {
    use super::*;

    /// A scan that found no feed record up to `to`.
    fn found(to: u64, trailer: bool) -> Scanned {
        let stop = if trailer { Stop::Trailer } else { Stop::WindowEnd };
        Scanned { passed: to, stop, ..Scanned::new(FeedPos::start(GroupId(1)), 0) }
    }

    fn at(seg: u64, offset: u64) -> FeedPos {
        FeedPos { group: GroupId(1), seg: LogIndex(seg), offset, last: FeedMark { index: LogIndex(1), term: 1 } }
    }

    #[test]
    fn a_reader_in_a_span_is_read_from_its_end_and_one_elsewhere_from_its_position() {
        let g = GroupId(1);
        let mut q = QuietSpans::new(8);
        assert_eq!(q.read_from(g, at(5, 10)), (10, false), "nothing noted");
        q.note(g, at(5, 10), &found(10, false));
        assert_eq!(q.read_from(g, at(5, 10)), (10, false), "an empty span is not noted");
        q.note(g, at(5, 10), &found(100, false));
        assert_eq!(q.read_from(g, at(5, 10)), (100, false));
        assert_eq!(q.read_from(g, at(5, 100)), (100, false), "its end is in it");
        assert_eq!(q.read_from(g, at(5, 9)), (9, false), "before it");
        assert_eq!(q.read_from(g, at(5, 101)), (101, false), "after it");
        assert_eq!(q.read_from(GroupId(2), at(5, 10)), (10, false), "another group's segment");
        assert_eq!(q.read_from(g, at(6, 10)), (10, false), "another segment");
        // A later read from inside it grows it, to the trailer.
        q.note(g, at(5, 50), &found(200, true));
        assert_eq!(q.read_from(g, at(5, 10)), (200, true));
        // A smaller later scan keeps what it knew.
        q.note(g, at(5, 10), &found(150, false));
        assert_eq!(q.read_from(g, at(5, 10)), (200, true));
        // A span past the old one replaces it.
        q.note(g, at(5, 300), &found(400, false));
        assert_eq!((q.read_from(g, at(5, 10)), q.read_from(g, at(5, 300))), ((10, false), (400, false)));
        // A trailer right at the position.
        q.note(g, at(7, 30), &found(30, true));
        assert_eq!(q.read_from(g, at(7, 30)), (30, true));
        // From a segment's start: not for a reader that lacks the record
        // before the segment, which is to read the header.
        let mark = |index| FeedMark { index: LogIndex(index), term: 1 };
        q.note(g, FeedPos { last: mark(4), ..at(6, 0) }, &Scanned { before: Some(FeedPos { last: mark(4), ..at(5, 80) }), ..found(90, false) });
        assert_eq!(q.read_from(g, FeedPos { last: mark(4), ..at(6, 0) }), (90, false));
        assert_eq!(q.read_from(g, FeedPos { last: mark(3), ..at(6, 0) }), (0, false));
        assert_eq!(q.read_from(g, FeedPos { last: mark(3), ..at(6, 40) }), (90, false), "past the header");
        // A damaged segment's is forgotten, no other's.
        q.forget(g, LogIndex(7));
        assert_eq!((q.read_from(g, at(7, 30)), q.read_from(g, at(5, 300))), ((30, false), (400, false)));
    }

    #[test]
    fn past_its_cap_the_lowest_named_segment_goes() {
        let g = GroupId(1);
        let mut q = QuietSpans::new(2);
        q.note(g, at(5, 0), &found(10, false));
        q.note(g, at(9, 0), &found(10, false));
        q.note(g, at(9, 0), &found(20, false));
        assert_eq!(q.read_from(g, at(5, 0)), (10, false), "a span grown in place takes no room");
        q.note(g, at(7, 0), &found(10, false));
        assert_eq!([5, 7, 9].map(|s| q.read_from(g, at(s, 0)).0), [0, 10, 20]);
        assert_eq!(q.ram_bytes(), 2 * (std::mem::size_of::<(GroupId, LogIndex)>() + std::mem::size_of::<Quiet>()));
    }
}

// ----- asks -----------------------------------------------------------------

/// The asks of the connections: at most one each.
#[derive(Default)]
pub(crate) struct FeedAsks {
    asks: FastMap<ConnId, Ask>,
    next_id: u64,
    /// Answers waiting for a turn with room (`release`), oldest first.
    ready: VecDeque<(ClientRef, FeedReply)>,
    /// Record bytes this turn's answers sent.
    turn_sent: usize,
}

struct Ask {
    id: u64,
    c: ClientRef,
    from: Vec<FeedFrom>,
    /// The group whose leader answers each part (`None`: not led here).
    targets: Vec<Option<GroupId>>,
    /// The parts each target group answers, for wake-ups.
    by_target: FastMap<GroupId, Vec<u32>>,
    max_bytes: usize,
    /// When the wait ends.
    until: Mono,
    parts: Vec<PartState>,
    /// Parts still reading; none: the ask is parked.
    left: usize,
    /// When the first part came with something worth answering before the
    /// wait ends.
    news: Option<Mono>,
}

/// Where a part of an ask stands.
enum PartState {
    /// It reads. `again`: its group landed a feed record meanwhile, which
    /// the read may have missed.
    Reading { again: bool },
    /// Its answer is in.
    In(PartOut),
}

/// What a part's answer leads to (`FeedAsks::part_done`).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Next {
    /// Answer the ask.
    Answer(ClientRef, FeedReply),
    /// Run these parts of the connection's ask again.
    Again(ConnId, Vec<u32>),
    /// Wait for more parts, or parked.
    Wait,
}

/// A new ask, to start (`FeedAsks::begin`).
pub(crate) struct Begun {
    /// The parked ask of the connection it replaces, answered now.
    pub replaced: Option<(ClientRef, FeedReply)>,
}

impl FeedAsks {
    /// Asks held (in flight or parked).
    pub fn len(&self) -> usize {
        self.asks.len()
    }

    /// True if no ask is parked or in flight.
    pub fn is_empty(&self) -> bool {
        self.asks.is_empty()
    }

    /// A new ask of `c.conn`. A parked ask of the connection is answered
    /// now (with what it has: nothing new) and replaced; an ask still
    /// reading is not (`None`: answer the new one "retry later").
    /// `targets` names the group that answers each position.
    pub fn begin(&mut self, c: ClientRef, from: &[FeedFrom], targets: Vec<Option<GroupId>>, wait_ms: u32, max_bytes: u32, now: Mono) -> Option<Begun> {
        let replaced = match self.asks.get(&c.conn) {
            Some(a) if a.left > 0 => return None,
            Some(_) => self.asks.remove(&c.conn).map(|a| (a.c, a.reply())),
            None => None,
        };
        self.next_id += 1;
        let mut by_target: FastMap<GroupId, Vec<u32>> = FastMap::default();
        for (i, t) in targets.iter().enumerate() {
            if let Some(g) = t {
                by_target.entry(*g).or_default().push(i as u32);
            }
        }
        let n = from.len();
        let ask = Ask {
            id: self.next_id,
            c,
            from: from.to_vec(),
            targets,
            by_target,
            max_bytes: usize::try_from(max_bytes).unwrap_or(usize::MAX).min(FEED_REPLY_MAX).min(FEED_TURN_BYTES),
            until: now.plus_ms(u64::from(wait_ms.min(FEED_WAIT_MS_MAX))),
            parts: (0..n).map(|_| PartState::Reading { again: false }).collect(),
            left: n,
            news: None,
        };
        self.asks.insert(c.conn, ask);
        Some(Begun { replaced })
    }

    /// The parts of `conn`'s ask to start: (part, its position, its group, its
    /// share of the reply).
    pub fn parts(&self, conn: ConnId, idxs: Option<&[u32]>) -> Vec<(PartOf, FeedFrom, Option<GroupId>, usize)> {
        let Some(a) = self.asks.get(&conn) else { return Vec::new() };
        let share = (a.max_bytes / a.from.len().max(1)).max(FEED_PART_MIN).min(a.max_bytes.max(FEED_READ_MIN));
        let all: Vec<u32> = match idxs {
            Some(i) => i.to_vec(),
            None => (0..a.from.len() as u32).collect(),
        };
        all.into_iter().map(|idx| (PartOf { conn, ask: a.id, idx }, a.from[idx as usize].clone(), a.targets[idx as usize], share)).collect()
    }

    /// A part's answer. Returns the ask's answer once every part is in and
    /// the ask is not to wait (something new, a redirect, a rewind, its
    /// wait over, every part to be retried); else the ask parks. A part
    /// with nothing new whose group landed a record while it read runs
    /// again at once (`Next::Again`), whatever the others wait for.
    pub fn part_done(&mut self, done: PartDone, now: Mono) -> Next {
        let PartOf { conn, ask, idx } = done.of;
        let Some(a) = self.asks.get_mut(&conn).filter(|a| a.id == ask) else { return Next::Wait };
        let Some(PartState::Reading { again }) = a.parts.get(idx as usize) else { return Next::Wait };
        let again = *again && a.news.is_none() && a.waits_at_end(idx, &done.out) && now < a.until;
        if again {
            a.parts[idx as usize] = PartState::Reading { again: false };
            return Next::Again(conn, vec![idx]);
        }
        if a.is_news(idx, &done.out) {
            a.news.get_or_insert(now);
        }
        a.parts[idx as usize] = PartState::In(done.out);
        a.left -= 1;
        if a.left > 0 {
            return Next::Wait;
        }
        let busy = a.parts.iter().filter(|p| matches!(p, PartState::In(PartOut::Busy))).count();
        if a.news.is_some() || now >= a.until || busy == a.parts.len() {
            return match self.asks.remove(&conn) {
                Some(a) => Next::Answer(a.c, a.reply()),
                None => Next::Wait,
            };
        }
        // Nothing new: wait at the same positions.
        if busy > 0 {
            a.until = a.until.min(now.plus_ms(FEED_RETRY_MS));
        }
        Next::Wait
    }

    /// `group` wrote a feed record: the parts it answers that wait at the
    /// end, to start again. Not those of an ask with something to say
    /// already: it is answered soon. O(asks).
    pub fn landed(&mut self, group: GroupId) -> Vec<(ConnId, Vec<u32>)> {
        let mut again = Vec::new();
        for (conn, a) in self.asks.iter_mut() {
            let Some(idxs) = a.by_target.get(&group) else { continue };
            if a.news.is_some() {
                continue;
            }
            let mut run = Vec::new();
            for &i in idxs {
                match &mut a.parts[i as usize] {
                    PartState::Reading { again } => *again = true,
                    // The record is not what it lacks.
                    PartState::In(PartOut::Busy) => {}
                    part @ PartState::In(_) => {
                        *part = PartState::Reading { again: false };
                        run.push(i);
                    }
                }
            }
            a.left += run.len();
            if !run.is_empty() {
                again.push((*conn, run));
            }
        }
        // Token order of connections, so the outputs do not depend on hash order.
        again.sort_unstable_by_key(|(c, _)| *c);
        again
    }

    /// Asks whose wait is over (parked), or whose parts still reading are
    /// not waited for any longer (`Ask::over`), with their answers.
    pub fn expire(&mut self, now: Mono) -> Vec<(ClientRef, FeedReply)> {
        let mut over: Vec<ConnId> = self.asks.iter().filter(|(_, a)| a.over(now)).map(|(c, _)| *c).collect();
        over.sort_unstable();
        over.into_iter().filter_map(|c| self.asks.remove(&c)).map(|a| (a.c, a.reply())).collect()
    }

    /// Drop every parked ask (`left == 0`) so a fenced engine answers it
    /// `NotReady` instead of waiting for its timer and answering stale data.
    pub fn refuse_parked(&mut self) -> Vec<ClientRef> {
        let mut parked: Vec<ConnId> = self.asks.iter().filter(|(_, a)| a.left == 0).map(|(c, _)| *c).collect();
        parked.sort_unstable();
        parked.into_iter().filter_map(|c| self.asks.remove(&c)).map(|a| a.c).collect()
    }

    /// The connection closed: its ask goes unanswered.
    pub fn closed(&mut self, conn: ConnId) {
        self.asks.remove(&conn);
    }

    /// Queue an answer to send once a turn has room (`release`).
    pub fn answer(&mut self, c: ClientRef, reply: FeedReply) {
        self.ready.push_back((c, reply));
    }

    /// A new turn: its answers may send `FEED_TURN_BYTES` again.
    pub fn new_turn(&mut self) {
        self.turn_sent = 0;
    }

    /// The queued answers this turn has room for, oldest first: while
    /// their records fit `FEED_TURN_BYTES`, and the first of a turn
    /// whatever its size.
    pub fn release(&mut self) -> Vec<(ClientRef, FeedReply)> {
        let mut out = Vec::new();
        while let Some((_, reply)) = self.ready.front() {
            let size = reply.record_bytes();
            if self.turn_sent > 0 && self.turn_sent + size > FEED_TURN_BYTES {
                break;
            }
            // A reply of no records costs the turn something still, so a
            // turn never sends an unbounded run of them.
            self.turn_sent += size.max(1);
            out.extend(self.ready.pop_front());
        }
        out
    }

    /// True if answers wait for a turn with room.
    pub fn answers_wait(&self) -> bool {
        !self.ready.is_empty()
    }
}

impl Ask {
    /// True if the answer `out` of part `idx` says that it is at the end.
    fn waits_at_end(&self, idx: u32, out: &PartOut) -> bool {
        matches!(out, PartOut::Chunk(c) if c.records.is_empty() && c.at_end && c.next == self.from[idx as usize].pos)
    }

    /// True if the answer `out` of part `idx` is worth sending before the
    /// wait ends.
    fn is_news(&self, idx: u32, out: &PartOut) -> bool {
        *out != PartOut::Busy && !self.waits_at_end(idx, out)
    }

    /// True if the ask waits no longer: for its groups, or for the parts
    /// still reading.
    fn over(&self, now: Mono) -> bool {
        if self.left == 0 {
            return now >= self.until;
        }
        now >= self.until.plus_ms(FEED_STUCK_MS) || self.news.is_some_and(|t| now >= t.plus_ms(FEED_SETTLE_MS))
    }

    /// The answer from the parts, cut to `max_bytes` (each part's
    /// envelope counted): a chunk past the budget keeps its first records
    /// and goes on after the last kept one. The first record is always
    /// sent, if it fits a frame. A part to be retried later, or still
    /// reading, is a chunk that does not move and is not at its end; one
    /// whose records have no room is left out, to be asked again at once.
    fn reply(self) -> FeedReply {
        if self.parts.iter().all(|p| matches!(p, PartState::Reading { .. } | PartState::In(PartOut::Busy))) {
            return FeedReply::Retry;
        }
        let (mut chunks, mut not_leader, mut rewound) = (Vec::new(), Vec::new(), Vec::new());
        // Every part's envelope first: records fill what is left.
        let mut used = PART_OVERHEAD * self.parts.len();
        let mut sent = false;
        for (part, from) in self.parts.into_iter().zip(self.from) {
            let group = from.pos.group;
            match part {
                PartState::Reading { .. } | PartState::In(PartOut::Busy) => {
                    chunks.push(FeedChunk { group, records: FeedRecords::new(), next: from.pos, at_end: false });
                }
                PartState::In(PartOut::NotLeader(hint)) => not_leader.push((group, hint)),
                PartState::In(PartOut::Rewound(to)) => rewound.push(FeedRewound { group, to }),
                PartState::In(PartOut::Chunk(mut c)) => {
                    let mut keep = 0;
                    for r in c.records.iter() {
                        let size = r.len();
                        if used + size > self.max_bytes && sent {
                            break;
                        }
                        if size > FEED_REPLY_MAX {
                            return FeedReply::TooLarge;
                        }
                        used += size;
                        keep += 1;
                        sent = true;
                    }
                    if keep < c.records.len() {
                        if keep == 0 {
                            continue;
                        }
                        c.records.truncate(keep);
                        c.next = c.records.last_after().unwrap_or(from.pos);
                        c.at_end = false;
                    }
                    chunks.push(c);
                }
            }
        }
        FeedReply::Feed { chunks, not_leader, rewound }
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::feed::{FeedItem, FeedRecord};
    use plinth_state::codec::put_record;
    use plinth_wire::{decode_records, feed_records};
    use plinth_state::segment::{trailer_record, SegmentEnd};

    const G: GroupId = GroupId(4);

    fn pos(offset: u64) -> FeedPos {
        FeedPos { group: G, seg: LogIndex(10), offset, last: FeedMark::default() }
    }

    /// One entry of a test feed record: its attachments and its bytes.
    type Entry<'a> = (&'a [(u64, u32)], &'a [u8]);

    /// A feed record's payload.
    /// `ends`: where the records before it start and end.
    fn feed_payload(index: u64, term: u64, closing: bool, ends: &[u64], entries: &[Entry<'_>]) -> Vec<u8> {
        let mut p = vec![REC_FEED, u8::from(closing)];
        p.extend_from_slice(&index.to_le_bytes());
        p.extend_from_slice(&term.to_le_bytes());
        // The whole records it attaches from.
        let ranges = || entries.iter().flat_map(|e| e.0);
        let (from, to) = (ranges().map(|r| r.0).min().unwrap_or(0), ranges().map(|r| r.0 + u64::from(r.1)).max().unwrap_or(0));
        let from = ends.iter().copied().filter(|&e| e <= from).max().unwrap_or(from);
        let to = ends.iter().copied().filter(|&e| e >= to).min().unwrap_or(to);
        p.extend_from_slice(&from.to_le_bytes());
        p.extend_from_slice(&((to - from) as u32).to_le_bytes());
        p.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        for (attach, bytes) in entries {
            p.extend_from_slice(&(attach.len() as u32).to_le_bytes());
            for (off, len) in *attach {
                p.extend_from_slice(&off.to_le_bytes());
                p.extend_from_slice(&len.to_le_bytes());
            }
            p.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            p.extend_from_slice(bytes);
        }
        p
    }

    /// Segment bytes from offset `base`: frames appended, each returning
    /// its file offset.
    struct Seg {
        base: u64,
        bytes: Vec<u8>,
        /// Where its records start and end.
        ends: Vec<u64>,
    }

    impl Seg {
        fn new(base: u64) -> Self {
            Self { base, bytes: Vec::new(), ends: vec![base] }
        }
        fn at(&self) -> u64 {
            self.base + self.bytes.len() as u64
        }
        /// An engine record (tag 1): its whole frame's range.
        fn unit(&mut self, body: &[u8]) -> (u64, u32) {
            let at = self.at();
            let mut p = vec![1];
            p.extend_from_slice(body);
            put_record(&mut self.bytes, &p);
            self.ends.push(self.at());
            (at, (self.at() - at) as u32)
        }
        fn feed(&mut self, index: u64, term: u64, closing: bool, entries: &[Entry<'_>]) -> u64 {
            put_record(&mut self.bytes, &feed_payload(index, term, closing, &self.ends, entries));
            self.ends.push(self.at());
            self.at()
        }
        fn trailer(&mut self) -> u64 {
            let at = self.at();
            self.bytes.extend_from_slice(&trailer_record(&SegmentEnd { len: at, records: 1, crc: 0 }));
            at
        }
    }

    /// A segment's header tells a reader that lacks the record before it
    /// where to go back to. One before it in another history is no gap:
    /// the segment is a lost window's.
    #[test]
    fn a_header_tells_of_a_record_before_the_segment_not_read() {
        use plinth_state::warm::SegmentWriter;
        let prev = (GroupId(3), LogIndex(6));
        let before = FeedPos { group: prev.0, seg: prev.1, offset: 70, last: FeedMark { index: LogIndex(8), term: 2 } };
        let mut s = Seg::new(0);
        let bytes = |w: SegmentWriter| {
            let open = w.open_seg();
            w.finish(open).bytes
        };
        s.bytes = bytes(SegmentWriter::after(G, LogIndex(10), plinth_core::LogTime(1), before));
        let header = s.at();
        let end = s.feed(10, 2, false, &[(&[], b"a")]);
        let at = |index| FeedPos { last: FeedMark { index: LogIndex(index), term: 2 }, ..pos(0) };
        let read = |from: FeedPos, held: &dyn Fn(FeedMark) -> bool| {
            let out = scan(&s.bytes[from.offset as usize..], from.offset, from, None, usize::MAX, held);
            (out.records.len(), out.stop, out.next, out.before)
        };
        assert_eq!(read(at(7), &|_| true), (0, Stop::Gap { prev }, at(7), Some(before)), "the record at 8 not read");
        assert_eq!(read(at(7), &|m| m != before.last), (0, Stop::Stale, at(7), Some(before)), "not in this history");
        let (n, stop, next, _) = read(at(8), &|_| true);
        assert_eq!((n, stop, next.offset), (1, Stop::WindowEnd, end), "nothing missing");
        // Past the header nothing is asked again.
        assert_eq!(read(FeedPos { offset: header, ..at(7) }, &|_| true).0, 1);
        // A first segment has none before it.
        s.bytes = bytes(SegmentWriter::new(G, LogIndex(10), plinth_core::LogTime(1)));
        s.feed(10, 2, false, &[(&[], b"a")]);
        let out = scan(&s.bytes, 0, pos(0), None, usize::MAX, &|_| true);
        assert_eq!((out.records.len(), out.stop), (1, Stop::WindowEnd));
        // A header cut by the window is never passed unread.
        for cut in 0..header as usize {
            let out = scan(&s.bytes[..cut], 0, at(7), None, usize::MAX, &|_| true);
            assert_eq!((out.stop, out.next, out.passed), (Stop::WindowEnd, at(7), 0), "{cut} bytes");
        }
    }

    /// A continuation window from `at > 0` for a reader at `pos.offset == 0`
    /// never read the segment header (`s.before` is `None`): if the earlier
    /// span from offset 0 was replaced meanwhile, `QuietSpans::note` must not
    /// insert a span starting at 0 with a fabricated `before = 0` that skips
    /// `Stop::Gap` for a lagging reader.
    #[test]
    fn continuation_window_from_offset_zero_never_fabricates_zero_before() {
        use plinth_state::warm::SegmentWriter;
        let prev = (G, LogIndex(6));
        let before = FeedPos { group: prev.0, seg: prev.1, offset: 70, last: FeedMark { index: LogIndex(8), term: 2 } };
        let mut s = Seg::new(0);
        let w = SegmentWriter::after(G, LogIndex(10), plinth_core::LogTime(1), before);
        let open = w.open_seg();
        s.bytes = w.finish(open).bytes;
        let u1 = s.unit(b"first non-feed window");
        let w1 = u1.0 + u64::from(u1.1);
        let u2 = s.unit(b"second non-feed window");
        let w2 = u2.0 + u64::from(u2.1);
        let after_r1 = s.feed(11, 2, false, &[(&[], b"r1")]);
        s.unit(b"trailing quiet stretch");
        let _ = s.trailer();
        let at_start = |index| FeedPos { group: G, seg: LogIndex(10), offset: 0, last: FeedMark { index: LogIndex(index), term: 2 } };
        let pos_a = at_start(8);
        let mut q = QuietSpans::new(8);
        let s1 = scan(&s.bytes[..w1 as usize], 0, pos_a, None, usize::MAX, &|_| true);
        assert_eq!((s1.records.len(), s1.passed, s1.before), (0, w1, Some(before)));
        q.note(G, pos_a, &s1);
        let pos_b = FeedPos { group: G, seg: LogIndex(10), offset: after_r1, last: FeedMark { index: LogIndex(11), term: 2 } };
        let s_b = scan(&s.bytes[after_r1 as usize..], after_r1, pos_b, None, usize::MAX, &|_| true);
        assert_eq!(s_b.stop, Stop::Trailer);
        q.note(G, pos_b, &s_b);
        let s2 = scan(&s.bytes[w1 as usize..w2 as usize], w1, pos_a, None, usize::MAX, &|_| true);
        assert_eq!((s2.records.len(), s2.passed, s2.before), (0, w2, None));
        q.note(G, pos_a, &s2);
        assert_eq!(q.read_from(G, at_start(5)), (0, false), "must not skip header with fabricated before=0");
    }

    /// A mark (a record without entries) moves the reader on, marked
    /// with its entry, and is not sent; frames that are not the feed's move
    /// only `passed`, so a window of them alone leaves the reader where it
    /// is, and a read from `passed` goes on.
    #[test]
    fn a_reader_moves_only_past_feed_records_marks_included_and_marks_are_not_sent() {
        let mut s = Seg::new(100);
        s.unit(b"one step, no entries");
        let m1 = s.feed(5, 2, false, &[]);
        let u2 = s.unit(b"the next step's units, of another size");
        let u3 = s.unit(b"more");
        let end = s.feed(6, 2, false, &[(&[u2], b"one")]);
        let out = scan(&s.bytes, 100, pos(100), None, usize::MAX, &|_| true);
        assert_eq!(out.records.len(), 1, "the mark is not sent");
        assert_eq!((out.next.offset, out.next.last), (end, FeedMark { index: LogIndex(6), term: 2 }));
        // Units alone (a window that ends before the step's record).
        let units = &s.bytes[(m1 - 100) as usize..(u3.0 + u64::from(u3.1) - 100) as usize];
        let at_mark = FeedPos { offset: m1, last: FeedMark { index: LogIndex(5), term: 2 }, ..pos(m1) };
        let out = scan(units, m1, at_mark, None, usize::MAX, &|_| true);
        assert_eq!((out.records.len(), out.next, out.stop, out.passed), (0, at_mark, Stop::WindowEnd, u3.0 + u64::from(u3.1)));
        // Cut inside the second unit: stops at its start so the next read
        // verifies its CRC before passing it.
        let cut = &s.bytes[(m1 - 100) as usize..(u3.0 - 100) as usize + FRAME_HEADER + 1];
        let out = scan(cut, m1, at_mark, None, usize::MAX, &|_| true);
        assert_eq!((out.next, out.passed), (at_mark, u3.0));
        // Read on from there: the step's record moves the reader.
        let rest = &s.bytes[(out.passed - 100) as usize..];
        let on = scan(rest, out.passed, at_mark, None, usize::MAX, &|_| true);
        assert_eq!((on.records.len(), on.next.offset), (1, end));
        assert_eq!(on.records[0].1, on.next);
        // A window of a step's units and its mark: moved past the mark.
        let to_mark = &s.bytes[..(m1 - 100) as usize];
        let out = scan(to_mark, 100, pos(100), None, usize::MAX, &|_| true);
        assert_eq!((out.records.len(), out.next, out.passed), (0, at_mark, m1));
        // A mark the history does not hold stops the scan, as a record does.
        let out = scan(&s.bytes, 100, pos(100), None, usize::MAX, &|m| m.index != LogIndex(5));
        assert_eq!((out.records.len(), out.next, out.stop), (0, pos(100), Stop::Stale));
    }

    /// A record without entries that holds more than its head is damaged.
    #[test]
    fn a_mark_with_bytes_after_its_head_is_damaged() {
        let mut s = Seg::new(0);
        let mut p = feed_payload(5, 2, false, &[], &[]);
        p.push(0);
        put_record(&mut s.bytes, &p);
        assert_eq!(scan(&s.bytes, 0, pos(0), None, usize::MAX, &|_| true).stop, Stop::Damaged);
    }

    #[test]
    fn a_scan_returns_feed_records_with_their_attachments_and_skips_the_rest() {
        let mut s = Seg::new(100);
        let a = s.unit(b"first");
        let b = s.unit(b"second");
        let end1 = s.feed(5, 2, false, &[(&[a, b], b"one"), (&[], b"two")]);
        s.unit(b"not attached");
        let end2 = s.feed(7, 2, true, &[(&[b], b"three")]);
        let out = scan(&s.bytes, 100, pos(100), None, usize::MAX, &|_| true);
        assert_eq!(out.stop, Stop::WindowEnd);
        assert!(out.holes.is_empty());
        let frame = |r: (u64, u32)| s.bytes[(r.0 - 100) as usize..(r.0 - 100) as usize + r.1 as usize].to_vec();
        let mark1 = FeedMark { index: LogIndex(5), term: 2 };
        let mark2 = FeedMark { index: LogIndex(7), term: 2 };
        assert_eq!(out.next, out.records[1].1);
        assert_eq!(
            decoded(out),
            vec![
                FeedRecord {
                    mark: mark1,
                    closing: false,
                    after: FeedPos { offset: end1, last: mark1, ..pos(0) },
                    items: vec![FeedItem { bytes: b"one".to_vec(), attached: vec![frame(a), frame(b)] }, FeedItem { bytes: b"two".to_vec(), attached: vec![] }],
                },
                FeedRecord { mark: mark2, closing: true, after: FeedPos { offset: end2, last: mark2, ..pos(0) }, items: vec![FeedItem { bytes: b"three".to_vec(), attached: vec![frame(b)] }] },
            ]
        );
        // Records after the scanned bytes only: nothing, and the reader stays.
        let none = scan(&[], end2, pos(end2), None, usize::MAX, &|_| true);
        assert_eq!((none.records.len(), none.next, none.stop), (0, pos(end2), Stop::WindowEnd));
        // Engine records after the last feed record move only the read on.
        let mut t = Seg::new(100);
        t.unit(b"x");
        let out = scan(&t.bytes, 100, pos(100), None, usize::MAX, &|_| true);
        assert_eq!((out.records.len(), out.next, out.passed), (0, pos(100), t.at()));
    }

    #[test]
    fn a_kept_step_answers_every_position_in_it_as_a_scan_of_its_segment_would() {
        // A step from offset 100: units, a record, a mark (as of an
        // earlier step), a unit, a record.
        let mut s = Seg::new(100);
        let a = s.unit(b"first");
        let b = s.unit(b"second");
        let c = s.unit(b"third");
        let r1 = s.at();
        let end1 = s.feed(5, 2, false, &[(&[a, (b.0 + 2, 3)], b"one"), (&[], b"two")]);
        let mark = s.feed(5, 2, false, &[]);
        let d = s.unit(b"not attached by the first");
        let r2 = s.at();
        let end2 = s.feed(5, 2, true, &[(&[c, d, a], b"three")]);
        let records = vec![(r1, (end1 - r1) as u32), (end1, (mark - end1) as u32), (r2, (end2 - r2) as u32)];
        let tail = FeedTail::of_step(G, LogIndex(10), 100, &s.bytes, 100, &records, 0).expect("kept");
        let all = |_: FeedMark| true;
        let first_only = |m: FeedMark| m.index == LogIndex(5) && m.term == 2;
        let not_the_second = |_: FeedMark| false;
        // Where a reader may stand: the step's start, past units (a cut
        // window moved it), between the records.
        for at in [100, r1, end1, mark] {
            for budget in [usize::MAX, 1] {
                for held in [&all as &dyn Fn(FeedMark) -> bool, &first_only, &not_the_second] {
                    // The scan of the rest of the segment, its attachments
                    // before the window filled as the leader fills them.
                    let mut read = scan(&s.bytes[(at - 100) as usize..], at, pos(at), None, budget, held);
                    if !read.holes.is_empty() {
                        let (lo, hi) = read.span;
                        assert!(read.fill(&s.bytes[(lo - 100) as usize..(hi - 100) as usize]), "the holes are in the step");
                    }
                    let (next, stop) = (read.next, read.stop);
                    let from_disk = read.into_records();
                    let from_ram = scan_tail(&tail, pos(at), budget, held);
                    assert_eq!(from_ram, Some((from_disk.clone(), next, stop)), "at {at} budget {budget}");
                    // Byte for byte: what each reader is sent.
                    assert!(from_ram.unwrap().0.iter().eq(from_disk.iter()));
                }
            }
        }
        // Not answered: past its end, before its start, inside a frame,
        // another segment.
        for at in [end2, 99, r1 + 1, end1 + 2, r2 + 3] {
            assert_eq!(scan_tail(&tail, pos(at), usize::MAX, &all), None, "at {at}");
        }
        assert_eq!(scan_tail(&tail, FeedPos { seg: LogIndex(11), ..pos(100) }, usize::MAX, &all), None);
        // A step whose record attaches bytes before it is not kept.
        assert_eq!(FeedTail::of_step(G, LogIndex(10), 100, &s.bytes[(c.0 - 100) as usize..], c.0, &records, 0), None);
        // Nor a step of marks alone: nothing to send.
        assert_eq!(FeedTail::of_step(G, LogIndex(10), 100, &s.bytes, 100, &records[1..2], 0), None);
    }

    #[test]
    fn a_scan_stops_at_the_budget_but_always_returns_one_record() {
        let mut s = Seg::new(0);
        let end1 = s.feed(5, 2, false, &[(&[], &[7; 100])]);
        s.feed(6, 2, false, &[(&[], &[7; 100])]);
        let out = scan(&s.bytes, 0, pos(0), None, 1, &|_| true);
        assert_eq!((out.records.len(), out.stop, out.next.offset), (1, Stop::Budget, end1));
        let one = out.wire.len();
        let both = scan(&s.bytes, 0, pos(0), None, 2 * one, &|_| true);
        assert_eq!((both.records.len(), both.stop), (2, Stop::WindowEnd));
        assert_eq!(scan(&s.bytes, 0, pos(0), None, 2 * one - 1, &|_| true).records.len(), 1, "a budget counts wire bytes exactly");
    }

    #[test]
    fn a_scan_stops_at_the_trailer_and_past_a_restore_point() {
        let mut s = Seg::new(0);
        let end1 = s.feed(5, 2, false, &[(&[], b"a")]);
        let trailer = s.trailer();
        let out = scan(&s.bytes, 0, pos(0), None, usize::MAX, &|_| true);
        assert_eq!((out.records.len(), out.stop, out.next.offset), (1, Stop::Trailer, end1));
        assert_eq!(end1, trailer, "the reader stays before the trailer");
        let mut r = Seg::new(0);
        let end1 = r.feed(5, 2, false, &[(&[], b"a")]);
        r.feed(6, 2, false, &[(&[], b"b")]);
        let out = scan(&r.bytes, 0, pos(0), Some(LogIndex(5)), usize::MAX, &|_| true);
        assert_eq!((out.records.len(), out.stop, out.next.offset), (1, Stop::Restore, end1));
        assert_eq!(scan(&r.bytes, 0, pos(0), Some(LogIndex(6)), usize::MAX, &|_| true).stop, Stop::WindowEnd, "at the restore point: kept");
    }

    /// A record the history does not hold stops the scan before it: the
    /// records before it are kept and the reader stays after them.
    #[test]
    fn a_scan_stops_at_a_record_the_history_does_not_hold() {
        let mut s = Seg::new(0);
        let end1 = s.feed(5, 2, false, &[(&[], b"a")]);
        s.feed(6, 3, false, &[(&[], b"b")]);
        s.feed(7, 3, false, &[(&[], b"c")]);
        let held = |m: FeedMark| m.term == 2;
        let out = scan(&s.bytes, 0, pos(0), None, usize::MAX, &held);
        assert_eq!((out.records.len(), out.stop, out.next.offset), (1, Stop::Stale, end1));
        let first = scan(&s.bytes, 0, pos(0), None, usize::MAX, &|_| false);
        assert_eq!((first.records.len(), first.stop, first.next), (0, Stop::Stale, pos(0)), "the first: nothing, the reader stays");
    }

    #[test]
    fn a_cut_frame_is_passed_waited_for_or_read_whole() {
        let mut s = Seg::new(100);
        let u = s.unit(&[1; 50]);
        let cut = &s.bytes[..20];
        let out = scan(cut, 100, pos(100), None, usize::MAX, &|_| true);
        assert_eq!((out.stop, out.next, out.passed), (Stop::Big { frame: u64::from(u.1) }, pos(100), 100), "an engine record cut at window start is read whole and CRC-verified");
        let mut f = Seg::new(100);
        let frame = f.feed(5, 2, false, &[(&[], &[1; 50])]) - 100;
        let out = scan(&f.bytes[..20], 100, pos(100), None, usize::MAX, &|_| true);
        assert_eq!((out.stop, out.next.offset), (Stop::Big { frame }, 100), "the first feed record cut: read it whole");
        let mut two = Seg::new(0);
        let end1 = two.feed(5, 2, false, &[(&[], b"a")]);
        two.feed(6, 2, false, &[(&[], &[1; 50])]);
        let out = scan(&two.bytes[..end1 as usize + 20], 0, pos(0), None, usize::MAX, &|_| true);
        assert_eq!((out.records.len(), out.stop, out.next.offset), (1, Stop::WindowEnd, end1), "a later one waits");
        // Fewer bytes than a frame header: nothing to tell.
        let out = scan(&two.bytes[end1 as usize..end1 as usize + 4], end1, pos(end1), None, usize::MAX, &|_| true);
        assert_eq!((out.stop, out.next.offset), (Stop::WindowEnd, end1));
    }

    #[test]
    fn a_damaged_frame_or_record_stops_the_scan() {
        let mut s = Seg::new(0);
        s.feed(5, 2, false, &[(&[], b"a")]);
        let mut bad = s.bytes.clone();
        let last = bad.len() - 1;
        bad[last] ^= 1;
        assert_eq!(scan(&bad, 0, pos(0), None, usize::MAX, &|_| true).stop, Stop::Damaged, "crc");
        // A feed record naming bytes after itself.
        let mut t = Seg::new(0);
        t.feed(5, 2, false, &[(&[(0, 1_000)], b"a")]);
        assert_eq!(scan(&t.bytes, 0, pos(0), None, usize::MAX, &|_| true).stop, Stop::Damaged);
    }

    #[test]
    fn a_cut_feed_frame_with_corrupted_tag_is_not_skipped() {
        let mut s = Seg::new(0);
        s.unit(&[7; 64]);
        let feed_at = s.at() as usize;
        let feed_end = s.feed(5, 2, false, &[(&[], &[9; 120])]) as usize;
        s.feed(6, 2, true, &[]);
        // Zeroing the tag byte (as in a zeroed sector) keeps the length
        // intact while disguising `REC_FEED` as `0x00`.
        let mut bad = s.bytes.clone();
        bad[feed_at + FRAME_HEADER] = 0;
        let cut = &bad[..feed_at + 32];
        assert!(cut.len() < feed_end);
        let out = scan(cut, 0, pos(0), None, usize::MAX, &|_| true);
        assert_eq!(out.passed, feed_at as u64, "must not skip unverified cut frame past offset {feed_at}");
        // Also when the cut corrupted frame is at the start of the window:
        let out2 = scan(&bad[feed_at..feed_at + 32], feed_at as u64, pos(feed_at as u64), None, usize::MAX, &|_| true);
        assert_eq!(out2.passed, feed_at as u64, "must not skip unverified cut frame at window start");
        assert_eq!(out2.stop, Stop::Big { frame: (feed_end - feed_at) as u64 });
    }

    #[test]
    fn corrupted_offset_zero_header_with_oversized_length_and_bad_tag_is_damaged() {
        for tag in [0u8, 1u8, REC_FEED, 0xffu8] {
            let mut bad = vec![0u8; FEED_READ_MIN * 2];
            bad[0..4].copy_from_slice(&100_000u32.to_le_bytes());
            bad[FRAME_HEADER] = tag;
            let out = scan(&bad, 0, pos(0), None, usize::MAX, &|_| true);
            assert_eq!(out.stop, Stop::Damaged, "offset-0 oversized frame with tag {tag:#x} must be damaged");
        }
    }

    #[test]
    fn cut_frame_exceeding_record_max_is_damaged() {
        use plinth_state::codec::RECORD_MAX;
        let huge = (RECORD_MAX as u32) + 1;
        // At window start (offset > 0):
        let mut head = vec![0u8; 64];
        head[0..4].copy_from_slice(&huge.to_le_bytes());
        head[FRAME_HEADER] = 1;
        let out = scan(&head, 100, pos(100), None, usize::MAX, &|_| true);
        assert_eq!(out.stop, Stop::Damaged, "cut frame past RECORD_MAX at window start must be damaged");
        // After a valid prefix frame:
        let mut s = Seg::new(0);
        s.unit(b"prefix");
        let prefix_end = s.at() as usize;
        s.bytes.extend_from_slice(&head);
        let out2 = scan(&s.bytes, 0, pos(0), None, usize::MAX, &|_| true);
        assert_eq!((out2.passed, out2.stop), (prefix_end as u64, Stop::Damaged), "cut frame past RECORD_MAX after prefix must be damaged");
    }

    #[test]
    fn attachments_before_the_scanned_bytes_are_listed_to_read() {
        let mut s = Seg::new(0);
        let a = s.unit(b"earlier step");
        let from = s.at();
        let b = s.unit(b"this step");
        s.feed(5, 2, false, &[(&[a, b], b"x")]);
        let mut out = scan(&s.bytes[from as usize..], from, pos(from), None, usize::MAX, &|_| true);
        assert_eq!(out.holes.len(), 1);
        let h = out.holes[0];
        assert_eq!((h.offset, h.len), (a.0, a.1));
        assert!(out.wire[h.at..h.at + h.len as usize].iter().all(|&b| b == 0), "zeros until read");
        // Filled from a read of its records: a short one, or one with a
        // record that fails its check, is refused.
        assert_eq!(out.span, (a.0, from + u64::from(b.1)));
        let read = s.bytes[a.0 as usize..(from + u64::from(b.1)) as usize].to_vec();
        assert!(!out.fill(&read[..read.len() - 1]));
        for i in 0..read.len() {
            let mut bad = read.clone();
            bad[i] ^= 4;
            assert!(!out.fill(&bad), "byte {i} damaged");
        }
        let zeros = vec![0; read.len()];
        assert!(!out.fill(&zeros), "zeros are no records");
        assert!(out.fill(&read));
        let rec = &decoded(out)[0];
        let frame = |r: (u64, u32)| s.bytes[r.0 as usize..][..r.1 as usize].to_vec();
        assert_eq!(rec.items[0].attached, vec![frame(a), frame(b)]);
    }

    /// Records whose attachments lie further apart than one read takes are
    /// not answered together.
    #[test]
    fn a_scan_stops_before_attachments_too_far_apart_to_read_at_once() {
        let mut s = Seg::new(0);
        let a = s.unit(b"early");
        s.unit(&vec![0; FEED_SPAN_MAX as usize]);
        let b = s.unit(b"late");
        let from = s.at();
        let mid = s.feed(5, 2, false, &[(&[a], b"x")]);
        let end = s.feed(6, 2, false, &[(&[b], b"y")]);
        let read = |at: u64| scan(&s.bytes[at as usize..], at, pos(at), None, usize::MAX, &|_| true);
        let out = read(from);
        assert_eq!((out.records.len(), out.stop, out.next.offset), (1, Stop::Budget, mid));
        assert_eq!((out.holes.len(), out.span), (1, (a.0, a.0 + u64::from(a.1))));
        let out = read(mid);
        assert_eq!((out.records.len(), out.stop, out.next.offset), (1, Stop::WindowEnd, end));
        assert_eq!(out.span, (b.0, from));
    }

    // ----- asks -----

    const C: ConnId = ConnId(9);

    fn from(g: u64) -> FeedFrom {
        FeedFrom { pos: FeedPos::start(GroupId(g)), checkpoints: Vec::new() }
    }

    fn c(id: u64) -> ClientRef {
        ClientRef { conn: C, id }
    }

    fn record(index: u64, bytes: usize) -> FeedRecord {
        let mark = FeedMark { index: LogIndex(index), term: 1 };
        FeedRecord { mark, closing: false, after: FeedPos { group: GroupId(1), seg: LogIndex(1), offset: index * 100, last: mark }, items: vec![FeedItem { bytes: vec![0; bytes], attached: vec![] }] }
    }

    /// The records a scan found, decoded.
    fn decoded(s: Scanned) -> Vec<FeedRecord> {
        decode_records(&s.into_records()).expect("records decode")
    }

    /// Bytes a record is sent as.
    fn record_size(r: &FeedRecord) -> usize {
        feed_records(std::slice::from_ref(r)).wire_len()
    }

    fn chunk(g: u64, records: Vec<FeedRecord>) -> PartOut {
        let start = FeedPos::start(GroupId(g));
        let next = records.last().map_or(start, |r| r.after);
        PartOut::Chunk(FeedChunk { group: GroupId(g), at_end: records.is_empty(), records: feed_records(&records), next })
    }

    /// An answer, or `None` for `Next::Wait`.
    fn answer(n: Next) -> Option<(ClientRef, FeedReply)> {
        match n {
            Next::Answer(c, r) => Some((c, r)),
            Next::Wait => None,
            Next::Again(..) => panic!("{n:?}"),
        }
    }

    fn done(ask: u64, idx: u32, out: PartOut) -> PartDone {
        PartDone { of: PartOf { conn: C, ask, idx }, out }
    }

    #[test]
    fn an_ask_with_nothing_new_parks_until_its_group_lands_or_its_wait_ends() {
        let mut a = FeedAsks::default();
        let t0 = Mono(0);
        let targets = vec![Some(GroupId(1)), Some(GroupId(2))];
        assert!(a.begin(c(1), &[from(1), from(2)], targets, 5_000, 1 << 20, t0).is_some());
        let parts = a.parts(C, None);
        assert_eq!(parts.len(), 2);
        let ask = parts[0].0.ask;
        assert_eq!(answer(a.part_done(done(ask, 0, waits(FeedPos::start(GroupId(1)))), t0)), None);
        assert_eq!(answer(a.part_done(done(ask, 0, waits(FeedPos::start(GroupId(1)))), t0)), None, "a repeat is ignored");
        assert_eq!(answer(a.part_done(done(ask, 1, waits(FeedPos::start(GroupId(2)))), t0)), None, "parked");
        assert_eq!(answer(a.part_done(done(ask, 1, waits(FeedPos::start(GroupId(2)))), t0)), None, "parked asks take no answers");
        assert_eq!(a.landed(GroupId(3)), vec![], "another group");
        assert_eq!(a.landed(GroupId(2)), vec![(C, vec![1])]);
        assert_eq!(a.landed(GroupId(2)), vec![], "not parked any more");
        let (to, reply) = answer(a.part_done(done(ask, 1, chunk(2, vec![record(3, 10)])), t0)).unwrap();
        assert_eq!(to, c(1));
        let FeedReply::Feed { chunks, not_leader, rewound } = reply else { panic!("{reply:?}") };
        assert_eq!((chunks.len(), chunks[1].records.len(), not_leader, rewound), (2, 1, vec![], vec![]));
        assert!(a.is_empty());
        // The wait ends: answered with nothing new.
        a.begin(c(2), &[from(1)], vec![Some(GroupId(1))], 5_000, 1 << 20, t0).unwrap();
        let ask = a.parts(C, None)[0].0.ask;
        assert_eq!(answer(a.part_done(done(ask, 0, waits(FeedPos::start(GroupId(1)))), t0)), None);
        assert_eq!(a.expire(t0.plus_ms(4_999)), vec![]);
        let out = a.expire(t0.plus_ms(5_000));
        assert_eq!(out.len(), 1);
        assert!(matches!(&out[0].1, FeedReply::Feed { chunks, .. } if chunks[0].at_end && chunks[0].records.is_empty()));
    }

    #[test]
    fn an_answer_goes_at_once_with_news_or_without_a_wait() {
        let mut a = FeedAsks::default();
        for (wait, out, answered) in [
            (5_000, waits(FeedPos::start(GroupId(1))), false),
            (0, waits(FeedPos::start(GroupId(1))), true),
            (5_000, PartOut::NotLeader(Some(NodeId(2))), true),
            (5_000, PartOut::Rewound(FeedPos::start(GroupId(1))), true),
            (5_000, chunk(1, vec![record(3, 1)]), true),
        ] {
            a.closed(C);
            a.begin(c(1), &[from(1)], vec![Some(GroupId(1))], wait, 1 << 20, Mono(0)).unwrap();
            let ask = a.parts(C, None)[0].0.ask;
            assert_eq!(answer(a.part_done(done(ask, 0, out.clone()), Mono(0))).is_some(), answered, "{out:?}");
        }
        a.closed(C);
        a.begin(c(1), &[from(1), from(2)], vec![Some(GroupId(1)), None], 5_000, 1 << 20, Mono(0)).unwrap();
        let ask = a.parts(C, None)[0].0.ask;
        answer(a.part_done(done(ask, 0, PartOut::Rewound(FeedPos::start(GroupId(7)))), Mono(0)));
        let (_, reply) = answer(a.part_done(done(ask, 1, PartOut::NotLeader(None)), Mono(0))).unwrap();
        let FeedReply::Feed { chunks, not_leader, rewound } = reply else { panic!() };
        assert_eq!(chunks, vec![]);
        assert_eq!(not_leader, vec![(GroupId(2), None)]);
        assert_eq!(rewound, vec![FeedRewound { group: GroupId(1), to: FeedPos::start(GroupId(7)) }]);
    }

    #[test]
    fn a_second_ask_replaces_a_parked_one_and_is_refused_while_one_reads() {
        let mut a = FeedAsks::default();
        a.begin(c(1), &[from(1)], vec![Some(GroupId(1))], 5_000, 1 << 20, Mono(0)).unwrap();
        assert!(a.begin(c(2), &[from(1)], vec![Some(GroupId(1))], 5_000, 1 << 20, Mono(0)).is_none(), "still reading");
        let ask = a.parts(C, None)[0].0.ask;
        answer(a.part_done(done(ask, 0, waits(FeedPos::start(GroupId(1)))), Mono(0)));
        let b = a.begin(c(2), &[from(1)], vec![Some(GroupId(1))], 5_000, 1 << 20, Mono(0)).unwrap();
        let (old, reply) = b.replaced.unwrap();
        assert_eq!(old, c(1));
        assert!(matches!(reply, FeedReply::Feed { chunks, .. } if chunks[0].at_end));
        // The old ask's late answers are not the new one's.
        assert_eq!(answer(a.part_done(done(ask, 0, chunk(1, vec![record(3, 1)])), Mono(0))), None);
        assert!(a.parts(C, None)[0].0.ask > ask);
    }

    #[test]
    fn a_stuck_ask_is_answered_retry_and_a_closed_one_is_dropped() {
        let mut a = FeedAsks::default();
        a.begin(c(1), &[from(1)], vec![Some(GroupId(1))], 1_000, 1 << 20, Mono(0)).unwrap();
        assert_eq!(a.expire(Mono(0).plus_ms(1_000)), vec![], "reading, not stuck yet");
        assert_eq!(a.expire(Mono(0).plus_ms(1_000 + FEED_STUCK_MS)), vec![(c(1), FeedReply::Retry)]);
        a.begin(c(2), &[from(1)], vec![Some(GroupId(1))], 1_000, 1 << 20, Mono(0)).unwrap();
        a.closed(C);
        assert!(a.is_empty());
        assert_eq!(a.expire(Mono(u64::MAX)), vec![]);
        // A busy part answers the whole ask "retry later".
        a.begin(c(3), &[from(1)], vec![Some(GroupId(1))], 1_000, 1 << 20, Mono(0)).unwrap();
        let ask = a.parts(C, None)[0].0.ask;
        assert_eq!(answer(a.part_done(done(ask, 0, PartOut::Busy), Mono(0))), Some((c(3), FeedReply::Retry)));
    }

    #[test]
    fn a_group_that_lands_while_an_ask_reads_runs_its_parts_again() {
        let mut a = FeedAsks::default();
        a.begin(c(1), &[from(1), from(2)], vec![Some(GroupId(1)), Some(GroupId(2))], 5_000, 1 << 20, Mono(0)).unwrap();
        let ask = a.parts(C, None)[0].0.ask;
        assert_eq!(a.landed(GroupId(1)), vec![], "still reading: noted, not run yet");
        assert_eq!(a.landed(GroupId(1)), vec![]);
        assert_eq!(a.part_done(done(ask, 0, waits(FeedPos::start(GroupId(1)))), Mono(0)), Next::Again(C, vec![0]));
        assert_eq!(answer(a.part_done(done(ask, 0, waits(FeedPos::start(GroupId(1)))), Mono(0))), None, "nothing after all");
        assert_eq!(a.landed(GroupId(1)), vec![(C, vec![0])], "at its end, whatever part 1 reads");
        assert_eq!(answer(a.part_done(done(ask, 0, waits(FeedPos::start(GroupId(1)))), Mono(0))), None);
        assert_eq!(answer(a.part_done(done(ask, 1, waits(FeedPos::start(GroupId(2)))), Mono(0))), None);
        assert_eq!(a.landed(GroupId(2)), vec![(C, vec![1])], "parked now");
    }

    /// One part to retry later never takes the others' answers with it: they
    /// go at once, or, with nothing new in them, after a short wait.
    #[test]
    fn a_part_to_retry_later_leaves_the_others_answered() {
        let at = |g: u64, at_end: bool| FeedChunk { group: GroupId(g), records: FeedRecords::new(), next: FeedPos::start(GroupId(g)), at_end };
        let two = |a: &mut FeedAsks, wait: u32| {
            a.closed(C);
            a.begin(c(1), &[from(1), from(2)], vec![Some(GroupId(1)), Some(GroupId(2))], wait, 1 << 20, Mono(0)).unwrap();
            let ask = a.parts(C, None)[0].0.ask;
            assert_eq!(answer(a.part_done(done(ask, 0, PartOut::Busy), Mono(0))), None);
            ask
        };
        let mut a = FeedAsks::default();
        let ask = two(&mut a, 5_000);
        let (_, reply) = answer(a.part_done(done(ask, 1, chunk(2, vec![record(3, 10)])), Mono(0))).unwrap();
        let FeedReply::Feed { chunks, .. } = reply else { panic!("{reply:?}") };
        assert_eq!((&chunks[0], chunks[1].records.len()), (&at(1, false), 1));
        // Nothing new in the other: it is woken as ever, the busy one is not.
        let ask = two(&mut a, 5_000);
        assert_eq!(answer(a.part_done(done(ask, 1, waits(FeedPos::start(GroupId(2)))), Mono(0))), None, "parked");
        assert_eq!(a.landed(GroupId(1)), vec![]);
        assert_eq!(a.landed(GroupId(2)), vec![(C, vec![1])]);
        assert_eq!(answer(a.part_done(done(ask, 1, waits(FeedPos::start(GroupId(2)))), Mono(0))), None, "parked again");
        assert_eq!(a.expire(Mono(0).plus_ms(FEED_RETRY_MS - 1)), vec![]);
        let quiet = FeedReply::Feed { chunks: vec![at(1, false), at(2, true)], not_leader: vec![], rewound: vec![] };
        assert_eq!(a.expire(Mono(0).plus_ms(FEED_RETRY_MS)), vec![(c(1), quiet.clone())]);
        // Without a wait: at once.
        let ask = two(&mut a, 0);
        assert_eq!(answer(a.part_done(done(ask, 1, waits(FeedPos::start(GroupId(2)))), Mono(0))), Some((c(1), quiet)));
        let ask = two(&mut a, 5_000);
        assert_eq!(answer(a.part_done(done(ask, 1, PartOut::Busy), Mono(0))), Some((c(1), FeedReply::Retry)), "nothing to wait for");
    }

    /// A read that does not come back holds up neither the records the other
    /// parts read nor those their groups write later.
    #[test]
    fn a_read_that_hangs_does_not_hold_the_other_parts() {
        let mut a = FeedAsks::default();
        a.begin(c(1), &[from(1), from(2)], vec![Some(GroupId(1)), Some(GroupId(2))], 5_000, 1 << 20, Mono(0)).unwrap();
        let ask = a.parts(C, None)[0].0.ask;
        assert_eq!(answer(a.part_done(done(ask, 1, waits(FeedPos::start(GroupId(2)))), Mono(0))), None);
        assert_eq!(a.landed(GroupId(2)), vec![(C, vec![1])]);
        let t = Mono(0).plus_ms(2_000);
        assert_eq!(answer(a.part_done(done(ask, 1, chunk(2, vec![record(3, 10)])), t)), None, "the first part may come soon");
        assert_eq!(a.landed(GroupId(2)), vec![], "its records are not read again");
        assert_eq!(a.expire(t.plus_ms(FEED_SETTLE_MS - 1)), vec![]);
        let out = a.expire(t.plus_ms(FEED_SETTLE_MS));
        let [(_, FeedReply::Feed { chunks, .. })] = &out[..] else { panic!("{out:?}") };
        assert_eq!((chunks[0].at_end, chunks[0].next), (false, FeedPos::start(GroupId(1))));
        assert_eq!(chunks[1].records.len(), 1);
        assert_eq!(answer(a.part_done(done(ask, 0, chunk(1, vec![record(3, 1)])), t.plus_ms(FEED_SETTLE_MS))), None, "too late");
    }

    #[test]
    fn a_reply_is_cut_to_its_size_and_goes_on_after_the_last_record_kept() {
        let size = record_size(&record(1, 1_000));
        let mut a = FeedAsks::default();
        // Each part reads its share, at least the smallest window, never more than asked.
        let many: Vec<FeedFrom> = (1..=100).map(from).collect();
        a.begin(c(1), &many, vec![Some(GroupId(1)); 100], 0, 1 << 20, Mono(0)).unwrap();
        assert_eq!(a.parts(C, None)[0].3, FEED_PART_MIN);
        a.closed(C);
        a.begin(c(1), &[from(1)], vec![Some(GroupId(1))], 0, 1 << 20, Mono(0)).unwrap();
        assert_eq!(a.parts(C, None)[0].3, 1 << 20);
        a.closed(C);
        a.begin(c(1), &[from(1)], vec![Some(GroupId(1))], 0, 1 << 22, Mono(0)).unwrap();
        assert_eq!(a.parts(C, None)[0].3, FEED_TURN_BYTES, "an answer fits one turn");
        a.closed(C);
        let budget = size * 2 + PART_OVERHEAD * 2;
        a.begin(c(1), &[from(1), from(2)], vec![Some(GroupId(1)), Some(GroupId(2))], 0, budget as u32, Mono(0)).unwrap();
        let parts = a.parts(C, None);
        assert_eq!(parts[0].3, budget);
        let ask = parts[0].0.ask;
        answer(a.part_done(done(ask, 0, chunk(1, vec![record(1, 1_000)])), Mono(0)));
        let (_, reply) = answer(a.part_done(done(ask, 1, chunk(2, vec![record(2, 1_000), record(3, 1_000)])), Mono(0))).unwrap();
        let FeedReply::Feed { chunks, .. } = reply else { panic!() };
        assert_eq!(chunks[0].records.len(), 1);
        assert_eq!(chunks[1].records.len(), 1, "cut");
        assert_eq!((chunks[1].next, chunks[1].at_end), (record(2, 1_000).after, false));
        // No room for a part's first record: the part is left out.
        a.begin(c(1), &[from(1), from(2)], vec![Some(GroupId(1)), Some(GroupId(2))], 0, 1, Mono(0)).unwrap();
        let ask = a.parts(C, None)[0].0.ask;
        answer(a.part_done(done(ask, 0, chunk(1, vec![record(1, 1_000)])), Mono(0)));
        let (_, reply) = answer(a.part_done(done(ask, 1, chunk(2, vec![record(2, 1_000)])), Mono(0))).unwrap();
        assert!(matches!(&reply, FeedReply::Feed { chunks, .. } if chunks.len() == 1 && chunks[0].group == GroupId(1)), "{reply:?}");
        // The first record goes whatever the size asked for.
        a.begin(c(2), &[from(1)], vec![Some(GroupId(1))], 0, 1, Mono(0)).unwrap();
        let ask = a.parts(C, None)[0].0.ask;
        let (_, reply) = answer(a.part_done(done(ask, 0, chunk(1, vec![record(1, 1_000), record(2, 1_000)])), Mono(0))).unwrap();
        assert!(matches!(reply, FeedReply::Feed { chunks, .. } if chunks[0].records.len() == 1));
        // Unless it does not fit a frame.
        a.begin(c(3), &[from(1)], vec![Some(GroupId(1))], 0, 1, Mono(0)).unwrap();
        let ask = a.parts(C, None)[0].0.ask;
        let (_, reply) = answer(a.part_done(done(ask, 0, chunk(1, vec![record(1, FEED_REPLY_MAX)])), Mono(0))).unwrap();
        assert_eq!(reply, FeedReply::TooLarge);
    }

    /// A turn sends answers while their records fit `FEED_TURN_BYTES`, its
    /// first whatever its size; the rest go in later turns, in order.
    #[test]
    fn answers_go_out_in_turns_of_bounded_bytes() {
        let reply = |n: usize, bytes: usize| {
            let records: Vec<FeedRecord> = (1..=n as u64).map(|i| record(i, bytes)).collect();
            let PartOut::Chunk(chunk) = chunk(1, records) else { unreachable!() };
            FeedReply::Feed { chunks: vec![chunk], not_leader: Vec::new(), rewound: Vec::new() }
        };
        let third = FEED_TURN_BYTES / 3;
        let mut a = FeedAsks::default();
        assert!(a.release().is_empty() && !a.answers_wait());
        for id in 1..=4 {
            a.answer(c(id), reply(1, third));
        }
        a.answer(c(5), FeedReply::Retry);
        a.new_turn();
        let ids = |v: Vec<(ClientRef, FeedReply)>| v.into_iter().map(|(c, _)| c.id).collect::<Vec<_>>();
        assert_eq!(ids(a.release()), vec![1, 2], "two thirds and their envelopes fit, a third does not");
        assert!(a.answers_wait());
        assert!(a.release().is_empty(), "nothing more in the same turn");
        a.new_turn();
        assert_eq!(ids(a.release()), vec![3, 4, 5], "a reply of no records goes beside them");
        assert!(!a.answers_wait());
        // An answer larger than a turn goes alone, first in its turn.
        a.answer(c(6), reply(3, third + 100));
        a.answer(c(7), reply(1, 10));
        a.new_turn();
        assert_eq!(ids(a.release()), vec![6]);
        a.new_turn();
        assert_eq!(ids(a.release()), vec![7]);
    }

    #[test]
    fn a_full_reply_of_many_groups_and_tiny_items_fits_its_frame() {
        use plinth_core::limits::SUBSCRIBE_GROUPS_MAX;
        // Items of one 1-byte attachment: their encoding is mostly overhead.
        let tiny = FeedItem { bytes: vec![], attached: vec![vec![1]] };
        let rec = |i: u64| FeedRecord { items: vec![tiny.clone(); 1_000], ..record(i, 0) };
        let records: Vec<FeedRecord> = (1..=(FEED_REPLY_MAX / record_size(&rec(1)) + 2) as u64).map(rec).collect();
        let groups = SUBSCRIBE_GROUPS_MAX as u64;
        let many: Vec<FeedFrom> = (1..=groups).map(from).collect();
        let mut a = FeedAsks::default();
        a.begin(c(1), &many, many.iter().map(|f| Some(f.pos.group)).collect(), 0, FEED_REPLY_MAX as u32, Mono(0)).unwrap();
        let ask = a.parts(C, None)[0].0.ask;
        let mut reply = answer(a.part_done(done(ask, 0, chunk(1, records)), Mono(0)));
        for g in 2..=groups {
            reply = reply.or(answer(a.part_done(done(ask, (g - 1) as u32, waits(FeedPos::start(GroupId(g)))), Mono(0))));
        }
        let Some((_, FeedReply::Feed { chunks, not_leader, rewound })) = reply else { panic!("{reply:?}") };
        assert!(!chunks[0].records.is_empty() && !chunks[0].at_end, "cut to the budget");
        let mut out = Vec::new();
        plinth_wire::put_feed_answer(&mut out, &chunks, &not_leader, &rewound);
        assert!(out.len() <= FEED_REPLY_MAX, "{} bytes encoded, {FEED_REPLY_MAX} allowed", out.len());
    }

    /// The segment bytes a group of the kv engine writes for `changes`
    /// puts of one key applied in one entry, then a closing slice.
    fn burst_segment(changes: u64) -> Vec<u8> {
        use plinth_core::cmd::{CoreCmd, MoveCmd, Slice};
        use plinth_core::config::Tune;
        use plinth_core::{DcId, LogTime, MapEpoch, MoveUnit};
        use plinth_kvtest::{key, KvCmd, State};
        let k = key(1);
        let mut s = State::new(G, DcId(1), &Tune::default());
        let mut fx = plinth_state::Effects::default();
        s.apply(LogIndex(1), 1, LogTime(1), &[KvCmd::Core(CoreCmd::Move(MoveCmd::Activate { unit: MoveUnit::VShard(k.vshard()), epoch: 1 }))], &mut fx);
        s.set_map(MapEpoch(1), &[k.vshard()]);
        let puts: Vec<KvCmd> = (1..=changes).map(|v| KvCmd::Put { key: k, value: v, if_version: None }).collect();
        s.apply(LogIndex(2), 1, LogTime(2), &puts, &mut fx);
        s.apply(LogIndex(3), 1, LogTime(3), &[KvCmd::Core(CoreCmd::Slice(Slice { close: true }))], &mut fx);
        let mut bytes = Vec::new();
        for f in fx.files.drain(..) {
            assert_eq!(f.offset, bytes.len() as u64, "one segment, written in order");
            bytes.extend_from_slice(&f.bytes);
        }
        bytes
    }

    #[test]
    fn a_step_whose_feed_passes_a_reply_frame_is_read_record_by_record() {
        // About 70 reply bytes per change: one step past a reply frame.
        let changes = (FEED_REPLY_MAX / 60) as u64;
        let bytes = burst_segment(changes);
        let mut pos = FeedPos { seg: LogIndex(1), ..FeedPos::start(G) };
        let (mut read, mut closing, mut records) = (0usize, Vec::new(), 0);
        let mut a = FeedAsks::default();
        loop {
            let window = &bytes[pos.offset as usize..];
            let out = scan(window, pos.offset, pos, None, FEED_REPLY_MAX, &|_| true);
            let (next, stop, scanned) = (out.next, out.stop, out.records.len());
            a.closed(C);
            a.begin(c(1), &[from(1)], vec![Some(G)], 0, FEED_REPLY_MAX as u32, Mono(0)).unwrap();
            let ask = a.parts(C, None)[0].0.ask;
            let part = PartOut::Chunk(FeedChunk { group: G, records: out.into_records(), next, at_end: stop == Stop::WindowEnd });
            let (_, reply) = answer(a.part_done(done(ask, 0, part), Mono(0))).unwrap();
            let FeedReply::Feed { chunks, .. } = reply else { panic!("{reply:?}") };
            let chunk = &chunks[0];
            for r in decode_records(&chunk.records).unwrap() {
                assert!(record_size(&r) <= plinth_core::limits::FEED_RECORD_MAX, "{}", record_size(&r));
                read += r.items.len();
                closing.push(r.closing);
                records += 1;
            }
            // At the trailer with every scanned record sent (an answer is
            // cut to a turn's bytes): the step is read.
            if (stop == Stop::Trailer && chunk.records.len() == scanned) || chunk.records.is_empty() {
                break;
            }
            pos = chunk.next;
        }
        assert_eq!(read as u64, changes, "every change, once");
        assert!(records > 8, "{records} records");
        assert_eq!(closing.iter().filter(|c| **c).count(), 1);
        assert_eq!(closing.last(), Some(&true), "only the step's last record closes");
    }
}
