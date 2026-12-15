//! Serving the applied-change feed (`CoreRequest::ReadFeed`).
//!
//! A reader asks for several groups at once. Each group's *part* is
//! answered by the group's leader on this engine (`Leader::feed_part`):
//! from its warm segments, local or fetched from S3, after checking the
//! reader's position against the group's history. This module holds what
//! is not per group:
//! - [`scan`]: the feed records in a window of segment bytes;
//! - [`FeedAsks`]: the asks of the connections, one per connection, each
//!   waiting for its parts, then answered or *parked* until a group writes
//!   a feed record or the ask's wait runs out.
//!
//! The engine keeps no state per reader beyond its one ask in flight: the
//! positions belong to the reader.

use crate::sink::ClientRef;
use plinth_core::feed::{FeedChunk, FeedFrom, FeedItem, FeedMark, FeedPos, FeedRecord, FeedRewound, FEED_WAIT_MS_MAX};
use plinth_core::io::ConnId;
use plinth_core::limits::CLIENT_FRAME_MAX;
use plinth_core::{FastMap, GroupId, LogIndex, Mono, NodeId};
use plinth_state::codec::FRAME_HEADER;
use plinth_state::codec::one_record;
use plinth_state::feed::{decode_feed, next_frame, FeedFrame, FeedTail, REC_FEED};
use plinth_state::segment::REC_SEG_TRAILER;

/// Smallest read window of one group's part: enough for a usual step's
/// records, however many groups share the reply.
pub(crate) const FEED_PART_MIN: usize = 64 << 10;
/// Bytes kept free in a reply frame for its envelope.
pub(crate) const FEED_SLACK: usize = 64 << 10;
/// Largest reply a reader can ask for.
pub(crate) const FEED_REPLY_MAX: usize = CLIENT_FRAME_MAX - FEED_SLACK;
/// An ask still reading this long after its wait ended (a helper lookup or
/// an S3 fetch that does not come back) is answered "retry later".
pub(crate) const FEED_STUCK_MS: u64 = 30_000;
/// Bytes counted besides their bytes, for the reply budget: at least
/// their encoded fields. A record (mark, flag, position, item count), an
/// entry (byte and attachment counts), an attachment (its length), and a
/// group's part of the reply (a chunk's group, count, position and flag; a
/// redirect; a rewind).
const RECORD_OVERHEAD: usize = 64;
const ITEM_OVERHEAD: usize = 8;
const ATTACH_OVERHEAD: usize = 4;
const PART_OVERHEAD: usize = 64;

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
    /// The disk reads are at their cap: the whole ask is answered "retry
    /// later".
    Busy,
    /// A record does not fit a reply frame.
    TooLarge,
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
    /// A part found the disk reads at their cap, or the ask was stuck.
    Retry,
    /// A record does not fit a reply frame.
    TooLarge,
}

/// A part with nothing new: the reader waits at `pos`.
pub(crate) fn waits(pos: FeedPos) -> PartOut {
    PartOut::Chunk(FeedChunk { group: pos.group, records: Vec::new(), next: pos, at_end: true })
}

// ----- scanning segment bytes ---------------------------------------------

/// Why a scan stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stop {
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
}

/// An attachment outside the bytes scanned (it names an earlier step's
/// record): read it before answering.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Outside {
    /// Which record, entry and attachment of the scan.
    pub record: usize,
    pub item: usize,
    pub attach: usize,
    /// The range in the segment.
    pub offset: u64,
    pub len: u32,
}

/// What a scan found.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Scanned {
    /// The feed records, in order (attachments in `outside` still empty).
    pub records: Vec<FeedRecord>,
    /// Where the reader goes on.
    pub next: FeedPos,
    /// Why it stopped.
    pub stop: Stop,
    /// Attachments to read.
    pub outside: Vec<Outside>,
}

/// Scan `bytes`, segment `pos.seg` of `pos.group` from file offset
/// `pos.offset`, for feed records, spending at most `budget` reply bytes
/// (the first record always fits). `limit`: records past this index are
/// not this history's (a restored group's old group); `held`: whether the
/// history holds a record's `(index, term)`. Records' positions say where
/// the reader goes on after each.
pub(crate) fn scan(bytes: &[u8], pos: FeedPos, limit: Option<LogIndex>, budget: usize, held: &dyn Fn(FeedMark) -> bool) -> Scanned {
    let mut out = Scanned { records: Vec::new(), next: pos, stop: Stop::WindowEnd, outside: Vec::new() };
    let start = pos.offset;
    let mut at = 0usize;
    let mut used = 0usize;
    loop {
        let frame = match next_frame(bytes, at) {
            Some(Ok(f)) => f,
            Some(Err(_)) => {
                out.stop = Stop::Damaged;
                return out;
            }
            None => {
                skip_cut_frame(bytes, at, &mut out);
                return out;
            }
        };
        let offset = start + at as u64;
        let end = at + frame.frame.len();
        match frame.payload.first().copied() {
            Some(REC_SEG_TRAILER) => {
                out.stop = Stop::Trailer;
                return out;
            }
            Some(REC_FEED) => {
                let Ok(feed) = decode_feed(frame.payload, offset) else {
                    out.stop = Stop::Damaged;
                    return out;
                };
                let window = |off: u64, len: u32| {
                    let from = usize::try_from(off.checked_sub(start)?).ok()?;
                    bytes.get(from..from.checked_add(len as usize)?)
                };
                if let Err(stop) = take_record(&mut out, &feed, start + end as u64, Limits { limit, budget, held }, &mut used, window) {
                    out.stop = stop;
                    return out;
                }
            }
            // Unit, run and outbox records are not the feed's.
            _ => out.next.offset = start + end as u64,
        }
        at = end;
    }
}

/// What a scan may take: records up to `limit` (a restored group's old
/// group), `budget` reply bytes, and records the history holds (`held`).
#[derive(Clone, Copy)]
struct Limits<'a> {
    limit: Option<LogIndex>,
    budget: usize,
    held: &'a dyn Fn(FeedMark) -> bool,
}

/// Add the feed record `feed`, whose frame ends at file offset `end` of
/// the scan's segment, to `out` (`used`: the reply bytes spent so far), or
/// say why the scan stops before it. `attached` gives the bytes of an
/// attachment at hand; one that is not is listed in `out.outside`, to read.
fn take_record<'b>(out: &mut Scanned, feed: &FeedFrame<'_>, end: u64, lim: Limits<'_>, used: &mut usize, attached: impl Fn(u64, u32) -> Option<&'b [u8]>) -> Result<(), Stop> {
    if lim.limit.is_some_and(|s| feed.head.index > s) {
        return Err(Stop::Restore);
    }
    let mark = FeedMark { index: feed.head.index, term: feed.head.term };
    if !(lim.held)(mark) {
        return Err(Stop::Stale);
    }
    let size = RECORD_OVERHEAD + feed.entries.iter().map(|e| item_size(e.bytes.len(), e.attach.iter().map(|a| a.1 as usize))).sum::<usize>();
    if !out.records.is_empty() && *used + size > lim.budget {
        return Err(Stop::Budget);
    }
    *used += size;
    let after = FeedPos { offset: end, last: mark, ..out.next };
    let record = out.records.len();
    let mut items = Vec::with_capacity(feed.entries.len());
    for (item, e) in feed.entries.iter().enumerate() {
        let mut attach_bytes = Vec::with_capacity(e.attach.len());
        for (attach, &(offset, len)) in e.attach.iter().enumerate() {
            match attached(offset, len) {
                Some(b) => attach_bytes.push(b.to_vec()),
                None => {
                    out.outside.push(Outside { record, item, attach, offset, len });
                    attach_bytes.push(Vec::new());
                }
            }
        }
        items.push(FeedItem { bytes: e.bytes.to_vec(), attached: attach_bytes });
    }
    out.records.push(FeedRecord { mark, closing: feed.head.closing, after, items });
    out.next = after;
    Ok(())
}

/// The records of `tail`, the feed records of a step this leader wrote,
/// for a reader at `pos`, as `scan` would find them in the segment: `None`
/// if the tail does not answer `pos` (another segment, before the tail's
/// start, past its end, or inside a record's frame) or does not hold every
/// byte of a record; the caller reads the segment instead. Every record of
/// a tail is the leader's own group's, so there is no restore limit.
pub(crate) fn scan_tail(tail: &FeedTail, pos: FeedPos, budget: usize, held: &dyn Fn(FeedMark) -> bool) -> Option<Scanned> {
    if pos.seg != tail.seg || pos.offset < tail.from || pos.offset >= tail.end() {
        return None;
    }
    let mut out = Scanned { records: Vec::new(), next: pos, stop: Stop::WindowEnd, outside: Vec::new() };
    let mut used = 0usize;
    let mut prev_end = tail.from;
    for (offset, frame) in tail.records() {
        let end = offset + frame.len() as u64;
        if end <= pos.offset {
            prev_end = end;
            continue;
        }
        // The reader stands between the record before and this one: no
        // feed record lies there. Anywhere else is inside a frame.
        if out.records.is_empty() && (pos.offset < prev_end || pos.offset > offset) {
            return None;
        }
        let feed = one_record(frame).ok().and_then(|payload| decode_feed(payload, offset).ok())?;
        // What lies before the record is not the feed's: passed, as a scan passes it.
        out.next.offset = offset;
        if let Err(stop) = take_record(&mut out, &feed, end, Limits { limit: None, budget, held }, &mut used, |off, len| tail.bytes_at(off, len)) {
            out.stop = stop;
            break;
        }
    }
    out.outside.is_empty().then_some(out)
}

/// The bytes end inside the frame at `at` (where `out.next` points). A
/// frame other than a feed record is passed by its header alone; the first
/// feed record, if it is the cut one, is `Big`; anything else waits for the
/// next window.
fn skip_cut_frame(bytes: &[u8], at: usize, out: &mut Scanned) {
    out.stop = Stop::WindowEnd;
    let Some(head) = bytes.get(at..at + FRAME_HEADER + 1) else { return };
    let frame = FRAME_HEADER as u64 + u64::from(u32::from_le_bytes([head[0], head[1], head[2], head[3]]));
    match head[FRAME_HEADER] {
        REC_FEED if out.records.is_empty() => out.stop = Stop::Big { frame },
        REC_FEED | REC_SEG_TRAILER => {}
        _ => out.next.offset += frame,
    }
}

// ----- asks -----------------------------------------------------------------

/// The asks of the connections: at most one each.
#[derive(Default)]
pub(crate) struct FeedAsks {
    asks: FastMap<ConnId, Ask>,
    next_id: u64,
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
    outs: Vec<Option<PartOut>>,
    left: usize,
    parked: bool,
    /// Groups that landed a feed record while the ask was reading: their
    /// parts run again before it parks.
    woken: Vec<GroupId>,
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
    #[cfg(any(test, feature = "testkit"))]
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
            Some(a) if !a.parked => return None,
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
            max_bytes: usize::try_from(max_bytes).unwrap_or(usize::MAX).min(FEED_REPLY_MAX),
            until: now.plus_ms(u64::from(wait_ms.min(FEED_WAIT_MS_MAX))),
            outs: vec![None; n],
            left: n,
            parked: false,
            woken: Vec::new(),
        };
        self.asks.insert(c.conn, ask);
        Some(Begun { replaced })
    }

    /// The parts of `conn`'s ask to start: (part, its position, its group, its
    /// share of the reply).
    pub fn parts(&self, conn: ConnId, idxs: Option<&[u32]>) -> Vec<(PartOf, FeedFrom, Option<GroupId>, usize)> {
        let Some(a) = self.asks.get(&conn) else { return Vec::new() };
        let share = (a.max_bytes / a.from.len().max(1)).max(FEED_PART_MIN).min(a.max_bytes.max(1));
        let all: Vec<u32> = match idxs {
            Some(i) => i.to_vec(),
            None => (0..a.from.len() as u32).collect(),
        };
        all.into_iter().map(|idx| (PartOf { conn, ask: a.id, idx }, a.from[idx as usize].clone(), a.targets[idx as usize], share)).collect()
    }

    /// A part's answer. Returns the ask's answer once every part is in and
    /// the ask is not to wait (something new, a redirect, a rewind, its
    /// wait over); else the parts of groups that landed a record while it
    /// read run again (`Next::Again`), or it parks.
    pub fn part_done(&mut self, done: PartDone, now: Mono) -> Next {
        let Some(a) = self.asks.get_mut(&done.of.conn).filter(|a| a.id == done.of.ask && !a.parked) else { return Next::Wait };
        let Some(slot) = a.outs.get_mut(done.of.idx as usize).filter(|o| o.is_none()) else { return Next::Wait };
        *slot = Some(done.out);
        a.left -= 1;
        if a.left > 0 {
            return Next::Wait;
        }
        if a.news() || now >= a.until {
            return match self.asks.remove(&done.of.conn) {
                Some(a) => Next::Answer(a.c, a.reply()),
                None => Next::Wait,
            };
        }
        if !a.woken.is_empty() {
            let mut again: Vec<u32> = a.woken.drain(..).filter_map(|g| a.by_target.get(&g)).flatten().copied().collect();
            again.sort_unstable();
            again.dedup();
            for &i in &again {
                a.outs[i as usize] = None;
            }
            a.left = again.len();
            return Next::Again(done.of.conn, again);
        }
        // Nothing new: wait at the same positions.
        a.parked = true;
        Next::Wait
    }

    /// `group` wrote a feed record: the parked asks' parts it answers, to
    /// start again. O(parked asks).
    pub fn landed(&mut self, group: GroupId) -> Vec<(ConnId, Vec<u32>)> {
        let mut again = Vec::new();
        for (conn, a) in self.asks.iter_mut() {
            let Some(idxs) = a.by_target.get(&group) else { continue };
            if !a.parked {
                // Reading: its parts of the group may have read before the
                // record landed.
                if !a.woken.contains(&group) {
                    a.woken.push(group);
                }
                continue;
            }
            for &i in idxs {
                a.outs[i as usize] = None;
            }
            a.left = idxs.len();
            a.parked = false;
            again.push((*conn, idxs.clone()));
        }
        // Token order of connections, so the outputs do not depend on hash order.
        again.sort_unstable_by_key(|(c, _)| *c);
        again
    }

    /// Asks whose wait is over (parked) or that are stuck (still reading
    /// `FEED_STUCK_MS` after it), with their answers.
    pub fn expire(&mut self, now: Mono) -> Vec<(ClientRef, FeedReply)> {
        let mut over: Vec<ConnId> = self.asks.iter().filter(|(_, a)| if a.parked { now >= a.until } else { now >= a.until.plus_ms(FEED_STUCK_MS) }).map(|(c, _)| *c).collect();
        over.sort_unstable();
        over.into_iter()
            .filter_map(|c| self.asks.remove(&c))
            .map(|a| {
                let c = a.c;
                (c, if a.parked { a.reply() } else { FeedReply::Retry })
            })
            .collect()
    }

    /// The connection closed: its ask goes unanswered.
    pub fn closed(&mut self, conn: ConnId) {
        self.asks.remove(&conn);
    }
}

impl Ask {
    /// True if an answer is worth sending before the wait ends.
    fn news(&self) -> bool {
        self.outs.iter().zip(&self.from).any(|(o, f)| match o {
            Some(PartOut::Chunk(c)) => !c.records.is_empty() || !c.at_end || c.next != f.pos,
            Some(PartOut::NotLeader(_) | PartOut::Rewound(_) | PartOut::Busy | PartOut::TooLarge) => true,
            None => false,
        })
    }

    /// The answer from the parts, cut to `max_bytes` (each part's
    /// envelope counted): a chunk past the budget keeps its first records
    /// and goes on after the last kept one. The first record is always
    /// sent, if it fits a frame.
    fn reply(self) -> FeedReply {
        let (mut chunks, mut not_leader, mut rewound) = (Vec::new(), Vec::new(), Vec::new());
        // Every part's envelope first: records fill what is left.
        let mut used = PART_OVERHEAD * self.outs.len();
        let mut sent = false;
        for (out, from) in self.outs.into_iter().zip(self.from) {
            let group = from.pos.group;
            match out {
                // A parked ask's part answered by nothing yet: unchanged.
                None => chunks.push(FeedChunk { group, records: Vec::new(), next: from.pos, at_end: true }),
                Some(PartOut::Busy) => return FeedReply::Retry,
                Some(PartOut::TooLarge) => return FeedReply::TooLarge,
                Some(PartOut::NotLeader(hint)) => not_leader.push((group, hint)),
                Some(PartOut::Rewound(to)) => rewound.push(FeedRewound { group, to }),
                Some(PartOut::Chunk(mut c)) => {
                    let mut keep = 0;
                    for r in &c.records {
                        let size = record_size(r);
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
                        c.records.truncate(keep);
                        c.next = c.records.last().map_or(from.pos, |r| r.after);
                        c.at_end = false;
                    }
                    chunks.push(c);
                }
            }
        }
        FeedReply::Feed { chunks, not_leader, rewound }
    }
}

/// Reply bytes one record counts for (as `scan` counts them).
pub(crate) fn record_size(r: &FeedRecord) -> usize {
    RECORD_OVERHEAD + r.items.iter().map(|i| item_size(i.bytes.len(), i.attached.iter().map(Vec::len))).sum::<usize>()
}

/// Reply bytes one entry counts for: `bytes` of its own and attachments
/// of `attached` lengths.
fn item_size(bytes: usize, attached: impl Iterator<Item = usize>) -> usize {
    ITEM_OVERHEAD + bytes + attached.map(|len| ATTACH_OVERHEAD + len).sum::<usize>()
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::feed::FeedItem;
    use plinth_state::codec::put_record;
    use plinth_state::segment::{trailer_record, SegmentEnd};

    const G: GroupId = GroupId(4);

    fn pos(offset: u64) -> FeedPos {
        FeedPos { group: G, seg: LogIndex(10), offset, last: FeedMark::default() }
    }

    /// One entry of a test feed record: its attachments and its bytes.
    type Entry<'a> = (&'a [(u64, u32)], &'a [u8]);

    /// A feed record's payload.
    fn feed_payload(index: u64, term: u64, closing: bool, entries: &[Entry<'_>]) -> Vec<u8> {
        let mut p = vec![REC_FEED, u8::from(closing)];
        p.extend_from_slice(&index.to_le_bytes());
        p.extend_from_slice(&term.to_le_bytes());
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
    }

    impl Seg {
        fn new(base: u64) -> Self {
            Self { base, bytes: Vec::new() }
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
            (at, (self.at() - at) as u32)
        }
        fn feed(&mut self, index: u64, term: u64, closing: bool, entries: &[Entry<'_>]) -> u64 {
            put_record(&mut self.bytes, &feed_payload(index, term, closing, entries));
            self.at()
        }
        fn trailer(&mut self) -> u64 {
            let at = self.at();
            self.bytes.extend_from_slice(&trailer_record(&SegmentEnd { len: at, records: 1, crc: 0 }));
            at
        }
    }

    #[test]
    fn a_scan_returns_feed_records_with_their_attachments_and_skips_the_rest() {
        let mut s = Seg::new(100);
        let a = s.unit(b"first");
        let b = s.unit(b"second");
        let end1 = s.feed(5, 2, false, &[(&[a, b], b"one"), (&[], b"two")]);
        s.unit(b"not attached");
        let end2 = s.feed(7, 2, true, &[(&[b], b"three")]);
        let out = scan(&s.bytes, pos(100), None, usize::MAX, &|_| true);
        assert_eq!(out.stop, Stop::WindowEnd);
        assert!(out.outside.is_empty());
        let frame = |r: (u64, u32)| s.bytes[(r.0 - 100) as usize..(r.0 - 100) as usize + r.1 as usize].to_vec();
        let mark1 = FeedMark { index: LogIndex(5), term: 2 };
        let mark2 = FeedMark { index: LogIndex(7), term: 2 };
        assert_eq!(
            out.records,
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
        assert_eq!(out.next, out.records[1].after);
        // Records after the scanned bytes only: nothing, and the reader stays.
        let none = scan(&[], pos(end2), None, usize::MAX, &|_| true);
        assert_eq!((none.records.len(), none.next, none.stop), (0, pos(end2), Stop::WindowEnd));
        // Engine records after the last feed record move the reader past them.
        let mut t = Seg::new(100);
        t.unit(b"x");
        let out = scan(&t.bytes, pos(100), None, usize::MAX, &|_| true);
        assert_eq!((out.records.len(), out.next.offset), (0, t.at()));
    }

    #[test]
    fn a_kept_step_answers_every_position_in_it_as_a_scan_of_its_segment_would() {
        // A step from offset 100: units, a record, a unit, a record.
        let mut s = Seg::new(100);
        let a = s.unit(b"first");
        let b = s.unit(b"second");
        let c = s.unit(b"third");
        let r1 = s.at();
        let end1 = s.feed(5, 2, false, &[(&[a, (b.0 + 2, 3)], b"one"), (&[], b"two")]);
        let d = s.unit(b"not attached by the first");
        let r2 = s.at();
        let end2 = s.feed(5, 2, true, &[(&[c, d, a], b"three")]);
        let records = vec![(r1, (end1 - r1) as u32), (r2, (end2 - r2) as u32)];
        let mut ranges = vec![records[0], records[1], a, (b.0 + 2, 3), c, d, a];
        let tail = FeedTail::copy(LogIndex(10), 100, &s.bytes, 100, records.clone(), &mut ranges).expect("kept");
        let all = |_: FeedMark| true;
        let first_only = |m: FeedMark| m.index == LogIndex(5) && m.term == 2;
        let not_the_second = |_: FeedMark| false;
        // Where a reader may stand: the step's start, past units (a cut
        // window moved it), between the records.
        for at in [100, a.0 + u64::from(a.1), c.0, r1, end1, d.0] {
            for budget in [usize::MAX, 1] {
                for held in [&all as &dyn Fn(FeedMark) -> bool, &first_only, &not_the_second] {
                    // The scan of the rest of the segment, its attachments
                    // before the window filled as the leader fills them.
                    let mut read = scan(&s.bytes[(at - 100) as usize..], pos(at), None, budget, held);
                    for o in std::mem::take(&mut read.outside) {
                        read.records[o.record].items[o.item].attached[o.attach] = s.bytes[(o.offset - 100) as usize..][..o.len as usize].to_vec();
                    }
                    assert_eq!(scan_tail(&tail, pos(at), budget, held), Some(read), "at {at} budget {budget}");
                }
            }
        }
        // Not answered: past its end, before its start, inside a frame,
        // another segment.
        for at in [end2, 99, r1 + 1, r2 + 3] {
            assert_eq!(scan_tail(&tail, pos(at), usize::MAX, &all), None, "at {at}");
        }
        assert_eq!(scan_tail(&tail, FeedPos { seg: LogIndex(11), ..pos(100) }, usize::MAX, &all), None);
        // A step kept without an attachment's bytes: read from the segment.
        let short = FeedTail::copy(LogIndex(10), 100, &s.bytes, 100, records.clone(), &mut [records[0], records[1], a, (b.0 + 2, 3), c]).expect("kept");
        assert!(scan_tail(&short, pos(100), 1, &all).is_some(), "the first record has its attachments");
        assert_eq!(scan_tail(&short, pos(end1), usize::MAX, &all), None);
    }

    #[test]
    fn a_scan_stops_at_the_budget_but_always_returns_one_record() {
        let mut s = Seg::new(0);
        let end1 = s.feed(5, 2, false, &[(&[], &[7; 100])]);
        s.feed(6, 2, false, &[(&[], &[7; 100])]);
        let out = scan(&s.bytes, pos(0), None, 1, &|_| true);
        assert_eq!((out.records.len(), out.stop, out.next.offset), (1, Stop::Budget, end1));
        let both = scan(&s.bytes, pos(0), None, 2 * (RECORD_OVERHEAD + ITEM_OVERHEAD + 100), &|_| true);
        assert_eq!((both.records.len(), both.stop), (2, Stop::WindowEnd));
    }

    #[test]
    fn a_scan_stops_at_the_trailer_and_past_a_restore_point() {
        let mut s = Seg::new(0);
        let end1 = s.feed(5, 2, false, &[(&[], b"a")]);
        let trailer = s.trailer();
        let out = scan(&s.bytes, pos(0), None, usize::MAX, &|_| true);
        assert_eq!((out.records.len(), out.stop, out.next.offset), (1, Stop::Trailer, end1));
        assert_eq!(end1, trailer, "the reader stays before the trailer");
        let mut r = Seg::new(0);
        let end1 = r.feed(5, 2, false, &[(&[], b"a")]);
        r.feed(6, 2, false, &[(&[], b"b")]);
        let out = scan(&r.bytes, pos(0), Some(LogIndex(5)), usize::MAX, &|_| true);
        assert_eq!((out.records.len(), out.stop, out.next.offset), (1, Stop::Restore, end1));
        assert_eq!(scan(&r.bytes, pos(0), Some(LogIndex(6)), usize::MAX, &|_| true).stop, Stop::WindowEnd, "at the restore point: kept");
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
        let out = scan(&s.bytes, pos(0), None, usize::MAX, &held);
        assert_eq!((out.records.len(), out.stop, out.next.offset), (1, Stop::Stale, end1));
        let first = scan(&s.bytes, pos(0), None, usize::MAX, &|_| false);
        assert_eq!((first.records.len(), first.stop, first.next), (0, Stop::Stale, pos(0)), "the first: nothing, the reader stays");
    }

    #[test]
    fn a_cut_frame_is_passed_waited_for_or_read_whole() {
        let mut s = Seg::new(0);
        let u = s.unit(&[1; 50]);
        let cut = &s.bytes[..20];
        let out = scan(cut, pos(0), None, usize::MAX, &|_| true);
        assert_eq!((out.stop, out.next.offset), (Stop::WindowEnd, u.0 + u64::from(u.1)), "an engine record is passed by its header");
        let mut f = Seg::new(0);
        let end = f.feed(5, 2, false, &[(&[], &[1; 50])]);
        let out = scan(&f.bytes[..20], pos(0), None, usize::MAX, &|_| true);
        assert_eq!((out.stop, out.next.offset), (Stop::Big { frame: end }, 0), "the first feed record cut: read it whole");
        let mut two = Seg::new(0);
        let end1 = two.feed(5, 2, false, &[(&[], b"a")]);
        two.feed(6, 2, false, &[(&[], &[1; 50])]);
        let out = scan(&two.bytes[..end1 as usize + 20], pos(0), None, usize::MAX, &|_| true);
        assert_eq!((out.records.len(), out.stop, out.next.offset), (1, Stop::WindowEnd, end1), "a later one waits");
        // Fewer bytes than a frame header: nothing to tell.
        let out = scan(&two.bytes[end1 as usize..end1 as usize + 4], pos(end1), None, usize::MAX, &|_| true);
        assert_eq!((out.stop, out.next.offset), (Stop::WindowEnd, end1));
    }

    #[test]
    fn a_damaged_frame_or_record_stops_the_scan() {
        let mut s = Seg::new(0);
        s.feed(5, 2, false, &[(&[], b"a")]);
        let mut bad = s.bytes.clone();
        let last = bad.len() - 1;
        bad[last] ^= 1;
        assert_eq!(scan(&bad, pos(0), None, usize::MAX, &|_| true).stop, Stop::Damaged, "crc");
        // A feed record naming bytes after itself.
        let mut t = Seg::new(0);
        t.feed(5, 2, false, &[(&[(0, 1_000)], b"a")]);
        assert_eq!(scan(&t.bytes, pos(0), None, usize::MAX, &|_| true).stop, Stop::Damaged);
    }

    #[test]
    fn attachments_before_the_scanned_bytes_are_listed_to_read() {
        let mut s = Seg::new(0);
        let a = s.unit(b"earlier step");
        let from = s.at();
        let b = s.unit(b"this step");
        s.feed(5, 2, false, &[(&[a, b], b"x")]);
        let out = scan(&s.bytes[from as usize..], pos(from), None, usize::MAX, &|_| true);
        assert_eq!(out.outside, vec![Outside { record: 0, item: 0, attach: 0, offset: a.0, len: a.1 }]);
        assert!(out.records[0].items[0].attached[0].is_empty());
        assert!(!out.records[0].items[0].attached[1].is_empty());
    }

    // ----- asks -----

    const C: ConnId = ConnId(9);

    fn from(g: u32) -> FeedFrom {
        FeedFrom { pos: FeedPos::start(GroupId(g)), checkpoints: Vec::new() }
    }

    fn c(id: u64) -> ClientRef {
        ClientRef { conn: C, id }
    }

    fn record(index: u64, bytes: usize) -> FeedRecord {
        let mark = FeedMark { index: LogIndex(index), term: 1 };
        FeedRecord { mark, closing: false, after: FeedPos { group: GroupId(1), seg: LogIndex(1), offset: index * 100, last: mark }, items: vec![FeedItem { bytes: vec![0; bytes], attached: vec![] }] }
    }

    fn chunk(g: u32, records: Vec<FeedRecord>) -> PartOut {
        let start = FeedPos::start(GroupId(g));
        let next = records.last().map_or(start, |r| r.after);
        PartOut::Chunk(FeedChunk { group: GroupId(g), at_end: records.is_empty(), records, next })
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
        assert_eq!(answer(a.part_done(done(ask, 0, waits(FeedPos::start(GroupId(1)))), Mono(0))), None);
        assert_eq!(a.landed(GroupId(1)), vec![], "still reading: noted, not run yet");
        assert_eq!(a.landed(GroupId(1)), vec![]);
        assert_eq!(a.part_done(done(ask, 1, waits(FeedPos::start(GroupId(2)))), Mono(0)), Next::Again(C, vec![0]));
        assert_eq!(answer(a.part_done(done(ask, 0, waits(FeedPos::start(GroupId(1)))), Mono(0))), None, "nothing after all: parked");
        assert_eq!(a.landed(GroupId(2)), vec![(C, vec![1])], "parked now");
        // A record too large for a frame ends the ask.
        let (_, reply) = answer(a.part_done(done(ask, 1, PartOut::TooLarge), Mono(0))).unwrap();
        assert_eq!(reply, FeedReply::TooLarge);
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
        a.begin(c(1), &[from(1)], vec![Some(GroupId(1))], 0, 1 << 22, Mono(0)).unwrap();
        assert_eq!(a.parts(C, None)[0].3, 1 << 22);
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

    #[test]
    fn a_full_reply_of_many_groups_and_tiny_items_fits_its_frame() {
        use plinth_core::limits::SUBSCRIBE_GROUPS_MAX;
        // Items of one 1-byte attachment: their encoding is mostly overhead.
        let tiny = FeedItem { bytes: vec![], attached: vec![vec![1]] };
        let rec = |i: u64| FeedRecord { items: vec![tiny.clone(); 1_000], ..record(i, 0) };
        let records: Vec<FeedRecord> = (1..=(FEED_REPLY_MAX / record_size(&rec(1)) + 2) as u64).map(rec).collect();
        let groups = SUBSCRIBE_GROUPS_MAX as u32;
        let many: Vec<FeedFrom> = (1..=groups).map(from).collect();
        let mut a = FeedAsks::default();
        a.begin(c(1), &many, many.iter().map(|f| Some(f.pos.group)).collect(), 0, FEED_REPLY_MAX as u32, Mono(0)).unwrap();
        let ask = a.parts(C, None)[0].0.ask;
        let mut reply = answer(a.part_done(done(ask, 0, chunk(1, records)), Mono(0)));
        for g in 2..=groups {
            reply = reply.or(answer(a.part_done(done(ask, g - 1, waits(FeedPos::start(GroupId(g)))), Mono(0))));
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
            let out = scan(window, pos, None, FEED_REPLY_MAX, &|_| true);
            a.closed(C);
            a.begin(c(1), &[from(1)], vec![Some(G)], 0, FEED_REPLY_MAX as u32, Mono(0)).unwrap();
            let ask = a.parts(C, None)[0].0.ask;
            let part = PartOut::Chunk(FeedChunk { group: G, records: out.records, next: out.next, at_end: out.stop == Stop::WindowEnd });
            let (_, reply) = answer(a.part_done(done(ask, 0, part), Mono(0))).unwrap();
            let FeedReply::Feed { chunks, .. } = reply else { panic!("{reply:?}") };
            let chunk = &chunks[0];
            for r in &chunk.records {
                assert!(record_size(r) <= plinth_core::limits::FEED_RECORD_MAX + RECORD_OVERHEAD, "{}", record_size(r));
                read += r.items.len();
                closing.push(r.closing);
                records += 1;
            }
            if out.stop == Stop::Trailer || chunk.records.is_empty() {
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
