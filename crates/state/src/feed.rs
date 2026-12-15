//! Feed records: what an engine tells readers outside the group about one
//! segment-write step (a `Slice`, a `Freeze`, the closing slice before a
//! snapshot).
//!
//! During a step the engine calls `SegmentWriter::feed` any number of
//! times, after the records it wants to point at. Each call is one *entry*:
//! opaque engine bytes and a list of *attachments*, byte ranges of records
//! already in the segment. The entries of a step go into framed records,
//! each costing a reply at most `FEED_RECORD_MAX` bytes (its frame and the
//! bytes it attaches): an entry that would take the gathered ones past it
//! first writes them as a record, and the step's end writes the rest.
//!
//! ```text
//! [u8 REC_FEED][u8 flags][u64 index][u64 term][u32 entries]
//!   per entry: [u32 attachments][(u64 offset, u32 len)...][u32 n][n engine bytes]
//! ```
//!
//! `index` and `term` are those of the log entry whose apply wrote the
//! step, so every record of a step carries the same pair. `FEED_CLOSING`
//! marks the last record of a step that closed the segment: readers keep
//! the position after it as a checkpoint. A step without entries writes no
//! record.
//!
//! The record is part of the step's append, so it is durable exactly when
//! the step's other records are, and a replay writes it byte for byte.

use plinth_core::feed::{FeedFrom, FeedPos};
use plinth_core::limits::FEED_RECORD_MAX;
use plinth_core::{GroupId, LogIndex};
use plinth_wire::DecodeError;

use crate::codec::{one_record, put_len, put_u32, put_u64, put_u8, Dec, FRAME_HEADER};

/// Tag of a feed record in a warm segment.
pub const REC_FEED: u8 = 24;
/// Flag bit: the step closed its segment (a checkpoint for readers).
pub const FEED_CLOSING: u8 = 1;
/// Bytes of the record's fixed part: tag, flags, index, term, entry count.
pub const FEED_HEAD_BYTES: usize = 1 + 1 + 8 + 8 + 4;
/// Bytes of one attachment: offset and length.
const ATTACH_BYTES: usize = 8 + 4;
/// Smallest entry: its attachment count and its byte count.
const ENTRY_MIN_BYTES: usize = 4 + 4;

/// A `feed` call the writer refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FeedError {
    /// An attachment is empty, or does not end inside the segment as it
    /// stands (it must name bytes written before the feed record).
    OutOfSegment {
        /// The attachment's file offset.
        offset: u64,
        /// Its length.
        len: u32,
    },
    /// The entry alone, with the bytes it attaches, costs a reply more
    /// than `FEED_RECORD_MAX` (`cost`, the frame of a record holding only
    /// it included): no reader could be sent it.
    TooLarge {
        /// What it would cost.
        cost: usize,
    },
}

/// The entries of one step not yet written as a record. The buffer is
/// lent by the group's shell to each step's writer, so a step allocates
/// nothing once the buffer has grown to its working size.
#[derive(Debug)]
pub struct FeedBuf {
    /// The encoded entries.
    pub(crate) bytes: Vec<u8>,
    /// Entries in `bytes`.
    pub(crate) entries: u32,
    /// What the record holding them would cost a reply (`entry_cost`).
    cost: usize,
    /// False: the group's feed is off and `feed` calls are dropped.
    pub(crate) on: bool,
}

/// What a record costs a reply besides its entries: its frame header and
/// fixed part.
const RECORD_COST: usize = FRAME_HEADER + FEED_HEAD_BYTES;

/// What one entry costs a reply: its encoded size in the record and every
/// byte it attaches. Counted the same way as the reader's reply budget
/// counts it, or more.
fn entry_cost(attach: &[(u64, u32)], bytes: &[u8]) -> usize {
    let attached: usize = attach.iter().map(|&(_, len)| len as usize).sum();
    ENTRY_MIN_BYTES + ATTACH_BYTES * attach.len() + bytes.len() + attached
}

impl Default for FeedBuf {
    fn default() -> Self {
        Self::new(false)
    }
}

impl FeedBuf {
    /// An empty buffer, on or off.
    pub(crate) fn new(on: bool) -> Self {
        Self { bytes: Vec::new(), entries: 0, cost: RECORD_COST, on }
    }

    /// Check one entry against the segment's length as it stands (`end`:
    /// every attachment must lie before it) and the record cap; returns
    /// its cost.
    pub(crate) fn check(end: u64, attach: &[(u64, u32)], bytes: &[u8]) -> Result<usize, FeedError> {
        if let Some(&(offset, len)) = attach.iter().find(|&&(offset, len)| !fits(offset, len, end)) {
            return Err(FeedError::OutOfSegment { offset, len });
        }
        let cost = entry_cost(attach, bytes);
        if RECORD_COST + cost > FEED_RECORD_MAX {
            return Err(FeedError::TooLarge { cost: RECORD_COST + cost });
        }
        Ok(cost)
    }

    /// True if an entry of `cost` (`check`) joins the gathered ones
    /// without taking their record past the cap.
    pub(crate) fn room_for(&self, cost: usize) -> bool {
        self.cost + cost <= FEED_RECORD_MAX
    }

    /// Append one entry `check` passed.
    pub(crate) fn push(&mut self, cost: usize, attach: &[(u64, u32)], bytes: &[u8]) {
        let out = &mut self.bytes;
        put_u32(out, count(attach.len()));
        for &(offset, len) in attach {
            put_u64(out, offset);
            put_u32(out, len);
        }
        put_u32(out, count(bytes.len()));
        out.extend_from_slice(bytes);
        self.entries = self.entries.saturating_add(1);
        self.cost += cost;
    }

    /// Write the gathered entries' record payload into `out` (tag first)
    /// and empty the buffer, keeping its capacity.
    pub(crate) fn drain_into(&mut self, out: &mut Vec<u8>, index: LogIndex, term: u64, closing: bool) {
        put_u8(out, REC_FEED);
        put_u8(out, if closing { FEED_CLOSING } else { 0 });
        put_u64(out, index.0);
        put_u64(out, term);
        put_u32(out, self.entries);
        out.extend_from_slice(&self.bytes);
        self.clear();
    }

    /// True if an entry waits.
    pub(crate) fn has_entries(&self) -> bool {
        self.entries > 0
    }

    /// Room a step's feed record may need in its segment: as much as the
    /// largest step's entries so far (the buffer keeps its capacity), and
    /// none while the feed is off.
    pub(crate) fn room_hint(&self) -> usize {
        if self.on && self.bytes.capacity() > 0 {
            FRAME_HEADER + FEED_HEAD_BYTES + self.bytes.capacity()
        } else {
            0
        }
    }

    /// Bytes the gathered entries' record payload would take.
    pub(crate) fn payload_len(&self) -> usize {
        FEED_HEAD_BYTES + self.bytes.len()
    }

    /// Forget the entries, keeping the capacity.
    pub(crate) fn clear(&mut self) {
        self.bytes.clear();
        self.entries = 0;
        self.cost = RECORD_COST;
    }
}

/// Most bytes a step's feed records and their attachments may take to be
/// kept in RAM (`FeedTail`): a larger step's readers read it from the disk.
pub const FEED_TAIL_MAX: usize = 4 * FEED_RECORD_MAX;

/// One step's feed records and the bytes they attach, copied out of the
/// step's buffer as it was written, so a leader answers the readers at its
/// group's end from RAM, without reading the step back from its segment.
/// Only a leader with a reader waiting asks for it (`State::keep_feed_tails`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FeedTail {
    /// The segment the step wrote to.
    pub seg: LogIndex,
    /// The earliest reader position it answers: the end of the segment's
    /// last feed record before the step (no feed record lies between it and
    /// the step's first), or the step's start.
    pub from: u64,
    /// The feed records' frames: file offset and length, in file order.
    records: Vec<(u64, u32)>,
    /// The file ranges copied (the frames and every attachment), merged
    /// where they touch or overlap, in file order: offset, length, and
    /// where they start in `bytes`.
    spans: Vec<(u64, u32, usize)>,
    bytes: Vec<u8>,
}

impl FeedTail {
    /// The tail of a step: `step` holds the segment's bytes from file
    /// offset `base`; `records` are its feed records' frames and `ranges`
    /// every range to copy (frames and attachments). `None` if a range
    /// lies outside the step's bytes, or if they take more than
    /// `FEED_TAIL_MAX` bytes.
    pub fn copy(seg: LogIndex, from: u64, step: &[u8], base: u64, records: Vec<(u64, u32)>, ranges: &mut [(u64, u32)]) -> Option<Self> {
        ranges.sort_unstable();
        let mut merged: Vec<(u64, u64)> = Vec::new();
        for &(offset, len) in ranges.iter() {
            let end = offset + u64::from(len);
            match merged.last_mut() {
                Some(last) if offset <= last.1 => last.1 = last.1.max(end),
                _ => merged.push((offset, end)),
            }
        }
        let total: u64 = merged.iter().map(|(start, end)| end - start).sum();
        if total > FEED_TAIL_MAX as u64 {
            return None;
        }
        // From the buffer pool, and back to it when the tail goes: a busy
        // group's steps reuse one buffer instead of faulting in a new one.
        let mut bytes = plinth_core::buf::take(total as usize);
        let mut spans = Vec::with_capacity(merged.len());
        for (start, end) in merged {
            let from_step = usize::try_from(start.checked_sub(base)?).ok()?;
            let copied = step.get(from_step..from_step + (end - start) as usize)?;
            spans.push((start, (end - start) as u32, bytes.len()));
            bytes.extend_from_slice(copied);
        }
        Some(Self { seg, from, records, spans, bytes })
    }

    /// The feed records' frames, with their file offsets, in file order.
    pub fn records(&self) -> impl Iterator<Item = (u64, &[u8])> + '_ {
        self.records.iter().filter_map(|&(offset, len)| Some((offset, self.bytes_at(offset, len)?)))
    }

    /// The file offset after the last feed record.
    pub fn end(&self) -> u64 {
        self.records.last().map_or(self.from, |&(offset, len)| offset + u64::from(len))
    }

    /// The copied bytes of file range `offset`, `len`, if they were copied.
    pub fn bytes_at(&self, offset: u64, len: u32) -> Option<&[u8]> {
        // The last span starting at or before `offset`.
        let i = self.spans.partition_point(|s| s.0 <= offset).checked_sub(1)?;
        let (start, span, at) = self.spans[i];
        let from = at + (offset - start) as usize;
        let end = (offset - start).checked_add(u64::from(len))?;
        (end <= u64::from(span)).then(|| &self.bytes[from..from + len as usize])
    }

    /// Bytes held, for the RAM report.
    pub fn ram_bytes(&self) -> usize {
        self.bytes.capacity() + self.spans.capacity() * 24 + self.records.capacity() * 16
    }
}

impl Drop for FeedTail {
    fn drop(&mut self) {
        plinth_core::buf::recycle(std::mem::take(&mut self.bytes));
    }
}

/// True if `len` bytes at `offset` are not empty and end at or before `end`.
fn fits(offset: u64, len: u32, end: u64) -> bool {
    len > 0 && offset.checked_add(u64::from(len)).is_some_and(|stop| stop <= end)
}

fn count(n: usize) -> u32 {
    u32::try_from(n).unwrap_or(u32::MAX)
}

/// The fixed part of a feed record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FeedHead {
    /// Log index of the entry whose apply wrote the step.
    pub index: LogIndex,
    /// Its raft term.
    pub term: u64,
    /// The step closed its segment.
    pub closing: bool,
}

/// One entry of a feed record, borrowed from the record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedEntry<'a> {
    /// Byte ranges (file offset, length) of earlier records of the segment.
    pub attach: Vec<(u64, u32)>,
    /// The engine's bytes.
    pub bytes: &'a [u8],
}

/// A decoded feed record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedFrame<'a> {
    /// Its fixed part.
    pub head: FeedHead,
    /// Its entries, in the order the engine wrote them.
    pub entries: Vec<FeedEntry<'a>>,
}

/// Decode a feed record's payload (tag first). `at` is the record frame's
/// file offset: every attachment must end at or before it.
pub fn decode_feed(payload: &[u8], at: u64) -> Result<FeedFrame<'_>, DecodeError> {
    let mut d = Dec::new(payload);
    if d.u8()? != REC_FEED {
        return Err(DecodeError::Invalid("not a feed record"));
    }
    let flags = d.u8()?;
    if flags & !FEED_CLOSING != 0 {
        return Err(DecodeError::Invalid("feed record flags"));
    }
    let head = FeedHead { index: LogIndex(d.u64()?), term: d.u64()?, closing: flags & FEED_CLOSING != 0 };
    let n = d.len("feed entries", ENTRY_MIN_BYTES)?;
    let mut entries = Vec::with_capacity(n);
    for _ in 0..n {
        let k = d.len("feed attachments", ATTACH_BYTES)?;
        let mut attach = Vec::with_capacity(k);
        for _ in 0..k {
            let (offset, len) = (d.u64()?, d.u32()?);
            if !fits(offset, len, at) {
                return Err(DecodeError::Invalid("feed attachment out of its segment"));
            }
            attach.push((offset, len));
        }
        let bytes = d.slice("feed entry")?;
        entries.push(FeedEntry { attach, bytes });
    }
    d.finish()?;
    Ok(FeedFrame { head, entries })
}

/// The fixed part of a feed record's payload, without the entries.
pub fn feed_head(payload: &[u8]) -> Result<FeedHead, DecodeError> {
    let head = payload.get(..FEED_HEAD_BYTES).ok_or(DecodeError::Truncated)?;
    let mut d = Dec::new(head);
    if d.u8()? != REC_FEED {
        return Err(DecodeError::Invalid("not a feed record"));
    }
    let flags = d.u8()?;
    if flags & !FEED_CLOSING != 0 {
        return Err(DecodeError::Invalid("feed record flags"));
    }
    Ok(FeedHead { index: LogIndex(d.u64()?), term: d.u64()?, closing: flags & FEED_CLOSING != 0 })
}

/// One framed record found by `next_frame`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frame<'a> {
    /// The frame's offset in the bytes given.
    pub at: usize,
    /// The whole frame (header included).
    pub frame: &'a [u8],
    /// Its payload, checked against the frame's CRC.
    pub payload: &'a [u8],
}

/// The framed record at `at` in `bytes`: `None` if the bytes end before
/// the frame does (a reader holding a prefix of the segment waits for
/// more), an error if the frame is damaged.
pub fn next_frame(bytes: &[u8], at: usize) -> Option<Result<Frame<'_>, DecodeError>> {
    let head = bytes.get(at..at.checked_add(FRAME_HEADER)?)?;
    let len = u32::from_le_bytes([head[0], head[1], head[2], head[3]]) as usize;
    let end = at.checked_add(FRAME_HEADER)?.checked_add(len)?;
    let frame = bytes.get(at..end)?;
    Some(one_record(frame).map(|payload| Frame { at, frame, payload }))
}

/// What a group knows of its own history, to tell a reader's position
/// still in it from one a lost write left behind (`check`). Group state:
/// replicated and carried by snapshots.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FeedHistory {
    /// The raft term of each run of applied batches: (first index, term),
    /// in index order. Grows by one entry per new term.
    terms: Vec<(LogIndex, u64)>,
    /// The groups this one was restored from, oldest first, each with the
    /// snapshot index it was restored at.
    from: Vec<(GroupId, LogIndex)>,
}

/// Whether a reader's position is still in the group's history.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FeedCheck {
    /// It is: read on from it.
    Holds,
    /// Its last record is past the applied end: the node asks its log.
    Ahead,
    /// It is not: the records after some point were lost.
    Lost,
    /// It names a group this group's history does not hold.
    Foreign,
}

impl FeedHistory {
    /// A batch at `index` under `term` applied. O(1).
    #[inline]
    pub(crate) fn note(&mut self, index: LogIndex, term: u64) {
        if self.terms.last().is_none_or(|&(_, t)| t != term) {
            self.terms.push((index, term));
        }
    }

    /// The group was restored from `group`'s snapshot at `index`.
    pub(crate) fn restored_from(&mut self, group: GroupId, index: LogIndex) {
        if !self.from.contains(&(group, index)) {
            self.from.push((group, index));
        }
    }

    /// The term the batch at `index` was applied under, if one was.
    pub fn term_at(&self, index: LogIndex) -> Option<u64> {
        let after = self.terms.partition_point(|&(first, _)| first <= index);
        after.checked_sub(1).map(|i| self.terms[i].1)
    }

    /// The groups this one was restored from, oldest first.
    pub fn restored(&self) -> &[(GroupId, LogIndex)] {
        &self.from
    }

    /// Whether `pos`, a position in group `me`'s feed (or in a group it
    /// was restored from) at applied index `applied`, is still in the
    /// history. A record's `(index, term)` decides (raft's log matching).
    pub fn check(&self, me: GroupId, applied: LogIndex, pos: &FeedPos) -> FeedCheck {
        let end = if pos.group == me {
            applied
        } else {
            match self.from.iter().find(|(g, _)| *g == pos.group) {
                Some(&(_, at)) => at,
                None => return FeedCheck::Foreign,
            }
        };
        let last = pos.last;
        if last.index == LogIndex(0) {
            return FeedCheck::Holds;
        }
        if last.index > end {
            // Past a restore point: written after the snapshot it was made from.
            return if pos.group == me { FeedCheck::Ahead } else { FeedCheck::Lost };
        }
        if self.term_at(last.index) == Some(last.term) {
            FeedCheck::Holds
        } else {
            FeedCheck::Lost
        }
    }

    /// Where a reader whose position was lost reads on: its newest
    /// checkpoint still in the history, else the history's start.
    pub fn rewind_to(&self, me: GroupId, applied: LogIndex, from: &FeedFrom) -> FeedPos {
        let held = from.checkpoints.iter().rev().find(|c| self.check(me, applied, c) == FeedCheck::Holds);
        held.copied().unwrap_or_else(|| FeedPos::start(self.from.first().map_or(me, |&(g, _)| g)))
    }

    /// Append the history (the snapshot's global record).
    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        put_len(out, self.terms.len());
        for &(first, term) in &self.terms {
            put_u64(out, first.0);
            put_u64(out, term);
        }
        put_len(out, self.from.len());
        for &(g, at) in &self.from {
            put_u32(out, g.0);
            put_u64(out, at.0);
        }
    }

    /// Read a history (`encode`). Terms and their first indexes must grow.
    pub(crate) fn decode(d: &mut Dec<'_>) -> Result<Self, DecodeError> {
        let n = d.len("feed terms", 16)?;
        let mut terms: Vec<(LogIndex, u64)> = Vec::with_capacity(n);
        for _ in 0..n {
            let t = (LogIndex(d.u64()?), d.u64()?);
            if terms.last().is_some_and(|&(first, _)| first >= t.0) {
                return Err(DecodeError::Invalid("feed terms out of order"));
            }
            terms.push(t);
        }
        let n = d.len("feed restores", 12)?;
        let mut from = Vec::with_capacity(n);
        for _ in 0..n {
            from.push((GroupId(d.u32()?), LogIndex(d.u64()?)));
        }
        Ok(Self { terms, from })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::put_record;

    /// An entry as a test writes it: attachments and bytes.
    type Entry<'a> = (&'a [(u64, u32)], &'a [u8]);

    /// Add one entry as `SegmentWriter::feed` does, without the cut.
    fn put(b: &mut FeedBuf, end: u64, attach: &[(u64, u32)], bytes: &[u8]) -> Result<(), FeedError> {
        let cost = FeedBuf::check(end, attach, bytes)?;
        b.push(cost, attach, bytes);
        Ok(())
    }

    fn buf_with(entries: &[Entry<'_>], end: u64) -> FeedBuf {
        let mut b = FeedBuf::new(true);
        for (attach, bytes) in entries {
            put(&mut b, end, attach, bytes).unwrap();
        }
        b
    }

    #[test]
    fn a_record_round_trips_with_its_entries() {
        let mut b = buf_with(&[(&[(10, 4), (20, 2)], b"one"), (&[], b""), (&[(30, 1)], b"three")], 40);
        assert!(b.has_entries());
        let mut payload = Vec::new();
        b.drain_into(&mut payload, LogIndex(7), 3, true);
        assert!(!b.has_entries() && b.bytes.is_empty(), "drained");
        let f = decode_feed(&payload, 40).unwrap();
        assert_eq!(f.head, FeedHead { index: LogIndex(7), term: 3, closing: true });
        assert_eq!(feed_head(&payload).unwrap(), f.head);
        let attach: Vec<&[(u64, u32)]> = f.entries.iter().map(|e| e.attach.as_slice()).collect();
        let bytes: Vec<&[u8]> = f.entries.iter().map(|e| e.bytes).collect();
        assert_eq!(attach, vec![&[(10, 4), (20, 2)][..], &[], &[(30, 1)]]);
        assert_eq!(bytes, vec![&b"one"[..], b"", b"three"]);
    }

    #[test]
    fn attachments_must_lie_inside_the_segment_before_the_record() {
        let mut b = FeedBuf::new(true);
        assert_eq!(put(&mut b, 40, &[(36, 4)], b"x"), Ok(()), "ends at the segment's end");
        assert_eq!(put(&mut b, 40, &[(36, 5)], b"x"), Err(FeedError::OutOfSegment { offset: 36, len: 5 }), "past the end");
        assert_eq!(put(&mut b, 40, &[(1, 0)], b"x"), Err(FeedError::OutOfSegment { offset: 1, len: 0 }), "empty");
        assert_eq!(put(&mut b, 40, &[(u64::MAX, 2)], b"x"), Err(FeedError::OutOfSegment { offset: u64::MAX, len: 2 }), "overflow");
        assert_eq!(b.entries, 1, "a refused call adds nothing");
        // A reader refuses an attachment past the record's own offset.
        let mut payload = Vec::new();
        b.drain_into(&mut payload, LogIndex(1), 1, false);
        assert!(decode_feed(&payload, 40).is_ok());
        assert_eq!(decode_feed(&payload, 39), Err(DecodeError::Invalid("feed attachment out of its segment")));
    }

    #[test]
    fn an_entry_costs_its_encoding_and_what_it_attaches_and_one_over_the_cap_is_refused() {
        let end = 1 << 40;
        assert_eq!(FeedBuf::check(end, &[(0, 100), (200, 50)], b"abc"), Ok(8 + 2 * 12 + 3 + 150));
        // The largest entry alone fills a record exactly.
        let most = FEED_RECORD_MAX - RECORD_COST - 8 - 12;
        assert_eq!(FeedBuf::check(end, &[(0, most as u32)], b""), Ok(most + 20));
        assert_eq!(FeedBuf::check(end, &[(0, most as u32 + 1)], b""), Err(FeedError::TooLarge { cost: FEED_RECORD_MAX + 1 }));
        let big = vec![0; FEED_RECORD_MAX];
        assert_eq!(FeedBuf::check(end, &[], &big), Err(FeedError::TooLarge { cost: RECORD_COST + 8 + FEED_RECORD_MAX }));
        // A range outside the segment is told first.
        assert_eq!(FeedBuf::check(10, &[(20, 1)], &big), Err(FeedError::OutOfSegment { offset: 20, len: 1 }));
    }

    #[test]
    fn a_record_has_room_while_its_cost_stays_under_the_cap() {
        let mut b = FeedBuf::default();
        assert!(!b.on, "off unless the shell turns it on");
        let half = FEED_RECORD_MAX / 2;
        assert!(b.room_for(FEED_RECORD_MAX - RECORD_COST) && !b.room_for(FEED_RECORD_MAX - RECORD_COST + 1));
        b.push(half, &[], b"x");
        assert!(b.room_for(FEED_RECORD_MAX - RECORD_COST - half));
        assert!(!b.room_for(FEED_RECORD_MAX - RECORD_COST - half + 1));
        // Drained or cleared: the whole record is free again.
        b.drain_into(&mut Vec::new(), LogIndex(1), 1, false);
        assert!(b.room_for(FEED_RECORD_MAX - RECORD_COST));
        b.push(half, &[], b"x");
        b.clear();
        assert!(b.room_for(FEED_RECORD_MAX - RECORD_COST) && !b.has_entries());
    }

    /// No room is asked for while the feed is off or never held an entry;
    /// after a step, at least that step's record.
    #[test]
    fn a_step_asks_room_for_a_record_as_large_as_the_last() {
        assert_eq!(FeedBuf::new(true).room_hint(), 0);
        let mut b = buf_with(&[(&[(1, 1)], &[7; 300])], 9);
        let mut payload = Vec::new();
        b.drain_into(&mut payload, LogIndex(2), 1, false);
        assert!(b.room_hint() >= FRAME_HEADER + payload.len(), "{} < {}", b.room_hint(), payload.len());
        b.on = false;
        assert_eq!(b.room_hint(), 0);
    }

    #[test]
    fn damaged_records_are_refused() {
        let mut payload = Vec::new();
        buf_with(&[(&[(1, 1)], b"ab")], 9).drain_into(&mut payload, LogIndex(2), 1, false);
        for cut in 0..payload.len() {
            assert!(decode_feed(&payload[..cut], 9).is_err(), "cut at {cut}");
        }
        assert!(feed_head(&payload[..FEED_HEAD_BYTES - 1]).is_err());
        let mut longer = payload.clone();
        longer.push(0);
        assert_eq!(decode_feed(&longer, 9), Err(DecodeError::Trailing));
        let mut tag = payload.clone();
        tag[0] = 23;
        assert!(decode_feed(&tag, 9).is_err() && feed_head(&tag).is_err());
        let mut flags = payload.clone();
        flags[1] = 2;
        assert!(decode_feed(&flags, 9).is_err() && feed_head(&flags).is_err());
        // A huge count claims more than the bytes hold.
        let mut many = payload;
        many[18..22].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(decode_feed(&many, 9).is_err());
    }

    #[test]
    fn frames_are_found_one_after_another_and_a_short_tail_waits() {
        let mut bytes = Vec::new();
        put_record(&mut bytes, b"first");
        let second = bytes.len();
        put_record(&mut bytes, b"second");
        let f = next_frame(&bytes, 0).unwrap().unwrap();
        assert_eq!((f.at, f.payload), (0, &b"first"[..]));
        let g = next_frame(&bytes, second).unwrap().unwrap();
        assert_eq!(g.payload, b"second");
        assert_eq!(next_frame(&bytes, bytes.len()), None, "the end");
        assert_eq!(next_frame(&bytes[..bytes.len() - 1], second), None, "a frame not written whole");
        assert_eq!(next_frame(&bytes[..second + 3], second), None, "a header not written whole");
        let mut bad = bytes.clone();
        bad[second + FRAME_HEADER] ^= 1;
        assert!(matches!(next_frame(&bad, second), Some(Err(_))), "a checksum that does not match");
    }

    #[test]
    fn random_bytes_never_panic() {
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        for n in 0..2000 {
            let data: Vec<u8> = (0..n % 97)
                .map(|_| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    x as u8
                })
                .collect();
            crate::fuzz::both(&data, crate::fuzz::feed_frames);
        }
    }

    use plinth_core::feed::FeedMark;

    fn at(group: u32, index: u64, term: u64) -> FeedPos {
        FeedPos { group: GroupId(group), seg: LogIndex(1), offset: 9, last: FeedMark { index: LogIndex(index), term } }
    }

    /// Group 2: terms 1 from 1, 3 from 10, 4 from 20.
    fn history() -> FeedHistory {
        let mut h = FeedHistory::default();
        for (i, t) in [(1, 1), (5, 1), (10, 3), (11, 3), (20, 4)] {
            h.note(LogIndex(i), t);
        }
        h
    }

    #[test]
    fn terms_are_kept_per_run_and_looked_up_by_index() {
        let h = history();
        assert_eq!(h.terms, vec![(LogIndex(1), 1), (LogIndex(10), 3), (LogIndex(20), 4)]);
        assert_eq!(h.term_at(LogIndex(0)), None);
        assert_eq!([1, 9, 10, 19, 20, 99].map(|i| h.term_at(LogIndex(i))), [Some(1), Some(1), Some(3), Some(3), Some(4), Some(4)]);
    }

    #[test]
    fn a_position_holds_only_with_its_terms() {
        let h = history();
        let me = GroupId(2);
        let applied = LogIndex(30);
        assert_eq!(h.check(me, applied, &FeedPos::start(me)), FeedCheck::Holds, "the start");
        assert_eq!(h.check(me, applied, &at(2, 12, 3)), FeedCheck::Holds);
        assert_eq!(h.check(me, applied, &at(2, 12, 2)), FeedCheck::Lost, "a record of a lost history");
        assert_eq!(h.check(me, applied, &at(2, 31, 4)), FeedCheck::Ahead, "past the applied end");
        assert_eq!(h.check(me, applied, &at(7, 3, 1)), FeedCheck::Foreign);
    }

    #[test]
    fn a_restored_group_holds_its_old_groups_positions_up_to_the_restore_point() {
        // The old group's history up to the restore point at 15.
        let mut h = FeedHistory::default();
        h.note(LogIndex(1), 1);
        h.note(LogIndex(10), 3);
        h.restored_from(GroupId(1), LogIndex(15));
        h.restored_from(GroupId(1), LogIndex(15));
        assert_eq!(h.restored(), &[(GroupId(1), LogIndex(15))], "loading again adds nothing");
        // The restored group's own batches: term 1 again, a new run.
        h.note(LogIndex(16), 1);
        let (me, applied) = (GroupId(2), LogIndex(30));
        assert_eq!(h.check(me, applied, &at(1, 15, 3)), FeedCheck::Holds);
        assert_eq!(h.check(me, applied, &at(1, 16, 1)), FeedCheck::Lost, "after the restore point, whatever its term");
        assert_eq!(h.check(me, applied, &at(1, 9, 3)), FeedCheck::Lost);
        assert_eq!(h.check(me, applied, &at(2, 16, 1)), FeedCheck::Holds);
        assert_eq!(h.check(me, applied, &FeedPos::start(GroupId(1))), FeedCheck::Holds);
    }

    #[test]
    fn a_lost_position_goes_back_to_its_newest_held_checkpoint_or_the_start() {
        let mut h = history();
        let (me, applied) = (GroupId(2), LogIndex(30));
        let from = FeedFrom { pos: at(2, 25, 5), checkpoints: vec![at(2, 5, 1), at(2, 12, 3), at(2, 22, 5)] };
        assert_eq!(h.rewind_to(me, applied, &from), at(2, 12, 3));
        let none = FeedFrom { pos: at(2, 25, 5), checkpoints: vec![at(2, 5, 2)] };
        assert_eq!(h.rewind_to(me, applied, &none), FeedPos::start(me));
        h.restored_from(GroupId(1), LogIndex(15));
        assert_eq!(h.rewind_to(me, applied, &none), FeedPos::start(GroupId(1)), "the history starts in the old group");
    }

    #[test]
    fn a_history_round_trips_and_damage_is_refused() {
        let mut h = history();
        h.restored_from(GroupId(1), LogIndex(15));
        let mut out = Vec::new();
        h.encode(&mut out);
        let mut d = Dec::new(&out);
        assert_eq!(FeedHistory::decode(&mut d), Ok(h));
        assert!(d.finish().is_ok());
        for cut in 0..out.len() {
            assert!(FeedHistory::decode(&mut Dec::new(&out[..cut])).is_err(), "cut at {cut}");
        }
        let mut swapped = Vec::new();
        FeedHistory { terms: vec![(LogIndex(5), 1), (LogIndex(5), 2)], from: vec![] }.encode(&mut swapped);
        assert_eq!(FeedHistory::decode(&mut Dec::new(&swapped)), Err(DecodeError::Invalid("feed terms out of order")));
    }
}
