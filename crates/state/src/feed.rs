//! Feed records: what an engine tells readers outside the group about one
//! segment-write step (a `Slice`, a `Freeze`, the closing slice before a
//! snapshot).
//!
//! During a step the engine calls `SegmentWriter::feed` any number of
//! times, after the records it wants to point at. Each call is one *entry*:
//! opaque engine bytes and a list of *attachments*, byte ranges of records
//! the step wrote. The entries of a step go into framed records,
//! each at most `FEED_RECORD_MAX` bytes in the wire form readers are sent
//! (`put_wire_record`: the record with every byte it attaches): an entry
//! that would take the gathered ones past it first writes them as a
//! record, and the step's end writes the rest.
//!
//! ```text
//! [u8 REC_FEED][u8 flags][u64 index][u64 term][u64 from][u32 len][u32 entries]
//!   per entry: [u32 attachments][(u64 offset, u32 len)...][u32 n][n engine bytes]
//! ```
//!
//! `index` and `term` are those of the log entry whose apply wrote the
//! step, so every record of a step carries the same pair. `FEED_CLOSING`
//! marks the last record of a step that closed the segment: readers keep
//! the position after it as a checkpoint. A step without entries writes no
//! record. `from` and `len` name the *span*: whole records that hold every
//! attachment. A reader that must read attachments from the file reads the
//! span and checks its records, so it never sends damaged bytes on.
//!
//! The record is part of the step's append, so it is durable exactly when
//! the step's other records are, and a replay writes it byte for byte.
//! Readers are sent it in its wire form, encoded once per answer from the
//! segment, or once per step for the readers at the group's end
//! (`FeedTail`).

use plinth_core::feed::{FeedBytes, FeedFrom, FeedMark, FeedPos, RestoredFrom};
use plinth_core::limits::FEED_RECORD_MAX;
use plinth_core::{GroupId, LogIndex};
use plinth_wire::{DecodeError, Wire};

use crate::codec::{get_index, one_record, put_bytes, put_index, put_len, put_u32, put_u64, put_u8, Dec, FRAME_HEADER};

/// Tag of a feed record in a warm segment.
pub const REC_FEED: u8 = 24;
/// Flag bit: the step closed its segment (a checkpoint for readers).
pub const FEED_CLOSING: u8 = 1;
/// Bytes of the record's fixed part: tag, flags, index, term, span, entry
/// count.
pub const FEED_HEAD_BYTES: usize = 1 + 1 + 8 + 8 + SPAN_BYTES + 4;
/// Bytes of the span: its file offset and length.
const SPAN_BYTES: usize = 8 + 4;
/// Widest span of a record that attaches more than one segment record:
/// what a reader reads at once for the attachments it lacks.
pub const FEED_SPAN_MAX: u64 = 4 * FEED_RECORD_MAX as u64;
/// Bytes of one attachment: offset and length.
const ATTACH_BYTES: usize = 8 + 4;
/// Smallest entry: its attachment count and its byte count.
const ENTRY_MIN_BYTES: usize = 4 + 4;

/// A `feed` call the writer refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FeedError {
    /// An attachment is empty, or not inside the records the step wrote
    /// before the call.
    OutOfStep {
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
    /// The whole records that hold what they attach (file offsets).
    span: Option<Span>,
    /// False: the group's feed is off and `feed` calls are dropped.
    pub(crate) on: bool,
}

/// A range of file offsets: from, to.
pub(crate) type Span = (u64, u64);

/// The smallest range that holds both.
pub fn join(a: Option<(u64, u64)>, b: Option<(u64, u64)>) -> Option<(u64, u64)> {
    match (a, b) {
        (Some(a), Some(b)) => Some((a.0.min(b.0), a.1.max(b.1))),
        (a, b) => a.or(b),
    }
}

/// What a record costs a reply besides its entries: its fixed part in the
/// wire form readers are sent (`put_wire_record`).
const RECORD_COST: usize = plinth_wire::RECORD_HEAD_BYTES;

/// What one entry costs a reply: its size in the record's wire form, the
/// bytes it attaches included (`put_wire_record`), exactly.
fn entry_cost(attach: &[(u64, u32)], bytes: &[u8]) -> usize {
    let attached: usize = attach.iter().map(|&(_, len)| 4 + len as usize).sum();
    4 + bytes.len() + 4 + attached
}

impl Default for FeedBuf {
    fn default() -> Self {
        Self::new(false)
    }
}

impl FeedBuf {
    /// An empty buffer, on or off.
    pub(crate) fn new(on: bool) -> Self {
        Self { bytes: Vec::new(), entries: 0, cost: RECORD_COST, span: None, on }
    }

    /// Check one entry against the step's bytes so far (`step`: every
    /// attachment must lie in them) and the record cap; returns its cost.
    pub(crate) fn check(step: Span, attach: &[(u64, u32)], bytes: &[u8]) -> Result<usize, FeedError> {
        if let Some(&(offset, len)) = attach.iter().find(|&&(offset, len)| !fits(offset, len, step)) {
            return Err(FeedError::OutOfStep { offset, len });
        }
        let cost = entry_cost(attach, bytes);
        if RECORD_COST + cost > FEED_RECORD_MAX {
            return Err(FeedError::TooLarge { cost: RECORD_COST + cost });
        }
        Ok(cost)
    }

    /// True if an entry of `cost` (`check`), attaching from the records in
    /// `span`, joins the gathered ones without taking their record past the
    /// cap, or its span past the widest.
    pub(crate) fn room_for(&self, cost: usize, span: Option<Span>) -> bool {
        let wide = join(self.span, span).is_some_and(|(from, to)| to - from > FEED_SPAN_MAX);
        self.cost + cost <= FEED_RECORD_MAX && !(wide && self.has_entries())
    }

    /// Append one entry `check` passed; `span`: the whole records it
    /// attaches from.
    pub(crate) fn push(&mut self, cost: usize, span: Option<Span>, attach: &[(u64, u32)], bytes: &[u8]) {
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
        self.span = join(self.span, span);
    }

    /// Write the gathered entries' record payload into `out` (tag first)
    /// and empty the buffer, keeping its capacity.
    pub(crate) fn drain_into(&mut self, out: &mut Vec<u8>, index: LogIndex, term: u64, closing: bool) {
        put_u8(out, REC_FEED);
        put_u8(out, if closing { FEED_CLOSING } else { 0 });
        put_u64(out, index.0);
        put_u64(out, term);
        let (from, to) = self.span.unwrap_or_default();
        put_u64(out, from);
        put_u32(out, u32::try_from(to - from).unwrap_or(u32::MAX));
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

    /// Bytes the gathered entries' record takes in the wire form readers
    /// are sent (`put_wire_record`), exactly: its head and each entry with
    /// the bytes it attaches.
    pub(crate) fn wire_len(&self) -> usize {
        self.cost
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
        self.span = None;
    }
}

/// Most wire bytes a step's feed records may take to be kept in RAM
/// (`FeedTail`): a larger step's readers read it from the disk.
pub const FEED_TAIL_MAX: usize = 4 * FEED_RECORD_MAX;

/// One step's feed records in the wire form readers are sent, built as the
/// step wrote them (`put_wire_record`), so a leader answers the readers at
/// its group's end by sending these bytes, without reading the step back,
/// decoding or encoding anything per reader. Only a leader with a reader
/// waiting asks for it (`State::keep_feed_tails`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedTail {
    /// The group the step wrote for.
    pub group: GroupId,
    /// The segment it wrote to.
    pub seg: LogIndex,
    /// The earliest reader position it answers: the end of the segment's
    /// last feed record with entries before the step (only marks lie
    /// between it and the step's first), or the step's start.
    pub from: u64,
    /// The records, in file order.
    pub records: Vec<TailRecord>,
    /// Their wire bytes, back to back.
    pub bytes: FeedBytes,
}

/// One record of a `FeedTail`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TailRecord {
    /// Its frame's file offset.
    pub at: u64,
    /// The file offset after its frame.
    pub end: u64,
    /// The log entry whose apply wrote it.
    pub mark: FeedMark,
    /// A mark: no entries, never sent (only the position after it).
    pub empty: bool,
    /// Its wire bytes in `FeedTail::bytes`.
    pub wire: (usize, usize),
}

impl FeedTail {
    /// The tail of a step of segment `seg` of `group`: `step` holds the
    /// segment's bytes from file offset `base`, `frames` are its feed
    /// records' frames (file offset, length), `wire_len` the bytes the
    /// records take in their wire form (0 if not known) and `from` is
    /// `FeedTail::from`. `None` if there is none, if a record attaches
    /// bytes outside the step or does not encode, or if they take more
    /// than `FEED_TAIL_MAX` bytes.
    pub fn of_step(group: GroupId, seg: LogIndex, from: u64, step: &[u8], base: u64, frames: &[(u64, u32)], wire_len: usize) -> Option<Self> {
        let in_step = |offset: u64, len: u32| {
            let at = usize::try_from(offset.checked_sub(base)?).ok()?;
            step.get(at..at.checked_add(len as usize)?)
        };
        // From the buffer pool, and back to it when the tail goes: a busy
        // group's steps reuse one buffer instead of faulting in a new one.
        // Sized once: the attachments make the wire form larger than the
        // frames, and regrowing would copy it and fault in fresh pages.
        let mut bytes = plinth_core::buf::take(wire_len.min(FEED_TAIL_MAX));
        let mut records = Vec::with_capacity(frames.len());
        let mut holes = Vec::new();
        for &(at, len) in frames {
            let end = at + u64::from(len);
            let head = in_step(at, len)
                .and_then(|frame| one_record(frame).ok())
                .and_then(|payload| put_wire_record(&mut bytes, payload, (group, seg), (at, end), in_step, &mut holes).ok());
            let start = records.last().map_or(0, |r: &TailRecord| r.wire.1);
            match head {
                Some(h) if holes.is_empty() && bytes.len() <= FEED_TAIL_MAX => {
                    records.push(TailRecord { at, end, mark: FeedMark { index: h.index, term: h.term }, empty: h.entries == 0, wire: (start, bytes.len()) });
                }
                _ => {
                    plinth_core::buf::recycle(bytes);
                    return None;
                }
            }
        }
        debug_assert!(wire_len == 0 || bytes.len() == wire_len, "the writer's wire size is exact");
        // Marks alone: nothing to send.
        if records.iter().all(|r| r.empty) {
            plinth_core::buf::recycle(bytes);
            return None;
        }
        Some(Self { group, seg, from, records, bytes: FeedBytes::new(bytes) })
    }

    /// The file offset after the last record.
    pub fn end(&self) -> u64 {
        self.records.last().map_or(self.from, |r| r.end)
    }

    /// The position after `r`, one of its records.
    pub fn after(&self, r: &TailRecord) -> FeedPos {
        FeedPos { group: self.group, seg: self.seg, offset: r.end, last: r.mark }
    }

    /// Bytes held, for the RAM report.
    pub fn ram_bytes(&self) -> usize {
        self.bytes.capacity() + self.records.capacity() * std::mem::size_of::<TailRecord>()
    }
}

/// True if `len` bytes at `offset` are not empty and lie in `span`.
fn fits(offset: u64, len: u32, span: Span) -> bool {
    len > 0 && offset >= span.0 && offset.checked_add(u64::from(len)).is_some_and(|stop| stop <= span.1)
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
    /// Its entries: none in a *mark*, the record a step writes to carry
    /// its entry when it has no entries (`SegmentWriter::end_step`).
    pub entries: u32,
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
    let (index, term) = (LogIndex(d.u64()?), d.u64()?);
    d.take(SPAN_BYTES)?;
    Ok(FeedHead { index, term, closing: flags & FEED_CLOSING != 0, entries: d.u32()? })
}

/// An attachment `put_wire_record` had no bytes for: `len` bytes of the
/// output at `at` wait for the segment's bytes at file offset `offset`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Hole {
    /// Where in the output.
    pub at: usize,
    /// Where in the segment.
    pub offset: u64,
    /// How many bytes.
    pub len: u32,
    /// The span of whole records it lies in, to read and check
    /// (`checked_records`).
    pub span: (u64, u64),
}

/// True if `bytes` are whole records, each passing its check.
pub fn checked_records(bytes: &[u8]) -> bool {
    let mut at = 0;
    while at < bytes.len() {
        match next_frame(bytes, at) {
            Some(Ok(f)) => at += f.frame.len(),
            _ => return false,
        }
    }
    true
}

/// Append to `out` the wire form of a feed record (`FeedRecord`'s
/// encoding, as readers are sent it) from its payload in segment `seg` of
/// `group` (`payload`, tag first, of the frame at file offset `at` ending
/// at `end`). `attached` gives the bytes of an attachment at hand; one it
/// does not is left as zeros and listed in `holes`, to fill from a read.
/// Returns the record's fixed part; on an error `out` and `holes` are as
/// they were.
pub fn put_wire_record<'b>(
    out: &mut Vec<u8>,
    payload: &[u8],
    (group, seg): (GroupId, LogIndex),
    (at, end): (u64, u64),
    attached: impl Fn(u64, u32) -> Option<&'b [u8]>,
    holes: &mut Vec<Hole>,
) -> Result<FeedHead, DecodeError> {
    let (out_len, holes_len) = (out.len(), holes.len());
    let done = put_wire_record_inner(out, payload, (group, seg), (at, end), attached, holes);
    if done.is_err() {
        out.truncate(out_len);
        holes.truncate(holes_len);
    }
    done
}

fn put_wire_record_inner<'b>(
    out: &mut Vec<u8>,
    payload: &[u8],
    (group, seg): (GroupId, LogIndex),
    (at, end): (u64, u64),
    attached: impl Fn(u64, u32) -> Option<&'b [u8]>,
    holes: &mut Vec<Hole>,
) -> Result<FeedHead, DecodeError> {
    let head = feed_head(payload)?;
    let start = out.len();
    let mut d = Dec::new(&payload[FEED_HEAD_BYTES - 4 - SPAN_BYTES..]);
    let (from, len) = (d.u64()?, d.u32()?);
    let span = (from, from.saturating_add(u64::from(len)));
    if span.1 > at {
        return Err(DecodeError::Invalid("feed attachments out of their segment"));
    }
    let n = d.len("feed entries", ENTRY_MIN_BYTES)?;
    let mark = FeedMark { index: head.index, term: head.term };
    mark.encode(out);
    head.closing.encode(out);
    FeedPos { group, seg, offset: end, last: mark }.encode(out);
    put_u32(out, count(n));
    for _ in 0..n {
        let k = d.len("feed attachments", ATTACH_BYTES)?;
        let ranges = d.take(k * ATTACH_BYTES)?;
        put_bytes(out, d.slice("feed entry")?);
        put_u32(out, count(k));
        for range in ranges.chunks_exact(ATTACH_BYTES) {
            let mut r = Dec::new(range);
            let (offset, len) = (r.u64()?, r.u32()?);
            if !fits(offset, len, span) {
                return Err(DecodeError::Invalid("feed attachment out of its records"));
            }
            // A writer keeps every record within the cap (`FeedBuf`): one
            // past it is damaged, refused before it grows the answer.
            if (out.len() - start) as u64 + 4 + u64::from(len) > FEED_RECORD_MAX as u64 {
                return Err(DecodeError::Invalid("feed record over its cap"));
            }
            put_u32(out, len);
            match attached(offset, len) {
                Some(bytes) => out.extend_from_slice(bytes),
                None => {
                    holes.push(Hole { at: out.len(), offset, len, span });
                    out.resize(out.len() + len as usize, 0);
                }
            }
        }
    }
    d.finish()?;
    Ok(head)
}

/// Append a position (segment headers, snapshots).
pub(crate) fn put_feed_pos(out: &mut Vec<u8>, p: &FeedPos) {
    put_u64(out, p.group.0);
    put_index(out, p.seg);
    put_u64(out, p.offset);
    put_index(out, p.last.index);
    put_u64(out, p.last.term);
}

/// Read a position (`put_feed_pos`).
pub(crate) fn get_feed_pos(d: &mut Dec<'_>) -> Result<FeedPos, DecodeError> {
    Ok(FeedPos { group: GroupId(d.u64()?), seg: get_index(d)?, offset: d.u64()?, last: FeedMark { index: get_index(d)?, term: d.u64()? } })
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
    /// The raft term of each run of applied entries (batches and empty
    /// ones): (first index, term), in index order. Grows by one entry per
    /// new term.
    terms: Vec<(LogIndex, u64)>,
    /// The groups this one was restored from, oldest first.
    from: Vec<RestoredFrom>,
}

/// Where a history's positions in one group are read (`FeedHistory::source_of`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FeedSource {
    /// The group that wrote the segments.
    pub owner: GroupId,
    /// For a group the history was restored from: the restore point, and
    /// the group whose history goes on after it.
    pub restore: Option<(LogIndex, GroupId)>,
}

impl FeedSource {
    /// Segments named at or above this are not the history's.
    pub fn below(&self) -> Option<LogIndex> {
        self.restore.map(|(s, _)| LogIndex(s.0 + 1))
    }

    /// The reader's position once this source has nothing more: the start
    /// of the next group of the history (`None` for the group's own).
    pub fn hop(&self, pos: FeedPos) -> Option<FeedPos> {
        self.restore.map(|(_, next)| FeedPos { group: next, seg: LogIndex(0), offset: 0, last: pos.last })
    }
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
    /// An entry at `index` under `term` applied (a batch or an empty one).
    /// A run that starts at or past `index` under another term is gone: a
    /// lost tail wrote that index again under a newer term. O(1) amortized.
    #[cfg(test)]
    #[inline]
    pub(crate) fn note(&mut self, index: LogIndex, term: u64) {
        self.note_since(index, term, index);
    }

    /// As `note`, given the last applied batch index `applied` before this
    /// entry: a trailing run that began strictly after `applied` holds only
    /// empty entries (no batch, feed record, or snapshot can reference its
    /// term), so a newer term updates it in place instead of growing `terms`
    /// unboundedly on idle groups. O(1) amortized.
    #[inline]
    pub(crate) fn note_since(&mut self, index: LogIndex, term: u64, applied: LogIndex) {
        while self.terms.last().is_some_and(|&(first, _)| first >= index) {
            self.terms.pop();
        }
        if let Some((first, last_term)) = self.terms.last_mut() {
            if *last_term == term {
                return;
            }
            if *first > applied {
                *last_term = term;
                return;
            }
        }
        self.terms.push((index, term));
    }

    /// Drop trailing runs starting strictly after `applied` (post-snapshot
    /// empty-entry runs that belong to entries past the snapshot point).
    pub(crate) fn truncate_after(&mut self, applied: LogIndex) {
        while self.terms.last().is_some_and(|&(first, _)| first > applied) {
            self.terms.pop();
        }
    }

    /// The group was restored from `group`'s snapshot at `at`, whose last
    /// feed record or mark ends at `end`.
    pub(crate) fn restored_from(&mut self, group: GroupId, at: LogIndex, end: FeedPos) {
        let from = RestoredFrom { group, at, end };
        if !self.from.contains(&from) {
            self.from.push(from);
        }
    }

    /// The term the batch at `index` was applied under, if one was.
    pub fn term_at(&self, index: LogIndex) -> Option<u64> {
        let after = self.terms.partition_point(|&(first, _)| first <= index);
        after.checked_sub(1).map(|i| self.terms[i].1)
    }

    /// The groups this one was restored from, oldest first.
    pub fn restored(&self) -> &[RestoredFrom] {
        &self.from
    }

    /// The runs of terms: (first index, term), in index order.
    pub fn terms(&self) -> &[(LogIndex, u64)] {
        &self.terms
    }

    /// A history as a leader sent it (`plinth_core::feed::FeedInfo`).
    /// Terms and their first indexes must grow, as `decode` checks.
    pub fn from_parts(terms: Vec<(LogIndex, u64)>, from: Vec<RestoredFrom>) -> Result<Self, DecodeError> {
        if terms.windows(2).any(|w| w[0].0 >= w[1].0) {
            return Err(DecodeError::Invalid("feed terms out of order"));
        }
        Ok(Self { terms, from })
    }

    /// Whose segments serve positions of `group` in group `me`'s history:
    /// `me`'s own (no restore limit), or a group `me` was restored from,
    /// with its restore point S (segments named above S, and records past
    /// S, are not this history's) and the group whose history goes on
    /// after it. `None` if the history does not hold `group`.
    pub fn source_of(&self, me: GroupId, group: GroupId) -> Option<FeedSource> {
        if group == me {
            return Some(FeedSource { owner: me, restore: None });
        }
        let i = self.from.iter().position(|r| r.group == group)?;
        let next = self.from.get(i + 1).map_or(me, |r| r.group);
        Some(FeedSource { owner: group, restore: Some((self.from[i].at, next)) })
    }

    /// The position after the last feed record or mark before the restore
    /// point of `group`, if this group was restored from it.
    pub fn end_of(&self, group: GroupId) -> Option<FeedPos> {
        self.from.iter().find(|r| r.group == group).map(|r| r.end)
    }

    /// Whether `pos`, a position in group `me`'s feed (or in a group it
    /// was restored from) at applied index `applied`, is still in the
    /// history. A record's `(index, term)` decides (raft's log matching).
    pub fn check(&self, me: GroupId, applied: LogIndex, pos: &FeedPos) -> FeedCheck {
        let end = if pos.group == me {
            applied
        } else {
            match self.from.iter().find(|r| r.group == pos.group) {
                Some(r) => r.at,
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
        held.copied().unwrap_or_else(|| self.start(me))
    }

    /// The start of group `me`'s history: the start of the oldest group it
    /// was restored from, or its own.
    pub fn start(&self, me: GroupId) -> FeedPos {
        FeedPos::start(self.from.first().map_or(me, |r| r.group))
    }

    /// Append the history (the snapshot's global record), omitting any
    /// trailing runs starting past `applied`.
    pub(crate) fn encode_up_to(&self, applied: LogIndex, out: &mut Vec<u8>) {
        let end = self.terms.partition_point(|&(first, _)| first <= applied);
        self.encode_terms(&self.terms[..end], out);
    }

    /// Append the whole history (tests).
    #[cfg(test)]
    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        self.encode_terms(&self.terms, out);
    }

    fn encode_terms(&self, terms: &[(LogIndex, u64)], out: &mut Vec<u8>) {
        put_len(out, terms.len());
        for &(first, term) in terms {
            put_u64(out, first.0);
            put_u64(out, term);
        }
        put_len(out, self.from.len());
        for r in &self.from {
            put_u64(out, r.group.0);
            put_index(out, r.at);
            put_feed_pos(out, &r.end);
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
        let n = d.len("feed restores", 56)?;
        let mut from = Vec::with_capacity(n);
        for _ in 0..n {
            from.push(RestoredFrom { group: GroupId(d.u64()?), at: get_index(d)?, end: get_feed_pos(d)? });
        }
        Ok(Self { terms, from })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::codec::put_record;

    /// An entry as a test writes it: attachments and bytes.
    type Entry<'a> = (&'a [(u64, u32)], &'a [u8]);

    /// A read entry: its attachments' ranges and its bytes.
    pub(crate) type ReadEntry = (Vec<(u64, u32)>, Vec<u8>);

    /// A record's head and its entries as `put_wire_record` reads them
    /// (`at`: the frame's offset).
    pub(crate) fn read_record(payload: &[u8], at: u64) -> Result<(FeedHead, Vec<ReadEntry>), DecodeError> {
        let (mut out, mut holes) = (Vec::new(), Vec::new());
        let head = put_wire_record(&mut out, payload, (GroupId(1), LogIndex(1)), (at, at + 1), |_, _| None, &mut holes)?;
        let rec = plinth_wire::FeedRecordRef::parse(&out).expect("a wire record");
        let mut ranges = holes.iter().map(|h| (h.offset, h.len));
        Ok((head, rec.items().map(|i| (ranges.by_ref().take(i.attached().len()).collect(), i.bytes.to_vec())).collect()))
    }

    /// Add one entry as `SegmentWriter::feed` does, without the cut.
    fn put(b: &mut FeedBuf, end: u64, attach: &[(u64, u32)], bytes: &[u8]) -> Result<(), FeedError> {
        let cost = FeedBuf::check((0, end), attach, bytes)?;
        b.push(cost, attach.first().map(|_| (0, end)), attach, bytes);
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
        let (head, entries) = read_record(&payload, 40).unwrap();
        assert_eq!(head, FeedHead { index: LogIndex(7), term: 3, closing: true, entries: 3 });
        assert_eq!(feed_head(&payload).unwrap(), head);
        let want: Vec<ReadEntry> = vec![(vec![(10, 4), (20, 2)], b"one".to_vec()), (vec![], vec![]), (vec![(30, 1)], b"three".to_vec())];
        assert_eq!(entries, want);
    }

    #[test]
    fn attachments_must_lie_inside_the_step_before_the_record() {
        let mut b = FeedBuf::new(true);
        assert_eq!(put(&mut b, 40, &[(36, 4)], b"x"), Ok(()), "ends at the step's end");
        assert_eq!(put(&mut b, 40, &[(36, 5)], b"x"), Err(FeedError::OutOfStep { offset: 36, len: 5 }), "past the end");
        assert_eq!(put(&mut b, 40, &[(1, 0)], b"x"), Err(FeedError::OutOfStep { offset: 1, len: 0 }), "empty");
        assert_eq!(put(&mut b, 40, &[(u64::MAX, 2)], b"x"), Err(FeedError::OutOfStep { offset: u64::MAX, len: 2 }), "overflow");
        assert_eq!(FeedBuf::check((30, 40), &[(29, 5)], b"x"), Err(FeedError::OutOfStep { offset: 29, len: 5 }), "before the step");
        assert_eq!(b.entries, 1, "a refused call adds nothing");
        // A reader refuses an attachment past the record's own offset.
        let mut payload = Vec::new();
        b.drain_into(&mut payload, LogIndex(1), 1, false);
        assert!(read_record(&payload, 40).is_ok());
        assert_eq!(read_record(&payload, 39), Err(DecodeError::Invalid("feed attachments out of their segment")));
    }

    #[test]
    fn an_entry_costs_its_wire_bytes_and_one_over_the_cap_is_refused() {
        let end = 1 << 40;
        assert_eq!(FeedBuf::check((0, end), &[(0, 100), (200, 50)], b"abc"), Ok(4 + 3 + 4 + (4 + 100) + (4 + 50)));
        // The largest entry alone fills a record exactly.
        let most = FEED_RECORD_MAX - RECORD_COST - 12;
        assert_eq!(FeedBuf::check((0, end), &[(0, most as u32)], b""), Ok(most + 12));
        assert_eq!(FeedBuf::check((0, end), &[(0, most as u32 + 1)], b""), Err(FeedError::TooLarge { cost: FEED_RECORD_MAX + 1 }));
        let big = vec![0; FEED_RECORD_MAX];
        assert_eq!(FeedBuf::check((0, end), &[], &big), Err(FeedError::TooLarge { cost: RECORD_COST + 8 + FEED_RECORD_MAX }));
        // A range outside the segment is told first.
        assert_eq!(FeedBuf::check((0, 10), &[(20, 1)], &big), Err(FeedError::OutOfStep { offset: 20, len: 1 }));
    }

    /// An attachment not at hand is a hole of zeros the caller fills; a
    /// record that does not encode leaves the output as it was.
    #[test]
    fn a_wire_record_leaves_holes_and_refuses_bad_records_cleanly() {
        let b = buf_with(&[(&[(5, 3), (20, 2)], b"e")], 40);
        let mut payload = Vec::new();
        let mut b = b;
        b.drain_into(&mut payload, LogIndex(3), 2, false);
        let (mut out, mut holes) = (vec![0xAA], Vec::new());
        let seg = (GroupId(1), LogIndex(2));
        let head = put_wire_record(&mut out, &payload, seg, (40, 80), |off, len| (off == 5).then_some(&b"xyz"[..len as usize]), &mut holes).unwrap();
        assert_eq!((head.index, head.term, head.closing), (LogIndex(3), 2, false));
        assert_eq!(holes, vec![Hole { at: out.len() - 2, offset: 20, len: 2, span: (0, 40) }]);
        assert_eq!(&out[out.len() - 2..], &[0, 0]);
        let rec = plinth_wire::FeedRecordRef::parse(&out[1..]).unwrap();
        assert_eq!(rec.after, FeedPos { group: GroupId(1), seg: LogIndex(2), offset: 80, last: FeedMark { index: LogIndex(3), term: 2 } });
        assert_eq!(rec.items().next().unwrap().attached().next(), Some(&b"xyz"[..]));
        // An attachment past the frame's own offset, a cut payload: refused, nothing added.
        let before = (out.clone(), holes.clone());
        assert_eq!(put_wire_record(&mut out, &payload, seg, (21, 80), |_, _| None, &mut holes), Err(DecodeError::Invalid("feed attachments out of their segment")));
        assert!(put_wire_record(&mut out, &payload[..payload.len() - 1], seg, (40, 80), |_, _| None, &mut holes).is_err());
        assert_eq!((out, holes), before);
    }

    /// An index written again under a newer term: the newer run replaces
    /// the old one, and the history still encodes and decodes.
    #[test]
    fn a_term_run_written_again_from_its_start_replaces_the_old_one() {
        let mut h = FeedHistory::default();
        h.note(LogIndex(1), 1);
        h.note(LogIndex(50), 2);
        h.note(LogIndex(50), 3);
        assert_eq!(h.terms, vec![(LogIndex(1), 1), (LogIndex(50), 3)]);
        h.note(LogIndex(49), 4);
        assert_eq!(h.terms, vec![(LogIndex(1), 1), (LogIndex(49), 4)]);
        h.note(LogIndex(60), 4);
        assert_eq!(h.terms, vec![(LogIndex(1), 1), (LogIndex(49), 4)], "the same term goes on");
        let mut out = Vec::new();
        h.encode(&mut out);
        assert_eq!(FeedHistory::decode(&mut Dec::new(&out)), Ok(h));
    }

    /// A damaged record naming an attachment of 800 MB (the fuzzer's): its
    /// wire form would pass `FEED_RECORD_MAX`, so it is refused before
    /// anything is added, hole or bytes; one exactly at the cap is taken.
    #[test]
    fn a_record_whose_wire_form_passes_the_cap_is_refused_before_it_grows() {
        let record = |len: u32| {
            let mut p = vec![REC_FEED, 0];
            p.extend_from_slice(&3u64.to_le_bytes());
            p.extend_from_slice(&2u64.to_le_bytes());
            // The widest span.
            p.extend_from_slice(&0u64.to_le_bytes());
            p.extend_from_slice(&u32::MAX.to_le_bytes());
            p.extend_from_slice(&1u32.to_le_bytes());
            p.extend_from_slice(&1u32.to_le_bytes());
            p.extend_from_slice(&0u64.to_le_bytes());
            p.extend_from_slice(&len.to_le_bytes());
            p.extend_from_slice(&0u32.to_le_bytes());
            p
        };
        let seg = (GroupId(1), LogIndex(2));
        let far = (1u64 << 40, (1u64 << 40) + 9);
        // Head, the entry's empty bytes, the attachment count and length.
        let at_cap = (FEED_RECORD_MAX - RECORD_COST - 12) as u32;
        let (mut out, mut holes) = (Vec::new(), Vec::new());
        put_wire_record(&mut out, &record(at_cap), seg, far, |_, _| None, &mut holes).unwrap();
        assert_eq!((out.len(), holes.len()), (FEED_RECORD_MAX, 1));
        for len in [at_cap + 1, 800 << 20] {
            let (mut out, mut holes) = (vec![1], Vec::new());
            let got = put_wire_record(&mut out, &record(len), seg, far, |_, _| None, &mut holes);
            assert_eq!(got, Err(DecodeError::Invalid("feed record over its cap")), "{len}");
            assert_eq!((out, holes, len), (vec![1], Vec::new(), len));
            let mut out = Vec::new();
            let some = put_wire_record(&mut out, &record(len), seg, far, |_, _| Some(&[]), &mut Vec::new());
            assert_eq!(some, Err(DecodeError::Invalid("feed record over its cap")), "with the bytes at hand too");
        }
    }

    /// An attachment whose length passes the record cap (a damaged frame
    /// with a good checksum) is refused before anything is allocated
    /// (the `feed` fuzz target: an allocation of 4 GiB).
    #[test]
    fn an_attachment_past_the_record_cap_is_refused_unallocated() {
        let mut b = buf_with(&[(&[(5, 3)], b"e")], 40);
        let mut payload = Vec::new();
        b.drain_into(&mut payload, LogIndex(3), 2, false);
        let range: Vec<u8> = [5u64.to_le_bytes().as_slice(), 3u32.to_le_bytes().as_slice()].concat();
        let at = payload.windows(range.len()).position(|w| w == range).expect("the range");
        payload[at + 8..at + 12].copy_from_slice(&u32::MAX.to_le_bytes());
        let seg = (GroupId(1), LogIndex(2));
        let refused = put_wire_record(&mut Vec::new(), &payload, seg, (u64::MAX, u64::MAX), |_, _| None, &mut Vec::new());
        assert_eq!(refused, Err(DecodeError::Invalid("feed attachment out of its records")));
        // Its span as wide.
        payload[FEED_HEAD_BYTES - 8..FEED_HEAD_BYTES - 4].copy_from_slice(&u32::MAX.to_le_bytes());
        payload[at..at + 8].copy_from_slice(&0u64.to_le_bytes());
        let (mut out, mut holes) = (Vec::new(), Vec::new());
        let r = put_wire_record(&mut out, &payload, seg, (u64::MAX, u64::MAX), |_, _| None, &mut holes);
        assert_eq!(r, Err(DecodeError::Invalid("feed record over its cap")));
        assert!(out.is_empty() && out.capacity() < 1 << 20 && holes.is_empty());
    }

    /// The cost a writer counts is the record's wire size, exactly: the
    /// cap holds for what readers are sent.
    #[test]
    fn a_records_cost_is_its_wire_size() {
        let entries: [Entry<'_>; 3] = [(&[(0, 100), (200, 50)], b"abc"), (&[], b""), (&[(10, 1)], &[9; 70])];
        let mut b = FeedBuf::new(true);
        let mut cost = RECORD_COST;
        for (attach, bytes) in entries {
            let c = FeedBuf::check((0, 1 << 20), attach, bytes).unwrap();
            b.push(c, attach.first().map(|_| (0, 1 << 20)), attach, bytes);
            cost += c;
        }
        let mut payload = Vec::new();
        b.drain_into(&mut payload, LogIndex(3), 2, true);
        let zeros = [0u8; 256];
        let (mut out, mut holes) = (Vec::new(), Vec::new());
        put_wire_record(&mut out, &payload, (GroupId(1), LogIndex(2)), (1 << 20, (1 << 20) + 9), |_, len| zeros.get(..len as usize), &mut holes).unwrap();
        assert_eq!((out.len(), holes.len()), (cost, 0));
    }

    #[test]
    fn a_record_has_room_while_its_cost_stays_under_the_cap() {
        let mut b = FeedBuf::default();
        assert!(!b.on, "off unless the shell turns it on");
        let half = FEED_RECORD_MAX / 2;
        assert!(b.room_for(FEED_RECORD_MAX - RECORD_COST, None) && !b.room_for(FEED_RECORD_MAX - RECORD_COST + 1, None));
        b.push(half, None, &[], b"x");
        assert!(b.room_for(FEED_RECORD_MAX - RECORD_COST - half, None));
        assert!(!b.room_for(FEED_RECORD_MAX - RECORD_COST - half + 1, None));
        // Drained or cleared: the whole record is free again.
        b.drain_into(&mut Vec::new(), LogIndex(1), 1, false);
        assert!(b.room_for(FEED_RECORD_MAX - RECORD_COST, None));
        b.push(half, None, &[], b"x");
        b.clear();
        assert!(b.room_for(FEED_RECORD_MAX - RECORD_COST, None) && !b.has_entries());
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
            assert!(read_record(&payload[..cut], 9).is_err(), "cut at {cut}");
        }
        assert!(feed_head(&payload[..FEED_HEAD_BYTES - 1]).is_err());
        let mut longer = payload.clone();
        longer.push(0);
        assert_eq!(read_record(&longer, 9), Err(DecodeError::Trailing));
        let mut tag = payload.clone();
        tag[0] = 23;
        assert!(read_record(&tag, 9).is_err() && feed_head(&tag).is_err());
        let mut flags = payload.clone();
        flags[1] = 2;
        assert!(read_record(&flags, 9).is_err() && feed_head(&flags).is_err());
        // A huge count claims more than the bytes hold.
        let mut many = payload;
        many[18..22].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(read_record(&many, 9).is_err());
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

    fn at(group: u64, index: u64, term: u64) -> FeedPos {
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
        h.restored_from(GroupId(1), LogIndex(15), at(1, 14, 3));
        h.restored_from(GroupId(1), LogIndex(15), at(1, 14, 3));
        assert_eq!(h.restored(), &[RestoredFrom { group: GroupId(1), at: LogIndex(15), end: at(1, 14, 3) }], "loading again adds nothing");
        assert_eq!((h.end_of(GroupId(1)), h.end_of(GroupId(2))), (Some(at(1, 14, 3)), None));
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
        h.restored_from(GroupId(1), LogIndex(15), at(1, 14, 3));
        assert_eq!(h.rewind_to(me, applied, &none), FeedPos::start(GroupId(1)), "the history starts in the old group");
    }

    #[test]
    fn a_history_round_trips_and_damage_is_refused() {
        let mut h = history();
        h.restored_from(GroupId(1), LogIndex(15), at(1, 14, 3));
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

    #[test]
    fn a_history_from_its_parts_names_the_sources_of_each_group() {
        let (g1, g2, g3) = (GroupId(1), GroupId(2), GroupId(3));
        let from = |group, at| RestoredFrom { group, at: LogIndex(at), end: FeedPos::start(group) };
        assert!(FeedHistory::from_parts(vec![(LogIndex(5), 1), (LogIndex(5), 2)], Vec::new()).is_err(), "first indexes must grow");
        let h = FeedHistory::from_parts(vec![(LogIndex(1), 1), (LogIndex(9), 3)], vec![from(g1, 20), from(g2, 40)]).unwrap();
        assert_eq!((h.terms(), h.term_at(LogIndex(10))), (&[(LogIndex(1), 1), (LogIndex(9), 3)][..], Some(3)));
        let own = h.source_of(g3, g3).unwrap();
        assert_eq!((own.owner, own.below(), own.hop(FeedPos::start(g3))), (g3, None, None));
        let old = h.source_of(g3, g1).unwrap();
        let at = FeedPos { last: FeedMark { index: LogIndex(7), term: 1 }, ..FeedPos::start(g1) };
        assert_eq!((old.owner, old.below()), (g1, Some(LogIndex(21))));
        assert_eq!(old.hop(at), Some(FeedPos { group: g2, ..at }), "g1's history goes on in g2, the last mark kept");
        assert_eq!(h.source_of(g3, g2).unwrap().restore, Some((LogIndex(40), g3)), "the newest goes on in the group itself");
        assert_eq!(h.source_of(g3, GroupId(9)), None);
    }

    /// Repeated elections on an idle group (empty entries via `State::note_entry`
    /// without any intervening batch) must coalesce instead of growing
    /// `FeedHistory::terms` unboundedly, while preserving exact `term_at` for
    /// every applied batch and rejecting lost-window records at the empty indices.
    #[test]
    fn idle_empty_entries_do_not_grow_feed_history_terms() {
        use crate::tiny::TinyEngine;
        use crate::{Effects, State};
        use plinth_core::config::Tune;
        use plinth_core::{DcId, LogTime};

        let mut s = State::<TinyEngine<0>>::new(GroupId(1), DcId(1), &Tune::default());
        // Term 1 applies a batch at index 1.
        s.apply(LogIndex(1), 1, LogTime(1), &[], &mut Effects::default());
        assert_eq!(s.feed_history().terms(), &[(LogIndex(1), 1)]);

        // 1,000 idle leader elections commit empty entries without any batch.
        for i in 2..=1_001u64 {
            s.note_entry(LogIndex(i), i);
        }
        assert!(
            s.feed_history().terms().len() <= 2,
            "idle empty entries grew terms to {}",
            s.feed_history().terms().len(),
        );
        // Committed batch at index 1 still matches term 1.
        assert_eq!(s.feed_history().term_at(LogIndex(1)), Some(1));
        // Any lost-window record from earlier terms at indices 2..=1001 is rejected.
        assert_ne!(s.feed_history().term_at(LogIndex(2)), Some(1));
        assert_ne!(s.feed_history().term_at(LogIndex(500)), Some(499));

        // Next batch in term 1002 coalesces the empty-only tail and records term 1002.
        s.apply(LogIndex(1_002), 1_002, LogTime(2), &[], &mut Effects::default());
        assert_eq!(s.feed_history().terms(), &[(LogIndex(1), 1), (LogIndex(2), 1_002)]);
        assert_eq!(s.feed_history().term_at(LogIndex(1)), Some(1));
        assert_eq!(s.feed_history().term_at(LogIndex(1_002)), Some(1_002));
        assert_ne!(s.feed_history().term_at(LogIndex(500)), Some(500));

        // A later batch in term 1003 preserves term 1002 at index 1002.
        s.apply(LogIndex(1_003), 1_003, LogTime(3), &[], &mut Effects::default());
        assert_eq!(s.feed_history().terms(), &[(LogIndex(1), 1), (LogIndex(2), 1_002), (LogIndex(1_003), 1_003)]);
        assert_eq!(s.feed_history().term_at(LogIndex(1_002)), Some(1_002));
        assert_eq!(s.feed_history().term_at(LogIndex(1_003)), Some(1_003));
    }

    /// `note_since` must pop any stale trailing run with `first >= index` even
    /// when its term equals `term` (e.g. a post-snapshot run carried across a
    /// restore), otherwise `term_at` at `index` keeps the older run's term.
    #[test]
    fn note_since_pops_stale_trailing_run_with_matching_term() {
        let mut h = FeedHistory::default();
        h.note_since(LogIndex(1), 1, LogIndex(0));
        h.note_since(LogIndex(13), 2, LogIndex(10));
        assert_eq!(h.terms(), &[(LogIndex(1), 1), (LogIndex(13), 2)]);

        // Rewriting at an earlier index in the same term must lower the run start.
        h.note_since(LogIndex(11), 2, LogIndex(10));
        assert_eq!(h.terms(), &[(LogIndex(1), 1), (LogIndex(11), 2)]);
        assert_eq!(h.term_at(LogIndex(11)), Some(2));
        assert_eq!(h.term_at(LogIndex(12)), Some(2));
        assert_eq!(h.check(GroupId(2), LogIndex(12), &at(2, 12, 2)), FeedCheck::Holds);

        // Same when jumping directly to a batch index below the stale run.
        let mut h2 = FeedHistory::default();
        h2.note_since(LogIndex(1), 1, LogIndex(0));
        h2.note_since(LogIndex(13), 2, LogIndex(10));
        h2.note_since(LogIndex(12), 2, LogIndex(10));
        assert_eq!(h2.terms(), &[(LogIndex(1), 1), (LogIndex(12), 2)]);
        assert_eq!(h2.term_at(LogIndex(12)), Some(2));
        assert_eq!(h2.check(GroupId(2), LogIndex(12), &at(2, 12, 2)), FeedCheck::Holds);
    }
}
