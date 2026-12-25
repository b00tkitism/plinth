//! The applied-change feed, as a client reads it (`CoreRequest::ReadFeed`).
//!
//! A group's engine writes *feed records* into its warm segments at each
//! slice step (`plinth_state::feed`). A record holds entries: opaque
//! engine bytes, each with *attachments*, byte ranges of the segment's
//! earlier records. A reader keeps its own *position* per group and asks
//! the group's leader for what follows it; the engine keeps no state per
//! reader.

use crate::{GroupId, LogIndex};
use std::sync::Arc;

/// Most checkpoints one position travels with.
pub const FEED_CHECKPOINTS_MAX: usize = 8;
/// Longest wait of a `ReadFeed` with nothing to answer.
pub const FEED_WAIT_MS_MAX: u32 = 10_000;

/// The log entry whose apply wrote a feed record: `(0, 0)` before the
/// first record. Two histories of a group that agree on it agree on every
/// record up to it (raft's log matching).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize)]
pub struct FeedMark {
    /// Log index.
    pub index: LogIndex,
    /// Raft term.
    pub term: u64,
}

/// Where a reader is in a group's feed. Opaque to the reader: it stores
/// the value and sends it back.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct FeedPos {
    /// The group whose segments `seg` names (a restored group serves its
    /// old group's positions up to the restore point).
    pub group: GroupId,
    /// The segment of the next record (0: the group's first segment).
    pub seg: LogIndex,
    /// File offset of the next record frame in `seg`.
    pub offset: u64,
    /// The last record read.
    pub last: FeedMark,
}

impl FeedPos {
    /// The start of `group`'s feed: its whole history follows.
    pub fn start(group: GroupId) -> Self {
        Self { group, seg: LogIndex(0), offset: 0, last: FeedMark::default() }
    }

    /// True if `pos` is in the same segment, before this position: with
    /// this the end of the segment's last record, a reader at `pos` has
    /// not read the segment to its end, though the records of one step all
    /// carry one mark.
    pub fn is_past(&self, pos: &FeedPos) -> bool {
        (self.group, self.seg) == (pos.group, pos.seg) && self.offset > pos.offset
    }

    /// True if a reader at this position has read every record up to `end`,
    /// the position after one of its history (or the history's start): that
    /// one's step, and all of it.
    pub fn has_read(&self, end: &FeedPos) -> bool {
        self.last.index >= end.last.index && !end.is_past(self)
    }
}

/// One group's place in a `ReadFeed`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedFrom {
    /// Where to go on.
    pub pos: FeedPos,
    /// Positions after closing records the reader passed (`FeedRecord::
    /// closing`), oldest first, at most `FEED_CHECKPOINTS_MAX`: where a
    /// rewound feed goes back to.
    pub checkpoints: Vec<FeedPos>,
}

/// One entry of a feed record, with the bytes its attachments name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedItem {
    /// The engine's bytes.
    pub bytes: Vec<u8>,
    /// The attached ranges' bytes, in the entry's order.
    pub attached: Vec<Vec<u8>>,
}

/// One feed record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedRecord {
    /// The log entry whose apply wrote it.
    pub mark: FeedMark,
    /// It closed its segment: `after` is a checkpoint to keep.
    pub closing: bool,
    /// The position after it.
    pub after: FeedPos,
    /// Its entries, in the engine's order.
    pub items: Vec<FeedItem>,
}

/// Bytes that several answers share: a record encoded once is sent to
/// every reader from the same buffer. The buffer goes back to the buffer
/// pool of the thread that drops the last share.
#[derive(Clone)]
pub struct FeedBytes(Arc<Pooled>);

struct Pooled(Vec<u8>);

impl Drop for Pooled {
    fn drop(&mut self) {
        crate::buf::recycle(std::mem::take(&mut self.0));
    }
}

impl PartialEq for FeedBytes {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for FeedBytes {}

impl std::fmt::Debug for FeedBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FeedBytes({} bytes)", self.as_slice().len())
    }
}

impl FeedBytes {
    /// Share `bytes`.
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(Arc::new(Pooled(bytes)))
    }

    /// The bytes.
    pub fn as_slice(&self) -> &[u8] {
        &self.0 .0
    }

    /// Bytes held (the buffer's capacity), for RAM reports.
    pub fn capacity(&self) -> usize {
        self.0 .0.capacity()
    }
}

/// One record of a chunk: a range of a shared buffer holding its wire
/// encoding (a `FeedRecord`'s), and the position after it.
#[derive(Clone)]
struct RecordBytes {
    buf: FeedBytes,
    start: usize,
    len: usize,
    after: FeedPos,
}

impl RecordBytes {
    fn bytes(&self) -> &[u8] {
        &self.buf.as_slice()[self.start..self.start + self.len]
    }
}

/// A chunk's records, each kept as its wire encoding: an answer is sent
/// by appending those bytes, and a reader decodes them
/// (`plinth_wire::FeedRecordRef`). The ranges name shared buffers, so
/// building or cutting a list copies no record.
#[derive(Clone, Default)]
pub struct FeedRecords {
    records: Vec<RecordBytes>,
}

impl FeedRecords {
    /// No records.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add the record encoded at `range` of `buf`, with the position after
    /// it. Panics if the range is not inside the buffer.
    pub fn push(&mut self, buf: &FeedBytes, range: std::ops::Range<usize>, after: FeedPos) {
        assert!(range.start <= range.end && range.end <= buf.as_slice().len(), "a record inside its buffer");
        self.records.push(RecordBytes { buf: buf.clone(), start: range.start, len: range.end - range.start, after });
    }

    /// Add record `i` of `other`, sharing its buffer: no record is
    /// copied. Panics if there is no such record.
    pub fn push_from(&mut self, other: &FeedRecords, i: usize) {
        self.records.push(other.records[i].clone());
    }

    /// Room for `n` more records, so pushing them does not allocate.
    pub fn reserve(&mut self, n: usize) {
        self.records.reserve(n);
    }

    /// Records held.
    pub fn len(&self) -> usize {
        self.records.len()
    }

    /// True if there is none.
    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    /// Each record's wire bytes, in order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = &[u8]> + '_ {
        self.records.iter().map(RecordBytes::bytes)
    }

    /// Each record's wire bytes and the position after it, in order.
    pub fn with_after(&self) -> impl ExactSizeIterator<Item = (&[u8], FeedPos)> + '_ {
        self.records.iter().map(|r| (r.bytes(), r.after))
    }

    /// The position after record `i`, if there is one.
    pub fn after(&self, i: usize) -> Option<FeedPos> {
        self.records.get(i).map(|r| r.after)
    }

    /// The position after the last record.
    pub fn last_after(&self) -> Option<FeedPos> {
        self.records.last().map(|r| r.after)
    }

    /// Keep the first `n` records.
    pub fn truncate(&mut self, n: usize) {
        self.records.truncate(n);
    }

    /// Bytes of every record's encoding.
    pub fn wire_len(&self) -> usize {
        self.records.iter().map(|r| r.len).sum()
    }
}

impl PartialEq for FeedRecords {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.with_after().zip(other.with_after()).all(|(a, b)| a == b)
    }
}

impl Eq for FeedRecords {}

impl std::fmt::Debug for FeedRecords {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.records.iter().map(|r| (r.after, r.len))).finish()
    }
}

/// What one group's feed answered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedChunk {
    /// The group asked for (`FeedPos::group` of the request).
    pub group: GroupId,
    /// Records after the position, in order.
    pub records: FeedRecords,
    /// Where to go on: after the last record, or later (records' segments
    /// may end without a record after the last one).
    pub next: FeedPos,
    /// Nothing more is written yet.
    pub at_end: bool,
}

/// A group whose feed went back: the history the reader followed lost
/// its records after `to`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FeedRewound {
    /// The group asked for.
    pub group: GroupId,
    /// Where to read on: the newest checkpoint still in the history, or the
    /// group's start (`FeedPos::start`) if none is.
    pub to: FeedPos,
}

/// A group whose history goes on in the one restored from its snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestoredFrom {
    /// The old group.
    pub group: GroupId,
    /// The restore point: the snapshot's index.
    pub at: LogIndex,
    /// The position after the last feed record or mark up to there
    /// (segment 0: none): a reader that has not read it is not done with
    /// the old group.
    pub end: FeedPos,
}

/// What a group's leader tells a feed relay (`CoreRequest::FeedInfo`), so
/// the relay serves positions from S3 under the same rules as the leader:
/// the group's history (`plinth_state::feed::FeedHistory`), how far it is
/// applied, and below which segment name S3 holds every segment.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FeedInfo {
    /// The group.
    pub group: GroupId,
    /// The leader's raft term: a later info of another term replaces this.
    pub term: u64,
    /// The leader's applied index.
    pub applied: LogIndex,
    /// The newest snapshot of this leadership verified in the leader's
    /// DC's S3 (0: none yet). A snapshot is uploaded only once every warm
    /// segment at or below its index is verified, so S3 holds every
    /// segment of the history named at or below it: a listing there
    /// misses none.
    pub stored: LogIndex,
    /// The raft term of each run of applied entries (batches and empty
    /// ones): (first index, term), in index order (`FeedHistory`).
    pub terms: Vec<(LogIndex, u64)>,
    /// The groups this one was restored from, oldest first.
    pub restored: Vec<RestoredFrom>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pos(offset: u64) -> FeedPos {
        FeedPos { offset, ..FeedPos::start(GroupId(1)) }
    }

    #[test]
    fn records_are_ranges_of_shared_bytes_cut_without_a_copy() {
        let buf = FeedBytes::new(vec![1, 2, 3, 4, 5]);
        let mut r = FeedRecords::new();
        assert!(r.is_empty() && r.last_after().is_none());
        r.push(&buf, 0..2, pos(10));
        r.push(&buf, 2..5, pos(20));
        assert_eq!((r.len(), r.wire_len(), r.last_after()), (2, 5, Some(pos(20))));
        assert_eq!(r.iter().collect::<Vec<_>>(), vec![&[1u8, 2][..], &[3, 4, 5][..]]);
        let other = FeedBytes::new(vec![9, 1, 2]);
        let mut same = FeedRecords::new();
        same.push(&other, 1..3, pos(10));
        assert_ne!(r, same, "another length");
        let mut shared = FeedRecords::new();
        shared.reserve(1);
        shared.push_from(&r, 1);
        assert_eq!((shared.wire_len(), shared.last_after()), (3, Some(pos(20))), "the second record, its buffer shared");
        r.truncate(1);
        assert_eq!(r, same, "equal by their bytes and positions, whatever buffer holds them");
        assert_eq!(format!("{buf:?}"), "FeedBytes(5 bytes)");
        assert!(buf.capacity() >= 5);
    }

    #[test]
    fn a_position_is_past_another_only_further_on_in_its_segment() {
        assert!(pos(20).is_past(&pos(10)));
        assert!(!pos(20).is_past(&pos(20)) && !pos(10).is_past(&pos(20)));
        assert!(!pos(20).is_past(&FeedPos { seg: LogIndex(1), ..pos(10) }), "another segment");
        assert!(!pos(20).is_past(&FeedPos { group: GroupId(2), ..pos(10) }), "another group");
        // Read up to a position: its step's record, and no other of the
        // step further on in the segment.
        let at = |seg, offset, last| FeedPos { seg: LogIndex(seg), last: FeedMark { index: LogIndex(last), term: 1 }, ..pos(offset) };
        assert!(at(5, 20, 7).has_read(&at(5, 20, 7)) && at(5, 30, 8).has_read(&at(5, 20, 7)));
        assert!(at(9, 0, 7).has_read(&at(5, 20, 7)), "moved on to a later segment");
        assert!(!at(5, 10, 7).has_read(&at(5, 20, 7)), "between two records of the step");
        assert!(!at(5, 20, 6).has_read(&at(7, 10, 7)) && !at(9, 0, 6).has_read(&at(7, 10, 7)));
        assert!(at(0, 0, 0).has_read(&FeedPos::default()), "a history without a record");
    }

    #[test]
    #[should_panic(expected = "a record inside its buffer")]
    fn a_record_past_its_buffer_is_refused() {
        FeedRecords::new().push(&FeedBytes::new(vec![1]), 0..2, pos(0));
    }
}
