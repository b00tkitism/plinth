//! The applied-change feed, as a client reads it (`CoreRequest::ReadFeed`).
//!
//! A group's engine writes *feed records* into its warm segments at each
//! slice step (`plinth_state::feed`). A record holds entries: opaque
//! engine bytes, each with *attachments*, byte ranges of the segment's
//! earlier records. A reader keeps its own *position* per group and asks
//! the group's leader for what follows it; the engine keeps no state per
//! reader.

use crate::{GroupId, LogIndex};

/// Most checkpoints one position travels with.
pub const FEED_CHECKPOINTS_MAX: usize = 8;
/// Longest wait of a `ReadFeed` with nothing to answer.
pub const FEED_WAIT_MS_MAX: u32 = 10_000;

/// The log entry whose apply wrote a feed record: `(0, 0)` before the
/// first record. Two histories of a group that agree on it agree on every
/// record up to it (raft's log matching).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FeedMark {
    /// Log index.
    pub index: LogIndex,
    /// Raft term.
    pub term: u64,
}

/// Where a reader is in a group's feed. Opaque to the reader: it stores
/// the value and sends it back.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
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

/// What one group's feed answered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedChunk {
    /// The group asked for (`FeedPos::group` of the request).
    pub group: GroupId,
    /// Records after the position, in order.
    pub records: Vec<FeedRecord>,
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
