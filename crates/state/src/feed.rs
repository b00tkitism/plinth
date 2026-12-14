//! Feed records: what an engine tells readers outside the group about one
//! segment-write step (a `Slice`, a `Freeze`, the closing slice before a
//! snapshot).
//!
//! During a step the engine calls `SegmentWriter::feed` any number of
//! times, after the records it wants to point at. Each call is one *entry*:
//! opaque engine bytes and a list of *attachments*, byte ranges of records
//! already in the segment. At the end of the step the shell appends one
//! framed record holding every entry of the step:
//!
//! ```text
//! [u8 REC_FEED][u8 flags][u64 index][u64 term][u32 entries]
//!   per entry: [u32 attachments][(u64 offset, u32 len)...][u32 n][n engine bytes]
//! ```
//!
//! `index` and `term` are those of the log entry whose apply wrote the
//! step. `FEED_CLOSING` marks a step that closed the segment: readers keep
//! such records as checkpoints. A step without entries writes no record.
//!
//! The record is part of the step's append, so it is durable exactly when
//! the step's other records are, and a replay writes it byte for byte.

use plinth_core::LogIndex;
use plinth_wire::DecodeError;

use crate::codec::{one_record, put_u32, put_u64, put_u8, Dec, FRAME_HEADER};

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
}

/// The entries of one step, gathered until the step ends. The buffer is
/// lent by the group's shell to each step's writer, so a step allocates
/// nothing once the buffer has grown to its working size.
#[derive(Debug, Default)]
pub struct FeedBuf {
    /// The encoded entries.
    pub(crate) bytes: Vec<u8>,
    /// Entries in `bytes`.
    pub(crate) entries: u32,
    /// False: the group's feed is off and `feed` calls are dropped.
    pub(crate) on: bool,
}

impl FeedBuf {
    /// An empty buffer, on or off.
    pub(crate) fn new(on: bool) -> Self {
        Self { bytes: Vec::new(), entries: 0, on }
    }

    /// Append one entry. `end` is the segment's length as it stands: every
    /// attachment must lie before it.
    pub(crate) fn push(&mut self, end: u64, attach: &[(u64, u32)], bytes: &[u8]) -> Result<(), FeedError> {
        if !self.on {
            return Ok(());
        }
        if let Some(&(offset, len)) = attach.iter().find(|&&(offset, len)| !fits(offset, len, end)) {
            return Err(FeedError::OutOfSegment { offset, len });
        }
        let out = &mut self.bytes;
        put_u32(out, count(attach.len()));
        for &(offset, len) in attach {
            put_u64(out, offset);
            put_u32(out, len);
        }
        put_u32(out, count(bytes.len()));
        out.extend_from_slice(bytes);
        self.entries = self.entries.saturating_add(1);
        Ok(())
    }

    /// Write the step's record payload into `out` (tag first) and empty
    /// the buffer, keeping its capacity.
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

    /// Bytes the step's record payload would take.
    pub(crate) fn payload_len(&self) -> usize {
        FEED_HEAD_BYTES + self.bytes.len()
    }

    /// Forget the entries, keeping the capacity.
    pub(crate) fn clear(&mut self) {
        self.bytes.clear();
        self.entries = 0;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::put_record;

    fn buf_with(entries: &[(&[(u64, u32)], &[u8])], end: u64) -> FeedBuf {
        let mut b = FeedBuf::new(true);
        for (attach, bytes) in entries {
            b.push(end, attach, bytes).unwrap();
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
        let got: Vec<(Vec<(u64, u32)>, &[u8])> = f.entries.iter().map(|e| (e.attach.clone(), e.bytes)).collect();
        assert_eq!(got, vec![(vec![(10, 4), (20, 2)], &b"one"[..]), (vec![], &b""[..]), (vec![(30, 1)], &b"three"[..])]);
    }

    #[test]
    fn attachments_must_lie_inside_the_segment_before_the_record() {
        let mut b = FeedBuf::new(true);
        assert_eq!(b.push(40, &[(36, 4)], b"x"), Ok(()), "ends at the segment's end");
        assert_eq!(b.push(40, &[(36, 5)], b"x"), Err(FeedError::OutOfSegment { offset: 36, len: 5 }), "past the end");
        assert_eq!(b.push(40, &[(1, 0)], b"x"), Err(FeedError::OutOfSegment { offset: 1, len: 0 }), "empty");
        assert_eq!(b.push(40, &[(u64::MAX, 2)], b"x"), Err(FeedError::OutOfSegment { offset: u64::MAX, len: 2 }), "overflow");
        assert_eq!(b.entries, 1, "a refused call adds nothing");
        // A reader refuses an attachment past the record's own offset.
        let mut payload = Vec::new();
        b.drain_into(&mut payload, LogIndex(1), 1, false);
        assert!(decode_feed(&payload, 40).is_ok());
        assert_eq!(decode_feed(&payload, 39), Err(DecodeError::Invalid("feed attachment out of its segment")));
    }

    #[test]
    fn a_feed_that_is_off_keeps_nothing() {
        let mut b = FeedBuf::new(false);
        assert_eq!(b.push(0, &[(99, 9)], b"dropped, unchecked"), Ok(()));
        assert!(!b.has_entries() && b.bytes.is_empty());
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
}
