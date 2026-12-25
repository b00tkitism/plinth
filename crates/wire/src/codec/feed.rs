//! The feed's client types (`plinth_core::feed`) and the `ReadFeed`
//! answer, which each engine's reply encoding carries as one of its arms
//! (`put_feed_answer`, `get_feed_answer`).

use super::{put_bytes, put_len, put_slice, DecodeError, Reader, Wire};
use plinth_core::feed::{FeedBytes, FeedChunk, FeedFrom, FeedInfo, FeedItem, FeedMark, FeedPos, FeedRecord, FeedRecords, FeedRewound, RestoredFrom, FEED_CHECKPOINTS_MAX};
use plinth_core::limits::{CLIENT_FRAME_MAX, SUBSCRIBE_GROUPS_MAX};
use plinth_core::{GroupId, LogIndex, NodeId};

impl Wire for FeedMark {
    fn encode(&self, out: &mut Vec<u8>) {
        self.index.encode(out);
        self.term.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(FeedMark { index: LogIndex::decode(r)?, term: r.u64()? })
    }
}

impl Wire for FeedPos {
    fn encode(&self, out: &mut Vec<u8>) {
        self.group.encode(out);
        self.seg.encode(out);
        self.offset.encode(out);
        self.last.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(FeedPos { group: GroupId::decode(r)?, seg: LogIndex::decode(r)?, offset: r.u64()?, last: FeedMark::decode(r)? })
    }
}

impl Wire for FeedFrom {
    fn encode(&self, out: &mut Vec<u8>) {
        self.pos.encode(out);
        put_slice(out, &self.checkpoints);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(FeedFrom { pos: FeedPos::decode(r)?, checkpoints: r.vec("FeedFrom.checkpoints", FEED_CHECKPOINTS_MAX)? })
    }
}

impl Wire for FeedItem {
    fn encode(&self, out: &mut Vec<u8>) {
        put_bytes(out, &self.bytes);
        out.extend_from_slice(&u32::try_from(self.attached.len()).unwrap_or(u32::MAX).to_le_bytes());
        for a in &self.attached {
            put_bytes(out, a);
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let bytes = r.bytes("FeedItem.bytes", CLIENT_FRAME_MAX)?;
        let n = r.count("FeedItem.attached", CLIENT_FRAME_MAX)?;
        // Each attachment takes at least its length: the input bounds `n`.
        let mut attached = Vec::with_capacity(n.min(r.remaining() / 4));
        for _ in 0..n {
            attached.push(r.bytes("FeedItem.attached", CLIENT_FRAME_MAX)?);
        }
        Ok(FeedItem { bytes, attached })
    }
}

impl Wire for FeedRecord {
    fn encode(&self, out: &mut Vec<u8>) {
        self.mark.encode(out);
        self.closing.encode(out);
        self.after.encode(out);
        put_slice(out, &self.items);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(FeedRecord { mark: FeedMark::decode(r)?, closing: r.bool()?, after: FeedPos::decode(r)?, items: r.vec("FeedRecord.items", CLIENT_FRAME_MAX)? })
    }
}

/// A chunk's records go out as their wire bytes, appended as they are:
/// the same bytes as encoding each `FeedRecord`. Decoding walks each
/// record once to check it and find its end, then keeps the records in one
/// buffer (`FeedRecords`).
impl Wire for FeedChunk {
    fn encode(&self, out: &mut Vec<u8>) {
        self.group.encode(out);
        put_len(out, self.records.len());
        for r in self.records.iter() {
            out.extend_from_slice(r);
        }
        self.next.encode(out);
        self.at_end.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let group = GroupId::decode(r)?;
        let n = r.count("FeedChunk.records", CLIENT_FRAME_MAX)?;
        let start = r.pos;
        let mut ends = Vec::with_capacity(n.min(r.remaining() / RECORD_HEAD_BYTES));
        for _ in 0..n {
            let after = FeedRecordRef::read(r)?.after;
            ends.push((r.pos - start, after));
        }
        let mut bytes = plinth_core::buf::take(r.pos - start);
        bytes.extend_from_slice(&r.buf[start..r.pos]);
        let buf = FeedBytes::new(bytes);
        let mut records = FeedRecords::new();
        let mut from = 0;
        for (end, after) in ends {
            records.push(&buf, from..end, after);
            from = end;
        }
        Ok(FeedChunk { group, records, next: FeedPos::decode(r)?, at_end: r.bool()? })
    }
}

/// Bytes of a record's fixed part on the wire: mark, closing flag, the
/// position after it and its item count.
pub const RECORD_HEAD_BYTES: usize = 16 + 1 + POS_BYTES + 4;
/// Bytes of a `FeedPos` on the wire.
const POS_BYTES: usize = 8 + 8 + 8 + 16;

/// A feed record read in place from its wire bytes: its fixed part, and
/// its items still in the buffer (`items`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FeedRecordRef<'a> {
    /// The log entry whose apply wrote it.
    pub mark: FeedMark,
    /// It closed its segment: `after` is a checkpoint to keep.
    pub closing: bool,
    /// The position after it.
    pub after: FeedPos,
    count: usize,
    items: &'a [u8],
}

/// One item of a `FeedRecordRef`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FeedItemRef<'a> {
    /// The engine's bytes.
    pub bytes: &'a [u8],
    count: usize,
    attached: &'a [u8],
}

impl<'a> FeedRecordRef<'a> {
    /// The record whose wire bytes are exactly `bytes`.
    pub fn parse(bytes: &'a [u8]) -> Result<Self, DecodeError> {
        let mut r = Reader::new(bytes);
        let rec = Self::read(&mut r)?;
        r.finish()?;
        Ok(rec)
    }

    /// Read one record at `r`, checking every item.
    fn read(r: &mut Reader<'a>) -> Result<Self, DecodeError> {
        let (mark, closing, after) = (FeedMark::decode(r)?, r.bool()?, FeedPos::decode(r)?);
        let count = r.count("FeedRecord.items", CLIENT_FRAME_MAX)?;
        let start = r.pos;
        for _ in 0..count {
            FeedItemRef::read(r)?;
        }
        Ok(Self { mark, closing, after, count, items: &r.buf[start..r.pos] })
    }

    /// Its items, in the engine's order.
    pub fn items(&self) -> impl ExactSizeIterator<Item = FeedItemRef<'a>> + 'a {
        let mut r = Reader::new(self.items);
        // Checked when the record was read.
        (0..self.count).map(move |_| FeedItemRef::read(&mut r).unwrap_or(FeedItemRef { bytes: &[], count: 0, attached: &[] }))
    }

    /// The record as owned values.
    pub fn to_record(&self) -> FeedRecord {
        let items = self.items().map(|i| FeedItem { bytes: i.bytes.to_vec(), attached: i.attached().map(<[u8]>::to_vec).collect() }).collect();
        FeedRecord { mark: self.mark, closing: self.closing, after: self.after, items }
    }
}

impl<'a> FeedItemRef<'a> {
    fn read(r: &mut Reader<'a>) -> Result<Self, DecodeError> {
        let bytes = r.byte_slice("FeedItem.bytes", CLIENT_FRAME_MAX)?;
        let count = r.count("FeedItem.attached", CLIENT_FRAME_MAX)?;
        let start = r.pos;
        for _ in 0..count {
            r.byte_slice("FeedItem.attached", CLIENT_FRAME_MAX)?;
        }
        Ok(Self { bytes, count, attached: &r.buf[start..r.pos] })
    }

    /// The bytes of each attachment, in the entry's order.
    pub fn attached(&self) -> impl ExactSizeIterator<Item = &'a [u8]> + 'a {
        let mut r = Reader::new(self.attached);
        // Checked when the item was read.
        (0..self.count).map(move |_| r.byte_slice("FeedItem.attached", CLIENT_FRAME_MAX).unwrap_or(&[]))
    }
}

/// `records` as one chunk's records (`FeedRecords`), each encoded.
pub fn feed_records(records: &[FeedRecord]) -> FeedRecords {
    let mut bytes = Vec::new();
    let mut ends = Vec::with_capacity(records.len());
    for r in records {
        r.encode(&mut bytes);
        ends.push((bytes.len(), r.after));
    }
    let buf = FeedBytes::new(bytes);
    let mut out = FeedRecords::new();
    let mut from = 0;
    for (end, after) in ends {
        out.push(&buf, from..end, after);
        from = end;
    }
    out
}

/// A chunk's records decoded as owned values.
pub fn decode_records(records: &FeedRecords) -> Result<Vec<FeedRecord>, DecodeError> {
    records.iter().map(|b| FeedRecordRef::parse(b).map(|r| r.to_record())).collect()
}

impl Wire for FeedRewound {
    fn encode(&self, out: &mut Vec<u8>) {
        self.group.encode(out);
        self.to.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(FeedRewound { group: GroupId::decode(r)?, to: FeedPos::decode(r)? })
    }
}

/// The parts of a `CoreAnswer::Feed`.
pub type FeedAnswer = (Vec<FeedChunk>, Vec<(GroupId, Option<NodeId>)>, Vec<FeedRewound>);

/// Encode a `CoreAnswer::Feed`'s fields (no tag: the engine's reply
/// encoding puts its own first).
pub fn put_feed_answer(out: &mut Vec<u8>, chunks: &[FeedChunk], not_leader: &[(GroupId, Option<NodeId>)], rewound: &[FeedRewound]) {
    put_slice(out, chunks);
    put_slice(out, not_leader);
    put_slice(out, rewound);
}

/// Decode a `CoreAnswer::Feed`'s fields (`put_feed_answer`).
pub fn get_feed_answer(r: &mut Reader<'_>) -> Result<FeedAnswer, DecodeError> {
    Ok((
        r.vec("Feed.chunks", SUBSCRIBE_GROUPS_MAX)?,
        r.vec("Feed.not_leader", SUBSCRIBE_GROUPS_MAX)?,
        r.vec("Feed.rewound", SUBSCRIBE_GROUPS_MAX)?,
    ))
}

/// Most history entries (terms, restores) one `FeedInfo` carries: far
/// above a group's elections and restores, and within a reply frame.
pub const FEED_INFO_ENTRIES_MAX: usize = 1 << 18;

impl Wire for RestoredFrom {
    fn encode(&self, out: &mut Vec<u8>) {
        self.group.encode(out);
        self.at.encode(out);
        self.end.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(RestoredFrom { group: GroupId::decode(r)?, at: LogIndex::decode(r)?, end: FeedPos::decode(r)? })
    }
}

impl Wire for FeedInfo {
    fn encode(&self, out: &mut Vec<u8>) {
        self.group.encode(out);
        self.term.encode(out);
        self.applied.encode(out);
        self.stored.encode(out);
        put_slice(out, &self.terms);
        put_slice(out, &self.restored);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(FeedInfo {
            group: GroupId::decode(r)?,
            term: r.u64()?,
            applied: LogIndex::decode(r)?,
            stored: LogIndex::decode(r)?,
            terms: r.vec("FeedInfo.terms", FEED_INFO_ENTRIES_MAX)?,
            restored: r.vec("FeedInfo.restored", FEED_INFO_ENTRIES_MAX)?,
        })
    }
}

/// The parts of a `CoreAnswer::FeedInfo`.
pub type FeedInfoAnswer = (Vec<FeedInfo>, Vec<(GroupId, Option<NodeId>)>);

/// Encode a `CoreAnswer::FeedInfo`'s fields (no tag: the engine's reply
/// encoding puts its own first).
pub fn put_feed_info_answer(out: &mut Vec<u8>, infos: &[FeedInfo], not_leader: &[(GroupId, Option<NodeId>)]) {
    put_slice(out, infos);
    put_slice(out, not_leader);
}

/// Decode a `CoreAnswer::FeedInfo`'s fields (`put_feed_info_answer`).
pub fn get_feed_info_answer(r: &mut Reader<'_>) -> Result<FeedInfoAnswer, DecodeError> {
    Ok((r.vec("FeedInfo.infos", SUBSCRIBE_GROUPS_MAX)?, r.vec("FeedInfo.not_leader", SUBSCRIBE_GROUPS_MAX)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pos(g: u64, seg: u64) -> FeedPos {
        FeedPos { group: GroupId(g), seg: LogIndex(seg), offset: 40, last: FeedMark { index: LogIndex(seg + 2), term: 3 } }
    }

    /// `answer()` as the answer encoding wrote it since group ids became
    /// u64 (plinth 1.2.0 wrote them as u32).
    const GOLDEN: &str = concat!(
        "0100000001000000000000000100000009000000000000000200000000000000",
        "0101000000000000000700000000000000280000000000000009000000000000",
        "0003000000000000000200000002000000010202000000010000000300000000",
        "0000000000000000010000000000000007000000000000002800000000000000",
        "0900000000000000030000000000000000020000000200000000000000010400",
        "0000000000000300000000000000000100000005000000000000000500000000",
        "0000000000000000000000000000000000000000000000000000000000000000",
        "000000",
    );

    fn answer() -> FeedAnswer {
        let record = FeedRecord {
            mark: FeedMark { index: LogIndex(9), term: 2 },
            closing: true,
            after: pos(1, 7),
            items: vec![FeedItem { bytes: vec![1, 2], attached: vec![vec![3], vec![]] }, FeedItem { bytes: vec![], attached: vec![] }],
        };
        let chunk = FeedChunk { group: GroupId(1), records: feed_records(&[record]), next: pos(1, 7), at_end: false };
        (vec![chunk], vec![(GroupId(2), Some(NodeId(4))), (GroupId(3), None)], vec![FeedRewound { group: GroupId(5), to: FeedPos::start(GroupId(5)) }])
    }

    #[test]
    fn a_feed_info_answer_round_trips() {
        let info = FeedInfo {
            group: GroupId(2),
            term: 7,
            applied: LogIndex(90),
            stored: LogIndex(60),
            terms: vec![(LogIndex(1), 1), (LogIndex(40), 7)],
            restored: vec![RestoredFrom { group: GroupId(1), at: LogIndex(33), end: pos(1, 30) }],
        };
        let not_leader = vec![(GroupId(3), Some(NodeId(1)))];
        let mut out = Vec::new();
        put_feed_info_answer(&mut out, std::slice::from_ref(&info), &not_leader);
        let mut r = Reader::new(&out);
        assert_eq!(get_feed_info_answer(&mut r), Ok((vec![info], not_leader)));
        assert_eq!(r.remaining(), 0);
        for cut in 0..out.len() {
            assert!(get_feed_info_answer(&mut Reader::new(&out[..cut])).is_err(), "cut at {cut}");
        }
    }

    #[test]
    fn a_feed_answer_round_trips() {
        let (c, n, w) = answer();
        let mut out = Vec::new();
        put_feed_answer(&mut out, &c, &n, &w);
        let mut r = Reader::new(&out);
        assert_eq!(get_feed_answer(&mut r), Ok((c, n, w)));
        assert_eq!(r.remaining(), 0);
        // Cut anywhere: refused, never a panic.
        for cut in 0..out.len() {
            assert!(get_feed_answer(&mut Reader::new(&out[..cut])).is_err(), "cut at {cut}");
        }
    }

    /// The answer's bytes, pinned: readers decode exactly these.
    #[test]
    fn a_feed_answer_keeps_its_wire_bytes() {
        let (c, n, w) = answer();
        let mut out = Vec::new();
        put_feed_answer(&mut out, &c, &n, &w);
        let hex: String = out.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(hex, GOLDEN);
    }

    #[test]
    fn a_record_reads_in_place_as_its_owned_form() {
        let (c, _, _) = answer();
        let bytes: Vec<u8> = c[0].records.iter().next().unwrap().to_vec();
        let rec = FeedRecordRef::parse(&bytes).unwrap();
        assert_eq!(rec.items().len(), 2);
        let first = rec.items().next().unwrap();
        assert_eq!((first.bytes, first.attached().collect::<Vec<_>>()), (&[1u8, 2][..], vec![&[3u8][..], &[][..]]));
        assert_eq!(decode_records(&c[0].records).unwrap(), vec![rec.to_record()]);
        assert_eq!(FeedRecordRef::parse(&bytes[..bytes.len() - 1]), Err(DecodeError::Truncated));
        let mut longer = bytes.clone();
        longer.push(0);
        assert!(FeedRecordRef::parse(&longer).is_err(), "bytes past the record");
        let empty = FeedRecord { mark: FeedMark::default(), closing: false, after: pos(1, 1), items: vec![] };
        assert_eq!(feed_records(&[empty]).wire_len(), RECORD_HEAD_BYTES);
    }

    #[test]
    fn huge_counts_are_refused_without_allocating_them() {
        let mut out = Vec::new();
        put_bytes(&mut out, &[]);
        out.extend_from_slice(&u32::MAX.to_le_bytes());
        assert!(FeedItem::decode(&mut Reader::new(&out)).is_err());
        let from = FeedFrom { pos: pos(1, 1), checkpoints: vec![pos(1, 1); FEED_CHECKPOINTS_MAX + 1] };
        let mut out = Vec::new();
        from.encode(&mut out);
        assert_eq!(FeedFrom::decode(&mut Reader::new(&out)), Err(DecodeError::TooLong { what: "FeedFrom.checkpoints" }));
    }
}
