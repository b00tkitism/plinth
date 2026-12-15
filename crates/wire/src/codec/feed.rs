//! The feed's client types (`plinth_core::feed`) and the `ReadFeed`
//! answer, which each engine's reply encoding carries as one of its arms
//! (`put_feed_answer`, `get_feed_answer`).

use super::{put_bytes, put_slice, DecodeError, Reader, Wire};
use plinth_core::feed::{FeedChunk, FeedFrom, FeedItem, FeedMark, FeedPos, FeedRecord, FeedRewound, FEED_CHECKPOINTS_MAX};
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

impl Wire for FeedChunk {
    fn encode(&self, out: &mut Vec<u8>) {
        self.group.encode(out);
        put_slice(out, &self.records);
        self.next.encode(out);
        self.at_end.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(FeedChunk { group: GroupId::decode(r)?, records: r.vec("FeedChunk.records", CLIENT_FRAME_MAX)?, next: FeedPos::decode(r)?, at_end: r.bool()? })
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    fn pos(g: u32, seg: u64) -> FeedPos {
        FeedPos { group: GroupId(g), seg: LogIndex(seg), offset: 40, last: FeedMark { index: LogIndex(seg + 2), term: 3 } }
    }

    /// `answer()` as the answer encoding of plinth 1.2.0 wrote it.
    const GOLDEN: &str = concat!(
        "0100000001000000010000000900000000000000020000000000000001010000",
        "0007000000000000002800000000000000090000000000000003000000000000",
        "0002000000020000000102020000000100000003000000000000000000000000",
        "0100000007000000000000002800000000000000090000000000000003000000",
        "0000000000020000000200000001040000000000000003000000000100000005",
        "0000000500000000000000000000000000000000000000000000000000000000",
        "00000000000000",
    );

    fn answer() -> FeedAnswer {
        let record = FeedRecord {
            mark: FeedMark { index: LogIndex(9), term: 2 },
            closing: true,
            after: pos(1, 7),
            items: vec![FeedItem { bytes: vec![1, 2], attached: vec![vec![3], vec![]] }, FeedItem { bytes: vec![], attached: vec![] }],
        };
        let chunk = FeedChunk { group: GroupId(1), records: vec![record], next: pos(1, 7), at_end: false };
        (vec![chunk], vec![(GroupId(2), Some(NodeId(4))), (GroupId(3), None)], vec![FeedRewound { group: GroupId(5), to: FeedPos::start(GroupId(5)) }])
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
