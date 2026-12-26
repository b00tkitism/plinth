//! A group's recent records, as its leader answered the relay: *spans*,
//! each the answer to one position (`Span::from`), kept as the leader sent
//! them (ranges of the answer's buffers, `FeedRecords`), so serving one
//! to a consumer copies no record.
//!
//! A consumer's position is served from a span only if it is exactly a
//! position the leader gave: the span's own, the position after one of
//! its records, or its `next`, where the span asked at that position goes
//! on. A position anywhere else (a cut the leader never made here) is not
//! the cache's. Every record of a span lies on the history the leader
//! held when it answered; the relay drops a group's spans whenever that
//! may have changed (`Cache::clear`).

use plinth_core::feed::{FeedMark, FeedPos, FeedRecords};
use plinth_core::{GroupId, LogIndex};
use std::collections::{BTreeMap, VecDeque};

/// Most spans one group keeps.
pub const SPANS_MAX: usize = 256;

/// One leader answer for a position.
#[derive(Clone, Debug)]
pub struct Span {
    /// The position asked.
    pub from: FeedPos,
    /// The records after it.
    pub records: FeedRecords,
    /// Where the leader said to go on.
    pub next: FeedPos,
    /// `next` was the end of what the leader had written: known to the
    /// consumer asks up to this number, which had come before the leader was
    /// asked. (0: there was more. Asks are numbered from 1.)
    pub at_end: u64,
}

impl Span {
    /// See [`Cache::held`]. (A record is a range of a buffer and a position.)
    pub fn held(&self) -> usize {
        const SPAN: usize = 2 * std::mem::size_of::<(Key, Span)>();
        const RECORD: usize = std::mem::size_of::<(FeedPos, [usize; 3])>();
        SPAN + self.records.len() * RECORD + self.records.wire_len()
    }
}

/// What the cache holds after a position.
#[derive(Debug, PartialEq, Eq)]
pub enum Hit {
    /// Records after it (at most the budget, the first always; none if the
    /// leader moved the reader on without one), the position after them,
    /// and to which asks that is the end (`Span::at_end`).
    Records(FeedRecords, FeedPos, u64),
    /// It is the end of what the leader had written when last asked.
    AtEnd,
}

/// A position as the index orders it: by group, segment and offset (the
/// order of the records' positions in a span), then mark.
pub(crate) type Key = (GroupId, LogIndex, u64, FeedMark);

pub(crate) fn key(p: &FeedPos) -> Key {
    (p.group, p.seg, p.offset, p.last)
}

/// One group's spans, oldest first, at most `limit` bytes of records,
/// indexed by the position each was asked at.
pub struct Cache {
    spans: VecDeque<Span>,
    /// The number of the first span (spans are numbered as they come).
    first: u64,
    /// The live spans by position asked; a span replaced by a newer one
    /// at its position is out of the index, its records dropped.
    by_from: BTreeMap<Key, u64>,
    bytes: usize,
    limit: usize,
}

impl Cache {
    /// An empty cache that keeps at most `limit` bytes of records.
    pub fn new(limit: usize) -> Self {
        Self { spans: VecDeque::new(), first: 0, by_from: BTreeMap::new(), bytes: 0, limit }
    }

    /// Bytes of records held.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// About the memory held: the records, and what a span and a record take
    /// beside them.
    pub fn held(&self) -> usize {
        self.spans.iter().map(Span::held).sum()
    }

    /// Spans held (replaced ones too, until they are the oldest).
    pub fn len(&self) -> usize {
        self.spans.len()
    }

    /// True if nothing is held.
    pub fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }

    /// Forget everything (the history may have changed).
    pub fn clear(&mut self) {
        self.first += self.spans.len() as u64;
        self.spans.clear();
        self.by_from.clear();
        self.bytes = 0;
    }

    /// Keep a leader answer. A span for the same position replaces the
    /// older one (a later answer at the end may hold more). The oldest
    /// spans go first past the byte limit or `SPANS_MAX`, but never the
    /// newest: the parts waiting for this answer are served from it (the
    /// limit is passed by at most one answer).
    pub fn insert(&mut self, span: Span) {
        let n = self.first + self.spans.len() as u64;
        if let Some(old) = self.by_from.insert(key(&span.from), n) {
            let old = &mut self.spans[(old - self.first) as usize];
            self.bytes -= old.records.wire_len();
            old.records = FeedRecords::new();
        }
        self.bytes += span.records.wire_len();
        self.spans.push_back(span);
        while (self.bytes > self.limit || self.spans.len() > SPANS_MAX) && self.spans.len() > 1 {
            let Some(old) = self.spans.pop_front() else { break };
            let k = key(&old.from);
            if self.by_from.get(&k) == Some(&self.first) {
                self.by_from.remove(&k);
            }
            self.first += 1;
            self.bytes -= old.records.wire_len();
        }
    }

    /// The span and record index where `pos` stands: before record `i` of
    /// the span (`i == len`: at its end). A span asked at `pos` first;
    /// else the spans asked before it in its group, nearest first, each
    /// searched by position (its records' positions rise).
    fn find(&self, pos: &FeedPos) -> Option<(usize, usize)> {
        let at = key(pos);
        if let Some(n) = self.by_from.get(&at) {
            return Some(((n - self.first) as usize, 0));
        }
        let lower = (pos.group, LogIndex(0), 0, FeedMark::default());
        for (_, n) in self.by_from.range(lower..at).rev() {
            let s = (n - self.first) as usize;
            let records = &self.spans[s].records;
            let i = partition_point(records.len(), |i| records.after(i).is_some_and(|a| (a.seg, a.offset) < (pos.seg, pos.offset)));
            if records.after(i) == Some(*pos) {
                return Some((s, i + 1));
            }
        }
        None
    }

    /// The live span asked at `pos`, if any.
    fn span_at(&self, pos: &FeedPos) -> Option<usize> {
        self.by_from.get(&key(pos)).map(|n| (n - self.first) as usize)
    }

    /// The records after `pos`, at most `budget` bytes of them (the first
    /// always), walking from span to span. `None` if the cache does not
    /// know the position, or not where it leads.
    pub fn after(&self, pos: &FeedPos, budget: usize) -> Option<Hit> {
        let (mut s, mut i) = self.find(pos)?;
        let mut out = FeedRecords::new();
        let mut used = 0usize;
        let mut next = *pos;
        for _ in 0..self.spans.len() {
            let span = &self.spans[s];
            out.reserve(span.records.len() - i);
            for (k, (bytes, after)) in span.records.with_after().enumerate().skip(i) {
                if !out.is_empty() && used + bytes.len() > budget {
                    return Some(Hit::Records(out, next, 0));
                }
                used += bytes.len();
                out.push_from(&span.records, k);
                next = after;
            }
            // The whole span is taken: go on where the leader said. Do not
            // chain across a restore group boundary: a chunk carries one
            // group's records (`pos.group`).
            next = span.next;
            let next_span = if span.next.group == pos.group { self.span_at(&span.next).filter(|&n| n != s) } else { None };
            match next_span {
                Some(n) => (s, i) = (n, 0),
                None if out.is_empty() && next == *pos => return (span.at_end > 0).then_some(Hit::AtEnd),
                // No records, but the leader moved the reader on (past
                // other records, or to the next group of a restore).
                None => return Some(Hit::Records(out, next, span.at_end)),
            }
        }
        // Every span passed and none ended the walk: answers of different
        // times that lead in a circle. The leader tells where to go on.
        (!out.is_empty()).then_some(Hit::Records(out, next, 0))
    }
}

/// The first index in `0..len` for which `before` is false (`before` is
/// true for a prefix).
fn partition_point(len: usize, before: impl Fn(usize) -> bool) -> usize {
    let (mut lo, mut hi) = (0, len);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if before(mid) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::feed::{FeedBytes, FeedMark};
    use plinth_core::{GroupId, LogIndex};

    fn pos(offset: u64) -> FeedPos {
        FeedPos { group: GroupId(1), seg: LogIndex(5), offset, last: FeedMark { index: LogIndex(offset), term: 1 } }
    }

    const ASKS: u64 = 9;

    /// A span at `from` with records of `sizes` bytes, each ending 10
    /// further on; `at_end`: for the asks up to `ASKS`.
    fn span(from: u64, sizes: &[usize], next: u64, at_end: bool) -> Span {
        let buf = FeedBytes::new(vec![7; sizes.iter().sum()]);
        let mut records = FeedRecords::new();
        let (mut at, mut off) = (0, from);
        for &n in sizes {
            off += 10;
            records.push(&buf, at..at + n, pos(off));
            at += n;
        }
        Span { from: pos(from), records, next: pos(next), at_end: if at_end { ASKS } else { 0 } }
    }

    fn afters(hit: &Hit) -> Vec<u64> {
        match hit {
            Hit::Records(r, _, _) => r.with_after().map(|(_, a)| a.offset).collect(),
            Hit::AtEnd => Vec::new(),
        }
    }

    #[test]
    fn a_position_the_leader_gave_is_served_across_spans_and_others_are_not() {
        let mut c = Cache::new(1 << 20);
        c.insert(span(0, &[3, 3], 25, false));
        c.insert(span(25, &[4], 35, true));
        let all = c.after(&pos(0), 100).unwrap();
        assert_eq!(afters(&all), vec![10, 20, 35]);
        assert!(matches!(all, Hit::Records(_, next, ASKS) if next == pos(35)), "to the newest end known");
        assert_eq!(afters(&c.after(&pos(10), 100).unwrap()), vec![20, 35], "after a record");
        assert_eq!(afters(&c.after(&pos(20), 100).unwrap()), vec![35], "between records: the span's next goes on");
        assert_eq!(c.after(&pos(35), 100), Some(Hit::AtEnd), "the end the leader had");
        assert_eq!(c.after(&pos(15), 100), None, "inside a record: never the cache's");
        let other_mark = FeedPos { last: FeedMark { index: LogIndex(10), term: 2 }, ..pos(10) };
        assert_eq!(c.after(&other_mark, 100), None, "the same offset under another mark is another history");
        let Some(Hit::Records(r, next, end)) = c.after(&pos(0), 4) else { panic!() };
        assert_eq!((r.len(), next, end), (1, pos(10), 0), "cut to the budget, the first record always");
    }

    #[test]
    fn a_span_not_at_the_end_whose_next_is_unknown_ends_the_walk() {
        let mut c = Cache::new(1 << 20);
        c.insert(span(0, &[], 40, false));
        assert_eq!(c.after(&pos(0), 100), Some(Hit::Records(FeedRecords::new(), pos(40), 0)), "no records, moved on as the leader said");
        c.insert(span(50, &[2], 60, false));
        let Some(Hit::Records(_, next, end)) = c.after(&pos(50), 100) else { panic!() };
        assert_eq!((next, end), (pos(60), 0));
        // An empty span that goes on elsewhere is walked through.
        c.insert(span(40, &[], 50, false));
        assert_eq!(afters(&c.after(&pos(0), 100).unwrap()), vec![60]);
    }

    #[test]
    fn answers_that_lead_in_a_circle_end_the_walk() {
        let mut c = Cache::new(1 << 20);
        c.insert(span(0, &[], 10, false));
        c.insert(span(10, &[], 20, false));
        c.insert(span(20, &[], 0, false));
        for at in [0, 10, 20] {
            assert_eq!(c.after(&pos(at), 100), None, "nothing to say at {at}: the leader is asked again");
        }
        // Records on the way into it are served.
        c.insert(span(50, &[2], 0, false));
        let Some(Hit::Records(r, _, end)) = c.after(&pos(50), 100) else { panic!() };
        assert_eq!((r.len(), end), (1, 0));
    }

    #[test]
    fn a_position_inside_any_of_many_spans_is_found_by_the_index() {
        let mut c = Cache::new(usize::MAX);
        // A chain of spans, each of three records 10 apart.
        for i in 0..SPANS_MAX as u64 {
            c.insert(span(i * 30, &[1, 1, 1], i * 30 + 30, false));
        }
        for at in [0, 10, 20, 30, 1_000 * 3 / 10 * 10, 30 * 255 + 20] {
            let hit = c.after(&pos(at), 1).unwrap();
            assert_eq!(afters(&hit), vec![at + 10], "at {at}");
        }
        assert_eq!(c.after(&pos(5), 1), None, "between records");
        assert_eq!(c.after(&pos(30 * 256 + 10), 1), None, "past every span");
        // One more: the oldest goes, and its positions with it.
        c.insert(span(30 * 256, &[1], 30 * 256 + 10, true));
        assert_eq!(c.after(&pos(10), 1), None);
        assert_eq!(afters(&c.after(&pos(40), 1).unwrap()), vec![50]);
        c.clear();
        assert_eq!(c.after(&pos(40), 1), None);
    }

    #[test]
    fn spans_are_bounded_by_bytes_and_count_and_replaced_by_position() {
        let mut c = Cache::new(10);
        c.insert(span(0, &[6], 10, false));
        c.insert(span(0, &[4], 10, false));
        assert_eq!((c.len(), c.bytes()), (2, 4), "the newer answer at a position replaces the older (its records go at once)");
        assert_eq!(afters(&c.after(&pos(0), 100).unwrap()), vec![10]);
        c.insert(span(10, &[6], 20, false));
        c.insert(span(20, &[5], 30, false));
        assert_eq!((c.len(), c.bytes()), (1, 5), "the oldest go first");
        c.insert(span(30, &[20], 40, false));
        assert_eq!((c.len(), c.bytes()), (1, 20), "the newest stays, even past the limit");
        let mut many = Cache::new(usize::MAX);
        for i in 0..SPANS_MAX as u64 + 5 {
            many.insert(span(i * 100, &[1], i * 100 + 10, false));
        }
        assert_eq!(many.len(), SPANS_MAX);
        many.clear();
        assert!(many.is_empty() && many.bytes() == 0);
    }

    #[test]
    fn cache_after_stops_at_restore_group_boundary() {
        let pos_in = |group: u64, offset: u64| FeedPos {
            group: GroupId(group),
            seg: LogIndex(5),
            offset,
            last: FeedMark { index: LogIndex(offset), term: 1 },
        };
        let mut c = Cache::new(1 << 20);
        let buf1 = FeedBytes::new(vec![1; 4]);
        let mut r1 = FeedRecords::new();
        r1.push(&buf1, 0..4, pos_in(1, 10));
        let hop = pos_in(2, 0);
        // G1 span ending in a restore hop to G2.
        c.insert(Span { from: pos_in(1, 0), records: r1.clone(), next: hop, at_end: 0 });
        // Empty G1 span hopping straight to G2.
        c.insert(Span { from: pos_in(1, 20), records: FeedRecords::new(), next: hop, at_end: 0 });
        // G2 span starting at the restore hop inside the same shared cache.
        let buf2 = FeedBytes::new(vec![2; 5]);
        let mut r2 = FeedRecords::new();
        r2.push(&buf2, 0..5, pos_in(2, 10));
        c.insert(Span { from: hop, records: r2.clone(), next: pos_in(2, 10), at_end: ASKS });

        // Asking for G1 must stop at the restore hop and never fold G2 records into G1.
        assert_eq!(c.after(&pos_in(1, 0), 100), Some(Hit::Records(r1, hop, 0)));
        assert_eq!(c.after(&pos_in(1, 20), 100), Some(Hit::Records(FeedRecords::new(), hop, 0)));
        // Asking for G2 at the hop then serves G2's records.
        assert_eq!(c.after(&hop, 100), Some(Hit::Records(r2, pos_in(2, 10), ASKS)));
    }
}
