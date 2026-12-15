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

use plinth_core::feed::{FeedPos, FeedRecords};
use std::collections::VecDeque;

/// Most spans one group keeps: lookups walk them.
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
    /// The leader had nothing more written.
    pub at_end: bool,
}

/// What the cache holds after a position.
#[derive(Debug, PartialEq, Eq)]
pub enum Hit {
    /// Records after it (at most the budget, the first always; none if the
    /// leader moved the reader on without one), the position after them,
    /// and whether that is the end the leader had.
    Records(FeedRecords, FeedPos, bool),
    /// It is the end of what the leader had written when last asked.
    AtEnd,
}

/// One group's spans, oldest first, at most `limit` bytes of records.
pub struct Cache {
    spans: VecDeque<Span>,
    bytes: usize,
    limit: usize,
}

impl Cache {
    /// An empty cache that keeps at most `limit` bytes of records.
    pub fn new(limit: usize) -> Self {
        Self { spans: VecDeque::new(), bytes: 0, limit }
    }

    /// Bytes of records held.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Spans held.
    pub fn len(&self) -> usize {
        self.spans.len()
    }

    /// True if nothing is held.
    pub fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }

    /// Forget everything (the history may have changed).
    pub fn clear(&mut self) {
        self.spans.clear();
        self.bytes = 0;
    }

    /// Keep a leader answer. A span for the same position replaces the
    /// older one (a later answer at the end may hold more). The oldest
    /// spans go first past the byte limit or `SPANS_MAX`.
    pub fn insert(&mut self, span: Span) {
        if let Some(i) = self.spans.iter().position(|s| s.from == span.from) {
            let old = self.spans.remove(i).expect("found");
            self.bytes -= old.records.wire_len();
        }
        self.bytes += span.records.wire_len();
        self.spans.push_back(span);
        while self.bytes > self.limit || self.spans.len() > SPANS_MAX {
            let Some(old) = self.spans.pop_front() else { break };
            self.bytes -= old.records.wire_len();
        }
    }

    /// The span and record index where `pos` stands: before record `i` of
    /// the span (`i == len`: at its end).
    fn find(&self, pos: &FeedPos) -> Option<(usize, usize)> {
        // Newest first: the newest answer at a position knows most.
        for (s, span) in self.spans.iter().enumerate().rev() {
            if span.from == *pos {
                return Some((s, 0));
            }
            if let Some(i) = span.records.with_after().position(|(_, after)| after == *pos) {
                return Some((s, i + 1));
            }
        }
        None
    }

    /// The span asked at `pos`, if any.
    fn span_at(&self, pos: &FeedPos) -> Option<usize> {
        self.spans.iter().rposition(|s| s.from == *pos)
    }

    /// The records after `pos`, at most `budget` bytes of them (the first
    /// always), walking from span to span. `None` if the cache does not
    /// know the position.
    pub fn after(&self, pos: &FeedPos, budget: usize) -> Option<Hit> {
        let (mut s, mut i) = self.find(pos)?;
        let mut out = FeedRecords::new();
        let mut used = 0usize;
        let mut next = *pos;
        loop {
            let span = &self.spans[s];
            out.reserve(span.records.len() - i);
            for (k, (bytes, after)) in span.records.with_after().enumerate().skip(i) {
                if !out.is_empty() && used + bytes.len() > budget {
                    return Some(Hit::Records(out, next, false));
                }
                used += bytes.len();
                out.push_from(&span.records, k);
                next = after;
            }
            // The whole span is taken: go on where the leader said.
            next = span.next;
            match self.span_at(&span.next).filter(|&n| n != s) {
                Some(n) => (s, i) = (n, 0),
                None if out.is_empty() && next == *pos => return span.at_end.then_some(Hit::AtEnd),
                // No records, but the leader moved the reader on (past
                // other records, or to the next group of a restore).
                None => return Some(Hit::Records(out, next, span.at_end)),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::feed::{FeedBytes, FeedMark};
    use plinth_core::{GroupId, LogIndex};

    fn pos(offset: u64) -> FeedPos {
        FeedPos { group: GroupId(1), seg: LogIndex(5), offset, last: FeedMark { index: LogIndex(offset), term: 1 } }
    }

    /// A span at `from` with records of `sizes` bytes, each ending 10
    /// further on.
    fn span(from: u64, sizes: &[usize], next: u64, at_end: bool) -> Span {
        let buf = FeedBytes::new(vec![7; sizes.iter().sum()]);
        let mut records = FeedRecords::new();
        let (mut at, mut off) = (0, from);
        for &n in sizes {
            off += 10;
            records.push(&buf, at..at + n, pos(off));
            at += n;
        }
        Span { from: pos(from), records, next: pos(next), at_end }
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
        assert!(matches!(all, Hit::Records(_, next, true) if next == pos(35)), "to the newest end known");
        assert_eq!(afters(&c.after(&pos(10), 100).unwrap()), vec![20, 35], "after a record");
        assert_eq!(afters(&c.after(&pos(20), 100).unwrap()), vec![35], "between records: the span's next goes on");
        assert_eq!(c.after(&pos(35), 100), Some(Hit::AtEnd), "the end the leader had");
        assert_eq!(c.after(&pos(15), 100), None, "inside a record: never the cache's");
        let other_mark = FeedPos { last: FeedMark { index: LogIndex(10), term: 2 }, ..pos(10) };
        assert_eq!(c.after(&other_mark, 100), None, "the same offset under another mark is another history");
        let Some(Hit::Records(r, next, end)) = c.after(&pos(0), 4) else { panic!() };
        assert_eq!((r.len(), next, end), (1, pos(10), false), "cut to the budget, the first record always");
    }

    #[test]
    fn a_span_not_at_the_end_whose_next_is_unknown_ends_the_walk() {
        let mut c = Cache::new(1 << 20);
        c.insert(span(0, &[], 40, false));
        assert_eq!(c.after(&pos(0), 100), Some(Hit::Records(FeedRecords::new(), pos(40), false)), "no records, moved on as the leader said");
        c.insert(span(50, &[2], 60, false));
        let Some(Hit::Records(_, next, end)) = c.after(&pos(50), 100) else { panic!() };
        assert_eq!((next, end), (pos(60), false));
        // An empty span that goes on elsewhere is walked through.
        c.insert(span(40, &[], 50, false));
        assert_eq!(afters(&c.after(&pos(0), 100).unwrap()), vec![60]);
    }

    #[test]
    fn spans_are_bounded_by_bytes_and_count_and_replaced_by_position() {
        let mut c = Cache::new(10);
        c.insert(span(0, &[6], 10, false));
        c.insert(span(0, &[4], 10, false));
        assert_eq!((c.len(), c.bytes()), (1, 4), "the newer answer at a position replaces the older");
        c.insert(span(10, &[6], 20, false));
        c.insert(span(20, &[5], 30, false));
        assert_eq!((c.len(), c.bytes()), (1, 5), "the oldest go first");
        let mut many = Cache::new(usize::MAX);
        for i in 0..SPANS_MAX as u64 + 5 {
            many.insert(span(i * 100, &[1], i * 100 + 10, false));
        }
        assert_eq!(many.len(), SPANS_MAX);
        many.clear();
        assert!(many.is_empty() && many.bytes() == 0);
    }
}
