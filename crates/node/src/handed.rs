//! Committed entries raft handed out in its Readies, held for the
//! leader's apply so they are not cloned a second time from the log.

use raft::eraftpb::Entry;
use std::collections::VecDeque;

/// Most bytes of entry data held; past it the rest is fetched from the log.
const HANDED_BYTES_MAX: usize = 8 << 20;

/// Held committed entries: contiguous, at most `max` (`HANDED_BYTES_MAX`)
/// bytes of data.
#[derive(Debug)]
pub(crate) struct Handed {
    entries: VecDeque<Entry>,
    bytes: usize,
    max: usize,
}

impl Default for Handed {
    fn default() -> Self {
        Handed { entries: VecDeque::new(), bytes: 0, max: HANDED_BYTES_MAX }
    }
}

impl Handed {
    /// Hold at most `max` bytes (tests: a backlog past the bound).
    #[cfg(test)]
    pub(crate) fn set_max(&mut self, max: usize) {
        self.max = max;
    }

    /// Keep the entries of a Ready that continue what is held (or start
    /// at `next_apply`, the next entry to apply) and fit the bound; the
    /// others are fetched from the log when apply gets there.
    pub(crate) fn offer(&mut self, entries: Vec<Entry>, next_apply: u64) {
        for e in entries {
            let next = self.entries.back().map_or(next_apply, |b| b.index + 1);
            if e.index != next || self.bytes + e.data.len() > self.max {
                continue;
            }
            self.bytes += e.data.len();
            self.entries.push_back(e);
        }
    }

    /// Entry `next_apply` if it is held and at most `limit`; held entries
    /// below it (applied from the log meanwhile) are dropped.
    pub(crate) fn take(&mut self, next_apply: u64, limit: u64) -> Option<Entry> {
        while let Some(front) = self.entries.front() {
            if front.index > next_apply || front.index > limit {
                return None;
            }
            let e = self.entries.pop_front()?;
            self.bytes -= e.data.len();
            if e.index == next_apply {
                return Some(e);
            }
        }
        None
    }

    /// Put back the entry just taken (`take`), when apply deferred it.
    pub(crate) fn put_back(&mut self, e: Entry) {
        debug_assert!(self.entries.front().is_none_or(|f| e.index + 1 == f.index));
        self.bytes += e.data.len();
        self.entries.push_front(e);
    }

    /// Bytes of entry data held.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn e(index: u64, len: usize) -> Entry {
        Entry { index, term: 1, data: vec![0; len].into(), ..Default::default() }
    }

    fn indexes(h: &Handed) -> Vec<u64> {
        h.entries.iter().map(|e| e.index).collect()
    }

    #[test]
    fn keeps_only_what_continues_from_the_next_apply() {
        let mut h = Handed::default();
        // Not starting at the next entry to apply: fetched from the log.
        h.offer(vec![e(5, 1), e(6, 1)], 4);
        assert!(indexes(&h).is_empty());
        h.offer(vec![e(4, 1), e(5, 2)], 4);
        h.offer(vec![e(6, 3)], 4);
        // A gap after the held ones is not kept.
        h.offer(vec![e(8, 1)], 4);
        assert_eq!((indexes(&h), h.bytes()), (vec![4, 5, 6], 6));
    }

    #[test]
    fn stops_at_the_byte_bound() {
        let mut h = Handed::default();
        h.offer(vec![e(1, HANDED_BYTES_MAX - 1), e(2, 2), e(3, 1)], 1);
        // 2 does not fit; 3 no longer continues.
        assert_eq!((indexes(&h), h.bytes()), (vec![1], HANDED_BYTES_MAX - 1));
    }

    #[test]
    fn takes_the_next_entry_within_the_limit() {
        let mut h = Handed::default();
        h.offer(vec![e(3, 1), e(4, 1), e(5, 1), e(6, 1)], 3);
        assert_eq!(h.take(3, 2).map(|e| e.index), None, "beyond the limit");
        assert_eq!(h.take(3, 9).map(|e| e.index), Some(3));
        // 4 was applied from the log meanwhile: dropped on the way to 5.
        assert_eq!(h.take(5, 9).map(|e| e.index), Some(5));
        assert_eq!(h.take(9, 9).map(|e| e.index), None, "6 dropped, 9 not held");
        assert_eq!((indexes(&h), h.bytes()), (vec![], 0));
        h.offer(vec![e(7, 1)], 7);
        assert_eq!(h.take(6, 9).map(|e| e.index), None, "7 is ahead of the next apply");
        assert_eq!(indexes(&h), vec![7]);
    }

    #[test]
    fn put_back_restores_deferred_entry_and_bytes() {
        let mut h = Handed::default();
        h.offer(vec![e(3, 2), e(4, 3)], 3);
        let taken = h.take(3, 9).expect("entry 3");
        assert_eq!((indexes(&h), h.bytes()), (vec![4], 3));
        h.put_back(taken);
        assert_eq!((indexes(&h), h.bytes()), (vec![3, 4], 5));
        assert_eq!(h.take(3, 9).map(|e| e.index), Some(3));
    }
}
