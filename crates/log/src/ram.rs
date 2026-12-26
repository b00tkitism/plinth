//! Entries held in RAM: the log tail, and entries fetched from disk for
//! raft's async `entries` path.

use prost::Message as _;
use raft::eraftpb::Entry;
use std::collections::{vec_deque, VecDeque};

/// Bookkeeping cost of one entry beyond its byte fields.
const ENTRY_OVERHEAD: usize = 64;

/// The tail's ring keeps at least this many slots; below it, shrinking is
/// not worth a reallocation.
const SHRINK_MIN_SLOTS: usize = 1024;

/// RAM cost of one entry.
pub(crate) fn entry_bytes(e: &Entry) -> usize {
    e.data.len() + e.context.len() + ENTRY_OVERHEAD
}

/// How many of `entries` raft's size rule takes (`util::limit_size`: whole
/// entries while their encoded sizes add up to at most `max`, and always at
/// least one).
pub(crate) fn limited_count<'a>(entries: impl Iterator<Item = &'a Entry>, max: Option<u64>) -> usize {
    let Some(max) = max else { return entries.count() };
    let mut size: u64 = 0;
    let mut n = 0;
    for e in entries {
        size = size.saturating_add(u64::try_from(e.encoded_len()).unwrap_or(u64::MAX));
        if n > 0 && size > max {
            break;
        }
        n += 1;
    }
    n
}

/// The entries [`limited_count`] takes, in one vector allocated at its
/// final size. Raft wants owned entries; their data is shared, not copied
/// (`Entry.data` is `Bytes`, vendor/raft-proto.md).
pub(crate) fn take_limited<'a, I>(entries: I, max: Option<u64>) -> Vec<Entry>
where
    I: Iterator<Item = &'a Entry> + Clone,
{
    let n = limited_count(entries.clone(), max);
    let mut out = Vec::with_capacity(n);
    out.extend(entries.take(n).cloned());
    out
}

/// Consecutive entries ending at the log's last index.
#[derive(Default)]
pub(crate) struct RamTail {
    entries: VecDeque<Entry>,
    bytes: usize,
}

impl RamTail {
    /// Index of the oldest entry held, if any.
    pub fn first_index(&self) -> Option<u64> {
        self.entries.front().map(|e| e.index)
    }

    /// Bytes held.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Append the next entry (callers keep indexes consecutive).
    pub fn push(&mut self, e: Entry) {
        self.bytes += entry_bytes(&e);
        self.entries.push_back(e);
    }

    /// Prepend consecutive entries immediately preceding `first_index()` (or
    /// filling an empty tail). Used during recovery to restore entries above a
    /// lowered applied floor.
    pub fn prepend(&mut self, entries: Vec<Entry>) {
        let Some(end) = entries.last().map(|e| e.index) else { return };
        if let Some(first) = self.first_index() {
            if end.saturating_add(1) != first {
                return;
            }
        }
        for e in entries.into_iter().rev() {
            self.bytes += entry_bytes(&e);
            self.entries.push_front(e);
        }
    }

    /// Drop entries `>= from`. If `from` is below the oldest entry the tail
    /// is emptied, so the tail always stays consecutive with the log end.
    pub fn truncate_from(&mut self, from: u64) {
        while self.entries.back().is_some_and(|e| e.index >= from) {
            if let Some(e) = self.entries.pop_back() {
                self.bytes -= entry_bytes(&e);
            }
        }
    }

    /// Drop entries `< below`.
    pub fn drop_below(&mut self, below: u64) {
        while self.entries.front().is_some_and(|e| e.index < below) {
            self.pop_front();
        }
        self.release_slots();
    }

    /// Drop everything, ring slots included.
    pub fn clear(&mut self) {
        self.entries = VecDeque::new();
        self.bytes = 0;
    }

    /// Evict the oldest entries while over `limit`, never one above `floor`.
    pub fn evict(&mut self, limit: usize, floor: u64) {
        while self.bytes > limit && self.entries.front().is_some_and(|e| e.index <= floor) {
            self.pop_front();
        }
        self.release_slots();
    }

    /// A burst (apply lag pins every entry above the floor) may have grown
    /// the ring far past what is held now. Once at most a quarter of the
    /// slots is used, shrink to twice what is held: each shrink follows at
    /// least as many pops as it copies, so it stays amortized O(1) per entry,
    /// and a steady tail never shrinks.
    fn release_slots(&mut self) {
        let len = self.entries.len();
        if self.entries.capacity() > SHRINK_MIN_SLOTS && self.entries.capacity() / 4 > len {
            self.entries.shrink_to(len.saturating_mul(2).max(SHRINK_MIN_SLOTS));
        }
    }

    /// Ring slots allocated (tests check they are given back).
    #[cfg(test)]
    pub fn slots(&self) -> usize {
        self.entries.capacity()
    }

    fn pop_front(&mut self) {
        if let Some(e) = self.entries.pop_front() {
            self.bytes -= entry_bytes(&e);
        }
    }

    /// Entries in `[low, high)` up to `max` encoded bytes (at least one),
    /// if `low` is held. Stops early at the end of the tail.
    pub fn slice(&self, low: u64, high: u64, max: Option<u64>) -> Option<Vec<Entry>> {
        Some(take_limited(self.range(low, high)?, max))
    }

    /// The held entries in `[low, high)`, if `low` is held (empty if `low`
    /// is past the tail). Stops early at the end of the tail.
    pub fn range(&self, low: u64, high: u64) -> Option<vec_deque::Iter<'_, Entry>> {
        let first = self.first_index()?;
        if low < first {
            return None;
        }
        let len = self.entries.len();
        let from = usize::try_from(low - first).unwrap_or(usize::MAX).min(len);
        let count = usize::try_from(high.saturating_sub(low)).unwrap_or(usize::MAX);
        Some(self.entries.range(from..from.saturating_add(count).min(len)))
    }
}

/// Runs of entries read from disk, oldest first, bounded by the limit
/// given to `insert` (a share of the log's RAM budget).
#[derive(Default)]
pub(crate) struct FetchCache {
    runs: VecDeque<Vec<Entry>>,
    bytes: usize,
}

impl FetchCache {
    /// Bytes held.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Keep a run (consecutive entries). The oldest runs are dropped to stay
    /// within `limit`; the new run is always kept, since raft is about to
    /// ask for it.
    pub fn insert(&mut self, run: Vec<Entry>, limit: usize) {
        if run.is_empty() {
            return;
        }
        self.bytes += run.iter().map(entry_bytes).sum::<usize>();
        self.runs.push_back(run);
        while self.bytes > limit && self.runs.len() > 1 {
            if let Some(old) = self.runs.pop_front() {
                self.bytes -= old.iter().map(entry_bytes).sum::<usize>();
            }
        }
    }

    /// Entries from `low` (held) to `high`, up to `max` bytes.
    pub fn slice(&self, low: u64, high: u64, max: Option<u64>) -> Option<Vec<Entry>> {
        // Newest first: a later fetch of the same range is the fresher copy.
        for run in self.runs.iter().rev() {
            let (Some(first), Some(last)) = (run.first(), run.last()) else { continue };
            if low < first.index || low > last.index {
                continue;
            }
            let skip = usize::try_from(low - first.index).ok()?;
            let count = usize::try_from(high.saturating_sub(low)).unwrap_or(usize::MAX);
            let held = run.get(skip..skip.saturating_add(count).min(run.len()))?;
            return Some(take_limited(held.iter(), max));
        }
        None
    }

    /// Drop cached entries `>= from` (they were replaced).
    pub fn truncate_from(&mut self, from: u64) {
        self.retain_each(|e| e.index < from);
    }

    /// Drop cached entries `< below` (compacted).
    pub fn drop_below(&mut self, below: u64) {
        self.retain_each(|e| e.index >= below);
    }

    /// Drop everything.
    pub fn clear(&mut self) {
        self.runs.clear();
        self.bytes = 0;
    }

    /// Keep only entries matching `keep`. The predicates used keep a prefix
    /// or a suffix of each run, so runs stay consecutive.
    fn retain_each(&mut self, keep: impl Fn(&Entry) -> bool) {
        for run in self.runs.iter_mut() {
            run.retain(|e| keep(e));
        }
        self.runs.retain(|run| !run.is_empty());
        self.bytes = self.runs.iter().flatten().map(entry_bytes).sum();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(index: u64, len: usize) -> Entry {
        Entry { index, term: 1, data: vec![0; len].into(), ..Entry::default() }
    }

    fn tail(from: u64, to: u64) -> RamTail {
        let mut t = RamTail::default();
        for i in from..=to {
            t.push(entry(i, 10));
        }
        t
    }

    fn indexes(v: &[Entry]) -> Vec<u64> {
        v.iter().map(|e| e.index).collect()
    }

    #[test]
    fn slice_respects_range_and_size() {
        let t = tail(5, 9);
        assert_eq!(t.slice(4, 6, None), None);
        assert_eq!(indexes(&t.slice(6, 8, None).unwrap()), vec![6, 7]);
        assert_eq!(indexes(&t.slice(6, 100, None).unwrap()), vec![6, 7, 8, 9]);
        // Size limit still returns at least one entry.
        assert_eq!(indexes(&t.slice(6, 9, Some(0)).unwrap()), vec![6]);
        assert!(t.slice(10, 11, None).unwrap().is_empty());
        assert_eq!(RamTail::default().slice(1, 2, None), None);
    }

    #[test]
    fn take_limited_matches_raft_rule() {
        let es = [entry(1, 10), entry(2, 10), entry(3, 10)];
        let one = u64::try_from(es[0].encoded_len()).unwrap();
        assert_eq!(take_limited(es.iter(), Some(one * 2)).len(), 2);
        assert_eq!(take_limited(es.iter(), Some(one * 2 - 1)).len(), 1);
        assert_eq!(take_limited(es.iter(), Some(0)).len(), 1);
        assert_eq!(take_limited(es.iter(), None).len(), 3);
        assert!(take_limited([].iter(), Some(1)).is_empty());
        assert!(take_limited([].iter(), None).is_empty());
        assert_eq!(take_limited(es.iter(), None), es.to_vec());
    }

    #[test]
    fn limited_count_is_what_take_limited_takes() {
        let es = [entry(1, 10), entry(2, 30), entry(3, 10)];
        let size = |n: usize| es[..n].iter().map(|e| u64::try_from(e.encoded_len()).unwrap()).sum::<u64>();
        assert_eq!(limited_count(es.iter(), Some(size(2))), 2);
        assert_eq!(limited_count(es.iter(), Some(size(2) - 1)), 1);
        assert_eq!(limited_count(es.iter(), Some(size(3))), 3);
        assert_eq!(limited_count(es.iter(), Some(u64::MAX)), 3);
        assert_eq!(limited_count(es.iter(), None), 3);
        assert_eq!(limited_count([].iter(), Some(0)), 0);
        for max in [0, size(1), size(2), size(3)] {
            assert_eq!(take_limited(es.iter(), Some(max)).len(), limited_count(es.iter(), Some(max)));
        }
    }

    #[test]
    fn range_clamps_to_the_tail() {
        let t = tail(5, 9);
        assert!(t.range(4, 6).is_none());
        assert_eq!(t.range(6, 8).unwrap().map(|e| e.index).collect::<Vec<_>>(), vec![6, 7]);
        assert_eq!(t.range(8, u64::MAX).unwrap().map(|e| e.index).collect::<Vec<_>>(), vec![8, 9]);
        assert_eq!(t.range(10, 11).unwrap().count(), 0);
        assert_eq!(t.range(100, 101).unwrap().count(), 0);
        assert_eq!(t.range(7, 7).unwrap().count(), 0);
        assert_eq!(t.range(7, 3).unwrap().count(), 0);
        assert!(RamTail::default().range(1, 2).is_none());
    }

    #[test]
    fn truncate_drop_clear_keep_bytes_right() {
        let mut t = tail(1, 10);
        let per = entry_bytes(&entry(1, 10));
        assert_eq!(t.bytes(), per * 10);
        t.truncate_from(8);
        assert_eq!(t.bytes(), per * 7);
        t.drop_below(3);
        assert_eq!(t.first_index(), Some(3));
        assert_eq!(t.bytes(), per * 5);
        t.truncate_from(1);
        assert_eq!(t.first_index(), None);
        assert_eq!(t.bytes(), 0);
        let mut t = tail(1, 3);
        t.clear();
        assert_eq!(t.bytes(), 0);
    }

    #[test]
    fn evict_stops_at_limit_and_floor() {
        let per = entry_bytes(&entry(1, 10));
        let mut t = tail(1, 10);
        t.evict(per * 4, 3);
        assert_eq!(t.first_index(), Some(4));
        t.evict(per * 4, 100);
        assert_eq!(t.first_index(), Some(7));
        t.evict(0, 6);
        assert_eq!(t.first_index(), Some(7));
    }

    #[test]
    fn evict_gives_ring_slots_back_after_a_burst() {
        // Small rings are left alone.
        let mut t = tail(1, 10);
        let slots = t.slots();
        t.evict(0, 5);
        assert_eq!(t.slots(), slots);
        // A pinned burst grows the ring; once evicted, the slots go back.
        let mut t = tail(1, 20_000);
        assert!(t.slots() >= 20_000);
        t.evict(0, 9_000);
        // 11 000 of >= 20 000 slots still used: no shrink yet.
        assert!(t.slots() >= 20_000);
        t.evict(0, 19_990);
        assert_eq!(t.first_index(), Some(19_991));
        assert!(t.slots() < 2 * SHRINK_MIN_SLOTS, "{}", t.slots());
        // The held entries are unchanged.
        assert_eq!(indexes(&t.slice(19_991, 20_001, None).unwrap()), (19_991..=20_000).collect::<Vec<_>>());
        assert_eq!(t.bytes(), 10 * entry_bytes(&entry(1, 10)));
        t.clear();
        assert_eq!(t.slots(), 0);
    }

    #[test]
    fn fetch_cache_serves_runs_and_bounds_memory() {
        let mut c = FetchCache::default();
        let limit = 1000;
        c.insert(Vec::new(), limit);
        assert_eq!(c.bytes(), 0);
        c.insert(vec![entry(1, 10), entry(2, 10)], limit);
        assert_eq!(indexes(&c.slice(2, 10, None).unwrap()), vec![2]);
        assert_eq!(c.slice(3, 4, None), None);
        // A second small run fits beside the first.
        c.insert(vec![entry(5, 10)], limit);
        assert!(c.slice(1, 2, None).is_some());
        c.insert(vec![entry(10, limit)], limit);
        // The older run was dropped, the new one kept although it is over budget.
        assert_eq!(c.slice(1, 2, None), None);
        assert!(c.slice(10, 11, None).is_some());
    }

    #[test]
    fn fetch_cache_truncate_and_drop() {
        let mut c = FetchCache::default();
        c.insert(vec![entry(1, 1), entry(2, 1), entry(3, 1)], usize::MAX);
        c.truncate_from(3);
        assert_eq!(c.slice(3, 4, None), None);
        c.drop_below(2);
        assert_eq!(c.slice(1, 2, None), None);
        assert_eq!(indexes(&c.slice(2, 3, None).unwrap()), vec![2]);
        assert_eq!(c.bytes(), entry_bytes(&entry(2, 1)));
        c.clear();
        assert_eq!(c.bytes(), 0);
    }
}
