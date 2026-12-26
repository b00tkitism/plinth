//! The logical state of one member's log, as recovery and the live write
//! path both build it: index range, terms, the sparse disk index, hard
//! state, conf history, snapshot marker and applied floor.
//!
//! It holds no entry data (see `ram.rs`) and does no IO.

use crate::SnapshotMarker;
use raft::eraftpb::{ConfState, Entry, HardState};

/// A new disk index point at least every this many bytes of entry records,
/// so a disk read never scans more than about this much to find an entry.
pub(crate) const INDEX_STRIDE: u64 = 1 << 20;

/// Entries from `index` on are found in segment `seg` from byte `offset`,
/// up to the next point (see `LogState::region`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Point {
    /// First entry index this point serves.
    pub index: u64,
    /// Segment name (its first index).
    pub seg: u64,
    /// Byte offset of an `ENTRIES` record holding `index`.
    pub offset: u64,
}

/// Where an `ENTRIES` record lives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Location {
    /// Segment name.
    pub seg: u64,
    /// Record offset in the segment.
    pub offset: u64,
    /// Record length in bytes (header included).
    pub len: u64,
}

/// What applying an `ENTRIES` record did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Appended {
    /// Entries before this position of the record were below `first` and
    /// were skipped.
    pub skip: usize,
    /// If set, entries from this index were replaced (divergent tail).
    pub truncated_from: Option<u64>,
}

/// The log's logical state.
#[derive(Clone, Debug)]
pub(crate) struct LogState {
    /// First index available through `entries`.
    pub first: u64,
    /// Last index (`first - 1` when empty).
    pub last: u64,
    /// Term of `first - 1` (kept for raft's matching after compaction).
    pub prev_term: u64,
    /// Term runs `(start index, term)`, ascending, covering `[first, last]`.
    /// Terms change rarely, so this is tiny even for a long log.
    terms: Vec<(u64, u64)>,
    /// Sparse disk index, ascending by index and by file position.
    pub points: Vec<Point>,
    /// Bytes of entry records since the last point.
    since_point: u64,
    /// Raft hard state.
    pub hard: HardState,
    /// Conf-state history `(index, conf)`, ascending by index.
    pub confs: Vec<(u64, ConfState)>,
    /// Snapshot marker served to lagging followers.
    pub marker: Option<SnapshotMarker>,
    /// A committed trim not done yet: the entries below the index are to
    /// go, and the marker then becomes [`LogState::marker`].
    pub owed: Option<(u64, SnapshotMarker)>,
    /// Raft's applied index as last reported (RAM floor).
    pub applied: u64,
    /// The machine boot the log was last opened in (0 = none recorded,
    /// `BOOT_CUT` = cut at damage since, `BOOT_JOINED` = joined empty).
    pub boot: u64,
    /// Every write since was synced before it was reported persisted.
    pub synced: bool,
    /// The group was made for one voter and never had more: nobody else has
    /// what is here. A log says so in each segment (`Record::Synced`).
    pub only_copy: bool,
}

impl Default for LogState {
    fn default() -> Self {
        Self {
            first: 1,
            last: 0,
            prev_term: 0,
            terms: Vec::new(),
            points: Vec::new(),
            since_point: 0,
            hard: HardState::default(),
            confs: Vec::new(),
            marker: None,
            owed: None,
            applied: 0,
            boot: 0,
            synced: false,
            only_copy: false,
        }
    }
}

/// Whether a group with the members `conf` has one voter.
pub(crate) fn one_voter(conf: &ConfState) -> bool {
    conf.voters.len() == 1 && conf.voters_outgoing.is_empty()
}

/// Why `term_of` has no answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TermError {
    /// Below `first - 1`.
    Compacted,
    /// Above `last`.
    Unavailable,
}

impl LogState {
    /// Term of entry `idx`, valid for `[first - 1, last]`.
    pub fn term_of(&self, idx: u64) -> Result<u64, TermError> {
        if idx > self.last {
            return Err(TermError::Unavailable);
        }
        if idx.checked_add(1) == Some(self.first) {
            return Ok(self.prev_term);
        }
        if idx < self.first {
            return Err(TermError::Compacted);
        }
        // The last run starting at or before idx.
        let at = self.terms.partition_point(|(start, _)| *start <= idx);
        match at.checked_sub(1).and_then(|i| self.terms.get(i)) {
            Some((_, term)) => Ok(*term),
            // Every index in [first, last] is covered by a run; reaching
            // this means the table is broken, which callers treat as missing.
            None => Err(TermError::Unavailable),
        }
    }

    /// Apply an `ENTRIES` record of `entries` starting at `start`, written
    /// at `loc`. Errors only on a gap after `last` (a broken log).
    pub fn apply_entries(&mut self, start: u64, entries: &[Entry], loc: Location) -> Result<Appended, String> {
        let n = u64::try_from(entries.len()).map_err(|_| "too many entries".to_string())?;
        if n == 0 {
            return Ok(Appended { skip: 0, truncated_from: None });
        }
        if start > self.last.saturating_add(1) {
            return Err(format!("entries start at {start}, after last index {}", self.last));
        }
        let end = start.checked_add(n - 1).ok_or_else(|| "entry index overflows".to_string())?;
        // Entries below `first` were compacted away; raft never resends
        // them (live writes refuse it), but recovery may read such a record.
        // It is newer than the BEGIN that set `first`: a divergent overwrite
        // written into a segment named above its start, whose older
        // neighbours a compaction later removed. Like any record, it
        // replaces every entry from its start on, and it holds the current
        // term of `first - 1` if it reaches that far.
        if start < self.first {
            let at = usize::try_from(self.first - 1 - start).ok();
            if let Some(e) = at.and_then(|i| entries.get(i)) {
                self.prev_term = e.term;
            }
        }
        let skip = self.first.saturating_sub(start);
        if skip >= n {
            let truncated_from = (self.first <= self.last).then_some(self.first);
            if let Some(from) = truncated_from {
                self.truncate_from(from);
            }
            return Ok(Appended { skip: entries.len(), truncated_from });
        }
        let from = start + skip;
        let truncated_from = if from <= self.last { Some(from) } else { None };
        if truncated_from.is_some() {
            self.truncate_from(from);
        }
        let skip = usize::try_from(skip).map_err(|_| "skip overflows".to_string())?;
        for e in &entries[skip..] {
            if self.terms.last().map(|(_, t)| *t) != Some(e.term) {
                self.terms.push((e.index, e.term));
            }
        }
        let need_point = truncated_from.is_some()
            || self.since_point >= INDEX_STRIDE
            || self.points.last().is_none_or(|p| p.seg != loc.seg);
        if need_point {
            self.points.push(Point { index: from, seg: loc.seg, offset: loc.offset });
            self.since_point = 0;
        }
        self.since_point = self.since_point.saturating_add(loc.len);
        self.last = end;
        Ok(Appended { skip, truncated_from })
    }

    /// Drop entries `>= from` (a divergent tail).
    fn truncate_from(&mut self, from: u64) {
        self.last = from - 1;
        while self.terms.last().is_some_and(|(start, _)| *start >= from) {
            self.terms.pop();
        }
        // A point at or above `from` would send reads to the replaced data.
        while self.points.last().is_some_and(|p| p.index >= from) {
            self.points.pop();
        }
    }

    /// Apply a received snapshot: every entry is dropped and the log
    /// restarts after `index` (as raft-rs's `MemStorage::apply_snapshot`).
    pub fn apply_snapshot(&mut self, index: u64, term: u64, conf: ConfState, marker: SnapshotMarker) {
        self.first = index.saturating_add(1);
        self.last = index;
        self.prev_term = term;
        self.terms.clear();
        self.points.clear();
        self.since_point = 0;
        self.hard.term = self.hard.term.max(term);
        self.hard.commit = self.hard.commit.max(index);
        self.apply_conf(index, conf);
        self.marker = Some(marker);
        self.owed = None;
        self.prune_confs();
    }

    /// Entries below `index` are gone; `term` is the term of `index - 1`.
    /// Returns false (and changes nothing) if `index` is not above `first`.
    pub fn apply_compact(&mut self, index: u64, term: u64) -> bool {
        if index <= self.first {
            return false;
        }
        if index > self.last.saturating_add(1) {
            // Never written by the log (compact clamps); treat a record
            // like this as "everything up to last is gone".
            let last_term = self.term_of(self.last).unwrap_or(term);
            self.first = self.last.saturating_add(1);
            self.prev_term = last_term;
        } else {
            self.first = index;
            self.prev_term = term;
        }
        // Keep the run covering `first` and everything after it.
        let keep_runs = self.terms.partition_point(|(start, _)| *start <= self.first).saturating_sub(1);
        self.terms.drain(..keep_runs);
        // Keep the point whose region holds `first` and everything after it.
        let keep_points = self.points.partition_point(|p| p.index <= self.first).saturating_sub(1);
        self.points.drain(..keep_points);
        self.owed.take_if(|(below, _)| *below <= self.first);
        self.prune_confs();
        true
    }

    /// The first segment's `BEGIN` sets the base of a recovered log; later
    /// ones must continue it exactly (a missing middle part is corruption).
    pub fn apply_begin(&mut self, index: u64, term: u64, first_segment: bool) -> Result<(), String> {
        if index == 0 {
            return Err("segment begins at index 0".to_string());
        }
        if first_segment {
            self.first = index;
            self.last = index - 1;
            self.prev_term = term;
            self.terms.clear();
            self.points.clear();
            self.since_point = 0;
            return Ok(());
        }
        if !self.continued_by(index, term) {
            return Err(format!("segment begins at {index} after term {term}, the log ends at {}", self.last));
        }
        Ok(())
    }

    /// Whether a segment that begins at `index` after term `term` goes on
    /// where the log ends.
    pub fn continued_by(&self, index: u64, term: u64) -> bool {
        self.last.checked_add(1) == Some(index) && self.term_of(self.last).is_ok_and(|t| t == term)
    }

    /// Whether raft can start from what the log holds: the members are
    /// known and the commit index is inside the log.
    pub fn can_start(&self) -> bool {
        !self.confs.is_empty() && self.hard.commit <= self.last && self.hard.commit.saturating_add(1) >= self.first
    }

    /// Record the configuration in effect from `index`.
    pub fn apply_conf(&mut self, index: u64, conf: ConfState) {
        // Conf changes are applied in index order; a lower index can only
        // come after a snapshot reset, which replaces the later history.
        while self.confs.last().is_some_and(|(i, _)| *i >= index) {
            self.confs.pop();
        }
        self.only_copy &= one_voter(&conf);
        self.confs.push((index, conf));
        self.prune_confs();
    }

    /// Set the snapshot marker (history at or above it must be kept).
    pub fn set_marker(&mut self, marker: SnapshotMarker) {
        self.marker = Some(marker);
        self.prune_confs();
    }

    /// The entries below `below` are to go, and `marker` comes with that;
    /// takes back what was owed before.
    pub fn owe_trim(&mut self, below: u64, marker: SnapshotMarker) {
        self.owed = (below > self.first).then_some((below, marker));
    }

    /// Take back what was committed above `index` (`RaftLog::lower_floors`):
    /// the commit index, the applied floor, the configuration changes, an
    /// owed trim whose snapshot holds the lost entries, and a snapshot marker
    /// above `index`.
    pub fn lower(&mut self, index: u64) {
        self.hard.commit = self.hard.commit.min(index);
        self.applied = self.applied.min(index);
        let keep = self.confs.partition_point(|(i, _)| *i <= index);
        self.confs.truncate(keep.max(1));
        self.owed.take_if(|(_, marker)| marker.index.0 > index);
        self.marker.take_if(|m| m.index.0 > index);
    }

    /// The configuration in effect at `index`.
    pub fn conf_at(&self, index: u64) -> Option<&ConfState> {
        let at = self.confs.partition_point(|(i, _)| *i <= index);
        at.checked_sub(1).and_then(|i| self.confs.get(i)).map(|(_, c)| c)
    }

    /// The newest configuration (what `initial_state` reports).
    pub fn latest_conf(&self) -> ConfState {
        self.confs.last().map(|(_, c)| c.clone()).unwrap_or_default()
    }

    /// Drop history nobody can ask for: keep the newest configuration at
    /// or below the lowest index still served (the marker or `first - 1`)
    /// and everything after it. Bounded by the number of conf changes
    /// since the last compaction.
    fn prune_confs(&mut self) {
        let mut floor = self.first.saturating_sub(1);
        if let Some(m) = &self.marker {
            floor = floor.min(m.index.0);
        }
        let keep = self.confs.partition_point(|(i, _)| *i <= floor).saturating_sub(1);
        self.confs.drain(..keep);
    }

    /// The disk region holding entry `index`: its point, and the index and
    /// position where the next region starts (if any).
    pub fn region(&self, index: u64) -> Option<(Point, Option<Point>)> {
        let at = self.points.partition_point(|p| p.index <= index);
        let i = at.checked_sub(1)?;
        let point = *self.points.get(i)?;
        Some((point, self.points.get(i + 1).copied()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::LogIndex;

    fn entries(from: u64, to: u64, term: u64) -> Vec<Entry> {
        (from..=to)
            .map(|index| Entry { index, term, ..Entry::default() })
            .collect()
    }

    fn loc(seg: u64, offset: u64) -> Location {
        Location { seg, offset, len: 100 }
    }

    fn conf(v: u64) -> ConfState {
        ConfState { voters: vec![v], ..ConfState::default() }
    }

    #[test]
    fn empty_log_terms() {
        let s = LogState::default();
        assert_eq!(s.term_of(0), Ok(0));
        assert_eq!(s.term_of(1), Err(TermError::Unavailable));
    }

    #[test]
    fn append_and_terms() {
        let mut s = LogState::default();
        s.apply_entries(1, &entries(1, 3, 1), loc(1, 0)).unwrap();
        s.apply_entries(4, &entries(4, 5, 2), loc(1, 100)).unwrap();
        assert_eq!(s.last, 5);
        assert_eq!(s.term_of(3), Ok(1));
        assert_eq!(s.term_of(4), Ok(2));
        assert_eq!(s.term_of(6), Err(TermError::Unavailable));
        // One point per segment start; the second record is in the same segment.
        assert_eq!(s.points.len(), 1);
    }

    #[test]
    fn gap_is_an_error() {
        let mut s = LogState::default();
        assert!(s.apply_entries(3, &entries(3, 3, 1), loc(1, 0)).is_err());
    }

    #[test]
    fn empty_record_changes_nothing() {
        let mut s = LogState::default();
        assert_eq!(s.apply_entries(1, &[], loc(1, 0)), Ok(Appended { skip: 0, truncated_from: None }));
        assert_eq!(s.last, 0);
    }

    #[test]
    fn divergent_tail_is_replaced_and_gets_a_point() {
        let mut s = LogState::default();
        s.apply_entries(1, &entries(1, 10, 1), loc(1, 0)).unwrap();
        let a = s.apply_entries(6, &entries(6, 7, 2), loc(1, 500)).unwrap();
        assert_eq!(a.truncated_from, Some(6));
        assert_eq!(s.last, 7);
        assert_eq!(s.term_of(5), Ok(1));
        assert_eq!(s.term_of(6), Ok(2));
        assert_eq!(s.points.last(), Some(&Point { index: 6, seg: 1, offset: 500 }));
        let (p, next) = s.region(5).unwrap();
        assert_eq!(p.index, 1);
        assert_eq!(next.map(|n| n.index), Some(6));
    }

    #[test]
    fn overwrite_of_everything_drops_old_points() {
        let mut s = LogState::default();
        s.apply_entries(1, &entries(1, 3, 1), loc(1, 0)).unwrap();
        s.apply_entries(1, &entries(1, 2, 2), loc(1, 300)).unwrap();
        assert_eq!(s.points, vec![Point { index: 1, seg: 1, offset: 300 }]);
        assert_eq!(s.term_of(1), Ok(2));
    }

    #[test]
    fn entries_below_first_are_skipped() {
        let mut s = LogState::default();
        s.apply_entries(1, &entries(1, 5, 1), loc(1, 0)).unwrap();
        assert!(s.apply_compact(4, 1));
        let a = s.apply_entries(2, &entries(2, 6, 1), loc(1, 100)).unwrap();
        assert_eq!(a.skip, 2);
        assert_eq!(a.truncated_from, Some(4));
        let all = s.apply_entries(1, &entries(1, 2, 1), loc(1, 200)).unwrap();
        assert_eq!(all.skip, 2);
    }

    /// Recovery starts at BEGIN(11, term 1) and then reads a newer
    /// record 4..=10 (term 2) written into that segment.
    fn begun_at_11() -> LogState {
        let mut s = LogState::default();
        s.apply_begin(11, 1, true).unwrap();
        s.apply_entries(11, &entries(11, 15, 1), loc(11, 0)).unwrap();
        s
    }

    #[test]
    fn record_ending_at_first_sets_prev_term_and_replaces_tail() {
        let mut s = begun_at_11();
        let a = s.apply_entries(4, &entries(4, 10, 2), loc(11, 100)).unwrap();
        assert_eq!(a, Appended { skip: 7, truncated_from: Some(11) });
        assert_eq!((s.first, s.last), (11, 10));
        assert_eq!(s.term_of(10), Ok(2));
        assert_eq!(s.term_of(11), Err(TermError::Unavailable));
        assert!(s.points.is_empty());
    }

    #[test]
    fn record_crossing_first_sets_prev_term() {
        let mut s = begun_at_11();
        let a = s.apply_entries(4, &entries(4, 12, 2), loc(11, 100)).unwrap();
        assert_eq!(a, Appended { skip: 7, truncated_from: Some(11) });
        assert_eq!(s.last, 12);
        assert_eq!(s.term_of(10), Ok(2));
        assert_eq!(s.term_of(11), Ok(2));
        assert_eq!(s.points, vec![Point { index: 11, seg: 11, offset: 100 }]);
    }

    #[test]
    fn record_ending_below_first_truncates_and_keeps_prev_term() {
        let mut s = begun_at_11();
        // Ends below `first - 1`: replaces 11.. but says nothing about 10.
        let a = s.apply_entries(4, &entries(4, 6, 2), loc(11, 100)).unwrap();
        assert_eq!(a, Appended { skip: 3, truncated_from: Some(11) });
        assert_eq!(s.last, 10);
        assert_eq!(s.term_of(10), Ok(1));
        // The appends that follow it reach 10 and give its term; nothing is
        // left above `first` to truncate.
        let a = s.apply_entries(7, &entries(7, 10, 3), loc(11, 200)).unwrap();
        assert_eq!(a, Appended { skip: 4, truncated_from: None });
        assert_eq!(s.term_of(10), Ok(3));
        assert_eq!(s.last, 10);
    }

    #[test]
    fn stride_adds_points() {
        let mut s = LogState::default();
        s.apply_entries(1, &entries(1, 1, 1), Location { seg: 1, offset: 0, len: INDEX_STRIDE }).unwrap();
        s.apply_entries(2, &entries(2, 2, 1), Location { seg: 1, offset: INDEX_STRIDE, len: 10 }).unwrap();
        assert_eq!(s.points.len(), 2);
    }

    #[test]
    fn new_segment_adds_a_point() {
        let mut s = LogState::default();
        s.apply_entries(1, &entries(1, 1, 1), loc(1, 0)).unwrap();
        s.apply_entries(2, &entries(2, 2, 1), loc(2, 0)).unwrap();
        assert_eq!(s.points.len(), 2);
        assert_eq!(s.region(2).unwrap().0.seg, 2);
    }

    #[test]
    fn compact_keeps_terms_and_covering_point() {
        let mut s = LogState::default();
        s.apply_entries(1, &entries(1, 4, 1), loc(1, 0)).unwrap();
        s.apply_entries(5, &entries(5, 8, 2), loc(2, 0)).unwrap();
        assert!(s.apply_compact(6, 2));
        assert_eq!(s.first, 6);
        assert_eq!(s.term_of(5), Ok(2));
        assert_eq!(s.term_of(4), Err(TermError::Compacted));
        assert_eq!(s.term_of(6), Ok(2));
        assert_eq!(s.points.len(), 1);
        assert_eq!(s.region(6).unwrap().0.seg, 2);
        assert!(!s.apply_compact(6, 2));
    }

    #[test]
    fn compact_past_last_empties_the_log() {
        let mut s = LogState::default();
        s.apply_entries(1, &entries(1, 3, 4), loc(1, 0)).unwrap();
        assert!(s.apply_compact(10, 9));
        assert_eq!(s.first, 4);
        assert_eq!(s.prev_term, 4);
    }

    #[test]
    fn snapshot_resets_the_log() {
        let mut s = LogState::default();
        s.apply_entries(1, &entries(1, 3, 1), loc(1, 0)).unwrap();
        s.apply_snapshot(10, 3, conf(1), SnapshotMarker { index: LogIndex(10), term: 3 });
        assert_eq!((s.first, s.last), (11, 10));
        assert_eq!(s.term_of(10), Ok(3));
        assert_eq!(s.hard.commit, 10);
        assert_eq!(s.hard.term, 3);
        assert!(s.points.is_empty());
        assert_eq!(s.conf_at(10), Some(&conf(1)));
    }

    #[test]
    fn begin_sets_base_then_checks_continuity() {
        let mut s = LogState::default();
        s.apply_begin(5, 2, true).unwrap();
        assert_eq!((s.first, s.last, s.prev_term), (5, 4, 2));
        s.apply_entries(5, &entries(5, 6, 3), loc(5, 0)).unwrap();
        assert!(s.apply_begin(7, 3, false).is_ok());
        assert!(s.apply_begin(8, 3, false).is_err());
        assert!(s.apply_begin(7, 2, false).is_err());
        assert!(s.apply_begin(0, 0, true).is_err());
    }

    #[test]
    fn conf_history_by_index() {
        let mut s = LogState::default();
        s.apply_conf(0, conf(1));
        s.apply_conf(5, conf(2));
        assert_eq!(s.conf_at(4), Some(&conf(1)));
        assert_eq!(s.conf_at(5), Some(&conf(2)));
        assert_eq!(s.latest_conf(), conf(2));
        s.apply_conf(3, conf(3));
        assert_eq!(s.confs.len(), 2);
        assert_eq!(s.latest_conf(), conf(3));
    }

    #[test]
    fn conf_history_is_pruned_below_first_and_marker() {
        let mut s = LogState::default();
        s.apply_entries(1, &entries(1, 20, 1), loc(1, 0)).unwrap();
        for i in [0, 2, 4, 6] {
            s.apply_conf(i, conf(i));
        }
        s.marker = Some(SnapshotMarker { index: LogIndex(5), term: 1 });
        s.apply_compact(10, 1);
        // Newest at or below the marker (4) and everything after.
        assert_eq!(s.confs.iter().map(|(i, _)| *i).collect::<Vec<_>>(), vec![4, 6]);
        assert_eq!(s.latest_conf(), conf(6));
    }

    #[test]
    fn no_conf_means_default() {
        let s = LogState::default();
        assert_eq!(s.latest_conf(), ConfState::default());
        assert_eq!(s.conf_at(3), None);
    }

    #[test]
    fn region_before_first_point_is_none() {
        let s = LogState::default();
        assert!(s.region(1).is_none());
    }
}
