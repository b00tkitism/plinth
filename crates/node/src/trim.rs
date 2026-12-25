//! Log trimming conditions, tracked by the leader.
//!
//! The leader records every snapshot and warm file it writes, and every
//! verification the helper reports. A prefix may be dropped only below a
//! snapshot that is verified where required, with its side part and every warm
//! file up to it verified the same way, and only as
//! far as learners and cursors allow.

use plinth_core::control::Uploaded;
use plinth_core::{DcId, LogIndex, Mono, NodeId};
use std::collections::{BTreeMap, BTreeSet};

/// Most files tracked. Trims forget older entries, so this is only reached
/// when the helper stops verifying; then trimming stops for this leadership
/// (dropping an unverified entry would make a later trim unsafe).
const TRACKED_MAX: usize = 65_536;

/// Files written by this leader and where they are verified.
pub(crate) struct TrimTracker {
    snapshots: BTreeMap<LogIndex, BTreeSet<DcId>>,
    /// Side parts, by their snapshot's index.
    sides: BTreeMap<LogIndex, BTreeSet<DcId>>,
    warm: BTreeMap<LogIndex, BTreeSet<DcId>>,
    proposed_below: LogIndex,
    overflow: bool,
}

impl TrimTracker {
    /// Nothing written yet.
    pub fn new() -> Self {
        Self { snapshots: BTreeMap::new(), sides: BTreeMap::new(), warm: BTreeMap::new(), proposed_below: LogIndex(0), overflow: false }
    }

    /// A snapshot covering `index` was written. True if this filled the
    /// tracker: trimming stops for this leadership (alarm once).
    pub fn wrote_snapshot(&mut self, index: LogIndex) -> bool {
        Self::record(&mut self.snapshots, index, &mut self.overflow)
    }

    /// The side part of the snapshot at `index` was written. True if
    /// this filled the tracker (see `wrote_snapshot`).
    pub fn wrote_side(&mut self, index: LogIndex) -> bool {
        Self::record(&mut self.sides, index, &mut self.overflow)
    }

    /// The warm segment whose first slice is at `index` was closed. True
    /// if this filled the tracker (see `wrote_snapshot`).
    pub fn wrote_warm(&mut self, index: LogIndex) -> bool {
        Self::record(&mut self.warm, index, &mut self.overflow)
    }

    /// Track `index`; true only when this call trips the overflow latch.
    fn record(map: &mut BTreeMap<LogIndex, BTreeSet<DcId>>, index: LogIndex, overflow: &mut bool) -> bool {
        if map.len() >= TRACKED_MAX && !map.contains_key(&index) {
            let first = !*overflow;
            *overflow = true;
            return first;
        }
        map.entry(index).or_default();
        false
    }

    /// True once the tracker filled up: trimming stopped for this
    /// leadership (the status reports it).
    pub fn is_full(&self) -> bool {
        self.overflow
    }

    /// The helper verified an upload in `dc`.
    pub fn verified(&mut self, object: &Uploaded, dc: DcId) {
        let (map, index) = match object {
            Uploaded::Snapshot { index } => (&mut self.snapshots, *index),
            Uploaded::Side { index, .. } => (&mut self.sides, *index),
            Uploaded::Warm { index } => (&mut self.warm, *index),
            Uploaded::Export { .. } => return,
        };
        if let Some(dcs) = map.get_mut(&index) {
            dcs.insert(dc);
        }
    }

    /// True if this leader wrote `object`, it is still tracked (not
    /// trimmed away) and no DC other than `home` verified it yet.
    pub fn awaits_elsewhere(&self, object: &Uploaded, home: DcId) -> bool {
        let (map, index) = match object {
            Uploaded::Snapshot { index } => (&self.snapshots, *index),
            Uploaded::Side { index, .. } => (&self.sides, *index),
            Uploaded::Warm { index } => (&self.warm, *index),
            Uploaded::Export { .. } => return false,
        };
        map.get(&index).is_some_and(|dcs| !dcs.iter().any(|d| *d != home))
    }

    /// True if this leader wrote the snapshot at `index` and it is
    /// verified in `home` (and in another DC when `need_backup`): a delta
    /// may then start after it (the stores' chains have it).
    pub fn snapshot_verified(&self, index: LogIndex, home: DcId, need_backup: bool) -> bool {
        !self.overflow && self.snapshots.get(&index).is_some_and(|dcs| stored(dcs, home, need_backup))
    }

    /// The highest snapshot index that may cover a trim: verified in `home`
    /// (and in another DC when `need_backup`) with its side part, and
    /// every earlier warm file verified the same way.
    pub fn safe_snapshot(&self, home: DcId, need_backup: bool) -> Option<LogIndex> {
        if self.overflow {
            return None;
        }
        let ok = |dcs: &BTreeSet<DcId>| stored(dcs, home, need_backup);
        // The first unverified warm file bounds every usable snapshot.
        let warm_limit = self.warm.iter().find(|(_, dcs)| !ok(dcs)).map(|(i, _)| *i);
        self.snapshots
            .iter()
            .rev()
            .filter(|(i, _)| warm_limit.is_none_or(|w| **i < w))
            .find(|(i, dcs)| ok(dcs) && self.sides.get(i).is_some_and(ok))
            .map(|(i, _)| *i)
    }

    /// A trim below `below` was proposed: forget what it covers.
    pub fn proposed(&mut self, below: LogIndex) {
        self.proposed_below = self.proposed_below.max(below);
        // Keep the snapshot the trim relies on and anything newer.
        let keep_from = LogIndex(below.0.saturating_sub(1));
        self.snapshots = self.snapshots.split_off(&keep_from);
        self.sides = self.sides.split_off(&keep_from);
        self.warm = self.warm.split_off(&below);
    }

    /// Highest trim point proposed so far.
    pub fn proposed_below(&self) -> LogIndex {
        self.proposed_below
    }
}

/// Verified in `home`, and in another DC when `need_backup`.
fn stored(dcs: &BTreeSet<DcId>, home: DcId, need_backup: bool) -> bool {
    dcs.contains(&home) && (!need_backup || dcs.iter().any(|d| *d != home))
}

/// Something in another DC that the log is kept for: a standby, or the store
/// there. What there is when a wait begins is to be there when it is over,
/// whether nothing arrives until then or less than the group writes.
#[derive(Default)]
pub(crate) struct Awaited {
    /// The last index there was as the wait began, and when that was.
    end: LogIndex,
    since: Mono,
    let_go: bool,
}

impl Awaited {
    /// It has all up to `has` now, of what goes up to `last`. Whether the log
    /// is kept for it, if that changed: no longer once the wait took
    /// `wait_ms`, and again when it has what it was to have.
    pub fn look(&mut self, has: LogIndex, last: LogIndex, wait_ms: u64, now: Mono) -> Option<bool> {
        if has >= self.end {
            (self.end, self.since) = (last, now);
            return std::mem::take(&mut self.let_go).then_some(true);
        }
        if self.let_go || now < self.since.plus_ms(wait_ms) {
            return None;
        }
        self.let_go = true;
        Some(false)
    }

    /// Whether the log is kept for it.
    pub fn holds(&self) -> bool {
        !self.let_go
    }
}

/// The standbys of the group, and whether the leader's log is still kept for
/// them.
#[derive(Default)]
pub(crate) struct Standbys(Vec<(NodeId, Awaited)>);

impl Standbys {
    /// Look at `all` standbys, each with the last entry it holds, again; the
    /// leader's log ends at `last`. Returns those whose state changed, and
    /// whether the log is kept for them now ([`Awaited::look`]).
    pub fn look(&mut self, all: &[(NodeId, LogIndex)], last: LogIndex, wait_ms: u64, now: Mono) -> Vec<(NodeId, bool)> {
        self.0.retain(|(node, _)| all.iter().any(|(n, _)| n == node));
        let mut changed = Vec::new();
        for (node, matched) in all.iter().copied() {
            let at = self.0.iter().position(|(n, _)| *n == node).unwrap_or_else(|| {
                self.0.push((node, Awaited::default()));
                self.0.len() - 1
            });
            changed.extend(self.0[at].1.look(matched, last, wait_ms, now).map(|held| (node, held)));
        }
        changed
    }

    /// Whether the log is kept for standby `node`.
    pub fn holds(&self, node: NodeId) -> bool {
        self.0.iter().all(|(n, standby)| *n != node || standby.holds())
    }
}

/// Where to trim, or `None` if nothing new may be dropped.
///
/// `below` is the first index kept: at most one past the snapshot, and no
/// higher than the learner's match (+1) and the slowest cursor (+1).
pub(crate) fn trim_point(
    snapshot: LogIndex,
    learner_match: Option<LogIndex>,
    cursor_floor: Option<LogIndex>,
    first_index: LogIndex,
    proposed_below: LogIndex,
) -> Option<LogIndex> {
    let mut below = snapshot.0.saturating_add(1);
    if let Some(m) = learner_match {
        below = below.min(m.0.saturating_add(1));
    }
    if let Some(c) = cursor_floor {
        below = below.min(c.0.saturating_add(1));
    }
    (below > first_index.0 && below > proposed_below.0).then_some(LogIndex(below))
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOME: DcId = DcId(1);
    const STANDBY: DcId = DcId(2);

    /// Its side part written and verified in `dcs` (the snapshot rules
    /// below are tested apart from it).
    fn with_part(t: &mut TrimTracker, index: u64, dcs: &[DcId]) {
        t.wrote_side(LogIndex(index));
        for dc in dcs {
            t.verified(&Uploaded::Side { index: LogIndex(index), time: plinth_core::LogTime(0) }, *dc);
        }
    }

    #[test]
    fn a_trim_waits_for_the_snapshots_side_part() {
        let mut t = TrimTracker::new();
        t.wrote_snapshot(LogIndex(10));
        t.verified(&Uploaded::Snapshot { index: LogIndex(10) }, HOME);
        assert_eq!(t.safe_snapshot(HOME, false), None, "no part written");
        t.wrote_side(LogIndex(10));
        assert_eq!(t.safe_snapshot(HOME, false), None, "part not verified");
        t.verified(&Uploaded::Side { index: LogIndex(10), time: plinth_core::LogTime(5) }, HOME);
        assert_eq!(t.safe_snapshot(HOME, false), Some(LogIndex(10)));
        assert_eq!(t.safe_snapshot(HOME, true), None, "the backup has no part yet");
        t.verified(&Uploaded::Snapshot { index: LogIndex(10) }, STANDBY);
        t.verified(&Uploaded::Side { index: LogIndex(10), time: plinth_core::LogTime(5) }, STANDBY);
        assert_eq!(t.safe_snapshot(HOME, true), Some(LogIndex(10)));
        t.proposed(LogIndex(11));
        assert_eq!(t.safe_snapshot(HOME, false), Some(LogIndex(10)), "the part is kept with its snapshot");
    }

    #[test]
    fn a_standby_that_takes_nothing_is_let_go_until_it_has_what_it_lacked() {
        const WAIT: u64 = 1_000;
        let (a, b) = (NodeId(7), NodeId(8));
        let ms = |n: u64| Mono(n * 1_000_000);
        let mut s = Standbys::default();
        let look = |s: &mut Standbys, at: u64, a_has: u64, b_has: u64, last: u64| {
            let changed = s.look(&[(a, LogIndex(a_has)), (b, LogIndex(b_has))], LogIndex(last), WAIT, ms(at));
            (changed, s.holds(a), s.holds(b))
        };
        assert_eq!(look(&mut s, 0, 5, 5, 5), (vec![], true, true));
        // No write for long: `a` is dark, and lacks nothing.
        assert_eq!(look(&mut s, 9_000, 5, 5, 5), (vec![], true, true));
        assert_eq!(look(&mut s, 9_001, 5, 5, 6), (vec![], true, true));
        // `b` is slow, not dark.
        assert_eq!(look(&mut s, 10_000, 5, 6, 9), (vec![], true, true));
        assert_eq!(look(&mut s, 10_001, 5, 6, 9), (vec![(a, false)], false, true));
        assert_eq!(look(&mut s, 10_999, 5, 8, 9), (vec![], false, true));
        // It takes a snapshot, and is dark again.
        assert_eq!(look(&mut s, 11_000, 8, 9, 9), (vec![(a, true)], true, true));
        assert_eq!(look(&mut s, 11_999, 8, 9, 9), (vec![], true, true));
        assert_eq!(look(&mut s, 12_000, 8, 9, 9), (vec![(a, false)], false, true));
        // Removed from the group, and added again later.
        assert_eq!(s.look(&[], LogIndex(9), WAIT, ms(12_001)), vec![]);
        assert!(s.holds(a));
    }

    /// One index more each ms, and it gets what `has` says by then: when it is
    /// let go within 100 s.
    fn let_go_at(wait_ms: u64, has: impl Fn(u64) -> u64) -> Option<u64> {
        let mut store = Awaited::default();
        (1..100_000).find(|ms| store.look(LogIndex(has(*ms)), LogIndex(*ms), wait_ms, Mono(ms * 1_000_000)) == Some(false))
    }

    #[test]
    fn what_gets_less_than_is_written_is_let_go_and_what_gets_it_late_is_not() {
        assert_eq!(let_go_at(1_000, |ms| ms.saturating_sub(900)), None);
        for slow in [0, 1, 50, 90] {
            let ms = let_go_at(1_000, |ms| ms * slow / 100).expect("let go");
            let lacks = ms - ms * slow / 100;
            assert!((1_000..=2_001).contains(&lacks), "at {slow}%: let go after {ms} ms, as it lacked {lacks}");
        }
    }

    /// A disk fills up while the log is kept: the time that passed counts.
    #[test]
    fn a_shorter_wait_ends_one_that_has_lasted_as_long() {
        let ms = |n: u64| Mono(n * 1_000_000);
        let mut store = Awaited::default();
        assert_eq!(store.look(LogIndex(5), LogIndex(9), 10_000, ms(0)), None);
        assert_eq!(store.look(LogIndex(8), LogIndex(20), 10_000, ms(2_000)), None);
        assert_eq!(store.look(LogIndex(8), LogIndex(20), 1_000, ms(2_001)), Some(false));
        assert!(!store.holds());
        // It counts again once it has what it was to have, and no sooner.
        assert_eq!(store.look(LogIndex(8), LogIndex(20), 10_000, ms(2_002)), None);
        assert_eq!(store.look(LogIndex(9), LogIndex(20), 10_000, ms(2_003)), Some(true));
        assert!(store.holds());
    }

    #[test]
    fn a_copy_is_awaited_elsewhere_until_another_dc_verifies_it() {
        let mut t = TrimTracker::new();
        let (snap, warm) = (Uploaded::Snapshot { index: LogIndex(10) }, Uploaded::Warm { index: LogIndex(3) });
        let side = Uploaded::Side { index: LogIndex(10), time: plinth_core::LogTime(1) };
        assert!(!t.awaits_elsewhere(&warm, HOME), "not written by this leader");
        t.wrote_snapshot(LogIndex(10));
        t.wrote_side(LogIndex(10));
        t.wrote_warm(LogIndex(3));
        for o in [&snap, &side, &warm] {
            t.verified(o, HOME);
            assert!(t.awaits_elsewhere(o, HOME), "{o:?}: home only");
            t.verified(o, STANDBY);
            assert!(!t.awaits_elsewhere(o, HOME), "{o:?}: stored elsewhere");
        }
        assert!(!t.awaits_elsewhere(&Uploaded::Export { unit: plinth_core::MoveUnit::VShard(plinth_core::VShardId(1)) }, HOME));
    }

    #[test]
    fn needs_home_verification() {
        let mut t = TrimTracker::new();
        t.wrote_snapshot(LogIndex(10));
        with_part(&mut t, 10, &[HOME]);
        assert_eq!(t.safe_snapshot(HOME, false), None);
        t.verified(&Uploaded::Snapshot { index: LogIndex(10) }, HOME);
        assert_eq!(t.safe_snapshot(HOME, false), Some(LogIndex(10)));
    }

    #[test]
    fn needs_backup_when_configured() {
        let mut t = TrimTracker::new();
        t.wrote_snapshot(LogIndex(10));
        with_part(&mut t, 10, &[HOME, STANDBY]);
        t.verified(&Uploaded::Snapshot { index: LogIndex(10) }, HOME);
        assert_eq!(t.safe_snapshot(HOME, true), None);
        t.verified(&Uploaded::Snapshot { index: LogIndex(10) }, STANDBY);
        assert_eq!(t.safe_snapshot(HOME, true), Some(LogIndex(10)));
    }

    #[test]
    fn unverified_warm_file_blocks_later_snapshots() {
        let mut t = TrimTracker::new();
        t.wrote_snapshot(LogIndex(5));
        t.wrote_warm(LogIndex(7));
        t.wrote_snapshot(LogIndex(10));
        with_part(&mut t, 5, &[HOME]);
        with_part(&mut t, 10, &[HOME]);
        t.verified(&Uploaded::Snapshot { index: LogIndex(5) }, HOME);
        t.verified(&Uploaded::Snapshot { index: LogIndex(10) }, HOME);
        assert_eq!(t.safe_snapshot(HOME, false), Some(LogIndex(5)));
        t.verified(&Uploaded::Warm { index: LogIndex(7) }, HOME);
        assert_eq!(t.safe_snapshot(HOME, false), Some(LogIndex(10)));
    }

    #[test]
    fn verification_of_unknown_files_is_ignored() {
        let mut t = TrimTracker::new();
        t.verified(&Uploaded::Snapshot { index: LogIndex(3) }, HOME);
        assert_eq!(t.safe_snapshot(HOME, false), None);
    }

    #[test]
    fn proposing_forgets_covered_entries() {
        let mut t = TrimTracker::new();
        t.wrote_snapshot(LogIndex(5));
        t.wrote_snapshot(LogIndex(10));
        with_part(&mut t, 10, &[HOME]);
        t.verified(&Uploaded::Snapshot { index: LogIndex(10) }, HOME);
        t.proposed(LogIndex(11));
        assert_eq!(t.proposed_below(), LogIndex(11));
        assert_eq!(t.safe_snapshot(HOME, false), Some(LogIndex(10)));
    }

    #[test]
    fn a_delta_follows_only_a_verified_snapshot_of_this_leader() {
        let mut t = TrimTracker::new();
        assert!(!t.snapshot_verified(LogIndex(10), HOME, false), "restored, not written here");
        t.wrote_snapshot(LogIndex(10));
        assert!(!t.snapshot_verified(LogIndex(10), HOME, false), "written, not verified");
        t.verified(&Uploaded::Snapshot { index: LogIndex(10) }, HOME);
        assert!(t.snapshot_verified(LogIndex(10), HOME, false));
        assert!(!t.snapshot_verified(LogIndex(10), HOME, true), "the backup has no copy yet");
        t.verified(&Uploaded::Snapshot { index: LogIndex(10) }, STANDBY);
        assert!(t.snapshot_verified(LogIndex(10), HOME, true));
    }

    #[test]
    fn a_full_tracker_stops_trimming_and_says_so_once() {
        // The latch stays for the leadership; the caller
        // raises the alarm when it trips.
        let mut t = TrimTracker::new();
        for i in 0..TRACKED_MAX as u64 {
            assert!(!t.wrote_warm(LogIndex(i + 1)));
        }
        assert!(!t.is_full());
        assert!(!t.wrote_warm(LogIndex(1)), "already tracked: no overflow");
        assert!(t.wrote_warm(LogIndex(u64::MAX)), "the first overflow trips it");
        assert!(!t.wrote_snapshot(LogIndex(u64::MAX - 1)), "snapshots have their own table");
        assert!(!t.wrote_warm(LogIndex(u64::MAX - 2)), "reported once");
        assert_eq!(t.safe_snapshot(HOME, false), None);
        assert!(t.is_full(), "the status says so for the whole leadership");
    }

    #[test]
    fn trim_point_respects_every_bound() {
        let p = |s: u64, l: Option<u64>, c: Option<u64>, f: u64, pr: u64| trim_point(LogIndex(s), l.map(LogIndex), c.map(LogIndex), LogIndex(f), LogIndex(pr));
        assert_eq!(p(10, None, None, 1, 0), Some(LogIndex(11)));
        assert_eq!(p(10, Some(6), None, 1, 0), Some(LogIndex(7)));
        assert_eq!(p(10, None, Some(3), 1, 0), Some(LogIndex(4)));
        assert_eq!(p(10, None, None, 11, 0), None, "already trimmed");
        assert_eq!(p(10, None, None, 1, 11), None, "already proposed");
    }
}
