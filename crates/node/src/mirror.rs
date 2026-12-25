//! Which snapshots of a group this member has on its own disk while another
//! one leads: its helper copies them from the store, and tells
//! (`ToEngine::FileChanged`).

use crate::files::{merged_base_of, snapshot_of};
use plinth_core::time::Mono;
use plinth_core::LogIndex;

/// How long a trim waits for the snapshot that covers it. The helper has one
/// a few seconds after its upload. A member whose helper is further behind
/// trims its log anyway, or it would grow without end.
const TRIM_WAIT_MS: u64 = 60_000;

/// The newest snapshot and side part the helper put on this node's disk.
#[derive(Default)]
pub(crate) struct Mirror {
    snapshot: LogIndex,
    side: LogIndex,
    /// Since when a trim waits.
    waits_since: Option<Mono>,
}

impl Mirror {
    /// The helper put a file at `path`, or removed it (only ever one that a
    /// newer snapshot replaces).
    pub fn file_changed(&mut self, path: &str) {
        if let Some((_, index)) = snapshot_of(path).or_else(|| merged_base_of(path)) {
            let newest = if path.ends_with(".sec") { &mut self.side } else { &mut self.snapshot };
            *newest = index.max(*newest);
        }
    }

    /// Whether the helper copied a snapshot that covers the log below `below`.
    pub fn covers(&self, below: LogIndex) -> bool {
        self.snapshot.min(self.side).0 + 1 >= below.0
    }

    /// Whether the log below `below` must stay for now: the store alone has
    /// the snapshot that covers it, and this member could not take over
    /// while the store is away (one machine may run both the leader and the
    /// store). Asked again until it says no.
    pub fn trim_waits(&mut self, below: LogIndex, now: Mono) -> bool {
        let since = *self.waits_since.get_or_insert(now);
        let waits = !self.covers(below) && now < since.plus_ms(TRIM_WAIT_MS);
        if !waits {
            self.waits_since = None;
        }
        waits
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_trim_waits_for_the_snapshot_and_its_side_part() {
        let mut m = Mirror::default();
        assert!(m.trim_waits(LogIndex(8), Mono(0)));
        m.file_changed("snap/1/00000000000000000007.snap");
        assert!(m.trim_waits(LogIndex(8), Mono(0)), "without its side part");
        m.file_changed("warm/1/00000000000000000009.seg");
        m.file_changed("snap/1/00000000000000000006.sec");
        assert!(m.trim_waits(LogIndex(8), Mono(0)), "the side part of an older one");
        m.file_changed("snap/1/00000000000000000007.sec");
        assert!(!m.trim_waits(LogIndex(8), Mono(0)));
        assert!(m.trim_waits(LogIndex(9), Mono(0)), "a later trim");
        m.file_changed("snap/1/00000000000000000009.base");
        m.file_changed("snap/1/00000000000000000009.sec");
        // Replaced by the base.
        m.file_changed("snap/1/00000000000000000007.snap");
        assert!(!m.trim_waits(LogIndex(9), Mono(0)));
    }

    #[test]
    fn a_trim_waits_a_minute_at_most_and_the_next_one_as_long_again() {
        let mut m = Mirror::default();
        assert!(m.trim_waits(LogIndex(8), Mono(5)));
        // A later trim that takes its place does not begin the wait again.
        assert!(m.trim_waits(LogIndex(9), Mono(4 + TRIM_WAIT_MS * 1_000_000)));
        assert!(!m.trim_waits(LogIndex(9), Mono(5 + TRIM_WAIT_MS * 1_000_000)));
        assert!(m.trim_waits(LogIndex(12), Mono(6 + TRIM_WAIT_MS * 1_000_000)));
    }
}
