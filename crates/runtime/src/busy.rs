//! How busy the loop was over the last second (`LoopLoad`): spare-time
//! work (`Machine::idle`) runs only while that is below
//! `SPARE_BUSY_MAX_PCT`.
//!
//! A loop that waits between turns is not idle just because it waits: under
//! load its waits are short gaps between inputs the clients are already
//! waiting for, and work squeezed into them delays the next ones. The share
//! of wall time the loop spends working tells a loaded loop from one with
//! room.
//!
//! The same share decides whether the loop is busy (`LoopLoad::is_busy`):
//! waiting for more work to handle at once pays only then. Spare-time slices
//! do not count there: nobody waits for them.

/// Spare-time work runs only while the loop worked less than this share
/// (percent) of the last whole second, its spare-time slices included:
/// spare work cannot take the loop past it for long.
/// The loop works about 65 % of the time at peak on the test box and about
/// 40-47 % at half its peak rate. Measured there (2026-12-19): at 50, spare
/// work at half rate still added about a fifth to the write p99; at 40,
/// writes stayed within about 2 % of no spare work at peak and its p99
/// close at half rate.
pub const SPARE_BUSY_MAX_PCT: u64 = 40;

/// The loop is busy from this share (percent) of a whole second on...
/// Measured on the test box (2026-12-22): the loop works 25-35 % of the time
/// at a quarter of its peak rate, 43-49 % at half and 49-61 % at three
/// quarters. At half and below, a longer batch window raised the write p50;
/// from three quarters on, the CPU it saves is worth more than the wait.
pub const BUSY_FROM_PCT: u64 = 50;
/// ...until one whole second is below this. The gap is wider than what the
/// busy waits save, so a steady load does not flip it.
pub const BUSY_UNTIL_PCT: u64 = 42;

/// The length of one measured window.
const WINDOW_NS: u64 = 1_000_000_000;

/// The loop's work time in fixed one-second windows. O(1) per turn.
#[derive(Debug)]
pub struct LoopLoad {
    /// When the current window began.
    since: u64,
    /// Work in the current window so far, spare-time slices included.
    work_ns: u64,
    /// Spare-time slices in the current window so far.
    spare_ns: u64,
    /// The share of the last whole window the loop worked, in percent
    /// (0 until one window was measured).
    last_pct: u64,
    /// See `BUSY_FROM_PCT`.
    busy: bool,
}

impl LoopLoad {
    /// A load measure starting at `now`.
    pub fn new(now: u64) -> Self {
        LoopLoad { since: now, work_ns: 0, spare_ns: 0, last_pct: 0, busy: false }
    }

    /// `ns` of the current turn went to a spare-time slice.
    pub fn spared(&mut self, ns: u64) {
        self.spare_ns = self.spare_ns.saturating_add(ns);
    }

    /// The loop worked `work_ns` in the turn that ends at `now`. True if
    /// `is_busy` changed.
    pub fn worked(&mut self, now: u64, work_ns: u64) -> bool {
        self.work_ns = self.work_ns.saturating_add(work_ns);
        let wall = now.saturating_sub(self.since);
        if wall < WINDOW_NS {
            return false;
        }
        let pct = |ns: u64| (ns.saturating_mul(100) / wall).min(100);
        self.last_pct = pct(self.work_ns);
        let asked_pct = pct(self.work_ns.saturating_sub(self.spare_ns));
        self.since = now;
        self.work_ns = 0;
        self.spare_ns = 0;
        let was = self.busy;
        self.busy = asked_pct >= if was { BUSY_UNTIL_PCT } else { BUSY_FROM_PCT };
        self.busy != was
    }

    /// The loop is busy: the last whole second passed `BUSY_FROM_PCT`, and
    /// none since fell below `BUSY_UNTIL_PCT`.
    pub fn is_busy(&self) -> bool {
        self.busy
    }

    /// The loop has room for spare-time work: it worked less than
    /// `SPARE_BUSY_MAX_PCT` of the last whole second.
    pub fn has_room(&self) -> bool {
        self.last_pct < SPARE_BUSY_MAX_PCT
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: u64 = 1_000_000;

    /// Feeds one second of turns of `work_ms` work in each 10 ms, from
    /// `start`; returns the end.
    fn second(l: &mut LoopLoad, start: u64, work_ms: u64) -> u64 {
        let mut now = start;
        for _ in 0..100 {
            now += 10 * MS;
            l.worked(now, work_ms * MS);
        }
        now
    }

    #[test]
    fn a_window_counts_only_once_it_is_whole() {
        let mut l = LoopLoad::new(0);
        l.worked(500 * MS, 500 * MS);
        assert!(l.has_room(), "half a second, all busy: not measured yet");
        l.worked(1_000 * MS, 400 * MS);
        assert!(!l.has_room(), "90 % of the second");
    }

    #[test]
    fn a_loop_busy_above_the_bound_has_no_room_and_one_below_has() {
        let mut l = LoopLoad::new(0);
        let at = second(&mut l, 0, 7);
        assert!(!l.has_room(), "70 % busy");
        let at = second(&mut l, at, SPARE_BUSY_MAX_PCT / 10);
        assert!(!l.has_room(), "at the bound");
        let at = second(&mut l, at, 3);
        assert!(l.has_room(), "30 % busy");
        // It turns busy: no room from the next whole second on.
        second(&mut l, at, 9);
        assert!(!l.has_room(), "90 % busy");
    }

    /// Busy from the upper bound on, quiet again only below the lower one;
    /// each change is told once.
    #[test]
    fn busy_starts_at_the_upper_bound_and_ends_below_the_lower_one() {
        let mut l = LoopLoad::new(0);
        let mut at = 0;
        let mut second = |pct: u64| {
            at += 1_000 * MS;
            (l.worked(at, pct * 10 * MS), l.is_busy())
        };
        assert_eq!(second(BUSY_FROM_PCT - 1), (false, false));
        assert_eq!(second(BUSY_FROM_PCT), (true, true));
        assert_eq!(second(100), (false, true));
        assert_eq!(second(BUSY_UNTIL_PCT), (false, true), "between the bounds it stays busy");
        assert_eq!(second(BUSY_UNTIL_PCT - 1), (true, false));
        assert_eq!(second(BUSY_FROM_PCT - 1), (false, false), "between the bounds it stays quiet");
    }

    /// Spare-time slices fill a loop without making it busy.
    #[test]
    fn spare_time_slices_leave_no_room_but_do_not_make_the_loop_busy() {
        let mut l = LoopLoad::new(0);
        l.spared(80 * 10 * MS);
        assert!(!l.worked(1_000 * MS, 90 * 10 * MS));
        assert!(!l.is_busy() && !l.has_room(), "10 % work and 80 % slices");
        assert!(l.worked(2_000 * MS, 90 * 10 * MS));
        assert!(l.is_busy(), "the slices of an earlier window do not count");
    }

    #[test]
    fn a_long_turn_counts_in_the_window_it_ends() {
        let mut l = LoopLoad::new(0);
        l.worked(2_000 * MS, 1_900 * MS);
        assert!(!l.has_room(), "95 % of two seconds");
    }
}
