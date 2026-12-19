//! How busy the loop was over the last second (`LoopLoad`): spare-time
//! work (`Machine::idle`) runs only while that is below
//! `SPARE_BUSY_MAX_PCT`.
//!
//! A loop that waits between turns is not idle just because it waits: under
//! load its waits are short gaps between inputs the clients are already
//! waiting for, and work squeezed into them delays the next ones. The share
//! of wall time the loop spends working tells a loaded loop from one with
//! room.

/// Spare-time work runs only while the loop worked less than this share
/// (percent) of the last whole second, its spare-time slices included:
/// spare work cannot take the loop past it for long.
/// The loop works about 65 % of the time at peak on the test box and about
/// 40-47 % at half its peak rate. Measured there (2026-12-19): at 50, spare
/// work at half rate still added about a fifth to the write p99; at 40,
/// writes stayed within about 2 % of no spare work at peak and its p99
/// close at half rate.
pub const SPARE_BUSY_MAX_PCT: u64 = 40;

/// The length of one measured window.
const WINDOW_NS: u64 = 1_000_000_000;

/// The loop's work time in fixed one-second windows. O(1) per turn.
#[derive(Debug)]
pub struct LoopLoad {
    /// When the current window began.
    since: u64,
    /// Work in the current window so far.
    work_ns: u64,
    /// The share of the last whole window the loop worked, in percent
    /// (0 until one window was measured).
    last_pct: u64,
}

impl LoopLoad {
    /// A load measure starting at `now`.
    pub fn new(now: u64) -> Self {
        LoopLoad { since: now, work_ns: 0, last_pct: 0 }
    }

    /// The loop worked `work_ns` in the turn that ends at `now`.
    pub fn worked(&mut self, now: u64, work_ns: u64) {
        self.work_ns = self.work_ns.saturating_add(work_ns);
        let wall = now.saturating_sub(self.since);
        if wall >= WINDOW_NS {
            self.last_pct = (self.work_ns.saturating_mul(100) / wall).min(100);
            self.since = now;
            self.work_ns = 0;
        }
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

    #[test]
    fn a_long_turn_counts_in_the_window_it_ends() {
        let mut l = LoopLoad::new(0);
        l.worked(2_000 * MS, 1_900 * MS);
        assert!(!l.has_room(), "95 % of two seconds");
    }
}
