//! Admission control: refuse early instead of queueing past
//! capacity, so latency stays within budget and the process never exits on
//! overload.

use crate::stats::Refusal;
use plinth_core::engine::CoreError;
use plinth_core::Mono;

/// Most bytes of proposed but not yet applied batches per group. Raft's own
/// `max_uncommitted_size` is set to the same value.
pub const UNAPPLIED_BYTES_MAX: usize = 64 << 20;
/// Most writes waiting for a disk read before they can be proposed, per group.
pub(crate) const PREPARES_MAX: usize = 4_096;
/// Most reads queued or in flight per group.
pub(crate) const READS_MAX: usize = 65_536;
/// Most requests in flight per client connection.
pub(crate) const CLIENT_INFLIGHT_MAX: usize = 4_096;
/// Longest suggested retry wait.
const RETRY_MAX_MS: u64 = 1_000;
/// Shortest suggested retry wait: a 1 ms hint made every refused
/// client come back at once, into the same overload.
const RETRY_MIN_MS: u64 = 5;

/// Memory pressure of the process.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MemoryLevel {
    /// Below 85 % of the budget.
    Normal,
    /// Between 85 % and 100 %: shrink the read cache.
    Shrink,
    /// At or above the budget: refuse writes.
    Refuse,
}

/// Classify `used` bytes against `budget` bytes.
pub(crate) fn memory_level(used: usize, budget: usize) -> MemoryLevel {
    if used >= budget {
        MemoryLevel::Refuse
    } else if used >= budget / 100 * 85 {
        MemoryLevel::Shrink
    } else {
        MemoryLevel::Normal
    }
}

/// Under memory pressure: the read cache size that brings `used` back to
/// 80 % of `budget` (below the shrink threshold, so it does not flap), or
/// an empty cache if it alone cannot.
pub(crate) fn cache_target(used: usize, budget: usize, cache: usize) -> usize {
    let goal = budget / 100 * 80;
    cache.saturating_sub(used.saturating_sub(goal))
}

/// What a write would wait behind on one group leader.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Load {
    /// When the oldest proposed, not yet applied batch was proposed.
    pub oldest_unapplied: Option<Mono>,
    /// Bytes proposed and not yet applied, plus the open batch.
    pub unapplied_bytes: usize,
    /// Writes waiting for a disk read.
    pub prepares: usize,
    /// Process memory pressure.
    pub memory: MemoryLevel,
    /// Too few of the group's voters have room on their disk.
    pub disk_full: bool,
}

/// Decide whether a new write is admitted.
///
/// The predicted wait is the age of the oldest batch still in the pipeline
/// plus the batch close time: a new write cannot be answered before the
/// batches ahead of it. The age resets as batches complete, so a burst never
/// latches the gate shut.
/// (The leader calls [`write_refusal`]; this form keeps the tests short.)
#[cfg(test)]
pub(crate) fn admit_write(load: &Load, now: Mono, budget_ms: u64, close_us: u64) -> Result<(), CoreError> {
    write_refusal(load, now, budget_ms, close_us).map_or(Ok(()), |(_, e)| Err(e))
}

/// Why a new write is refused (the rule above `admit_write`), with the
/// reply; `None` if it is admitted.
#[inline]
pub(crate) fn write_refusal(load: &Load, now: Mono, budget_ms: u64, close_us: u64) -> Option<(Refusal, CoreError)> {
    if load.memory == MemoryLevel::Refuse {
        return Some((Refusal::Memory, retry(budget_ms)));
    }
    if load.unapplied_bytes >= UNAPPLIED_BYTES_MAX || load.prepares >= PREPARES_MAX {
        return Some((Refusal::Pipeline, retry(budget_ms)));
    }
    let queued_ns = load.oldest_unapplied.map_or(0, |t| now.since(t));
    let predicted_ns = queued_ns.saturating_add(close_us.saturating_mul(1_000));
    let budget_ns = budget_ms.saturating_mul(1_000_000);
    if predicted_ns > budget_ns {
        // Rounded up: the wait must cover the whole overrun.
        let over_ms = (predicted_ns - budget_ns).div_ceil(1_000_000);
        return Some((Refusal::Wait, retry(over_ms)));
    }
    None
}

/// True if a leader must hold back proposing inbound deliveries and
/// scheduled sends: its pipeline is full, memory is at the budget, or too
/// few of the group's disks have room. They stay queued (or due) and the
/// tick tries again; deliveries are not acknowledged meanwhile, so each
/// source's window fills and it waits by itself.
pub(crate) fn hold_background(load: &Load) -> bool {
    load.disk_full || load.memory == MemoryLevel::Refuse || load.unapplied_bytes >= UNAPPLIED_BYTES_MAX
}

/// Steps of the write gate's refused share: it refuses `share / SHARE_STEPS`
/// of new client writes.
pub(crate) const SHARE_STEPS: u8 = 16;
/// Highest share: some writes always get through and give fresh samples.
const SHARE_MAX: u8 = SHARE_STEPS - 1;
/// Intervals whose least waits make the base (10 s at the default 100 ms).
const BASE_INTERVALS: usize = 100;

/// Engine-wide standing-queue control for client writes,
/// CoDel-style: per interval it keeps the least decoded->applied time of
/// the client writes that completed in it. A write waits at least the
/// service time (fsync, quorum round, and the batch close when it lands
/// behind a batch in flight) even with no queue, so
/// the gate subtracts the base, the least wait of the last
/// `BASE_INTERVALS` intervals. If even the fastest write of the
/// interval waited more than the target above the base, the queue is
/// standing, not a burst, and the refused share of new client writes rises
/// one step (up to 15/16). So does an interval in which this engine itself
/// left a batch unapplied for a whole interval (its disk or its loop stalls:
/// no write completes, which must not read as "no queue"), unless another
/// write passed it in less. Any other interval lowers it one step; a whole
/// interval without any event resets it to 0. A group that waits for its
/// other voters says nothing here: it refuses its own writes, and the other
/// groups have nothing to do with it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct WriteGate {
    /// 0 turns the gate off.
    target_ns: u64,
    interval_ns: u64,
    /// When the current interval ends.
    ends: Mono,
    /// Least wait of the writes completed in the current interval.
    least_ns: Option<u64>,
    /// Least waits of the last `BASE_INTERVALS` intervals, a ring
    /// (`u64::MAX`: none completed in it). Their minimum is the base.
    mins: [u64; BASE_INTERVALS],
    /// Slot of `mins` the next interval goes to.
    next_min: usize,
    /// A batch was unapplied for a whole interval during this one.
    stalled: bool,
    /// Refused share of new client writes, in `SHARE_STEPS`ths.
    share: u8,
    /// Spreads the refusals evenly: grows by `share` per admission check,
    /// and each time it reaches `SHARE_STEPS` that check is refused.
    debt: u8,
}

impl WriteGate {
    /// A gate with these settings (`target_ms` 0 = off). It starts open.
    /// `interval_ms` is clamped to at least 1 ms so a zero interval never
    /// silently disables standing-queue control.
    pub fn new(target_ms: u64, interval_ms: u64) -> Self {
        Self {
            target_ns: target_ms.saturating_mul(1_000_000),
            interval_ns: interval_ms.max(1).saturating_mul(1_000_000),
            ends: Mono(0),
            least_ns: None,
            mins: [u64::MAX; BASE_INTERVALS],
            next_min: 0,
            stalled: false,
            share: 0,
            debt: 0,
        }
    }

    /// The refused share now, in `SHARE_STEPS`ths (stats).
    pub fn share(&self) -> u8 {
        self.share
    }

    /// A client write decoded at `decoded` was applied at `now`.
    pub fn completed(&mut self, decoded: Mono, now: Mono) {
        if self.target_ns == 0 {
            return;
        }
        self.roll(now);
        let waited = now.since(decoded);
        self.least_ns = Some(self.least_ns.map_or(waited, |l| l.min(waited)));
    }

    /// A group's oldest unapplied batch, proposed at `oldest`, waits for this
    /// engine (its leader tells every tick while it has one). Unapplied for a
    /// whole interval: the pipeline stalls, and the interval counts as
    /// standing. Marked before rolling, so a stall also covers the interval
    /// that just ended.
    pub fn unapplied(&mut self, oldest: Mono, now: Mono) {
        if self.target_ns == 0 {
            return;
        }
        if now.since(oldest) >= self.interval_ns {
            self.stalled = true;
        }
        self.roll(now);
    }

    /// Whether a new client write at `now` is refused: `share` of every
    /// `SHARE_STEPS` checks, spread evenly.
    #[inline]
    pub fn refuses(&mut self, now: Mono) -> bool {
        if self.target_ns == 0 {
            return false;
        }
        self.roll(now);
        self.debt += self.share;
        if self.debt >= SHARE_STEPS {
            self.debt -= SHARE_STEPS;
            return true;
        }
        false
    }

    /// If the interval is over, judge it, move the share and start the
    /// next interval at `now`.
    fn roll(&mut self, now: Mono) {
        if now < self.ends {
            return;
        }
        // No event for a whole interval after it ended: no writes at all
        // (a stall keeps telling through `unapplied`).
        let quiet = now.since(self.ends) >= self.interval_ns;
        let least = self.least_ns.take();
        self.mins[self.next_min] = least.unwrap_or(u64::MAX);
        self.next_min = (self.next_min + 1) % BASE_INTERVALS;
        let queued = least.is_some_and(|l| l.saturating_sub(self.base_ns()) > self.target_ns);
        // What stalls one group only lets the others' writes pass.
        let standing = queued || (self.stalled && least.is_none_or(|l| l >= self.interval_ns));
        self.share = if quiet && !self.stalled {
            0
        } else if standing {
            (self.share + 1).min(SHARE_MAX)
        } else {
            self.share.saturating_sub(1)
        };
        self.stalled = false;
        self.ends = Mono(now.0.saturating_add(self.interval_ns));
    }

    /// Least wait over the base window (this interval's included): the
    /// service time no queue adds to.
    fn base_ns(&self) -> u64 {
        self.mins.iter().copied().min().unwrap_or(u64::MAX)
    }
}

/// Decide whether a new read is admitted, given reads already queued.
pub(crate) fn admit_read(queued: usize, budget_ms: u64) -> Result<(), CoreError> {
    if queued >= READS_MAX {
        Err(retry(budget_ms))
    } else {
        Ok(())
    }
}

/// A `RetryLater` suggesting about `ms`, at least `RETRY_MIN_MS` and at
/// most 1 s.
pub(crate) fn retry(ms: u64) -> CoreError {
    // The clamp keeps the value far below u32::MAX.
    CoreError::RetryLater { ms: ms.clamp(RETRY_MIN_MS, RETRY_MAX_MS) as u32 }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn idle() -> Load {
        Load { oldest_unapplied: None, unapplied_bytes: 0, prepares: 0, memory: MemoryLevel::Normal, disk_full: false }
    }

    #[test]
    fn idle_group_admits() {
        assert_eq!(admit_write(&idle(), Mono(5_000_000_000), 50, 200), Ok(()));
    }

    #[test]
    fn young_backlog_admits() {
        let load = Load { oldest_unapplied: Some(Mono(0)), ..idle() };
        assert_eq!(admit_write(&load, Mono(10_000_000), 50, 200), Ok(()));
    }

    #[test]
    fn old_backlog_refuses_with_overrun() {
        let load = Load { oldest_unapplied: Some(Mono(0)), ..idle() };
        let now = Mono(80_000_000); // 80 ms + 0.2 ms close > 50 ms
        assert_eq!(admit_write(&load, now, 50, 200), Err(CoreError::RetryLater { ms: 31 }), "30.2 ms rounded up");
    }

    #[test]
    fn a_small_overrun_still_waits_the_minimum() {
        let load = Load { oldest_unapplied: Some(Mono(0)), ..idle() };
        let now = Mono(50_000_000); // 50 ms + 0.2 ms close: 0.2 ms over
        assert_eq!(admit_write(&load, now, 50, 200), Err(CoreError::RetryLater { ms: RETRY_MIN_MS as u32 }));
    }

    #[test]
    fn background_work_is_held_on_a_full_pipeline_or_memory() {
        assert!(!hold_background(&idle()));
        assert!(!hold_background(&Load { memory: MemoryLevel::Shrink, prepares: PREPARES_MAX, ..idle() }));
        assert!(hold_background(&Load { memory: MemoryLevel::Refuse, ..idle() }));
        assert!(hold_background(&Load { unapplied_bytes: UNAPPLIED_BYTES_MAX, ..idle() }));
        assert!(hold_background(&Load { disk_full: true, ..idle() }));
    }

    #[test]
    fn byte_cap_refuses() {
        let load = Load { unapplied_bytes: UNAPPLIED_BYTES_MAX, ..idle() };
        assert!(matches!(admit_write(&load, Mono(0), 50, 200), Err(CoreError::RetryLater { .. })));
    }

    #[test]
    fn prepare_cap_refuses() {
        let load = Load { prepares: PREPARES_MAX, ..idle() };
        assert!(matches!(admit_write(&load, Mono(0), 50, 200), Err(CoreError::RetryLater { .. })));
    }

    #[test]
    fn memory_refuse_refuses_writes() {
        let load = Load { memory: MemoryLevel::Refuse, ..idle() };
        assert_eq!(admit_write(&load, Mono(0), 50, 200), Err(CoreError::RetryLater { ms: 50 }));
    }

    #[test]
    fn refusals_name_their_reason() {
        let why = |load: Load, now: u64| write_refusal(&load, Mono(now), 50, 200).map(|(r, _)| r);
        assert_eq!(why(idle(), 0), None);
        assert_eq!(why(Load { memory: MemoryLevel::Refuse, ..idle() }, 0), Some(Refusal::Memory));
        assert_eq!(why(Load { prepares: PREPARES_MAX, ..idle() }, 0), Some(Refusal::Pipeline));
        assert_eq!(why(Load { unapplied_bytes: UNAPPLIED_BYTES_MAX, ..idle() }, 0), Some(Refusal::Pipeline));
        assert_eq!(why(Load { oldest_unapplied: Some(Mono(0)), ..idle() }, 80_000_000), Some(Refusal::Wait));
    }

    #[test]
    fn memory_shrink_still_admits() {
        let load = Load { memory: MemoryLevel::Shrink, ..idle() };
        assert_eq!(admit_write(&load, Mono(0), 50, 200), Ok(()));
    }

    #[test]
    fn memory_levels() {
        assert_eq!(memory_level(0, 1000), MemoryLevel::Normal);
        assert_eq!(memory_level(849, 1000), MemoryLevel::Normal);
        assert_eq!(memory_level(850, 1000), MemoryLevel::Shrink);
        assert_eq!(memory_level(1000, 1000), MemoryLevel::Refuse);
    }

    #[test]
    fn cache_gives_way_first() {
        assert_eq!(cache_target(900, 1000, 300), 200, "100 over 80 %");
        assert_eq!(cache_target(900, 1000, 50), 0, "the cache alone is not enough");
        assert_eq!(cache_target(700, 1000, 300), 300);
    }

    const MS: u64 = 1_000_000;

    /// A write decoded at `at_ms - waited_ms` completed at `at_ms`.
    fn done(g: &mut WriteGate, at_ms: u64, waited_ms: u64) {
        g.completed(Mono((at_ms - waited_ms) * MS), Mono(at_ms * MS));
    }

    fn refuses(g: &mut WriteGate, at_ms: u64) -> bool {
        g.refuses(Mono(at_ms * MS))
    }

    /// A gate whose first interval runs from 1,000 ms to 1,100 ms, with a
    /// base of 0 (an earlier interval had a write with no wait), so waits
    /// count whole against the target.
    fn gate() -> WriteGate {
        let mut g = WriteGate::new(10, 100);
        assert!(!refuses(&mut g, 1_000), "starts open");
        set_base(&mut g, 0);
        g
    }

    /// Put `ms` as the least wait of the latest judged interval: the slot
    /// overwritten last, so it stays in the base for `BASE_INTERVALS` rolls.
    fn set_base(g: &mut WriteGate, ms: u64) {
        let latest = (g.next_min + BASE_INTERVALS - 1) % BASE_INTERVALS;
        g.mins[latest] = ms * MS;
    }

    /// A gate that is already rolling, with no base yet.
    fn bare_gate() -> WriteGate {
        let mut g = WriteGate::new(10, 100);
        assert!(!refuses(&mut g, 1_000), "starts open");
        g
    }

    /// One interval per 100 ms from `from_ms`, each with one write that
    /// waited `waited_ms`, checked by the admission at the next boundary.
    fn intervals(g: &mut WriteGate, from_ms: u64, n: u64, waited_ms: u64) {
        for i in 0..n {
            done(g, from_ms + i * 100 + 50, waited_ms);
            refuses(g, from_ms + (i + 1) * 100);
        }
    }

    #[test]
    fn share_rises_one_step_per_standing_interval() {
        let mut g = gate();
        done(&mut g, 1_010, 30);
        done(&mut g, 1_050, 11);
        assert!(!refuses(&mut g, 1_099), "judged only when the interval ends");
        assert_eq!(g.share(), 0);
        refuses(&mut g, 1_100);
        assert_eq!(g.share(), 1, "even the fastest waited over 10 ms");
        intervals(&mut g, 1_100, 2, 20);
        assert_eq!(g.share(), 3);
    }

    #[test]
    fn one_fast_write_keeps_the_share() {
        let mut g = gate();
        done(&mut g, 1_010, 300);
        done(&mut g, 1_050, 10);
        refuses(&mut g, 1_100);
        assert_eq!(g.share(), 0, "10 ms is not above the target");
    }

    #[test]
    fn share_is_capped_so_some_writes_pass() {
        let mut g = gate();
        intervals(&mut g, 1_000, 20, 20);
        assert_eq!(g.share(), SHARE_MAX);
        let refused = (0..SHARE_STEPS).filter(|_| refuses(&mut g, 3_010)).count();
        assert_eq!(refused, 15, "one of every 16 still gets through");
    }

    #[test]
    fn share_falls_one_step_per_good_or_empty_interval() {
        let mut g = gate();
        intervals(&mut g, 1_000, 3, 20);
        assert_eq!(g.share(), 3);
        intervals(&mut g, 1_300, 1, 2);
        assert_eq!(g.share(), 2, "the fastest was under the target");
        refuses(&mut g, 1_450);
        refuses(&mut g, 1_500);
        assert_eq!(g.share(), 1, "no write completed in 1,400..1,500");
    }

    #[test]
    fn a_whole_quiet_interval_resets_the_share() {
        let mut g = gate();
        intervals(&mut g, 1_000, 3, 20);
        assert_eq!(g.share(), 3);
        // No event from 1,300 to 1,550: the interval 1,400..1,500 was empty.
        refuses(&mut g, 1_550);
        assert_eq!(g.share(), 0);
    }

    #[test]
    fn refusals_are_every_kth_check_spread_evenly() {
        let mut g = gate();
        // Shares 1..4 at the four boundary checks leave a debt of 10/16.
        intervals(&mut g, 1_000, 4, 20);
        assert_eq!(g.share(), 4);
        // 4/16: every 4th check, deterministically.
        let refused: Vec<usize> = (0..16).filter(|_| refuses(&mut g, 1_410)).collect();
        assert_eq!(refused, vec![1, 5, 9, 13]);
    }

    #[test]
    fn gate_rolls_from_the_event_that_ends_an_interval() {
        let mut g = gate();
        // This completion ends the first interval (empty) and starts the
        // next one at 1,130, which it counts in.
        done(&mut g, 1_130, 50);
        refuses(&mut g, 1_229);
        assert_eq!(g.share(), 0);
        refuses(&mut g, 1_230);
        assert_eq!(g.share(), 1);
    }

    #[test]
    fn service_time_alone_is_not_a_queue() {
        // With fsync on every write waits ~14 ms, over the 10 ms
        // target, with no queue at all: the share must stay 0.
        let mut g = bare_gate();
        intervals(&mut g, 1_000, 20, 14);
        assert_eq!(g.share(), 0);
        assert!(!(0..SHARE_STEPS).any(|_| refuses(&mut g, 3_010)));
    }

    #[test]
    fn waits_count_above_the_base() {
        let mut g = bare_gate();
        intervals(&mut g, 1_000, 1, 14);
        assert_eq!(g.share(), 0, "the first interval makes the base");
        intervals(&mut g, 1_100, 1, 24);
        assert_eq!(g.share(), 0, "10 ms above the base is not over the target");
        intervals(&mut g, 1_200, 3, 25);
        assert_eq!(g.share(), 3, "11 ms above the base is a standing queue");
    }

    #[test]
    fn the_base_forgets_old_intervals() {
        let mut g = bare_gate();
        intervals(&mut g, 1_000, 1, 1);
        intervals(&mut g, 1_100, 50, 30);
        assert_eq!(g.share(), SHARE_MAX, "29 ms over a 1 ms base");
        // Once the 1 ms interval left the window, 30 ms is the base: the
        // share falls back.
        intervals(&mut g, 6_100, 150, 30);
        assert_eq!(g.share(), 0);
    }

    #[test]
    fn a_stall_keeps_raising_the_share() {
        let mut g = gate();
        intervals(&mut g, 1_000, 3, 20);
        assert_eq!(g.share(), 3);
        // From 1,300 nothing completes; a batch proposed at 1,250 stays
        // unapplied and its leader tells every 50 ms tick.
        for at in [1_350, 1_400, 1_450, 1_500, 1_550, 1_600] {
            g.unapplied(Mono(1_250 * MS), Mono(at * MS));
        }
        assert_eq!(g.share(), 6, "1,300..1,400, 1,400..1,500 and 1,500..1,600 were stalled");
        // A young unapplied batch is no stall: the empty interval lowers it.
        g.unapplied(Mono(1_640 * MS), Mono(1_650 * MS));
        refuses(&mut g, 1_700);
        assert_eq!(g.share(), 5);
    }

    #[test]
    fn a_stall_after_a_quiet_gap_does_not_reset_the_share() {
        let mut g = gate();
        intervals(&mut g, 1_000, 3, 20);
        assert_eq!(g.share(), 3);
        // No event from 1,300 to 1,550, but the batch proposed at 1,290 is
        // still unapplied: a stall, not an idle engine.
        g.unapplied(Mono(1_290 * MS), Mono(1_550 * MS));
        assert_eq!(g.share(), 4);
    }

    /// One group's log stalls, and the others' writes pass as ever.
    #[test]
    fn a_stall_that_other_writes_pass_does_not_raise_the_share() {
        let mut g = gate();
        for i in 0..20 {
            let at = 1_000 + i * 100;
            done(&mut g, at + 10, 1);
            g.unapplied(Mono(500 * MS), Mono((at + 50) * MS));
        }
        assert_eq!(g.share(), 0);
    }

    /// Every write waits longer than an interval, for so long that it is the
    /// base: still a stall.
    #[test]
    fn a_stall_that_every_write_waits_for_raises_the_share() {
        let mut g = gate();
        for i in 0..20 {
            let at = 1_000 + i * 100;
            done(&mut g, at + 10, 150);
            g.unapplied(Mono((at - 60) * MS), Mono((at + 50) * MS));
        }
        assert_eq!(g.share(), SHARE_MAX);
    }

    #[test]
    fn unapplied_does_nothing_when_off() {
        let mut g = WriteGate::new(0, 100);
        g.unapplied(Mono(0), Mono(5_000 * MS));
        refuses(&mut g, 6_000);
        assert_eq!(g.share(), 0);
    }

    #[test]
    fn gate_off_at_target_zero() {
        let mut g = WriteGate::new(0, 100);
        intervals(&mut g, 1_000, 5, 50);
        assert_eq!(g.share(), 0);
        assert!(!refuses(&mut g, 9_000));
    }

    #[test]
    fn read_queue_cap() {
        assert_eq!(admit_read(READS_MAX - 1, 50), Ok(()));
        assert!(admit_read(READS_MAX, 50).is_err());
    }

    #[test]
    fn retry_is_clamped() {
        assert_eq!(retry(0), CoreError::RetryLater { ms: 5 });
        assert_eq!(retry(6), CoreError::RetryLater { ms: 6 });
        assert_eq!(retry(u64::MAX), CoreError::RetryLater { ms: 1_000 });
    }

    #[test]
    fn zero_interval_does_not_silently_disable_write_gate() {
        let mut g = WriteGate::new(10, 0);
        assert!(!refuses(&mut g, 1_000));
        done(&mut g, 1_000, 1);
        refuses(&mut g, 1_001);
        done(&mut g, 1_001, 50);
        refuses(&mut g, 1_002);
        assert!(g.share() > 0, "zero interval must not silently disable standing-queue control");
    }
}
