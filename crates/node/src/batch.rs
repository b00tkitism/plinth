//! Group commit on the leader: commands are collected into one
//! batch that closes after `Env::batch_close_us` or `batch_close_bytes`, then the
//! whole batch is one Raft entry. The leader closes a batch at once when it
//! opens on an idle group (nothing of its own in flight).
//!
//! Commands nobody waits for (`push_idle`: delivery acks) open no batch of
//! their own: they stay for the next command somebody waits for, at most
//! `COMPANY_US`, and share its round.

use crate::sink::Waiter;
use plinth_core::cmd::Batch;
use plinth_core::LogTime;
use plinth_state::hooks::LeaderEngine;

/// Most commands per batch. A schedule id is `(index << 16) | position`, so
/// a batch must stay below 65,536 commands; this leaves a wide margin.
pub(crate) const BATCH_CMDS_MAX: usize = 16_384;

/// The longest a command nobody waits for stays in the open batch without
/// one somebody waits for, in microseconds. Far below what acts on a late
/// delivery ack (the source resends after a second), far above the gap
/// between two batches of a group with work.
pub(crate) const COMPANY_US: u64 = 5_000;

/// What `push` did.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Push {
    /// First command of a new batch that somebody waits for: the leader
    /// closes it at once if its group is idle, else arms the close timer.
    Opened,
    /// First command of a new batch, and nobody waits for it: the leader
    /// arms the close timer with `COMPANY_US`.
    Kept,
    /// Added to the open batch.
    Added,
    /// The batch reached its size limit: close it now.
    Full,
}

/// Why the leader closes its open batch (counted in `BatchCloses`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Close {
    /// Opened on an idle group: nothing to wait behind.
    Idle,
    /// The window (`Env::batch_close_us`) ended.
    Window,
    /// The size limit was reached.
    Full,
    /// Anything else; also closes an empty batch.
    Other,
}

/// The open batch of one group leader, of engine `E`'s commands.
pub(crate) struct Batcher<E: LeaderEngine> {
    cmds: Vec<E::Cmd>,
    waiters: Vec<Waiter>,
    previous_len: usize,
    bytes: usize,
    close_bytes: usize,
    timer: Option<u64>,
    /// Somebody waits for a command of the open batch.
    awaited: bool,
    last_time: LogTime,
}

impl<E: LeaderEngine> Batcher<E> {
    /// An empty batcher. `last_time` is the time of the last batch in the log.
    pub fn new(close_bytes: usize, last_time: LogTime) -> Self {
        Self {
            cmds: Vec::new(),
            waiters: Vec::new(),
            previous_len: 0,
            bytes: 0,
            // A zero limit would close on every command; one command per
            // batch is the most that makes sense.
            close_bytes: close_bytes.max(1),
            timer: None,
            awaited: false,
            last_time,
        }
    }

    /// True if no command is waiting.
    pub fn is_empty(&self) -> bool {
        self.cmds.is_empty()
    }

    /// Approximate bytes of the open batch.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// True if the open batch is non-empty and adding a command of `bytes`
    /// would push it past `close_bytes` (so the caller must close the open
    /// batch first rather than overflowing past `close_bytes`).
    #[inline]
    pub fn would_overflow(&self, bytes: usize) -> bool {
        !self.cmds.is_empty() && self.bytes.saturating_add(bytes) > self.close_bytes
    }

    /// Add one command somebody waits for.
    #[cfg(test)]
    #[inline]
    pub fn push(&mut self, cmd: E::Cmd, waiter: Waiter) -> Push {
        let bytes = E::cmd_bytes(&cmd);
        self.push_sized(cmd, bytes, waiter)
    }

    /// Add one command somebody waits for, using precomputed estimate `bytes`.
    #[inline]
    pub fn push_sized(&mut self, cmd: E::Cmd, bytes: usize, waiter: Waiter) -> Push {
        let first = !std::mem::replace(&mut self.awaited, true);
        self.add_sized(cmd, bytes, waiter, if first { Push::Opened } else { Push::Added })
    }

    /// Add one command nobody waits for; `waiter` acts once it applied.
    #[cfg(test)]
    pub fn push_idle(&mut self, cmd: E::Cmd, waiter: Waiter) -> Push {
        let bytes = E::cmd_bytes(&cmd);
        self.push_idle_sized(cmd, bytes, waiter)
    }

    /// Add one command nobody waits for, using precomputed estimate `bytes`.
    pub fn push_idle_sized(&mut self, cmd: E::Cmd, bytes: usize, waiter: Waiter) -> Push {
        let first = self.cmds.is_empty();
        self.add_sized(cmd, bytes, waiter, if first { Push::Kept } else { Push::Added })
    }

    /// Add one command; `Push::Full` or `did`.
    #[inline]
    fn add_sized(&mut self, cmd: E::Cmd, bytes: usize, waiter: Waiter, did: Push) -> Push {
        self.bytes = self.bytes.saturating_add(bytes);
        // An applied batch may have returned either allocation already.
        // If still in flight, size the next one from the last batch.
        if self.cmds.is_empty() {
            self.cmds.reserve_exact(self.previous_len);
            self.waiters.reserve_exact(self.previous_len);
        }
        self.cmds.push(cmd);
        self.waiters.push(waiter);
        if self.bytes >= self.close_bytes || self.cmds.len() >= BATCH_CMDS_MAX {
            Push::Full
        } else {
            did
        }
    }

    /// Remember the timer armed for the open batch.
    pub fn set_timer(&mut self, seq: u64) {
        self.timer = Some(seq);
    }

    /// True if `seq` is the timer of the open batch (older timers are stale).
    pub fn is_timer(&self, seq: u64) -> bool {
        self.timer == Some(seq)
    }

    /// The time to stamp now: the wall clock, never below the last batch.
    pub fn stamp(&self, wall_ms: u64) -> LogTime {
        LogTime(wall_ms).max(self.last_time)
    }

    /// A batch time seen in the log (replay, or another leader's batches).
    pub fn observe_time(&mut self, time: LogTime) {
        self.last_time = self.last_time.max(time);
    }

    /// Close the open batch, stamped with `max(wall_ms, previous)`; none
    /// while it is empty.
    pub fn take(&mut self, wall_ms: u64) -> Option<(Batch<E::Cmd>, Vec<Waiter>)> {
        if self.cmds.is_empty() {
            return None;
        }
        Some(self.take_any(wall_ms))
    }

    /// Close the open batch even if it is empty (see `take`).
    pub fn take_any(&mut self, wall_ms: u64) -> (Batch<E::Cmd>, Vec<Waiter>) {
        let time = self.stamp(wall_ms);
        self.last_time = time;
        self.bytes = 0;
        self.timer = None;
        self.awaited = false;
        self.previous_len = self.cmds.len();
        let cmds = std::mem::take(&mut self.cmds);
        let waiters = std::mem::take(&mut self.waiters);
        (Batch { time, cmds }, waiters)
    }

    /// Reuse only empty storage. A burst must not pin large allocations
    /// on an idle group, and an open batch always owns its buffers.
    pub fn recycle_commands(&mut self, mut commands: Vec<E::Cmd>) {
        if self.cmds.capacity() == 0 && commands.capacity().saturating_mul(size_of::<E::Cmd>()) <= 64 * 1024 {
            commands.clear();
            self.cmds = commands;
        }
    }

    /// The caller drained these in reply order.
    pub fn recycle_waiters(&mut self, waiters: Vec<Waiter>) {
        debug_assert!(waiters.is_empty());
        if self.waiters.capacity() == 0 && waiters.capacity().saturating_mul(size_of::<Waiter>()) <= 64 * 1024 {
            self.waiters = waiters;
        }
    }

    /// Drop the open batch, returning its waiters (leadership lost).
    pub fn abandon(&mut self) -> Vec<Waiter> {
        self.cmds.clear();
        self.bytes = 0;
        self.timer = None;
        self.awaited = false;
        std::mem::take(&mut self.waiters)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::cmd::{CoreCmd, Slice};
    use plinth_kvtest::{Kv, KvCmd};

    type Batcher = super::Batcher<Kv>;

    fn slice() -> KvCmd {
        KvCmd::Core(CoreCmd::Slice(Slice { close: false }))
    }

    #[test]
    fn first_push_opens_then_adds() {
        let mut b = Batcher::new(1 << 20, LogTime(0));
        assert!(b.is_empty());
        assert_eq!(b.push(slice(), Waiter::Nobody), Push::Opened);
        assert_eq!(b.push(slice(), Waiter::Nobody), Push::Added);
        assert!(!b.is_empty());
    }

    #[test]
    fn closes_on_bytes() {
        // The limit is two commands' estimate: the first opens, the second fills.
        let mut b = Batcher::new(2 * Kv::cmd_bytes(&slice()), LogTime(0));
        assert_eq!(b.push(slice(), Waiter::Nobody), Push::Opened);
        assert_eq!(b.push(slice(), Waiter::Nobody), Push::Full);
        assert!(b.take(0).is_some());
        // A single command over the limit closes its batch at once.
        let mut b = Batcher::new(1, LogTime(0));
        assert_eq!(b.push(slice(), Waiter::Nobody), Push::Full);
    }

    #[test]
    fn closes_on_command_count() {
        let mut b = Batcher::new(usize::MAX, LogTime(0));
        for _ in 0..BATCH_CMDS_MAX - 1 {
            assert_ne!(b.push(slice(), Waiter::Nobody), Push::Full);
        }
        assert_eq!(b.push(slice(), Waiter::Nobody), Push::Full);
    }

    /// An empty batcher closes nothing with `take`; `take_any` closes an
    /// empty batch, stamped like any other, and then one with commands.
    #[test]
    fn only_take_any_closes_an_empty_batch() {
        let mut b = Batcher::new(1 << 20, LogTime(1_000));
        assert!(b.take(2_000).is_none());
        let (batch, waiters) = b.take_any(2_000);
        assert!(batch.cmds.is_empty() && waiters.is_empty());
        assert_eq!(batch.time, LogTime(2_000));
        b.push(slice(), Waiter::Nobody);
        let (batch, waiters) = b.take_any(1_500);
        assert_eq!((batch.cmds.len(), waiters.len(), batch.time), (1, 1, LogTime(2_000)));
        assert!(b.is_empty());
    }

    #[test]
    fn time_never_goes_back() {
        let mut b = Batcher::new(1 << 20, LogTime(1_000));
        b.push(slice(), Waiter::Nobody);
        let (batch, _) = b.take(500).expect("batch");
        assert_eq!(batch.time, LogTime(1_000));
        b.push(slice(), Waiter::Nobody);
        let (batch, _) = b.take(2_000).expect("batch");
        assert_eq!(batch.time, LogTime(2_000));
        b.push(slice(), Waiter::Nobody);
        let (batch, _) = b.take(1_500).expect("batch");
        assert_eq!(batch.time, LogTime(2_000));
    }

    #[test]
    fn observed_time_raises_the_floor() {
        let mut b = Batcher::new(1 << 20, LogTime(0));
        b.observe_time(LogTime(9_000));
        b.observe_time(LogTime(5_000));
        assert_eq!(b.stamp(1), LogTime(9_000));
    }

    #[test]
    fn take_returns_waiters_in_order_and_resets() {
        let mut b = Batcher::new(1 << 20, LogTime(0));
        b.push(slice(), Waiter::Slice { snapshot: false });
        b.push(slice(), Waiter::Nobody);
        b.set_timer(7);
        let (batch, waiters) = b.take(10).expect("batch");
        assert_eq!(batch.cmds.len(), 2);
        assert_eq!(waiters, vec![Waiter::Slice { snapshot: false }, Waiter::Nobody]);
        assert!(b.is_empty());
        assert!(!b.is_timer(7));
        assert!(b.take(10).is_none());
    }

    #[test]
    fn stale_timers_are_ignored() {
        let mut b = Batcher::new(1 << 20, LogTime(0));
        b.set_timer(3);
        assert!(b.is_timer(3));
        assert!(!b.is_timer(2));
    }

    #[test]
    fn abandon_returns_waiters() {
        let mut b = Batcher::new(1 << 20, LogTime(0));
        b.push(slice(), Waiter::Slice { snapshot: false });
        assert_eq!(b.abandon(), vec![Waiter::Slice { snapshot: false }]);
        assert!(b.is_empty());
        assert_eq!(b.bytes(), 0);
    }

    #[test]
    fn the_next_batch_starts_at_the_last_batch_size() {
        let mut b = Batcher::new(1 << 20, LogTime(0));
        for _ in 0..40 {
            b.push(slice(), Waiter::Nobody);
        }
        let _ = b.take(10).expect("batch");
        assert!(b.is_empty());
        b.push(slice(), Waiter::Nobody);
        assert!(b.cmds.capacity() >= 40 && b.waiters.capacity() >= 40);
    }

    #[test]
    fn applied_storage_is_reused_without_overwriting_new_work() {
        let mut b = Batcher::new(1 << 20, LogTime(0));
        b.push(slice(), Waiter::Nobody);
        let (batch, mut waiters) = b.take(1).unwrap();
        let ptrs = (batch.cmds.as_ptr(), waiters.as_ptr());
        waiters.clear();
        b.recycle_commands(batch.cmds);
        b.recycle_waiters(waiters);
        assert!(b.is_empty());
        b.push(slice(), Waiter::Slice { snapshot: true });
        b.recycle_commands(vec![slice()]);
        b.recycle_waiters(Vec::new());
        let (batch, waiters) = b.take(2).unwrap();
        assert_eq!((batch.cmds.as_ptr(), waiters.as_ptr()), ptrs);
        assert_eq!(batch.cmds.len(), 1);
        assert_eq!(waiters, [Waiter::Slice { snapshot: true }]);
        b.recycle_commands(Vec::with_capacity(65_537 / size_of::<KvCmd>() + 1));
        assert_eq!(b.cmds.capacity(), 0);
    }

    /// Commands nobody waits for open no batch; the first awaited one does,
    /// with them in front of it, and so it goes in the next batch.
    #[test]
    fn commands_nobody_waits_for_stay_until_an_awaited_one_opens_the_batch() {
        let mut b = Batcher::new(1 << 20, LogTime(0));
        for _ in 0..2 {
            assert_eq!(b.push_idle(slice(), Waiter::Nobody), Push::Kept);
            assert_eq!(b.push_idle(slice(), Waiter::Nobody), Push::Added);
            assert_eq!(b.push(slice(), Waiter::Nobody), Push::Opened);
            assert_eq!(b.push(slice(), Waiter::Nobody), Push::Added);
            assert_eq!(b.push_idle(slice(), Waiter::Nobody), Push::Added);
            assert_eq!(b.take(10).expect("batch").0.cmds.len(), 5);
        }
        assert_eq!(b.push(slice(), Waiter::Nobody), Push::Opened);
        b.abandon();
        assert_eq!(b.push(slice(), Waiter::Nobody), Push::Opened, "an abandoned batch is over");
    }

    #[test]
    fn commands_nobody_waits_for_fill_a_batch_too() {
        let mut b = Batcher::new(2 * Kv::cmd_bytes(&slice()), LogTime(0));
        assert_eq!(b.push_idle(slice(), Waiter::Nobody), Push::Kept);
        assert_eq!(b.push_idle(slice(), Waiter::Nobody), Push::Full);
    }

    #[test]
    fn would_overflow_signals_before_pushing_past_close_bytes() {
        let mut b = Batcher::new(100, LogTime(0));
        assert!(!b.would_overflow(150), "an empty batch accepts a single large command");
        assert_eq!(b.push_sized(slice(), 60, Waiter::Nobody), Push::Opened);
        assert!(!b.would_overflow(40), "exact fit stays in the same batch");
        assert!(b.would_overflow(41), "strict overflow closes the open batch first");
    }
}
