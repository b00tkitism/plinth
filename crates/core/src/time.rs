//! Time. Two kinds, never mixed:
//! - [`LogTime`]: wall-clock milliseconds stamped by the leader on each log
//!   batch. Every time-based rule in the state machine uses it.
//! - [`Mono`]: monotonic nanoseconds of the local machine. Used only for
//!   timers, timeouts and admission; never written to the log.

use serde::{Deserialize, Serialize};

/// Milliseconds since the Unix epoch, as stamped in a log batch.
/// Non-decreasing along the log.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize)]
pub struct LogTime(pub u64);

impl LogTime {
    /// `self - ms`, saturating at zero.
    pub fn minus_ms(self, ms: u64) -> Self {
        Self(self.0.saturating_sub(ms))
    }
    /// `self + ms`, saturating.
    pub fn plus_ms(self, ms: u64) -> Self {
        Self(self.0.saturating_add(ms))
    }
    /// Seconds since the epoch.
    pub fn unix_secs(self) -> u32 {
        u32::try_from(self.0 / 1000).unwrap_or(u32::MAX)
    }
}

/// Monotonic nanoseconds (CLOCK_MONOTONIC). Comparable across processes on
/// the same machine, never across machines.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize)]
pub struct Mono(pub u64);

impl Mono {
    /// `self + ms`, saturating.
    pub fn plus_ms(self, ms: u64) -> Self {
        Self(self.0.saturating_add(ms.saturating_mul(1_000_000)))
    }
    /// `self + us`, saturating.
    pub fn plus_us(self, us: u64) -> Self {
        Self(self.0.saturating_add(us.saturating_mul(1_000)))
    }
    /// Nanoseconds from `earlier` to `self`, zero if `earlier` is later.
    pub fn since(self, earlier: Mono) -> u64 {
        self.0.saturating_sub(earlier.0)
    }
}
