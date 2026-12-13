//! A latency histogram for the periodic stats lines: fixed log2 buckets of
//! microseconds, O(1) per value and no allocation, so hot paths can record
//! every request. Percentiles are bucket upper bounds (at most about twice
//! the true value), never above the exact maximum.

/// Bucket 0 holds 0 us; bucket `i` (1..=30) holds `2^(i-1) ..= 2^i - 1` us;
/// the last one holds everything from 2^30 us (about 18 minutes) up.
const BUCKETS: usize = 32;

/// Counts of values by log2 bucket, with the exact maximum.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Hist {
    counts: [u64; BUCKETS],
    count: u64,
    max_us: u64,
}

/// The bucket of `us`.
fn bucket(us: u64) -> usize {
    // Bit length of `us`: 0 for 0, 1 for 1, 2 for 2..=3, 3 for 4..=7, ...
    let bits = (u64::BITS - us.leading_zeros()) as usize;
    bits.min(BUCKETS - 1)
}

/// The largest value bucket `i` holds (the last bucket has no bound).
fn upper_us(i: usize) -> u64 {
    if i >= BUCKETS - 1 {
        u64::MAX
    } else {
        (1u64 << i) - 1
    }
}

impl Hist {
    /// Record one value of `ns` nanoseconds.
    pub fn record_ns(&mut self, ns: u64) {
        self.record_us(ns / 1_000);
    }

    /// Record one value of `us` microseconds.
    pub fn record_us(&mut self, us: u64) {
        self.counts[bucket(us)] += 1;
        self.count += 1;
        self.max_us = self.max_us.max(us);
    }

    /// Values recorded.
    pub fn count(&self) -> u64 {
        self.count
    }

    /// The largest value recorded, in microseconds (0 if none).
    pub fn max_us(&self) -> u64 {
        self.max_us
    }

    /// The value at `per_mille` (500 = median, 990 = p99), in
    /// microseconds: the upper bound of the bucket holding that rank,
    /// capped at the maximum. 0 if nothing was recorded.
    pub fn percentile_us(&self, per_mille: u64) -> u64 {
        // The rank of the value asked for, 1-based: at least the first.
        let rank = self.count.saturating_mul(per_mille.min(1_000)).div_ceil(1_000).max(1);
        let mut seen = 0u64;
        for (i, n) in self.counts.iter().enumerate() {
            seen += n;
            if seen >= rank {
                return upper_us(i).min(self.max_us);
            }
        }
        0
    }

    /// Add the values of `other`.
    pub fn merge(&mut self, other: &Hist) {
        for (a, b) in self.counts.iter_mut().zip(other.counts.iter()) {
            *a += b;
        }
        self.count += other.count;
        self.max_us = self.max_us.max(other.max_us);
    }

    /// `"p50 A p99 B max C us (n N)"`.
    pub fn describe(&self) -> String {
        format!("p50 {} p99 {} max {} us (n {})", self.percentile_us(500), self.percentile_us(990), self.max_us, self.count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_land_in_log2_buckets() {
        assert_eq!(bucket(0), 0);
        assert_eq!(bucket(1), 1);
        assert_eq!((bucket(2), bucket(3)), (2, 2));
        assert_eq!((bucket(4), bucket(7), bucket(8)), (3, 3, 4));
        assert_eq!(bucket(1 << 29), 30);
        assert_eq!(bucket(1 << 30), 31);
        assert_eq!(bucket(u64::MAX), 31, "the last bucket holds the rest");
        assert_eq!((upper_us(0), upper_us(1), upper_us(3), upper_us(31)), (0, 1, 7, u64::MAX));
    }

    #[test]
    fn nanoseconds_are_recorded_as_microseconds() {
        let mut h = Hist::default();
        h.record_ns(999);
        h.record_ns(2_500);
        assert_eq!((h.count(), h.max_us()), (2, 2));
        assert_eq!(h.percentile_us(500), 0, "999 ns is 0 us");
    }

    #[test]
    fn percentiles_are_bucket_bounds_capped_at_the_max() {
        let mut h = Hist::default();
        assert_eq!((h.percentile_us(500), h.percentile_us(990), h.max_us()), (0, 0, 0), "empty");
        // 98 values of 10 us (bucket 8..=15), 2 of 1,000 us (512..=1,023).
        for _ in 0..98 {
            h.record_us(10);
        }
        h.record_us(1_000);
        h.record_us(1_000);
        assert_eq!(h.percentile_us(500), 15);
        assert_eq!(h.percentile_us(980), 15, "rank 98 is still a 10 us value");
        assert_eq!(h.percentile_us(990), 1_000, "bucket bound 1,023 capped at the max");
        assert_eq!(h.percentile_us(1_000), 1_000);
        assert_eq!(h.percentile_us(0), 15, "rank 0 means the first value");
        let mut one = Hist::default();
        one.record_us(5_000_000_000);
        assert_eq!(one.percentile_us(500), 5_000_000_000, "last bucket: the max");
    }

    #[test]
    fn merge_adds_and_default_resets() {
        let mut a = Hist::default();
        a.record_us(3);
        let mut b = Hist::default();
        b.record_us(100);
        b.record_us(0);
        a.merge(&b);
        assert_eq!((a.count(), a.max_us()), (3, 100));
        assert_eq!(a.describe(), "p50 3 p99 100 max 100 us (n 3)");
        // A stats window ends by taking the histogram: the next starts empty.
        let taken = std::mem::take(&mut a);
        assert_eq!(taken.count(), 3);
        assert_eq!(a, Hist::default());
        assert_eq!(a.describe(), "p50 0 p99 0 max 0 us (n 0)");
    }
}
