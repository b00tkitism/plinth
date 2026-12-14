//! Bounded per-thread pool of cleared `Vec<u8>` buffers bucketed by
//! power-of-two capacity, so runtime IO reads (`Output::Read`), socket
//! receives (`RecvOne` / `RecvRing`), sends (taken by the node, given
//! back by the runtime once sent) and warm segment appends (a slice's step,
//! given back once written) reuse existing allocations without churning
//! the allocator or tripping page faults.

use std::cell::RefCell;

/// Smallest pooled capacity (256 B: a node's first send buffer).
pub const MIN_BYTES: usize = 1 << MIN_SHIFT;
/// Largest pooled capacity (8 MiB: a busy group's slice step).
pub const MAX_BYTES: usize = 1 << MAX_SHIFT;

const MIN_SHIFT: u32 = 8;
const MAX_SHIFT: u32 = 23;
const BUCKETS: usize = (MAX_SHIFT - MIN_SHIFT + 1) as usize;
/// Cap per bucket in bytes (4 MiB, clamped to 4..=128 buffers per bucket).
const BUCKET_BYTES_CAP: usize = 4 << 20;
/// Total pooled bytes per thread (16 MiB).
const TOTAL_BYTES_CAP: usize = 16 << 20;

struct Pool {
    buckets: [Vec<Vec<u8>>; BUCKETS],
    bytes: usize,
}

impl Pool {
    const fn new() -> Self {
        Self { buckets: [const { Vec::new() }; BUCKETS], bytes: 0 }
    }
}

thread_local! {
    static POOL: RefCell<Pool> = const { RefCell::new(Pool::new()) };
}

fn bucket_index(cap: usize) -> Option<usize> {
    if !(MIN_BYTES..=MAX_BYTES).contains(&cap) || !cap.is_power_of_two() {
        return None;
    }
    Some((cap.trailing_zeros() - MIN_SHIFT) as usize)
}

fn max_buffers_for(cap: usize) -> usize {
    (BUCKET_BYTES_CAP / cap).clamp(4, 128)
}

/// Take an empty buffer with capacity at least `min_cap` (rounded up to a
/// power of two within `[MIN_BYTES, MAX_BYTES]`). Smaller requests return an
/// unpooled `Vec::with_capacity(min_cap)`.
pub fn take(min_cap: usize) -> Vec<u8> {
    if min_cap == 0 {
        return Vec::new();
    }
    if min_cap < MIN_BYTES {
        return Vec::with_capacity(min_cap);
    }
    let cap = min_cap.next_power_of_two();
    let Some(idx) = bucket_index(cap) else {
        return Vec::with_capacity(min_cap);
    };
    let reused = POOL
        .try_with(|p| {
            let Ok(mut p) = p.try_borrow_mut() else { return None };
            let buf = p.buckets[idx].pop()?;
            p.bytes = p.bytes.saturating_sub(buf.capacity());
            Some(buf)
        })
        .ok()
        .flatten();
    reused.unwrap_or_else(|| Vec::with_capacity(cap))
}

/// Return a buffer to the current thread's pool if its capacity is a pooled
/// power of two and the pool is under its byte and per-bucket caps.
pub fn recycle(mut buf: Vec<u8>) {
    let cap = buf.capacity();
    let Some(idx) = bucket_index(cap) else {
        return;
    };
    buf.clear();
    let limit = max_buffers_for(cap);
    let _ = POOL.try_with(|p| {
        let Ok(mut p) = p.try_borrow_mut() else { return };
        if p.buckets[idx].len() < limit && p.bytes + cap <= TOTAL_BYTES_CAP {
            p.bytes += cap;
            p.buckets[idx].push(buf);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn clear_pool() {
        let _ = POOL.try_with(|p| {
            if let Ok(mut p) = p.try_borrow_mut() {
                for b in &mut p.buckets {
                    b.clear();
                }
                p.bytes = 0;
            }
        });
    }

    #[test]
    fn take_and_recycle_reuses_power_of_two_buffers() {
        clear_pool();
        assert_eq!(take(0).capacity(), 0);
        let mut v = take(50_000);
        assert_eq!(v.capacity(), 64 << 10);
        v.extend_from_slice(&[1, 2, 3]);
        let ptr = v.as_ptr();
        recycle(v);
        let v2 = take(60_000);
        assert!(v2.is_empty());
        assert_eq!(v2.capacity(), 64 << 10);
        assert_eq!(v2.as_ptr(), ptr);
        recycle(v2);
        clear_pool();
    }

    #[test]
    fn non_power_of_two_and_oversize_are_not_pooled() {
        clear_pool();
        recycle(Vec::with_capacity(12_345));
        recycle(Vec::with_capacity(128));
        recycle(Vec::with_capacity(2 * MAX_BYTES));
        let bytes = POOL.with(|p| p.borrow().bytes);
        assert_eq!(bytes, 0);
        assert_eq!(take(200).capacity(), 200);
        assert_eq!(take(2 * MAX_BYTES).capacity(), 2 * MAX_BYTES);
        clear_pool();
    }

    #[test]
    fn pool_respects_bucket_and_total_caps() {
        clear_pool();
        let cap = 64 << 10;
        let limit = max_buffers_for(cap);
        for _ in 0..(limit + 10) {
            recycle(Vec::with_capacity(cap));
        }
        let (count, bytes) = POOL.with(|p| (p.borrow().buckets[bucket_index(cap).unwrap()].len(), p.borrow().bytes));
        assert_eq!(count, limit);
        assert!(bytes <= TOTAL_BYTES_CAP);
        for _ in 0..8 {
            recycle(Vec::with_capacity(1 << 20));
        }
        let bytes = POOL.with(|p| p.borrow().bytes);
        assert!(bytes <= TOTAL_BYTES_CAP);
        clear_pool();
    }
}
