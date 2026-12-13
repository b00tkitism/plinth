//! O(1) hash maps for the engine's hot paths.
//!
//! The hasher has a fixed seed, so a map built by the same sequence of
//! inserts and removes iterates in the same order on every run (the
//! deterministic simulation depends on it). Two replicas can still build
//! the same map in a different order (one restored from a snapshot, one
//! that applied the log), so nothing replicated may depend on iteration
//! order: sort first, or use a structure that keeps order.

use std::collections::{HashMap, HashSet};

/// The fixed-seed hasher.
pub type FastHasher = foldhash::fast::FixedState;

/// A hash map with the fixed-seed hasher.
pub type FastMap<K, V> = HashMap<K, V, FastHasher>;

/// A hash set with the fixed-seed hasher.
pub type FastSet<K> = HashSet<K, FastHasher>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_same_inserts_iterate_in_the_same_order() {
        let build = || {
            let mut m: FastMap<u64, u64> = FastMap::default();
            for i in 0..1000u64 {
                m.insert(i.wrapping_mul(0x9E37_79B9_7F4A_7C15), i);
            }
            m.into_iter().collect::<Vec<_>>()
        };
        assert_eq!(build(), build());
    }
}
