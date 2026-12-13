//! Identifiers. All are plain integers with a type around them.

use serde::{Deserialize, Serialize};

macro_rules! id_type {
    ($(#[$doc:meta])* $name:ident, $inner:ty) => {
        $(#[$doc])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize)]
        pub struct $name(pub $inner);
    };
}

id_type!(
    /// One engine process. Also its Raft id in every group it belongs to.
    /// Unique across all DCs.
    NodeId, u64
);
id_type!(
    /// One replicated log (3 voters in the home DC, plus learners; or a
    /// lone voter with `voters = 1`).
    GroupId, u32
);
id_type!(
    /// One of [`VSHARDS`] fixed partitions of keys.
    VShardId, u16
);
id_type!(
    /// Version of the vshard map (vshard -> group). Bumped by every compare-and-swap.
    MapEpoch, u64
);
id_type!(
    /// Version of a key's home-DC directory entry.
    DirEpoch, u64
);
id_type!(
    /// Sequence number inside one delivery stream. First delivery is 1.
    StreamSeq, u64
);
id_type!(
    /// Client-chosen id of any other write, used for deduplication.
    RequestId, u64
);
id_type!(
    /// A data center.
    DcId, u16
);
id_type!(
    /// Raft log index.
    LogIndex, u64
);

/// Number of vshards per DC. Fixed forever: changing it re-homes every key.
pub const VSHARDS: u32 = 16_384;

/// One key: an ordered container of the engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Key {
    /// The key's kind, opaque to the core: the engine gives each value its
    /// meaning and refuses the ones it does not know.
    pub kind: u8,
    /// The key's id inside its kind.
    pub id: u64,
}

impl Key {
    /// The key `id` of kind `kind`.
    pub const fn new(kind: u8, id: u64) -> Self {
        Self { kind, id }
    }
    /// The vshard this key belongs to. Stable forever (see [`vshard_of`]).
    pub fn vshard(self) -> VShardId {
        vshard_of(self)
    }
}

/// Maps a key to its vshard.
///
/// FROZEN: this function and its constants must never change, because every
/// stored key is placed by it.
pub fn vshard_of(key: Key) -> VShardId {
    // splitmix64 finaliser over (kind, id).
    let mut z = key.id ^ (u64::from(key.kind) << 63) ^ 0x9E37_79B9_7F4A_7C15;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    // VSHARDS fits in u16, so the cast cannot truncate.
    VShardId((z % u64::from(VSHARDS)) as u16)
}

/// One ordered delivery stream between two groups. Its state
/// is group state at both ends: at most one stream per pair of groups that
/// talk, never one per vshard pair. Both ends carry their DC.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct StreamKey {
    /// Source DC.
    pub src_dc: DcId,
    /// Source group.
    pub src_group: GroupId,
    /// Destination DC.
    pub dst_dc: DcId,
    /// Destination group.
    pub dst_group: GroupId,
}

/// A destination key and its home DC, as the caller resolved it from the
/// directory. If the key has moved since, its old home bounces the entry
/// back to its source naming the new home, and the source sends it there
///.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct KeyAt {
    /// The key.
    pub key: Key,
    /// Its home DC.
    pub dc: DcId,
}

/// A unit that can be frozen, moved and activated.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum MoveUnit {
    /// A whole vshard (between groups of one DC).
    VShard(VShardId),
    /// One key (a home-DC move).
    Key(Key),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vshard_is_in_range_and_spread() {
        let mut seen = std::collections::HashSet::new();
        for id in 0..100_000u64 {
            let v = vshard_of(Key::new(0, id));
            assert!(u32::from(v.0) < VSHARDS);
            seen.insert(v);
        }
        assert!(seen.len() > (VSHARDS as usize) * 9 / 10);
    }

    #[test]
    fn vshard_is_frozen() {
        // Golden values: if this test fails, vshard_of changed. Never accept that.
        let a = vshard_of(Key::new(0, 1));
        let b = vshard_of(Key::new(1, 1));
        assert_ne!(a, b);
        assert_eq!([a, b, vshard_of(Key::new(7, u64::MAX))], GOLDEN);
    }

    const GOLDEN: [VShardId; 3] = [VShardId(11_296), VShardId(7_847), VShardId(6_168)];

    #[test]
    fn only_the_lowest_kind_bit_moves_a_key() {
        // `kind << 63` keeps only the kind's lowest bit: kinds 0 and 2 hash
        // alike. Harmless (the keys differ) and frozen: never "fix" it.
        for id in [0u64, 1, 7, 1 << 40, u64::MAX] {
            assert_eq!(vshard_of(Key::new(2, id)), vshard_of(Key::new(0, id)));
            assert_ne!(Key::new(2, id), Key::new(0, id));
        }
    }

    #[test]
    fn new_sets_both_fields() {
        assert_eq!(Key::new(7, 3), Key { kind: 7, id: 3 });
    }
}
