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
    /// Holds its DC like a group id (`NodeId::in_dc`), so it is unique
    /// across all DCs by construction.
    NodeId, u64
);
id_type!(
    /// One replicated log (3 voters in the home DC, plus learners; or a
    /// lone voter with `voters = 1`).
    GroupId, u64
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

/// Group ids carry their DC, so no DC can ever give out another's: the
/// top 16 bits are the DC id, the low [`GroupId::DC_SHIFT`] bits the
/// group's number inside its DC, from 1. DC ids are 1 to [`DcId::MAX`];
/// each DC has 2^48 - 1 group ids. Id 0 (no group) is in no DC's range.
impl GroupId {
    /// Bits of a group id below its DC's part.
    pub const DC_SHIFT: u32 = 48;
    /// Highest group number inside one DC.
    pub const IN_DC_MAX: u64 = (1 << Self::DC_SHIFT) - 1;

    /// Group number `n` (from 1) of `dc`; `None` if `dc` or `n` is out of range.
    pub fn in_dc(dc: DcId, n: u64) -> Option<Self> {
        dc.check().ok()?;
        (1..=Self::IN_DC_MAX).contains(&n).then(|| Self((u64::from(dc.0) << Self::DC_SHIFT) | n))
    }

    /// The DC whose range holds this id; `None` for an id in no DC's range.
    pub fn dc(self) -> Option<DcId> {
        // The shift leaves 16 bits, so the cast cannot truncate.
        let dc = DcId((self.0 >> Self::DC_SHIFT) as u16);
        (self.0 & Self::IN_DC_MAX != 0 && dc.check().is_ok()).then_some(dc)
    }

    /// The group's number inside its DC.
    pub fn number(self) -> u64 {
        self.0 & Self::IN_DC_MAX
    }

    /// Whether this id is in `dc`'s range.
    pub fn is_in(self, dc: DcId) -> bool {
        self.dc() == Some(dc)
    }
}

/// Node ids carry their DC as group ids do: the top 16 bits are the DC id,
/// the low [`GroupId::DC_SHIFT`] bits the node's number inside its DC, from
/// 1. Two DCs never share a node id, whatever numbers they give out.
impl NodeId {
    /// Node number `n` (from 1) of `dc`; `None` if `dc` or `n` is out of range.
    pub fn in_dc(dc: DcId, n: u64) -> Option<Self> {
        GroupId::in_dc(dc, n).map(|g| Self(g.0))
    }

    /// The DC whose range holds this id; `None` for an id in no DC's range.
    pub fn dc(self) -> Option<DcId> {
        GroupId(self.0).dc()
    }

    /// The node's number inside its DC.
    pub fn number(self) -> u64 {
        self.0 & GroupId::IN_DC_MAX
    }

    /// Whether this id is in `dc`'s range.
    pub fn is_in(self, dc: DcId) -> bool {
        self.dc() == Some(dc)
    }
}

impl DcId {
    /// Highest DC id: a group id holds its DC in 16 bits (see [`GroupId`]).
    pub const MAX: DcId = DcId(u16::MAX);

    /// Refuse DC id 0, which names no DC.
    pub fn check(self) -> Result<(), String> {
        if self.0 != 0 {
            Ok(())
        } else {
            Err(format!("DC id 0 is out of range: DC ids are 1 to {}", Self::MAX.0))
        }
    }
}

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

/// One numbering of a group's outbox streams (`docs/DESIGN.md`, "Epochs"): the
/// later of two is the greater. The low half is the term of the leader that
/// started it; the high half is the group if it was restored from another, whose
/// id is lower. 0: none was started.
pub type SourceEpoch = u128;

/// The first source epoch of a group restored as `group` (`StreamEpoch::Adopt`):
/// above every epoch of the groups before it, whose ids are lower. Its own
/// leaders' epochs start above it, or equal it and change nothing.
pub fn restored_epoch(group: GroupId) -> SourceEpoch {
    SourceEpoch::from(group.0) << 64 | 1
}

/// A key whose home moved from this DC to another. A group restored from
/// before it let the key go has to let it go again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeftKey {
    /// The key.
    pub key: Key,
    /// The DC it moved to.
    pub dc: DcId,
    /// The directory epoch of that move.
    pub epoch: DirEpoch,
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
    fn group_ids_carry_their_dc() {
        assert_eq!(GroupId::in_dc(DcId(1), 1), Some(GroupId(0x0001_0000_0000_0001)));
        assert_eq!(GroupId::in_dc(DcId(1), GroupId::IN_DC_MAX), Some(GroupId(0x0001_FFFF_FFFF_FFFF)));
        assert_eq!(GroupId::in_dc(DcId::MAX, GroupId::IN_DC_MAX), Some(GroupId(u64::MAX)));
        for bad in [(DcId(0), 1), (DcId(1), 0), (DcId(1), 1 << 48)] {
            assert_eq!(GroupId::in_dc(bad.0, bad.1), None, "{bad:?}");
        }
        for dc in [DcId(1), DcId(2), DcId(256), DcId(17_000), DcId::MAX] {
            for n in [1, 2, 1 << 32, GroupId::IN_DC_MAX] {
                let g = GroupId::in_dc(dc, n).unwrap();
                assert_eq!((g.dc(), g.number()), (Some(dc), n));
                assert!(g.is_in(dc) && !g.is_in(DcId(dc.0 % u16::MAX + 1)));
            }
        }
        for none in [0, 1, 1 << 48, 0xFFFF_0000_0000_0000] {
            assert_eq!(GroupId(none).dc(), None, "{none:#x}");
        }
        assert!(DcId(0).check().unwrap_err().contains("1 to 65535"));
        assert!(DcId(256).check().is_ok() && DcId(u16::MAX).check().is_ok());
    }

    #[test]
    fn node_ids_carry_their_dc() {
        let (a, b) = (NodeId::in_dc(DcId(1), 7).unwrap(), NodeId::in_dc(DcId(2), 7).unwrap());
        assert_ne!(a, b, "the same number in two DCs is two nodes");
        assert_eq!((a.dc(), a.number(), b.dc(), b.number()), (Some(DcId(1)), 7, Some(DcId(2)), 7));
        assert!(a.is_in(DcId(1)) && !a.is_in(DcId(2)));
        assert_eq!(a.0, GroupId::in_dc(DcId(1), 7).unwrap().0, "one layout with group ids");
        for bad in [(DcId(0), 1), (DcId(1), 0), (DcId(1), 1 << 48)] {
            assert_eq!(NodeId::in_dc(bad.0, bad.1), None, "{bad:?}");
        }
        assert_eq!((NodeId(3).dc(), NodeId(0).dc()), (None, None), "a bare number is in no DC");
    }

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
