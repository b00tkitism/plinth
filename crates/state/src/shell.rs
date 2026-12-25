//! The shell's own helpers: this group as a stream end, outbox room,
//! unit activity and stream pruning.

use std::collections::BTreeMap;

use plinth_core::engine::{CoreError, CoreReply};
use plinth_core::{KeyAt, Key, DcId, GroupId, LogTime, MoveUnit, VShardId};

use crate::store::UnitStatus;
use crate::store::{bkey, BKey};
use crate::streams::{Dst, Streams, UNKNOWN_GROUP};
use crate::store::Unit;
use crate::hooks::ShellEngine;
use crate::Shell;

/// Lists up to this long are checked pairwise, without allocating (the
/// common send has one destination); longer ones through a set.
pub const PAIRWISE_MAX: usize = 32;

/// Suggested wait when an outbox is full.
const OUTBOX_FULL_RETRY_MS: u32 = 1_000;

impl<E: ShellEngine> Shell<E> {
    /// This group as a stream end: in a restored group the old one, until
    /// it took its streams over (`StreamEpoch::Adopt`).
    pub fn me(&self) -> Dst {
        self.outbox.me
    }

    /// The DC key `key` moved home to, if it moved away from here.
    pub fn moved_to(&self, key: Key) -> Option<DcId> {
        self.vshards.get(&key.vshard()).and_then(|vs| vs.away.get(&key)).copied()
    }

    /// Drop stream state that no longer matters (`Streams::prune`), and
    /// the marks of units gone from here that have nothing left in flight
    /// or held. Run by every `Slice`; what walks held entries or blocked
    /// keys waits for the walk over the positions (`Streams::prune`).
    pub(crate) fn prune_streams(&mut self) {
        let any_held = self.outbox.tally.held_total() > 0;
        let due = self.outbox.streams.prune(self.me(), self.outbox.tally.held_in_ram(), self.time);
        let (vshards, keys, held) = (&self.vshards, &self.units, &self.outbox.streams.held);
        let mut sources = None;
        let mut waits = |unit: &MoveUnit| match due {
            true => sources.get_or_insert_with(|| Streams::held_sources(held)).as_ref().is_none_or(|s| s.may_have(unit)),
            false => any_held,
        };
        self.outbox.streams.marks.retain(|unit, mark| {
            let here = match *unit {
                MoveUnit::VShard(v) => vshards.get(&v).is_some_and(|vs| vs.status == UnitStatus::Frozen),
                MoveUnit::Key(b) => keys.status_of(bkey(b)) == Some(UnitStatus::Frozen),
            };
            here || !mark.at.is_empty() || waits(unit)
        });
        let left = |b: Key| vshards.get(&b.vshard()).is_none_or(|vs| vs.away.contains_key(&b)) && keys.status_of(bkey(b)) != Some(UnitStatus::Inactive);
        if due {
            self.outbox.streams.prune_blocked(self.time, left);
        }
    }

    /// Room in the outbox for one entry to each of `dests`, going to the
    /// groups in `groups` (same order; a missing one is not known yet).
    /// Entries past the RAM cap move to disk at the next cut,
    /// so only the disk safety bound `outbox_disk_cap_per_dst` (group
    /// setting) refuses, and a slow destination group refuses only sends
    /// to itself.
    pub fn outbox_room(&self, dests: &[KeyAt], groups: &[Option<GroupId>]) -> CoreReply {
        let dst = |i: usize| -> Dst { (dests[i].dc, groups.get(i).copied().flatten().unwrap_or(UNKNOWN_GROUP)) };
        let full = |at: Dst, n: u64| self.outbox_waiting(at).saturating_add(n) > self.group_tune.outbox_disk_cap_per_dst;
        let refused = if dests.len() <= PAIRWISE_MAX {
            // Count each destination once, at its first occurrence; no
            // allocation for the common send.
            (0..dests.len()).any(|i| {
                let at = dst(i);
                let first = !(0..i).any(|j| dst(j) == at);
                first && full(at, (i..dests.len()).filter(|&j| dst(j) == at).count() as u64)
            })
        } else {
            let mut per_dst: BTreeMap<Dst, u64> = BTreeMap::new();
            for i in 0..dests.len() {
                *per_dst.entry(dst(i)).or_insert(0) += 1;
            }
            per_dst.into_iter().any(|(at, n)| full(at, n))
        };
        if refused {
            return Err(CoreError::RetryLater { ms: OUTBOX_FULL_RETRY_MS });
        }
        Ok(())
    }

    /// Entries waiting for `dst`: in RAM, on disk and held. Those held for
    /// a group of its DC that is not known count too: some may go to it.
    pub(crate) fn outbox_waiting(&self, dst: Dst) -> u64 {
        let tally = &self.outbox.tally;
        let unknown = if dst.1 == UNKNOWN_GROUP { 0 } else { tally.held((dst.0, UNKNOWN_GROUP)) };
        (tally.ram(dst) as u64).saturating_add(tally.disk(dst)).saturating_add(tally.held(dst)).saturating_add(unknown)
    }

    /// True if vshard `v` is active here (`unit_active` without the key).
    pub fn vshard_active(&self, v: VShardId) -> bool {
        self.vshards.get(&v).is_some_and(|v| v.status == UnitStatus::Active)
    }

    /// True if key `k` and its vshard are active here: a slice may change
    /// it. Frozen or imported units stay exactly as exported.
    pub fn unit_active(&self, k: &BKey) -> bool {
        self.vshard_active(k.0) && self.units.get(k).is_some_and(|b| b.status() == UnitStatus::Active)
    }

    /// True if key `key` is served here: its vshard is active, the key is
    /// not away, and it is not being moved on its own (`unit_active`
    /// needs the key to exist).
    pub fn key_served(&self, key: Key) -> bool {
        self.vshards.get(&key.vshard()).is_some_and(|vs| vs.status == UnitStatus::Active && !vs.away.contains_key(&key))
            && self.units.status_of(bkey(key)).is_none_or(|s| s == UnitStatus::Active)
    }

    /// Time of the last applied batch (restored from snapshots too). A new
    /// leader stamps its batches no earlier than this, so batch times never
    /// go backwards.
    pub fn last_time(&self) -> LogTime {
        self.time
    }

    /// True if run file `f` never changes again: a block file (a
    /// carried run's too), or a
    /// warm segment of this group that is not the open one. Another
    /// group's segment is not known here: never kept.
    pub fn immutable(&self, f: &plinth_core::cmd::RunFile) -> bool {
        match f {
            plinth_core::cmd::RunFile::Merged(_) | plinth_core::cmd::RunFile::Carried(_) => true,
            plinth_core::cmd::RunFile::Warm { group, seg } => *group == self.group && self.seg.as_ref().is_none_or(|o| o.index != *seg),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::streams::{Mark, VShard};
    use crate::tiny::{snapshot_units, TinyEngine};
    use crate::State;
    use plinth_core::config::Tune;
    use plinth_core::StreamKey;

    /// `prune_streams` must not call `Units::get` on evicted keys: two
    /// replicas with different eviction state must keep identical `marks`
    /// and record zero `cache_violations`, while preserving blocks of
    /// active/importing keys and pruning old blocks of departed keys.
    #[test]
    fn prune_streams_is_deterministic_and_does_not_touch_evicted_keys() {
        fn run<const M: u8>() {
            let k_active = Key::new(0, 7);
            let v = k_active.vshard();
            let same: Vec<Key> = (8..).map(|id| Key::new(0, id)).filter(|k| k.vshard() == v).take(3).collect();
            let (k_frozen, k_importing, k_left) = (same[0], same[1], same[2]);
            let s_in = StreamKey { src_dc: DcId(2), src_group: GroupId(2), dst_dc: DcId(1), dst_group: GroupId(1) };

            let setup = || {
                let mut r = State::<TinyEngine<M>>::new(GroupId(1), DcId(1), &Tune::default());
                r.sh.units.set_strict(true);
                r.sh.units.set_cache_budget(1);
                let mut vs = VShard::new(UnitStatus::Active, 1);
                vs.away.insert(k_importing, DcId(2));
                vs.away.insert(k_left, DcId(2));
                r.sh.vshards.insert(v, vs);
                r.sh.units.edit(bkey(k_active), |u| u.n = 5);
                r.sh.units.edit(bkey(k_frozen), |u| {
                    u.n = 6;
                    u.set_status(UnitStatus::Frozen);
                });
                r.sh.units.edit(bkey(k_importing), |u| {
                    u.n = 7;
                    u.set_status(UnitStatus::Inactive);
                });
                snapshot_units(&mut r, 10);
                r.sh.outbox.streams.marks.insert(MoveUnit::Key(k_active), Mark { epoch: 1, at: Vec::new() });
                r.sh.outbox.streams.marks.insert(MoveUnit::Key(k_frozen), Mark { epoch: 2, at: Vec::new() });
                r.sh.outbox.streams.block(s_in, k_active, LogTime(1));
                r.sh.outbox.streams.block(s_in, k_importing, LogTime(1));
                r.sh.outbox.streams.block(s_in, k_left, LogTime(1));
                r.sh.time = LogTime(8 * 86_400_000);
                r
            };

            let mut r1 = setup();
            let mut r2 = setup();
            r1.evict_all_clean();
            assert!(r1.sh.units.out_of_ram(bkey(k_active)), "mode {M}: evicted on replica 1");

            r1.sh.prune_streams();
            r2.sh.prune_streams();

            assert_eq!(r1.sh.units.cache_violations(), 0, "mode {M}: prune_streams must not touch evicted keys");
            assert_eq!(r1.sh.outbox.streams.marks, r2.sh.outbox.streams.marks, "mode {M}: marks must match across replicas");
            assert!(!r1.sh.outbox.streams.marks.contains_key(&MoveUnit::Key(k_active)), "mode {M}: active unit mark is dropped");
            assert!(r1.sh.outbox.streams.marks.contains_key(&MoveUnit::Key(k_frozen)), "mode {M}: frozen unit mark stays");
            assert!(r1.sh.outbox.streams.is_blocked(&s_in, k_active), "mode {M}: active key stays blocked");
            assert!(r1.sh.outbox.streams.is_blocked(&s_in, k_importing), "mode {M}: importing key stays blocked");
            assert!(!r1.sh.outbox.streams.is_blocked(&s_in, k_left), "mode {M}: departed key block is pruned");
        }
        run::<1>();
        run::<2>();
    }
}
