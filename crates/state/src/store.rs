//! The map of all units of a group (the engine's per-key state), and the
//! single entry point through which every unit change goes.
//!
//! Units are one hash map (one O(1) probe per lookup). Nothing written or
//! replicated follows hash order: slices, snapshots and exports sort the
//! keys they write.
//!
//! Every change goes through [`Units::edit`] / [`UnitSlot::edit`] /
//! [`Units::insert`] / [`Units::remove`], which do these things the rest of
//! the crate must not forget:
//! - **copy-on-write** for a running snapshot: a unit still waiting to be
//!   written by the snapshot is encoded as it was before its first change;
//! - **dirty marking**: the next snapshot (a delta) writes every changed
//!   unit, including one that was copied for the running snapshot;
//! - the engine's **derived sets and totals** (`Unit::Marks`): its facts
//!   about the unit before and after each change (`Unit::facts`,
//!   `Unit::changed`), with no walk over other units;
//! - the **cold-file liveness table** (`gc`), from the file refs each unit
//!   reports (`Unit::cold_refs`), which only `insert`, `remove` and
//!   `edit_cold` change (an `edit` never changes a unit's file refs).
//!
//! It also drops a unit's empty extras after each change (`Unit::tidy`).

use std::collections::hash_map::Entry;

use plinth_core::cold::FileId;
use plinth_core::{Key, FastMap, FastSet, GroupId, LogIndex, VShardId};
use plinth_wire::DecodeError;

use crate::cache::{span_records, Cache, Evict, Locate, Out, SnapFileId, SpanRead, NO_FILE};
use crate::codec::{put_u8, Dec, RecordStream};
use crate::gc::BlockFiles;
use crate::snapshot::{get_bkey, key_record, REC_KEY, REC_TOMB};

mod whole;
#[cfg(test)]
mod cache_tests;
pub(crate) use whole::WholeStep;

/// Internal unit key: vshard first (the sort order of snapshots, slices
/// and exports).
pub type BKey = (VShardId, Key);

/// The internal key of a unit.
pub fn bkey(k: Key) -> BKey {
    (k.vshard(), k)
}

/// Whether a unit (vshard or key) is served by this log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnitStatus {
    /// Served.
    Active,
    /// Frozen for a move: requests get `Moved`, nothing changes it.
    Frozen,
    /// Imported, waiting for `Activate`.
    Inactive,
}

impl UnitStatus {
    /// Append the status as one byte.
    pub fn encode(self, out: &mut Vec<u8>) {
        put_u8(
            out,
            match self {
                UnitStatus::Active => 0,
                UnitStatus::Frozen => 1,
                UnitStatus::Inactive => 2,
            },
        );
    }
    /// Read a status (`encode`).
    pub fn decode(d: &mut Dec<'_>) -> Result<Self, DecodeError> {
        match d.u8()? {
            0 => Ok(UnitStatus::Active),
            1 => Ok(UnitStatus::Frozen),
            2 => Ok(UnitStatus::Inactive),
            tag => Err(DecodeError::BadTag { what: "UnitStatus", tag }),
        }
    }
}

/// The engine's state of one key: what the shell stores, snapshots and
/// moves. Every hook is static, called once per change.
pub trait Unit: Sized {
    /// Whether the map may drop clean units from RAM (`cache`). Off by
    /// default: every unit stays in RAM and none of the cache code runs.
    const EVICT: Evict = Evict::Off;
    /// What the engine's derived sets need to know about one unit.
    type Facts;
    /// The engine's derived sets and totals over every unit.
    type Marks;
    /// A unit made by the first change of a key that had none.
    fn created() -> Self;
    /// Rebuild key-dependent derived fields on insertion or restore.
    fn rebind(&mut self, _key: Key) {}
    /// Drop empty extras after a change.
    fn tidy(&mut self);
    /// Its record payload after the key (snapshots, exports).
    fn encode(&self, out: &mut Vec<u8>);
    /// Read a record payload.
    fn decode(d: &mut Dec<'_>) -> Result<Self, DecodeError>;
    /// Estimated RAM of the unit.
    fn ram(&self) -> usize;
    /// Whether the unit is served here, frozen or imported (a unit moved
    /// alone).
    fn status(&self) -> UnitStatus;
    /// Set its move status.
    fn set_status(&mut self, status: UnitStatus);
    /// Epoch of its last own `Activate`/`Unfreeze` (0: none).
    fn epoch(&self) -> u64;
    /// Set its move epoch.
    fn set_epoch(&mut self, epoch: u64);
    /// True if it holds nothing at all (never written).
    fn is_blank(&self) -> bool;
    /// True if something of it waits for the next slice.
    fn has_pending(&self) -> bool;
    /// Records of its own an export writes right after the unit's record
    /// (framed, appended to `out`).
    fn export_extra(&self, k: BKey, out: &mut Vec<u8>);
    /// An export record with a tag that is not the shell's: one written
    /// by `export_extra` of `last`, the unit read last (`None`: none yet).
    /// `Ok(false)`: no tag of the engine's either.
    fn import_extra(tag: u8, d: &mut Dec<'_>, last: Option<(BKey, &mut Self)>) -> Result<bool, DecodeError>;
    /// The facts of `u`; unchanged parts may come from `before`, its facts
    /// before this change.
    fn facts(marks: &Self::Marks, u: &Self, before: Option<&Self::Facts>) -> Self::Facts;
    /// Unit `k` changed: its facts were `before` (`None`: it was new) and
    /// are `after`.
    fn changed(marks: &mut Self::Marks, k: Key, before: Option<Self::Facts>, after: &Self::Facts);
    /// Unit `k`, `old`, was removed.
    fn removed(marks: &mut Self::Marks, k: Key, old: &Self);
    /// The cold files of group `home` the unit refers to, with the bytes
    /// of each it refers to (a file may come more than once).
    fn cold_refs(&self, home: GroupId, f: impl FnMut(FileId, u64));
}

/// Every unit, by its key alone: the vshard follows from it (`bkey`), so
/// an entry holds no more than the unit and its key.
type UnitMap<U> = FastMap<Key, U>;

/// A set of unit keys grouped by vshard: O(1) insert, remove and lookup,
/// and one vshard's keys without a walk over the others (a snapshot sorts
/// one vshard at a time, never every key at once).
#[derive(Default)]
struct VShardKeys {
    by_vshard: FastMap<VShardId, FastSet<Key>>,
    len: usize,
}

impl VShardKeys {
    fn insert(&mut self, k: BKey) {
        if self.by_vshard.entry(k.0).or_default().insert(k.1) {
            self.len += 1;
        }
    }

    /// Remove `k`; a vshard left without keys is dropped.
    fn remove(&mut self, k: &BKey) {
        let Some(set) = self.by_vshard.get_mut(&k.0) else { return };
        if set.remove(&k.1) {
            self.len -= 1;
        }
        if set.is_empty() {
            self.by_vshard.remove(&k.0);
        }
    }

    fn contains(&self, k: &BKey) -> bool {
        self.by_vshard.get(&k.0).is_some_and(|set| set.contains(&k.1))
    }

    fn len(&self) -> usize {
        self.len
    }

    /// The vshards with keys, highest first (`pop` gives the lowest).
    fn vshards_desc(&self) -> Vec<VShardId> {
        let mut vs: Vec<VShardId> = self.by_vshard.keys().copied().collect();
        vs.sort_unstable_by(|a, b| b.cmp(a));
        vs
    }

    /// The keys of vshard `v`, highest first (`pop` gives the lowest).
    fn keys_desc(&self, v: VShardId) -> Vec<BKey> {
        let mut ks: Vec<BKey> = self.by_vshard.get(&v).into_iter().flatten().map(|b| (v, *b)).collect();
        ks.sort_unstable_by(|a, b| b.cmp(a));
        ks
    }

    /// Every key, in no particular order.
    fn iter(&self) -> impl Iterator<Item = BKey> + '_ {
        self.by_vshard.iter().flat_map(|(v, keys)| keys.iter().map(move |k| (*v, *k)))
    }

    /// Every key, in no particular order.
    fn into_keys(self) -> impl Iterator<Item = BKey> {
        self.by_vshard.into_iter().flat_map(|(v, set)| set.into_iter().map(move |b| (v, b)))
    }
}

/// What every unit change updates for snapshots (module docs). Apart from
/// the map, so a [`UnitSlot`] holds a unit and these at once.
#[derive(Default)]
struct SnapMarks {
    /// Changed since the last `snapshot_start`.
    dirty: VShardKeys,
    /// Units the running snapshot still has to write.
    snap_pending: VShardKeys,
    /// Pre-change record payloads of pending units changed after the snapshot started.
    snap_cow: FastMap<Key, Vec<u8>>,
    /// Bytes of the payloads in `snap_cow` (kept: `sets_ram` is O(1)).
    cow_bytes: usize,
    /// No snapshot is ever taken of this state (a follower's): changes
    /// are not marked, so the marks never grow to every unit.
    unmarked: bool,
}

impl SnapMarks {
    /// Unit `k`, now `u` (`None`: missing), is about to change.
    fn before_change<U: Unit>(&mut self, k: BKey, u: Option<&U>) {
        if self.unmarked {
            return;
        }
        if self.snap_pending.contains(&k) {
            if let Entry::Vacant(v) = self.snap_cow.entry(k.1) {
                let payload = key_record(k, u);
                self.cow_bytes += payload.len();
                v.insert(payload);
            }
        }
        self.dirty.insert(k);
    }
}

/// One unit looked up once: read it, then change it, without a second
/// lookup (`Units::slot`). Nothing is marked or created until `edit`.
pub struct UnitSlot<'a, U: Unit> {
    k: BKey,
    home: GroupId,
    entry: Entry<'a, Key, U>,
    marks: &'a mut U::Marks,
    snap: &'a mut SnapMarks,
    cache: &'a mut Cache,
}

impl<'a, U: Unit> UnitSlot<'a, U> {
    /// The unit, if it exists.
    pub fn get(&self) -> Option<&U> {
        match &self.entry {
            Entry::Occupied(o) => Some(o.get()),
            Entry::Vacant(_) => None,
        }
    }

    /// Change the unit, creating it if missing (`Unit::created`). `f` must not
    /// change its cold-file refs: that is `Units::edit_cold`'s (checked in
    /// debug builds and unit tests).
    pub fn edit<R>(self, f: impl FnOnce(&mut U) -> R) -> R {
        if !cfg!(any(test, debug_assertions)) {
            return self.change(f);
        }
        let (k, home) = (self.k, self.home);
        let before = self.get().map_or_else(Vec::new, |u| refs_of(u, home));
        self.change(|u| {
            let r = f(u);
            assert_eq!(refs_of(u, home), before, "an edit changed the file refs of {k:?}: use edit_cold");
            r
        })
    }

    fn change<R>(self, f: impl FnOnce(&mut U) -> R) -> R {
        let Self { k, entry, marks, snap, cache, .. } = self;
        // A unit created here was not counted yet: its "before" is nothing,
        // so its header (and anything `f` adds) enters the totals.
        let (u, before) = match entry {
            Entry::Occupied(o) => {
                let u = o.into_mut();
                snap.before_change(k, Some(&*u));
                let before = U::facts(marks, u, None);
                (u, Some(before))
            }
            Entry::Vacant(v) => {
                if U::EVICT != Evict::Off {
                    guard(cache, k);
                }
                snap.before_change::<U>(k, None);
                (v.insert(U::created()), None)
            }
        };
        let r = f(u);
        u.tidy();
        let after = U::facts(marks, u, before.as_ref());
        U::changed(marks, k.1, before, &after);
        if U::EVICT != Evict::Off {
            cache.resident(k.1, u.ram(), None);
        }
        r
    }
}

/// `u`'s cold-file refs, sorted.
fn refs_of<U: Unit>(u: &U, home: GroupId) -> Vec<(FileId, u64)> {
    let mut refs = Vec::new();
    u.cold_refs(home, |file, n| refs.push((file, n)));
    refs.sort_unstable();
    refs
}

/// What `Units::load` made of a read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Loaded {
    /// The unit is in RAM.
    Found,
    /// No such unit: the step sees a missing key (this turn only; a later
    /// step locates it again).
    Absent,
    /// The read no longer fits (the key changed or its file was replaced):
    /// locate it again.
    Stale,
}

/// A step reached key `k`, missing from the map: count it if the key is
/// only out of RAM (a step must never see that as a missing key).
fn guard(cache: &mut Cache, k: BKey) {
    if matches!(cache.out.get(&k.1), Some(Out::In(_))) || (cache.strict && cache.left_in_base.contains(&k.1)) {
        cache.violations.set(cache.violations.get() + 1);
    }
}

/// Progress of streaming one vshard's base span across bounded chunks
/// (`Units::vshard_out` / `Units::load_span`).
struct SpanProgress {
    file: SnapFileId,
    next: u64,
    stream: RecordStream,
}

/// All units of a group.
pub struct Units<U: Unit> {
    map: UnitMap<U>,
    /// RAM-cache state (`U::EVICT`); empty and unused when off.
    cache: Cache,
    /// The slot of the snapshot being written (`U::EVICT`).
    writing: Option<(u32, bool)>,
    /// A whole snapshot being merged with the base (`U::EVICT`).
    whole: Option<whole::WholeRun>,
    /// Vshards whose units in the base were all read back (`load_span`)
    /// and none left RAM since (IndexOnly: only then is a vshard whole in
    /// RAM, the base keeping no entry per key).
    span_loaded: FastSet<VShardId>,
    /// Per-vshard chunk progress for multi-chunk base-span loads.
    span_progress: FastMap<VShardId, SpanProgress>,
    /// The group (only its own cold files are counted).
    home: GroupId,
    /// Liveness of this group's cold files.
    pub cold: BlockFiles,
    /// The engine's derived sets.
    marks: U::Marks,
    snap: SnapMarks,
    /// Vshards of `snap_pending` not yet started, highest first.
    snap_vshards: Vec<VShardId>,
    /// The rest of the vshard being written, highest first (still in
    /// `snap_pending`).
    snap_batch: Vec<BKey>,
    /// Units the current snapshot (or the last one, until its file is
    /// written: `snapshot_done`) already wrote: an abort marks them dirty
    /// again.
    snap_taken: Vec<Key>,
    /// The index the next snapshot's changes start after: the index of the
    /// last snapshot confirmed (or restored); 0 while every unit is dirty
    /// (`snapshot_since`).
    snap_since: LogIndex,
    /// The running or last snapshot's index, until an abort: the next
    /// start confirms it.
    snap_last: Option<LogIndex>,
}

impl<U: Unit> Units<U> {
    /// No units of group `home`; the engine's sets start as `marks`.
    pub fn new(home: GroupId, marks: U::Marks) -> Self {
        Self {
            map: UnitMap::default(),
            cache: Cache::default(),
            writing: None,
            whole: None,
            span_loaded: FastSet::default(),
            span_progress: FastMap::default(),
            home,
            cold: BlockFiles::default(),
            marks,
            snap: SnapMarks::default(),
            snap_vshards: Vec::new(),
            snap_batch: Vec::new(),
            snap_taken: Vec::new(),
            snap_since: LogIndex(0),
            snap_last: None,
        }
    }

    /// The engine's derived sets.
    pub fn marks(&self) -> &U::Marks {
        &self.marks
    }

    /// A unit.
    pub fn get(&self, k: &BKey) -> Option<&U> {
        let u = self.map.get(&k.1);
        let left = |c: &Cache| matches!(c.out.get(&k.1), Some(Out::In(_))) || (c.strict && c.left_in_base.contains(&k.1));
        if U::EVICT != Evict::Off && u.is_none() && left(&self.cache) {
            self.cache.violations.set(self.cache.violations.get() + 1);
        }
        u
    }

    /// A unit, only if it is in RAM now (never counts a cache violation).
    pub(crate) fn get_in_ram(&self, k: &BKey) -> Option<&U> {
        self.map.get(&k.1)
    }

    /// Unit `k`, looked up once to read and then change (`UnitSlot`).
    pub fn slot(&mut self, k: BKey) -> UnitSlot<'_, U> {
        UnitSlot { k, home: self.home, entry: self.map.entry(k.1), marks: &mut self.marks, snap: &mut self.snap, cache: &mut self.cache }
    }

    /// Keys of one vshard's units, in key order. A walk over every unit:
    /// only vshard moves use it.
    pub fn keys_of_vshard(&self, v: VShardId) -> Vec<BKey> {
        let mut keys: Vec<BKey> = self.map.keys().map(|b| bkey(*b)).filter(|k| k.0 == v).collect();
        keys.sort_unstable();
        keys
    }

    /// Every unit, in no particular order (sort anything whose order is
    /// written or replicated).
    pub fn iter(&self) -> impl Iterator<Item = (BKey, &U)> {
        self.map.iter().map(|(b, s)| (bkey(*b), s))
    }

    /// Estimated RAM of the shell's sets (dirty marks, the running
    /// snapshot's keys and copies, cold files), not counted in the units.
    /// Every key counts `entry` bytes.
    pub fn sets_ram(&self, entry: usize) -> usize {
        let m = &self.snap;
        let keys = m.dirty.len() + m.snap_pending.len() + self.snap_batch.len() + self.snap_taken.len() + self.cold.len();
        (keys + m.snap_cow.len()) * entry + m.cow_bytes
    }

    /// Change a unit, creating it if missing.
    pub fn edit<R>(&mut self, k: BKey, f: impl FnOnce(&mut U) -> R) -> R {
        self.slot(k).edit(f)
    }

    /// Insert or replace a whole unit.
    pub fn insert(&mut self, k: BKey, u: U) {
        self.insert_inner(k, u, true);
    }

    /// Insert a unit decoded during snapshot restore without dirty-marking
    /// `snap.dirty` (restore clears dirty marks on finish, and marking every
    /// base key would spike RAM to O(all keys)).
    pub(crate) fn insert_restored(&mut self, k: BKey, u: U) {
        self.insert_inner(k, u, false);
    }

    fn insert_inner(&mut self, k: BKey, u: U, mark_dirty: bool) {
        let mut u = u;
        u.rebind(k.1);
        u.tidy();
        let after = U::facts(&self.marks, &u, None);
        let (new, old) = match self.map.entry(k.1) {
            Entry::Occupied(o) => {
                if mark_dirty {
                    self.snap.before_change(k, Some(o.get()));
                }
                let new = o.into_mut();
                let old = std::mem::replace(new, u);
                (&*new, Some(old))
            }
            Entry::Vacant(v) => {
                if U::EVICT != Evict::Off {
                    guard(&mut self.cache, k);
                }
                if mark_dirty {
                    self.snap.before_change::<U>(k, None);
                }
                (&*v.insert(u), None)
            }
        };
        if U::EVICT != Evict::Off {
            self.cache.resident(k.1, new.ram(), None);
        }
        let cold = &mut self.cold;
        if let Some(old) = &old {
            old.cold_refs(self.home, |f, n| {
                cold.sub(f, n);
                cold.unlink(f, k);
            });
        }
        new.cold_refs(self.home, |f, n| {
            cold.add(f, n);
            cold.link(f, k);
        });
        let before = old.map(|old| U::facts(&self.marks, &old, None));
        U::changed(&mut self.marks, k.1, before, &after);
    }

    /// Change unit `k` with `f` where `f` may change its cold-file refs,
    /// moving what it refers to in the table from its old refs to its new
    /// ones.
    pub fn edit_cold(&mut self, k: BKey, f: impl FnOnce(&mut U)) {
        let home = self.home;
        let cold = &mut self.cold;
        let slot = UnitSlot { k, home: self.home, entry: self.map.entry(k.1), marks: &mut self.marks, snap: &mut self.snap, cache: &mut self.cache };
        if let Some(u) = slot.get() {
            u.cold_refs(home, |file, n| {
                cold.sub(file, n);
                cold.unlink(file, k);
            });
        }
        slot.change(|u| {
            f(u);
            u.cold_refs(home, |file, n| {
                cold.add(file, n);
                cold.link(file, k);
            });
        });
    }

    /// Remove a unit.
    pub fn remove(&mut self, k: BKey) -> Option<U> {
        self.remove_inner(k, true)
    }

    /// Remove a unit during snapshot restore without dirty-marking `snap.dirty`.
    pub(crate) fn remove_restored(&mut self, k: BKey) -> Option<U> {
        self.remove_inner(k, false)
    }

    fn remove_inner(&mut self, k: BKey, mark_dirty: bool) -> Option<U> {
        if U::EVICT != Evict::Off {
            if !self.map.contains_key(&k.1) {
                guard(&mut self.cache, k);
            }
            self.cache.gone_from_ram(k.1);
            self.cache.left_in_base.remove(&k.1);
        }
        let old = self.map.remove(&k.1)?;
        if mark_dirty {
            self.snap.before_change(k, Some(&old));
        }
        U::removed(&mut self.marks, k.1, &old);
        let cold = &mut self.cold;
        old.cold_refs(self.home, |f, n| {
            cold.sub(f, n);
            cold.unlink(f, k);
        });
        Some(old)
    }

    // ----- snapshots -------------------------------------------------------

    /// Start a snapshot at `index`: every unit changed since the previous
    /// start is to be written. Returns how many. The previous snapshot
    /// counts as written from here on (an abort no longer brings its units
    /// back), so this one's changes start after its index
    /// (`snapshot_since`).
    pub fn snapshot_start(&mut self, index: LogIndex) -> usize {
        if let Some(last) = self.snap_last.replace(index) {
            self.snap_since = last;
        }
        let m = &mut self.snap;
        m.snap_cow.clear();
        m.cow_bytes = 0;
        self.snap_taken.clear();
        m.snap_pending = std::mem::take(&mut m.dirty);
        if U::EVICT != Evict::Off && self.snap_since == LogIndex(0) && !m.unmarked {
            // A whole snapshot (`snap_since == 0`) merges `snap_pending` with
            // out-of-RAM units (`whole_begin`). Clean units loaded back into
            // RAM (`put_loaded`) leave `cache.out` without a dirty mark, so
            // include every resident unit here even when `mark_all_dirty` was
            // not called again (e.g. retrying after `snapshot_abort`).
            for b in self.map.keys() {
                m.snap_pending.insert(bkey(*b));
            }
        }
        self.snap_vshards = m.snap_pending.vshards_desc();
        self.snap_batch.clear();
        m.snap_pending.len()
    }

    /// The units of vshard `v` changed after log index `since`, in key
    /// order (removed ones included), or `None` if changes that far back
    /// are no longer known (item 38: a live move's delta). Every change
    /// after `snapshot_since` is in the dirty marks, the running snapshot's
    /// pending keys or the keys it already wrote, so the answer is exact
    /// or a superset. O(changed keys); once per move.
    pub(crate) fn changed_since(&self, v: VShardId, since: LogIndex) -> Option<Vec<BKey>> {
        if self.snap_since > since {
            return None;
        }
        let m = &self.snap;
        let mut keys = m.dirty.keys_desc(v);
        keys.extend(m.snap_pending.keys_desc(v));
        keys.extend(self.snap_taken.iter().map(|b| bkey(*b)).filter(|k| k.0 == v));
        keys.sort_unstable();
        keys.dedup();
        Some(keys)
    }

    /// The index the running snapshot's changes start after: a file holds
    /// every unit changed in (`snapshot_since`, its index], so a chain of
    /// files restores the whole state only if it starts at 0 and each file
    /// starts at or below the index of the one before (`snapshot`).
    pub fn snapshot_since(&self) -> LogIndex {
        self.snap_since
    }

    /// The next record payload of the running snapshot (unit or tombstone),
    /// in key order, as of the snapshot start.
    #[cfg(test)]
    pub(crate) fn snapshot_take(&mut self) -> Option<Vec<u8>> {
        self.snapshot_take_keyed().map(|(_, p)| p)
    }

    /// `snapshot_take` with the record's key.
    pub(crate) fn snapshot_take_keyed(&mut self) -> Option<(BKey, Vec<u8>)> {
        let (k, saved) = self.snapshot_pop()?;
        Some((k, saved.unwrap_or_else(|| key_record(k, self.map.get(&k.1)))))
    }

    /// Encode straight into the file chunk unless a later edit already
    /// saved this unit. The eviction path still needs standalone payloads.
    pub(crate) fn snapshot_append(&mut self, out: &mut Vec<u8>) -> Option<BKey> {
        let (k, saved) = self.snapshot_pop()?;
        if let Some(bytes) = saved {
            crate::codec::put_record(out, &bytes);
        } else {
            crate::codec::put_record_with(out, |dst| {
                crate::snapshot::append_key(dst, k, self.map.get(&k.1));
            });
        }
        Some(k)
    }

    fn snapshot_pop(&mut self) -> Option<(BKey, Option<Vec<u8>>)> {
        let m = &mut self.snap;
        let k = loop {
            if let Some(k) = self.snap_batch.pop() {
                break k;
            }
            // One vshard's keys are sorted when the snapshot reaches it.
            let v = self.snap_vshards.pop()?;
            self.snap_batch = m.snap_pending.keys_desc(v);
        };
        m.snap_pending.remove(&k);
        self.snap_taken.push(k.1);
        let saved = m.snap_cow.remove(&k.1);
        if let Some(bytes) = &saved {
            m.cow_bytes = m.cow_bytes.saturating_sub(bytes.len());
        }
        if U::EVICT != Evict::Off {
            self.taken_into_file(k);
        }
        Some((k, saved))
    }

    /// The running snapshot wrote unit `k`: a unit in RAM has its newest
    /// bytes in that file once it is complete (unless it changed since,
    /// which makes it dirty and keeps it in RAM); a removed key's tombstone
    /// is there (`IndexOnly` notes it, so the base is not asked).
    fn taken_into_file(&mut self, k: BKey) {
        let Some((slot, _)) = self.writing else { return };
        if let Some(r) = self.cache.res.get_mut(&k.1) {
            r.file = slot;
        } else if U::EVICT == Evict::IndexOnly {
            self.cache.out.insert(k.1, Out::Gone(slot));
        } else {
            self.cache.out.remove(&k.1);
        }
    }

    /// The snapshot started at `index` is written in full: it can no
    /// longer be aborted, so it is confirmed now (as the next start would)
    /// and the list of units it wrote is freed instead of kept until then.
    /// No effect unless it is the last snapshot started and every unit of
    /// it was taken.
    pub(crate) fn snapshot_done(&mut self, index: LogIndex) {
        let m = &self.snap;
        if self.snap_last != Some(index) || m.snap_pending.len() != 0 || !self.snap_batch.is_empty() || !self.snap_vshards.is_empty() {
            return;
        }
        if U::EVICT != Evict::Off {
            self.file_complete();
        }
        self.snap_since = index;
        self.snap_last = None;
        self.snap_taken = Vec::new();
    }

    /// Abandon the current snapshot, running or ended: every unit it was to
    /// write, written or not, is dirty again, so the next delta is what it
    /// would have been had this one never started.
    pub(crate) fn snapshot_abort(&mut self) {
        if let Some((slot, _)) = self.writing.take() {
            self.cache.aborted(slot);
        }
        self.whole_end();
        let m = &mut self.snap;
        self.snap_last = None;
        self.snap_vshards.clear();
        self.snap_batch.clear();
        for k in std::mem::take(&mut m.snap_pending).into_keys().chain(self.snap_taken.drain(..).map(bkey)) {
            m.dirty.insert(k);
        }
        m.snap_cow.clear();
        m.cow_bytes = 0;
    }

    /// Mark every unit dirty (the next snapshot is then a full one). Tests
    /// use it for a canonical full encoding of a state; the engine also
    /// writes a leadership's first snapshot whole (`State::snapshot_whole`).
    pub fn mark_all_dirty(&mut self) {
        if self.snap.unmarked {
            return;
        }
        let mut dirty = VShardKeys::default();
        if U::EVICT == Evict::IndexOnly && self.cache.base().is_some() {
            // Units out of RAM join through the merge with the base
            // (`whole_begin`). A key removed since the last file keeps its
            // mark: nothing else tells that the base's record of it is old.
            let map = &self.map;
            self.snap.dirty.iter().chain(self.snap.snap_pending.iter()).filter(|k| !map.contains_key(&k.1)).for_each(|k| dirty.insert(k));
        }
        for b in self.map.keys() {
            dirty.insert(bkey(*b));
        }
        self.snap.dirty = dirty;
        self.snap_since = LogIndex(0);
        self.snap_last = None;
    }

    // ----- RAM cache (`U::EVICT`) ---------------------------------------------

    /// The snapshot being written goes to `file`; `whole`: it holds every
    /// key (it becomes the base once complete).
    pub(crate) fn file_writing(&mut self, file: SnapFileId, whole: bool) {
        if let Some((old, _)) = self.writing.take() {
            self.cache.aborted(old);
        }
        let slot = self.cache.open(file, false);
        self.writing = Some((slot, whole));
    }

    /// A record of `k` starts at `offset` of the file being written.
    pub(crate) fn file_note(&mut self, k: BKey, offset: u64) {
        if let Some((slot, whole)) = self.writing {
            self.cache.note(slot, k, offset, whole && U::EVICT == Evict::IndexOnly);
        }
    }

    /// The key records of the file being written end at `offset`.
    pub(crate) fn file_note_end(&mut self, offset: u64) {
        if let Some((slot, _)) = self.writing {
            self.cache.note_end(slot, offset);
        }
    }

    /// The file being written is complete on disk: its units may leave RAM,
    /// and a whole one becomes the base.
    fn file_complete(&mut self) {
        let Some((slot, whole)) = self.writing.take() else { return };
        self.whole_end();
        self.cache.complete(slot);
        if whole {
            self.cache.adopt(slot, U::EVICT == Evict::IndexOnly);
            self.span_loaded.clear();
        }
        if whole {
            self.span_progress.clear();
        }
    }

    /// A restored file: complete on disk (`whole`: the chain's start).
    pub(crate) fn file_restored(&mut self, file: SnapFileId) -> u32 {
        self.cache.open(file, true)
    }

    /// Restore placed unit `k`, read from `slot`, in RAM: keep it there
    /// while the budget allows, else drop it (it is clean). `whole` is true
    /// while streaming the chain's base file before `restored_base` adopts it.
    pub(crate) fn restored_unit(&mut self, k: BKey, slot: u32, whole: bool) {
        if let Some(r) = self.cache.res.get_mut(&k.1) {
            r.file = slot;
        }
        let active = self.map.get(&k.1).is_some_and(|u| u.status() == UnitStatus::Active);
        if active && self.cache.budget > 0 && self.cache.bytes > self.cache.budget {
            self.evict_one_in(k, slot, whole);
        }
    }

    /// Restore read a record of `k` at `offset` of the file in `slot`
    /// (`whole`: the chain's start, whose keys go in its filter).
    pub(crate) fn restore_note(&mut self, slot: u32, k: BKey, offset: u64, whole: bool) {
        self.cache.note(slot, k, offset, whole && U::EVICT == Evict::IndexOnly);
    }

    /// The key records of the file in `slot` end at `offset`.
    pub(crate) fn restore_note_end(&mut self, slot: u32, offset: u64) {
        self.cache.note_end(slot, offset);
    }

    /// Restore met a tombstone of `k` in a delta in `slot`.
    pub(crate) fn restored_gone(&mut self, k: BKey, slot: u32) {
        if U::EVICT == Evict::IndexOnly {
            self.cache.out.insert(k.1, Out::Gone(slot));
        }
    }

    /// True if restore already placed `k` (in RAM, or out of it).
    pub(crate) fn restore_seen(&self, k: &BKey) -> bool {
        self.map.contains_key(&k.1) || self.cache.out.contains_key(&k.1)
    }

    /// The restore's chain starts with the whole file in `slot`.
    pub(crate) fn restored_base(&mut self, slot: u32) {
        self.cache.adopt(slot, U::EVICT == Evict::IndexOnly);
        self.span_loaded.clear();
        self.span_progress.clear();
    }

    /// A step reading `keys` waits for some of them: each stays in RAM
    /// until `unpin` (it runs then, or is dropped), so the units that came
    /// back first do not leave while it waits for the rest. Returns the
    /// bytes it holds, counted against the budget (`pin_fits`): a unit in
    /// RAM its own, a unit out of it the bytes of its page span on disk
    /// (its size in RAM is not known before it is read). O(keys).
    pub fn pin(&mut self, keys: &[BKey]) -> usize {
        if U::EVICT == Evict::Off {
            return 0;
        }
        let bytes = self.need(keys);
        for k in keys {
            *self.cache.pins.entry(k.1).or_insert(0) += 1;
        }
        self.cache.pinned_bytes = self.cache.pinned_bytes.saturating_add(bytes);
        bytes
    }

    /// The step that pinned `keys` (holding `bytes`) ran or was dropped.
    pub fn unpin(&mut self, keys: &[BKey], bytes: usize) {
        for k in keys {
            if let Some(n) = self.cache.pins.get_mut(&k.1) {
                *n -= 1;
                if *n == 0 {
                    self.cache.pins.remove(&k.1);
                }
            }
        }
        self.cache.pinned_bytes = self.cache.pinned_bytes.saturating_sub(bytes);
        self.cache.dry = false;
    }

    /// Every waiting step was dropped (the leadership ended).
    pub fn unpin_all(&mut self) {
        self.cache.pins.clear();
        self.cache.pinned_bytes = 0;
        self.cache.dry = false;
    }

    /// Pins held, summed over the waiting steps (the simulator checks it
    /// against the steps it knows wait: a pin never leaks).
    pub fn pin_count(&self) -> usize {
        self.cache.pins.values().map(|n| *n as usize).sum()
    }

    /// The bytes a step reading `keys` holds in RAM while it waits: a unit
    /// in RAM its own, a unit out of it the bytes of its page span on disk.
    pub fn need(&self, keys: &[BKey]) -> usize {
        let one = |k: &BKey| match self.cache.res.get(&k.1) {
            Some(r) => r.ram as usize,
            None => self.read_of(*k).map_or(0, |r| r.len as usize),
        };
        keys.iter().map(one).fold(0, usize::saturating_add)
    }

    /// True if a new waiting step holding `bytes` fits in the budget beside
    /// the steps waiting already. Always true with no bound.
    pub fn pin_fits(&self, bytes: usize) -> bool {
        self.cache.budget == 0 || self.cache.pinned_bytes.saturating_add(bytes) <= self.cache.budget
    }

    /// Count a broken rule of the cache (the simulator's checks).
    pub fn count_violation(&self) {
        self.cache.violations.set(self.cache.violations.get() + 1);
    }

    /// Bytes of units in RAM the cache keeps below (0: no bound).
    pub fn set_cache_budget(&mut self, bytes: usize) {
        self.cache.budget = bytes;
        self.cache.dry = false;
    }

    /// Strict checks (tests and the simulator): IndexOnly also counts a
    /// step on a unit left in the base (`cache_violations`).
    pub fn set_strict(&mut self, on: bool) {
        if self.cache.strict != on {
            self.cache.strict = on;
            self.cache.left_in_base.clear();
        }
    }

    /// True if the units in RAM are past the budget after the clean ones
    /// left: the rest are changed since the last snapshot, so a snapshot
    /// is due (it makes them clean).
    pub fn over_budget(&self) -> bool {
        self.cache.budget > 0 && self.cache.bytes > self.cache.budget
    }

    /// True if `bytes` more of changed units (an import's) fit in the
    /// budget beside the units changed since the last snapshot (clean ones
    /// may leave). Always true with no bound.
    /// O(units changed): an import's check, not a hot path.
    pub fn fits(&self, bytes: usize) -> bool {
        if self.cache.budget == 0 {
            return true;
        }
        let m = &self.snap;
        let pending = m.snap_pending.iter().filter(|k| !m.dirty.contains(k));
        let changed = m.dirty.iter().chain(pending).filter_map(|k| self.map.get(&k.1)).map(|u| u.ram()).fold(0usize, usize::saturating_add);
        changed.saturating_add(bytes) <= self.cache.budget
    }

    /// Bytes of the units in RAM (`U::EVICT`; 0 when off).
    pub fn cache_bytes(&self) -> usize {
        self.cache.bytes
    }

    /// RAM of the cache's own tables.
    pub fn cache_ram(&self) -> usize {
        self.cache.ram()
    }

    /// (loads, evictions, violations) so far.
    pub fn cache_counts(&self) -> (u64, u64, u64) {
        (self.cache.loads, self.cache.evictions, self.cache.violations.get())
    }

    /// The oldest local snapshot file a read may still need.
    pub fn cache_floor(&self) -> Option<LogIndex> {
        self.cache.floor()
    }

    /// Where unit `k` is, for a step about to touch it. Sets its CLOCK bit
    /// when it is in RAM.
    pub fn locate(&mut self, k: BKey) -> Locate {
        if U::EVICT != Evict::Off {
            self.cache.touch(k.1);
        }
        self.place(k)
    }

    /// The status of unit `k` (None: no such unit). A unit out of RAM is
    /// `Active`: only those leave it (`evict_keep`, `restored_unit`), so
    /// this needs no read.
    pub fn status_of(&self, k: BKey) -> Option<UnitStatus> {
        match self.map.get(&k.1) {
            Some(u) => Some(u.status()),
            None => self.out_of_ram(k).then_some(UnitStatus::Active),
        }
    }

    /// Where unit `k` is to be read back, if it is out of RAM.
    pub fn read_of(&self, k: BKey) -> Option<SpanRead> {
        match self.place(k) {
            Locate::Read(r) => Some(r),
            Locate::Ram | Locate::Absent => None,
        }
    }

    /// True if unit `k` is out of RAM: a step needs it read back first.
    pub fn out_of_ram(&self, k: BKey) -> bool {
        matches!(self.place(k), Locate::Read(_))
    }

    /// `locate` without the CLOCK bit.
    fn place(&self, k: BKey) -> Locate {
        if U::EVICT == Evict::Off || self.map.contains_key(&k.1) {
            return Locate::Ram;
        }
        // Changed since the last snapshot: the map is the truth.
        if self.snap.dirty.contains(&k) || self.snap.snap_pending.contains(&k) {
            return Locate::Absent;
        }
        let read = match self.cache.out.get(&k.1) {
            Some(Out::In(s)) => self.cache.read_in(*s, k),
            Some(Out::Gone(_)) => None,
            None if U::EVICT == Evict::IndexOnly => self.cache.read_in_base(k),
            None => None,
        };
        read.map_or(Locate::Absent, Locate::Read)
    }

    /// The bytes of `read` arrived for unit `k`: put it back in RAM (as it
    /// was: no dirty mark, no change of the engine's sets), or confirm it
    /// absent. An error is a bad file.
    pub fn load(&mut self, k: BKey, read: &SpanRead, bytes: &[u8]) -> Result<Loaded, DecodeError> {
        if self.map.contains_key(&k.1) {
            return Ok(Loaded::Found);
        }
        if !matches!(self.locate(k), Locate::Read(r) if r == *read) {
            // Changed or moved to another file meanwhile: locate again.
            return Ok(Loaded::Stale);
        }
        let mut found = None;
        for payload in span_records(bytes) {
            let payload = payload?;
            let mut d = Dec::new(payload);
            let tag = d.u8()?;
            if tag != REC_KEY && tag != REC_TOMB {
                continue;
            }
            if get_bkey(&mut d)? == k {
                found = (tag == REC_KEY).then(|| U::decode(&mut d)).transpose()?;
                break;
            }
        }
        let slot = self.cache.slot_of(read.file).ok_or(DecodeError::Invalid("read of a file the cache does not know"))?;
        if self.whole_active() {
            if let Some(p) = whole::unit_payload(k, bytes)? {
                self.whole_loaded(k, &p);
            }
        }
        let Some(u) = found else {
            if matches!(self.cache.out.get(&k.1), Some(Out::In(_))) {
                return Err(DecodeError::Invalid("a unit out of RAM is missing from its file"));
            }
            return Ok(Loaded::Absent);
        };
        self.put_loaded(k, u, slot);
        Ok(Loaded::Found)
    }

    /// Unit `k`, read back from the file in `slot`, is in RAM again.
    fn put_loaded(&mut self, k: BKey, u: U, slot: u32) {
        self.cache.left_in_base.remove(&k.1);
        let cold = &mut self.cold;
        u.cold_refs(self.home, |f, _| cold.back_in_ram(f, k));
        self.cache.resident(k.1, u.ram(), Some(slot));
        self.cache.out.remove(&k.1);
        self.cache.loads += 1;
        self.map.insert(k.1, u);
    }

    /// Before a move of vshard `v` (every unit of it must be in RAM):
    /// pushes onto `out` each unit of `v` out of RAM with its read, and
    /// returns the read of `v`'s span of the base when its units there
    /// are not all back (IndexOnly; `load_span`). O(units out of RAM).
    pub fn vshard_out(&self, v: VShardId, out: &mut Vec<(BKey, SpanRead)>) -> Option<SpanRead> {
        if U::EVICT == Evict::Off {
            return None;
        }
        for (k, o) in &self.cache.out {
            let b = bkey(*k);
            if b.0 == v && matches!(o, Out::In(_)) {
                if let Locate::Read(r) = self.place(b) {
                    out.push((b, r));
                }
            }
        }
        if U::EVICT != Evict::IndexOnly || self.span_loaded.contains(&v) {
            return None;
        }
        let from = self
            .span_progress
            .get(&v)
            .and_then(|p| self.cache.base_vshard_extent(v).filter(|(f, ..)| *f == p.file).map(|_| p.next))
            .unwrap_or(0);
        self.cache.base_vshard_span(v, from)
    }

    /// The bytes of a chunk of `v`'s span of the base (`vshard_out`): every
    /// unit of `v` whose newest bytes are in this chunk is back in RAM; once
    /// the final chunk ends, `v` is marked fully loaded (`span_loaded`).
    pub fn load_span(&mut self, v: VShardId, read: &SpanRead, bytes: &[u8]) -> Result<(), DecodeError> {
        let Some(slot) = self.cache.slot_of(read.file) else { return Ok(()) };
        if self.cache.base() != Some(slot) {
            // The base changed meanwhile: `vshard_out` again.
            return Ok(());
        }
        let Some((base_file, start, end)) = self.cache.base_vshard_extent(v) else {
            self.span_progress.remove(&v);
            self.span_loaded.insert(v);
            return Ok(());
        };
        if base_file != read.file {
            return Ok(());
        }
        if bytes.len() != read.len as usize {
            return Err(DecodeError::Invalid("span chunk length"));
        }
        let expected = self.span_progress.get(&v).filter(|p| p.file == read.file).map_or(start, |p| p.next);
        if read.offset != expected {
            // Stale chunk after a reset or concurrent request: `vshard_out` again.
            return Ok(());
        }
        let next = read.offset.saturating_add(bytes.len() as u64);
        if next > end {
            return Err(DecodeError::Invalid("span chunk past end"));
        }
        // Fast path: the entire vshard span fit in one chunk — decode in place.
        if read.offset == start && next == end {
            for payload in span_records(bytes) {
                let payload = payload?;
                self.load_span_record(v, read.file, slot, payload)?;
            }
            self.span_progress.remove(&v);
            self.span_loaded.insert(v);
            return Ok(());
        }
        let mut progress = self
            .span_progress
            .remove(&v)
            .filter(|p| p.file == read.file)
            .unwrap_or_else(|| SpanProgress { file: read.file, next: start, stream: RecordStream::default() });
        progress.stream.push(bytes);
        while let Some(payload) = progress.stream.next()? {
            self.load_span_record(v, read.file, slot, &payload)?;
        }
        progress.next = next;
        if next < end {
            self.span_progress.insert(v, progress);
        } else {
            if !progress.stream.is_empty() {
                return Err(DecodeError::Invalid("span cut inside a record"));
            }
            self.span_loaded.insert(v);
        }
        Ok(())
    }

    fn load_span_record(&mut self, v: VShardId, file: SnapFileId, slot: u32, payload: &[u8]) -> Result<(), DecodeError> {
        let mut d = Dec::new(payload);
        if d.u8()? != REC_KEY {
            return Ok(());
        }
        let k = get_bkey(&mut d)?;
        if k.0 != v || !matches!(self.place(k), Locate::Read(r) if r.file == file) {
            return Ok(());
        }
        let u = U::decode(&mut d)?;
        if self.whole_active() {
            self.whole_loaded(k, payload);
        }
        self.put_loaded(k, u, slot);
        Ok(())
    }

    /// Drop clean units from RAM while over the budget, at most `steps`
    /// looks (the CLOCK hand). O(1) amortised per unit dropped.
    pub fn evict(&mut self, steps: usize) {
        self.evict_keep(steps, |_| false);
    }

    /// `evict`, keeping the units `keep` names (a unit being moved).
    /// Units not `Active` (frozen or imported) stay too.
    pub fn evict_keep(&mut self, steps: usize, keep: impl Fn(BKey) -> bool) {
        if U::EVICT == Evict::Off {
            return;
        }
        let mut steps = steps;
        loop {
            let (snap, map) = (&self.snap, &self.map);
            let clean = |k: Key| {
                let b = bkey(k);
                !snap.dirty.contains(&b) && !snap.snap_pending.contains(&b) && !keep(b) && map.get(&k).is_some_and(|u| !u.has_pending() && u.status() == UnitStatus::Active)
            };
            let Some((k, file)) = self.cache.victim(&mut steps, clean) else { return };
            self.evict_one(bkey(k), file);
        }
    }

    /// Drop clean units while over the budget (keeping what `evict_keep`
    /// keeps) until within it, or until a full lap of the hand found none
    /// to drop. Returns true if within the budget. A lap that found none is
    /// remembered (`Cache::dry`), so while only changed or pinned units are
    /// left this costs O(1) until one of them may have become a victim (a
    /// lap that kept a unit `keep` names is not: a move may end).
    /// O(units in RAM) at most otherwise: one lap clears CLOCK bits, the
    /// next drops every clean unit it meets until within the budget.
    pub fn make_room_keep(&mut self, keep: impl Fn(BKey) -> bool) -> bool {
        if U::EVICT == Evict::Off || !self.over_budget() {
            return true;
        }
        while !self.cache.dry {
            let before = self.cache.evictions;
            // A unit kept (being moved) may be a victim once the move ends,
            // which resets nothing here: such a lap is not remembered.
            let kept = std::cell::Cell::new(false);
            self.evict_keep(self.cache.ring_len().saturating_mul(2), |k| {
                let keep = keep(k);
                kept.set(kept.get() | keep);
                keep
            });
            if !self.over_budget() {
                return true;
            }
            // Evictions reset `dry`; a lap with none sets it.
            if self.cache.evictions == before {
                self.cache.dry = !kept.get();
                return false;
            }
        }
        false
    }

    /// Drop every clean unit now but the pinned ones (tests and the
    /// simulator's stress knob).
    pub fn evict_all_clean(&mut self) {
        self.evict_all_clean_keep(|_| false);
    }

    /// `evict_all_clean`, keeping what `evict_keep` keeps.
    pub fn evict_all_clean_keep(&mut self, keep: impl Fn(BKey) -> bool) {
        let keys: Vec<(Key, u32)> = self.cache.res.iter().map(|(k, r)| (*k, r.file)).collect();
        for (k, file) in keys {
            let b = bkey(k);
            let idle = !keep(b) && !self.cache.pins.contains_key(&k) && self.map.get(&k).is_some_and(|u| !u.has_pending() && u.status() == UnitStatus::Active);
            if file != NO_FILE && idle && self.cache.durable(file) && !self.snap.dirty.contains(&b) && !self.snap.snap_pending.contains(&b) {
                self.evict_one(b, file);
            }
        }
    }

    fn evict_one(&mut self, k: BKey, file: u32) {
        self.evict_one_in(k, file, false);
    }

    fn evict_one_in(&mut self, k: BKey, file: u32, in_base_file: bool) {
        // Its vshard's base span must be read again before a move.
        self.span_loaded.remove(&k.0);
        self.span_progress.remove(&k.0);
        self.cache.gone_from_ram(k.1);
        self.drop_unit(k, file, in_base_file);
    }

    /// Unit `k` left RAM; its newest bytes are in `file`. `in_base_file` is
    /// true when `file` is the whole base currently being restored.
    fn drop_unit(&mut self, k: BKey, file: u32, in_base_file: bool) {
        let Some(u) = self.map.remove(&k.1) else { return };
        let cold = &mut self.cold;
        u.cold_refs(self.home, |f, _| cold.left_ram(f, k));
        let in_base = in_base_file || self.cache.base().is_some_and(|b| self.cache.file_of(file) == self.cache.file_of(b));
        if U::EVICT == Evict::IndexOnly && in_base {
            self.cache.out.remove(&k.1);
            if self.cache.strict {
                self.cache.left_in_base.insert(k.1);
            }
        } else {
            self.cache.out.insert(k.1, Out::In(file));
        }
        self.cache.evictions += 1;
    }

    /// Adopt the whole file `file` (a base the helper merged, with its page
    /// index and key filter) once it is on disk: older files alias to it.
    /// False while a snapshot is being written (a whole one reads its
    /// sources through the old aliases): adopt it after. A base at or
    /// below the adopted one changes nothing. O(slots + out).
    pub fn adopt_base(&mut self, file: SnapFileId, pages: crate::cache::Pages, filter: crate::cache::KeyFilter) -> bool {
        if U::EVICT == Evict::Off || self.base_index().is_some_and(|b| file.index <= b) {
            return true;
        }
        if self.writing.is_some() {
            return false;
        }
        let slot = self.cache.open(file, true);
        self.cache.set_index(slot, pages, filter);
        self.cache.adopt(slot, U::EVICT == Evict::IndexOnly);
        self.span_loaded.clear();
        self.span_progress.clear();
        true
    }

    /// True while a snapshot file is being written (`adopt_base` waits).
    pub fn snapshot_writing(&self) -> bool {
        self.writing.is_some()
    }

    /// The index of the adopted base (the newest whole file).
    pub fn base_index(&self) -> Option<LogIndex> {
        self.cache.base().and_then(|b| self.cache.file_of(b)).map(|f| f.index)
    }

    /// Steps that touched a unit out of RAM (a bug; the node stops on it).
    pub fn cache_violations(&self) -> u64 {
        self.cache.violations.get()
    }

    /// Forget dirty marks (after a restore of the files up to `index`: the
    /// state equals them, so the next snapshot starts after `index`).
    /// Stop marking changes for snapshots, for good: this state is never
    /// snapshotted (a follower's).
    pub(crate) fn stop_marks(&mut self) {
        self.snap = SnapMarks { unmarked: true, ..SnapMarks::default() };
    }

    pub(crate) fn clear_dirty(&mut self, index: LogIndex) {
        let m = &mut self.snap;
        self.snap_since = index;
        self.snap_last = None;
        m.dirty = VShardKeys::default();
        m.snap_pending = VShardKeys::default();
        self.snap_vshards.clear();
        self.snap_batch.clear();
        self.snap_taken.clear();
        m.snap_cow.clear();
        m.cow_bytes = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot::{key_record, decode_key_record};
    use crate::tiny::{Tiny, TinyMarks};
    use plinth_core::LogTime;

    const HOME: GroupId = GroupId(1);
    const ENTRY: usize = 16;

    fn tiny_units() -> Units<Tiny> {
        Units::new(HOME, TinyMarks::default())
    }

    fn add(u: &mut Tiny) {
        u.n += 1;
    }

    fn total(s: &Units<Tiny>) -> usize {
        s.marks().ram
    }

    fn file(group: u64, gen: u64) -> FileId {
        FileId { group: GroupId(group), gen: LogIndex(gen), crc: 0, len: 1_000 }
    }

    #[test]
    fn direct_frames_preserve_the_prefix_tombstones_and_pre_edit_bytes() {
        for case in 0..3 {
            let mut s = tiny_units();
            let k = bkey(Key::new(0, 1));
            s.edit(k, add);
            if case == 2 { s.remove(k); }
            s.snapshot_start(LogIndex(0));
            let mut expected = vec![13; 41];
            crate::codec::put_record(&mut expected, &key_record(k, s.get(&k)));
            if case == 1 { s.edit(k, add); }
            let mut out = vec![13; 41];
            assert_eq!(s.snapshot_append(&mut out), Some(k));
            assert_eq!(s.snapshot_append(&mut out), None);
            assert_eq!(out, expected);
            assert_eq!(s.snap.cow_bytes, 0);
        }
    }

    #[test]
    fn copy_on_write_keeps_snapshot_view_and_marks_dirty() {
        let mut s = tiny_units();
        let k = bkey(Key::new(0, 1));
        s.edit(k, add);
        assert_eq!(s.snapshot_start(LogIndex(0)), 1);
        let before = key_record(k, s.get(&k));
        let sets = s.sets_ram(ENTRY);
        s.edit(k, add); // changed during the snapshot
        // The saved copy counts until it is written.
        assert_eq!(s.snap.cow_bytes, before.len());
        assert!(s.sets_ram(ENTRY) >= sets + before.len());
        assert_eq!(s.snapshot_take(), Some(before.clone()));
        assert_eq!(s.snap.cow_bytes, 0);
        assert_eq!(s.snapshot_take(), None, "nothing left to write");
        // The change is in the next snapshot.
        assert_eq!(s.snapshot_start(LogIndex(0)), 1);
        let next = s.snapshot_take().unwrap();
        assert_ne!(next, before);
        let (_, b) = decode_key_record::<Tiny>(&mut Dec::new(&next[1..])).unwrap();
        assert_eq!(b.n, 2);
    }

    #[test]
    fn removal_during_snapshot_writes_old_state_then_tombstone() {
        let mut s = tiny_units();
        let k = bkey(Key::new(0, 1));
        s.edit(k, add);
        s.snapshot_start(LogIndex(0));
        let before = key_record(k, s.get(&k));
        s.remove(k);
        assert_eq!(s.snapshot_take(), Some(before));
        s.snapshot_start(LogIndex(0));
        assert_eq!(s.snapshot_take(), Some(key_record::<Tiny>(k, None)));
    }

    #[test]
    fn abort_keeps_units_dirty() {
        let mut s = tiny_units();
        let k = bkey(Key::new(0, 1));
        s.edit(k, add);
        s.snapshot_start(LogIndex(0));
        s.edit(k, add);
        assert!(s.snap.cow_bytes > 0);
        s.snapshot_abort();
        assert_eq!(s.snap.cow_bytes, 0);
        assert_eq!(s.snapshot_start(LogIndex(0)), 1);
    }

    #[test]
    fn abort_brings_back_units_already_written() {
        let mut s = tiny_units();
        let keys: Vec<BKey> = (1..=4).map(|u| bkey(Key::new(0, u))).collect();
        for k in &keys {
            s.edit(*k, add);
        }
        assert_eq!(s.snapshot_start(LogIndex(0)), 4);
        // Two written, then the file fails: all four go into the next one.
        assert!(s.snapshot_take().is_some() && s.snapshot_take().is_some());
        s.snapshot_abort();
        assert_eq!(s.snapshot_start(LogIndex(0)), 4);
        // Ended, then the write failed: the same.
        while s.snapshot_take().is_some() {}
        s.snapshot_abort();
        assert_eq!(s.snapshot_start(LogIndex(0)), 4);
        // Once a new snapshot started, the previous one is final.
        while s.snapshot_take().is_some() {}
        assert_eq!(s.snapshot_start(LogIndex(0)), 0);
        s.snapshot_abort();
        assert_eq!(s.snapshot_start(LogIndex(0)), 0);
    }

    #[test]
    fn a_written_snapshot_is_confirmed_and_frees_its_list() {
        // The keys a snapshot wrote were kept until the next start.
        let mut s = tiny_units();
        let keys: Vec<BKey> = (1..=4).map(|u| bkey(Key::new(0, u))).collect();
        for k in &keys {
            s.edit(*k, add);
        }
        assert_eq!(s.snapshot_start(LogIndex(5)), 4);
        assert!(s.snapshot_take().is_some() && s.snapshot_take().is_some());
        // Unfinished: no effect.
        s.snapshot_done(LogIndex(5));
        assert_eq!((s.snap_taken.len(), s.snap_last), (2, Some(LogIndex(5))));
        while s.snapshot_take().is_some() {}
        // Another snapshot's index: no effect.
        s.snapshot_done(LogIndex(4));
        assert_eq!(s.snap_taken.len(), 4);
        s.snapshot_done(LogIndex(5));
        assert_eq!((s.snap_taken.capacity(), s.snap_last, s.snapshot_since()), (0, None, LogIndex(5)));
        // Confirmed: an abort brings nothing back; the next starts after 5.
        s.snapshot_abort();
        assert_eq!(s.snapshot_start(LogIndex(9)), 0);
        assert_eq!(s.snapshot_since(), LogIndex(5));
        s.snapshot_done(LogIndex(9));
        s.snapshot_start(LogIndex(12));
        assert_eq!(s.snapshot_since(), LogIndex(9));
    }

    #[test]
    fn a_snapshot_starts_after_the_last_one_confirmed() {
        let mut s = tiny_units();
        s.snapshot_start(LogIndex(5));
        assert_eq!(s.snapshot_since(), LogIndex(0), "the first holds every key");
        s.snapshot_start(LogIndex(9));
        assert_eq!(s.snapshot_since(), LogIndex(5));
        // An aborted one is not confirmed by the next start.
        s.snapshot_abort();
        s.snapshot_start(LogIndex(12));
        assert_eq!(s.snapshot_since(), LogIndex(5));
        s.snapshot_start(LogIndex(14));
        assert_eq!(s.snapshot_since(), LogIndex(12));
        // Restored up to 20: the next starts after 20. Every key dirty: at 0.
        s.clear_dirty(LogIndex(20));
        s.snapshot_start(LogIndex(21));
        assert_eq!(s.snapshot_since(), LogIndex(20));
        s.mark_all_dirty();
        s.snapshot_start(LogIndex(22));
        assert_eq!(s.snapshot_since(), LogIndex(0));
    }

    /// The keys of `n` units spread over several vshards.
    fn spread(n: u64) -> Vec<BKey> {
        (1..=n).map(|u| bkey(Key::new(0, u))).collect()
    }

    fn all_records(s: &mut Units<Tiny>) -> Vec<Vec<u8>> {
        std::iter::from_fn(|| s.snapshot_take()).collect()
    }

    #[test]
    fn snapshots_are_byte_identical_whatever_the_insert_order() {
        let keys = spread(200);
        let mut a = tiny_units();
        let mut b = tiny_units();
        for k in &keys {
            a.edit(*k, add);
        }
        for k in keys.iter().rev() {
            b.edit(*k, add);
        }
        assert_eq!(a.snapshot_start(LogIndex(1)), keys.len());
        assert_eq!(b.snapshot_start(LogIndex(1)), keys.len());
        let (ra, rb) = (all_records(&mut a), all_records(&mut b));
        assert_eq!(ra, rb);
        // In key order, each key once.
        let mut sorted = keys.clone();
        sorted.sort_unstable();
        let want: Vec<Vec<u8>> = sorted.iter().map(|k| key_record(*k, a.get(k))).collect();
        assert_eq!(ra, want);
        // A full snapshot of a restored-like copy (keys inserted whole, in
        // another order) writes the same bytes.
        let mut c = tiny_units();
        for k in sorted.iter().rev() {
            c.insert(*k, a.get(k).unwrap().clone());
        }
        a.mark_all_dirty();
        c.mark_all_dirty();
        a.snapshot_start(LogIndex(2));
        c.snapshot_start(LogIndex(2));
        assert_eq!(all_records(&mut a), all_records(&mut c));
    }

    #[test]
    fn a_snapshot_keeps_its_view_across_vshards_and_aborts_whole() {
        let keys = spread(40);
        let mut s = tiny_units();
        for k in &keys {
            s.edit(*k, add);
        }
        let mut sorted = keys.clone();
        sorted.sort_unstable();
        let before: Vec<Vec<u8>> = sorted.iter().map(|k| key_record(*k, s.get(k))).collect();
        assert_eq!(s.snapshot_start(LogIndex(1)), keys.len());
        // Half written, then every key changes (the last one is removed):
        // the rest is still written as of the start.
        let mut got: Vec<Vec<u8>> = (0..20).map(|_| s.snapshot_take().unwrap()).collect();
        for k in &keys[..keys.len() - 1] {
            s.edit(*k, add);
        }
        s.remove(keys[keys.len() - 1]);
        got.extend(all_records(&mut s));
        assert_eq!(got, before);
        // Every changed key is in the next one; an abort brings back all of
        // the ones it wrote and the ones it did not reach.
        assert_eq!(s.snapshot_start(LogIndex(2)), keys.len());
        assert!(s.snapshot_take().is_some());
        s.snapshot_abort();
        assert_eq!(s.snapshot_start(LogIndex(3)), keys.len());
        assert_eq!(all_records(&mut s).len(), keys.len());
        assert_eq!(s.snapshot_start(LogIndex(4)), 0);
    }

    #[test]
    fn vshard_keys_count_and_drop_empty_vshards() {
        let mut ks = VShardKeys::default();
        let keys = spread(10);
        for k in keys.iter().chain(&keys) {
            ks.insert(*k);
        }
        assert_eq!(ks.len(), keys.len(), "a key twice counts once");
        for k in &keys {
            assert!(ks.contains(k));
            ks.remove(k);
            ks.remove(k);
            assert!(!ks.contains(k));
        }
        assert_eq!(ks.len(), 0);
        assert!(ks.by_vshard.is_empty(), "no empty vshard sets left");
        assert!(ks.vshards_desc().is_empty());
    }

    #[test]
    fn keys_of_vshard_lists_one_vshard_in_key_order() {
        let mut s = tiny_units();
        // Five keys of one vshard among others.
        let v = bkey(Key::new(0, 1)).0;
        let same: Vec<BKey> = (1..1_000_000).map(|u| bkey(Key::new(0, u))).filter(|k| k.0 == v).take(5).collect();
        let keys: Vec<BKey> = same.iter().copied().chain(spread(300)).collect();
        for k in keys.iter().rev() {
            s.edit(*k, |_| ());
        }
        let mut want = same.clone();
        want.sort_unstable();
        assert_eq!(want.len(), 5);
        assert_eq!(s.keys_of_vshard(v), want);
        for k in &want {
            s.remove(*k);
        }
        assert!(s.keys_of_vshard(v).is_empty());
        let distinct: std::collections::BTreeSet<BKey> = keys.iter().copied().collect();
        assert_eq!(s.iter().count(), distinct.len() - want.len());
        // Every key is listed under its own vshard, whatever the insert order.
        let mut c = tiny_units();
        for k in &keys {
            c.edit(*k, |_| ());
        }
        let mut from_walks: Vec<BKey> = Vec::new();
        let vshards: std::collections::BTreeSet<VShardId> = distinct.iter().map(|k| k.0).collect();
        for vs in vshards {
            from_walks.extend(c.keys_of_vshard(vs));
        }
        assert_eq!(from_walks, distinct.into_iter().collect::<Vec<_>>());
    }

    #[test]
    fn a_slot_changes_nothing_until_edit() {
        let mut s = tiny_units();
        let k = bkey(Key::new(0, 1));
        // A look at a missing key creates nothing and marks nothing dirty.
        assert!(s.slot(k).get().is_none());
        assert!(s.get(&k).is_none());
        assert_eq!((s.iter().count(), total(&s), s.snapshot_start(LogIndex(1))), (0, 0, 0));
        // An edit through the slot creates the key and counts it.
        s.slot(k).edit(add);
        assert_eq!(s.get(&k).map(|b| b.n), Some(1));
        assert_eq!(total(&s), s.get(&k).map_or(0, Tiny::ram));
        // A look at an existing key sees it and leaves it clean.
        assert_eq!(s.snapshot_start(LogIndex(2)), 1);
        while s.snapshot_take().is_some() {}
        assert_eq!(s.slot(k).get().map(|b| b.n), Some(1));
        assert_eq!(s.snapshot_start(LogIndex(3)), 0, "a look is not a change");
    }

    #[test]
    fn a_slot_edit_during_a_snapshot_keeps_the_unit_as_it_was() {
        let mut s = tiny_units();
        let (k, gone) = (bkey(Key::new(0, 1)), bkey(Key::new(0, 2)));
        s.edit(k, add);
        s.edit(gone, add);
        s.remove(gone);
        assert_eq!(s.snapshot_start(LogIndex(1)), 2);
        let before = key_record(k, s.get(&k));
        let slot = s.slot(k);
        assert!(slot.get().is_some());
        slot.edit(add);
        // A key removed before the start and made again during it: its
        // tombstone is what the snapshot writes.
        s.slot(gone).edit(add);
        let mut want = vec![(k, before), (gone, key_record::<Tiny>(gone, None))];
        want.sort_unstable_by_key(|(k, _)| *k);
        assert_eq!(all_records(&mut s), want.into_iter().map(|(_, r)| r).collect::<Vec<_>>());
        assert_eq!(s.snap.cow_bytes, 0);
        assert_eq!(s.snapshot_start(LogIndex(2)), 2, "both changed again");
    }
    /// Outside `edit_cold` a change of file refs would go uncounted, and the
    /// files be taken for dead.
    #[test]
    #[should_panic(expected = "use edit_cold")]
    fn an_edit_that_changes_cold_refs_is_noticed() {
        tiny_units().edit(bkey(Key::new(0, 1)), |u| u.files = vec![(file(1, 1), 1)]);
    }

    #[test]
    fn cold_refs_follow_insert_edit_cold_and_remove() {
        let mut s = tiny_units();
        let (k, k2) = (bkey(Key::new(0, 1)), bkey(Key::new(0, 2)));
        let (f1, f2, foreign) = (file(1, 1), file(1, 2), file(2, 1));
        // Only the group's own files count; a file twice counts both refs.
        s.insert(k, Tiny { n: 1, files: vec![(f1, 100), (f1, 50), (foreign, 7)], ..Tiny::default() });
        assert_eq!((s.cold.live_of(&f1), s.cold.live_of(&foreign)), (150, 0));
        assert!(s.cold.links_match(&[(f1, k)].into_iter().collect()), "one link per file and unit");
        s.insert(k2, Tiny { n: 1, files: vec![(f1, 10)], ..Tiny::default() });
        assert_eq!(s.cold.live_of(&f1), 160);
        // A replacing insert moves the old unit's refs to the new one's.
        s.insert(k2, Tiny { n: 1, files: vec![(f2, 30)], ..Tiny::default() });
        assert_eq!((s.cold.live_of(&f1), s.cold.live_of(&f2)), (150, 30));
        // `edit_cold` moves them too; a plain `edit` leaves the table.
        s.edit_cold(k, |u| u.files = vec![(f2, 5)]);
        assert_eq!((s.cold.live_of(&f1), s.cold.live_of(&f2)), (0, 35));
        s.edit(k, add);
        assert_eq!(s.cold.live_of(&f2), 35);
        s.cold.settle(LogTime(9));
        assert_eq!(s.cold.dead_by(LogTime(9), None).map(|(_, f)| f).collect::<Vec<_>>(), vec![f1], "no unit refers to f1");
        // `edit_cold` of a missing key makes the unit, then counts its refs.
        let k3 = bkey(Key::new(0, 3));
        s.edit_cold(k3, |u| u.files = vec![(f2, 1)]);
        assert_eq!(s.cold.live_of(&f2), 36);
        // A removal drops its refs.
        s.remove(k);
        s.remove(k2);
        s.remove(k3);
        assert_eq!((s.cold.live_of(&f2), total(&s)), (0, 0));
        assert!(s.cold.links_match(&std::collections::BTreeSet::new()), "no unit left linked");
    }

    #[test]
    fn the_cold_table_counts_in_the_sets_ram() {
        let mut s = tiny_units();
        let empty = s.sets_ram(ENTRY);
        s.insert(bkey(Key::new(0, 1)), Tiny { n: 1, files: vec![(file(1, 1), 10), (file(1, 2), 10)], ..Tiny::default() });
        // Two files, live and draining, each linked once; and the dirty mark.
        assert_eq!(s.cold.len(), 6);
        assert_eq!(s.sets_ram(ENTRY), empty + (1 + 6) * ENTRY);
    }
}
