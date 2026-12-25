//! Block-file liveness and compaction.
//!
//! Per block file of this group: the bytes current blocks refer to in it,
//! their head regions (`RunRef::len`) and the sealed pages they keep
//! (`RunMeta::pages`), and the carried runs in it with their records'
//! copies. A file is dead once that is 0: from the end of that
//! batch, it is listed for deletion after `Tune::gc_grace_ms` and forgotten
//! `DEAD_KEPT_MS` after it died, not counting the time the whole group was
//! stopped. Nobody acknowledges a delete: what a member kept, as S3 or the
//! member was away, goes when it hears which files to keep (`kept`). A file
//! under half live (`2 * bytes < len`) is draining: the next reindex of each
//! key still referring to it rewrites those pages into its new file
//! (`State::cold_jobs_due`), so its count falls to 0.
//!
//! The counts follow the units (`store::Units` calls `add` and `sub` on
//! every change of a unit's cold-file refs), so a restore rebuilds them; the dead list
//! travels in the snapshot's global record.
//!
//! Draining needs no luck: the table also keeps, per file, the keys whose
//! blocks refer to it (`link`), and the keys of draining files are due for
//! a reindex (`draining_keys`; their block alone if they have nothing else
//! to fold), so a quiet key does not keep a mostly dead file alive.
//!
//! A RAM cache (`Unit::EVICT`) drops the links of a unit that leaves RAM
//! and counts it per file instead (`out`): the node asks the helper for
//! the keys of a draining file with such keys (`draining_out`), found by
//! scanning the snapshot files, and reads them back, which links them
//! again.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use plinth_core::cold::FileId;
use plinth_core::{GroupId, LogTime};
use plinth_wire::DecodeError;

use crate::codec::*;
use crate::store::BKey;

/// A block file's id (snapshot, export and dead-list format).
pub fn put_file_id(out: &mut Vec<u8>, f: &FileId) {
    put_u64(out, f.group.0);
    put_index(out, f.gen);
    put_u32(out, f.crc);
    put_u64(out, f.len);
}

/// Read a block file id (`put_file_id`).
pub fn get_file_id(d: &mut Dec<'_>) -> Result<FileId, DecodeError> {
    Ok(FileId { group: GroupId(d.u64()?), gen: get_index(d)?, crc: d.u32()?, len: d.u64()? })
}

/// Encoded size of a `put_file_id`.
pub const FILE_ID_BYTES: usize = 8 + 8 + 4 + 8;

/// How long a dead file stays listed after it died. `Tune::gc_grace_ms`
/// must be shorter, or the file is never listed.
pub const DEAD_KEPT_MS: u64 = 60 * 60_000;

/// The most of the time between two batches that counts for how long a
/// file has been dead. A longer one may be a stop of the whole group, when
/// no leader listed anything.
const GAP_COUNTED_MS: u64 = 10 * 60_000;

/// A dead file and when it died: its place in the dead list.
pub type DeadAt = (LogTime, FileId);

/// The liveness table of one group's block files.
#[derive(Debug, Default)]
pub struct BlockFiles {
    /// Per file blocks refer to: the bytes they refer to in it.
    live: BTreeMap<FileId, u64>,
    /// Live files under half live.
    draining: BTreeSet<FileId>,
    /// Files no block refers to, with the time they became so.
    dead: BTreeMap<FileId, LogTime>,
    /// `dead`, oldest first.
    dead_order: BTreeSet<(LogTime, FileId)>,
    /// Files whose count fell to zero (or that a job wrote) in the batch
    /// being applied (`settle`).
    released: Vec<FileId>,
    /// Per file, the keys whose blocks refer to it (`draining_keys`).
    keys: BTreeMap<FileId, BTreeSet<BKey>>,
    /// Entries in `keys` (kept: `len` is O(1)).
    links: usize,
    /// Per file, the keys referring to it that left RAM (their links
    /// dropped, their bytes still counted in `live`).
    out: BTreeMap<FileId, u32>,
}

/// True if `live` bytes of `f` are under half of it.
fn draining(f: &FileId, live: u64) -> bool {
    live.saturating_mul(2) < f.len
}

impl BlockFiles {
    /// A block now refers to `bytes` of `f`.
    pub fn add(&mut self, f: FileId, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let e = self.live.entry(f).or_insert(0);
        *e = e.saturating_add(bytes);
        let live = *e;
        self.class(f, live);
        // Referred to again (a key moved back): no longer dead.
        if let Some(t) = self.dead.remove(&f) {
            self.dead_order.remove(&(t, f));
        }
    }

    /// A block no longer refers to `bytes` of `f`.
    pub fn sub(&mut self, f: FileId, bytes: u64) {
        let Some(e) = self.live.get_mut(&f) else { return };
        *e = e.saturating_sub(bytes);
        let live = *e;
        if live == 0 {
            self.live.remove(&f);
            self.draining.remove(&f);
            self.out.remove(&f);
            self.released.push(f);
        } else {
            self.class(f, live);
        }
    }

    /// Key `k`'s block refers to `f` (one entry per key and file, however
    /// many parts of it are in `f`). Called after the `add`s of a block.
    pub(crate) fn link(&mut self, f: FileId, k: BKey) {
        self.insert_link(f, k);
    }

    /// `link`; true if `k` was not linked to `f`.
    fn insert_link(&mut self, f: FileId, k: BKey) -> bool {
        let new = self.keys.entry(f).or_default().insert(k);
        if new {
            self.links = self.links.saturating_add(1);
        }
        new
    }

    /// Key `k`, out of RAM, is back in RAM and refers to `f`: linked
    /// again, and no longer counted out (`left_ram`).
    pub(crate) fn back_in_ram(&mut self, f: FileId, k: BKey) {
        if self.insert_link(f, k) {
            if let Some(n) = self.out.get_mut(&f) {
                *n -= 1;
                if *n == 0 {
                    self.out.remove(&f);
                }
            }
        }
    }

    /// Key `k`, referring to `f`, leaves RAM: its link goes, and it is
    /// counted out of RAM instead (once per key and file).
    pub(crate) fn left_ram(&mut self, f: FileId, k: BKey) {
        if self.remove_link(f, k) {
            *self.out.entry(f).or_insert(0) += 1;
        }
    }

    /// Key `k`'s block no longer refers to `f`. Called with the `sub`s of a
    /// block, before the `link`s of the block that replaces it.
    pub(crate) fn unlink(&mut self, f: FileId, k: BKey) {
        self.remove_link(f, k);
    }

    /// `unlink`; true if `k` was linked to `f`.
    fn remove_link(&mut self, f: FileId, k: BKey) -> bool {
        let Some(set) = self.keys.get_mut(&f) else { return false };
        let had = set.remove(&k);
        if had {
            self.links = self.links.saturating_sub(1);
        }
        if set.is_empty() {
            self.keys.remove(&f);
        }
        had
    }

    /// The keys whose blocks refer to a draining file, file by file (lowest
    /// first). A reindex of each moves its head and its pages in the file
    /// out (`State::cold_jobs_due`), so the file empties and dies.
    pub fn draining_keys(&self) -> impl Iterator<Item = BKey> + '_ {
        self.draining.iter().filter_map(|f| self.keys.get(f)).flatten().copied()
    }

    /// The draining files some keys referring to which are out of RAM, so
    /// `draining_keys` does not name them (lowest first). O(draining files).
    pub fn draining_out(&self) -> impl Iterator<Item = FileId> + '_ {
        self.draining.iter().filter(|f| self.out.contains_key(f)).copied()
    }

    /// Key `k` refers to `bytes` of `f` and left RAM (tests of engines
    /// whose units refer to no block file).
    #[cfg(any(test, feature = "testkit"))]
    pub fn debug_out_of_ram(&mut self, f: FileId, k: BKey, bytes: u64) {
        self.add(f, bytes);
        self.link(f, k);
        self.left_ram(f, k);
    }

    /// Keys referring to `f` that are out of RAM.
    pub fn out_of_ram(&self, f: &FileId) -> u32 {
        self.out.get(f).copied().unwrap_or(0)
    }

    /// A job wrote `f` (an applied `IndexMerge`): dead at the end of the
    /// batch unless a block refers to it then (every key of the job was
    /// skipped, or a repeat of a job whose file died).
    pub fn written(&mut self, f: FileId) {
        self.released.push(f);
    }

    fn class(&mut self, f: FileId, live: u64) {
        if draining(&f, live) {
            self.draining.insert(f);
        } else {
            self.draining.remove(&f);
        }
    }

    /// True if `f` is draining.
    pub fn is_draining(&self, f: &FileId) -> bool {
        self.draining.contains(f)
    }

    /// True if `f` is draining, or would be once `leaving` more of the bytes
    /// referred to are gone and some are left. A reindex that moves them out
    /// takes what its keys keep in `f` along: left for the next one, those pages
    /// would take the keys' heads out of the file written now, which may drain
    /// in its turn, and so on for ever.
    pub fn drains_without(&self, f: &FileId, leaving: u64) -> bool {
        let left = self.live.get(f).copied().unwrap_or(0).saturating_sub(leaving);
        self.is_draining(f) || (left > 0 && draining(f, left))
    }

    /// A batch at `time` starts, the one before was at `last`: of a long gap
    /// only `GAP_COUNTED_MS` count, so a file that died shortly before the
    /// whole group stopped is still listed after the start. O(1) without
    /// such a gap.
    #[inline]
    pub(crate) fn pass_gap(&mut self, last: LogTime, time: LogTime) {
        let skipped = time.0.saturating_sub(last.0).saturating_sub(GAP_COUNTED_MS);
        if skipped > 0 && !self.dead.is_empty() {
            self.dead.values_mut().for_each(|t| *t = t.plus_ms(skipped));
            self.dead_order = self.dead.iter().map(|(f, t)| (*t, *f)).collect();
        }
    }

    /// End of a batch at `time`: files released in it (and not taken again)
    /// are dead from `time`; files dead for `DEAD_KEPT_MS` are forgotten.
    /// O(1) when nothing changed.
    #[inline]
    pub(crate) fn settle(&mut self, time: LogTime) {
        for f in self.released.drain(..) {
            if !self.live.contains_key(&f) && !self.dead.contains_key(&f) {
                self.dead.insert(f, time);
                self.dead_order.insert((time, f));
            }
        }
        let cutoff = time.minus_ms(DEAD_KEPT_MS);
        while let Some(&(t, f)) = self.dead_order.first() {
            if t > cutoff {
                break;
            }
            self.dead_order.pop_first();
            self.dead.remove(&f);
        }
    }

    /// After a restore: the counts follow the restored keys; what the
    /// restore itself released is not a death (the dead list came with the
    /// snapshot).
    pub(crate) fn restored(&mut self) {
        self.released.clear();
    }

    /// Files dead at or before `cutoff`, with their time, oldest first; from
    /// the one after `after` on.
    pub(crate) fn dead_by(&self, cutoff: LogTime, after: Option<DeadAt>) -> impl Iterator<Item = DeadAt> + '_ {
        let from = after.map_or(Bound::Unbounded, Bound::Excluded);
        self.dead_order.range((from, Bound::Unbounded)).take_while(move |(t, _)| *t <= cutoff).copied()
    }

    /// The files a member keeps a copy of, in order from the one after
    /// `after` on, at most `max`: those blocks refer to, and those that died
    /// after `cutoff` (they are not in `dead_by` yet).
    pub(crate) fn kept(&self, cutoff: LogTime, after: Option<FileId>, max: usize) -> Vec<FileId> {
        let from = (after.map_or(Bound::Unbounded, Bound::Excluded), Bound::Unbounded);
        let live = self.live.range(from).map(|(f, _)| *f).take(max);
        let dying = self.dead.range(from).filter(|(_, t)| **t > cutoff).map(|(f, _)| *f).take(max);
        let mut files: Vec<FileId> = live.chain(dying).collect();
        files.sort_unstable();
        files.truncate(max);
        files
    }

    /// Entries kept, for `Keys::sets_ram`.
    pub fn len(&self) -> usize {
        self.live.len() + self.draining.len() + 2 * self.dead.len() + self.links + self.out.len()
    }

    /// No entry kept.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The dead list, as the snapshot's global record keeps it.
    pub(crate) fn encode_dead(&self, out: &mut Vec<u8>) {
        put_len(out, self.dead_order.len());
        for (t, f) in &self.dead_order {
            put_file_id(out, f);
            put_time(out, *t);
        }
    }

    /// Replace the dead list with one `encode_dead` wrote.
    pub(crate) fn decode_dead(&mut self, d: &mut Dec<'_>) -> Result<(), DecodeError> {
        let n = d.len("dead block files", FILE_ID_BYTES + 8)?;
        self.dead.clear();
        self.dead_order.clear();
        for _ in 0..n {
            let f = get_file_id(d)?;
            let t = get_time(d)?;
            if self.dead.insert(f, t).is_some() {
                return Err(DecodeError::Invalid("a dead block file twice"));
            }
            self.dead_order.insert((t, f));
        }
        Ok(())
    }

    /// True if the counts equal `recount` (per file: bytes referred to),
    /// the draining set follows them, no file is both live and dead and
    /// nothing waits to settle (`check_ram`).
    #[cfg(any(test, feature = "testkit"))]
    pub fn matches(&self, recount: &BTreeMap<FileId, u64>) -> bool {
        let draining: BTreeSet<FileId> = recount.iter().filter(|(f, n)| draining(f, **n)).map(|(f, _)| *f).collect();
        self.live == *recount
            && self.draining == draining
            && self.dead.keys().all(|f| !self.live.contains_key(f))
            && self.released.is_empty()
            && self.dead.len() == self.dead_order.len()
    }

    /// True if the per-file keys equal `recount` (file, key) and their
    /// count is kept (`check_ram`).
    #[cfg(any(test, feature = "testkit"))]
    pub fn links_match(&self, recount: &BTreeSet<(FileId, BKey)>) -> bool {
        let kept: BTreeSet<(FileId, BKey)> = self.keys.iter().flat_map(|(f, ks)| ks.iter().map(move |k| (*f, *k))).collect();
        kept == *recount && self.links == kept.len()
    }

    /// The bytes blocks and carried runs refer to in `f` (tests).
    #[cfg(any(test, feature = "testkit"))]
    pub fn live_of(&self, f: &FileId) -> u64 {
        self.live.get(f).copied().unwrap_or(0)
    }

    /// The dead files with their times, oldest first (tests).
    #[cfg(any(test, feature = "testkit"))]
    pub fn dead_list(&self) -> Vec<(LogTime, FileId)> {
        self.dead_order.iter().copied().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::{GroupId, LogIndex};

    fn f(gen: u64) -> FileId {
        FileId { group: GroupId(1), gen: LogIndex(gen), crc: 7, len: 99 }
    }

    fn dead(t: &BlockFiles, at: u64) -> Vec<u64> {
        t.dead_by(LogTime(at), None).map(|(_, x)| x.gen.0).collect()
    }

    #[test]
    fn a_file_dies_when_no_block_refers_to_any_byte_of_it() {
        let mut t = BlockFiles::default();
        assert!(t.is_empty());
        // Two heads and some pages in file 1, pages of file 1 in a block of file 2.
        t.add(f(1), 30);
        assert!(!t.is_empty());
        t.add(f(1), 30);
        t.add(f(2), 60);
        t.add(f(1), 0);
        t.sub(f(1), 30);
        t.settle(LogTime(10));
        assert!(dead(&t, u64::MAX).is_empty(), "30 bytes still referred to");
        t.sub(f(1), 30);
        // Not counted (another group's, or never added): nothing.
        t.sub(f(3), 5);
        t.settle(LogTime(20));
        assert_eq!(dead(&t, 19), Vec::<u64>::new());
        assert_eq!(dead(&t, 20), vec![1]);
        assert_eq!(t.dead_list(), vec![(LogTime(20), f(1))]);
        assert!(t.matches(&[(f(2), 60)].into_iter().collect()));
    }

    #[test]
    fn a_file_under_half_live_is_draining_until_it_dies() {
        let mut t = BlockFiles::default();
        // `len` 99: 50 bytes or more is at least half.
        t.add(f(1), 50);
        assert!(!t.is_draining(&f(1)));
        t.sub(f(1), 1);
        assert!(t.is_draining(&f(1)), "49 of 99");
        t.add(f(1), 1);
        assert!(!t.is_draining(&f(1)), "back to half");
        t.sub(f(1), 40);
        assert!(t.is_draining(&f(1)));
        assert!(t.matches(&[(f(1), 10)].into_iter().collect()));
        t.sub(f(1), 10);
        assert!(!t.is_draining(&f(1)), "dead, not draining");
        t.settle(LogTime(1));
        assert_eq!(dead(&t, 1), vec![1]);
        assert!(t.matches(&BTreeMap::new()));
    }

    #[test]
    fn a_file_would_drain_once_enough_of_it_leaves() {
        let mut t = BlockFiles::default();
        // `len` 99.
        t.add(f(1), 80);
        assert!(!t.drains_without(&f(1), 0) && !t.drains_without(&f(1), 30), "50 of 99 stay");
        assert!(t.drains_without(&f(1), 31), "49 of 99");
        assert!(!t.drains_without(&f(1), 80), "nothing would be left to move");
        t.sub(f(1), 60);
        assert!(t.drains_without(&f(1), 0), "it is draining");
        assert!(!t.drains_without(&f(2), 0), "not known");
    }

    #[test]
    fn a_file_taken_again_is_not_dead() {
        let mut t = BlockFiles::default();
        t.add(f(1), 60);
        // Released and taken again within one batch (a swap within the file).
        t.sub(f(1), 60);
        t.add(f(1), 60);
        t.settle(LogTime(5));
        assert!(dead(&t, u64::MAX).is_empty());
        // Dead, then a key moved back refers to it.
        t.sub(f(1), 60);
        t.settle(LogTime(6));
        assert_eq!(dead(&t, u64::MAX), vec![1]);
        t.add(f(1), 60);
        t.settle(LogTime(7));
        assert!(dead(&t, u64::MAX).is_empty());
        assert!(t.matches(&[(f(1), 60)].into_iter().collect()));
    }

    #[test]
    fn a_written_file_no_block_refers_to_is_dead() {
        let mut t = BlockFiles::default();
        // Every key of the job skipped.
        t.written(f(1));
        // A block refers to this one by the end of the batch.
        t.written(f(2));
        t.add(f(2), 60);
        t.settle(LogTime(3));
        assert_eq!(dead(&t, u64::MAX), vec![1]);
        // A repeat of the job: already dead, the time stays.
        t.written(f(1));
        t.settle(LogTime(4));
        assert_eq!(t.dead_list(), vec![(LogTime(3), f(1))]);
        assert!(t.matches(&[(f(2), 60)].into_iter().collect()));
    }

    #[test]
    fn a_member_keeps_live_files_and_those_that_just_died() {
        let mut t = BlockFiles::default();
        for gen in 1..=6 {
            t.add(f(gen), 60);
        }
        for (gen, at) in [(2, 100), (5, 200)] {
            t.sub(f(gen), 60);
            t.settle(LogTime(at));
        }
        let kept = |cutoff, after: Option<u64>, max| t.kept(LogTime(cutoff), after.map(f), max).iter().map(|f| f.gen.0).collect::<Vec<_>>();
        assert_eq!(kept(99, None, 10), [1, 2, 3, 4, 5, 6]);
        assert_eq!(kept(100, None, 10), [1, 3, 4, 5, 6], "2 is listed as dead by now");
        assert_eq!(dead(&t, 100), [2]);
        assert_eq!(kept(200, None, 10), [1, 3, 4, 6]);
        // In parts, each from the one after the last of the part before.
        assert_eq!([kept(100, None, 2), kept(100, Some(3), 2), kept(100, Some(5), 2)], [vec![1, 3], vec![4, 5], vec![6]]);
        assert_eq!(kept(100, Some(6), 2), [0; 0]);
    }

    #[test]
    fn dead_files_are_forgotten_an_hour_after_they_died() {
        let mut t = BlockFiles::default();
        for (gen, at) in [(1, 100), (2, 200)] {
            t.add(f(gen), 60);
            t.sub(f(gen), 60);
            t.settle(LogTime(at));
        }
        t.settle(LogTime(100 + DEAD_KEPT_MS - 1));
        assert_eq!(dead(&t, u64::MAX), vec![1, 2]);
        t.settle(LogTime(100 + DEAD_KEPT_MS));
        assert_eq!(dead(&t, u64::MAX), vec![2]);
        t.settle(LogTime(200 + DEAD_KEPT_MS));
        assert!(dead(&t, u64::MAX).is_empty());
        assert_eq!(t.len(), 0);
    }

    #[test]
    fn the_dead_list_round_trips_and_a_restore_forgets_releases() {
        let mut t = BlockFiles::default();
        for gen in [3, 1] {
            t.add(f(gen), 60);
            t.sub(f(gen), 60);
            t.settle(LogTime(gen * 10));
        }
        let mut out = Vec::new();
        t.encode_dead(&mut out);
        let mut back = BlockFiles::default();
        back.add(f(9), 60);
        back.sub(f(9), 60);
        let mut d = Dec::new(&out);
        back.decode_dead(&mut d).unwrap();
        d.finish().unwrap();
        back.restored();
        back.settle(LogTime(40));
        assert_eq!(back.dead_list(), t.dead_list(), "what the restore released is no death");
        // A file listed twice is refused.
        let mut twice = Vec::new();
        put_len(&mut twice, 2);
        for _ in 0..2 {
            put_u64(&mut twice, 1);
            put_index(&mut twice, LogIndex(1));
            put_u32(&mut twice, 7);
            put_u64(&mut twice, 99);
            put_time(&mut twice, LogTime(1));
        }
        assert_eq!(back.decode_dead(&mut Dec::new(&twice)), Err(DecodeError::Invalid("a dead block file twice")));
        assert!(back.decode_dead(&mut Dec::new(&out[..out.len() - 1])).is_err(), "short");
    }
}
