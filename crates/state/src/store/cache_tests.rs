//! The RAM cache of the units map, at both levels, against the map that
//! keeps everything in RAM.

use std::collections::BTreeMap;

use plinth_core::cold::FileId;
use plinth_core::{GroupId, Key, LogIndex, LogTime};

use super::*;
use crate::cache::{Locate, SnapFileId};
use crate::codec::{put_record, Dec};
use crate::tiny::{TinyMarks, TinyOf};

const HOME: GroupId = GroupId(1);

/// The leader's local snapshot files.
#[derive(Default)]
struct Disk(BTreeMap<SnapFileId, Vec<u8>>);

impl Disk {
    fn read(&self, r: &SpanRead) -> &[u8] {
        let f = &self.0[&r.file];
        &f[r.offset as usize..(r.offset + u64::from(r.len)) as usize]
    }
}

fn units<const M: u8>() -> Units<TinyOf<M>> {
    let mut u = Units::new(HOME, TinyMarks::default());
    u.set_cache_budget(1);
    u
}

fn bk(id: u64) -> BKey {
    bkey(Key::new(0, id))
}

/// Write a snapshot at `index` as the state crate does (`whole`: every
/// key, merged with the base), reading what a whole one needs from `disk`.
fn snapshot<U: Unit>(s: &mut Units<U>, disk: &mut Disk, index: u64, whole: bool) {
    if whole {
        s.mark_all_dirty();
    }
    let since = s.snapshot_since();
    s.snapshot_start(LogIndex(index));
    let file = SnapFileId { index: LogIndex(index), base: false };
    let merging = U::EVICT != Evict::Off && since == LogIndex(0);
    if U::EVICT != Evict::Off {
        s.file_writing(file, since == LogIndex(0));
        if merging {
            s.whole_begin();
        }
    }
    let mut f = Vec::new();
    crate::snapshot::test_head(&mut f, HOME, since, LogIndex(index));
    let mut count = 0u64;
    for turn in 0.. {
        assert!(turn < 1_000_000, "the snapshot never ends");
        let next = if s.whole_active() {
            match s.whole_take().unwrap() {
                WholeStep::Record(k, p) => Some((k, p)),
                WholeStep::Done => None,
                WholeStep::Read => {
                    let r = s.whole_wants().unwrap();
                    let bytes = disk.read(&r).to_vec();
                    s.whole_feed(&r, &bytes).unwrap();
                    continue;
                }
            }
        } else {
            s.snapshot_take_keyed()
        };
        match next {
            Some((k, p)) => {
                if U::EVICT != Evict::Off {
                    s.file_note(k, f.len() as u64);
                }
                put_record(&mut f, &p);
                count += 1;
            }
            None => break,
        }
    }
    if U::EVICT != Evict::Off {
        s.file_note_end(f.len() as u64);
    }
    put_record(&mut f, &crate::snapshot::end_record(LogIndex(index), count));
    disk.0.insert(file, f);
    s.snapshot_done(LogIndex(index));
}

/// Make unit `k` ready for a step: read it back if it is out of RAM.
fn ready<U: Unit>(s: &mut Units<U>, disk: &Disk, k: BKey) {
    for _ in 0..3 {
        match s.locate(k) {
            Locate::Ram | Locate::Absent => return,
            Locate::Read(r) => match s.load(k, &r, disk.read(&r)).unwrap() {
                Loaded::Found | Loaded::Absent => return,
                Loaded::Stale => {}
            },
        }
    }
    panic!("unit {k:?} never settled");
}

/// The key records of a file, by key.
fn records(file: &[u8]) -> BTreeMap<BKey, Vec<u8>> {
    let mut out = BTreeMap::new();
    for p in span_records(file) {
        let p = p.unwrap();
        if p.first() == Some(&REC_KEY) || p.first() == Some(&REC_TOMB) {
            let k = get_bkey(&mut Dec::new(&p[1..])).unwrap();
            out.insert(k, p.to_vec());
        }
    }
    out
}

#[test]
fn a_clean_unit_leaves_ram_and_comes_back_unchanged() {
    fn run<const M: u8>() {
        let mut s = units::<M>();
        let mut disk = Disk::default();
        let k = bk(7);
        s.edit(k, |u| u.n = 5);
        let marks_before = s.marks().ram;
        snapshot(&mut s, &mut disk, 10, false);
        s.evict(64);
        assert!(!s.map.contains_key(&k.1), "evicted (mode {M})");
        assert_eq!(s.cache_bytes(), 0);
        assert_eq!(s.marks().ram, marks_before, "the engine's sets still count it");
        assert!(matches!(s.locate(k), Locate::Read(_)));
        ready(&mut s, &disk, k);
        assert_eq!(s.get(&k).map(|u| u.n), Some(5));
        assert_eq!(s.marks().ram, marks_before);
        assert_eq!(s.snap.dirty.len(), 0, "a load is no change");
        assert_eq!(s.cache_violations(), 0);
    }
    run::<1>();
    run::<2>();
}

#[test]
fn a_dirty_or_unwritten_unit_stays_in_ram() {
    fn run<const M: u8>() {
        let mut s = units::<M>();
        let mut disk = Disk::default();
        let (a, b) = (bk(1), bk(2));
        s.edit(a, |u| u.n = 1);
        s.evict(64);
        assert!(s.map.contains_key(&a.1), "never written to a file");
        snapshot(&mut s, &mut disk, 10, false);
        s.edit(a, |u| u.n = 2);
        s.edit(b, |u| u.n = 3);
        s.evict(64);
        assert!(s.map.contains_key(&a.1) && s.map.contains_key(&b.1), "dirty");
        // Written but its file not complete: stays.
        s.snapshot_start(LogIndex(20));
        s.file_writing(SnapFileId { index: LogIndex(20), base: false }, false);
        while s.snapshot_take_keyed().is_some() {}
        s.evict(64);
        assert!(s.map.contains_key(&a.1), "its file is not complete");
        // Aborted: dirty again, so still in RAM.
        s.snapshot_abort();
        s.evict(64);
        assert!(s.map.contains_key(&a.1) && s.map.contains_key(&b.1));
    }
    run::<1>();
    run::<2>();
}

#[test]
fn a_unit_changed_while_its_snapshot_runs_is_not_evicted_against_it() {
    fn run<const M: u8>() {
        let mut s = units::<M>();
        let mut disk = Disk::default();
        let k = bk(3);
        s.edit(k, |u| u.n = 1);
        snapshot(&mut s, &mut disk, 10, false);
        s.edit(k, |u| u.n = 2);
        s.snapshot_start(LogIndex(20));
        s.file_writing(SnapFileId { index: LogIndex(20), base: false }, false);
        s.edit(k, |u| u.n = 3); // copied on write: the file gets 2
        let mut f = Vec::new();
        while let Some((key, p)) = s.snapshot_take_keyed() {
            s.file_note(key, f.len() as u64);
            put_record(&mut f, &p);
        }
        s.file_note_end(f.len() as u64);
        disk.0.insert(SnapFileId { index: LogIndex(20), base: false }, f);
        s.snapshot_done(LogIndex(20));
        s.evict(64);
        assert_eq!(s.get(&k).map(|u| u.n), Some(3), "dirty since: kept");
    }
    run::<1>();
    run::<2>();
}

#[test]
fn a_step_on_a_unit_out_of_ram_is_counted_never_made_blank() {
    let mut s = units::<1>();
    let mut disk = Disk::default();
    let k = bk(4);
    s.edit(k, |u| u.n = 9);
    snapshot(&mut s, &mut disk, 10, false);
    s.evict(64);
    s.edit(k, |u| u.n += 1);
    assert_eq!(s.cache_violations(), 1);
}

#[test]
fn index_only_keeps_nothing_for_a_unit_of_the_base() {
    let mut s = units::<2>();
    let mut disk = Disk::default();
    for id in 0..100 {
        s.edit(bk(id), |u| u.n = id as u32 + 1);
    }
    // The first snapshot of a map holds every key: it is the base.
    snapshot(&mut s, &mut disk, 10, false);
    s.evict(1_000);
    assert_eq!(s.map.len(), 0);
    assert_eq!(s.cache.out.len(), 0, "no entry per key");
    // A changed one, written to a delta, has one.
    ready(&mut s, &disk, bk(5));
    s.edit(bk(5), |u| u.n = 500);
    snapshot(&mut s, &mut disk, 20, false);
    s.evict(1_000);
    assert_eq!(s.cache.out.len(), 1);
    // A removed one too (its tombstone is newer than the base).
    ready(&mut s, &disk, bk(6));
    s.remove(bk(6));
    snapshot(&mut s, &mut disk, 30, false);
    assert_eq!(s.locate(bk(6)), Locate::Absent, "no read for a removed key");
    for id in 0..100 {
        ready(&mut s, &disk, bk(id));
        let want = match id {
            5 => Some(500),
            6 => None,
            _ => Some(id as u32 + 1),
        };
        assert_eq!(s.get(&bk(id)).map(|u| u.n), want, "key {id}");
    }
    // A key that never existed costs a read only on a filter false positive.
    let absent = (1_000..1_200).filter(|id| matches!(s.locate(bk(*id)), Locate::Read(_))).count();
    assert!(absent < 20, "{absent} of 200 absent keys needed a read");
}

#[test]
fn a_whole_snapshot_of_a_cache_equals_the_one_with_every_unit_in_ram() {
    fn run<const M: u8>() {
        let mut off = units::<0>();
        let mut s = units::<M>();
        let (mut disk_off, mut disk) = (Disk::default(), Disk::default());
        for id in 0..300 {
            off.edit(bk(id), |u| u.n = id as u32);
            s.edit(bk(id), |u| u.n = id as u32);
        }
        snapshot(&mut off, &mut disk_off, 10, false);
        snapshot(&mut s, &mut disk, 10, false);
        s.evict(10_000);
        for id in (0..300).step_by(7) {
            off.edit(bk(id), |u| u.n += 1000);
            ready(&mut s, &disk, bk(id));
            s.edit(bk(id), |u| u.n += 1000);
        }
        snapshot(&mut off, &mut disk_off, 20, false);
        snapshot(&mut s, &mut disk, 20, false);
        s.evict(10_000);
        for id in (0..300).step_by(11) {
            off.remove(bk(id));
            ready(&mut s, &disk, bk(id));
            s.remove(bk(id));
        }
        snapshot(&mut off, &mut disk_off, 30, true);
        snapshot(&mut s, &mut disk, 30, true);
        let a = records(&disk_off.0[&SnapFileId { index: LogIndex(30), base: false }]);
        let b = records(&disk.0[&SnapFileId { index: LogIndex(30), base: false }]);
        let a: BTreeMap<_, _> = a.into_iter().filter(|(_, p)| p[0] == REC_KEY).collect();
        let b: BTreeMap<_, _> = b.into_iter().filter(|(_, p)| p[0] == REC_KEY).collect();
        assert_eq!(a, b, "mode {M}");
        assert_eq!(s.cache_violations(), 0);
    }
    run::<1>();
    run::<2>();
}

/// The differential test: a random sequence of changes and snapshots,
/// with every clean unit evicted after each step, reads back exactly what
/// the map that keeps everything in RAM holds.
#[test]
fn random_changes_with_eviction_match_the_map_without_it() {
    fn run<const M: u8>(seed: u64) {
        let mut rng = seed;
        let mut next = move || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        let mut off = units::<0>();
        let mut s = units::<M>();
        let (mut disk_off, mut disk) = (Disk::default(), Disk::default());
        let mut index = 0;
        for step in 0..2_000 {
            let k = bk(next() % 64);
            ready(&mut s, &disk, k);
            match next() % 10 {
                0 => {
                    off.remove(k);
                    s.remove(k);
                }
                1..=6 => {
                    let n = (next() % 1000) as u32;
                    off.edit(k, |u| u.n = n);
                    s.edit(k, |u| u.n = n);
                }
                _ => {
                    assert_eq!(off.get(&k).map(|u| u.n), s.get(&k).map(|u| u.n), "seed {seed} step {step}");
                }
            }
            if step % 50 == 49 {
                index += 10;
                let whole = step % 500 == 499;
                snapshot(&mut off, &mut disk_off, index, whole);
                snapshot(&mut s, &mut disk, index, whole);
            }
            s.evict_all_clean();
        }
        for id in 0..64 {
            ready(&mut s, &disk, bk(id));
            assert_eq!(off.get(&bk(id)).map(|u| u.n), s.get(&bk(id)).map(|u| u.n), "seed {seed} key {id}");
        }
        assert_eq!(off.marks().ram, s.marks().ram);
        assert_eq!(s.cache_violations(), 0);
    }
    for seed in 1..=20 {
        run::<1>(seed);
        run::<2>(seed);
    }
}

#[test]
fn the_clock_hand_passes_a_unit_used_since_its_last_turn() {
    fn run<const M: u8>(spared: u64) {
        let mut s = units::<M>();
        let mut disk = Disk::default();
        for id in 1..=4 {
            s.edit(bk(id), |u| u.n = id as u32);
        }
        snapshot(&mut s, &mut disk, 10, false);
        // One byte short: the hand's first lap clears every bit, then one goes.
        s.set_cache_budget(s.cache_bytes() - 1);
        s.evict(64);
        let left: Vec<u64> = (1..=4).filter(|id| s.map.contains_key(&bk(*id).1)).collect();
        assert_eq!(left.len(), 3, "mode {M}");
        // Every unit but `spared`'s pick is used again; room for two now.
        let idle = left[spared as usize];
        for id in left.iter().filter(|id| **id != idle) {
            assert_eq!(s.locate(bk(*id)), Locate::Ram);
        }
        s.set_cache_budget(s.cache_bytes() - 1);
        s.evict(64);
        assert!(!s.map.contains_key(&bk(idle).1), "mode {M}: the unit not used since goes first");
        assert_eq!(s.map.len(), 2);
    }
    for spared in 0..3 {
        run::<1>(spared);
        run::<2>(spared);
    }
}

#[test]
fn changed_units_past_the_budget_make_a_snapshot_due() {
    fn run<const M: u8>() {
        let mut s = units::<M>();
        let mut disk = Disk::default();
        s.set_cache_budget(0);
        s.edit(bk(1), |u| u.n = 1);
        assert!(!s.over_budget(), "mode {M}: no bound");
        s.set_cache_budget(1);
        s.evict(64);
        assert!(s.over_budget(), "mode {M}: a changed unit cannot leave");
        snapshot(&mut s, &mut disk, 10, false);
        s.evict(64);
        assert!(!s.over_budget(), "mode {M}: written, it left");
    }
    run::<1>();
    run::<2>();
}

#[test]
fn units_past_the_budget_once_changed_do_not_fit() {
    fn run<const M: u8>() {
        let mut s = units::<M>();
        let mut disk = Disk::default();
        s.edit(bk(1), |u| u.n = 1);
        s.edit(bk(2), |u| u.n = 1);
        let one = s.get(&bk(1)).map_or(0, |u| u.ram());
        s.set_cache_budget(3 * one);
        assert!(s.fits(one), "mode {M}: two changed and one more fit");
        assert!(!s.fits(one + 1), "mode {M}: past the budget");
        snapshot(&mut s, &mut disk, 10, false);
        assert!(s.fits(3 * one), "mode {M}: clean units may leave, so they do not count");
        s.set_cache_budget(0);
        assert!(s.fits(usize::MAX), "mode {M}: no bound");
    }
    run::<1>();
    run::<2>();
}

#[test]
fn a_strict_index_only_cache_counts_a_step_on_a_unit_left_in_the_base() {
    let mut s = units::<2>();
    let mut disk = Disk::default();
    s.set_strict(true);
    let (k, never) = (bk(4), bk(5));
    s.edit(k, |u| u.n = 9);
    // The first snapshot of a map holds every key: it is the base.
    snapshot(&mut s, &mut disk, 10, false);
    s.evict(64);
    assert!(!s.map.contains_key(&k.1));
    let _ = s.get(&never);
    assert_eq!(s.cache_violations(), 0, "a key never written is no violation");
    s.edit(k, |u| u.n += 1);
    assert_eq!(s.cache_violations(), 1, "the unit is in the base, not gone");
    // Read back, it is in RAM again: no more counts.
    let mut s = units::<2>();
    s.set_strict(true);
    s.edit(k, |u| u.n = 9);
    snapshot(&mut s, &mut disk, 20, false);
    s.evict(64);
    ready(&mut s, &disk, k);
    let _ = s.get(&k);
    assert_eq!(s.cache_violations(), 0);
}

#[test]
fn a_files_index_built_by_reading_it_finds_every_key_as_the_writers_does() {
    let mut s = units::<2>();
    let mut disk = Disk::default();
    for id in 0..2_000 {
        s.edit(bk(id), |u| u.n = (id % 50) as _);
    }
    snapshot(&mut s, &mut disk, 10, true);
    let file = &disk.0[&SnapFileId { index: LogIndex(10), base: false }];
    let (pages, filter) = crate::cache::index_file(&mut file.as_slice()).unwrap();
    assert!(pages.ram() > 0, "more than one page");
    for (k, rec) in records(file) {
        let (offset, len) = pages.span(k).unwrap_or_else(|| panic!("{k:?} has no span"));
        let span = &file[offset as usize..(offset + u64::from(len)) as usize];
        assert!(span_records(span).any(|p| p.unwrap() == rec.as_slice()), "{k:?} is not in its span");
        assert!(filter.maybe(k.1));
    }
    let missing = (5_000..6_000).filter(|id| filter.maybe(bk(*id).1)).count();
    assert!(missing < 100, "{missing} of 1000 absent keys pass the filter");
    let bytes = crate::cache::encode_sidecar(&pages, &filter);
    assert_eq!(crate::cache::decode_sidecar(&bytes).unwrap(), (pages, filter));
}

#[test]
fn a_pinned_unit_stays_in_ram_until_its_step_unpins_it() {
    fn run<const M: u8>() {
        let mut s = units::<M>();
        let mut disk = Disk::default();
        for id in 1..=3 {
            s.edit(bk(id), |u| u.n = id as u32);
        }
        snapshot(&mut s, &mut disk, 10, false);
        // Two steps wait on unit 1; one of them also on unit 2.
        let one = [bk(1)];
        let both = [bk(1), bk(2)];
        let (b1, b2) = (s.pin(&one), s.pin(&both));
        assert!(b1 > 0 && b2 > b1, "mode {M}: a unit in RAM holds its bytes");
        assert_eq!(s.pin_count(), 3);
        s.evict_all_clean();
        s.set_cache_budget(1);
        s.evict(64);
        assert!(s.map.contains_key(&bk(1).1) && s.map.contains_key(&bk(2).1), "mode {M}: pinned units stay");
        assert!(!s.map.contains_key(&bk(3).1), "mode {M}: the unpinned one left");
        s.unpin(&both, b2);
        s.evict_all_clean();
        assert!(s.map.contains_key(&bk(1).1) && !s.map.contains_key(&bk(2).1), "mode {M}: unit 1 is still pinned once");
        s.unpin(&one, b1);
        assert_eq!(s.pin_count(), 0);
        s.evict(64);
        assert!(!s.map.contains_key(&bk(1).1), "mode {M}: no pin left");
        assert_eq!(s.cache_violations(), 0);
    }
    run::<1>();
    run::<2>();
}

#[test]
fn a_step_that_would_pin_past_the_budget_does_not_fit() {
    fn run<const M: u8>() {
        let mut s = units::<M>();
        let mut disk = Disk::default();
        for id in 1..=2 {
            s.edit(bk(id), |u| u.n = id as u32);
        }
        snapshot(&mut s, &mut disk, 10, false);
        s.evict_all_clean();
        let one = [bk(1)];
        let need = s.need(&one);
        assert!(need > 0, "mode {M}: a unit out of RAM needs its record's bytes");
        s.set_cache_budget(0);
        assert!(s.pin_fits(usize::MAX), "mode {M}: no bound");
        s.set_cache_budget(need);
        assert!(s.pin_fits(need), "mode {M}");
        let held = s.pin(&one);
        assert_eq!(held, need);
        assert!(!s.pin_fits(1), "mode {M}: the budget is held by the waiting step");
        s.unpin(&one, held);
        assert!(s.pin_fits(need), "mode {M}: given back");
        s.unpin_all();
        assert_eq!(s.pin_count(), 0);
    }
    run::<1>();
    run::<2>();
}

/// The base the helper merges from `disk`'s files up to `index`: the
/// newest record of every key, tombstones dropped, in key order.
fn merged(disk: &Disk, index: u64) -> Vec<u8> {
    let mut newest = BTreeMap::new();
    for (_, f) in disk.0.range(..=SnapFileId { index: LogIndex(index), base: false }) {
        newest.extend(records(f));
    }
    let mut f = Vec::new();
    crate::snapshot::test_head(&mut f, HOME, LogIndex(0), LogIndex(index));
    let mut count = 0u64;
    for rec in newest.values().filter(|r| r.first() == Some(&REC_KEY)) {
        put_record(&mut f, rec);
        count += 1;
    }
    put_record(&mut f, &crate::snapshot::end_record(LogIndex(index), count));
    f
}

#[test]
fn a_merged_base_is_adopted_once_no_snapshot_is_written_and_older_files_alias_to_it() {
    fn run<const M: u8>() {
        let mut s = units::<M>();
        let mut disk = Disk::default();
        for id in 1..=4 {
            s.edit(bk(id), |u| u.n = id as u32);
        }
        snapshot(&mut s, &mut disk, 10, true);
        s.edit(bk(2), |u| u.n = 20);
        s.remove(bk(3));
        snapshot(&mut s, &mut disk, 20, false);
        assert_eq!(s.cache_floor(), Some(LogIndex(10)), "mode {M}: the whole file");
        let base = merged(&disk, 20);
        let file = SnapFileId { index: LogIndex(20), base: true };
        let (pages, filter) = crate::cache::index_file(&mut base.as_slice()).unwrap();
        disk.0.insert(file, base);
        // A snapshot being written: not now.
        s.snapshot_start(LogIndex(30));
        s.file_writing(SnapFileId { index: LogIndex(30), base: false }, false);
        assert!(!s.adopt_base(file, pages.clone(), filter.clone()), "mode {M}: a snapshot is being written");
        s.snapshot_abort();
        assert!(s.adopt_base(file, pages.clone(), filter.clone()), "mode {M}");
        assert_eq!((s.base_index(), s.cache_floor()), (Some(LogIndex(20)), Some(LogIndex(20))), "mode {M}: the floor moves up");
        assert!(s.adopt_base(SnapFileId { index: LogIndex(10), base: true }, pages, filter), "mode {M}: an older base changes nothing");
        assert_eq!(s.base_index(), Some(LogIndex(20)));
        // The older files go: every unit reads from the base.
        disk.0.retain(|f, _| f.base);
        s.evict_all_clean();
        for (id, n) in [(1, Some(1)), (2, Some(20)), (3, None), (4, Some(4))] {
            ready(&mut s, &disk, bk(id));
            assert_eq!(s.get(&bk(id)).map(|u| u.n), n, "mode {M} key {id}");
        }
        assert_eq!(s.cache_violations(), 0);
    }
    run::<1>();
    run::<2>();
}

/// The files a leadership wrote, and the bases it adopted, kept their page
/// index and key filter in RAM after a newer base took their place.
#[test]
fn the_tables_of_a_file_go_once_a_newer_base_took_its_place() {
    fn run<const M: u8>() {
        let mut s = units::<M>();
        let mut disk = Disk::default();
        for id in 1..=2_000 {
            s.edit(bk(id), |u| u.n = id as u32);
        }
        snapshot(&mut s, &mut disk, 10, true);
        s.evict_all_clean();
        let mut after_first = 0;
        for round in 1..=100u64 {
            let index = 10 + 10 * round;
            ready(&mut s, &disk, bk(round));
            s.edit(bk(round), |u| u.n = 7);
            // A snapshot given up, then a delta the helper merges, or a
            // whole one.
            s.snapshot_start(LogIndex(index - 1));
            s.file_writing(SnapFileId { index: LogIndex(index - 1), base: false }, true);
            s.file_note(bk(round), 0);
            s.snapshot_abort();
            let whole = round % 10 == 0;
            snapshot(&mut s, &mut disk, index, whole);
            if !whole {
                let base = merged(&disk, index);
                let file = SnapFileId { index: LogIndex(index), base: true };
                let (pages, filter) = crate::cache::index_file(&mut base.as_slice()).unwrap();
                disk.0.insert(file, base);
                assert!(s.adopt_base(file, pages, filter));
            }
            disk.0.retain(|f, _| f.index >= LogIndex(index));
            s.evict_all_clean();
            assert_eq!(s.cache_floor(), Some(LogIndex(index)), "mode {M}");
            if round == 1 {
                after_first = s.cache_ram();
            }
        }
        assert!(s.cache_ram() <= after_first * 2, "mode {M}: {} bytes after one base, {} after 100", after_first, s.cache_ram());
        for id in 1..=2_000 {
            ready(&mut s, &disk, bk(id));
            assert_eq!(s.get(&bk(id)).map(|u| u.n), Some(if id <= 100 { 7 } else { id as u32 }), "mode {M} key {id}");
        }
        assert_eq!(s.cache_violations(), 0);
    }
    run::<1>();
    run::<2>();
}

/// `make_room_keep`: clean units leave until within the budget, however
/// many were used lately; with only changed or pinned units left it says
/// no, remembers the lap that found none, and forgets it once a pin goes
/// or a file completes.
#[test]
fn make_room_drops_recent_clean_units_and_remembers_a_dry_lap() {
    fn run<const M: u8>() {
        let mut s = units::<M>();
        let mut disk = Disk::default();
        for id in 1..=300 {
            s.edit(bk(id), |u| u.n = id as u32);
        }
        snapshot(&mut s, &mut disk, 10, false);
        // Clean, each with its CLOCK bit set: more than one bounded pass.
        s.set_cache_budget(s.cache_bytes() - 1);
        assert!(s.make_room_keep(|_| false), "mode {M}: clean units are left");
        assert!(!s.over_budget());
        assert_eq!(s.map.len(), 299, "mode {M}: one left");
        // Only a pinned unit and changed ones are left past the budget.
        s.evict_all_clean();
        let pinned = [bk(1)];
        ready(&mut s, &disk, pinned[0]);
        let bytes = s.pin(&pinned);
        s.edit(bk(500), |u| u.n = 500);
        s.set_cache_budget(1);
        assert!(!s.make_room_keep(|_| false), "mode {M}: nothing to drop");
        assert!(s.cache.dry, "mode {M}: the dry lap is remembered");
        assert!(!s.make_room_keep(|_| false));
        s.unpin(&pinned, bytes);
        assert!(!s.cache.dry, "mode {M}: the pin went");
        assert!(!s.make_room_keep(|_| false), "mode {M}: the changed unit stays");
        assert!(s.map.contains_key(&bk(500).1) && !s.map.contains_key(&bk(1).1), "mode {M}: the unpinned unit left");
        snapshot(&mut s, &mut disk, 20, false);
        assert!(!s.cache.dry, "mode {M}: the file completed");
        // A unit kept (being moved): the lap is not remembered.
        ready(&mut s, &disk, bk(2));
        s.set_cache_budget(1);
        assert!(!s.make_room_keep(|k| k == bk(2)), "mode {M}: the kept unit stays");
        assert!(!s.cache.dry, "mode {M}: a move may end");
        assert!(s.make_room_keep(|_| false), "mode {M}: the move ended, it leaves");
        // Off: always room.
        let mut off = units::<0>();
        off.edit(bk(1), |u| u.n = 1);
        assert!(off.make_room_keep(|_| false));
    }
    run::<1>();
    run::<2>();
}

/// The file code of the tiny units: only `unit_cold_files` is used (the
/// helper's `FromEngine::DrainKeys` scan); the rest is never called.
struct TinyFiles<const M: u8>;

impl<const M: u8> plinth_core::engine::EngineFiles for TinyFiles<M> {
    type Old<'a> = ();
    type Input<'a> = ();
    type Need = ();
    type Built = ();
    fn old_block(_: FileId, _: u64, _: &[u8]) {}
    fn input<'a>(_: GroupId, _: Option<()>, _: &'a [Vec<u8>], _: &'a [LogIndex], _: plinth_core::control::BlockLimits) {}
    fn need_range(_: &()) -> (&str, u64, u64) {
        ("", 0, 0)
    }
    fn build(_: &(), _: &BTreeMap<(), Vec<u8>>, _: &mut Vec<u8>) -> Result<(), String> {
        Err("no blocks".into())
    }
    fn built(_: ()) -> Result<plinth_core::engine::BlockDone, Vec<()>> {
        Err(Vec::new())
    }
    fn run_record(_: &plinth_core::cmd::RunRef, _: &[u8]) -> Result<Option<()>, String> {
        Ok(None)
    }
    fn carry_run(_: &[u8], _: Option<&[u8]>, _: &mut Vec<u8>) -> Result<plinth_core::cmd::CarriedRun, String> {
        Err("no blocks".into())
    }
    fn carried_record(_: &plinth_core::cmd::RunRef) -> Option<((), ())> {
        None
    }
    fn finish_file(_: &mut Vec<u8>) -> (u64, u32) {
        (0, 0)
    }
    fn check_file(_: &[u8]) -> Result<(), String> {
        Ok(())
    }
    fn export_files(_: plinth_core::MoveUnit, _: &[u8]) -> Result<Vec<plinth_core::engine::UnitFiles>, String> {
        Ok(Vec::new())
    }
    fn verify_side(_: &mut dyn std::io::Read) -> std::io::Result<(LogIndex, plinth_core::LogTime)> {
        Err(std::io::ErrorKind::Unsupported.into())
    }
    fn unit_cold_files(home: GroupId, unit: &[u8], f: &mut dyn FnMut(FileId)) -> Result<(), String> {
        let u = <TinyOf<M> as Unit>::decode(&mut Dec::new(unit)).map_err(|e| format!("{e:?}"))?;
        u.cold_refs(home, |file, _| f(file));
        Ok(())
    }
}

/// What the helper answers to `FromEngine::DrainKeys` for `f`, from the
/// chain `files` (oldest first).
fn keys_referring<const M: u8>(files: &[&[u8]], f: FileId, after: Option<BKey>, max: usize) -> Vec<BKey> {
    let (first, rest) = files.split_first().unwrap();
    let mut base: &[u8] = first;
    let mut rest: Vec<&[u8]> = rest.to_vec();
    let mut deltas: Vec<&mut dyn std::io::Read> = rest.iter_mut().map(|r| r as &mut dyn std::io::Read).collect();
    let keys = crate::snapfile::keys_referring::<TinyFiles<M>>(HOME, &mut base, &mut deltas, (&[f], after.map(|k| k.1), max)).unwrap();
    keys.into_iter().map(bkey).collect()
}

/// Owner Q14: a unit that leaves RAM drops its cold-file links, so
/// `draining_keys` no longer names it; the file counts it out of RAM
/// instead (`draining_out`). The helper's scan of the newest base and the
/// deltas after it finds it (newest record per key: a key removed in a
/// delta is not named, a key only in a delta is), reading it back links it
/// again, and its reindex empties the file, which dies.
#[test]
fn a_draining_files_keys_out_of_ram_are_found_and_the_file_dies() {
    fn run<const M: u8>() {
        let mut s = units::<M>();
        let mut disk = Disk::default();
        let file = |gen, crc| FileId { group: HOME, gen: LogIndex(gen), crc, len: 100 };
        let (f, g, h) = (file(7, 1), file(8, 2), file(9, 3));
        let refer = |s: &mut Units<TinyOf<M>>, k, to: Vec<(FileId, u64)>| s.edit_cold(k, |u| {
            u.n = 1;
            u.files = to;
        });
        refer(&mut s, bk(1), vec![(f, 10)]);
        refer(&mut s, bk(2), vec![(g, 60)]);
        refer(&mut s, bk(3), vec![(f, 5)]);
        snapshot(&mut s, &mut disk, 10, true);
        // A delta: key 3 removed, key 4 refers to `f` only here.
        s.remove(bk(3));
        refer(&mut s, bk(4), vec![(f, 5)]);
        snapshot(&mut s, &mut disk, 20, false);
        assert!(s.cold.is_draining(&f) && !s.cold.is_draining(&g), "mode {M}: 15 of 100 bytes live");
        assert_eq!(s.cold.draining_keys().collect::<Vec<_>>(), vec![bk(1), bk(4)]);
        s.evict_all_clean();
        assert!(s.out_of_ram(bk(1)) && s.out_of_ram(bk(4)), "mode {M}");
        assert_eq!(s.cold.live_of(&f), 15, "mode {M}: the bytes stay counted");
        assert_eq!(s.cold.draining_keys().count(), 0, "mode {M}: out of RAM, not linked");
        assert_eq!(s.cold.draining_out().collect::<Vec<_>>(), vec![f], "mode {M}: the file has keys out of RAM");
        assert_eq!(s.cold.out_of_ram(&f), 2);
        // The chain as the leader's files hold it (the test's files frame
        // only the key records).
        let file_of = |at: u64, since: u64| {
            let recs = records(&disk.0[&SnapFileId { index: LogIndex(at), base: false }]);
            let recs: Vec<&[u8]> = recs.values().map(Vec::as_slice).collect();
            crate::snapshot::test_file(HOME, LogIndex(since), LogIndex(at), &recs)
        };
        let chain = [file_of(10, 0), file_of(20, 10)];
        let files: Vec<&[u8]> = chain.iter().map(Vec::as_slice).collect();
        assert_eq!(keys_referring::<M>(&files, f, None, 1), vec![bk(1)], "mode {M}: at most `max`");
        assert_eq!(keys_referring::<M>(&files, f, Some(bk(1)), 1), vec![bk(4)], "mode {M}: on after the last key of a full answer");
        assert_eq!(keys_referring::<M>(&files, f, Some(bk(4)), 1), vec![], "mode {M}: the end");
        assert_eq!(keys_referring::<M>(&files[..1], f, None, 9), vec![bk(3), bk(1)], "mode {M}: the base alone (key order) names a removed key, not a new one");
        let found = keys_referring::<M>(&files, f, None, 9);
        assert_eq!(found, vec![bk(1), bk(4)], "mode {M}: the newest record of each key");
        for k in found {
            ready(&mut s, &disk, k);
        }
        assert_eq!(s.cold.draining_keys().collect::<Vec<_>>(), vec![bk(1), bk(4)], "mode {M}: back in the draining set");
        assert_eq!(s.cold.draining_out().count(), 0, "mode {M}");
        // Their reindex moves them into `h`: `f` dies.
        refer(&mut s, bk(1), vec![(h, 10)]);
        refer(&mut s, bk(4), vec![(h, 5)]);
        s.cold.settle(LogTime(1_000));
        assert_eq!(s.cold.live_of(&f), 0, "mode {M}");
        assert!(s.cold.dead_list().iter().any(|(_, d)| *d == f), "mode {M}: the file died");
    }
    run::<1>();
    run::<2>();
}

/// A key that is in the base and was removed after it, as a move away does.
fn removed_since_the_base<const M: u8>() -> (Units<TinyOf<M>>, Disk, BKey) {
    let (mut s, mut disk, k) = (units::<M>(), Disk::default(), bk(1));
    s.edit(k, |u| u.n = 5);
    s.edit(bk(2), |u| u.n = 6);
    snapshot(&mut s, &mut disk, 10, true);
    s.evict(64);
    ready(&mut s, &disk, k);
    s.remove(k);
    (s, disk, k)
}

/// A key removed since the base stays removed while a whole snapshot is
/// written: its old record in the base is not read back, and not copied.
#[test]
fn a_removed_key_stays_removed_while_a_whole_snapshot_runs() {
    fn run<const M: u8>() {
        let (mut s, mut disk, k) = removed_since_the_base::<M>();
        s.mark_all_dirty();
        assert_eq!(s.locate(k), Locate::Absent, "mode {M}: before it begins");
        s.snapshot_start(LogIndex(20));
        s.file_writing(SnapFileId { index: LogIndex(20), base: false }, true);
        s.whole_begin();
        assert_eq!(s.locate(k), Locate::Absent, "mode {M}: while it runs");
        s.snapshot_abort();
        assert_eq!(s.locate(k), Locate::Absent, "mode {M}: after it failed");
        // The next one does not have it either, nor has the base it makes.
        snapshot(&mut s, &mut disk, 30, true);
        let file = records(&disk.0[&SnapFileId { index: LogIndex(30), base: false }]);
        assert_eq!(file.keys().copied().collect::<Vec<_>>(), vec![bk(2)], "mode {M}");
        s.evict(64);
        assert_eq!(s.locate(k), Locate::Absent, "mode {M}: in the new base");
        ready(&mut s, &disk, bk(2));
        assert_eq!(s.get(&bk(2)).map(|u| u.n), Some(6), "mode {M}");
        assert_eq!(s.cache_violations(), 0);
    }
    run::<1>();
    run::<2>();
}

/// The same for a snapshot that failed after it wrote the removed key's
/// place, and for a key made again after its removal.
#[test]
fn a_whole_snapshot_that_failed_late_forgets_no_removal() {
    fn run<const M: u8>() {
        let (mut s, mut disk, k) = removed_since_the_base::<M>();
        s.mark_all_dirty();
        s.snapshot_start(LogIndex(20));
        s.file_writing(SnapFileId { index: LogIndex(20), base: false }, true);
        s.whole_begin();
        loop {
            match s.whole_take().unwrap() {
                WholeStep::Record(key, _) => assert_ne!(key, k, "mode {M}"),
                WholeStep::Read => {
                    let r = s.whole_wants().unwrap();
                    s.whole_feed(&r, disk.read(&r)).unwrap();
                }
                WholeStep::Done => break,
            }
        }
        assert_eq!(s.locate(k), Locate::Absent, "mode {M}: written, not complete");
        s.snapshot_abort();
        assert_eq!(s.locate(k), Locate::Absent, "mode {M}: after it failed");
        s.edit(k, |u| u.n = 9);
        snapshot(&mut s, &mut disk, 30, true);
        s.evict(64);
        ready(&mut s, &disk, k);
        assert_eq!(s.get(&k).map(|u| u.n), Some(9), "mode {M}: the new one");
        assert_eq!(s.cache_violations(), 0);
    }
    run::<1>();
    run::<2>();
}

/// Adopting a merged base (`adopt_base`) or completing a whole snapshot
/// (`file_complete`) moves delta-evicted units into the new base and drops
/// them from `cache.out`, so `span_loaded` must be cleared or `vshard_out`
/// will report the vshard ready while those units are still out of RAM.
#[test]
fn adopting_a_new_base_clears_loaded_vshard_spans() {
    let k1 = bk(1);
    let v = k1.0;
    let k2 = (2..).map(bk).find(|k| k.0 == v).unwrap();

    // Part A: helper-merged base adopted via `adopt_base`.
    let mut s = units::<2>();
    let mut disk = Disk::default();
    s.edit(k1, |u| u.n = 1);
    snapshot(&mut s, &mut disk, 10, true);
    s.edit(k2, |u| u.n = 2);
    snapshot(&mut s, &mut disk, 20, false);
    s.evict_all_clean();
    let mut out = Vec::new();
    let span = s.vshard_out(v, &mut out).expect("base span");
    assert_eq!(out.len(), 1);
    s.load_span(v, &span, disk.read(&span)).unwrap();
    assert!(!s.map.contains_key(&k2.1));
    let base = merged(&disk, 20);
    let file = SnapFileId { index: LogIndex(20), base: true };
    let (pages, filter) = crate::cache::index_file(&mut base.as_slice()).unwrap();
    disk.0.insert(file, base);
    assert!(s.adopt_base(file, pages, filter));
    let mut out2 = Vec::new();
    let span2 = s.vshard_out(v, &mut out2);
    assert!(out2.is_empty());
    let span2 = span2.expect("adopt_base moved evicted delta units into the new base");
    s.load_span(v, &span2, disk.read(&span2)).unwrap();
    assert_eq!(s.keys_of_vshard(v), vec![k1, k2]);
    assert_eq!(s.get(&k2).map(|u| u.n), Some(2));
    assert_eq!(s.cache_violations(), 0);

    // Part B: whole snapshot completing via `file_complete`.
    let mut s2 = units::<2>();
    let mut disk2 = Disk::default();
    s2.edit(k1, |u| u.n = 1);
    snapshot(&mut s2, &mut disk2, 10, true);
    s2.edit(k2, |u| u.n = 2);
    snapshot(&mut s2, &mut disk2, 20, false);
    s2.evict_all_clean();
    let mut out = Vec::new();
    let span = s2.vshard_out(v, &mut out).expect("base span");
    assert_eq!(out.len(), 1);
    s2.load_span(v, &span, disk2.read(&span)).unwrap();
    assert!(!s2.map.contains_key(&k2.1));
    snapshot(&mut s2, &mut disk2, 30, true);
    let mut out2 = Vec::new();
    let span2 = s2.vshard_out(v, &mut out2);
    assert!(out2.is_empty());
    let span2 = span2.expect("whole snapshot moved evicted delta units into the new base");
    s2.load_span(v, &span2, disk2.read(&span2)).unwrap();
    assert_eq!(s2.keys_of_vshard(v), vec![k1, k2]);
    assert_eq!(s2.get(&k2).map(|u| u.n), Some(2));
    assert_eq!(s2.cache_violations(), 0);
}

/// A vshard's base span in `Evict::IndexOnly` mode must never return `None`
/// past 4 GiB, never exceed `IO_MAX` (1 GiB) or the per-turn chunk budget
/// (<= 8 MiB), must stream records split across chunk boundaries cleanly, and
/// must reset progress if the base is replaced mid-span.
#[test]
fn base_vshard_span_chunks_large_and_over_4gib_spans() {
    let k1 = bk(1);
    let v = k1.0;

    // Part A: synthetic base > 4 GiB must not silently return `None`.
    let mut pages_5g = crate::cache::Pages::default();
    pages_5g.note(k1, 0);
    pages_5g.end(5u64 << 30);
    let mut filter_5g = crate::cache::KeyFilter::default();
    filter_5g.insert(k1.1);
    let mut s_5g = units::<2>();
    assert!(s_5g.adopt_base(SnapFileId { index: LogIndex(10), base: true }, pages_5g, filter_5g));
    let mut out = Vec::new();
    let span_5g = s_5g.vshard_out(v, &mut out).expect("vshard span > 4 GiB must not return None");
    assert_eq!(span_5g.offset, 0);
    assert!(span_5g.len > 0 && span_5g.len <= (8 << 20), "chunk exceeds 8 MiB: {}", span_5g.len);

    // Part B: synthetic base in (1 GiB, 4 GiB] must be chunked well below IO_MAX.
    let mut pages_2g = crate::cache::Pages::default();
    pages_2g.note(k1, 0);
    pages_2g.end(2u64 << 30);
    let mut filter_2g = crate::cache::KeyFilter::default();
    filter_2g.insert(k1.1);
    let mut s_2g = units::<2>();
    assert!(s_2g.adopt_base(SnapFileId { index: LogIndex(10), base: true }, pages_2g, filter_2g));
    let mut out2 = Vec::new();
    let span_2g = s_2g.vshard_out(v, &mut out2).expect("vshard span 2 GiB");
    assert_eq!(span_2g.offset, 0);
    assert!(span_2g.len > 0 && span_2g.len <= (8 << 20), "chunk exceeds 8 MiB: {}", span_2g.len);

    // Part C: real > 8 MiB base span streams across multiple bounded chunks
    // (including records split across chunk boundaries) and resets cleanly
    // when a new base is adopted mid-span.
    let mut s = units::<2>();
    let mut disk = Disk::default();
    let keys: Vec<BKey> = (1..).map(bk).filter(|k| k.0 == v).take(180).collect();
    let pad: Vec<(FileId, u64)> = (0..1_500u64)
        .map(|j| (FileId { group: GroupId(99), gen: LogIndex(j), crc: 0, len: 100 }, 1))
        .collect();
    for (i, &k) in keys.iter().enumerate() {
        s.edit(k, |u| {
            u.n = i as u32 + 1;
            u.files = pad.clone();
        });
    }
    snapshot(&mut s, &mut disk, 10, true);
    s.evict_all_clean();
    assert!(s.keys_of_vshard(v).is_empty());

    let mut chunks = 0usize;
    let mut prev_end = None;
    while let Some(span) = s.vshard_out(v, &mut Vec::new()) {
        assert!(span.len > 0 && span.len <= (8 << 20), "chunk {} too large: {}", chunks, span.len);
        if let Some(pe) = prev_end {
            assert_eq!(span.offset, pe, "chunks must be contiguous");
        }
        prev_end = Some(span.offset + u64::from(span.len));
        s.load_span(v, &span, disk.read(&span)).unwrap();
        chunks += 1;
        assert!(chunks < 32, "too many chunks");
    }
    assert!(chunks >= 2, "expected > 8 MiB span to load in multiple chunks, got {chunks}");
    let mut want = keys.clone();
    want.sort_unstable();
    assert_eq!(s.keys_of_vshard(v), want);
    for (i, &k) in keys.iter().enumerate() {
        assert_eq!(s.get(&k).map(|u| u.n), Some(i as u32 + 1));
    }
    assert_eq!(s.cache_violations(), 0);

    // Mid-span base replacement: start streaming, replace base via adopt_base,
    // and ensure progress resets so all units (including a new key) load.
    s.evict_all_clean();
    let first = s.vshard_out(v, &mut Vec::new()).expect("first chunk");
    s.load_span(v, &first, disk.read(&first)).unwrap();
    assert!(s.vshard_out(v, &mut Vec::new()).is_some(), "mid-span: more chunks remain");
    let k_extra = (1..).map(bk).find(|k| k.0 == v && !keys.contains(k)).unwrap();
    s.edit(k_extra, |u| u.n = 999);
    snapshot(&mut s, &mut disk, 20, false);
    s.evict_all_clean();
    let base = merged(&disk, 20);
    let file = SnapFileId { index: LogIndex(20), base: true };
    let (pages, filter) = crate::cache::index_file(&mut base.as_slice()).unwrap();
    disk.0.insert(file, base);
    assert!(s.adopt_base(file, pages, filter));
    while let Some(span) = s.vshard_out(v, &mut Vec::new()) {
        assert!(span.len <= (8 << 20));
        s.load_span(v, &span, disk.read(&span)).unwrap();
    }
    assert_eq!(s.get(&k_extra).map(|u| u.n), Some(999));
    assert_eq!(s.keys_of_vshard(v).len(), keys.len() + 1);
    assert_eq!(s.cache_violations(), 0);
}

/// `Evict::IndexOnly` newest-first base restore must not dirty-mark every base
/// key in `snap.dirty`, must not insert base keys into `cache.out` (nor leak
/// `cache.out` capacity), and must still record evicted base keys in
/// `left_in_base` when strict mode is enabled.
#[test]
fn index_only_newest_first_base_restore_bounds_dirty_and_out_capacity() {
    use plinth_core::config::Tune;
    use plinth_core::DcId;
    use crate::tiny::{TinyCmd, TinyEngine};
    use crate::{Effects, State};

    const N: u64 = 500;
    let mut src = State::<TinyEngine<2>>::new(HOME, DcId(1), &Tune::default());
    let mut fx = Effects::default();
    src.apply(LogIndex(10), 1, LogTime(100), &[TinyCmd::Other], &mut fx);
    for id in 1..=N {
        src.sh.units.edit(bk(id), |u| u.n = id as u32);
    }
    src.snapshot_begin().unwrap();
    let mut base = Vec::new();
    while let Some(chunk) = src.snapshot_next(1 << 20) {
        base.extend_from_slice(&chunk);
    }
    src.snapshot_done(LogIndex(10));

    // A small delta (1 updated, 1 new, 1 removed) on top of the base.
    src.apply(LogIndex(20), 1, LogTime(200), &[TinyCmd::Other], &mut fx);
    src.sh.units.edit(bk(1), |u| u.n = 9_999);
    src.sh.units.edit(bk(N + 1), |u| u.n = 7_777);
    src.sh.units.remove(bk(2));
    src.snapshot_begin().unwrap();
    let mut delta = Vec::new();
    while let Some(chunk) = src.snapshot_next(1 << 20) {
        delta.extend_from_slice(&chunk);
    }
    src.snapshot_done(LogIndex(20));

    // Part A: base-only restore under a tight budget + strict mode.
    let base_id = SnapFileId { index: LogIndex(10), base: true };
    let mut r = State::<TinyEngine<2>>::new(HOME, DcId(1), &Tune::default());
    r.sh.units.set_cache_budget(1);
    r.sh.units.set_strict(true);
    r.restore_open(base_id);
    let mut peak_dirty = 0usize;
    let mut peak_out_len = 0usize;
    for chunk in base.chunks(256) {
        r.restore_chunk(chunk).unwrap();
        peak_dirty = peak_dirty.max(r.sh.units.snap.dirty.len());
        peak_out_len = peak_out_len.max(r.sh.units.cache.out.len());
    }
    assert_eq!(peak_dirty, 0, "base restore must not dirty-mark keys in snap.dirty");
    assert_eq!(peak_out_len, 0, "IndexOnly base restore must not insert base keys into cache.out");
    assert_eq!(r.sh.units.cache.out.capacity(), 0, "IndexOnly base restore must not allocate cache.out");
    r.restore_finish(LogIndex(10)).unwrap();
    assert_eq!(r.sh.units.cache.out.capacity(), 0, "cache.out capacity must stay 0 after base restore");

    // Strict mode must catch a direct touch of a base-evicted key without loading it.
    assert!(!r.sh.units.map.contains_key(&bk(50).1));
    let _ = r.sh.units.get(&bk(50));
    assert_eq!(r.sh.units.cache_violations(), 1, "strict mode must track keys evicted during base restore");

    let mut disk = Disk::default();
    disk.0.insert(base_id, base.clone());
    for id in [1, 50, N] {
        ready(&mut r.sh.units, &disk, bk(id));
        assert_eq!(r.sh.units.get(&bk(id)).map(|u| u.n), Some(id as u32));
    }

    // Part B: delta + base newest-first restore keeps only delta keys in `out`
    // and never inserts the N base keys into `snap.dirty` or `cache.out`.
    let delta_id = SnapFileId { index: LogIndex(20), base: false };
    let mut r2 = State::<TinyEngine<2>>::new(HOME, DcId(1), &Tune::default());
    r2.sh.units.set_cache_budget(1);
    r2.restore_open(delta_id);
    r2.restore_chunk(&delta).unwrap();
    r2.restore_open(base_id);
    let mut peak_dirty2 = 0usize;
    let mut peak_out2 = 0usize;
    for chunk in base.chunks(256) {
        r2.restore_chunk(chunk).unwrap();
        peak_dirty2 = peak_dirty2.max(r2.sh.units.snap.dirty.len());
        peak_out2 = peak_out2.max(r2.sh.units.cache.out.len());
    }
    r2.restore_finish(LogIndex(20)).unwrap();
    assert_eq!(peak_dirty2, 0, "newest-first restore must not dirty-mark snap.dirty");
    assert!(peak_out2 <= 3, "cache.out must hold only delta keys, saw {peak_out2}");
    disk.0.insert(delta_id, delta);
    ready(&mut r2.sh.units, &disk, bk(1));
    assert_eq!(r2.sh.units.get(&bk(1)).map(|u| u.n), Some(9_999));
    assert_eq!(r2.sh.units.locate(bk(2)), Locate::Absent);
    ready(&mut r2.sh.units, &disk, bk(N + 1));
    assert_eq!(r2.sh.units.get(&bk(N + 1)).map(|u| u.n), Some(7_777));
    ready(&mut r2.sh.units, &disk, bk(N));
    assert_eq!(r2.sh.units.get(&bk(N)).map(|u| u.n), Some(N as u32));
    assert_eq!(r2.sh.units.cache_violations(), 0);
}

/// Adopting a merged base in `Evict::IndexOnly` mode drops covered `cache.out`
/// entries and must release the hash table's unused capacity.
#[test]
fn index_only_adopt_base_shrinks_out_capacity() {
    let mut s = units::<2>();
    let mut disk = Disk::default();
    s.edit(bk(1), |u| u.n = 1);
    snapshot(&mut s, &mut disk, 10, true);
    for id in 2..=501 {
        s.edit(bk(id), |u| u.n = id as u32);
    }
    snapshot(&mut s, &mut disk, 20, false);
    s.evict_all_clean();
    assert_eq!(s.cache.out.len(), 500);
    let cap_before = s.cache.out.capacity();
    assert!(cap_before >= 500);

    let base = merged(&disk, 20);
    let file = SnapFileId { index: LogIndex(20), base: true };
    let (pages, filter) = crate::cache::index_file(&mut base.as_slice()).unwrap();
    disk.0.insert(file, base);
    assert!(s.adopt_base(file, pages, filter));
    assert_eq!(s.cache.out.len(), 0);
    assert_eq!(s.cache.out.capacity(), 0, "Cache::adopt must shrink empty cache.out (was {cap_before})");
}

/// A whole snapshot merge must fail (not silently finish and drop every
/// remaining base key) when the base reaches `w.end` with partial or
/// length-corrupted record bytes still buffered in `w.stream`.
#[test]
fn whole_snapshot_fails_when_base_ends_mid_record() {
    use plinth_core::config::Tune;
    use plinth_core::DcId;
    use crate::tiny::{TinyCmd, TinyEngine};
    use crate::{Effects, State};

    fn run<const M: u8>() {
        let mut s = State::<TinyEngine<M>>::new(HOME, DcId(1), &Tune::default());
        s.sh.units.set_cache_budget(1);
        let mut fx = Effects::default();
        s.apply(LogIndex(10), 1, LogTime(100), &[TinyCmd::Other], &mut fx);
        for id in 1..=10 {
            s.sh.units.edit(bk(id), |u| u.n = id as u32);
        }
        s.snapshot_begin().unwrap();
        let mut base = Vec::new();
        while let Some(chunk) = s.snapshot_next(1 << 20) {
            base.extend_from_slice(&chunk);
        }
        s.snapshot_done(LogIndex(10));
        s.sh.units.evict_all_clean();
        assert!(s.sh.units.map.is_empty(), "mode {M}");

        // Locate the 3rd key record inside the base snapshot.
        let mut off = 0usize;
        let mut seen_keys = 0usize;
        let mut third_key_off = None;
        while off + 8 < base.len() {
            let len = u32::from_le_bytes([base[off], base[off + 1], base[off + 2], base[off + 3]]) as usize;
            if base[off + 8] == REC_KEY {
                seen_keys += 1;
                if seen_keys == 3 {
                    third_key_off = Some(off);
                    break;
                }
            }
            off += 8 + len;
        }
        let third_key_off = third_key_off.expect("third key record in base");

        // Part A: bitflip in record #3's length header raises its decoded
        // length past `w.end` (while staying <= RECORD_MAX).
        let mut bad_base = base.clone();
        bad_base[third_key_off..third_key_off + 4].copy_from_slice(&1_000_000u32.to_le_bytes());
        let mut disk = Disk::default();
        disk.0.insert(SnapFileId { index: LogIndex(10), base: false }, bad_base);

        s.apply(LogIndex(20), 1, LogTime(200), &[TinyCmd::Other], &mut fx);
        s.snapshot_whole();
        s.snapshot_begin().unwrap();
        let mut failed = false;
        for _ in 0..100 {
            match s.snapshot_next(1 << 20) {
                Some(chunk) if chunk.is_empty() => {
                    if s.snapshot_failed().is_some() {
                        failed = true;
                        break;
                    }
                    let r = s.snapshot_read().expect("empty chunk must either fail or wait for a read");
                    s.snapshot_feed(&r, disk.read(&r)).unwrap();
                }
                Some(_) => {}
                None => panic!("mode {M}: whole snapshot silently succeeded despite corrupted base record length"),
            }
        }
        assert!(failed, "mode {M}: expected whole snapshot to fail when base ends mid-record");
        assert!(s.snapshot_read().is_none(), "mode {M}: failed snapshot must not wait on a read");
        assert_eq!(s.snapshot_next(1 << 20), Some(Vec::new()), "mode {M}: failed snapshot must not finish");

        // Part B: base `keys_end` offset cutting inside a record header (< 8 bytes left).
        let (mut pages, filter) = crate::cache::index_file(&mut base.as_slice()).unwrap();
        pages.end((third_key_off + 3) as u64);
        let file = SnapFileId { index: LogIndex(10), base: true };
        let mut u = units::<M>();
        assert!(u.adopt_base(file, pages, filter));
        u.mark_all_dirty();
        u.snapshot_start(LogIndex(20));
        u.file_writing(SnapFileId { index: LogIndex(20), base: false }, true);
        u.whole_begin();
        let err = loop {
            match u.whole_take() {
                Ok(WholeStep::Record(_, _)) => {}
                Ok(WholeStep::Read) => {
                    let r = u.whole_wants().unwrap();
                    let slice = &base[r.offset as usize..(r.offset + u64::from(r.len)) as usize];
                    u.whole_feed(&r, slice).unwrap();
                }
                Ok(WholeStep::Done) => panic!("mode {M}: whole_take silently finished on truncated base header"),
                Err(e) => break e,
            }
        };
        assert!(matches!(err, DecodeError::Invalid(_)), "mode {M}: unexpected error {err:?}");
    }
    run::<1>();
    run::<2>();
}

/// Errors in `State::snapshot_feed` (empty base read, corrupt delta unit span,
/// or missing unit in delta span) must clear `w.want` and mark the snapshot
/// failed so the writer aborts instead of re-issuing the same read forever.
#[test]
fn snapshot_feed_error_clears_pending_read_and_fails_snapshot() {
    use plinth_core::config::Tune;
    use plinth_core::DcId;
    use crate::tiny::{TinyCmd, TinyEngine};
    use crate::{Effects, State};

    fn setup<const M: u8>() -> (State<TinyEngine<M>>, Disk, SnapFileId, SnapFileId) {
        let mut s = State::<TinyEngine<M>>::new(HOME, DcId(1), &Tune::default());
        s.sh.units.set_cache_budget(1);
        let mut fx = Effects::default();
        let mut disk = Disk::default();

        s.apply(LogIndex(10), 1, LogTime(100), &[TinyCmd::Other], &mut fx);
        for id in 1..=5 {
            s.sh.units.edit(bk(id), |u| u.n = id as u32);
        }
        s.snapshot_begin().unwrap();
        let mut base = Vec::new();
        while let Some(chunk) = s.snapshot_next(1 << 20) {
            base.extend_from_slice(&chunk);
        }
        s.snapshot_done(LogIndex(10));
        let base_id = SnapFileId { index: LogIndex(10), base: false };
        disk.0.insert(base_id, base);

        s.apply(LogIndex(20), 1, LogTime(200), &[TinyCmd::Other], &mut fx);
        s.sh.units.edit(bk(1), |u| u.n = 99);
        s.snapshot_begin().unwrap();
        let mut delta = Vec::new();
        while let Some(chunk) = s.snapshot_next(1 << 20) {
            delta.extend_from_slice(&chunk);
        }
        s.snapshot_done(LogIndex(20));
        let delta_id = SnapFileId { index: LogIndex(20), base: false };
        disk.0.insert(delta_id, delta);

        s.sh.units.evict_all_clean();
        assert!(s.sh.units.map.is_empty(), "mode {M}");
        assert_eq!(s.sh.units.cache_violations(), 0, "mode {M}");

        s.apply(LogIndex(30), 1, LogTime(300), &[TinyCmd::Other], &mut fx);
        s.snapshot_whole();
        s.snapshot_begin().unwrap();
        (s, disk, base_id, delta_id)
    }

    fn next_read<const M: u8>(s: &mut State<TinyEngine<M>>) -> SpanRead {
        for _ in 0..100 {
            let chunk = s.snapshot_next(1 << 20).expect("snapshot ended before requesting read");
            if chunk.is_empty() {
                return s.snapshot_read().expect("empty chunk without failure must wait on a read");
            }
        }
        panic!("mode {M}: snapshot never paused for a read");
    }

    fn assert_failed_cleanly<const M: u8>(s: &mut State<TinyEngine<M>>, case: &str) {
        assert!(s.snapshot_read().is_none(), "mode {M} ({case}): pending read must be cleared");
        assert!(s.snapshot_failed().is_some(), "mode {M} ({case}): snapshot must be marked failed");
        // Matches leader/units.rs: writer.resume calls snapshot_next, sees
        // empty chunk + snapshot_failed, and whole_reads checks snapshot_read.
        assert_eq!(s.snapshot_next(1 << 20), Some(Vec::new()), "mode {M} ({case}): snapshot_next must yield empty chunk");
        assert!(s.snapshot_failed().is_some(), "mode {M} ({case}): snapshot must remain failed");
        assert!(s.snapshot_read().is_none(), "mode {M} ({case}): snapshot_next must not re-arm snapshot_read");
        s.snapshot_abort();
        assert!(s.snapshot_failed().is_none(), "mode {M} ({case}): abort clears failure");
        assert!(s.snapshot_read().is_none(), "mode {M} ({case}): abort clears read");
    }

    fn run<const M: u8>() {
        // Case A: empty base read (base file shorter than its index).
        let (mut s, _disk, base_id, _delta_id) = setup::<M>();
        let r = next_read(&mut s);
        assert_eq!(r.file, base_id, "mode {M}: first whole-snapshot read is the base");
        assert!(s.snapshot_feed(&r, &[]).is_err(), "mode {M}: empty base read must error");
        assert_failed_cleanly(&mut s, "empty base");

        // Case B: corrupted delta unit span (bad CRC).
        let (mut s, disk, base_id, delta_id) = setup::<M>();
        let r_base = next_read(&mut s);
        assert_eq!(r_base.file, base_id, "mode {M}");
        s.snapshot_feed(&r_base, disk.read(&r_base)).unwrap();
        let r_unit = next_read(&mut s);
        assert_eq!(r_unit.file, delta_id, "mode {M}: evicted delta key must be read from delta file");
        let mut corrupt = disk.read(&r_unit).to_vec();
        *corrupt.last_mut().expect("non-empty delta span") ^= 0xff;
        assert!(s.snapshot_feed(&r_unit, &corrupt).is_err(), "mode {M}: corrupt delta span must error");
        assert_failed_cleanly(&mut s, "corrupt delta unit");

        // Case C: missing unit in delta span (empty span -> Ok(None) -> Err).
        let (mut s, disk, base_id, delta_id) = setup::<M>();
        let r_base = next_read(&mut s);
        assert_eq!(r_base.file, base_id, "mode {M}");
        s.snapshot_feed(&r_base, disk.read(&r_base)).unwrap();
        let r_unit = next_read(&mut s);
        assert_eq!(r_unit.file, delta_id, "mode {M}");
        assert!(s.snapshot_feed(&r_unit, &[]).is_err(), "mode {M}: missing delta unit must error");
        assert_failed_cleanly(&mut s, "missing delta unit");
    }
    run::<1>();
    run::<2>();
}

/// Retrying a whole snapshot (`snap_since == 0`) via `State::snapshot_begin`
/// after `State::snapshot_abort` without calling `State::snapshot_whole` again
/// must preserve every clean unit loaded into RAM via `put_loaded` (whether
/// loaded from the base, from a newer delta, during the aborted attempt, or
/// between abort and retry) under both `Evict::PerKey` and `Evict::IndexOnly`.
#[test]
fn whole_snapshot_retry_after_abort_preserves_loaded_clean_units() {
    use plinth_core::config::Tune;
    use plinth_core::DcId;
    use crate::snapshot::decode_key_record;
    use crate::tiny::{TinyCmd, TinyEngine};
    use crate::{Effects, State};

    fn drain_snapshot<const M: u8>(s: &mut State<TinyEngine<M>>, disk: &Disk) -> Vec<u8> {
        let mut out = Vec::new();
        for _ in 0..1_000 {
            match s.snapshot_next(1 << 20) {
                Some(chunk) if chunk.is_empty() => {
                    assert!(s.snapshot_failed().is_none(), "mode {M}: unexpected snapshot failure: {:?}", s.snapshot_failed());
                    let r = s.snapshot_read().expect("empty chunk must wait on a read");
                    s.snapshot_feed(&r, disk.read(&r)).unwrap();
                }
                Some(chunk) => out.extend_from_slice(&chunk),
                None => return out,
            }
        }
        panic!("mode {M}: snapshot never finished");
    }

    fn decoded_values<const M: u8>(file: &[u8]) -> BTreeMap<BKey, u32> {
        records(file)
            .into_iter()
            .filter(|(_, p)| p.first() == Some(&REC_KEY))
            .map(|(k, p)| {
                let (dk, u) = decode_key_record::<TinyOf<M>>(&mut Dec::new(&p[1..])).unwrap();
                assert_eq!(dk, k);
                (k, u.n)
            })
            .collect()
    }

    fn run<const M: u8>() {
        let mut s = State::<TinyEngine<M>>::new(HOME, DcId(1), &Tune::default());
        s.sh.units.set_cache_budget(1);
        s.sh.units.set_strict(true);
        let mut fx = Effects::default();
        let mut disk = Disk::default();

        let (k_base_only, k_updated, k_removed, k_untouched, k_delta_only, k_after_abort) =
            (bk(1), bk(2), bk(3), bk(4), bk(5), bk(6));

        // Base snapshot at index 10.
        s.apply(LogIndex(10), 1, LogTime(100), &[TinyCmd::Other], &mut fx);
        s.sh.units.edit(k_base_only, |u| u.n = 11);
        s.sh.units.edit(k_updated, |u| u.n = 21);
        s.sh.units.edit(k_removed, |u| u.n = 31);
        s.sh.units.edit(k_untouched, |u| u.n = 41);
        s.snapshot_begin().unwrap();
        let base = drain_snapshot(&mut s, &disk);
        disk.0.insert(SnapFileId { index: LogIndex(10), base: false }, base);
        s.snapshot_done(LogIndex(10));

        // Delta snapshot at index 20: updates k_updated and creates delta-only keys.
        s.apply(LogIndex(20), 1, LogTime(200), &[TinyCmd::Other], &mut fx);
        s.sh.units.edit(k_updated, |u| u.n = 22);
        s.sh.units.edit(k_delta_only, |u| u.n = 51);
        s.sh.units.edit(k_after_abort, |u| u.n = 61);
        s.snapshot_begin().unwrap();
        let delta = drain_snapshot(&mut s, &disk);
        disk.0.insert(SnapFileId { index: LogIndex(20), base: false }, delta);
        s.snapshot_done(LogIndex(20));

        // Evict every clean unit, then remove k_removed (dirty removal since base).
        s.sh.units.evict_all_clean();
        assert!(s.sh.units.map.is_empty(), "mode {M}");
        ready(&mut s.sh.units, &disk, k_removed);
        s.sh.units.remove(k_removed);

        // Attempt 1: whole snapshot at index 30. Load clean units while streaming,
        // then abort (e.g. disk write error).
        s.apply(LogIndex(30), 1, LogTime(300), &[TinyCmd::Other], &mut fx);
        s.snapshot_whole();
        s.snapshot_begin().unwrap();
        let first_chunk = s.snapshot_next(1 << 20);
        assert!(first_chunk.is_some(), "mode {M}");
        for k in [k_base_only, k_updated, k_delta_only] {
            ready(&mut s.sh.units, &disk, k);
            assert!(s.sh.units.map.contains_key(&k.1), "mode {M}: {k:?} loaded into RAM");
        }
        s.snapshot_abort();
        // Also load a clean delta unit between abort and retry.
        ready(&mut s.sh.units, &disk, k_after_abort);
        assert!(s.sh.units.map.contains_key(&k_after_abort.1), "mode {M}");

        // Attempt 2: retry snapshot_begin WITHOUT calling snapshot_whole again
        // (e.g. delta 20 verified before retry, or direct State::snapshot_abort contract).
        s.snapshot_begin().unwrap();
        let snap30 = drain_snapshot(&mut s, &disk);
        let snap30_id = SnapFileId { index: LogIndex(30), base: false };
        s.snapshot_done(LogIndex(30));

        let want = BTreeMap::from([
            (k_base_only, 11),
            (k_updated, 22),
            (k_untouched, 41),
            (k_delta_only, 51),
            (k_after_abort, 61),
        ]);

        // 1. Written whole snapshot 30 contains every live key with its newest value
        // and does not resurrect k_removed.
        assert_eq!(decoded_values::<M>(&snap30), want, "mode {M}: whole snapshot 30 records");

        // 2. Restoring from whole snapshot 30 alone yields exact state.
        let mut restored = State::<TinyEngine<M>>::new(HOME, DcId(1), &Tune::default());
        restored.restore_open(snap30_id);
        restored.restore_chunk(&snap30).unwrap();
        restored.restore_finish(LogIndex(30)).unwrap();
        for (&k, &v) in &want {
            assert_eq!(restored.sh.units.get(&k).map(|u| u.n), Some(v), "mode {M}: restored {k:?}");
        }
        assert!(restored.sh.units.get(&k_removed).is_none(), "mode {M}: restored removed key");
        assert_eq!(restored.sh.units.cache_violations(), 0, "mode {M}: restored violations");

        // 3. Live leader drops older files and evicts all clean units: aliased
        // cache reloads every key accurately from snapshot 30.
        disk.0.insert(snap30_id, snap30);
        disk.0.retain(|f, _| f.index >= LogIndex(30));
        s.sh.units.evict_all_clean();
        assert!(s.sh.units.map.is_empty(), "mode {M}: all clean units evicted after whole snapshot 30");
        for (&k, &v) in &want {
            ready(&mut s.sh.units, &disk, k);
            assert_eq!(s.sh.units.get(&k).map(|u| u.n), Some(v), "mode {M}: reloaded {k:?}");
        }
        assert_eq!(s.sh.units.locate(k_removed), Locate::Absent, "mode {M}: removed key stays absent");
        assert_eq!(s.sh.units.cache_violations(), 0, "mode {M}: live violations");
    }

    run::<1>();
    run::<2>();
}

/// Whole snapshots must also preserve clean units loaded via `put_loaded`
/// between `snapshot_whole` and `snapshot_begin`, on late `snapshot_abort`
/// (after `snapshot_next` returned `None`), or on implicit abort when
/// `snapshot_begin` is called again while a whole snapshot is still open.
#[test]
fn whole_snapshot_preserves_clean_units_across_load_and_restart_paths() {
    use plinth_core::config::Tune;
    use plinth_core::DcId;
    use crate::snapshot::decode_key_record;
    use crate::tiny::{TinyCmd, TinyEngine};
    use crate::{Effects, State};

    fn drain_snapshot<const M: u8>(s: &mut State<TinyEngine<M>>, disk: &Disk) -> Vec<u8> {
        let mut out = Vec::new();
        for _ in 0..1_000 {
            match s.snapshot_next(1 << 20) {
                Some(chunk) if chunk.is_empty() => {
                    assert!(s.snapshot_failed().is_none(), "mode {M}: unexpected snapshot failure: {:?}", s.snapshot_failed());
                    let r = s.snapshot_read().expect("empty chunk must wait on a read");
                    s.snapshot_feed(&r, disk.read(&r)).unwrap();
                }
                Some(chunk) => out.extend_from_slice(&chunk),
                None => return out,
            }
        }
        panic!("mode {M}: snapshot never finished");
    }

    fn setup<const M: u8>() -> (State<TinyEngine<M>>, Disk) {
        let mut s = State::<TinyEngine<M>>::new(HOME, DcId(1), &Tune::default());
        s.sh.units.set_cache_budget(1);
        s.sh.units.set_strict(true);
        let mut fx = Effects::default();
        let mut disk = Disk::default();

        s.apply(LogIndex(10), 1, LogTime(100), &[TinyCmd::Other], &mut fx);
        s.sh.units.edit(bk(1), |u| u.n = 11);
        s.sh.units.edit(bk(2), |u| u.n = 21);
        s.snapshot_begin().unwrap();
        let base = drain_snapshot(&mut s, &disk);
        disk.0.insert(SnapFileId { index: LogIndex(10), base: false }, base);
        s.snapshot_done(LogIndex(10));

        s.apply(LogIndex(20), 1, LogTime(200), &[TinyCmd::Other], &mut fx);
        s.sh.units.edit(bk(2), |u| u.n = 22);
        s.sh.units.edit(bk(5), |u| u.n = 51);
        s.snapshot_begin().unwrap();
        let delta = drain_snapshot(&mut s, &disk);
        disk.0.insert(SnapFileId { index: LogIndex(20), base: false }, delta);
        s.snapshot_done(LogIndex(20));

        s.sh.units.evict_all_clean();
        assert!(s.sh.units.map.is_empty(), "mode {M}");
        s.apply(LogIndex(30), 1, LogTime(300), &[TinyCmd::Other], &mut fx);
        (s, disk)
    }

    fn finish_and_check<const M: u8>(s: &mut State<TinyEngine<M>>, disk: &mut Disk, case: &str) {
        let snap30 = drain_snapshot(s, disk);
        let snap30_id = SnapFileId { index: LogIndex(30), base: false };
        s.snapshot_done(LogIndex(30));

        let got: BTreeMap<BKey, u32> = records(&snap30)
            .into_iter()
            .filter(|(_, p)| p.first() == Some(&REC_KEY))
            .map(|(k, p)| {
                let (_, u) = decode_key_record::<TinyOf<M>>(&mut Dec::new(&p[1..])).unwrap();
                (k, u.n)
            })
            .collect();
        let want = BTreeMap::from([(bk(1), 11), (bk(2), 22), (bk(5), 51)]);
        assert_eq!(got, want, "mode {M} ({case}): whole snapshot 30 records");

        disk.0.insert(snap30_id, snap30);
        disk.0.retain(|f, _| f.index >= LogIndex(30));
        s.sh.units.evict_all_clean();
        for (&k, &v) in &want {
            ready(&mut s.sh.units, disk, k);
            assert_eq!(s.sh.units.get(&k).map(|u| u.n), Some(v), "mode {M} ({case}): reloaded {k:?}");
        }
        assert_eq!(s.sh.units.cache_violations(), 0, "mode {M} ({case})");
    }

    fn run<const M: u8>() {
        // Case A: clean units loaded between snapshot_whole and snapshot_begin.
        let (mut s, mut disk) = setup::<M>();
        s.snapshot_whole();
        for k in [bk(1), bk(2), bk(5)] {
            ready(&mut s.sh.units, &disk, k);
        }
        s.snapshot_begin().unwrap();
        finish_and_check(&mut s, &mut disk, "load before begin");

        // Case B: late snapshot_abort after snapshot_next returned None (fsync failure).
        let (mut s, mut disk) = setup::<M>();
        s.snapshot_whole();
        s.snapshot_begin().unwrap();
        assert!(s.snapshot_next(1 << 20).is_some());
        for k in [bk(1), bk(2), bk(5)] {
            ready(&mut s.sh.units, &disk, k);
        }
        let _ = drain_snapshot(&mut s, &disk);
        s.snapshot_abort();
        s.snapshot_begin().unwrap();
        finish_and_check(&mut s, &mut disk, "late abort");

        // Case C: implicit abort via snapshot_begin while previous whole snapshot is open.
        let (mut s, mut disk) = setup::<M>();
        s.snapshot_whole();
        s.snapshot_begin().unwrap();
        assert!(s.snapshot_next(1 << 20).is_some());
        for k in [bk(1), bk(2), bk(5)] {
            ready(&mut s.sh.units, &disk, k);
        }
        s.snapshot_begin().unwrap();
        finish_and_check(&mut s, &mut disk, "implicit abort");
    }

    run::<1>();
    run::<2>();
}

#[test]
fn eviction_off_keeps_no_per_key_tables() {
    fn heap<const M: u8>() -> usize {
        let mut s = units::<M>();
        for id in 1..=10_000 {
            s.edit(bk(id), |u| u.n = 5);
        }
        s.cache.ram()
    }
    let bytes = [heap::<0>(), heap::<1>(), heap::<2>()];
    eprintln!("cache structure {} bytes per group, table estimates for 10k keys {bytes:?}", std::mem::size_of::<Cache>());
    assert_eq!(bytes[0], 0);
    assert!(bytes[1] > 0 && bytes[2] > 0);
}
