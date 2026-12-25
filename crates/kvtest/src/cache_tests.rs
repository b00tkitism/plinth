//! The differential test of the RAM cache: kvtest with every unit in RAM
//! ([`Kv`]) and with each cache level ([`KvCache`], [`KvIndexed`]) runs the
//! same commands, with every clean unit evicted after each batch. Replies,
//! snapshot contents and restored states must be identical.

use std::collections::BTreeMap;

use plinth_core::cmd::{CoreCmd, MoveCmd};
use plinth_core::{KeyAt, DcId, DirEpoch, GroupId, LeftKey, LogIndex, LogTime, MapEpoch, MoveUnit, VShardId};
use plinth_state::cache::{Evict, Locate, SnapFileId, SpanRead};
use plinth_state::codec::read_record_io;
use plinth_state::store::Loaded;
use plinth_state::Effects;

use super::*;

const DC: DcId = DcId(1);
const G: GroupId = GroupId(1);
const KEYS: u64 = 64;

/// A group of kvtest in mode `M`, with its local snapshot files.
struct C<M: KvMode> {
    s: StateOf<M>,
    index: u64,
    disk: BTreeMap<SnapFileId, Vec<u8>>,
    /// Files that hold every key.
    whole: Vec<SnapFileId>,
}

impl<M: KvMode> C<M> {
    fn new() -> Self {
        let mut c = C { s: StateOf::<M>::new(G, DC, &Tune::default()), index: 0, disk: BTreeMap::new(), whole: Vec::new() };
        c.s.sh.units.set_cache_budget(1);
        let vs = vshards();
        let cmds: Vec<KvCmd> = vs.iter().map(|v| KvCmd::Core(CoreCmd::Move(MoveCmd::Activate { unit: MoveUnit::VShard(*v), epoch: 1 }))).collect();
        c.apply(cmds);
        c.s.set_map(MapEpoch(1), &vs);
        c
    }

    fn read(&self, r: &SpanRead) -> Vec<u8> {
        let f = &self.disk[&r.file];
        f[r.offset as usize..(r.offset + u64::from(r.len)) as usize].to_vec()
    }

    /// Put unit `k` back in RAM if it is out (what the node does before a step).
    fn ready(&mut self, k: BKey) {
        loop {
            match self.s.sh.units.locate(k) {
                Locate::Ram | Locate::Absent => return,
                Locate::Read(r) => {
                    let bytes = self.read(&r);
                    if self.s.sh.units.load(k, &r, &bytes).unwrap() != Loaded::Stale {
                        return;
                    }
                }
            }
        }
    }

    fn apply(&mut self, cmds: Vec<KvCmd>) -> Vec<KvReply> {
        let mut keys = Vec::new();
        self.s.touches(&cmds, |k| keys.push(k));
        for k in keys {
            self.ready(k);
        }
        self.index += 1;
        let mut fx: Effects<KvOf<M>> = Effects::default();
        self.s.apply(LogIndex(self.index), 1, LogTime(1_000 + self.index), &cmds, &mut fx);
        self.s.sh.units.evict_all_clean();
        assert_eq!(self.s.sh.units.cache_violations(), 0, "{:?}: apply touched a unit out of RAM", M::EVICT);
        fx.results
    }

    fn get(&mut self, id: u64) -> KvReply {
        self.ready(bkey(key(id)));
        value(&self.s, key(id))
    }

    /// Write a snapshot (`whole`: every key) into the local files.
    fn snapshot(&mut self, whole: bool) {
        if whole {
            self.s.snapshot_whole();
        }
        let since = self.s.sh.units.snapshot_since();
        self.s.snapshot_begin().unwrap();
        let file = SnapFileId { index: self.s.applied(), base: false };
        let mut f = Vec::new();
        for turn in 0.. {
            assert!(turn < 1_000_000, "{:?}: the snapshot never ends", M::EVICT);
            if let Some(r) = self.s.snapshot_read() {
                let bytes = self.read(&r);
                self.s.snapshot_feed(&r, &bytes).unwrap();
                continue;
            }
            assert!(self.s.snapshot_failed().is_none());
            match self.s.snapshot_next(4_096) {
                Some(chunk) => f.extend_from_slice(&chunk),
                None => break,
            }
        }
        if since == LogIndex(0) {
            self.whole.push(file);
        }
        self.disk.insert(file, f);
        self.s.snapshot_done(file.index);
        self.s.sh.units.evict_all_clean();
    }

    /// A new leader's state from the local files: newest first for a
    /// cache, oldest first otherwise.
    fn restore(&self) -> Self {
        let start = *self.whole.last().unwrap();
        // A cache reads newest first and stops at the chain's whole start:
        // older files fed after it must change nothing.
        let mut chain: Vec<SnapFileId> = self.disk.keys().copied().filter(|f| M::EVICT != Evict::Off || f.index >= start.index).collect();
        let mut s = StateOf::<M>::new(G, DC, &Tune::default());
        s.sh.units.set_cache_budget(1);
        if M::EVICT != Evict::Off {
            chain.reverse();
        }
        for f in &chain {
            if M::EVICT != Evict::Off {
                s.restore_open(*f);
            }
            for chunk in self.disk[f].chunks(1_000) {
                s.restore_chunk(chunk).unwrap();
            }
        }
        let newest = self.disk.keys().next_back().unwrap().index;
        s.restore_finish(newest).unwrap();
        s.set_map(MapEpoch(1), &vshards());
        s.sh.units.evict_all_clean();
        C { s, index: newest.0, disk: self.disk.clone(), whole: self.whole.clone() }
    }
}

/// A group restored from a snapshot, most of its units out of RAM, takes over:
/// of the keys noted as gone it lets go the one it still has from before, and
/// keeps the one that was back at the snapshot.
#[test]
fn a_takeover_reads_back_the_keys_that_left() {
    fn run<M: KvMode>() {
        const NEW: GroupId = GroupId(9);
        let mut c = C::<M>::new();
        c.apply((1..=3).map(|id| KvCmd::Put { key: key(id), value: id, if_version: None }).collect());
        let back = MoveUnit::Key(key(2));
        c.apply([MoveCmd::Freeze { unit: back, epoch: 5 }, MoveCmd::Unfreeze { unit: back, epoch: 5 }].map(|m| KvCmd::Core(CoreCmd::Move(m))).to_vec());
        c.snapshot(true);
        let left = [1, 2].map(|id| LeftKey { key: key(id), dc: DcId(2), epoch: DirEpoch(4) });
        let mut base = Vec::new();
        plinth_state::snapfile::regroup(&mut &c.disk.values().next_back().unwrap()[..], NEW, &left, &mut base).unwrap();
        c.s = StateOf::<M>::new(NEW, DC, &Tune::default());
        c.s.sh.units.set_cache_budget(1);
        let file = SnapFileId { index: LogIndex(c.index), base: true };
        if M::EVICT != Evict::Off {
            c.s.restore_open(file);
        }
        c.s.restore_chunk(&base).unwrap();
        c.s.restore_finish(file.index).unwrap();
        c.disk = BTreeMap::from([(file, base)]);
        c.s.sh.units.evict_all_clean();

        let replies = c.apply(vec![c.s.takeover(&c.s.outbox_lasts())]);
        assert_eq!(replies, [KvReply::Done { version: 0 }]);
        assert_eq!([1, 2].map(|id| c.s.sh.moved_to(key(id))), [Some(DcId(2)), None], "{:?}", M::EVICT);
        assert_eq!([2, 3].map(|id| c.get(id)), [2, 3].map(|id| KvReply::Value { version: 1, value: id, balance: INITIAL_BALANCE }));
    }
    run::<Ram>();
    run::<PerKey>();
    run::<IndexOnly>();
}

/// The vshards of the test's keys.
fn vshards() -> Vec<VShardId> {
    let mut vs: Vec<VShardId> = (1..=KEYS).map(|i| key(i).vshard()).collect();
    vs.sort();
    vs.dedup();
    vs
}

/// Key and tombstone records of a snapshot file.
fn records(file: &[u8]) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut at = 0;
    while at + 8 <= file.len() {
        let len = u32::from_le_bytes(file[at..at + 4].try_into().unwrap()) as usize;
        let p = &file[at + 8..at + 8 + len];
        // Key records (tag 3): the key bytes, then the unit.
        if p[0] == 3 {
            out.insert(p[1..1 + 11].to_vec(), p.to_vec());
        }
        at += 8 + len;
    }
    out
}

/// A tiny xorshift, so the run replays exactly.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

/// Freeze and release key `id` (its unit is removed: a tombstone in the
/// next snapshot) at move epoch `epoch`.
fn release(id: u64, epoch: u64) -> Vec<KvCmd> {
    let unit = MoveUnit::Key(key(id));
    vec![
        KvCmd::Core(CoreCmd::Move(MoveCmd::Freeze { unit, epoch })),
        KvCmd::Core(CoreCmd::Move(MoveCmd::Release { unit, home: DcId(2), epoch })),
    ]
}

fn random_batch(rng: &mut Rng) -> Vec<KvCmd> {
    (0..1 + rng.next() % 4)
        .map(|_| {
            let k = key(1 + rng.next() % KEYS);
            match rng.next() % 4 {
                0 => KvCmd::Debit { from: k, to: KeyAt { key: key(1 + rng.next() % KEYS), dc: DC }, group: Some(G), amount: rng.next() % 30 },
                1 => KvCmd::Put { key: k, value: rng.next() % 100, if_version: Some(rng.next() % 3) },
                _ => KvCmd::Put { key: k, value: rng.next() % 100, if_version: None },
            }
        })
        .collect()
}

fn differential<M: KvMode>(seed: u64) {
    let mut rng = Rng(seed);
    let mut off = C::<Ram>::new();
    let mut c = C::<M>::new();
    let mut released = 0;
    for step in 0..600 {
        let cmds = if step % 97 == 50 { release(1 + rng.next() % KEYS, 1 + step) } else { random_batch(&mut rng) };
        let replies = off.apply(cmds.clone());
        released += usize::from(replies.len() == 2 && replies.iter().all(|r| matches!(r, KvReply::Done { .. })));
        assert_eq!(replies, c.apply(cmds), "seed {seed} step {step} {:?}", M::EVICT);
        if step % 40 == 39 {
            let whole = step % 200 == 199;
            off.snapshot(whole);
            c.snapshot(whole);
        }
        if step % 25 == 0 {
            let id = 1 + rng.next() % KEYS;
            assert_eq!(off.get(id), c.get(id), "seed {seed} step {step}");
        }
    }
    // The same snapshot contents.
    off.snapshot(true);
    c.snapshot(true);
    let last = |c: &BTreeMap<SnapFileId, Vec<u8>>| records(c.values().next_back().unwrap());
    assert_eq!(last(&off.disk), last(&c.disk), "seed {seed}: whole snapshots differ");
    // A new leader restored from the files (a whole one and a delta
    // after it, with a tombstone of a key in the whole one) reads the same.
    let cmds = random_batch(&mut rng);
    assert_eq!(off.apply(cmds.clone()), c.apply(cmds));
    let gone = (1..=KEYS).find(|id| matches!(off.get(*id), KvReply::Value { version, .. } if version > 0)).unwrap();
    let cmds = release(gone, 10_000);
    let replies = off.apply(cmds.clone());
    assert!(replies.iter().all(|r| matches!(r, KvReply::Done { .. })), "{replies:?}");
    assert_eq!(replies, c.apply(cmds));
    off.snapshot(false);
    c.snapshot(false);
    let mut off2 = off.restore();
    let mut c2 = c.restore();
    for id in 1..=KEYS {
        let want = off.get(id);
        assert_eq!(off2.get(id), want, "seed {seed} key {id}");
        assert_eq!(c2.get(id), want, "seed {seed} key {id} after restore");
    }
    assert_eq!(c2.s.sh.units.cache_violations(), 0);
    assert!(c.s.sh.units.cache_counts().0 > 0, "units were read back");
    assert!(released > 0, "seed {seed}: some key was released");
}

/// A snapshot chain with a file missing in the middle is refused, whichever
/// end it is read from: the changes in that file would be lost unnoticed.
#[test]
fn a_chain_with_a_gap_is_refused() {
    fn refused<M: KvMode>() {
        let mut c = C::<M>::new();
        let mut middle = None;
        for (value, whole) in [(1, true), (2, false), (3, false)] {
            // Another key each time: only its own file holds it.
            c.apply(vec![KvCmd::Put { key: key(value), value, if_version: None }]);
            c.snapshot(whole);
            middle = middle.or((value == 2).then_some(c.index));
        }
        let mut chain: Vec<SnapFileId> = c.disk.keys().copied().collect();
        assert_eq!(chain.len(), 3);
        chain.retain(|f| Some(f.index.0) != middle);
        if M::EVICT != Evict::Off {
            chain.reverse();
        }
        let mut s = StateOf::<M>::new(G, DC, &Tune::default());
        let loaded = chain.iter().try_for_each(|f| {
            if M::EVICT != Evict::Off {
                s.restore_open(*f);
            }
            s.restore_chunk(&c.disk[f])
        });
        assert!(matches!(&loaded, Err(DecodeError::Invalid(why)) if why.contains("gap")), "{:?}: {loaded:?}", M::EVICT);
    }
    refused::<Ram>();
    refused::<PerKey>();
    refused::<IndexOnly>();
}

/// A snapshot that lacks a record of its global part, or has the first one late,
/// is refused: it would load as a group without its streams.
#[test]
fn a_snapshot_without_all_of_its_global_part_is_refused() {
    fn loads<M: KvMode>(records: &[Vec<u8>]) -> bool {
        let mut file = Vec::new();
        records.iter().for_each(|r| put_record(&mut file, r));
        let mut s = StateOf::<M>::new(G, DC, &Tune::default());
        if M::EVICT != Evict::Off {
            s.restore_open(SnapFileId { index: LogIndex(1), base: true });
        }
        s.restore_chunk(&file).is_ok()
    }
    fn refused<M: KvMode>(entries: u64) {
        let mut c = C::<M>::new();
        c.apply(vec![KvCmd::Put { key: key(1), value: 7, if_version: None }]);
        for i in 0..entries {
            let to = KeyAt { key: key(1_000 + i), dc: DC };
            c.s.sh.outbox.enqueue(key(1), to, Some(GroupId(2)), KvItem::Refund { amount: 1 }, &mut Vec::new());
        }
        c.snapshot(true);
        let mut file = &c.disk.values().next_back().unwrap()[..];
        let records: Vec<Vec<u8>> = std::iter::from_fn(|| read_record_io(&mut file).unwrap()).collect();
        assert!(loads::<M>(&records));
        let global: Vec<usize> = (0..records.len()).filter(|i| records[*i][0] == 2).collect();
        assert!(global.len() >= if entries == 0 { 2 } else { 4 }, "{global:?}");
        for i in &global {
            let mut without = records.clone();
            without.remove(*i);
            assert!(!loads::<M>(&without), "{:?}, {entries} entries: without record {i} of {global:?}", M::EVICT);
        }
        let mut late = records.clone();
        late.swap(global[0], global[1]);
        assert!(!loads::<M>(&late), "{:?}, {entries} entries: the first one late", M::EVICT);
        let mut none = records;
        none.retain(|r| r[0] != 2);
        assert!(!loads::<M>(&none), "{:?}, {entries} entries: without any", M::EVICT);
    }
    for entries in [0, 20_000] {
        refused::<Ram>(entries);
        refused::<PerKey>(entries);
        refused::<IndexOnly>(entries);
    }
}

#[test]
fn per_key_cache_matches_the_map_in_ram() {
    for seed in 1..=12 {
        differential::<PerKey>(seed);
    }
}

#[test]
fn index_only_cache_matches_the_map_in_ram() {
    for seed in 1..=12 {
        differential::<IndexOnly>(seed);
    }
}

#[test]
fn the_ram_mode_writes_the_same_bytes_as_before() {
    // `Kv` is `KvOf<Ram>`: its units' encoding and snapshot bytes are the
    // engine's own, untouched by the cache (the goldens check them too).
    assert_eq!(<KvUnit as Unit>::EVICT, Evict::Off);
    let mut c = C::<Ram>::new();
    c.apply(vec![KvCmd::Put { key: key(1), value: 5, if_version: None }]);
    c.snapshot(false);
    assert_eq!(c.s.sh.units.cache_bytes(), 0, "no cache bookkeeping when off");
}
