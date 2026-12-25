//! A data centre that is away for long: what waits for it leaves RAM, comes
//! back in order, and costs no step of the loop much.

use std::collections::BTreeMap;

use plinth_core::cmd::{CoreCmd, DeliveryAck, HeldKey, MoveCmd, Requeue, Slice};
use plinth_core::config::GroupTune;
use plinth_core::engine::StreamEntry;
use plinth_core::peer::MovedUnit;
use plinth_core::{DcId, GroupId, KeyAt, LogIndex, LogTime, MoveUnit, StreamKey, StreamSeq, VShardId};
use plinth_state::streams::Mark;
use plinth_state::{Effects, FileRead, HeldTurns, OutboxNext};

use super::*;

mod order;

const DC: DcId = DcId(1);
/// The data centre that is away.
const FAR: DcId = DcId(2);
const G: GroupId = GroupId(1);
/// The keys the entries go to, in as many vshards.
const KEYS: u64 = 5_000;

struct H {
    s: State,
    index: u64,
    /// Every segment write so far, by path.
    files: BTreeMap<String, Vec<u8>>,
    turns: HeldTurns,
}

impl H {
    fn new() -> Self {
        H { s: State::new(G, DC, &Tune::default()), index: 0, files: BTreeMap::new(), turns: HeldTurns::default() }
    }

    fn one(&mut self, cmd: KvCmd) -> Effects<Kv> {
        self.index += 1;
        let mut fx = Effects::default();
        self.s.apply(LogIndex(self.index), 1, self.now(), &[cmd], &mut fx);
        for f in fx.files.drain(..) {
            let file = self.files.entry(f.path).or_default();
            assert_eq!(file.len() as u64, f.offset, "appended");
            file.extend_from_slice(&f.bytes);
        }
        fx
    }

    /// The log time: a second goes by with each entry.
    fn now(&self) -> LogTime {
        LogTime(self.index * 1_000)
    }

    /// Entry `n`, for one of `KEYS` keys, to `group`.
    fn send(&mut self, n: u64, group: Option<GroupId>) {
        let to = KeyAt { key: key(1_000 + n % KEYS), dc: FAR };
        self.s.sh.outbox.enqueue(key(1 + n % 8), to, group, KvItem::Refund { amount: n }, &mut Vec::new());
    }

    /// Every slice that is due.
    fn slices(&mut self) {
        while let Some(cmd) = self.s.due_slice(self.now(), true) {
            self.one(cmd);
        }
    }

    fn close_segment(&mut self) {
        self.one(KvCmd::Core(CoreCmd::Slice(Slice { close: true })));
    }

    fn read(&self, r: &FileRead) -> Vec<u8> {
        self.files[&r.path][r.offset as usize..][..r.len as usize].to_vec()
    }

    /// The `Requeue` that brings the next entries back from disk, if any do.
    fn read_back(&mut self, group_of: impl Fn(DcId, VShardId) -> Option<GroupId>) -> Option<KvCmd> {
        let read = self.s.requeue_read(&mut self.turns, &group_of)?;
        let records = read.reads().iter().map(|r| self.read(r)).collect();
        Some(self.s.requeue_records(&mut self.turns, read, Some(records), group_of).expect("whole records"))
    }

    /// The DC is back: every group of it is known, and what is held goes on
    /// streams, with the slices that are due. `each`: after each command.
    fn let_go(&mut self, mut each: impl FnMut(&mut H)) {
        let group_of = |_, v: VShardId| Some(group_of(v));
        let mut steps = 0;
        while self.held() > 0 {
            steps += 1;
            assert!(steps < 5_000, "{} still held", self.held());
            let before = self.held();
            let due = self.s.requeue_due(group_of, &[], 1_024);
            let read = self.read_back(group_of);
            assert!(due.is_some() || read.is_some() || self.s.due_slice(self.now(), false).is_some(), "stuck at {before}");
            for cmd in due.into_iter().chain(read) {
                assert!(self.one(cmd).outbox.len() <= 4_096, "in one step");
                each(self);
            }
            self.slices();
        }
    }

    fn held(&self) -> u64 {
        self.s.sh.outbox.tally.held_total()
    }

    /// The entries of `stream`, from disk and RAM.
    fn entries(&self, stream: StreamKey) -> Vec<StreamEntry<KvItem>> {
        let mut entries: Vec<StreamEntry<KvItem>> = Vec::new();
        loop {
            let from = StreamSeq(entries.last().map_or(0, |e| e.seq.0) + 1);
            match self.s.outbox_next(stream, from, usize::MAX) {
                OutboxNext::Read(r) => entries.extend(self.s.outbox_spilled(stream, from, usize::MAX, &self.read(&r)).expect("its record")),
                OutboxNext::Entries(ram) => {
                    entries.extend(ram);
                    return entries;
                }
            }
        }
    }

    /// The entries on the streams, by key, in the order they are sent.
    fn sent(&self) -> BTreeMap<Key, Vec<u64>> {
        let mut sent: BTreeMap<Key, Vec<u64>> = BTreeMap::new();
        for stream in self.s.pending_streams() {
            for e in self.entries(stream) {
                assert_eq!(stream.dst_group, group_of(e.key.vshard()), "sent to the group that serves it");
                sent.entry(e.key).or_default().push(amount(&e));
            }
        }
        sent
    }

    /// Everything on the streams is delivered, but `FAR` bounces the entries
    /// of `gone`, which lives in `home` now. Returns those that got there.
    fn deliver(&mut self, gone: Key, home: DcId) -> Vec<u64> {
        let mut arrived = Vec::new();
        for stream in self.s.pending_streams() {
            let mut of_it = self.entries(stream);
            let applied = of_it.last().expect("pending").seq;
            of_it.retain(|e| e.key == gone);
            if stream.dst_dc == home {
                arrived.extend(of_it.drain(..).map(|e| amount(&e)));
            }
            let moved = of_it.first().map(|e| MovedUnit { key: e.key, home }).into_iter().collect();
            self.one(KvCmd::Ack(DeliveryAck { stream, applied, epoch: 0, bounced: of_it, moved }));
        }
        arrived
    }

    /// The state a replica loads from a snapshot taken now. It counts the
    /// entries anew: the totals here are the same.
    fn restored(&mut self) -> H {
        self.loaded_as(G)
    }

    /// The same as group `to`, which goes on for this one.
    fn loaded_as(&mut self, to: GroupId) -> H {
        self.close_segment();
        self.s.snapshot_whole();
        self.s.snapshot_begin().unwrap();
        let mut file: Vec<u8> = std::iter::from_fn(|| self.s.snapshot_next(1 << 20)).flatten().collect();
        if to != G {
            let mut moved = Vec::new();
            plinth_state::snapfile::regroup(&mut &file[..], to, &[], &mut moved).unwrap();
            file = moved;
        }
        let mut s = State::new(to, DC, &Tune::default());
        s.restore_chunk(&file).unwrap();
        s.restore_finish(self.s.applied()).unwrap();
        assert!(s.sh.outbox.streams == self.s.sh.outbox.streams);
        assert_eq!((&s.sh.outbox.tally, s.sh.outbox.bytes), (&self.s.sh.outbox.tally, self.s.sh.outbox.bytes));
        H { s, index: self.index, files: self.files.clone(), turns: HeldTurns::default() }
    }
}

/// The last copy of a group goes on as another one. Entries that went to disk
/// after the snapshot and came back from there do so again as its log runs,
/// though that names their records by the old group: later ones get the same
/// sequences as in the old group, which others have seen.
#[test]
fn a_rescued_group_brings_back_what_the_old_one_had_on_disk() {
    let mut old = H::new();
    old.one(KvCmd::Core(CoreCmd::SetGroupTune(GroupTune { outbox_ram_cap: 1, ..GroupTune::default() })));
    let mut new = old.loaded_as(GroupId(9));
    for n in 0..40 {
        for h in [&mut old, &mut new] {
            h.send(n, None);
            h.slices();
        }
    }
    assert!(old.held() == 40 && old.s.sh.outbox.tally.over_cap() == new.s.sh.outbox.tally.over_cap());
    let all = |_, v: VShardId| Some(group_of(v));
    let mut records = 0;
    loop {
        let read = old.read_back(all);
        let Some(cmd) = old.s.requeue_due(all, &[], 1_024).or(read) else { break };
        records += matches!(&cmd, KvCmd::Core(CoreCmd::Requeue(r)) if !r.records.is_empty()) as u32;
        old.one(cmd.clone());
        new.one(cmd);
        assert_eq!(new.held(), old.held());
        old.slices();
        new.slices();
    }
    assert!(records > 1 && old.held() == 0, "{records} read back, {} held", old.held());
    let last = |h: &H| h.s.sh.outbox.streams.out.iter().map(|(k, s)| (*k, s.last)).collect::<Vec<_>>();
    assert_eq!(last(&new), last(&old));
    assert_eq!(new.sent(), old.sent());
}

/// The group of `FAR` that serves `v`.
fn group_of(v: VShardId) -> GroupId {
    GroupId(100 + u64::from(v.0) % 100)
}

fn amount(e: &StreamEntry<KvItem>) -> u64 {
    match e.item {
        KvItem::Refund { amount } => amount,
        _ => panic!("{e:?}"),
    }
}

/// Every key has its entries of `0..n`, in order.
fn check_order(sent: &BTreeMap<Key, Vec<u64>>, n: u64) {
    assert_eq!(sent.values().map(Vec::len).sum::<usize>() as u64, n);
    for entries in sent.values() {
        assert!(entries.windows(2).all(|w| w[0] < w[1]), "out of order: {entries:?}");
    }
}

/// `n` entries to 100 groups of a data centre that is away, a few thousand to
/// each, or held as no group is known.
fn backlog(n: u64, held: bool) -> H {
    let mut h = H::new();
    for i in 0..n {
        h.send(i, (!held).then(|| GroupId(100 + i % KEYS % 100)));
        if i % 10_000 == 0 {
            h.slices();
        }
    }
    h.slices();
    h
}

/// No one destination has many entries, but all together would fill the
/// memory, and those of the other groups too.
#[test]
fn what_waits_for_many_destinations_leaves_ram() {
    for held in [false, true] {
        let h = backlog(300_000, held);
        assert_eq!(h.s.outbox_total(), 300_000);
        let entry = std::mem::size_of::<plinth_state::streams::HeldEntry<KvItem>>();
        let max = 20_000 * entry;
        assert!(h.s.sh.outbox.bytes < max, "held {held}: {} bytes in RAM, more than {max}", h.s.sh.outbox.bytes);
    }
}

/// A snapshot writes the entries in RAM in the step it begins in: they are
/// few however many wait.
#[test]
fn a_snapshot_of_a_backlog_begins_in_a_short_step() {
    use plinth_state::streams::ENTRIES_ENCODED;
    for held in [false, true] {
        let mut h = backlog(300_000, held);
        h.close_segment();
        ENTRIES_ENCODED.set(0);
        h.s.snapshot_begin().unwrap();
        assert!(ENTRIES_ENCODED.get() <= 20_000, "held {held}: {} entries in one step", ENTRIES_ENCODED.get());
    }
}

/// The DC comes back: the entries held for it, on disk and in RAM, go to the
/// groups that serve their keys, each key's in the order they were made, some
/// thousand at a time. Some made meanwhile go behind them, and a replica that
/// loads a snapshot in between ends the same.
#[test]
fn what_was_held_on_disk_comes_back_in_order() {
    const N: u64 = 60_000;
    let mut h = backlog(N, true);
    assert_eq!(h.s.keep_warm().len(), 1, "its segment is still needed");
    h.restored();
    let mut n = N;
    let mut steps = 0;
    h.let_go(|h| {
        steps += 1;
        if n < N + 2_000 {
            // The leader knows its group now.
            h.send(n, Some(group_of(key(1_000 + n % KEYS).vshard())));
            n += 1;
        }
        if steps == 7 {
            *h = h.restored();
        }
    });
    assert!(steps > 7);
    let sent = h.sent();
    assert_eq!(sent.len() as u64, KEYS);
    check_order(&sent, n);
    let r = h.restored();
    check_order(&r.sent(), n);
}

/// Two leaders may bring the same records back, or one that waited so long
/// that they are no longer next: each entry goes once.
#[test]
fn a_record_brought_back_twice_counts_once() {
    let mut h = backlog(40_000, true);
    let all = |_, v: VShardId| Some(group_of(v));
    let due = h.s.requeue_due(all, &[], 1_024).expect("those under their vshards");
    h.one(due);
    let first = h.read_back(all).expect("on disk");
    h.one(first.clone());
    let (held, totals) = (h.held(), h.s.sh.outbox.tally.clone());
    h.one(first.clone());
    assert_eq!((h.held(), &h.s.sh.outbox.tally), (held, &totals));
    h.let_go(|h| {
        h.one(first.clone());
    });
    check_order(&h.sent(), 40_000);
}

/// A record that is not whole is not proposed; one in the log that no
/// replica can read changes nothing on any.
#[test]
fn a_damaged_record_is_read_again() {
    let mut h = backlog(40_000, true);
    let all = |_, v: VShardId| Some(group_of(v));
    let due = h.s.requeue_due(all, &[], 1_024).unwrap();
    h.one(due);
    let mut turns = HeldTurns::default();
    let read = h.s.requeue_read(&mut turns, all).unwrap();
    let mut records: Vec<Vec<u8>> = read.reads().iter().map(|r| h.read(r)).collect();
    assert!(h.s.requeue_records(&mut turns, read.clone(), Some(Vec::new()), all).is_none(), "one is missing");
    let Some(KvCmd::Core(CoreCmd::Requeue(whole))) = h.s.requeue_records(&mut turns, read.clone(), Some(records.clone()), all) else { panic!("whole") };
    *records[0].last_mut().unwrap() ^= 1;
    assert!(h.s.requeue_records(&mut turns, read.clone(), Some(records.clone()), all).is_none());
    let held = h.held();
    let mut bad: Requeue = whole;
    bad.records[0].bytes = records.remove(0);
    let fx = h.one(KvCmd::Core(CoreCmd::Requeue(bad)));
    assert!(matches!(fx.results[..], [KvReply::Err(plinth_core::engine::CoreError::Invalid(_))]), "{:?}", fx.results);
    assert_eq!(h.held(), held);
    h.let_go(|_| ());
    check_order(&h.sent(), 40_000);
}

/// The DCs that are back are read for in turns, and one that is still away
/// does not hold up the others: of its groups none is known, so its queue
/// stays on disk.
#[test]
fn each_dc_that_is_back_has_its_turn() {
    const N: u64 = 90_000;
    let mut h = H::new();
    let dc = |n: u64| DcId(2 + (n % KEYS % 3) as u16);
    for n in 0..N {
        let to = KeyAt { key: key(1_000 + n % KEYS), dc: dc(n) };
        h.s.sh.outbox.enqueue(key(1), to, None, KvItem::Refund { amount: n }, &mut Vec::new());
        if n % 10_000 == 0 {
            h.slices();
        }
    }
    h.slices();
    let away = DcId(3);
    let back = |dc, v: VShardId| (dc != away).then(|| group_of(v));
    let mut turns = Vec::new();
    for _ in 0..200 {
        if let Some(due) = h.s.requeue_due(back, &[], 1_024) {
            h.one(due);
        }
        if let Some(cmd) = h.read_back(back) {
            let KvCmd::Core(CoreCmd::Requeue(r)) = &cmd else { panic!("{cmd:?}") };
            turns.extend(r.keys.last().map(|(key, _)| *key));
            h.one(cmd);
        }
        h.slices();
    }
    let left = (0..N).filter(|n| dc(*n) == away).count() as u64;
    assert_eq!(h.held(), left, "all but those of the one away");
    assert!(turns.len() > 4 && turns[..4].windows(2).all(|t| t[0] != t[1]), "{turns:?}");
    assert!(!turns.contains(&HeldKey::Dc(away)));
}

/// Two DCs are back. A record of one is damaged, or its file cannot be read: the
/// other's entries all come back, and so do those before it. The rest follows
/// in order once it can be read.
#[test]
fn a_record_that_cannot_be_read_holds_up_its_own_key_only() {
    const N: u64 = 400;
    let to = |n: u64| KeyAt { key: key(1_000 + n % 2), dc: DcId(2 + (n % 2) as u16) };
    let all = |_, v: VShardId| Some(group_of(v));
    for damaged in [true, false] {
        let mut h = H::new();
        h.one(KvCmd::Core(CoreCmd::SetGroupTune(GroupTune { outbox_ram_cap: 16, ..GroupTune::default() })));
        for n in 0..N {
            h.s.sh.outbox.enqueue(key(1), to(n), None, KvItem::Refund { amount: n }, &mut Vec::new());
            h.slices();
        }
        let queue = &h.s.sh.outbox.streams.held[&HeldKey::Dc(DcId(2))].disk.records;
        assert!(queue.len() > 5);
        let bad = queue[2].at;
        let path = plinth_state::warm::segment_path(bad.group, bad.seg);
        let before: u64 = queue.iter().take(2).map(|r| u64::from(r.entries)).sum();
        let mut whole = h.files.clone();
        h.files.get_mut(&path).expect("its file")[(bad.offset + u64::from(bad.len)) as usize - 1] ^= 1;
        for _ in 0..100 {
            h.slices();
            let due = h.s.requeue_due(all, &[], 16);
            due.map(|cmd| h.one(cmd));
            let Some(read) = h.s.requeue_read(&mut h.turns, all) else { continue };
            let is_bad = |r: &FileRead| r.path == path && r.offset == bad.offset;
            let records = read.reads().iter().map(|r| (damaged || !is_bad(r)).then(|| h.read(r))).collect();
            let cmd = h.s.requeue_records(&mut h.turns, read, records, all);
            cmd.map(|cmd| h.one(cmd));
        }
        let sent = h.sent();
        assert!(sent[&to(1).key].iter().copied().eq((1..N).step_by(2)), "damaged {damaged}: {:?}", sent.get(&to(1).key));
        let first = &sent[&to(0).key];
        assert!(first.len() as u64 > before && first.iter().copied().eq((0..N).step_by(2).take(first.len())), "{first:?}");
        // The segments grew meanwhile.
        for (path, bytes) in &mut whole {
            h.files.get_mut(path).expect("still there")[..bytes.len()].copy_from_slice(bytes);
        }
        h.let_go(|_| ());
        check_order(&h.sent(), N);
    }
}

/// A key left this group while an entry it made waits on disk: its new group
/// is told that it is drained once that is delivered, and not before.
#[test]
fn a_unit_is_drained_once_its_entries_on_disk_are_delivered() {
    let apart = |id: &u64| (1..=8).all(|k| key(k).vshard() != key(*id).vshard());
    let ids: Vec<u64> = (9..).filter(apart).take(2).collect();
    let units = |id| [MoveUnit::Key(key(id)), MoveUnit::VShard(key(id).vshard())];
    let mut h = H::new();
    for n in 0..40_000 {
        h.send(n, None);
        if n == 5_000 {
            let to = KeyAt { key: key(1_000), dc: FAR };
            h.s.sh.outbox.enqueue(key(ids[0]), to, None, KvItem::Refund { amount: n }, &mut Vec::new());
        }
    }
    h.slices();
    assert!(units(ids[0]).iter().all(|u| !h.s.drained(*u)));
    assert!(units(ids[1]).iter().all(|u| h.s.drained(*u)), "it made none");
    // As its freeze left them: nothing of it was on a stream.
    for unit in units(ids[0]) {
        h.s.sh.outbox.streams.marks.insert(unit, Mark { epoch: 1, at: Vec::new() });
    }
    // The slices prune what is over, minutes later too.
    h.index += 600;
    h.close_segment();
    h.let_go(|h| assert!(!units(ids[0]).iter().any(|u| h.s.drained(*u))));
    assert!(!units(ids[0]).iter().any(|u| h.s.drained(*u)), "on its way");
    h.deliver(key(9), DC);
    assert!(units(ids[0]).iter().all(|u| h.s.drained(*u)));
    assert_eq!(h.s.outbox_total(), 0);
    assert_eq!(h.s.keep_warm(), Vec::new());
}

/// Entries of a unit that came here wait for its old group, and some of them
/// went to disk. Once it said that it is drained they all go, those on disk
/// too, with no second answer.
#[test]
fn entries_of_a_unit_that_moved_here_come_back_from_disk() {
    let mut h = H::new();
    let unit = MoveUnit::Key(key(1));
    let held = plinth_state::streams::Held { from: Some(GroupId(7)), ..Default::default() };
    h.s.sh.outbox.streams.held.insert(HeldKey::Src(unit), held);
    for n in 0..40_000 {
        let to = KeyAt { key: key(1_000 + n % KEYS), dc: FAR };
        h.s.sh.outbox.enqueue(key(1), to, Some(group_of(to.key.vshard())), KvItem::Refund { amount: n }, &mut Vec::new());
    }
    h.slices();
    h.restored();
    let all = |_, v: VShardId| Some(group_of(v));
    assert!(h.s.requeue_due(all, &[], 16).is_none() && h.read_back(all).is_none(), "its old group did not answer");
    h.s.sh.vshards.insert(key(1).vshard(), plinth_state::streams::VShard::new(plinth_state::store::UnitStatus::Active, 1));
    let released = h.s.requeue_due(all, &[MoveUnit::VShard(key(1).vshard())], 16);
    assert!(released.is_none(), "another unit's answer");
    assert_eq!(h.s.held_keys(), vec![(HeldKey::Src(unit), Some(GroupId(7)))], "it is asked");
    let released = h.s.requeue_due(all, &[unit], 16).expect("its answer");
    h.one(released);
    assert_eq!(h.s.held_keys(), vec![(HeldKey::Src(unit), None)], "and not again");
    h.let_go(|_| ());
    check_order(&h.sent(), 40_000);
}

/// A restored group is frozen in a vshard that went to another group since.
/// Entries of it waited for its last move, and later ones of a key for the
/// key's own, most of them on disk. No answer is needed for any: they all go, in
/// order, and the vshard is drained once they are delivered, not before.
#[test]
fn a_stray_vshards_entries_all_come_back_from_disk() {
    let v = MoveUnit::VShard(key(1).vshard());
    let mut h = H::new();
    let vshard = plinth_state::streams::VShard::new(plinth_state::store::UnitStatus::Active, 1);
    h.s.sh.vshards.insert(key(1).vshard(), vshard);
    // The vshard's stay in RAM and fill the first part alone.
    for (unit, made) in [(v, 0..8_000), (MoveUnit::Key(key(1)), 8_000..40_000)] {
        let held = plinth_state::streams::Held { from: Some(GroupId(7)), ..Default::default() };
        h.s.sh.outbox.streams.held.insert(HeldKey::Src(unit), held);
        for n in made {
            enqueue(&mut h, key(1_000 + n % KEYS), FAR, n);
        }
    }
    h.slices();
    let all = |_, v: VShardId| Some(group_of(v));
    assert!(h.s.requeue_due(all, &[], 16).is_none() && h.read_back(all).is_none(), "the old groups did not answer");

    let sent = h.one(KvCmd::Core(CoreCmd::Move(MoveCmd::FreezeStray { unit: v, epoch: 2 }))).outbox.len();
    assert!(sent <= 4_096, "{sent} in one step");
    let mut h = h.restored();
    h.let_go(|h| assert!(!h.s.drained(v), "they are on their way"));
    check_order(&h.sent(), 40_000);
    h.deliver(key(9), DC);
    assert!(h.s.drained(v));
}

/// Entry `n` for `to` at DC `dc`, to the group that serves it.
fn enqueue(h: &mut H, to: Key, dc: DcId, n: u64) {
    enqueue_to(h, to, dc, Some(group_of(to.vshard())), n);
}

fn enqueue_to(h: &mut H, to: Key, dc: DcId, group: Option<GroupId>, n: u64) {
    h.s.sh.outbox.enqueue(key(1), KeyAt { key: to, dc }, group, KvItem::Refund { amount: n }, &mut Vec::new());
}

/// A key's home moved to another DC while the queue of its old one is on
/// disk. An entry of it that was sent before comes back: it does not overtake
/// what waits for the old home, nor does a new one.
#[test]
fn a_key_that_moved_home_keeps_its_order_behind_a_queue() {
    let (gone, home) = (key(1_000), DcId(3));
    let mut h = H::new();
    enqueue(&mut h, gone, FAR, 0);
    for n in 1..40_000 {
        h.send(n, None);
    }
    h.slices();
    assert_eq!(h.deliver(gone, home), vec![]);
    enqueue(&mut h, gone, home, 40_000);
    assert_eq!(h.deliver(gone, home), vec![], "it waits with the others");
    let mut arrived = Vec::new();
    for _ in 0..100 {
        h.let_go(|_| ());
        arrived.extend(h.deliver(gone, home));
    }
    let want: Vec<u64> = (0..=40_000).filter(|n| n % KEYS == 0).collect();
    assert_eq!(arrived, want);
    assert_eq!(h.s.outbox_total(), 0);
}

/// A vshard moved to another group while an entry of it is on its way to the
/// old one. Those made since are on disk: they come back once that one
/// arrived, and are not read over and over before.
#[test]
fn entries_behind_one_on_its_way_to_another_group_stay_on_disk() {
    let to = key(1_000);
    let near = (1_001..).map(key).find(|k| k.vshard() == to.vshard()).expect("a key");
    let mut h = H::new();
    h.one(KvCmd::Core(CoreCmd::SetGroupTune(GroupTune { outbox_ram_cap: 1, ..GroupTune::default() })));
    enqueue_to(&mut h, to, FAR, Some(GroupId(99)), 0);
    // The vshard's list begins with an entry that waits for nothing but its group.
    enqueue_to(&mut h, near, FAR, None, 1);
    for n in 2..20 {
        enqueue(&mut h, to, FAR, n);
    }
    let all = |_, v: VShardId| Some(group_of(v));
    let mut steps = 0;
    loop {
        h.slices();
        let read = h.read_back(all);
        let Some(cmd) = h.s.requeue_due(all, &[], 16).or(read) else { break };
        h.one(cmd);
        steps += 1;
        assert!(steps < 10, "over and over");
    }
    assert_eq!(h.held(), 18, "all but the first");
    h.deliver(key(9), DC);
    h.let_go(|_| ());
    assert_eq!(h.sent()[&to], (2..20).collect::<Vec<_>>());
}

/// The same with the entry sent before delivered: later ones of the key are
/// in the queue still, so one for the new home waits.
#[test]
fn a_new_home_waits_for_the_queue_of_the_old_one() {
    let (gone, home) = (key(1_000), DcId(3));
    let mut h = H::new();
    enqueue(&mut h, gone, FAR, 0);
    for n in 1..10_000 {
        h.send(n, None);
    }
    h.deliver(key(9), home);
    enqueue(&mut h, gone, home, 10_000);
    assert_eq!(h.s.pending_streams(), vec![], "it went ahead");
    assert_eq!(h.s.outbox_total(), 10_000);
}
