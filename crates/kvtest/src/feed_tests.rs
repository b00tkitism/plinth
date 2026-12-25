//! The feed kvtest writes at slices: exact, deterministic, switchable,
//! carried by snapshots and written at every closing step.

use std::collections::BTreeMap;

use plinth_core::cmd::{CoreCmd, MoveCmd, Slice};
use plinth_core::config::GroupTune;
use plinth_core::{DcId, GroupId, KeyAt, LogIndex, LogTime, MapEpoch, MoveUnit, VShardId};
use plinth_state::feed::{next_frame, put_wire_record, FeedHead, REC_FEED};
use plinth_state::{Effects, FileWrite};

use super::*;

const DC: DcId = DcId(1);
const G: GroupId = GroupId(1);

struct H {
    s: State,
    index: u64,
    /// Every segment write so far, by path.
    files: BTreeMap<String, Vec<u8>>,
}

impl H {
    fn new() -> Self {
        Self::of(State::new(G, DC, &Tune::default()), 0)
    }

    fn of(s: State, index: u64) -> Self {
        let mut h = H { s, index, files: BTreeMap::new() };
        if index == 0 {
            let vs = vshards();
            let cmds = vs.iter().map(|v| KvCmd::Core(CoreCmd::Move(MoveCmd::Activate { unit: MoveUnit::VShard(*v), epoch: 1 }))).collect();
            h.apply(cmds);
        }
        h.s.set_map(MapEpoch(1), &vshards());
        h
    }

    fn apply_at(&mut self, term: u64, cmds: Vec<KvCmd>) -> Vec<KvReply> {
        self.index += 1;
        let mut fx: Effects<Kv> = Effects::default();
        self.s.apply(LogIndex(self.index), term, LogTime(1_000 + self.index), &cmds, &mut fx);
        for f in fx.files.drain(..) {
            write(&mut self.files, f);
        }
        fx.results
    }

    fn apply(&mut self, cmds: Vec<KvCmd>) -> Vec<KvReply> {
        self.apply_at(1, cmds)
    }

    fn put(&mut self, id: u64, value: u64) {
        self.apply(vec![KvCmd::Put { key: key(id), value, if_version: None }]);
    }

    fn slice(&mut self, close: bool) {
        self.apply(vec![KvCmd::Core(CoreCmd::Slice(Slice { close }))]);
    }

    /// Every key's state as the group holds it.
    fn applied(&self) -> BTreeMap<Key, (u64, u64, u64, u64)> {
        self.s.sh.units.iter().filter(|(_, u)| u.changes > 0).map(|(k, u)| (k.1, (u.version, u.value, u.balance, u.changes))).collect()
    }
}

fn vshards() -> Vec<VShardId> {
    let mut vs: Vec<VShardId> = (1..=8).map(|i| key(i).vshard()).collect();
    vs.sort();
    vs.dedup();
    vs
}

fn write(files: &mut BTreeMap<String, Vec<u8>>, f: FileWrite) {
    let file = files.entry(f.path).or_default();
    file.truncate(f.offset as usize);
    assert_eq!(file.len() as u64, f.offset, "writes follow each other");
    file.extend_from_slice(&f.bytes);
}

/// Every feed record of every segment, in segment order, with its states.
fn feed(files: &BTreeMap<String, Vec<u8>>) -> Vec<(FeedHead, Vec<KvState>)> {
    let mut out = Vec::new();
    for bytes in files.values() {
        let mut at = 0;
        while let Some(frame) = next_frame(bytes, at) {
            let frame = frame.unwrap();
            if frame.payload.first() == Some(&REC_FEED) {
                // As a reader is sent it: attachments from the file.
                let (mut wire, mut holes) = (Vec::new(), Vec::new());
                let span = (at as u64, (at + frame.frame.len()) as u64);
                let in_file = |o: u64, l: u32| bytes.get(o as usize..o as usize + l as usize);
                let head = put_wire_record(&mut wire, frame.payload, (GroupId(1), LogIndex(1)), span, in_file, &mut holes).unwrap();
                assert!(holes.is_empty(), "every attachment is in its file");
                let rec = plinth_wire::FeedRecordRef::parse(&wire).unwrap();
                let states = rec
                    .items()
                    .map(|i| {
                        let attached: Vec<&[u8]> = i.attached().collect();
                        KvState::from_entry(i.bytes, &attached).unwrap()
                    })
                    .collect();
                out.push((head, states));
            }
            at += frame.frame.len();
        }
    }
    out
}

/// The newest state of each key in the feed (highest `changes`).
fn newest(feed: &[(FeedHead, Vec<KvState>)]) -> BTreeMap<Key, (u64, u64, u64, u64)> {
    let mut out: BTreeMap<Key, (u64, u64, u64, u64)> = BTreeMap::new();
    for s in feed.iter().flat_map(|(_, s)| s) {
        let e = out.entry(s.key).or_insert((0, 0, 0, 0));
        if s.changes > e.3 {
            *e = (s.version, s.value, s.balance, s.changes);
        }
    }
    out
}

fn some_work(h: &mut H) {
    h.put(1, 10);
    h.put(2, 20);
    h.put(1, 11);
    // A debit of key 2 to key 3 in this group: the credit stays in the
    // outbox (no stream runs here), the debit is a change.
    h.put(3, 30);
    h.apply(vec![KvCmd::Debit { from: key(2), to: KeyAt { key: key(3), dc: DC }, group: Some(G), amount: 7 }]);
    // A conflict changes nothing.
    h.apply(vec![KvCmd::Put { key: key(1), value: 99, if_version: Some(1) }]);
}

#[test]
fn the_feed_holds_every_change_and_ends_at_the_applied_state() {
    let mut h = H::new();
    some_work(&mut h);
    assert!(h.s.eng.slice_pending(&h.s.sh).0);
    h.slice(false);
    let fed = feed(&h.files);
    assert_eq!(fed.len(), 1, "one record per step");
    let changes: Vec<(u64, u64)> = fed[0].1.iter().map(|s| (s.key.id, s.changes)).collect();
    let k = |i: u64| key(i).id;
    assert_eq!(changes, vec![(k(1), 1), (k(2), 1), (k(1), 2), (k(3), 1), (k(2), 2)], "apply order, the conflict left out");
    assert_eq!(newest(&fed), h.applied());
    assert_eq!(fed[0].0, FeedHead { index: LogIndex(h.index), term: 1, closing: false, entries: 5 });
    assert!(!h.s.eng.slice_pending(&h.s.sh).0, "the slice took every state");
}

/// Sim seed 721706905: a batch closed the open segment, and a later command of
/// it closed the next one, with a change made between the two. Both segments
/// ended with a record of the same log entry, so when a store lost the second
/// nothing told a reader of the first: the segment after it names the entry
/// before it, which the reader had read. The second close waits for the next
/// batch instead, as a segment under a name used before does.
#[test]
fn no_two_segments_hold_records_of_one_log_entry() {
    let mut h = H::new();
    h.put(1, 10);
    h.slice(false);
    h.put(2, 20);
    let freeze = |id: u64| KvCmd::Core(CoreCmd::Move(MoveCmd::Freeze { unit: MoveUnit::VShard(key(id).vshard()), epoch: 2 }));
    assert_ne!(key(1).vshard(), key(2).vshard());
    let put = KvCmd::Put { key: key(2), value: 21, if_version: None };
    let got = h.apply(vec![freeze(1), put, freeze(2)]);
    assert!(matches!(got[..], [KvReply::Done { .. }, KvReply::Done { .. }, KvReply::Err(CoreError::RetryLater { .. })]), "{got:?}");
    let got = h.apply(vec![freeze(2)]);
    assert!(matches!(got[..], [KvReply::Done { .. }]), "{got:?}");
    let marks: Vec<Vec<u64>> = h.files.values().map(|f| feed(&BTreeMap::from([(String::new(), f.clone())])).iter().map(|(head, _)| head.index.0).collect()).collect();
    assert_eq!(marks.len(), 2, "{marks:?}");
    assert!(marks[0].last() < marks[1].first(), "a reader of the first segment misses the second by its record's entry: {marks:?}");
    assert_eq!(newest(&feed(&h.files)), h.applied());
}

/// With the feed off a segment may still be opened, for the outbox, and is
/// named after its batch: one opened and closed in a batch, the next one waits
/// for the batch after it, or both would have one name.
#[test]
fn a_batch_opens_one_segment_with_the_feed_off_too() {
    let mut h = H::new();
    h.put(1, 10);
    h.apply(vec![KvCmd::Core(CoreCmd::SetGroupTune(GroupTune { feed: false, outbox_ram_cap: 1, ..GroupTune::default() }))]);
    let close = || KvCmd::Core(CoreCmd::Slice(Slice { close: true }));
    let send = || KvCmd::Debit { from: key(1), to: KeyAt { key: key(900), dc: DcId(2) }, group: None, amount: 1 };
    h.apply(vec![send(), send(), close(), send(), send(), close()]);
    assert_eq!((h.files.len(), h.s.sh.outbox.tally.over_cap()), (1, true), "the second two wait");
    h.apply(vec![close()]);
    assert_eq!((h.files.len(), h.s.sh.outbox.tally.over_cap()), (2, false));
}

/// A group whose slices stop after one byte of units (a group setting:
/// every replica cuts at the same place).
fn one_byte_steps() -> H {
    let mut h = H::new();
    h.apply(vec![KvCmd::Core(CoreCmd::SetGroupTune(GroupTune { slice_step_bytes: 1, ..GroupTune::default() }))]);
    h
}

/// States in every feed record so far.
fn fed_states(h: &H) -> usize {
    feed(&h.files).iter().map(|(_, states)| states.len()).sum()
}

#[test]
fn a_slice_stops_at_its_step_budget_and_the_next_is_due_at_once() {
    // A budget of one byte: each slice takes one state.
    let mut h = one_byte_steps();
    some_work(&mut h);
    h.slice(false);
    assert_eq!(fed_states(&h), 1, "the step stopped after one state");
    assert!(h.s.slice_more(), "states still wait");
    let at = LogTime(1_000 + h.index);
    assert!(h.s.due_slice(at, false).is_some(), "the next slice is due at once, not after slice_ms");
    for _ in 0..4 {
        h.slice(false);
    }
    assert_eq!(fed_states(&h), 5, "the next slices wrote the rest, one each");
    assert!(!h.s.slice_more(), "nothing waits");
    assert!(h.s.due_slice(LogTime(1_000 + h.index), false).is_none(), "and none is due before slice_ms");
    assert_eq!(newest(&feed(&h.files)), h.applied());
}

#[test]
fn a_pass_with_nothing_left_still_gets_the_slice_that_ends_it() {
    let mut h = one_byte_steps();
    some_work(&mut h);
    h.slice(false);
    assert!(h.s.slice_more());
    // What waited is gone, as when its units moved away.
    h.s.eng.fed.clear();
    assert!(h.s.due_slice(LogTime(1_000 + h.index), false).is_some(), "the pass must end, or no snapshot begins");
    h.slice(false);
    assert!(!h.s.slice_more());
}

#[test]
fn no_snapshot_begins_inside_a_slice_pass() {
    let mut h = one_byte_steps();
    some_work(&mut h);
    h.slice(false);
    // The segment closed in the middle of the pass, as one at its size cap.
    h.s.sh.seg = None;
    let refused = h.s.snapshot_begin().unwrap_err();
    assert!(refused.contains("slice pass"), "{refused}");
    h.slice(true);
    assert!(h.s.snapshot_begin().is_ok(), "the closing slice ended the pass");
}

/// A segment is named by its batch. A second closing slice in the batch that
/// closed one would write another file under that name, over the first: it
/// waits for the next batch instead.
#[test]
fn a_batch_never_writes_two_segments_under_its_name() {
    let mut h = H::new();
    let put = |id| KvCmd::Put { key: key(id), value: id, if_version: None };
    let close = || KvCmd::Core(CoreCmd::Slice(Slice { close: true }));
    h.apply(vec![put(1), close(), put(2), close()]);
    assert_eq!((h.files.len(), fed_states(&h)), (1, 1), "the second slice wrote");
    assert!(h.s.eng.slice_pending(&h.s.sh).0, "what it left is still due");
    h.slice(true);
    assert_eq!(newest(&feed(&h.files)), h.applied());
}

#[test]
fn a_closing_slice_writes_everything_past_the_step_budget() {
    let mut h = one_byte_steps();
    some_work(&mut h);
    h.slice(true);
    assert_eq!(fed_states(&h), 5, "a closing slice is not cut");
    assert!(!h.s.slice_more());
    assert!(!h.s.eng.slice_pending(&h.s.sh).0);
}

#[test]
fn a_step_without_changes_writes_nothing_and_a_close_without_them_a_closing_mark() {
    let mut h = H::new();
    h.put(1, 1);
    h.slice(false);
    let before = h.files.clone();
    h.slice(false);
    assert_eq!(h.files, before, "nothing pending: nothing written");
    // A close with nothing pending writes its mark, then the trailer.
    h.slice(true);
    let fed = feed(&h.files);
    assert_eq!(fed.len(), 2);
    assert_eq!((fed[1].0.index, fed[1].0.closing, fed[1].1.len()), (LogIndex(h.index), true, 0));
    assert!(plinth_state::segment::closed(h.files.values().next().unwrap()).is_some());
}

#[test]
fn the_record_names_the_entry_term_and_marks_closing_steps() {
    let mut h = H::new();
    h.put(1, 1);
    h.apply_at(7, vec![KvCmd::Core(CoreCmd::Slice(Slice { close: true }))]);
    let fed = feed(&h.files);
    assert_eq!(fed[0].0, FeedHead { index: LogIndex(h.index), term: 7, closing: true, entries: 1 });
    assert!(plinth_state::segment::closed(h.files.values().next().unwrap()).is_some(), "the trailer follows the feed record");
}

#[test]
fn a_freeze_writes_the_waiting_states_as_a_closing_step() {
    for unit in [MoveUnit::VShard(key(1).vshard()), MoveUnit::Key(key(1))] {
        let mut h = H::new();
        h.put(1, 5);
        let r = h.apply(vec![KvCmd::Core(CoreCmd::Move(MoveCmd::Freeze { unit, epoch: 2 }))]);
        assert_eq!(r, vec![KvReply::Done { version: 0 }], "{unit:?}");
        let fed = feed(&h.files);
        assert_eq!(fed.len(), 1, "{unit:?}");
        assert!(fed[0].0.closing);
        assert_eq!(newest(&fed), h.applied());
    }
}

#[test]
fn the_switch_off_writes_no_feed_and_snapshots_keep_it() {
    let mut h = H::new();
    let off = GroupTune { feed: false, ..GroupTune::default() };
    assert_eq!(h.apply(vec![KvCmd::Core(CoreCmd::SetGroupTune(off))]), vec![KvReply::Done { version: 0 }]);
    h.put(1, 1);
    assert!(!h.s.eng.slice_pending(&h.s.sh).0, "no state kept while off");
    h.slice(false);
    assert!(feed(&h.files).is_empty());
    let (file, side) = snapshot(&mut h);
    let s = load(&[&file, &side], h.s.applied());
    assert!(!s.group_tune().feed, "the switch is group state");
    // Back on: the next change is fed again.
    h.apply(vec![KvCmd::Core(CoreCmd::SetGroupTune(GroupTune::default()))]);
    h.put(2, 2);
    h.slice(false);
    assert_eq!(feed(&h.files).len(), 1);
}

#[test]
fn states_switched_off_before_their_slice_are_dropped() {
    let mut h = H::new();
    h.put(1, 1);
    h.apply(vec![KvCmd::Core(CoreCmd::SetGroupTune(GroupTune { feed: false, ..GroupTune::default() }))]);
    h.slice(false);
    assert!(feed(&h.files).is_empty());
    assert!(!h.s.eng.slice_pending(&h.s.sh).0);
}

fn snapshot(h: &mut H) -> (Vec<u8>, Vec<u8>) {
    h.s.snapshot_whole();
    h.s.snapshot_begin().unwrap();
    let mut file = Vec::new();
    while let Some(chunk) = h.s.snapshot_next(1 << 20) {
        file.extend_from_slice(&chunk);
    }
    Kv::side_begin(&mut h.s);
    let side = Kv::side_next(&mut h.s, 1 << 20).unwrap();
    (file, side)
}

fn load(files: &[&[u8]], at: LogIndex) -> State {
    let mut s = State::new(G, DC, &Tune::default());
    for f in files {
        s.restore_chunk(f).unwrap();
    }
    s.restore_finish(at).unwrap();
    s
}

/// A replay from a snapshot taken while states waited writes the same
/// segment bytes, feed records included, as the first run.
#[test]
fn a_replay_from_a_snapshot_writes_the_same_feed_bytes() {
    let mut h = H::new();
    h.put(5, 50);
    h.slice(true);
    some_work(&mut h);
    assert!(h.s.eng.slice_pending(&h.s.sh).0, "states wait at the snapshot");
    let (file, side) = snapshot(&mut h);
    let at = h.s.applied();
    let first_files = h.files.clone();
    let later = |h: &mut H| {
        h.put(4, 40);
        h.slice(false);
        h.put(1, 12);
        h.apply_at(2, vec![KvCmd::Core(CoreCmd::Slice(Slice { close: true }))]);
    };
    later(&mut h);
    let mut r = H::of(load(&[&file, &side], at), at.0);
    r.files = first_files;
    later(&mut r);
    assert_eq!(r.files, h.files, "the same bytes at the same offsets");
    assert_eq!(newest(&feed(&r.files)), r.applied());
    assert_eq!(r.applied(), h.applied());
}

#[test]
fn the_side_part_carries_the_waiting_states_and_refuses_a_bad_count() {
    let mut h = H::new();
    h.put(1, 1);
    h.put(2, 2);
    let (file, side) = snapshot(&mut h);
    assert!(<Kv as plinth_core::engine::EngineFiles>::verify_side(&mut &side[..]).is_ok());
    let s = load(&[&file, &side], h.s.applied());
    assert_eq!(s.eng.fed, h.s.eng.fed);
    // A part whose end counts another number of states is refused.
    let mut bad = side.clone();
    let n = bad.len();
    bad[n - 8..].copy_from_slice(&5u64.to_le_bytes());
    let fixed = plinth_state::fuzz::fix_crcs(&bad);
    assert!(<Kv as plinth_core::engine::EngineFiles>::verify_side(&mut &fixed[..]).is_err());
    let mut s = State::new(G, DC, &Tune::default());
    s.restore_chunk(&file).unwrap();
    assert!(s.restore_chunk(&fixed).is_err());
}

/// A restored group's history begins with its old group's, up to the
/// restore point, and survives the new group's own snapshots.
#[test]
fn a_restored_group_keeps_its_old_groups_history() {
    use plinth_core::feed::{FeedMark, FeedPos};
    use plinth_state::feed::FeedCheck;
    const NEW: GroupId = GroupId(9);
    let mut h = H::new();
    h.put(1, 1);
    h.apply_at(3, vec![KvCmd::Core(CoreCmd::Slice(Slice { close: true }))]);
    let (base, side) = snapshot(&mut h);
    let at = h.s.applied();
    let from = plinth_core::feed::RestoredFrom { group: G, at, end: h.s.last_fed() };
    let mut moved = Vec::new();
    plinth_state::snapfile::regroup(&mut &base[..], NEW, &[], &mut moved).unwrap();
    let mut s = State::new(NEW, DC, &Tune::default());
    s.restore_chunk(&moved).unwrap();
    s.restore_chunk(&side).unwrap();
    s.restore_finish(at).unwrap();
    let hist = &s.sh.feed_history;
    assert_eq!(hist.restored(), &[from]);
    let old = |index: LogIndex, term| FeedPos { group: G, seg: LogIndex(1), offset: 0, last: FeedMark { index, term } };
    assert_eq!(hist.check(NEW, at, &old(at, 3)), FeedCheck::Holds);
    assert_eq!(hist.check(NEW, at, &old(LogIndex(at.0 + 1), 3)), FeedCheck::Lost);
    // The new group's own snapshot keeps the history.
    let mut r = H { s, index: at.0, files: BTreeMap::new() };
    r.s.set_map(MapEpoch(1), &vshards());
    r.put(2, 2);
    let (whole, side2) = snapshot(&mut r);
    let mut t = State::new(NEW, DC, &Tune::default());
    t.restore_chunk(&whole).unwrap();
    t.restore_chunk(&side2).unwrap();
    t.restore_finish(r.s.applied()).unwrap();
    assert_eq!(t.sh.feed_history, r.s.sh.feed_history);
    assert_eq!(t.sh.feed_history.restored(), &[from]);
}

/// What the header of segment `seg` of group `g` says of those before it.
fn before(h: &H, g: GroupId, seg: LogIndex) -> plinth_core::feed::FeedPos {
    let file = &h.files[&plinth_state::warm::segment_path(g, seg)];
    let header = next_frame(file, 0).unwrap().unwrap();
    plinth_state::warm::fed_before(header.payload).expect("a segment header")
}

/// The position after the last feed record in segment `seg` of `G`.
fn end_of(h: &H, seg: LogIndex) -> plinth_core::feed::FeedPos {
    use plinth_core::feed::{FeedMark, FeedPos};
    let file = &h.files[&plinth_state::warm::segment_path(G, seg)];
    let (mut at, mut end) = (0, None);
    while let Some(Ok(f)) = next_frame(file, at) {
        at += f.frame.len();
        if let Ok(r) = plinth_state::feed::feed_head(f.payload) {
            end = Some(FeedPos { group: G, seg, offset: at as u64, last: FeedMark { index: r.index, term: r.term } });
        }
    }
    end.expect("a feed record")
}

/// Each segment's header tells where the last feed record or mark before it
/// ends, also across a restart from a snapshot and, for a restored group's
/// first, in the group it was restored from.
#[test]
fn a_segment_tells_of_the_one_before_it() {
    use plinth_core::feed::{FeedMark, FeedPos};
    const NEW: GroupId = GroupId(9);
    let mut h = H::new();
    assert_eq!(h.s.last_fed(), FeedPos::default());
    // The first segment: two steps, the second (term 2) closes it.
    h.put(1, 1);
    h.slice(false);
    let first = h.s.applied();
    assert_eq!(before(&h, G, first), FeedPos::default(), "nothing before the first");
    assert_eq!(h.s.last_fed(), end_of(&h, first));
    h.put(1, 2);
    h.apply_at(2, vec![KvCmd::Core(CoreCmd::Slice(Slice { close: true }))]);
    let end = end_of(&h, first);
    assert_eq!(end.last, FeedMark { index: h.s.applied(), term: 2 }, "the closing step's");
    assert_eq!(h.s.last_fed(), end);
    // The second, by the group and by a replica started from its snapshot.
    let (whole, side) = snapshot(&mut h);
    let mut again = H::of(load(&[&whole, &side], h.s.applied()), h.index);
    for h in [&mut h, &mut again] {
        h.put(2, 3);
        h.slice(true);
        let second = h.s.applied();
        assert_eq!(before(h, G, second), end);
        assert_eq!(h.s.newest_opened(), Some((second, end)));
        let file = &h.files[&plinth_state::warm::segment_path(G, second)];
        use plinth_state::warm::{follows, SEG_HEAD_BYTES};
        let head = &file[..SEG_HEAD_BYTES.min(file.len())];
        assert!(follows(head, end.last.index) && !follows(head, LogIndex(end.last.index.0 - 1)), "nothing between, a record between");
        assert!(!follows(&head[..20], end.last.index) && !follows(&[0; 64], end.last.index), "cut or not written: not known");
    }
    assert_eq!(h.s.last_fed(), again.s.last_fed());
    let last = h.s.last_fed();
    assert_eq!(last, end_of(&h, h.s.applied()));
    // A group restored from it.
    let (base, side) = snapshot(&mut h);
    let mut moved = Vec::new();
    plinth_state::snapfile::regroup(&mut &base[..], NEW, &[], &mut moved).unwrap();
    let mut s = State::new(NEW, DC, &Tune::default());
    s.restore_chunk(&moved).unwrap();
    s.restore_chunk(&side).unwrap();
    s.restore_finish(h.s.applied()).unwrap();
    let mut r = H { s, index: h.index, files: BTreeMap::new() };
    r.s.set_map(MapEpoch(1), &vshards());
    r.put(3, 4);
    r.slice(true);
    assert_eq!(before(&r, NEW, r.s.applied()), last);
}
