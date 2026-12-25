//! Unit tests of the kv engine: every apply branch, the delivery protocol,
//! the encodings and the side part.

use std::collections::BTreeMap;

use plinth_core::cmd::{CoreCmd, CursorCmd, DeliveryAck, IndexMerge, MoveCmd, ObjectRef, Slice, StreamEpoch};
use plinth_core::engine::{CoreError, Engine, EngineFiles, ReplyClass, Route, StreamEntry};
use plinth_core::request::CoreRequest;
use plinth_core::{KeyAt, DcId, DirEpoch, GroupId, LeftKey, LogIndex, LogTime, MapEpoch, MoveUnit, restored_epoch, SourceEpoch, StreamKey, StreamSeq, VShardId};
use plinth_state::hooks::LeaderEngine;
use plinth_state::{Effects, Prepared, PreparedDelivery, Queried};
use plinth_wire::Wire;

use super::*;

const DC: DcId = DcId(1);
const G: GroupId = GroupId(1);
const OTHER: GroupId = GroupId(2);
/// `OTHER` restored.
const RESTORED: GroupId = GroupId(9);

struct H {
    s: State,
    index: u64,
}

impl H {
    /// Group `G` serving every vshard of keys 1..=8.
    fn new() -> Self {
        Self::of(G, DC)
    }

    /// Group `group` of `dc` serving every vshard of keys 1..=8.
    fn of(group: GroupId, dc: DcId) -> Self {
        let mut h = H { s: State::new(group, dc, &Tune::default()), index: 0 };
        let mut vs: Vec<VShardId> = (1..=8).map(|i| key(i).vshard()).collect();
        vs.sort();
        vs.dedup();
        let cmds: Vec<KvCmd> = vs.iter().map(|v| KvCmd::Core(CoreCmd::Move(MoveCmd::Activate { unit: MoveUnit::VShard(*v), epoch: 1 }))).collect();
        h.apply(cmds);
        h.s.set_map(MapEpoch(1), &vs);
        h
    }

    fn apply(&mut self, cmds: Vec<KvCmd>) -> Effects<Kv> {
        self.index += 1;
        let mut fx = Effects::default();
        self.s.apply(LogIndex(self.index), 1, LogTime(1_000 + self.index), &cmds, &mut fx);
        fx
    }

    /// The log time goes on by `ms`.
    fn later(&mut self, ms: u64) {
        self.index += ms;
        self.s.apply(LogIndex(self.index), 1, LogTime(1_000 + self.index), &[], &mut Effects::default());
    }

    fn one(&mut self, cmd: KvCmd) -> (KvReply, Effects<Kv>) {
        let mut fx = self.apply(vec![cmd]);
        (fx.results.remove(0), fx)
    }

    fn get_key(&self, k: Key) -> KvReply {
        match Kv::query(&self.s, &KvRequest::Get { key: k }) {
            Queried::Reply(r) => r,
            _ => panic!("a get answers at once"),
        }
    }

    fn get(&self, id: u64) -> KvReply {
        self.get_key(key(id))
    }

    fn put(&mut self, id: u64, value: u64, if_version: Option<u64>) -> KvReply {
        self.one(KvCmd::Put { key: key(id), value, if_version }).0
    }

    /// A key whose vshard this group does not serve.
    fn far(&self) -> Key {
        (1..).map(key).find(|k| !self.s.sh.vshards.contains_key(&k.vshard())).unwrap()
    }
}

fn inbound() -> StreamKey {
    StreamKey { src_dc: DC, src_group: OTHER, dst_dc: DC, dst_group: G }
}

/// A delivery command's fields, to vary one at a time.
struct D {
    stream: StreamKey,
    seq: u64,
    key: Key,
    item: KvItem,
    unblocks: bool,
    acked: u64,
    unresolved: bool,
    /// The group of a credit's sender, as the leader's map names it.
    back: Option<GroupId>,
}

impl D {
    fn cmd(self) -> KvCmd {
        let D { stream, seq, key, item, unblocks, acked, unresolved, back } = self;
        KvCmd::Deliver { stream, seq: StreamSeq(seq), key, item, unblocks, acked: StreamSeq(acked), unresolved, back }
    }
}

/// A credit of `amount` to key `to`, entry `seq` of the inbound stream.
fn d(seq: u64, to: u64, amount: u64) -> D {
    let item = KvItem::Credit { from: KeyAt { key: key(100), dc: DC }, amount };
    D { stream: inbound(), seq, key: key(to), item, unblocks: false, acked: 0, unresolved: false, back: Some(OTHER) }
}

fn credit(seq: u64, to: u64, amount: u64) -> KvCmd {
    d(seq, to, amount).cmd()
}

fn applied(h: &H) -> u64 {
    h.s.sh.outbox.streams.inbound.get(&inbound()).map_or(0, |s| s.applied.0)
}

fn value(version: u64, value: u64, balance: u64) -> KvReply {
    KvReply::Value { version, value, balance }
}

#[test]
fn puts_count_versions_and_check_if_version() {
    let mut h = H::new();
    assert_eq!(h.get(1), value(0, 0, 0));
    assert_eq!(h.put(1, 7, Some(1)), KvReply::Conflict { version: 0 });
    assert_eq!(h.get(1), value(0, 0, 0), "a refused put creates nothing");
    assert_eq!(h.put(1, 7, Some(0)), KvReply::Done { version: 1 });
    assert_eq!(h.put(1, 8, None), KvReply::Done { version: 2 });
    assert_eq!(h.put(1, 9, Some(1)), KvReply::Conflict { version: 2 });
    assert_eq!(h.get(1), value(2, 8, INITIAL_BALANCE));
}

#[test]
fn a_debit_queues_its_credit_and_refuses_what_it_cannot() {
    let mut h = H::new();
    let to = KeyAt { key: key(2), dc: DC };
    let debit = |amount| KvCmd::Debit { from: key(1), to, group: Some(G), amount };
    assert_eq!(h.one(debit(5)).0, KvReply::Err(CoreError::NotFound));
    h.put(1, 1, None);
    assert_eq!(h.one(debit(INITIAL_BALANCE + 1)).0, KvReply::Err(CoreError::Invalid("balance too low".into())));
    let (r, fx) = h.one(debit(30));
    assert_eq!(r, KvReply::Done { version: 1 });
    assert_eq!(fx.outbox.len(), 1);
    assert_eq!(h.get(1), value(1, 1, INITIAL_BALANCE - 30));
}

#[test]
fn a_credit_adds_to_a_key_and_comes_back_from_a_missing_one() {
    let mut h = H::new();
    h.put(2, 1, None);
    let (r, fx) = h.one(credit(1, 2, 5));
    assert_eq!(r, KvReply::Done { version: 1 });
    assert!(fx.outbox.is_empty());
    assert_eq!(fx.applied, vec![(inbound(), StreamSeq(1))]);
    assert_eq!(h.get(2), value(1, 1, INITIAL_BALANCE + 5));
    // Key 3 does not exist: the credit goes back as a refund, to the group
    // its sender is in.
    let (r, fx) = h.one(credit(2, 3, 7));
    assert_eq!(r, KvReply::Done { version: 0 });
    assert_eq!(h.get(3), value(0, 0, 0));
    let (stream, seq) = fx.outbox[0];
    assert_eq!((stream.dst_dc, stream.dst_group), (DC, OTHER));
    let sent: Vec<_> = h.s.outbox_from(stream, seq, 1).into_iter().map(|e| (e.key, e.item)).collect();
    assert_eq!(sent, vec![(key(100), KvItem::Refund { amount: 7 })]);
    // While the leader cannot name that one, the refund waits here.
    let (_, fx) = h.one(D { back: None, ..d(3, 3, 7) }.cmd());
    assert!(fx.outbox.is_empty() && h.s.outbox_total() == 2);
}

#[test]
fn a_credit_to_a_blank_unit_comes_back_too() {
    let mut h = H::new();
    // A key never put may still have a unit (a move or freeze makes one).
    h.s.sh.units.insert(bkey(key(3)), KvUnit::created());
    let (_, fx) = h.one(credit(1, 3, 7));
    assert_eq!(h.get(3), value(0, 0, 0));
    assert_eq!(fx.outbox.len(), 1, "the credit went back as a refund");
}

#[test]
fn the_first_put_on_a_blank_unit_creates_the_key() {
    let mut h = H::new();
    h.s.sh.units.insert(bkey(key(3)), KvUnit::created());
    assert_eq!(h.put(3, 5, Some(0)), KvReply::Done { version: 1 });
    assert_eq!(h.get(3), value(1, 5, INITIAL_BALANCE));
}

#[test]
fn a_refund_adds_back() {
    let mut h = H::new();
    h.put(4, 1, None);
    let refund = D { key: key(4), item: KvItem::Refund { amount: 9 }, ..d(1, 4, 0) }.cmd();
    let (_, fx) = h.one(refund);
    assert!(fx.outbox.is_empty(), "a refund is never sent back again");
    assert_eq!(h.get(4), value(1, 1, INITIAL_BALANCE + 9));
}

#[test]
fn deliveries_skip_duplicates_and_refuse_gaps() {
    let mut h = H::new();
    h.put(2, 1, None);
    h.one(credit(1, 2, 5));
    assert_eq!(h.one(credit(1, 2, 5)).0, KvReply::Done { version: 0 }, "a duplicate is skipped");
    assert_eq!(h.one(credit(3, 2, 5)).0, KvReply::Err(CoreError::Invalid("delivery out of order".into())));
    assert_eq!(applied(&h), 1);
    assert_eq!(h.get(2), value(1, 1, INITIAL_BALANCE + 5));
    let wrong = D { stream: StreamKey { dst_group: OTHER, ..inbound() }, ..d(2, 2, 5) }.cmd();
    assert_eq!(h.one(wrong).0, KvReply::Err(CoreError::Invalid("stream into another group".into())));
}

/// A stamp of `value` to key `to`, entry `seq` of the inbound stream.
fn stamp(seq: u64, to: u64, value: u64) -> KvCmd {
    D { item: KvItem::Stamp { value }, ..d(seq, to, 0) }.cmd()
}

fn skip(first: u64, last: u64, acked: u64) -> KvCmd {
    KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Skip { stream: inbound(), first: StreamSeq(first), last: StreamSeq(last), acked: StreamSeq(acked) }))
}

/// Only stamps have a merge key, all the same one; a stamp sets an
/// existing key's value (its version and balance stay) and a missing
/// key drops it.
#[test]
fn a_stamp_sets_an_existing_keys_value_and_merges() {
    use plinth_core::engine::Item;
    assert_eq!(KvItem::Stamp { value: 1 }.merge_key(), Some(0));
    assert_eq!(KvItem::Stamp { value: 2 }.merge_key(), Some(0));
    assert_eq!(KvItem::Refund { amount: 1 }.merge_key(), None);
    assert_eq!(KvItem::Credit { from: KeyAt { key: key(1), dc: DC }, amount: 1 }.merge_key(), None);
    let mut h = H::new();
    h.put(2, 1, None);
    let (r, fx) = h.one(stamp(1, 2, 9));
    assert_eq!(r, KvReply::Done { version: 1 });
    assert!(fx.outbox.is_empty());
    assert_eq!(h.get(2), value(1, 9, INITIAL_BALANCE));
    let (r, fx) = h.one(stamp(2, 3, 9));
    assert_eq!((r, fx.outbox.len()), (KvReply::Done { version: 0 }, 0), "a missing key drops it, nothing goes back");
    assert_eq!((h.get(3), applied(&h)), (value(0, 0, 0), 2));
}

/// The bounced entries of one acknowledgement are cut at a size. The source
/// records what it got and names that mark: the next acknowledgement goes on
/// behind it, though nothing new applies here meanwhile.
#[test]
fn an_acknowledgement_cut_at_its_size_goes_on_with_the_next_one() {
    let mut h = H::new();
    for seq in 1..=3 {
        h.one(D { unresolved: true, ..d(seq, 3, 1) }.cmd());
    }
    let (mut recorded, mut got) = (StreamSeq(0), Vec::new());
    for _ in 0..3 {
        let (mark, bounced) = h.s.inbound_ack(inbound(), recorded, 1);
        got.push((mark.0, bounced.iter().map(|e| e.seq.0).collect::<Vec<_>>()));
        recorded = mark;
    }
    assert_eq!(got, vec![(1, vec![1]), (2, vec![2]), (3, vec![3])]);
    assert_eq!(h.s.inbound_ack(inbound(), recorded, 1), (StreamSeq(3), vec![]), "all recorded");
    assert_eq!(h.s.inbound_ack(inbound(), StreamSeq(1), usize::MAX).1.len(), 2);
}

/// How long a bounced entry stays at least once its source recorded it.
const KEPT_MS: u64 = 10 * 60_000;

/// The sequences of the bounced entries kept on the inbound stream.
fn kept(h: &H) -> Vec<u64> {
    h.s.sh.outbox.streams.inbound[&inbound()].bounced.iter().map(|e| e.seq.0).collect()
}

/// A source records that an entry bounced, and is then restored from a
/// snapshot that has the entry on its stream still. It names the lower mark
/// and gets the entry back: it holds no other copy of it.
#[test]
fn a_restored_source_gets_the_bounced_entries_back_it_had_recorded() {
    let mut h = H::new();
    h.put(2, 1, None);
    h.one(credit(1, 2, 1));
    h.one(D { unresolved: true, ..d(2, 3, 5) }.cmd());
    h.one(D { unresolved: true, ..d(3, 4, 5) }.cmd());
    h.one(D { acked: 3, ..d(4, 2, 1) }.cmd());
    assert_eq!(h.s.inbound_ack(inbound(), StreamSeq(3), usize::MAX), (StreamSeq(4), vec![]), "its source has them");
    // The snapshot has entries 2 and 3, and mark 1 as recorded.
    h.one(retarget(OTHER, RESTORED));
    let stream = sk(RESTORED, G);
    h.one(KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Rebase { stream, epoch: restored_epoch(RESTORED), base: Some(StreamSeq(3)) })));
    let (mark, bounced) = h.s.inbound_ack(stream, StreamSeq(1), usize::MAX);
    assert_eq!((mark, bounced.iter().map(|e| e.seq.0).collect::<Vec<_>>()), (StreamSeq(3), vec![2, 3]));
    // It records them one by one: what it has not stays, however long.
    h.one(D { stream, acked: 2, ..d(4, 2, 1) }.cmd());
    h.later(KEPT_MS);
    h.one(D { stream, acked: 2, ..d(5, 2, 1) }.cmd());
    assert_eq!(h.s.inbound_ack(stream, StreamSeq(1), usize::MAX).1.iter().map(|e| e.seq.0).collect::<Vec<_>>(), [3]);
}

/// The source was lost before it stored a snapshot with the record, and its
/// group is restored only much later (no engine of its DC was up). The entries
/// are still here: only a source that lives says that a snapshot has them.
#[test]
fn a_source_restored_long_after_its_loss_gets_the_bounced_entries_back() {
    let mut h = H::new();
    h.put(2, 1, None);
    h.one(credit(1, 2, 1));
    h.one(D { unresolved: true, ..d(2, 3, 5) }.cmd());
    h.one(D { unresolved: true, ..d(3, 3, 5) }.cmd());
    h.one(D { acked: 3, ..d(4, 2, 1) }.cmd());
    h.later(100 * KEPT_MS);
    h.one(slice());
    let mut h = restored_as(&mut h, G);
    h.one(retarget(OTHER, RESTORED));
    let stream = sk(RESTORED, G);
    h.one(KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Rebase { stream, epoch: restored_epoch(RESTORED), base: Some(StreamSeq(3)) })));
    let (mark, bounced) = h.s.inbound_ack(stream, StreamSeq(1), usize::MAX);
    assert_eq!((mark, bounced.iter().map(|e| e.seq.0).collect::<Vec<_>>()), (StreamSeq(3), vec![2, 3]));
}

/// A bounced entry its source recorded stays for a while, then goes with the
/// next entry of the stream. Too many go before that, the oldest first; those
/// the source has not recorded all stay.
#[test]
fn a_recorded_bounce_is_kept_for_a_while_only() {
    let mut h = H::new();
    let bounce = |h: &mut H, seq, acked| {
        h.one(D { unresolved: true, acked, ..d(seq, 3, 5) }.cmd());
    };
    bounce(&mut h, 1, 0);
    h.later(KEPT_MS);
    bounce(&mut h, 2, 0);
    assert_eq!(kept(&h), [1, 2], "not recorded: however long");
    bounce(&mut h, 3, 1);
    h.later(KEPT_MS - 10);
    bounce(&mut h, 4, 3);
    assert_eq!(kept(&h), [1, 2, 3, 4]);
    // It survives a snapshot, and so does the time of 1.
    let mut h = restored_as(&mut h, G);
    h.later(10);
    bounce(&mut h, 5, 4);
    assert_eq!(kept(&h), [2, 3, 4, 5]);
    // 2 to 4 were recorded by then: they go together.
    h.later(KEPT_MS);
    bounce(&mut h, 6, 4);
    bounce(&mut h, 7, 5);
    assert_eq!(kept(&h), [5, 6, 7]);
    // A quiet stream keeps them until its source speaks again: it may be lost.
    let mut quiet = restored_as(&mut h, G);
    quiet.later(KEPT_MS);
    quiet.one(slice());
    assert_eq!(kept(&quiet), [5, 6, 7]);
    bounce(&mut quiet, 8, 5);
    assert_eq!(kept(&quiet), [6, 7, 8]);
    const MOST: u64 = 1_024;
    for seq in 8..=MOST + 7 {
        bounce(&mut h, seq, 5);
    }
    assert_eq!((kept(&h).len() as u64, kept(&h)[0]), (MOST + 2, 6), "none that is not recorded goes");
    bounce(&mut h, MOST + 8, MOST);
    assert_eq!((kept(&h).len() as u64, kept(&h)[0]), (MOST + 1, 8));
}

/// A batch may hold deliveries of thousands of source groups (a data centre
/// comes back and all its leaders send at once): each costs the same, however
/// many there are. The last thing said of a stream is its mark.
#[test]
fn deliveries_of_many_streams_in_one_batch_cost_the_same_each() {
    let of = |group: u64, seq| D { stream: StreamKey { src_group: GroupId(100 + group), ..inbound() }, ..d(seq, 2, 1) }.cmd();
    let mut h = H::new();
    h.put(2, 1, None);
    let mut run = |groups: std::ops::Range<u64>| {
        let cmds: Vec<KvCmd> = groups.clone().map(|g| of(g, 1)).chain(groups.map(|g| of(g, 2))).collect();
        let start = std::time::Instant::now();
        let fx = h.apply(cmds);
        (start.elapsed(), fx.applied)
    };
    const MANY: u64 = 32_768;
    let few: std::time::Duration = (0..MANY / 256).map(|i| run(i * 256..(i + 1) * 256).0).sum();
    let (all_at_once, applied) = run(MANY..2 * MANY);
    let marks: BTreeMap<StreamKey, StreamSeq> = applied.into_iter().collect();
    assert_eq!((marks.len() as u64, marks.values().all(|seq| *seq == StreamSeq(2))), (MANY, true));
    assert!(all_at_once < few * 10, "one batch: {all_at_once:?}, in batches of 256 streams: {few:?}");
}

/// A skip consumes its sequences with no item and no engine call: the
/// mark moves to its last, the leader hears of it (`applied`), a blocked
/// key stays blocked and nothing bounces; the next entry applies after
/// it. One past the mark plus one is refused; one at or below the mark
/// changes nothing; an empty one or one into another group is refused.
/// The bounces the source recorded (up to `acked`) go after a while, as for a
/// delivery.
#[test]
fn a_skip_consumes_its_sequences_without_the_engine() {
    let mut h = H::new();
    h.put(2, 1, None);
    // Entry 1 bounces and blocks key 3.
    h.one(D { unresolved: true, ..d(1, 3, 1) }.cmd());
    let (r, fx) = h.one(skip(2, 4, 0));
    assert_eq!(r, KvReply::Done { version: 0 });
    assert_eq!(fx.applied, vec![(inbound(), StreamSeq(4))]);
    let s = &h.s.sh.outbox.streams.inbound[&inbound()];
    assert_eq!((s.applied, s.bounced.len()), (StreamSeq(4), 1), "nothing bounced");
    assert!(s.blocked.contains_key(&key(3)), "a blocked key stays blocked");
    assert_eq!(h.get(2), value(1, 1, INITIAL_BALANCE), "no engine call");
    h.one(stamp(5, 2, 7));
    assert_eq!((applied(&h), h.get(2)), (5, value(1, 7, INITIAL_BALANCE)));
    let gap = KvReply::Err(CoreError::Invalid("delivery out of order".into()));
    assert_eq!(h.one(skip(7, 7, 0)).0, gap);
    let (r, fx) = h.one(skip(3, 5, 0));
    assert_eq!((r, applied(&h)), (KvReply::Done { version: 0 }, 5), "at or below the mark: nothing");
    assert!(fx.applied.is_empty());
    // Partly below: the rest is consumed.
    h.one(skip(5, 6, 0));
    assert_eq!(applied(&h), 6);
    assert_eq!(h.one(skip(8, 7, 0)).0, KvReply::Err(CoreError::Invalid("empty skip".into())));
    assert_eq!(h.one(skip(0, 7, 0)).0, KvReply::Err(CoreError::Invalid("empty skip".into())));
    let wrong = KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Skip { stream: StreamKey { dst_group: OTHER, ..inbound() }, first: StreamSeq(7), last: StreamSeq(7), acked: StreamSeq(0) }));
    assert_eq!(h.one(wrong).0, KvReply::Err(CoreError::Invalid("stream into another group".into())));
    assert_eq!(applied(&h), 6);
    // The source recorded the bounce of entry 1: it stays for a while, and
    // goes with the first skip after that.
    h.one(skip(7, 7, 1));
    assert_eq!(kept(&h), [1]);
    h.later(KEPT_MS);
    h.one(skip(8, 8, 1));
    assert_eq!(kept(&h), [0; 0]);
    // A skip that opens a stream (its first sequence 1) makes it.
    let fresh = StreamKey { src_group: GroupId(5), ..inbound() };
    h.one(KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Skip { stream: fresh, first: StreamSeq(1), last: StreamSeq(2), acked: StreamSeq(0) })));
    assert_eq!(h.s.inbound_applied(fresh), StreamSeq(2));
}

fn rebase(epoch: SourceEpoch, base: Option<u64>) -> KvCmd {
    KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Rebase { stream: inbound(), epoch, base: base.map(StreamSeq) }))
}

/// A rebase takes the source's epoch and lowers the mark to the base when
/// above it (the source lost a window applied here): renumbered entries
/// then apply, those applied stay. An older or equal epoch, a base at or
/// above the mark, or none, keep the mark; a stream into another group is
/// refused.
#[test]
fn a_rebase_lowers_the_mark_to_the_base_and_renumbered_entries_apply() {
    let mut h = H::new();
    h.put(2, 1, None);
    for seq in 1..=4 {
        h.one(credit(seq, 2, 1));
    }
    // Entry 5 bounces (seen as unresolved): it is in the bounced list.
    h.one(D { unresolved: true, ..d(5, 3, 1) }.cmd());
    assert_eq!((applied(&h), h.s.sh.outbox.streams.inbound[&inbound()].bounced.len()), (5, 1));
    assert_eq!(h.one(rebase(3, Some(9))).0, KvReply::Done { version: 0 });
    assert_eq!((applied(&h), h.s.inbound_epoch(inbound())), (5, 3), "a base above the mark keeps it");
    h.one(rebase(4, None));
    assert_eq!((applied(&h), h.s.inbound_epoch(inbound())), (5, 4), "no base keeps it");
    h.one(rebase(6, Some(2)));
    let s = &h.s.sh.outbox.streams.inbound[&inbound()];
    assert_eq!((s.applied, s.epoch, s.bounced.len()), (StreamSeq(2), 6, 0), "lowered; the bounce above it went");
    h.one(rebase(6, Some(0)));
    h.one(rebase(5, Some(0)));
    assert_eq!((applied(&h), h.s.inbound_epoch(inbound())), (2, 6), "an epoch not above changes nothing");
    // The renumbered entry 3 applies; the four credits before stay.
    h.one(credit(3, 2, 10));
    assert_eq!((applied(&h), h.get(2)), (3, value(1, 1, INITIAL_BALANCE + 14)));
    let wrong = KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Rebase { stream: StreamKey { dst_group: OTHER, ..inbound() }, epoch: 9, base: None }));
    assert!(matches!(h.one(wrong).0, KvReply::Err(CoreError::Invalid(_))));
    // A rebase of a stream not seen yet makes it, at mark 0.
    let fresh = StreamKey { src_group: GroupId(5), ..inbound() };
    h.one(KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Rebase { stream: fresh, epoch: 2, base: Some(StreamSeq(0)) })));
    assert_eq!((h.s.inbound_applied(fresh), h.s.inbound_epoch(fresh)), (StreamSeq(0), 2));
}

/// A raise lifts the mark to the source's recorded one if below it (this
/// group lost a window the source dropped); never lowers it; a stream into
/// another group is refused. The bounces up to it stay for a while, as they do
/// when a delivery names it.
#[test]
fn a_raise_lifts_the_mark_to_the_sources_and_never_lowers_it() {
    let mut h = H::new();
    h.put(2, 1, None);
    h.one(D { unresolved: true, ..d(1, 2, 1) }.cmd());
    h.one(D { unresolved: true, ..d(2, 3, 1) }.cmd());
    let raise = |to| KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Raise { stream: inbound(), applied: StreamSeq(to) }));
    assert_eq!(h.one(raise(1)).0, KvReply::Done { version: 0 });
    assert_eq!((applied(&h), h.s.sh.outbox.streams.inbound[&inbound()].bounced.len()), (2, 2), "below the mark: nothing");
    h.one(raise(4));
    assert_eq!((applied(&h), kept(&h)), (4, vec![1, 2]));
    h.later(KEPT_MS);
    h.one(credit(5, 4, 1));
    assert_eq!((applied(&h), kept(&h)), (5, vec![]), "the next entry applies");
    let wrong = KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Raise { stream: StreamKey { dst_group: OTHER, ..inbound() }, applied: StreamSeq(9) }));
    assert!(matches!(h.one(wrong).0, KvReply::Err(CoreError::Invalid(_))));
}

/// The source's epoch starts with a core command; only an ack of it counts.
#[test]
fn an_ack_of_another_epoch_than_the_sources_changes_nothing() {
    let mut h = H::new();
    h.put(1, 1, None);
    let to = KeyAt { key: key(2), dc: DC };
    h.one(KvCmd::Debit { from: key(1), to, group: Some(OTHER), amount: 1 });
    h.one(KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Start { term: 7 })));
    let stream = StreamKey { src_dc: DC, src_group: G, dst_dc: DC, dst_group: OTHER };
    assert_eq!((h.s.outbox_epoch(), h.s.outbox_bases(stream)), (7, vec![(7, StreamSeq(1))]));
    let ack = |epoch| KvCmd::Ack(DeliveryAck { stream, applied: StreamSeq(1), epoch, bounced: Vec::new(), moved: Vec::new() });
    assert_eq!(h.one(ack(0)).0, KvReply::Done { version: 0 });
    assert_eq!(h.s.outbox_acked(stream), StreamSeq(0), "an ack of an older epoch is ignored");
    h.one(ack(7));
    assert_eq!((h.s.outbox_acked(stream), h.s.outbox_bases(stream)), (StreamSeq(1), vec![]));
}

#[test]
fn an_unresolved_delivery_bounces_and_blocks_its_key_until_the_requeue() {
    let mut h = H::new();
    h.put(2, 1, None);
    h.one(D { unresolved: true, ..d(1, 2, 5) }.cmd());
    let s = &h.s.sh.outbox.streams.inbound[&inbound()];
    assert_eq!((s.applied, s.bounced.len()), (StreamSeq(1), 1));
    assert!(s.blocked.contains_key(&key(2)));
    // Later entries for the key bounce too, until the requeued one.
    h.one(credit(2, 2, 5));
    assert_eq!(h.s.sh.outbox.streams.inbound[&inbound()].bounced.len(), 2);
    assert_eq!(h.get(2), value(1, 1, INITIAL_BALANCE));
    h.one(D { unblocks: true, acked: 2, ..d(3, 2, 5) }.cmd());
    let s = &h.s.sh.outbox.streams.inbound[&inbound()];
    assert!(s.blocked.is_empty());
    assert_eq!(h.get(2), value(1, 1, INITIAL_BALANCE + 5));
}

#[test]
fn a_key_not_served_refuses_writes_and_reads() {
    let mut h = H::new();
    let far = h.far();
    let moved = KvReply::Err(CoreError::Moved { epoch: MapEpoch(1) });
    assert_eq!(h.one(KvCmd::Put { key: far, value: 1, if_version: None }).0, moved);
    let debit = KvCmd::Debit { from: far, to: KeyAt { key: key(1), dc: DC }, group: None, amount: 1 };
    assert_eq!(h.one(debit).0, moved);
    assert_eq!(h.get_key(far), moved);
    // A delivery to it bounces.
    h.one(D { key: far, ..d(1, 1, 5) }.cmd());
    assert_eq!(h.s.sh.outbox.streams.inbound[&inbound()].bounced.len(), 1);
}

#[test]
fn prepare_delivery_tells_commands_gaps_duplicates_and_waits_apart() {
    let mut h = H::new();
    let entry = |seq, k| StreamEntry { seq: StreamSeq(seq), key: key(k), item: KvItem::Refund { amount: 1 }, unblocks: false };
    let is_cmd = |p: &PreparedDelivery<Kv>, wanted: bool| matches!(p, PreparedDelivery::Command(KvCmd::Deliver { unresolved, .. }) if *unresolved == wanted);
    assert!(is_cmd(&h.s.prepare_delivery(inbound(), entry(1, 1)), false));
    assert!(matches!(h.s.prepare_delivery(inbound(), entry(2, 1)), PreparedDelivery::Gap));
    let elsewhere = StreamKey { dst_group: OTHER, ..inbound() };
    assert!(matches!(h.s.prepare_delivery(elsewhere, entry(1, 1)), PreparedDelivery::NotHere));
    h.put(1, 1, None);
    h.one(D { item: KvItem::Refund { amount: 1 }, ..d(1, 1, 0) }.cmd());
    assert!(matches!(h.s.prepare_delivery(inbound(), entry(1, 1)), PreparedDelivery::Duplicate));
    let far = h.far();
    assert!(is_cmd(&h.s.prepare_delivery(inbound(), StreamEntry { key: far, ..entry(2, 1) }), true));
    h.s.sh.loading = true;
    assert!(matches!(h.s.prepare_delivery(inbound(), entry(2, 1)), PreparedDelivery::Later));
}

#[test]
fn prepare_turns_writes_into_commands() {
    let h = H::new();
    let to = KeyAt { key: key(2), dc: DC };
    assert!(matches!(h.s.prepare(KvRequest::Put { key: key(1), value: 3, if_version: None }, LogTime(0)), Prepared::Command(KvCmd::Put { value: 3, .. })));
    assert!(matches!(h.s.prepare(KvRequest::Transfer { from: key(1), to, amount: 2 }, LogTime(0)), Prepared::Command(KvCmd::Debit { group: None, amount: 2, .. })));
    assert!(matches!(h.s.prepare(KvRequest::Get { key: key(1) }, LogTime(0)), Prepared::Reply(KvReply::Err(_))));
    assert_eq!(Kv::write_dests(&KvRequest::Transfer { from: key(1), to, amount: 2 }), &[to]);
    assert!(Kv::write_dests(&KvRequest::Get { key: key(1) }).is_empty());
}

#[test]
fn an_ack_reaches_the_outbox_and_an_index_merge_is_refused() {
    let mut h = H::new();
    h.put(1, 1, None);
    let to = KeyAt { key: key(2), dc: DC };
    let (_, fx) = h.one(KvCmd::Debit { from: key(1), to, group: Some(OTHER), amount: 3 });
    let (stream, seq) = fx.outbox[0];
    let ack = DeliveryAck { stream, applied: seq, epoch: 0, bounced: Vec::new(), moved: Vec::new() };
    assert_eq!(h.one(KvCmd::Ack(ack)).0, KvReply::Done { version: 0 });
    let stranger = DeliveryAck { stream: StreamKey { src_group: OTHER, ..stream }, applied: seq, epoch: 0, bounced: Vec::new(), moved: Vec::new() };
    assert!(matches!(h.one(KvCmd::Ack(stranger)).0, KvReply::Err(CoreError::Invalid(_))));
    assert!(matches!(h.one(KvCmd::Merge(merge())).0, KvReply::Err(CoreError::Invalid(_))));
}

fn merge() -> IndexMerge {
    IndexMerge { merged: ObjectRef { key: "m".into(), len: 1, crc: 2 }, keys: Vec::new() }
}

#[test]
fn routes_costs_and_reply_classes() {
    let to = KeyAt { key: key(2), dc: DC };
    assert_eq!(Kv::route(&KvRequest::Get { key: key(1) }), Route::Key(key(1)));
    let read = KvRequest::Core(plinth_core::request::CoreRequest::ReadLog { group: GroupId(3), after: Default::default(), max_bytes: 10 });
    assert_eq!(Kv::route(&read), Route::Group(GroupId(3)));
    assert_eq!(Kv::route(&KvRequest::Transfer { from: key(1), to, amount: 1 }), Route::Key(key(1)));
    let user = Key { kind: 1, id: 1 };
    assert!(matches!(Kv::route(&KvRequest::Get { key: user }), Route::Invalid(_)));
    assert!(matches!(Kv::route(&KvRequest::Transfer { from: key(1), to: KeyAt { key: user, dc: DC }, amount: 1 }), Route::Invalid(_)));
    assert!(!Kv::cost(&KvRequest::Get { key: key(1) }).write);
    assert!(Kv::cost(&KvRequest::Put { key: key(1), value: 1, if_version: None }).write);
    assert_eq!(Kv::reply_class(&KvReply::Err(CoreError::RetryLater { ms: 4 })), ReplyClass::RetryLater { ms: 4 });
    assert_eq!(Kv::reply_class(&KvReply::Err(CoreError::NotFound)), ReplyClass::Err);
    assert_eq!(Kv::reply_class(&KvReply::Done { version: 1 }), ReplyClass::Ok);
    assert_eq!(Kv::reply_error(&KvReply::Err(CoreError::NotFound)).as_deref(), Some("NotFound"));
    assert_eq!(Kv::reply_error(&KvReply::Done { version: 1 }), None);
    assert_eq!((Kv::kind_name(KV_KIND), Kv::kind_name(1)), (Some("kv"), None));
}

#[test]
fn encodings_round_trip() {
    fn round<T: Wire + PartialEq + std::fmt::Debug>(v: T) {
        let bytes = plinth_wire::to_bytes(&v);
        assert_eq!(plinth_wire::from_bytes::<T>(&bytes).unwrap(), v);
    }
    let to = KeyAt { key: key(2), dc: DC };
    round(KvRequest::Get { key: key(1) });
    round(KvRequest::Put { key: key(1), value: 2, if_version: Some(3) });
    round(KvRequest::Transfer { from: key(1), to, amount: 4 });
    round(KvRequest::Cursor { group: G, op: CursorCmd::Advance { name: "index".into(), index: LogIndex(4) } });
    round(KvRequest::Core(CoreRequest::Subscribe { groups: vec![G], replace: true }));
    for e in [
        CoreError::NotLeader { hint: Some(plinth_core::NodeId(3)) },
        CoreError::NotReady,
        CoreError::Moved { epoch: MapEpoch(2) },
        CoreError::WrongDc,
        CoreError::RetryLater { ms: 5 },
        CoreError::NotFound,
        CoreError::Invalid("x".into()),
        CoreError::NoCopy { leader: plinth_core::NodeId(1), copy: plinth_core::NodeId(2) },
    ] {
        round(KvReply::Err(e));
    }
    round(value(1, 2, 3));
    round(KvReply::Done { version: 1 });
    round(KvReply::Conflict { version: 1 });
    round(KvReply::Subscribed { not_leader: vec![(G, None)] });
    round(KvReply::Log { entries: Vec::new(), last: plinth_core::feed::FeedMark { index: LogIndex(4), term: 2 }, trimmed: true });
    round(KvCmd::Put { key: key(1), value: 2, if_version: None });
    round(KvCmd::Debit { from: key(1), to, group: Some(G), amount: 4 });
    round(credit(1, 2, 3));
    round(D { item: KvItem::Refund { amount: 1 }, unresolved: true, unblocks: true, ..d(1, 2, 3) }.cmd());
    round(D { item: KvItem::Stamp { value: 5 }, ..d(1, 2, 3) }.cmd());
    round(skip(2, 4, 1));
    round(KvCmd::Ack(DeliveryAck { stream: inbound(), applied: StreamSeq(1), epoch: 0, bounced: Vec::new(), moved: Vec::new() }));
    round(KvCmd::Merge(merge()));
    round(KvCmd::Core(CoreCmd::Move(MoveCmd::Activate { unit: MoveUnit::Key(key(1)), epoch: 1 })));
    assert!(plinth_wire::from_bytes::<KvRequest>(&[99]).is_err());
    assert!(plinth_wire::from_bytes::<KvReply>(&[99]).is_err());
    assert!(plinth_wire::from_bytes::<KvCmd>(&[99]).is_err());
    assert!(plinth_wire::from_bytes::<KvItem>(&[99]).is_err());
    assert!(plinth_wire::from_bytes::<KvReply>(&[3, 99]).is_err());
}

#[test]
fn units_and_items_encode_as_the_shell_stores_them() {
    let u = KvUnit { version: 3, value: 4, balance: 5, changes: 8, status: UnitStatus::Frozen, epoch: 6, mode: std::marker::PhantomData };
    let mut out = Vec::new();
    u.encode(&mut out);
    assert_eq!(KvUnit::decode(&mut Dec::new(&out)).unwrap(), u);
    assert!(KvUnit::created().is_blank() && !u.is_blank());
    for item in [KvItem::Credit { from: KeyAt { key: key(1), dc: DC }, amount: 2 }, KvItem::Refund { amount: 3 }, KvItem::Stamp { value: 4 }] {
        let mut out = Vec::new();
        <Kv as ItemCodec>::put(&item, &mut out);
        assert!(out.len() >= <Kv as ItemCodec>::MIN_BYTES);
        assert_eq!(<Kv as ItemCodec>::get(&mut Dec::new(&out)).unwrap(), item);
    }
    assert!(<Kv as ItemCodec>::get(&mut Dec::new(&[9])).is_err());
}

#[test]
fn the_side_part_verifies_and_damage_is_caught() {
    let mut h = H::new();
    h.put(1, 1, None);
    let (index, time) = Kv::side_begin(&mut h.s);
    let part = Kv::side_next(&mut h.s, 1 << 20).unwrap();
    assert_eq!(Kv::side_next(&mut h.s, 1 << 20), None);
    assert_eq!(<Kv as EngineFiles>::verify_side(&mut &part[..]).unwrap(), (index, time));
    // Each record restores through the shell's side hooks, after the
    // snapshot chain that ends at the part's index.
    let restore = |h: &mut H, part: &[u8], last_end: Option<LogIndex>| -> Result<(), DecodeError> {
        h.s.sh.restore = Default::default();
        h.s.sh.restore.last_end = last_end;
        h.s.restore_chunk(part)
    };
    restore(&mut h, &part, Some(index)).unwrap();
    assert!(h.s.sh.restore.side_seen && !h.s.sh.restore.in_file);
    assert!(restore(&mut h, &part, Some(LogIndex(index.0 + 1))).is_err(), "a part of another snapshot");
    assert!(restore(&mut h, &part, None).is_err(), "a part before any snapshot file");
    let mut twice = part.clone();
    twice.extend_from_slice(&part);
    assert!(restore(&mut h, &twice, Some(index)).is_err(), "a second part");
    let end_only = &part[first_record_len(&part)..];
    assert!(restore(&mut h, end_only, Some(index)).is_err(), "an end without its header");
    assert_eq!(Kv::side_tag(1), None);
    // A kv part has no body records.
    assert!(h.s.eng.side_restore(&mut h.s.sh, REC_SIDE_END, &mut Dec::new(&[])).is_err());
    assert!(<Kv as EngineFiles>::verify_side(&mut &part[..part.len() - 1]).is_err());
    assert!(<Kv as EngineFiles>::verify_side(&mut &[][..]).is_err());
    assert!(<Kv as EngineFiles>::verify_side(&mut &twice[..]).is_err());
    let mut no_header = Vec::new();
    put_record(&mut no_header, &side_end(index, 0));
    assert!(<Kv as EngineFiles>::verify_side(&mut &no_header[..]).is_err());
    let mut wrong_end = Vec::new();
    put_record(&mut wrong_end, &side_header(G, index, time));
    put_record(&mut wrong_end, &side_end(LogIndex(index.0 + 1), 0));
    assert!(<Kv as EngineFiles>::verify_side(&mut &wrong_end[..]).is_err());
}

/// Length of the first framed record of `part`.
fn first_record_len(part: &[u8]) -> usize {
    let mut r = part;
    plinth_state::codec::read_record_io(&mut r).unwrap().unwrap();
    part.len() - r.len()
}

#[test]
fn there_are_no_block_files() {
    assert!(<Kv as EngineFiles>::build(&(), &Default::default(), &mut Vec::new()).is_err());
    assert!(<Kv as EngineFiles>::check_file(&[]).is_err());
    assert!(<Kv as EngineFiles>::carry_run(&[], None, &mut Vec::new()).is_err());
    assert_eq!(<Kv as EngineFiles>::export_files(MoveUnit::Key(key(1)), &[]), Ok(Vec::new()));
    let h = H::new();
    assert_eq!(Kv::warm_floor(&h.s), Some(LogIndex(h.s.sh.applied.0 + 1)));
}

/// The reply to a get of key `id` in `s`.
fn read(s: &State, id: u64) -> KvReply {
    match Kv::query(s, &KvRequest::Get { key: key(id) }) {
        Queried::Reply(r) => r,
        _ => panic!("a get answers at once"),
    }
}

/// The whole state of `h` as one snapshot file, and its side part.
fn whole_snapshot(h: &mut H) -> (Vec<u8>, Vec<u8>) {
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

/// The records of a snapshot file.
fn snapshot_records(mut file: &[u8]) -> Vec<Vec<u8>> {
    std::iter::from_fn(|| plinth_state::codec::read_record_io(&mut file).unwrap()).collect()
}

/// While a destination is away its entries pile up in the outbox, which a
/// snapshot holds outside its units: no record of the file grows with it (a
/// reader refuses one too long), nor does a chunk. The file still merges and
/// loads with every entry; one that lacks a piece of it does not.
#[test]
fn a_snapshot_with_a_long_outbox_has_no_long_record() {
    const RECORD: usize = 2 << 20;
    let mut h = H::new();
    h.put(1, 7, None);
    let item = KvItem::Credit { from: KeyAt { key: key(1), dc: DC }, amount: 1 };
    for i in 0..90_000 {
        h.s.sh.outbox.enqueue(key(1), KeyAt { key: key(1_000 + i), dc: DC }, Some(OTHER), item.clone(), &mut Vec::new());
    }
    h.s.snapshot_begin().unwrap();
    let chunks: Vec<Vec<u8>> = std::iter::from_fn(|| h.s.snapshot_next(1 << 18)).collect();
    assert!(chunks.iter().all(|c| c.len() < RECORD), "{:?}", chunks.iter().map(Vec::len).max());
    let file = chunks.concat();
    assert!(file.len() > 2 * RECORD, "{} bytes", file.len());
    let records = snapshot_records(&file);
    assert!(records.iter().all(|r| r.len() < RECORD), "{:?}", records.iter().map(Vec::len).max());

    h.put(1, 8, None);
    h.s.snapshot_begin().unwrap();
    let delta: Vec<u8> = std::iter::from_fn(|| h.s.snapshot_next(1 << 18)).flatten().collect();
    let mut merged = Vec::new();
    plinth_state::snapfile::merge(&mut &file[..], &mut [&mut &delta[..] as &mut dyn std::io::Read], &mut merged).unwrap();
    plinth_state::snapfile::verify(&mut &merged[..]).unwrap();
    let load = |files: &[&[u8]]| {
        let mut s = State::new(G, DC, &Tune::default());
        files.iter().try_for_each(|f| s.restore_chunk(f)).map(|()| s)
    };
    for files in [&[&file[..], &delta[..]][..], &[&merged[..]][..]] {
        let mut s = load(files).unwrap();
        s.restore_finish(h.s.applied()).unwrap();
        assert_eq!(s.sh.outbox.streams, h.s.sh.outbox.streams);
        assert_eq!(read(&s, 1), value(2, 8, INITIAL_BALANCE));
    }

    // Record 0 is the header; the outbox's last piece is the one before the
    // unit's record and the end.
    let mut short = Vec::new();
    for (i, r) in records.iter().enumerate() {
        if i != records.len() - 3 {
            put_record(&mut short, r);
        }
    }
    assert!(load(&[&short]).is_err());
    assert!(plinth_state::snapfile::verify(&mut &short[..]).is_err());
}

/// With a long backlog a snapshot walks the positions of its entries a few at a
/// time, and none in the step it begins in. It holds those of that step, though
/// entries come and go before it has written them.
#[test]
fn a_snapshot_walks_a_backlog_in_short_steps() {
    use plinth_state::streams::POSITIONS_WALKED;
    const BACKLOG: usize = 100_000;
    let mut h = H::new();
    let send = |h: &mut H, to: u64| {
        let to = KeyAt { key: key(to), dc: DC };
        h.s.sh.outbox.enqueue(key(1), to, Some(OTHER), KvItem::Refund { amount: 1 }, &mut Vec::new());
    };
    (0..BACKLOG as u64).for_each(|i| send(&mut h, 1_000 + i));
    let then = h.s.sh.outbox.streams.clone();
    POSITIONS_WALKED.set(0);
    h.s.snapshot_begin().unwrap();
    assert_eq!(POSITIONS_WALKED.get(), 0);
    let mut file = Vec::new();
    let mut longest = 0;
    while let Some(chunk) = h.s.snapshot_next(1) {
        file.extend(chunk);
        longest = longest.max(POSITIONS_WALKED.replace(0));
        let n = file.len() as u64;
        send(&mut h, 1_000 + n % 50_000);
        send(&mut h, 1_000_000 + n);
        h.one(ack(sk(G, OTHER), n / 100, 0));
    }
    assert!(longest > 0 && longest < BACKLOG / 5, "{longest} in one step");
    let mut s = State::new(G, DC, &Tune::default());
    s.restore_chunk(&file).unwrap();
    assert!(s.sh.outbox.streams == then);
}

/// A restored base (`snapfile::regroup`) loads into the new group with the
/// old group's side part, and into no other group; merged with the new
/// group's deltas it is a plain base of the new group. A delta cannot be
/// restored under another group.
#[test]
fn a_regrouped_base_restores_under_the_new_group_with_the_old_side_part() {
    const NEW: GroupId = GroupId(9);
    let mut h = H::new();
    h.put(1, 11, None);
    h.put(2, 22, None);
    let (base, side) = whole_snapshot(&mut h);
    let index = h.s.applied();
    let mut moved = Vec::new();
    plinth_state::snapfile::regroup(&mut &base[..], NEW, &[], &mut moved).unwrap();
    plinth_state::snapfile::verify(&mut &moved[..]).unwrap();
    let load = |group: GroupId, files: &[&[u8]], at: LogIndex| -> Result<State, String> {
        let mut s = State::new(group, DC, &Tune::default());
        for f in files {
            s.restore_chunk(f).map_err(|e| format!("{e:?}"))?;
        }
        s.restore_finish(at)?;
        Ok(s)
    };
    let s = load(NEW, &[&moved, &side], index).unwrap();
    assert_eq!(read(&s, 2), value(1, 22, 100));
    assert!(load(G, &[&moved, &side], index).is_err(), "a restored base is the new group's only");
    assert!(load(NEW, &[&base], index).is_err(), "the old group's own file is still refused");
    // Restoring a restored group again names the first side part's group.
    let mut again = Vec::new();
    plinth_state::snapfile::regroup(&mut &moved[..], GroupId(10), &[], &mut again).unwrap();
    assert!(load(GroupId(10), &[&again, &side], index).is_ok());
    // The new group's next file is a delta of its own; merged, the base no longer names the old group (its side part
    // is the new group's).
    let mut h2 = H { s: load(NEW, &[&moved, &side], index).unwrap(), index: index.0 };
    h2.put(3, 33, None);
    h2.s.snapshot_begin().unwrap();
    let mut delta = Vec::new();
    while let Some(chunk) = h2.s.snapshot_next(1 << 20) {
        delta.extend_from_slice(&chunk);
    }
    let mut merged = Vec::new();
    plinth_state::snapfile::merge(&mut &moved[..], &mut [&mut &delta[..] as &mut dyn std::io::Read], &mut merged).unwrap();
    let s = load(NEW, &[&merged], h2.s.applied()).unwrap();
    assert_eq!((read(&s, 1), read(&s, 3)), (value(1, 11, 100), value(1, 33, 100)));
    // Merged alone it still ends at the old group's part.
    let mut alone = Vec::new();
    plinth_state::snapfile::merge(&mut &moved[..], &mut [], &mut alone).unwrap();
    assert!(load(NEW, &[&alone, &side], index).is_ok());
    assert!(plinth_state::snapfile::regroup(&mut &delta[..], GroupId(10), &[], &mut Vec::new()).is_err(), "a delta is refused");
}

/// The widest ids survive the state's own encodings: a group of DC 65,535
/// whose number is above 2^32 (a u32 anywhere would cut it to a different
/// group), with an outbox stream to such a group of DC 65,534. Its
/// snapshot loads under that group only, and the loaded state writes the
/// same file again; the stream, a block file id, a warm record location
/// and an export round-trip too.
#[test]
fn the_widest_group_and_dc_ids_round_trip_through_the_state() {
    let me = GroupId::in_dc(DcId::MAX, (1 << 32) + 5).unwrap();
    let far_dc = DcId(u16::MAX - 1);
    let far = GroupId::in_dc(far_dc, (1 << 40) + 7).unwrap();
    let mut h = H::of(me, DcId::MAX);
    h.put(1, 11, None);
    let debit = KvCmd::Debit { from: key(1), to: KeyAt { key: key(2), dc: far_dc }, group: Some(far), amount: 1 };
    let (_, fx) = h.one(debit);
    let stream = StreamKey { src_dc: DcId::MAX, src_group: me, dst_dc: far_dc, dst_group: far };
    assert!(fx.outbox.iter().any(|(k, _)| *k == stream), "the debit's credit goes to the far group");
    let (base, side) = whole_snapshot(&mut h);
    let index = h.s.applied();
    let load = |group: GroupId| -> Result<State, String> {
        let mut s = State::new(group, DcId::MAX, &Tune::default());
        s.restore_chunk(&base).map_err(|e| format!("{e:?}"))?;
        s.restore_chunk(&side).map_err(|e| format!("{e:?}"))?;
        s.restore_finish(index)?;
        Ok(s)
    };
    // The same number in the low 32 bits names another group.
    assert!(load(GroupId::in_dc(DcId::MAX, 5).unwrap()).is_err());
    let mut back = H { s: load(me).unwrap(), index: index.0 };
    assert_eq!(read(&back.s, 1), value(1, 11, 99), "key 1 after its debit of 1");
    assert!(back.s.names_group(far), "the stream to the far group is kept");
    assert_eq!(back.s.outbox_acked(stream), h.s.outbox_acked(stream));
    assert_eq!(whole_snapshot(&mut back), (base.clone(), side.clone()), "the loaded state writes the same files");

    let id = plinth_core::cold::FileId::of(me, LogIndex(u64::MAX - 1), b"block");
    assert_eq!(plinth_core::cold::FileId::parse(&id.key()), Some(id));
    assert_eq!(plinth_core::cold::FileId::group_of(&id.key()), Some(me));
    let at = plinth_state::warm::WarmRef { group: far, seg: LogIndex(u64::MAX), offset: u64::MAX, len: u32::MAX };
    let mut out = Vec::new();
    at.encode(&mut out);
    assert_eq!(plinth_state::warm::WarmRef::decode(&mut plinth_state::codec::Dec::new(&out)), Ok(at));

    let unit = MoveUnit::VShard(key(1).vshard());
    h.s.export_base_begin(unit).unwrap();
    let mut export = Vec::new();
    while let Some(chunk) = h.s.export_next(1 << 20) {
        export.extend_from_slice(&chunk);
    }
    let mut to = State::new(GroupId::in_dc(DcId::MAX, (1 << 47) + 3).unwrap(), DcId::MAX, &Tune::default());
    to.import_stage_begin(unit);
    to.import_stage_chunk(unit, &export).unwrap();
    to.import_stage_finish(unit, crc32c::crc32c(&export)).unwrap();
}

// ----- stream handover (a restored 1-voter group) ---------------------------

/// The stream from `src` to `dst` in this DC.
fn sk(src: GroupId, dst: GroupId) -> StreamKey {
    StreamKey { src_dc: DC, src_group: src, dst_dc: DC, dst_group: dst }
}

/// A debit of 1 from key 1 to key `to` in group `group`.
fn debit(to: u64, group: GroupId) -> KvCmd {
    KvCmd::Debit { from: key(1), to: KeyAt { key: key(to), dc: DC }, group: Some(group), amount: 1 }
}

/// An acknowledgement of `stream` up to `applied`, of source epoch `epoch`.
fn ack(stream: StreamKey, applied: u64, epoch: SourceEpoch) -> KvCmd {
    KvCmd::Ack(DeliveryAck { stream, applied: StreamSeq(applied), epoch, bounced: Vec::new(), moved: Vec::new() })
}

fn retarget(from: GroupId, to: GroupId) -> KvCmd {
    KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Retarget { from, to }))
}

/// What `r`'s first leader proposes once it has replayed the old group's log.
fn takeover(r: &H) -> KvCmd {
    r.s.takeover(&r.s.outbox_lasts())
}

/// `h`'s whole state loaded in group `to` (`snapfile::regroup`, then the
/// old group's side part), with the old
/// group's streams still.
fn loaded_as(h: &mut H, to: GroupId) -> H {
    loaded_without(h, to, &[])
}

/// `loaded_as`, with `left` noted as moved to other DCs.
fn loaded_without(h: &mut H, to: GroupId, left: &[LeftKey]) -> H {
    let (base, side) = whole_snapshot(h);
    let index = h.s.applied();
    let mut moved = Vec::new();
    plinth_state::snapfile::regroup(&mut &base[..], to, left, &mut moved).unwrap();
    let mut s = State::new(to, DC, &Tune::default());
    s.restore_chunk(&moved).unwrap();
    s.restore_chunk(&side).unwrap();
    s.restore_finish(index).unwrap();
    H { s, index: index.0 }
}

/// `loaded_as`, and the streams taken over.
fn restored_as(h: &mut H, to: GroupId) -> H {
    let mut r = loaded_as(h, to);
    r.one(takeover(&r));
    r
}

/// The log of the old group past the snapshot runs on a restored state as
/// it ran on the old group's: this end of its streams keeps the old name,
/// so deliveries to it and its acknowledgements are what they were, until
/// `Adopt`. The restore epoch then starts from the last sequence replayed,
/// not the snapshot's. The files are the new group's from the start: S3 may
/// have others of the old one's under the same index.
#[test]
fn a_restored_state_replays_the_old_groups_log_and_then_takes_over_its_streams() {
    const NEW: GroupId = GroupId(9);
    let mut h = H::new();
    h.put(1, 5, None);
    h.put(2, 1, None);
    h.one(debit(2, OTHER));
    h.one(rebase(5, None));
    h.one(credit(1, 2, 1));
    let mut r = loaded_as(&mut h, NEW);
    let at = r.s.applied();
    assert_eq!(r.s.stream_group(), G, "the old group's still");
    let slice = |close| KvCmd::Core(CoreCmd::Slice(Slice { close }));
    for cmd in [debit(2, OTHER), credit(2, 2, 1), ack(sk(G, OTHER), 1, 0), slice(false), debit(2, OTHER), slice(true)] {
        let (want, on_old) = h.one(cmd.clone());
        let (got, on_new) = r.one(cmd);
        assert_eq!((got, on_new.outbox), (want, on_old.outbox));
        assert_eq!(on_new.files.len(), on_old.files.len());
        assert!(on_new.files.iter().all(|f| f.path.starts_with(&format!("warm/{}/", NEW.0))));
        // Also where each key's latest entry is: a later one must not
        // overtake it.
        assert_eq!(r.s.sh.outbox.streams, h.s.sh.outbox.streams);
        assert!(!r.s.sh.outbox.streams.pending.is_empty());
    }
    r.one(takeover(&r));
    assert!(r.s.stream_group() == NEW && !r.s.names_group(G));
    let s = &r.s.sh.outbox.streams.out[&sk(NEW, OTHER)];
    assert_eq!((s.last, s.applied, s.epochs.clone()), (StreamSeq(3), StreamSeq(1), vec![(restored_epoch(NEW), StreamSeq(3))]));
    assert_eq!(r.s.inbound_applied(sk(OTHER, NEW)), StreamSeq(2));
    assert_eq!(r.s.feed_history().restored().iter().map(|r| (r.group, r.at)).collect::<Vec<_>>(), [(G, at)]);
    // A second one, after a leader that lost its first one's answer.
    r.one(ack(sk(NEW, OTHER), 2, 1));
    let before = r.s.sh.outbox.streams.clone();
    r.one(takeover(&r));
    assert_eq!(r.s.sh.outbox.streams, before);
}

/// The move steps of `unit` one after another.
fn steps(h: &mut H, moves: &[MoveCmd]) {
    for m in moves {
        let r = h.one(KvCmd::Core(CoreCmd::Move(m.clone()))).0;
        assert!(!matches!(r, KvReply::Err(_)), "{m:?}: {r:?}");
    }
}

/// Keys that moved home to another DC after the snapshot are let go by the
/// restored group too, before it takes anything: whatever still comes for one
/// goes to its new home, and that home hears that nothing of it waits here.
/// One that came back since stays, and so does what the old group's log says.
#[test]
fn a_restored_group_lets_the_keys_go_that_left_after_the_snapshot() {
    const NEW: GroupId = GroupId(9);
    let away = DcId(2);
    let unit = |id| MoveUnit::Key(key(id));
    let left = |id, epoch| LeftKey { key: key(id), dc: away, epoch: DirEpoch(epoch) };
    let mut h = H::new();
    for id in 1..=5 {
        h.put(id, id, None);
    }
    h.one(debit(2, OTHER));
    // 2 is frozen at the snapshot; 3 came back at epoch 2.
    steps(&mut h, &[MoveCmd::Freeze { unit: unit(2), epoch: 1 }, MoveCmd::Freeze { unit: unit(3), epoch: 2 }, MoveCmd::Unfreeze { unit: unit(3), epoch: 2 }]);
    let far = LeftKey { key: h.far(), dc: away, epoch: DirEpoch(1) };
    let mut r = loaded_without(&mut h, NEW, &[left(1, 1), left(2, 1), left(3, 1), left(4, 1), left(7, 1), far]);
    // The replayed log let 4 go.
    steps(&mut r, &[MoveCmd::Freeze { unit: unit(4), epoch: 1 }, MoveCmd::Release { unit: unit(4), home: away, epoch: 1 }]);
    r.put(1, 6, None);

    r.one(takeover(&r));
    assert_eq!(r.s.stream_group(), NEW);
    let refused = KvReply::Err(CoreError::Moved { epoch: MapEpoch(0) });
    for id in [1, 2, 4, 7] {
        assert_eq!((r.get(id), r.s.sh.moved_to(key(id))), (refused.clone(), Some(away)), "key {id}");
    }
    assert_eq!((read(&r.s, 3), read(&r.s, 5)), (value(1, 3, 100), value(1, 5, 100)));
    assert_eq!(r.s.sh.moved_to(far.key), None, "its vshard is another group's");
    assert!(r.s.frozen_units().is_empty());
    // The transfer of key 1 is still on its way: not before it lands.
    assert!(!r.s.drained(unit(1)) && r.s.drained(unit(7)));
    r.one(ack(sk(NEW, OTHER), 1, restored_epoch(NEW)));
    assert!(r.s.drained(unit(1)));
    // A credit sent to the old home goes on to the new one.
    let from_other = |seq, to| D { stream: sk(OTHER, NEW), ..d(seq, to, 1) }.cmd();
    r.apply(vec![from_other(1, 1), from_other(2, 5)]);
    let s = &r.s.sh.outbox.streams.inbound[&sk(OTHER, NEW)];
    assert_eq!((s.applied, s.bounced.iter().map(|e| e.key).collect::<Vec<_>>()), (StreamSeq(2), vec![key(1)]));
    // Its own snapshots say so from now on.
    let again = restored_as(&mut r, GroupId(10));
    assert_eq!(again.s.sh.moved_to(key(1)), Some(away));
}

/// `h`, restored as `NEW` from a snapshot in which key 1 has not left yet, and
/// serving. Whatever the snapshot had the key in, it is gone: refused here, and
/// what comes for it bounces.
fn restored_without_key_1(h: &mut H) -> H {
    const NEW: GroupId = GroupId(9);
    let away = DcId(2);
    let mut r = loaded_without(h, NEW, &[LeftKey { key: key(1), dc: away, epoch: DirEpoch(9) }]);
    assert_eq!(r.one(takeover(&r)).0, KvReply::Done { version: 0 });
    assert_eq!((r.s.stream_group(), r.s.sh.moved_to(key(1))), (NEW, Some(away)));
    assert_eq!(r.get(1), KvReply::Err(CoreError::Moved { epoch: MapEpoch(0) }));
    assert!(!r.s.frozen_units().iter().any(|(unit, _)| *unit == MoveUnit::Key(key(1))) && r.s.end_import(MoveUnit::Key(key(1))).is_none());
    let from = sk(GroupId(5), NEW);
    r.one(D { stream: from, ..d(1, 1, 5) }.cmd());
    assert_eq!(r.s.inbound_ack(from, StreamSeq(0), usize::MAX).1.len(), 1);
    r
}

/// The key had just come home at the snapshot, and what it wrote since still
/// waited for its last home to be drained. The old group ended that wait, or it
/// could not have let the key go: the entries go out, behind what every
/// destination has from the old group, and the key's new home waits for them.
#[test]
fn a_key_that_left_takes_no_wait_for_its_last_home_along() {
    let unit = MoveUnit::Key(key(1));
    let mut h = H::new();
    h.put(3, 1, None);
    h.one(KvCmd::Debit { from: key(3), to: KeyAt { key: key(2), dc: DC }, group: Some(OTHER), amount: 1 });
    let mut home = away_group(unit);
    home.put(1, 5, None);
    move_in(&mut home, &mut h, unit, 2);
    let (_, fx) = h.one(debit(2, OTHER));
    assert!(fx.outbox.is_empty(), "the transfer waits");
    let mut r = restored_without_key_1(&mut h);
    let stream = sk(r.s.sh.group, OTHER);
    let out = &r.s.sh.outbox.streams.out[&stream];
    assert_eq!((out.epochs.last().map(|e| e.1), out.last), (Some(StreamSeq(1)), StreamSeq(2)));
    assert!(r.s.sh.outbox.streams.held.is_empty());
    assert!(!r.s.drained(unit));
    let epoch = r.s.outbox_epoch();
    r.one(ack(stream, 2, epoch));
    assert!(r.s.drained(unit));
}

/// The key was an import at the snapshot, not served yet.
#[test]
fn a_key_that_left_is_let_go_where_the_snapshot_has_an_import_of_it() {
    let unit = MoveUnit::Key(key(1));
    let mut h = H::new();
    let mut home = away_group(unit);
    home.put(1, 5, None);
    import_in(&mut home, &mut h, unit, 2);
    let r = restored_without_key_1(&mut h);
    assert!(r.s.sh.outbox.streams.held.is_empty());
}

/// The key had been away before the snapshot, in another DC than now.
#[test]
fn a_key_that_left_again_is_noted_with_its_newest_home() {
    let mut h = H::new();
    let unit = MoveUnit::Key(key(1));
    steps(&mut h, &[MoveCmd::Freeze { unit, epoch: 1 }, MoveCmd::Release { unit, home: DcId(3), epoch: 1 }]);
    restored_without_key_1(&mut h);
}

/// The key's vshard was moving at the snapshot: away (frozen) or here (an
/// import). The move ended since, and the key goes in either copy; the end of
/// the vshard's move serves the rest.
#[test]
fn a_key_that_left_is_let_go_where_its_vshard_is_not_served() {
    let unit = MoveUnit::VShard(key(1).vshard());
    let mut h = H::new();
    h.put(1, 5, None);
    let mut to = away_group(unit);
    import_in(&mut h, &mut to, unit, 2);
    for (h, end) in [(&mut h, MoveCmd::Unfreeze { unit, epoch: 3 }), (&mut to, MoveCmd::Activate { unit, epoch: 2 })] {
        let mut r = restored_without_key_1(h);
        steps(&mut r, &[end]);
        assert!(r.s.sh.vshard_active(key(1).vshard()));
        assert_eq!(r.get(1), KvReply::Err(CoreError::Moved { epoch: MapEpoch(0) }));
        let bounced = r.s.inbound_ack(sk(GroupId(5), r.s.sh.group), StreamSeq(0), usize::MAX).1;
        assert_eq!(r.s.moved_units(&bounced).len(), 1, "sent on to DC 2");
    }
}

/// A group is rescued again before it stored a snapshot of its own: the same
/// base, and its log replayed with the first takeover in it. That one does what
/// it did then, though other keys have left by now: key 1 left after it, key 2
/// had left before it and came home since.
#[test]
fn a_replayed_takeover_lets_go_the_keys_it_let_go_then() {
    let (first, second) = (GroupId(9), GroupId(10));
    let left = |id, epoch| LeftKey { key: key(id), dc: DcId(2), epoch: DirEpoch(epoch) };
    let unit = |id| MoveUnit::Key(key(id));
    let mut h = H::new();
    h.put(1, 1, None);
    h.put(2, 2, None);
    let mut a = loaded_without(&mut h, first, &[left(2, 1)]);
    let mut b = loaded_without(&mut h, second, &[left(1, 1)]);
    let mut home = away_group(unit(2));
    home.put(2, 22, None);
    let log = [
        takeover(&a),
        debit(3, OTHER),
        mv(MoveCmd::Freeze { unit: unit(1), epoch: 1 }),
        mv(MoveCmd::Release { unit: unit(1), home: DcId(2), epoch: 1 }),
    ];
    for cmd in log {
        let did = a.one(cmd.clone()).0;
        assert_eq!((b.one(cmd).0, matches!(did, KvReply::Done { .. })), (did, true));
        assert_eq!(a.s.sh.outbox.streams, b.s.sh.outbox.streams);
    }
    for r in [&mut a, &mut b] {
        move_in(&mut home, r, unit(2), 2);
    }
    b.one(takeover(&b));
    assert_eq!((b.s.stream_group(), b.s.sh.moved_to(key(1))), (second, Some(DcId(2))));
    assert_eq!(b.get(2), a.get(2));
    assert_eq!(b.get(2), value(1, 22, INITIAL_BALANCE));
}

/// A key's last writes go to a closed segment before it is let go. If the
/// batch cannot write one, the takeover waits for the next `Adopt`.
#[test]
fn a_takeover_that_cannot_let_a_key_go_yet_is_tried_again() {
    const NEW: GroupId = GroupId(9);
    let mut h = H::new();
    h.put(1, 1, None);
    let mut r = loaded_without(&mut h, NEW, &[LeftKey { key: key(1), dc: DcId(2), epoch: DirEpoch(1) }]);
    let put = |value| KvCmd::Put { key: key(1), value, if_version: None };
    let close = KvCmd::Core(CoreCmd::Slice(Slice { close: true }));
    let fx = r.apply(vec![put(2), close, put(3), takeover(&r)]);
    assert!(matches!(fx.results.last(), Some(KvReply::Err(CoreError::RetryLater { .. }))), "{:?}", fx.results);
    assert_eq!((r.s.stream_group(), read(&r.s, 1)), (G, value(3, 3, 100)));
    r.one(takeover(&r));
    assert_eq!((r.s.stream_group(), r.s.sh.moved_to(key(1))), (NEW, Some(DcId(2))));
}

/// A group restored from another's snapshot takes that group's streams as
/// its own (`Outbox::adopt`): its outbox streams, and its inbound streams,
/// with their sequences, marks and entries, and the self stream at both
/// ends. Its outbox streams start the restore epoch, their bases the last
/// sequence kept, so destinations rebase into it; its inbound streams keep
/// their sources' epochs. Nothing names the old group any more, and new
/// entries continue the adopted streams in order.
#[test]
fn a_restored_group_adopts_the_streams_of_the_group_it_was_made_from() {
    const NEW: GroupId = GroupId(9);
    let mut h = H::new();
    h.put(1, 1, None);
    h.put(2, 1, None);
    // Out to OTHER: three entries, the first acknowledged.
    for _ in 0..3 {
        h.one(debit(2, OTHER));
    }
    h.one(ack(sk(G, OTHER), 1, 0));
    // In from OTHER: three credits applied, at OTHER's epoch 5.
    h.one(rebase(5, None));
    for seq in 1..=3 {
        h.one(credit(seq, 2, 1));
    }
    // To itself: one entry, delivered here and not acknowledged yet.
    h.put(3, 1, None);
    h.one(debit(3, G));
    h.one(D { stream: sk(G, G), ..d(1, 3, 1) }.cmd());
    let r = restored_as(&mut h, NEW);
    let o = &r.s.sh.outbox.streams;
    let out: Vec<_> = o.out.keys().copied().collect();
    assert!(out.contains(&sk(NEW, OTHER)) && out.contains(&sk(NEW, NEW)) && out.len() == 2, "{out:?}");
    let s = &o.out[&sk(NEW, OTHER)];
    assert_eq!((s.last, s.applied, s.entries.len(), s.epochs.clone()), (StreamSeq(3), StreamSeq(1), 2, vec![(restored_epoch(NEW), StreamSeq(3))]));
    assert_eq!(o.out[&sk(NEW, NEW)].epochs, vec![(restored_epoch(NEW), StreamSeq(1))]);
    assert_eq!(r.s.outbox_epoch(), restored_epoch(NEW));
    assert_eq!((r.s.inbound_applied(sk(OTHER, NEW)), r.s.inbound_epoch(sk(OTHER, NEW))), (StreamSeq(3), 5), "the source's epoch stays");
    assert_eq!((r.s.inbound_applied(sk(NEW, NEW)), r.s.inbound_epoch(sk(NEW, NEW))), (StreamSeq(1), 0), "it heard of no epoch yet");
    assert!(!r.s.names_group(G), "nothing names the old group");
    assert_eq!(r.s.pending_streams(), vec![sk(NEW, OTHER), sk(NEW, NEW)]);
    // New entries continue the streams (the pending positions moved too).
    let mut r = r;
    let (_, fx) = r.one(debit(2, OTHER));
    let (_, fx2) = r.one(debit(3, NEW));
    assert_eq!((fx.outbox, fx2.outbox), (vec![(sk(NEW, OTHER), StreamSeq(4))], vec![(sk(NEW, NEW), StreamSeq(2))]));
    // An acknowledgement of the restore epoch drains what was kept.
    r.one(ack(sk(NEW, OTHER), 4, restored_epoch(NEW)));
    assert_eq!((r.s.outbox_acked(sk(NEW, OTHER)), r.s.outbox_bases(sk(NEW, OTHER))), (StreamSeq(4), vec![]));
    // A delivery still addressed to the old group is refused.
    let old = D { stream: sk(OTHER, G), ..d(4, 2, 1) }.cmd();
    assert!(matches!(r.one(old).0, KvReply::Err(CoreError::Invalid(_))));
    assert_eq!(r.s.inbound_applied(sk(OTHER, NEW)), StreamSeq(3));
}

/// `StreamEpoch::Retarget`: every stream of a group with a restored group
/// becomes the same stream with the new group. The outbox stream keeps its
/// sequences, recorded mark, epochs and entries, and the leader is told to
/// send them; the inbound stream keeps its mark and epoch;
/// held entries, their wait positions and pending positions follow. A
/// second retarget changes nothing, and one whose new name is taken is
/// refused, changing nothing.
#[test]
fn a_retarget_hands_every_stream_with_a_restored_group_to_its_new_group() {
    const NEW: GroupId = GroupId(9);
    let mut h = H::new();
    h.put(1, 1, None);
    h.put(2, 1, None);
    h.one(KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Start { term: 7 })));
    for _ in 0..4 {
        h.one(debit(2, OTHER));
    }
    h.one(ack(sk(G, OTHER), 1, 7));
    h.one(rebase(5, None));
    for seq in 1..=3 {
        h.one(credit(seq, 2, 1));
    }
    // An entry OTHER bounced, held for its key with OTHER as its group.
    let bounced = vec![StreamEntry { seq: StreamSeq(2), key: key(2), item: KvItem::Credit { from: KeyAt { key: key(1), dc: DC }, amount: 1 }, unblocks: false }];
    h.one(KvCmd::Ack(DeliveryAck { stream: sk(G, OTHER), applied: StreamSeq(2), epoch: 7, bounced, moved: Vec::new() }));
    // A later entry for that key waits behind it, for OTHER.
    h.one(debit(2, OTHER));
    assert!(h.s.names_group(OTHER));
    let (r, fx) = h.one(retarget(OTHER, NEW));
    assert_eq!(r, KvReply::Done { version: 0 });
    assert_eq!(fx.outbox, vec![(sk(G, NEW), StreamSeq(4))], "the leader sends the kept entries");
    assert!(!h.s.names_group(OTHER), "nothing names the restored group");
    let o = &h.s.sh.outbox.streams;
    let s = &o.out[&sk(G, NEW)];
    assert_eq!((s.last, s.applied, s.entries.len()), (StreamSeq(4), StreamSeq(2), 2));
    assert_eq!((h.s.inbound_applied(sk(NEW, G)), h.s.inbound_epoch(sk(NEW, G))), (StreamSeq(3), 5));
    let held: Vec<_> = o.held.values().flat_map(|h| h.iter()).map(|e| e.group).collect();
    assert_eq!(held, vec![None, Some(NEW)], "the bounced entry's group is the map's");
    assert!(o.held.values().all(|h| h.wait.iter().all(|(k, _)| *k == sk(G, NEW))));
    // The new group's frames: duplicates up to the kept mark, then a
    // rebase into its epoch, then the next entry applies once.
    let from_new = |seq| D { stream: sk(NEW, G), ..d(seq, 2, 1) }.cmd();
    h.one(from_new(3));
    assert_eq!(h.get(2), value(1, 1, INITIAL_BALANCE + 3), "a duplicate is not applied");
    h.one(KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Rebase { stream: sk(NEW, G), epoch: restored_epoch(NEW), base: Some(StreamSeq(3)) })));
    h.one(from_new(4));
    assert_eq!(h.get(2), value(1, 1, INITIAL_BALANCE + 4));
    // Again: nothing to change. Taken: refused, nothing changes.
    let before = h.s.sh.outbox.streams.clone();
    assert_eq!(h.one(retarget(OTHER, NEW)).0, KvReply::Done { version: 0 });
    h.one(debit(5, GroupId(4)));
    let before_taken = h.s.sh.outbox.streams.clone();
    assert_ne!(before, before_taken);
    assert!(matches!(h.one(retarget(GroupId(4), NEW)).0, KvReply::Err(CoreError::Invalid(_))));
    assert_eq!(h.s.sh.outbox.streams, before_taken);
}

/// The handover end to end at the state level, with the sender's recorded
/// mark behind the restored group's (the old group applied entries whose
/// acknowledgement the sender had not recorded at the snapshot): the
/// sender retargets and resends everything not acknowledged, the restored
/// group takes the ones it holds as duplicates and applies the rest once.
#[test]
fn a_sender_behind_the_restored_mark_resends_and_each_entry_applies_once() {
    const NEW: GroupId = GroupId(9);
    // The sender (OTHER) and the old group (G), each with key 1.
    let mut sender = H { s: State::new(OTHER, DC, &Tune::default()), index: 0 };
    let vs = key(1).vshard();
    sender.apply(vec![KvCmd::Core(CoreCmd::Move(MoveCmd::Activate { unit: MoveUnit::VShard(vs), epoch: 1 }))]);
    sender.s.set_map(MapEpoch(1), &[vs]);
    sender.put(1, 1, None);
    let mut old = H::new();
    old.put(2, 1, None);
    let mut sent = Vec::new();
    for _ in 0..4 {
        sent.extend(sender.one(debit(2, G)).1.outbox);
    }
    let entries = |s: &H, stream: StreamKey, from: u64| -> Vec<StreamEntry<KvItem>> {
        match s.s.outbox_next(stream, StreamSeq(from), 10) {
            plinth_state::OutboxNext::Entries(e) => e,
            plinth_state::OutboxNext::Read(_) => panic!("nothing spilled"),
        }
    };
    // The old group applies 1..=3, the sender records only 1.
    for e in entries(&sender, sk(OTHER, G), 1).into_iter().take(3) {
        old.one(KvCmd::Deliver { stream: sk(OTHER, G), seq: e.seq, key: e.key, item: e.item, unblocks: false, acked: StreamSeq(0), unresolved: false, back: None });
    }
    sender.one(ack(sk(OTHER, G), 1, 0));
    let mut new = restored_as(&mut old, NEW);
    // The sender learns of the restore and resends what is not acknowledged.
    assert_eq!(sender.one(retarget(G, NEW)).1.outbox, vec![(sk(OTHER, NEW), StreamSeq(4))]);
    for e in entries(&sender, sk(OTHER, NEW), 2) {
        new.one(KvCmd::Deliver { stream: sk(OTHER, NEW), seq: e.seq, key: e.key, item: e.item, unblocks: false, acked: StreamSeq(1), unresolved: false, back: None });
    }
    assert_eq!(new.s.inbound_applied(sk(OTHER, NEW)), StreamSeq(4));
    assert_eq!(new.get(2), value(1, 1, INITIAL_BALANCE + 4), "each of the four once: {sent:?}");
}

// ----- a unit leaving before the entries held for its last move -----------

fn mv(cmd: MoveCmd) -> KvCmd {
    KvCmd::Core(CoreCmd::Move(cmd))
}

/// Export `unit` from `from` (frozen there at `epoch`) and import it in
/// `to`, which then serves it at `epoch`.
fn move_in(from: &mut H, to: &mut H, unit: MoveUnit, epoch: u64) {
    import_in(from, to, unit, epoch);
    assert_eq!(to.one(mv(MoveCmd::Activate { unit, epoch })).0, KvReply::Done { version: 0 });
}

/// `move_in` without its last step: `to` holds the unit and does not
/// serve it.
fn import_in(from: &mut H, to: &mut H, unit: MoveUnit, epoch: u64) {
    assert_eq!(from.one(mv(MoveCmd::Freeze { unit, epoch })).0, KvReply::Done { version: 0 });
    from.s.export_begin(unit, epoch).unwrap();
    let object = stage(from, to, unit);
    assert_eq!(to.one(mv(MoveCmd::Import { unit, object })).0, KvReply::Done { version: 0 });
}

/// Carry the export begun in `from` over to `to`, staged there to import.
fn stage(from: &mut H, to: &mut H, unit: MoveUnit) -> ObjectRef {
    let mut export = Vec::new();
    while let Some(chunk) = from.s.export_next(1 << 20) {
        export.extend_from_slice(&chunk);
    }
    let crc = crc32c::crc32c(&export);
    to.s.import_stage_begin(unit);
    to.s.import_stage_chunk(unit, &export).unwrap();
    to.s.import_stage_finish(unit, crc).unwrap();
    ObjectRef { key: "move".into(), len: export.len() as u64, crc }
}

/// A live move's delta goes on the base of the same move only. On the base
/// of a move given up before, left where it was imported, it would lose what
/// was written between the two bases.
#[test]
fn a_delta_goes_on_the_base_of_its_own_move_only() {
    let v = key(1).vshard();
    let unit = MoveUnit::VShard(v);
    let done = KvReply::Done { version: 0 };
    let mut from = H::of(OTHER, DC);
    let mut to = H { s: State::new(G, DC, &Tune::default()), index: 0 };
    from.put(1, 1, None);
    from.s.export_base_begin(unit).unwrap();
    let object = stage(&mut from, &mut to, unit);
    assert_eq!(to.one(mv(MoveCmd::Import { unit, object })).0, done);
    // The move to epoch 2 is given up; the drop of its import is on its way.
    assert_eq!(from.one(mv(MoveCmd::Freeze { unit, epoch: 2 })).0, done);
    assert_eq!(from.one(mv(MoveCmd::Unfreeze { unit, epoch: 2 })).0, done);
    from.put(1, 2, None);
    // The move to epoch 3: a base of its own, a write, and the delta.
    let mut own = H { s: State::new(G, DC, &Tune::default()), index: 0 };
    let base = from.s.export_base_begin(unit).unwrap();
    let first = stage(&mut from, &mut own, unit);
    assert_eq!(own.one(mv(MoveCmd::Import { unit, object: first.clone() })).0, done);
    from.put(1, 3, None);
    let has = from.get(1);
    assert_eq!(from.one(mv(MoveCmd::Freeze { unit, epoch: 3 })).0, done);
    // The import says that it lacks it, and does not once it came.
    let lacks = |h: &mut H| {
        let r = h.one(mv(MoveCmd::Unfreeze { unit, epoch: 3 })).0;
        matches!(&r, KvReply::Err(CoreError::Invalid(why)) if why.contains("without its delta"))
    };
    assert!(lacks(&mut own));
    // The base's bytes are no delta: the step is not taken for done.
    assert!(own.s.imported(unit, &first, false) && !own.s.imported(unit, &first, true));
    assert_ne!(own.one(mv(MoveCmd::ImportDelta { unit, object: first, epoch: 3 })).0, done);
    for (h, taken) in [(&mut to, false), (&mut own, true)] {
        from.s.export_delta_begin(unit, base).unwrap();
        let object = stage(&mut from, h, unit);
        let r = h.one(mv(MoveCmd::ImportDelta { unit, object: object.clone(), epoch: 3 })).0;
        assert_eq!(r == done, taken, "{r:?}");
        assert_eq!(h.s.imported(unit, &object, true), taken);
        assert!(h.s.sh.staged.is_none(), "taken or not, the copy goes");
        assert_eq!(lacks(h), !taken);
    }
    assert_eq!(own.one(mv(MoveCmd::Activate { unit, epoch: 3 })).0, done);
    own.s.set_map(MapEpoch(1), &[v]);
    assert_eq!(own.get(1), has);
}

/// The mover repeats an import step whose answer it lost, also to a new
/// leader, which has nothing staged: the unit is here, so the step is done.
/// Another export of the unit is another move's: refused, as is a repeat
/// that comes after the unit serves.
#[test]
fn a_repeated_import_is_done() {
    let done = KvReply::Done { version: 0 };
    for unit in [MoveUnit::Key(key(1)), MoveUnit::VShard(key(1).vshard())] {
        let mut from = H::new();
        from.put(1, 7, None);
        let has = from.get(1);
        let mut to = away_group(unit);
        assert_eq!(from.one(mv(MoveCmd::Freeze { unit, epoch: 2 })).0, done);
        from.s.export_begin(unit, 2).unwrap();
        let object = stage(&mut from, &mut to, unit);
        let import = mv(MoveCmd::Import { unit, object: object.clone() });
        assert!(!to.s.imported(unit, &object, false));
        let twice = to.apply(vec![import.clone(), import.clone()]).results;
        assert_eq!(twice, vec![done.clone(), done.clone()], "{unit:?}");
        let (me, dc) = (to.s.sh.group, to.s.sh.dc);
        let (file, side) = whole_snapshot(&mut to);
        let mut s = State::new(me, dc, &Tune::default());
        [file, side].iter().for_each(|f| s.restore_chunk(f).unwrap());
        s.restore_finish(to.s.applied()).unwrap();
        let mut to = H { s, index: to.index };
        assert!(to.s.imported(unit, &object, false));
        assert!(matches!(to.s.import_needs(std::slice::from_ref(&import))[..], [(_, plinth_state::ImportNeed::Ready)]), "{unit:?}: fetched again");
        assert_eq!(to.one(import.clone()).0, done, "{unit:?}");
        let other = MoveCmd::Import { unit, object: ObjectRef { crc: object.crc ^ 1, ..object.clone() } };
        assert!(matches!(to.one(mv(other)).0, KvReply::Err(CoreError::Invalid(_))), "{unit:?}: another move's");
        assert_eq!(to.one(mv(MoveCmd::Activate { unit, epoch: 2 })).0, done);
        assert_eq!(to.get(1), has, "{unit:?}");
        assert!(!to.s.imported(unit, &object, false));
        assert!(matches!(to.one(import).0, KvReply::Err(CoreError::Invalid(_))), "{unit:?}: it serves");
    }
}

/// A refused import leaves no copy of the export in any member's RAM. It goes
/// by its own export: the copy that another import waits for stays.
#[test]
fn a_refused_import_leaves_no_copy() {
    let done = KvReply::Done { version: 0 };
    let (here, moving) = (MoveUnit::VShard(key(1).vshard()), MoveUnit::VShard(key(2).vshard()));
    assert_ne!(here, moving);
    let mut from = H::of(OTHER, DC);
    let mut to = H { s: State::new(G, DC, &Tune::default()), index: 0 };
    from.put(1, 7, None);
    from.put(2, 7, None);
    let mut import = |to: &mut H, unit| {
        from.s.export_base_begin(unit).unwrap();
        mv(MoveCmd::Import { unit, object: stage(&mut from, to, unit) })
    };
    assert_eq!(to.s.import_allowed(here), Ok(()));
    let first = import(&mut to, here);
    assert_eq!(to.one(first.clone()).0, done);
    // Here already, and as another export's import.
    let mut elsewhere = H::of(G, DC);
    elsewhere.put(1, 8, None);
    elsewhere.s.export_base_begin(here).unwrap();
    let again = mv(MoveCmd::Import { unit: here, object: stage(&mut elsewhere, &mut to, here) });
    let why = to.s.import_allowed(here).unwrap_err();
    assert_eq!(to.one(again.clone()).0, KvReply::Err(why));
    assert!(to.s.sh.staged.is_none());
    // Both steps come again while the other vshard is staged.
    let other = import(&mut to, moving);
    assert_eq!(to.one(first).0, done);
    assert_ne!(to.one(again).0, done);
    assert!(to.s.sh.staged.is_some());
    assert_eq!(to.one(other).0, done);
    assert!(to.s.sh.staged.is_none());
}

/// A vshard frozen for a move whose record etcd lost was served by nobody, and
/// no status named it.
#[test]
fn a_status_names_the_vshards_frozen_for_a_move() {
    let mut r = H::of(OTHER, DC);
    let unit = MoveUnit::VShard(key(1).vshard());
    let done = KvReply::Done { version: 0 };
    r.put(1, 7, None);
    assert_eq!(r.one(mv(MoveCmd::Freeze { unit, epoch: 4 })).0, done);
    assert_eq!(r.s.frozen_units(), [(unit, 4)]);
    assert_eq!(r.one(mv(MoveCmd::Unfreeze { unit, epoch: 4 })).0, done);
    assert!(r.s.frozen_units().is_empty());
}

/// The last steps of a key's move may be among the writes a restored group
/// lost. It serves the key it had frozen, at the epoch of that move. The key
/// it had imported it serves once the old home let that go to its DC: until
/// then the move may still be undone.
#[test]
fn keys_cut_off_in_a_move_are_served_again() {
    let unit = MoveUnit::Key(key(1));
    let done = KvReply::Done { version: 0 };
    let mut from = H::of(OTHER, DC);
    let mut to = H::of(GroupId::in_dc(DcId(2), 1).unwrap(), DcId(2));
    from.put(1, 7, None);
    let has = from.get(1);
    assert!(from.s.frozen_units().is_empty() && to.s.end_import(unit).is_none());
    import_in(&mut from, &mut to, unit, 1);
    assert_eq!(from.s.frozen_units(), vec![(unit, 1)]);
    let step = MoveCmd::Activate { unit, epoch: 1 };
    assert_eq!(to.s.end_import(unit), Some(step.clone()));
    assert!(!from.s.let_go(unit, Some(DcId(2))), "frozen: the move may be undone");
    assert_eq!(from.one(mv(MoveCmd::Release { unit, home: DcId(2), epoch: 1 })).0, done);
    assert!(from.s.let_go(unit, Some(DcId(2))));
    assert!(!from.s.let_go(unit, Some(DcId(3))) && !from.s.let_go(unit, None));
    assert_eq!(to.one(mv(step)).0, done);
    assert_eq!(to.get(1), has);
    assert!(to.s.end_import(unit).is_none());
}

/// A step of a move that was given up can still arrive, from a mover cut off
/// since. It is refused, also while the next move has the unit in the state
/// the step looks for: the freeze would stop a unit that no move ends, the
/// release and the drop would remove one with everything in it.
#[test]
fn a_late_step_of_a_move_given_up_changes_nothing() {
    let v = key(1).vshard();
    for unit in [MoveUnit::Key(key(1)), MoveUnit::VShard(v)] {
        let done = KvReply::Done { version: 0 };
        let refused = |h: &mut H, cmd: MoveCmd| {
            let r = h.one(mv(cmd.clone())).0;
            assert!(matches!(r, KvReply::Err(CoreError::Invalid(_))), "{cmd:?} was taken: {r:?}");
        };
        let mut from = H::of(OTHER, DC);
        from.put(1, 7, None);
        let has = from.get(1);
        // The move to epoch 2 imports the unit there and is given up.
        let mut to = match unit {
            MoveUnit::Key(_) => H::of(GroupId::in_dc(DcId(2), 1).unwrap(), DcId(2)),
            MoveUnit::VShard(_) => H { s: State::new(G, DC, &Tune::default()), index: 0 },
        };
        import_in(&mut from, &mut to, unit, 2);
        assert_eq!(to.one(mv(MoveCmd::DropImport { unit, epoch: 2 })).0, done);
        assert_eq!(from.one(mv(MoveCmd::Unfreeze { unit, epoch: 2 })).0, done);
        refused(&mut from, MoveCmd::Freeze { unit, epoch: 2 });
        assert_eq!(from.get(1), has, "{unit:?}: served on");
        // The next move, to epoch 3, is under way in both groups.
        import_in(&mut from, &mut to, unit, 3);
        refused(&mut from, MoveCmd::Release { unit, home: DcId(2), epoch: 2 });
        refused(&mut to, MoveCmd::DropImport { unit, epoch: 2 });
        assert_eq!(to.one(mv(MoveCmd::Activate { unit, epoch: 3 })).0, done);
        assert_eq!(to.get(1), has, "{unit:?}: moved with all it holds");
    }
}

/// Only the move that froze a unit exports it, also from a restored state.
/// A leader cut off since an earlier move's freeze does not know that move
/// was given up, nor what the unit took after that: its file would lose it.
#[test]
fn a_unit_is_exported_only_for_the_move_it_is_frozen_for() {
    for unit in [MoveUnit::Key(key(1)), MoveUnit::VShard(key(1).vshard())] {
        let mut h = H::new();
        h.put(1, 7, None);
        assert_eq!(h.one(mv(MoveCmd::Freeze { unit, epoch: 2 })).0, KvReply::Done { version: 0 });
        assert!(h.s.export_begin(unit, 3).is_err(), "{unit:?}: frozen for an earlier move");
        // A later move's freeze of a unit still frozen; the earlier one's
        // comes again after it.
        for epoch in [3, 2] {
            assert_eq!(h.one(mv(MoveCmd::Freeze { unit, epoch })).0, KvReply::Done { version: 0 });
        }
        let mut h = restored_as(&mut h, GroupId(9));
        assert!(h.s.export_begin(unit, 2).is_err(), "{unit:?}: frozen for a later move");
        assert_eq!(h.s.export_begin(unit, 3), Ok(()), "{unit:?}");
    }
}

/// A home move freezes its key here and sends the step that ends it here:
/// the key's vshard stays until then. Moved on with the key frozen, no
/// step would ever reach the key again and nobody would serve it.
#[test]
fn a_vshard_stays_while_a_key_of_it_moves_home() {
    let unit = MoveUnit::Key(key(1));
    let ends = [MoveCmd::Unfreeze { unit, epoch: 1 }, MoveCmd::Release { unit, home: DcId(2), epoch: 1 }];
    for end in ends {
        let mut h = H::new();
        h.put(1, 7, None);
        assert_eq!(h.one(mv(MoveCmd::Freeze { unit, epoch: 1 })).0, KvReply::Done { version: 0 });
        let freeze = mv(MoveCmd::Freeze { unit: MoveUnit::VShard(key(1).vshard()), epoch: 2 });
        assert!(matches!(h.one(freeze.clone()).0, KvReply::Err(CoreError::Invalid(_))), "the vshard left with a frozen key");
        assert_eq!(h.one(mv(end.clone())).0, KvReply::Done { version: 0 }, "{end:?}");
        assert_eq!(h.one(freeze).0, KvReply::Done { version: 0 }, "after {end:?}");
    }
}

/// The vshard of a key left before the key's home move froze it. That move
/// gives up, and its `Unfreeze` still comes to this group: there is nothing
/// to undo, so it is done, or the recorded move would stay for ever.
#[test]
fn an_unfreeze_of_a_key_whose_vshard_left_is_done() {
    let (unit, vshard) = (MoveUnit::Key(key(1)), MoveUnit::VShard(key(1).vshard()));
    let mut h = H::new();
    h.put(1, 7, None);
    assert_eq!(h.one(mv(MoveCmd::Freeze { unit: vshard, epoch: 2 })).0, KvReply::Done { version: 0 });
    let unfreeze = mv(MoveCmd::Unfreeze { unit, epoch: 1 });
    assert_eq!(h.one(mv(MoveCmd::Release { unit: vshard, home: DcId(1), epoch: 2 })).0, KvReply::Done { version: 0 });
    assert!(matches!(h.one(mv(MoveCmd::Freeze { unit, epoch: 1 })).0, KvReply::Err(CoreError::Moved { .. })), "not here any more");
    assert_eq!(h.one(unfreeze).0, KvReply::Done { version: 0 }, "the home move never ends");
}

/// A key was let go, then its vshard moved on. The `Release` comes again, from
/// a mover that takes over a move whose record was left: the key is gone, so it
/// is done, in the group it left and where its vshard is now.
#[test]
fn a_repeated_release_of_a_key_whose_vshard_left_since_is_done() {
    let (unit, vshard) = (MoveUnit::Key(key(1)), MoveUnit::VShard(key(1).vshard()));
    let done = KvReply::Done { version: 0 };
    let release = mv(MoveCmd::Release { unit, home: DcId(2), epoch: 1 });
    let (mut from, mut to) = (H::new(), away_group(vshard));
    from.put(1, 7, None);
    from.put(2, 7, None);
    assert!(matches!(from.one(release.clone()).0, KvReply::Err(CoreError::Invalid(_))), "it is served here");
    assert_eq!(from.one(mv(MoveCmd::Freeze { unit, epoch: 1 })).0, done);
    assert_eq!(from.one(release.clone()).0, done);
    move_over(&mut from, &mut to, vshard, 2);
    assert_eq!(from.one(release.clone()).0, done, "the home move never ends");
    assert_eq!(to.one(release).0, done);
    assert!(to.s.let_go(unit, Some(DcId(2))), "its new home is known here");
}

/// Sim seed 420: a unit's entries wait under its source hold until the
/// group it came from is drained, and only a group serving the unit
/// requeues them. A unit frozen to move on before that strands them: its
/// next group waits for this one to be drained, this one never requeues,
/// and the credits never go. Its freeze is refused instead (the move
/// aborts) until the requeue; then it moves.
#[test]
fn a_unit_whose_entries_wait_for_its_last_move_is_not_frozen_again() {
    let v = key(1).vshard();
    // A vshard: imported from `OTHER`; key 1's credit waits under it.
    let mut old = H::of(OTHER, DC);
    old.put(1, 1, None);
    old.put(2, 1, None);
    let mut h = H { s: State::new(G, DC, &Tune::default()), index: 0 };
    h.s.set_map(MapEpoch(2), &[v]);
    move_in(&mut old, &mut h, MoveUnit::VShard(v), 2);
    // A key: key 3 comes from DC 2 into a vshard served here.
    let mut far = H::of(GroupId::in_dc(DcId(2), 1).unwrap(), DcId(2));
    far.put(3, 1, None);
    let mut k = H::new();
    move_in(&mut far, &mut k, MoveUnit::Key(key(3)), 2);
    for (h, from, unit, epoch) in [(&mut h, 1, MoveUnit::VShard(v), 3), (&mut k, 3, MoveUnit::VShard(key(3).vshard()), 2)] {
        let debit = KvCmd::Debit { from: key(from), to: KeyAt { key: key(2), dc: DC }, group: Some(OTHER), amount: 1 };
        let (reply, fx) = h.one(debit);
        assert!(matches!(reply, KvReply::Done { .. }) && fx.outbox.is_empty(), "{unit:?}: the credit waits: {reply:?}");
        let freeze = mv(MoveCmd::Freeze { unit, epoch });
        assert!(matches!(h.one(freeze.clone()).0, KvReply::Err(CoreError::Invalid(_))), "{unit:?}: frozen with entries held for its last move");
        let drained = [MoveUnit::VShard(v), MoveUnit::Key(key(3))];
        let requeue = h.s.requeue_due(|_, _| Some(OTHER), &drained, 16).expect("a requeue");
        assert_eq!(h.one(requeue).1.outbox.len(), 1, "{unit:?}: the credit goes");
        assert_eq!(h.one(freeze).0, KvReply::Done { version: 0 }, "{unit:?}");
    }
}

/// A group restored from a state in which entries of a vshard waited for its
/// last move, those of a key of it for the key's too, and another key was on
/// its way to another DC. The vshard went to another group since, so all that is
/// over: the old copy is frozen, and the entries go, in order.
#[test]
fn a_vshard_that_left_after_the_restored_state_is_frozen_whatever_waits_in_it() {
    const NEW: GroupId = GroupId(9);
    let done = KvReply::Done { version: 0 };
    let (vshard, moved) = (MoveUnit::VShard(key(1).vshard()), MoveUnit::Key(key(1)));
    let leaving = (2..).map(key).find(|k| k.vshard() == key(1).vshard()).unwrap();
    let debit = |amount| KvCmd::Debit { from: key(1), to: KeyAt { key: key(2), dc: DC }, group: Some(OTHER), amount };
    let (mut old, mut far) = (H::of(OTHER, DC), away_group(moved));
    old.put(1, 1, None);
    let mut h = H { s: State::new(G, DC, &Tune::default()), index: 0 };
    h.s.set_map(MapEpoch(2), &[key(1).vshard()]);
    move_in(&mut old, &mut h, vshard, 2);
    h.one(debit(1));
    move_over(&mut h, &mut far, moved, 2);
    move_in(&mut far, &mut h, moved, 3);
    h.one(debit(2));
    assert_eq!(h.one(mv(MoveCmd::Freeze { unit: MoveUnit::Key(leaving), epoch: 1 })).0, done);

    let mut r = restored_as(&mut h, NEW);
    let freeze = |epoch| mv(MoveCmd::FreezeStray { unit: vshard, epoch });
    assert!(matches!(r.one(freeze(2)).0, KvReply::Err(CoreError::Invalid(_))), "served here since that move");
    assert!(r.s.sh.key_served(key(1)));
    assert_eq!(r.one(freeze(3)).0, done);
    assert!(r.s.frozen(vshard));
    let out = &r.s.sh.outbox.streams.out[&sk(NEW, OTHER)];
    let amounts: Vec<u64> = out.entries.iter().map(|e| match e.entry.item { KvItem::Credit { amount, .. } => amount, _ => 0 }).collect();
    assert_eq!(amounts, [1, 2]);
    assert!(!r.s.drained(vshard), "they are on their way");
    r.one(ack(sk(NEW, OTHER), out.last.0, restored_epoch(NEW)));
    assert!(r.s.drained(vshard), "its new group waits for ever");
    // The leader may propose it twice.
    assert_eq!(r.one(freeze(3)).0, done);
    assert_eq!(r.one(mv(MoveCmd::Release { unit: vshard, home: DC, epoch: 3 })).0, done);
    assert!(r.s.frozen_units().is_empty() && !r.s.sh.vshards.contains_key(&key(1).vshard()));
    assert!(matches!(r.one(freeze(3)).0, KvReply::Err(CoreError::Invalid(_))), "gone");
}

/// A key began to go to another DC after the state a group was restored from.
/// Its vshard is frozen in that state, for a move that was given up since. The key
/// is frozen all the same, and stays so once the vshard is served.
#[test]
fn a_key_that_is_leaving_is_frozen_in_a_frozen_vshard_of_a_restored_group() {
    let done = KvReply::Done { version: 0 };
    let (unit, vshard) = (MoveUnit::Key(key(1)), MoveUnit::VShard(key(1).vshard()));
    let mut h = H::new();
    h.put(1, 7, None);
    assert_eq!(h.one(mv(MoveCmd::Freeze { unit: vshard, epoch: 2 })).0, done);
    let mut r = restored_as(&mut h, GroupId(9));
    assert!(matches!(r.one(mv(MoveCmd::Freeze { unit, epoch: 1 })).0, KvReply::Err(CoreError::Moved { .. })), "an ordinary move waits");
    assert_eq!(r.one(mv(MoveCmd::FreezeStray { unit, epoch: 1 })).0, done);
    assert_eq!(r.one(mv(MoveCmd::Unfreeze { unit: vshard, epoch: 2 })).0, done);
    assert!(r.s.frozen(unit) && !r.s.sh.key_served(key(1)));
    assert_eq!(r.s.frozen_units(), [(unit, 1)], "so that its move is looked for");
    let gone = MoveUnit::Key(key(2));
    r.one(mv(MoveCmd::Freeze { unit: MoveUnit::VShard(key(2).vshard()), epoch: 2 }));
    assert_eq!(r.one(mv(MoveCmd::Release { unit: MoveUnit::VShard(key(2).vshard()), home: DC, epoch: 2 })).0, done);
    assert!(matches!(r.one(mv(MoveCmd::FreezeStray { unit: gone, epoch: 1 })).0, KvReply::Err(CoreError::Moved { .. })), "not here");
}

/// As above, but in that state the key had just come from yet another DC, and
/// entries of it wait until its home there is drained. They wait on while the
/// key's move may be undone; they go once it is over, as the old group had to be
/// rid of them to let the key go. Only then is the key drained.
#[test]
fn a_key_that_is_leaving_is_frozen_while_entries_of_it_wait_in_a_restored_group() {
    let done = KvReply::Done { version: 0 };
    let unit = MoveUnit::Key(key(3));
    for undone in [true, false] {
        let mut far = H::of(GroupId::in_dc(DcId(2), 1).unwrap(), DcId(2));
        far.put(3, 1, None);
        let mut h = H::new();
        move_in(&mut far, &mut h, unit, 2);
        let debit = KvCmd::Debit { from: key(3), to: KeyAt { key: key(2), dc: DC }, group: Some(OTHER), amount: 1 };
        assert!(h.one(debit).1.outbox.is_empty(), "the credit waits");

        let mut r = restored_as(&mut h, GroupId(9));
        let (reply, fx) = r.one(mv(MoveCmd::FreezeStray { unit, epoch: 3 }));
        assert_eq!((reply, fx.outbox.len()), (done.clone(), 0));
        assert!(r.s.frozen(unit) && !r.s.drained(unit));
        if undone {
            assert_eq!(r.one(mv(MoveCmd::Unfreeze { unit, epoch: 3 })).1.outbox.len(), 0, "the home before may still send some");
            let requeue = r.s.requeue_due(|_, _| Some(OTHER), &[unit], 16).expect("that one answered");
            assert_eq!(r.one(requeue).1.outbox.len(), 1);
            continue;
        }
        let (reply, fx) = r.one(mv(MoveCmd::Release { unit, home: DcId(2), epoch: 3 }));
        assert_eq!((reply, fx.outbox.len()), (done.clone(), 1));
        assert!(!r.s.drained(unit), "it is on its way");
        let stream = sk(GroupId(9), OTHER);
        r.one(ack(stream, r.s.sh.outbox.streams.out[&stream].last.0, restored_epoch(GroupId(9))));
        assert!(r.s.drained(unit), "its new home waits for ever");
    }
}

/// A group is asked by a `Freeze` whether it has what a move brought. An import
/// of a move before that one is still there, and no freeze will ever get it: the
/// answer says so, not that something waits, which passes.
#[test]
fn the_freeze_of_an_older_import_says_what_it_is() {
    for unit in [MoveUnit::Key(key(1)), MoveUnit::VShard(key(1).vshard())] {
        let (mut from, mut to) = (H::new(), away_group(unit));
        from.put(1, 7, None);
        import_in(&mut from, &mut to, unit, 2);
        let KvReply::Err(CoreError::Invalid(why)) = to.one(mv(MoveCmd::Freeze { unit, epoch: 9 })).0 else { panic!("an import was frozen") };
        assert!(why.contains("cannot be frozen"), "{why}");
    }
}

/// More entries wait for a unit's old group than one `Requeue` moves. Once
/// that group said that it is drained, all of them go, part after part: it
/// is not asked again, and they need no answer of it.
#[test]
fn a_drained_units_entries_all_go_after_one_answer() {
    const HELD: u32 = 10_000;
    let unit = MoveUnit::Key(key(3));
    let mut far = H::of(GroupId::in_dc(DcId(2), 1).unwrap(), DcId(2));
    far.put(3, 1, None);
    let mut h = H::new();
    move_in(&mut far, &mut h, unit, 2);
    for n in 0..HELD {
        let to = KeyAt { key: key(100 + u64::from(n % 5)), dc: DC };
        h.s.sh.outbox.enqueue(key(3), to, Some(OTHER), KvItem::Refund { amount: u64::from(n) }, &mut Vec::new());
    }
    assert!(h.s.requeue_due(|_, _| None, &[], 16).is_none(), "the old group did not answer yet");
    let mut drained = vec![unit];
    let mut parts = 0;
    while let Some(requeue) = h.s.requeue_due(|_, _| None, &std::mem::take(&mut drained), 16) {
        h.one(requeue);
        // A restart in between changes nothing.
        h = restored_as(&mut h, G);
        parts += 1;
    }
    assert!((3..10).contains(&parts), "{parts} parts");
    assert!(h.s.held_keys().is_empty());
    let sent = &h.s.sh.outbox.streams.out[&sk(G, OTHER)].entries;
    assert!(sent.iter().map(|e| e.entry.item.clone()).eq((0..HELD).map(|n| KvItem::Refund { amount: u64::from(n) })), "in order");
}

// ----- a key that left and came back --------------------------------------

/// A group for `unit` to move to: one of another DC for a key, a new one of
/// this DC for a vshard.
fn away_group(unit: MoveUnit) -> H {
    match unit {
        MoveUnit::Key(_) => H::of(GroupId::in_dc(DcId(2), 1).unwrap(), DcId(2)),
        MoveUnit::VShard(_) => H { s: State::new(OTHER, DC, &Tune::default()), index: 0 },
    }
}

/// Move `unit` from `from`, drained, to `to`, which serves it at `epoch`.
fn move_over(from: &mut H, to: &mut H, unit: MoveUnit, epoch: u64) {
    move_in(from, to, unit, epoch);
    let home = to.s.sh.dc;
    assert_eq!(from.one(mv(MoveCmd::Release { unit, home, epoch })).0, KvReply::Done { version: 0 });
    let requeue = to.s.requeue_due(|_, _| None, &[unit], 16).expect("the unit's own hold ends");
    to.one(requeue);
}

fn slice() -> KvCmd {
    KvCmd::Core(CoreCmd::Slice(Slice { close: true }))
}

/// An entry bounced while its key was away. The key is back before the
/// source sent the next one, which it had put on the stream already: that
/// one bounces too, whether the source has heard of the first bounce
/// (`acked`) or not, until the first comes again.
#[test]
fn an_entry_does_not_overtake_one_that_bounced_while_its_key_was_away() {
    for unit in [MoveUnit::Key(key(1)), MoveUnit::VShard(key(1).vshard())] {
        for heard in [false, true] {
            let mut h = H::new();
            h.put(1, 7, None);
            h.put(2, 7, None);
            let mut other = away_group(unit);
            move_over(&mut h, &mut other, unit, 2);
            h.one(credit(1, 1, 5));
            // An entry of another key carries what the source has heard.
            let other_key = (2..=8).find(|id| key(*id).vshard() != key(1).vshard()).unwrap();
            h.one(D { acked: u64::from(heard), ..d(2, other_key, 1) }.cmd());
            h.one(slice());
            // The block survives a snapshot as well.
            let mut h = restored_as(&mut h, G);
            move_over(&mut other, &mut h, unit, 3);
            let had = h.get(1);
            h.one(D { acked: u64::from(heard), ..d(3, 1, 10) }.cmd());
            assert_eq!(h.get(1), had, "{unit:?}, heard {heard}: 3 overtook 1");
            h.one(D { unblocks: true, acked: 3, ..d(4, 1, 5) }.cmd());
            h.one(D { acked: 3, ..d(5, 1, 10) }.cmd());
            assert_eq!(h.get(1), value(1, 7, INITIAL_BALANCE + 15), "{unit:?}: both in order");
        }
    }
}

/// A key that left for good does not stay blocked for ever: a week after
/// its last bounce the block goes, unless its entry is still kept, for a
/// source that has not heard of the bounce or that may be lost and restored. A
/// key served here stays blocked.
#[test]
fn a_key_that_left_is_not_blocked_for_ever() {
    const WEEK_MS: u64 = 7 * 24 * 3_600 * 1_000;
    let unit = MoveUnit::Key(key(1));
    let mut h = H::new();
    h.put(1, 7, None);
    h.put(2, 7, None);
    move_over(&mut h, &mut away_group(unit), unit, 2);
    h.one(credit(1, 1, 5));
    h.one(D { unresolved: true, ..d(2, 2, 5) }.cmd());
    let blocked_after = |h: &mut H, ms: u64, cmds: &[KvCmd]| {
        h.index += 1;
        h.s.apply(LogIndex(h.index), 1, LogTime(ms), cmds, &mut Effects::default());
        [1, 2].map(|id| h.s.sh.outbox.streams.is_blocked(&inbound(), key(id)))
    };
    assert_eq!(blocked_after(&mut h, WEEK_MS / 2, &[slice()]), [true, true]);
    assert_eq!(blocked_after(&mut h, 2 * WEEK_MS, &[slice()]), [true, true], "the source has not heard of the bounces");
    h.one(skip(3, 3, 2));
    assert_eq!(blocked_after(&mut h, 3 * WEEK_MS, &[slice()]), [true, true], "the source says nothing more: is it lost?");
    assert_eq!(blocked_after(&mut h, 3 * WEEK_MS, &[skip(4, 4, 2), slice()]), [false, true]);
}

/// While a group is away the positions of the entries for it stay. A slice
/// does not walk them all each time: the walks cost about what the entries
/// consumed meanwhile did. What those leave goes all the same, at the same
/// slice in a state loaded from a snapshot.
#[test]
fn slices_do_not_walk_a_backlog_over_and_over() {
    use plinth_state::streams::POSITIONS_WALKED;
    const BACKLOG: u64 = 50_000;
    const STEPS: u64 = 200;
    let mut h = H::new();
    let send = |h: &mut H, to: u64, group: GroupId| {
        let to = KeyAt { key: key(to), dc: DC };
        h.s.sh.outbox.enqueue(key(1), to, Some(group), KvItem::Refund { amount: 1 }, &mut Vec::new());
    };
    let busy = GroupId(3);
    (0..BACKLOG).for_each(|i| send(&mut h, 1_000 + i, OTHER));
    // From a slice at 100 s on, each the next ms.
    h.s.apply(LogIndex(100), 1, LogTime(100_000), &[slice()], &mut Effects::default());
    h.index = 100;
    let step = |h: &mut H, n: u64| {
        send(h, 1_000_000 + n, busy);
        h.one(ack(sk(G, busy), h.s.outbox_last(sk(G, busy)).0, 0));
        h.s.sh.time = LogTime(100_000 + n);
        h.one(slice());
        h.s.sh.outbox.streams.pending.len() as u64
    };
    POSITIONS_WALKED.set(0);
    (0..STEPS).for_each(|n| assert!(step(&mut h, n) <= BACKLOG + n + 1));
    assert!(POSITIONS_WALKED.get() as u64 <= 4 * STEPS, "{} positions walked", POSITIONS_WALKED.get());
    let mut loaded = restored_as(&mut h, G);
    for h in [&mut h, &mut loaded] {
        assert!(step(h, STEPS) > BACKLOG);
        // A minute later the dead ones go, the live ones stay.
        assert_eq!(step(h, 70_000 + STEPS), BACKLOG, "a minute later");
        // The group is back.
        h.one(ack(sk(G, OTHER), BACKLOG, 0));
        assert_eq!(step(h, 70_001 + STEPS), 0);
    }
    assert_eq!(h.s.sh.outbox.streams, loaded.s.sh.outbox.streams);
}

/// A block file that dies just before every server of the group stops for
/// longer than dead files stay listed: the members still hear of it after
/// the start, and it is forgotten once the group ran for that long.
#[test]
fn a_dead_block_file_is_still_listed_after_a_long_stop() {
    const MIN: u64 = 60_000;
    let mut h = H::new();
    let at = |h: &mut H, time: u64| {
        h.index += 1;
        h.s.apply(LogIndex(h.index), 1, LogTime(time), &[], &mut Effects::default());
        h.s.block_files_dead(LogTime(time), None, usize::MAX).0
    };
    let start = 100 * MIN;
    at(&mut h, start - 1);
    let file = plinth_core::cold::FileId::of(G, LogIndex(3), b"block");
    h.s.sh.units.cold.written(file);
    assert!(at(&mut h, start).is_empty(), "reads in flight may still need it");
    let back = start + 600 * MIN;
    assert_eq!(at(&mut h, back), vec![file.key()]);
    let listed = (1..=60).take_while(|m| !at(&mut h, back + m * MIN).is_empty()).count();
    assert_eq!(listed, 49, "the stop counts as 10 minutes of the hour");
}
