//! Unit tests of the kv engine: every apply branch, the delivery protocol,
//! the encodings and the side part.

use plinth_core::cmd::{CoreCmd, DeliveryAck, IndexMerge, MoveCmd, ObjectRef, StreamEpoch};
use plinth_core::engine::{CoreError, Engine, EngineFiles, ReplyClass, Route, StreamEntry};
use plinth_core::request::CoreRequest;
use plinth_core::{KeyAt, DcId, GroupId, LogIndex, LogTime, MapEpoch, MoveUnit, StreamKey, StreamSeq, VShardId};
use plinth_state::hooks::LeaderEngine;
use plinth_state::{Effects, Prepared, PreparedDelivery, Queried};
use plinth_wire::Wire;

use super::*;

const DC: DcId = DcId(1);
const G: GroupId = GroupId(1);
const OTHER: GroupId = GroupId(2);

struct H {
    s: State,
    index: u64,
}

impl H {
    /// Group `G` serving every vshard of keys 1..=8.
    fn new() -> Self {
        let mut h = H { s: State::new(G, DC, &Tune::default()), index: 0 };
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
}

impl D {
    fn cmd(self) -> KvCmd {
        let D { stream, seq, key, item, unblocks, acked, unresolved } = self;
        KvCmd::Deliver { stream, seq: StreamSeq(seq), key, item, unblocks, acked: StreamSeq(acked), unresolved }
    }
}

/// A credit of `amount` to key `to`, entry `seq` of the inbound stream.
fn d(seq: u64, to: u64, amount: u64) -> D {
    let item = KvItem::Credit { from: KeyAt { key: key(100), dc: DC }, amount };
    D { stream: inbound(), seq, key: key(to), item, unblocks: false, acked: 0, unresolved: false }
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
    // that sent it.
    let (r, fx) = h.one(credit(2, 3, 7));
    assert_eq!(r, KvReply::Done { version: 0 });
    assert_eq!(h.get(3), value(0, 0, 0));
    let (stream, seq) = fx.outbox[0];
    assert_eq!((stream.dst_dc, stream.dst_group), (DC, OTHER));
    let sent: Vec<_> = h.s.outbox_from(stream, seq, 1).into_iter().map(|e| (e.key, e.item)).collect();
    assert_eq!(sent, vec![(key(100), KvItem::Refund { amount: 7 })]);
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

/// A skip consumes its sequences with no item and no engine call: the
/// mark moves to its last, the leader hears of it (`applied`), a blocked
/// key stays blocked and nothing bounces; the next entry applies after
/// it. One past the mark plus one is refused; one at or below the mark
/// changes nothing; an empty one or one into another group is refused.
/// The bounces the source recorded (up to `acked`) go, as for a delivery.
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
    assert!(s.blocked.contains(&key(3)), "a blocked key stays blocked");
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
    // The source recorded the bounce of entry 1: it goes.
    h.one(skip(7, 7, 1));
    assert!(h.s.sh.outbox.streams.inbound[&inbound()].bounced.is_empty());
    // A skip that opens a stream (its first sequence 1) makes it.
    let fresh = StreamKey { src_group: GroupId(5), ..inbound() };
    h.one(KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Skip { stream: fresh, first: StreamSeq(1), last: StreamSeq(2), acked: StreamSeq(0) })));
    assert_eq!(h.s.inbound_applied(fresh), StreamSeq(2));
}

fn rebase(epoch: u64, base: Option<u64>) -> KvCmd {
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
/// group lost a window the source dropped) and drops the bounces up to
/// it; never lowers it; a stream into another group is refused.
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
    assert_eq!((applied(&h), h.s.sh.outbox.streams.inbound[&inbound()].bounced.len()), (4, 0));
    h.one(credit(5, 2, 1));
    assert_eq!(applied(&h), 5, "the next entry applies");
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
    h.one(KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Start { epoch: 7 })));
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
    assert!(s.blocked.contains(&key(2)));
    // Later entries for the key bounce too, until the requeued one.
    h.one(credit(2, 2, 5));
    assert_eq!(h.s.sh.outbox.streams.inbound[&inbound()].bounced.len(), 2);
    assert_eq!(h.get(2), value(1, 1, INITIAL_BALANCE));
    h.one(D { unblocks: true, acked: 2, ..d(3, 2, 5) }.cmd());
    let s = &h.s.sh.outbox.streams.inbound[&inbound()];
    assert!(s.blocked.is_empty() && s.bounced.is_empty(), "acked bounces are pruned");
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
    let read = KvRequest::Core(plinth_core::request::CoreRequest::ReadLog { group: GroupId(3), from: LogIndex(1), max_bytes: 10 });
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
    round(KvRequest::Core(CoreRequest::Subscribe { groups: vec![G], replace: true }));
    for e in [
        CoreError::NotLeader { hint: Some(plinth_core::NodeId(3)) },
        CoreError::NotReady,
        CoreError::Moved { epoch: MapEpoch(2) },
        CoreError::WrongDc,
        CoreError::RetryLater { ms: 5 },
        CoreError::NotFound,
        CoreError::Invalid("x".into()),
    ] {
        round(KvReply::Err(e));
    }
    round(value(1, 2, 3));
    round(KvReply::Done { version: 1 });
    round(KvReply::Conflict { version: 1 });
    round(KvReply::Subscribed { not_leader: vec![(G, None)] });
    round(KvReply::Log { entries: Vec::new(), next: LogIndex(4), trimmed: true });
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
    plinth_state::snapfile::regroup(&mut &base[..], NEW, &mut moved).unwrap();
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
    plinth_state::snapfile::regroup(&mut &moved[..], GroupId(10), &mut again).unwrap();
    assert!(load(GroupId(10), &[&again, &side], index).is_ok());
    // The new group's next file is a delta of its own; merged, the base
    // no longer names the old group (its side part is the new group's).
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
    assert!(plinth_state::snapfile::regroup(&mut &delta[..], GroupId(10), &mut Vec::new()).is_err(), "a delta is refused");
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
fn ack(stream: StreamKey, applied: u64, epoch: u64) -> KvCmd {
    KvCmd::Ack(DeliveryAck { stream, applied: StreamSeq(applied), epoch, bounced: Vec::new(), moved: Vec::new() })
}

fn retarget(from: GroupId, to: GroupId) -> KvCmd {
    KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Retarget { from, to }))
}

/// `h`'s whole state restored as group `to` (`snapfile::regroup`, then
/// loaded with the old group's side part).
fn restored_as(h: &mut H, to: GroupId) -> H {
    let (base, side) = whole_snapshot(h);
    let index = h.s.applied();
    let mut moved = Vec::new();
    plinth_state::snapfile::regroup(&mut &base[..], to, &mut moved).unwrap();
    let mut s = State::new(to, DC, &Tune::default());
    s.restore_chunk(&moved).unwrap();
    s.restore_chunk(&side).unwrap();
    s.restore_finish(index).unwrap();
    H { s, index: index.0 }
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
    assert_eq!((s.last, s.applied, s.entries.len(), s.epochs.clone()), (StreamSeq(3), StreamSeq(1), 2, vec![(1, StreamSeq(3))]));
    assert_eq!(o.out[&sk(NEW, NEW)].epochs, vec![(1, StreamSeq(1))]);
    assert_eq!(r.s.outbox_epoch(), 1, "the restore epoch");
    assert_eq!((r.s.inbound_applied(sk(OTHER, NEW)), r.s.inbound_epoch(sk(OTHER, NEW))), (StreamSeq(3), 5), "the source's epoch stays");
    assert_eq!((r.s.inbound_applied(sk(NEW, NEW)), r.s.inbound_epoch(sk(NEW, NEW))), (StreamSeq(1), 0), "its own epochs start anew");
    assert!(!r.s.names_group(G), "nothing names the old group");
    assert_eq!(r.s.pending_streams(), vec![sk(NEW, OTHER), sk(NEW, NEW)]);
    // New entries continue the streams (the pending positions moved too).
    let mut r = r;
    let (_, fx) = r.one(debit(2, OTHER));
    let (_, fx2) = r.one(debit(3, NEW));
    assert_eq!((fx.outbox, fx2.outbox), (vec![(sk(NEW, OTHER), StreamSeq(4))], vec![(sk(NEW, NEW), StreamSeq(2))]));
    // An acknowledgement of the restore epoch drains what was kept.
    r.one(ack(sk(NEW, OTHER), 4, 1));
    assert_eq!((r.s.outbox_acked(sk(NEW, OTHER)), r.s.outbox_bases(sk(NEW, OTHER))), (StreamSeq(4), vec![]));
    // A delivery still addressed to the old group is refused.
    let old = D { stream: sk(OTHER, G), ..d(4, 2, 1) }.cmd();
    assert!(matches!(r.one(old).0, KvReply::Err(CoreError::Invalid(_))));
    assert_eq!(r.s.inbound_applied(sk(OTHER, NEW)), StreamSeq(3));
}

/// `StreamEpoch::Retarget`: every stream of a group with a restored group
/// becomes the same stream with the new group. The outbox stream keeps its
/// sequences, recorded mark, epochs and entries, and the leader is told to
/// send them; the inbound stream keeps its mark and restarts at epoch 0;
/// held entries, their wait positions and pending positions follow. A
/// second retarget changes nothing, and one whose new name is taken is
/// refused, changing nothing.
#[test]
fn a_retarget_hands_every_stream_with_a_restored_group_to_its_new_group() {
    const NEW: GroupId = GroupId(9);
    let mut h = H::new();
    h.put(1, 1, None);
    h.put(2, 1, None);
    h.one(KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Start { epoch: 7 })));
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
    assert_eq!((h.s.inbound_applied(sk(NEW, G)), h.s.inbound_epoch(sk(NEW, G))), (StreamSeq(3), 0));
    let held: Vec<_> = o.held.values().flat_map(|h| h.iter()).map(|e| e.group).collect();
    assert_eq!(held, vec![None, Some(NEW)], "the bounced entry's group is the map's");
    assert!(o.held.values().all(|h| h.wait.iter().all(|(k, _)| *k == sk(G, NEW))));
    // The new group's frames: duplicates up to the kept mark, then a
    // rebase into its epoch, then the next entry applies once.
    let from_new = |seq| D { stream: sk(NEW, G), ..d(seq, 2, 1) }.cmd();
    h.one(from_new(3));
    assert_eq!(h.get(2), value(1, 1, INITIAL_BALANCE + 3), "a duplicate is not applied");
    h.one(KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Rebase { stream: sk(NEW, G), epoch: 1, base: Some(StreamSeq(3)) })));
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
        old.one(KvCmd::Deliver { stream: sk(OTHER, G), seq: e.seq, key: e.key, item: e.item, unblocks: false, acked: StreamSeq(0), unresolved: false });
    }
    sender.one(ack(sk(OTHER, G), 1, 0));
    let mut new = restored_as(&mut old, NEW);
    // The sender learns of the restore and resends what is not acknowledged.
    assert_eq!(sender.one(retarget(G, NEW)).1.outbox, vec![(sk(OTHER, NEW), StreamSeq(4))]);
    for e in entries(&sender, sk(OTHER, NEW), 2) {
        new.one(KvCmd::Deliver { stream: sk(OTHER, NEW), seq: e.seq, key: e.key, item: e.item, unblocks: false, acked: StreamSeq(1), unresolved: false });
    }
    assert_eq!(new.s.inbound_applied(sk(OTHER, NEW)), StreamSeq(4));
    assert_eq!(new.get(2), value(1, 1, INITIAL_BALANCE + 4), "each of the four once: {sent:?}");
}

// ----- plinth 1.1's stored formats -------------------------------------------

/// Files plinth 1.1.1's kvtest wrote (`fixtures/v1.1.1`), core records only
/// (the kv engine's own unit encoding changed since): a whole base at 2 (8
/// vshards served, a `SetGroupTune`), a delta at 3 (another `SetGroupTune`),
/// each with its side part, and a logged batch holding a `SetGroupTune`
/// before a put, alone and as its log entry.
mod v1_1_1 {
    pub const BASE: &[u8] = include_bytes!("../fixtures/v1.1.1/base.snap");
    pub const BASE_SIDE: &[u8] = include_bytes!("../fixtures/v1.1.1/base.sec");
    pub const DELTA: &[u8] = include_bytes!("../fixtures/v1.1.1/delta.snap");
    pub const DELTA_SIDE: &[u8] = include_bytes!("../fixtures/v1.1.1/delta.sec");
    pub const BATCH: &[u8] = include_bytes!("../fixtures/v1.1.1/batch.bin");
    /// `BATCH` as plinth 1.1.1 logged it: a log entry's data.
    pub const ENTRY: &[u8] = include_bytes!("../fixtures/v1.1.1/entry.bin");
}

/// The group settings of plinth 1.1.1's base (`dedup` 123 s) or delta
/// (124 s), with the feed off (1.1 had no feed).
fn v1_1_1_tune(dedup_window_ms: u64) -> plinth_core::config::GroupTune {
    plinth_core::config::GroupTune { dedup_window_ms, outbox_cap_per_dst: 77, outbox_disk_cap_per_dst: 9_999_999, feed: false }
}

/// Load `files` into group `G`, ending at `at`.
fn load_files(files: &[&[u8]], at: u64) -> Result<State, String> {
    let mut s = State::new(G, DC, &Tune::default());
    for f in files {
        s.restore_chunk(f).map_err(|e| format!("{e:?}"))?;
    }
    s.restore_finish(LogIndex(at))?;
    Ok(s)
}

/// A snapshot chain plinth 1.1.1 wrote loads: its served vshards, its
/// newest group settings with the feed switch off (1.1 had none), and an
/// empty feed history (1.1 wrote no feed records). Its base alone too.
#[test]
fn a_snapshot_chain_plinth_1_1_1_wrote_loads_with_the_feed_off() {
    let s = load_files(&[v1_1_1::BASE, v1_1_1::DELTA, v1_1_1::DELTA_SIDE], 3).unwrap();
    assert_eq!((s.sh.vshards.len(), s.sh.group_tune), (8, v1_1_1_tune(124_000)));
    assert_eq!(s.feed_history().term_at(LogIndex(3)), None);
    let base = load_files(&[v1_1_1::BASE, v1_1_1::BASE_SIDE], 2).unwrap();
    assert_eq!(base.sh.group_tune, v1_1_1_tune(123_000));
}

/// Merged by this version, a 1.1.1 chain stays a 1.1.1 file (its global
/// record is 1.1's) and loads the same. This version's delta on a 1.1.1
/// chain loads after it and merged with it, with this version's
/// settings, history and units.
#[test]
fn a_plinth_1_1_1_chain_merges_and_takes_new_deltas() {
    let mut merged = Vec::new();
    plinth_state::snapfile::merge(&mut &v1_1_1::BASE[..], &mut [&mut &v1_1_1::DELTA[..] as &mut dyn std::io::Read], &mut merged).unwrap();
    plinth_state::snapfile::verify(&mut &merged[..]).unwrap();
    let s = load_files(&[&merged, v1_1_1::DELTA_SIDE], 3).unwrap();
    assert_eq!(s.sh.group_tune, v1_1_1_tune(124_000));
    let mut h = H { s: load_files(&[v1_1_1::BASE, v1_1_1::DELTA, v1_1_1::DELTA_SIDE], 3).unwrap(), index: 3 };
    let on = plinth_core::config::GroupTune { feed: true, ..v1_1_1_tune(124_000) };
    h.apply(vec![KvCmd::Core(CoreCmd::SetGroupTune(on))]);
    h.put(1, 55, None);
    h.s.snapshot_begin().unwrap();
    let mut delta = Vec::new();
    while let Some(chunk) = h.s.snapshot_next(1 << 20) {
        delta.extend_from_slice(&chunk);
    }
    Kv::side_begin(&mut h.s);
    let side = Kv::side_next(&mut h.s, 1 << 20).unwrap();
    let at = h.s.applied().0;
    let chained = load_files(&[v1_1_1::BASE, v1_1_1::DELTA, &delta, &side], at).unwrap();
    assert_eq!((read(&chained, 1), chained.sh.group_tune), (value(1, 55, 100), on));
    let mut both = Vec::new();
    let deltas: &mut [&mut dyn std::io::Read] = &mut [&mut &v1_1_1::DELTA[..], &mut &delta[..]];
    plinth_state::snapfile::merge(&mut &v1_1_1::BASE[..], deltas, &mut both).unwrap();
    let s = load_files(&[&both, &side], at).unwrap();
    assert_eq!((read(&s, 1), s.sh.group_tune, s.sh.vshards.len()), (value(1, 55, 100), on, 8));
    assert_eq!(s.feed_history().term_at(LogIndex(at)), Some(1), "this version's history comes along");
}

/// The feed records among segment bytes (frames from `at`).
fn feed_frames(bytes: &[u8]) -> usize {
    let mut at = 0;
    let mut n = 0;
    while let Some(Ok(f)) = plinth_state::feed::next_frame(bytes, at) {
        n += usize::from(f.payload.first() == Some(&plinth_state::feed::REC_FEED));
        at += f.frame.len();
    }
    n
}

/// Plinth 1.2 started on what 1.1.1 stored replays the entries 1.1 logged
/// after its newest snapshot (a put, then the slice that closed a segment
/// 1.1 had uploaded) with the feed off, as 1.1 applied them: no feed
/// record, so a closed segment is the same file and its upload matches
/// S3's. The feed starts at the leader's first `SetGroupTune`
/// (`tune_change`, once it serves): the steps after it write feed records.
#[test]
fn entries_plinth_1_1_1_logged_after_its_snapshot_replay_into_the_bytes_it_wrote() {
    let mut h = H { s: load_files(&[v1_1_1::BASE, v1_1_1::DELTA, v1_1_1::DELTA_SIDE], 3).unwrap(), index: 3 };
    assert!(matches!(h.put(1, 55, None), KvReply::Done { .. }));
    let fx = h.apply(vec![KvCmd::Core(CoreCmd::Slice(plinth_core::cmd::Slice { close: true }))]);
    let fed: usize = fx.files.iter().map(|f| feed_frames(&f.bytes)).sum();
    assert_eq!(fed, 0, "1.1 wrote no feed record");
    let tune = h.s.tune_change().expect("the feed switch, on in the node's settings");
    h.apply(vec![tune]);
    assert!(h.s.group_tune().feed);
    h.put(2, 7, None);
    let fx = h.apply(vec![KvCmd::Core(CoreCmd::Slice(plinth_core::cmd::Slice { close: false }))]);
    let fed: Vec<usize> = fx.files.iter().map(|f| feed_frames(&f.bytes)).collect();
    assert_eq!(fed, vec![1], "this version's step writes its feed record");
}

/// A log entry plinth 1.1.1 wrote is told from one of this version holding
/// the same batch: a group with no snapshot replays every entry 1.1
/// logged, and must apply them with the feed off, as 1.1 did.
#[test]
fn an_entry_plinth_1_1_1_logged_is_told_from_this_versions() {
    use plinth_core::cmd::EntryData;
    let old = plinth_wire::from_bytes::<EntryData<KvCmd>>(v1_1_1::ENTRY).unwrap();
    let batch: plinth_core::cmd::Batch<KvCmd> = plinth_wire::from_bytes(v1_1_1::BATCH).unwrap();
    let now = plinth_wire::from_bytes::<EntryData<KvCmd>>(&plinth_wire::to_bytes(&EntryData::Batch(batch))).unwrap();
    assert_ne!(old, now, "the entry 1.1 logged reads as this version's");
}

/// A log entry plinth 1.1.1 wrote decodes as 1.1's batch, and applying it
/// on a group with no snapshot (the feed on, a new group's default) turns
/// the feed off: the slice after it writes no feed record, as 1.1 wrote
/// none. A new group applying this version's batches has the feed from
/// its first write.
#[test]
fn an_entry_plinth_1_1_1_logged_applies_with_the_feed_off() {
    let plinth_core::cmd::EntryData::Batch1_1(b) = plinth_wire::from_bytes::<plinth_core::cmd::EntryData<KvCmd>>(v1_1_1::ENTRY).unwrap() else { panic!("not 1.1's batch") };
    assert_eq!(b, plinth_wire::from_bytes(v1_1_1::BATCH).unwrap());
    let slice = || vec![KvCmd::Core(CoreCmd::Slice(plinth_core::cmd::Slice { close: false }))];
    for by_1_1 in [true, false] {
        let mut h = H::new();
        assert!(h.s.group_tune().feed, "a new group's default");
        if by_1_1 {
            h.s.logged_by_1_1();
        }
        h.put(1, 55, None);
        let fx = h.apply(slice());
        let fed: usize = fx.files.iter().map(|f| feed_frames(&f.bytes)).sum();
        assert_eq!((h.s.group_tune().feed, fed > 0), (!by_1_1, !by_1_1), "logged by 1.1: {by_1_1}");
    }
}

/// A batch plinth 1.1.1 logged decodes: its `SetGroupTune` (tag 15, no
/// switch) as the switch off, and the command after it intact.
#[test]
fn a_batch_plinth_1_1_1_logged_decodes_with_the_feed_off() {
    let b: plinth_core::cmd::Batch<KvCmd> = plinth_wire::from_bytes(v1_1_1::BATCH).unwrap();
    assert_eq!(b.time, LogTime(77));
    assert_eq!(b.cmds, vec![KvCmd::Core(CoreCmd::SetGroupTune(v1_1_1_tune(123_000))), KvCmd::Put { key: key(4), value: 4, if_version: None }]);
    // Written now under its own tag, with the switch.
    let on = plinth_core::config::GroupTune { feed: true, ..v1_1_1_tune(123_000) };
    let now = plinth_core::cmd::Batch { time: LogTime(78), cmds: vec![KvCmd::Core(CoreCmd::SetGroupTune(on))] };
    let bytes = plinth_wire::to_bytes(&now);
    assert_eq!(plinth_wire::from_bytes::<plinth_core::cmd::Batch<KvCmd>>(&bytes).unwrap().cmds, now.cmds);
}
