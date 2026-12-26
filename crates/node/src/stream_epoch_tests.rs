//! The epochs of delivery streams, from a node at the streams' other end:
//! what a destination leader answers once a rebase or raise settled, and
//! which acknowledgements a source leader takes before its own epoch
//! started. A stream that stalls here is sent again after 10 s
//! (`outbox::STREAM_QUIET_MS`), so a run that waits long enough hides both.

use crate::cluster_tests::{activate, ask, World, WorldOf};
use crate::testkit::*;
use plinth_core::config::EngineConfig;
use plinth_core::control::{Admin, ToEngine};
use plinth_core::engine::StreamEntry;
use plinth_core::io::{Input, Listener};
use plinth_core::{DcId, GroupId, Key, KeyAt, MapEpoch, MoveUnit, StreamKey, StreamSeq};
use plinth_kvtest::{key, KvItem, KvMode, KvOf, KvReply, KvRequest, Probe, Ram, CONT, PROBE_PATH};
use plinth_wire::{from_bytes, to_bytes, FrameReader};

type PeerMsg = plinth_core::peer::PeerMsg<KvItem>;

/// The node at the other end: the fourth. It runs no group and stands
/// still, so what it is sent waits in `World::held`.
const OTHER: usize = 3;
/// The group served there, with the vshard of `there()`.
const FAR: GroupId = GroupId(9);

fn here() -> Key {
    key(42)
}

fn there() -> Key {
    key(43)
}

/// Nodes 1 to 3 run `GROUP`, which serves `here()`: the world, the helper
/// connections and the leader.
fn world(sync_on_commit: bool) -> (World, Vec<u64>, usize) {
    world_of::<Ram>(sync_on_commit)
}

/// `world` of the test engine in mode `M`.
fn world_of<M: KvMode>(sync_on_commit: bool) -> (WorldOf<M>, Vec<u64>, usize) {
    let (mut w, helpers) = created_cluster_on(crate::testkit::World::<KvOf<M>>::with_config(4, |c| EngineConfig { sync_on_commit, ..c }));
    w.frozen = Some(OTHER);
    assert!(w.run_until(20_000, |w| w.leader().is_some_and(|l| w.serving(l))), "no leader: {}", w.describe());
    let l = w.leader().expect("a leader");
    for h in &helpers {
        w.control(*h, &ToEngine::MapChanges { dc: DcId(1), epoch: MapEpoch(2), entries: vec![(there().vshard(), FAR, MapEpoch(2))] });
        w.control(*h, &ToEngine::Members { dc: DcId(1), group: FAR, voters: vec![nid(OTHER as u64 + 1)] });
    }
    activate(&mut w, helpers[l], here());
    (w, helpers, l)
}

/// A connection to node `to` from the other end.
fn connect<M: KvMode>(w: &mut WorldOf<M>, to: usize) -> u64 {
    let conn = w.connect_test(to, Listener::Peer);
    w.send_test(conn, &to_bytes(&PeerMsg::Hello { node: nid(OTHER as u64 + 1), addr: String::new() }));
    conn
}

/// What the other end was sent since the last call.
fn received<M: KvMode>(w: &mut WorldOf<M>) -> Vec<PeerMsg> {
    let mut frames = FrameReader::new(64 << 20);
    for (_, input) in w.held.drain(..) {
        if let Input::Received { data, .. } = input {
            frames.push(&data);
        }
    }
    let mut msgs = Vec::new();
    while let Ok(Some(f)) = frames.next_frame() {
        msgs.extend(from_bytes::<PeerMsg>(&f));
    }
    msgs
}

/// The source of a stream starts a new epoch and sends an entry again that
/// this group has, then names a mark above this group's. Both frames are
/// dropped. Once the rebase and the raise settled the source hears the mark
/// in an `Ack`, not only in a `Resume`: that one records nothing there, and
/// the source would keep its entries (periodic sweep seeds 714 and 455).
#[test]
fn a_settled_rebase_or_raise_is_acknowledged() {
    let stream = StreamKey { src_dc: DcId(1), src_group: FAR, dst_dc: DcId(1), dst_group: GROUP };
    for sync_on_commit in [true, false] {
        let (mut w, _, l) = world(sync_on_commit);
        let source = connect(&mut w, l);
        // The acks and resumes, as (mark, epoch), a frame is answered with.
        let mut answers = |epoch: u128, acked: u64, bases: Vec<(u128, StreamSeq)>, seq: u64| {
            let entry = StreamEntry { seq: StreamSeq(seq), key: here(), item: KvItem::Refund { amount: 1 }, unblocks: false };
            let frame = PeerMsg::Deliveries { stream, acked: StreamSeq(acked), epoch, bases, entries: vec![entry], skipped: vec![], restores: vec![] };
            w.send_test(source, &to_bytes(&frame));
            w.run_until(1_000, |_| false);
            let (mut acks, mut resumes) = (Vec::new(), Vec::new());
            for m in received(&mut w) {
                match m {
                    PeerMsg::Ack { applied, epoch, .. } => acks.push((applied.0, epoch)),
                    PeerMsg::Resume { applied, epoch, .. } => resumes.push((applied.0, epoch)),
                    _ => {}
                }
            }
            (acks, resumes)
        };
        assert_eq!(answers(0, 0, vec![], 1), (vec![(1, 0)], vec![]), "delivered, sync on commit {sync_on_commit}");
        assert_eq!(answers(2, 0, vec![(2, StreamSeq(1))], 1), (vec![(1, 2)], vec![(1, 2)]), "rebased, sync on commit {sync_on_commit}");
        assert_eq!(answers(2, 9, vec![], 10), (vec![(9, 2)], vec![(9, 2)]), "raised, sync on commit {sync_on_commit}");
    }
}

/// Periodic sync: a new source leader hears an acknowledgement of the epoch
/// before its own while its start still waits for a batch. It takes nothing
/// from it: the `DeliveryAck` would apply after the start and be ignored,
/// and the leader, having noted the mark, would not record the same mark in
/// its own epoch (periodic sweep seeds 1405 and 1589).
#[test]
fn an_ack_of_the_epoch_before_the_leaders_own_is_not_taken() {
    let stream = StreamKey { src_dc: DcId(1), src_group: GROUP, dst_dc: DcId(1), dst_group: FAR };
    let (mut w, helpers, old) = world(false);
    let client = w.connect_test(old, Listener::Client);
    assert!(matches!(ask(&mut w, client, 1, KvRequest::Put { key: here(), value: 1, if_version: None }), KvReply::Done { .. }));
    let transfer = KvRequest::Transfer { from: here(), to: KeyAt { key: there(), dc: DcId(1) }, amount: 1 };
    assert!(matches!(ask(&mut w, client, 2, transfer), KvReply::Done { .. }));
    let sent = |w: &mut World| received(w).iter().any(|m| matches!(m, PeerMsg::Deliveries { entries, .. } if !entries.is_empty()));
    assert!(w.run_until(5_000, sent), "nothing sent: {}", w.describe());

    // Another member leads; no client writes, so no batch starts its epoch.
    let new = (old + 1) % 3;
    let destination = connect(&mut w, new);
    let epoch = |w: &World| w.nodes[new].leader_state(GROUP).map(|st| st.outbox_epoch());
    w.control(helpers[old], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(new as u64 + 1) }));
    assert!(w.run_until(10_000, |w| w.leader() == Some(new) && w.serving(new)), "leadership did not move: {}", w.describe());
    let before = epoch(&w).expect("it leads");
    let own = u128::from(w.nodes[new].group_status(GROUP).expect("a member").term);
    assert!(before < own, "its epoch {own} has not started");

    let ack = |w: &mut World, epoch: u128| {
        let ack = PeerMsg::Ack { stream, applied: StreamSeq(1), epoch, bounced: vec![], moved: vec![], owners: vec![], restores: vec![] };
        w.send_test(destination, &to_bytes(&ack));
    };
    let recorded = |w: &World| w.nodes[new].leader_state(GROUP).map(|st| st.outbox_acked(stream).0);
    ack(&mut w, before);
    assert!(w.run_until(1_000, |w| epoch(w) == Some(own)), "the epoch never started: {}", w.describe());
    assert_eq!(recorded(&w), Some(0), "an ack of epoch {before}");
    ack(&mut w, own);
    assert!(w.run_until(1_000, |w| recorded(w) == Some(1)), "the ack of its own epoch is not recorded: {}", w.describe());
}

/// Periodic sync: the mark a frame names lets the destination drop the
/// entries it bounced up to it. The source names a mark it recorded only
/// once a quorum holds the record on disk: a power loss before takes the
/// record back, and the bounced entry the destination kept is the only one.
#[test]
fn a_recorded_mark_is_named_only_once_a_quorum_holds_it_on_disk() {
    let stream = StreamKey { src_dc: DcId(1), src_group: GROUP, dst_dc: DcId(1), dst_group: FAR };
    let (mut w, _, l) = world(false);
    let client = w.connect_test(l, Listener::Client);
    assert!(matches!(ask(&mut w, client, 1, KvRequest::Put { key: here(), value: 1, if_version: None }), KvReply::Done { .. }));
    for id in 2..=3 {
        let transfer = KvRequest::Transfer { from: here(), to: KeyAt { key: there(), dc: DcId(1) }, amount: 1 };
        assert!(matches!(ask(&mut w, client, id, transfer), KvReply::Done { .. }));
    }
    // The frames with entries since the last call: the marks they name, and
    // the entries.
    let frames = |w: &mut World| {
        let (mut marks, mut all) = (Vec::new(), Vec::new());
        for m in received(w) {
            if let PeerMsg::Deliveries { acked, entries, .. } = m {
                marks.push(acked.0);
                all.extend(entries);
            }
        }
        (marks, all)
    };
    let mut sent = Vec::new();
    let both = w.run_until(5_000, |w| {
        sent.extend(frames(w).1);
        sent.iter().any(|e| e.seq.0 == 2)
    });
    assert!(both, "nothing sent: {}", w.describe());
    let first = sent.iter().find(|e| e.seq.0 == 1).expect("the first entry").clone();

    // The first bounces. Its record applies, and is on no disk.
    w.hold_syncfs = vec![0, 1, 2];
    let recorded = |w: &World| w.nodes[l].leader_state(GROUP).map(|st| (st.outbox_epoch(), st.outbox_acked(stream).0));
    let (epoch, _) = recorded(&w).expect("it leads");
    let destination = connect(&mut w, l);
    let ack = PeerMsg::Ack { stream, applied: StreamSeq(1), epoch, bounced: vec![first], moved: vec![], owners: vec![], restores: vec![] };
    w.send_test(destination, &to_bytes(&ack));
    assert!(w.run_until(1_000, |w| recorded(w) == Some((epoch, 1))), "not recorded: {}", w.describe());
    frames(&mut w);
    // The second is sent again every second.
    w.run_until(2_500, |_| false);
    let (marks, _) = frames(&mut w);
    assert!(!marks.is_empty() && marks.iter().all(|m| *m == 0), "a mark on no disk was named: {marks:?}");

    w.land_held_syncfs();
    w.run_until(2_500, |_| false);
    let (marks, _) = frames(&mut w);
    assert_eq!(marks.last(), Some(&1), "the mark was never named: {marks:?}");
}

/// A destination that did not answer two tries gets no entry again and again:
/// it is asked, and once it answers all that waits for it goes out at once.
#[test]
fn a_destination_that_was_silent_is_asked_and_then_gets_everything() {
    let stream = StreamKey { src_dc: DcId(1), src_group: GROUP, dst_dc: DcId(1), dst_group: FAR };
    let (mut w, _, l) = world(true);
    let client = w.connect_test(l, Listener::Client);
    assert!(matches!(ask(&mut w, client, 1, KvRequest::Put { key: here(), value: 1, if_version: None }), KvReply::Done { .. }));
    for id in 2..12 {
        let transfer = KvRequest::Transfer { from: here(), to: KeyAt { key: there(), dc: DcId(1) }, amount: 1 };
        assert!(matches!(ask(&mut w, client, id, transfer), KvReply::Done { .. }));
    }
    // The entries of every frame, from their first sequence on.
    let frames = |w: &mut World| -> Vec<Vec<u64>> {
        let entries = |m| match m {
            PeerMsg::Deliveries { entries, .. } => Some(entries.iter().map(|e| e.seq.0).collect()),
            _ => None,
        };
        received(w).into_iter().filter_map(entries).collect()
    };
    w.run_until(3_000, |_| false);
    assert!(!frames(&mut w).is_empty());
    w.run_until(10_000, |_| false);
    let asked = frames(&mut w);
    assert!((8..=12).contains(&asked.len()) && asked.iter().all(Vec::is_empty), "asked once a second: {asked:?}");

    let destination = connect(&mut w, l);
    let epoch = w.nodes[l].leader_state(GROUP).expect("it leads").outbox_epoch();
    let ack = PeerMsg::Ack { stream, applied: StreamSeq(0), epoch, bounced: vec![], moved: vec![], owners: vec![], restores: vec![] };
    w.send_test(destination, &to_bytes(&ack));
    w.run_until(100, |_| false);
    assert_eq!(frames(&mut w).concat(), (1..=10).collect::<Vec<_>>());
}

/// A delivery whose disk read fails waits a while at its source, however the
/// read failed: `Resume` had the source send the whole window again at once,
/// round after round, until the file was repaired.
#[test]
fn a_delivery_whose_read_fails_pauses_its_source() {
    let stream = StreamKey { src_dc: DcId(1), src_group: FAR, dst_dc: DcId(1), dst_group: GROUP };
    let (mut w, _, l) = world_of::<Probe<true, CONT>>(true);
    let source = connect(&mut w, l);
    let entry = StreamEntry { seq: StreamSeq(1), key: here(), item: KvItem::Refund { amount: 1 }, unblocks: false };
    let frame = PeerMsg::Deliveries { stream, acked: StreamSeq(0), epoch: 0, bases: vec![], entries: vec![entry], skipped: vec![], restores: vec![] };
    for bad in [true, false] {
        for d in &mut w.disks {
            d.files.insert(PROBE_PATH.into(), vec![0]);
            d.bad_under = bad.then(|| PROBE_PATH.into());
        }
        w.send_test(source, &to_bytes(&frame));
        w.run_until(1_000, |_| false);
        let answers: Vec<PeerMsg> = received(&mut w).into_iter().filter(|m| matches!(m, PeerMsg::Ack { .. } | PeerMsg::Resume { .. } | PeerMsg::Paused { .. })).collect();
        match bad {
            true => assert!(matches!(answers[..], [PeerMsg::Paused { ms: crate::outbox::LOAD_PAUSE_MS, .. }]), "{answers:?}"),
            false => assert!(matches!(answers[..], [PeerMsg::Ack { applied: StreamSeq(1), .. }]), "{answers:?}"),
        }
    }
}

/// Bounced entries go back with every acknowledgement until the source names
/// a mark past them, also in a frame that brings nothing new: an
/// acknowledgement holds only so many, and the source goes on with the rest.
#[test]
fn an_ack_leaves_out_the_bounced_entries_the_source_recorded() {
    let stream = StreamKey { src_dc: DcId(1), src_group: FAR, dst_dc: DcId(1), dst_group: GROUP };
    let (mut w, _, l) = world(true);
    let source = connect(&mut w, l);
    // A frame with the entries from `first` to 3, for a key not served
    // here: the last mark acknowledged, and the bounced entries with it.
    let mut answer = |acked: u64, first: u64| -> Option<(u64, Vec<u64>)> {
        let entry = |seq| StreamEntry { seq: StreamSeq(seq), key: there(), item: KvItem::Refund { amount: 1 }, unblocks: false };
        let entries = (first..=3).map(entry).collect();
        let frame = PeerMsg::Deliveries { stream, acked: StreamSeq(acked), epoch: 0, bases: vec![], entries, skipped: vec![], restores: vec![] };
        w.send_test(source, &to_bytes(&frame));
        w.run_until(1_000, |_| false);
        let ack = |m| match m {
            PeerMsg::Ack { applied, bounced, .. } => Some((applied.0, bounced.iter().map(|e| e.seq.0).collect())),
            _ => None,
        };
        received(&mut w).into_iter().filter_map(ack).next_back()
    };
    assert_eq!(answer(0, 1), Some((3, vec![1, 2, 3])));
    assert_eq!(answer(1, 2), Some((3, vec![2, 3])), "the source has the first");
    assert_eq!(answer(3, 3), Some((3, vec![])), "and now all");
}

/// A leader paused while another was elected holds a state from before a
/// vshard came, sent something and left again: nothing of it is left to
/// deliver there. The vshard's next group asks it, and the question is the
/// first thing it finds when it goes on. It leaves the answer to the leader
/// of now, which says when the last entry was consumed.
#[test]
fn a_leader_replaced_while_it_was_paused_does_not_answer_that_a_unit_is_drained() {
    let moved = key(44);
    let unit = MoveUnit::VShard(moved.vshard());
    let (mut w, helpers, old) = world(true);
    let from_far = connect(&mut w, old);
    w.run_until(100, |_| false);
    (w.cut, w.frozen) = (Some(old), Some(old));
    let new_leader = |w: &World| (0..3).find(|i| *i != old && w.serving(*i));
    assert!(w.run_until(20_000, |w| new_leader(w).is_some()), "no other leader: {}", w.describe());
    let new = new_leader(&w).expect("a leader");
    activate(&mut w, helpers[new], moved);
    let client = w.connect_test(new, Listener::Client);
    assert!(matches!(ask(&mut w, client, 1, KvRequest::Put { key: moved, value: 1, if_version: None }), KvReply::Done { .. }));
    let transfer = KvRequest::Transfer { from: moved, to: KeyAt { key: there(), dc: DcId(1) }, amount: 1 };
    assert!(matches!(ask(&mut w, client, 2, transfer), KvReply::Done { .. }));
    w.control(helpers[new], &ToEngine::Admin(Admin::Freeze { group: GROUP, unit, epoch: 2 }));
    assert!(w.run_until(5_000, |w| admin_results(w, helpers[new]).iter().any(|(_, r)| r.is_ok())), "not frozen: {}", w.describe());

    // The other end asks, and stands still again to hear the answers.
    let question = to_bytes(&PeerMsg::DrainQuery { group: GROUP, unit, asker: FAR, ctx: 1 });
    let answers = |w: &mut World| -> Vec<bool> {
        w.run_until(1_000, |_| false);
        let drained = |m| if let PeerMsg::Drained { drained, .. } = m { Some(drained) } else { None };
        received(w).into_iter().filter_map(drained).collect()
    };
    w.send_test(from_far, &question);
    w.thaw();
    (w.cut, w.frozen) = (None, Some(OTHER));
    assert_eq!(answers(&mut w), Vec::<bool>::new(), "from the leader of before");
    let from_far = connect(&mut w, new);
    w.send_test(from_far, &question);
    assert_eq!(answers(&mut w), vec![false]);
    let stream = StreamKey { src_dc: DcId(1), src_group: GROUP, dst_dc: DcId(1), dst_group: FAR };
    let epoch = w.nodes[new].leader_state(GROUP).map_or(0, |st| st.outbox_epoch());
    let ack = PeerMsg::Ack { stream, applied: StreamSeq(1), epoch, bounced: vec![], moved: vec![], owners: vec![], restores: vec![] };
    w.send_test(from_far, &to_bytes(&ack));
    w.run_until(1_000, |_| false);
    w.send_test(from_far, &question);
    assert_eq!(answers(&mut w), vec![true]);
}

/// After a source-epoch rebase lowers the stream's mark, a stale `src_acked`
/// from the earlier epoch must not omit bounced entries `<= old_src_acked`
/// from either the post-rebase `Ack` or subsequent renumbered deliveries.
#[test]
fn rebase_resets_source_recorded_mark_so_bounced_entries_are_not_lost() {
    let stream = StreamKey { src_dc: DcId(1), src_group: FAR, dst_dc: DcId(1), dst_group: GROUP };
    let (mut w, _, l) = world(true);
    let source = connect(&mut w, l);
    let entry = |seq| StreamEntry { seq: StreamSeq(seq), key: there(), item: KvItem::Refund { amount: 1 }, unblocks: false };

    // Epoch 0: deliver entries 1..=6 for a key not served here so all bounce.
    let f0 = PeerMsg::Deliveries {
        stream,
        acked: StreamSeq(0),
        epoch: 0,
        bases: vec![],
        entries: (1..=6).map(entry).collect(),
        skipped: vec![],
        restores: vec![],
    };
    w.send_test(source, &to_bytes(&f0));
    assert!(
        w.run_until(1_000, |w| w.nodes[l].leader_state(GROUP).is_some_and(|st| st.inbound_applied(stream) == StreamSeq(6))),
        "epoch-0 deliveries never applied: {}",
        w.describe()
    );
    assert!(w.quiesce());
    let _ = received(&mut w);

    // Same-turn pair: epoch-0 frame sets `src_acked = 5`, immediately followed
    // by an epoch-2 frame rebasing back to base 4 with new `acked = 2` (so
    // `forget_idle` cannot evict the stream between them).
    let f1 = PeerMsg::Deliveries {
        stream,
        acked: StreamSeq(5),
        epoch: 0,
        bases: vec![],
        entries: vec![],
        skipped: vec![],
        restores: vec![],
    };
    let f2 = PeerMsg::Deliveries {
        stream,
        acked: StreamSeq(2),
        epoch: 2,
        bases: vec![(2, StreamSeq(4))],
        entries: vec![entry(5)],
        skipped: vec![],
        restores: vec![],
    };
    let (b1, b2) = (to_bytes(&f1), to_bytes(&f2));
    w.send_test_frames(source, &[&b1, &b2]);
    assert!(
        w.run_until(1_000, |w| w.nodes[l].leader_state(GROUP).is_some_and(|st| st.inbound_epoch(stream) == 2)),
        "rebase never applied: {}",
        w.describe()
    );

    // Queue renumbered epoch-2 entry 5 before any timer can run `forget_idle`,
    // so the same `InStream` handles both the rebase ack and entry 5.
    let f3 = PeerMsg::Deliveries {
        stream,
        acked: StreamSeq(2),
        epoch: 2,
        bases: vec![],
        entries: vec![entry(5)],
        skipped: vec![],
        restores: vec![],
    };
    w.send_test(source, &to_bytes(&f3));
    assert!(
        w.run_until(1_000, |w| w.nodes[l].leader_state(GROUP).is_some_and(|st| st.inbound_applied(stream) == StreamSeq(5))),
        "post-rebase delivery never applied: {}",
        w.describe()
    );
    assert!(w.quiesce());

    let acks: Vec<(u64, Vec<u64>)> = received(&mut w)
        .into_iter()
        .filter_map(|m| match m {
            PeerMsg::Ack { applied, epoch: 2, bounced, .. } => Some((applied.0, bounced.iter().map(|e| e.seq.0).collect())),
            _ => None,
        })
        .collect();
    assert_eq!(
        acks,
        vec![(4, vec![1, 2, 3, 4]), (5, vec![3, 4, 5])],
        "stale src_acked must not omit pre-rebase or renumbered bounced entries"
    );
}
