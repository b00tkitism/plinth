//! A lone voter's group G of DC 1 restored as G2 while a group D of DC 2
//! streams with it both ways (docs/SCALE.md, "Restores"). DC 2 holds no
//! record of DC 1's restores: it learns G -> G2 from G2's frames and from
//! DC 1's answers, and retargets its streams before it takes or sends
//! anything under G2's name.
//!
//! Scripted on the sim: two DCs of two engines, one group each.
//! - G -> D: transfers from a key of G to a key of D while the DCs are
//!   cut apart, so G's snapshot S still holds them unacknowledged. The cut
//!   heals, D applies them and G records the acks after S. G2, restored
//!   from S, sends them again: D must take them as duplicates.
//! - D -> G: transfers from D's key to G's key while the DCs are cut
//!   apart again; G's engine dies for good before they reach it. D must
//!   send them to G2 on its renamed stream, not on a new one (G2's
//!   adopted mark would take them as duplicates).
//!
//! No double apply and no loss: the balance is kept.

use super::*;
use crate::helper::Stage;
use crate::kv::{check_kv, KvWorld};
use plinth_kvtest::{KvReply, KvRequest};
use plinth_core::KeyAt;

const G: GroupId = GroupId((1 << GroupId::DC_SHIFT) | 1);
const D: GroupId = GroupId((2 << GroupId::DC_SHIFT) | 1);
/// Far enough apart that the steps between S and G's death fit.
const SNAPSHOT_MS: u64 = 8_000;

struct Script {
    w: KvWorld,
}

impl Script {
    fn new() -> Self {
        Self::with_tune(Tune { snapshot_interval_ms: SNAPSHOT_MS, ..SimConfig::default().tune })
    }

    fn with_tune(tune: Tune) -> Self {
        Self::with(tune, true, 8)
    }

    fn with(tune: Tune, sync_on_commit: bool, keys: u64) -> Self {
        let cfg = SimConfig {
            dcs: 2,
            nodes: 2,
            groups: 1,
            keys,
            second_keys: 0,
            clients: 0,
            faults: false,
            moves: false,
            members: false,
            sync_on_commit: Some(sync_on_commit),
            voters: Voters::ONE,
            tune,
            ..SimConfig::default()
        };
        let mut w = crate::kv::world(cfg);
        for i in 0..w.nodes.len() {
            w.start_node(i);
        }
        w.schedule(MS, Event::AdminTick);
        w.schedule(MS, Event::Sample);
        Script { w }
    }

    fn until(&mut self, ms: u64, mut cond: impl FnMut(&KvWorld) -> bool) -> bool {
        let end = self.w.now + ms * MS;
        while self.w.now <= end {
            if cond(&self.w) {
                return true;
            }
            let Some(Reverse(s)) = self.w.queue.pop() else { return false };
            self.w.now = s.at;
            self.w.handle(s.event);
        }
        cond(&self.w)
    }

    fn run_ms(&mut self, ms: u64) {
        self.until(ms, |_| false);
    }

    fn ask(&mut self, request: KvRequest) -> Option<KvReply> {
        let before = self.w.history.ops.len();
        self.w.start_op(0, request.clone(), false, crate::OP_DEADLINE);
        assert!(self.until(30_000, |w| w.history.ops.len() > before), "{request:?}: no reply");
        self.w.history.ops[before].reply.clone()
    }

    fn done(&mut self, request: KvRequest) {
        let r = self.ask(request.clone());
        assert!(matches!(r, Some(KvReply::Done { .. })), "{request:?}: {r:?}");
    }

    fn balance(&mut self, key: Key) -> u64 {
        match self.ask(KvRequest::Get { key }) {
            Some(KvReply::Value { balance, .. }) => balance,
            other => panic!("get of {key:?}: {other:?}"),
        }
    }

    /// Move `key` home to `dc`, again if the mover gives a move up on purpose,
    /// up to the first moment at stage `at`, or to its end.
    fn key_moves(&mut self, key: Key, dc: DcId, at: Option<Stage>) {
        while self.w.moving.is_none() && self.w.home_of(key) != dc {
            let (from, epoch) = self.w.homes[&key];
            let groups = if dc == DcId(1) { (D, G) } else { (G, D) };
            self.w.begin_move(MoveUnit::Key(key), (from, dc), groups, epoch.0, false);
            assert!(self.until(60_000, |w| w.moving.as_ref().is_none_or(|m| Some(m.stage()) == at)), "the move did not end");
        }
    }

    /// Cut every link between the DCs until `heal`.
    fn cut_dcs(&mut self) {
        let pairs: Vec<(usize, usize)> = (0..2).flat_map(|a| (2..4).map(move |b| pair(a, b))).collect();
        self.w.partition(pairs, Vec::new(), "DCs 1 and 2 cut apart".into());
        self.w.queue.retain(|Reverse(e)| !matches!(e.event, Event::Heal(_)));
    }

    fn heal(&mut self) {
        self.w.cuts.clear();
        self.w.note("DCs 1 and 2 heal".into());
    }

    /// Wait for a stored snapshot of `group`, led on engine `i`, with all it
    /// applied so far.
    fn snapshot_of(&mut self, group: GroupId, i: usize) -> LogIndex {
        let applied = self.w.nodes[i].machine.as_ref().and_then(|m| m.leader_state(group)).map(|st| st.applied());
        assert!(applied.is_some(), "engine {i} does not lead {group:?}");
        assert!(self.until(2 * SNAPSHOT_MS, |w| w.newest_snapshot(group) >= applied), "no snapshot of {group:?}");
        self.w.newest_snapshot(group).unwrap()
    }

    /// Whether `group`, led on engine `i`, has entries on no stream.
    fn holds(&self, group: GroupId, i: usize) -> bool {
        self.w.nodes[i].machine.as_ref().and_then(|m| m.leader_state(group)).is_some_and(|st| st.has_held())
    }

    /// Engine `from` dies for good, and its `group` is restored on `to`.
    fn lose(&mut self, group: GroupId, from: usize, to: usize) -> GroupId {
        self.w.crash(from, false);
        self.w.queue.retain(|Reverse(e)| !matches!(e.event, Event::Restart { node } if node == from));
        let new = self.w.restore_group(group, to).expect("no other restore");
        assert!(self.until(120_000, |w| w.restoring.is_none() && serves(w, to, new)), "the restore of {group:?} did not end");
        new
    }
}

fn serves(w: &KvWorld, i: usize, g: GroupId) -> bool {
    let leads = |m: &plinth_node::Node<plinth_kvtest::Kv>| {
        m.leader_state(g).is_some() && m.group_status(g).is_some_and(|st| st.role == plinth_core::control::Role::Leader && !st.loading)
    };
    w.nodes[i].machine.as_ref().is_some_and(leads)
}

fn applied(w: &KvWorld, i: usize) -> u64 {
    w.nodes[i].machine.as_ref().and_then(|m| m.leader_state(G)).map_or(0, |st| st.applied().0)
}

#[test]
fn a_group_restored_in_another_dc_neither_applies_twice_nor_loses() {
    let mut s = Script::new();
    let old = (0..2).find(|i| s.until(10_000, |w| serves(w, *i, G))).expect("G serves on DC 1");
    let new = 1 - old;
    assert!(s.until(10_000, |w| serves(w, 2, D) || serves(w, 3, D)), "D serves");
    let keys = s.w.keys();
    let a = *keys.iter().find(|k| s.w.home_of(**k) == DcId(1)).expect("a key of DC 1");
    let b = *keys.iter().find(|k| s.w.home_of(**k) == DcId(2)).expect("a key of DC 2");
    s.done(KvRequest::Put { key: a, value: 1, if_version: None });
    s.done(KvRequest::Put { key: b, value: 1, if_version: None });
    // Both streams are open before the cut: what is made later has its
    // place in them at once.
    s.done(KvRequest::Transfer { from: a, to: KeyAt { key: b, dc: DcId(2) }, amount: 1 });
    s.done(KvRequest::Transfer { from: b, to: KeyAt { key: a, dc: DcId(1) }, amount: 1 });
    s.run_ms(2_000);
    let start = s.balance(a) + s.balance(b);
    assert_eq!((start, s.balance(a)), (200, 100), "both transfers arrived");

    // G -> D, waiting at G for the cut to heal; S covers them.
    s.cut_dcs();
    for _ in 0..3 {
        s.done(KvRequest::Transfer { from: a, to: KeyAt { key: b, dc: DcId(2) }, amount: 1 });
    }
    let at = applied(&s.w, old);
    assert!(s.until(2 * SNAPSHOT_MS, |w| w.newest_snapshot(G).is_some_and(|i| i.0 >= at)), "no snapshot S over the transfers");
    let snap = s.w.newest_snapshot(G).unwrap();
    s.heal();
    // D applies them and G records the acks, after S.
    let recorded = s.until(6_000, |w| applied(w, old) > snap.0 + 1);
    assert!(recorded, "G recorded nothing after S {}: applied {}", snap.0, applied(&s.w, old));

    // D -> G, held at D by a second cut; G's engine dies before they land.
    s.cut_dcs();
    for _ in 0..2 {
        s.done(KvRequest::Transfer { from: b, to: KeyAt { key: a, dc: DcId(1) }, amount: 1 });
    }
    assert_eq!(s.w.newest_snapshot(G), Some(snap), "a newer snapshot landed: S would cover the acks");
    s.w.crash(old, false);
    s.w.queue.retain(|Reverse(e)| !matches!(e.event, Event::Restart { node } if node == old));
    let g2 = s.w.restore_group(G, new).expect("no other restore");
    assert!(s.until(120_000, |w| w.restoring.is_none() && serves(w, new, g2)), "the restore did not end");
    s.heal();
    s.run_ms(15_000);
    // G's engine comes back and drops G; late frames of G change nothing.
    s.w.schedule_in(MS, Event::Restart { node: old });
    s.run_ms(10_000);

    let (left, right) = (s.balance(a), s.balance(b));
    let tail = s.w.history.notes.iter().rev().take(60).rev().cloned().collect::<Vec<_>>().join("\n");
    assert_eq!(left + right, start, "a {left} + b {right}: applied twice or lost\n{tail}");
    assert_eq!(left, start / 2 - 3 + 2, "every transfer to G reached G2");
    s.w.final_reads();
    assert!(s.until(300_000, |w| w.finished), "the run did not finish");
    let violations = check_kv(&s.w.history);
    assert!(violations.is_empty(), "{violations:?}");
}

/// Transfers G made while the DCs were cut, to a key of DC 2 whose group G
/// has not learned, are held (no stream yet) in G's snapshot S. After the
/// cut heals G learns D, sequences them, D applies them and G records the
/// acknowledgements, all after S. G2, restored from S, still holds them:
/// that they went out is among the writes the restore lost, so they go out
/// again (docs/DESIGN.md, "Restore", what is lost). None is ever dropped.
#[test]
fn an_entry_held_at_the_snapshot_goes_out_again() {
    held_at_the_snapshot();
}

/// With periodic sync one power loss would take writes a lone voter
/// acknowledged. So a 1-voter engine refuses it: none starts.
#[test]
fn one_voter_engines_refuse_periodic_sync() {
    let mut s = Script::with(Tune { snapshot_interval_ms: SNAPSHOT_MS, ..SimConfig::default().tune }, false, 8);
    s.run_ms(1_000);
    assert!(s.w.nodes.iter().all(|n| n.machine.is_none()), "an engine runs");
    assert!(s.w.history.notes.iter().any(|n| n.contains("exits after a fatal error")));
}

fn held_at_the_snapshot() {
    let mut s = Script::with_tune(Tune { snapshot_interval_ms: SNAPSHOT_MS, ..SimConfig::default().tune });
    let old = (0..2).find(|i| s.until(10_000, |w| serves(w, *i, G))).expect("G serves on DC 1");
    let new = 1 - old;
    assert!(s.until(10_000, |w| serves(w, 2, D) || serves(w, 3, D)), "D serves");
    let keys = s.w.keys();
    let a = *keys.iter().find(|k| s.w.home_of(**k) == DcId(1)).expect("a key of DC 1");
    let b = *keys.iter().find(|k| s.w.home_of(**k) == DcId(2)).expect("a key of DC 2");
    s.done(KvRequest::Put { key: a, value: 1, if_version: None });
    s.done(KvRequest::Put { key: b, value: 1, if_version: None });
    let start = s.balance(a) + s.balance(b);

    s.cut_dcs();
    for _ in 0..3 {
        s.done(KvRequest::Transfer { from: a, to: KeyAt { key: b, dc: DcId(2) }, amount: 1 });
    }
    let holds = |w: &KvWorld| w.nodes[old].machine.as_ref().and_then(|m| m.leader_state(G)).is_some_and(|st| st.has_held());
    assert!(holds(&s.w), "G learnt D's group before the cut: nothing is held");
    let at = applied(&s.w, old);
    assert!(s.until(2 * SNAPSHOT_MS, |w| w.newest_snapshot(G).is_some_and(|i| i.0 >= at)), "no snapshot S over the transfers");
    assert!(holds(&s.w), "S holds the transfers unsequenced");
    let snap = s.w.newest_snapshot(G).unwrap();
    s.heal();
    assert!(s.until(6_000, |w| !holds(w) && applied(w, old) > snap.0 + 1), "G sequenced nothing after S {}", snap.0);
    s.run_ms(2_000);
    assert_eq!(s.balance(b), start / 2 + 3, "D applied the transfers");
    assert_eq!(s.w.newest_snapshot(G), Some(snap), "a newer snapshot landed: S would cover the sequencing");

    s.w.crash(old, false);
    s.w.queue.retain(|Reverse(e)| !matches!(e.event, Event::Restart { node } if node == old));
    let g2 = s.w.restore_group(G, new).expect("no other restore");
    assert!(s.until(120_000, |w| w.restoring.is_none() && serves(w, new, g2)), "the restore did not end");
    s.run_ms(15_000);
    let (left, right) = (s.balance(a), s.balance(b));
    let tail = s.w.history.notes.iter().rev().take(60).rev().cloned().collect::<Vec<_>>().join("\n");
    // G2 is G at S: the debits stand (S holds them), and their credits go
    // out from there.
    assert_eq!((left, right), (start / 2 - 3, start / 2 + 3 + 3), "lost\n{tail}");
}

/// Key `a` moves home from G to D after G's snapshot S, and G is lost. What
/// still comes for it to its old home, G2 now, goes on to D: G2 has a copy of
/// it from S, which must take nothing. So does a transfer that waited for G
/// since before the restore.
#[test]
fn a_restored_group_takes_nothing_for_a_key_that_left_it() {
    // Long enough for a few moves between two snapshots.
    let every = 4 * SNAPSHOT_MS;
    let mut s = Script::with_tune(Tune { snapshot_interval_ms: every, ..SimConfig::default().tune });
    let old = (0..2).find(|i| s.until(10_000, |w| serves(w, *i, G))).expect("G serves on DC 1");
    let new = 1 - old;
    assert!(s.until(10_000, |w| serves(w, 2, D) || serves(w, 3, D)), "D serves");
    let keys = s.w.keys();
    let a = *keys.iter().find(|k| s.w.home_of(**k) == DcId(1)).expect("a key of DC 1");
    let b = *keys.iter().find(|k| s.w.home_of(**k) == DcId(2)).expect("a key of DC 2");
    let to_old_home = KvRequest::Transfer { from: b, to: KeyAt { key: a, dc: DcId(1) }, amount: 1 };
    s.done(KvRequest::Put { key: a, value: 1, if_version: None });
    s.done(KvRequest::Put { key: b, value: 1, if_version: None });
    s.done(to_old_home.clone());
    s.run_ms(2_000);
    let at = applied(&s.w, old);
    assert!(s.until(2 * every, |w| w.newest_snapshot(G).is_some_and(|i| i.0 >= at)), "no snapshot S");
    let snap = s.w.newest_snapshot(G).unwrap();

    // The mover gives some moves up on purpose.
    while s.w.home_of(a) == DcId(1) {
        let epoch = s.w.homes[&a].1 .0;
        s.w.begin_move(MoveUnit::Key(a), (DcId(1), DcId(2)), (G, D), epoch, false);
        assert!(s.until(7_500, |w| w.moving.is_none()), "the move did not end");
    }
    assert_eq!(s.balance(a), 101, "at its new home");
    assert_eq!(s.w.newest_snapshot(G), Some(snap), "a newer snapshot landed: S would know that the key left");
    s.w.crash(old, false);
    s.w.queue.retain(|Reverse(e)| !matches!(e.event, Event::Restart { node } if node == old));
    s.done(to_old_home.clone());
    let g2 = s.w.restore_group(G, new).expect("no other restore");
    assert!(s.until(120_000, |w| w.restoring.is_none() && serves(w, new, g2)), "the restore did not end");
    s.done(to_old_home);
    s.run_ms(15_000);
    assert_eq!(s.balance(a), 103, "both transfers went on to the key's home");
}

/// Key `a` was G's when it stored its snapshot S, went to D and comes back
/// with more in it. G is lost at a step of that, or when it is over: what G2
/// has of `a` from S is old, and D has all of it until G stored it too.
#[test]
fn a_key_on_its_way_back_survives_the_loss_of_its_new_group() {
    for at in [Some(Stage::Activate), Some(Stage::Kept), Some(Stage::Release), None] {
        let mut s = Script::new();
        let old = (0..2).find(|i| s.until(10_000, |w| serves(w, *i, G))).expect("G serves on DC 1");
        assert!(s.until(10_000, |w| serves(w, 2, D) || serves(w, 3, D)), "D serves");
        let keys = s.w.keys();
        let a = *keys.iter().find(|k| s.w.home_of(**k) == DcId(1)).expect("a key of DC 1");
        let b = *keys.iter().find(|k| s.w.home_of(**k) == DcId(2)).expect("a key of DC 2");
        for key in [a, b] {
            s.done(KvRequest::Put { key, value: 1, if_version: None });
        }
        let covers = applied(&s.w, old);
        assert!(s.until(2 * SNAPSHOT_MS, |w| w.newest_snapshot(G).is_some_and(|i| i.0 >= covers)), "no snapshot S");
        s.key_moves(a, DcId(2), None);
        s.done(KvRequest::Transfer { from: b, to: KeyAt { key: a, dc: DcId(2) }, amount: 1 });
        s.run_ms(2_000);
        s.key_moves(a, DcId(1), at);
        s.w.crash(old, false);
        s.w.queue.retain(|Reverse(e)| !matches!(e.event, Event::Restart { node } if node == old));
        let g2 = s.w.restore_group(G, 1 - old).expect("no other restore");
        assert!(s.until(120_000, |w| w.restoring.is_none() && serves(w, 1 - old, g2)), "the restore did not end");
        assert!(s.until(60_000, |w| w.moving.is_none()), "the move did not end");
        // G had stored the key by then, or it went back.
        let home = if matches!(at, None | Some(Stage::Release)) { DcId(1) } else { DcId(2) };
        assert_eq!((s.w.home_of(a), s.balance(a)), (home, 101), "lost at {at:?}");
        s.done(KvRequest::Transfer { from: b, to: KeyAt { key: a, dc: home }, amount: 1 });
        s.run_ms(15_000);
        assert_eq!(s.balance(a), 102, "lost at {at:?}");
    }
}

/// Key `a` is on its way from G to D and served there already, when G is lost.
/// G2 has a copy of it from before, which must take nothing: a transfer that
/// still comes to the old home reaches the key where it lives.
#[test]
fn a_key_that_is_leaving_takes_nothing_in_its_old_groups_place() {
    let mut s = Script::new();
    let old = (0..2).find(|i| s.until(10_000, |w| serves(w, *i, G))).expect("G serves on DC 1");
    assert!(s.until(10_000, |w| serves(w, 2, D) || serves(w, 3, D)), "D serves");
    let keys = s.w.keys();
    let a = *keys.iter().find(|k| s.w.home_of(**k) == DcId(1)).expect("a key of DC 1");
    let b = *keys.iter().find(|k| s.w.home_of(**k) == DcId(2)).expect("a key of DC 2");
    for key in [a, b] {
        s.done(KvRequest::Put { key, value: 1, if_version: None });
    }
    let covers = applied(&s.w, old);
    assert!(s.until(2 * SNAPSHOT_MS, |w| w.newest_snapshot(G).is_some_and(|i| i.0 >= covers)), "no snapshot S");
    s.key_moves(a, DcId(2), Some(Stage::Kept));
    s.w.crash(old, false);
    s.w.queue.retain(|Reverse(e)| !matches!(e.event, Event::Restart { node } if node == old));
    s.done(KvRequest::Transfer { from: b, to: KeyAt { key: a, dc: DcId(1) }, amount: 1 });
    let g2 = s.w.restore_group(G, 1 - old).expect("no other restore");
    assert!(s.until(120_000, |w| w.restoring.is_none() && serves(w, 1 - old, g2)), "the restore did not end");
    assert!(s.until(60_000, |w| w.moving.is_none()), "the move did not end");
    s.run_ms(15_000);
    assert_eq!((s.w.home_of(a), s.balance(a)), (DcId(2), 101), "the transfer is lost");
}

/// G opens its first stream to D after its snapshot S, and D applies three
/// entries of it. G2, restored from S, knows no such stream and numbers its
/// own first entries from 1 too: D takes them as new ones, not as the three
/// it applied. The same when S holds other streams of G.
#[test]
fn a_restored_groups_first_entries_are_not_taken_for_the_old_ones() {
    for streams in [false, true] {
        first_entries_after_the_snapshot(streams);
    }
}

fn first_entries_after_the_snapshot(streams: bool) {
    let mut s = Script::new();
    let old = (0..2).find(|i| s.until(10_000, |w| serves(w, *i, G))).expect("G serves on DC 1");
    let new = 1 - old;
    assert!(s.until(10_000, |w| serves(w, 2, D) || serves(w, 3, D)), "D serves");
    let keys = s.w.keys();
    let ours: Vec<Key> = keys.iter().copied().filter(|k| s.w.home_of(*k) == DcId(1)).collect();
    let b = *keys.iter().find(|k| s.w.home_of(**k) == DcId(2)).expect("a key of DC 2");
    for key in ours.iter().take(2).copied().chain([b]) {
        s.done(KvRequest::Put { key, value: 1, if_version: None });
    }
    if streams {
        s.done(KvRequest::Transfer { from: ours[0], to: KeyAt { key: ours[1], dc: DcId(1) }, amount: 1 });
    }
    let at = applied(&s.w, old);
    assert!(s.until(2 * SNAPSHOT_MS, |w| w.newest_snapshot(G).is_some_and(|i| i.0 >= at)), "no snapshot S");
    let snap = s.w.newest_snapshot(G).unwrap();
    let send = |s: &mut Script| {
        for _ in 0..3 {
            s.done(KvRequest::Transfer { from: ours[0], to: KeyAt { key: b, dc: DcId(2) }, amount: 1 });
        }
        s.run_ms(3_000);
    };
    send(&mut s);
    assert_eq!(s.balance(b), 103, "D applied the old group's");
    assert_eq!(s.w.newest_snapshot(G), Some(snap), "a newer snapshot landed: S would hold the stream");

    s.w.crash(old, false);
    s.w.queue.retain(|Reverse(e)| !matches!(e.event, Event::Restart { node } if node == old));
    let g2 = s.w.restore_group(G, new).expect("no other restore");
    assert!(s.until(120_000, |w| w.restoring.is_none() && serves(w, new, g2)), "the restore did not end");
    send(&mut s);
    assert_eq!(s.balance(b), 106, "the new group's own transfers are lost (streams at S: {streams})");
}

/// A transfer waits on G's stream when snapshot S is taken. D bounces it then,
/// as the key's vshard is frozen, and G records that. G is lost before the key
/// is served again: G2, restored from S, has the transfer on its stream once
/// more, at a place D has consumed. D gives it back, and it lands.
#[test]
fn a_bounce_recorded_after_the_snapshot_is_not_lost_with_the_group() {
    use plinth_core::control::Admin;
    let mut s = Script::new();
    let old = (0..2).find(|i| s.until(10_000, |w| serves(w, *i, G))).expect("G serves on DC 1");
    let far = (2..4).find(|i| s.until(10_000, |w| serves(w, *i, D))).expect("D serves on DC 2");
    let keys = s.w.keys();
    let a = *keys.iter().find(|k| s.w.home_of(**k) == DcId(1)).expect("a key of DC 1");
    let frozen = *keys.iter().find(|k| s.w.home_of(**k) == DcId(2)).expect("a key of DC 2");
    let open = *keys.iter().find(|k| s.w.home_of(**k) == DcId(2) && k.vshard() != frozen.vshard()).expect("a key of another vshard");
    for key in [a, frozen, open] {
        s.done(KvRequest::Put { key, value: 1, if_version: None });
    }
    let transfer = |to| KvRequest::Transfer { from: a, to: KeyAt { key: to, dc: DcId(2) }, amount: 1 };
    for to in [frozen, open] {
        s.done(transfer(to));
    }
    s.run_ms(2_000);
    let unit = MoveUnit::VShard(frozen.vshard());
    let freeze = s.w.add_task(Admin::Freeze { group: D, unit, epoch: 2 }, vec![far], false, false);
    assert!(s.until(10_000, |w| w.task_done(freeze)), "the freeze was not done");

    let stream = plinth_core::StreamKey { src_dc: DcId(1), src_group: G, dst_dc: DcId(2), dst_group: D };
    let recorded = |w: &KvWorld| w.nodes[old].machine.as_ref().and_then(|m| m.leader_state(G)).map(|st| st.outbox_acked(stream).0);
    s.cut_dcs();
    s.done(transfer(frozen));
    let snap = s.snapshot_of(G, old);
    assert_eq!((recorded(&s.w), s.holds(G, old)), (Some(2), false), "S has the transfer on the stream");
    s.heal();
    assert!(s.until(5_000, |w| recorded(w) >= Some(3)), "the bounce was not recorded");
    s.done(transfer(open));
    s.run_ms(1_000);
    assert_eq!((s.balance(open), s.w.newest_snapshot(G)), (102, Some(snap)), "D has heard that G recorded it");

    s.lose(G, old, 1 - old);
    s.run_ms(2_000);
    let unfreeze = s.w.add_task(Admin::Unfreeze { group: D, unit, epoch: 2 }, vec![far], false, false);
    assert!(s.until(10_000, |w| w.task_done(unfreeze)), "the unfreeze was not done");
    s.run_ms(10_000);
    assert_eq!([a, frozen, open].map(|k| s.balance(k)), [97, 102, 102], "the debit of the last transfer is lost with G, its credit is not");
}

/// G is restored as G2 and that as G3 while D's engine is down, so D hears of
/// both at once. It had taken entries of G that no snapshot has, and G2 gave
/// their numbers to its own: G3 has those of G2's snapshot, and D takes them.
#[test]
fn a_group_restored_twice_out_of_a_destinations_reach_loses_nothing() {
    let mut s = Script::new();
    let first = (0..2).find(|i| s.until(10_000, |w| serves(w, *i, G))).expect("G serves on DC 1");
    let second = 1 - first;
    let far = (2..4).find(|i| s.until(10_000, |w| serves(w, *i, D))).expect("D serves on DC 2");
    let keys = s.w.keys();
    let a = *keys.iter().find(|k| s.w.home_of(**k) == DcId(1)).expect("a key of DC 1");
    let b = *keys.iter().find(|k| s.w.home_of(**k) == DcId(2)).expect("a key of DC 2");
    s.done(KvRequest::Put { key: a, value: 1, if_version: None });
    s.done(KvRequest::Put { key: b, value: 1, if_version: None });
    let send = |s: &mut Script, n: usize| {
        for _ in 0..n {
            s.done(KvRequest::Transfer { from: a, to: KeyAt { key: b, dc: DcId(2) }, amount: 1 });
        }
    };
    send(&mut s, 1);
    let snap = s.snapshot_of(G, first);
    send(&mut s, 3);
    s.run_ms(2_000);
    assert_eq!((s.balance(b), s.w.newest_snapshot(G)), (104, Some(snap)), "D applied what the snapshot lacks");

    s.w.crash(far, false);
    s.w.queue.retain(|Reverse(e)| !matches!(e.event, Event::Restart { node } if node == far));
    let g2 = s.lose(G, first, second);
    send(&mut s, 2);
    s.snapshot_of(g2, second);
    assert!(!s.holds(g2, second), "G2 put them on its stream");
    s.w.schedule_in(MS, Event::Restart { node: first });
    s.run_ms(5_000);
    s.lose(g2, second, first);
    s.w.schedule_in(MS, Event::Restart { node: far });
    s.run_ms(20_000);
    assert_eq!((s.balance(a), s.balance(b)), (97, 106), "the transfers G2 took are lost");
}

/// G is restored as G2 and that, before a snapshot of its own, as G3: from the
/// same state. D took entries of G2, and G3 gives their numbers to its own: D
/// takes them too.
#[test]
fn a_group_restored_twice_from_one_snapshot_is_not_taken_for_the_one_before() {
    let mut s = Script::new();
    let first = (0..2).find(|i| s.until(10_000, |w| serves(w, *i, G))).expect("G serves on DC 1");
    let second = 1 - first;
    assert!(s.until(10_000, |w| serves(w, 2, D) || serves(w, 3, D)), "D serves");
    let keys = s.w.keys();
    let a = *keys.iter().find(|k| s.w.home_of(**k) == DcId(1)).expect("a key of DC 1");
    let b = *keys.iter().find(|k| s.w.home_of(**k) == DcId(2)).expect("a key of DC 2");
    s.done(KvRequest::Put { key: a, value: 1, if_version: None });
    s.done(KvRequest::Put { key: b, value: 1, if_version: None });
    let send = |s: &mut Script, n: usize| {
        for _ in 0..n {
            s.done(KvRequest::Transfer { from: a, to: KeyAt { key: b, dc: DcId(2) }, amount: 1 });
        }
        s.run_ms(2_000);
    };
    send(&mut s, 1);
    s.snapshot_of(G, first);
    let g2 = s.lose(G, first, second);
    let base = s.w.newest_snapshot(g2);
    send(&mut s, 3);
    assert_eq!((s.balance(b), s.w.newest_snapshot(g2)), (104, base), "D took entries that no snapshot has");
    s.w.schedule_in(MS, Event::Restart { node: first });
    s.run_ms(1_000);
    assert_eq!(s.w.newest_snapshot(g2), base);
    s.lose(g2, second, first);
    send(&mut s, 2);
    assert_eq!((s.balance(a), s.balance(b)), (97, 106), "G3's own transfers are lost");
}

/// Multi-DC faults of `plinth-sim --door-faults --discovery-outages
/// --learned-cap`: each DC's first front door fails now and then, global
/// discovery goes down now and then (known DCs keep working), and every
/// table learned about other DCs holds 1 or 3 entries. Exactly-once holds
/// through it, with the usual crashes, cuts and leader changes, and the
/// run shows the small tables really evict (`RunResult::learned`): owners
/// and leaders at both caps; links (4 per DC kept, made only for the doors
/// and nodes in use) at cap 1 with 8 DCs. Over the runs at cap 3, entries really
/// bounce (`Moved`) at a destination of another DC and its `Ack.owners`
/// teaches the source the new owner.
#[test]
fn front_door_failures_discovery_outages_and_evictions_lose_nothing() {
    let runs = [
        (3, 3, 1, Voters::THREE),
        (3, 3, 2, Voters::ONE),
        (3, 3, 3, Voters::THREE),
        // A bounce that teaches an owner is rare (one or two in 1,000 seeds of
        // three voters).
        (3, 3, 2129, Voters::THREE),
        (3, 1, 1, Voters::ONE),
        (3, 1, 2, Voters::THREE),
        (8, 1, 1, Voters::THREE),
        (8, 3, 2, Voters::ONE),
    ];
    let mut by_cap = std::collections::BTreeMap::<u64, plinth_node::LearnedCounts>::new();
    for (dcs, cap, seed, voters) in runs {
        let cfg = SimConfig {
            seed,
            dcs,
            voters,
            door_faults: true,
            discovery_outages: true,
            tune: Tune { learned_cap: cap, ..SimConfig::default().tune },
            ..SimConfig::default()
        };
        let r = crate::kv::run(cfg);
        let at = format!("{dcs} DCs, cap {cap}, seed {seed}");
        assert!(r.violations.is_empty(), "{at}: {:?}", r.violations);
        let saw = |what: &str| r.history.notes.iter().any(|n| n.contains(what));
        assert!(saw("front door node") && saw("discovery goes down") && saw("discovery is back"), "{at}: faults not injected");
        let transfers = r.history.ops.iter().filter(|o| matches!(o.request, KvRequest::Transfer { to: KeyAt { dc, .. }, .. } if dc != DcId(1)) && matches!(o.reply, Some(KvReply::Done { .. }))).count();
        assert!(transfers > 0, "{at}: no transfer to another DC went through");
        let l = r.learned;
        if dcs == 8 && cap == 1 {
            assert!(l.links_evicted > 0, "{at}: no link evicted: {l:?}");
        }
        by_cap.entry(cap).or_default().add(l);
    }
    for (cap, l) in &by_cap {
        assert!(l.owners_evicted > 0 && l.leaders_evicted > 0, "cap {cap}: nothing evicted: {l:?}");
    }
    let cap3 = &by_cap[&3];
    assert!(cap3.bounces > 0 && cap3.bounce_owners > 0, "no bounce taught an owner: {cap3:?}");
}

/// More DCs in use than the learned tables hold (8 DCs, every table at 1
/// entry): each discovery answer is used when it arrives. Before, each
/// answer evicted the doors of the DC asked before it, every send waited
/// for its stream's timer and found its DC's doors gone again, and these
/// seeds of `plinth-sim --dcs 8 --learned-cap 1` (with its upload
/// refusals) ended with transfers that never landed: the balance short,
/// the entries still in their outboxes.
#[test]
fn eight_dcs_with_room_for_one_entry_land_every_transfer() {
    for (seed, voters) in [(28, Voters::ONE), (76, Voters::ONE), (87, Voters::THREE), (135, Voters::THREE)] {
        let cfg = SimConfig { seed, dcs: 8, voters, upload_refusals: 0.02, tune: Tune { learned_cap: 1, ..SimConfig::default().tune }, ..SimConfig::default() };
        let r = crate::kv::run(cfg);
        assert!(r.violations.is_empty(), "seed {seed}: {:?}", r.violations);
        assert!(r.learned.owners_evicted > 0 && r.learned.links_evicted > 0, "seed {seed}: nothing evicted: {:?}", r.learned);
    }
}

/// Groups that keep two outbox entries in RAM: those held for a DC no owner
/// is known of go to disk, in its queue too, and come back in order through
/// crashes, partitions and moves.
#[test]
fn held_entries_on_disk_land_in_order_through_faults() {
    use plinth_state::streams::RECORDS_BACK;
    RECORDS_BACK.set(0);
    for (seed, dcs, voters) in [(1, 3, Voters::ONE), (2, 3, Voters::THREE), (3, 8, Voters::ONE), (4, 8, Voters::THREE)] {
        let tune = Tune { learned_cap: 1, outbox_ram_cap: 2, ..SimConfig::default().tune };
        let r = crate::kv::run(SimConfig { seed, dcs, voters, door_faults: true, discovery_outages: true, tune, ..SimConfig::default() });
        assert!(r.violations.is_empty(), "seed {seed}: {:?}", r.violations);
    }
    assert!(RECORDS_BACK.get() > 0, "none came back from disk");
}

/// A chain of restores named in one frame, with room for one pair (every
/// learned table at 1 entry, `Tune::learned_cap`). D streams to G, which
/// is restored as G2 on DC 1's other engine, then G2 as G3 back on the
/// first. D's owner of `a`'s vshard was evicted meanwhile (a transfer to
/// `c`, of another vshard, took the one entry), so its next transfer to
/// `a` asks a front door: the `Located` names G3 and both pairs, G -> G3
/// and G2 -> G3. D must follow G to G3 on its renamed stream. Keeping only
/// the frame's last pair (before 29f6ff1) left successor(G) at G: the
/// transfers opened a new stream to G3, whose mark, adopted from G's
/// stream, took them as duplicates.
#[test]
fn a_chain_of_restores_in_another_dc_loses_nothing_with_room_for_one_pair() {
    let mut s = Script::with_tune(Tune { snapshot_interval_ms: SNAPSHOT_MS, learned_cap: 1, ..SimConfig::default().tune });
    let first = (0..2).find(|i| s.until(10_000, |w| serves(w, *i, G))).expect("G serves on DC 1");
    let second = 1 - first;
    assert!(s.until(10_000, |w| serves(w, 2, D) || serves(w, 3, D)), "D serves");
    let keys = s.w.keys();
    let a = *keys.iter().find(|k| s.w.home_of(**k) == DcId(1)).expect("a key of DC 1");
    let c = *keys.iter().find(|k| s.w.home_of(**k) == DcId(1) && k.vshard() != a.vshard()).expect("a key of DC 1 in another vshard");
    let b = *keys.iter().find(|k| s.w.home_of(**k) == DcId(2)).expect("a key of DC 2");
    for k in [a, b, c] {
        s.done(KvRequest::Put { key: k, value: 1, if_version: None });
    }
    let start = s.balance(a);
    let total = start + s.balance(b) + s.balance(c);
    let to = |key| KeyAt { key, dc: DcId(1) };
    for _ in 0..2 {
        s.done(KvRequest::Transfer { from: b, to: to(a), amount: 1 });
    }
    s.done(KvRequest::Transfer { from: b, to: to(c), amount: 1 });
    s.run_ms(3_000);
    // A snapshot of G over all three: G2 and G3 adopt D's stream at its mark.
    let at = applied(&s.w, first);
    assert!(s.until(2 * SNAPSHOT_MS, |w| w.newest_snapshot(G).is_some_and(|i| i.0 >= at)), "no snapshot of G over the transfers");

    s.w.crash(first, false);
    s.w.queue.retain(|Reverse(e)| !matches!(e.event, Event::Restart { node } if node == first));
    let g2 = s.w.restore_group(G, second).expect("no other restore");
    assert!(s.until(120_000, |w| w.restoring.is_none() && serves(w, second, g2)), "the restore as G2 did not end");
    assert!(s.until(4 * SNAPSHOT_MS, |w| w.newest_snapshot(g2).is_some()), "no snapshot of G2");
    s.w.schedule_in(MS, Event::Restart { node: first });
    s.run_ms(5_000);
    s.w.crash(second, false);
    s.w.queue.retain(|Reverse(e)| !matches!(e.event, Event::Restart { node } if node == second));
    let g3 = s.w.restore_group(g2, first).expect("no other restore");
    assert!(s.until(120_000, |w| w.restoring.is_none() && serves(w, first, g3)), "the restore as G3 did not end");
    s.w.schedule_in(MS, Event::Restart { node: second });
    s.run_ms(5_000);

    for _ in 0..2 {
        s.done(KvRequest::Transfer { from: b, to: to(a), amount: 1 });
    }
    s.run_ms(15_000);
    let (left, mid, right) = (s.balance(a), s.balance(c), s.balance(b));
    let tail = s.w.history.notes.iter().rev().take(60).rev().cloned().collect::<Vec<_>>().join("\n");
    assert_eq!(left + mid + right, total, "a {left} + c {mid} + b {right}: applied twice or lost\n{tail}");
    assert_eq!(left, start + 4, "every transfer to a reached G3\n{tail}");
    s.w.final_reads();
    assert!(s.until(300_000, |w| w.finished), "the run did not finish");
    let violations = check_kv(&s.w.history);
    assert!(violations.is_empty(), "{violations:?}");
}

/// The added cross-DC latency, run by hand: `cargo test --release
/// --workspace cross_dc_latency -- --ignored --nocapture`. Simulated time
/// from a transfer's answer (the debit) to its credit read at the other DC,
/// for the first transfer (the source finds the destination group through
/// a front door: `Locate`, then a forwarded frame) and for later ones (the
/// leader learned from its answer: direct). Prints `BENCH` lines in ms of
/// simulated time; the WAN delay of the world sets the scale.
#[test]
#[ignore]
fn cross_dc_latency() {
    let mut s = Script::new();
    assert!(s.until(10_000, |w| (0..2).any(|i| serves(w, i, G)) && (2..4).any(|i| serves(w, i, D))), "both DCs serve");
    let keys = s.w.keys();
    let a = *keys.iter().find(|k| s.w.home_of(**k) == DcId(1)).expect("a key of DC 1");
    let b = *keys.iter().find(|k| s.w.home_of(**k) == DcId(2)).expect("a key of DC 2");
    s.done(KvRequest::Put { key: a, value: 100, if_version: None });
    s.done(KvRequest::Put { key: b, value: 1, if_version: None });
    let mut took = Vec::new();
    for _ in 0..20 {
        let before = s.balance(b);
        s.done(KvRequest::Transfer { from: a, to: KeyAt { key: b, dc: DcId(2) }, amount: 1 });
        let at = s.w.now;
        while s.balance(b) == before {
            assert!(s.w.now - at < 30_000 * MS, "credit timed out");
            s.run_ms(1);
        }
        took.push((s.w.now - at) / MS);
    }
    let warm = &took[1..];
    let mean = warm.iter().sum::<u64>() as f64 / warm.len() as f64;
    println!("BENCH cross_dc_first_contact {} ms", took[0]);
    println!("BENCH cross_dc_warm_mean {mean:.1} ms");
    // The world's WAN delay is drawn per frame from this range (one way,
    // on top of the LAN delay); printing one draw would say nothing.
    println!("BENCH cross_dc_wan_delay {}..{} ms one way, uniform per frame", WAN_MS.start, WAN_MS.end - 1);
}

/// Bench: 4,000 transfers to another DC given at once, so the stream's
/// window (`INFLIGHT_PER_STREAM`) stays full over the slow link: how long
/// until all of them arrived.
/// `cargo test --release -p plinth-sim cross_dc_full_window -- --ignored --nocapture`
#[test]
#[ignore]
fn cross_dc_full_window() {
    measure_window(false);
}

/// Accumulate a backlog on a severed link. Break it again during
/// recovery to exercise retransmission of unacknowledged credits.
#[test]
#[ignore]
fn cross_dc_backlog_after_partition() {
    measure_window(true);
}

fn measure_window(partition: bool) {
    const N: u64 = 4_000;
    let mut s = Script::with(SimConfig::default().tune, true, 128);
    assert!(s.until(10_000, |w| (0..2).any(|i| serves(w, i, G)) && (2..4).any(|i| serves(w, i, D))), "both DCs serve");
    let keys = s.w.keys();
    // Many sources: one key's balance pays for `INITIAL_BALANCE` transfers.
    let from: Vec<Key> = keys.iter().copied().filter(|k| s.w.home_of(*k) == DcId(1)).collect();
    assert!(from.len() as u64 * plinth_kvtest::INITIAL_BALANCE > N + 100, "{} sources", from.len());
    let b = *keys.iter().find(|k| s.w.home_of(**k) == DcId(2)).expect("a key of DC 2");
    s.done(KvRequest::Put { key: b, value: 1, if_version: None });
    for k in &from {
        s.done(KvRequest::Put { key: *k, value: 1, if_version: None });
    }
    s.done(KvRequest::Transfer { from: from[0], to: KeyAt { key: b, dc: DcId(2) }, amount: 1 });
    s.run_ms(1_000);
    let stream = plinth_core::StreamKey { src_dc: DcId(1), src_group: G, dst_dc: DcId(2), dst_group: D };
    let arrived = |w: &KvWorld| (2..4).filter_map(|i| Some(w.nodes[i].machine.as_ref()?.leader_state(D)?.inbound_applied(stream).0)).max().unwrap_or(0);
    let balance = s.balance(b);
    let before = arrived(&s.w);
    if partition {
        s.cut_dcs();
    }
    let started = s.w.now;
    for i in 0..N as usize {
        s.w.start_op(0, KvRequest::Transfer { from: from[i % from.len()], to: KeyAt { key: b, dc: DcId(2) }, amount: 1 }, false, crate::OP_DEADLINE);
    }
    if partition {
        s.run_ms(2_000);
        assert_eq!(arrived(&s.w), before);
        assert_eq!(s.balance(b), balance);
        s.heal();
        assert!(s.until(30_000, |w| arrived(w) > before), "stream did not resume");
        assert!(arrived(&s.w) < before + N, "expected a partial window");
        s.cut_dcs();
        s.run_ms(1_000);
        s.heal();
    }
    let at = if partition { s.w.now } else { started };
    let mut half = None;
    loop {
        let got = arrived(&s.w) - before;
        let ms = (s.w.now - at) / MS;
        if got >= N / 2 {
            half.get_or_insert(ms);
        }
        assert!(ms <= 60_000 && got <= N, "received {got}/{N} after {ms} ms");
        if got == N {
            println!("BENCH cross_dc_full_window partition={partition} {got} of {N} arrived in {ms} ms after start or final heal, half in {half:?} ms");
            s.run_ms(2_000);
            assert_eq!(s.balance(b), balance + N);
            assert_eq!(arrived(&s.w), before + N);
            return;
        }
        s.run_ms(1);
    }
}
