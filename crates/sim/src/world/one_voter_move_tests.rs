//! Moves between groups of one voter, each on its own engine, while engines
//! die for good: what a unit's old group has is the only sure copy until the
//! new one's is stored. Whatever dies, and whenever, the unit is served in the
//! end with all that was acknowledged before the move.

use super::*;
use crate::helper::Stage;
use crate::kv::{check_kv, KvWorld};
use plinth_kvtest::{KvReply, KvRequest};

const G: GroupId = GroupId((1 << GroupId::DC_SHIFT) | 1);
const H: GroupId = GroupId((1 << GroupId::DC_SHIFT) | 2);
/// Far enough apart that no snapshot lands by itself between two steps.
const SNAPSHOT_MS: u64 = 60_000;

struct Script {
    w: KvWorld,
}

impl Script {
    /// One DC with groups G and H, and one engine more than they need.
    fn new() -> Self {
        let cfg = SimConfig {
            dcs: 1,
            nodes: 3,
            groups: 2,
            keys: 8,
            second_keys: 0,
            clients: 0,
            faults: false,
            moves: false,
            members: false,
            voters: Voters::ONE,
            tune: Tune { snapshot_interval_ms: SNAPSHOT_MS, ..SimConfig::default().tune },
            ..SimConfig::default()
        };
        let mut s = Script { w: crate::kv::world(cfg) };
        for i in 0..s.w.nodes.len() {
            s.w.start_node(i);
        }
        s.w.schedule(MS, Event::AdminTick);
        s.w.schedule(MS, Event::Sample);
        assert!(s.until(30_000, |w| w.bootstrapped() && [G, H].iter().all(|g| engine_of(w, *g).is_some())), "no groups");
        s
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

    fn ask(&mut self, request: KvRequest) -> Option<KvReply> {
        let before = self.w.history.ops.len();
        self.w.start_op(0, request.clone(), false, crate::OP_DEADLINE);
        assert!(self.until(60_000, |w| w.history.ops.len() > before), "{request:?}: no reply\n{}", self.notes());
        self.w.history.ops[before].reply.clone()
    }

    fn put(&mut self, key: Key, value: u64) {
        let r = self.ask(KvRequest::Put { key, value, if_version: None });
        assert!(matches!(r, Some(KvReply::Done { .. })), "{r:?}\n{}", self.notes());
    }

    fn value(&mut self, key: Key) -> u64 {
        match self.ask(KvRequest::Get { key }) {
            Some(KvReply::Value { value, .. }) => value,
            other => panic!("get of {key:?}: {other:?}\n{}", self.notes()),
        }
    }

    /// `g` stores a snapshot over all it has applied.
    fn store(&mut self, g: GroupId) {
        let at = applied(&self.w, g);
        assert!(self.until(2 * SNAPSHOT_MS, |w| w.newest_snapshot(g).is_some_and(|i| i.0 >= at)), "no snapshot of {g:?}");
    }

    /// `g`'s engine dies for good; `g` starts again on engine `on`.
    fn lose(&mut self, g: GroupId, on: usize) -> GroupId {
        let node = engine_of(&self.w, g).expect("it serves");
        self.w.crash(node, false);
        self.w.queue.retain(|Reverse(e)| !matches!(e.event, Event::Restart { node: n } if n == node));
        let to = self.w.restore_group(g, on).expect("no other restore");
        assert!(self.until(120_000, |w| w.restoring.is_none() && engine_of(w, to) == Some(on)), "the restore did not end\n{}", self.notes());
        to
    }

    fn move_vshard(&mut self, v: VShardId, to: GroupId) {
        let (from, epoch) = self.w.maps[&DcId(1)][&v];
        self.w.begin_move(MoveUnit::VShard(v), (DcId(1), DcId(1)), (from, to), epoch.0, true);
    }

    /// Move `v` to `to`, again if the mover gives a move up on purpose.
    fn moved(&mut self, v: VShardId, to: GroupId) {
        while self.owner(v) != to {
            self.move_vshard(v, to);
            assert!(self.until(60_000, |w| w.moving.is_none()), "the move did not end\n{}", self.notes());
        }
    }

    fn owner(&self, v: VShardId) -> GroupId {
        self.w.maps[&DcId(1)][&v].0
    }

    fn notes(&self) -> String {
        self.w.history.notes.iter().rev().take(60).rev().cloned().collect::<Vec<_>>().join("\n")
    }

    /// The last checks of a run.
    fn finish(mut self) {
        self.w.final_reads();
        assert!(self.until(300_000, |w| w.finished), "the run did not finish");
        let violations = check_kv(&self.w.history);
        assert!(violations.is_empty(), "{violations:?}\n{}", self.notes());
    }
}

/// The engine that serves `g`.
fn engine_of(w: &KvWorld, g: GroupId) -> Option<usize> {
    w.nodes.iter().position(|n| n.machine.as_ref().is_some_and(|m| m.group_status(g).is_some_and(|s| s.role == plinth_core::control::Role::Leader && !s.loading)))
}

fn applied(w: &KvWorld, g: GroupId) -> u64 {
    w.nodes.iter().filter_map(|n| n.machine.as_ref()?.leader_state(g)).map(|st| st.applied().0).max().unwrap_or(0)
}

/// Whether the leader of `g` has anything of `v`.
fn has(w: &KvWorld, g: GroupId, v: VShardId) -> bool {
    w.nodes.iter().filter_map(|n| n.machine.as_ref()).find_map(|m| m.debug_holds(g, v)).unwrap_or(false)
}

/// A key of group G, not the only one of the group's vshards.
fn key_of_g(s: &Script) -> Key {
    *s.w.keys().iter().find(|k| s.owner(k.vshard()) == G).expect("a key of G")
}

fn spare(s: &Script) -> usize {
    (0..3).find(|i| s.w.nodes[*i].machine.is_some() && ![G, H].iter().any(|g| engine_of(&s.w, *g) == Some(*i))).expect("a spare engine")
}

/// The move of a vshard from G to H has just ended, and H has not stored a
/// snapshot by itself since: its engine dies, or G's and then H's.
#[test]
fn a_moved_vshard_survives_the_loss_of_its_engines() {
    for both in [false, true] {
        let mut s = Script::new();
        let key = key_of_g(&s);
        s.put(key, 1);
        s.store(G);
        s.put(key, 2);
        s.moved(key.vshard(), H);
        let on = spare(&s);
        if both {
            s.lose(G, on);
        }
        let h2 = s.lose(H, on);
        assert_eq!((s.owner(key.vshard()), s.value(key)), (h2, 2), "both {both}\n{}", s.notes());
        s.finish();
    }
}

/// H had the vshard once, and its snapshot is from then. It comes back to H,
/// whose engine dies at each step from the commit on: what H had of the vshard
/// long ago is not what came with the move.
#[test]
fn a_target_restored_from_long_ago_does_not_serve_what_it_had() {
    for stage in [Stage::Activate, Stage::Kept, Stage::Release] {
        let mut s = Script::new();
        let key = *s.w.keys().iter().find(|k| s.owner(k.vshard()) == H).expect("a key of H");
        let v = key.vshard();
        s.put(key, 1);
        s.store(H);
        s.moved(v, G);
        s.put(key, 2);
        while s.owner(v) == G && s.w.moving.is_none() {
            s.move_vshard(v, H);
            // The mover gives some moves up on purpose.
            assert!(s.until(60_000, |w| w.moving.as_ref().is_none_or(|m| m.stage() == stage)), "never at {stage:?}\n{}", s.notes());
        }
        let on = spare(&s);
        let h2 = s.lose(H, on);
        assert!(s.until(60_000, |w| w.moving.is_none()), "the move did not end\n{}", s.notes());
        assert_eq!(s.value(key), 2, "lost at {stage:?}\n{}", s.notes());
        assert_eq!(s.owner(v), if stage == Stage::Release { h2 } else { G }, "lost at {stage:?}");
        assert!(s.until(30_000, |w| [G, h2].iter().filter(|g| has(w, **g, v)).count() == 1), "two copies are kept\n{}", s.notes());
        s.finish();
    }
}

/// G gave a vshard to H after its snapshot, and is restored from that: the
/// copy it has again goes, but not before H has stored its own.
#[test]
fn a_restored_group_lets_go_what_it_gave_away_once_that_is_stored() {
    let mut s = Script::new();
    let key = key_of_g(&s);
    let v = key.vshard();
    s.put(key, 1);
    s.store(G);
    s.moved(v, H);
    s.put(key, 2);
    let on = spare(&s);
    let g2 = s.lose(G, on);
    assert!(has(&s.w, g2, v), "its snapshot is from before the move");
    assert!(s.until(30_000, |w| !has(w, g2, v)), "a copy nobody serves is kept for ever\n{}", s.notes());
    assert_eq!((s.owner(v), s.value(key)), (H, 2));
    s.finish();
}

/// The vshard is sent back to G at once, while G still has the copy from
/// before. G takes no import of it: that move ends, and the next one works.
#[test]
fn a_vshard_comes_back_to_a_restored_group_that_still_has_its_old_copy() {
    let mut s = Script::new();
    let key = key_of_g(&s);
    let v = key.vshard();
    s.put(key, 1);
    s.store(G);
    s.moved(v, H);
    s.put(key, 2);
    let on = spare(&s);
    let g2 = s.lose(G, on);
    assert!(has(&s.w, g2, v), "its snapshot is from before the move");
    s.move_vshard(v, g2);
    assert!(s.until(180_000, |w| w.moving.is_none()), "the move did not end\n{}", s.notes());
    assert_eq!((s.owner(v), s.value(key)), (H, 2));
    assert!(s.until(30_000, |w| !has(w, g2, v)), "the old copy is kept for ever\n{}", s.notes());
    s.moved(v, g2);
    assert_eq!((s.owner(v), s.value(key)), (g2, 2));
    s.finish();
}
