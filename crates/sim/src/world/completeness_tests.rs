//! The leader completeness check (`World::check_leader_completeness`) and
//! what an allowed loss is looked up by, on members that show the Raft
//! views the test gives them.

use super::*;
use plinth_core::control::Role;
use crate::kv::KvSim;

const G: GroupId = GroupId((1 << GroupId::DC_SHIFT) | 1);
const V: VShardId = VShardId(3);

/// A member of `G`: its Raft view, and the terms of its log by index.
struct Shown {
    view: RaftView,
    log: BTreeMap<u64, u64>,
}

impl Machine for Shown {
    fn handle(&mut self, _: Mono, _: u64, _: Input, _: &mut Vec<Output>) {}
    fn should_exit(&self) -> bool {
        false
    }
}

impl SimMachine for Shown {
    fn debug_active(&self) -> Vec<(GroupId, VShardId)> {
        if self.view.leader { vec![(G, V)] } else { Vec::new() }
    }
    fn debug_raft(&self) -> Vec<(GroupId, RaftView)> {
        vec![(G, self.view)]
    }
    fn debug_term(&self, _: GroupId, index: u64) -> Option<u64> {
        self.log.get(&index).copied()
    }
}

/// A leader of `term` that knows `commit` committed; its log, all of term 1,
/// ends at `last_index`.
fn leader(term: u64, commit: u64, last_index: u64) -> Shown {
    let view = RaftView { leader: true, term, commit, last_index, unguarded: 0, voter: true, guarded: false, time: plinth_core::LogTime(0) };
    Shown { view, log: (1..=last_index).map(|i| (i, 1)).collect() }
}

fn world(sync_on_commit: bool) -> World<Shown, KvSim> {
    let cfg = SimConfig { sync_on_commit: Some(sync_on_commit), ..SimConfig::default() };
    let mut w = World::<Shown, KvSim>::new(cfg, Box::new(|_, _| leader(0, 0, 0)));
    let follower = || Shown { view: RaftView { leader: false, ..leader(0, 0, 0).view }, log: BTreeMap::new() };
    for i in w.groups[&G].clone() {
        w.nodes[i].machine = Some(follower());
    }
    w
}

/// Entry 10 is committed under term 1. The leader of term 2 holds it and
/// does not know it committed; the one of term 3 lacks it: a lost write,
/// also when no leader reported a commit in between.
fn third_leader_lacks_entry_10(w: &mut World<Shown, KvSim>) {
    let voters = w.groups[&G].clone();
    for (n, (i, shown)) in voters.iter().zip([leader(1, 10, 10), leader(2, 8, 10), leader(3, 8, 9)]).enumerate() {
        assert!(w.history.lost_commits.is_empty() && w.history.allowed_losses.is_empty(), "leader {n}");
        w.now += MS;
        w.nodes[*i].machine = Some(shown);
        w.check_leader_completeness(*i);
    }
}

#[test]
fn a_leader_with_a_lower_commit_leaves_the_committed_entry_checked() {
    let mut w = world(true);
    third_leader_lacks_entry_10(&mut w);
    assert_eq!(w.history.lost_commits.len(), 1, "{:?}", w.history.lost_commits);
    assert!(w.history.lost_commits[0].0.contains("lacks committed entry 10"), "{:?}", w.history.lost_commits);
}

/// An allowed loss excuses what its group served up to the leader without
/// the entry, not only up to the entry's commit.
#[test]
fn an_allowed_loss_is_dated_when_it_is_seen() {
    let mut w = world(false);
    let voters = w.groups[&G].clone();
    w.unguarded.insert(G);
    for i in &voters[..2] {
        w.now = 2 * MS;
        w.note_power_loss(*i);
    }
    w.now = 0;
    third_leader_lacks_entry_10(&mut w);
    assert!(w.history.lost_commits.is_empty(), "{:?}", w.history.lost_commits);
    let dated: Vec<u64> = w.history.allowed_losses.iter().map(|l| l.at_ns).collect();
    assert_eq!(dated, vec![3 * MS], "the third leader's time");
}

/// What a leader served for less than the time between two samples is
/// recorded when a node loses power: the loss may be of its writes.
#[test]
fn a_power_loss_records_what_the_group_served() {
    let mut w = world(false);
    let i = w.groups[&G][0];
    w.nodes[i].machine = Some(leader(1, 10, 10));
    assert!(w.history.active.is_empty());
    w.crash(i, true);
    let served: Vec<(GroupId, VShardId)> = w.history.active.iter().flat_map(|s| s.active.iter().map(|a| (a.2, a.3))).collect();
    assert_eq!(served, vec![(G, V)]);
}

/// A key that moved home into `G` when `commit` was committed there.
fn key_came(w: &mut World<Shown, KvSim>, key: Key, commit: u64) {
    w.committed.insert(G, Committed { index: commit, term: 1, leader_term: 1, at: w.now });
    let from = GroupId((2 << GroupId::DC_SHIFT) | 1);
    w.homes.insert(key, (DcId(1), DirEpoch(2)));
    w.begin_move(MoveUnit::Key(key), (DcId(2), DcId(1)), (from, G), 1, false);
    w.finish_move();
}

/// A rescue that loses entries loses the keys that came with them: their
/// old homes let them go. What the snapshot or the last copy has is not
/// lost, whichever of them goes further.
#[test]
fn a_key_that_came_after_what_a_rescue_restores_is_lost() {
    for (snapshot, last_copy) in [(12, 5), (5, 12)] {
        let mut w = world(true);
        let (kept, gone) = (Key::new(0, 1), Key::new(0, 2));
        key_came(&mut w, kept, 12);
        key_came(&mut w, gone, 13);
        let i = w.groups[&G][0];
        w.nodes[i].machine = Some(Shown { view: RaftView { leader: false, ..leader(1, last_copy, last_copy).view }, ..leader(1, last_copy, last_copy) });
        w.helpers[i].roles.insert(G, Role::NoLeader);
        w.note_rescue(G, GroupId(G.0 + 1), i, LogIndex(snapshot));
        assert!(w.history.lossy_rescue);
        assert_eq!((w.history.lost(kept), w.history.lost(gone)), (false, true), "snapshot {snapshot}, last copy {last_copy}");
    }
}

/// Aborted or rolled-back home moves keep the key at its source DC:
/// `finish_move` must not record `note_came(key, to)`, so a later lossy
/// rescue of the target group never falsely marks the key lost/unserved.
#[test]
fn aborted_or_rolled_back_home_move_does_not_record_came() {
    let mut w = world(true);
    let from = GroupId((2 << GroupId::DC_SHIFT) | 1);
    let aborted = Key::new(0, 10);
    let rolled_back = Key::new(0, 11);
    let committed = Key::new(0, 12);
    w.committed.insert(G, Committed { index: 13, term: 1, leader_term: 1, at: w.now });

    // 1. Aborted home move (`crash_mover` on `Commit::Before` -> `abort_swap`).
    w.homes.insert(aborted, (DcId(2), DirEpoch(1)));
    w.begin_move(MoveUnit::Key(aborted), (DcId(2), DcId(1)), (from, G), 1, false);
    w.crash_mover();
    assert_eq!(w.home_of(aborted), DcId(2));
    w.finish_move();
    assert!(!w.came.contains_key(&aborted), "aborted move must not record came");

    // 2. Rolled-back home move (directory returned to source DC before `finish_move`).
    w.homes.insert(rolled_back, (DcId(2), DirEpoch(2)));
    w.begin_move(MoveUnit::Key(rolled_back), (DcId(2), DcId(1)), (from, G), 1, false);
    w.finish_move();
    assert!(!w.came.contains_key(&rolled_back), "rolled-back move must not record came");

    // 3. Committed home move (directory swapped to dst DC) still records `came`.
    w.homes.insert(committed, (DcId(1), DirEpoch(2)));
    w.begin_move(MoveUnit::Key(committed), (DcId(2), DcId(1)), (from, G), 1, false);
    w.finish_move();
    assert_eq!(w.came.get(&committed), Some(&(G, LogIndex(13))));

    // Lossy rescue of `G` marks only `committed` lost, never `aborted` or `rolled_back`.
    let i = w.groups[&G][0];
    w.nodes[i].machine = Some(Shown { view: RaftView { leader: false, ..leader(1, 5, 5).view }, ..leader(1, 5, 5) });
    w.helpers[i].roles.insert(G, Role::NoLeader);
    w.note_rescue(G, GroupId(G.0 + 1), i, LogIndex(5));
    assert!(w.history.lossy_rescue);
    assert!(!w.history.lost(aborted), "aborted home move must not be falsely excused on target rescue");
    assert!(!w.history.lost(rolled_back), "rolled-back home move must not be falsely excused on target rescue");
    assert!(w.history.lost(committed));
}
