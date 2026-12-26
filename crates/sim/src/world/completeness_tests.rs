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

/// Damaging a log file on a non-voting read replica must not poison
/// `World::behind`: `others_whole` must stay true and a later single-voter
/// power loss must not record a spurious double loss or excuse a lost commit.
/// Damaging an actual voter's log still records that voter in `World::behind`.
#[test]
fn damage_log_on_non_voter_does_not_poison_behind() {
    let cfg = SimConfig {
        dcs: 1,
        nodes: 3,
        readers: 1,
        groups: 1,
        sync_on_commit: Some(false),
        ..SimConfig::default()
    };
    let mut w = World::<Shown, KvSim>::new(cfg, Box::new(|_, _| leader(0, 0, 0)));
    let g = *w.groups.keys().next().expect("one group");
    let voters = w.groups[&g].clone();
    assert_eq!(voters.len(), 3);
    let reader = (0..w.nodes.len()).find(|&i| w.is_reader(i)).expect("read replica");
    assert!(!voters.contains(&reader));

    let path = format!("log/{}/000001.log", g.0);
    w.nodes[reader].disk.put_durable(&path, vec![0xAB; 8192]);
    w.nodes[voters[1]].disk.put_durable(&path, vec![0xAB; 8192]);
    w.faults_on = true;

    let mut damaged = false;
    for step in 1..=200 {
        w.now = step * MS;
        w.damage_log(reader);
        if w.history.notes.iter().any(|n| n.contains("damaged:")) {
            damaged = true;
            break;
        }
    }
    assert!(damaged, "expected damage_log to damage reader's log file");
    assert!(!w.behind.contains_key(&(g, reader)), "non-voter read replica must not enter behind");
    assert!(w.others_whole(g, voters[0]), "others_whole must stay true after reader log damage");

    w.unguarded.insert(g);
    let at = w.now + MS;
    w.now = at;
    w.note_power_loss(voters[0]);
    assert!(
        w.double_losses.get(&g).is_none_or(Vec::is_empty),
        "single-voter power loss must not pair with damaged reader: {:?}",
        w.double_losses.get(&g)
    );
    assert!(!w.double_loss_allowed(g, at), "single-voter power loss must not be excused as double loss");

    // Damaging an actual voter's log still records that voter in `behind`.
    w.behind.clear();
    w.history.notes.clear();
    let mut voter_damaged = false;
    for step in 1..=200 {
        w.now = at + step * MS;
        w.damage_log(voters[1]);
        if w.history.notes.iter().any(|n| n.contains("damaged:")) {
            voter_damaged = true;
            break;
        }
    }
    assert!(voter_damaged, "expected damage_log to damage voter's log file");
    assert!(w.behind.contains_key(&(g, voters[1])), "damaged voter must enter behind");
    assert!(!w.others_whole(g, voters[0]), "others_whole must be false while another voter is behind");
}

/// Removing a voter that is still in `World::behind` via `drive_members`
/// (e.g. while down after a power loss, then replaced by a fresh voter under
/// `Extra::fresh_voters`) must prune `(g, victim)` from `World::behind` so
/// `others_whole` stays true and a later single-voter power loss is not
/// excused as a double loss.
#[test]
fn drive_members_prunes_removed_voter_from_behind() {
    let cfg = SimConfig {
        dcs: 1,
        nodes: 4,
        groups: 1,
        clients: 0,
        faults: false,
        moves: false,
        members: true,
        sync_on_commit: Some(false),
        extra: Extra { fresh_voters: true, ..Extra::default() },
        ..SimConfig::default()
    };
    let mut w = crate::kv::world(cfg);
    let g = *w.groups.keys().next().expect("one group");
    let initial = w.groups[&g].clone();
    assert_eq!(initial.len(), 3);
    for i in 0..w.nodes.len() {
        w.start_node(i);
    }
    w.schedule(MS, Event::AdminTick);
    let run_until = |w: &mut crate::kv::KvWorld, max_ms: u64, pred: &dyn Fn(&crate::kv::KvWorld) -> bool| -> bool {
        let end = w.now + max_ms * MS;
        while w.now < end {
            if pred(w) {
                return true;
            }
            let Some(Reverse(s)) = w.queue.pop() else { break };
            w.now = s.at;
            w.handle(s.event);
        }
        pred(w)
    };
    assert!(run_until(&mut w, 30_000, &|w| w.bootstrapped()), "cluster did not bootstrap");

    w.faults_on = true;
    assert!(run_until(&mut w, 60_000, &|w| w.member_change.is_some()), "member change did not start");
    w.faults_on = false;

    let victim = w
        .history
        .notes
        .iter()
        .rev()
        .find_map(|n| {
            let rest = n.split(" removes node ").nth(1)?;
            let one_based: usize = rest.split_whitespace().next()?.parse().ok()?;
            one_based.checked_sub(1)
        })
        .expect("member change note names victim");
    assert!(initial.contains(&victim));

    // Crash `victim` with power loss and hold it down so `(g, victim)` enters
    // `World::behind` and stays there while the remaining two voters remove it.
    w.planner.dead.insert(victim, u64::MAX);
    w.crash(victim, true);
    assert!(w.behind.contains_key(&(g, victim)), "power loss must record victim in behind");

    assert!(run_until(&mut w, 30_000, &|w| !w.groups[&g].contains(&victim)), "victim was not removed");
    assert!(!w.behind.contains_key(&(g, victim)), "removed voter must be pruned from behind");

    assert!(run_until(&mut w, 30_000, &|w| w.member_changes_done == 1), "member change did not finish");
    assert!(!w.groups[&g].contains(&victim), "fresh_voters should replace victim with spare");
    let survivor = w.groups[&g][0];
    assert!(w.others_whole(g, survivor), "others_whole must not be suppressed by removed voter");

    w.unguarded.insert(g);
    let at = w.now + MS;
    w.now = at;
    w.note_power_loss(survivor);
    assert!(
        w.double_losses.get(&g).is_none_or(Vec::is_empty),
        "single-voter power loss must not pair with removed voter: {:?}",
        w.double_losses.get(&g)
    );
    assert!(!w.double_loss_allowed(g, at), "single-voter power loss must not be excused as double loss");
}

/// Power loss on a live voter that was already removed from `g` while
/// partitioned (so its own `debug_raft()` still reports `voter: true`), or on a
/// voter of a fenced/restored group, must NOT re-insert it into `World::behind`
/// or pair with a later single-voter power loss to excuse a lost commit.
#[test]
fn power_loss_on_removed_partitioned_voter_does_not_reinsert_behind() {
    // Part 1: real cluster — partition `victim` while it is still up, let the
    // remaining majority remove it from `g`, then power-loss `victim`.
    let cfg = SimConfig {
        dcs: 1,
        nodes: 4,
        groups: 1,
        clients: 0,
        faults: false,
        moves: false,
        members: true,
        sync_on_commit: Some(false),
        extra: Extra { fresh_voters: true, ..Extra::default() },
        ..SimConfig::default()
    };
    let mut w = crate::kv::world(cfg);
    let g = *w.groups.keys().next().expect("one group");
    let initial = w.groups[&g].clone();
    assert_eq!(initial.len(), 3);
    for i in 0..w.nodes.len() {
        w.start_node(i);
    }
    w.schedule(MS, Event::AdminTick);
    let run_until = |w: &mut crate::kv::KvWorld, max_ms: u64, pred: &dyn Fn(&crate::kv::KvWorld) -> bool| -> bool {
        let end = w.now + max_ms * MS;
        while w.now < end {
            if pred(w) {
                return true;
            }
            let Some(Reverse(s)) = w.queue.pop() else { break };
            w.now = s.at;
            w.handle(s.event);
        }
        pred(w)
    };
    assert!(run_until(&mut w, 30_000, &|w| w.bootstrapped()), "cluster did not bootstrap");

    w.faults_on = true;
    assert!(run_until(&mut w, 60_000, &|w| w.member_change.is_some()), "member change did not start");
    w.faults_on = false;

    let victim = w
        .history
        .notes
        .iter()
        .rev()
        .find_map(|n| {
            let rest = n.split(" removes node ").nth(1)?;
            let one_based: usize = rest.split_whitespace().next()?.parse().ok()?;
            one_based.checked_sub(1)
        })
        .expect("member change note names victim");
    assert!(initial.contains(&victim));

    // Isolate `victim` permanently (without auto-heal) while keeping it UP so
    // it never hears the removal conf change.
    for n in 0..w.nodes.len() {
        if n != victim {
            *w.cuts.entry(pair(victim, n)).or_insert(0) += 1;
        }
    }
    *w.cut_off.entry(victim).or_insert(0) += 1;
    let doomed: Vec<u64> = w
        .links
        .iter()
        .filter(|(_, l)| l.open)
        .filter_map(|(c, l)| {
            let End::Node(a) = l.owner else { return None };
            let End::Node(b) = w.links.get(&l.peer)?.owner else { return None };
            w.cut(a, b).then_some(*c)
        })
        .collect();
    for c in doomed {
        w.close(c);
    }

    assert!(run_until(&mut w, 30_000, &|w| !w.groups[&g].contains(&victim)), "victim was not removed");
    assert!(w.node_up(victim), "partitioned victim should still be up");
    assert!(
        w.nodes[victim]
            .machine
            .as_ref()
            .is_some_and(|m| m.debug_raft().into_iter().any(|(h, v)| h == g && v.voter)),
        "partitioned removed voter should still report voter=true in debug_raft"
    );
    assert!(!w.behind.contains_key(&(g, victim)));

    // Power loss on the already-removed partitioned voter must NOT re-insert
    // `(g, victim)` into `World::behind`.
    w.crash(victim, true);
    assert!(
        !w.behind.contains_key(&(g, victim)),
        "power loss on already-removed voter must not re-insert it into behind"
    );
    let survivor = w.groups[&g][0];
    assert!(w.others_whole(g, survivor), "others_whole must stay true after removed voter power loss");

    w.unguarded.insert(g);
    let at = w.now + MS;
    w.now = at;
    w.note_power_loss(survivor);
    assert!(
        w.double_losses.get(&g).is_none_or(Vec::is_empty),
        "single-voter power loss must not pair with removed voter: {:?}",
        w.double_losses.get(&g)
    );
    assert!(!w.double_loss_allowed(g, at), "single-voter power loss must not be excused as double loss");

    // Part 2: fenced/restored group — power loss on a still-up old voter whose
    // machine still reports `voter: true` for the fenced group must not enter `behind`.
    let mut sw = world(false);
    let old = sw.groups[&G][0];
    sw.behind.clear();
    sw.groups.insert(G, Vec::new());
    sw.restored.insert(G, GroupId(G.0 + 1));
    sw.crash(old, true);
    assert!(!sw.behind.contains_key(&(G, old)), "power loss on voter of fenced/restored group must not enter behind");
}
