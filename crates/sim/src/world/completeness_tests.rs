//! The leader completeness check (`World::check_leader_completeness`) and
//! what an allowed loss is looked up by, on members that show the Raft
//! views the test gives them.

use super::*;
use plinth_core::control::{Admin, Role};
use crate::kv::KvSim;

const G: GroupId = GroupId((1 << GroupId::DC_SHIFT) | 1);
const V: VShardId = VShardId(3);

/// A member of `G`: its Raft view, the terms of its log by index, and its
/// applied non-joint voters (empty while in a joint configuration).
struct Shown {
    view: RaftView,
    log: BTreeMap<u64, u64>,
    voters: Vec<NodeId>,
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
    fn debug_voters(&self, group: GroupId) -> Vec<NodeId> {
        if group == G { self.voters.clone() } else { Vec::new() }
    }
    fn debug_term(&self, _: GroupId, index: u64) -> Option<u64> {
        self.log.get(&index).copied()
    }
}

/// A leader of `term` that knows `commit` committed; its log, all of term 1,
/// ends at `last_index`.
fn leader(term: u64, commit: u64, last_index: u64) -> Shown {
    let view = RaftView { leader: true, term, commit, last_index, unguarded: 0, voter: true, guarded: false, time: plinth_core::LogTime(0) };
    Shown { view, log: (1..=last_index).map(|i| (i, 1)).collect(), voters: Vec::new() }
}

fn world(sync_on_commit: bool) -> World<Shown, KvSim> {
    let cfg = SimConfig { sync_on_commit: Some(sync_on_commit), ..SimConfig::default() };
    let mut w = World::<Shown, KvSim>::new(cfg, Box::new(|_, _| leader(0, 0, 0)));
    let follower = || Shown { view: RaftView { leader: false, ..leader(0, 0, 0).view }, log: BTreeMap::new(), voters: Vec::new() };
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
    assert!(
        run_until(&mut w, 15_000, &|w| {
            w.groups[&g].iter().all(|&n| {
                w.nodes[n].machine.as_ref().is_some_and(|m| {
                    m.debug_voters(g).len() >= 3 && m.debug_raft().into_iter().any(|(h, r)| h == g && r.voter)
                })
            })
        }),
        "replacement voters did not apply 3-voter conf"
    );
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
    assert!(!w.others_whole(g, survivor), "others_whole must be false while group has fewer than 3 voters");

    assert!(run_until(&mut w, 30_000, &|w| w.member_changes_done == 1), "member change did not finish");
    assert!(
        run_until(&mut w, 15_000, &|w| {
            w.groups[&g].iter().all(|&n| {
                w.nodes[n].machine.as_ref().is_some_and(|m| {
                    m.debug_voters(g).len() >= 3 && m.debug_raft().into_iter().any(|(h, r)| h == g && r.voter)
                })
            })
        }),
        "replacement voters did not apply 3-voter conf"
    );
    assert!(!w.behind.contains_key(&(g, victim)));
    assert!(w.others_whole(g, survivor), "others_whole must stay true once back to 3 applied voters");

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

/// `votes_in` must recognize a newly promoted voter `i` (before `World::groups`
/// records it) during:
///
/// 1. a joint configuration (`CopyStep::Swap`, where `debug_voters` is empty),
/// 2. when `i` itself leads `G` (even if an older leader in `World::groups` has
///    not stepped down yet, or all recorded voters are followers), and
/// 3. during a leaderless election window after the old leader crashed.
///
/// Stale partitioned removed voters must still stay excluded.
#[test]
fn votes_in_includes_newly_promoted_voter_during_joint_conf_leadership_and_leaderless() {
    let cfg = SimConfig {
        dcs: 1,
        nodes: 4,
        groups: 1,
        sync_on_commit: Some(false),
        ..SimConfig::default()
    };
    let mut w = World::<Shown, KvSim>::new(cfg, Box::new(|_, _| leader(0, 0, 0)));
    assert_eq!(*w.groups.keys().next().expect("one group"), G);
    let initial = w.groups[&G].clone();
    assert_eq!(initial.len(), 3);
    let promoted = (0..w.nodes.len()).find(|n| !initial.contains(n)).expect("fourth node");
    let (a, b, old) = (initial[0], initial[1], initial[2]);
    let mk = |is_leader: bool, term: u64, commit: u64, voters: Vec<NodeId>| Shown {
        view: RaftView { leader: is_leader, ..leader(term, commit, commit).view },
        log: (1..=commit).map(|i| (i, term)).collect(),
        voters,
    };

    // 1. Joint configuration (`CopyStep::Swap`): `debug_voters` returns `[]`
    // while `w.groups[&G]` still holds `[a, b, old]`.
    w.nodes[a].machine = Some(mk(true, 2, 10, Vec::new()));
    w.nodes[b].machine = Some(mk(false, 2, 10, Vec::new()));
    w.nodes[old].machine = Some(mk(false, 2, 10, Vec::new()));
    w.nodes[promoted].machine = Some(mk(false, 2, 10, Vec::new()));
    assert!(
        w.votes_in(promoted).contains(&G),
        "votes_in must include group during joint configuration (empty debug_voters)"
    );
    w.unguarded.insert(G);
    w.now = 10 * MS;
    w.note_power_loss(a);
    w.now = 11 * MS;
    w.note_power_loss(promoted);
    assert!(w.behind.contains_key(&(G, promoted)), "joint-conf voter must enter behind on power loss");
    assert!(w.double_loss_allowed(G, 11 * MS), "joint-conf double power loss must be allowed");

    // 2. Newly promoted voter `promoted` is itself the live leader (recorded
    // voters are `[a, b]`): first with a stale lower-term leader on `a`, then
    // with all recorded voters as followers.
    w.behind.clear();
    w.double_losses.clear();
    w.groups.insert(G, vec![a, b]);
    let ab = w.node_ids(&[a, b]);
    let abp = w.node_ids(&[a, b, promoted]);
    w.nodes[a].machine = Some(mk(true, 2, 10, ab.clone()));
    w.nodes[b].machine = Some(mk(false, 3, 12, abp.clone()));
    w.nodes[old].machine = None;
    w.nodes[promoted].machine = Some(mk(true, 3, 12, abp.clone()));
    assert!(
        w.votes_in(promoted).contains(&G),
        "votes_in must include group when newly promoted voter leads over stale lower-term leader"
    );
    w.nodes[a].machine = Some(mk(false, 3, 12, abp.clone()));
    assert!(
        w.votes_in(promoted).contains(&G),
        "votes_in must include group when newly promoted voter is sole live leader"
    );
    w.now = 20 * MS;
    w.note_power_loss(a);
    w.now = 21 * MS;
    w.note_power_loss(promoted);
    assert!(w.behind.contains_key(&(G, promoted)));
    assert!(w.double_loss_allowed(G, 21 * MS));

    // 3. Leaderless election window after old leader `a` crashes with power loss.
    w.behind.clear();
    w.double_losses.clear();
    w.nodes[a].machine = None;
    w.behind.insert((G, a), vec![30 * MS]);
    w.nodes[b].machine = Some(mk(false, 3, 11, ab.clone()));
    w.nodes[promoted].machine = Some(mk(false, 3, 12, abp));
    assert!(
        w.votes_in(promoted).contains(&G),
        "votes_in must include newly promoted voter during leaderless election window"
    );
    w.now = 31 * MS;
    w.note_power_loss(promoted);
    assert!(w.behind.contains_key(&(G, promoted)));
    assert!(w.double_loss_allowed(G, 31 * MS));

    // Sanity: a stale partitioned removed voter (`old`) excluded by an up-to-date
    // non-joint leader must still be omitted from `votes_in`.
    let abo = w.node_ids(&[a, b, old]);
    w.nodes[a].machine = Some(mk(true, 4, 20, ab.clone()));
    w.nodes[b].machine = Some(mk(false, 4, 20, ab));
    w.nodes[old].machine = Some(mk(false, 3, 15, abo));
    assert!(
        !w.votes_in(old).contains(&G),
        "stale partitioned removed voter must stay excluded from votes_in"
    );
}

/// Real-cluster regression for `votes_in`: when a voter is promoted in Raft
/// before `World::groups[&g]` records it, `votes_in(promoted)` must still
/// include `g` both when `promoted` itself leads `g` and during a leaderless
/// window after the old leader crashes with power loss.
#[test]
fn votes_in_tracks_promoted_voter_before_world_groups_records_it() {
    let cfg = SimConfig {
        dcs: 1,
        nodes: 4,
        groups: 1,
        clients: 0,
        faults: false,
        moves: false,
        members: false,
        sync_on_commit: Some(false),
        ..SimConfig::default()
    };
    let mut w = crate::kv::world(cfg);
    let g = *w.groups.keys().next().expect("one group");
    let initial = w.groups[&g].clone();
    assert_eq!(initial.len(), 3);
    let spare = (0..w.nodes.len()).find(|n| !initial.contains(n)).expect("spare node");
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

    let leader_now = |w: &crate::kv::KvWorld| {
        (0..w.nodes.len()).find(|&n| {
            w.nodes[n]
                .machine
                .as_ref()
                .is_some_and(|m| m.debug_raft().into_iter().any(|(h, v)| h == g && v.leader))
        })
    };
    let old_leader = leader_now(&w).expect("bootstrapped group has a leader");
    let kept = initial.iter().copied().find(|&n| n != old_leader).expect("follower to keep");

    // Join `spare`, add it as a learner, then swap it in WITHOUT updating `w.groups[&g]`.
    let join = w.add_task(Admin::JoinGroup { group: g }, vec![spare], false, false);
    assert!(run_until(&mut w, 15_000, &|w| w.task_done(join)), "JoinGroup did not finish");
    let add_learner = w.add_task(
        Admin::ChangeMembers { group: g, voters: w.node_ids(&initial), learners: vec![w.node_id(spare)] },
        initial.clone(),
        false,
        false,
    );
    assert!(run_until(&mut w, 15_000, &|w| w.task_done(add_learner)), "add learner did not finish");
    assert!(
        run_until(&mut w, 15_000, &|w| {
            w.nodes[spare].machine.as_ref().is_some_and(|m| m.debug_raft().into_iter().any(|(h, _)| h == g))
        }),
        "spare did not start group"
    );

    let new_voters = vec![old_leader, kept, spare];
    let swap = w.add_task(
        Admin::ChangeMembers { group: g, voters: w.node_ids(&new_voters), learners: Vec::new() },
        initial.clone(),
        false,
        false,
    );
    assert!(run_until(&mut w, 15_000, &|w| w.task_done(swap)), "swap ChangeMembers did not finish");
    assert!(
        run_until(&mut w, 15_000, &|w| {
            w.nodes[spare]
                .machine
                .as_ref()
                .is_some_and(|m| m.debug_raft().into_iter().any(|(h, v)| h == g && v.voter))
        }),
        "spare did not apply voter conf"
    );
    assert!(!w.groups[&g].contains(&spare), "w.groups must still omit spare");

    // Case A: transfer leadership to `spare` while `w.groups[&g]` still omits it.
    let xfer = w.add_task(
        Admin::TransferLeader { group: g, to: w.node_id(spare) },
        new_voters.clone(),
        false,
        false,
    );
    assert!(run_until(&mut w, 15_000, &|w| w.task_done(xfer)), "TransferLeader did not finish");
    assert!(
        run_until(&mut w, 15_000, &|w| leader_now(w) == Some(spare)),
        "spare did not become leader"
    );
    assert!(
        w.votes_in(spare).contains(&g),
        "votes_in must include group when newly promoted voter itself leads"
    );

    // Case B: transfer leadership back to `old_leader`, then crash `old_leader`
    // with power loss so `g` is leaderless when `spare` loses power.
    let xfer_back = w.add_task(
        Admin::TransferLeader { group: g, to: w.node_id(old_leader) },
        new_voters,
        false,
        false,
    );
    assert!(run_until(&mut w, 15_000, &|w| w.task_done(xfer_back)), "TransferLeader back did not finish");
    assert!(
        run_until(&mut w, 15_000, &|w| leader_now(w) == Some(old_leader)),
        "old_leader did not regain leadership"
    );
    w.behind.clear();
    w.double_losses.clear();
    w.unguarded.insert(g);
    w.crash(old_leader, true);
    assert_eq!(leader_now(&w), None, "group must be leaderless immediately after old leader crashes");
    assert!(w.behind.contains_key(&(g, old_leader)));
    assert!(
        w.votes_in(spare).contains(&g),
        "votes_in must include newly promoted voter during leaderless window"
    );
    let at = w.now;
    w.crash(spare, true);
    assert!(
        w.behind.contains_key(&(g, spare)),
        "power loss on newly promoted voter during leaderless window must enter behind"
    );
    assert!(
        w.double_losses.get(&g).is_some_and(|d| !d.is_empty()),
        "second power loss on newly promoted voter must record double_losses"
    );
    assert!(w.double_loss_allowed(g, at), "double power loss involving newly promoted voter must be allowed");
}

/// Damaging the log of a newly promoted voter (already voting in Raft, or
/// counted in the leader's `debug_voters`, before `World::groups[&g]` records
/// the promotion) during `crash()` must record `(g, i)` in `World::behind` so
/// `others_whole` blocks simultaneous disk damage on a second voter (sim
/// offspread seed 824401257).
#[test]
fn damage_log_on_newly_promoted_voter_records_behind_and_blocks_second_damage() {
    for promoted_self_applied in [true, false] {
        let cfg = SimConfig {
            dcs: 1,
            nodes: 3,
            groups: 1,
            sync_on_commit: Some(false),
            ..SimConfig::default()
        };
        let mut w = World::<Shown, KvSim>::new(cfg, Box::new(|_, _| leader(0, 0, 0)));
        let g = *w.groups.keys().next().expect("one group");
        let all = w.groups[&g].clone();
        assert_eq!(all.len(), 3);
        let (promoted, other, ldr) = (all[0], all[1], all[2]);
        let all_ids = w.node_ids(&all);

        // `promoted` was previously removed and is not yet back in `w.groups[&g]`.
        w.set_group_voters(g, vec![other, ldr]);
        assert!(!w.groups[&g].contains(&promoted));

        let make = |is_leader: bool, is_voter: bool, commit: u64, voters: Vec<NodeId>| Shown {
            view: RaftView { leader: is_leader, term: 9, commit, last_index: commit, unguarded: 0, voter: is_voter, guarded: false, time: plinth_core::LogTime(0) },
            log: BTreeMap::new(),
            voters,
        };

        // Leader `ldr` has promoted `promoted` in term 9, commit 56 (`all_ids`).
        w.nodes[ldr].machine = Some(make(true, true, 56, all_ids.clone()));
        w.nodes[other].machine = Some(make(false, true, 55, all_ids.clone()));
        w.nodes[promoted].machine = Some(make(false, promoted_self_applied, 56, if promoted_self_applied { all_ids.clone() } else { Vec::new() }));

        let path = format!("log/{}/000001.log", g.0);
        w.nodes[promoted].disk.put_durable(&path, vec![0xAB; 8192]);
        w.nodes[ldr].disk.put_durable(&path, vec![0xAB; 8192]);
        w.faults_on = true;

        // Find a timestamp where `damage_log` triggers during `crash(promoted, false)`.
        let mut hit = false;
        for step in 1..=200 {
            w.now = step * MS;
            w.history.notes.clear();
            w.behind.clear();
            w.nodes[promoted].machine = Some(make(false, promoted_self_applied, 56, if promoted_self_applied { all_ids.clone() } else { Vec::new() }));
            w.nodes[promoted].disk.put_durable(&path, vec![0xAB; 8192]);
            w.crash(promoted, false);
            if w.history.notes.iter().any(|n| n.contains("damaged:")) {
                hit = true;
                break;
            }
        }
        assert!(hit, "promoted_self_applied={promoted_self_applied}: expected crash to damage promoted voter's log");
        assert!(
            w.behind.contains_key(&(g, promoted)),
            "promoted_self_applied={promoted_self_applied}: damaged newly promoted voter must enter behind"
        );
        assert!(
            !w.others_whole(g, ldr),
            "promoted_self_applied={promoted_self_applied}: others_whole must block damaging a second voter in the same turn"
        );
    }
}

/// Committed membership freshness must follow `commit` rather than `(term, commit)`:
/// a partitioned lagging follower that bumped its `term` without advancing
/// `commit` must neither revive a removed voter (whether its term rose before
/// or after `set_group_voters`) nor hide a newly promoted voter from `votes_in`.
#[test]
fn votes_in_ignores_higher_term_lagging_follower_for_removed_and_promoted_voters() {
    let mk = |is_leader: bool, is_voter: bool, term: u64, commit: u64, voters: Vec<NodeId>| Shown {
        view: RaftView { leader: is_leader, term, commit, last_index: commit, unguarded: 0, voter: is_voter, guarded: false, time: plinth_core::LogTime(0) },
        log: BTreeMap::new(),
        voters,
    };
    let four_node_world = || {
        let cfg = SimConfig {
            dcs: 1,
            nodes: 4,
            groups: 1,
            sync_on_commit: Some(false),
            ..SimConfig::default()
        };
        let w = World::<Shown, KvSim>::new(cfg, Box::new(|_, _| leader(0, 0, 0)));
        assert_eq!(*w.groups.keys().next().expect("one group"), G);
        let initial = w.groups[&G].clone();
        assert_eq!(initial.len(), 3);
        let spare = (0..w.nodes.len()).find(|n| !initial.contains(n)).expect("fourth node");
        (w, initial[0], initial[1], initial[2], spare)
    };

    // Part A: lagging follower `n2` bumps term to 6 at commit 40 BEFORE
    // `set_group_voters` records the replacement of `n0` with `n3` at (5, 50).
    {
        let (mut w, n0, n1, n2, n3) = four_node_world();
        let old_ids = w.node_ids(&[n0, n1, n2]);
        let new_ids = w.node_ids(&[n1, n2, n3]);
        w.nodes[n1].machine = Some(mk(true, true, 5, 50, new_ids.clone()));
        w.nodes[n3].machine = Some(mk(false, true, 5, 50, new_ids));
        w.nodes[n2].machine = Some(mk(false, true, 6, 40, old_ids.clone()));
        w.nodes[n0].machine = Some(mk(false, true, 5, 40, old_ids));
        w.set_group_voters(G, vec![n1, n2, n3]);
        assert!(
            !w.votes_in(n0).contains(&G),
            "higher-term lagging follower before set_group_voters must not revive removed voter"
        );
    }

    // Part B: lagging follower `n2` bumps term to 6 at commit 40 AFTER
    // `set_group_voters` recorded the replacement of `n0` with `n3` at (5, 50).
    {
        let (mut w, n0, n1, n2, n3) = four_node_world();
        let old_ids = w.node_ids(&[n0, n1, n2]);
        let new_ids = w.node_ids(&[n1, n2, n3]);
        w.nodes[n1].machine = Some(mk(true, true, 5, 50, new_ids.clone()));
        w.nodes[n3].machine = Some(mk(false, true, 5, 50, new_ids));
        w.nodes[n2].machine = Some(mk(false, true, 5, 40, old_ids.clone()));
        w.nodes[n0].machine = Some(mk(false, true, 5, 40, old_ids.clone()));
        w.set_group_voters(G, vec![n1, n2, n3]);

        // Follower `n2` campaigns to term 6 while still lagging at commit 40.
        w.nodes[n2].machine = Some(mk(false, true, 6, 40, old_ids));
        assert!(
            !w.votes_in(n0).contains(&G),
            "higher-term lagging follower after set_group_voters must not override live leader for removed voter"
        );
        w.unguarded.insert(G);
        w.now = 10 * MS;
        w.note_power_loss(n1);
        w.now = 11 * MS;
        w.crash(n0, true);
        assert!(
            !w.behind.contains_key(&(G, n0)),
            "removed voter must not enter behind when lagging follower has higher term"
        );
        assert!(
            w.double_losses.get(&G).is_none_or(Vec::is_empty),
            "removed voter power loss must not record bogus double_losses: {:?}",
            w.double_losses.get(&G)
        );
        assert!(
            !w.double_loss_allowed(G, 11 * MS),
            "single real voter power loss must not be excused via removed voter"
        );
    }

    // Part C: Leader `n1` promotes a voter at (term=6, commit=60) while the
    // promoted node has not applied entry 60 yet (`voter=false`) and lagging
    // follower `n2` bumped its term to (term=7, commit=55).
    {
        let (mut w, n0, n1, n2, n3) = four_node_world();
        let ab = w.node_ids(&[n1, n2]);
        let ab0 = w.node_ids(&[n0, n1, n2]);
        let ab3 = w.node_ids(&[n1, n2, n3]);

        // Remove `n0` at (term=5, commit=50), then re-promote `n0` at (6, 60).
        w.nodes[n1].machine = Some(mk(true, true, 5, 50, ab.clone()));
        w.nodes[n2].machine = Some(mk(false, true, 5, 50, ab.clone()));
        w.set_group_voters(G, vec![n1, n2]);

        w.nodes[n1].machine = Some(mk(true, true, 6, 60, ab0));
        w.nodes[n2].machine = Some(mk(false, true, 7, 55, ab.clone()));
        w.nodes[n0].machine = Some(mk(false, false, 6, 55, Vec::new()));
        assert!(
            w.votes_in(n0).contains(&G),
            "higher-term lagging follower must not hide newly promoted voter from votes_in"
        );
        w.unguarded.insert(G);
        w.now = 20 * MS;
        w.note_power_loss(n1);
        w.now = 21 * MS;
        w.crash(n0, true);
        assert!(
            w.behind.contains_key(&(G, n0)),
            "power loss on newly promoted voter must enter behind despite higher-term lagging follower"
        );
        assert!(
            w.double_loss_allowed(G, 21 * MS),
            "double power loss involving newly promoted voter must be allowed"
        );

        // Brand-new promoted spare `n3` (never previously removed) under the same condition.
        w.nodes[n1].machine = Some(mk(true, true, 6, 60, ab3));
        w.nodes[n2].machine = Some(mk(false, true, 7, 55, ab));
        w.nodes[n3].machine = Some(mk(false, false, 6, 55, Vec::new()));
        assert!(
            w.votes_in(n3).contains(&G),
            "higher-term lagging follower must not hide brand-new promoted voter from votes_in"
        );
    }
}

/// A removed voter must stay excluded from `votes_in` even within a single Raft
/// term after:
///
/// 1. the removed node applies its own removal (`!v.voter`) and
///    `check_leader_completeness` runs while a lagging peer still lists it, and
/// 2. a follower has received `commit == rem_commit` (or `rem_commit + 1` with
///    a healthy leader) before applying the removal conf change.
///
/// A genuine re-promotion committed strictly past `rem_commit` must still be
/// recognized.
#[test]
fn removed_voter_stays_excluded_after_non_voter_update_and_same_commit_lag() {
    let mk = |is_leader: bool, is_voter: bool, term: u64, commit: u64, voters: Vec<NodeId>| Shown {
        view: RaftView { leader: is_leader, term, commit, last_index: commit, unguarded: 0, voter: is_voter, guarded: false, time: plinth_core::LogTime(0) },
        log: BTreeMap::new(),
        voters,
    };

    // Part A: `check_leader_completeness` on `!v.voter` must keep the removal
    // guard so a lagging peer cannot falsely count the removed node later.
    {
        let cfg = SimConfig {
            dcs: 1,
            nodes: 4,
            groups: 1,
            sync_on_commit: Some(false),
            ..SimConfig::default()
        };
        let mut w = World::<Shown, KvSim>::new(cfg, Box::new(|_, _| leader(0, 0, 0)));
        assert_eq!(*w.groups.keys().next().expect("one group"), G);
        let initial = w.groups[&G].clone();
        assert_eq!(initial.len(), 3);
        let (n0, n1, n2) = (initial[0], initial[1], initial[2]);
        let n3 = (0..w.nodes.len()).find(|n| !initial.contains(n)).expect("fourth node");
        let old_ids = w.node_ids(&[n0, n1, n2]);
        let new_ids = w.node_ids(&[n1, n2, n3]);

        w.nodes[n1].machine = Some(mk(true, true, 5, 50, new_ids.clone()));
        w.nodes[n3].machine = Some(mk(false, true, 5, 50, new_ids.clone()));
        w.nodes[n2].machine = Some(mk(false, true, 5, 40, old_ids));
        w.nodes[n0].machine = Some(mk(false, false, 5, 50, new_ids));
        w.set_group_voters(G, vec![n1, n2, n3]);

        // `n0` applied its own removal (`!v.voter`) and reports it to the checker.
        w.check_leader_completeness(n0);

        // `n1` loses power and `n3` crashes, leaving lagging `n2` as the only
        // live peer in `World::groups[&G]`.
        w.unguarded.insert(G);
        w.now = 10 * MS;
        w.crash(n1, true);
        w.crash(n3, false);

        assert!(
            !w.votes_in(n0).contains(&G),
            "removed voter that applied !v.voter must stay excluded from lagging peer"
        );
        w.now = 11 * MS;
        w.crash(n0, true);
        assert!(
            !w.behind.contains_key(&(G, n0)),
            "power loss on removed voter must not re-enter behind via lagging peer"
        );
        assert!(
            w.double_losses.get(&G).is_none_or(Vec::is_empty),
            "removed voter power loss must not pair with real voter: {:?}",
            w.double_losses.get(&G)
        );
        assert!(
            !w.double_loss_allowed(G, 11 * MS),
            "single real voter power loss must not be excused via lagging peer"
        );
    }

    // Part B: follower at `commit == rem_commit` (and `rem_commit + 1` with
    // live leader) whose applied `debug_voters` still includes the removed node.
    {
        let cfg = SimConfig {
            dcs: 1,
            nodes: 3,
            groups: 1,
            sync_on_commit: Some(false),
            ..SimConfig::default()
        };
        let mut w = World::<Shown, KvSim>::new(cfg, Box::new(|_, _| leader(0, 0, 0)));
        assert_eq!(*w.groups.keys().next().expect("one group"), G);
        let initial = w.groups[&G].clone();
        assert_eq!(initial.len(), 3);
        let (n0, n1, n2) = (initial[0], initial[1], initial[2]);
        let old_ids = w.node_ids(&[n0, n1, n2]);
        let new_ids = w.node_ids(&[n1, n2]);

        w.nodes[n1].machine = Some(mk(true, true, 5, 50, new_ids.clone()));
        w.nodes[n2].machine = Some(mk(false, true, 5, 50, old_ids.clone()));
        w.nodes[n0].machine = Some(mk(false, true, 5, 40, old_ids.clone()));
        w.set_group_voters(G, vec![n1, n2]);

        assert!(
            !w.votes_in(n0).contains(&G),
            "follower at rem_commit with unapplied removal must not count removed voter"
        );
        w.nodes[n0].machine = Some(mk(false, false, 5, 50, new_ids.clone()));
        assert!(
            !w.votes_in(n0).contains(&G),
            "follower at rem_commit with unapplied removal must not count non-voting removed node"
        );

        // One normal entry commits past `rem_commit` while `n2` still has not
        // applied the removal; the live leader at the same commit must win.
        w.nodes[n1].machine = Some(mk(true, true, 5, 51, new_ids.clone()));
        w.nodes[n2].machine = Some(mk(false, true, 5, 51, old_ids.clone()));
        assert!(
            !w.votes_in(n0).contains(&G),
            "live leader at same commit must beat follower with unapplied removal"
        );

        // Positive sanity: genuine re-promotion strictly past `rem_commit` on
        // the live leader must be recognized even while follower `n2` lags.
        w.nodes[n1].machine = Some(mk(true, true, 5, 60, old_ids));
        w.nodes[n2].machine = Some(mk(false, true, 5, 60, new_ids));
        assert!(
            w.votes_in(n0).contains(&G),
            "genuine re-promotion strictly past rem_commit must still be recognized"
        );
    }
}

/// `World::others_whole` must return `false` (blocking `damage_log`) whenever
/// a group has fewer than 3 voters, has an active `member_change`, or has a
/// live surviving voter that has not yet applied a 3-voter configuration —
/// even when `Extra::grows` is false (sim `open` seed 826206780).
#[test]
fn others_whole_blocks_log_damage_on_two_voter_and_unapplied_member_change() {
    let mk = |is_leader: bool, is_voter: bool, voters: Vec<NodeId>| Shown {
        view: RaftView { leader: is_leader, term: 5, commit: 31, last_index: 31, unguarded: 0, voter: is_voter, guarded: false, time: plinth_core::LogTime(0) },
        log: BTreeMap::new(),
        voters,
    };

    // Part A: 2-voter group (`grows == false`, `sync_on_commit == true`) must
    // return `false` from `others_whole` and block `damage_log`.
    {
        let cfg = SimConfig {
            dcs: 1,
            nodes: 3,
            groups: 1,
            sync_on_commit: Some(true),
            ..SimConfig::default()
        };
        let mut w = World::<Shown, KvSim>::new(cfg, Box::new(|_, _| leader(0, 0, 0)));
        assert_eq!(*w.groups.keys().next().expect("one group"), G);
        let initial = w.groups[&G].clone();
        assert_eq!(initial.len(), 3);
        let (n0, n1, n2) = (initial[0], initial[1], initial[2]);
        let two_ids = w.node_ids(&[n0, n1]);
        let three_ids = w.node_ids(&[n0, n1, n2]);

        w.nodes[n0].machine = Some(mk(true, true, two_ids.clone()));
        w.nodes[n1].machine = Some(mk(false, true, two_ids.clone()));
        w.set_group_voters(G, vec![n0, n1]);

        assert!(
            !w.others_whole(G, n0),
            "others_whole must be false on a 2-voter group even with grows=false"
        );
        let path = format!("log/{}/000001.log", G.0);
        w.nodes[n0].disk.put_durable(&path, vec![0xAB; 8192]);
        w.faults_on = true;
        for step in 1..=200 {
            w.now = step * MS;
            w.damage_log(n0);
        }
        assert!(
            !w.history.notes.iter().any(|n| n.contains("damaged:")),
            "damage_log must not damage a 2-voter group's log"
        );

        // Part B: back to 3 recorded voters (`grows == false`), but live
        // surviving voter `n2` has not yet applied the 3-voter configuration.
        w.nodes[n0].machine = Some(mk(true, true, three_ids.clone()));
        w.nodes[n1].machine = Some(mk(false, true, three_ids.clone()));
        w.nodes[n2].machine = Some(mk(false, false, two_ids));
        w.set_group_voters(G, vec![n0, n1, n2]);
        assert!(
            !w.others_whole(G, n0),
            "others_whole must be false while a live surviving voter has not applied 3-voter conf"
        );
        w.nodes[n2].machine = Some(mk(false, true, three_ids));
        assert!(
            w.others_whole(G, n0),
            "others_whole must be true once all surviving voters have applied 3-voter conf"
        );
    }

    // Part C: real cluster — an active `member_change` on `g` must make
    // `others_whole` return `false` even while `World::groups[&g]` still has 3 voters.
    {
        let cfg = SimConfig {
            dcs: 1,
            nodes: 3,
            groups: 1,
            clients: 0,
            faults: false,
            moves: false,
            members: true,
            sync_on_commit: Some(true),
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
        assert_eq!(w.groups[&g].len(), 3, "member_change starts in Remove with 3 recorded voters");
        assert!(
            !w.others_whole(g, initial[0]),
            "others_whole must be false while a member_change is active on g"
        );
    }
}
