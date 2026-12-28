//! A group of three that lost two copies for good and starts again from the
//! third (`takeover.rs`): what an operator's rescue does on that engine.

use super::*;
use plinth_core::feed::{FeedFrom, FeedPos};
use plinth_core::request::CoreRequest;
use plinth_core::StreamKey;
use plinth_state::store::UnitStatus;

/// Three engines with group 1 and two more, slices and snapshots as fast as
/// `restore_tune`'s.
fn three(sync_on_commit: bool) -> Lone {
    three_waiting(sync_on_commit, Tune::default().lost_tail_alone_ms)
}

/// `three`, whose members wait `alone_ms` for the others if their log may
/// lack entries.
fn three_waiting(sync_on_commit: bool, alone_ms: u64) -> Lone {
    let mut c = Lone::new(5, |cfg| {
        let cfg = restore_tune(cfg);
        let tune = Tune { lost_tail_alone_ms: alone_ms, ..cfg.tune.clone() };
        EngineConfig { voters: Voters::THREE, sync_on_commit, tune, ..cfg }
    });
    create_three(&mut c, G1, 0);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(K.vshard()), epoch: 1 }), Ok(()));
    c
}

const K: Key = Key { kind: plinth_kvtest::KV_KIND, id: 42 };
const K1: Key = Key { kind: plinth_kvtest::KV_KIND, id: 43 };
const K2: Key = Key { kind: plinth_kvtest::KV_KIND, id: 44 };

/// The engine of the last copy.
const LAST: usize = 2;

fn cfg_of_last(c: &Lone) -> EngineConfig {
    c.w.nodes[LAST].cfg.clone()
}

/// The last entry of group `g`'s log on node `at`.
fn last(w: &TestWorld<Kv>, at: usize, g: GroupId) -> Option<u64> {
    w.nodes[at].groups.get(&g).and_then(|g| g.last_index())
}

/// The members of group 3 as node `at` has them.
fn members(c: &Lone, at: usize) -> Vec<u64> {
    let mut m: Vec<u64> = c.w.nodes[at].groups.get(&G3).map(|g| g.members()).unwrap_or_default().iter().map(|n| n.0).collect();
    m.sort_unstable();
    m.iter().map(|n| (1..=5).find(|i| nid(*i).0 == *n).unwrap_or(*n)).collect()
}

/// Write the values `ids` of the key on node `at`.
fn write(c: &mut Lone, at: usize, ids: std::ops::RangeInclusive<u64>) {
    for n in ids {
        let r = c.ask(at, n, send(K, n));
        assert!(matches!(r, KvReply::Done { .. }), "{r:?}: {}", c.w.describe());
    }
}

/// Wait for a snapshot of all that node `at` applied; its index.
fn snapshot_of_all(c: &mut Lone, at: usize) -> u64 {
    let written = c.status(at, G1).applied.0;
    assert!((0..30).any(|_| c.newest_snapshot(G1).is_some_and(|s| s >= written) || c.run_until(1_000, |_, _| false)), "no snapshot");
    c.newest_snapshot(G1).unwrap()
}

/// The last copy holds all that node 1 does; then nodes 1 and 2 are gone.
fn lose_two(c: &mut Lone) {
    let all = last(&c.w, 0, G1);
    assert!(c.run_until(1_000, |w, _| last(w, LAST, G1) == all), "{}", c.w.describe());
    c.w.dead = [0, 1].into();
    no_leader(c);
}

/// The last copy hears no leader any more.
fn no_leader(c: &mut Lone) {
    assert!(c.run_until(5_000, |w, _| w.nodes[LAST].groups.get(&G1).is_some_and(|g| g.status().role == Role::NoLeader)), "{}", c.w.describe());
}

/// What the helpers do for a rescue: the drop, the base, the step.
fn rescue(c: &mut Lone) -> Admin {
    assert_eq!(c.step(LAST, Admin::DropGroup { group: G1, to: G3 }), Ok(()));
    let s = c.newest_snapshot(G1).unwrap();
    store_restored_base(&mut c.s3, G1, G3, s)
}

fn files(c: &Lone, under: &str) -> usize {
    c.w.disks[LAST].files.keys().filter(|p| p.starts_with(under)).count()
}

/// Every write the last copy's log has is there, those after the newest
/// snapshot too; the group writes on, its files go to S3 under its own name,
/// and after a restart it starts from its own log.
#[test]
fn a_rescued_group_has_every_write_of_its_last_copy() {
    for sync_on_commit in [true, false] {
        let mut c = three(sync_on_commit);
        write(&mut c, 0, 1..=3);
        let s = snapshot_of_all(&mut c, 0);
        write(&mut c, 0, 4..=9);
        lose_two(&mut c);
        assert_eq!(c.newest_snapshot(G1), Some(s), "six writes past the snapshot");
        let start = rescue(&mut c);
        assert!(files(&c, "log/1/") > 0 && c.w.nodes[LAST].groups.get(&G1).is_none());
        assert_eq!(c.step(LAST, start.clone()), Ok(()));
        assert_eq!(files(&c, "log/1/"), 0);
        serve_restored(&mut c, LAST, &[K]);
        assert_eq!(history_len(&c.ask(LAST, 100, history(K))), 9, "{}", c.w.describe());
        assert_eq!(c.step(LAST, start.clone()), Ok(()), "again: it is there");
        // One voter: each write is on the disk before its answer.
        let syncs = |c: &Lone| c.w.log_syncs.iter().filter(|(n, _, g, _)| (*n, *g) == (LAST, G3.0)).count();
        for n in 10..=12 {
            let before = syncs(&c);
            write(&mut c, LAST, n..=n);
            assert!(syncs(&c) > before, "write {n} not synced (sync on commit: {sync_on_commit})");
        }
        assert!(c.run_until(20_000, |_, _| false) || c.newest_snapshot(G3).is_some_and(|n| n > s), "it writes snapshots");
        assert!(c.s3.keys().any(|k| k.starts_with("warm/3/")) && c.conflicts.is_empty(), "{:?}", c.conflicts);
        let cfg = cfg_of_last(&c);
        c.restart(LAST, cfg);
        c.wait_serving(LAST, G3, 10_000);
        assert_eq!(history_len(&c.ask(LAST, 101, history(K))), 12);
    }
}

/// The log still has its first entry (the group is young, and was not trimmed
/// yet): the new group starts from the snapshot all the same. Run from the first entry on, the old
/// group's streams would be another group's to it, and what came on them
/// refused (here a transfer's credit).
#[test]
fn a_rescued_group_with_a_whole_log_keeps_what_came_on_its_streams() {
    let mut c = three(true);
    super::members(&mut c, G1, &[1, 2, 3]);
    write(&mut c, 0, 1..=3);
    let to = KeyAt { key: K, dc: DcId(1) };
    let r = c.ask(0, 4, KvRequest::Transfer { from: K, to, amount: 30 });
    assert!(matches!(r, KvReply::Done { .. }), "{r:?}");
    let balance = |c: &mut Lone, at: usize, id: u64| match c.ask(at, id, history(K)) {
        KvReply::Value { balance, .. } => balance,
        r => panic!("{r:?}"),
    };
    c.run_until(2_000, |_, _| false);
    assert_eq!(balance(&mut c, 0, 5), 100, "the credit is back");
    let credited = c.status(0, G1).applied.0;
    // The servers go as soon as S3 has a snapshot of it, before the trim.
    let mut n = 6;
    while c.newest_snapshot(G1).is_none_or(|s| s < credited) {
        write(&mut c, 0, n..=n);
        n += 1;
    }
    lose_two(&mut c);
    let s = c.newest_snapshot(G1).unwrap();
    let first = |c: &Lone, g| c.w.nodes[LAST].groups.get(&g).and_then(|g| g.first_index());
    assert_eq!(first(&c, G1), Some(1), "a whole log");
    let start = rescue(&mut c);
    assert_eq!(c.step(LAST, start), Ok(()));
    serve_restored(&mut c, LAST, &[K]);
    assert_eq!(balance(&mut c, LAST, 100), 100, "{}", c.w.describe());
    assert!(first(&c, G3) > Some(s), "no copy of the new group can start before the snapshot");
}

/// The new group gets its other copies back, one after the other; from then
/// on it needs two of three as any group.
#[test]
fn a_rescued_group_grows_back_to_three() {
    let mut c = three(false);
    write(&mut c, 0, 1..=3);
    snapshot_of_all(&mut c, 0);
    write(&mut c, 0, 4..=5);
    lose_two(&mut c);
    let start = rescue(&mut c);
    assert_eq!(c.step(LAST, start), Ok(()));
    serve_restored(&mut c, LAST, &[K]);
    let change = |voters: &[u64], learners: &[u64]| Admin::ChangeMembers {
        group: G3,
        voters: voters.iter().map(|n| nid(*n)).collect(),
        learners: learners.iter().map(|n| nid(*n)).collect(),
    };
    for (at, before, after) in [(3, &[3][..], &[3, 4][..]), (4, &[3, 4], &[3, 4, 5])] {
        let new = at as u64 + 1;
        assert_eq!(c.step(at, Admin::JoinGroup { group: G3 }), Ok(()));
        assert_eq!(c.step(LAST, change(before, &[new])), Ok(()));
        let has_all = |w: &mut TestWorld<Kv>, _: &[Done]| last(w, at, G3) == last(w, LAST, G3);
        assert!(c.run_until(20_000, has_all), "{}", c.w.describe());
        // It starts again before it is a voter.
        assert!(c.run_until(5_000, |w, _| w.nodes[at].groups.get(&G3).is_some_and(|g| g.raft().is_some_and(|r| r.prs().conf().voters().ids().iter().count() == before.len()))));
        let cfg = c.w.nodes[at].cfg.clone();
        c.restart(at, cfg);
        assert!(c.run_until(20_000, has_all), "{}", c.w.describe());
        assert!(!c.w.nodes[at].should_exit());
        assert_eq!(c.step(LAST, change(after, &[])), Ok(()));
        write(&mut c, LAST, new..=new);
        // Both count the same members, though the new one read the log from
        // a point where the old group's were in effect.
        assert!(c.run_until(5_000, |w, _| last(w, at, G3) == last(w, LAST, G3)));
        assert_eq!((members(&c, at), members(&c, LAST)), (after.to_vec(), after.to_vec()));
    }
    assert!(refused(&c.step(LAST, change(&[3], &[])), "at least 2 voters"), "never back to one");
    // Its first engine goes too: nothing is lost.
    c.w.dead.insert(LAST);
    for i in [3, 4] {
        c.w.control(c.helpers[i], &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    }
    let served = c.run_until(20_000, |w, _| serves(w, 3, G3) || serves(w, 4, G3));
    assert!(served, "{:?}", [3, 4].map(|i| members(&c, i)));
    let l = if serves(&c.w, 3, G3) { 3 } else { 4 };
    assert_eq!(history_len(&c.ask(l, 200, history(K))), 7);
}

/// A reader that goes on from the old group asks any member of the new one:
/// a member that does not lead names the leader. Told of no leader, it can
/// only guess again.
#[test]
fn a_follower_of_a_rescued_group_names_the_leader_for_the_old_groups_positions() {
    let mut c = three(false);
    rescued(&mut c);
    grow(&mut c);
    assert!(serves(&c.w, LAST, G3));
    // Every engine is told what became of the old group.
    assert_eq!(c.step(3, Admin::DropGroup { group: G1, to: G3 }), Ok(()));
    let ask = |g: GroupId| Request::Core(CoreRequest::ReadFeed { from: vec![FeedFrom { pos: FeedPos::start(g), checkpoints: vec![] }], wait_ms: 0, max_bytes: 1 << 20 });
    for (n, g) in [(1, G3), (2, G1)] {
        let r = c.ask(3, n, ask(g));
        assert_eq!(r, KvReply::Feed { chunks: vec![], not_leader: vec![(g, Some(nid(LAST as u64 + 1)))], rewound: vec![] }, "asked for {g:?}");
    }
}

/// The last copy's log is damaged at its start, so it no longer knows the
/// group's members and asks nobody for a vote. It says that it hears no
/// leader, as a rescue asks, and the group starts from the snapshot.
#[test]
fn a_last_copy_that_lost_its_log_starts_from_the_snapshot() {
    let mut c = three(true);
    write(&mut c, 0, 1..=3);
    snapshot_of_all(&mut c, 0);
    let role = |w: &TestWorld<Kv>| w.nodes[LAST].groups.get(&G1).map(|g| g.status().role);
    assert!(c.run_until(5_000, |w, _| last(w, LAST, G1) == last(w, 0, G1)));
    assert_eq!(role(&c.w), Some(Role::Keeper));
    c.w.dead = [0, 1].into();
    let log = c.w.disks[LAST].files.iter_mut().find(|(p, _)| p.starts_with("log/1/")).unwrap().1;
    log[5] ^= 0x10;
    let cfg = cfg_of_last(&c);
    c.restart(LAST, cfg);
    assert!(c.run_until(5_000, |w, _| role(w) == Some(Role::NoLeader)), "{}", c.w.describe());
    assert_eq!(last(&c.w, LAST, G1), Some(0), "nothing left of the log");
    let start = rescue(&mut c);
    assert_eq!(c.step(LAST, start), Ok(()));
    serve_restored(&mut c, LAST, &[K]);
    assert_eq!(history_len(&c.ask(LAST, 100, history(K))), 3, "{}", c.w.describe());
}

/// A key was frozen for its move to another DC when its group was lost. The
/// new group cannot know whether that move was committed: it keeps the key
/// frozen, as a write it took might be on a copy that is thrown away. Its
/// helper sees the key, and serves it again once the move is over.
#[test]
fn a_key_frozen_for_a_move_stays_frozen_after_a_rescue() {
    let mut c = three(true);
    write(&mut c, 0, 1..=3);
    snapshot_of_all(&mut c, 0);
    let unit = MoveUnit::Key(K);
    assert_eq!(c.step(0, Admin::Freeze { group: G1, unit, epoch: 1 }), Ok(()));
    assert!(c.run_until(5_000, |w, _| last(w, LAST, G1) == last(w, 0, G1)));
    lose_two(&mut c);
    let start = rescue(&mut c);
    assert_eq!(c.step(LAST, start), Ok(()));
    serve_restored(&mut c, LAST, &[K]);
    let now = c.w.now;
    let frozen = |c: &mut Lone| c.w.nodes[LAST].groups.get_mut(&G3).unwrap().take_status(now, 0, &mut 1, &mut 1).frozen;
    assert_eq!(frozen(&mut c), vec![(unit, 1)]);
    let refused = c.ask(LAST, 899, send(K, 4));
    assert!(matches!(refused, KvReply::Err(_)), "{refused:?}");
    // The move was given up, and the unfreeze is among the lost writes. If
    // the key's next move is quicker, it takes the frozen key over.
    assert_eq!(c.step(LAST, Admin::Freeze { group: G3, unit, epoch: 2 }), Ok(()));
    assert!(c.step(LAST, Admin::Unfreeze { group: G3, unit, epoch: 1 }).is_err());
    assert_eq!(frozen(&mut c), vec![(unit, 2)]);
    assert_eq!(c.step(LAST, Admin::Unfreeze { group: G3, unit, epoch: 2 }), Ok(()));
    assert_eq!(frozen(&mut c), vec![]);
    write(&mut c, LAST, 4..=5);
    assert_eq!(history_len(&c.ask(LAST, 900, history(K))), 5);
    // The key's next move starts one epoch higher, and nothing that comes
    // late for the last one ends it.
    assert_eq!(c.step(LAST, Admin::Freeze { group: G3, unit, epoch: 3 }), Ok(()));
    assert!(c.step(LAST, Admin::Unfreeze { group: G3, unit, epoch: 2 }).is_err());
    assert_eq!(frozen(&mut c), vec![(unit, 3)]);
}

/// Group 3 rescued on the last copy, with 5 writes.
fn rescued(c: &mut Lone) {
    write(c, 0, 1..=3);
    snapshot_of_all(c, 0);
    write(c, 0, 4..=5);
    lose_two(c);
    let start = rescue(c);
    assert_eq!(c.step(LAST, start), Ok(()));
    serve_restored(c, LAST, &[K]);
}

/// Node 4 becomes a learner of group 3, then a voter. Returns the last copy's
/// log files as they were before the second change, and with it in the log
/// but not applied.
fn grow(c: &mut Lone) -> [BTreeMap<String, Vec<u8>>; 2] {
    let change = |voters: &[u64], learners: &[u64]| Admin::ChangeMembers {
        group: G3,
        voters: voters.iter().map(|n| nid(*n)).collect(),
        learners: learners.iter().map(|n| nid(*n)).collect(),
    };
    assert_eq!(c.step(3, Admin::JoinGroup { group: G3 }), Ok(()));
    assert_eq!(c.step(LAST, change(&[3], &[4])), Ok(()));
    assert!(c.run_until(20_000, |w, _| last(w, 3, G3) == last(w, LAST, G3)), "{}", c.w.describe());
    let (before, learner) = (last(&c.w, LAST, G3), log_files(&c.w));
    c.w.control(c.helpers[LAST], &ToEngine::Admin(change(&[3, 4], &[])));
    let mut log = None;
    let voters = |w: &TestWorld<Kv>, at: usize| w.nodes[at].groups.get(&G3).and_then(|g| g.raft()).map_or(0, |r| r.prs().conf().voters().ids().iter().count());
    let grown = c.run_until(20_000, |w, _| {
        let persisted = w.nodes[LAST].groups.get(&G3).and_then(|g| g.raft()).map(|r| r.raft_log.persisted);
        if persisted > before && voters(w, LAST) == 1 {
            log = Some(log_files(w));
        }
        voters(w, LAST) == 2 && voters(w, 3) == 2
    });
    assert!(grown, "{}", c.w.describe());
    [learner, log.expect("the change is applied after its sync")]
}

fn log_files(w: &TestWorld<Kv>) -> BTreeMap<String, Vec<u8>> {
    w.disks[LAST].files.iter().filter(|(p, _)| p.starts_with("log/3/")).map(|(p, b)| (p.clone(), b.clone())).collect()
}

/// Node 3 starts again, for a while without node 4, and never serves without
/// the writes 1 to `n`.
fn comes_back_whole(c: &mut Lone, cfg: EngineConfig, n: usize) {
    c.w.dead.insert(3);
    c.restart(LAST, cfg);
    // Etcd does not name node 4 yet.
    c.w.control(c.helpers[LAST], &ToEngine::Members { dc: DcId(1), group: G3, voters: vec![nid(3)] });
    let raft = |w: &TestWorld<Kv>| w.nodes[LAST].groups.get(&G3).and_then(|g| g.raft()).map(|r| (r.id, r.term));
    assert!(c.run_until(1_000, |w, _| raft(w).is_some()), "{}", c.w.describe());
    // The leader handed over to it before it knew what this member lost.
    let (me, term) = raft(&c.w).unwrap();
    let mut told = raft::eraftpb::Message { from: nid(4).0, to: me, term, ..Default::default() };
    told.set_msg_type(raft::eraftpb::MessageType::MsgTimeoutNow);
    let now = c.w.now;
    c.w.nodes[LAST].groups.get_mut(&G3).unwrap().on_raft_message(told, &[], &mut crate::sink::Sink::new(now, 0, 1 << 40));
    assert!(!c.run_until(3_000, |w, _| serves(w, LAST, G3)), "it leads alone: {}", c.w.describe());
    c.w.dead.remove(&3);
    let cfg = c.w.nodes[3].cfg.clone();
    c.restart(3, cfg);
    let whole = |c: &mut Lone, at: usize| matches!(c.ask(at, 900, history(K)), KvReply::Value { version, .. } if version == n as u64);
    for _ in 0..60 {
        c.run_until(500, |_, _| false);
        if let Some(at) = [LAST, 3].into_iter().find(|i| serves(&c.w, *i, G3)) {
            assert!(whole(c, at), "node {} leads without acknowledged writes: {}", at + 1, c.w.describe());
        }
    }
    assert!([LAST, 3].iter().any(|i| serves(&c.w, *i, G3)), "{}", c.w.describe());
    assert_eq!((members(c, LAST), members(c, 3)), (vec![3, 4], vec![3, 4]));
}

/// The first member of a rescued group lost the part of its log that says
/// it is not alone any more: damaged, or (periodic sync) not synced at a
/// power loss. It waits for the member it does not know, which has every
/// write.
#[test]
fn a_rescued_groups_first_member_does_not_lead_as_if_alone() {
    let mut c = three_waiting(true, 5_000);
    rescued(&mut c);
    let [alone, _] = grow(&mut c);
    write(&mut c, LAST, 6..=8);
    let (path, bytes) = alone.iter().next_back().unwrap();
    let end = bytes.iter().rposition(|b| *b != 0).unwrap();
    c.w.disks[LAST].files.get_mut(path).unwrap()[end + 5] ^= 0x10;
    let cfg = cfg_of_last(&c);
    comes_back_whole(&mut c, cfg, 8);

    let mut c = three_waiting(false, 5_000);
    rescued(&mut c);
    let [_, synced] = grow(&mut c);
    write(&mut c, LAST, 6..=8);
    c.w.disks[LAST].files.retain(|p, _| !p.starts_with("log/3/"));
    c.w.disks[LAST].files.extend(synced);
    let cfg = cfg_of_last(&c);
    comes_back_whole(&mut c, EngineConfig { boot_id: cfg.boot_id + 1, ..cfg }, 8);
}

/// If it is alone, nobody comes: it goes on with what it has.
#[test]
fn a_lone_rescued_member_with_a_damaged_log_goes_on_in_the_end() {
    let mut c = three_waiting(true, 5_000);
    rescued(&mut c);
    let before = log_files(&c.w);
    write(&mut c, LAST, 6..=8);
    let (path, bytes) = before.iter().next_back().unwrap();
    let end = bytes.iter().rposition(|b| *b != 0).unwrap();
    c.w.disks[LAST].files.get_mut(path).unwrap()[end + 5] ^= 0x10;
    let cfg = cfg_of_last(&c);
    c.restart(LAST, cfg);
    c.w.control(c.helpers[LAST], &ToEngine::Members { dc: DcId(1), group: G3, voters: vec![nid(3)] });
    assert!(!c.run_until(4_000, |w, _| serves(w, LAST, G3)), "not at once");
    assert!(c.run_until(10_000, |w, _| serves(w, LAST, G3)), "{}", c.w.describe());
    assert_eq!(history_len(&c.ask(LAST, 900, history(K))), 5);
}

/// The server of a rescued group's only copy starts again with a clock an
/// hour ahead. Other groups hear a voter before they have a leader, this one
/// needs nobody: it waits until its engine heard another one, so no batch gets
/// that time. With nobody left to hear it goes on after a while.
#[test]
fn a_lone_rescued_member_waits_for_another_clock() {
    let time = |c: &Lone| c.w.nodes[LAST].leader_state(G3).map(|s| s.last_time().0);
    let truth = |c: &Lone| c.w.now.0 / 1_000_000;
    for others in [true, false] {
        let mut c = three(true);
        rescued(&mut c);
        if !others {
            c.w.dead.extend([3, 4]);
        }
        c.w.wall_ahead_ms[LAST] = 3_600_000;
        let cfg = cfg_of_last(&c);
        c.restart(LAST, cfg);
        if !others {
            assert!(!c.run_until(9_000, |w, _| serves(w, LAST, G3)), "not at once");
        }
        assert!(c.run_until(9_000, |w, _| serves(w, LAST, G3)), "others: {others}: {}", c.w.describe());
        write(&mut c, LAST, 6..=6);
        let ahead = time(&c).unwrap().saturating_sub(truth(&c));
        assert_eq!(ahead > 6_000, !others, "{ahead} ms ahead");
    }
}

/// As above, with another engine on the same server: that one's clock is the
/// same, an hour ahead, and says nothing. The engine waits for one of
/// another server.
#[test]
fn an_engine_of_the_same_server_is_not_another_clock() {
    const NEIGHBOUR: usize = 3;
    let mut c = three(true);
    rescued(&mut c);
    for (i, server) in [(LAST, "s1"), (NEIGHBOUR, "s1"), (4, "s2")] {
        c.w.addrs[i] = format!("{server}:{i}");
    }
    c.w.dead.insert(4);
    for i in [LAST, NEIGHBOUR] {
        c.w.wall_ahead_ms[i] = 3_600_000;
        let cfg = c.w.nodes[i].cfg.clone();
        c.restart(i, cfg);
    }
    assert!(!c.run_until(6_000, |w, _| serves(w, LAST, G3)), "led on its own server's clock: {}", c.w.describe());
    c.w.dead.remove(&4);
    let cfg = c.w.nodes[4].cfg.clone();
    c.restart(4, cfg);
    assert!(c.run_until(3_000, |w, _| serves(w, LAST, G3)), "{}", c.w.describe());
    write(&mut c, LAST, 6..=6);
    let time = c.w.nodes[LAST].leader_state(G3).map(|s| s.last_time().0).unwrap();
    let ahead = time.saturating_sub(c.w.now.0 / 1_000_000);
    assert!(ahead < 6_000, "{ahead} ms ahead");
}

/// Where the engine crashes in the middle of the takeover.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Crash {
    /// The log got its new configuration.
    Written,
    /// The log has its new name, and the step is not answered.
    Renamed,
    Answered,
}

/// Crashed at any step and asked again, the group starts with every write;
/// before the rename only the old, dropped group is there, after it only
/// the new one.
#[test]
fn a_rescue_crashed_at_each_step_starts_again() {
    for at in [Crash::Written, Crash::Renamed, Crash::Answered] {
        let mut c = three(true);
        write(&mut c, 0, 1..=3);
        snapshot_of_all(&mut c, 0);
        write(&mut c, 0, 4..=6);
        lose_two(&mut c);
        let start = rescue(&mut c);
        let bytes = |w: &World| w.disks[LAST].files.iter().filter(|(p, _)| p.starts_with("log/1/")).map(|(_, b)| b.clone()).collect::<Vec<_>>();
        let before = bytes(&c.w);
        c.done.clear();
        c.w.control(c.helpers[LAST], &ToEngine::Admin(start.clone()));
        let reached = c.run_until(10_000, |w, done| {
            let there = |p: &str| w.disks[LAST].files.keys().any(|f| f.starts_with(p));
            match at {
                Crash::Written => bytes(w) != before && there("log/1/"),
                Crash::Renamed => there("log/3/") && done.is_empty(),
                Crash::Answered => !done.is_empty(),
            }
        });
        assert!(reached, "{at:?} never reached: {}", c.w.describe());
        let cfg = cfg_of_last(&c);
        c.restart(LAST, cfg);
        c.run_until(1_000, |_, _| false);
        let here: Vec<GroupId> = c.w.nodes[LAST].groups.keys().copied().collect();
        assert_eq!(here, if at == Crash::Written { vec![] } else { vec![G3] }, "{at:?}");
        assert_eq!(c.step(LAST, start), Ok(()), "{at:?}");
        serve_restored(&mut c, LAST, &[K]);
        assert_eq!(history_len(&c.ask(LAST, 100, history(K))), 6, "{at:?}: {}", c.w.describe());
        write(&mut c, LAST, 7..=7);
        assert_eq!(files(&c, "log/1/"), 0);
    }
}

/// The last copy was behind: its log ends before the newest snapshot, so
/// the group starts from the snapshot and that log is left alone.
#[test]
fn a_last_copy_behind_the_snapshot_adds_nothing() {
    let mut c = three(true);
    write(&mut c, 0, 1..=3);
    c.w.cut = Some(LAST);
    write(&mut c, 0, 4..=6);
    let s = snapshot_of_all(&mut c, 0);
    c.w.dead = [0, 1].into();
    c.w.cut = None;
    c.run_until(5_000, |_, _| false);
    assert!(last(&c.w, LAST, G1).is_some_and(|l| l < s));
    let start = rescue(&mut c);
    assert_eq!(c.step(LAST, start), Ok(()));
    assert!(files(&c, "log/1/") > 0 && files(&c, "log/3/") > 0);
    serve_restored(&mut c, LAST, &[K]);
    assert_eq!(history_len(&c.ask(LAST, 100, history(K))), 6);
    let cfg = cfg_of_last(&c);
    c.restart(LAST, cfg);
    c.wait_serving(LAST, G3, 10_000);
    assert_eq!(history_len(&c.ask(LAST, 101, history(K))), 6);
}

/// The last copy's entry where the snapshot ends has another term: they are
/// not of one log (a leader cut off from the others wrote on after they had
/// elected another), so none of it is taken.
#[test]
fn a_log_that_went_another_way_than_the_snapshot_is_not_taken() {
    let mut c = three(true);
    write(&mut c, 0, 1..=3);
    snapshot_of_all(&mut c, 0);
    write(&mut c, 0, 4..=6);
    lose_two(&mut c);
    let Admin::RestoreGroup { group, from, index, term } = rescue(&mut c) else { panic!() };
    assert_eq!(c.step(LAST, Admin::RestoreGroup { group, from, index, term: term + 1 }), Ok(()));
    serve_restored(&mut c, LAST, &[K]);
    assert_eq!(history_len(&c.ask(LAST, 100, history(K))), 3, "{}", c.w.describe());
}

/// `three`, and group 2 on nodes 3 to 5 (node 4 leads it), which serves `K1`
/// and got one transfer from `K` already: S3 has group 1 with it.
fn three_and_a_destination(sync_on_commit: bool) -> Lone {
    let mut c = three(sync_on_commit);
    super::members(&mut c, G1, &[1, 2, 3]);
    super::members(&mut c, G2, &[3, 4, 5]);
    for e in c.map.iter_mut().filter(|e| e.0 == K1.vshard()) {
        e.1 = G2;
    }
    tell_map(&mut c);
    for i in 2..5 {
        assert_eq!(c.step(i, create(G2, &[3, 4, 5], &[])), Ok(()));
    }
    lead_on(&mut c, G2, 3);
    assert_eq!(c.step(3, Admin::Activate { group: G2, unit: MoveUnit::VShard(K1.vshard()), epoch: 1 }), Ok(()));
    write(&mut c, 0, 1..=1);
    assert!(matches!(c.ask(3, 1, send(K1, 1)), KvReply::Done { .. }));
    assert!(matches!(c.ask(0, 2, transfer_of(1)), KvReply::Done { .. }), "{}", c.w.describe());
    assert!(c.run_until(5_000, |w, _| drained(w, 0, G1)), "{}", c.w.describe());
    snapshot_of_all(&mut c, 0);
    c
}

fn tell_map(c: &mut Lone) {
    for h in c.helpers.clone() {
        c.w.control(h, &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    }
}

/// A transfer of `amount` from `K` to `K1`.
fn transfer_of(amount: u64) -> Request {
    KvRequest::Transfer { from: K, to: KeyAt { key: K1, dc: DcId(1) }, amount }
}

/// The mark of group 1's stream to group 2 there.
fn arrived(w: &TestWorld<Kv>) -> u64 {
    let stream = StreamKey { src_dc: DcId(1), src_group: G1, dst_dc: DcId(1), dst_group: G2 };
    w.nodes[3].leader_state(G2).map_or(0, |s| s.inbound_applied(stream).0)
}

/// Nodes 1 and 2 are gone. Group 1 is rescued as group 3 from the snapshot
/// `s`, and group 2 hears of it. Runs until everything group 3 has for group
/// 2 arrived there.
fn rescue_and_deliver(c: &mut Lone, s: u64) {
    c.w.dead = [0, 1].into();
    no_leader(c);
    assert_eq!(c.step(LAST, Admin::DropGroup { group: G1, to: G3 }), Ok(()));
    let start = store_restored_base(&mut c.s3, G1, G3, s);
    assert_eq!(c.step(LAST, start), Ok(()));
    serve_restored(c, LAST, &[K]);
    for i in [3, 4] {
        assert_eq!(c.step(i, Admin::DropGroup { group: G1, to: G3 }), Ok(()));
    }
    super::members(c, G1, &[]);
    super::members(c, G3, &[3]);
    tell_map(c);
    assert!(c.run_until(20_000, |w, _| drained(w, LAST, G3)), "{}", c.w.describe());
}

/// The last copy led its group, was cut off, and wrote a transfer nobody
/// else got; the two others went on with one of their own, which arrived.
/// Both carry the same sequence of the stream. Rescued, the group has the
/// last copy's transfer: it arrives too, and is not taken for the others'.
#[test]
fn a_transfer_only_the_last_copy_has_arrives_after_a_rescue() {
    for sync_on_commit in [true, false] {
        let mut c = three_and_a_destination(sync_on_commit);
        lead_on(&mut c, G1, LAST);
        let s = c.newest_snapshot(G1).unwrap();
        c.w.cut = Some(LAST);
        let before = last(&c.w, LAST, G1);
        let client = c.w.connect_test(LAST, Listener::Client);
        c.w.send_test(client, &to_bytes(&ClientFrame::Request { id: 3, request: transfer_of(20) }));
        assert!(c.run_until(500, |w, _| last(w, LAST, G1) > before), "{}", c.w.describe());
        assert!(c.run_until(20_000, |w, _| serves(w, 0, G1) || serves(w, 1, G1)), "{}", c.w.describe());
        let l = if serves(&c.w, 0, G1) { 0 } else { 1 };
        assert!(matches!(c.ask(l, 4, transfer_of(10)), KvReply::Done { .. }), "{}", c.w.describe());
        assert!(c.run_until(5_000, |w, _| arrived(w) == 2), "{}", c.w.describe());
        c.w.cut = None;
        rescue_and_deliver(&mut c, s);
        assert_eq!(balance(&mut c, LAST, 100, K), 100 - 1 - 20, "{}", c.w.describe());
        assert_eq!(balance(&mut c, 3, 101, K1), 100 + 1 + 10 + 20, "sync on commit {sync_on_commit}: {}", c.w.describe());
    }
}

/// The two others are lost right after a transfer arrived, before its source
/// recorded that. The last copy knows the transfer was committed: it is
/// sent again under its sequence, and taken for the one that arrived.
#[test]
fn a_committed_transfer_is_not_applied_again_after_a_rescue() {
    let mut c = three_and_a_destination(true);
    let s = c.newest_snapshot(G1).unwrap();
    assert!(matches!(c.ask(0, 3, transfer_of(10)), KvReply::Done { .. }), "{}", c.w.describe());
    let debit = c.status(0, G1).applied.0;
    assert!(c.run_until(5_000, |w, _| arrived(w) == 2), "{}", c.w.describe());
    let has = c.w.nodes[LAST].groups.get(&G1).map(|g| (g.status().commit.0, g.last_index()));
    assert_eq!(has, Some((debit, Some(debit))), "the last copy has the transfer and no record of its arrival");
    rescue_and_deliver(&mut c, s);
    assert_eq!(balance(&mut c, 3, 101, K1), 100 + 1 + 10, "{}", c.w.describe());
}

/// Vshards that left the old group after the state the new one starts from
/// are frozen once the map is known: it gives them to another group at a later
/// epoch. That group may have lost its copy, known here (group 8, restored as
/// 9) or not, so the leader keeps each and says so until it is told to let it
/// go.
#[test]
fn a_rescued_group_keeps_vshards_that_moved_away_until_it_is_told() {
    let mut c = three(true);
    let moved = [K1, K2];
    for k in moved {
        assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    }
    write(&mut c, 0, 1..=3);
    snapshot_of_all(&mut c, 0);
    lose_two(&mut c);
    let start = rescue(&mut c);
    // The first went to group 7, the second to group 8, restored as 9.
    for (k, g) in moved.iter().zip([7, 9]) {
        c.map.retain(|e| e.0 != k.vshard());
        c.map.push((k.vshard(), GroupId(g), MapEpoch(2)));
    }
    c.w.control(c.helpers[LAST], &ToEngine::Admin(Admin::DropGroup { group: GroupId(8), to: GroupId(9) }));
    assert_eq!(c.step(LAST, start), Ok(()));
    serve_restored(&mut c, LAST, &[K]);
    let held = |c: &mut Lone| {
        let _ = c.run_until(3_000, |_, _| false);
        let mut v: Vec<_> = c.w.nodes[LAST].leader_state(G3).expect("leads").vshards().collect();
        v.sort_by_key(|x| x.0);
        let now = c.w.now;
        let mut strays = c.w.nodes[LAST].groups.get_mut(&G3).expect("a member").take_status(now, 0, &mut 0, &mut 1).strays;
        strays.sort_unstable();
        (v, strays)
    };
    let sorted = |mut v: Vec<(VShardId, UnitStatus, u64)>| {
        v.sort_by_key(|x| x.0);
        v
    };
    let mut both = moved.map(|k| k.vshard()).to_vec();
    both.sort_unstable();
    let frozen = |k: Key| (k.vshard(), UnitStatus::Frozen, 1);
    let served = (K.vshard(), UnitStatus::Active, 2);
    assert_eq!(held(&mut c), (sorted(vec![served, frozen(K1), frozen(K2)]), both));
    let unit = MoveUnit::VShard(K1.vshard());
    assert_eq!(c.step(LAST, Admin::Release { group: G3, unit, home: DcId(1), epoch: 2 }), Ok(()));
    assert_eq!(held(&mut c), (sorted(vec![served, frozen(K2)]), vec![K2.vshard()]));
}

/// The new owner of a vshard has it for good once that is committed, if the
/// group has several voters. Back from its last copy it has one for a while,
/// and answers as a group of one.
#[test]
fn a_group_of_three_has_a_vshard_for_good_until_it_is_down_to_one() {
    let mut c = three(true);
    write(&mut c, 0, 1..=3);
    let kept = |group, epoch| Admin::Kept { group, unit: MoveUnit::VShard(K.vshard()), epoch };
    assert_eq!(c.step(0, kept(G1, 1)), Ok(()));
    assert!(refused(&c.step(0, kept(G1, 2)), "not here at epoch 2"));
    snapshot_of_all(&mut c, 0);
    lose_two(&mut c);
    let start = rescue(&mut c);
    assert_eq!(c.step(LAST, start), Ok(()));
    serve_restored(&mut c, LAST, &[K]);
    wait_kept(&mut c, LAST, &kept(G3, 2), 10_000);
}

/// `RestoreGroup` before the old member stopped here is refused: it may
/// still hold the log.
#[test]
fn a_rescue_waits_until_the_old_member_stopped() {
    let mut c = three(true);
    write(&mut c, 0, 1..=3);
    snapshot_of_all(&mut c, 0);
    lose_two(&mut c);
    let s = c.newest_snapshot(G1).unwrap();
    let start = store_restored_base(&mut c.s3, G1, G3, s);
    assert!(refused(&c.step(LAST, start.clone()), "still stops here"));
    let start = rescue(&mut c);
    assert_eq!(c.step(LAST, start), Ok(()));
}

/// The last copy has the debit but never heard that it committed. The
/// destination already took it from the very same leader (seed 542200005).
#[test]
fn a_rescue_does_not_repeat_a_credit_when_the_commit_notice_was_lost() {
    for sync in [true, false] {
        let mut c = three_and_a_destination(sync);
        let s = c.newest_snapshot(G1).unwrap();
        let before = last(&c.w, LAST, G1).unwrap();
        let client = c.w.connect_test(0, Listener::Client);
        c.w.send_test(client, &to_bytes(&ClientFrame::Request { id: 3, request: transfer_of(10) }));
        assert!(c.run_until(500, |w, _| last(w, LAST, G1) > Some(before)));
        c.w.cut = Some(LAST);
        assert!(c.run_until(5_000, |w, _| arrived(w) == 2), "{}", c.w.describe());
        let debit = last(&c.w, LAST, G1).unwrap();
        assert!(c.status(LAST, G1).commit.0 < debit);
        c.w.cut = None;
        rescue_and_deliver(&mut c, s);
        assert_eq!(balance(&mut c, LAST, 100, K), 89);
        assert_eq!(balance(&mut c, 3, 101, K1), 111, "sync {sync}");
    }
}
