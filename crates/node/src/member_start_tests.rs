//! A member that starts with an empty log: a voter added with `JoinGroup`,
//! or one whose first step crashed before its first write and ran again. It
//! must learn the group's members, also from a group so young that its log
//! still starts at the first entry: such a log holds the changes since the
//! group's first configuration, not that one. The same for a member whose log
//! was damaged: it goes on from in front of the damage (`plinth_log`).

use crate::cluster_tests::{activate, ask, history, history_len, send, World};
use crate::testkit::*;
use plinth_core::config::{EngineConfig, Tune, Voters};
use plinth_core::control::{Admin, AdminError, DiskSpace, FromEngine, GroupStatus, Role, ToEngine};
use plinth_core::io::{Input, Listener, Machine as _, Output};
use plinth_core::{DcId, GroupId, Key, LogIndex, MapEpoch, NodeId, VShardId, VSHARDS};
use plinth_kvtest::{key, KvItem, KvReply};
use plinth_wire::{from_bytes, to_bytes};
use prost::Message as _;
use raft::eraftpb::{ConfState, Entry, Message as RaftMessage, MessageType};

type PeerMsg = plinth_core::peer::PeerMsg<KvItem>;

/// The member that starts empty: the fourth node (added), or the third (its
/// create crashed).
const ADDED: usize = 3;
const CRASHED: usize = 2;

/// Peers, map and helper connection of node `i`, as its helper gives them.
fn connect_helper(w: &mut World, i: usize) -> u64 {
    let h = w.connect_test(i, Listener::Control);
    for (j, addr) in w.addrs.clone().into_iter().enumerate().filter(|(j, _)| *j != i) {
        w.control(h, &ToEngine::PeerAddr { node: nid(j as u64 + 1), addr });
    }
    let entries = (0..VSHARDS as u16).map(|v| (VShardId(v), GROUP, MapEpoch(1))).collect();
    w.control(h, &ToEngine::Map { dc: DcId(1), epoch: MapEpoch(1), entries });
    h
}

/// Run `admin` once through `helper`, which stores every upload meanwhile
/// (in the backup DC too).
fn step(w: &mut World, helper: u64, admin: &Admin) -> Result<(), AdminError> {
    w.control(helper, &ToEngine::Admin(admin.clone()));
    let mut answer = None;
    w.run_until(5_000, |w| {
        for frame in w.take_frames(helper) {
            match from_bytes::<FromEngine>(&frame) {
                Ok(FromEngine::Upload { group, object, .. }) => {
                    for dc in [DcId(1), DcId(2)] {
                        w.control(helper, &ToEngine::Verified { group, object: object.clone(), dc });
                    }
                }
                Ok(FromEngine::AdminDone { admin: done, result }) if done == *admin => answer = Some(result),
                _ => {}
            }
        }
        answer.is_some()
    });
    answer.unwrap_or_else(|| panic!("{admin:?} not answered: {}", w.describe()))
}

/// Run `admin` until it is done, as the planner does.
fn done(w: &mut World, helper: u64, admin: &Admin) {
    for _ in 0..200 {
        if step(w, helper, admin).is_ok() {
            return;
        }
        w.run_until(1_000, |_| false);
    }
    panic!("{admin:?} never done: {}", w.describe());
}

fn ids(members: &[usize]) -> Vec<NodeId> {
    members.iter().map(|i| nid(*i as u64 + 1)).collect()
}

fn role(w: &World, i: usize) -> Option<Role> {
    w.nodes[i].group_status(GROUP).map(|s| s.role)
}

fn committed(w: &World, i: usize) -> Option<LogIndex> {
    w.nodes[i].group_status(GROUP).map(|s| s.commit)
}

fn runs(w: &World, i: usize) -> bool {
    w.nodes[i].groups.get(&GROUP).is_some_and(|g| g.is_running())
}

/// Run until node `i` committed all that node `of` did.
fn catch_up(w: &mut World, i: usize, of: usize) {
    let target = committed(w, of);
    assert!(w.run_until(10_000, |w| committed(w, i) >= target), "never caught up: {}", w.describe());
}

/// Wait for a serving leader, `key` on it and one write there. The leader's
/// index and a client of it.
fn first_write(w: &mut World, helpers: &[u64], key: Key) -> (usize, u64) {
    assert!(w.run_until(20_000, |w| w.leader().is_some_and(|l| w.serving(l))), "no leader: {}", w.describe());
    let l = w.leader().expect("leader");
    activate(w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    assert!(matches!(ask(w, client, 1, send(key, 1)), KvReply::Done { .. }));
    (l, client)
}

/// A group on nodes 1-3 with one write, a few seconds old, then its voters
/// changed to `voters` (given the leader's index) with node 4, which joined
/// empty and caught up as a learner. World, leader, a client of it, the key.
fn with_added_voter(voters: impl Fn(usize) -> Vec<usize>) -> (World, usize, u64, Key) {
    let (mut w, helpers) = created_cluster_on(World::with_config(ADDED + 1, |c| c));
    let key = key(7);
    let (l, client) = first_write(&mut w, &helpers, key);
    let h = connect_helper(&mut w, ADDED);
    done(&mut w, h, &Admin::JoinGroup { group: GROUP });
    done(&mut w, helpers[l], &Admin::ChangeMembers { group: GROUP, voters: ids(&voters(l)), learners: vec![] });
    catch_up(&mut w, ADDED, l);
    (w, l, client, key)
}

/// Nodes 1-3 of configuration `cfg` with `GROUP` created. Node 3 crashed
/// after its log's first file was made, before anything was in it (or its
/// disk was full), started again and got the same step again.
fn create_crashed(cfg: impl Fn(EngineConfig) -> EngineConfig) -> (World, Vec<u64>) {
    let mut w = World::with_config(3, &cfg);
    let mut helpers: Vec<u64> = (0..3).map(|i| connect_helper(&mut w, i)).collect();
    let create = Admin::CreateGroup { group: GROUP, voters: ids(&[0, 1, 2]), learners: vec![] };
    crash_before_first_write(&mut w, helpers[CRASHED], &create, cfg(config(CRASHED as u64 + 1)));
    helpers[CRASHED] = connect_helper(&mut w, CRASHED);
    for h in &helpers {
        done(&mut w, *h, &create);
    }
    (w, helpers)
}

/// Run `admin` on node 3 and restart it with `cfg` once its log's first
/// file is there, still empty.
fn crash_before_first_write(w: &mut World, helper: u64, admin: &Admin, cfg: EngineConfig) {
    let dir = format!("log/{}/", GROUP.0);
    w.control(helper, &ToEngine::Admin(admin.clone()));
    assert!(w.run_until(5_000, |w| w.disks[CRASHED].files.keys().any(|p| p.starts_with(&dir))), "{}", w.describe());
    assert!(w.disks[CRASHED].files.iter().filter(|(p, _)| p.starts_with(&dir)).all(|(_, b)| b.is_empty()), "nothing written yet");
    w.restart(CRASHED, cfg);
}

/// Of voters `l`, `behind` and `ahead`, only `l` and `ahead` hold the last
/// acknowledged write; `l` stops dead. The other two are a quorum: one of
/// them must lead with that write. (`behind` can once a member removed a
/// moment ago handed it on.)
fn the_longer_log_leads(mut w: World, l: usize, behind: usize, ahead: usize, client: u64, key: Key) {
    w.cut = Some(behind);
    assert!(matches!(ask(&mut w, client, 2, send(key, 2)), KvReply::Done { .. }));
    let acked = committed(&w, l);
    w.frozen = Some(l);
    w.cut = None;
    let members = w.nodes[ahead].group_members(GROUP);
    let led = w.run_until(30_000, |w| [ahead, behind].into_iter().any(|i| role(w, i) == Some(Role::Leader) && committed(w, i) > acked));
    assert!(led, "two of three voters are up and none leads; node {} knows the members {members:?}: {}", ahead + 1, w.describe());
}

/// The operator adds a fourth voter, to remove one afterwards.
#[test]
fn a_voter_added_to_a_young_group_never_leads_alone() {
    let (mut w, _, _, key) = with_added_voter(|_| vec![0, 1, 2, ADDED]);
    w.cut = Some(ADDED);
    if w.run_until(10_000, |w| w.serving(ADDED)) {
        let members = w.nodes[ADDED].group_members(GROUP);
        let client = w.connect_test(ADDED, Listener::Client);
        let reply = ask(&mut w, client, 1, send(key, 99));
        panic!("node 4, cut off from the other three voters, leads alone (it knows the members {members:?}) and answered a write {reply:?}");
    }
    assert_ne!(role(&w, ADDED), Some(Role::Leader));
    assert_eq!(w.nodes[ADDED].group_members(GROUP), ids(&[0, 1, 2, ADDED]));
}

/// The operator replaces one voter by another in one change.
#[test]
fn a_voter_that_replaced_another_in_a_young_group_can_lead() {
    let (w, l, client, key) = with_added_voter(|l| vec![l, (l + 1) % 3, ADDED]);
    the_longer_log_leads(w, l, (l + 1) % 3, ADDED, client, key);
}

/// The operator adds the new voter as a learner first, then lets it replace
/// a voter. The learner joined empty: until a snapshot told it the members
/// it holds nothing, and as a voter it would only count against the quorum.
#[test]
fn a_learner_that_joined_a_young_group_empty_is_no_voter_yet() {
    let (mut w, helpers) = created_cluster_on(World::with_config(ADDED + 1, |c| c));
    let key = key(7);
    let (l, client) = first_write(&mut w, &helpers, key);
    let h = connect_helper(&mut w, ADDED);
    done(&mut w, h, &Admin::JoinGroup { group: GROUP });
    done(&mut w, helpers[l], &Admin::ChangeMembers { group: GROUP, voters: ids(&[0, 1, 2]), learners: ids(&[ADDED]) });
    let stays = (l + 1) % 3;
    done(&mut w, helpers[l], &Admin::ChangeMembers { group: GROUP, voters: ids(&[l, stays, ADDED]), learners: vec![] });
    // One of the three voters is lost: the other two go on.
    w.cut = Some(stays);
    assert!(matches!(ask(&mut w, client, 2, send(key, 2)), KvReply::Done { .. }));
    let members = ids(&[l.min(stays), l.max(stays), ADDED]);
    assert!(w.run_until(5_000, |w| w.nodes[ADDED].group_members(GROUP) == members), "node 4 knows {:?}", w.nodes[ADDED].group_members(GROUP));
}

/// A learner that took the young group's log knows its members: it becomes
/// a voter at once, without a snapshot.
#[test]
fn a_learner_that_holds_a_young_groups_log_becomes_a_voter_at_once() {
    let (mut w, helpers) = created_cluster_on(World::with_config(ADDED + 1, |c| c));
    let (l, _) = first_write(&mut w, &helpers, key(7));
    let (voters, learners) = (ids(&[0, 1, 2]), ids(&[ADDED]));
    let h = connect_helper(&mut w, ADDED);
    done(&mut w, h, &Admin::CreateGroup { group: GROUP, voters: voters.clone(), learners: learners.clone() });
    done(&mut w, helpers[l], &Admin::ChangeMembers { group: GROUP, voters, learners });
    catch_up(&mut w, ADDED, l);
    // The leader hears that it did.
    w.run_until(1_000, |_| false);
    let promote = Admin::ChangeMembers { group: GROUP, voters: ids(&[0, 1, 2, ADDED]), learners: vec![] };
    assert_eq!(step(&mut w, helpers[l], &promote), Ok(()));
    assert_eq!(w.nodes[l].group_status(GROUP).map(|s| s.first_index), Some(LogIndex(1)), "never trimmed");
}

#[test]
fn a_create_crashed_before_its_first_write_is_created_again() {
    let (mut w, helpers) = create_crashed(|c| c);
    let key = key(7);
    let (l, client) = first_write(&mut w, &helpers, key);
    if l != CRASHED {
        the_longer_log_leads(w, l, 1 - l, CRASHED, client, key);
    }
}

/// The groups in the next status node 3 sends its helper.
fn told(w: &mut World, helper: u64) -> Vec<GroupStatus> {
    let mut list = None;
    w.run_until(5_000, |w| {
        list = w.take_frames(helper).iter().find_map(|f| match from_bytes::<FromEngine>(f) {
            Ok(FromEngine::Status(list)) => Some(list),
            _ => None,
        });
        list.is_some()
    });
    list.unwrap_or_else(|| panic!("no status: {}", w.describe()))
}

/// The planner takes the step again only at an engine that says it has no
/// member of the group: one that waits for that step must say so.
#[test]
fn a_member_that_waits_for_its_first_step_is_not_in_the_status() {
    for admin in [Admin::JoinGroup { group: GROUP }, Admin::CreateGroup { group: GROUP, voters: ids(&[0, 1, 2]), learners: vec![] }] {
        let mut w = World::with_config(3, |c| c);
        let h = connect_helper(&mut w, CRASHED);
        crash_before_first_write(&mut w, h, &admin, config(CRASHED as u64 + 1));
        let h = connect_helper(&mut w, CRASHED);
        assert_eq!(told(&mut w, h), vec![], "{admin:?}");
        assert_eq!(step(&mut w, h, &admin), Ok(()));
        let groups: Vec<_> = told(&mut w, h).iter().map(|s| s.group).collect();
        assert_eq!(groups, vec![GROUP], "{admin:?}");
    }
}

/// Periodic sync: the member created again loses the last write it
/// acknowledged in a power loss. The leader counts it there, and commits
/// past the member's end: raft panics unless the lost-tail guard holds.
#[test]
fn a_member_created_again_catches_up_after_a_power_loss() {
    let periodic = |c| EngineConfig { sync_on_commit: false, ..c };
    let (mut w, helpers) = create_crashed(periodic);
    let key = key(7);
    let (l, client) = first_write(&mut w, &helpers, key);
    assert_ne!(l, CRASHED);
    catch_up(&mut w, CRASHED, l);
    let synced = w.disks[CRASHED].files.clone();
    assert!(matches!(ask(&mut w, client, 2, send(key, 2)), KvReply::Done { .. }));
    catch_up(&mut w, CRASHED, l);
    w.restart(CRASHED, EngineConfig { boot_id: 2, ..periodic(config(CRASHED as u64 + 1)) });
    w.disks[CRASHED].files = synced;
    connect_helper(&mut w, CRASHED);
    catch_up(&mut w, CRASHED, l);
}

/// Node 4 as an engine of DC 2: a standby there.
fn standby() -> NodeId {
    NodeId::in_dc(DcId(2), ADDED as u64 + 1).expect("a DC 2 id")
}

/// `n` nodes, node 4 of them in DC 2 and a standby of the group on nodes 1-3,
/// which has one write. World, helpers, the leader's index, a client of it.
fn with_standby(n: usize, tune: Tune) -> (World, Vec<u64>, usize, u64) {
    let cfg = |c: EngineConfig| {
        let c = EngineConfig { tune: tune.clone(), ..c };
        if c.node == nid(ADDED as u64 + 1) { EngineConfig { node: standby(), dc: DcId(2), ..c } } else { c }
    };
    let (mut w, helpers) = created_cluster_on(World::with_config(n, cfg));
    let (l, client) = first_write(&mut w, &helpers, key(7));
    // The nodes have a link: a delivery went between them.
    for i in 0..3 {
        let peer = w.connect_test(i, Listener::Peer);
        let addr = w.addrs[ADDED].clone();
        w.send_test(peer, &to_bytes(&PeerMsg::Hello { node: standby(), addr }));
    }
    let h = w.connect_test(ADDED, Listener::Control);
    let voters = ids(&[0, 1, 2]);
    done(&mut w, h, &Admin::CreateGroup { group: GROUP, voters: voters.clone(), learners: vec![standby()] });
    done(&mut w, helpers[l], &Admin::ChangeMembers { group: GROUP, voters, learners: vec![standby()] });
    catch_up(&mut w, ADDED, l);
    (w, helpers, l, client)
}

/// The leader keeps its log until a standby (a learner in another DC) has
/// it. One added to a group whose log was never trimmed must take that log
/// from its first entry: else nothing is ever trimmed, and no voter can be
/// replaced. Started as `change-members --learners` of the admin tool does.
#[test]
fn a_standby_added_to_a_young_group_lets_it_trim() {
    const SPARE: usize = ADDED + 1;
    let (mut w, helpers, l, _) = with_standby(SPARE + 1, Tune::default());
    // A voter is lost: a spare engine takes its place.
    let h = connect_helper(&mut w, SPARE);
    done(&mut w, h, &Admin::JoinGroup { group: GROUP });
    let voters = ids(&[l, (l + 1) % 3, SPARE]);
    done(&mut w, helpers[l], &Admin::ChangeMembers { group: GROUP, voters: voters.clone(), learners: vec![standby()] });
    catch_up(&mut w, SPARE, l);
    catch_up(&mut w, ADDED, l);
    let mut members = [voters, vec![standby()]].concat();
    members.sort_unstable();
    let settled = w.run_until(5_000, |w| [l, SPARE, ADDED].iter().all(|i| w.nodes[*i].group_members(GROUP) == members));
    assert!(settled, "the members are not {members:?}: {}", w.describe());
}

/// `Tune::cursor_cap_ms` of the tests that follow.
const CAP_MS: u64 = 300_000;

/// How full the disk of a voter other than the leader is, and how long the
/// log is kept for what is missing in another DC then.
const KEPT_MS: [(DiskSpace, u64); 2] = [(DiskSpace::Ok, CAP_MS), (DiskSpace::Low, 60_000)];

/// `with_standby` with short intervals, and the disk of a voter other than the
/// leader at `level`.
fn with_standby_at(level: DiskSpace, tune: Tune) -> (World, Vec<u64>, usize, u64) {
    let tune = Tune { slice_ms: 200, snapshot_interval_ms: 2_000, cursor_cap_ms: CAP_MS, ..tune };
    let (mut w, helpers, l, client) = with_standby(ADDED + 1, tune);
    w.control(helpers[(l + 1) % 3], &ToEngine::DiskSpace(level));
    (w, helpers, l, client)
}

fn first_index(w: &World, i: usize) -> LogIndex {
    w.nodes[i].group_status(GROUP).expect("member").first_index
}

/// The first entry node `i` still needs, if it has all it committed.
fn needs(w: &World, i: usize) -> LogIndex {
    LogIndex(committed(w, i).expect("member").0 + 1)
}

/// The DC of a standby goes dark, with its store. The group's log is kept for
/// it as long as the setting says, then trimmed on; with little room left on
/// a voter's disk, for a minute only. Back again, the standby takes a snapshot,
/// and holds back trims as before.
#[test]
fn a_dark_standby_holds_back_the_log_for_a_while_only() {
    let home = [DcId(1)];
    for (level, kept_ms) in KEPT_MS {
        let (mut w, helpers, l, client) = with_standby_at(level, Tune::default());
        w.cut = Some(ADDED);
        let needed = needs(&w, ADDED);
        let mut id = 1;
        let mut write = |w: &mut World| {
            id += 1;
            assert!(matches!(ask(w, client, id, send(key(7), id)), KvReply::Done { .. }), "{}", w.describe());
        };
        write(&mut w);
        let dark = w.now;
        while w.now < dark.plus_ms(kept_ms - 5_000) {
            write(&mut w);
            run_storing_in(&home, &mut w, &helpers, 3_000, |_| false);
            assert!(first_index(&w, l) <= needed, "trimmed after {} ms", w.now.since(dark) / 1_000_000);
        }
        for _ in 0..3 {
            let before = first_index(&w, l);
            write(&mut w);
            let trimmed = run_storing_in(&home, &mut w, &helpers, 30_000, |w| first_index(w, l) > before.max(needed));
            assert!(trimmed, "{level:?}: the log is not trimmed: {}", w.describe());
        }
        w.cut = None;
        let target = committed(&w, l);
        let caught_up = run_storing(&mut w, &helpers, 60_000, |w| committed(w, ADDED) >= target);
        assert!(caught_up && first_index(&w, ADDED) > needed, "no snapshot taken: {}", w.describe());
        // It counts again.
        w.cut = Some(ADDED);
        let needed = needs(&w, ADDED);
        for _ in 0..5 {
            write(&mut w);
            run_storing(&mut w, &helpers, 5_000, |_| false);
        }
        assert!(first_index(&w, l) <= needed, "not kept for the standby: {}", w.describe());
    }
}

/// The last entry that leader `l` knows the standby to have.
fn standby_has(w: &World, l: usize) -> LogIndex {
    let raft = w.nodes[l].groups.get(&GROUP).and_then(|g| g.raft()).expect("leads");
    LogIndex(raft.prs().get(standby().0).expect("a member").matched)
}

/// The line between the DCs works until the standby has a little more. What is
/// on its way to it then is lost.
fn takes_a_little(w: &mut World, l: usize) {
    let had = standby_has(w, l);
    w.cut = None;
    assert!(w.run_until(5_000, |w| standby_has(w, l) > had), "it takes nothing: {}", w.describe());
    w.cut = Some(ADDED);
    w.queue.retain(|(to, input)| *to != ADDED || !matches!(input, Input::Received { .. }));
}

/// A standby that takes entries, but fewer than the group writes, is no
/// reason to fill a voter's disk either: the log is trimmed past it, and it
/// takes a snapshot once the line is good again. With room on the disks the
/// log is kept.
#[test]
fn a_slow_standby_does_not_fill_a_disk_that_is_short_of_room() {
    for level in [DiskSpace::Ok, DiskSpace::Low] {
        // An append holds one entry.
        let tune = Tune { batch_close_bytes: 1, ..Tune::default() };
        let (mut w, helpers, l, client) = with_standby_at(level, tune);
        w.cut = Some(ADDED);
        let (start, mut id, mut passed) = (w.now, 1, false);
        while w.now < start.plus_ms(CAP_MS - 60_000) && !passed {
            for _ in 0..3 {
                id += 1;
                assert!(matches!(ask(&mut w, client, id, send(key(7), id)), KvReply::Done { .. }), "{}", w.describe());
            }
            run_storing(&mut w, &helpers, 3_000, |_| false);
            passed = first_index(&w, l).0 > standby_has(&w, l).0 + 1;
            assert!(!passed || w.now >= start.plus_ms(60_000), "trimmed at once");
            if !passed {
                takes_a_little(&mut w, l);
            }
        }
        assert_eq!(passed, level == DiskSpace::Low, "{level:?}: the log starts at {}, the standby has {}", first_index(&w, l).0, standby_has(&w, l).0);
        w.cut = None;
        let target = committed(&w, l);
        assert!(run_storing(&mut w, &helpers, 60_000, |w| committed(w, ADDED) >= target), "{level:?}: {}", w.describe());
    }
}

/// The store of the standby's DC takes nothing, while the standby has every
/// entry. The log is kept for that store as for a dark standby, then trimmed
/// on by what the home store has. Once it has the files it counts again.
#[test]
fn a_store_in_another_dc_holds_back_the_log_for_a_while_only() {
    let home = [DcId(1)];
    for (level, kept_ms) in KEPT_MS {
        let (mut w, helpers, l, client) = with_standby_at(level, Tune::default());
        let mut id = 1;
        let mut write = |w: &mut World| {
            id += 1;
            assert!(matches!(ask(w, client, id, send(key(7), id)), KvReply::Done { .. }), "{}", w.describe());
        };
        for _ in 0..2 {
            let (start, before) = (w.now, first_index(&w, l));
            while w.now < start.plus_ms(kept_ms - 5_000) {
                write(&mut w);
                run_storing_in(&home, &mut w, &helpers, 3_000, |_| false);
                // It had confirmed the last files before that.
                assert!(first_index(&w, l).0 <= before.0 + 6, "trimmed after {} ms", w.now.since(start) / 1_000_000);
            }
            for _ in 0..3 {
                let before = first_index(&w, l);
                write(&mut w);
                let trimmed = run_storing_in(&home, &mut w, &helpers, 30_000, |w| first_index(w, l) > before);
                assert!(trimmed, "{level:?}: the log is not trimmed: {}", w.describe());
            }
            assert!(standby_has(&w, l) >= committed(&w, l).expect("leads"), "it is not the standby that lacks something");
            write(&mut w);
            run_storing(&mut w, &helpers, 30_000, |_| false);
        }
    }
}

/// A group has two or four voters while one is replaced. A learner starts
/// then too, and one that runs answers a repeat (the planner starts every
/// replica again before each change); a new group's voter does not.
#[test]
fn a_learner_starts_while_a_voter_is_replaced() {
    let start = |voters: &[usize]| Admin::CreateGroup { group: GROUP, voters: ids(voters), learners: ids(&[ADDED]) };
    for voters in [&[0, 1][..], &[0, 1, 2, 4][..]] {
        let mut w = World::with_config(ADDED + 1, |c| c);
        let h = connect_helper(&mut w, ADDED);
        for _ in 0..2 {
            assert_eq!(step(&mut w, h, &start(voters)), Ok(()), "{voters:?}");
        }
        let h = connect_helper(&mut w, 0);
        assert!(step(&mut w, h, &start(voters)).is_err(), "{voters:?}");
    }
}

/// A leader whose own log is not trimmed yet sends a new voter that log from
/// its first entry, and beside it the members the group began with. Without
/// them the voter takes none of it.
#[test]
fn a_joined_member_takes_no_log_that_does_not_name_the_members() {
    let mut w = World::with_config(3, |c| c);
    let h = connect_helper(&mut w, CRASHED);
    assert_eq!(step(&mut w, h, &Admin::JoinGroup { group: GROUP }), Ok(()));
    // No leader is here to answer its question.
    w.nodes[CRASHED].groups.get_mut(&GROUP).expect("joined").trust_leaders();
    let peer = w.connect_test(CRASHED, Listener::Peer);
    w.send_test(peer, &to_bytes(&PeerMsg::Hello { node: nid(1), addr: String::new() }));
    let (from, to) = (nid(1).0, nid(CRASHED as u64 + 1).0);
    let entries = vec![Entry { index: 1, term: 1, ..Entry::default() }];
    let append = RaftMessage { msg_type: MessageType::MsgAppend as i32, from, to, term: 1, commit: 1, entries, ..RaftMessage::default() };
    w.send_test(peer, &to_bytes(&PeerMsg::Raft { group: GROUP, msg: append.encode_to_vec() }));
    w.run_until(1_000, |_| false);
    assert_eq!(committed(&w, CRASHED), Some(LogIndex(0)));
    let first = ConfState { voters: ids(&[0, 1, CRASHED]).iter().map(|n| n.0).collect(), ..ConfState::default() };
    let append = RaftMessage { context: first.encode_to_vec(), ..append };
    w.send_test(peer, &to_bytes(&PeerMsg::Raft { group: GROUP, msg: append.encode_to_vec() }));
    w.run_until(1_000, |_| false);
    assert_eq!(committed(&w, CRASHED), Some(LogIndex(1)));
    assert_eq!(w.nodes[CRASHED].group_members(GROUP), ids(&[0, 1, CRASHED]));
    // Also after a restart.
    w.restart(CRASHED, config(CRASHED as u64 + 1));
    assert!(w.run_until(1_000, |w| runs(w, CRASHED)), "{}", w.describe());
    assert_eq!(w.nodes[CRASHED].group_members(GROUP), ids(&[0, 1, CRASHED]));
}

/// A group of two voters (one is being replaced), and one's log is damaged
/// from the start. Nothing commits without it, not even a new leader's first
/// entry, so nothing can be snapshot either: it takes the log itself.
#[test]
fn one_of_two_voters_that_lost_its_whole_log_heals() {
    for leader_too in [false, true] {
        let (mut w, mut helpers) = created_cluster_on(World::with_config(3, |c| c));
        let key = key(7);
        let (l, _) = first_write(&mut w, &helpers, key);
        let hurt = (l + 1) % 3;
        done(&mut w, helpers[l], &Admin::ChangeMembers { group: GROUP, voters: ids(&[l.min(hurt), l.max(hurt)]), learners: vec![] });
        catch_up(&mut w, hurt, l);
        restart_damaged(&mut w, &mut helpers, hurt, true, 0.0);
        if leader_too {
            w.restart(l, config(l as u64 + 1));
            helpers[l] = connect_helper(&mut w, l);
        }
        // (The next election has both votes; the old leader ends before.)
        let healed = |w: &mut World| w.leader().is_some_and(|l| w.serving(l) && [l, hurt].iter().all(|i| committed(w, *i) > Some(LogIndex(4)) && committed(w, *i) >= committed(w, l)));
        assert!(w.run_until(10_000, healed), "{leader_too}: {}", w.describe());
        let led = w.leader().expect("a leader");
        let client = w.connect_test(led, Listener::Client);
        assert!(matches!(ask(&mut w, client, 9, send(key, 9)), KvReply::Done { .. }));
        assert_eq!(history_len(&ask(&mut w, client, 10, history(key))), 2);
    }
}

/// The logs of two of three members are damaged at once. Neither follows a
/// leader that nobody can confirm; the next election has all three votes, and
/// both follow that one.
#[test]
fn two_members_that_forgot_at_once_heal() {
    for part in [0.0, 0.5] {
        let (mut w, mut helpers, l, _, key) = with_writes(true, 20);
        for i in [(l + 1) % 3, (l + 2) % 3] {
            restart_damaged(&mut w, &mut helpers, i, true, part);
        }
        let healed = |w: &mut World| w.leader().is_some_and(|l| w.serving(l) && (0..3).all(|i| committed(w, i) >= committed(w, l)));
        let since = w.now;
        assert!(run_storing(&mut w, &helpers, 60_000, healed), "{part}: {}", w.describe());
        assert!(w.now.since(since) < 10_000_000_000, "{part}: {} ms", w.now.since(since) / 1_000_000);
        let led = w.leader().expect("a leader");
        let client = w.connect_test(led, Listener::Client);
        assert!(matches!(ask(&mut w, client, 1, send(key, 21)), KvReply::Done { .. }));
        assert_eq!(history_len(&ask(&mut w, client, 2, history(key))), 21, "{part}");
    }
}

/// A join is answered once it is on disk: an engine started again before
/// the leader sent it anything still has the group.
#[test]
fn a_joined_member_is_there_after_a_restart() {
    let mut w = World::with_config(3, |c| c);
    let join = Admin::JoinGroup { group: GROUP };
    let h = connect_helper(&mut w, CRASHED);
    assert_eq!(step(&mut w, h, &join), Ok(()));
    w.restart(CRASHED, config(CRASHED as u64 + 1));
    assert!(w.run_until(1_000, |w| runs(w, CRASHED)), "{}", w.describe());
}

#[test]
fn a_join_crashed_before_its_first_write_is_joined_again() {
    let mut w = World::with_config(3, |c| c);
    let join = Admin::JoinGroup { group: GROUP };
    let h = connect_helper(&mut w, CRASHED);
    crash_before_first_write(&mut w, h, &join, config(CRASHED as u64 + 1));
    let h = connect_helper(&mut w, CRASHED);
    w.quiesce();
    assert_eq!(step(&mut w, h, &join), Ok(()));
    assert!(runs(&w, CRASHED));
}

/// The helper asks again when its wait runs out, also while the first write
/// is still on its way. Not done yet: a crash now loses the group.
#[test]
fn a_repeated_start_is_not_done_before_its_first_write_is() {
    let dir = format!("log/{}/", GROUP.0);
    let create = Admin::CreateGroup { group: GROUP, voters: ids(&[0, 1, 2]), learners: vec![] };
    for start in [create, Admin::JoinGroup { group: GROUP }] {
        let mut w = World::with_config(3, |c| c);
        let h = connect_helper(&mut w, CRASHED);
        w.control(h, &ToEngine::Admin(start.clone()));
        done(&mut w, h, &start);
        let on_disk = w.disks[CRASHED].files.iter().any(|(p, b)| p.starts_with(&dir) && !b.is_empty());
        assert!(on_disk, "{start:?} is done, and nothing of it is on disk");
    }
}

/// A new voter waits for no snapshot: a group without a single write, which
/// takes none by itself, would refuse it for good.
#[test]
fn a_young_group_takes_a_new_voter_without_a_snapshot() {
    for written in [true, false] {
        let (mut w, helpers) = created_cluster_on(World::with_config(ADDED + 1, |c| c));
        let l = if written {
            first_write(&mut w, &helpers, key(7)).0
        } else {
            assert!(w.run_until(20_000, |w| w.leader().is_some_and(|l| w.serving(l))), "no leader: {}", w.describe());
            w.leader().expect("leader")
        };
        let h = connect_helper(&mut w, ADDED);
        done(&mut w, h, &Admin::JoinGroup { group: GROUP });
        let change = Admin::ChangeMembers { group: GROUP, voters: ids(&[0, 1, 2, ADDED]), learners: vec![] };
        let asked = w.now;
        done(&mut w, helpers[l], &change);
        // (Asked again after a second: it was a learner first.)
        assert!(w.now.since(asked) < 2_000_000_000, "written: {written}");
        assert_eq!(w.nodes[l].group_status(GROUP).map(|s| s.first_index), Some(LogIndex(1)), "never trimmed");
        assert!(w.run_until(1_000, |w| w.nodes[ADDED].group_members(GROUP) == ids(&[0, 1, 2, ADDED])), "written: {written}: {}", w.describe());
    }
}

/// A voter that does not hold the log cannot help to commit: it is a learner
/// until it does.
#[test]
fn a_new_voter_is_a_learner_until_it_caught_up() {
    let (mut w, helpers) = created_cluster_on(World::with_config(ADDED + 1, |c| c));
    let key = key(7);
    let (l, client) = first_write(&mut w, &helpers, key);
    let a = (l + 1) % 3;
    let change = |voters: &[usize]| Admin::ChangeMembers { group: GROUP, voters: ids(voters), learners: vec![] };
    let conf = |w: &World| w.nodes[l].groups.get(&GROUP).and_then(|g| g.raft()).map(|r| r.prs().conf().to_conf_state()).expect("runs");
    // Its engine does not run the group yet.
    for _ in 0..3 {
        let r = step(&mut w, helpers[l], &change(&[l, a, ADDED]));
        assert!(r.as_ref().is_err_and(|e| format!("{e:?}").contains("is a learner until it holds the log")), "{r:?}");
        w.run_until(1_000, |_| false);
        assert_eq!((conf(&w).voters.len(), conf(&w).learners), (3, vec![nid(ADDED as u64 + 1).0]));
    }
    assert!(matches!(ask(&mut w, client, 2, send(key, 2)), KvReply::Done { .. }));
    let h = connect_helper(&mut w, ADDED);
    done(&mut w, h, &Admin::JoinGroup { group: GROUP });
    done(&mut w, helpers[l], &change(&[l, a, ADDED]));
    assert_eq!((conf(&w).voters.len(), conf(&w).learners), (3, vec![]));
    done(&mut w, helpers[l], &change(&[l, ADDED]));
    assert!(matches!(ask(&mut w, client, 3, send(key, 3)), KvReply::Done { .. }));
}

/// Two voters are left: one forgot the group, and the other was cut off since
/// before it could learn that it is a voter. The member that was removed
/// holds what they lack.
#[test]
fn a_removed_member_hands_on_what_the_voters_lack() {
    let (mut w, mut helpers, l, client, key) = with_writes(true, 5);
    let (gone, cut) = ((l + 1) % 3, (l + 2) % 3);
    let change = |voters: &[usize], learners: &[usize]| Admin::ChangeMembers { group: GROUP, voters: ids(voters), learners: ids(learners) };
    let raft = |w: &World, i: usize| w.nodes[i].groups.get(&GROUP).and_then(|g| g.raft()).map(|r| r.prs().conf().to_conf_state()).expect("runs");
    let me = nid(cut as u64 + 1).0;
    done(&mut w, helpers[l], &change(&[l, gone], &[cut]));
    catch_up(&mut w, cut, l);
    w.cut = Some(cut);
    // It stays caught up as far as the leader knows.
    done(&mut w, helpers[l], &change(&[l, gone, cut], &[]));
    done(&mut w, helpers[l], &change(&[l, cut], &[]));
    assert!(w.run_until(5_000, |w| raft(w, gone).voters.len() == 2), "{}", w.describe());
    assert_eq!(raft(&w, cut).learners, [me]);
    restart_damaged(&mut w, &mut helpers, l, true, 0.0);
    w.cut = None;
    let healed = |w: &mut World| w.leader().is_some_and(|n| n != gone && w.serving(n)) && raft(w, cut).voters.contains(&me);
    assert!(run_storing(&mut w, &helpers, 120_000, healed), "{}", w.describe());
    let led = w.leader().expect("a leader");
    let client2 = w.connect_test(led, Listener::Client);
    assert!(client2 != client && matches!(ask(&mut w, client2, 1, send(key, 6)), KvReply::Done { .. }));
    assert_eq!(history_len(&ask(&mut w, client2, 2, history(key))), 6);
}

/// Both sync modes.
const MODES: [bool; 2] = [true, false];

/// Node `i` ends, a byte of its log changes (`part` of the way into its last
/// file), and it starts again.
pub(crate) fn restart_damaged(w: &mut World, helpers: &mut [u64], i: usize, sync_on_commit: bool, part: f64) {
    let dir = format!("log/{}/", GROUP.0);
    let log = w.disks[i].files.iter_mut().filter(|(p, _)| p.starts_with(&dir)).last().expect("a log").1;
    let end = log.iter().rposition(|b| *b != 0).expect("records");
    log[5 + (end as f64 * part) as usize] ^= 0x10;
    let voters = voters_known(w, i);
    w.restart(i, EngineConfig { sync_on_commit, ..config(i as u64 + 1) });
    helpers[i] = connect_helper(w, i);
    w.control(helpers[i], &ToEngine::Members { dc: DcId(1), group: GROUP, voters });
}

/// The voters as node `i` knows them.
fn voters_known(w: &World, i: usize) -> Vec<NodeId> {
    let raft = w.nodes[i].groups.get(&GROUP).and_then(|g| g.raft()).expect("runs");
    let voters = raft.prs().conf().to_conf_state().voters;
    voters.into_iter().map(|id| crate::raft_id::from_raft(GROUP, id)).collect()
}

/// Where the log of node `i` ends: its last file and the last byte in it.
fn log_end(w: &World, i: usize) -> (String, usize) {
    let dir = format!("log/{}/", GROUP.0);
    w.disks[i].files.iter().rfind(|(p, _)| p.starts_with(&dir)).map(|(p, b)| (p.clone(), b.iter().rposition(|b| *b != 0).unwrap_or(0))).expect("a log")
}

/// Sim seed 740703234: one of three voters was removed, and etcd names it
/// still. The logs of both others are damaged behind that. The one that
/// kept more knows all three: it leads with the votes of the two others.
#[test]
fn a_damaged_member_leads_while_etcd_names_one_that_was_removed() {
    for sync_on_commit in MODES {
        let (mut w, mut helpers, l, client, key) = with_writes(sync_on_commit, 20);
        let (kept, out) = ((l + 1) % 3, (l + 2) % 3);
        let early = log_end(&w, l);
        done(&mut w, helpers[l], &Admin::ChangeMembers { group: GROUP, voters: ids(&[l.min(kept), l.max(kept)]), learners: vec![] });
        for i in 21..=30 {
            assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
        }
        catch_up(&mut w, kept, l);
        let late = log_end(&w, kept);
        for (i, (path, end)) in [(l, (early.0, early.1 + 9)), (kept, (late.0, late.1 - 9))] {
            w.disks[i].files.get_mut(&path).expect("the log")[end] ^= 0x10;
            w.restart(i, EngineConfig { sync_on_commit, ..config(i as u64 + 1) });
            helpers[i] = connect_helper(&mut w, i);
            w.control(helpers[i], &ToEngine::Members { dc: DcId(1), group: GROUP, voters: ids(&[0, 1, 2]) });
        }
        assert!(w.run_until(30_000, |w| role(w, kept) == Some(Role::Leader)), "sync {sync_on_commit}, without node {}: {}", out + 1, w.describe());
    }
}

/// Sim seed 731605751: a group of two voters got two others and lost one of
/// the first two, which was away. The logs of both were then damaged in front
/// of all that: by them, these two were the voters still, and with both their
/// votes one led a second time, beside the voters there are now, without the
/// writes those had acknowledged.
#[test]
fn members_cut_back_to_the_old_voters_do_not_lead_beside_the_new_ones() {
    for sync_on_commit in MODES {
        let cfg = |i: usize| EngineConfig { sync_on_commit, ..config(i as u64 + 1) };
        let (mut w, mut helpers) = created_cluster_on(World::with_config(5, |c| EngineConfig { sync_on_commit, ..c }));
        helpers.extend([3, 4].map(|i| connect_helper(&mut w, i)));
        let key = key(7);
        let (l, client) = first_write(&mut w, &helpers, key);
        let gone = (l + 1) % 3;
        let change = |w: &mut World, voters: &[usize]| done(w, helpers[l], &Admin::ChangeMembers { group: GROUP, voters: ids(voters), learners: vec![] });
        change(&mut w, &[l.min(gone), l.max(gone)]);
        for i in 2..=100 {
            assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
        }
        catch_up(&mut w, gone, l);
        // Where each of the two logs ends now.
        let ends = [l, gone].map(|i| (i, log_end(&w, i)));
        for i in [3, 4] {
            done(&mut w, helpers[i], &Admin::JoinGroup { group: GROUP });
        }
        change(&mut w, &[l.min(gone), l.max(gone), 3]);
        w.cut = Some(gone);
        let now = [l, 3, 4];
        change(&mut w, &now);
        for i in 101..=120 {
            assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
        }
        for i in [3, 4] {
            catch_up(&mut w, i, l);
        }
        let acked = committed(&w, l);
        // The two new ones are out of reach for a while.
        (w.cut, w.frozen) = (Some(3), Some(4));
        for (i, (path, end)) in ends {
            w.disks[i].files.get_mut(&path).expect("the log")[end + 9] ^= 0x10;
            w.restart(i, cfg(i));
            helpers[i] = connect_helper(&mut w, i);
        }
        w.run_until(1_000, |_| false);
        for i in [l, gone] {
            w.control(helpers[i], &ToEngine::Members { dc: DcId(1), group: GROUP, voters: ids(&now) });
        }
        let leads = |w: &World, i: usize| role(w, i) == Some(Role::Leader);
        assert!(!w.run_until(60_000, |w| leads(w, l) || leads(w, gone)), "sync {sync_on_commit}: a second leader: {}", w.describe());
        w.thaw();
        (w.cut, w.frozen) = (None, None);
        // (It has yet to load its state, which nobody fetches for it here.)
        let leads_on = |w: &mut World| [3, 4].into_iter().any(|i| leads(w, i) && committed(w, i) > acked);
        assert!(run_storing(&mut w, &helpers, 60_000, leads_on), "sync {sync_on_commit}: {}", w.describe());
    }
}

/// Sim seed 828500349: group [0, 1, 2] isolates and removes 2, adds 3,
/// removes 1, and adds 4 (now [0, 3, 4]). Node 2 stays uncut at [0, 1, 2].
/// Nodes 0 (current voter) and 1 (removed) suffer log damage before 2's
/// removal and learn `ToEngine::Members { [0, 3, 4] }`. While [3, 4] are out
/// of reach, uncut node 2 campaigns: cut-log nodes 0 and 1 must drop node 2's
/// vote requests (and removed node 1 stays blocked even after
/// `lost_tail_may_vote` flips true), and once [3, 4] return [0, 3, 4] leads
/// past `acked`.
#[test]
fn uncut_removed_member_does_not_lead_with_votes_from_cut_log_members() {
    for sync_on_commit in MODES {
        let cfg = |i: usize| EngineConfig { sync_on_commit, ..config(i as u64 + 1) };
        let (mut w, mut helpers) = created_cluster_on(World::with_config(5, |c| EngineConfig { sync_on_commit, ..c }));
        helpers.extend([3, 4].map(|i| connect_helper(&mut w, i)));
        let key = key(7);
        let (l, client) = first_write(&mut w, &helpers, key);
        let mid = (l + 1) % 3;
        let old = (l + 2) % 3;
        for i in 2..=60 {
            assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
        }
        for i in [mid, old] {
            catch_up(&mut w, i, l);
        }
        // Where `l` and `mid`'s logs end while all three still hold [0, 1, 2].
        let ends = [l, mid].map(|i| (i, log_end(&w, i)));
        for i in [3, 4] {
            done(&mut w, helpers[i], &Admin::JoinGroup { group: GROUP });
        }
        // Isolate `old` so its log stays uncut at [0, 1, 2], then move to [l, mid, 3] and [l, 3, 4].
        w.cut = Some(old);
        let change = |w: &mut World, voters: &[usize]| {
            done(w, helpers[l], &Admin::ChangeMembers { group: GROUP, voters: ids(voters), learners: vec![] });
        };
        change(&mut w, &[l.min(mid), l.max(mid), 3]);
        for i in 61..=65 {
            assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
        }
        catch_up(&mut w, mid, l);
        let now = [l, 3, 4];
        change(&mut w, &now);
        for i in 66..=80 {
            assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
        }
        for i in [3, 4] {
            catch_up(&mut w, i, l);
        }
        let acked = committed(&w, l);

        // Take [3, 4] out of reach and reconnect uncut `old`; corrupt `l` and `mid`
        // back before `old`'s removal and give them current etcd members `[l, 3, 4]`.
        (w.cut, w.frozen) = (Some(3), Some(4));
        for (i, (path, end)) in ends {
            w.disks[i].files.get_mut(&path).expect("the log")[end + 9] ^= 0x10;
            w.restart(i, cfg(i));
            helpers[i] = connect_helper(&mut w, i);
            w.control(helpers[i], &ToEngine::Members { dc: DcId(1), group: GROUP, voters: ids(&now) });
        }
        let leads = |w: &World, i: usize| role(w, i) == Some(Role::Leader);
        assert!(
            !w.run_until(15_000, |w| leads(w, old) || leads(w, l) || leads(w, mid)),
            "sync {sync_on_commit}: a second leader among old voters: {}",
            w.describe()
        );
        // Even if `lost_tail_alone_ms` expires on removed cut-log `mid`, `mid`
        // is excluded from `named` and must still refuse to vote or campaign.
        if let Some(r) = w.nodes[mid].groups.get_mut(&GROUP).and_then(|g| g.raft_mut()) {
            r.lost_tail_may_vote = true;
        }
        assert!(
            !w.run_until(10_000, |w| leads(w, old) || leads(w, l) || leads(w, mid)),
            "sync {sync_on_commit}: split-brain after lost_tail_may_vote on removed cut-log node: {}",
            w.describe()
        );
        w.thaw();
        (w.cut, w.frozen) = (None, None);
        let leads_on = |w: &mut World| [3, 4].into_iter().any(|i| leads(w, i) && committed(w, i) > acked);
        assert!(run_storing(&mut w, &helpers, 60_000, leads_on), "sync {sync_on_commit}: {}", w.describe());
    }
}

/// Sim seeds 828103095 / 828200760: a current voter in `named` whose cut log
/// rolled back to when it was still a learner (`voters: [l, other], learners: [v]`)
/// must still grant votes to another voter in `named` (`l`), so `[l, v]` elects
/// and heals without stalling.
#[test]
fn cut_log_voter_rolled_back_to_learner_still_votes_for_named_voter() {
    let (mut w, mut helpers, l, client, key) = with_writes(true, 10);
    let other = (l + 1) % 3;
    let learner = (l + 2) % 3;
    let change = |w: &mut World, voters: &[usize], learners: &[usize]| {
        done(w, helpers[l], &Admin::ChangeMembers { group: GROUP, voters: ids(voters), learners: ids(learners) });
    };
    change(&mut w, &[l.min(other), l.max(other)], &[learner]);
    catch_up(&mut w, learner, l);
    let end = log_end(&w, learner);

    let now = [l.min(learner), l.max(learner)];
    change(&mut w, &now, &[]);
    for i in 11..=30 {
        assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
    }
    catch_up(&mut w, learner, l);

    // Roll `learner` back to when it was a learner (`[l, other]` voters, `[learner]` learner),
    // give it etcd `named = [l, learner]`, and restart `l` cleanly so `l` needs `learner`'s vote.
    w.disks[learner].files.get_mut(&end.0).expect("the log")[end.1 + 9] ^= 0x10;
    w.restart(learner, config(learner as u64 + 1));
    helpers[learner] = connect_helper(&mut w, learner);
    w.control(helpers[learner], &ToEngine::Members { dc: DcId(1), group: GROUP, voters: ids(&now) });
    w.restart(l, config(l as u64 + 1));
    helpers[l] = connect_helper(&mut w, l);
    w.control(helpers[l], &ToEngine::Members { dc: DcId(1), group: GROUP, voters: ids(&now) });

    let healed = |w: &mut World| role(w, l) == Some(Role::Leader) && committed(w, learner) >= committed(w, l);
    assert!(w.run_until(10_000, healed), "cut-log voter rolled back to learner blocked named voter's election: {}", w.describe());
}

/// Even after `lost_tail_alone_ms` flips `lost_tail_may_vote = true`, a cut-log
/// voter that is still in `named` must not campaign in its obsolete pre-cut
/// configuration (either an old 3-voter config with an uncut removed peer or a
/// 1-voter pre-growth prefix) when `named` already lists voters its cut log
/// does not know.
#[test]
fn cut_log_named_voter_does_not_campaign_in_obsolete_config_after_guard_expires() {
    // Trigger A: [0, 1, 2] -> [0, 1, 3] -> [0, 3, 4], `old` uncut at [0, 1, 2],
    // `l` (in `named = [l, 3, 4]`) and `mid` cut back before `old`'s removal,
    // [3, 4] partitioned, and `lost_tail_may_vote` expires on `l`.
    {
        let cfg = |i: usize| config(i as u64 + 1);
        let (mut w, mut helpers) = created_cluster_on(World::with_config(5, |c| c));
        helpers.extend([3, 4].map(|i| connect_helper(&mut w, i)));
        let key = key(7);
        let (l, client) = first_write(&mut w, &helpers, key);
        let mid = (l + 1) % 3;
        let old = (l + 2) % 3;
        for i in 2..=60 {
            assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
        }
        for i in [mid, old] {
            catch_up(&mut w, i, l);
        }
        let ends = [l, mid].map(|i| (i, log_end(&w, i)));
        for i in [3, 4] {
            done(&mut w, helpers[i], &Admin::JoinGroup { group: GROUP });
        }
        w.cut = Some(old);
        let change = |w: &mut World, voters: &[usize]| {
            done(w, helpers[l], &Admin::ChangeMembers { group: GROUP, voters: ids(voters), learners: vec![] });
        };
        change(&mut w, &[l.min(mid), l.max(mid), 3]);
        for i in 61..=65 {
            assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
        }
        catch_up(&mut w, mid, l);
        let now = [l, 3, 4];
        change(&mut w, &now);
        for i in 66..=80 {
            assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
        }
        for i in [3, 4] {
            catch_up(&mut w, i, l);
        }
        let acked = committed(&w, l);

        (w.cut, w.frozen) = (Some(3), Some(4));
        for (i, (path, end)) in ends {
            w.disks[i].files.get_mut(&path).expect("the log")[end + 9] ^= 0x10;
            w.restart(i, cfg(i));
            helpers[i] = connect_helper(&mut w, i);
            w.control(helpers[i], &ToEngine::Members { dc: DcId(1), group: GROUP, voters: ids(&now) });
        }
        assert!(w.run_until(5_000, |w| runs(w, l) && runs(w, mid)), "cut nodes did not recover: {}", w.describe());
        for i in [l, mid] {
            let r = w.nodes[i].groups.get_mut(&GROUP).and_then(|g| g.raft_mut()).expect("raft runs");
            r.lost_tail_may_vote = true;
        }
        let leads = |w: &World, i: usize| role(w, i) == Some(Role::Leader);
        assert!(
            !w.run_until(10_000, |w| leads(w, l) || leads(w, mid) || leads(w, old)),
            "cut-log named voter split-brained in obsolete [0, 1, 2] after lost_tail_may_vote: {}",
            w.describe()
        );
        w.thaw();
        (w.cut, w.frozen) = (None, None);
        let leads_on = |w: &mut World| [3, 4].into_iter().any(|i| leads(w, i) && committed(w, i) > acked);
        assert!(run_storing(&mut w, &helpers, 60_000, leads_on), "{}", w.describe());
    }

    // Trigger B: grown group [0] -> [0, 1] -> [0, 1, 2] (`named = [0, 1, 2]`).
    // Node 0's log is cut back to its 1-voter prefix (`is_alone() == true`),
    // [1, 2] are partitioned, and `lost_tail_may_vote` expires on node 0.
    {
        let mut w = World::with_config(3, |c| {
            let voters = if c.node == nid(1) { Voters::ONE } else { Voters::THREE };
            EngineConfig { voters, ..c }
        });
        let mut helpers: Vec<u64> = (0..3).map(|i| connect_helper(&mut w, i)).collect();
        let key = key(8);
        done(&mut w, helpers[0], &Admin::CreateGroup { group: GROUP, voters: ids(&[0]), learners: vec![] });
        let (l, client) = first_write(&mut w, &helpers, key);
        assert_eq!(l, 0);
        for i in 2..=5 {
            assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
        }
        w.restart(0, config(1));
        helpers[0] = connect_helper(&mut w, 0);
        assert!(w.run_until(20_000, |w| w.leader() == Some(0) && w.serving(0)), "{}", w.describe());
        let client = w.connect_test(0, Listener::Client);
        let (path, end) = log_end(&w, 0);
        assert!(matches!(ask(&mut w, client, 6, send(key, 6)), KvReply::Done { .. }));
        for i in [1, 2] {
            done(&mut w, helpers[i], &Admin::JoinGroup { group: GROUP });
        }
        done(&mut w, helpers[0], &Admin::ChangeMembers { group: GROUP, voters: ids(&[0, 1]), learners: vec![] });
        done(&mut w, helpers[0], &Admin::ChangeMembers { group: GROUP, voters: ids(&[0, 1, 2]), learners: vec![] });
        for i in 7..=12 {
            assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
        }
        for i in [1, 2] {
            catch_up(&mut w, i, 0);
        }
        let acked = committed(&w, 0);

        (w.cut, w.frozen) = (Some(1), Some(2));
        w.disks[0].files.get_mut(&path).expect("the log")[end] ^= 0x10;
        w.restart(0, config(1));
        helpers[0] = connect_helper(&mut w, 0);
        w.control(helpers[0], &ToEngine::Members { dc: DcId(1), group: GROUP, voters: ids(&[0, 1, 2]) });
        assert!(w.run_until(5_000, |w| runs(w, 0)), "node 0 did not recover cut log: {}", w.describe());
        {
            let r = w.nodes[0].groups.get_mut(&GROUP).and_then(|g| g.raft_mut()).expect("raft runs");
            assert!(r.lost_tail && r.store().is_cut() && r.store().is_alone(), "expected cut 1-voter prefix");
            r.lost_tail_may_vote = true;
        }
        assert!(
            !w.run_until(10_000, |w| role(w, 0) == Some(Role::Leader)),
            "cut-log node 0 elected itself alone after lost_tail_may_vote while named=[0,1,2]: {}",
            w.describe()
        );
        w.thaw();
        (w.cut, w.frozen) = (None, None);
        let leads_on = |w: &mut World| [1, 2].into_iter().any(|i| role(w, i) == Some(Role::Leader) && committed(w, i) > acked);
        assert!(run_storing(&mut w, &helpers, 60_000, leads_on), "{}", w.describe());
    }
}

/// If a planner crashes after `ChangeMembers` commits in Raft and before
/// updating etcd, `named` stays stale. Cutting a current voter's log must not
/// permanently deadlock elections when a live quorum is up (2/2 in [A] -> [A, B],
/// or 2/3 in [A, B, C] -> [A, B, D]).
#[test]
fn stale_etcd_named_after_planner_crash_does_not_deadlock_cut_log_elections() {
    // Helper: 2-voter group grown [0] -> [0, 1] with writes 1..=20, plus log
    // positions after [0, 1] (at write 10) for both nodes.
    let setup_two = || {
        let mut w = World::with_config(2, |c| {
            let voters = if c.node == nid(1) { Voters::ONE } else { Voters::THREE };
            EngineConfig { voters, ..c }
        });
        let mut helpers: Vec<u64> = (0..2).map(|i| connect_helper(&mut w, i)).collect();
        let key = key(9);
        done(&mut w, helpers[0], &Admin::CreateGroup { group: GROUP, voters: ids(&[0]), learners: vec![] });
        let (l, client) = first_write(&mut w, &helpers, key);
        assert_eq!(l, 0);
        for i in 2..=5 {
            assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
        }
        w.restart(0, config(1));
        helpers[0] = connect_helper(&mut w, 0);
        assert!(w.run_until(20_000, |w| w.leader() == Some(0) && w.serving(0)), "{}", w.describe());
        let client = w.connect_test(0, Listener::Client);
        done(&mut w, helpers[1], &Admin::JoinGroup { group: GROUP });
        done(&mut w, helpers[0], &Admin::ChangeMembers { group: GROUP, voters: ids(&[0, 1]), learners: vec![] });
        for i in 6..=10 {
            assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
        }
        catch_up(&mut w, 1, 0);
        let ends = [0, 1].map(|i| log_end(&w, i));
        for i in 11..=20 {
            assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
        }
        catch_up(&mut w, 1, 0);
        let target = committed(&w, 0);
        (w, helpers, ends, target)
    };

    // Trigger A1: [0] -> [0, 1], stale etcd `named = [0]`, node 0 cut after
    // [0, 1], node 1 uncut & ahead. Node 1 must elect and heal node 0.
    {
        let (mut w, mut helpers, ends, target) = setup_two();
        let (path, end) = &ends[0];
        w.disks[0].files.get_mut(path).expect("the log")[end + 9] ^= 0x10;
        w.restart(0, config(1));
        helpers[0] = connect_helper(&mut w, 0);
        for i in [0, 1] {
            w.control(helpers[i], &ToEngine::Members { dc: DcId(1), group: GROUP, voters: ids(&[0]) });
        }
        let healed = |w: &mut World| role(w, 1) == Some(Role::Leader) && committed(w, 0) >= target;
        assert!(w.run_until(10_000, healed), "Trigger A1 deadlocked with stale named=[0]: {}", w.describe());
    }

    // Trigger A2: [0] -> [0, 1], stale etcd `named = [0]`, node 1 cut (both
    // after [0, 1] and empty at byte 5), node 0 restarts cleanly. Node 0 must
    // elect and heal node 1.
    for cut_empty in [false, true] {
        let (mut w, mut helpers, ends, target) = setup_two();
        let (path, end) = &ends[1];
        let pos = if cut_empty { 5 } else { end + 9 };
        w.disks[1].files.get_mut(path).expect("the log")[pos] ^= 0x10;
        w.restart(1, config(2));
        helpers[1] = connect_helper(&mut w, 1);
        w.restart(0, config(1));
        helpers[0] = connect_helper(&mut w, 0);
        for i in [0, 1] {
            w.control(helpers[i], &ToEngine::Members { dc: DcId(1), group: GROUP, voters: ids(&[0]) });
        }
        let healed = |w: &mut World| role(w, 0) == Some(Role::Leader) && committed(w, 1) >= target;
        assert!(w.run_until(10_000, healed), "Trigger A2 (cut_empty={cut_empty}) deadlocked with stale named=[0]: {}", w.describe());
    }

    // Helper: 3-voter replacement [0, 1, 2] -> [l, b, d] with short
    // `lost_tail_alone_ms`, stale etcd `named = [0, 1, 2]`, and `b` + `c` down.
    let cfg_short = |i: usize| {
        let mut c = config(i as u64 + 1);
        c.tune.lost_tail_alone_ms = 2_000;
        c
    };
    let setup_three = || {
        let (mut w, mut helpers) = created_cluster_on(World::with_config(4, |mut c| {
            c.tune.lost_tail_alone_ms = 2_000;
            c
        }));
        helpers.push(connect_helper(&mut w, 3));
        let key = key(10);
        let (l, client) = first_write(&mut w, &helpers, key);
        let (b, c, d) = ((l + 1) % 3, (l + 2) % 3, 3);
        done(&mut w, helpers[d], &Admin::JoinGroup { group: GROUP });
        done(&mut w, helpers[l], &Admin::ChangeMembers { group: GROUP, voters: ids(&[l, b, d]), learners: vec![] });
        for i in 2..=10 {
            assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
        }
        for i in [b, d] {
            catch_up(&mut w, i, l);
        }
        let end_l = log_end(&w, l);
        let end_d = log_end(&w, d);
        for i in 11..=20 {
            assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
        }
        for i in [b, d] {
            catch_up(&mut w, i, l);
        }
        let target = committed(&w, l);
        (w.cut, w.frozen) = (Some(b), Some(c));
        (w, helpers, l, d, end_l, end_d, target)
    };

    // Trigger B1: [A, B, C] -> [A, B, D], stale `named = [A, B, C]`, B down,
    // A (`l`) cut after [A, B, D], D uncut & ahead. D must elect and heal A.
    {
        let (mut w, mut helpers, l, d, end_l, _, target) = setup_three();
        w.disks[l].files.get_mut(&end_l.0).expect("the log")[end_l.1 + 9] ^= 0x10;
        w.restart(l, cfg_short(l));
        helpers[l] = connect_helper(&mut w, l);
        for i in [l, d] {
            w.control(helpers[i], &ToEngine::Members { dc: DcId(1), group: GROUP, voters: ids(&[0, 1, 2]) });
        }
        let healed = |w: &mut World| role(w, d) == Some(Role::Leader) && committed(w, l) >= target;
        assert!(w.run_until(15_000, healed), "Trigger B1 deadlocked with stale named=[0,1,2]: {}", w.describe());
    }

    // Trigger B2: [A, B, C] -> [A, B, D], stale `named = [A, B, C]`, B down,
    // D cut (after [A, B, D] or empty at byte 5), A (`l`) restarts cleanly.
    // A must elect and heal D.
    for cut_empty in [false, true] {
        let (mut w, mut helpers, l, d, _, end_d, target) = setup_three();
        let pos = if cut_empty { 5 } else { end_d.1 + 9 };
        w.disks[d].files.get_mut(&end_d.0).expect("the log")[pos] ^= 0x10;
        w.restart(d, cfg_short(d));
        helpers[d] = connect_helper(&mut w, d);
        w.restart(l, cfg_short(l));
        helpers[l] = connect_helper(&mut w, l);
        for i in [l, d] {
            w.control(helpers[i], &ToEngine::Members { dc: DcId(1), group: GROUP, voters: ids(&[0, 1, 2]) });
        }
        let healed = |w: &mut World| role(w, l) == Some(Role::Leader) && committed(w, d) >= target;
        assert!(w.run_until(15_000, healed), "Trigger B2 (cut_empty={cut_empty}) deadlocked with stale named=[0,1,2]: {}", w.describe());
    }
}

/// If cut-log members restart while helpers/etcd are unreachable past
/// `election_ms` (`named.is_empty()`), `may_not_vote_for` must still block
/// their votes so an uncut removed voter cannot collect weak votes and win
/// split-brain leadership.
#[test]
fn uncut_removed_member_does_not_lead_while_cut_log_members_lack_named() {
    let cfg = |i: usize| config(i as u64 + 1);
    let (mut w, mut helpers) = created_cluster_on(World::with_config(5, |c| c));
    helpers.extend([3, 4].map(|i| connect_helper(&mut w, i)));
    let key = key(11);
    let (l, client) = first_write(&mut w, &helpers, key);
    let mid = (l + 1) % 3;
    let old = (l + 2) % 3;
    for i in 2..=60 {
        assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
    }
    for i in [mid, old] {
        catch_up(&mut w, i, l);
    }
    let ends = [l, mid].map(|i| (i, log_end(&w, i)));
    for i in [3, 4] {
        done(&mut w, helpers[i], &Admin::JoinGroup { group: GROUP });
    }
    w.cut = Some(old);
    let change = |w: &mut World, voters: &[usize]| {
        done(w, helpers[l], &Admin::ChangeMembers { group: GROUP, voters: ids(voters), learners: vec![] });
    };
    change(&mut w, &[l.min(mid), l.max(mid), 3]);
    for i in 61..=65 {
        assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
    }
    catch_up(&mut w, mid, l);
    let now = [l, 3, 4];
    change(&mut w, &now);
    for i in 66..=80 {
        assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
    }
    for i in [3, 4] {
        catch_up(&mut w, i, l);
    }
    let acked = committed(&w, l);

    // Take [3, 4] out of reach and reconnect uncut `old`; corrupt `l` and `mid`
    // back before `old`'s removal and do NOT send `ToEngine::Members` yet
    // (`named` stays empty past `election_ms`).
    (w.cut, w.frozen) = (Some(3), Some(4));
    for (i, (path, end)) in ends {
        w.disks[i].files.get_mut(&path).expect("the log")[end + 9] ^= 0x10;
        w.restart(i, cfg(i));
        helpers[i] = connect_helper(&mut w, i);
    }
    let leads = |w: &World, i: usize| role(w, i) == Some(Role::Leader);
    assert!(
        !w.run_until(10_000, |w| leads(w, old) || leads(w, l) || leads(w, mid)),
        "uncut removed voter won split-brain leadership while cut-log members had empty named: {}",
        w.describe()
    );
    for i in [l, mid] {
        w.control(helpers[i], &ToEngine::Members { dc: DcId(1), group: GROUP, voters: ids(&now) });
    }
    w.thaw();
    (w.cut, w.frozen) = (None, None);
    let leads_on = |w: &mut World| [3, 4].into_iter().any(|i| leads(w, i) && committed(w, i) > acked);
    assert!(run_storing(&mut w, &helpers, 60_000, leads_on), "{}", w.describe());
}

/// A cut-log member must not treat arbitrary subsets of
/// `voters ∪ lost_tail_removed` as "no newer than the cut log":
/// - Trigger A (3-voter node reuse `[A, B, C] -> [A, B, D] -> [A, C, D]`):
///   `named = [A, C, D]` mixes `C` (in `lost_tail_removed`) with `D` (in
///   `voters`) while excluding `B`; cut `A` must neither campaign nor vote for
///   uncut `B` even past `lost_tail_alone_ms`.
/// - Trigger B (voter shrink `[0, 1, 2, 3, 4] -> [A, B]`): `named = [A, B]`
///   is a strict subset of the old 5-voter config; cut removed voters must
///   neither campaign nor vote for each other even past `lost_tail_alone_ms`.
#[test]
fn cut_log_does_not_split_brain_on_reused_voter_or_shrink() {
    let cfg_short = |i: usize| {
        let mut c = config(i as u64 + 1);
        c.tune.lost_tail_alone_ms = 2_000;
        c
    };

    // Trigger A: 3-voter node reuse [l, b, c] -> [l, b, d] -> [l, c, d].
    {
        let (mut w, mut helpers) = created_cluster_on(World::with_config(4, |mut c| {
            c.tune.lost_tail_alone_ms = 2_000;
            c
        }));
        helpers.push(connect_helper(&mut w, 3));
        let k = key(12);
        let (l, client) = first_write(&mut w, &helpers, k);
        let (b, c, d) = ((l + 1) % 3, (l + 2) % 3, 3);
        done(&mut w, helpers[d], &Admin::JoinGroup { group: GROUP });
        done(&mut w, helpers[l], &Admin::ChangeMembers { group: GROUP, voters: ids(&[l, b, d]), learners: vec![] });
        for i in 2..=10 {
            assert!(matches!(ask(&mut w, client, i, send(k, i)), KvReply::Done { .. }));
        }
        for i in [b, d] {
            catch_up(&mut w, i, l);
        }
        let end_l = log_end(&w, l);

        // Partition b (stays uncut at [l, b, d]) and swap b -> c.
        w.cut = Some(b);
        done(&mut w, helpers[l], &Admin::ChangeMembers { group: GROUP, voters: ids(&[l, c, d]), learners: vec![] });
        for i in 11..=20 {
            assert!(matches!(ask(&mut w, client, i, send(k, i)), KvReply::Done { .. }));
        }
        for i in [c, d] {
            catch_up(&mut w, i, l);
        }
        let acked = committed(&w, l);

        // Isolate [c, d] so only cut `l` (at [l, b, d] with lost_tail_removed=[c])
        // and uncut `b` (at [l, b, d]) can communicate, while etcd names [l, c, d].
        (w.cut, w.frozen) = (Some(c), Some(d));
        w.disks[l].files.get_mut(&end_l.0).expect("the log")[end_l.1 + 9] ^= 0x10;
        w.restart(l, cfg_short(l));
        helpers[l] = connect_helper(&mut w, l);
        w.control(helpers[l], &ToEngine::Members { dc: DcId(1), group: GROUP, voters: ids(&[l, c, d]) });
        assert!(w.run_until(2_000, |w| runs(w, l)), "cut l did not start: {}", w.describe());
        let c_raft = crate::raft_id::to_raft(GROUP, nid(c as u64 + 1));
        assert!(
            w.nodes[l].groups.get(&GROUP).and_then(|g| g.raft()).is_some_and(|r| r.lost_tail && r.store().is_cut() && r.lost_tail_removed == vec![c_raft]),
            "expected cut l with lost_tail_removed=[c]: {}",
            w.describe()
        );
        assert!(
            !w.run_until(8_000, |w| role(w, l) == Some(Role::Leader) || role(w, b) == Some(Role::Leader)),
            "Trigger A split-brain on reused voter: {}",
            w.describe()
        );

        // Reconnect [c, d]: live config [l, c, d] must elect and heal l.
        w.thaw();
        (w.cut, w.frozen) = (None, None);
        for i in [c, d] {
            w.control(helpers[i], &ToEngine::Members { dc: DcId(1), group: GROUP, voters: ids(&[l, c, d]) });
        }
        let healed = |w: &mut World| [c, d].into_iter().any(|i| role(w, i) == Some(Role::Leader)) && committed(w, l) >= acked;
        assert!(run_storing(&mut w, &helpers, 30_000, healed), "Trigger A did not heal l: {}", w.describe());
    }

    // Trigger B: voter shrink [0, 1, 2, 3, 4] -> [l, keep].
    {
        let (mut w, mut helpers) = created_cluster_on(World::with_config(5, |mut c| {
            c.tune.lost_tail_alone_ms = 2_000;
            c
        }));
        helpers.extend([3, 4].map(|i| connect_helper(&mut w, i)));
        let k = key(13);
        let (l, client) = first_write(&mut w, &helpers, k);
        for i in [3, 4] {
            done(&mut w, helpers[i], &Admin::JoinGroup { group: GROUP });
        }
        done(&mut w, helpers[l], &Admin::ChangeMembers { group: GROUP, voters: ids(&[0, 1, 2, 3, 4]), learners: vec![] });
        for i in 2..=5 {
            assert!(matches!(ask(&mut w, client, i, send(k, i)), KvReply::Done { .. }));
        }
        for i in 0..5 {
            catch_up(&mut w, i, l);
        }
        let keep = (l + 1) % 3;
        let dropped: Vec<usize> = (0..5).filter(|&i| i != l && i != keep).collect();
        let ends: Vec<(usize, (String, usize))> = dropped.iter().map(|&i| (i, log_end(&w, i))).collect();
        for i in 6..=15 {
            assert!(matches!(ask(&mut w, client, i, send(k, i)), KvReply::Done { .. }));
        }
        for i in 0..5 {
            catch_up(&mut w, i, l);
        }
        done(&mut w, helpers[l], &Admin::ChangeMembers { group: GROUP, voters: ids(&[l, keep]), learners: vec![] });

        // Isolate live voters [l, keep]; corrupt the 3 removed voters back to
        // the 5-voter config and tell them etcd names [l, keep].
        (w.cut, w.frozen) = (Some(l), Some(keep));
        for (i, (path, end)) in ends {
            w.disks[i].files.get_mut(&path).expect("the log")[end + 9] ^= 0x10;
            w.restart(i, cfg_short(i));
            helpers[i] = connect_helper(&mut w, i);
            w.control(helpers[i], &ToEngine::Members { dc: DcId(1), group: GROUP, voters: ids(&[l, keep]) });
        }
        assert!(
            !w.run_until(8_000, |w| dropped.iter().any(|&i| role(w, i) == Some(Role::Leader))),
            "Trigger B split-brain after voter shrink: {}",
            w.describe()
        );
    }
}

/// A cut-log member holding an uncommitted, unapplied `AddNode(D)` entry in
/// its log tail must not have `Group::tick` inject `D` into
/// `raft.lost_tail_removed` before `may_lack_voters` / `may_not_vote_for` run:
/// doing so makes the cut member treat `named = [l, a, D]` as already known
/// and split-brain in its old applied config `[l, a, c]` past
/// `lost_tail_alone_ms`.
#[test]
fn cut_log_with_unapplied_add_node_does_not_split_brain() {
    let cfg_short = |i: usize| {
        let mut c = config(i as u64 + 1);
        c.tune.lost_tail_alone_ms = 2_000;
        c
    };
    let (mut w, mut helpers) = created_cluster_on(World::with_config(3, |mut c| {
        c.tune.lost_tail_alone_ms = 2_000;
        c
    }));
    let k = key(14);
    let (l, _client) = first_write(&mut w, &helpers, k);
    let (a, c_node) = ((l + 1) % 3, (l + 2) % 3);
    catch_up(&mut w, a, l);
    catch_up(&mut w, c_node, l);

    // Pause leader `l` and isolate `c_node` while delivering an uncommitted
    // joint ConfChangeV2 adding node 4 (index 3) + a follow-up entry to `a`.
    (w.frozen, w.cut) = (Some(l), Some(c_node));
    let (term, last, last_term, commit, cur_conf) = {
        let r = w.nodes[a].groups.get(&GROUP).and_then(|g| g.raft()).expect("a runs");
        let last = r.raft_log.last_index();
        (r.term, last, r.raft_log.term(last).expect("last term"), r.raft_log.committed, r.prs().conf().to_conf_state())
    };
    let cc = crate::group::member_change(GROUP, &cur_conf, &ids(&[l, a, 3]), &[]);
    let conf_entry = Entry {
        index: last + 1,
        term,
        entry_type: raft::eraftpb::EntryType::EntryConfChangeV2.into(),
        data: cc.encode_to_vec().into(),
        ..Entry::default()
    };
    let (from, to) = (crate::raft_id::to_raft(GROUP, nid(l as u64 + 1)), crate::raft_id::to_raft(GROUP, nid(a as u64 + 1)));
    let peer = w.connect_test(a, Listener::Peer);
    w.send_test(peer, &to_bytes(&PeerMsg::Hello { node: nid(l as u64 + 1), addr: String::new() }));
    let append1 = RaftMessage {
        msg_type: MessageType::MsgAppend.into(),
        from,
        to,
        term,
        index: last,
        log_term: last_term,
        commit,
        entries: vec![conf_entry],
        ..RaftMessage::default()
    };
    w.send_test(peer, &to_bytes(&PeerMsg::Raft { group: GROUP, msg: append1.encode_to_vec() }));
    assert!(
        w.run_until(2_000, |w| w.nodes[a].groups.get(&GROUP).and_then(|g| g.raft()).is_some_and(|r| r.raft_log.persisted > last)),
        "conf entry did not persist on a: {}",
        w.describe()
    );
    let end_after_conf = log_end(&w, a);

    let append2 = RaftMessage {
        msg_type: MessageType::MsgAppend.into(),
        from,
        to,
        term,
        index: last + 1,
        log_term: term,
        commit,
        entries: vec![Entry { index: last + 2, term, data: vec![0xaa; 64].into(), ..Entry::default() }],
        ..RaftMessage::default()
    };
    w.send_test(peer, &to_bytes(&PeerMsg::Raft { group: GROUP, msg: append2.encode_to_vec() }));
    assert!(
        w.run_until(2_000, |w| w.nodes[a].groups.get(&GROUP).and_then(|g| g.raft()).is_some_and(|r| r.raft_log.persisted >= last + 2)),
        "tail entry did not persist on a: {}",
        w.describe()
    );

    // Cut `a`'s log right after the uncommitted ConfChangeV2, reconnect uncut
    // `c_node` (keeping `l` frozen), and deliver etcd's `named = [l, a, 3]`.
    w.disks[a].files.get_mut(&end_after_conf.0).expect("the log")[end_after_conf.1 + 9] ^= 0x10;
    w.cut = None;
    w.restart(a, cfg_short(a));
    helpers[a] = connect_helper(&mut w, a);
    w.control(helpers[a], &ToEngine::Members { dc: DcId(1), group: GROUP, voters: ids(&[l, a, 3]) });
    assert!(w.run_until(2_000, |w| runs(w, a)), "cut a did not start: {}", w.describe());
    assert!(
        w.nodes[a].groups.get(&GROUP).and_then(|g| g.raft()).is_some_and(|r| {
            r.lost_tail && r.store().is_cut() && r.raft_log.last_index() == last + 1 && r.raft_log.committed == commit
        }),
        "expected cut a with uncommitted AddNode at last_index: {}",
        w.describe()
    );

    assert!(
        !w.run_until(8_000, |w| role(w, a) == Some(Role::Leader) || role(w, c_node) == Some(Role::Leader)),
        "cut-log member with unapplied AddNode split-brained with removed voter: {}",
        w.describe()
    );
    assert!(
        w.nodes[a].groups.get(&GROUP).and_then(|g| g.raft()).is_some_and(|r| r.lost_tail_removed.is_empty()),
        "blocked campaign must not pollute raft.lost_tail_removed"
    );
}

/// Nodes 1-3 with `n` writes on every one of them: the leader, a client of
/// it and the key.
fn with_writes(sync_on_commit: bool, n: u64) -> (World, Vec<u64>, usize, u64, Key) {
    let (mut w, helpers) = created_cluster_on(World::with_config(3, |c| EngineConfig { sync_on_commit, ..c }));
    let key = key(7);
    let (l, client) = first_write(&mut w, &helpers, key);
    for i in 2..=n {
        assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
    }
    for i in 0..3 {
        catch_up(&mut w, i, l);
    }
    (w, helpers, l, client, key)
}

/// Run until `cond`, storing every upload the engines ask for meanwhile.
fn run_storing(w: &mut World, helpers: &[u64], ms: u64, cond: impl FnMut(&mut World) -> bool) -> bool {
    run_storing_in(&[DcId(1), DcId(2)], w, helpers, ms, cond)
}

/// `run_storing` while only the stores of `dcs` are there.
fn run_storing_in(dcs: &[DcId], w: &mut World, helpers: &[u64], ms: u64, mut cond: impl FnMut(&mut World) -> bool) -> bool {
    w.run_until(ms, |w| {
        for h in helpers {
            for frame in w.take_frames(*h) {
                if let Ok(FromEngine::Upload { group, object, .. }) = from_bytes::<FromEngine>(&frame) {
                    for dc in dcs.iter().copied() {
                        w.control(*h, &ToEngine::Verified { group, object: object.clone(), dc });
                    }
                }
            }
        }
        cond(w)
    })
}

/// A follower whose log is damaged takes what it lacks from the leader, by
/// itself, and leads with every write once the old leader is gone: damaged
/// half way (it keeps a part) and in its first header (it starts empty, and
/// needs the young group's first snapshot).
#[test]
fn a_member_with_a_damaged_log_heals_and_can_lead() {
    for sync in MODES {
        for part in [0.0, 0.5] {
            let (mut w, mut helpers, l, _, key) = with_writes(sync, 20);
            let (hurt, other) = ((l + 1) % 3, (l + 2) % 3);
            restart_damaged(&mut w, &mut helpers, hurt, sync, part);
            assert!(committed(&w, hurt) < committed(&w, l), "nothing was lost");
            let whole = |w: &mut World| committed(w, hurt) >= committed(w, l) && w.nodes[hurt].groups.get(&GROUP).and_then(|g| g.raft()).is_some_and(|r| !r.lost_tail);
            assert!(run_storing(&mut w, &helpers, 60_000, whole), "sync {sync}, part {part}: {}", w.describe());
            // Only it and the old leader hold the last write: it must lead.
            let l = w.leader().expect("a leader");
            if l == hurt {
                continue;
            }
            let client = w.connect_test(l, Listener::Client);
            w.cut = Some(other);
            assert!(matches!(ask(&mut w, client, 100, send(key, 100)), KvReply::Done { .. }), "sync {sync}, part {part}");
            let acked = committed(&w, l);
            w.frozen = Some(l);
            w.cut = None;
            let led = w.run_until(30_000, |w| role(w, hurt) == Some(Role::Leader) && committed(w, hurt) > acked);
            assert!(led, "sync {sync}, part {part}: {}", w.describe());
            if part == 0.0 {
                // Its log is trimmed: it fetches the state, which nobody
                // answers here.
                continue;
            }
            assert!(w.run_until(5_000, |w| w.serving(hurt)), "{}", w.describe());
            let client = w.connect_test(hurt, Listener::Client);
            assert_eq!(history_len(&ask(&mut w, client, 1, history(key))), 21, "sync {sync}, part {part}");
        }
    }
}

/// The old leader stands still, and the other two elect the next one and
/// commit a write. One of them loses the end of its log, its vote with it, as
/// the next leader stands still and the old one goes on. It must not count
/// for the old one, which would commit another write in the place of the first
/// (sim seed 99707493).
#[test]
fn a_member_that_forgot_its_vote_does_not_help_the_old_leader() {
    for sync in MODES {
        let (mut w, mut helpers, old, client, key) = with_writes(sync, 100);
        let (hurt, next) = ((old + 1) % 3, (old + 2) % 3);
        let dir = format!("log/{}/", GROUP.0);
        let (path, end) = w.disks[hurt].files.iter().rfind(|(p, _)| p.starts_with(&dir)).map(|(p, b)| (p.clone(), b.iter().rposition(|b| *b != 0).unwrap_or(0) as u64)).expect("a log");
        (w.cut, w.frozen) = (Some(old), Some(old));
        assert!(w.run_until(20_000, |w| [hurt, next].iter().any(|i| w.serving(*i))), "{}", w.describe());
        if w.serving(hurt) {
            w.control(helpers[hurt], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(next as u64 + 1) }));
            assert!(w.run_until(20_000, |w| w.serving(next)), "{}", w.describe());
        }
        let second = w.connect_test(next, Listener::Client);
        assert!(matches!(ask(&mut w, second, 101, send(key, 101)), KvReply::Done { .. }));
        catch_up(&mut w, hurt, next);
        assert!(end > 4_096, "a part of the log is kept: {end}");
        w.disks[hurt].bad_from = Some((path, end / 4_096 * 4_096));
        w.restart(hurt, EngineConfig { sync_on_commit: sync, ..config(hurt as u64 + 1) });
        helpers[hurt] = connect_helper(&mut w, hurt);
        w.thaw();
        (w.cut, w.frozen) = (None, Some(next));
        w.send_test(client, &to_bytes(&crate::ClientFrameFor::<plinth_kvtest::Kv>::Request { id: 200, request: send(key, 200) }));
        // Its log had the first 100 writes, so the next commit is another.
        let before = committed(&w, old);
        w.run_until(5_000, |w| committed(w, old) > before);
        assert_eq!(committed(&w, old), before, "sync {sync}: committed in the place of write 101: {}", w.describe());
        w.thaw();
        let healed = |w: &mut World| w.leader().is_some_and(|l| w.serving(l) && (0..3).all(|i| committed(w, i) >= committed(w, l)));
        assert!(run_storing(&mut w, &helpers, 60_000, healed), "sync {sync}: {}", w.describe());
        let led = w.leader().expect("a leader");
        let client = w.connect_test(led, Listener::Client);
        assert_eq!(history_len(&ask(&mut w, client, 1, history(key))), 101, "sync {sync}");
    }
}

/// Two members hold a write; one of them ends and the other's log is
/// damaged in front of it. The third, which never got it, must not lead with
/// that member's vote: the write is still there once the first is back. Nor
/// when the third lost power meanwhile (sim seed 92105898): two members back
/// from a power loss soon go on without the third, but this one knows that
/// writes are missing.
#[test]
fn a_damaged_log_does_not_vote_for_one_that_lacks_its_writes() {
    for (sync, power_loss) in [(true, false), (false, false), (false, true)] {
        let (mut w, mut helpers, l, client, key) = with_writes(sync, 20);
        let (hurt, behind) = ((l + 1) % 3, (l + 2) % 3);
        w.cut = Some(behind);
        for i in 21..=30 {
            assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
        }
        catch_up(&mut w, hurt, l);
        w.frozen = Some(l);
        w.cut = None;
        if power_loss {
            w.restart(behind, EngineConfig { sync_on_commit: sync, boot_id: 2, ..config(behind as u64 + 1) });
            helpers[behind] = connect_helper(&mut w, behind);
        }
        restart_damaged(&mut w, &mut helpers, hurt, sync, 0.8);
        let leads = |w: &World, i: usize| role(w, i) == Some(Role::Leader);
        assert!(!w.run_until(60_000, |w| leads(w, behind) || leads(w, hurt)), "sync {sync}, power loss {power_loss}: leads without the writes: {}", w.describe());
        w.thaw();
        let healed = |w: &mut World| {
            let whole = |i: usize| w.nodes[i].groups.get(&GROUP).and_then(|g| g.raft()).is_some_and(|r| !r.lost_tail);
            w.leader().is_some_and(|l| w.serving(l) && (0..3).all(|i| whole(i) && committed(w, i) >= committed(w, l)))
        };
        assert!(run_storing(&mut w, &helpers, 60_000, healed), "sync {sync}, power loss {power_loss}: {}", w.describe());
        let led = w.leader().expect("a leader");
        let client = w.connect_test(led, Listener::Client);
        assert_eq!(history_len(&ask(&mut w, client, 1, history(key))), 30, "sync {sync}");
    }
}

/// Run node 1 until every log is read or nothing happens any more, a disk
/// that answers the oldest read only once nothing else is left to do, and
/// needs 50 ms for each. Calls `seen` with how many reads are
/// under way, before each answer.
fn read_slowly(w: &mut World, mut seen: impl FnMut(&mut World, usize)) {
    let mut reads = std::collections::VecDeque::new();
    loop {
        while let Some((i, input)) = w.queue.pop_front() {
            let mut out = Vec::new();
            w.nodes[i].handle(w.now, 0, input, &mut out);
            for o in out {
                match o {
                    Output::Read { .. } => reads.push_back(o),
                    o => w.output(i, o),
                }
            }
        }
        seen(w, reads.len());
        let Some(read) = reads.pop_front() else { return };
        w.output(0, read);
        w.now = w.now.plus_ms(50);
        while let Some(due) = w.timers.first_entry().filter(|t| t.key().0 <= w.now) {
            let (i, token) = due.remove();
            w.queue.push_back((i, Input::Timer { token }));
        }
    }
}

/// An engine with many groups reads their logs back a few at a time: each
/// needs several times the memory it takes later. The first groups run long
/// before the last log is read, a damaged log holds none up, and a group
/// dropped before its turn needs none.
#[test]
fn many_logs_are_read_back_a_few_at_a_time() {
    const GROUPS: u64 = 4 * crate::LOGS_READ_MAX as u64;
    let mut w = World::with_config(1, |c| c);
    let h = connect_helper(&mut w, 0);
    for g in 1..=GROUPS {
        assert_eq!(step(&mut w, h, &Admin::CreateGroup { group: GroupId(g), voters: ids(&[0, 1, 2]), learners: vec![] }), Ok(()));
    }
    let log = w.disks[0].files.iter_mut().find(|(p, _)| p.starts_with("log/3/")).expect("a log").1;
    log[12] ^= 0x10;
    w.restart(0, config(1));
    let running = |w: &World, g: u64| w.nodes[0].groups.get(&GroupId(g)).is_some_and(|g| g.is_running());
    let count = |w: &World| (1..=GROUPS).filter(|g| running(w, *g)).count();
    let marked = |w: &World| w.disks[0].files.contains_key(&format!("log/{GROUPS}.dropped"));
    let (mut most, mut early, mut dropped) = (0, false, false);
    read_slowly(&mut w, |w, reads| {
        most = most.max(reads);
        dropped |= marked(w) && count(w) < GROUPS as usize - 1;
        if !early && running(w, 1) && count(w) < GROUPS as usize / 2 {
            early = true;
            let h = connect_helper(w, 0);
            w.control(h, &ToEngine::Admin(Admin::DropGroup { group: GroupId(GROUPS), to: GroupId(GROUPS + 1) }));
        }
    });
    assert_eq!(most, crate::LOGS_READ_MAX, "logs read at once");
    assert!(early, "the first group waited for the others");
    assert!(dropped, "the drop waited for the logs");
    assert_eq!(count(&w), GROUPS as usize - 1, "{}", w.describe());
}
