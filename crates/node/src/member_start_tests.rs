//! A member that starts with an empty log: a voter added with `JoinGroup`,
//! or one whose first step crashed before its first write and ran again. It
//! must learn the group's members, also from a group so young that its log
//! still starts at the first entry: such a log holds the changes since the
//! group's first configuration, not that one.

use crate::cluster_tests::{activate, ask, send, World};
use crate::testkit::*;
use plinth_core::config::EngineConfig;
use plinth_core::control::{Admin, AdminError, FromEngine, Role, ToEngine};
use plinth_core::io::Listener;
use plinth_core::{DcId, Key, LogIndex, MapEpoch, NodeId, VShardId, VSHARDS};
use plinth_kvtest::{key, KvItem, KvReply};
use plinth_wire::{from_bytes, to_bytes};
use prost::Message as _;
use raft::eraftpb::{Entry, Message as RaftMessage, MessageType};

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
/// changed to `voters` (given the leader's index) with node 4 joined empty,
/// as `planner::change_members` does. World, leader, a client of it, the key.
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
/// acknowledged write; `l` stops dead. The other two are a quorum, and only
/// `ahead` can win: it must lead.
fn the_longer_log_leads(mut w: World, l: usize, behind: usize, ahead: usize, client: u64, key: Key) {
    w.cut = Some(behind);
    assert!(matches!(ask(&mut w, client, 2, send(key, 2)), KvReply::Done { .. }));
    w.frozen = Some(l);
    w.cut = None;
    let members = w.nodes[ahead].group_members(GROUP);
    let led = w.run_until(30_000, |w| role(w, ahead) == Some(Role::Leader));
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

/// The leader keeps its log until a standby (a learner in another DC) has
/// it. One added to a group whose log was never trimmed must take that log
/// from its first entry: else nothing is ever trimmed, and no voter can be
/// replaced. Started as `change-members --learners` of the admin tool does.
#[test]
fn a_standby_added_to_a_young_group_lets_it_trim() {
    const SPARE: usize = ADDED + 1;
    let far = |c: EngineConfig| if c.node == nid(ADDED as u64 + 1) { EngineConfig { node: standby(), dc: DcId(2), ..c } } else { c };
    let (mut w, helpers) = created_cluster_on(World::with_config(SPARE + 1, far));
    let (l, _) = first_write(&mut w, &helpers, key(7));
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
/// its first entry. The voter takes none of it and waits for a snapshot.
#[test]
fn a_joined_member_takes_no_log_from_its_first_entry() {
    let mut w = World::with_config(3, |c| c);
    let h = connect_helper(&mut w, CRASHED);
    assert_eq!(step(&mut w, h, &Admin::JoinGroup { group: GROUP }), Ok(()));
    let peer = w.connect_test(CRASHED, Listener::Peer);
    w.send_test(peer, &to_bytes(&PeerMsg::Hello { node: nid(1), addr: String::new() }));
    let (from, to) = (nid(1).0, nid(CRASHED as u64 + 1).0);
    let entries = vec![Entry { index: 1, term: 1, ..Entry::default() }];
    let append = RaftMessage { msg_type: MessageType::MsgAppend as i32, from, to, term: 1, commit: 1, entries, ..RaftMessage::default() };
    w.send_test(peer, &to_bytes(&PeerMsg::Raft { group: GROUP, msg: append.encode_to_vec() }));
    w.run_until(1_000, |_| false);
    assert_eq!(committed(&w, CRASHED), Some(LogIndex(0)));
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

/// A new voter waits for the group's first trim, and a trim for a snapshot.
/// The refusal starts one: not at the next `snapshot_interval_ms` (a minute),
/// and a group without a single write, which takes none by itself, would
/// refuse a new voter for good.
#[test]
fn a_young_group_takes_a_new_voter_within_seconds() {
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
        let asked = w.now;
        done(&mut w, helpers[l], &Admin::ChangeMembers { group: GROUP, voters: ids(&[0, 1, 2, ADDED]), learners: vec![] });
        let took_ms = w.now.since(asked) / 1_000_000;
        assert!(took_ms < 10_000, "written: {written}: {took_ms} ms");
        catch_up(&mut w, ADDED, l);
        assert_eq!(w.nodes[ADDED].group_members(GROUP), ids(&[0, 1, 2, ADDED]));
    }
}

/// A voter that holds nothing of the log yet cannot help to commit: the
/// change that needs it for the majority waits until it does.
#[test]
fn a_change_waits_until_a_majority_of_its_voters_holds_the_log() {
    let (mut w, helpers) = created_cluster_on(World::with_config(ADDED + 1, |c| c));
    let key = key(7);
    let (l, client) = first_write(&mut w, &helpers, key);
    let (a, b) = ((l + 1) % 3, (l + 2) % 3);
    let change = |voters: &[usize]| Admin::ChangeMembers { group: GROUP, voters: ids(voters), learners: vec![] };
    done(&mut w, helpers[l], &change(&[l, a]));
    // Node 4 is added, but its engine does not run the group yet.
    done(&mut w, helpers[l], &change(&[l, a, ADDED]));
    let without_a = step(&mut w, helpers[l], &change(&[l, ADDED]));
    assert!(without_a.as_ref().is_err_and(|e| format!("{e:?}").contains("hold nothing of the log")), "{without_a:?}");
    assert!(matches!(ask(&mut w, client, 2, send(key, 2)), KvReply::Done { .. }), "two of three go on");
    // The empty one can leave again, or be replaced.
    done(&mut w, helpers[l], &change(&[l, a, b]));
    done(&mut w, helpers[l], &change(&[l, a, ADDED]));
    let h = connect_helper(&mut w, ADDED);
    done(&mut w, h, &Admin::JoinGroup { group: GROUP });
    done(&mut w, helpers[l], &change(&[l, ADDED]));
    assert!(matches!(ask(&mut w, client, 3, send(key, 3)), KvReply::Done { .. }));
}
