//! The node's cluster tests with the key-value test engine, on the
//! `testkit` harness: three nodes, in-memory disks and network, a virtual
//! clock. Writes are puts, reads are gets: a key's version counts its
//! writes.

use crate::testkit::*;
use plinth_core::config::{EngineConfig, Tune};
use plinth_core::cmd::CursorCmd;
use plinth_core::control::{Admin, AdminError, DiskSpace, FromEngine, Role, ToEngine};
use plinth_core::engine::CoreError;
use plinth_core::io::{ConnId, Input, Listener, Machine, Token};
use plinth_core::{DcId, GroupId, Key, LogIndex, MapEpoch, Mono, MoveUnit, NodeId, VShardId, VSHARDS};
use plinth_kvtest::{key, Kv, KvItem, KvMode, KvOf, KvReply, KvRequest, Ram};
use plinth_wire::{frame_into, from_bytes, to_bytes, FrameReader};
use prost::Message as _;
use raft::eraftpb::{Message as RaftMessage, MessageType};
use std::collections::{BTreeMap, BTreeSet};

/// The cluster harness with the test engine.
pub(crate) type World = WorldOf<Ram>;
/// The same with the test engine in mode `M`.
pub(crate) type WorldOf<M> = crate::testkit::World<KvOf<M>>;
pub(crate) type Request = KvRequest;
/// The test engine's peer frames.
type PeerMsg = plinth_core::peer::PeerMsg<KvItem>;
pub(crate) type Reply = KvReply;
/// The test engine's client frames.
pub(crate) type ClientFrame = plinth_wire::ClientFrame<KvRequest, KvReply, ()>;

fn created_cluster() -> (World, Vec<u64>) {
    crate::testkit::created_cluster::<Kv>()
}

fn serving_cluster() -> (World, Vec<u64>, usize) {
    crate::testkit::serving_cluster::<Kv>()
}

fn serving_cluster_with(tune: Tune) -> (World, Vec<u64>, usize) {
    crate::testkit::serving_cluster_with::<Kv>(tune)
}

/// The client frames test connection `client` got (a `Pushed` frame of
/// `()` events does not decode; the test engine pushes none).
fn frames_of(w: &mut World, client: u64) -> Vec<ClientFrame> {
    w.take_frames(client).iter().filter_map(|f| from_bytes::<ClientFrame>(f).ok()).collect()
}

/// The groups whose subscription `frames` end.
fn ended_in(frames: &[ClientFrame]) -> Vec<(GroupId, Option<NodeId>)> {
    frames.iter().flat_map(|f| if let ClientFrame::Ended { groups } = f { groups.clone() } else { Vec::new() }).collect()
}

/// A serving cluster with one write to key 42 and a client on the leader;
/// the leader took its read lease with a read through a ReadIndex round.
/// World, helpers, leader, client, the key.
pub(crate) fn leased_cluster() -> (World, Vec<u64>, usize, u64, Key) {
    leased_cluster_of()
}

/// `leased_cluster` of the test engine in mode `M`.
pub(crate) fn leased_cluster_of<M: KvMode>() -> (WorldOf<M>, Vec<u64>, usize, u64, Key) {
    let (mut w, helpers, l) = crate::testkit::serving_cluster::<KvOf<M>>();
    let key = key(42);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    assert!(matches!(ask(&mut w, client, 1, send(key, 1)), KvReply::Done { .. }));
    assert_eq!(history_len(&ask(&mut w, client, 2, history(key))), 1);
    (w, helpers, l, client, key)
}

/// A read of `key`.
pub(crate) fn history(key: Key) -> Request {
    KvRequest::Get { key }
}

/// Send `request` as `id` and wait for its reply.
pub(crate) fn ask<M: KvMode>(w: &mut WorldOf<M>, client: u64, id: u64, request: Request) -> Reply {
    w.send_test(client, &to_bytes(&ClientFrame::Request { id, request }));
    let mut got = None;
    assert!(w.run_until(5_000, |w| {
        got = client_replies(w, client).into_iter().find(|(i, _)| *i == id).map(|(_, r)| r).or(got.take());
        got.is_some()
    }), "no reply to {}: {}", id, w.describe());
    got.unwrap_or(KvReply::Err(CoreError::NotReady))
}

/// A write to `key` (value `n`).
pub(crate) fn send(key: Key, n: u64) -> Request {
    KvRequest::Put { key, value: n, if_version: None }
}

/// The writes a read saw: the key's version.
pub(crate) fn history_len(r: &Reply) -> usize {
    match r {
        KvReply::Value { version, .. } => usize::try_from(*version).expect("small"),
        other => panic!("unexpected reply {:?}", other),
    }
}

/// The two nodes beside `l`, the lower first: of two voters equally caught
/// up a leader hands over to that one, unless it cannot lead.
fn others(l: usize) -> (usize, usize) {
    let mut rest = (0..3).filter(|i| *i != l);
    (rest.next().expect("two"), rest.next().expect("two"))
}

/// Let `ms` pass.
fn pass(w: &mut World, ms: u64) {
    w.run_until(ms, |_| false);
}

fn is_disk_refusal(r: &Reply) -> bool {
    matches!(r, KvReply::Err(CoreError::RetryLater { .. }))
}

/// Two of three voters report a full disk: the group takes no new writes,
/// still answers reads and takes a cursor's step (it lets the log be
/// trimmed), and writes again once one of the two has room.
#[test]
fn too_few_voters_with_room_refuse_new_writes_until_there_is_room() {
    let (mut w, helpers, l, client, key) = leased_cluster();
    let (a, b) = ((l + 1) % 3, (l + 2) % 3);
    let cursor = |op| KvRequest::Cursor { group: GROUP, op };
    let made = ask(&mut w, client, 10, cursor(CursorCmd::Register { name: "feed".into() }));
    assert!(!matches!(made, KvReply::Err(_)), "{made:?}");
    w.control(helpers[a], &ToEngine::DiskSpace(DiskSpace::Stop));
    pass(&mut w, 2_500);
    assert!(matches!(ask(&mut w, client, 11, send(key, 2)), KvReply::Done { .. }), "one full disk stops nothing");
    w.control(helpers[b], &ToEngine::DiskSpace(DiskSpace::Low));
    pass(&mut w, 2_500);
    assert!(matches!(ask(&mut w, client, 12, send(key, 3)), KvReply::Done { .. }), "a low disk stops nothing");
    w.control(helpers[b], &ToEngine::DiskSpace(DiskSpace::Stop));
    pass(&mut w, 2_500);
    let refused = ask(&mut w, client, 13, send(key, 4));
    assert!(is_disk_refusal(&refused), "{refused:?}");
    assert_eq!(history_len(&ask(&mut w, client, 14, history(key))), 3, "reads go on");
    let step = ask(&mut w, client, 15, cursor(CursorCmd::Advance { name: "feed".into(), index: LogIndex(1) }));
    assert!(!is_disk_refusal(&step), "{step:?}");
    let new = ask(&mut w, client, 16, cursor(CursorCmd::Register { name: "other".into() }));
    assert!(is_disk_refusal(&new), "{new:?}");
    w.control(helpers[a], &ToEngine::DiskSpace(DiskSpace::Ok));
    pass(&mut w, 2_500);
    assert!(matches!(ask(&mut w, client, 17, send(key, 5)), KvReply::Done { .. }), "there is room again");
    assert_eq!(w.leader(), Some(l), "the leader has room: it stays");
}

/// A leader whose own disk is full hands over to the voter with room, and
/// the group takes writes all along.
#[test]
fn a_leader_on_a_full_disk_hands_over_to_a_voter_with_room() {
    let (mut w, helpers, l, _, key) = leased_cluster();
    let (full, room) = others(l);
    w.control(helpers[l], &ToEngine::DiskSpace(DiskSpace::Low));
    pass(&mut w, 12_000);
    assert_eq!(w.leader(), Some(l), "a low disk moves no leader");
    w.control(helpers[full], &ToEngine::DiskSpace(DiskSpace::Stop));
    pass(&mut w, 2_500);
    w.control(helpers[l], &ToEngine::DiskSpace(DiskSpace::Stop));
    assert!(w.run_until(5_000, |w| w.serving(room)), "not handed over: {}", w.describe());
    // Two of three are full now: refused there too, until one has room.
    let client = w.connect_test(room, Listener::Client);
    pass(&mut w, 2_500);
    let refused = ask(&mut w, client, 1, send(key, 2));
    assert!(is_disk_refusal(&refused), "{refused:?}");
    w.control(helpers[l], &ToEngine::DiskSpace(DiskSpace::Ok));
    pass(&mut w, 2_500);
    assert!(matches!(ask(&mut w, client, 2, send(key, 3)), KvReply::Done { .. }));
    assert_eq!(w.leader(), Some(room));
}

/// A voter out of touch is not asked to take over: the hand-over would
/// only stop the writes until raft gives it up.
#[test]
fn a_leader_on_a_full_disk_hands_over_to_a_voter_in_touch() {
    let (mut w, helpers, l, _, _) = leased_cluster();
    let (gone, room) = others(l);
    w.cut = Some(gone);
    pass(&mut w, 5_000);
    w.control(helpers[l], &ToEngine::DiskSpace(DiskSpace::Stop));
    assert!(w.run_until(5_000, |w| w.serving(room)), "not handed over: {}", w.describe());
}

/// A leader on a full disk stays when nobody can take over: a voter that
/// is gone, or full too, is never asked (raft drops proposals meanwhile).
#[test]
fn a_leader_on_a_full_disk_stays_when_no_other_voter_can_lead() {
    let (mut w, helpers, l, client, key) = leased_cluster();
    let (full, gone) = ((l + 1) % 3, (l + 2) % 3);
    w.control(helpers[full], &ToEngine::DiskSpace(DiskSpace::Stop));
    w.cut = Some(gone);
    pass(&mut w, 5_000);
    assert!(matches!(ask(&mut w, client, 10, send(key, 2)), KvReply::Done { .. }));
    w.control(helpers[l], &ToEngine::DiskSpace(DiskSpace::Stop));
    assert!(!w.run_until(15_000, |w| w.nodes[l].groups.get(&GROUP).and_then(|g| g.raft()).is_some_and(|r| r.lead_transferee.is_some())), "asked a voter that cannot lead");
    assert_eq!(w.leader(), Some(l));
    assert!(is_disk_refusal(&ask(&mut w, client, 11, send(key, 3))));
    assert_eq!(history_len(&ask(&mut w, client, 12, history(key))), 2);
}

fn not_healed(g: GroupId) -> ToEngine {
    ToEngine::NotHealed { path: format!("warm/{}/00000000000000000004.seg", g.0), why: "in no store".into() }
}

/// A leader with a damaged file that S3 has no copy of hands over: another
/// member has its own. Told of a file of a group that is not here, or on a
/// follower, it does nothing.
#[test]
fn a_leader_whose_damaged_file_has_no_copy_hands_over() {
    let (mut w, helpers, l, _, key) = leased_cluster();
    w.control(helpers[l], &not_healed(GroupId(99)));
    w.control(helpers[others(l).0], &not_healed(GROUP));
    pass(&mut w, 5_000);
    assert_eq!(w.leader(), Some(l));
    w.control(helpers[l], &not_healed(GROUP));
    assert!(w.run_until(5_000, |w| w.leader().is_some_and(|now| now != l && w.serving(now))), "not handed over: {}", w.describe());
    let client = w.connect_test(w.leader().unwrap(), Listener::Client);
    assert!(matches!(ask(&mut w, client, 1, send(key, 2)), KvReply::Done { .. }));
}

/// A damaged snapshot no store has: its leader keeps asking for the upload
/// (it may be the only member left) and hands over. The member it was then
/// gives it up: the next leader writes a snapshot of its own.
#[test]
fn a_damaged_snapshot_is_given_up_by_a_member_that_leads_no_more() {
    let tune = Tune { snapshot_interval_ms: 500, ..Tune::default() };
    let (mut w, helpers, l) = serving_cluster_with(tune);
    let client = w.connect_test(l, Listener::Client);
    activate(&mut w, helpers[l], key(1));
    let snapshot = |w: &World| w.nodes[l].debug_uploads_waiting().into_iter().map(|(_, p)| p).find(|p| p.ends_with(".snap"));
    let mut n = 0;
    while snapshot(&w).is_none() {
        n += 1;
        assert!(n < 50, "no snapshot: {}", w.describe());
        assert!(matches!(ask(&mut w, client, n, send(key(1), n)), KvReply::Done { .. }));
        pass(&mut w, 200);
    }
    let path = snapshot(&w).expect("one");
    let damaged = ToEngine::NotHealed { path: path.clone(), why: "in no store".into() };
    w.control(helpers[l], &damaged);
    let waits = |w: &World| w.nodes[l].debug_uploads_waiting().iter().any(|(_, p)| *p == path);
    assert!(waits(&w), "its leader needs it");
    assert!(w.run_until(5_000, |w| w.leader().is_some_and(|now| now != l && w.serving(now))), "not handed over: {}", w.describe());
    w.control(helpers[l], &damaged);
    pass(&mut w, 100);
    assert!(!waits(&w), "asked for ever");
}

/// With no other voter in touch it stays, and serves what it can.
#[test]
fn a_leader_whose_damaged_file_has_no_copy_stays_when_alone() {
    let (mut w, helpers, l, client, key) = leased_cluster();
    let (full, gone) = others(l);
    w.control(helpers[full], &ToEngine::DiskSpace(DiskSpace::Stop));
    w.cut = Some(gone);
    pass(&mut w, 5_000);
    w.control(helpers[l], &not_healed(GROUP));
    assert!(!w.run_until(5_000, |w| w.nodes[l].groups.get(&GROUP).and_then(|g| g.raft()).is_some_and(|r| r.lead_transferee.is_some())), "asked a voter that cannot lead");
    assert!(matches!(ask(&mut w, client, 10, send(key, 2)), KvReply::Done { .. }));
}

/// Raft makes a member leader while the node handles a vote reply; the
/// node builds its leader (which serves and takes admin steps) only on the
/// turn's settle. Status must not show a serving leader in between: a
/// helper that acts on it would get "not leader" (seen after
/// settle-once-per-turn, when the window became visible between inputs).
#[test]
fn status_serves_only_once_the_leader_is_built() {
    let (mut w, _) = created_cluster();
    let mut early = None;
    let served = w.run_until(20_000, |w| {
        for i in 0..3 {
            let built = w.nodes[i].groups.get(&GROUP).is_some_and(|g| g.leader_built());
            if w.serving(i) && !built {
                early.get_or_insert(i);
            }
        }
        (0..3).any(|i| w.serving(i))
    });
    assert!(served, "no leader served: {}", w.describe());
    assert_eq!(early, None, "status showed a serving leader before it was built");
}

/// Several inputs that touch a group in one loop turn make one Ready, on
/// the wake that ends the turn; none of the inputs steps the group itself
/// (before settle-once-per-turn, each of them made its own Ready).
#[test]
fn inputs_of_one_turn_make_one_ready() {
    let (mut w, _, l) = serving_cluster();
    let f = (l + 1) % 3;
    assert!(w.quiesce(), "never quiet: {}", w.describe());
    let conn = w.peer_in_conn(f, l);
    let Some(conn) = conn else { panic!("no link from the leader into node {}", f + 1) };
    let term = w.nodes[f].groups.get(&GROUP).map_or(0, |g| g.status().term);
    let readies = |w: &mut World| w.nodes[f].groups.get_mut(&GROUP).map_or(0, |g| g.take_stats().readies);
    readies(&mut w);
    // Three heartbeats from the leader arrive in one turn.
    for _ in 0..3 {
        let m = RaftMessage { msg_type: MessageType::MsgHeartbeat as i32, to: f as u64 + 1, from: l as u64 + 1, term, ..Default::default() };
        let mut data = Vec::new();
        frame_into(&to_bytes(&PeerMsg::Raft { group: GROUP, msg: m.encode_to_vec() }), &mut data);
        w.queue.push_back((f, Input::Received { conn, data }));
    }
    for _ in 0..3 {
        assert!(w.step());
    }
    assert_eq!(readies(&mut w), 0, "an input stepped the group");
    assert!(w.nodes[f].dirty.contains(&GROUP));
    assert!(w.queue.is_empty());
    // The wake (a timer at "now", the earliest one) ends the turn.
    let wake = w.nodes[f].wake_seq;
    assert!(w.timers.first_key_value().is_some_and(|((at, _), (i, t))| *at == w.now && *i == f && Some(t.seq) == wake));
    assert!(w.step());
    assert_eq!(readies(&mut w), 1, "one Ready for the three heartbeats");
    assert!(w.nodes[f].dirty.is_empty());
}

/// A log completion (a Ready persisted) asks for its group to be stepped
/// again: that marks the group, not every group of the node (
/// it used to set `wake_all`, so each commit stepped all groups).
/// Periodic sync: the engine timer issues one
/// syncfs for all its logs, never a per-log fdatasync; logs with nothing
/// new cause none. (A vote still syncs its own log at once, before the
/// syncfs: plinth-log's
/// `periodic_mode_syncs_a_term_or_vote_before_reporting_it`.)
#[test]
fn periodic_sync_is_one_syncfs_per_engine_and_skips_idle_logs() {
    let w = World::with_config(3, |c| EngineConfig { sync_on_commit: false, ..c });
    let (mut w, helpers) = created_cluster_on(w);
    let voters = vec![nid(1), nid(2), nid(3)];
    for h in &helpers {
        w.control(*h, &ToEngine::Admin(Admin::CreateGroup { group: GroupId(2), voters: voters.clone(), learners: vec![] }));
    }
    assert!(w.run_until(20_000, |w| w.leader().is_some()), "no leader: {}", w.describe());
    w.run_until(3_000, |_| false);
    // Both groups wrote (bootstrap, election, conf): the timer issued
    // syncfs calls, one per step, and no per-log sync.
    let timed: Vec<_> = w.log_syncs.iter().filter(|s| s.3).collect();
    assert!(timed.iter().any(|s| s.2 == 0), "no syncfs: {:?}", w.log_syncs);
    assert!(timed.iter().all(|s| s.2 == 0), "a per-log sync on the timer: {:?}", w.log_syncs);
    let steps: BTreeSet<(usize, u64)> = timed.iter().map(|s| (s.0, s.1)).collect();
    assert_eq!(steps.len(), timed.len(), "one syncfs per step");
    // The log writes are counted as the raft log stage, the syncfs too.
    let lines = w.nodes[0].take_stats();
    let disk = lines.iter().find(|l| l.starts_with("disk: ")).expect("a disk line");
    assert!(!disk.starts_with("disk: write bytes log 0 "), "{disk}");
    assert!(lines.iter().any(|l| l.starts_with("disk since start: ")));
    let node = lines.iter().find(|l| l.starts_with("node: ")).expect("a node line");
    assert!(!node.contains("periodic syncfs 0 "), "{node}");
    // Idle: no new entries, so no syncfs.
    w.log_syncs.clear();
    w.run_until(2_000, |_| false);
    assert_eq!(w.log_syncs, vec![], "idle logs are not synced");
}

#[test]
fn a_log_completion_wakes_only_its_group() {
    let (mut w, helpers, l) = serving_cluster();
    let key = key(42);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    w.send_test(client, &to_bytes(&ClientFrame::Request { id: 1, request: send(key, 1) }));
    let mut checked = 0;
    let mut last: Option<(usize, bool)> = None;
    let mut replied = false;
    assert!(w.run_until(5_000, |w| {
        // The step before handled a log completion of node `i`.
        if let Some((i, before)) = last.take() {
            if !before {
                assert!(!w.nodes[i].wake_all, "a log completion woke every group of node {}", i + 1);
                assert!(w.nodes[i].dirty.contains(&GROUP) || w.nodes[i].wake_seq.is_some());
                checked += 1;
            }
        }
        last = w.queue.front().and_then(|(i, input)| {
            let log = matches!(input, Input::Written { token, .. } | Input::Synced { token, .. } if token.group == GROUP.0);
            log.then(|| (*i, w.nodes[*i].wake_all))
        });
        replied |= !client_replies(w, client).is_empty();
        replied
    }), "the send was not answered: {}", w.describe());
    assert!(checked > 0, "no log completion seen");
}

/// Leader balancing: a transfer to a caught-up voter moves leadership; a
/// transfer to a non-member or sent to a follower is refused.
#[test]
fn transfer_leader_moves_to_a_caught_up_voter_only() {
    let (mut w, helpers, l) = serving_cluster();
    let f = (l + 1) % 3;
    let result = |w: &mut World, h: u64| {
        let mut r = None;
        let found = w.run_until(1_000, |w| {
            for (a, x) in admin_results(w, h) {
                if matches!(a, Admin::TransferLeader { .. }) {
                    r = Some(x);
                }
            }
            r.is_some()
        });
        assert!(found, "transfer not answered");
        r
    };
    w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(9) }));
    assert!(matches!(result(&mut w, helpers[l]), Some(Err(_))));
    w.control(helpers[f], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(f as u64 + 1) }));
    assert_eq!(result(&mut w, helpers[f]), Some(Err(AdminError::Refused("not leader".into()))));
    w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(f as u64 + 1) }));
    assert_eq!(result(&mut w, helpers[l]), Some(Ok(())));
    assert!(w.run_until(10_000, |w| w.leader() == Some(f) && w.serving(f)), "leadership did not move: {}", w.describe());
    // The helper's retry reaches the new leader: already done.
    w.control(helpers[f], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(f as u64 + 1) }));
    assert_eq!(result(&mut w, helpers[f]), Some(Ok(())));
}

/// A member change that removes or demotes the leader is refused
/// (raft would leave it leading with every write dropped); removing a
/// follower still works.
#[test]
fn a_member_change_must_keep_the_leader_a_voter() {
    let (mut w, helpers, l) = serving_cluster();
    let others: Vec<NodeId> = (0..3).filter(|i| *i != l).map(|i| nid(i as u64 + 1)).collect();
    let me = nid(l as u64 + 1);
    let change = |voters: Vec<NodeId>, learners: Vec<NodeId>| Admin::ChangeMembers { group: GROUP, voters, learners };
    let answer = |w: &mut World, admin: Admin| {
        w.control(helpers[l], &ToEngine::Admin(admin));
        let mut r = None;
        assert!(w.run_until(5_000, |w| {
            r = admin_results(w, helpers[l]).into_iter().find(|(a, _)| matches!(a, Admin::ChangeMembers { .. })).map(|(_, x)| x).or(r.take());
            r.is_some()
        }), "change not answered: {}", w.describe());
        r
    };
    let refused = |r: Option<Result<(), AdminError>>| matches!(r, Some(Err(AdminError::Refused(why))) if why.contains("transfer leadership first"));
    assert!(refused(answer(&mut w, change(others.clone(), vec![]))), "removing the leader");
    assert!(refused(answer(&mut w, change(others.clone(), vec![me]))), "demoting the leader");
    assert_eq!(w.leader(), Some(l));
    // The one that stays acknowledges the new leader's first entry.
    w.run_until(1_000, |_| false);
    assert_eq!(answer(&mut w, change(vec![me, others[0]], vec![])), Some(Ok(())), "removing a follower");
    assert_eq!(w.leader(), Some(l));
}

/// What the leader `l` says to `admin`.
fn told(w: &mut World, helper: u64, admin: &Admin) -> Result<(), AdminError> {
    w.control(helper, &ToEngine::Admin(admin.clone()));
    let mut r = None;
    assert!(w.run_until(5_000, |w| {
        r = r.take().or(admin_results(w, helper).into_iter().find(|(a, _)| a == admin).map(|(_, r)| r));
        r.is_some()
    }), "{admin:?} not answered: {}", w.describe());
    r.expect("answered")
}

/// One voter is dead. The change that takes out the live one instead of it
/// would leave the group without a quorum for good: it is refused, whether
/// this leader ever heard the dead one or not, and the group goes on. So is
/// a transfer to the dead one, which would only hold up the writes.
#[test]
fn a_member_change_that_leaves_too_few_live_voters_is_refused() {
    for new_leader in [false, true] {
        let (mut w, helpers, mut l) = serving_cluster();
        let dead = (l + 1) % 3;
        let mut live = (l + 2) % 3;
        w.dead.insert(dead);
        w.run_until(5_000, |_| false);
        let id = |i: usize| nid(i as u64 + 1);
        if new_leader {
            assert_eq!(told(&mut w, helpers[l], &Admin::TransferLeader { group: GROUP, to: id(live) }), Ok(()));
            (l, live) = (live, l);
            assert!(w.run_until(5_000, |w| w.leader() == Some(l) && w.serving(l)), "{}", w.describe());
            w.run_until(2_000, |_| false);
        }
        let change = |voters: &[usize], learners: &[usize]| Admin::ChangeMembers { group: GROUP, voters: voters.iter().map(|i| id(*i)).collect(), learners: learners.iter().map(|i| id(*i)).collect() };
        let refused = |r: Result<(), AdminError>, text: &str| matches!(r, Err(AdminError::Refused(why)) if why.contains(text));
        let nobody = format!("no answer from node {}", id(dead).0);
        // At any time between two of raft's own quorum checks.
        for _ in 0..20 {
            for learners in [&[][..], &[live][..]] {
                assert!(refused(told(&mut w, helpers[l], &change(&[l, dead], learners)), &nobody), "new leader: {new_leader}");
            }
            assert!(refused(told(&mut w, helpers[l], &Admin::TransferLeader { group: GROUP, to: id(dead) }), &nobody));
            w.run_until(17, |_| false);
        }
        let key = key(70);
        activate(&mut w, helpers[l], key);
        let client = w.connect_test(l, Listener::Client);
        assert!(matches!(ask(&mut w, client, 1, send(key, 1)), KvReply::Done { .. }), "{}", w.describe());
        assert_eq!(w.leader(), Some(l));
        assert_eq!(told(&mut w, helpers[l], &change(&[l, live], &[])), Ok(()), "the dead one goes");
        assert!(matches!(ask(&mut w, client, 2, send(key, 2)), KvReply::Done { .. }), "{}", w.describe());
    }
}

/// raft forgets who answered at each of its quorum checks. A change that comes
/// right after one is taken all the same: every voter is up.
#[test]
fn a_member_change_right_after_a_quorum_check_is_taken() {
    let (mut w, helpers, l) = serving_cluster();
    let id = |i: usize| nid(i as u64 + 1);
    let (a, b) = ((l + 1) % 3, (l + 2) % 3);
    let since_check = |w: &World| w.nodes[l].groups.get(&GROUP).and_then(|g| g.raft()).map(|r| r.election_elapsed);
    for (voters, learners) in [(vec![id(l), id(a)], vec![id(b)]), (vec![id(l), id(a), id(b)], vec![])] {
        assert!(w.run_until(1_000, |w| since_check(w) > Some(0)) && w.run_until(1_000, |w| since_check(w) == Some(0)));
        assert_eq!(told(&mut w, helpers[l], &Admin::ChangeMembers { group: GROUP, voters, learners }), Ok(()));
    }
}

/// A node named twice would count as two voters: `1,1` as a change of a group
/// of three would leave it one.
#[test]
fn a_member_named_twice_is_refused() {
    let (mut w, helpers, l) = serving_cluster();
    let id = |i: usize| nid(i as u64 + 1);
    let (a, b) = ((l + 1) % 3, (l + 2) % 3);
    let twice = |r: Result<(), AdminError>| matches!(r, Err(AdminError::Refused(why)) if why.contains("named twice"));
    for (voters, learners) in [(vec![id(l), id(l)], vec![]), (vec![id(l), id(a), id(b)], vec![id(b)])] {
        assert!(twice(told(&mut w, helpers[l], &Admin::ChangeMembers { group: GROUP, voters, learners })));
    }
    let create = Admin::CreateGroup { group: GroupId(GROUP.0 + 7), voters: vec![id(l), id(a), id(a)], learners: vec![] };
    assert!(twice(told(&mut w, helpers[l], &create)));
    assert_eq!(w.nodes[l].group_members(GROUP).len(), 3);
}

/// Sim seeds 5000000, 5000128 and 20 more (members=true): a voter removed
/// for a while is added back after the log was trimmed behind it, so it
/// can only catch up from the snapshot marker. The configuration at the
/// marker does not list it and raft refuses a snapshot that does not list
/// its receiver: it never caught up. When a second change then removed
/// another voter, every commit needed it and the group stopped for good
/// (its new leader stayed loading; final reads timed out).
#[test]
fn a_voter_added_back_after_a_trim_catches_up_from_the_marker() {
    voter_added_back_after_a_trim(GROUP);
}

/// The same on raft ids that are the members' numbers (`raft_id`): the
/// marker's configuration lists them, and a restart reads them back.
#[test]
fn a_voter_added_back_after_a_trim_catches_up_from_the_marker_on_member_numbers() {
    voter_added_back_after_a_trim(DC_GROUP);
}

fn voter_added_back_after_a_trim(group: GroupId) {
    let tune = Tune { slice_ms: 200, snapshot_interval_ms: 2_000, ..Tune::default() };
    let mut w = World::with_tune(3, tune);
    w.group = group;
    let (mut w, helpers) = created_cluster_on(w);
    assert!(w.run_until(20_000, |w| w.leader().is_some()), "no leader elected: {}", w.describe());
    let l = w.leader().unwrap_or(0);
    assert!(w.run_until(10_000, |w| w.serving(l)), "leader never served: {}", w.describe());
    let (a, b) = ((l + 1) % 3, (l + 2) % 3);
    let id = |i: usize| nid(i as u64 + 1);
    let status = |w: &World, i: usize| w.nodes[i].groups.get(&group).map(|g| g.status()).expect("group on every node");
    let change = |w: &mut World, voters: Vec<NodeId>, learners: Vec<NodeId>| {
        w.control(helpers[l], &ToEngine::Admin(Admin::ChangeMembers { group, voters, learners }));
        let mut r = None;
        assert!(w.run_until(5_000, |w| {
            r = admin_results(w, helpers[l]).into_iter().find(|(adm, _)| matches!(adm, Admin::ChangeMembers { .. })).map(|(_, x)| x).or(r.take());
            r.is_some()
        }), "change not answered: {}", w.describe());
        assert_eq!(r, Some(Ok(())), "{}", w.describe());
    };
    let key = key(60);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);

    // b leaves; writes go on and the log is trimmed past everything b has.
    change(&mut w, vec![id(l), id(a)], vec![]);
    let removed_at = status(&w, l).commit;
    let mut n = 0;
    for _ in 0..5 {
        n += 1;
        assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }));
    }
    let none = BTreeMap::new();
    assert!(w.run_until(30_000, |w| {
        serve(w, l, helpers[l], true, &none, l);
        status(w, l).first_index.0 > removed_at.0 + 4
    }), "no trim past the removal: {}", w.describe());
    assert!(status(&w, b).commit.0 + 1 < status(&w, l).first_index.0, "b is behind the trim: {}", w.describe());

    // b comes back: only the marker can bring it up to date.
    change(&mut w, vec![id(l), id(a)], vec![id(b)]);
    let target = status(&w, l).commit;
    assert!(w.run_until(10_000, |w| status(w, b).commit >= target), "b never caught up: {}", w.describe());
    // The leader hears that it did.
    w.run_until(1_000, |_| false);
    change(&mut w, vec![id(l), id(a), id(b)], vec![]);

    // a leaves: every commit now needs b.
    change(&mut w, vec![id(l), id(b)], vec![]);
    n += 1;
    assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }), "{}", w.describe());

    // b restarts from its log (it started from the marker): the same
    // members, and it takes part again.
    let members = w.nodes[l].group_members(group);
    restart_member(&mut w, b);
    let target = status(&w, l).commit;
    assert!(w.run_until(10_000, |w| w.nodes[b].groups.get(&group).is_some_and(|g| g.status().commit >= target)), "b did not come back: {}", w.describe());
    assert_eq!(w.nodes[b].group_members(group), members);
    n += 1;
    assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }), "{}", w.describe());
}

/// A member far behind gets a snapshot, its disk stalls, and the leader
/// stops. Until the snapshot is on disk raft counts the old log as the one
/// applied, and an election would read entries that are gone: raft panics,
/// and with it every group of the process.
#[test]
fn an_election_waits_for_a_snapshot_on_its_way_to_disk() {
    let (mut w, l, _) = snapshot_on_its_way_to_disk(true);
    // The snapshot lands: two of three members are up, one of them leads.
    w.land_held_syncs();
    assert!(w.run_until(20_000, |w| other_leader(w, l)), "no new leader: {}", w.describe());
}

/// The same with periodic sync, and the member was made a learner meanwhile:
/// its snapshot says so. A voter that lost its tail in a power loss asks it
/// for a vote with a shorter log. It would campaign to hand its entries on
/// (`removed_and_ahead`), but not before the snapshot is on disk.
#[test]
fn a_learner_hands_nothing_on_before_its_snapshot_is_on_disk() {
    let (mut w, l, learner) = snapshot_on_its_way_to_disk(false);
    let id = |i: usize| nid(i as u64 + 1);
    let voter = 3 - l - learner;
    let raft = |w: &World| w.nodes[learner].groups.get(&GROUP).and_then(|g| g.debug_raft()).expect("raft runs");
    let before = raft(&w);
    let conn = w.connect_test(learner, Listener::Peer);
    w.send_test(conn, &to_bytes(&PeerMsg::Hello { node: id(voter), addr: String::new() }));
    let (term, index) = (before.term + 1, before.last_index - 1);
    let ask_vote = RaftMessage { msg_type: MessageType::MsgRequestPreVote as i32, from: id(voter).0, to: id(learner).0, term, log_term: 1, index, ..RaftMessage::default() };
    w.send_test(conn, &to_bytes(&PeerMsg::Raft { group: GROUP, msg: ask_vote.encode_to_vec() }));
    w.run_until(1_000, |_| false);
    assert_eq!(raft(&w), before, "it answered nothing and did not campaign");

    // The snapshot lands and the leader goes on: the learner follows it.
    w.land_held_syncs();
    w.thaw();
    let committed = |w: &World, i: usize| w.nodes[i].group_status(GROUP).expect("a member").commit.0;
    assert!(w.run_until(20_000, |w| (0..3).any(|i| w.serving(i) && raft(w).commit >= committed(w, i))), "the learner stays behind: {}", w.describe());
}

/// A member cut off until the log was trimmed past all it has gets a
/// snapshot, which its stalled disk holds up (`World::land_held_syncs`), and
/// the leader stops. Without `sync_on_commit` it was made a learner while it
/// was cut off. The world, the leader and that member.
fn snapshot_on_its_way_to_disk(sync_on_commit: bool) -> (World, usize, usize) {
    let tune = Tune { slice_ms: 200, snapshot_interval_ms: 2_000, ..Tune::default() };
    let (mut w, helpers) = created_cluster_on(World::with_config(3, |c| EngineConfig { sync_on_commit, tune: tune.clone(), ..c }));
    assert!(w.run_until(20_000, |w| w.leader().is_some_and(|l| w.serving(l))), "no leader: {}", w.describe());
    let l = w.leader().expect("leader");
    let (behind, third) = ((l + 1) % 3, (l + 2) % 3);
    let id = |i: usize| nid(i as u64 + 1);
    let status = |w: &World, i: usize| w.nodes[i].group_status(GROUP).expect("group on every node");
    let key = key(60);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    let mut write = 0;
    let none = BTreeMap::new();

    w.cut = Some(behind);
    let mut has = status(&w, behind).commit;
    if !sync_on_commit {
        w.control(helpers[l], &ToEngine::Admin(Admin::ChangeMembers { group: GROUP, voters: vec![id(l), id(third)], learners: vec![id(behind)] }));
        assert!(w.run_until(5_000, |w| admin_results(w, helpers[l]).iter().any(|(_, r)| r.is_ok())), "not made a learner: {}", w.describe());
        has = status(&w, l).commit;
    }
    let trimmed = w.run_until(60_000, |w| {
        write += 1;
        assert!(matches!(ask(w, client, write, send(key, write)), KvReply::Done { .. }));
        serve(w, l, helpers[l], true, &none, l);
        status(w, l).first_index.0 > has.0 + 1
    });
    assert!(trimmed, "no trim: {}", w.describe());

    w.hold_syncs = Some((behind, ""));
    w.cut = None;
    assert!(w.run_until(20_000, |w| status(w, behind).first_index.0 > has.0 + 1), "no snapshot: {}", w.describe());
    w.frozen = Some(l);
    w.run_until(5_000, |_| false);
    (w, l, behind)
}

/// Periodic sync, one power loss. A follower holds the change that adds a
/// voter back but was cut off before it heard that it committed, so it still
/// counts by the configuration before. The leader commits a write with the
/// added voter and loses it to the power loss: the added voter alone holds
/// it, and the other two, every voter the follower knows, must not lead
/// without asking it.
#[test]
fn a_voter_just_added_is_asked_when_the_leader_lost_its_tail() {
    let periodic = |c| EngineConfig { sync_on_commit: false, ..c };
    let tune = Tune { slice_ms: 200, snapshot_interval_ms: 2_000, ..Tune::default() };
    let with = |c| EngineConfig { tune: tune.clone(), ..periodic(c) };
    let (mut w, helpers) = created_cluster_on(World::with_config(3, with));
    assert!(w.run_until(20_000, |w| w.leader().is_some_and(|l| w.serving(l))), "no leader: {}", w.describe());
    let l = w.leader().expect("leader");
    let (added, behind) = ((l + 1) % 3, (l + 2) % 3);
    let id = |i: usize| nid(i as u64 + 1);
    let status = |w: &World, i: usize| w.nodes[i].group_status(GROUP).expect("group on every node");
    let key = key(61);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    let none = BTreeMap::new();
    let n = 5;
    for i in 1..=n {
        assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
    }
    assert!(w.run_until(30_000, |w| {
        serve(w, l, helpers[l], true, &none, l);
        status(w, l).first_index.0 > 1
    }), "no trim: {}", w.describe());
    let change = |w: &mut World, voters: Vec<NodeId>, learners: Vec<NodeId>| w.control(helpers[l], &ToEngine::Admin(Admin::ChangeMembers { group: GROUP, voters, learners }));
    let voters = |w: &World, i: usize| w.nodes[i].groups.get(&GROUP).and_then(|g| g.raft()).map(|r| r.prs().conf().voters().ids().iter().count());
    // One voter leaves, and the log is trimmed past that change (until then
    // the guard asks the member it removed anyway).
    change(&mut w, vec![id(l), id(behind)], vec![]);
    assert!(w.run_until(5_000, |w| w.nodes[behind].group_members(GROUP).len() == 2), "not removed: {}", w.describe());
    let removed_at = status(&w, l).commit;
    assert!(w.run_until(60_000, |w| {
        serve(w, l, helpers[l], true, &none, l);
        [l, behind].iter().all(|i| status(w, *i).first_index > removed_at)
    }), "no trim past the removal: {}", w.describe());

    // It comes back as a learner, and catches up.
    change(&mut w, vec![id(l), id(behind)], vec![id(added)]);
    assert!(w.run_until(5_000, |w| [l, behind].iter().all(|i| w.nodes[*i].group_members(GROUP).len() == 3)), "no learner: {}", w.describe());
    let target = status(&w, l).commit;
    assert!(w.run_until(5_000, |w| status(w, added).commit >= target), "never caught up: {}", w.describe());
    w.run_until(1_000, |_| false);
    // The leader applied the change; what tells `behind` so is lost.
    change(&mut w, vec![id(l), id(behind), id(added)], vec![]);
    assert!(w.run_until(5_000, |w| voters(w, l) == Some(3)), "not added: {}", w.describe());
    w.queue.retain(|(i, input)| *i != behind || !matches!(input, Input::Received { .. }));
    w.cut = Some(behind);

    // The added voter has the change, a write is acknowledged, and a power
    // loss takes back what the leader wrote since the change.
    w.hold_syncfs = vec![l];
    let survives = w.disks[l].files.clone();
    let target = status(&w, l).commit;
    assert!(w.run_until(5_000, |w| status(w, added).commit >= target), "never caught up: {}", w.describe());
    assert!(matches!(ask(&mut w, client, n + 1, send(key, n + 1)), KvReply::Done { .. }));
    assert_eq!(voters(&w, behind), Some(2), "it does not know the change committed");
    w.hold_syncfs.clear();
    w.held_syncfs.clear();
    restart_member_with(&mut w, l, EngineConfig { boot_id: 2, ..with(config(l as u64 + 1)) });
    w.disks[l].files = survives;

    // The added voter is away for a moment: nobody may lead meanwhile.
    w.cut = Some(added);
    let led = w.run_until(5_000, |w| other_leader(w, added));
    assert!(!led, "a leader without the write that only node {} holds: {}", added + 1, w.describe());
    w.cut = None;
    assert!(w.run_until(20_000, |w| w.leader() == Some(added)), "the node that holds the write does not lead: {}", w.describe());
}

/// Restart node `i` as a new process with a new helper connection that
/// tells it its peers and the map, as a helper does; returns the helper.
pub(crate) fn restart_member(w: &mut World, i: usize) -> u64 {
    restart_member_with(w, i, config(i as u64 + 1))
}

pub(crate) fn restart_member_with(w: &mut World, i: usize, cfg: EngineConfig) -> u64 {
    w.restart(i, cfg);
    let h = w.connect_test(i, Listener::Control);
    for (j, addr) in w.addrs.clone().into_iter().enumerate() {
        if j != i {
            w.control(h, &ToEngine::PeerAddr { node: nid(j as u64 + 1), addr });
        }
    }
    let group = w.group;
    let entries = (0..VSHARDS as u16).map(|v| (VShardId(v), group, MapEpoch(1))).collect();
    w.control(h, &ToEngine::Map { dc: DcId(1), epoch: MapEpoch(1), entries });
    h
}

/// Node `i` (not `l`) is raft leader.
fn other_leader(w: &World, l: usize) -> bool {
    (0..w.nodes.len()).any(|i| i != l && w.nodes[i].groups.get(&GROUP).is_some_and(|g| g.status().role == Role::Leader))
}



/// A leader cut off from the others keeps answering reads from its
/// lease, a read after a write included, and stops before the others even
/// elect a new leader (which must happen before it can commit anything).
#[test]
fn a_cut_off_leader_serves_from_its_lease_only_before_a_new_leader_is_elected() {
    let (mut w, _helpers, l, client, key) = leased_cluster();
    // Read after write: the lease read sees the acknowledged send.
    assert!(matches!(ask(&mut w, client, 3, send(key, 2)), KvReply::Done { .. }));
    assert_eq!(history_len(&ask(&mut w, client, 4, history(key))), 2);
    w.cut = Some(l);
    let cut_at = w.now;
    // A read every 50 ms until one is not answered from the lease (no
    // ReadIndex round can end now).
    let mut last_ok = None;
    for id in 5..200 {
        match ask(&mut w, client, id, history(key)) {
            KvReply::Value { version, .. } => {
                assert_eq!(version, 2);
                last_ok = Some(w.now);
            }
            _ => break,
        }
        w.run_until(50, |_| false);
    }
    let Some(last_ok) = last_ok else { panic!("no read was answered from the lease after the cut") };
    assert!(last_ok.since(cut_at) <= 500_000_000, "a lease outlived 500 ms: {} ns", last_ok.since(cut_at));
    assert!(w.run_until(20_000, |w| other_leader(w, l)), "no new leader: {}", w.describe());
    assert!(w.now > last_ok, "a new leader at {:?}, a lease read at {:?}", w.now, last_ok);
}

/// With `read_lease` off a leader answers a read only after a round: one cut
/// off right after such a round answers none, not even at once (with the
/// lease it does, see above), so a clock that stood still cannot matter.
#[test]
fn a_leader_with_leases_off_answers_no_read_without_a_round() {
    let (mut w, helpers, l) = serving_cluster_with(Tune { read_lease: false, ..Tune::default() });
    let key = key(42);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    assert!(matches!(ask(&mut w, client, 1, send(key, 1)), KvReply::Done { .. }));
    assert_eq!(history_len(&ask(&mut w, client, 2, history(key))), 1, "a round answers it");
    w.cut = Some(l);
    let reply = ask(&mut w, client, 3, history(key));
    assert!(matches!(reply, KvReply::Err(_)), "answered without a round: {:?}", reply);
}

/// A leader paused past its lease (its clock went on; raft ticks did
/// not run) answers nothing from the lease when it runs again, even before
/// it hears of the new leader. A lease counted in raft ticks would still
/// hold here.
#[test]
fn a_paused_leader_serves_nothing_from_a_lapsed_lease() {
    let (mut w, _helpers, l, client, key) = leased_cluster();
    w.frozen = Some(l);
    assert!(w.run_until(20_000, |w| other_leader(w, l)), "no new leader: {}", w.describe());
    // Committed there and serving: anything the old one answered now
    // could be stale.
    assert!(w.run_until(10_000, |w| (0..3).any(|i| i != l && w.serving(i))), "new leader never served: {}", w.describe());
    // The read is the first input the old leader handles (ahead of the
    // new leader's raft messages).
    w.send_test(client, &to_bytes(&ClientFrame::Request { id: 3, request: history(key) }));
    if let Some(read) = w.queue.pop_back() {
        w.queue.push_front(read);
    }
    w.thaw();
    let mut got = None;
    assert!(w.run_until(5_000, |w| {
        got = client_replies(w, client).into_iter().find(|(i, _)| *i == 3).map(|(_, r)| r).or(got.take());
        got.is_some()
    }), "no reply: {}", w.describe());
    assert!(!matches!(got, Some(KvReply::Value { .. })), "answered from a lapsed lease: {:?}", got);
}

/// A leader that stood still hears of its successor and takes a write in
/// one turn, so it still has its leader state: the write is refused, and
/// so must not be done. raft would pass it on to the new leader, which
/// would commit what the client was told to send again.
#[test]
fn a_write_refused_by_a_leader_that_stepped_down_is_not_done() {
    let (mut w, _helpers, l, client, key) = leased_cluster();
    w.frozen = Some(l);
    assert!(w.run_until(20_000, |w| (0..3).any(|i| i != l && w.serving(i))), "no new leader served: {}", w.describe());
    let Some(new) = (0..3).find(|i| *i != l && w.serving(*i)) else { panic!("no serving leader") };
    // Behind the new leader's messages, held for the old one. The driver
    // hands in what the sockets brought before the timers that came due.
    w.send_test(client, &to_bytes(&ClientFrame::Request { id: 3, request: send(key, 99) }));
    w.run_until(50, |_| false);
    w.held.sort_by_key(|(_, input)| matches!(input, Input::Timer { .. }));
    w.thaw();
    let mut got = None;
    assert!(w.run_until(5_000, |w| {
        got = client_replies(w, client).into_iter().find(|(i, _)| *i == 3).map(|(_, r)| r).or(got.take());
        got.is_some()
    }), "no reply: {}", w.describe());
    assert!(matches!(got, Some(KvReply::Err(_))), "a deposed leader took a write: {got:?}");
    // Time for a write passed on to commit.
    w.run_until(500, |_| false);
    let reader = w.connect_test(new, Listener::Client);
    assert_eq!(history_len(&ask(&mut w, reader, 4, history(key))), 1, "refused ({got:?}), but done");
}

/// Item 30: a leader that stops dead (crashed: it sends nothing more) is
/// replaced and a write commits on the new leader well within a second
/// with the default timers (300-600 ms election, then the
/// load of this tiny state). Timers of a 1-2 s election fail this.
#[test]
fn writes_resume_on_a_new_leader_within_a_second_of_a_leader_crash() {
    let (mut w, _helpers, l, _client, key) = leased_cluster();
    w.frozen = Some(l);
    let crashed_at = w.now;
    assert!(w.run_until(5_000, |w| (0..3).any(|i| i != l && w.serving(i))), "no new leader served: {}", w.describe());
    let elected = w.now.since(crashed_at);
    let Some(n) = (0..3).find(|i| *i != l && w.serving(*i)) else { panic!("no serving leader") };
    let client = w.connect_test(n, Listener::Client);
    assert!(matches!(ask(&mut w, client, 10, send(key, 3)), KvReply::Done { .. }), "{}", w.describe());
    let took = w.now.since(crashed_at);
    assert!(elected <= 600_000_000, "serving {} ms after the crash, past the 600 ms election bound", elected / 1_000_000);
    assert!(took < 800_000_000, "a write committed {} ms after the crash", took / 1_000_000);
    // Nothing acknowledged before the crash was lost.
    assert_eq!(history_len(&ask(&mut w, client, 11, history(key))), 2);
}

/// Stands in for the helpers and S3 of a live move: answers uploads as
/// verified, keeps each uploaded export under `exp-<crc>` and serves
/// export fetches. Returns the admin answers (node, step, result) and the
/// exports uploaded (node, object).
pub(crate) fn serve_move(w: &mut World, helpers: &[u64], s3: &mut BTreeMap<String, Vec<u8>>) -> MoveFrames {
    use plinth_core::cmd::ObjectRef;
    use plinth_core::control::Uploaded;
    let mut out = MoveFrames::default();
    for (i, h) in helpers.iter().enumerate() {
        for f in w.take_frames(*h) {
            match from_bytes::<FromEngine>(&f) {
                Ok(FromEngine::AdminDone { admin, result }) => out.done.push((i, admin, result)),
                Ok(FromEngine::Upload { group, object, path, sum }) => {
                    let (len, crc) = sum.unwrap_or_default();
                    if let (Uploaded::Export { .. }, Some(bytes)) = (&object, w.disks[i].files.get(&path)) {
                        let key = format!("exp-{crc:08x}");
                        s3.insert(key.clone(), bytes.clone());
                        out.exports.push((i, ObjectRef { key, len, crc }));
                    }
                    w.control(*h, &ToEngine::Verified { group, object, dc: DcId(1) });
                }
                Ok(FromEngine::Fetch { request, group, object, key }) => {
                    // An export by its key; a warm segment (a moved key's
                    // runs in its source group's segments) from the disk
                    // that wrote it, as S3 would hold it.
                    let bytes = match (key, object) {
                        (Some(o), _) => s3.get(&o.key).cloned(),
                        (None, Uploaded::Warm { index }) => {
                            let path = format!("warm/{}/{:020}.seg", group.0, index.0);
                            w.disks.iter().find_map(|d| d.files.get(&path).cloned())
                        }
                        (None, _) => None,
                    };
                    let result = match bytes {
                        Some(b) => {
                            let path = format!("fetch/{request}");
                            w.disks[i].make_parents(&path);
                            w.disks[i].files.insert(path.clone(), b);
                            Ok(path)
                        }
                        None => Err("not in S3".to_string()),
                    };
                    w.control(*h, &ToEngine::Fetched { request, result, covers: None });
                }
                _ => {}
            }
        }
    }
    out
}

/// Send `admin` to node `at`, the test standing in for the helpers and S3
/// (`serve_move`) until it is answered. Also gives the last export
/// uploaded meanwhile (waited for if `admin` is an export step that is done).
fn move_step(w: &mut World, helpers: &[u64], s3: &mut BTreeMap<String, Vec<u8>>, at: usize, admin: Admin) -> (Result<(), AdminError>, Option<plinth_core::cmd::ObjectRef>) {
    w.control(helpers[at], &ToEngine::Admin(admin.clone()));
    let exports = matches!(admin, Admin::ExportLive { .. });
    let (mut result, mut object) = (None, None);
    assert!(w.run_until(5_000, |w| {
        let f = serve_move(w, helpers, s3);
        object = f.exports.last().map(|(_, o)| o.clone()).or(object.take());
        result = f.done.into_iter().find(|(i, a, _)| *i == at && *a == admin).map(|(_, _, r)| r).or(result.take());
        result.as_ref().is_some_and(|r| r.is_err() || object.is_some() || !exports)
    }), "{admin:?} not answered");
    (result.expect("answered"), object)
}

/// A second group on `leased_cluster`, serving: the node that leads it.
pub(crate) fn second_group(w: &mut World, helpers: &[u64], g: GroupId) -> usize {
    for h in helpers {
        w.control(*h, &ToEngine::Admin(Admin::CreateGroup { group: g, voters: vec![nid(1), nid(2), nid(3)], learners: vec![] }));
    }
    let mut leader = None;
    assert!(w.run_until(20_000, |w| {
        serve_move(w, helpers, &mut BTreeMap::new());
        leader = (0..3).find(|i| serves(w, *i, g));
        leader.is_some()
    }), "{}", w.describe());
    leader.expect("a leader")
}

/// A move gives up while its import is still fetched (a slow S3): the
/// import never comes after its `DropImport`. It would leave a copy no
/// move owns, and the vshard's next move here would be refused.
#[test]
fn an_import_still_fetched_ends_when_its_move_aborts() {
    let (mut w, helpers, l, client, key) = leased_cluster();
    let (g2, unit) = (GroupId(2), MoveUnit::VShard(key.vshard()));
    let l2 = second_group(&mut w, &helpers, g2);
    let mut s3 = BTreeMap::new();
    let (r, base) = move_step(&mut w, &helpers, &mut s3, l, Admin::ExportLive { group: GROUP, unit, epoch: 2, base: None });
    assert_eq!(r, Ok(()));
    let import = Admin::Import { group: g2, unit, object: base.expect("the base") };
    w.control(helpers[l2], &ToEngine::Admin(import.clone()));
    // Nobody answers the fetch yet.
    w.run_until(100, |_| false);
    let drop = Admin::DropImport { group: g2, unit, epoch: 2 };
    w.control(helpers[l2], &ToEngine::Admin(drop.clone()));
    w.run_until(100, |_| false);
    let mut done = Vec::new();
    w.run_until(2_000, |w| {
        done.extend(serve_move(w, &helpers, &mut s3).done);
        false
    });
    let answer = |a: &Admin| done.iter().find(|(_, x, _)| x == a).map(|(_, _, r)| r.clone());
    assert_eq!(answer(&drop), Some(Ok(())));
    let import = answer(&import);
    // The next move of the vshard to group 2.
    assert_eq!(move_step(&mut w, &helpers, &mut s3, l, Admin::Unfreeze { group: GROUP, unit, epoch: 2 }).0, Ok(()));
    assert!(matches!(ask(&mut w, client, 3, send(key, 2)), KvReply::Done { .. }));
    let (r, base) = move_step(&mut w, &helpers, &mut s3, l, Admin::ExportLive { group: GROUP, unit, epoch: 3, base: None });
    assert_eq!(r, Ok(()));
    let (r, _) = move_step(&mut w, &helpers, &mut s3, l2, Admin::Import { group: g2, unit, object: base.expect("the base") });
    assert_eq!(r, Ok(()), "the next move's import; the dropped one was answered {import:?}");
    assert!(matches!(import, Some(Err(_))), "{import:?}");
}

/// Node `i` leads group `g` and holds the copy of an export to import.
fn has_staged(w: &World, i: usize, g: GroupId) -> bool {
    w.nodes[i].leader_state(g).expect("the leader").sh.staged.is_some()
}

/// The copy that an import is made from takes as much RAM as the unit. It goes
/// with the import: one whose file is damaged, whose move aborts while the file
/// is read, or that raft did not take. The next one is imported.
#[test]
fn an_import_that_ends_leaves_no_copy_in_ram() {
    let (mut w, helpers, l, _client, key) = leased_cluster();
    let (g2, unit) = (GroupId(2), MoveUnit::VShard(key.vshard()));
    let l2 = second_group(&mut w, &helpers, g2);
    let mut s3 = BTreeMap::new();
    let (r, base) = move_step(&mut w, &helpers, &mut s3, l, Admin::ExportLive { group: GROUP, unit, epoch: 2, base: None });
    assert_eq!(r, Ok(()));
    let import = Admin::Import { group: g2, unit, object: base.expect("the base") };
    let staged_by = |w: &mut World, s3: &mut BTreeMap<String, Vec<u8>>| {
        w.control(helpers[l2], &ToEngine::Admin(import.clone()));
        w.run_until(5_000, |w| {
            serve_move(w, &helpers, s3);
            has_staged(w, l2, g2)
        })
    };

    let mut damaged = s3.clone();
    damaged.values_mut().for_each(|file| *file.last_mut().expect("bytes") ^= 1);
    assert!(staged_by(&mut w, &mut damaged));
    assert!(w.run_until(100, |w| !has_staged(w, l2, g2)), "of a damaged file");

    assert!(staged_by(&mut w, &mut s3));
    w.control(helpers[l2], &ToEngine::Admin(Admin::DropImport { group: g2, unit, epoch: 2 }));
    assert!(w.run_until(100, |w| !has_staged(w, l2, g2)), "of a move that aborts");
    assert!(!w.nodes[l2].leader_state(g2).expect("the leader").sh.vshards.contains_key(&key.vshard()));

    // The answers to the steps so far.
    assert!(w.run_until(5_000, |w| serve_move(w, &helpers, &mut s3).done.iter().any(|(_, a, _)| matches!(a, Admin::DropImport { .. }))));

    // Raft takes no entry while it hands the leadership to a member that does
    // not answer.
    let away = (0..3).find(|i| *i != l2 && *i != l).expect("a third node");
    w.cut = Some(away);
    w.control(helpers[l2], &ToEngine::Admin(Admin::TransferLeader { group: g2, to: nid(away as u64 + 1) }));
    let (r, _) = move_step(&mut w, &helpers, &mut s3, l2, import.clone());
    assert!(matches!(&r, Err(AdminError::Refused(why)) if why.contains("RetryLater")), "{r:?}");
    assert!(!has_staged(&w, l2, g2), "of an import that raft dropped");
    w.cut = None;

    // The member that was away may lead now.
    w.run_until(3_000, |_| false);
    let l2 = (0..3).find(|i| serves(&w, *i, g2)).expect("a leader");
    assert_eq!(move_step(&mut w, &helpers, &mut s3, l2, import).0, Ok(()));
    assert!(!has_staged(&w, l2, g2));
}

/// The mover repeats a refused import step until its time is over. The leader
/// refuses it before it fetches the export: nothing is staged or logged.
#[test]
fn an_import_of_a_unit_that_is_here_is_refused_unfetched() {
    let (mut w, helpers, l, _client, key) = leased_cluster();
    let unit = MoveUnit::VShard(key.vshard());
    let object = plinth_core::cmd::ObjectRef { key: "exp-other".into(), len: 10, crc: 1 };
    let last = |w: &World| w.nodes[l].groups.get(&GROUP).expect("the group").status().commit;
    // What the first writes left to do is logged.
    w.run_until(1_000, |_| false);
    let before = last(&w);
    // A fetch would fail with another answer.
    let (r, _) = move_step(&mut w, &helpers, &mut BTreeMap::new(), l, Admin::Import { group: GROUP, unit, object });
    assert_eq!(r, Err(AdminError::Refused("Invalid(\"vshard already present\")".into())));
    w.run_until(100, |_| false);
    w.run_until(1_000, |_| false);
    assert_eq!(last(&w), before);
}

/// A move aborts while its export is fetched. The copy in RAM is that of another
/// unit's import, whose entry is not committed yet: it stays, and that import is
/// done without another fetch.
#[test]
fn an_aborted_import_leaves_the_copy_of_another() {
    let (mut w, helpers, l, _client, first) = leased_cluster();
    let second = key(7);
    assert_ne!(first.vshard(), second.vshard());
    activate(&mut w, helpers[l], second);
    let g2 = GroupId(2);
    let l2 = second_group(&mut w, &helpers, g2);
    let mut s3 = BTreeMap::new();
    let [first, second] = [first, second].map(|k| {
        let unit = MoveUnit::VShard(k.vshard());
        let (r, base) = move_step(&mut w, &helpers, &mut s3, l, Admin::ExportLive { group: GROUP, unit, epoch: 2, base: None });
        assert_eq!(r, Ok(()));
        w.control(helpers[l], &ToEngine::Admin(Admin::Unfreeze { group: GROUP, unit, epoch: 2 }));
        (unit, base.expect("the base"))
    });
    let import = |(unit, object): &(MoveUnit, plinth_core::cmd::ObjectRef)| Admin::Import { group: g2, unit: *unit, object: object.clone() };
    w.control(helpers[l2], &ToEngine::Admin(import(&first)));
    assert!(w.run_until(1_000, |w| {
        serve_move(w, &helpers, &mut s3);
        has_staged(w, l2, g2)
    }));
    // Its entry commits only once the others answer again.
    w.cut = Some(l2);
    w.run_until(20, |_| false);
    w.control(helpers[l2], &ToEngine::Admin(import(&second)));
    w.control(helpers[l2], &ToEngine::Admin(Admin::DropImport { group: g2, unit: second.0, epoch: 2 }));
    w.run_until(20, |_| false);
    assert!(has_staged(&w, l2, g2));
    w.cut = None;
    let mut done = Vec::new();
    assert!(w.run_until(5_000, |w| {
        // Nothing to fetch any more.
        done.extend(serve_move(w, &helpers, &mut BTreeMap::new()).done);
        done.iter().any(|(_, a, _)| *a == import(&first))
    }), "{}", w.describe());
    let answer = |a: Admin| done.iter().find(|(_, x, _)| *x == a).map(|(_, _, r)| r.clone());
    assert_eq!(answer(import(&first)), Some(Ok(())));
    assert!(matches!(answer(import(&second)), Some(Err(_))), "{done:?}");
    assert!(!has_staged(&w, l2, g2));
}

/// The mover repeats an import step whose answer was lost: the leader says
/// that it is done, without fetching the export again (S3 has it no more).
#[test]
fn a_repeated_import_step_is_answered_without_a_fetch() {
    let (mut w, helpers, l, _client, key) = leased_cluster();
    let (g2, unit) = (GroupId(2), MoveUnit::VShard(key.vshard()));
    let l2 = second_group(&mut w, &helpers, g2);
    let mut s3 = BTreeMap::new();
    let live = |base| Admin::ExportLive { group: GROUP, unit, epoch: 2, base };
    let (r, base) = move_step(&mut w, &helpers, &mut s3, l, live(None));
    assert_eq!(r, Ok(()));
    let import = Admin::Import { group: g2, unit, object: base.clone().expect("the base") };
    assert_eq!(move_step(&mut w, &helpers, &mut s3, l2, import.clone()).0, Ok(()));
    assert_eq!(move_step(&mut w, &helpers, &mut BTreeMap::new(), l2, import).0, Ok(()), "the base again");
    assert_eq!(move_step(&mut w, &helpers, &mut s3, l, Admin::Freeze { group: GROUP, unit, epoch: 2 }).0, Ok(()));
    let (r, delta) = move_step(&mut w, &helpers, &mut s3, l, live(base));
    assert_eq!(r, Ok(()));
    let import = Admin::ImportDelta { group: g2, unit, object: delta.expect("the delta"), epoch: 2 };
    assert_eq!(move_step(&mut w, &helpers, &mut s3, l2, import.clone()).0, Ok(()));
    assert_eq!(move_step(&mut w, &helpers, &mut BTreeMap::new(), l2, import).0, Ok(()), "the delta again");
    assert_eq!(move_step(&mut w, &helpers, &mut s3, l2, Admin::Activate { group: g2, unit, epoch: 2 }).0, Ok(()));
}

/// With periodic sync a step that is applied may still be lost with the sync
/// window of a quorum. Its repeat, answered from what is applied, says no more
/// than its first answer would: nothing before a quorum has it on disk. Nor does
/// a group say so of a vshard it was just given (`Admin::Kept`).
#[test]
fn a_step_answered_from_what_is_applied_waits_for_a_quorum_too() {
    let w = World::with_config(3, |c| EngineConfig { sync_on_commit: false, ..c });
    let (mut w, helpers) = created_cluster_on::<Kv>(w);
    assert!(w.run_until(20_000, |w| w.leader().is_some_and(|l| w.serving(l))), "{}", w.describe());
    let l = w.leader().expect("a leader");
    let (g2, unit) = (GroupId(2), MoveUnit::VShard(key(42).vshard()));
    activate(&mut w, helpers[l], key(42));
    let l2 = second_group(&mut w, &helpers, g2);
    let mut s3 = BTreeMap::new();
    // `step` is applied and on no disk when `asked` comes: how many of the two
    // are answered as done before a quorum has it, and after that.
    let answered = |w: &mut World, s3: &mut BTreeMap<String, Vec<u8>>, step: &Admin, applied: &dyn Fn(&plinth_state::State<Kv>) -> bool, asked: &Admin| {
        w.hold_syncfs = vec![0, 1, 2];
        let mut done = |w: &mut World| {
            let answers = serve_move(w, &helpers, s3).done.into_iter();
            answers.filter(|(i, a, r)| *i == l2 && (a == step || a == asked) && r.is_ok()).count()
        };
        w.control(helpers[l2], &ToEngine::Admin(step.clone()));
        let mut early = 0;
        assert!(w.run_until(5_000, |w| {
            early += done(w);
            w.nodes[l2].leader_state(g2).is_some_and(applied)
        }), "{step:?} never applied");
        w.control(helpers[l2], &ToEngine::Admin(asked.clone()));
        w.run_until(1_000, |w| {
            early += done(w);
            false
        });
        w.land_held_syncfs();
        let mut late = 0;
        w.run_until(1_000, |w| {
            late += done(w);
            false
        });
        (early, late)
    };
    let live = |base| Admin::ExportLive { group: GROUP, unit, epoch: 2, base };
    let base = move_step(&mut w, &helpers, &mut s3, l, live(None)).1.expect("the base");
    let import = Admin::Import { group: g2, unit, object: base.clone() };
    assert_eq!(answered(&mut w, &mut s3, &import, &|s| s.imported(unit, &base, false), &import), (0, 2));
    assert_eq!(move_step(&mut w, &helpers, &mut s3, l, Admin::Freeze { group: GROUP, unit, epoch: 2 }).0, Ok(()));
    let delta = move_step(&mut w, &helpers, &mut s3, l, live(Some(base))).1.expect("the delta");
    let import = Admin::ImportDelta { group: g2, unit, object: delta.clone(), epoch: 2 };
    assert_eq!(answered(&mut w, &mut s3, &import, &|s| s.imported(unit, &delta, true), &import), (0, 2));
    let activate = Admin::Activate { group: g2, unit, epoch: 2 };
    let kept = Admin::Kept { group: g2, unit, epoch: 2 };
    assert_eq!(answered(&mut w, &mut s3, &activate, &|s| s.unit_epoch(unit) == Some(2), &kept), (0, 2));
}

#[derive(Default)]
pub(crate) struct MoveFrames {
    /// Files named as damaged (`serve_lone` only).
    pub damaged: Vec<String>,
    pub(crate) done: Vec<(usize, Admin, Result<(), AdminError>)>,
    pub(crate) exports: Vec<(usize, plinth_core::cmd::ObjectRef)>,
}

/// Node `i` leads group `g` and serves.
fn serves(w: &World, i: usize, g: GroupId) -> bool {
    w.nodes[i].groups.get(&g).is_some_and(|x| {
        let st = x.status();
        st.role == Role::Leader && !st.loading
    })
}

/// A client writing to `key` every 30 ms (virtual time),
/// at most `LOAD_MAX`.
struct Load {
    client: u64,
    key: Key,
    sent: u64,
    /// When the next is sent (`None`: stopped).
    due: Option<Mono>,
    /// Requests answered, and those answered `Done`.
    replied: u64,
    acked: Vec<u64>,
}

const LOAD_MAX: u64 = 95;

impl Load {
    /// Send the next write when due; collect replies.
    fn tick(&mut self, w: &mut World) {
        if self.due.is_some_and(|d| w.now >= d) && self.sent < LOAD_MAX {
            self.sent += 1;
            let id = 1_000 + self.sent;
            w.send_test(self.client, &to_bytes(&ClientFrame::Request { id, request: send(self.key, id) }));
            self.due = Some(w.now.plus_ms(30));
        }
        for (id, r) in client_replies(w, self.client) {
            self.replied += 1;
            if matches!(r, KvReply::Done { .. }) {
                self.acked.push(id);
            }
        }
    }
}

/// Item 38: a vshard moves to another group while a client writes to it.
/// The base is copied and imported while the source still serves; the
/// vshard is offline only from the freeze to the target's activation
/// (delta export, upload, staging, apply), well under a second here.
/// Every acknowledged write is on the target afterwards.
#[test]
fn a_live_move_under_load_pauses_under_a_second_and_loses_nothing() {
    use plinth_core::cmd::ObjectRef;
    let (mut w, helpers, l, client, key) = leased_cluster();
    let (g2, unit) = (GroupId(2), MoveUnit::VShard(key.vshard()));
    for h in &helpers {
        w.control(*h, &ToEngine::Admin(Admin::CreateGroup { group: g2, voters: vec![nid(1), nid(2), nid(3)], learners: vec![] }));
    }
    let mut s3 = BTreeMap::new();
    let mut load = Load { client, key, sent: 0, due: None, replied: 0, acked: Vec::new() };
    let mut frames = MoveFrames::default();
    let mut pump = |w: &mut World, load: &mut Load, frames: &mut MoveFrames| {
        load.tick(w);
        let f = serve_move(w, &helpers, &mut s3);
        frames.done.extend(f.done);
        frames.exports.extend(f.exports);
    };
    assert!(w.run_until(20_000, |w| {
        pump(w, &mut load, &mut frames);
        (0..3).any(|i| serves(w, i, g2))
    }), "group 2 never served: {}", w.describe());
    let l2 = (0..3).find(|i| serves(&w, *i, g2)).unwrap_or(0);
    load.due = Some(w.now);
    // Run one step on node `at` and wait for its answer.
    let mut step = |w: &mut World, load: &mut Load, frames: &mut MoveFrames, at: usize, admin: Admin| {
        frames.done.clear();
        frames.exports.clear();
        w.control(helpers[at], &ToEngine::Admin(admin.clone()));
        let mut result = None;
        assert!(w.run_until(5_000, |w| {
            pump(w, load, frames);
            result = frames.done.iter().find(|(i, a, _)| *i == at && *a == admin).map(|(_, _, r)| r.clone());
            result.is_some()
        }), "{admin:?} not answered: {}", w.describe());
        result.unwrap_or(Err(AdminError::Unknown("none".into())))
    };
    let export = |frames: &MoveFrames| -> ObjectRef { frames.exports.last().map(|(_, o)| o.clone()).expect("an export uploaded") };

    // The base, while the source serves and is written to.
    let live = Admin::ExportLive { group: GROUP, unit, epoch: 2, base: None };
    let before = load.acked.len();
    assert_eq!(step(&mut w, &mut load, &mut frames, l, live), Ok(()));
    let base = export(&frames);
    assert_eq!(step(&mut w, &mut load, &mut frames, l2, Admin::Import { group: g2, unit, object: base.clone() }), Ok(()));
    assert!(load.acked.len() > before, "the source kept serving during the copy");
    assert!(load.sent < LOAD_MAX, "the load ran out before the freeze");
    // A delta needs the frozen vshard.
    let delta_step = Admin::ExportLive { group: GROUP, unit, epoch: 2, base: Some(base.clone()) };
    assert!(step(&mut w, &mut load, &mut frames, l, delta_step.clone()).is_err());

    // The pause: freeze, delta, its import, the map swap, activation.
    let frozen_at = w.now;
    assert_eq!(step(&mut w, &mut load, &mut frames, l, Admin::Freeze { group: GROUP, unit, epoch: 2 }), Ok(()));
    // Another base's delta is refused, with words the mover gives up on.
    let wrong = Admin::ExportLive { group: GROUP, unit, epoch: 2, base: Some(ObjectRef { crc: base.crc ^ 1, ..base.clone() }) };
    let refused = step(&mut w, &mut load, &mut frames, l, wrong);
    assert!(format!("{refused:?}").contains("holds no open base"), "{refused:?}");
    assert_eq!(step(&mut w, &mut load, &mut frames, l, delta_step), Ok(()));
    let delta = export(&frames);
    let now = w.now;
    let held = w.nodes[l].groups.get_mut(&GROUP).and_then(|g| g.leader_mut()).is_some_and(|ld| ld.snapshot_held(now));
    assert!(!held, "the delta ends the snapshot hold");
    assert_eq!(step(&mut w, &mut load, &mut frames, l2, Admin::ImportDelta { group: g2, unit, object: delta, epoch: 2 }), Ok(()));
    let entries: Vec<(VShardId, GroupId, MapEpoch)> = (0..VSHARDS as u16)
        .map(|v| if VShardId(v) == key.vshard() { (VShardId(v), g2, MapEpoch(2)) } else { (VShardId(v), GROUP, MapEpoch(1)) })
        .collect();
    for h in &helpers {
        w.control(*h, &ToEngine::Map { dc: DcId(1), epoch: MapEpoch(2), entries: entries.clone() });
    }
    assert_eq!(step(&mut w, &mut load, &mut frames, l2, Admin::Activate { group: g2, unit, epoch: 2 }), Ok(()));
    let paused = w.now.since(frozen_at);
    assert!(paused < 1_000_000_000, "the vshard was offline {} ms", paused / 1_000_000);
    assert_eq!(step(&mut w, &mut load, &mut frames, l, Admin::Release { group: GROUP, unit, home: DcId(1), epoch: 2 }), Ok(()));
    // Stop the load and wait for every answer.
    load.due = None;
    assert!(w.run_until(5_000, |w| {
        load.tick(w);
        load.replied == load.sent
    }), "{} of {} writes answered", load.replied, load.sent);

    // Every acknowledged write is on the target: the one before the load,
    // and each one the load got `Sent` for.
    let c2 = w.connect_test(l2, Listener::Client);
    let want = 1 + load.acked.len();
    // The read fetches the moved keys' runs from group 1's segments: the
    // helper stand-in keeps serving while it waits.
    let request = history(key);
    w.send_test(c2, &to_bytes(&ClientFrame::Request { id: 9, request }));
    let mut reply = None;
    assert!(w.run_until(5_000, |w| {
        serve_move(w, &helpers, &mut s3);
        reply = client_replies(w, c2).into_iter().find(|(i, _)| *i == 9).map(|(_, r)| r).or(reply.take());
        reply.is_some()
    }), "no reply to the history read on group 2 (node {}): {}", l2 + 1, w.describe());
    let got = match reply {
        Some(KvReply::Value { version, .. }) => usize::try_from(version).expect("small"),
        other => panic!("{other:?}"),
    };
    assert_eq!(got, want, "acknowledged writes lost or duplicated");
}

/// the leader's status carries the bytes of
/// state a new leader would load; other members report 0.
#[test]
fn the_leaders_status_carries_its_state_bytes() {
    let (w, _helpers, l, _client, _key) = leased_cluster();
    for i in 0..3 {
        let st = w.nodes[i].groups.get(&GROUP).map(|g| g.status()).expect("a member");
        if i == l {
            assert!(st.state_bytes > 0, "leader: {st:?}");
        } else {
            assert_eq!(st.state_bytes, 0, "member {i}");
        }
    }
}

/// Item 38: a live base holds snapshot starts on its leader until the
/// move ends: the delta clears it, and so does an abort (the unfreeze).
#[test]
fn a_live_base_holds_snapshots_until_its_move_ends() {
    let (mut w, helpers, l, _client, key) = leased_cluster();
    let unit = MoveUnit::VShard(key.vshard());
    let mut s3 = BTreeMap::new();
    let mut run = |w: &mut World, admin: Admin| {
        w.control(helpers[l], &ToEngine::Admin(admin.clone()));
        let mut result = None;
        assert!(w.run_until(5_000, |w| {
            result = serve_move(w, &helpers, &mut s3).done.into_iter().find(|(i, a, _)| *i == l && *a == admin).map(|(_, _, r)| r).or(result.take());
            result.is_some()
        }), "{admin:?} not answered");
        result.unwrap_or(Err(AdminError::Unknown("none".into())))
    };
    let held = |w: &mut World| {
        let now = w.now;
        w.nodes[l].groups.get_mut(&GROUP).and_then(|g| g.leader_mut()).is_some_and(|ld| ld.snapshot_held(now))
    };
    assert!(!held(&mut w));
    assert_eq!(run(&mut w, Admin::ExportLive { group: GROUP, unit, epoch: 2, base: None }), Ok(()));
    assert!(held(&mut w), "an open base holds snapshots");
    assert_eq!(run(&mut w, Admin::Freeze { group: GROUP, unit, epoch: 2 }), Ok(()));
    assert!(held(&mut w));
    // The mover aborts: unfrozen, the hold ends.
    assert_eq!(run(&mut w, Admin::Unfreeze { group: GROUP, unit, epoch: 2 }), Ok(()));
    assert!(!held(&mut w), "an aborted move holds nothing");
    // As well when it aborts before the freeze.
    assert_eq!(run(&mut w, Admin::ExportLive { group: GROUP, unit, epoch: 3, base: None }), Ok(()));
    assert!(held(&mut w));
    assert_eq!(run(&mut w, Admin::Unfreeze { group: GROUP, unit, epoch: 3 }), Ok(()));
    assert!(!held(&mut w), "it holds nothing either");
}

/// A key's move was given up while its export was stuck in the disk, and
/// the key took a write again. The next move's export step is not answered
/// with the first move's file, which lacks that write.
#[test]
fn a_moves_export_is_not_answered_with_an_earlier_moves_file() {
    let (mut w, helpers, l, client, key) = leased_cluster();
    let unit = MoveUnit::Key(key);
    let mut s3 = BTreeMap::new();
    let ask_step = |w: &mut World, admin: &Admin| w.control(helpers[l], &ToEngine::Admin(admin.clone()));
    // Runs for `ms`, or until `admin` is answered; its answer, and the last
    // export file announced so far.
    let mut stored = None;
    let mut wait = |w: &mut World, ms: u64, admin: &Admin| {
        let mut result = None;
        w.run_until(ms, |w| {
            let f = serve_move(w, &helpers, &mut s3);
            stored = f.exports.into_iter().next_back().map(|(_, o)| o).or(stored.take());
            result = f.done.into_iter().find(|(_, a, _)| a == admin).map(|(_, _, r)| r);
            result.is_some()
        });
        (result, stored.clone())
    };
    let (freeze, unfreeze) = (|epoch| Admin::Freeze { group: GROUP, unit, epoch }, Admin::Unfreeze { group: GROUP, unit, epoch: 1 });
    let export = |epoch| Admin::Export { group: GROUP, unit, epoch };

    ask_step(&mut w, &freeze(1));
    assert_eq!(wait(&mut w, 5_000, &freeze(1)).0, Some(Ok(())));
    w.hold_syncs = Some((l, "move/"));
    ask_step(&mut w, &export(1));
    assert_eq!(wait(&mut w, 1_000, &export(1)).0, None, "its file is not durable yet");
    // Given up; a write; the next move.
    ask_step(&mut w, &unfreeze);
    assert_eq!(wait(&mut w, 5_000, &unfreeze).0, Some(Ok(())));
    assert!(matches!(ask(&mut w, client, 50, send(key, 50)), KvReply::Done { .. }));
    ask_step(&mut w, &freeze(2));
    assert_eq!(wait(&mut w, 5_000, &freeze(2)).0, Some(Ok(())));
    ask_step(&mut w, &export(2));
    let early = wait(&mut w, 1_000, &export(2)).0;
    assert!(!matches!(early, Some(Ok(()))), "answered while the first move's file is being written");
    w.land_held_syncs();
    // As the mover does: asked again until it is done. Its file follows.
    let done = (0..10).any(|_| {
        ask_step(&mut w, &export(2));
        wait(&mut w, 500, &export(2)).0 == Some(Ok(()))
    });
    assert!(done, "the next move's export never ended: {}", w.describe());
    let (_, stored) = wait(&mut w, 500, &unfreeze);
    let file = &s3[&stored.expect("its file announced").key];
    let units = plinth_state::moves::export_units::<plinth_kvtest::KvUnitOf<Ram>>(unit, file).expect("an export");
    assert_eq!(units.iter().map(|(_, u)| u.version).collect::<Vec<_>>(), [2], "the write between the moves is missing");
}

/// The disk is full for a moment as an export is written: asked again, as the
/// mover does, it is written. So are the exports of later moves.
#[test]
fn an_export_that_found_the_disk_full_is_written_when_asked_again() {
    let (mut w, helpers, l, _client, key) = leased_cluster();
    let mut s3 = BTreeMap::new();
    let mut export = |w: &mut World, admin: Admin| {
        w.disks[l].full_under = Some("move/".into());
        w.control(helpers[l], &ToEngine::Admin(admin.clone()));
        let mut result = None;
        w.run_until(5_000, |w| {
            result = serve_move(w, &helpers, &mut BTreeMap::new()).done.into_iter().find(|(_, a, _)| *a == admin).map(|(_, _, r)| r);
            result.is_some()
        });
        assert!(matches!(result, Some(Err(_))), "{admin:?} on a full disk: {result:?}");
        w.disks[l].full_under = None;
        let (result, file) = move_step(w, &helpers, &mut s3, l, admin.clone());
        assert_eq!(result, Ok(()), "{admin:?} asked again");
        file
    };
    let frozen = |w: &mut World, admin: Admin| assert_eq!(move_step(w, &helpers, &mut BTreeMap::new(), l, admin).0, Ok(()));
    let (group, unit) = (GROUP, MoveUnit::VShard(key.vshard()));
    let base = export(&mut w, Admin::ExportLive { group, unit, epoch: 2, base: None });
    frozen(&mut w, Admin::Freeze { group, unit, epoch: 2 });
    export(&mut w, Admin::ExportLive { group, unit, epoch: 2, base });
    frozen(&mut w, Admin::Unfreeze { group, unit, epoch: 2 });
    let unit = MoveUnit::Key(key);
    frozen(&mut w, Admin::Freeze { group, unit, epoch: 1 });
    export(&mut w, Admin::Export { group, unit, epoch: 1 });
}

/// The export of a move that was given up is not sent to the helper for
/// ever when its upload never ends; while the move runs, it is.
#[test]
fn a_dead_moves_export_is_not_uploaded_for_ever() {
    let (mut w, helpers, l, _client, key) = leased_cluster();
    let unit = MoveUnit::Key(key);
    let ask_step = |w: &mut World, admin: Admin| w.control(helpers[l], &ToEngine::Admin(admin));
    // The freeze and its segment are stored; then the helper answers nothing.
    let mut s3 = BTreeMap::new();
    ask_step(&mut w, Admin::Freeze { group: GROUP, unit, epoch: 1 });
    w.run_until(2_000, |w| {
        serve_move(w, &helpers, &mut s3);
        false
    });
    let waiting = |w: &World| w.nodes[l].debug_uploads_waiting().into_iter().map(|(_, path)| path).collect::<Vec<_>>();
    assert_eq!(waiting(&w), [""; 0]);
    ask_step(&mut w, Admin::Export { group: GROUP, unit, epoch: 1 });
    w.run_until(3 * crate::uploads::RETRY_MIN_MS, |_| false);
    assert!(waiting(&w).iter().any(|p| p.starts_with("move/")), "its move waits for it: {:?}", waiting(&w));
    ask_step(&mut w, Admin::Unfreeze { group: GROUP, unit, epoch: 1 });
    w.run_until(crate::uploads::RETRY_MAX_MS, |_| false);
    assert!(w.serving(l), "{}", w.describe());
    assert!(!waiting(&w).iter().any(|p| p.starts_with("move/")), "nobody waits for it: {:?}", waiting(&w));
}

/// A key's first move was given up on a new leader, which took a write and
/// froze the key for the next move. The old leader, cut off since the first
/// freeze and not aware of it, does not export the key for the next move:
/// its state lacks the write.
#[test]
fn a_leader_cut_off_does_not_export_for_a_later_move() {
    let mut led = 0;
    // The cut starts at different points of its election timeout.
    for shift in 0..10u64 {
        let (mut w, helpers, l, _client, key) = leased_cluster();
        let unit = MoveUnit::Key(key);
        let step = |w: &mut World, i: usize, admin: Admin| {
            w.control(helpers[i], &ToEngine::Admin(admin.clone()));
            let mut result = None;
            w.run_until(5_000, |w| {
                result = serve_move(w, &helpers, &mut BTreeMap::new()).done.into_iter().find(|(n, a, _)| *n == i && *a == admin).map(|(_, _, r)| r);
                result.is_some()
            });
            result.expect("an answer")
        };
        let freeze = |epoch| Admin::Freeze { group: GROUP, unit, epoch };
        assert_eq!(step(&mut w, l, freeze(1)), Ok(()));
        w.run_until(shift * 10, |_| false);
        w.cut = Some(l);
        assert!(w.run_until(20_000, |w| (0..3).any(|i| i != l && w.serving(i))), "{}", w.describe());
        let new = (0..3).find(|i| *i != l && w.serving(*i)).expect("a new leader");
        assert_eq!(step(&mut w, new, Admin::Unfreeze { group: GROUP, unit, epoch: 1 }), Ok(()));
        let c = w.connect_test(new, Listener::Client);
        assert!(matches!(ask(&mut w, c, 50, send(key, 50)), KvReply::Done { .. }));
        assert_eq!(step(&mut w, new, freeze(2)), Ok(()));
        led += u32::from(w.serving(l));
        let export = step(&mut w, l, Admin::Export { group: GROUP, unit, epoch: 2 });
        assert!(export.is_err(), "cut off {shift}0 ms after the freeze: exported without the write");
        assert_eq!(step(&mut w, new, Admin::Export { group: GROUP, unit, epoch: 2 }), Ok(()), "the leader exports it");
    }
    assert!(led > 0, "the old leader never led beside the new one");
}

/// A leader cut off keeps the members it last applied. Asked for exactly
/// those, it does not answer that they are in effect: another leader may
/// have changed them since. (After a restart a leader's own log may hold
/// such a change, not applied yet: sim seed 25005376, `--freeze-ms 3000
/// --no-read-lease`.)
#[test]
fn a_leader_cut_off_does_not_say_its_old_members_are_in_effect() {
    let mut led = 0;
    // The cut starts at different points of its election timeout.
    for shift in 0..10u64 {
        let (mut w, helpers, l) = serving_cluster();
        let change = |w: &mut World, i: usize, voters: &[usize]| {
            let admin = Admin::ChangeMembers { group: GROUP, voters: voters.iter().map(|v| nid(*v as u64 + 1)).collect(), learners: vec![] };
            w.control(helpers[i], &ToEngine::Admin(admin.clone()));
            let mut result = None;
            w.run_until(5_000, |w| {
                result = admin_results(w, helpers[i]).into_iter().find(|(a, _)| *a == admin).map(|(_, r)| r);
                result.is_some()
            });
            result
        };
        assert_eq!(change(&mut w, l, &[0, 1, 2]), Some(Ok(())), "in effect");
        w.run_until(shift * 10, |_| false);
        w.cut = Some(l);
        assert!(w.run_until(20_000, |w| (0..3).any(|i| i != l && w.serving(i))), "{}", w.describe());
        let new = (0..3).find(|i| *i != l && w.serving(*i)).expect("a new leader");
        let stays: Vec<usize> = (0..3).filter(|i| *i != l).collect();
        // As the planner does: asked again until it is done.
        assert!((0..50).any(|_| w.run_until(2, |_| false) || change(&mut w, new, &stays) == Some(Ok(()))), "the old leader is removed");
        led += u32::from(w.serving(l));
        assert_ne!(change(&mut w, l, &[0, 1, 2]), Some(Ok(())), "cut off after {shift}0 ms");
    }
    assert!(led > 0, "the old leader never led beside the new one");
}

/// A read under the lease that arrives while an entry is committed but not
/// yet applied (an ack was stepped; the settle has not applied it) takes
/// its read index from the commit index: no ReadIndex round, and the
/// answer includes that entry. A second read right behind it takes no
/// round either.
#[test]
fn a_lease_read_while_a_commit_is_not_applied_takes_no_round_and_sees_it() {
    let (mut w, _helpers, l, client, key) = leased_cluster();
    let leader = |w: &mut World| w.nodes[l].groups.get_mut(&GROUP).and_then(|g| g.leader_mut()).map(|ld| (ld.rounds_out(), ld.lease_until()));
    assert!(leader(&mut w).is_some_and(|(_, until)| until > w.now), "no lease");
    w.send_test(client, &to_bytes(&ClientFrame::Request { id: 3, request: send(key, 2) }));
    // Step until the write is committed and not applied on the leader.
    let mut found = false;
    for _ in 0..100_000 {
        if !w.step() {
            break;
        }
        let s = w.nodes[l].group_status(GROUP).expect("leader status");
        if s.commit > s.applied && s.applied.0 > 0 {
            found = true;
            break;
        }
    }
    assert!(found, "no committed-unapplied moment: {}", w.describe());
    // The reads are the next inputs the leader handles.
    w.send_test(client, &to_bytes(&ClientFrame::Request { id: 4, request: history(key) }));
    w.send_test(client, &to_bytes(&ClientFrame::Request { id: 5, request: history(key) }));
    for _ in 0..2 {
        if let Some(read) = w.queue.pop_back() {
            w.queue.push_front(read);
        }
    }
    let mut round = false;
    let mut got = BTreeMap::new();
    for _ in 0..100_000 {
        if !w.step() {
            break;
        }
        round |= leader(&mut w).is_some_and(|(r, _)| r > 0);
        for (id, r) in client_replies(&mut w, client) {
            got.insert(id, r);
        }
        if got.contains_key(&4) && got.contains_key(&5) {
            break;
        }
    }
    assert!(!round, "a lease read took a ReadIndex round");
    assert_eq!(got.get(&4).map(history_len), Some(2), "the read missed the committed write: {:?}", got);
    assert_eq!(got.get(&5).map(history_len), Some(2), "{:?}", got);
}

/// Once a leadership transfer started, the leader answers no read
/// from its lease, even one it still holds: the transferee is elected past
/// the followers' vote fence.
#[test]
fn a_leader_that_started_a_transfer_serves_no_lease_read() {
    let (mut w, helpers, l, client, key) = leased_cluster();
    // Cut off, so neither the transfer nor a ReadIndex round can end.
    w.cut = Some(l);
    let f = (l + 1) % 3;
    w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(f as u64 + 1) }));
    let mut started = None;
    assert!(w.run_until(1_000, |w| {
        started = admin_results(w, helpers[l]).into_iter().find(|(a, _)| matches!(a, Admin::TransferLeader { .. })).map(|(_, r)| r).or(started.take());
        started.is_some()
    }), "transfer not answered");
    assert_eq!(started, Some(Ok(())));
    let r = ask(&mut w, client, 3, history(key));
    assert!(!matches!(r, KvReply::Value { .. }), "answered from the lease during a transfer: {:?}", r);
}

/// The helper's `IndexMerge` answer goes through the log on the leader
/// and is answered (the state skips runs the key does not have); a
/// follower refuses it.
#[test]
fn index_merge_is_proposed_by_the_leader_only() {
    let (mut w, helpers, l) = serving_cluster();
    let f = (l + 1) % 3;
    let merge = Admin::IndexMerge {
        group: GROUP,
        merged: plinth_core::cmd::ObjectRef { key: "runs/1/00000000-0.run".into(), len: 0, crc: 0 },
        keys: vec![plinth_core::cmd::KeyMerge { key: key(42), replaces: vec![], offset: 0, len: 0, sealed: 0, freed: vec![], carried: vec![] }],
    };
    for h in [helpers[l], helpers[f]] {
        w.take_frames(h);
        w.control(h, &ToEngine::Admin(merge.clone()));
    }
    let (mut lead, mut follow) = (None, None);
    assert!(w.run_until(5_000, |w| {
        for (a, r) in admin_results(w, helpers[l]) {
            if matches!(a, Admin::IndexMerge { .. }) {
                lead = Some(r);
            }
        }
        for (a, r) in admin_results(w, helpers[f]) {
            if matches!(a, Admin::IndexMerge { .. }) {
                follow = Some(r);
            }
        }
        lead.is_some() && follow.is_some()
    }), "index merge not answered: {}", w.describe());
    assert!(matches!(follow, Some(Err(_))));
}

/// Many keys with long run lists are due at once (an imported vshard; a
/// helper that was away): each job and its answer, which repeats the runs,
/// fits a frame, and the runs left out go with the next jobs, in order. A
/// key whose block alone would fit waits: there is nothing to fold.
#[test]
fn a_reindex_job_fits_a_frame_whatever_is_due() {
    use plinth_core::cmd::{CarriedRun, KeyMerge, ObjectRef, RunFile, RunRef};
    use plinth_core::limits::CLIENT_FRAME_MAX;
    type Jobs = Vec<(Key, Vec<RunRef>)>;
    let (mut w, helpers, l) = serving_cluster();
    let block = |k: u64| RunRef { file: RunFile::Merged(ObjectRef { key: format!("runs/1/{k:020}.blk"), len: 9, crc: 1 }), offset: 0, len: 9 };
    let warm = |n: u64| RunRef { file: RunFile::Warm { group: GROUP, seg: LogIndex(0) }, offset: n * 10, len: 10 };
    let due: Jobs = (0..1_024).map(|k| (key(k), std::iter::once(block(k)).chain((0..300).map(warm)).collect())).collect();
    let cold = |w: &mut World, set: &mut dyn FnMut(&mut Jobs)| {
        let leader = w.nodes[l].groups.get_mut(&GROUP).and_then(|g| g.leader_mut()).expect("a leader");
        set(&mut leader.state_mut().eng.cold);
    };
    cold(&mut w, &mut |c| c.clone_from(&due));
    let mut sent: BTreeMap<Key, Vec<RunRef>> = BTreeMap::new();
    let mut jobs_sent = 0;
    while sent.values().map(Vec::len).sum::<usize>() < 1_024 * 301 {
        let mut job = None;
        assert!(w.run_until(5_000, |w| {
            for f in w.take_frames(helpers[l]) {
                if let Ok(FromEngine::IndexRuns { jobs, .. }) = from_bytes::<FromEngine>(&f) {
                    assert!(f.len() < CLIENT_FRAME_MAX / 2, "a frame of {} bytes", f.len());
                    job = Some(jobs);
                }
            }
            job.is_some()
        }), "no job after {jobs_sent}");
        let jobs = job.unwrap_or_default();
        jobs_sent += 1;
        // What a job folds is no longer due.
        cold(&mut w, &mut |c| {
            for (k, runs) in &jobs {
                assert!(!matches!(runs[..], [RunRef { file: RunFile::Merged(_), .. }]), "{k:?}: a block alone");
                let left = &mut c.iter_mut().find(|(x, _)| x == k).expect("due").1;
                assert!(left.starts_with(runs), "{k:?}: not the start of what is due");
                left.drain(..runs.len());
            }
            c.retain(|(_, runs)| !runs.is_empty());
        });
        let keys = jobs.iter().map(|(k, runs)| KeyMerge { key: *k, replaces: runs.clone(), offset: 0, len: 0, sealed: 0, freed: vec![], carried: vec![CarriedRun { offset: 0, record: 0 }; runs.len()] });
        let answer = ToEngine::Admin(Admin::IndexMerge { group: GROUP, merged: ObjectRef { key: "runs/1/x.blk".into(), len: 9, crc: 1 }, keys: keys.collect() });
        assert!(to_bytes(&answer).len() < CLIENT_FRAME_MAX / 2);
        w.control(helpers[l], &answer);
        for (k, runs) in jobs {
            sent.entry(k).or_default().extend(runs);
        }
    }
    assert!(jobs_sent > 1);
    assert!(sent.into_iter().eq(due), "every run once, in order");
}

/// The leader of an idle group changes while a reindex job is due: the next
/// leader's job has a later gen, so its file is not the one that the first
/// leader's helper may still write, and then removes as nobody's.
#[test]
fn the_next_leader_never_names_its_reindex_file_as_the_last_one() {
    use plinth_core::cmd::{RunFile, RunRef};
    let (mut w, helpers, l) = serving_cluster();
    let next = (l + 1) % 3;
    let run = |n: u64| RunRef { file: RunFile::Warm { group: GROUP, seg: LogIndex(0) }, offset: n * 10, len: 10 };
    let job = |w: &mut World, i: usize| {
        let leader = w.nodes[i].groups.get_mut(&GROUP).and_then(|g| g.leader_mut()).expect("a leader");
        leader.state_mut().eng.cold = vec![(key(1), vec![run(0), run(1)])];
        let applied = leader.state_mut().applied();
        let mut gen = None;
        assert!(w.run_until(5_000, |w| {
            gen = w.take_frames(helpers[i]).iter().find_map(|f| match from_bytes::<FromEngine>(f) {
                Ok(FromEngine::IndexRuns { gen, .. }) => Some(gen),
                _ => None,
            });
            gen.is_some()
        }), "no job: {}", w.describe());
        (gen, applied)
    };
    let (first, idle) = job(&mut w, l);
    w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(next as u64 + 1) }));
    assert!(w.run_until(10_000, |w| w.serving(next)), "no transfer: {}", w.describe());
    let (second, still) = job(&mut w, next);
    assert_eq!(still, idle, "nothing was written meanwhile");
    assert!(second > first, "{second:?} after {first:?}");
}

/// A key whose block cannot be built is left out of the next job, which goes
/// out at once: the other keys of the group are folded without a wait.
#[test]
fn a_key_that_cannot_be_folded_does_not_stop_the_folds_of_its_group() {
    use plinth_core::cmd::{RunFile, RunRef};
    let (mut w, helpers, l) = serving_cluster();
    let run = |n: u64| RunRef { file: RunFile::Warm { group: GROUP, seg: LogIndex(0) }, offset: n * 10, len: 10 };
    let leader = w.nodes[l].groups.get_mut(&GROUP).and_then(|g| g.leader_mut()).expect("a leader");
    leader.state_mut().eng.cold = [1, 2].map(|k| (key(k), vec![run(0), run(1)])).into();
    let job = |w: &mut World| {
        let mut keys = Vec::new();
        w.run_until(5_000, |w| {
            for f in w.take_frames(helpers[l]) {
                if let Ok(FromEngine::IndexRuns { jobs, .. }) = from_bytes::<FromEngine>(&f) {
                    keys = jobs.into_iter().map(|(k, _)| k).collect();
                }
            }
            !keys.is_empty()
        });
        keys
    };
    assert_eq!(job(&mut w), [key(1), key(2)]);
    w.control(helpers[l], &ToEngine::IndexRunsFailed { group: GROUP, keys: vec![key(1)], over: true });
    assert_eq!(job(&mut w), [key(2)]);
}

/// GC parts of the status: only a loaded leader knows its warm floor
/// (others say unknown: delete nothing). The leader sends its full dead
/// list (empty: no block file is dead yet) at once, then not until the
/// cadence comes round; others never send one.
#[test]
fn only_the_leader_reports_a_warm_floor_and_dead_list() {
    let (mut w, _, l) = serving_cluster();
    for i in 0..3 {
        let Some(g) = w.nodes[i].groups.get_mut(&GROUP) else { panic!("no group on node {}", i) };
        let st = g.take_status(Mono(1), 0, &mut 1, &mut 1);
        assert_eq!(st.warm_floor.is_some(), i == l, "node {}: {:?}", i, st.warm_floor);
        let want = (i == l).then(Vec::new);
        assert_eq!(st.dead_blocks, want, "node {}", i);
        assert_eq!(g.take_status(Mono(2), 0, &mut 1, &mut 1).dead_blocks, None, "node {}: not sent again yet", i);
    }
}

/// The list of the block files to keep: from a leader only, as soon as it
/// serves and there is room for it, then once an hour.
#[test]
fn the_leader_tells_the_block_files_to_keep_once_an_hour() {
    let (mut w, _, l) = serving_cluster();
    for i in 0..3 {
        let Some(g) = w.nodes[i].groups.get_mut(&GROUP) else { panic!("no group on node {}", i) };
        assert_eq!(g.leader_mut().is_some(), i == l, "node {i}");
    }
    let leader = w.nodes[l].groups.get_mut(&GROUP).and_then(|g| g.leader_mut()).expect("leads");
    leader.list_dead_soon();
    let start = w.now;
    let hour = 3_600_000;
    let mut told = |ms: u64, room: usize| leader.kept_blocks(start.plus_ms(ms), 0, &mut { room }).is_some();
    let asked = [(0, 0), (1, 1), (2, 1), (hour, 1), (hour + 1, 1)].map(|(ms, room)| told(ms, room));
    assert_eq!(asked, [false, true, false, false, true]);
}

/// The file of a reindex job is on no list of the files to keep until its
/// merge is applied: until then the list is one from before the job.
#[test]
fn a_list_of_the_block_files_to_keep_never_drops_the_file_of_a_running_job() {
    use plinth_core::cmd::{ObjectRef, RunFile, RunRef};
    let (mut w, helpers, l, client, written) = leased_cluster();
    let run = |n: u64| RunRef { file: RunFile::Warm { group: GROUP, seg: LogIndex(0) }, offset: n * 10, len: 10 };
    fn leader(w: &mut World, l: usize) -> &mut crate::leader::Leader<KvOf<Ram>> {
        w.nodes[l].groups.get_mut(&GROUP).and_then(|g| g.leader_mut()).expect("a leader")
    }
    let listed = |w: &mut World| {
        leader(w, l).list_dead_soon();
        let now = w.now;
        let Some(FromEngine::KeptBlocks { below, .. }) = leader(w, l).kept_blocks(now, 0, &mut 1) else { panic!("no list") };
        (below, leader(w, l).state_mut().applied())
    };
    leader(&mut w, l).state_mut().eng.cold = vec![(key(1), vec![run(0), run(1)])];
    let mut gen = None;
    assert!(w.run_until(5_000, |w| {
        gen = w.take_frames(helpers[l]).iter().find_map(|f| match from_bytes::<FromEngine>(f) {
            Ok(FromEngine::IndexRuns { gen, .. }) => Some(gen),
            _ => None,
        });
        gen.is_some()
    }), "no job: {}", w.describe());
    let gen = gen.unwrap_or_default();
    leader(&mut w, l).state_mut().eng.cold.clear();
    assert!(matches!(ask(&mut w, client, 3, send(written, 2)), KvReply::Done { .. }));
    let (below, applied) = listed(&mut w);
    assert!(below == gen && applied > gen, "{below:?} {applied:?}, job {gen:?}");
    let merged = ObjectRef { key: "runs/1/x.blk".into(), len: 9, crc: 1 };
    w.control(helpers[l], &ToEngine::Admin(Admin::IndexMerge { group: GROUP, merged, keys: vec![] }));
    assert!(w.run_until(5_000, |w| listed(w).0 > gen), "answered: {}", w.describe());
    let (below, applied) = listed(&mut w);
    assert_eq!(below, applied);
}

#[test]
fn same_seed_same_run() {
    // Determinism: two worlds with the same seeds elect the same leader at
    // the same virtual time.
    let run = || {
        let mut w = World::new(3);
        let helpers: Vec<u64> = (0..3).map(|i| w.connect_test(i, Listener::Control)).collect();
        for (i, h) in helpers.iter().enumerate() {
            for (j, addr) in w.addrs.clone().into_iter().enumerate() {
                if i != j {
                    w.control(*h, &ToEngine::PeerAddr { node: nid(j as u64 + 1), addr });
                }
            }
            let voters = vec![nid(1), nid(2), nid(3)];
            w.control(*h, &ToEngine::Admin(Admin::CreateGroup { group: GROUP, voters, learners: vec![] }));
        }
        assert!(w.run_until(20_000, |w| w.leader().is_some()));
        (w.leader(), w.now)
    };
    assert_eq!(run(), run());
}

/// Activate the vshard of `key` through the leader's helper.
pub(crate) fn activate<M: KvMode>(w: &mut WorldOf<M>, helper: u64, key: Key) {
    let unit = MoveUnit::VShard(key.vshard());
    w.control(helper, &ToEngine::Admin(Admin::Activate { group: w.group, unit, epoch: 1 }));
    let mut done = None;
    assert!(w.run_until(10_000, |w| {
        done = admin_results(w, helper).into_iter().find(|(a, _)| matches!(a, Admin::Activate { .. })).map(|(_, r)| r).or(done.take());
        done.is_some()
    }), "activate not answered: {}", w.describe());
    assert_eq!(done, Some(Ok(())));
}




/// A failed snapshot write (full disk) is retried after a backoff and the
/// engine keeps serving. The state put every key of the failed snapshot
/// into the retry (`snapshot_abort`): a leader that restores from this
/// node's snapshot chain later still has every acked write. Before the
/// abort, the keys written into the failed file were left out of the
/// next delta, and a restore from the chain lost their writes.
#[test]
fn a_failed_snapshot_write_is_retried_and_the_chain_keeps_every_message() {
    let tune = Tune { snapshot_interval_ms: 2_000, ..Tune::default() };
    let (mut w, helpers, l) = serving_cluster_with(tune);
    let key = key(42);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    assert!(matches!(ask(&mut w, client, 1, send(key, 1)), KvReply::Done { .. }));
    assert!(matches!(ask(&mut w, client, 2, send(key, 2)), KvReply::Done { .. }));
    // The disk is full for snapshots: the first one fails after its first
    // chunk (the key) was handed out.
    w.disks[l].full_under = Some("snap/".into());
    let snaps = |w: &World| w.disks[l].files.keys().filter(|p| p.starts_with("snap/1/") && p.ends_with(".snap")).count();
    let tmp = |w: &World| w.disks[l].files.keys().any(|p| p.starts_with("snap/1/") && p.ends_with(".tmp"));
    assert!(w.run_until(10_000, |w| tmp(w)), "no snapshot attempt: {}", w.describe());
    assert!(!w.run_until(3_000, |w| w.nodes[l].should_exit() || snaps(w) > 0), "the engine stopped or wrote while full");
    // Space again: the retry writes the snapshot.
    w.disks[l].full_under = None;
    assert!(w.run_until(70_000, |w| snaps(w) > 0), "no retry: {}", w.describe());
    // Leadership away and back: the leader here restores from the chain.
    let f = (l + 1) % 3;
    w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(f as u64 + 1) }));
    assert!(w.run_until(10_000, |w| w.leader() == Some(f) && w.serving(f)), "no move to {}: {}", f, w.describe());
    w.control(helpers[f], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(l as u64 + 1) }));
    assert!(w.run_until(10_000, |w| w.leader() == Some(l) && w.serving(l)), "no move back: {}", w.describe());
    let read = history(key);
    assert_eq!(history_len(&ask(&mut w, client, 3, read)), 2);
    assert!(!w.nodes[l].should_exit());
}

/// The unfinished files under `snap/` of node `i`.
fn unfinished_snapshots(w: &World, i: usize) -> Vec<&str> {
    w.disks[i].files.keys().filter(|p| p.starts_with("snap/") && p.ends_with(".tmp")).map(String::as_str).collect()
}

/// A snapshot that runs into a full disk gives back what it wrote: the next
/// one has another name, and nobody would come back to this file.
#[test]
fn a_snapshot_that_fails_on_a_full_disk_leaves_no_file() {
    let tune = Tune { snapshot_interval_ms: 2_000, ..Tune::default() };
    let (mut w, helpers, l) = serving_cluster_with(tune);
    let key = key(42);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    w.disks[l].full_under = Some("snap/".into());
    for i in 1..=3 {
        assert!(matches!(ask(&mut w, client, i, send(key, i)), KvReply::Done { .. }));
        assert!(w.run_until(10_000, |w| !unfinished_snapshots(w, l).is_empty()), "no attempt {i}: {}", w.describe());
        assert!(w.run_until(1_000, |w| unfinished_snapshots(w, l).is_empty()), "attempt {i} left {:?}", unfinished_snapshots(&w, l));
    }
    w.disks[l].full_under = None;
    let written = |w: &World| w.disks[l].files.keys().any(|p| p.starts_with("snap/1/") && p.ends_with(".snap"));
    assert!(w.run_until(70_000, |w| written(w)), "no snapshot: {}", w.describe());
    assert_eq!(unfinished_snapshots(&w, l), [""; 0]);
}

/// The leadership moves while the leader writes a snapshot: the file it
/// does not finish goes.
#[test]
fn a_leader_that_steps_down_leaves_no_unfinished_snapshot() {
    let tune = Tune { snapshot_interval_ms: 2_000, ..Tune::default() };
    let (mut w, helpers, l) = serving_cluster_with(tune);
    let key = key(42);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    w.hold_syncs = Some((l, "snap/"));
    assert!(matches!(ask(&mut w, client, 1, send(key, 1)), KvReply::Done { .. }));
    assert!(w.run_until(10_000, |w| !unfinished_snapshots(w, l).is_empty()), "no snapshot begun: {}", w.describe());
    let f = (l + 1) % 3;
    w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(f as u64 + 1) }));
    assert!(w.run_until(10_000, |w| w.leader() == Some(f) && w.serving(f)), "no move to {f}: {}", w.describe());
    w.land_held_syncs();
    w.run_until(1_000, |_| false);
    assert_eq!(unfinished_snapshots(&w, l), [""; 0]);
}

/// A member that crashed with an open segment left a partial file (no
/// trailer). A later leader here restored from a snapshot taken after
/// another leader closed that segment, so it never rewrites it: it must
/// remove the file before serving, never announce it, and still answer
/// every acked write.
#[test]
fn a_partial_segment_left_by_a_crash_is_removed_before_serving() {
    let stale = "warm/1/00000000000000000002.seg";
    let mut w = World::new(3);
    for d in w.disks.iter_mut() {
        d.make_parents(stale);
        d.files.insert(stale.to_string(), b"partial, no trailer".to_vec());
    }
    let (mut w, helpers) = created_cluster_on(w);
    assert!(w.run_until(20_000, |w| w.leader().is_some()), "no leader: {}", w.describe());
    let l = w.leader().unwrap_or(0);
    assert!(w.run_until(10_000, |w| w.serving(l)), "leader never served: {}", w.describe());
    assert!(!w.disks[l].files.contains_key(stale), "the partial file is still there");
    let announced = w.take_frames(helpers[l]).iter().any(|f| {
        matches!(from_bytes::<FromEngine>(f), Ok(FromEngine::Upload { object: plinth_core::control::Uploaded::Warm { index }, .. }) if index.0 == 2)
    });
    assert!(!announced, "a partial segment was announced");
    // Writes and reads work as usual.
    let key = key(42);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    assert!(matches!(ask(&mut w, client, 1, send(key, 1)), KvReply::Done { .. }));
    let read = history(key);
    assert_eq!(history_len(&ask(&mut w, client, 2, read)), 1);
}

/// The clock of a leader's server jumps a day, ahead or behind: its batches
/// go on with the right time, and it leads on. An engine that starts with
/// such a clock and is elected stamps the right time from its first batch.
#[test]
fn a_wrong_server_clock_reaches_no_batch() {
    const DAY: u64 = 86_400_000;
    let mut w = World::with_config(3, |c| c);
    w.wall_ahead_ms = vec![10 * DAY; 3];
    let (mut w, helpers) = created_cluster_on(w);
    assert!(w.run_until(20_000, |w| w.leader().is_some_and(|l| w.serving(l))), "no leader: {}", w.describe());
    let l = w.leader().unwrap();
    let key = key(42);
    activate(&mut w, helpers[l], key);
    let mut n = 0;
    let mut write_at = |w: &mut World, i: usize| {
        n += 1;
        let client = w.connect_test(i, Listener::Client);
        let answer = ask(w, client, n, send(key, n));
        assert!(matches!(answer, KvReply::Done { .. }), "write {n}: {answer:?}: {}", w.describe());
        let time = w.nodes[i].debug_raft().into_iter().find(|(g, _)| *g == GROUP).map(|(_, v)| v.time.0);
        let off = time.unwrap() as i64 - (w.now.0 / 1_000_000 + 10 * DAY) as i64;
        assert!(off.abs() < 1_000, "write {n}: {off} ms off");
    };
    write_at(&mut w, l);
    for ahead in [11 * DAY, 9 * DAY] {
        w.wall_ahead_ms[l] = ahead;
        write_at(&mut w, l);
        w.run_until(20_000, |_| false);
        write_at(&mut w, l);
        assert_eq!(w.leader(), Some(l), "it leads on");
        w.wall_ahead_ms[l] = 10 * DAY;
        w.run_until(2_000, |_| false);
    }
    let to = (l + 1) % 3;
    w.wall_ahead_ms[to] = 11 * DAY;
    w.restart(to, config(to as u64 + 1));
    let helper = w.connect_test(to, Listener::Control);
    for (j, addr) in w.addrs.clone().into_iter().enumerate() {
        w.control(helper, &ToEngine::PeerAddr { node: nid(j as u64 + 1), addr });
    }
    let entries = (0..VSHARDS as u16).map(|v| (VShardId(v), GROUP, MapEpoch(1))).collect();
    w.control(helper, &ToEngine::Map { dc: DcId(1), epoch: MapEpoch(1), entries });
    // Asked until it has caught up.
    assert!((0..20).any(|_| {
        w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(to as u64 + 1) }));
        w.run_until(1_000, |w| w.serving(to))
    }), "it never led: {}", w.describe());
    write_at(&mut w, to);
}

/// After an interval whose fastest client write waited past the target
/// above the base (the least wait of the gate's recent intervals: service
/// time, not queue), the gate refuses 1/16 of new client writes: the
/// 16th check is answered `RetryLater` before any work and counted as
/// `queue`; reads still run.
#[test]
fn a_standing_write_queue_refuses_a_share_of_writes_but_not_reads() {
    // A lone write on an idle leader goes at once; one decoded behind a
    // batch in flight waits the whole 400 ms batch close. The budget lets
    // a 400 ms batch through.
    let tune = Tune { batch_close_us: CLOSE_US, admission_target_ms: 1, admission_interval_ms: 10_000, admission_budget_ms: 1_000, ..Tune::default() };
    let (mut w, helpers, l) = serving_cluster_with(tune);
    let key = key(42);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    // The first write opens a 10 s interval and waits no batch close: the
    // base.
    assert!(matches!(ask(&mut w, client, 1, send(key, 1)), KvReply::Done { .. }));
    // In the next interval the only client write is decoded right behind a
    // batch in flight (an activation, not a client write) and waits 400 ms,
    // 400 ms over the base.
    w.run_until(10_500, |_| false);
    let other = (1..).map(plinth_kvtest::key).find(|k| k.vshard() != key.vshard()).expect("a key of another vshard");
    let unit = MoveUnit::VShard(other.vshard());
    w.control(helpers[l], &ToEngine::Admin(Admin::Activate { group: GROUP, unit, epoch: 1 }));
    let start = w.now;
    write_together(&mut w, client, key, &[2]);
    let waits = waits_ms(&mut w, client, start, &[2]);
    assert!(waits[0] >= CLOSE_US / 1_000, "the write behind the activation waited only {} ms", waits[0]);
    // Past that interval's end, within the next one (timers fire at least
    // every second here): the share is 1/16.
    w.run_until(10_500, |_| false);
    for n in 3..18 {
        assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }), "write {}", n);
    }
    // The hint is the interval, at most 1 s.
    assert_eq!(ask(&mut w, client, 18, send(key, 18)), KvReply::Err(CoreError::RetryLater { ms: 1_000 }));
    let read = history(key);
    assert_eq!(history_len(&ask(&mut w, client, 19, read)), 17, "the refused send never ran");
    let lines = w.nodes[l].take_stats();
    assert!(lines.iter().any(|line| line.contains("queue=1")), "{:?}", lines);
    assert!(lines[0].contains("gate share 1/16"), "{:?}", lines[0]);
}

/// `second_group`, led by node `to`.
fn second_group_led_by(w: &mut World, helpers: &[u64], g: GroupId, to: usize) {
    let at = second_group(w, helpers, g);
    w.control(helpers[at], &ToEngine::Admin(Admin::TransferLeader { group: g, to: nid(to as u64 + 1) }));
    assert!(w.run_until(5_000, |w| serves(w, to, g)), "{}", w.describe());
}

/// `leased_cluster`, whose leader also leads a second group with a key and a
/// client: (world, leader, [(client, key); 2]).
fn two_groups_led_by_one() -> (World, usize, [(u64, Key); 2]) {
    let (mut w, helpers, l, client, one) = leased_cluster();
    let two = (1..).map(key).find(|k| k.vshard() != one.vshard()).expect("a key of another vshard");
    let g2 = GroupId(2);
    second_group_led_by(&mut w, &helpers, g2, l);
    for h in &helpers {
        w.control(*h, &ToEngine::MapChanges { dc: DcId(1), epoch: MapEpoch(2), entries: vec![(two.vshard(), g2, MapEpoch(2))] });
    }
    w.group = g2;
    activate(&mut w, helpers[l], two);
    w.group = GROUP;
    let client_2 = w.connect_test(l, Listener::Client);
    assert_eq!(ask(&mut w, client_2, 1, send(two, 1)), KvReply::Done { version: 1 });
    (w, l, [(client, one), (client_2, two)])
}

/// The other voters of one group are slow to sync its log: that group's
/// writes wait and are refused, those of the other group its leader's engine
/// leads are not, though they are few.
#[test]
fn a_slow_quorum_of_one_group_refuses_no_other_groups_writes() {
    let (mut w, l, [(slow, k1), (well, k2)]) = two_groups_led_by_one();
    let (mut n, mut answers) = (1, Vec::new());
    crate::lease_tests::run_slow_disks(&mut w, |i, group| if i != l && group == GROUP.0 { 120 } else { 0 }, 10_000, |w| {
        n += 1;
        w.send_test(slow, &to_bytes(&ClientFrame::Request { id: n, request: send(k1, n) }));
        if n % 30 == 0 {
            w.send_test(well, &to_bytes(&ClientFrame::Request { id: n, request: send(k2, n) }));
        }
        answers.extend(client_replies(w, well));
    });
    let own = client_replies(&mut w, slow);
    assert!(own.iter().any(|(_, r)| matches!(r, KvReply::Done { .. })) && own.iter().any(|(_, r)| is_disk_refusal(r)), "{own:?}");
    assert!(answers.len() > 10 && answers.iter().all(|(_, r)| matches!(r, KvReply::Done { .. })), "{answers:?}");
}

/// What the engine's own disk or its busy loop holds up concerns every group
/// it leads: the gate closes.
#[test]
fn a_slow_engine_refuses_a_share_of_the_writes_of_all_its_groups() {
    for busy in [false, true] {
        let (mut w, l, [(client, k), _]) = two_groups_led_by_one();
        w.queue.push_back((l, Input::Load { busy }));
        let mut n = 1;
        // A busy loop is late to handle the answers of the others.
        crate::lease_tests::run_slow_disks(&mut w, |i, _| if (i == l) != busy { 150 } else { 0 }, 5_000, |w| {
            n += 1;
            w.send_test(client, &to_bytes(&ClientFrame::Request { id: n, request: send(k, n) }));
        });
        assert!(w.nodes[l].gate.share() > 8, "busy {busy}: {}/16", w.nodes[l].gate.share());
    }
}

/// Node `i` ends, and nobody listens at its address until `restart_member`.
fn stop(w: &mut World, i: usize) {
    w.restart(i, config(i as u64 + 1));
    w.dead.insert(i);
    w.addrs[i] = "nobody".into();
}

/// A rolling restart: a member that was down for long is back for a moment
/// when the leader goes. The others tried its address ever less often, yet
/// talk to it at once, so the group has a leader again within an election.
#[test]
fn a_member_back_for_a_moment_helps_to_elect_the_next_leader() {
    let (mut w, helpers, l, client, key) = leased_cluster();
    let (back, stays) = others(l);
    // Each of the others leads a group, so both keep trying.
    second_group_led_by(&mut w, &helpers, GroupId(2), stays);
    let addr = w.addrs[back].clone();
    stop(&mut w, back);
    assert!(matches!(ask(&mut w, client, 10, send(key, 2)), KvReply::Done { .. }));
    pass(&mut w, 27_000);
    w.dead.clear();
    w.addrs[back] = addr;
    restart_member(&mut w, back);
    pass(&mut w, 700);
    stop(&mut w, l);
    assert!(w.run_until(1_500, |w| w.serving(back) || w.serving(stays)), "no leader: {}", w.describe());
}

/// The entries in the appends that the next step of `w` brings to node `i`.
fn entries_arriving(w: &World, i: usize) -> usize {
    let Some((to, Input::Received { data, .. })) = w.queue.front() else { return 0 };
    if *to != i {
        return 0;
    }
    let mut frames = FrameReader::new(usize::MAX);
    frames.push(data);
    let mut entries = 0;
    while let Ok(Some(f)) = frames.next_frame() {
        let raft = crate::framing::raft_in_place(&f).and_then(|(_, m)| RaftMessage::decode(m).ok());
        entries += raft.filter(|m| m.get_msg_type() == MessageType::MsgAppend).map_or(0, |m| m.entries.len());
    }
    entries
}

fn commit_of(w: &World, i: usize) -> u64 {
    w.nodes[i].group_status(GROUP).map_or(0, |s| s.commit.0)
}

fn write_50(w: &mut World, client: u64, key: Key) {
    for id in 10..60 {
        assert!(matches!(ask(w, client, id, send(key, id)), KvReply::Done { .. }));
    }
}

/// Run `w` for `ms`; the entries that node `i` was sent.
fn sent_in(w: &mut World, i: usize, ms: u64) -> usize {
    let mut sent = 0;
    w.run_until(ms, |w| {
        sent += entries_arriving(w, i);
        false
    });
    sent
}

/// A member that was away for ten seconds is sent what it lacks once, and
/// not once for each heartbeat that it missed.
#[test]
fn a_member_that_was_away_is_sent_what_it_lacks_once() {
    let (mut w, _helpers, l, client, key) = leased_cluster();
    let (back, _) = others(l);
    let addr = w.addrs[back].clone();
    stop(&mut w, back);
    write_50(&mut w, client, key);
    pass(&mut w, 10_000);
    w.dead.clear();
    w.addrs[back] = addr;
    restart_member(&mut w, back);
    let sent = sent_in(&mut w, back, 10_000);
    assert_eq!(commit_of(&w, back), commit_of(&w, l), "not caught up: {}", w.describe());
    assert!((50..=55).contains(&sent), "it lacked 50 entries and was sent {sent}");
}

/// A cluster one of whose members was cut off for 50 writes, and the next
/// step brings it all of them in one append: the world, the leader, that
/// member.
fn a_member_about_to_catch_up() -> (World, usize, usize) {
    let (mut w, _helpers, l, client, key) = leased_cluster();
    let (back, _) = others(l);
    w.cut = Some(back);
    write_50(&mut w, client, key);
    w.cut = None;
    assert!(w.run_until(5_000, |w| entries_arriving(w, back) >= 50), "sent nothing: {}", w.describe());
    (w, l, back)
}

/// A member answers heartbeats while its disk still writes what it was sent:
/// that is not sent again for each answer.
#[test]
fn a_member_that_writes_what_it_lacked_is_not_sent_it_again() {
    let (mut w, l, back) = a_member_about_to_catch_up();
    w.hold_syncs = Some((back, "log/"));
    let mut sent = sent_in(&mut w, back, 250);
    assert!(!w.held_syncs.is_empty(), "its disk was to be slow");
    w.land_held_syncs();
    sent += sent_in(&mut w, back, 1_000);
    assert_eq!(commit_of(&w, back), commit_of(&w, l), "not caught up: {}", w.describe());
    assert!((50..=55).contains(&sent), "it lacked 50 entries and was sent {sent}");
}

/// What it lacks was lost on the way: it is sent again soon.
#[test]
fn a_member_whose_entries_were_lost_is_sent_them_again() {
    let (mut w, l, back) = a_member_about_to_catch_up();
    w.queue.pop_front();
    assert!(w.run_until(500, |w| commit_of(w, back) == commit_of(w, l)), "not caught up: {}", w.describe());
}

/// The close time of the group commit tests: far above anything else a
/// write waits for here (the network and disks are instant).
const CLOSE_US: u64 = 400_000;

/// A serving cluster with a 400 ms batch close and `close_bytes`, a key
/// written once (no write in flight after it) and a client on the leader.
fn idle_writer(close_bytes: usize) -> (World, u64, Key) {
    let tune = Tune { batch_close_us: CLOSE_US, batch_close_bytes: close_bytes, admission_budget_ms: 10_000, ..Tune::default() };
    let (mut w, helpers, l) = serving_cluster_with(tune);
    let key = key(42);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    assert!(matches!(ask(&mut w, client, 1, send(key, 1)), KvReply::Done { .. }));
    (w, client, key)
}

/// Writes `ids` of `key` in one input (one read of the socket), so the
/// leader decodes them in one step.
fn write_together(w: &mut World, client: u64, key: Key, ids: &[u64]) {
    let conn = node_conn(w, client);
    let i = w.links.keys().find(|(_, c)| *c == conn.0).map(|(i, _)| *i).expect("the client's node");
    let mut data = Vec::new();
    for &id in ids {
        frame_into(&to_bytes(&ClientFrame::Request { id, request: send(key, id) }), &mut data);
    }
    w.queue.push_back((i, Input::Received { conn, data }));
}

/// Runs until every one of `ids` is answered `Done`; each one's wait in
/// ms from `start`, in the order of `ids`.
fn waits_ms(w: &mut World, client: u64, start: Mono, ids: &[u64]) -> Vec<u64> {
    let mut at: BTreeMap<u64, u64> = BTreeMap::new();
    let done = w.run_until(5_000, |w| {
        for (id, r) in client_replies(w, client) {
            assert!(matches!(r, KvReply::Done { .. }), "write {}: {:?}", id, r);
            at.insert(id, w.now.since(start) / 1_000_000);
        }
        ids.iter().all(|id| at.contains_key(id))
    });
    assert!(done, "writes {:?} unanswered, answered {:?}: {}", ids, at, w.describe());
    ids.iter().map(|id| at[id]).collect()
}

/// An idle leader (no batch of its own proposed and not yet applied)
/// closes the batch a lone write opens at once: the write does not wait
/// the close time for company.
#[test]
fn an_idle_leader_proposes_a_lone_write_without_waiting_for_the_close_timer() {
    let (mut w, client, key) = idle_writer(1 << 20);
    let start = w.now;
    write_together(&mut w, client, key, &[2]);
    let waits = waits_ms(&mut w, client, start, &[2]);
    assert!(waits[0] < 100, "a lone write on an idle leader waited {} ms", waits[0]);
}

/// While the first write's batch is in flight, the writes behind it batch
/// as before: one decoded after it waits for the close timer, and one
/// that fills the open batch closes it at once by size.
#[test]
fn while_a_batch_is_in_flight_new_writes_batch_and_close_by_timer_or_size() {
    // By timer: write 2 goes at once, write 3 opens the next batch and
    // waits for its close time.
    let (mut w, client, key) = idle_writer(1 << 20);
    let start = w.now;
    write_together(&mut w, client, key, &[2, 3]);
    let waits = waits_ms(&mut w, client, start, &[2, 3]);
    assert!(waits[0] < 100, "the first write waited {} ms", waits[0]);
    assert!(waits[1] >= CLOSE_US / 1_000, "the write behind it waited only {} ms", waits[1]);
    // By size: two commands fill a batch. Write 2 goes at once, 3 opens
    // the next batch and 4 fills it.
    let (mut w, client, key) = idle_writer(2 * std::mem::size_of::<plinth_kvtest::KvCmd>());
    let start = w.now;
    write_together(&mut w, client, key, &[2, 3, 4]);
    let waits = waits_ms(&mut w, client, start, &[2, 3, 4]);
    assert!(waits.iter().all(|&ms| ms < 100), "waits {:?} ms: a full batch waited for its timer", waits);
}

/// Once the batch in flight has applied, the group is idle again: the
/// next lone write goes at once, as the first one did.
#[test]
fn after_the_batch_in_flight_applies_the_next_lone_write_goes_at_once() {
    let (mut w, client, key) = idle_writer(1 << 20);
    let start = w.now;
    write_together(&mut w, client, key, &[2, 3]);
    let waits = waits_ms(&mut w, client, start, &[2, 3]);
    assert!(waits[1] >= CLOSE_US / 1_000, "the write behind the first waited only {} ms", waits[1]);
    let start = w.now;
    write_together(&mut w, client, key, &[4]);
    let waits = waits_ms(&mut w, client, start, &[4]);
    assert!(waits[0] < 100, "a lone write after the batch applied waited {} ms", waits[0]);
}

/// The batch close counters of the client's node since the last call,
/// summed over its leaders: idle, window, full, other, idle split.
fn batch_closes(w: &mut World, client: u64) -> [u64; 5] {
    let conn = node_conn(w, client);
    let i = w.links.keys().find(|(_, c)| *c == conn.0).map(|(i, _)| *i).expect("the client's node");
    let mut sum = [0; 5];
    for line in w.nodes[i].take_stats() {
        let Some(at) = line.find("batches closed idle ") else { continue };
        let nums: Vec<u64> = line[at..].split(|c: char| !c.is_ascii_digit()).filter(|t| !t.is_empty()).take(5).map(|t| t.parse().expect("a count")).collect();
        for (s, n) in sum.iter_mut().zip(nums) {
            *s += n;
        }
    }
    sum
}

/// A batch behind one in flight closes by its window, and the counters say
/// so; it opened before the group stepped (an idle split).
#[test]
fn batch_close_counters_name_the_window_close() {
    let (mut w, client, key) = idle_writer(1 << 20);
    let _ = batch_closes(&mut w, client);
    let start = w.now;
    write_together(&mut w, client, key, &[2, 3]);
    let _ = waits_ms(&mut w, client, start, &[2, 3]);
    let [idle, window, _, _, split] = batch_closes(&mut w, client);
    assert!(idle >= 1 && window >= 1 && split >= 1, "idle {} window {} split {}", idle, window, split);
}

/// A batch that reaches its size limit is counted so, not as a window
/// close.
#[test]
fn batch_close_counters_name_the_size_close() {
    let (mut w, client, key) = idle_writer(2 * std::mem::size_of::<plinth_kvtest::KvCmd>());
    let _ = batch_closes(&mut w, client);
    let start = w.now;
    write_together(&mut w, client, key, &[2, 3, 4]);
    let _ = waits_ms(&mut w, client, start, &[2, 3, 4]);
    let [idle, window, full, other, split] = batch_closes(&mut w, client);
    assert_eq!((idle, window, full, other, split), (1, 0, 1, 0, 1));
}

/// Once the group has stepped, an idle-closed batch's append has left: a
/// batch that opens behind it then is no idle split.
#[test]
fn a_batch_opened_after_the_group_stepped_is_no_idle_split() {
    let (mut w, client, key) = idle_writer(1 << 20);
    w.run_until(100, |_| false);
    let _ = batch_closes(&mut w, client);
    let start = w.now;
    write_together(&mut w, client, key, &[2]);
    let leader = w.queue.back().expect("write 2").0;
    // Until its append waits at a follower: the group has stepped.
    while !w.queue.iter().any(|(i, _)| *i != leader) {
        assert!(w.step());
    }
    // Write 3 is the next input handled: write 2 is still in flight.
    write_together(&mut w, client, key, &[3]);
    let next = w.queue.pop_back().expect("write 3");
    w.queue.push_front(next);
    let _ = waits_ms(&mut w, client, start, &[2, 3]);
    let [idle, window, _, _, split] = batch_closes(&mut w, client);
    assert_eq!((idle, window, split), (1, 1, 0));
}

/// The window is 500 us on a quiet loop and 1 ms on a busy one.
#[test]
fn the_default_batch_windows() {
    let t = Tune::default();
    assert_eq!((t.batch_close_us, t.batch_close_busy_us), (500, 1_000));
}

/// A batch behind one in flight waits `batch_close_busy_us` only while the
/// loop is busy (`Input::Load`); before and after, `batch_close_us`.
#[test]
fn the_batch_window_follows_the_loops_load() {
    let tune = Tune { batch_close_us: 1_000, batch_close_busy_us: CLOSE_US, admission_budget_ms: 10_000, ..Tune::default() };
    let (mut w, helpers, l) = serving_cluster_with(tune);
    let key = key(42);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    assert!(matches!(ask(&mut w, client, 1, send(key, 1)), KvReply::Done { .. }));
    for (id, busy) in [(2, None), (4, Some(true)), (6, Some(false))] {
        if let Some(busy) = busy {
            w.queue.push_back((l, Input::Load { busy }));
        }
        let start = w.now;
        write_together(&mut w, client, key, &[id, id + 1]);
        let waits = waits_ms(&mut w, client, start, &[id, id + 1]);
        assert!(waits[0] < 100, "busy {busy:?}: the first write waited {} ms", waits[0]);
        assert_eq!(waits[1] >= CLOSE_US / 1_000, busy == Some(true), "busy {busy:?}: the write behind it waited {} ms", waits[1]);
    }
}

/// Item 30 bench (10 s snapshots, -17 %): uploads that lagged one interval
/// made every snapshot whole. Now a due snapshot waits while this
/// leadership's previous one is still uploading, and is a delta once that
/// one is verified; after `SNAPSHOT_VERIFY_WAIT_MS` without it, it is
/// written whole as before.
#[test]
fn a_snapshot_waits_for_its_predecessors_upload_instead_of_going_whole() {
    use plinth_core::control::Uploaded;
    let tune = Tune { slice_ms: 200, snapshot_interval_ms: 2_000, ..Tune::default() };
    let (mut w, helpers, l) = serving_cluster_with(tune);
    let key = key(60);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    let mut n = 0;
    let mut write = |w: &mut World| {
        n += 1;
        assert!(matches!(ask(w, client, n, send(key, n)), KvReply::Done { .. }));
    };
    let since_of = |w: &World, index: u64| -> u64 {
        let f = w.disks[l].files.get(&format!("snap/1/{index:020}.snap")).expect("the snapshot file");
        plinth_state::snapfile::since(&mut &f[..]).expect("a snapshot header").0
    };
    write(&mut w);
    // The first snapshot (whole): announced, not verified.
    // Snapshots announced, each once: an unverified one is sent again
    // on the engine's retry timer.
    let add_new = |announced: &mut Vec<u64>, new: Vec<u64>| {
        for i in new {
            if !announced.contains(&i) {
                announced.push(i);
            }
        }
    };
    let mut announced = Vec::new();
    assert!(w.run_until(10_000, |w| {
        add_new(&mut announced, verify_warm_only(w, helpers[l]));
        !announced.is_empty()
    }), "no snapshot: {}", w.describe());
    let first = announced[0];
    assert_eq!(since_of(&w, first), 0, "a leadership's first is whole");
    // Several intervals with writes: no second one while it uploads.
    for _ in 0..3 {
        write(&mut w);
        w.run_until(2_500, |w| {
            add_new(&mut announced, verify_warm_only(w, helpers[l]));
            false
        });
    }
    assert_eq!(announced, vec![first], "waits for the upload");
    // Verified: the next one is a delta after it.
    w.control(helpers[l], &ToEngine::Verified { group: GROUP, object: Uploaded::Snapshot { index: LogIndex(first) }, dc: DcId(1) });
    write(&mut w);
    assert!(w.run_until(10_000, |w| {
        add_new(&mut announced, verify_warm_only(w, helpers[l]));
        announced.len() > 1
    }), "no snapshot after the verify: {}", w.describe());
    let second = announced[1];
    assert_eq!(since_of(&w, second), first, "a delta");
    // Never verified: whole again once the wait is over, not before.
    write(&mut w);
    w.run_until(55_000, |w| {
        add_new(&mut announced, verify_warm_only(w, helpers[l]));
        false
    });
    assert_eq!(announced.len(), 2, "still waiting within the bound");
    assert!(w.run_until(15_000, |w| {
        add_new(&mut announced, verify_warm_only(w, helpers[l]));
        announced.len() > 2
    }), "no snapshot after the wait: {}", w.describe());
    assert_eq!(since_of(&w, announced[2]), 0, "past the wait: whole");
}

/// The stores are away for hours, so no snapshot is verified. A whole one
/// over an unverified one is written ever more rarely, not once a minute (the
/// disk filled with them), and the helper hears which files it makes useless.
/// With the stores back the next one is a delta at once.
#[test]
fn hours_without_the_stores_write_few_whole_snapshots() {
    use plinth_core::control::Uploaded;
    let tune = Tune { slice_ms: 200, snapshot_interval_ms: 10_000, ..Tune::default() };
    let (mut w, helpers, l) = serving_cluster_with(tune);
    let key = key(60);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    let mut n = 0;
    let mut write_for = |w: &mut World, minutes: u64| -> BTreeSet<u64> {
        let mut announced = BTreeSet::new();
        for _ in 0..minutes {
            n += 1;
            assert!(matches!(ask(w, client, n, send(key, n)), KvReply::Done { .. }));
            w.run_until(60_000, |w| {
                announced.extend(verify_warm_only(w, helpers[l]));
                false
            });
        }
        announced
    };
    let whole = |w: &World| w.nodes[l].groups.get(&GROUP).and_then(|g| g.leader_side()).and_then(|l| l.whole_snapshot());
    let announced = write_for(&mut w, 100);
    assert!((5..=9).contains(&announced.len()), "{} whole snapshots in 100 minutes", announced.len());
    let newest = LogIndex(*announced.last().expect("a snapshot"));
    assert_eq!(whole(&w), Some(newest));
    // The older ones are of no use, and are not sent again.
    w.run_until(120_000, |_| false);
    let again: BTreeSet<u64> = verify_warm_only(&mut w, helpers[l]).into_iter().collect();
    assert_eq!(again, BTreeSet::from([newest.0]));
    // The stores are back.
    w.control(helpers[l], &ToEngine::Verified { group: GROUP, object: Uploaded::Snapshot { index: newest }, dc: DcId(1) });
    let delta = write_for(&mut w, 1);
    assert_eq!(delta.len(), 1, "the next snapshot does not wait");
    assert_eq!(whole(&w), Some(newest), "and is a delta");
    // And the first wait is short again.
    assert_eq!(write_for(&mut w, 3).len(), 2, "the unverified delta again, and a whole one");
    assert!(whole(&w) > Some(newest));
}

/// Sim seed 760001159: a whole snapshot makes the ones before it useless, and
/// the helper removes their files. A member that stops leading before it asked
/// for their uploads again drops them all the same: they can never be stored,
/// and in an idle group nothing else would end them.
#[test]
fn uploads_a_whole_snapshot_replaced_end_after_the_leadership_too() {
    let tune = Tune { slice_ms: 200, snapshot_interval_ms: 10_000, ..Tune::default() };
    let (mut w, helpers, l) = serving_cluster_with(tune);
    let key = key(60);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    let snapshots = |w: &World| -> Vec<String> { w.nodes[l].debug_uploads_waiting().into_iter().map(|(_, p)| p).filter(|p| p.ends_with(".snap")).collect() };
    let mut n = 0;
    while snapshots(&w).len() < 2 {
        n += 1;
        assert!(n < 30, "no second snapshot: {}", w.describe());
        assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }));
        w.run_until(10_000, |w| {
            verify_warm_only(w, helpers[l]);
            snapshots(w).len() == 2
        });
    }
    let newest = snapshots(&w).pop().expect("two");
    let f = (l + 1) % 3;
    w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(f as u64 + 1) }));
    assert!(w.run_until(5_000, |w| w.leader() == Some(f)), "not handed over: {}", w.describe());
    w.run_until(300_000, |w| {
        verify_warm_only(w, helpers[l]);
        false
    });
    assert_eq!(snapshots(&w), vec![newest]);
}

/// The gap behind sim seeds 4400026 and 4401792: a leader's delta started
/// after its own previous snapshot even when that file never reached the
/// stores (written, then leadership moved before it was uploaded), so the
/// stored chain had a gap. Now a leadership's first snapshot, and any
/// snapshot whose predecessor is not verified, is whole. Here the stores
/// never get the first leadership's files: the chain of the files they do
/// get still merges, the log is trimmed behind it, and a voter restores
/// every key from it.
#[test]
fn a_new_leaders_first_snapshot_is_whole_so_the_stored_chain_restores_every_key() {
    let tune = Tune { slice_ms: 200, snapshot_interval_ms: 2_000, ..Tune::default() };
    let (mut w, helpers, l) = serving_cluster_with(tune);
    let f = (l + 1) % 3;
    let keys: Vec<Key> = (50..53).map(key).collect();
    for key in &keys {
        activate(&mut w, helpers[l], *key);
    }
    let client = w.connect_test(l, Listener::Client);
    let mut n = 0;
    for key in &keys {
        n += 1;
        assert!(matches!(ask(&mut w, client, n, send(*key, n)), KvReply::Done { .. }));
    }
    let snaps_of = |w: &World| -> BTreeMap<u64, Vec<u8>> {
        w.disks[l]
            .files
            .iter()
            .filter_map(|(p, b)| Some((p.strip_prefix("snap/1/")?.strip_suffix(".snap")?.parse().ok()?, b.clone())))
            .collect()
    };
    // A snapshot handed to the helper whose upload is never verified: the
    // stores never have it. Its warm segments are verified (the node holds
    // a snapshot's upload, and every later one, until they are).
    let mut announced = Vec::new();
    assert!(w.run_until(10_000, |w| {
        announced.extend(verify_warm_only(w, helpers[l]));
        !announced.is_empty()
    }), "no snapshot announced: {}", w.describe());
    let transfer = |w: &mut World, from: usize, to: usize| {
        w.control(helpers[from], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(to as u64 + 1) }));
        assert!(w.run_until(10_000, |w| w.leader() == Some(to) && w.serving(to)), "no move to {}: {}", to, w.describe());
    };
    transfer(&mut w, l, f);
    // The first leadership's last uploads: warm ones verified, snapshots not.
    verify_warm_only(&mut w, helpers[l]);
    let lost: BTreeSet<u64> = snaps_of(&w).into_keys().collect();
    // Back on l: it restores its local chain, which the stores lack.
    transfer(&mut w, f, l);
    for key in &keys {
        n += 1;
        assert!(matches!(ask(&mut w, client, n, send(*key, n)), KvReply::Done { .. }));
    }
    // From here every upload is verified: the log is trimmed behind them.
    let none = BTreeMap::new();
    let trimmed = |w: &World| (0..3).all(|i| w.nodes[i].groups.get(&GROUP).is_some_and(|g| g.status().first_index > LogIndex(1)));
    // The others' helpers copy nothing: their trims wait a minute for it.
    assert!(w.run_until(90_000, |w| {
        serve(w, l, helpers[l], true, &none, l);
        trimmed(w)
    }), "no trim: {}", w.describe());
    let stored: BTreeMap<u64, Vec<u8>> = snaps_of(&w).into_iter().filter(|(i, _)| !lost.contains(i)).collect();
    let newest = stored.keys().next_back().copied().unwrap_or(0);
    assert!(merged_base(&stored, newest).is_some(), "the stored chain {:?} does not merge (lost {:?})", stored.keys(), lost);
    let read = |key: Key| history(key);
    let mut before = Vec::new();
    for key in &keys {
        n += 1;
        let r = ask(&mut w, client, n, read(*key));
        assert_eq!(history_len(&r), 2, "{:?}", r);
        before.push(r);
    }
    // The voter's log starts after the trim: it loads from the stored chain.
    w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(f as u64 + 1) }));
    assert!(w.run_until(20_000, |w| {
        serve(w, f, helpers[f], false, &stored, l);
        w.leader() == Some(f) && w.serving(f)
    }), "node {} never served: {}", f, w.describe());
    let c = w.connect_test(f, Listener::Client);
    for (key, want) in keys.iter().zip(&before) {
        n += 1;
        w.send_test(c, &to_bytes(&ClientFrame::Request { id: n, request: read(*key) }));
        let mut got = None;
        assert!(w.run_until(5_000, |w| {
            serve(w, f, helpers[f], false, &stored, l);
            got = client_replies(w, c).into_iter().find(|(i, _)| *i == n).map(|(_, r)| r).or(got.take());
            got.is_some()
        }), "no reply on node {}: {}", f, w.describe());
        assert_eq!(got.as_ref(), Some(want), "key {:?}", key);
    }
}

/// Simulator seed 26001463: two leaders in a row wrote a snapshot at the
/// same index, with other bytes (the second's is whole, and names its own
/// term). A stored one is never overwritten, so the second's upload failed
/// for ever, and a group without writes took no other: no trim, and no new
/// voter. A leadership's snapshots are now at indexes of its own batches.
#[test]
fn two_leaders_in_a_row_never_write_a_snapshot_at_one_index() {
    let tune = Tune { slice_ms: 200, snapshot_interval_ms: 2_000, ..Tune::default() };
    let (mut w, helpers, l) = serving_cluster_with(tune);
    let f = (l + 1) % 3;
    let key = key(61);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    assert!(matches!(ask(&mut w, client, 1, send(key, 1)), KvReply::Done { .. }));
    let first_of = |w: &mut World, n: usize| -> u64 {
        let mut announced = Vec::new();
        assert!(w.run_until(20_000, |w| {
            announced.extend(verify_warm_only(w, helpers[n]));
            !announced.is_empty()
        }), "no snapshot on node {}: {}", n, w.describe());
        announced[0]
    };
    let old = first_of(&mut w, l);
    // Nobody writes any more: the next leader's state is the same one.
    w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(f as u64 + 1) }));
    assert!(w.run_until(10_000, |w| w.leader() == Some(f) && w.serving(f)), "no move to {}: {}", f, w.describe());
    let new = first_of(&mut w, f);
    assert!(new > old, "node {f} wrote its snapshot at {new}, node {l} at {old}");
}

/// A subscription taken while Raft already led but before the leader side
/// was built (`Group::leads`) ends when the member sees itself a follower,
/// though no `Leader::abandon` runs: an `Ended` frame, once.
#[test]
fn a_subscription_on_a_member_without_a_leader_side_ends_on_its_next_soft_state() {
    let (mut w, helpers, l) = serving_cluster();
    let (f, t) = ((l + 1) % 3, (l + 2) % 3);
    let client = w.connect_test(f, Listener::Client);
    let conn = node_conn(&w, client);
    assert!(w.run_until(1_000, |w| w.nodes[f].conns.get(conn).is_some()), "not accepted: {}", w.describe());
    // As `Node::subscribe` takes it when Raft leads before the soft state
    // is handled: node f has no leader side.
    assert!(w.nodes[f].groups.get(&GROUP).is_some_and(|g| g.leads().is_err()));
    w.nodes[f].subs.subscribe(conn, &[GROUP], false, |_| Ok(())).expect("subscribed");
    // The leadership moves to the third node: f's soft state changes.
    w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(t as u64 + 1) }));
    let mut ended = Vec::new();
    assert!(w.run_until(10_000, |w| {
        ended.extend(ended_in(&frames_of(w, client)));
        !ended.is_empty() && w.leader() == Some(t)
    }), "no end notice on node {}: {}", f + 1, w.describe());
    assert!(!w.nodes[f].subs.wants(GROUP));
    // Later soft states and a repeated `ended` send nothing more.
    w.nodes[f].subs.ended(GROUP, None);
    let _ = w.run_until(2_000, |_| false);
    ended.extend(ended_in(&frames_of(&mut w, client)));
    assert_eq!(ended.iter().map(|(g, _)| *g).collect::<Vec<_>>(), vec![GROUP], "{ended:?}");
}

/// The groups `frames` announce started.
fn started_in(frames: &[ClientFrame]) -> Vec<GroupId> {
    frames.iter().flat_map(|f| if let ClientFrame::Started { groups } = f { groups.clone() } else { Vec::new() }).collect()
}

/// A led subscription on every node: only the leader's is started, at
/// once; a leader change ends the old leader's (`Ended`, with the new
/// leader) and starts the new leader's once it serves: one started
/// subscriber per group at any time, each told once.
#[test]
fn a_led_subscription_is_started_only_at_the_serving_leader() {
    let (mut w, helpers, l) = serving_cluster();
    let clients: Vec<u64> = (0..3).map(|i| w.connect_test(i, Listener::Client)).collect();
    let mut frames: Vec<Vec<ClientFrame>> = vec![Vec::new(); 3];
    for (i, c) in clients.iter().enumerate() {
        w.send_test(*c, &to_bytes(&ClientFrame::Request { id: 1, request: KvRequest::Core(plinth_core::request::CoreRequest::SubscribeLed) }));
        assert!(w.run_until(5_000, |w| {
            frames[i].extend(frames_of(w, *c));
            frames[i].iter().any(|f| matches!(f, ClientFrame::Reply { id: 1, .. }))
        }), "not answered on node {}: {}", i + 1, w.describe());
        assert!(frames[i].contains(&ClientFrame::Reply { id: 1, reply: KvReply::Subscribed { not_leader: vec![] } }), "{:?}", frames[i]);
    }
    let started: Vec<Vec<GroupId>> = frames.iter().map(|f| started_in(f)).collect();
    assert_eq!(started[l], vec![GROUP]);
    assert!((0..3).filter(|i| *i != l).all(|i| started[i].is_empty()), "{started:?}");
    let f = (l + 1) % 3;
    w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(f as u64 + 1) }));
    let mut moved = Vec::new();
    assert!(w.run_until(10_000, |w| {
        moved.extend(frames_of(w, clients[f]));
        !started_in(&moved).is_empty()
    }), "never started on node {}: {}", f + 1, w.describe());
    assert!(w.serving(f) && w.leader() == Some(f), "started once it serves");
    assert_eq!(started_in(&moved), vec![GROUP]);
    let mut old = Vec::new();
    assert!(w.run_until(5_000, |w| {
        old.extend(frames_of(w, clients[l]));
        !ended_in(&old).is_empty()
    }), "the old leader's led connection was never told: {}", w.describe());
    assert_eq!(ended_in(&old).iter().map(|(g, _)| *g).collect::<Vec<_>>(), vec![GROUP]);
    let _ = w.run_until(2_000, |_| false);
    for (i, c) in clients.iter().enumerate() {
        let rest = frames_of(&mut w, *c);
        assert!(started_in(&rest).is_empty() && ended_in(&rest).is_empty(), "node {}: told once: {rest:?}", i + 1);
    }
    assert!(w.nodes[l].subs.wants(GROUP), "the old leader keeps its led connection");
}

/// The node-side connection of test connection `test`.
fn node_conn(w: &World, test: u64) -> ConnId {
    w.links.iter().find(|(_, e)| matches!(e, End::Test(x) if *x == test)).map(|((_, c), _)| ConnId(*c)).expect("a test connection")
}

/// The timer of a batch that already closed (full) steps nothing: its
/// group is not marked.
#[test]
fn a_stale_batch_timer_marks_no_group() {
    let (mut w, _helpers, l) = serving_cluster();
    assert!(w.quiesce());
    assert!(!w.nodes[l].dirty.contains(&GROUP));
    let stale = Token { tag: plinth_core::io::tag::TIMER, group: GROUP.0, seq: u64::MAX };
    let mut sink = crate::sink::Sink::new(w.now, 0, 1 << 40);
    w.nodes[l].timer(stale, &mut sink);
    assert!(!w.nodes[l].dirty.contains(&GROUP), "a stale batch timer marked its group");
    assert!(!sink.wake);
}

/// The balance of `key`, read on test connection `client`.
fn balance(w: &mut World, client: u64, id: u64, key: Key) -> u64 {
    match ask(w, client, id, KvRequest::Get { key }) {
        KvReply::Value { balance, .. } => balance,
        other => panic!("unexpected reply {:?}", other),
    }
}

/// Transfers go through the core outbox: each credit lands once on the
/// destination across a leader change, and a credit to a key never
/// written comes back to its sender as a refund (a bounce).
#[test]
fn credits_land_once_across_a_leader_change_and_a_missing_key_refunds() {
    credits_land_once_across_a_leader_change(true);
}

/// Periodic sync: each leader starts a source epoch (its term) before
/// anything it sequences, and the stream rebases into it at the
/// destination; with no lost window that changes no mark, so every credit
/// still lands once.
#[test]
fn credits_land_once_across_a_periodic_leader_change_through_its_epoch() {
    credits_land_once_across_a_leader_change(false);
}

fn credits_land_once_across_a_leader_change(sync_on_commit: bool) {
    let (mut w, helpers) = crate::testkit::created_cluster_on::<Kv>(World::with_config(3, |c| EngineConfig { sync_on_commit, ..c }));
    assert!(w.run_until(20_000, |w| w.leader().is_some_and(|l| w.serving(l))), "no leader: {}", w.describe());
    let l = w.leader().unwrap_or(0);
    // The group's members, as the helper sends them: the outbox sends a
    // stream's frames to a member of the destination group.
    let voters = vec![nid(1), nid(2), nid(3)];
    for h in &helpers {
        w.control(*h, &ToEngine::Members { dc: DcId(1), group: GROUP, voters: voters.clone() });
    }
    let (from, to, missing) = (key(42), key(4_243), key(4_244));
    for k in [from, to, missing] {
        activate(&mut w, helpers[l], k);
    }
    let client = w.connect_test(l, Listener::Client);
    assert!(matches!(ask(&mut w, client, 1, send(from, 1)), KvReply::Done { .. }));
    assert!(matches!(ask(&mut w, client, 2, send(to, 1)), KvReply::Done { .. }));
    let (from0, to0) = (balance(&mut w, client, 3, from), balance(&mut w, client, 4, to));
    let transfer = |to: Key| KvRequest::Transfer { from, to: plinth_core::KeyAt { key: to, dc: DcId(1) }, amount: 1 };
    // Sent without waiting for replies: their deliveries pile up.
    let send_all = |w: &mut World, node: usize, ids: std::ops::RangeInclusive<u64>| {
        let c = w.connect_test(node, Listener::Client);
        let want = ids.clone().count();
        for n in ids {
            w.send_test(c, &to_bytes(&ClientFrame::Request { id: n, request: transfer(to) }));
        }
        let mut done = 0;
        assert!(w.run_until(10_000, |w| {
            done += client_replies(w, c).into_iter().filter(|(_, r)| matches!(r, KvReply::Done { .. })).count();
            done == want
        }), "transfers not all answered ({} of {}): {}", done, want, w.describe());
    };
    send_all(&mut w, l, 10..=29);
    // Move the leadership at once: credits of the first transfers may
    // still be queued or proposed.
    let f = (l + 1) % 3;
    w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(f as u64 + 1) }));
    assert!(w.run_until(10_000, |w| w.leader() == Some(f) && w.serving(f)), "leadership did not move: {}", w.describe());
    send_all(&mut w, f, 30..=49);
    let reader = w.connect_test(f, Listener::Client);
    assert!(matches!(ask(&mut w, reader, 50, transfer(missing)), KvReply::Done { .. }));
    // Every credit lands once, and the refund brings the bounced one back
    // (reads take no virtual time: the clock runs while the world idles).
    let _ = w.run_until(5_000, |_| false);
    assert_eq!((balance(&mut w, reader, 51, to), balance(&mut w, reader, 52, from)), (to0 + 40, from0 - 40));
    let _ = w.run_until(5_000, |_| false);
    assert_eq!((balance(&mut w, reader, 53, to), balance(&mut w, reader, 54, from)), (to0 + 40, from0 - 40), "nothing lands twice");
    assert_eq!(balance(&mut w, reader, 2_000, missing), 0, "the missing key was never written");
    // Both sync modes identify the leader that numbered these credits.
    // The destination acknowledged that exact term.
    let st = w.nodes[f].leader_state(GROUP).expect("leader");
    let term = w.nodes[f].group_status(GROUP).expect("member").term;
    let stream = plinth_core::StreamKey { src_dc: DcId(1), src_group: GROUP, dst_dc: DcId(1), dst_group: GROUP };
    assert!(term > 0);
    let want = u128::from(term);
    assert_eq!((st.outbox_epoch(), st.inbound_epoch(stream), st.outbox_bases(stream)), (want, want, vec![]));
}

/// With a learner in another DC (a standby), trims need a copy of each
/// file in another DC. An upload verified only here is sent again on its
/// timer (the backup store refused it, or its job failed), and settles
/// once another DC verified it (before, it was never sent again until a
/// helper reconnect). A learner in the leader's own DC is a read replica,
/// which wants no copy elsewhere; the standby here is only a member id of
/// DC 2 (no node answers for it).
#[test]
fn an_upload_wanted_in_another_dc_is_sent_again_until_verified_there() {
    use plinth_core::control::Uploaded;
    let tune = Tune { slice_ms: 200, snapshot_interval_ms: 2_000, ..Tune::default() };
    let (mut w, helpers, l) = serving_cluster_with(tune);
    let a = (l + 1) % 3;
    let id = |i: usize| nid(i as u64 + 1);
    let standby = NodeId::in_dc(DcId(2), 9).expect("a DC 2 id");
    w.control(helpers[l], &ToEngine::Admin(Admin::ChangeMembers { group: GROUP, voters: vec![id(l), id(a)], learners: vec![standby] }));
    let mut changed = None;
    assert!(w.run_until(5_000, |w| {
        changed = admin_results(w, helpers[l]).into_iter().find(|(adm, _)| matches!(adm, Admin::ChangeMembers { .. })).map(|(_, r)| r).or(changed.take());
        changed.is_some()
    }));
    assert_eq!(changed, Some(Ok(())));
    let key = key(61);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    // Every upload is verified here only; count the sends of each warm
    // segment.
    let mut sends: BTreeMap<LogIndex, usize> = BTreeMap::new();
    let answer = |w: &mut World, sends: &mut BTreeMap<LogIndex, usize>, elsewhere: bool| {
        for f in w.take_frames(helpers[l]) {
            if let Ok(FromEngine::Upload { group, object, .. }) = from_bytes::<FromEngine>(&f) {
                if let Uploaded::Warm { index } = object {
                    *sends.entry(index).or_default() += 1;
                }
                w.control(helpers[l], &ToEngine::Verified { group, object: object.clone(), dc: DcId(1) });
                if elsewhere {
                    w.control(helpers[l], &ToEngine::Verified { group, object, dc: DcId(2) });
                }
            }
        }
    };
    for n in 0..10 {
        assert!(matches!(ask(&mut w, client, 100 + n, send(key, 1)), KvReply::Done { .. }));
        w.run_until(500, |_| false);
        answer(&mut w, &mut sends, false);
    }
    w.run_until(crate::uploads::RETRY_MIN_MS + 1_000, |w| {
        answer(w, &mut sends, false);
        false
    });
    let again: Vec<LogIndex> = sends.iter().filter(|(_, n)| **n >= 2).map(|(i, _)| *i).collect();
    assert!(!again.is_empty(), "no segment sent again: {sends:?}");
    // Verified in the other DC too: never sent again.
    w.run_until(crate::uploads::RETRY_MAX_MS, |w| {
        answer(w, &mut sends, true);
        false
    });
    let settled = sends.clone();
    w.run_until(2 * crate::uploads::RETRY_MAX_MS, |w| {
        answer(w, &mut sends, true);
        false
    });
    for i in &again {
        assert_eq!(sends[i], settled[i], "segment {i:?} sent again after it was verified elsewhere");
    }
}

/// A front door that follows a group but does not lead it passes a
/// forwarded delivery on to the leader its own Raft names, whatever its
/// routing target is. Members sorted [itself, x, leader]: a resend timeout
/// on the leader moves the target past it, round to the node itself, and
/// with no local frame to that group to be refused (an ack came late,
/// nothing is resent) the target stays there. The door used to answer
/// every forwarded frame `NotHere` then, for as long as the leader held.
#[test]
fn a_front_door_that_follows_the_group_forwards_to_its_raft_leader() {
    let g = GroupId::in_dc(DcId(1), 7).unwrap();
    let (mut w, helpers) = created_cluster();
    for h in &helpers {
        w.control(*h, &ToEngine::Admin(Admin::CreateGroup { group: g, voters: vec![nid(1), nid(2), nid(3)], learners: vec![] }));
    }
    let leads = |w: &World, i: usize| w.nodes[i].groups.get(&g).is_some_and(|x| x.status().role == Role::Leader && !x.status().loading);
    assert!(w.run_until(20_000, |w| (0..3).any(|i| leads(w, i))), "no leader: {}", w.describe());
    if let Some(l) = (0..2).find(|i| leads(&w, *i)) {
        w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: g, to: nid(3) }));
    }
    assert!(w.run_until(10_000, |w| leads(w, 2) && w.nodes[0].groups.get(&g).is_some_and(|x| x.leader_hint() == Some(nid(3)))), "not led on node 3: {}", w.describe());
    w.control(helpers[0], &ToEngine::Members { dc: DcId(1), group: g, voters: vec![nid(1), nid(2), nid(3)] });
    let _ = w.run_until(100, |_| false);
    assert_eq!(w.nodes[0].routing.target(g), Some(nid(3)));
    w.nodes[0].routing.rotate_from(g, nid(3));
    assert_eq!(w.nodes[0].routing.target(g), Some(nid(1)), "the member after the leader: the node itself");
    let origin = NodeId::in_dc(DcId(7), 70).unwrap();
    let stream = plinth_core::StreamKey { src_dc: DcId(7), src_group: GroupId::in_dc(DcId(7), 77).unwrap(), dst_dc: DcId(1), dst_group: g };
    let fwd = |hops| PeerMsg::Forward {
        origin,
        addr: "far:70".into(),
        hops,
        frame: Box::new(PeerMsg::Deliveries { stream, acked: plinth_core::StreamSeq(0), epoch: 0, bases: Vec::new(), entries: Vec::new(), skipped: Vec::new(), restores: Vec::new() }),
    };
    let mut sink = crate::sink::Sink::new(w.now, 0, 1 << 40);
    w.nodes[0].peer_msg(origin, fwd(0), &mut sink);
    assert_eq!(sink.peer, vec![(nid(3), fwd(1))], "to the leader its Raft names, not NotHere to the origin");
    // Sent back by that leader (it lost the lead, the door did not hear
    // yet): the Raft leader is the sender, so it skips itself and the
    // sender and forwards to the remaining member; past `FORWARD_HOPS_MAX`
    // the origin hears NotHere.
    let mut sink = crate::sink::Sink::new(w.now, 0, 1 << 40);
    w.nodes[0].peer_msg(nid(3), fwd(1), &mut sink);
    assert_eq!(sink.peer, vec![(nid(2), fwd(2))], "skips itself and the sender, forwards to the remaining member");
    let mut sink = crate::sink::Sink::new(w.now, 0, 1 << 40);
    w.nodes[0].peer_msg(nid(3), fwd(plinth_core::peer::FORWARD_HOPS_MAX), &mut sink);
    assert_eq!(sink.peer, vec![(origin, PeerMsg::NotHere { stream })]);
}

/// A front door that was removed from the group: its Raft names the leader
/// of that time for ever, here one that was replaced too since. It passes a
/// forwarded delivery on to a member its helper names, as a node that never
/// had the group does.
#[test]
fn a_front_door_removed_from_the_group_forwards_to_a_member() {
    let g = GroupId::in_dc(DcId(1), 7).unwrap();
    let (mut w, helpers) = created_cluster();
    for h in &helpers {
        w.control(*h, &ToEngine::Admin(Admin::CreateGroup { group: g, voters: vec![nid(1), nid(2), nid(3)], learners: vec![] }));
    }
    let leads = |w: &World, i: usize| w.nodes[i].groups.get(&g).is_some_and(|x| x.status().role == Role::Leader && !x.status().loading);
    assert!(w.run_until(20_000, |w| (0..3).any(|i| leads(w, i))), "no leader: {}", w.describe());
    let old = (0..3).find(|i| leads(&w, *i)).unwrap();
    let (door, stays) = ((old + 1) % 3, (old + 2) % 3);
    let id = |i: usize| nid(i as u64 + 1);
    w.control(helpers[old], &ToEngine::Admin(Admin::ChangeMembers { group: g, voters: vec![id(old), id(stays)], learners: vec![] }));
    assert!(w.run_until(10_000, |w| w.nodes[door].group_members(g).len() == 2), "it applied its removal: {}", w.describe());
    // Later another change replaced the leader of that time by node 9.
    w.control(helpers[door], &ToEngine::Members { dc: DcId(1), group: g, voters: vec![id(stays), nid(9)] });
    let _ = w.run_until(5_000, |_| false);
    let origin = NodeId::in_dc(DcId(7), 70).unwrap();
    let stream = plinth_core::StreamKey { src_dc: DcId(7), src_group: GroupId::in_dc(DcId(7), 77).unwrap(), dst_dc: DcId(1), dst_group: g };
    let frame = PeerMsg::Deliveries { stream, acked: plinth_core::StreamSeq(0), epoch: 0, bases: Vec::new(), entries: Vec::new(), skipped: Vec::new(), restores: Vec::new() };
    let mut sink = crate::sink::Sink::new(w.now, 0, 1 << 40);
    w.nodes[door].peer_msg(origin, PeerMsg::Forward { origin, addr: "far:70".into(), hops: 0, frame: Box::new(frame) }, &mut sink);
    assert_eq!(sink.peer.first().map(|(to, _)| *to), Some(id(stays)), "not to node {}, which left the group", old + 1);
}

/// Periodic sync: a member that applied its own removal campaigns once a
/// voter whose log is behind asks for its vote, for it may hold entries the
/// voters lost. It does not for one whose log is as long.
#[test]
fn a_removed_member_ahead_of_a_candidate_campaigns() {
    let w = World::with_config(3, |c| EngineConfig { sync_on_commit: false, ..c });
    let (mut w, helpers) = created_cluster_on(w);
    assert!(w.run_until(20_000, |w| w.leader().is_some_and(|l| w.serving(l))), "no leader: {}", w.describe());
    let l = w.leader().expect("leader");
    let (gone, stays) = ((l + 1) % 3, (l + 2) % 3);
    let id = |i: usize| nid(i as u64 + 1);
    // The one that stays acknowledges the new leader's first entry.
    w.run_until(1_000, |_| false);
    w.control(helpers[l], &ToEngine::Admin(Admin::ChangeMembers { group: GROUP, voters: vec![id(l), id(stays)], learners: vec![] }));
    assert!(w.run_until(10_000, |w| w.nodes[gone].group_members(GROUP).len() == 2), "it applied its removal: {}", w.describe());
    // Its promise to the leader, which drops every vote request, runs out.
    w.run_until(3_000, |_| false);

    let from = w.nodes[stays].groups.get(&GROUP).and_then(|g| g.raft()).expect("raft runs").id;
    // The member's state after it was asked by a candidate `behind` entries behind it.
    let mut asked = |behind: u64| {
        let g = w.nodes[gone].groups.get_mut(&GROUP).expect("still here");
        let raft = g.raft().expect("raft runs");
        assert!(!raft.promotable() && raft.state == raft::StateRole::Follower, "a removed member never campaigns by itself");
        let log = &raft.raft_log;
        let vote = RaftMessage {
            msg_type: MessageType::MsgRequestPreVote.into(),
            from,
            to: raft.id,
            term: raft.term + 1,
            index: log.last_index() - behind,
            log_term: log.last_term(),
            ..RaftMessage::default()
        };
        g.on_raft_message(vote, &[], &mut crate::sink::Sink::new(w.now, 0, 1 << 40));
        g.raft().expect("raft runs").state
    };
    assert_eq!(asked(0), raft::StateRole::Follower);
    assert_eq!(asked(1), raft::StateRole::PreCandidate);
}

/// A front door outside the group, whose target (the group's first member)
/// died: a forwarded delivery reaches the leader the other two elected. No
/// Raft and no answer tells such a door, so every frame went to the dead
/// node until it was back. `linked`: the door had a link to the dead node,
/// which closed; else only its connects to it fail.
#[test]
fn a_front_door_outside_the_group_forwards_past_a_dead_member() {
    for linked in [false, true] {
        let g = GroupId::in_dc(DcId(1), 7).unwrap();
        let mut w = World::new(4);
        w.group = g;
        let (mut w, _) = created_cluster_on(w);
        let helper = w.connect_test(3, Listener::Control);
        for (n, addr) in (1..4).zip(w.addrs.clone()) {
            w.control(helper, &ToEngine::PeerAddr { node: nid(n), addr });
        }
        w.control(helper, &ToEngine::Members { dc: DcId(1), group: g, voters: vec![nid(1), nid(2), nid(3)] });
        let origin = NodeId::in_dc(DcId(7), 70).unwrap();
        let stream = plinth_core::StreamKey { src_dc: DcId(7), src_group: GroupId::in_dc(DcId(7), 77).unwrap(), dst_dc: DcId(1), dst_group: g };
        let frame = PeerMsg::Deliveries { stream, acked: plinth_core::StreamSeq(0), epoch: 0, bases: Vec::new(), entries: Vec::new(), skipped: Vec::new(), restores: Vec::new() };
        let forward = to_bytes(&PeerMsg::Forward { origin, addr: "far:70".into(), hops: 0, frame: Box::new(frame) });
        let source = w.connect_test(3, Listener::Peer);
        w.send_test(source, &to_bytes(&PeerMsg::Hello { node: origin, addr: "far:70".into() }));
        if linked {
            w.send_test(source, &forward);
            w.run_until(1_000, |_| false);
        }
        // Node 1's process dies for good: connects to it are refused.
        w.restart(0, config(1));
        w.frozen = Some(0);
        w.addrs[0] = "dead".into();
        assert!(w.run_until(20_000, |w| (1..3).any(|i| w.serving(i))), "no leader: {}", w.describe());
        // What a leader took of the origin's forwarded frames.
        let taken = |w: &World| (1..3).map(|i| w.nodes[i].peer_rx.get(&origin).copied().unwrap_or(0)).sum::<u64>();
        let before = taken(&w);
        for _ in 0..10 {
            w.send_test(source, &forward);
            w.run_until(1_000, |_| false);
        }
        let lost = 10 - (taken(&w) - before);
        // Not linked, the first frame finds out.
        assert!(lost <= u64::from(!linked), "linked {linked}: {lost} of 10 frames went to the dead node: {}", w.describe());
    }
}

/// `serving_cluster` on `DC_GROUP`, a group in the nodes' DC.
pub(crate) fn dc_serving_cluster() -> (World, Vec<u64>, usize) {
    let mut w = World::new(3);
    w.group = DC_GROUP;
    let (mut w, helpers) = created_cluster_on(w);
    assert!(w.run_until(20_000, |w| w.leader().is_some()), "no leader elected: {}", w.describe());
    let l = w.leader().unwrap_or(0);
    assert!(w.run_until(10_000, |w| w.serving(l)), "leader never served: {}", w.describe());
    (w, helpers, l)
}

/// raft runs on the members' numbers in the group's DC (`raft_id`), one
/// varint byte each in every raft message instead of a 7-byte node id; the
/// members, the leader hint and the routing read back node ids, and a
/// restart reads the same ids from the log.
#[test]
fn raft_runs_on_the_members_numbers_and_reads_back_node_ids() {
    let (mut w, _helpers, l) = dc_serving_cluster();
    let check = |w: &World| {
        for i in 0..3 {
            let (me, voters, leader) = w.nodes[i].raft_ids(DC_GROUP).expect("raft runs");
            assert_eq!((me, voters), (i as u64 + 1, vec![1, 2, 3]), "node {i}");
            assert!((1..=3).contains(&leader), "node {i} leader raft id {leader}");
            assert_eq!(w.nodes[i].group_members(DC_GROUP), vec![nid(1), nid(2), nid(3)]);
            assert_eq!(w.nodes[i].group_leader_hint(DC_GROUP), Some(nid(leader)));
        }
    };
    // Each member names the leader once its turn settled the soft state.
    let named = |w: &World| (0..3).all(|i| w.nodes[i].group_leader_hint(DC_GROUP).is_some());
    assert!(w.run_until(5_000, |w| named(w)), "{}", w.describe());
    check(&w);
    let f = (l + 1) % 3;
    restart_member(&mut w, f);
    assert!(w.run_until(10_000, |w| named(w)), "{}", w.describe());
    check(&w);
}

/// Member changes with learners on raft ids (`raft_id`): a voter becomes a
/// learner, then in one change (raft's joint consensus, left on its own)
/// it is a voter again while another becomes the learner. Every member
/// agrees on the voters' numbers and reads its own role, the members read
/// back as node ids, writes go on, and member ids outside every DC are
/// refused before raft sees them.
#[test]
fn joint_changes_with_learners_keep_the_members_numbers() {
    let (mut w, helpers, l) = dc_serving_cluster();
    let (a, b) = ((l + 1) % 3, (l + 2) % 3);
    let id = |i: usize| nid(i as u64 + 1);
    let answer = |w: &mut World, voters: Vec<NodeId>, learners: Vec<NodeId>| {
        w.control(helpers[l], &ToEngine::Admin(Admin::ChangeMembers { group: DC_GROUP, voters, learners }));
        let mut r = None;
        assert!(w.run_until(5_000, |w| {
            r = admin_results(w, helpers[l]).into_iter().find(|(adm, _)| matches!(adm, Admin::ChangeMembers { .. })).map(|(_, x)| x).or(r.take());
            r.is_some()
        }), "change not answered: {}", w.describe());
        r.expect("answered")
    };
    let numbers = |v: [usize; 2]| {
        let mut x: Vec<u64> = v.iter().map(|i| *i as u64 + 1).collect();
        x.sort_unstable();
        x
    };
    let settled = |w: &World, voters: [usize; 2], learner: usize| {
        (0..3).all(|i| w.nodes[i].raft_ids(DC_GROUP).is_some_and(|(_, v, _)| v == numbers(voters)))
            && w.nodes[learner].group_status(DC_GROUP).is_some_and(|s| s.role == Role::Learner)
    };
    let refused = |r: Result<(), AdminError>| matches!(r, Err(AdminError::Refused(why)) if why.contains("in no DC's range"));
    assert!(refused(answer(&mut w, vec![id(l), id(a), NodeId(2)], vec![])), "a voter outside every DC");
    assert!(refused(answer(&mut w, vec![id(l), id(a)], vec![NodeId(3)])), "a learner outside every DC");
    let other = GroupId::in_dc(DcId(1), 2).expect("a group of DC 1");
    w.control(helpers[l], &ToEngine::Admin(Admin::CreateGroup { group: other, voters: vec![id(l), id(a), NodeId(3)], learners: vec![] }));
    let mut created = None;
    assert!(w.run_until(5_000, |w| {
        created = admin_results(w, helpers[l]).into_iter().find(|(adm, _)| matches!(adm, Admin::CreateGroup { .. })).map(|(_, x)| x).or(created.take());
        created.is_some()
    }), "create not answered: {}", w.describe());
    assert!(refused(created.expect("answered")), "a new group with a voter outside every DC");
    assert!(w.nodes[l].group_status(other).is_none());

    assert_eq!(answer(&mut w, vec![id(l), id(a)], vec![id(b)]), Ok(()));
    assert!(w.run_until(5_000, |w| settled(w, [l, a], b)), "{}", w.describe());
    assert_eq!(answer(&mut w, vec![id(l), id(b)], vec![id(a)]), Ok(()), "the joint change");
    assert!(w.run_until(5_000, |w| settled(w, [l, b], a)), "{}", w.describe());
    for i in 0..3 {
        assert_eq!(w.nodes[i].group_members(DC_GROUP), vec![nid(1), nid(2), nid(3)], "node {i}");
    }
    let key = key(61);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    assert!(matches!(ask(&mut w, client, 1, send(key, 1)), KvReply::Done { .. }), "{}", w.describe());
}

/// Two distinct `Admin::Import` commands finishing staging within one batching
/// window while a prior batch is in flight must never share one Raft `Batch`
/// (which would livelock apply/replay forever on `Shell::staged`'s single slot).
#[test]
fn two_concurrent_imports_do_not_share_a_batch_and_livelock() {
    let (mut w, helpers, l, _client, first) = leased_cluster();
    let second = key(7);
    assert_ne!(first.vshard(), second.vshard());
    activate(&mut w, helpers[l], second);
    let g2 = GroupId(2);
    let l2 = second_group(&mut w, &helpers, g2);
    let mut s3 = BTreeMap::new();
    let [first, second] = [first, second].map(|k| {
        let unit = MoveUnit::VShard(k.vshard());
        let (r, base) = move_step(&mut w, &helpers, &mut s3, l, Admin::ExportLive { group: GROUP, unit, epoch: 2, base: None });
        assert_eq!(r, Ok(()));
        w.control(helpers[l], &ToEngine::Admin(Admin::Unfreeze { group: GROUP, unit, epoch: 2 }));
        (unit, base.expect("the base"))
    });
    let import = |(unit, object): &(MoveUnit, plinth_core::cmd::ObjectRef)| Admin::Import { group: g2, unit: *unit, object: object.clone() };

    // Put an uncommitted batch into `g2`'s `pending` so subsequent proposals
    // collect in the open batcher instead of closing on idle.
    w.cut = Some(l2);
    w.control(helpers[l2], &ToEngine::Admin(Admin::SetFollowers { group: g2, mode: plinth_core::config::FollowerApply::Spare }));
    assert!(w.quiesce());

    // Stage and propose both distinct imports at the exact same virtual time
    // (before `batch_close_us` fires).
    w.control(helpers[l2], &ToEngine::Admin(import(&first)));
    for _ in 0..8 {
        assert!(w.quiesce());
        serve_move(&mut w, &helpers, &mut s3);
    }
    w.control(helpers[l2], &ToEngine::Admin(import(&second)));
    for _ in 0..8 {
        assert!(w.quiesce());
        serve_move(&mut w, &helpers, &mut s3);
    }

    // Reconnect the leader: both imports must commit and apply cleanly.
    w.cut = None;
    let mut done = Vec::new();
    assert!(w.run_until(5_000, |w| {
        done.extend(serve_move(w, &helpers, &mut s3).done);
        done.iter().any(|(_, a, _)| *a == import(&first)) && done.iter().any(|(_, a, _)| *a == import(&second))
    }), "concurrent imports livelocked apply: done={done:?}, {}", w.describe());
    let answer = |a: Admin| done.iter().find(|(_, x, _)| *x == a).map(|(_, _, r)| r.clone());
    assert_eq!(answer(import(&first)), Some(Ok(())));
    assert_eq!(answer(import(&second)), Some(Ok(())));
}

/// Large commands (e.g. `IndexMerge` with large `carried` lists, even at
/// `batch_close_bytes = BATCH_CLOSE_MAX`) must never coalesce into a single
/// Raft entry exceeding `PEER_FRAME_MAX` and permanently stalling replication.
#[test]
fn large_commands_never_propose_a_raft_entry_over_peer_frame_max() {
    use plinth_core::cmd::{CarriedRun, KeyMerge, ObjectRef};
    use plinth_core::limits::BATCH_CLOSE_MAX;

    let (mut w, helpers, l) = serving_cluster_with(Tune { batch_close_bytes: BATCH_CLOSE_MAX, ..Tune::default() });
    let key = key(42);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    assert!(matches!(ask(&mut w, client, 1, send(key, 1)), KvReply::Done { .. }));

    // Hold a batch in `pending` so subsequent proposals enter the open batcher.
    w.cut = Some(l);
    w.send_test(client, &to_bytes(&ClientFrame::Request { id: 2, request: send(key, 2) }));
    assert!(w.quiesce());

    // Three ~4.08 MiB `IndexMerge` commands in one turn: each fits below
    // `BATCH_CLOSE_MAX`, but coalesced together they exceed `PEER_FRAME_MAX`.
    let carried = vec![CarriedRun { offset: 0, record: 0 }; 340_000];
    for n in 0..3u64 {
        let admin = Admin::IndexMerge {
            group: GROUP,
            merged: ObjectRef { key: format!("runs/1/{n}.blk"), len: 1, crc: n as u32 + 1 },
            keys: vec![KeyMerge {
                key,
                replaces: Vec::new(),
                offset: 0,
                len: 0,
                sealed: 0,
                freed: Vec::new(),
                carried: carried.clone(),
            }],
        };
        w.control(helpers[l], &ToEngine::Admin(admin));
    }
    assert!(w.quiesce());

    // Reconnect: followers must accept every Raft `MsgAppend` without `TooLarge`
    // and commit subsequent client writes cleanly.
    w.cut = None;
    assert!(matches!(ask(&mut w, client, 3, send(key, 3)), KvReply::Done { .. }), "replication stalled on oversized Raft entry");
}

/// A move may serve at a quorum, but its source must survive until the
/// last voter has the activation on disk, even with periodic sync.
#[test]
fn kept_waits_for_the_last_voter_without_blocking_other_steps() {
    for sync in [true, false] {
        let w = World::with_config(3, |c| EngineConfig { sync_on_commit: sync, ..c });
        let (mut w, helpers) = created_cluster_on::<Kv>(w);
        assert!(w.run_until(20_000, |w| w.leader().is_some_and(|l| w.serving(l))));
        let l = w.leader().unwrap();
        let slow = (l + 1) % 3;
        let h = helpers[l];
        if sync {
            w.cut = Some(slow);
        } else {
            w.hold_syncfs = vec![slow];
        }
        let k = key(42);
        activate(&mut w, h, k);
        let kept = Admin::Kept { group: GROUP, unit: MoveUnit::VShard(k.vshard()), epoch: 1 };
        w.control(h, &ToEngine::Admin(kept.clone()));
        let mut done = |w: &mut World| admin_results(w, h).into_iter().any(|(a, r)| a == kept && r.is_ok());
        assert!(!w.run_until(250, &mut done), "released without the third voter, sync={sync}");
        activate(&mut w, h, key(43));
        w.cut = None;
        w.land_held_syncfs();
        assert!(w.run_until(5_000, done), "never released, sync={sync}");
    }
}
