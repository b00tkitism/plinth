//! Read replicas (`GroupTune::replicas`, `EngineConfig::read_only`) in the
//! cluster harness: three voters and one read-only engine whose learner
//! applies the log and answers reads, never stale, never voting.

use crate::cluster_tests::{activate, ask, history, history_len, send, World, WorldOf};
use crate::testkit::*;
use crate::{Node, PeerFrame};
use plinth_core::config::{EngineConfig, Tune};
use plinth_core::control::{Admin, AdminError, Role, ToEngine};
use plinth_core::engine::CoreError;
use plinth_core::io::{Input, Listener};
use plinth_core::{DcId, GroupId, Key, MapEpoch, NodeId, VShardId, VSHARDS};
use plinth_kvtest::{key, Kv, KvMode, KvReply};
use plinth_wire::{frame_into, from_bytes, to_bytes, FrameReader};
use std::collections::BTreeMap;

/// The read-only engine's index.
const R: usize = 3;

/// A serving group on nodes 1-3 with one write to key 7, and node 4 a
/// read-only engine whose replica of the group applies. World, helpers
/// (node 4's last), leader, a client on the leader, the key.
pub(crate) fn replicated(tune: Tune) -> (World, Vec<u64>, usize, u64, Key) {
    replicated_with(tune, true)
}

/// `replicated`, with the log synced at every commit or now and then.
fn replicated_with(tune: Tune, sync_on_commit: bool) -> (World, Vec<u64>, usize, u64, Key) {
    replicated_of(tune, sync_on_commit)
}

/// `replicated_with` of the test engine in mode `M`.
pub(crate) fn replicated_of<M: KvMode>(tune: Tune, sync_on_commit: bool) -> (WorldOf<M>, Vec<u64>, usize, u64, Key) {
    replicated_in(tune, move |_| sync_on_commit)
}

/// `replicated_of`, each node syncing on commit or not.
pub(crate) fn replicated_in<M: KvMode>(tune: Tune, sync: impl Fn(NodeId) -> bool) -> (WorldOf<M>, Vec<u64>, usize, u64, Key) {
    let w = WorldOf::<M>::with_config(4, |c| EngineConfig { read_only: c.node == nid(4), tune: tune.clone(), sync_on_commit: sync(c.node), ..c });
    let (mut w, mut helpers) = created_cluster_on(w);
    assert!(w.run_until(20_000, |w| w.leader().is_some_and(|l| w.serving(l))), "no serving leader: {}", w.describe());
    let l = w.leader().expect("leader");
    helpers.push(start_reader(&mut w));
    let key = key(7);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    assert!(matches!(ask(&mut w, client, 1, send(key, 1)), KvReply::Done { .. }));
    assert_eq!(change(&mut w, helpers[l], &[nid(4)]), Ok(()));
    assert!(w.run_until(10_000, |w| applies(w, R)), "the replica never applied: {}", w.describe());
    (w, helpers, l, client, key)
}

/// Give node 4 its peers and map, and start the group there as a learner
/// with the members it will have (as the planner does before adding it).
/// Its helper connection.
fn start_reader<M: KvMode>(w: &mut WorldOf<M>) -> u64 {
    let h = w.connect_test(R, Listener::Control);
    for (j, addr) in w.addrs.clone().into_iter().enumerate() {
        if j != R {
            w.control(h, &ToEngine::PeerAddr { node: nid(j as u64 + 1), addr });
        }
    }
    let all: Vec<(VShardId, GroupId, MapEpoch)> = (0..VSHARDS as u16).map(|v| (VShardId(v), GROUP, MapEpoch(1))).collect();
    w.control(h, &ToEngine::Map { dc: DcId(1), epoch: MapEpoch(1), entries: all });
    w.control(h, &ToEngine::Admin(as_replica()));
    h
}

/// The group started on node 4 as its read replica.
fn as_replica() -> Admin {
    Admin::CreateGroup { group: GROUP, voters: vec![nid(1), nid(2), nid(3)], learners: vec![nid(4)] }
}

/// Make the group's voters nodes 1-3 and its learners `learners`, through
/// the leader's helper; its answer.
fn change<M: KvMode>(w: &mut WorldOf<M>, helper: u64, learners: &[NodeId]) -> Result<(), AdminError> {
    let admin = Admin::ChangeMembers { group: GROUP, voters: vec![nid(1), nid(2), nid(3)], learners: learners.to_vec() };
    answer(w, helper, admin)
}

/// Send `admin` through `helper` and wait for its answer.
fn answer<M: KvMode>(w: &mut WorldOf<M>, helper: u64, admin: Admin) -> Result<(), AdminError> {
    w.control(helper, &ToEngine::Admin(admin.clone()));
    let mut got = None;
    assert!(w.run_until(5_000, |w| {
        got = admin_results(w, helper).into_iter().find(|(a, _)| *a == admin).map(|(_, r)| r).or(got.take());
        got.is_some()
    }), "{admin:?} not answered: {}", w.describe());
    got.expect("answered")
}

/// True if node `i` keeps its own copy and has applied everything the
/// voters committed.
fn applies<M: KvMode>(w: &WorldOf<M>, i: usize) -> bool {
    let commit = (0..3).filter_map(|j| w.nodes[j].group_status(GROUP)).map(|s| s.commit).max();
    w.nodes[i].group_status(GROUP).is_some_and(|s| s.applies && Some(s.applied) >= commit)
}

fn role(w: &World, i: usize) -> Option<Role> {
    w.nodes[i].group_status(GROUP).map(|s| s.role)
}

fn not_leader(r: &KvReply) -> bool {
    matches!(r, KvReply::Err(CoreError::NotLeader { .. }))
}

/// Reads node `i`'s copy answered so far (and forget them).
fn replica_reads(w: &mut World, i: usize) -> u64 {
    w.nodes[i].groups.get_mut(&GROUP).map_or(0, |g| g.take_stats().follower_reads)
}

#[test]
fn a_replica_answers_a_read_after_a_write_acked_by_the_leader() {
    let (mut w, _helpers, l, client, key) = replicated(Tune::default());
    let at_r = w.connect_test(R, Listener::Client);
    for n in 2..=4 {
        assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }));
        // Acked by the leader, then read at once on the replica: it waits
        // for the leader's read index, so it sees the write.
        assert_eq!(history_len(&ask(&mut w, at_r, n, history(key))), n as usize);
    }
    assert_eq!(replica_reads(&mut w, R), 3);
    assert_eq!(role(&w, R), Some(Role::Learner));
    assert_eq!(w.leader(), Some(l));
}

/// Writes the replica has not applied when a read comes (it was cut off
/// while they were acked): the read waits for the leader's read index
/// and sees them all.
#[test]
fn a_replica_behind_the_leader_answers_a_read_only_once_it_has_the_acked_writes() {
    let (mut w, _helpers, _l, client, key) = replicated(Tune::default());
    let at_r = w.connect_test(R, Listener::Client);
    w.cut = Some(R);
    for n in 2..=4 {
        assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }));
    }
    let behind = w.nodes[R].group_status(GROUP).map(|s| s.commit);
    w.cut = None;
    let reply = ask(&mut w, at_r, 1, history(key));
    assert!(behind < w.nodes[R].group_status(GROUP).map(|s| s.commit), "it caught up on the way");
    assert_eq!(history_len(&reply), 4, "a stale read: {reply:?}");
}

#[test]
fn a_replica_never_votes_or_leads() {
    let (mut w, _helpers, l, _client, _key) = replicated(Tune::default());
    // The leader stops: one of the two other voters takes over, never the
    // replica, which stays a learner all along.
    w.frozen = Some(l);
    let mut roles = Vec::new();
    assert!(w.run_until(20_000, |w| {
        roles.extend(role(w, R));
        (0..3).any(|i| i != l && w.serving(i))
    }), "no new leader: {}", w.describe());
    assert!(roles.iter().all(|r| [Role::Learner, Role::NoLeader].contains(r)), "the replica took another role: {roles:?}");
    assert!(roles.contains(&Role::NoLeader), "it does not say that it hears no leader");
    assert!(!w.serving(R));
}

#[test]
fn a_write_the_replica_holds_but_only_one_voter_does_never_commits() {
    let (mut w, helpers, l, client, key) = replicated(Tune::default());
    let (a, b) = ((l + 1) % 3, (l + 2) % 3);
    // The leader and the replica reach each other; both other voters are
    // away (one cut off, one paused). The replica's copy of the entry
    // does not make a majority.
    w.cut = Some(a);
    w.frozen = Some(b);
    w.send_test(client, &to_bytes(&crate::cluster_tests::ClientFrame::Request { id: 9, request: send(key, 2) }));
    let done = |w: &mut World| client_replies(w, client).iter().any(|(id, r)| *id == 9 && matches!(r, KvReply::Done { .. }));
    let mut committed = false;
    w.run_until(3_000, |w| {
        committed |= done(w);
        committed
    });
    assert!(!committed, "committed without a voter majority: {}", w.describe());
    let replica_commit = w.nodes[R].group_status(GROUP).map(|s| s.commit);
    let voter_commit = w.nodes[l].group_status(GROUP).map(|s| s.commit);
    assert_eq!(replica_commit, voter_commit, "the replica learned no commit the voters lack");
    // A voter back: the write commits.
    w.cut = None;
    w.thaw();
    assert!(w.run_until(10_000, |w| w.nodes[l].group_status(GROUP).map(|s| s.commit) > voter_commit), "never committed: {}", w.describe());
    let _ = helpers;
}

#[test]
fn a_replica_cut_off_refuses_reads_and_sends_them_to_the_leader() {
    let (mut w, _helpers, _l, client, key) = replicated(Tune::default());
    let at_r = w.connect_test(R, Listener::Client);
    // The replica hears nothing more: writes go on without it, and its
    // read finds no leader to confirm an index.
    w.cut = Some(R);
    for n in 2..=4 {
        assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }));
    }
    let r = ask(&mut w, at_r, 1, history(key));
    assert!(not_leader(&r), "a cut-off replica answered {r:?}");
    // Back: it catches up and answers with every write.
    w.cut = None;
    assert!(w.run_until(10_000, |w| applies(w, R)), "never caught up: {}", w.describe());
    assert_eq!(history_len(&ask(&mut w, at_r, 2, history(key))), 4);
}

#[test]
fn replicas_are_added_and_removed_at_runtime() {
    let (mut w, helpers, l, client, key) = replicated(Tune::default());
    let at_r = w.connect_test(R, Listener::Client);
    assert_eq!(history_len(&ask(&mut w, at_r, 1, history(key))), 1);
    // Removed: the engine drops its copy and its reads go elsewhere.
    assert_eq!(change(&mut w, helpers[l], &[]), Ok(()));
    assert!(w.run_until(5_000, |w| w.nodes[R].group_status(GROUP).is_none_or(|s| !s.applies)), "copy kept: {}", w.describe());
    assert!(not_leader(&ask(&mut w, at_r, 2, history(key))));
    // Added back: it applies again and answers with the newest write.
    assert!(matches!(ask(&mut w, client, 2, send(key, 2)), KvReply::Done { .. }));
    w.control(helpers[R], &ToEngine::Admin(as_replica()));
    assert_eq!(change(&mut w, helpers[l], &[nid(4)]), Ok(()));
    assert!(w.run_until(10_000, |w| applies(w, R)), "no copy after re-adding: {}", w.describe());
    assert_eq!(history_len(&ask(&mut w, at_r, 3, history(key))), 2);
}

/// A replica cut off while it is removed never learns of it (the leader
/// stops speaking to it): once no leader spoke for `REPLICA_SILENT_MS` it
/// drops its copy, and builds none while none speaks. One that is still a
/// member gets its copy back when the leader speaks again.
#[test]
fn a_replica_removed_while_cut_off_drops_its_copy() {
    let (mut w, helpers, l, _client, _key) = replicated(Tune::default());
    let copy = |w: &World| w.nodes[R].group_status(GROUP).is_some_and(|s| s.applies);
    w.cut = Some(R);
    assert_eq!(change(&mut w, helpers[l], &[]), Ok(()));
    w.run_until(20_000, |_| false);
    assert!(copy(&w), "dropped before the silence was long enough: {}", w.describe());
    assert!(w.run_until(15_000, |w| !copy(w)), "copy kept: {}", w.describe());
    let built = |w: &World| w.nodes[R].groups.get(&GROUP).map(|g| g.copy_built_at());
    let last = built(&w);
    w.cut = None;
    w.run_until(70_000, |_| false);
    assert!(!copy(&w) && built(&w) == last, "built again for a group it left: {}", w.describe());
    // Still a member and cut off as long: back once the leader speaks.
    let (mut w, _helpers, _l, _client, _key) = replicated(Tune::default());
    w.cut = Some(R);
    assert!(w.run_until(35_000, |w| !copy(w)), "copy kept: {}", w.describe());
    w.cut = None;
    assert!(w.run_until(70_000, |w| copy(w) && applies(w, R)), "never built again: {}", w.describe());
}

#[test]
fn a_restarted_replica_builds_its_copy_again() {
    let (mut w, helpers, _l, client, key) = replicated(Tune::default());
    w.restart(R, EngineConfig { read_only: true, ..config(4) });
    let _ = helpers;
    let h = w.connect_test(R, Listener::Control);
    for (j, addr) in w.addrs.clone().into_iter().enumerate() {
        if j != R {
            w.control(h, &ToEngine::PeerAddr { node: nid(j as u64 + 1), addr });
        }
    }
    let all: Vec<(VShardId, GroupId, MapEpoch)> = (0..VSHARDS as u16).map(|v| (VShardId(v), GROUP, MapEpoch(1))).collect();
    w.control(h, &ToEngine::Map { dc: DcId(1), epoch: MapEpoch(1), entries: all });
    assert!(matches!(ask(&mut w, client, 2, send(key, 2)), KvReply::Done { .. }));
    assert!(w.run_until(10_000, |w| applies(w, R)), "no copy after the restart: {}", w.describe());
    let at_r = w.connect_test(R, Listener::Client);
    assert_eq!(history_len(&ask(&mut w, at_r, 1, history(key))), 2);
}

#[test]
fn the_trim_never_waits_for_a_replica_and_one_behind_it_catches_up_from_a_snapshot() {
    let tune = Tune { slice_ms: 200, snapshot_interval_ms: 1_000, ..Tune::default() };
    let (mut w, helpers, l, client, key) = replicated(tune);
    let at_r = w.connect_test(R, Listener::Client);
    let replica_last = w.nodes[R].group_status(GROUP).map(|s| s.commit).expect("status");
    w.cut = Some(R);
    // Writes and verified snapshots go on: the voters trim past everything
    // the replica has.
    let snaps = |w: &World| -> BTreeMap<u64, Vec<u8>> {
        w.disks[l]
            .files
            .iter()
            .filter_map(|(p, b)| Some((p.strip_prefix("snap/1/")?.strip_suffix(".snap")?.parse().ok()?, b.clone())))
            .collect()
    };
    let serve_all = |w: &mut World| {
        let stored = snaps(w);
        for (i, h) in helpers.iter().enumerate() {
            serve(w, i, *h, true, &stored, l);
        }
    };
    let n = 40;
    for k in 2..n {
        assert!(matches!(ask(&mut w, client, k, send(key, k)), KvReply::Done { .. }));
        serve_all(&mut w);
    }
    assert!(w.run_until(30_000, |w| {
        serve_all(w);
        w.nodes[l].group_status(GROUP).is_some_and(|s| s.first_index > replica_last)
    }), "the leader never trimmed past the replica: {:?}", w.nodes[l].group_status(GROUP));
    w.cut = None;
    assert!(w.run_until(20_000, |w| {
        serve_all(w);
        applies(w, R)
    }), "never caught up: {}", w.describe());
    assert_eq!(history_len(&ask(&mut w, at_r, 1, history(key))), n as usize - 1);
}

/// With periodic log syncs a copy's warm segments wait until a quorum of
/// voters holds what they cover, as the leader tells it: a replica gets
/// the leader's marks too, so its segments keep landing, the same as the
/// leader's.
#[test]
fn a_replica_with_periodic_syncs_writes_the_leaders_warm_segments() {
    let tune = Tune { slice_ms: 200, snapshot_interval_ms: 1_000, ..Tune::default() };
    let (mut w, helpers, l, client, key) = replicated_with(tune, false);
    let none = BTreeMap::new();
    let serve_all = |w: &mut World| {
        for (i, h) in helpers.iter().enumerate() {
            serve(w, i, *h, true, &none, l);
        }
    };
    for n in 2..90 {
        assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }));
        if n % 10 == 0 {
            w.run_until(3_000, |w| {
                serve_all(w);
                false
            });
        }
    }
    let warm = |w: &World, i: usize| -> Vec<(String, usize)> {
        w.disks[i].files.iter().filter(|(p, _)| p.starts_with("warm/1/")).map(|(p, b)| (p.clone(), b.len())).collect()
    };
    assert!(w.run_until(10_000, |w| {
        serve_all(w);
        warm(w, l).len() > 2 && warm(w, R) == warm(w, l)
    }), "warm segments: leader {:?} replica {:?}", warm(&w, l), warm(&w, R));
    let at_r = w.connect_test(R, Listener::Client);
    assert_eq!(history_len(&ask(&mut w, at_r, 1, history(key))), 89);
}

/// The commit index of the group's leader `l`.
fn commit_at(w: &World, l: usize) -> u64 {
    w.nodes[l].group_status(GROUP).map_or(0, |s| s.commit.0)
}

/// Appends to a replica wait for the replica flush: with
/// `Tune::replica_flush_ms` 0 a write acked by the voters is in the
/// replica's log at once; with 100 ms only once its flush timer fired.
#[test]
fn a_replica_gets_the_leaders_appends_at_the_replica_flush() {
    for flush_ms in [0, 100] {
        let (mut w, _helpers, l, client, key) = replicated(Tune { replica_flush_ms: flush_ms, ..Tune::default() });
        assert!(matches!(ask(&mut w, client, 2, send(key, 2)), KvReply::Done { .. }));
        let index = commit_at(&w, l);
        let acked = w.now;
        let has = |w: &World| w.nodes[R].groups.get(&GROUP).and_then(|g| g.last_index()).is_some_and(|last| last >= index);
        assert!(w.quiesce());
        assert_eq!(has(&w), flush_ms == 0, "flush {flush_ms} ms: in the replica's log at the ack");
        assert!(w.run_until(flush_ms + 1, |w| has(w)), "flush {flush_ms} ms: {}", w.describe());
        assert!(w.now.since(acked) <= flush_ms * 1_000_000, "{:?} after the ack", w.now.since(acked));
    }
}

/// A read on a replica does not wait for the replica flush: the leader's
/// answer to its read index sends the held appends with it.
#[test]
fn a_read_on_a_replica_does_not_wait_for_the_replica_flush() {
    let (mut w, _helpers, _l, client, key) = replicated(Tune { replica_flush_ms: 100, ..Tune::default() });
    let at_r = w.connect_test(R, Listener::Client);
    for n in 2..=4 {
        assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }));
        let acked = w.now;
        assert_eq!(history_len(&ask(&mut w, at_r, n, history(key))), n as usize);
        assert!(w.now.since(acked) < 50 * 1_000_000, "the read waited {:?} ns", w.now.since(acked));
    }
    assert_eq!(replica_reads(&mut w, R), 3);
}

/// With periodic syncs the leader's `Follow` (the quorum-durable index
/// a replica writes warm segments up to) waits for the replica flush too.
#[test]
fn the_leaders_follow_reaches_a_replica_at_the_replica_flush() {
    let (mut w, _helpers, l, client, key) = replicated_with(Tune { replica_flush_ms: 100, ..Tune::default() }, false);
    assert!(matches!(ask(&mut w, client, 2, send(key, 2)), KvReply::Done { .. }));
    let index = commit_at(&w, l);
    let sent = |w: &World| w.nodes[l].groups.get(&GROUP).and_then(|g| g.leader_side()).and_then(|s| s.follow_sent_durable()).unwrap_or(0);
    let told = |w: &World| w.nodes[R].groups.get(&GROUP).and_then(|g| g.copy_quorum_mark()).unwrap_or(0);
    assert!(w.run_until(1_000, |w| sent(w) >= index), "the leader never sent it: {}", sent(&w));
    assert!(w.quiesce());
    assert!(told(&w) < index, "told at once: {} of {index}", told(&w));
    assert!(w.run_until(1_000, |w| told(w) >= index), "never told: {}", told(&w));
}

/// Only voters report their durable index to the leader (the
/// quorum-durable index counts voters only): a replica sends none.
#[test]
fn a_replica_never_reports_its_durable_index() {
    let (mut w, _helpers, l, client, key) = replicated_with(Tune::default(), false);
    for n in 2..=4 {
        assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }));
    }
    let reported = |w: &World, id: u64| w.nodes[l].groups.get(&GROUP).and_then(|g| g.leader_side()).and_then(|s| s.durable_reported(nid(id)));
    let voters: Vec<u64> = (1..=3).filter(|i| *i != l as u64 + 1).collect();
    assert!(w.run_until(1_000, |w| voters.iter().all(|v| reported(w, *v).is_some())), "the voters never reported");
    w.run_until(200, |_| false);
    assert!(applies(&w, R));
    assert_eq!(reported(&w, 4), None, "the replica reported");
}

#[test]
fn a_read_only_engine_refuses_to_be_a_voter() {
    let (mut w, helpers, _l, _client, _key) = replicated(Tune::default());
    let other = GroupId(2);
    let create = Admin::CreateGroup { group: other, voters: vec![nid(1), nid(2), nid(4)], learners: vec![] };
    let r = answer(&mut w, helpers[R], create);
    assert!(matches!(&r, Err(AdminError::Refused(why)) if why.contains("read-only")), "{r:?}");
    assert!(!w.nodes[R].groups.contains_key(&other));
}

#[test]
fn the_replicas_setting_goes_through_the_log_and_shows_in_the_leaders_status() {
    let (mut w, helpers, l, _client, _key) = replicated(Tune::default());
    assert_eq!(answer(&mut w, helpers[l], Admin::SetReplicas { group: GROUP, count: 2 }), Ok(()));
    assert_eq!(w.nodes[l].group_status(GROUP).map(|s| s.replicas), Some(2));
    // The new leader after a transfer reports the same setting.
    let to = (l + 1) % 3;
    assert_eq!(answer(&mut w, helpers[l], Admin::TransferLeader { group: GROUP, to: nid(to as u64 + 1) }), Ok(()));
    assert!(w.run_until(10_000, |w| w.serving(to)), "transfer: {}", w.describe());
    assert!(w.run_until(5_000, |w| w.nodes[to].group_status(GROUP).is_some_and(|s| s.replicas == 2)), "setting lost: {}", w.describe());
}

/// The ReadAsk node `from` sends next to node `to`: taken off the queue
/// (the leader never sees it), with its context.
fn take_ask(w: &mut World, from: usize, to: usize) -> Option<u64> {
    let conn = w.peer_in_conn(to, from)?;
    let at = w.queue.iter().position(|(i, input)| {
        *i == to && matches!(input, Input::Received { conn: c, data } if *c == conn && asks_in(data).is_some())
    })?;
    let (_, input) = w.queue.remove(at)?;
    let Input::Received { data, .. } = input else { return None };
    asks_in(&data)
}

/// The context of a ReadAsk among the peer frames in `data`.
fn asks_in(data: &[u8]) -> Option<u64> {
    let mut frames = FrameReader::new(usize::MAX);
    frames.push(data);
    while let Ok(Some(f)) = frames.next_frame() {
        if let Ok(PeerFrame::<Kv>::ReadAsk { ctx, .. }) = from_bytes::<PeerFrame<Kv>>(&f) {
            return Some(ctx);
        }
    }
    None
}

/// A read of `key` on the replica: its client, and the number of the ask
/// for it to node `l`, which never arrives.
fn unanswered_read(w: &mut World, l: usize, key: Key) -> (u64, u64) {
    let at_r = w.connect_test(R, Listener::Client);
    w.send_test(at_r, &to_bytes(&crate::cluster_tests::ClientFrame::Request { id: 1, request: history(key) }));
    let mut ctx = None;
    assert!(w.run_until(1_000, |w| {
        ctx = ctx.or_else(|| take_ask(w, R, l));
        ctx.is_some()
    }), "no ReadAsk: {}", w.describe());
    (at_r, ctx.expect("ctx"))
}

/// What the replica tells client `at_r` once node `from` answered ask `ctx`
/// with `index` in `term`.
fn reply_after_answer(w: &mut World, at_r: u64, from: usize, ctx: u64, term: u64, index: u64) -> KvReply {
    let conn = w.peer_in_conn(R, from).expect("a link into the replica");
    let forged = PeerFrame::<Kv>::ReadAnswer { group: GROUP, ctx, term, index, time: plinth_core::LogTime(0) };
    let mut data = Vec::new();
    frame_into(&to_bytes(&forged), &mut data);
    w.queue.push_back((R, Input::Received { conn, data }));
    let mut got = None;
    assert!(w.run_until(5_000, |w| {
        got = client_replies(w, at_r).into_iter().find(|(i, _)| *i == 1).map(|(_, r)| r).or(got.take());
        got.is_some()
    }), "no reply: {}", w.describe());
    got.expect("reply")
}

/// A learner is never asked for its vote, so a replica can still be in an
/// old term when a leader that lost it answers: a read index counts only
/// from the leader it follows, in its term. A forged answer from the old
/// leader, or from the leader in another term, is ignored and the read
/// goes to the leader once its wait is over.
#[test]
fn a_replica_takes_a_read_index_only_from_its_leader_in_its_term() {
    let (mut w, helpers, old, _client, key) = replicated(Tune::default());
    // Leadership moves: the old leader still has a link into the replica.
    let l = (old + 1) % 3;
    assert_eq!(answer(&mut w, helpers[old], Admin::TransferLeader { group: GROUP, to: nid(l as u64 + 1) }), Ok(()));
    assert!(w.run_until(10_000, |w| w.serving(l) && applies(w, R)), "transfer: {}", w.describe());
    let term = w.nodes[R].group_status(GROUP).map(|s| s.term).expect("status");
    let index = w.nodes[R].group_status(GROUP).map(|s| s.commit).expect("status");
    for (from, term) in [(old, term), (l, term + 1)] {
        let (at_r, ctx) = unanswered_read(&mut w, l, key);
        let got = reply_after_answer(&mut w, at_r, from, ctx, term, index.0);
        assert!(not_leader(&got), "served on an answer from node {} in term {term}: {got:?}", from + 1);
    }
}

/// The leader keeps its frames for a replica that is down, its answers to
/// the asks of the process before too. They come once the new process
/// runs, and must confirm no read of its own: writes were acked since.
#[test]
fn an_answer_to_the_process_before_confirms_no_read() {
    let (mut w, _helpers, l, client, key) = replicated(Tune::default());
    let then = w.nodes[R].group_status(GROUP).expect("status");
    let before: Vec<u64> = (0..1_000).map(|_| unanswered_read(&mut w, l, key).1).collect();
    let cfg = w.nodes[R].cfg.clone();
    w.restart(R, cfg.clone());
    // As the runtime does: another seed for each process.
    w.nodes[R] = Node::new(cfg, 1 << 40);
    start_reader(&mut w);
    assert!(w.run_until(10_000, |w| applies(w, R) && w.nodes[R].group_leader_hint(GROUP) == Some(nid(l as u64 + 1))), "not back: {}", w.describe());
    for n in 2..=200 {
        // A write the replica misses, and a read there.
        w.cut = Some(R);
        assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }));
        w.cut = None;
        let (at_r, ctx) = unanswered_read(&mut w, l, key);
        if before.contains(&ctx) {
            let got = reply_after_answer(&mut w, at_r, l, ctx, then.term, then.commit.0);
            assert!(not_leader(&got), "{n} writes were acked, and an old answer to ask {ctx} showed {got:?}");
        }
    }
}

/// `Node::map_changed` must update a read replica's `map_epoch` and `owned`
/// set on `ToEngine::Map` and `ToEngine::MapChanges`, not leave it stuck on
/// its initial map.
#[test]
fn replica_updates_map_epoch_and_owned_on_map_and_map_changes() {
    let (mut w, helpers, _l, _client, active) = replicated(Tune::default());
    let mut other_keys = (0..1_000).map(key).filter(|k| k.vshard() != active.vshard());
    let k_stay = other_keys.next().expect("stay vshard");
    let k_move = other_keys.find(|k| k.vshard() != k_stay.vshard()).expect("move vshard");
    let other_group = GroupId(2);
    let at_r = w.connect_test(R, Listener::Client);

    let entries_2: Vec<(VShardId, GroupId, MapEpoch)> = (0..VSHARDS as u16)
        .map(|v| {
            let vs = VShardId(v);
            let g = if vs == k_move.vshard() { other_group } else { GROUP };
            (vs, g, MapEpoch(2))
        })
        .collect();
    w.control(helpers[R], &ToEngine::Map { dc: DcId(1), epoch: MapEpoch(2), entries: entries_2 });
    assert!(w.quiesce());

    assert_eq!(
        ask(&mut w, at_r, 1, history(k_stay)),
        KvReply::Err(CoreError::Moved { epoch: MapEpoch(2) }),
        "replica must report updated map_epoch after ToEngine::Map"
    );
    let st = w.nodes[R].groups.get(&GROUP).and_then(|g| g.follower_side()).expect("replica copy").state();
    assert_eq!(st.sh.map_epoch, MapEpoch(2));
    assert!(!st.sh.owned.contains(&k_move.vshard()), "vshard moved out must leave replica owned set");

    w.control(helpers[R], &ToEngine::MapChanges { dc: DcId(1), epoch: MapEpoch(3), entries: vec![(k_move.vshard(), GROUP, MapEpoch(3))] });
    assert!(w.quiesce());

    assert_eq!(
        ask(&mut w, at_r, 2, history(k_move)),
        KvReply::Err(CoreError::Moved { epoch: MapEpoch(3) }),
        "replica must report updated map_epoch after ToEngine::MapChanges"
    );
    let st = w.nodes[R].groups.get(&GROUP).and_then(|g| g.follower_side()).expect("replica copy").state();
    assert_eq!(st.sh.map_epoch, MapEpoch(3));
    assert!(st.sh.owned.contains(&k_move.vshard()), "vshard moved in must enter replica owned set");
}
