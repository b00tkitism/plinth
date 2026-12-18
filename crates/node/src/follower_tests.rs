//! Follower reads (`GroupTune::followers`, `Admin::SetFollowers`) in the
//! cluster harness: which reads a follower answers, which it sends to the
//! leader, and how its copy follows mode changes, restarts, lag and
//! snapshots.

use crate::cluster_tests::{activate, ask, history, history_len, send, World};
use crate::testkit::*;
use crate::NodeEngine;
use plinth_core::config::{FollowerApply, Tune};
use plinth_core::control::{Admin, AdminError, FromEngine, ToEngine};
use plinth_core::engine::CoreError;
use plinth_core::io::Listener;
use plinth_core::{DcId, GroupId, Key, MapEpoch, VShardId, VSHARDS};
use plinth_kvtest::{key, KvReply};
use plinth_wire::from_bytes;

/// A serving cluster with one write to key 7 through a client on the
/// leader. World, helpers, leader, its client, the key.
fn written(tune: Tune) -> (World, Vec<u64>, usize, u64, Key) {
    let (mut w, helpers, l) = serving_cluster_with::<plinth_kvtest::Kv>(tune);
    let key = key(7);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    assert!(matches!(ask(&mut w, client, 1, send(key, 1)), KvReply::Done { .. }));
    (w, helpers, l, client, key)
}

/// Ask the leader for follower setting `mode` and wait for its answer.
fn set_followers<E: NodeEngine>(w: &mut crate::testkit::World<E>, helper: u64, mode: FollowerApply) -> Result<(), AdminError> {
    let admin = Admin::SetFollowers { group: GROUP, mode };
    w.control(helper, &ToEngine::Admin(admin.clone()));
    let mut got = None;
    assert!(w.run_until(5_000, |w| {
        got = admin_results(w, helper).into_iter().find(|(a, _)| *a == admin).map(|(_, r)| r).or(got.take());
        got.is_some()
    }), "SetFollowers not answered: {}", w.describe());
    got.expect("answered")
}

/// True if node `i` keeps its own copy of the group's state and it has
/// applied everything the leader committed (it loaded and serves).
fn applies(w: &World, i: usize) -> bool {
    let commit = (0..3).filter_map(|j| w.nodes[j].group_status(GROUP)).map(|s| s.commit).max();
    w.nodes[i].group_status(GROUP).is_some_and(|s| s.applies && Some(s.applied) >= commit)
}

/// True if node `i` keeps no copy of the group's state.
fn log_only(w: &World, i: usize) -> bool {
    w.nodes[i].group_status(GROUP).is_some_and(|s| !s.applies)
}

/// The two followers of leader `l`.
fn followers(l: usize) -> [usize; 2] {
    [(l + 1) % 3, (l + 2) % 3]
}

/// Follower reads node `i` answered so far (and forget them).
fn follower_reads(w: &mut World, i: usize) -> u64 {
    w.nodes[i].groups.get_mut(&GROUP).map_or(0, |g| g.take_stats().follower_reads)
}

fn not_leader(r: &KvReply) -> Option<Option<plinth_core::NodeId>> {
    match r {
        KvReply::Err(CoreError::NotLeader { hint }) => Some(*hint),
        _ => None,
    }
}

#[test]
fn a_follower_that_keeps_the_log_only_sends_reads_to_the_leader() {
    let (mut w, _helpers, l, _client, key) = written(Tune::default());
    let f = followers(l)[0];
    let at_f = w.connect_test(f, Listener::Client);
    let r = ask(&mut w, at_f, 1, history(key));
    assert_eq!(not_leader(&r), Some(Some(nid(l as u64 + 1))), "{r:?}");
    assert!(log_only(&w, f));
}

#[test]
fn a_full_follower_answers_a_read_after_a_write_acked_by_the_leader() {
    let (mut w, helpers, l, client, key) = written(Tune::default());
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Full), Ok(()));
    assert!(w.run_until(5_000, |w| followers(l).iter().all(|f| applies(w, *f))), "no copies: {}", w.describe());
    for (n, f) in followers(l).into_iter().enumerate() {
        let at_f = w.connect_test(f, Listener::Client);
        let version = n as u64 + 2;
        // Acked by the leader, then read at once on a follower: the read
        // waits for the leader's read index, so it sees the write.
        assert!(matches!(ask(&mut w, client, 10 + version, send(key, version)), KvReply::Done { .. }));
        assert_eq!(history_len(&ask(&mut w, at_f, 1, history(key))), version as usize, "follower {f}");
        assert_eq!(follower_reads(&mut w, f), 1);
    }
}

#[test]
fn a_spare_follower_applies_only_in_spare_time_and_refuses_reads_while_it_lags() {
    let (mut w, helpers, l, client, key) = written(Tune::default());
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Spare), Ok(()));
    assert!(w.run_until(5_000, |w| followers(l).iter().all(|f| applies(w, *f))), "no copies: {}", w.describe());
    let f = followers(l)[0];
    let at_f = w.connect_test(f, Listener::Client);
    assert_eq!(history_len(&ask(&mut w, at_f, 1, history(key))), 1, "caught up with spare time");

    // Peak load: no spare time. Writes go on; the copy stays behind.
    w.no_spare_time = true;
    let applied = w.nodes[f].group_status(GROUP).map(|s| s.applied);
    for n in 2..=4 {
        assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }));
    }
    w.run_until(1_000, |_| false);
    assert_eq!(w.nodes[f].group_status(GROUP).map(|s| s.applied), applied, "applied only with spare time");
    // A read it cannot answer in time goes to the leader.
    let r = ask(&mut w, at_f, 2, history(key));
    assert_eq!(not_leader(&r), Some(Some(nid(l as u64 + 1))), "{r:?}");

    // Below peak it catches up and answers again.
    w.no_spare_time = false;
    let before = w.idles[f];
    assert!(w.run_until(1_000, |w| applies(w, f)), "never caught up: {}", w.describe());
    assert!(w.idles[f] > before, "it caught up in spare time");
    assert_eq!(history_len(&ask(&mut w, at_f, 3, history(key))), 4);
}

#[test]
fn a_follower_read_the_leader_never_answers_goes_to_the_leader_in_time() {
    let (mut w, helpers, l, _client, key) = written(Tune::default());
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Full), Ok(()));
    assert!(w.run_until(5_000, |w| followers(l).iter().all(|f| applies(w, *f))), "no copies: {}", w.describe());
    let f = followers(l)[0];
    let at_f = w.connect_test(f, Listener::Client);
    assert_eq!(history_len(&ask(&mut w, at_f, 1, history(key))), 1);
    // The leader is cut off: no read index comes back.
    w.cut = Some(l);
    let start = w.now;
    let r = ask(&mut w, at_f, 2, history(key));
    assert!(not_leader(&r).is_some(), "{r:?}");
    assert!(w.now.since(start) <= 2_000_000_000, "refused after {} ns", w.now.since(start));
}

#[test]
fn modes_switch_both_ways_at_runtime() {
    let (mut w, helpers, l, _client, key) = written(Tune::default());
    let f = followers(l)[1];
    let at_f = w.connect_test(f, Listener::Client);
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Full), Ok(()));
    assert!(w.run_until(5_000, |w| applies(w, f)), "no copy: {}", w.describe());
    assert_eq!(history_len(&ask(&mut w, at_f, 1, history(key))), 1);

    // Off: the copy applies the switch itself and is dropped.
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Off), Ok(()));
    assert!(w.run_until(5_000, |w| log_only(w, f)), "copy kept: {}", w.describe());
    assert!(not_leader(&ask(&mut w, at_f, 2, history(key))).is_some());

    // Spare, then full: built again, then kept as it is.
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Spare), Ok(()));
    assert!(w.run_until(5_000, |w| applies(w, f)), "no copy: {}", w.describe());
    assert_eq!(history_len(&ask(&mut w, at_f, 3, history(key))), 1);
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Full), Ok(()));
    w.no_spare_time = true;
    let client = w.connect_test(l, Listener::Client);
    assert!(matches!(ask(&mut w, client, 9, send(key, 2)), KvReply::Done { .. }));
    assert_eq!(history_len(&ask(&mut w, at_f, 4, history(key))), 2, "full applies without spare time");
}

#[test]
fn a_restarted_follower_builds_its_copy_again_once_the_leader_tells_it() {
    let (mut w, helpers, l, client, key) = written(Tune::default());
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Full), Ok(()));
    let f = followers(l)[0];
    assert!(w.run_until(5_000, |w| applies(w, f)), "no copy: {}", w.describe());
    w.restart(f, config(f as u64 + 1));
    let h = w.connect_test(f, Listener::Control);
    for (j, addr) in w.addrs.clone().into_iter().enumerate() {
        if j != f {
            w.control(h, &ToEngine::PeerAddr { node: nid(j as u64 + 1), addr });
        }
    }
    let all: Vec<(VShardId, GroupId, MapEpoch)> = (0..VSHARDS as u16).map(|v| (VShardId(v), GROUP, MapEpoch(1))).collect();
    w.control(h, &ToEngine::Map { dc: DcId(1), epoch: MapEpoch(1), entries: all });
    assert!(matches!(ask(&mut w, client, 2, send(key, 2)), KvReply::Done { .. }));
    assert!(w.run_until(10_000, |w| applies(w, f)), "no copy after the restart: {}", w.describe());
    let at_f = w.connect_test(f, Listener::Client);
    assert_eq!(history_len(&ask(&mut w, at_f, 1, history(key))), 2);
}

#[test]
fn a_follower_copy_writes_no_snapshot_and_uploads_nothing() {
    let tune = Tune { snapshot_interval_ms: 1_000, ..Tune::default() };
    let (mut w, helpers, l, client, key) = written(tune);
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Full), Ok(()));
    assert!(w.run_until(5_000, |w| followers(l).iter().all(|f| applies(w, *f))), "no copies: {}", w.describe());
    for f in followers(l) {
        w.take_frames(helpers[f]);
    }
    for n in 2..=20 {
        assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }));
        w.run_until(200, |_| false);
    }
    for f in followers(l) {
        let uploads = w.take_frames(helpers[f]).iter().filter(|b| matches!(from_bytes::<FromEngine>(b), Ok(FromEngine::Upload { .. }))).count();
        assert_eq!(uploads, 0, "follower {f} uploaded");
        assert!(applies(&w, f));
    }
    let snaps = w.disks[followers(l)[0]].files.keys().filter(|p| p.starts_with("snap/")).count();
    assert_eq!(snaps, 0, "a follower copy writes no snapshot");
}

#[test]
fn a_spare_copy_too_far_behind_is_dropped_when_a_trim_needs_its_log() {
    let tune = Tune { slice_ms: 200, snapshot_interval_ms: 1_000, follower_lag_bytes: 1, ..Tune::default() };
    let (mut w, helpers, l, client, key) = written(tune);
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Spare), Ok(()));
    let none = Default::default();
    assert!(w.run_until(10_000, |w| {
        for (i, h) in helpers.iter().enumerate() {
            serve(w, i, *h, true, &none, l);
        }
        followers(l).iter().all(|f| applies(w, *f))
    }), "no copies: {}", w.describe());
    w.no_spare_time = true;
    let first = |w: &World, i: usize| w.nodes[i].group_status(GROUP).map_or(0, |s| s.first_index.0);
    let f = followers(l)[0];
    let trimmed_from = first(&w, f);
    for n in 2..40 {
        assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }));
        serve(&mut w, l, helpers[l], true, &none, l);
    }
    assert!(w.run_until(30_000, |w| {
        serve(w, l, helpers[l], true, &none, l);
        first(w, f) > trimmed_from
    }), "no trim on the follower: {}", w.describe());
    assert!(log_only(&w, f), "the lagging copy was dropped, not the trim held up");
    // A new copy is started after a wait (it loads from the stored chain).
    w.no_spare_time = false;
    assert!(w.run_until(10_000, |w| w.nodes[f].group_status(GROUP).is_some_and(|s| s.applies)), "never rebuilt: {}", w.describe());
}

#[test]
fn followers_of_an_engine_with_evicting_units_keep_the_log_only() {
    let (mut w, helpers, l) = serving_cluster::<plinth_kvtest::KvCache>();
    let r = set_followers(&mut w, helpers[l], FollowerApply::Spare);
    assert!(r.is_err(), "{r:?}");
}

/// Read `key` through `at_f` (a client on a follower), step the world
/// until it is answered, and say whether leader `l` had a ReadIndex round
/// out on the way.
fn read_on_follower_saw_round(w: &mut World, l: usize, at_f: u64, id: u64, key: Key) -> (usize, bool) {
    w.send_test(at_f, &plinth_wire::to_bytes(&crate::cluster_tests::ClientFrame::Request { id, request: history(key) }));
    let mut round = false;
    let mut len = None;
    for _ in 0..100_000 {
        if !w.step() {
            break;
        }
        round |= w.nodes[l].groups.get_mut(&GROUP).and_then(|g| g.leader_mut()).is_some_and(|ld| ld.rounds_out() > 0);
        if let Some(reply) = client_replies(w, at_f).into_iter().find(|(i, _)| *i == id).map(|(_, r)| r) {
            len = Some(history_len(&reply));
            break;
        }
    }
    (len.expect("the follower read was answered"), round)
}

#[test]
fn a_follower_read_inside_the_leaders_lease_takes_no_round_and_one_after_it_does() {
    let (mut w, helpers, l, client, key) = written(Tune::default());
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Full), Ok(()));
    let f = followers(l)[0];
    assert!(w.run_until(5_000, |w| applies(w, f)), "no copy: {}", w.describe());
    let at_f = w.connect_test(f, Listener::Client);

    // A read on the leader renews its lease: the follower's read index
    // comes from the lease, with no round.
    assert_eq!(history_len(&ask(&mut w, client, 2, history(key))), 1);
    let lease = w.nodes[l].groups.get_mut(&GROUP).and_then(|g| g.leader_mut()).map(|ld| ld.lease_until());
    assert!(lease.is_some_and(|at| at > w.now), "no lease");
    assert_eq!(read_on_follower_saw_round(&mut w, l, at_f, 3, key), (1, false), "inside the lease");

    // Nobody reads for a while: the lease lapses, and the next follower
    // read waits for a quorum round.
    w.run_until(5_000, |_| false);
    let lease = w.nodes[l].groups.get_mut(&GROUP).and_then(|g| g.leader_mut()).map(|ld| ld.lease_until());
    assert!(lease.is_some_and(|at| at <= w.now), "lease still held");
    assert_eq!(read_on_follower_saw_round(&mut w, l, at_f, 4, key), (1, true), "after the lease");
}
