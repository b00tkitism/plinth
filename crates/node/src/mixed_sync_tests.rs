//! Members of one group whose engines sync their logs differently
//! (`EngineConfig::sync_on_commit`), as while the setting is changed one
//! server after the other.

use crate::cluster_tests::{activate, ask, history, second_group, send, World};
use crate::replica_tests::replicated_in;
use crate::testkit::*;
use plinth_core::config::{EngineConfig, Tune};
use plinth_core::control::{Admin, FromEngine, Role, ToEngine};
use plinth_core::io::{tag, Input, Listener, Token};
use plinth_core::{DcId, GroupId, Key, KeyAt, LogIndex, MapEpoch, MoveUnit};
use plinth_kvtest::{key, KvReply, KvRequest};
use plinth_wire::from_bytes;

const G2: GroupId = GroupId(2);

/// Slices and snapshots often enough for a test to see the log trimmed.
fn tune() -> Tune {
    Tune { slice_ms: 200, snapshot_interval_ms: 2_000, ..Tune::default() }
}

fn cfg(i: usize, sync_on_commit: bool) -> EngineConfig {
    EngineConfig { tune: tune(), sync_on_commit, ..config(i as u64 + 1) }
}

/// Every way three members can sync, the leader (node 1) first.
fn mixes() -> impl Iterator<Item = [bool; 3]> {
    (0..8).map(|n| [n & 1 == 0, n & 2 == 0, n & 4 == 0])
}

/// Three nodes that sync on commit or not (`sync`); node 1 leads `GROUP`.
fn led_by_node_1(sync: [bool; 3]) -> (World, Vec<u64>) {
    let (mut w, helpers) = created_cluster_on(World::with_config(3, |c| {
        let i = (0..3).find(|i| nid(*i as u64 + 1) == c.node).expect("a node");
        cfg(i, sync[i])
    }));
    assert!(w.run_until(20_000, |w| w.leader().is_some_and(|l| w.serving(l))), "{}", w.describe());
    for h in &helpers {
        w.control(*h, &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(1) }));
    }
    assert!(w.run_until(20_000, |w| w.leader() == Some(0) && w.serving(0)), "{sync:?}: {}", w.describe());
    (w, helpers)
}

/// Run until `cond`, storing every upload the engines ask for meanwhile.
fn run_storing(w: &mut World, helpers: &[u64], ms: u64, cond: impl Fn(&World) -> bool) -> bool {
    w.run_until(ms, |w| {
        for h in helpers {
            for frame in w.take_frames(*h) {
                if let Ok(FromEngine::Upload { group, object, .. }) = from_bytes::<FromEngine>(&frame) {
                    w.control(*h, &ToEngine::Verified { group, object, dc: DcId(1) });
                }
            }
        }
        cond(w)
    })
}

fn balance(w: &mut World, client: u64, id: u64, of: Key) -> u64 {
    match ask(w, client, id, history(of)) {
        KvReply::Value { balance, .. } => balance,
        other => panic!("{other:?}"),
    }
}

fn first_index(w: &World, i: usize) -> LogIndex {
    w.nodes[i].group_status(GROUP).expect("a member").first_index
}

/// Whatever waits for a quorum's disks goes on in every mix: a step is
/// answered, a delivery reaches another group, the log is trimmed.
#[test]
fn a_group_whose_members_sync_differently_holds_nothing_back_for_ever() {
    for sync in mixes() {
        let (mut w, helpers) = led_by_node_1(sync);
        let (from, to) = (key(42), key(43));
        activate(&mut w, helpers[0], from);
        let l2 = second_group(&mut w, &helpers, G2);
        for h in &helpers {
            for group in [GROUP, G2] {
                w.control(*h, &ToEngine::Members { dc: DcId(1), group, voters: (1..=3).map(nid).collect() });
            }
            w.control(*h, &ToEngine::MapChanges { dc: DcId(1), epoch: MapEpoch(2), entries: vec![(to.vshard(), G2, MapEpoch(2))] });
        }
        let give = Admin::Activate { group: G2, unit: MoveUnit::VShard(to.vshard()), epoch: 2 };
        w.control(helpers[l2], &ToEngine::Admin(give.clone()));
        assert!(w.run_until(10_000, |w| admin_results(w, helpers[l2]).contains(&(give.clone(), Ok(())))), "{sync:?}: {}", w.describe());

        let (client, client2) = (w.connect_test(0, Listener::Client), w.connect_test(l2, Listener::Client));
        assert!(matches!(ask(&mut w, client, 1, send(from, 1)), KvReply::Done { .. }));
        assert!(matches!(ask(&mut w, client2, 1, send(to, 1)), KvReply::Done { .. }));
        let before = balance(&mut w, client2, 2, to);
        let transfer = KvRequest::Transfer { from, to: KeyAt { key: to, dc: DcId(1) }, amount: 1 };
        assert!(matches!(ask(&mut w, client, 2, transfer), KvReply::Done { .. }));
        w.run_until(2_000, |_| false);
        assert_eq!(balance(&mut w, client2, 3, to), before + 1, "{sync:?}: not delivered");
        assert!(run_storing(&mut w, &helpers, 60_000, |w| first_index(w, 0).0 > 1), "{sync:?}: never trimmed: {}", w.describe());
    }
}

/// A read replica closes its segments whichever way it and the voters sync.
#[test]
fn a_replica_that_syncs_otherwise_than_the_voters_closes_its_segments() {
    for replica in [true, false] {
        let (mut w, helpers, l, _, _) = replicated_in(tune(), move |node| if node == nid(4) { replica } else { !replica });
        assert!(run_storing(&mut w, &helpers, 60_000, |w| first_index(w, l).0 > 1), "never trimmed: {}", w.describe());
        let segments = |w: &World, i: usize| w.disks[i].files.iter().filter(|(p, _)| p.starts_with("warm/")).map(|(p, b)| (p.clone(), b.clone())).collect::<Vec<_>>();
        let closed = segments(&w, l).into_iter().next().expect("a segment");
        assert!(w.run_until(5_000, |w| segments(w, 3).contains(&closed)), "replica syncs on commit: {replica}: not closed");
    }
}

/// A step for node 1, the leader, and whether it is answered within `ms`.
fn asked(w: &mut World, helper: u64, vshard_of: u64) -> Admin {
    let step = Admin::Activate { group: GROUP, unit: MoveUnit::VShard(key(vshard_of).vshard()), epoch: 1 };
    w.control(helper, &ToEngine::Admin(step.clone()));
    step
}

fn answered(w: &mut World, helper: u64, step: &Admin, ms: u64) -> bool {
    w.run_until(ms, |w| admin_results(w, helper).contains(&(step.clone(), Ok(()))))
}

/// A leader that syncs on commit says a step is done only once a quorum
/// holds it on disk: its followers may not.
#[test]
fn a_leader_that_syncs_waits_for_the_disks_of_followers_that_do_not() {
    let (mut w, helpers) = led_by_node_1([true, false, false]);
    w.hold_syncfs = vec![1, 2];
    let step = asked(&mut w, helpers[0], 42);
    assert!(!answered(&mut w, helpers[0], &step, 1_000), "only its own disk holds it");
    w.land_held_syncfs();
    assert!(answered(&mut w, helpers[0], &step, 1_000), "{}", w.describe());
}

/// The followers change their setting while node 1 leads on: from then on
/// it waits for their disks. Changed back, they say once that all of their
/// log is on disk, so nothing waits for a write that may never come.
#[test]
fn a_leader_goes_by_what_its_followers_do_now() {
    let (mut w, helpers) = led_by_node_1([true; 3]);
    let step = asked(&mut w, helpers[0], 42);
    assert!(answered(&mut w, helpers[0], &step, 1_000));
    for i in [1, 2] {
        restart_member(&mut w, i, cfg(i, false));
    }
    w.hold_syncfs = vec![1, 2];
    let step = asked(&mut w, helpers[0], 43);
    assert!(!answered(&mut w, helpers[0], &step, 1_000), "only its own disk holds it");
    w.hold_syncfs.clear();
    w.held_syncfs.clear();
    restart_member(&mut w, 1, cfg(1, true));
    assert!(answered(&mut w, helpers[0], &step, 2_000), "{}", w.describe());
    assert_eq!(w.leader(), Some(0), "it led all the time");
}

/// Restart node `i` with `cfg` and wait until it has all the leader has.
fn restart_member(w: &mut World, i: usize, cfg: EngineConfig) {
    crate::cluster_tests::restart_member_with(w, i, cfg);
    let commit = |w: &World, i: usize| w.nodes[i].group_status(GROUP).map(|s| s.commit);
    let target = commit(w, 0);
    assert!(w.run_until(1_000, |w| commit(w, i) >= target), "{}", w.describe());
}

/// A member lost writes in a power loss. The leader sends them again, and it
/// is gone once more while they go to its log, of which any part may stay. If
/// they are not in it, it must not say that it was whole: the member would
/// vote in full without them.
#[test]
fn a_member_gone_before_its_lost_writes_are_in_its_log_is_guarded_again() {
    const SECTOR: usize = 512;
    // It syncs on commit now, and the machine fails; or its process ends.
    for (sync, boot_id) in [(true, 3), (false, 2)] {
        let (mut w, helpers) = led_by_node_1([false; 3]);
        activate(&mut w, helpers[0], key(42));
        let client = w.connect_test(0, Listener::Client);
        w.run_until(1_000, |_| false);
        let left = w.disks[1].files.clone();
        for n in 1..=100 {
            assert!(matches!(ask(&mut w, client, n, send(key(42), n)), KvReply::Done { .. }));
        }
        crate::cluster_tests::restart_member_with(&mut w, 1, EngineConfig { boot_id: 2, ..cfg(1, sync) });
        w.disks[1].files = left;
        let raft = |w: &World| w.nodes[1].groups.get(&GROUP).and_then(|g| g.raft()).map(|r| (r.lost_tail, r.raft_log.last_index()));
        assert!(w.run_until(1_000, |w| raft(w).is_some_and(|(guarded, _)| guarded)), "{}", w.describe());
        // A tick ends the turn that brings the writes.
        assert!(w.run_until(1_000, |w| raft(w).is_some_and(|(guarded, _)| !guarded)), "{}", w.describe());
        let (_, whole) = raft(&w).expect("it runs");
        let token = Token { tag: tag::TIMER, group: 0, seq: w.nodes[1].tick_seq.expect("armed") };
        w.queue.push_front((1, Input::Timer { token }));
        let before = w.disks[1].files.clone();
        w.run_until(100, |_| false);
        let after = w.disks[1].files.clone();
        let (path, log) = after.iter().find(|(p, _)| p.contains("log/1/")).expect("its log");
        let mut old = before[path].clone();
        old.resize(log.len(), 0);
        let first = (0..log.len()).find(|i| old[*i] != log[*i]).expect("written");
        w.cut = Some(1);
        for end in (first..log.len()).step_by(SECTOR).map(|at| at.next_multiple_of(SECTOR).min(log.len())) {
            w.restart(1, EngineConfig { boot_id, ..cfg(1, sync) });
            w.disks[1].files = before.clone();
            w.disks[1].files.insert(path.clone(), [&log[..end], &old[end..]].concat());
            assert!(w.run_until(1_000, |w| raft(w).is_some()), "{}", w.describe());
            let (guarded, last) = raft(&w).expect("it runs");
            assert!(guarded || last >= whole, "synced {sync}, {end} of {}: {last} of {whole} entries and no guard", log.len());
        }
    }
}

/// The setting changes with the restart after a power loss. What the new
/// one is says nothing of what the loss took: the two members that lack an
/// acknowledged write wait for the one whose disk has it.
#[test]
fn a_power_loss_before_the_change_to_sync_on_commit_loses_no_write_that_a_disk_has() {
    for now in [[true, true], [true, false], [false, true]] {
        let (mut w, helpers) = led_by_node_1([false; 3]);
        activate(&mut w, helpers[0], key(42));
        let client = w.connect_test(0, Listener::Client);
        assert!(matches!(ask(&mut w, client, 1, send(key(42), 1)), KvReply::Done { .. }));
        w.run_until(1_000, |_| false);
        // All of it is synced; the next write is not.
        let left = [1, 2].map(|i| w.disks[i].files.clone());
        assert!(matches!(ask(&mut w, client, 2, send(key(42), 2)), KvReply::Done { .. }));
        w.frozen = Some(0);
        for (i, files) in [1, 2].into_iter().zip(left) {
            crate::cluster_tests::restart_member_with(&mut w, i, EngineConfig { boot_id: 2, ..cfg(i, now[i - 1]) });
            w.disks[i].files = files;
        }
        let led = |w: &World| [1, 2].iter().any(|i| w.nodes[*i].group_status(GROUP).is_some_and(|s| s.role == Role::Leader));
        assert!(!w.run_until(5_000, |w| led(w)), "{now:?}: led without the write: {}", w.describe());
        // The one that has the write restarts too, a little later.
        w.frozen = None;
        w.held.clear();
        let _ = crate::cluster_tests::restart_member_with(&mut w, 0, EngineConfig { boot_id: 2, ..cfg(0, true) });
        assert!(w.run_until(20_000, |w| w.leader().is_some_and(|l| w.serving(l))), "{now:?}: {}", w.describe());
        let l = w.leader().expect("a leader");
        let reader = w.connect_test(l, Listener::Client);
        let got = ask(&mut w, reader, 3, history(key(42)));
        assert!(matches!(got, KvReply::Value { value: 2, .. }), "{now:?}: {got:?}");
    }
}
