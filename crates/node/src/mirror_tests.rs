//! What a member trims while its helper is behind with the group's
//! snapshots (`crate::mirror`), and the takeover that needs it.

use crate::cluster_tests::{activate, ask, history, history_len, send, World};
use crate::testkit::*;
use plinth_core::config::Tune;
use plinth_core::control::{Admin, DiskSpace, FromEngine, ToEngine};
use plinth_core::io::Listener;
use plinth_core::Key;
use plinth_kvtest::{key, KvReply};
use plinth_wire::from_bytes;
use std::collections::BTreeMap;

const WRITES: u64 = 40;

/// A group whose leader trimmed its log. Its followers heard of it, and
/// their helpers have copied nothing yet. World, helpers, leader, the key
/// that has `WRITES` writes, the leader's first log index.
fn trimmed_leader() -> (World, Vec<u64>, usize, Key, u64) {
    let tune = Tune { slice_ms: 200, snapshot_interval_ms: 1_000, ..Tune::default() };
    let (mut w, helpers, l) = serving_cluster_with::<plinth_kvtest::Kv>(tune);
    let key = key(7);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    let none = Default::default();
    for n in 1..=WRITES {
        assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }));
        serve(&mut w, l, helpers[l], true, &none, l);
    }
    assert!(w.run_until(30_000, |w| {
        serve(w, l, helpers[l], true, &none, l);
        first_index(w, l) > 1
    }), "the leader never trimmed: {}", w.describe());
    w.run_until(1_000, |_| false);
    let first = first_index(&w, l);
    (w, helpers, l, key, first)
}

fn first_index(w: &World, i: usize) -> u64 {
    w.nodes[i].group_status(GROUP).map_or(0, |s| s.first_index.0)
}

/// One machine ran the leader and the store, and lost its power: nobody
/// answers a fetch.
#[test]
fn a_follower_whose_helper_is_behind_takes_over_without_the_store() {
    let (mut w, helpers, l, key, _) = trimmed_leader();
    let o = (l + 1) % 3;
    w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(o as u64 + 1) }));
    assert!(w.run_until(10_000, |w| w.serving(o)), "no takeover: {}", w.describe());
    let client = w.connect_test(o, Listener::Client);
    assert_eq!(history_len(&ask(&mut w, client, 1, history(key))) as u64, WRITES);
}

#[test]
fn a_follower_trims_once_its_helper_has_the_snapshot() {
    let (mut w, helpers, l, key, first) = trimmed_leader();
    let o = (l + 1) % 3;
    assert_eq!(first_index(&w, o), 1, "the trim did not wait");
    mirror_snapshots(&mut w, o, helpers[o], l);
    assert!(w.run_until(1_000, |w| first_index(w, o) >= first), "no trim: {}", w.describe());
    // And it takes over from its own files.
    w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(o as u64 + 1) }));
    assert!(w.run_until(10_000, |w| w.serving(o)), "no takeover: {}", w.describe());
    let client = w.connect_test(o, Listener::Client);
    assert_eq!(history_len(&ask(&mut w, client, 1, history(key))) as u64, WRITES);
}

#[test]
fn a_follower_on_a_disk_that_fills_up_trims_at_once() {
    let (mut w, helpers, l, _, first) = trimmed_leader();
    let o = (l + 1) % 3;
    w.control(helpers[o], &ToEngine::DiskSpace(DiskSpace::Low));
    assert!(w.run_until(1_000, |w| first_index(w, o) >= first), "no trim: {}", w.describe());
}

/// A new leader with its whole log and no snapshot: the last leader's trims
/// wait until it has one, its helper's copy or one of its own that is stored.
/// Without, it could not start again while the store is away.
#[test]
fn a_new_leader_trims_once_it_has_a_snapshot() {
    for copied in [true, false] {
        let (mut w, helpers, l, key, first) = trimmed_leader();
        let o = (l + 1) % 3;
        w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(o as u64 + 1) }));
        assert!(w.run_until(10_000, |w| w.serving(o)), "no takeover: {}", w.describe());
        w.run_until(180_000, |_| false);
        assert_eq!(first_index(&w, o), 1, "trimmed without a snapshot");
        if copied {
            mirror_snapshots(&mut w, o, helpers[o], l);
            assert!(w.run_until(1_000, |w| first_index(w, o) >= first), "no trim: {}", w.describe());
        } else {
            assert!(w.run_until(30_000, |w| {
                serve(w, o, helpers[o], true, &BTreeMap::new(), o);
                first_index(w, o) >= first
            }), "no trim: {}", w.describe());
        }
        let client = w.connect_test(o, Listener::Client);
        assert_eq!(history_len(&ask(&mut w, client, 1, history(key))) as u64, WRITES);
    }
}

/// A group whose leader cannot load (`leader_without_a_snapshot`).
struct Stranded {
    w: World,
    helpers: Vec<u64>,
    /// The leader: it trimmed its log and has no snapshot.
    needs: usize,
    /// The other member: it has the old leader's files.
    has: usize,
    key: Key,
    /// The snapshots the store had.
    stored: BTreeMap<u64, Vec<u8>>,
}

/// The old leader is gone with the store, and a member without a snapshot
/// leads.
fn leader_without_a_snapshot() -> Stranded {
    let (mut w, helpers, l, key, first) = trimmed_leader();
    let (needs, has) = ((l + 1) % 3, (l + 2) % 3);
    mirror_snapshots(&mut w, has, helpers[has], l);
    w.control(helpers[needs], &ToEngine::DiskSpace(DiskSpace::Low));
    assert!(w.run_until(1_000, |w| first_index(w, needs) >= first && first_index(w, has) >= first), "no trim: {}", w.describe());
    w.control(helpers[needs], &ToEngine::DiskSpace(DiskSpace::Ok));
    let stored = snapshots_of(&w, l);
    w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(needs as u64 + 1) }));
    assert!(w.run_until(5_000, |w| w.leader() == Some(needs)), "no election: {}", w.describe());
    w.dead.insert(l);
    Stranded { w, helpers, needs, has, key, stored }
}

/// The snapshots on the disk of node `i`, by index.
fn snapshots_of(w: &World, i: usize) -> BTreeMap<u64, Vec<u8>> {
    let index = |path: &str| path.strip_prefix(&format!("snap/{}/", GROUP.0))?.strip_suffix(".snap")?.parse().ok();
    w.disks[i].files.iter().filter_map(|(path, b)| Some((index(path)?, b.clone()))).collect()
}

/// Stands in for the helper of node `i` while the store is away.
fn fail_fetches(w: &mut World, helper: u64) {
    for f in w.take_frames(helper) {
        if let Ok(FromEngine::Fetch { request, .. }) = from_bytes::<FromEngine>(&f) {
            w.control(helper, &ToEngine::Fetched { request, result: Err("the store is away".into()), covers: None });
        }
    }
}

#[test]
fn a_leader_that_cannot_load_hands_over_to_a_voter_that_can() {
    let Stranded { mut w, helpers, needs, has, key, .. } = leader_without_a_snapshot();
    assert!(w.run_until(15_000, |w| {
        fail_fetches(w, helpers[needs]);
        w.serving(has)
    }), "nobody serves: {}", w.describe());
    let client = w.connect_test(has, Listener::Client);
    assert_eq!(history_len(&ask(&mut w, client, 1, history(key))) as u64, WRITES);
}

/// A slow store is waited for, one that hangs is not.
#[test]
fn a_leader_whose_store_hangs_hands_over_after_a_minute() {
    let Stranded { mut w, needs, has, .. } = leader_without_a_snapshot();
    assert!(!w.run_until(50_000, |w| w.leader() != Some(needs)), "gave up on a slow store: {}", w.describe());
    assert!(w.run_until(30_000, |w| w.serving(has)), "nobody serves: {}", w.describe());
}

/// Neither member can load: both hold a damaged snapshot. Each finds out
/// when it leads, and no one hands over to it again: they do not pass the
/// leadership back and forth. The group serves as soon as the store is back.
#[test]
fn members_that_cannot_load_keep_the_leadership_where_it_is() {
    let Stranded { mut w, helpers, needs, has, key, stored } = leader_without_a_snapshot();
    for (_, bytes) in w.disks[has].files.iter_mut().filter(|(path, _)| path.ends_with(".snap")) {
        bytes.fill(0);
    }
    mirror_snapshots(&mut w, needs, helpers[needs], has);
    let (mut leader, mut changes) = (Some(needs), 0);
    w.run_until(120_000, |w| {
        fail_fetches(w, helpers[needs]);
        fail_fetches(w, helpers[has]);
        if w.leader().is_some() && w.leader() != leader {
            (leader, changes) = (w.leader(), changes + 1);
        }
        false
    });
    assert_eq!((leader, changes), (Some(has), 1), "{}", w.describe());
    assert!(w.run_until(10_000, |w| {
        serve(w, has, helpers[has], false, &stored, has);
        w.serving(has)
    }), "not loaded from the store: {}", w.describe());
    let client = w.connect_test(has, Listener::Client);
    assert_eq!(history_len(&ask(&mut w, client, 1, history(key))) as u64, WRITES);
}

/// The snapshots of node `from` on the disk of node `to`, without their side
/// parts.
fn copy_snapshots(w: &mut World, from: usize, to: usize) {
    for (index, bytes) in snapshots_of(w, from) {
        let path = format!("snap/{}/{index:020}.snap", GROUP.0);
        w.disks[to].make_parents(&path);
        w.disks[to].files.insert(path, bytes);
    }
}

/// The store is away, and the side part of the newest snapshot here is not:
/// the log, still whole, makes up for it.
#[test]
fn a_member_with_its_whole_log_loads_without_a_side_part() {
    let (mut w, helpers, l, key, _) = trimmed_leader();
    let o = (l + 1) % 3;
    assert_eq!(first_index(&w, o), 1);
    copy_snapshots(&mut w, l, o);
    w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(o as u64 + 1) }));
    assert!(w.run_until(10_000, |w| {
        fail_fetches(w, helpers[o]);
        w.serving(o)
    }), "no takeover: {}", w.describe());
    let client = w.connect_test(o, Listener::Client);
    assert_eq!(history_len(&ask(&mut w, client, 1, history(key))) as u64, WRITES);
}

/// A fetched file is gone after a while, and the side part is read last: it is
/// there all the same, however long the snapshots before it take. Its snapshot
/// is fetched too, or was here.
#[test]
fn a_load_reads_the_side_part_it_fetched_however_long_it_takes() {
    for copied in [false, true] {
        let (mut w, helpers, l, key, first) = trimmed_leader();
        let o = (l + 1) % 3;
        w.control(helpers[o], &ToEngine::DiskSpace(DiskSpace::Low));
        assert!(w.run_until(1_000, |w| first_index(w, o) >= first), "no trim: {}", w.describe());
        if copied {
            copy_snapshots(&mut w, l, o);
        }
        let stored = snapshots_of(&w, l);
        w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(o as u64 + 1) }));
        let mut reads = false;
        assert!(w.run_until(10_000, |w| {
            serve(w, o, helpers[o], false, &stored, l);
            if w.disks[o].open.values().any(|p| p.starts_with("snap/")) {
                reads = true;
                w.disks[o].files.retain(|p, _| !p.starts_with("fetch/"));
            }
            w.serving(o)
        }), "not loaded: {}", w.describe());
        assert!(reads);
        let client = w.connect_test(o, Listener::Client);
        assert_eq!(history_len(&ask(&mut w, client, 1, history(key))) as u64, WRITES);
    }
}

/// The store lost the side part of the snapshot a new leader has, and no
/// member has it any more. A newer snapshot is there, with its own.
#[test]
fn a_leader_whose_side_part_is_lost_takes_a_newer_snapshot() {
    let (mut w, helpers, l, key, first) = trimmed_leader();
    let o = (l + 1) % 3;
    w.control(helpers[o], &ToEngine::DiskSpace(DiskSpace::Low));
    assert!(w.run_until(1_000, |w| first_index(w, o) >= first), "no trim: {}", w.describe());
    copy_snapshots(&mut w, l, o);
    let newest = |w: &World| snapshots_of(w, l).into_keys().max().expect("a snapshot");
    let lost = newest(&w);
    let client = w.connect_test(l, Listener::Client);
    assert!(matches!(ask(&mut w, client, WRITES + 1, send(key, WRITES + 1)), KvReply::Done { .. }));
    assert!(w.run_until(30_000, |w| {
        serve(w, l, helpers[l], true, &BTreeMap::new(), l);
        newest(w) > lost
    }), "no newer snapshot: {}", w.describe());
    w.disks[l].files.remove(&format!("snap/{}/{lost:020}.sec", GROUP.0)).expect("the part");
    let stored = snapshots_of(&w, l);
    w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(o as u64 + 1) }));
    assert!(w.run_until(10_000, |w| {
        serve(w, o, helpers[o], false, &stored, l);
        w.serving(o)
    }), "no takeover: {}", w.describe());
    let client = w.connect_test(o, Listener::Client);
    assert_eq!(history_len(&ask(&mut w, client, 1, history(key))) as u64, WRITES + 1);
}
