//! What a member trims while its helper is behind with the group's
//! snapshots (`crate::mirror`), and the takeover that needs it.

use crate::cluster_tests::{activate, ask, history, history_len, send, World};
use crate::testkit::*;
use plinth_core::config::Tune;
use plinth_core::control::{Admin, DiskSpace, ToEngine};
use plinth_core::io::Listener;
use plinth_core::Key;
use plinth_kvtest::{key, KvReply};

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
