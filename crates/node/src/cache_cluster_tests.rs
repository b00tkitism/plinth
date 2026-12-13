//! A leader whose engine keeps a RAM cache of its units (`Unit::EVICT`),
//! in the cluster harness: the RAM budget's refusals, imports and the
//! helper's merged bases.

use crate::testkit::*;
use crate::NodeEngine;
use plinth_core::config::Tune;
use plinth_core::control::{Admin, ToEngine};
use plinth_core::engine::CoreError;
use plinth_core::io::Listener;
use plinth_core::{Key, MoveUnit};
use plinth_kvtest::{key, KvCache, KvIndexed, KvReply, KvRequest};
use plinth_state::store::bkey;
use plinth_wire::{to_bytes, ClientFrame};

/// An engine of kvtest's requests and replies.
trait KvEngine: NodeEngine<Request = KvRequest, Reply = KvReply> {}
impl<E: NodeEngine<Request = KvRequest, Reply = KvReply>> KvEngine for E {}

/// A serving cluster of `E` with snapshots every second, keys 1..=`n`
/// written; world, helpers, leader, client.
fn written<E: KvEngine>(n: u64) -> (World<E>, Vec<u64>, usize, u64) {
    let tune = Tune { snapshot_interval_ms: 1_000, ..Tune::default() };
    let (mut w, helpers, l) = serving_cluster_with::<E>(tune);
    let mut active = Vec::new();
    for id in 1..=n {
        if !active.contains(&key(id).vshard()) {
            activate(&mut w, helpers[l], key(id));
            active.push(key(id).vshard());
        }
    }
    let client = w.connect_test(l, Listener::Client);
    for id in 1..=n {
        let put = KvRequest::Put { key: key(id), value: id, if_version: None };
        let r = ask(&mut w, client, id, put);
        assert!(matches!(r, KvReply::Done { .. }), "{r:?}");
    }
    (w, helpers, l, client)
}

/// Activate the vshard of `key` through the leader's helper.
fn activate<E: KvEngine>(w: &mut World<E>, helper: u64, key: Key) {
    let unit = MoveUnit::VShard(key.vshard());
    w.control(helper, &ToEngine::Admin(Admin::Activate { group: GROUP, unit, epoch: 1 }));
    let mut done = None;
    assert!(w.run_until(10_000, |w| {
        done = admin_results(w, helper).into_iter().find(|(a, _)| matches!(a, Admin::Activate { .. })).map(|(_, r)| r).or(done.take());
        done.is_some()
    }), "activate not answered: {}", w.describe());
    assert_eq!(done, Some(Ok(())));
}

/// Send `request` as `id` and wait for its reply.
fn ask<E: KvEngine>(w: &mut World<E>, client: u64, id: u64, request: KvRequest) -> KvReply {
    w.send_test(client, &to_bytes(&ClientFrame::<KvRequest, KvReply, ()>::Request { id, request }));
    replies(w, client, &[id]).remove(0)
}

/// Wait for the replies to `ids`, in that order.
fn replies<E: KvEngine>(w: &mut World<E>, client: u64, ids: &[u64]) -> Vec<KvReply> {
    let mut got: Vec<(u64, KvReply)> = Vec::new();
    assert!(w.run_until(5_000, |w| {
        got.extend(client_replies(w, client));
        ids.iter().all(|id| got.iter().any(|(i, _)| i == id))
    }), "no reply to {ids:?}: {}", w.describe());
    ids.iter().filter_map(|id| got.iter().find(|(i, _)| i == id).map(|(_, r)| r.clone())).collect()
}

/// Every clean unit of the leader `l` leaves RAM, once the keys 1..=`n`
/// are in a snapshot.
fn all_out<E: KvEngine>(w: &mut World<E>, l: usize, n: u64) {
    assert!(w.run_until(10_000, |w| {
        w.nodes[l].debug_evict();
        let st = w.nodes[l].leader_state(GROUP);
        st.is_some_and(|st| (1..=n).all(|id| st.sh.units.out_of_ram(bkey(key(id)))))
    }), "the units never left RAM: {}", w.describe());
}

/// The refusal a client got for a full RAM budget.
fn units_full(r: &KvReply) -> bool {
    matches!(r, KvReply::Err(CoreError::RetryLater { .. }))
}

/// Two reads of units out of RAM, in one turn, with a budget for the
/// larger one only: the first waits for its unit and holds it, the second
/// is refused early (`units_full`), and served once the first ran.
#[test]
fn a_client_miss_is_refused_while_waiting_steps_hold_the_budget() {
    fn run<E: KvEngine>() {
        let (mut w, _, l, client) = written::<E>(2);
        all_out(&mut w, l, 2);
        let st = w.nodes[l].leader_state(GROUP).expect("leader");
        let need = |id| st.sh.units.need(&[bkey(key(id))]);
        let budget = need(1).max(need(2));
        assert!(budget > 0);
        assert!(w.nodes[l].set_units_budget(GROUP, budget));
        let get = |id, k| to_bytes(&ClientFrame::<KvRequest, KvReply, ()>::Request { id, request: KvRequest::Get { key: key(k) } });
        w.send_test_frames(client, &[&get(10, 1), &get(11, 2)]);
        let got = replies(&mut w, client, &[10, 11]);
        assert!(matches!(got[0], KvReply::Value { .. }), "{:?}", got[0]);
        assert!(units_full(&got[1]), "{:?}", got[1]);
        let stats = w.nodes[l].groups.get_mut(&GROUP).map(|g| g.take_stats().refused.describe());
        assert!(stats.as_deref().is_some_and(|s| s.contains("units_full=1")), "{stats:?}");
        assert!(matches!(ask(&mut w, client, 12, KvRequest::Get { key: key(2) }), KvReply::Value { .. }));
        assert_eq!(w.nodes[l].leader_state(GROUP).map(|st| st.sh.units.pin_count()), Some(0));
    }
    run::<KvCache>();
    run::<KvIndexed>();
}
