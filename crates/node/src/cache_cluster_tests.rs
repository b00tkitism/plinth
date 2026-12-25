//! A leader whose engine keeps a RAM cache of its units (`Unit::EVICT`),
//! in the cluster harness: the RAM budget's refusals, imports and the
//! helper's merged bases.

use crate::testkit::*;
use crate::NodeEngine;
use plinth_core::config::Tune;
use plinth_core::cmd::ObjectRef;
use plinth_core::control::{Admin, AdminError, FromEngine, Role, ToEngine, Uploaded};
use plinth_core::engine::CoreError;
use plinth_core::io::Listener;
use plinth_core::{DcId, GroupId, Key, LogIndex, MoveUnit};
use plinth_kvtest::{key, KvCache, KvIndexed, KvReply, KvRequest};
use plinth_state::store::bkey;
use plinth_wire::{from_bytes, to_bytes, ClientFrame};
use std::collections::BTreeMap;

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
    all_out_of(w, l, &(1..=n).collect::<Vec<_>>());
}

/// Every clean unit of the leader `l` leaves RAM, once the keys `ids` are
/// in a snapshot.
fn all_out_of<E: KvEngine>(w: &mut World<E>, l: usize, ids: &[u64]) {
    assert!(w.run_until(10_000, |w| {
        w.nodes[l].debug_evict();
        let st = w.nodes[l].leader_state(GROUP);
        st.is_some_and(|st| ids.iter().all(|id| st.sh.units.out_of_ram(bkey(key(*id)))))
    }), "the units never left RAM: {}", w.describe());
}

/// The refusal a client got for a full RAM budget.
fn units_full(r: &KvReply) -> bool {
    matches!(r, KvReply::Err(CoreError::RetryLater { .. }))
}

/// Two reads of units out of RAM, in one turn, with a budget for the
/// larger one only: the first waits for its unit and holds it, the second
/// is refused early (`units_full`), and served once the first ran.
/// The leader's RAM report names the cache's own tables, and its total
/// counts them too.
#[test]
fn the_leader_reports_the_cache_tables_in_its_ram() {
    let (w, _, l, _) = written::<KvCache>(20);
    let leader = w.nodes[l].groups.get(&GROUP).and_then(|g| g.leader_side()).expect("leader");
    let tables = leader.state().sh.units.cache_ram();
    assert!(tables > 0, "20 units in RAM");
    let mut r = crate::stats::RamReport::default();
    leader.ram_parts(&mut r);
    assert_eq!(r.get("unit cache tables"), tables);
    assert_eq!(leader.ram_bytes(), r.total(), "the total is the parts' sum");
}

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

/// A new leader replays its log from disk while most batches wait for a
/// unit out of RAM: each chunk of the log is read once, whatever the waits,
/// and every write is there.
#[test]
fn a_replay_that_waits_for_units_reads_each_log_chunk_once() {
    fn run<E: KvEngine>() {
        const KEYS: u64 = 200;
        let tune = Tune { snapshot_interval_ms: 8_000, log_ram_bytes: 4 << 10, ..Tune::default() };
        let (mut w, helpers, l) = serving_cluster_with::<E>(tune);
        let v = key(1).vshard();
        let ids: Vec<u64> = (1..).filter(|id| key(*id).vshard() == v).take(KEYS as usize).collect();
        activate(&mut w, helpers[l], key(ids[0]));
        let client = w.connect_test(l, Listener::Client);
        let write = |w: &mut World<E>, id: u64, k: u64, value: u64| {
            let put = KvRequest::Put { key: key(k), value, if_version: None };
            assert!(matches!(ask(w, client, id, put), KvReply::Done { .. }));
        };
        for (n, k) in ids.iter().enumerate() {
            write(&mut w, n as u64 + 1, *k, 1);
        }
        // Every key in a snapshot, then in the log behind it once more.
        all_out_of(&mut w, l, &ids);
        let chain = snap_files(&w, l);
        for (n, k) in ids.iter().enumerate() {
            write(&mut w, 1_000 + n as u64, *k, 2);
        }
        assert_eq!(snap_files(&w, l).len(), chain.len(), "no snapshot since");
        // Away and back: the leader builds again, from its snapshot and log.
        let away = (l + 1) % 3;
        w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(away as u64 + 1) }));
        assert!(w.run_until(10_000, |w| w.serving(away) && w.leader() == Some(away)), "no move: {}", w.describe());
        w.control(helpers[away], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(l as u64 + 1) }));
        // The indexes the replay waited at for a unit.
        let mut waits = std::collections::BTreeSet::new();
        let mut applied = LogIndex(0);
        let served = w.run_until(20_000, |w| {
            // What the replay has not changed leaves RAM after each batch.
            let now = w.nodes[l].leader_state(GROUP).map_or(applied, |st| st.applied());
            if now != std::mem::replace(&mut applied, now) {
                w.nodes[l].debug_evict();
            }
            if w.nodes[l].groups.get(&GROUP).and_then(|g| g.leader_side()).is_some_and(|x| x.apply_waits_for_units()) {
                waits.insert(now);
            }
            w.serving(l)
        });
        assert!(served, "never served: {}", w.describe());
        assert!(waits.len() > 100, "the replay waited for units {} times", waits.len());
        let reads = w.nodes[l].groups.get(&GROUP).map_or(0, |g| g.log_reads());
        assert!((3..=40).contains(&reads), "{reads} chunks read, {} waits", waits.len());
        let client = w.connect_test(l, Listener::Client);
        for (n, k) in ids.iter().enumerate() {
            let r = ask(&mut w, client, 2_000 + n as u64, KvRequest::Get { key: key(*k) });
            assert!(matches!(r, KvReply::Value { value: 2, .. }), "key {k}: {r:?}");
        }
    }
    run::<KvCache>();
    run::<KvIndexed>();
}

/// The leader's snapshot files on its disk, by index (deltas; the first
/// holds every key).
fn snap_files<E: KvEngine>(w: &World<E>, l: usize) -> BTreeMap<u64, Vec<u8>> {
    let name = |p: &str| p.strip_prefix("snap/1/")?.strip_suffix(".snap")?.parse().ok();
    w.disks[l].files.iter().filter_map(|(p, b)| name(p).map(|i| (i, b.clone()))).collect()
}

/// The leader's snapshot floor (`GroupStatus::snap_floor`).
fn floor<E: KvEngine>(w: &World<E>, l: usize) -> Option<LogIndex> {
    w.nodes[l].groups.get(&GROUP).and_then(|g| g.leader_side()).and_then(|x| x.snap_floor())
}

/// The test plays the helper: it merges the leader's snapshot files into
/// a base and says so (`FileChanged`). With a bad sidecar, then none,
/// the leader keeps its files (the floor stays); with a good one it
/// adopts the base, the floor moves up to it, and every unit out of RAM
/// is read back from the base alone.
/// A cluster of `E` with keys 1..=`n` written and two snapshot files on
/// the leader; the test, playing the helper, merged them into a base on
/// the leader's disk (no sidecar yet). World, helpers, leader, client,
/// the base's index and path, the floor before.
fn merged<E: KvEngine>(n: u64) -> (World<E>, Vec<u64>, usize, u64, u64, String, Option<LogIndex>) {
    let (mut w, helpers, l, client) = written::<E>(n);
    // A second snapshot file (a delta) after more writes.
    let first = snap_files(&w, l).len().max(1);
    for id in 100..120 {
        let put = KvRequest::Put { key: key(1), value: id, if_version: None };
        assert!(matches!(ask(&mut w, client, id, put), KvReply::Done { .. }));
        // The helper stores every upload: no snapshot waits for one.
        if w.run_until(1_500, |w| {
            serve(w, l, helpers[l], true, &BTreeMap::new(), l);
            snap_files(w, l).len() > first
        }) {
            break;
        }
    }
    let chain = snap_files(&w, l);
    assert!(chain.len() > first, "no second snapshot: floor {:?}", floor(&w, l));
    let last = *chain.keys().last().expect("a snapshot");
    let before = floor(&w, l);
    assert!(before.is_some_and(|f| f.0 < last), "{before:?} {last}");
    let base = merged_base(&chain, last).expect("the chain merges");
    let path = format!("snap/1/{last:020}.base");
    w.disks[l].files.insert(path.clone(), base);
    (w, helpers, l, client, last, path, before)
}

/// Write the base's sidecar as the helper's merge does.
fn put_sidecar<E: KvEngine>(w: &mut World<E>, l: usize, path: &str) {
    let base = w.disks[l].files[path].clone();
    let (pages, filter) = plinth_state::cache::index_file(&mut base.as_slice()).expect("index");
    w.disks[l].files.insert(format!("{path}.pidx"), plinth_state::cache::encode_sidecar(&pages, &filter));
}

/// The test plays the helper: it merges the leader's snapshot files into
/// a base and says so (`FileChanged`). With no sidecar, then a bad one,
/// the leader keeps its files (the floor stays); with a good one it
/// adopts the base, the floor moves up to it, and every unit out of RAM
/// is read back from the base alone.
#[test]
fn a_merged_base_with_its_sidecar_is_adopted_and_moves_the_floor() {
    fn run<E: KvEngine>() {
        let n = 6;
        let (mut w, helpers, l, client, last, path, before) = merged::<E>(n);
        let told = |w: &mut World<E>| {
            w.control(helpers[l], &ToEngine::FileChanged { path: path.clone() });
            w.run_until(2_000, |_| false);
        };
        told(&mut w);
        assert_eq!(floor(&w, l), before, "no sidecar: not adopted");
        w.disks[l].files.insert(format!("{path}.pidx"), b"not a sidecar".to_vec());
        told(&mut w);
        assert_eq!(floor(&w, l), before, "a bad sidecar: not adopted");
        put_sidecar(&mut w, l, &path);
        told(&mut w);
        assert_eq!(floor(&w, l), Some(LogIndex(last)), "adopted");
        // The older files go; units are read from the base.
        let older = |p: &str| p.strip_prefix("snap/1/").and_then(|n| n.strip_suffix(".snap")).and_then(|i| i.parse::<u64>().ok()).is_some_and(|i| i <= last);
        w.disks[l].files.retain(|p, _| !older(p));
        all_out(&mut w, l, n);
        for k in 2..=n {
            let r = ask(&mut w, client, 1_000 + k, KvRequest::Get { key: key(k) });
            assert!(matches!(r, KvReply::Value { value, .. } if value == k), "key {k}: {r:?}");
        }
        assert!(w.nodes[l].leader_state(GROUP).is_some_and(|st| st.sh.units.cache_violations() == 0));
    }
    run::<KvCache>();
    run::<KvIndexed>();
}

/// The leader closes the snapshot files a newer base replaced: the helper
/// deletes them, and an open file kept its disk space until the leadership
/// ended.
#[test]
fn the_files_a_newer_base_replaced_are_closed() {
    fn run<E: KvEngine>() {
        let n = 6;
        let (mut w, helpers, l, client, last, path, _) = merged::<E>(n);
        let open = |w: &World<E>| w.disks[l].open.values().filter(|p| p.starts_with("snap/1/")).cloned().collect::<Vec<_>>();
        all_out(&mut w, l, n);
        for k in 1..=n {
            assert!(matches!(ask(&mut w, client, 1_000 + k, KvRequest::Get { key: key(k) }), KvReply::Value { .. }));
        }
        let first = snap_files(&w, l).into_keys().next().expect("a snapshot");
        assert!(first < last && open(&w).contains(&format!("snap/1/{first:020}.snap")), "units read from it: {:?}", open(&w));
        put_sidecar(&mut w, l, &path);
        w.control(helpers[l], &ToEngine::FileChanged { path: path.clone() });
        assert!(w.run_until(5_000, |w| floor(w, l) == Some(LogIndex(last))), "not adopted: {:?}", floor(&w, l));
        w.run_until(2_000, |_| false);
        let index = |p: &String| p.strip_prefix("snap/1/").and_then(|p| p.get(..20)).and_then(|i| i.parse::<u64>().ok());
        assert!(open(&w).iter().all(|p| index(p) >= Some(last)), "still open: {:?}", open(&w));
        all_out(&mut w, l, n);
        for k in 1..=n {
            assert!(matches!(ask(&mut w, client, 2_000 + k, KvRequest::Get { key: key(k) }), KvReply::Value { .. }));
        }
    }
    run::<KvCache>();
    run::<KvIndexed>();
}

/// A base told while the leader writes a snapshot waits for it, and is
/// adopted on a tick after.
#[test]
fn a_merged_base_told_while_a_snapshot_is_written_is_adopted_after_it() {
    fn run<E: KvEngine>() {
        let (mut w, helpers, l, client, last, path, before) = merged::<E>(2);
        put_sidecar(&mut w, l, &path);
        let writing = |w: &World<E>| w.nodes[l].leader_state(GROUP).is_some_and(|st| st.sh.units.snapshot_writing());
        let mut seen = false;
        for id in 200..260 {
            let put = KvRequest::Put { key: key(2), value: id, if_version: None };
            w.send_test(client, &to_bytes(&ClientFrame::<KvRequest, KvReply, ()>::Request { id, request: put }));
            for _ in 0..5_000 {
                serve(&mut w, l, helpers[l], true, &BTreeMap::new(), l);
                seen = writing(&w);
                if seen || !w.step() {
                    break;
                }
            }
            if seen {
                break;
            }
        }
        assert!(seen, "no snapshot was written");
        // The snapshot's IO is held back (stashed) while the leader is told
        // and reads the sidecar.
        let (held, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut w.queue).into_iter().partition(|(i, _)| *i == l);
        w.queue = rest.into();
        w.control(helpers[l], &ToEngine::FileChanged { path: path.clone() });
        let waits = |w: &World<E>| w.nodes[l].groups.get(&GROUP).and_then(|g| g.leader_side()).is_some_and(|x| x.base_waits());
        let mut waited = false;
        for _ in 0..100 {
            if waited || !w.step() {
                break;
            }
            waited = waits(&w);
        }
        assert!(writing(&w), "the snapshot is still being written");
        w.queue.extend(held);
        assert!(waited, "the sidecar was read only after the snapshot");
        assert_eq!(floor(&w, l), before, "not while the snapshot is written");
        assert!(w.run_until(5_000, |w| floor(w, l) == Some(LogIndex(last))), "adopted on a tick: {:?}", floor(&w, l));
    }
    run::<KvCache>();
    run::<KvIndexed>();
}

/// A base told while a new leader loads (its restore adopts its own
/// chain's base) waits until it serves, then is adopted on a tick.
#[test]
fn a_merged_base_told_while_the_leader_loads_is_adopted_once_it_serves() {
    fn run<E: KvEngine>() {
        let (mut w, helpers, l, _, last, path, _) = merged::<E>(2);
        let base = w.disks[l].files.remove(&path).expect("the base");
        // Leadership moves to a voter and back: the leader builds again.
        let voter = |w: &World<E>, i: usize| w.nodes[i].group_status(GROUP).is_some_and(|s| s.role == Role::Keeper);
        let f = (0..3).find(|i| *i != l && voter(&w, *i)).expect("a follower");
        for to in [f, l] {
            let from = w.leader().expect("a leader");
            w.control(helpers[from], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(to as u64 + 1) }));
            if to == l {
                break;
            }
            let mut r = None;
            assert!(w.run_until(2_000, |w| {
                r = admin_results(w, helpers[from]).into_iter().find(|(a, _)| matches!(a, Admin::TransferLeader { .. })).map(|(_, x)| x).or(r.take());
                r.is_some()
            }), "transfer not answered");
            assert_eq!(r, Some(Ok(())), "transfer to {to}");
            // The new leader fetches the state the old one uploaded.
            let chain = snap_files(&w, l);
            assert!(w.run_until(10_000, |w| {
                for (i, h) in helpers.iter().enumerate() {
                    serve(w, i, *h, true, &chain, l);
                }
                w.leader() == Some(to) && w.serving(to)
            }), "no move: {}", w.describe());
        }
        let building = |w: &World<E>| w.nodes[l].groups.get(&GROUP).and_then(|g| g.leader_side()).is_some() && !w.serving(l);
        assert!(w.run_until(10_000, |w| building(w)), "no new leadership: {}", w.describe());
        // Listed already: the restore does not see the base.
        w.disks[l].files.insert(path.clone(), base);
        put_sidecar(&mut w, l, &path);
        w.control(helpers[l], &ToEngine::FileChanged { path: path.clone() });
        let told = w.queue.pop_back().expect("queued");
        w.queue.push_front(told);
        assert!(w.run_until(10_000, |w| w.serving(l)), "never served: {}", w.describe());
        assert!(w.run_until(500, |w| floor(w, l) == Some(LogIndex(last))), "adopted once serving: {:?}", floor(&w, l));
    }
    run::<KvCache>();
    run::<KvIndexed>();
}

/// An admin step's answer to the helper of node `.0`.
type AdminAnswer = (usize, Admin, Result<(), AdminError>);

/// Plays S3 and the helpers for a move: stores uploaded exports (each
/// verified), serves fetches of them; returns the admin answers and the
/// exports stored, by node.
fn serve_move<E: KvEngine>(w: &mut World<E>, helpers: &[u64], s3: &mut BTreeMap<String, Vec<u8>>) -> (Vec<AdminAnswer>, Vec<ObjectRef>) {
    let (mut done, mut exports) = (Vec::new(), Vec::new());
    for (i, h) in helpers.iter().enumerate() {
        for f in w.take_frames(*h) {
            match from_bytes::<FromEngine>(&f) {
                Ok(FromEngine::AdminDone { admin, result }) => done.push((i, admin, result)),
                Ok(FromEngine::Upload { group, object, path, sum }) => {
                    let (len, crc) = sum.unwrap_or_default();
                    if let (Uploaded::Export { .. }, Some(bytes)) = (&object, w.disks[i].files.get(&path)) {
                        let key = format!("exp-{crc:08x}");
                        s3.insert(key.clone(), bytes.clone());
                        exports.push(ObjectRef { key, len, crc });
                    }
                    w.control(*h, &ToEngine::Verified { group, object, dc: DcId(1) });
                }
                Ok(FromEngine::Fetch { request, key: Some(o), .. }) => {
                    let result = match s3.get(&o.key) {
                        Some(b) => {
                            let path = format!("fetch/{request}");
                            w.disks[i].make_parents(&path);
                            w.disks[i].files.insert(path.clone(), b.clone());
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
    (done, exports)
}

/// An import whose units do not fit `units_ram_mib` beside the units
/// changed since the target's last snapshot aborts the move ("units
/// full"); with room it imports.
#[test]
fn an_import_past_the_units_budget_aborts_the_move() {
    fn run<E: KvEngine>(budget: Option<usize>) -> Result<(), AdminError> {
        let (mut w, helpers, l, _) = written::<E>(3);
        let (g2, unit) = (GroupId(2), MoveUnit::VShard(key(1).vshard()));
        for h in &helpers {
            w.control(*h, &ToEngine::Admin(Admin::CreateGroup { group: g2, voters: vec![nid(1), nid(2), nid(3)], learners: vec![] }));
        }
        let mut s3 = BTreeMap::new();
        let serves = |w: &World<E>, i: usize| w.nodes[i].groups.get(&g2).is_some_and(|x| x.status().role == Role::Leader && !x.status().loading);
        assert!(w.run_until(20_000, |w| {
            serve_move(w, &helpers, &mut s3);
            (0..3).any(|i| serves(w, i))
        }), "group 2 never served: {}", w.describe());
        let l2 = (0..3).find(|i| serves(&w, *i)).unwrap_or(0);
        if let Some(b) = budget {
            assert!(w.nodes[l2].set_units_budget(g2, b));
        }
        let mut step = |w: &mut World<E>, at: usize, admin: Admin| -> (Result<(), AdminError>, Vec<ObjectRef>) {
            w.control(helpers[at], &ToEngine::Admin(admin.clone()));
            let (mut result, mut stored) = (None, Vec::new());
            assert!(w.run_until(5_000, |w| {
                let (done, exports) = serve_move(w, &helpers, &mut s3);
                stored.extend(exports);
                result = done.into_iter().find(|(i, a, _)| *i == at && *a == admin).map(|(_, _, r)| r).or(result.take());
                result.is_some()
            }), "{admin:?} not answered: {}", w.describe());
            (result.unwrap_or(Err(AdminError::Unknown("none".into()))), stored)
        };
        let (exported, stored) = step(&mut w, l, Admin::ExportLive { group: GROUP, unit, epoch: 2, base: None });
        assert_eq!(exported, Ok(()));
        let object = stored.last().cloned().expect("an export uploaded");
        let import = Admin::Import { group: g2, unit, object };
        let imported = step(&mut w, l2, import.clone()).0;
        let state = w.nodes[l2].leader_state(g2).expect("the leader");
        assert!(state.sh.staged.is_none(), "a copy stays in RAM: {imported:?}");
        if imported.is_err() {
            // With room again it is taken.
            assert_eq!(step(&mut w, l2, Admin::DropImport { group: g2, unit, epoch: 2 }).0, Ok(()));
            assert!(w.nodes[l2].set_units_budget(g2, 1 << 30));
            assert_eq!(step(&mut w, l2, import).0, Ok(()));
        }
        imported
    }
    fn both<E: KvEngine>() {
        assert_eq!(run::<E>(None), Ok(()), "no bound: imported");
        match run::<E>(Some(1)) {
            Err(AdminError::Refused(why)) => assert!(why.contains("units full"), "{why}"),
            other => panic!("{other:?}"),
        }
    }
    both::<KvCache>();
    both::<KvIndexed>();
}

/// Units changed since the last snapshot fill the RAM budget (they
/// cannot leave): a client's miss is refused early (`units_full`) while a
/// hit passes; once a snapshot makes them clean, the miss is served.
#[test]
fn a_client_miss_is_refused_while_changed_units_fill_the_budget() {
    fn run<E: KvEngine>() {
        let (mut w, helpers, l, client) = written::<E>(2);
        // (Activations take the helper's frames: before the first
        // snapshot, so its upload is still there to verify.)
        let mut active = vec![key(1).vshard(), key(2).vshard()];
        for id in 3..=10 {
            if !active.contains(&key(id).vshard()) {
                activate(&mut w, helpers[l], key(id));
                active.push(key(id).vshard());
            }
        }
        all_out(&mut w, l, 2);
        let budget = w.nodes[l].leader_state(GROUP).map(|st| st.sh.units.need(&[bkey(key(1))])).expect("leader");
        assert!(w.nodes[l].set_units_budget(GROUP, budget));
        // New keys: no miss, changed, in RAM past the budget.
        for id in 3..=10 {
            let put = KvRequest::Put { key: key(id), value: id, if_version: None };
            assert!(matches!(ask(&mut w, client, id, put), KvReply::Done { .. }));
        }
        let over = w.nodes[l].leader_state(GROUP).is_some_and(|st| st.sh.units.over_budget());
        assert!(over, "the changed units fill the budget");
        let r = ask(&mut w, client, 20, KvRequest::Get { key: key(1) });
        assert!(units_full(&r), "a miss: {r:?}");
        let r = ask(&mut w, client, 21, KvRequest::Get { key: key(3) });
        assert!(matches!(r, KvReply::Value { .. }), "a hit: {r:?}");
        // A snapshot makes them clean; they leave and the miss is served.
        let mut id = 30;
        let mut served = false;
        assert!(w.run_until(10_000, |w| {
            serve(w, l, helpers[l], true, &BTreeMap::new(), l);
            let fits = w.nodes[l].leader_state(GROUP).is_some_and(|st| !st.sh.units.over_budget());
            if fits && !served {
                id += 1;
                w.send_test(client, &to_bytes(&ClientFrame::<KvRequest, KvReply, ()>::Request { id, request: KvRequest::Get { key: key(1) } }));
                served = true;
            }
            fits && served
        }), "the changed units never left: {:?}", w.nodes[l].leader_state(GROUP).map(|st| (st.sh.units.cache_bytes(), st.sh.units.cache_counts(), st.sh.units.cache_floor(), st.applied())));
        let r = replies(&mut w, client, &[id]).remove(0);
        assert!(matches!(r, KvReply::Value { value: 1, .. }), "served: {r:?}");
    }
    run::<KvCache>();
    run::<KvIndexed>();
}

/// About 300 clean units, all used lately (CLOCK bits set), fill a budget
/// just below their bytes: a client's miss is served, as they may leave.
/// One bounded pass of the hand only clears bits; the miss is refused only
/// once a full lap found nothing clean to drop.
#[test]
fn a_client_miss_is_served_while_recent_clean_units_fill_the_budget() {
    fn run<E: KvEngine>() {
        let tune = Tune { snapshot_interval_ms: 1_000, ..Tune::default() };
        let (mut w, helpers, l) = serving_cluster_with::<E>(tune);
        // One vshard: one activation.
        let v = key(1).vshard();
        let ids: Vec<u64> = (1..).filter(|id| key(*id).vshard() == v).take(301).collect();
        activate(&mut w, helpers[l], key(ids[0]));
        let client = w.connect_test(l, Listener::Client);
        for (n, &id) in ids.iter().enumerate() {
            let put = KvRequest::Put { key: key(id), value: id, if_version: None };
            assert!(matches!(ask(&mut w, client, n as u64 + 1, put), KvReply::Done { .. }));
        }
        all_out_of(&mut w, l, &ids);
        // 300 read back: clean, each with its CLOCK bit set.
        for (n, &id) in ids.iter().enumerate().skip(1) {
            let r = ask(&mut w, client, 1_000 + n as u64, KvRequest::Get { key: key(id) });
            assert!(matches!(r, KvReply::Value { .. }), "{r:?}");
        }
        let bytes = w.nodes[l].leader_state(GROUP).map(|st| st.sh.units.cache_bytes()).expect("leader");
        assert!(w.nodes[l].set_units_budget(GROUP, bytes - 1));
        let r = ask(&mut w, client, 2_000, KvRequest::Get { key: key(ids[0]) });
        assert!(matches!(r, KvReply::Value { .. }), "the miss is served: {r:?}");
        // The unit read back is past the budget until the hand's next turn.
        assert!(w.run_until(1_000, |w| w.nodes[l].leader_state(GROUP).is_some_and(|st| !st.sh.units.over_budget())));
    }
    run::<KvCache>();
    run::<KvIndexed>();
}

/// The helper's answer to `FromEngine::DrainKeys` (owner Q14): the leader
/// reads the keys it names back before its next reindex jobs, so they are
/// linked to their block files again, and holds no pin once the jobs ran.
/// (kvtest units refer to no block file: the leader never asks itself.)
#[test]
fn the_keys_a_drain_answer_names_are_read_back() {
    fn run<E: KvEngine>() {
        let (mut w, helpers, l, _) = written::<E>(3);
        all_out(&mut w, l, 3);
        let keys = vec![key(1), key(3)];
        w.control(helpers[l], &ToEngine::DrainKeys { group: GROUP, keys });
        assert!(w.run_until(10_000, |w| {
            let st = w.nodes[l].leader_state(GROUP);
            st.is_some_and(|st| !st.sh.units.out_of_ram(bkey(key(1))) && !st.sh.units.out_of_ram(bkey(key(3))) && st.sh.units.pin_count() == 0)
        }), "the keys were not read back: {}", w.describe());
        let st = w.nodes[l].leader_state(GROUP).expect("leader");
        assert!(st.sh.units.out_of_ram(bkey(key(2))), "a key not named stays out");
    }
    run::<KvCache>();
    run::<KvIndexed>();
}

/// The `FromEngine::DrainKeys` asks the helper got: files and resume key.
fn drain_asks<E: KvEngine>(w: &mut World<E>, helper: u64) -> Vec<(Vec<plinth_core::cold::FileId>, Option<Key>)> {
    let asks = w.take_frames(helper).into_iter().filter_map(|f| match from_bytes::<FromEngine>(&f) {
        Ok(FromEngine::DrainKeys { files, after, .. }) => Some((files, after)),
        _ => None,
    });
    asks.collect()
}

/// A draining file with a key out of RAM: the leader asks the helper for
/// its keys, once at a time; unanswered it asks again after 30 s, after
/// an empty answer 30 s after it, from the first key; after a full answer
/// at once, on after the answer's last key.
#[test]
fn a_leader_asks_for_a_draining_files_keys_out_of_ram_one_ask_at_a_time() {
    fn run<E: KvEngine>() {
        let (mut w, helpers, l, _) = written::<E>(1);
        let h = helpers[l];
        let f = plinth_core::cold::FileId { group: GROUP, gen: LogIndex(3), crc: 9, len: 100 };
        assert!(w.nodes[l].debug_key_out_of_ram(GROUP, f, key(1), 10));
        let mut got = Vec::new();
        assert!(w.run_until(10_000, |w| {
            got.extend(drain_asks(w, h));
            !got.is_empty()
        }), "no ask");
        assert_eq!(got, vec![(vec![f], None)]);
        w.run_until(20_000, |w| {
            got.extend(drain_asks(w, h));
            false
        });
        assert_eq!(got.len(), 1, "one ask at a time");
        w.control(h, &ToEngine::DrainKeys { group: GROUP, keys: vec![] });
        w.run_until(25_000, |w| {
            got.extend(drain_asks(w, h));
            false
        });
        assert_eq!(got.len(), 1, "an empty answer: the next waits");
        assert!(w.run_until(10_000, |w| {
            got.extend(drain_asks(w, h));
            got.len() > 1
        }), "never asked again");
        assert_eq!(got[1], (vec![f], None), "from the first key again");
        // A full answer (keys that do not exist: nothing to read).
        let keys: Vec<Key> = (10_000..11_024).map(key).collect();
        let last = keys.last().copied();
        w.control(h, &ToEngine::DrainKeys { group: GROUP, keys });
        assert!(w.run_until(5_000, |w| {
            got.extend(drain_asks(w, h));
            got.len() > 2
        }), "no ask after a full answer");
        assert_eq!(got[2], (vec![f], last), "on after the last key");
    }
    run::<KvCache>();
    run::<KvIndexed>();
}

/// A live vshard export (`Admin::ExportLive { base: None }`) loads clean
/// units of an active vshard into RAM before `begin_export`: eviction while
/// loading must keep those units instead of livelocking the export.
#[test]
fn live_export_keeps_its_active_units_from_eviction_while_loading() {
    fn run<E: KvEngine>() {
        let tune = Tune { snapshot_interval_ms: 1_000, ..Tune::default() };
        let (mut w, helpers, l) = serving_cluster_with::<E>(tune);
        let v = key(1).vshard();
        let ids: Vec<u64> = (1..).filter(|id| key(*id).vshard() == v).take(6).collect();
        let other = (1..).find(|id| key(*id).vshard() != v).expect("another vshard");
        activate(&mut w, helpers[l], key(ids[0]));
        activate(&mut w, helpers[l], key(other));
        let client = w.connect_test(l, Listener::Client);
        for (n, &id) in ids.iter().chain(std::iter::once(&other)).enumerate() {
            let put = KvRequest::Put { key: key(id), value: id, if_version: None };
            assert!(matches!(ask(&mut w, client, n as u64 + 1, put), KvReply::Done { .. }));
        }
        assert!(matches!(ask(&mut w, client, 50, KvRequest::Get { key: key(other) }), KvReply::Value { .. }));
        let all: Vec<u64> = ids.iter().copied().chain(std::iter::once(other)).collect();
        all_out_of(&mut w, l, &all);
        assert!(w.nodes[l].set_units_budget(GROUP, 1));
        w.nodes[l].set_disk_bounds(64, 1);
        let admin = Admin::ExportLive { group: GROUP, unit: MoveUnit::VShard(v), epoch: 2, base: None };
        w.control(helpers[l], &ToEngine::Admin(admin.clone()));
        let mut s3 = BTreeMap::new();
        let mut result = None;
        let mut next_id = 100u64;
        let mut waiting_miss = false;
        let mut steps = 0usize;
        w.run_until(5_000, |w| {
            steps += 1;
            let (done, _) = serve_move(w, &helpers, &mut s3);
            result = done.into_iter().find(|(i, a, _)| *i == l && *a == admin).map(|(_, _, r)| r).or(result.take());
            if !client_replies(w, client).is_empty() {
                waiting_miss = false;
            }
            let mid_load = w.nodes[l].leader_state(GROUP).is_some_and(|st| {
                let in_ram = ids.iter().filter(|id| !st.sh.units.out_of_ram(bkey(key(**id)))).count();
                in_ram > 0 && in_ram < ids.len()
            });
            if mid_load {
                w.nodes[l].debug_evict();
                if !waiting_miss {
                    next_id += 1;
                    waiting_miss = true;
                    w.send_test(client, &to_bytes(&ClientFrame::<KvRequest, KvReply, ()>::Request { id: next_id, request: KvRequest::Get { key: key(other) } }));
                }
            }
            result.is_some() || steps >= 2_000
        });
        assert_eq!(result, Some(Ok(())), "ExportLive livelocked under eviction after {steps} steps: {}", w.describe());
    }
    run::<KvCache>();
    run::<KvIndexed>();
}
