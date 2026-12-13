//! The kv test engine (`plinth-kvtest`) in the simulator: a workload of
//! gets, puts (with and without `if_version`) and transfers, final reads of
//! every key, and its checkers. The harness's own tests run on it, and a
//! whole faulted run through `Node<Kv>` shows the harness drives an engine
//! that is not the engine. The engine has no dedup, so a retried
//! write may apply twice; the checkers allow that. Outside this crate's
//! tests it is built only with the `kv` feature (the `plinth-sim` seed
//! runner, crates/simrun).

use std::collections::BTreeMap;

use plinth_core::engine::CoreError;
use plinth_core::{KeyAt, Key};
use plinth_kvtest::{Kv, KvReply, KvRequest, INITIAL_BALANCE, KV_KIND};
use rand::Rng;

use crate::clients::{Op, Retry, FINAL_DEADLINE};
use crate::history::{check_single_active, History, Violation};
use crate::world::{SimConfig, SimEngine, SimMachine, World};

/// The kv engine in the simulator.
pub struct KvSim;

/// A world of real nodes running the kv engine: the harness's own tests
/// use it.
pub type KvWorld = World<plinth_node::Node<Kv>, KvSim>;

/// A world of `cfg`, not started.
pub fn world(cfg: SimConfig) -> KvWorld {
    KvWorld::new(cfg, Box::new(plinth_node::Node::<Kv>::new))
}

/// Run one seed of `cfg` through `Node<Kv>` and check it.
pub fn run(cfg: SimConfig) -> crate::RunResult<KvRecord, KvFinal> {
    crate::run::<_, KvSim>(cfg, plinth_node::Node::<Kv>::new)
}

/// A world of two DCs, three nodes and two groups per DC.
pub fn two_dc_world() -> KvWorld {
    world(SimConfig { dcs: 2, nodes: 3, groups: 2, keys: 8, second_keys: 2, ..SimConfig::default() })
}

/// What the workload knows.
#[derive(Default)]
pub struct KvWork {
    /// The newest version each key was seen at (aims `if_version`).
    versions: BTreeMap<Key, u64>,
    /// Last value given out: every put writes a new one.
    next_value: u64,
    final_queue: Vec<Key>,
}

/// One recorded workload operation.
#[derive(Clone, Debug)]
pub struct KvRecord {
    /// What was asked.
    pub request: KvRequest,
    /// When it was asked (simulated ns).
    pub invoke_ns: u64,
    /// When it ended: the reply or the deadline (simulated ns).
    pub complete_ns: u64,
    /// The reply; `None`: not known (the deadline passed).
    pub reply: Option<KvReply>,
}

/// A key's final read: its version, value and balance.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KvFinal {
    /// The key's version (0: never written).
    pub version: u64,
    /// The last value put.
    pub value: u64,
    /// The balance.
    pub balance: u64,
}

/// The key an operation is routed by.
fn route_key(r: &KvRequest) -> Option<Key> {
    match r {
        KvRequest::Get { key } | KvRequest::Put { key, .. } => Some(*key),
        KvRequest::Transfer { from, .. } => Some(*from),
        KvRequest::Core(_) => None,
    }
}

/// The keys a request writes.
fn written(r: &KvRequest) -> Vec<Key> {
    match r {
        KvRequest::Put { key, .. } => vec![*key],
        KvRequest::Transfer { from, to, .. } => vec![*from, to.key],
        KvRequest::Get { .. } | KvRequest::Core(_) => Vec::new(),
    }
}

/// A random workload request. A key in a home move's quiet window is
/// only read (home move rule 1).
fn next_request<M: SimMachine>(w: &mut World<M, KvSim>) -> KvRequest {
    let keys = w.keys();
    let key = keys[w.rng.gen_range(0..keys.len())];
    let pick = if w.home_quiet(key) { 0 } else { w.rng.gen_range(0..10) };
    match pick {
        0..=2 => KvRequest::Get { key },
        3..=6 => {
            w.work.next_value += 1;
            let known = w.work.versions.get(&key).copied().unwrap_or(0);
            let if_version = match w.rng.gen_range(0..3) {
                0 => None,
                1 => Some(known),
                _ => Some(known + 1),
            };
            KvRequest::Put { key, value: w.work.next_value, if_version }
        }
        _ => {
            let to = keys[w.rng.gen_range(0..keys.len())];
            if to == key || w.home_quiet(to) {
                KvRequest::Get { key }
            } else {
                let amount = w.rng.gen_range(1..=30);
                KvRequest::Transfer { from: key, to: KeyAt { key: to, dc: w.home_of(to) }, amount }
            }
        }
    }
}

/// Read the next key's final state, or finish.
fn next_final<M: SimMachine>(w: &mut World<M, KvSim>) {
    let Some(key) = w.work.final_queue.pop() else {
        w.finish();
        return;
    };
    let c = w.final_client();
    w.start_op(c, KvRequest::Get { key }, true, FINAL_DEADLINE);
}

impl SimEngine for KvSim {
    type Files = Kv;
    type Request = KvRequest;
    type Reply = KvReply;
    type Error = CoreError;
    /// True for a final read.
    type Purpose = bool;
    type Work = KvWork;
    type Record = KvRecord;
    type Final = KvFinal;

    const WORKLOAD: bool = false;

    fn next_request<M: SimMachine>(w: &mut World<M, Self>) -> KvRequest {
        next_request(w)
    }
    fn key_of(request: &KvRequest) -> Option<Key> {
        route_key(request)
    }
    fn refused(reply: &KvReply) -> Option<(CoreError, Retry)> {
        let KvReply::Err(e) = reply else { return None };
        let retry = match e {
            CoreError::NotLeader { hint } => Retry::NotLeader { hint: *hint },
            CoreError::Moved { .. } | CoreError::WrongDc => Retry::After(30),
            CoreError::RetryLater { ms } => Retry::After(u64::from(*ms)),
            CoreError::NotReady => Retry::After(50),
            _ => Retry::No,
        };
        Some((e.clone(), retry))
    }
    fn is_final(purpose: &bool) -> bool {
        *purpose
    }
    fn record<M: SimMachine>(w: &mut World<M, Self>, _id: u64, op: Op<Self>, reply: Option<KvReply>) {
        let seen = match &reply {
            Some(KvReply::Value { version, .. } | KvReply::Done { version } | KvReply::Conflict { version }) => Some(*version),
            _ => None,
        };
        if let Some(v) = seen.filter(|v| *v > 0) {
            let known = w.work.versions.entry(op.key).or_insert(0);
            *known = (*known).max(v);
        }
        let complete_ns = w.now;
        w.history.ops.push(KvRecord { request: op.request, invoke_ns: op.invoke, complete_ns, reply });
    }
    fn start_final_reads<M: SimMachine>(w: &mut World<M, Self>) {
        let mut keys = w.keys();
        keys.reverse();
        w.work.final_queue = keys;
        next_final(w);
    }
    fn final_step<M: SimMachine>(w: &mut World<M, Self>, op: Op<Self>, reply: Option<KvReply>) {
        match reply {
            Some(KvReply::Value { version, value, balance }) => {
                w.history.finals.insert(op.key, KvFinal { version, value, balance });
            }
            other => w.note(format!("final read of {:?} failed: {other:?}", op.key)),
        }
        next_final(w);
    }
    fn key_idle<M: SimMachine>(w: &World<M, Self>, b: Key) -> bool {
        !w.home_quiet(b) && !w.ops.values().any(|o| !o.purpose && written(&o.request).contains(&b))
    }
    fn finish(h: &mut History<KvRecord, KvFinal>) {
        h.ops.sort_by_key(|o| o.invoke_ns);
    }
    fn check(h: &History<KvRecord, KvFinal>) -> Vec<Violation> {
        check_kv(h)
    }
    fn keys(cfg: &SimConfig) -> Vec<Key> {
        (1..=cfg.keys + cfg.second_keys).map(plinth_kvtest::key).collect()
    }
    fn kind_letter(kind: u8) -> Option<char> {
        (kind == KV_KIND).then_some('k')
    }
}

// ----- checkers ----------------------------------------------------------------

/// Every kv checker, and the harness's own.
pub fn check_kv(h: &History<KvRecord, KvFinal>) -> Vec<Violation> {
    let mut v = h.lost_commits.clone();
    v.extend(check_single_active(h));
    v.extend(check_finals(h));
    v.extend(check_versions_rise(h));
    v.extend(check_acked_puts(h));
    v.extend(check_balance(h));
    v
}

/// Every key has a final read.
fn check_finals(h: &History<KvRecord, KvFinal>) -> Vec<Violation> {
    h.keys.iter().filter(|k| !h.finals.contains_key(k)).map(|k| Violation(format!("{k:?}: no final read"))).collect()
}

/// The version a reply shows for the key its request routes by.
fn seen_version(r: &KvRecord) -> Option<(Key, u64)> {
    let key = route_key(&r.request)?;
    match r.reply.as_ref()? {
        KvReply::Value { version, .. } | KvReply::Conflict { version } => Some((key, *version)),
        KvReply::Done { version } => Some((key, *version)),
        _ => None,
    }
}

/// Versions only rise: an operation that started after another ended sees
/// the key at a version no lower, and the final read at a version no lower
/// than any seen.
fn check_versions_rise(h: &History<KvRecord, KvFinal>) -> Vec<Violation> {
    let mut out = Vec::new();
    let mut by_key: BTreeMap<Key, Vec<(u64, u64, u64)>> = BTreeMap::new();
    for r in &h.ops {
        if let Some((k, v)) = seen_version(r) {
            by_key.entry(k).or_default().push((r.invoke_ns, r.complete_ns, v));
        }
    }
    for (k, seen) in &by_key {
        for a in seen {
            if let Some(b) = seen.iter().find(|b| b.0 > a.1 && b.2 < a.2) {
                out.push(Violation(format!("{k:?}: version {} seen after version {} (ended at {})", b.2, a.2, a.1)));
                break;
            }
        }
        let top = seen.iter().map(|s| s.2).max().unwrap_or(0);
        if let Some(f) = h.finals.get(k).filter(|f| f.version < top) {
            out.push(Violation(format!("{k:?}: final version {} below version {top} seen", f.version)));
        }
    }
    out
}

/// Every acknowledged put is visible or overwritten: the final version is
/// at least its version, and at its version the value is its value; no two
/// acknowledged puts of a key share a version with different values.
fn check_acked_puts(h: &History<KvRecord, KvFinal>) -> Vec<Violation> {
    let mut out = Vec::new();
    let mut at: BTreeMap<(Key, u64), u64> = BTreeMap::new();
    for r in &h.ops {
        let (KvRequest::Put { key, value, .. }, Some(KvReply::Done { version })) = (&r.request, &r.reply) else { continue };
        if let Some(other) = at.insert((*key, *version), *value).filter(|o| o != value) {
            out.push(Violation(format!("{key:?}: version {version} acked for values {other} and {value}")));
        }
        match h.finals.get(key) {
            Some(f) if f.version < *version => out.push(Violation(format!("{key:?}: acked put at version {version} lost (final {})", f.version))),
            Some(f) if f.version == *version && f.value != *value => {
                out.push(Violation(format!("{key:?}: final value {} at version {version}, acked {value}", f.value)))
            }
            _ => {}
        }
    }
    out
}

/// Total balance is conserved: every key that exists (version > 0) was
/// created with `INITIAL_BALANCE`, and transfers only move balance (a
/// credit to a missing key comes back). Checked only with every final read.
fn check_balance(h: &History<KvRecord, KvFinal>) -> Vec<Violation> {
    if h.keys.iter().any(|k| !h.finals.contains_key(k)) {
        return Vec::new();
    }
    let total: u64 = h.finals.values().map(|f| f.balance).sum();
    let keys = h.finals.values().filter(|f| f.version > 0).count() as u64;
    let blank = h.finals.iter().filter(|(_, f)| f.version == 0 && f.balance != 0).map(|(k, f)| Violation(format!("{k:?}: balance {} without a put", f.balance)));
    let mut out: Vec<Violation> = blank.collect();
    if total != keys * INITIAL_BALANCE {
        out.push(Violation(format!("total balance {total}, expected {} for {keys} keys", keys * INITIAL_BALANCE)));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_kvtest::key;

    fn put(k: u64, value: u64, version: u64, at: (u64, u64)) -> KvRecord {
        KvRecord { request: KvRequest::Put { key: key(k), value, if_version: None }, invoke_ns: at.0, complete_ns: at.1, reply: Some(KvReply::Done { version }) }
    }

    fn get(k: u64, version: u64, at: (u64, u64)) -> KvRecord {
        KvRecord { request: KvRequest::Get { key: key(k) }, invoke_ns: at.0, complete_ns: at.1, reply: Some(KvReply::Value { version, value: 0, balance: 0 }) }
    }

    fn history(ops: Vec<KvRecord>, finals: &[(u64, KvFinal)]) -> History<KvRecord, KvFinal> {
        History {
            ops,
            keys: finals.iter().map(|(k, _)| key(*k)).collect(),
            finals: finals.iter().map(|(k, f)| (key(*k), *f)).collect(),
            ..Default::default()
        }
    }

    const fn fin(version: u64, value: u64, balance: u64) -> KvFinal {
        KvFinal { version, value, balance }
    }

    #[test]
    fn a_good_history_passes_every_checker() {
        let ops = vec![put(1, 10, 1, (0, 5)), get(1, 1, (6, 7)), put(2, 20, 1, (8, 9)), put(1, 11, 2, (10, 12))];
        let h = history(ops, &[(1, fin(2, 11, 90)), (2, fin(1, 20, 110)), (3, fin(0, 0, 0))]);
        assert_eq!(check_kv(&h), Vec::<Violation>::new());
    }

    #[test]
    fn a_version_going_down_is_caught() {
        let h = history(vec![get(1, 3, (0, 5)), get(1, 2, (6, 7))], &[(1, fin(3, 0, 100))]);
        assert_eq!(check_versions_rise(&h).len(), 1);
        // Overlapping reads may see either order.
        let h = history(vec![get(1, 3, (0, 5)), get(1, 2, (4, 7))], &[(1, fin(3, 0, 100))]);
        assert!(check_versions_rise(&h).is_empty());
        let h = history(vec![get(1, 3, (0, 5))], &[(1, fin(2, 0, 100))]);
        assert_eq!(check_versions_rise(&h).len(), 1);
    }

    #[test]
    fn a_lost_or_changed_acked_put_is_caught() {
        let lost = history(vec![put(1, 10, 2, (0, 1))], &[(1, fin(1, 10, 100))]);
        assert_eq!(check_acked_puts(&lost).len(), 1);
        let changed = history(vec![put(1, 10, 2, (0, 1))], &[(1, fin(2, 11, 100))]);
        assert_eq!(check_acked_puts(&changed).len(), 1);
        let twice = history(vec![put(1, 10, 2, (0, 1)), put(1, 11, 2, (2, 3))], &[(1, fin(3, 12, 100))]);
        assert_eq!(check_acked_puts(&twice).len(), 1);
        let overwritten = history(vec![put(1, 10, 2, (0, 1))], &[(1, fin(3, 12, 100))]);
        assert!(check_acked_puts(&overwritten).is_empty());
        // A put with no known reply promises nothing.
        let unknown = history(vec![KvRecord { reply: None, ..put(1, 10, 2, (0, 1)) }], &[(1, fin(0, 0, 0))]);
        assert!(check_acked_puts(&unknown).is_empty());
    }

    #[test]
    fn balance_made_or_lost_is_caught() {
        let made = history(vec![], &[(1, fin(1, 0, 101)), (2, fin(1, 0, 100))]);
        assert_eq!(check_balance(&made).len(), 1);
        let on_missing = history(vec![], &[(1, fin(1, 0, 95)), (2, fin(0, 0, 5))]);
        assert_eq!(check_balance(&on_missing).len(), 1, "the total holds; the missing key's balance does not");
        let both = history(vec![], &[(1, fin(1, 0, 90)), (2, fin(0, 0, 5))]);
        assert_eq!(check_balance(&both).len(), 2);
        // Without every final read the total is not judged.
        let mut partial = history(vec![], &[(1, fin(1, 0, 3))]);
        partial.keys.push(key(2));
        assert!(check_balance(&partial).is_empty());
        assert_eq!(check_finals(&partial).len(), 1);
    }

    #[test]
    fn writes_name_both_keys_of_a_transfer() {
        let t = KvRequest::Transfer { from: key(1), to: KeyAt { key: key(2), dc: plinth_core::DcId(1) }, amount: 1 };
        assert_eq!(written(&t), vec![key(1), key(2)]);
        assert_eq!(route_key(&t), Some(key(1)));
        assert!(written(&KvRequest::Get { key: key(1) }).is_empty());
    }

    /// A whole run of the kv engine through `Node<Kv>` with faults, moves
    /// and member changes: every checker passes.
    #[test]
    fn kv_runs_clean_through_the_node_and_the_sim() {
        for seed in 1..=3 {
            let cfg = SimConfig { seed, moves: true, members: true, ..SimConfig::default() };
            let r = run(cfg);
            assert!(r.violations.is_empty(), "seed {seed}: {:?}\n{}", r.violations, r.history.notes.join("\n"));
            let acked = r.history.ops.iter().filter(|o| matches!(o.reply, Some(KvReply::Done { .. }))).count();
            let transfers = r.history.ops.iter().filter(|o| matches!(o.request, KvRequest::Transfer { .. }) && matches!(o.reply, Some(KvReply::Done { .. }))).count();
            assert!(acked > 20 && transfers > 5, "seed {seed}: {acked} acked writes, {transfers} transfers");
            assert_eq!(r.history.finals.len(), r.history.keys.len());
        }
    }

    /// The same with one voter per group, in both sync modes: no member
    /// changes, and with periodic sync only a power loss of the lone voter
    /// may take its last sync window.
    #[test]
    fn kv_runs_clean_with_one_voter_per_group() {
        let mut moved = 0;
        for seed in 1..=4 {
            for sync in [true, false] {
                let cfg = SimConfig { seed, sync_on_commit: Some(sync), voters: plinth_core::config::Voters::ONE, ..SimConfig::default() };
                let r = crate::run::<_, KvSim>(cfg, plinth_node::Node::<Kv>::new);
                assert!(r.violations.is_empty(), "seed {seed} sync {sync}: {:?}\n{}", r.violations, r.history.notes.join("\n"));
                assert!(!r.history.notes.iter().any(|n| n.contains("member change:")), "seed {seed}: a lone voter was changed");
                let acked = r.history.ops.iter().filter(|o| matches!(o.reply, Some(KvReply::Done { .. }))).count();
                assert!(acked > 20, "seed {seed} sync {sync}: {acked} acked writes");
                assert_eq!(r.history.finals.len(), r.history.keys.len());
                moved += r.history.notes.iter().filter(|n| n.contains("move of") && n.ends_with("finished")).count();
            }
        }
        assert!(moved > 0, "no vshard moved between 1-voter groups");
    }

    /// Under a heavier workload a lone voter's power loss in periodic-sync
    /// mode does lose its last sync window (seeds 124 and 129, found in a
    /// 150-seed sweep: 6 such seeds, none unallowed), and the run passes
    /// only through the lone-voter rule. The same seeds with sync on commit
    /// lose nothing.
    #[test]
    fn a_lone_voters_power_loss_loses_only_its_sync_window() {
        for seed in [124, 129] {
            for sync in [false, true] {
                let cfg = SimConfig { seed, sync_on_commit: Some(sync), voters: plinth_core::config::Voters::ONE, clients: 12, ops_per_client: 200, ..SimConfig::default() };
                let r = crate::run::<_, KvSim>(cfg, plinth_node::Node::<Kv>::new);
                assert!(r.violations.is_empty(), "seed {seed} sync {sync}: {:?}", r.violations);
                assert!(r.history.lost_commits.is_empty(), "seed {seed} sync {sync}: {:?}", r.history.lost_commits);
                assert_eq!(r.history.allowed_losses.is_empty(), sync, "seed {seed} sync {sync}: {:?}", r.history.allowed_losses);
            }
        }
    }
}
