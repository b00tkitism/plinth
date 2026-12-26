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
use plinth_core::request::CoreRequest;
use plinth_kvtest::{Kv, KvReply, KvRequest, KvState, INITIAL_BALANCE, KV_KIND};
use plinth_wire::FeedAnswer;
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
        KvRequest::Cursor { .. } | KvRequest::Core(_) => None,
    }
}

/// The keys a request writes.
fn written(r: &KvRequest) -> Vec<Key> {
    match r {
        KvRequest::Put { key, .. } => vec![*key],
        KvRequest::Transfer { from, to, .. } => vec![*from, to.key],
        KvRequest::Get { .. } | KvRequest::Cursor { .. } | KvRequest::Core(_) => Vec::new(),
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
    fn is_read(request: &KvRequest) -> bool {
        matches!(request, KvRequest::Get { .. })
    }
    fn refused(reply: &KvReply) -> Option<(CoreError, Retry)> {
        let KvReply::Err(e) = reply else { return None };
        let retry = match e {
            CoreError::NotLeader { hint } => Retry::NotLeader { hint: *hint },
            // Its reads go to the leader (or the copy): the leader is sure.
            CoreError::NoCopy { leader, .. } => Retry::NotLeader { hint: Some(*leader) },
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
    fn check_exact(h: &History<KvRecord, KvFinal>) -> Vec<Violation> {
        // A lossy rescue loses what a quorum held on disk too: entries sent
        // and applied whose records went with it.
        if h.lossy_rescue { Vec::new() } else { check_no_balance_made(h) }
    }
    fn split_allowed(h: &History<KvRecord, KvFinal>, found: Vec<Violation>) -> (Vec<Violation>, Vec<Violation>) {
        let explained = explained_by_losses(h);
        found.into_iter().partition(|v| !explained.contains(v))
    }
    fn keys(cfg: &SimConfig) -> Vec<Key> {
        (1..=cfg.keys + cfg.second_keys).map(plinth_kvtest::key).collect()
    }
    fn kind_letter(kind: u8) -> Option<char> {
        (kind == KV_KIND).then_some('k')
    }
    fn core_request(request: CoreRequest) -> Option<KvRequest> {
        Some(KvRequest::Core(request))
    }
    fn feed_answer(reply: KvReply) -> Result<FeedAnswer, Retry> {
        match reply {
            KvReply::Feed { chunks, not_leader, rewound } => Ok((chunks, not_leader, rewound)),
            other => Err(Self::refused(&other).map_or(Retry::No, |(_, retry)| retry)),
        }
    }
    fn feed_info_answer(reply: KvReply) -> Result<plinth_wire::FeedInfoAnswer, Retry> {
        match reply {
            KvReply::FeedInfo { infos, not_leader } => Ok((infos, not_leader)),
            other => Err(Self::refused(&other).map_or(Retry::No, |(_, retry)| retry)),
        }
    }
    /// A key's state, ordered by its `changes` (the kv feed's rule).
    fn feed_entry(bytes: &[u8], attached: &[&[u8]]) -> Option<(Key, u64, KvFinal)> {
        let s = KvState::from_entry(bytes, attached).ok()?;
        Some((s.key, s.changes, KvFinal { version: s.version, value: s.value, balance: s.balance }))
    }
    fn feed_matches(state: &KvFinal, read: &KvFinal) -> bool {
        state == read
    }
    /// The engine's read of a key it does not hold (a put creates one).
    fn feed_untouched(read: &KvFinal) -> bool {
        *read == KvFinal { version: 0, value: 0, balance: 0 }
    }
}

// ----- checkers ----------------------------------------------------------------

/// Every kv checker, and the harness's own.
pub fn check_kv(h: &History<KvRecord, KvFinal>) -> Vec<Violation> {
    let mut v = h.lost_commits.clone();
    v.extend(check_single_active(h));
    v.extend(check_finals(h));
    v.extend(check_versions_rise(h).into_iter().map(|(_, f)| f));
    v.extend(check_acked_puts(h).into_iter().map(|(_, f)| f));
    v.extend(check_read_values(h).into_iter().map(|(_, f)| f));
    v.extend(check_no_value_made(h));
    v.extend(check_balance(h));
    v
}

/// The findings an allowed loss explains: a lost acknowledged put (seen
/// by a read or not), and a version seen falling, of a key whose vshard
/// was active in a group that lost a window, up to the loss, while the key
/// was homed in that group's DC. Nothing
/// else: an outbox entry, an acknowledgement and a move go out only once
/// durable on a quorum, so a lost window takes no balance (but for a lossy
/// rescue), makes no vshard active twice and keeps every final read.
fn explained_by_losses(h: &History<KvRecord, KvFinal>) -> Vec<Violation> {
    let homed_in = |k: &Key, dc: plinth_core::DcId, at_ns: u64| match h.key_homes.get(k) {
        Some(dcs) => dcs.iter().rfind(|&&(at, _)| at <= at_ns).is_some_and(|&(_, home)| home == dc),
        None => h.key_homes.is_empty(),
    };
    let loss_dc = |l: &crate::history::AllowedLoss| {
        l.group.dc().or_else(|| {
            h.active
                .iter()
                .rev()
                .filter(|s| s.at_ns <= l.at_ns)
                .find_map(|s| s.active.iter().find(|a| a.2 == l.group).map(|a| a.1))
        })
    };
    let lossy = |k: &Key| {
        let v = k.vshard();
        h.allowed_losses.iter().any(|l| {
            let Some(dc) = loss_dc(l) else { return false };
            if !homed_in(k, dc, l.at_ns) {
                return false;
            }
            h.active
                .iter()
                .rfind(|s| s.at_ns <= l.at_ns && s.active.iter().any(|a| a.1 == dc && a.3 == v))
                .is_some_and(|s| s.active.iter().any(|a| a.1 == dc && a.2 == l.group && a.3 == v))
        })
    };
    let per_key = check_versions_rise(h).into_iter().chain(check_acked_puts(h)).chain(check_read_values(h));
    // A lossy rescue loses what a quorum held on disk too.
    let totals = if h.lossy_rescue { check_balance(h) } else { Vec::new() };
    per_key.filter(|(k, _)| lossy(k)).map(|(_, f)| f).chain(totals).collect()
}

/// Every key has a final read, but those in a vshard a lossy rescue lost.
fn check_finals(h: &History<KvRecord, KvFinal>) -> Vec<Violation> {
    h.keys.iter().filter(|k| !h.finals.contains_key(k) && !h.lost(**k)).map(|k| Violation(format!("{k:?}: no final read"))).collect()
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
fn check_versions_rise(h: &History<KvRecord, KvFinal>) -> Vec<(Key, Violation)> {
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
                out.push((*k, Violation(format!("{k:?}: version {} seen after version {} (ended at {})", b.2, a.2, a.1))));
                break;
            }
        }
        let top = seen.iter().map(|s| s.2).max().unwrap_or(0);
        if let Some(f) = h.finals.get(k).filter(|f| f.version < top) {
            out.push((*k, Violation(format!("{k:?}: final version {} below version {top} seen", f.version))));
        }
    }
    out
}

/// Every acknowledged put is visible or overwritten: the final version is
/// at least its version, and at its version the value is its value; no two
/// acknowledged puts of a key share a version with different values.
fn check_acked_puts(h: &History<KvRecord, KvFinal>) -> Vec<(Key, Violation)> {
    let mut out = Vec::new();
    let mut at: BTreeMap<(Key, u64), u64> = BTreeMap::new();
    for r in &h.ops {
        let (KvRequest::Put { key, value, .. }, Some(KvReply::Done { version })) = (&r.request, &r.reply) else { continue };
        if let Some(other) = at.insert((*key, *version), *value).filter(|o| o != value) {
            out.push((*key, Violation(format!("{key:?}: version {version} acked for values {other} and {value}"))));
        }
        match h.finals.get(key) {
            Some(f) if f.version < *version => out.push((*key, Violation(format!("{key:?}: acked put at version {version} lost (final {})", f.version)))),
            Some(f) if f.version == *version && f.value != *value => {
                out.push((*key, Violation(format!("{key:?}: final value {} at version {version}, acked {value}", f.value))))
            }
            _ => {}
        }
    }
    out
}

/// A read at the version of an acknowledged put shows that put's value.
fn check_read_values(h: &History<KvRecord, KvFinal>) -> Vec<(Key, Violation)> {
    let mut acked: BTreeMap<(Key, u64), u64> = BTreeMap::new();
    for r in &h.ops {
        if let (KvRequest::Put { key, value, .. }, Some(KvReply::Done { version })) = (&r.request, &r.reply) {
            acked.insert((*key, *version), *value);
        }
    }
    let mut out = Vec::new();
    for (r, key, version, value) in reads(h) {
        if let Some(put) = acked.get(&(key, version)).filter(|put| **put != value) {
            out.push((key, Violation(format!("{key:?}: read value {value} at version {version}, acked {put} (read ended at {})", r.complete_ns))));
        }
    }
    out
}

/// A read shows a value some put of its key asked for before the read
/// ended (a transfer leaves the value).
fn check_no_value_made(h: &History<KvRecord, KvFinal>) -> Vec<Violation> {
    let mut asked: BTreeMap<(Key, u64), u64> = BTreeMap::new();
    for r in &h.ops {
        if let KvRequest::Put { key, value, .. } = r.request {
            asked.insert((key, value), r.invoke_ns);
        }
    }
    let mut out = Vec::new();
    for (r, key, version, value) in reads(h) {
        let written = asked.get(&(key, value)).is_some_and(|at| *at <= r.complete_ns);
        if !written && (version, value) != (0, 0) {
            out.push(Violation(format!("{key:?}: read value {value} at version {version}, which no put asked for")));
        }
    }
    out
}

/// Every answered read: its record, key, version and value.
fn reads(h: &History<KvRecord, KvFinal>) -> impl Iterator<Item = (&KvRecord, Key, u64, u64)> {
    h.ops.iter().filter_map(|r| match (&r.request, &r.reply) {
        (KvRequest::Get { key }, Some(KvReply::Value { version, value, .. })) => Some((r, *key, *version, *value)),
        _ => None,
    })
}

/// The total balance of every final read and the total expected (every
/// key that exists, version > 0, was created with `INITIAL_BALANCE`);
/// `None` without every final read.
fn balance_totals(h: &History<KvRecord, KvFinal>) -> Option<(u64, u64, u64)> {
    if h.keys.iter().any(|k| !h.finals.contains_key(k)) {
        return None;
    }
    let total: u64 = h.finals.values().map(|f| f.balance).sum();
    let keys = h.finals.values().filter(|f| f.version > 0).count() as u64;
    Some((total, keys * INITIAL_BALANCE, keys))
}

/// Total balance is not lost: transfers only move balance (a credit to a
/// missing key comes back), and a key without a put holds none. Checked
/// only with every final read. A total above the expected one is
/// `check_no_balance_made`'s.
fn check_balance(h: &History<KvRecord, KvFinal>) -> Vec<Violation> {
    let Some((total, expected, keys)) = balance_totals(h) else { return Vec::new() };
    let blank = h.finals.iter().filter(|(_, f)| f.version == 0 && f.balance != 0).map(|(k, f)| Violation(format!("{k:?}: balance {} without a put", f.balance)));
    let mut out: Vec<Violation> = blank.collect();
    if total < expected {
        out.push(Violation(format!("total balance {total}, expected {expected} for {keys} keys")));
    }
    out
}

/// No balance is made, even after an allowed loss (`SimEngine::check_exact`):
/// a debit's credit goes out only once the debit is durable, and applies
/// once. A credit applied twice, or applied for a debit its group lost,
/// raises the total above the expected one.
fn check_no_balance_made(h: &History<KvRecord, KvFinal>) -> Vec<Violation> {
    match balance_totals(h) {
        Some((total, expected, keys)) if total > expected => vec![Violation(format!("total balance {total} made: expected {expected} for {keys} keys"))],
        _ => Vec::new(),
    }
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

    /// A key never created reads as version 0, value 0 and balance 0 (the
    /// engine's answer for a key it does not hold): the feed has nothing
    /// to say about it. A key that was put once has changed.
    #[test]
    fn only_a_never_created_key_is_untouched() {
        assert!(KvSim::feed_untouched(&fin(0, 0, 0)));
        assert!(!KvSim::feed_untouched(&fin(1, 0, INITIAL_BALANCE)));
        assert!(!KvSim::feed_untouched(&fin(0, 0, INITIAL_BALANCE + 5)));
    }

    /// `get`, with the value it read.
    fn get_value(k: u64, version: u64, value: u64, at: (u64, u64)) -> KvRecord {
        KvRecord { reply: Some(KvReply::Value { version, value, balance: 0 }), ..get(k, version, at) }
    }

    #[test]
    fn a_read_of_another_value_is_caught() {
        let puts = [put(1, 10, 1, (0, 5)), put(1, 11, 2, (10, 12))];
        let read = |g: KvRecord| {
            let h = history(puts.iter().cloned().chain([g]).collect(), &[]);
            (check_read_values(&h).len(), check_no_value_made(&h).len())
        };
        assert_eq!(read(get_value(1, 2, 11, (13, 14))), (0, 0));
        assert_eq!(read(get_value(1, 3, 11, (13, 14))), (0, 0), "a transfer leaves the value");
        assert_eq!(read(get_value(1, 0, 0, (13, 14))), (0, 0), "never written");
        assert_eq!(read(get_value(1, 2, 10, (13, 14))), (1, 0), "not what was acknowledged at version 2");
        assert_eq!(read(get_value(1, 3, 12, (13, 14))), (0, 1), "no put asked for 12");
        assert_eq!(read(get_value(1, 2, 11, (6, 7))), (0, 1), "read before it was asked for");
    }

    #[test]
    fn a_good_history_passes_every_checker() {
        let ops = vec![put(1, 10, 1, (0, 5)), get_value(1, 1, 10, (6, 7)), put(2, 20, 1, (8, 9)), put(1, 11, 2, (10, 12))];
        let h = history(ops, &[(1, fin(2, 11, 90)), (2, fin(1, 20, 110)), (3, fin(0, 0, 0))]);
        assert_eq!(check_kv(&h), Vec::<Violation>::new());
    }

    /// A run's verdict holds what each of these checks found. An allowed
    /// loss explains only the read of a lost version's value and an upload
    /// of its group S3 never took, not a value nobody wrote and not what
    /// never finished.
    #[test]
    fn a_wrong_read_a_made_up_value_and_a_stuck_change_fail_the_run() {
        use crate::history::{ActiveSample, AllowedLoss};
        use plinth_core::{DcId, GroupId, NodeId};
        let unknown = KvRecord { reply: None, ..put(1, 11, 2, (0, 9)) };
        let ops = vec![put(1, 10, 1, (0, 1)), unknown, get_value(1, 1, 11, (4, 5)), put(2, 20, 1, (6, 7)), get_value(2, 2, 77, (8, 9))];
        let mut h = history(ops, &[(1, fin(2, 11, INITIAL_BALANCE)), (2, fin(2, 20, INITIAL_BALANCE))]);
        h.stuck.push(Violation("a member change still running".into()));
        h.unstored.push((GroupId(7), Violation("upload never finished".into())));
        h.unstored.push((GroupId(9), Violation("another group's upload never finished".into())));
        let (failed, allowed) = crate::judge::<KvSim>(&h);
        let has = |found: &[Violation], what: &str| found.iter().any(|v| v.0.contains(what));
        assert_eq!((failed.len(), allowed.len()), (5, 0), "{failed:?}");
        for what in ["read value 11 at version 1, acked 10", "read value 77 at version 2, which no put asked for", "still running", "never finished"] {
            assert!(has(&failed, what), "{what}: {failed:?}");
        }
        let served = |k: u64| (NodeId(1), DcId(1), GroupId(7), key(k).vshard());
        h.active.push(ActiveSample { at_ns: 0, active: vec![served(1), served(2)] });
        h.allowed_losses.push(AllowedLoss { group: GroupId(7), at_ns: 20, what: "lost".into() });
        let (failed, allowed) = crate::judge::<KvSim>(&h);
        assert_eq!((failed.len(), allowed.len()), (3, 2), "{failed:?} {allowed:?}");
        assert!(has(&allowed, "read value 11 at version 1, acked 10") && has(&allowed, "upload never finished"), "{allowed:?}");
        assert!(has(&failed, "another group's upload"), "its group lost nothing: {failed:?}");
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

    /// Seed 420 lost 49 balance while another group's loss was allowed, and
    /// passed: any allowed loss excused every finding. Now a loss explains
    /// only lost puts of keys its group served, and never lost balance.
    #[test]
    fn an_allowed_loss_explains_only_what_its_group_served() {
        use crate::history::{ActiveSample, AllowedLoss};
        use plinth_core::{DcId, GroupId, NodeId};
        let ops = vec![put(1, 10, 2, (0, 1)), put(2, 20, 2, (0, 1))];
        let mut h = history(ops, &[(1, fin(1, 10, INITIAL_BALANCE)), (2, fin(1, 20, INITIAL_BALANCE - 49))]);
        let served = |k: u64, g: u64| (NodeId(1), DcId(1), GroupId(g), key(k).vshard());
        h.active.push(ActiveSample { at_ns: 0, active: vec![served(1, 7), served(2, 8)] });
        h.allowed_losses.push(AllowedLoss { group: GroupId(7), at_ns: 5, what: "lost".into() });
        let (failed, allowed) = KvSim::split_allowed(&h, check_kv(&h));
        assert_eq!(allowed.len(), 2, "{allowed:?}");
        assert!(allowed.iter().all(|v| v.0.contains(&format!("{:?}:", key(1)))), "{allowed:?}");
        assert_eq!(failed.len(), 3, "key 2's lost put (seen twice) and the lost balance: {failed:?}");
        // The group served key 1 only after the loss.
        h.active[0].at_ns = 6;
        let (failed, allowed) = KvSim::split_allowed(&h, check_kv(&h));
        assert_eq!((failed.len(), allowed.len()), (5, 0), "{failed:?}");
    }

    /// Every DC serves every workload vshard so keys can move home across DCs:
    /// an allowed loss in another DC must not excuse violations on a key that
    /// was never homed there.
    #[test]
    fn an_allowed_loss_in_another_dc_does_not_excuse_a_key() {
        use crate::history::{ActiveSample, AllowedLoss};
        use plinth_core::{DcId, NodeId};
        let mut w = world(SimConfig { dcs: 2, nodes: 3, groups: 1, keys: 1, second_keys: 0, ..SimConfig::default() });
        assert_eq!(w.home_of(key(1)), DcId(1));
        let g1 = w.group_in(DcId(1), key(1)).expect("key 1 vshard in DC 1");
        let g2 = w.group_in(DcId(2), key(1)).expect("key 1 vshard in DC 2");
        w.history.ops.push(put(1, 10, 2, (0, 1)));
        w.history.finals.insert(key(1), fin(1, 10, INITIAL_BALANCE));
        let n1 = NodeId::in_dc(DcId(1), 1).expect("node 1 in DC 1");
        let n2 = NodeId::in_dc(DcId(2), 1).expect("node 1 in DC 2");
        w.history.active.push(ActiveSample { at_ns: 0, active: vec![(n1, DcId(1), g1, key(1).vshard()), (n2, DcId(2), g2, key(1).vshard())] });
        w.history.allowed_losses.push(AllowedLoss { group: g2, at_ns: 5, what: "dc2 lost".into() });
        let h = w.into_history();
        let (failed, allowed) = KvSim::split_allowed(&h, check_kv(&h));
        assert!(allowed.is_empty(), "DC 2 loss excused DC 1 key: {allowed:?}");
        assert_eq!(failed.len(), 2, "{failed:?}");
        // A loss in key 1's own home DC does explain them.
        let mut own = h;
        own.allowed_losses[0].group = g1;
        let (failed, allowed) = KvSim::split_allowed(&own, check_kv(&own));
        assert!(failed.is_empty(), "{failed:?}");
        assert_eq!(allowed.len(), 2, "{allowed:?}");
    }

    /// A home move into DC 2 explains a loss in DC 2 only at or after the move,
    /// never an earlier loss in DC 2 before the key lived there.
    #[test]
    fn an_allowed_loss_explains_a_moved_key_only_after_it_moved_there() {
        use crate::history::{ActiveSample, AllowedLoss};
        use plinth_core::{DcId, GroupId, NodeId};
        let mut h = history(vec![put(1, 10, 2, (0, 1))], &[(1, fin(1, 10, INITIAL_BALANCE))]);
        let g2 = GroupId::in_dc(DcId(2), 1).expect("group 1 in DC 2");
        let n2 = NodeId::in_dc(DcId(2), 1).expect("node 1 in DC 2");
        h.key_homes.insert(key(1), vec![(0, DcId(1)), (10, DcId(2))]);
        h.active.push(ActiveSample { at_ns: 0, active: vec![(n2, DcId(2), g2, key(1).vshard())] });
        h.allowed_losses.push(AllowedLoss { group: g2, at_ns: 5, what: "early dc2 lost".into() });
        let (failed, allowed) = KvSim::split_allowed(&h, check_kv(&h));
        assert_eq!((failed.len(), allowed.len()), (2, 0), "{failed:?} {allowed:?}");
        h.allowed_losses[0].at_ns = 10;
        let (failed, allowed) = KvSim::split_allowed(&h, check_kv(&h));
        assert_eq!((failed.len(), allowed.len()), (0, 2), "{failed:?} {allowed:?}");
    }

    /// A home move out of DC 1 stops later DC 1 losses from excusing violations
    /// on the key (which is now homed in DC 2).
    #[test]
    fn an_allowed_loss_in_old_dc_after_home_move_does_not_excuse_a_key() {
        use crate::history::{ActiveSample, AllowedLoss};
        use plinth_core::{DcId, GroupId, NodeId};
        let mut h = history(vec![put(1, 10, 2, (0, 1))], &[(1, fin(1, 10, INITIAL_BALANCE))]);
        let g1 = GroupId::in_dc(DcId(1), 1).expect("group 1 in DC 1");
        let n1 = NodeId::in_dc(DcId(1), 1).expect("node 1 in DC 1");
        h.key_homes.insert(key(1), vec![(0, DcId(1)), (10, DcId(2))]);
        h.active.push(ActiveSample { at_ns: 0, active: vec![(n1, DcId(1), g1, key(1).vshard())] });
        // Loss in old DC 1 at t = 50 (after key moved to DC 2 at t = 10): must not excuse.
        h.allowed_losses.push(AllowedLoss { group: g1, at_ns: 50, what: "late dc1 lost".into() });
        let (failed, allowed) = KvSim::split_allowed(&h, check_kv(&h));
        assert_eq!((failed.len(), allowed.len()), (2, 0), "{failed:?} {allowed:?}");
        // Loss in old DC 1 at t = 5 (before key moved at t = 10): does excuse.
        h.allowed_losses[0].at_ns = 5;
        let (failed, allowed) = KvSim::split_allowed(&h, check_kv(&h));
        assert_eq!((failed.len(), allowed.len()), (0, 2), "{failed:?} {allowed:?}");
        // Key moves back to DC 1 at t = 30; loss in DC 1 at t = 50 excuses again.
        h.key_homes.get_mut(&key(1)).unwrap().push((30, DcId(1)));
        h.allowed_losses[0].at_ns = 50;
        let (failed, allowed) = KvSim::split_allowed(&h, check_kv(&h));
        assert_eq!((failed.len(), allowed.len()), (0, 2), "{failed:?} {allowed:?}");
    }

    /// An intra-DC vshard move from `g1` to `g2` stops later losses in `g1`
    /// from excusing violations on keys of that vshard (now served by `g2`),
    /// while a loss in `g1` before the move, a loss in `g2` while `g2` is
    /// leaderless after the move, or a loss in `g1` after the vshard moves
    /// back still excuses them.
    #[test]
    fn an_allowed_loss_in_old_group_after_vshard_move_does_not_excuse_a_key() {
        use crate::history::{ActiveSample, AllowedLoss};
        use plinth_core::{DcId, GroupId, NodeId};
        let mut h = history(vec![put(1, 10, 2, (0, 1))], &[(1, fin(1, 10, INITIAL_BALANCE))]);
        let g1 = GroupId::in_dc(DcId(1), 1).expect("group 1 in DC 1");
        let g2 = GroupId::in_dc(DcId(1), 2).expect("group 2 in DC 1");
        let n1 = NodeId::in_dc(DcId(1), 1).expect("node 1 in DC 1");
        let n2 = NodeId::in_dc(DcId(1), 2).expect("node 2 in DC 1");
        let v = key(1).vshard();
        h.key_homes.insert(key(1), vec![(0, DcId(1))]);
        h.active.push(ActiveSample { at_ns: 0, active: vec![(n1, DcId(1), g1, v)] });
        h.active.push(ActiveSample { at_ns: 10, active: vec![(n2, DcId(1), g2, v)] });
        // Loss in old group g1 at t = 50 (after v moved to g2 at t = 10): must not excuse.
        h.allowed_losses.push(AllowedLoss { group: g1, at_ns: 50, what: "late g1 lost".into() });
        let (failed, allowed) = KvSim::split_allowed(&h, check_kv(&h));
        assert_eq!((failed.len(), allowed.len()), (2, 0), "{failed:?} {allowed:?}");
        // Loss in old group g1 at t = 5 (before v moved at t = 10): does excuse.
        h.allowed_losses[0].at_ns = 5;
        let (failed, allowed) = KvSim::split_allowed(&h, check_kv(&h));
        assert_eq!((failed.len(), allowed.len()), (0, 2), "{failed:?} {allowed:?}");
        // Loss in new owner g2 at t = 50 even if a later sample at t = 20 saw no DC1 owner for v: does excuse.
        h.active.push(ActiveSample { at_ns: 20, active: vec![] });
        h.allowed_losses[0] = AllowedLoss { group: g2, at_ns: 50, what: "g2 lost while down".into() };
        let (failed, allowed) = KvSim::split_allowed(&h, check_kv(&h));
        assert_eq!((failed.len(), allowed.len()), (0, 2), "{failed:?} {allowed:?}");
        // v moves back to g1 at t = 30; loss in g1 at t = 50 excuses again.
        h.active.push(ActiveSample { at_ns: 30, active: vec![(n1, DcId(1), g1, v)] });
        h.allowed_losses[0] = AllowedLoss { group: g1, at_ns: 50, what: "g1 lost after return".into() };
        let (failed, allowed) = KvSim::split_allowed(&h, check_kv(&h));
        assert_eq!((failed.len(), allowed.len()), (0, 2), "{failed:?} {allowed:?}");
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
        assert!(check_balance(&made).is_empty(), "made is check_no_balance_made's");
        assert_eq!(check_no_balance_made(&made).len(), 1);
        let lost = history(vec![], &[(1, fin(1, 0, 99)), (2, fin(1, 0, 100))]);
        assert_eq!(check_balance(&lost).len(), 1);
        assert!(check_no_balance_made(&lost).is_empty(), "a lost credit may be an allowed loss");
        let on_missing = history(vec![], &[(1, fin(1, 0, 95)), (2, fin(0, 0, 5))]);
        assert_eq!(check_balance(&on_missing).len(), 1, "the total holds; the missing key's balance does not");
        let both = history(vec![], &[(1, fin(1, 0, 90)), (2, fin(0, 0, 5))]);
        assert_eq!(check_balance(&both).len(), 2);
        // Without every final read the total is not judged.
        let mut partial = history(vec![], &[(1, fin(1, 0, 3))]);
        partial.keys.push(key(2));
        assert!(check_balance(&partial).is_empty());
        assert!(check_no_balance_made(&partial).is_empty());
        assert_eq!(check_finals(&partial).len(), 1);
    }

    #[test]
    fn writes_name_both_keys_of_a_transfer() {
        let t = KvRequest::Transfer { from: key(1), to: KeyAt { key: key(2), dc: plinth_core::DcId(1) }, amount: 1 };
        assert_eq!(written(&t), vec![key(1), key(2)]);
        assert_eq!(route_key(&t), Some(key(1)));
        assert!(written(&KvRequest::Get { key: key(1) }).is_empty());
    }

    /// An upload that never ends holds snapshots and trims back and fails no
    /// read: the run fails for it.
    #[test]
    fn an_upload_that_never_ends_fails_the_run() {
        let r = run(SimConfig { upload_refusals: 1.0, ..SimConfig::default() });
        assert!(r.violations.iter().any(|v| v.0.contains("not stored 300 s after the faults ended")), "{:?}", r.violations);
    }

    /// An engine that exits after a fatal error at every start once the
    /// faults ended.
    struct Dies {
        node: plinth_node::Node<Kv>,
        /// Not before this wall time (`None`: this one never).
        from: Option<u64>,
        dead: bool,
    }

    impl plinth_core::io::Machine for Dies {
        fn handle(&mut self, now: plinth_core::Mono, wall: u64, input: plinth_core::io::Input, out: &mut Vec<plinth_core::io::Output>) {
            self.dead |= self.from.is_some_and(|t| wall > t);
            self.node.handle(now, wall, input, out);
        }
        fn should_exit(&self) -> bool {
            self.dead || self.node.should_exit()
        }
        fn wants_idle(&self) -> bool {
            self.node.wants_idle()
        }
        fn idle(&mut self, now: plinth_core::Mono, wall: u64, out: &mut Vec<plinth_core::io::Output>) {
            self.node.idle(now, wall, out);
        }
    }

    impl SimMachine for Dies {
        fn debug_active(&self) -> Vec<(plinth_core::GroupId, plinth_core::VShardId)> {
            self.node.debug_active()
        }
        fn debug_raft(&self) -> Vec<(plinth_core::GroupId, plinth_node::RaftView)> {
            self.node.debug_raft()
        }
        fn debug_voters(&self, group: plinth_core::GroupId) -> Vec<plinth_core::NodeId> {
            self.node.debug_voters(group)
        }
        fn debug_term(&self, group: plinth_core::GroupId, index: u64) -> Option<u64> {
            self.node.debug_term(group, index)
        }
    }

    /// One member that cannot run any more on a healthy cluster fails the
    /// run, though its group serves every read without it.
    #[test]
    fn an_engine_that_keeps_dying_fails_the_run() {
        let run = |dies: bool| {
            // Short: hardly a file gets damaged, which excuses one death each.
            // No member is taken out: of the two left, the other cannot serve alone.
            let cfg = SimConfig { duration_ms: 5_000, members: false, ..SimConfig::default() };
            // The faults have ended by then, and the last restart after them.
            let from = crate::world::WALL_BASE_MS + 2_000 + cfg.duration_ms + 4_000;
            crate::run::<_, KvSim>(cfg, move |c, seed| {
                let from = (dies && Some(c.node) == plinth_core::NodeId::in_dc(plinth_core::DcId(1), 1)).then_some(from);
                Dies { node: plinth_node::Node::<Kv>::new(c, seed), from, dead: false }
            })
        };
        assert_eq!(run(false).violations, []);
        let r = run(true);
        assert!(!r.violations.is_empty() && r.violations.iter().all(|v| v.0 == "node 1 exits after a fatal error in a healthy cluster"), "{:?}", r.violations);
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

    /// Files damaged on the nodes' disks and objects S3 loses: the checkers
    /// find nothing, and together the seeds take every way a file heals (S3's
    /// copy, another leader that writes it again, another member's copy). Old
    /// snapshots are deleted from S3 meanwhile.
    #[test]
    fn seeds_heal_damaged_files_and_lost_objects() {
        let mut total = crate::BlockStats::default();
        for seed in 1..=20 {
            // The feed's reader reads the segments back.
            let cfg = SimConfig { seed, feed: true, ..SimConfig::default() };
            let r = crate::run::<_, KvSim>(cfg, plinth_node::Node::<Kv>::new);
            assert!(r.violations.is_empty(), "seed {seed}: {:?}", r.violations);
            let b = r.blocks;
            let add = |sum: &mut u64, n: u64| *sum += n;
            add(&mut total.damaged, b.damaged);
            add(&mut total.named, b.named);
            add(&mut total.healed, b.healed);
            add(&mut total.not_healed, b.not_healed);
            add(&mut total.lost, b.lost);
            add(&mut total.stored_again, b.stored_again);
            add(&mut total.pruned, b.pruned);
        }
        let seen = [total.damaged, total.named, total.healed, total.not_healed, total.lost, total.stored_again, total.pruned];
        assert!(seen.iter().all(|n| *n > 0), "{total:?}");
    }

    /// Engines die, for good or for long, or are emptied, and the planner
    /// (that ends now and then) moves their copies to others: the checkers
    /// find nothing, and at the end every group has its three voters.
    #[test]
    fn copies_of_dead_and_emptied_engines_are_made_again() {
        let base = SimConfig::default();
        let mut seen = [0; 4];
        for seed in 1..=12 {
            let extra = crate::Extra { copies: true, ..base.extra };
            let cfg = SimConfig { seed, nodes: 5, extra, ..base.clone() };
            let r = crate::run::<_, KvSim>(cfg, plinth_node::Node::<Kv>::new);
            assert!(r.violations.is_empty(), "seed {seed}: {:?}", r.violations);
            for (n, what) in seen.iter_mut().zip(["dies for good", "is emptied", "moved from nodes", "the planner ends"]) {
                *n += r.history.notes.iter().filter(|l| l.contains(what)).count();
            }
        }
        assert!(seen.iter().all(|n| *n > 0) && seen[2] > 24, "{seen:?}");
    }

    /// A DC gets from one voter per group to three under load: one server gets
    /// others, or each of several changes in turn. Engines crash, die and lose
    /// power meanwhile, and the planner ends now and then: the checkers find
    /// nothing, and at the end every group has its three voters.
    #[test]
    fn groups_of_one_voter_get_to_three() {
        let base = SimConfig::default();
        let mut seen = [0; 5];
        for seed in 1..=16 {
            let extra = crate::Extra { copies: true, grows: true, ..base.extra };
            let cfg = SimConfig { seed, nodes: 4, extra, ..base.clone() };
            let r = crate::run::<_, KvSim>(cfg, plinth_node::Node::<Kv>::new);
            assert!(r.violations.is_empty(), "seed {seed}: {:?}\n{}", r.violations, r.history.notes.join("\n"));
            for (n, what) in seen.iter_mut().zip(["with three voters per group (sync_on_commit=true", "with three voters per group (sync_on_commit=false", "moved from nodes", "dies for", "the planner ends"]) {
                *n += r.history.notes.iter().filter(|l| l.contains(what)).count();
            }
        }
        assert!(seen.iter().all(|n| *n > 0), "{seen:?}");
    }

    /// The same with one voter per group (which syncs on commit): no
    /// member changes.
    #[test]
    fn kv_runs_clean_with_one_voter_per_group() {
        let mut moved = 0;
        for seed in 1..=8 {
            let cfg = SimConfig { seed, voters: plinth_core::config::Voters::ONE, ..SimConfig::default() };
            let r = crate::run::<_, KvSim>(cfg, plinth_node::Node::<Kv>::new);
            assert!(r.violations.is_empty(), "seed {seed}: {:?}\n{}", r.violations, r.history.notes.join("\n"));
            assert!(!r.history.notes.iter().any(|n| n.contains("member change:")), "seed {seed}: a lone voter was changed");
            assert!(r.history.notes.first().is_some_and(|n| n.contains("sync_on_commit=true")), "seed {seed}: one voter syncs on commit");
            let acked = r.history.ops.iter().filter(|o| matches!(o.reply, Some(KvReply::Done { .. }))).count();
            assert!(acked > 20, "seed {seed}: {acked} acked writes");
            assert_eq!(r.history.finals.len(), r.history.keys.len());
            moved += r.history.notes.iter().filter(|n| n.contains("move of") && n.ends_with("finished")).count();
        }
        assert!(moved > 0, "no vshard moved between 1-voter groups");
    }

    /// Two DCs, one voter per group: seeds 8, 16 and 20 (then with
    /// periodic sync, which 1-voter engines now refuse) lost balance (1991,
    /// 1865 and 1901 of 2000) when a key homed from the other DC was never
    /// let go (its old group was never asked whether it was drained: no
    /// member list of another DC is held). Clean now.
    #[test]
    fn keys_homed_across_dcs_keep_the_balance_with_lone_voters() {
        for seed in [8, 16, 20] {
            let cfg = SimConfig { seed, sync_on_commit: Some(true), voters: plinth_core::config::Voters::ONE, clients: 12, ops_per_client: 200, ..SimConfig::default() };
            let r = crate::run::<_, KvSim>(cfg, plinth_node::Node::<Kv>::new);
            assert!(r.violations.is_empty(), "seed {seed}: {:?}", r.violations);
            assert!(r.history.notes.iter().any(|n| n.contains("home move of")), "seed {seed}: no home move");
        }
    }

    /// Both levels of the RAM cache, every clean unit dropped after each
    /// event: the same checkers pass, every step found its unit in RAM, and
    /// units were read back from the snapshot files.
    #[test]
    fn kv_with_units_out_of_ram_runs_clean() {
        fn run<E: plinth_node::NodeEngine>(seed: u64) {
            let cfg = SimConfig { seed, moves: true, members: true, evict_stress: true, ..SimConfig::default() };
            let r = crate::run::<_, KvSim>(cfg, plinth_node::Node::<E>::new);
            let mode = <E::Unit as plinth_state::store::Unit>::EVICT;
            assert!(r.violations.is_empty(), "seed {seed} {mode:?}: {:?}\n{}", r.violations, r.history.notes.join("\n"));
            let (loads, violations) = r.cache;
            assert_eq!(violations, 0, "seed {seed}: a step met a unit out of RAM");
            assert!(loads > 0, "seed {seed}: no unit was read back");
        }
        for seed in 1..=8 {
            run::<plinth_kvtest::KvCache>(seed);
            run::<plinth_kvtest::KvIndexed>(seed);
        }
    }

    /// Both levels of the RAM cache with one voter per group, with moves
    /// and faults, every clean unit dropped after each event: the same
    /// checkers pass and every step found its unit in RAM.
    #[test]
    fn kv_with_units_out_of_ram_runs_clean_with_one_voter() {
        fn run<E: plinth_node::NodeEngine>(seed: u64, sync: bool) {
            let voters = plinth_core::config::Voters::ONE;
            let cfg = SimConfig { seed, moves: true, faults: true, evict_stress: true, sync_on_commit: Some(sync), voters, ..SimConfig::default() };
            let r = crate::run::<_, KvSim>(cfg, plinth_node::Node::<E>::new);
            let mode = <E::Unit as plinth_state::store::Unit>::EVICT;
            assert!(r.violations.is_empty(), "seed {seed} sync {sync} {mode:?}: {:?}\n{}", r.violations, r.history.notes.join("\n"));
            let (loads, violations) = r.cache;
            assert_eq!(violations, 0, "seed {seed} sync {sync} {mode:?}: a step met a unit out of RAM");
            assert!(loads > 0, "seed {seed} sync {sync} {mode:?}: no unit was read back");
        }
        for seed in 1..=12 {
            run::<plinth_kvtest::KvCache>(seed, true);
            run::<plinth_kvtest::KvIndexed>(seed, true);
        }
    }

    /// A run of kvtest in probe mode (`PATHS`), every clean unit dropped
    /// after each event: no step of those paths met a unit out of RAM.
    fn probe_run<const PER_KEY: bool, const PATHS: u8>(seed: u64) {
        let disk_files = vec![(plinth_kvtest::PROBE_PATH.to_string(), vec![0])];
        let cfg = SimConfig { seed, moves: true, members: true, evict_stress: true, disk_files, ..SimConfig::default() };
        let r = crate::run::<_, KvSim>(cfg, plinth_node::Node::<plinth_kvtest::KvProbe<PER_KEY, PATHS>>::new);
        let (loads, violations) = r.cache;
        assert_eq!(violations, 0, "seed {seed} per_key {PER_KEY} paths {PATHS}: a step met a unit out of RAM");
        assert!(r.violations.is_empty(), "seed {seed} per_key {PER_KEY} paths {PATHS}: {:?}\n{}", r.violations, r.history.notes.join("\n"));
        assert!(loads > 0, "seed {seed}: no unit was read back");
        let acked = r.history.ops.iter().filter(|o| matches!(o.reply, Some(KvReply::Done { .. }))).count();
        let read = r.history.ops.iter().filter(|o| matches!(o.reply, Some(KvReply::Value { .. }))).count();
        assert!(acked > 20 && read > 5, "seed {seed} paths {PATHS}: {acked} acked writes, {read} reads in {} events", r.events);
    }

    /// One run of the sweep's setup (moves, members, faults, every clean
    /// unit dropped after each event): failures as text, none if it passed.
    fn sweep_run<E: plinth_node::NodeEngine>(seed: u64, name: &str) -> Option<String> {
        let disk_files = vec![(plinth_kvtest::PROBE_PATH.to_string(), vec![0])];
        let cfg = SimConfig { seed, moves: true, members: true, faults: true, evict_stress: true, disk_files, ..SimConfig::default() };
        let r = crate::run::<_, KvSim>(cfg, plinth_node::Node::<E>::new);
        let (loads, violations) = r.cache;
        (violations > 0 || !r.violations.is_empty() || loads == 0).then(|| format!("seed {seed} {name}: cache violations {violations}, loads {loads}, checker {:?}", r.violations))
    }

    /// Seed 21 of the sweep (probe mode, every path at once; each path
    /// alone passed): keys never got their final read, after 10.6M unit
    /// loads. A step waiting for several units out of RAM saw the ones
    /// back first leave again before the rest came. The units a waiting
    /// step reads now stay in RAM.
    #[test]
    fn evict_stress_seed_21_steps_on_several_units_run() {
        use plinth_kvtest::{KvProbe, ALL, COLD, CONT, DUE};
        let failed: Vec<String> = [
            sweep_run::<KvProbe<true, CONT>>(21, "PerKey cont"),
            sweep_run::<KvProbe<true, DUE>>(21, "PerKey due"),
            sweep_run::<KvProbe<true, COLD>>(21, "PerKey cold"),
            sweep_run::<KvProbe<true, ALL>>(21, "PerKey probe"),
            sweep_run::<KvProbe<false, ALL>>(21, "IndexOnly probe"),
        ]
        .into_iter()
        .flatten()
        .collect();
        assert!(failed.is_empty(), "{failed:#?}");
    }

    /// The RAM cache's seed sweep, run by hand: `SWEEP_SEEDS` seeds (50 by
    /// default, from `SWEEP_FROM`, 1) of both levels, and both in probe
    /// mode, with moves, members and faults, every clean unit dropped after
    /// each event. Prints one line per failure, then fails if any did.
    #[test]
    #[ignore]
    fn evict_stress_seed_sweep() {
        fn one<E: plinth_node::NodeEngine>(seed: u64, name: &str, failed: &mut Vec<String>) {
            if let Some(line) = sweep_run::<E>(seed, name) {
                println!("SWEEP FAIL {line}");
                failed.push(line);
            }
        }
        let env = |name: &str, default: u64| std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default);
        let (from, n) = (env("SWEEP_FROM", 1), env("SWEEP_SEEDS", 50));
        let mut failed = Vec::new();
        for seed in from..from + n {
            one::<plinth_kvtest::KvCache>(seed, "PerKey", &mut failed);
            one::<plinth_kvtest::KvIndexed>(seed, "IndexOnly", &mut failed);
            one::<plinth_kvtest::KvProbe<true, { plinth_kvtest::ALL }>>(seed, "PerKey probe", &mut failed);
            one::<plinth_kvtest::KvProbe<false, { plinth_kvtest::ALL }>>(seed, "IndexOnly probe", &mut failed);
        }
        println!("SWEEP seeds {from}..{} : {} failed runs of {}", from + n, failed.len(), 4 * n);
        assert!(failed.is_empty(), "{failed:#?}");
    }

    /// A write's, a read's and a delivery's step after a file read.
    #[test]
    fn probe_continuations_find_their_units_in_ram() {
        for seed in 1..=3 {
            probe_run::<false, { plinth_kvtest::CONT }>(seed);
        }
    }

    /// Timers and their steps after a file read.
    #[test]
    fn probe_timers_find_their_units_in_ram() {
        for seed in 1..=3 {
            probe_run::<false, { plinth_kvtest::DUE }>(seed);
        }
    }

    /// Cold jobs.
    #[test]
    fn probe_cold_jobs_find_their_units_in_ram() {
        for seed in 1..=3 {
            probe_run::<false, { plinth_kvtest::COLD }>(seed);
        }
    }

    /// Every path at once, both levels.
    #[test]
    fn probe_all_paths_find_their_units_in_ram() {
        for seed in 1..=4 {
            probe_run::<true, { plinth_kvtest::ALL }>(seed);
            probe_run::<false, { plinth_kvtest::ALL }>(seed);
        }
    }
}
