//! One voter per group (`voters = 1`) on the `testkit` harness with the
//! key-value test engine: the lone voter elects itself, commits on its own
//! log write and holds its lease; it restarts from its own log and
//! snapshot, a reboot in periodic-sync mode does not hold it back, vshards
//! move between 1-voter groups, and groups of another size are refused.

use crate::cluster_tests::{history, history_len, send, serve_move, ClientFrame, Request, World};
use crate::testkit::{client_replies, config};
use plinth_core::cmd::ObjectRef;
use plinth_core::config::{EngineConfig, Tune, Voters};
use plinth_core::control::{Admin, AdminError, GroupStatus, Role, ToEngine};
use plinth_core::io::{Listener, Machine as _};
use plinth_core::{DcId, GroupId, Key, LogIndex, MapEpoch, MoveUnit, NodeId, VShardId, VSHARDS};
use plinth_kvtest::{key, KvReply};
use plinth_wire::to_bytes;
use std::collections::BTreeMap;

const G1: GroupId = GroupId(1);
const G2: GroupId = GroupId(2);

/// An admin answer: node, step, result.
type Done = (usize, Admin, Result<(), AdminError>);

/// A world of 1-voter engines, the helper stand-ins (one per node,
/// answering uploads as verified and serving exports) and their S3.
struct Lone {
    w: World,
    helpers: Vec<u64>,
    s3: BTreeMap<String, Vec<u8>>,
    /// The map every helper sends: one group per vshard, and its epoch.
    map: Vec<(VShardId, GroupId, MapEpoch)>,
    epoch: MapEpoch,
    /// Admin answers since the last step.
    done: Vec<Done>,
    exports: Vec<ObjectRef>,
}

impl Lone {
    /// `n` engines with `voters = 1` and `f` applied to each config; every
    /// vshard in group 1.
    fn new(n: usize, f: impl Fn(EngineConfig) -> EngineConfig) -> Self {
        let w = World::with_config(n, |c| f(EngineConfig { voters: Voters::ONE, ..c }));
        let map = (0..VSHARDS as u16).map(|v| (VShardId(v), G1, MapEpoch(1))).collect();
        let mut l = Lone { w, helpers: Vec::new(), s3: BTreeMap::new(), map, epoch: MapEpoch(1), done: Vec::new(), exports: Vec::new() };
        for i in 0..n {
            let h = l.connect_helper(i);
            l.helpers.push(h);
        }
        l
    }

    /// A new helper connection to node `i`, told the peers and the map.
    fn connect_helper(&mut self, i: usize) -> u64 {
        let h = self.w.connect_test(i, Listener::Control);
        for (j, addr) in self.w.addrs.clone().into_iter().enumerate() {
            if i != j {
                self.w.control(h, &ToEngine::PeerAddr { node: NodeId(j as u64 + 1), addr });
            }
        }
        self.w.control(h, &ToEngine::Map { dc: DcId(1), epoch: self.epoch, entries: self.map.clone() });
        h
    }

    /// Restart node `i` as a new process with `cfg`, with a new helper.
    fn restart(&mut self, i: usize, cfg: EngineConfig) {
        self.w.restart(i, cfg);
        self.helpers[i] = self.connect_helper(i);
    }

    /// Run until `cond` holds, the helpers answering all along; `cond`
    /// also sees the admin answers so far.
    fn run_until(&mut self, ms: u64, mut cond: impl FnMut(&mut World, &[Done]) -> bool) -> bool {
        let Lone { w, helpers, s3, done, exports, .. } = self;
        w.run_until(ms, |w| {
            let f = serve_move(w, helpers, s3);
            done.extend(f.done);
            exports.extend(f.exports.into_iter().map(|(_, o)| o));
            cond(w, done)
        })
    }

    /// Run `admin` on node `at` and wait for its answer.
    fn step(&mut self, at: usize, admin: Admin) -> Result<(), AdminError> {
        self.done.clear();
        self.w.control(self.helpers[at], &ToEngine::Admin(admin.clone()));
        let mut result = None;
        let answered = self.run_until(10_000, |_, done| {
            result = done.iter().find(|(i, a, _)| *i == at && *a == admin).map(|(_, _, r)| r.clone());
            result.is_some()
        });
        assert!(answered, "{admin:?} not answered: {}", self.w.describe());
        result.unwrap_or(Err(AdminError::Unknown("none".into())))
    }

    /// Send `request` to node `at` on a new client connection and wait
    /// for the reply.
    fn ask(&mut self, at: usize, id: u64, request: Request) -> KvReply {
        let client = self.w.connect_test(at, Listener::Client);
        self.w.send_test(client, &to_bytes(&ClientFrame::Request { id, request }));
        let mut got = None;
        let answered = self.run_until(10_000, |w, _| {
            got = client_replies(w, client).into_iter().find(|(i, _)| *i == id).map(|(_, r)| r).or(got.take());
            got.is_some()
        });
        assert!(answered, "no reply to {id} on node {}: {}", at + 1, self.w.describe());
        got.unwrap_or(KvReply::Err(plinth_core::engine::CoreError::NotReady))
    }

    fn status(&self, i: usize, g: GroupId) -> GroupStatus {
        self.w.nodes[i].groups.get(&g).map(|x| x.status()).unwrap_or_else(|| panic!("no group {} on node {}", g.0, i + 1))
    }

    /// Wait until node `i` leads group `g` and serves.
    fn wait_serving(&mut self, i: usize, g: GroupId, ms: u64) {
        let serving = self.run_until(ms, |w, _| serves(w, i, g));
        assert!(serving, "node {} never served group {}: {}", i + 1, g.0, self.w.describe());
    }
}

/// Node `i` leads group `g` and serves.
fn serves(w: &World, i: usize, g: GroupId) -> bool {
    w.nodes[i].groups.get(&g).is_some_and(|x| {
        let st = x.status();
        st.role == Role::Leader && !st.loading
    })
}

fn refused(r: &Result<(), AdminError>, why: &str) -> bool {
    matches!(r, Err(AdminError::Refused(text)) if text.contains(why))
}

fn create(g: GroupId, voters: &[u64], learners: &[u64]) -> Admin {
    Admin::CreateGroup { group: g, voters: voters.iter().map(|n| NodeId(*n)).collect(), learners: learners.iter().map(|n| NodeId(*n)).collect() }
}

/// The lone voter of a group elects itself, commits on its own log write
/// and serves reads from its lease, which every read renews at once (it is
/// its own quorum). Check-quorum never steps it down. Groups that do not
/// have exactly one voter and no learners are refused, at creation and by
/// a member change.
#[test]
fn a_lone_voter_leads_commits_and_holds_its_lease_and_other_sizes_are_refused() {
    let mut c = Lone::new(2, |cfg| cfg);
    assert!(refused(&c.step(0, create(G1, &[1, 2], &[])), "voters = 1"), "two voters");
    assert!(refused(&c.step(0, create(G1, &[1, 2, 3], &[])), "voters = 1"), "three voters");
    assert!(refused(&c.step(0, create(G1, &[1], &[2])), "no learners"), "a learner");
    assert!(c.w.nodes[0].groups.get(&G1).is_none(), "a refused create made nothing");
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    let k = key(42);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    assert!(matches!(c.ask(0, 1, send(k, 1)), KvReply::Done { .. }), "{}", c.w.describe());
    assert_eq!(history_len(&c.ask(0, 2, history(k))), 1);
    let now = c.w.now;
    let lease = c.w.nodes[0].groups.get_mut(&G1).and_then(|g| g.leader_mut()).map(|l| l.lease_until());
    assert!(lease.is_some_and(|until| until > now), "no lease after a read: {lease:?} at {now:?}");
    // Many election timeouts later it still leads, in the same term.
    let term = c.status(0, G1).term;
    c.run_until(5_000, |_, _| false);
    assert!(serves(&c.w, 0, G1) && c.status(0, G1).term == term, "{}", c.w.describe());
    assert_eq!(history_len(&c.ask(0, 3, history(k))), 1);
    // A member change keeps one voter and no learners.
    let change = |voters: Vec<NodeId>, learners: Vec<NodeId>| Admin::ChangeMembers { group: G1, voters, learners };
    assert!(refused(&c.step(0, change(vec![NodeId(1), NodeId(2)], vec![])), "voters = 1"), "a second voter");
    assert!(refused(&c.step(0, change(vec![NodeId(1)], vec![NodeId(2)])), "no learners"), "a learner");
    assert!(refused(&c.step(0, change(vec![NodeId(2)], vec![])), "transfer leadership first"), "replacing the voter");
    assert_eq!(c.step(0, change(vec![NodeId(1)], vec![])), Ok(()), "no change");
    assert!(serves(&c.w, 0, G1));
}

/// A 1-voter group restarts from its own snapshot and the log after it
/// (the log was trimmed below the snapshot first), then a vshard moves to
/// another 1-voter group on another engine and keeps every write.
#[test]
fn a_lone_voter_restarts_from_its_log_and_snapshot_and_its_vshard_moves() {
    let tune = Tune { slice_ms: 200, snapshot_interval_ms: 2_000, ..Tune::default() };
    let with_tune = |cfg: EngineConfig| EngineConfig { tune: tune.clone(), ..cfg };
    let mut c = Lone::new(2, with_tune);
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    assert_eq!(c.step(1, create(G2, &[2], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    c.wait_serving(1, G2, 5_000);
    let k = key(42);
    let unit = MoveUnit::VShard(k.vshard());
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit, epoch: 1 }), Ok(()));
    for n in 1..=5 {
        assert!(matches!(c.ask(0, n, send(k, n)), KvReply::Done { .. }), "{}", c.w.describe());
    }
    // Snapshots verified: the log is trimmed below one.
    assert!(c.run_until(30_000, |w, _| w.nodes[0].groups.get(&G1).is_some_and(|g| g.status().first_index > LogIndex(1))), "no trim: {}", c.w.describe());
    assert!(c.w.disks[0].files.keys().any(|p| p.starts_with("snap/1/")), "no local snapshot");
    assert!(matches!(c.ask(0, 6, send(k, 6)), KvReply::Done { .. }), "a write after the trim");

    // A new process: only its own files.
    c.restart(0, with_tune(EngineConfig { voters: Voters::ONE, ..config(1) }));
    c.wait_serving(0, G1, 10_000);
    assert!(c.status(0, G1).first_index > LogIndex(1), "the log starts after the trim: the state came from the snapshot");
    assert_eq!(history_len(&c.ask(0, 7, history(k))), 6, "{}", c.w.describe());
    assert!(matches!(c.ask(0, 8, send(k, 8)), KvReply::Done { .. }));

    // A live move to group 2: base, freeze, delta, swap, activate, release.
    assert_eq!(c.step(0, Admin::ExportLive { group: G1, unit, base: None }), Ok(()));
    let base = c.exports.last().cloned().expect("a base uploaded");
    assert_eq!(c.step(1, Admin::Import { group: G2, unit, object: base.clone() }), Ok(()));
    assert_eq!(c.step(0, Admin::Freeze { group: G1, unit, epoch: 2 }), Ok(()));
    assert_eq!(c.step(0, Admin::ExportLive { group: G1, unit, base: Some(base) }), Ok(()));
    let delta = c.exports.last().cloned().expect("a delta uploaded");
    assert_eq!(c.step(1, Admin::ImportDelta { group: G2, unit, object: delta, epoch: 2 }), Ok(()));
    c.epoch = MapEpoch(2);
    for e in c.map.iter_mut().filter(|e| e.0 == k.vshard()) {
        *e = (k.vshard(), G2, MapEpoch(2));
    }
    for h in c.helpers.clone() {
        c.w.control(h, &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    }
    assert_eq!(c.step(1, Admin::Activate { group: G2, unit, epoch: 2 }), Ok(()));
    assert_eq!(c.step(0, Admin::Release { group: G1, unit, home: DcId(1), epoch: 2 }), Ok(()));
    assert_eq!(history_len(&c.ask(1, 9, history(k))), 7, "every write moved: {}", c.w.describe());
    assert!(matches!(c.ask(1, 10, send(k, 10)), KvReply::Done { .. }));
    assert_eq!(history_len(&c.ask(1, 11, history(k))), 8);
}

/// In periodic-sync mode a lone voter whose machine rebooted may have lost
/// its last sync window, and no other member holds it: it leads again at
/// its first election (it is every voter), well before the guard's grace,
/// and counts that in `tail_unguarded`. A process restart in the same boot
/// arms no guard and counts nothing.
#[test]
fn a_lone_voter_rebooted_in_periodic_sync_leads_again_at_once_and_counts_it() {
    let periodic = |cfg: EngineConfig| EngineConfig { sync_on_commit: false, ..cfg };
    let mut c = Lone::new(1, periodic);
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    let k: Key = key(42);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    for n in 1..=2 {
        assert!(matches!(c.ask(0, n, send(k, n)), KvReply::Done { .. }), "{}", c.w.describe());
    }
    assert_eq!(c.status(0, G1).tail_unguarded, 0);

    let cfg = |boot_id| periodic(EngineConfig { voters: Voters::ONE, boot_id, ..config(1) });
    c.restart(0, cfg(2));
    let at = c.w.now;
    c.wait_serving(0, G1, 3_000);
    assert!(c.w.now.since(at) < 1_000_000_000, "it waited for the guard: {} ms", c.w.now.since(at) / 1_000_000);
    let st = c.status(0, G1);
    assert!(!st.tail_guard && st.tail_unguarded == 1, "{st:?}");
    // The harness disk lost nothing: both writes are there.
    assert_eq!(history_len(&c.ask(0, 3, history(k))), 2);

    c.restart(0, cfg(2));
    c.wait_serving(0, G1, 3_000);
    let st = c.status(0, G1);
    assert!(!st.tail_guard && st.tail_unguarded == 0, "same boot: {st:?}");
    assert_eq!(history_len(&c.ask(0, 4, history(k))), 2);
}

/// An engine refuses to start a group whose log was written under the
/// other `voters`, and stops with the reason: a 1-voter group on a
/// `voters = 3` engine, and a 3-voter group's member on a `voters = 1` one.
#[test]
fn a_group_written_under_the_other_voters_stops_the_engine() {
    let mut c = Lone::new(1, |cfg| cfg);
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    c.restart(0, EngineConfig { voters: Voters::THREE, ..config(1) });
    assert!(c.run_until(5_000, |w, _| w.nodes[0].should_exit()), "a 1-voter group started under voters = 3: {}", c.w.describe());
    assert!(!serves(&c.w, 0, G1), "it serves the group");

    let (mut w, _helpers, l) = crate::testkit::serving_cluster::<plinth_kvtest::Kv>();
    let f = (l + 1) % 3;
    w.restart(f, EngineConfig { voters: Voters::ONE, ..config(f as u64 + 1) });
    assert!(w.run_until(5_000, |w| w.nodes[f].should_exit()), "a 3-voter group started under voters = 1: {}", w.describe());
    assert!(!w.nodes[l].should_exit(), "the other engines run on");
}

/// A `voters = 3` engine creates only 3-voter groups and lets no member
/// change take a group down to one voter (passing through two is fine).
#[test]
fn three_voter_engines_refuse_other_group_sizes() {
    let mut c = Lone::new(1, |cfg| EngineConfig { voters: Voters::THREE, ..cfg });
    for voters in [&[1][..], &[1, 2], &[1, 2, 3, 4]] {
        assert!(refused(&c.step(0, create(G1, voters, &[])), "voters = 3: a new group has 3 voters"), "{voters:?}");
    }
    assert!(c.w.nodes[0].groups.get(&G1).is_none(), "a refused create made nothing");

    let (mut w, helpers, l) = crate::testkit::serving_cluster::<plinth_kvtest::Kv>();
    let me = NodeId(l as u64 + 1);
    let other = NodeId(((l + 1) % 3) as u64 + 1);
    let mut change = |voters: Vec<NodeId>| {
        let admin = Admin::ChangeMembers { group: crate::testkit::GROUP, voters, learners: vec![] };
        w.control(helpers[l], &ToEngine::Admin(admin.clone()));
        let mut r = None;
        assert!(w.run_until(5_000, |w| {
            r = crate::testkit::admin_results(w, helpers[l]).into_iter().find(|(a, _)| *a == admin).map(|(_, x)| x).or(r.take());
            r.is_some()
        }), "change not answered: {}", w.describe());
        r.unwrap_or(Err(AdminError::Unknown("none".into())))
    };
    assert!(refused(&change(vec![me]), "voters = 3: a group keeps at least 2 voters"), "down to one");
    assert_eq!(change(vec![me, other]), Ok(()), "down to two");
    assert!(refused(&change(vec![me]), "at least 2 voters"), "from two to one");
}
