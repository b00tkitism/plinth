//! One voter per group (`voters = 1`) on the `testkit` harness with the
//! key-value test engine: the lone voter elects itself, commits on its own
//! log write and holds its lease; it restarts from its own log and
//! snapshot, vshards move between 1-voter groups, and groups of another
//! size are refused. A 1-voter engine syncs on commit; the periodic-sync
//! cases here run the same harness with `voters = 3` (`periodic_three`).

use crate::cluster_tests::{history, history_len, send, ClientFrame, Request, World};
use crate::testkit::{client_replies, config, nid};
use plinth_core::cmd::{CursorCmd, EntryData, ObjectRef};
use plinth_core::config::{EngineConfig, Tune, Voters};
use plinth_core::control::{Admin, AdminError, DiskSpace, GroupStatus, Role, ToEngine};
use plinth_core::engine::CoreError;
use plinth_core::io::{Input, Listener, Machine as _};
use plinth_core::{DcId, GroupId, Key, KeyAt, LogIndex, MapEpoch, MoveUnit, NodeId, VShardId, VSHARDS};
use plinth_kvtest::{key, KvCmd, KvReply, KvRequest};
use plinth_wire::to_bytes;
use crate::testkit::World as TestWorld;
use crate::{files, NodeEngine};
use plinth_kvtest::Kv;
use raft::eraftpb::{Entry, Message, MessageType};
use std::collections::{BTreeMap, BTreeSet};

/// An engine the 1-voter tests drive: the key-value test engine's
/// requests and replies (`Kv`, or one of its RAM-cache variants).
trait LoneEngine: NodeEngine<Request = Request, Reply = KvReply> {}
impl<E: NodeEngine<Request = Request, Reply = KvReply>> LoneEngine for E {}

const G1: GroupId = GroupId(1);
const G2: GroupId = GroupId(2);

type PeerMsg = plinth_core::peer::PeerMsg<()>;

/// An admin answer: node, step, result.
type Done = (usize, Admin, Result<(), AdminError>);

/// A world of 1-voter engines, the helper stand-ins (one per node,
/// answering uploads as verified and serving exports) and their S3.
struct LoneOf<E: NodeEngine> {
    w: TestWorld<E>,
    helpers: Vec<u64>,
    s3: BTreeMap<String, Vec<u8>>,
    /// The map every helper sends: one group per vshard, and its epoch.
    map: Vec<(VShardId, GroupId, MapEpoch)>,
    epoch: MapEpoch,
    /// Admin answers since the last step.
    done: Vec<Done>,
    exports: Vec<ObjectRef>,
    /// The helpers take warm segment uploads but neither store nor
    /// verify them (a helper whose uploads are slow).
    hold_warm: bool,
    /// Uploads S3 refused: an object of that name with other bytes was
    /// there (S3 objects are create-only).
    conflicts: Vec<String>,
    /// Discovery entries the helpers answer `FromEngine::Discover` with
    /// (none: the ask is not answered).
    discovery: BTreeMap<DcId, Vec<(NodeId, String)>>,
    /// Files the engines named as damaged.
    damaged: Vec<String>,
}

/// The 1-voter world of the key-value test engine.
type Lone = LoneOf<Kv>;

impl<E: LoneEngine> LoneOf<E> {
    /// `n` engines with `voters = 1` and `f` applied to each config; every
    /// vshard in group 1.
    fn new(n: usize, f: impl Fn(EngineConfig) -> EngineConfig) -> Self {
        let w = TestWorld::<E>::with_config(n, |c| f(EngineConfig { voters: Voters::ONE, ..c }));
        let map = (0..VSHARDS as u16).map(|v| (VShardId(v), G1, MapEpoch(1))).collect();
        let mut l = LoneOf { w, helpers: Vec::new(), s3: BTreeMap::new(), map, epoch: MapEpoch(1), done: Vec::new(), exports: Vec::new(), hold_warm: false, conflicts: Vec::new(), discovery: BTreeMap::new(), damaged: Vec::new() };
        for i in 0..n {
            let h = l.connect_helper(i);
            l.helpers.push(h);
        }
        l
    }

    /// A new helper connection to node `i`, told the peers and the map.
    fn connect_helper(&mut self, i: usize) -> u64 {
        let h = self.w.connect_test(i, Listener::Control);
        // This DC's peers only, as the real helper.
        for (j, addr) in self.w.addrs.clone().into_iter().enumerate() {
            let (me, peer) = (&self.w.nodes[i].cfg, &self.w.nodes[j].cfg);
            if me.dc == peer.dc {
                let node = peer.node;
                self.w.control(h, &ToEngine::PeerAddr { node, addr });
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
    fn run_until(&mut self, ms: u64, mut cond: impl FnMut(&mut TestWorld<E>, &[Done]) -> bool) -> bool {
        let LoneOf { w, helpers, s3, done, exports, hold_warm, conflicts, discovery, damaged, .. } = self;
        w.run_until(ms, |w| {
            let f = serve_lone(w, helpers, s3, *hold_warm, discovery, conflicts);
            done.extend(f.done);
            damaged.extend(f.damaged);
            exports.extend(f.exports.into_iter().map(|(_, o)| o));
            cond(w, done)
        })
    }

    /// The newest snapshot index of group `g` in S3.
    fn newest_snapshot(&self, g: GroupId) -> Option<u64> {
        chain(&self.s3, g).keys().next_back().copied()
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

/// The helper stand-ins of `Lone`: as `serve_move` (admin answers, every
/// upload verified, exports kept in S3), and S3 also keeps each group's
/// snapshots, side parts and warm segments, and serves them: a snapshot
/// fetch gets the group's chain merged up to the first snapshot at or
/// after the index asked for, as the helper's `fetch_base` does. An upload
/// of a name S3 holds with other bytes is noted in `conflicts` (S3 would
/// refuse it).
fn serve_lone<E: LoneEngine>(
    w: &mut TestWorld<E>,
    helpers: &[u64],
    s3: &mut BTreeMap<String, Vec<u8>>,
    hold_warm: bool,
    discovery: &BTreeMap<DcId, Vec<(NodeId, String)>>,
    conflicts: &mut Vec<String>,
) -> crate::cluster_tests::MoveFrames {
    use plinth_core::control::{FromEngine, Uploaded};
    let mut out = crate::cluster_tests::MoveFrames::default();
    for (i, h) in helpers.iter().enumerate() {
        for f in w.take_frames(*h) {
            match plinth_wire::from_bytes::<FromEngine>(&f) {
                Ok(FromEngine::AdminDone { admin, result }) => out.done.push((i, admin, result)),
                Ok(FromEngine::Damaged { path }) => out.damaged.push(path),
                Ok(FromEngine::Upload { object: Uploaded::Warm { .. }, .. }) if hold_warm => {}
                // Damaged here: stored if S3 has it.
                Ok(FromEngine::Upload { group, object, sum: None, .. }) => {
                    if s3.contains_key(&s3_key(group, &object)) {
                        w.control(*h, &ToEngine::Verified { group, object, dc: group.dc().unwrap_or(DcId(1)) });
                    }
                }
                Ok(FromEngine::Upload { group, object, path, sum }) => {
                    let (len, crc) = sum.unwrap_or_default();
                    let bytes = w.disks[i].files.get(&path).cloned().unwrap_or_default();
                    let key = match &object {
                        Uploaded::Export { .. } => format!("exp-{crc:08x}"),
                        other => s3_key(group, other),
                    };
                    if let Uploaded::Export { .. } = object {
                        out.exports.push((i, ObjectRef { key: key.clone(), len, crc }));
                    }
                    if s3.get(&key).is_some_and(|had| *had != bytes) {
                        conflicts.push(key.clone());
                    }
                    s3.insert(key, bytes);
                    w.control(*h, &ToEngine::Verified { group, object, dc: group.dc().unwrap_or(DcId(1)) });
                }
                Ok(FromEngine::Fetch { request, group, object, key }) => {
                    let (bytes, covers) = match (key, &object) {
                        (Some(o), _) => (s3.get(&o.key).cloned(), None),
                        (None, Uploaded::Snapshot { index }) => {
                            let snaps = chain(s3, group);
                            match snaps.range(index.0..).next().map(|(at, _)| *at) {
                                Some(at) => (crate::testkit::merged_base(&snaps, at), Some(LogIndex(at))),
                                None => (None, None),
                            }
                        }
                        // An empty part when S3 has none, as the helper answers.
                        (None, Uploaded::Side { .. }) => (Some(s3.get(&s3_key(group, &object)).cloned().unwrap_or_default()), None),
                        (None, other) => (s3.get(&s3_key(group, other)).cloned(), None),
                    };
                    let result = match bytes {
                        Some(b) => {
                            let path = format!("fetch/{request}");
                            w.disks[i].make_parents(&path);
                            w.disks[i].files.insert(path.clone(), b);
                            Ok(path)
                        }
                        None => Err("not in S3".to_string()),
                    };
                    w.control(*h, &ToEngine::Fetched { request, result, covers });
                }
                // As the helper: the local folder's first if it follows the
                // reader's last record, else the lower of it and S3's.
                Ok(FromEngine::NextSegment { request, group, after, read, below }) => {
                    let counts = |x: &u64| *x > after.0 && below.is_none_or(|b| *x < b.0);
                    let local = w.disks[i].list(&format!("warm/{}", group.0)).unwrap_or_default();
                    let local = local.iter().filter_map(|n| n.strip_suffix(".seg")?.parse::<u64>().ok()).filter(counts).min();
                    let prefix = format!("warm/{}/", group.0);
                    let stored = s3.keys().filter_map(|k| k.strip_prefix(&prefix)?.parse::<u64>().ok()).filter(counts).min();
                    let head = |n: &u64| w.disks[i].files.get(&plinth_state::warm::segment_path(group, LogIndex(*n)));
                    let follows = local.as_ref().and_then(head).is_some_and(|file| plinth_state::warm::follows(file, read));
                    let next = local.into_iter().chain(stored.filter(|_| !follows)).min().map(LogIndex);
                    w.control(*h, &ToEngine::NextSegment { request, result: Ok(next) });
                }
                Ok(FromEngine::Discover { dc, .. }) => {
                    if let Some(doors) = discovery.get(&dc) {
                        w.control(*h, &ToEngine::Dc { dc, doors: doors.clone() });
                    }
                }
                _ => {}
            }
        }
    }
    out
}

/// The S3 key `Lone` keeps an object of group `g` under (exports aside).
fn s3_key(g: GroupId, object: &plinth_core::control::Uploaded) -> String {
    use plinth_core::control::Uploaded;
    match object {
        Uploaded::Snapshot { index } => format!("snap/{}/{:020}", g.0, index.0),
        Uploaded::Side { index, .. } => format!("side/{}/{:020}", g.0, index.0),
        Uploaded::Warm { index } => format!("warm/{}/{:020}", g.0, index.0),
        Uploaded::Export { unit } => format!("exp/{unit:?}"),
    }
}

/// Group `g`'s snapshot files in S3, by index.
fn chain(s3: &BTreeMap<String, Vec<u8>>, g: GroupId) -> BTreeMap<u64, Vec<u8>> {
    let prefix = format!("snap/{}/", g.0);
    s3.range(prefix.clone()..).take_while(|(k, _)| k.starts_with(&prefix)).filter_map(|(k, b)| Some((k[prefix.len()..].parse().ok()?, b.clone()))).collect()
}

/// Node `i` leads group `g` and serves.
fn serves<E: NodeEngine>(w: &TestWorld<E>, i: usize, g: GroupId) -> bool {
    w.nodes[i].groups.get(&g).is_some_and(|x| {
        let st = x.status();
        st.role == Role::Leader && !st.loading
    })
}

fn refused(r: &Result<(), AdminError>, why: &str) -> bool {
    matches!(r, Err(AdminError::Refused(text)) if text.contains(why))
}

fn create(g: GroupId, voters: &[u64], learners: &[u64]) -> Admin {
    Admin::CreateGroup { group: g, voters: voters.iter().map(|n| nid(*n)).collect(), learners: learners.iter().map(|n| nid(*n)).collect() }
}

/// The lone voter of a group elects itself, commits on its own log write
/// and serves reads from its lease, which every read renews at once (it is
/// its own quorum). Check-quorum never steps it down. Groups that do not
/// have exactly one voter and no learners are refused, at creation and by
/// a member change, and so are read replicas.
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
    assert!(refused(&c.step(0, change(vec![nid(1), nid(2)], vec![])), "voters = 1"), "a second voter");
    assert!(refused(&c.step(0, change(vec![nid(1)], vec![nid(2)])), "no learners"), "a learner");
    assert!(refused(&c.step(0, change(vec![nid(2)], vec![])), "move the group's vshards"), "replacing the voter");
    let joined = GroupId(G1.0 + 7);
    assert!(refused(&c.step(0, Admin::JoinGroup { group: joined }), "voters = 1"), "a second voter's start");
    assert!(!c.w.nodes[0].groups.contains_key(&joined), "nothing started");
    assert_eq!(c.step(0, change(vec![nid(1)], vec![])), Ok(()), "no change");
    // Nor read replicas, which are learners.
    assert!(refused(&c.step(0, Admin::SetReplicas { group: G1, count: 1 }), "no read replicas"), "replicas");
    assert_eq!(c.step(0, Admin::SetReplicas { group: G1, count: 0 }), Ok(()), "none is the setting it has");
    assert!(serves(&c.w, 0, G1));
}

/// An engine that served alone hears a second server, whose clock is an hour
/// behind, and again right after a restart of its own. Its groups' time goes
/// on: there is nothing to say that it was wrong until now.
#[test]
fn a_second_servers_clock_does_not_stop_the_time_of_groups_that_were_there() {
    let mut c = Lone::new(2, |cfg| cfg);
    c.w.wall_ahead_ms[0] = HOUR;
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    let k = key(42);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    c.run_until(60_000, |_, _| false);
    for n in 1..=2 {
        // The first word opens the links; from then on both tell theirs.
        let clock_ms = c.w.now.0 / 1_000_000;
        let peer = c.w.connect_test(0, Listener::Peer);
        c.w.send_test(peer, &to_bytes(&PeerMsg::Hello { node: nid(2), addr: String::new() }));
        c.w.send_test(peer, &to_bytes(&PeerMsg::Beat { disk: DiskSpace::Ok, slow: false, unfit: false, clock_ms, periodic: false }));
        c.run_until(10_000, |_, _| false);
        assert!(matches!(c.ask(0, n, send(k, n)), KvReply::Done { .. }), "{}", c.w.describe());
        let late = (c.w.now.0 / 1_000_000 + HOUR).abs_diff(c.w.nodes[0].leader_state(G1).expect("it leads").last_time().0);
        assert!(late < 1_000, "write {n}: {late} ms late");
        c.restart(0, EngineConfig { voters: Voters::ONE, ..config(1) });
        c.wait_serving(0, G1, 5_000);
    }
}

const HOUR: u64 = 3_600_000;

/// Group `g` on node 1, active for the vshard of `k`.
fn create_for(c: &mut Lone, g: GroupId, k: plinth_core::Key) {
    for e in c.map.iter_mut().filter(|e| e.0 == k.vshard()) {
        e.1 = g;
    }
    c.w.control(c.helpers[0], &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    assert_eq!(c.step(0, create(g, &[1], &[])), Ok(()));
    c.wait_serving(0, g, 5_000);
    assert_eq!(c.step(0, Admin::Activate { group: g, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
}

/// Node 2 says hello to node 1 and tells its server's clock, `ahead_ms` ahead
/// of the true time. From then on both tell theirs.
fn hear_second_server(c: &mut Lone, ahead_ms: u64) {
    c.w.wall_ahead_ms[1] = ahead_ms;
    let peer = c.w.connect_test(0, Listener::Peer);
    let clock_ms = c.w.now.0 / 1_000_000 + ahead_ms;
    c.w.send_test(peer, &to_bytes(&PeerMsg::Hello { node: nid(2), addr: String::new() }));
    c.w.send_test(peer, &to_bytes(&PeerMsg::Beat { disk: DiskSpace::Ok, slow: false, unfit: false, clock_ms, periodic: false }));
}

/// How far the time of the newest batch of `g` on node 1 is ahead of the true
/// time, in ms.
fn ahead(c: &Lone, g: GroupId) -> i64 {
    c.w.nodes[0].leader_state(g).expect("it leads").last_time().0 as i64 - (c.w.now.0 / 1_000_000) as i64
}

/// Started again, an engine hears a second server whose clock is an hour
/// behind. Its first group to serve had no write for five hours, which speaks
/// for neither clock. A busy one, loaded later, tells that its own was right.
#[test]
fn a_group_loaded_later_tells_that_this_servers_clock_was_right() {
    let mut c = Lone::new(2, |cfg| cfg);
    let (idle, busy) = (key(42), key(43));
    c.w.wall_ahead_ms[0] = HOUR;
    create_for(&mut c, G1, idle);
    // Five hours go by.
    c.w.wall_ahead_ms[0] = 6 * HOUR;
    c.run_until(2_000, |_, _| false);
    create_for(&mut c, G2, busy);
    c.restart(0, EngineConfig { voters: Voters::ONE, ..config(1) });
    // Listing group 2's files takes long.
    let mut late = Vec::new();
    let mut hold = |c: &mut Lone, ms: u64| {
        c.run_until(ms, |w, _| {
            let listed = |x: &(usize, Input)| x.0 == 0 && matches!(&x.1, Input::Listed { token, .. } if token.group == G2.0);
            late.extend(w.queue.iter().position(listed).and_then(|at| w.queue.remove(at)));
            false
        });
    };
    hold(&mut c, 2_000);
    assert!(serves(&c.w, 0, G1), "{}", c.w.describe());
    hear_second_server(&mut c, 5 * HOUR);
    hold(&mut c, 3_000);
    assert!(!serves(&c.w, 0, G2), "{}", c.w.describe());
    c.w.queue.extend(late);
    c.wait_serving(0, G2, 5_000);
    c.run_until(2_000, |_, _| false);
    for (n, g, k) in [(1, G2, busy), (2, G1, idle)] {
        assert!(matches!(c.ask(0, n, send(k, 2)), KvReply::Done { .. }));
        let off = ahead(&c, g) - 6 * HOUR as i64;
        assert!(off.abs() < 1_000, "group {}: {off} ms off", g.0);
    }
}

/// A server comes up with its clock an hour ahead, and its engine writes a
/// batch before it hears the second server. That batch does not speak for the
/// clock that stamped it: from then on the right one is used.
#[test]
fn a_batch_of_a_wrong_clock_does_not_confirm_that_clock() {
    let mut c = Lone::new(2, |cfg| cfg);
    let k = key(42);
    create_for(&mut c, G1, k);
    c.w.wall_ahead_ms[0] = HOUR;
    c.restart(0, EngineConfig { voters: Voters::ONE, ..config(1) });
    c.wait_serving(0, G1, 5_000);
    assert!(matches!(c.ask(0, 1, send(k, 1)), KvReply::Done { .. }));
    assert!(ahead(&c, G1) > HOUR as i64 - 1_000, "stamped by the wrong clock");
    hear_second_server(&mut c, 0);
    c.run_until(5_000, |_, _| false);
    create_for(&mut c, G2, key(43));
    let off = ahead(&c, G2);
    assert!(off.abs() < 1_000, "{off} ms off");
}

/// The only server's clock was hours ahead for a while. The group's time
/// stands still since it was set right, but its writes go to disk and into the
/// feed as before, not hours later.
#[test]
fn a_clock_that_was_ahead_does_not_stop_the_feed() {
    let tune = Tune { slice_ms: 200, snapshot_interval_ms: 600_000, ..Tune::default() };
    let mut c = Lone::new(1, |cfg: EngineConfig| EngineConfig { tune: tune.clone(), ..cfg });
    let k = key(42);
    create_for(&mut c, G1, k);
    c.w.wall_ahead_ms[0] = 6 * HOUR;
    c.run_until(1_000, |_, _| false);
    for (n, ahead_ms) in [(1, 6 * HOUR), (2, 0), (3, 0)] {
        c.w.wall_ahead_ms[0] = ahead_ms;
        assert!(matches!(c.ask(0, n, send(k, n)), KvReply::Done { .. }), "{}", c.w.describe());
        let written = LogIndex(c.status(0, G1).commit.0);
        let fed = c.run_until(2_000, |w, _| w.nodes[0].leader_state(G1).is_some_and(|s| s.last_fed().last.index > written));
        assert!(fed, "write {n} is not in the feed: {}", c.w.describe());
    }
    assert!(ahead(&c, G1) > 5 * HOUR as i64, "the group's time never goes back");
}

/// The log is trimmed behind its snapshots, but never past a registered
/// cursor: its consumer has not read those entries yet. Once the cursor
/// moves on, so does the trim.
#[test]
fn a_log_is_kept_from_its_slowest_cursor_on() {
    let tune = Tune { slice_ms: 200, snapshot_interval_ms: 1_000, ..Tune::default() };
    let mut c = Lone::new(1, |cfg: EngineConfig| EngineConfig { tune: tune.clone(), ..cfg });
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    let k = key(42);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    let mut id = 0;
    let mut ask = |c: &mut Lone, request: Request| {
        id += 1;
        let r = c.ask(0, id, request);
        assert!(matches!(r, KvReply::Done { .. }), "{r:?}: {}", c.w.describe());
    };
    let cursor = |name: &str, op: fn(String) -> CursorCmd| KvRequest::Cursor { group: G1, op: op(name.into()) };
    for name in ["slow", "fast"] {
        ask(&mut c, cursor(name, |name| CursorCmd::Register { name }));
    }
    let registered = c.status(0, G1).commit;
    // Snapshots go on, each past more writes; only the fast cursor follows.
    for n in 0..8 {
        ask(&mut c, send(k, n));
        let index = c.status(0, G1).commit;
        ask(&mut c, KvRequest::Cursor { group: G1, op: CursorCmd::Advance { name: "fast".into(), index } });
        c.run_until(2_000, |_, _| false);
        assert!(c.status(0, G1).first_index <= registered, "trimmed past the slow cursor: {}", c.w.describe());
    }
    assert!(c.status(0, G1).first_index > LogIndex(1), "no trim at all: {}", c.w.describe());
    ask(&mut c, cursor("slow", |name| CursorCmd::Remove { name }));
    ask(&mut c, send(k, 9));
    let trimmed = c.run_until(30_000, |w, _| w.nodes[0].groups.get(&G1).is_some_and(|g| g.status().first_index > registered));
    assert!(trimmed, "the trim did not go on: {}", c.w.describe());
}

/// The config of a lone voter with a snapshot every `snapshot_interval_ms`.
fn snapshots_every(snapshot_interval_ms: u64) -> impl Fn(EngineConfig) -> EngineConfig {
    let tune = Tune { slice_ms: 200, snapshot_interval_ms, ..Tune::default() };
    move |cfg| EngineConfig { tune: tune.clone(), voters: Voters::ONE, ..cfg }
}

/// Node 1 starts again with a `Trim` of the entries below `below` in the log of
/// `G1` that nobody obeyed yet: it says that a stored snapshot covers them. The
/// disk is at `level`.
fn restart_with_a_trim(c: &mut Lone, below: LogIndex, level: DiskSpace) {
    c.w.hold_syncs = Some((0, "log/"));
    let raft = c.w.nodes[0].groups.get_mut(&G1).and_then(|g| g.raft_mut()).expect("runs");
    let snapshot_index = LogIndex(below.0 - 1);
    let snapshot_term = raft.raft_log.term(snapshot_index.0).expect("an entry");
    let data = to_bytes(&EntryData::<KvCmd>::Trim { below, snapshot_index, snapshot_term }).into();
    let (from, to, entries) = (raft.id, raft.id, vec![Entry { data, ..Entry::default() }]);
    raft.step(Message { msg_type: MessageType::MsgPropose as i32, from, to, entries, ..Message::default() }).expect("leads");
    let at = raft.raft_log.last_index();
    assert!(c.w.run_until(1_000, |w| !w.held_syncs.is_empty()), "not written: {}", c.w.describe());
    (c.w.hold_syncs, c.w.held_syncs) = (None, Vec::new());
    c.restart(0, snapshots_every(HOUR)(config(1)));
    c.w.control(c.helpers[0], &ToEngine::DiskSpace(level));
    c.wait_serving(0, G1, 10_000);
    assert!(c.status(0, G1).commit > LogIndex(at), "the trim is lost: {}", c.w.describe());
}

fn first_of_g1(w: &TestWorld<Kv>) -> LogIndex {
    w.nodes[0].groups.get(&G1).map_or(LogIndex(0), |g| g.status().first_index)
}

/// A log written by a converter names snapshots that are nowhere. The voter
/// keeps the entries, however long it takes, however full the disk is and also
/// before it leads: they are all there is of the state. It trims them once a
/// snapshot of its own is stored.
#[test]
fn a_lone_voter_keeps_what_no_snapshot_covers_whatever_the_log_says() {
    for level in [DiskSpace::Ok, DiskSpace::Low] {
        let mut c = Lone::new(1, snapshots_every(HOUR));
        let k = key(42);
        create_for(&mut c, G1, k);
        for n in 1..=5 {
            assert!(matches!(c.ask(0, n, send(k, n)), KvReply::Done { .. }), "{}", c.w.describe());
        }
        let below = c.status(0, G1).commit;
        restart_with_a_trim(&mut c, below, level);
        c.run_until(180_000, |_, _| false);
        assert_eq!(first_of_g1(&c.w), LogIndex(1), "{level:?}: trimmed");
        // The trim is known from the start now.
        c.restart(0, snapshots_every(2_000)(config(1)));
        c.w.control(c.helpers[0], &ToEngine::DiskSpace(level));
        c.wait_serving(0, G1, 10_000);
        assert_eq!(history_len(&c.ask(0, 7, history(k))), 5, "{}", c.w.describe());
        let trimmed = c.run_until(30_000, |w, _| first_of_g1(w) >= below);
        assert!(trimmed, "{level:?}: no trim with a stored snapshot: {}", c.w.describe());
    }
}

/// A lone voter ended between the commit of a trim and the trim: it goes on
/// with it at once, as it starts from a snapshot that covers it.
#[test]
fn a_leader_trims_up_to_the_snapshot_it_started_from() {
    let mut c = Lone::new(1, snapshots_every(2_000));
    let k = key(42);
    create_for(&mut c, G1, k);
    assert!(matches!(c.ask(0, 1, send(k, 1)), KvReply::Done { .. }));
    // The upload of the snapshot is not confirmed.
    let written = |w: &TestWorld<Kv>| -> Option<u64> { w.disks[0].files.keys().filter_map(|p| p.strip_prefix("snap/1/")?.strip_suffix(".snap")?.parse().ok()).max() };
    assert!(c.w.run_until(10_000, |w| written(w).is_some()), "no snapshot: {}", c.w.describe());
    let below = LogIndex(written(&c.w).expect("a snapshot") + 1);
    assert_eq!(first_of_g1(&c.w), LogIndex(1));
    restart_with_a_trim(&mut c, below, DiskSpace::Ok);
    assert!(c.w.run_until(1_000, |w| first_of_g1(w) == below), "not trimmed: {}", c.w.describe());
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
    c.restart(0, restore_tune(config(1)));
    c.wait_serving(0, G1, 10_000);
    assert!(c.status(0, G1).first_index > LogIndex(1), "the log starts after the trim: the state came from the snapshot");
    assert_eq!(history_len(&c.ask(0, 7, history(k))), 6, "{}", c.w.describe());
    assert!(matches!(c.ask(0, 8, send(k, 8)), KvReply::Done { .. }));

    // A live move to group 2: base, freeze, delta, swap, activate, release.
    move_live(&mut c, k.vshard(), 2);
    assert_eq!(c.step(0, Admin::Release { group: G1, unit, home: DcId(1), epoch: 2 }), Ok(()));
    assert_eq!(history_len(&c.ask(1, 9, history(k))), 7, "every write moved: {}", c.w.describe());
    assert!(matches!(c.ask(1, 10, send(k, 10)), KvReply::Done { .. }));
    assert_eq!(history_len(&c.ask(1, 11, history(k))), 8);
}

/// Move `v` live from group 1 on node 1 to group 2 on node 2, up to its
/// `Activate` at `epoch`: base, freeze, delta, swap, activate.
fn move_live(c: &mut Lone, v: VShardId, epoch: u64) {
    let unit = MoveUnit::VShard(v);
    let export = |base| Admin::ExportLive { group: G1, unit, epoch, base };
    assert_eq!(c.step(0, export(None)), Ok(()));
    let base = c.exports.last().cloned().expect("a base uploaded");
    assert_eq!(c.step(1, Admin::Import { group: G2, unit, object: base.clone() }), Ok(()));
    assert_eq!(c.step(0, Admin::Freeze { group: G1, unit, epoch }), Ok(()));
    assert_eq!(c.step(0, export(Some(base))), Ok(()));
    let delta = c.exports.last().cloned().expect("a delta uploaded");
    assert_eq!(c.step(1, Admin::ImportDelta { group: G2, unit, object: delta, epoch }), Ok(()));
    c.epoch = MapEpoch(epoch);
    for e in c.map.iter_mut().filter(|e| e.0 == v) {
        *e = (v, G2, MapEpoch(epoch));
    }
    for h in c.helpers.clone() {
        c.w.control(h, &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    }
    assert_eq!(c.step(1, Admin::Activate { group: G2, unit, epoch }), Ok(()));
}

/// Ask node `at` for `Admin::Kept` until it is done, for at most `ms`. It is
/// refused at first.
fn wait_kept<E: LoneEngine>(c: &mut LoneOf<E>, at: usize, kept: &Admin, ms: u64) {
    assert!(refused(&c.step(at, kept.clone()), "no stored snapshot"));
    let done = (0..ms / 100).any(|_| c.step(at, kept.clone()).is_ok() || c.run_until(100, |_, _| false));
    assert!(done, "{kept:?} not done: {}", c.w.describe());
}

/// A vshard that just moved to a 1-voter group is on one disk only. The group
/// says that it has the vshard for good once a stored snapshot holds it, and
/// takes that snapshot at once, also after a restart with nothing written
/// since. Its engine lost, a restore has every write.
#[test]
fn a_lone_voter_has_a_moved_vshard_for_good_once_a_stored_snapshot_holds_it() {
    let tune = Tune { slice_ms: 200, snapshot_interval_ms: 600_000, ..Tune::default() };
    let with_tune = |cfg: EngineConfig| EngineConfig { voters: Voters::ONE, tune: tune.clone(), ..cfg };
    let mut c = Lone::new(3, with_tune);
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    assert_eq!(c.step(1, create(G2, &[2], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    c.wait_serving(1, G2, 5_000);
    let k = key(42);
    let unit = MoveUnit::VShard(k.vshard());
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit, epoch: 1 }), Ok(()));
    for n in 1..=3 {
        assert!(matches!(c.ask(0, n, send(k, n)), KvReply::Done { .. }), "{}", c.w.describe());
    }
    move_live(&mut c, k.vshard(), 2);
    let kept = |epoch| Admin::Kept { group: G2, unit, epoch };
    assert!(refused(&c.step(1, kept(3)), "not here at epoch 3"));
    wait_kept(&mut c, 1, &kept(2), 5_000);
    c.restart(1, with_tune(config(2)));
    c.wait_serving(1, G2, 10_000);
    wait_kept(&mut c, 1, &kept(2), 5_000);

    c.w.frozen = Some(1);
    let s = c.newest_snapshot(G2).expect("a stored snapshot");
    let start = store_restored_base(&mut c.s3, G2, G3, s);
    assert_eq!(c.step(2, start), Ok(()));
    serve_restored(&mut c, 2, &[k]);
    assert_eq!(history_len(&c.ask(2, 9, history(k))), 3, "every write moved: {}", c.w.describe());
}

/// A key out of RAM is read back before the group says that it has it.
#[test]
fn a_key_out_of_ram_is_kept_too() {
    let k = key(42);
    let (mut c, _) = lone_with_snapshot_of::<plinth_kvtest::KvIndexed>(&[k]);
    let unit = MoveUnit::Key(k);
    assert_eq!(c.step(0, Admin::Unfreeze { group: G1, unit, epoch: 5 }), Ok(()));
    let kept = |epoch| Admin::Kept { group: G1, unit, epoch };
    wait_kept(&mut c, 0, &kept(5), 10_000);
    out_of_ram(&mut c, k);
    assert!(refused(&c.step(0, kept(6)), "not here at epoch 6"), "answered once it is read back");
}

/// Wait until key `k` of group 1 on node 1 left RAM.
fn out_of_ram(c: &mut LoneOf<plinth_kvtest::KvIndexed>, k: Key) {
    let out = c.run_until(10_000, |w, _| {
        w.nodes[0].debug_evict();
        w.nodes[0].leader_state(G1).is_some_and(|st| st.sh.units.out_of_ram(plinth_state::store::bkey(k)))
    });
    assert!(out, "the key never left RAM: {}", c.w.describe());
}

/// A whole snapshot reads the units out of RAM from the files before it. With
/// a damaged one none would ever end, and nothing after it were stored: the
/// engine ends, and starts again from the copy in S3.
#[test]
fn a_damaged_snapshot_file_does_not_end_the_snapshots() {
    let (k, other) = (key(42), key(43));
    let (mut c, _) = lone_with_snapshot_of::<plinth_kvtest::KvIndexed>(&[k, other]);
    c.restart(0, restore_tune(config(1)));
    c.wait_serving(0, G1, 10_000);
    assert!(matches!(c.ask(0, 4, send(other, 4)), KvReply::Done { .. }), "{}", c.w.describe());
    out_of_ram(&mut c, k);
    for (_, bytes) in c.w.disks[0].files.iter_mut().filter(|(p, _)| p.starts_with("snap/1/")) {
        bytes.fill(0);
    }
    assert!(c.run_until(20_000, |w, _| w.nodes[0].exit), "no snapshot can end: {}", c.w.describe());
    c.restart(0, restore_tune(config(1)));
    c.wait_serving(0, G1, 10_000);
    wait_kept(&mut c, 0, &Admin::Kept { group: G1, unit: MoveUnit::Key(k), epoch: 0 }, 20_000);
}

/// Two 1-voter engines, node 1 in DC 1 and node 2 in DC 2, each DC's
/// group serving every vshard of its DC (`keys`' vshards active in both)
/// and node 1 knowing DC 2 only by its discovery entry, `doors` (none:
/// node 1's helper answers it when asked, naming node 2).
/// Node `n` of DC 2.
fn far(n: u64) -> NodeId {
    NodeId::in_dc(DcId(2), n).unwrap()
}

fn two_dcs(keys: &[Key], doors: Vec<(NodeId, String)>) -> (Lone, GroupId, GroupId) {
    two_dcs_capped(keys, doors, 0)
}

/// `two_dcs`, with node 1's learned tables capped at `cap` entries
/// (`Tune::learned_cap`, 0: no cap).
fn two_dcs_capped(keys: &[Key], doors: Vec<(NodeId, String)>, cap: u64) -> (Lone, GroupId, GroupId) {
    two_dcs_of(2, keys, doors, cap)
}

/// `two_dcs_capped` with `n` engines, those from node 3 on in DC 2 too:
/// they know its map, but no members of its group.
fn two_dcs_of(n: usize, keys: &[Key], doors: Vec<(NodeId, String)>, cap: u64) -> (Lone, GroupId, GroupId) {
    let (dc1, dc2) = (DcId(1), DcId(2));
    let in_dc2 = |cfg: EngineConfig| {
        if cfg.node == nid(1) {
            EngineConfig { tune: Tune { learned_cap: cap, ..cfg.tune.clone() }, ..cfg }
        } else {
            EngineConfig { node: far(cfg.node.number()), dc: dc2, ..cfg }
        }
    };
    let mut c = Lone::new(n, in_dc2);
    let (ga, gb) = (GroupId::in_dc(dc1, 1).unwrap(), GroupId::in_dc(dc2, 1).unwrap());
    assert_eq!(c.step(0, create(ga, &[1], &[])), Ok(()));
    assert_eq!(c.step(1, Admin::CreateGroup { group: gb, voters: vec![far(2)], learners: vec![] }), Ok(()));
    c.wait_serving(0, ga, 5_000);
    c.wait_serving(1, gb, 5_000);
    c.epoch = MapEpoch(2);
    c.map = (0..VSHARDS as u16).map(|v| (VShardId(v), ga, MapEpoch(2))).collect();
    let dc2_map: Vec<_> = (0..VSHARDS as u16).map(|v| (VShardId(v), gb, MapEpoch(2))).collect();
    c.w.control(c.helpers[0], &ToEngine::Map { dc: dc1, epoch: c.epoch, entries: c.map.clone() });
    for h in &c.helpers[1..] {
        c.w.control(*h, &ToEngine::Map { dc: dc2, epoch: c.epoch, entries: dc2_map.clone() });
    }
    for k in keys {
        let vshard = MoveUnit::VShard(k.vshard());
        assert_eq!(c.step(0, Admin::Activate { group: ga, unit: vshard, epoch: 2 }), Ok(()));
        assert_eq!(c.step(1, Admin::Activate { group: gb, unit: vshard, epoch: 2 }), Ok(()));
    }
    // A door named with no address is an engine here, at its address.
    if doors.is_empty() {
        c.discovery.insert(dc2, vec![(far(2), c.w.addrs[1].clone())]);
        return (c, ga, gb);
    }
    let addr = |n: NodeId| c.w.addrs[n.number() as usize - 1].clone();
    let doors = doors.into_iter().map(|(n, a)| (n, if a.is_empty() { addr(n) } else { a })).collect();
    let door = ToEngine::Dc { dc: dc2, doors };
    c.w.control(c.helpers[0], &door);
    (c, ga, gb)
}

/// A key's home moves from a group of DC 2 to a group of DC 1. The new
/// group holds the key's entries until the old one says it is drained, and
/// it holds no member list of DC 2: it asks through DC 2's front door
/// (`Forward` of a `DrainQuery`; a door that does not answer is replaced by
/// the next), which is the old group's leader here, and lets them go once
/// answered.
///
/// With DC 2's entry not known yet, the drain question goes as soon as the
/// entry arrives, not at the next once-a-second round (which, with more
/// DCs in use than the learned tables hold, would find it evicted).
#[test]
fn a_key_homed_from_another_dc_is_let_go_once_its_old_group_answers_through_the_front_door() {
    // A dead door first (it is asked, gets no answer, and the next one is
    // used), then node 2.
    a_key_homed_from_another_dc(vec![(far(9), "dead:9".into()), (far(2), String::new())]);
    a_key_homed_from_another_dc(Vec::new());
}

fn a_key_homed_from_another_dc(doors: Vec<(NodeId, String)>) {
    let k = key(42);
    let discovered = doors.is_empty();
    let (mut c, ga, gb) = two_dcs(&[k], doors);
    let unit = MoveUnit::Key(k);
    for n in 1..=3 {
        let r = c.ask(1, n, send(k, n));
        assert!(matches!(r, KvReply::Done { .. }), "{r:?}");
    }
    // A key's home moves frozen: freeze, export, import, activate, release.
    assert_eq!(c.step(1, Admin::Freeze { group: gb, unit, epoch: 1 }), Ok(()));
    assert_eq!(c.step(1, Admin::Export { group: gb, unit, epoch: 1 }), Ok(()));
    // The export's upload follows its answer.
    c.run_until(1_000, |_, _| false);
    let object = c.exports.last().cloned().expect("an export uploaded");
    assert_eq!(c.step(0, Admin::Import { group: ga, unit, object }), Ok(()));
    assert_eq!(c.step(0, Admin::Activate { group: ga, unit, epoch: 1 }), Ok(()));
    assert_eq!(c.step(1, Admin::Release { group: gb, unit, home: DcId(1), epoch: 1 }), Ok(()));

    let held = |w: &mut TestWorld<Kv>| w.nodes[0].groups.get_mut(&ga).and_then(|g| g.leader_mut()).map(|l| l.held_keys());
    assert!(held(&mut c.w).is_some_and(|h| !h.is_empty()), "the import holds the key until its old group answers");
    assert!(c.w.nodes[0].debug_deliveries() > 0, "what is held is under way for the simulator");
    if discovered {
        assert!(c.run_until(3_000, |w, _| w.nodes[0].routing.learned.door(DcId(2)).is_some()), "DC 2 looked up");
        let at = c.w.now;
        assert!(c.run_until(5_000, |w, _| held(w).is_some_and(|h| h.is_empty())), "still held: {}", c.w.describe());
        let took = c.w.now.since(at) / 1_000_000;
        assert!(took < 500, "let go {took} ms after DC 2's entry arrived");
    }
    let let_go = c.run_until(5_000, |w, _| held(w).is_some_and(|h| h.is_empty()));
    assert!(let_go, "still held: {:?}\n{}", held(&mut c.w), c.w.describe());
    assert!(c.run_until(1_000, |w, _| w.nodes[0].debug_deliveries() == 0), "nothing is under way any more");
    assert_eq!(c.w.nodes[0].routing.learned.leader(gb), Some(far(2)), "the answer names the old group's leader");
    assert_eq!(history_len(&c.ask(0, 4, history(k))), 3, "every write moved: {}", c.w.describe());
}

/// As above, but the old group's machine is gone before it answered, and the
/// group was restored as another one of its DC. Nothing else goes between the
/// two DCs: the front door names the new group, which answers.
#[test]
fn a_key_homed_from_a_group_restored_since_is_let_go_by_the_new_one() {
    let k = key(42);
    let (mut c, ga, gb) = two_dcs_of(3, &[k], vec![(far(3), String::new())], 0);
    for i in [1, 2] {
        c.w.nodes[i].cfg.tune = restore_tune(c.w.nodes[i].cfg.clone()).tune;
    }
    let unit = MoveUnit::Key(k);
    for n in 1..=3 {
        assert!(matches!(c.ask(1, n, send(k, n)), KvReply::Done { .. }));
    }
    assert_eq!(c.step(1, Admin::Freeze { group: gb, unit, epoch: 1 }), Ok(()));
    assert_eq!(c.step(1, Admin::Export { group: gb, unit, epoch: 1 }), Ok(()));
    assert_eq!(c.step(1, Admin::Release { group: gb, unit, home: DcId(1), epoch: 1 }), Ok(()));
    let released = c.status(1, gb).applied.0;
    assert!((0..30).any(|_| c.newest_snapshot(gb).is_some_and(|s| s >= released) || c.run_until(1_000, |_, _| false)), "no snapshot");
    let s = c.newest_snapshot(gb).unwrap();
    let object = c.exports.last().cloned().expect("an export uploaded");
    c.w.frozen = Some(1);
    assert_eq!(c.step(0, Admin::Import { group: ga, unit, object }), Ok(()));
    assert_eq!(c.step(0, Admin::Activate { group: ga, unit, epoch: 1 }), Ok(()));
    let held = |w: &mut TestWorld<Kv>| w.nodes[0].groups.get_mut(&ga).and_then(|g| g.leader_mut()).map_or(0, |l| l.held_keys().len());

    let new = GroupId::in_dc(DcId(2), 2).unwrap();
    assert_eq!(c.step(2, Admin::DropGroup { group: gb, to: new }), Ok(()));
    let start = store_restored_base(&mut c.s3, gb, new, s);
    assert_eq!(c.step(2, start), Ok(()));
    c.wait_serving(2, new, 10_000);
    assert_eq!(held(&mut c.w), 1, "the import holds the key until its old group answers");
    assert!(c.run_until(5_000, |w, _| held(w) == 0), "still held: {}", c.w.describe());
}

/// The step that serves a key in its new home was lost, and nobody sends it
/// again. The new group serves the key once the old one says that it let the
/// key go, and not while the move may still be undone.
#[test]
fn a_key_whose_activation_was_lost_is_served_once_its_old_home_let_it_go() {
    let k = key(42);
    let (mut c, ga, gb) = two_dcs(&[k], vec![(far(2), String::new())]);
    let unit = MoveUnit::Key(k);
    for n in 1..=3 {
        let r = c.ask(1, n, send(k, n));
        assert!(matches!(r, KvReply::Done { .. }), "{r:?}");
    }
    assert_eq!(c.step(1, Admin::Freeze { group: gb, unit, epoch: 1 }), Ok(()));
    assert_eq!(c.step(1, Admin::Export { group: gb, unit, epoch: 1 }), Ok(()));
    c.run_until(1_000, |_, _| false);
    let object = c.exports.last().cloned().expect("an export uploaded");
    assert_eq!(c.step(0, Admin::Import { group: ga, unit, object }), Ok(()));
    let served = |w: &TestWorld<Kv>| w.nodes[0].leader_state(ga).is_some_and(|s| s.end_import(unit).is_none());
    assert!(!c.run_until(5_000, |w, _| served(w)), "the move may still be undone");
    assert_eq!(c.step(1, Admin::Release { group: gb, unit, home: DcId(1), epoch: 1 }), Ok(()));
    assert!(c.run_until(5_000, |w, _| served(w)), "{}", c.w.describe());
    assert_eq!(history_len(&c.ask(0, 100, history(k))), 3);
}

/// A first transfer to a key of another DC asks DC 2's front door for the
/// key's group at once (`Locate`), not on a one-second tick: the group is
/// learned within 50 ms of the debit's answer (925 ms with the old tick),
/// and the credit lands.
#[test]
fn a_first_transfer_to_another_dc_locates_its_group_at_once() {
    let (a, b) = (key(42), key(43));
    let (mut c, _, gb) = two_dcs(&[a, b], vec![(far(2), String::new())]);
    assert!(matches!(c.ask(0, 1, send(a, 1)), KvReply::Done { .. }));
    assert!(matches!(c.ask(1, 2, send(b, 1)), KvReply::Done { .. }));
    let balance = |c: &mut Lone, id| match c.ask(1, id, history(b)) {
        KvReply::Value { balance, .. } => balance,
        other => panic!("{other:?}"),
    };
    let before = balance(&mut c, 3);
    // Past the first second, so a once-a-second ask would be due anywhere.
    c.run_until(1_500, |_, _| false);
    assert_eq!(c.w.nodes[0].routing.learned.owner(DcId(2), b.vshard()), None);
    let transfer = KvRequest::Transfer { from: a, to: KeyAt { key: b, dc: DcId(2) }, amount: 1 };
    assert!(matches!(c.ask(0, 4, transfer), KvReply::Done { .. }));
    let at = c.w.now;
    let learned = c.run_until(1_000, |w, _| w.nodes[0].routing.learned.owner(DcId(2), b.vshard()) == Some(gb));
    let took = c.w.now.since(at) / 1_000_000;
    assert!(learned && took < 50, "the group was learned after {took} ms");
    c.run_until(1_000, |_, _| false);
    assert_eq!(balance(&mut c, 5), before + 1, "{}", c.w.describe());
}

/// Very many dead block files, in one group and in all together: each status
/// still fits in a frame, and every group's whole list goes out, over
/// several statuses, however many files died at the same time.
#[test]
fn a_status_fits_a_frame_however_many_files_are_dead() {
    use plinth_core::{cold::FileId, control::FromEngine, limits::CLIENT_FRAME_MAX};
    // By group: more than a frame holds, then some that fill half of one together.
    let dead = [150_000, 16_000, 16_000, 16_000, 16_000];
    let mut c = many_written(dead.len() as u64, |cfg| EngineConfig { tune: Tune { gc_grace_ms: 1_000, ..Tune::default() }, ..cfg });
    let file = |g: GroupId, n: u64| FileId { group: g, gen: LogIndex(n), crc: u32::MAX, len: 1 << 40 };
    let group = |n: usize| GroupId(n as u64 + 1);
    // In two halves, one dead before the other.
    for half in 0..2 {
        for (i, n) in dead.into_iter().enumerate() {
            let leader = c.w.nodes[0].groups.get_mut(&group(i)).and_then(|g| g.leader_mut()).expect("leads");
            // The later one has the lower names.
            (0..n / 2).for_each(|k| leader.state_mut().sh.units.cold.written(file(group(i), (1 - half) * n / 2 + k)));
            assert!(matches!(c.ask(0, 1_000 + half, send(key(i as u64 + 1), 1)), KvReply::Done { .. }));
        }
        c.run_until(2_000, |_, _| false);
    }
    for i in 0..dead.len() {
        c.w.nodes[0].groups.get_mut(&group(i)).and_then(|g| g.leader_mut()).expect("leads").list_dead_soon();
    }
    let mut lists: BTreeMap<GroupId, Vec<String>> = BTreeMap::new();
    for _ in 0..16 {
        c.w.run_until(1_000, |_| false);
        for frame in c.w.take_frames(c.helpers[0]) {
            assert!(frame.len() < CLIENT_FRAME_MAX / 3, "a frame of {} bytes", frame.len());
            if let Ok(FromEngine::Status(groups)) = plinth_wire::from_bytes(&frame) {
                for s in groups {
                    let Some(part) = s.dead_blocks else { continue };
                    let list = lists.entry(s.group).or_default();
                    assert!(s.dead_goes_on != list.is_empty(), "group {:?}: a new list or the next part", s.group);
                    list.extend(part);
                }
            }
        }
    }
    for (i, n) in dead.into_iter().enumerate() {
        let list = lists.remove(&group(i)).unwrap_or_else(|| panic!("no list of group {i}"));
        let all: Vec<String> = (n / 2..n).chain(0..n / 2).map(|k| file(group(i), k).key()).collect();
        assert!(list == all, "group {i}: {} files, from {:?}", list.len(), list.first());
    }
}

/// A leader tells its helper which block files the members keep as it begins
/// to serve: the live ones and those that died just now, a long list in parts
/// that each fit in a frame.
#[test]
fn a_leader_tells_every_block_file_the_members_keep() {
    use plinth_core::{cold::FileId, control::FromEngine, limits::CLIENT_FRAME_MAX};
    let live = [40_000, 3];
    let mut c = many_written(live.len() as u64, |cfg| cfg);
    let group = |n: usize| GroupId(n as u64 + 1);
    let file = |g: usize, n: u64| FileId { group: group(g), gen: LogIndex(n), crc: u32::MAX, len: 1 << 40 };
    let mut applied = Vec::new();
    for (i, n) in live.into_iter().enumerate() {
        let leader = c.w.nodes[0].groups.get_mut(&group(i)).and_then(|g| g.leader_mut()).expect("leads");
        let cold = &mut leader.state_mut().sh.units.cold;
        (0..n).for_each(|k| cold.add(file(i, k), 1));
        cold.written(file(i, n));
        assert!(matches!(c.ask(0, 1_000, send(key(i as u64 + 1), 1)), KvReply::Done { .. }));
        let leader = c.w.nodes[0].groups.get_mut(&group(i)).and_then(|g| g.leader_mut()).expect("leads");
        leader.list_dead_soon();
        applied.push(leader.state_mut().applied());
    }
    c.w.take_frames(c.helpers[0]);
    let mut lists: BTreeMap<GroupId, (Vec<FileId>, bool)> = BTreeMap::new();
    c.w.run_until(10_000, |_| false);
    for frame in c.w.take_frames(c.helpers[0]) {
        assert!(frame.len() < CLIENT_FRAME_MAX / 3, "a frame of {} bytes", frame.len());
        let Ok(FromEngine::KeptBlocks { group: g, below, after, files, more }) = plinth_wire::from_bytes(&frame) else { continue };
        assert!(below >= applied[g.0 as usize - 1], "group {g:?}: {below:?}");
        let (list, open) = lists.entry(g).or_insert((Vec::new(), true));
        assert_eq!((list.last(), *open), (after.as_ref(), true), "group {g:?}: goes on where it stopped");
        list.extend(files);
        *open = more;
    }
    for (i, n) in live.into_iter().enumerate() {
        let (list, open) = lists.remove(&group(i)).unwrap_or_else(|| panic!("no list of group {i}"));
        assert!(!open && list == (0..=n).map(|k| file(i, k)).collect::<Vec<_>>(), "group {i}: {} files", list.len());
    }
}

/// Counts the records that say `what`.
struct CountLines {
    what: &'static str,
    seen: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl slog::Drain for CountLines {
    type Ok = ();
    type Err = slog::Never;

    fn log(&self, record: &slog::Record<'_>, _: &slog::OwnedKVList) -> Result<(), slog::Never> {
        if record.msg().to_string() == self.what {
            self.seen.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(())
    }
}

/// Writes refused because their destination's outbox is full are counted
/// one by one, but logged once in a while only: clients repeat them, and a
/// log line holds up the loop.
#[test]
fn writes_refused_at_the_outbox_cap_do_not_each_make_a_log_line() {
    let (a, b) = (key(42), key(43));
    let (mut c, ga, _) = two_dcs(&[a, b], vec![(far(2), String::new())]);
    let seen = std::sync::Arc::default();
    let tune = Tune { outbox_disk_cap_per_dst: 1, ..Tune::default() };
    c.restart(0, EngineConfig { voters: Voters::ONE, tune, ..config(1) });
    c.w.nodes[0].log = slog::Logger::root(CountLines { what: "outbox cap reached", seen: std::sync::Arc::clone(&seen) }, slog::o!());
    c.w.control(c.helpers[0], &ToEngine::Dc { dc: DcId(2), doors: vec![(far(2), c.w.addrs[1].clone())] });
    c.wait_serving(0, ga, 5_000);
    let transfer = || KvRequest::Transfer { from: a, to: KeyAt { key: b, dc: DcId(2) }, amount: 1 };
    assert!(matches!(c.ask(0, 1, send(a, 1)), KvReply::Done { .. }));
    assert!(matches!(c.ask(0, 2, transfer()), KvReply::Done { .. }));
    c.run_until(2_000, |_, _| false);
    // The other DC is away: the next credit fills the outbox to it.
    c.w.frozen = Some(1);
    assert!(matches!(c.ask(0, 3, transfer()), KvReply::Done { .. }));
    let refuse = |c: &mut Lone, id| {
        let r = c.ask(0, id, transfer());
        assert!(matches!(r, KvReply::Err(CoreError::RetryLater { .. })), "{r:?}");
    };
    (0..200).for_each(|i| refuse(&mut c, 100 + i));
    let lines = || seen.load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(lines(), 1, "log lines for 200 refusals");
    let refused = c.w.nodes[0].groups.get_mut(&ga).map(|g| g.take_stats().refused.describe());
    assert_eq!(refused.as_deref(), Some("outbox_cap=200"));
    c.run_until(10_000, |_, _| false);
    refuse(&mut c, 400);
    assert_eq!(lines(), 2, "it still goes on");
}

/// Credits held for many vshards of a DC that does not answer: the units are
/// looked at when it may be asked again, not after each batch and at each
/// tick. One held meanwhile is asked for with the others, and all go once a
/// door answers.
#[test]
fn units_held_for_a_dc_that_is_away_are_not_walked_for_every_batch() {
    use crate::leader::HELD_WALKED;
    const HELD: u64 = 50;
    let a = key(42);
    let bs: Vec<Key> = (1_000..1_000 + HELD + 1).map(key).collect();
    let keys: Vec<Key> = std::iter::once(a).chain(bs.iter().copied()).collect();
    let (mut c, ga, _) = two_dcs(&keys, vec![(far(9), "dead:9".into())]);
    assert!(matches!(c.ask(0, 1, send(a, 1)), KvReply::Done { .. }));
    for (id, b) in (400..).zip(&bs) {
        assert!(matches!(c.ask(1, id, send(*b, 1)), KvReply::Done { .. }));
    }
    let credit = |c: &mut Lone, id, b: Key| {
        let transfer = KvRequest::Transfer { from: a, to: KeyAt { key: b, dc: DcId(2) }, amount: 1 };
        assert!(matches!(c.ask(0, id, transfer), KvReply::Done { .. }));
    };
    for (id, b) in (2..).zip(&bs[..HELD as usize]) {
        credit(&mut c, id, *b);
    }
    let held = |w: &mut TestWorld<Kv>| w.nodes[0].groups.get_mut(&ga).and_then(|g| g.leader_mut()).map_or(0, |l| l.held_keys().len() as u64);
    assert_eq!(held(&mut c.w), HELD);
    let walked = HELD_WALKED.get();
    for id in 100..200 {
        assert!(matches!(c.ask(0, id, send(a, id)), KvReply::Done { .. }));
    }
    credit(&mut c, 200, bs[HELD as usize]);
    c.run_until(1_000, |_, _| false);
    // It is asked after 200, 400 and 800 ms.
    let walks = (HELD_WALKED.get() - walked) as u64 / HELD;
    assert!((1..=4).contains(&walks), "{walks} walks");

    let door = c.w.addrs[1].clone();
    c.w.control(c.helpers[0], &ToEngine::Dc { dc: DcId(2), doors: vec![(far(2), door)] });
    assert!(c.run_until(10_000, |w, _| held(w) == 0), "still held: {}", c.w.describe());
    c.run_until(1_000, |_, _| false);
    for (id, b) in (300..).zip(&bs) {
        let r = c.ask(1, id, history(*b));
        let KvReply::Value { balance, .. } = r else { panic!("{r:?}") };
        assert_eq!(balance, plinth_kvtest::INITIAL_BALANCE + 1, "a credit is missing");
    }
}

/// Two DCs (`two_dcs`), the second away, and `n` credits of 1 for its `b` held
/// in the first DC's group.
fn held_for_one(a: Key, b: Key, n: u64) -> (Lone, GroupId) {
    let (mut c, ga, _) = two_dcs(&[a, b], vec![(far(9), "dead:9".into())]);
    assert!(matches!(c.ask(0, 1, send(a, 1)), KvReply::Done { .. }));
    assert!(matches!(c.ask(1, 2, send(b, 1)), KvReply::Done { .. }));
    let leader = c.w.nodes[0].groups.get_mut(&ga).and_then(|g| g.leader_mut()).expect("leads");
    for _ in 0..n {
        let to = KeyAt { key: b, dc: DcId(2) };
        leader.state_mut().sh.outbox.enqueue(a, to, None, plinth_kvtest::KvItem::Refund { amount: 1 }, &mut Vec::new());
    }
    (c, ga)
}

/// The entries held in group `ga` of node 1, and those of them in RAM.
fn held_entries(w: &TestWorld<Kv>, ga: GroupId) -> (u64, usize) {
    w.nodes[0].leader_state(ga).map_or((0, 0), |s| {
        let streams = &s.sh.outbox.streams;
        (s.sh.outbox.tally.held_total(), streams.held.values().map(|h| h.iter().count()).sum())
    })
}

/// Many credits held for one vshard of a DC that is back: they go in parts,
/// one right after the other and not one each second.
#[test]
fn a_long_list_of_held_entries_goes_part_after_part() {
    const HELD: u64 = 40_000;
    let (a, b) = (key(42), key(43));
    let (mut c, ga) = held_for_one(a, b, HELD);
    let door = c.w.addrs[1].clone();
    c.w.control(c.helpers[0], &ToEngine::Dc { dc: DcId(2), doors: vec![(far(2), door)] });
    assert!(c.run_until(10_000, |w, _| held_entries(w, ga).0 < HELD), "not located: {}", c.w.describe());
    let at = c.w.now;
    assert!(c.run_until(20_000, |w, _| held_entries(w, ga).0 == 0), "still held: {:?}", held_entries(&c.w, ga));
    let took = c.w.now.since(at) / 1_000_000;
    assert!(took < 1_500, "all were let go after {took} ms");
}

/// A snapshot is wanted while many entries are still to move to disk: they do
/// first, as it writes those in RAM in one step.
#[test]
fn a_snapshot_begins_once_the_outbox_is_on_disk() {
    use plinth_state::streams::ENTRIES_ENCODED;
    let (mut c, ga) = held_for_one(key(42), key(43), 40_000);
    let applied = c.w.nodes[0].leader_state(ga).expect("leads").applied();
    assert!(c.w.nodes[0].snapshot_soon(ga, applied.0 - 1));
    ENTRIES_ENCODED.set(0);
    let snapshot = |w: &TestWorld<Kv>| w.disks[0].files.keys().any(|p| p.starts_with(&format!("snap/{}/", ga.0)));
    assert!(c.run_until(20_000, |w, _| snapshot(w)), "{}", c.w.describe());
    assert!((1..=16_384).contains(&ENTRIES_ENCODED.get()), "{} entries in one step", ENTRIES_ENCODED.get());
}

/// `two_dcs` settings for few entries: 64 of them in RAM, the rest on disk.
fn spill_tune(cfg: EngineConfig) -> EngineConfig {
    let cfg = restore_tune(cfg);
    EngineConfig { tune: Tune { outbox_ram_cap: 64, ..cfg.tune }, ..cfg }
}

/// While a DC is away the credits for it are on disk, and the snapshots go
/// on. A leader started meanwhile reads them back once the DC is there; what
/// it cannot read, or reads damaged (it names the file), it reads again. Each
/// credit arrives once.
#[test]
fn held_entries_come_back_from_disk() {
    const HELD: u64 = 1_500;
    let b = key(43);
    let keys: Vec<Key> = std::iter::once(b).chain((100..130).map(key)).collect();
    let (mut c, ga, _) = two_dcs(&keys, vec![(far(9), "dead:9".into())]);
    let restart = |c: &mut Lone| {
        c.restart(0, spill_tune(config(1)));
        c.w.control(c.helpers[0], &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
        c.wait_serving(0, ga, 10_000);
    };
    restart(&mut c);
    assert!(matches!(c.ask(1, 8_000, send(b, 1)), KvReply::Done { .. }));
    for n in 0..HELD {
        let from = key(100 + n / 50);
        if n % 50 == 0 {
            assert!(matches!(c.ask(0, 5_000 + n, send(from, 1)), KvReply::Done { .. }));
        }
        let r = c.ask(0, 1 + n, KvRequest::Transfer { from, to: KeyAt { key: b, dc: DcId(2) }, amount: 1 });
        assert!(matches!(r, KvReply::Done { .. }), "{r:?}");
    }
    c.run_until(5_000, |_, _| false);
    let (held, in_ram) = held_entries(&c.w, ga);
    assert!(held == HELD && in_ram <= 64, "{held} held, {in_ram} of them in RAM");
    let snapshots = |w: &TestWorld<Kv>| w.disks[0].files.keys().filter(|p| p.starts_with(&format!("snap/{}/", ga.0))).count();
    assert!(snapshots(&c.w) > 0, "{}", c.w.describe());
    restart(&mut c);
    assert_eq!(held_entries(&c.w, ga).0, HELD);

    // The last record of the queue is damaged, then none can be read.
    let state = c.w.nodes[0].leader_state(ga).unwrap();
    let records = || state.sh.outbox.streams.held.values().flat_map(|h| &h.disk.records);
    let at = records().last().unwrap().at;
    let before: u64 = records().take_while(|r| r.at != at).map(|r| u64::from(r.entries)).sum();
    assert!(before > 0);
    let path = plinth_state::warm::segment_path(at.group, at.seg);
    let byte = (at.offset + u64::from(at.len)) as usize - 1;
    c.w.disks[0].files.get_mut(&path).unwrap()[byte] ^= 1;
    let door = c.w.addrs[1].clone();
    c.w.control(c.helpers[0], &ToEngine::Dc { dc: DcId(2), doors: vec![(far(2), door)] });
    c.run_until(5_000, |_, _| false);
    let held = held_entries(&c.w, ga).0;
    assert!(held > 0 && held <= HELD - before, "one is damaged, and {held} wait: {before} were before it");
    assert!(c.damaged.contains(&path), "{:?}", c.damaged);
    c.w.disks[0].bad_under = Some(path.clone());
    c.w.disks[0].files.get_mut(&path).unwrap()[byte] ^= 1;
    c.run_until(3_000, |_, _| false);
    assert!(held_entries(&c.w, ga).0 > 0, "nor can it be read");
    c.w.disks[0].bad_under = None;

    assert!(c.run_until(10_000, |w, _| held_entries(w, ga).0 == 0 && drained(w, 0, ga)), "{:?}", held_entries(&c.w, ga));
    c.run_until(1_000, |_, _| false);
    let r = c.ask(1, 9_000, history(b));
    let KvReply::Value { balance, .. } = r else { panic!("{r:?}") };
    assert_eq!(balance, plinth_kvtest::INITIAL_BALANCE + HELD);
}

/// Every leader looked at all groups it ever had a delivery from once a second,
/// all in one turn of the engine's loop, for marks to forget after 7 days. It
/// looks once an hour, and a group that no map names is still forgotten.
#[test]
fn source_groups_are_looked_at_once_an_hour_and_forgotten_after_seven_days() {
    use crate::leader::SOURCES_WALKED;
    let (a, b) = (key(42), key(43));
    let mut c = Lone::new(1, |cfg| cfg);
    let owned = |epoch: u64, of_b: GroupId, rest: GroupId| ToEngine::Map {
        dc: DcId(1),
        epoch: MapEpoch(epoch),
        entries: (0..VSHARDS as u16).map(|v| (VShardId(v), if VShardId(v) == b.vshard() { of_b } else { rest }, MapEpoch(epoch))).collect(),
    };
    c.w.control(c.helpers[0], &owned(2, G2, G1));
    for (g, k) in [(G1, a), (G2, b)] {
        assert_eq!(c.step(0, create(g, &[1], &[])), Ok(()));
        c.wait_serving(0, g, 5_000);
        assert_eq!(c.step(0, Admin::Activate { group: g, unit: MoveUnit::VShard(k.vshard()), epoch: 2 }), Ok(()));
    }
    assert!(matches!(c.ask(0, 1, send(a, 1)), KvReply::Done { .. }));
    assert!(matches!(c.ask(0, 2, send(b, 1)), KvReply::Done { .. }));
    for g in [G1, G2] {
        members(&mut c, g, &[1]);
    }
    let transfer = KvRequest::Transfer { from: a, to: KeyAt { key: b, dc: DcId(1) }, amount: 1 };
    assert!(matches!(c.ask(0, 3, transfer), KvReply::Done { .. }));
    let sources = |w: &mut TestWorld<Kv>| w.nodes[0].groups.get_mut(&G2).and_then(|g| g.leader_mut()).map_or(0, |l| l.state().inbound_groups().len());
    assert!(c.run_until(5_000, |w, _| sources(w) == 1), "G1 is a source of G2");
    let walked = SOURCES_WALKED.get();
    c.run_until(60_000, |_, _| false);
    assert!(SOURCES_WALKED.get() - walked <= 1, "{} looks in a minute", SOURCES_WALKED.get() - walked);
    // No map names G1 any more. Hours pass, then days.
    c.w.control(c.helpers[0], &owned(3, G2, GroupId(77)));
    let hours = |c: &mut Lone, n: u64| {
        c.w.now = c.w.now.plus_ms(n * 3_600_000);
        c.run_until(5_000, |_, _| false);
    };
    hours(&mut c, 1);
    hours(&mut c, 7 * 24 - 1);
    assert_eq!(sources(&mut c.w), 1, "absent for less than 7 days");
    hours(&mut c, 1);
    assert_eq!(sources(&mut c.w), 0, "a mark nobody needs");
}

/// Credits held behind those still on their way to the vshard's old group in
/// a DC that is away: each has an owner, so nothing is asked, and they are
/// looked at once a second. One whose owner is not known any more is asked
/// for then.
#[test]
fn held_units_with_a_known_owner_are_looked_at_once_a_second() {
    use crate::leader::HELD_WALKED;
    let (a, b) = (key(42), key(43));
    let dc2 = DcId(2);
    let (mut c, ga, _) = two_dcs(&[a, b], vec![(far(2), String::new())]);
    let transfer = || KvRequest::Transfer { from: a, to: KeyAt { key: b, dc: dc2 }, amount: 1 };
    assert!(matches!(c.ask(0, 1, send(a, 1)), KvReply::Done { .. }));
    assert!(matches!(c.ask(0, 2, transfer()), KvReply::Done { .. }));
    c.run_until(1_000, |_, _| false);
    // The DC is away with the next credit; the vshard has another group by now.
    c.w.frozen = Some(1);
    assert!(matches!(c.ask(0, 3, transfer()), KvReply::Done { .. }));
    let other = plinth_core::peer::Owner { vshard: b.vshard(), group: GroupId::in_dc(dc2, 2).unwrap(), epoch: MapEpoch(9) };
    assert!(c.w.nodes[0].routing.learned.learn(dc2, &[other]));
    assert!(matches!(c.ask(0, 4, transfer()), KvReply::Done { .. }));
    let held = |w: &mut TestWorld<Kv>| w.nodes[0].groups.get_mut(&ga).and_then(|g| g.leader_mut()).map_or(0, |l| l.held_keys().len());
    assert_eq!(held(&mut c.w), 1, "behind the one on its way");
    let walked = HELD_WALKED.get();
    for id in 100..200 {
        assert!(matches!(c.ask(0, id, send(a, id)), KvReply::Done { .. }));
    }
    c.run_until(3_000, |_, _| false);
    let walks = HELD_WALKED.get() - walked;
    assert!((2..=5).contains(&walks), "{walks} walks in 3 s");
    assert!(!c.w.nodes[0].routing.learned.locating(dc2), "nothing to ask");

    // The learned table lost it.
    c.w.nodes[0].routing.learned = crate::learned::Learned::new(crate::learned::Caps::of(64));
    c.w.control(c.helpers[0], &ToEngine::Dc { dc: dc2, doors: vec![(far(9), "dead:9".into())] });
    assert!(c.run_until(1_500, |w, _| w.nodes[0].routing.learned.locating(dc2)), "not asked for");
}

/// A front door that finds no leader for the group (nobody told node 3 its
/// members, and an old member may know only old ones) refuses every frame:
/// the next one goes through the next door.
#[test]
fn a_front_door_that_finds_no_leader_is_replaced_by_the_next() {
    let (a, b) = (key(42), key(43));
    let (mut c, ..) = two_dcs_of(3, &[a, b], vec![(far(3), String::new()), (far(2), String::new())], 0);
    assert!(matches!(c.ask(0, 1, send(a, 1)), KvReply::Done { .. }));
    assert!(matches!(c.ask(1, 2, send(b, 1)), KvReply::Done { .. }));
    let balance = |c: &mut Lone, id| match c.ask(1, id, history(b)) {
        KvReply::Value { balance, .. } => balance,
        other => panic!("{other:?}"),
    };
    let before = balance(&mut c, 3);
    let transfer = KvRequest::Transfer { from: a, to: KeyAt { key: b, dc: DcId(2) }, amount: 1 };
    assert!(matches!(c.ask(0, 4, transfer), KvReply::Done { .. }));
    c.run_until(5_000, |_, _| false);
    assert_eq!(balance(&mut c, 5), before + 1, "the delivery never arrived: {}", c.w.describe());
}

/// Doors 1 to 3 of the entry held died and door 4 is alive but finds no
/// leader for the group (nobody told node 3 its members): each round of
/// doors ends with its refusal. DC 2's entry is read again all the same,
/// and the live door it names by now reaches the leader.
#[test]
fn an_entry_with_dead_doors_is_read_again_though_a_live_one_refuses() {
    let (a, b) = (key(42), key(43));
    let dc2 = DcId(2);
    let (mut c, _, gb) = two_dcs_of(3, &[a, b], vec![(far(2), String::new())], 0);
    assert!(matches!(c.ask(0, 1, send(a, 1)), KvReply::Done { .. }));
    assert!(matches!(c.ask(1, 2, send(b, 1)), KvReply::Done { .. }));
    let balance = |c: &mut Lone, id| match c.ask(1, id, history(b)) {
        KvReply::Value { balance, .. } => balance,
        other => panic!("{other:?}"),
    };
    let transfer = |c: &mut Lone, id| assert!(matches!(c.ask(0, id, KvRequest::Transfer { from: a, to: KeyAt { key: b, dc: dc2 }, amount: 1 }), KvReply::Done { .. }));
    // The group is known from a first transfer; then its leader is not.
    transfer(&mut c, 3);
    c.run_until(2_000, |_, _| false);
    let before = balance(&mut c, 4);
    let mut doors: Vec<(NodeId, String)> = (7..10).map(|n| (far(n), format!("dead:{n}"))).collect();
    doors.push((far(3), c.w.addrs[2].clone()));
    c.w.control(c.helpers[0], &ToEngine::Dc { dc: dc2, doors });
    c.run_until(100, |_, _| false);
    c.w.nodes[0].routing.learned.leader_failed(gb, far(2));
    c.discovery.insert(dc2, vec![(far(2), c.w.addrs[1].clone())]);
    transfer(&mut c, 5);
    c.run_until(20_000, |_, _| false);
    assert_eq!(c.w.nodes[0].routing.learned.door(dc2), Some(far(2)), "the entry was never read again");
    assert_eq!(balance(&mut c, 6), before + 1, "the delivery never arrived: {}", c.w.describe());
}

/// One 1-voter engine per DC, node `i` in DC `i + 1` with its group `i + 1`
/// serving every vshard of its DC (`keys`' vshards active in each), and
/// every learned table of node 1 capped at `cap` entries. Nobody knows
/// another DC until it asks: the helpers answer `Discover` with that DC's
/// node as its one front door.
fn many_dcs(n: usize, keys: &[Key], cap: u64) -> (Lone, Vec<GroupId>) {
    let dc_of = |i: usize| DcId(u16::try_from(i + 1).unwrap());
    let node_of = |i: usize| NodeId::in_dc(dc_of(i), u64::try_from(i + 1).unwrap()).unwrap();
    let place = |cfg: EngineConfig| {
        let i = usize::try_from(cfg.node.number() - 1).unwrap();
        let tune = if i == 0 { Tune { learned_cap: cap, ..cfg.tune.clone() } } else { cfg.tune.clone() };
        EngineConfig { node: node_of(i), dc: dc_of(i), tune, ..cfg }
    };
    let mut c = Lone::new(n, place);
    let groups: Vec<GroupId> = (0..n).map(|i| GroupId::in_dc(dc_of(i), u64::try_from(i + 1).unwrap()).unwrap()).collect();
    for (i, g) in groups.iter().enumerate() {
        assert_eq!(c.step(i, Admin::CreateGroup { group: *g, voters: vec![node_of(i)], learners: vec![] }), Ok(()));
        c.wait_serving(i, *g, 5_000);
    }
    c.epoch = MapEpoch(2);
    for (i, g) in groups.iter().enumerate() {
        let entries: Vec<_> = (0..VSHARDS as u16).map(|v| (VShardId(v), *g, MapEpoch(2))).collect();
        c.w.control(c.helpers[i], &ToEngine::Map { dc: dc_of(i), epoch: c.epoch, entries });
        for k in keys {
            assert_eq!(c.step(i, Admin::Activate { group: *g, unit: MoveUnit::VShard(k.vshard()), epoch: 2 }), Ok(()));
        }
        c.discovery.insert(dc_of(i), vec![(node_of(i), c.w.addrs[i].clone())]);
    }
    (c, groups)
}

/// With more DCs in use than node 1's learned tables hold (cap 1, and 2
/// with four DCs), a discovery answer is used when it arrives: what waited
/// for that DC goes out at once. Here the answers for every other DC come
/// back to back and nothing is answered after them for a while: each DC's
/// front door still hears from node 1 at once, though only the last DC's
/// doors are held. Before, the answers only filled the table, each
/// evicting the one before; the sends waited for a timer and found their
/// DC's doors gone, for ever with timers in step (seed 28 of 8 DCs at
/// cap 1 in the simulator). Then, answering again, every transfer lands.
#[test]
fn a_discovery_answer_is_used_when_it_arrives() {
    for (dcs, cap) in [(3, 1), (4, 1), (4, 2)] {
        let at = format!("{dcs} DCs at cap {cap}");
        let keys: Vec<Key> = (0..dcs).map(|i| key(42 + i as u64)).collect();
        let (mut c, _) = many_dcs(dcs, &keys, cap);
        for (i, k) in keys.iter().enumerate() {
            assert!(matches!(c.ask(i, 1, send(*k, 1)), KvReply::Done { .. }));
        }
        let balance = |c: &mut Lone, i: usize, id| match c.ask(i, id, history(keys[i])) {
            KvReply::Value { balance, .. } => balance,
            other => panic!("{other:?}"),
        };
        let before: Vec<u64> = (1..dcs).map(|i| balance(&mut c, i, 2)).collect();
        // Node 1 sends to every other DC, none of which it knows; its asks
        // go unanswered for now.
        let entries = std::mem::take(&mut c.discovery);
        for (i, k) in keys.iter().enumerate().skip(1) {
            let to = KeyAt { key: *k, dc: DcId(u16::try_from(i + 1).unwrap()) };
            assert!(matches!(c.ask(0, 10 + i as u64, KvRequest::Transfer { from: keys[0], to, amount: 1 }), KvReply::Done { .. }));
        }
        c.run_until(2_000, |_, _| false);
        let me = c.w.nodes[0].cfg.node;
        let heard = |c: &Lone| (1..dcs).map(|i| c.w.nodes[i].peer_rx.get(&me).copied().unwrap_or(0)).collect::<Vec<u64>>();
        let quiet = heard(&c);
        for (dc, doors) in &entries {
            if *dc != DcId(1) {
                c.w.control(c.helpers[0], &ToEngine::Dc { dc: *dc, doors: doors.clone() });
            }
        }
        c.run_until(50, |_, _| false);
        let now = heard(&c);
        assert!(now.iter().zip(&quiet).all(|(n, q)| n > q), "{at}: every door hears from node 1 at once: {quiet:?} then {now:?}");
        c.discovery = entries;
        c.run_until(10_000, |_, _| false);
        let after: Vec<u64> = (1..dcs).map(|i| balance(&mut c, i, 3)).collect();
        assert_eq!(after, before.iter().map(|b| b + 1).collect::<Vec<_>>(), "{at}: {}", c.w.describe());
        assert!(c.w.nodes[0].debug_learned_counts().owners_evicted > 0, "{at}: the tables really evict");
    }
}

/// Two leaders on one process share its one `Locate` per DC
/// (`Learned::locate`). Leader A sends to more vshards of DC 2 than node
/// 1's table holds (cap 1), one transfer every 2 ms, so after each answer
/// it holds entries again and asks again at its next applied batch. Leader
/// B holds one transfer to DC 2. B must get a turn soon: each answer hands
/// the next `Locate` to the leaders after the asker, before the asker's
/// next batch, wrapping round: A is group 1 then group 2 (B reached
/// after A, then before it).
#[test]
fn leaders_on_one_process_take_turns_at_locating() {
    take_turns_at_locating(true);
    take_turns_at_locating(false);
}

/// `leaders_on_one_process_take_turns_at_locating`, A being group 1 if
/// `a_first`, else group 2.
fn take_turns_at_locating(a_first: bool) {
    let (dc1, dc2) = (DcId(1), DcId(2));
    // A's sources (each holds INITIAL_BALANCE), B's source, and DC 2's
    // keys A and B send to.
    let (b, y) = (key(43), key(44));
    let sources: Vec<Key> = (200..208).map(key).collect();
    let xs: Vec<Key> = (100..108).map(key).collect();
    let mut vshards: Vec<VShardId> = [b, y].iter().chain(&xs).chain(&sources).map(|k| k.vshard()).collect();
    vshards.sort_unstable();
    vshards.dedup();
    assert_eq!(vshards.len(), 2 + xs.len() + sources.len(), "every key in its own vshard");
    let in_dc2 = |cfg: EngineConfig| {
        if cfg.node == nid(2) {
            EngineConfig { node: far(2), dc: dc2, ..cfg }
        } else {
            EngineConfig { tune: Tune { learned_cap: 1, ..cfg.tune.clone() }, ..cfg }
        }
    };
    let mut c = Lone::new(2, in_dc2);
    let (g1, g2, gc) = (GroupId::in_dc(dc1, 1).unwrap(), GroupId::in_dc(dc1, 2).unwrap(), GroupId::in_dc(dc2, 1).unwrap());
    let (ga, gb) = if a_first { (g1, g2) } else { (g2, g1) };
    assert_eq!(c.step(0, create(g1, &[1], &[])), Ok(()));
    assert_eq!(c.step(0, create(g2, &[1], &[])), Ok(()));
    assert_eq!(c.step(1, Admin::CreateGroup { group: gc, voters: vec![far(2)], learners: vec![] }), Ok(()));
    for (i, g) in [(0, ga), (0, gb), (1, gc)] {
        c.wait_serving(i, g, 5_000);
    }
    c.epoch = MapEpoch(2);
    c.map = (0..VSHARDS as u16).map(|v| (VShardId(v), if VShardId(v) == b.vshard() { gb } else { ga }, MapEpoch(2))).collect();
    let dc2_map: Vec<_> = (0..VSHARDS as u16).map(|v| (VShardId(v), gc, MapEpoch(2))).collect();
    c.w.control(c.helpers[0], &ToEngine::Map { dc: dc1, epoch: c.epoch, entries: c.map.clone() });
    c.w.control(c.helpers[1], &ToEngine::Map { dc: dc2, epoch: c.epoch, entries: dc2_map });
    for (g, k) in sources.iter().map(|k| (ga, *k)).chain([(gb, b)]) {
        assert_eq!(c.step(0, Admin::Activate { group: g, unit: MoveUnit::VShard(k.vshard()), epoch: 2 }), Ok(()));
    }
    for k in xs.iter().chain([&y]) {
        assert_eq!(c.step(1, Admin::Activate { group: gc, unit: MoveUnit::VShard(k.vshard()), epoch: 2 }), Ok(()));
    }
    for (i, k) in sources.iter().map(|k| (0, *k)).chain([(0, b), (1, y)]) {
        assert!(matches!(c.ask(i, 1, send(k, 1)), KvReply::Done { .. }));
    }
    c.discovery.insert(dc2, vec![(far(2), c.w.addrs[1].clone())]);
    c.w.control(c.helpers[0], &ToEngine::Dc { dc: dc2, doors: vec![(far(2), c.w.addrs[1].clone())] });
    let transfer = |from: Key, to: Key| KvRequest::Transfer { from, to: KeyAt { key: to, dc: dc2 }, amount: 1 };
    let flow = c.w.connect_test(0, Listener::Client);
    let mut id = 10;
    let mut a_sends = |c: &mut Lone, ms: u64| {
        for _ in 0..ms / 2 {
            id += 1;
            let n = usize::try_from(id).unwrap();
            c.w.send_test(flow, &to_bytes(&ClientFrame::Request { id, request: transfer(sources[n / xs.len() % sources.len()], xs[n % xs.len()]) }));
            c.run_until(2, |_, _| false);
        }
    };
    a_sends(&mut c, 40);
    let held = |c: &mut Lone, g: GroupId| c.w.nodes[0].groups.get_mut(&g).and_then(|g| g.leader_mut()).map_or(0, |l| l.held_keys().len());
    // DC 2 answers 40 ms late: node 2 is paused, then handles only what
    // waited for it (the Locate among it), and is paused again.
    let round = |c: &mut Lone, a_sends: &mut dyn FnMut(&mut Lone, u64)| {
        c.w.frozen = Some(1);
        a_sends(c, 40);
        c.w.thaw();
        let mut left = c.w.queue.iter().filter(|(i, _)| *i == 1).count();
        while left > 0 {
            left -= usize::from(c.w.queue.front().is_some_and(|(i, _)| *i == 1));
            if !c.w.step() {
                break;
            }
        }
        c.w.frozen = Some(1);
    };
    round(&mut c, &mut a_sends);
    let lone = c.w.connect_test(0, Listener::Client);
    c.w.send_test(lone, &to_bytes(&ClientFrame::Request { id: 1, request: transfer(b, y) }));
    let (mut b_held, mut a_held, mut answered) = (false, 0, 0);
    for _ in 0..20 {
        round(&mut c, &mut a_sends);
        answered += 1;
        b_held |= held(&mut c, gb) > 0;
        a_held += usize::from(held(&mut c, ga) > 0);
        if b_held && held(&mut c, gb) == 0 {
            break;
        }
    }
    c.w.thaw();
    assert!(b_held, "B's transfer was held (no owner of y's vshard learned)");
    assert!(a_held > 0, "A holds entries again and again: it keeps asking");
    assert_eq!(held(&mut c, gb), 0, "A first {a_first}: B still holds its transfer after {answered} answers to A");
    assert!(answered <= 3, "A first {a_first}: B's transfer was let go after {answered} answers");
}

/// `n` engines with `voters = 3` and periodic sync (only groups of three
/// voters sync periodically), `f` applied to each config.
fn periodic_three(n: usize, f: impl Fn(EngineConfig) -> EngineConfig) -> Lone {
    Lone::new(n, move |cfg| EngineConfig { voters: Voters::THREE, sync_on_commit: false, ..f(cfg) })
}

/// Group `g` on nodes 1..=3, created on each and led by node `lead`.
fn create_three(c: &mut Lone, g: GroupId, lead: usize) {
    for i in 0..3 {
        assert_eq!(c.step(i, create(g, &[1, 2, 3], &[])), Ok(()));
    }
    lead_on(c, g, lead);
}

/// Node `i` leads `g` and serves: leadership moves to it if another leads.
fn lead_on(c: &mut Lone, g: GroupId, i: usize) {
    for _ in 0..10 {
        let led = c.run_until(5_000, |w, _| (0..w.nodes.len()).any(|j| serves(w, j, g)));
        let leader = (0..c.w.nodes.len()).find(|j| serves(&c.w, *j, g));
        match leader {
            Some(l) if l == i => return,
            Some(l) if led => {
                let _ = c.step(l, Admin::TransferLeader { group: g, to: nid(i as u64 + 1) });
                if c.run_until(5_000, |w, _| serves(w, i, g)) {
                    return;
                }
            }
            _ => {}
        }
    }
    panic!("node {} never led group {}: {}", i + 1, g.0, c.w.describe());
}

/// In periodic-sync mode an applied admin step is answered only once a
/// syncfs issued after it landed: a power loss in its sync window would
/// take the step back after the helper was told it is done (a home move
/// that ends with the key frozen at its source, read as moved forever).
#[test]
fn a_periodic_admin_step_is_answered_only_once_a_later_syncfs_landed() {
    let mut c = periodic_three(3, |cfg| cfg);
    create_three(&mut c, G1, 0);
    // The nodes that issued a syncfs within steps (sent, answered).
    let syncfs_nodes = |w: &TestWorld<Kv>, sent: u64, answered: u64| {
        w.log_syncs.iter().filter(|(_, s, g, _)| *g == 0 && *s > sent && *s < answered).map(|(n, _, _, _)| *n).collect::<BTreeSet<usize>>()
    };
    let k: Key = key(42);
    for (i, admin) in [
        Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 },
        Admin::Freeze { group: G1, unit: MoveUnit::Key(k), epoch: 1 },
        Admin::Unfreeze { group: G1, unit: MoveUnit::Key(k), epoch: 1 },
    ]
    .into_iter()
    .enumerate()
    {
        let sent = c.w.steps;
        assert_eq!(c.step(0, admin.clone()), Ok(()), "{admin:?}");
        let answered = c.w.steps;
        // A quorum (2 of the 3) holds it on disk.
        let nodes = syncfs_nodes(&c.w, sent, answered);
        assert!(nodes.len() >= 2, "step {i}: {admin:?} answered at step {answered} with syncfs issued since {sent} only on {nodes:?}");
    }
    // Answered, the key reads as active again.
    assert!(matches!(c.ask(0, 1, send(k, 1)), KvReply::Done { .. }), "{}", c.w.describe());
}

/// In periodic-sync mode an outbox entry goes out only once a quorum of its
/// source holds the batch that sequenced it on disk: sent before, a power loss
/// could take back that batch while the destination keeps what it applied
/// (an entry sequenced again later would then apply twice). While the
/// source's syncfs calls do not land, a transfer's credit waits; once they
/// do, it applies.
#[test]
fn a_periodic_delivery_waits_until_its_source_holds_it_on_disk() {
    let mut c = periodic_three(3, |cfg| cfg);
    let (a, b) = (key(1), key(2));
    assert!(a.vshard() != b.vshard());
    members(&mut c, G1, &[1, 2, 3]);
    members(&mut c, G2, &[1, 2, 3]);
    create_three(&mut c, G1, 0);
    create_three(&mut c, G2, 1);
    for e in c.map.iter_mut().filter(|e| e.0 == b.vshard()) {
        e.1 = G2;
    }
    for h in c.helpers.clone() {
        c.w.control(h, &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    }
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(a.vshard()), epoch: 1 }), Ok(()));
    assert_eq!(c.step(1, Admin::Activate { group: G2, unit: MoveUnit::VShard(b.vshard()), epoch: 1 }), Ok(()));
    assert!(matches!(c.ask(0, 1, send(a, 1)), KvReply::Done { .. }));
    assert!(matches!(c.ask(1, 2, send(b, 1)), KvReply::Done { .. }));
    assert!(c.run_until(5_000, |w, _| drained(w, 0, G1)), "{}", c.w.describe());

    // No syncfs lands anywhere: no quorum holds the transfer's batch.
    c.w.hold_syncfs = vec![0, 1, 2];
    assert!(matches!(c.ask(0, 3, transfer(a, b)), KvReply::Done { .. }), "{}", c.w.describe());
    c.run_until(2_000, |_, _| false);
    assert!(!c.w.held_syncfs.is_empty(), "the source asked for a syncfs");
    assert_eq!(balance(&mut c, 1, 4, b), plinth_kvtest::INITIAL_BALANCE, "credited before its debit was on disk");
    assert!(!drained(&c.w, 0, G1));

    c.w.land_held_syncfs();
    assert!(c.run_until(5_000, |w, _| drained(w, 0, G1)), "{}", c.w.describe());
    assert_eq!(balance(&mut c, 1, 5, b), plinth_kvtest::INITIAL_BALANCE + 1);
    assert_eq!(balance(&mut c, 0, 6, a), plinth_kvtest::INITIAL_BALANCE - 1);
}

/// The source of a delivery records that it arrived, but nobody waits for
/// that record: alone it starts no raft round until `COMPANY_US` passed,
/// and a write that comes meanwhile takes it along in its own round.
#[test]
fn a_delivery_ack_waits_for_a_write_to_share_its_round() {
    let mut c = Lone::new(2, |cfg| EngineConfig { voters: Voters::ONE, ..cfg });
    let (a, b) = (key(1), key(2));
    assert!(a.vshard() != b.vshard());
    members(&mut c, G1, &[1]);
    members(&mut c, G2, &[2]);
    for e in c.map.iter_mut().filter(|e| e.0 == b.vshard()) {
        e.1 = G2;
    }
    for h in c.helpers.clone() {
        c.w.control(h, &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    }
    for (i, g, k) in [(0, G1, a), (1, G2, b)] {
        assert_eq!(c.step(i, create(g, &[i as u64 + 1], &[])), Ok(()));
        c.wait_serving(i, g, 5_000);
        assert_eq!(c.step(i, Admin::Activate { group: g, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
        assert!(matches!(c.ask(i, 1, send(k, 1)), KvReply::Done { .. }));
    }
    let applied = |w: &TestWorld<Kv>, i: usize, g: GroupId| w.nodes[i].leader_state(g).map_or(0, |s| s.applied().0);
    // Transfers 1 from `a` to `b` and runs until `b` has it: when that was,
    // and what the source had applied.
    let deliver = |c: &mut Lone, id: u64| {
        let before = applied(&c.w, 1, G2);
        assert!(matches!(c.ask(0, id, transfer(a, b)), KvReply::Done { .. }), "{}", c.w.describe());
        assert!(c.run_until(1_000, |w, _| applied(w, 1, G2) > before), "{}", c.w.describe());
        (c.w.now, applied(&c.w, 0, G1))
    };
    let company_ms = crate::batch::COMPANY_US / 1_000;

    // Alone: its own round, once the wait is over.
    let (at, before) = deliver(&mut c, 2);
    assert!(!drained(&c.w, 0, G1));
    assert!(c.run_until(1_000, |w, _| drained(w, 0, G1)), "{}", c.w.describe());
    let waited = c.w.now.0.saturating_sub(at.0) / 1_000_000;
    assert!((company_ms..company_ms + 10).contains(&waited), "recorded after {waited} ms");
    assert_eq!(applied(&c.w, 0, G1), before + 1);

    // With a write: one round for both.
    let (_, before) = deliver(&mut c, 3);
    assert!(c.run_until(1_000, |w, _| w.nodes[0].groups.get_mut(&G1).and_then(|g| g.leader_mut()).is_some_and(|l| l.batch_open())), "the ack never reached the open batch");
    assert!(!drained(&c.w, 0, G1));
    assert!(matches!(c.ask(0, 4, send(a, 2)), KvReply::Done { .. }));
    assert!(drained(&c.w, 0, G1), "the write left the ack behind");
    assert_eq!(applied(&c.w, 0, G1), before + 1);
}

/// An engine for one voter per group stops at its start if it has a member of
/// a group with three (the other way see [`grow`]).
#[test]
fn a_member_of_three_stops_an_engine_for_one_voter() {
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
    let me = nid(l as u64 + 1);
    let other = nid(((l + 1) % 3) as u64 + 1);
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

/// What the planner and the new engine's helper do for a restore of `from`
/// as `to` at `index`: S3 gets `to`'s base there (`from`'s chain merged,
/// under `to`'s name) and `from`'s side part there.
fn store_restored_base(s3: &mut BTreeMap<String, Vec<u8>>, from: GroupId, to: GroupId, index: u64) -> Admin {
    use plinth_core::control::Uploaded;
    let merged = crate::testkit::merged_base(&chain(s3, from), index).expect("a chain up to the index");
    let mut base = Vec::new();
    plinth_state::snapfile::regroup(&mut &merged[..], to, &[], &mut base).expect("a whole state");
    s3.insert(s3_key(to, &Uploaded::Snapshot { index: LogIndex(index) }), base);
    if let Some(part) = s3.get(&side_key(from, index)).cloned() {
        s3.insert(side_key(to, index), part);
    }
    let (index, term) = plinth_state::snapfile::end(&mut &merged[..]).expect("a whole state");
    Admin::RestoreGroup { group: to, from, index, term }
}

/// The S3 key of the side part of group `g`'s snapshot at `index`.
fn side_key(g: GroupId, index: u64) -> String {
    s3_key(g, &plinth_core::control::Uploaded::Side { index: LogIndex(index), time: plinth_core::LogTime(0) })
}

/// Fast slices and snapshots, `voters = 1`.
fn restore_tune(cfg: EngineConfig) -> EngineConfig {
    EngineConfig { voters: Voters::ONE, tune: Tune { slice_ms: 200, snapshot_interval_ms: 2_000, ..Tune::default() }, ..cfg }
}

/// Two engines; group 1 on the first serves `keys` (one vshard each),
/// each written 3 times, and S3 holds a snapshot covering every write:
/// its index.
fn lone_with_snapshot(keys: &[Key]) -> (Lone, u64) {
    lone_with_snapshot_of::<Kv>(keys)
}

/// `lone_with_snapshot` for engine `E`.
fn lone_with_snapshot_of<E: LoneEngine>(keys: &[Key]) -> (LoneOf<E>, u64) {
    let mut c = LoneOf::<E>::new(2, restore_tune);
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    for k in keys {
        assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
        for n in 1..=3 {
            assert!(matches!(c.ask(0, n, send(*k, n)), KvReply::Done { .. }), "{}", c.w.describe());
        }
    }
    let written = c.status(0, G1).applied.0;
    for _ in 0..30 {
        if c.newest_snapshot(G1).is_some_and(|s| s >= written) {
            break;
        }
        c.run_until(1_000, |_, _| false);
    }
    let s = c.newest_snapshot(G1).filter(|s| *s >= written).expect("a snapshot covering every write in S3");
    (c, s)
}

/// The new group of the restore tests.
const G3: GroupId = GroupId(3);

/// Give `keys`' vshards to group 3 at epoch 2 in the map node `i`'s
/// helper sends, wait until group 3 serves there and serve them
/// (`Unfreeze`), as the planner does after the swap.
fn serve_restored<E: LoneEngine>(c: &mut LoneOf<E>, i: usize, keys: &[Key]) {
    c.epoch = MapEpoch(2);
    for e in c.map.iter_mut().filter(|e| keys.iter().any(|k| k.vshard() == e.0)) {
        e.1 = G3;
        e.2 = MapEpoch(2);
    }
    c.w.control(c.helpers[i], &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    c.wait_serving(i, G3, 10_000);
    for k in keys {
        assert_eq!(c.step(i, Admin::Unfreeze { group: G3, unit: MoveUnit::VShard(k.vshard()), epoch: 2 }), Ok(()));
    }
}

/// A consumer of the change stream that read more than a history still has is
/// told so once other writes have taken the indexes it read, and goes on from
/// where the log begins. Until then there is nothing new for it.
#[test]
fn a_change_stream_position_of_a_lost_history_is_not_read_on_from() {
    use plinth_core::feed::FeedMark;
    let k = key(42);
    let (mut c, s) = lone_with_snapshot(&[k]);
    let read = |c: &mut Lone, i: usize, group: GroupId, after: FeedMark| {
        let request = Request::Core(plinth_core::request::CoreRequest::ReadLog { group, after, max_bytes: 1 << 20 });
        match c.ask(i, 70, request) {
            KvReply::Log { entries, last, trimmed } => (entries.into_iter().map(|(at, _)| at.0).collect::<Vec<u64>>(), last, trimmed),
            other => panic!("{other:?}: {}", c.w.describe()),
        }
    };
    let (_, kept, _) = read(&mut c, 0, G1, FeedMark::default());
    assert_eq!(kept.index, c.status(0, G1).applied, "read to the end");
    for n in 4..=8 {
        assert!(matches!(c.ask(0, n, send(k, n)), KvReply::Done { .. }));
    }
    let (entries, lost, trimmed) = read(&mut c, 0, G1, kept);
    assert!(!trimmed && entries.len() >= 5 && lost.index == c.status(0, G1).applied, "{entries:?} {lost:?}");
    assert_eq!(read(&mut c, 0, G1, lost), (vec![], lost, false), "nothing new");

    // The group goes on from its snapshot: the last writes are gone.
    c.w.frozen = Some(0);
    let start = store_restored_base(&mut c.s3, G1, G3, s);
    assert_eq!(c.step(1, start), Ok(()));
    serve_restored(&mut c, 1, &[k]);
    assert!(c.status(1, G3).applied < lost.index, "{}", c.w.describe());
    assert_eq!(read(&mut c, 1, G3, lost), (vec![], lost, false), "not there yet");
    let mut n = 4;
    while c.status(1, G3).applied <= lost.index {
        assert!(matches!(c.ask(1, n, send(k, n)), KvReply::Done { .. }));
        n += 1;
    }
    let (entries, last, trimmed) = read(&mut c, 1, G3, lost);
    assert!(entries.is_empty() && trimmed, "other writes have those indexes: {entries:?}");
    assert_eq!(last.index, LogIndex(s), "the log begins after the snapshot");
    let (entries, _, trimmed) = read(&mut c, 1, G3, last);
    assert!(!trimmed && entries.contains(&(lost.index.0 + 1)), "{entries:?}");
}

/// The owner's restore test. The lone voter's machine dies; its group comes
/// back as a new group on another engine, from its newest snapshot S in
/// S3: the map gives the new group its vshards at the next epoch, and it
/// serves reads and writes of every key it had up to S. Starting it again
/// is done at once. When the old machine returns, its engine serves
/// nothing before its helper's first map, its helper drops the old group
/// before sending that map, and the engine, started again, owns nothing.
#[test]
fn a_lone_voters_group_comes_back_on_another_engine_and_its_old_member_owns_nothing() {
    lone_group_comes_back::<Kv>();
}

/// The same with a RAM cache (`Unit::EVICT` PerKey and IndexOnly): the
/// restored group reads its units back from the base made for it.
#[test]
fn a_lone_voters_group_comes_back_with_a_ram_cache() {
    lone_group_comes_back::<plinth_kvtest::KvCache>();
    lone_group_comes_back::<plinth_kvtest::KvIndexed>();
}

/// The owner's restore test for engine `E`.
fn lone_group_comes_back<E: LoneEngine>() {
    let keys = [key(42), key(7)];
    assert_ne!(keys[0].vshard(), keys[1].vshard());
    let (mut c, s) = lone_with_snapshot_of::<E>(&keys);
    // The machine is gone: nothing reaches its engine any more.
    c.w.frozen = Some(0);
    let start = store_restored_base(&mut c.s3, G1, G3, s);
        assert_eq!(c.step(1, start.clone()), Ok(()));
    serve_restored(&mut c, 1, &keys);
    assert_eq!(c.status(1, G3).first_index, LogIndex(s + 1), "the log starts after the snapshot");
    if <E::Unit as plinth_state::store::Unit>::EVICT != plinth_state::cache::Evict::Off {
        let out = c.run_until(10_000, |w, _| {
            w.nodes[1].debug_evict();
            w.nodes[1].leader_state(G3).is_some_and(|st| keys.iter().all(|k| st.sh.units.out_of_ram(plinth_state::store::bkey(*k))))
        });
        assert!(out, "the restored units never left RAM: {}", c.w.describe());
    }
    for (i, k) in keys.into_iter().enumerate() {
        let id = 10 * (i as u64 + 1);
        assert_eq!(history_len(&c.ask(1, id, history(k))), 3, "every write up to S: {}", c.w.describe());
        assert!(matches!(c.ask(1, id + 1, send(k, 4)), KvReply::Done { .. }), "{}", c.w.describe());
        assert_eq!(history_len(&c.ask(1, id + 2, history(k))), 4);
    }
    assert_eq!(c.step(1, start), Ok(()), "done at once on its engine");
    assert!(c.status(1, G3).role == Role::Leader);

    // The old machine returns: a reboot with its disk, before its helper.
    c.w.frozen = None;
    c.w.held.clear();
    c.w.restart(0, restore_tune(config(1)));
    c.run_until(2_000, |_, _| false);
    assert!(c.w.nodes[0].groups.get(&G1).is_some(), "it starts its old group from its log");
    assert_eq!(c.ask(0, 50, send(keys[0], 9)), KvReply::Err(CoreError::NotReady), "no map yet");
    let read_log = Request::Core(plinth_core::request::CoreRequest::ReadLog { group: G1, after: Default::default(), max_bytes: 1 << 20 });
    assert_eq!(c.ask(0, 51, read_log), KvReply::Err(CoreError::NotReady), "nothing at all before the map");
    let read_feed = Request::Core(plinth_core::request::CoreRequest::ReadFeed {
        from: vec![plinth_core::feed::FeedFrom { pos: plinth_core::feed::FeedPos::start(G1), checkpoints: Vec::new() }],
        wait_ms: 0,
        max_bytes: 1 << 20,
    });
    assert_eq!(c.ask(0, 151, read_feed), KvReply::Err(CoreError::NotReady), "no feed either");
    // Its helper drops the restored group before it sends the map.
    let h = c.w.connect_test(0, Listener::Control);
    c.helpers[0] = h;
    c.w.control(h, &ToEngine::Admin(Admin::DropGroup { group: G1, to: G3 }));
    let stopped = c.run_until(1_000, |w, _| w.nodes[0].groups.get(&G1).is_none_or(|g| g.leaving()));
    assert!(stopped, "stopped as the drop arrives, before its marker lands");
    c.w.control(h, &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    assert!(matches!(c.ask(0, 152, send(keys[0], 9)), KvReply::Err(_)), "it serves nothing");
    let dropped = c.run_until(5_000, |_, done| done.iter().any(|(i, a, r)| *i == 0 && matches!(a, Admin::DropGroup { .. }) && r.is_ok()));
    assert!(dropped, "not dropped: {}", c.w.describe());
    assert!(c.w.disks[0].files.contains_key("log/1.dropped") && !c.w.nodes[0].should_exit());
    assert!(!c.w.disks[0].open.values().any(|p| p.starts_with("log/1/")), "its files are closed");
    // Started again: it owns nothing.
    c.restart(0, restore_tune(config(1)));
    c.run_until(2_000, |_, _| false);
    assert!(c.w.nodes[0].groups.get(&G1).is_none(), "the dropped group stays dropped");
    assert!(matches!(c.ask(0, 52, send(keys[0], 9)), KvReply::Err(CoreError::Moved { .. })));
    assert_eq!(c.step(0, Admin::DropGroup { group: G1, to: G3 }), Ok(()), "done at once without the group");
    assert!(!c.w.nodes[0].should_exit());
    assert_eq!(history_len(&c.ask(1, 60, history(keys[0]))), 4, "the restored group serves on");
}

/// Where a restore's engine crashes in [`a_restore_crashed_at_each_step_starts_again`].
#[derive(Clone, Copy, Debug, PartialEq)]
enum RestoreCrash {
    /// The log's first file exists, nothing in it.
    Created,
    /// The snapshot marker and commit are written, not answered.
    Written,
    /// Answered; the base is not fetched yet.
    Answered,
    /// The fetched base is kept on disk (`.base`, written as it installs).
    BaseKept,
    /// Its side part too.
    SideKept,
}

/// Crash points of `Admin::RestoreGroup` and of the install of its base:
/// the new group's engine crashes at each `RestoreCrash` step. Started again
/// from its own disk and asked again, it comes up from the snapshot and
/// serves every write up to it.
#[test]
fn a_restore_crashed_at_each_step_starts_again() {
    use RestoreCrash::*;
    let keys = [key(42)];
    for at in [Created, Written, Answered, BaseKept, SideKept] {
        let (mut c, s) = lone_with_snapshot(&keys);
        c.w.frozen = Some(0);
        let start = store_restored_base(&mut c.s3, G1, G3, s);
        c.done.clear();
        c.w.control(c.helpers[1], &ToEngine::Admin(start.clone()));
        let reached = |w: &mut World, done: &[Done]| {
            let in_log = |w: &World| w.disks[1].files.iter().filter(|(p, _)| p.starts_with("log/3/")).map(|(_, b)| b.len()).collect::<Vec<_>>();
            match at {
                Created => !in_log(w).is_empty() && done.is_empty(),
                Written => in_log(w).iter().any(|n| *n > 0) && done.is_empty(),
                Answered => !done.is_empty(),
                BaseKept => w.disks[1].files.keys().any(|p| p.starts_with("snap/3/") && p.ends_with(".base")),
                SideKept => w.disks[1].files.keys().any(|p| p.starts_with("snap/3/") && p.ends_with(".sec")),
            }
        };
        assert!(c.run_until(10_000, reached), "{at:?} never reached: {}", c.w.describe());
        c.restart(1, restore_tune(config(2)));
        c.run_until(1_000, |_, _| false);
        assert_eq!(c.w.nodes[1].groups.get(&G3).is_some_and(|g| g.awaits_start()), at == Created, "{at:?}");
        assert_eq!(c.step(1, start.clone()), Ok(()), "{at:?}");
        serve_restored(&mut c, 1, &keys);
        assert_eq!(c.status(1, G3).first_index, LogIndex(s + 1), "{at:?}");
        assert_eq!(history_len(&c.ask(1, 10, history(keys[0]))), 3, "{at:?}: {}", c.w.describe());
        assert!(matches!(c.ask(1, 11, send(keys[0], 4)), KvReply::Done { .. }), "{at:?}");
    }
}

/// The base of a restored group and its side part stay on its engine's disk.
/// With both the group starts again while the stores are away. With the base
/// alone it waits for them: what is queued in the part is not lost.
#[test]
fn a_restored_group_starts_again_without_the_stores_once_it_has_both_files() {
    let keys = [key(42)];
    for has_side in [false, true] {
        let (mut c, s) = lone_with_snapshot(&keys);
        c.w.frozen = Some(0);
        let start = store_restored_base(&mut c.s3, G1, G3, s);
        c.w.control(c.helpers[1], &ToEngine::Admin(start));
        let (base, side) = (files::base_path(G3, LogIndex(s)), files::side_path(G3, LogIndex(s)));
        assert!(c.run_until(10_000, |w, _| w.disks[1].files.contains_key(if has_side { &side } else { &base })), "{}", c.w.describe());
        assert_eq!(c.w.disks[1].files.contains_key(&side), has_side);
        c.restart(1, restore_tune(config(2)));
        // Nobody answers a fetch.
        assert_eq!(c.w.run_until(20_000, |w| serves(w, 1, G3)), has_side, "{}", c.w.describe());
        c.wait_serving(1, G3, 10_000);
        let part = &c.s3[&side_key(G3, s)];
        assert!(!part.is_empty() && c.w.disks[1].files.get(&side) == Some(part), "{}", c.w.describe());
    }
}

/// A side part that is gone before the engine opened it is fetched again.
#[test]
fn a_side_part_that_does_not_open_is_fetched_again() {
    let (mut c, s) = lone_with_snapshot(&[key(42)]);
    c.w.frozen = Some(0);
    let start = store_restored_base(&mut c.s3, G1, G3, s);
    c.w.control(c.helpers[1], &ToEngine::Admin(start));
    let base = files::base_path(G3, LogIndex(s));
    let gone = c.run_until(10_000, |w, _| {
        let files = &mut w.disks[1].files;
        let all = files.len();
        if files.contains_key(&base) {
            files.retain(|path, _| !path.starts_with("fetch/"));
        }
        files.len() < all
    });
    assert!(gone, "never fetched: {}", c.w.describe());
    c.wait_serving(1, G3, 10_000);
    assert_eq!(c.w.disks[1].files.get(&files::side_path(G3, LogIndex(s))), Some(&c.s3[&side_key(G3, s)]));
}

/// The stores have no side part of an old snapshot any more, and nothing in it
/// counted: the empty one that the helper answers with is not kept as the
/// snapshot's.
#[test]
fn an_empty_side_part_is_not_kept() {
    let (mut c, s) = lone_with_snapshot(&[key(42)]);
    c.w.frozen = Some(0);
    let start = store_restored_base(&mut c.s3, G1, G3, s);
    c.s3.remove(&side_key(G3, s)).expect("the part");
    assert_eq!(c.step(1, start), Ok(()));
    c.wait_serving(1, G3, 10_000);
    let kept = |path: String| c.w.disks[1].files.contains_key(&path);
    assert!(kept(files::base_path(G3, LogIndex(s))) && !kept(files::side_path(G3, LogIndex(s))));
}

/// A 1-voter `CreateGroup` crashed after its log's first file is created,
/// before anything is in it: started again the member waits, and the same
/// step creates the group.
#[test]
fn a_lone_create_crashed_before_its_first_write_is_created_again() {
    let mut c = Lone::new(1, restore_tune);
    c.w.control(c.helpers[0], &ToEngine::Admin(create(G1, &[1], &[])));
    let created = c.run_until(5_000, |w, done| w.disks[0].files.keys().any(|p| p.starts_with("log/1/")) && done.is_empty());
    assert!(created, "{}", c.w.describe());
    c.restart(0, restore_tune(config(1)));
    c.run_until(1_000, |_, _| false);
    assert!(c.w.nodes[0].groups.get(&G1).is_some_and(|g| g.awaits_start()));
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(key(42).vshard()), epoch: 1 }), Ok(()));
    assert!(matches!(c.ask(0, 1, send(key(42), 1)), KvReply::Done { .. }));
}

/// A crash point of `Admin::DropGroup`: the old engine crashes right after
/// the drop marker is created, before it answers. Started again it does not
/// start the group, and the repeated drop is done at once.
#[test]
fn a_drop_crashed_after_its_marker_is_done_on_the_next_start() {
    let (mut c, _) = lone_with_snapshot(&[key(42)]);
    c.done.clear();
    c.w.control(c.helpers[0], &ToEngine::Admin(Admin::DropGroup { group: G1, to: G3 }));
    let marked = c.run_until(5_000, |w, done| w.disks[0].files.contains_key("log/1.dropped") && done.is_empty());
    assert!(marked, "no marker: {}", c.w.describe());
    c.restart(0, restore_tune(config(1)));
    c.run_until(1_000, |_, _| false);
    assert!(c.w.nodes[0].groups.get(&G1).is_none(), "started a dropped group");
    assert_eq!(c.step(0, Admin::DropGroup { group: G1, to: G3 }), Ok(()));
    assert!(!c.w.nodes[0].should_exit());
}

/// A delivery of `seq` into group 1 (a stream from group 9) on a new peer
/// connection to node `at`, then 300 ms of the world without the helpers.
fn deliver(c: &mut Lone, at: usize, seq: u64) {
    use plinth_core::engine::StreamEntry;
    use plinth_core::{StreamKey, StreamSeq};
    type PeerMsg = plinth_core::peer::PeerMsg<plinth_kvtest::KvItem>;
    let p = c.w.connect_test(at, Listener::Peer);
    c.w.send_test(p, &to_bytes(&PeerMsg::Hello { node: nid(9), addr: String::new() }));
    let stream = StreamKey { src_dc: DcId(1), src_group: GroupId(9), dst_dc: DcId(1), dst_group: G1 };
    let entry = StreamEntry { seq: StreamSeq(seq), key: key(42), item: plinth_kvtest::KvItem::Refund { amount: 1 }, unblocks: false };
    c.w.send_test(p, &to_bytes(&PeerMsg::Deliveries { stream, acked: StreamSeq(0), epoch: 0, bases: Vec::new(), entries: vec![entry], skipped: Vec::new(), restores: Vec::new() }));
    c.w.run_until(300, |_| false);
}

/// A request on node `at`, run without answering the helpers: they stay
/// silent.
fn ask_silent(c: &mut Lone, at: usize, id: u64, request: Request) -> KvReply {
    let client = c.w.connect_test(at, Listener::Client);
    c.w.send_test(client, &to_bytes(&ClientFrame::Request { id, request }));
    let mut got = None;
    let answered = c.w.run_until(10_000, |w| {
        got = client_replies(w, client).into_iter().find(|(i, _)| *i == id).map(|(_, r)| r).or(got.take());
        got.is_some()
    });
    assert!(answered, "no reply to {id}: {}", c.w.describe());
    got.unwrap_or(KvReply::Err(CoreError::NotReady))
}

/// The self-fence: a lone voter whose helper sent nothing for longer than
/// its keep-alive allows serves nothing and proposes nothing, not before
/// that bound. A new helper connection's map ends the fence; one whose
/// view has the group restored drops it first, so it never serves again.
#[test]
fn a_lone_voter_fences_itself_once_its_helper_is_silent_past_the_bound() {
    let k = key(42);
    let mut c = Lone::new(1, |cfg| EngineConfig { voters: Voters::ONE, ..cfg });
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    let silent = |c: &mut Lone| {
        c.w.control(c.helpers[0], &ToEngine::KeepAlive { silence_ms: 2_000 });
        c.w.run_until(1_900, |_| false);
        assert!(matches!(ask_silent(c, 0, 1, send(k, 1)), KvReply::Done { .. }), "fenced before the bound");
        c.w.run_until(600, |_| false);
        assert_eq!(ask_silent(c, 0, 2, send(k, 2)), KvReply::Err(CoreError::NotReady), "not fenced past the bound");
    };
    let before = c.status(0, G1).applied;
    // The source group's voters are known: a 1-voter engine opens no
    // stream from a group it does not know.
    c.w.control(c.helpers[0], &ToEngine::Members { dc: DcId(1), group: GroupId(9), voters: vec![nid(9)] });
    deliver(&mut c, 0, 1);
    assert!(c.status(0, G1).applied > before, "a delivery applies while not fenced");
    silent(&mut c);
    let applied = c.status(0, G1).applied;
    deliver(&mut c, 0, 2);
    c.w.run_until(3_000, |_| false);
    assert_eq!(c.status(0, G1).applied, applied, "a fenced engine proposes nothing, nor takes a delivery");
    let read_log = Request::Core(plinth_core::request::CoreRequest::ReadLog { group: G1, after: Default::default(), max_bytes: 1 << 20 });
    assert_eq!(ask_silent(&mut c, 0, 3, read_log), KvReply::Err(CoreError::NotReady));
    // A new helper: its map ends the fence.
    c.helpers[0] = c.connect_helper(0);
    assert!(matches!(c.ask(0, 4, send(k, 3)), KvReply::Done { .. }));
    // Fenced again, and restored elsewhere meanwhile: the new helper drops
    // the group before its map.
    silent(&mut c);
    let h = c.w.connect_test(0, Listener::Control);
    c.helpers[0] = h;
    c.done.clear();
    c.w.control(h, &ToEngine::Admin(Admin::DropGroup { group: G1, to: G3 }));
    c.w.control(h, &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    let dropped = c.run_until(5_000, |_, done| done.iter().any(|(_, a, r)| matches!(a, Admin::DropGroup { .. }) && r.is_ok()));
    assert!(dropped, "{}", c.w.describe());
    assert!(c.w.nodes[0].groups.get(&G1).is_none(), "never served again");
}

/// Only a keep-alive says that the helper's registration is alive: a helper
/// cut off from etcd still stores objects and measures its disk, and what
/// it says of those does not hold off the fence.
#[test]
fn other_helper_frames_do_not_hold_off_the_fence() {
    let k = key(42);
    let mut c = Lone::new(1, |cfg| EngineConfig { voters: Voters::ONE, ..cfg });
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    c.w.control(c.helpers[0], &ToEngine::KeepAlive { silence_ms: 2_000 });
    for _ in 0..5 {
        c.w.run_until(500, |_| false);
        c.w.control(c.helpers[0], &ToEngine::DiskSpace(DiskSpace::Ok));
    }
    assert_eq!(ask_silent(&mut c, 0, 1, send(k, 1)), KvReply::Err(CoreError::NotReady), "not fenced past the bound");
}

/// The self-fence after a stall of the engine's own loop: a keep-alive that
/// waited in the socket while the engine was paused longer than half the
/// allowed silence does not count, so the engine fences on time. One read
/// in a normal tick after the stall counts.
#[test]
fn a_keep_alive_read_after_an_engine_stall_does_not_count() {
    let k = key(42);
    for later in [false, true] {
        let mut c = Lone::new(1, |cfg| EngineConfig { voters: Voters::ONE, ..cfg });
        assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
        c.wait_serving(0, G1, 5_000);
        assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
        c.w.control(c.helpers[0], &ToEngine::KeepAlive { silence_ms: 2_000 });
        c.w.run_until(100, |_| false);
        // Paused 1.6 s (above 1 s, half the silence) with a keep-alive queued.
        c.w.frozen = Some(0);
        c.w.run_until(100, |_| false);
        c.w.now = c.w.now.plus_ms(1_400);
        c.w.control(c.helpers[0], &ToEngine::KeepAlive { silence_ms: 2_000 });
        c.w.run_until(100, |_| false);
        c.w.now = c.w.now.plus_ms(100);
        c.w.thaw();
        c.w.run_until(300, |_| false);
        if later {
            c.w.control(c.helpers[0], &ToEngine::KeepAlive { silence_ms: 2_000 });
        }
        c.w.run_until(300, |_| false);
        let r = ask_silent(&mut c, 0, 1, send(k, 1));
        if later {
            assert!(matches!(r, KvReply::Done { .. }), "a keep-alive in a normal tick counts: {r:?}");
        } else {
            assert_eq!(r, KvReply::Err(CoreError::NotReady), "the keep-alive read after the stall counted");
        }
    }
}

/// Pause node 0 where it stands. Its timers stay due and its inputs wait.
fn pause(c: &mut Lone) {
    c.w.frozen = Some(0);
}

/// Resume node 0 as the runtime does after a pause: first the inputs that
/// waited, then the timers due, in due order.
fn resume(c: &mut Lone) {
    c.w.held.sort_by_key(|(_, input)| matches!(input, plinth_core::io::Input::Timer { .. }));
    c.w.thaw();
}

/// A lone voter paused past its helper's silence bound, its group restored
/// on another engine and written there meanwhile, tells no client anything
/// from its old copy when it runs again: not a read that waited in the
/// socket or for its round, nor a write whose log write ended meanwhile
/// (the restored group lacks it).
#[test]
fn an_engine_paused_past_the_silence_bound_answers_nothing_that_waited() {
    let k = key(42);
    for (what, request) in [("read in the socket", history(k)), ("read taken before", history(k)), ("write in the log", send(k, 9))] {
        let (mut c, s) = lone_with_snapshot(&[k]);
        c.w.control(c.helpers[0], &ToEngine::KeepAlive { silence_ms: 2_000 });
        let client = c.w.connect_test(0, Listener::Client);
        c.run_until(500, |_, _| false);
        let request = to_bytes(&ClientFrame::Request { id: 1, request });
        let syncs = c.w.log_syncs.len();
        match what {
            "read in the socket" => {}
            // The turn that took it from the socket is not over.
            "read taken before" => {
                c.w.send_test(client, &request);
                while c.w.queue.iter().any(|(to, input)| *to == 0 && matches!(input, plinth_core::io::Input::Received { .. })) {
                    c.w.step();
                }
            }
            // Its sync was started; it ends during the pause.
            _ => {
                c.w.send_test(client, &request);
                while c.w.log_syncs.len() == syncs {
                    c.w.step();
                }
            }
        }
        assert!(client_replies(&mut c.w, client).is_empty(), "{what}: answered before the pause");
        pause(&mut c);
        // The planner waits at least twice the silence bound.
        c.run_until(4_100, |_, _| false);
        let start = store_restored_base(&mut c.s3, G1, G3, s);
        assert_eq!(c.step(1, start), Ok(()));
        serve_restored(&mut c, 1, &[k]);
        assert_eq!(c.ask(1, 10, send(k, 4)), KvReply::Done { version: 4 }, "the restored group takes a write");
        if what == "read in the socket" {
            c.w.send_test(client, &request);
        }
        resume(&mut c);
        let mut got = None;
        c.run_until(3_000, |w, _| {
            got = client_replies(w, client).into_iter().find(|(i, _)| *i == 1).map(|(_, r)| r).or(got.take());
            got.is_some()
        });
        assert!(matches!(got, None | Some(KvReply::Err(CoreError::NotReady))), "{what}: answered {got:?}; version 4 is acknowledged on the other engine");
    }
}

// ----- stream handover -----------------------------------------------------

/// A transfer of 1 from `from` to `to`.
fn transfer(from: Key, to: Key) -> Request {
    plinth_kvtest::KvRequest::Transfer { from, to: plinth_core::KeyAt { key: to, dc: DcId(1) }, amount: 1 }
}

/// `k`'s balance, read on node `at`.
fn balance(c: &mut Lone, at: usize, id: u64, k: Key) -> u64 {
    match c.ask(at, id, history(k)) {
        KvReply::Value { balance, .. } => balance,
        other => panic!("read of {k:?}: {other:?}"),
    }
}

/// Every helper tells its engine `group`'s voters.
fn members(c: &mut Lone, group: GroupId, voters: &[u64]) {
    for h in c.helpers.clone() {
        c.w.control(h, &ToEngine::Members { dc: DcId(1), group, voters: voters.iter().map(|n| nid(*n)).collect() });
    }
}

/// Node `i` leads `g` and its outbox streams are all acknowledged.
fn drained(w: &World, i: usize, g: GroupId) -> bool {
    w.nodes[i].leader_state(g).is_some_and(|s| s.pending_streams().is_empty())
}

/// Variants of the handover tests.
#[derive(Clone, Copy, Debug)]
struct Ho {
    /// The second engine learns of the restore late (`handed_over`).
    lag: bool,
    /// Both live engines restart after the retarget (`handed_over`).
    restart: bool,
    /// One outbox entry per destination in RAM: queues spill to disk.
    spill: bool,
}

impl Ho {
    fn config(self, cfg: EngineConfig) -> EngineConfig {
        let cfg = restore_tune(cfg);
        let tune = Tune { outbox_ram_cap: if self.spill { 1 } else { cfg.tune.outbox_ram_cap }, ..cfg.tune.clone() };
        EngineConfig { tune, ..cfg }
    }
}

/// The key of group 1 that nothing is sent to before its restore.
fn quiet_key() -> Key {
    key(13)
}

/// Three engines: group 1 on the first serves key `a` (and `quiet_key`),
/// group 2 on the second key `b`. Transfers go both ways, then the second engine is cut
/// off while more go both ways: group 1's credits for `b` wait in its
/// queue, and group 2's for `a` in its own. S3 then holds a snapshot of
/// group 1 covering its writes, with its queue: its index. Returns the
/// transfers group 1 and group 2 made.
fn handover_world(a: Key, b: Key, o: Ho) -> (Lone, u64, u64, u64) {
    let mut c = Lone::new(3, move |cfg| o.config(cfg));
    members(&mut c, G1, &[1]);
    members(&mut c, G2, &[2]);
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    assert_eq!(c.step(1, create(G2, &[2], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    c.wait_serving(1, G2, 5_000);
    for e in c.map.iter_mut().filter(|e| e.0 == b.vshard()) {
        e.1 = G2;
    }
    for h in c.helpers.clone() {
        c.w.control(h, &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    }
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(a.vshard()), epoch: 1 }), Ok(()));
    let q = quiet_key();
    assert!(q.vshard() != a.vshard() && q.vshard() != b.vshard());
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(q.vshard()), epoch: 1 }), Ok(()));
    assert!(matches!(c.ask(0, 3, send(q, 1)), KvReply::Done { .. }));
    assert_eq!(c.step(1, Admin::Activate { group: G2, unit: MoveUnit::VShard(b.vshard()), epoch: 1 }), Ok(()));
    assert!(matches!(c.ask(0, 1, send(a, 1)), KvReply::Done { .. }));
    assert!(matches!(c.ask(1, 2, send(b, 1)), KvReply::Done { .. }));
    let (mut from_1, mut from_2) = (0, 0);
    for n in 0..3 {
        assert!(matches!(c.ask(0, 10 + n, transfer(a, b)), KvReply::Done { .. }), "{}", c.w.describe());
        assert!(matches!(c.ask(1, 20 + n, transfer(b, a)), KvReply::Done { .. }), "{}", c.w.describe());
        (from_1, from_2) = (from_1 + 1, from_2 + 1);
    }
    assert!(c.run_until(5_000, |w, _| drained(w, 0, G1) && drained(w, 1, G2)), "{}", c.w.describe());
    c.w.cut = Some(1);
    for n in 0..4 {
        assert!(matches!(c.ask(0, 30 + n, transfer(a, b)), KvReply::Done { .. }), "{}", c.w.describe());
        assert!(matches!(c.ask(1, 40 + n, transfer(b, a)), KvReply::Done { .. }), "{}", c.w.describe());
        (from_1, from_2) = (from_1 + 1, from_2 + 1);
    }
    let written = c.status(0, G1).applied.0;
    let s = (0..30).find_map(|_| {
        let s = c.newest_snapshot(G1).filter(|s| *s >= written);
        if s.is_none() {
            c.run_until(1_000, |_, _| false);
        }
        s
    });
    let s = s.expect("a snapshot covering every write in S3");
    assert!(!drained(&c.w, 0, G1), "group 1's queue for group 2 is in its snapshot");
    (c, s, from_1, from_2)
}

/// Group 1 of `handover_world` restored as group 3 on the third engine
/// after its machine died, group 2 having queued more for it meanwhile:
/// the fence (every engine learns group 1 is group 3 now), the start, and
/// group 1's vshards given to group 3. With `lag`, the second engine's
/// helper learns all of it only seconds after group 3 started sending.
/// With `restart`, both engines restart (new processes, new helpers) once
/// group 2's retarget applied: group 3 again from its restored base and
/// its log. Runs until both queues drain. Returns the keys and the
/// transfers each side made.
fn handed_over(o: Ho) -> (Lone, Key, Key, u64, u64) {
    let Ho { lag, restart, .. } = o;
    let (a, b) = (key(42), key(7));
    assert_ne!(a.vshard(), b.vshard());
    let (mut c, s, from_1, mut from_2) = handover_world(a, b, o);
    c.w.frozen = Some(0);
    c.w.cut = None;
    for n in 0..3 {
        assert!(matches!(c.ask(1, 50 + n, transfer(b, a)), KvReply::Done { .. }), "{}", c.w.describe());
        from_2 += 1;
    }
    let start = store_restored_base(&mut c.s3, G1, G3, s);
    let told: &[usize] = if lag { &[2] } else { &[1, 2] };
    let tell = |c: &mut Lone, i: usize| {
        let h = c.helpers[i];
        if i == 1 {
            // A transfer to group 1's quiet key, prepared just before the
            // engine learns of the restore: its credit names group 1.
            let client = c.w.connect_test(1, Listener::Client);
            c.w.send_test(client, &to_bytes(&ClientFrame::Request { id: 90, request: transfer(b, quiet_key()) }));
        }
        c.w.control(h, &ToEngine::Members { dc: DcId(1), group: G1, voters: vec![] });
        assert_eq!(c.step(i, Admin::DropGroup { group: G1, to: G3 }), Ok(()), "done at once without the group");
        c.w.control(h, &ToEngine::Members { dc: DcId(1), group: G3, voters: vec![nid(3)] });
    };
    for i in told {
        tell(&mut c, *i);
    }
    assert_eq!(c.step(2, start), Ok(()));
    serve_restored(&mut c, 2, &[a, quiet_key()]);
    if lag {
        // Group 3 sends to group 2 before group 2 knows it.
        c.run_until(3_000, |_, _| false);
        tell(&mut c, 1);
    }
    c.w.control(c.helpers[1], &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    if restart {
        let retargeted = c.run_until(10_000, |w, _| w.nodes[1].leader_state(G2).is_some_and(|s| !s.names_group(G1)));
        assert!(retargeted, "{}", c.w.describe());
        for i in [1, 2] {
            // A new helper tells the restore first, as `link` does.
            c.restart(i, o.config(config(i as u64 + 1)));
            for (g, v) in [(G2, vec![nid(2)]), (G3, vec![nid(3)]), (G1, vec![])] {
                c.w.control(c.helpers[i], &ToEngine::Members { dc: DcId(1), group: g, voters: v });
            }
            assert_eq!(c.step(i, Admin::DropGroup { group: G1, to: G3 }), Ok(()));
        }
    }
    let settled = c.run_until(20_000, |w, _| drained(w, 1, G2) && drained(w, 2, G3));
    assert!(settled, "queues not drained: {}", c.w.describe());
    (c, a, b, from_1, from_2)
}

/// The owner's handover test (`docs/DESIGN.md`, "Stream handover"). Group
/// 1's machine dies with deliveries queued both ways; it is restored as
/// group 3. Group 2 hands its queue for group 1 to group 3 and resends
/// everything group 1 did not acknowledge, group 3 sends what group 1's
/// snapshot still had queued for group 2, under the restore epoch, and
/// every transfer lands exactly once: both balances add up, and both
/// queues drain (`handed_over`). Nothing names group 1 any more. The same
/// when group 2's engine learns of the restore only after group 3 sent to
/// it (its frames wait until group 2 retargeted), and when both engines
/// restart after the retarget.
#[test]
fn a_restored_groups_streams_are_handed_over_and_every_item_lands_once() {
    let base = Ho { lag: false, restart: false, spill: false };
    let variants = [base, Ho { lag: true, ..base }, Ho { restart: true, ..base }, Ho { spill: true, ..base }];
    for o in variants {
        let lag = format!("{o:?}");
        let (mut c, a, b, from_1, from_2) = handed_over(o);
        let start = plinth_kvtest::INITIAL_BALANCE;
        assert_eq!(balance(&mut c, 1, 60, b), start - from_2 - 1 + from_1, "every credit from group 1 once (lag {lag})");
        assert_eq!(balance(&mut c, 2, 62, quiet_key()), start + 1, "the transfer prepared before the engine knew (lag {lag})");
        assert_eq!(balance(&mut c, 2, 61, a), start - from_1 + from_2, "every credit from group 2 once (lag {lag})");
        for (i, g) in [(1, G2), (2, G3)] {
            let st = c.w.nodes[i].leader_state(g).expect("leads");
            assert!(!st.names_group(G1), "group {} still names group 1 (lag {lag})", g.0);
        }
    }
}

/// Group 1 gave its only vshard to group 2 while a delivery of it still
/// waited for group 4. What the vshard sends since is held at group 2 until
/// group 1 has made that one. Its engine is lost. It is restored as group 3,
/// which owns nothing, and delivers: then group 2's goes out too.
#[test]
fn a_restored_group_without_vshards_delivers_what_it_still_had() {
    const G4: GroupId = GroupId(4);
    let (a, b) = (key(42), key(7));
    let mut c = Lone::new(4, restore_tune);
    let mut entry = c.map[usize::from(b.vshard().0)];
    entry.1 = G4;
    c.map[usize::from(b.vshard().0)] = entry;
    for h in c.helpers.clone() {
        c.w.control(h, &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    }
    for (i, g) in [(0, G1), (1, G2), (3, G4)] {
        members(&mut c, g, &[i as u64 + 1]);
        assert_eq!(c.step(i, create(g, &[i as u64 + 1], &[])), Ok(()));
        c.wait_serving(i, g, 5_000);
    }
    let unit = MoveUnit::VShard(a.vshard());
    for (i, group, k) in [(0, G1, a), (3, G4, b)] {
        assert_eq!(c.step(i, Admin::Activate { group, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
        assert!(matches!(c.ask(i, 1, send(k, 1)), KvReply::Done { .. }));
    }
    c.w.cut = Some(3);
    assert!(matches!(c.ask(0, 2, transfer(a, b)), KvReply::Done { .. }), "{}", c.w.describe());
    let written = c.status(0, G1).applied.0;
    let stored = (0..30).any(|_| c.newest_snapshot(G1).is_some_and(|s| s >= written) || c.run_until(1_000, |_, _| false));
    assert!(stored, "no snapshot: {}", c.w.describe());
    let s = c.newest_snapshot(G1).unwrap_or(0);
    move_live(&mut c, a.vshard(), 2);
    assert_eq!(c.step(0, Admin::Release { group: G1, unit, home: DcId(1), epoch: 2 }), Ok(()));
    assert!(matches!(c.ask(1, 3, transfer(a, b)), KvReply::Done { .. }), "{}", c.w.describe());

    c.w.frozen = Some(0);
    c.w.cut = None;
    c.run_until(5_000, |_, _| false);
    let start = plinth_kvtest::INITIAL_BALANCE;
    assert_eq!(balance(&mut c, 3, 4, b), start, "group 2 waits for group 1");
    let restore = store_restored_base(&mut c.s3, G1, G3, s);
    members(&mut c, G1, &[]);
    for i in [1, 2, 3] {
        assert_eq!(c.step(i, Admin::DropGroup { group: G1, to: G3 }), Ok(()));
    }
    members(&mut c, G3, &[3]);
    assert_eq!(c.step(2, restore), Ok(()));
    c.wait_serving(2, G3, 10_000);
    let arrived = (5..25).any(|id| balance(&mut c, 3, id, b) == start + 2 || c.run_until(1_000, |_, _| false));
    assert!(arrived, "{}", c.w.describe());
}

/// Group 1 gave key `a`'s vshard to group 2 after the snapshot it is restored
/// from. In that one, another key of the vshard is frozen for a move to another
/// DC, which was undone since: no step comes for it any more. The old copy is
/// frozen all the same and takes nothing: what group 2 had on its way to group 1
/// for `a` arrives where `a` is now, once.
#[test]
fn a_restored_group_takes_nothing_for_a_vshard_it_gave_away() {
    let o = Ho { lag: false, restart: false, spill: false };
    let (a, b) = (key(42), key(7));
    let other = (0..).map(key).find(|k| k.vshard() == a.vshard() && *k != a).expect("a key of the vshard");
    let (mut c, _, from_1, from_2) = handover_world(a, b, o);
    let (moving, unit) = (MoveUnit::Key(other), MoveUnit::VShard(a.vshard()));
    assert_eq!(c.step(0, Admin::Freeze { group: G1, unit: moving, epoch: 1 }), Ok(()));
    let frozen = c.status(0, G1).applied.0;
    assert!((0..30).any(|_| c.newest_snapshot(G1).is_some_and(|s| s >= frozen) || c.run_until(1_000, |_, _| false)), "no snapshot");
    let s = c.newest_snapshot(G1).unwrap_or(0);
    assert_eq!(c.step(0, Admin::Unfreeze { group: G1, unit: moving, epoch: 1 }), Ok(()));
    move_live(&mut c, a.vshard(), 2);

    c.w.frozen = Some(0);
    c.w.cut = None;
    let start = store_restored_base(&mut c.s3, G1, G3, s);
    members(&mut c, G1, &[]);
    for i in [1, 2] {
        assert_eq!(c.step(i, Admin::DropGroup { group: G1, to: G3 }), Ok(()));
    }
    members(&mut c, G3, &[3]);
    assert_eq!(c.step(2, start), Ok(()));
    serve_restored(&mut c, 2, &[quiet_key()]);
    c.w.control(c.helpers[1], &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    assert!(c.run_until(20_000, |w, _| drained(w, 1, G2) && drained(w, 2, G3)), "queues not drained: {}", c.w.describe());
    c.run_until(5_000, |_, _| false);
    let start = plinth_kvtest::INITIAL_BALANCE;
    assert_eq!(balance(&mut c, 1, 60, a), start - from_1 + from_2, "every credit from group 2 once: {}", c.w.describe());
    assert_eq!(balance(&mut c, 1, 61, b), start - from_2 + from_1, "every credit from group 1 once");
    let copy = c.w.nodes[2].leader_state(G3).and_then(|s| s.vshards().find(|v| v.0 == a.vshard()));
    assert_eq!(copy.map(|v| v.1), Some(plinth_state::store::UnitStatus::Frozen), "kept, and not served");
    // Nobody ended the other key's move here: the copy goes nevertheless.
    assert_eq!(c.step(2, Admin::Release { group: G3, unit, home: DcId(1), epoch: 2 }), Ok(()));
}

/// Group 1's snapshot is from inside a move of key `a`'s vshard: it is frozen
/// there. The move was given up, and `a` began to go to another DC. The restore
/// freezes the key all the same: what group 2 has on its way to it is not taken,
/// or it would go with the copy here. That move is undone in the end, and each
/// credit lands once.
#[test]
fn a_restored_group_takes_nothing_for_a_key_that_is_leaving() {
    let (a, b) = (key(42), key(7));
    let (mut c, _, from_1, from_2) = handover_world(a, b, Ho { lag: false, restart: false, spill: false });
    let (unit, leaving) = (MoveUnit::VShard(a.vshard()), MoveUnit::Key(a));
    assert_eq!(c.step(0, Admin::Freeze { group: G1, unit, epoch: 2 }), Ok(()));
    let frozen = c.status(0, G1).applied.0;
    assert!((0..30).any(|_| c.newest_snapshot(G1).is_some_and(|s| s >= frozen) || c.run_until(1_000, |_, _| false)), "no snapshot");
    let s = c.newest_snapshot(G1).unwrap_or(0);
    assert_eq!(c.step(0, Admin::Unfreeze { group: G1, unit, epoch: 2 }), Ok(()));

    c.w.frozen = Some(0);
    c.w.cut = None;
    let start = store_restored_base(&mut c.s3, G1, G3, s);
    members(&mut c, G1, &[]);
    for i in [1, 2] {
        assert_eq!(c.step(i, Admin::DropGroup { group: G1, to: G3 }), Ok(()));
    }
    members(&mut c, G3, &[3]);
    assert_eq!(c.step(2, start), Ok(()));
    c.wait_serving(2, G3, 10_000);
    assert_eq!(c.step(2, Admin::FreezeStray { group: G3, unit: leaving, epoch: 1 }), Ok(()));
    let balance_here = |c: &Lone| {
        let state = c.w.nodes[2].leader_state(G3).expect("leads");
        state.sh.units.get(&plinth_state::store::bkey(a)).expect("the key is here").balance
    };
    let before = balance_here(&c);
    serve_restored(&mut c, 2, &[a, quiet_key()]);
    c.w.control(c.helpers[1], &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    c.run_until(5_000, |_, _| false);
    assert_eq!(balance_here(&c), before, "taken for a key that is leaving: {}", c.w.describe());

    assert_eq!(c.step(2, Admin::Unfreeze { group: G3, unit: leaving, epoch: 1 }), Ok(()));
    assert!(c.run_until(20_000, |w, _| drained(w, 1, G2) && drained(w, 2, G3)), "queues not drained: {}", c.w.describe());
    c.run_until(5_000, |_, _| false);
    let start = plinth_kvtest::INITIAL_BALANCE;
    assert_eq!(balance(&mut c, 2, 60, a), start - from_1 + from_2, "every credit from group 2 once: {}", c.w.describe());
    assert_eq!(balance(&mut c, 1, 61, b), start - from_2 + from_1, "every credit from group 1 once");
}

/// A restored group serves a vshard as soon as the map gives it that one. Its
/// timers wait until the map names the old group for none any more: one of them
/// may go to another group still, with a move that is just being committed. They
/// wait in a new process too, until it has a map.
#[test]
fn a_restored_group_fires_no_timer_before_it_knows_which_vshards_it_has() {
    type Timed = plinth_kvtest::KvProbe<true, { plinth_kvtest::DUE }>;
    let (k, other) = (key(42), key(7));
    let (mut c, s) = lone_with_snapshot_of::<Timed>(&[k, other]);
    c.w.disks[1].files.insert(plinth_kvtest::PROBE_PATH.into(), vec![0]);
    let fired = |c: &mut LoneOf<Timed>| {
        c.run_until(1_000, |_, _| false);
        c.w.nodes[1].leader_timers(G3).expect("leads").1
    };
    c.w.frozen = Some(0);
    let start = store_restored_base(&mut c.s3, G1, G3, s);
    assert_eq!(c.step(1, start), Ok(()));
    serve_restored(&mut c, 1, &[k]);
    assert!(matches!(c.ask(1, 4, send(k, 4)), KvReply::Done { .. }), "{}", c.w.describe());
    assert_eq!(fired(&mut c), 0, "the other vshard may still go");
    c.epoch = MapEpoch(3);
    c.map[usize::from(other.vshard().0)] = (other.vshard(), G3, MapEpoch(2));
    c.w.control(c.helpers[1], &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    assert!(fired(&mut c) > 0, "{}", c.w.describe());

    assert!(matches!(c.ask(1, 5, send(k, 5)), KvReply::Done { .. }), "{}", c.w.describe());
    c.w.restart(1, restore_tune(config(2)));
    c.helpers[1] = c.w.connect_test(1, Listener::Control);
    c.wait_serving(1, G3, 10_000);
    assert_eq!(fired(&mut c), 0, "it knows no map");
    c.helpers[1] = c.connect_helper(1);
    assert!(fired(&mut c) > 0, "{}", c.w.describe());
}

/// Group 2 is restored from a state in which entries of a vshard wait until
/// group 1, which had it before, is drained. The map is one epoch on: a move of
/// the vshard was given up. Nothing is changed in it, or its entries could
/// overtake those of group 1. With an open move that brought the vshard back
/// since it is asked for that, and it is an old copy: frozen, whatever waits.
#[test]
fn a_restored_group_tells_an_undone_move_from_one_that_took_the_vshard() {
    let (a, to) = (key(42), key(7));
    let (v, unit) = (a.vshard(), MoveUnit::VShard(a.vshard()));
    let mut c = Lone::new(3, restore_tune);
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    assert_eq!(c.step(1, create(G2, &[2], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    c.wait_serving(1, G2, 5_000);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit, epoch: 1 }), Ok(()));
    // Nobody knows the group of `to`: group 1 is not drained.
    c.map[usize::from(to.vshard().0)] = (to.vshard(), GroupId(9), MapEpoch(1));
    c.w.control(c.helpers[0], &ToEngine::Map { dc: DcId(1), epoch: MapEpoch(2), entries: c.map.clone() });
    assert!(matches!(c.ask(0, 1, send(a, 1)), KvReply::Done { .. }));
    assert!(matches!(c.ask(0, 2, transfer(a, to)), KvReply::Done { .. }));
    move_live(&mut c, v, 3);
    assert!(matches!(c.ask(1, 3, transfer(a, to)), KvReply::Done { .. }));
    let written = c.status(1, G2).applied.0;
    assert!((0..30).any(|_| c.newest_snapshot(G2).is_some_and(|s| s >= written) || c.run_until(1_000, |_, _| false)), "no snapshot");

    c.w.frozen = Some(1);
    let s = c.newest_snapshot(G2).unwrap_or(0);
    let start = store_restored_base(&mut c.s3, G2, G3, s);
    let map = |c: &mut Lone, epoch: u64| {
        c.map[usize::from(v.0)] = (v, G2, MapEpoch(epoch));
        c.w.control(c.helpers[2], &ToEngine::Map { dc: DcId(1), epoch: MapEpoch(epoch), entries: c.map.clone() });
    };
    map(&mut c, 4);
    assert_eq!(c.step(2, start), Ok(()));
    c.wait_serving(2, G3, 10_000);
    c.run_until(3_000, |_, _| false);
    let now = |c: &Lone| {
        let state = c.w.nodes[2].leader_state(G3).expect("leads");
        (state.frozen(unit), state.has_held())
    };
    assert_eq!(now(&c), (false, true));
    map(&mut c, 6);
    assert_eq!(c.step(2, Admin::Freeze { group: G3, unit, epoch: 5 }), Ok(()));
    assert_eq!(now(&c), (true, false));
}

/// After the handover nothing of the old group is taken: a late frame
/// from it (here from a peer standing in for its old engine) opens no
/// stream and applies nothing, and a frame still addressed to it is
/// refused where its restored group runs.
#[test]
fn a_frame_of_the_restored_group_is_refused_after_the_handover() {
    use plinth_core::engine::StreamEntry;
    use plinth_core::{StreamKey, StreamSeq};
    type PeerMsg = plinth_core::peer::PeerMsg<plinth_kvtest::KvItem>;
    let (mut c, a, b, _, _) = handed_over(Ho { lag: false, restart: false, spill: false });
    let before = balance(&mut c, 1, 70, b);
    let p = c.w.connect_test(1, Listener::Peer);
    c.w.send_test(p, &to_bytes(&PeerMsg::Hello { node: nid(1), addr: String::new() }));
    let old = StreamKey { src_dc: DcId(1), src_group: G1, dst_dc: DcId(1), dst_group: G2 };
    let item = plinth_kvtest::KvItem::Credit { from: plinth_core::KeyAt { key: a, dc: DcId(1) }, amount: 1 };
    let entries = (1..=20).map(|seq| StreamEntry { seq: StreamSeq(seq), key: b, item: item.clone(), unblocks: false }).collect();
    c.w.send_test(p, &to_bytes(&PeerMsg::Deliveries { stream: old, acked: StreamSeq(19), epoch: 99, bases: Vec::new(), entries, skipped: Vec::new(), restores: Vec::new() }));
    c.run_until(2_000, |_, _| false);
    assert_eq!(balance(&mut c, 1, 71, b), before, "nothing of the old group applied");
    assert!(!c.w.nodes[1].leader_state(G2).expect("leads").has_inbound(old), "no stream from the old group");
    // Addressed to the old group, on the restored group's engine: it has
    // no such group (the answer, `NotHere`, goes to the sender's node).
    let q = c.w.connect_test(2, Listener::Peer);
    c.w.send_test(q, &to_bytes(&PeerMsg::Hello { node: nid(2), addr: String::new() }));
    let to_old = StreamKey { src_dc: DcId(1), src_group: G2, dst_dc: DcId(1), dst_group: G1 };
    c.w.send_test(q, &to_bytes(&PeerMsg::Deliveries { stream: to_old, acked: StreamSeq(19), epoch: 99, bases: Vec::new(), entries: vec![], skipped: Vec::new(), restores: Vec::new() }));
    c.run_until(500, |_, _| false);
    let g3 = c.w.nodes[2].leader_state(G3).expect("leads");
    assert!(c.w.nodes[2].groups.get(&G1).is_none() && !g3.names_group(G1));
}

/// A delivery that sends one on in its turn names the group from the map, as
/// a client's write does: the refund of a credit nobody takes goes to the
/// sender's key where it is now, not by way of the group that sent the credit.
#[test]
fn what_a_delivery_sends_on_goes_to_the_group_in_the_map() {
    use plinth_core::engine::StreamEntry;
    use plinth_core::{KeyAt, StreamKey, StreamSeq};
    type PeerMsg = plinth_core::peer::PeerMsg<plinth_kvtest::KvItem>;
    let (sender, nobody) = (key(1), key(2));
    let mut c = Lone::new(2, |cfg| cfg);
    for (i, g, k) in [(0, G1, sender), (1, G2, nobody)] {
        assert_eq!(c.step(i, create(g, &[i as u64 + 1], &[])), Ok(()));
        c.wait_serving(i, g, 5_000);
        assert_eq!(c.step(i, Admin::Activate { group: g, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    }
    members(&mut c, G1, &[1]);
    members(&mut c, G2, &[2]);
    c.map = vec![(sender.vshard(), G1, MapEpoch(1)), (nobody.vshard(), G2, MapEpoch(1))];
    c.epoch = MapEpoch(c.epoch.0 + 1);
    for h in c.helpers.clone() {
        c.w.control(h, &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    }
    assert!(matches!(c.ask(0, 1, send(sender, 1)), KvReply::Done { .. }));
    let before = balance(&mut c, 0, 2, sender);
    let p = c.w.connect_test(1, Listener::Peer);
    c.w.send_test(p, &to_bytes(&PeerMsg::Hello { node: nid(9), addr: String::new() }));
    // The sender's key moved home since it sent the credit from another DC:
    // only the map names the group that has it now.
    let there = DcId(2);
    let stream = StreamKey { src_dc: there, src_group: GroupId::in_dc(there, 1).unwrap(), dst_dc: DcId(1), dst_group: G2 };
    let item = plinth_kvtest::KvItem::Credit { from: KeyAt { key: sender, dc: DcId(1) }, amount: 5 };
    let entries = vec![StreamEntry { seq: StreamSeq(1), key: nobody, item, unblocks: false }];
    c.w.send_test(p, &to_bytes(&PeerMsg::Deliveries { stream, acked: StreamSeq(0), epoch: 0, bases: Vec::new(), entries, skipped: Vec::new(), restores: Vec::new() }));
    c.run_until(500, |_, _| false);
    assert!(c.w.nodes[1].leader_state(G2).expect("leads").has_inbound(stream), "the credit was taken");
    assert_eq!(balance(&mut c, 0, 3, sender), before + 5, "{}", c.w.describe());

    // That group is restored as another. The next credit comes with that news,
    // before any tick: what is sent on goes behind the change of the names.
    let refunds = |c: &Lone, g| c.w.nodes[1].leader_state(G2).is_some_and(|s| s.sh.outbox.streams.out.keys().any(|k| k.dst_group == g));
    assert!(refunds(&c, G1));
    c.w.control(c.helpers[1], &ToEngine::Admin(Admin::DropGroup { group: G1, to: G3 }));
    let entries = vec![StreamEntry { seq: StreamSeq(2), key: nobody, item: plinth_kvtest::KvItem::Credit { from: KeyAt { key: sender, dc: DcId(1) }, amount: 5 }, unblocks: false }];
    c.w.send_test(p, &to_bytes(&PeerMsg::Deliveries { stream, acked: StreamSeq(1), epoch: 0, bases: Vec::new(), entries, skipped: Vec::new(), restores: Vec::new() }));
    c.run_until(2_000, |_, _| false);
    assert!(c.w.nodes[1].leader_state(G2).is_some_and(|s| s.has_replaced(G1) && !s.names_group(G1)), "it names the lost group for ever");
    let s = c.w.nodes[1].leader_state(G2).expect("leads");
    let on = s.sh.outbox.streams.out.iter().find(|(k, _)| k.dst_group == G3).map(|(_, s)| s.last);
    assert_eq!(on, Some(StreamSeq(2)), "one stream, with both: {:?} {:?}", s.sh.outbox.streams.out, s.sh.outbox.streams.held);
}

/// The applied-change feed of a lone voter's group, and of a restored one.
mod feed_info;
mod feed_reads;
mod grow;
mod rescue;

/// Closed warm segments of group `g` on node `i`'s disk, by first index.
fn local_segments(c: &Lone, i: usize, g: GroupId) -> Vec<u64> {
    let prefix = format!("warm/{}/", g.0);
    let closed = |b: &Vec<u8>| plinth_state::segment::closed(b).is_some();
    c.w.disks[i].files.iter().filter(|(p, b)| p.starts_with(&prefix) && closed(b)).filter_map(|(p, _)| p[prefix.len()..].strip_suffix(".seg")?.parse().ok()).collect()
}

/// A lone voter's process restarts after a snapshot S1 was written here
/// while the segments below it were still not verified (so S1 was not
/// uploaded either). The new process loads S1 and replays only past it,
/// so it never writes those segments again; uploads waiting for the helper
/// are kept in RAM only. Its stale-segment sweep announces every closed
/// segment the log still covers and tracks it for trims: neither its log
/// is trimmed, nor a snapshot is uploaded, past a segment S3 lacks (a
/// restore from S3 would miss it, and the feed reads it from S3).
#[test]
fn a_restarted_lone_voter_announces_the_closed_segments_its_snapshot_covers() {
    let mut c = Lone::new(1, restore_tune);
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    let k = key(42);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    c.hold_warm = true;
    for n in 1..=3 {
        assert!(matches!(c.ask(0, n, send(k, n)), KvReply::Done { .. }), "{}", c.w.describe());
    }
    let snapshot_here = |w: &TestWorld<Kv>| w.disks[0].files.keys().any(|p| p.starts_with("snap/1/") && p.ends_with(".snap"));
    assert!(c.run_until(10_000, |w, _| snapshot_here(w)), "no local snapshot: {}", c.w.describe());
    let held = local_segments(&c, 0, G1);
    assert!(!held.is_empty() && c.newest_snapshot(G1).is_none(), "segments {held:?}, nothing in S3");

    // A new process; the helper verifies everything from now on.
    c.hold_warm = false;
    c.restart(0, restore_tune(config(1)));
    c.wait_serving(0, G1, 10_000);
    assert!(matches!(c.ask(0, 4, send(k, 4)), KvReply::Done { .. }));
    let first = |c: &Lone| c.status(0, G1).first_index.0;
    assert!(c.run_until(30_000, |w, _| w.nodes[0].groups.get(&G1).is_some_and(|g| g.status().first_index.0 > held[0])), "no trim: {}", c.w.describe());
    let lacking = |c: &Lone, below: u64| local_segments(c, 0, G1).into_iter().filter(|i| *i < below && !c.s3.contains_key(&format!("warm/1/{i:020}"))).collect::<Vec<u64>>();
    let trimmed = first(&c);
    assert_eq!(lacking(&c, trimmed), Vec::<u64>::new(), "the log is trimmed below {trimmed} past segments S3 lacks");
    let stored = c.newest_snapshot(G1).expect("a snapshot in S3");
    assert_eq!(lacking(&c, stored + 1), Vec::<u64>::new(), "snapshot {stored} in S3 past segments S3 lacks");
}

/// `n` groups on one engine, each with 100 writes of its own key.
fn many_written(n: u64, tune: impl Fn(EngineConfig) -> EngineConfig) -> Lone {
    let mut c = Lone::new(1, tune);
    c.epoch = MapEpoch(2);
    for g in 1..=n {
        assert_eq!(c.step(0, create(GroupId(g), &[1], &[])), Ok(()));
        c.wait_serving(0, GroupId(g), 5_000);
        c.map[usize::from(key(g).vshard().0)] = (key(g).vshard(), GroupId(g), c.epoch);
    }
    c.w.control(c.helpers[0], &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    for g in 1..=n {
        assert_eq!(c.step(0, Admin::Activate { group: GroupId(g), unit: MoveUnit::VShard(key(g).vshard()), epoch: 2 }), Ok(()));
        for v in 1..=100 {
            assert!(matches!(c.ask(0, v, send(key(g), v)), KvReply::Done { .. }), "{}", c.w.describe());
        }
    }
    c
}

fn aligned_slices<const N: u64>() -> Lone {
    let mut c = many_written(N, |cfg| EngineConfig {
        tune: Tune { election_ms: 75, slice_ms: 60_000, snapshot_interval_ms: 600_000, ..Tune::default() },
        ..cfg
    });
    c.run_until(500, |_, _| false);
    let at = c.w.now.plus_ms(20_000);
    for g in c.w.nodes[0].groups.values_mut() {
        g.leader_mut().expect("leads").slice_at(at);
    }
    for i in 1..=N {
        assert!(matches!(c.ask(0, 1000 + i, send(key(i), 1000 + i)), KvReply::Done { .. }));
    }
    assert!(c.w.quiesce());
    let now = c.w.now;
    for g in c.w.nodes[0].groups.values_mut() {
        g.take_stats();
        g.leader_mut().expect("leads").slice_at(now);
    }
    c
}

fn slices_waiting() -> Lone {
    let mut c = aligned_slices::<12>();
    assert!(c.run_until(1_000, |w, _| w.nodes[0].waiting_slices.len() >= 3), "no waiting slices");
    for g in c.w.nodes[0].groups.values_mut() {
        g.take_stats();
    }
    c
}

/// Insert a client connection ahead of the outstanding wake, as happens
/// when many completions have already arrived in one loop iteration.
fn before_slice_wake(c: &mut Lone) -> u64 {
    let wake = c.w.nodes[0].wake_seq.expect("waiting for a wake");
    c.w.connect_test(0, Listener::Client);
    let next = c.w.queue.pop_back().unwrap();
    c.w.queue.push_front(next);
    assert!(c.w.step());
    assert_eq!(c.w.nodes[0].wake_seq, Some(wake));
    c.w.nodes[0].groups.values_mut().map(|g| g.take_stats().slices).sum()
}

#[test]
fn waiting_slice_progresses_during_an_input_burst() {
    let mut c = slices_waiting();
    let n = c.w.nodes[0].waiting_slices.len();
    for _ in 0..n {
        assert_eq!(before_slice_wake(&mut c), 1, "an input left committed work waiting for the timer");
    }
    assert!(c.w.nodes[0].waiting_slices.is_empty());
    assert_eq!(before_slice_wake(&mut c), 0);
    assert!(c.w.quiesce());
    for id in 1..=12 {
        assert_eq!(history_len(&c.ask(0, 2000 + id, history(key(id)))), 101);
    }
}

#[test]
fn waiting_slice_keeps_a_whole_node_step_for_the_wake() {
    let mut c = slices_waiting();
    let waiting = c.w.nodes[0].waiting_slices.clone();
    c.w.nodes[0].dirty.insert_all();
    assert_eq!(before_slice_wake(&mut c), 0);
    assert_eq!(c.w.nodes[0].waiting_slices, waiting);
    assert!(c.w.quiesce());
    assert!(c.w.nodes[0].waiting_slices.is_empty());
}

/// One input may do only one ordinary slice. The other groups need a
/// turn each, not a retry of the entire waiting list at every wake.
#[test]
fn groups_with_slices_due_together_take_turns() {
    const N: u64 = 12;
    let mut c = aligned_slices::<N>();
    let mut seen = BTreeSet::new();
    let mut waits = 0;
    let mut turns = 0;
    let complete = c.run_until(1_000, |w, _| {
        let mut applied = 0;
        for (id, g) in w.nodes[0].groups.iter_mut() {
            let stats = g.take_stats();
            waits += stats.slice_waits;
            applied += stats.slices;
            if stats.slices != 0 {
                assert!(seen.insert(*id), "applied twice for {id:?}");
            }
        }
        turns += 1;
        assert!(applied <= 1, "too many slices in one input");
        seen.len() == N as usize
    });
    assert!(complete, "only {seen:?} applied after {turns} inputs");
    assert!(c.w.quiesce(), "wake loop did not stop");
    assert!(waits > 0, "no slices contended");
    assert!(waits <= N * 2, "{waits} retries to apply {N} slices");
}

/// Many groups that replay their logs at once share what the engine takes in
/// per turn, so that the ticks of its other groups are not late, and take
/// turns. So do groups that restore snapshots, a slice at a time.
#[test]
fn groups_that_start_together_share_the_bytes_of_a_turn() {
    use crate::sink::CAUGHT_UP;
    const GROUPS: u64 = 12;
    // The largest entry and the largest snapshot here are smaller than that.
    const PIECE: usize = 1 << 9;
    // Few election timeouts to choose from: several groups lead at once.
    let quick = |cfg: EngineConfig, tune: Tune| EngineConfig { voters: Voters::ONE, tune: Tune { election_ms: 75, ..tune }, ..cfg };
    let from_ram = |cfg| quick(cfg, Tune::default());
    let from_disk = |cfg| quick(cfg, Tune { log_ram_bytes: 1 << 12, ..Tune::default() });
    let restored = |cfg| quick(cfg, Tune { slice_ms: 200, snapshot_interval_ms: 2_000, ..Tune::default() });
    type Tuned<'a> = &'a dyn Fn(EngineConfig) -> EngineConfig;
    let cases: [(&str, usize, Tuned); 3] = [("log in RAM", 1 << 10, &from_ram), ("log on disk", 1 << 10, &from_disk), ("snapshots", 1, &restored)];
    for (what, budget, tune) in cases {
        let mut c = many_written(GROUPS, tune);
        if what == "snapshots" {
            let here = |w: &TestWorld<Kv>, g| w.disks[0].files.keys().any(|p| p.starts_with(&format!("snap/{g}/")) && p.ends_with(".snap"));
            assert!(c.run_until(20_000, |w, _| (1..=GROUPS).all(|g| here(w, g))), "no snapshots");
        }
        c.restart(0, tune(config(1)));
        c.w.nodes[0].catch_up_bytes = budget;
        let start = CAUGHT_UP.get();
        let (mut settles, mut at, mut most) = (0, start, 0);
        // What each leader had applied at the last settles.
        let mut seen: Vec<BTreeMap<u64, u64>> = Vec::new();
        assert!(c.run_until(30_000, |w, _| {
            let node = &w.nodes[0];
            most = most.max(CAUGHT_UP.get() - at);
            if node.stats.settles != settles {
                (settles, at) = (node.stats.settles, CAUGHT_UP.get());
                seen.push(node.groups.values().map(|g| g.status()).filter(|s| s.role == Role::Leader).map(|s| (s.group.0, s.applied.0)).collect());
            }
            (1..=GROUPS).all(|g| serves(w, 0, GroupId(g)))
        }), "{what}: not all serve: {}", c.w.describe());
        let all = CAUGHT_UP.get() - start;
        // In a settle, and before it what the one before had left.
        let limit = 2 * (budget + PIECE);
        assert!(all > 4 * limit, "{what}: only {all} bytes in all");
        assert!(most <= limit, "{what}: {most} of {all} bytes in one turn");
        if what != "snapshots" {
            assert!(took_turns(&seen, 2 + 100), "{what}: {seen:?}");
        }
    }
}

/// Whether the leaders that had not applied entry `end` yet took turns: some
/// were behind at once, and none went on for four settles while another one
/// stood still. `seen`: what each had applied at every settle.
fn took_turns(seen: &[BTreeMap<u64, u64>], end: u64) -> bool {
    let mut together = false;
    let fair = seen.windows(5).all(|w| {
        let behind: Vec<u64> = w[0].iter().filter(|(g, a)| **a < end && w[4][*g] < end).map(|(g, _)| *g).collect();
        together |= behind.len() > 1;
        let went = |g: &&u64| w.windows(2).all(|p| p[1][*g] > p[0][*g]);
        let stood = |g: &&u64| w[0][*g] == w[4][*g];
        behind.iter().filter(went).count() == 0 || behind.iter().filter(stood).count() == 0
    });
    together && fair
}

/// As above, with no descriptor free when the new process lists its
/// segments and opens the first: that says nothing about them, so it asks
/// again before it serves, and each is announced whole.
#[test]
fn a_restarted_leader_short_of_descriptors_still_announces_its_closed_segments() {
    let mut c = Lone::new(1, restore_tune);
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    let k = key(42);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    c.hold_warm = true;
    for n in 1..=3 {
        assert!(matches!(c.ask(0, n, send(k, n)), KvReply::Done { .. }), "{}", c.w.describe());
    }
    let snapshot_here = |w: &TestWorld<Kv>| w.disks[0].files.keys().any(|p| p.starts_with("snap/1/") && p.ends_with(".snap"));
    assert!(c.run_until(10_000, |w, _| snapshot_here(w)), "no local snapshot: {}", c.w.describe());
    let held = local_segments(&c, 0, G1);
    assert!(!held.is_empty() && c.newest_snapshot(G1).is_none(), "segments {held:?}, nothing in S3");

    c.hold_warm = false;
    c.w.disks[0].no_fds = Some(("warm/1".into(), 2));
    c.restart(0, restore_tune(config(1)));
    c.wait_serving(0, G1, 10_000);
    assert!(c.run_until(30_000, |w, _| w.nodes[0].groups.get(&G1).is_some_and(|g| g.status().first_index.0 > held[0])), "no trim: {}", c.w.describe());
    let lacking: Vec<u64> = held.into_iter().filter(|i| !c.s3.contains_key(&format!("warm/1/{i:020}"))).collect();
    assert_eq!(lacking, Vec::<u64>::new(), "the log is trimmed past segments S3 lacks");
    assert_eq!(c.w.disks[0].no_fds, Some(("warm/1".into(), 0)), "the listing and an open failed once");
}

/// As above, with the segment damaged meanwhile so that it looks like one
/// left open: it was closed here, so it is not stale. It stays, and neither
/// a trim nor a snapshot upload passes it before S3 has it.
#[test]
fn a_restarted_leader_keeps_a_damaged_segment_that_s3_may_lack() {
    let mut c = Lone::new(1, restore_tune);
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    let k = key(42);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    c.hold_warm = true;
    for n in 1..=3 {
        assert!(matches!(c.ask(0, n, send(k, n)), KvReply::Done { .. }), "{}", c.w.describe());
    }
    let snapshot_here = |w: &TestWorld<Kv>| w.disks[0].files.keys().any(|p| p.starts_with("snap/1/") && p.ends_with(".snap"));
    assert!(c.run_until(10_000, |w, _| snapshot_here(w)), "no local snapshot: {}", c.w.describe());
    let first = local_segments(&c, 0, G1)[0];
    let path = plinth_state::warm::segment_path(G1, LogIndex(first));
    let good = c.w.disks[0].files[&path].clone();
    let bad = {
        let file = c.w.disks[0].files.get_mut(&path).expect("the segment");
        let end = file.len();
        file[end - 8..].fill(0);
        file.clone()
    };

    c.hold_warm = false;
    c.restart(0, restore_tune(config(1)));
    c.wait_serving(0, G1, 10_000);
    for n in 4..=6 {
        assert!(matches!(c.ask(0, n, send(k, n)), KvReply::Done { .. }), "{}", c.w.describe());
    }
    c.run_until(60_000, |_, _| false);
    assert_eq!(c.w.disks[0].files.get(&path), Some(&bad), "kept for the helper to heal");
    assert!(c.status(0, G1).first_index.0 <= first, "the log is trimmed past it: {}", c.w.describe());
    assert_eq!(c.newest_snapshot(G1), None, "a snapshot in S3 past it");

    // Another member's copy got there.
    c.s3.insert(path.trim_end_matches(".seg").to_string(), good);
    assert!(c.run_until(200_000, |w, _| w.nodes[0].groups.get(&G1).is_some_and(|g| g.status().first_index.0 > first)), "no trim: {}", c.w.describe());
    assert!(c.newest_snapshot(G1).is_some());
}

/// The operator's way out when a lone voter's segment is damaged before S3
/// has it (docs/DESIGN.md, "Damaged files"): without the group's local
/// snapshots the state comes from the log, which writes the segment again,
/// byte for byte.
#[test]
fn a_lone_voter_without_its_local_snapshots_writes_a_damaged_segment_again() {
    let mut c = Lone::new(1, restore_tune);
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    let k = key(42);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    c.hold_warm = true;
    for n in 1..=3 {
        assert!(matches!(c.ask(0, n, send(k, n)), KvReply::Done { .. }), "{}", c.w.describe());
    }
    let local_snapshot = |p: &String| p.starts_with("snap/1/");
    assert!(c.run_until(10_000, |w, _| w.disks[0].files.keys().any(local_snapshot)), "no local snapshot: {}", c.w.describe());
    let path = plinth_state::warm::segment_path(G1, LogIndex(local_segments(&c, 0, G1)[0]));
    let good = c.w.disks[0].files[&path].clone();
    c.w.disks[0].files.get_mut(&path).expect("the segment")[20] ^= 1;
    c.w.disks[0].files.retain(|p, _| !local_snapshot(p));

    c.hold_warm = false;
    c.restart(0, restore_tune(config(1)));
    c.wait_serving(0, G1, 10_000);
    let stored = path.trim_end_matches(".seg").to_string();
    assert!(c.run_until(30_000, |w, _| w.disks[0].files.get(&path) == Some(&good)), "not written again: {}", c.w.describe());
    c.run_until(30_000, |_, _| false);
    assert_eq!(c.s3.get(&stored), Some(&good));
    assert!(c.conflicts.is_empty(), "{:?}", c.conflicts);
    assert_eq!(history_len(&c.ask(0, 9, history(k))), 3);
}

/// The engine keeps the upload of a snapshot whose segments or side part
/// S3 lacks in memory. A new process of an idle group would never send that
/// snapshot, and with the machine gone the group's writes since the one
/// before would be too: it takes one of its own. It then stays idle.
#[test]
fn an_idle_lone_voter_stores_a_snapshot_after_a_restart_while_one_was_held() {
    let mut c = Lone::new(1, restore_tune);
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    let k = key(42);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    c.hold_warm = true;
    for n in 1..=3 {
        assert!(matches!(c.ask(0, n, send(k, n)), KvReply::Done { .. }), "{}", c.w.describe());
    }
    let written = c.status(0, G1).applied.0;
    let snapshot_here = |w: &TestWorld<Kv>| w.disks[0].files.keys().any(|p| p.starts_with("snap/1/") && p.ends_with(".snap"));
    assert!(c.run_until(10_000, |w, _| snapshot_here(w)), "no local snapshot: {}", c.w.describe());
    assert!(c.newest_snapshot(G1).is_none(), "nothing in S3 yet");

    // Nobody writes from now on; the helper stores everything.
    c.hold_warm = false;
    c.restart(0, restore_tune(config(1)));
    c.wait_serving(0, G1, 10_000);
    c.run_until(30_000, |_, _| false);
    let (settled, stored) = (c.status(0, G1), c.newest_snapshot(G1));
    assert!(stored.is_some_and(|s| s >= written), "written up to {written}, S3 has {stored:?}");
    assert!(settled.first_index.0 > written, "and the log is trimmed: {settled:?}");
    // Stored and trimmed: the next process has nothing to make up for.
    let mut before = settled.applied.0;
    for _ in 0..2 {
        c.restart(0, restore_tune(config(1)));
        c.wait_serving(0, G1, 10_000);
        c.run_until(300_000, |_, _| false);
        let now = c.status(0, G1).applied.0;
        assert!(now <= before + 2, "an idle group writes: {before} -> {now}");
        assert_eq!(c.newest_snapshot(G1), stored, "one more snapshot of an unchanged group");
        before = now;
    }
    assert!(c.conflicts.is_empty(), "{:?}", c.conflicts);
}

/// f9230bb's two-frame case, through the node's loop: frames of two groups
/// of DC 2 restored as others (G as G2, H as H2), each naming its pair,
/// reach node 1 in one loop turn (one read, handled before the wake), with
/// room for one pair (`learned_cap` 1). The leader takes new pairs only
/// when it steps, after every input of the turn: both streams must still
/// be retargeted. Before f9230bb the second frame dropped G -> G2 before
/// any leader saw it, and G's stream was never renamed (G2's frames were
/// held for it for ever: none named a pair the table did not hold).
#[test]
fn two_restored_sources_in_one_turn_are_both_retargeted_with_room_for_one_pair() {
    use plinth_core::engine::StreamEntry;
    use plinth_core::peer::Restore;
    use plinth_core::{StreamKey, StreamSeq};
    type PeerMsg = plinth_core::peer::PeerMsg<plinth_kvtest::KvItem>;
    let k = key(42);
    let mut c = Lone::new(1, |cfg| EngineConfig { tune: Tune { learned_cap: 1, ..cfg.tune.clone() }, ..cfg });
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    let far = |n: u64| GroupId::in_dc(DcId(2), n).unwrap();
    let (g, g2, h, h2) = (far(1), far(2), far(3), far(4));
    let p = c.w.connect_test(0, Listener::Peer);
    c.w.send_test(p, &to_bytes(&PeerMsg::Hello { node: NodeId::in_dc(DcId(2), 9).unwrap(), addr: String::new() }));
    let frame = |src: GroupId, seq: u64, restores: Vec<Restore>| {
        let stream = StreamKey { src_dc: DcId(2), src_group: src, dst_dc: DcId(1), dst_group: G1 };
        let entry = StreamEntry { seq: StreamSeq(seq), key: k, item: plinth_kvtest::KvItem::Refund { amount: 1 }, unblocks: false };
        to_bytes(&PeerMsg::Deliveries { stream, acked: StreamSeq(0), epoch: 0, bases: Vec::new(), entries: vec![entry], skipped: Vec::new(), restores })
    };
    for src in [g, h] {
        c.w.send_test(p, &frame(src, 1, Vec::new()));
    }
    c.w.run_until(300, |_| false);
    let names = |c: &Lone, x: GroupId| c.w.nodes[0].leader_state(G1).is_some_and(|st| st.names_group(x));
    assert!(names(&c, g) && names(&c, h), "streams from G and H");
    let (fg, fh) = (frame(g2, 2, vec![Restore { from: g, to: g2 }]), frame(h2, 2, vec![Restore { from: h, to: h2 }]));
    c.w.send_test_frames(p, &[&fg, &fh]);
    c.w.run_until(2_000, |_| false);
    let renamed = |c: &Lone| [(g, g2), (h, h2)].map(|(from, to)| !names(c, from) && names(c, to));
    assert_eq!(renamed(&c), [true, true], "both streams renamed");
    // The sources send again: each entry lands once, on its renamed stream.
    let before = c.status(0, G1).applied;
    c.w.send_test_frames(p, &[&fg, &fh]);
    c.w.run_until(500, |_| false);
    assert!(c.status(0, G1).applied > before, "the entries applied");
    let applied = c.status(0, G1).applied;
    c.w.send_test_frames(p, &[&fg, &fh]);
    c.w.run_until(500, |_| false);
    assert_eq!(c.status(0, G1).applied, applied, "again: duplicates, nothing proposed");
}

/// Another DC's front doors that arrive while a leader does not serve
/// (loading, or replaying its log) start nothing there (`Leader::dc_found`):
/// its state is not whole yet. The doors are kept, and once it serves the
/// entry that waited for them is located at its next tick, with no
/// discovery answer needed again: the credit lands.
#[test]
fn a_discovery_answer_starts_nothing_in_a_leader_that_does_not_serve() {
    let (a, b) = (key(42), key(43));
    let (mut c, ga, _) = two_dcs(&[a, b], Vec::new());
    let entries = std::mem::take(&mut c.discovery);
    assert!(matches!(c.ask(0, 1, send(a, 1)), KvReply::Done { .. }));
    assert!(matches!(c.ask(1, 2, send(b, 1)), KvReply::Done { .. }));
    let balance = |c: &mut Lone, id| match c.ask(1, id, history(b)) {
        KvReply::Value { balance, .. } => balance,
        other => panic!("{other:?}"),
    };
    let before = balance(&mut c, 3);
    let transfer = KvRequest::Transfer { from: a, to: KeyAt { key: b, dc: DcId(2) }, amount: 1 };
    assert!(matches!(c.ask(0, 4, transfer), KvReply::Done { .. }));
    c.run_until(500, |_, _| false);
    assert!(!c.w.nodes[0].peers.has_addr(far(2)), "DC 2 not known yet");
    let replaying = |c: &mut Lone, on: bool| c.w.nodes[0].groups.get_mut(&ga).and_then(|g| g.leader_mut()).expect("node 1 leads").debug_replaying(on);
    replaying(&mut c, true);
    c.w.control(c.helpers[0], &ToEngine::Dc { dc: DcId(2), doors: entries[&DcId(2)].clone() });
    while !c.w.queue.is_empty() {
        c.w.step();
    }
    assert!(c.status(0, ga).loading, "still replaying when the doors arrived");
    assert!(!c.w.nodes[0].peers.has_addr(far(2)), "nothing went to DC 2's door");
    assert_eq!(c.w.nodes[0].routing.learned.door(DcId(2)), Some(far(2)), "the doors are kept");
    replaying(&mut c, false);
    c.run_until(5_000, |_, _| false);
    assert_eq!(balance(&mut c, 5), before + 1, "{}", c.w.describe());
}

/// A `Located` naming several vshards at cap 1 leaves only the last in
/// the owners table, each evicting the one before. The asker requeues
/// every vshard it names at once, so one answer is one round: here DC 2's
/// door stops answering right after its first `Located` (node 2 frozen),
/// and no entry is still held. Before, only the vshard kept was
/// requeued, and the others waited for more rounds; while other leaders'
/// answers evicted the table between them, the same last vshard could win
/// every round.
#[test]
fn one_located_requeues_every_vshard_it_names_at_cap_1() {
    let a = key(42);
    let bs: Vec<Key> = (43..60).map(key).fold(Vec::new(), |mut v, k| {
        if v.len() < 3 && k.vshard() != a.vshard() && v.iter().all(|b: &Key| b.vshard() != k.vshard()) {
            v.push(k);
        }
        v
    });
    let keys: Vec<Key> = std::iter::once(a).chain(bs.iter().copied()).collect();
    let (mut c, ga, _) = two_dcs_capped(&keys, Vec::new(), 1);
    let entries = std::mem::take(&mut c.discovery);
    assert!(matches!(c.ask(0, 1, send(a, 10)), KvReply::Done { .. }));
    for (i, b) in bs.iter().enumerate() {
        assert!(matches!(c.ask(1, 2 + i as u64, send(*b, 1)), KvReply::Done { .. }));
    }
    let balance = |c: &mut Lone, id, b| match c.ask(1, id, history(b)) {
        KvReply::Value { balance, .. } => balance,
        other => panic!("{other:?}"),
    };
    let before: Vec<u64> = bs.iter().enumerate().map(|(i, b)| balance(&mut c, 5 + i as u64, *b)).collect();
    for (i, b) in bs.iter().enumerate() {
        let transfer = KvRequest::Transfer { from: a, to: KeyAt { key: *b, dc: DcId(2) }, amount: 1 };
        assert!(matches!(c.ask(0, 10 + i as u64, transfer), KvReply::Done { .. }));
    }
    c.run_until(500, |_, _| false);
    let held = |c: &mut Lone| c.w.nodes[0].groups.get_mut(&ga).and_then(|g| g.leader_mut()).map_or(0, |l| l.held_keys().len());
    assert_eq!(held(&mut c), 3, "every credit waits for DC 2's groups");
    c.w.control(c.helpers[0], &ToEngine::Dc { dc: DcId(2), doors: entries[&DcId(2)].clone() });
    let learned = |w: &TestWorld<Kv>| bs.iter().any(|b| w.nodes[0].routing.learned.owner(DcId(2), b.vshard()).is_some());
    assert!(c.run_until(1_000, |w, _| learned(w)), "DC 2's door answered");
    c.w.frozen = Some(1);
    c.run_until(1_000, |_, _| false);
    assert_eq!(held(&mut c), 0, "one answer requeued every vshard it named");
    c.w.frozen = None;
    let held_inputs = std::mem::take(&mut c.w.held);
    c.w.queue.extend(held_inputs);
    c.run_until(5_000, |_, _| false);
    let after: Vec<u64> = bs.iter().enumerate().map(|(i, b)| balance(&mut c, 20 + i as u64, *b)).collect();
    assert_eq!(after, before.iter().map(|b| b + 1).collect::<Vec<_>>(), "every credit landed: {}", c.w.describe());
}

/// A destination that lost an origin's address before its `Ack` (other
/// origins' `Forward`s evicted the link while the entry committed)
/// answers the origin's resend: it comes through a front door naming the
/// address again, and the duplicate is acknowledged at once. At cap 1
/// (four links to other DCs) the resend arrives in one read with four
/// other origins' `Forward`s: the address heard in that read is kept until
/// its reply went out (before, the fourth evicted it, and every resend met
/// the same churn).
#[test]
fn an_ack_whose_origin_was_evicted_goes_out_on_the_resend_at_cap_1() {
    use plinth_core::engine::StreamEntry;
    use plinth_core::{StreamKey, StreamSeq};
    type PeerMsg = plinth_core::peer::PeerMsg<plinth_kvtest::KvItem>;
    let k = key(42);
    let (mut c, groups) = many_dcs(2, &[k], 1);
    let (me, origin, origin_addr) = (c.w.nodes[0].cfg.node, c.w.nodes[1].cfg.node, c.w.addrs[1].clone());
    let door = NodeId::in_dc(DcId(2), 9).unwrap();
    let p = c.w.connect_test(0, Listener::Peer);
    c.w.send_test(p, &to_bytes(&PeerMsg::Hello { node: door, addr: String::new() }));
    let stream = StreamKey { src_dc: DcId(2), src_group: groups[1], dst_dc: DcId(1), dst_group: groups[0] };
    let entry = StreamEntry { seq: StreamSeq(1), key: k, item: plinth_kvtest::KvItem::Refund { amount: 1 }, unblocks: false };
    let deliveries = PeerMsg::Deliveries { stream, acked: StreamSeq(0), epoch: 0, bases: Vec::new(), entries: vec![entry], skipped: Vec::new(), restores: Vec::new() };
    let ours = to_bytes(&PeerMsg::Forward { origin, addr: origin_addr, hops: 0, frame: Box::new(deliveries) });
    // Others of DCs 3 to 10, for a group not here: each hears `NotHere`
    // at an address that refuses connects.
    let other = |n: u16| {
        let (dc, group) = (DcId(n), GroupId::in_dc(DcId(1), 99).unwrap());
        let s = StreamKey { src_dc: dc, src_group: GroupId::in_dc(dc, 1).unwrap(), dst_dc: DcId(1), dst_group: group };
        let frame = PeerMsg::Deliveries { stream: s, acked: StreamSeq(0), epoch: 0, bases: Vec::new(), entries: Vec::new(), skipped: Vec::new(), restores: Vec::new() };
        to_bytes(&PeerMsg::Forward { origin: NodeId::in_dc(dc, 1).unwrap(), addr: format!("gone:{n}"), hops: 0, frame: Box::new(frame) })
    };
    let others = |from: u16| (from..from + 4).map(other).collect::<Vec<_>>();
    let heard = |c: &Lone| c.w.nodes[1].peer_rx.get(&me).copied().unwrap_or(0);
    let applied = c.status(0, groups[0]).applied;
    // The entry, then two reads of four others while it commits.
    let (first, second) = (others(3), others(7));
    let mut read: Vec<&[u8]> = vec![&ours];
    read.extend(first.iter().map(Vec::as_slice));
    c.w.send_test_frames(p, &read);
    c.w.send_test_frames(p, &second.iter().map(Vec::as_slice).collect::<Vec<_>>());
    c.run_until(500, |_, _| false);
    assert!(c.status(0, groups[0]).applied > applied, "the entry applied");
    assert!(!c.w.nodes[0].peers.has_addr(origin), "the origin's link went");
    assert_eq!(heard(&c), 0, "its Ack had no address");
    // The resend, in one read with four others.
    c.w.send_test_frames(p, &read);
    c.run_until(500, |_, _| false);
    assert!(heard(&c) > 0, "the resend was acknowledged: {}", c.w.describe());
}

/// A helper takes so many reindex jobs at once and refuses the others. The
/// groups asked in the order of their ids, so those with the lowest took every
/// place that came free, and the others' runs were never folded.
#[test]
fn another_group_asks_for_its_reindex_job_first_each_time() {
    use plinth_core::cmd::{RunFile, RunRef};
    use plinth_core::control::FromEngine;
    const GROUPS: u64 = 4;
    let mut c = many_written(GROUPS, |cfg| EngineConfig { voters: Voters::ONE, ..cfg });
    let helper = c.helpers[0];
    let mut first = BTreeMap::new();
    for _ in 0..12 {
        for g in 1..=GROUPS {
            let runs = (0..40).map(|n| RunRef { file: RunFile::Warm { group: GroupId(g), seg: LogIndex(0) }, offset: n * 10, len: 10 });
            let leader = c.w.nodes[0].groups.get_mut(&GroupId(g)).and_then(|g| g.leader_mut()).expect("a leader");
            leader.state_mut().eng.cold = vec![(key(g), runs.collect())];
        }
        c.w.take_frames(helper);
        c.w.run_until(1_100, |_| false);
        let asked: Vec<GroupId> = c.w.take_frames(helper).into_iter().filter_map(|f| match plinth_wire::from_bytes(&f) {
            Ok(FromEngine::IndexRuns { group, .. }) => Some(group),
            _ => None,
        }).collect();
        assert_eq!(asked.len(), GROUPS as usize, "{asked:?}");
        *first.entry(asked[0]).or_insert(0) += 1;
        for group in asked {
            c.w.nodes[0].groups.get_mut(&group).and_then(|g| g.leader_mut()).expect("a leader").state_mut().eng.cold.clear();
            c.w.control(helper, &ToEngine::IndexRunsFailed { group, keys: Vec::new(), over: true });
        }
        c.w.run_until(100_000, |_| false);
    }
    assert_eq!(first.len(), GROUPS as usize, "first to ask, how often: {first:?}");
}

/// After an outage of hours all groups have a full reindex job at once. Sent
/// together they were more than the helper's link takes: it was closed, no job
/// arrived, and the same groups sent together again ten minutes later. A job
/// handed out while no helper was there was lost for as long.
#[test]
fn the_reindex_jobs_of_many_groups_never_overflow_the_helpers_link() {
    use plinth_core::cmd::{RunFile, RunRef};
    use plinth_core::control::FromEngine;
    const GROUPS: u64 = 10;
    let alone = |cfg| EngineConfig { voters: Voters::ONE, ..cfg };
    for helper_is_back in [true, false] {
        let mut c = many_written(GROUPS, alone);
        c.w.restart(0, alone(config(1)));
        let mut helper = helper_is_back.then(|| c.connect_helper(0));
        assert!(c.w.run_until(5_000, |w| (1..=GROUPS).all(|g| w.nodes[0].groups.get_mut(&GroupId(g)).is_some_and(|g| g.leader_mut().is_some()))));
        for g in 1..=GROUPS {
            let runs = (0..300).map(|n| RunRef { file: RunFile::Warm { group: GroupId(g), seg: LogIndex(0) }, offset: n * 10, len: 10 });
            let due = (0..1_024).map(|k| (key(k), runs.clone().collect())).collect();
            let leader = c.w.nodes[0].groups.get_mut(&GroupId(g)).and_then(|g| g.leader_mut()).expect("a leader");
            leader.state_mut().eng.cold = due;
        }
        if helper.is_none() {
            c.w.run_until(3_000, |_| false);
        }
        let helper = *helper.get_or_insert_with(|| c.connect_helper(0));
        let (mut asked, mut bytes) = (Vec::new(), 0);
        for tenth in 0..100 {
            c.w.run_until(100, |_| false);
            let jobs = c.w.take_frames(helper).into_iter().filter_map(|f| match plinth_wire::from_bytes::<FromEngine>(&f) {
                Ok(FromEngine::IndexRuns { group, .. }) => Some((group, f.len())),
                _ => None,
            });
            let (groups, sizes): (Vec<GroupId>, Vec<usize>) = jobs.unzip();
            let sent: usize = sizes.iter().sum();
            assert!(sent <= plinth_core::limits::SEND_QUEUE_MAX / 2, "{sent} bytes of jobs in tenth {tenth}");
            asked.extend(groups);
            bytes += sent;
        }
        assert!(bytes > plinth_core::limits::SEND_QUEUE_MAX, "{bytes} bytes in all, helper there: {helper_is_back}");
        asked.sort();
        assert!(asked.into_iter().eq((1..=GROUPS).map(GroupId)), "a job of each");
    }
}

/// A self-fenced 1-voter engine whose in-flight unit load finishes while
/// fenced must not apply the committed write or acknowledge the client via
/// `unit_in` (if the group was restored elsewhere and dropped before `Map`,
/// the client must never see `Done`; if the fence ends without drop, apply
/// resumes cleanly).
#[test]
fn a_fenced_lone_voter_does_not_apply_committed_writes_when_unit_loads_finish() {
    fn run<E: LoneEngine>(drop_group: bool) {
        let k = key(42);
        let (mut c, _) = lone_with_snapshot_of::<E>(&[k]);
        c.w.control(c.helpers[0], &ToEngine::KeepAlive { silence_ms: 2_000 });
        c.run_until(500, |_, _| false);
        let client = c.w.connect_test(0, Listener::Client);
        let syncs = c.w.log_syncs.len();
        c.w.send_test(client, &to_bytes(&ClientFrame::Request { id: 1, request: send(k, 9) }));
        assert!((0..5_000).any(|_| { c.w.step(); c.w.log_syncs.len() > syncs }), "write never persisted: {}", c.w.describe());
        assert!(client_replies(&mut c.w, client).is_empty(), "answered before apply");
        c.w.nodes[0].debug_evict();
        assert!(c.w.nodes[0].leader_state(G1).is_some_and(|st| st.sh.units.out_of_ram(plinth_state::store::bkey(k))), "unit not evicted");
        let waits = |w: &TestWorld<E>| w.nodes[0].groups.get(&G1).and_then(|g| g.leader_side()).is_some_and(|l| l.apply_waits_for_units());
        assert!((0..5_000).any(|_| { c.w.step(); waits(&c.w) }), "apply never waited for unit: {}", c.w.describe());
        let applied = c.status(0, G1).applied;
        c.w.now = c.w.now.plus_ms(2_500);
        c.w.run_until(1_000, |_| false);
        assert!(c.w.nodes[0].fenced, "engine must fence past silence bound");
        assert_eq!(c.status(0, G1).applied, applied, "fenced engine applied committed write via unit_in");
        assert!(client_replies(&mut c.w, client).is_empty(), "fenced engine acknowledged write via unit_in");
        if drop_group {
            let h = c.w.connect_test(0, Listener::Control);
            c.helpers[0] = h;
            c.done.clear();
            c.w.control(h, &ToEngine::Admin(Admin::DropGroup { group: G1, to: G3 }));
            c.w.control(h, &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
            let dropped = c.run_until(5_000, |_, done| done.iter().any(|(_, a, r)| matches!(a, Admin::DropGroup { .. }) && r.is_ok()));
            assert!(dropped, "{}", c.w.describe());
            let replies = client_replies(&mut c.w, client);
            assert!(!replies.iter().any(|(_, r)| matches!(r, KvReply::Done { .. })), "dropped write was acknowledged: {replies:?}");
        } else {
            c.helpers[0] = c.connect_helper(0);
            let mut got = None;
            assert!(c.run_until(5_000, |w, _| {
                got = client_replies(w, client).into_iter().find(|(i, _)| *i == 1).map(|(_, r)| r).or(got.take());
                got.is_some()
            }), "write never applied after fence ended: {}", c.w.describe());
            assert!(matches!(got, Some(KvReply::Done { .. })), "expected Done after fence ended: {got:?}");
        }
    }
    run::<plinth_kvtest::KvCache>(true);
    run::<plinth_kvtest::KvIndexed>(false);
}

/// A self-fenced 1-voter engine must refuse in-flight cold reads
/// (`ReadFor::Query`) and in-flight disk `ReadLog` reads with `NotReady`
/// instead of returning stale values when their IO completes after fencing.
#[test]
fn a_fenced_lone_voter_refuses_in_flight_cold_reads_and_log_reads() {
    type ProbeCont = plinth_kvtest::KvProbe<true, { plinth_kvtest::CONT }>;
    let k = key(42);
    let mut c = LoneOf::<ProbeCont>::new(2, restore_tune);
    for d in &mut c.w.disks {
        d.files.insert(plinth_kvtest::PROBE_PATH.to_string(), vec![1]);
    }
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    assert!(matches!(c.ask(0, 1, send(k, 1)), KvReply::Done { .. }));
    c.w.control(c.helpers[0], &ToEngine::KeepAlive { silence_ms: 2_000 });
    c.run_until(500, |_, _| false);
    let client = c.w.connect_test(0, Listener::Client);
    c.w.send_test(client, &to_bytes(&ClientFrame::Request { id: 2, request: history(k) }));
    let query_io = |w: &TestWorld<ProbeCont>| {
        w.queue.iter().any(|(to, inp)| {
            *to == 0 && matches!(inp, Input::Opened { token, .. } | Input::Read { token, .. } if token.tag == plinth_core::io::tag::QUERY)
        })
    };
    assert!((0..5_000).any(|_| { c.w.step(); query_io(&c.w) }), "cold read never issued IO: {}", c.w.describe());
    assert!(client_replies(&mut c.w, client).is_empty(), "cold read answered before IO");
    c.w.now = c.w.now.plus_ms(2_500);
    let mut got = None;
    c.w.run_until(1_000, |w| {
        got = client_replies(w, client).into_iter().find(|(i, _)| *i == 2).map(|(_, r)| r).or(got.take());
        got.is_some()
    });
    assert!(c.w.nodes[0].fenced, "engine must fence");
    assert_eq!(got, Some(KvReply::Err(CoreError::NotReady)), "fenced engine answered in-flight cold read: {got:?}");

    let mut c = Lone::new(2, |cfg| EngineConfig {
        voters: Voters::ONE,
        tune: Tune { log_ram_bytes: 1, snapshot_interval_ms: HOUR, ..cfg.tune },
        ..cfg
    });
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    for n in 1..=5 {
        assert!(matches!(c.ask(0, n, send(k, n)), KvReply::Done { .. }));
    }
    c.run_until(500, |_, _| false);
    c.w.control(c.helpers[0], &ToEngine::KeepAlive { silence_ms: 2_000 });
    c.run_until(500, |_, _| false);
    let client = c.w.connect_test(0, Listener::Client);
    let read_log = Request::Core(plinth_core::request::CoreRequest::ReadLog { group: G1, after: Default::default(), max_bytes: 1 << 20 });
    c.w.send_test(client, &to_bytes(&ClientFrame::Request { id: 10, request: read_log }));
    let log_io = |w: &TestWorld<Kv>| {
        w.queue.iter().any(|(to, inp)| {
            *to == 0 && matches!(inp, Input::Opened { token, .. } | Input::Read { token, .. } if token.tag == plinth_core::io::tag::LOG)
        })
    };
    assert!((0..5_000).any(|_| { c.w.step(); log_io(&c.w) }), "ReadLog never issued disk IO: {}", c.w.describe());
    assert!(client_replies(&mut c.w, client).is_empty(), "ReadLog answered before IO");
    c.w.now = c.w.now.plus_ms(2_500);
    let mut got = None;
    c.w.run_until(1_000, |w| {
        got = client_replies(w, client).into_iter().find(|(i, _)| *i == 10).map(|(_, r)| r).or(got.take());
        got.is_some()
    });
    assert!(c.w.nodes[0].fenced, "engine must fence");
    assert_eq!(got, Some(KvReply::Err(CoreError::NotReady)), "fenced engine answered in-flight ReadLog: {got:?}");
}

/// During a sustained cross-DC outage, spilled outbox segments across led
/// groups must not grow `FromEngine::Status` past `CLIENT_FRAME_MAX`, and
/// omitted `keep_warm` entries must remain protected by a lowered `warm_floor`.
#[test]
fn a_long_outages_keep_warm_never_overflows_the_status_frame() {
    use plinth_core::control::FromEngine;
    use plinth_core::limits::CLIENT_FRAME_MAX;
    use plinth_core::{StreamKey, StreamSeq};
    use plinth_state::streams::{OutboxTally, SpillRef};
    use plinth_state::warm::WarmRef;
    const GROUPS: u64 = 10;
    const PER_GROUP: u64 = 120_000;
    let alone = |cfg| EngineConfig { voters: Voters::ONE, ..cfg };
    let mut c = many_written(GROUPS, alone);
    for g in 1..=GROUPS {
        let group = GroupId(g);
        let leader = c.w.nodes[0].groups.get_mut(&group).and_then(|g| g.leader_mut()).expect("a leader");
        let out = &mut leader.state_mut().sh.outbox;
        let sk = StreamKey { src_dc: DcId(1), src_group: group, dst_dc: DcId(2), dst_group: GroupId(99) };
        let stream = out.streams.out.entry(sk).or_default();
        for seg in 10..10 + PER_GROUP {
            stream.spilled.push_back(SpillRef { first: StreamSeq(seg), last: StreamSeq(seg), at: WarmRef { group, seg: LogIndex(seg), offset: 0, len: 1 } });
        }
        out.tally = OutboxTally::default();
        out.tally.count(&out.streams);
    }
    let _ = c.w.take_frames(c.helpers[0]);
    c.w.run_until(1_500, |_| false);
    let mut found = None;
    for f in c.w.take_frames(c.helpers[0]) {
        if let Ok(FromEngine::Status(statuses)) = plinth_wire::from_bytes::<FromEngine>(&f) {
            found = Some((f.len(), statuses));
        }
    }
    let (len, statuses) = found.expect("no Status frame emitted");
    assert!(len <= CLIENT_FRAME_MAX, "Status frame {len} bytes exceeds CLIENT_FRAME_MAX ({CLIENT_FRAME_MAX})");
    assert_eq!(statuses.len(), GROUPS as usize);
    for st in &statuses {
        let kept: BTreeSet<LogIndex> = st.keep_warm.iter().copied().collect();
        if kept.len() < PER_GROUP as usize {
            let first_omitted = (10..10 + PER_GROUP).map(LogIndex).find(|s| !kept.contains(s)).expect("omitted");
            assert!(st.warm_floor.is_some_and(|w| w <= first_omitted), "group {:?}: warm_floor {:?} does not protect omitted segment {:?}", st.group, st.warm_floor, first_omitted);
        }
    }
}

/// After `Admin::DropGroup` retires a 1-voter group and a back-to-back
/// `ToEngine::Map` ends the fence before the next tick closes the group,
/// neither an in-flight disk `ReadLog` nor a new `ReadLog` may return
/// `Ok(CoreAnswer::Log)` from the dropped group.
#[test]
fn a_dropped_lone_voter_refuses_new_and_in_flight_log_reads_after_map_ends_fence() {
    let k = key(42);
    let mut c = Lone::new(2, |cfg| EngineConfig {
        voters: Voters::ONE,
        tune: Tune { log_ram_bytes: 1, snapshot_interval_ms: HOUR, ..cfg.tune },
        ..cfg
    });
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    for n in 1..=5 {
        assert!(matches!(c.ask(0, n, send(k, n)), KvReply::Done { .. }));
    }
    c.run_until(500, |_, _| false);
    c.w.control(c.helpers[0], &ToEngine::KeepAlive { silence_ms: 2_000 });
    c.run_until(500, |_, _| false);

    let client = c.w.connect_test(0, Listener::Client);
    let read_log = Request::Core(plinth_core::request::CoreRequest::ReadLog { group: G1, after: Default::default(), max_bytes: 1 << 20 });
    c.w.send_test(client, &to_bytes(&ClientFrame::Request { id: 10, request: read_log.clone() }));
    let is_log_io = |item: &(usize, Input)| {
        item.0 == 0 && matches!(&item.1, Input::Opened { token, .. } | Input::Read { token, .. } if token.tag == plinth_core::io::tag::LOG)
    };
    assert!((0..5_000).any(|_| { c.w.step(); c.w.queue.iter().any(is_log_io) }), "ReadLog never issued disk IO: {}", c.w.describe());
    assert!(client_replies(&mut c.w, client).is_empty(), "ReadLog answered before IO");

    // Hold the in-flight log IO across fencing and the helper's reconnect
    // burst (`DropGroup` + `KeepAlive` + `Map`), which un-fences before the
    // next tick closes `G1`.
    let mut held_log = Vec::new();
    let old = std::mem::take(&mut c.w.queue);
    for item in old {
        if is_log_io(&item) {
            held_log.push(item);
        } else {
            c.w.queue.push_back(item);
        }
    }
    // Let normal ticks advance past `silence_ms` without jumping the clock
    // (a clock jump trips `stalled` and keeps `keep_alive` from updating
    // `kept_alive` when `Map` ends the fence).
    assert!(c.w.run_until(3_000, |w| w.nodes[0].fenced), "engine must fence");
    let h = c.w.connect_test(0, Listener::Control);
    c.helpers[0] = h;
    c.w.control(h, &ToEngine::Admin(Admin::DropGroup { group: G1, to: G3 }));
    c.w.control(h, &ToEngine::KeepAlive { silence_ms: 2_000 });
    c.w.control(h, &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    while !c.w.queue.is_empty() {
        c.w.step();
    }
    assert!(!c.w.nodes[0].fenced, "Map must have ended the fence");
    assert!(c.w.nodes[0].groups.get(&G1).is_some_and(|g| g.leaving()), "G1 must still be awaiting close");

    // Send a new ReadLog and release the in-flight log IO while G1 is
    // leaving and the node is un-fenced.
    c.w.send_test(client, &to_bytes(&ClientFrame::Request { id: 11, request: read_log }));
    for item in held_log {
        c.w.queue.push_back(item);
    }
    while !c.w.queue.is_empty() {
        c.w.step();
    }
    assert!(!c.w.nodes[0].fenced, "engine must stay un-fenced across ReadLog handling");
    let replies: BTreeMap<u64, KvReply> = client_replies(&mut c.w, client).into_iter().collect();
    assert!(matches!(replies.get(&10), Some(KvReply::Err(CoreError::Moved { .. }))), "in-flight ReadLog served dropped group: {:?}", replies.get(&10));
    assert!(matches!(replies.get(&11), Some(KvReply::Err(CoreError::Moved { .. }))), "new ReadLog served dropped group: {:?}", replies.get(&11));
}

/// A late `PeerMsg::Drained` reply from an earlier move of the same key
/// between the same two groups must neither prematurely activate a later
/// move's `Inactive` import (`let_go: true`, causing split-brain on abort)
/// nor prematurely release `HeldKey::Src` (`drained: true`).
#[test]
fn a_late_drained_reply_from_an_earlier_move_neither_activates_nor_releases_held() {
    use plinth_core::limits::PEER_FRAME_MAX;
    use plinth_core::peer::PeerMsg;
    use plinth_kvtest::KvItem;
    use plinth_wire::{frame_into, from_bytes, FrameReader};

    let k = key(42);
    let (mut c, ga, gb) = two_dcs(&[k], vec![(far(2), String::new())]);
    // Give DC 2 DC 1's front door so Move 2 (ga -> gb) drains cleanly too.
    c.w.control(c.helpers[1], &ToEngine::Dc { dc: DcId(1), doors: vec![(nid(1), c.w.addrs[0].clone())] });
    let unit = MoveUnit::Key(k);
    assert!(matches!(c.ask(1, 1, send(k, 1)), KvReply::Done { .. }));

    // Move 1: gb -> ga (epoch 1). Capture the live wire `Drained` frame.
    c.exports.clear();
    assert_eq!(c.step(1, Admin::Freeze { group: gb, unit, epoch: 1 }), Ok(()));
    assert_eq!(c.step(1, Admin::Export { group: gb, unit, epoch: 1 }), Ok(()));
    c.run_until(1_000, |_, _| false);
    let obj1 = c.exports.last().cloned().expect("move 1 export");
    assert_eq!(c.step(0, Admin::Import { group: ga, unit, object: obj1 }), Ok(()));
    assert_eq!(c.step(0, Admin::Activate { group: ga, unit, epoch: 1 }), Ok(()));
    assert_eq!(c.step(1, Admin::Release { group: gb, unit, home: DcId(1), epoch: 1 }), Ok(()));

    let held_ga = |w: &mut TestWorld<Kv>| w.nodes[0].groups.get_mut(&ga).and_then(|g| g.leader_mut()).map(|l| l.held_keys());
    let held_gb = |w: &mut TestWorld<Kv>| w.nodes[1].groups.get_mut(&gb).and_then(|g| g.leader_mut()).map(|l| l.held_keys());
    let mut saved: Option<(plinth_core::io::ConnId, Vec<u8>)> = None;
    let done1 = c.run_until(5_000, |w, _| {
        if saved.is_none() {
            for (to, inp) in &w.queue {
                if *to == 0 {
                    if let Input::Received { conn, data } = inp {
                        let mut r = FrameReader::new(PEER_FRAME_MAX);
                        r.push(data);
                        while let Ok(Some(frame)) = r.next_frame() {
                            if matches!(from_bytes::<PeerMsg<KvItem>>(&frame), Ok(PeerMsg::Drained { drained: true, let_go: true, .. })) {
                                let mut raw = Vec::new();
                                frame_into(&frame, &mut raw);
                                saved = Some((*conn, raw));
                            }
                        }
                    }
                }
            }
        }
        held_ga(w).is_some_and(|h| h.is_empty())
    });
    assert!(done1, "move 1 never drained: {}", c.w.describe());
    let (conn, late_drained) = saved.expect("move 1 Drained frame not captured");

    // Move 2: ga -> gb (epoch 2).
    c.exports.clear();
    assert_eq!(c.step(0, Admin::Freeze { group: ga, unit, epoch: 2 }), Ok(()));
    assert_eq!(c.step(0, Admin::Export { group: ga, unit, epoch: 2 }), Ok(()));
    c.run_until(1_000, |_, _| false);
    let obj2 = c.exports.last().cloned().expect("move 2 export");
    assert_eq!(c.step(1, Admin::Import { group: gb, unit, object: obj2 }), Ok(()));
    assert_eq!(c.step(1, Admin::Activate { group: gb, unit, epoch: 2 }), Ok(()));
    assert_eq!(c.step(0, Admin::Release { group: ga, unit, home: DcId(2), epoch: 2 }), Ok(()));
    assert!(c.run_until(5_000, |w, _| held_gb(w).is_some_and(|h| h.is_empty())), "move 2 never drained: {}", c.w.describe());

    // Move 3: gb -> ga (epoch 3), imported Inactive BEFORE directory CAS / Release.
    c.exports.clear();
    assert_eq!(c.step(1, Admin::Freeze { group: gb, unit, epoch: 3 }), Ok(()));
    assert_eq!(c.step(1, Admin::Export { group: gb, unit, epoch: 3 }), Ok(()));
    c.run_until(1_000, |_, _| false);
    let obj3 = c.exports.last().cloned().expect("move 3 export");
    assert_eq!(c.step(0, Admin::Import { group: ga, unit, object: obj3.clone() }), Ok(()));

    // Scenario A: deliver Move 1's late Drained both before and after Move 3's
    // own DrainQuery tick; `ga` must keep `k` Inactive so abort DropImport works.
    c.w.queue.push_back((0, Input::Received { conn, data: late_drained.clone() }));
    c.run_until(2_000, |_, _| false);
    c.w.queue.push_back((0, Input::Received { conn, data: late_drained.clone() }));
    c.run_until(1_000, |_, _| false);
    assert!(
        c.w.nodes[0].leader_state(ga).is_some_and(|s| s.end_import(unit).is_some()),
        "late Drained from move 1 prematurely activated move 3 import"
    );
    assert_eq!(c.step(0, Admin::DropImport { group: ga, unit, epoch: 3 }), Ok(()));

    // Scenario B: re-import and Activate Move 3 while `gb` is frozen (cannot
    // answer Move 3's DrainQuery); Move 1's late Drained must not release HeldKey::Src.
    assert_eq!(c.step(0, Admin::Import { group: ga, unit, object: obj3 }), Ok(()));
    assert_eq!(c.step(0, Admin::Activate { group: ga, unit, epoch: 3 }), Ok(()));
    c.w.frozen = Some(1);
    c.w.queue.push_back((0, Input::Received { conn, data: late_drained.clone() }));
    c.run_until(2_000, |_, _| false);
    c.w.queue.push_back((0, Input::Received { conn, data: late_drained }));
    c.run_until(1_000, |_, _| false);
    assert!(held_ga(&mut c.w).is_some_and(|h| !h.is_empty()), "late Drained from move 1 prematurely released HeldKey::Src");

    // Once `gb` unfreezes and releases Move 3, Move 3's real Drained releases it.
    c.w.frozen = None;
    assert_eq!(c.step(1, Admin::Release { group: gb, unit, home: DcId(1), epoch: 3 }), Ok(()));
    assert!(c.run_until(5_000, |w, _| held_ga(w).is_some_and(|h| h.is_empty())), "move 3 real Drained never released HeldKey::Src");
}

/// A restarted 1-voter engine whose helper has not delivered `DropGroup` +
/// `Map` yet must refuse incoming `PeerMsg::Deliveries` (both direct and
/// via `Forward`), ignore `PeerMsg::DrainQuery`, and run no serving
/// `Leader::tick` work (such as firing due timers) before its first `Map`.
#[test]
fn a_restarted_lone_voter_without_a_map_refuses_deliveries_drain_queries_and_timers() {
    use plinth_core::engine::StreamEntry;
    use plinth_core::limits::PEER_FRAME_MAX;
    use plinth_core::{StreamKey, StreamSeq};
    use plinth_kvtest::KvItem;
    use plinth_wire::{from_bytes, FrameReader};
    type PeerMsg = plinth_core::peer::PeerMsg<KvItem>;

    let k = key(42);
    let (mut c, ga, gb) = two_dcs(&[k], vec![(far(2), String::new())]);
    // Restart node 0 without connecting its helper: `!routing.known()`,
    // `fenced == false`, and `ga` still lives on its local disk.
    c.w.restart(0, EngineConfig { voters: Voters::ONE, ..config(1) });
    c.wait_serving(0, ga, 5_000);
    assert!(!c.w.nodes[0].routing.known() && !c.w.nodes[0].fenced);

    let origin = c.w.nodes[1].cfg.node;
    let origin_addr = c.w.addrs[1].clone();
    let stream = StreamKey { src_dc: DcId(2), src_group: gb, dst_dc: DcId(1), dst_group: ga };
    let entry = StreamEntry { seq: StreamSeq(1), key: k, item: KvItem::Refund { amount: 7 }, unblocks: false };
    let deliveries = PeerMsg::Deliveries { stream, acked: StreamSeq(0), epoch: 0, bases: Vec::new(), entries: vec![entry], skipped: Vec::new(), restores: Vec::new() };
    let drain = PeerMsg::DrainQuery { group: ga, unit: MoveUnit::VShard(k.vshard()), asker: gb, ctx: 99 };

    let p = c.w.connect_test(0, Listener::Peer);
    c.w.send_test(p, &to_bytes(&PeerMsg::Hello { node: origin, addr: origin_addr.clone() }));
    c.w.send_test(p, &to_bytes(&deliveries));
    c.w.send_test(p, &to_bytes(&drain));
    c.w.send_test(p, &to_bytes(&PeerMsg::Forward { origin, addr: origin_addr, hops: 0, frame: Box::new(deliveries.clone()) }));

    let (mut acks, mut drained, mut not_heres) = (0u32, 0u32, 0u32);
    c.run_until(1_500, |w, _| {
        if let Some((1, Input::Received { data, .. })) = w.queue.front() {
            let mut r = FrameReader::new(PEER_FRAME_MAX);
            r.push(data);
            while let Ok(Some(frame)) = r.next_frame() {
                match from_bytes::<PeerMsg>(&frame) {
                    Ok(PeerMsg::Ack { .. }) => acks += 1,
                    Ok(PeerMsg::Drained { .. }) => drained += 1,
                    Ok(PeerMsg::NotHere { stream: s }) if s == stream => not_heres += 1,
                    _ => {}
                }
            }
        }
        false
    });
    assert_eq!(c.w.nodes[0].leader_state(ga).expect("leads").inbound_applied(stream), StreamSeq(0), "delivery applied before first Map");
    assert_eq!(acks, 0, "Ack sent before first Map");
    assert_eq!(drained, 0, "Drained answered before first Map");
    assert!(not_heres >= 2, "Deliveries before Map must be refused with NotHere (got {not_heres})");

    // Once the helper delivers the first Map, deliveries are accepted and applied.
    c.helpers[0] = c.connect_helper(0);
    c.w.send_test(p, &to_bytes(&deliveries));
    assert!(c.run_until(2_000, |w, _| w.nodes[0].leader_state(ga).is_some_and(|st| st.inbound_applied(stream) == StreamSeq(1))), "delivery never applied after Map");

    // Non-restored restarted 1-voter group must not fire due timers before its first Map.
    type Timed = plinth_kvtest::KvProbe<true, { plinth_kvtest::DUE }>;
    let mut t = LoneOf::<Timed>::new(1, restore_tune);
    t.w.disks[0].files.insert(plinth_kvtest::PROBE_PATH.into(), vec![0]);
    assert_eq!(t.step(0, create(G1, &[1], &[])), Ok(()));
    t.wait_serving(0, G1, 5_000);
    assert_eq!(t.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    assert!(matches!(t.ask(0, 1, send(k, 1)), KvReply::Done { .. }));
    t.w.restart(0, restore_tune(config(1)));
    t.wait_serving(0, G1, 5_000);
    assert!(!t.w.nodes[0].routing.known());
    t.run_until(1_500, |_, _| false);
    assert_eq!(t.w.nodes[0].leader_timers(G1).expect("leads").1, 0, "timers fired before first Map");
    t.helpers[0] = t.connect_helper(0);
    t.run_until(1_500, |_, _| false);
    assert!(t.w.nodes[0].leader_timers(G1).expect("leads").1 > 0, "timers never fired after Map");
}

/// A doubly restored group (`G1 -> G2 -> G3` before `G2` wrote a snapshot of
/// its own) must stay `unsettled()` — neither firing timers nor applying
/// deliveries — while the map still names the intermediate group `G2`.
#[test]
fn a_doubly_restored_group_stays_unsettled_while_the_map_still_names_its_intermediate_group() {
    use plinth_core::engine::StreamEntry;
    use plinth_core::{StreamKey, StreamSeq};
    use plinth_kvtest::KvItem;
    type PeerMsg = plinth_core::peer::PeerMsg<KvItem>;
    type Timed = plinth_kvtest::KvProbe<true, { plinth_kvtest::DUE }>;

    let (k, other) = (key(42), key(7));
    for with_via in [true, false] {
        let (mut c, s) = lone_with_snapshot_of::<Timed>(&[k, other]);
        c.w.disks[1].files.insert(plinth_kvtest::PROBE_PATH.into(), vec![0]);
        c.w.frozen = Some(0);
        // Double restore G1 -> G2 -> G3 before G2 ever writes its own snapshot
        // (`with_via = true`), and also a snapshot whose Origin names only G1
        // while routing carries G1 -> G2 -> G3 (`with_via = false`), so both
        // `Origin.via` and `Leader::freeze_strays`'s successor guard are covered.
        let start = if with_via {
            let _ = store_restored_base(&mut c.s3, G1, G2, s);
            store_restored_base(&mut c.s3, G2, G3, s)
        } else {
            store_restored_base(&mut c.s3, G1, G3, s)
        };
        assert_eq!(c.step(1, Admin::DropGroup { group: G1, to: G2 }), Ok(()));
        assert_eq!(c.step(1, Admin::DropGroup { group: G2, to: G3 }), Ok(()));
        c.epoch = MapEpoch(3);
        c.map[usize::from(k.vshard().0)] = (k.vshard(), G3, MapEpoch(3));
        c.map[usize::from(other.vshard().0)] = (other.vshard(), G2, MapEpoch(2));
        c.w.control(c.helpers[1], &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
        assert_eq!(c.step(1, start), Ok(()));
        c.wait_serving(1, G3, 5_000);
        assert!(matches!(c.ask(1, 4, send(k, 4)), KvReply::Done { .. }), "{}", c.w.describe());

        let origin = far(9);
        let src_group = GroupId::in_dc(DcId(2), 1).unwrap();
        let stream = StreamKey { src_dc: DcId(2), src_group, dst_dc: DcId(1), dst_group: G3 };
        let entry = StreamEntry { seq: StreamSeq(1), key: other, item: KvItem::Refund { amount: 5 }, unblocks: false };
        let deliveries = PeerMsg::Deliveries { stream, acked: StreamSeq(0), epoch: 0, bases: Vec::new(), entries: vec![entry], skipped: Vec::new(), restores: Vec::new() };
        let p = c.w.connect_test(1, Listener::Peer);
        c.w.send_test(p, &to_bytes(&PeerMsg::Hello { node: origin, addr: String::new() }));
        c.w.send_test(p, &to_bytes(&deliveries));
        c.run_until(1_500, |_, _| false);
        assert_eq!(c.w.nodes[1].leader_timers(G3).expect("leads").1, 0, "timers fired while map still names intermediate group G2 (with_via={with_via})");
        assert_eq!(c.w.nodes[1].leader_state(G3).expect("leads").inbound_applied(stream), StreamSeq(0), "delivery applied while map still names intermediate group G2 (with_via={with_via})");

        // Once the map moves `other`'s vshard to G3, G3 settles: timers fire and deliveries apply.
        c.epoch = MapEpoch(4);
        c.map[usize::from(other.vshard().0)] = (other.vshard(), G3, MapEpoch(3));
        c.w.control(c.helpers[1], &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
        c.run_until(1_500, |_, _| false);
        assert!(c.w.nodes[1].leader_timers(G3).expect("leads").1 > 0, "timers never fired after map moved to G3 (with_via={with_via})");
        c.w.send_test(p, &to_bytes(&deliveries));
        assert!(c.run_until(2_000, |w, _| w.nodes[1].leader_state(G3).is_some_and(|st| st.inbound_applied(stream) == StreamSeq(1))), "delivery never applied after map moved to G3 (with_via={with_via})");
    }
}

/// An orphaned `Inactive` vshard import left on a non-restored target after an
/// aborted vshard move must be reported in `GroupStatus::strays` once the map
/// moves past the import's epoch so `Driver::settle_strays` can drop it.
#[test]
fn an_orphaned_inactive_vshard_import_on_a_non_restored_group_is_reported_as_a_stray() {
    let k = key(42);
    let unit = MoveUnit::VShard(k.vshard());
    let mut c = Lone::new(2, restore_tune);
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    assert_eq!(c.step(1, create(G2, &[2], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    c.wait_serving(1, G2, 5_000);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit, epoch: 1 }), Ok(()));
    assert!(matches!(c.ask(0, 1, send(k, 1)), KvReply::Done { .. }));
    c.exports.clear();
    assert_eq!(c.step(0, Admin::Freeze { group: G1, unit, epoch: 2 }), Ok(()));
    assert_eq!(c.step(0, Admin::Export { group: G1, unit, epoch: 2 }), Ok(()));
    c.run_until(1_000, |_, _| false);
    let obj = c.exports.last().cloned().expect("export");
    assert_eq!(c.step(1, Admin::Import { group: G2, unit, object: obj }), Ok(()));

    let strays = |c: &mut Lone| c.w.nodes[1].groups.get_mut(&G2).expect("G2").take_status(c.w.now, 0, &mut 0, &mut 1).strays;
    c.run_until(1_500, |_, _| false);
    assert!(strays(&mut c).is_empty(), "live import at map epoch == here must not be a stray");

    // Move aborts and advances map epoch on G1 while G2 kept its Inactive import.
    c.epoch = MapEpoch(2);
    c.map[usize::from(k.vshard().0)] = (k.vshard(), G1, MapEpoch(2));
    c.w.control(c.helpers[1], &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    c.run_until(1_500, |_, _| false);
    assert_eq!(strays(&mut c), vec![k.vshard()], "orphaned Inactive vshard must be reported in strays");

    assert_eq!(c.step(1, Admin::DropImport { group: G2, unit, epoch: 2 }), Ok(()));
    c.run_until(1_500, |_, _| false);
    assert!(strays(&mut c).is_empty(), "dropped import must leave strays empty");
}

/// A self-fenced or pre-map 1-voter engine must refuse `Subscribe` and
/// `SubscribeLed` with `NotReady` (never emitting `Started`), end active
/// explicit and `SubscribeLed` subscriptions with `Ended` on fence, and
/// re-announce `Started` on `end_fence` only for surviving groups (never
/// for groups dropped before `Map`).
#[test]
fn a_fenced_or_pre_map_lone_voter_refuses_subscriptions_and_ends_active_ones_on_fence() {
    use plinth_core::request::CoreRequest;

    let take_frames = |w: &mut TestWorld<Kv>, client: u64| -> Vec<ClientFrame> {
        w.take_frames(client).iter().filter_map(|f| plinth_wire::from_bytes::<ClientFrame>(f).ok()).collect()
    };
    let replies_in = |frames: &[ClientFrame]| -> Vec<(u64, KvReply)> {
        frames
            .iter()
            .flat_map(|f| match f {
                ClientFrame::Reply { id, reply } => vec![(*id, reply.clone())],
                ClientFrame::ReplyBatch { items } => items.clone(),
                _ => Vec::new(),
            })
            .collect()
    };
    let started_in = |frames: &[ClientFrame]| -> Vec<GroupId> {
        frames.iter().flat_map(|f| if let ClientFrame::Started { groups } = f { groups.clone() } else { Vec::new() }).collect()
    };
    let ended_in = |frames: &[ClientFrame]| -> Vec<(GroupId, Option<NodeId>)> {
        frames.iter().flat_map(|f| if let ClientFrame::Ended { groups } = f { groups.clone() } else { Vec::new() }).collect()
    };

    let k = key(42);
    let mut c = Lone::new(1, restore_tune);
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    c.w.control(c.helpers[0], &ToEngine::KeepAlive { silence_ms: 2_000 });
    c.run_until(500, |_, _| false);

    // Active explicit Subscribe and SubscribeLed clients before fence.
    let c_sub = c.w.connect_test(0, Listener::Client);
    let c_led = c.w.connect_test(0, Listener::Client);
    c.w.send_test(c_sub, &to_bytes(&ClientFrame::Request { id: 1, request: Request::Core(CoreRequest::Subscribe { groups: vec![G1], replace: false }) }));
    c.w.send_test(c_led, &to_bytes(&ClientFrame::Request { id: 1, request: Request::Core(CoreRequest::SubscribeLed) }));
    let (mut sub_frames, mut led_frames) = (Vec::new(), Vec::new());
    assert!(c.run_until(1_000, |w, _| {
        sub_frames.extend(take_frames(w, c_sub));
        led_frames.extend(take_frames(w, c_led));
        !replies_in(&sub_frames).is_empty() && !replies_in(&led_frames).is_empty() && !started_in(&led_frames).is_empty()
    }), "initial subscriptions not answered: {}", c.w.describe());
    assert_eq!(replies_in(&sub_frames), vec![(1, KvReply::Subscribed { not_leader: vec![] })]);
    assert_eq!(replies_in(&led_frames), vec![(1, KvReply::Subscribed { not_leader: vec![] })]);
    assert_eq!(started_in(&led_frames), vec![G1]);

    // Fence past silence_ms via normal ticks (no clock jump so Map ends the fence).
    assert!(c.w.run_until(3_000, |w| w.nodes[0].fenced), "engine must fence");
    let sub_ended = ended_in(&take_frames(&mut c.w, c_sub));
    let led_ended = ended_in(&take_frames(&mut c.w, c_led));
    assert_eq!(sub_ended, vec![(G1, None)], "fence must end active Subscribe subscription");
    assert_eq!(led_ended, vec![(G1, None)], "fence must end active SubscribeLed subscription");

    // New Subscribe and SubscribeLed while fenced must return NotReady and emit no Started.
    let c_fenced = c.w.connect_test(0, Listener::Client);
    let req_sub = to_bytes(&ClientFrame::Request { id: 1, request: Request::Core(CoreRequest::Subscribe { groups: vec![G1], replace: false }) });
    let req_led = to_bytes(&ClientFrame::Request { id: 2, request: Request::Core(CoreRequest::SubscribeLed) });
    c.w.send_test_frames(c_fenced, &[&req_sub, &req_led]);
    let mut fenced_frames = Vec::new();
    assert!(c.w.run_until(1_000, |w| {
        fenced_frames.extend(take_frames(w, c_fenced));
        replies_in(&fenced_frames).len() == 2
    }), "fenced subscribe requests not answered: {}", c.w.describe());
    assert_eq!(
        replies_in(&fenced_frames),
        vec![(1, KvReply::Err(CoreError::NotReady)), (2, KvReply::Err(CoreError::NotReady))],
        "fenced engine must refuse Subscribe and SubscribeLed with NotReady"
    );
    assert!(started_in(&fenced_frames).is_empty(), "fenced engine must not emit Started: {fenced_frames:?}");

    // Transient fence ending without DropGroup re-announces Started(G1) to c_led.
    c.helpers[0] = c.connect_helper(0);
    let mut after_unfence = Vec::new();
    assert!(c.run_until(3_000, |w, _| {
        after_unfence.extend(take_frames(w, c_led));
        !w.nodes[0].fenced && !started_in(&after_unfence).is_empty()
    }), "surviving group must re-announce Started on end_fence: {}", c.w.describe());
    assert_eq!(started_in(&after_unfence), vec![G1]);

    // Fence again, then DropGroup(G1, G3) + Map: c_led must NOT get Started(G1).
    assert!(c.w.run_until(3_000, |w| w.nodes[0].fenced), "engine must fence a second time");
    assert_eq!(ended_in(&take_frames(&mut c.w, c_led)), vec![(G1, None)]);
    let h = c.w.connect_test(0, Listener::Control);
    c.helpers[0] = h;
    c.w.control(h, &ToEngine::Admin(Admin::DropGroup { group: G1, to: G3 }));
    c.w.control(h, &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    let mut after_drop = Vec::new();
    assert!(c.run_until(3_000, |w, _| {
        after_drop.extend(take_frames(w, c_led));
        !w.nodes[0].fenced
    }), "Map must end fence: {}", c.w.describe());
    c.run_until(500, |w, _| {
        after_drop.extend(take_frames(w, c_led));
        false
    });
    assert!(started_in(&after_drop).is_empty(), "dropped group must not emit Started on end_fence: {after_drop:?}");

    // Restarted 1-voter engine before its first Map: G1 recovers and serves locally,
    // yet Subscribe and SubscribeLed must still return NotReady with no Started.
    let mut r = Lone::new(1, restore_tune);
    assert_eq!(r.step(0, create(G1, &[1], &[])), Ok(()));
    r.wait_serving(0, G1, 5_000);
    assert_eq!(r.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    assert!(matches!(r.ask(0, 1, send(k, 1)), KvReply::Done { .. }));
    r.w.restart(0, restore_tune(config(1)));
    r.wait_serving(0, G1, 5_000);
    assert!(!r.w.nodes[0].routing.known() && !r.w.nodes[0].fenced);
    let c_pre = r.w.connect_test(0, Listener::Client);
    r.w.send_test_frames(c_pre, &[&req_sub, &req_led]);
    let mut pre_frames = Vec::new();
    assert!(r.w.run_until(1_000, |w| {
        pre_frames.extend(take_frames(w, c_pre));
        replies_in(&pre_frames).len() == 2
    }), "pre-map subscribe requests not answered: {}", r.w.describe());
    assert_eq!(
        replies_in(&pre_frames),
        vec![(1, KvReply::Err(CoreError::NotReady)), (2, KvReply::Err(CoreError::NotReady))],
        "pre-map engine must refuse Subscribe and SubscribeLed with NotReady"
    );
    assert!(started_in(&pre_frames).is_empty(), "pre-map engine must not emit Started: {pre_frames:?}");
}

/// A self-fenced 1-voter engine must not propose, commit, or fsync Raft
/// entries when an open batcher's close timer fires or when an in-flight
/// `ReadFor::Prepare` disk read finishes while fenced; buffered/in-flight
/// writes must receive `NotReady` instead of being proposed or stranded
/// across a transient fence.
#[test]
fn a_fenced_lone_voter_does_not_propose_from_batch_timer_or_in_flight_prepare_read() {
    let k = key(42);

    // Part A: Write 2 sits in `leader.batcher` with a 2.5 s close timer while
    // `silence_ms` is 2 s. Fencing must abandon the open batch with `NotReady`
    // rather than letting the batch close timer propose/commit/fsync it while
    // fenced, and a subsequent transient unfence must stay healthy.
    let mut c = Lone::new(1, |cfg| EngineConfig {
        voters: Voters::ONE,
        tune: Tune { batch_close_us: 2_500_000, admission_budget_ms: 10_000, slice_ms: HOUR, snapshot_interval_ms: HOUR, ..cfg.tune },
        ..cfg
    });
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    c.w.control(c.helpers[0], &ToEngine::KeepAlive { silence_ms: 2_000 });
    c.run_until(200, |_, _| false);

    let client = c.w.connect_test(0, Listener::Client);
    let f1 = to_bytes(&ClientFrame::Request { id: 1, request: send(k, 1) });
    let f2 = to_bytes(&ClientFrame::Request { id: 2, request: send(k, 2) });
    // Inject the second read after the first proposal and before its
    // disk completion. Two queued reads can share one Raft step.
    c.w.send_test(client, &f1);
    assert!((0..500).any(|_| {
        c.w.step();
        c.w.queue.iter().any(|(_, input)| matches!(input, plinth_core::io::Input::Written { .. }))
    }), "first append did not reach disk");
    c.w.send_test(client, &f2);
    let next = c.w.queue.pop_back().expect("second read");
    c.w.queue.push_front(next);
    let mut w1_done = false;
    let mut w2_reply = None;
    assert!(c.run_until(500, |w, _| {
        for (id, r) in client_replies(w, client) {
            if id == 1 {
                w1_done = matches!(r, KvReply::Done { .. });
            } else if id == 2 {
                w2_reply = Some(r);
            }
        }
        w1_done
    }), "write 1 never completed: {}", c.w.describe());
    assert!(w2_reply.is_none(), "write 2 must still wait in open batcher: {w2_reply:?}");
    assert!(!c.w.nodes[0].fenced, "engine must not be fenced before silence bound");

    let commit_before = c.status(0, G1).commit;
    let syncs_before = c.w.log_syncs.len();
    c.w.run_until(3_000, |w| {
        for (id, r) in client_replies(w, client) {
            if id == 2 {
                w2_reply = Some(r);
            }
        }
        false
    });
    assert!(c.w.nodes[0].fenced, "engine must fence past silence bound");
    assert_eq!(c.status(0, G1).commit, commit_before, "fenced engine proposed/committed open batch on batch timer");
    assert_eq!(c.w.log_syncs.len(), syncs_before, "fenced engine fsynced open batch on batch timer");
    assert_eq!(w2_reply, Some(KvReply::Err(CoreError::NotReady)), "buffered write must receive NotReady on fence: {w2_reply:?}");

    // Transient fence ending without DropGroup leaves the group accepting new writes.
    c.helpers[0] = c.connect_helper(0);
    assert!(c.run_until(3_000, |w, _| !w.nodes[0].fenced), "Map must end fence: {}", c.w.describe());
    c.w.send_test(client, &to_bytes(&ClientFrame::Request { id: 3, request: send(k, 3) }));
    let mut w3_reply = None;
    assert!(c.run_until(3_000, |w, _| {
        w3_reply = client_replies(w, client).into_iter().find(|(i, _)| *i == 3).map(|(_, r)| r).or(w3_reply.take());
        w3_reply.is_some()
    }), "write 3 never answered after unfence: {}", c.w.describe());
    assert!(matches!(w3_reply, Some(KvReply::Done { .. })), "expected Done after unfence: {w3_reply:?}");

    // Part B: An in-flight `ReadFor::Prepare` disk read finishes after the
    // engine fences itself; it must refuse the write with `NotReady` and never
    // propose, commit, or fsync it.
    type ProbeCont = plinth_kvtest::KvProbe<true, { plinth_kvtest::CONT }>;
    let mut p = LoneOf::<ProbeCont>::new(1, |cfg| EngineConfig {
        voters: Voters::ONE,
        tune: Tune { slice_ms: HOUR, snapshot_interval_ms: HOUR, ..cfg.tune },
        ..cfg
    });
    p.w.disks[0].files.insert(plinth_kvtest::PROBE_PATH.to_string(), vec![1]);
    assert_eq!(p.step(0, create(G1, &[1], &[])), Ok(()));
    p.wait_serving(0, G1, 5_000);
    assert_eq!(p.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    assert!(matches!(p.ask(0, 1, send(k, 1)), KvReply::Done { .. }));
    p.w.control(p.helpers[0], &ToEngine::KeepAlive { silence_ms: 2_000 });
    p.run_until(500, |_, _| false);

    let commit_before = p.status(0, G1).commit;
    let syncs_before = p.w.log_syncs.len();
    let client = p.w.connect_test(0, Listener::Client);
    p.w.send_test(client, &to_bytes(&ClientFrame::Request { id: 2, request: send(k, 2) }));
    let prepare_io = |w: &TestWorld<ProbeCont>| {
        w.queue.iter().any(|(to, inp)| {
            *to == 0 && matches!(inp, Input::Opened { token, .. } | Input::Read { token, .. } if token.tag == plinth_core::io::tag::QUERY)
        })
    };
    assert!((0..5_000).any(|_| { p.w.step(); prepare_io(&p.w) }), "prepare never issued disk IO: {}", p.w.describe());
    assert!(client_replies(&mut p.w, client).is_empty(), "prepare write answered before disk IO");

    p.w.now = p.w.now.plus_ms(2_500);
    let mut got = None;
    p.w.run_until(1_000, |w| {
        got = client_replies(w, client).into_iter().find(|(i, _)| *i == 2).map(|(_, r)| r).or(got.take());
        false
    });
    assert!(p.w.nodes[0].fenced, "engine must fence");
    assert_eq!(p.status(0, G1).commit, commit_before, "fenced engine proposed/committed in-flight prepare write");
    assert_eq!(p.w.log_syncs.len(), syncs_before, "fenced engine fsynced in-flight prepare write");
    assert_eq!(got, Some(KvReply::Err(CoreError::NotReady)), "fenced engine did not refuse in-flight prepare write with NotReady: {got:?}");
}

#[test]
fn burst_guard_silent_helper() {
    let mut c = slices_waiting();
    c.w.nodes[0].helper_silence_ms = 2_000;
    c.w.nodes[0].kept_alive = c.w.now;
    let pending = c.w.nodes[0].waiting_slices.clone();
    c.w.now = c.w.now.plus_ms(2_001);
    for _ in 0..3 {
        assert_eq!(before_slice_wake(&mut c), 0);
        assert!(c.w.nodes[0].fenced);
        assert_eq!(c.w.nodes[0].waiting_slices, pending, "guard: silence dequeued a group");
    }
}

#[test]
fn burst_guard_spent_bytes() {
    let mut c = slices_waiting();
    let pending = c.w.nodes[0].waiting_slices.clone();
    c.w.nodes[0].spare.as_mut().unwrap().catch_up_left = 0;
    for _ in 0..3 {
        let _ = before_slice_wake(&mut c);
        assert_eq!(c.w.nodes[0].waiting_slices, pending, "guard: spent bytes");
        assert_eq!(c.w.nodes[0].spare.as_ref().unwrap().catch_up_left, 0);
    }
    assert!(c.w.quiesce());
    assert!(c.w.nodes[0].waiting_slices.is_empty());
}

#[test]
fn burst_guard_reserved_rotation() {
    let mut c = slices_waiting();
    let pending = c.w.nodes[0].waiting_slices.clone();
    c.w.nodes[0].caught_up_last = Some(*pending.first().unwrap());
    for _ in 0..3 {
        let _ = before_slice_wake(&mut c);
        assert_eq!(c.w.nodes[0].waiting_slices, pending, "guard: reserved rotation");
    }
    assert!(c.w.quiesce());
    assert!(c.w.nodes[0].waiting_slices.is_empty());
}

#[test]
fn burst_guard_full_wake() {
    let mut c = slices_waiting();
    let pending = c.w.nodes[0].waiting_slices.clone();
    c.w.nodes[0].wake_all = true;
    for _ in 0..3 {
        let _ = before_slice_wake(&mut c);
        assert_eq!(c.w.nodes[0].waiting_slices, pending, "guard: promised full wake");
    }
    assert!(c.w.quiesce());
    assert!(c.w.nodes[0].waiting_slices.is_empty());
}

#[test]
fn burst_guard_group_has_arrivals() {
    let mut c = slices_waiting();
    let n = &mut c.w.nodes[0];
    let last = n.last_slice_turn;
    let id = n.slice_turn().unwrap();
    n.waiting_slices.insert(id);
    n.last_slice_turn = last;
    n.dirty.insert(id);
    for _ in 0..3 {
        let _ = before_slice_wake(&mut c);
        assert!(c.w.nodes[0].waiting_slices.contains(&id), "guard: unbatched group");
        assert!(c.w.nodes[0].dirty.contains(&id));
    }
    assert!(c.w.quiesce());
    assert!(c.w.nodes[0].waiting_slices.is_empty());
    for id in 1..=12 {
        assert_eq!(history_len(&c.ask(0, 3_000 + id, history(key(id)))), 101);
    }
}
