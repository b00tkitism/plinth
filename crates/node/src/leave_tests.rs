//! An engine that is no member of a group any more finds out by itself and
//! removes its files (`Group::ask_if_member`, `leave::Leaves`).

use crate::cluster_tests::{activate, ask, send, World};
use crate::group::{JOIN_WAIT_MS, LEAVE_ASK_MS};
use crate::leave::LOOK_MS;
use crate::testkit::*;
use plinth_core::config::EngineConfig;
use crate::member_start_tests::restart_damaged;
use plinth_core::control::{Admin, AdminError, Members, Role, ToEngine};
use plinth_core::io::Listener;
use plinth_core::{DcId, MapEpoch, NodeId, VShardId, VSHARDS};
use plinth_kvtest::{key, KvReply};
use std::collections::BTreeMap;

/// The engine that joins the group of nodes 1 to 3.
const NEW: usize = 3;

struct Four {
    w: World,
    helpers: Vec<u64>,
    /// The leader, and the two voters that follow.
    l: usize,
    others: [usize; 2],
    /// Every upload is in S3 at once, unless a test says otherwise.
    verify: bool,
}

/// A serving group on nodes 1 to 3 with a write, and node 4 without it.
fn four() -> Four {
    let mut w = World::with_config(4, |c| c);
    let new = w.connect_test(NEW, Listener::Control);
    let (mut w, mut helpers) = created_cluster_on(w);
    assert!(w.run_until(20_000, |w| w.leader().is_some_and(|l| w.serving(l))), "no leader: {}", w.describe());
    let l = w.leader().expect("leader");
    activate(&mut w, helpers[l], key(7));
    helpers.push(new);
    let mut f = Four { w, helpers, l, others: [(l + 1) % 3, (l + 2) % 3], verify: true };
    f.greet(NEW);
    f.write(1);
    f
}

impl Four {
    /// What the helper of node `i` tells a new connection.
    fn greet(&mut self, i: usize) {
        let h = self.helpers[i];
        for (j, addr) in self.w.addrs.clone().into_iter().enumerate().filter(|(j, _)| *j != i) {
            self.w.control(h, &ToEngine::PeerAddr { node: nid(j as u64 + 1), addr });
        }
        let all: Vec<_> = (0..VSHARDS as u16).map(|v| (VShardId(v), GROUP, MapEpoch(1))).collect();
        self.w.control(h, &ToEngine::Map { dc: DcId(1), epoch: MapEpoch(1), entries: all });
        self.name(i, &[0, 1, 2]);
    }

    /// Tell engine `i` that `voters` are the group's.
    fn name(&mut self, i: usize, voters: &[usize]) {
        self.w.control(self.helpers[i], &ToEngine::Members { dc: DcId(1), group: GROUP, voters: ids(voters) });
    }

    fn write(&mut self, n: u64) {
        let client = self.w.connect_test(self.l, Listener::Client);
        assert!(matches!(ask(&mut self.w, client, n, send(key(7), n)), KvReply::Done { .. }));
    }

    /// Run for `ms`, or until `cond`, with every helper at work.
    fn run(&mut self, ms: u64, mut cond: impl FnMut(&World) -> bool) -> bool {
        let (helpers, verify, l) = (self.helpers.clone(), self.verify, self.l);
        self.w.run_until(ms, |w| {
            for (i, h) in helpers.iter().enumerate() {
                serve(w, i, *h, verify, &BTreeMap::new(), l);
            }
            cond(w)
        })
    }

    fn admin(&mut self, i: usize, admin: Admin) -> Result<(), AdminError> {
        let h = self.helpers[i];
        self.w.control(h, &ToEngine::Admin(admin.clone()));
        let mut got = None;
        assert!(self.w.run_until(5_000, |w| {
            got = admin_results(w, h).into_iter().find(|(a, _)| *a == admin).map(|(_, r)| r).or(got.take());
            got.is_some()
        }), "{admin:?} not answered: {}", self.w.describe());
        got.expect("answered")
    }

    fn change(&mut self, voters: &[usize], learners: &[usize]) -> Result<(), AdminError> {
        self.admin(self.l, Admin::ChangeMembers { group: GROUP, voters: ids(voters), learners: ids(learners) })
    }

    fn join(&mut self, i: usize) -> Result<(), AdminError> {
        self.admin(i, Admin::JoinGroup { group: GROUP })
    }

    /// Node 4, which joined, catches up as a learner.
    fn add(&mut self) {
        assert!(self.w.nodes[NEW].group_status(GROUP).is_some_and(|s| s.tail_guard), "its vote is weak");
        assert_eq!(self.change(&[0, 1, 2], &[NEW]), Ok(()));
        let caught_up = |w: &World| {
            let commit = |i: usize| w.nodes[i].group_status(GROUP).map(|s| (s.commit, s.tail_guard));
            commit(NEW).is_some_and(|(c, guard)| !guard && Some(c) == commit(w.leader().unwrap_or(0)).map(|(c, _)| c))
        };
        assert!(self.run(5_000, caught_up), "{}", self.w.describe());
    }

    /// Node 4 in the place of voter `out`.
    fn swap(&mut self, out: usize) -> Vec<usize> {
        let voters: Vec<usize> = [self.l, self.others[0], self.others[1], NEW].into_iter().filter(|i| *i != out).collect();
        assert_eq!(self.join(NEW), Ok(()));
        self.add();
        assert_eq!(self.change(&voters, &[]), Ok(()));
        for i in 0..4 {
            self.name(i, &voters);
        }
        voters
    }
}

fn ids(nodes: &[usize]) -> Vec<NodeId> {
    let mut ids: Vec<NodeId> = nodes.iter().map(|i| nid(*i as u64 + 1)).collect();
    ids.sort_unstable();
    ids
}

/// The names of node `i`'s files and directories of the group, without the
/// note that stays (`leave::Past`).
fn files(w: &World, i: usize) -> Vec<String> {
    let disk = &w.disks[i];
    let of_group = |n: &&String| n.split('/').nth(1).is_some_and(|g| g == GROUP.0.to_string() || g.starts_with(&format!("{}.", GROUP.0)));
    disk.files.keys().chain(disk.dirs.iter()).filter(of_group).filter(|n| !n.contains(".past-")).cloned().collect()
}

fn gone(w: &World, i: usize) -> bool {
    w.nodes[i].group_status(GROUP).is_none() && files(w, i).is_empty()
}

fn config_of(i: usize) -> EngineConfig {
    config(i as u64 + 1)
}

#[test]
fn a_removed_voter_removes_its_files_and_may_join_again() {
    let mut f = four();
    let out = f.others[0];
    let voters = f.swap(out);
    assert!(!files(&f.w, out).is_empty());
    assert!(f.run(3 * LEAVE_ASK_MS, |w| gone(w, out)), "{:?}: {}", files(&f.w, out), f.w.describe());
    for i in voters {
        assert!(f.w.nodes[i].group_status(GROUP).is_some() && !files(&f.w, i).is_empty(), "member {}", i + 1);
    }
    f.write(2);
    assert_eq!(f.join(out), Ok(()));
    assert!(f.w.nodes[out].group_status(GROUP).is_some());
}

/// The planner goes by it, not by what etcd says.
#[test]
fn a_groups_leader_and_nobody_else_names_its_members() {
    let mut f = four();
    let out = f.others[0];
    let mut voters = f.swap(out);
    voters.sort_unstable();
    let named = |w: &World| (0..4).filter_map(|i| w.nodes[i].group_status(GROUP)?.members).collect::<Vec<_>>();
    assert!(named(&f.w).is_empty(), "they still change");
    assert!(f.run(1_000, |w| !named(w).is_empty()));
    assert_eq!(named(&f.w), [Members { voters: ids(&voters), learners: vec![] }]);
}

#[test]
fn a_removed_voter_that_was_down_leaves_when_it_is_back() {
    let mut f = four();
    let out = f.others[0];
    f.w.cut = Some(out);
    f.swap(out);
    // Cut off, nobody can tell it.
    assert!(!f.run(5 * LEAVE_ASK_MS, |w| gone(w, out)));
    f.w.cut = None;
    assert!(f.run(3 * LEAVE_ASK_MS, |w| gone(w, out)), "{:?}: {}", files(&f.w, out), f.w.describe());
}

/// A voter was away while the group moved on, and comes back with the old
/// configuration. One of the two others it knows left the group and joined
/// again, empty; the log of the other is damaged. Neither remembers that the
/// group moved on, but the first has its note: the old one must not lead
/// (sim seed 101022564).
#[test]
fn members_that_forgot_do_not_elect_an_old_one() {
    let mut f = four();
    let (l, [a, old]) = (f.l, f.others);
    f.w.cut = Some(old);
    f.swap(old);
    for n in 2..=20 {
        f.write(n);
    }
    assert_eq!(f.change(&[l, NEW], &[]), Ok(()));
    for i in 0..4 {
        f.name(i, &[l, NEW]);
    }
    assert!(f.run(180_000, |w| gone(w, a)), "{:?}: {}", files(&f.w, a), f.w.describe());
    f.run(1_000, |_| false);
    assert_eq!(f.join(a), Ok(()));
    // Only these three are up now, and node 4 knows better.
    (f.w.cut, f.w.frozen) = (None, Some(NEW));
    restart_damaged(&mut f.w, &mut f.helpers, l, true, 0.0);
    f.greet(l);
    let leads = |w: &World| w.nodes[old].group_status(GROUP).is_some_and(|s| s.role == Role::Leader);
    assert!(!f.run(60_000, leads), "{}", f.w.describe());
    f.w.thaw();
    f.w.frozen = None;
    // (It does not serve: no file is in S3 in this test.)
    let commit = |w: &World, i: usize| w.nodes[i].group_status(GROUP).map(|s| s.commit);
    assert!(f.run(60_000, |w| w.leader() == Some(NEW) && commit(w, l) == commit(w, NEW)), "{}", f.w.describe());
}

/// One of two voters left the group before and joined again, and its log is
/// damaged: until it holds again what its note names, it does not campaign. It
/// hears the leader, which ends before it sent anything. That one needs its
/// vote to lead again, and gets it once the timeout is over, also if that was
/// the shortest there is (sim seed 431917630).
#[test]
fn a_member_that_may_not_campaign_forgets_a_leader_that_ended() {
    let mut f = four();
    let (l, [back, other]) = (f.l, f.others);
    f.swap(back);
    f.write(2);
    assert!(f.run(180_000, |w| gone(w, back)), "{:?}: {}", files(&f.w, back), f.w.describe());
    f.run(1_000, |_| false);
    assert_eq!(f.join(back), Ok(()));
    assert_eq!(f.change(&[l, other, NEW], &[back]), Ok(()));
    let two = |f: &mut Four| f.change(&[l, back], &[]).is_ok() || f.run(500, |_| false);
    assert!((0..20).any(|_| two(&mut f)), "{}", f.w.describe());
    f.run(1_000, |_| false);
    assert_eq!(f.w.leader(), Some(l));

    restart_damaged(&mut f.w, &mut f.helpers, back, true, 0.0);
    f.greet(back);
    // Stops as soon as it hears the leader.
    let mut last = None;
    assert!(f.w.run_until(10_000, |w| {
        let Some(raft) = w.nodes[back].groups.get_mut(&GROUP).and_then(|g| g.raft_mut()).filter(|r| r.leader_id != 0) else { return false };
        raft.set_randomized_election_timeout(raft.election_timeout());
        last = Some(raft.raft_log.last_index());
        true
    }), "{}", f.w.describe());
    assert_eq!(last, Some(0), "it holds nothing yet");
    f.w.cut = Some(back);
    f.w.restart(l, config_of(l));
    f.run(100, |_| false);
    f.w.cut = None;
    f.helpers[l] = f.w.connect_test(l, Listener::Control);
    f.greet(l);
    let leads = |w: &World| w.nodes[l].group_status(GROUP).is_some_and(|s| s.role == Role::Leader);
    assert!(f.run(30_000, leads), "{}", f.w.describe());
}

/// The old member may be the only one to hold writes the others lost, until
/// the log is trimmed past the change (`raft.lost_tail_removed`).
#[test]
fn a_removed_voter_stays_while_the_group_may_need_its_vote() {
    let mut f = four();
    f.verify = false;
    let out = f.others[0];
    f.swap(out);
    assert!(!f.run(5 * LEAVE_ASK_MS, |w| w.nodes[out].group_status(GROUP).is_none()), "it is told to leave");
    f.verify = true;
    assert!(f.run(180_000, |w| gone(w, out)), "{:?}: {}", files(&f.w, out), f.w.describe());
}

/// Sim seed 740503117: the leader trimmed its log past the change, and the
/// removed member left. The other voter knows of that trim but cannot do it
/// yet, for want of the snapshot. When the leader's log is damaged, it leads
/// without asking the one that is gone.
#[test]
fn a_member_that_waits_to_trim_does_not_ask_a_removed_one_that_left() {
    let mut f = four();
    let (l, [other, out]) = (f.l, f.others);
    let start = f.w.disks[l].files.iter().rfind(|(p, _)| p.starts_with("log/")).map(|(p, b)| (p.clone(), b.iter().rposition(|b| *b != 0).unwrap_or(0))).expect("a log");
    for n in 2..=20 {
        f.write(n);
    }
    let two = [l.min(other), l.max(other)];
    assert_eq!(f.change(&two, &[]), Ok(()));
    for i in 0..3 {
        f.name(i, &two);
    }
    assert!(f.run(50_000, |w| gone(w, out)), "{:?}: {}", files(&f.w, out), f.w.describe());
    let first = |f: &Four, i: usize| f.w.nodes[i].group_status(GROUP).map(|s| s.first_index.0);
    assert!(first(&f, l) > first(&f, other), "the other waits: {:?} {:?}", first(&f, l), first(&f, other));
    f.w.disks[l].files.get_mut(&start.0).expect("the log")[start.1 + 9] ^= 0x10;
    f.w.restart(l, config_of(l));
    f.helpers[l] = f.w.connect_test(l, Listener::Control);
    f.greet(l);
    f.name(l, &two);
    let leads = |w: &World| w.nodes[other].group_status(GROUP).is_some_and(|s| s.role == Role::Leader);
    assert!(f.run(30_000, leads), "{}", f.w.describe());
}

#[test]
fn members_never_leave_however_long_they_hear_no_leader() {
    // One voter cut off, then a group without a majority.
    let mut f = four();
    f.w.cut = Some(f.others[0]);
    assert!(!f.run(6 * LEAVE_ASK_MS, |w| (0..3).any(|i| gone(w, i))));
    f.w.cut = None;
    let leader = f.l;
    assert!(f.run(20_000, |w| w.leader().is_some_and(|l| w.serving(l))), "{}", f.w.describe());
    f.w.frozen = Some(leader);
    f.w.cut = Some(f.others[0]);
    assert!(!f.run(6 * LEAVE_ASK_MS, |w| (0..3).any(|i| gone(w, i))));
    f.w.cut = None;
    f.w.thaw();
    assert!(f.run(20_000, |w| w.leader().is_some_and(|l| w.serving(l))), "{}", f.w.describe());
    assert_eq!((0..3).filter(|i| f.w.nodes[*i].group_status(GROUP).is_some()).count(), 3);
}

#[test]
fn one_that_joined_and_was_never_added_leaves_after_a_longer_wait() {
    let mut f = four();
    assert_eq!(f.join(NEW), Ok(()));
    assert!(!f.run(JOIN_WAIT_MS - 1_000, |w| gone(w, NEW)), "the change that adds it may still come");
    assert!(f.run(LEAVE_ASK_MS, |w| gone(w, NEW)), "{:?}: {}", files(&f.w, NEW), f.w.describe());
}

/// The log is trimmed past a member change only once a snapshot past it is
/// verified, and a removed voter waits for that. A leader that started from
/// such a snapshot of the one before it never hears that it was: with no
/// writes, too, it takes one of its own (sim seed 210367543).
#[test]
fn a_leader_that_started_from_a_snapshot_past_a_change_takes_its_own() {
    let mut f = four();
    f.verify = false;
    let newest = |w: &World, i: usize| {
        let name = |p: &String| p.strip_prefix("snap/1/")?.strip_suffix(".snap")?.parse::<u64>().ok();
        w.disks[i].files.keys().filter_map(name).max().unwrap_or(0)
    };
    let (l, wrote) = (f.l, f.w.nodes[f.l].group_status(GROUP).expect("a leader").applied.0);
    assert!(f.w.nodes[l].snapshot_soon(GROUP, wrote));
    assert!(f.run(10_000, |w| newest(w, l) >= wrote), "{}", f.w.describe());
    let taken = newest(&f.w, l);
    let copies: Vec<_> = f.w.disks[l].files.iter().filter(|(n, _)| n.starts_with("snap/")).map(|(n, b)| (n.clone(), b.clone())).collect();
    let next = f.others[0];
    for (name, bytes) in copies {
        f.w.disks[next].make_parents(&name);
        f.w.disks[next].files.insert(name, bytes);
    }
    assert_eq!(f.admin(l, Admin::TransferLeader { group: GROUP, to: nid(next as u64 + 1) }), Ok(()));
    assert!(f.run(10_000, |w| w.leader() == Some(next) && w.serving(next)), "{}", f.w.describe());
    assert_eq!(newest(&f.w, next), taken, "it takes none by itself so soon");
    assert!(f.w.nodes[next].snapshot_soon(GROUP, wrote));
    f.verify = true;
    assert!(f.run(20_000, |w| w.nodes[next].group_status(GROUP).is_some_and(|s| s.first_index.0 > taken)), "taken {taken}, now {}: {}", newest(&f.w, next), f.w.describe());
}

/// The helper was still downloading files of the group as its member left:
/// they go later. Those of a dropped group stay, for an operator.
#[test]
fn files_that_came_after_the_removal_go_too() {
    let mut f = four();
    let out = f.others[0];
    f.swap(out);
    assert!(f.run(3 * LEAVE_ASK_MS, |w| gone(w, out)), "{:?}: {}", files(&f.w, out), f.w.describe());
    let dropped = format!("snap/{}/00000000000000000009.base", GROUP.0 + 1);
    let put = |f: &mut Four, path: &str| {
        f.w.disks[out].make_parents(path);
        f.w.disks[out].files.insert(path.to_string(), Default::default());
    };
    put(&mut f, &dropped);
    put(&mut f, &format!("log/{}.dropped", GROUP.0 + 1));
    // Each comes alone (a block file, found by an engine's simulator).
    for late in ["snap/{}/00000000000000000009.base", "warm/{}/00000000000000000009.seg", "runs/{}/00000000000000000009-0000000a-3.blk"] {
        put(&mut f, &late.replace("{}", &GROUP.0.to_string()));
        assert!(!gone(&f.w, out), "{late}");
        assert!(f.run(2 * LOOK_MS, |w| gone(w, out)), "{late}: {:?}: {}", files(&f.w, out), f.w.describe());
    }
    f.run(2 * LOOK_MS, |_| false);
    assert!(f.w.disks[out].files.contains_key(&dropped));
    assert!(!files(&f.w, f.others[1]).is_empty(), "a member keeps its files");
}

/// A crash between the first file of a join and its first record.
#[test]
fn a_join_that_ended_half_done_goes_too() {
    let mut f = four();
    let dir = format!("log/{}", GROUP.0);
    f.w.disks[NEW].make_parents(&format!("{dir}/x"));
    f.w.restart(NEW, config_of(NEW));
    f.helpers[NEW] = f.w.connect_test(NEW, Listener::Control);
    f.greet(NEW);
    assert!(f.run(1_000, |w| w.nodes[NEW].group_status(GROUP).is_some_and(|s| s.loading)), "{}", f.w.describe());
    assert!(f.run(JOIN_WAIT_MS + LEAVE_ASK_MS, |w| gone(w, NEW)), "{:?}: {}", files(&f.w, NEW), f.w.describe());
}

/// The process ends after each file operation of the removal in turn: the
/// next one never starts the group, and finishes. A join meanwhile is
/// refused, as its files would go too.
#[test]
fn a_restart_in_the_middle_goes_on_removing() {
    let mut seen = 0;
    for stop in 0..60 {
        let mut f = four();
        let out = f.others[0];
        f.swap(out);
        let marker = format!("log/{}.left", GROUP.0);
        assert!(f.run(3 * LEAVE_ASK_MS, |w| w.disks[out].files.contains_key(&marker)), "{}", f.w.describe());
        assert!(f.join(out).is_err() || gone(&f.w, out));
        for _ in 0..stop {
            f.w.step();
        }
        let done = !f.w.disks[out].files.contains_key(&marker);
        f.w.restart(out, config_of(out));
        f.helpers[out] = f.w.connect_test(out, Listener::Control);
        f.greet(out);
        let mut started = false;
        assert!(f.run(5_000, |w| {
            started |= w.nodes[out].group_status(GROUP).is_some();
            files(w, out).is_empty()
        }), "stopped after {stop}: {:?}", files(&f.w, out));
        assert!(!started, "stopped after {stop}");
        if done {
            seen += 1;
        }
    }
    assert!(seen < 60, "never stopped in the middle");
}

/// It asked, and before the answer came the leader added it again.
#[test]
fn an_answer_from_before_it_was_added_again_changes_nothing() {
    let mut f = four();
    assert_eq!(f.join(NEW), Ok(()));
    let g = |f: &mut Four, i: usize| f.w.nodes[i].groups.get_mut(&GROUP).expect("here").answered_no_member();
    f.add();
    assert!(!g(&mut f, NEW), "it hears its leader");
    assert!(!f.run(3 * LEAVE_ASK_MS, |w| gone(w, NEW)));
    let alone = f.others[0];
    f.w.cut = Some(alone);
    f.run(2_000, |_| false);
    assert!(g(&mut f, alone), "it hears none");
}
