//! Follower reads (`GroupTune::followers`, `Admin::SetFollowers`) in the
//! cluster harness: which reads a follower answers, which it sends to the
//! leader, and how its copy follows mode changes, restarts, lag and
//! snapshots.

use crate::cluster_tests::{activate, ask, history, history_len, restart_member, send, World};
use crate::testkit::*;
use crate::NodeEngine;
use plinth_core::config::{FollowerApply, Tune};
use plinth_core::control::{Admin, AdminError, FromEngine, Role, ToEngine};
use plinth_core::engine::CoreError;
use plinth_core::io::Listener;
use plinth_core::{DcId, GroupId, Key, LogIndex, MapEpoch, VShardId, VSHARDS};
use plinth_kvtest::{key, KvReply};
use plinth_wire::from_bytes;

/// A serving cluster with one write to key 7 through a client on the
/// leader. World, helpers, leader, its client, the key.
fn written(tune: Tune) -> (World, Vec<u64>, usize, u64, Key) {
    let (mut w, helpers, l) = serving_cluster_with::<plinth_kvtest::Kv>(tune);
    let key = key(7);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    assert!(matches!(ask(&mut w, client, 1, send(key, 1)), KvReply::Done { .. }));
    (w, helpers, l, client, key)
}

/// Ask the leader for follower setting `mode` and wait for its answer.
fn set_followers<E: NodeEngine>(w: &mut crate::testkit::World<E>, helper: u64, mode: FollowerApply) -> Result<(), AdminError> {
    set_followers_of(w, helper, GROUP, mode)
}

/// `set_followers` for group `group`.
pub(crate) fn set_followers_of<E: NodeEngine>(w: &mut crate::testkit::World<E>, helper: u64, group: GroupId, mode: FollowerApply) -> Result<(), AdminError> {
    let admin = Admin::SetFollowers { group, mode };
    w.control(helper, &ToEngine::Admin(admin.clone()));
    let mut got = None;
    assert!(w.run_until(5_000, |w| {
        got = admin_results(w, helper).into_iter().find(|(a, _)| *a == admin).map(|(_, r)| r).or(got.take());
        got.is_some()
    }), "SetFollowers not answered: {}", w.describe());
    got.expect("answered")
}

/// True if node `i` keeps its own copy of the group's state and it has
/// applied everything the leader committed (it loaded and serves).
fn applies(w: &World, i: usize) -> bool {
    let commit = (0..3).filter_map(|j| w.nodes[j].group_status(GROUP)).map(|s| s.commit).max();
    w.nodes[i].group_status(GROUP).is_some_and(|s| s.applies && Some(s.applied) >= commit)
}

/// True if node `i` keeps no copy of the group's state.
fn log_only(w: &World, i: usize) -> bool {
    w.nodes[i].group_status(GROUP).is_some_and(|s| !s.applies)
}

/// The two followers of leader `l`.
fn followers(l: usize) -> [usize; 2] {
    [(l + 1) % 3, (l + 2) % 3]
}

/// The follower that keeps the group's one spare copy under leader `l`
/// (`config::spare_holder`), and the other one.
fn holder(l: usize) -> (usize, usize) {
    let leader = nid(l as u64 + 1);
    let copy = plinth_core::config::spare_holder(GROUP, [nid(1), nid(2), nid(3)], leader).expect("a holder");
    let h = (0..3).find(|i| nid(*i as u64 + 1) == copy).expect("a voter");
    (h, 3 - l - h)
}

/// Spare copies node `i` gave up and rebuilt so far.
fn give_ups(w: &World, i: usize) -> (u64, u64) {
    w.nodes[i].groups.get(&GROUP).map_or((0, 0), |g| g.copy_give_ups())
}

/// Follower reads node `i` answered so far (and forget them).
fn follower_reads(w: &mut World, i: usize) -> u64 {
    w.nodes[i].groups.get_mut(&GROUP).map_or(0, |g| g.take_stats().follower_reads)
}

fn not_leader(r: &KvReply) -> Option<Option<plinth_core::NodeId>> {
    match r {
        KvReply::Err(CoreError::NotLeader { hint }) => Some(*hint),
        _ => None,
    }
}

#[test]
fn a_follower_that_keeps_the_log_only_sends_reads_to_the_leader() {
    let (mut w, _helpers, l, _client, key) = written(Tune::default());
    let f = followers(l)[0];
    let at_f = w.connect_test(f, Listener::Client);
    let r = ask(&mut w, at_f, 1, history(key));
    assert_eq!(not_leader(&r), Some(Some(nid(l as u64 + 1))), "{r:?}");
    assert!(log_only(&w, f));
}

/// Only the leader keeps the newest entries in RAM as far as the budget goes,
/// for members that lag, and a copy that applies in spare time, for itself.
/// The other members keep an eighth. A new leader keeps them all again.
#[test]
fn members_that_need_no_old_entries_keep_few_in_ram() {
    const RAM: usize = 1 << 10;
    let (mut w, helpers, l, client, key) = written(Tune { log_ram_bytes: RAM, ..Tune::default() });
    let mut n = 1;
    let mut write = |w: &mut World, client: u64| {
        for _ in 0..200 {
            n += 1;
            assert!(matches!(ask(w, client, n, send(key, n)), KvReply::Done { .. }));
        }
        w.run_until(2_000, |_| false);
    };
    // Whether node `i` keeps as much as it may (`true`), or a short tail.
    let whole = |w: &World, i: usize| match w.nodes[i].groups.get(&GROUP).map_or(0, |g| g.log_ram()) {
        ram if ram <= RAM / 8 && ram > RAM / 16 => false,
        ram if ram <= RAM && ram > RAM / 2 => true,
        ram => panic!("node {i} ({l} led first): {ram} bytes, all {:?}", [0, 1, 2].map(|i| w.nodes[i].groups.get(&GROUP).map(|g| (g.log_ram(), g.first_index(), g.last_index())))),
    };
    let [f, g] = followers(l);
    write(&mut w, client);
    assert_eq!([l, f, g].map(|i| whole(&w, i)), [true, false, false], "log only");
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Full), Ok(()));
    write(&mut w, client);
    assert_eq!([l, f, g].map(|i| whole(&w, i)), [true, false, false], "in step");
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Spare), Ok(()));
    w.run_until(1_000, |_| false); // from its next tick on
    write(&mut w, client);
    let (h, o) = holder(l);
    assert_eq!([l, h, o].map(|i| whole(&w, i)), [true, true, false], "one in spare time");

    w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(o as u64 + 1) }));
    assert!(w.run_until(10_000, |w| w.serving(o)), "transfer: {}", w.describe());
    let client = w.connect_test(o, Listener::Client);
    write(&mut w, client);
    assert!(whole(&w, o), "the new leader");
}

/// A new leader that replays its log from disk reads the next chunk while it
/// applies one, and applies every entry once and in order.
#[test]
fn a_new_leader_reads_its_log_ahead() {
    const WRITES: u64 = 300;
    let (mut w, helpers, l, client, key) = written(Tune { log_ram_bytes: 1 << 11, ..Tune::default() });
    for n in 2..=WRITES {
        assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }));
    }
    w.run_until(2_000, |_| false);
    let o = followers(l)[0];
    w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: GROUP, to: nid(o as u64 + 1) }));
    let mut ahead = 0;
    assert!(
        w.run_until(10_000, |w| {
            ahead += u32::from(w.nodes[o].groups.get(&GROUP).is_some_and(|g| g.has_read_ahead()));
            w.serving(o)
        }),
        "transfer: {}",
        w.describe()
    );
    assert!(ahead >= 10, "read ahead {ahead} times");
    let client = w.connect_test(o, Listener::Client);
    assert!(matches!(ask(&mut w, client, WRITES + 1, send(key, WRITES + 1)), KvReply::Done { .. }));
    assert_eq!(history_len(&ask(&mut w, client, WRITES + 2, history(key))) as u64, WRITES + 1);
}

#[test]
fn a_full_follower_answers_a_read_after_a_write_acked_by_the_leader() {
    let (mut w, helpers, l, client, key) = written(Tune::default());
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Full), Ok(()));
    assert!(w.run_until(5_000, |w| followers(l).iter().all(|f| applies(w, *f))), "no copies: {}", w.describe());
    for (n, f) in followers(l).into_iter().enumerate() {
        let at_f = w.connect_test(f, Listener::Client);
        let version = n as u64 + 2;
        // Acked by the leader, then read at once on a follower: the read
        // waits for the leader's read index, so it sees the write.
        assert!(matches!(ask(&mut w, client, 10 + version, send(key, version)), KvReply::Done { .. }));
        assert_eq!(history_len(&ask(&mut w, at_f, 1, history(key))), version as usize, "follower {f}");
        assert_eq!(follower_reads(&mut w, f), 1);
    }
}

/// A restarted copy that finds no descriptor for the last file its sweep
/// checks, while its own writer starts on that file: it serves all the same.
#[test]
fn a_copy_whose_writer_takes_the_last_unchecked_segment_serves() {
    let (mut w, helpers, l, client, key) = written(Tune { slice_ms: 200, snapshot_interval_ms: 500, ..Tune::default() });
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Full), Ok(()));
    let f = followers(l)[0];
    assert!(w.run_until(5_000, |w| applies(w, f)), "no copy: {}", w.describe());
    w.run_until(3_000, |_| false); // the first write's segment is closed
    // The next write, then its slice, which opens a segment of its index:
    // an earlier run left a part of it.
    let next = w.nodes[l].group_status(GROUP).expect("leads").commit.0 + 2;
    let path = plinth_state::warm::segment_path(GROUP, LogIndex(next));
    w.disks[f].files.insert(path.clone(), b"part".to_vec());
    w.disks[f].no_fds = Some((path.clone(), u32::MAX));
    restart_member(&mut w, f);
    let tried = |w: &World| w.disks[f].no_fds.as_ref().is_some_and(|(_, left)| *left < u32::MAX);
    assert!(w.run_until(5_000, |w| tried(w)), "not swept: {}", w.describe());
    assert!(matches!(ask(&mut w, client, 2, send(key, 2)), KvReply::Done { .. }));
    assert!(w.run_until(5_000, |w| w.nodes[f].group_status(GROUP).is_some_and(|s| s.applied.0 >= next)), "no slice: {}", w.describe());
    w.disks[f].no_fds = None;

    assert!(w.run_until(5_000, |w| w.disks[f].files[&path].len() > 4), "the slice went elsewhere: {}", w.describe());
    let at_f = w.connect_test(f, Listener::Client);
    assert_eq!(history_len(&ask(&mut w, at_f, 1, history(key))), 2);
}

#[test]
fn a_spare_follower_applies_only_in_spare_time_and_refuses_reads_while_it_lags() {
    let (mut w, helpers, l, client, key) = written(Tune::default());
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Spare), Ok(()));
    let (f, _) = holder(l);
    assert!(w.run_until(5_000, |w| applies(w, f)), "no copy: {}", w.describe());
    let at_f = w.connect_test(f, Listener::Client);
    assert_eq!(history_len(&ask(&mut w, at_f, 1, history(key))), 1, "caught up with spare time");

    // Peak load: no spare time. Writes go on; the copy stays behind.
    w.no_spare_time = true;
    let applied = w.nodes[f].group_status(GROUP).map(|s| s.applied);
    for n in 2..=4 {
        assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }));
    }
    w.run_until(1_000, |_| false);
    assert_eq!(w.nodes[f].group_status(GROUP).map(|s| s.applied), applied, "applied only with spare time");
    // A read it cannot answer in time goes to the leader.
    let r = ask(&mut w, at_f, 2, history(key));
    assert_eq!(not_leader(&r), Some(Some(nid(l as u64 + 1))), "{r:?}");

    // Below peak it catches up and answers again.
    w.no_spare_time = false;
    let before = w.idles[f];
    assert!(w.run_until(1_000, |w| applies(w, f)), "never caught up: {}", w.describe());
    assert!(w.idles[f] > before, "it caught up in spare time");
    assert_eq!(history_len(&ask(&mut w, at_f, 3, history(key))), 4);
}

#[test]
fn with_spare_time_one_voter_keeps_the_copy_and_the_other_names_it() {
    let (mut w, helpers, l, client, key) = written(Tune::default());
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Spare), Ok(()));
    let (h, o) = holder(l);
    assert!(w.run_until(5_000, |w| applies(w, h)), "no copy: {}", w.describe());
    w.run_until(1_000, |_| false);
    assert!(log_only(&w, o), "one copy per group");
    let at_o = w.connect_test(o, Listener::Client);
    let r = ask(&mut w, at_o, 1, history(key));
    assert_eq!(r, KvReply::Err(CoreError::NoCopy { leader: nid(l as u64 + 1), copy: nid(h as u64 + 1) }));
    // A write there is sent to the leader as before.
    assert_eq!(not_leader(&ask(&mut w, at_o, 2, send(key, 9))), Some(Some(nid(l as u64 + 1))));
    // The copy answers reads.
    let at_h = w.connect_test(h, Listener::Client);
    assert!(matches!(ask(&mut w, client, 3, send(key, 2)), KvReply::Done { .. }));
    assert_eq!(history_len(&ask(&mut w, at_h, 4, history(key))), 2);
    // In step every follower keeps one again.
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Full), Ok(()));
    assert!(w.run_until(5_000, |w| applies(w, o)), "no copy in step: {}", w.describe());
}

#[test]
fn the_spare_copy_moves_only_when_the_leadership_moves_onto_its_holder() {
    let (mut w, helpers, l, _client, _key) = written(Tune::default());
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Spare), Ok(()));
    let (h, _) = holder(l);
    assert!(w.run_until(5_000, |w| applies(w, h)), "no copy: {}", w.describe());
    // The holder leads: the copy goes to the voter `spare_holder` names now.
    let admin = Admin::TransferLeader { group: GROUP, to: nid(h as u64 + 1) };
    w.control(helpers[l], &ToEngine::Admin(admin));
    assert!(w.run_until(10_000, |w| w.serving(h)), "transfer: {}", w.describe());
    let (next, rest) = holder(h);
    assert!(w.run_until(10_000, |w| applies(w, next) && log_only(w, rest)), "copy not moved: {}", w.describe());
}

#[test]
fn a_spare_copy_too_stale_is_given_up_and_built_again_only_from_spare_time() {
    let tune = Tune { follower_give_up_ms: 2_000, ..Tune::default() };
    let (mut w, helpers, l, client, key) = written(tune);
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Spare), Ok(()));
    let (h, _) = holder(l);
    assert!(w.run_until(5_000, |w| applies(w, h)), "no copy: {}", w.describe());
    // Peak load: no spare time, and the copy is stale past the give-up.
    w.no_spare_time = true;
    for n in 2..=4 {
        assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }));
    }
    assert!(w.run_until(5_000, |w| log_only(w, h)), "not given up: {}", w.describe());
    assert_eq!(give_ups(&w, h), (1, 0));
    // Spare time comes back at once, but the wait (twice the give-up age,
    // 4 s) is not over: no copy yet.
    w.no_spare_time = false;
    w.run_until(3_000, |_| false);
    assert!(log_only(&w, h), "built before its wait was over");
    // The wait ends while there is no spare time again: still no copy.
    w.no_spare_time = true;
    w.run_until(20_000, |_| false);
    assert!(log_only(&w, h), "built without spare time");
    // Spare time again: built once, it catches up and stays.
    w.no_spare_time = false;
    assert!(w.run_until(10_000, |w| applies(w, h)), "never rebuilt: {}", w.describe());
    assert_eq!(give_ups(&w, h), (1, 1));
    for n in 5..=10 {
        assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }));
        w.run_until(500, |_| false);
    }
    w.run_until(5_000, |_| false);
    assert!(applies(&w, h), "rebuilt copy given up again: {}", w.describe());
    assert_eq!(give_ups(&w, h), (1, 1));
    let at_h = w.connect_test(h, Listener::Client);
    assert_eq!(history_len(&ask(&mut w, at_h, 1, history(key))), 10);
}

/// Node `i` leads group `g` and serves.
fn leads(w: &World, i: usize, g: GroupId) -> bool {
    w.nodes[i].group_status(g).is_some_and(|s| s.role == Role::Leader && !s.loading)
}

/// The node that keeps group `g`'s spare copy under leader `l`.
fn holder_of(g: GroupId, l: usize) -> usize {
    let copy = plinth_core::config::spare_holder(g, [nid(1), nid(2), nid(3)], nid(l as u64 + 1)).expect("a holder");
    (0..3).find(|i| nid(*i as u64 + 1) == copy).expect("a voter")
}

/// Node `i`'s copy of group `g`: none, behind (loading or catching up), or
/// applied all the leader committed.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Copy {
    None,
    Behind,
    Fresh,
}

fn copy_of(w: &World, i: usize, g: GroupId) -> Copy {
    let commit = (0..3).filter_map(|j| w.nodes[j].group_status(g)).map(|s| s.commit).max();
    match w.nodes[i].group_status(g) {
        Some(s) if s.applies && !s.loading && Some(s.applied) >= commit => Copy::Fresh,
        Some(s) if s.applies => Copy::Behind,
        _ => Copy::None,
    }
}

/// Two spare copies on one node, both given up: once spare time is back
/// one is built again, and the other only when that one is fresh.
#[test]
fn a_node_builds_given_up_copies_again_one_at_a_time() {
    let tune = Tune { follower_give_up_ms: 2_000, ..Tune::default() };
    let (mut w, helpers, l, _client, key) = written(tune);
    let g2 = GroupId(2);
    for hp in &helpers {
        w.control(*hp, &ToEngine::Admin(Admin::CreateGroup { group: g2, voters: vec![nid(1), nid(2), nid(3)], learners: vec![] }));
    }
    assert!(w.run_until(20_000, |w| (0..3).any(|i| leads(w, i, g2))), "group 2 never served: {}", w.describe());
    // One node keeps both copies: each leader moves until `spare_holder`
    // names it (two pairs out of three voters always share one).
    let h = (0..3).find(|h| [GROUP, g2].iter().all(|g| (0..3).any(|x| x != *h && holder_of(*g, x) == *h))).expect("a shared voter");
    let mut lead = [l, (0..3).find(|i| leads(&w, *i, g2)).expect("a leader")];
    for (k, g) in [GROUP, g2].into_iter().enumerate() {
        if holder_of(g, lead[k]) != h {
            let to = (0..3).find(|x| *x != h && holder_of(g, *x) == h).expect("a leader for it");
            w.control(helpers[lead[k]], &ToEngine::Admin(Admin::TransferLeader { group: g, to: nid(to as u64 + 1) }));
            assert!(w.run_until(10_000, |w| leads(w, to, g)), "transfer: {}", w.describe());
            lead[k] = to;
        }
    }
    let key2 = plinth_kvtest::key(8);
    assert_ne!(key2.vshard(), key.vshard());
    w.group = g2;
    activate(&mut w, helpers[lead[1]], key2);
    w.group = GROUP;
    let map: Vec<(VShardId, GroupId, MapEpoch)> =
        (0..VSHARDS as u16).map(|v| (VShardId(v), if VShardId(v) == key2.vshard() { g2 } else { GROUP }, MapEpoch(2))).collect();
    for hp in &helpers {
        w.control(*hp, &ToEngine::Map { dc: DcId(1), epoch: MapEpoch(2), entries: map.clone() });
    }
    for (k, g) in [GROUP, g2].into_iter().enumerate() {
        assert_eq!(set_followers_of(&mut w, helpers[lead[k]], g, FollowerApply::Spare), Ok(()));
    }
    let clients = [w.connect_test(lead[0], Listener::Client), w.connect_test(lead[1], Listener::Client)];
    let both = |w: &World, c: Copy| [GROUP, g2].iter().all(|g| copy_of(w, h, *g) == c);
    assert!(w.run_until(10_000, |w| both(w, Copy::Fresh)), "no copies: {}", w.describe());
    // Peak load: a copy behind holds every rebuild on the node up from the
    // next tick on.
    w.no_spare_time = true;
    assert!(matches!(ask(&mut w, clients[0], 2, send(key, 2)), KvReply::Done { .. }));
    w.run_until(1_100, |_| false);
    assert!(w.nodes[h].copies_behind, "a copy behind does not hold rebuilds");
    // Both copies go stale past the give-up.
    for n in 3..=4 {
        assert!(matches!(ask(&mut w, clients[0], n, send(key, n)), KvReply::Done { .. }));
        assert!(matches!(ask(&mut w, clients[1], n - 1, send(key2, n - 1)), KvReply::Done { .. }));
    }
    assert!(w.run_until(10_000, |w| both(w, Copy::None)), "not given up: {}", w.describe());
    // Spare time is back: never two copies behind at once.
    w.no_spare_time = false;
    let mut two_behind = false;
    assert!(w.run_until(30_000, |w| {
        two_behind |= both(w, Copy::Behind);
        both(w, Copy::Fresh)
    }), "not rebuilt: {}", w.describe());
    assert!(!two_behind, "both copies built at once");
    for g in [GROUP, g2] {
        assert_eq!(w.nodes[h].groups.get(&g).map(|x| x.copy_give_ups()), Some((1, 1)));
    }
}

#[test]
fn a_given_up_copy_is_built_at_once_when_the_group_switches_to_full() {
    let tune = Tune { follower_give_up_ms: 2_000, ..Tune::default() };
    let (mut w, helpers, l, client, key) = written(tune);
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Spare), Ok(()));
    let (h, o) = holder(l);
    assert!(w.run_until(5_000, |w| applies(w, h)), "no copy: {}", w.describe());
    w.no_spare_time = true;
    assert!(matches!(ask(&mut w, client, 2, send(key, 2)), KvReply::Done { .. }));
    assert!(w.run_until(5_000, |w| log_only(w, h)), "not given up: {}", w.describe());
    // In step it needs no spare time: built once its wait is over.
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Full), Ok(()));
    assert!(w.run_until(20_000, |w| applies(w, h) && applies(w, o)), "no copies in step: {}", w.describe());
}

#[test]
fn a_spare_copy_past_the_held_entries_gives_up_instead_of_reading_the_log() {
    let (mut w, helpers, l, client, key) = written(Tune::default());
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Spare), Ok(()));
    let (h, _) = holder(l);
    assert!(w.run_until(5_000, |w| applies(w, h)), "no copy: {}", w.describe());
    // One more write applied while serving: it caught up once.
    assert!(matches!(ask(&mut w, client, 2, send(key, 2)), KvReply::Done { .. }));
    assert!(w.run_until(5_000, |w| applies(w, h)), "behind: {}", w.describe());
    // Raft holds nothing more for it: what comes next is only in the log.
    assert!(w.nodes[h].groups.get_mut(&GROUP).is_some_and(|g| g.set_copy_handed_max(0)));
    w.no_spare_time = true;
    assert!(matches!(ask(&mut w, client, 3, send(key, 3)), KvReply::Done { .. }));
    w.no_spare_time = false;
    assert!(w.run_until(5_000, |w| log_only(w, h)), "read the log back: {}", w.describe());
    assert_eq!(give_ups(&w, h), (1, 0));
}

#[test]
fn a_follower_read_the_leader_never_answers_goes_to_the_leader_in_time() {
    let (mut w, helpers, l, _client, key) = written(Tune::default());
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Full), Ok(()));
    assert!(w.run_until(5_000, |w| followers(l).iter().all(|f| applies(w, *f))), "no copies: {}", w.describe());
    let f = followers(l)[0];
    let at_f = w.connect_test(f, Listener::Client);
    assert_eq!(history_len(&ask(&mut w, at_f, 1, history(key))), 1);
    // The leader is cut off: no read index comes back.
    w.cut = Some(l);
    let start = w.now;
    let r = ask(&mut w, at_f, 2, history(key));
    assert!(not_leader(&r).is_some(), "{r:?}");
    assert!(w.now.since(start) <= 2_000_000_000, "refused after {} ns", w.now.since(start));
}

#[test]
fn modes_switch_both_ways_at_runtime() {
    let (mut w, helpers, l, _client, key) = written(Tune::default());
    let f = followers(l)[1];
    let at_f = w.connect_test(f, Listener::Client);
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Full), Ok(()));
    assert!(w.run_until(5_000, |w| applies(w, f)), "no copy: {}", w.describe());
    assert_eq!(history_len(&ask(&mut w, at_f, 1, history(key))), 1);

    // Off: the copy applies the switch itself and is dropped.
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Off), Ok(()));
    assert!(w.run_until(5_000, |w| log_only(w, f)), "copy kept: {}", w.describe());
    assert!(not_leader(&ask(&mut w, at_f, 2, history(key))).is_some());

    // Spare, then full: built again, then kept as it is.
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Spare), Ok(()));
    assert!(w.run_until(5_000, |w| applies(w, f)), "no copy: {}", w.describe());
    assert_eq!(history_len(&ask(&mut w, at_f, 3, history(key))), 1);
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Full), Ok(()));
    w.no_spare_time = true;
    let client = w.connect_test(l, Listener::Client);
    assert!(matches!(ask(&mut w, client, 9, send(key, 2)), KvReply::Done { .. }));
    assert_eq!(history_len(&ask(&mut w, at_f, 4, history(key))), 2, "full applies without spare time");
}

#[test]
fn a_restarted_follower_builds_its_copy_again_once_the_leader_tells_it() {
    let (mut w, helpers, l, client, key) = written(Tune { slice_ms: 200, snapshot_interval_ms: 500, ..Tune::default() });
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Full), Ok(()));
    let f = followers(l)[0];
    assert!(w.run_until(5_000, |w| applies(w, f)), "no copy: {}", w.describe());
    w.restart(f, config(f as u64 + 1));
    let h = w.connect_test(f, Listener::Control);
    for (j, addr) in w.addrs.clone().into_iter().enumerate() {
        if j != f {
            w.control(h, &ToEngine::PeerAddr { node: nid(j as u64 + 1), addr });
        }
    }
    let all: Vec<(VShardId, GroupId, MapEpoch)> = (0..VSHARDS as u16).map(|v| (VShardId(v), GROUP, MapEpoch(1))).collect();
    w.control(h, &ToEngine::Map { dc: DcId(1), epoch: MapEpoch(1), entries: all });
    assert!(matches!(ask(&mut w, client, 2, send(key, 2)), KvReply::Done { .. }));
    assert!(w.run_until(10_000, |w| applies(w, f)), "no copy after the restart: {}", w.describe());
    let at_f = w.connect_test(f, Listener::Client);
    assert_eq!(history_len(&ask(&mut w, at_f, 1, history(key))), 2);
}

#[test]
fn a_follower_copy_writes_no_snapshot_and_uploads_nothing() {
    let tune = Tune { snapshot_interval_ms: 1_000, ..Tune::default() };
    let (mut w, helpers, l, client, key) = written(tune);
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Full), Ok(()));
    assert!(w.run_until(5_000, |w| followers(l).iter().all(|f| applies(w, *f))), "no copies: {}", w.describe());
    for f in followers(l) {
        w.take_frames(helpers[f]);
    }
    for n in 2..=20 {
        assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }));
        w.run_until(200, |_| false);
    }
    for f in followers(l) {
        let uploads = w.take_frames(helpers[f]).iter().filter(|b| matches!(from_bytes::<FromEngine>(b), Ok(FromEngine::Upload { .. }))).count();
        assert_eq!(uploads, 0, "follower {f} uploaded");
        assert!(applies(&w, f));
    }
    let snaps = w.disks[followers(l)[0]].files.keys().filter(|p| p.starts_with("snap/")).count();
    assert_eq!(snaps, 0, "a follower copy writes no snapshot");
}

#[test]
fn a_spare_copy_too_far_behind_is_dropped_when_a_trim_needs_its_log() {
    let tune = Tune { slice_ms: 200, snapshot_interval_ms: 1_000, follower_lag_bytes: 1, ..Tune::default() };
    let (mut w, helpers, l, client, key) = written(tune);
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Spare), Ok(()));
    let none = Default::default();
    let (f, _) = holder(l);
    assert!(w.run_until(10_000, |w| {
        for (i, h) in helpers.iter().enumerate() {
            serve(w, i, *h, true, &none, l);
        }
        applies(w, f)
    }), "no copy: {}", w.describe());
    w.no_spare_time = true;
    let first = |w: &World, i: usize| w.nodes[i].group_status(GROUP).map_or(0, |s| s.first_index.0);
    let trimmed_from = first(&w, f);
    for n in 2..40 {
        assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }));
        serve(&mut w, l, helpers[l], true, &none, l);
    }
    assert!(w.run_until(30_000, |w| {
        serve(w, l, helpers[l], true, &none, l);
        mirror_snapshots(w, f, helpers[f], l);
        first(w, f) > trimmed_from
    }), "no trim on the follower: {}", w.describe());
    assert!(log_only(&w, f), "the lagging copy was dropped, not the trim held up");
    // A new copy is started after a wait (it loads from the stored chain).
    w.no_spare_time = false;
    assert!(w.run_until(10_000, |w| w.nodes[f].group_status(GROUP).is_some_and(|s| s.applies)), "never rebuilt: {}", w.describe());
}

#[test]
fn followers_of_an_engine_with_evicting_units_keep_the_log_only() {
    let (mut w, helpers, l) = serving_cluster::<plinth_kvtest::KvCache>();
    let r = set_followers(&mut w, helpers[l], FollowerApply::Spare);
    assert!(r.is_err(), "{r:?}");
}

/// Read `key` through `at_f` (a client on a follower), step the world
/// until it is answered, and say whether leader `l` had a ReadIndex round
/// out on the way.
fn read_on_follower_saw_round(w: &mut World, l: usize, at_f: u64, id: u64, key: Key) -> (usize, bool) {
    w.send_test(at_f, &plinth_wire::to_bytes(&crate::cluster_tests::ClientFrame::Request { id, request: history(key) }));
    let mut round = false;
    let mut len = None;
    for _ in 0..100_000 {
        if !w.step() {
            break;
        }
        round |= w.nodes[l].groups.get_mut(&GROUP).and_then(|g| g.leader_mut()).is_some_and(|ld| ld.rounds_out() > 0);
        if let Some(reply) = client_replies(w, at_f).into_iter().find(|(i, _)| *i == id).map(|(_, r)| r) {
            len = Some(history_len(&reply));
            break;
        }
    }
    (len.expect("the follower read was answered"), round)
}

/// A write acknowledged, a follower read that saw it, then a leader read
/// from its lease: the leader read sees the write too, with no round (its
/// read index is the commit index, at or past the follower's).
#[test]
fn a_lease_read_on_the_leader_sees_what_a_follower_read_saw() {
    let (mut w, helpers, l, client, key) = written(Tune { slice_ms: 200, snapshot_interval_ms: 500, ..Tune::default() });
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Full), Ok(()));
    let f = followers(l)[0];
    assert!(w.run_until(5_000, |w| applies(w, f)), "no copy: {}", w.describe());
    let at_f = w.connect_test(f, Listener::Client);
    assert_eq!(history_len(&ask(&mut w, client, 2, history(key))), 1, "renews the lease");
    assert!(matches!(ask(&mut w, client, 3, send(key, 2)), KvReply::Done { .. }), "write not acknowledged");
    assert_eq!(read_on_follower_saw_round(&mut w, l, at_f, 4, key), (2, false), "the follower read saw the write");
    let before = w.nodes[l].groups.get_mut(&GROUP).and_then(|g| g.leader_mut()).map(|ld| ld.rounds_out());
    assert_eq!(before, Some(0));
    assert_eq!(history_len(&ask(&mut w, client, 5, history(key))), 2, "the leader read missed the write");
    let after = w.nodes[l].groups.get_mut(&GROUP).and_then(|g| g.leader_mut()).map(|ld| ld.rounds_out());
    assert_eq!(after, Some(0), "the leader read took a round");
}

#[test]
fn a_follower_read_inside_the_leaders_lease_takes_no_round_and_one_after_it_does() {
    let (mut w, helpers, l, client, key) = written(Tune { slice_ms: 200, snapshot_interval_ms: 500, ..Tune::default() });
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Full), Ok(()));
    let f = followers(l)[0];
    assert!(w.run_until(5_000, |w| applies(w, f)), "no copy: {}", w.describe());
    let at_f = w.connect_test(f, Listener::Client);

    // A read on the leader renews its lease: the follower's read index
    // comes from the lease, with no round.
    assert_eq!(history_len(&ask(&mut w, client, 2, history(key))), 1);
    let lease = w.nodes[l].groups.get_mut(&GROUP).and_then(|g| g.leader_mut()).map(|ld| ld.lease_until());
    assert!(lease.is_some_and(|at| at > w.now), "no lease");
    assert_eq!(read_on_follower_saw_round(&mut w, l, at_f, 3, key), (1, false), "inside the lease");

    // Nobody reads for a while: the lease lapses, and the next follower
    // read waits for a quorum round.
    w.run_until(5_000, |_| false);
    let lease = w.nodes[l].groups.get_mut(&GROUP).and_then(|g| g.leader_mut()).map(|ld| ld.lease_until());
    assert!(lease.is_some_and(|at| at <= w.now), "lease still held");
    assert_eq!(read_on_follower_saw_round(&mut w, l, at_f, 4, key), (1, true), "after the lease");
}

/// A lagging copy holds a trim back: its member still owes that trim after
/// a restart. Forgotten, the log of a leader-to-be starts at its first
/// entry while others trimmed theirs, and a voter that joined empty takes
/// no log like that (simulator seed 21305313: the group stood still for
/// good).
#[test]
fn a_trim_held_back_for_a_copy_is_done_after_a_restart() {
    let tune = Tune { slice_ms: 200, snapshot_interval_ms: 1_000, follower_lag_bytes: 1 << 30, ..Tune::default() };
    let (mut w, helpers, l, client, key) = written(tune);
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Spare), Ok(()));
    let none = Default::default();
    let (f, _) = holder(l);
    assert!(w.run_until(5_000, |w| applies(w, f)), "no copy: {}", w.describe());
    w.no_spare_time = true;
    let first = |w: &World, i: usize| w.nodes[i].group_status(GROUP).map_or(0, |s| s.first_index.0);
    for n in 2..40 {
        assert!(matches!(ask(&mut w, client, n, send(key, n)), KvReply::Done { .. }));
        serve(&mut w, l, helpers[l], true, &none, l);
    }
    assert!(w.run_until(30_000, |w| {
        serve(w, l, helpers[l], true, &none, l);
        first(w, l) > 1
    }), "the leader never trimmed: {}", w.describe());
    w.run_until(1_000, |_| false);
    assert_eq!(first(&w, f), 1, "the copy holds the trim back");
    let trimmed = first(&w, l);
    // No later trim helps: the leader's helper is silent from here on.
    // Its own helper is too: the trim waits a minute for the snapshot.
    restart_member(&mut w, f);
    assert!(w.run_until(70_000, |w| first(w, f) >= trimmed), "the trim is forgotten: {}", w.describe());
}

/// `Node::map_changed` must update a follower copy's `map_epoch` and `owned`
/// set on both `ToEngine::Map` and `ToEngine::MapChanges`, so reads on an
/// inactive vshard report the current `map_epoch` and `state.sh.owned` tracks
/// vshard moves.
#[test]
fn follower_copy_updates_map_epoch_and_owned_on_map_changes() {
    let (mut w, helpers, l, _client, active) = written(Tune::default());
    assert_eq!(set_followers(&mut w, helpers[l], FollowerApply::Full), Ok(()));
    let f = followers(l)[0];
    assert!(w.run_until(5_000, |w| applies(w, f)), "no copy: {}", w.describe());

    let mut other_keys = (0..1_000).map(key).filter(|k| k.vshard() != active.vshard());
    let k_stay = other_keys.next().expect("stay vshard");
    let k_move = other_keys.find(|k| k.vshard() != k_stay.vshard()).expect("move vshard");
    let other_group = GroupId(2);
    let at_f = w.connect_test(f, Listener::Client);

    // Full map at epoch 2 moves `k_move`'s vshard away from `GROUP` while
    // keeping `k_stay`'s vshard mapped to `GROUP` (still inactive in state).
    let entries_2: Vec<(VShardId, GroupId, MapEpoch)> = (0..VSHARDS as u16)
        .map(|v| {
            let vs = VShardId(v);
            let g = if vs == k_move.vshard() { other_group } else { GROUP };
            (vs, g, MapEpoch(2))
        })
        .collect();
    w.control(helpers[f], &ToEngine::Map { dc: DcId(1), epoch: MapEpoch(2), entries: entries_2 });
    assert!(w.quiesce());

    assert_eq!(
        ask(&mut w, at_f, 1, history(k_stay)),
        KvReply::Err(CoreError::Moved { epoch: MapEpoch(2) }),
        "follower copy must report updated map_epoch after ToEngine::Map"
    );
    let st = w.nodes[f].groups.get(&GROUP).and_then(|g| g.follower_side()).expect("follower copy").state();
    assert_eq!(st.sh.map_epoch, MapEpoch(2));
    assert!(!st.sh.owned.contains(&k_move.vshard()), "vshard moved out must leave follower owned set");

    // Incremental map change at epoch 3 moves `k_move`'s vshard back to `GROUP`.
    w.control(helpers[f], &ToEngine::MapChanges { dc: DcId(1), epoch: MapEpoch(3), entries: vec![(k_move.vshard(), GROUP, MapEpoch(3))] });
    assert!(w.quiesce());

    assert_eq!(
        ask(&mut w, at_f, 2, history(k_move)),
        KvReply::Err(CoreError::Moved { epoch: MapEpoch(3) }),
        "follower copy must report updated map_epoch after ToEngine::MapChanges"
    );
    let st = w.nodes[f].groups.get(&GROUP).and_then(|g| g.follower_side()).expect("follower copy").state();
    assert_eq!(st.sh.map_epoch, MapEpoch(3));
    assert!(st.sh.owned.contains(&k_move.vshard()), "vshard moved in must enter follower owned set");
}
