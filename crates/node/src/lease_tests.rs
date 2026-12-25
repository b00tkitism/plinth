//! Answers against leader changes, on a network the test decides frame by
//! frame (`Net`): what a node answers after another leader acknowledged a
//! write must not come from before it.

use crate::cluster_tests::{ask, history, leased_cluster, leased_cluster_of, send, ClientFrame, Request, WorldOf};
use crate::follower_tests::set_followers_of;
use crate::framing::raft_in_place;
use crate::testkit::*;
use plinth_core::config::FollowerApply;
use plinth_core::io::{tag, Input, Listener};
use plinth_core::{Key, Mono};
use plinth_kvtest::{Early, KvMode, KvReply, KvRequest};
use plinth_wire::{frame_into, to_bytes, FrameReader};
use prost::Message as _;
use raft::eraftpb::{Message as RaftMessage, MessageType};
use raft::StateRole;
use std::cell::Cell;

/// What the network does with one frame between two nodes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fate {
    Pass,
    Drop,
    Hold,
}

/// The network between the nodes: `fate` decides every frame by its sender,
/// its receiver and its raft message, if it is one. Held frames keep the
/// order they were sent in (a stalled link is still first in, first out).
struct Net<F: FnMut(usize, usize, Option<&RaftMessage>) -> Fate> {
    fate: F,
    held: Vec<(usize, Input)>,
}

impl<F: FnMut(usize, usize, Option<&RaftMessage>) -> Fate> Net<F> {
    fn new(fate: F) -> Self {
        Self { fate, held: Vec::new() }
    }

    /// `World::step`, with the frames it would deliver given to `fate` first.
    fn step<M: KvMode>(&mut self, w: &mut WorldOf<M>) -> bool {
        let link = match w.queue.front() {
            Some((to, Input::Received { conn, .. })) => match w.links.get(&(*to, conn.0)) {
                Some(End::Node(from, _)) => Some((*from, *to, *conn)),
                _ => None,
            },
            _ => None,
        };
        let Some((from, to, conn)) = link else { return w.step() };
        let Some((_, Input::Received { data, .. })) = w.queue.pop_front() else { return false };
        let mut frames = FrameReader::new(usize::MAX);
        frames.push(&data);
        let (mut pass, mut hold) = (Vec::new(), Vec::new());
        while let Ok(Some(f)) = frames.next_frame() {
            let msg = raft_in_place(&f).and_then(|(_, m)| RaftMessage::decode(m).ok());
            match (self.fate)(from, to, msg.as_ref()) {
                Fate::Pass => frame_into(&f, &mut pass),
                Fate::Hold => frame_into(&f, &mut hold),
                Fate::Drop => {}
            }
        }
        if !hold.is_empty() {
            self.held.push((to, Input::Received { conn, data: hold }));
        }
        if pass.is_empty() {
            return true;
        }
        w.queue.push_front((to, Input::Received { conn, data: pass }));
        w.step()
    }

    /// Run until `done` or for `ms`.
    fn run<M: KvMode>(&mut self, w: &mut WorldOf<M>, ms: u64, mut done: impl FnMut(&mut WorldOf<M>) -> bool) -> bool {
        let deadline = w.now.plus_ms(ms);
        while !done(w) {
            if w.now > deadline || !self.step(w) {
                return false;
            }
        }
        true
    }

    /// Deliver the frames held, as they are.
    fn release<M: KvMode>(&mut self, w: &mut WorldOf<M>) {
        for frame in std::mem::take(&mut self.held) {
            w.queue.push_front(frame);
            w.step();
        }
    }

    /// Send a request on `client` and wait for its reply.
    fn ask<M: KvMode>(&mut self, w: &mut WorldOf<M>, client: u64, id: u64, request: Request) -> KvReply {
        w.send_test(client, &to_bytes(&ClientFrame::Request { id, request }));
        let mut got = None;
        assert!(self.run(w, 5_000, |w| {
            got = client_replies(w, client).into_iter().find(|(i, _)| *i == id).map(|(_, r)| r).or(got.take());
            got.is_some()
        }), "no reply to {id}: {}", w.describe());
        got.expect("a reply")
    }

    /// Read `key` on the leader every 25 ms, which keeps its lease, until
    /// node `i` has at most `ticks` left before it campaigns.
    fn read_until_campaign<M: KvMode>(&mut self, w: &mut WorldOf<M>, client: u64, key: Key, i: usize, ticks: usize) {
        while raft_at(w, i).randomized_election_timeout() > raft_at(w, i).election_elapsed + ticks {
            w.send_test(client, &to_bytes(&ClientFrame::Request { id: 0, request: history(key) }));
            self.run(w, 25, |_| false);
        }
        client_replies(w, client);
    }

    /// Wait for a leader other than `a` and have it acknowledge version 2
    /// of `key`.
    fn version_2_elsewhere<M: KvMode>(&mut self, w: &mut WorldOf<M>, a: usize, key: Key) {
        let new = |w: &WorldOf<M>| (0..3).find(|i| *i != a && w.serving(*i));
        assert!(self.run(w, 5_000, |w| new(w).is_some()), "no new leader: {}", w.describe());
        let writer = w.connect_test(new(w).expect("a leader"), Listener::Client);
        assert_eq!(self.ask(w, writer, 1, send(key, 2)), KvReply::Done { version: 2 });
    }
}

/// Node `i`'s raft.
fn raft_at<M: KvMode>(w: &WorldOf<M>, i: usize) -> &raft::Raft<plinth_log::RaftLog> {
    w.nodes[i].groups.get(&w.group).and_then(|g| g.raft()).expect("raft runs")
}

/// When node `i`'s read lease ends.
fn lease_end<M: KvMode>(w: &mut WorldOf<M>, i: usize) -> Mono {
    w.nodes[i].groups.get_mut(&GROUP).and_then(|g| g.leader_mut()).map_or(Mono(0), |l| l.lease_until())
}

/// True if `r` says what was true before version 2.
fn old(r: &KvReply) -> bool {
    matches!(r, KvReply::Value { version: 1, .. } | KvReply::Conflict { version: 1 })
}

/// A follower that answered the leader's heartbeat helps no other member
/// win before the lease that answer gives is over, whatever else arrives.
/// The leader A is cut off for a while; V becomes a candidate of the next
/// term; N asks V for a pre-vote and V refuses, naming that term; V's link
/// to N stalls. A reaches N again, N follows it and its answers renew A's
/// lease. Then A is cut off for good and V's frames reach N: raft takes the
/// refusal's higher term and forgets its leader, and must not vote for V.
#[test]
fn a_late_refusal_does_not_end_a_followers_promise_to_the_leader() {
    let (mut w, _helpers, a, client, key) = leased_cluster();
    // Soon after a quorum check: A leads on for a while without the others.
    assert!(w.run_until(1_000, |w| raft_at(w, a).election_elapsed == 4), "{}", w.describe());
    let term = raft_at(&w, a).term;
    let (candidate, stalled, refused, reaches_n) = (Cell::new(None), Cell::new(true), Cell::new(false), Cell::new(false));
    let mut net = Net::new(|from, to, m| {
        let kind = m.map(|m| m.get_msg_type());
        if from != a && candidate.get().is_none() && kind == Some(MessageType::MsgRequestVote) {
            candidate.set(Some(from));
        }
        let v = candidate.get();
        if from == a || to == a {
            return if reaches_n.get() && Some(from) != v && Some(to) != v { Fate::Pass } else { Fate::Drop };
        }
        if Some(from) == v && stalled.get() {
            refused.set(refused.get() || kind == Some(MessageType::MsgRequestPreVoteResponse) && m.is_some_and(|m| m.reject));
            return Fate::Hold;
        }
        Fate::Pass
    });
    assert!(net.run(&mut w, 1_000, |_| refused.get()), "no refused pre-vote: {}", w.describe());
    let v = candidate.get().expect("a candidate");
    let n = 3 - a - v;
    assert_eq!((raft_at(&w, v).state, raft_at(&w, v).term, raft_at(&w, a).state), (StateRole::Candidate, term + 1, StateRole::Leader));
    // N follows A again, until just before V campaigns once more.
    reaches_n.set(true);
    net.read_until_campaign(&mut w, client, key, v, 2);
    assert_eq!((raft_at(&w, n).term, raft_at(&w, n).leader_id), (term, raft_at(&w, a).id), "N follows A");
    assert!(lease_end(&mut w, a) > w.now, "no lease");
    // A is cut off, and V's frames arrive.
    reaches_n.set(false);
    stalled.set(false);
    net.release(&mut w);
    net.version_2_elsewhere(&mut w, a, key);
    let got = net.ask(&mut w, client, 10, history(key));
    assert!(!old(&got), "stale read: {got:?}");
}

/// A put that needs version 2: `Early` answers it without the log while its
/// state has another one.
fn put_on_2(key: Key) -> Request {
    KvRequest::Put { key, value: 3, if_version: Some(2) }
}

/// Send on `client` a read, and a put that needs version 2.
fn ask_both<M: KvMode>(w: &mut WorldOf<M>, client: u64, key: Key) {
    for (id, request) in [(100, history(key)), (101, put_on_2(key))] {
        w.send_test(client, &to_bytes(&ClientFrame::Request { id, request }));
    }
}

/// Wait for both answers; none may say what was true before version 2.
fn assert_none_old<M: KvMode>(w: &mut WorldOf<M>, client: u64, when: &str) {
    let mut got = Vec::new();
    assert!(w.run_until(5_000, |w| {
        got.extend(client_replies(w, client));
        got.len() >= 2
    }), "{when}: no replies ({got:?}): {}", w.describe());
    assert!(!got.iter().any(|(_, r)| old(r)), "{when}: clients saw version 2, then the leader answered {got:?}");
}

/// A leader cut off from its peers, but not from its client, answers
/// nothing from its state once another leader may have changed it: no read,
/// and no write its engine answers without the log.
#[test]
fn a_cut_off_leader_answers_nothing_from_its_old_state() {
    // Where the cut falls between two of the leader's quorum checks.
    for elapsed in 0..12 {
        let (mut w, _helpers, a, client, key) = leased_cluster_of::<Early>();
        assert!(w.run_until(1_000, |w| raft_at(w, a).election_elapsed == elapsed), "{}", w.describe());
        w.cut = Some(a);
        Net::new(|_, _, _| Fate::Pass).version_2_elsewhere(&mut w, a, key);
        ask_both(&mut w, client, key);
        assert_none_old(&mut w, client, &format!("cut off {elapsed} ticks after a quorum check"));
    }
}

/// The same for a leader whose process was paused while another one took
/// over: it handles what waited in its sockets before its timers, some of
/// it before it hears the new leader.
#[test]
fn a_leader_back_from_a_pause_answers_nothing_from_its_old_state() {
    for clients_first in [true, false] {
        let (mut w, _helpers, a, client, key) = leased_cluster_of::<Early>();
        w.frozen = Some(a);
        Net::new(|_, _, _| Fate::Pass).version_2_elsewhere(&mut w, a, key);
        ask_both(&mut w, client, key);
        w.run_until(5, |_| false);
        w.held.sort_by_key(|(_, input)| match input {
            Input::Timer { .. } => 2,
            Input::Received { conn, .. } if clients_first == matches!(w.links.get(&(a, conn.0)), Some(End::Test(_))) => 0,
            _ => 1,
        });
        w.thaw();
        assert_none_old(&mut w, client, &format!("clients first: {clients_first}"));
    }
}

/// Run for `ms`, node `i`'s log writes ending only in `late`: a slow disk.
fn run_slow_log<M: KvMode>(w: &mut WorldOf<M>, i: usize, late: &mut Vec<(usize, Input)>, ms: u64) {
    run_slow(w, i, late, ms, |input| matches!(input, Input::Synced { token, .. } if token.tag == tag::LOG));
}

/// Run for `ms`, the inputs of node `i` that `slow` picks waiting in `late`.
fn run_slow<M: KvMode>(w: &mut WorldOf<M>, i: usize, late: &mut Vec<(usize, Input)>, ms: u64, slow: impl Fn(&Input) -> bool) {
    let until = w.now.plus_ms(ms);
    loop {
        match w.queue.front() {
            Some((at, input)) if *at == i && slow(input) => late.extend(w.queue.pop_front()),
            None if w.timers.first_key_value().is_none_or(|((at, _), _)| *at > until) => break,
            _ => {
                w.step();
            }
        }
    }
    w.now = until;
}

/// A leader applies what its own log holds, so while its disk is slower
/// than its followers' they serve entries it has not applied: its answers
/// must not come from before those. Without follower copies nobody saw
/// them, and the leader answers at once.
#[test]
fn a_leader_with_a_slow_log_answers_nothing_older_than_its_followers_serve() {
    for copies in [true, false] {
        let (mut w, helpers, a, client, key) = leased_cluster_of::<Early>();
        let f = (a + 1) % 3;
        if copies {
            assert_eq!(set_followers_of(&mut w, helpers[a], GROUP, FollowerApply::Full), Ok(()));
            assert!(w.run_until(5_000, |w| w.nodes[f].group_status(GROUP).is_some_and(|s| s.applies && s.applied == s.commit)), "{}", w.describe());
        }
        let (writer, at_f) = (w.connect_test(a, Listener::Client), w.connect_test(f, Listener::Client));
        // Version 2 is committed without the leader's disk.
        let mut late = Vec::new();
        w.send_test(writer, &to_bytes(&ClientFrame::Request { id: 1, request: send(key, 2) }));
        run_slow_log(&mut w, a, &mut late, 2);
        if copies {
            // The read index tells the follower that it is.
            w.send_test(at_f, &to_bytes(&ClientFrame::Request { id: 2, request: history(key) }));
            run_slow_log(&mut w, a, &mut late, 2);
            let seen = client_replies(&mut w, at_f);
            assert!(matches!(seen[..], [(2, KvReply::Value { version: 2, .. })]), "the follower does not serve version 2: {seen:?}: {}", w.describe());
        }
        ask_both(&mut w, client, key);
        run_slow_log(&mut w, a, &mut late, 2);
        assert!(client_replies(&mut w, writer).is_empty(), "the leader applied version 2");
        if copies {
            w.queue.extend(late);
            assert_none_old(&mut w, client, "slow log");
        } else {
            assert_eq!(client_replies(&mut w, client), vec![(101, KvReply::Conflict { version: 1 })]);
            w.queue.extend(late);
        }
        // Its log catches up, and it takes the put.
        assert!(w.run_until(1_000, |w| !client_replies(w, writer).is_empty()), "{}", w.describe());
        assert_eq!(ask(&mut w, client, 102, put_on_2(key)), KvReply::Done { version: 3 });
    }
}

/// Run for `ms`, every log sync of a node ending `late_ms(node, group)` late.
/// `each_tick` runs whenever the clock moved.
pub(crate) fn run_slow_disks<M: KvMode>(w: &mut WorldOf<M>, late_ms: impl Fn(usize, u64) -> u64, ms: u64, mut each_tick: impl FnMut(&mut WorldOf<M>)) {
    let (until, mut seen) = (w.now.plus_ms(ms), w.now);
    let mut late: Vec<(Mono, usize, Input)> = Vec::new();
    while w.now < until {
        if w.now > seen {
            seen = w.now;
            each_tick(w);
        }
        if let Some(at) = late.iter().position(|(end, ..)| *end <= w.now) {
            let (_, i, input) = late.remove(at);
            w.queue.push_front((i, input));
            w.step();
        } else {
            let wait = match w.queue.front() {
                Some((i, Input::Synced { token, .. })) if token.tag == tag::LOG => late_ms(*i, token.group),
                _ => 0,
            };
            match w.queue.pop_front_if(|_| wait > 0) {
                Some((i, input)) => late.push((w.now.plus_ms(wait), i, input)),
                None => _ = w.step(),
            }
        }
    }
    w.queue.extend(late.into_iter().map(|(_, i, input)| (i, input)));
}

/// The term of the group, as the nodes know it.
fn term<M: KvMode>(w: &WorldOf<M>) -> u64 {
    w.nodes.iter().filter_map(|n| n.group_status(GROUP)).map(|s| s.term).max().unwrap_or(0)
}

/// The others commit what a leader proposes, but it applies only what its
/// own log holds: one whose disk hangs hands over, and gets no group back
/// before that disk is well again for a while.
#[test]
fn a_leader_whose_disk_hangs_hands_over() {
    use plinth_core::control::{Admin, ToEngine};
    let (mut w, helpers, a, client, key) = leased_cluster_of::<Early>();
    w.send_test(client, &to_bytes(&ClientFrame::Request { id: 5, request: send(key, 2) }));
    let mut late = Vec::new();
    run_slow_log(&mut w, a, &mut late, 5_000);
    let b = w.leader().expect("one leads");
    assert_ne!(b, a, "it still leads: {}", w.describe());
    let at_b = w.connect_test(b, Listener::Client);
    w.send_test(at_b, &to_bytes(&ClientFrame::Request { id: 6, request: send(key, 3) }));
    run_slow_log(&mut w, a, &mut late, 1_000);
    let done = client_replies(&mut w, at_b);
    assert!(matches!(done[..], [(6, KvReply::Done { .. })]), "{done:?}");

    // The planner evens the leaders out by their number.
    let back = Admin::TransferLeader { group: GROUP, to: nid(a as u64 + 1) };
    let hand_back = |w: &mut WorldOf<Early>| {
        w.control(helpers[b], &ToEngine::Admin(back.clone()));
        w.run_until(100, |_| false);
        format!("{:?}", admin_results(w, helpers[b]))
    };
    w.queue.extend(late);
    w.run_until(1_000, |_| false);
    let answer = hand_back(&mut w);
    assert!(answer.contains(&format!("the disk of node {} is slow", nid(a as u64 + 1).0)), "{answer}");
    w.run_until(60_000, |_| false);
    let answer = hand_back(&mut w);
    assert!(answer.contains("Ok"), "{answer}");
    assert!(w.run_until(1_000, |w| w.serving(a)), "{}", w.describe());
}

/// With every disk slow a hand-over helps nobody: the group stays where it
/// is, or it would go round.
#[test]
fn a_group_is_not_passed_round_when_every_disk_is_slow() {
    let (mut w, _, a, client, key) = leased_cluster_of::<Early>();
    let before = term(&w);
    let mut id = 100;
    run_slow_disks(&mut w, |i, _| if i == a { 4_000 } else { 2_500 }, 60_000, |w| {
        id += 1;
        let to = w.leader().filter(|l| *l != a).map_or(client, |l| w.connect_test(l, Listener::Client));
        w.send_test(to, &to_bytes(&ClientFrame::Request { id, request: send(key, id) }));
    });
    assert_eq!((w.leader(), term(&w)), (Some(a), before), "{}", w.describe());
}

/// The helper of one engine is gone, or reaches etcd or S3 no more: the engine
/// led on, with the members and the map of that moment, and no snapshot of its
/// groups was stored. Now it hands over to one whose helper is in touch, and
/// gets no leadership back until its own is too. With etcd or S3 away for all
/// the groups stay where they are.
#[test]
fn an_engine_whose_helper_is_out_of_touch_leads_no_more() {
    use crate::space::UNFIT_LEAVES_MS;
    use plinth_core::control::{Admin, ToEngine};
    let (mut w, helpers, a, _, _) = leased_cluster_of::<Early>();
    let pass = |w: &mut WorldOf<Early>, ms: u64, in_touch: &dyn Fn(usize) -> bool| {
        for _ in 0..ms / 5_000 {
            // What their helpers were sent meanwhile is not read here.
            helpers.iter().enumerate().filter(|(i, _)| in_touch(*i)).for_each(|(_, h)| w.control(*h, &ToEngine::InTouch));
            w.run_until(5_000, |_| false);
        }
    };
    let before = term(&w);
    // Each notices at another moment.
    pass(&mut w, 60_000, &|i| i != a);
    pass(&mut w, 2 * UNFIT_LEAVES_MS, &|_| false);
    assert_eq!((w.leader(), term(&w)), (Some(a), before), "nobody is better: {}", w.describe());
    pass(&mut w, UNFIT_LEAVES_MS, &|_| true);
    pass(&mut w, UNFIT_LEAVES_MS - 30_000, &|i| i != a);
    assert_eq!((w.leader(), term(&w)), (Some(a), before), "a helper may be started again");
    pass(&mut w, 60_000, &|i| i != a);
    let to = w.leader().expect("a leader");
    assert!(to != a, "{}", w.describe());
    let back = |w: &mut WorldOf<Early>| {
        let to_a = Admin::TransferLeader { group: GROUP, to: w.nodes[a].cfg.node };
        w.control(helpers[to], &ToEngine::Admin(to_a));
        w.run_until(100, |_| false);
        format!("{:?}", admin_results(w, helpers[to]))
    };
    let answer = back(&mut w);
    assert!(answer.contains("out of touch"), "{answer}");
    pass(&mut w, 10_000, &|_| true);
    let answer = back(&mut w);
    assert!(answer.contains("Ok"), "{answer}");
}

/// A leader's process stands still for a moment while a write is under way:
/// that time says nothing of its disk.
#[test]
fn a_leader_that_stood_still_keeps_its_group() {
    let (mut w, _, a, client, key) = leased_cluster_of::<Early>();
    let before = term(&w);
    w.send_test(client, &to_bytes(&ClientFrame::Request { id: 5, request: send(key, 2) }));
    let mut late = Vec::new();
    run_slow_log(&mut w, a, &mut late, 100);
    assert!(!late.is_empty());
    // Everybody does: nobody misses it. Its timer fires before the sync ends.
    w.now = w.now.plus_ms(30_000);
    run_slow_log(&mut w, a, &mut late, 100);
    w.queue.extend(late);
    assert!(w.run_until(1_000, |w| !client_replies(w, client).is_empty()));
    assert_eq!((w.leader(), term(&w)), (Some(a), before), "{}", w.describe());
}

/// The last read replica of a group is removed while the leader has not
/// applied a write that the replica served (it reads the entry back from
/// its log): the leader's answers still must not come from before it.
#[test]
fn a_leader_answers_nothing_older_than_its_removed_replica_served() {
    use plinth_core::control::{Admin, ToEngine};
    // Every entry the leader applies is read back from its log.
    let tune = plinth_core::config::Tune { log_ram_bytes: 0, ..Default::default() };
    let (mut w, helpers, a, client, key) = crate::replica_tests::replicated_of::<Early>(tune, true);
    w.nodes[a].groups.get_mut(&GROUP).and_then(|g| g.leader_mut()).expect("a leader").set_handed_max(0);
    let (writer, at_r) = (w.connect_test(a, Listener::Client), w.connect_test(3, Listener::Client));
    let mut late = Vec::new();
    let mut run = |w: &mut WorldOf<Early>| run_slow(w, a, &mut late, 5, |input| matches!(input, Input::Read { token, .. } if token.tag == tag::LOG));
    w.send_test(writer, &to_bytes(&ClientFrame::Request { id: 1, request: send(key, 2) }));
    run(&mut w);
    w.send_test(at_r, &to_bytes(&ClientFrame::Request { id: 2, request: history(key) }));
    run(&mut w);
    let seen = client_replies(&mut w, at_r);
    assert!(matches!(seen[..], [(2, KvReply::Value { version: 2, .. })]), "the replica does not serve version 2: {seen:?}: {}", w.describe());
    let voters = vec![nid(1), nid(2), nid(3)];
    w.control(helpers[a], &ToEngine::Admin(Admin::ChangeMembers { group: GROUP, voters, learners: vec![] }));
    run(&mut w);
    assert!(raft_at(&w, a).prs().conf().learners().is_empty(), "not removed: {}", w.describe());
    ask_both(&mut w, client, key);
    run(&mut w);
    assert!(client_replies(&mut w, writer).is_empty(), "the leader applied version 2");
    w.queue.extend(late);
    assert_none_old(&mut w, client, "replica removed");
}

/// While the leader's disk is slow, its followers apply the switch to `Off`
/// first and end their copies, and the leader still tells them the old
/// setting every second: they build copies again. Those end once the leader
/// applied the switch; kept, they would apply every entry for nothing and
/// serve writes the leader does not know they show.
#[test]
fn a_copy_built_again_after_the_switch_off_ends_once_the_leader_applied_it() {
    use plinth_core::control::{Admin, ToEngine};
    let (mut w, helpers, a, client, key) = leased_cluster_of::<Early>();
    let f = (a + 1) % 3;
    let copy = |w: &WorldOf<Early>| w.nodes[f].group_status(GROUP).is_some_and(|s| s.applies);
    assert_eq!(set_followers_of(&mut w, helpers[a], GROUP, FollowerApply::Full), Ok(()));
    assert!(w.run_until(5_000, |w| copy(w)), "no copy: {}", w.describe());
    let mut late = Vec::new();
    w.control(helpers[a], &ToEngine::Admin(Admin::SetFollowers { group: GROUP, mode: FollowerApply::Off }));
    let mut ended = false;
    for _ in 0..300 {
        run_slow_log(&mut w, a, &mut late, 5);
        ended |= !copy(&w);
    }
    assert!(ended && copy(&w), "ended {ended}, built again {}: {}", copy(&w), w.describe());
    // The leader's log catches up, and it applies the switch.
    w.queue.extend(std::mem::take(&mut late));
    w.run_until(100, |_| false);
    assert!(!copy(&w), "a copy with the setting off: {}", w.describe());
    // Long after that stall (writes are refused for a while), with a read
    // lease, its disk is slow again: nobody but it can show version 2.
    w.run_until(60_000, |_| false);
    assert!(matches!(ask(&mut w, client, 2, history(key)), KvReply::Value { version: 1, .. }));
    let (writer, at_f) = (w.connect_test(a, Listener::Client), w.connect_test(f, Listener::Client));
    w.send_test(writer, &to_bytes(&ClientFrame::Request { id: 1, request: send(key, 2) }));
    run_slow_log(&mut w, a, &mut late, 2);
    w.send_test(at_f, &to_bytes(&ClientFrame::Request { id: 2, request: history(key) }));
    ask_both(&mut w, client, key);
    run_slow_log(&mut w, a, &mut late, 2);
    let seen = client_replies(&mut w, at_f);
    assert!(matches!(seen[..], [(2, KvReply::Err(plinth_core::engine::CoreError::NotLeader { .. }))]), "{seen:?}");
    assert_eq!(client_replies(&mut w, client), vec![(101, KvReply::Conflict { version: 1 })]);
}

/// The leader of a group in a DC changes from one member straight to
/// another at a follower that waits for the old leader's read index: the
/// read goes on at once, to the new leader's node.
#[test]
fn a_read_waiting_on_an_old_leaders_index_goes_to_the_new_leader_at_once() {
    use crate::cluster_tests::{activate, dc_serving_cluster, history_len};
    use plinth_core::control::{Admin, ToEngine};
    let (mut w, helpers, l) = dc_serving_cluster();
    let key = plinth_kvtest::key(61);
    activate(&mut w, helpers[l], key);
    let client = w.connect_test(l, Listener::Client);
    assert!(matches!(ask(&mut w, client, 1, send(key, 1)), KvReply::Done { .. }));
    assert_eq!(set_followers_of(&mut w, helpers[l], DC_GROUP, FollowerApply::Full), Ok(()));
    let (f, o) = ((l + 1) % 3, (l + 2) % 3);
    let at_f = w.connect_test(f, Listener::Client);
    assert!(w.run_until(5_000, |w| w.nodes[f].group_status(DC_GROUP).is_some_and(|s| s.applies)), "no copy: {}", w.describe());
    w.run_until(1_000, |_| false);
    assert_eq!(history_len(&ask(&mut w, at_f, 1, history(key))), 1, "the follower serves");
    // The old leader's answers and the new one's vote request do not reach
    // the follower: it learns the new leader from its first append.
    let mut net = Net::new(|from, to, m| {
        let vote = m.is_some_and(|m| m.get_msg_type() == MessageType::MsgRequestVote);
        if to == f && (from == l || (from == o && vote)) { Fate::Drop } else { Fate::Pass }
    });
    let term = w.nodes[f].group_status(DC_GROUP).expect("status").term;
    w.send_test(at_f, &to_bytes(&ClientFrame::Request { id: 2, request: history(key) }));
    let to = nid(o as u64 + 1);
    w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: DC_GROUP, to }));
    assert!(net.run(&mut w, 5_000, |w| w.nodes[f].group_status(DC_GROUP).is_some_and(|s| s.term > term)), "{}", w.describe());
    let mut got = Vec::new();
    net.run(&mut w, 5, |w| {
        got.extend(client_replies(w, at_f));
        !got.is_empty()
    });
    assert_eq!(got, vec![(2, KvReply::Err(plinth_core::engine::CoreError::NotLeader { hint: Some(to) }))]);
}

/// Node `i`'s raft, to set when it campaigns.
fn raft_mut<M: KvMode>(w: &mut WorldOf<M>, i: usize) -> &mut raft::Raft<plinth_log::RaftLog> {
    let group = w.group;
    w.nodes[i].groups.get_mut(&group).and_then(|g| g.raft_mut()).expect("raft runs")
}

/// The end of node `i`'s log.
fn log_end<M: KvMode>(w: &WorldOf<M>, i: usize) -> u64 {
    raft_at(w, i).raft_log.last_index()
}

/// `leased_cluster`, idle: every log ends at the same entry, so that any
/// member may be elected.
fn level_cluster() -> (crate::cluster_tests::World, usize, u64, Key) {
    let (mut w, _helpers, a, client, key) = leased_cluster();
    w.run_until(500, |_| false);
    assert!((0..3).all(|i| log_end(&w, i) == log_end(&w, a)), "{}", w.describe());
    (w, a, client, key)
}

/// A member that restarts right after it answered the leader keeps its
/// promise: it votes for nobody until the lease that answer gives is over.
#[test]
fn a_member_restarted_after_it_answered_the_leader_keeps_its_promise() {
    let (mut w, a, client, key) = level_cluster();
    let (v, n) = ((a + 1) % 3, (a + 2) % 3);
    // V cannot reach the leader, N answers it.
    let alone = Cell::new(false);
    let mut net = Net::new(|from, to, _| {
        let with_a = from == a || to == a;
        if with_a && (alone.get() || from == v || to == v) { Fate::Drop } else { Fate::Pass }
    });
    raft_mut(&mut w, v).set_randomized_election_timeout(20);
    while raft_at(&w, v).election_elapsed < 9 || lease_end(&mut w, a) < w.now.plus_ms(120) {
        w.send_test(client, &to_bytes(&ClientFrame::Request { id: 0, request: history(key) }));
        net.run(&mut w, 1, |_| false);
    }
    client_replies(&mut w, client);
    // N answered just now. V campaigns in three ticks.
    let soon = raft_at(&w, v).election_elapsed + 3;
    raft_mut(&mut w, v).set_randomized_election_timeout(soon);
    assert_eq!(log_end(&w, v), log_end(&w, n), "N may vote for V");
    alone.set(true);
    crate::cluster_tests::restart_member(&mut w, n);
    net.version_2_elsewhere(&mut w, a, key);
    let got = net.ask(&mut w, client, 10, history(key));
    assert!(!old(&got), "stale read: {got:?}");
}

/// A member that reaches the other follower but not the leader does not
/// unseat it: the other one hears its leader and votes for nobody.
#[test]
fn a_member_cut_off_from_the_leader_alone_does_not_unseat_it() {
    let (mut w, a, client, key) = level_cluster();
    let (v, n) = ((a + 1) % 3, (a + 2) % 3);
    let term = raft_at(&w, a).term;
    let mut net = Net::new(|from, to, _| if (from, to) == (a, v) || (from, to) == (v, a) { Fate::Drop } else { Fate::Pass });
    for id in 10..90 {
        let got = net.ask(&mut w, client, id, history(key));
        assert!(old(&got), "{got:?}: {}", w.describe());
        net.run(&mut w, 25, |_| false);
    }
    assert_eq!((raft_at(&w, a).state, raft_at(&w, a).term), (StateRole::Leader, term));
    assert_eq!(log_end(&w, v), log_end(&w, n), "N might have voted for V");
}

/// A leadership transfer that was given up ends lease reads for the whole
/// term: its order to campaign may still arrive, and the transferee is then
/// elected past the others' promise.
#[test]
fn a_transfer_given_up_ends_lease_reads_for_the_term() {
    let (mut w, helpers, a, client, key) = leased_cluster();
    // The transferee: the one that waits longer before it campaigns itself.
    let (x, y) = ((a + 1) % 3, (a + 2) % 3);
    let patience = |i: usize| raft_at(&w, i).randomized_election_timeout();
    let f = if patience(x) >= patience(y) { x } else { y };
    // Its link from A stalls with the order on it. A is cut off later.
    let alone = Cell::new(false);
    let mut net = Net::new(|from, to, _| match (from == a || to == a, alone.get()) {
        (true, true) => Fate::Drop,
        _ if (from, to) == (a, f) => Fate::Hold,
        _ => Fate::Pass,
    });
    let transfer = plinth_core::control::Admin::TransferLeader { group: GROUP, to: nid(f as u64 + 1) };
    w.control(helpers[a], &plinth_core::control::ToEngine::Admin(transfer));
    let given_up = |w: &mut crate::cluster_tests::World| raft_at(w, a).timeout_now_sent && raft_at(w, a).lead_transferee.is_none();
    assert!(net.run(&mut w, 1_000, given_up), "the transfer was not given up: {}", w.describe());
    for id in 10..13 {
        assert!(old(&net.ask(&mut w, client, id, history(key))), "the other member confirms the leader");
    }
    assert_eq!((raft_at(&w, a).state, raft_at(&w, f).state), (StateRole::Leader, StateRole::Follower));
    alone.set(true);
    net.release(&mut w);
    net.version_2_elsewhere(&mut w, a, key);
    let got = net.ask(&mut w, client, 20, history(key));
    assert!(!old(&got), "stale read: {got:?}");
}

/// A round renews the lease from when it was sent, not from when its
/// answers came: the followers' promise counts from their answers, and may
/// be over soon after these arrive.
#[test]
fn answers_that_come_late_renew_no_lease() {
    let (mut w, _helpers, a, client, key) = leased_cluster();
    // Just after a quorum check: A leads on for a while whatever happens.
    assert!(w.run_until(5_000, |w| raft_at(w, a).election_elapsed == 1 && lease_end(w, a) <= w.now), "{}", w.describe());
    // V campaigns as soon as N may vote for it.
    let (v, n) = ((a + 1) % 3, (a + 2) % 3);
    raft_mut(&mut w, v).set_randomized_election_timeout(14);
    raft_mut(&mut w, n).set_randomized_election_timeout(23);
    // A round goes out; its answers stall, and nothing else passes.
    let sent = Cell::new(false);
    let mut net = Net::new(|from, to, m| {
        if to == a {
            sent.set(sent.get() || m.is_some_and(|m| m.get_msg_type() == MessageType::MsgHeartbeatResponse && !m.context.is_empty()));
            return if sent.get() { Fate::Hold } else { Fate::Pass };
        }
        if from == a && sent.get() { Fate::Drop } else { Fate::Pass }
    });
    w.send_test(client, &to_bytes(&ClientFrame::Request { id: 10, request: history(key) }));
    // They arrive before the round is given up.
    net.run(&mut w, 260, |_| false);
    net.release(&mut w);
    net.version_2_elsewhere(&mut w, a, key);
    assert_eq!(raft_at(&w, a).state, StateRole::Leader, "A did not hear of it");
    client_replies(&mut w, client);
    let got = net.ask(&mut w, client, 11, history(key));
    assert!(!old(&got), "stale read: {got:?}");
}

/// A leader that raft deposed earlier in the same turn serves nothing under
/// a lease that still runs: a transfer elected its successor past the
/// others' promise.
#[test]
fn a_leader_deposed_in_this_turn_serves_nothing_under_its_lease() {
    let (mut w, helpers, a, client, key) = leased_cluster();
    let f = (a + 1) % 3;
    // Once F is told to campaign, nothing reaches A.
    let told = Cell::new(false);
    let mut net = Net::new(|_, to, m| {
        told.set(told.get() || m.is_some_and(|m| m.get_msg_type() == MessageType::MsgTimeoutNow));
        if to == a && told.get() { Fate::Hold } else { Fate::Pass }
    });
    net.ask(&mut w, client, 10, history(key));
    let transfer = plinth_core::control::Admin::TransferLeader { group: GROUP, to: nid(f as u64 + 1) };
    w.control(helpers[a], &plinth_core::control::ToEngine::Admin(transfer));
    net.version_2_elsewhere(&mut w, a, key);
    assert!(lease_end(&mut w, a) > w.now, "the lease is over");
    // The next term and then a read reach A in one turn.
    net.release(&mut w);
    assert_ne!(raft_at(&w, a).state, StateRole::Leader);
    let got = net.ask(&mut w, client, 11, history(key));
    assert!(!old(&got), "stale read: {got:?}");
}

/// A new leader may hold acknowledged writes without knowing that they are
/// committed. Until an entry of its own term is, it serves no read, and
/// confirms none for a follower.
#[test]
fn a_new_leader_confirms_no_read_before_it_committed_in_its_term() {
    let (mut w, helpers, a, client, key) = leased_cluster();
    let (v, n) = ((a + 1) % 3, (a + 2) % 3);
    assert_eq!(set_followers_of(&mut w, helpers[a], GROUP, FollowerApply::Full), Ok(()));
    assert!(w.run_until(5_000, |w| [v, n].iter().all(|i| w.nodes[*i].group_status(GROUP).is_some_and(|s| s.applies && s.applied == s.commit))), "{}", w.describe());
    // Version 2 reaches V alone. Then A is cut off, V is elected, and its
    // appends get no answer from N.
    let (cut, stalled) = (Cell::new(false), Cell::new(true));
    let mut net = Net::new(|from, to, m| {
        let kind = m.map(|m| m.get_msg_type());
        let lost = match cut.get() {
            false => (from, to) == (a, n) && kind == Some(MessageType::MsgAppend),
            true => from == a || to == a || (stalled.get() && from == n && kind == Some(MessageType::MsgAppendResponse)),
        };
        if lost { Fate::Drop } else { Fate::Pass }
    });
    assert_eq!(net.ask(&mut w, client, 10, send(key, 2)), KvReply::Done { version: 2 });
    cut.set(true);
    assert!(net.run(&mut w, 5_000, |w| raft_at(w, v).state == StateRole::Leader), "{}", w.describe());
    let clients = [v, n].map(|i| w.connect_test(i, Listener::Client));
    for id in 0..40 {
        for c in clients {
            w.send_test(c, &to_bytes(&ClientFrame::Request { id, request: history(key) }));
        }
        net.run(&mut w, 25, |_| false);
    }
    assert!(raft_at(&w, v).state == StateRole::Leader && !raft_at(&w, v).commit_to_current_term(), "{}", w.describe());
    for c in clients {
        let got = client_replies(&mut w, c);
        assert!(!got.iter().any(|(_, r)| old(r)), "stale read: {got:?}");
    }
    stalled.set(false);
    assert!(net.run(&mut w, 5_000, |w| w.serving(v)), "{}", w.describe());
    assert!(matches!(net.ask(&mut w, clients[0], 100, history(key)), KvReply::Value { version: 2, .. }));
}

/// Only voters confirm a leader: the answers of a read replica that is cut
/// off with it end no round and renew no lease.
#[test]
fn a_replicas_answers_confirm_no_read() {
    let mut still_led = 0;
    for elapsed in 0..12 {
        let (mut w, _helpers, a, client, key) = crate::replica_tests::replicated(plinth_core::config::Tune::default());
        assert!(w.run_until(1_000, |w| raft_at(w, a).election_elapsed == elapsed), "{}", w.describe());
        let with_a = |i: usize| i == a || i == 3;
        let mut net = Net::new(|from, to, _| if with_a(from) == with_a(to) { Fate::Pass } else { Fate::Drop });
        net.version_2_elsewhere(&mut w, a, key);
        still_led += usize::from(raft_at(&w, a).state == StateRole::Leader);
        let got = net.ask(&mut w, client, 10, history(key));
        assert!(!old(&got), "stale read, cut off {elapsed} ticks after a quorum check: {got:?}");
    }
    assert!(still_led > 0, "no read came while the old leader led");
}

/// A read whose round gets no answer is refused once the round is an
/// election timeout old, while the leader still leads.
#[test]
fn a_round_without_an_answer_refuses_its_reads_in_time() {
    let (mut w, _helpers, a, client, key) = leased_cluster();
    assert!(w.run_until(5_000, |w| raft_at(w, a).election_elapsed == 2 && lease_end(w, a) <= w.now), "{}", w.describe());
    w.cut = Some(a);
    let asked = w.now;
    let got = Net::new(|_, _, _| Fate::Pass).ask(&mut w, client, 10, history(key));
    assert_eq!(raft_at(&w, a).state, StateRole::Leader, "it still leads");
    assert!(matches!(got, KvReply::Err(plinth_core::engine::CoreError::RetryLater { .. })), "{got:?}");
    assert!(w.now.since(asked) <= 350_000_000, "after {} ns", w.now.since(asked));
}
