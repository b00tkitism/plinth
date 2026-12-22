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
    let until = w.now.plus_ms(ms);
    loop {
        match w.queue.front() {
            Some((at, Input::Synced { token, .. })) if *at == i && token.tag == tag::LOG => late.extend(w.queue.pop_front()),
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
