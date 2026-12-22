//! Answers against leader changes, on a network the test decides frame by
//! frame (`Net`): what a node answers after another leader acknowledged a
//! write must not come from before it.

use crate::cluster_tests::{history, leased_cluster, send, ClientFrame, Request, WorldOf};
use crate::framing::raft_in_place;
use crate::testkit::*;
use plinth_core::io::{Input, Listener};
use plinth_core::{Key, Mono};
use plinth_kvtest::{KvMode, KvReply};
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
