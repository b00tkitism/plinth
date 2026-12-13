//! The lost-tail guard in raft (vendor/raft-lost-tail.md): a member restarted
//! after a power loss in periodic-sync mode.

use crate::group::raft_config;
use plinth_core::config::Tune;
use plinth_core::{GroupId, NodeId};
use raft::eraftpb::{ConfState, Entry, Message, MessageType};
use raft::storage::MemStorage;
use raft::{Raft, StateRole, LOST_TAIL_CONTEXT};

/// Three members 1..=3; member `i` holds entries 1..=`last[i]` of term 1.
fn members(last: [u64; 3]) -> Vec<Raft<MemStorage>> {
    (0..3)
        .map(|i| {
            let store = MemStorage::new_with_conf_state(ConfState::from((vec![1, 2, 3], vec![])));
            let entries: Vec<Entry> = (1..=last[i]).map(|index| Entry { index, term: 1, ..Entry::default() }).collect();
            store.wl().append(&entries).unwrap();
            let cfg = raft_config(NodeId(i as u64 + 1), GroupId(1), 7, &Tune::default(), 0);
            let logger = slog::Logger::root(slog::Discard, slog::o!());
            let mut r = Raft::new(&cfg, store, &logger).unwrap();
            r.become_follower(1, 0);
            r
        })
        .collect()
}

/// Deliver messages until none is left, except to and from `down`.
fn settle(rs: &mut [Raft<MemStorage>], down: Option<u64>) {
    loop {
        let msgs: Vec<Message> = rs.iter_mut().flat_map(|r| std::mem::take(&mut r.msgs)).collect();
        if msgs.is_empty() {
            return;
        }
        for m in msgs {
            if Some(m.to) != down && Some(m.from) != down {
                let _ = rs[m.to as usize - 1].step(m);
            }
        }
    }
}

fn campaign(rs: &mut [Raft<MemStorage>], who: usize) {
    let hup = Message { msg_type: MessageType::MsgHup.into(), to: who as u64 + 1, ..Message::default() };
    rs[who].step(hup).unwrap();
}

#[test]
fn a_guarded_vote_does_not_make_a_quorum_with_one_other() {
    // 1 is intact, 2 lost its tail, 3 is down: 1 and 2 alone may miss a
    // write 3 and 2 acknowledged, so 1 must wait for 3.
    let mut rs = members([3, 3, 3]);
    rs[1].lost_tail = true;
    campaign(&mut rs, 0);
    settle(&mut rs, Some(3));
    assert_ne!(rs[0].state, StateRole::Leader);
    // 3 comes back: a quorum of intact members.
    campaign(&mut rs, 0);
    settle(&mut rs, None);
    assert_eq!(rs[0].state, StateRole::Leader);
    assert_eq!(rs[0].lost_tail_weak_wins, 0, "won by intact members");
}

#[test]
fn every_vote_elects_when_two_members_lost_their_tails() {
    // 1 and 2 lost their tails, 3 is intact but behind 1: 1 wins only
    // with every vote, and counts it.
    let mut rs = members([5, 3, 4]);
    rs[0].lost_tail = true;
    rs[1].lost_tail = true;
    campaign(&mut rs, 0);
    settle(&mut rs, Some(3));
    assert_ne!(rs[0].state, StateRole::Leader, "two weak votes are not a quorum");
    campaign(&mut rs, 0);
    settle(&mut rs, None);
    assert_eq!(rs[0].state, StateRole::Leader);
    assert_eq!(rs[0].lost_tail_weak_wins, 1);
    assert!(!rs[0].lost_tail, "the leader's log is the reference");
}

#[test]
fn a_guarded_member_votes_in_full_once_it_gave_up() {
    let mut rs = members([3, 3, 3]);
    rs[1].lost_tail = true;
    rs[1].lost_tail_may_vote = true;
    campaign(&mut rs, 0);
    settle(&mut rs, Some(3));
    assert_eq!(rs[0].state, StateRole::Leader);
}

#[test]
fn a_heartbeat_past_a_lost_tail_asks_the_leader_to_probe() {
    // The leader matched 5 on member 2 before 2 lost entries 4 and 5.
    let mut rs = members([5, 3, 5]);
    rs[1].lost_tail = true;
    let heartbeat = Message { msg_type: MessageType::MsgHeartbeat.into(), from: 1, to: 2, term: 2, commit: 5, ..Message::default() };
    rs[1].step(heartbeat).unwrap();
    assert_eq!(rs[1].raft_log.committed, 0, "commits nothing an append did not verify");
    let reply = rs[1].msgs.iter().find(|m| m.get_msg_type() == MessageType::MsgAppendResponse).expect("a marked reject");
    assert!(reply.reject);
    assert_eq!(reply.get_context(), LOST_TAIL_CONTEXT);
}

#[test]
fn a_leader_probes_a_member_that_lost_its_tail_and_the_guard_clears() {
    let mut rs = members([5, 3, 5]);
    campaign(&mut rs, 0);
    settle(&mut rs, None);
    assert_eq!(rs[0].state, StateRole::Leader);
    // 2 restarts with its tail gone; the leader still thinks it matches.
    let store = MemStorage::new_with_conf_state(ConfState::from((vec![1, 2, 3], vec![])));
    let entries: Vec<Entry> = (1..=3).map(|index| Entry { index, term: 1, ..Entry::default() }).collect();
    store.wl().append(&entries).unwrap();
    let cfg = raft_config(NodeId(2), GroupId(1), 7, &Tune::default(), 0);
    let mut fresh = Raft::new(&cfg, store, &slog::Logger::root(slog::Discard, slog::o!())).unwrap();
    fresh.become_follower(rs[0].term, 0);
    fresh.lost_tail = true;
    rs[1] = fresh;
    rs[0].bcast_heartbeat();
    settle(&mut rs, None);
    assert_eq!(rs[1].raft_log.last_index(), rs[0].raft_log.last_index(), "caught up");
    assert!(!rs[1].lost_tail, "the guard clears once it caught up");
}

#[test]
fn a_candidate_learns_that_another_member_lost_its_tail() {
    // 1 and 2 lost their tails; 2 is ahead of 1 and refuses, marked.
    let mut rs = members([3, 5, 4]);
    rs[0].lost_tail = true;
    rs[1].lost_tail = true;
    campaign(&mut rs, 0);
    settle(&mut rs, Some(3));
    assert!(rs[0].lost_tail_peer_seen, "a marked refusal");
    // Intact members answer unmarked.
    let mut rs = members([3, 3, 3]);
    rs[0].lost_tail = true;
    campaign(&mut rs, 0);
    settle(&mut rs, None);
    assert!(!rs[0].lost_tail_peer_seen);
}

/// A marked rejection from member 2 to leader 1, as a heartbeat answer.
fn marked_reject(term: u64, commit: u64, last: u64) -> Message {
    Message {
        msg_type: MessageType::MsgAppendResponse.into(),
        from: 2,
        to: 1,
        term,
        index: last,
        reject: true,
        reject_hint: last,
        log_term: 1,
        commit,
        context: LOST_TAIL_CONTEXT.to_vec(),
        ..Message::default()
    }
}

fn appends_to_2(r: &mut Raft<MemStorage>) -> usize {
    std::mem::take(&mut r.msgs).iter().filter(|m| m.to == 2 && m.get_msg_type() == MessageType::MsgAppend).count()
}

#[test]
fn a_marked_rejection_restarts_neither_a_snapshot_nor_a_probe_at_the_commit() {
    // Regression (sim seed 5745): every heartbeat answer restarted the
    // catch-up, so a snapshot never finished and the guard ran out.
    let mut rs = members([5, 3, 5]);
    campaign(&mut rs, 0);
    settle(&mut rs, None);
    let term = rs[0].term;
    rs[0].mut_prs().get_mut(2).unwrap().become_snapshot(5);
    rs[0].step(marked_reject(term, 3, 3)).unwrap();
    assert_eq!(appends_to_2(&mut rs[0]), 0, "the snapshot carries on");
    assert_eq!(rs[0].prs().get(2).unwrap().state, raft::ProgressState::Snapshot);
    // A probe at the member's commit: the rejection is an ordinary one.
    let pr = rs[0].mut_prs().get_mut(2).unwrap();
    pr.become_probe();
    pr.matched = 3;
    pr.next_idx = 4;
    pr.pause();
    rs[0].step(marked_reject(term, 3, 5)).unwrap();
    assert_eq!(appends_to_2(&mut rs[0]), 0, "a stale rejection is dropped");
    assert_eq!(rs[0].prs().get(2).unwrap().matched, 3);
    // A match above the member's commit is stale: probe from the commit.
    rs[0].mut_prs().get_mut(2).unwrap().matched = 5;
    rs[0].step(marked_reject(term, 3, 3)).unwrap();
    assert_eq!(appends_to_2(&mut rs[0]), 1);
    assert_eq!(rs[0].prs().get(2).unwrap().matched, 3);
}
