//! The lost-tail guard in raft (vendor/raft-lost-tail.md): a member restarted
//! after a power loss in periodic-sync mode.

use crate::group::{lost_commit_at, member_change, raft_config, removed_and_ahead};
use plinth_core::config::Tune;
use prost::Message as _;
use plinth_core::{GroupId, NodeId};
use raft::eraftpb::{ConfState, Entry, EntryType, Message, MessageType};
use raft::storage::MemStorage;
use raft::{Raft, StateRole, LOST_TAIL_CONTEXT};

/// Three members 1..=3; member `i` holds entries 1..=`last[i]` of term 1.
fn members(last: [u64; 3]) -> Vec<Raft<MemStorage>> {
    (0..3).map(|i| member(i as u64 + 1, vec![1, 2, 3], last[i])).collect()
}

/// Member `id`, which knows `voters` and holds entries up to `last`.
fn member(id: u64, voters: Vec<u64>, last: u64) -> Raft<MemStorage> {
    let store = MemStorage::new_with_conf_state(ConfState::from((voters, vec![])));
    let entries: Vec<Entry> = (1..=last).map(|index| Entry { index, term: 1, ..Entry::default() }).collect();
    store.wl().append(&entries).unwrap();
    let cfg = raft_config(NodeId(id), GroupId(1), 7, &Tune::default(), 0);
    let logger = slog::Logger::root(slog::Discard, slog::o!());
    let mut r = Raft::new(&cfg, store, &logger).unwrap();
    r.become_follower(1, 0);
    r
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

/// A member that knows more to be committed than an append or snapshot goes
/// to acknowledges only what that message showed it: its log may differ from
/// the sender's behind it, and the sender would count entries it lacks.
#[test]
fn a_member_acknowledges_only_what_a_late_message_shows() {
    let entry = |index| Entry { index, term: 1, ..Entry::default() };
    let answer = |m: Message| {
        let mut rs = members([5, 5, 5]);
        rs[1].raft_log.commit_to(5);
        rs[1].step(m).unwrap();
        let reply = rs[1].msgs.iter().find(|m| m.get_msg_type() == MessageType::MsgAppendResponse).expect("an answer");
        assert!(!reply.reject);
        reply.index
    };
    let append = |index, entries| Message { msg_type: MessageType::MsgAppend.into(), from: 1, to: 2, term: 1, index, log_term: 1, entries, ..Message::default() };
    assert_eq!(answer(append(2, vec![entry(3)])), 3);
    assert_eq!(answer(append(2, vec![])), 2);
    assert_eq!(answer(append(4, (5..=9).map(entry).collect())), 5, "of new entries only those it knows");
    let mut snapshot = raft::eraftpb::Snapshot::default();
    let meta = snapshot.mut_metadata();
    (meta.index, meta.term) = (3, 1);
    meta.conf_state = Some(ConfState::from((vec![1, 2, 3], vec![])));
    let m = Message { msg_type: MessageType::MsgSnapshot.into(), from: 1, to: 2, term: 1, snapshot: Some(snapshot), ..Message::default() };
    assert_eq!(answer(m), 3);
}

/// Member 2 of `rs` acknowledged entries 1..=5 of member 1's log, then lost
/// 4 and 5 to a power loss; 3 never had entry 5. So 1 alone holds it, and
/// while 1 is away nobody may lead: 5 may be acknowledged to a client.
fn no_leader_without_entry_5(rs: &mut [Raft<MemStorage>]) {
    // An election timeout without a word from 1.
    rs[1].become_follower(1, 0);
    campaign(rs, 2);
    settle(rs, Some(1));
    assert_ne!(rs[2].state, StateRole::Leader, "3 leads without entry 5, which 1 and 2 acknowledged");
}

fn heartbeat_from_1(commit: u64) -> Message {
    Message { msg_type: MessageType::MsgHeartbeat.into(), from: 1, to: 2, term: 1, commit, ..Message::default() }
}

/// A heartbeat carries `min(matched, commit)`. One that the leader sent
/// before it heard from this member (it was just added, or the leader just
/// elected) carries 0, and may wait in the leader's send queue while this
/// member is down. It verifies nothing, so the guard must stay for the next
/// one, which carries the match from before the power loss.
#[test]
fn a_heartbeat_older_than_the_match_leaves_the_guard_on() {
    let mut rs = members([5, 3, 4]);
    rs[1].raft_log.commit_to(3);
    rs[1].lost_tail = true;
    rs[1].step(heartbeat_from_1(0)).unwrap();
    rs[1].step(heartbeat_from_1(5)).unwrap();
    assert_eq!(rs[1].raft_log.committed, 3);
    assert!(rs[1].lost_tail);
}

#[test]
fn a_heartbeat_older_than_the_match_leaves_votes_weak() {
    let mut rs = members([5, 3, 4]);
    rs[1].raft_log.commit_to(3);
    rs[1].lost_tail = true;
    rs[1].step(heartbeat_from_1(0)).unwrap();
    no_leader_without_entry_5(&mut rs);
}

/// The leader sends the lost entries again in parts (one message holds
/// `max_size_per_msg`, and older entries are read from disk first). A
/// heartbeat between two parts carries the first part's end, not the
/// leader's commit: the rest is still missing here.
#[test]
fn a_heartbeat_between_two_parts_of_the_lost_tail_leaves_votes_weak() {
    let mut rs = members([5, 3, 4]);
    rs[1].raft_log.commit_to(3);
    rs[1].lost_tail = true;
    let entries = vec![Entry { index: 4, term: 1, ..Entry::default() }];
    let part = Message { msg_type: MessageType::MsgAppend.into(), from: 1, to: 2, term: 1, index: 3, log_term: 1, commit: 5, entries, ..Message::default() };
    rs[1].step(part).unwrap();
    assert!(rs[1].lost_tail, "entry 5 is missing");
    rs[1].step(heartbeat_from_1(4)).unwrap();
    no_leader_without_entry_5(&mut rs);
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

/// A power loss of the whole group, and no writes after it. The new leader's
/// own entry reaches the members before it is committed, and only heartbeats
/// carry its commit then: they end the guard, or it would last until the next
/// write or the timers (`Tune::lost_tail_alone_ms`).
#[test]
fn the_guard_ends_in_a_group_without_writes() {
    let mut rs = members([5, 5, 5]);
    for r in &mut rs {
        r.lost_tail = true;
        // Idle: all of it was committed and applied before.
        r.raft_log.commit_to(5);
        r.commit_apply(5);
    }
    campaign(&mut rs, 0);
    settle(&mut rs, None);
    assert_eq!(rs[0].state, StateRole::Leader);
    persist_leader(&mut rs[0]);
    for _ in 0..3 {
        rs[0].bcast_heartbeat();
        settle(&mut rs, None);
    }
    assert_eq!(rs[1].raft_log.committed, 6, "it holds and committed everything the leader has");
    assert!(!rs[1].lost_tail && !rs[2].lost_tail, "still guarded");
}

/// It came back with everything, its commit included, and nobody writes: the
/// leader probes from in front of the last entry, which it holds.
#[test]
fn the_guard_of_a_member_that_lost_nothing_ends_in_a_group_without_writes() {
    let mut rs = members([3, 3, 3]);
    campaign(&mut rs, 0);
    settle(&mut rs, None);
    let last = rs[0].raft_log.last_index();
    assert_eq!((rs[1].raft_log.committed, rs[1].raft_log.last_index()), (last, last));
    // As after a restart in the same term.
    rs[1].lost_tail = true;
    for _ in 0..3 {
        rs[0].bcast_heartbeat();
        settle(&mut rs, None);
    }
    assert!(!rs[1].lost_tail);
    // An append shows nothing of entries that are not the leader's.
    let old = Entry { index: last, term: 1, ..Entry::default() };
    let append = |entry: Entry| Message { msg_type: MessageType::MsgAppend.into(), from: 1, to: 2, term: rs[0].term, index: last - 1, log_term: 1, commit: last, entries: vec![entry], ..Message::default() };
    let (stale, held) = (append(old), append(Entry { index: last, term: rs[0].term, ..Entry::default() }));
    rs[1].lost_tail = true;
    rs[1].step(stale).unwrap();
    assert!(rs[1].lost_tail);
    rs[1].step(held).unwrap();
    assert!(!rs[1].lost_tail);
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

/// The leader counted an entry on a member that lost it with the power; the
/// append that brings it back is lost too, and nothing new is written. It is
/// sent again with the next heartbeat, and once the member has it the leader
/// probes no more (sim seed 365326765 of a restored group: never sent again,
/// so the member could not take over the lead).
#[test]
fn an_entry_a_member_lost_is_sent_until_it_arrives() {
    let mut rs = members([5, 5, 5]);
    campaign(&mut rs, 0);
    settle(&mut rs, None);
    let r = &mut rs[0];
    let (term, last) = (r.term, r.raft_log.last_index());
    assert_eq!(r.prs().get(2).unwrap().matched, last);
    let from_2 = |msg_type: MessageType| Message { msg_type: msg_type.into(), from: 2, to: 1, term, ..Message::default() };
    r.mut_prs().get_mut(2).unwrap().become_probe(); // its connection closed
    let lacks = Message { index: last, reject: true, reject_hint: last - 1, log_term: 1, ..from_2(MessageType::MsgAppendResponse) };
    r.step(lacks).unwrap();
    assert_eq!(appends_to_2(r), 1);
    for _ in 0..2 {
        r.step(from_2(MessageType::MsgHeartbeatResponse)).unwrap();
        assert_eq!(appends_to_2(r), 1, "sent again");
    }
    r.step(Message { index: last, ..from_2(MessageType::MsgAppendResponse) }).unwrap();
    let pr = r.prs().get(2).unwrap();
    assert_eq!((pr.state, pr.matched, pr.next_idx), (raft::ProgressState::Replicate, last, last + 1));
    r.msgs.clear();
    r.step(from_2(MessageType::MsgHeartbeatResponse)).unwrap();
    assert_eq!(appends_to_2(r), 0, "it has everything");
}

#[test]
fn a_member_that_gave_up_does_not_win_over_a_longer_log() {
    // Sim seed 1555: 1 lost its tail and gave up waiting (another member
    // lost its tail too); 3 holds more and refuses it; 2 is behind both.
    // 1 and 2 alone would elect a leader without 3's entries while 3 is
    // reachable.
    let mut rs = members([4, 3, 5]);
    rs[0].lost_tail = true;
    rs[0].lost_tail_may_vote = true;
    rs[0].lost_tail_peer_seen = true;
    campaign(&mut rs, 0);
    settle(&mut rs, Some(2));
    campaign(&mut rs, 0);
    settle(&mut rs, None);
    assert_ne!(rs[0].state, StateRole::Leader, "a longer log refused it");
    campaign(&mut rs, 2);
    settle(&mut rs, None);
    assert_eq!(rs[2].state, StateRole::Leader, "the longer log wins");
    // 3 is gone for good: once the node stops deferring to it (after
    // `lost_tail_alone_ms`), 1 wins with 2.
    let mut rs = members([4, 3, 5]);
    rs[0].lost_tail = true;
    rs[0].lost_tail_may_vote = true;
    rs[0].lost_tail_peer_seen = true;
    campaign(&mut rs, 0);
    settle(&mut rs, Some(2));
    campaign(&mut rs, 0);
    settle(&mut rs, Some(3));
    assert_ne!(rs[0].state, StateRole::Leader);
    rs[0].lost_tail_longer = (0, 0);
    campaign(&mut rs, 0);
    settle(&mut rs, Some(3));
    assert_eq!(rs[0].state, StateRole::Leader);
}

/// The member holding more is no voter of the configuration the lost tail
/// left this one with, so it never refuses it, only asks (sim seed 3114 of
/// `--copies --nodes 5`: an old voter with a shorter log asked first).
#[test]
fn a_member_that_gave_up_defers_to_a_longer_log_that_asked() {
    let ask = |from, index| Message { msg_type: MessageType::MsgRequestPreVote.into(), from, to: 1, term: 2, index, log_term: 1, ..Message::default() };
    let full = |r: &mut Raft<MemStorage>, m| {
        r.msgs.clear();
        r.step(m).unwrap();
        !r.msgs[0].reject && r.msgs[0].get_context().is_empty()
    };
    let mut rs = members([3, 4, 3]);
    let r = &mut rs[0];
    r.lost_tail = true;
    assert!(!full(r, ask(9, 5)));
    r.lost_tail_may_vote = true;
    assert!(!full(r, ask(2, 4)), "9 holds more");
    assert!(full(r, ask(9, 5)));
}

/// A candidate that gave up waiting and hears a (pre-)vote request from a
/// longer log while its election is in flight weakens its own vote at once,
/// so a grant from a shorter peer cannot elect it without the longer log's
/// entries.
#[test]
fn a_candidate_that_hears_a_longer_log_ask_does_not_win() {
    for (msg_type, term_delta) in [
        (MessageType::MsgRequestPreVote, 1i64),
        (MessageType::MsgRequestVote, 0),
        (MessageType::MsgRequestPreVote, -1),
    ] {
        let mut rs = members([2, 2, 3]);
        rs[0].lost_tail = true;
        rs[0].lost_tail_may_vote = true;
        // Reach Candidate with member 2's pre-vote, then hold member 2's
        // vote grant.
        campaign(&mut rs, 0);
        let pre_to_2: Vec<Message> = std::mem::take(&mut rs[0].msgs).into_iter().filter(|m| m.to == 2).collect();
        for m in pre_to_2 {
            rs[1].step(m).unwrap();
        }
        for m in std::mem::take(&mut rs[1].msgs) {
            rs[0].step(m).unwrap();
        }
        assert_eq!(rs[0].state, StateRole::Candidate);
        let term = rs[0].term;
        let vote_to_2: Vec<Message> = std::mem::take(&mut rs[0].msgs).into_iter().filter(|m| m.to == 2).collect();
        for m in vote_to_2 {
            rs[1].step(m).unwrap();
        }
        let grant = std::mem::take(&mut rs[1].msgs);
        assert!(grant.iter().any(|m| m.get_msg_type() == MessageType::MsgRequestVoteResponse && !m.reject));
        // Before 2's grant arrives, a peer holding a longer log asks for a
        // vote (it may be no voter in our cut configuration).
        let ask = Message {
            msg_type: msg_type.into(),
            from: 9,
            to: 1,
            term: (term as i64 + term_delta) as u64,
            index: 3,
            log_term: 1,
            ..Message::default()
        };
        rs[0].step(ask).unwrap();
        assert_eq!(rs[0].state, StateRole::Candidate);
        if term_delta >= 0 {
            assert!(rs[0].prs().won_by_weak_votes(), "the candidate must demote its own vote");
        }
        for m in grant {
            rs[0].step(m).unwrap();
        }
        assert_ne!(rs[0].state, StateRole::Leader, "won after hearing a longer log ({msg_type:?}, delta {term_delta})");
        assert_eq!(rs[0].lost_tail_longer, (1, 3));
    }
}

/// A lost-tail member must record a longer-log (pre-)vote rejection even when
/// it arrives at a lower term (after PreCandidate already became Candidate),
/// as a stale equal-term pre-vote rejection in Candidate, or at a higher term
/// (causing step-down to Follower, including when the refuser's term is >= 2
/// ahead and uses the lower-term pre-vote rejection path).
#[test]
fn a_lost_tail_candidate_defers_to_longer_log_rejections_across_terms() {
    // 1. PreCandidate at term 1 receives 2's pre-vote grant first (becoming
    //    Candidate at term 2), then 3's delayed pre-vote rejection at term 1
    //    (lower term) or term 2 (stale equal-term pre-vote response).
    for peer3_term in [1u64, 2] {
        let mut rs = members([4, 4, 5]);
        rs[0].lost_tail = true;
        rs[0].lost_tail_may_vote = true;
        rs[2].become_follower(peer3_term, 0);
        campaign(&mut rs, 0);
        let pre = std::mem::take(&mut rs[0].msgs);
        for m in pre {
            rs[m.to as usize - 1].step(m).unwrap();
        }
        let pre_grant_2 = std::mem::take(&mut rs[1].msgs);
        let pre_reject_3 = std::mem::take(&mut rs[2].msgs);
        assert!(pre_reject_3.iter().any(|m| m.get_msg_type() == MessageType::MsgRequestPreVoteResponse && m.reject));
        // 2's pre-vote grant arrives first -> 1 becomes Candidate at term 2.
        for m in pre_grant_2 {
            rs[0].step(m).unwrap();
        }
        assert_eq!(rs[0].state, StateRole::Candidate);
        assert_eq!(rs[0].term, 2);
        // Deliver 1's vote request to 2, hold 2's grant.
        let vote_to_2: Vec<Message> = std::mem::take(&mut rs[0].msgs).into_iter().filter(|m| m.to == 2).collect();
        for m in vote_to_2 {
            rs[1].step(m).unwrap();
        }
        let vote_grant_2 = std::mem::take(&mut rs[1].msgs);
        assert!(vote_grant_2.iter().any(|m| m.get_msg_type() == MessageType::MsgRequestVoteResponse && !m.reject));
        // 3's pre-vote rejection arrives before 2's vote grant.
        for m in pre_reject_3 {
            rs[0].step(m).unwrap();
        }
        assert_eq!(rs[0].lost_tail_longer, (1, 5), "recorded longer-log pre-vote rejection (peer3 term {peer3_term})");
        for m in vote_grant_2 {
            rs[0].step(m).unwrap();
        }
        assert_ne!(rs[0].state, StateRole::Leader, "won over longer log (peer3 term {peer3_term})");
    }

    // 2. PreCandidate at term 1 is rejected by 3 at term 2 or term 3 (higher
    //    term -> step-down to Follower; term 3 also hits the m.term < self.term
    //    pre-vote rejection path on peer 3).
    for peer3_term in [2u64, 3] {
        let mut rs = members([4, 4, 5]);
        rs[0].lost_tail = true;
        rs[0].lost_tail_may_vote = true;
        rs[2].become_follower(peer3_term, 0);
        campaign(&mut rs, 0);
        let pre_to_3: Vec<Message> = std::mem::take(&mut rs[0].msgs).into_iter().filter(|m| m.to == 3).collect();
        for m in pre_to_3 {
            rs[2].step(m).unwrap();
        }
        for m in std::mem::take(&mut rs[2].msgs) {
            rs[0].step(m).unwrap();
        }
        assert_eq!(rs[0].state, StateRole::Follower);
        assert_eq!(rs[0].term, peer3_term);
        assert_eq!(rs[0].lost_tail_longer, (1, 5), "kept longer log across step-down (peer3 term {peer3_term})");
        // Now 2 (equally short log) campaigns while 3 is down: 1 must vote weakly.
        rs[1].become_follower(peer3_term, 0);
        campaign(&mut rs, 1);
        settle(&mut rs, Some(3));
        assert_ne!(rs[1].state, StateRole::Leader, "1 cast a full vote below 3's log (peer3 term {peer3_term})");
    }
}

/// A marked refusal from another lost-tail member at a higher term still sets
/// `lost_tail_peer_seen` (including when that member is >= 2 terms ahead).
#[test]
fn a_lost_tail_member_sees_marked_rejection_across_terms() {
    for peer2_term in [2u64, 3] {
        let mut rs = members([3, 5, 4]);
        rs[0].lost_tail = true;
        rs[1].lost_tail = true;
        rs[1].become_follower(peer2_term, 0);
        campaign(&mut rs, 0);
        let pre_to_2: Vec<Message> = std::mem::take(&mut rs[0].msgs).into_iter().filter(|m| m.to == 2).collect();
        for m in pre_to_2 {
            rs[1].step(m).unwrap();
        }
        for m in std::mem::take(&mut rs[1].msgs) {
            rs[0].step(m).unwrap();
        }
        assert!(rs[0].lost_tail_peer_seen, "marked refusal seen (peer2 term {peer2_term})");
        assert_eq!(rs[0].lost_tail_longer, (1, 5), "longer log seen (peer2 term {peer2_term})");
    }
}

#[test]
fn a_member_that_gave_up_votes_weakly_for_a_log_below_a_longer_one() {
    // As above, but 2 holds as much as 1: 1's full vote would elect 2
    // without 3's entries.
    let mut rs = members([4, 4, 5]);
    rs[0].lost_tail = true;
    rs[0].lost_tail_may_vote = true;
    rs[0].lost_tail_peer_seen = true;
    campaign(&mut rs, 0);
    settle(&mut rs, Some(2));
    campaign(&mut rs, 1);
    settle(&mut rs, None);
    assert_ne!(rs[1].state, StateRole::Leader, "1's vote is weak below 3's log");
    // 2 is down: 3 wins on 1's vote alone.
    campaign(&mut rs, 2);
    settle(&mut rs, Some(2));
    assert_eq!(rs[2].state, StateRole::Leader, "1 votes in full for the longer log");
}

#[test]
fn a_removed_member_holding_what_the_voters_lack_campaigns_and_hands_it_on() {
    // Sim seed 1555: 1 applied its own removal (entry 5); 2 lost it in a
    // power loss, 3 never had it. Only 1 can hand it on, and raft never
    // lets a removed member campaign.
    let mut rs = members([5, 4, 3]);
    let cc = member_change(GroupId(1), &rs[0].prs().conf().to_conf_state(), &[NodeId(2), NodeId(3)], &[]);
    rs[0].apply_conf_change(&cc).unwrap();
    assert!(!rs[0].promotable());
    rs[1].lost_tail = true;
    rs[1].lost_tail_may_vote = true;
    rs[1].lost_tail_peer_seen = true;
    campaign(&mut rs, 2);
    // Deliver as the node does: a removed member asked by a voter that is
    // behind it campaigns.
    loop {
        let msgs: Vec<Message> = rs.iter_mut().flat_map(|r| std::mem::take(&mut r.msgs)).collect();
        if msgs.is_empty() {
            break;
        }
        for m in msgs {
            let to = m.to as usize - 1;
            let hand_on = removed_and_ahead(&rs[to], &m);
            let _ = rs[to].step(m);
            if hand_on {
                campaign(&mut rs, to);
            }
        }
    }
    assert_eq!(rs[0].state, StateRole::Leader, "the removed member leads");
    assert!(rs[0].raft_log.committed > 5, "the voters committed the new leader's entry");
    for r in &rs[1..] {
        assert!(r.raft_log.last_index() > 5, "member {} holds entry 5 and the new leader's", r.id);
    }
}

#[test]
fn a_voter_or_an_equal_log_does_not_make_a_removed_member_campaign() {
    let mut rs = members([4, 4, 3]);
    let vote = |from: u64, index: u64| Message {
        msg_type: MessageType::MsgRequestPreVote.into(),
        from,
        to: 1,
        term: 2,
        index,
        log_term: 1,
        ..Message::default()
    };
    assert!(!removed_and_ahead(&rs[0], &vote(3, 3)), "a voter campaigns by itself");
    let cc = member_change(GroupId(1), &rs[0].prs().conf().to_conf_state(), &[NodeId(2), NodeId(3)], &[]);
    rs[0].apply_conf_change(&cc).unwrap();
    assert!(removed_and_ahead(&rs[0], &vote(3, 3)));
    assert!(!removed_and_ahead(&rs[0], &vote(2, 4)), "the candidate holds as much");
    let mut knows_nobody = member(1, vec![], 4);
    assert!(!removed_and_ahead(&knows_nobody, &vote(3, 3)));
    knows_nobody.campaign(raft::CAMPAIGN_PRE_ELECTION);
    assert_eq!(knows_nobody.state, StateRole::Leader, "it would win alone");
}

/// Entry `index` of term 1: the change that removes member 1 of 1..=3.
fn removal_of_1(index: u64) -> Entry {
    let cc = member_change(GroupId(1), &ConfState::from((vec![1, 2, 3], vec![])), &[NodeId(2), NodeId(3)], &[]);
    Entry { index, term: 1, entry_type: EntryType::EntryConfChangeV2.into(), data: cc.encode_to_vec().into(), ..Entry::default() }
}

/// Members 1..=3 holding entries 1..=`last[i]` of term 1, entry 3 the
/// removal of 1 (`removal_of_1`), committed up to 2. The members in
/// `applied` committed and applied the removal; as the node does, they ask
/// 1 for its vote while their guard matters (`lost_tail_removed`).
fn removing_1(last: [u64; 3], applied: &[usize]) -> Vec<Raft<MemStorage>> {
    let mut rs: Vec<Raft<MemStorage>> = (0..3)
        .map(|i| {
            let store = MemStorage::new_with_conf_state(ConfState::from((vec![1, 2, 3], vec![])));
            let mut entries: Vec<Entry> = (1..=last[i]).map(|index| Entry { index, term: 1, ..Entry::default() }).collect();
            entries[2] = removal_of_1(3);
            store.wl().append(&entries).unwrap();
            store.wl().commit_to(2).unwrap();
            let cfg = raft_config(NodeId(i as u64 + 1), GroupId(1), 7, &Tune::default(), 2);
            let mut r = Raft::new(&cfg, store, &slog::Logger::root(slog::Discard, slog::o!())).unwrap();
            r.become_follower(1, 0);
            r
        })
        .collect();
    for &i in applied {
        let r = &mut rs[i];
        r.raft_log.committed = 3;
        r.commit_apply(3);
        r.apply_conf_change(&member_change(GroupId(1), &r.prs().conf().to_conf_state(), &[NodeId(2), NodeId(3)], &[])).unwrap();
        r.lost_tail_removed = vec![1];
    }
    rs
}

/// Deliver messages as the node does: a removed member asked by a voter
/// that is behind it campaigns (`removed_and_ahead`).
fn settle_handing_on(rs: &mut [Raft<MemStorage>]) {
    loop {
        let msgs: Vec<Message> = rs.iter_mut().flat_map(|r| std::mem::take(&mut r.msgs)).collect();
        if msgs.is_empty() {
            return;
        }
        for m in msgs {
            let to = m.to as usize - 1;
            let hand_on = removed_and_ahead(&rs[to], &m);
            let _ = rs[to].step(m);
            if hand_on {
                campaign(rs, to);
            }
        }
    }
}

#[test]
fn a_member_that_holds_its_own_removal_does_not_lead() {
    // Sim seed 1460: 2 and 3 applied the removal of 1 (entry 3); 1
    // restarted holding it unapplied, so raft lets it lead and commit
    // entry 4 with the old quorum {1, 2}. 2 then lost entry 4 to a power
    // loss. 2 and 3, neither holding it, must not win with every vote of
    // {2, 3}: 1 still counts.
    let mut rs = removing_1([4, 3, 3], &[1, 2]);
    rs[1].lost_tail = true;
    campaign(&mut rs, 1);
    settle(&mut rs, None);
    assert_ne!(rs[1].state, StateRole::Leader, "2 leads without entry 4, which 1 holds");
    // 2's request told 1 that its removal committed; 1 applies it, as
    // the node does, and is asked again: it hands entry 4 on.
    assert_eq!(rs[0].raft_log.committed, 3);
    rs[0].commit_apply(3);
    let cc = member_change(GroupId(1), &rs[0].prs().conf().to_conf_state(), &[NodeId(2), NodeId(3)], &[]);
    rs[0].apply_conf_change(&cc).unwrap();
    rs[0].lost_tail_removed = vec![1];
    campaign(&mut rs, 1);
    settle_handing_on(&mut rs);
    assert_eq!(rs[0].state, StateRole::Leader, "the member holding entry 4 leads");
    for r in &rs[1..] {
        assert!(r.raft_log.last_index() > 4, "member {} holds entry 4 and the new leader's", r.id);
    }
}

/// Write the leader's unstable entries to its store and count them as its
/// own acknowledgement (what the node does once they are on disk).
fn persist_leader(r: &mut Raft<MemStorage>) {
    let (index, term) = (r.raft_log.last_index(), r.raft_log.last_term());
    let unstable = r.raft_log.unstable_entries().to_vec();
    r.raft_log.store().wl().append(&unstable).unwrap();
    r.raft_log.stable_entries(index, term);
    r.on_persist_entries(index, term);
}

#[test]
fn a_leader_commits_with_the_member_its_pending_removal_leaves_out() {
    // raft counts members by the applied configuration: with 3 down, the
    // removal of 1 and the entry after it commit on {1, 2}. The pending-
    // removal path of seed 1460's loss starts here (continued in
    // `a_pending_removal_commits_with_the_removed_members_help_and_keeps_it`).
    let mut rs = members([2, 2, 2]);
    campaign(&mut rs, 1);
    settle(&mut rs, Some(3));
    assert_eq!(rs[1].state, StateRole::Leader);
    persist_leader(&mut rs[1]);
    let removal = rs[1].raft_log.last_index() + 1;
    let mut removal_entry = removal_of_1(removal);
    removal_entry.term = 0;
    assert!(rs[1].append_entry(&mut [removal_entry, Entry::default()]));
    persist_leader(&mut rs[1]);
    rs[1].bcast_append();
    settle(&mut rs, Some(3));
    assert_eq!(rs[1].raft_log.committed, removal + 1, "committed with the member being removed");
    assert_eq!(rs[0].raft_log.last_index(), removal + 1, "1 holds the entry after its removal");
}

#[test]
fn a_pending_removal_commits_with_the_removed_members_help_and_keeps_it() {
    // The other path to seed 1460's loss: leader 2 commits entry 4 with
    // the old quorum {1, 2} while its removal of 1 (entry 3) is pending,
    // counting 1. Then every member applies the removal, 2 loses entry 4
    // to a power loss and 3 never had it: 3's vote and 2's weak one are
    // every vote of {2, 3}. 1 must be asked, and hands entry 4 on.
    let mut rs = removing_1([4, 3, 3], &[0, 1, 2]);
    rs[1].lost_tail = true;
    campaign(&mut rs, 2);
    settle_handing_on(&mut rs);
    assert_ne!(rs[2].state, StateRole::Leader, "3 leads without entry 4, which 1 holds");
    assert_eq!(rs[0].state, StateRole::Leader, "the removed member holding entry 4 leads");
    for r in &rs[1..] {
        assert!(r.raft_log.last_index() > 4, "member {} holds entry 4 and the new leader's", r.id);
    }
}

#[test]
fn an_election_by_every_voter_waits_for_the_member_a_removal_left_out() {
    // 2 and 3 lost their tails after applying the removal of 1, which
    // holds no more than they do: with 1 down they wait (the node's
    // guard gives up after `lost_tail_grace_ms`); with 1 up its vote
    // completes every vote.
    let mut rs = removing_1([3, 3, 3], &[0, 1, 2]);
    rs[1].lost_tail = true;
    rs[2].lost_tail = true;
    campaign(&mut rs, 1);
    settle(&mut rs, Some(1));
    assert_ne!(rs[1].state, StateRole::Leader, "1 may hold what 2 and 3 lost");
    campaign(&mut rs, 1);
    settle(&mut rs, None);
    assert_eq!(rs[1].state, StateRole::Leader);
    assert_eq!(rs[1].lost_tail_weak_wins, 1);
    // Without removed members (the node knows of none) every vote of the
    // voters elects, as before.
    let mut rs = removing_1([3, 3, 3], &[0, 1, 2]);
    rs[1].lost_tail = true;
    rs[2].lost_tail = true;
    rs[1].lost_tail_removed.clear();
    campaign(&mut rs, 1);
    settle(&mut rs, Some(1));
    assert_eq!(rs[1].state, StateRole::Leader);
}

#[test]
fn a_raw_node_takes_only_the_vote_answers_of_a_removed_member() {
    // raft drops any answer from a member its configuration lacks; the
    // node steps a `RawNode`, so the answers rule 8 asks for must pass.
    let store = MemStorage::new_with_conf_state(ConfState::from((vec![2, 3], vec![])));
    let cfg = raft_config(NodeId(2), GroupId(1), 7, &Tune::default(), 0);
    let mut raw = raft::RawNode::new(&cfg, store, &slog::Logger::root(slog::Discard, slog::o!())).unwrap();
    let answer = |t: MessageType| Message { msg_type: t.into(), from: 1, to: 2, term: 1, ..Message::default() };
    assert!(raw.step(answer(MessageType::MsgRequestPreVoteResponse)).is_err(), "not asked: no member 1");
    raw.raft.lost_tail_removed = vec![1];
    assert!(raw.step(answer(MessageType::MsgRequestPreVoteResponse)).is_ok());
    assert!(raw.step(answer(MessageType::MsgRequestVoteResponse)).is_ok());
    assert!(raw.step(answer(MessageType::MsgAppendResponse)).is_err(), "only vote answers");
}

/// Deliver messages until none is left, except to and from `down`; each
/// member lowers its commit first where an append shows the leader lacks
/// what it committed (what `Group::on_raft_message` does).
fn settle_lowering(rs: &mut [Raft<MemStorage>], down: Option<u64>) {
    loop {
        let msgs: Vec<Message> = rs.iter_mut().flat_map(|r| std::mem::take(&mut r.msgs)).collect();
        if msgs.is_empty() {
            return;
        }
        for m in msgs {
            if Some(m.to) != down && Some(m.from) != down {
                let r = &mut rs[m.to as usize - 1];
                if let Some(at) = lost_commit_at(r, &m) {
                    r.lower_commit(at - 1);
                }
                let _ = r.step(m);
            }
        }
    }
}

/// Commit `count` more entries on the leader `who` (members other than
/// `down` acknowledge them).
fn commit_more(rs: &mut [Raft<MemStorage>], who: usize, count: usize, down: Option<u64>) {
    if !rs[who].raft_log.unstable_entries().is_empty() {
        persist_leader(&mut rs[who]);
    }
    if count > 0 {
        assert!(rs[who].append_entry(&mut vec![Entry::default(); count]));
        persist_leader(&mut rs[who]);
    }
    rs[who].bcast_append();
    settle_lowering(rs, down);
    // The next append carries the new commit.
    rs[who].bcast_append();
    settle_lowering(rs, down);
}

/// Seed 723: entry 5 commits on 1, 2 and 3 in term 2; 1 and 2 lose it in
/// one power loss and elect 2 in term 3 without 3, which writes its own
/// entries 4 to `last`. 3 comes back (1 is gone) still holding entries 4 and
/// 5 of term 2, committed, and takes the leader's. The leader's log starts
/// at `trimmed`, with a snapshot there (0: at its first entry), and it sends at
/// most `size` bytes at once.
fn back_with_lost_entries(trimmed: u64, last: u64, size: u64) {
    let mut rs = members([3, 3, 3]);
    campaign(&mut rs, 0);
    settle_lowering(&mut rs, None);
    commit_more(&mut rs, 0, 1, None);
    let lost = rs[0].raft_log.last_index();
    assert_eq!(rs[2].raft_log.committed, lost, "3 committed the entry 1 and 2 lose");
    let mut fresh = members([3, 3, 3]);
    let (one, two) = (fresh.remove(0), fresh.remove(0));
    rs[0] = one;
    rs[1] = two;
    for r in &mut rs[..2] {
        r.become_follower(2, 0);
    }
    campaign(&mut rs, 1);
    settle_lowering(&mut rs, Some(3));
    assert_eq!(rs[1].state, StateRole::Leader);
    commit_more(&mut rs, 1, (last - 4) as usize, Some(3));
    let leader_last = rs[1].raft_log.last_index();
    assert_eq!(leader_last, last);
    assert!(rs[1].raft_log.term(4).unwrap() > 2, "the leader wrote another entry there");
    rs[1].max_msg_size = size;
    if trimmed > 0 {
        let mut store = rs[1].mut_store().wl();
        store.mut_hard_state().commit = trimmed;
        store.compact(trimmed).unwrap();
    }
    // 3 is back: it takes the leader's log and the group commits with it.
    for _ in 0..2 * last {
        // A heartbeat resumes the probe the leader sent while 3 was away.
        rs[1].step(Message { msg_type: MessageType::MsgBeat.into(), to: 2, ..Message::default() }).unwrap();
        settle_lowering(&mut rs, Some(1));
    }
    let what = format!("trimmed {trimmed}, last {last}, size {size}");
    assert_eq!(rs[2].raft_log.last_index(), leader_last, "{what}");
    for i in trimmed.max(3) + 1..=last {
        assert_eq!(rs[2].raft_log.term(i).unwrap(), rs[1].raft_log.term(i).unwrap(), "{what}: 3 holds the leader's entry {i}");
    }
    commit_more(&mut rs, 1, 1, Some(1));
    assert_eq!(rs[1].raft_log.committed, leader_last + 1, "{what}: committed with 3 alone");
}

#[test]
fn a_member_holding_a_committed_entry_the_leader_lost_takes_the_leaders_log() {
    // Below, at and above what the member committed, also with a leader
    // whose log ends below that.
    for size in [u64::MAX, 0] {
        for last in [4, 5, 6, 9] {
            for trimmed in 0..=last {
                back_with_lost_entries(trimmed, last, size);
            }
        }
    }
}

/// 2 lost entries it acknowledged, and nothing told it (a disk that lost
/// synced writes): the leader's heartbeat names a commit past its log. It
/// takes the entries again, instead of ending at every start.
#[test]
fn a_member_that_lacks_what_the_leader_knows_it_holds_takes_it_again() {
    let mut rs = members([3, 3, 3]);
    campaign(&mut rs, 0);
    settle(&mut rs, None);
    commit_more(&mut rs, 0, 3, None);
    let last = rs[0].raft_log.last_index();
    let mut back = members([3, 4, 3]).remove(1);
    back.become_follower(rs[0].term, 0);
    rs[1] = back;
    for _ in 0..4 {
        rs[0].step(Message { msg_type: MessageType::MsgBeat.into(), to: 1, ..Message::default() }).unwrap();
        assert!(rs[1].raft_log.last_index() == last || rs[1].raft_log.committed < last);
        settle(&mut rs, None);
    }
    assert_eq!((rs[1].raft_log.last_index(), rs[1].raft_log.committed, rs[1].lost_tail), (last, last, false));
}

#[test]
fn lowering_the_commit_hands_the_entries_above_it_again() {
    // vendor/raft-lost-commit.md: RawNode::lower_commit.
    let store = MemStorage::new_with_conf_state(ConfState::from((vec![1, 2], vec![])));
    let entries: Vec<Entry> = (1..=5).map(|index| Entry { index, term: 1, ..Entry::default() }).collect();
    store.wl().append(&entries).unwrap();
    store.wl().mut_hard_state().commit = 5;
    let mut cfg = raft_config(NodeId(1), GroupId(1), 7, &Tune::default(), 0);
    cfg.applied = 5;
    let logger = slog::Logger::root(slog::Discard, slog::o!());
    let mut raw = raft::RawNode::new(&cfg, store, &logger).unwrap();
    raw.lower_commit(3);
    assert_eq!((raw.raft.raft_log.committed, raw.raft.raft_log.applied), (3, 3));
    raw.lower_commit(4);
    assert_eq!(raw.raft.raft_log.committed, 3, "never raises it");
    raw.raft.raft_log.commit_to(5);
    let mut rd = raw.ready();
    let handed: Vec<u64> = rd.take_committed_entries().iter().map(|e| e.index).collect();
    assert_eq!(handed, vec![4, 5]);
}
