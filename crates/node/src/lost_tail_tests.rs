//! The lost-tail guard in raft (vendor/raft-lost-tail.md): a member restarted
//! after a power loss in periodic-sync mode.

use crate::group::{member_change, raft_config, removed_and_ahead};
use plinth_core::config::Tune;
use prost::Message as _;
use plinth_core::{GroupId, NodeId};
use raft::eraftpb::{ConfState, Entry, EntryType, Message, MessageType};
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
    let cc = member_change(&rs[0].prs().conf().to_conf_state(), &[NodeId(2), NodeId(3)], &[]);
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
    let cc = member_change(&rs[0].prs().conf().to_conf_state(), &[NodeId(2), NodeId(3)], &[]);
    rs[0].apply_conf_change(&cc).unwrap();
    assert!(removed_and_ahead(&rs[0], &vote(3, 3)));
    assert!(!removed_and_ahead(&rs[0], &vote(2, 4)), "the candidate holds as much");
}

/// Entry `index` of term 1: the change that removes member 1 of 1..=3.
fn removal_of_1(index: u64) -> Entry {
    let cc = member_change(&ConfState::from((vec![1, 2, 3], vec![])), &[NodeId(2), NodeId(3)], &[]);
    Entry { index, term: 1, entry_type: EntryType::EntryConfChangeV2.into(), data: cc.encode_to_vec(), ..Entry::default() }
}

/// Open (sim seed 1460, `--voters 3 --sync off --feed --relay`): 2 and 3
/// applied the removal of 1 (entry 3), 1 restarted holding it unapplied.
/// raft lets 1 campaign (its applied configuration counts it) and 2
/// grants: 1 leads and commits its entry with the old quorum {1, 2}. 2
/// then lost that entry to a power loss and won with every vote of
/// {2, 3}, neither holding it, while 1 still did. Node-level fixes that
/// count by the newest configuration stopped groups (vendor change or
/// owner decision needed).
#[test]
#[ignore = "open: a member holding its own removal unapplied can lead (sim seed 1460)"]
fn a_member_that_holds_its_own_removal_does_not_lead() {
    let mut rs: Vec<Raft<MemStorage>> = (0..3)
        .map(|i| {
            let store = MemStorage::new_with_conf_state(ConfState::from((vec![1, 2, 3], vec![])));
            let mut entries: Vec<Entry> = (1..=4).map(|index| Entry { index, term: 1, ..Entry::default() }).collect();
            entries[2] = removal_of_1(3);
            store.wl().append(&entries).unwrap();
            store.wl().commit_to(2).unwrap();
            let cfg = raft_config(NodeId(i as u64 + 1), GroupId(1), 7, &Tune::default(), 2);
            let mut r = Raft::new(&cfg, store, &slog::Logger::root(slog::Discard, slog::o!())).unwrap();
            r.become_follower(1, 0);
            r
        })
        .collect();
    for r in &mut rs[1..] {
        r.raft_log.committed = 3;
        r.apply_conf_change(&member_change(&r.prs().conf().to_conf_state(), &[NodeId(2), NodeId(3)], &[])).unwrap();
    }
    campaign(&mut rs, 0);
    settle(&mut rs, Some(3));
    assert_ne!(rs[0].state, StateRole::Leader, "a member its own removal leaves out leads");
}
