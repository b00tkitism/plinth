//! Periodic sync: no entry is committed with the help of a member that a
//! configuration change in the log already removed (sim seed 1460).
//!
//! raft-rs switches a member to a new configuration when it applies the
//! change, not when the change reaches its log. Until then the old
//! configuration's quorum commits entries, and it may count a member the
//! change removes: a leader acked by it, or that member itself leading
//! (one that holds its own removal but has not applied it). Syncing on
//! commit that is safe (the old and the new quorums overlap). With
//! periodic sync it is not: a member of the new configuration that held
//! such an entry can lose it to one power loss and keep the change before
//! it, and the lost-tail guard then elects it with every voter of the new
//! configuration, none of which holds the entry. The entry is lost while
//! the removed member still holds it on a live disk.
//!
//! So in periodic mode the node counts members by the newest configuration
//! in its log, applied or not (the rule of Raft's paper):
//! - a vote request from a member that configuration does not count gets
//!   no answer (`drops_vote_request`);
//! - a member that configuration removes, while the applied one still
//!   counts it, sends no vote request (`withholds_vote_request`);
//! - a leader takes no append answer from a voter that a pending simple
//!   change removes (`LeavingVoters`), so the old quorum commits only with
//!   members of the new one. A pending joint change needs nothing: no
//!   member reaches the new configuration before the change that leaves
//!   the joint one, which comes after every entry the old quorum
//!   committed.

use prost::Message as _;
use raft::eraftpb::{ConfChange, ConfChangeV2, Entry, EntryType, Message as RaftMessage, MessageType};
use raft::{Changer, GetEntriesContext, JointConfig, Raft, Storage};
use raft_proto::ConfChangeI;

/// The voters of the configuration the newest change in `raft`'s log
/// makes, applied or not. Entries above the applied index are in RAM (the
/// log never evicts them); if raft cannot read them, the applied
/// configuration. O(entries above the applied index).
pub(crate) fn newest_voters<S: Storage>(raft: &Raft<S>) -> JointConfig {
    let log = &raft.raft_log;
    let mut prs = raft.prs().clone();
    let (low, high) = (log.applied + 1, log.last_index() + 1);
    if low < high {
        for e in log.slice(low, high, None, GetEntriesContext::empty(false)).unwrap_or_default() {
            let Some(cc) = conf_change(&e) else { continue };
            let mut changer = Changer::new(&prs);
            let changed = if cc.leave_joint() {
                changer.leave_joint()
            } else if let Some(auto_leave) = cc.enter_joint() {
                changer.enter_joint(auto_leave, &cc.changes)
            } else {
                changer.simple(&cc.changes)
            };
            // A change raft would refuse at apply changes nothing there.
            if let Ok((conf, changes)) = changed {
                prs.apply_conf(conf, changes, e.index);
            }
        }
    }
    prs.conf().voters().clone()
}

/// The configuration change entry `e` holds, if any.
fn conf_change(e: &Entry) -> Option<ConfChangeV2> {
    match e.get_entry_type() {
        EntryType::EntryConfChange => ConfChange::decode(e.data.as_slice()).ok().map(|cc| cc.into_v2()),
        EntryType::EntryConfChangeV2 => ConfChangeV2::decode(e.data.as_slice()).ok(),
        EntryType::EntryNormal => None,
    }
}

fn is_vote_request(m: &RaftMessage) -> bool {
    matches!(m.get_msg_type(), MessageType::MsgRequestVote | MessageType::MsgRequestPreVote)
}

/// `m` asks this member for a (pre-)vote, from a member the newest
/// configuration in its log does not count.
pub(crate) fn drops_vote_request<S: Storage>(raft: &Raft<S>, m: &RaftMessage) -> bool {
    is_vote_request(m) && !newest_voters(raft).contains(m.from)
}

/// `m` is this member's own (pre-)vote request, while the newest
/// configuration in its log removes it and the applied one still counts
/// it. A member that applied its own removal still asks
/// (`group::removed_and_ahead`): raft counts only the voters then.
pub(crate) fn withholds_vote_request<S: Storage>(raft: &Raft<S>, m: &RaftMessage) -> bool {
    is_vote_request(m) && raft.prs().conf().voters().contains(raft.id) && !newest_voters(raft).contains(raft.id)
}

/// The voters a pending simple configuration change removes, as a leader
/// sees them; recomputed only when the applied or the pending index moved.
#[derive(Default)]
pub(crate) struct LeavingVoters {
    /// (applied index, pending conf index) the list is for.
    at: (u64, u64),
    leaving: Vec<u64>,
}

impl LeavingVoters {
    /// The leader `raft` takes no append answer `m` from a voter its
    /// pending simple change removes. O(1) while no change is pending.
    pub(crate) fn drops_append_answer<S: Storage>(&mut self, raft: &Raft<S>, m: &RaftMessage) -> bool {
        if m.get_msg_type() != MessageType::MsgAppendResponse || raft.pending_conf_index <= raft.raft_log.applied {
            return false;
        }
        let at = (raft.raft_log.applied, raft.pending_conf_index);
        if at != self.at {
            self.at = at;
            self.leaving.clear();
            let conf = raft.prs().conf();
            // In a joint configuration the change that leaves it is the
            // one pending: its old quorum is a quorum of both.
            if conf.to_conf_state().voters_outgoing.is_empty() {
                let newest = newest_voters(raft);
                self.leaving.extend(conf.voters().ids().iter().filter(|id| !newest.contains(*id)));
            }
        }
        self.leaving.contains(&m.from)
    }
}
