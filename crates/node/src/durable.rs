//! Periodic sync's quorum-durable index: how far a quorum of a group's
//! voters holds its log on disk.
//!
//! After each `syncfs` lands, a follower reports to its group's leader
//! the last log index it covered, with that entry's term
//! (`PeerMsg::Durable`). The leader counts a report only of its own term
//! (the entry is then the leader's, and so is every one before it) and
//! only up to that member's matched index. With its own durable index it
//! computes the highest index a majority of the voters holds, of both
//! halves of a joint configuration. Nothing closes, is put in place or
//! is uploaded above it (`files::Writer::set_durable`), so a power loss
//! of any members that leaves a quorum able to elect a leader never
//! leaves a closed object of a history the group lost.

use plinth_core::FastMap;
use raft::eraftpb::ConfState;

/// The reports of this leadership's followers.
#[derive(Debug, Default)]
pub(crate) struct DurableReports {
    /// By member: the highest index it reported durable in this term.
    by_member: FastMap<u64, u64>,
}

impl DurableReports {
    /// A follower `from` holds `index` (of `term`) on disk. Counted only
    /// if `term` is the leader's `own_term`: an entry of an older term
    /// may be of a tail the leader's log replaced.
    pub fn report(&mut self, from: u64, index: u64, term: u64, own_term: u64) {
        if term != own_term {
            return;
        }
        let at = self.by_member.entry(from).or_insert(0);
        *at = (*at).max(index);
    }

    /// The durable index `id` last reported (tests).
    #[cfg(test)]
    pub fn reported(&self, id: u64) -> Option<u64> {
        self.by_member.get(&id).copied()
    }

    /// The quorum-durable index of configuration `conf` for the leader
    /// `me` of `term`: it holds `own` (an index and its entry's term) on
    /// disk, counted only as an entry of `term` (else it may be of a tail
    /// it held as a follower that its log has since replaced); every other
    /// voter holds what it reported, capped at its `matched` index.
    pub fn mark(&self, me: u64, own: (u64, u64), term: u64, conf: &ConfState, matched: impl Fn(u64) -> u64) -> u64 {
        let durable = |id: u64| {
            if id == me {
                return if own.1 == term { own.0 } else { 0 };
            }
            self.by_member.get(&id).copied().unwrap_or(0).min(matched(id))
        };
        quorum_index(&conf.voters, &conf.voters_outgoing, durable)
    }
}

/// The highest index held by a majority of `incoming` and, in a joint
/// configuration, of `outgoing` too, each voter holding `durable(id)`.
pub(crate) fn quorum_index(incoming: &[u64], outgoing: &[u64], durable: impl Fn(u64) -> u64) -> u64 {
    majority_index(incoming, &durable).min(majority_index(outgoing, &durable))
}

/// The highest index a majority of `voters` holds; no limit for an empty
/// set (the outgoing half outside a joint configuration).
/// A voter's index counts if a majority holds at least as much; the
/// highest such is the answer (a few voters: no sort, no allocation).
fn majority_index(voters: &[u64], durable: &impl Fn(u64) -> u64) -> u64 {
    if voters.is_empty() {
        return u64::MAX;
    }
    let majority = voters.len() / 2 + 1;
    let held_by = |index: u64| voters.iter().filter(|id| durable(**id) >= index).count();
    voters.iter().map(|id| durable(*id)).filter(|index| held_by(*index) >= majority).max().unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn conf(voters: &[u64], outgoing: &[u64]) -> ConfState {
        ConfState { voters: voters.to_vec(), voters_outgoing: outgoing.to_vec(), ..ConfState::default() }
    }

    /// A majority's index: the middle of three, the leader's own with one
    /// voter, the second highest of four and the third of five.
    #[test]
    fn a_majority_holds_the_middle_index() {
        let at = |id: u64| [0, 9, 5, 7, 2, 4][id as usize];
        assert_eq!(quorum_index(&[1, 2, 3], &[], at), 7);
        assert_eq!(quorum_index(&[1], &[], at), 9);
        assert_eq!(quorum_index(&[1, 2, 3, 4], &[], at), 5);
        assert_eq!(quorum_index(&[1, 2, 3, 4, 5], &[], at), 5);
    }

    /// A joint configuration needs a majority of each half.
    #[test]
    fn a_joint_configuration_takes_the_lower_half() {
        let at = |id: u64| [0, 9, 8, 1, 1][id as usize];
        assert_eq!(quorum_index(&[1, 2, 3], &[1, 3, 4], at), 1);
        assert_eq!(quorum_index(&[1, 2, 4], &[1, 2, 3], at), 8);
    }

    /// Only reports of the leader's term count, the highest of each
    /// member, capped at its matched index; a voter that never reported
    /// holds nothing.
    #[test]
    fn reports_count_in_the_leaders_term_up_to_the_match() {
        let mut r = DurableReports::default();
        r.report(2, 30, 1, 2);
        assert_eq!(r.mark(1, (40, 2), 2, &conf(&[1, 2, 3], &[]), |_| 40), 0, "an older term's report");
        r.report(2, 20, 2, 2);
        r.report(2, 12, 2, 2);
        assert_eq!(r.mark(1, (40, 2), 2, &conf(&[1, 2, 3], &[]), |_| 40), 20, "the highest report");
        assert_eq!(r.mark(1, (40, 2), 2, &conf(&[1, 2, 3], &[]), |_| 15), 15, "capped at the match");
        assert_eq!(r.mark(1, (10, 2), 2, &conf(&[1, 2, 3], &[]), |_| 40), 10, "the leader's own is lower");
        // One silent voter of three: the other two still make the mark.
        r.report(3, 25, 2, 2);
        assert_eq!(r.mark(1, (40, 2), 2, &conf(&[1, 2, 3], &[]), |_| 40), 25);
        // The leader's own index counts only as an entry of its term.
        assert_eq!(r.mark(1, (40, 1), 2, &conf(&[1, 2, 3], &[]), |_| 40), 20, "the leader's own of an older term");
        // A learner's report does not count: only voters make the mark.
        r.report(4, 99, 2, 2);
        assert_eq!(r.mark(1, (40, 2), 2, &conf(&[1, 2, 3], &[]), |_| 99), 25);
    }
}
