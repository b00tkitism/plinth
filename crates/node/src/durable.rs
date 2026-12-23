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
use raft::JointConfig;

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

    /// The quorum-durable index of `voters` for the leader `me` of `term`:
    /// the highest index a majority of them holds on disk, of both halves
    /// of a joint configuration (0 with no voters). The leader holds `own`
    /// (an index and its entry's term), counted only as an entry of `term`
    /// (else it may be of a tail it held as a follower that its log has
    /// since replaced); every other voter holds what it reported, capped at
    /// its `matched` index. Runs on every step while something waits, so it
    /// allocates nothing.
    pub fn mark(&self, me: u64, own: (u64, u64), term: u64, voters: &JointConfig, matched: impl Fn(u64) -> u64) -> u64 {
        let durable = |id: u64| {
            if id == me {
                return if own.1 == term { own.0 } else { 0 };
            }
            self.by_member.get(&id).copied().unwrap_or(0).min(matched(id))
        };
        // The library does not export its vote results: this one is "won".
        let won = voters.vote_result(|_| Some(true));
        let quorum_holds = |index: u64| voters.vote_result(|id| Some(durable(id) >= index)) == won;
        // The answer is one of the voters' indexes; only a higher one than
        // the best so far needs a count.
        voters.ids().iter().map(durable).fold(0, |best, index| if index > best && quorum_holds(index) { index } else { best })
    }
}

#[cfg(test)]
mod tests {
    use raft::eraftpb::ConfState;

    use super::*;

    /// The voters of a configuration, `outgoing` empty outside a joint one.
    fn conf(voters: &[u64], outgoing: &[u64]) -> JointConfig {
        let cs = ConfState { voters: voters.to_vec(), voters_outgoing: outgoing.to_vec(), ..ConfState::default() };
        let store = raft::storage::MemStorage::new_with_conf_state(cs);
        let log = slog::Logger::root(slog::Discard, slog::o!());
        let raw = raft::RawNode::new(&raft::Config::new(1), store, &log).unwrap();
        raw.raft.prs().conf().voters().clone()
    }

    /// The mark of `conf` when voter `id` holds `at[id]` on disk (1 leads).
    fn mark_at(voters: &[u64], outgoing: &[u64], at: &[u64]) -> u64 {
        let mut r = DurableReports::default();
        for (id, index) in at.iter().enumerate().skip(2) {
            r.report(id as u64, *index, 2, 2);
        }
        r.mark(1, (at[1], 2), 2, &conf(voters, outgoing), |_| u64::MAX)
    }

    /// A majority's index: the middle of three, the leader's own with one
    /// voter, the third highest of four and of five.
    #[test]
    fn a_majority_holds_the_middle_index() {
        let at = [0, 9, 5, 7, 2, 4];
        assert_eq!(mark_at(&[1, 2, 3], &[], &at), 7);
        assert_eq!(mark_at(&[1], &[], &at), 9);
        assert_eq!(mark_at(&[1, 2, 3, 4], &[], &at), 5);
        assert_eq!(mark_at(&[1, 2, 3, 4, 5], &[], &at), 5);
        assert_eq!(mark_at(&[1, 2, 3], &[], &[0; 4]), 0, "nobody holds anything");
    }

    /// A joint configuration needs a majority of each half.
    #[test]
    fn a_joint_configuration_takes_the_lower_half() {
        let at = [0, 9, 8, 1, 1];
        assert_eq!(mark_at(&[1, 2, 3], &[1, 3, 4], &at), 1);
        assert_eq!(mark_at(&[1, 2, 4], &[1, 2, 3], &at), 8);
        assert_eq!(mark_at(&[1, 2, 3], &[4], &at), 1, "the outgoing half is one voter");
    }

    /// Every way three and four voters can hold indexes, joint or not:
    /// the mark is the highest index that a majority of each half holds.
    #[test]
    fn the_mark_is_the_highest_index_both_halves_hold() {
        let held = |ids: &[u64], at: &[u64], index: u64| ids.iter().filter(|id| at[**id as usize] >= index).count() * 2 > ids.len();
        for (voters, outgoing) in [(&[1, 2, 3][..], &[][..]), (&[1, 2, 3, 4], &[]), (&[1, 2, 3], &[1, 2, 4]), (&[1, 2], &[3, 4])] {
            for n in 0..4u64.pow(4) {
                let at = [0, n % 4, n / 4 % 4, n / 16 % 4, n / 64];
                let want = (1..4).filter(|i| held(voters, &at, *i) && (outgoing.is_empty() || held(outgoing, &at, *i))).max().unwrap_or(0);
                assert_eq!(mark_at(voters, outgoing, &at), want, "{voters:?} {outgoing:?} {at:?}");
            }
        }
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
