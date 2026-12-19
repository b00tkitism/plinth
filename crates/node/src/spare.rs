//! The node's spare-time work (`Machine::idle`): groups whose follower
//! copy applies only with spare time (`FollowerApply::Spare`), and copies
//! given up that wait to be built again.
//!
//! Fresh copies (no older than a read may wait) go first, in turn: they
//! are the ones that serve reads, and keeping them fresh is what spare
//! time buys. A copy behind gets spare time only when no fresh one wants
//! any, and then always the first behind: all that is left goes to one
//! copy, which so catches up, instead of being spread over every copy and
//! leaving all of them behind. A given-up copy is built again only when
//! neither wants any and every copy is fresh, one at a time
//! (`Node::copies_behind`).

use plinth_core::GroupId;
use std::collections::VecDeque;

/// What a spare-time slice does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Slice {
    /// Apply some of this group's copy's backlog.
    Apply(GroupId),
    /// Build this group's given-up copy again.
    Rebuild(GroupId),
}

/// The queues. A group is in at most one of `fresh` and `behind`
/// (`Group::spare_queued`), and at most once in `rebuild`
/// (`Group::rebuild_queued`).
#[derive(Debug, Default)]
pub(crate) struct SpareQueues {
    fresh: VecDeque<GroupId>,
    behind: VecDeque<GroupId>,
    rebuild: VecDeque<GroupId>,
}

impl SpareQueues {
    /// Whether any slice is waiting; with `may_rebuild` false a waiting
    /// rebuild does not count.
    pub(crate) fn wants(&self, may_rebuild: bool) -> bool {
        !self.fresh.is_empty() || !self.behind.is_empty() || (may_rebuild && !self.rebuild.is_empty())
    }

    /// A group's copy has spare-time work: it waits at the end of its class.
    pub(crate) fn queue(&mut self, id: GroupId, fresh: bool) {
        if fresh {
            self.fresh.push_back(id);
        } else {
            self.behind.push_back(id);
        }
    }

    /// A group served a slice and still has work: a fresh copy waits for
    /// its next turn, a copy behind keeps the front.
    pub(crate) fn requeue(&mut self, id: GroupId, fresh: bool) {
        if fresh {
            self.fresh.push_back(id);
        } else {
            self.behind.push_front(id);
        }
    }

    /// A given-up copy may be built again.
    pub(crate) fn queue_rebuild(&mut self, id: GroupId) {
        self.rebuild.push_back(id);
    }

    /// The next slice: a fresh copy's, else the first copy behind, else
    /// (`may_rebuild`) a rebuild.
    pub(crate) fn next(&mut self, may_rebuild: bool) -> Option<Slice> {
        if let Some(id) = self.fresh.pop_front().or_else(|| self.behind.pop_front()) {
            return Some(Slice::Apply(id));
        }
        if may_rebuild {
            return self.rebuild.pop_front().map(Slice::Rebuild);
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: GroupId = GroupId(1);
    const B: GroupId = GroupId(2);
    const C: GroupId = GroupId(3);

    #[test]
    fn fresh_copies_go_before_copies_behind() {
        let mut q = SpareQueues::default();
        q.queue(A, false);
        q.queue(B, true);
        q.queue(C, true);
        assert_eq!(q.next(true), Some(Slice::Apply(B)));
        q.requeue(B, true);
        assert_eq!(q.next(true), Some(Slice::Apply(C)), "fresh copies take turns");
        assert_eq!(q.next(true), Some(Slice::Apply(B)));
        assert_eq!(q.next(true), Some(Slice::Apply(A)), "behind only once no fresh copy waits");
        assert_eq!(q.next(true), None);
    }

    #[test]
    fn the_first_copy_behind_keeps_the_front_until_it_is_fresh() {
        let mut q = SpareQueues::default();
        q.queue(A, false);
        q.queue(B, false);
        for _ in 0..5 {
            assert_eq!(q.next(true), Some(Slice::Apply(A)));
            q.requeue(A, false);
        }
        assert_eq!(q.next(true), Some(Slice::Apply(A)));
        q.requeue(A, true);
        assert_eq!(q.next(true), Some(Slice::Apply(A)), "fresh now: before B");
        assert_eq!(q.next(true), Some(Slice::Apply(B)));
    }

    #[test]
    fn a_rebuild_waits_for_every_copy_and_its_turn() {
        let mut q = SpareQueues::default();
        q.queue_rebuild(C);
        q.queue(A, true);
        q.queue(B, false);
        assert!(q.wants(false));
        assert_eq!(q.next(true), Some(Slice::Apply(A)));
        assert_eq!(q.next(true), Some(Slice::Apply(B)));
        assert!(!q.wants(false), "only a rebuild waits");
        assert_eq!(q.next(false), None, "not while another rebuild loads");
        assert!(q.wants(true));
        assert_eq!(q.next(true), Some(Slice::Rebuild(C)));
        assert!(!q.wants(true));
    }
}
