//! The engines' disks: how much room they have, and which are slow
//! (docs/DESIGN.md, "A disk that fills up", "A slow disk"). An engine knows
//! of its own from its helper and its log writes, and each peer says so of
//! its own once a second (`PeerMsg::Beat`).

use crate::raft_id::from_raft;
use plinth_core::control::DiskSpace;
use plinth_core::{GroupId, NodeId};
use raft::{ProgressTracker, StateRole, Storage};

/// An engine where a log write waits this long for the disk has a slow one.
pub(crate) const SLOW_MS: u64 = 1_000;

/// Its disk counts as slow until so long after the last such write. No
/// leadership comes to it in that time, so groups are not passed round.
pub(crate) const SLOW_FOR_MS: u64 = 60_000;

/// An engine that did not hear for this long that its helper is in touch with
/// etcd and S3 (`ToEngine::InTouch`) is unfit to lead: longer than a restart of
/// the helper takes.
pub(crate) const UNFIT_MS: u64 = 4 * 60_000;

/// After this long it hands its groups over: if etcd or S3 is away for all, the
/// others have said so by then (each notices at another moment). And it is
/// before the planner replaces the engine's members (10 minutes), whom it would
/// not hear of.
pub(crate) const UNFIT_LEAVES_MS: u64 = UNFIT_MS + 2 * 60_000;

/// How long the log of one member has waited for this engine's disk: the
/// newest entry when the wait began, and the ticks since. A process that
/// stood still did not wait for its disk, so it is not measured by the clock.
#[derive(Debug, Default)]
pub(crate) struct DiskWait {
    entry: u64,
    ticks: u64,
}

impl DiskWait {
    /// At a tick, the log's last entry is `last`, and up to `persisted` it is
    /// on disk. A new leader may have cut the entry waited for.
    pub fn tick(&mut self, last: u64, persisted: u64) {
        if self.entry.min(last) > persisted {
            self.ticks += 1;
        } else {
            *self = Self { entry: last, ticks: 0 };
        }
    }

    /// The length of the wait, with ticks of `tick_ms`.
    pub fn ms(&self, tick_ms: u64) -> u64 {
        self.ticks.saturating_mul(tick_ms)
    }
}

/// What is known of each engine's disk.
#[derive(Debug, Default)]
pub(crate) struct Disks {
    /// The engines whose disk is filling up; one not here has room, or
    /// never said. Mostly empty.
    short: Vec<(NodeId, DiskSpace)>,
    /// The engines whose disk is slow.
    slow: Vec<NodeId>,
    /// Those whose helper is not in touch with etcd or S3.
    unfit: Vec<NodeId>,
    /// This engine is unfit for long (`UNFIT_LEAVES_MS`).
    pub leaves: bool,
}

/// Put `node` on `list` or take it off. True if that changed it.
fn note(list: &mut Vec<NodeId>, node: NodeId, on: bool) -> bool {
    if list.contains(&node) == on {
        return false;
    }
    match on {
        true => list.push(node),
        false => list.retain(|n| *n != node),
    }
    true
}

impl Disks {
    /// Note the level of `node`. True if it changed.
    pub fn set(&mut self, node: NodeId, level: DiskSpace) -> bool {
        let old = self.level(node);
        if old == level {
            return false;
        }
        self.short.retain(|(n, _)| *n != node);
        if level != DiskSpace::Ok {
            self.short.push((node, level));
        }
        true
    }

    /// The level of `node`.
    pub fn level(&self, node: NodeId) -> DiskSpace {
        self.short.iter().find(|(n, _)| *n == node).map_or(DiskSpace::Ok, |(_, l)| *l)
    }

    /// Whether the disk of `node` is at `Stop`.
    pub fn stops(&self, node: NodeId) -> bool {
        self.level(node) == DiskSpace::Stop
    }

    /// Note whether the disk of `node` is slow. True if that changed.
    pub fn set_slow(&mut self, node: NodeId, slow: bool) -> bool {
        note(&mut self.slow, node, slow)
    }

    /// Note whether the helper of `node` is out of touch. True if that changed.
    pub fn set_unfit(&mut self, node: NodeId, unfit: bool) -> bool {
        note(&mut self.unfit, node, unfit)
    }

    /// Whether the helper of `node` is out of touch with etcd or S3.
    pub fn is_unfit(&self, node: NodeId) -> bool {
        self.unfit.contains(&node)
    }

    /// Whether `node` could do no better as a leader than one that hands over
    /// for its slow disk or its helper.
    pub fn no_better(&self, node: NodeId) -> bool {
        self.is_slow(node) || self.is_unfit(node)
    }

    /// Whether the disk of `node` is slow.
    pub fn is_slow(&self, node: NodeId) -> bool {
        self.slow.contains(&node)
    }

    /// Whether the disk of one of the `voters` of `group` fills up.
    pub fn one_short(&self, group: GroupId, voters: &ProgressTracker) -> bool {
        !self.short.is_empty() && voters.conf().voters().ids().iter().any(|id| self.level(from_raft(group, id)) != DiskSpace::Ok)
    }

    /// Whether `group` takes no new writes: its voters with a disk below
    /// `Stop` are too few to commit them. Every write would go to the full
    /// disks too, until the engines on them end.
    pub fn too_full(&self, group: GroupId, voters: &ProgressTracker) -> bool {
        if self.short.iter().all(|(_, l)| *l != DiskSpace::Stop) {
            return false;
        }
        let with_room = voters.conf().voters().ids().iter().filter(|id| !self.stops(from_raft(group, *id))).collect();
        !voters.has_quorum(&with_room)
    }

    /// The voter that takes the leadership of `group` over from this
    /// engine, if it leads: the most caught-up one in touch with it, at most
    /// `lag` entries behind, whose disk is not at `Stop`. One on a slow disk,
    /// or whose helper is out of touch, only if there is no other.
    pub fn successor<S: Storage>(&self, group: GroupId, raft: &raft::Raft<S>, lag: u64) -> Option<NodeId> {
        if raft.state != StateRole::Leader || raft.lead_transferee.is_some() {
            return None;
        }
        let (prs, last) = (raft.prs(), raft.raft_log.last_index());
        prs.iter()
            .filter(|(id, p)| **id != raft.id && p.recent_active && last.saturating_sub(p.matched) <= lag && prs.conf().voters().contains(**id))
            .map(|(id, p)| (p.matched, from_raft(group, *id)))
            .filter(|(_, node)| !self.stops(*node))
            .max_by_key(|(matched, node)| (!self.no_better(*node), *matched, std::cmp::Reverse(*node)))
            .map(|(_, node)| node)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_log_waits_for_its_disk_while_the_same_entry_is_not_on_it() {
        let mut w = DiskWait::default();
        for i in 1..=100 {
            // Each entry is on disk by the next tick, and one is always on
            // its way.
            w.tick(i + 1, i);
        }
        assert_eq!(w.ms(25), 0);
        (0..40).for_each(|i| w.tick(200 + i, 100));
        assert_eq!(w.ms(25), 1_000);
        w.tick(300, 200);
        assert_eq!(w.ms(25), 0, "the entry waited for is on disk");
    }

    /// A new leader cuts the entry waited for: what is left is on disk.
    #[test]
    fn a_log_does_not_wait_for_an_entry_that_was_cut() {
        let mut w = DiskWait::default();
        (0..40).for_each(|_| w.tick(20, 10));
        assert!(w.ms(25) > 0);
        w.tick(12, 12);
        assert_eq!(w.ms(25), 0);
        w.tick(12, 12);
        assert_eq!(w.ms(25), 0);
    }
}
