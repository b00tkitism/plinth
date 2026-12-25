//! The room on the engines' disks (docs/DESIGN.md, "A disk that fills up"):
//! what this engine's helper says of its own disk, and what each peer says
//! of its own once a second (`PeerMsg::Beat`).

use crate::raft_id::from_raft;
use plinth_core::control::DiskSpace;
use plinth_core::{GroupId, NodeId};
use raft::{ProgressTracker, StateRole, Storage};

/// Disk levels by engine.
#[derive(Debug, Default)]
pub(crate) struct Disks {
    /// The engines whose disk is filling up; one not here has room, or
    /// never said. Mostly empty.
    short: Vec<(NodeId, DiskSpace)>,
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
    /// `lag` entries behind, whose disk is not at `Stop`.
    pub fn successor<S: Storage>(&self, group: GroupId, raft: &raft::Raft<S>, lag: u64) -> Option<NodeId> {
        if raft.state != StateRole::Leader || raft.lead_transferee.is_some() {
            return None;
        }
        let (prs, last) = (raft.prs(), raft.raft_log.last_index());
        prs.iter()
            .filter(|(id, p)| **id != raft.id && p.recent_active && last.saturating_sub(p.matched) <= lag && prs.conf().voters().contains(**id))
            .map(|(id, p)| (p.matched, from_raft(group, *id)))
            .filter(|(_, node)| !self.stops(*node))
            .max_by_key(|(matched, node)| (*matched, std::cmp::Reverse(*node)))
            .map(|(_, node)| node)
    }
}
