//! Shared, read-mostly context handed to groups and leaders on each call.

use crate::admission::{MemoryLevel, WriteGate};
use crate::fds::DiskReads;
use crate::routing::Routing;
use crate::subs::Subs;
use crate::NodeEngine;
use plinth_core::config::EngineConfig;
use plinth_core::GroupId;
use plinth_log::RaftLog;
use raft::RawNode;

/// A group member's Raft node over its log.
pub(crate) type Raw = RawNode<RaftLog>;

/// Process-wide context.
pub(crate) struct Env<'a, E: NodeEngine> {
    /// Configuration.
    pub cfg: &'a EngineConfig,
    /// Map, members and key homes.
    pub routing: &'a mut Routing,
    /// Memory pressure of the process.
    pub memory: MemoryLevel,
    /// The engine's client write gate.
    pub gate: &'a mut WriteGate,
    /// The engine's read cache (leaders only).
    pub cache: &'a mut E::Cache,
    /// The engine's open read handles and read job slots.
    pub disk: &'a mut DiskReads,
    /// Client push subscriptions: leaders feed them.
    pub subs: &'a mut Subs<E::Push>,
    /// Periodic mode: a log write completed that no syncfs issued since
    /// covers (`Node::start_syncfs`).
    pub sync_wanted: &'a mut bool,
    /// Periodic mode: the syncfs calls issued and landed, and the leaders
    /// waiting for one (`SyncFsMarks`).
    pub syncfs: &'a mut SyncFsMarks,
    /// The engine fenced itself (its helper went silent): leaders propose
    /// nothing of their own.
    pub fenced: bool,
}

/// Periodic mode's syncfs calls, numbered from 1 as they are issued. A
/// leader whose snapshot needs one issued after its writes notes `issued`
/// and waits until `landed` passes it.
#[derive(Debug, Default)]
pub(crate) struct SyncFsMarks {
    /// Calls issued.
    pub issued: u64,
    /// The number of the last call that ended without an error.
    pub landed: u64,
    /// Groups to step when the next call lands.
    pub waiting: Vec<GroupId>,
}

impl SyncFsMarks {
    /// For `group`, whose snapshot waits: true once a call issued after
    /// the first ask (`since`, noted then) landed, and `since` is cleared.
    /// Until then it waits to be stepped at the next landing, as a call
    /// issued before the ask may land first.
    pub fn landed_since(&mut self, since: &mut Option<u64>, group: GroupId) -> bool {
        let after = *since.get_or_insert(self.issued);
        if self.landed > after {
            *since = None;
            return true;
        }
        if !self.waiting.contains(&group) {
            self.waiting.push(group);
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A call in flight when the snapshot began waiting covers none of its
    /// writes: only a later one lets it go on.
    #[test]
    fn a_snapshot_goes_on_only_after_a_syncfs_issued_after_it_waited() {
        let g = GroupId(3);
        let mut m = SyncFsMarks { issued: 4, landed: 3, waiting: Vec::new() };
        let mut since = None;
        assert!(!m.landed_since(&mut since, g));
        assert_eq!((since, m.waiting.clone()), (Some(4), vec![g]));
        assert!(!m.landed_since(&mut since, g));
        assert_eq!(m.waiting, vec![g], "asked once");
        // The call in flight (4) lands and steps it: not enough.
        m.landed = 4;
        m.waiting.clear();
        assert!(!m.landed_since(&mut since, g));
        assert_eq!((since, m.waiting.clone()), (Some(4), vec![g]), "waits on");
        m.issued = 5;
        m.landed = 5;
        assert!(m.landed_since(&mut since, g));
        assert_eq!(since, None);
    }
}
