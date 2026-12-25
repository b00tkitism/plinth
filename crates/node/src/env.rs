//! Shared, read-mostly context handed to groups and leaders on each call.

use crate::admission::{MemoryLevel, WriteGate};
use crate::durable::PeriodicNodes;
use crate::fds::DiskReads;
use crate::routing::Routing;
use crate::space::Disks;
use crate::subs::Subs;
use crate::NodeEngine;
use plinth_core::config::EngineConfig;
use plinth_core::control::Admin;
use plinth_core::GroupId;
use std::collections::VecDeque;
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
    /// The room on this engine's disk and its peers'.
    pub disks: &'a Disks,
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
    /// The engines that sync now and then.
    pub periodic: &'a PeriodicNodes,
    /// The engine fenced itself (its helper went silent): leaders propose
    /// nothing of their own.
    pub fenced: bool,
    /// `Clock::checked`.
    pub clock_checked: bool,
    /// The loop is busy (`Input::Load`).
    pub busy: bool,
    /// Bytes of reindex jobs its groups may still hand the helper in this
    /// second (`leader::MERGE_ROOM`; none without a helper).
    pub merge_room: &'a mut usize,
    /// The peer address others reach this engine at.
    pub my_addr: &'a str,
    /// What this engine knew of groups it left.
    pub leaves: &'a crate::leave::Leaves,
}

impl<E: NodeEngine> Env<'_, E> {
    /// `group` waits for a log index to be durable. On an engine that syncs
    /// now and then its own moves at the next syncfs landing: ask for one,
    /// and step the group then. All others move with a message or with the
    /// log's own sync, which step it anyway.
    pub fn wait_for_syncfs(&mut self, group: GroupId) {
        if !self.cfg.sync_on_commit {
            self.syncfs.wait_for(group);
            *self.sync_wanted = true;
        }
    }

    /// How long a batch behind one in flight stays open now, in us.
    pub fn batch_close_us(&self) -> u64 {
        let t = &self.cfg.tune;
        if self.busy { t.batch_close_busy_us } else { t.batch_close_us }
    }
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
    /// Groups whose log wrote since the last call was issued, each once
    /// (`Group::written_mark` takes each off when the next is issued).
    pub wrote: Vec<GroupId>,
}

impl SyncFsMarks {
    /// `group` waits to be stepped at the next landing (its own durable
    /// index moves then).
    pub fn wait_for(&mut self, group: GroupId) {
        if !self.waiting.contains(&group) {
            self.waiting.push(group);
        }
    }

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
        self.wait_for(group);
        false
    }
}

/// Periodic mode: a leader's admin answers held until a quorum of the
/// group's voters holds the entry each answers on disk (the
/// quorum-durable index reached it), oldest first. A local syncfs is not
/// enough: a window both followers lose takes the step back with the
/// next leader, after the helper went on.
#[derive(Debug, Default)]
pub(crate) struct HeldAnswers {
    held: VecDeque<(u64, Admin)>,
}

impl HeldAnswers {
    /// Hold the answer "done" to `admin`, applied at log index `index`.
    pub fn hold(&mut self, admin: Admin, index: u64) {
        self.held.push_back((index, admin));
    }

    pub fn is_empty(&self) -> bool {
        self.held.is_empty()
    }

    /// Move the answers the quorum-durable index `quorum` covers to `out`,
    /// in order.
    pub fn release(&mut self, quorum: u64, out: &mut Vec<Admin>) {
        while self.held.front().is_some_and(|(index, _)| *index <= quorum) {
            if let Some((_, admin)) = self.held.pop_front() {
                out.push(admin);
            }
        }
    }

    /// Every held answer, the leadership ending: each step applied, but
    /// may still be lost with its sync window.
    pub fn drain(&mut self) -> impl Iterator<Item = Admin> + '_ {
        self.held.drain(..).map(|(_, admin)| admin)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An answer goes out once the quorum-durable index reaches its
    /// entry, in order.
    #[test]
    fn a_held_answer_goes_out_once_a_quorum_holds_its_entry() {
        let step = |n: u64| Admin::DropGroup { group: GroupId(n), to: GroupId(0) };
        let mut h = HeldAnswers::default();
        let mut out = Vec::new();
        h.hold(step(1), 5);
        h.hold(step(2), 7);
        h.release(4, &mut out);
        assert!(out.is_empty());
        h.release(6, &mut out);
        assert_eq!((&out, h.is_empty()), (&vec![step(1)], false), "the second waits");
        out.clear();
        h.release(7, &mut out);
        assert_eq!((out, h.is_empty()), (vec![step(2)], true));
    }

    /// The leadership ends: every held answer is handed back, in order.
    #[test]
    fn held_answers_are_drained_in_order() {
        let mut h = HeldAnswers::default();
        let a = Admin::DropGroup { group: GroupId(1), to: GroupId(0) };
        let b = Admin::DropGroup { group: GroupId(2), to: GroupId(0) };
        h.hold(a.clone(), 1);
        h.hold(b.clone(), 2);
        assert_eq!(h.drain().collect::<Vec<_>>(), vec![a, b]);
        assert!(h.is_empty());
    }

    /// A call in flight when the snapshot began waiting covers none of its
    /// writes: only a later one lets it go on.
    #[test]
    fn a_snapshot_goes_on_only_after_a_syncfs_issued_after_it_waited() {
        let g = GroupId(3);
        let mut m = SyncFsMarks { issued: 4, landed: 3, ..SyncFsMarks::default() };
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
