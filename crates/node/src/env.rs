//! Shared, read-mostly context handed to groups and leaders on each call.

use crate::admission::{MemoryLevel, WriteGate};
use crate::fds::DiskReads;
use crate::routing::Routing;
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
    /// Groups whose log wrote since the last call was issued, each once
    /// (`Group::written_mark` takes each off when the next is issued).
    pub wrote: Vec<GroupId>,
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

/// Periodic mode: a leader's admin answers held until the entries they
/// answer are durable, oldest first. Each gets the syncfs calls issued
/// when the leader first sees it held (its mark) and goes out once a
/// later call landed, as a call issued before may not cover its write.
#[derive(Debug, Default)]
pub(crate) struct HeldAnswers {
    held: VecDeque<(Option<u64>, Admin)>,
}

impl HeldAnswers {
    /// Hold the answer "done" to `admin`.
    pub fn hold(&mut self, admin: Admin) {
        self.held.push_back((None, admin));
    }

    pub fn is_empty(&self) -> bool {
        self.held.is_empty()
    }

    /// Mark the new answers, and move those a landed call covers to
    /// `out`, in order. While any waits, `group` waits to be stepped at
    /// the next landing.
    pub fn release(&mut self, marks: &mut SyncFsMarks, group: GroupId, out: &mut Vec<Admin>) {
        for (mark, _) in self.held.iter_mut().filter(|(m, _)| m.is_none()) {
            *mark = Some(marks.issued);
        }
        while self.held.front().is_some_and(|(m, _)| m.is_some_and(|m| marks.landed > m)) {
            if let Some((_, admin)) = self.held.pop_front() {
                out.push(admin);
            }
        }
        if !self.held.is_empty() && !marks.waiting.contains(&group) {
            marks.waiting.push(group);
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

    /// An answer goes out only after a call issued after it was marked
    /// landed; one held later waits for its own, and the group is stepped
    /// at each landing while any waits.
    #[test]
    fn a_held_answer_goes_out_only_after_a_syncfs_issued_after_it_landed() {
        let g = GroupId(3);
        let step = |n: u32| Admin::DropGroup { group: GroupId(n), to: GroupId(0) };
        let mut m = SyncFsMarks { issued: 4, landed: 3, ..SyncFsMarks::default() };
        let mut h = HeldAnswers::default();
        let mut out = Vec::new();
        h.hold(step(1));
        h.release(&mut m, g, &mut out);
        assert!(out.is_empty());
        assert_eq!(m.waiting, vec![g]);
        // The call in flight when it was marked (4) lands: not enough.
        m.landed = 4;
        m.waiting.clear();
        h.hold(step(2));
        h.release(&mut m, g, &mut out);
        assert!(out.is_empty(), "{out:?}");
        // The next one lands: the first goes, the second (marked at 4) too.
        m.issued = 5;
        m.landed = 5;
        h.hold(step(3));
        h.release(&mut m, g, &mut out);
        assert_eq!(out, vec![step(1), step(2)]);
        assert_eq!(m.waiting, vec![g], "the third waits, stepped once");
        m.issued = 6;
        m.landed = 6;
        out.clear();
        m.waiting.clear();
        h.release(&mut m, g, &mut out);
        assert_eq!((out, h.is_empty(), m.waiting.is_empty()), (vec![step(3)], true, true));
    }

    /// The leadership ends: every held answer is handed back, in order.
    #[test]
    fn held_answers_are_drained_in_order() {
        let mut h = HeldAnswers::default();
        let a = Admin::DropGroup { group: GroupId(1), to: GroupId(0) };
        let b = Admin::DropGroup { group: GroupId(2), to: GroupId(0) };
        h.hold(a.clone());
        h.hold(b.clone());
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
