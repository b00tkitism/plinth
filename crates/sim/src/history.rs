//! What a simulation run recorded that is the harness's own, and the
//! checkers that need no engine: the active-vshard samples, the lost and
//! allowed-lost commits, the notes. The engine's workload records its
//! operations and final reads in the same [`History`] (its `O` and `F`)
//! and judges them with its own checkers (`SimEngine::check`).

use plinth_core::{Key, DcId, GroupId, MoveUnit, NodeId, VShardId};
use std::collections::{BTreeMap, BTreeSet};

/// Which (node, DC, group, vshard) entries reported `Active` at one
/// instant, counting only nodes that could reach a majority of their group.
/// Vshard ids repeat per DC, so the DC is part of the unit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActiveSample {
    /// Simulated time.
    pub at_ns: u64,
    /// The entries.
    pub active: Vec<(NodeId, DcId, GroupId, VShardId)>,
}

/// Everything a run recorded: the workload's operations (`O`) and final
/// reads per key (`F`), and the harness's own records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct History<O, F> {
    /// Client operations in invocation order.
    pub ops: Vec<O>,
    /// Every key of the workload: each must have a final state.
    pub keys: Vec<Key>,
    /// Final state per key.
    pub finals: BTreeMap<Key, F>,
    /// Keys whose home moved to another DC.
    pub moved_homes: BTreeSet<Key>,
    /// Home DC timeline per key: `(at_ns, dc)` in chronological order, from
    /// bootstrap (`at_ns = 0`) through each home move.
    pub key_homes: BTreeMap<Key, Vec<(u64, DcId)>>,
    /// Active-vshard samples (only when the set changed).
    pub active: Vec<ActiveSample>,
    /// Fault and phase notes, for replaying a failure by eye.
    pub notes: Vec<String>,
    /// Committed entries a later leader lacked (leader completeness).
    pub lost_commits: Vec<Violation>,
    /// Committed entries lost the way periodic-sync mode allows: two
    /// members lost power within one sync window.
    pub allowed_losses: Vec<AllowedLoss>,
    /// A rescue on a last copy lost committed entries that copy never had:
    /// outbox entries and acknowledgements too, unlike the others in
    /// `allowed_losses`.
    pub lossy_rescue: bool,
    /// Vshards a restored group's state lacks: they came to the lost group
    /// after what is left of it. And keys that no group has any more, as one
    /// of their move's two was restored from an older copy.
    pub unserved: BTreeSet<MoveUnit>,
    /// What a healthy cluster never finished: operations
    /// (`SimConfig::probe_ops`), and a move or member change the final reads
    /// waited for.
    pub stuck: Vec<Violation>,
    /// Uploads a healthy cluster never finished: such a file holds its
    /// group's snapshots, so its trims, back. Only a lost window of that
    /// group (`allowed_losses`) explains one: S3 has the lost history's
    /// file.
    pub unstored: Vec<(GroupId, Violation)>,
    /// Batches with a time far from the true one (`World::check_times`).
    pub wrong_times: Vec<Violation>,
}

impl<O, F> History<O, F> {
    /// Whether no group has `key` any more, which only a lossy rescue may do.
    pub fn lost(&self, key: Key) -> bool {
        let units = [MoveUnit::VShard(key.vshard()), MoveUnit::Key(key)];
        self.lossy_rescue && units.iter().any(|u| self.unserved.contains(u))
    }
}

impl<O, F> Default for History<O, F> {
    fn default() -> Self {
        History {
            ops: Vec::new(),
            keys: Vec::new(),
            finals: BTreeMap::new(),
            moved_homes: BTreeSet::new(),
            key_homes: BTreeMap::new(),
            active: Vec::new(),
            notes: Vec::new(),
            lost_commits: Vec::new(),
            allowed_losses: Vec::new(),
            lossy_rescue: false,
            unserved: BTreeSet::new(),
            stuck: Vec::new(),
            unstored: Vec::new(),
            wrong_times: Vec::new(),
        }
    }
}

/// One checker failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Violation(pub String);

/// A committed entry lost the way periodic-sync mode allows
/// (`History::allowed_losses`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AllowedLoss {
    /// The group that lost it.
    pub group: GroupId,
    /// When a leader without the entry was seen (simulated ns): the window
    /// lost ends with the power loss before it.
    pub at_ns: u64,
    /// What was lost, for the report.
    pub what: String,
}

impl std::fmt::Display for AllowedLoss {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.what)
    }
}

/// A vshard of a DC is never active in two groups at the same instant.
pub fn check_single_active<O, F>(h: &History<O, F>) -> Vec<Violation> {
    let mut out = Vec::new();
    for s in &h.active {
        let mut owner: BTreeMap<(DcId, VShardId), GroupId> = BTreeMap::new();
        for (node, dc, g, v) in &s.active {
            match owner.get(&(*dc, *v)) {
                Some(other) if other != g => out.push(Violation(format!(
                    "t={}ns: DC{} vshard {} active in groups {} and {} (node {})",
                    s.at_ns, dc.0, v.0, other.0, g.0, node.0
                ))),
                Some(_) => {}
                None => {
                    owner.insert((*dc, *v), *g);
                }
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn two_groups_active_is_reported() {
        let mut h = History::<(), ()>::default();
        h.active.push(ActiveSample {
            at_ns: 5,
            active: vec![(NodeId(1), DcId(1), GroupId(1), VShardId(3)), (NodeId(2), DcId(1), GroupId(1), VShardId(3))],
        });
        assert_eq!(check_single_active(&h), vec![]);
        h.active.push(ActiveSample {
            at_ns: 6,
            active: vec![(NodeId(1), DcId(1), GroupId(1), VShardId(3)), (NodeId(4), DcId(1), GroupId(2), VShardId(3))],
        });
        assert_eq!(check_single_active(&h).len(), 1);
    }

    #[test]
    fn same_vshard_id_in_two_dcs_is_not_a_conflict() {
        let mut h = History::<(), ()>::default();
        h.active.push(ActiveSample {
            at_ns: 5,
            active: vec![(NodeId(1), DcId(1), GroupId(1), VShardId(3)), (NodeId(4), DcId(2), GroupId(9), VShardId(3))],
        });
        assert_eq!(check_single_active(&h), vec![]);
    }
}
