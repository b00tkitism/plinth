//! Restore of 1-voter groups whose engine died: the detector. A group with
//! one voter is due once that voter's helper has been missing from etcd
//! (its registration lease ran out) for `restore_after_ms` without a
//! break. The decision is a pure function of the etcd view and a clock;
//! the restore itself (a new group on another engine, from the dead
//! group's newest verified snapshot in S3, fenced through the map) runs
//! the steps elsewhere.

use plinth_directory::ClusterView;
use plinth_core::{GroupId, NodeId};
use std::collections::BTreeMap;

/// When each 1-voter group's voter was first seen missing.
#[derive(Debug, Default)]
pub struct Detector {
    missing_since: BTreeMap<GroupId, (NodeId, u64)>,
}

impl Detector {
    /// The 1-voter groups of `view` whose voter has been missing for at
    /// least `after_ms` at `now_ms`, with that voter. A voter seen again,
    /// a group that changed voter or left the view, starts over. A group
    /// that owns no vshard is not due: nothing would be served.
    pub fn due(&mut self, view: &ClusterView, now_ms: u64, after_ms: u64) -> Vec<(GroupId, NodeId)> {
        let serving: std::collections::BTreeSet<GroupId> = view.map.values().map(|(g, _)| *g).collect();
        let lone_missing: BTreeMap<GroupId, NodeId> = view
            .groups
            .iter()
            .filter_map(|(g, m)| match m.voters.as_slice() {
                [v] if !view.helpers.contains_key(v) && serving.contains(g) => Some((*g, *v)),
                _ => None,
            })
            .collect();
        self.missing_since.retain(|g, (v, _)| lone_missing.get(g) == Some(v));
        let mut due = Vec::new();
        for (g, v) in lone_missing {
            let (_, since) = *self.missing_since.entry(g).or_insert((v, now_ms));
            if now_ms.saturating_sub(since) >= after_ms {
                due.push((g, v));
            }
        }
        due
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::{MapEpoch, VShardId};
    use plinth_directory::keys::GroupMembers;

    fn view(groups: &[(u32, &[u64])], helpers: &[u64]) -> ClusterView {
        let mut v = ClusterView::default();
        for (g, voters) in groups {
            v.groups.insert(GroupId(*g), GroupMembers { voters: voters.iter().map(|n| NodeId(*n)).collect(), learners: vec![] });
            v.map.insert(VShardId(*g as u16), (GroupId(*g), MapEpoch(1)));
        }
        for n in helpers {
            v.helpers.insert(NodeId(*n), format!("h{n}:1"));
        }
        v
    }

    #[test]
    fn a_lone_voter_missing_for_the_timeout_makes_its_group_due() {
        let mut d = Detector::default();
        let all = view(&[(1, &[1]), (2, &[2]), (3, &[1, 2, 3])], &[1, 2, 3]);
        assert!(d.due(&all, 0, 30_000).is_empty());
        let gone = view(&[(1, &[1]), (2, &[2]), (3, &[1, 2, 3])], &[2, 3]);
        assert!(d.due(&gone, 1_000, 30_000).is_empty(), "missing since 1 s");
        assert!(d.due(&gone, 30_999, 30_000).is_empty());
        assert_eq!(d.due(&gone, 31_000, 30_000), vec![(GroupId(1), NodeId(1))], "a 3-voter group is never due");
        // Back for a moment: the timeout starts over.
        assert!(d.due(&all, 32_000, 30_000).is_empty());
        assert!(d.due(&gone, 33_000, 30_000).is_empty());
        assert_eq!(d.due(&gone, 63_000, 30_000), vec![(GroupId(1), NodeId(1))]);
    }

    #[test]
    fn a_group_with_a_new_voter_or_no_vshard_starts_over_or_is_never_due() {
        let mut d = Detector::default();
        assert!(d.due(&view(&[(1, &[1])], &[]), 0, 10).is_empty());
        // Restored elsewhere meanwhile: a new voter, missing too, counts anew.
        assert!(d.due(&view(&[(1, &[4])], &[]), 20, 10).is_empty());
        assert_eq!(d.due(&view(&[(1, &[4])], &[]), 30, 10), vec![(GroupId(1), NodeId(4))]);
        // A group the map gives nothing.
        let mut empty = view(&[(1, &[1])], &[]);
        empty.map.clear();
        assert!(d.due(&empty, 0, 0).is_empty());
        assert!(d.missing_since.is_empty(), "forgotten once not missing");
    }
}
