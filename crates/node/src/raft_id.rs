//! Raft member ids. raft-rs puts the sender's and receiver's ids in every
//! message as varints, and a node id holds its DC in its top 16 bits
//! (`NodeId::in_dc`), so as a raft id it costs 7 bytes each time. A group
//! numbers its members by its own DC instead: a node in the group's DC is
//! its number inside the DC (one byte below 128), any other node its full
//! id (a cross-DC member; its DC part keeps it at or above 2^48, clear of
//! every number). Both ways are pure functions of the group and the id:
//! nothing is stored, so a restart, a snapshot or a joint configuration
//! reads the same ids raft wrote.
//!
//! Every raft id the node hands raft or takes from it passes through here.
//! A node id outside every DC (below 2^48) cannot be a member of a group
//! that has a DC: it would read back as that DC's node (`valid_members`
//! refuses it first).

use plinth_core::{GroupId, NodeId};
use raft::eraftpb::ConfState;
use std::collections::BTreeSet;

/// `node`'s raft id in `group`.
pub(crate) fn to_raft(group: GroupId, node: NodeId) -> u64 {
    match group.dc() {
        Some(dc) if node.is_in(dc) => node.number(),
        _ => node.0,
    }
}

/// The node of raft id `id` in `group` (0, raft's "none", stays 0).
pub(crate) fn from_raft(group: GroupId, id: u64) -> NodeId {
    match group.dc() {
        Some(dc) if id != 0 && id <= GroupId::IN_DC_MAX => NodeId::in_dc(dc, id).unwrap_or(NodeId(id)),
        _ => NodeId(id),
    }
}

/// Refuse members that `to_raft` cannot tell apart in `group` (a node id
/// outside every DC in a group that has one, or 0), and one named twice, which
/// would count as two.
pub(crate) fn valid_members(group: GroupId, voters: &[NodeId], learners: &[NodeId]) -> Result<(), String> {
    let mut seen = BTreeSet::new();
    for n in voters.iter().chain(learners) {
        if n.0 == 0 || (group.dc().is_some() && n.dc().is_none()) {
            return Err(format!("node id {} is in no DC's range: node ids are dc << 48 | n, n from 1 (NodeId::in_dc)", n.0));
        }
        if !seen.insert(n) {
            return Err(format!("node {} is named twice", n.0));
        }
    }
    Ok(())
}

/// Raft ids of `nodes` in `group`.
pub(crate) fn to_raft_all(group: GroupId, nodes: &[NodeId]) -> Vec<u64> {
    nodes.iter().map(|n| to_raft(group, *n)).collect()
}

/// Every member of `cs` (voters, learners, the outgoing voters and
/// learners of a joint configuration), as node ids, sorted, once each.
pub(crate) fn members_of(group: GroupId, cs: &ConfState) -> Vec<NodeId> {
    let ids = cs.voters.iter().chain(&cs.learners).chain(&cs.voters_outgoing).chain(&cs.learners_next);
    let mut all: Vec<NodeId> = ids.map(|id| from_raft(group, *id)).collect();
    all.sort();
    all.dedup();
    all
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::DcId;

    fn node(dc: u16, n: u64) -> NodeId {
        NodeId::in_dc(DcId(dc), n).unwrap()
    }

    fn group(dc: u16, n: u64) -> GroupId {
        GroupId::in_dc(DcId(dc), n).unwrap()
    }

    #[test]
    fn a_member_in_the_groups_dc_is_its_number_and_fits_one_varint_byte() {
        let g = group(1, 7);
        for n in 1..=127 {
            assert_eq!(to_raft(g, node(1, n)), n);
            assert_eq!(from_raft(g, n), node(1, n));
        }
        // The point of the mapping: the ids raft-rs writes in every message.
        let m = raft::eraftpb::Message { from: to_raft(g, node(1, 3)), to: to_raft(g, node(1, 2)), ..Default::default() };
        let full = raft::eraftpb::Message { from: node(1, 3).0, to: node(1, 2).0, ..Default::default() };
        use prost::Message as _;
        assert_eq!(m.encoded_len(), 4, "from and to: a tag and one byte each");
        assert_eq!(full.encoded_len() - m.encoded_len(), 12);
    }

    #[test]
    fn a_member_in_another_dc_keeps_its_full_id_both_ways() {
        let g = group(1, 7);
        for far in [node(2, 1), node(300, 5), node(u16::MAX, GroupId::IN_DC_MAX)] {
            assert_eq!(to_raft(g, far), far.0);
            assert_eq!(from_raft(g, far.0), far);
        }
        // The same node is a number in its own DC's groups.
        assert_eq!(to_raft(group(2, 1), node(2, 1)), 1);
        assert_eq!(from_raft(group(2, 1), 1), node(2, 1));
    }

    #[test]
    fn ids_round_trip_and_no_two_members_share_a_raft_id() {
        let g = group(5, 1);
        let nodes: Vec<NodeId> = [1, 2, 3, 127, 128, 1 << 20, GroupId::IN_DC_MAX]
            .iter()
            .flat_map(|n| [node(5, *n), node(1, *n), node(6, *n)])
            .collect();
        let mut ids = to_raft_all(g, &nodes);
        for (n, id) in nodes.iter().zip(&ids) {
            assert_ne!(*id, 0, "raft's none");
            assert_eq!(from_raft(g, *id), *n);
        }
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), nodes.len());
        assert_eq!(from_raft(g, 0), NodeId(0));
    }

    #[test]
    fn a_group_outside_every_dc_uses_node_ids_as_they_are() {
        for n in [NodeId(1), NodeId(9), node(1, 2)] {
            assert_eq!(to_raft(GroupId(1), n), n.0);
            assert_eq!(from_raft(GroupId(1), n.0), n);
        }
    }

    #[test]
    fn a_node_in_no_dc_cannot_join_a_group_that_has_one() {
        let g = group(1, 1);
        assert!(valid_members(g, &[node(1, 1), node(2, 9)], &[]).is_ok());
        let e = valid_members(g, &[node(1, 1), NodeId(2)], &[]).unwrap_err();
        assert!(e.contains("node id 2 is in no DC's range"), "{e}");
        assert!(valid_members(g, &[NodeId(0)], &[]).is_err());
        assert!(valid_members(GroupId(1), &[NodeId(2)], &[]).is_ok());
        assert!(valid_members(g, &[node(1, 1)], &[NodeId(2)]).is_err(), "nor as a learner");
        for (voters, learners) in [(vec![node(1, 1); 2], vec![]), (vec![node(1, 1)], vec![node(1, 1)])] {
            assert!(valid_members(g, &voters, &learners).unwrap_err().contains("named twice"));
        }
    }

    #[test]
    fn a_joint_configuration_with_learners_reads_back_as_the_same_nodes() {
        let g = group(1, 4);
        let (a, b, c, d, far) = (node(1, 1), node(1, 2), node(1, 3), node(1, 4), node(2, 1));
        let cs = ConfState {
            voters: to_raft_all(g, &[a, b, d]),
            voters_outgoing: to_raft_all(g, &[a, b, c]),
            learners: to_raft_all(g, &[far]),
            learners_next: to_raft_all(g, &[c]),
            auto_leave: true,
        };
        assert_eq!(cs.voters, vec![1, 2, 4]);
        assert_eq!(cs.learners, vec![far.0]);
        assert_eq!(members_of(g, &cs), vec![a, b, c, d, far]);
    }
}
