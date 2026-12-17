//! Where requests and deliveries go: this DC's vshard map and the members
//! of this DC's groups, and what was learned about the other DCs this
//! process sends to (`Learned`: their groups, leaders and front doors). No
//! map or member list of another DC is held (docs/SCALE.md). A key whose
//! home moved to another DC is its old group's own record (its `Release`),
//! not this table's.

use std::collections::VecDeque;
use crate::learned::{Caps, Learned};
use plinth_core::peer::{Owner, Restore};
use plinth_core::{DcId, FastMap, FastSet, GroupId, MapEpoch, NodeId, VShardId, VSHARDS};

/// One DC's map.
struct DcMap {
    epoch: MapEpoch,
    /// Owner group per vshard (index = vshard).
    owner: Vec<Option<GroupId>>,
    /// Every group `owner` names: derived, rebuilt when the map changes
    /// (the leaders' once-a-second `ForgetStreams` check reads it).
    groups: FastSet<GroupId>,
}

impl DcMap {
    fn new(epoch: MapEpoch, owner: Vec<Option<GroupId>>) -> Self {
        let mut map = Self { epoch, owner, groups: FastSet::default() };
        map.list_groups();
        map
    }

    /// Rebuild `groups` from `owner`: one pass, once per map change.
    fn list_groups(&mut self) {
        self.groups.clear();
        self.groups.extend(self.owner.iter().flatten().copied());
    }
}

/// Routing tables of one process.
pub(crate) struct Routing {
    my_dc: DcId,
    /// This DC's map.
    map: Option<DcMap>,
    /// Voters of this DC's groups.
    members: FastMap<GroupId, Vec<NodeId>>,
    /// Which member of a group the outbox tries first (index into members).
    guess: FastMap<GroupId, usize>,
    /// 1-voter groups restored as another group (`Admin::DropGroup`), with
    /// that group: streams with them go to it (`StreamEpoch::Retarget`).
    restored: FastMap<GroupId, GroupId>,
    /// The entries of `restored` learned from other DCs, oldest first: at
    /// most `remote_restores_max`, the oldest dropped past it (each frame
    /// that needs a pair carries it again, `PeerMsg::Restored`). This DC's
    /// own come from its replicated state and are never dropped.
    remote_restores: VecDeque<GroupId>,
    remote_restores_max: usize,
    /// Bumped by every new entry of `restored`: leaders look for streams to
    /// retarget when it changes.
    restored_gen: u64,
    /// What was learned about other DCs.
    pub learned: Learned,
}

impl Routing {
    /// Empty tables for a process in `my_dc`: no map yet; learned tables
    /// sized by `caps`.
    pub fn new(my_dc: DcId, caps: Caps) -> Self {
        Self {
            my_dc,
            map: None,
            members: FastMap::default(),
            guess: FastMap::default(),
            restored: FastMap::default(),
            remote_restores: VecDeque::new(),
            remote_restores_max: caps.leaders.max(1),
            restored_gen: 0,
            learned: Learned::new(caps),
        }
    }

    /// Group `from` was restored as group `to` (`Admin::DropGroup`).
    pub fn set_restored(&mut self, from: GroupId, to: GroupId) {
        if from != to && self.restored.insert(from, to) != Some(to) {
            self.restored_gen += 1;
        }
    }

    /// True if any group is known as restored (of this DC or another).
    #[inline]
    pub fn any_restored(&self) -> bool {
        !self.restored.is_empty()
    }

    /// Bumped by every group newly known as restored.
    pub fn restored_gen(&self) -> u64 {
        self.restored_gen
    }

    /// True if `group` was restored as another group: it sends and takes
    /// nothing any more.
    #[inline]
    pub fn is_restored(&self, group: GroupId) -> bool {
        !self.restored.is_empty() && self.restored.contains_key(&group)
    }

    /// The group that serves what `group` served: `group` itself, or the
    /// last group of its chain of restores (a restored group may be
    /// restored again; a cycle, which ids never make, ends the walk).
    #[inline]
    pub fn successor(&self, group: GroupId) -> GroupId {
        let mut g = group;
        for _ in 0..self.restored.len() {
            match self.restored.get(&g) {
                Some(next) => g = *next,
                None => break,
            }
        }
        g
    }

    /// The restored groups whose chain of restores ends at `group`
    /// (`successor`). Nothing to walk when no group was restored.
    pub fn restored_into(&self, group: GroupId) -> impl Iterator<Item = GroupId> + '_ {
        self.restored.keys().copied().filter(move |g| self.successor(*g) == group)
    }

    /// Every restore of this DC whose chain ends at one of `groups`
    /// (`successor`): what a node of another DC needs to retarget its
    /// streams with them (`PeerMsg::Deliveries::restores`). Empty, with no
    /// allocation, when no group of this DC was restored.
    pub fn restores_into(&self, groups: &[GroupId]) -> Vec<Restore> {
        if self.restored.is_empty() {
            return Vec::new();
        }
        let mut out: Vec<Restore> = self
            .restored
            .keys()
            .filter(|g| g.is_in(self.my_dc))
            .map(|g| Restore { from: *g, to: self.successor(*g) })
            .filter(|r| groups.contains(&r.to))
            .collect();
        out.sort_unstable_by_key(|r| r.from);
        out
    }

    /// Note `restores` of another DC `dc` (named by a node of `dc`, which
    /// holds the record): only groups of `dc` itself are taken. Returns
    /// true if one was new.
    pub fn learn_restores(&mut self, dc: DcId, restores: &[Restore]) -> bool {
        let before = self.restored_gen;
        // Only pairs held before this frame are dropped for room: a frame's
        // own are kept whole (a chain needs every link, and leaders see
        // them only at their next step), past the cap until the next frame.
        let mut older = self.remote_restores.len();
        for r in restores {
            if dc == self.my_dc || !r.from.is_in(dc) || !r.to.is_in(dc) {
                continue;
            }
            if !self.restored.contains_key(&r.from) {
                while older > 0 && self.remote_restores.len() >= self.remote_restores_max {
                    if let Some(old) = self.remote_restores.pop_front() {
                        self.restored.remove(&old);
                    }
                    older -= 1;
                }
                self.remote_restores.push_back(r.from);
            } else if let Some(i) = self.remote_restores.iter().take(older).position(|g| *g == r.from) {
                // Named again: it is this frame's too, so it is kept.
                self.remote_restores.remove(i);
                self.remote_restores.push_back(r.from);
                older -= 1;
            }
            self.set_restored(r.from, r.to);
        }
        self.restored_gen != before
    }

    /// Every restored group with the group that now serves what it served
    /// (`successor`), in group order.
    pub fn restores(&self) -> Vec<(GroupId, GroupId)> {
        let mut out: Vec<(GroupId, GroupId)> = self.restored.keys().map(|g| (*g, self.successor(*g))).collect();
        out.sort_unstable();
        out
    }

    /// The group an outbox entry for `vshard` of `dc` goes to: in this DC
    /// the map's owner, or the group that owner was restored as (the map
    /// names the new group only after the restore's last step); in another
    /// DC the learned owner (`None` until a front door named it).
    #[inline]
    pub fn dest_group(&self, dc: DcId, vshard: VShardId) -> Option<GroupId> {
        if dc != self.my_dc {
            // A learned owner restored as another group (`learn_restores`)
            // is served by its successor.
            let g = self.learned.owner(dc, vshard)?;
            return Some(if self.restored.is_empty() { g } else { self.successor(g) });
        }
        let g = self.group_of(vshard)?;
        Some(if self.restored.is_empty() { g } else { self.successor(g) })
    }

    /// This DC's owner of `vshard` as a front door names it (`Located`, a
    /// bounce's `owners`): the group, and the map's epoch (every entry is
    /// at or below it, and it only grows).
    pub fn owner_entry(&self, vshard: VShardId) -> Option<Owner> {
        let map = self.map.as_ref()?;
        let group = self.dest_group(self.my_dc, vshard)?;
        Some(Owner { vshard, group, epoch: map.epoch })
    }

    /// This process's DC.
    pub fn my_dc(&self) -> DcId {
        self.my_dc
    }

    /// True once this DC's map arrived.
    pub fn known(&self) -> bool {
        self.map.is_some()
    }

    /// This DC's map version (0 before the first map).
    pub fn epoch(&self) -> MapEpoch {
        self.map.as_ref().map_or(MapEpoch(0), |m| m.epoch)
    }

    /// Refuse a map of another DC: none is held.
    fn own(&self, dc: DcId) -> Result<(), String> {
        if dc == self.my_dc {
            Ok(())
        } else {
            Err(format!("map of dc {}: only this DC's ({}) is held", dc.0, self.my_dc.0))
        }
    }

    /// Install this DC's full map. Entries with a vshard out of range are
    /// rejected as a whole (the helper sent garbage; keep the old map), and
    /// so is a map older than the one held or of another DC.
    pub fn set_map(&mut self, dc: DcId, epoch: MapEpoch, entries: &[(VShardId, GroupId, MapEpoch)]) -> Result<(), String> {
        self.own(dc)?;
        if let Some((v, _, _)) = entries.iter().find(|(v, _, _)| u32::from(v.0) >= VSHARDS) {
            return Err(format!("map entry for vshard {} out of range", v.0));
        }
        if let Some(old) = &self.map {
            if epoch < old.epoch {
                return Err(format!("map epoch {} of dc {} older than {}", epoch.0, dc.0, old.epoch.0));
            }
        }
        let mut owner = vec![None; VSHARDS as usize];
        for (v, g, _) in entries {
            owner[usize::from(v.0)] = Some(*g);
        }
        self.map = Some(DcMap::new(epoch, owner));
        Ok(())
    }

    /// Apply changed entries to `dc`'s map (`ToEngine::MapChanges`). Refused
    /// as a whole, keeping the map, if `dc` has no map yet, an entry is out
    /// of range, or `epoch` is older than the map's.
    pub fn apply_changes(&mut self, dc: DcId, epoch: MapEpoch, entries: &[(VShardId, GroupId, MapEpoch)]) -> Result<(), String> {
        self.own(dc)?;
        if let Some((v, _, _)) = entries.iter().find(|(v, _, _)| u32::from(v.0) >= VSHARDS) {
            return Err(format!("map entry for vshard {} out of range", v.0));
        }
        let Some(map) = self.map.as_mut() else { return Err(format!("map changes of dc {} before its map", dc.0)) };
        if epoch < map.epoch {
            return Err(format!("map epoch {} of dc {} older than {}", epoch.0, dc.0, map.epoch.0));
        }
        for (v, g, _) in entries {
            map.owner[usize::from(v.0)] = Some(*g);
        }
        map.epoch = epoch;
        if !entries.is_empty() {
            map.list_groups();
        }
        Ok(())
    }

    /// Every group's vshards in this DC's map, ascending: one pass over the
    /// map for all groups (not one per group).
    pub fn owned_all(&self) -> FastMap<GroupId, Vec<VShardId>> {
        let mut out: FastMap<GroupId, Vec<VShardId>> = FastMap::default();
        let Some(map) = &self.map else { return out };
        for (v, g) in map.owner.iter().enumerate() {
            if let Some(g) = g {
                // The index is below VSHARDS, which fits in u16.
                out.entry(*g).or_default().push(VShardId(v as u16));
            }
        }
        out
    }

    /// True if this DC's map gives every vshard to a group.
    pub fn map_complete(&self) -> bool {
        self.map.as_ref().is_some_and(|m| m.owner.iter().all(Option::is_some))
    }

    /// Every group `dc`'s map names: this DC's only (`None` for another
    /// DC, or before the map), kept up to date as the map changes: no pass
    /// over the map here.
    pub fn groups_in(&self, dc: DcId) -> Option<&FastSet<GroupId>> {
        self.map.as_ref().filter(|_| dc == self.my_dc).map(|m| &m.groups)
    }

    /// The group that owns `vshard` in this DC's map.
    #[inline]
    pub fn group_of(&self, vshard: VShardId) -> Option<GroupId> {
        self.map.as_ref()?.owner.get(usize::from(vshard.0)).copied().flatten()
    }

    /// Every vshard this DC's map gives to `group`, ascending.
    pub fn owned_by(&self, group: GroupId) -> Vec<VShardId> {
        let Some(map) = &self.map else { return Vec::new() };
        map.owner
            .iter()
            .enumerate()
            .filter(|(_, g)| **g == Some(group))
            // The index is below VSHARDS, which fits in u16.
            .map(|(v, _)| VShardId(v as u16))
            .collect()
    }

    /// Set the voters of a group of this DC (`ToEngine::Members`).
    pub fn set_members(&mut self, group: GroupId, mut voters: Vec<NodeId>) {
        voters.sort();
        voters.dedup();
        if voters.is_empty() {
            self.members.remove(&group);
            self.guess.remove(&group);
        } else {
            self.members.insert(group, voters);
        }
    }

    /// Record a leader we learned from Raft for a group we are in.
    pub fn set_leader(&mut self, group: GroupId, leader: NodeId) {
        if let Some(pos) = self.members.get(&group).and_then(|m| m.iter().position(|n| *n == leader)) {
            self.guess.insert(group, pos);
        }
    }

    /// The member of `group` to send to now.
    pub fn target(&self, group: GroupId) -> Option<NodeId> {
        let members = self.members.get(&group)?;
        let at = self.guess.get(&group).copied().unwrap_or(0) % members.len();
        members.get(at).copied()
    }

    /// Member `node` of `group` refused (`NotHere`) or did not answer: try
    /// the next member, but only if `node` is still the current target.
    ///
    /// Every stream to a group shares one target, so one bad member makes
    /// many streams fail at once. Moving once per failure would move the
    /// target by the number of failed streams: with that number a multiple
    /// of the member count it lands on the same member again, and the streams
    /// cycle through refusals forever (a stuck delivery seen in the
    /// simulator). Failures reported by a member we no longer target are
    /// stale and change nothing.
    pub fn rotate_from(&mut self, group: GroupId, node: NodeId) {
        if self.target(group) != Some(node) {
            return;
        }
        if let Some(members) = self.members.get(&group) {
            let next = (self.guess.get(&group).copied().unwrap_or(0) + 1) % members.len();
            self.guess.insert(group, next);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn routing(dc: u16) -> Routing {
        Routing::new(DcId(dc), Caps::of(1024))
    }

    #[test]
    fn unknown_until_map() {
        let mut r = routing(1);
        assert!(!r.known());
        assert_eq!(r.group_of(VShardId(0)), None);
        // Another DC's map is refused: none is held.
        assert!(r.set_map(DcId(2), MapEpoch(1), &[(VShardId(0), GroupId(9), MapEpoch(1))]).is_err());
        assert!(r.apply_changes(DcId(2), MapEpoch(1), &[]).is_err());
        assert!(!r.known());
        assert_eq!(r.group_of(VShardId(0)), None);
        assert_eq!(r.dest_group(DcId(2), VShardId(0)), None);
        assert!(r.owned_by(GroupId(9)).is_empty());
    }

    #[test]
    fn groups_in_lists_a_dcs_groups_once() {
        let mut r = routing(2);
        assert_eq!(r.groups_in(DcId(2)), None, "map not known");
        let entries = [(VShardId(0), GroupId(9), MapEpoch(1)), (VShardId(1), GroupId(9), MapEpoch(1)), (VShardId(2), GroupId(4), MapEpoch(1))];
        r.set_map(DcId(2), MapEpoch(1), &entries).expect("valid");
        let listed = |r: &Routing| {
            let mut got: Vec<GroupId> = r.groups_in(DcId(2)).expect("known").iter().copied().collect();
            got.sort_unstable();
            got
        };
        assert_eq!(listed(&r), vec![GroupId(4), GroupId(9)]);
        // Changes update the list: group 4's only vshard goes to group 5.
        r.apply_changes(DcId(2), MapEpoch(2), &[(VShardId(2), GroupId(5), MapEpoch(2))]).expect("valid");
        assert_eq!(listed(&r), vec![GroupId(5), GroupId(9)]);
        // A refused change keeps it; a whole new map replaces it.
        assert!(r.apply_changes(DcId(2), MapEpoch(1), &[(VShardId(0), GroupId(6), MapEpoch(1))]).is_err());
        assert_eq!(listed(&r), vec![GroupId(5), GroupId(9)]);
        r.set_map(DcId(2), MapEpoch(3), &[(VShardId(0), GroupId(7), MapEpoch(3))]).expect("valid");
        assert_eq!(listed(&r), vec![GroupId(7)]);
    }

    #[test]
    fn map_routes_and_lists() {
        let mut r = routing(1);
        let entries = vec![
            (VShardId(0), GroupId(1), MapEpoch(1)),
            (VShardId(1), GroupId(2), MapEpoch(3)),
            (VShardId(5), GroupId(1), MapEpoch(2)),
        ];
        r.set_map(DcId(1), MapEpoch(3), &entries).expect("valid");
        assert!(r.known());
        assert_eq!(r.epoch(), MapEpoch(3));
        assert_eq!(r.group_of(VShardId(1)), Some(GroupId(2)));
        assert_eq!(r.group_of(VShardId(2)), None);
        assert_eq!(r.owned_by(GroupId(1)), vec![VShardId(0), VShardId(5)]);
    }

    #[test]
    fn bad_map_is_rejected_and_old_kept() {
        let mut r = routing(1);
        r.set_map(DcId(1), MapEpoch(2), &[(VShardId(0), GroupId(1), MapEpoch(2))]).expect("valid");
        assert!(r.set_map(DcId(1), MapEpoch(3), &[(VShardId(u16::MAX), GroupId(1), MapEpoch(3))]).is_err());
        assert!(r.set_map(DcId(1), MapEpoch(1), &[]).is_err());
        assert_eq!(r.group_of(VShardId(0)), Some(GroupId(1)));
    }

    #[test]
    fn map_changes_apply_to_a_known_map_only() {
        // Changed entries only, never before the DC's whole map.
        let mut r = routing(1);
        let change = [(VShardId(5), GroupId(2), MapEpoch(4))];
        assert!(r.apply_changes(DcId(1), MapEpoch(4), &change).is_err());
        assert!(!r.known());
        r.set_map(DcId(1), MapEpoch(3), &[(VShardId(0), GroupId(1), MapEpoch(1)), (VShardId(5), GroupId(1), MapEpoch(3))]).expect("valid");
        r.apply_changes(DcId(1), MapEpoch(4), &change).expect("valid");
        assert_eq!(r.epoch(), MapEpoch(4));
        assert_eq!(r.group_of(VShardId(5)), Some(GroupId(2)));
        assert_eq!(r.group_of(VShardId(0)), Some(GroupId(1)), "others kept");
        // Out of range or older: refused, map kept.
        assert!(r.apply_changes(DcId(1), MapEpoch(5), &[(VShardId(u16::MAX), GroupId(3), MapEpoch(5))]).is_err());
        assert!(r.apply_changes(DcId(1), MapEpoch(3), &[(VShardId(0), GroupId(3), MapEpoch(3))]).is_err());
        assert_eq!((r.epoch(), r.group_of(VShardId(0))), (MapEpoch(4), Some(GroupId(1))));
    }

    #[test]
    fn owned_all_matches_owned_by() {
        let mut r = routing(1);
        assert!(r.owned_all().is_empty());
        let entries = [(VShardId(0), GroupId(1), MapEpoch(1)), (VShardId(1), GroupId(2), MapEpoch(1)), (VShardId(7), GroupId(1), MapEpoch(1))];
        r.set_map(DcId(1), MapEpoch(1), &entries).expect("valid");
        let all = r.owned_all();
        assert_eq!(all.len(), 2, "this DC's groups only");
        for g in [GroupId(1), GroupId(2)] {
            assert_eq!(all.get(&g), Some(&r.owned_by(g)));
        }
    }

    #[test]
    fn targets_rotate_through_members() {
        let mut r = routing(1);
        assert_eq!(r.target(GroupId(1)), None);
        r.set_members(GroupId(1), vec![NodeId(3), NodeId(1), NodeId(2)]);
        assert_eq!(r.target(GroupId(1)), Some(NodeId(1)));
        r.rotate_from(GroupId(1), NodeId(1));
        assert_eq!(r.target(GroupId(1)), Some(NodeId(2)));
        r.rotate_from(GroupId(1), NodeId(2));
        r.rotate_from(GroupId(1), NodeId(3));
        assert_eq!(r.target(GroupId(1)), Some(NodeId(1)));
        r.set_leader(GroupId(1), NodeId(3));
        assert_eq!(r.target(GroupId(1)), Some(NodeId(3)));
        r.set_members(GroupId(1), vec![]);
        assert_eq!(r.target(GroupId(1)), None);
    }

    #[test]
    fn many_refusals_from_one_member_move_the_target_once() {
        // Three streams to a three-member group were all sent to node 1, a
        // follower, and all three got NotHere. Moving once per refusal went
        // 1 -> 2 -> 3 -> 1: the next resend hit node 1 again, forever.
        let mut r = routing(1);
        r.set_members(GroupId(1), vec![NodeId(1), NodeId(2), NodeId(3)]);
        for _ in 0..3 {
            r.rotate_from(GroupId(1), NodeId(1));
        }
        assert_eq!(r.target(GroupId(1)), Some(NodeId(2)));
        // A late refusal from a member no longer targeted is stale.
        r.rotate_from(GroupId(1), NodeId(1));
        assert_eq!(r.target(GroupId(1)), Some(NodeId(2)));
        // Unknown groups and non-members change nothing.
        r.rotate_from(GroupId(1), NodeId(9));
        r.rotate_from(GroupId(7), NodeId(1));
        assert_eq!(r.target(GroupId(1)), Some(NodeId(2)));
        assert_eq!(r.target(GroupId(7)), None);
    }

    #[test]
    fn other_dcs_route_by_learned_owners_and_this_dc_by_its_map() {
        let mut r = routing(1);
        r.set_map(DcId(1), MapEpoch(4), &[(VShardId(2), GroupId(5), MapEpoch(3))]).expect("valid");
        assert_eq!(r.dest_group(DcId(1), VShardId(2)), Some(GroupId(5)));
        assert_eq!(r.owner_entry(VShardId(2)), Some(Owner { vshard: VShardId(2), group: GroupId(5), epoch: MapEpoch(4) }));
        assert_eq!(r.owner_entry(VShardId(3)), None, "no owner");
        r.set_restored(GroupId(5), GroupId(6));
        assert_eq!(r.owner_entry(VShardId(2)).map(|o| o.group), Some(GroupId(6)), "the group serving it now");
        assert_eq!(r.dest_group(DcId(9), VShardId(2)), None, "not learned");
        r.learned.learn(DcId(9), &[Owner { vshard: VShardId(2), group: GroupId(77), epoch: MapEpoch(1) }]);
        assert_eq!(r.dest_group(DcId(9), VShardId(2)), Some(GroupId(77)));
        assert_eq!(routing(1).owner_entry(VShardId(2)), None, "no map");
    }

    /// Restores learned from other DCs are capped (`Caps::leaders`), the
    /// one named longest ago dropped first; this DC's own are never dropped.
    #[test]
    fn restores_of_other_dcs_are_capped_and_own_kept() {
        let g = |dc: u16, n: u64| GroupId::in_dc(DcId(dc), n).unwrap();
        let mut r = Routing::new(DcId(1), Caps::of(1024).at_most(2));
        r.set_restored(g(1, 1), g(1, 2));
        let far = |n: u64| Restore { from: g(9, n), to: g(9, n + 100) };
        assert!(r.learn_restores(DcId(9), &[far(1), far(2)]));
        assert!(!r.learn_restores(DcId(9), &[far(1)]), "known: nothing new, nothing dropped");
        // far 1 was named last: far 2 is the oldest.
        assert!(r.learn_restores(DcId(9), &[far(3)]));
        assert_eq!(r.restores(), vec![(g(1, 1), g(1, 2)), (g(9, 1), g(9, 101)), (g(9, 3), g(9, 103))], "far 2 dropped, own kept");
        assert!(r.learn_restores(DcId(9), &[far(2)]), "learned again from the next frame");
        assert_eq!(r.successor(g(9, 2)), g(9, 102));
        assert!(!r.learn_restores(DcId(9), &[Restore { from: g(1, 5), to: g(1, 6) }]), "never a pair of another DC than the sender's");
        assert!(!r.learn_restores(DcId(1), &[Restore { from: g(1, 5), to: g(1, 6) }]), "never of this DC");
    }

    /// A frame's restores are all kept, past the cap: a chain G -> G2 ->
    /// G3 learned from one frame with room for one pair still follows G
    /// to G3. (Dropping G -> G2 at once would leave a stream that names G
    /// never retargeted, while entries go to G3 on a new stream that G3's
    /// adopted mark takes as duplicates.) Older pairs go first, down to the
    /// cap, at the next frame.
    #[test]
    fn a_frames_restores_are_kept_whole() {
        let g = |n: u64| GroupId::in_dc(DcId(9), n).unwrap();
        let mut r = Routing::new(DcId(1), Caps::of(1024).at_most(1));
        assert!(r.learn_restores(DcId(9), &[Restore { from: g(1), to: g(2) }, Restore { from: g(2), to: g(3) }]));
        assert_eq!(r.successor(g(1)), g(3), "the chain is whole");
        assert_eq!(r.restores(), vec![(g(1), g(3)), (g(2), g(3))]);
        assert!(r.learn_restores(DcId(9), &[Restore { from: g(4), to: g(5) }]));
        assert_eq!(r.restores(), vec![(g(4), g(5))], "the older pairs went, down to the cap");
        // A pair held before and named again with a new link is this
        // frame's too.
        assert!(r.learn_restores(DcId(9), &[Restore { from: g(4), to: g(5) }, Restore { from: g(5), to: g(6) }]));
        assert_eq!(r.successor(g(4)), g(6));
    }
}
