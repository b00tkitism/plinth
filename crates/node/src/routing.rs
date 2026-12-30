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

/// An entry of the map: the vshard, its group and the entry's epoch.
type Entry = (VShardId, GroupId, MapEpoch);

/// One DC's map.
struct DcMap {
    /// The map's version: its highest entry epoch.
    epoch: MapEpoch,
    /// Owner group per vshard (index = vshard), with that entry's epoch.
    owner: Vec<Option<(GroupId, MapEpoch)>>,
    /// Every group `owner` names: derived, rebuilt when the map changes
    /// (the leaders' `ForgetStreams` check reads it).
    groups: FastSet<GroupId>,
}

impl DcMap {
    fn new(epoch: MapEpoch, owner: Vec<Option<(GroupId, MapEpoch)>>) -> Self {
        let mut map = Self { epoch, owner, groups: FastSet::default() };
        map.list_groups();
        map
    }

    /// Rebuild `groups` from `owner`: one pass, once per map change.
    fn list_groups(&mut self) {
        self.groups.clear();
        self.groups.extend(self.owner.iter().flatten().map(|(g, _)| *g));
    }
}

/// Routing tables of one process.
pub(crate) struct Routing {
    my_dc: DcId,
    /// This DC's map.
    map: Option<DcMap>,
    /// Voters of this DC's groups.
    members: FastMap<GroupId, Vec<NodeId>>,
    #[cfg(test)]
    pub(super) member_reads: std::cell::Cell<usize>,
    /// Which member of a group the outbox tries first: the leader Raft
    /// named here or the member after one that refused. Kept by node, so it
    /// holds whether it comes before or after the members do, and across a
    /// change of members; used while it is a member.
    guess: FastMap<GroupId, NodeId>,
    /// Next member of a group a front door probes when forwarding without a
    /// Raft leader hint: rotated per forward so retries reach every member
    /// without disturbing `guess` (used by local outbox traffic).
    forward_guess: FastMap<GroupId, NodeId>,
    /// 1-voter groups restored as another group (`Admin::DropGroup`), with
    /// that group: streams with them go to it (`StreamEpoch::Retarget`).
    restored: FastMap<GroupId, GroupId>,
    /// Reverse index of `restored`: chain end (`successor(from)`) -> every
    /// restored `from` whose chain ends there. Keeps `restores_into` and
    /// `restored_into` O(1) for non-restored groups instead of scanning all
    /// permanent restores.
    by_successor: FastMap<GroupId, Vec<GroupId>>,
    /// The entries of `restored` learned from other DCs, oldest first: at
    /// most `remote_restores_max`, the oldest dropped past it (each frame
    /// that needs a pair carries it again, `PeerMsg::Restored`). This DC's
    /// own come from its replicated state and are never dropped.
    remote_restores: VecDeque<GroupId>,
    remote_restores_max: usize,
    /// Remote groups whose restore pair was evicted by `trim_restores`:
    /// `dest_group` returns `None` for any learned owner resolving to one of
    /// them until a fresh restore/locate brings the pair back, so a follower
    /// or loading leader that never ran `check_restores` on the evicted pair
    /// cannot open a colliding stream to the new group.
    evicted_targets: FastSet<GroupId>,
    remote_evicted_max: usize,
    /// DCs whose `evicted_targets` reached `remote_evicted_max`: `dest_group`
    /// returns only groups freshly confirmed in `confirmed_remote`.
    evicted_dcs: FastSet<DcId>,
    dcs_max: usize,
    evicted_all_dcs: bool,
    /// Groups freshly confirmed in confirm-only mode (FIFO-capped at
    /// `remote_restores_max`).
    confirmed_remote: FastMap<GroupId, u64>,
    confirmed_order: VecDeque<(GroupId, u64)>,
    confirmed_seq: u64,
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
            #[cfg(test)]
            member_reads: std::cell::Cell::new(0),
            guess: FastMap::default(),
            forward_guess: FastMap::default(),
            restored: FastMap::default(),
            by_successor: FastMap::default(),
            remote_restores: VecDeque::new(),
            remote_restores_max: caps.leaders.max(1),
            evicted_targets: FastSet::default(),
            remote_evicted_max: caps.owners.max(caps.leaders).max(1),
            evicted_dcs: FastSet::default(),
            dcs_max: caps.dcs.max(1),
            evicted_all_dcs: false,
            confirmed_remote: FastMap::default(),
            confirmed_order: VecDeque::new(),
            confirmed_seq: 0,
            restored_gen: 0,
            learned: Learned::new(caps),
        }
    }

    /// Group `from` was restored as group `to` (`Admin::DropGroup`).
    pub fn set_restored(&mut self, from: GroupId, to: GroupId) {
        if from == to {
            return;
        }
        let prev = self.restored.insert(from, to);
        if prev == Some(to) {
            return;
        }
        self.restored_gen += 1;
        if prev.is_some() {
            self.rebuild_by_successor();
            return;
        }
        let dest = self.successor(from);
        if self.restored.contains_key(&dest) {
            self.rebuild_by_successor();
            return;
        }
        if let Some(mut chain) = self.by_successor.remove(&from) {
            chain.push(from);
            self.by_successor.entry(dest).or_default().extend(chain);
        } else {
            self.by_successor.entry(dest).or_default().push(from);
        }
    }

    fn rebuild_by_successor(&mut self) {
        self.by_successor.clear();
        for &from in self.restored.keys() {
            let dest = self.successor(from);
            self.by_successor.entry(dest).or_default().push(from);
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
    /// (`successor`). O(1) when no group was restored into `group`.
    pub fn restored_into(&self, group: GroupId) -> impl Iterator<Item = GroupId> + '_ {
        self.by_successor.get(&group).into_iter().flat_map(|v| v.iter().copied())
    }

    /// Every restore of this DC whose chain ends at one of `groups`
    /// (`successor`): what a node of another DC needs to retarget its
    /// streams with them (`PeerMsg::Deliveries::restores`). Empty, with no
    /// allocation, when no group of this DC was restored into `groups`.
    pub fn restores_into(&self, groups: &[GroupId]) -> Vec<Restore> {
        if self.by_successor.is_empty() || groups.is_empty() {
            return Vec::new();
        }
        if groups.len() == 1 {
            let to = groups[0];
            let Some(froms) = self.by_successor.get(&to) else { return Vec::new() };
            let mut out: Vec<Restore> = froms.iter().filter(|g| g.is_in(self.my_dc)).map(|g| Restore { from: *g, to }).collect();
            out.sort_unstable_by_key(|r| r.from);
            if out.len() > plinth_wire::RESTORES_MAX {
                out.drain(..out.len() - plinth_wire::RESTORES_MAX);
            }
            return out;
        }
        let mut seen = FastSet::default();
        let mut out = Vec::new();
        for &to in groups {
            if !seen.insert(to) {
                continue;
            }
            if let Some(froms) = self.by_successor.get(&to) {
                out.extend(froms.iter().filter(|g| g.is_in(self.my_dc)).map(|g| Restore { from: *g, to }));
            }
        }
        out.sort_unstable_by_key(|r| r.from);
        if out.len() > plinth_wire::RESTORES_MAX {
            out.drain(..out.len() - plinth_wire::RESTORES_MAX);
        }
        out
    }

    /// Look up owners for `vshards` (skipping duplicates and any owner in
    /// `exclude`), together with every local-DC restore ending at any of the
    /// returned owners' groups, keeping `restores.len() <= max_restores`.
    /// When `require_one` is true and even the first resolved group alone has
    /// more than `max_restores` local restores, that owner is still returned
    /// with its newest `max_restores` restores so the caller makes progress.
    pub fn owners_with_restores(
        &self,
        vshards: impl IntoIterator<Item = VShardId>,
        exclude: Option<GroupId>,
        max_restores: usize,
        require_one: bool,
    ) -> (Vec<Owner>, Vec<Restore>) {
        let mut owners = Vec::new();
        let mut seen_vshards = FastSet::default();
        if self.by_successor.is_empty() {
            for v in vshards {
                if !seen_vshards.insert(v) {
                    continue;
                }
                if let Some(o) = self.owner_entry(v).filter(|o| exclude != Some(o.group)) {
                    owners.push(o);
                }
            }
            return (owners, Vec::new());
        }
        let mut seen_groups = FastSet::default();
        let mut restores = Vec::new();
        for v in vshards {
            if !seen_vshards.insert(v) {
                continue;
            }
            let Some(o) = self.owner_entry(v).filter(|o| exclude != Some(o.group)) else { continue };
            if seen_groups.contains(&o.group) {
                owners.push(o);
                continue;
            }
            let froms = self.by_successor.get(&o.group);
            let local_count = froms.map_or(0, |f| f.iter().filter(|g| g.is_in(self.my_dc)).count());
            if restores.len() + local_count <= max_restores {
                seen_groups.insert(o.group);
                owners.push(o);
                if let Some(froms) = froms.filter(|_| local_count > 0) {
                    restores.extend(froms.iter().filter(|g| g.is_in(self.my_dc)).map(|g| Restore { from: *g, to: o.group }));
                }
            } else if require_one && owners.is_empty() {
                seen_groups.insert(o.group);
                owners.push(o);
                if let Some(froms) = froms {
                    let mut group_restores: Vec<Restore> =
                        froms.iter().filter(|g| g.is_in(self.my_dc)).map(|g| Restore { from: *g, to: o.group }).collect();
                    group_restores.sort_unstable_by_key(|r| r.from);
                    let keep = group_restores.len().saturating_sub(max_restores);
                    restores.extend(group_restores.drain(keep..));
                }
            }
        }
        restores.sort_unstable_by_key(|r| r.from);
        (owners, restores)
    }

    /// Note `restores` of another DC `dc` (named by a node of `dc`, which
    /// holds the record): only groups of `dc` itself are taken. Returns
    /// true if one was new or unblocked a previously evicted target. Nothing
    /// is dropped here: the table may pass its cap until `trim_restores`,
    /// once every serving leader has seen the new pairs.
    pub fn learn_restores(&mut self, dc: DcId, restores: &[Restore]) -> bool {
        let before = self.restored_gen;
        let mut unblocked = false;
        for r in restores {
            if dc == self.my_dc || !r.from.is_in(dc) || !r.to.is_in(dc) {
                continue;
            }
            if !self.restored.contains_key(&r.from) {
                self.remote_restores.push_back(r.from);
            }
            self.set_restored(r.from, r.to);
        }
        for r in restores {
            if dc == self.my_dc || !r.from.is_in(dc) || !r.to.is_in(dc) {
                continue;
            }
            let dest = self.successor(r.from);
            unblocked |= self.unblock_target(dest);
        }
        self.restored_gen != before || unblocked
    }

    #[inline]
    fn dc_needs_confirm(&self, dc: DcId) -> bool {
        self.evicted_all_dcs || (!self.evicted_dcs.is_empty() && self.evicted_dcs.contains(&dc))
    }

    #[inline]
    fn remote_blocked(&self, dc: DcId, dest: GroupId) -> bool {
        if self.dc_needs_confirm(dc) {
            !self.confirmed_remote.contains_key(&dest)
        } else {
            !self.evicted_targets.is_empty() && self.evicted_targets.contains(&dest)
        }
    }

    fn mark_evicted(&mut self, target: GroupId) {
        self.confirmed_remote.remove(&target);
        let Some(dc) = target.dc() else { return };
        if dc == self.my_dc || self.dc_needs_confirm(dc) {
            return;
        }
        if self.evicted_targets.len() >= self.remote_evicted_max && !self.evicted_targets.contains(&target) {
            self.evicted_targets.retain(|g| g.dc() != Some(dc));
            if self.evicted_dcs.len() >= self.dcs_max {
                self.evicted_all_dcs = true;
                self.evicted_dcs.clear();
                self.evicted_targets.clear();
            } else {
                self.evicted_dcs.insert(dc);
            }
            return;
        }
        self.evicted_targets.insert(target);
    }

    fn confirm_group(&mut self, g: GroupId) -> bool {
        if self.confirmed_remote.contains_key(&g) {
            return false;
        }
        self.confirmed_seq = self.confirmed_seq.wrapping_add(1);
        let seq = self.confirmed_seq;
        self.confirmed_remote.insert(g, seq);
        self.confirmed_order.push_back((g, seq));
        while self.confirmed_remote.len() > self.remote_restores_max {
            let Some((old, old_seq)) = self.confirmed_order.pop_front() else { break };
            if self.confirmed_remote.get(&old) == Some(&old_seq) {
                self.confirmed_remote.remove(&old);
            }
        }
        if self.confirmed_order.len() > self.remote_restores_max.saturating_mul(4) {
            self.confirmed_order.retain(|(k, s)| self.confirmed_remote.get(k) == Some(s));
        }
        true
    }

    fn unblock_target(&mut self, target: GroupId) -> bool {
        let Some(dc) = target.dc() else { return false };
        if dc == self.my_dc {
            return false;
        }
        if self.dc_needs_confirm(dc) {
            return self.confirm_group(target);
        }
        self.evicted_targets.remove(&target)
    }

    /// Record remote owners just confirmed by `dc` alongside their restores:
    /// in confirm-only mode, allows `dest_group` to return their groups
    /// again. Returns true if any group newly became usable.
    pub fn confirm_remote_owners(&mut self, dc: DcId, owners: &[Owner]) -> bool {
        if dc == self.my_dc || !self.dc_needs_confirm(dc) {
            return false;
        }
        let mut changed = false;
        for o in owners {
            let dest = if self.restored.is_empty() { o.group } else { self.successor(o.group) };
            if dest.is_in(dc) {
                changed |= self.confirm_group(dest);
            }
        }
        changed
    }

    /// Drop the other DCs' restores heard of first, down to the cap. Any
    /// evicted target is hidden from `dest_group` until a fresh restore or
    /// `Located` brings the pair back, so a follower or loading leader that
    /// has not run `Leader::check_restores` on the evicted pair cannot open
    /// a colliding stream to the new group from a cached `Learned::owners`
    /// entry.
    pub fn trim_restores(&mut self) {
        let mut changed = false;
        while self.remote_restores.len() > self.remote_restores_max {
            if let Some(old) = self.remote_restores.pop_front() {
                let end = self.successor(old);
                if let Some(direct) = self.restored.remove(&old) {
                    changed = true;
                    self.mark_evicted(direct);
                    if end != direct {
                        self.mark_evicted(end);
                    }
                }
            }
        }
        if changed {
            self.rebuild_by_successor();
        }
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
    /// DC the learned owner (`None` until a front door named it, or if a
    /// restore into it was evicted by `trim_restores`).
    #[inline]
    pub fn dest_group(&self, dc: DcId, vshard: VShardId) -> Option<GroupId> {
        if dc != self.my_dc {
            // A learned owner restored as another group (`learn_restores`)
            // is served by its successor, unless a restore into it was
            // evicted by `trim_restores` and has not been learned again.
            let g = self.learned.owner(dc, vshard)?;
            let dest = if self.restored.is_empty() { g } else { self.successor(g) };
            if self.remote_blocked(dc, dest) {
                return None;
            }
            return Some(dest);
        }
        let g = self.group_of(vshard)?;
        Some(if self.restored.is_empty() { g } else { self.successor(g) })
    }

    /// This DC's owner of `vshard` as a front door names it (`Located`, a
    /// bounce's `owners`): the group, and the entry's own epoch. Not the
    /// map's: that one stays as it was when a vshard moves that moved less
    /// often than another, and `Learned::learn` takes only a newer epoch.
    pub fn owner_entry(&self, vshard: VShardId) -> Option<Owner> {
        let (_, epoch) = self.entry(vshard)?;
        let group = self.dest_group(self.my_dc, vshard)?;
        Some(Owner { vshard, group, epoch })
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
    /// so is a map of another DC. An entry's epoch only rises, and none is ever
    /// taken away: one held at a higher epoch than `entries` has it, or that they
    /// lack, stays, and is returned.
    pub fn set_map(&mut self, dc: DcId, epoch: MapEpoch, entries: &[Entry]) -> Result<Vec<Entry>, String> {
        self.own(dc)?;
        if let Some((v, _, _)) = entries.iter().find(|(v, _, _)| u32::from(v.0) >= VSHARDS) {
            return Err(format!("map entry for vshard {} out of range", v.0));
        }
        let mut owner = vec![None; VSHARDS as usize];
        for (v, g, e) in entries {
            owner[usize::from(v.0)] = Some((*g, *e));
        }
        let mut newer = Vec::new();
        let held = self.map.take();
        for (v, held) in held.iter().flat_map(|m| m.owner.iter().enumerate()) {
            if let Some((g, e)) = held.filter(|(_, e)| owner[v].is_none_or(|(_, new)| new < *e)) {
                owner[v] = Some((g, e));
                // The index is below VSHARDS, which fits in u16.
                newer.push((VShardId(v as u16), g, e));
            }
        }
        self.map = Some(DcMap::new(held.map_or(epoch, |m| m.epoch.max(epoch)), owner));
        Ok(newer)
    }

    /// Apply changed entries to `dc`'s map (`ToEngine::MapChanges`). Refused
    /// as a whole, keeping the map, if `dc` has no map yet or an entry is out
    /// of range. Returns those held at a higher epoch, which stay (`set_map`).
    pub fn apply_changes(&mut self, dc: DcId, epoch: MapEpoch, entries: &[Entry]) -> Result<Vec<Entry>, String> {
        self.own(dc)?;
        if let Some((v, _, _)) = entries.iter().find(|(v, _, _)| u32::from(v.0) >= VSHARDS) {
            return Err(format!("map entry for vshard {} out of range", v.0));
        }
        let Some(map) = self.map.as_mut() else { return Err(format!("map changes of dc {} before its map", dc.0)) };
        let mut newer = Vec::new();
        for (v, g, e) in entries {
            let held = &mut map.owner[usize::from(v.0)];
            match *held {
                Some((g, held)) if held > *e => newer.push((*v, g, held)),
                _ => *held = Some((*g, *e)),
            }
        }
        map.epoch = map.epoch.max(epoch);
        if !entries.is_empty() {
            map.list_groups();
        }
        Ok(newer)
    }

    /// Every group's vshards in this DC's map, ascending: one pass over the
    /// map for all groups (not one per group).
    pub fn owned_all(&self) -> FastMap<GroupId, Vec<VShardId>> {
        let mut out: FastMap<GroupId, Vec<VShardId>> = FastMap::default();
        let Some(map) = &self.map else { return out };
        for (v, entry) in map.owner.iter().enumerate() {
            if let Some((g, _)) = entry {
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
        self.entry(vshard).map(|(g, _)| g)
    }

    /// The entry of `vshard` in this DC's map: its group and epoch.
    #[inline]
    fn entry(&self, vshard: VShardId) -> Option<(GroupId, MapEpoch)> {
        self.map.as_ref()?.owner.get(usize::from(vshard.0)).copied().flatten()
    }

    /// Every vshard this DC's map gives to `group`, ascending.
    pub fn owned_by(&self, group: GroupId) -> Vec<VShardId> {
        let Some(map) = &self.map else { return Vec::new() };
        map.owner
            .iter()
            .enumerate()
            .filter(|(_, entry)| entry.is_some_and(|(g, _)| g == group))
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
            self.forward_guess.remove(&group);
        } else {
            self.members.insert(group, voters);
        }
    }

    /// Record a leader we learned from Raft for a group we are in (its
    /// members may not be named yet: a restarted member).
    pub fn set_leader(&mut self, group: GroupId, leader: NodeId) {
        self.guess.insert(group, leader);
        self.forward_guess.remove(&group);
    }

    /// The voters of `group` as the helper names them.
    pub fn members(&self, group: GroupId) -> &[NodeId] {
        #[cfg(test)]
        self.member_reads.set(self.member_reads.get() + 1);
        self.members.get(&group).map_or(&[], Vec::as_slice)
    }

    /// The member of `group` to send to now.
    pub fn target(&self, group: GroupId) -> Option<NodeId> {
        let members = self.members.get(&group)?;
        match self.guess.get(&group) {
            Some(node) if members.contains(node) => Some(*node),
            _ => members.first().copied(),
        }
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
        // The target is a member, so `node` is found.
        if let Some((at, members)) = self.members.get(&group).and_then(|m| Some((m.iter().position(|n| *n == node)?, m))) {
            self.guess.insert(group, members[(at + 1) % members.len()]);
        }
    }

    /// Pick the next member of `group` to forward a cross-DC frame to when
    /// no Raft leader is known: starts at the forward cursor (or `target`),
    /// prefers a `usable` member whose link is not `is_down`, else any
    /// `usable` member, and advances the cursor past the chosen member so
    /// repeated forwards probe every member without disturbing `guess`.
    pub fn forward_target(&mut self, group: GroupId, usable: impl Fn(NodeId) -> bool, is_down: impl Fn(NodeId) -> bool) -> Option<NodeId> {
        let fallback = self.target(group);
        let members = self.members.get(&group)?;
        if members.is_empty() {
            return None;
        }
        let start_node = self.forward_guess.get(&group).copied().filter(|n| members.contains(n)).or(fallback);
        let start = start_node.and_then(|n| members.iter().position(|m| *m == n)).unwrap_or(0);
        let len = members.len();
        let pick = |allow_down: bool| {
            (0..len).find_map(|i| {
                let idx = (start + i) % len;
                let node = members[idx];
                (usable(node) && (allow_down || !is_down(node))).then_some((idx, node))
            })
        };
        let (idx, node) = pick(false).or_else(|| pick(true))?;
        let next_guess = members[(idx + 1) % len];
        self.forward_guess.insert(group, next_guess);
        Some(node)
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

    /// A vshard moves after another vshard of its DC moved more often: the
    /// map's epoch (its highest entry's) stays, the entry's own grows, so a
    /// source of another DC that learned the old owner takes the new one.
    #[test]
    fn a_source_learns_a_move_that_leaves_the_map_epoch_as_it_was() {
        let (mut door, mut source) = (routing(1), routing(2));
        let (v, often, from, to) = (VShardId(4), VShardId(5), GroupId(8), GroupId(9));
        door.set_map(DcId(1), MapEpoch(3), &[(v, from, MapEpoch(1)), (often, from, MapEpoch(3))]).expect("valid");
        source.learned.learn(DcId(1), &[door.owner_entry(v).expect("owned")]);
        assert_eq!(source.dest_group(DcId(1), v), Some(from));
        door.apply_changes(DcId(1), MapEpoch(3), &[(v, to, MapEpoch(2))]).expect("valid");
        source.learned.learn(DcId(1), &[door.owner_entry(v).expect("owned")]);
        assert_eq!(source.dest_group(DcId(1), v), Some(to));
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
        // A refused change keeps it; so does an older one, but for its own
        // entry. A whole new map lists its groups anew.
        assert!(r.apply_changes(DcId(2), MapEpoch(3), &[(VShardId(u16::MAX), GroupId(6), MapEpoch(3))]).is_err());
        assert_eq!(listed(&r), vec![GroupId(5), GroupId(9)]);
        let all = [0, 1, 2].map(|v| (VShardId(v), GroupId(7), MapEpoch(3)));
        assert_eq!(r.set_map(DcId(2), MapEpoch(3), &all), Ok(vec![]));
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
        assert_eq!(r.group_of(VShardId(0)), Some(GroupId(1)));
    }

    /// Etcd was put back from a copy of before vshards 0 and 2 moved. What
    /// moves afterwards, at a lower epoch than theirs, counts all the same.
    #[test]
    fn an_older_map_takes_no_entry_back_and_holds_up_no_later_one() {
        let at = |v, g, e| (VShardId(v), GroupId(g), MapEpoch(e));
        let mut r = routing(1);
        assert_eq!(r.set_map(DcId(1), MapEpoch(4), &[at(0, 2, 4), at(1, 1, 1), at(2, 2, 2), at(3, 2, 1)]), Ok(vec![]));
        // Whole, as after a restart of the helper; vshard 3 had no group then.
        let older = [at(0, 1, 3), at(1, 1, 1), at(2, 1, 1)];
        let newer = vec![at(0, 2, 4), at(2, 2, 2), at(3, 2, 1)];
        assert_eq!(r.set_map(DcId(1), MapEpoch(3), &older), Ok(newer));
        // Or only what changed.
        assert_eq!(r.apply_changes(DcId(1), MapEpoch(3), &older), Ok(vec![at(0, 2, 4), at(2, 2, 2)]));
        // Vshard 1 moves since, below the highest epoch held.
        assert_eq!(r.apply_changes(DcId(1), MapEpoch(3), &[at(1, 2, 2)]), Ok(vec![]));
        assert_eq!([0, 1, 2, 3].map(|v| r.group_of(VShardId(v))), [Some(GroupId(2)); 4]);
        assert_eq!(r.epoch(), MapEpoch(4), "clients take only a higher one");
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
        // Out of range: refused, map kept.
        assert!(r.apply_changes(DcId(1), MapEpoch(5), &[(VShardId(u16::MAX), GroupId(3), MapEpoch(5))]).is_err());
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

    /// A restarted member hears its group's leader from Raft before the
    /// helper names the group's members: the leader is still the target
    /// once they are named (it was dropped, so a front door here that is
    /// itself the first member refused every frame forwarded to that
    /// group, for as long as the leader did not change). A change of
    /// members keeps a target that is still a member.
    #[test]
    fn a_leader_heard_before_the_members_is_the_target() {
        let mut r = routing(1);
        r.set_leader(GroupId(1), NodeId(2));
        assert_eq!(r.target(GroupId(1)), None, "no members yet");
        r.set_members(GroupId(1), vec![NodeId(2), NodeId(3), NodeId(1)]);
        assert_eq!(r.target(GroupId(1)), Some(NodeId(2)), "the leader Raft named");
        r.set_members(GroupId(1), vec![NodeId(4), NodeId(2)]);
        assert_eq!(r.target(GroupId(1)), Some(NodeId(2)), "still a member: still the target");
        r.set_members(GroupId(1), vec![NodeId(4), NodeId(5)]);
        assert_eq!(r.target(GroupId(1)), Some(NodeId(4)), "no longer a member: the first one");
        r.rotate_from(GroupId(1), NodeId(4));
        assert_eq!(r.target(GroupId(1)), Some(NodeId(5)));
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
        assert_eq!(r.owner_entry(VShardId(2)), Some(Owner { vshard: VShardId(2), group: GroupId(5), epoch: MapEpoch(3) }), "the entry's epoch, not the map's");
        assert_eq!(r.owner_entry(VShardId(3)), None, "no owner");
        r.set_restored(GroupId(5), GroupId(6));
        assert_eq!(r.owner_entry(VShardId(2)).map(|o| o.group), Some(GroupId(6)), "the group serving it now");
        assert_eq!(r.dest_group(DcId(9), VShardId(2)), None, "not learned");
        r.learned.learn(DcId(9), &[Owner { vshard: VShardId(2), group: GroupId(77), epoch: MapEpoch(1) }]);
        assert_eq!(r.dest_group(DcId(9), VShardId(2)), Some(GroupId(77)));
        assert_eq!(routing(1).owner_entry(VShardId(2)), None, "no map");
    }

    /// Restores learned from other DCs are capped (`Caps::leaders`) at
    /// the trim, those heard of first dropped first; this DC's own are never
    /// dropped. Until the trim every pair is kept: a chain G -> G2 -> G3
    /// learned with room for one pair still follows G to G3.
    #[test]
    fn restores_of_other_dcs_are_capped_at_the_trim_and_own_kept() {
        let g = |dc: u16, n: u64| GroupId::in_dc(DcId(dc), n).unwrap();
        let mut r = Routing::new(DcId(1), Caps::of(1024).at_most(1));
        r.set_restored(g(1, 1), g(1, 2));
        assert!(r.learn_restores(DcId(9), &[Restore { from: g(9, 1), to: g(9, 2) }]));
        assert!(r.learn_restores(DcId(9), &[Restore { from: g(9, 2), to: g(9, 3) }]), "another frame, before the trim");
        assert!(!r.learn_restores(DcId(9), &[Restore { from: g(9, 1), to: g(9, 2) }]), "known: nothing new");
        assert_eq!(r.successor(g(9, 1)), g(9, 3), "the chain is whole until the trim");
        r.trim_restores();
        assert_eq!(r.restores(), vec![(g(1, 1), g(1, 2)), (g(9, 2), g(9, 3))], "the first heard of dropped, own kept");
        r.trim_restores();
        assert_eq!(r.restores().len(), 2, "at the cap: nothing more dropped");
        assert!(r.learn_restores(DcId(9), &[Restore { from: g(9, 1), to: g(9, 2) }]), "learned again from the next frame");
        assert_eq!(r.successor(g(9, 1)), g(9, 3));
        assert!(!r.learn_restores(DcId(9), &[Restore { from: g(1, 5), to: g(1, 6) }]), "never a pair of another DC than the sender's");
        assert!(!r.learn_restores(DcId(1), &[Restore { from: g(1, 5), to: g(1, 6) }]), "never of this DC");
    }

    #[test]
    fn restores_into_and_restored_into_follow_chains_and_trims() {
        let g = |dc: u16, n: u64| GroupId::in_dc(DcId(dc), n).unwrap();
        let mut r = Routing::new(DcId(1), Caps::of(1024).at_most(1));
        // Chain added forward: 1 -> 2, then 2 -> 3.
        r.set_restored(g(1, 1), g(1, 2));
        r.set_restored(g(1, 2), g(1, 3));
        // Chain added reverse: 5 -> 6, then 4 -> 5.
        r.set_restored(g(1, 5), g(1, 6));
        r.set_restored(g(1, 4), g(1, 5));
        // Remote DC restore: visible in restored_into, excluded from restores_into.
        assert!(r.learn_restores(DcId(2), &[Restore { from: g(2, 1), to: g(2, 2) }, Restore { from: g(2, 2), to: g(2, 3) }]));

        let mut into3: Vec<GroupId> = r.restored_into(g(1, 3)).collect();
        into3.sort();
        assert_eq!(into3, vec![g(1, 1), g(1, 2)]);
        assert_eq!(r.restored_into(g(1, 2)).count(), 0);
        assert_eq!(
            r.restores_into(&[g(1, 3), g(1, 6), g(1, 3), g(2, 3)]),
            vec![
                Restore { from: g(1, 1), to: g(1, 3) },
                Restore { from: g(1, 2), to: g(1, 3) },
                Restore { from: g(1, 4), to: g(1, 6) },
                Restore { from: g(1, 5), to: g(1, 6) },
            ]
        );
        assert_eq!(r.restores_into(&[g(1, 3)]), vec![Restore { from: g(1, 1), to: g(1, 3) }, Restore { from: g(1, 2), to: g(1, 3) }]);
        assert_eq!(r.restores_into(&[g(1, 99)]), Vec::new());

        let mut remote3: Vec<GroupId> = r.restored_into(g(2, 3)).collect();
        remote3.sort();
        assert_eq!(remote3, vec![g(2, 1), g(2, 2)]);
        r.trim_restores();
        assert_eq!(r.restored_into(g(2, 3)).collect::<Vec<_>>(), vec![g(2, 2)]);
    }

    #[test]
    fn restores_into_does_not_scale_linearly_with_unrelated_restores() {
        use std::hint::black_box;
        use std::time::{Duration, Instant};
        let g = |n: u64| GroupId::in_dc(DcId(1), n).unwrap();
        let groups: Vec<GroupId> = (0..4_096).map(|i| g(200_000 + (i % 16))).collect();
        let measure = |n: u64| {
            let mut r = routing(1);
            for i in 1..=n {
                r.set_restored(g(i), g(100_000 + i));
            }
            let at = Instant::now();
            for _ in 0..10 {
                assert!(black_box(r.restores_into(black_box(&groups))).is_empty());
            }
            at.elapsed()
        };
        let small = measure(20);
        let big = measure(6_000);
        assert!(big <= small * 15 + Duration::from_millis(5), "restores_into scaled with |restored|: small={small:?}, big={big:?}");
    }

    /// When `trim_restores` evicts a remote restore `G_old -> G_new` while
    /// `Learned::owners` still caches `G_new`, `dest_group` must not hand out
    /// `G_new` until the restore is learned again (preventing a follower or
    /// loading leader from opening a colliding stream to `G_new` before
    /// retargeting `G_old`).
    #[test]
    fn trim_restores_blocks_cached_owner_until_restore_is_relearned() {
        let g = |dc: u16, n: u64| GroupId::in_dc(DcId(dc), n).unwrap();
        let (g_old, g_new) = (g(2, 1), g(2, 2));
        let (other_old, other_new) = (g(2, 3), g(2, 4));
        let v = VShardId(7);
        // Mirror the default 4:1 ratio where `owners` keeps `g_new` while
        // `remote_restores` (capped at `caps.leaders`) evicts `g_old -> g_new`.
        let mut r = Routing::new(DcId(1), Caps { owners: 4, leaders: 1, dcs: 4, link_queue_bytes: 0 });
        assert!(r.learn_restores(DcId(2), &[Restore { from: g_old, to: g_new }]));
        assert!(r.learned.learn(DcId(2), &[Owner { vshard: v, group: g_new, epoch: MapEpoch(1) }]));
        assert_eq!(r.dest_group(DcId(2), v), Some(g_new));

        assert!(r.learn_restores(DcId(2), &[Restore { from: other_old, to: other_new }]));
        r.trim_restores();
        assert!(!r.is_restored(g_old), "oldest remote restore was evicted");
        assert_eq!(r.learned.owner(DcId(2), v), Some(g_new), "Learned::owners still retains g_new");
        assert_eq!(r.dest_group(DcId(2), v), None, "evicted restore target must not be handed out from cache");

        // Re-learning the restore brings `g_old -> g_new` back and unblocks `g_new`.
        assert!(r.learn_restores(DcId(2), &[Restore { from: g_old, to: g_new }]));
        assert!(r.is_restored(g_old));
        assert_eq!(r.dest_group(DcId(2), v), Some(g_new));

        // Overflow mode (`caps.owners == 1`): evicting more targets than the cap
        // still keeps previously evicted targets blocked until re-learned.
        let mut small = Routing::new(DcId(1), Caps { owners: 1, leaders: 1, dcs: 1, link_queue_bytes: 0 });
        let (g1, g2, g3, g4, g5, g6) = (g(2, 1), g(2, 2), g(2, 3), g(2, 4), g(2, 5), g(2, 6));
        assert!(small.learn_restores(DcId(2), &[Restore { from: g1, to: g2 }]));
        assert!(small.learned.learn(DcId(2), &[Owner { vshard: v, group: g2, epoch: MapEpoch(1) }]));
        assert!(small.learn_restores(DcId(2), &[Restore { from: g3, to: g4 }, Restore { from: g5, to: g6 }]));
        small.trim_restores();
        assert_eq!(small.dest_group(DcId(2), v), None, "g2 must remain blocked after evicted-target cap overflow");
        assert!(small.learn_restores(DcId(2), &[Restore { from: g1, to: g2 }]));
        assert_eq!(small.dest_group(DcId(2), v), Some(g2));
    }
}
