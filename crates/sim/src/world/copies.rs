//! `Extra::copies`: the planner that keeps three good copies of every group
//! (`plinth_core::copies`), as `plinth-helper`'s carries its plan out: one
//! step after the other, each tried once a round. With faults, an engine
//! dies for good or for long, others are emptied for a while, and the planner
//! ends between any two of its steps, also after a group changed its members
//! and before that is recorded (`World::groups` is etcd's record). With
//! `Extra::rescues` two engines with a vote in one group die for good at
//! once, and the group is rescued on the third.

use super::{Committed, SimEngine, SimMachine, World, MS};
use crate::history::AllowedLoss;
use plinth_core::control::{Admin, DiskSpace, GroupStatus, Members, Role, ToEngine};
use plinth_core::copies::{self, Copies, CopyPlan, CopyStep, EngineView, GroupView, Presence};
use plinth_core::{DcId, GroupId, Key, LogIndex, MoveUnit, NodeId};
use rand::Rng;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// From one round to the next (the real planner: 10 s).
const ROUND: u64 = 1_000 * MS;
/// An engine silent for this long is gone (the real planner: 10 min).
const GONE_AFTER: u64 = 4_000 * MS;
/// The operator helps a group without a leader for this long: longer than any
/// wait of its members for each other.
const NO_LEADER_MAX: u64 = 150_000 * MS;
/// An engine the operator stopped starts again after this long.
const STOPPED: u64 = 60_000 * MS;
/// The planner waits this long for a step's answer.
const ANSWER_MAX: u64 = 5_000 * MS;
/// An engine whose last status is older does not answer.
const STATUS_AGE_MAX: u64 = 10_000 * MS;
/// A copy is caught up this many entries behind its leader: the simulator's
/// logs are short.
const LAG_MAX: u64 = 20;

/// The planner, and the faults around it.
#[derive(Default)]
pub(crate) struct SimPlanner {
    round_at: u64,
    /// Since when each engine for voters does not answer.
    silent: BTreeMap<usize, u64>,
    /// The members that are behind, in each DC.
    behind: BTreeMap<DcId, copies::Behind>,
    /// The steps of this round still to do: each is one or two admin steps.
    steps: VecDeque<VecDeque<(usize, Admin)>>,
    /// When the first of them was sent.
    sent: Option<u64>,
    /// Engines that do not start again before a time (`u64::MAX`: never).
    pub(super) dead: BTreeMap<usize, u64>,
    died: bool,
    /// The learners each group's leader named last, as etcd records them.
    learners: BTreeMap<GroupId, Vec<NodeId>>,
    /// Since when each group has no leader.
    leaderless: BTreeMap<GroupId, u64>,
    /// The engines the operator stopped so that a group can be rescued, and
    /// until when.
    stopped: Option<(GroupId, Vec<usize>, u64)>,
    /// Engines emptied until a time.
    emptied: BTreeMap<usize, u64>,
}

impl SimPlanner {
    /// When node `i` may start again, if it may not now.
    pub(super) fn dead_until(&mut self, i: usize, now: u64) -> Option<u64> {
        let until = *self.dead.get(&i)?;
        if until <= now {
            self.dead.remove(&i);
            return None;
        }
        Some(until)
    }

    /// Whether node `i` is dead and stays so for now.
    pub(super) fn is_dead(&self, i: usize) -> bool {
        self.dead.contains_key(&i)
    }

    /// Whether a round's steps are under way.
    pub(crate) fn works(&self) -> bool {
        !self.steps.is_empty()
    }
}

impl<M: SimMachine, E: SimEngine> World<M, E> {
    pub(crate) fn drive_copies(&mut self) {
        if !self.cfg.extra.copies || !self.bootstrapped() {
            return;
        }
        self.copy_faults();
        self.rescue_lost();
        if let Some(sent) = self.planner.sent {
            if self.now.saturating_sub(sent) < ANSWER_MAX {
                return;
            }
            self.planner.steps.pop_front();
            self.planner.sent = None;
        }
        if self.planner.steps.is_empty() {
            if self.now < self.planner.round_at || self.replica_change.is_some() {
                return;
            }
            self.planner.round_at = self.now + ROUND;
            for dc in self.group_dc.values().copied().collect::<BTreeSet<_>>() {
                self.follow_members(dc);
                self.stop_for_rescue(dc);
                let plan = self.copy_plan(dc);
                if plan.too_many_gone.is_some() {
                    self.drain_dead(dc);
                }
                let steps: Vec<_> = plan.steps.iter().filter_map(|s| self.copy_step(s)).collect();
                self.planner.steps.extend(steps);
            }
        }
        self.send_copy_step();
    }

    /// An engine dies for long or for good (once a run), or is emptied for a
    /// while.
    fn copy_faults(&mut self) {
        let now = self.now;
        self.planner.emptied.retain(|_, until| now < *until);
        if !self.faults_on || !self.rng.gen_bool(0.04) {
            return;
        }
        let i = self.rng.gen_range(0..self.nodes.len());
        let spare = (0..self.nodes.len()).filter(|j| self.node_dc(*j) == self.node_dc(i) && !self.is_reader(*j)).count() > 3;
        if !spare || self.is_reader(i) || !self.node_up(i) {
            return;
        }
        if !self.planner.died && self.cfg.extra.rescues {
            self.lose_two();
        } else if !self.planner.died && self.rng.gen_bool(0.5) {
            // With a second copy lost, a write only the two held is gone. An
            // engine a copy is on its way to may vote already, by its leader:
            // a group of two needs both.
            let coming = self.nodes[i].machine.iter().flat_map(|m| m.debug_raft()).map(|(g, _)| g).filter(|_| self.cfg.extra.grows);
            let whole = self.votes_in(i).into_iter().chain(coming).all(|g| self.others_whole(g, i)) && !self.have_a_last_copy(&[i]);
            if whole && self.out_nodes().len() < self.cfg.max_out {
                let until = if self.rng.gen_bool(0.5) { u64::MAX } else { now + self.rng.gen_range(8_000..60_000) * MS };
                self.note(format!("node {} dies{}", i + 1, if until == u64::MAX { " for good" } else { " for long" }));
                // For good, all it held is lost, not only what it had not
                // synced.
                let power = until == u64::MAX || self.rng.gen_bool(0.5);
                self.planner.died = true;
                self.planner.dead.insert(i, until);
                self.crash(i, power);
            }
        } else if self.planner.emptied.is_empty() {
            self.note(format!("node {} is emptied", i + 1));
            let until = now + self.rng.gen_range(3_000..20_000) * MS;
            self.planner.emptied.insert(i, until);
        }
    }

    /// Two of a group's three engines die for good at once: every group with
    /// a vote on both is left with its last copy. Every group of theirs has a
    /// snapshot in S3: one without cannot be rescued.
    fn lose_two(&mut self) {
        let three: Vec<Vec<usize>> = self.groups.values().filter(|v| v.len() == 3).cloned().collect();
        let Some(mut pair) = three.get(self.rng.gen_range(0..three.len().max(1))).cloned() else { return };
        pair.remove(self.rng.gen_range(0..3));
        let lost = |g: &GroupId| pair.iter().all(|i| self.groups[g].contains(i));
        let ready = pair.iter().all(|&i| {
            let left = |g: GroupId| (self.groups.contains_key(&g) && lost(&g)) || self.others_whole(g, i);
            let fits = |g: GroupId| self.newest_snapshot(g).is_some() && left(g);
            self.node_up(i) && self.votes_in(i).into_iter().all(fits)
        });
        let dc = self.node_dc(pair[0]);
        let left = (0..self.nodes.len()).filter(|i| self.node_dc(*i) == dc && !self.is_reader(*i) && !pair.contains(i)).count();
        if !ready || left < 3 || self.have_a_last_copy(&pair) {
            return;
        }
        self.note(format!("nodes {:?} die for good", one_based(&pair)));
        self.planner.died = true;
        for i in pair {
            self.planner.dead.insert(i, u64::MAX);
            self.crash(i, true);
        }
    }

    /// As an operator: a group whose voters went during a change of its
    /// members may have most of them left and no leader, since those left never
    /// heard that they are most. All of them but the one that has most are
    /// stopped, so the group can be rescued there.
    fn stop_for_rescue(&mut self, dc: DcId) {
        let now = self.now;
        if self.planner.stopped.as_ref().is_some_and(|(g, _, until)| self.restored.contains_key(g) || *until <= now) {
            // They start again.
            self.planner.stopped = None;
        }
        if !self.cfg.extra.rescues || !self.planner.died || self.planner.stopped.is_some() {
            return;
        }
        let statuses = self.told(dc);
        let told = copies::told(&statuses);
        for g in self.shared_groups(dc) {
            let led = told.get(&g).is_none_or(|t| t.iter().any(|(_, s)| s.role == Role::Leader));
            if led || self.restored.contains_key(&g) {
                self.planner.leaderless.remove(&g);
                continue;
            }
            if now - *self.planner.leaderless.entry(g).or_insert(now) < NO_LEADER_MAX {
                continue;
            }
            let voters = &self.groups[&g];
            let left = told[&g].iter().filter_map(|(n, s)| Some((s.commit, self.node_index(*n)?))).filter(|(_, i)| voters.contains(i));
            let Some((_, last)) = left.max() else { continue };
            let stop: Vec<usize> = voters.iter().copied().filter(|i| *i != last && self.node_up(*i)).collect();
            if stop.is_empty() {
                continue;
            }
            self.note(format!("group {} finds no leader: the operator stops {:?} to rescue it on node {}", g.0, one_based(&stop), last + 1));
            let until = now + STOPPED;
            for i in &stop {
                self.planner.dead.insert(*i, until);
                self.crash(*i, false);
            }
            self.planner.leaderless.remove(&g);
            self.planner.stopped = Some((g, stop, until));
            return;
        }
    }

    /// As an operator and the planner after them: a group most of whose
    /// voters are gone for good is rescued on the one left.
    fn rescue_lost(&mut self) {
        if !self.cfg.extra.rescues || self.restoring.is_some() {
            return;
        }
        let stopped = |g: &GroupId, i: &usize| self.planner.stopped.as_ref().is_some_and(|(h, s, _)| h == g && s.contains(i));
        let silent = |i: &usize| self.planner.silent.get(i).is_some_and(|at| self.now - at >= GONE_AFTER);
        let gone = |g: &GroupId, i: &usize| silent(i) && (self.planner.dead.get(i) == Some(&u64::MAX) || stopped(g, i));
        let lost = |g: &GroupId, v: &Vec<usize>| 2 * v.iter().filter(|i| gone(g, i)).count() > v.len();
        let last = self.groups.iter().filter(|(g, v)| lost(g, v)).find_map(|(g, v)| {
            let i = *v.iter().find(|i| !gone(g, i))?;
            self.last_copy(*g, i).map(|_| (*g, i))
        });
        if let Some((g, i)) = last {
            self.restore_group(g, i);
        }
    }

    /// The commit index of `g`'s last copy, on node `i`, once that knows it
    /// has no leader.
    pub(crate) fn last_copy(&self, g: GroupId, i: usize) -> Option<LogIndex> {
        let candidate = self.helpers[i].roles.get(&g) == Some(&Role::NoLeader);
        let view = self.nodes[i].machine.as_ref()?.debug_raft().into_iter().find(|(h, _)| *h == g)?.1;
        candidate.then_some(LogIndex(view.commit))
    }

    /// The home move of `key` into group `to` ended.
    pub(crate) fn note_came(&mut self, key: Key, to: GroupId) {
        let at = self.committed.get(&to).map_or(LogIndex(0), |c| LogIndex(c.index));
        self.came.insert(key, (to, at));
    }

    /// What the rescue of `from` on node `i`, from the snapshot at `index`
    /// and that node's log, has to hold: the last entry a leader reported
    /// committed, unless neither of them has it. Then it is an allowed loss,
    /// and what the last copy knew to be committed has to be there.
    pub(crate) fn note_rescue(&mut self, from: GroupId, to: GroupId, i: usize, index: LogIndex) {
        self.behind.retain(|(g, _), _| *g != from);
        let term = |at: u64| self.nodes[i].machine.as_ref().and_then(|m| m.debug_term(from, at));
        let known = self.last_copy(from, i).unwrap_or(index);
        let Some(c) = self.committed.get(&from).copied() else { return };
        let max = self.max_committed.entry(from).or_insert(0);
        *max = (*max).max(c.index);
        let keeps = c.index <= index.0 || term(c.index) == Some(c.term);
        // Checked on the new group's first leader already.
        let held = match keeps {
            true => Some(Committed { leader_term: 0, ..c }),
            false => term(known.0).filter(|_| known > index).map(|term| Committed { index: known.0, term, leader_term: 0, at: c.at }),
        };
        self.committed.remove(&from);
        self.committed.extend(held.map(|c| (to, c)));
        if !keeps {
            let what = format!("group {}: entry {} (term {}) was committed without its last copy on node {} (commit {}, snapshot {})", from.0, c.index, c.term, i + 1, known.0, index.0);
            self.note(format!("allowed loss: {what}"));
            self.history.allowed_losses.push(AllowedLoss { group: from, at_ns: self.now, what });
            self.history.lossy_rescue = true;
            // Its old home let such a key go: no group has it any more.
            let restored = known.max(index);
            let lost: Vec<Key> = self.came.iter().filter(|(_, (g, at))| *g == from && *at > restored).map(|(key, _)| *key).collect();
            for key in lost {
                self.note(format!("{key:?} came to group {} after what is left of it: lost", from.0));
                self.history.unserved.insert(MoveUnit::Key(key));
            }
        }
    }

    /// The planner's process ends; another one starts, knowing nothing.
    fn planner_ends(&mut self, when: &str) {
        self.note(format!("the planner ends {when}"));
        self.planner.steps.clear();
        self.planner.sent = None;
        self.planner.silent.clear();
    }

    fn send_copy_step(&mut self) {
        let Some((node, admin)) = self.planner.steps.front().and_then(|s| s.front().cloned()) else { return };
        if self.faults_on && self.rng.gen_bool(0.03) {
            self.planner_ends("before a step");
            return;
        }
        self.planner.sent = Some(self.now);
        self.helper_send(node, &ToEngine::Admin(admin));
    }

    /// Node `i` answered an admin step: the planner's next one.
    pub(crate) fn copy_step_answered(&mut self, i: usize, admin: &Admin, done: bool) {
        let asked = self.planner.sent.is_some() && self.planner.steps.front().and_then(|s| s.front()).is_some_and(|(n, a)| *n == i && a == admin);
        if !asked {
            return;
        }
        self.planner.sent = None;
        if let Some(step) = self.planner.steps.front_mut() {
            step.pop_front();
            if !done || step.is_empty() {
                self.planner.steps.pop_front();
            }
        }
        if let (Admin::ChangeMembers { group, voters, .. }, true) = (admin, done) {
            if self.faults_on && self.rng.gen_bool(0.1) {
                self.planner_ends("before it recorded a change of members");
                return;
            }
            let voters = voters.clone();
            self.record_voters(*group, &voters);
        }
        self.send_copy_step();
    }

    /// Etcd's record of a group follows the group.
    fn record_voters(&mut self, g: GroupId, voters: &[NodeId]) {
        let voters: Vec<usize> = voters.iter().filter_map(|n| self.node_index(*n)).collect();
        let old = self.groups.get(&g).cloned().unwrap_or_default();
        if old.iter().collect::<BTreeSet<_>>() != voters.iter().collect() {
            self.note(format!("group {} moved from nodes {:?} to {:?}", g.0, one_based(&old), one_based(&voters)));
            // What a removed voter held, the others and the new one hold.
            self.behind.retain(|(h, n), _| *h != g || voters.contains(n));
            self.voters_changed(g, voters);
        }
    }

    /// What the engines of `dc` that answer say.
    fn told(&self, dc: DcId) -> Vec<(NodeId, Vec<GroupStatus>)> {
        let answers = |i: &usize| {
            let h = &self.helpers[*i];
            self.node_dc(*i) == dc && self.node_up(*i) && h.ready && !self.cut_off.contains_key(i) && h.status_at.is_some_and(|at| self.now.saturating_sub(at) < STATUS_AGE_MAX)
        };
        (0..self.nodes.len()).filter(answers).map(|i| (self.node_id(i), self.helpers[i].status.values().cloned().collect())).collect()
    }

    /// The groups of `dc` the planner looks after.
    fn shared_groups(&self, dc: DcId) -> Vec<GroupId> {
        let copied = |v: &Vec<usize>| v.len() > 1 || v.first().is_some_and(|i| !self.runs_one(*i));
        self.groups.iter().filter(|(g, v)| copied(v) && self.group_dc.get(*g) == Some(&dc)).map(|(g, _)| *g).collect()
    }

    /// Record the members groups have where a planner ended before it did.
    fn follow_members(&mut self, dc: DcId) {
        let statuses = self.told(dc);
        let told = copies::told(&statuses);
        for g in self.shared_groups(dc) {
            let Some(told) = told.get(&g) else { continue };
            let leader = copies::leader(told).map(|l| l.2);
            if let Some(m) = leader {
                self.planner.learners.insert(g, m.learners.clone());
            }
            if let Some(members) = leader.or_else(|| self.last_known(g, told, &statuses)) {
                self.record_voters(g, &members.voters);
            }
        }
    }

    /// The members of `g`, which lost voters for good, as the copy an operator
    /// names for its rescue knows them (the one with the most committed), if
    /// another recorded voter lives. Every such one answered (`statuses`),
    /// perhaps that it has no copy: it left.
    fn last_known<'a>(&self, g: GroupId, told: &[(NodeId, &'a GroupStatus)], statuses: &[(NodeId, Vec<GroupStatus>)]) -> Option<&'a Members> {
        let voters = &self.groups[&g];
        let gone = |i: &usize| self.planner.dead.get(i) == Some(&u64::MAX);
        let answered = |i: &usize| statuses.iter().any(|(n, _)| self.node_index(*n) == Some(*i));
        if !self.cfg.extra.rescues || !voters.iter().any(gone) || !voters.iter().all(|i| gone(i) || answered(i)) {
            return None;
        }
        let (node, _) = told.iter().max_by_key(|(_, s)| s.commit)?;
        let recorded = Members { voters: self.node_ids(voters), learners: self.planner.learners.get(&g).cloned().unwrap_or_default() };
        voters.iter().any(|i| !gone(i) && self.node_id(*i) != *node).then(|| copies::last_known(told, *node, &recorded)).flatten()
    }

    /// The same for the DC of `g`, before another change of its members.
    pub(crate) fn follow_members_of(&mut self, g: GroupId) {
        if let Some(dc) = self.group_dc.get(&g).copied().filter(|_| self.cfg.extra.copies) {
            self.follow_members(dc);
        }
    }

    /// So many engines are gone that the planner leaves them alone: the
    /// operator, who knows which are gone for good, empties those.
    fn drain_dead(&mut self, dc: DcId) {
        let dead: Vec<usize> = self.planner.dead.iter().filter(|(i, until)| **until == u64::MAX && self.node_dc(**i) == dc).map(|(i, _)| *i).collect();
        if dead.len() < 2 || dead.iter().all(|i| self.planner.emptied.contains_key(i)) {
            return;
        }
        self.note(format!("too many engines are gone: the operator empties {:?}", one_based(&dead)));
        self.planner.emptied.extend(dead.into_iter().map(|i| (i, u64::MAX)));
    }

    /// The plan for `dc` now.
    fn copy_plan(&mut self, dc: DcId) -> CopyPlan {
        copies::plan(&self.copies(dc), true)
    }

    fn copies(&mut self, dc: DcId) -> Copies {
        let statuses = self.told(dc);
        let answered: BTreeSet<NodeId> = statuses.iter().map(|(n, _)| *n).collect();
        let now = self.now;
        let mut engines = BTreeMap::new();
        let voting: Vec<usize> = (0..self.nodes.len()).filter(|i| self.node_dc(*i) == dc && !self.is_reader(*i)).collect();
        for i in voting {
            let node = self.node_id(i);
            let emptied = self.planner.emptied.contains_key(&i);
            let presence = if answered.contains(&node) {
                self.planner.silent.remove(&i);
                Presence::Up
            } else if now - *self.planner.silent.entry(i).or_insert(now) >= GONE_AFTER || emptied {
                Presence::Gone
            } else {
                Presence::Down
            };
            let filling = self.nodes[i].room != DiskSpace::Ok || self.runs_one(i);
            engines.insert(node, EngineView { server: format!("s{i}"), presence, drained: emptied, filling });
        }
        let told = copies::told(&statuses);
        self.planner.behind.entry(dc).or_default().look_at(&told, &answered, now);
        let stuck = self.planner.behind[&dc].stuck(now, GONE_AFTER);
        let moving = self.moving_groups();
        let groups = self.shared_groups(dc).into_iter().map(|g| {
            let recorded = Members { voters: self.node_ids(&self.groups[&g]), learners: self.replica_ids(g) };
            let is_copy = |n: NodeId| engines.contains_key(&n);
            let view = GroupView::new(&recorded, told.get(&g).map_or(&[], Vec::as_slice), &answered, is_copy, LAG_MAX);
            (g, GroupView { busy: moving.contains(&g), stuck: stuck.get(&g).cloned().unwrap_or_default(), ..view })
        });
        let groups = groups.collect();
        Copies { engines, groups, ..Copies::default() }
    }

    /// The admin steps of `step`, each with the node it goes to.
    fn copy_step(&self, step: &CopyStep) -> Option<VecDeque<(usize, Admin)>> {
        let group = step.group();
        let statuses = self.told(*self.group_dc.get(&group)?);
        let told = copies::told(&statuses);
        let (leader, _, members) = copies::leader(told.get(&group)?)?;
        let leader = self.node_index(leader)?;
        let Members { mut voters, mut learners } = members.clone();
        // Which read replicas it has is recorded: a leader that ended since
        // may still name one that was removed.
        learners.retain(|n| self.node_index(*n).is_some_and(|i| !self.is_reader(i)));
        learners.extend(self.replica_ids(group));
        let mut steps = VecDeque::new();
        match *step {
            CopyStep::Lead { to, .. } => return Some([(leader, Admin::TransferLeader { group, to })].into()),
            CopyStep::Add { node, .. } => {
                steps.push_back((self.node_index(node)?, Admin::JoinGroup { group }));
                if !voters.contains(&node) && !learners.contains(&node) {
                    learners.push(node);
                }
            }
            CopyStep::Swap { out, node, .. } => {
                learners.retain(|n| *n != node);
                voters.retain(|n| Some(*n) != out);
                voters.push(node);
            }
            CopyStep::Cancel { node, .. } => learners.retain(|n| *n != node),
        }
        steps.push_back((leader, Admin::ChangeMembers { group, voters, learners }));
        Some(steps)
    }

    /// What still keeps the copies from being where they belong, now that
    /// the faults are over.
    pub(crate) fn copies_unsettled(&mut self) -> Option<String> {
        if !self.cfg.extra.copies {
            return None;
        }
        if self.planner.works() {
            return Some("the planner has steps to do".into());
        }
        if let Some(i) = (0..self.nodes.len()).find(|i| self.runs_one(*i)) {
            return Some(format!("node {} still runs with one voter per group", i + 1));
        }
        for dc in self.group_dc.values().copied().collect::<BTreeSet<_>>() {
            let c = self.copies(dc);
            let plan = copies::plan(&c, true);
            if plan != CopyPlan::default() {
                return Some(format!("the plan is {plan:?}"));
            }
            for (g, v) in &c.groups {
                let recorded = self.node_ids(&self.groups[g]);
                if v.voters.len() != 3 || !v.voters.iter().all(|n| v.caught_up.contains(n)) || recorded.iter().collect::<BTreeSet<_>>() != v.voters.iter().collect() {
                    let say = |n: &NodeId| self.node_index(*n).and_then(|i| self.helpers[i].status.get(g).map(|s| (i + 1, s.role, s.commit.0, s.loading, s.tail_guard)));
                    let say: Vec<_> = v.voters.iter().filter_map(say).collect();
                    return Some(format!("group {} is on nodes {say:?} (role, commit, loading, tail guard), recorded on {:?}: {v:?}", g.0, one_based(&self.groups[g])));
                }
                let readers = self.replica_ids(*g);
                let left = (0..self.nodes.len()).find(|i| self.node_up(*i) && !recorded.contains(&self.node_id(*i)) && !readers.contains(&self.node_id(*i)) && self.group_files(*g, *i).next().is_some());
                if let Some(i) = left {
                    return Some(format!("node {} still has files of group {}: {:?}", i + 1, g.0, self.group_files(*g, i).take(3).collect::<Vec<_>>()));
                }
            }
        }
        None
    }
}

fn one_based(nodes: &[usize]) -> Vec<usize> {
    nodes.iter().map(|n| n + 1).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status(group: GroupId, role: Role, commit: u64, members: Option<Members>) -> GroupStatus {
        GroupStatus {
            group,
            role,
            term: 1,
            commit: LogIndex(commit),
            applied: LogIndex(commit),
            first_index: LogIndex(1),
            learner_match: None,
            loading: false,
            load: 0,
            hot: vec![],
            keep_warm: vec![],
            warm_floor: None,
            snap_floor: None,
            snap_whole: None,
            dead_blocks: None,
            dead_goes_on: false,
            trim_stopped: false,
            state_bytes: 0,
            tail_guard: false,
            tail_unguarded: 0,
            applies: false,
            replicas: 0,
            members,
            frozen: vec![],
            strays: vec![],
        }
    }

    /// An engine that answers `status` without a group whose voter it still is
    /// becomes stuck after `GONE_AFTER` and is replaced on a spare engine,
    /// matching `plinth-helper`'s planner (`Behind::look_at`).
    #[test]
    fn absent_voter_on_answering_engine_becomes_stuck_and_is_replaced() {
        let extra = crate::Extra { copies: true, ..crate::Extra::default() };
        let cfg = crate::SimConfig { dcs: 1, nodes: 4, groups: 1, extra, ..crate::SimConfig::default() };
        let mut w = crate::kv::world(cfg);
        let dc = DcId(1);
        let g = *w.groups.keys().next().expect("one group");
        let voters = w.groups[&g].clone();
        assert_eq!(voters.len(), 3);
        let spare = (0..w.nodes.len()).find(|i| !voters.contains(i)).expect("spare node");
        let absent = voters[2];
        let members = Members { voters: w.node_ids(&voters), learners: vec![] };
        for i in 0..w.nodes.len() {
            w.start_node(i);
            w.helpers[i].ready = true;
            w.helpers[i].status_at = Some(w.now);
        }
        w.helpers[voters[0]].status.insert(g, status(g, Role::Leader, 50, Some(members)));
        w.helpers[voters[1]].status.insert(g, status(g, Role::Keeper, 50, None));
        // `absent` answers without `g` (e.g. its JoinGroup keeps failing).
        let first = w.copy_plan(dc);
        assert_eq!(first.steps, vec![CopyStep::Add { group: g, node: w.node_id(absent) }], "before GONE_AFTER, retries JoinGroup on the absent voter");
        // After GONE_AFTER with `absent` still answering without `g`, the
        // planner marks it stuck and replaces it on `spare`.
        w.now += GONE_AFTER;
        for i in 0..w.nodes.len() {
            w.helpers[i].status_at = Some(w.now);
        }
        let after = w.copy_plan(dc);
        assert_eq!(after.steps, vec![CopyStep::Add { group: g, node: w.node_id(spare) }], "stuck absent voter must be replaced on spare");
    }

    /// `World::others_whole` on a healthy 3-voter grown/rescued group must
    /// return true even though healthy followers report `GroupStatus::members == None`
    /// while hearing a leader, and must still return false when surviving
    /// voters have only applied a 2-voter configuration (e.g. a 3rd node is
    /// still a learner).
    #[test]
    fn others_whole_checks_applied_voters_not_follower_status_members() {
        use crate::world::Event;
        use std::cmp::Reverse;
        let cfg = crate::SimConfig {
            dcs: 1,
            nodes: 4,
            groups: 1,
            clients: 0,
            faults: false,
            moves: false,
            members: false,
            ..crate::SimConfig::default()
        };
        let mut w = crate::kv::world(cfg);
        let g = *w.groups.keys().next().expect("one group");
        let voters = w.groups[&g].clone();
        assert_eq!(voters.len(), 3);
        for i in 0..w.nodes.len() {
            w.start_node(i);
        }
        w.schedule(MS, Event::AdminTick);
        let run_until = |w: &mut crate::kv::KvWorld, max_ms: u64, pred: &dyn Fn(&crate::kv::KvWorld) -> bool| -> bool {
            let end = w.now + max_ms * MS;
            while w.now < end {
                if pred(w) {
                    return true;
                }
                let Some(Reverse(s)) = w.queue.pop() else { break };
                w.now = s.at;
                w.handle(s.event);
            }
            pred(w)
        };
        assert!(run_until(&mut w, 30_000, &|w| w.bootstrapped()), "cluster did not bootstrap");
        // Let status ticks run so healthy followers report `members: None`.
        let status_end = w.now + 3_000 * MS;
        run_until(&mut w, 3_000, &|w| w.now >= status_end);
        let followers: Vec<usize> = voters
            .iter()
            .copied()
            .filter(|&i| w.helpers[i].status.get(&g).is_some_and(|s| s.role != Role::Leader))
            .collect();
        assert_eq!(followers.len(), 2, "expected 2 healthy followers: {followers:?}");
        for &f in &followers {
            assert!(
                w.helpers[f].status.get(&g).and_then(|s| s.members.as_ref()).is_none(),
                "healthy follower {} should report GroupStatus::members == None while hearing leader",
                f + 1
            );
        }
        // Enable `grows` (as in `grow`/`growx`): every voter has applied the
        // 3-voter configuration, so `others_whole` must be true for each voter.
        w.cfg.extra.grows = true;
        for &i in &voters {
            assert!(w.others_whole(g, i), "others_whole must be true for healthy 3-voter group (victim node {})", i + 1);
        }
        // Demote a follower to learner (2 voters + 1 learner), wait for all
        // nodes to apply the 2-voter configuration, then record all 3 nodes in
        // `w.groups[&g]` (simulating the window after promotion commits on the
        // leader before followers apply it): `others_whole` must return false.
        let demoted = followers[0];
        let kept: Vec<usize> = voters.iter().copied().filter(|&i| i != demoted).collect();
        let demote = w.add_task(
            Admin::ChangeMembers { group: g, voters: w.node_ids(&kept), learners: vec![w.node_id(demoted)] },
            voters.clone(),
            false,
            false,
        );
        assert!(run_until(&mut w, 15_000, &|w| w.task_done(demote)), "demote ChangeMembers did not finish");
        let settled = run_until(&mut w, 5_000, &|w| {
            w.nodes[demoted].machine.as_ref().is_some_and(|m| m.debug_raft().into_iter().any(|(h, r)| h == g && !r.voter))
        });
        assert!(settled, "demoted node did not apply learner conf");
        let after_demote = w.now + 1_000 * MS;
        run_until(&mut w, 1_000, &|w| w.now >= after_demote);
        w.groups.insert(g, voters.clone());
        for &i in &voters {
            assert!(!w.others_whole(g, i), "others_whole must be false when surviving voters have not applied 3-voter conf (victim node {})", i + 1);
        }
    }

    /// `World::record_voters` must prune any removed voter from `World::behind`,
    /// even when the removed node is alive (e.g. emptied/drained rather than
    /// `planner.is_dead`), while preserving entries for voters that stay in `g`.
    #[test]
    fn record_voters_prunes_removed_live_voter_from_behind() {
        let extra = crate::Extra { copies: true, ..crate::Extra::default() };
        let cfg = crate::SimConfig {
            dcs: 1,
            nodes: 4,
            groups: 1,
            sync_on_commit: Some(false),
            extra,
            ..crate::SimConfig::default()
        };
        let mut w = crate::kv::world(cfg);
        let g = *w.groups.keys().next().expect("one group");
        let voters = w.groups[&g].clone();
        assert_eq!(voters.len(), 3);
        let spare = (0..w.nodes.len()).find(|i| !voters.contains(i)).expect("spare node");
        let removed = voters[0];

        w.now = 10_000 * MS;
        w.note_power_loss(removed);
        assert!(!w.planner.is_dead(removed));
        assert!(w.behind.contains_key(&(g, removed)));
        assert!(!w.others_whole(g, voters[1]));

        let next_ids = w.node_ids(&[voters[1], voters[2], spare]);
        w.record_voters(g, &next_ids);

        assert!(!w.behind.contains_key(&(g, removed)), "removed live voter must be pruned from behind");
        assert!(w.others_whole(g, voters[1]), "others_whole must not be suppressed by removed voter");

        w.unguarded.insert(g);
        let at = 11_000 * MS;
        w.now = at;
        w.note_power_loss(voters[1]);
        assert!(
            w.double_losses.get(&g).is_none_or(Vec::is_empty),
            "single-voter power loss must not pair with removed voter: {:?}",
            w.double_losses.get(&g)
        );
        assert!(!w.double_loss_allowed(g, at), "single-voter power loss must not be excused as double loss");

        // A voter that remains in `g` across a swap stays in `behind`.
        let swap_ids = w.node_ids(&[voters[1], spare, removed]);
        w.record_voters(g, &swap_ids);
        assert!(w.behind.contains_key(&(g, voters[1])), "retained voter must stay in behind");
    }
}
