//! `Extra::copies`: the planner that keeps three good copies of every group
//! (`plinth_core::copies`), as `plinth-helper`'s carries its plan out: one
//! step after the other, each tried once a round. With faults, an engine
//! dies for good or for long, others are emptied for a while, and the planner
//! ends between any two of its steps, also after a group changed its members
//! and before that is recorded (`World::groups` is etcd's record).

use super::{SimEngine, SimMachine, World, MS};
use plinth_core::control::{Admin, DiskSpace, GroupStatus, Members, ToEngine};
use plinth_core::copies::{self, Copies, CopyPlan, CopyStep, EngineView, GroupView, Presence};
use plinth_core::{DcId, GroupId, NodeId};
use rand::Rng;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// From one round to the next (the real planner: 10 s).
const ROUND: u64 = 1_000 * MS;
/// An engine silent for this long is gone (the real planner: 10 min).
const GONE_AFTER: u64 = 4_000 * MS;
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
    /// The steps of this round still to do: each is one or two admin steps.
    steps: VecDeque<VecDeque<(usize, Admin)>>,
    /// When the first of them was sent.
    sent: Option<u64>,
    /// Engines that do not start again before a time (`u64::MAX`: never).
    dead: BTreeMap<usize, u64>,
    died: bool,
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
                let plan = self.copy_plan(dc);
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
        if !self.planner.died && self.rng.gen_bool(0.5) {
            // With a second copy lost, a write only the two held is gone.
            let whole = self.votes_in(i).into_iter().all(|g| self.others_whole(g, i)) && !self.has_a_last_copy(i);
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
            // What a dead one held, the others and the new one hold.
            let planner = &self.planner;
            self.behind.retain(|(h, n), _| *h != g || voters.contains(n) || !planner.is_dead(*n));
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
        self.groups.iter().filter(|(g, v)| v.len() > 1 && self.group_dc.get(*g) == Some(&dc)).map(|(g, _)| *g).collect()
    }

    /// Record the members groups have where a planner ended before it did.
    fn follow_members(&mut self, dc: DcId) {
        let statuses = self.told(dc);
        let told = copies::told(&statuses);
        for g in self.shared_groups(dc) {
            if let Some((_, _, members)) = told.get(&g).and_then(|t| copies::leader(t)) {
                self.record_voters(g, &members.voters);
            }
        }
    }

    /// The same for the DC of `g`, before another change of its members.
    pub(crate) fn follow_members_of(&mut self, g: GroupId) {
        if let Some(dc) = self.group_dc.get(&g).copied().filter(|_| self.cfg.extra.copies) {
            self.follow_members(dc);
        }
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
            let filling = self.nodes[i].room != DiskSpace::Ok;
            engines.insert(node, EngineView { server: format!("s{i}"), presence, drained: emptied, filling });
        }
        let told = copies::told(&statuses);
        let moving = self.moving_groups();
        let groups = self.shared_groups(dc).into_iter().map(|g| {
            let recorded = Members { voters: self.node_ids(&self.groups[&g]), learners: self.replica_ids(g) };
            let is_copy = |n: NodeId| engines.contains_key(&n);
            let view = GroupView::new(&recorded, told.get(&g).map_or(&[], Vec::as_slice), &answered, is_copy, LAG_MAX);
            (g, GroupView { busy: moving.contains(&g), ..view })
        });
        let groups = groups.collect();
        Copies { engines, groups }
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
                voters.retain(|n| *n != out);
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
