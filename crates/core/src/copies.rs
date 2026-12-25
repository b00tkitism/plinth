//! Which engine holds which copy of a DC's groups of three voters: the
//! copies of an engine that is gone are made again on others, an engine an
//! operator empties gives its copies away, and copies go from full engines
//! to empty ones until they are about even (docs/DESIGN.md, "Copies").
//!
//! One way for all three, a step at a time: a new member joins as a learner
//! (`Add`), and once it has the log it takes the place of the voter that
//! leaves, in one change (`Swap`). So a group never has fewer good copies
//! than before, and a write never waits for the new one. A group rescued
//! from its last copy gets the other two the same way, one after the other,
//! only that nobody leaves for them. A learner on an engine for voters *is*
//! the copy on its way, whoever added it, so a planner that ends in between
//! leaves nothing another one cannot go on with. All that is remembered
//! between two rounds is who refused a step lately ([`Refused`]): others are
//! asked first. A member the group no longer lists
//! finds that out by itself and removes its files.
//!
//! [`plan`] is a pure function of what a planner sees; the helper's planner
//! and the simulator's carry its steps out.

use crate::control::{GroupStatus, Members, Role};
use crate::{GroupId, LogIndex, NodeId};
use std::collections::{BTreeMap, BTreeSet};

/// Whether an engine is there.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Presence {
    /// It answers.
    #[default]
    Up,
    /// It does not, but not for long: it may be starting again.
    Down,
    /// Silent for so long that its copies are made again elsewhere.
    Gone,
}

/// An engine that may hold voters.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EngineView {
    /// Its server: two copies of a group are never put on one.
    pub server: String,
    /// Whether it is there.
    pub presence: Presence,
    /// An operator empties it.
    pub drained: bool,
    /// It gets no copy: its disk is filling up, or it runs with one voter per
    /// group.
    pub filling: bool,
}

/// The copies of one group.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GroupView {
    /// Its voters, as its leader says (etcd's record may be a change behind,
    /// if a planner ended before it wrote that).
    pub voters: Vec<NodeId>,
    /// Its learners on engines for voters: copies on their way in.
    pub incoming: Vec<NodeId>,
    /// The member that leads.
    pub leader: Option<NodeId>,
    /// The members that run and have the log, but for its newest entries.
    pub caught_up: BTreeSet<NodeId>,
    /// Engines that answered and hold no member of the group.
    pub absent: BTreeSet<NodeId>,
    /// Members that have been behind for long and get no further ([`Behind`]).
    pub stuck: BTreeSet<NodeId>,
    /// A move of a vshard between groups runs: only a copy that is lost is made
    /// again (a move may stay unfinished for long).
    pub busy: bool,
}

/// Rounds in which others are asked first to lead, after an engine refused to:
/// with one every ten seconds, as long as a disk counts as slow.
const LEAD_ROUNDS: u32 = 6;
/// Each leadership that did not stay doubles that, up to so many rounds, if it
/// comes within `LOST_KNOWN` rounds after the last wait.
const LEAD_ROUNDS_MAX: u32 = 180;
const LOST_KNOWN: u32 = 60;
/// The same for a new copy of a group: an engine takes none while it has files
/// of an earlier member, which may last.
const COPY_ROUNDS: u32 = 60;
/// The same for a group to be restored: one that has no voter left serves
/// nothing until then.
const RESTORE_ROUNDS: u32 = 6;

/// The engines that refused a step lately, each with the rounds left in which
/// others are asked first.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Refused {
    lead: BTreeMap<NodeId, u32>,
    /// Those that lost a leadership they were given: for how long the last one
    /// was held against them, and for how long that is known.
    lost: BTreeMap<NodeId, (u32, u32)>,
    copy: BTreeMap<(GroupId, NodeId), u32>,
    stuck: BTreeMap<NodeId, u32>,
    restore: BTreeMap<NodeId, u32>,
}

impl Refused {
    /// `node` was not fit to lead a group.
    pub fn did_not_lead(&mut self, node: NodeId) {
        self.lead.insert(node, LEAD_ROUNDS);
    }

    /// `node` led a group that it was given, but not for long: it cannot load it,
    /// or ends again and again, and each time the group serves nothing for a
    /// while. Returns whether that happens over and over.
    pub fn did_not_keep(&mut self, node: NodeId) -> bool {
        // Of several groups given at once, one counts.
        if self.lead.contains_key(&node) {
            return false;
        }
        let wait = self.lost.get(&node).map_or(LEAD_ROUNDS, |(last, _)| (last * 2).min(LEAD_ROUNDS_MAX));
        self.lost.insert(node, (wait, wait + LOST_KNOWN));
        self.lead.insert(node, wait);
        wait > 2 * LEAD_ROUNDS
    }

    /// `node` did not start a copy of `group`.
    pub fn did_not_copy(&mut self, group: GroupId, node: NodeId) {
        self.copy.insert((group, node), COPY_ROUNDS);
    }

    /// A member on `node` gets no further: new copies there may not either.
    pub fn is_stuck(&mut self, node: NodeId) {
        self.stuck.insert(node, COPY_ROUNDS);
    }

    /// `node` did not do its part of a group's restore.
    pub fn did_not_restore(&mut self, node: NodeId) {
        self.restore.insert(node, RESTORE_ROUNDS);
    }

    /// Another round of the planner begins.
    pub fn next_round(&mut self) {
        let lasts = |left: &mut u32| {
            let lasts = *left > 0;
            *left = left.saturating_sub(1);
            lasts
        };
        self.lead.retain(|_, left| lasts(left));
        self.lost.retain(|_, (_, left)| lasts(left));
        self.copy.retain(|_, left| lasts(left));
        self.stuck.retain(|_, left| lasts(left));
        self.restore.retain(|_, left| lasts(left));
    }

    /// Whether `node` refused to lead a group lately.
    pub fn to_lead(&self, node: NodeId) -> bool {
        self.lead.contains_key(&node)
    }

    /// Whether `node` refused a copy of `group` lately, or got no further with
    /// one of any group.
    pub fn to_copy(&self, group: GroupId, node: NodeId) -> bool {
        self.copy.contains_key(&(group, node)) || self.stuck.contains_key(&node)
    }

    /// Whether `node` failed at a group's restore lately.
    pub fn to_restore(&self, node: NodeId) -> bool {
        self.restore.contains_key(&node)
    }
}

/// What a planner sees.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Copies {
    /// Every engine that may hold voters, those that hold some and are gone
    /// included.
    pub engines: BTreeMap<NodeId, EngineView>,
    /// Every group of the DC that is to have three voters (`COPIES`; two or
    /// four in a change, fewer after a rescue).
    pub groups: BTreeMap<GroupId, GroupView>,
    /// Who refused a step lately.
    pub refused: Refused,
}

/// One step for one group. Each may be done twice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CopyStep {
    /// Start an empty member on `node` and add it as a learner, unless it is
    /// a voter already.
    Add {
        /// Group.
        group: GroupId,
        /// The engine that gets the copy.
        node: NodeId,
    },
    /// Make the learner on `node` a voter and remove the voter on `out`, in
    /// one change.
    Swap {
        /// Group.
        group: GroupId,
        /// The voter that leaves; none if the group has too few.
        out: Option<NodeId>,
        /// The learner that takes its place.
        node: NodeId,
    },
    /// Remove the learner on `node`: nobody leaves for it any more, or its
    /// engine is gone.
    Cancel {
        /// Group.
        group: GroupId,
        /// The learner's engine.
        node: NodeId,
    },
    /// Hand leadership to `to`: the leader is the voter that leaves.
    Lead {
        /// Group.
        group: GroupId,
        /// The new leader.
        to: NodeId,
    },
}

impl CopyStep {
    /// The group the step is for.
    pub fn group(&self) -> GroupId {
        match *self {
            Self::Add { group, .. } | Self::Swap { group, .. } | Self::Cancel { group, .. } | Self::Lead { group, .. } => group,
        }
    }
}

/// What to do now.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CopyPlan {
    /// At most one step per group.
    pub steps: Vec<CopyStep>,
    /// Groups with a voter that is to leave and no engine for a new copy.
    pub no_place: Vec<GroupId>,
    /// So many servers are gone or cut off at once that their copies are not made
    /// again (`GONE_SHARE`): rather a broken network than broken servers.
    pub too_many_gone: Option<usize>,
}

/// Copies a group is to have.
const COPIES: usize = 3;
/// Copies on their way at once for engines that are gone or emptied.
pub const COPIES_AT_ONCE: usize = 8;
/// Copies are made again while at most one server in so many is gone (and
/// always for one server).
const GONE_SHARE: usize = 10;

/// Engines one engine should share groups with (as voters) at most;
/// placement goes past it only to keep slots even. Every loop turn sends
/// once per engine it has traffic for, so the fewer partners, the fewer
/// sends per write; a dead engine's groups still get new leaders on
/// several survivors.
pub const PARTNERS_MAX: usize = 4;
/// Slots past the emptiest engine's that the partner bound may cost.
const SLOTS_APART: usize = 1;

/// Groups each pair of engines shares as voters (pair `(a, b)` with
/// `a < b`).
pub type Pairs = BTreeMap<(NodeId, NodeId), usize>;

/// Count the pairs of `voters`.
pub fn add_pairs(pairs: &mut Pairs, voters: &[NodeId]) {
    for (i, a) in voters.iter().enumerate() {
        for b in &voters[i + 1..] {
            *pairs.entry((*a.min(b), *a.max(b))).or_insert(0) += 1;
        }
    }
}

/// How full the engines are, and who shares groups with whom.
pub struct Placement<'a> {
    /// The engines a copy may go to, with their servers.
    pub servers: BTreeMap<NodeId, &'a str>,
    /// Copies per engine.
    pub slots: BTreeMap<NodeId, usize>,
    /// Copies per server.
    per_server: BTreeMap<&'a str, usize>,
    pairs: Pairs,
    partners: BTreeMap<NodeId, BTreeSet<NodeId>>,
}

impl<'a> Placement<'a> {
    /// For the engines `servers`, with the copies `slots` and `pairs` count.
    pub fn new(servers: BTreeMap<NodeId, &'a str>, slots: BTreeMap<NodeId, usize>, pairs: Pairs) -> Self {
        let mut per_server = BTreeMap::new();
        for (e, s) in &servers {
            *per_server.entry(*s).or_insert(0) += slots.get(e).copied().unwrap_or(0);
        }
        let mut partners: BTreeMap<NodeId, BTreeSet<NodeId>> = BTreeMap::new();
        for (a, b) in pairs.keys() {
            partners.entry(*a).or_default().insert(*b);
            partners.entry(*b).or_default().insert(*a);
        }
        Self { servers, slots, per_server, pairs, partners }
    }

    fn slot(&self, e: NodeId) -> usize {
        self.slots.get(&e).copied().unwrap_or(0)
    }

    fn shared(&self, e: NodeId, with: &[NodeId]) -> usize {
        with.iter().map(|c| self.pairs.get(&(e.min(*c), e.max(*c))).copied().unwrap_or(0)).sum()
    }

    /// Whether every engine of `with` and `e` stay within `PARTNERS_MAX`.
    fn fits(&self, e: NodeId, with: &[NodeId]) -> bool {
        let count = |n: NodeId| self.partners.get(&n).map_or(0, BTreeSet::len);
        with.iter().all(|c| self.partners.get(&e).is_some_and(|p| p.contains(c)) || (count(e) < PARTNERS_MAX && count(*c) < PARTNERS_MAX))
    }

    /// The engine for a copy of a group whose other copies are on `with`,
    /// among those `open` allows: one with the fewest copies. Among engines
    /// within `SLOTS_APART` of it, those that keep every engine within
    /// `PARTNERS_MAX` partners come first, then the one with fewer copies,
    /// then the one sharing the fewest groups with `with`, so groups spread
    /// over the allowed pairs, then the one on the emptiest server. Slot
    /// balance beats the partner bound: a full DC grows by a server whose
    /// engines have no partners yet, and its groups must not all land on the
    /// same few old engines.
    pub fn best(&self, with: &[NodeId], open: impl Fn(NodeId, &str) -> bool) -> Option<NodeId> {
        let least = self.servers.iter().filter(|(e, s)| open(**e, s)).map(|(e, _)| self.slot(*e)).min()?;
        self.servers
            .iter()
            .filter(|(e, s)| open(**e, s) && self.slot(**e) <= least + SLOTS_APART)
            .min_by_key(|(e, s)| (!self.fits(**e, with), self.slot(**e), self.shared(**e, with), self.per_server.get(*s).copied().unwrap_or(0), **e))
            .map(|(e, _)| *e)
    }

    /// A copy went to `e`, beside those on `with`.
    pub fn put(&mut self, e: NodeId, with: &[NodeId]) {
        *self.slots.entry(e).or_insert(0) += 1;
        if let Some(s) = self.servers.get(&e) {
            *self.per_server.entry(*s).or_insert(0) += 1;
        }
        for c in with {
            *self.pairs.entry((e.min(*c), e.max(*c))).or_insert(0) += 1;
            self.partners.entry(e).or_default().insert(*c);
            self.partners.entry(*c).or_default().insert(e);
        }
    }

    /// `n` engines for the voters of a new group, each on a different server.
    /// `None` with fewer than `n` servers.
    pub fn place_group(&mut self, n: usize) -> Option<Vec<NodeId>> {
        if self.per_server.len() < n {
            return None;
        }
        let mut chosen: Vec<NodeId> = Vec::with_capacity(n);
        while chosen.len() < n {
            let used: BTreeSet<&str> = chosen.iter().filter_map(|c| self.servers.get(c).copied()).collect();
            let e = self.best(&chosen, |_, s| !used.contains(s))?;
            self.put(e, &chosen);
            chosen.push(e);
        }
        Some(chosen)
    }
}

impl Copies {
    fn is_gone(&self, n: NodeId) -> bool {
        self.engines.get(&n).is_some_and(|e| e.presence == Presence::Gone)
    }

    /// Whether `g`'s copy on `n` is one the group can no longer count on.
    fn cut_off(&self, g: &GroupView, n: NodeId) -> bool {
        self.is_gone(n) || g.stuck.contains(&n)
    }

    fn is_drained(&self, n: NodeId) -> bool {
        self.engines.get(&n).is_some_and(|e| e.drained)
    }

    fn server(&self, n: NodeId) -> Option<&str> {
        self.engines.get(&n).map(|e| e.server.as_str())
    }

    /// Whether a copy on `node` shares no server with those on `keep`.
    fn apart(&self, node: NodeId, keep: &[NodeId]) -> bool {
        let s = self.server(node);
        keep.iter().all(|k| *k != node && self.server(*k) != s)
    }

    /// Whether a new copy of `g` may be on `node`, beside those on `keep`.
    fn may_go(&self, g: &GroupView, keep: &[NodeId], node: NodeId) -> bool {
        self.apart(node, keep) && !g.voters.contains(&node)
    }

    /// How many servers have an engine that holds voters and is gone, that is
    /// gone or gets no further, and that holds voters at all.
    fn gone_servers(&self) -> (usize, usize, usize) {
        let holding: BTreeSet<NodeId> = self.groups.values().flat_map(|g| g.voters.iter().copied()).collect();
        let servers = |which: &dyn Fn(NodeId) -> bool| holding.iter().filter(|n| which(**n)).filter_map(|n| self.server(*n)).collect::<BTreeSet<_>>().len();
        let cut_off: BTreeSet<NodeId> = self.groups.values().flat_map(|g| g.voters.iter().copied().filter(|v| self.cut_off(g, *v))).collect();
        // One an operator empties is not a surprise.
        let surprise = |n| !self.is_drained(n);
        (servers(&|n| self.is_gone(n) && surprise(n)), servers(&|n| cut_off.contains(&n) && surprise(n)), servers(&|_| true))
    }
}

/// What the engines that answered say, by group.
pub type Told<'a> = BTreeMap<GroupId, Vec<(NodeId, &'a GroupStatus)>>;

/// The statuses of the engines that answered, by group.
pub fn told(statuses: &[(NodeId, Vec<GroupStatus>)]) -> Told<'_> {
    let mut told = Told::new();
    for (node, s) in statuses.iter().flat_map(|(n, list)| list.iter().map(|s| (*n, s))) {
        told.entry(s.group).or_default().push((node, s));
    }
    told
}

/// The member that leads, what it says, and the group's members: of two that
/// say they lead, the one with the higher term. `None` while the members
/// change.
pub fn leader<'a>(told: &[(NodeId, &'a GroupStatus)]) -> Option<(NodeId, &'a GroupStatus, &'a Members)> {
    let (node, s) = told.iter().filter(|(_, s)| s.role == Role::Leader).max_by_key(|(_, s)| s.term)?;
    Some((*node, s, s.members.as_ref()?))
}

/// The members of a group that lost its majority, as its copy on `node` knows
/// them: that of a change etcd may not have. `None` if another copy (`told`)
/// hears a leader or has more committed, and so may know of a newer change,
/// or if this one is no voter as far as it knows: it left, or lost its log.
/// `None` too if it names a voter that is not in `recorded`, etcd's members. A
/// newcomer is recorded as a learner before it gets a vote, so that is an
/// older list: of a copy whose log was cut, or that was never told it left.
pub fn last_known<'a>(told: &[(NodeId, &'a GroupStatus)], node: NodeId, recorded: &Members) -> Option<&'a Members> {
    let (_, last) = told.iter().find(|(n, _)| *n == node)?;
    let behind = |s: &GroupStatus| s.role == Role::NoLeader && s.commit <= last.commit;
    let known = |n: &NodeId| recorded.voters.contains(n) || recorded.learners.contains(n);
    let members = last.members.as_ref().filter(|m| m.voters.contains(&node) && m.voters.iter().all(known))?;
    told.iter().all(|(_, s)| behind(s)).then_some(members)
}

/// The members that are behind their leader, each with the highest commit it told
/// and since when it told no higher one. Their engines answer, so one that
/// nothing reaches, or that cannot write, looks like one that catches up.
#[derive(Clone, Debug, Default)]
pub struct Behind(BTreeMap<(GroupId, NodeId), (LogIndex, u64)>);

impl Behind {
    /// What the members say at `now_ms`.
    pub fn look(&mut self, told: &Told<'_>, now_ms: u64) {
        self.look_at(told, &BTreeSet::new(), now_ms);
    }

    /// What the members say at `now_ms`, with the engines that `answered` (one
    /// that answered without the group has no member of it, and gets no further
    /// if its start keeps failing).
    pub fn look_at(&mut self, told: &Told<'_>, answered: &BTreeSet<NodeId>, now_ms: u64) {
        let before = std::mem::take(&mut self.0);
        for (group, members) in told {
            // One that left the group may still have its files, and say so.
            let Some((_, leads, has)) = leader(members) else { continue };
            for node in has.voters.iter().chain(&has.learners) {
                let at = (*group, *node);
                let status = members.iter().find(|(n, _)| n == node).map(|(_, s)| *s);
                let tells = status.map(|s| s.commit);
                // A member that still guards a lost or joining tail is not
                // caught up (`GroupView::new`) even at the leader's commit.
                if tells >= Some(leads.commit) && !status.is_some_and(|s| s.tail_guard) {
                    continue;
                }
                // An engine that ends at every write is away now, and then reads
                // its log: neither is a move. One that told nothing since it
                // was not behind is only silent, unless it answered without the group.
                let same = before.get(&at).copied().filter(|(highest, _)| tells <= Some(*highest));
                let absent = answered.contains(node).then_some(LogIndex(0));
                self.0.extend(same.or(tells.or(absent).map(|c| (c, now_ms))).map(|since| (at, since)));
            }
        }
    }

    /// The members that got no further for `after_ms` (0: never).
    pub fn stuck(&self, now_ms: u64, after_ms: u64) -> BTreeMap<GroupId, BTreeSet<NodeId>> {
        let mut stuck: BTreeMap<GroupId, BTreeSet<NodeId>> = BTreeMap::new();
        for ((group, node), _) in self.0.iter().filter(|(_, (_, since))| after_ms > 0 && now_ms.saturating_sub(*since) >= after_ms) {
            stuck.entry(*group).or_default().insert(*node);
        }
        stuck
    }
}

impl GroupView {
    /// A group etcd records with the members `recorded`, from what its
    /// members say (`told`) and which engines answered. `is_copy`: whether a
    /// learner is a copy on its way, not a read replica or another DC's. A
    /// member is caught up at most `lag_max` entries behind the leader.
    pub fn new(recorded: &Members, told: &[(NodeId, &GroupStatus)], answered: &BTreeSet<NodeId>, is_copy: impl Fn(NodeId) -> bool, lag_max: u64) -> Self {
        // Without a leader, or while its members change, it is left alone.
        let leads = leader(told);
        let has = leads.map_or(recorded, |(_, _, members)| members);
        let incoming: Vec<NodeId> = has.learners.iter().copied().filter(|n| is_copy(*n)).collect();
        let members = || has.voters.iter().chain(&incoming).copied();
        let at = |n: NodeId| told.iter().find(|(t, _)| *t == n).map(|(_, s)| *s);
        let whole = |s: &GroupStatus| !s.loading && !s.tail_guard && leads.is_some_and(|(_, l, _)| s.commit.0.saturating_add(lag_max) >= l.commit.0);
        Self {
            voters: has.voters.clone(),
            leader: leads.map(|(n, _, _)| n),
            caught_up: members().filter(|n| at(*n).is_some_and(whole)).collect(),
            absent: members().filter(|n| answered.contains(n) && at(*n).is_none()).collect(),
            stuck: BTreeSet::new(),
            busy: false,
            incoming,
        }
    }

    fn without(&self, out: NodeId) -> Vec<NodeId> {
        self.voters.iter().copied().filter(|v| *v != out).collect()
    }

    /// A rescued group that has not got all its copies back.
    fn short(&self) -> bool {
        self.voters.len() < COPIES
    }

    /// Every voter runs and has the log: one may leave by choice.
    fn whole(&self) -> bool {
        self.voters.iter().all(|v| self.caught_up.contains(v))
    }
}

/// Whether `gone` servers of the `holding` ones with copies are more than break
/// at once: rather a broken network, or a power cut.
pub fn too_many_gone(gone: usize, holding: usize) -> bool {
    gone > (holding / GONE_SHARE).max(1)
}

/// A group that needs a new copy, with none on its way.
struct Due<'a> {
    group: GroupId,
    view: &'a GroupView,
    /// The voter that is to leave; none if the group has too few.
    out: Option<NodeId>,
    /// The voters that stay.
    keep: Vec<NodeId>,
    /// Every engine the copy may go to refused it lately.
    refused: bool,
}

/// The groups that need a new copy, of `groups` with the voter that is to leave
/// each. Those with a copy that is cut off, or too few, come first.
/// Those that every engine left refused come last: another group's copy may go there.
fn due<'a>(c: &Copies, place: &Placement<'_>, groups: impl Iterator<Item = (GroupId, &'a GroupView, Option<NodeId>)>) -> Vec<Due<'a>> {
    let mut due: Vec<Due<'a>> = groups
        .filter(|(_, g, leaving)| g.incoming.is_empty() && (g.short() || leaving.is_some()))
        .map(|(group, view, leaving)| {
            // A group short of copies gets them before any voter leaves.
            let out = leaving.filter(|_| !view.short());
            let keep = out.map_or_else(|| view.voters.clone(), |v| view.without(v));
            let refused = place.servers.keys().filter(|e| c.may_go(view, &keep, **e)).all(|e| c.refused.to_copy(group, *e));
            Due { group, view, out, keep, refused }
        })
        .collect();
    due.sort_by_key(|d| (d.refused, d.out.is_some_and(|v| !c.cut_off(d.view, v))));
    due
}

/// The steps to take now. `even`: also move copies from full engines to
/// empty ones, one at a time and only while nothing else is to be moved.
pub fn plan(c: &Copies, even: bool) -> CopyPlan {
    let mut out = CopyPlan::default();
    // Those that get no further do not hold up the copies of those that are
    // gone: one broken path between two servers makes both of them such.
    let (gone, cut_off, holding) = c.gone_servers();
    let (replace_gone, replace_stuck) = (!too_many_gone(gone, holding), !too_many_gone(cut_off, holding));
    if !replace_stuck {
        out.too_many_gone = Some(if replace_gone { cut_off } else { gone });
    }
    // Nothing is lost if it leaves: it is not there or gets no further, or its
    // engine has no member of the group.
    let lost = |g: &GroupView, v: NodeId| c.cut_off(g, v) || g.absent.contains(&v);
    // The voter that is to leave, one that is lost first.
    let leaving = |g: &GroupView| -> Option<NodeId> {
        let find = |f: &dyn Fn(NodeId) -> bool| g.voters.iter().copied().find(|v| f(*v));
        let replaced = |v| if c.is_gone(v) { replace_gone } else { replace_stuck || !g.stuck.contains(&v) };
        let first = |v| lost(g, v) && (c.is_drained(v) || replaced(v));
        // One of two on a server, as a group has them that was made while
        // servers were missing: that server's loss would stop it.
        let doubled = |v| g.leader != Some(v) && !c.apart(v, &g.without(v));
        find(&first).or_else(|| find(&|v| c.is_drained(v))).or_else(|| find(&doubled))
    };
    let mut slots: BTreeMap<NodeId, usize> = BTreeMap::new();
    let mut pairs = Pairs::new();
    for g in c.groups.values() {
        g.voters.iter().chain(&g.incoming).for_each(|v| *slots.entry(*v).or_insert(0) += 1);
        add_pairs(&mut pairs, &g.voters);
    }
    let free = |e: &EngineView| e.presence == Presence::Up && !e.drained && !e.filling;
    let servers = c.engines.iter().filter(|(_, e)| free(e)).map(|(n, e)| (*n, e.server.as_str())).collect();
    let mut place = Placement::new(servers, slots, pairs);
    // Engines a copy is on its way to: one at a time each.
    let mut arriving: BTreeSet<NodeId> = c.groups.values().flat_map(|g| g.incoming.iter().copied()).collect();
    let mut on_the_way = c.groups.values().filter(|g| !g.incoming.is_empty()).count();
    let ready = || c.groups.iter().filter(|(_, g)| !g.busy || g.short() || g.voters.iter().any(|v| lost(g, *v))).filter_map(|(id, g)| Some((*id, g, g.leader?)));

    for (group, g, leader) in ready() {
        let Some(&node) = g.incoming.last() else { continue };
        let fits = |v: NodeId| c.apart(node, &g.without(v));
        let nobody_waits = || {
            // Begun to even out: the fullest engine gives, if that still helps.
            let slot = |v: NodeId| place.slot(v);
            g.voters.iter().copied().filter(|v| fits(*v) && slot(*v) >= slot(node)).max_by_key(|v| (slot(*v), *v))
        };
        let step = if g.incoming.len() > 1 || c.cut_off(g, node) || c.is_drained(node) || !c.engines.contains_key(&node) {
            CopyStep::Cancel { group, node }
        } else if !g.caught_up.contains(&node) {
            // Its engine lost it, or never got the first step.
            if !g.absent.contains(&node) {
                continue;
            }
            CopyStep::Add { group, node }
        } else if g.short() {
            match c.apart(node, &g.voters) {
                true => CopyStep::Swap { group, out: None, node },
                false => CopyStep::Cancel { group, node },
            }
        } else if leaving(g).is_some_and(|v| lost(g, v) && !fits(v)) {
            // It shares a server with a voter that stays: the lost one's
            // copy has to go elsewhere, and only one is made at a time.
            CopyStep::Cancel { group, node }
        } else {
            match leaving(g).filter(|v| fits(*v)).or_else(nobody_waits) {
                None => CopyStep::Cancel { group, node },
                Some(v) if !lost(g, v) && !g.whole() => continue,
                Some(v) if v == leader => {
                    let to = g.without(v).into_iter().filter(|t| g.caught_up.contains(t)).min_by_key(|t| (c.refused.to_lead(*t), c.is_drained(*t), place.slot(*t), *t));
                    let Some(to) = to else { continue };
                    CopyStep::Lead { group, to }
                }
                Some(v) => CopyStep::Swap { group, out: Some(v), node },
            }
        };
        out.steps.push(step);
    }

    let due = due(c, &place, ready().map(|(group, g, _)| (group, g, leaving(g))));
    for Due { group, view: g, out: voter, keep, refused } in &due {
        if let Some(v) = voter.filter(|v| g.absent.contains(v) && !c.is_drained(*v) && !g.stuck.contains(v)) {
            // Never started, or not there any more.
            out.steps.push(CopyStep::Add { group: *group, node: v });
            continue;
        }
        if on_the_way >= COPIES_AT_ONCE || voter.is_some_and(|v| !lost(g, v) && !g.whole()) {
            continue;
        }
        match place.best(keep, |e, _| c.may_go(g, keep, e) && !arriving.contains(&e) && c.refused.to_copy(*group, e) == *refused) {
            Some(node) => {
                place.put(node, keep);
                arriving.insert(node);
                on_the_way += 1;
                out.steps.push(CopyStep::Add { group: *group, node });
            }
            None if !place.servers.keys().any(|e| c.may_go(g, keep, *e)) => out.no_place.push(*group),
            None => {}
        }
    }

    // An absent stuck voter that cannot be replaced elsewhere (no spare server
    // or too many cut off at once) is still retried on its own engine so it
    // recovers once the engine accepts `JoinGroup` again.
    for (group, g, _) in ready() {
        if !g.incoming.is_empty() || out.steps.iter().any(|s| s.group() == group) {
            continue;
        }
        let absent = g.voters.iter().copied().find(|v| {
            g.absent.contains(v)
                && !c.is_drained(*v)
                && !c.is_gone(*v)
                && (!replace_stuck || !place.servers.keys().any(|e| c.may_go(g, &g.without(*v), *e)))
        });
        if let Some(node) = absent {
            out.steps.push(CopyStep::Add { group, node });
        }
    }

    if even && replace_gone && due.is_empty() && on_the_way == 0 {
        out.steps.extend(even_out(c, &place).filter(|s| !out.steps.iter().any(|o| o.group() == s.group())));
    }
    out
}

/// The copy to move from a full engine to one with at least two fewer.
fn even_out(c: &Copies, place: &Placement<'_>) -> Option<CopyStep> {
    let least = place.servers.keys().map(|e| place.slot(*e)).min()?;
    let mut full: Vec<NodeId> = place.servers.keys().copied().filter(|e| place.slot(*e) >= least + 2).collect();
    full.sort_by_key(|e| (std::cmp::Reverse(place.slot(*e)), *e));
    for from in full {
        let mut groups: Vec<(&GroupId, &GroupView)> = c.groups.iter().filter(|(_, g)| !g.busy && g.leader.is_some() && g.voters.contains(&from) && g.whole()).collect();
        // One it does not lead: no leadership has to move.
        groups.sort_by_key(|(id, g)| (g.leader == Some(from), **id));
        for (group, g) in groups {
            let keep = g.without(from);
            let node = place.best(&keep, |e, _| place.slot(e) + 2 <= place.slot(from) && c.may_go(g, &keep, e) && !c.refused.to_copy(*group, e));
            if let Some(node) = node {
                return Some(CopyStep::Add { group: *group, node });
            }
        }
    }
    None
}

#[cfg(test)]
#[path = "copies_tests.rs"]
mod tests;
