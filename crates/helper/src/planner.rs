//! Placement planner: even leaders over engines and servers (B1), even
//! voters for new groups (B2), the hottest vshard moved out of a group that
//! stays hot (B3), a group of its own for a very hot vshard (B5), and
//! groups kept under `max_group_state_mib` of state (a crashed
//! leader's group loads in about a second). New groups' voters go to
//! the emptiest engines and, among those, keep each engine within
//! `PARTNERS_MAX` partner engines where they can (fewer sends per write),
//! spread over those pairs, so a crashed engine's groups get new leaders
//! on several survivors, which load them in parallel.
//!
//! The decisions are pure functions of a [`Snapshot`] ([`Planner::round`],
//! [`placement`], [`servers_of`], [`snapshot`]). [`Driver`] reads the
//! cluster and carries them out with the existing steps: `TransferLeader`
//! and the vshard [`Mover`].
//!
//! It also drops the notes of keys whose home left the DC, once no restore
//! can bring one back (`Driver::settle_left`). In a DC without a planner one
//! helper does only that ([`settle_notes`]).
//!
//! One planner runs per DC: all helpers but those with `[planner] enabled =
//! false` compete for a lock in etcd (`<root>planner`) with the holder and a
//! number that goes up, renewed every round and before each action of a round
//! (`Coord` has no leases). What an operator asks of the planner is refused
//! where none is at work ([`at_work`]).
//! Two planners for a while are harmless: moves and group records are
//! CAS-guarded, and a transfer only hands leadership to a caught-up voter.
//!
//! A server is the host part of an engine's peer address. With fewer than
//! three hosts (a one-key bench) every engine counts as its own server.

use crate::cluster::{self, each_within, Cluster, STATUS_WAIT};
use crate::config::PlannerConfig;
use crate::coord::Coord;
use crate::homemove::{arrived_key, arrived_keys, arrived_value, left_keys, LET_GO, NOT_IMPORTED, SERVED_AGAIN};
use crate::mover::{record_of, Mover, Outcome, OwnedMove};
use crate::proto::FreeId;
use crate::restore::{self, Detector, Lost};
use plinth_directory::keys::{group_value, left_value, node_key, parse_group_value, parse_rescue_value, rescue_value, restore_value, unit_name, EtcdKeys, GroupMembers, MoveIntent, Rescue};
use plinth_directory::ClusterView;
use plinth_core::config::Voters;
use plinth_core::control::{Admin, GroupStatus, Members, Role};
use plinth_core::copies::{self, add_pairs, Copies, CopyStep, EngineView, Placement, Presence, Refused};
use plinth_core::{DcId, DirEpoch, GroupId, Key, LeftKey, LogIndex, MapEpoch, MoveUnit, NodeId, VShardId};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::watch;
use tokio::time::Instant;


/// One group of this DC as the planner sees it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GroupView {
    /// Voters per etcd.
    pub voters: Vec<NodeId>,
    /// The voter reporting itself leader in the highest term.
    pub leader: Option<NodeId>,
    /// Commit index and loading flag of each voter and read replica that
    /// answered.
    pub members: BTreeMap<NodeId, (LogIndex, bool)>,
    /// Leader's commands applied in the last status interval.
    pub load: u32,
    /// Leader's hottest vshards, most first.
    pub hot: Vec<(VShardId, u32)>,
    /// Vshards the map gives this group.
    pub vshards: usize,
    /// Leader's state bytes (`GroupStatus::state_bytes`).
    pub state_bytes: u64,
    /// The vshards the map gives this group that may move, in order.
    pub owned: Vec<VShardId>,
    /// Read replicas per etcd: learners in this DC.
    pub replicas: Vec<NodeId>,
    /// Leader's read replicas setting (`GroupStatus::replicas`).
    pub want_replicas: u8,
}

impl GroupView {
    /// Whether member `n` answered and has the leader's log but for `lag_max`
    /// entries.
    fn caught_up(&self, n: NodeId, lag_max: u64) -> bool {
        let lead = self.leader.and_then(|l| self.members.get(&l));
        lead.zip(self.members.get(&n)).is_some_and(|((lead, _), (commit, loading))| !loading && commit.0.saturating_add(lag_max) >= lead.0)
    }

    /// Whether the group has a leader that knows its load and its state: one that
    /// still loads says 0 of both.
    fn measured(&self) -> bool {
        self.leader.and_then(|l| self.members.get(&l)).is_some_and(|(_, loading)| !loading)
    }
}

/// The cluster for one planning round.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    /// Every engine with a helper that may hold voters, and its server.
    pub servers: BTreeMap<NodeId, String>,
    /// Every read-only engine with a helper (read replicas only), and its
    /// server.
    pub readers: BTreeMap<NodeId, String>,
    /// Every group of this DC.
    pub groups: BTreeMap<GroupId, GroupView>,
    /// Groups named by a recorded move (never touched while it lasts).
    pub moving: BTreeSet<GroupId>,
    /// Engines whose disk is filling up or that are emptied: nothing new goes
    /// to them.
    pub closed: BTreeSet<NodeId>,
    /// Vshards that are not moved. A restored group still has an old copy of
    /// some (`GroupStatus::strays`): it takes no import of one, and every move of
    /// one puts off the end of that copy (`Driver::settle_strays`). Of others a
    /// key moves to or from another DC: they cannot be frozen meanwhile.
    pub staying: BTreeSet<VShardId>,
    /// Engines an operator empties: the read replicas there go to others.
    pub drained: BTreeSet<NodeId>,
    /// Engines that answered `status_of` in this round.
    pub answered: BTreeSet<NodeId>,
    /// Read-only engines that did not answer for long: the read replicas
    /// there are made again on others.
    pub gone: BTreeSet<NodeId>,
    /// Members that get no further though their engine answers
    /// (`copies::Behind`): such a read replica is made again on another too.
    pub stuck: BTreeMap<GroupId, BTreeSet<NodeId>>,
    /// Who refused a leadership or a replica lately.
    pub refused: Refused,
    /// Voters of a new group; `None`: there is to be none now, as the engines
    /// differ in that, or none told yet.
    pub voters: Option<Voters>,
}

impl Snapshot {
    /// Whether a unit may move to `g`: no voter's engine is closed.
    fn has_room(&self, g: &GroupView) -> bool {
        !g.voters.iter().any(|v| self.closed.contains(v))
    }

    /// The hottest vshard of `g` and its load, if it may move.
    fn hottest(&self, g: &GroupView) -> Option<(VShardId, u32)> {
        g.hot.first().copied().filter(|(v, _)| !self.staying.contains(v))
    }

    /// Whether a new group can be placed: each voter on its own server.
    fn fits_a_group(&self) -> bool {
        let open: BTreeSet<&String> = self.servers.iter().filter(|(n, _)| !self.closed.contains(n)).map(|(_, server)| server).collect();
        self.voters.is_some_and(|v| open.len() >= v.get())
    }
}

/// What the planner wants done.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decision {
    /// Hand the group's leadership to a caught-up voter.
    Transfer {
        /// Group.
        group: GroupId,
        /// New leader.
        to: NodeId,
    },
    /// Move a hot group's hottest vshard to the least-loaded group.
    Move {
        /// Vshard.
        vshard: VShardId,
        /// Its group now.
        from: GroupId,
        /// Target group.
        to: GroupId,
    },
    /// Give the vshard a group of its own.
    Dedicate {
        /// Vshard.
        vshard: VShardId,
        /// Its group now.
        from: GroupId,
    },
    /// The group is over its state limit and no group has room: move the
    /// vshard to a new (or empty) group, which takes more later.
    Split {
        /// Vshard.
        vshard: VShardId,
        /// Its group now.
        from: GroupId,
    },
    /// Add a read replica on a read-only engine, or remove one, to match
    /// the group's setting.
    Replica {
        /// Group.
        group: GroupId,
        /// The read-only engine.
        node: NodeId,
        /// Add (else remove).
        add: bool,
    },
}

/// A line about what waits for an operator is logged at most this often, each
/// on its own.
const ALARM_EVERY_MS: u64 = 60_000;
/// Wrong records of etcd named one by one each time.
const WRONG_LISTED: usize = 10;

/// A group without a leader for so long does not get one by itself: an election
/// takes seconds, and the servers of a power cut some minutes to boot.
const LEADERLESS_MS: u64 = 5 * 60_000;

/// A leadership the planner gave stayed if it is still there after so long.
const GIVEN_MS: u64 = 10 * 60_000;
/// The statuses that show who leads are a second old at most.
const GIVEN_SEEN_MS: u64 = 5_000;

/// A planner that hears fewer than half of the engines with a helper in etcd
/// for so long is cut off itself: it lets the lock go, and leaves it to the
/// others for as long.
const DEAF_MS: u64 = 60_000;
/// Not again for so long. If the others hear no more, the planners would take
/// turns, and none would count to the end of any wait.
const DEAF_AGAIN_MS: u64 = 60 * 60_000;

/// What may wait for an operator, for as long as he takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Waits {
    /// Records in etcd that a person wrote and nobody can act on.
    Records,
    /// The planner, for the records an older etcd lacks.
    Etcd,
    /// The planner, for helpers that registered one address.
    Addresses,
    /// Copies of groups of several voters.
    Copies,
    /// Members that get no further.
    Stuck,
    /// Groups without a leader.
    Leaders,
    /// Engines that keep no leadership.
    Leaderships,
    /// Read replicas.
    Replicas,
    /// Groups of one voter that lost it.
    Restores,
    /// Engines that run with one voter per group beside those with three.
    Voters,
}

/// Read replica changes at most per round (each is a Raft membership
/// change and a join).
const REPLICA_CHANGES_PER_ROUND: usize = 8;

/// Engines with a helper (placement counts only those), and of those the
/// ones that may hold voters and the read-only ones.
pub fn live_engines(view: &ClusterView) -> (BTreeMap<NodeId, String>, BTreeMap<NodeId, String>) {
    view.peers.iter().filter(|(n, _)| view.helpers.contains_key(n)).map(|(n, a)| (*n, a.clone())).partition(|(n, _)| !view.read_only(*n))
}

/// Server of each of `engines`: the host of its peer address. With every
/// engine the DC ever had on one host, a test setup, each counts as a server.
/// One that is down or closed says as much of that as any other: without it
/// two copies of a group could go to one server.
pub fn servers_of(view: &ClusterView, engines: impl IntoIterator<Item = NodeId>) -> BTreeMap<NodeId, String> {
    let one_host = view.peers.values().map(|a| host_of(a)).collect::<BTreeSet<_>>().len() < 2;
    let host = |n: &NodeId| view.peers.get(n).filter(|_| !one_host).map(|a| host_of(a).to_string());
    engines.into_iter().map(|n| (n, host(&n).unwrap_or_else(|| format!("node{}", n.0)))).collect()
}

/// The host part of an address.
pub(crate) fn host_of(addr: &str) -> &str {
    addr.rsplit_once(':').map_or(addr, |(h, _)| h)
}

/// Voter slots per engine (every group of the view).
pub fn slots_of(view: &ClusterView) -> BTreeMap<NodeId, usize> {
    let mut slots = BTreeMap::new();
    for m in view.groups.values() {
        for v in &m.voters {
            *slots.entry(*v).or_insert(0) += 1;
        }
    }
    slots
}

/// Groups each pair of engines shares as voters (pair `(a, b)` with
/// `a < b`). O(groups × voters²); the planner's, never per request.
pub fn pairs_of(view: &ClusterView) -> BTreeMap<(NodeId, NodeId), usize> {
    let mut pairs = BTreeMap::new();
    for m in view.groups.values() {
        add_pairs(&mut pairs, &m.voters);
    }
    pairs
}

/// How full the engines of `servers` are, per `view`.
pub fn placement<'a>(view: &ClusterView, servers: &'a BTreeMap<NodeId, String>) -> Placement<'a> {
    Placement::new(servers.iter().map(|(n, s)| (*n, s.as_str())).collect(), slots_of(view), pairs_of(view))
}

/// What [`copies::plan`] decides from: the engines for voters and this DC's
/// groups of three voters, per etcd (`view`), the statuses of the
/// engines that answered, the groups in recorded moves, which engines have not
/// answered for long (`gone`), and which members got no further for as long
/// (`stuck`).
pub fn copies_of(
    view: &ClusterView,
    statuses: &[(NodeId, Vec<GroupStatus>)],
    moving: &BTreeSet<GroupId>,
    gone: impl Fn(NodeId) -> bool,
    stuck: &BTreeMap<GroupId, BTreeSet<NodeId>>,
    lag_max: u64,
) -> Copies {
    let answered: BTreeSet<NodeId> = statuses.iter().map(|(n, _)| *n).collect();
    let told = copies::told(statuses);
    let groups = shared_groups(view).map(|(id, m)| {
        let recorded = Members { voters: m.voters.clone(), learners: m.learners.clone() };
        let is_copy = |n: NodeId| n.dc() == id.dc() && !view.read_only(n);
        let g = copies::GroupView::new(&recorded, told.get(id).map_or(&[], Vec::as_slice), &answered, is_copy, lag_max);
        (*id, copies::GroupView { busy: moving.contains(id), stuck: stuck.get(id).cloned().unwrap_or_default(), ..g })
    });
    let holders = holders(view);
    let known: BTreeSet<NodeId> = view.peers.keys().copied().filter(|n| answered.contains(n) && !view.read_only(*n)).chain(holders).collect();
    let engines = servers_of(view, known).into_iter().map(|(n, server)| {
        let presence = match () {
            () if answered.contains(&n) => Presence::Up,
            // Nobody waits for an engine that is to go anyway.
            () if gone(n) || view.drained(n) => Presence::Gone,
            () => Presence::Down,
        };
        let filling = view.filling(n) || view.runs_with.get(&n) == Some(&Voters::ONE);
        (n, EngineView { server, presence, drained: view.drained(n), filling })
    });
    Copies { engines: engines.collect(), groups: groups.collect(), refused: Refused::default() }
}

/// This DC's groups that are to have three voters: those with more than one,
/// and those whose one voter's engine runs with three: made before that one
/// did, or restored.
fn shared_groups(view: &ClusterView) -> impl Iterator<Item = (&GroupId, &GroupMembers)> {
    let grows = |v: &NodeId| view.runs_with.get(v) == Some(&Voters::THREE);
    view.groups.iter().filter(move |(_, m)| (m.voters.len() > 1 || m.voters.first().is_some_and(grows)) && m.restored.is_none())
}

/// The groups whose members are not those etcd records, with those they
/// have: a planner or an operator's tool ended between the two. The leader
/// says so, or the last copy of a group that is to be rescued, if another
/// recorded voter has a helper (`restore::restore` refuses then) and every
/// such one answered.
fn unrecorded(view: &ClusterView, statuses: &[(NodeId, Vec<GroupStatus>)]) -> BTreeMap<GroupId, GroupMembers> {
    let told = copies::told(statuses);
    let last_known = |id: &GroupId, m: &GroupMembers| {
        let (node, told) = (view.rescues.get(id)?.node, told.get(id)?);
        let mut others = m.voters.iter().filter(|n| **n != node && view.helpers.contains_key(n)).peekable();
        others.peek()?;
        others.all(|n| statuses.iter().any(|(a, _)| a == n)).then(|| {
            copies::last_known(told, node, &Members { voters: m.voters.clone(), learners: m.learners.clone() })
        })?
    };
    view.groups
        .iter()
        .filter(|(_, m)| !m.voters.is_empty() && m.restored.is_none())
        .filter_map(|(id, m)| Some((*id, m, copies::leader(told.get(id)?).map(|l| l.2).or_else(|| last_known(id, m))?)))
        .map(|(id, m, has)| (id, m, GroupMembers { voters: has.voters.clone(), learners: has.learners.clone(), restored: None }))
        .filter(|(_, m, has)| !same_members(m, has))
        .map(|(id, _, has)| (id, has))
        .collect()
}

/// Whether both name the same voters and learners, in any order.
fn same_members(a: &GroupMembers, b: &GroupMembers) -> bool {
    let set = |nodes: &[NodeId]| nodes.iter().copied().collect::<BTreeSet<_>>();
    set(&a.voters) == set(&b.voters) && set(&a.learners) == set(&b.learners)
}

/// The engines with a copy, or a copy on its way to them, per etcd.
fn holders(view: &ClusterView) -> BTreeSet<NodeId> {
    view.groups.iter().flat_map(|(g, m)| m.voters.iter().copied().chain(view.incoming(*g))).collect()
}

/// What `gone_readers` found: which silent read-only engines' replicas may be
/// replaced, whether stuck ones may be replaced too, and how many servers are
/// gone or cut off at once if too many are (`copies::too_many_gone`).
#[derive(Debug, PartialEq, Eq)]
struct GoneReaders {
    gone: BTreeSet<NodeId>,
    replace_stuck: bool,
    too_many: Option<usize>,
}

/// The read-only engines with replicas that are `gone`, whether those with
/// a `stuck` one are few enough too, and how many servers are gone or cut off
/// at once if too many are (`copies::too_many_gone`). One an operator
/// empties is not a surprise, and not among them.
fn gone_readers(view: &ClusterView, gone: impl Fn(NodeId) -> bool, stuck: &BTreeMap<GroupId, BTreeSet<NodeId>>) -> GoneReaders {
    let servers = servers_of(view, replica_holders(view));
    let gone: BTreeSet<NodeId> = servers.keys().copied().filter(|n| !view.drained(*n) && gone(*n)).collect();
    let stuck: BTreeSet<NodeId> = stuck.values().flatten().copied().filter(|n| !view.drained(*n)).collect();
    let count = |nodes: &mut dyn Iterator<Item = &NodeId>| nodes.filter_map(|n| servers.get(n)).collect::<BTreeSet<_>>().len();
    let of = count(&mut servers.keys());
    let (gone_servers, cut_off) = (count(&mut gone.iter()), count(&mut gone.union(&stuck)));
    let (replace_gone, replace_stuck) = (!copies::too_many_gone(gone_servers, of), !copies::too_many_gone(cut_off, of));
    let too_many = (!replace_stuck).then_some(if replace_gone { cut_off } else { gone_servers });
    GoneReaders { gone: if replace_gone { gone } else { BTreeSet::new() }, replace_stuck, too_many }
}

/// The read-only engines with a replica, per etcd.
fn replica_holders(view: &ClusterView) -> BTreeSet<NodeId> {
    view.groups.keys().flat_map(|g| view.replicas(*g)).collect()
}

/// Since when each engine that holds copies did not answer.
#[derive(Default)]
struct Silent(BTreeMap<NodeId, u64>);

impl Silent {
    /// A round at `now_ms` in which `answered` answered.
    fn look(&mut self, view: &ClusterView, answered: &BTreeSet<NodeId>, now_ms: u64) {
        let silent: BTreeSet<NodeId> = holders(view).into_iter().chain(replica_holders(view)).filter(|n| !answered.contains(n)).collect();
        self.0.retain(|n, _| silent.contains(n));
        for n in silent {
            self.0.entry(n).or_insert(now_ms);
        }
    }

    /// Whether `n` did not answer for `after_ms` (0: never).
    fn gone(&self, n: NodeId, now_ms: u64, after_ms: u64) -> bool {
        after_ms > 0 && self.0.get(&n).is_some_and(|since| now_ms.saturating_sub(*since) >= after_ms)
    }
}

/// Since when no engine says that it leads each group. One that lost most of its
/// voters serves nothing until they are back, or an operator rescues it.
#[derive(Default)]
struct Leaderless(BTreeMap<GroupId, u64>);

impl Leaderless {
    /// What the engines say at `now_ms`; the groups without a leader for
    /// `LEADERLESS_MS`.
    fn look(&mut self, view: &ClusterView, statuses: &[(NodeId, Vec<GroupStatus>)], now_ms: u64) -> Vec<GroupId> {
        let led: BTreeSet<GroupId> = statuses.iter().flat_map(|(_, list)| list).filter(|s| s.role == Role::Leader).map(|s| s.group).collect();
        // One that was restored as another is over, and a reserved one not made.
        let without = view.groups.iter().filter(|(g, m)| !m.voters.is_empty() && m.restored.is_none() && !led.contains(g));
        let before = std::mem::take(&mut self.0);
        self.0 = without.map(|(g, _)| (*g, before.get(g).copied().unwrap_or(now_ms))).collect();
        self.0.iter().filter(|(_, since)| now_ms.saturating_sub(**since) >= LEADERLESS_MS).map(|(g, _)| *g).collect()
    }
}

/// Build a round's snapshot from the DC's etcd view, the statuses of the
/// engines that answered, the groups in recorded moves, and the vshards of the
/// keys in recorded home moves.
pub fn snapshot(view: &ClusterView, statuses: &[(NodeId, Vec<GroupStatus>)], moving: BTreeSet<GroupId>, of_keys: BTreeSet<VShardId>) -> Snapshot {
    let mut vshards: BTreeMap<GroupId, usize> = BTreeMap::new();
    for (g, _) in view.map.values() {
        *vshards.entry(*g).or_insert(0) += 1;
    }
    let mut groups: BTreeMap<GroupId, GroupView> = view
        .groups
        .iter()
        .map(|(g, m)| {
            let replicas = view.replicas(*g).collect();
            (*g, GroupView { voters: m.voters.clone(), vshards: vshards.get(g).copied().unwrap_or(0), replicas, ..GroupView::default() })
        })
        .collect();
    let strays = statuses.iter().flat_map(|(_, list)| list).flat_map(|s| s.strays.iter().copied());
    let staying: BTreeSet<VShardId> = strays.chain(of_keys).collect();
    for (v, (g, _)) in view.map.iter().filter(|(v, _)| !staying.contains(v)) {
        if let Some(gv) = groups.get_mut(g) {
            gv.owned.push(*v);
        }
    }
    let mut terms: BTreeMap<GroupId, u64> = BTreeMap::new();
    for (node, list) in statuses {
        for s in list {
            // Learner copies of other DCs' groups are not ours to plan.
            let Some(g) = groups.get_mut(&s.group) else { continue };
            if !g.voters.contains(node) && !g.replicas.contains(node) {
                continue;
            }
            g.members.insert(*node, (s.commit, s.loading));
            // An old leader may still answer after a new one was elected.
            if s.role == Role::Leader && terms.get(&s.group).is_none_or(|t| s.term > *t) {
                terms.insert(s.group, s.term);
                g.leader = Some(*node);
                g.load = s.load;
                g.hot = s.hot.clone();
                g.state_bytes = s.state_bytes;
                g.want_replicas = s.replicas;
            }
        }
    }
    let (voting, reading) = live_engines(view);
    let closed = view.space.keys().chain(view.drains.keys()).copied().collect();
    let answered = statuses.iter().map(|(n, _)| *n).collect();
    Snapshot { servers: servers_of(view, voting.into_keys()), readers: servers_of(view, reading.into_keys()), groups, moving, closed, drained: view.drains.keys().copied().collect(), answered, gone: BTreeSet::new(), stuck: BTreeMap::new(), staying, refused: Refused::default(), voters: view.voters_per_group().ok().flatten() }
}

/// Read replica changes toward each led group's setting (at most one per
/// group, `REPLICA_CHANGES_PER_ROUND` in all; none for `busy` groups).
/// Replicas on engines that are emptied or gone, or that get no further, do not
/// count: each group gets others first, and those go once the others have the log (as of `lag_max`).
/// With no engine left for another, one on an emptied engine goes all the
/// same, and one on a silent engine stays. One whose engine answered without it
/// is started again. Those that every engine left refused lately come last.
pub fn replica_changes(s: &Snapshot, busy: &BTreeSet<GroupId>, lag_max: u64) -> Vec<Decision> {
    let mut readers = Readers::of(s);
    let mut out = Vec::new();
    for (id, g) in &s.groups {
        if g.leader.is_none() || busy.contains(id) {
            continue;
        }
        let want = usize::from(g.want_replicas);
        let (leaving, staying): (Vec<NodeId>, Vec<NodeId>) = g.replicas.iter().partition(|n| s.drained.contains(n) || s.gone.contains(n) || s.stuck.get(id).is_some_and(|stuck| stuck.contains(n)));
        let next = (staying.len() < want).then(|| readers.place(s, *id, g, &staying)).flatten();
        let absent = (staying.len() <= want)
            .then(|| staying.iter().copied().filter(|n| s.answered.contains(n) && !g.members.contains_key(n)).min_by_key(|n| (s.refused.to_copy(*id, *n), *n)))
            .flatten();
        let not_needed = match staying.len() > want {
            true => readers.fullest(&staying),
            false if !staying.iter().all(|n| g.caught_up(*n, lag_max)) => None,
            false if staying.len() == want => readers.fullest(&leaving),
            false => leaving.iter().copied().find(|n| s.drained.contains(n)),
        };
        let retry_stuck = (staying.len() < want)
            .then(|| {
                leaving
                    .iter()
                    .copied()
                    .filter(|n| !s.drained.contains(n) && !s.gone.contains(n) && s.answered.contains(n) && !g.members.contains_key(n))
                    .min_by_key(|n| (s.refused.to_copy(*id, *n), *n))
            })
            .flatten();
        if let Some(node) = next {
            readers.add(node, g.leader);
            out.push(Decision::Replica { group: *id, node, add: true });
        } else if let Some(node) = absent {
            out.push(Decision::Replica { group: *id, node, add: true });
        } else if let Some(node) = not_needed {
            *readers.count.entry(node).or_insert(1) -= 1;
            out.push(Decision::Replica { group: *id, node, add: false });
        } else if let Some(node) = retry_stuck {
            out.push(Decision::Replica { group: *id, node, add: true });
        }
    }
    out.sort_by_key(|d| matches!(d, Decision::Replica { group, node, add: true } if s.refused.to_copy(*group, *node)));
    out.truncate(REPLICA_CHANGES_PER_ROUND);
    out
}

/// What the read-only engines hold while a round plans.
struct Readers {
    /// Replicas on each.
    count: BTreeMap<NodeId, usize>,
    /// Those with replicas of each leader's groups.
    led: BTreeSet<(NodeId, NodeId)>,
    /// The even share of all replicas.
    share: usize,
}

impl Readers {
    fn of(s: &Snapshot) -> Self {
        let wanted: usize = s.groups.values().map(|g| g.replicas.len().max(usize::from(g.want_replicas))).sum();
        let mut readers = Self { count: s.readers.keys().map(|n| (*n, 0)).collect(), led: BTreeSet::new(), share: wanted.div_ceil(s.readers.len().max(1)) };
        for g in s.groups.values() {
            g.replicas.iter().for_each(|r| readers.add(*r, g.leader));
        }
        readers
    }

    fn add(&mut self, node: NodeId, leader: Option<NodeId>) {
        *self.count.entry(node).or_insert(0) += 1;
        self.led.extend(leader.map(|l| (l, node)));
    }

    /// The engine for a new replica of `g` beside those on `staying`, in this
    /// order of preference: one that did not refuse it lately; on a server none
    /// of those use; one below its even
    /// share of all replicas; one already holding a replica of a group with the
    /// same leader (the leader then sends them in one send per flush,
    /// `Peers::hold`); the one with the fewest replicas.
    fn place(&self, s: &Snapshot, id: GroupId, g: &GroupView, staying: &[NodeId]) -> Option<NodeId> {
        let used: BTreeSet<&str> = staying.iter().filter_map(|r| s.readers.get(r)).map(String::as_str).collect();
        let open = s.readers.iter().filter(|(n, _)| !g.replicas.contains(n) && !s.closed.contains(n) && !s.gone.contains(n));
        let best = open.min_by_key(|(n, server)| {
            let held = self.count.get(n).copied().unwrap_or(0);
            let shared = g.leader.is_some_and(|l| self.led.contains(&(l, **n)));
            (s.refused.to_copy(id, **n), used.contains(server.as_str()), held >= self.share, !shared, held, **n)
        });
        best.map(|(n, _)| *n)
    }

    /// The one of `nodes` with the most replicas.
    fn fullest(&self, nodes: &[NodeId]) -> Option<NodeId> {
        nodes.iter().copied().max_by_key(|n| (self.count.get(n).copied().unwrap_or(0), *n))
    }
}

/// The lock value to write if `me` may hold the planner lock, now
/// `<holder> <number>`: it is free, unreadable or already ours, or its
/// holder let it go (`idle`: it did not renew it for long; or it is `gone`).
/// The number goes up with each renewal. No server's clock is in it: one
/// that ran ahead would hold the lock long after its end.
pub fn take_lock(current: Option<&str>, me: NodeId, idle: bool, gone: impl Fn(NodeId) -> bool) -> Option<String> {
    let held = current.and_then(parse_lock);
    match held {
        Some((node, _)) if node != me && !idle && !gone(node) => None,
        _ => Some(format!("{} {}", me.0, held.map_or(0, |(_, n)| n).wrapping_add(1))),
    }
}

/// Who holds the lock, and its number.
fn parse_lock(value: &str) -> Option<(NodeId, u64)> {
    let (node, number) = value.split_once(' ')?;
    Some((NodeId(node.parse().ok()?), number.parse().ok()?))
}

/// Whether `me` wrote this lock value.
fn holds(value: &str, me: NodeId) -> bool {
    value.split_once(' ').is_some_and(|(n, _)| n == me.0.to_string())
}

/// Count rounds in a row that `hot` held; reset when it does not.
fn bump(streaks: &mut BTreeMap<GroupId, u32>, g: GroupId, hot: bool) {
    if hot {
        let c = streaks.entry(g).or_insert(0);
        *c = c.saturating_add(1);
    } else {
        streaks.remove(&g);
    }
}

/// The planner's decisions and the little history they need: last
/// transfer per group, hot streaks and cooldowns. The history is lost when
/// another helper takes over, so a new planner first waits out one
/// cooldown and one transfer gap.
pub struct Planner {
    cfg: PlannerConfig,
    started_ms: u64,
    last_transfer: BTreeMap<GroupId, u64>,
    hot_streak: BTreeMap<GroupId, u32>,
    alone_streak: BTreeMap<GroupId, u32>,
    cooldown_until: BTreeMap<GroupId, u64>,
    /// State bytes of the vshards this planner moved, each as of its last move
    /// (at most `VSHARDS`). Nobody tells the size of one.
    sizes: BTreeMap<VShardId, u64>,
    /// The last move for size or load, until its outcome is seen.
    last: Option<LastMove>,
    /// The vshard whose move just failed ([`Self::did_not_go`]).
    failed: Option<VShardId>,
    /// The last move was one for size.
    size_last: bool,
}

/// A move that was decided.
struct LastMove {
    vshard: VShardId,
    from: GroupId,
    /// The target and its state bytes then; `None`: a group of its own.
    to: Option<(GroupId, u64)>,
}

impl Planner {
    /// A planner taking over at `now_ms`.
    pub fn new(cfg: PlannerConfig, now_ms: u64) -> Self {
        Self {
            cfg,
            started_ms: now_ms,
            last_transfer: BTreeMap::new(),
            hot_streak: BTreeMap::new(),
            alone_streak: BTreeMap::new(),
            cooldown_until: BTreeMap::new(),
            sizes: BTreeMap::new(),
            last: None,
            failed: None,
            size_last: false,
        }
    }

    /// One round: at most one move (B5, then the state limit and B3, in turns
    /// if both have one), then leadership transfers, never for a group in a
    /// move.
    pub fn round(&mut self, s: &Snapshot, now_ms: u64) -> Vec<Decision> {
        self.last_transfer.retain(|g, _| s.groups.contains_key(g));
        self.hot_streak.retain(|g, _| s.groups.contains_key(g));
        self.alone_streak.retain(|g, _| s.groups.contains_key(g));
        self.cooldown_until.retain(|g, until| s.groups.contains_key(g) && now_ms < *until);

        let mut out = Vec::new();
        let mut busy = s.moving.clone();
        if let Some(d) = self.hot_move(s, now_ms) {
            match &d {
                Decision::Move { from, to, .. } => busy.extend([*from, *to]),
                Decision::Dedicate { from, .. } | Decision::Split { from, .. } => {
                    busy.insert(*from);
                }
                Decision::Transfer { .. } | Decision::Replica { .. } => {}
            }
            out.push(d);
        }
        out.extend(self.balance_leaders(s, now_ms, &busy));
        out.extend(replica_changes(s, &busy, self.cfg.lag_max));
        out
    }

    fn cooling(&self, g: GroupId, now: u64) -> bool {
        now < self.started_ms.saturating_add(self.cfg.cooldown_ms) || self.cooldown_until.get(&g).is_some_and(|t| now < *t)
    }

    /// Both groups rest after a move; their streaks start again.
    fn settle(&mut self, groups: &[GroupId], now: u64) {
        for g in groups {
            self.cooldown_until.insert(*g, now.saturating_add(self.cfg.cooldown_ms));
            self.hot_streak.remove(g);
            self.alone_streak.remove(g);
        }
    }

    /// B5, then B3. Hot means: for `hot_rounds` rounds in a row, a group's
    /// load above `hot_pct` of the average (B3) or its hottest vshard at
    /// `dedicate_load` or more (B5).
    fn hot_move(&mut self, s: &Snapshot, now: u64) -> Option<Decision> {
        self.see_last_move(s);
        let led: Vec<(GroupId, &GroupView)> = s.groups.iter().filter(|(_, g)| g.measured() && g.vshards > 0).map(|(id, g)| (*id, g)).collect();
        let (count, sum) = (led.len() as u128, led.iter().map(|(_, g)| u128::from(g.load)).sum::<u128>());
        for (id, g) in &led {
            let above = sum > 0 && u128::from(g.load) * 100 * count > u128::from(self.cfg.hot_pct) * sum;
            bump(&mut self.hot_streak, *id, above);
            let top = g.hot.first().map_or(0, |h| h.1);
            bump(&mut self.alone_streak, *id, self.cfg.dedicate_load > 0 && top >= self.cfg.dedicate_load && g.vshards >= 2);
        }
        let rounds = self.cfg.hot_rounds.max(1);
        let free: BTreeSet<GroupId> = led.iter().map(|(id, _)| *id).filter(|id| !s.moving.contains(id) && !self.cooling(*id, now)).collect();
        let ready = |streaks: &BTreeMap<GroupId, u32>, id: &GroupId| free.contains(id) && streaks.get(id).is_some_and(|c| *c >= rounds);

        // B5 first: moving a vshard that carries the load would only move
        // the hot spot to another group.
        let dedicate = led
            .iter()
            .filter(|(id, _)| ready(&self.alone_streak, id) && s.fits_a_group())
            .filter_map(|(id, g)| s.hottest(g).map(|(v, load)| (Reverse(load), *id, v)))
            .min();
        if let Some((_, from, vshard)) = dedicate {
            self.settle(&[from], now);
            return Some(Decision::Dedicate { vshard, from });
        }
        // No cooldown after a size move: an oversized group gives one
        // vshard per round until it fits (statuses show each move's effect
        // by the next round). That may take hundreds: a hot group has its turn
        // in between.
        let mut hot: Vec<(GroupId, &GroupView)> = led.iter().filter(|(id, g)| g.vshards >= 2 && ready(&self.hot_streak, id)).copied().collect();
        hot.sort_by_key(|(id, g)| (Reverse(g.load), *id));
        if std::mem::take(&mut self.size_last) {
            if let Some(d) = self.load_move(s, &led, &free, &hot, now) {
                return Some(d);
            }
        }
        if let Some(d) = self.size_move(s, &led, &free) {
            self.size_last = true;
            return Some(d);
        }
        self.load_move(s, &led, &free, &hot, now)
    }

    /// B3: the hottest vshard of one of the `hot` groups goes to the group with
    /// the least load.
    fn load_move(&mut self, s: &Snapshot, led: &[(GroupId, &GroupView)], free: &BTreeSet<GroupId>, hot: &[(GroupId, &GroupView)], now: u64) -> Option<Decision> {
        for &(from, g) in hot {
            let Some((vshard, v_load)) = s.hottest(g).filter(|(_, l)| *l > 0) else { continue };
            // A group with one vshard is dedicated (or left empty for a
            // dedicated vshard): never a target.
            // Never past the state limit (it would only move back).
            let limit = self.cfg.max_group_state_mib.saturating_mul(1 << 20);
            let bytes = self.bytes_of(vshard, self.sizes_in(g).1);
            let room = |tg: &GroupView| limit == 0 || tg.state_bytes.saturating_add(bytes) <= limit;
            let target = led.iter().filter(|(t, tg)| *t != from && tg.vshards >= 2 && free.contains(t) && room(tg) && s.has_room(tg)).min_by_key(|(t, tg)| (tg.load, *t));
            let Some(&(to, tg)) = target else { continue };
            // Only if the target stays below what the source keeps, or the
            // vshard would come back next time.
            if u64::from(tg.load) + u64::from(v_load) >= u64::from(g.load).saturating_sub(u64::from(v_load)) {
                continue;
            }
            self.settle(&[from, to], now);
            self.last = Some(LastMove { vshard, from, to: Some((to, tg.state_bytes)) });
            return Some(Decision::Move { vshard, from, to });
        }
        None
    }

    /// The state limit: the largest group over `max_group_state_mib` gives one
    /// vshard (`to_give`) to the group with the least state, if that stays under
    /// the limit with it, else to a new group (`Split`). Groups dedicated to a
    /// hot vshard (B5) take none, and a group with one vshard has none to give (a
    /// vshard over the limit stays). While no new group can be made, the
    /// next vshard or group that has a target gets its turn.
    fn size_move(&mut self, s: &Snapshot, led: &[(GroupId, &GroupView)], free: &BTreeSet<GroupId>) -> Option<Decision> {
        let limit = self.cfg.max_group_state_mib.saturating_mul(1 << 20);
        if limit == 0 {
            return None;
        }
        // What failed is tried again in the next round, as is a new group (none
        // can be made while a store is away): this one is for the others.
        let failed = self.failed.take();
        let may_split = failed.is_none() && s.fits_a_group();
        let dedicated = |g: &GroupView| self.cfg.dedicate_load > 0 && g.hot.first().is_some_and(|h| h.1 >= self.cfg.dedicate_load);
        let emptiest = led.iter().filter(|(t, tg)| free.contains(t) && !dedicated(tg) && s.has_room(tg)).min_by_key(|(t, tg)| (tg.state_bytes, *t));
        let target = |bytes: u64| emptiest.filter(|(_, tg)| tg.state_bytes.saturating_add(bytes) <= limit);
        let mut over: Vec<&(GroupId, &GroupView)> = led.iter().filter(|(id, g)| free.contains(id) && g.state_bytes > limit && g.vshards >= 2).collect();
        over.sort_by_key(|(id, g)| (Reverse(g.state_bytes), *id));
        let (from, vshard, to) = over.into_iter().find_map(|(from, g)| {
            let given = self.to_give(g, limit).into_iter().filter(|(_, v)| Some(*v) != failed);
            given.map(|(bytes, v)| (*from, v, target(bytes))).find(|(_, _, to)| to.is_some() || may_split)
        })?;
        self.last = Some(LastMove { vshard, from, to: to.map(|(to, tg)| (*to, tg.state_bytes)) });
        Some(match to {
            Some((to, _)) => Decision::Move { vshard, from, to: *to },
            None => Decision::Split { vshard, from },
        })
    }

    /// What `g`, which is over the limit, may give, with its bytes, best first:
    /// each of its large vshards, and the smallest of the others that is not among
    /// its hottest (so the move's delta stays small). The largest goes first if
    /// all its bytes have to go, or if it is over the limit itself and is to be
    /// alone, hot or not; else the smallest, as that is enough.
    fn to_give(&self, g: &GroupView, limit: u64) -> Vec<(u64, VShardId)> {
        let (large, average) = self.sizes_in(g);
        let hot: BTreeSet<VShardId> = g.hot.iter().map(|h| h.0).collect();
        let others = g.owned.iter().filter(|v| large.binary_search_by_key(*v, |l| l.1).is_err());
        let other = others.map(|v| (self.bytes_of(*v, average), *v)).min_by_key(|(bytes, v)| (hot.contains(v), *bytes, *v));
        let too_much = g.state_bytes.saturating_sub(limit);
        let (mut first, mut then): (Vec<_>, Vec<_>) = large.into_iter().chain(other).partition(|(bytes, _)| *bytes <= too_much || *bytes > limit);
        first.sort_unstable_by_key(|given| Reverse(*given));
        then.sort_unstable();
        first.extend(then);
        first
    }

    /// The vshards of `g` known to have more than twice the state of its others on
    /// average, with their bytes, in order, and the average of those others.
    fn sizes_in(&self, g: &GroupView) -> (Vec<(u64, VShardId)>, u64) {
        let average = |bytes: u64, of: usize| g.state_bytes.saturating_sub(bytes) / g.vshards.saturating_sub(of).max(1) as u64;
        let known = g.owned.iter().filter_map(|v| Some((*self.sizes.get(v)?, *v)));
        let large: Vec<(u64, VShardId)> = known.filter(|(bytes, _)| *bytes > average(*bytes, 1).saturating_mul(2)).collect();
        let average = average(large.iter().map(|l| l.0).sum(), large.len());
        (large, average)
    }

    /// The bytes to expect of `vshard`, in a group whose vshards have `average`: at
    /// least that many, as one that was small when it was moved may have grown.
    fn bytes_of(&self, vshard: VShardId, average: u64) -> u64 {
        self.sizes.get(&vshard).map_or(average, |known| average.max(*known))
    }

    /// What became of the last move, once the vshard's group is in no move and
    /// its leader has loaded: a new one grew by the vshard's size.
    fn see_last_move(&mut self, s: &Snapshot) {
        let Some(last) = self.last.take() else { return };
        let Some((at, g)) = s.groups.iter().find(|(_, g)| g.owned.binary_search(&last.vshard).is_ok()) else { return };
        if s.moving.contains(at) || !g.measured() {
            self.last = Some(last);
            return;
        }
        let before = match last.to {
            Some((to, before)) if to == *at => before,
            None if last.from != *at => 0,
            _ => return,
        };
        self.sizes.insert(last.vshard, g.state_bytes.saturating_sub(before));
    }

    /// `d` was not carried out: its vshard waits for one round, or the others
    /// would wait for as long as it fails.
    fn did_not_go(&mut self, d: &Decision) {
        if let Decision::Move { vshard, .. } | Decision::Split { vshard, .. } = d {
            self.failed = Some(*vshard);
        }
    }

    /// B1: hand leadership from crowded engines to caught-up voters on
    /// emptier ones. Each transfer lowers the sum of squared leader counts
    /// per engine plus per server, so rounds settle instead of swinging.
    /// When no single transfer lowers it, two chained transfers may (the
    /// second takes a leadership off the engine or server the first loaded):
    /// a pair is made only when both fit in the round and together lower it.
    /// Failing that, try a short chain that leaves the intermediate counts
    /// unchanged and lowers the spread across engines.
    fn balance_leaders(&mut self, s: &Snapshot, now: u64, busy: &BTreeSet<GroupId>) -> Vec<Decision> {
        let gap = self.cfg.transfer_gap_ms;
        if now < self.started_ms.saturating_add(gap) {
            return vec![];
        }
        let mut loads = Loads::of(s);
        let mut out = Vec::new();
        let mut done: BTreeSet<GroupId> = BTreeSet::new();
        while out.len() < self.cfg.transfers_per_round {
            let moves = self.candidates(s, now, busy, &done);
            let single = moves.iter().map(|m| (loads.delta(m), m)).filter(|(d, _)| *d < 0).min_by_key(|(d, m)| (*d, m.group, m.to));
            let chosen = match single {
                Some((_, m)) => vec![*m],
                None if out.len() + 2 <= self.cfg.transfers_per_round => match best_pair(&moves, &mut loads, PAIR_TRIES_MAX) {
                    Some((a, b)) => vec![a, b],
                    None => {
                        let room = self.cfg.transfers_per_round - out.len();
                        let Some(path) = leader_chain(&moves, &loads, room, PAIR_TRIES_MAX) else { break };
                        path
                    }
                },
                None => break,
            };
            for m in chosen {
                loads.apply(&m);
                done.insert(m.group);
                self.last_transfer.insert(m.group, now);
                out.push(Decision::Transfer { group: m.group, to: m.to });
            }
        }
        out
    }

    /// Every transfer allowed now: a group not busy, not moved this round
    /// or within the gap, from its leader to a caught-up, loaded voter that
    /// did not refuse one lately.
    fn candidates<'s>(&self, s: &'s Snapshot, now: u64, busy: &BTreeSet<GroupId>, done: &BTreeSet<GroupId>) -> Vec<Move<'s>> {
        let gap = self.cfg.transfer_gap_ms;
        let mut out = Vec::new();
        for (id, g) in &s.groups {
            let Some(l) = g.leader else { continue };
            if busy.contains(id) || done.contains(id) || self.last_transfer.get(id).is_some_and(|t| now < t.saturating_add(gap)) {
                continue;
            }
            let (Some(&(lead_commit, _)), Some(sl)) = (g.members.get(&l), s.servers.get(&l)) else { continue };
            for t in g.voters.iter().copied().filter(|t| *t != l && !s.closed.contains(t) && !s.refused.to_lead(*t)) {
                let (Some(&(commit, loading)), Some(st)) = (g.members.get(&t), s.servers.get(&t)) else { continue };
                if loading || commit.0.saturating_add(self.cfg.lag_max) < lead_commit.0 {
                    continue;
                }
                out.push(Move { group: *id, from: l, to: t, from_server: sl.as_str(), to_server: st.as_str() });
            }
        }
        out
    }
}

/// Most second steps [`best_pair`] looks at in one search: a round stays
/// cheap however many groups there are.
const PAIR_TRIES_MAX: usize = 1 << 16;

/// One leadership transfer the planner may make.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Move<'a> {
    group: GroupId,
    from: NodeId,
    to: NodeId,
    from_server: &'a str,
    to_server: &'a str,
}

/// Leaders per engine and per server while a round plans.
struct Loads<'a> {
    engine: BTreeMap<NodeId, i64>,
    server: BTreeMap<&'a str, i64>,
}

impl<'a> Loads<'a> {
    fn of(s: &'a Snapshot) -> Self {
        let mut engine: BTreeMap<NodeId, i64> = s.servers.keys().map(|n| (*n, 0)).collect();
        let mut server: BTreeMap<&str, i64> = s.servers.values().map(|v| (v.as_str(), 0)).collect();
        for g in s.groups.values() {
            if let Some(l) = g.leader {
                *engine.entry(l).or_insert(0) += 1;
                if let Some(srv) = s.servers.get(&l) {
                    *server.entry(srv.as_str()).or_insert(0) += 1;
                }
            }
        }
        Self { engine, server }
    }

    /// How a transfer changes the sum of squared leader counts per engine
    /// plus per server.
    fn delta(&self, m: &Move<'_>) -> i64 {
        let e = |n: NodeId| self.engine.get(&n).copied().unwrap_or(0);
        let sv = |x: &str| self.server.get(x).copied().unwrap_or(0);
        let mut delta = 2 * (e(m.to) - e(m.from) + 1);
        if m.from_server != m.to_server {
            delta += 2 * (sv(m.to_server) - sv(m.from_server) + 1);
        }
        delta
    }

    fn apply(&mut self, m: &Move<'a>) {
        self.shift(m.from, m.to, m.from_server, m.to_server);
    }

    fn undo(&mut self, m: &Move<'a>) {
        self.shift(m.to, m.from, m.to_server, m.from_server);
    }

    fn shift(&mut self, from: NodeId, to: NodeId, from_server: &'a str, to_server: &'a str) {
        *self.engine.entry(from).or_insert(0) -= 1;
        *self.engine.entry(to).or_insert(0) += 1;
        *self.server.entry(from_server).or_insert(0) -= 1;
        *self.server.entry(to_server).or_insert(0) += 1;
    }
}

/// The two chained transfers (of two groups) that together lower the
/// leader spread most, if any pair lowers it: the second moves a leadership
/// off the engine or server the first one loaded. At most `max_tries` second
/// steps are looked at; `loads` is left as it was.
fn best_pair<'a>(moves: &[Move<'a>], loads: &mut Loads<'a>, max_tries: usize) -> Option<(Move<'a>, Move<'a>)> {
    let mut best: Option<(i64, Move<'a>, Move<'a>)> = None;
    let mut tries = 0;
    for a in moves {
        let first = loads.delta(a);
        loads.apply(a);
        for b in moves.iter().filter(|b| b.group != a.group && (b.from == a.to || b.from_server == a.to_server)) {
            tries += 1;
            if tries > max_tries {
                break;
            }
            let total = first + loads.delta(b);
            if total < 0 && best.as_ref().is_none_or(|(d, x, y)| pair_key(total, a, b) < pair_key(*d, x, y)) {
                best = Some((total, *a, *b));
            }
        }
        loads.undo(a);
        if tries > max_tries {
            break;
        }
    }
    best.map(|(_, a, b)| (a, b))
}

/// On a path of transfers only the endpoints change their final counts.
/// Look for two engines at least two leaders apart, without increasing the
/// spread across servers. Visit each engine at most once per start, so no
/// group can be used twice (all its candidate edges have the same source).
/// Try at most four steps, within this round's budget. Stop after a bounded
/// number of edges even when none of the busy engines can reach a light one.
fn leader_chain<'a>(moves: &[Move<'a>], loads: &Loads<'a>, room: usize, mut left: usize) -> Option<Vec<Move<'a>>> {
    use std::collections::VecDeque;

    let limit = room.min(4);
    let least = *loads.engine.values().min()?;
    if limit < 3 || loads.engine.values().all(|&n| n <= least + 1) {
        return None;
    }
    left = left.checked_sub(moves.len())?;
    let mut edges = BTreeMap::<_, Vec<_>>::new();
    for m in moves {
        edges.entry(m.from).or_default().push(m);
    }
    for outgoing in edges.values_mut() {
        outgoing.sort_unstable_by_key(|m| (m.group, m.to));
    }
    let mut outward: BTreeMap<_, [Move<'a>; 2]> = BTreeMap::new();
    for (&start, first) in &edges {
        let n = loads.engine[&start];
        if n <= least + 1 {
            continue;
        }
        let server = first.first()?.from_server;
        let mut via = BTreeMap::new();
        let mut queue = VecDeque::from([(start, 0)]);
        while let Some((at, depth)) = queue.pop_front() {
            let Some(next) = edges.get(&at) else { continue };
            for &m in next {
                left = left.checked_sub(1)?;
                if m.to == start {
                    continue;
                }
                let std::collections::btree_map::Entry::Vacant(slot) = via.entry(m.to) else { continue };
                slot.insert(m);
                let helps = n > loads.engine[&m.to] + 1;
                if helps && (server == m.to_server || loads.server[server] > loads.server[m.to_server]) {
                    let mut path = vec![*m];
                    let mut prev = m.from;
                    while prev != start {
                        let step = via.get(&prev)?;
                        path.push(**step);
                        prev = step.from;
                    }
                    path.reverse();
                    return Some(path);
                }
                // Two disjoint sets of voters can each have a useful path
                // between the same two servers in opposite directions. Take
                // both together to keep the server totals unchanged. Require
                // six distinct engines so the two improvements add up.
                if helps && limit == 4 && depth == 1 && loads.server[server] == loads.server[m.to_server] {
                    let head = *via[&m.from];
                    if let Some([a, b]) = outward.get(&(m.to_server, server)) {
                        let other = [a.from, a.to, b.to];
                        if [start, m.from, m.to].iter().all(|n| !other.contains(n)) {
                            return Some(vec![*a, *b, head, *m]);
                        }
                    }
                    outward.entry((server, m.to_server)).or_insert([head, *m]);
                }
                if depth + 1 < limit {
                    queue.push_back((m.to, depth + 1));
                }
            }
        }
    }
    None
}

/// Order of pairs: the lowest total, then by group and target (a round's
/// choice never depends on map order).
fn pair_key(total: i64, a: &Move<'_>, b: &Move<'_>) -> (i64, GroupId, NodeId, GroupId, NodeId) {
    (total, a.group, a.to, b.group, b.to)
}

/// Create `count` groups, evenly placed (B2), with as many voters each as the
/// engines run with, and no learners; returns their ids. Group ids continue
/// after the highest in the view, inside this DC's range (`next_group_id`), and
/// after the last one the stores have an object of (`restore::free_group_id`).
pub async fn create_groups<C: Cluster, K: Coord>(
    mover: &Mover<C, K>,
    view: &ClusterView,
    count: usize,
    deadline: Instant,
) -> Result<Vec<GroupId>, String> {
    let voters = view.voters_per_group()?.ok_or("no engine has told its helper yet how many voters a group has")?;
    if let Some(why) = one_address(view) {
        return Err(why);
    }
    if let Some((g, m)) = view.groups.iter().find(|(_, m)| voters == Voters::ONE && m.voters.len() > 1) {
        return Err(format!("group {} has {} voters, and the engines run voters = 1: set voters = 3 again on every engine", g.0, m.voters.len()));
    }
    let mut live = live_engines(view).0;
    live.retain(|n, _| !view.closed(*n));
    let servers = servers_of(view, live.into_keys());
    let mut place = placement(view, &servers);
    let statuses = statuses_of(&mover.cluster).await;
    if let Some(why) = older_etcd(&unknown_groups(mover, view, running(&statuses)).await?) {
        return Err(why);
    }
    let mut next = next_group_id(view, mover.dc)?;
    let mut made = Vec::with_capacity(count);
    for _ in 0..count {
        let n = voters.get();
        let chosen = place.place_group(n).ok_or_else(|| {
            format!("fewer than {n} servers with an engine that has a helper and room on its disk: with fewer than three servers the engines run voters = 1, and 3 from then on")
        })?;
        let mut g = next.ok_or_else(|| format!("DC {}'s group ids are exhausted", mover.dc.0))?;
        if made.is_empty() {
            let others = servers.keys().copied().filter(|n| !chosen.contains(n));
            g = free_group(mover, chosen.iter().copied().chain(others), g).await?;
        }
        next = GroupId::in_dc(mover.dc, g.number() + 1);
        let m = GroupMembers { voters: chosen, learners: vec![], restored: None };
        if !mover.map.cas(&mover.keys.group_key(g), None, &group_value(&m)).await.map_err(|e| e.to_string())? {
            return Err(format!("group {} was created meanwhile; try again", g.0));
        }
        start_group(mover, g, &m, deadline).await?;
        made.push(g);
    }
    Ok(made)
}

/// Engines asked for a free group id: one may have no way to S3 for long, and
/// it may be the one with the fewest groups, a new one that was set up wrong.
const FREE_ID_TRIES: usize = 3;

/// The first free group id from `from` on. Any helper can tell it.
async fn free_group<C: Cluster, K: Coord>(mover: &Mover<C, K>, engines: impl Iterator<Item = NodeId>, from: GroupId) -> Result<GroupId, String> {
    let mut failed = Vec::new();
    for node in engines.take(FREE_ID_TRIES) {
        match mover.cluster.free_group_on(node, FreeId { from, restored: false }).await {
            Ok(g) => return Ok(g),
            Err(e) => failed.push(format!("engine {}: {e}", node.0)),
        }
    }
    Err(format!("no free group id: {}", failed.join("; ")))
}

/// What every engine says of its groups. One that does not answer is left out.
async fn statuses_of<C: Cluster>(cluster: &C) -> Vec<(NodeId, Vec<GroupStatus>)> {
    let nodes = cluster.nodes();
    let answers = each_within(STATUS_WAIT, nodes.iter().map(|n| cluster.status_of(*n))).await;
    nodes.into_iter().zip(answers).filter_map(|(n, a)| Some((n, a?.ok()?))).collect()
}

/// Whether `group` works: one of its voters leads it, and most of them have
/// just said that they lead or follow. (A leader whose followers were switched
/// off says so for a moment longer.)
fn works(view: &ClusterView, statuses: &[(NodeId, Vec<GroupStatus>)], group: GroupId) -> bool {
    let voters = view.voters(group);
    let of = |v: &NodeId| statuses.iter().find(|(n, _)| n == v)?.1.iter().find(|s| s.group == group).map(|s| s.role);
    let roles: Vec<Role> = voters.iter().filter_map(of).filter(|r| matches!(r, Role::Leader | Role::Keeper)).collect();
    roles.contains(&Role::Leader) && roles.len() * 2 > voters.len()
}

/// The groups that run, each with an engine that has it.
fn running(statuses: &[(NodeId, Vec<GroupStatus>)]) -> BTreeMap<GroupId, NodeId> {
    statuses.iter().flat_map(|(n, groups)| groups.iter().map(|s| (s.group, *n))).collect()
}

/// Those of `running` that etcd does not know. A group of this DC is recorded
/// with its members before it starts, and the record stays: so etcd was put back
/// from an older copy. `view` may lag behind it, so etcd itself is asked.
async fn unknown_groups<C: Cluster, K: Coord>(mover: &Mover<C, K>, view: &ClusterView, mut running: BTreeMap<GroupId, NodeId>) -> Result<BTreeMap<GroupId, NodeId>, String> {
    let started = |m: &GroupMembers| !m.voters.is_empty() || m.restored.is_some();
    running.retain(|g, _| g.is_in(mover.dc) && (!view.groups.get(g).is_some_and(started) || view.unreadable.contains_key(&mover.keys.group_key(*g))));
    let mut unknown = BTreeMap::new();
    for (g, node) in running {
        let key = mover.keys.group_key(g);
        let record = mover.map.get(&key).await.map_err(|e| e.to_string())?;
        if !record.and_then(|text| mover.keys.parse_group(&key, &text)).is_some_and(|(_, m)| started(&m)) {
            unknown.insert(g, node);
        }
    }
    Ok(unknown)
}

/// The records in etcd that nobody can act on, with what is wrong: those that
/// cannot be read, those by which nobody serves a group's vshards, and
/// engines to empty that this DC never had. A person wrote them: the shell may
/// have cut a value without quotes at a `;`.
fn wrong_records(view: &ClusterView, keys: &EtcdKeys) -> Vec<String> {
    let unreadable = view.unreadable.iter().map(|(key, value)| {
        let form = keys.expected(key, value).unwrap_or_default();
        format!("{key} cannot be read, and is passed over: it is {value:?}, and should be {form}")
    });
    let owners: BTreeMap<GroupId, VShardId> = view.map.iter().rev().map(|(v, (g, _))| (*g, *v)).collect();
    let unserved = owners.into_iter().filter(|(g, _)| view.voters(*g).is_empty() && !restore_goes_on(view, *g)).map(|(g, v)| {
        let (group, restore) = (keys.group_key(g), keys.restore_key(g));
        let group = shown(view, group, view.groups.get(&g).map(group_value));
        let restore = shown(view, restore, view.restores.get(&g).map(restore_value));
        format!("nobody serves the vshards of group {} (vshard {} is one), and no restore of it goes on: {group}, {restore}", g.0, v.0)
    });
    let never_here = view.drains.keys().filter(|n| !view.peers.contains_key(n)).map(|n| {
        format!("{} is to empty an engine that this DC never had", node_key(keys.drains_prefix(), *n))
    });
    let alone = view.drains.keys().filter(|n| view.runs_with.get(n) == Some(&Voters::ONE) && view.helpers.contains_key(n)).map(|n| {
        format!("{} is to empty an engine that runs voters = 1 and is up: nothing leaves it by itself (docs/DESIGN.md, \"Copies\")", node_key(keys.drains_prefix(), *n))
    });
    unreadable.chain(unserved).chain(never_here).chain(alone).collect()
}

/// Two helpers that registered one address, for themselves or their engines, if
/// there are any: whoever calls one of them may reach the other. An address such
/// as `127.0.0.1` is one's own on every server. An engine without a helper may be
/// one that was replaced, by another at its address.
fn one_address(view: &ClusterView) -> Option<String> {
    let live = view.peers.iter().filter(|(n, _)| view.helpers.contains_key(n));
    registered_twice("admin_addr", view.helpers.iter()).or_else(|| registered_twice("engine_peer_addr", live))
}

fn registered_twice<'a>(what: &str, all: impl Iterator<Item = (&'a NodeId, &'a String)>) -> Option<String> {
    let mut of: BTreeMap<&str, NodeId> = BTreeMap::new();
    for (n, addr) in all {
        if let Some(other) = of.insert(addr, *n) {
            return Some(format!("the helpers of engines {} and {} have the same {what}, {addr:?}: give each the address where the others reach it", other.0, n.0));
        }
    }
    None
}

/// `key` with its value, as `view` has it.
fn shown(view: &ClusterView, key: String, value: Option<String>) -> String {
    match (view.unreadable.get(&key), value) {
        (Some(_), _) => format!("{key} cannot be read"),
        (None, Some(value)) => format!("{key} is {value:?}"),
        (None, None) => format!("{key} is not there"),
    }
}

/// Whether a restore that is not done gives away the vshards of `g`: that of
/// `g`, or of a group before it that was restored as `g`.
fn restore_goes_on(view: &ClusterView, g: GroupId) -> bool {
    let mut undone = view.restores.iter().filter(|(from, r)| !r.done && restore::fenced(view, **from, r));
    undone.any(|(from, _)| *from <= g && view.restored_as(*from) == view.restored_as(g))
}

/// What these `unknown` groups say, if there are any.
fn older_etcd(unknown: &BTreeMap<GroupId, NodeId>) -> Option<String> {
    let (g, node) = unknown.first_key_value()?;
    Some(format!(
        "etcd does not know {} of the groups that run (group {} on engine {} is one): it was put back from an older copy; bring its records up to date (docs/DESIGN.md, \"An older etcd\")",
        unknown.len(), g.0, node.0
    ))
}

/// The first group id of `dc`'s range after the highest in `view` (this
/// DC's etcd); `None` once the range is used up. A group outside the range
/// is refused: group ids hold their DC, so no DC gives out another's.
pub fn next_group_id(view: &ClusterView, dc: DcId) -> Result<Option<GroupId>, String> {
    if let Some(g) = view.groups.keys().find(|g| !g.is_in(dc)) {
        return Err(format!("group {} is not in DC {}'s range of group ids: remove it from this DC's etcd", g.0, dc.0));
    }
    let highest = view.groups.keys().next_back().map_or(0, |g| g.number());
    Ok(GroupId::in_dc(dc, highest + 1))
}

/// Start a recorded group on its voters (repeatable).
async fn start_group<C: Cluster, K: Coord>(mover: &Mover<C, K>, g: GroupId, m: &GroupMembers, deadline: Instant) -> Result<(), String> {
    let create = Admin::CreateGroup { group: g, voters: m.voters.clone(), learners: m.learners.clone() };
    cluster::step_each(&mover.cluster, &m.voters, &create, deadline).await
}

/// Whether group `g` can get the members `m`, as far as etcd tells: its voters
/// now, or why not. Asked before anything is started for the change.
pub async fn check_members<K: Coord>(map: &K, keys: &EtcdKeys, g: GroupId, m: &GroupMembers) -> Result<Vec<NodeId>, String> {
    let old = record_of(map, keys, g).await?.1.voters;
    if old.len() == 1 && !m.voters.contains(&old[0]) {
        return Err(format!("node {} is group {}'s one voter and has to stay: move the group's vshards to a group on another engine, or, where groups have three voters, add others first", old[0].0, g.0));
    }
    Ok(old)
}

/// Change a group's members: join the added voters, commit the change in
/// Raft, then record it in etcd. Raft decides; etcd only follows. A failure
/// between the two leaves them different (an operator case): the
/// error says so and to run the same change again, which is idempotent
/// (joins and a change already in effect answer done).
pub async fn change_members<C: Cluster, K: Coord>(mover: &Mover<C, K>, g: GroupId, m: &GroupMembers, deadline: Instant) -> Result<(), String> {
    let old = check_members(&mover.map, &mover.keys, g, m).await?;
    let added: Vec<NodeId> = m.voters.iter().copied().filter(|n| !old.contains(n)).collect();
    // A read replica starts with the new members as its configuration. As a
    // learner it never votes on it. A start of a member that has the group
    // answers done.
    let replicas: Vec<NodeId> = m.learners.iter().copied().filter(|n| n.dc() == g.dc() && !old.contains(n)).collect();
    let start = Admin::CreateGroup { group: g, voters: m.voters.clone(), learners: m.learners.clone() };
    let change = Admin::ChangeMembers { group: g, voters: m.voters.clone(), learners: m.learners.clone() };
    // Started again in each round: one removed not long ago may hear only
    // now that it was, and remove its files.
    let before = loop {
        cluster::step_each(&mover.cluster, &added, &Admin::JoinGroup { group: g }, deadline).await?;
        cluster::step_each(&mover.cluster, &replicas, &start, deadline).await?;
        let (record, _) = mover.record_of(g).await?;
        match cluster::step(&mover.cluster, g, &change, Instant::now()).await {
            Ok(()) => break record,
            Err(e) if Instant::now() + cluster::ROUND_PAUSE > deadline => return Err(e),
            Err(_) => tokio::time::sleep(cluster::ROUND_PAUSE).await,
        }
    };
    match mover.map.cas(&mover.keys.group_key(g), Some(&before), &group_value(m)).await {
        Ok(true) => Ok(()),
        // A planner may have learned of this change from the leader.
        Ok(false) if mover.record_of(g).await.is_ok_and(|(_, now)| same_members(&now, m)) => Ok(()),
        Ok(false) => Err(format!("group {}'s members changed, and were changed by somebody else at the same time: see which it has now, and run the change again if they are wrong", g.0)),
        Err(e) => Err(format!(
            "ALARM: group {}'s members changed in Raft but etcd was not updated ({e}); routing uses the old members until you run the same change again",
            g.0
        )),
    }
}

/// B5: move `v` into a group of its own. A group of the view that owns no
/// vshard (left by an earlier attempt) is started again and reused if every
/// voter's helper is registered, its engine takes new groups and the start
/// works; otherwise a new group is created on the emptiest engines. An empty
/// group that cannot start (a voter is gone) is skipped, so it never blocks
/// B5. Group ids are recorded before their start (`create_groups`) so an id is
/// never given twice: an engine answers `CreateGroup` of a group it has as done.
pub async fn dedicate<C: Cluster, K: Coord>(mover: &Mover<C, K>, view: &ClusterView, v: VShardId, deadline: Instant) -> Result<GroupId, String> {
    dedicate_tracked(mover, view, v, deadline).await.map_err(|(e, _)| e)
}

async fn dedicate_tracked<C: Cluster, K: Coord>(mover: &Mover<C, K>, view: &ClusterView, v: VShardId, deadline: Instant) -> Result<GroupId, (String, Option<OwnedMove>)> {
    let from = view.group_of(v).ok_or_else(|| (format!("vshard {} is not assigned", v.0), None))?;
    let mut owned: BTreeMap<GroupId, usize> = BTreeMap::new();
    for (g, _) in view.map.values() {
        *owned.entry(*g).or_insert(0) += 1;
    }
    if owned.get(&from).copied().unwrap_or(0) < 2 {
        return Err((format!("vshard {} is already alone in group {}", v.0, from.0), None));
    }
    // A restore under way starts its new group itself, from a snapshot, and
    // gives it vshards. If that one was lost in turn, the last one gets them.
    let restoring: BTreeSet<GroupId> = view.restores.values().filter(|r| !r.done).map(|r| view.restored_as(r.to)).collect();
    let open = |n: &NodeId| view.helpers.contains_key(n) && !view.closed(*n);
    let live = |m: &GroupMembers| !m.voters.is_empty() && m.voters.iter().all(open);
    let mut to = None;
    for (g, m) in view.groups.iter().filter(|(g, m)| !owned.contains_key(*g) && !restoring.contains(*g) && live(m)) {
        match start_group(mover, *g, m, deadline).await {
            Ok(()) => {
                to = Some(*g);
                break;
            }
            Err(e) => eprintln!("planner: empty group {} does not start ({e}); skipped", g.0),
        }
    }
    let to = match to {
        Some(g) => g,
        None => create_groups(mover, view, 1, deadline).await.map_err(|e| (e, None))?.first().copied().ok_or_else(|| ("no group created".into(), None))?,
    };
    match mover.move_vshard_tracked(v, to).await? {
        Outcome::Moved(_) => Ok(to),
        Outcome::Aborted(_) => Err((format!("move of vshard {} to group {} aborted; the empty group is reused next time", v.0, to.0), None)),
    }
}

/// What a planner found out about a key whose home left the DC
/// ([`Driver::settle_left`]).
struct Left {
    note: LeftKey,
    /// The group that let it go. A restore, or a move of its vshard, makes it
    /// another's.
    group: GroupId,
    /// A place in that group's log after that, once it is known.
    by: Option<LogIndex>,
}

/// What a planner found out about a key that arrived in this DC
/// ([`Driver::settle_arrived`]).
struct Arrived {
    epoch: DirEpoch,
    /// The group that serves it. A restore, or a move of its vshard, makes it
    /// another's.
    group: GroupId,
    /// A place in that group's log after `Activate`, once it is known.
    by: Option<LogIndex>,
}

/// A round that a step ended before its end.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoundFailed {
    /// A line per action taken before that: nobody else tells of those.
    pub lines: Vec<String>,
    /// Why it ended.
    pub why: String,
}

/// Reads the cluster, plans and acts; one per DC holds the lock.
pub struct Driver<C, K> {
    /// The DC's engines and etcd.
    pub mover: Mover<C, K>,
    /// The DC's etcd view (map, groups, addresses).
    pub view: watch::Receiver<Arc<ClusterView>>,
    /// This lock holder's id (the helper's node; the admin tool uses 0).
    pub me: NodeId,
    /// Wait out one cooldown and one transfer gap after taking the lock
    /// (the previous holder's history is unknown). `balance --once` turns
    /// it off: an operator asked for this round.
    pub wait_on_takeover: bool,
    /// The time when the lock is renewed during a round ([`steady_ms`];
    /// tests fix it).
    pub clock: fn() -> u64,
    /// 1-voter groups restored by this driver (each also leaves an etcd
    /// record and an alarm line).
    pub restored: u64,
    cfg: PlannerConfig,
    planner: Planner,
    detector: Detector,
    silent: Silent,
    behind: copies::Behind,
    leaderless: Leaderless,
    refused: Refused,
    /// The leaderships given lately, each with its engine and when.
    given: BTreeMap<GroupId, (NodeId, u64)>,
    /// Since when this planner hears too few engines (`DEAF_MS`).
    deaf_since: Option<u64>,
    /// When it let the lock go for that.
    let_go_at: Option<u64>,
    /// When a line about each thing that waits for an operator was last logged.
    alarmed_at: BTreeMap<Waits, u64>,
    held: bool,
    /// The lock as last read, and since when it is that.
    lock_seen: Option<(String, u64)>,
    /// Vshards whose move is still recorded because a step failed, with the
    /// intent `(from, to, epoch)` this planner owns: tried again every round.
    unfinished: BTreeMap<VShardId, OwnedMove>,
    /// The recorded vshard moves of others (`take_abandoned`).
    foreign: BTreeMap<VShardId, Foreign>,
    /// The keys noted as gone from this DC, as far as this driver knows.
    left: BTreeMap<Key, Left>,
    /// The keys noted as arrived in this DC, as far as this driver knows.
    arrived: BTreeMap<Key, Arrived>,
    /// The groups that run and etcd does not know, with an engine of each.
    unknown: BTreeMap<GroupId, NodeId>,
}

impl<C: Cluster, K: Coord> Driver<C, K> {
    /// A driver that has not taken the lock yet.
    pub fn new(mover: Mover<C, K>, view: watch::Receiver<Arc<ClusterView>>, me: NodeId, cfg: PlannerConfig) -> Self {
        let planner = Planner::new(cfg.clone(), 0);
        Self { mover, view, me, wait_on_takeover: true, clock: steady_ms, restored: 0, cfg, planner, detector: Detector::default(), silent: Silent::default(), leaderless: Leaderless::default(), behind: copies::Behind::default(), refused: Refused::default(), given: BTreeMap::new(), deaf_since: None, let_go_at: None, alarmed_at: BTreeMap::new(), held: false, lock_seen: None, unfinished: BTreeMap::new(), foreign: BTreeMap::new(), left: BTreeMap::new(), arrived: BTreeMap::new(), unknown: BTreeMap::new() }
    }

    /// Take or renew the planner lock. False if another planner holds it;
    /// then this one no longer does.
    async fn hold_lock(&mut self, now_ms: u64) -> Result<bool, String> {
        let current = self.mover.map.get(self.mover.keys.planner_lock()).await.map_err(|e| e.to_string())?;
        let since = self.lock_seen.take().filter(|(v, _)| Some(v) == current.as_ref()).map_or(now_ms, |(_, at)| at);
        self.lock_seen = current.clone().map(|v| (v, since));
        let idle = now_ms.saturating_sub(since) >= self.cfg.lock_ttl_ms;
        let view = self.view.borrow().clone();
        // The admin tool (node 0) has no registration that could end.
        let gone = |n: NodeId| n.0 != 0 && !view.helpers.is_empty() && !view.helpers.contains_key(&n);
        // Let go, or another's since: taken now, it is taken over.
        if !current.as_deref().is_some_and(|v| holds(v, self.me)) {
            self.held = false;
        }
        let won = match take_lock(current.as_deref(), self.me, idle, gone) {
            Some(v) => self.mover.map.cas(self.mover.keys.planner_lock(), current.as_deref(), &v).await.map_err(|e| e.to_string())?,
            None => false,
        };
        if !won {
            self.held = false;
        }
        Ok(won)
    }

    /// Let the lock go, if this planner holds it (the admin tool at its end, a
    /// helper that no longer runs one).
    pub async fn release_lock(&mut self) -> Result<(), String> {
        self.held = false;
        let key = self.mover.keys.planner_lock();
        let current = self.mover.map.get(key).await.map_err(|e| e.to_string())?;
        if let Some(v) = current.filter(|v| holds(v, self.me)) {
            self.mover.map.cas(key, Some(&v), "").await.map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    /// One round at `now_ms` ([`steady_ms`]). Returns a line per action taken;
    /// nothing when another planner holds the lock.
    pub async fn round(&mut self, now_ms: u64) -> Result<Vec<String>, RoundFailed> {
        let mut lines = Vec::new();
        match self.steps_of_round(now_ms, &mut lines).await {
            Ok(()) => Ok(lines),
            Err(why) => Err(RoundFailed { lines, why }),
        }
    }

    async fn steps_of_round(&mut self, now_ms: u64, log: &mut Vec<String>) -> Result<(), String> {
        self.detector.round_begins();
        // Etcd's view is not read yet (this node is in it once it is): nothing
        // is known of the groups, nor which were restored as others.
        let rests = self.let_go_at.is_some_and(|at| now_ms.saturating_sub(at) < DEAF_MS);
        if self.view.borrow().helpers.is_empty() || rests || !self.hold_lock(now_ms).await? {
            return Ok(());
        }
        if !self.held {
            // Taking over: finish or abort what a previous planner left
            // (safe even if it still runs: one map swap wins).
            self.unfinished = self.intents().await?.iter().filter_map(|i| vshard_of(i).map(|v| (v, intent_id(i)))).collect();
            self.held = true;
            // Nobody looked for a while: what is missing now counts anew.
            self.silent = Silent::default();
            self.behind = copies::Behind::default();
            self.leaderless = Leaderless::default();
            self.deaf_since = None;
            self.given.clear();
            self.foreign.clear();
            self.detector = Detector::default();
            self.planner = Planner::new(self.cfg.clone(), if self.wait_on_takeover { now_ms } else { 0 });
        }
        let statuses = statuses_of(&self.mover.cluster).await;
        let view = self.view.borrow().clone();
        if self.is_cut_off(statuses.len(), view.helpers.len(), now_ms) {
            log.push(format!("ALARM: engine {} reaches etcd, but only {} of the {} engines with a helper there: another helper is to plan", self.me.0, statuses.len(), view.helpers.len()));
            return self.release_lock().await;
        }
        self.name_wrong_records(&view, now_ms, log);
        if let Some(why) = one_address(&view) {
            if self.may_alarm(Waits::Addresses, now_ms) {
                log.push(format!("ALARM: {why}; the planner does nothing until then"));
            }
            return Ok(());
        }
        if !self.etcd_is_current(&view, &statuses).await? {
            let why = older_etcd(&self.unknown).filter(|_| self.may_alarm(Waits::Etcd, now_ms));
            log.extend(why.map(|w| format!("ALARM: {w}; the planner does nothing until then")));
            return Ok(());
        }
        self.name_leaderless(&view, &statuses, now_ms, log);
        self.finish_moves(log).await?;
        let view = self.view.borrow().clone();
        if self.restore_due(&view, &statuses, now_ms, log).await? {
            // The view is stale now: plan from the next one.
            return Ok(());
        }
        if let Err(e) = self.settle_left(&view, &statuses, log).await {
            log.push(format!("the keys that left this DC: {e}"));
        }
        if let Err(e) = self.settle_arrived(&view, &statuses, log).await {
            log.push(format!("the keys that arrived in this DC: {e}"));
        }
        if let Err(e) = self.settle_strays(&statuses, log).await {
            log.push(format!("the vshards that restored groups have too much: {e}"));
        }
        self.refused.next_round();
        let open = self.intents().await?;
        self.take_abandoned(&open, &view, now_ms, log);
        // The home move of a key may wait for another DC for long. Its steps go
        // to whoever leads the group, which may change meanwhile.
        let mut busy: BTreeSet<GroupId> = open.iter().filter(|i| vshard_of(i).is_some()).flat_map(|i| [i.from, i.to]).collect();
        let of_keys = open.iter().filter_map(|i| match i.unit {
            MoveUnit::Key(key) => Some(key.vshard()),
            MoveUnit::VShard(_) => None,
        });
        if let Some(why) = view.voters_per_group().err().filter(|_| self.may_alarm(Waits::Voters, now_ms)) {
            log.push(format!("ALARM: {why}; until then no group is made, and only those on engines with voters = 3 get their copies"));
        }
        let unrecorded = unrecorded(&view, &statuses);
        for (group, members) in &unrecorded {
            let r = match self.as_seen(*group, &view).await {
                Ok(old) => self.record(*group, &old, members).await,
                Err(e) => Err(e),
            };
            log.push(format!("group {} has other members than etcd recorded: {}", group.0, r.map_or_else(|e| format!("not recorded: {e}"), |()| "recorded".into())));
        }
        let (mut steps, copies) = self.copy_steps(&view, &statuses, &busy, now_ms, log);
        // What is recorded only now, the next round goes on from.
        steps.retain(|s| !unrecorded.contains_key(&s.group()));
        busy.extend(unrecorded.keys());
        // Beside a change of its members a group stays as it is.
        busy.extend(copies.groups.iter().filter(|(_, g)| !g.incoming.is_empty()).map(|(id, _)| *id).chain(steps.iter().map(CopyStep::group)));
        for step in &steps {
            if !self.renewed(log).await {
                return Ok(());
            }
            let r = self.copy_step(step, &copies, &view).await;
            if let (CopyStep::Lead { group, to }, true) = (*step, r.is_ok()) {
                self.given.insert(group, (to, now_ms));
            }
            log.push(format!("{step:?}: {}", r.map_or_else(|e| format!("not done: {e}"), |()| "done".into())));
        }
        let mut snap = snapshot(&view, &statuses, busy, of_keys.collect());
        (snap.gone, snap.stuck) = self.gone_readers(&view, now_ms, log);
        self.see_given(&snap, now_ms, log);
        snap.refused = self.refused.clone();
        let (transfers, moves): (Vec<Decision>, Vec<Decision>) =
            self.planner.round(&snap, now_ms).into_iter().partition(|d| matches!(d, Decision::Transfer { .. }));
        // Transfers first: quick, and none touches a group of the move.
        for d in transfers.into_iter().chain(moves) {
            if !self.renewed(log).await {
                break;
            }
            let r = self.carry_out(&d, &view).await;
            match &d {
                Decision::Transfer { group, to } if r.is_ok() => {
                    self.given.insert(*group, (*to, now_ms));
                }
                _ if r.is_err() => self.planner.did_not_go(&d),
                _ => {}
            }
            log.push(format!("{d:?}: {}", r.unwrap_or_else(|e| format!("failed: {e}"))));
        }
        Ok(())
    }

    /// Whether etcd knows every group that runs. If it is older than that, all
    /// else in it may be too: a group restored since would be restored again,
    /// under an id in use, from its old snapshot.
    async fn etcd_is_current(&mut self, view: &ClusterView, statuses: &[(NodeId, Vec<GroupStatus>)]) -> Result<bool, String> {
        // An engine that does not answer now still has what it had.
        let mut runs = self.unknown.clone();
        runs.retain(|_, node| !statuses.iter().any(|(n, _)| n == node));
        runs.extend(running(statuses));
        self.unknown = unknown_groups(&self.mover, view, runs).await?;
        Ok(self.unknown.is_empty())
    }

    /// A round of a helper that runs no planner, at `now_ms`: the first of the
    /// DC's helpers sees to the notes of keys that left, if no planner does.
    /// (Two that do are harmless, as two planners are.)
    async fn notes_round(&mut self, now_ms: u64) -> Result<Vec<String>, String> {
        let mut log = Vec::new();
        let view = self.view.borrow().clone();
        if view.helpers.keys().next() != Some(&self.me) {
            self.left.clear();
            self.arrived.clear();
            return Ok(log);
        }
        // A planner at work renews its lock.
        let lock = self.mover.map.get(self.mover.keys.planner_lock()).await.map_err(|e| e.to_string())?;
        let idle = self.lock_seen.as_ref().map(|(v, _)| v) == lock.as_ref();
        self.lock_seen = lock.map(|v| (v, now_ms));
        if idle {
            let has_left = !left_keys(&self.mover.map, &self.mover.keys).await.map_err(|e| e.to_string())?.is_empty();
            let has_arrived = !arrived_keys(&self.mover.map, &self.mover.keys).await.map_err(|e| e.to_string())?.is_empty();
            if has_left || has_arrived {
                let statuses = statuses_of(&self.mover.cluster).await;
                if let Err(e) = self.settle_left(&view, &statuses, &mut log).await {
                    log.push(format!("the keys that left this DC: {e}"));
                }
                if let Err(e) = self.settle_arrived(&view, &statuses, &mut log).await {
                    log.push(format!("the keys that arrived in this DC: {e}"));
                }
            }
        }
        Ok(log)
    }

    /// Renew the lock before an action: a round of long moves never outlasts
    /// it, so no second planner takes over and resolves a move while this one
    /// still runs it. If that fails the round is to stop. After an error of
    /// etcd the lock may still be this planner's (`hold_lock` tells): it
    /// then goes on with what it counted.
    async fn renewed(&mut self, log: &mut Vec<String>) -> bool {
        match self.hold_lock((self.clock)()).await {
            Ok(true) => true,
            other => {
                log.push(format!("planner lock not renewed ({other:?}); round stopped"));
                false
            }
        }
    }

    /// The steps that put copies where they belong, and what they were
    /// decided from.
    fn copy_steps(&mut self, view: &ClusterView, statuses: &[(NodeId, Vec<GroupStatus>)], moving: &BTreeSet<GroupId>, now_ms: u64, log: &mut Vec<String>) -> (Vec<CopyStep>, Copies) {
        let answered = statuses.iter().map(|(n, _)| *n).collect();
        self.silent.look(view, &answered, now_ms);
        self.behind.look_at(&copies::told(statuses), &answered, now_ms);
        let stuck = self.behind.stuck(now_ms, self.cfg.replace_after_ms);
        self.name_stuck(view, &stuck, now_ms, log);
        let gone = |n| self.silent.gone(n, now_ms, self.cfg.replace_after_ms);
        let mut copies = copies_of(view, statuses, moving, gone, &stuck, self.cfg.lag_max);
        copies.refused = self.refused.clone();
        let plan = copies::plan(&copies, self.cfg.even_copies);
        if (plan.too_many_gone.is_some() || !plan.no_place.is_empty()) && self.may_alarm(Waits::Copies, now_ms) {
            if let Some(n) = plan.too_many_gone {
                log.push(format!("ALARM: {n} servers are gone or cut off at once: their copies are not made again by themselves; drain the engines that will not come back"));
            }
            if let Some(g) = plan.no_place.first() {
                log.push(format!("ALARM: no engine on another server for a new copy of {} groups (group {} is one): add a server", plan.no_place.len(), g.0));
            }
        }
        (plan.steps, copies)
    }

    /// Say which engines have members that get no further (`stuck`), and have
    /// others asked first for new copies: only an operator can put that right.
    fn name_stuck(&mut self, view: &ClusterView, stuck: &BTreeMap<GroupId, BTreeSet<NodeId>>, now_ms: u64, log: &mut Vec<String>) {
        let mut engines: BTreeMap<NodeId, Vec<GroupId>> = BTreeMap::new();
        for (group, node) in stuck.iter().flat_map(|(group, nodes)| nodes.iter().map(|n| (*group, *n))) {
            engines.entry(node).or_default().push(group);
        }
        engines.keys().for_each(|node| self.refused.is_stuck(*node));
        if engines.is_empty() || !self.may_alarm(Waits::Stuck, now_ms) {
            return;
        }
        log.extend(engines.iter().take(WRONG_LISTED).map(|(node, groups)| {
            let addr = view.peers.get(node).map_or("?", String::as_str);
            format!("ALARM: {} groups on engine {} get nothing new (group {} is one): do the other engines reach it at {addr}, can it write to its disk, and does it run without ending?", groups.len(), node.0, groups[0].0)
        }));
        if let more @ 1.. = engines.len().saturating_sub(WRONG_LISTED) {
            log.push(format!("ALARM: so on {more} more engines"));
        }
    }

    /// Whether this planner is the one cut off, as it hears `heard` of the
    /// `helpers` engines that have a helper in etcd: the others may hear more.
    fn is_cut_off(&mut self, heard: usize, helpers: usize, now_ms: u64) -> bool {
        if heard * 2 >= helpers {
            self.deaf_since = None;
            return false;
        }
        let since = *self.deaf_since.get_or_insert(now_ms);
        let lately = self.let_go_at.is_some_and(|at| now_ms.saturating_sub(at) < DEAF_AGAIN_MS);
        let is_cut_off = !lately && now_ms.saturating_sub(since) >= DEAF_MS;
        if is_cut_off {
            self.let_go_at = Some(now_ms);
        }
        is_cut_off
    }

    /// Whether the leaderships given lately stayed. An engine that lost one is
    /// given no other for a while, longer each time, and named if that goes on.
    fn see_given(&mut self, snap: &Snapshot, now_ms: u64, log: &mut Vec<String>) {
        let mut lost: BTreeSet<NodeId> = BTreeSet::new();
        self.given.retain(|group, (to, at)| {
            let ago = now_ms.saturating_sub(*at);
            let elsewhere = snap.groups.get(group).and_then(|g| g.leader).is_some_and(|l| l != *to);
            if elsewhere && ago >= GIVEN_SEEN_MS {
                lost.insert(*to);
            }
            ago < GIVEN_SEEN_MS || (!elsewhere && ago < GIVEN_MS)
        });
        for node in lost {
            if self.refused.did_not_keep(node) && self.may_alarm(Waits::Leaderships, now_ms) {
                log.push(format!("ALARM: engine {} loses each leadership it is given: does its helper reach S3, and does the engine run without ending?", node.0));
            }
        }
    }

    /// Say how many groups serve nothing as nobody leads them, and the way out.
    fn name_leaderless(&mut self, view: &ClusterView, statuses: &[(NodeId, Vec<GroupStatus>)], now_ms: u64, log: &mut Vec<String>) {
        let without = self.leaderless.look(view, statuses, now_ms);
        let Some(first) = without.first().filter(|_| self.may_alarm(Waits::Leaders, now_ms)) else { return };
        log.push(format!(
            "ALARM: {} groups have no leader for long and serve nothing (group {} is one, with its voters on engines [{}]): get those engines to run again. \
             If they are lost for good, stop their helpers: a group of one voter is then restored by itself, and one of more has to be rescued (docs/DESIGN.md, \"Restore\")",
            without.len(),
            first.0,
            plinth_directory::keys::join_nodes(view.voters(*first))
        ));
    }

    /// Say what is wrong in etcd: only an operator can put it right.
    fn name_wrong_records(&mut self, view: &ClusterView, now_ms: u64, log: &mut Vec<String>) {
        let wrong = wrong_records(view, &self.mover.keys);
        if wrong.is_empty() || !self.may_alarm(Waits::Records, now_ms) {
            return;
        }
        let more = wrong.len().saturating_sub(WRONG_LISTED);
        log.extend(wrong.into_iter().take(WRONG_LISTED).map(|w| format!("ALARM: {w}")));
        if more > 0 {
            log.push(format!("ALARM: {more} more records in etcd are wrong"));
        }
    }

    /// Whether an alarm about `what`, which lasts, is to be logged now, and not
    /// again for a while.
    fn may_alarm(&mut self, what: Waits, now_ms: u64) -> bool {
        let last = self.alarmed_at.entry(what).or_insert(0);
        let due = now_ms.saturating_sub(*last) >= ALARM_EVERY_MS;
        if due {
            *last = now_ms;
        }
        due
    }

    /// The read-only engines whose replicas are made again on others, and the
    /// members that are because they get no further, after `copy_steps` looked
    /// who answered.
    fn gone_readers(&mut self, view: &ClusterView, now_ms: u64, log: &mut Vec<String>) -> (BTreeSet<NodeId>, BTreeMap<GroupId, BTreeSet<NodeId>>) {
        let stuck = self.behind.stuck(now_ms, self.cfg.replace_after_ms);
        let r = gone_readers(view, |n| self.silent.gone(n, now_ms, self.cfg.replace_after_ms), &stuck);
        if let Some(n) = r.too_many.filter(|_| self.may_alarm(Waits::Replicas, now_ms)) {
            log.push(format!("ALARM: {n} servers with read replicas are gone or cut off at once: their replicas are not made again by themselves; drain the engines that will not come back"));
        }
        (r.gone, if r.replace_stuck { stuck } else { BTreeMap::new() })
    }

    /// Etcd's record of `group`, if it is still the one in `view`.
    async fn as_seen(&self, group: GroupId, view: &ClusterView) -> Result<String, String> {
        let text = self.mover.map.get(&self.mover.keys.group_key(group)).await.map_err(|e| e.to_string())?;
        text.filter(|t| parse_group_value(t).as_ref() == view.groups.get(&group)).ok_or_else(|| "the group's record changed meanwhile".into())
    }

    /// Record `members` as those of `group` in place of `old`.
    async fn record(&self, group: GroupId, old: &str, members: &GroupMembers) -> Result<(), String> {
        match self.mover.map.cas(&self.mover.keys.group_key(group), Some(old), &group_value(members)).await {
            Ok(true) => Ok(()),
            Ok(false) => Err("another record of the group came first".into()),
            Err(e) => Err(e.to_string()),
        }
    }

    /// Carry one step out, once: the group's leader decides, then etcd
    /// follows. What a planner that ends in between leaves undone, the next
    /// round does ([`unrecorded`], [`copies::plan`]).
    async fn copy_step(&mut self, step: &CopyStep, copies: &Copies, view: &ClusterView) -> Result<(), String> {
        let group = step.group();
        let leader = copies.groups.get(&group).and_then(|g| g.leader).ok_or("no leader")?;
        let text = self.as_seen(group, view).await?;
        let old = view.groups.get(&group).ok_or("not recorded")?;
        let mut m = old.clone();
        match *step {
            CopyStep::Lead { to, .. } => {
                let led = self.mover.cluster.step_on(leader, Admin::TransferLeader { group, to }).await;
                return led.inspect_err(|_| self.refused.did_not_lead(to));
            }
            CopyStep::Add { node, .. } => {
                let joined = self.mover.cluster.step_on(node, Admin::JoinGroup { group }).await;
                joined.inspect_err(|_| self.refused.did_not_copy(group, node))?;
                if !m.voters.contains(&node) && !m.learners.contains(&node) {
                    m.learners.push(node);
                }
            }
            CopyStep::Swap { out, node, .. } => {
                m.learners.retain(|n| *n != node);
                m.voters.retain(|n| Some(*n) != out && *n != node);
                m.voters.push(node);
            }
            CopyStep::Cancel { node, .. } => m.learners.retain(|n| *n != node),
        }
        self.mover.cluster.step_on(leader, Admin::ChangeMembers { group, voters: m.voters.clone(), learners: m.learners.clone() }).await?;
        match m == *old {
            true => Ok(()),
            false => self.record(group, &text, &m).await,
        }
    }

    /// Finish or abort the recorded moves of `unfinished`: until then
    /// nobody serves the vshard, and its groups stay out of balancing. Each
    /// step is tried once a round, so a group without a leader holds up
    /// neither transfers nor restores. A move an operator runs is not ours
    /// and goes on, while somebody runs it (`take_abandoned`).
    async fn finish_moves(&mut self, log: &mut Vec<String>) -> Result<(), String> {
        if self.unfinished.is_empty() {
            return Ok(());
        }
        let intents = self.intents().await?;
        let ours = std::mem::take(&mut self.unfinished);
        let wait = std::mem::replace(&mut self.mover.step_timeout, Duration::ZERO);
        for i in &intents {
            let Some(v) = vshard_of(i).filter(|v| ours.get(v) == Some(&intent_id(i))) else { continue };
            let r = self.mover.resolve(i).await;
            if r.is_err() {
                self.unfinished.insert(v, intent_id(i));
            }
            log.push(format!("recovered vshard {}: {r:?}", v.0));
        }
        self.mover.step_timeout = wait;
        Ok(())
    }

    /// The mover of a vshard may be gone: an operator's tool that was stopped.
    /// Then nobody serves the vshard, or both its groups stay as they are, until
    /// somebody ends the move. This planner does, from the next round on, once
    /// the move got no further for `lock_ttl_ms`, which outlasts any that runs.
    /// (Were it alive, one map swap would win.)
    fn take_abandoned(&mut self, open: &[MoveIntent], view: &ClusterView, now_ms: u64, log: &mut Vec<String>) {
        let mut before = std::mem::take(&mut self.foreign);
        for i in open {
            let Some(v) = vshard_of(i).filter(|v| !self.unfinished.contains_key(v)) else { continue };
            let owner = view.map.get(&v).copied();
            let same = before.remove(&v).filter(|f| f.intent == *i && f.owner == owner);
            let seen = same.unwrap_or_else(|| Foreign { intent: i.clone(), owner, since: now_ms });
            if now_ms.saturating_sub(seen.since) >= self.cfg.lock_ttl_ms {
                log.push(format!("the move of vshard {} from group {} to {} was left unfinished: this planner ends it", v.0, i.from.0, i.to.0));
                self.unfinished.insert(v, intent_id(i));
            } else {
                self.foreign.insert(v, seen);
            }
        }
    }

    /// See to the keys whose home left this DC (`HomeMover::note_left`). A
    /// group restored from an older copy may have one again: it lets the key
    /// go. The note goes once no such copy can come back: a restore starts
    /// from the newest stored snapshot, and a leader's log begins after one.
    async fn settle_left(&mut self, view: &ClusterView, statuses: &[(NodeId, Vec<GroupStatus>)], log: &mut Vec<String>) -> Result<(), String> {
        let notes = left_keys(&self.mover.map, &self.mover.keys).await.map_err(|e| e.to_string())?;
        let mut known = std::mem::take(&mut self.left);
        if notes.is_empty() {
            return Ok(());
        }
        // Whoever moves one now ends that first.
        let moving: BTreeSet<MoveUnit> = self.intents().await?.iter().map(|i| i.unit).collect();
        for note in notes {
            let Some((group, _)) = view.map.get(&note.key.vshard()).copied() else { continue };
            if moving.contains(&MoveUnit::Key(note.key)) {
                continue;
            }
            let (by, over) = match known.remove(&note.key).filter(|l| (l.note, l.group) == (note, group)) {
                None => match self.let_go(&note, group, log).await {
                    Ok(gone) => (None, !gone),
                    Err(e) => {
                        log.push(format!("{} left for DC {}, and group {} did not let it go yet: {e}", unit_name(MoveUnit::Key(note.key)), note.dc.0, group.0));
                        continue;
                    }
                },
                Some(Left { by: None, .. }) => (log_end(statuses, group), false),
                Some(Left { by: Some(by), .. }) => (Some(by), log_start(statuses, group).is_some_and(|first| first > by)),
            };
            if over {
                self.mover.map.delete_if(&self.mover.keys.left_key(note.key), &left_value(&note)).await.map_err(|e| e.to_string())?;
            } else {
                self.left.insert(note.key, Left { note, group, by });
            }
        }
        Ok(())
    }

    /// See to the keys that arrived in this DC (`HomeMover::note_arrived`). A
    /// group restored from a snapshot taken between `Import` and `Activate`
    /// may still hold one as `UnitStatus::Inactive`: it activates the key.
    /// The note goes once no such copy can come back (the owning group's log
    /// begins after a snapshot covering `Activate`), or once a newer `left/<key>`
    /// note supersedes it.
    async fn settle_arrived(&mut self, view: &ClusterView, statuses: &[(NodeId, Vec<GroupStatus>)], log: &mut Vec<String>) -> Result<(), String> {
        let notes = arrived_keys(&self.mover.map, &self.mover.keys).await.map_err(|e| e.to_string())?;
        let mut known = std::mem::take(&mut self.arrived);
        if notes.is_empty() {
            return Ok(());
        }
        let moving: BTreeSet<MoveUnit> = self.intents().await?.iter().map(|i| i.unit).collect();
        for (key, epoch) in notes {
            let Some((group, _)) = view.map.get(&key.vshard()).copied() else { continue };
            let unit = MoveUnit::Key(key);
            if moving.contains(&unit) || moving.contains(&MoveUnit::VShard(key.vshard())) {
                continue;
            }
            let left_key = self.mover.keys.left_key(key);
            let left_newer = self
                .mover
                .map
                .get(&left_key)
                .await
                .map_err(|e| e.to_string())?
                .and_then(|v| self.mover.keys.parse_left(&left_key, &v))
                .is_some_and(|l| l.epoch >= epoch);
            if left_newer {
                self.mover.map.delete_if(&arrived_key(&self.mover.keys, key), &arrived_value(epoch)).await.map_err(|e| e.to_string())?;
                continue;
            }
            let (by, over) = match known.remove(&key).filter(|a| (a.epoch, a.group) == (epoch, group)) {
                None => {
                    let activate = Admin::Activate { group, unit, epoch: epoch.0 };
                    if let Err(e) = cluster::ask(&self.mover.cluster, &self.mover.cluster.voters(group), &activate, &[NOT_IMPORTED], Instant::now()).await {
                        log.push(format!("{} arrived in this DC, and group {} did not activate it yet: {e}", unit_name(unit), group.0));
                        continue;
                    }
                    (None, false)
                }
                Some(Arrived { by: None, .. }) => (log_end(statuses, group), false),
                Some(Arrived { by: Some(by), .. }) => (Some(by), log_start(statuses, group).is_some_and(|first| first > by)),
            };
            if over {
                self.mover.map.delete_if(&arrived_key(&self.mover.keys, key), &arrived_value(epoch)).await.map_err(|e| e.to_string())?;
            } else {
                self.arrived.insert(key, Arrived { epoch, group, by });
            }
        }
        Ok(())
    }

    /// Whether `group` has let the key of `note` go; it does now if it had
    /// not. False if the key is home again since.
    async fn let_go(&self, note: &LeftKey, group: GroupId, log: &mut Vec<String>) -> Result<bool, String> {
        let (c, unit, epoch) = (&self.mover.cluster, MoveUnit::Key(note.key), note.epoch.0);
        if self.mover.map.get(&self.mover.keys.move_key(unit)).await.map_err(|e| e.to_string())?.is_some() {
            return Err("a move of the key is recorded now".into());
        }
        let freeze = Admin::Freeze { group, unit, epoch };
        match cluster::ask(c, &c.voters(group), &freeze, &[LET_GO, SERVED_AGAIN, "cannot be frozen"], Instant::now()).await? {
            Some(0) => Ok(true),
            Some(1) => {
                // Re-check before letting `settle_left` delete `left/<key>`: a
                // concurrent home move back to this DC may have started while
                // `Freeze` was in flight and not yet finished committing.
                if self.mover.map.get(&self.mover.keys.move_key(unit)).await.map_err(|e| e.to_string())?.is_some() {
                    return Err("a move of the key is recorded now".into());
                }
                Ok(false)
            }
            Some(_) => {
                // Re-check before dropping an `Inactive` import: a concurrent
                // home move may have started and imported the key after
                // `settle_left` read `intents()` or while `Freeze` was in
                // flight, with a unit epoch still below `note.epoch`.
                if self.mover.map.get(&self.mover.keys.move_key(unit)).await.map_err(|e| e.to_string())?.is_some()
                    || self.mover.map.get(&self.mover.keys.left_key(note.key)).await.map_err(|e| e.to_string())?.as_deref() != Some(left_value(note).as_str())
                {
                    return Err("a move of the key is recorded or its left note changed".into());
                }
                cluster::step(c, group, &Admin::DropImport { group, unit, epoch }, Instant::now()).await?;
                log.push(format!("{} left for DC {}, and group {} dropped its unused import", unit_name(unit), note.dc.0, group.0));
                Ok(true)
            }
            None => {
                cluster::step(c, group, &Admin::Release { group, unit, home: note.dc, epoch }, Instant::now()).await?;
                log.push(format!("{} left for DC {}, but group {} had it from before that: let go again", unit_name(unit), note.dc.0, group.0));
                Ok(true)
            }
        }
    }

    /// See to the vshards that restored groups still have from before the old
    /// ones gave them away (`GroupStatus::strays`). Such a copy goes once the
    /// group the map names cannot lose the vshard with one engine.
    async fn settle_strays(&self, statuses: &[(NodeId, Vec<GroupStatus>)], log: &mut Vec<String>) -> Result<(), String> {
        let strays: BTreeSet<(GroupId, VShardId)> = statuses.iter().flat_map(|(_, s)| s).flat_map(|s| s.strays.iter().map(|v| (s.group, *v))).collect();
        if strays.is_empty() {
            return Ok(());
        }
        // Whoever moves one now ends that first.
        let moving: BTreeSet<MoveUnit> = self.intents().await?.iter().map(|i| i.unit).collect();
        for (group, v) in strays {
            let unit = MoveUnit::VShard(v);
            // The map as it is now: a move may be over since.
            let Some((owner, epoch)) = self.mover.read_map(v).await?.filter(|(g, _)| *g != group && !moving.contains(&unit)) else { continue };
            let (c, now) = (&self.mover.cluster, Instant::now());
            let gone = match cluster::kept(c, owner, unit, epoch.0, now).await {
                Ok(()) => cluster::let_go(c, group, unit, self.mover.dc, epoch.0, now).await,
                Err(e) => Err(e),
            };
            log.push(match gone {
                Ok(()) => format!("group {} let {} go, which it had from before that went to group {}", group.0, unit_name(unit), owner.0),
                Err(e) => format!("group {} keeps {} for now, which went to group {}: {e}", group.0, unit_name(unit), owner.0),
            });
        }
        Ok(())
    }

    /// Start the groups again whose voters are gone (`restore`): 1-voter
    /// groups the detector finds due (none with `restore_after_ms` = 0), those
    /// an operator asked to rescue, and those a restore record claims but does
    /// not mark done (a planner stopped in the middle). True if any finished.
    /// A request for the rescue of a group that works is taken back: it would
    /// else be carried out at the next power cut, when nobody thinks of it.
    async fn restore_due(&mut self, view: &ClusterView, statuses: &[(NodeId, Vec<GroupStatus>)], now_ms: u64, log: &mut Vec<String>) -> Result<bool, String> {
        let by_itself = self.cfg.restore_after_ms > 0;
        if !by_itself && view.rescues.is_empty() && view.restores.is_empty() {
            return Ok(false);
        }
        let began = Instant::now();
        let mut due: BTreeMap<GroupId, Lost> = BTreeMap::new();
        let mut found: BTreeSet<GroupId> = BTreeSet::new();
        if by_itself {
            for (g, v) in self.detector.due(view, now_ms, self.cfg.restore_after_ms) {
                due.insert(g, Lost { gone: vec![v], on: None });
                found.insert(g);
            }
            let alarms = self.detector.alarms();
            if !alarms.is_empty() && self.may_alarm(Waits::Restores, now_ms) {
                log.extend(alarms);
            }
        }
        let (map, keys) = (&self.mover.map, &self.mover.keys);
        let mut asked: BTreeMap<GroupId, String> = BTreeMap::new();
        for (key, value) in map.get_prefix(keys.rescues_prefix()).await.map_err(|e| e.to_string())? {
            if let Some((g, r)) = keys.parse_rescue(&key, &value) {
                if works(view, statuses, g) {
                    let taken_back = map.delete_if(&key, &value).await;
                    if taken_back.map_err(|e| format!("group {} works, and the request for its rescue may be taken back or not: {e}", g.0))? {
                        log.push(format!("ALARM: group {} works, so the request for its rescue is taken back: ask again if it is lost", g.0));
                    }
                    continue;
                }
                asked.insert(g, value);
                // The operator's word counts, also for a group that is due.
                due.insert(g, Lost::asked(view, g, r.node));
                found.remove(&g);
            }
        }
        for (key, value) in map.get_prefix(keys.restores_prefix()).await.map_err(|e| e.to_string())? {
            // A stopped restore past its fence is finished; one before it
            // waits until its group is due again.
            if let Some((g, rec)) = keys.parse_restore(&key, &value) {
                if !rec.done && restore::fenced(view, g, &rec) {
                    let takes_logs = view.runs_with.get(&rec.node) != Some(&Voters::ONE);
                    due.insert(g, Lost { on: takes_logs.then_some(rec.node), gone: rec.gone });
                    found.remove(&g);
                }
            }
        }
        // Each claim's new group goes into the view the next one places by,
        // so the restores of one round spread over the engines.
        let mut claimed: BTreeMap<GroupId, GroupMembers> = BTreeMap::new();
        let mut any = false;
        for (&g, lost) in &due {
            if !self.renewed(log).await {
                break;
            }
            // The restores before this one took their time: a server may be back
            // since, or many be gone.
            let view = self.view.borrow().clone();
            let now_ms = now_ms + began.elapsed().as_millis() as u64;
            if found.contains(&g) && !self.detector.due(&view, now_ms, self.cfg.restore_after_ms).iter().any(|(d, _)| *d == g) {
                continue;
            }
            let mut placing = ClusterView::clone(&view);
            placing.groups.extend(claimed.clone());
            let done = restore::restore(&self.mover, &placing, g, lost, &mut self.refused, wall_ms()).await;
            // What came of it is told before another step can fail.
            match &done {
                Ok(line) => {
                    self.restored += 1;
                    any = true;
                    log.push(line.clone());
                    self.take_moves_of(g).await?;
                }
                Err(e) => {
                    let stored_nothing = lost.on.is_none() && e.contains(restore::NO_SNAPSHOT);
                    if stored_nothing {
                        self.detector.nothing_stored(g);
                    }
                    if stored_nothing && !restore::owns_any(&view, g) {
                        log.push(format!("group {} is not restored: it owns no vshard and stored nothing", g.0));
                        restore::unclaim(&self.mover, g).await?;
                    } else {
                        log.push(format!("restore of group {} failed (retried next round): {e}", g.0));
                    }
                }
            }
            if let Some(text) = asked.get(&g) {
                self.answer_rescue(g, text, done.as_ref().err()).await?;
            }
            let key = self.mover.keys.restore_key(g);
            let rec = self.mover.map.get(&key).await.map_err(|e| e.to_string())?.and_then(|t| self.mover.keys.parse_restore(&key, &t));
            // One that was lost in turn holds no engine's place any more.
            if let Some((_, rec)) = rec.filter(|(_, r)| view.restored_as(r.to) == r.to) {
                claimed.insert(rec.to, GroupMembers { voters: vec![rec.node], learners: vec![], restored: None });
            }
        }
        // A restore that fails (no snapshot yet, say) does not hold up the
        // rest of the round; one that succeeded made the view stale.
        Ok(any)
    }

    /// `group` was restored, and left its recorded moves to their movers, who
    /// may be gone, or know nothing of that: this planner ends them next round.
    async fn take_moves_of(&mut self, group: GroupId) -> Result<(), String> {
        let c = &self.mover.cluster;
        let its = |i: &&MoveIntent| restore::one_now(c, i.from, group) || restore::one_now(c, i.to, group);
        let found: Vec<(VShardId, OwnedMove)> = self.intents().await?.iter().filter(its).filter_map(|i| vshard_of(i).map(|v| (v, intent_id(i)))).collect();
        self.unfinished.extend(found);
        Ok(())
    }

    /// Tell the operator who asked for the rescue of `group` (`text`, as
    /// read) why it waits; done, the request goes.
    async fn answer_rescue(&self, group: GroupId, text: &str, waits: Option<&String>) -> Result<(), String> {
        let (map, key) = (&self.mover.map, self.mover.keys.rescue_key(group));
        let told = match (parse_rescue_value(text), waits) {
            (Some(r), Some(why)) if r.waits.as_ref() != Some(why) => map.cas(&key, Some(text), &rescue_value(&Rescue { waits: Some(why.clone()), ..r })).await,
            (_, Some(_)) => return Ok(()),
            (_, None) => map.delete_if(&key, text).await,
        };
        told.map(|_| ()).map_err(|e| e.to_string())
    }

    /// Carry `d` out. A move of a vshard that fails half way is this planner's
    /// to finish; one that somebody else made since the round began is not.
    async fn carry_out(&mut self, d: &Decision, view: &ClusterView) -> Result<String, String> {
        let (Decision::Move { vshard, from, .. } | Decision::Dedicate { vshard, from } | Decision::Split { vshard, from }) = d else {
            return self.execute(d, view).await;
        };
        if self.mover.read_map(*vshard).await?.map(|(g, _)| g) != Some(*from) {
            return Err(format!("vshard {} changed groups meanwhile", vshard.0));
        }
        let record = self.mover.keys.move_key(MoveUnit::VShard(*vshard));
        if self.mover.map.get(&record).await.map_err(|e| e.to_string())?.is_some() {
            return Err(format!("somebody moves vshard {} already", vshard.0));
        }
        match self.execute_tracked(d, view).await {
            Ok(done) => Ok(done),
            Err((e, owned)) => {
                if let Some(intent) = owned {
                    self.unfinished.insert(*vshard, intent);
                }
                Err(e)
            }
        }
    }

    async fn execute(&mut self, d: &Decision, view: &ClusterView) -> Result<String, String> {
        self.execute_tracked(d, view).await.map_err(|(e, _)| e)
    }

    async fn execute_tracked(&mut self, d: &Decision, view: &ClusterView) -> Result<String, (String, Option<OwnedMove>)> {
        let deadline = Instant::now() + self.mover.step_timeout;
        match d {
            // Once: a leader refuses for as long as the other disk is slow,
            // and the next round decides anew.
            Decision::Transfer { group, to } => {
                let led = cluster::step(&self.mover.cluster, *group, &Admin::TransferLeader { group: *group, to: *to }, Instant::now()).await;
                led.inspect_err(|_| self.refused.did_not_lead(*to)).map(|()| "done".into()).map_err(|e| (e, None))
            }
            Decision::Move { vshard, to, .. } => {
                let end = self.mover.move_vshard_tracked(*vshard, *to).await?;
                if matches!(end, Outcome::Aborted(_)) {
                    self.planner.did_not_go(d);
                }
                Ok(format!("{end:?}"))
            }
            Decision::Dedicate { vshard, .. } => dedicate_tracked(&self.mover, view, *vshard, deadline).await.map(|g| format!("now alone in group {}", g.0)),
            // An empty group, or a new one, as for B5; it then has room.
            Decision::Split { vshard, .. } => dedicate_tracked(&self.mover, view, *vshard, deadline).await.map(|g| format!("moved to group {}", g.0)),
            Decision::Replica { group, node, add } => self.replica_step(*group, *node, *add, view).await.map(|()| "done".into()).map_err(|e| (e, None)),
        }
    }

    /// Add the read replica of `group` on `node`, or remove it: once, as
    /// `copy_step` does its steps. What fails is decided anew next round.
    async fn replica_step(&mut self, group: GroupId, node: NodeId, add: bool, view: &ClusterView) -> Result<(), String> {
        let old = view.groups.get(&group).ok_or("not recorded")?;
        let mut m = old.clone();
        if add {
            if !m.learners.contains(&node) {
                m.learners.push(node);
            }
            // It starts with the new members as its configuration
            // (`change_members`).
            let made = self.mover.cluster.step_on(node, Admin::CreateGroup { group, voters: m.voters.clone(), learners: m.learners.clone() }).await;
            made.inspect_err(|_| self.refused.did_not_copy(group, node))?;
        } else {
            m.learners.retain(|n| *n != node);
        }
        // Read last: the start may take long, and so may what the round did
        // before it.
        let text = self.as_seen(group, view).await?;
        let change = Admin::ChangeMembers { group, voters: m.voters.clone(), learners: m.learners.clone() };
        cluster::step(&self.mover.cluster, group, &change, Instant::now()).await?;
        match same_members(&m, old) {
            true => Ok(()),
            false => self.record(group, &text, &m).await,
        }
    }

    /// Every recorded move, of vshards and of key homes.
    async fn intents(&self) -> Result<Vec<MoveIntent>, String> {
        let entries = self.mover.map.get_prefix(self.mover.keys.moves_prefix()).await.map_err(|e| e.to_string())?;
        Ok(entries.iter().filter_map(|(k, v)| self.mover.keys.parse_intent(k, v)).collect())
    }
}

/// A vshard move that somebody else runs, or ran.
struct Foreign {
    /// Its record, and the vshard's owner in the map.
    intent: MoveIntent,
    owner: Option<(GroupId, MapEpoch)>,
    /// Since when both are the same.
    since: u64,
}

/// The end of `group`'s log, as far as any copy that answered knows; `None`
/// if no leader did.
fn log_end(statuses: &[(NodeId, Vec<GroupStatus>)], group: GroupId) -> Option<LogIndex> {
    log_start(statuses, group)?;
    copies_in(statuses, group).map(|s| s.commit).max()
}

/// Where the log of `group`'s leader begins: a stored snapshot has all before.
fn log_start(statuses: &[(NodeId, Vec<GroupStatus>)], group: GroupId) -> Option<LogIndex> {
    copies_in(statuses, group).filter(|s| s.role == Role::Leader && !s.loading).max_by_key(|s| s.term).map(|s| s.first_index)
}

fn copies_in(statuses: &[(NodeId, Vec<GroupStatus>)], group: GroupId) -> impl Iterator<Item = &GroupStatus> {
    statuses.iter().flat_map(|(_, copies)| copies).filter(move |s| s.group == group)
}

/// The vshard of a vshard move (`homemove` resolves the moves of homes).
fn vshard_of(i: &MoveIntent) -> Option<VShardId> {
    match i.unit {
        MoveUnit::VShard(v) if i.dcs.is_none() => Some(v),
        _ => None,
    }
}

/// Identifies a recorded vshard move intent across `prepare`'s `object` update.
fn intent_id(i: &MoveIntent) -> OwnedMove {
    (i.from, i.to, i.epoch)
}

/// An error if no planner of this DC is at work: nobody has its lock, or the
/// helper that has it is gone. For all that only a planner carries out, so that
/// an operator does not wait for nothing.
pub async fn at_work<K: Coord>(map: &K, keys: &EtcdKeys) -> Result<(), String> {
    let get = async |key: &str| map.get(key).await.map_err(|e| e.to_string());
    let there = match get(keys.planner_lock()).await?.as_deref().and_then(parse_lock) {
        // The admin tool (node 0) has no registration.
        Some((node, _)) => node.0 == 0 || get(&node_key(keys.helpers_prefix(), node)).await?.is_some(),
        None => false,
    };
    there.then_some(()).ok_or_else(|| {
        "no planner is at work in this DC, and nobody else does this: take `enabled = false` out of [planner] in the helpers' configs and restart them; \
         if the server of the last one was just lost, another takes over within a minute: try again then"
            .into()
    })
}

/// Empty engine `node`, or no longer: the planner gives its copies to others,
/// and nothing new goes there. It may be switched off once it holds none.
/// Refused where nobody would do that: without a planner at work, for an engine
/// this DC never had, and for one that runs with one voter per group. Of one
/// that is gone the mark says that it will not come back: its groups of one
/// voter are restored, however many servers are gone (`Detector::due`).
pub async fn set_drained<K: Coord>(map: &K, keys: &EtcdKeys, node: NodeId, drained: bool) -> Result<(), String> {
    let key = node_key(keys.drains_prefix(), node);
    if !drained {
        return map.delete(&key).await.map_err(|e| e.to_string());
    }
    let record = async |prefix: &str| map.get(&node_key(prefix, node)).await.map_err(|e| e.to_string());
    if record(keys.voters_prefix()).await?.as_deref() == Some("1") && record(keys.helpers_prefix()).await?.is_some() {
        return Err(format!("engine {} runs voters = 1, so nothing leaves it by itself: move the vshards of its groups to groups on other engines by hand, or set voters = 3 on every engine once there are three servers", node.0));
    }
    if record(keys.peers_prefix()).await?.is_none() {
        return Err(format!("no engine {} ever registered in this DC", node.0));
    }
    at_work(map, keys).await?;
    map.put(&key, "").await.map_err(|e| e.to_string())
}

/// Ask for the rescue of `group` on engine `node`, which has its last copy
/// (any other engine if none is left), or take the request back. The planner
/// says in it why it waits, and deletes it once the restore record is done.
/// Refused without a planner at work.
pub async fn set_rescue<K: Coord>(map: &K, keys: &EtcdKeys, group: GroupId, node: Option<NodeId>) -> Result<(), String> {
    let key = keys.rescue_key(group);
    match node {
        Some(node) => {
            at_work(map, keys).await?;
            map.put(&key, &rescue_value(&Rescue { node, waits: None })).await
        }
        None => map.delete(&key).await,
    }
    .map_err(|e| e.to_string())
}

/// Unix time in ms, for people to read.
fn wall_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// The planner's time in ms: it never jumps, as a server's clock may, and
/// starts far enough from 0 for that to be long ago.
pub fn steady_ms() -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    (1 << 40) + u64::try_from(START.get_or_init(Instant::now).elapsed().as_millis()).unwrap_or(0)
}

/// Run rounds forever, every `interval_ms`, logging what was done.
pub async fn run<C: Cluster, K: Coord>(mut driver: Driver<C, K>) {
    let every = Duration::from_millis(driver.cfg.interval_ms.max(1_000));
    loop {
        report(driver.round(steady_ms()).await);
        tokio::time::sleep(every).await;
    }
}

/// How often a helper without a planner looks after the notes of keys that
/// left: a planner renews its lock more often.
const NOTES_EVERY: Duration = Duration::from_secs(60);

/// In a helper that runs no planner: see to the notes of keys whose home left
/// the DC, which would stay for ever if no helper of the DC runs one. The lock
/// it had before it was started again goes, or it looks like a planner at work.
pub async fn settle_notes<C: Cluster, K: Coord>(mut driver: Driver<C, K>) {
    eprintln!("planner: this helper runs none ([planner] enabled = false); if no other of this DC does, no lost server is replaced and no group restored");
    loop {
        let nothing_done = |why| RoundFailed { lines: vec![], why };
        report(driver.release_lock().await.map(|()| vec![]).map_err(nothing_done));
        tokio::time::sleep(NOTES_EVERY).await;
        report(driver.notes_round(steady_ms()).await.map_err(nothing_done));
    }
}

fn report(round: Result<Vec<String>, RoundFailed>) {
    for l in told(round) {
        eprintln!("planner: {l}");
    }
}

/// What a round has to tell, in order, however it ended.
pub(crate) fn told(round: Result<Vec<String>, RoundFailed>) -> Vec<String> {
    round.unwrap_or_else(|failed| failed.lines.into_iter().chain([format!("round failed: {}", failed.why)]).collect())
}

#[cfg(test)]
pub(crate) mod tests {
    /// [`Placement::place_group`] from counts.
    fn place_voters(servers: &BTreeMap<NodeId, String>, slots: &BTreeMap<NodeId, usize>, pairs: &BTreeMap<(NodeId, NodeId), usize>, n: usize) -> Option<Vec<NodeId>> {
        Placement::new(servers.iter().map(|(n, s)| (*n, s.as_str())).collect(), slots.clone(), pairs.clone()).place_group(n)
    }

    /// Group `n` of DC 1 (what `GroupId(n)` meant while group ids were u32).
    const fn dc1(n: u64) -> GroupId {
        GroupId((1 << GroupId::DC_SHIFT) | n)
    }

    use super::*;
    use plinth_core::copies::PARTNERS_MAX;

    fn deadline_in(secs: u64) -> Instant {
        Instant::now() + Duration::from_secs(secs)
    }
    use crate::cluster::fake::FakeCluster;
    use crate::coord::MemCoord;
    use crate::store::lock;
    use plinth_directory::keys::{intent_value, map_value, parse_group_value, EtcdKeys, RestoreRecord};
    use plinth_core::{DcId, MapEpoch};

    fn cfg() -> PlannerConfig {
        PlannerConfig { hot_rounds: 2, cooldown_ms: 1_000, transfer_gap_ms: 100, dedicate_load: 0, ..PlannerConfig::default() }
    }

    /// Engines 1..=n on `hosts` hosts (engine e on host (e-1) % hosts).
    fn servers(n: u64, hosts: u64) -> BTreeMap<NodeId, String> {
        let peers = (1..=n).map(|e| (NodeId(e), format!("127.0.0.{}:{}", (e - 1) % hosts, 8000 + e))).collect();
        servers_of(&ClusterView { peers, ..ClusterView::default() }, (1..=n).map(NodeId))
    }

    pub(crate) fn status(g: u64, role: Role, term: u64, commit: u64) -> GroupStatus {
        GroupStatus {
            group: dc1(g),
            role,
            term,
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
            tail_guard: false,
            tail_unguarded: 0,
            applies: false,
            replicas: 0,
            members: None,
            frozen: vec![],
            strays: vec![],
            state_bytes: 0,
        }
    }

    /// A group led by `leader`, all voters caught up at commit 5000.
    fn group(voters: &[u64], leader: u64, load: u32, hot: &[(u16, u32)], vshards: usize) -> GroupView {
        GroupView {
            voters: voters.iter().map(|v| NodeId(*v)).collect(),
            leader: Some(NodeId(leader)),
            members: voters.iter().map(|v| (NodeId(*v), (LogIndex(5_000), false))).collect(),
            load,
            hot: hot.iter().map(|(v, l)| (VShardId(*v), *l)).collect(),
            vshards,
            state_bytes: 0,
            owned: (0..vshards as u16).map(VShardId).collect(),
            replicas: Vec::new(),
            want_replicas: 0,
        }
    }

    /// `group` holding `mib` MiB of state.
    fn sized(voters: &[u64], leader: u64, hot: &[(u16, u32)], vshards: usize, mib: u64) -> GroupView {
        GroupView { state_bytes: mib << 20, ..group(voters, leader, 10, hot, vshards) }
    }

    fn snap(groups: Vec<GroupView>, hosts: u64) -> Snapshot {
        let n = groups.iter().flat_map(|g| g.voters.iter()).map(|v| v.0).max().unwrap_or(0);
        Snapshot { servers: servers(n, hosts), readers: BTreeMap::new(), groups: groups.into_iter().enumerate().map(|(i, g)| (dc1(i as u64 + 1), g)).collect(), moving: BTreeSet::new(), closed: BTreeSet::new(), drained: BTreeSet::new(), answered: BTreeSet::new(), gone: BTreeSet::new(), stuck: BTreeMap::new(), staying: BTreeSet::new(), refused: Refused::default(), voters: Some(Voters::THREE) }
    }

    fn transfers(d: &[Decision]) -> Vec<(u64, u64)> {
        d.iter().filter_map(|d| if let Decision::Transfer { group, to } = d { Some((group.number(), to.0)) } else { None }).collect()
    }

    /// `snap` with read-only engines 11..=10+n, engine e on host e % hosts.
    fn with_readers(mut s: Snapshot, n: u64, hosts: u64) -> Snapshot {
        s.readers = (11..=10 + n).map(|e| (NodeId(e), format!("r{}", e % hosts))).collect();
        s
    }

    fn replica_decisions(d: &[Decision]) -> Vec<(u64, u64, bool)> {
        d.iter().filter_map(|d| if let Decision::Replica { group, node, add } = d { Some((group.number(), node.0, *add)) } else { None }).collect()
    }

    #[test]
    fn replicas_are_added_on_distinct_servers_and_spread_over_readers() {
        let want = |n: u8| GroupView { want_replicas: n, ..group(&[1, 2, 3], 1, 0, &[], 4) };
        let s = with_readers(snap(vec![want(1), want(1), want(1), want(0)], 3), 4, 2);
        // One replica each, on the readers with fewest replicas.
        assert_eq!(replica_decisions(&replica_changes(&s, &BTreeSet::new(), 1_000)), vec![(1, 11, true), (2, 12, true), (3, 13, true)]);
        // A group with one replica on server r1 gets its second on r0.
        let s = with_readers(snap(vec![GroupView { replicas: vec![NodeId(11)], ..want(2) }], 3), 4, 2);
        assert_eq!(replica_decisions(&replica_changes(&s, &BTreeSet::new(), 1_000)), vec![(1, 12, true)]);
        // No reader left that the group does not use: nothing to add.
        let s = with_readers(snap(vec![GroupView { replicas: vec![NodeId(11)], ..want(2) }], 3), 1, 1);
        assert!(replica_changes(&s, &BTreeSet::new(), 1_000).is_empty());
    }

    /// Groups with the same leader get their replicas on the same reader,
    /// up to its even share: the leader sends to one reader, not many.
    #[test]
    fn replicas_of_one_leaders_groups_share_a_reader_up_to_its_share() {
        let led = |leader: u64| GroupView { want_replicas: 1, ..group(&[1, 2, 3], leader, 0, &[], 4) };
        let s = with_readers(snap(vec![led(1), led(1), led(2), led(2)], 3), 2, 1);
        assert_eq!(replica_decisions(&replica_changes(&s, &BTreeSet::new(), 1_000)), vec![(1, 11, true), (2, 11, true), (3, 12, true), (4, 12, true)]);
        // Of two readers as full, the one already holding a replica of a
        // group with the same leader.
        let s = with_readers(snap(vec![GroupView { replicas: vec![NodeId(12)], ..led(2) }, led(1), led(2)], 3), 2, 1);
        assert_eq!(replica_decisions(&replica_changes(&s, &BTreeSet::new(), 1_000)), vec![(2, 11, true), (3, 12, true)]);
    }

    #[test]
    fn replicas_over_the_setting_are_removed_from_the_busiest_reader() {
        let has = |r: &[u64], want: u8| GroupView { replicas: r.iter().map(|n| NodeId(*n)).collect(), want_replicas: want, ..group(&[1, 2, 3], 1, 0, &[], 4) };
        let s = with_readers(snap(vec![has(&[11, 12], 1), has(&[12], 1)], 3), 2, 2);
        assert_eq!(replica_decisions(&replica_changes(&s, &BTreeSet::new(), 1_000)), vec![(1, 12, false)]);
        // A busy group or one with no leader is left alone.
        assert!(replica_changes(&s, &BTreeSet::from([dc1(1)]), 1_000).is_empty());
        let leaderless = with_readers(snap(vec![GroupView { leader: None, ..has(&[11, 12], 0) }], 3), 2, 2);
        assert!(replica_changes(&leaderless, &BTreeSet::new(), 1_000).is_empty());
    }

    /// The replica on engine 11 is to go: a new one takes its place first, and
    /// has the log before 11 loses its own.
    #[test]
    fn a_replica_leaves_an_emptied_or_gone_engine_once_another_took_its_place() {
        let ids = |r: &[u64]| r.iter().map(|n| NodeId(*n)).collect::<Vec<_>>();
        let has = |r: &[u64], want: u8| GroupView { replicas: ids(r), want_replicas: want, ..group(&[1, 2, 3], 1, 0, &[], 4) };
        let next = |g: &GroupView, drained: &[u64], gone: &[u64], readers: u64| {
            let mut s = with_readers(snap(vec![g.clone()], 3), readers, 2);
            (s.drained, s.gone) = (ids(drained).into_iter().collect(), ids(gone).into_iter().collect());
            s.closed = s.drained.clone();
            replica_decisions(&replica_changes(&s, &BTreeSet::new(), 1_000))
        };
        for (drained, gone) in [(&[11][..], &[][..]), (&[], &[11])] {
            assert_eq!(next(&has(&[11], 1), drained, gone, 2), vec![(1, 12, true)]);
            let mut both = has(&[11, 12], 1);
            assert_eq!(next(&both, drained, gone, 2), vec![], "12 does not answer yet");
            both.members.insert(NodeId(12), (LogIndex(3_999), false));
            assert_eq!(next(&both, drained, gone, 2), vec![], "12 is behind");
            both.members.insert(NodeId(12), (LogIndex(4_000), false));
            assert_eq!(next(&both, drained, gone, 2), vec![(1, 11, false)]);
            assert_eq!(next(&has(&[11], 0), drained, gone, 2), vec![(1, 11, false)], "none is wanted");
        }
        // With no engine to take its place, one that is emptied goes all the
        // same; one that is silent may come back.
        assert_eq!(next(&has(&[11], 1), &[11], &[], 1), vec![(1, 11, false)]);
        assert_eq!(next(&has(&[11], 1), &[], &[11], 1), vec![]);
        assert_eq!(next(&has(&[11], 1), &[], &[11, 12], 2), vec![], "nor is a silent one given any");
        assert_eq!(next(&has(&[11, 12], 2), &[11], &[], 2), vec![], "12 does not have the log yet");
    }

    /// A replica that gets nothing new, though its engine answers, is made on
    /// another engine as if its engine were gone. That engine's other replicas
    /// stay, and an emptied engine does not wait for it.
    #[test]
    fn a_replica_that_gets_no_further_is_made_elsewhere() {
        let ids = |r: &[u64]| r.iter().map(|n| NodeId(*n)).collect::<Vec<_>>();
        let has = |r: &[u64], want: u8| GroupView { replicas: ids(r), want_replicas: want, ..group(&[1, 2, 3], 1, 0, &[], 4) };
        let mut s = with_readers(snap(vec![has(&[11], 1), has(&[11], 1)], 3), 2, 2);
        for g in s.groups.values_mut() {
            g.members.insert(NodeId(11), (LogIndex(4_000), false));
        }
        assert_eq!(replica_decisions(&replica_changes(&s, &BTreeSet::new(), 1_000)), vec![]);
        s.stuck.insert(dc1(1), ids(&[11]).into_iter().collect());
        assert_eq!(replica_decisions(&replica_changes(&s, &BTreeSet::new(), 1_000)), vec![(1, 12, true)], "group 2's is all right");
        // 12 is stuck, and 11 is emptied: 13 takes over, then 11 goes.
        let mut s = with_readers(snap(vec![has(&[11, 12], 2)], 3), 4, 4);
        s.stuck.insert(dc1(1), ids(&[12]).into_iter().collect());
        s.drained = ids(&[11]).into_iter().collect();
        s.closed = s.drained.clone();
        for new in [13, 14] {
            assert_eq!(replica_decisions(&replica_changes(&s, &BTreeSet::new(), 1_000)), vec![(1, new, true)]);
            let g = s.groups.get_mut(&dc1(1)).unwrap();
            g.replicas.push(NodeId(new));
            g.members.insert(NodeId(new), (LogIndex(4_000), false));
        }
        let gone = replica_decisions(&replica_changes(&s, &BTreeSet::new(), 1_000));
        assert!(matches!(gone[..], [(1, 11 | 12, false)]), "{gone:?}");
    }

    #[test]
    fn a_replica_every_engine_refused_does_not_hold_up_the_others() {
        let wanting = (0..REPLICA_CHANGES_PER_ROUND + 1).map(|_| GroupView { want_replicas: 1, ..group(&[1, 2, 3], 1, 0, &[], 4) }).collect();
        let mut s = with_readers(snap(wanting, 3), 2, 2);
        for g in 1..=REPLICA_CHANGES_PER_ROUND as u64 {
            for n in [11, 12] {
                s.refused.did_not_copy(dc1(g), NodeId(n));
            }
        }
        let first = replica_decisions(&replica_changes(&s, &BTreeSet::new(), 1_000));
        assert_eq!((first.len(), first[0].0), (REPLICA_CHANGES_PER_ROUND, REPLICA_CHANGES_PER_ROUND as u64 + 1));
    }

    #[test]
    fn replica_changes_stop_at_the_round_limit() {
        let groups = (0..REPLICA_CHANGES_PER_ROUND + 3).map(|_| GroupView { want_replicas: 1, ..group(&[1, 2, 3], 1, 0, &[], 4) }).collect();
        let s = with_readers(snap(groups, 3), 2, 2);
        assert_eq!(replica_changes(&s, &BTreeSet::new(), 1_000).len(), REPLICA_CHANGES_PER_ROUND);
    }

    #[test]
    fn read_only_engines_are_never_voting_engines() {
        let mut view = ClusterView::default();
        for n in 1..=4 {
            view.peers.insert(NodeId(n), format!("h{n}:1"));
            view.helpers.insert(NodeId(n), format!("h{n}:2"));
        }
        view.peers.insert(NodeId(5), "h5:1".into());
        view.readers.insert(NodeId(4), String::new());
        let (voting, reading) = live_engines(&view);
        assert_eq!(voting.keys().map(|n| n.0).collect::<Vec<_>>(), vec![1, 2, 3], "no helper: not live");
        assert_eq!(reading.keys().map(|n| n.0).collect::<Vec<_>>(), vec![4]);
    }

    #[test]
    fn servers_are_hosts_unless_there_is_one() {
        let s = servers(6, 3);
        assert_eq!(s[&NodeId(1)], "127.0.0.0");
        assert_eq!(s[&NodeId(4)], "127.0.0.0");
        assert_eq!(s[&NodeId(6)], "127.0.0.2");
        let one_key = servers(4, 1);
        assert_eq!(one_key[&NodeId(2)], "node2", "every engine its own server");
        assert_eq!(servers(4, 2)[&NodeId(3)], "127.0.0.0", "two are too few for three copies, but two they are");
        let peers = BTreeMap::from([(NodeId(1), "[::1]:1".to_string()), (NodeId(2), "[::1]:2".into()), (NodeId(3), "h3".into())]);
        let view = ClusterView { peers, ..ClusterView::default() };
        let v6 = servers_of(&view, [1, 3, 4].map(NodeId));
        assert_eq!(v6.into_values().collect::<Vec<_>>(), ["[::1]", "h3", "node4"]);
        assert_eq!(servers_of(&view, [1, 2].map(NodeId)).into_values().collect::<Vec<_>>(), ["[::1]", "[::1]"], "the third is only down");
    }

    /// Two engines on each of three servers, and nothing may go to the third
    /// server for now: no group gets two of its voters on one server. The vshard
    /// waits.
    #[tokio::test]
    async fn no_group_is_made_with_two_voters_on_a_server() {
        let mut view = ClusterView::default();
        for n in 1..=6 {
            view.peers.insert(NodeId(n), format!("h{}:{n}", n.div_ceil(2)));
            view.helpers.insert(NodeId(n), format!("h{}:{}", n.div_ceil(2), 100 + n));
        }
        for (g, voters) in [(1, [1, 3, 5]), (2, [2, 4, 6])] {
            view.groups.insert(dc1(g), GroupMembers { voters: voters.map(NodeId).to_vec(), learners: vec![], restored: None });
        }
        runs(&mut view, Voters::THREE);
        let open = view.clone();
        view.drains = [5, 6].map(|n| (NodeId(n), String::new())).into();
        let m = Mover { cluster: FakeCluster::default(), map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
        let e = create_groups(&m, &view, 1, deadline_in(1)).await.unwrap_err();
        assert!(e.contains("fewer than 3 servers"), "{e}");
        view.helpers.retain(|n, _| n.0 <= 4);
        assert!(create_groups(&m, &view, 1, deadline_in(1)).await.is_err(), "the third server is down");
        assert!(m.map.get_prefix("").await.unwrap().is_empty());
        for (view, fits) in [(&open, true), (&view, false)] {
            assert_eq!(snapshot(view, &[], BTreeSet::new(), BTreeSet::new()).fits_a_group(), fits);
        }
        let made = create_groups(&m, &open, 1, deadline_in(1)).await.unwrap();
        let voters = parse_group_value(&m.map.get(&m.keys.group_key(made[0])).await.unwrap().unwrap()).unwrap().voters;
        assert_eq!(voters.iter().map(|n| n.0.div_ceil(2)).collect::<BTreeSet<_>>().len(), 3, "{voters:?}");
    }

    /// A DC that had one server gets a second one: a group gets two voters, on
    /// both, and waits for a third server with the next.
    #[test]
    fn a_group_gets_no_two_copies_on_a_server_while_there_are_two() {
        let mut view = ClusterView::default();
        for n in 1..=4 {
            view.peers.insert(NodeId(n), format!("h{}:{n}", n.div_ceil(2)));
            view.helpers.insert(NodeId(n), format!("h{}:{}", n.div_ceil(2), 100 + n));
        }
        view.groups.insert(dc1(1), GroupMembers { voters: vec![NodeId(1), NodeId(3)], learners: vec![], restored: None });
        runs(&mut view, Voters::THREE);
        let members = Members { voters: vec![NodeId(1), NodeId(3)], learners: vec![] };
        let of = |role| vec![GroupStatus { members: Some(members.clone()), ..status(1, role, 1, 50) }];
        let statuses = [(NodeId(1), of(Role::Leader)), (NodeId(2), vec![]), (NodeId(3), of(Role::Keeper)), (NodeId(4), vec![])];
        let plan = copies::plan(&copies_of(&view, &statuses, &BTreeSet::new(), |_| false, &BTreeMap::new(), 100), true);
        assert_eq!((plan.steps, plan.no_place), (vec![], vec![dc1(1)]));
    }

    #[test]
    fn voters_are_even_per_engine_and_on_distinct_servers() {
        // B2: 4 groups per engine on 3 servers x 8 engines.
        let s = servers(24, 3);
        let mut slots = BTreeMap::new();
        let mut pairs = BTreeMap::new();
        for _ in 0..96 {
            let v = place_voters(&s, &slots, &pairs, 3).unwrap();
            add_pairs(&mut pairs, &v);
            let hosts: BTreeSet<&String> = v.iter().map(|e| &s[e]).collect();
            assert_eq!(hosts.len(), 3, "{v:?}");
            for e in v {
                *slots.entry(e).or_insert(0) += 1;
            }
        }
        assert!(s.keys().all(|e| slots.get(e) == Some(&12)), "{slots:?}");
        // Each engine shares its groups with at most PARTNERS_MAX others.
        for e in s.keys() {
            let partners = pairs.keys().filter(|(a, b)| a == e || b == e).count();
            assert!((2..=PARTNERS_MAX).contains(&partners), "engine {e:?} shares groups with {partners} others: {pairs:?}");
        }
        // One key: distinct engines; too few engines: none.
        let one = servers(4, 1);
        let v = place_voters(&one, &BTreeMap::from([(NodeId(1), 5)]), &BTreeMap::new(), 3).unwrap();
        assert_eq!(v, vec![NodeId(2), NodeId(3), NodeId(4)]);
        assert_eq!(place_voters(&servers(2, 1), &BTreeMap::new(), &BTreeMap::new(), 3), None);
        assert_eq!(place_voters(&servers(4, 2), &BTreeMap::new(), &BTreeMap::new(), 3), None, "fewer servers than voters");
    }

    /// Make `count` groups by the rule.
    fn fill(s: &BTreeMap<NodeId, String>, slots: &mut BTreeMap<NodeId, usize>, pairs: &mut BTreeMap<(NodeId, NodeId), usize>, count: usize) {
        for _ in 0..count {
            let v = place_voters(s, slots, pairs, 3).unwrap();
            assert_eq!(v.iter().map(|e| &s[e]).collect::<BTreeSet<_>>().len(), 3, "3 voters on 3 servers: {v:?}");
            add_pairs(pairs, &v);
            for e in v {
                *slots.entry(e).or_insert(0) += 1;
            }
        }
    }

    /// Fewest and most slots of engines `of`.
    fn slot_range(slots: &BTreeMap<NodeId, usize>, of: std::ops::RangeInclusive<u64>) -> (usize, usize) {
        let held: Vec<usize> = of.map(|e| slots.get(&NodeId(e)).copied().unwrap_or(0)).collect();
        (held.iter().copied().min().unwrap(), held.iter().copied().max().unwrap())
    }

    /// Voters never move by themselves, so the partner bound must not cost
    /// slot balance: with it always first, 5 servers x 4 engines ended at 11
    /// to 16 slots and 10 x 8 at 11 to 17, in new DCs whose groups were all
    /// made at once.
    #[test]
    fn voters_are_even_in_a_dc_of_any_shape() {
        for (hosts, per, each) in [(5, 4, 12), (10, 8, 3), (10, 8, 12), (100, 1, 12)] {
            let n = hosts * per;
            let s = servers(n, hosts);
            let (mut slots, mut pairs) = (BTreeMap::new(), BTreeMap::new());
            fill(&s, &mut slots, &mut pairs, n as usize * each / 3);
            let (least, most) = slot_range(&slots, 1..=n);
            assert!(most - least <= 2, "{hosts} servers x {per}: {least} to {most} slots");
            let partners = |e: &NodeId| pairs.keys().filter(|(a, b)| a == e || b == e).count();
            let (max, sum) = s.keys().map(partners).fold((0, 0), |(m, t), p| (m.max(p), t + p));
            assert!(max <= 2 * PARTNERS_MAX && sum <= s.len() * (PARTNERS_MAX + 1), "{hosts} servers x {per}: up to {max} partners, {sum} in all");
        }
    }

    /// A server joins a full DC and new groups are made for it (how a DC
    /// grows). Each takes two voters from the old engines, spread evenly:
    /// with the bound always first they all went to the same two old engines
    /// per new one, which ended with twice the slots of the others.
    #[test]
    fn the_groups_of_an_added_server_load_the_old_engines_evenly() {
        let mut s = servers(80, 10);
        let (mut slots, mut pairs) = (BTreeMap::new(), BTreeMap::new());
        fill(&s, &mut slots, &mut pairs, 320);
        s.extend((81..=88).map(|e| (NodeId(e), "127.0.0.99".to_string())));
        fill(&s, &mut slots, &mut pairs, 96);
        assert_eq!(slot_range(&slots, 81..=88), (12, 12), "the new engines are filled first");
        let (least, most) = slot_range(&slots, 1..=80);
        assert!(most - least <= 2, "old engines hold {least} to {most} slots");
    }

    /// The bound counts partners on both sides, the group's own pairs
    /// included, and never puts two voters of a group on one server.
    #[test]
    fn the_partner_bound_counts_both_sides_and_yields_to_distinct_servers() {
        let own = servers(7, 7);
        let slots: BTreeMap<NodeId, usize> = (1..=7).map(|e| (NodeId(e), 4)).collect();
        let pairs = |of: &[(u64, u64)]| of.iter().map(|(a, b)| ((NodeId(*a), NodeId(*b)), 1)).collect::<BTreeMap<_, _>>();
        let place = |slots: &BTreeMap<NodeId, usize>, p: &[(u64, u64)]| place_voters(&own, slots, &pairs(p), 3).unwrap().iter().map(|e| e.0).collect::<Vec<_>>();
        // Engine 1 has 4 partners: 6 and 7 have room, 1 has not.
        assert_eq!(place(&slots, &[(1, 2), (1, 3), (1, 4), (1, 5)]), vec![1, 2, 3]);
        // Engine 2 has 4 partners: 1 has room, 2 has not.
        assert_eq!(place(&slots, &[(2, 3), (2, 4), (2, 5), (2, 6)]), vec![1, 3, 4]);
        // Engine 1 has room for one partner more, and the second voter is it.
        assert_eq!(place(&slots, &[(1, 2), (1, 3), (1, 4)]), vec![1, 5, 2]);
        // 1 and 2 share a server; every engine elsewhere has 4 partners.
        let shared: BTreeMap<NodeId, String> = (1..=7).map(|e| (NodeId(e), format!("h{}", e.max(2)))).collect();
        let mut fresh = slots.clone();
        fresh.extend([(NodeId(1), 0), (NodeId(2), 0)]);
        let full = pairs(&[(3, 4), (3, 5), (3, 6), (3, 7), (4, 5), (4, 6), (4, 7), (5, 6), (5, 7), (6, 7)]);
        assert_eq!(place_voters(&shared, &fresh, &full, 3), Some(vec![NodeId(1), NodeId(3), NodeId(4)]), "past the bound, not onto server h2 twice");
    }

    /// New groups keep each engine within `PARTNERS_MAX` partners and
    /// spread over those pairs: a dead engine's groups fail over to several
    /// survivors (which load them in parallel), never one. Slot order alone
    /// gave 9 engines the groups {1,2,3}, {4,5,6}, {7,8,9} over and over:
    /// two survivors each; spreading without a bound gave every engine 6+
    /// partners (one send per partner and loop turn).
    #[test]
    fn voters_spread_over_a_bounded_set_of_engine_pairs() {
        let s = servers(9, 9);
        let (mut slots, mut pairs) = (BTreeMap::new(), BTreeMap::new());
        for _ in 0..12 {
            let v = place_voters(&s, &slots, &pairs, 3).unwrap();
            add_pairs(&mut pairs, &v);
            for e in v {
                *slots.entry(e).or_insert(0) += 1;
            }
        }
        assert!(s.keys().all(|e| slots.get(e) == Some(&4)), "still even: {slots:?}");
        for e in s.keys() {
            let partners = pairs.keys().filter(|(a, b)| a == e || b == e).count();
            assert!((3..=PARTNERS_MAX).contains(&partners), "engine {e:?} shares groups with {partners} others: {pairs:?}");
        }
        // A new engine joins a full set: its groups may give partners past
        // the bound only when nothing else fits; it starts with none.
        let mut s10 = s.clone();
        s10.insert(NodeId(10), "127.0.0.9".into());
        let v = place_voters(&s10, &slots, &pairs, 3).unwrap();
        assert!(v.contains(&NodeId(10)), "the empty engine is used: {v:?}");
        // `pairs_of` counts the view's groups the same way.
        let mut view = ClusterView::default();
        view.groups.insert(dc1(1), GroupMembers { voters: vec![NodeId(3), NodeId(1), NodeId(2)], learners: vec![], restored: None });
        view.groups.insert(dc1(2), GroupMembers { voters: vec![NodeId(1), NodeId(2), NodeId(4)], learners: vec![], restored: None });
        let p = pairs_of(&view);
        assert_eq!(p.get(&(NodeId(1), NodeId(2))), Some(&2));
        assert_eq!(p.get(&(NodeId(1), NodeId(3))), Some(&1));
        assert_eq!(p.len(), 5);
    }

    #[test]
    fn snapshot_reads_leaders_members_and_vshards() {
        let mut view = ClusterView::default();
        view.groups.insert(dc1(1), GroupMembers { voters: vec![NodeId(1), NodeId(2), NodeId(3)], learners: vec![], restored: None });
        for v in 0..3u16 {
            view.map.insert(VShardId(v), (dc1(1), MapEpoch(1)));
        }
        for n in 1..=3 {
            view.peers.insert(NodeId(n), format!("h{n}:1"));
            view.helpers.insert(NodeId(n), format!("h{n}:2"));
        }
        view.peers.insert(NodeId(9), "h9:1".into()); // no helper: not an engine we can use
        let mut stale = status(1, Role::Leader, 3, 50);
        stale.load = 1;
        let mut fresh = status(1, Role::Leader, 4, 90);
        fresh.load = 7;
        fresh.hot = vec![(VShardId(2), 5)];
        fresh.state_bytes = 99;
        let statuses = vec![
            (NodeId(1), vec![stale, status(8, Role::Learner, 1, 1)]),
            (NodeId(2), vec![fresh]),
            (NodeId(3), vec![GroupStatus { loading: true, ..status(1, Role::Keeper, 4, 80) }]),
        ];
        let s = snapshot(&view, &statuses, BTreeSet::from([dc1(5)]), BTreeSet::new());
        let g = &s.groups[&dc1(1)];
        assert_eq!(g.leader, Some(NodeId(2)), "highest term wins");
        assert_eq!((g.load, g.vshards), (7, 3));
        assert_eq!(g.hot, vec![(VShardId(2), 5)]);
        assert_eq!((g.state_bytes, g.owned.clone()), (99, vec![VShardId(0), VShardId(1), VShardId(2)]));
        assert_eq!(g.members[&NodeId(3)], (LogIndex(80), true));
        assert_eq!(s.groups.len(), 1, "other DCs' groups are ignored");
        assert_eq!(s.servers.len(), 3);
        assert!(s.moving.contains(&dc1(5)));
        // A key of vshard 2 moves to another DC: that one stays, others may go.
        let s = snapshot(&view, &statuses, BTreeSet::new(), [VShardId(2)].into());
        let g = &s.groups[&dc1(1)];
        assert_eq!((g.owned.clone(), s.hottest(g)), (vec![VShardId(0), VShardId(1)], None));
    }

    #[test]
    fn lock_is_taken_when_free_ours_or_let_go() {
        let take = |v, idle, gone| take_lock(v, NodeId(2), idle, |n| gone && n == NodeId(3));
        assert_eq!(take(None, false, false), Some("2 1".into()));
        assert_eq!(take(Some("3 20"), false, false), None, "held by another");
        assert_eq!(take(Some("3 20"), true, false), Some("2 21".into()), "not renewed for long");
        assert_eq!(take(Some("3 20"), false, true), Some("2 21".into()), "its helper is gone");
        assert_eq!(take(Some("4 20"), false, true), None);
        assert_eq!(take(Some("2 20"), false, false), Some("2 21".into()), "renewal");
        assert_eq!(take(Some("junk"), false, false), Some("2 1".into()));
        assert_eq!(take(Some(""), false, false), Some("2 1".into()), "let go");
    }

    #[test]
    fn leaders_spread_over_engines_and_servers() {
        // Three groups, all led by engine 1; voters 1,2,3 on 3 hosts.
        let g = |l| group(&[1, 2, 3], l, 0, &[], 2);
        let s = snap(vec![g(1), g(1), g(1)], 3);
        let mut p = Planner::new(cfg(), 0);
        assert!(p.round(&s, 50).is_empty(), "a new planner waits one transfer gap");
        let d = p.round(&s, 100);
        assert_eq!(transfers(&d), vec![(1, 2), (2, 3)]);
        // Balanced: nothing more, and no swinging back.
        let s = snap(vec![g(2), g(3), g(1)], 3);
        assert!(p.round(&s, 1_000).is_empty());
        // Spread of 1 (two leaders on 1 engine, one empty voter engine): no move.
        let s = snap(vec![g(1), g(1), g(2), g(2), g(3)], 3);
        assert!(p.round(&s, 2_000).is_empty());
    }

    #[test]
    fn transfers_respect_rate_moves_lag_and_round_limit() {
        let g = |l| group(&[1, 2, 3], l, 0, &[], 2);
        let mut p = Planner::new(PlannerConfig { transfers_per_round: 1, ..cfg() }, 0);
        let mut s = snap(vec![g(1), g(1), g(1)], 3);
        assert_eq!(transfers(&p.round(&s, 100)), vec![(1, 2)], "one per round");
        // Group 1 again within the gap: no; group 2 is free.
        s.groups.get_mut(&dc1(1)).unwrap().leader = Some(NodeId(1));
        assert_eq!(transfers(&p.round(&s, 150)), vec![(2, 2)]);
        // A group in a move is never touched; lagging or loading voters never lead.
        let mut p = Planner::new(cfg(), 0);
        let mut s = snap(vec![g(1), g(1), g(1)], 3);
        s.moving.insert(dc1(1));
        for gr in [dc1(2), dc1(3)] {
            let gv = s.groups.get_mut(&gr).unwrap();
            gv.members.insert(NodeId(2), (LogIndex(5_000 - 1_001), false));
            gv.members.insert(NodeId(3), (LogIndex(5_000), true));
        }
        assert!(transfers(&p.round(&s, 100)).is_empty(), "{:?}", s);
        // Exactly lag_max behind is still caught up.
        s.groups.get_mut(&dc1(2)).unwrap().members.insert(NodeId(2), (LogIndex(5_000 - 1_000), false));
        assert_eq!(transfers(&p.round(&s, 200)), vec![(2, 2)]);
    }

    /// Leaders per engine after `d`'s transfers are applied to `s`.
    fn leaders_after(s: &Snapshot, d: &[Decision]) -> BTreeMap<NodeId, usize> {
        let mut leader: BTreeMap<GroupId, NodeId> = s.groups.iter().filter_map(|(id, g)| g.leader.map(|l| (*id, l))).collect();
        for (g, to) in transfers(d) {
            leader.insert(dc1(g), NodeId(to));
        }
        let mut per: BTreeMap<NodeId, usize> = s.servers.keys().map(|n| (*n, 0)).collect();
        for l in leader.values() {
            *per.entry(*l).or_insert(0) += 1;
        }
        per
    }

    /// Example 1: every single transfer raises the spread; engine 1
    /// leads two groups and engine 4 none.
    fn engine_plateau() -> Snapshot {
        let g = |voters: &[u64], l| group(voters, l, 0, &[], 2);
        snap(vec![g(&[1, 2, 3], 1), g(&[1, 2, 3], 1), g(&[2, 4, 6], 2), g(&[3, 5, 4], 3), g(&[6, 4, 2], 6), g(&[5, 1, 3], 5)], 3)
    }

    #[test]
    fn two_chained_transfers_leave_an_engine_plateau() {
        let s = engine_plateau();
        let mut p = Planner::new(cfg(), 0);
        let d = p.round(&s, 100);
        assert_eq!(transfers(&d), vec![(1, 2), (3, 4)], "1->2, then 2's other leadership to the idle 4");
        assert!(leaders_after(&s, &d).values().all(|n| *n == 1), "{:?}", leaders_after(&s, &d));
        // No room for both steps in the round: no half of a pair.
        let mut one = Planner::new(PlannerConfig { transfers_per_round: 1, ..cfg() }, 0);
        assert!(one.round(&s, 100).is_empty());
    }

    #[test]
    fn a_pair_whose_second_step_did_not_happen_is_finished_not_undone() {
        let s = engine_plateau();
        let mut p = Planner::new(cfg(), 0);
        assert_eq!(transfers(&p.round(&s, 100)), vec![(1, 2), (3, 4)]);
        // Only the first transfer took effect.
        let mut half = s.clone();
        half.groups.get_mut(&dc1(1)).unwrap().leader = Some(NodeId(2));
        // After the gap the second step is the best single transfer; handing
        // group 1 back (also lower than now) is not chosen.
        assert_eq!(transfers(&p.round(&half, 200)), vec![(3, 4)]);
    }

    #[test]
    fn two_chained_transfers_leave_a_server_plateau() {
        // Example 2: server 0 (engines 1, 4, 7, 10) leads 4 of 9 groups,
        // server 2 (3, 6, 9) only 2; every single transfer keeps the spread.
        let g = |voters: &[u64], l| group(voters, l, 0, &[], 2);
        let s = snap(
            vec![
                g(&[1, 2, 3], 1),
                g(&[4, 8, 6], 4),
                g(&[7, 11, 3], 7),
                g(&[10, 5, 3], 10),
                g(&[2, 1, 6], 2),
                g(&[8, 4, 9], 8),
                g(&[11, 1, 6], 11),
                g(&[3, 1, 2], 3),
                g(&[6, 4, 11], 6),
            ],
            3,
        );
        let mut p = Planner::new(cfg(), 0);
        let d = p.round(&s, 100);
        assert_eq!(d.len(), 2, "{d:?}");
        let per_engine = leaders_after(&s, &d);
        assert!(per_engine.values().all(|n| *n <= 1), "{per_engine:?}");
        let mut per_server: BTreeMap<&String, usize> = BTreeMap::new();
        for (e, n) in &per_engine {
            *per_server.entry(&s.servers[e]).or_insert(0) += n;
        }
        assert!(per_server.values().all(|n| *n == 3), "{per_server:?}");
    }

    // Each server leads the same number of groups. Engine 1 leads two
    // and engine 4, on the same server, none. All other engines lead one.
    // No voter on 4 is within two transfers of 1.
    fn longer_plateau(four: bool) -> Snapshot {
        let g = |voters: &[u64], l| group(voters, l, 0, &[], 2);
        let mut groups = vec![g(&[1, 2, 3], 1), g(&[1, 2, 3], 1), g(&[2, 1, 6], 2), g(&[3, 1, 5], 3)];
        if four {
            groups.extend([g(&[5, 1, 9], 5), g(&[6, 1, 8], 6), g(&[7, 8, 9], 7), g(&[8, 4, 9], 8), g(&[9, 4, 8], 9)]);
        } else {
            groups.extend([g(&[5, 4, 6], 5), g(&[6, 4, 5], 6)]);
        }
        snap(groups, 3)
    }

    fn settle_longer_plateau(steps: usize) {
        let mut s = longer_plateau(steps == 4);
        let mut p = Planner::new(PlannerConfig { transfers_per_round: steps, ..cfg() }, 0);
        let d = p.round(&s, 100);
        let path = transfers(&d);
        assert_eq!(path.len(), steps, "left an avoidable leadership gap");
        assert_eq!(path, transfers(&Planner::new(cfg(), 0).round(&s, 100)));
        assert_eq!(path.iter().map(|(g, _)| g).collect::<BTreeSet<_>>().len(), steps);
        assert!(leaders_after(&s, &d).values().all(|n| *n == 1));
        for (g, to) in path {
            let group = s.groups.get_mut(&dc1(g)).unwrap();
            assert!(group.voters.contains(&NodeId(to)));
            group.leader = Some(NodeId(to));
        }
        assert!(transfers(&p.round(&s, 10_000)).is_empty());
    }

    #[test]
    fn three_transfers_balance_a_server_without_an_extra_copy() {
        settle_longer_plateau(3);
    }

    #[test]
    fn four_transfers_balance_a_server_without_an_extra_copy() {
        settle_longer_plateau(4);
    }

    #[test]
    fn a_longer_chain_needs_room_and_eligible_voters_for_every_step() {
        let s = longer_plateau(false);
        let moves = Planner::new(cfg(), 0).candidates(&s, 100, &BTreeSet::new(), &BTreeSet::new());
        let loads = Loads::of(&s);
        assert!(leader_chain(&moves, &loads, 4, moves.len()).is_none());
        assert_eq!(leader_chain(&moves, &loads, 4, PAIR_TRIES_MAX).unwrap().len(), 3);
        for steps in 0..=2 {
            let mut p = Planner::new(PlannerConfig { transfers_per_round: steps, ..cfg() }, 0);
            assert!(transfers(&p.round(&s, 100)).is_empty());
        }
        for reason in 0..5 {
            let mut blocked = s.clone();
            let mut p = Planner::new(cfg(), 0);
            for g in [dc1(5), dc1(6)] {
                match reason {
                    0 => { blocked.closed.insert(NodeId(4)); }
                    1 => { blocked.moving.insert(g); }
                    2 => { p.last_transfer.insert(g, 50); }
                    3 => { blocked.groups.get_mut(&g).unwrap().members.insert(NodeId(4), (LogIndex(5_000), true)); }
                    _ => { blocked.groups.get_mut(&g).unwrap().members.insert(NodeId(4), (LogIndex(1), false)); }
                }
            }
            assert!(transfers(&p.round(&blocked, 100)).is_empty(), "reason {reason}");
        }
    }

    // Two disjoint sets of voters, engines 1..=6 and 7..=12. Every
    // server leads four groups. Moving a leadership from 1 to 2 via 3
    // helps the engines but hurts the servers by just as much. A second
    // path from 8 to 7 via 9 cancels the change in server counts.
    fn disjoint_plateaus() -> Snapshot {
        let g = |voters: &[u64], l| group(voters, l, 0, &[], 2);
        snap(vec![
            g(&[1, 5, 3], 1), g(&[1, 5, 3], 1), g(&[3, 1, 2], 3),
            g(&[4, 2, 6], 4), g(&[5, 4, 6], 5), g(&[6, 2, 4], 6),
            g(&[8, 10, 9], 8), g(&[8, 10, 9], 8), g(&[9, 7, 8], 9),
            g(&[10, 11, 12], 10), g(&[11, 7, 12], 11), g(&[12, 7, 11], 12),
        ], 3)
    }

    #[test]
    fn opposite_paths_balance_disjoint_sets_of_voters() {
        let mut s = disjoint_plateaus();
        let before = Loads::of(&s).server.into_values().collect::<Vec<_>>();
        let mut p = Planner::new(cfg(), 0);
        let d = p.round(&s, 100);
        let path = transfers(&d);
        assert_eq!(path.len(), 4, "left two complementary paths unused");
        let mut reversed = s.clone();
        for group in reversed.groups.values_mut() {
            group.voters.reverse();
        }
        assert_eq!(path, transfers(&Planner::new(cfg(), 0).round(&reversed, 100)));
        assert!(leaders_after(&s, &d).values().all(|n| *n == 1));
        assert_eq!(path.iter().map(|(g, _)| g).collect::<BTreeSet<_>>().len(), 4);
        for (g, to) in path {
            let group = s.groups.get_mut(&dc1(g)).unwrap();
            assert!(group.voters.contains(&NodeId(to)));
            group.leader = Some(NodeId(to));
        }
        assert_eq!(Loads::of(&s).server.into_values().collect::<Vec<_>>(), before);
        assert!(transfers(&p.round(&s, 1_000)).is_empty());
    }

    #[test]
    fn opposite_paths_require_both_halves_to_fit_and_be_ready() {
        let mut s = disjoint_plateaus();
        let mut p = Planner::new(PlannerConfig { transfers_per_round: 3, ..cfg() }, 0);
        assert!(transfers(&p.round(&s, 100)).is_empty());
        s.moving.insert(dc1(9));
        let mut p = Planner::new(cfg(), 0);
        assert!(transfers(&p.round(&s, 100)).is_empty());
        s.moving.clear();
        s.closed.insert(NodeId(7));
        assert!(transfers(&p.round(&s, 200)).is_empty());
        s.closed.clear();
        assert_eq!(transfers(&p.round(&s, 300)).len(), 4, "still stuck after the voter returned");
    }

    #[test]
    fn the_pair_search_is_bounded() {
        let s = engine_plateau();
        let p = Planner::new(cfg(), 0);
        let moves = p.candidates(&s, 100, &BTreeSet::new(), &BTreeSet::new());
        let mut loads = Loads::of(&s);
        let before = (loads.engine.clone(), loads.server.clone());
        assert!(best_pair(&moves, &mut loads, PAIR_TRIES_MAX).is_some());
        assert_eq!((loads.engine.clone(), loads.server.clone()), before, "loads left as they were");
        assert_eq!(best_pair(&moves, &mut loads, 0), None, "no tries left: no pair");
        assert_eq!((loads.engine, loads.server), before);
    }

    #[test]
    fn hot_group_moves_its_hottest_vshard_after_n_rounds_once() {
        // Group 1 at 900, groups 2 and 3 at 100 and 50: average 350, hot at 700.
        let s = snap(
            vec![group(&[1, 2, 3], 1, 900, &[(7, 300), (8, 200)], 4), group(&[1, 2, 3], 2, 100, &[], 4), group(&[1, 2, 3], 3, 50, &[], 4)],
            3,
        );
        let mut p = Planner::new(PlannerConfig { transfer_gap_ms: u64::MAX, ..cfg() }, 0);
        assert!(p.round(&s, 500).is_empty(), "takeover cooldown (hot round 1)");
        assert_eq!(p.round(&s, 1_000), vec![Decision::Move { vshard: VShardId(7), from: dc1(1), to: dc1(3) }]);
        // The streak starts again after a move.
        assert!(p.round(&s, 2_000).is_empty(), "hot round 1 again");
        assert_eq!(p.round(&s, 2_100).len(), 1);
        // Hot in every round: the cooldown alone holds the next move back.
        let mut p = Planner::new(PlannerConfig { transfer_gap_ms: u64::MAX, hot_rounds: 1, ..cfg() }, 0);
        assert_eq!(p.round(&s, 1_000).len(), 1);
        assert!(p.round(&s, 1_500).is_empty(), "cooldown");
        assert_eq!(p.round(&s, 2_000).len(), 1);
        // A recorded move blocks the source.
        let mut p = Planner::new(PlannerConfig { transfer_gap_ms: u64::MAX, ..cfg() }, 0);
        let mut busy = s.clone();
        busy.moving.insert(dc1(1));
        for t in [1_000, 1_100, 1_200] {
            assert!(p.round(&busy, t).is_empty());
        }
    }

    /// `s` with the disks of `engines` filling up.
    fn with_closed(mut s: Snapshot, engines: &[u64]) -> Snapshot {
        s.closed = engines.iter().map(|n| NodeId(*n)).collect();
        s
    }

    #[test]
    fn nothing_new_goes_to_an_engine_whose_disk_fills_up() {
        // A leadership: engine 2 would take one, then engine 3 does.
        let crowded = snap(vec![group(&[1, 2, 3], 1, 0, &[], 4), group(&[1, 2, 3], 1, 0, &[], 4), group(&[1, 2, 3], 3, 0, &[], 4)], 3);
        let round = |s: &Snapshot| Planner::new(cfg(), 0).round(s, 10_000);
        assert_eq!(transfers(&round(&crowded)), vec![(1, 2)]);
        assert!(transfers(&round(&with_closed(crowded, &[2]))).is_empty());
        // A hot group's vshard: the emptiest group has a voter there.
        let hot = snap(
            vec![group(&[1, 2, 3], 1, 900, &[(7, 300), (8, 200)], 4), group(&[1, 2, 3], 2, 100, &[], 4), group(&[1, 2, 4], 1, 50, &[], 4)],
            3,
        );
        let moved = |s: &Snapshot| {
            let mut p = Planner::new(PlannerConfig { transfer_gap_ms: u64::MAX, hot_rounds: 1, ..cfg() }, 0);
            p.round(s, 1_000)
        };
        assert_eq!(moved(&hot), vec![Decision::Move { vshard: VShardId(7), from: dc1(1), to: dc1(3) }]);
        assert_eq!(moved(&with_closed(hot.clone(), &[4])), vec![Decision::Move { vshard: VShardId(7), from: dc1(1), to: dc1(2) }]);
        assert!(moved(&with_closed(hot, &[1])).is_empty());
        // A replica: the other reader takes it.
        let want = snap(vec![GroupView { want_replicas: 1, ..group(&[1, 2, 3], 1, 0, &[], 4) }], 3);
        let s = with_closed(with_readers(want, 2, 2), &[11]);
        assert_eq!(replica_decisions(&replica_changes(&s, &BTreeSet::new(), 1_000)), vec![(1, 12, true)]);
    }

    #[test]
    fn no_new_group_is_asked_for_without_enough_engines_with_room() {
        let c = PlannerConfig { transfer_gap_ms: u64::MAX, max_group_state_mib: 512, ..cfg() };
        let over = GroupView { state_bytes: 600 << 20, ..group(&[1, 2, 3], 1, 0, &[], 4) };
        let s = snap(vec![over], 3);
        let round = |s: &Snapshot| Planner::new(c.clone(), 0).round(s, 1_000);
        assert_eq!(round(&s), vec![Decision::Split { vshard: VShardId(0), from: dc1(1) }]);
        assert!(round(&with_closed(s, &[3])).is_empty());
        let c = PlannerConfig { transfer_gap_ms: u64::MAX, dedicate_load: 500, hot_rounds: 1, ..cfg() };
        let s = snap(vec![group(&[1, 2, 3], 1, 900, &[(7, 600)], 4)], 3);
        let round = |s: &Snapshot| Planner::new(c.clone(), 0).round(s, 1_000);
        assert_eq!(round(&s), vec![Decision::Dedicate { vshard: VShardId(7), from: dc1(1) }]);
        assert!(round(&with_closed(s, &[3])).is_empty());
    }

    #[test]
    fn hot_moves_skip_dedicated_targets_and_ping_pong() {
        let no_transfers = PlannerConfig { transfer_gap_ms: u64::MAX, ..cfg() };
        // The only cold group owns one vshard (dedicated): no target.
        let s = snap(vec![group(&[1, 2, 3], 1, 900, &[(7, 300)], 4), group(&[1, 2, 3], 2, 10, &[], 1), group(&[1, 2, 3], 3, 400, &[], 2)], 3);
        let mut p = Planner::new(no_transfers.clone(), 0);
        let rounds: Vec<_> = [1_000, 1_100].iter().map(|t| p.round(&s, *t)).collect();
        assert!(rounds[1].is_empty(), "900-300 = 600 kept, target 400+300 = 700: would come back");
        // The vshard is the whole load: moving it changes nothing.
        let s = snap(vec![group(&[1, 2, 3], 1, 900, &[(7, 800)], 4), group(&[1, 2, 3], 2, 10, &[], 3), group(&[1, 2, 3], 3, 10, &[], 3)], 3);
        let mut p = Planner::new(no_transfers, 0);
        p.round(&s, 1_000);
        assert!(p.round(&s, 1_100).is_empty());
    }

    /// the largest group over the state limit
    /// gives its lowest vshard that is not hot to the group with the least
    /// state that stays under the limit; every round until it fits (no
    /// cooldown). Not to a dedicated group, nor past the limit.
    #[test]
    fn an_oversized_group_gives_a_vshard_to_a_group_with_room() {
        let c = PlannerConfig { dedicate_load: 500, transfer_gap_ms: u64::MAX, max_group_state_mib: 512, ..cfg() };
        // Group 1: 800 MiB over 4 vshards (200 each), vshard 0 hot.
        // Group 2: 400 (400 + 200 > 512, no room); group 3: 100 (room);
        // group 4: 50 but dedicated to a hot vshard.
        let s = snap(
            vec![
                sized(&[1, 2, 3], 1, &[(0, 50)], 4, 800),
                sized(&[1, 2, 3], 2, &[], 4, 400),
                sized(&[1, 2, 3], 3, &[], 4, 100),
                sized(&[1, 2, 3], 1, &[(9, 600)], 1, 50),
            ],
            3,
        );
        let mut p = Planner::new(c.clone(), 0);
        let want = vec![Decision::Move { vshard: VShardId(1), from: dc1(1), to: dc1(3) }];
        assert_eq!(p.round(&s, 1_000), want);
        assert_eq!(p.round(&s, 1_100), want, "no cooldown: again until it fits");
        // At the limit: nothing. Off: nothing. One vshard: cannot split.
        let fits = snap(vec![sized(&[1, 2, 3], 1, &[], 4, 512), sized(&[1, 2, 3], 2, &[], 4, 0)], 3);
        assert!(Planner::new(c.clone(), 0).round(&fits, 1_000).is_empty());
        let off = PlannerConfig { max_group_state_mib: 0, ..c.clone() };
        assert!(Planner::new(off, 0).round(&s, 1_000).is_empty());
        let single = snap(vec![sized(&[1, 2, 3], 1, &[], 1, 900), sized(&[1, 2, 3], 2, &[], 4, 0)], 3);
        assert!(Planner::new(c.clone(), 0).round(&single, 1_000).is_empty());
        // A larger one whose vshards all have to stay does not hold it up.
        let mut stays = s.clone();
        stays.groups.insert(dc1(5), GroupView { owned: vec![], ..sized(&[1, 2, 3], 1, &[], 2, 900) });
        assert_eq!(Planner::new(c.clone(), 0).round(&stays, 1_000), want);
        // A group in a move is neither source nor target.
        let mut busy = s.clone();
        busy.moving.insert(dc1(3));
        assert_eq!(Planner::new(c, 0).round(&busy, 1_000), vec![Decision::Split { vshard: VShardId(1), from: dc1(1) }]);
    }

    /// Plays rounds on groups given as the state MiB of each of their vshards,
    /// with vshard `hot` of group 1 taking all load, until nothing moves:
    /// every vshard moved, in order.
    fn play(p: &mut Planner, groups: &mut Vec<BTreeMap<u16, u64>>, hot: Option<u16>, rounds: u64) -> Vec<u16> {
        let mut moved = Vec::new();
        for round in 0..rounds {
            let views = groups.iter().map(|g| {
                let load = if hot.is_some_and(|v| g.contains_key(&v)) { 900 } else { 10 };
                let hot: Vec<(u16, u32)> = hot.filter(|v| g.contains_key(v)).map(|v| (v, 300)).into_iter().collect();
                let owned = g.keys().map(|v| VShardId(*v)).collect();
                GroupView { load, owned, ..sized(&[1, 2, 3], 1, &hot, g.len(), g.values().sum()) }
            });
            let s = snap(views.collect(), 3);
            let Some(d) = p.round(&s, 1_000 + round * 100).into_iter().next() else { break };
            let (vshard, from, to) = match d {
                Decision::Move { vshard, from, to } => (vshard.0, from, to.number() as usize - 1),
                Decision::Split { vshard, from } => {
                    groups.push(BTreeMap::new());
                    (vshard.0, from, groups.len() - 1)
                }
                other => panic!("{other:?}"),
            };
            let mib = groups[from.number() as usize - 1].remove(&vshard).expect("the source has it");
            groups[to].insert(vshard, mib);
            moved.push(vshard);
        }
        moved
    }

    /// A vshard above the limit was taken for an average one: it went from group
    /// to group, each of which gave it away again with others of its own.
    #[test]
    fn a_vshard_above_the_limit_ends_alone_after_two_moves() {
        let c = PlannerConfig { transfer_gap_ms: u64::MAX, max_group_state_mib: 512, ..cfg() };
        // Vshard 7,000 has 600 MiB; the others a few each.
        let small = |from: u16, n: u16| (from..from + n).map(|v| (v, 4));
        let mut groups: Vec<BTreeMap<u16, u64>> = vec![small(7_001, 40).chain([(7_000, 600)]).collect(), small(100, 25).collect(), small(200, 25).collect()];
        let moved = play(&mut Planner::new(c, 0), &mut groups, None, 500);
        assert_eq!(moved, [7_000, 7_000]);
        assert_eq!(groups.last().map(BTreeMap::len), Some(1), "alone in a new group: {groups:?}");
        assert!(groups[..3].iter().all(|g| g.values().sum::<u64>() <= 512));
    }

    /// Whether a new group can be made in a round.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum NewGroup {
        /// Yes.
        Made,
        /// The planner may ask for one, and that fails: a store does not answer.
        Fails,
        /// The engines differ in the voters of one: the planner sees that.
        NotNow,
    }

    /// A DC over many rounds: the state MiB of each vshard of each group, and
    /// the load of the hot ones.
    struct Played {
        groups: Vec<BTreeMap<u16, u64>>,
        load: BTreeMap<u16, u32>,
        /// Vshards moved, with the round of each.
        moved: Vec<(u64, u16)>,
    }

    impl Played {
        fn snapshot(&self) -> Snapshot {
            let views = self.groups.iter().map(|g| {
                let mut hot: Vec<(u16, u32)> = g.keys().filter_map(|v| Some((*v, *self.load.get(v)?))).collect();
                hot.sort_by_key(|(v, load)| (Reverse(*load), *v));
                let load = 10 + hot.iter().map(|h| h.1).sum::<u32>();
                hot.truncate(8);
                let owned = g.keys().map(|v| VShardId(*v)).collect();
                GroupView { load, owned, ..sized(&[1, 2, 3], 1, &hot, g.len(), g.values().sum()) }
            });
            snap(views.collect(), 3)
        }

        /// 300 rounds, each carried out.
        fn play(&mut self, p: &mut Planner, new_group: impl Fn(u64) -> NewGroup) {
            for round in 0..300 {
                let mut s = self.snapshot();
                if new_group(round) == NewGroup::NotNow {
                    s.voters = None;
                }
                for d in p.round(&s, 1_000 + round * 100) {
                    let (vshard, from, to) = match d {
                        Decision::Move { vshard, from, to } => (vshard.0, from, to.number() as usize - 1),
                        Decision::Split { .. } if new_group(round) == NewGroup::Fails => {
                            p.did_not_go(&d);
                            continue;
                        }
                        Decision::Split { vshard, from } => {
                            self.groups.push(BTreeMap::new());
                            (vshard.0, from, self.groups.len() - 1)
                        }
                        other => panic!("{other:?}"),
                    };
                    let mib = self.groups[from.number() as usize - 1].remove(&vshard).expect("the source has it");
                    self.groups[to].insert(vshard, mib);
                    self.moved.push((round, vshard));
                }
            }
        }

        fn moves_of(&self, v: u16) -> usize {
            self.moved.iter().filter(|m| m.1 == v).count()
        }

        fn group_of(&self, v: u16) -> &BTreeMap<u16, u64> {
            self.groups.iter().find(|g| g.contains_key(&v)).expect("a group has it")
        }

        /// Whether every group is within the limit of 512 MiB, but for a vshard
        /// that is alone.
        fn fits(&self) -> bool {
            self.groups.iter().all(|g| g.len() == 1 || g.values().sum::<u64>() <= 512)
        }
    }

    /// `n` vshards of 4 MiB.
    fn small(from: u16, n: u16) -> impl Iterator<Item = (u16, u64)> {
        (from..from + n).map(|v| (v, 4))
    }

    fn cfg_512() -> PlannerConfig {
        PlannerConfig { transfer_gap_ms: u64::MAX, max_group_state_mib: 512, hot_pct: 150, ..cfg() }
    }

    /// A vshard above the limit that is among the hottest of its group counted
    /// for an average one: it went from group to group for ever. So did one that
    /// is not hot while no new group could be made. It comes to rest alone.
    #[test]
    fn a_vshard_above_the_limit_comes_to_rest_alone() {
        const AWAY: u64 = 100;
        for (id, hot) in [(500, true), (1_014, true), (1_500, true), (500, false), (1_500, false)] {
            for before in [NewGroup::Made, NewGroup::Fails, NewGroup::NotNow] {
                for after in [NewGroup::Made, before] {
                    // Nine hot ones in each group: more than its leader names.
                    let groups = vec![small(1_000, 40).chain([(id, 600)]).collect(), small(2_000, 25).collect(), small(3_000, 25).collect()];
                    let load = [1_010, 2_005, 3_005].into_iter().flat_map(|from| from..from + 9).chain(hot.then_some(id)).map(|v| (v, 20)).collect();
                    let mut dc = Played { groups, load, moved: vec![] };
                    dc.play(&mut Planner::new(cfg_512(), 0), |round| if round < AWAY { before } else { after });
                    let case = format!("vshard {id}, hot {hot}, a new group: {before:?}, then {after:?}: {:?}", dc.moved);
                    assert_eq!(dc.group_of(id).len(), 1, "{case}");
                    assert!(dc.moves_of(id) <= 2 && dc.fits(), "{case}");
                    assert!(dc.moved.len() <= 90 && dc.moved.iter().all(|(round, _)| *round < 2 * AWAY), "{case}");
                }
            }
        }
    }

    /// The hot vshards beside a large one go to other groups as they would
    /// without it.
    #[test]
    fn hot_vshards_beside_a_large_one_are_spread() {
        for (id, new_group) in [500, 1_014, 1_500].into_iter().flat_map(|id| [NewGroup::Made, NewGroup::Fails, NewGroup::NotNow].map(|n| (id, n))) {
            for mib in [4, 600] {
                let groups = vec![small(1_000, 40).chain([(id, mib)]).collect(), small(2_000, 25).collect(), small(3_000, 25).collect()];
                let load = (1_010..1_022).map(|v| (v, 60)).chain([(id, 5)]).collect();
                let mut dc = Played { groups, load, moved: vec![] };
                dc.play(&mut Planner::new(cfg_512(), 0), |_| new_group);
                let hot = |g: &BTreeMap<u16, u64>| g.keys().filter(|v| **v != id && dc.load.contains_key(v)).count();
                let hot: Vec<usize> = dc.groups.iter().filter(|g| g.len() > 1).map(hot).collect();
                assert!(hot.iter().max().unwrap() - hot.iter().min().unwrap() <= 3, "vshard {id} of {mib} MiB, {new_group:?}: {hot:?}");
            }
        }
    }

    /// A large vshard that fits a group stays where it is while its group grows
    /// past the limit by less than its size: less has to move without it. If all
    /// its bytes have to go, it goes first, also as the hottest of its group.
    #[test]
    fn a_large_vshard_moves_only_if_all_its_bytes_have_to_go() {
        for (more, moves, hot) in [(100, 0, false), (100, 0, true), (200, 1, false), (200, 1, true)] {
            let mut dc = Played { groups: vec![small(1_000, 100).chain([(500, 200)]).collect(), small(2_000, 1).collect()], load: BTreeMap::new(), moved: vec![] };
            let mut p = Planner::new(cfg_512(), 0);
            dc.play(&mut p, |_| NewGroup::Made);
            assert_eq!(dc.moved, [(0, 500)], "it counts for an average one, and is known from then on");
            dc.groups[1].extend(small(4_000, more));
            dc.load.extend(hot.then_some((500, 60)));
            dc.play(&mut p, |_| NewGroup::Made);
            assert!(dc.moves_of(500) == 1 + moves && dc.fits(), "{more} more, hot {hot}: {:?}", dc.moved);
        }
    }

    /// Vshards of ordinary sizes in groups that are nearly full. One that was
    /// moved as an average one, and is larger, went back in the next round, as the
    /// average fitted there again, and so on for ever.
    #[test]
    fn a_vshard_does_not_go_back_and_forth_between_full_groups() {
        for new_group in [NewGroup::Made, NewGroup::Fails, NewGroup::NotNow] {
            let groups = vec![small(1_000, 126).chain([(1, 7), (1_999, 2)]).collect(), small(2_000, 126).chain([(2_999, 3)]).collect(), small(3_000, 128).collect()];
            let mut dc = Played { groups, load: BTreeMap::new(), moved: vec![] };
            dc.play(&mut Planner::new(cfg_512(), 0), |_| new_group);
            assert_eq!(dc.moved, [(0, 1), (1, 2_000)], "{new_group:?}: another one goes, which fits");
            assert!(dc.fits());
        }
        // 1 to 8 MiB each, and each step some of them grow.
        let size = |v: u16| u64::from(v.wrapping_mul(7_919) >> 7) % 8 + 1;
        let mut dc = Played { groups: (0..10u16).map(|g| (g * 113..(g + 1) * 113).map(|v| (v, size(v))).collect()).collect(), load: BTreeMap::new(), moved: vec![] };
        let mut p = Planner::new(cfg_512(), 0);
        for step in 0..20 {
            dc.groups.iter_mut().flatten().filter(|(v, _)| **v % 20 == step).for_each(|(_, mib)| *mib += 1);
            dc.moved.clear();
            dc.play(&mut p, |_| NewGroup::Made);
            let most = dc.groups.iter().flat_map(BTreeMap::keys).map(|v| dc.moves_of(*v)).max();
            assert!(dc.fits() && most <= Some(2) && dc.moved.len() <= 40, "step {step}: {} moves, one vshard {most:?} times", dc.moved.len());
        }
    }

    /// A group that can give nothing away, as no new group can be made, does not
    /// hold up a smaller one that can.
    #[test]
    fn a_group_that_waits_for_a_new_one_does_not_hold_up_the_others() {
        for new_group in [NewGroup::Fails, NewGroup::NotNow] {
            let groups = vec![[(1, 900), (2, 900)].into(), small(1_000, 150).collect(), small(2_000, 1).collect()];
            let mut dc = Played { groups, load: BTreeMap::new(), moved: vec![] };
            dc.play(&mut Planner::new(cfg_512(), 0), |_| new_group);
            assert_eq!(dc.groups.iter().map(BTreeMap::len).collect::<Vec<_>>(), [2, 128, 23], "{new_group:?}: {:?}", dc.moved);
        }
    }

    /// Where a vshard is, the map says: an operator may have moved a large one.
    /// Its size is as of the planner's last move: it may have shrunk since.
    #[test]
    fn what_is_known_of_a_large_vshard_holds_wherever_it_went() {
        let groups = vec![small(4_000, 40).chain([(2_500, 600)]).collect(), small(5_000, 25).collect(), small(6_000, 25).collect()];
        let mut dc = Played { groups, load: BTreeMap::new(), moved: vec![] };
        let mut p = Planner::new(cfg_512(), 0);
        dc.play(&mut p, |_| NewGroup::Made);
        assert_eq!((dc.moves_of(2_500), dc.group_of(2_500).len()), (2, 1), "{:?}", dc.moved);
        // By hand to group 2, with `more` small ones: what the planner moves then.
        let mut to_group_2 = |mib: u64, more: std::ops::Range<u16>| {
            for g in &mut dc.groups {
                g.remove(&2_500);
            }
            dc.groups[1].extend(more.map(|v| (v, 4)).chain([(2_500, mib)]));
            dc.moved.clear();
            dc.play(&mut p, |_| NewGroup::Made);
            assert!(dc.fits(), "{:?}", dc.moved);
            dc.moved.iter().map(|m| m.1).collect::<Vec<_>>()
        };
        assert_eq!(to_group_2(600, 0..0), [2_500], "straight to a group of its own");
        // It has shrunk, which its next move shows: from then on it counts for a
        // small one.
        assert_eq!(to_group_2(4, 0..150).iter().filter(|v| **v == 2_500).count(), 1);
        assert_ne!(to_group_2(4, 200..350)[0], 2_500);
    }

    /// A leader that still loads says it has no state: nothing goes there for
    /// that, and no vshard's size is read from it.
    #[test]
    fn a_leader_that_still_loads_tells_no_sizes() {
        let loads = |g: GroupView| GroupView { state_bytes: 0, members: g.members.keys().map(|n| (*n, (LogIndex(5_000), true))).collect(), ..g };
        let of = |from: u16, n: u16, mib| GroupView { owned: (from..from + n).map(VShardId).collect(), ..sized(&[1, 2, 3], 1, &[], n.into(), mib) };
        let mut p = Planner::new(cfg_512(), 0);
        let s = snap(vec![of(0, 41, 760), loads(of(100, 10, 500)), of(200, 10, 100)], 3);
        assert_eq!(p.round(&s, 1_000), vec![Decision::Move { vshard: VShardId(0), from: dc1(1), to: dc1(3) }]);
        // It was the large one, and group 3 has another leader since.
        let moved = GroupView { owned: [VShardId(0)].into_iter().chain((200..210).map(VShardId)).collect(), ..sized(&[1, 2, 3], 1, &[], 11, 700) };
        let mut s = snap(vec![of(1, 40, 160), of(100, 10, 500), loads(moved.clone())], 3);
        assert_eq!(p.round(&s, 1_100), vec![]);
        s.groups.insert(dc1(3), moved);
        assert_eq!(p.round(&s, 1_200), vec![Decision::Split { vshard: VShardId(0), from: dc1(3) }]);
    }

    /// A group far above the limit gives a vshard a round, for hundreds of
    /// rounds. A hot one waited for all of them.
    #[test]
    fn a_hot_vshard_does_not_wait_for_a_group_to_shrink() {
        let c = PlannerConfig { transfer_gap_ms: u64::MAX, max_group_state_mib: 512, hot_pct: 150, cooldown_ms: 0, ..cfg() };
        let all = |from: u16, n: u16| (from..from + n).map(|v| (v, 4)).collect::<BTreeMap<u16, u64>>();
        let mut groups = vec![all(0, 10), all(100, 300), all(1_000, 20)];
        let moved = play(&mut Planner::new(c, 0), &mut groups, Some(3), 8);
        assert!(moved.contains(&3), "{moved:?}");
        assert!(moved.iter().filter(|v| **v >= 100).count() >= 4, "and the other goes on: {moved:?}");
    }

    /// With no group that has room, the vshard goes to a new group.
    #[test]
    fn an_oversized_group_splits_when_no_group_has_room() {
        let c = PlannerConfig { transfer_gap_ms: u64::MAX, max_group_state_mib: 512, ..cfg() };
        let s = snap(vec![sized(&[1, 2, 3], 1, &[], 2, 600), sized(&[1, 2, 3], 2, &[], 4, 500)], 3);
        assert_eq!(Planner::new(c, 0).round(&s, 1_000), vec![Decision::Split { vshard: VShardId(0), from: dc1(1) }]);
    }

    /// B3 never moves a hot vshard into a group it would push past the
    /// state limit (the size rule would only move it back).
    #[test]
    fn hot_moves_respect_the_state_limit() {
        let c = PlannerConfig { transfer_gap_ms: u64::MAX, max_group_state_mib: 512, hot_pct: 150, ..cfg() };
        let s = snap(vec![sized(&[1, 2, 3], 1, &[(7, 300)], 4, 400), sized(&[1, 2, 3], 2, &[], 4, 450)], 3);
        let s = Snapshot { groups: s.groups.into_iter().map(|(id, g)| (id, GroupView { load: if id == dc1(1) { 900 } else { 10 }, ..g })).collect(), ..s };
        let mut p = Planner::new(c.clone(), 0);
        p.round(&s, 1_000);
        assert!(p.round(&s, 1_100).is_empty(), "450 + 100 > 512");
        let roomy = Snapshot { groups: s.groups.iter().map(|(id, g)| (*id, GroupView { state_bytes: if *id == dc1(2) { 0 } else { g.state_bytes }, ..g.clone() })).collect(), ..s.clone() };
        let mut p = Planner::new(c, 0);
        p.round(&roomy, 1_000);
        assert_eq!(p.round(&roomy, 1_100), vec![Decision::Move { vshard: VShardId(7), from: dc1(1), to: dc1(2) }]);
    }

    #[test]
    fn very_hot_vshard_gets_its_own_group_first() {
        let c = PlannerConfig { dedicate_load: 500, transfer_gap_ms: u64::MAX, ..cfg() };
        let s = snap(vec![group(&[1, 2, 3], 1, 900, &[(7, 600), (8, 200)], 4), group(&[1, 2, 3], 2, 100, &[], 4), group(&[1, 2, 3], 3, 50, &[], 4)], 3);
        let mut p = Planner::new(c.clone(), 0);
        assert!(p.round(&s, 1_000).is_empty());
        assert_eq!(p.round(&s, 1_100), vec![Decision::Dedicate { vshard: VShardId(7), from: dc1(1) }]);
        // Already alone in its group: nothing to do.
        let alone = snap(vec![group(&[1, 2, 3], 1, 900, &[(7, 900)], 1), group(&[1, 2, 3], 2, 10, &[], 4)], 3);
        let mut p = Planner::new(c, 0);
        for t in [1_000, 1_100, 1_200] {
            assert!(p.round(&alone, t).is_empty());
        }
    }

    /// The planner of node `n`'s helper is at work.
    pub(crate) fn works_on(map: &MemCoord, keys: &EtcdKeys, n: NodeId) {
        map.seed(&node_key(keys.helpers_prefix(), n), "h:2");
        map.seed(keys.planner_lock(), &format!("{} 1", n.0));
    }

    /// Every engine of `view` runs with `voters` voters per group.
    pub(crate) fn runs(view: &mut ClusterView, voters: Voters) {
        view.runs_with = view.peers.keys().map(|n| (*n, voters)).collect();
    }

    fn view_for(c: &FakeCluster) -> ClusterView {
        let mut view = ClusterView::default();
        for (g, voters) in &c.voters {
            view.groups.insert(*g, GroupMembers { voters: voters.clone(), learners: vec![], restored: None });
        }
        for n in 1..=4 {
            view.peers.insert(NodeId(n), format!("h{n}:1"));
            view.helpers.insert(NodeId(n), format!("h{n}:2"));
        }
        view.map.insert(VShardId(1), (dc1(1), MapEpoch(1)));
        view.map.insert(VShardId(2), (dc1(1), MapEpoch(1)));
        runs(&mut view, Voters::THREE);
        view
    }

    fn fake() -> FakeCluster {
        let mut c = FakeCluster::default();
        c.voters.insert(dc1(1), vec![NodeId(1), NodeId(2), NodeId(3)]);
        lock(&c.leader).insert(dc1(1), NodeId(1));
        c
    }

    /// Etcd's records of the groups in `view`.
    fn record_groups<C: Cluster>(m: &Mover<C, MemCoord>, view: &ClusterView) {
        for (g, members) in &view.groups {
            m.map.seed(&m.keys.group_key(*g), &group_value(members));
        }
    }

    /// The map holding these `(vshard, group, epoch)` entries.
    async fn put_map<C: Cluster>(m: &Mover<C, MemCoord>, entries: &[(u16, u64, u64)]) {
        for (v, g, e) in entries {
            m.map.put(&m.keys.map_key(VShardId(*v)), &map_value(dc1(*g), MapEpoch(*e))).await.unwrap();
        }
    }

    #[tokio::test]
    async fn dedicate_creates_a_group_then_moves() {
        let mut c = fake();
        // The new group 2 elects node 2 (the fake needs to know its voters).
        c.voters.insert(dc1(2), vec![NodeId(4), NodeId(1), NodeId(2)]);
        lock(&c.leader).insert(dc1(2), NodeId(2));
        let view = view_for(&fake());
        let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
        record_groups(&m, &view);
        put_map(&m, &[(1, 1, 1)]).await;
        let deadline = Instant::now() + Duration::from_secs(1);
        assert_eq!(dedicate(&m, &view, VShardId(1), deadline).await, Ok(dc1(2)));
        let rec = m.map.get(&m.keys.group_key(dc1(2))).await.unwrap().unwrap();
        let members = parse_group_value(&rec).unwrap();
        assert!(members.voters.contains(&NodeId(4)), "the emptiest engine: {members:?}");
        assert_eq!(m.read_table().await.unwrap().get(&VShardId(1)).copied(), Some((dc1(2), MapEpoch(2))));
        let creates = m.cluster.steps().iter().filter(|a| matches!(a, Admin::CreateGroup { .. })).count();
        assert_eq!(creates, 3);
        // A vshard alone in its group, or unassigned: refused.
        let mut alone = view.clone();
        alone.map.remove(&VShardId(2));
        assert!(dedicate(&m, &alone, VShardId(1), deadline).await.unwrap_err().contains("alone"));
        assert!(dedicate(&m, &view, VShardId(9), deadline).await.is_err());
    }

    /// A `Split` runs as B5 does: a new group, then the move.
    #[tokio::test]
    async fn a_split_moves_the_vshard_to_a_new_group() {
        let mut c = fake();
        c.voters.insert(dc1(2), vec![NodeId(4), NodeId(1), NodeId(2)]);
        lock(&c.leader).insert(dc1(2), NodeId(2));
        let view = view_for(&fake());
        let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
        record_groups(&m, &view);
        put_map(&m, &[(1, 1, 1), (2, 1, 1)]).await;
        let (_tx, rx) = watch::channel(Arc::new(view.clone()));
        let mut d = Driver::new(m, rx, NodeId(7), cfg());
        let r = d.execute(&Decision::Split { vshard: VShardId(1), from: dc1(1) }, &view).await;
        assert_eq!(r, Ok(format!("moved to group {}", dc1(2).0)));
        assert_eq!(d.mover.read_table().await.unwrap().get(&VShardId(1)).copied(), Some((dc1(2), MapEpoch(2))));
    }

    #[tokio::test]
    async fn dedicate_reuses_an_empty_group() {
        let mut c = fake();
        c.voters.insert(dc1(5), vec![NodeId(2), NodeId(3), NodeId(4)]);
        lock(&c.leader).insert(dc1(5), NodeId(3));
        let view = view_for(&c);
        let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
        record_groups(&m, &view);
        put_map(&m, &[(2, 1, 1)]).await;
        assert_eq!(dedicate(&m, &view, VShardId(2), Instant::now() + Duration::from_secs(1)).await, Ok(dc1(5)));
        assert_eq!(m.map.get(&m.keys.group_key(dc1(6))).await.unwrap(), None, "no new group");
    }

    /// A group the view shows empty is not always free: a restore under way
    /// fills the one its record names, and nothing new goes to an engine that
    /// is emptied or whose disk fills up.
    #[tokio::test]
    async fn dedicate_leaves_a_group_of_a_restore_and_of_a_closed_engine_alone() {
        let one_voter = || {
            let mut c = fake();
            c.voters.extend([(dc1(1), vec![NodeId(1)]), (dc1(5), vec![NodeId(3)])]);
            c
        };
        let c = one_voter();
        let (mut restoring, mut restored, mut emptied, mut filling) = (view_for(&c), view_for(&c), view_for(&c), view_for(&c));
        let mut in_turn = view_for(&c);
        let mut record = RestoreRecord { to: dc1(5), node: NodeId(3), gone: vec![NodeId(9)], at_ms: 1, end: None, done: false, replaces: None };
        restoring.restores.insert(dc1(9), record.clone());
        // The group of that restore was lost in turn, and goes on as group 5.
        in_turn.restores.insert(dc1(9), RestoreRecord { to: dc1(4), ..record.clone() });
        in_turn.groups.insert(dc1(4), GroupMembers { voters: vec![], learners: vec![], restored: Some(dc1(5)) });
        record.done = true;
        restored.restores.insert(dc1(9), record);
        emptied.drains.insert(NodeId(3), String::new());
        filling.space.insert(NodeId(3), "low".into());
        for (name, view, to) in [("restoring", restoring, 6), ("restored in turn", in_turn, 6), ("restored", restored, 5), ("emptied", emptied, 6), ("filling", filling, 6)] {
            let mut c = one_voter();
            c.voters.insert(dc1(6), vec![NodeId(4)]);
            lock(&c.leader).extend([(dc1(5), NodeId(3)), (dc1(6), NodeId(4))]);
            let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
            let mut view = view;
            runs(&mut view, Voters::ONE);
            record_groups(&m, &view);
            put_map(&m, &[(2, 1, 1)]).await;
            assert_eq!(dedicate(&m, &view, VShardId(2), deadline_in(1)).await, Ok(dc1(to)), "{name}");
            let started: Vec<GroupId> = m.cluster.steps().iter().filter(|a| matches!(a, Admin::CreateGroup { .. })).map(Admin::group).collect();
            assert_eq!(started, [dc1(to)], "{name}");
        }
    }

    /// Group 1 on engines 1, 2 and 3, recorded, and a change that puts 4 in
    /// place of 3.
    fn three_to_change() -> (Mover<FakeCluster, MemCoord>, GroupMembers, Admin) {
        let m = Mover { cluster: fake(), map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
        record_groups(&m, &view_for(&m.cluster));
        let members = GroupMembers { voters: vec![NodeId(1), NodeId(2), NodeId(4)], learners: vec![], restored: None };
        let change = Admin::ChangeMembers { group: dc1(1), voters: members.voters.clone(), learners: vec![] };
        (m, members, change)
    }

    #[tokio::test]
    async fn change_members_raft_first_then_etcd_and_says_when_they_differ() {
        let (m, members, change) = three_to_change();
        m.map.set_down(true);
        assert!(change_members(&m, dc1(1), &members, deadline_in(1)).await.is_err());
        assert_eq!(m.cluster.steps(), vec![], "nothing without etcd");
        m.map.set_down(false);
        m.map.fail_next_cas(1);
        let e = change_members(&m, dc1(1), &members, deadline_in(1)).await.unwrap_err();
        assert!(e.starts_with("ALARM") && e.contains("run the same change again"), "{e}");
        assert_eq!(m.cluster.steps(), vec![Admin::JoinGroup { group: dc1(1) }, change], "only node 4 joins");
        // Run again: done, and etcd follows.
        change_members(&m, dc1(1), &members, deadline_in(1)).await.unwrap();
        assert_eq!(m.map.get(&m.keys.group_key(dc1(1))).await.unwrap(), Some(group_value(&members)));
    }

    /// A planner records what it finds out from the leader, which may be this
    /// change. A record of other members is not replaced: they came later.
    #[tokio::test]
    async fn change_members_keeps_a_record_that_came_meanwhile() {
        let key = EtcdKeys::default().group_key(dc1(1));
        let (m, members, _) = three_to_change();
        m.map.race_next_cas(&key, "voters=4,2,1;learners=");
        assert_eq!(change_members(&m, dc1(1), &members, deadline_in(1)).await, Ok(()));
        let (m, members, _) = three_to_change();
        m.map.race_next_cas(&key, "voters=1,2;learners=");
        let e = change_members(&m, dc1(1), &members, deadline_in(1)).await.unwrap_err();
        assert!(e.contains("changed by somebody else"), "{e}");
        assert_eq!(m.map.get(&key).await.unwrap().as_deref(), Some("voters=1,2;learners="));
    }

    #[tokio::test]
    async fn change_members_of_a_group_that_does_not_exist_starts_nothing() {
        let (m, members, _) = three_to_change();
        let e = change_members(&m, dc1(9), &members, deadline_in(1)).await.unwrap_err();
        assert!(e.contains("does not exist"), "{e}");
        assert_eq!(m.cluster.steps(), vec![]);
        assert_eq!(m.map.get(&m.keys.group_key(dc1(9))).await.unwrap(), None);
    }

    /// The vshard went elsewhere since the round began: an operator wanted it
    /// there.
    #[tokio::test]
    async fn a_vshard_that_was_moved_meanwhile_is_left_where_it_is() {
        const V: VShardId = VShardId(1);
        let mut c = fake();
        for g in 2..=3 {
            c.voters.insert(dc1(g), vec![NodeId(1), NodeId(2), NodeId(3)]);
            lock(&c.leader).insert(dc1(g), NodeId(1));
        }
        let view = view_for(&c);
        let (_tx, rx) = watch::channel(Arc::new(view.clone()));
        let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
        record_groups(&m, &view);
        put_map(&m, &[(1, 3, 2), (2, 1, 1)]).await;
        let mut d = Driver::new(m, rx, NodeId(7), cfg());
        let from = dc1(1);
        for decision in [Decision::Move { vshard: V, from, to: dc1(2) }, Decision::Dedicate { vshard: V, from }, Decision::Split { vshard: V, from }] {
            let e = d.carry_out(&decision, &view).await.unwrap_err();
            assert!(e.contains("changed groups meanwhile"), "{e}");
        }
        assert_eq!(d.mover.cluster.steps(), vec![]);
        assert_eq!(d.mover.read_map(V).await, Ok(Some((dc1(3), MapEpoch(2)))));
        // Or it is on its way: that move is not this planner's to end.
        put_map(&d.mover, &[(1, 1, 3)]).await;
        let theirs = MoveIntent { unit: MoveUnit::VShard(V), from, to: dc1(3), epoch: 3, dcs: None, dir: String::new(), object: None };
        d.mover.map.put(&d.mover.keys.move_key(theirs.unit), &intent_value(&theirs)).await.unwrap();
        assert!(d.carry_out(&Decision::Move { vshard: V, from, to: dc1(2) }, &view).await.unwrap_err().contains("already"));
        d.finish_moves(&mut Vec::new()).await.unwrap();
        assert_eq!(d.mover.cluster.steps(), vec![]);
        assert_eq!(d.mover.map.get(&d.mover.keys.move_key(theirs.unit)).await.unwrap(), Some(intent_value(&theirs)));
    }

    /// `carry_out` must only record a vshard in `unfinished` when this planner
    /// actually created `moves/<v>` and left it unresolved. A CAS race against
    /// an operator's move, a pre-intent `dedicate` failure, a clean abort in
    /// `dedicate`, or an intent later replaced by an operator's move must not
    /// cause the next round's `finish_moves` to abort a live operator
    /// `move-vshard`.
    #[tokio::test]
    async fn carry_out_does_not_claim_unowned_moves_on_error() {
        const V: VShardId = VShardId(1);
        let unit = MoveUnit::VShard(V);
        let from = dc1(1);

        let setup = || {
            let mut c = fake();
            for g in 2..=3 {
                c.voters.insert(dc1(g), vec![NodeId(1), NodeId(2), NodeId(3)]);
                lock(&c.leader).insert(dc1(g), NodeId(1));
            }
            let view = view_for(&c);
            let (_tx, rx) = watch::channel(Arc::new(view.clone()));
            let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_millis(50) };
            record_groups(&m, &view);
            (Driver::new(m, rx, NodeId(7), cfg()), view)
        };

        // Case 1: planner loses the `moves/<v>` CAS to a concurrent operator
        // `move-vshard`. `finish_moves` on the next round must leave it alone.
        {
            let (mut d, view) = setup();
            put_map(&d.mover, &[(V.0, 1, 1), (2, 1, 1)]).await;
            let op_intent = MoveIntent { unit, from, to: dc1(3), epoch: 1, dcs: None, dir: String::new(), object: None };
            let mkey = d.mover.keys.move_key(unit);
            d.mover.map.race_next_cas(&mkey, &intent_value(&op_intent));
            let err = d.carry_out(&Decision::Move { vshard: V, from, to: dc1(2) }, &view).await.unwrap_err();
            assert!(err.contains("already recorded"), "{err}");
            d.finish_moves(&mut Vec::new()).await.unwrap();
            assert_eq!(d.mover.map.get(&mkey).await.unwrap(), Some(intent_value(&op_intent)), "operator move must survive");
            assert_eq!(d.mover.read_map(V).await, Ok(Some((from, MapEpoch(1)))), "epoch must not be bumped by abort");
            assert_eq!(d.mover.cluster.steps(), vec![]);
        }

        // Case 2: `dedicate` fails before creating any intent (e.g. alone in
        // view), then an operator starts `move-vshard` before the next round.
        {
            let (mut d, mut view) = setup();
            view.map.remove(&VShardId(2));
            put_map(&d.mover, &[(V.0, 1, 1)]).await;
            let err = d.carry_out(&Decision::Dedicate { vshard: V, from }, &view).await.unwrap_err();
            assert!(err.contains("alone"), "{err}");
            let op_intent = MoveIntent { unit, from, to: dc1(3), epoch: 1, dcs: None, dir: String::new(), object: None };
            let mkey = d.mover.keys.move_key(unit);
            d.mover.map.put(&mkey, &intent_value(&op_intent)).await.unwrap();
            d.finish_moves(&mut Vec::new()).await.unwrap();
            assert_eq!(d.mover.map.get(&mkey).await.unwrap(), Some(intent_value(&op_intent)), "operator move must survive pre-intent error");
            assert_eq!(d.mover.read_map(V).await, Ok(Some((from, MapEpoch(1)))));
        }

        // Case 3: `dedicate` cleanly aborts its own move (deleting `moves/<v>`),
        // then an operator starts `move-vshard` before the next round.
        {
            let (mut d, view) = setup();
            put_map(&d.mover, &[(V.0, 1, 1), (2, 1, 1)]).await;
            lock(&d.mover.cluster.refuse).push(Admin::ExportLive { group: from, unit, epoch: 2, base: None });
            let err = d.carry_out(&Decision::Dedicate { vshard: V, from }, &view).await.unwrap_err();
            assert!(err.contains("aborted"), "{err}");
            let mkey = d.mover.keys.move_key(unit);
            assert_eq!(d.mover.map.get(&mkey).await.unwrap(), None, "clean abort deleted planner intent");
            assert_eq!(d.mover.read_map(V).await, Ok(Some((from, MapEpoch(2)))));
            let op_intent = MoveIntent { unit, from, to: dc1(3), epoch: 2, dcs: None, dir: String::new(), object: None };
            d.mover.map.put(&mkey, &intent_value(&op_intent)).await.unwrap();
            lock(&d.mover.cluster.log).clear();
            d.finish_moves(&mut Vec::new()).await.unwrap();
            assert_eq!(d.mover.map.get(&mkey).await.unwrap(), Some(intent_value(&op_intent)), "operator move must survive clean dedicate abort");
            assert_eq!(d.mover.read_map(V).await, Ok(Some((from, MapEpoch(2)))));
            assert_eq!(d.mover.cluster.steps(), vec![]);
        }

        // Case 4 (positive): when this planner actually creates `moves/<v>` and
        // fails to resolve it, `finish_moves` DOES recover it on the next round.
        {
            let (mut d, view) = setup();
            put_map(&d.mover, &[(V.0, 1, 1), (2, 1, 1)]).await;
            lock(&d.mover.cluster.refuse).push(Admin::ExportLive { group: from, unit, epoch: 2, base: None });
            d.mover.map.fail_cas_after(1);
            let err = d.carry_out(&Decision::Move { vshard: V, from, to: dc1(2) }, &view).await.unwrap_err();
            assert!(!err.is_empty());
            let mkey = d.mover.keys.move_key(unit);
            assert!(d.mover.map.get(&mkey).await.unwrap().is_some(), "planner intent left unresolved");
            d.finish_moves(&mut Vec::new()).await.unwrap();
            assert_eq!(d.mover.map.get(&mkey).await.unwrap(), None, "stuck planner move recovered next round");
            assert_eq!(d.mover.read_map(V).await, Ok(Some((from, MapEpoch(2)))));
        }

        // Case 5: even when this planner left a stuck intent, if an operator
        // recovered it and started a new move at a newer epoch before the next
        // round, `finish_moves` must not abort the operator's new move.
        {
            let (mut d, view) = setup();
            put_map(&d.mover, &[(V.0, 1, 1), (2, 1, 1)]).await;
            lock(&d.mover.cluster.refuse).push(Admin::ExportLive { group: from, unit, epoch: 2, base: None });
            d.mover.map.fail_cas_after(1);
            assert!(d.carry_out(&Decision::Move { vshard: V, from, to: dc1(2) }, &view).await.is_err());
            let mkey = d.mover.keys.move_key(unit);
            put_map(&d.mover, &[(V.0, 1, 2)]).await;
            let op_intent = MoveIntent { unit, from, to: dc1(3), epoch: 2, dcs: None, dir: String::new(), object: None };
            d.mover.map.put(&mkey, &intent_value(&op_intent)).await.unwrap();
            lock(&d.mover.cluster.log).clear();
            d.finish_moves(&mut Vec::new()).await.unwrap();
            assert_eq!(d.mover.map.get(&mkey).await.unwrap(), Some(intent_value(&op_intent)), "newer operator move must survive");
            assert_eq!(d.mover.read_map(V).await, Ok(Some((from, MapEpoch(2)))));
            assert_eq!(d.mover.cluster.steps(), vec![]);
        }
    }

    #[tokio::test]
    async fn the_one_voter_of_a_group_is_not_replaced() {
        let (m, members, _) = three_to_change();
        m.map.seed(&m.keys.group_key(dc1(1)), "voters=3;learners=");
        let e = change_members(&m, dc1(1), &members, deadline_in(1)).await.unwrap_err();
        assert!(e.contains("move the group's vshards"), "{e}");
        assert_eq!(m.cluster.steps(), vec![], "no other engine joins");
    }

    /// A round lasts as long as its moves: an operator may have changed a
    /// group's members since it began. Its replica then waits for the next
    /// round, which knows them.
    #[tokio::test]
    async fn a_replica_change_does_not_undo_a_later_change_of_the_members() {
        let mut view = view_for(&fake());
        view.peers.insert(NodeId(11), "r1:1".into());
        let (_tx, rx) = watch::channel(Arc::new(view.clone()));
        let m = Mover { cluster: fake(), map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
        record_groups(&m, &view);
        let mut d = Driver::new(m, rx, NodeId(7), cfg());
        let key = d.mover.keys.group_key(dc1(1));
        let changed = |d: &Driver<FakeCluster, MemCoord>| d.mover.cluster.steps().iter().any(|s| matches!(s, Admin::ChangeMembers { .. }));
        d.mover.map.put(&key, "voters=1,2,4;learners=").await.unwrap();
        d.mover.cluster.voters.insert(dc1(1), vec![NodeId(1), NodeId(2), NodeId(4)]);
        for add in [true, false] {
            let e = d.execute(&Decision::Replica { group: dc1(1), node: NodeId(11), add }, &view).await.unwrap_err();
            assert!(e.contains("changed meanwhile"), "{e}");
            assert!(!changed(&d));
        }
        assert_eq!(d.mover.map.get(&key).await.unwrap().as_deref(), Some("voters=1,2,4;learners="));
        // Decided from the members it has now, it is done.
        view.groups.insert(dc1(1), GroupMembers { voters: vec![NodeId(1), NodeId(2), NodeId(4)], learners: vec![], restored: None });
        d.execute(&Decision::Replica { group: dc1(1), node: NodeId(11), add: true }, &view).await.unwrap();
        assert!(changed(&d));
        assert_eq!(d.mover.map.get(&key).await.unwrap().as_deref(), Some("voters=1,2,4;learners=11"));
    }

    #[tokio::test]
    async fn dedicate_skips_an_empty_group_that_cannot_start() {
        // An empty group left with a dead voter must not block B5.
        let mut c = fake();
        c.voters.insert(dc1(5), vec![NodeId(2), NodeId(3), NodeId(9)]);
        c.voters.insert(dc1(6), vec![NodeId(1), NodeId(2), NodeId(3)]);
        let view = view_for(&c);
        // The new group 7 (the fake finds its leader among these).
        c.voters.insert(dc1(7), vec![NodeId(1), NodeId(2), NodeId(3), NodeId(4)]);
        lock(&c.leader).insert(dc1(7), NodeId(1));
        // Group 5's node 9 has no helper; group 6's start is refused.
        lock(&c.refuse).push(Admin::CreateGroup { group: dc1(6), voters: vec![NodeId(1), NodeId(2), NodeId(3)], learners: vec![] });
        let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
        record_groups(&m, &view);
        put_map(&m, &[(1, 1, 1), (2, 1, 1)]).await;
        let deadline = Instant::now() + Duration::from_millis(300);
        assert_eq!(dedicate(&m, &view, VShardId(2), deadline).await, Ok(dc1(7)), "a new group");
        let steps = m.cluster.steps();
        assert!(!steps.iter().any(|a| matches!(a, Admin::CreateGroup { group, .. } if *group == dc1(5))), "group 5 never tried");
    }

    #[tokio::test]
    async fn create_groups_places_evenly_and_refuses_taken_ids() {
        let mut c = fake();
        for g in 2..=3 {
            c.voters.insert(dc1(g), vec![]);
        }
        let view = view_for(&fake());
        let mut m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
        let deadline = Instant::now() + Duration::from_secs(1);
        assert_eq!(create_groups(&m, &view, 2, deadline).await, Ok(vec![dc1(2), dc1(3)]));
        let g2 = parse_group_value(&m.map.get(&m.keys.group_key(dc1(2))).await.unwrap().unwrap()).unwrap();
        let g3 = parse_group_value(&m.map.get(&m.keys.group_key(dc1(3))).await.unwrap().unwrap()).unwrap();
        assert_eq!(g2.voters[0], NodeId(4), "engine 4 had no voter");
        assert_ne!(g2.voters, g3.voters, "slots counted between groups");
        // Engine 4 has no way to S3: another tells the free id.
        m.cluster.gone = vec![NodeId(4)];
        assert!(create_groups(&m, &view, 1, deadline).await.unwrap_err().contains("meanwhile"), "an id was found");
        m.cluster.gone = (1..=4).map(NodeId).collect();
        let e = create_groups(&m, &view, 1, deadline).await.unwrap_err();
        assert!(e.contains("no free group id") && e.matches("no helper registered").count() == FREE_ID_TRIES, "{e}");
        m.cluster.gone.clear();
        // Ids recorded meanwhile are refused, not overwritten.
        assert!(create_groups(&m, &view, 1, deadline).await.unwrap_err().contains("meanwhile"));
        let mut small = view.clone();
        small.helpers.retain(|n, _| n.0 <= 2);
        assert!(create_groups(&m, &small, 1, deadline).await.is_err(), "fewer than 3 engines");
        // Nor on engines whose disk is filling up.
        let mut full = view.clone();
        full.space = view.helpers.keys().skip(2).map(|n| (*n, plinth_directory::view::SPACE_LOW.to_string())).collect();
        assert!(create_groups(&m, &full, 1, deadline).await.unwrap_err().contains("room"));
    }

    /// New groups take ids from their DC's range only, after the highest
    /// there; a group of another DC's range in this DC's etcd is refused.
    #[tokio::test]
    async fn create_groups_takes_ids_from_its_dc_range() {
        let dc2 = |n| GroupId::in_dc(DcId(2), n).unwrap();
        let mut view = view_for(&FakeCluster::default());
        runs(&mut view, Voters::ONE);
        view.map.clear();
        let m = Mover { cluster: FakeCluster::default(), map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(2), step_timeout: Duration::from_secs(1) };
        let deadline = Instant::now() + Duration::from_secs(1);
        assert_eq!(create_groups(&m, &view, 2, deadline).await, Ok(vec![dc2(1), dc2(2)]));
        view.groups.insert(dc2(7), GroupMembers { voters: vec![NodeId(1)], learners: vec![], restored: None });
        assert_eq!(create_groups(&m, &view, 1, deadline).await, Ok(vec![dc2(8)]));
        for foreign in [dc1(3), GroupId::in_dc(DcId(3), 1).unwrap()] {
            let mut bad = view.clone();
            bad.groups.insert(foreign, GroupMembers { voters: vec![NodeId(1)], learners: vec![], restored: None });
            let e = create_groups(&m, &bad, 1, deadline).await.unwrap_err();
            assert!(e.contains(&format!("group {} is not in DC 2's range", foreign.0)), "{e}");
        }
        let mut full = view.clone();
        full.groups.insert(dc2(GroupId::IN_DC_MAX), GroupMembers { voters: vec![NodeId(1)], learners: vec![], restored: None });
        assert_eq!(create_groups(&m, &full, 1, deadline).await, Err("DC 2's group ids are exhausted".into()));
    }

    /// The stores have objects of groups etcd does not know, from before it
    /// lost its data: no new group gets an id of theirs.
    #[tokio::test]
    async fn create_groups_gives_out_no_id_with_objects_in_the_stores() {
        let mut view = view_for(&FakeCluster::default());
        runs(&mut view, Voters::ONE);
        let c = FakeCluster { last_stored: Some(dc1(40)), ..FakeCluster::default() };
        let mut m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
        assert_eq!(create_groups(&m, &view, 2, deadline_in(1)).await, Ok(vec![dc1(41), dc1(42)]));
        // A store that cannot tell may have some.
        m.cluster.gone = view.peers.keys().copied().collect();
        assert!(create_groups(&m, &view, 1, deadline_in(1)).await.is_err());
        assert_eq!(m.map.get_prefix(m.keys.groups_prefix()).await.unwrap().len(), 2);
    }

    /// An engine runs a group etcd does not know: etcd is older than the
    /// engines, and what it calls a free id may be in use.
    #[tokio::test]
    async fn create_groups_refuses_an_etcd_older_than_the_engines() {
        let mut c = fake();
        c.voters.insert(dc1(2), vec![]);
        c.statuses.insert(NodeId(3), vec![status(101, Role::Leader, 1, 100)]);
        let view = view_for(&fake());
        let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
        let e = create_groups(&m, &view, 1, deadline_in(1)).await.unwrap_err();
        assert!(e.contains(&format!("group {}", dc1(101).0)) && e.contains("engine 3"), "{e}");
        assert!(m.map.get_prefix("").await.unwrap().is_empty() && m.cluster.steps().is_empty());
    }

    /// Of engines that run `voters = 1` each new group gets one voter, the engine with the
    /// fewest slots: groups spread evenly, also with fewer engines than a
    /// 3-voter group needs, and every engine on one host.
    #[tokio::test]
    async fn one_voter_groups_place_one_voter_each_evenly() {
        let mut view = ClusterView::default();
        view.groups.insert(dc1(1), GroupMembers { voters: vec![NodeId(1)], learners: vec![], restored: None });
        for n in 1..=2 {
            view.peers.insert(NodeId(n), format!("devbox:{n}"));
            view.helpers.insert(NodeId(n), format!("devbox:{}", 100 + n));
        }
        runs(&mut view, Voters::ONE);
        let m = Mover { cluster: FakeCluster::default(), map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
        let deadline = Instant::now() + Duration::from_secs(1);
        assert_eq!(create_groups(&m, &view, 3, deadline).await, Ok(vec![dc1(2), dc1(3), dc1(4)]));
        let mut per_engine: BTreeMap<NodeId, usize> = BTreeMap::from([(NodeId(1), 1)]);
        for g in 2..=4 {
            let members = parse_group_value(&m.map.get(&m.keys.group_key(dc1(g))).await.unwrap().unwrap()).unwrap();
            assert_eq!(members.voters.len(), 1, "group {g}: {members:?}");
            assert!(members.learners.is_empty());
            *per_engine.entry(members.voters[0]).or_insert(0) += 1;
        }
        assert_eq!(per_engine, BTreeMap::from([(NodeId(1), 2), (NodeId(2), 2)]), "even over the engines");
        let creates: Vec<Admin> = m.cluster.steps().into_iter().filter(|a| matches!(a, Admin::CreateGroup { .. })).collect();
        assert!(creates.iter().all(|a| matches!(a, Admin::CreateGroup { voters, learners, .. } if voters.len() == 1 && learners.is_empty())), "{creates:?}");
        assert_eq!(creates.len(), 3, "each group started on its one voter");
    }

    /// A new group is as the engines run them. Where they differ, none told
    /// yet, or their groups have more voters than they run with, none is made.
    #[tokio::test]
    async fn a_new_group_has_the_voters_its_engines_run_with() {
        let mut c = fake();
        c.voters.insert(dc1(2), vec![]);
        let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
        let mut view = view_for(&fake());
        let refused = async |view: &ClusterView, why: &str| {
            let e = create_groups(&m, view, 1, deadline_in(1)).await.unwrap_err();
            assert!(e.contains(why), "{e}");
        };
        runs(&mut view, Voters::ONE);
        refused(&view, "has 3 voters, and the engines run voters = 1").await;
        view.runs_with.clear();
        refused(&view, "no engine has told").await;
        // A group from when there was one server.
        view.groups.insert(dc1(1), GroupMembers { voters: vec![NodeId(1)], learners: vec![], restored: None });
        runs(&mut view, Voters::THREE);
        view.runs_with.insert(NodeId(1), Voters::ONE);
        refused(&view, "set voters = 3 on every engine and restart one after the other").await;
        let mut few = view.clone();
        few.helpers.retain(|n, _| n.0 == 2);
        refused(&few, "fewer than 3 servers").await;
        assert!(m.map.get_prefix("").await.unwrap().is_empty() && m.cluster.steps().is_empty(), "nothing recorded or started");
        runs(&mut view, Voters::THREE);
        assert_eq!(create_groups(&m, &view, 1, deadline_in(1)).await, Ok(vec![dc1(2)]));
        let made = parse_group_value(&m.map.get(&m.keys.group_key(dc1(2))).await.unwrap().unwrap()).unwrap();
        assert_eq!(made.voters.len(), 3);
    }

    #[tokio::test]
    async fn driver_takes_the_lock_and_transfers() {
        let mut c = fake();
        for g in 2..=3 {
            c.voters.insert(dc1(g), vec![NodeId(1), NodeId(2), NodeId(3)]);
            lock(&c.leader).insert(dc1(g), NodeId(1));
        }
        // Node 1 leads all three groups.
        for n in 1..=3 {
            let role = if n == 1 { Role::Leader } else { Role::Keeper };
            c.statuses.insert(NodeId(n), (1..=3).map(|g| status(g, role, 1, 100)).collect());
        }
        let mut view = view_for(&c);
        view.helpers.insert(NodeId(7), "h7:2".into());
        let (_tx, rx) = plinth_directory::static_view(view);
        let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
        let mut d = Driver::new(m, rx.clone(), NodeId(7), cfg());
        assert_eq!(d.round(1_000).await, Ok(vec![]), "takeover: waits one transfer gap");
        let mut d = Driver { wait_on_takeover: false, clock: || 1_000, ..d };
        d.held = false;
        let log = d.round(1_000).await.unwrap();
        assert_eq!(log.len(), 2, "{log:?}");
        let steps = d.mover.cluster.steps();
        assert!(steps.contains(&Admin::TransferLeader { group: dc1(1), to: NodeId(2) }), "{steps:?}");
        assert_eq!(d.mover.map.get(d.mover.keys.planner_lock()).await.unwrap(), Some("7 4".into()), "taken twice, renewed twice");
        // Another planner waits while the lock is held.
        let other = Mover { cluster: fake(), map: d.mover.map, keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
        let mut d2 = Driver::new(other, rx, NodeId(8), cfg());
        assert_eq!(d2.round(2_000).await, Ok(vec![]));
        assert_eq!(d2.round(1_999 + cfg().lock_ttl_ms).await, Ok(vec![]));
        assert!(d2.mover.cluster.steps().is_empty() && !d2.held);
        // It is taken over once it stayed the same for long.
        d2.round(2_000 + cfg().lock_ttl_ms).await.unwrap();
        assert!(d2.held);
        d2.release_lock().await.unwrap();
        assert_eq!(d2.mover.map.get(d2.mover.keys.planner_lock()).await.unwrap(), Some(String::new()));
    }

    /// A move whose last steps fail stays recorded, its vshard served by
    /// nobody: the planner that ran it finishes it once the group answers,
    /// still under the same lock. A move it did not run is left alone.
    #[tokio::test]
    async fn the_planner_finishes_its_own_failed_move() {
        let mut c = fake();
        c.voters.insert(dc1(2), vec![NodeId(1), NodeId(2), NodeId(3)]);
        lock(&c.leader).insert(dc1(2), NodeId(1));
        let full = GroupStatus { state_bytes: 2 << 20, ..status(1, Role::Leader, 1, 100) };
        c.statuses.insert(NodeId(1), vec![full, status(2, Role::Leader, 1, 100)]);
        let unit = MoveUnit::VShard(VShardId(1));
        let activate = Admin::Activate { group: dc1(2), unit, epoch: 2 };
        lock(&c.refuse).push(activate.clone());
        let mut view = view_for(&c);
        view.map.insert(VShardId(3), (dc1(2), MapEpoch(1)));
        let (_tx, rx) = plinth_directory::static_view(view);
        let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::ZERO };
        record_groups(&m, &rx.borrow());
        put_map(&m, &[(1, 1, 1), (2, 1, 1), (3, 2, 1), (9, 1, 1)]).await;
        let cfg = PlannerConfig { max_group_state_mib: 1, transfers_per_round: 0, ..cfg() };
        let mut d = Driver { wait_on_takeover: false, clock: || 100_000, ..Driver::new(m, rx, NodeId(7), cfg) };
        let log = d.round(100_000).await.unwrap();
        assert!(log.len() == 1 && log[0].starts_with("Move") && log[0].contains("failed"), "{log:?}");
        assert_eq!(d.mover.read_map(VShardId(1)).await, Ok(Some((dc1(2), MapEpoch(2)))), "swapped: only group 2 may serve it now");
        // An operator moves another vshard beside the planner.
        let theirs = MoveIntent { unit: MoveUnit::VShard(VShardId(9)), from: dc1(1), to: dc1(2), epoch: 1, dcs: None, dir: String::new(), object: None };
        d.mover.map.put(&d.mover.keys.move_key(theirs.unit), &intent_value(&theirs)).await.unwrap();
        let ours = d.mover.keys.move_key(unit);
        d.round(110_000).await.unwrap();
        assert!(d.mover.map.get(&ours).await.unwrap().is_some(), "group 2 still refuses");
        lock(&d.mover.cluster.refuse).clear();
        d.round(120_000).await.unwrap();
        let steps = d.mover.cluster.steps();
        assert!(steps.ends_with(&[activate, Admin::Kept { group: dc1(2), unit, epoch: 2 }, Admin::Release { group: dc1(1), unit, home: DcId(1), epoch: 2 }]), "vshard 1 is served by nobody: {steps:?}");
        assert_eq!(d.mover.map.get(&ours).await.unwrap(), None, "finished");
        assert_eq!(d.mover.read_map(VShardId(9)).await, Ok(Some((dc1(1), MapEpoch(1)))), "the operator's move goes on");
    }

    /// A store is away, so no new group can be made, or a vshard cannot be
    /// exported. The next round is for the others: such a thing may last.
    #[tokio::test]
    async fn a_move_that_fails_gives_the_others_a_turn() {
        let kib = |g: u64, kib: u64| GroupStatus { state_bytes: kib << 10, ..status(g, Role::Leader, 1, 100) };
        let export = Admin::ExportLive { group: dc1(1), unit: MoveUnit::VShard(VShardId(1)), epoch: 2, base: None };
        for (backup_away, first) in [(true, "Split"), (false, "Move")] {
            let mut c = FakeCluster { backup_away, ..fake() };
            for g in 2..=3 {
                c.voters.insert(dc1(g), vec![NodeId(1), NodeId(2), NodeId(3)]);
                lock(&c.leader).insert(dc1(g), NodeId(1));
            }
            // Group 1 has two vshards, for which there is room nowhere, or
            // for one of them in group 3; group 2 has small ones.
            let one = if backup_away { 4_000 } else { 1_400 };
            c.statuses.insert(NodeId(1), vec![kib(1, one), kib(2, 1_100), kib(3, 100)]);
            lock(&c.refuse).push(export.clone());
            let mut view = view_for(&c);
            view.map.extend((10..20).map(|v| (VShardId(v), (dc1(2), MapEpoch(1)))).chain([(VShardId(30), (dc1(3), MapEpoch(1)))]));
            let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::ZERO };
            record_groups(&m, &view);
            for (v, (g, e)) in &view.map {
                m.map.put(&m.keys.map_key(*v), &map_value(*g, *e)).await.unwrap();
            }
            let (_tx, rx) = plinth_directory::static_view(view);
            let cfg = PlannerConfig { max_group_state_mib: 1, transfers_per_round: 0, ..cfg() };
            let mut d = Driver { wait_on_takeover: false, clock: || 100_000, ..Driver::new(m, rx, NodeId(7), cfg) };
            let mut log = Vec::new();
            for now in [100_000, 110_000, 120_000] {
                log.extend(d.round(now).await.unwrap());
            }
            let of_one = |l: &String| l.starts_with(&format!("{first} {{ vshard: VShardId(1)"));
            assert!(log.len() == 3 && of_one(&log[0]) && !log[0].contains("Moved"), "{log:#?}");
            assert!(log[1].starts_with("Move { vshard: VShardId(10)") && log[1].contains("Moved") && of_one(&log[2]), "{log:#?}");
        }
    }

    /// An operator's tool was stopped in the middle of a move: nobody serves
    /// the vshard. The planner ends the move once it got no further for the time
    /// the lock allows a silent planner, counted anew whenever it did.
    #[tokio::test]
    async fn the_planner_ends_a_move_whose_mover_is_gone() {
        const V: VShardId = VShardId(9);
        let mut c = fake();
        c.voters.insert(dc1(2), vec![NodeId(1), NodeId(2), NodeId(3)]);
        lock(&c.leader).insert(dc1(2), NodeId(2));
        let mut view = view_for(&c);
        c.statuses.extend(view.helpers.keys().map(|n| (*n, vec![])));
        view.map.insert(V, (dc1(1), MapEpoch(4)));
        let (tx, rx) = tokio::sync::watch::channel(Arc::new(view.clone()));
        let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::ZERO };
        put_map(&m, &[(V.0, 1, 4)]).await;
        let mut d = Driver { clock: || 0, ..Driver::new(m, rx, NodeId(7), cfg()) };
        d.round(0).await.unwrap();
        let unit = MoveUnit::VShard(V);
        let key = d.mover.keys.move_key(unit);
        let theirs = |epoch| MoveIntent { unit, from: dc1(1), to: dc1(2), epoch, dcs: None, dir: String::new(), object: None };
        let limit = cfg().lock_ttl_ms;
        d.mover.map.put(&key, &intent_value(&theirs(3))).await.unwrap();
        d.round(1_000).await.unwrap();
        // Another move of it, and then the map changed.
        d.mover.map.put(&key, &intent_value(&theirs(4))).await.unwrap();
        d.round(limit).await.unwrap();
        view.map.insert(V, (dc1(1), MapEpoch(5)));
        tx.send(Arc::new(view)).unwrap();
        put_map(&d.mover, &[(V.0, 1, 5)]).await;
        d.round(limit + 2_000).await.unwrap();
        let log = d.round(2 * limit + 1_999).await.unwrap();
        assert!(!log.iter().any(|l| l.contains("vshard 9")) && d.mover.cluster.steps().is_empty(), "{log:?}");
        let log = d.round(2 * limit + 2_000).await.unwrap();
        assert!(log.iter().any(|l| l.starts_with("the move of vshard 9")), "{log:?}");
        let log = d.round(2 * limit + 3_000).await.unwrap();
        assert!(log.iter().any(|l| l.starts_with("recovered vshard 9: Ok(Aborted")), "{log:?}");
        assert_eq!(d.mover.cluster.steps(), vec![Admin::Unfreeze { group: dc1(1), unit, epoch: 5 }, Admin::DropImport { group: dc1(2), unit, epoch: 5 }]);
        assert_eq!(d.mover.map.get(&key).await.unwrap(), None);
    }

    /// What a previous planner left and the takeover could not finish is
    /// tried every round, each step once: a group that does not answer
    /// never holds up a round for the step timeout.
    #[tokio::test]
    async fn a_move_left_by_the_last_planner_is_tried_every_round() {
        let mut c = fake();
        c.voters.insert(dc1(2), vec![NodeId(1), NodeId(2), NodeId(3)]);
        lock(&c.leader).insert(dc1(2), NodeId(2));
        let unit = MoveUnit::VShard(VShardId(1));
        let unfreeze = Admin::Unfreeze { group: dc1(1), unit, epoch: 2 };
        lock(&c.refuse).push(unfreeze.clone());
        let (_tx, rx) = plinth_directory::static_view(view_for(&c));
        let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(4) };
        put_map(&m, &[(1, 1, 1)]).await;
        let left = MoveIntent { unit, from: dc1(1), to: dc1(2), epoch: 1, dcs: None, dir: String::new(), object: None };
        m.map.put(&m.keys.move_key(unit), &intent_value(&left)).await.unwrap();
        let mut d = Driver::new(m, rx, NodeId(7), cfg());
        // etcd is away: the takeover is not done, the next round is one.
        d.mover.map.set_down(true);
        assert!(d.round(1_000).await.is_err());
        d.mover.map.set_down(false);
        let started = Instant::now();
        d.round(2_000).await.unwrap();
        d.round(3_000).await.unwrap();
        assert!(started.elapsed() < Duration::from_secs(4), "a round waited out a step");
        assert!(d.mover.cluster.steps().is_empty(), "refused");
        lock(&d.mover.cluster.refuse).clear();
        d.round(4_000).await.unwrap();
        assert_eq!(d.mover.cluster.steps(), vec![unfreeze, Admin::DropImport { group: dc1(2), unit, epoch: 2 }]);
        assert_eq!(d.mover.map.get(&d.mover.keys.move_key(unit)).await.unwrap(), None, "finished");
    }

    const GONE: LeftKey = LeftKey { key: Key::new(0, 42), dc: DcId(2), epoch: plinth_core::DirEpoch(4) };

    /// A driver whose etcd notes that key [`GONE`] of group 1 left the DC.
    async fn with_a_key_gone(c: FakeCluster) -> (watch::Sender<Arc<ClusterView>>, Driver<FakeCluster, MemCoord>) {
        let mut view = view_for(&c);
        view.map.insert(GONE.key.vshard(), (dc1(1), MapEpoch(1)));
        let (tx, rx) = plinth_directory::static_view(view);
        let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
        m.map.put(&m.keys.left_key(GONE.key), &left_value(&GONE)).await.unwrap();
        (tx, Driver { clock: || 1_000, ..Driver::new(m, rx, NodeId(7), cfg()) })
    }

    async fn noted(d: &Driver<FakeCluster, MemCoord>) -> bool {
        !left_keys(&d.mover.map, &d.mover.keys).await.unwrap().is_empty()
    }

    /// One round with `group`'s log reaching from `first` to `end`.
    async fn round_at(d: &mut Driver<FakeCluster, MemCoord>, group: u64, first: u64, end: u64) -> Vec<String> {
        for (n, role) in [(1, Role::Leader), (2, Role::Keeper), (3, Role::Keeper)] {
            d.mover.cluster.statuses.insert(NodeId(n), vec![GroupStatus { first_index: LogIndex(first), ..status(group, role, 1, end) }]);
        }
        d.round(1_000).await.unwrap()
    }

    fn let_go(group: u64) -> Vec<Admin> {
        let (group, unit, epoch) = (dc1(group), MoveUnit::Key(GONE.key), 4);
        vec![Admin::Freeze { group, unit, epoch }, Admin::Release { group, unit, home: DcId(2), epoch }]
    }

    /// A group restored from an older copy lets a key go whose home left the
    /// DC. That is noted until a stored snapshot is from after it, whichever
    /// group has the key's vshard by then.
    #[tokio::test]
    async fn a_key_that_left_is_let_go_again_until_no_older_copy_can_come_back() {
        let mut c = fake();
        c.voters.insert(dc1(2), vec![NodeId(1), NodeId(2), NodeId(3)]);
        lock(&c.leader).insert(dc1(2), NodeId(1));
        let (tx, mut d) = with_a_key_gone(c).await;
        let intent = MoveIntent { unit: MoveUnit::Key(GONE.key), from: dc1(1), to: GroupId(9), epoch: 3, dcs: Some((DcId(1), DcId(2))), dir: "app".into(), object: None };
        let record = d.mover.keys.move_key(intent.unit);
        d.mover.map.put(&record, &intent_value(&intent)).await.unwrap();
        round_at(&mut d, 1, 1, 100).await;
        assert!(d.mover.cluster.steps().is_empty(), "its mover is not done with it");
        d.mover.map.delete(&record).await.unwrap();

        let log = round_at(&mut d, 1, 1, 100).await;
        assert_eq!(d.mover.cluster.steps(), let_go(1));
        assert!(log.iter().any(|l| l.starts_with("u42 left for DC 2")), "{log:?}");
        // Known to be gone at 120: a snapshot up to there has it.
        for (first, end) in [(110, 120), (120, 130)] {
            round_at(&mut d, 1, first, end).await;
            assert!(noted(&d).await, "the log still begins at {first}");
        }
        // The vshard goes to another group, whose snapshots do not have it yet.
        tx.send_modify(|v| {
            Arc::make_mut(v).map.insert(GONE.key.vshard(), (dc1(2), MapEpoch(2)));
        });
        round_at(&mut d, 2, 121, 150).await;
        round_at(&mut d, 2, 121, 150).await;
        assert_eq!(d.mover.cluster.steps(), [let_go(1), let_go(2)].concat(), "asked once each");
        assert!(noted(&d).await);
        round_at(&mut d, 2, 151, 160).await;
        assert!(!noted(&d).await);
        round_at(&mut d, 2, 151, 160).await;
        assert!(d.left.is_empty());
    }

    /// In a DC where no planner runs, its first helper sees to the notes: they
    /// would pile up for ever.
    #[tokio::test]
    async fn without_a_planner_the_first_helper_drops_the_notes() {
        let (tx, mut d) = with_a_key_gone(fake()).await;
        let status_at = |first, end| vec![GroupStatus { first_index: LogIndex(first), ..status(1, Role::Leader, 1, end) }];
        d.mover.cluster.statuses.insert(NodeId(1), status_at(1, 100));
        d.notes_round(1_000).await.unwrap();
        assert!(lock(&d.mover.cluster.asked).is_empty() && d.left.is_empty(), "engine 1's helper is before it");
        d.me = NodeId(1);
        // A planner that is at work: its lock moves on.
        for n in 1..3 {
            d.mover.map.put(d.mover.keys.planner_lock(), &format!("2 {n}")).await.unwrap();
            d.notes_round(1_000).await.unwrap();
        }
        assert!(d.mover.cluster.steps().is_empty());
        // It is gone.
        d.notes_round(1_000).await.unwrap();
        assert_eq!(d.mover.cluster.steps(), let_go(1));
        d.notes_round(1_000).await.unwrap();
        assert!(noted(&d).await, "an older copy may still come back");
        d.mover.cluster.statuses.insert(NodeId(1), status_at(101, 130));
        d.notes_round(1_000).await.unwrap();
        assert!(!noted(&d).await);
        // Nothing is noted: no engine is asked.
        lock(&d.mover.cluster.asked).clear();
        d.notes_round(1_000).await.unwrap();
        assert!(lock(&d.mover.cluster.asked).is_empty());
        // Another helper is the first now: what this one knew grows old.
        d.mover.map.put(&d.mover.keys.left_key(GONE.key), &left_value(&GONE)).await.unwrap();
        d.notes_round(1_000).await.unwrap();
        assert_eq!(d.left.len(), 1);
        tx.send_modify(|v| {
            Arc::make_mut(v).helpers.insert(NodeId(0), "h0:2".into());
        });
        d.notes_round(1_000).await.unwrap();
        assert!(d.left.is_empty());
        assert!(noted(&d).await);
    }

    /// The round of a helper without a planner fails after it let a key go: that
    /// is told all the same.
    #[tokio::test]
    async fn a_round_for_the_notes_tells_what_it_did_before_it_failed() {
        let (tx, mut d) = with_a_key_gone(fake()).await;
        d.me = NodeId(1);
        let log_from = |first, end| vec![GroupStatus { first_index: LogIndex(first), ..status(1, Role::Leader, 1, end) }];
        d.mover.cluster.statuses.insert(NodeId(1), log_from(1, 100));
        d.notes_round(1_000).await.unwrap();
        d.notes_round(1_000).await.unwrap();
        // The note of the first key can go now, and there is one of another.
        let other = LeftKey { key: Key::new(0, 41), ..GONE };
        tx.send_modify(|v| Arc::make_mut(v).map.extend([(other.key.vshard(), (dc1(1), MapEpoch(1)))]));
        d.mover.map.put(&d.mover.keys.left_key(other.key), &left_value(&other)).await.unwrap();
        d.mover.cluster.statuses.insert(NodeId(1), log_from(101, 130));
        d.mover.map.lose_answers(&d.mover.keys.left_key(GONE.key), "");
        let lines = d.notes_round(1_000).await.unwrap();
        assert!(matches!(&lines[..], [did, failed] if did.starts_with("u41 left for DC 2") && failed.contains("answer lost")), "{lines:?}");
    }

    /// A key its group let go already gets no second `Release`, one that came
    /// home again is noted no more, and one its group cannot let go now is
    /// tried again.
    #[tokio::test]
    async fn what_a_group_says_of_a_key_that_left() {
        let freeze = let_go(1).remove(0);
        for (says, noted_after) in [("WrongDc", true), ("Invalid(\"stale freeze: the unit has the move's epoch already\")", false), ("not leader", true)] {
            let mut c = fake();
            c.says.push((freeze.clone(), says.into()));
            let (_tx, mut d) = with_a_key_gone(c).await;
            let log = round_at(&mut d, 1, 1, 100).await;
            assert_eq!((d.mover.cluster.steps(), noted(&d).await), (vec![], noted_after), "{says}");
            let retried = says == "not leader";
            assert_eq!(log.iter().any(|l| l.contains("did not let it go yet")), retried, "{log:?}");
            d.mover.cluster.says.clear();
            round_at(&mut d, 1, 1, 100).await;
            assert_eq!(d.mover.cluster.steps(), if retried { let_go(1) } else { vec![] }, "{says}");
        }
    }

    /// When a group holds an orphaned `Inactive` key import (from an aborted
    /// home move that skipped `DropImport` while the target had no helper),
    /// `settle_left` sees `"cannot be frozen"` and drops the import.
    #[tokio::test]
    async fn settle_left_drops_orphaned_inactive_key_import() {
        let freeze = let_go(1).remove(0);
        let mut c = fake();
        c.says.push((freeze, "Invalid(\"an imported key cannot be frozen\")".into()));
        let (_tx, mut d) = with_a_key_gone(c).await;
        let log = round_at(&mut d, 1, 1, 100).await;
        assert_eq!(d.mover.cluster.steps(), vec![Admin::DropImport { group: dc1(1), unit: MoveUnit::Key(GONE.key), epoch: 4 }]);
        assert!(!log.iter().any(|l| l.contains("did not let it go yet")), "{log:?}");
        assert!(noted(&d).await, "note stays until log trims past DropImport");
    }

    /// A concurrent home move can record its intent and import the key as
    /// `Inactive` after `settle_left` read `intents()` (or while `Freeze` is
    /// in flight). `let_go` must re-check etcd and skip `DropImport` whenever
    /// a move of the key is open or the `left/<key>` note has changed.
    #[tokio::test]
    async fn let_go_skips_drop_import_when_move_is_open_or_note_changed() {
        let freeze = let_go(1).remove(0);
        // Case 1: a live home move intent is recorded in etcd.
        let mut c = fake();
        c.says.push((freeze.clone(), "Invalid(\"an imported key cannot be frozen\")".into()));
        let (_tx, d) = with_a_key_gone(c).await;
        let open = MoveIntent { unit: MoveUnit::Key(GONE.key), from: GroupId(9), to: dc1(1), epoch: 4, dcs: Some((DcId(2), DcId(1))), dir: "app".into(), object: None };
        d.mover.map.put(&d.mover.keys.move_key(open.unit), &intent_value(&open)).await.unwrap();
        let mut log = Vec::new();
        assert!(d.let_go(&GONE, dc1(1), &mut log).await.is_err(), "open move must block DropImport");
        assert!(d.mover.cluster.steps().is_empty(), "must not drop a live move's import: {:?}", d.mover.cluster.steps());

        // Case 2: the `left/<key>` note was already deleted or superseded.
        let mut c = fake();
        c.says.push((freeze, "Invalid(\"an imported key cannot be frozen\")".into()));
        let (_tx, d) = with_a_key_gone(c).await;
        d.mover.map.delete(&d.mover.keys.left_key(GONE.key)).await.unwrap();
        let mut log = Vec::new();
        assert!(d.let_go(&GONE, dc1(1), &mut log).await.is_err(), "stale note must block DropImport");
        assert!(d.mover.cluster.steps().is_empty(), "must not drop import for a superseded note: {:?}", d.mover.cluster.steps());
    }

    /// A concurrent return home move may record its intent in etcd while
    /// `Driver::let_go`'s `Admin::Freeze` is in flight (after the pre-`Freeze`
    /// check). Even if `Freeze` returns `SERVED_AGAIN` (`"stale freeze"`) or
    /// `"cannot be frozen"`, `let_go` must re-check `move_key` and return `Err`
    /// so `settle_left` keeps `left/<key>` while the return move is still open.
    #[tokio::test]
    async fn let_go_keeps_left_note_when_move_starts_while_freeze_is_in_flight() {
        struct RacingCluster {
            inner: FakeCluster,
            map: Arc<MemCoord>,
            move_key: String,
            move_val: String,
        }
        impl Cluster for RacingCluster {
            async fn step_on(&self, node: NodeId, admin: Admin) -> Result<(), String> {
                if matches!(admin, Admin::Freeze { .. }) {
                    self.map.seed(&self.move_key, &self.move_val);
                }
                self.inner.step_on(node, admin).await
            }
            async fn export_on(&self, node: NodeId, step: Admin, key: String) -> Result<plinth_core::cmd::ObjectRef, String> {
                self.inner.export_on(node, step, key).await
            }
            async fn restore_base_on(&self, node: NodeId, from: GroupId, to: GroupId, replaces: Option<GroupId>) -> Result<crate::proto::SnapEnd, String> {
                self.inner.restore_base_on(node, from, to, replaces).await
            }
            async fn free_group_on(&self, node: NodeId, ask: FreeId) -> Result<GroupId, String> {
                self.inner.free_group_on(node, ask).await
            }
            async fn status_of(&self, node: NodeId) -> Result<Vec<GroupStatus>, String> {
                self.inner.status_of(node).await
            }
            fn voters(&self, group: GroupId) -> Vec<NodeId> {
                self.inner.voters(group)
            }
            fn restored_as(&self, group: GroupId) -> GroupId {
                self.inner.restored_as(group)
            }
            fn nodes(&self) -> Vec<NodeId> {
                self.inner.nodes()
            }
        }

        let freeze = let_go(1).remove(0);
        for says in [
            "Invalid(\"stale freeze: the unit has the move's epoch already\")",
            "Invalid(\"an imported key cannot be frozen\")",
        ] {
            let mut inner = fake();
            inner.says.push((freeze.clone(), says.into()));
            for (n, role) in [(1, Role::Leader), (2, Role::Keeper), (3, Role::Keeper)] {
                inner.statuses.insert(NodeId(n), vec![GroupStatus { first_index: LogIndex(1), ..status(1, role, 1, 100) }]);
            }
            let mut view = view_for(&inner);
            view.map.insert(GONE.key.vshard(), (dc1(1), MapEpoch(1)));
            let (_tx, rx) = plinth_directory::static_view(view);
            let keys = EtcdKeys::default();
            let map = Arc::new(MemCoord::new());
            map.put(&keys.left_key(GONE.key), &left_value(&GONE)).await.unwrap();
            let open = MoveIntent { unit: MoveUnit::Key(GONE.key), from: GroupId(9), to: dc1(1), epoch: 4, dcs: Some((DcId(2), DcId(1))), dir: "app".into(), object: None };
            let cluster = RacingCluster { inner, map: map.clone(), move_key: keys.move_key(open.unit), move_val: intent_value(&open) };
            let m = Mover { cluster, map: map.clone(), keys: keys.clone(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
            let mut d = Driver { clock: || 1_000, ..Driver::new(m, rx, NodeId(7), cfg()) };

            let log = d.round(1_000).await.unwrap();
            assert!(log.iter().any(|l| l.contains("did not let it go yet")), "{says}: {log:?}");
            assert!(d.mover.cluster.inner.steps().is_empty(), "{says}: {:?}", d.mover.cluster.inner.steps());
            assert_eq!(left_keys(&map, &keys).await.unwrap(), vec![GONE], "{says}: left/<key> must stay while return move is open");
        }
    }

    /// A group restored from an older copy has a vshard that went to another
    /// group since. That copy is the last one if the other group loses its
    /// engine: it stays until that group has the vshard for good.
    #[tokio::test]
    async fn a_restored_group_lets_a_vshard_go_once_its_new_group_cannot_lose_it() {
        const V: VShardId = VShardId(4);
        let unit = MoveUnit::VShard(V);
        let mut c = fake();
        c.voters.insert(dc1(2), vec![NodeId(1), NodeId(2), NodeId(3)]);
        lock(&c.leader).insert(dc1(2), NodeId(2));
        let has_it = |g: u64| GroupStatus { strays: vec![V], ..status(g, Role::Leader, 1, 100) };
        c.statuses.insert(NodeId(1), vec![has_it(1)]);
        let kept = Admin::Kept { group: dc1(2), unit, epoch: 7 };
        let steps = [
            Admin::DropImport { group: dc1(1), unit, epoch: 7 },
            Admin::Freeze { group: dc1(1), unit, epoch: 7 },
            Admin::Release { group: dc1(1), unit, home: DcId(1), epoch: 7 },
        ];
        c.says.push((steps[0].clone(), "Invalid(\"only an inactive import is dropped\")".into()));
        lock(&c.refuse).push(kept.clone());
        let (_tx, rx) = plinth_directory::static_view(view_for(&c));
        let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(4) };
        put_map(&m, &[(V.0, 2, 7)]).await;
        let mut d = Driver { clock: || 1_000, ..Driver::new(m, rx, NodeId(7), cfg()) };
        let log = d.round(1_000).await.unwrap();
        assert!(d.mover.cluster.steps().is_empty(), "its only sure copy");
        assert!(log.iter().any(|l| l.contains("keeps v4 for now")), "{log:?}");
        lock(&d.mover.cluster.refuse).clear();

        // A move of it is recorded: its mover ends that first.
        let open = MoveIntent { unit, from: dc1(2), to: dc1(1), epoch: 7, dcs: None, dir: String::new(), object: None };
        d.unfinished.clear();
        d.mover.map.put(&d.mover.keys.move_key(unit), &intent_value(&open)).await.unwrap();
        d.round(1_000).await.unwrap();
        assert!(d.mover.cluster.steps().is_empty());
        d.mover.map.delete(&d.mover.keys.move_key(unit)).await.unwrap();

        let log = d.round(1_000).await.unwrap();
        assert_eq!(d.mover.cluster.steps(), [std::slice::from_ref(&kept), &steps[1..]].concat());
        assert!(log.iter().any(|l| l.contains("let v4 go")), "{log:?}");
        // The group asked is the one the map names now: it has none too many.
        put_map(&d.mover, &[(V.0, 1, 8)]).await;
        d.round(1_000).await.unwrap();
        assert_eq!(d.mover.cluster.steps().len(), 3);
    }

    /// A move brings such a vshard back to the restored group, which still has
    /// the old copy and takes no import. The move ends first, then the copy goes.
    #[tokio::test]
    async fn a_move_into_a_group_with_a_stray_ends_and_the_stray_goes() {
        const V: VShardId = VShardId(4);
        let unit = MoveUnit::VShard(V);
        let mut c = fake();
        c.voters.insert(dc1(2), vec![NodeId(1), NodeId(2), NodeId(3)]);
        lock(&c.leader).insert(dc1(2), NodeId(2));
        c.statuses.insert(NodeId(1), vec![GroupStatus { strays: vec![V], ..status(1, Role::Leader, 1, 100) }]);
        c.says.push((Admin::DropImport { group: dc1(1), unit, epoch: 8 }, "Invalid(\"only an inactive import is dropped\")".into()));
        let (_tx, rx) = plinth_directory::static_view(view_for(&c));
        let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(4) };
        put_map(&m, &[(V.0, 2, 7)]).await;
        let open = MoveIntent { unit, from: dc1(2), to: dc1(1), epoch: 7, dcs: None, dir: String::new(), object: None };
        m.map.put(&m.keys.move_key(unit), &intent_value(&open)).await.unwrap();
        let mut d = Driver { clock: || 1_000, ..Driver::new(m, rx, NodeId(7), cfg()) };
        let log = d.round(1_000).await.unwrap();
        assert_eq!(d.mover.map.get(&d.mover.keys.move_key(unit)).await.unwrap(), None, "{log:?}");
        let steps = [
            Admin::Unfreeze { group: dc1(2), unit, epoch: 8 },
            Admin::Kept { group: dc1(2), unit, epoch: 8 },
            Admin::Freeze { group: dc1(1), unit, epoch: 8 },
            Admin::Release { group: dc1(1), unit, home: DcId(1), epoch: 8 },
        ];
        assert_eq!(d.mover.cluster.steps(), steps, "{log:?}");
    }

    /// A vshard that a restored group still has an old copy of does not move:
    /// that group takes no import of it, and every undone move starts the wait
    /// for the copy's end anew. The full group gives another one, if it has any.
    #[tokio::test]
    async fn a_vshard_with_a_stray_copy_does_not_move() {
        // Group 2 serves a vshard, or none: then a split would take it again.
        for (serves, strays, moved) in [(true, vec![1], Some(2)), (false, vec![1], Some(2)), (true, vec![1, 2], None), (false, vec![1, 2], None)] {
            let mut c = fake();
            c.voters.insert(dc1(2), vec![NodeId(1), NodeId(2), NodeId(3)]);
            lock(&c.leader).insert(dc1(2), NodeId(1));
            let full = GroupStatus { state_bytes: 2 << 20, ..status(1, Role::Leader, 1, 100) };
            let restored = GroupStatus { strays: strays.iter().map(|v| VShardId(*v)).collect(), ..status(2, Role::Leader, 1, 100) };
            c.statuses.insert(NodeId(1), vec![full, restored]);
            for v in &strays {
                let kept = Admin::Kept { group: dc1(1), unit: MoveUnit::VShard(VShardId(*v)), epoch: 1 };
                c.says.push((kept, "no stored snapshot covers entry 5 yet; ask again".into()));
            }
            let mut view = view_for(&c);
            view.map.extend(serves.then_some((VShardId(3), (dc1(2), MapEpoch(1)))));
            let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::ZERO };
            record_groups(&m, &view);
            let (_tx, rx) = plinth_directory::static_view(view);
            put_map(&m, &[(1, 1, 1), (2, 1, 1), (3, 2, 1)]).await;
            let cfg = PlannerConfig { max_group_state_mib: 1, transfers_per_round: 0, ..cfg() };
            let mut d = Driver { wait_on_takeover: false, clock: || 100_000, ..Driver::new(m, rx, NodeId(7), cfg) };
            let log = d.round(100_000).await.unwrap();
            let table = d.mover.read_table().await.unwrap();
            let left: Vec<u16> = [1, 2].into_iter().filter(|v| table[&VShardId(*v)] != (dc1(1), MapEpoch(1))).collect();
            assert_eq!(left, moved.into_iter().collect::<Vec<u16>>(), "{serves} {strays:?}: {log:?}");
        }
    }

    /// Nor does a hot one.
    #[test]
    fn a_hot_vshard_with_a_stray_copy_does_not_move() {
        let c = PlannerConfig { transfer_gap_ms: u64::MAX, ..cfg() };
        let s = snap(vec![group(&[1, 2, 3], 1, 900, &[(7, 300)], 4), group(&[1, 2, 3], 2, 100, &[], 4), group(&[1, 2, 3], 3, 50, &[], 4)], 3);
        for c in [PlannerConfig { dedicate_load: 200, ..c.clone() }, c] {
            let mut p = Planner::new(c, 0);
            let stray = Snapshot { staying: [VShardId(7)].into(), ..s.clone() };
            assert!(p.round(&stray, 1_000).is_empty() && p.round(&stray, 1_100).is_empty());
            let moved = p.round(&s, 1_200);
            assert!(matches!(moved[..], [Decision::Move { vshard: VShardId(7), .. } | Decision::Dedicate { vshard: VShardId(7), .. }]), "{moved:?}");
        }
    }

    /// Without its leader's word nobody knows where a group's log ends or
    /// begins.
    #[test]
    fn a_groups_log_is_known_from_its_leader() {
        let at = |role, term, first, end| GroupStatus { first_index: LogIndex(first), ..status(1, role, term, end) };
        let all = |copies: &[GroupStatus]| copies.iter().map(|s| (NodeId(1), vec![s.clone()])).collect::<Vec<_>>();
        let old = all(&[at(Role::Leader, 1, 5, 10), at(Role::Leader, 2, 7, 11), at(Role::Keeper, 2, 9, 12)]);
        assert_eq!((log_start(&old, dc1(1)), log_end(&old, dc1(1))), (Some(LogIndex(7)), Some(LogIndex(12))));
        let none = all(&[at(Role::Keeper, 2, 9, 12), GroupStatus { loading: true, ..at(Role::Leader, 2, 9, 12) }]);
        assert_eq!((log_start(&none, dc1(1)), log_end(&none, dc1(1))), (None, None));
        assert_eq!(log_end(&old, dc1(2)), None);
    }

    /// A planner that starts holds the lock its helper had before, and knows
    /// nothing of the cluster until etcd's view is read: until then it decides
    /// nothing, also about a move left unfinished.
    #[tokio::test]
    async fn a_planner_without_a_view_waits() {
        let (tx, rx) = plinth_directory::static_view(ClusterView::default());
        let m = Mover { cluster: fake(), map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
        m.map.put(m.keys.planner_lock(), "7 1").await.unwrap();
        put_map(&m, &[(1, 1, 1)]).await;
        let left = MoveIntent { unit: MoveUnit::VShard(VShardId(1)), from: dc1(1), to: dc1(2), epoch: 1, dcs: None, dir: String::new(), object: None };
        m.map.put(&m.keys.move_key(left.unit), &intent_value(&left)).await.unwrap();
        let mut d = Driver::new(m, rx, NodeId(7), cfg());
        assert_eq!(d.round(1_000).await, Ok(vec![]));
        assert_eq!((d.mover.cluster.steps(), d.mover.read_table().await.unwrap()[&VShardId(1)]), (vec![], (dc1(1), MapEpoch(1))));
        tx.send_replace(Arc::new(view_for(&d.mover.cluster)));
        assert!(d.round(2_000).await.unwrap()[0].starts_with("recovered vshard 1"));
    }

    /// The lock is renewed before each action; a round whose renewal
    /// fails stops before its next action and no longer holds the lock.
    #[tokio::test]
    async fn a_round_stops_when_the_lock_is_not_renewed() {
        let mut c = fake();
        for g in 2..=3 {
            c.voters.insert(dc1(g), vec![NodeId(1), NodeId(2), NodeId(3)]);
            lock(&c.leader).insert(dc1(g), NodeId(1));
        }
        for n in 1..=3 {
            let role = if n == 1 { Role::Leader } else { Role::Keeper };
            c.statuses.insert(NodeId(n), (1..=3).map(|g| status(g, role, 1, 100)).collect());
        }
        let (_tx, rx) = plinth_directory::static_view(view_for(&c));
        let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
        let mut d = Driver { wait_on_takeover: false, clock: || 5_000, ..Driver::new(m, rx, NodeId(7), cfg()) };
        // The round's own take and the renewal before the first action pass.
        d.mover.map.fail_cas_after(2);
        let log = d.round(1_000).await.unwrap();
        assert_eq!(log.len(), 2, "one action, then the stop: {log:?}");
        assert!(log[1].contains("round stopped"), "{log:?}");
        assert_eq!(d.mover.cluster.steps().len(), 1);
        assert_eq!(d.mover.map.get(d.mover.keys.planner_lock()).await.unwrap(), Some("7 2".into()));
    }

    /// Engine `n` of DC 1.
    const fn e(n: u64) -> NodeId {
        NodeId(dc1(n).0)
    }

    fn view_of_four() -> ClusterView {
        let mut view = ClusterView::default();
        view.groups.insert(dc1(1), GroupMembers { voters: vec![e(1), e(2), e(3)], learners: vec![], restored: None });
        for n in 1..=4 {
            view.peers.insert(e(n), format!("h{n}:1"));
            view.helpers.insert(e(n), format!("h{n}:2"));
        }
        runs(&mut view, Voters::THREE);
        view
    }

    /// What the leader of group 1 says while it has these members.
    fn leads(term: u64, voters: &[u64], learners: &[u64]) -> Vec<GroupStatus> {
        let ids = |l: &[u64]| l.iter().map(|n| e(*n)).collect();
        vec![GroupStatus { members: Some(Members { voters: ids(voters), learners: ids(learners) }), ..status(1, Role::Leader, term, 5_000) }]
    }

    /// A DC of engines 1 to 4 on four servers whose group 1 is on 1, 2 and 3
    /// and led by 1, with its record in etcd; and what the tests change.
    async fn dc_of_four(cfg: PlannerConfig) -> (Driver<FakeCluster, MemCoord>, tokio::sync::watch::Sender<Arc<ClusterView>>) {
        let mut c = FakeCluster::default();
        lock(&c.leader).insert(dc1(1), e(1));
        c.statuses.insert(e(1), leads(1, &[1, 2, 3], &[]));
        c.statuses.insert(e(2), vec![status(1, Role::Keeper, 1, 5_000)]);
        c.statuses.insert(e(3), vec![status(1, Role::Keeper, 1, 5_000)]);
        c.statuses.insert(e(4), vec![]);
        let view = view_of_four();
        let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
        m.map.put(&m.keys.group_key(dc1(1)), &group_value(&view.groups[&dc1(1)])).await.unwrap();
        let (tx, rx) = plinth_directory::static_view(view);
        (Driver::new(m, rx, e(1), cfg), tx)
    }

    /// The steps taken since the last call.
    fn new_steps(d: &Driver<FakeCluster, MemCoord>) -> Vec<Admin> {
        std::mem::take(&mut *lock(&d.mover.cluster.log))
    }

    /// Show the planner what etcd records of group 1 now, and return it.
    async fn recorded(d: &Driver<FakeCluster, MemCoord>, tx: &tokio::sync::watch::Sender<Arc<ClusterView>>) -> (Vec<u64>, Vec<u64>) {
        let m = parse_group_value(&d.mover.map.get(&d.mover.keys.group_key(dc1(1))).await.unwrap().unwrap()).unwrap();
        let ids = |l: &[NodeId]| l.iter().map(|n| n.number()).collect();
        let members = (ids(&m.voters), ids(&m.learners));
        tx.send_modify(|v| drop(Arc::make_mut(v).groups.insert(dc1(1), m)));
        members
    }

    fn change(voters: &[u64], learners: &[u64]) -> Admin {
        let ids = |l: &[u64]| l.iter().map(|n| e(*n)).collect();
        Admin::ChangeMembers { group: dc1(1), voters: ids(voters), learners: ids(learners) }
    }

    /// A cluster grows from one server to three: group 1 has one voter, and
    /// gets the others once that one's engine runs with three, on engines that
    /// do so too. While they differ the operator is told each minute.
    #[tokio::test]
    async fn a_group_of_one_voter_gets_its_copies_once_its_engine_runs_with_three() {
        let (mut d, tx) = dc_of_four(cfg()).await;
        let one = GroupMembers { voters: vec![e(1)], learners: vec![], restored: None };
        d.mover.map.put(&d.mover.keys.group_key(dc1(1)), &group_value(&one)).await.unwrap();
        d.mover.cluster.statuses.insert(e(1), leads(1, &[1], &[]));
        for n in [2, 3] {
            d.mover.cluster.statuses.insert(e(n), vec![]);
        }
        tx.send_modify(|v| {
            let v = Arc::make_mut(v);
            v.groups.insert(dc1(1), one);
            v.runs_with.extend([(e(1), Voters::ONE), (e(2), Voters::ONE)]);
        });
        let told = async |d: &mut Driver<FakeCluster, MemCoord>, at| d.round(at).await.unwrap().iter().filter(|l| l.contains("ALARM") && l.contains("voters = 3")).count();
        let at = ALARM_EVERY_MS;
        assert_eq!((told(&mut d, at).await, told(&mut d, at + 1_000).await, told(&mut d, 2 * at).await), (1, 0, 1));
        assert_eq!(new_steps(&d), vec![], "its engine refuses another member");
        tx.send_modify(|v| Arc::make_mut(v).runs_with.extend([(e(1), Voters::THREE)]));
        assert_eq!(told(&mut d, 3 * at).await, 1, "engine 2 still differs");
        assert_eq!(new_steps(&d), vec![Admin::JoinGroup { group: dc1(1) }, change(&[1], &[3])]);
        assert_eq!(recorded(&d, &tx).await, (vec![1], vec![3]));
        d.mover.cluster.statuses.insert(e(1), leads(1, &[1], &[3]));
        d.mover.cluster.statuses.insert(e(3), vec![status(1, Role::Keeper, 1, 5_000)]);
        assert_eq!(told(&mut d, 4 * at).await, 1);
        assert_eq!(new_steps(&d), vec![change(&[1, 3], &[])]);
        assert_eq!(recorded(&d, &tx).await, (vec![1, 3], vec![]));
        d.mover.cluster.statuses.insert(e(1), leads(1, &[1, 3], &[]));
        tx.send_modify(|v| Arc::make_mut(v).runs_with.extend([(e(2), Voters::THREE)]));
        assert_eq!(told(&mut d, 5 * at).await, 0);
        assert_eq!(new_steps(&d), vec![Admin::JoinGroup { group: dc1(1) }, change(&[1, 3], &[2])]);
    }

    #[tokio::test]
    async fn a_dead_engines_copies_are_made_again_on_another() {
        let (mut d, tx) = dc_of_four(cfg()).await;
        let after = cfg().replace_after_ms;
        d.round(1_000).await.unwrap();
        // Its helper still answers, or not: the engine does not.
        d.mover.cluster.statuses.remove(&e(3));
        d.round(2_000).await.unwrap();
        d.round(1_999 + after).await.unwrap();
        assert_eq!(new_steps(&d), vec![], "it may be starting again");
        let log = d.round(2_000 + after).await.unwrap();
        let join = Admin::JoinGroup { group: dc1(1) };
        assert_eq!(new_steps(&d), vec![join.clone(), change(&[1, 2, 3], &[4])], "{log:?}");
        d.round(2_001 + after).await.unwrap();
        assert_eq!(new_steps(&d), vec![], "the view is behind the record");
        assert_eq!(recorded(&d, &tx).await, (vec![1, 2, 3], vec![4]));
        d.mover.cluster.statuses.insert(e(1), leads(1, &[1, 2, 3], &[4]));
        d.mover.cluster.statuses.insert(e(4), vec![status(1, Role::Learner, 1, 10)]);
        d.round(2_002 + after).await.unwrap();
        assert_eq!(new_steps(&d), vec![], "it does not have the log yet");
        d.mover.cluster.statuses.insert(e(4), vec![status(1, Role::Learner, 1, 4_999)]);
        d.round(2_003 + after).await.unwrap();
        assert_eq!(new_steps(&d), vec![change(&[1, 2, 4], &[])]);
        assert_eq!(recorded(&d, &tx).await, (vec![1, 2, 4], vec![]));
        d.mover.cluster.statuses.insert(e(1), leads(1, &[1, 2, 4], &[]));
        d.mover.cluster.statuses.insert(e(4), vec![status(1, Role::Keeper, 1, 5_000)]);
        assert_eq!(d.round(2_004 + after).await, Ok(vec![]));
        assert_eq!(new_steps(&d), vec![], "done");
    }

    /// Each half of a step may be missing: the group refused, or the group
    /// changed and the planner ended before it recorded that.
    #[tokio::test]
    async fn a_step_left_half_done_is_finished() {
        let (mut d, tx) = dc_of_four(PlannerConfig { replace_after_ms: 1, ..cfg() }).await;
        d.mover.cluster.statuses.remove(&e(3));
        d.round(1_000).await.unwrap();
        lock(&d.mover.cluster.refuse).push(change(&[1, 2, 3], &[4]));
        let log = d.round(1_001).await.unwrap();
        assert!(log.len() == 1 && log[0].contains("not done"), "{log:?}");
        assert_eq!(recorded(&d, &tx).await, (vec![1, 2, 3], vec![]));
        lock(&d.mover.cluster.refuse).clear();
        new_steps(&d);
        // The lock's two renewals pass, the record is not written.
        d.mover.map.fail_cas_after(2);
        d.round(1_002).await.unwrap();
        assert_eq!(new_steps(&d), vec![Admin::JoinGroup { group: dc1(1) }, change(&[1, 2, 3], &[4])]);
        assert_eq!(recorded(&d, &tx).await, (vec![1, 2, 3], vec![]));
        d.mover.cluster.statuses.insert(e(1), leads(1, &[1, 2, 3], &[4]));
        d.mover.cluster.statuses.insert(e(4), vec![status(1, Role::Learner, 1, 5_000)]);
        d.round(1_003).await.unwrap();
        assert_eq!(new_steps(&d), vec![], "first the record follows");
        assert_eq!(recorded(&d, &tx).await, (vec![1, 2, 3], vec![4]));
        d.mover.map.fail_cas_after(2);
        d.round(1_004).await.unwrap();
        assert_eq!(new_steps(&d), vec![change(&[1, 2, 4], &[])]);
        assert_eq!(recorded(&d, &tx).await, (vec![1, 2, 3], vec![4]));
        // Engine 3 never comes back: the group is not asked for it again.
        d.mover.cluster.statuses.insert(e(1), leads(1, &[1, 2, 4], &[]));
        d.mover.cluster.statuses.insert(e(4), vec![status(1, Role::Keeper, 1, 5_000)]);
        d.round(1_005).await.unwrap();
        assert_eq!(recorded(&d, &tx).await, (vec![1, 2, 4], vec![]));
        assert_eq!(d.round(1_006).await, Ok(vec![]));
        assert_eq!(new_steps(&d), vec![]);
    }

    #[tokio::test]
    async fn a_planner_that_was_away_counts_the_silence_anew() {
        let (mut d, _tx) = dc_of_four(cfg()).await;
        let after = cfg().replace_after_ms;
        d.mover.cluster.statuses.remove(&e(3));
        d.round(1_000).await.unwrap();
        // Another planner had the lock meanwhile.
        let key = d.mover.keys.planner_lock().to_string();
        d.mover.map.put(&key, "9 7").await.unwrap();
        d.round(1_001).await.unwrap();
        d.mover.map.put(&key, "").await.unwrap();
        d.round(1_000 + after).await.unwrap();
        assert_eq!(new_steps(&d), vec![]);
        d.round(1_000 + 2 * after).await.unwrap();
        assert_eq!(new_steps(&d).len(), 2);
    }

    /// A call to etcd that fails while the lock is renewed (one of its
    /// servers is down) ends the round, not the count of the silence.
    #[tokio::test]
    async fn a_renewal_that_fails_does_not_count_the_silence_anew() {
        let (mut d, _tx) = dc_of_four(cfg()).await;
        d.clock = || 1_000 + cfg().replace_after_ms;
        let after = cfg().replace_after_ms;
        d.mover.cluster.statuses.remove(&e(3));
        d.round(1_000).await.unwrap();
        d.mover.map.fail_cas_after(1);
        let log = d.round(1_000 + after).await.unwrap();
        assert!(log.last().is_some_and(|l| l.contains("round stopped")), "{log:?}");
        assert_eq!(new_steps(&d), vec![]);
        d.round(1_001 + after).await.unwrap();
        assert_eq!(new_steps(&d), vec![Admin::JoinGroup { group: dc1(1) }, change(&[1, 2, 3], &[4])]);
    }

    #[tokio::test]
    async fn a_refused_transfer_does_not_hold_up_the_round() {
        let mut c = fake();
        c.statuses = (1..=3).map(|n| (NodeId(n), vec![status(1, if n == 1 { Role::Leader } else { Role::Keeper }, 1, 100)])).collect();
        let refused = Admin::TransferLeader { group: dc1(1), to: NodeId(2) };
        lock(&c.refuse).push(refused.clone());
        let (_tx, rx) = plinth_directory::static_view(view_for(&c));
        let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(60) };
        let mut d = Driver::new(m, rx.clone(), NodeId(7), cfg());
        let view = rx.borrow().clone();
        let transfer = Decision::Transfer { group: dc1(1), to: NodeId(2) };
        let done = tokio::time::timeout(Duration::from_secs(5), d.execute(&transfer, &view)).await.expect("tried for long");
        assert!(done.is_err_and(|e| e.contains("refused")));
        lock(&d.mover.cluster.refuse).clear();
        assert_eq!(d.execute(&transfer, &view).await, Ok("done".into()));
        assert_eq!(d.mover.cluster.steps(), vec![refused]);
    }

    #[tokio::test]
    async fn an_emptied_engine_gives_its_copies_away_and_gets_none() {
        let (mut d, tx) = dc_of_four(cfg()).await;
        d.mover.map.seed(&node_key(d.mover.keys.peers_prefix(), e(1)), "h1:1");
        works_on(&d.mover.map, &d.mover.keys, d.me);
        set_drained(&d.mover.map, &d.mover.keys, e(1), true).await.unwrap();
        let key = node_key(d.mover.keys.drains_prefix(), e(1));
        assert_eq!(d.mover.map.get(&key).await.unwrap(), Some(String::new()));
        tx.send_modify(|v| assert!(Arc::make_mut(v).apply(&EtcdKeys::default(), &key, Some(""))));
        d.round(1_000).await.unwrap();
        assert_eq!(new_steps(&d), vec![Admin::JoinGroup { group: dc1(1) }, change(&[1, 2, 3], &[4])]);
        recorded(&d, &tx).await;
        d.mover.cluster.statuses.insert(e(1), leads(1, &[1, 2, 3], &[4]));
        d.mover.cluster.statuses.insert(e(4), vec![status(1, Role::Learner, 1, 5_000)]);
        d.round(1_001).await.unwrap();
        assert_eq!(new_steps(&d), vec![Admin::TransferLeader { group: dc1(1), to: e(2) }], "it leads");
        // The old leader does not know yet that it is one no more.
        lock(&d.mover.cluster.leader).insert(dc1(1), e(2));
        d.mover.cluster.statuses.insert(e(2), leads(2, &[1, 2, 3], &[4]));
        d.round(1_002).await.unwrap();
        assert_eq!(new_steps(&d), vec![change(&[2, 3, 4], &[])]);
        assert_eq!(recorded(&d, &tx).await, (vec![2, 3, 4], vec![]));
        let made = create_groups(&d.mover, &d.view.borrow().clone(), 1, deadline_in(1)).await.unwrap();
        let text = d.mover.map.get(&d.mover.keys.group_key(made[0])).await.unwrap().unwrap();
        assert!(!parse_group_value(&text).unwrap().voters.contains(&e(1)), "{text}");
        set_drained(&d.mover.map, &d.mover.keys, e(1), false).await.unwrap();
        assert_eq!(d.mover.map.get(&key).await.unwrap(), None);
    }

    /// The lines about records in etcd that are wrong, of a round after `typed`
    /// was put there. Group 5 owns vshard 3.
    async fn told_of(d: &mut Driver<FakeCluster, MemCoord>, tx: &tokio::sync::watch::Sender<Arc<ClusterView>>, typed: &[(String, String)], now: u64) -> Vec<String> {
        let keys = d.mover.keys.clone();
        let owned = (keys.map_key(VShardId(3)), map_value(dc1(5), MapEpoch(1)));
        for (key, value) in [owned].iter().chain(typed) {
            d.mover.map.put(key, value).await.unwrap();
            tx.send_modify(|v| _ = Arc::make_mut(v).apply(&keys, key, Some(value)));
        }
        d.round(now).await.unwrap().into_iter().filter(|l| l.starts_with("ALARM") && l.contains(keys.root())).collect()
    }

    /// Group 5 was restored as group 7, and an operator writes that into an
    /// older etcd. Whatever he gets wrong, or his shell takes for itself, is
    /// named with its key, in either kind of DC.
    #[tokio::test]
    async fn restore_records_typed_wrong_are_named() {
        let whole = format!("to={};node={};gone={};at=0;end=9,0", dc1(7).0, e(4).0, e(1).0);
        let to = |n: u64| format!("voters=;learners=;restored={}", dc1(n).0);
        let cut = format!("to={}", dc1(7).0);
        let cases: [(String, Option<String>, &[&str]); 8] = [
            (to(7), Some(whole.clone()), &[]),
            (to(7), Some(cut.clone()), &["restores", "cannot be read", &cut]),
            (to(7), None, &["restores", "is not there"]),
            (to(7), Some(format!("{whole};done=1")), &["restores", "done=1"]),
            (to(8), Some(whole.clone()), &["restores", "groups", "restored="]),
            ("voters=".into(), Some(whole.clone()), &["groups", "\"voters=;learners=\""]),
            (to(5), Some(whole.clone()), &["groups", "cannot be read"]),
            ("".into(), None, &["groups", "cannot be read"]),
        ];
        for voters in [Voters::ONE, Voters::THREE] {
            for (group, restore, says) in &cases {
                let (mut d, tx) = dc_of_four(cfg()).await;
                tx.send_modify(|v| runs(Arc::make_mut(v), voters));
                let keys = d.mover.keys.clone();
                let mut typed = vec![(keys.group_key(dc1(7)), format!("voters={};learners=", e(4).0)), (keys.group_key(dc1(5)), group.clone())];
                typed.extend(restore.iter().map(|r| (keys.restore_key(dc1(5)), r.clone())));
                let lines = told_of(&mut d, &tx, &typed, 100_000).await;
                assert_eq!(lines.is_empty(), says.is_empty(), "{group}, {restore:?}: {lines:?}");
                for part in *says {
                    assert!(lines.iter().any(|l| l.contains(part)), "{group}, {restore:?}: no {part} in {lines:?}");
                }
            }
        }
    }

    /// Two helpers registered one address: a step meant for one may reach the
    /// other, so the planner takes none, creates no group, and names both.
    #[tokio::test]
    async fn no_step_is_taken_while_two_helpers_have_one_address() {
        let (mut d, tx) = dc_of_four(cfg()).await;
        tx.send_modify(|v| {
            let v = Arc::make_mut(v);
            v.drains.insert(e(3), String::new());
            v.helpers.insert(e(4), "h2:2".into());
        });
        let lines = d.round(100_000).await.unwrap();
        let says = |l: &str| l.starts_with("ALARM") && ["h2:2", &e(2).0.to_string(), &e(4).0.to_string()].iter().all(|p| l.contains(p));
        assert!(matches!(&lines[..], [l] if says(l)), "{lines:?}");
        assert_eq!(d.mover.cluster.steps(), vec![]);
        assert_eq!(d.round(100_010).await.unwrap(), Vec::<String>::new(), "said already");
        let view = d.view.borrow().clone();
        let made = create_groups(&d.mover, &view, 1, Instant::now()).await;
        assert!(made.as_ref().is_err_and(|why| why.contains("h2:2")), "{made:?}");
        tx.send_modify(|v| _ = Arc::make_mut(v).helpers.insert(e(4), "h4:2".into()));
        for now in [100_020, 100_030] {
            d.round(now).await.unwrap();
        }
        assert_ne!(d.mover.cluster.steps(), vec![], "engine 3 is to be emptied");
        // Or where the engines reach each other. One without a helper may be
        // the one that the other replaced.
        tx.send_modify(|v| _ = Arc::make_mut(v).peers.insert(e(9), "h1:1".into()));
        assert_eq!(one_address(&d.view.borrow()), None);
        tx.send_modify(|v| _ = Arc::make_mut(v).peers.insert(e(4), "h2:1".into()));
        assert!(one_address(&d.view.borrow()).is_some_and(|why| why.contains("engine_peer_addr") && why.contains("h2:1")));
    }

    /// A drain that etcdctl wrote for an engine that runs voters = 1: nothing
    /// leaves it. Once it is gone the drain says that it will not come back.
    #[test]
    fn a_drain_of_a_running_engine_with_one_voter_per_group_is_named() {
        let keys = EtcdKeys::default();
        for (voters, up, named) in [(Voters::ONE, true, true), (Voters::ONE, false, false), (Voters::THREE, true, false)] {
            let mut v = view_of_four();
            runs(&mut v, voters);
            v.drains.insert(e(4), String::new());
            if !up {
                v.helpers.remove(&e(4));
            }
            let wrong = wrong_records(&v, &keys);
            assert_eq!(wrong.iter().any(|w| w.contains(&node_key(keys.drains_prefix(), e(4)))), named, "{voters:?}, up: {up}: {wrong:?}");
        }
    }

    /// While a restore gives a group's vshards to another nothing is wrong, also
    /// if that one was lost and restored in turn; once it is done, they stay
    /// where nobody serves them.
    #[test]
    fn vshards_of_a_lost_group_are_no_wrong_record_while_its_restore_goes_on() {
        let keys = EtcdKeys::default();
        let mut v = view_of_four();
        let lost = |to: u64| GroupMembers { restored: Some(dc1(to)), ..GroupMembers::default() };
        v.groups.extend([(dc1(5), lost(7)), (dc1(7), lost(8)), (dc1(8), GroupMembers { voters: vec![e(4)], ..GroupMembers::default() })]);
        v.map = [(1, 1), (2, 8), (3, 5), (4, 7), (5, 7)].map(|(vs, g)| (VShardId(vs), (dc1(g), MapEpoch(1)))).into();
        let restore = |to: u64, done: bool| RestoreRecord { to: dc1(to), node: e(4), gone: vec![e(1)], at_ms: 0, end: None, done, replaces: None };
        for (first, second, unserved) in [(false, false, vec![]), (false, true, vec![]), (true, false, vec![5]), (true, true, vec![5, 7])] {
            v.restores = [(dc1(5), restore(7, first)), (dc1(7), restore(8, second))].into();
            let wrong = wrong_records(&v, &keys);
            assert_eq!(wrong.len(), unserved.len(), "{first} {second}: {wrong:?}");
            for (g, line) in unserved.iter().zip(&wrong) {
                assert!(line.contains(&keys.group_key(dc1(*g))) && line.contains(&keys.restore_key(dc1(*g))), "{line}");
            }
        }
    }

    /// The record of a group that runs is unreadable: the planner makes no step, as
    /// for any group etcd does not know, and names the record.
    #[tokio::test]
    async fn an_unreadable_record_of_a_running_group_is_named_while_the_planner_waits() {
        for value in ["voters=1 2 3".to_string(), format!("voters=;learners=;restored={}", dc1(1).0)] {
            let (mut d, tx) = dc_of_four(cfg()).await;
            let key = d.mover.keys.group_key(dc1(1));
            let lines = told_of(&mut d, &tx, &[(key.clone(), value)], 100_000).await;
            assert!(lines.iter().any(|l| l.contains(&key) && l.contains("cannot be read")), "{lines:?}");
            assert_eq!(d.unknown.keys().collect::<Vec<_>>(), [&dc1(1)]);
            assert_eq!(new_steps(&d), vec![]);
        }
    }

    /// Many at once: some by name, and how many more there are.
    #[tokio::test]
    async fn many_wrong_records_are_named_in_part() {
        let (mut d, tx) = dc_of_four(cfg()).await;
        let key = |g: u64| d.mover.keys.rescue_key(dc1(g));
        let typed: Vec<_> = (0..WRONG_LISTED as u64 + 2).map(|g| (key(g), "4".to_string())).chain([(d.mover.keys.map_key(VShardId(3)), map_value(dc1(1), MapEpoch(2)))]).collect();
        for (k, v) in &typed {
            d.mover.map.put(k, v).await.unwrap();
        }
        let keys = d.mover.keys.clone();
        tx.send_modify(|view| typed.iter().for_each(|(k, v)| _ = Arc::make_mut(view).apply(&keys, k, Some(v))));
        let lines = d.round(100_000).await.unwrap();
        let alarms: Vec<&String> = lines.iter().filter(|l| l.starts_with("ALARM")).collect();
        assert_eq!(alarms.len(), WRONG_LISTED + 1, "{alarms:?}");
        assert!(alarms[WRONG_LISTED].contains("2 more"), "{alarms:?}");
    }

    /// The same for every other key a person may write.
    #[tokio::test]
    async fn other_keys_typed_wrong_are_named() {
        let (mut d, tx) = dc_of_four(cfg()).await;
        let mut typed = vec![(d.mover.keys.group_key(dc1(5)), group_value(&view_of_four().groups[&dc1(1)]))];
        assert_eq!(told_of(&mut d, &tx, &typed, 100_000).await, Vec::<String>::new());
        let wrong = [("rescues/5", "3"), ("rescues/five", "node=3"), ("map/3", "5:2"), ("map/00004", "5"), ("groups/6", "voters=1 2 3"), ("moves/v3", "from=1"), ("drains/four", ""), ("drains/99", ""), ("left/u1", "2")];
        typed.extend(wrong.iter().map(|(k, v)| (format!("{}{k}", d.mover.keys.root()), v.to_string())));
        let lines = told_of(&mut d, &tx, &typed, 200_000).await;
        for (key, value) in wrong {
            assert!(lines.iter().any(|l| l.contains(key) && (value.is_empty() || l.contains(&format!("{value:?}")))), "{key}: {lines:?}");
        }
        assert_eq!(lines.len(), wrong.len(), "{lines:?}");
        assert_eq!(told_of(&mut d, &tx, &typed, 201_000).await, Vec::<String>::new(), "once a minute");
        // Another key, then all of them put right.
        assert_eq!(told_of(&mut d, &tx, &typed, 300_000).await, lines);
        for (key, _) in wrong {
            let key = format!("{}{key}", d.mover.keys.root());
            d.mover.map.delete(&key).await.unwrap();
            let keys = d.mover.keys.clone();
            tx.send_modify(|v| _ = Arc::make_mut(v).apply(&keys, &key, None));
        }
        assert_eq!(told_of(&mut d, &tx, &typed[..1], 400_000).await, Vec::<String>::new());
    }

    /// The disk of engine 2 is slow for as long as it likes: engine 3 takes the
    /// leadership of an emptied engine all the same.
    #[tokio::test]
    async fn another_voter_is_asked_to_lead_if_the_first_did_not() {
        let (mut d, tx) = dc_of_four(cfg()).await;
        let to = |n| Admin::TransferLeader { group: dc1(1), to: e(n) };
        d.mover.cluster.says.push((to(2), "the disk of node 2 is slow".into()));
        tx.send_modify(|v| drop(Arc::make_mut(v).drains.insert(e(1), String::new())));
        d.round(1_000).await.unwrap();
        recorded(&d, &tx).await;
        new_steps(&d);
        d.mover.cluster.statuses.insert(e(1), leads(1, &[1, 2, 3], &[4]));
        d.mover.cluster.statuses.insert(e(4), vec![status(1, Role::Learner, 1, 5_000)]);
        d.round(1_001).await.unwrap();
        assert_eq!(new_steps(&d), vec![], "engine 2 was asked");
        d.round(1_002).await.unwrap();
        assert_eq!(new_steps(&d), vec![to(3)]);
        // Engine 3 refuses too: engine 2 is asked again.
        d.mover.cluster.says = vec![(to(3), "no answer from node 3 lately: is it up?".into())];
        d.round(1_003).await.unwrap();
        d.round(1_004).await.unwrap();
        assert_eq!(new_steps(&d), vec![to(2)]);
    }

    /// Engine 2 takes what it is given and loses it each time: it cannot load, or
    /// ends again and again. It gets less and less, and the operator is told.
    #[tokio::test]
    async fn an_engine_that_keeps_no_leadership_is_given_fewer() {
        let (mut d, tx) = dc_of_four(PlannerConfig { transfers_per_round: 1, even_copies: false, ..cfg() }).await;
        d.wait_on_takeover = false;
        let one = GroupMembers { voters: vec![e(1), e(2), e(3)], learners: vec![], restored: None };
        tx.send_modify(|v| {
            let v = Arc::make_mut(v);
            v.groups.extend([1, 2].map(|g| (dc1(g), one.clone())));
            // Engine 3 takes none: its disk fills up.
            v.space.insert(e(3), plinth_directory::view::SPACE_LOW.into());
        });
        for g in [1, 2] {
            lock(&d.mover.cluster.leader).insert(dc1(g), e(1));
            d.mover.cluster.voters.insert(dc1(g), one.voters.clone());
        }
        // Both are engine 1's again at each look.
        d.mover.cluster.statuses.insert(e(1), [1, 2].map(|g| GroupStatus { group: dc1(g), ..leads(1, &[1, 2, 3], &[]).remove(0) }).to_vec());
        for n in [2, 3] {
            d.mover.cluster.statuses.insert(e(n), [1, 2].map(|g| status(g, Role::Keeper, 1, 5_000)).to_vec());
        }
        let mut given = Vec::new();
        let mut alarms = 0;
        for round in 0..400_u64 {
            let lines = d.round(1_000_000 + round * 10_000).await.unwrap();
            alarms += lines.iter().filter(|l| l.contains("engine 2 loses") || l.contains(&format!("engine {} loses", e(2).0))).count();
            given.extend(new_steps(&d).iter().any(|s| matches!(s, Admin::TransferLeader { to, .. } if *to == e(2))).then_some(round));
        }
        let gaps: Vec<u64> = given.windows(2).map(|w| w[1] - w[0]).collect();
        assert!(given.len() < 9 && gaps.windows(2).all(|w| w[0] < w[1] || w[1] >= 180), "{given:?}");
        assert!(alarms >= 3, "{alarms} in {given:?}");
        // It keeps one now: that is no reason to wait.
        let kept = BTreeMap::from([(dc1(1), (e(1), 0)), (dc1(2), (e(1), 4_990_000))]);
        d.given = kept;
        d.round(5_000_000).await.unwrap();
        assert!(!d.refused.to_lead(e(1)) && d.given.keys().copied().collect::<Vec<_>>() == [dc1(2)], "{:?}", d.given);
    }

    /// Engine 1 holds the planner's lock and reaches etcd, but no other engine.
    /// Another helper plans soon. If nobody does, engine 1 goes on.
    #[tokio::test]
    async fn a_planner_that_is_cut_off_lets_the_lock_go() {
        let (mut d, _tx) = dc_of_four(cfg()).await;
        let holder = async |d: &Driver<FakeCluster, MemCoord>| d.mover.map.get(d.mover.keys.planner_lock()).await.unwrap().and_then(|v| parse_lock(&v)).map(|(n, _)| n);
        let all = d.mover.cluster.statuses.clone();
        d.mover.cluster.statuses.retain(|n, _| [e(1), e(2)].contains(n));
        for at in 0..30 {
            d.round(1_000 + at * 10_000).await.unwrap();
            assert_eq!(holder(&d).await, Some(e(1)), "it hears half of them");
        }
        d.mover.cluster.statuses.retain(|n, _| *n == e(1));
        let mut lines = Vec::new();
        for at in 0..6 {
            lines.extend(d.round(400_000 + at * 10_000).await.unwrap());
            assert_eq!(holder(&d).await, Some(e(1)), "it may be over soon");
        }
        assert!(!lines.iter().any(|l| l.contains("is to plan")), "{lines:?}");
        let lines = d.round(460_000).await.unwrap();
        assert!(lines.iter().any(|l| l.contains("only 1 of the 4 engines")), "{lines:?}");
        assert_eq!(holder(&d).await, None);
        d.round(510_000).await.unwrap();
        assert_eq!(holder(&d).await, None, "the others come first");
        // They heard no more, and let it go in turn.
        for at in 0..350 {
            d.round(520_000 + at * 10_000).await.unwrap();
            assert_eq!(holder(&d).await, Some(e(1)), "round {at}: one of them has to plan");
        }
        d.mover.cluster.statuses = all;
        d.round(5_000_000).await.unwrap();
        assert_eq!((holder(&d).await, d.deaf_since), (Some(e(1)), None));
    }

    /// Engine 1 leads all, and engine 2 takes none: some go to engine 3.
    #[tokio::test]
    async fn leaders_spread_past_an_engine_that_takes_none() {
        let (mut d, tx) = dc_of_four(PlannerConfig { transfers_per_round: 1, even_copies: false, ..cfg() }).await;
        d.wait_on_takeover = false;
        let of = |g: u64, s: GroupStatus| GroupStatus { group: dc1(g), ..s };
        for g in [2, 3] {
            tx.send_modify(|v| {
                let v = Arc::make_mut(v);
                v.groups.insert(dc1(g), v.groups[&dc1(1)].clone());
            });
        }
        for g in 1..=3 {
            lock(&d.mover.cluster.leader).insert(dc1(g), e(1));
            d.mover.cluster.voters.insert(dc1(g), vec![e(1), e(2), e(3)]);
            d.mover.cluster.says.push((Admin::TransferLeader { group: dc1(g), to: e(2) }, "the disk of node 2 is slow".into()));
        }
        d.mover.cluster.statuses.insert(e(1), (1..=3).map(|g| of(g, leads(1, &[1, 2, 3], &[]).remove(0))).collect());
        for n in [2, 3] {
            d.mover.cluster.statuses.insert(e(n), (1..=3).map(|g| status(g, Role::Keeper, 1, 5_000)).collect());
        }
        for now in 1..=4 {
            d.round(now * 1_000).await.unwrap();
        }
        let steps = new_steps(&d);
        assert!(!steps.is_empty() && steps.iter().all(|s| matches!(s, Admin::TransferLeader { to, .. } if *to == e(3))), "{steps:?}");
    }

    /// Engine 4 still has files of group 1: the copy goes to engine 5. If
    /// there is no engine 5, group 2, which engine 4 can take, does not wait
    /// for group 1.
    #[tokio::test]
    async fn an_engine_that_cannot_take_a_copy_holds_up_no_other() {
        let after = cfg().replace_after_ms;
        let join = |g| Admin::JoinGroup { group: dc1(g) };
        for engines in [5, 4] {
            let (mut d, tx) = dc_of_four(cfg()).await;
            d.mover.cluster.left = vec![(e(4), dc1(1))];
            tx.send_modify(|v| {
                let v = Arc::make_mut(v);
                v.groups.insert(dc1(2), v.groups[&dc1(1)].clone());
                for n in 5..=engines {
                    v.peers.insert(e(n), format!("h{n}:1"));
                    v.helpers.insert(e(n), format!("h{n}:2"));
                }
            });
            if engines == 5 {
                d.mover.cluster.statuses.insert(e(5), vec![]);
                tx.send_modify(|v| drop(Arc::make_mut(v).groups.remove(&dc1(2))));
            } else {
                let text = group_value(&d.view.borrow().groups[&dc1(2)]);
                d.mover.map.put(&d.mover.keys.group_key(dc1(2)), &text).await.unwrap();
                lock(&d.mover.cluster.leader).insert(dc1(2), e(1));
                let both = [1, 2].map(|g| GroupStatus { group: dc1(g), ..leads(1, &[1, 2, 3], &[]).remove(0) });
                d.mover.cluster.statuses.insert(e(1), both.to_vec());
                d.mover.cluster.statuses.insert(e(2), [1, 2].map(|g| status(g, Role::Keeper, 1, 5_000)).to_vec());
            }
            d.mover.cluster.statuses.remove(&e(3));
            d.round(1_000).await.unwrap();
            d.round(1_000 + after).await.unwrap();
            assert_eq!(new_steps(&d), vec![], "engine 4 was asked for group 1");
            d.round(1_001 + after).await.unwrap();
            match engines {
                5 => assert_eq!(new_steps(&d), vec![join(1), change(&[1, 2, 3], &[5])]),
                _ => assert_eq!(new_steps(&d).first(), Some(&join(2))),
            }
            // With no other engine or group left, it is asked again.
            d.mover.cluster.left.clear();
            tx.send_modify(|v| {
                let v = Arc::make_mut(v);
                v.groups.remove(&dc1(2));
                v.helpers.remove(&e(5));
                v.peers.remove(&e(5));
            });
            d.mover.cluster.statuses.remove(&e(5));
            let one = group_value(&d.view.borrow().groups[&dc1(1)]);
            d.mover.map.put(&d.mover.keys.group_key(dc1(1)), &one).await.unwrap();
            d.round(1_002 + after).await.unwrap();
            assert_eq!(new_steps(&d), vec![join(1), change(&[1, 2, 3], &[4])]);
        }
    }

    /// Engine 4 answers, but the leaders do not reach it: group 1's copy that is on
    /// its way there goes elsewhere, as does one that is a voter, and the operator
    /// is told where to look.
    #[tokio::test]
    async fn an_engine_that_the_leaders_do_not_reach_is_waited_for_only_so_long() {
        let after = cfg().replace_after_ms;
        for voter in [false, true] {
            let (mut d, tx) = dc_of_four(cfg()).await;
            let (voters, learners): (&[u64], &[u64]) = if voter { (&[1, 2, 4], &[]) } else { (&[1, 2, 3], &[4]) };
            let ids = |l: &[u64]| l.iter().map(|n| e(*n)).collect();
            let members = GroupMembers { voters: ids(voters), learners: ids(learners), restored: None };
            d.mover.map.put(&d.mover.keys.group_key(dc1(1)), &group_value(&members)).await.unwrap();
            tx.send_modify(|v| {
                let v = Arc::make_mut(v);
                v.groups.insert(dc1(1), members);
                v.peers.insert(e(5), "h5:1".into());
                v.helpers.insert(e(5), "h5:2".into());
            });
            let statuses = &mut d.mover.cluster.statuses;
            statuses.insert(e(1), leads(1, voters, learners));
            statuses.insert(e(4), vec![status(1, Role::NoLeader, 0, 0)]);
            statuses.insert(e(5), vec![]);
            if voter {
                statuses.insert(e(3), vec![]);
            }
            for now in [1_000, 999 + after] {
                let lines = d.round(now).await.unwrap();
                assert!(new_steps(&d).is_empty() && !lines.iter().any(|l| l.starts_with("ALARM")), "it may still come: {lines:?}");
            }
            let lines = d.round(1_000 + after).await.unwrap();
            let steps = new_steps(&d);
            let says = |l: &&String| l.starts_with("ALARM") && ["h4:1", &e(4).0.to_string(), &format!("group {}", dc1(1).0)].iter().all(|p| l.contains(p));
            assert_eq!(lines.iter().filter(says).count(), 1, "{lines:?}");
            if voter {
                assert!(matches!(steps[..], [Admin::JoinGroup { .. }, ref last] if *last == change(&[1, 2, 4], &[3]) || *last == change(&[1, 2, 4], &[5])), "{steps:?}");
            } else {
                assert_eq!(steps, vec![change(&[1, 2, 3], &[])]);
                // Engine 3 is gone: its copy goes to engine 5, not to 4 again.
                recorded(&d, &tx).await;
                d.mover.cluster.statuses.insert(e(1), leads(1, &[1, 2, 3], &[]));
                d.mover.cluster.statuses.insert(e(4), vec![]);
                d.mover.cluster.statuses.remove(&e(3));
                tx.send_modify(|v| drop(Arc::make_mut(v).drains.insert(e(3), String::new())));
                let lines = d.round(1_010 + after).await.unwrap();
                assert!(!lines.iter().any(|l| l.starts_with("ALARM")), "{lines:?}");
                assert_eq!(new_steps(&d), vec![Admin::JoinGroup { group: dc1(1) }, change(&[1, 2, 3], &[5])]);
            }
        }
    }

    /// The same for a read replica.
    #[tokio::test]
    async fn another_read_only_engine_is_asked_if_the_first_cannot_take_a_replica() {
        let (mut d, tx) = dc_of_four(cfg()).await;
        d.mover.cluster.voters.insert(dc1(1), vec![e(1), e(2), e(3)]);
        d.mover.cluster.left = vec![(e(5), dc1(1))];
        tx.send_modify(|v| {
            let v = Arc::make_mut(v);
            for n in [5, 6] {
                v.peers.insert(e(n), format!("h{n}:1"));
                v.helpers.insert(e(n), format!("h{n}:2"));
                v.readers.insert(e(n), String::new());
            }
        });
        let wants = leads(1, &[1, 2, 3], &[]).into_iter().map(|s| GroupStatus { replicas: 1, ..s }).collect();
        d.mover.cluster.statuses.insert(e(1), wants);
        d.round(1_000).await.unwrap();
        assert_eq!(new_steps(&d), vec![], "engine 5 was asked");
        d.round(1_001).await.unwrap();
        assert!(new_steps(&d).contains(&change(&[1, 2, 3], &[6])));
    }

    /// A read-only engine is off for good, or its operator says so: the
    /// replicas it had are made again on another one, which the planner finds
    /// out by itself. With several gone at once it waits for a word.
    #[tokio::test]
    async fn a_read_only_engine_that_is_gone_or_emptied_loses_its_replicas_to_another() {
        for (emptied, silent, moves) in [(true, false, true), (false, true, true), (false, false, false)] {
            let (mut d, tx) = dc_of_four(cfg()).await;
            d.mover.cluster.voters.insert(dc1(1), vec![e(1), e(2), e(3)]);
            let after = cfg().replace_after_ms;
            let members = GroupMembers { voters: vec![e(1), e(2), e(3)], learners: vec![e(5)], restored: None };
            d.mover.map.put(&d.mover.keys.group_key(dc1(1)), &group_value(&members)).await.unwrap();
            tx.send_modify(|v| {
                let v = Arc::make_mut(v);
                for n in [5, 6] {
                    v.peers.insert(e(n), format!("h{n}:1"));
                    v.helpers.insert(e(n), format!("h{n}:2"));
                    v.readers.insert(e(n), String::new());
                }
                v.groups.insert(dc1(1), members.clone());
                if emptied {
                    v.drains.insert(e(5), String::new());
                }
            });
            let wants = |learners: &[u64]| leads(1, &[1, 2, 3], learners).into_iter().map(|s| GroupStatus { replicas: 1, ..s }).collect::<Vec<_>>();
            d.mover.cluster.statuses.insert(e(1), wants(&[5]));
            d.mover.cluster.statuses.insert(e(6), vec![]);
            if !silent {
                d.mover.cluster.statuses.insert(e(5), vec![status(1, Role::Learner, 1, 5_000)]);
            }
            d.round(1_000).await.unwrap();
            d.round(1_000 + after).await.unwrap();
            assert_eq!(new_steps(&d).contains(&change(&[1, 2, 3], &[5, 6])), moves, "emptied: {emptied}, silent: {silent}");
            if !moves {
                continue;
            }
            assert_eq!(recorded(&d, &tx).await, (vec![1, 2, 3], vec![5, 6]));
            d.mover.cluster.statuses.insert(e(1), wants(&[5, 6]));
            d.mover.cluster.statuses.insert(e(6), vec![status(1, Role::Learner, 1, 5_000)]);
            d.round(1_001 + after).await.unwrap();
            assert_eq!(recorded(&d, &tx).await, (vec![1, 2, 3], vec![6]));
        }
    }

    /// A read-only engine answers without a replica etcd lists for it (power
    /// cut before sync, or a remove/re-add race): the planner starts it again;
    /// if that keeps failing for `replace_after_ms`, it is marked stuck,
    /// replaced, and no longer blocks draining another read-only engine.
    #[tokio::test]
    async fn an_absent_read_replica_is_started_again_and_replaced_if_that_keeps_failing() {
        let after = cfg().replace_after_ms;
        let wants = |replicas: u8, learners: &[u64]| leads(1, &[1, 2, 3], learners).into_iter().map(|s| GroupStatus { replicas, ..s }).collect::<Vec<_>>();
        // Part A: healthy engine lost the group and gets `CreateGroup` again.
        let (mut d, tx) = dc_of_four(cfg()).await;
        d.mover.cluster.voters.insert(dc1(1), vec![e(1), e(2), e(3)]);
        let members = GroupMembers { voters: vec![e(1), e(2), e(3)], learners: vec![e(5)], restored: None };
        d.mover.map.put(&d.mover.keys.group_key(dc1(1)), &group_value(&members)).await.unwrap();
        tx.send_modify(|v| {
            let v = Arc::make_mut(v);
            for n in [5, 6] {
                v.peers.insert(e(n), format!("h{n}:1"));
                v.helpers.insert(e(n), format!("h{n}:2"));
                v.readers.insert(e(n), String::new());
            }
            v.groups.insert(dc1(1), members.clone());
        });
        d.mover.cluster.statuses.insert(e(1), wants(1, &[5]));
        d.mover.cluster.statuses.insert(e(5), vec![]);
        d.mover.cluster.statuses.insert(e(6), vec![]);
        d.round(1_000).await.unwrap();
        let start = Admin::CreateGroup { group: dc1(1), voters: vec![e(1), e(2), e(3)], learners: vec![e(5)] };
        assert!(new_steps(&d).contains(&start), "absent read replica must be started again");

        // Part B: start keeps failing on 5 while 6 is drained (want = 2):
        // after `replace_after_ms`, 5 is alarmed, replaced by 8, and both 5 and 6 leave.
        let (mut d, tx) = dc_of_four(cfg()).await;
        d.mover.cluster.voters.insert(dc1(1), vec![e(1), e(2), e(3)]);
        d.mover.cluster.left = vec![(e(5), dc1(1))];
        let members = GroupMembers { voters: vec![e(1), e(2), e(3)], learners: vec![e(5), e(6)], restored: None };
        d.mover.map.put(&d.mover.keys.group_key(dc1(1)), &group_value(&members)).await.unwrap();
        tx.send_modify(|v| {
            let v = Arc::make_mut(v);
            for n in [5, 6, 7, 8] {
                v.peers.insert(e(n), format!("h{n}:1"));
                v.helpers.insert(e(n), format!("h{n}:2"));
                v.readers.insert(e(n), String::new());
            }
            v.groups.insert(dc1(1), members.clone());
            v.drains.insert(e(6), String::new());
        });
        d.mover.cluster.statuses.insert(e(1), wants(2, &[5, 6]));
        d.mover.cluster.statuses.insert(e(5), vec![]);
        d.mover.cluster.statuses.insert(e(6), vec![status(1, Role::Learner, 1, 5_000)]);
        d.mover.cluster.statuses.insert(e(7), vec![]);
        d.mover.cluster.statuses.insert(e(8), vec![]);
        d.round(1_000).await.unwrap();
        assert_eq!(recorded(&d, &tx).await, (vec![1, 2, 3], vec![5, 6, 7]));
        new_steps(&d);
        d.mover.cluster.statuses.insert(e(1), wants(2, &[5, 6, 7]));
        d.mover.cluster.statuses.insert(e(7), vec![status(1, Role::Learner, 1, 5_000)]);
        let lines = d.round(999 + after).await.unwrap();
        assert!(!lines.iter().any(|l| l.starts_with("ALARM")), "not stuck yet: {lines:?}");
        let lines = d.round(1_000 + after).await.unwrap();
        assert!(lines.iter().any(|l| l.starts_with("ALARM") && l.contains(&e(5).0.to_string()) && l.contains("get nothing new")), "{lines:?}");
        assert!(new_steps(&d).contains(&change(&[1, 2, 3], &[5, 6, 7, 8])), "replacement for stuck 5");
        assert_eq!(recorded(&d, &tx).await, (vec![1, 2, 3], vec![5, 6, 7, 8]));
        d.mover.cluster.statuses.insert(e(1), wants(2, &[5, 6, 7, 8]));
        d.mover.cluster.statuses.insert(e(8), vec![status(1, Role::Learner, 1, 5_000)]);
        for now in [1_001 + after, 1_002 + after] {
            d.round(now).await.unwrap();
            let (_, learners) = recorded(&d, &tx).await;
            d.mover.cluster.statuses.insert(e(1), wants(2, &learners));
        }
        assert_eq!(recorded(&d, &tx).await, (vec![1, 2, 3], vec![7, 8]));
    }

    /// A voter whose engine answers without the group and refuses `JoinGroup`
    /// for `replace_after_ms` is marked stuck and replaced on another server.
    #[tokio::test]
    async fn an_absent_voter_whose_start_keeps_failing_is_replaced() {
        let after = cfg().replace_after_ms;
        let (mut d, _tx) = dc_of_four(cfg()).await;
        d.mover.cluster.left = vec![(e(3), dc1(1))];
        d.mover.cluster.statuses.insert(e(3), vec![]);
        d.round(1_000).await.unwrap();
        assert_eq!(new_steps(&d), vec![], "engine 3 refused JoinGroup");
        let lines = d.round(1_000 + after).await.unwrap();
        assert!(lines.iter().any(|l| l.starts_with("ALARM") && l.contains(&e(3).0.to_string()) && l.contains("get nothing new")), "{lines:?}");
        assert_eq!(new_steps(&d), vec![Admin::JoinGroup { group: dc1(1) }, change(&[1, 2, 3], &[4])]);
    }

    /// An incoming learner stuck in `tail_guard` at the leader's commit is
    /// excluded from `caught_up`, so the planner must mark it stuck after
    /// `replace_after_ms`, log an alarm, and cancel it instead of stalling
    /// the group forever.
    #[tokio::test]
    async fn a_tail_guarded_incoming_learner_at_the_leaders_commit_is_cancelled() {
        let after = cfg().replace_after_ms;
        let (mut d, tx) = dc_of_four(cfg()).await;
        let with_learner = GroupMembers { voters: vec![e(1), e(2), e(3)], learners: vec![e(4)], restored: None };
        d.mover.map.put(&d.mover.keys.group_key(dc1(1)), &group_value(&with_learner)).await.unwrap();
        tx.send_modify(|v| drop(Arc::make_mut(v).groups.insert(dc1(1), with_learner)));
        d.mover.cluster.statuses.insert(e(1), leads(1, &[1, 2, 3], &[4]));
        d.mover.cluster.statuses.insert(e(4), vec![GroupStatus { tail_guard: true, ..status(1, Role::NoLeader, 1, 5_000) }]);

        let lines = d.round(1_000).await.unwrap();
        assert!(!lines.iter().any(|l| l.starts_with("ALARM")), "not stuck yet: {lines:?}");
        assert_eq!(new_steps(&d), vec![], "waits while guard may clear");

        let lines = d.round(1_000 + after).await.unwrap();
        assert!(lines.iter().any(|l| l.starts_with("ALARM") && l.contains(&e(4).0.to_string()) && l.contains("get nothing new")), "{lines:?}");
        assert_eq!(new_steps(&d), vec![change(&[1, 2, 3], &[])], "cancelled stuck incoming learner");
        assert_eq!(recorded(&d, &tx).await, (vec![1, 2, 3], vec![]));
    }

    /// Too many read-only servers stuck at once (with none, or fewer than the
    /// limit, silent) suppresses stuck replacement and logs the `Waits::Replicas`
    /// alarm.
    #[tokio::test]
    async fn many_stuck_read_replicas_raise_the_replicas_alarm() {
        let after = cfg().replace_after_ms;
        let (mut d, tx) = dc_of_four(cfg()).await;
        d.mover.cluster.voters.insert(dc1(1), vec![e(1), e(2), e(3)]);
        let replicas = [11, 12, 13];
        let with_them = GroupMembers { voters: vec![e(1), e(2), e(3)], learners: replicas.map(e).to_vec(), restored: None };
        d.mover.map.put(&d.mover.keys.group_key(dc1(1)), &group_value(&with_them)).await.unwrap();
        tx.send_modify(|v| {
            let v = Arc::make_mut(v);
            v.groups.insert(dc1(1), with_them);
            for n in [11, 12, 13, 14] {
                v.peers.insert(e(n), format!("h{n}:1"));
                v.helpers.insert(e(n), format!("h{n}:2"));
                v.readers.insert(e(n), String::new());
            }
        });
        let c = &mut d.mover.cluster;
        c.statuses.insert(e(1), leads(1, &[1, 2, 3], &replicas).into_iter().map(|s| GroupStatus { replicas: 3, ..s }).collect());
        c.statuses.insert(e(11), vec![status(1, Role::Learner, 1, 0)]);
        c.statuses.insert(e(12), vec![status(1, Role::Learner, 1, 0)]);
        c.statuses.insert(e(13), vec![status(1, Role::Learner, 1, 5_000)]);
        c.statuses.insert(e(14), vec![]);
        d.round(1_000).await.unwrap();
        assert_eq!(new_steps(&d), vec![]);
        // 0 gone, 2 stuck of 3: replacement suppressed AND alarm logged.
        let lines = d.round(1_000 + after).await.unwrap();
        assert_eq!(new_steps(&d), vec![]);
        assert!(lines.iter().any(|l| l.contains("ALARM: 2 servers with read replicas are gone or cut off at once")), "{lines:?}");
        // 1 gone (11) + 1 stuck (12) of 3: gone 11 IS replaced on 14, AND alarm logged for 2.
        d.mover.cluster.statuses.remove(&e(11));
        d.round(1_000 + after + 10_000).await.unwrap();
        assert_eq!(new_steps(&d), vec![]);
        let lines = d.round(1_000 + 2 * after + 10_000).await.unwrap();
        assert!(lines.iter().any(|l| l.contains("ALARM: 2 servers with read replicas are gone or cut off at once")), "{lines:?}");
        assert!(new_steps(&d).contains(&change(&[1, 2, 3], &[11, 12, 13, 14])));
    }

    #[test]
    fn read_only_engines_gone_at_once_are_not_replaced() {
        let mut view = view_of_four();
        for n in 11..=31 {
            view.peers.insert(e(n), format!("h{n}:1"));
            view.readers.insert(e(n), String::new());
            view.groups.insert(dc1(n), GroupMembers { voters: vec![e(1), e(2), e(3)], learners: vec![e(n)], restored: None });
        }
        let stuck = |n: u64| BTreeMap::from([(dc1(n), BTreeSet::from([e(n)]))]);
        let gone = |view: &ClusterView, n: u64| gone_readers(view, |r| (11..11 + n).contains(&r.number()), &BTreeMap::new());
        assert_eq!(gone_readers(&view, |r| r == e(11), &stuck(12)), GoneReaders { gone: BTreeSet::from([e(11)]), replace_stuck: true, too_many: None });
        let two = BTreeSet::from([e(11), e(12)]);
        assert_eq!(gone_readers(&view, |r| two.contains(&r), &stuck(13)), GoneReaders { gone: two.clone(), replace_stuck: false, too_many: Some(3) }, "one that gets nothing holds up only its like");
        assert_eq!(gone(&view, 2), GoneReaders { gone: two, replace_stuck: true, too_many: None });
        assert_eq!(gone(&view, 3), GoneReaders { gone: BTreeSet::new(), replace_stuck: false, too_many: Some(3) });
        // Three engines on two servers, and one that is emptied anyway.
        view.peers.insert(e(12), "h11:2".into());
        assert_eq!((gone(&view, 3).gone.len(), gone(&view, 3).too_many), (3, None));
        view.drains.insert(e(14), String::new());
        assert_eq!((gone(&view, 4).gone.len(), gone(&view, 4).too_many), (3, None));
        // One server of two, with all its engines.
        view.groups.retain(|g, m| m.learners.is_empty() || g.number() <= 14);
        view.drains.clear();
        view.peers.extend([(11, 1), (12, 1), (13, 2), (14, 2)].map(|(n, r)| (e(n), format!("r{r}:{n}"))));
        assert_eq!(gone(&view, 2), GoneReaders { gone: BTreeSet::from([e(11), e(12)]), replace_stuck: true, too_many: None });
    }

    /// A server of voters is gone and there is no other, for as long as that
    /// takes. So are two of three servers with read replicas: the operator is
    /// told of both, each once a minute.
    #[tokio::test]
    async fn an_alarm_that_lasts_does_not_silence_another() {
        let (mut d, tx) = dc_of_four(cfg()).await;
        let replicas = [11, 12, 13];
        let with_them = GroupMembers { voters: vec![e(1), e(2), e(3)], learners: replicas.map(e).to_vec(), restored: None };
        d.mover.map.put(&d.mover.keys.group_key(dc1(1)), &group_value(&with_them)).await.unwrap();
        tx.send_modify(|v| {
            let v = Arc::make_mut(v);
            v.peers.remove(&e(4));
            v.helpers.remove(&e(4));
            v.groups.insert(dc1(1), with_them);
            for n in replicas {
                v.peers.insert(e(n), format!("h{n}:1"));
                v.helpers.insert(e(n), format!("h{n}:2"));
                v.readers.insert(e(n), String::new());
            }
        });
        let c = &mut d.mover.cluster;
        c.statuses.insert(e(1), leads(1, &[1, 2, 3], &replicas).into_iter().map(|s| GroupStatus { replicas: 3, ..s }).collect());
        c.statuses.insert(e(13), vec![status(1, Role::Learner, 1, 5_000)]);
        c.statuses.retain(|n, _| ![e(3), e(4)].contains(n));
        d.round(1_000).await.unwrap();
        let mut said = [0, 0];
        for ten_s in 0..13 {
            for line in d.round(1_000 + cfg().replace_after_ms + ten_s * 10_000).await.unwrap() {
                said[0] += usize::from(line.contains("no engine on another server"));
                said[1] += usize::from(line.contains("2 servers with read replicas are gone"));
            }
        }
        assert_eq!(said, [3, 3], "at 0, 60 and 120 s");
    }

    /// Two servers of a group's three are lost for good, or the engine of a
    /// group of one voter is, though its helper runs: nobody serves the group,
    /// and only an operator can change that. He is told once a minute.
    #[tokio::test]
    async fn groups_without_a_leader_are_an_alarm_each_minute() {
        let (mut d, tx) = dc_of_four(cfg()).await;
        let has = |voters: &[u64], restored| GroupMembers { voters: voters.iter().map(|n| e(*n)).collect(), learners: vec![], restored };
        tx.send_modify(|v| Arc::make_mut(v).groups.extend([(dc1(2), has(&[4], None)), (dc1(3), has(&[4], Some(dc1(4)))), (dc1(5), has(&[], None))]));
        let mut said = Vec::new();
        let mut at = 1_000;
        let mut round = async |d: &mut Driver<FakeCluster, MemCoord>, ms: u64| {
            for _ in 0..ms / 10_000 {
                at += 10_000;
                said.extend(d.round(at).await.unwrap().into_iter().filter(|l| l.contains("have no leader")));
            }
            std::mem::take(&mut said)
        };
        // An election, and a leader again.
        assert_eq!(round(&mut d, LEADERLESS_MS).await, Vec::<String>::new());
        let leads = d.mover.cluster.statuses.insert(e(1), vec![]).unwrap();
        let told = round(&mut d, 60_000).await;
        assert!(told.len() == 1 && told[0].contains("1 groups") && told[0].contains(&format!("group {} is one", dc1(2).0)), "{told:?}");
        d.mover.cluster.statuses.insert(e(1), leads);
        round(&mut d, 60_000).await;
        d.mover.cluster.statuses.insert(e(1), vec![]);
        d.mover.cluster.statuses.remove(&e(2));
        assert!(round(&mut d, LEADERLESS_MS).await.iter().all(|l| l.contains("1 groups")), "group 1 had one until now");
        let told = round(&mut d, 120_000).await;
        assert!(told.len() == 2 && told.iter().all(|l| l.contains("ALARM: 2 groups")), "{told:?}");
    }

    /// The home move of a key of group 1 waits for the other DC, which may be
    /// cut off for long. An engine that is emptied loses its copy of the group
    /// all the same. A vshard's move between groups is over soon.
    #[tokio::test]
    async fn a_keys_home_move_does_not_keep_a_copy_on_an_emptied_engine() {
        let key = MoveUnit::Key(Key::new(0, 42));
        for unit in [key, MoveUnit::VShard(VShardId(1))] {
            let (mut d, tx) = dc_of_four(cfg()).await;
            d.round(1_000).await.unwrap();
            let dcs = (unit == key).then_some((DcId(1), DcId(2)));
            let open = MoveIntent { unit, from: dc1(1), to: GroupId(9), epoch: 3, dcs, dir: "app".into(), object: None };
            d.mover.map.put(&d.mover.keys.move_key(unit), &intent_value(&open)).await.unwrap();
            tx.send_modify(|v| Arc::make_mut(v).drains.extend([(e(3), String::new())]));
            d.round(2_000).await.unwrap();
            let added = new_steps(&d).contains(&change(&[1, 2, 3], &[4]));
            assert_eq!(added, unit == key, "{unit:?}");
        }
    }

    /// What nobody would carry out is refused, and leaves no mark behind.
    #[tokio::test]
    async fn an_engine_is_emptied_only_if_it_exists_and_its_copies_can_go() {
        let (map, keys) = (MemCoord::new(), EtcdKeys::default());
        let key = node_key(keys.drains_prefix(), e(4));
        works_on(&map, &keys, e(5));
        let why = set_drained(&map, &keys, e(4), true).await.unwrap_err();
        assert!(why.contains("no engine"), "{why}");
        map.seed(&node_key(keys.peers_prefix(), e(4)), "h4:1");
        map.seed(&node_key(keys.helpers_prefix(), e(4)), "h4:2");
        map.seed(&node_key(keys.voters_prefix(), e(4)), "1");
        let why = set_drained(&map, &keys, e(4), true).await.unwrap_err();
        assert!(why.contains("by hand") && why.contains("voters = 3"), "{why}");
        assert_eq!(map.get(&key).await.unwrap(), None);
        map.seed(&node_key(keys.voters_prefix(), e(4)), "3");
        set_drained(&map, &keys, e(4), true).await.unwrap();
        assert_eq!(map.get(&key).await.unwrap(), Some(String::new()));
        set_drained(&map, &keys, e(4), false).await.unwrap();
        // Of an engine that is gone it is the operator's word that it stays so.
        map.seed(&node_key(keys.voters_prefix(), e(4)), "1");
        map.delete(&node_key(keys.helpers_prefix(), e(4))).await.unwrap();
        set_drained(&map, &keys, e(4), true).await.unwrap();
        assert_eq!(map.get(&key).await.unwrap(), Some(String::new()));
        // A mark goes whatever it names.
        map.delete(&node_key(keys.peers_prefix(), e(4))).await.unwrap();
        set_drained(&map, &keys, e(4), false).await.unwrap();
        assert_eq!(map.get(&key).await.unwrap(), None);
    }

    /// A drain and a rescue are the planner's work: where none is there the
    /// operator hears it at once, and no request stays behind.
    #[tokio::test]
    async fn a_drain_and_a_rescue_are_refused_where_no_planner_is_at_work() {
        let (map, keys) = (MemCoord::new(), EtcdKeys::default());
        map.seed(&node_key(keys.peers_prefix(), e(4)), "h4:1");
        map.seed(&node_key(keys.helpers_prefix(), e(5)), "h5:2");
        let (drain, rescue) = (node_key(keys.drains_prefix(), e(4)), keys.rescue_key(dc1(1)));
        for lock in [None, Some(String::new()), Some(format!("{} 3", e(6).0))] {
            lock.iter().for_each(|v| map.seed(keys.planner_lock(), v));
            for refused in [set_drained(&map, &keys, e(4), true).await, set_rescue(&map, &keys, dc1(1), Some(e(5))).await] {
                assert!(refused.as_ref().is_err_and(|why| why.contains("[planner]")), "{lock:?}: {refused:?}");
            }
            assert_eq!((map.get(&drain).await.unwrap(), map.get(&rescue).await.unwrap()), (None, None));
        }
        // The helper of engine 5 has the lock, or the admin tool.
        for holder in [e(5), NodeId(0)] {
            map.seed(keys.planner_lock(), &format!("{} 3", holder.0));
            set_drained(&map, &keys, e(4), true).await.unwrap();
            set_rescue(&map, &keys, dc1(1), Some(e(5))).await.unwrap();
        }
        // Nobody has to be there to take them back.
        map.delete(keys.planner_lock()).await.unwrap();
        set_drained(&map, &keys, e(4), false).await.unwrap();
        set_rescue(&map, &keys, dc1(1), None).await.unwrap();
        assert_eq!((map.get(&drain).await.unwrap(), map.get(&rescue).await.unwrap()), (None, None));
    }

    /// A helper that held the lock comes back with its planner off: it is not
    /// taken for one at work.
    #[tokio::test(start_paused = true)]
    async fn a_helper_without_a_planner_lets_its_old_lock_go() {
        let map = Arc::new(MemCoord::new());
        let keys = EtcdKeys::default();
        for (holder, kept) in [(e(5), false), (e(6), true)] {
            let lock = format!("{} 3", holder.0);
            map.seed(keys.planner_lock(), &lock);
            let m = Mover { cluster: FakeCluster::default(), map: map.clone(), keys: keys.clone(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
            let d = Driver::new(m, plinth_directory::static_view(ClusterView::default()).1, e(5), cfg());
            let _ = tokio::time::timeout(Duration::from_secs(5), settle_notes(d)).await;
            assert_eq!(map.get(keys.planner_lock()).await.unwrap(), Some(if kept { lock } else { String::new() }));
        }
    }

    /// Engines that differ in the voters of a group: an operator is on the way
    /// from one to three, or made a mistake. He hears of it each minute.
    #[tokio::test]
    async fn engines_that_differ_in_the_voters_of_a_group_are_an_alarm_each_minute() {
        let (mut d, tx) = dc_of_four(cfg()).await;
        tx.send_modify(|v| Arc::make_mut(v).runs_with.extend([(e(4), Voters::ONE)]));
        let mut alarms = Vec::new();
        for now in [100_000, 130_000, 160_000] {
            let lines = d.round(now).await.unwrap();
            alarms.push(lines.iter().filter(|l| l.starts_with("ALARM") && l.contains(&format!("[{}] run voters = 1", e(4).0))).count());
        }
        assert_eq!(alarms, [1, 0, 1]);
        tx.send_modify(|v| Arc::make_mut(v).runs_with.extend([(e(4), Voters::THREE)]));
        assert!(!d.round(300_000).await.unwrap().iter().any(|l| l.contains("voters = 1")));
    }

    #[test]
    fn a_member_counts_as_what_it_says_of_itself() {
        let mut view = view_of_four();
        let guarded = GroupStatus { tail_guard: true, ..status(1, Role::Keeper, 1, 5_000) };
        let told = |leader: Vec<GroupStatus>, two: Vec<GroupStatus>| vec![(e(1), leader), (e(2), two), (e(4), vec![])];
        let of = |view: &ClusterView, two| copies_of(view, &told(leads(1, &[1, 2, 3], &[]), two), &BTreeSet::new(), |_| false, &BTreeMap::new(), 1_000);
        let caught_up = |c: &Copies| c.groups[&dc1(1)].caught_up.iter().map(|n| n.number()).collect::<Vec<_>>();
        assert_eq!(caught_up(&of(&view, vec![status(1, Role::Keeper, 1, 4_000)])), vec![1, 2]);
        assert_eq!(caught_up(&of(&view, vec![status(1, Role::Keeper, 1, 3_999)])), vec![1], "behind");
        assert_eq!(caught_up(&of(&view, vec![guarded])), vec![1], "its log had damage");
        let c = of(&view, vec![]);
        assert_eq!(c.groups[&dc1(1)].leader, Some(e(1)));
        assert_eq!(c.groups[&dc1(1)].absent, BTreeSet::from([e(2)]), "engine 3 did not answer");
        let changing = told(vec![status(1, Role::Leader, 1, 5_000)], vec![]);
        assert_eq!(copies_of(&view, &changing, &BTreeSet::new(), |_| false, &BTreeMap::new(), 1_000).groups[&dc1(1)].leader, None, "left alone while its members change");
        assert_eq!(unrecorded(&view, &changing), BTreeMap::new());
        let presence = |c: &Copies| c.engines.values().map(|e| e.presence).collect::<Vec<_>>();
        assert_eq!(presence(&c), vec![Presence::Up, Presence::Up, Presence::Down, Presence::Up]);
        view.drains.insert(e(3), String::new());
        assert_eq!(presence(&of(&view, vec![]))[2], Presence::Gone, "nobody waits for an engine that is to go");
        view.readers.insert(e(4), String::new());
        assert!(!of(&view, vec![]).engines.contains_key(&e(4)), "a read-only engine");
        // Its learners are no copies on their way, nor are other DCs'.
        let other = NodeId((2 << GroupId::DC_SHIFT) | 9);
        let mut leader = leads(1, &[1, 2, 3], &[4]);
        leader[0].members.as_mut().unwrap().learners.push(other);
        let told = vec![(e(1), leader)];
        assert_eq!(copies_of(&view, &told, &BTreeSet::new(), |_| false, &BTreeMap::new(), 1_000).groups[&dc1(1)].incoming, vec![]);
        assert_eq!(unrecorded(&view, &told)[&dc1(1)].learners, vec![e(4), other]);
    }

    /// A stuck absent read replica is still retried with `CreateGroup` when no
    /// spare read-only engine can replace it, while a drained replica still
    /// leaves first and a spare engine still replaces it when available.
    #[test]
    fn a_stuck_absent_read_replica_is_retried_when_no_spare_exists() {
        let ids = |r: &[u64]| r.iter().map(|n| NodeId(*n)).collect::<Vec<_>>();
        let has = |r: &[u64], want: u8| GroupView { replicas: ids(r), want_replicas: want, ..group(&[1, 2, 3], 1, 0, &[], 4) };
        // Single read-only engine 11: stuck and absent (answered without the group).
        let mut s = with_readers(snap(vec![has(&[11], 1)], 3), 1, 1);
        s.answered.insert(NodeId(11));
        s.stuck.insert(dc1(1), ids(&[11]).into_iter().collect());
        assert_eq!(replica_decisions(&replica_changes(&s, &BTreeSet::new(), 1_000)), vec![(1, 11, true)]);
        // Drained engine is not restarted; it is removed instead.
        s.drained.insert(NodeId(11));
        s.closed.insert(NodeId(11));
        assert_eq!(replica_decisions(&replica_changes(&s, &BTreeSet::new(), 1_000)), vec![(1, 11, false)]);
        // Two engines (11 drained, 12 stuck and absent), want = 2, no spare:
        // drained 11 leaves first.
        let mut s = with_readers(snap(vec![has(&[11, 12], 2)], 3), 2, 2);
        s.answered.extend([NodeId(11), NodeId(12)]);
        s.drained.insert(NodeId(11));
        s.closed.insert(NodeId(11));
        s.stuck.insert(dc1(1), ids(&[12]).into_iter().collect());
        assert_eq!(replica_decisions(&replica_changes(&s, &BTreeSet::new(), 1_000)), vec![(1, 11, false)]);
        // Once a spare engine 12 exists, it replaces stuck 11 instead of retrying 11.
        let mut s = with_readers(snap(vec![has(&[11], 1)], 3), 2, 2);
        s.answered.extend([NodeId(11), NodeId(12)]);
        s.stuck.insert(dc1(1), ids(&[11]).into_iter().collect());
        assert_eq!(replica_decisions(&replica_changes(&s, &BTreeSet::new(), 1_000)), vec![(1, 12, true)]);
        // Once replacement 12 is present and catching up (`staying.len() == want`),
        // stuck absent 11 is not retried.
        let mut s = with_readers(snap(vec![has(&[11, 12], 1)], 3), 2, 2);
        s.answered.extend([NodeId(11), NodeId(12)]);
        s.groups.get_mut(&dc1(1)).unwrap().members.insert(NodeId(12), (LogIndex(0), false));
        s.stuck.insert(dc1(1), ids(&[11]).into_iter().collect());
        assert_eq!(replica_decisions(&replica_changes(&s, &BTreeSet::new(), 1_000)), vec![]);
    }

    /// A 1-voter group on a `Voters::ONE` engine whose Raft learners changed
    /// (e.g. a crash between `ChangeMembers` and `record` in `replica_step`)
    /// is still reconciled into etcd by `unrecorded` / `Driver::round`, while
    /// restored or empty (`RESERVED`) groups are skipped.
    #[tokio::test]
    async fn unrecorded_reconciles_one_voter_groups_on_voters_one_engines() {
        let mut view = view_of_four();
        runs(&mut view, Voters::ONE);
        view.readers.insert(e(4), String::new());
        // Group 1 on Voters::ONE engine 1: etcd still lists removed replica 4.
        view.groups.insert(dc1(1), GroupMembers { voters: vec![e(1)], learners: vec![e(4)], restored: None });
        // Restored and empty-voter groups must not be touched by `unrecorded`.
        view.groups.insert(dc1(2), GroupMembers { voters: vec![], learners: vec![], restored: Some(dc1(3)) });
        view.groups.insert(dc1(3), GroupMembers { voters: vec![], learners: vec![], restored: None });
        let leader_of = |g: u64, voters: &[u64], learners: &[u64]| GroupStatus {
            members: Some(Members { voters: voters.iter().map(|n| e(*n)).collect(), learners: learners.iter().map(|n| e(*n)).collect() }),
            ..status(g, Role::Leader, 1, 5_000)
        };
        let removed = vec![(e(1), vec![leader_of(1, &[1], &[]), leader_of(2, &[1], &[]), leader_of(3, &[1], &[])])];
        let diff = unrecorded(&view, &removed);
        assert_eq!(diff.keys().copied().collect::<Vec<_>>(), vec![dc1(1)]);
        assert_eq!(diff[&dc1(1)], GroupMembers { voters: vec![e(1)], learners: vec![], restored: None });

        // Also works in the add direction and end-to-end through `Driver::round`.
        let (mut d, tx) = dc_of_four(cfg()).await;
        let stale = GroupMembers { voters: vec![e(1)], learners: vec![e(4)], restored: None };
        d.mover.map.put(&d.mover.keys.group_key(dc1(1)), &group_value(&stale)).await.unwrap();
        d.mover.cluster.statuses.insert(e(1), leads(1, &[1], &[]));
        for n in [2, 3, 4] {
            d.mover.cluster.statuses.insert(e(n), vec![]);
        }
        tx.send_modify(|v| {
            let v = Arc::make_mut(v);
            runs(v, Voters::ONE);
            v.readers.insert(e(4), String::new());
            v.groups.insert(dc1(1), stale);
        });
        d.round(1_000).await.unwrap();
        assert_eq!(recorded(&d, &tx).await, (vec![1], vec![]));
        // And when a replica was added in Raft before etcd recorded it.
        d.mover.cluster.statuses.insert(e(1), leads(1, &[1], &[4]));
        d.round(2_000).await.unwrap();
        assert_eq!(recorded(&d, &tx).await, (vec![1], vec![4]));
    }

    /// `Driver::settle_arrived` must not treat `CoreError::Moved` (returned
    /// while the key's vshard is `Frozen` or `Inactive`) as a completed
    /// activation, and must skip keys whose vshard has an open move intent,
    /// so `arrived/<key>` stays until `Admin::Activate` actually succeeds.
    #[tokio::test]
    async fn settle_arrived_retries_moved_and_skips_moving_vshard() {
        let key = Key::new(0, 42);
        let unit = MoveUnit::Key(key);
        let epoch = plinth_core::DirEpoch(4);
        let activate = Admin::Activate { group: dc1(1), unit, epoch: epoch.0 };

        // Part A: `CoreError::Moved` retries instead of caching `self.arrived`
        // and deleting `arrived/<key>` after the next snapshot.
        let mut c = fake();
        c.says.push((activate.clone(), "Moved { epoch: MapEpoch(1) }".into()));
        let mut view = view_for(&c);
        view.map.insert(key.vshard(), (dc1(1), MapEpoch(1)));
        let (_tx, rx) = plinth_directory::static_view(view);
        let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
        m.map.put(&arrived_key(&m.keys, key), &arrived_value(epoch)).await.unwrap();
        let mut d = Driver { clock: || 1_000, ..Driver::new(m, rx, NodeId(7), cfg()) };

        for (first, end) in [(1, 100), (1, 120), (121, 130)] {
            let log = round_at(&mut d, 1, first, end).await;
            assert!(log.iter().any(|l| l.contains("did not activate it yet")), "{log:?}");
            assert!(d.arrived.is_empty(), "Moved must not mark key activated");
            assert_eq!(arrived_keys(&d.mover.map, &d.mover.keys).await.unwrap(), vec![(key, epoch)]);
        }
        // Once the vshard is Active again, `Activate` succeeds and the note
        // clears only after the log trims past that activation.
        d.mover.cluster.says.clear();
        round_at(&mut d, 1, 121, 140).await;
        assert_eq!(d.mover.cluster.steps(), vec![activate.clone()]);
        assert_eq!(arrived_keys(&d.mover.map, &d.mover.keys).await.unwrap(), vec![(key, epoch)]);
        round_at(&mut d, 1, 121, 150).await;
        assert_eq!(arrived_keys(&d.mover.map, &d.mover.keys).await.unwrap(), vec![(key, epoch)]);
        round_at(&mut d, 1, 151, 160).await;
        assert!(arrived_keys(&d.mover.map, &d.mover.keys).await.unwrap().is_empty());

        // Part B: an open vshard move skips `Admin::Activate` for keys in that vshard.
        let c = fake();
        let mut view = view_for(&c);
        view.map.insert(key.vshard(), (dc1(1), MapEpoch(1)));
        let (_tx, rx) = plinth_directory::static_view(view.clone());
        let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::from_secs(1) };
        m.map.put(&arrived_key(&m.keys, key), &arrived_value(epoch)).await.unwrap();
        let vshard_move = MoveIntent {
            unit: MoveUnit::VShard(key.vshard()),
            from: dc1(1),
            to: dc1(2),
            epoch: 2,
            dcs: None,
            dir: String::new(),
            object: None,
        };
        let move_k = m.keys.move_key(vshard_move.unit);
        m.map.put(&move_k, &intent_value(&vshard_move)).await.unwrap();
        let mut d = Driver { clock: || 1_000, ..Driver::new(m, rx, NodeId(7), cfg()) };
        let statuses = vec![(NodeId(1), vec![GroupStatus { first_index: LogIndex(1), ..status(1, Role::Leader, 1, 100) }])];
        let mut log = Vec::new();
        d.settle_arrived(&view, &statuses, &mut log).await.unwrap();
        assert!(d.mover.cluster.steps().is_empty(), "must skip while vshard is moving: {:?}", d.mover.cluster.steps());
        assert!(d.arrived.is_empty());
        assert_eq!(arrived_keys(&d.mover.map, &d.mover.keys).await.unwrap(), vec![(key, epoch)]);

        // Once the vshard move intent is cleared, `settle_arrived` activates the key.
        d.mover.map.delete(&move_k).await.unwrap();
        d.settle_arrived(&view, &statuses, &mut log).await.unwrap();
        assert_eq!(d.mover.cluster.steps(), vec![activate]);
    }
}
