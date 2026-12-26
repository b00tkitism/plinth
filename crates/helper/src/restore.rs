//! Groups that lost their voters, started again as new ones: 1-voter groups
//! whose engine died, and groups of three an operator rescues from their
//! last copy.
//!
//! **Rescue.** Two of a group's three voters are gone for good. No program
//! can know that, so an operator says it (`rescues/<G>`, [`Lost::asked`]) and
//! names the engine with the third copy. The new group starts there, from
//! the newest snapshot and that copy's log, and gets its other two copies
//! as any group does (`plinth_core::copies`). It is refused while one of the
//! other voters has a helper, or the last one hears from any: then the group
//! may still work. The steps are a restore's, below. If every voter is gone,
//! as in a group of one, the operator names any other engine.
//!
//! **Detector.** A group with one voter is due once that voter's helper has
//! been missing from etcd (its registration lease ran out) for the
//! `restore_after_ms` it recorded (`fence`), without a break, whether it owns
//! vshards or not. A break that nobody saw is known by the lease of its last
//! registration. Not while many servers are gone at once: those come back
//! (`Detector::due`). The decision is a pure function of the etcd view and a
//! clock.
//!
//! **Restore** ([`restore`]), run by the planner, every step repeatable
//! from the restore record `restores/<G>` (the claim, then the alarm):
//! 1. Claim: create the record (new group G2, its engine, the old voter)
//!    and G2's record with no members, in one etcd transaction: the id is
//!    G2's alone, and nothing uses G2 yet.
//! 2. On G2's engine's helper: G's newest snapshot S in S3, merged and
//!    regrouped, stored as G2's base at S with G's side part there
//!    ([`store_base`]); S goes into the record. The base also names the keys
//!    whose home left the DC (`left/`): S may be from before G let one go. With no snapshot the
//!    restore stops here, and G is untouched.
//! 3. Fence the old member: G's record loses its members and names G2,
//!    unless the voter's helper registered since G was found due, and G2's
//!    record gets its engine as voter. An old voter's helper, if
//!    it returns, drops G before its engine gets a map (`link`), and passes
//!    on no upload of G. A record not fenced yet whose voter is due again
//!    is renewed, or replaced by a new claim if it has a base (see
//!    `claim`).
//! 4. `Admin::RestoreGroup` on that engine: G2 starts from S. If G2 was lost in
//!    turn since, the restore goes on in the last group of that chain, once it
//!    runs ([`Heir`]).
//! 5. Each vshard of G in the map is swapped from `(G, e)` to `(G2, e+1)`
//!    and G2 serves it from `Unfreeze` at e+1, as after an aborted move.
//!    A vshard G2's snapshot does not hold (it came to G after S) is left
//!    unserved and named in the alarm.
//! 6. The record is marked done, and the alarm logged.
//!
//! Writes G applied after S are lost (in a rescue: those the last copy had
//! not got), and so are the outbox items they made. G's streams, both ways,
//! are handed to G2 without a step here: G2 adopts its restored streams
//! before it serves (`StreamEpoch::Adopt`), and every engine retargets its
//! streams with G once its helper sends
//! `DropGroup { G, to: G2 }`, which it does from the fence on
//! (`docs/DESIGN.md`, "Stream handover").

use crate::cluster::{self, Cluster};
use crate::config::RESTORE_AFTER_MIN_MS;
use crate::coord::Coord;
use crate::files::{file_crc, object_key, object_prefix, parse_object_key, parse_side_key, side_key, tmp_path, Kind};
use crate::jobs::{list_all, list_until, merge_chain, put_and_verify, side_is_over, stored_side, Backoff, FetchFailed, Put, PutRule};
use crate::mover::Mover;
use crate::planner::{host_of, next_group_id, placement, servers_of};
use crate::proto::{FreeId, SnapEnd, NO_ANSWER};
use crate::store::{unix_ms, verifies, ObjectStore};
use plinth_core::control::{Admin, Role};
use plinth_core::copies::{self, Refused};
use plinth_core::{DcId, GroupId, LeftKey, LogIndex, LogTime, MapEpoch, MoveUnit, NodeId, VShardId};
use plinth_directory::keys::{group_value, join_nodes, node_key, parse_group_value, restore_value, EtcdKeys, GroupMembers, MoveIntent, RestoreRecord};
use plinth_directory::ClusterView;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::time::Instant;

/// A 1-voter group whose voter's helper is missing.
#[derive(Debug)]
struct Missing {
    voter: NodeId,
    /// The lease of the last registration of that helper.
    lease: Option<String>,
    /// Since when, by `Detector::looked_ms`.
    since: u64,
    /// There is nothing in S3 to start the group from (`Detector::nothing_stored`).
    stored_nothing: bool,
}

/// Which 1-voter groups lost their voter, and since when.
#[derive(Debug, Default)]
pub struct Detector {
    missing: BTreeMap<GroupId, Missing>,
    /// Since when, by `looked_ms`, no more servers are gone than break at once
    /// ([`Self::too_many_gone`]).
    few_since: Option<u64>,
    /// So many are, and a group waits longer than its time for that.
    held_back: Option<usize>,
    /// Engines that are gone and may serve their groups for ever.
    unfenced: BTreeSet<NodeId>,
    /// The time that passed between looks ([`Self::due`]).
    looked_ms: u64,
    /// When the last one was, if the time since then counts.
    last_look: Option<u64>,
    /// There was one in this round.
    looked: bool,
}

impl Detector {
    /// A round begins. If the last one ended before its look, etcd was away or
    /// put back from an older copy: a server that was up could not say so. Then
    /// the time from the look before to the next one does not count.
    pub fn round_begins(&mut self) {
        if !std::mem::take(&mut self.looked) {
            self.last_look = None;
        }
    }

    /// The time that counts, at a look at `now_ms`.
    fn look(&mut self, now_ms: u64) -> u64 {
        self.looked = true;
        let last = self.last_look.replace(now_ms).unwrap_or(now_ms);
        self.looked_ms += now_ms.saturating_sub(last);
        self.looked_ms
    }

    /// The 1-voter groups of `view` whose voter's helper has been missing at
    /// `now_ms` for as long as it had recorded (`ClusterView::fenced_after`),
    /// with that voter: its engine serves none of them any more. Without a
    /// record it may for ever: no group of it is due, and after `after_ms` the
    /// operator is told (`alarms`). A voter that was back, seen here or not
    /// (`ClusterView::leases`), a group that changed voter or left the view,
    /// starts over. A group that owns no vshard is due too: what those it had
    /// sent may still wait in its queues, and until that is delivered their new
    /// groups hold back all they send since (`Drained`).
    ///
    /// Servers that are gone together are in their boot after a power cut, or
    /// cut off: they have all their data, which a restore would give up. While
    /// more are gone than break at once no group is due, but those of an engine
    /// an operator drains: it will not come back. Once few are gone again the
    /// wait starts over: the last servers of a power cut may need as long as any.
    pub fn due(&mut self, view: &ClusterView, now_ms: u64, after_ms: u64) -> Vec<(GroupId, NodeId)> {
        let now = self.look(now_ms);
        let lone_missing: BTreeMap<GroupId, NodeId> = lone_voters(view).filter(|(_, v)| !view.helpers.contains_key(v)).collect();
        self.missing.retain(|g, m| lone_missing.get(g) == Some(&m.voter) && view.leases.get(&m.voter) == m.lease.as_ref());
        let owners: BTreeSet<GroupId> = view.map.values().map(|(g, _)| *g).collect();
        let many = self.too_many_gone(view, &owners);
        self.few_since = many.is_none().then(|| self.few_since.unwrap_or(now));
        self.held_back = None;
        self.unfenced.clear();
        let mut due = Vec::new();
        for (g, v) in lone_missing {
            let new = || Missing { voter: v, lease: view.leases.get(&v).cloned(), since: now, stored_nothing: false };
            let missing = self.missing.entry(g).or_insert_with(new);
            // A shorter time than an engine may have is the word of an operator
            // that this one is gone. If it is not, its groups wait as any do.
            let fenced_after = view.fenced_after(v).map(|ms| if ms < RESTORE_AFTER_MIN_MS { after_ms.max(ms) } else { ms });
            let nothing_to_do = missing.stored_nothing && !owners.contains(&g);
            if now - missing.since < fenced_after.unwrap_or(after_ms) || nothing_to_do {
                continue;
            }
            let Some(after) = fenced_after else {
                self.unfenced.insert(v);
                continue;
            };
            let few_for_long = self.few_since.is_some_and(|since| now - since >= after);
            match few_for_long || view.drained(v) {
                true => due.push((g, v)),
                false => self.held_back = many,
            }
        }
        due
    }

    /// Why groups that lost their voter are not due, if an operator has to see
    /// to them.
    pub fn alarms(&self) -> Vec<String> {
        let many = self.held_back.map(|n| {
            format!("ALARM: {n} servers with groups of one voter are gone at once: none of these groups is restored by itself, as the servers have the newest writes; bring them back, or drain the engines that will not come back")
        });
        let unfenced = (!self.unfenced.is_empty()).then(|| {
            format!(
                "ALARM: the engines [{}] have groups of one voter and lost their helpers, but may still serve them (they run voters = 3, or restore_after_ms was 0 there, or no other engine was): none of these groups is restored by itself; bring the engines back, or stop them for good and ask for the rescue of each group",
                join_nodes(&self.unfenced.iter().copied().collect::<Vec<_>>())
            )
        });
        many.into_iter().chain(unfenced).collect()
    }

    /// `group`, which is due, has nothing in S3 to start it from. Until its voter
    /// is back it is not due without a vshard, and its server is not waited for.
    pub fn nothing_stored(&mut self, group: GroupId) {
        if let Some(m) = self.missing.get_mut(&group) {
            m.stored_nothing = true;
        }
    }

    /// How many of the servers that hold groups of one voter are gone, if those
    /// are more than break at once. Only servers whose return saves writes
    /// count, those of a group that owns a vshard and has anything to start
    /// from: a server that is gone for good may leave others behind for ever. A
    /// server is a host here, also in a small DC (`planner::servers_of`): its
    /// engines go together.
    fn too_many_gone(&self, view: &ClusterView, owners: &BTreeSet<GroupId>) -> Option<usize> {
        let counts = |g: &GroupId| owners.contains(g) && !self.missing.get(g).is_some_and(|m| m.stored_nothing);
        let holding: BTreeSet<NodeId> = lone_voters(view).filter(|(g, _)| counts(g)).map(|(_, v)| v).collect();
        let server = |n: &NodeId| view.peers.get(n).map_or_else(|| format!("node{}", n.0), |a| host_of(a).to_string());
        let servers = |which: &dyn Fn(&NodeId) -> bool| holding.iter().filter(|n| which(n)).map(server).collect::<BTreeSet<_>>().len();
        // One an operator empties is not a surprise.
        let gone = servers(&|n| !view.helpers.contains_key(n) && !view.drained(*n));
        copies::too_many_gone(gone, servers(&|_| true)).then_some(gone)
    }
}

/// The groups of one voter, with that voter.
fn lone_voters(view: &ClusterView) -> impl Iterator<Item = (GroupId, NodeId)> + '_ {
    view.groups.iter().filter_map(|(g, m)| match m.voters.as_slice() {
        [v] => Some((*g, *v)),
        _ => None,
    })
}

/// Whether the map gives `group` a vshard.
pub(crate) fn owns_any(view: &ClusterView, group: GroupId) -> bool {
    view.map.values().any(|(g, _)| *g == group)
}


/// How a group lost its voters, and where it starts again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Lost {
    /// The voters that are gone.
    pub gone: Vec<NodeId>,
    /// The engine an operator named: the one with the last copy, or, if that
    /// is lost too, one that is no voter. `None`: the best one with room.
    pub on: Option<NodeId>,
}

impl Lost {
    /// The rescue of `group` on engine `node`, an operator's word that its
    /// other voters are gone for good.
    pub fn asked(view: &ClusterView, group: GroupId, node: NodeId) -> Self {
        Self { gone: view.voters(group).iter().copied().filter(|v| *v != node).collect(), on: Some(node) }
    }

    /// Whether `m` is still the group that lost these voters.
    fn is_of(&self, m: &GroupMembers) -> bool {
        let here = |v: &NodeId| self.gone.contains(v) || self.on == Some(*v);
        !self.gone.is_empty() && self.gone.iter().all(|v| m.voters.contains(v)) && m.voters.iter().all(here) && m.restored.is_none()
    }
}

/// Whether group `from` may be rescued now: most of its voters are gone, no
/// helper of theirs is registered, and the engine named has the last copy,
/// which hears no leader, or none if every voter is gone.
async fn check_rescue<C: Cluster, K: Coord>(mover: &Mover<C, K>, view: &ClusterView, from: GroupId, lost: &Lost, node: NodeId) -> Result<(), String> {
    let voters = view.voters(from);
    if lost.gone.len() * 2 < voters.len() || lost.gone.is_empty() {
        return Err(format!("group {} has the voters {voters:?}: with {:?} gone the others go on by themselves", from.0, lost.gone));
    }
    if let Some(back) = lost.gone.iter().find(|n| view.helpers.contains_key(n)) {
        return Err(format!("engine {}, a voter of group {}, has a helper: it is not gone", back.0, from.0));
    }
    if !view.helpers.contains_key(&node) || view.read_only(node) {
        return Err(format!("engine {} has no helper, or holds read replicas only", node.0));
    }
    let statuses = mover.cluster.status_of(node).await?;
    let role = statuses.iter().find(|s| s.group == from).map(|s| s.role);
    match (role, voters.contains(&node)) {
        // (A learner is no voter: every voter is gone, and it goes on with what
        // it has, or with the snapshot if that is newer.)
        (Some(Role::NoLeader), _) | (None, false) => Ok(()),
        (None, true) => Err(format!("engine {} has no copy of group {}: to start from the newest snapshot name an engine that is no voter of it", node.0, from.0)),
        (Some(role), _) => Err(format!("engine {} is not cut off from the others of group {} (it is {role:?})", node.0, from.0)),
    }
}

/// The group that goes on for a lost one: the one it was restored as, or, if
/// that was lost in turn, the last of the groups restored since.
struct Heir {
    group: GroupId,
    voters: Vec<NodeId>,
    /// The lost group, and those between it and this one.
    lost: Vec<GroupId>,
}

/// Start group `from`, whose voters are `lost`, again as a new group on
/// another engine or on that of its last copy (the module doc's steps).
/// Resumes from the restore record. Returns the alarm line once done.
pub async fn restore<C: Cluster, K: Coord>(mover: &Mover<C, K>, view: &ClusterView, from: GroupId, lost: &Lost, refused: &mut Refused, now_ms: u64) -> Result<String, String> {
    let mut rec = claim(mover, view, from, lost, refused, now_ms).await?;
    if rec.done {
        return Ok(format!("group {} was restored as group {} already", from.0, rec.to.0));
    }
    if !fenced(view, from, &rec) {
        // Its helper makes the base alone, but once fenced the group starts on
        // this engine or on none: it has to run.
        mover.cluster.status_of(rec.node).await.map_err(|e| {
            refused.did_not_restore(rec.node);
            format!("engine {}: {e}", rec.node.0)
        })?;
        // Another engine is asked next, but for one an operator named, and one
        // that is still at it: the next round goes on waiting for that.
        base(mover, from, &mut rec).await.inspect_err(|e| {
            if !e.contains(NO_SNAPSHOT) && !e.contains(NO_ANSWER) {
                refused.did_not_restore(rec.node);
            }
        })?;
        fence(mover, view, from, lost, &rec).await?;
    }
    let deadline = Instant::now() + mover.step_timeout;
    let heir = match restored_in_turn(mover, view, from, &rec).await? {
        Some(heir) => heir,
        None => start(mover, view, from, &mut rec, deadline).await?,
    };
    freeze_leaving_keys(mover, from, &heir, deadline).await?;
    let unserved = take_vshards(mover, from, &heir, deadline).await?;
    unfreeze_undone_keys(mover, &heir, deadline).await?;
    activate_arrived_keys(mover, &heir, deadline).await?;
    let missing = match lost.on {
        None => "its writes after it are lost",
        Some(_) => "and that engine's log, if it had one: writes that copy had not got are lost (the engine logged from when on)",
    };
    let in_turn = if heir.group == rec.to { String::new() } else { format!("; group {} was lost in turn: its vshards go on in group {}", rec.to.0, heir.group.0) };
    let alarm = format!(
        "ALARM: group {} (voters gone: {}) restored as group {} on engine {} from its snapshot at {}: {missing}{in_turn}{}",
        from.0,
        join_nodes(&rec.gone),
        rec.to.0,
        rec.node.0,
        rec.end.map_or(0, |(index, _)| index.0),
        if unserved.is_empty() { String::new() } else { format!("; vshards not in that state, left unserved: {unserved:?}") }
    );
    let next = RestoreRecord { done: true, ..rec.clone() };
    // Etcd may have that, though its answer is lost: then nobody comes back here
    // to say this.
    cas_record(mover, from, &rec, &next).await.map_err(|e| format!("{alarm}; etcd did not confirm that this is done: {e}"))?;
    Ok(alarm)
}

/// How many times `step_timeout` one round waits for a base: a large group's
/// download may take minutes. Together below `lock_ttl_ms`.
const BASE_WAITS: u32 = 5;

/// Where the snapshot ends that the new group starts from. Its base is stored
/// now if it is not yet. The engine's helper is asked again at once if it does not
/// answer in time, as its job goes on, and an answer nobody waits for is lost.
async fn base<C: Cluster, K: Coord>(mover: &Mover<C, K>, from: GroupId, rec: &mut RestoreRecord) -> Result<SnapEnd, String> {
    if let Some(end) = rec.end {
        return Ok(end);
    }
    let mut waits = 1..BASE_WAITS;
    let end = loop {
        let asked = mover.cluster.restore_base_on(rec.node, from, rec.to, rec.replaces).await;
        if !asked.as_ref().is_err_and(|e| e.contains(NO_ANSWER) && waits.next().is_some()) {
            break asked.map_err(|e| format!("engine {}: {e}", rec.node.0))?;
        }
    };
    let next = RestoreRecord { end: Some(end), ..rec.clone() };
    cas_record(mover, from, rec, &next).await?;
    *rec = next;
    Ok(end)
}

/// The decision, once the base is stored: from here on the old members are
/// dropped wherever they return, and the new group's engine stays. Not if a gone
/// voter's helper registered since `view`, though it may be gone again: its
/// engine served the group (`link::Fence`).
async fn fence<C: Cluster, K: Coord>(mover: &Mover<C, K>, view: &ClusterView, from: GroupId, lost: &Lost, rec: &RestoreRecord) -> Result<(), String> {
    if let Some(g) = rec.replaces {
        release(mover, g).await?;
    }
    if let Some(node) = lost.on {
        check_rescue(mover, view, from, lost, node).await?;
    }
    let away = |v: &NodeId| {
        [(node_key(mover.keys.helpers_prefix(), *v), None), (node_key(mover.keys.leases_prefix(), *v), view.leases.get(v).cloned())]
    };
    let all_away: Vec<_> = rec.gone.iter().flat_map(away).collect();
    let gone = GroupMembers { voters: vec![], learners: vec![], restored: Some(rec.to) };
    cas_group(mover, from, |m| m.is_some_and(|m| lost.is_of(m)), &gone, |m| *m == gone, &all_away).await
}

/// The new group gets its engine as voter and starts there from its base. It has
/// more voters than that one only from its own leader: then it runs already.
async fn start<C: Cluster, K: Coord>(mover: &Mover<C, K>, view: &ClusterView, from: GroupId, rec: &mut RestoreRecord, deadline: Instant) -> Result<Heir, String> {
    let end = base(mover, from, rec).await?;
    let new = GroupMembers { voters: vec![rec.node], learners: vec![], restored: None };
    let runs = |m: &GroupMembers| m.voters.len() > 1;
    cas_group(mover, rec.to, |m| m == Some(&RESERVED), &new, |m| runs(m) || m.voters.contains(&rec.node), &[]).await?;
    let (_, now) = mover.record_of(rec.to).await?;
    let running = runs(&now);
    let heir = Heir { group: rec.to, voters: now.voters, lost: vec![from] };
    reachable(view, from, &heir)?;
    if !running {
        let first = Admin::RestoreGroup { group: rec.to, from, index: end.0, term: end.1 };
        cluster::step_each(&mover.cluster, &heir.voters, &first, deadline).await?;
    }
    Ok(heir)
}

/// Where the restore `rec` of `from` goes on if its new group was lost and
/// restored in turn, maybe more than once: in the last group. That one has all
/// the others had, and runs, once its own restore is over. `None`: the new group
/// is still the last.
async fn restored_in_turn<C: Cluster, K: Coord>(mover: &Mover<C, K>, view: &ClusterView, from: GroupId, rec: &RestoreRecord) -> Result<Option<Heir>, String> {
    let chain = mover.restores_of(rec.to).await?;
    let [earlier @ .., before, group] = chain.as_slice() else { return Ok(None) };
    if read_record(&mover.map, &mover.keys, *before).await?.is_some_and(|r| !r.done) {
        return Err(format!("group {} was lost in turn: this goes on once its restore as group {} is over", before.0, group.0));
    }
    let voters = mover.record_of(*group).await?.1.voters;
    let lost = [&[from], earlier, &[*before]].concat();
    let heir = Heir { group: *group, voters, lost };
    reachable(view, from, &heir)?;
    Ok(Some(heir))
}

/// The etcd record of a new group's id while its restore runs: no
/// members, so nothing else uses the group (`planner::dedicate` takes only
/// groups whose voters are up) and no other group gets the id.
const RESERVED: GroupMembers = GroupMembers { voters: vec![], learners: vec![], restored: None };

/// Attempts at a free group id for a new claim before giving up for this
/// round (each one lost to a group created meanwhile).
const CLAIM_TRIES: usize = 64;

/// The restore record of `from`: a fenced one to finish, or a claim to run.
///
/// A record not fenced yet is from an attempt that stopped before its fence,
/// maybe long ago with the voter back since: its claim is kept only while
/// nothing was stored for it (its time is renewed, and an engine that is gone
/// or failed lately replaced). One with a base is dropped, its new group's id left
/// reserved, and a new claim made, so the base is G's newest snapshot.
///
/// A new claim creates the record and the new group's reserved record in
/// one etcd transaction, at the first id free in etcd and in the stores after
/// the highest in `view` inside this DC's range, on the engine an operator named or the one
/// with the fewest voter slots.
async fn claim<C: Cluster, K: Coord>(
    mover: &Mover<C, K>,
    view: &ClusterView,
    from: GroupId,
    lost: &Lost,
    refused: &mut Refused,
    now_ms: u64,
) -> Result<RestoreRecord, String> {
    let key = mover.keys.restore_key(from);
    let now = mover.map.get(&mover.keys.group_key(from)).await.map_err(|e| e.to_string())?.and_then(|t| parse_group_value(&t));
    let old = read_record(&mover.map, &mover.keys, from).await?;
    if let Some(rec) = old.as_ref().filter(|r| r.done || now.as_ref().is_some_and(|m| m.restored == Some(r.to))) {
        return Ok(rec.clone());
    }
    // Read replicas and copies on their way end with the group.
    if !now.is_some_and(|m| lost.is_of(&m)) {
        return Err(format!("group {} is no longer that of the voters {} alone: not restored", from.0, join_nodes(&lost.gone)));
    }
    if let Some(node) = lost.on {
        check_rescue(mover, view, from, lost, node).await?;
    }
    let pick = |refused: &Refused| lost.on.map_or_else(|| place(view, refused), Ok);
    if let Some(before) = old.as_ref().filter(|r| r.end.is_none()) {
        let mut rec = before.clone();
        rec.at_ms = now_ms;
        rec.gone = lost.gone.clone();
        if lost.on.is_some() || !view.helpers.contains_key(&rec.node) || refused.to_restore(rec.node) {
            rec.node = pick(refused)?;
        }
        cas_record(mover, from, before, &rec).await?;
        return Ok(rec);
    }
    // A new claim, replacing `old` if that stored a base. A release the
    // replaced claim did not finish is finished first.
    if let Some(g) = old.as_ref().and_then(|r| r.replaces) {
        release(mover, g).await?;
    }
    let node = pick(refused)?;
    let exhausted = || format!("DC {}'s group ids are exhausted: group {} is not restored", mover.dc.0, from.0);
    let first = next_group_id(view, mover.dc)?.ok_or_else(exhausted)?;
    let free = mover.cluster.free_group_on(node, FreeId { from: first, restored: true }).await;
    let mut next = Some(free.inspect_err(|_| refused.did_not_restore(node)).map_err(|e| format!("engine {}: {e}", node.0))?);
    for _ in 0..CLAIM_TRIES {
        let to = next.ok_or_else(exhausted)?;
        next = GroupId::in_dc(mover.dc, to.number() + 1);
        let rec = RestoreRecord { to, node, gone: lost.gone.clone(), at_ms: now_ms, end: None, done: false, replaces: old.as_ref().map(|r| r.to) };
        let reserved = (mover.keys.group_key(rec.to), group_value(&RESERVED));
        let claimed = match &old {
            None => mover.map.create_all(&[reserved, (key.clone(), restore_value(&rec))]).await.map_err(|e| e.to_string())?,
            Some(o) => {
                if !mover.map.cas(&reserved.0, None, &reserved.1).await.map_err(|e| e.to_string())? {
                    continue;
                }
                if !mover.map.cas(&key, Some(&restore_value(o)), &restore_value(&rec)).await.map_err(|e| e.to_string())? {
                    release(mover, rec.to).await?;
                    return Err(format!("the restore record of group {} changed meanwhile", from.0));
                }
                true
            }
        };
        if claimed {
            return Ok(rec);
        }
        if read_record(&mover.map, &mover.keys, from).await?.is_some() {
            return Err(format!("group {} was claimed by another restore meanwhile", from.0));
        }
    }
    Err(format!("no free group id for group {}'s restore in {CLAIM_TRIES} tries", from.0))
}

/// Take back the claim of `from`'s restore, which stored nothing. The record
/// goes first: without it the new group's id is only never used.
pub(crate) async fn unclaim<C: Cluster, K: Coord>(mover: &Mover<C, K>, from: GroupId) -> Result<(), String> {
    if let Some(rec) = read_record(&mover.map, &mover.keys, from).await?.filter(|r| r.end.is_none() && !r.done) {
        if mover.map.delete_if(&mover.keys.restore_key(from), &restore_value(&rec)).await.map_err(|e| e.to_string())? {
            release(mover, rec.to).await?;
        }
    }
    Ok(())
}

/// Release the id of a replaced claim's new group: its reserved record goes
/// (its S3 objects went with the replacing claim's base).
async fn release<C: Cluster, K: Coord>(mover: &Mover<C, K>, g: GroupId) -> Result<(), String> {
    mover.map.delete_if(&mover.keys.group_key(g), &group_value(&RESERVED)).await.map(|_| ()).map_err(|e| e.to_string())
}

/// The alarm of a restore past its fence whose new group has no engine there:
/// two engines must never start that group. So it waits for one of them, or
/// until the new group is restored in turn, by itself or if an operator asks
/// for that (`docs/DESIGN.md`, "Restore").
fn reachable(view: &ClusterView, from: GroupId, heir: &Heir) -> Result<(), String> {
    if heir.voters.iter().any(|n| view.helpers.contains_key(n)) {
        return Ok(());
    }
    let (group, engines) = (heir.group.0, join_nodes(&heir.voters));
    Err(format!(
        "ALARM: restore of group {} as group {group} is stuck: engine {engines} has its state and is gone since the fence; \
         it goes on once engine {engines} is back, or group {group} was restored or rescued on another (docs/DESIGN.md, \"Restore\")",
        from.0
    ))
}

/// The engine with a helper and the fewest voter slots, of those with room
/// on their disk; if there is none, of those whose disk is not full yet. One
/// that failed at a restore lately comes last.
fn place(view: &ClusterView, refused: &Refused) -> Result<NodeId, String> {
    let live = crate::planner::live_engines(view).0;
    let of = |fits: &dyn Fn(NodeId) -> bool| placement(view, &servers_of(view, live.keys().copied().filter(|n| fits(*n)))).place_group(1).and_then(|v| v.first().copied());
    of(&|n| !view.closed(n) && !refused.to_restore(n))
        .or_else(|| of(&|n| !view.disk_full(n) && !refused.to_restore(n)))
        .or_else(|| of(&|n| !view.closed(n)))
        .or_else(|| of(&|n| !view.disk_full(n)))
        .ok_or_else(|| "no engine with a helper and room on its disk to restore on".into())
}

/// Whether `view` shows group `from` fenced for the restore `rec`.
pub fn fenced(view: &ClusterView, from: GroupId, rec: &RestoreRecord) -> bool {
    view.groups.get(&from).is_some_and(|m| m.restored == Some(rec.to))
}

async fn read_record<K: Coord>(etcd: &K, keys: &EtcdKeys, from: GroupId) -> Result<Option<RestoreRecord>, String> {
    let key = keys.restore_key(from);
    match etcd.get(&key).await.map_err(|e| e.to_string())? {
        None => Ok(None),
        Some(text) => keys.parse_restore(&key, &text).map(|(_, rec)| Some(rec)).ok_or_else(|| format!("{key} is unreadable: {text:?}")),
    }
}

async fn cas_record<C: Cluster, K: Coord>(mover: &Mover<C, K>, from: GroupId, before: &RestoreRecord, after: &RestoreRecord) -> Result<(), String> {
    let key = mover.keys.restore_key(from);
    match mover.map.cas(&key, Some(&restore_value(before)), &restore_value(after)).await.map_err(|e| e.to_string())? {
        true => Ok(()),
        false => Err(format!("the restore record of group {} changed meanwhile", from.0)),
    }
}

/// Set group `g`'s record to `new` if `before` accepts it now, and the keys
/// `also` are as they say (`Coord::cas_if`); done if it already is what `done`
/// accepts. Anything else is someone else's change.
async fn cas_group<C: Cluster, K: Coord>(
    mover: &Mover<C, K>,
    g: GroupId,
    before: impl Fn(Option<&GroupMembers>) -> bool,
    new: &GroupMembers,
    done: impl Fn(&GroupMembers) -> bool,
    also: &[(String, Option<String>)],
) -> Result<(), String> {
    let key = mover.keys.group_key(g);
    let text = mover.map.get(&key).await.map_err(|e| e.to_string())?;
    let now = text.as_deref().map(|t| parse_group_value(t).ok_or_else(|| format!("{key} is unreadable: {t:?}"))).transpose()?;
    if now.as_ref().is_some_and(&done) {
        return Ok(());
    }
    if !before(now.as_ref()) || !mover.map.cas_if(&key, text.as_deref(), &group_value(new), also).await.map_err(|e| e.to_string())? {
        return Err(format!("group {} changed during its restore, or a voter of it is back: {:?}", g.0, now));
    }
    Ok(())
}

/// Freeze the keys of `from` whose move to another DC is not over: the
/// snapshot may be from before the move did. A write or a delivery that one
/// took in the new group would not go along. The mover ends that, as ever.
async fn freeze_leaving_keys<C: Cluster, K: Coord>(mover: &Mover<C, K>, from: GroupId, heir: &Heir, deadline: Instant) -> Result<(), String> {
    // Not here any more, or not yet: nothing to freeze.
    let no_need = ["stale freeze", "WrongDc", "cannot be frozen", "Moved {"];
    for i in recorded_moves(mover).await? {
        if i.dcs.is_some_and(|(src, _)| src == mover.dc) && one_now(&mover.cluster, i.from, from) {
            let freeze = Admin::FreezeStray { group: heir.group, unit: i.unit, epoch: i.epoch + 1 };
            cluster::ask(&mover.cluster, &heir.voters, &freeze, &no_need, deadline).await?;
        }
    }
    Ok(())
}

/// Unfreeze any key that the restored group still holds frozen from the old
/// group's snapshot or rescued log for a move that was already undone
/// (neither `moves/<key>` nor `left/<key>` is in etcd). Done before the
/// restore record is marked `done`, after which `homemove::frozen_for`
/// treats any missing move record as an older etcd.
async fn unfreeze_undone_keys<C: Cluster, K: Coord>(mover: &Mover<C, K>, heir: &Heir, deadline: Instant) -> Result<(), String> {
    let frozen = loop {
        let mut found = None;
        for &n in &heir.voters {
            if let Some(frozen) = mover
                .cluster
                .status_of(n)
                .await
                .ok()
                .and_then(|list| list.into_iter().find(|s| s.group == heir.group && s.role == Role::Leader && !s.loading))
                .map(|s| s.frozen)
            {
                found = Some(frozen);
                break;
            }
        }
        if let Some(frozen) = found {
            break frozen;
        }
        if mover.step_timeout.is_zero() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!("group {} did not report leader status in time", heir.group.0));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    for (unit, epoch) in frozen {
        let MoveUnit::Key(key) = unit else { continue };
        if mover.map.get(&mover.keys.move_key(unit)).await.map_err(|e| e.to_string())?.is_some() {
            continue;
        }
        if mover.map.get(&mover.keys.left_key(key)).await.map_err(|e| e.to_string())?.is_some() {
            continue;
        }
        let unfreeze = Admin::Unfreeze { group: heir.group, unit, epoch };
        // A key whose vshard is no longer `Active` here (stray `Frozen` or
        // `Inactive` import) returns `Moved {`; `take_vshards` already activated
        // every owned vshard that is served.
        cluster::ask(&mover.cluster, &heir.voters, &unfreeze, &[NOT_HELD, "stale unfreeze", "Moved {"], deadline).await?;
    }
    Ok(())
}

/// Activate any key whose home move into this DC completed (`arrived/<key>`)
/// before the group's next snapshot, so a restore from a snapshot taken between
/// `Import` and `Activate` does not leave the key stuck in `UnitStatus::Inactive`.
async fn activate_arrived_keys<C: Cluster, K: Coord>(mover: &Mover<C, K>, heir: &Heir, deadline: Instant) -> Result<(), String> {
    let arrived = crate::homemove::arrived_keys(&mover.map, &mover.keys).await.map_err(|e| e.to_string())?;
    if arrived.is_empty() {
        return Ok(());
    }
    let owned: BTreeSet<VShardId> = mover.read_table().await?.into_iter().filter(|(_, (g, _))| *g == heir.group).map(|(v, _)| v).collect();
    for (key, epoch) in arrived {
        if !owned.contains(&key.vshard()) {
            continue;
        }
        let unit = MoveUnit::Key(key);
        if mover.map.get(&mover.keys.move_key(unit)).await.map_err(|e| e.to_string())?.is_some() {
            continue;
        }
        let left_key = mover.keys.left_key(key);
        if mover
            .map
            .get(&left_key)
            .await
            .map_err(|e| e.to_string())?
            .and_then(|v| mover.keys.parse_left(&left_key, &v))
            .is_some_and(|l| l.epoch >= epoch)
        {
            continue;
        }
        let activate = Admin::Activate { group: heir.group, unit, epoch: epoch.0 };
        cluster::ask(&mover.cluster, &heir.voters, &activate, &[crate::homemove::NOT_IMPORTED, "Moved {"], deadline).await?;
    }
    Ok(())
}

/// Whether `a`, a group of a recorded move, and `b` are one group by now, after
/// the restores of either.
pub(crate) fn one_now<C: Cluster>(c: &C, a: GroupId, b: GroupId) -> bool {
    c.restored_as(a) == c.restored_as(b)
}

/// Give every vshard of `from` in the map to its heir at the next
/// epoch, and serve it there (`Unfreeze`, idempotent: a vshard swapped
/// by an earlier attempt is served at its epoch). An attempt may also have
/// given one to a group that was lost since. Returns the vshards the
/// heir's snapshot does not hold.
async fn take_vshards<C: Cluster, K: Coord>(mover: &Mover<C, K>, from: GroupId, heir: &Heir, deadline: Instant) -> Result<Vec<u16>, String> {
    let mut unserved = Vec::new();
    let coming: BTreeMap<MoveUnit, u64> =
        recorded_moves(mover).await?.iter().filter(|i| one_now(&mover.cluster, i.to, from)).map(|i| (i.unit, i.epoch)).collect();
    for (v, (g, e)) in mover.read_table().await? {
        let lost = heir.lost.contains(&g);
        if !lost && g != heir.group {
            continue;
        }
        // The snapshot may be from before that move, and have the vshard as it
        // was long ago, or not at all. Its mover sees to it then: the source
        // still has it. Not here: the source may be a lost group too, and
        // wait for this restore. Asked before the map names the new group: an
        // old copy is frozen by this, and nothing may be written to it.
        let unit = MoveUnit::VShard(v);
        let came = match coming.get(&unit) {
            Some(began) => cluster::came(&mover.cluster, &heir.voters, heir.group, unit, *began, deadline).await?,
            None => true,
        };
        let epoch = if lost {
            let next = MapEpoch(e.0 + 1);
            if !mover.swap(v, (g, e), (heir.group, next)).await? {
                return Err(format!("vshard {} changed during the restore of group {}", v.0, from.0));
            }
            next
        } else {
            e
        };
        if !came {
            continue;
        }
        let at = (heir.group, v, epoch);
        match serve(&mover.cluster, &heir.voters, at, deadline).await? {
            Has::Served => {}
            Has::Nothing => unserved.push(v.0),
            Has::Base if coming.contains_key(&unit) => {}
            // The move is over, so the source let it go: this is all there is.
            Has::Base => activate(&mover.cluster, &heir.voters, at, deadline).await?,
        }
    }
    Ok(unserved)
}

/// Every move recorded in this DC's etcd, of vshards and of keys.
async fn recorded_moves<C: Cluster, K: Coord>(mover: &Mover<C, K>) -> Result<Vec<MoveIntent>, String> {
    let moves = mover.map.get_prefix(mover.keys.moves_prefix()).await.map_err(|e| e.to_string())?;
    Ok(moves.iter().filter_map(|(k, t)| mover.keys.parse_intent(k, t)).collect())
}

/// What a restored group has of a vshard the map gives it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Has {
    /// All of it, and serves it now.
    Served,
    /// The base of a live move without the delta: not served yet.
    Base,
    /// Nothing.
    Nothing,
}

/// Serve a vshard in a restored group at an epoch, if its state holds all of
/// it. One whose move to the old group was committed but not finished is there
/// as an import: it is activated. Until the new group leads and has loaded its
/// state every step is refused, for a while.
pub(crate) async fn serve<C: Cluster>(c: &C, nodes: &[NodeId], (group, v, epoch): (GroupId, VShardId, MapEpoch), deadline: Instant) -> Result<Has, String> {
    let unfreeze = Admin::Unfreeze { group, unit: MoveUnit::VShard(v), epoch: epoch.0 };
    match cluster::ask(c, nodes, &unfreeze, &[NOT_HELD, IMPORTED, NO_DELTA], deadline).await? {
        None => Ok(Has::Served),
        Some(0) => Ok(Has::Nothing),
        Some(1) => activate(c, nodes, (group, v, epoch), deadline).await.map(|()| Has::Served),
        Some(_) => Ok(Has::Base),
    }
}

/// Serve an import in a restored group.
pub(crate) async fn activate<C: Cluster>(c: &C, nodes: &[NodeId], (group, v, epoch): (GroupId, VShardId, MapEpoch), deadline: Instant) -> Result<(), String> {
    cluster::ask(c, nodes, &Admin::Activate { group, unit: MoveUnit::VShard(v), epoch: epoch.0 }, &[], deadline).await.map(|_| ())
}

/// How an engine refuses `Unfreeze` of a vshard its state does not hold, or
/// of a key it let go (`plinth-state` moves.rs).
pub(crate) const NOT_HELD: &str = "at a lower epoch; found None";

/// And of one it holds as an import.
pub(crate) const IMPORTED: &str = "found Some((Inactive";

/// And of one that only got the base of its live move.
const NO_DELTA: &str = "found an import without its delta";

/// How [`store_base`] refuses a group without a snapshot.
pub(crate) const NO_SNAPSHOT: &str = "has no snapshot: nothing to restore from";

/// The first group id from `from` on without an object in any store, of it or
/// of a later group of its DC. Etcd gives ids out by count, and may have lost
/// its data, or have older data: a group under an id used before would take
/// what is stored under it for its own. (Block files and move exports are named
/// by their contents: old ones do no harm.) One listing of one key per store,
/// and a few per store and power of two of ids in use.
pub async fn free_group_id<S: ObjectStore>(stores: &[Arc<S>], from: GroupId) -> Result<GroupId, String> {
    let dc = from.dc().ok_or_else(|| format!("{} is no group id", from.0))?;
    let Some(last) = last_seen(stores, dc, from.number()).await? else { return Ok(from) };
    // `used` has objects, and from `free` on nothing has.
    let (mut used, mut step) = (last, 1);
    while let Some(later) = last_seen(stores, dc, used + step).await? {
        (used, step) = (later, step * 2);
    }
    let mut free = used + step;
    while used + 1 < free {
        let middle = used + (free - used) / 2;
        match last_seen(stores, dc, middle).await? {
            Some(later) => used = later,
            None => free = middle,
        }
    }
    GroupId::in_dc(dc, free).ok_or_else(|| format!("DC {}'s group ids are exhausted", dc.0))
}

/// How long a restore waits for what the other DCs' stores say of its id.
const OTHER_STORES_MAX: Duration = Duration::from_secs(3);

/// [`free_group_id`] for a group that is restored: its keys are not served
/// until then. The home store has to answer, as what the group will read is
/// there. The others count if they answer soon.
pub async fn free_restored_id<S: ObjectStore>(stores: &[Arc<S>], from: GroupId) -> Result<GroupId, String> {
    let free = free_group_id(stores.get(..1).ok_or("no store")?, from).await?;
    let why = match tokio::time::timeout(OTHER_STORES_MAX, free_group_id(stores, free)).await {
        Ok(Ok(free)) => return Ok(free),
        Ok(Err(e)) => e,
        Err(_) => "no answer in time".into(),
    };
    eprintln!("plinth-helper: group id {} is free in the home store, and taken for a restore. The other stores were not asked: {why}", free.0);
    Ok(free)
}

/// The number of a group of `dc` from `number` on that has an object in a store:
/// the first one of each store, and of those the last.
async fn last_seen<S: ObjectStore>(stores: &[Arc<S>], dc: DcId, number: u64) -> Result<Option<u64>, String> {
    let Some(group) = GroupId::in_dc(dc, number) else { return Ok(None) };
    let prefix = format!("{}/", dc.0);
    let mut seen = None;
    for store in stores {
        // The ids of a DC have the same length, so their keys sort by id.
        let keys = store.list(&prefix, Some(&format!("{prefix}{}", group.0)), 1).await.map_err(|e| e.to_string())?;
        let id = keys.first().and_then(|k| k.strip_prefix(&prefix)?.split_once('/')?.0.parse().ok()).map(GroupId);
        seen = seen.max(id.filter(|g| g.is_in(dc)).map(GroupId::number));
    }
    Ok(seen)
}

/// Whose base it is: what the helper of engine `node` asks etcd before it
/// takes back one that is stored.
pub struct Claim<'a, K> {
    /// This DC's etcd.
    pub etcd: &'a K,
    /// Its keys.
    pub keys: &'a EtcdKeys,
    /// The helper's engine.
    pub node: NodeId,
}

impl<K: Coord> Claim<'_, K> {
    /// Whether the restore of `from` as `to` still waits for this engine's
    /// base. If not, `to` may run already, from a base that is somebody else's.
    async fn waits(&self, from: GroupId, to: GroupId) -> Result<bool, String> {
        let group = self.etcd.get(&self.keys.group_key(to)).await.map_err(|e| e.to_string())?;
        let rec = read_record(self.etcd, self.keys, from).await?;
        Ok(group.as_deref().and_then(parse_group_value) == Some(RESERVED) && rec.is_some_and(|r| (r.to, r.node, r.end) == (to, self.node, None)))
    }
}

/// On the new group's engine's helper: store the base of group `to`,
/// restored from group `from`'s newest snapshot S (this DC's prefix of the
/// first store; from another store if an object it is made of is damaged or
/// lost there), in the home store, with `from`'s side part at S; returns S and
/// the term of `from`'s entry there. The other stores get both afterwards
/// ([`copy_to_others`]). The base names the keys `left` that moved home to
/// other DCs: S may be from before `from` let them go.
/// Repeatable while nothing runs from the base: the same S and `left` give the
/// same bytes, and any other base of `to` goes first. It is of an attempt
/// that stopped, and `from` lived on since. This one may be the late one, held
/// up while the restore went on elsewhere: then `claim` does not wait for it, and
/// what `to` has stored stays. A group
/// with no snapshot is refused: there is nothing to restore from. So is one
/// whose newest side part every store lost while its entries count: an
/// operator decides (docs/DESIGN.md, "Damaged files").
pub async fn store_base<S: ObjectStore, K: Coord>(
    stores: &[Arc<S>],
    data_dir: &str,
    (from, to): (GroupId, GroupId),
    replaces: Option<GroupId>,
    left: &[LeftKey],
    claim: Claim<'_, K>,
) -> Result<SnapEnd, String> {
    let home = stores.first().ok_or("no store")?;
    if let Some(old) = replaces {
        drop_objects(home.as_ref(), old, LogIndex(u64::MAX)).await?;
    }
    let (candidates, home_indices) = indices_in_any(stores, from, &[Kind::Base, Kind::Snap]).await?;
    if candidates.is_empty() {
        return Err(format!("group {} {NO_SNAPSHOT}", from.0));
    }
    let (merged, base, side) = (tmp_path(data_dir, "restore-chain"), tmp_path(data_dir, "restore-base"), tmp_path(data_dir, "restore-side"));
    let result = async {
        let mut first_err = None;
        let mut chosen = None;
        for index in candidates.into_iter().rev() {
            let from_home = match merge_from_any(stores, data_dir, (from, index), &merged).await {
                Ok(from_home) => from_home,
                Err(FetchFailed::Missing(e)) => {
                    // The leader never writes a delta before its predecessor is
                    // verified in the home store: an incomplete chain for an
                    // index present in the home store is a real loss, not an
                    // out-of-order backup upload, so refuse rather than rolling
                    // back and discarding committed writes.
                    if home_indices.contains(&index) {
                        return Err(format!("ALARM: no store has a complete snapshot chain for group {} at {}: {e} (docs/DESIGN.md, \"Damaged files\")", from.0, index.0));
                    }
                    first_err.get_or_insert(e);
                    continue;
                }
                Err(e) => return Err(e.to_string()),
            };
            let over = tokio::task::block_in_place(|| side_is_over(&merged, LogTime(unix_ms().unwrap_or(0))));
            match fetch_side_part(stores, (from, index), &side, over).await? {
                Some(time) => {
                    chosen = Some((index, Some(time)));
                    break;
                }
                None if over => {
                    chosen = Some((index, None));
                    break;
                }
                None => {
                    let alarm = format!("ALARM: no store has the side part of group {}'s snapshot at {} (docs/DESIGN.md, \"Damaged files\")", from.0, index.0);
                    // The home store never uploads a snapshot before its side
                    // part is verified there: a missing required side part for
                    // an index present in the home store is a real loss, not an
                    // out-of-order backup upload, so refuse rather than rolling
                    // back and discarding committed writes.
                    if from_home || home_indices.contains(&index) {
                        return Err(alarm);
                    }
                    first_err.get_or_insert(alarm);
                }
            }
        }
        let Some((index, side_time)) = chosen else {
            return Err(first_err.unwrap_or_else(|| format!("group {} {NO_SNAPSHOT}", from.0)));
        };
        let end = tokio::task::block_in_place(|| regroup(&merged, to, left, &base)).map_err(|e| format!("regroup of group {}'s snapshot at {}: {e}", from.0, index.0))?;
        let key = object_key(to, Kind::Base, index);
        if let Some(stored) = newest(home.as_ref(), to, &[Kind::Base]).await? {
            let (len, crc) = file_crc(&base).await.map_err(|e| format!("{}: {e}", base.display()))?;
            if stored != index || !verifies(home.head(&key).await.map_err(|e| format!("{key}: {e}"))?, len, crc) {
                if !claim.waits(from, to).await? {
                    return Err(format!("the restore of group {} as group {} went on without this base", from.0, to.0));
                }
                drop_objects(home.as_ref(), to, LogIndex(u64::MAX)).await?;
            }
        }
        put_whole(home.as_ref(), &key, &base, PutRule::CreateOnly).await?;
        if let Some(time) = side_time {
            put_whole(home.as_ref(), &side_key(to, index, time), &side, PutRule::CreateOnly).await?;
        }
        Ok(end)
    }
    .await;
    for tmp in [&merged, &base, &side] {
        let _ = tokio::fs::remove_file(tmp).await;
    }
    result
}

/// `group`'s chain up to its snapshot at `index` merged into `to`, from the
/// first store that has all of it whole (returning whether that was the home
/// store `stores[0]`); else the most severe failure across stores (damaged >
/// transient I/O > incomplete/missing), preferring the first store on ties.
async fn merge_from_any<S: ObjectStore>(stores: &[Arc<S>], data_dir: &str, (group, index): (GroupId, LogIndex), to: &Path) -> Result<bool, FetchFailed> {
    let rank = |e: &FetchFailed| match e {
        FetchFailed::Damaged { .. } => 3u8,
        FetchFailed::Failed(_) | FetchFailed::NotChecked(_) => 2,
        FetchFailed::Missing(_) => 1,
    };
    let mut failed: Option<FetchFailed> = None;
    for (i, store) in stores.iter().enumerate() {
        let e = match merge_chain(store.as_ref(), data_dir, group, index, to).await {
            Ok(()) => match tokio::task::block_in_place(|| ends_at(to)) {
                Ok(end) if end == index => return Ok(i == 0),
                Ok(end) => FetchFailed::Missing(format!("group {}'s snapshot at {} says it ends at {}", group.0, index.0, end.0)),
                Err(e) => FetchFailed::Failed(format!("group {}'s snapshot at {}: {e}", group.0, index.0)),
            },
            Err(e) => e,
        };
        if failed.as_ref().is_none_or(|prev| rank(&e) > rank(prev)) {
            failed = Some(e);
        }
    }
    Err(failed.unwrap_or_else(|| FetchFailed::Failed("no store".to_string())))
}

/// Where the snapshot file at `path` ends. Blocking.
fn ends_at(path: &Path) -> std::io::Result<LogIndex> {
    plinth_state::snapfile::end(&mut std::io::BufReader::new(std::fs::File::open(path)?)).map(|end| end.0)
}

/// The side part of `group`'s snapshot at `index` into `to`, from the first
/// store that has it whole, and the log time in its name. `None`: no store
/// has it. Of one that counts no more (`over`) the first store's word for that
/// is enough.
async fn fetch_side_part<S: ObjectStore>(stores: &[Arc<S>], (group, index): (GroupId, LogIndex), to: &Path, over: bool) -> Result<Option<LogTime>, String> {
    let mut failed = None;
    for store in stores {
        let key = match stored_side(store.as_ref(), group, index).await {
            Ok(Some(key)) => key,
            Ok(None) if over && failed.is_none() => break,
            Ok(None) => continue,
            Err(e) => {
                failed.get_or_insert(e);
                continue;
            }
        };
        let Some((_, time)) = parse_side_key(&object_prefix(group, Kind::Sec), &key) else {
            failed.get_or_insert_with(|| format!("{key} is no side part's key"));
            continue;
        };
        let err = match store.get_to_file(&key, to).await {
            Ok(Some(d)) if d.intact() => return Ok(Some(time)),
            Ok(Some(d)) => format!("{key}: CRC {} does not match {:?}", d.crc, d.meta_crc),
            Ok(None) => format!("{key} vanished"),
            Err(e) => format!("{key}: {e}"),
        };
        failed.get_or_insert(err);
    }
    failed.map_or(Ok(None), Err)
}

/// How the copies to a store that fails are repeated: each attempt may read the
/// base again.
const COPY_BACKOFF: Backoff = Backoff { min: Duration::from_secs(1), max: Duration::from_secs(3600) };

/// Give each of the stores but the first, on its own, what the home store has
/// of group `to`, restored from a snapshot at `index` ([`store_base`]), until
/// it has it. If this helper ends before, the store gets the group's next base.
/// An attempt holds one of the store's upload `slots`.
pub fn copy_to_others<S: ObjectStore>(stores: &[Arc<S>], slots: &Arc<Vec<Semaphore>>, data_dir: &str, restored: (GroupId, LogIndex), replaces: Option<GroupId>) {
    for (at, store) in stores.iter().cloned().enumerate().skip(1) {
        let (home, slots, data) = (stores[0].clone(), slots.clone(), data_dir.to_string());
        tokio::spawn(async move {
            let Some(slots) = slots.get(at) else { return };
            for attempt in 0.. {
                let Ok(slot) = slots.acquire().await else { return };
                let Err(e) = copy_base(home.as_ref(), store.as_ref(), &data, restored, replaces).await else { return };
                drop(slot);
                eprintln!("plinth-helper: base of restored group {} for the store of DC {}: {e}", restored.0.0, store.dc().0);
                tokio::time::sleep(COPY_BACKOFF.delay(attempt)).await;
            }
        });
    }
}

/// Copy the base of `to` at `index` and its side part from the home store to
/// `store`, which first loses what earlier attempts left there: all of the
/// group `replaces`, which never ran, and what `to` has below `index`, where
/// it began. Nothing if the home store has that base no more.
async fn copy_base<S: ObjectStore>(home: &S, store: &S, data_dir: &str, (to, index): (GroupId, LogIndex), replaces: Option<GroupId>) -> Result<(), String> {
    if let Some(old) = replaces {
        drop_objects(store, old, LogIndex(u64::MAX)).await?;
    }
    drop_objects(store, to, index).await?;
    let base = object_key(to, Kind::Base, index);
    let side = stored_side(home, to, index).await?;
    for key in side.into_iter().chain([base]) {
        let tmp = tmp_path(data_dir, "restore-copy");
        let copied = match home.get_to_file(&key, &tmp).await {
            Ok(Some(d)) if d.intact() => put_whole(store, &key, &tmp, PutRule::Replace).await,
            Ok(Some(_)) => Err(format!("{key} is damaged in the home store")),
            Ok(None) => Ok(()),
            Err(e) => Err(format!("{key}: {e}")),
        };
        let _ = tokio::fs::remove_file(&tmp).await;
        copied?;
    }
    Ok(())
}

/// Delete from `store` the bases and side parts of `group` below `end`.
async fn drop_objects<S: ObjectStore>(store: &S, group: GroupId, end: LogIndex) -> Result<(), String> {
    for kind in [Kind::Base, Kind::Sec] {
        for key in list_until(store, &object_prefix(group, kind), None, Some(&object_key(group, kind, end))).await? {
            store.delete(&key).await.map_err(|e| format!("delete {key}: {e}"))?;
        }
    }
    Ok(())
}

/// All indexes of `group`'s objects of these kinds in `store`.
async fn indices<S: ObjectStore>(store: &S, group: GroupId, kinds: &[Kind]) -> Result<BTreeSet<LogIndex>, String> {
    let mut out = BTreeSet::new();
    for kind in kinds {
        let prefix = object_prefix(group, *kind);
        let keys = list_all(store, &prefix, None).await?;
        out.extend(keys.iter().filter_map(|k| parse_object_key(&prefix, k)));
    }
    Ok(out)
}

/// The newest index of `group`'s objects of these kinds under `dc`.
async fn newest<S: ObjectStore>(store: &S, group: GroupId, kinds: &[Kind]) -> Result<Option<LogIndex>, String> {
    Ok(indices(store, group, kinds).await?.pop_last())
}

/// All indexes of `group`'s objects of these kinds across `stores`, plus those
/// present in the home store (`stores[0]`): the home store must answer; the
/// other stores count if they answer within `OTHER_STORES_MAX`.
async fn indices_in_any<S: ObjectStore>(stores: &[Arc<S>], group: GroupId, kinds: &[Kind]) -> Result<(BTreeSet<LogIndex>, BTreeSet<LogIndex>), String> {
    let home = stores.first().ok_or("no store")?;
    let home_indices = indices(home.as_ref(), group, kinds).await?;
    let mut all = home_indices.clone();
    let mut failed = None;
    for answer in cluster::each_within(OTHER_STORES_MAX, stores.iter().skip(1).map(|s| indices(s.as_ref(), group, kinds))).await {
        match answer {
            Some(Ok(found)) => all.extend(found),
            Some(Err(e)) => {
                failed.get_or_insert(e);
            }
            None => {
                failed.get_or_insert_with(|| "other store did not answer in time".to_string());
            }
        }
    }
    match (all.is_empty(), failed) {
        (true, Some(e)) => Err(e),
        _ => Ok((all, home_indices)),
    }
}

/// `merged` (a whole state) as group `to`'s base at `out`, synced; returns
/// where it ends. Blocking.
fn regroup(merged: &Path, to: GroupId, left: &[LeftKey], out: &Path) -> std::io::Result<SnapEnd> {
    use std::io::{BufReader, BufWriter};
    let end = plinth_state::snapfile::end(&mut BufReader::new(std::fs::File::open(merged)?))?;
    let mut w = BufWriter::new(std::fs::File::create(out)?);
    plinth_state::snapfile::regroup(&mut BufReader::new(std::fs::File::open(merged)?), to, left, &mut w)?;
    w.into_inner().map_err(|e| e.into_error())?.sync_all()?;
    Ok(end)
}

/// Store the file at `path` as `key` (an existing identical object is fine).
async fn put_whole<S: ObjectStore>(store: &S, key: &str, path: &Path, rule: PutRule) -> Result<(), String> {
    let (len, crc) = file_crc(path).await.map_err(|e| format!("{}: {e}", path.display()))?;
    match put_and_verify(store, key, path, len, crc, rule).await.map_err(|e| format!("{key}: {e}"))? {
        Put::Done => Ok(()),
        Put::Differs(m) => Err(format!("ALARM: {key} exists with other contents (len {} crc {:?})", m.len, m.crc)),
        Put::NotVisible => Err(format!("{key} not visible after the put")),
    }
}

#[cfg(test)]
mod tests {
    /// Group `n` of DC 1 (what `GroupId(n)` meant while group ids were u32).
    const fn dc1(n: u64) -> GroupId {
        GroupId((1 << GroupId::DC_SHIFT) | n)
    }

    use super::*;
    use plinth_core::{MapEpoch, VShardId};
    use plinth_core::control::{GroupStatus, Members, ToEngine};
    use plinth_directory::keys::{intent_value, parse_rescue_value, parse_restore_value, GroupMembers, MoveIntent, Rescue};

    /// [`super::restore`] by a planner that remembers of no engine that failed.
    async fn restore(mover: &Mover<FakeCluster, MemCoord>, view: &ClusterView, from: GroupId, lost: &Lost, now_ms: u64) -> Result<String, String> {
        super::restore(mover, view, from, lost, &mut Refused::default(), now_ms).await
    }

    fn view(groups: &[(u64, &[u64])], helpers: &[u64]) -> ClusterView {
        let mut v = ClusterView::default();
        for (g, voters) in groups {
            v.groups.insert(dc1(*g), GroupMembers { voters: voters.iter().map(|n| NodeId(*n)).collect(), learners: vec![], restored: None });
            v.map.insert(VShardId(*g as u16), (dc1(*g), MapEpoch(1)));
        }
        let voters = groups.iter().flat_map(|(_, voters)| voters.iter());
        v.fences = voters.map(|n| (NodeId(*n), "10".into())).collect();
        for n in helpers {
            v.helpers.insert(NodeId(*n), format!("h{n}:1"));
            v.runs_with.insert(NodeId(*n), plinth_core::config::Voters::ONE);
        }
        v
    }

    /// `v`, with this time recorded for every voter.
    fn fenced_after(mut v: ClusterView, ms: u64) -> ClusterView {
        v.fences.values_mut().for_each(|f| *f = ms.to_string());
        v
    }

    #[test]
    fn a_group_is_restored_where_there_is_room() {
        use plinth_directory::view::{SPACE_LOW, SPACE_STOP};
        let mut v = view(&[(1, &[1]), (2, &[2]), (3, &[2])], &[1, 2, 3]);
        for n in 1..=3 {
            v.peers.insert(NodeId(n), format!("h{n}:2"));
        }
        let place = |v: &ClusterView| super::place(v, &Refused::default());
        assert_eq!(place(&v), Ok(NodeId(3)), "the fewest voters");
        let mut refused = Refused::default();
        refused.did_not_restore(NodeId(3));
        assert_eq!(super::place(&v, &refused), Ok(NodeId(1)), "3 failed lately");
        refused.did_not_restore(NodeId(1));
        refused.did_not_restore(NodeId(2));
        assert_eq!(super::place(&v, &refused), Ok(NodeId(3)), "all did");
        v.space.insert(NodeId(3), SPACE_LOW.into());
        assert_eq!(place(&v), Ok(NodeId(1)));
        v.space.insert(NodeId(1), SPACE_STOP.into());
        v.space.insert(NodeId(2), SPACE_STOP.into());
        assert_eq!(place(&v), Ok(NodeId(3)), "a low disk is better than no group");
        v.space.insert(NodeId(3), SPACE_STOP.into());
        assert!(place(&v).is_err());
    }

    #[test]
    fn a_lone_voter_missing_for_the_timeout_makes_its_group_due() {
        let mut d = Detector::default();
        let view = |groups: &[(u64, &[u64])], helpers: &[u64]| fenced_after(view(groups, helpers), 30_000);
        let all = view(&[(1, &[1]), (2, &[2]), (3, &[1, 2, 3])], &[1, 2, 3]);
        assert!(d.due(&all, 0, 30_000).is_empty());
        let gone = view(&[(1, &[1]), (2, &[2]), (3, &[1, 2, 3])], &[2, 3]);
        assert!(d.due(&gone, 1_000, 30_000).is_empty(), "missing since 1 s");
        assert!(d.due(&gone, 30_999, 30_000).is_empty());
        assert_eq!(d.due(&gone, 31_000, 30_000), vec![(dc1(1), NodeId(1))], "a 3-voter group is never due");
        // Back for a moment: the timeout starts over.
        assert!(d.due(&all, 32_000, 30_000).is_empty());
        assert!(d.due(&gone, 33_000, 30_000).is_empty());
        assert_eq!(d.due(&gone, 63_000, 30_000), vec![(dc1(1), NodeId(1))]);
    }

    /// An operator wrote that an engine is gone, and it came back. When its server
    /// boots the next time its groups wait as long as any.
    #[test]
    fn the_word_that_an_engine_is_gone_does_not_shorten_the_wait() {
        let gone = |ms| fenced_after(view(&[(1, &[1])], &[2]), ms);
        for (told, wait) in [(1, 60_000), (RESTORE_AFTER_MIN_MS - 1, 60_000), (RESTORE_AFTER_MIN_MS, RESTORE_AFTER_MIN_MS), (90_000, 90_000)] {
            let mut d = Detector::default();
            assert!(d.due(&gone(told), 0, 60_000).is_empty());
            assert!(d.due(&gone(told), wait - 1, 60_000).is_empty(), "{told} is recorded");
            assert_eq!(d.due(&gone(told), wait, 60_000), vec![(dc1(1), NodeId(1))], "{told} is recorded");
        }
    }

    /// No group is due before its old engine is fenced. The last keep-alive
    /// goes at most `fresh_ms` after the last renewal began (time 0 here),
    /// the engine fences `silence_ms` and one engine tick (well under the
    /// keep-alive period) later; the lease, and so the helper's entry in
    /// etcd, lives until 0 at least, so the detector sees it missing from 0
    /// at the earliest and makes the group due `restore_after_ms` later.
    #[test]
    fn no_group_is_due_before_its_old_engine_is_fenced() {
        use crate::link::{Fence, KEEPALIVE_MS};
        for r in [crate::config::RESTORE_AFTER_MIN_MS, 30_000, 120_000] {
            let fence = Fence::for_restores(r, tokio::sync::watch::channel(None).1, MemCoord::new(), EtcdKeys::default());
            let fenced_by = fence.fresh_ms + fence.silence_ms + KEEPALIVE_MS;
            assert!(fenced_by + r / 8 <= r, "R = {r}: fenced by {fenced_by}");
            let mut d = Detector::default();
            let gone = fenced_after(view(&[(1, &[1])], &[2]), r);
            for t in (0..r).step_by(250) {
                assert!(d.due(&gone, t, r).is_empty(), "R = {r}: due at {t}");
            }
            assert_eq!(d.due(&gone, r, r), vec![(dc1(1), NodeId(1))]);
        }
    }

    #[test]
    fn a_group_with_a_new_voter_starts_over() {
        let mut d = Detector::default();
        assert!(d.due(&view(&[(1, &[1])], &[]), 0, 10).is_empty());
        // Restored elsewhere meanwhile: a new voter, missing too, counts anew.
        assert!(d.due(&view(&[(1, &[4])], &[]), 20, 10).is_empty());
        assert_eq!(d.due(&view(&[(1, &[4])], &[]), 30, 10), vec![(dc1(1), NodeId(4))]);
        assert!(d.due(&view(&[(1, &[4])], &[4]), 40, 10).is_empty());
        assert!(d.missing.is_empty(), "forgotten once not missing");
    }

    /// The voter's server was back and is gone again, and no look saw it: its
    /// helper had another lease. The group may have taken writes meanwhile.
    #[test]
    fn a_return_that_no_look_saw_starts_the_wait_over() {
        let gone = |lease: Option<&str>| {
            let mut v = view(&[(1, &[1])], &[]);
            v.leases = lease.map(|l| (NodeId(1), l.to_string())).into_iter().collect();
            v
        };
        for before in [None, Some("7")] {
            let mut d = Detector::default();
            assert!(d.due(&gone(before), 0, 10).is_empty());
            assert!(d.due(&gone(Some("8")), 10, 10).is_empty(), "it was back after {before:?}");
            assert!(d.due(&gone(Some("8")), 19, 10).is_empty());
            assert_eq!(d.due(&gone(Some("8")), 20, 10), vec![(dc1(1), NodeId(1))]);
        }
    }

    /// A group that gave all its vshards away may still have to deliver what
    /// they sent. One that has nothing in S3 is left alone, until it owns a
    /// vshard or its voter was back.
    #[test]
    fn a_group_without_vshards_is_due_unless_it_stored_nothing() {
        let g1 = vec![(dc1(1), NodeId(1))];
        let all = view(&[(1, &[1])], &[]);
        let mut empty = all.clone();
        empty.map.clear();
        let mut d = Detector::default();
        assert!(d.due(&empty, 0, 10).is_empty());
        assert_eq!(d.due(&empty, 10, 10), g1);
        d.nothing_stored(dc1(1));
        assert!(d.due(&empty, 20, 10).is_empty());
        assert_eq!(d.due(&all, 30, 10), g1, "it owns a vshard");
        d.nothing_stored(dc1(1));
        assert!(d.due(&view(&[(1, &[1])], &[1]), 40, 10).is_empty(), "back");
        assert!(d.due(&empty, 50, 10).is_empty());
        assert_eq!(d.due(&empty, 60, 10), g1);
    }

    use crate::cluster::fake::FakeCluster;
    use crate::coord::MemCoord;
    use crate::store::{lock, MemStore};
    use plinth_directory::keys::{map_value, parse_map_value, EtcdKeys};

    const G1: GroupId = dc1(1);
    const G2: GroupId = dc1(2);
    const G3: GroupId = dc1(3);
    const VS: [u16; 3] = [1, 2, 3];

    /// Group 1 (voter 1, gone) owns vshards 1 and 2, group 2 (voter 2)
    /// owns 3; nodes 2 and 3 have helpers. S3 holds group 1's snapshot 40.
    async fn cluster() -> (Mover<FakeCluster, MemCoord>, ClusterView) {
        let mut c = FakeCluster::default();
        c.voters.insert(G2, vec![NodeId(2)]);
        c.voters.insert(G3, vec![NodeId(3)]);
        c.snapshots.insert(G1, LogIndex(40));
        c.statuses.extend([2, 3].map(|n| (NodeId(n), vec![])));
        lock(&c.leader).insert(G3, NodeId(3));
        let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::ZERO };
        let mut v = view(&[(1, &[1]), (2, &[2])], &[2, 3]);
        v.map.insert(VShardId(VS[0]), (G1, MapEpoch(1)));
        v.map.insert(VShardId(VS[1]), (G1, MapEpoch(4)));
        v.map.insert(VShardId(VS[2]), (G2, MapEpoch(1)));
        for n in [2, 3] {
            v.peers.insert(NodeId(n), format!("server{n}:1"));
        }
        for (vs, (g, e)) in &v.map {
            m.map.put(&m.keys.map_key(*vs), &map_value(*g, *e)).await.unwrap();
        }
        for (g, members) in &v.groups {
            m.map.put(&m.keys.group_key(*g), &group_value(members)).await.unwrap();
        }
        (m, v)
    }

    async fn map_of(m: &Mover<FakeCluster, MemCoord>, v: u16) -> (GroupId, MapEpoch) {
        parse_map_value(&m.map.get(&m.keys.map_key(VShardId(v))).await.unwrap().unwrap()).unwrap()
    }

    async fn record(m: &Mover<FakeCluster, MemCoord>, g: GroupId) -> Option<RestoreRecord> {
        m.map.get(&m.keys.restore_key(g)).await.unwrap().and_then(|t| parse_restore_value(&t))
    }

    async fn asked(m: &Mover<FakeCluster, MemCoord>) -> Option<Rescue> {
        m.map.get(&m.keys.rescue_key(G1)).await.unwrap().and_then(|t| parse_rescue_value(&t))
    }

    async fn members(m: &Mover<FakeCluster, MemCoord>, g: GroupId) -> Option<GroupMembers> {
        m.map.get(&m.keys.group_key(g)).await.unwrap().and_then(|t| parse_group_value(&t))
    }

    /// The helper of `node` registers, with the lease that is returned.
    async fn back(m: &Mover<FakeCluster, MemCoord>, node: u64) -> String {
        let key = |prefix: &str| node_key(prefix, NodeId(node));
        m.map.put_leased(&key(m.keys.helpers_prefix()), "h:1", &key(m.keys.leases_prefix()), 10).await.unwrap().to_string()
    }

    /// A 1-voter group's voter is gone.
    fn gone(voter: u64) -> Lost {
        Lost { gone: vec![NodeId(voter)], on: None }
    }

    fn unfreeze(v: u16, epoch: u64) -> Admin {
        Admin::Unfreeze { group: G3, unit: MoveUnit::VShard(VShardId(v)), epoch }
    }

    /// A vshard whose move to the old group was committed but not finished is
    /// in the state as an import: it is activated. One the state does not
    /// hold stays unserved, and never becomes a new empty one.
    #[tokio::test]
    async fn a_restore_activates_a_committed_import() {
        let (mut m, v) = cluster().await;
        let refusal = |found: &str| format!("unfreeze needs a frozen or active unit at a lower epoch; found {found}");
        m.cluster.says = vec![(unfreeze(1, 2), refusal("Some((Inactive, 1))")), (unfreeze(2, 5), refusal("None"))];
        let line = restore(&m, &v, G1, &gone(1), 99).await.unwrap();
        assert!(line.contains("left unserved: [2]"), "{line}");
        let import = Admin::Activate { group: G3, unit: MoveUnit::VShard(VShardId(1)), epoch: 2 };
        assert_eq!(m.cluster.steps()[1..], [import]);
    }

    /// Of a live move to the old group only the base is there. While the move
    /// is open the restore leaves it to the mover, without a word to the
    /// source: that may be a lost group too, which waits for this restore.
    /// Once the move is over the base is all there is, and is served. The old
    /// group may be the restore of the one the move went to.
    #[tokio::test]
    async fn a_restore_leaves_half_a_move_to_its_mover() {
        let (unit, lost_before) = (MoveUnit::VShard(VShardId(1)), dc1(8));
        let import = Admin::Activate { group: G3, unit, epoch: 2 };
        for (open, steps) in [(Some(G1), vec![]), (Some(lost_before), vec![]), (None, vec![import])] {
            let (mut m, v) = cluster().await;
            m.cluster.restored.insert(lost_before, G1);
            m.cluster.says = vec![(unfreeze(1, 2), "Invalid(\"unfreeze found an import without its delta\")".into()), came(unit)];
            if let Some(to) = open {
                record_move(&m, unit, to).await;
            }
            let line = restore(&m, &v, G1, &gone(1), 99).await.unwrap();
            assert!(!line.contains("unserved"), "{line}");
            let after: Vec<Admin> = m.cluster.steps().into_iter().skip(1).filter(|a| *a != unfreeze(2, 5)).collect();
            assert_eq!(after, steps, "open {open:?}");
        }
    }

    /// The move of `unit` from group 2 to `to`, from epoch 0, is recorded.
    async fn record_move(m: &Mover<FakeCluster, MemCoord>, unit: MoveUnit, to: GroupId) {
        let intent = MoveIntent { unit, from: G2, to, epoch: 0, dcs: None, dir: String::new(), object: None };
        m.map.put(&m.keys.move_key(unit), &intent_value(&intent)).await.unwrap();
    }

    /// Group 3, asked for what that move brought: it has it.
    fn came(unit: MoveUnit) -> (Admin, String) {
        (Admin::FreezeStray { group: G3, unit, epoch: 0 }, "Invalid(\"stale freeze: the unit has the move's epoch already\")".into())
    }

    /// The old group's last move of a vshard is still recorded, and the
    /// snapshot is from before it: what the new group has of the vshard is from
    /// long ago, or nothing. It serves none of that, and the vshard is not
    /// lost: its source keeps it until that move is over, and its mover goes on.
    #[tokio::test]
    async fn a_restore_does_not_serve_a_vshard_from_before_its_open_move() {
        let unit = MoveUnit::VShard(VShardId(1));
        for nothing in [false, true] {
            let (mut m, v) = cluster().await;
            record_move(&m, unit, G1).await;
            let ask = Admin::FreezeStray { group: G3, unit, epoch: 0 };
            m.cluster.says.extend(nothing.then(|| (ask.clone(), "Invalid(\"unknown vshard\")".into())));
            let line = restore(&m, &v, G1, &gone(1), 99).await.unwrap();
            assert!(!line.contains("unserved"), "{line}");
            assert_eq!(map_of(&m, 1).await, (G3, MapEpoch(2)));
            let frozen = if nothing { vec![] } else { vec![ask] };
            assert_eq!(m.cluster.steps()[1..], [frozen, vec![unfreeze(2, 5)]].concat());
        }
        // The snapshot has what the move brought.
        let (mut m, v) = cluster().await;
        record_move(&m, unit, G1).await;
        m.cluster.says.push(came(unit));
        restore(&m, &v, G1, &gone(1), 99).await.unwrap();
        assert_eq!(m.cluster.steps()[1..], [unfreeze(1, 2), unfreeze(2, 5)]);
    }

    /// Such an old copy is frozen before the map names the new group for the
    /// vshard: named before, it would take writes, and they would go with it.
    #[tokio::test]
    async fn a_restore_freezes_an_old_copy_before_the_map_names_it() {
        let unit = MoveUnit::VShard(VShardId(1));
        let (m, v) = cluster().await;
        record_move(&m, unit, G1).await;
        lock(&m.cluster.refuse).push(Admin::FreezeStray { group: G3, unit, epoch: 0 });
        assert!(restore(&m, &v, G1, &gone(1), 99).await.is_err());
        assert_eq!(map_of(&m, 1).await.0, G1);
        lock(&m.cluster.refuse).clear();
        restore(&m, &v, G1, &gone(1), 99).await.unwrap();
        assert_eq!(map_of(&m, 1).await, (G3, MapEpoch(2)));
    }

    /// A key of the old group is on its way to another DC. The snapshot may be
    /// from before that move froze it: the new group freezes it before it
    /// serves its vshard. One it does not have is no hindrance.
    #[tokio::test]
    async fn a_restore_freezes_the_keys_that_are_leaving() {
        let key = |id| MoveUnit::Key(plinth_core::Key::new(0, id));
        for says in [None, Some("WrongDc"), Some("Moved { epoch: MapEpoch(3) }")] {
            let (mut m, v) = cluster().await;
            for (id, from, dcs) in [(1, G1, (1, 2)), (2, G2, (1, 2)), (3, G1, (2, 1))] {
                let intent = MoveIntent { unit: key(id), from, to: GroupId(9), epoch: 6, dcs: Some((DcId(dcs.0), DcId(dcs.1))), dir: "app".into(), object: None };
                m.map.put(&m.keys.move_key(key(id)), &intent_value(&intent)).await.unwrap();
            }
            let freeze = Admin::FreezeStray { group: G3, unit: key(1), epoch: 7 };
            m.cluster.says.extend(says.map(|s| (freeze.clone(), s.into())));
            restore(&m, &v, G1, &gone(1), 99).await.unwrap();
            let frozen = if says.is_none() { vec![freeze] } else { vec![] };
            assert_eq!(m.cluster.steps()[1..], [frozen, vec![unfreeze(1, 2), unfreeze(2, 5)]].concat(), "{says:?}");
        }
    }

    /// Refused for another reason, the key would be served there with its
    /// vshard: the map stays as it is, and the next attempt asks again.
    #[tokio::test]
    async fn no_vshard_is_taken_while_a_key_that_is_leaving_is_not_frozen() {
        let (mut m, v) = cluster().await;
        let unit = MoveUnit::Key(plinth_core::Key::new(0, 1));
        let intent = MoveIntent { unit, from: G1, to: GroupId(9), epoch: 6, dcs: Some((DcId(1), DcId(2))), dir: "app".into(), object: None };
        m.map.put(&m.keys.move_key(unit), &intent_value(&intent)).await.unwrap();
        let freeze = Admin::FreezeStray { group: G3, unit, epoch: 7 };
        m.cluster.says.push((freeze.clone(), "Invalid(\"entries of the unit still wait for an earlier move\")".into()));
        assert!(restore(&m, &v, G1, &gone(1), 99).await.is_err());
        assert_eq!(map_of(&m, 1).await.0, G1);
        m.cluster.says.clear();
        restore(&m, &v, G1, &gone(1), 99).await.unwrap();
        assert!(m.cluster.steps().contains(&freeze));
        assert_eq!(map_of(&m, 1).await, (G3, MapEpoch(2)));
    }

    /// The restore's steps on fake engines and etcd: a new group on the
    /// engine with the fewest voter slots, the old group fenced, the base
    /// stored there, the group started, each vshard of the old group
    /// swapped to the next epoch and served; the record is the alarm.
    #[tokio::test]
    async fn a_restore_claims_fences_starts_and_takes_every_vshard() {
        let (m, v) = cluster().await;
        let line = restore(&m, &v, G1, &gone(1), 99).await.unwrap();
        assert!(line.starts_with(&format!("ALARM: group {} (voters gone: 1) restored as group {} on engine 3 from its snapshot at 40", G1.0, G3.0)), "{line}");
        let rec = RestoreRecord { to: G3, node: NodeId(3), gone: vec![NodeId(1)], at_ms: 99, end: Some((LogIndex(40), 4)), done: true, replaces: None };
        assert_eq!(record(&m, G1).await, Some(rec));
        assert_eq!(members(&m, G1).await, Some(GroupMembers { voters: vec![], learners: vec![], restored: Some(G3) }));
        assert_eq!(members(&m, G3).await, Some(GroupMembers { voters: vec![NodeId(3)], learners: vec![], restored: None }));
        assert_eq!((map_of(&m, 1).await, map_of(&m, 2).await, map_of(&m, 3).await), ((G3, MapEpoch(2)), (G3, MapEpoch(5)), (G2, MapEpoch(1))));
        let start = Admin::RestoreGroup { group: G3, from: G1, index: LogIndex(40), term: 4 };
        assert_eq!(m.cluster.steps(), vec![start, unfreeze(1, 2), unfreeze(2, 5)]);
        assert_eq!(lock(&m.cluster.bases).clone(), vec![(NodeId(3), G1, G3)]);
        // Done: a repeat changes nothing.
        assert!(restore(&m, &v, G1, &gone(1), 100).await.unwrap().contains("already"));
        assert_eq!(m.cluster.steps().len(), 3);
    }

    /// A restore stopped at any step resumes from its record: the base is
    /// stored once, a vshard swapped by the first attempt is served at its
    /// epoch, and the same new group and engine are kept.
    #[tokio::test]
    async fn a_stopped_restore_resumes_from_its_record() {
        let (m, v) = cluster().await;
        let start = Admin::RestoreGroup { group: G3, from: G1, index: LogIndex(40), term: 4 };
        lock(&m.cluster.refuse).push(start.clone());
        assert!(restore(&m, &v, G1, &gone(1), 99).await.is_err());
        assert_eq!(record(&m, G1).await.and_then(|r| r.end), Some((LogIndex(40), 4)), "the snapshot is kept");
        lock(&m.cluster.refuse).clear();
        lock(&m.cluster.refuse).push(unfreeze(2, 5));
        assert!(restore(&m, &v, G1, &gone(1), 100).await.is_err());
        assert_eq!(map_of(&m, 2).await, (G3, MapEpoch(5)), "swapped before its unfreeze failed");
        lock(&m.cluster.refuse).clear();
        assert!(restore(&m, &v, G1, &gone(1), 101).await.unwrap().starts_with("ALARM"));
        assert_eq!(m.cluster.steps(), vec![start.clone(), unfreeze(1, 2), start, unfreeze(1, 2), unfreeze(2, 5)]);
        assert_eq!(lock(&m.cluster.bases).len(), 1, "the base is stored once");
        assert_eq!(record(&m, G1).await.map(|r| (r.to, r.at_ms, r.done)), Some((G3, 99, true)));
        // A group changed by someone else meanwhile is not touched.
        let (m, v) = cluster().await;
        m.map.put(&m.keys.group_key(G1), &group_value(&GroupMembers { voters: vec![NodeId(2)], learners: vec![], restored: None })).await.unwrap();
        assert!(restore(&m, &v, G1, &gone(1), 99).await.unwrap_err().contains("no longer that of the voters 1 alone"));
        assert!(m.cluster.steps().is_empty());
        // With no snapshot in S3 there is nothing to restore from: the old
        // group is left as it is.
        let (mut m, mut v) = cluster().await;
        m.cluster.snapshots.clear();
        assert!(restore(&m, &v, G1, &gone(1), 99).await.is_err());
        assert!(m.cluster.steps().is_empty() && map_of(&m, 1).await == (G1, MapEpoch(1)), "the map is untouched");
        assert_eq!(members(&m, G1).await.map(|g| g.voters), Some(vec![NodeId(1)]));
        // Before the fence a gone engine for the new group is replaced.
        v.helpers.remove(&NodeId(3));
        m.cluster.snapshots.insert(G1, LogIndex(40));
        lock(&m.cluster.leader).insert(G3, NodeId(2));
        assert!(restore(&m, &v, G1, &gone(1), 100).await.is_ok());
        assert_eq!(record(&m, G1).await.map(|r| (r.to, r.node)), Some((G3, NodeId(2))));
        assert_eq!(members(&m, G3).await.map(|g| g.voters), Some(vec![NodeId(2)]));
    }

    /// The voter's server is back before the fence (its helper registered
    /// again while the base was stored, or while the round restored other
    /// groups): its engine serves the group, which stays its own.
    #[tokio::test]
    async fn a_voter_back_before_the_fence_keeps_its_group() {
        let (m, mut v) = cluster().await;
        let lease = back(&m, 1).await;
        for again in ["it is there", "it is gone again"] {
            let e = restore(&m, &v, G1, &gone(1), 99).await.unwrap_err();
            assert!(e.contains("a voter of it is back"), "{e}");
            assert_eq!(members(&m, G1).await, Some(GroupMembers { voters: vec![NodeId(1)], learners: vec![], restored: None }), "{again}");
            assert_eq!(map_of(&m, 1).await, (G1, MapEpoch(1)));
            assert!(m.cluster.steps().is_empty());
            m.map.expire_leases();
        }
        // Due after that, and past the fence, the restore goes on, whoever is
        // back.
        v.leases.insert(NodeId(1), lease);
        let start = Admin::RestoreGroup { group: G3, from: G1, index: LogIndex(40), term: 4 };
        lock(&m.cluster.refuse).push(start);
        assert!(restore(&m, &v, G1, &gone(1), 100).await.is_err());
        let to = members(&m, G1).await.and_then(|g| g.restored).expect("fenced");
        lock(&m.cluster.refuse).clear();
        lock(&m.cluster.leader).insert(to, NodeId(3));
        back(&m, 1).await;
        assert!(restore(&m, &v, G1, &gone(1), 101).await.unwrap().starts_with("ALARM"));
        assert_eq!(map_of(&m, 1).await.0, to);
    }

    /// A cluster whose group 1 has the voters 1, 2 and 3; engines 1 and 2 are
    /// gone, and 3 asks for votes.
    async fn lost_two() -> (Mover<FakeCluster, MemCoord>, ClusterView) {
        let (mut m, mut v) = cluster().await;
        let three = GroupMembers { voters: vec![NodeId(1), NodeId(2), NodeId(3)], learners: vec![NodeId(4)], restored: None };
        m.map.put(&m.keys.group_key(G1), &group_value(&three)).await.unwrap();
        v.groups.insert(G1, three);
        v.helpers.remove(&NodeId(2));
        last_copy(&mut m, Some(Role::NoLeader));
        (m, v)
    }

    /// What engine 3 says of its copy of group 1.
    fn last_copy(m: &mut Mover<FakeCluster, MemCoord>, role: Option<Role>) {
        let status = |role| crate::planner::tests::status(G1.0, role, 5, 50);
        m.cluster.statuses.insert(NodeId(3), role.map(status).into_iter().collect());
    }

    /// Two of three voters are gone for good: the group starts again on the
    /// third one's engine, wherever there would be more room.
    #[tokio::test]
    async fn a_rescue_starts_the_group_on_the_engine_of_its_last_copy() {
        let (m, mut v) = lost_two().await;
        v.helpers.insert(NodeId(5), "h5:1".into());
        v.peers.insert(NodeId(5), "h5:2".into());
        let lost = Lost::asked(&v, G1, NodeId(3));
        assert_eq!(lost.gone, vec![NodeId(1), NodeId(2)]);
        let line = restore(&m, &v, G1, &lost, 99).await.unwrap();
        assert!(line.contains("(voters gone: 1,2)") && line.contains("on engine 3") && line.contains("that copy had not got are lost"), "{line}");
        let start = Admin::RestoreGroup { group: G3, from: G1, index: LogIndex(40), term: 4 };
        assert_eq!(m.cluster.steps(), vec![start, unfreeze(1, 2), unfreeze(2, 5)]);
        assert_eq!(members(&m, G1).await, Some(GroupMembers { voters: vec![], learners: vec![], restored: Some(G3) }));
        assert_eq!(members(&m, G3).await.map(|g| g.voters), Some(vec![NodeId(3)]));
        assert_eq!(record(&m, G1).await.map(|r| (r.gone, r.node, r.done)), Some((vec![NodeId(1), NodeId(2)], NodeId(3), true)));
    }

    /// Every sign that the group may still work refuses its rescue, before
    /// anything is written.
    #[tokio::test]
    async fn a_group_that_may_still_work_is_not_rescued() {
        let refused = |m: Mover<FakeCluster, MemCoord>, v: ClusterView, node: u64, why: &'static str| async move {
            let before = m.map.get_prefix("").await.unwrap();
            let e = restore(&m, &v, G1, &Lost::asked(&v, G1, NodeId(node)), 99).await.unwrap_err();
            assert!(e.contains(why), "{e}");
            assert_eq!(m.map.get_prefix("").await.unwrap(), before);
            assert!(m.cluster.steps().is_empty() && lock(&m.cluster.bases).is_empty());
        };
        for role in [Role::Leader, Role::Keeper, Role::Learner] {
            let (mut m, v) = lost_two().await;
            last_copy(&mut m, Some(role));
            refused(m, v, 3, "not cut off").await;
        }
        let (m, mut v) = lost_two().await;
        v.helpers.insert(NodeId(2), "h2:1".into());
        refused(m, v, 3, "it is not gone").await;
        let (mut m, v) = lost_two().await;
        last_copy(&mut m, None);
        refused(m, v, 3, "has no copy of group").await;
        let (mut m, v) = lost_two().await;
        m.cluster.statuses.clear();
        refused(m, v, 3, "down").await;
        let (m, mut v) = lost_two().await;
        v.helpers.remove(&NodeId(3));
        refused(m, v, 3, "has no helper").await;
        // A copy of which nobody lists the engine: it hears a leader.
        let (mut m, mut v) = lost_two().await;
        v.helpers.remove(&NodeId(3));
        v.helpers.insert(NodeId(4), "h4:1".into());
        m.cluster.statuses.insert(NodeId(4), vec![crate::planner::tests::status(G1.0, Role::Learner, 5, 50)]);
        refused(m, v, 4, "not cut off").await;
        let (m, v) = lost_two().await;
        refused(m, v, 7, "it is not gone").await;
        // One of three gone: the others go on.
        let (m, v) = lost_two().await;
        let one = Lost { gone: vec![NodeId(1)], on: Some(NodeId(3)) };
        assert!(restore(&m, &v, G1, &one, 99).await.is_err());
        assert_eq!(record(&m, G1).await, None);
    }

    /// Between the claim and the fence one of the others comes back, or the
    /// last copy hears a leader: the group stays as it is.
    #[tokio::test]
    async fn a_rescue_stops_at_its_fence_if_the_group_works_again() {
        let (m, mut v) = lost_two().await;
        let lost = Lost::asked(&v, G1, NodeId(3));
        let lease = back(&m, 2).await;
        let e = restore(&m, &v, G1, &lost, 99).await.unwrap_err();
        assert!(e.contains("a voter of it is back"), "{e}");
        assert_eq!(members(&m, G1).await.map(|g| g.voters.len()), Some(3));
        assert!(m.cluster.steps().is_empty() && map_of(&m, 1).await == (G1, MapEpoch(1)));
        // Gone again: a new claim, from the newest snapshot then.
        m.map.expire_leases();
        v.leases.insert(NodeId(2), lease);
        lock(&m.cluster.leader).insert(dc1(4), NodeId(3));
        assert!(restore(&m, &v, G1, &lost, 100).await.is_ok());
        assert_eq!(lock(&m.cluster.replaced).clone(), vec![G3]);
    }

    /// Every copy is lost: the group starts from its newest snapshot, on an
    /// engine that never had one.
    #[tokio::test]
    async fn a_group_with_no_copy_left_starts_from_its_snapshot() {
        let (mut m, mut v) = lost_two().await;
        v.helpers.remove(&NodeId(3));
        v.helpers.insert(NodeId(5), "h5:1".into());
        m.cluster.statuses.insert(NodeId(5), vec![]);
        lock(&m.cluster.leader).insert(G3, NodeId(5));
        let lost = Lost::asked(&v, G1, NodeId(5));
        assert_eq!(lost.gone.len(), 3);
        assert!(restore(&m, &v, G1, &lost, 99).await.unwrap().contains("on engine 5"));
        assert_eq!(map_of(&m, 1).await.0, G3);
    }

    /// The planner carries out what an operator asked for, says why it does
    /// not yet, and takes the request away once it is done.
    #[tokio::test]
    async fn the_planner_answers_a_rescue_and_finishes_a_stopped_one() {
        let (mut m, mut v) = lost_two().await;
        last_copy(&mut m, Some(Role::Keeper));
        crate::planner::tests::works_on(&m.map, &m.keys, NodeId(4));
        crate::planner::set_rescue(&m.map, &m.keys, G1, Some(NodeId(3))).await.unwrap();
        v.rescues.insert(G1, Rescue { node: NodeId(3), waits: None });
        let (tx, rx) = tokio::sync::watch::channel(Arc::new(v));
        let mut d = crate::planner::Driver::new(m, rx, NodeId(4), crate::config::PlannerConfig::default());
        d.clock = || 0;
        d.wait_on_takeover = false;
        d.round(1_000).await.unwrap();
        let why = asked(&d.mover).await.and_then(|r| r.waits).unwrap();
        assert!(why.contains("not cut off"), "{why}");
        last_copy(&mut d.mover, Some(Role::NoLeader));
        let start = Admin::RestoreGroup { group: G3, from: G1, index: LogIndex(40), term: 4 };
        lock(&d.mover.cluster.refuse).push(start);
        d.round(1_010).await.unwrap();
        assert!(asked(&d.mover).await.and_then(|r| r.waits).is_some_and(|w| w.contains("refused")));
        // Fenced: it is finished even without the request.
        lock(&d.mover.cluster.refuse).clear();
        crate::planner::set_rescue(&d.mover.map, &d.mover.keys, G1, None).await.unwrap();
        tx.send_replace(Arc::new({
            let mut now = loaded(&d.mover).await;
            now.helpers = d.view.borrow().helpers.clone();
            now.peers = d.view.borrow().peers.clone();
            now
        }));
        let lines = d.round(1_020).await.unwrap();
        assert!(lines.iter().any(|l| l.starts_with("ALARM") && l.contains("restored as group")), "{lines:?}");
        assert_eq!((asked(&d.mover).await, d.restored), (None, 1));
        // Asked again, it is done already.
        crate::planner::set_rescue(&d.mover.map, &d.mover.keys, G1, Some(NodeId(3))).await.unwrap();
        d.round(1_030).await.unwrap();
        assert_eq!(asked(&d.mover).await, None);
    }

    /// The servers of a group came back before the rescue an operator asked for.
    /// The request does not wait for the next power cut. That is told, also if
    /// etcd's answer is lost.
    #[tokio::test]
    async fn the_request_to_rescue_a_group_that_works_is_taken_back() {
        for (followers, taken, answered) in [(1, true, true), (1, true, false), (0, false, true)] {
            let (mut m, mut v) = lost_two().await;
            last_copy(&mut m, Some(Role::Leader));
            let of_three = v.voters(G1).to_vec();
            let back = of_three.iter().filter(|n| **n != NodeId(3)).take(followers);
            for n in back {
                m.cluster.statuses.insert(*n, vec![crate::planner::tests::status(G1.0, Role::Keeper, 5, 50)]);
                v.helpers.insert(*n, format!("h{}:2", n.0));
            }
            crate::planner::tests::works_on(&m.map, &m.keys, NodeId(4));
            crate::planner::set_rescue(&m.map, &m.keys, G1, Some(NodeId(3))).await.unwrap();
            v.rescues.insert(G1, Rescue { node: NodeId(3), waits: None });
            let (_tx, rx) = tokio::sync::watch::channel(Arc::new(v));
            let mut d = crate::planner::Driver::new(m, rx, NodeId(4), crate::config::PlannerConfig::default());
            d.clock = || 0;
            d.wait_on_takeover = false;
            if !answered {
                d.mover.map.lose_answers(&d.mover.keys.rescue_key(G1), "");
            }
            let lines = crate::planner::told(d.round(1_000).await);
            assert_eq!(asked(&d.mover).await.is_none(), taken, "{followers} followers: {lines:?}");
            let told = if answered { "the request for its rescue is taken back" } else { "the request for its rescue may be taken back" };
            assert_eq!(lines.iter().any(|l| l.contains(told)), taken, "{lines:?}");
            assert_eq!(d.restored, 0);
        }
    }

    /// A planner of groups of one voter with restores off, beside `cluster`'s
    /// lost group.
    async fn restores_off() -> (crate::planner::Driver<FakeCluster, MemCoord>, tokio::sync::watch::Sender<Arc<ClusterView>>) {
        let (m, v) = cluster().await;
        let (tx, rx) = tokio::sync::watch::channel(Arc::new(v));
        let cfg = crate::config::PlannerConfig { restore_after_ms: 0, ..Default::default() };
        let mut d = crate::planner::Driver::new(m, rx, NodeId(2), cfg);
        d.clock = || 0;
        d.wait_on_takeover = false;
        (d, tx)
    }

    /// With restores off the planner starts none by itself. One that is past its
    /// fence is finished all the same: nobody serves that group.
    #[tokio::test]
    async fn a_fenced_group_is_finished_with_restores_off() {
        let (mut d, tx) = restores_off().await;
        assert_eq!(d.round(100_000).await.unwrap(), Vec::<String>::new());
        let told = d.round(900_000).await.unwrap();
        assert!(told.len() == 1 && told[0].contains("ALARM: 2 groups have no leader"), "only that: {told:?}");
        assert!(restored_groups(&d).await.is_empty());
        // Another planner stopped after the fence.
        lock(&d.mover.cluster.refuse).push(Admin::RestoreGroup { group: G3, from: G1, index: LogIndex(40), term: 4 });
        assert!(restore(&d.mover, &d.view.borrow().clone(), G1, &gone(1), 99).await.is_err());
        lock(&d.mover.cluster.refuse).clear();
        let mut now = loaded(&d.mover).await;
        (now.helpers, now.runs_with) = (d.view.borrow().helpers.clone(), d.view.borrow().runs_with.clone());
        tx.send_replace(Arc::new(now));
        let lines = d.round(900_010).await.unwrap();
        assert!(matches!(alarms(&lines)[..], [line] if line.contains("on engine 3 from its snapshot at 40: its writes")), "{lines:?}");
        assert_eq!((record(&d.mover, G1).await.map(|r| r.done), map_of(&d.mover, 1).await.0), (Some(true), G3));
    }

    /// An operator may ask for the rescue of a group of one voter: with restores
    /// off, or when it is not to wait. It is carried out, or told why not.
    #[tokio::test]
    async fn a_group_of_one_voter_is_rescued_with_restores_off() {
        let (mut d, tx) = restores_off().await;
        crate::planner::tests::works_on(&d.mover.map, &d.mover.keys, NodeId(2));
        crate::planner::set_rescue(&d.mover.map, &d.mover.keys, G1, Some(NodeId(3))).await.unwrap();
        tx.send_modify(|v| {
            let v = Arc::make_mut(v);
            v.rescues.insert(G1, Rescue { node: NodeId(3), waits: None });
            v.helpers.insert(NodeId(1), "h1:1".into());
        });
        d.round(100_000).await.unwrap();
        let why = asked(&d.mover).await.and_then(|r| r.waits).unwrap_or_default();
        assert!(why.contains("it is not gone"), "{why:?}");
        tx.send_modify(|v| drop(Arc::make_mut(v).helpers.remove(&NodeId(1))));
        d.mover.cluster.statuses.insert(NodeId(3), vec![]);
        let lines = d.round(100_010).await.unwrap();
        assert!(matches!(alarms(&lines)[..], [line] if line.contains("on engine 3 from its snapshot at 40")), "{lines:?}");
        assert_eq!((asked(&d.mover).await, map_of(&d.mover, 1).await.0), (None, G3));
    }

    /// The only voter is lost for good while the group's second copy is made.
    /// An operator may ask for the rescue on the engine that was to get it: it
    /// has no vote, but nobody else has a copy, and its log may go further than
    /// the snapshot.
    #[tokio::test]
    async fn a_group_of_one_voter_is_rescued_where_its_next_copy_was_on_its_way() {
        let (mut m, mut v) = cluster().await;
        let growing = GroupMembers { voters: vec![NodeId(1)], learners: vec![NodeId(3)], restored: None };
        m.map.put(&m.keys.group_key(G1), &group_value(&growing)).await.unwrap();
        v.groups.insert(G1, growing);
        m.cluster.statuses.insert(NodeId(3), vec![crate::planner::tests::status(G1.0, Role::NoLeader, 5, 50)]);
        let line = restore(&m, &v, G1, &Lost::asked(&v, G1, NodeId(3)), 99).await.unwrap();
        assert!(line.contains("on engine 3 from its snapshot at 40"), "{line}");
        assert_eq!(members(&m, G1).await, Some(GroupMembers { voters: vec![], learners: vec![], restored: Some(G3) }));
        assert_eq!(map_of(&m, 1).await.0, G3);
    }

    /// Engine 5 took the place of 2 in the group, and 1 and 5 were lost before
    /// that was recorded: the last copy says so, and the rescue goes on.
    #[tokio::test]
    async fn a_rescue_knows_a_change_of_members_etcd_missed() {
        let (mut m, mut v) = lost_two().await;
        let copy = |commit, voters: &[u64]| {
            let members = Members { voters: voters.iter().map(|n| NodeId(*n)).collect(), learners: vec![] };
            vec![GroupStatus { members: Some(members), ..crate::planner::tests::status(G1.0, Role::NoLeader, 5, commit) }]
        };
        v.helpers.insert(NodeId(2), "h2:1".into());
        m.cluster.statuses.insert(NodeId(3), copy(50, &[1, 3, 5]));
        crate::planner::tests::works_on(&m.map, &m.keys, NodeId(2));
        crate::planner::set_rescue(&m.map, &m.keys, G1, Some(NodeId(3))).await.unwrap();
        v.rescues.insert(G1, Rescue { node: NodeId(3), waits: None });
        let (tx, rx) = tokio::sync::watch::channel(Arc::new(v));
        let mut d = crate::planner::Driver::new(m, rx, NodeId(2), crate::config::PlannerConfig::default());
        d.clock = || 0;
        d.wait_on_takeover = false;
        // Not while etcd never heard of 5: then the list is an older one.
        let old = vec![NodeId(1), NodeId(2), NodeId(3)];
        d.mover.cluster.statuses.insert(NodeId(2), copy(49, &[1, 2, 3]));
        d.round(990).await.unwrap();
        assert_eq!(members(&d.mover, G1).await.unwrap().voters, old);
        // 5 was on its way. Not while 2, a voter as far as etcd knows, does not
        // answer, or has more than the last copy.
        let on_its_way = GroupMembers { voters: old.clone(), learners: vec![NodeId(5)], restored: None };
        d.mover.map.put(&d.mover.keys.group_key(G1), &group_value(&on_its_way)).await.unwrap();
        tx.send_modify(|v| drop(Arc::make_mut(v).groups.insert(G1, on_its_way)));
        d.mover.cluster.statuses.remove(&NodeId(2));
        d.round(1_000).await.unwrap();
        assert_eq!(members(&d.mover, G1).await.unwrap().voters, old);
        d.mover.cluster.statuses.insert(NodeId(2), copy(51, &[1, 2, 3]));
        d.round(1_010).await.unwrap();
        assert_eq!(members(&d.mover, G1).await.unwrap().voters, old);
        assert!(asked(&d.mover).await.and_then(|r| r.waits).is_some_and(|w| w.contains("it is not gone")));
        d.mover.cluster.statuses.insert(NodeId(2), copy(49, &[1, 2, 3]));
        d.round(1_020).await.unwrap();
        let now = members(&d.mover, G1).await.unwrap();
        assert_eq!(now.voters, vec![NodeId(1), NodeId(3), NodeId(5)]);
        tx.send_modify(|v| drop(Arc::make_mut(v).groups.insert(G1, now)));
        d.round(1_030).await.unwrap();
        assert_eq!((record(&d.mover, G1).await.map(|r| r.gone), d.restored), (Some(vec![NodeId(1), NodeId(5)]), 1));
    }

    /// Engine 2 has an old copy of a vshard of group 8: a round that comes to
    /// that says so (`planned`).
    async fn with_a_stray(m: &mut Mover<FakeCluster, MemCoord>) {
        let v = VShardId(9);
        m.map.put(&m.keys.map_key(v), &map_value(dc1(8), MapEpoch(1))).await.unwrap();
        let status = crate::planner::tests::status(2, Role::Leader, 1, 100);
        m.cluster.statuses.insert(NodeId(2), vec![GroupStatus { strays: vec![v], ..status }]);
    }

    fn planned(lines: &[String]) -> bool {
        lines.iter().any(|l| l.contains("keeps v9 for now"))
    }

    /// The planner's driver: a lone voter missing for `restore_after_ms`
    /// gets its group restored in the next round, and the round stops there.
    #[tokio::test]
    async fn the_planner_restores_a_group_whose_voter_is_gone_for_the_timeout() {
        let (mut m, v) = cluster().await;
        with_a_stray(&mut m).await;
        let (_tx, rx) = tokio::sync::watch::channel(Arc::new(v));
        let cfg = crate::config::PlannerConfig { restore_after_ms: 10, ..Default::default() };
        let mut d = crate::planner::Driver::new(m, rx, NodeId(2), cfg);
        d.clock = || 0;
        d.wait_on_takeover = false;
        let lines = d.round(1_000).await.unwrap();
        assert!(planned(&lines) && !lines.iter().any(|l| l.contains("ALARM")), "missing since now: {lines:?}");
        let lines = d.round(1_010).await.unwrap();
        assert!(lines.iter().any(|l| l.starts_with(&format!("ALARM: group {} ", G1.0))), "{lines:?}");
        assert_eq!(d.restored, 1);
        assert_eq!(map_of(&d.mover, 1).await.0, G3);
        assert!(!planned(&lines), "the restoring round plans nothing more");
        // The next view: group 1 restored, group 3 serving its vshards. A
        // round finds nothing to restore and plans as usual.
        let mut next = (**d.view.borrow()).clone();
        for (k, val) in d.mover.map.get_prefix("").await.unwrap() {
            if let Some(vs) = d.mover.keys.parse_map_key(&k) {
                next.map.insert(vs, parse_map_value(&val).unwrap());
            } else if let Some(g) = d.mover.keys.parse_group_key(&k) {
                next.groups.insert(g, parse_group_value(&val).unwrap());
            }
        }
        assert_eq!(next.groups.get(&G1).map(|m| m.restored), Some(Some(G3)));
        _tx.send_replace(Arc::new(next));
        let steps = d.mover.cluster.steps().len();
        let lines = d.round(1_020).await.unwrap();
        assert!(!lines.iter().any(|l| l.contains("restore")), "{lines:?}");
        assert_eq!(d.mover.cluster.steps().len(), steps);
        assert!(planned(&lines), "{lines:?}");
    }

    /// Five servers with a group of one voter each, `engines` engines on every
    /// one, and a planner on engine 1 that waits for 10 ms.
    async fn five_servers(engines: u64) -> (crate::planner::Driver<FakeCluster, MemCoord>, tokio::sync::watch::Sender<Arc<ClusterView>>) {
        let mut c = FakeCluster::default();
        let mut v = ClusterView::default();
        let (map, keys) = (MemCoord::new(), EtcdKeys::default());
        for n in 1..=5 * engines {
            let one = GroupMembers { voters: vec![NodeId(n)], learners: vec![], restored: None };
            map.put(&keys.group_key(dc1(n)), &group_value(&one)).await.unwrap();
            v.groups.insert(dc1(n), one);
            v.map.insert(VShardId(n as u16), (dc1(n), MapEpoch(1)));
            v.peers.insert(NodeId(n), format!("server{}:{n}", n.div_ceil(engines)));
            v.helpers.insert(NodeId(n), format!("server{}:h{n}", n.div_ceil(engines)));
            v.fences.insert(NodeId(n), "10".into());
            c.snapshots.insert(dc1(n), LogIndex(40));
            c.statuses.insert(NodeId(n), vec![]);
            lock(&c.leader).insert(dc1(5 * engines + n), NodeId(1));
        }
        let m = Mover { cluster: c, map, keys, dc: DcId(1), step_timeout: Duration::ZERO };
        let (tx, rx) = tokio::sync::watch::channel(Arc::new(v));
        let cfg = crate::config::PlannerConfig { restore_after_ms: 10, ..Default::default() };
        let mut d = crate::planner::Driver::new(m, rx, NodeId(1), cfg);
        d.clock = || 0;
        d.wait_on_takeover = false;
        (d, tx)
    }

    /// The helpers of these engines are missing, all others are there.
    fn only_missing(tx: &tokio::sync::watch::Sender<Arc<ClusterView>>, gone: &[u64]) {
        tx.send_modify(|v| {
            let v = Arc::make_mut(v);
            v.helpers = v.peers.iter().filter(|(n, _)| !gone.contains(&n.0)).map(|(n, a)| (*n, a.clone())).collect();
        });
    }

    async fn restored_groups(d: &crate::planner::Driver<FakeCluster, MemCoord>) -> Vec<GroupId> {
        let entries = d.mover.map.get_prefix(d.mover.keys.restores_prefix()).await.unwrap();
        entries.iter().filter_map(|(k, _)| d.mover.keys.parse_restore_key(k)).collect()
    }

    fn alarms(lines: &[String]) -> Vec<&String> {
        lines.iter().filter(|l| l.starts_with("ALARM")).collect()
    }

    /// The server of a group of one voter is lost while the group's second copy
    /// is made, and an operator says that it is gone for good: the group is due
    /// as any other.
    #[tokio::test]
    async fn a_group_whose_next_copy_was_on_its_way_is_restored() {
        let (mut d, tx) = five_servers(1).await;
        let growing = GroupMembers { voters: vec![NodeId(5)], learners: vec![NodeId(2)], restored: None };
        d.mover.map.put(&d.mover.keys.group_key(dc1(5)), &group_value(&growing)).await.unwrap();
        tx.send_modify(|v| drop(Arc::make_mut(v).groups.insert(dc1(5), growing)));
        only_missing(&tx, &[5]);
        d.round(100_000).await.unwrap();
        d.round(100_010).await.unwrap();
        assert_eq!((restored_groups(&d).await, d.restored), (vec![dc1(5)], 1));
    }

    /// The engine with the fewest groups has no way to S3, or does not run beside
    /// its helper, which shows only now that it is to restore the groups of a
    /// lost server. The next one does it, also those after the first at once.
    #[tokio::test]
    async fn an_engine_that_cannot_restore_is_not_asked_for_ever() {
        for wrong in ["no free id", "no base", "no engine"] {
            let (mut d, tx) = five_servers(1).await;
            // Server 6 is new: no group is there yet.
            tx.send_modify(|v| drop(Arc::make_mut(v).peers.insert(NodeId(6), "server6:6".into())));
            only_missing(&tx, &[5]);
            if wrong != "no engine" {
                d.mover.cluster.statuses.insert(NodeId(6), vec![]);
            }
            match wrong {
                "no free id" => d.mover.cluster.gone.push(NodeId(6)),
                "no base" => lock(&d.mover.cluster.no_base).push(NodeId(6)),
                _ => {}
            }
            d.round(100_000).await.unwrap();
            let lines = d.round(100_010).await.unwrap();
            assert!(d.restored == 0 && lines.iter().any(|l| l.contains("engine 6: ")), "{lines:?}");
            d.round(100_020).await.unwrap();
            assert_eq!(d.restored, 1, "engine 6 is asked again and again");
            let rec = record(&d.mover, dc1(5)).await.unwrap();
            assert!(rec.done && rec.node != NodeId(6));
        }
    }

    /// The base of a large group takes longer than an ask waits, on every engine.
    /// The one that is at it is asked on, in this round and the next: no other
    /// starts anew.
    #[tokio::test]
    async fn a_base_that_takes_long_is_waited_for() {
        for more in [BASE_WAITS - 1, BASE_WAITS + 1] {
            let (mut d, tx) = five_servers(1).await;
            only_missing(&tx, &[5]);
            lock(&d.mover.cluster.slow).extend((1..=4).map(|n| (NodeId(n), more)));
            d.round(100_000).await.unwrap();
            d.round(100_010).await.unwrap();
            assert_eq!(d.restored, u64::from(more < BASE_WAITS), "{more} asks more");
            if more >= BASE_WAITS {
                d.round(100_020).await.unwrap();
            }
            assert_eq!(d.restored, 1, "{more} asks more");
            let used = lock(&d.mover.cluster.slow).values().filter(|left| **left < more).count();
            assert_eq!(used, 1, "{more} asks more: engines that began");
        }
    }

    /// A group is due, and the engine its restore was given to fails. The
    /// operator names another: that one gets it at once.
    #[tokio::test]
    async fn a_rescue_counts_for_a_group_that_is_due() {
        let (mut d, tx) = five_servers(1).await;
        only_missing(&tx, &[5]);
        lock(&d.mover.cluster.no_base).extend([1, 2, 4].map(NodeId));
        d.round(100_000).await.unwrap();
        d.round(100_010).await.unwrap();
        assert!(d.restored == 0 && record(&d.mover, dc1(5)).await.is_some_and(|r| r.node == NodeId(1)));
        d.mover.cluster.statuses.insert(NodeId(3), vec![]);
        crate::planner::tests::works_on(&d.mover.map, &d.mover.keys, NodeId(1));
        crate::planner::set_rescue(&d.mover.map, &d.mover.keys, dc1(5), Some(NodeId(3))).await.unwrap();
        tx.send_modify(|v| drop(Arc::make_mut(v).rescues.insert(dc1(5), Rescue { node: NodeId(3), waits: None })));
        d.round(100_020).await.unwrap();
        assert!(record(&d.mover, dc1(5)).await.is_some_and(|r| r.node == NodeId(3) && r.done), "the planner's own choice won");
        assert_eq!(d.mover.map.get(&d.mover.keys.rescue_key(dc1(5))).await, Ok(None));
    }

    /// After a power cut one server is up first. The others are in their boot,
    /// with all their data: no group of theirs is restored from an older copy.
    /// Once the others are back, the one that is still missing is waited for as
    /// long as any.
    #[tokio::test]
    async fn no_group_is_restored_while_many_servers_are_gone_at_once() {
        let (mut d, tx) = five_servers(1).await;
        only_missing(&tx, &[2, 3, 4, 5]);
        assert_eq!(alarms(&d.round(100_000).await.unwrap()).len(), 0, "they may be back in time");
        let lines = d.round(100_010).await.unwrap();
        assert!(restored_groups(&d).await.is_empty(), "{lines:?}");
        assert_eq!(d.restored, 0);
        assert_eq!(members(&d.mover, dc1(2)).await.unwrap().voters, [NodeId(2)]);
        assert!(matches!(alarms(&lines)[..], [line] if line.contains("4 servers") && line.contains("drain")), "{lines:?}");
        assert_eq!(alarms(&d.round(100_020).await.unwrap()).len(), 0, "said once a minute");
        only_missing(&tx, &[5]);
        d.round(100_025).await.unwrap();
        d.round(100_034).await.unwrap();
        assert!(restored_groups(&d).await.is_empty(), "missing alone for a moment");
        d.round(100_035).await.unwrap();
        assert_eq!(restored_groups(&d).await, [dc1(5)]);
        assert_eq!(members(&d.mover, dc1(4)).await.unwrap().voters, [NodeId(4)], "a server that came back serves again");
    }

    /// Server 4 is gone for good, and its group has nothing in S3: that stays
    /// behind. Server 5 dies weeks later, alone: its group is restored, also by a
    /// planner that did not see the first death, unless group 4 owns a vshard:
    /// that planner has yet to find that there is nothing to wait for.
    #[tokio::test]
    async fn a_group_that_stored_nothing_does_not_hold_up_the_next_servers() {
        for (owns, takeover) in [(false, false), (false, true), (true, false)] {
            let (mut d, tx) = five_servers(1).await;
            d.mover.cluster.snapshots.remove(&dc1(4));
            if !owns {
                tx.send_modify(|v| Arc::make_mut(v).map.retain(|_, (g, _)| *g != dc1(4)));
            }
            only_missing(&tx, &[4]);
            d.round(100_000).await.unwrap();
            let lines = d.round(100_010).await.unwrap();
            assert!(lines.iter().any(|l| l.contains("nothing")), "{lines:?}");
            if takeover {
                let lock = d.mover.keys.planner_lock().to_string();
                for (holder, now) in [("9 7", 100_020), ("", 100_030)] {
                    d.mover.map.put(&lock, holder).await.unwrap();
                    d.round(now).await.unwrap();
                }
            }
            only_missing(&tx, &[4, 5]);
            d.round(200_000).await.unwrap();
            let lines = d.round(200_010).await.unwrap();
            assert!(restored_groups(&d).await.contains(&dc1(5)), "owns {owns}, takeover {takeover}: {lines:?}");
            assert!(alarms(&lines).iter().all(|l| !l.contains("gone at once")), "{lines:?}");
            // Server 4 is back, with writes of its own: it counts again.
            only_missing(&tx, &[]);
            d.round(200_020).await.unwrap();
            only_missing(&tx, &[3, 4]);
            tx.send_modify(|v| Arc::make_mut(v).map.extend([(VShardId(4), (dc1(4), MapEpoch(2)))]));
            d.round(200_030).await.unwrap();
            d.round(200_040).await.unwrap();
            assert!(!restored_groups(&d).await.contains(&dc1(3)), "two at once");
        }
    }

    /// Etcd is away, or was put back from an older copy: whoever is up cannot say
    /// so, and the planner does not look. What it saw before does not grow old
    /// meanwhile: neither a voter that is missing, nor that many were.
    #[tokio::test]
    async fn a_time_without_a_look_does_not_count() {
        for (away, before) in [(true, vec![5]), (false, vec![5]), (true, vec![2, 3, 4, 5])] {
            let (mut d, tx) = five_servers(1).await;
            only_missing(&tx, &before);
            d.round(100_000).await.unwrap();
            for now in [200_000, 300_000] {
                if away {
                    d.mover.map.set_down(true);
                    assert!(d.round(now).await.is_err());
                    d.mover.map.set_down(false);
                } else {
                    let unknown = crate::planner::tests::status(9, Role::Leader, 1, 1);
                    d.mover.cluster.statuses.insert(NodeId(1), vec![unknown]);
                    d.round(now).await.unwrap();
                    d.mover.cluster.statuses.insert(NodeId(1), vec![]);
                }
            }
            only_missing(&tx, &[5]);
            for now in [400_000, 400_009] {
                d.round(now).await.unwrap();
                assert!(restored_groups(&d).await.is_empty(), "away {away}, {before:?}: it may have been back until {now}");
            }
            d.round(400_010).await.unwrap();
            assert_eq!(restored_groups(&d).await, [dc1(5)]);
        }
    }

    /// Server 5 comes back while a round restores the first of its groups, and
    /// goes again. The second one, which was due as well, may have taken writes:
    /// it waits anew.
    #[tokio::test]
    async fn a_return_during_a_long_round_keeps_the_groups_not_restored_yet() {
        let (mut d, tx) = five_servers(1).await;
        let (second, tx) = (dc1(6), Arc::new(tx));
        let one = GroupMembers { voters: vec![NodeId(5)], learners: vec![], restored: None };
        d.mover.map.put(&d.mover.keys.group_key(second), &group_value(&one)).await.unwrap();
        d.mover.cluster.snapshots.insert(second, LogIndex(40));
        tx.send_modify(|v| drop(Arc::make_mut(v).groups.insert(second, one.clone())));
        only_missing(&tx, &[5]);
        d.round(100_000).await.unwrap();
        let etcd = tx.clone();
        d.mover.cluster.meanwhile = Some(Box::new(move || {
            etcd.send_modify(|v| drop(Arc::make_mut(v).leases.insert(NodeId(5), "7".into())));
        }));
        d.round(100_010).await.unwrap();
        assert_eq!(restored_groups(&d).await, [dc1(5)]);
        assert_eq!(members(&d.mover, second).await, Some(one));
    }

    /// The same, but the planner's view does not show it yet when the group's
    /// turn comes: the fence asks etcd.
    #[tokio::test]
    async fn a_return_the_view_does_not_show_keeps_the_group() {
        let (mut d, tx) = five_servers(1).await;
        only_missing(&tx, &[5]);
        d.round(100_000).await.unwrap();
        d.mover.map.race_next_cas(&node_key(d.mover.keys.leases_prefix(), NodeId(5)), "7");
        let lines = d.round(100_010).await.unwrap();
        assert!(lines.iter().any(|l| l.contains("a voter of it is back")), "{lines:?}");
        assert_eq!(members(&d.mover, dc1(5)).await.unwrap().voters, [NodeId(5)]);
        // Seen now, it waits anew.
        tx.send_modify(|v| drop(Arc::make_mut(v).leases.insert(NodeId(5), "7".into())));
        for (now, restored) in [(100_020, 0), (100_029, 0), (100_030, 1)] {
            d.round(now).await.unwrap();
            assert_eq!(d.restored, restored, "at {now}");
        }
    }

    /// Two engines of a server are gone, and etcd with them while the group of
    /// the second one is restored. The operator hears all the same, once, that
    /// the first group lost writes.
    #[tokio::test]
    async fn a_round_that_fails_tells_what_it_restored() {
        let (d, tx) = five_servers(2).await;
        let map = Arc::new(d.mover.map);
        let m = Mover { cluster: d.mover.cluster, map: map.clone(), keys: d.mover.keys, dc: d.mover.dc, step_timeout: d.mover.step_timeout };
        let cfg = crate::config::PlannerConfig { restore_after_ms: 10, ..Default::default() };
        let mut d = crate::planner::Driver::new(m, d.view, NodeId(1), cfg);
        d.clock = || 0;
        d.wait_on_takeover = false;
        only_missing(&tx, &[9, 10]);
        d.round(100_000).await.unwrap();
        let (etcd, bases) = (map.clone(), std::sync::atomic::AtomicU32::new(0));
        d.mover.cluster.meanwhile = Some(Box::new(move || etcd.set_down(bases.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 1)));
        let lines = crate::planner::told(d.round(100_010).await);
        let starts = [format!("ALARM: group {} (voters gone: 9) restored", dc1(9).0), format!("restore of group {} failed", dc1(10).0), "round failed: ".into()];
        assert!(lines.len() == 3 && lines.iter().zip(&starts).all(|(line, start)| line.starts_with(start)), "{lines:#?}");
        assert!(lines[0].contains("its writes after it are lost"));
        d.mover.cluster.meanwhile = None;
        map.set_down(false);
        let lines = crate::planner::told(d.round(100_020).await);
        assert!(matches!(alarms(&lines)[..], [line] if line.starts_with(&format!("ALARM: group {} ", dc1(10).0))), "{lines:#?}");
    }

    /// Etcd does what a step asks, and its answer is lost: the record of a
    /// restore is done, or the operator's request gone. No later round comes back
    /// to it, so this one tells.
    #[tokio::test]
    async fn what_etcd_did_without_an_answer_is_told() {
        let restored = format!("ALARM: group {} (voters gone: 5) restored", dc1(5).0);
        // What is written to the record of the restore, and to the request.
        for (asked, restore, rescue) in [(false, ";done=1", None), (true, ";done=1", None), (true, ";none", Some("")), (true, ";done=1", Some(";waits="))] {
            let (mut d, tx) = five_servers(1).await;
            d.mover.cluster.statuses.insert(NodeId(3), vec![]);
            crate::planner::tests::works_on(&d.mover.map, &d.mover.keys, NodeId(1));
            if asked {
                crate::planner::set_rescue(&d.mover.map, &d.mover.keys, dc1(5), Some(NodeId(3))).await.unwrap();
            }
            only_missing(&tx, &[5]);
            d.mover.map.lose_answers(&d.mover.keys.restore_key(dc1(5)), restore);
            rescue.iter().for_each(|part| d.mover.map.lose_answers(&d.mover.keys.rescue_key(dc1(5)), part));
            let first = crate::planner::told(d.round(100_000).await);
            let lines = [first, crate::planner::told(d.round(100_010).await)].concat();
            assert!(record(&d.mover, dc1(5)).await.is_some_and(|r| r.done), "{restore} {rescue:?}: {lines:#?}");
            assert_eq!(lines.iter().filter(|l| l.contains(&restored)).count(), 1, "{restore} {rescue:?}: {lines:#?}");
        }
    }

    /// Nor does one come back to a group that has nothing to restore.
    #[tokio::test]
    async fn a_group_with_nothing_to_restore_is_told_though_its_claim_stays() {
        let (mut d, tx) = five_servers(1).await;
        d.mover.cluster.snapshots.remove(&dc1(5));
        tx.send_modify(|v| Arc::make_mut(v).map.retain(|_, (g, _)| *g != dc1(5)));
        only_missing(&tx, &[5]);
        d.round(100_000).await.unwrap();
        d.mover.map.lose_answers(&d.mover.keys.group_key(dc1(6)), "");
        let lines = crate::planner::told(d.round(100_010).await);
        assert!(matches!(&lines[..], [told, end] if told.contains("stored nothing") && end.starts_with("round failed")), "{lines:#?}");
    }

    /// The operator names a server that will not come back: its group is
    /// restored, those of the others wait on.
    #[tokio::test]
    async fn a_drained_server_that_is_gone_has_its_groups_restored_among_many() {
        let (mut d, tx) = five_servers(1).await;
        only_missing(&tx, &[2, 3, 4]);
        d.round(100_000).await.unwrap();
        d.round(100_010).await.unwrap();
        tx.send_modify(|v| drop(Arc::make_mut(v).drains.insert(NodeId(3), String::new())));
        let lines = d.round(100_020).await.unwrap();
        assert_eq!(restored_groups(&d).await, [dc1(3)], "{lines:?}");
        // One that is only just gone may be back: its engine is not fenced yet.
        only_missing(&tx, &[2, 4, 5]);
        tx.send_modify(|v| drop(Arc::make_mut(v).drains.insert(NodeId(5), String::new())));
        d.round(100_025).await.unwrap();
        assert_eq!(restored_groups(&d).await, [dc1(3)]);
    }

    /// A group waits as long as the helper of its voter recorded: the engine
    /// fences itself in time for that. The planner's own time may be another one.
    #[tokio::test]
    async fn a_group_waits_as_long_as_its_voters_helper_recorded() {
        let (mut d, tx) = five_servers(1).await;
        only_missing(&tx, &[5]);
        tx.send_modify(|v| drop(Arc::make_mut(v).fences.insert(NodeId(5), "40".into())));
        for now in [100_000, 100_010, 100_039] {
            d.round(now).await.unwrap();
            assert!(restored_groups(&d).await.is_empty(), "its engine may still serve at {now}");
        }
        d.round(100_040).await.unwrap();
        assert_eq!(restored_groups(&d).await, [dc1(5)]);
    }

    /// The helper of an engine runs without restores, or never heard that the
    /// engine fences itself: it may serve for ever, and an operator is told.
    #[tokio::test]
    async fn a_group_whose_engine_may_serve_for_ever_is_not_restored() {
        for recorded in [Some("0"), None] {
            let (mut d, tx) = five_servers(1).await;
            only_missing(&tx, &[5]);
            tx.send_modify(|v| {
                let fences = &mut Arc::make_mut(v).fences;
                fences.remove(&NodeId(5));
                fences.extend(recorded.map(|r| (NodeId(5), r.to_string())));
            });
            assert_eq!(alarms(&d.round(100_000).await.unwrap()).len(), 0, "its helper may be back in time");
            let lines = d.round(100_010).await.unwrap();
            assert!(matches!(alarms(&lines)[..], [line] if line.contains("[5]") && line.contains("rescue")), "{lines:?}");
            assert_eq!(alarms(&d.round(100_020).await.unwrap()).len(), 0, "said once a minute");
            d.round(900_000).await.unwrap();
            assert!(restored_groups(&d).await.is_empty(), "recorded {recorded:?}");
        }
    }

    /// The engines of one server go with it: that is one server.
    #[tokio::test]
    async fn the_engines_of_one_server_count_once() {
        let (mut d, tx) = five_servers(2).await;
        only_missing(&tx, &[9, 10]);
        d.round(100_000).await.unwrap();
        d.round(100_010).await.unwrap();
        assert_eq!(restored_groups(&d).await, [dc1(9), dc1(10)]);
    }

    /// A driver on engine 2 of `cluster`, whose engine 2 runs its group 2 and
    /// the groups `runs`.
    async fn driver_beside(runs: &[u64]) -> crate::planner::Driver<FakeCluster, MemCoord> {
        let (mut m, v) = cluster().await;
        let leads = |g: &u64| crate::planner::tests::status(*g, Role::Leader, 1, 500);
        m.cluster.statuses.insert(NodeId(2), [2].iter().chain(runs).map(leads).collect());
        let cfg = crate::config::PlannerConfig { restore_after_ms: 10, ..Default::default() };
        let mut d = crate::planner::Driver::new(m, plinth_directory::static_view(v).1, NodeId(2), cfg);
        d.clock = || 0;
        d.wait_on_takeover = false;
        d
    }

    /// Etcd was put back from a copy older than the restore of group 1 as group
    /// 3, which engine 2 runs since. Etcd's group 1, with a voter long gone, is
    /// not restored again: that would take group 3's id, and delete what it
    /// stored. The planner does nothing until etcd knows group 3.
    #[tokio::test]
    async fn an_etcd_older_than_the_engines_is_not_acted_on() {
        // The copy may also be from the middle of the restore.
        for claimed in [false, true] {
            let mut d = driver_beside(&[3]).await;
            if claimed {
                let rec = RestoreRecord { to: G3, node: NodeId(2), gone: vec![NodeId(1)], at_ms: 5, end: None, done: false, replaces: None };
                d.mover.map.put(&d.mover.keys.restore_key(G1), &restore_value(&rec)).await.unwrap();
                d.mover.map.put(&d.mover.keys.group_key(G3), &group_value(&RESERVED)).await.unwrap();
            }
            // Nor is a move ended that is recorded in it.
            record_move(&d.mover, MoveUnit::VShard(VShardId(3)), G1).await;
            let before = d.mover.map.get_prefix(d.mover.keys.root()).await.unwrap();
            let lines = d.round(100_000).await.unwrap();
            assert!(matches!(&lines[..], [l] if l.starts_with("ALARM") && l.contains(&G3.0.to_string()) && l.contains("engine 2")), "{lines:?}");
            assert_eq!(d.round(100_010).await.unwrap(), [""; 0], "said once a minute");
            // The engine does not answer just now.
            let runs = d.mover.cluster.statuses.remove(&NodeId(2)).unwrap();
            assert_eq!(d.round(100_020).await.unwrap(), [""; 0]);
            let mut now = d.mover.map.get_prefix(d.mover.keys.root()).await.unwrap();
            now.retain(|(k, _)| k != d.mover.keys.planner_lock());
            assert_eq!(now, before, "claimed {claimed}");
            assert!(d.mover.cluster.steps().is_empty() && lock(&d.mover.cluster.bases).is_empty());
            // An operator writes what is missing: the planner goes on.
            d.mover.cluster.statuses.insert(NodeId(2), runs);
            let one = GroupMembers { voters: vec![NodeId(2)], learners: vec![], restored: None };
            d.mover.map.put(&d.mover.keys.group_key(G3), &group_value(&one)).await.unwrap();
            assert!(!d.round(100_030).await.unwrap().is_empty());
        }
    }

    /// A group whose record has not reached this helper's view yet, and a copy
    /// of a group of another DC, say nothing about etcd's age.
    #[tokio::test]
    async fn a_view_that_lags_behind_does_not_stop_the_planner() {
        let mut d = driver_beside(&[3]).await;
        let one = GroupMembers { voters: vec![NodeId(2)], learners: vec![], restored: None };
        d.mover.map.put(&d.mover.keys.group_key(G3), &group_value(&one)).await.unwrap();
        let others = GroupStatus { group: GroupId::in_dc(DcId(2), 1).unwrap(), ..crate::planner::tests::status(2, Role::Learner, 1, 500) };
        d.mover.cluster.statuses.get_mut(&NodeId(2)).unwrap().push(others);
        lock(&d.mover.cluster.leader).insert(dc1(4), NodeId(3));
        d.round(100_000).await.unwrap();
        d.round(100_010).await.unwrap();
        assert_eq!((d.restored, record(&d.mover, G1).await.map(|r| r.to)), (1, Some(dc1(4))));
    }

    /// A restore leaves a vshard that never came to the restored group to the
    /// move that is recorded. That one is somebody else's, who may be gone: the
    /// planner ends it in its next round. Another group's move is no concern.
    #[tokio::test]
    async fn the_planner_ends_the_moves_of_a_group_it_restored() {
        let (m, v) = cluster().await;
        let (_tx, rx) = tokio::sync::watch::channel(Arc::new(v));
        let cfg = crate::config::PlannerConfig { restore_after_ms: 10, ..Default::default() };
        let mut d = crate::planner::Driver::new(m, rx, NodeId(2), cfg);
        d.clock = || 0;
        d.wait_on_takeover = false;
        d.round(1_000).await.unwrap();
        lock(&d.mover.cluster.leader).insert(G2, NodeId(2));
        let (its, other) = (MoveUnit::VShard(VShardId(1)), MoveUnit::VShard(VShardId(3)));
        record_move(&d.mover, its, G1).await;
        record_move(&d.mover, other, dc1(9)).await;
        d.round(1_010).await.unwrap();
        assert_eq!(map_of(&d.mover, 1).await, (G3, MapEpoch(2)));
        d.mover.cluster.restored.insert(G1, G3);
        d.round(1_020).await.unwrap();
        assert_eq!(map_of(&d.mover, 1).await, (G2, MapEpoch(3)), "back at its source");
        let open: Vec<MoveUnit> = recorded_moves(&d.mover).await.unwrap().iter().map(|i| i.unit).collect();
        assert_eq!(open, vec![other]);
    }

    /// A group that cannot be restored yet (no snapshot in S3) is tried
    /// every round, and the round goes on to plan the rest.
    #[tokio::test]
    async fn a_restore_that_fails_does_not_hold_up_the_round() {
        let (mut m, v) = cluster().await;
        with_a_stray(&mut m).await;
        m.cluster.snapshots.clear();
        let (_tx, rx) = tokio::sync::watch::channel(Arc::new(v));
        let cfg = crate::config::PlannerConfig { restore_after_ms: 10, ..Default::default() };
        let mut d = crate::planner::Driver::new(m, rx, NodeId(2), cfg);
        d.clock = || 0;
        d.wait_on_takeover = false;
        d.round(1_000).await.unwrap();
        for now in [1_010, 1_020] {
            let lines = d.round(now).await.unwrap();
            assert!(lines.iter().any(|l| l.starts_with(&format!("restore of group {} failed", G1.0))), "{lines:?}");
            assert!(planned(&lines), "the round went on to plan: {lines:?}");
        }
        assert_eq!(d.restored, 0);
    }

    /// Group 1 gave its vshards away before its engine died. It is restored all
    /// the same. If nothing of it is in S3 there is nothing to restore: that is
    /// said once, and it leaves no claim behind. It is tried again once the
    /// map gives it a vshard.
    #[tokio::test]
    async fn a_group_without_vshards_is_restored_if_it_stored_anything() {
        for stored in [true, false] {
            let (mut m, mut v) = cluster().await;
            for vs in [1, 2] {
                m.map.put(&m.keys.map_key(VShardId(vs)), &map_value(G2, MapEpoch(9))).await.unwrap();
                v.map.insert(VShardId(vs), (G2, MapEpoch(9)));
            }
            if !stored {
                m.cluster.snapshots.clear();
            }
            let (tx, rx) = tokio::sync::watch::channel(Arc::new(v.clone()));
            let cfg = crate::config::PlannerConfig { restore_after_ms: 10, ..Default::default() };
            let mut d = crate::planner::Driver::new(m, rx, NodeId(2), cfg);
            d.clock = || 0;
            d.wait_on_takeover = false;
            d.round(1_000).await.unwrap();
            let lines = d.round(1_010).await.unwrap();
            if stored {
                assert_eq!(d.restored, 1, "{lines:?}");
                assert_eq!(d.mover.cluster.steps(), vec![Admin::RestoreGroup { group: G3, from: G1, index: LogIndex(40), term: 4 }]);
                continue;
            }
            assert!(lines.iter().any(|l| l.contains("owns no vshard and stored nothing")), "{lines:?}");
            let claims = |m: &Mover<FakeCluster, MemCoord>| [m.keys.restore_key(G1), m.keys.group_key(G3)];
            for key in claims(&d.mover) {
                assert_eq!(d.mover.map.get(&key).await.unwrap(), None, "{key}");
            }
            let lines = d.round(1_020).await.unwrap();
            assert!(!lines.iter().any(|l| l.contains("stored nothing") || l.starts_with("restore of")), "{lines:?}");
            v.map.insert(VShardId(1), (G1, MapEpoch(10)));
            tx.send(Arc::new(v)).unwrap();
            let lines = d.round(1_030).await.unwrap();
            assert!(lines.iter().any(|l| l.starts_with(&format!("restore of group {} failed", G1.0))), "{lines:?}");
        }
    }

    /// The new engine's helper's part: group 1's chain merged up to its
    /// newest snapshot, under group 3's name, with group 1's side part there. A repeat keeps the index even after group 1 wrote
    /// another snapshot; an object of other contents is an alarm.
    #[tokio::test(flavor = "multi_thread")]
    async fn store_base_regroups_the_newest_chain_and_the_other_stores_get_it() {
        let d = std::env::temp_dir().join(format!("plinth-restore-base-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let data = d.to_string_lossy().to_string();
        crate::files::reset_tmp(&data).await.unwrap();
        let (home, backup) = (Arc::new(MemStore::new(DcId(1))), Arc::new(MemStore::new(DcId(2))));
        let stores = vec![home.clone(), backup.clone()];
        let mut st = plinth_state::State::<plinth_kvtest::Kv>::new(G1, DcId(1), &plinth_core::config::Tune::default());
        let whole = |st: &mut plinth_state::State<plinth_kvtest::Kv>, at: u64| {
            st.apply(LogIndex(at), at / 2, plinth_core::LogTime(at), &[], &mut plinth_state::Effects::default());
            st.snapshot_begin().unwrap();
            let mut out = Vec::new();
            while let Some(chunk) = st.snapshot_next(1 << 20) {
                out.extend_from_slice(&chunk);
            }
            out
        };
        let (base4, delta5) = (whole(&mut st, 4), whole(&mut st, 5));
        let key = |g, kind, i| object_key(g, kind, LogIndex(i));
        let (etcd, keys) = (MemCoord::new(), EtcdKeys::default());
        let claim = |node| Claim { etcd: &etcd, keys: &keys, node: NodeId(node) };
        let mut rec = RestoreRecord { to: G3, node: NodeId(3), gone: vec![NodeId(1)], at_ms: 1, end: None, done: false, replaces: None };
        etcd.put(&keys.group_key(G3), &group_value(&RESERVED)).await.unwrap();
        etcd.put(&keys.restore_key(G1), &restore_value(&rec)).await.unwrap();
        home.insert(&key(G1, Kind::Base, 4), base4.clone());
        home.insert(&key(G1, Kind::Snap, 5), delta5.clone());
        home.insert(&side_key(G1, LogIndex(5), plinth_core::LogTime(77)), b"side".to_vec());
        // The other store gets what the home store has afterwards.
        let copy = async |to, index, replaces| copy_base(home.as_ref(), backup.as_ref(), &data, (to, LogIndex(index)), replaces).await.unwrap();
        assert_eq!(store_base(&stores, &data, (G1, G3), None, &[], claim(3)).await, Ok((LogIndex(5), 2)));
        assert_eq!(backup.keys(), [""; 0]);
        copy(G3, 5, None).await;
        let mut merged = Vec::new();
        plinth_state::snapfile::merge(&mut &base4[..], &mut [&mut &delta5[..] as &mut dyn std::io::Read], &mut merged).unwrap();
        let mut want = Vec::new();
        plinth_state::snapfile::regroup(&mut &merged[..], G3, &[], &mut want).unwrap();
        for s in [&home, &backup] {
            assert_eq!(s.get(&key(G3, Kind::Base, 5)), Some(want.clone()));
            assert_eq!(s.get(&side_key(G3, LogIndex(5), plinth_core::LogTime(77))), Some(b"side".to_vec()));
        }
        assert_eq!(store_base(&stores, &data, (G1, G3), None, &[], claim(3)).await, Ok((LogIndex(5), 2)), "repeated");
        // Another attempt, after a key was noted as gone from this DC.
        let left = [LeftKey { key: plinth_core::Key::new(0, 1), dc: DcId(2), epoch: plinth_core::DirEpoch(1) }];
        assert_eq!(store_base(&stores, &data, (G1, G3), None, &left, claim(3)).await, Ok((LogIndex(5), 2)));
        copy(G3, 5, None).await;
        let mut want = Vec::new();
        plinth_state::snapfile::regroup(&mut &merged[..], G3, &left, &mut want).unwrap();
        for s in [&home, &backup] {
            assert_eq!(s.get(&key(G3, Kind::Base, 5)), Some(want.clone()));
        }
        // That attempt stopped there, and the group lived on for a while.
        home.insert(&key(G1, Kind::Snap, 6), whole(&mut st, 6));
        assert_eq!(store_base(&stores, &data, (G1, G3), None, &[], claim(3)).await, Ok((LogIndex(6), 3)), "nothing written since is left out");
        // The copy of the attempt before comes late: nothing is left of it.
        copy(G3, 6, None).await;
        copy(G3, 5, None).await;
        for s in [&home, &backup] {
            let bases: Vec<String> = s.keys().into_iter().filter(|k| k.starts_with(&object_prefix(G3, Kind::Base))).collect();
            assert_eq!(bases, vec![key(G3, Kind::Base, 6)]);
            assert_eq!(s.get(&side_key(G3, LogIndex(5), plinth_core::LogTime(77))), None);
        }
        // One that was held up: the claim went to another engine, its base is
        // stored, or group 3 runs and has stored more since. It deletes nothing.
        for s in [&home, &backup] {
            s.insert(&key(G3, Kind::Base, 9), b"newer".to_vec());
            s.insert(&side_key(G3, LogIndex(9), plinth_core::LogTime(99)), b"newer side".to_vec());
        }
        let stored = |s: &MemStore| s.keys().into_iter().map(|k| (s.get(&k), k)).collect::<Vec<_>>();
        let before = [stored(&home), stored(&backup)];
        assert!(store_base(&stores, &data, (G1, G3), None, &[], claim(4)).await.unwrap_err().contains("went on without this base"));
        let runs = GroupMembers { voters: vec![NodeId(3)], learners: vec![], restored: None };
        for (end, members) in [(Some((LogIndex(6), 3)), RESERVED), (None, runs)] {
            rec.end = end;
            etcd.put(&keys.restore_key(G1), &restore_value(&rec)).await.unwrap();
            etcd.put(&keys.group_key(G3), &group_value(&members)).await.unwrap();
            assert!(store_base(&stores, &data, (G1, G3), None, &[], claim(3)).await.unwrap_err().contains("went on without this base"));
        }
        assert_eq!([stored(&home), stored(&backup)], before);
        // Another attempt left its base in the other store only.
        backup.insert(&key(dc1(4), Kind::Base, 6), b"other".to_vec());
        assert_eq!(store_base(&stores, &data, (G1, dc1(4)), None, &[], claim(3)).await, Ok((LogIndex(6), 3)));
        copy(dc1(4), 6, None).await;
        assert_eq!(backup.get(&key(dc1(4), Kind::Base, 6)), home.get(&key(dc1(4), Kind::Base, 6)));
        assert!(store_base(&stores, &data, (dc1(9), dc1(10)), None, &[], claim(3)).await.unwrap_err().contains("nothing to restore from"));
        home.insert(&key(dc1(8), Kind::Base, 7), base4.clone());
        assert!(store_base(&stores, &data, (dc1(8), dc1(10)), None, &[], claim(3)).await.is_err(), "not what its name says");
        // A claim replacing group 3's deletes its base and side part first.
        assert_eq!(store_base(&stores, &data, (G1, dc1(6)), Some(G3), &[], claim(3)).await, Ok((LogIndex(6), 3)));
        copy(dc1(6), 6, Some(G3)).await;
        for s in [&home, &backup] {
            assert!(s.keys().iter().all(|k| !k.starts_with(&object_prefix(G3, Kind::Base)) && !k.starts_with(&object_prefix(G3, Kind::Sec))), "{:?}", s.keys());
            assert!(s.get(&key(dc1(6), Kind::Base, 6)).is_some());
        }
        // Snapshot 6's side part is lost from every store. While its entries
        // count no base is made without it; one that a store has is enough.
        let now = unix_ms().unwrap();
        let mut recent = plinth_state::State::<plinth_kvtest::Kv>::new(dc1(7), DcId(1), &plinth_core::config::Tune::default());
        recent.apply(LogIndex(6), 1, LogTime(now), &[], &mut plinth_state::Effects::default());
        recent.snapshot_begin().unwrap();
        home.insert(&key(dc1(7), Kind::Snap, 6), std::iter::from_fn(|| recent.snapshot_next(1 << 20)).flatten().collect());
        assert!(store_base(&stores, &data, (dc1(7), dc1(11)), None, &[], claim(3)).await.unwrap_err().contains("side part"));
        assert!(home.keys().iter().all(|k| !k.starts_with(&object_prefix(dc1(11), Kind::Sec))));
        backup.insert(&side_key(dc1(7), LogIndex(6), LogTime(now)), b"part".to_vec());
        assert_eq!(store_base(&stores, &data, (dc1(7), dc1(11)), None, &[], claim(3)).await, Ok((LogIndex(6), 1)));
        assert_eq!(home.get(&side_key(dc1(11), LogIndex(6), LogTime(now))), Some(b"part".to_vec()));
        home.damage(&key(dc1(11), Kind::Base, 6));
        let damaged = copy_base(home.as_ref(), backup.as_ref(), &data, (dc1(11), LogIndex(6)), None).await;
        assert!(damaged.unwrap_err().contains("is damaged"));
        assert_eq!(std::fs::read_dir(d.join(crate::files::TMP_DIR)).unwrap().count(), 0);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// Another DC's store that hangs holds up no restore: what the home store
    /// has is enough, also without the side part once that counts no more.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_base_is_stored_while_another_dcs_store_hangs() {
        let d = std::env::temp_dir().join(format!("plinth-restore-alone-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        crate::files::reset_tmp(&d.to_string_lossy()).await.unwrap();
        let data = d.to_string_lossy().to_string();
        let stores = [1, 2].map(|dc| Arc::new(MemStore::new(DcId(dc))));
        let mut st = plinth_state::State::<plinth_kvtest::Kv>::new(G1, DcId(1), &plinth_core::config::Tune::default());
        st.apply(LogIndex(4), 1, LogTime(4), &[], &mut plinth_state::Effects::default());
        st.snapshot_begin().unwrap();
        stores[0].insert(&object_key(G1, Kind::Snap, LogIndex(4)), std::iter::from_fn(|| st.snapshot_next(1 << 20)).flatten().collect());
        *lock(&stores[1].hangs) = true;
        let (etcd, keys) = (MemCoord::new(), EtcdKeys::default());
        let part = |g| side_key(g, LogIndex(4), LogTime(4));
        for (to, side) in [(G3, None), (dc1(4), Some(b"side".to_vec()))] {
            side.iter().for_each(|side| stores[0].insert(&part(G1), side.clone()));
            let claim = Claim { etcd: &etcd, keys: &keys, node: NodeId(3) };
            let base = store_base(&stores, &data, (G1, to), Some(dc1(9)), &[], claim);
            assert_eq!(tokio::time::timeout(Duration::from_secs(5), base).await, Ok(Ok((LogIndex(4), 1))));
            assert!(stores[0].get(&object_key(to, Kind::Base, LogIndex(4))).is_some());
            assert_eq!(stores[0].get(&part(to)), side);
        }
        let _ = std::fs::remove_dir_all(&d);
    }

    /// The other store refuses at first what a restore made: it gets it later.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_copy_of_a_restored_base_is_tried_again() {
        let d = std::env::temp_dir().join(format!("plinth-restore-copied-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let data = d.to_string_lossy().to_string();
        crate::files::reset_tmp(&data).await.unwrap();
        let stores = [1, 2].map(|dc| Arc::new(MemStore::new(DcId(dc))));
        let files = [object_key(G3, Kind::Base, LogIndex(4)), side_key(G3, LogIndex(4), LogTime(4))];
        files.iter().for_each(|key| stores[0].insert(key, key.clone().into_bytes()));
        *lock(&stores[1].fail_puts) = 1;
        // Like any upload it waits for a slot of that store.
        let slots = Arc::new(vec![Semaphore::new(0), Semaphore::new(0)]);
        copy_to_others(&stores, &slots, &data, (G3, LogIndex(4)), None);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(*lock(&stores[1].fail_puts), 1);
        slots[1].add_permits(1);
        let began = Instant::now();
        while stores[1].keys() != files && began.elapsed() < Duration::from_secs(30) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(files.each_ref().map(|key| stores[1].get(key)), files.each_ref().map(|key| stores[0].get(key)));
        let _ = std::fs::remove_dir_all(&d);
    }

    /// The home store damaged a file of the chain, or the side part: the
    /// other store's serves. With none whole the error names the object.
    #[tokio::test(flavor = "multi_thread")]
    async fn store_base_takes_what_the_home_store_damaged_from_another() {
        let d = std::env::temp_dir().join(format!("plinth-restore-damaged-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        crate::files::reset_tmp(&d.to_string_lossy()).await.unwrap();
        let data = d.to_string_lossy().to_string();
        let stores = [1, 2].map(|dc| Arc::new(crate::store::MemStore::new(DcId(dc))));
        let (etcd, keys) = (MemCoord::new(), EtcdKeys::default());
        let claim = || Claim { etcd: &etcd, keys: &keys, node: NodeId(3) };
        let mut st = plinth_state::State::<plinth_kvtest::Kv>::new(G1, DcId(1), &plinth_core::config::Tune::default());
        let mut files = Vec::new();
        for at in [4, 5] {
            st.apply(LogIndex(at), 1, LogTime(at), &[], &mut plinth_state::Effects::default());
            st.snapshot_begin().unwrap();
            files.push((object_key(G1, Kind::Snap, LogIndex(at)), std::iter::from_fn(|| st.snapshot_next(1 << 20)).flatten().collect::<Vec<u8>>()));
        }
        files.push((side_key(G1, LogIndex(5), LogTime(5)), b"side".to_vec()));
        for (damaged, _) in &files {
            for (key, bytes) in &files {
                stores.iter().for_each(|s| s.insert(key, bytes.clone()));
            }
            stores[0].damage(damaged);
            assert_eq!(store_base(&stores, &data, (G1, G3), None, &[], claim()).await, Ok((LogIndex(5), 1)), "{damaged}");
            assert_eq!(stores[0].get(&side_key(G3, LogIndex(5), LogTime(5))), Some(b"side".to_vec()));
            stores[1].damage(damaged);
            let e = store_base(&stores, &data, (G1, G3), None, &[], claim()).await.unwrap_err();
            assert!(e.contains(damaged.as_str()), "{e}");
        }
        // Lost in the other store too: the first store's trouble is told.
        stores[1].delete(&files[1].0).await.unwrap();
        stores[0].damage(&files[1].0);
        let e = store_base(&stores, &data, (G1, G3), None, &[], claim()).await.unwrap_err();
        assert!(e.contains(files[1].0.as_str()), "{e}");
        let _ = std::fs::remove_dir_all(&d);
    }

    /// The newest snapshot holds every key: an older file that the store
    /// damaged or lost does not refuse the restore, and is not read.
    #[tokio::test(flavor = "multi_thread")]
    async fn store_base_needs_nothing_from_before_a_whole_snapshot() {
        let d = std::env::temp_dir().join(format!("plinth-restore-whole-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        crate::files::reset_tmp(&d.to_string_lossy()).await.unwrap();
        let data = d.to_string_lossy().to_string();
        let (etcd, keys) = (MemCoord::new(), EtcdKeys::default());
        let mut st = plinth_state::State::<plinth_kvtest::Kv>::new(G1, DcId(1), &plinth_core::config::Tune::default());
        let mut files = Vec::new();
        for at in [4, 5, 6, 7] {
            st.apply(LogIndex(at), 1, LogTime(at), &[], &mut plinth_state::Effects::default());
            if at == 7 {
                st.snapshot_whole();
            }
            st.snapshot_begin().unwrap();
            files.push((object_key(G1, Kind::Snap, LogIndex(at)), std::iter::from_fn(|| st.snapshot_next(1 << 20)).flatten().collect::<Vec<u8>>()));
        }
        files.push((side_key(G1, LogIndex(7), LogTime(7)), b"side".to_vec()));
        for (what, old, lost) in [("a damaged delta", 1, false), ("a lost delta", 1, true), ("the start lost", 0, true)] {
            let store = Arc::new(crate::store::MemStore::new(DcId(1)));
            for (key, bytes) in &files {
                store.insert(key, bytes.clone());
            }
            if lost {
                store.delete(&files[old].0).await.unwrap();
            } else {
                store.damage(&files[old].0);
            }
            let claim = Claim { etcd: &etcd, keys: &keys, node: NodeId(3) };
            assert_eq!(store_base(std::slice::from_ref(&store), &data, (G1, G3), None, &[], claim).await, Ok((LogIndex(7), 1)), "{what}");
            let base = store.get(&object_key(G3, Kind::Base, LogIndex(7))).unwrap();
            let mut want = Vec::new();
            plinth_state::snapfile::regroup(&mut files[3].1.as_slice(), G3, &[], &mut want).unwrap();
            assert_eq!(base, want, "{what}");
        }
        let _ = std::fs::remove_dir_all(&d);
    }

    /// A restore past its fence whose new group's engine is gone waits for
    /// it with a clear alarm, and goes on once it is back.
    #[tokio::test]
    async fn a_restore_whose_new_engine_died_after_the_fence_raises_an_alarm() {
        let (m, mut v) = cluster().await;
        let start = Admin::RestoreGroup { group: G3, from: G1, index: LogIndex(40), term: 4 };
        lock(&m.cluster.refuse).push(start.clone());
        assert!(restore(&m, &v, G1, &gone(1), 99).await.is_err());
        assert_eq!(members(&m, G1).await.and_then(|g| g.restored), Some(G3), "fenced");
        lock(&m.cluster.refuse).clear();
        v.helpers.remove(&NodeId(3));
        let e = restore(&m, &v, G1, &gone(1), 100).await.unwrap_err();
        assert_eq!(
            e,
            format!(
                "ALARM: restore of group {} as group {} is stuck: engine 3 has its state and is gone since the fence; \
                 it goes on once engine 3 is back, or group {} was restored or rescued on another (docs/DESIGN.md, \"Restore\")",
                G1.0, G3.0, G3.0
            )
        );
        assert!(m.cluster.steps().is_empty(), "nothing asked of the gone engine");
        assert_eq!(record(&m, G1).await.map(|r| r.node), Some(NodeId(3)), "never moved by itself");
        v.helpers.insert(NodeId(3), "h3:1".into());
        assert!(restore(&m, &v, G1, &gone(1), 101).await.unwrap().starts_with(&format!("ALARM: group {} ", G1.0)));
    }

    const G4: GroupId = dc1(4);
    const G5: GroupId = dc1(5);

    /// `cluster` with two more engines, 4 and 5, where the groups 4 and 5 start.
    /// S3 has a snapshot of each new group.
    async fn cluster_of_five() -> (Mover<FakeCluster, MemCoord>, ClusterView) {
        let (mut m, mut v) = cluster().await;
        m.cluster.statuses.extend([4, 5].map(|n| (NodeId(n), vec![])));
        for n in [4, 5] {
            v.helpers.insert(NodeId(n), format!("h{n}:1"));
            v.peers.insert(NodeId(n), format!("server{n}:1"));
            lock(&m.cluster.leader).insert(dc1(n), NodeId(n));
            m.cluster.snapshots.insert(dc1(n - 1), LogIndex(40 + n));
        }
        v.fences = (1..=5).map(|n| (NodeId(n), "10".into())).collect();
        (m, v)
    }

    /// `v` with the groups and the map as etcd has them now, and without the
    /// helper of engine `lost`.
    async fn now_without(m: &Mover<FakeCluster, MemCoord>, v: &ClusterView, lost: u64) -> ClusterView {
        let now = loaded(m).await;
        let mut v = ClusterView { groups: now.groups, map: now.map, restores: now.restores, rescues: now.rescues, ..v.clone() };
        v.helpers.remove(&NodeId(lost));
        v
    }

    fn start(group: GroupId, from: GroupId, index: u64) -> Admin {
        Admin::RestoreGroup { group, from, index: LogIndex(index), term: 4 }
    }

    /// Both vshards of group 1 are given to `group`, which serves them.
    async fn all_served_in(m: &Mover<FakeCluster, MemCoord>, group: GroupId) {
        for vs in [1, 2] {
            let (owner, epoch) = map_of(m, vs).await;
            assert_eq!(owner, group, "vshard {vs}");
            let served = Admin::Unfreeze { group, unit: MoveUnit::VShard(VShardId(vs)), epoch: epoch.0 };
            assert!(m.cluster.steps().contains(&served), "vshard {vs}: {:?}", m.cluster.steps());
        }
        assert_eq!(record(m, G1).await.map(|r| r.done), Some(true));
    }

    /// The new group is lost before the restore is over, and is restored in
    /// turn; so is that one. The first restore goes on in the last group,
    /// wherever it had stopped, but not before that one runs.
    #[tokio::test]
    async fn a_restore_goes_on_in_the_group_its_new_one_was_restored_as() {
        for stops_at in [start(G3, G1, 40), unfreeze(1, 2), unfreeze(2, 5)] {
            let (mut m, v) = cluster_of_five().await;
            lock(&m.cluster.refuse).push(stops_at.clone());
            assert!(restore(&m, &v, G1, &gone(1), 99).await.is_err());
            m.cluster.gone = vec![NodeId(3)];
            let v = now_without(&m, &v, 3).await;
            let e = restore(&m, &v, G1, &gone(1), 100).await.unwrap_err();
            assert!(e.starts_with("ALARM") && e.contains("is stuck"), "{e}");
            lock(&m.cluster.refuse).push(start(G4, G3, 44));
            assert!(restore(&m, &v, G3, &gone(3), 101).await.is_err());
            let steps = m.cluster.steps();
            let e = restore(&m, &v, G1, &gone(1), 102).await.unwrap_err();
            assert!(e.contains(&format!("once its restore as group {} is over", G4.0)), "{e}");
            assert_eq!(m.cluster.steps(), steps, "nothing is asked of group 4 yet");
            m.cluster.gone.push(NodeId(4));
            let v = now_without(&m, &v, 4).await;
            assert!(restore(&m, &v, G4, &gone(4), 103).await.unwrap().contains("restored as group"));
            restore(&m, &v, G3, &gone(3), 104).await.unwrap();
            let e = restore(&m, &now_without(&m, &v, 5).await, G1, &gone(1), 105).await.unwrap_err();
            assert!(e.starts_with("ALARM") && e.contains(&format!("as group {} is stuck: engine 5 ", G5.0)), "{e}");
            let line = restore(&m, &v, G1, &gone(1), 105).await.unwrap();
            assert!(line.starts_with(&format!("ALARM: group {} ", G1.0)) && line.contains(&format!("go on in group {}", G5.0)), "{line}");
            all_served_in(&m, G5).await;
            assert!(restore(&m, &v, G1, &gone(1), 106).await.unwrap().contains("already"));
        }
    }

    /// The same as the planner does it by itself, with groups of one voter.
    #[tokio::test]
    async fn the_planner_finishes_a_restore_whose_new_group_was_lost() {
        let (m, v) = cluster_of_five().await;
        lock(&m.cluster.refuse).push(start(G3, G1, 40));
        let (tx, rx) = tokio::sync::watch::channel(Arc::new(v));
        let cfg = crate::config::PlannerConfig { restore_after_ms: 10, ..Default::default() };
        let mut d = crate::planner::Driver::new(m, rx, NodeId(2), cfg);
        d.clock = || 0;
        d.wait_on_takeover = false;
        let mut lines = Vec::new();
        for now in [1_000, 1_010, 1_020, 1_030, 1_040] {
            lines.push(d.round(now).await.unwrap());
            let v = now_without(&d.mover, &d.view.borrow().clone(), if now < 1_010 { 1 } else { 3 }).await;
            tx.send_replace(Arc::new(v));
        }
        assert!(lines[2].iter().any(|l| l.contains("is stuck")), "{lines:?}");
        assert_eq!(d.restored, 2, "{lines:?}");
        all_served_in(&d.mover, G4).await;
        assert!(!d.round(1_050).await.unwrap().iter().any(|l| l.contains("restore")));
    }

    /// A rescue stopped past its fence, and the engine of the last copy is lost
    /// too. The operator asks for the rescue of the new group on another
    /// engine, and the planner finishes both, also if the lost engine is back
    /// before that.
    #[tokio::test]
    async fn a_rescue_goes_on_when_its_new_group_is_rescued_in_turn() {
        let (mut m, mut v) = lost_two().await;
        m.cluster.snapshots.insert(G3, LogIndex(44));
        m.cluster.statuses.insert(NodeId(5), vec![]);
        lock(&m.cluster.leader).insert(G4, NodeId(5));
        lock(&m.cluster.refuse).push(start(G3, G1, 40));
        v.helpers.insert(NodeId(5), "h5:1".into());
        crate::planner::tests::works_on(&m.map, &m.keys, NodeId(5));
        let (tx, rx) = tokio::sync::watch::channel(Arc::new(v));
        let mut d = crate::planner::Driver::new(m, rx, NodeId(5), crate::config::PlannerConfig::default());
        d.clock = || 0;
        d.wait_on_takeover = false;
        crate::planner::set_rescue(&d.mover.map, &d.mover.keys, G1, Some(NodeId(3))).await.unwrap();
        for now in [1_000, 1_010, 1_020, 1_030] {
            let mut v = now_without(&d.mover, &d.view.borrow().clone(), 1).await;
            if now == 1_010 {
                v.helpers.remove(&NodeId(3));
                crate::planner::set_rescue(&d.mover.map, &d.mover.keys, G3, Some(NodeId(5))).await.unwrap();
                lock(&d.mover.cluster.refuse).push(start(G4, G3, 44));
            }
            if now == 1_020 {
                v.helpers.insert(NodeId(3), "h3:1".into());
                lock(&d.mover.cluster.refuse).clear();
            }
            tx.send_replace(Arc::new(v));
            d.round(now).await.unwrap();
        }
        all_served_in(&d.mover, G4).await;
        assert_eq!(d.mover.map.get_prefix(d.mover.keys.rescues_prefix()).await.unwrap(), vec![], "both are done");
    }

    /// A rescue stopped at a vshard. Its new group got its other copies since,
    /// and is led by one of them; its first voter may be gone by now.
    #[tokio::test]
    async fn a_rescue_goes_on_when_its_new_group_has_other_voters() {
        for voters in [[3, 4, 5], [4, 5, 6]] {
            let (m, mut v) = lost_two().await;
            let lost = Lost::asked(&v, G1, NodeId(3));
            lock(&m.cluster.refuse).push(unfreeze(2, 5));
            assert!(restore(&m, &v, G1, &lost, 99).await.is_err());
            lock(&m.cluster.refuse).clear();
            let grown = GroupMembers { voters: voters.map(NodeId).to_vec(), learners: vec![], restored: None };
            m.map.put(&m.keys.group_key(G3), &group_value(&grown)).await.unwrap();
            lock(&m.cluster.leader).insert(G3, NodeId(5));
            v.helpers = voters.iter().map(|n| (NodeId(*n), format!("h{n}:1"))).collect();
            let v = now_without(&m, &v, 1).await;
            let line = restore(&m, &v, G1, &lost, 100).await.unwrap();
            assert!(line.starts_with("ALARM"), "{line}");
            all_served_in(&m, G3).await;
            assert_eq!(m.cluster.steps().iter().filter(|a| **a == start(G3, G1, 40)).count(), 1, "it runs already");
        }
    }

    /// Two groups of the same gone voter restored in one round get two new
    /// groups, each with its own base, on two engines, though the view both
    /// start from is the same.
    #[tokio::test]
    async fn groups_restored_in_one_round_get_their_own_new_groups() {
        let (mut m, mut v) = cluster().await;
        let g5 = GroupMembers { voters: vec![NodeId(1)], learners: vec![], restored: None };
        m.map.put(&m.keys.group_key(dc1(5)), &group_value(&g5)).await.unwrap();
        m.map.put(&m.keys.map_key(VShardId(4)), &map_value(dc1(5), MapEpoch(1))).await.unwrap();
        v.groups.insert(dc1(5), g5);
        v.map.insert(VShardId(4), (dc1(5), MapEpoch(1)));
        m.cluster.snapshots.insert(dc1(5), LogIndex(60));
        lock(&m.cluster.leader).insert(dc1(6), NodeId(3));
        lock(&m.cluster.leader).insert(dc1(7), NodeId(2));
        let (_tx, rx) = tokio::sync::watch::channel(Arc::new(v));
        let cfg = crate::config::PlannerConfig { restore_after_ms: 10, ..Default::default() };
        let mut d = crate::planner::Driver::new(m, rx, NodeId(2), cfg);
        d.clock = || 0;
        d.wait_on_takeover = false;
        d.round(1_000).await.unwrap();
        let lines = d.round(1_010).await.unwrap();
        assert_eq!(lines.iter().filter(|l| l.starts_with("ALARM")).count(), 2, "{lines:?}");
        assert_eq!(lock(&d.mover.cluster.bases).clone(), vec![(NodeId(3), G1, dc1(6)), (NodeId(2), dc1(5), dc1(7))]);
        assert_eq!((map_of(&d.mover, 1).await.0, map_of(&d.mover, 4).await.0), (dc1(6), dc1(7)));
        assert_eq!(record(&d.mover, dc1(5)).await.map(|r| (r.to, r.end)), Some((dc1(7), Some((LogIndex(60), 4)))));
    }

    /// A claim that stored a base but stopped before its fence (the voter
    /// came back) is not resumed from that old base when the group is due
    /// again later: a new claim takes the newest snapshot, the old base is
    /// deleted from S3 and the old new group's id released. One that stored
    /// nothing is renewed.
    #[tokio::test]
    async fn a_claim_stopped_before_its_fence_is_redone_from_the_newest_snapshot() {
        let (m, v) = cluster().await;
        let old = RestoreRecord { to: G3, node: NodeId(3), gone: vec![NodeId(1)], at_ms: 5, end: Some((LogIndex(30), 4)), done: false, replaces: None };
        m.map.put(&m.keys.restore_key(G1), &restore_value(&old)).await.unwrap();
        m.map.put(&m.keys.group_key(G3), &group_value(&RESERVED)).await.unwrap();
        lock(&m.cluster.leader).insert(dc1(4), NodeId(3));
        assert!(restore(&m, &v, G1, &gone(1), 99).await.unwrap().contains(&format!("as group {} on engine 3 from its snapshot at 40", dc1(4).0)));
        assert_eq!(lock(&m.cluster.bases).clone(), vec![(NodeId(3), G1, dc1(4))]);
        assert_eq!(lock(&m.cluster.replaced).clone(), vec![G3], "the old base is deleted from S3");
        assert_eq!(members(&m, G3).await, None, "and its id released");
        assert_eq!(record(&m, G1).await.map(|r| (r.at_ms, r.replaces)), Some((99, Some(G3))));
        // Nothing stored yet: the same claim, renewed.
        let (mut m, v) = cluster().await;
        m.cluster.snapshots.clear();
        assert!(restore(&m, &v, G1, &gone(1), 99).await.is_err());
        m.cluster.snapshots.insert(G1, LogIndex(40));
        // Its voters are renewed too (the record may predate a change).
        let mut rec = record(&m, G1).await.unwrap();
        rec.gone = vec![NodeId(9)];
        m.map.put(&m.keys.restore_key(G1), &restore_value(&rec)).await.unwrap();
        assert!(restore(&m, &v, G1, &gone(1), 200).await.is_ok());
        assert_eq!(record(&m, G1).await.map(|r| (r.to, r.at_ms, r.gone)), Some((G3, 200, vec![NodeId(1)])));
    }

    /// An overlapping planner that stalled before writing `restores/<G>` (in
    /// `base`, `claim` renewal, or marking `done`) fails its CAS instead of
    /// overwriting a newer or fenced record.
    #[tokio::test]
    async fn a_stalled_planner_does_not_overwrite_a_newer_restore_record() {
        // 1. Stalled in `base`: another planner replaces the claim with G4 and
        // fences G1 -> G4 before this one writes `end`.
        let (m, v) = cluster_of_five().await;
        let map = Arc::new(m.map);
        let mut m = Mover { cluster: m.cluster, map: map.clone(), keys: m.keys, dc: m.dc, step_timeout: m.step_timeout };
        let newer = RestoreRecord { to: G4, node: NodeId(4), gone: vec![NodeId(1)], at_ms: 100, end: Some((LogIndex(44), 4)), done: false, replaces: Some(G3) };
        let (etcd, keys, rec_cb) = (map.clone(), m.keys.clone(), newer.clone());
        m.cluster.meanwhile = Some(Box::new(move || {
            etcd.seed(&keys.restore_key(G1), &restore_value(&rec_cb));
            etcd.seed(&keys.group_key(G1), &group_value(&GroupMembers { voters: vec![], learners: vec![], restored: Some(G4) }));
            etcd.seed(&keys.group_key(G4), &group_value(&GroupMembers { voters: vec![NodeId(4)], learners: vec![], restored: None }));
        }));
        assert!(super::restore(&m, &v, G1, &gone(1), &mut Refused::default(), 99).await.is_err());
        assert_eq!(read_record(&m.map, &m.keys, G1).await.unwrap(), Some(newer.clone()));
        // A later round finishes the restore cleanly on G4.
        m.cluster.meanwhile = None;
        m.cluster.voters.insert(G4, vec![NodeId(4)]);
        let mut now = ClusterView::default();
        for (key, value) in m.map.get_prefix("").await.unwrap() {
            now.apply(&m.keys, &key, Some(&value));
        }
        let now_v = ClusterView { groups: now.groups, map: now.map, restores: now.restores, rescues: now.rescues, ..v.clone() };
        assert!(super::restore(&m, &now_v, G1, &gone(1), &mut Refused::default(), 101).await.is_ok());
        for vs in [1, 2] {
            let (owner, _) = parse_map_value(&m.map.get(&m.keys.map_key(VShardId(vs))).await.unwrap().unwrap()).unwrap();
            assert_eq!(owner, G4, "vshard {vs}");
        }
        assert_eq!(read_record(&m.map, &m.keys, G1).await.unwrap().map(|r| (r.to, r.done)), Some((G4, true)));

        // 2. Stalled in `claim` renewal: another planner finishes the restore
        // before this one renews the unfenced `end: None` claim.
        let (m, v) = cluster().await;
        let old = RestoreRecord { to: G3, node: NodeId(3), gone: vec![NodeId(1)], at_ms: 5, end: None, done: false, replaces: None };
        let completed = RestoreRecord { at_ms: 100, end: Some((LogIndex(40), 4)), done: true, ..old.clone() };
        m.map.put(&m.keys.restore_key(G1), &restore_value(&old)).await.unwrap();
        m.map.put(&m.keys.group_key(G3), &group_value(&RESERVED)).await.unwrap();
        m.map.race_next_cas(&m.keys.restore_key(G1), &restore_value(&completed));
        assert!(restore(&m, &v, G1, &gone(1), 99).await.is_err());
        assert_eq!(record(&m, G1).await, Some(completed));
        assert!(lock(&m.cluster.bases).is_empty());

        // 3. Stalled before marking `done = true`: another planner already
        // changed the record.
        let (m, v) = cluster().await;
        let fenced_rec = RestoreRecord { to: G3, node: NodeId(3), gone: vec![NodeId(1)], at_ms: 5, end: Some((LogIndex(40), 4)), done: false, replaces: None };
        let other_done = RestoreRecord { at_ms: 100, done: true, ..fenced_rec.clone() };
        m.map.put(&m.keys.restore_key(G1), &restore_value(&fenced_rec)).await.unwrap();
        m.map.put(&m.keys.group_key(G1), &group_value(&GroupMembers { voters: vec![], learners: vec![], restored: Some(G3) })).await.unwrap();
        m.map.put(&m.keys.group_key(G3), &group_value(&GroupMembers { voters: vec![NodeId(3)], learners: vec![], restored: None })).await.unwrap();
        for vs in [1, 2] {
            m.map.put(&m.keys.map_key(VShardId(vs)), &map_value(G3, MapEpoch(5))).await.unwrap();
        }
        let v = now_without(&m, &v, 1).await;
        m.map.race_next_cas(&m.keys.restore_key(G1), &restore_value(&other_done));
        assert!(restore(&m, &v, G1, &gone(1), 99).await.is_err());
        assert_eq!(record(&m, G1).await, Some(other_done));
    }

    /// Every group of `m`'s etcd, as a helper loads it.
    async fn loaded(m: &Mover<FakeCluster, MemCoord>) -> ClusterView {
        let mut v = ClusterView::default();
        for (key, value) in m.map.get_prefix("").await.unwrap() {
            v.apply(&m.keys, &key, Some(&value));
        }
        v
    }

    /// A claim refuses while this DC's etcd holds a group outside its range,
    /// and once the range is used up.
    #[tokio::test]
    async fn a_claim_takes_no_id_outside_its_dc_range() {
        let (m, v) = cluster().await;
        let one = GroupMembers { voters: vec![NodeId(2)], learners: vec![], restored: None };
        let mut foreign = v.clone();
        foreign.groups.insert(GroupId::in_dc(DcId(2), 1).unwrap(), one.clone());
        let e = restore(&m, &foreign, G1, &gone(1), 99).await.unwrap_err();
        assert!(e.contains(&format!("group {} is not in DC 1's range", GroupId::in_dc(DcId(2), 1).unwrap().0)), "{e}");
        let mut full = v.clone();
        full.groups.insert(GroupId::in_dc(DcId(1), GroupId::IN_DC_MAX).unwrap(), one);
        let e = restore(&m, &full, G1, &gone(1), 99).await.unwrap_err();
        assert!(e.contains(&format!("DC 1's group ids are exhausted: group {} is not restored", G1.0)), "{e}");
        assert_eq!(record(&m, G1).await, None, "nothing claimed");
    }

    /// Nor one that the stores have objects of, which would be taken for the new
    /// group's base.
    #[tokio::test]
    async fn a_claim_takes_no_id_with_objects_in_the_stores() {
        let (mut m, v) = cluster().await;
        m.cluster.last_stored = Some(dc1(8));
        lock(&m.cluster.leader).insert(dc1(9), NodeId(3));
        restore(&m, &v, G1, &gone(1), 99).await.unwrap();
        assert_eq!(record(&m, G1).await.map(|r| r.to), Some(dc1(9)));
    }

    /// The first id after every one in use, in whichever store. Other DCs' and
    /// what is no group's do not count.
    #[tokio::test]
    async fn a_free_group_id_has_no_objects_in_any_store() {
        let stores = [1, 2].map(|dc| Arc::new(MemStore::new(DcId(dc))));
        let file = std::env::temp_dir().join(format!("plinth-free-id-{}", std::process::id()));
        std::fs::write(&file, b"x").unwrap();
        let put = async |store: usize, key: String| stores[store].put_file(&key, &file, 1, 0, true).await.unwrap();
        let free = async |from: u64| free_group_id(&stores, dc1(from)).await.unwrap().number();
        assert_eq!(free(1).await, 1);
        put(0, object_key(GroupId::in_dc(DcId(2), 700).unwrap(), Kind::Base, LogIndex(4))).await;
        put(0, "1/other/x".into()).await;
        assert_eq!(free(1).await, 1);
        put(0, object_key(dc1(1), Kind::Warm, LogIndex(4))).await;
        assert_eq!((free(1).await, free(2).await), (2, 2));
        for n in 2..=100 {
            put(n as usize % 2, object_key(dc1(n), Kind::Snap, LogIndex(4))).await;
        }
        for (from, first) in [(1, 101), (100, 101), (101, 101), (150, 150)] {
            assert_eq!(free(from).await, first, "from {from}");
        }
        // One far behind the others, in one store only.
        put(1, side_key(dc1(5_000), LogIndex(4), LogTime(1))).await;
        let before = *lock(&stores[0].lists);
        assert_eq!(free(101).await, 5_001);
        assert!(*lock(&stores[0].lists) - before < 10, "found by halves");
        // A store that does not answer may have one.
        *lock(&stores[1].fail_lists) = 1;
        assert!(free_group_id(&stores, dc1(6_000)).await.is_err());
        put(0, object_key(GroupId::in_dc(DcId(1), GroupId::IN_DC_MAX).unwrap(), Kind::Snap, LogIndex(4))).await;
        assert!(free_group_id(&stores, dc1(1)).await.unwrap_err().contains("exhausted"));
        let _ = std::fs::remove_file(&file);
    }

    /// A restore's id is that of the home store if the other store does not
    /// answer, as the group's keys are not served meanwhile. An answer counts.
    #[tokio::test(start_paused = true)]
    async fn a_restores_group_id_does_not_wait_for_another_dcs_store() {
        let stores = [1, 2].map(|dc| Arc::new(MemStore::new(DcId(dc))));
        stores[0].insert(&object_key(dc1(3), Kind::Snap, LogIndex(4)), vec![1]);
        stores[1].insert(&object_key(dc1(6), Kind::Snap, LogIndex(4)), vec![1]);
        let free = async || free_restored_id(&stores, dc1(1)).await;
        assert_eq!(free().await, Ok(dc1(7)));
        *lock(&stores[1].fail_lists) = 1;
        assert_eq!(free().await, Ok(dc1(4)));
        *lock(&stores[1].hangs) = true;
        assert_eq!(tokio::time::timeout(Duration::from_secs(5), free()).await, Ok(Ok(dc1(4))));
        *lock(&stores[0].fail_lists) = 1;
        assert!(free().await.is_err(), "the home store may have one");
    }

    /// The other DC's store is away: a group is restored, and none is created.
    #[tokio::test]
    async fn a_group_is_restored_without_another_dcs_store() {
        let (mut m, v) = cluster().await;
        m.cluster.backup_away = true;
        let created = crate::planner::create_groups(&m, &v, 1, Instant::now()).await;
        assert!(created.unwrap_err().contains("does not answer"));
        assert!(restore(&m, &v, G1, &gone(1), 99).await.unwrap().starts_with("ALARM"));
    }

    /// Two DCs, each giving out group ids on its own: DC 2 creates three
    /// groups, then DC 1 (groups 1 and 2) restores group 1. No id may be in both DCs, or
    /// the link withholds one DC's members (and with ids chosen as "the
    /// highest in this DC + 1" both DCs pick the same ones).
    #[tokio::test]
    async fn two_dcs_never_give_out_the_same_group_id() {
        let (m1, v1) = cluster().await;
        let m2 = Mover { cluster: FakeCluster::default(), map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(2), step_timeout: Duration::ZERO };
        let mut v2 = ClusterView::default();
        for n in [5, 6] {
            v2.peers.insert(NodeId(n), format!("server{n}:1"));
            v2.helpers.insert(NodeId(n), format!("server{n}:2"));
            v2.runs_with.insert(NodeId(n), plinth_core::config::Voters::ONE);
        }
        let deadline = Instant::now() + Duration::from_secs(1);
        let made = crate::planner::create_groups(&m2, &v2, 3, deadline).await.unwrap();
        assert!(made.iter().all(|g| g.is_in(DcId(2))), "DC 2 created {made:?}");
        restore(&m1, &v1, G1, &gone(1), 99).await.unwrap();
        let to = record(&m1, G1).await.unwrap().to;
        assert!(to.is_in(DcId(1)), "DC 1 restored as {to:?}");
        let views: crate::link::Views = [(DcId(1), Arc::new(loaded(&m1).await)), (DcId(2), Arc::new(loaded(&m2).await))].into();
        let sent = crate::link::Sent::default().diff(&views);
        for (dc, view) in &views {
            for (g, members) in view.groups.iter().filter(|(_, m)| !m.voters.is_empty()) {
                let members = ToEngine::Members { dc: *dc, group: *g, voters: members.voters.clone() };
                assert!(sent.contains(&members), "DC {} group {} withheld: {sent:?}", dc.0, g.0);
            }
        }
    }

    /// A key left frozen in the restored snapshot for a move that was undone
    /// (neither `moves/<key>` nor `left/<key>` is in etcd) is unfrozen before
    /// the restore record is marked `done`, while keys with an open move or
    /// `left/<key>` note stay frozen.
    #[tokio::test]
    async fn a_restore_unfreezes_undone_keys_before_marking_done() {
        let (mut m, v) = cluster().await;
        let undone = plinth_core::Key::new(0, 11);
        let open = plinth_core::Key::new(0, 12);
        let left = plinth_core::Key::new(0, 13);
        let intent = MoveIntent {
            unit: MoveUnit::Key(open),
            from: G1,
            to: GroupId(9),
            epoch: 3,
            dcs: Some((DcId(1), DcId(2))),
            dir: "app".into(),
            object: None,
        };
        m.map.put(&m.keys.move_key(MoveUnit::Key(open)), &intent_value(&intent)).await.unwrap();
        let left_note = LeftKey { key: left, dc: DcId(2), epoch: plinth_core::DirEpoch(4) };
        m.map.put(&m.keys.left_key(left), &plinth_directory::keys::left_value(&left_note)).await.unwrap();
        let leader = GroupStatus {
            frozen: vec![(MoveUnit::Key(undone), 4), (MoveUnit::Key(open), 4), (MoveUnit::Key(left), 4)],
            ..crate::planner::tests::status(3, Role::Leader, 1, 50)
        };
        m.cluster.statuses.insert(NodeId(3), vec![leader]);
        restore(&m, &v, G1, &gone(1), 99).await.unwrap();
        let steps = m.cluster.steps();
        assert!(steps.contains(&Admin::Unfreeze { group: G3, unit: MoveUnit::Key(undone), epoch: 4 }), "{steps:?}");
        assert!(!steps.contains(&Admin::Unfreeze { group: G3, unit: MoveUnit::Key(open), epoch: 4 }), "{steps:?}");
        assert!(!steps.contains(&Admin::Unfreeze { group: G3, unit: MoveUnit::Key(left), epoch: 4 }), "{steps:?}");
        assert!(record(&m, G1).await.is_some_and(|r| r.done));
    }

    /// An undone-frozen key whose vshard is not `Active` (stray `Frozen` or
    /// `Inactive` import) makes `Admin::Unfreeze` answer `CoreError::Moved`.
    /// `unfreeze_undone_keys` ignores it so remaining undone keys are still
    /// unfrozen and `restores/<from>` is marked `done`.
    #[tokio::test]
    async fn a_restore_ignores_moved_when_unfreezing_undone_keys_in_non_active_vshards() {
        let (mut m, v) = cluster().await;
        let stray = plinth_core::Key::new(0, 21);
        let active = plinth_core::Key::new(0, 22);
        let leader = GroupStatus {
            frozen: vec![(MoveUnit::Key(stray), 4), (MoveUnit::Key(active), 5)],
            ..crate::planner::tests::status(3, Role::Leader, 1, 50)
        };
        m.cluster.statuses.insert(NodeId(3), vec![leader]);
        m.cluster.says.push((Admin::Unfreeze { group: G3, unit: MoveUnit::Key(stray), epoch: 4 }, "Moved { epoch: MapEpoch(7) }".into()));
        restore(&m, &v, G1, &gone(1), 99).await.unwrap();
        let steps = m.cluster.steps();
        assert!(steps.contains(&Admin::Unfreeze { group: G3, unit: MoveUnit::Key(active), epoch: 5 }), "{steps:?}");
        assert!(record(&m, G1).await.is_some_and(|r| r.done));
    }

    /// `store_base` picks the newest snapshot across all stores: if the home
    /// store lost the newest snapshot or all snapshots of `from`, the backup
    /// store's chain is used instead of restoring a stale index or failing
    /// with `NO_SNAPSHOT`. If the home store has none and a backup store fails
    /// to answer, it returns an error without falsely claiming `NO_SNAPSHOT`.
    #[tokio::test(flavor = "multi_thread")]
    async fn store_base_uses_backup_store_when_home_lost_newest_or_all_snapshots() {
        let d = std::env::temp_dir().join(format!("plinth-restore-backup-newest-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let data = d.to_string_lossy().to_string();
        crate::files::reset_tmp(&data).await.unwrap();
        let (home, backup) = (Arc::new(MemStore::new(DcId(1))), Arc::new(MemStore::new(DcId(2))));
        let stores = vec![home.clone(), backup.clone()];
        let (etcd, keys) = (MemCoord::new(), EtcdKeys::default());
        let claim = || Claim { etcd: &etcd, keys: &keys, node: NodeId(3) };
        let now = unix_ms().unwrap();
        let mut st = plinth_state::State::<plinth_kvtest::Kv>::new(G1, DcId(1), &plinth_core::config::Tune::default());
        let mut snap = |at: u64| {
            st.apply(LogIndex(at), at / 2, LogTime(now), &[], &mut plinth_state::Effects::default());
            st.snapshot_begin().unwrap();
            std::iter::from_fn(|| st.snapshot_next(1 << 20)).flatten().collect::<Vec<u8>>()
        };
        let (base4, snap5, snap6) = (snap(4), snap(5), snap(6));
        let key = |g, kind, i| object_key(g, kind, LogIndex(i));
        for s in [&home, &backup] {
            s.insert(&key(G1, Kind::Base, 4), base4.clone());
            s.insert(&key(G1, Kind::Snap, 5), snap5.clone());
        }
        // Only backup has the newest snapshot 6 and its side part.
        backup.insert(&key(G1, Kind::Snap, 6), snap6);
        backup.insert(&side_key(G1, LogIndex(6), LogTime(now)), b"side6".to_vec());
        assert_eq!(store_base(&stores, &data, (G1, G3), None, &[], claim()).await, Ok((LogIndex(6), 3)));
        assert!(home.get(&key(G3, Kind::Base, 6)).is_some());
        assert_eq!(home.get(&side_key(G3, LogIndex(6), LogTime(now))), Some(b"side6".to_vec()));

        // Home lost all snapshots of G1; backup still has the full chain through 6.
        home.delete(&key(G1, Kind::Base, 4)).await.unwrap();
        home.delete(&key(G1, Kind::Snap, 5)).await.unwrap();
        assert_eq!(store_base(&stores, &data, (G1, dc1(4)), None, &[], claim()).await, Ok((LogIndex(6), 3)));
        assert!(home.get(&key(dc1(4), Kind::Base, 6)).is_some());
        assert_eq!(home.get(&side_key(dc1(4), LogIndex(6), LogTime(now))), Some(b"side6".to_vec()));

        // Home has no snapshots of dc1(9), and backup fails to list: must not falsely report NO_SNAPSHOT.
        *lock(&backup.fail_lists) = 1;
        let e = store_base(&stores, &data, (dc1(9), dc1(10)), None, &[], claim()).await.unwrap_err();
        assert!(!e.contains(NO_SNAPSHOT), "{e}");

        let _ = std::fs::remove_dir_all(&d);
    }

    /// A backup store holding a newer orphaned delta (missing its chain
    /// predecessor) or a newer snapshot whose required side part is missing in
    /// every store must not wedge `store_base`: it falls back to the newest
    /// complete snapshot index (e.g. the home store's chain) without leaving
    /// an orphan base in the home store, while still refusing to silently roll
    /// back past a damaged object.
    #[tokio::test(flavor = "multi_thread")]
    async fn store_base_falls_back_from_incomplete_backup_chain_or_missing_side_part() {
        let d = std::env::temp_dir().join(format!("plinth-restore-fallback-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let data = d.to_string_lossy().to_string();
        crate::files::reset_tmp(&data).await.unwrap();
        let (home, backup) = (Arc::new(MemStore::new(DcId(1))), Arc::new(MemStore::new(DcId(2))));
        let stores = vec![home.clone(), backup.clone()];
        let (etcd, keys) = (MemCoord::new(), EtcdKeys::default());
        let claim = || Claim { etcd: &etcd, keys: &keys, node: NodeId(3) };
        let now = unix_ms().unwrap();
        let mut st = plinth_state::State::<plinth_kvtest::Kv>::new(G1, DcId(1), &plinth_core::config::Tune::default());
        let mut snap = |at: u64| {
            st.apply(LogIndex(at), at / 2, LogTime(now), &[], &mut plinth_state::Effects::default());
            st.snapshot_begin().unwrap();
            std::iter::from_fn(|| st.snapshot_next(1 << 20)).flatten().collect::<Vec<u8>>()
        };
        let (base4, snap5, snap6) = (snap(4), snap(5), snap(6));
        let key = |g, kind, i| object_key(g, kind, LogIndex(i));

        // Home holds a complete chain through 5 with its side part; backup has
        // only an orphaned delta at 6 (missing 4 and 5).
        home.insert(&key(G1, Kind::Base, 4), base4.clone());
        home.insert(&key(G1, Kind::Snap, 5), snap5.clone());
        home.insert(&side_key(G1, LogIndex(5), LogTime(now)), b"side5".to_vec());
        backup.insert(&key(G1, Kind::Snap, 6), snap6);
        assert_eq!(store_base(&stores, &data, (G1, G3), None, &[], claim()).await, Ok((LogIndex(5), 2)));
        assert!(home.get(&key(G3, Kind::Base, 5)).is_some());
        assert_eq!(home.get(&side_key(G3, LogIndex(5), LogTime(now))), Some(b"side5".to_vec()));

        // Variant B: backup has the complete chain through 6, but no store has
        // 6's required side part (`!side_is_over`). Restore falls back to 5
        // without storing an orphan base at 6.
        backup.insert(&key(G1, Kind::Base, 4), base4);
        backup.insert(&key(G1, Kind::Snap, 5), snap5);
        assert_eq!(store_base(&stores, &data, (G1, dc1(4)), None, &[], claim()).await, Ok((LogIndex(5), 2)));
        assert!(home.get(&key(dc1(4), Kind::Base, 5)).is_some());
        assert!(home.get(&key(dc1(4), Kind::Base, 6)).is_none(), "must not leave an orphan base at 6");
        assert_eq!(home.get(&side_key(dc1(4), LogIndex(5), LogTime(now))), Some(b"side5".to_vec()));

        // A damaged newer snapshot must still fail hard rather than silently
        // rolling back to an older index.
        backup.insert(&side_key(G1, LogIndex(6), LogTime(now)), b"side6".to_vec());
        backup.damage(&key(G1, Kind::Snap, 6));
        let e = store_base(&stores, &data, (G1, dc1(5)), None, &[], claim()).await.unwrap_err();
        assert!(e.contains(&key(G1, Kind::Snap, 6)), "{e}");

        assert_eq!(std::fs::read_dir(d.join(crate::files::TMP_DIR)).unwrap().count(), 0);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// Non-gap corruption in the newest snapshot (even with intact S3 object
    /// metadata) must fail `store_base` instead of silently rolling back to an
    /// older snapshot.
    #[tokio::test(flavor = "multi_thread")]
    async fn store_base_does_not_roll_back_on_non_gap_merge_error() {
        let d = std::env::temp_dir().join(format!("plinth-restore-corrupt-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let data = d.to_string_lossy().to_string();
        crate::files::reset_tmp(&data).await.unwrap();
        let home = Arc::new(MemStore::new(DcId(1)));
        let stores = vec![home.clone()];
        let (etcd, keys) = (MemCoord::new(), EtcdKeys::default());
        let claim = || Claim { etcd: &etcd, keys: &keys, node: NodeId(3) };
        let now = unix_ms().unwrap();
        let mut st = plinth_state::State::<plinth_kvtest::Kv>::new(G1, DcId(1), &plinth_core::config::Tune::default());
        let mut snap = |at: u64| {
            st.apply(LogIndex(at), at / 2, LogTime(now), &[], &mut plinth_state::Effects::default());
            st.snapshot_begin().unwrap();
            std::iter::from_fn(|| st.snapshot_next(1 << 20)).flatten().collect::<Vec<u8>>()
        };
        let base4 = snap(4);
        let mut corrupt5 = snap(5);
        let mid = corrupt5.len() / 2;
        corrupt5[mid] ^= 0x10;
        let key = |g, kind, i| object_key(g, kind, LogIndex(i));

        home.insert(&key(G1, Kind::Base, 4), base4);
        home.insert(&side_key(G1, LogIndex(4), LogTime(now)), b"side4".to_vec());
        home.insert(&key(G1, Kind::Snap, 5), corrupt5);
        home.insert(&side_key(G1, LogIndex(5), LogTime(now)), b"side5".to_vec());

        let err = store_base(&stores, &data, (G1, G3), None, &[], claim()).await.unwrap_err();
        assert!(err.contains("merge"), "{err}");
        assert!(home.get(&key(G3, Kind::Base, 4)).is_none(), "must not roll back to older base 4");

        let _ = std::fs::remove_dir_all(&d);
    }

    /// When the home store itself holds the newest snapshot index and its
    /// required (`!side_is_over`) side part is missing from every store,
    /// `store_base` must refuse with `ALARM` rather than silently rolling back
    /// to an older snapshot.
    #[tokio::test(flavor = "multi_thread")]
    async fn store_base_refuses_with_alarm_when_home_store_newest_snapshot_lacks_side_part() {
        let d = std::env::temp_dir().join(format!("plinth-restore-home-noside-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let data = d.to_string_lossy().to_string();
        crate::files::reset_tmp(&data).await.unwrap();
        let (home, backup) = (Arc::new(MemStore::new(DcId(1))), Arc::new(MemStore::new(DcId(2))));
        let stores = vec![home.clone(), backup.clone()];
        let (etcd, keys) = (MemCoord::new(), EtcdKeys::default());
        let claim = || Claim { etcd: &etcd, keys: &keys, node: NodeId(3) };
        let now = unix_ms().unwrap();
        let mut st = plinth_state::State::<plinth_kvtest::Kv>::new(G1, DcId(1), &plinth_core::config::Tune::default());
        let mut snap = |at: u64| {
            st.apply(LogIndex(at), at / 2, LogTime(now), &[], &mut plinth_state::Effects::default());
            st.snapshot_begin().unwrap();
            std::iter::from_fn(|| st.snapshot_next(1 << 20)).flatten().collect::<Vec<u8>>()
        };
        let (base4, snap5, snap6) = (snap(4), snap(5), snap(6));
        let key = |g, kind, i| object_key(g, kind, LogIndex(i));

        for s in [&home, &backup] {
            s.insert(&key(G1, Kind::Base, 4), base4.clone());
            s.insert(&key(G1, Kind::Snap, 5), snap5.clone());
            s.insert(&side_key(G1, LogIndex(5), LogTime(now)), b"side5".to_vec());
        }
        // Home store itself holds snapshot 6, whose required side part was lost.
        home.insert(&key(G1, Kind::Snap, 6), snap6);

        let err = store_base(&stores, &data, (G1, G3), None, &[], claim()).await.unwrap_err();
        assert!(err.contains("ALARM") && err.contains("side part") && err.contains("6"), "{err}");
        assert!(home.get(&key(G3, Kind::Base, 5)).is_none(), "must not silently roll back to 5");

        let _ = std::fs::remove_dir_all(&d);
    }

    /// Restoring a group from a snapshot taken between `Import` and `Activate`
    /// (after the key's home move completed) must activate the `Inactive` key
    /// rather than leaving it stuck. Analogously, after an aborted move that
    /// ran `Import` and `DropImport`, restoring from a pre-`DropImport`
    /// snapshot must receive a `LeftKey` note via `keys_elsewhere` so `Adopt`
    /// drops the orphaned `Inactive` import.
    #[tokio::test]
    async fn a_restore_handles_inactive_keys_after_completed_or_aborted_home_move() {
        use crate::homemove::{keys_elsewhere, BlockReader, HomeMover, Outcome as HomeOutcome};
        use plinth_core::{DirEpoch, Key};
        use plinth_directory::{Directory as _, Home, MemDirectory};

        let k_done = Key::new(0, 42);
        let k_aborted = Key::new(0, 43);
        let dc2_g = GroupId((2 << GroupId::DC_SHIFT) | 1);
        let keys = EtcdKeys::default();
        let dc1_etcd = Arc::new(MemCoord::new());
        let dc2_etcd = Arc::new(MemCoord::new());

        let mut v = view(&[(1, &[1]), (2, &[2])], &[2, 3]);
        v.map.insert(k_done.vshard(), (G1, MapEpoch(1)));
        v.map.insert(k_aborted.vshard(), (G1, MapEpoch(1)));
        for n in [2, 3] {
            v.peers.insert(NodeId(n), format!("server{n}:1"));
        }
        for (vs, (g, e)) in &v.map {
            dc1_etcd.put(&keys.map_key(*vs), &map_value(*g, *e)).await.unwrap();
        }
        for (g, members) in &v.groups {
            dc1_etcd.put(&keys.group_key(*g), &group_value(members)).await.unwrap();
        }
        for k in [k_done, k_aborted] {
            dc2_etcd.put(&keys.map_key(k.vshard()), &map_value(dc2_g, MapEpoch(1))).await.unwrap();
        }

        let mut src_cluster = FakeCluster::default();
        src_cluster.voters.insert(dc2_g, vec![NodeId(10)]);
        lock(&src_cluster.leader).insert(dc2_g, NodeId(10));
        let mut dst_cluster = FakeCluster::default();
        dst_cluster.voters.insert(G1, vec![NodeId(1)]);
        lock(&dst_cluster.leader).insert(G1, NodeId(1));

        let dir = MemDirectory::new(DcId(2));
        let dir_name = dir.name().to_string();
        dir.set(k_done, Home { dc: DcId(1), epoch: DirEpoch(5), moving: true });
        dir.set(k_aborted, Home { dc: DcId(2), epoch: DirEpoch(4), moving: true });

        let hm = HomeMover {
            src: src_cluster,
            dst: dst_cluster,
            src_dc: DcId(2),
            dst_dc: DcId(1),
            intents: dc2_etcd.clone(),
            arrivals: dc1_etcd.clone(),
            keys: keys.clone(),
            dir,
            src_store: Arc::new(MemStore::new(DcId(2))),
            dst_store: Arc::new(MemStore::new(DcId(1))),
            scratch: std::env::temp_dir().join(format!("plinth-restore-hm-{}", std::process::id())).to_string_lossy().to_string(),
            reader: BlockReader { files: |_, _| Ok(vec![]) },
            step_timeout: Duration::ZERO,
        };

        // 1. Committed move DC 2 -> DC 1 into G1 finishes and clears `moves/<k_done>`.
        let i_done = MoveIntent {
            unit: MoveUnit::Key(k_done),
            from: dc2_g,
            to: G1,
            epoch: 4,
            dcs: Some((DcId(2), DcId(1))),
            dir: dir_name.clone(),
            object: None,
        };
        for etcd in [&dc2_etcd, &dc1_etcd] {
            etcd.put(&keys.move_key(i_done.unit), &intent_value(&i_done)).await.unwrap();
        }
        assert_eq!(hm.resolve(&i_done).await, Ok(HomeOutcome::Moved(DirEpoch(5))));
        assert_eq!(dc1_etcd.get(&keys.move_key(i_done.unit)).await.unwrap(), None);

        // 2. Aborted move DC 2 -> DC 1 into G1 (after Import) runs DropImport and clears `moves/<k_aborted>`.
        let i_aborted = MoveIntent {
            unit: MoveUnit::Key(k_aborted),
            from: dc2_g,
            to: G1,
            epoch: 4,
            dcs: Some((DcId(2), DcId(1))),
            dir: dir_name,
            object: None,
        };
        for etcd in [&dc2_etcd, &dc1_etcd] {
            etcd.put(&keys.move_key(i_aborted.unit), &intent_value(&i_aborted)).await.unwrap();
        }
        assert_eq!(hm.resolve(&i_aborted).await, Ok(HomeOutcome::Aborted(DirEpoch(5))));
        assert_eq!(dc1_etcd.get(&keys.move_key(i_aborted.unit)).await.unwrap(), None);

        // Aborted import must still be visible to `keys_elsewhere` so `Adopt` drops it on restore.
        let elsewhere = keys_elsewhere(dc1_etcd.as_ref(), &keys, DcId(1)).await.unwrap();
        assert!(
            elsewhere.contains(&LeftKey { key: k_aborted, dc: DcId(2), epoch: DirEpoch(5) }),
            "aborted move must leave a LeftKey note for Adopt: {elsewhere:?}"
        );

        // Restoring G1 as G3 must activate `k_done` at epoch 5.
        let mut c = FakeCluster::default();
        c.voters.insert(G2, vec![NodeId(2)]);
        c.voters.insert(G3, vec![NodeId(3)]);
        c.snapshots.insert(G1, LogIndex(40));
        c.statuses.extend([2, 3].map(|n| (NodeId(n), vec![])));
        lock(&c.leader).insert(G3, NodeId(3));
        let m = Mover { cluster: c, map: dc1_etcd.clone(), keys, dc: DcId(1), step_timeout: Duration::ZERO };
        super::restore(&m, &v, G1, &gone(1), &mut Refused::default(), 99).await.unwrap();
        let steps = m.cluster.steps();
        assert!(
            steps.contains(&Admin::Activate { group: G3, unit: MoveUnit::Key(k_done), epoch: 5 }),
            "restore must activate key whose move into DC 1 completed before snapshot: {steps:?}"
        );
        assert!(
            !steps.contains(&Admin::Activate { group: G3, unit: MoveUnit::Key(k_aborted), epoch: 5 }),
            "restore must not activate key whose move was aborted: {steps:?}"
        );
    }

    /// When the home store itself holds the newest snapshot index and its
    /// chain has a missing predecessor (and no backup store has a complete
    /// chain for that index), `store_base` must refuse with `ALARM` rather
    /// than silently rolling back to an older snapshot.
    #[tokio::test(flavor = "multi_thread")]
    async fn store_base_refuses_with_alarm_when_home_store_chain_has_gap() {
        let d = std::env::temp_dir().join(format!("plinth-restore-home-gap-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let data = d.to_string_lossy().to_string();
        crate::files::reset_tmp(&data).await.unwrap();
        let (home, backup) = (Arc::new(MemStore::new(DcId(1))), Arc::new(MemStore::new(DcId(2))));
        let stores = vec![home.clone(), backup.clone()];
        let (etcd, keys) = (MemCoord::new(), EtcdKeys::default());
        let claim = || Claim { etcd: &etcd, keys: &keys, node: NodeId(3) };
        let now = unix_ms().unwrap();
        let mut st = plinth_state::State::<plinth_kvtest::Kv>::new(G1, DcId(1), &plinth_core::config::Tune::default());
        let mut snap = |at: u64| {
            st.apply(LogIndex(at), at / 2, LogTime(now), &[], &mut plinth_state::Effects::default());
            st.snapshot_begin().unwrap();
            std::iter::from_fn(|| st.snapshot_next(1 << 20)).flatten().collect::<Vec<u8>>()
        };
        let (base4, snap5, snap6) = (snap(4), snap(5), snap(6));
        let key = |g, kind, i| object_key(g, kind, LogIndex(i));

        // Home has base/4 and delta snap/6 (with side parts), but lost snap/5;
        // backup lags at base/4.
        for s in [&home, &backup] {
            s.insert(&key(G1, Kind::Base, 4), base4.clone());
            s.insert(&side_key(G1, LogIndex(4), LogTime(now)), b"side4".to_vec());
        }
        home.insert(&key(G1, Kind::Snap, 6), snap6.clone());
        home.insert(&side_key(G1, LogIndex(6), LogTime(now)), b"side6".to_vec());

        let err = store_base(&stores, &data, (G1, G3), None, &[], claim()).await.unwrap_err();
        assert!(err.contains("ALARM") && err.contains("6"), "{err}");
        assert!(home.get(&key(G3, Kind::Base, 4)).is_none(), "must not silently roll back to 4");

        // Once backup holds the complete chain through 6, restore recovers at 6.
        backup.insert(&key(G1, Kind::Snap, 5), snap5);
        backup.insert(&key(G1, Kind::Snap, 6), snap6);
        assert_eq!(store_base(&stores, &data, (G1, G3), None, &[], claim()).await, Ok((LogIndex(6), 3)));
        assert!(home.get(&key(G3, Kind::Base, 6)).is_some());

        let _ = std::fs::remove_dir_all(&d);
    }

    /// When the home store fails to read `from`'s side part during `store_base`
    /// while a backup store holds an intact copy, `store_base` falls back to
    /// the backup store instead of aborting. If no backup store holds it,
    /// `store_base` returns the home store's error without rolling back.
    #[tokio::test(flavor = "multi_thread")]
    async fn store_base_falls_back_to_backup_on_home_side_part_read_error() {
        let d = std::env::temp_dir().join(format!("plinth-restore-side-get-err-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let data = d.to_string_lossy().to_string();
        crate::files::reset_tmp(&data).await.unwrap();
        let (home, backup) = (Arc::new(MemStore::new(DcId(1))), Arc::new(MemStore::new(DcId(2))));
        let stores = vec![home.clone(), backup.clone()];
        let (etcd, keys) = (MemCoord::new(), EtcdKeys::default());
        let claim = || Claim { etcd: &etcd, keys: &keys, node: NodeId(3) };
        let now = unix_ms().unwrap();
        let mut st = plinth_state::State::<plinth_kvtest::Kv>::new(G1, DcId(1), &plinth_core::config::Tune::default());
        let mut snap = |at: u64| {
            st.apply(LogIndex(at), at / 2, LogTime(now), &[], &mut plinth_state::Effects::default());
            st.snapshot_begin().unwrap();
            std::iter::from_fn(|| st.snapshot_next(1 << 20)).flatten().collect::<Vec<u8>>()
        };
        let (base4, snap5) = (snap(4), snap(5));
        let key = |g, kind, i| object_key(g, kind, LogIndex(i));
        let side5 = side_key(G1, LogIndex(5), LogTime(now));

        for s in [&home, &backup] {
            s.insert(&key(G1, Kind::Base, 4), base4.clone());
            s.insert(&side_key(G1, LogIndex(4), LogTime(now)), b"side4".to_vec());
            s.insert(&key(G1, Kind::Snap, 5), snap5.clone());
            s.insert(&side5, b"side5".to_vec());
        }

        // Home returns a read error on G1's side part; backup has an intact copy.
        *lock(&home.fail_get_of) = Some(side5.clone());
        assert_eq!(store_base(&stores, &data, (G1, G3), None, &[], claim()).await, Ok((LogIndex(5), 2)));
        assert!(lock(&home.fail_get_of).is_none(), "home side-part read error must have fired");
        assert!(home.get(&key(G3, Kind::Base, 5)).is_some());
        assert_eq!(home.get(&side_key(G3, LogIndex(5), LogTime(now))), Some(b"side5".to_vec()));

        // When backup also lacks the side part, return the home store error
        // without silently rolling back to index 4.
        backup.remove(&side5);
        *lock(&home.fail_get_of) = Some(side5.clone());
        let err = store_base(&stores, &data, (G1, dc1(4)), None, &[], claim()).await.unwrap_err();
        assert!(err.contains(&side5) && err.contains("injected get failure"), "{err}");
        assert!(home.get(&key(dc1(4), Kind::Base, 4)).is_none(), "must not roll back to 4");

        assert_eq!(std::fs::read_dir(d.join(crate::files::TMP_DIR)).unwrap().count(), 0);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// `fetch_side_part` records list and download errors and continues to
    /// later stores instead of aborting early, including when `over` is true
    /// and an intermediate store lacks the object.
    #[tokio::test]
    async fn fetch_side_part_falls_back_on_store_list_and_read_errors() {
        let d = std::env::temp_dir().join(format!("plinth-restore-side-fallback-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let out = d.join("side");
        let home = Arc::new(MemStore::new(DcId(1)));
        let empty = Arc::new(MemStore::new(DcId(2)));
        let backup = Arc::new(MemStore::new(DcId(3)));
        let key = side_key(G1, LogIndex(5), LogTime(77));
        home.insert(&key, b"side5".to_vec());
        backup.insert(&key, b"side5".to_vec());

        // List error on home falls back to backup.
        *lock(&home.fail_lists) = 1;
        assert_eq!(fetch_side_part(&[home.clone(), backup.clone()], (G1, LogIndex(5)), &out, false).await, Ok(Some(LogTime(77))));
        assert_eq!(std::fs::read(&out).unwrap(), b"side5");
        assert_eq!(*lock(&home.fail_lists), 0);

        // Download error on home falls back to backup.
        *lock(&home.fail_gets) = 1;
        assert_eq!(fetch_side_part(&[home.clone(), backup.clone()], (G1, LogIndex(5)), &out, false).await, Ok(Some(LogTime(77))));
        assert_eq!(std::fs::read(&out).unwrap(), b"side5");
        assert_eq!(*lock(&home.fail_gets), 0);

        // Even with `over == true`, a list error on home must not cause an
        // intermediate empty store to short-circuit before reaching backup.
        *lock(&home.fail_lists) = 1;
        assert_eq!(
            fetch_side_part(&[home.clone(), empty.clone(), backup.clone()], (G1, LogIndex(5)), &out, true).await,
            Ok(Some(LogTime(77)))
        );
        assert_eq!(std::fs::read(&out).unwrap(), b"side5");

        // When home errors and no other store has the side part, return the
        // error rather than `Ok(None)` (even when `over == true`).
        *lock(&home.fail_lists) = 1;
        let err = fetch_side_part(&[home.clone(), empty.clone()], (G1, LogIndex(5)), &out, true).await.unwrap_err();
        assert!(err.contains("injected list failure"), "{err}");

        // When no store errors and none holds the side part, return `Ok(None)`.
        let empty2 = Arc::new(MemStore::new(DcId(4)));
        assert_eq!(fetch_side_part(&[empty.clone(), empty2], (G1, LogIndex(5)), &out, false).await, Ok(None));

        // When home lacks the side part and backup fails to list, return the
        // error rather than `Ok(None)`.
        *lock(&home.fail_lists) = 1;
        let err = fetch_side_part(&[empty, home], (G1, LogIndex(5)), &out, false).await.unwrap_err();
        assert!(err.contains("injected list failure"), "{err}");

        let _ = std::fs::remove_dir_all(&d);
    }
}
