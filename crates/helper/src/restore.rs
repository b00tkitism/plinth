//! Restore of 1-voter groups whose engine died.
//!
//! **Detector.** A group with one voter is due once that voter's helper has
//! been missing from etcd (its registration lease ran out) for
//! `restore_after_ms` without a break. The decision is a pure function of
//! the etcd view and a clock.
//!
//! **Restore** ([`restore`]), run by the planner, every step repeatable
//! from the restore record `restores/<G>` (the claim, then the alarm):
//! 1. Claim: create the record (new group G2, its engine, the old voter)
//!    and G2's record with no members, in one etcd transaction: the id is
//!    G2's alone, and nothing uses G2 yet.
//! 2. On G2's engine's helper: G's newest snapshot S in S3, merged and
//!    regrouped, stored as G2's base at S with G's side part there
//!    ([`store_base`]); S goes into the record. With no snapshot the
//!    restore stops here, and G is untouched.
//! 3. Fence the old member: G's record loses its members and names G2,
//!    and G2's record gets its engine as voter. The old voter's helper, if
//!    it returns, drops G before its engine gets a map (`link`), and passes
//!    on no upload of G. A record not fenced yet whose voter is due again
//!    is renewed, or replaced by a new claim if it has a base (see
//!    `claim`).
//! 4. `Admin::RestoreGroup` on that engine: G2 starts from S.
//! 5. Each vshard of G in the map is swapped from `(G, e)` to `(G2, e+1)`
//!    and G2 serves it from `Unfreeze` at e+1, as after an aborted move.
//!    A vshard G2's snapshot does not hold (it came to G after S) is left
//!    unserved and named in the alarm.
//! 6. The record is marked done, and the alarm logged.
//!
//! Writes G applied after S are lost, and so are the outbox items they
//! made. G's outbox streams, both ways, are handed to G2 without a step
//! here: G2 adopts its restored streams when it loads them, and every
//! engine retargets its streams with G once its helper sends
//! `DropGroup { G, to: G2 }`, which it does from the fence on
//! (`docs/DESIGN.md`, "Stream handover").

use crate::cluster::{self, Cluster};
use crate::coord::Coord;
use crate::files::{file_crc, object_key, object_prefix, parse_object_key, parse_side_key, side_index_prefix, side_key, tmp_path, Kind};
use crate::jobs::{list_all, merge_chain, put_and_verify, Put, PutRule};
use crate::mover::Mover;
use crate::planner::{next_group_id, pairs_of, place_voters, servers_of, slots_of};
use crate::store::ObjectStore;
use plinth_core::control::Admin;
use plinth_core::{GroupId, LogIndex, MapEpoch, MoveUnit, NodeId};
use plinth_directory::keys::{group_value, node_key, parse_group_value, parse_restore_value, restore_value, GroupMembers, RestoreRecord};
use plinth_directory::ClusterView;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use tokio::time::Instant;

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


/// Restore group `from`, whose lone voter `voter` is gone, as a new group
/// on another engine (the module doc's steps). Resumes from the restore
/// record. Returns the alarm line once done.
pub async fn restore<C: Cluster, K: Coord>(mover: &Mover<C, K>, view: &ClusterView, from: GroupId, voter: NodeId, now_ms: u64) -> Result<String, String> {
    let deadline = Instant::now() + mover.step_timeout;
    let mut rec = claim(mover, view, from, voter, now_ms).await?;
    if rec.done {
        return Ok(format!("group {} was restored as group {} already", from.0, rec.to.0));
    }
    let index = match rec.index {
        Some(i) => i,
        None => {
            let i = mover.cluster.restore_base_on(rec.node, from, rec.to, rec.replaces).await?;
            rec.index = Some(i);
            put_record(mover, from, &rec).await?;
            i
        }
    };
    if let Some(g) = rec.replaces {
        release(mover, g).await?;
    }
    // The decision: from here on the old member is dropped wherever it
    // returns, and the new group's engine stays. Not while the voter's
    // helper is registered: it came back since the group was due, and its
    // engine serves the group (`link::Fence`).
    let gone = GroupMembers { voters: vec![], learners: vec![], restored: Some(rec.to) };
    let helper = node_key(mover.keys.helpers_prefix(), voter);
    cas_group(mover, from, |m| m.is_some_and(|m| m.voters == [voter] && m.restored.is_none()), &gone, |m| *m == gone, Some(&helper)).await?;
    let new = GroupMembers { voters: vec![rec.node], learners: vec![], restored: None };
    cas_group(mover, rec.to, |m| m == Some(&RESERVED), &new, |m| *m == new, None).await?;
    if !view.helpers.contains_key(&rec.node) {
        return Err(stuck(from, &rec));
    }
    let start = Admin::RestoreGroup { group: rec.to, from, index };
    cluster::step_each(&mover.cluster, &[rec.node], &start, deadline).await?;
    let unserved = take_vshards(mover, from, &rec, deadline).await?;
    rec.done = true;
    put_record(mover, from, &rec).await?;
    Ok(format!(
        "ALARM: group {} (voter {} gone) restored as group {} on engine {} from its snapshot at {}: its writes after it are lost{}",
        from.0,
        voter.0,
        rec.to.0,
        rec.node.0,
        index.0,
        if unserved.is_empty() { String::new() } else { format!("; vshards not in that snapshot, left unserved: {unserved:?}") }
    ))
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
/// nothing was stored for it (its time is renewed and a gone engine
/// replaced). One with a base is dropped, its new group's id left
/// reserved, and a new claim made, so the base is G's newest snapshot.
///
/// A new claim creates the record and the new group's reserved record in
/// one etcd transaction, at the first id free in etcd after the highest in
/// `view` inside this DC's range, on the engine with the fewest voter slots.
async fn claim<C: Cluster, K: Coord>(mover: &Mover<C, K>, view: &ClusterView, from: GroupId, voter: NodeId, now_ms: u64) -> Result<RestoreRecord, String> {
    let key = mover.keys.restore_key(from);
    let now = mover.map.get(&mover.keys.group_key(from)).await.map_err(|e| e.to_string())?.and_then(|t| parse_group_value(&t));
    let old = read_record(mover, from).await?;
    if let Some(rec) = old.as_ref().filter(|r| r.done || now.as_ref().is_some_and(|m| m.restored == Some(r.to))) {
        return Ok(rec.clone());
    }
    if !now.is_some_and(|m| m.voters == [voter] && m.learners.is_empty() && m.restored.is_none()) {
        return Err(format!("group {} is no longer voter {}'s alone: not restored", from.0, voter.0));
    }
    if let Some(mut rec) = old.clone().filter(|r| r.index.is_none()) {
        rec.at_ms = now_ms;
        rec.voter = voter;
        if !view.helpers.contains_key(&rec.node) {
            rec.node = place(view)?;
        }
        put_record(mover, from, &rec).await?;
        return Ok(rec);
    }
    // A new claim, replacing `old` if that stored a base. A release the
    // replaced claim did not finish is finished first.
    if let Some(g) = old.as_ref().and_then(|r| r.replaces) {
        release(mover, g).await?;
    }
    let node = place(view)?;
    let mut next = next_group_id(view, mover.dc)?;
    for _ in 0..CLAIM_TRIES {
        let to = next.ok_or_else(|| format!("DC {}'s group ids are exhausted: group {} is not restored", mover.dc.0, from.0))?;
        next = GroupId::in_dc(mover.dc, to.number() + 1);
        let rec = RestoreRecord { to, node, voter, at_ms: now_ms, index: None, done: false, replaces: old.as_ref().map(|r| r.to) };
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
        if read_record(mover, from).await?.is_some() {
            return Err(format!("group {} was claimed by another restore meanwhile", from.0));
        }
    }
    Err(format!("no free group id for group {}'s restore in {CLAIM_TRIES} tries", from.0))
}

/// Release the id of a replaced claim's new group: its reserved record goes
/// (its S3 objects went with the replacing claim's base).
async fn release<C: Cluster, K: Coord>(mover: &Mover<C, K>, g: GroupId) -> Result<(), String> {
    mover.map.delete_if(&mover.keys.group_key(g), &group_value(&RESERVED)).await.map(|_| ()).map_err(|e| e.to_string())
}

/// The alarm of a restore past its fence whose new group's engine is gone:
/// it waits for that engine (two engines must never start the new group),
/// and an operator decides (`docs/DESIGN.md`, "Restore").
fn stuck(from: GroupId, rec: &RestoreRecord) -> String {
    format!(
        "ALARM: restore of group {} as group {} is stuck: engine {} has its base and is gone since the fence; \
         bring engine {} back, or move the restore to another engine (docs/DESIGN.md, \"Restore\")",
        from.0, rec.to.0, rec.node.0, rec.node.0
    )
}

/// The engine with a helper and the fewest voter slots, of those with room
/// on their disk; if there is none, of those whose disk is not full yet.
fn place(view: &ClusterView) -> Result<NodeId, String> {
    let live = crate::planner::live_engines(view).0;
    let of = |fits: &dyn Fn(NodeId) -> bool| {
        let some = live.iter().filter(|(n, _)| fits(**n)).map(|(n, a)| (*n, a.clone())).collect();
        place_voters(&servers_of(&some), &slots_of(view), &pairs_of(view), 1).and_then(|v| v.first().copied())
    };
    of(&|n| !view.filling(n)).or_else(|| of(&|n| !view.disk_full(n))).ok_or_else(|| "no engine with a helper and room on its disk to restore on".into())
}

/// Whether `view` shows group `from` fenced for the restore `rec`.
pub fn fenced(view: &ClusterView, from: GroupId, rec: &RestoreRecord) -> bool {
    view.groups.get(&from).is_some_and(|m| m.restored == Some(rec.to))
}

async fn read_record<C: Cluster, K: Coord>(mover: &Mover<C, K>, from: GroupId) -> Result<Option<RestoreRecord>, String> {
    let key = mover.keys.restore_key(from);
    match mover.map.get(&key).await.map_err(|e| e.to_string())? {
        None => Ok(None),
        Some(text) => parse_restore_value(&text).map(Some).ok_or_else(|| format!("{key} is unreadable: {text:?}")),
    }
}

async fn put_record<C: Cluster, K: Coord>(mover: &Mover<C, K>, from: GroupId, rec: &RestoreRecord) -> Result<(), String> {
    mover.map.put(&mover.keys.restore_key(from), &restore_value(rec)).await.map_err(|e| e.to_string())
}

/// Set group `g`'s record to `new` if `before` accepts it now, and not
/// while the key `unless` exists; done if it already is what `done`
/// accepts. Anything else is someone else's change.
async fn cas_group<C: Cluster, K: Coord>(
    mover: &Mover<C, K>,
    g: GroupId,
    before: impl Fn(Option<&GroupMembers>) -> bool,
    new: &GroupMembers,
    done: impl Fn(&GroupMembers) -> bool,
    unless: Option<&str>,
) -> Result<(), String> {
    let key = mover.keys.group_key(g);
    let text = mover.map.get(&key).await.map_err(|e| e.to_string())?;
    let now = text.as_deref().map(|t| parse_group_value(t).ok_or_else(|| format!("{key} is unreadable: {t:?}"))).transpose()?;
    if now.as_ref().is_some_and(&done) {
        return Ok(());
    }
    if !before(now.as_ref()) || !mover.map.cas_unless(&key, text.as_deref(), &group_value(new), unless).await.map_err(|e| e.to_string())? {
        return Err(format!("group {} changed during its restore, or its voter is back: {:?}", g.0, now));
    }
    Ok(())
}

/// Give every vshard of `from` in the map to the new group at the next
/// epoch, and serve it there (`Unfreeze`, idempotent: a vshard swapped
/// by an earlier attempt is served at its epoch). Returns the vshards the
/// new group's snapshot does not hold.
async fn take_vshards<C: Cluster, K: Coord>(mover: &Mover<C, K>, from: GroupId, rec: &RestoreRecord, deadline: Instant) -> Result<Vec<u16>, String> {
    let mut unserved = Vec::new();
    for (v, (g, e)) in mover.read_table().await? {
        let epoch = if g == from {
            let next = MapEpoch(e.0 + 1);
            if !mover.swap(v, (from, e), (rec.to, next)).await? {
                return Err(format!("vshard {} changed during the restore of group {}", v.0, from.0));
            }
            next
        } else if g == rec.to {
            e
        } else {
            continue;
        };
        let unfreeze = Admin::Unfreeze { group: rec.to, unit: MoveUnit::VShard(v), epoch: epoch.0 };
        if !serve(&mover.cluster, rec.node, unfreeze, deadline).await? {
            unserved.push(v.0);
        }
    }
    Ok(unserved)
}

/// Run `unfreeze` on `node` until done (true), refused because the
/// snapshot does not hold the vshard (false), or the deadline. Until the
/// new group leads and has loaded its state the step is refused too, for
/// a while.
async fn serve<C: Cluster>(c: &C, node: NodeId, unfreeze: Admin, deadline: Instant) -> Result<bool, String> {
    loop {
        match c.step_on(node, unfreeze.clone()).await {
            Ok(()) => return Ok(true),
            Err(e) if e.contains(NOT_HELD) => return Ok(false),
            Err(e) if Instant::now() + cluster::ROUND_PAUSE > deadline => return Err(format!("{unfreeze:?} on node {}: {e}", node.0)),
            Err(_) => tokio::time::sleep(cluster::ROUND_PAUSE).await,
        }
    }
}

/// How an engine refuses `Unfreeze` of a vshard its state does not hold
/// (`plinth-state` moves.rs).
const NOT_HELD: &str = "needs a frozen or active unit";

/// On the new group's engine's helper: store the base of group `to`,
/// restored from group `from`'s newest snapshot S (this DC's prefix of the
/// first store), in every store, with `from`'s side part at S; returns S.
/// Repeatable:
/// a base of `to` already stored fixes S (`from`'s chain up to it gives
/// the same bytes). A group with no snapshot is refused: there is nothing
/// to restore from.
pub async fn store_base<S: ObjectStore>(stores: &[Arc<S>], data_dir: &str, from: GroupId, to: GroupId, replaces: Option<GroupId>) -> Result<LogIndex, String> {
    let home = stores.first().ok_or("no store")?;
    if let Some(old) = replaces {
        drop_group_objects(stores, old).await?;
    }
    let index = match newest(home.as_ref(), to, &[Kind::Base]).await? {
        Some(i) => i,
        None => newest(home.as_ref(), from, &[Kind::Base, Kind::Snap]).await?.ok_or_else(|| format!("group {} has no snapshot: nothing to restore from", from.0))?,
    };
    let (merged, base, side) = (tmp_path(data_dir, "restore-chain"), tmp_path(data_dir, "restore-base"), tmp_path(data_dir, "restore-side"));
    let result = async {
        merge_chain(home.as_ref(), data_dir, from, index, &merged).await.map_err(|e| e.to_string())?;
        tokio::task::block_in_place(|| regroup(&merged, to, &base)).map_err(|e| format!("regroup of group {}'s snapshot at {}: {e}", from.0, index.0))?;
        put_everywhere(stores, &object_key(to, Kind::Base, index), &base).await?;
        let prefix = side_index_prefix(from, index);
        let part = home.list(&prefix, None, 1).await.map_err(|e| format!("list {prefix}: {e}"))?.into_iter().next();
        if let Some((key, (_, time))) = part.and_then(|k| parse_side_key(&object_prefix(from, Kind::Sec), &k).map(|p| (k, p))) {
            match home.get_to_file(&key, &side).await.map_err(|e| format!("{key}: {e}"))? {
                Some(d) if d.intact() => {}
                Some(d) => return Err(format!("{key}: CRC {} does not match {:?}", d.crc, d.meta_crc)),
                None => return Err(format!("{key} vanished")),
            }
            put_everywhere(stores, &side_key(to, index, time), &side).await?;
        }
        Ok(index)
    }
    .await;
    for tmp in [&merged, &base, &side] {
        let _ = tokio::fs::remove_file(tmp).await;
    }
    result
}

/// Delete every base and side part of `group` (a replaced claim's new
/// group, which never ran: nothing else of it is in S3) from every store.
async fn drop_group_objects<S: ObjectStore>(stores: &[Arc<S>], group: GroupId) -> Result<(), String> {
    for store in stores {
        for kind in [Kind::Base, Kind::Sec] {
            for key in list_all(store.as_ref(), &object_prefix(group, kind), None).await? {
                store.delete(&key).await.map_err(|e| format!("delete {key}: {e}"))?;
            }
        }
    }
    Ok(())
}

/// The newest index of `group`'s objects of these kinds under `dc`.
async fn newest<S: ObjectStore>(store: &S, group: GroupId, kinds: &[Kind]) -> Result<Option<LogIndex>, String> {
    let mut best = None;
    for kind in kinds {
        let prefix = object_prefix(group, *kind);
        let keys = list_all(store, &prefix, None).await?;
        best = best.max(keys.iter().filter_map(|k| parse_object_key(&prefix, k)).max());
    }
    Ok(best)
}

/// `merged` (a whole state) as group `to`'s base at `out`, synced. Blocking.
fn regroup(merged: &Path, to: GroupId, out: &Path) -> std::io::Result<()> {
    use std::io::{BufReader, BufWriter};
    let mut w = BufWriter::new(std::fs::File::create(out)?);
    plinth_state::snapfile::regroup(&mut BufReader::new(std::fs::File::open(merged)?), to, &mut w)?;
    w.into_inner().map_err(|e| e.into_error())?.sync_all()
}

/// Create `key` from `path` in every store, once (an existing identical
/// object is fine).
async fn put_everywhere<S: ObjectStore>(stores: &[Arc<S>], key: &str, path: &Path) -> Result<(), String> {
    let (len, crc) = file_crc(path).await.map_err(|e| format!("{}: {e}", path.display()))?;
    for store in stores {
        match put_and_verify(store.as_ref(), key, path, len, crc, PutRule::CreateOnly).await.map_err(|e| format!("{key}: {e}"))? {
            Put::Done => {}
            Put::Differs(m) => return Err(format!("ALARM: {key} exists with other contents (len {} crc {:?})", m.len, m.crc)),
            Put::NotVisible => return Err(format!("{key} not visible after the put")),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    /// Group `n` of DC 1 (what `GroupId(n)` meant while group ids were u32).
    const fn dc1(n: u64) -> GroupId {
        GroupId((1 << GroupId::DC_SHIFT) | n)
    }

    use super::*;
    use plinth_core::{DcId, MapEpoch, VShardId};
    use plinth_core::control::ToEngine;
    use plinth_directory::keys::GroupMembers;

    fn view(groups: &[(u64, &[u64])], helpers: &[u64]) -> ClusterView {
        let mut v = ClusterView::default();
        for (g, voters) in groups {
            v.groups.insert(dc1(*g), GroupMembers { voters: voters.iter().map(|n| NodeId(*n)).collect(), learners: vec![], restored: None });
            v.map.insert(VShardId(*g as u16), (dc1(*g), MapEpoch(1)));
        }
        for n in helpers {
            v.helpers.insert(NodeId(*n), format!("h{n}:1"));
        }
        v
    }

    #[test]
    fn a_group_is_restored_where_there_is_room() {
        use plinth_directory::view::{SPACE_LOW, SPACE_STOP};
        let mut v = view(&[(1, &[1]), (2, &[2]), (3, &[2])], &[1, 2, 3]);
        for n in 1..=3 {
            v.peers.insert(NodeId(n), format!("h{n}:2"));
        }
        assert_eq!(place(&v), Ok(NodeId(3)), "the fewest voters");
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
            let gone = view(&[(1, &[1])], &[2]);
            for t in (0..r).step_by(250) {
                assert!(d.due(&gone, t, r).is_empty(), "R = {r}: due at {t}");
            }
            assert_eq!(d.due(&gone, r, r), vec![(dc1(1), NodeId(1))]);
        }
    }

    #[test]
    fn a_group_with_a_new_voter_or_no_vshard_starts_over_or_is_never_due() {
        let mut d = Detector::default();
        assert!(d.due(&view(&[(1, &[1])], &[]), 0, 10).is_empty());
        // Restored elsewhere meanwhile: a new voter, missing too, counts anew.
        assert!(d.due(&view(&[(1, &[4])], &[]), 20, 10).is_empty());
        assert_eq!(d.due(&view(&[(1, &[4])], &[]), 30, 10), vec![(dc1(1), NodeId(4))]);
        // A group the map gives nothing.
        let mut empty = view(&[(1, &[1])], &[]);
        empty.map.clear();
        assert!(d.due(&empty, 0, 0).is_empty());
        assert!(d.missing_since.is_empty(), "forgotten once not missing");
    }

    use crate::cluster::fake::FakeCluster;
    use crate::coord::MemCoord;
    use crate::store::{lock, MemStore};
    use plinth_directory::keys::{map_value, parse_map_value, EtcdKeys};
    use std::time::Duration;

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

    async fn members(m: &Mover<FakeCluster, MemCoord>, g: GroupId) -> Option<GroupMembers> {
        m.map.get(&m.keys.group_key(g)).await.unwrap().and_then(|t| parse_group_value(&t))
    }

    fn unfreeze(v: u16, epoch: u64) -> Admin {
        Admin::Unfreeze { group: G3, unit: MoveUnit::VShard(VShardId(v)), epoch }
    }

    /// The restore's steps on fake engines and etcd: a new group on the
    /// engine with the fewest voter slots, the old group fenced, the base
    /// stored there, the group started, each vshard of the old group
    /// swapped to the next epoch and served; the record is the alarm.
    #[tokio::test]
    async fn a_restore_claims_fences_starts_and_takes_every_vshard() {
        let (m, v) = cluster().await;
        let line = restore(&m, &v, G1, NodeId(1), 99).await.unwrap();
        assert!(line.starts_with(&format!("ALARM: group {} (voter 1 gone) restored as group {} on engine 3 from its snapshot at 40", G1.0, G3.0)), "{line}");
        let rec = RestoreRecord { to: G3, node: NodeId(3), voter: NodeId(1), at_ms: 99, index: Some(LogIndex(40)), done: true, replaces: None };
        assert_eq!(record(&m, G1).await, Some(rec));
        assert_eq!(members(&m, G1).await, Some(GroupMembers { voters: vec![], learners: vec![], restored: Some(G3) }));
        assert_eq!(members(&m, G3).await, Some(GroupMembers { voters: vec![NodeId(3)], learners: vec![], restored: None }));
        assert_eq!((map_of(&m, 1).await, map_of(&m, 2).await, map_of(&m, 3).await), ((G3, MapEpoch(2)), (G3, MapEpoch(5)), (G2, MapEpoch(1))));
        let start = Admin::RestoreGroup { group: G3, from: G1, index: LogIndex(40) };
        assert_eq!(m.cluster.steps(), vec![start, unfreeze(1, 2), unfreeze(2, 5)]);
        assert_eq!(lock(&m.cluster.bases).clone(), vec![(NodeId(3), G1, G3)]);
        // Done: a repeat changes nothing.
        assert!(restore(&m, &v, G1, NodeId(1), 100).await.unwrap().contains("already"));
        assert_eq!(m.cluster.steps().len(), 3);
    }

    /// A restore stopped at any step resumes from its record: the base is
    /// stored once, a vshard swapped by the first attempt is served at its
    /// epoch, and the same new group and engine are kept.
    #[tokio::test]
    async fn a_stopped_restore_resumes_from_its_record() {
        let (m, v) = cluster().await;
        let start = Admin::RestoreGroup { group: G3, from: G1, index: LogIndex(40) };
        lock(&m.cluster.refuse).push(start.clone());
        assert!(restore(&m, &v, G1, NodeId(1), 99).await.is_err());
        assert_eq!(record(&m, G1).await.and_then(|r| r.index), Some(LogIndex(40)), "the index is kept");
        lock(&m.cluster.refuse).clear();
        lock(&m.cluster.refuse).push(unfreeze(2, 5));
        assert!(restore(&m, &v, G1, NodeId(1), 100).await.is_err());
        assert_eq!(map_of(&m, 2).await, (G3, MapEpoch(5)), "swapped before its unfreeze failed");
        lock(&m.cluster.refuse).clear();
        assert!(restore(&m, &v, G1, NodeId(1), 101).await.unwrap().starts_with("ALARM"));
        assert_eq!(m.cluster.steps(), vec![start.clone(), unfreeze(1, 2), start, unfreeze(1, 2), unfreeze(2, 5)]);
        assert_eq!(lock(&m.cluster.bases).len(), 1, "the base is stored once");
        assert_eq!(record(&m, G1).await.map(|r| (r.to, r.at_ms, r.done)), Some((G3, 99, true)));
        // A group changed by someone else meanwhile is not touched.
        let (m, v) = cluster().await;
        m.map.put(&m.keys.group_key(G1), &group_value(&GroupMembers { voters: vec![NodeId(2)], learners: vec![], restored: None })).await.unwrap();
        assert!(restore(&m, &v, G1, NodeId(1), 99).await.unwrap_err().contains("no longer voter 1's alone"));
        assert!(m.cluster.steps().is_empty());
        // With no snapshot in S3 there is nothing to restore from: the old
        // group is left as it is.
        let (mut m, mut v) = cluster().await;
        m.cluster.snapshots.clear();
        assert!(restore(&m, &v, G1, NodeId(1), 99).await.is_err());
        assert!(m.cluster.steps().is_empty() && map_of(&m, 1).await == (G1, MapEpoch(1)), "the map is untouched");
        assert_eq!(members(&m, G1).await.map(|g| g.voters), Some(vec![NodeId(1)]));
        // Before the fence a gone engine for the new group is replaced.
        v.helpers.remove(&NodeId(3));
        m.cluster.snapshots.insert(G1, LogIndex(40));
        lock(&m.cluster.leader).insert(G3, NodeId(2));
        assert!(restore(&m, &v, G1, NodeId(1), 100).await.is_ok());
        assert_eq!(record(&m, G1).await.map(|r| (r.to, r.node)), Some((G3, NodeId(2))));
        assert_eq!(members(&m, G3).await.map(|g| g.voters), Some(vec![NodeId(2)]));
    }

    /// The voter's server is back before the fence (its helper registered
    /// again while the base was stored, or while the round restored other
    /// groups): its engine serves the group, which stays its own.
    #[tokio::test]
    async fn a_voter_back_before_the_fence_keeps_its_group() {
        let (m, v) = cluster().await;
        m.map.put_leased(&node_key(m.keys.helpers_prefix(), NodeId(1)), "server1:2", 10).await.unwrap();
        let e = restore(&m, &v, G1, NodeId(1), 99).await.unwrap_err();
        assert!(e.contains("its voter is back"), "{e}");
        assert_eq!(members(&m, G1).await, Some(GroupMembers { voters: vec![NodeId(1)], learners: vec![], restored: None }));
        assert_eq!(map_of(&m, 1).await, (G1, MapEpoch(1)));
        assert!(m.cluster.steps().is_empty());
        // Past the fence the restore goes on, whoever is back.
        m.map.expire_leases();
        let start = Admin::RestoreGroup { group: GroupId(G3.0 + 1), from: G1, index: LogIndex(40) };
        lock(&m.cluster.refuse).push(start);
        assert!(restore(&m, &v, G1, NodeId(1), 100).await.is_err());
        let to = members(&m, G1).await.and_then(|g| g.restored).expect("fenced");
        lock(&m.cluster.refuse).clear();
        lock(&m.cluster.leader).insert(to, NodeId(3));
        m.map.put_leased(&node_key(m.keys.helpers_prefix(), NodeId(1)), "server1:2", 10).await.unwrap();
        assert!(restore(&m, &v, G1, NodeId(1), 101).await.unwrap().starts_with("ALARM"));
        assert_eq!(map_of(&m, 1).await.0, to);
    }

    /// The planner's driver: a lone voter missing for `restore_after_ms`
    /// gets its group restored in the next round, and the round stops there.
    #[tokio::test]
    async fn the_planner_restores_a_group_whose_voter_is_gone_for_the_timeout() {
        let (m, v) = cluster().await;
        let (_tx, rx) = tokio::sync::watch::channel(Arc::new(v));
        let cfg = crate::config::PlannerConfig { voters: plinth_core::config::Voters::ONE, restore_after_ms: 10, ..Default::default() };
        let mut d = crate::planner::Driver::new(m, rx, NodeId(2), cfg);
        d.clock = || 0;
        d.wait_on_takeover = false;
        assert!(!d.round(1_000).await.unwrap().iter().any(|l| l.contains("ALARM")), "missing since now");
        lock(&d.mover.cluster.asked).clear();
        let lines = d.round(1_010).await.unwrap();
        assert!(lines.iter().any(|l| l.starts_with(&format!("ALARM: group {} ", G1.0))), "{lines:?}");
        assert_eq!(d.restored, 1);
        assert_eq!(map_of(&d.mover, 1).await.0, G3);
        assert!(lock(&d.mover.cluster.asked).is_empty(), "the restoring round plans nothing more");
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
        assert!(!lock(&d.mover.cluster.asked).is_empty(), "it planned");
    }

    /// A group that cannot be restored yet (no snapshot in S3) is tried
    /// every round, and the round goes on to plan the rest.
    #[tokio::test]
    async fn a_restore_that_fails_does_not_hold_up_the_round() {
        let (mut m, v) = cluster().await;
        m.cluster.snapshots.clear();
        let (_tx, rx) = tokio::sync::watch::channel(Arc::new(v));
        let cfg = crate::config::PlannerConfig { voters: plinth_core::config::Voters::ONE, restore_after_ms: 10, ..Default::default() };
        let mut d = crate::planner::Driver::new(m, rx, NodeId(2), cfg);
        d.clock = || 0;
        d.wait_on_takeover = false;
        d.round(1_000).await.unwrap();
        lock(&d.mover.cluster.asked).clear();
        for now in [1_010, 1_020] {
            let lines = d.round(now).await.unwrap();
            assert!(lines.iter().any(|l| l.starts_with(&format!("restore of group {} failed", G1.0))), "{lines:?}");
            assert!(!lock(&d.mover.cluster.asked).is_empty(), "the round went on to plan");
            lock(&d.mover.cluster.asked).clear();
        }
        assert_eq!(d.restored, 0);
    }

    /// The new engine's helper's part: group 1's chain merged up to its
    /// newest snapshot, under group 3's name, in every store, with group 1's
    /// side part there. A repeat keeps the index even after group 1 wrote
    /// another snapshot; an object of other contents is an alarm.
    #[tokio::test(flavor = "multi_thread")]
    async fn store_base_regroups_the_newest_chain_into_every_store() {
        let d = std::env::temp_dir().join(format!("plinth-restore-base-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let data = d.to_string_lossy().to_string();
        crate::files::reset_tmp(&data).await.unwrap();
        let (home, backup) = (Arc::new(MemStore::new(DcId(1))), Arc::new(MemStore::new(DcId(2))));
        let stores = vec![home.clone(), backup.clone()];
        let mut st = plinth_state::State::<plinth_kvtest::Kv>::new(G1, DcId(1), &plinth_core::config::Tune::default());
        let whole = |st: &mut plinth_state::State<plinth_kvtest::Kv>| {
            st.snapshot_begin().unwrap();
            let mut out = Vec::new();
            while let Some(chunk) = st.snapshot_next(1 << 20) {
                out.extend_from_slice(&chunk);
            }
            out
        };
        let (base4, delta5) = (whole(&mut st), whole(&mut st));
        let key = |g, kind, i| object_key(g, kind, LogIndex(i));
        home.insert(&key(G1, Kind::Base, 4), base4.clone());
        home.insert(&key(G1, Kind::Snap, 5), delta5.clone());
        home.insert(&side_key(G1, LogIndex(5), plinth_core::LogTime(77)), b"side".to_vec());
        assert_eq!(store_base(&stores, &data, G1, G3, None).await, Ok(LogIndex(5)));
        let mut merged = Vec::new();
        plinth_state::snapfile::merge(&mut &base4[..], &mut [&mut &delta5[..] as &mut dyn std::io::Read], &mut merged).unwrap();
        let mut want = Vec::new();
        plinth_state::snapfile::regroup(&mut &merged[..], G3, &mut want).unwrap();
        for s in [&home, &backup] {
            assert_eq!(s.get(&key(G3, Kind::Base, 5)), Some(want.clone()));
            assert_eq!(s.get(&side_key(G3, LogIndex(5), plinth_core::LogTime(77))), Some(b"side".to_vec()));
        }
        home.insert(&key(G1, Kind::Snap, 6), whole(&mut st));
        assert_eq!(store_base(&stores, &data, G1, G3, None).await, Ok(LogIndex(5)), "the stored base fixes the index");
        backup.insert(&key(dc1(4), Kind::Base, 6), b"other".to_vec());
        assert!(store_base(&stores, &data, G1, dc1(4), None).await.unwrap_err().contains("ALARM"));
        assert!(store_base(&stores, &data, dc1(9), dc1(10), None).await.unwrap_err().contains("nothing to restore from"));
        // A claim replacing group 3's deletes its base and side part first.
        assert_eq!(store_base(&stores, &data, G1, dc1(6), Some(G3)).await, Ok(LogIndex(6)));
        for s in [&home, &backup] {
            assert!(s.keys().iter().all(|k| !k.starts_with(&object_prefix(G3, Kind::Base)) && !k.starts_with(&object_prefix(G3, Kind::Sec))), "{:?}", s.keys());
            assert!(s.get(&key(dc1(6), Kind::Base, 6)).is_some());
        }
        assert_eq!(std::fs::read_dir(d.join(crate::files::TMP_DIR)).unwrap().count(), 0);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// A restore past its fence whose new group's engine is gone waits for
    /// it with a clear alarm, and goes on once it is back.
    #[tokio::test]
    async fn a_restore_whose_new_engine_died_after_the_fence_raises_an_alarm() {
        let (m, mut v) = cluster().await;
        let start = Admin::RestoreGroup { group: G3, from: G1, index: LogIndex(40) };
        lock(&m.cluster.refuse).push(start.clone());
        assert!(restore(&m, &v, G1, NodeId(1), 99).await.is_err());
        assert_eq!(members(&m, G1).await.and_then(|g| g.restored), Some(G3), "fenced");
        lock(&m.cluster.refuse).clear();
        v.helpers.remove(&NodeId(3));
        let e = restore(&m, &v, G1, NodeId(1), 100).await.unwrap_err();
        assert_eq!(
            e,
            format!(
                "ALARM: restore of group {} as group {} is stuck: engine 3 has its base and is gone since the fence; \
                 bring engine 3 back, or move the restore to another engine (docs/DESIGN.md, \"Restore\")",
                G1.0, G3.0
            )
        );
        assert!(m.cluster.steps().is_empty(), "nothing asked of the gone engine");
        assert_eq!(record(&m, G1).await.map(|r| r.node), Some(NodeId(3)), "never moved by itself");
        v.helpers.insert(NodeId(3), "h3:1".into());
        assert!(restore(&m, &v, G1, NodeId(1), 101).await.unwrap().starts_with(&format!("ALARM: group {} ", G1.0)));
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
        let cfg = crate::config::PlannerConfig { voters: plinth_core::config::Voters::ONE, restore_after_ms: 10, ..Default::default() };
        let mut d = crate::planner::Driver::new(m, rx, NodeId(2), cfg);
        d.clock = || 0;
        d.wait_on_takeover = false;
        d.round(1_000).await.unwrap();
        let lines = d.round(1_010).await.unwrap();
        assert_eq!(lines.iter().filter(|l| l.starts_with("ALARM")).count(), 2, "{lines:?}");
        assert_eq!(lock(&d.mover.cluster.bases).clone(), vec![(NodeId(3), G1, dc1(6)), (NodeId(2), dc1(5), dc1(7))]);
        assert_eq!((map_of(&d.mover, 1).await.0, map_of(&d.mover, 4).await.0), (dc1(6), dc1(7)));
        assert_eq!(record(&d.mover, dc1(5)).await.map(|r| (r.to, r.index)), Some((dc1(7), Some(LogIndex(60)))));
    }

    /// A claim that stored a base but stopped before its fence (the voter
    /// came back) is not resumed from that old base when the group is due
    /// again later: a new claim takes the newest snapshot, the old base is
    /// deleted from S3 and the old new group's id released. One that stored
    /// nothing is renewed.
    #[tokio::test]
    async fn a_claim_stopped_before_its_fence_is_redone_from_the_newest_snapshot() {
        let (m, v) = cluster().await;
        let old = RestoreRecord { to: G3, node: NodeId(3), voter: NodeId(1), at_ms: 5, index: Some(LogIndex(30)), done: false, replaces: None };
        m.map.put(&m.keys.restore_key(G1), &restore_value(&old)).await.unwrap();
        m.map.put(&m.keys.group_key(G3), &group_value(&RESERVED)).await.unwrap();
        lock(&m.cluster.leader).insert(dc1(4), NodeId(3));
        assert!(restore(&m, &v, G1, NodeId(1), 99).await.unwrap().contains(&format!("as group {} on engine 3 from its snapshot at 40", dc1(4).0)));
        assert_eq!(lock(&m.cluster.bases).clone(), vec![(NodeId(3), G1, dc1(4))]);
        assert_eq!(lock(&m.cluster.replaced).clone(), vec![G3], "the old base is deleted from S3");
        assert_eq!(members(&m, G3).await, None, "and its id released");
        assert_eq!(record(&m, G1).await.map(|r| (r.at_ms, r.replaces)), Some((99, Some(G3))));
        // Nothing stored yet: the same claim, renewed.
        let (mut m, v) = cluster().await;
        m.cluster.snapshots.clear();
        assert!(restore(&m, &v, G1, NodeId(1), 99).await.is_err());
        m.cluster.snapshots.insert(G1, LogIndex(40));
        // Its voter field is renewed too (the record may predate a change).
        let mut rec = record(&m, G1).await.unwrap();
        rec.voter = NodeId(9);
        m.map.put(&m.keys.restore_key(G1), &restore_value(&rec)).await.unwrap();
        assert!(restore(&m, &v, G1, NodeId(1), 200).await.is_ok());
        assert_eq!(record(&m, G1).await.map(|r| (r.to, r.at_ms, r.voter)), Some((G3, 200, NodeId(1))));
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
        let e = restore(&m, &foreign, G1, NodeId(1), 99).await.unwrap_err();
        assert!(e.contains(&format!("group {} is not in DC 1's range", GroupId::in_dc(DcId(2), 1).unwrap().0)), "{e}");
        let mut full = v.clone();
        full.groups.insert(GroupId::in_dc(DcId(1), GroupId::IN_DC_MAX).unwrap(), one);
        let e = restore(&m, &full, G1, NodeId(1), 99).await.unwrap_err();
        assert!(e.contains(&format!("DC 1's group ids are exhausted: group {} is not restored", G1.0)), "{e}");
        assert_eq!(record(&m, G1).await, None, "nothing claimed");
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
        }
        let deadline = Instant::now() + Duration::from_secs(1);
        let made = crate::planner::create_groups(&m2, &v2, 3, plinth_core::config::Voters::ONE, deadline).await.unwrap();
        assert!(made.iter().all(|g| g.is_in(DcId(2))), "DC 2 created {made:?}");
        restore(&m1, &v1, G1, NodeId(1), 99).await.unwrap();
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
}
