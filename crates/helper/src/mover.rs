//! Vshard moves between groups of one DC.
//!
//! The vshard's entry in the map (its own key `<root>map/<v>`, changed
//! only by a compare-and-swap of that key's value) is the only commit
//! point. Before the first step the mover writes an intent (`<root>moves/v<v>`), so a new
//! mover can resolve a crashed one by reading the map:
//! - still `(A, e)`: abort with the swap `(A, e) -> (A, e+1)`;
//! - `(B, e+1)`: finish (B activates, and once B has `v` for good A releases);
//! - `(A, e+1)`: the abort committed; finish the cleanup.
//!
//! Exactly one swap from `(A, e)` can succeed, so `v` is never active in two
//! groups, whatever old movers do later.

use crate::cluster::{self, Cluster};
use crate::coord::{Coord, CoordError};
use crate::files::export_key;
use crate::restore::{self, Has, NOT_HELD};
use plinth_directory::keys::{intent_value, map_value, parse_map_value, EtcdKeys, GroupMembers, MoveIntent, MAP_TXN_OPS, unit_name};
use std::collections::BTreeMap;
use plinth_core::control::Admin;
use plinth_core::{DcId, GroupId, MapEpoch, MoveUnit, VShardId};
use std::time::Duration;
use tokio::time::Instant;

/// Where the vshard of a move is whose target was lost and restored.
enum Restored {
    /// The restored target serves it.
    Served,
    /// The source has it, frozen.
    GoesBack,
    /// Neither has it.
    Gone,
}

/// How an engine refuses `Freeze` of a vshard it released.
const LET_GO: &str = "unknown vshard";

/// How an engine refuses `Freeze` of an `Inactive` import.
const IMPORTED: &str = "cannot be frozen";

/// How an engine refuses `Release` of a vshard that is not frozen (e.g. an
/// `Inactive` import in a restored source group).
const NOT_FROZEN: &str = "only a frozen vshard is released";

/// Identifies a recorded vshard move intent (`from`, `to`, `epoch`), which
/// stays unchanged when `object` is filled in during `prepare`.
pub(crate) type OwnedMove = (GroupId, GroupId, u64);

/// How a move ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The vshard now belongs to the target group at this epoch.
    Moved(MapEpoch),
    /// The move was aborted; the source keeps it at this epoch.
    Aborted(MapEpoch),
}

/// Moves vshards between groups of one DC.
pub struct Mover<C, K> {
    /// The DC's engines.
    pub cluster: C,
    /// The DC's etcd.
    pub map: K,
    /// Its keys.
    pub keys: EtcdKeys,
    /// This DC (a released vshard's keys stay homed here).
    pub dc: DcId,
    /// Longest wait for one step.
    pub step_timeout: Duration,
}

/// Etcd's record of `g`, with its text. An error if `g` has no voters by it: no
/// step for it would ever be done, nor undone. Asked before a command names `g`
/// anywhere. (The cluster's view may be behind.)
pub(crate) async fn record_of<K: Coord>(map: &K, keys: &EtcdKeys, g: GroupId) -> Result<(String, GroupMembers), String> {
    let key = keys.group_key(g);
    let text = map.get(&key).await.map_err(|e| e.to_string())?;
    let text = text.ok_or_else(|| format!("group {} does not exist", g.0))?;
    let (_, members) = keys.parse_group(&key, &text).ok_or_else(|| format!("the record of group {} is unreadable: {text:?}", g.0))?;
    match members.restored {
        Some(to) => Err(format!("group {} was lost and goes on as group {}: name that one", g.0, to.0)),
        None if members.voters.is_empty() => Err(format!("group {} has no voters yet: it is being restored", g.0)),
        None => Ok((text, members)),
    }
}

/// Pause between tries of [`raise_map`].
const RAISE_PAUSE: Duration = Duration::from_secs(1);

/// An engine holds `newer` map entries at higher epochs than etcd's map said:
/// etcd was put back from a copy of before those moves (docs/DESIGN.md, "An
/// older etcd"). An entry is swapped in etcd before an engine hears of it, so
/// the higher epoch is what etcd had: it gets it again, unless it has it by now,
/// or a higher one. What an operator wrote and nobody can read stays. Tried
/// until etcd answers.
pub async fn raise_map<K: Coord>(map: &K, keys: &EtcdKeys, newer: &[(VShardId, GroupId, MapEpoch)]) {
    let mut raised = 0;
    for (v, g, epoch) in newer {
        let key = keys.map_key(*v);
        loop {
            let done = async {
                let held = map.get(&key).await?;
                match held.as_deref().map(parse_map_value) {
                    Some(None) => return Ok(Some(false)),
                    Some(Some((_, e))) if e >= *epoch => return Ok(Some(false)),
                    _ => {}
                }
                // Lost a race: look again.
                let won = map.cas(&key, held.as_deref(), &map_value(*g, *epoch)).await?;
                Ok::<_, CoordError>(won.then_some(true))
            };
            match done.await {
                Ok(Some(written)) => {
                    raised += usize::from(written);
                    break;
                }
                Ok(None) => {}
                Err(_) => tokio::time::sleep(RAISE_PAUSE).await,
            }
        }
    }
    if raised > 0 {
        eprintln!("plinth-helper: ALARM: etcd's map was older than the engine's, as if put back from a copy: {raised} entries written again (docs/DESIGN.md, \"An older etcd\")");
    }
}

impl<C: Cluster, K: Coord> Mover<C, K> {
    fn deadline(&self) -> Instant {
        Instant::now() + self.step_timeout
    }

    /// The whole map: one prefix read. A vshard entry that does not parse
    /// is an error: it cannot be assigned over, and guessing it is free
    /// could serve the vshard twice. Keys that name no vshard are skipped.
    pub async fn read_table(&self) -> Result<BTreeMap<VShardId, (GroupId, MapEpoch)>, String> {
        let entries = self.map.get_prefix(self.keys.map_prefix()).await.map_err(|e| e.to_string())?;
        let mut table = BTreeMap::new();
        for (key, text) in &entries {
            let Some(v) = self.keys.parse_map_key(key) else { continue };
            let entry = parse_map_value(text).ok_or_else(|| format!("map entry of vshard {} is unreadable: {text:?}", v.0))?;
            table.insert(v, entry);
        }
        Ok(table)
    }

    /// `v`'s entry, `None` if unassigned; an error if it does not parse.
    pub(crate) async fn read_map(&self, v: VShardId) -> Result<Option<(GroupId, MapEpoch)>, String> {
        match self.map.get(&self.keys.map_key(v)).await.map_err(|e| e.to_string())? {
            None => Ok(None),
            Some(text) => parse_map_value(&text).map(Some).ok_or_else(|| format!("map entry of vshard {} is unreadable: {text:?}", v.0)),
        }
    }

    /// [`record_of`] this mover's DC.
    pub(crate) async fn record_of(&self, g: GroupId) -> Result<(String, GroupMembers), String> {
        record_of(&self.map, &self.keys, g).await
    }

    /// Set `v`'s entry to `new` if it is `old` now: one compare-and-swap of
    /// `v`'s key, so moves of other vshards never conflict with it.
    /// `Ok(false)`: `v` is not `old` (nothing written); an error leaves the
    /// result unknown.
    pub(crate) async fn swap(&self, v: VShardId, old: (GroupId, MapEpoch), new: (GroupId, MapEpoch)) -> Result<bool, String> {
        let (old, new) = (map_value(old.0, old.1), map_value(new.0, new.1));
        self.map.cas(&self.keys.map_key(v), Some(&old), &new).await.map_err(|e| e.to_string())
    }

    /// First owner of unassigned vshards: each gets `(g, 1)`, created in
    /// transactions of at most [`MAP_TXN_OPS`] keys, then `g` activates
    /// each. Safe to repeat; a vshard owned otherwise refuses them all
    /// before any write. A transaction that loses a race (a key created
    /// since the read) writes nothing and the read is done again; keys
    /// created by earlier transactions stay, as a repeat would write them.
    pub async fn assign(&self, vs: &[VShardId], g: GroupId) -> Result<(), String> {
        self.record_of(g).await?;
        let mine = (g, MapEpoch(1));
        loop {
            let table = self.read_table().await?;
            let mut missing = Vec::new();
            for &v in vs {
                match table.get(&v) {
                    None => missing.push((self.keys.map_key(v), map_value(g, MapEpoch(1)))),
                    Some(e) if *e == mine => {}
                    Some(_) => return Err(format!("vshard {} is already assigned", v.0)),
                }
            }
            let mut lost = false;
            for chunk in missing.chunks(MAP_TXN_OPS) {
                if !self.map.create_all(chunk).await.map_err(|e| e.to_string())? {
                    lost = true;
                    break;
                }
            }
            if !lost {
                break;
            }
        }
        // First activations are independent once all map entries exist.
        // Keep a small window so the leader can group them in one round.
        // Finish the window even on error. Repeating assign is idempotent.
        let activate = |v: VShardId| async move {
            let cmd = Admin::Activate { group: g, unit: MoveUnit::VShard(v), epoch: 1 };
            cluster::step(&self.cluster, g, &cmd, self.deadline()).await.map_err(|e| format!("vshard {}: {e}", v.0))
        };
        let mut windows = vs.chunks_exact(4);
        for w in &mut windows {
            let (a, b, c, d) = tokio::join!(activate(w[0]), activate(w[1]), activate(w[2]), activate(w[3]));
            a.and(b).and(c).and(d)?;
        }
        for &v in windows.remainder() {
            activate(v).await?;
        }
        Ok(())
    }

    /// Move `v` to group `to`. Any failure before the commit point aborts.
    pub async fn move_vshard(&self, v: VShardId, to: GroupId) -> Result<Outcome, String> {
        self.move_vshard_tracked(v, to).await.map_err(|(e, _)| e)
    }

    /// Like [`move_vshard`], also returning the intent id in an error only when
    /// this call created `moves/<v>` and left it unresolved.
    pub(crate) async fn move_vshard_tracked(&self, v: VShardId, to: GroupId) -> Result<Outcome, (String, Option<OwnedMove>)> {
        let unit = MoveUnit::VShard(v);
        let (from, e) = self.read_map(v).await.map_err(|e| (e, None))?.ok_or_else(|| (format!("vshard {} is not assigned", v.0), None))?;
        if from == to {
            return Err((format!("vshard {} is already in group {}", v.0, to.0), None));
        }
        // The new group exists only once its restore is recorded.
        if self.cluster.restored_as(from) == self.cluster.restored_as(to) {
            return Err((format!("group {} is being restored: its vshards go to group {}", from.0, self.cluster.restored_as(from).0), None));
        }
        self.record_of(from).await.map_err(|e| (e, None))?;
        self.record_of(to).await.map_err(|e| (e, None))?;
        let mut intent = MoveIntent { unit, from, to, epoch: e.0, dcs: None, dir: String::new(), object: None };
        let ikey = self.keys.move_key(unit);
        let created = self.map.cas(&ikey, None, &intent_value(&intent)).await.map_err(|e| (e.to_string(), None))?;
        if !created {
            return Err((format!("a move of vshard {} is already recorded; run recover first", v.0), None));
        }
        let res = match self.prepare(&mut intent).await {
            Ok(()) => self.commit(&intent).await,
            Err(why) => {
                eprintln!("admin: move of vshard {} failed before commit ({why}); aborting", v.0);
                self.resolve(&intent).await
            }
        };
        res.map_err(|e| (e, Some((intent.from, intent.to, intent.epoch))))
    }

    /// Steps 1-3, live (item 38): copy the vshard while it is served (the
    /// base, imported inactive), freeze, then copy only what changed since
    /// the base (the delta). `v` is offline only for the freeze, the delta
    /// and its import, not for the bulk copy.
    async fn prepare(&self, intent: &mut MoveIntent) -> Result<(), String> {
        let unit = intent.unit;
        let (from, to) = (intent.from, intent.to);
        // Every step of this move carries its epoch: a late step of
        // an older move is refused by the engine.
        let epoch = intent.epoch + 1;
        let key = export_key(to, unit, epoch);
        let export = |base| Admin::ExportLive { group: from, unit, epoch, base };
        let base = cluster::export(&self.cluster, from, &export(None), &format!("{key}b"), self.deadline()).await?;
        cluster::step(&self.cluster, to, &Admin::Import { group: to, unit, object: base.clone() }, self.deadline()).await?;
        // From the freeze to the swap nobody serves the vshard: not begun with
        // an etcd that is away, or that does not have the move's record any
        // more (an older copy was put back) and so would never end it.
        let before = intent_value(intent);
        intent.object = Some(base.clone());
        let written = self.map.cas(&self.keys.move_key(unit), Some(before.as_str()), &intent_value(intent)).await;
        if !written.map_err(|e| format!("etcd did not take the move's record: {e}"))? {
            return Err("the move's record is gone or was changed".into());
        }
        cluster::step(&self.cluster, from, &Admin::Freeze { group: from, unit, epoch }, self.deadline()).await?;
        // Refused if `from`'s leader changed since the base or held it past
        // its bound: the move then aborts, nothing is lost.
        let delta = cluster::export(&self.cluster, from, &export(Some(base)), &format!("{key}d"), self.deadline()).await?;
        cluster::step(&self.cluster, to, &Admin::ImportDelta { group: to, unit, object: delta, epoch }, self.deadline()).await
    }

    /// Step 4 (the swap) and step 5.
    async fn commit(&self, intent: &MoveIntent) -> Result<Outcome, String> {
        let MoveUnit::VShard(v) = intent.unit else { return Err("not a vshard move".into()) };
        let old = (intent.from, MapEpoch(intent.epoch));
        let new = (intent.to, MapEpoch(intent.epoch + 1));
        match self.swap(v, old, new).await {
            // Swapped, or lost the race: either way the map now decides.
            Ok(_) => self.resolve(intent).await,
            // Unknown whether the swap applied: leave the intent for recover.
            Err(e) => Err(format!("map swap of vshard {} has an unknown result ({e}); run recover", v.0)),
        }
    }

    /// Serve the vshard of a committed move, which started from epoch `began`,
    /// in the group its target was restored as, if the last copy had got all
    /// of it with that move. If not, the source has it, until it lets the
    /// vshard go. After that what the new group has is all there is.
    async fn serve_restored(&self, at: (GroupId, VShardId, MapEpoch), began: u64, source: GroupId) -> Result<Restored, String> {
        let nodes = self.cluster.voters(at.0);
        let unit = MoveUnit::VShard(at.1);
        let came = cluster::came(&self.cluster, &nodes, at.0, unit, began, self.deadline()).await?;
        if came && restore::serve(&self.cluster, &nodes, at, self.deadline()).await? == Has::Served {
            return Ok(Restored::Served);
        }
        // The source froze it for the move already: this only asks. A restored
        // source holding an older `Inactive` import has no usable copy either.
        let freeze = Admin::Freeze { group: source, unit, epoch: at.2 .0 };
        if cluster::ask(&self.cluster, &self.cluster.voters(source), &freeze, &[LET_GO, IMPORTED], self.deadline()).await?.is_none() {
            return Ok(Restored::GoesBack);
        }
        match restore::serve(&self.cluster, &nodes, at, self.deadline()).await? {
            Has::Served => Ok(Restored::Served),
            Has::Nothing => Ok(Restored::Gone),
            Has::Base => restore::activate(&self.cluster, &nodes, at, self.deadline()).await.map(|()| Restored::Served),
        }
    }

    /// `group` serves the vshard of a committed move at `epoch`. The source,
    /// which has it frozen, lets it go once that group cannot lose it with one
    /// engine; until then the move stays recorded and is tried again.
    async fn hand_over(&self, intent: &MoveIntent, group: GroupId, epoch: MapEpoch) -> Result<Outcome, String> {
        let (from, unit) = (intent.from, intent.unit);
        cluster::kept(&self.cluster, group, unit, epoch.0, self.deadline()).await?;
        let source = self.restored_as(from).await?;
        let release = Admin::Release { group: source, unit, home: self.dc, epoch: epoch.0 };
        if source == from {
            cluster::step(&self.cluster, from, &release, self.deadline()).await?;
        } else if cluster::ask(&self.cluster, &self.cluster.voters(source), &release, &[NOT_FROZEN], self.deadline()).await?.is_some()
            && cluster::drop_import(&self.cluster, source, unit, epoch.0, self.deadline()).await? != cluster::Dropped::Done
        {
            cluster::step(&self.cluster, from, &Admin::Release { group: from, unit, home: self.dc, epoch: epoch.0 }, self.deadline()).await?;
        }
        Ok(Outcome::Moved(epoch))
    }

    /// Finish or abort a recorded move according to the map. Idempotent.
    pub async fn resolve(&self, intent: &MoveIntent) -> Result<Outcome, String> {
        let MoveUnit::VShard(v) = intent.unit else { return Err("not a vshard move".into()) };
        let unit = intent.unit;
        let (from, to, e) = (intent.from, intent.to, intent.epoch);
        let next = MapEpoch(e + 1);
        let mut now = self.read_map(v).await?;
        if now == Some((from, MapEpoch(e))) {
            let won = self.swap(v, (from, MapEpoch(e)), (from, next)).await.map_err(|err| format!("abort swap of vshard {}: {err}", v.0))?;
            now = if won { Some((from, next)) } else { self.read_map(v).await? };
        }
        // The groups that are `from` and `to` now. The target was lost with
        // the move committed to it: the group it is restored as takes its
        // place at the next epoch, as `restore::take_vshards` does (which may
        // be over: the swap of a slow mover comes at any time). An old copy it
        // has is frozen first (`cluster::came`): nothing may be written to it.
        let (source, heir) = (self.restored_as(from).await?, self.restored_as(to).await?);
        if heir != to && now == Some((to, next)) {
            cluster::came(&self.cluster, &self.cluster.voters(heir), heir, unit, e, self.deadline()).await?;
            let later = (heir, MapEpoch(next.0 + 1));
            now = if self.swap(v, (to, next), later).await? { Some(later) } else { self.read_map(v).await? };
        }
        let outcome = match now {
            Some((g, ep)) if g == to && ep == next => {
                cluster::step(&self.cluster, to, &Admin::Activate { group: to, unit, epoch: next.0 }, self.deadline()).await?;
                self.hand_over(intent, to, next).await?
            }
            // Undone; if by a restore of a group of it, maybe at a later epoch.
            Some((g, ep)) if (g == from && ep == next) || (g == source && ep >= next && (source != from || heir != to)) => {
                self.undone(intent, source, heir, ep).await?
            }
            // Its target was.
            Some((g, ep)) if g == heir && heir != to => {
                match self.serve_restored((g, v, ep), e, source).await? {
                    Restored::Served => self.hand_over(intent, g, ep).await?,
                    Restored::GoesBack => {
                        let back = MapEpoch(ep.0 + 1);
                        if !self.swap(v, (g, ep), (source, back)).await? {
                            return Err(format!("vshard {} changed while its move was resolved", v.0));
                        }
                        self.undone(intent, source, heir, back).await?
                    }
                    Restored::Gone => return Err(self.in_no_group(intent).await),
                }
            }
            other => {
                // A group between the two ends of a chain of restores: that one
                // gives its vshards to the next while it is restored, and has
                // to know of the move then (`restore::take_vshards`).
                if let Some((g, _)) = other {
                    let next = self.restored_as(g).await?;
                    if next != g && (next == heir || next == source) {
                        return Err(format!("vshard {} is in group {}, which is being restored as group {}: its move goes on after that", v.0, g.0, next.0));
                    }
                }
                // The map moved on past this intent: a later move already
                // decided the vshard's fate; the intent is only stale.
                let _ = forget_intent(&self.map, &self.keys, unit, e).await;
                return Err(format!("intent for vshard {} (epoch {e}) is stale, map is {other:?}; removed", v.0));
            }
        };
        forget_intent(&self.map, &self.keys, unit, e).await.map_err(|e| e.to_string())?;
        Ok(outcome)
    }

    /// The group that is `g` now. The cluster's view may be behind the map
    /// just read, which names the groups restored since: etcd's group records
    /// tell the rest.
    async fn restored_as(&self, g: GroupId) -> Result<GroupId, String> {
        let known = self.cluster.restored_as(g);
        Ok(self.restores_of(known).await?.last().copied().unwrap_or(known))
    }

    /// `g` and the groups it was restored as since, one after the other, by etcd's
    /// records: each has a higher id ([`EtcdKeys::parse_group`]). An error if one
    /// of them cannot be read.
    pub(crate) async fn restores_of(&self, g: GroupId) -> Result<Vec<GroupId>, String> {
        let (mut chain, mut last) = (vec![g], g);
        loop {
            let key = self.keys.group_key(last);
            let record = self.map.get(&key).await.map_err(|e| e.to_string())?;
            let Some(text) = record else { return Ok(chain) };
            let (_, members) = self.keys.parse_group(&key, &text).ok_or_else(|| format!("{key} is unreadable: {text:?}"))?;
            let Some(to) = members.restored else { return Ok(chain) };
            chain.push(to);
            last = to;
        }
    }

    /// `source`, the move's or the group restored from it, serves the vshard of
    /// an undone move again, at `epoch`, and the target, `heir` now, drops what
    /// it has. A restored source may never have had it.
    async fn undone(&self, intent: &MoveIntent, source: GroupId, heir: GroupId, epoch: MapEpoch) -> Result<Outcome, String> {
        let unit = intent.unit;
        let unfreeze = Admin::Unfreeze { group: source, unit, epoch: epoch.0 };
        let lost = cluster::ask(&self.cluster, &self.cluster.voters(source), &unfreeze, &[NOT_HELD], self.deadline()).await?.is_some();
        // An older copy there may be the last one, or the only sure one: it goes
        // like that of any restored group (`Driver::settle_strays`).
        cluster::drop_import(&self.cluster, heir, unit, epoch.0, self.deadline()).await?;
        if lost {
            return Err(self.in_no_group(intent).await);
        }
        Ok(Outcome::Aborted(epoch))
    }

    /// The move ends without a group that has the vshard.
    async fn in_no_group(&self, intent: &MoveIntent) -> String {
        let _ = forget_intent(&self.map, &self.keys, intent.unit, intent.epoch).await;
        let key = export_key(intent.to, intent.unit, intent.epoch + 1);
        let objects = match &intent.object {
            Some(base) => format!("as {} (and any delta under prefix {key}d-)", base.key),
            None => format!("under prefixes {key}b- and {key}d-"),
        };
        format!(
            "ALARM: {} is in no group: neither {} nor {} has it, one was restored from an older copy; what was moved is in S3 {objects}; left unserved",
            unit_name(intent.unit), intent.from.0, intent.to.0
        )
    }

    /// Resolve every recorded vshard move (after a mover crash).
    pub async fn recover(&self) -> Vec<(MoveUnit, Result<Outcome, String>)> {
        let entries = match self.map.get_prefix(self.keys.moves_prefix()).await {
            Ok(e) => e,
            Err(e) => return vec![(MoveUnit::VShard(VShardId(0)), Err(e.to_string()))],
        };
        let mut out = Vec::new();
        for (k, val) in entries {
            match self.keys.parse_intent(&k, &val) {
                Some(i) if matches!(i.unit, MoveUnit::VShard(_)) && i.dcs.is_none() => {
                    let r = self.resolve(&i).await;
                    out.push((i.unit, r));
                }
                // Home moves are resolved by `homemove::recover`.
                Some(_) => {}
                None => eprintln!("admin: unreadable move intent {k}"),
            }
        }
        out
    }
}

/// Remove the intent of `unit`'s move from `epoch` only while it is still
/// that move's: a late mover (an expired planner lock, an operator
/// `recover-moves` beside a running mover) never removes the intent of a
/// newer move, which a crash would then leave unresolved. The value may or
/// may not name the export yet, so the epoch decides; a move's epoch is
/// unique, since an intent is only created where none is.
pub(crate) async fn forget_intent<K: Coord>(coord: &K, keys: &EtcdKeys, unit: MoveUnit, epoch: u64) -> Result<(), CoordError> {
    let key = keys.move_key(unit);
    let Some(value) = coord.get(&key).await? else { return Ok(()) };
    if keys.parse_intent(&key, &value).is_some_and(|i| i.epoch == epoch) {
        // False only if it changed since the read: then it is not ours.
        coord.delete_if(&key, &value).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::fake::FakeCluster;
    use crate::coord::MemCoord;
    use crate::store::lock;
    use plinth_core::cmd::ObjectRef;
    use plinth_core::NodeId;
    use plinth_directory::keys::group_value;
    use std::sync::Arc;

    /// Etcd's map gets the higher epochs that an engine holds, once etcd answers,
    /// and keeps what is as new, newer, or unreadable.
    #[tokio::test(start_paused = true)]
    async fn an_older_map_in_etcd_is_raised_to_the_engines() {
        let (map, keys) = (Arc::new(MemCoord::new()), EtcdKeys::default());
        let at = |v, g, e| (VShardId(v), GroupId(g), MapEpoch(e));
        let held = [(0, map_value(GroupId(1), MapEpoch(3))), (2, map_value(GroupId(3), MapEpoch(4))), (3, map_value(GroupId(3), MapEpoch(5))), (4, "typed".into())];
        for (v, value) in &held {
            map.seed(&keys.map_key(VShardId(*v)), value);
        }
        map.set_down(true);
        let raise = tokio::spawn({
            let (map, keys) = (map.clone(), keys.clone());
            async move { raise_map(&map, &keys, &[0, 1, 2, 3, 4].map(|v| at(v, 2, 4))).await }
        });
        tokio::time::sleep(RAISE_PAUSE * 3).await;
        map.set_down(false);
        map.fail_next_cas(1);
        raise.await.unwrap();
        let ours = map_value(GroupId(2), MapEpoch(4));
        for (v, value) in [(0, &ours), (1, &ours), (2, &held[1].1), (3, &held[2].1), (4, &held[3].1)] {
            assert_eq!(map.get(&keys.map_key(VShardId(v))).await.unwrap().as_ref(), Some(value), "vshard {v}");
        }
    }

    const V: VShardId = VShardId(7);
    const U: MoveUnit = MoveUnit::VShard(V);
    const A: GroupId = GroupId(1);
    const B: GroupId = GroupId(2);

    fn mover() -> Mover<FakeCluster, MemCoord> {
        let mut c = FakeCluster::default();
        c.voters.insert(A, vec![NodeId(1), NodeId(2)]);
        c.voters.insert(B, vec![NodeId(3), NodeId(4)]);
        lock(&c.leader).insert(A, NodeId(2));
        lock(&c.leader).insert(B, NodeId(3));
        let m = Mover { cluster: c, map: MemCoord::new(), keys: EtcdKeys::default(), dc: DcId(1), step_timeout: Duration::ZERO };
        record_groups(&m);
        m
    }

    /// Etcd's records of the groups the fake cluster has.
    fn record_groups(m: &Mover<FakeCluster, MemCoord>) {
        for (g, voters) in &m.cluster.voters {
            let members = GroupMembers { voters: voters.clone(), learners: vec![], restored: m.cluster.restored.get(g).copied() };
            m.map.seed(&m.keys.group_key(*g), &group_value(&members));
        }
    }

    async fn map_of(m: &Mover<FakeCluster, MemCoord>) -> Option<(GroupId, MapEpoch)> {
        m.read_map(V).await.unwrap()
    }

    /// Write `v`'s entry `(g, e)` into the map as a test setup.
    async fn put_entry(m: &Mover<FakeCluster, MemCoord>, v: VShardId, g: u64, e: u64) {
        m.map.put(&m.keys.map_key(v), &map_value(GroupId(g), MapEpoch(e))).await.unwrap();
    }

    fn entry(g: GroupId, e: u64) -> Option<(GroupId, MapEpoch)> {
        Some((g, MapEpoch(e)))
    }

    /// A voter of both groups does not answer, though its helper is registered
    /// still. The vshard is frozen for the moment that its move takes.
    #[tokio::test(start_paused = true)]
    async fn a_silent_voter_does_not_keep_a_moving_vshard_frozen() {
        let mut m = mover();
        m.step_timeout = Duration::from_secs(60);
        m.assign(&[V], A).await.unwrap();
        m.cluster.silent.push(NodeId(1));
        m.cluster.voters.insert(B, vec![NodeId(1), NodeId(3), NodeId(4)]);
        let began = Instant::now();
        assert_eq!(m.move_vshard(V, B).await, Ok(Outcome::Moved(MapEpoch(2))));
        assert!(began.elapsed() < Duration::from_secs(5), "{:?}", began.elapsed());
    }

    /// The leader that exported the base is the one that died: no other has
    /// that base, so the move is undone at once.
    #[tokio::test(start_paused = true)]
    async fn a_vshard_whose_leader_dies_while_it_is_frozen_goes_back_at_once() {
        let mut m = mover();
        m.step_timeout = Duration::from_secs(60);
        m.assign(&[V], A).await.unwrap();
        m.cluster.silent.push(NodeId(1));
        let base = cluster::fake::export_object(&format!("{}b", export_key(B, U, 2)));
        let delta = Admin::ExportLive { group: A, unit: U, epoch: 2, base: Some(base) };
        m.cluster.says.push((delta, "this leader holds no open base of that unit".into()));
        let began = Instant::now();
        assert_eq!(m.move_vshard(V, B).await, Ok(Outcome::Aborted(MapEpoch(2))));
        assert!(began.elapsed() < Duration::from_secs(5), "{:?}", began.elapsed());
        assert_eq!(map_of(&m).await, entry(A, 2));
    }

    #[tokio::test]
    async fn assign_then_repeat() {
        let m = mover();
        m.assign(&[V], A).await.unwrap();
        assert_eq!(map_of(&m).await, entry(A, 1));
        assert_eq!(m.map.get(&m.keys.map_key(V)).await.unwrap().as_deref(), Some("1:1"));
        m.assign(&[V], A).await.unwrap();
        assert_eq!(m.cluster.steps(), vec![Admin::Activate { group: A, unit: U, epoch: 1 }; 2]);
        assert!(m.assign(&[V], B).await.is_err());
    }

    /// Bootstrap of the whole map: one key per vshard, created in
    /// transactions within etcd's ops-per-transaction limit.
    #[tokio::test]
    async fn assign_writes_the_whole_map_in_chunks_within_the_txn_limit() {
        let m = mover();
        let vs: Vec<VShardId> = (0..plinth_core::VSHARDS as u16).map(VShardId).collect();
        m.assign(&vs, A).await.unwrap();
        let sizes = m.map.create_all_sizes();
        assert_eq!(sizes.len(), plinth_core::VSHARDS as usize / MAP_TXN_OPS);
        assert!(sizes.iter().all(|n| *n == MAP_TXN_OPS));
        let table = m.read_table().await.unwrap();
        assert_eq!(table.len(), vs.len());
        assert!(table.values().all(|e| *e == (A, MapEpoch(1))));
        assert_eq!(m.cluster.steps().len(), vs.len(), "one activation each");
        // Repeated: nothing written, activated again.
        m.assign(&vs[..10], A).await.unwrap();
        assert_eq!(m.map.create_all_sizes().len(), sizes.len());
    }

    #[tokio::test]
    async fn failed_assignment_finishes_its_window_and_can_be_repeated() {
        let mut m = mover();
        let vs: Vec<_> = (0..7).map(VShardId).collect();
        let cmd = |v| Admin::Activate { group: A, unit: MoveUnit::VShard(v), epoch: 1 };
        m.cluster.says.push((cmd(vs[1]), "invalid assignment".into()));
        assert!(m.assign(&vs, A).await.unwrap_err().contains("vshard 1"));
        let done = m.cluster.steps();
        assert!(done.contains(&cmd(vs[3])) && !done.contains(&cmd(vs[4])));
        m.cluster.says.clear();
        m.assign(&vs, A).await.unwrap();
        for v in vs {
            assert_eq!(m.read_map(v).await.unwrap(), entry(A, 1));
            assert!(m.cluster.steps().contains(&cmd(v)));
        }
    }

    #[tokio::test]
    async fn assign_refusals_and_races() {
        let m = mover();
        m.assign(&[VShardId(3)], B).await.unwrap();
        // One vshard owned by another group refuses the whole batch, unwritten.
        assert!(m.assign(&[VShardId(5_000), VShardId(3)], A).await.unwrap_err().contains("vshard 3"));
        assert_eq!(m.read_map(VShardId(5_000)).await.unwrap(), None);
        // A key created by a parallel assigner of the same group: read
        // again, the rest is written.
        m.map.race_next_cas(&m.keys.map_key(VShardId(6_001)), "1:1");
        m.assign(&[VShardId(6_000), VShardId(6_001)], A).await.unwrap();
        assert_eq!(m.read_map(VShardId(6_000)).await.unwrap(), entry(A, 1));
        // Created by another group meanwhile: refused after the read again.
        m.map.race_next_cas(&m.keys.map_key(VShardId(7_000)), "2:1");
        assert!(m.assign(&[VShardId(7_000)], A).await.unwrap_err().contains("vshard 7000"));
        assert_eq!(m.read_map(VShardId(7_000)).await.unwrap(), entry(B, 1));
        // An unreadable entry refuses (no guess that it is free).
        m.map.put(&m.keys.map_key(VShardId(8_000)), "garbage").await.unwrap();
        assert!(m.assign(&[VShardId(8_000)], A).await.unwrap_err().contains("unreadable"));
        assert!(m.assign(&[VShardId(8_001)], A).await.unwrap_err().contains("unreadable"), "whole-map read refuses");
        // Keys under the prefix that name no vshard are not entries.
        m.map.delete(&m.keys.map_key(VShardId(8_000))).await.unwrap();
        m.map.put("/plinth/map/x", "1:1").await.unwrap();
        m.assign(&[VShardId(8_001)], A).await.unwrap();
    }

    #[tokio::test]
    async fn a_swap_writes_only_its_own_key() {
        let m = mover();
        put_entry(&m, V, 1, 5).await;
        put_entry(&m, VShardId(8), 1, 1).await;
        assert_eq!(m.swap(V, (A, MapEpoch(5)), (B, MapEpoch(6))).await, Ok(true));
        assert_eq!(map_of(&m).await, entry(B, 6));
        assert_eq!(m.read_map(VShardId(8)).await.unwrap(), entry(A, 1), "other vshards untouched");
        // Not the expected entry: nothing written.
        assert_eq!(m.swap(V, (A, MapEpoch(5)), (A, MapEpoch(6))).await, Ok(false));
        assert_eq!(m.swap(VShardId(9), (A, MapEpoch(1)), (B, MapEpoch(2))).await, Ok(false), "absent");
        assert_eq!(m.read_map(VShardId(9)).await.unwrap(), None);
        assert_eq!(map_of(&m).await, entry(B, 6));
    }

    /// Two movers decide the same move at once (a mover committing while a
    /// recovering one aborts its intent): exactly one swap from `(A, 5)`
    /// wins and both follow the winner.
    #[tokio::test]
    async fn two_movers_racing_on_one_vshard_follow_the_winning_swap() {
        // The recovering mover's abort lands just before the commit swap.
        let m = mover();
        put_entry(&m, V, 1, 5).await;
        let mut intent = MoveIntent { unit: U, from: A, to: B, epoch: 5, dcs: None, dir: String::new(), object: None };
        m.map.put(&m.keys.move_key(U), &intent_value(&intent)).await.unwrap();
        m.prepare(&mut intent).await.unwrap();
        m.map.race_next_cas(&m.keys.map_key(V), "1:6");
        assert_eq!(m.commit(&intent).await, Ok(Outcome::Aborted(MapEpoch(6))));
        assert_eq!(map_of(&m).await, entry(A, 6));
        assert!(!m.cluster.steps().iter().any(|s| matches!(s, Admin::Activate { .. })), "B never activates");
        // The committing mover's swap lands just before the abort swap.
        let m = mover();
        put_entry(&m, V, 1, 5).await;
        let intent = MoveIntent { unit: U, from: A, to: B, epoch: 5, dcs: None, dir: String::new(), object: None };
        m.map.put(&m.keys.move_key(U), &intent_value(&intent)).await.unwrap();
        m.map.race_next_cas(&m.keys.map_key(V), "2:6");
        assert_eq!(m.resolve(&intent).await, Ok(Outcome::Moved(MapEpoch(6))));
        assert_eq!(map_of(&m).await, entry(B, 6));
        assert!(!m.cluster.steps().iter().any(|s| matches!(s, Admin::Unfreeze { .. })), "A never unfreezes");
    }

    /// Two movers on different vshards never conflict: each swap is its own key.
    #[tokio::test]
    async fn movers_of_different_vshards_do_not_conflict() {
        let m = mover();
        put_entry(&m, V, 1, 5).await;
        put_entry(&m, VShardId(8), 1, 3).await;
        // Another mover's swap of vshard 8 lands just before ours.
        m.map.race_next_cas(&m.keys.map_key(VShardId(8)), "2:4");
        assert_eq!(m.swap(V, (A, MapEpoch(5)), (B, MapEpoch(6))).await, Ok(true));
        assert_eq!(m.read_map(VShardId(8)).await.unwrap(), entry(B, 4));
    }

    #[tokio::test]
    async fn successful_move() {
        let m = mover();
        put_entry(&m, V, 1, 5).await;
        assert_eq!(m.move_vshard(V, B).await, Ok(Outcome::Moved(MapEpoch(6))));
        assert_eq!(map_of(&m).await, entry(B, 6));
        // Item 38: the base is copied before the freeze; only the delta after.
        let base = crate::cluster::fake::export_object("move/2/v7/6b");
        let delta = crate::cluster::fake::export_object("move/2/v7/6d");
        assert_eq!(
            m.cluster.steps(),
            vec![
                Admin::ExportLive { group: A, unit: U, epoch: 6, base: None },
                Admin::Import { group: B, unit: U, object: base.clone() },
                Admin::Freeze { group: A, unit: U, epoch: 6 },
                Admin::ExportLive { group: A, unit: U, epoch: 6, base: Some(base) },
                Admin::ImportDelta { group: B, unit: U, object: delta, epoch: 6 },
                Admin::Activate { group: B, unit: U, epoch: 6 },
                kept(B, 6),
                Admin::Release { group: A, unit: U, home: DcId(1), epoch: 6 },
            ]
        );
        assert_eq!(m.map.get(&m.keys.move_key(U)).await.unwrap(), None, "intent removed");
    }

    #[tokio::test]
    async fn failed_import_aborts_and_unfreezes() {
        let m = mover();
        put_entry(&m, V, 1, 5).await;
        lock(&m.cluster.refuse).push(Admin::Import { group: B, unit: U, object: crate::cluster::fake::export_object("move/2/v7/6b") });
        assert_eq!(m.move_vshard(V, B).await, Ok(Outcome::Aborted(MapEpoch(6))));
        assert_eq!(map_of(&m).await, entry(A, 6));
        let steps = m.cluster.steps();
        assert_eq!(steps[1], Admin::Unfreeze { group: A, unit: U, epoch: 6 });
        assert_eq!(steps[2], Admin::DropImport { group: B, unit: U, epoch: 6 });
    }

    /// Item 38: a delta the source refuses (its leader changed since the
    /// base, or the hold ran out) aborts the move: unfrozen, import dropped.
    #[tokio::test]
    async fn a_refused_delta_aborts_and_unfreezes() {
        let m = mover();
        put_entry(&m, V, 1, 5).await;
        let base = crate::cluster::fake::export_object("move/2/v7/6b");
        lock(&m.cluster.refuse).push(Admin::ExportLive { group: A, unit: U, epoch: 6, base: Some(base) });
        assert_eq!(m.move_vshard(V, B).await, Ok(Outcome::Aborted(MapEpoch(6))));
        assert_eq!(map_of(&m).await, entry(A, 6));
        let steps = m.cluster.steps();
        let tail = &steps[steps.len() - 2..];
        assert_eq!(tail, [Admin::Unfreeze { group: A, unit: U, epoch: 6 }, Admin::DropImport { group: B, unit: U, epoch: 6 }]);
        assert!(!steps.iter().any(|s| matches!(s, Admin::ImportDelta { .. } | Admin::Activate { .. })));
    }

    #[tokio::test]
    async fn refusals_before_any_step() {
        let m = mover();
        assert!(m.move_vshard(V, B).await.is_err(), "unassigned");
        put_entry(&m, V, 1, 5).await;
        assert!(m.move_vshard(V, A).await.is_err(), "same group");
        m.map.put(&m.keys.move_key(U), "from=1;to=2;epoch=5").await.unwrap();
        assert!(m.move_vshard(V, B).await.unwrap_err().contains("recover"));
        m.map.delete(&m.keys.move_key(U)).await.unwrap();
        m.map.put(&m.keys.map_key(V), "garbage").await.unwrap();
        assert!(m.move_vshard(V, B).await.unwrap_err().contains("unreadable"));
        assert!(m.cluster.steps().is_empty());
    }

    /// A group that does not exist, that was lost, whose restore did not start
    /// it yet, or whose record is damaged: neither command names it anywhere, so the right one can
    /// follow.
    #[tokio::test]
    async fn a_group_that_cannot_serve_is_refused_before_anything_is_written() {
        let lost = GroupMembers { voters: vec![], learners: vec![], restored: Some(GroupId(100)) };
        let claimed = GroupMembers { restored: None, ..lost.clone() };
        let records = [(None, "does not exist"), (Some(group_value(&lost)), "goes on as group 100"), (Some(group_value(&claimed)), "has no voters"), (Some("garbage".into()), "unreadable")];
        for (record, why) in records {
            let m = mover();
            if let Some(text) = record {
                m.map.put(&m.keys.group_key(GroupId(99)), &text).await.unwrap();
            }
            let e = m.assign(&[V], GroupId(99)).await.unwrap_err();
            assert!(e.contains(why), "{e}");
            assert_eq!(map_of(&m).await, None);
            m.assign(&[V], A).await.unwrap();
            let e = m.move_vshard(V, GroupId(99)).await.unwrap_err();
            assert!(e.contains(why), "{e}");
            assert_eq!(m.map.get(&m.keys.move_key(U)).await.unwrap(), None);
            assert_eq!(m.move_vshard(V, B).await, Ok(Outcome::Moved(MapEpoch(2))));
            // Nor is a vshard moved from there.
            put_entry(&m, V, 99, 1).await;
            assert!(m.move_vshard(V, B).await.unwrap_err().contains(why));
            assert_eq!(m.map.get(&m.keys.move_key(U)).await.unwrap(), None);
        }
    }

    /// A move went on to the freeze though its last write to etcd had failed.
    /// Nobody served the vshard while etcd was away, and nobody ever did if an
    /// older copy without the move's record was put back then.
    #[tokio::test]
    async fn no_vshard_is_frozen_without_an_etcd_that_knows_its_move() {
        let frozen = |m: &Mover<FakeCluster, MemCoord>| m.cluster.steps().iter().any(|s| matches!(s, Admin::Freeze { .. }));
        let m = mover();
        put_entry(&m, V, 1, 5).await;
        // The record is made; the next write fails.
        m.map.fail_cas_after(1);
        assert_eq!(m.move_vshard(V, B).await, Ok(Outcome::Aborted(MapEpoch(6))));
        assert!(!frozen(&m), "{:?}", m.cluster.steps());

        let m = mover();
        put_entry(&m, V, 1, 5).await;
        let mut intent = MoveIntent { unit: U, from: A, to: B, epoch: 5, dcs: None, dir: String::new(), object: None };
        assert!(m.prepare(&mut intent).await.unwrap_err().contains("record"), "etcd has none");
        assert!(!frozen(&m), "{:?}", m.cluster.steps());
    }

    #[tokio::test]
    async fn unknown_swap_result_leaves_the_intent() {
        let m = mover();
        put_entry(&m, V, 1, 5).await;
        let mut intent = MoveIntent { unit: U, from: A, to: B, epoch: 5, dcs: None, dir: String::new(), object: None };
        m.map.put(&m.keys.move_key(U), &intent_value(&intent)).await.unwrap();
        m.prepare(&mut intent).await.unwrap();
        // The map swap fails with an error: its result is unknown.
        m.map.fail_next_cas(1);
        assert!(m.commit(&intent).await.unwrap_err().contains("recover"));
        assert!(m.map.get(&m.keys.move_key(U)).await.unwrap().is_some());
        // Recovery then aborts (map still (A,5)).
        let r = m.recover().await;
        assert_eq!(r, vec![(U, Ok(Outcome::Aborted(MapEpoch(6))))]);
    }

    async fn crashed_at(m: &Mover<FakeCluster, MemCoord>, (g, e): (u64, u64)) {
        put_entry(m, V, g, e).await;
        m.map.put(&m.keys.move_key(U), "from=1;to=2;epoch=5").await.unwrap();
    }

    #[tokio::test]
    async fn recover_crash_before_swap_aborts() {
        let m = mover();
        crashed_at(&m, (1, 5)).await;
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Aborted(MapEpoch(6))))]);
        assert_eq!(map_of(&m).await, entry(A, 6));
        assert_eq!(m.cluster.steps(), vec![Admin::Unfreeze { group: A, unit: U, epoch: 6 }, Admin::DropImport { group: B, unit: U, epoch: 6 }]);
    }

    #[tokio::test]
    async fn recover_crash_after_swap_finishes() {
        let m = mover();
        crashed_at(&m, (2, 6)).await;
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Moved(MapEpoch(6))))]);
        assert_eq!(m.cluster.steps(), vec![Admin::Activate { group: B, unit: U, epoch: 6 }, kept(B, 6), release(A, 6)]);
        assert!(m.recover().await.is_empty(), "intent gone");
    }

    /// Recovery reads only the crashed move's own key: other vshards'
    /// entries, even unreadable ones, do not matter.
    #[tokio::test]
    async fn recover_resolves_from_the_vshards_own_key() {
        let m = mover();
        put_entry(&m, VShardId(8), 1, 1).await;
        m.map.put(&m.keys.map_key(VShardId(9)), "garbage").await.unwrap();
        crashed_at(&m, (2, 6)).await;
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Moved(MapEpoch(6))))]);
        assert_eq!(m.read_map(VShardId(8)).await.unwrap(), entry(A, 1));
        // An unreadable entry of the vshard itself: left for the operator.
        let m = mover();
        m.map.put(&m.keys.map_key(V), "garbage").await.unwrap();
        m.map.put(&m.keys.move_key(U), "from=1;to=2;epoch=5").await.unwrap();
        assert!(m.recover().await[0].1.as_ref().unwrap_err().contains("unreadable"));
        assert!(m.map.get(&m.keys.move_key(U)).await.unwrap().is_some(), "intent kept");
        assert!(m.cluster.steps().is_empty());
    }

    /// A move whose source was restored meanwhile (as group `C`) ends as the
    /// map says, its steps sent to the new group.
    #[tokio::test]
    async fn a_move_ends_after_its_source_was_restored() {
        // Not committed: the new group serves the vshard, from the epoch the
        // restore gave it (before or after the mover's own swap back).
        for epoch in [6, 7] {
            let m = restored(A);
            crashed_at(&m, (C.0, epoch)).await;
            assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Aborted(MapEpoch(epoch))))]);
            assert_eq!(m.cluster.steps(), vec![unfreeze(C, epoch), Admin::DropImport { group: B, unit: U, epoch }]);
        }
        // Committed: the new group releases its copy.
        let m = restored(A);
        crashed_at(&m, (2, 6)).await;
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Moved(MapEpoch(6))))]);
        assert_eq!(m.cluster.steps(), vec![Admin::Activate { group: B, unit: U, epoch: 6 }, kept(B, 6), release(C, 6)]);
    }

    /// The source was restored from a copy without the vshard, just now or
    /// before the move began: it cannot serve it again. The move ends, and
    /// says so.
    #[tokio::test]
    async fn a_move_from_a_group_that_lost_the_vshard_ends() {
        const NONE: &str = "Invalid(\"unfreeze to epoch 7 needs a frozen or active unit at a lower epoch; found None\")";
        for (mut m, source, epoch) in [(restored(A), C, 7), (mover(), A, 6)] {
            m.cluster.says.push((unfreeze(source, epoch), NONE.into()));
            crashed_at(&m, (source.0, epoch)).await;
            let why = m.recover().await.remove(0).1.unwrap_err();
            assert!(why.starts_with("ALARM") && why.contains(&format!("{}b", export_key(B, U, 6))), "{why}");
            assert_eq!(m.cluster.steps(), vec![Admin::DropImport { group: B, unit: U, epoch }]);
            assert_eq!(map_of(&m).await, Some((source, MapEpoch(epoch))));
            assert_eq!(m.map.get(&m.keys.move_key(U)).await.unwrap(), None);
        }
    }

    /// The target's engines were lost before the move was committed. The
    /// source serves the vshard, and the move ends without the target: its
    /// record would keep the vshard, and its group, from moving for ever. While
    /// one voter of the target is there, it has to answer.
    #[tokio::test]
    async fn an_undone_move_does_not_wait_for_a_target_that_is_gone() {
        for (gone, ends) in [(vec![NodeId(3), NodeId(4)], true), (vec![NodeId(3)], false)] {
            let mut m = mover();
            m.cluster.gone = gone;
            crashed_at(&m, (1, 6)).await;
            let ended = m.recover().await.remove(0).1;
            assert_eq!(ended.is_ok(), ends, "{ended:?}");
            assert_eq!(m.cluster.steps(), vec![unfreeze(A, 6)], "served first");
            assert_eq!(m.map.get(&m.keys.move_key(U)).await.unwrap().is_none(), ends);
        }
    }

    #[tokio::test]
    async fn a_move_ends_after_its_target_was_restored() {
        // Not committed: the import goes from the new group.
        let m = restored(B);
        crashed_at(&m, (1, 6)).await;
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Aborted(MapEpoch(6))))]);
        assert_eq!(m.cluster.steps(), vec![unfreeze(A, 6), Admin::DropImport { group: C, unit: U, epoch: 6 }]);
        // Committed, to the lost group: the new one takes the vshard over
        // (its state holds the import), then the source releases it.
        let mut m = restored(B);
        m.cluster.says.extend([came(), (unfreeze(C, 7), "a frozen or active unit at a lower epoch; found Some((Inactive, 5))".into())]);
        crashed_at(&m, (2, 6)).await;
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Moved(MapEpoch(7))))]);
        assert_eq!(map_of(&m).await, Some((C, MapEpoch(7))));
        assert_eq!(m.cluster.steps(), vec![Admin::Activate { group: C, unit: U, epoch: 7 }, kept(C, 7), release(A, 7)]);
        assert_eq!(m.map.get(&m.keys.move_key(U)).await.unwrap(), None);
    }

    /// The target serves the vshard, and could still lose it with its one
    /// engine: the source keeps its copy and the move its record, until the
    /// target has the vshard for good.
    #[tokio::test]
    async fn the_source_keeps_the_vshard_until_the_target_cannot_lose_it() {
        let m = mover();
        put_entry(&m, V, 1, 5).await;
        lock(&m.cluster.refuse).push(kept(B, 6));
        let why = m.move_vshard(V, B).await.unwrap_err();
        assert!(why.contains("group 2 has v7 and could still lose it"), "{why}");
        assert_eq!(map_of(&m).await, entry(B, 6), "it is served there");
        assert!(!m.cluster.steps().iter().any(|s| matches!(s, Admin::Release { .. })));
        assert!(m.map.get(&m.keys.move_key(U)).await.unwrap().is_some());
        lock(&m.cluster.refuse).clear();
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Moved(MapEpoch(6))))]);
        assert_eq!(m.cluster.steps().last(), Some(&release(A, 6)));
    }

    /// The target was restored from before the move, and from before it gave
    /// the vshard away once: what it has is old. The source, which has all of
    /// it, serves it again, and the move ends. The old copy is the planner's to
    /// see to: it goes once the source has the vshard for good.
    #[tokio::test]
    async fn a_restored_target_with_an_older_copy_gives_the_vshard_back() {
        let mut m = restored(B);
        m.cluster.says.push((Admin::DropImport { group: C, unit: U, epoch: 8 }, "Invalid(\"only an inactive import is dropped\")".into()));
        crashed_at(&m, (2, 6)).await;
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Aborted(MapEpoch(8))))]);
        assert_eq!(map_of(&m).await, entry(A, 8));
        let freeze = |group, epoch| Admin::Freeze { group, unit: U, epoch };
        let ask = Admin::FreezeStray { group: C, unit: U, epoch: 5 };
        // Asked before the map named it, and for the answer after.
        assert_eq!(m.cluster.steps(), vec![ask.clone(), ask, freeze(A, 7), unfreeze(A, 8)]);
        assert_eq!(m.map.get(&m.keys.move_key(U)).await.unwrap(), None);
    }

    /// What a restored target has of the vshard may be old: the map names it
    /// only once it was asked, which freezes an old copy. Named before, it would
    /// take writes into that until then, and they would go with it.
    #[tokio::test]
    async fn the_map_does_not_name_a_restored_target_that_may_serve_an_old_copy() {
        let m = restored(B);
        let ask = Admin::FreezeStray { group: C, unit: U, epoch: 5 };
        lock(&m.cluster.refuse).push(ask);
        crashed_at(&m, (2, 6)).await;
        assert!(m.recover().await[0].1.is_err());
        assert_eq!(map_of(&m).await, entry(B, 6));
        lock(&m.cluster.refuse).clear();
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Aborted(MapEpoch(8))))]);
    }

    /// The target was restored from an older copy once, and still has the
    /// vshard as it was before it gave it away: it takes no import. The move
    /// ends all the same, and the source serves the vshard. The old copy is the
    /// planner's to see to.
    #[tokio::test]
    async fn a_move_to_a_group_that_still_has_an_older_copy_ends() {
        let mut m = mover();
        put_entry(&m, V, 1, 5).await;
        let import = Admin::Import { group: B, unit: U, object: crate::cluster::fake::export_object("move/2/v7/6b") };
        m.cluster.says.push((import, "Invalid(\"vshard already present\")".into()));
        m.cluster.says.push((Admin::DropImport { group: B, unit: U, epoch: 6 }, "Invalid(\"only an inactive import is dropped\")".into()));
        assert_eq!(m.move_vshard(V, B).await, Ok(Outcome::Aborted(MapEpoch(6))));
        assert_eq!(map_of(&m).await, entry(A, 6));
        assert_eq!(m.map.get(&m.keys.move_key(U)).await.unwrap(), None, "the vshard can move again");
        assert_eq!(m.cluster.steps(), vec![Admin::ExportLive { group: A, unit: U, epoch: 6, base: None }, unfreeze(A, 6)]);
    }

    /// As above, and the source, restored since from before it got the vshard,
    /// has nothing: the old copy may be the last one. The move ends with the
    /// alarm, and nothing takes that copy away.
    #[tokio::test]
    async fn an_older_copy_stays_when_the_source_has_nothing() {
        for (mut m, to) in [(restored(A), B), (restored(B), C)] {
            let source = m.cluster.restored_as(A);
            m.cluster.says.push((unfreeze(source, 6), "Invalid(\"unfreeze to epoch 6 needs a frozen or active unit at a lower epoch; found None\")".into()));
            m.cluster.says.push((Admin::DropImport { group: to, unit: U, epoch: 6 }, "Invalid(\"only an inactive import is dropped\")".into()));
            crashed_at(&m, (source.0, 6)).await;
            let why = m.recover().await.remove(0).1.unwrap_err();
            assert!(why.starts_with("ALARM"), "{why}");
            assert_eq!(m.cluster.steps(), vec![]);
            assert_eq!(m.map.get(&m.keys.move_key(U)).await.unwrap(), None);
        }
    }

    /// From the lost group to the one restored from it: no move, the restore
    /// takes the vshard over. Nor back to the lost one.
    #[tokio::test]
    async fn a_lost_group_and_its_restored_one_are_no_two_groups() {
        let m = restored(A);
        for (from, to) in [(A, C), (C, A)] {
            put_entry(&m, V, from.0, 5).await;
            let why = m.move_vshard(V, to).await.unwrap_err();
            assert!(why.contains("is being restored"), "{why}");
        }
        assert_eq!((m.map.get(&m.keys.move_key(U)).await.unwrap(), m.cluster.steps()), (None, vec![]));
    }

    /// The restored target never got the import: the source serves the
    /// vshard again, also when the mover stops after the swap back.
    #[tokio::test]
    async fn a_move_to_a_lost_group_without_its_import_goes_back() {
        let asks = Admin::Freeze { group: A, unit: U, epoch: 7 };
        let mut m = restored(B);
        m.cluster.says.push(never_came());
        lock(&m.cluster.refuse).push(unfreeze(A, 8));
        crashed_at(&m, (2, 6)).await;
        assert!(m.recover().await[0].1.is_err());
        assert_eq!(map_of(&m).await, Some((A, MapEpoch(8))));
        assert!(m.map.get(&m.keys.move_key(U)).await.unwrap().is_some(), "intent kept");
        lock(&m.cluster.refuse).clear();
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Aborted(MapEpoch(8))))]);
        assert_eq!(m.cluster.steps(), vec![asks.clone(), unfreeze(A, 8), Admin::DropImport { group: C, unit: U, epoch: 8 }]);
        assert_eq!(m.map.get(&m.keys.move_key(U)).await.unwrap(), None);
        // The source let it go: nobody has it. The move ends, and says so.
        let mut m = restored(B);
        m.cluster.says.extend([never_came(), (unfreeze(C, 7), "unfreeze needs a frozen or active unit at a lower epoch; found None".into())]);
        m.cluster.says.push((asks, "Invalid(\"unknown vshard\")".into()));
        crashed_at(&m, (2, 6)).await;
        let why = m.recover().await.remove(0).1.unwrap_err();
        assert!(why.starts_with("ALARM") && why.contains(&format!("{}b", export_key(B, U, 6))), "{why}");
        assert_eq!((m.cluster.steps(), map_of(&m).await), (vec![], Some((C, MapEpoch(7)))));
        assert_eq!(m.map.get(&m.keys.move_key(U)).await.unwrap(), None);
    }

    /// The target's last copy got the base of a live move and not its delta:
    /// the source, which has all of it, serves the vshard again, if it did not
    /// let it go yet.
    #[tokio::test]
    async fn a_move_to_a_lost_group_without_its_delta_goes_back() {
        let mut m = restored(B);
        let asks = Admin::Freeze { group: A, unit: U, epoch: 7 };
        m.cluster.says.extend([came(), (unfreeze(C, 7), "Invalid(\"unfreeze found an import without its delta\")".into())]);
        crashed_at(&m, (2, 6)).await;
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Aborted(MapEpoch(8))))]);
        assert_eq!(map_of(&m).await, Some((A, MapEpoch(8))));
        assert_eq!(m.cluster.steps(), vec![asks.clone(), unfreeze(A, 8), Admin::DropImport { group: C, unit: U, epoch: 8 }]);
        // The source let it go: the base is all there is.
        let mut m = restored(B);
        m.cluster.says.extend([came(), (unfreeze(C, 7), "Invalid(\"unfreeze found an import without its delta\")".into())]);
        m.cluster.says.push((asks, "Invalid(\"unknown vshard\")".into()));
        crashed_at(&m, (2, 6)).await;
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Moved(MapEpoch(7))))]);
        assert_eq!(m.cluster.steps(), vec![Admin::Activate { group: C, unit: U, epoch: 7 }, kept(C, 7), release(A, 7)]);
    }

    /// A mover whose view of the cluster is behind (its helper just started,
    /// or knows only the first of two restores) keeps the move of a lost
    /// target: it ends once the view shows the group that has the vshard.
    #[tokio::test]
    async fn a_move_to_a_lost_group_waits_for_a_view_that_is_behind() {
        let first = GroupId(4);
        for known in [None, Some(first)] {
            let mut m = mover();
            for (old, new) in [(B, first), (first, C)] {
                let lost = GroupMembers { voters: vec![], learners: vec![], restored: Some(new) };
                m.map.put(&m.keys.group_key(old), &group_value(&lost)).await.unwrap();
            }
            m.cluster.voters.clear();
            m.cluster.restored.extend(known.map(|g| (B, g)));
            crashed_at(&m, (C.0, 8)).await;
            assert!(m.recover().await[0].1.is_err());
            assert!(m.map.get(&m.keys.move_key(U)).await.unwrap().is_some(), "kept; known {known:?}");
            assert_eq!((m.cluster.steps(), map_of(&m).await), (vec![], entry(C, 8)));
            m.cluster = restored(B).cluster;
            m.cluster.says.push(came());
            assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Moved(MapEpoch(8))))]);
            assert_eq!(m.cluster.steps(), vec![unfreeze(C, 8), kept(C, 8), release(A, 8)]);
        }
    }

    /// The target was restored as another group, and that one is being restored
    /// in turn: the map still names it, though its record has the third already.
    /// That restore needs to know of the move when it gives the vshard on.
    #[tokio::test]
    async fn a_move_is_kept_while_a_group_between_two_restores_has_the_vshard() {
        let between = GroupId(4);
        for lost in [A, B] {
            let mut m = mover();
            for (old, new) in [(lost, between), (between, C)] {
                let gone = GroupMembers { voters: vec![], learners: vec![], restored: Some(new) };
                m.map.put(&m.keys.group_key(old), &group_value(&gone)).await.unwrap();
                m.cluster.restored.insert(old, C);
            }
            crashed_at(&m, (between.0, 7)).await;
            let ended = m.recover().await.remove(0).1;
            assert!(ended.as_ref().is_err_and(|e| e.contains("being restored as group 5")), "{ended:?}");
            assert!(m.map.get(&m.keys.move_key(U)).await.unwrap().is_some(), "the move was forgotten");
            assert_eq!((m.cluster.steps(), map_of(&m).await), (vec![], entry(between, 7)));
        }
    }

    /// The record of the lost target says that it goes on as itself: written by
    /// hand, and wrong. The move is kept, and its key is named.
    #[test]
    fn a_move_to_a_group_restored_as_itself_ends_with_an_error() {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let run = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
            run.block_on(async {
                let m = mover();
                let circle = GroupMembers { voters: vec![], learners: vec![], restored: Some(B) };
                m.map.put(&m.keys.group_key(B), &group_value(&circle)).await.unwrap();
                crashed_at(&m, (B.0, 6)).await;
                tx.send((m.recover().await.remove(0).1, m.keys.group_key(B))).unwrap();
            });
        });
        let (ended, key) = rx.recv_timeout(Duration::from_secs(5)).expect("it goes round and round");
        assert!(ended.as_ref().is_err_and(|e| e.contains(&key)), "{ended:?}");
    }

    /// Only the steps that end a move reach a restored group: a move does
    /// not go on with it, and `Activate` of a vshard would make an empty one
    /// where the import is missing (of a key it is refused there).
    #[tokio::test]
    async fn only_steps_that_end_a_move_follow_a_restored_group() {
        let m = restored(B);
        let object = ObjectRef { key: "k".into(), len: 1, crc: 1 };
        let key = MoveUnit::Key(plinth_core::Key::new(0, 42));
        let activate = |unit| Admin::Activate { group: B, unit, epoch: 6 };
        for step in [activate(U), activate(key), Admin::ImportDelta { group: B, unit: U, object: object.clone(), epoch: 6 }, Admin::Import { group: B, unit: U, object }] {
            assert!(cluster::step(&m.cluster, B, &step, m.deadline()).await.is_err(), "{step:?}");
        }
        cluster::step(&m.cluster, B, &unfreeze(B, 6), m.deadline()).await.unwrap();
        assert_eq!(m.cluster.steps(), vec![unfreeze(C, 6)]);
    }

    const C: GroupId = GroupId(5);

    /// `mover` with group `old` restored as `C`.
    fn restored(old: GroupId) -> Mover<FakeCluster, MemCoord> {
        let mut m = mover();
        m.cluster.restored.insert(old, C);
        m.cluster.voters.insert(old, vec![]);
        m.cluster.voters.insert(C, vec![NodeId(5)]);
        lock(&m.cluster.leader).insert(C, NodeId(5));
        m
    }

    fn unfreeze(group: GroupId, epoch: u64) -> Admin {
        Admin::Unfreeze { group, unit: U, epoch }
    }

    fn kept(group: GroupId, epoch: u64) -> Admin {
        Admin::Kept { group, unit: U, epoch }
    }

    /// `C`, asked for what the move from epoch 5 brought: it has that.
    fn came() -> (Admin, String) {
        (Admin::FreezeStray { group: C, unit: U, epoch: 5 }, "Invalid(\"stale freeze: the unit has the move's epoch already\")".into())
    }

    /// It has nothing.
    fn never_came() -> (Admin, String) {
        (Admin::FreezeStray { group: C, unit: U, epoch: 5 }, "Invalid(\"unknown vshard\")".into())
    }

    fn release(group: GroupId, epoch: u64) -> Admin {
        Admin::Release { group, unit: U, home: DcId(1), epoch }
    }

    #[tokio::test]
    async fn recover_crash_after_abort_swap_unfreezes() {
        let m = mover();
        crashed_at(&m, (1, 6)).await;
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Aborted(MapEpoch(6))))]);
        assert_eq!(map_of(&m).await, entry(A, 6), "no second swap");
    }

    #[tokio::test]
    async fn recover_stale_intent_is_removed_without_steps() {
        let m = mover();
        crashed_at(&m, (C.0, 9)).await;
        let r = m.recover().await;
        assert!(r[0].1.is_err());
        assert!(m.cluster.steps().is_empty());
        assert_eq!(m.map.get(&m.keys.move_key(U)).await.unwrap(), None);
    }

    /// A late resolve of a finished move (epoch 5) must not remove
    /// the intent of the newer move that started from its result (epoch 6).
    #[tokio::test]
    async fn a_late_resolve_keeps_a_newer_moves_intent() {
        let m = mover();
        put_entry(&m, V, 2, 6).await;
        let newer = MoveIntent { unit: U, from: B, to: A, epoch: 6, dcs: None, dir: String::new(), object: None };
        m.map.put(&m.keys.move_key(U), &intent_value(&newer)).await.unwrap();
        let late = MoveIntent { unit: U, from: A, to: B, epoch: 5, dcs: None, dir: String::new(), object: None };
        // The map is (B, 6): the late mover finishes its own move again
        // (idempotent steps), then removes only its own intent.
        assert_eq!(m.resolve(&late).await, Ok(Outcome::Moved(MapEpoch(6))));
        assert_eq!(m.map.get(&m.keys.move_key(U)).await.unwrap(), Some(intent_value(&newer)), "the newer intent stays");
        // Stale branch: the map moved past both.
        put_entry(&m, V, 1, 9).await;
        assert!(m.resolve(&late).await.is_err());
        assert_eq!(m.map.get(&m.keys.move_key(U)).await.unwrap(), Some(intent_value(&newer)), "still kept");
        // Its own intent, with or without the export named, goes.
        assert!(m.resolve(&newer).await.is_err(), "stale too");
        assert_eq!(m.map.get(&m.keys.move_key(U)).await.unwrap(), None);
    }

    #[tokio::test]
    async fn forget_intent_removes_only_the_moves_own_epoch() {
        let m = mover();
        forget_intent(&m.map, &m.keys, U, 5).await.unwrap();
        let mut i = MoveIntent { unit: U, from: A, to: B, epoch: 5, dcs: None, dir: String::new(), object: None };
        i.object = Some(crate::cluster::fake::export_object("move/2/v7/6"));
        m.map.put(&m.keys.move_key(U), &intent_value(&i)).await.unwrap();
        forget_intent(&m.map, &m.keys, U, 4).await.unwrap();
        assert!(m.map.get(&m.keys.move_key(U)).await.unwrap().is_some(), "another epoch stays");
        m.map.put(&m.keys.move_key(U), "garbage").await.unwrap();
        forget_intent(&m.map, &m.keys, U, 5).await.unwrap();
        assert!(m.map.get(&m.keys.move_key(U)).await.unwrap().is_some(), "an unreadable value stays");
        m.map.put(&m.keys.move_key(U), &intent_value(&i)).await.unwrap();
        forget_intent(&m.map, &m.keys, U, 5).await.unwrap();
        assert_eq!(m.map.get(&m.keys.move_key(U)).await.unwrap(), None);
    }

    #[tokio::test]
    async fn recover_keeps_intent_when_a_step_fails() {
        let m = mover();
        crashed_at(&m, (2, 6)).await;
        lock(&m.cluster.refuse).push(Admin::Activate { group: B, unit: U, epoch: 6 });
        assert!(m.recover().await[0].1.is_err());
        assert!(m.map.get(&m.keys.move_key(U)).await.unwrap().is_some(), "retry later");
        lock(&m.cluster.refuse).clear();
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Moved(MapEpoch(6))))]);
    }

    #[tokio::test]
    async fn recover_ignores_home_moves_and_reports_etcd_errors() {
        let m = mover();
        m.map.put("/plinth/moves/u5", "from=1;to=2;epoch=3;fromdc=1;todc=2;dir=app").await.unwrap();
        assert!(m.recover().await.is_empty());
        m.map.set_down(true);
        assert!(m.recover().await[0].1.is_err());
    }

    /// `Mover::in_no_group` must name the actual S3 key/prefixes (`Core::upload_key`
    /// appends `-{len}-{crc}`), never the non-existent bare `{key}b` / `{key}d`.
    #[tokio::test]
    async fn in_no_group_alarm_names_actual_s3_key_and_prefixes() {
        const NONE: &str = "Invalid(\"unfreeze to epoch 6 needs a frozen or active unit at a lower epoch; found None\")";
        let prefix = export_key(B, U, 6);
        let uploaded = format!("{prefix}b-4096-123456");

        // Intent carries the uploaded base key (the normal case after `prepare`
        // records `intent.object` before `Freeze`).
        let mut m = mover();
        m.cluster.says.push((unfreeze(A, 6), NONE.into()));
        put_entry(&m, V, A.0, 6).await;
        let intent = MoveIntent {
            unit: U,
            from: A,
            to: B,
            epoch: 5,
            dcs: None,
            dir: String::new(),
            object: Some(ObjectRef { key: uploaded.clone(), len: 4096, crc: 123456 }),
        };
        m.map.put(&m.keys.move_key(U), &intent_value(&intent)).await.unwrap();
        let why = m.recover().await.remove(0).1.unwrap_err();
        assert!(why.starts_with("ALARM"), "{why}");
        assert!(why.contains(&uploaded), "missing exact recorded base key: {why}");
        assert!(why.contains(&format!("{prefix}d-")), "missing delta prefix: {why}");
        assert!(!why.contains(&format!("as {prefix}b and {prefix}d")), "must not name non-existent bare keys: {why}");

        // Intent has no recorded base object: alarm names S3 prefixes with trailing `-`.
        let mut m = mover();
        m.cluster.says.push((unfreeze(A, 6), NONE.into()));
        crashed_at(&m, (A.0, 6)).await;
        let why = m.recover().await.remove(0).1.unwrap_err();
        assert!(why.starts_with("ALARM"), "{why}");
        assert!(why.contains(&format!("{prefix}b-")), "missing base prefix: {why}");
        assert!(why.contains(&format!("{prefix}d-")), "missing delta prefix: {why}");
        assert!(!why.contains(&format!("as {prefix}b and {prefix}d")), "must not name non-existent bare keys: {why}");
    }

    /// A committed vshard move whose source group was restored from a snapshot
    /// holding the vshard as an `Inactive` import must not wedge in `hand_over`
    /// (sending `DropImport` on `"only a frozen vshard is released"`) or in
    /// `serve_restored` (treating `"cannot be frozen"` as the source having no
    /// usable copy).
    #[tokio::test]
    async fn a_vshard_move_finishes_when_restored_source_holds_an_inactive_import() {
        // 1. `hand_over`: target `B` has the vshard, restored source `C` holds an `Inactive` import.
        let mut m = restored(A);
        m.cluster.says.push((release(C, 6), "Invalid(\"only a frozen vshard is released\")".into()));
        crashed_at(&m, (B.0, 6)).await;
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Moved(MapEpoch(6))))]);
        assert!(m.cluster.steps().contains(&Admin::DropImport { group: C, unit: U, epoch: 6 }), "{:?}", m.cluster.steps());
        assert_eq!(m.map.get(&m.keys.move_key(U)).await.unwrap(), None);

        // 2. `serve_restored`: target `B` restored as `D` without the import,
        // and source `A` restored as `C` holding an `Inactive` import.
        let mut m = restored(A);
        let d = GroupId(4);
        m.cluster.restored.insert(B, d);
        m.cluster.voters.insert(B, vec![]);
        m.cluster.voters.insert(d, vec![NodeId(6)]);
        lock(&m.cluster.leader).insert(d, NodeId(6));
        m.cluster.says.push((Admin::FreezeStray { group: d, unit: U, epoch: 5 }, "Invalid(\"unknown vshard\")".into()));
        m.cluster.says.push((unfreeze(d, 7), "Invalid(\"unfreeze to epoch 7 needs a frozen or active unit at a lower epoch; found None\")".into()));
        m.cluster.says.push((Admin::Freeze { group: C, unit: U, epoch: 7 }, "Invalid(\"an imported vshard cannot be frozen\")".into()));
        crashed_at(&m, (B.0, 6)).await;
        let err = m.recover().await.remove(0).1.unwrap_err();
        assert!(err.starts_with("ALARM") && err.contains("in no group"), "{err}");
        assert_eq!(m.map.get(&m.keys.move_key(U)).await.unwrap(), None);
    }
}
