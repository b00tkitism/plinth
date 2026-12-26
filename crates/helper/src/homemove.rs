//! Moving one key's home DC: the vshard move's steps for a single key,
//! with the directory entry as the commit point.
//!
//! 1. intent in the etcd of both DCs, directory `moving`, `Freeze(key)`;
//! 2. export from the source group to its DC's S3, copied to the target DC's S3
//!    with the files its key reads (live block files, warm segments);
//! 3. `Import` in the target group;
//! 4. directory CAS `(dc1, e) -> (dc2, e+1)` (abort: `(dc1, e) -> (dc1, e+1)`);
//! 5. target: `Activate`, and once it has the key for good (`Admin::Kept`)
//!    source: `Release` (its log records the new home:
//!    deliveries that still reach the source bounce back naming it, and
//!    requests get `WrongDc`, on every voter and after restarts). Before the
//!    `Release`, `left/<key>` notes in the source DC's etcd that the key left:
//!    a group restored from before that step lets it go too.
//!
//! The source DC's record is the one a new mover finishes the move from: it
//! comes first and goes last. The target DC's tells a group restored there
//! that the key is still the source's (`keys_elsewhere`), and that no new move
//! may begin there before this one is over: it goes after the `Release`.
//!
//! The invoker (the application or an operator) keeps the key quiet
//! around this.

use crate::cluster::{self, Cluster};
use crate::coord::{Coord, CoordError};
use crate::files::{closed_segment, export_key, export_prefix, object_key, tmp_path, Kind};
use crate::mover::forget_intent;
use crate::restore::{IMPORTED, NOT_HELD};
use crate::store::{verifies, ObjectStore};
use plinth_directory::keys::{intent_value, left_value, parse_map_value, parse_unit_name, unit_name, EtcdKeys, MoveIntent};
use plinth_directory::{ClusterView, Directory};
use plinth_core::cmd::ObjectRef;
use plinth_core::control::Admin;
use plinth_core::{Key, DcId, DirEpoch, GroupId, LeftKey, LogIndex, MoveUnit};
use plinth_core::cold::FileId;
use plinth_core::engine::{EngineFiles, UnitFiles};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

/// How a home move ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The key is homed in the target DC at this epoch.
    Moved(DirEpoch),
    /// The move was aborted; the key stays at this epoch.
    Aborted(DirEpoch),
}

/// Reads which files the keys of an export read: the engine's
/// `EngineFiles::export_files` (a parameter so tests can move keys
/// without real state files).
#[derive(Clone, Copy)]
pub struct BlockReader {
    /// The files each key of a whole export file of a unit reads.
    pub files: fn(MoveUnit, &[u8]) -> Result<Vec<UnitFiles>, String>,
}

impl BlockReader {
    /// The reader of engine `F`.
    pub fn of<F: EngineFiles>() -> Self {
        Self { files: F::export_files }
    }
}

/// How an engine refuses `Activate` of a key its state has no import of
/// (`plinth-state` moves.rs). `Unfreeze` would make an empty key.
pub(crate) const NOT_IMPORTED: &str = "activate needs an imported key";

/// How it refuses `Freeze` of a key it let go (`CoreError::WrongDc`), or whose
/// vshard it does not serve (`CoreError::Moved`).
const NOT_HERE: &[&str] = &[LET_GO, "Moved {"];
pub(crate) const LET_GO: &str = "WrongDc";

/// How it refuses `Freeze` of an `Inactive` import.
const IMPORTED_KEY: &str = "cannot be frozen";

/// How it refuses `DropImport` of a unit that is no import.
const NOT_AN_IMPORT: &str = "only an inactive import is dropped";

/// How it refuses `Freeze` at a move's epoch of a key that move left with it:
/// a restored group serves it again already.
pub(crate) const SERVED_AGAIN: &str = "stale freeze";

/// The epoch at which a key goes back to the source of a move that committed at
/// `epoch`, to a target that was lost with it.
fn swap_back(epoch: DirEpoch) -> DirEpoch {
    DirEpoch(epoch.0 + 1)
}

/// The keys a group of DC `dc`, whose etcd `map` is, must not serve from an
/// older snapshot: those noted as gone, and those whose move here is not over,
/// which their old home still has. Once a move into `dc` has recorded
/// `arrived/<key>` at a higher epoch (before the source releases the key), its
/// lingering `moves/<key>` record must not emit a `LeftKey` (which would drop
/// an `Inactive` import whose unit epoch is still below `intent.epoch`), nor
/// downgrade a newer `left/<key>` note (e.g. written by an abort before
/// `forget`).
pub async fn keys_elsewhere<K: Coord>(map: &K, keys: &EtcdKeys, dc: DcId) -> Result<Vec<LeftKey>, CoordError> {
    let mut away: BTreeMap<Key, LeftKey> = left_keys(map, keys).await?.into_iter().map(|l| (l.key, l)).collect();
    let arrived: BTreeMap<Key, DirEpoch> = arrived_keys(map, keys).await?.into_iter().collect();
    let moves = map.get_prefix(keys.moves_prefix()).await?;
    for i in moves.iter().filter_map(|(k, v)| keys.parse_intent(k, v)) {
        if let (MoveUnit::Key(key), Some((from, to))) = (i.unit, i.dcs) {
            let began = DirEpoch(i.epoch);
            if to == dc
                && arrived.get(&key).is_none_or(|&e| e <= began)
                && away.get(&key).is_none_or(|l| l.epoch < began)
            {
                away.insert(key, LeftKey { key, dc: from, epoch: began });
            }
        }
    }
    Ok(away.into_values().collect())
}

/// The keys noted as gone from the DC `map` is of ([`HomeMover::resolve`]).
pub async fn left_keys<K: Coord>(map: &K, keys: &EtcdKeys) -> Result<Vec<LeftKey>, CoordError> {
    let notes = map.get_prefix(keys.left_prefix()).await?;
    Ok(notes.iter().filter_map(|(k, v)| keys.parse_left(k, v)).collect())
}

/// Prefix of keys noted as arrived in this DC (`HomeMover::note_arrived`).
pub(crate) fn arrived_prefix(keys: &EtcdKeys) -> String {
    format!("{}arrived/", keys.root())
}

/// Key of an arrived-key note for `key`.
pub(crate) fn arrived_key(keys: &EtcdKeys, key: Key) -> String {
    format!("{}{}", arrived_prefix(keys), unit_name(MoveUnit::Key(key)))
}

/// Value of an arrived-key note at `epoch`.
pub(crate) fn arrived_value(epoch: DirEpoch) -> String {
    format!("epoch={}", epoch.0)
}

/// Parse an arrived-key note.
pub(crate) fn parse_arrived(keys: &EtcdKeys, k: &str, v: &str) -> Option<(Key, DirEpoch)> {
    let name = k.strip_prefix(&arrived_prefix(keys))?;
    let MoveUnit::Key(key) = parse_unit_name(name)? else { return None };
    let epoch = v.strip_prefix("epoch=")?.parse().ok().map(DirEpoch)?;
    Some((key, epoch))
}

/// The keys noted as arrived in the DC `map` is of ([`HomeMover::note_arrived`]).
pub(crate) async fn arrived_keys<K: Coord>(map: &K, keys: &EtcdKeys) -> Result<Vec<(Key, DirEpoch)>, CoordError> {
    let notes = map.get_prefix(&arrived_prefix(keys)).await?;
    Ok(notes.iter().filter_map(|(k, v)| parse_arrived(keys, k, v)).collect())
}

/// What etcd knows of the move that a unit is frozen for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrozenFor {
    /// It goes on, or is over and the unit has left.
    Move,
    /// The key's move was undone.
    Undone,
    /// Nothing.
    Unknown,
}

/// Whether `group` is the target of an in-progress restore (`restores/<from>`
/// exists in etcd with `to == group` and `!done`). Once a restore finishes
/// (`done == true`), `groups/<from>` keeps `;restored=<group>` forever, so a
/// missing move record later means etcd rolled back ("An older etcd"), not a
/// lost `Unfreeze` from that historical restore.
async fn restoring_now<K: Coord>(map: &K, keys: &EtcdKeys, view: &ClusterView, group: GroupId) -> Result<bool, CoordError> {
    for (&from, m) in &view.groups {
        if m.restored != Some(group) {
            continue;
        }
        let key = keys.restore_key(from);
        if map.get(&key).await?.and_then(|v| keys.parse_restore(&key, &v)).is_some_and(|(_, r)| r.to == group && !r.done) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// What `unit` is frozen for in `group`. (A record goes only after the note
/// that the key left, or the map's new entry, is written: it is looked for
/// first.) It also goes only once the group did the last step of the move. So
/// where nothing is recorded, either the group lost that step while it is
/// being restored (`restores/<from>` not yet `done`); or etcd lost the record,
/// and the move may be committed: a group that served the unit again would be
/// the second one.
pub async fn frozen_for<K: Coord>(map: &K, keys: &EtcdKeys, view: &ClusterView, group: GroupId, unit: MoveUnit) -> Result<FrozenFor, CoordError> {
    if map.get(&keys.move_key(unit)).await?.is_some() {
        return Ok(FrozenFor::Move);
    }
    let left = match unit {
        MoveUnit::Key(key) => map.get(&keys.left_key(key)).await?.is_some(),
        MoveUnit::VShard(v) => view.map.get(&v).is_none_or(|(owner, _)| *owner != group),
    };
    Ok(if left {
        FrozenFor::Move
    } else if matches!(unit, MoveUnit::Key(_)) && restoring_now(map, keys, view, group).await? {
        FrozenFor::Undone
    } else {
        FrozenFor::Unknown
    })
}

/// The S3 object of a block file, as its name states it.
fn object_of(id: &FileId) -> ObjectRef {
    ObjectRef { key: id.key(), len: id.len, crc: id.crc }
}

/// Moves key homes between two DCs.
pub struct HomeMover<C, K, D, S> {
    /// Source DC's engines.
    pub src: C,
    /// Target DC's engines.
    pub dst: C,
    /// Source DC id.
    pub src_dc: DcId,
    /// Target DC id.
    pub dst_dc: DcId,
    /// Source DC's etcd (holds the intent).
    pub intents: K,
    /// Target DC's etcd (told of the move too, and what groups it has).
    pub arrivals: K,
    /// The keys of both.
    pub keys: EtcdKeys,
    /// The directory.
    pub dir: D,
    /// Source DC's S3.
    pub src_store: Arc<S>,
    /// Target DC's S3.
    pub dst_store: Arc<S>,
    /// Local directory for copying exports between stores.
    pub scratch: String,
    /// Reads the export's blocks.
    pub reader: BlockReader,
    /// Longest wait for one step.
    pub step_timeout: Duration,
}

impl<C: Cluster, K: Coord, D: Directory, S: ObjectStore> HomeMover<C, K, D, S> {
    fn deadline(&self) -> Instant {
        Instant::now() + self.step_timeout
    }

    /// Move `key` from group `from` (source DC) to group `to` (target DC).
    pub async fn move_key(&self, key: Key, from: GroupId, to: GroupId) -> Result<Outcome, String> {
        let home = self.dir.home(key).await.map_err(|e| e.to_string())?;
        if home.dc != self.src_dc {
            return Err(format!("key is homed in DC {}, not {}", home.dc.0, self.src_dc.0));
        }
        let unit = MoveUnit::Key(key);
        // The move that took the key away from there once may not be over:
        // then that DC's group still has it.
        if self.arrivals.get(&self.keys.move_key(unit)).await.map_err(|e| e.to_string())?.is_some() {
            return Err("the last move of this key is still recorded in the target DC; run recover there first".into());
        }
        for (etcd, dc, group) in [(&self.intents, self.src_dc, from), (&self.arrivals, self.dst_dc, to)] {
            if self.owner_in(etcd, key).await? != Some(group) {
                return Err(format!("group {} does not have vshard {} in DC {}: name the group that has it now", group.0, key.vshard().0, dc.0));
            }
        }
        let mut intent = MoveIntent { unit, from, to, epoch: home.epoch.0, dcs: Some((self.src_dc, self.dst_dc)), dir: self.dir.name().into(), object: None };
        let created = self.intents.cas(&self.keys.move_key(unit), None, &intent_value(&intent)).await.map_err(|e| e.to_string())?;
        if !created {
            return Err("a move of this key is already recorded; run recover first".into());
        }
        match self.prepare(&mut intent, key).await {
            Ok(()) => {
                let e = home.epoch;
                match self.dir.cas_home(key, (self.src_dc, e), (self.dst_dc, DirEpoch(e.0 + 1))).await {
                    Ok(_) => self.resolve(&intent).await,
                    Err(err) => Err(format!("directory swap has an unknown result ({err}); run recover")),
                }
            }
            Err(why) => {
                eprintln!("admin: home move failed before commit ({why}); aborting");
                self.resolve_inner(&intent, intent.object.is_some()).await
            }
        }
    }

    async fn prepare(&self, intent: &mut MoveIntent, key: Key) -> Result<(), String> {
        let unit = intent.unit;
        if !self.arrivals.cas(&self.keys.move_key(unit), None, &intent_value(intent)).await.map_err(|e| e.to_string())? {
            return Err("a move of this key was recorded in the target DC meanwhile".into());
        }
        self.dir.set_moving(key, true).await.map_err(|e| e.to_string())?;
        // Every step of this move carries its epoch.
        let epoch = intent.epoch + 1;
        let freeze = Admin::Freeze { group: intent.from, unit, epoch };
        cluster::step(&self.src, intent.from, &freeze, self.deadline()).await?;
        let export = Admin::Export { group: intent.from, unit, epoch };
        // Each DC keeps its copy for its own group (`export_key`).
        let exported = cluster::export(&self.src, intent.from, &export, &export_key(intent.from, unit, epoch), self.deadline()).await?;
        let key = exported.key.replacen(&export_prefix(intent.from), &export_prefix(intent.to), 1);
        let object = ObjectRef { key, ..exported.clone() };
        self.copy(&exported, &object, false).await?;
        self.copy_blocks(unit, &object).await?;
        let before = intent_value(intent);
        let mut updated = intent.clone();
        updated.object = Some(object.clone());
        let after = intent_value(&updated);
        let written = self.intents.cas(&self.keys.move_key(unit), Some(before.as_str()), &after).await;
        if !written.map_err(|e| format!("etcd did not take the move's record: {e}"))? {
            return Err("the move's record is gone or was changed".into());
        }
        let arrived = self.arrivals.cas(&self.keys.move_key(unit), Some(before.as_str()), &after).await;
        if !arrived.map_err(|e| format!("target etcd did not take the move's record: {e}"))? {
            return Err("the move's record in the target DC is gone or was changed".into());
        }
        intent.object = updated.object;
        cluster::step(&self.dst, intent.to, &Admin::Import { group: intent.to, unit, object }, self.deadline()).await
    }

    /// Make sure the target DC's S3 holds a verified copy of `from`, as `to`
    /// (the export, which a retried move replaces; block files create-only).
    async fn copy(&self, from: &ObjectRef, to: &ObjectRef, create_only: bool) -> Result<(), String> {
        if self.on_target(to).await? {
            return Ok(());
        }
        let tmp = self.download(self.src_store.as_ref(), from).await?;
        let result = self.upload(to, &tmp, create_only).await;
        let _ = tokio::fs::remove_file(&tmp).await;
        result
    }

    /// Copy every file the export's keys read to the target DC's S3,
    /// create-only and verified: their live block
    /// files, exactly those the keys' runs name (never the head's
    /// file table, which keeps files GC removed), and the warm segments of
    /// their slice runs. The target reads them until it reindexes
    /// the keys into its own group.
    async fn copy_blocks(&self, unit: MoveUnit, export: &ObjectRef) -> Result<(), String> {
        // The target holds a verified copy of the export by now.
        let tmp = self.download(self.dst_store.as_ref(), export).await?;
        let bytes = tokio::fs::read(&tmp).await.map_err(|e| format!("read {}: {e}", export.key));
        let _ = tokio::fs::remove_file(&tmp).await;
        let keys = (self.reader.files)(unit, &bytes?).map_err(|e| format!("export {}: {e}", export.key))?;
        let blocks: BTreeSet<FileId> = keys.iter().flat_map(|b| b.blocks.iter().copied()).collect();
        let segments: BTreeSet<(GroupId, LogIndex)> = keys.iter().flat_map(|b| b.segments.iter().copied()).collect();
        for o in blocks.iter().map(object_of) {
            self.copy(&o, &o, true).await?;
        }
        for &(group, seg) in &segments {
            self.copy_segment(group, seg).await?;
        }
        Ok(())
    }

    /// Copy the closed warm segment `seg` of `group` to the target DC's S3
    /// under its key (the group's DC, whichever store holds it) in the
    /// source DC's S3. A segment the
    /// source S3 lacks is fine only if the target already holds it.
    async fn copy_segment(&self, group: GroupId, seg: LogIndex) -> Result<(), String> {
        let keys = [object_key(group, Kind::Warm, seg)];
        for key in &keys {
            let Some(meta) = self.src_store.head(key).await.map_err(|e| e.to_string())? else { continue };
            let crc = meta.crc.ok_or_else(|| format!("{key} in S3 has no CRC"))?;
            let o = ObjectRef { key: key.clone(), len: meta.len, crc };
            if self.on_target(&o).await? {
                return Ok(());
            }
            let tmp = self.download(self.src_store.as_ref(), &o).await?;
            let result = match closed_segment(&tmp).await {
                Ok(Some(_)) => self.upload(&o, &tmp, true).await,
                Ok(None) => Err(format!("{key} in S3 is not a closed segment")),
                Err(e) => Err(format!("read {key}: {e}")),
            };
            let _ = tokio::fs::remove_file(&tmp).await;
            return result;
        }
        for key in &keys {
            if self.dst_store.head(key).await.map_err(|e| e.to_string())?.is_some_and(|m| m.crc.is_some()) {
                return Ok(());
            }
        }
        Err(format!("warm segment {} of group {} is missing in S3", seg.0, group.0))
    }

    /// True if the target DC's S3 holds a verified copy of `o`.
    async fn on_target(&self, o: &ObjectRef) -> Result<bool, String> {
        Ok(verifies(self.dst_store.head(&o.key).await.map_err(|e| e.to_string())?, o.len, o.crc))
    }

    /// Download `o` from `store` to a temp file, checked against its
    /// length and CRC. The caller removes the file.
    async fn download(&self, store: &S, o: &ObjectRef) -> Result<PathBuf, String> {
        let tmp = tmp_path(&self.scratch, &o.key);
        if let Some(parent) = tmp.parent() {
            tokio::fs::create_dir_all(parent).await.map_err(|e| e.to_string())?;
        }
        let result = match store.get_to_file(&o.key, &tmp).await {
            Ok(Some(d)) if (d.len, d.crc) == (o.len, o.crc) => return Ok(tmp),
            Ok(Some(_)) => format!("{} in S3 does not match its CRC", o.key),
            Ok(None) => format!("{} is missing in S3", o.key),
            Err(e) => e.to_string(),
        };
        let _ = tokio::fs::remove_file(&tmp).await;
        Err(result)
    }

    /// Put the downloaded `tmp` into the target DC's S3 as `o` and verify it.
    async fn upload(&self, o: &ObjectRef, tmp: &Path, create_only: bool) -> Result<(), String> {
        self.dst_store.put_file(&o.key, tmp, o.len, o.crc, create_only).await.map_err(|e| e.to_string())?;
        if self.on_target(o).await? {
            Ok(())
        } else {
            Err(format!("copy of {} did not verify", o.key))
        }
    }

    /// Finish or abort a recorded home move according to the directory.
    pub async fn resolve(&self, intent: &MoveIntent) -> Result<Outcome, String> {
        self.resolve_inner(intent, true).await
    }

    async fn resolve_inner(&self, intent: &MoveIntent, may_have_imported: bool) -> Result<Outcome, String> {
        let MoveUnit::Key(key) = intent.unit else { return Err("not a key move".into()) };
        if intent.dir != self.dir.name() {
            return Err(format!("the move was made with the directory {:?}, which tells how it ends, not with {:?}", intent.dir, self.dir.name()));
        }
        let (unit, e, next) = (intent.unit, DirEpoch(intent.epoch), DirEpoch(intent.epoch + 1));
        let mut home = self.dir.home(key).await.map_err(|e| e.to_string())?;
        if (home.dc, home.epoch) == (self.src_dc, e) {
            self.dir.cas_home(key, (self.src_dc, e), (self.src_dc, next)).await.map_err(|err| format!("abort swap: {err}"))?;
            home = self.dir.home(key).await.map_err(|e| e.to_string())?;
        }
        let swapped_back = (home.dc, home.epoch) == (self.src_dc, swap_back(next)) && self.recorded(unit, e).await?;
        let outcome = if (home.dc, home.epoch) == (self.dst_dc, next) {
            self.committed(intent, key).await?
        } else if (home.dc, home.epoch) == (self.src_dc, next) || swapped_back {
            self.undone(intent, key, home.epoch, may_have_imported).await?
        } else {
            let _ = self.forget(unit, e).await;
            return Err(format!("intent (epoch {}) is stale, directory is DC {} epoch {}; removed", e.0, home.dc.0, home.epoch.0));
        };
        self.forget(unit, e).await?;
        Ok(outcome)
    }

    /// The directory names the target DC: the move ends there. If the target
    /// was lost with the move committed to it, and restored from before the
    /// import, the source, which still has the key, serves it again.
    async fn committed(&self, intent: &MoveIntent, key: Key) -> Result<Outcome, String> {
        let (unit, from, to) = (intent.unit, intent.from, intent.to);
        let (e, next) = (DirEpoch(intent.epoch), DirEpoch(intent.epoch + 1));
        let heir = self.target_now(key, to).await?;
        if !(self.came(heir, to, unit, e).await? && self.serve(heir, to, unit, next).await?) {
            if !self.let_go(from, key, next).await? {
                self.forget_left(key, next).await?;
                let back = swap_back(next);
                if !self.dir.cas_home(key, (self.dst_dc, next), (self.src_dc, back)).await.map_err(|err| format!("swap back: {err}"))? {
                    return Err("the directory changed while the move was resolved".into());
                }
                return self.undone(intent, key, back, true).await;
            }
            // An older import is all there is, if any.
            if !self.serve(heir, to, unit, next).await? {
                self.dir.set_moving(key, false).await.map_err(|e| e.to_string())?;
                return Err(self.in_no_group(intent).await);
            }
        }
        cluster::kept(&self.dst, heir, unit, next.0, self.deadline()).await?;
        self.arrived(key, e).await?;
        self.note_arrived(key, e, next).await?;
        self.note_left(key, next).await?;
        self.release(from, key, next).await?;
        Ok(Outcome::Moved(next))
    }

    /// The directory names the source again, at `epoch`. It serves the key
    /// before anything of the target DC is asked, which may be cut off or gone.
    /// Then the target drops what it has.
    async fn undone(&self, intent: &MoveIntent, key: Key, epoch: DirEpoch, may_have_imported: bool) -> Result<Outcome, String> {
        let (unit, source) = (intent.unit, self.source_now(key, intent.from).await?);
        let unfreeze = Admin::Unfreeze { group: source, unit, epoch: epoch.0 };
        let lost = match cluster::ask(&self.src, &self.src.voters(source), &unfreeze, &[NOT_HELD, IMPORTED], self.deadline()).await? {
            None => false,
            Some(0) => true,
            Some(_) => {
                // Restored source holds the key as an `Inactive` import from a
                // snapshot taken before it activated the key: activate it at
                // `epoch` so the source serves the key again.
                let activate = Admin::Activate { group: source, unit, epoch: epoch.0 };
                cluster::ask(&self.src, &self.src.voters(source), &activate, &[], self.deadline()).await?;
                false
            }
        };
        self.dir.set_moving(key, false).await.map_err(|e| e.to_string())?;
        let heir = self.target_now(key, intent.to).await?;
        let dropped = cluster::drop_import(&self.dst, heir, unit, epoch.0, self.deadline()).await?;
        if lost {
            // What the target has may be the last copy.
            return Err(self.in_no_group(intent).await);
        }
        match dropped {
            cluster::Dropped::Done | cluster::Dropped::Skipped => {}
            cluster::Dropped::Older => {
                cluster::let_go(&self.dst, heir, unit, self.src_dc, epoch.0, self.deadline()).await?;
            }
        }
        if may_have_imported {
            // Record `left/<key>` in the target DC's etcd even when
            // `DropImport` succeeded: a snapshot taken between `Import` and
            // `DropImport` still holds an `Inactive` import of `key`, so a
            // group restored from it before the next snapshot needs `Adopt` /
            // `Driver::settle_left` to drop that orphaned import.
            self.note_abandoned_import(key, DirEpoch(intent.epoch), epoch).await?;
        }
        Ok(Outcome::Aborted(epoch))
    }

    /// Whether the move from epoch `began` is still recorded. Then no other
    /// move of the key began since: a mover that comes late finds the directory
    /// as another one left it.
    async fn recorded(&self, unit: MoveUnit, began: DirEpoch) -> Result<bool, String> {
        let name = self.keys.move_key(unit);
        let record = self.intents.get(&name).await.map_err(|e| e.to_string())?;
        Ok(record.and_then(|r| self.keys.parse_intent(&name, &r)).is_some_and(|i| i.epoch == began.0))
    }

    /// The group of the source DC that has the key's vshard now: the move's,
    /// unless that was lost and restored or the vshard went on to another.
    async fn source_now(&self, key: Key, from: GroupId) -> Result<GroupId, String> {
        Ok(self.src.restored_as(self.owner_in(&self.intents, key).await?.unwrap_or(from)))
    }

    /// The group of the target DC that has the key now, if the key came: the
    /// move's, unless that was lost and restored or the key's vshard went on
    /// to another with the key.
    async fn target_now(&self, key: Key, to: GroupId) -> Result<GroupId, String> {
        Ok(self.dst.restored_as(self.owner_in(&self.arrivals, key).await?.unwrap_or(to)))
    }

    /// The group that has the key's vshard in the DC of `etcd`.
    async fn owner_in(&self, etcd: &K, key: Key) -> Result<Option<GroupId>, String> {
        let entry = etcd.get(&self.keys.map_key(key.vshard())).await.map_err(|e| e.to_string())?;
        Ok(entry.as_deref().and_then(parse_map_value).map(|(g, _)| g))
    }

    /// Whether `heir`, which has the key's vshard now, can have what the move
    /// from epoch `began` brought. Its target `to` got the import before the
    /// move was committed; one restored since may be from before that.
    async fn came(&self, heir: GroupId, to: GroupId, unit: MoveUnit, began: DirEpoch) -> Result<bool, String> {
        Ok(heir == to || cluster::came(&self.dst, &self.dst.voters(heir), heir, unit, began.0, self.deadline()).await?)
    }

    /// `heir` serves the key it imported from `epoch` on; false if it, not the
    /// move's target `to`, has no import of it.
    async fn serve(&self, heir: GroupId, to: GroupId, unit: MoveUnit, epoch: DirEpoch) -> Result<bool, String> {
        let refusals: &[&str] = if heir == to { &[] } else { &[NOT_IMPORTED] };
        let activate = Admin::Activate { group: heir, unit, epoch: epoch.0 };
        Ok(cluster::ask(&self.dst, &self.dst.voters(heir), &activate, refusals, self.deadline()).await?.is_none())
    }

    /// The target DC has the key for good, by a move from epoch `began`. What
    /// was noted there of the key's leaving before that is over: a group
    /// restored there would let the key go by it. The move's record stays: the
    /// source has the key too, and until it let it go the key may not move on.
    async fn arrived(&self, key: Key, began: DirEpoch) -> Result<(), String> {
        let name = self.keys.left_key(key);
        let old = self.arrivals.get(&name).await.map_err(|e| e.to_string())?;
        if let Some(note) = old.filter(|n| self.keys.parse_left(&name, n).is_some_and(|l| l.epoch <= began)) {
            self.arrivals.delete_if(&name, &note).await.map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    /// The move from epoch `began` is over in both DCs. A new mover finds it by
    /// the source's record, which goes last.
    async fn forget(&self, unit: MoveUnit, began: DirEpoch) -> Result<(), String> {
        for etcd in [&self.arrivals, &self.intents] {
            forget_intent(etcd, &self.keys, unit, began.0).await.map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    /// Note that the key left at the move's `epoch`, before its group hears
    /// of it: a group restored in that one's place from an older copy lets
    /// the key go too. The planner drops the note once no older copy can come
    /// back (`Driver::settle_left`). A late mover does not overwrite a newer
    /// note or recreate one after its move's record is gone.
    async fn note_left(&self, key: Key, epoch: DirEpoch) -> Result<(), String> {
        let name = self.keys.left_key(key);
        let move_key = self.keys.move_key(MoveUnit::Key(key));
        let note = left_value(&LeftKey { key, dc: self.dst_dc, epoch });
        loop {
            let intent = self.intents.get(&move_key).await.map_err(|e| e.to_string())?;
            if !intent
                .as_deref()
                .and_then(|v| self.keys.parse_intent(&move_key, v))
                .is_some_and(|i| i.epoch.checked_add(1) == Some(epoch.0) && i.dcs == Some((self.src_dc, self.dst_dc)))
            {
                return Ok(());
            }
            let old = self.intents.get(&name).await.map_err(|e| e.to_string())?;
            if old.as_deref().and_then(|v| self.keys.parse_left(&name, v)).is_some_and(|l| l.epoch >= epoch) {
                return Ok(());
            }
            if self.intents.cas_if(&name, old.as_deref(), &note, &[(move_key.clone(), intent)]).await.map_err(|e| e.to_string())? {
                let arrived = arrived_key(&self.keys, key);
                if let Some(old_arr) = self.intents.get(&arrived).await.map_err(|e| e.to_string())?.filter(|v| parse_arrived(&self.keys, &arrived, v).is_some_and(|(_, e)| e < epoch)) {
                    self.intents.delete_if(&arrived, &old_arr).await.map_err(|e| e.to_string())?;
                }
                return Ok(());
            }
        }
    }

    /// Note in the target DC's etcd that `key` arrived at `epoch`, before the
    /// move intent is deleted: a group restored from a snapshot taken between
    /// `Import` and `Activate` activates `key` instead of leaving it stuck in
    /// `UnitStatus::Inactive`. Guarded by `self.arrivals`'s move intent and
    /// monotonic epoch, like `note_left`.
    async fn note_arrived(&self, key: Key, began: DirEpoch, epoch: DirEpoch) -> Result<(), String> {
        let name = arrived_key(&self.keys, key);
        let move_key = self.keys.move_key(MoveUnit::Key(key));
        let note = arrived_value(epoch);
        loop {
            let intent = self.arrivals.get(&move_key).await.map_err(|e| e.to_string())?;
            if !intent
                .as_deref()
                .and_then(|v| self.keys.parse_intent(&move_key, v))
                .is_some_and(|i| i.epoch == began.0 && i.dcs == Some((self.src_dc, self.dst_dc)))
            {
                return Ok(());
            }
            let old = self.arrivals.get(&name).await.map_err(|e| e.to_string())?;
            if old.as_deref().and_then(|v| parse_arrived(&self.keys, &name, v)).is_some_and(|(_, e)| e >= epoch) {
                return Ok(());
            }
            if self.arrivals.cas_if(&name, old.as_deref(), &note, &[(move_key.clone(), intent)]).await.map_err(|e| e.to_string())? {
                return Ok(());
            }
        }
    }

    /// Note in the target DC's etcd that `key` stayed in `self.src_dc` at
    /// `epoch`, so `Adopt` / `Driver::settle_left` drops any orphaned `Inactive`
    /// import from a skipped `DropImport` or a snapshot taken before it.
    /// Guarded by `self.arrivals`'s move intent and monotonic epoch, like `note_left`.
    async fn note_abandoned_import(&self, key: Key, began: DirEpoch, epoch: DirEpoch) -> Result<(), String> {
        let name = self.keys.left_key(key);
        let move_key = self.keys.move_key(MoveUnit::Key(key));
        let note = left_value(&LeftKey { key, dc: self.src_dc, epoch });
        loop {
            let intent = self.arrivals.get(&move_key).await.map_err(|e| e.to_string())?;
            if !intent
                .as_deref()
                .and_then(|v| self.keys.parse_intent(&move_key, v))
                .is_some_and(|i| i.epoch == began.0 && i.dcs == Some((self.src_dc, self.dst_dc)))
            {
                return Ok(());
            }
            let old = self.arrivals.get(&name).await.map_err(|e| e.to_string())?;
            if old.as_deref().and_then(|v| self.keys.parse_left(&name, v)).is_some_and(|l| l.epoch >= epoch) {
                return Ok(());
            }
            if self.arrivals.cas_if(&name, old.as_deref(), &note, &[(move_key.clone(), intent)]).await.map_err(|e| e.to_string())? {
                let arrived = arrived_key(&self.keys, key);
                if let Some(old_arr) = self.arrivals.get(&arrived).await.map_err(|e| e.to_string())?.filter(|v| parse_arrived(&self.keys, &arrived, v).is_some_and(|(_, e)| e < epoch)) {
                    self.arrivals.delete_if(&arrived, &old_arr).await.map_err(|e| e.to_string())?;
                }
                return Ok(());
            }
        }
    }

    /// The source, which still has the key, is to serve it again: a mover that
    /// stopped before the source let it go may have noted it as gone.
    async fn forget_left(&self, key: Key, epoch: DirEpoch) -> Result<(), String> {
        let note = left_value(&LeftKey { key, dc: self.dst_dc, epoch });
        self.intents.delete_if(&self.keys.left_key(key), &note).await.map(|_| ()).map_err(|e| e.to_string())
    }

    /// The move ends without a group that has the key.
    async fn in_no_group(&self, intent: &MoveIntent) -> String {
        let _ = self.forget(intent.unit, DirEpoch(intent.epoch)).await;
        let export = intent.object.as_ref().map_or("not recorded", |o| &o.key);
        format!(
            "ALARM: {} is in no group: neither {} nor {} has it, one was restored from an older copy; what was moved is in S3: {export}",
            unit_name(intent.unit), intent.from.0, intent.to.0
        )
    }

    /// Whether the source released the key at the move's `epoch`. It froze the
    /// key for the move already: this only asks. Queries the group that owns
    /// the key's vshard now (`source_now`); `CoreError::Moved` is not treated
    /// as still here, because the vshard may have moved (or be moving) after
    /// the key was released.
    async fn let_go(&self, from: GroupId, key: Key, epoch: DirEpoch) -> Result<bool, String> {
        let group = self.source_now(key, from).await?;
        let freeze = Admin::Freeze { group, unit: MoveUnit::Key(key), epoch: epoch.0 };
        Ok(cluster::ask(&self.src, &self.src.voters(group), &freeze, &[LET_GO, SERVED_AGAIN, IMPORTED_KEY], self.deadline()).await? == Some(0))
    }

    /// The source lets the key go. A group restored in its place, or one the
    /// vshard moved to, may never have heard of the freeze: it freezes the key
    /// first (dropping any older `Inactive` import first so `Release` still
    /// records `vs.away`). If the key is gone there already, or its vshard,
    /// there is nothing to release.
    async fn release(&self, from: GroupId, key: Key, epoch: DirEpoch) -> Result<(), String> {
        let (group, unit, epoch) = (self.source_now(key, from).await?, MoveUnit::Key(key), epoch.0);
        if group != from {
            let freeze = Admin::FreezeStray { group, unit, epoch };
            match cluster::ask(&self.src, &self.src.voters(group), &freeze, &[LET_GO, "Moved {", IMPORTED_KEY], self.deadline()).await? {
                None => {}
                Some(0 | 1) => return Ok(()),
                Some(_) => {
                    let drop = Admin::DropImport { group, unit, epoch };
                    cluster::ask(&self.src, &self.src.voters(group), &drop, &[NOT_AN_IMPORT], self.deadline()).await?;
                    if cluster::ask(&self.src, &self.src.voters(group), &freeze, NOT_HERE, self.deadline()).await?.is_some() {
                        return Ok(());
                    }
                }
            }
        }
        cluster::step(&self.src, group, &Admin::Release { group, unit, home: self.dst_dc, epoch }, self.deadline()).await
    }

    /// Resolve every recorded home move from this source DC to this target DC
    /// that was made with this directory.
    pub async fn recover(&self) -> Vec<(MoveUnit, Result<Outcome, String>)> {
        let entries = match self.intents.get_prefix(self.keys.moves_prefix()).await {
            Ok(e) => e,
            Err(e) => return vec![(MoveUnit::VShard(plinth_core::VShardId(0)), Err(e.to_string()))],
        };
        let mut out = Vec::new();
        for (k, v) in entries {
            if let Some(i) = self.keys.parse_intent(&k, &v) {
                if i.dcs == Some((self.src_dc, self.dst_dc)) && i.dir == self.dir.name() {
                    let r = self.resolve(&i).await;
                    out.push((i.unit, r));
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::fake::{export_object, FakeCluster, EXPORT_BYTES};
    use crate::coord::MemCoord;
    use crate::store::{lock, MemStore};
    use plinth_directory::{Home, MemDirectory};
    use plinth_core::engine::CoreError;
    use plinth_core::{MapEpoch, NodeId};

    const KEY: Key = Key::new(0, 42);
    const U: MoveUnit = MoveUnit::Key(KEY);
    const A: GroupId = GroupId(1);
    const B: GroupId = GroupId(9);
    const FREEZE: Admin = Admin::Freeze { group: A, unit: U, epoch: 4 };
    const EXPORT: Admin = Admin::Export { group: A, unit: U, epoch: 4 };
    /// The group restored in place of the source's or the target's.
    const C: GroupId = GroupId(11);

    fn kept(group: GroupId) -> Admin {
        Admin::Kept { group, unit: U, epoch: 4 }
    }

    /// The question whether `C` has what the move brought, from epoch 3.
    const CAME: Admin = Admin::FreezeStray { group: C, unit: U, epoch: 3 };

    fn stale() -> String {
        "Invalid(\"stale freeze: the unit has the move's epoch already\")".into()
    }

    fn fake(g: GroupId, n: u64) -> FakeCluster {
        let mut c = FakeCluster::default();
        c.voters.insert(g, vec![NodeId(n)]);
        lock(&c.leader).insert(g, NodeId(n));
        c
    }

    fn mover(name: &str) -> HomeMover<FakeCluster, MemCoord, MemDirectory, MemStore> {
        let scratch = std::env::temp_dir().join(format!("plinth-home-{name}-{}", std::process::id()));
        let m = HomeMover {
            src: fake(A, 1),
            dst: fake(B, 2),
            src_dc: DcId(1),
            dst_dc: DcId(2),
            intents: MemCoord::new(),
            arrivals: MemCoord::new(),
            keys: EtcdKeys::default(),
            dir: MemDirectory::new(DcId(1)),
            src_store: Arc::new(MemStore::new(DcId(1))),
            dst_store: Arc::new(MemStore::new(DcId(2))),
            scratch: scratch.to_string_lossy().to_string(),
            reader: FAKE,
            step_timeout: Duration::ZERO,
        };
        for (etcd, group) in [(&m.intents, A), (&m.arrivals, B)] {
            etcd.seed(&m.keys.map_key(KEY.vshard()), &plinth_directory::keys::map_value(group, MapEpoch(1)));
        }
        m.dir.set(KEY, Home { dc: DcId(1), epoch: DirEpoch(3), moving: false });
        m
    }

    /// A stand-in for the state's reader. `bad` is not an export; any other
    /// export is a list of words: a block file key (`runs/...`) or
    /// `seg<n>` (group A's warm segment n) are files of one key, other
    /// words are ignored; a `runs/` word that is not a block file name is
    /// an error (as in a real export).
    const FAKE: BlockReader = BlockReader { files: fake_files };

    fn fake_files(_: MoveUnit, export: &[u8]) -> Result<Vec<UnitFiles>, String> {
        if export == b"bad" {
            return Err("not an export".into());
        }
        let (mut blocks, mut segments) = (Vec::new(), Vec::new());
        for word in std::str::from_utf8(export).unwrap().split(' ') {
            if word.starts_with("runs/") {
                blocks.push(FileId::parse(word).ok_or("not a block file name")?);
            } else if let Some(n) = word.strip_prefix("seg").and_then(|n| n.parse().ok()) {
                segments.push((A, LogIndex(n)));
            }
        }
        if blocks.is_empty() && segments.is_empty() {
            return Ok(vec![]);
        }
        Ok(vec![UnitFiles { key: KEY, blocks, segments }])
    }

    fn page_file() -> FileId {
        FileId::of(A, LogIndex(3), b"page file")
    }

    /// Group A's warm segment `n` as the source DC's helper stored it.
    fn seg_key(n: u64) -> String {
        object_key(A, Kind::Warm, LogIndex(n))
    }

    /// A block file of group A in the source S3; its key.
    fn put_block(m: &HomeMover<FakeCluster, MemCoord, MemDirectory, MemStore>, gen: u64, bytes: &[u8]) -> String {
        let key = FileId::of(A, LogIndex(gen), bytes).key();
        m.src_store.insert(&key, bytes.to_vec());
        key
    }

    fn scratch_files(m: &HomeMover<FakeCluster, MemCoord, MemDirectory, MemStore>) -> usize {
        std::fs::read_dir(Path::new(&m.scratch).join(crate::files::TMP_DIR)).map_or(0, |d| d.count())
    }

    fn put_export(m: &HomeMover<FakeCluster, MemCoord, MemDirectory, MemStore>, bytes: &[u8]) -> ObjectRef {
        let o = ObjectRef { key: export_key(A, U, 4), len: bytes.len() as u64, crc: crc32c::crc32c(bytes) };
        m.src_store.insert(&o.key, bytes.to_vec());
        o
    }

    #[tokio::test]
    async fn copy_moves_verified_objects_only() {
        let m = mover("copy");
        let o = put_export(&m, b"exported");
        m.copy(&o, &o, false).await.unwrap();
        assert_eq!(m.dst_store.get(&o.key).unwrap(), b"exported");
        // Already there: no second transfer needed.
        m.copy(&o, &o, false).await.unwrap();
        let bad = ObjectRef { key: o.key.clone(), len: o.len, crc: o.crc ^ 1 };
        let m2 = mover("copybad");
        m2.src_store.insert(&bad.key, b"exported".to_vec());
        assert!(m2.copy(&bad, &bad, false).await.is_err());
        let missing = ObjectRef { key: "move/u42/99".into(), len: 1, crc: 1 };
        assert!(m2.copy(&missing, &missing, false).await.is_err());
    }

    #[tokio::test]
    async fn wrong_source_dc_and_duplicate_intent_are_refused() {
        let m = mover("refuse");
        m.dir.set(KEY, Home { dc: DcId(2), epoch: DirEpoch(3), moving: false });
        assert!(m.move_key(KEY, A, B).await.is_err());
        m.dir.set(KEY, Home { dc: DcId(1), epoch: DirEpoch(3), moving: false });
        m.intents.put(&m.keys.move_key(U), "from=1;to=9;epoch=3;fromdc=1;todc=2;dir=app").await.unwrap();
        assert!(m.move_key(KEY, A, B).await.unwrap_err().contains("recover"));
        assert!(m.src.steps().is_empty());
    }

    #[tokio::test]
    async fn failed_copy_aborts() {
        // The (empty) source store does not hold FakeCluster's export: the
        // copy fails and the move aborts.
        let m = mover("abort");
        assert_eq!(m.move_key(KEY, A, B).await, Ok(Outcome::Aborted(DirEpoch(4))));
        let h = m.dir.home(KEY).await.unwrap();
        assert_eq!((h.dc, h.epoch, h.moving), (DcId(1), DirEpoch(4), false));
        assert_eq!(m.src.steps(), vec![FREEZE, EXPORT, Admin::Unfreeze { group: A, unit: U, epoch: 4 }]);
        assert_eq!(m.dst.steps(), vec![Admin::DropImport { group: B, unit: U, epoch: 4 }]);
    }

    #[tokio::test]
    async fn successful_move_with_object_already_in_target() {
        let m = mover("ok");
        // An earlier try copied it (its key has no block).
        let o = export_object(&export_key(B, U, 4));
        m.dst_store.insert(&o.key, EXPORT_BYTES.to_vec());
        assert_eq!(m.move_key(KEY, A, B).await, Ok(Outcome::Moved(DirEpoch(4))));
        let h = m.dir.home(KEY).await.unwrap();
        assert_eq!((h.dc, h.epoch), (DcId(2), DirEpoch(4)));
        assert_eq!(m.dst.steps(), vec![Admin::Import { group: B, unit: U, object: o }, Admin::Activate { group: B, unit: U, epoch: 4 }, kept(B)]);
        assert_eq!(m.src.steps(), vec![FREEZE, EXPORT, Admin::Release { group: A, unit: U, home: DcId(2), epoch: 4 }]);
        assert_eq!(m.intents.get(&m.keys.move_key(U)).await.unwrap(), None);
    }

    async fn crashed(m: &HomeMover<FakeCluster, MemCoord, MemDirectory, MemStore>, dc: u16, epoch: u64) {
        m.dir.set(KEY, Home { dc: DcId(dc), epoch: DirEpoch(epoch), moving: true });
        for etcd in [&m.intents, &m.arrivals] {
            etcd.put(&m.keys.move_key(U), "from=1;to=9;epoch=3;fromdc=1;todc=2;dir=app").await.unwrap();
        }
    }

    /// Whether the move is recorded in the source DC's etcd and in the target's.
    async fn recorded(m: &HomeMover<FakeCluster, MemCoord, MemDirectory, MemStore>) -> [bool; 2] {
        let key = m.keys.move_key(U);
        [m.intents.get(&key).await.unwrap().is_some(), m.arrivals.get(&key).await.unwrap().is_some()]
    }

    #[tokio::test]
    async fn recover_each_crash_point() {
        let m = mover("rec1");
        crashed(&m, 1, 3).await;
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Aborted(DirEpoch(4))))]);

        let m = mover("rec2");
        crashed(&m, 2, 4).await;
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Moved(DirEpoch(4))))]);

        let m = mover("rec3");
        crashed(&m, 1, 4).await;
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Aborted(DirEpoch(4))))]);
        assert_eq!(m.dir.home(KEY).await.unwrap().epoch, DirEpoch(4), "no second swap");

        let m = mover("rec4");
        crashed(&m, 2, 9).await;
        assert!(m.recover().await[0].1.is_err());
        assert_eq!(m.intents.get(&m.keys.move_key(U)).await.unwrap(), None);
    }

    /// The target was lost after the move was committed to it. The group
    /// restored from it has the import, or it does not: then the key goes back
    /// to its source, also when the mover stops after the swap back. A source
    /// that let it go has nothing to go back to: the move ends, and says so.
    #[tokio::test]
    async fn a_move_to_a_lost_group_ends() {
        let restored = |name: &str| {
            let mut m = mover(name);
            m.dst.restored.insert(B, C);
            m.dst.voters.insert(B, vec![]);
            m.dst.voters.insert(C, vec![NodeId(5)]);
            lock(&m.dst.leader).insert(C, NodeId(5));
            m
        };
        let activate = Admin::Activate { group: C, unit: U, epoch: 4 };
        let mut m = restored("heir1");
        m.dst.says.push((CAME, stale()));
        crashed(&m, 2, 4).await;
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Moved(DirEpoch(4))))]);
        assert_eq!(m.dst.steps(), vec![activate.clone(), kept(C)]);

        // It has the key as it was before it left there once, or an import of
        // a move that was undone: neither is what this move brought.
        for (name, says) in [("older1", None), ("older2", Some("Invalid(\"an imported key cannot be frozen\")"))] {
            let mut m = restored(name);
            m.dst.says.extend(says.map(|s| (CAME, s.into())));
            m.dst.says.push((Admin::DropImport { group: C, unit: U, epoch: 5 }, "Invalid(\"only an inactive import is dropped\")".into()));
            crashed(&m, 2, 4).await;
            assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Aborted(DirEpoch(5))))], "{name}");
            let mut steps = vec![CAME, Admin::Freeze { group: C, unit: U, epoch: 5 }, Admin::Release { group: C, unit: U, home: DcId(1), epoch: 5 }];
            steps.drain(..usize::from(says.is_some()));
            assert_eq!(m.dst.steps(), steps, "{name}: its copy goes");
        }

        // Nothing is known of a key's first move there: every key is at epoch 0.
        let mut m = restored("heir2");
        m.dst.says.push((CAME, stale()));
        m.dst.says.push((activate.clone(), "Invalid(\"activate needs an imported key and a higher epoch\")".into()));
        let unfreeze = Admin::Unfreeze { group: A, unit: U, epoch: 5 };
        lock(&m.src.refuse).push(unfreeze.clone());
        crashed(&m, 2, 4).await;
        assert!(m.recover().await[0].1.is_err());
        let h = m.dir.home(KEY).await.unwrap();
        assert_eq!((h.dc, h.epoch), (DcId(1), DirEpoch(5)));
        assert_eq!(recorded(&m).await, [true, true], "still open");
        lock(&m.src.refuse).clear();
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Aborted(DirEpoch(5))))]);
        assert_eq!((m.src.steps(), m.dst.steps()), (vec![FREEZE, unfreeze], vec![Admin::DropImport { group: C, unit: U, epoch: 5 }]));
        assert_eq!(recorded(&m).await, [false, false]);

        // The source still has it at the move's epoch already.
        let mut m = restored("heir3");
        m.dst.says.push((CAME, "WrongDc".into()));
        m.src.says.push((FREEZE, stale()));
        crashed(&m, 2, 4).await;
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Aborted(DirEpoch(5))))]);

        let mut m = restored("heir5");
        m.dst.says.push((CAME, "WrongDc".into()));
        m.dst.says.push((activate, "Invalid(\"activate needs an imported key and a higher epoch\")".into()));
        m.src.says.push((FREEZE, "WrongDc".into()));
        m.dir.set(KEY, Home { dc: DcId(2), epoch: DirEpoch(4), moving: true });
        let o = export_object(&export_key(B, U, 4));
        let intent = MoveIntent { unit: U, from: A, to: B, epoch: 3, dcs: Some((DcId(1), DcId(2))), dir: "app".into(), object: Some(o.clone()) };
        m.intents.put(&m.keys.move_key(U), &intent_value(&intent)).await.unwrap();
        let why = m.recover().await.remove(0).1.unwrap_err();
        assert!(why.starts_with("ALARM") && why.contains(&o.key), "{why}");
        let h = m.dir.home(KEY).await.unwrap();
        assert_eq!((h.dc, h.epoch, h.moving), (DcId(2), DirEpoch(4), false));
        assert_eq!((m.src.steps(), m.dst.steps()), (vec![], vec![]));
        assert_eq!(m.intents.get(&m.keys.move_key(U)).await.unwrap(), None);
    }

    /// That the key left is noted before its group lets it go, and stays noted
    /// when the move is over: a group restored in that one's place from an older
    /// copy must not serve the key again. A move given back to the source takes
    /// the note away.
    #[tokio::test]
    async fn a_key_that_left_is_noted_before_its_group_lets_it_go() {
        let m = mover("noted");
        let release = Admin::Release { group: A, unit: U, home: DcId(2), epoch: 4 };
        lock(&m.src.refuse).push(release.clone());
        crashed(&m, 2, 4).await;
        assert!(m.recover().await[0].1.is_err(), "the source does not answer");
        let gone = LeftKey { key: KEY, dc: DcId(2), epoch: DirEpoch(4) };
        assert_eq!(left_keys(&m.intents, &m.keys).await, Ok(vec![gone]));
        lock(&m.src.refuse).clear();
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Moved(DirEpoch(4))))]);
        assert_eq!(left_keys(&m.intents, &m.keys).await, Ok(vec![gone]));
        let mut view = ClusterView::default();
        assert_eq!(frozen_for(&m.intents, &m.keys, &view, A, U).await, Ok(FrozenFor::Move), "over, but not undone");

        // The mover stopped after the note, and the target was lost then.
        let mut m = mover("noted-back");
        m.dst.restored.insert(B, C);
        m.dst.voters.insert(C, vec![NodeId(5)]);
        lock(&m.dst.leader).insert(C, NodeId(5));
        m.dst.says.push((CAME, "WrongDc".into()));
        crashed(&m, 2, 4).await;
        m.intents.put(&m.keys.left_key(KEY), &left_value(&gone)).await.unwrap();
        assert_eq!(frozen_for(&m.intents, &m.keys, &view, A, U).await, Ok(FrozenFor::Move), "still recorded");
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Aborted(DirEpoch(5))))]);
        assert_eq!(left_keys(&m.intents, &m.keys).await, Ok(vec![]));
        // A group that never was restored did the last step of every move.
        assert_eq!(frozen_for(&m.intents, &m.keys, &view, A, U).await, Ok(FrozenFor::Unknown));
        view.apply(&m.keys, &m.keys.group_key(GroupId(7)), Some(&format!("voters=;learners=;restored={}", C.0)));
        assert_eq!(frozen_for(&m.intents, &m.keys, &view, A, U).await, Ok(FrozenFor::Unknown), "another group was");
        assert_eq!(frozen_for(&m.intents, &m.keys, &view, C, U).await, Ok(FrozenFor::Unknown), "no active restore record");
        let rec = plinth_directory::keys::RestoreRecord {
            to: C,
            node: NodeId(5),
            gone: vec![NodeId(1)],
            at_ms: 1,
            end: Some((LogIndex(40), 4)),
            done: false,
            replaces: None,
        };
        m.intents.put(&m.keys.restore_key(GroupId(7)), &plinth_directory::keys::restore_value(&rec)).await.unwrap();
        assert_eq!(frozen_for(&m.intents, &m.keys, &view, C, U).await, Ok(FrozenFor::Undone));
        m.intents.set_down(true);
        assert!(frozen_for(&m.intents, &m.keys, &view, C, U).await.is_err(), "not known");
    }

    /// The source DC's etcd was put back from a copy without the record of an
    /// open move. The helper took the move for undone, also if it was committed,
    /// and two DCs served the key. It stays frozen, and an operator puts the
    /// record back, which the target DC's etcd has too.
    #[tokio::test]
    async fn a_key_whose_moves_record_is_lost_stays_frozen_until_the_record_is_back() {
        let m = mover("older");
        crashed(&m, 2, 4).await;
        let record = m.keys.move_key(U);
        m.intents.delete(&record).await.unwrap();
        assert_eq!(frozen_for(&m.intents, &m.keys, &ClusterView::default(), A, U).await, Ok(FrozenFor::Unknown));
        assert_eq!(m.recover().await, vec![]);
        let copy = m.arrivals.get(&record).await.unwrap().unwrap();
        m.intents.put(&record, &copy).await.unwrap();
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Moved(DirEpoch(4))))]);
        assert_eq!(frozen_for(&m.intents, &m.keys, &ClusterView::default(), A, U).await, Ok(FrozenFor::Move));
    }

    #[tokio::test]
    async fn a_vshard_frozen_for_no_known_move_is_told_of_where_the_map_names_its_group() {
        let (etcd, keys, unit) = (MemCoord::new(), EtcdKeys::default(), MoveUnit::VShard(KEY.vshard()));
        let mut view = ClusterView::default();
        view.map.insert(KEY.vshard(), (A, MapEpoch(5)));
        assert_eq!(frozen_for(&etcd, &keys, &view, A, unit).await, Ok(FrozenFor::Unknown));
        assert_eq!(frozen_for(&etcd, &keys, &view, B, unit).await, Ok(FrozenFor::Move), "another group has it");
        etcd.put(&keys.move_key(unit), "from=1;to=2;epoch=5").await.unwrap();
        assert_eq!(frozen_for(&etcd, &keys, &view, A, unit).await, Ok(FrozenFor::Move));
    }

    /// The key is served in its new DC, whose group could still lose it with its
    /// one engine: the source keeps its copy, frozen and not noted as gone, and
    /// both DCs keep the record. Only then does each step of the end follow.
    #[tokio::test]
    async fn the_source_keeps_the_key_until_the_target_cannot_lose_it() {
        let m = mover("kept");
        let release = Admin::Release { group: A, unit: U, home: DcId(2), epoch: 4 };
        lock(&m.dst.refuse).push(kept(B));
        crashed(&m, 2, 4).await;
        let why = m.recover().await.remove(0).1.unwrap_err();
        assert!(why.contains("group 9 has u42 and could still lose it"), "{why}");
        assert_eq!((m.src.steps(), recorded(&m).await), (vec![], [true, true]));
        assert_eq!(left_keys(&m.intents, &m.keys).await, Ok(vec![]), "a group restored there is not to drop it");
        lock(&m.dst.refuse).clear();
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Moved(DirEpoch(4))))]);
        assert_eq!((m.src.steps(), recorded(&m).await), (vec![release], [false, false]));
    }

    /// The key left DC 2 once, which noted it, and comes back. While the move
    /// is open a group restored there must not serve what it had of the key;
    /// once it is over the note goes: a group restored later has the key, or
    /// it is nowhere.
    #[tokio::test]
    async fn a_key_that_comes_back_is_no_longer_noted_as_gone() {
        let m = mover("back");
        let left = LeftKey { key: KEY, dc: DcId(1), epoch: DirEpoch(3) };
        m.arrivals.put(&m.keys.left_key(KEY), &left_value(&left)).await.unwrap();
        lock(&m.dst.refuse).push(kept(B));
        crashed(&m, 2, 4).await;
        assert!(m.recover().await[0].1.is_err());
        assert_eq!(keys_elsewhere(&m.arrivals, &m.keys, DcId(2)).await, Ok(vec![left]));
        m.arrivals.delete_if(&m.keys.left_key(KEY), &left_value(&left)).await.unwrap();
        assert_eq!(keys_elsewhere(&m.arrivals, &m.keys, DcId(2)).await, Ok(vec![left]), "a first move here too");
        assert_eq!(keys_elsewhere(&m.intents, &m.keys, DcId(1)).await, Ok(vec![]), "the source's group has it");
        m.arrivals.put(&m.keys.left_key(KEY), &left_value(&left)).await.unwrap();
        lock(&m.dst.refuse).clear();
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Moved(DirEpoch(4))))]);
        assert_eq!(keys_elsewhere(&m.arrivals, &m.keys, DcId(2)).await, Ok(vec![]));

        // A mover that comes late finds the note of a newer move: that stays.
        let newer = LeftKey { epoch: DirEpoch(5), ..left };
        m.arrivals.put(&m.keys.left_key(KEY), &left_value(&newer)).await.unwrap();
        m.arrived(KEY, DirEpoch(3)).await.unwrap();
        assert_eq!(left_keys(&m.arrivals, &m.keys).await, Ok(vec![newer]));
    }

    /// A move begins only when the last one is over in both DCs: until then the
    /// group the key goes to has a copy of it from before.
    #[tokio::test]
    async fn a_key_moves_on_only_when_its_last_move_is_over() {
        let m = mover("open");
        let last = "from=9;to=1;epoch=2;fromdc=2;todc=1;dir=app";
        m.arrivals.put(&m.keys.move_key(U), last).await.unwrap();
        let why = m.move_key(KEY, A, B).await.unwrap_err();
        assert!(why.contains("run recover there first"), "{why}");
        assert_eq!((m.src.steps(), m.dst.steps(), recorded(&m).await), (vec![], vec![], [false, true]));
        // Recorded there only now: this one is undone, and leaves it.
        let mut intent = MoveIntent { unit: U, from: A, to: B, epoch: 3, dcs: Some((DcId(1), DcId(2))), dir: "app".into(), object: None };
        assert!(m.prepare(&mut intent, KEY).await.unwrap_err().contains("meanwhile"));
        m.forget(U, DirEpoch(3)).await.unwrap();
        assert_eq!(m.arrivals.get(&m.keys.move_key(U)).await.unwrap().as_deref(), Some(last));
    }

    /// The key arrived for good, and its old group did not let it go yet. It
    /// does not go on to a third DC before that: the first move would find the
    /// directory changed, and nobody would tell the old group.
    #[tokio::test]
    async fn a_key_goes_on_to_a_third_dc_only_after_its_old_group_let_it_go() {
        const D: GroupId = GroupId(12);
        let mut m = mover("third-1");
        let release = Admin::Release { group: A, unit: U, home: DcId(2), epoch: 4 };
        lock(&m.src.refuse).push(release.clone());
        crashed(&m, 2, 4).await;
        assert!(m.recover().await[0].1.is_err(), "the source does not answer");

        // The two moves share the directory, and DC 2's etcd.
        let mut on = HomeMover { src: fake(B, 2), dst: fake(D, 3), src_dc: DcId(2), dst_dc: DcId(3), ..mover("third-2") };
        on.arrivals.put(&on.keys.map_key(KEY.vshard()), &plinth_directory::keys::map_value(D, MapEpoch(1))).await.unwrap();
        on.dst_store.insert(&export_key(D, U, 5), EXPORT_BYTES.to_vec());
        let shared = |m: &mut HomeMover<_, _, _, _>, on: &mut HomeMover<_, _, _, _>| {
            std::mem::swap(&mut m.dir, &mut on.dir);
            std::mem::swap(&mut m.arrivals, &mut on.intents);
        };
        shared(&mut m, &mut on);
        let why = on.move_key(KEY, B, D).await.unwrap_err();
        assert!(why.contains("already recorded"), "{why}");
        shared(&mut m, &mut on);
        lock(&m.src.refuse).clear();
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Moved(DirEpoch(4))))]);
        assert_eq!(m.src.steps(), vec![release]);
        shared(&mut m, &mut on);
        assert_eq!(on.move_key(KEY, B, D).await, Ok(Outcome::Moved(DirEpoch(5))));
    }

    /// A group mistyped, or right a while ago: no step of the move would ever
    /// be done there, nor undone.
    #[tokio::test]
    async fn a_move_between_groups_that_do_not_have_the_keys_vshard_is_refused() {
        let m = mover("wrong-groups");
        for (from, to, wrong) in [(C, B, "DC 1"), (A, C, "DC 2")] {
            let why = m.move_key(KEY, from, to).await.unwrap_err();
            assert!(why.contains(&format!("group {} does not have vshard {} in {wrong}", C.0, KEY.vshard().0)), "{why}");
        }
        assert_eq!((m.src.steps(), m.dst.steps(), recorded(&m).await), (vec![], vec![], [false, false]));
        assert!(!m.dir.home(KEY).await.unwrap().moving);
    }

    /// The key's vshard went on to another group of the target DC before the
    /// mover came back: that group has the key.
    #[tokio::test]
    async fn a_move_ends_in_the_group_that_has_the_keys_vshard_now() {
        let mut m = mover("went-on");
        m.dst.voters.insert(C, vec![NodeId(5)]);
        lock(&m.dst.leader).insert(C, NodeId(5));
        m.dst.says.push((CAME, stale()));
        m.arrivals.put(&m.keys.map_key(KEY.vshard()), &plinth_directory::keys::map_value(C, MapEpoch(9))).await.unwrap();
        crashed(&m, 2, 4).await;
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Moved(DirEpoch(4))))]);
        assert_eq!(m.dst.steps(), vec![Admin::Activate { group: C, unit: U, epoch: 4 }, kept(C)]);
    }

    /// The target's engines are gone, and the move was undone: it ends without
    /// them, in both DCs.
    #[tokio::test]
    async fn an_undone_move_does_not_wait_for_a_target_that_is_gone() {
        let mut m = mover("gone-target");
        m.dst.gone = m.dst.nodes();
        crashed(&m, 1, 4).await;
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Aborted(DirEpoch(4))))]);
        assert_eq!((m.src.steps(), m.dst.steps()), (vec![Admin::Unfreeze { group: A, unit: U, epoch: 4 }], vec![]));
        assert!(!m.dir.home(KEY).await.unwrap().moving);
        for etcd in [&m.intents, &m.arrivals] {
            assert_eq!(etcd.get(&m.keys.move_key(U)).await.unwrap(), None);
        }
    }

    /// The target DC does not answer, its etcd neither: a key whose move was
    /// undone, before the commit or by the swap back, is served in its own DC all
    /// the same. The records go once the target DC is back.
    #[tokio::test]
    async fn an_undone_move_does_not_keep_the_key_from_its_own_dc() {
        for (name, at, epoch) in [("cut", 3, 4), ("cut-later", 4, 4), ("cut-back", 5, 5)] {
            let m = mover(name);
            crashed(&m, 1, at).await;
            m.arrivals.set_down(true);
            assert!(m.recover().await[0].1.is_err());
            let served = vec![Admin::Unfreeze { group: A, unit: U, epoch }];
            assert_eq!((m.src.steps(), m.dst.steps()), (served, vec![]), "{name}");
            assert_eq!(m.dir.home(KEY).await.unwrap(), Home { dc: DcId(1), epoch: DirEpoch(epoch), moving: false });
            m.arrivals.set_down(false);
            assert_eq!(recorded(&m).await, [true, true], "{name}");
            assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Aborted(DirEpoch(epoch))))]);
            assert_eq!(m.dst.steps(), vec![Admin::DropImport { group: B, unit: U, epoch }]);
            assert_eq!(recorded(&m).await, [false, false], "{name}");
        }
    }

    /// A mover that comes late, when the key went to the target DC and came home
    /// again: the directory looks as after a swap back. That DC may still have
    /// the key, frozen for the move home: nothing is asked of it.
    #[tokio::test]
    async fn a_late_mover_does_not_undo_a_move_home() {
        let m = mover("round-trip");
        crashed(&m, 1, 5).await;
        let late = m.keys.parse_intent(&m.keys.move_key(U), "from=1;to=9;epoch=3;fromdc=1;todc=2;dir=app").expect("intent");
        let home = "from=9;to=1;epoch=4;fromdc=2;todc=1;dir=app";
        for etcd in [&m.intents, &m.arrivals] {
            etcd.put(&m.keys.move_key(U), home).await.unwrap();
        }
        assert!(m.resolve(&late).await.unwrap_err().contains("stale"));
        assert_eq!((m.src.steps(), m.dst.steps(), recorded(&m).await), (vec![], vec![], [true, true]));
    }

    /// The source was restored from a copy that had let the key go once: it
    /// cannot serve it again. The move ends, and says so. An older copy in the
    /// target may be the last one, and stays.
    #[tokio::test]
    async fn a_move_from_a_group_that_lost_the_key_ends() {
        let none = "Invalid(\"unfreeze to epoch 4 needs a frozen or active key at a lower epoch; found None\")";
        let drop = Admin::DropImport { group: B, unit: U, epoch: 4 };
        for (name, says, steps) in [("lost-source", None, vec![drop.clone()]), ("lost-source-old", Some("Invalid(\"only an inactive import is dropped\")"), vec![])] {
            let mut m = mover(name);
            m.src.says.push((Admin::Unfreeze { group: A, unit: U, epoch: 4 }, none.into()));
            m.dst.says.extend(says.map(|s| (drop.clone(), s.into())));
            crashed(&m, 1, 4).await;
            let why = m.recover().await.remove(0).1.unwrap_err();
            assert!(why.starts_with("ALARM") && why.contains("in no group"), "{why}");
            let h = m.dir.home(KEY).await.unwrap();
            assert_eq!((h.dc, h.epoch, h.moving), (DcId(1), DirEpoch(4), false));
            assert_eq!((m.src.steps(), m.dst.steps()), (vec![], steps));
            assert_eq!(m.intents.get(&m.keys.move_key(U)).await.unwrap(), None);
        }
    }

    /// The source was lost after the commit. The group restored from it
    /// serves the key: it freezes it, then releases it. One that let it go
    /// already is done.
    #[tokio::test]
    async fn a_move_from_a_lost_group_ends() {
        let freeze = Admin::FreezeStray { group: C, unit: U, epoch: 4 };
        let release = Admin::Release { group: C, unit: U, home: DcId(2), epoch: 4 };
        for (name, refusal, steps) in [
            ("left1", None, vec![freeze.clone(), release]),
            ("left2", Some(CoreError::WrongDc), vec![]),
            ("left3", Some(CoreError::Moved { epoch: MapEpoch(7) }), vec![]),
        ] {
            let mut m = mover(name);
            m.src.restored.insert(A, C);
            m.src.voters.insert(A, vec![]);
            m.src.voters.insert(C, vec![NodeId(5)]);
            lock(&m.src.leader).insert(C, NodeId(5));
            m.src.says.extend(refusal.map(|e| (freeze.clone(), format!("{e:?}"))));
            crashed(&m, 2, 4).await;
            assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Moved(DirEpoch(4))))], "{name}");
            assert_eq!(m.src.steps(), steps, "{name}");
        }
    }

    /// A late resolve of a finished home move keeps the intent of
    /// the newer move that started from its result.
    #[tokio::test]
    async fn a_late_resolve_keeps_a_newer_moves_intent() {
        let m = mover("late");
        crashed(&m, 2, 4).await;
        let late = m.keys.parse_intent(&m.keys.move_key(U), "from=1;to=9;epoch=3;fromdc=1;todc=2;dir=app").expect("intent");
        let newer = "from=9;to=1;epoch=4;fromdc=2;todc=1;dir=app";
        m.intents.put(&m.keys.move_key(U), newer).await.unwrap();
        assert_eq!(m.resolve(&late).await, Ok(Outcome::Moved(DirEpoch(4))));
        assert_eq!(m.intents.get(&m.keys.move_key(U)).await.unwrap().as_deref(), Some(newer));
    }

    #[tokio::test]
    async fn recover_skips_other_dc_pairs_and_vshard_moves() {
        let m = mover("skip");
        m.intents.put(&m.keys.move_key(U), "from=1;to=9;epoch=3;fromdc=2;todc=1;dir=app").await.unwrap();
        m.intents.put("/plinth/moves/v3", "from=1;to=2;epoch=3").await.unwrap();
        assert!(m.recover().await.is_empty());
    }

    /// A move that a tool makes with a directory of its own is under way: this
    /// mover's directory has the key at the epoch the move started from, which
    /// would look like a move that never committed.
    #[tokio::test]
    async fn a_move_made_with_another_directory_is_left_alone() {
        let m = mover("tool");
        let theirs = "from=1;to=9;epoch=3;fromdc=1;todc=2;dir=tool";
        m.intents.put(&m.keys.move_key(U), theirs).await.unwrap();
        assert!(m.recover().await.is_empty());
        let intent = m.keys.parse_intent(&m.keys.move_key(U), theirs).expect("intent");
        assert!(m.resolve(&intent).await.unwrap_err().contains("\"tool\""));
        assert_eq!((m.src.steps(), m.dst.steps()), (vec![], vec![]), "nothing was asked of either DC");
        assert_eq!(m.dir.home(KEY).await.unwrap(), Home { dc: DcId(1), epoch: DirEpoch(3), moving: false });
        assert_eq!(m.intents.get(&m.keys.move_key(U)).await.unwrap().as_deref(), Some(theirs));
    }

    /// `bytes` as the export, already copied to the target S3.
    fn export_in_target(m: &HomeMover<FakeCluster, MemCoord, MemDirectory, MemStore>, bytes: &[u8]) -> ObjectRef {
        let o = ObjectRef { key: export_key(B, U, 4), len: bytes.len() as u64, crc: crc32c::crc32c(bytes) };
        m.dst_store.insert(&o.key, bytes.to_vec());
        o
    }

    #[tokio::test]
    async fn moved_keys_take_exactly_their_live_files_along() {
        let m = mover("blocks");
        let head = put_block(&m, 7, b"..HEAD..");
        let page = put_block(&m, 3, b"page file");
        // A file GC removed from the key's blocks: never listed, never copied.
        let dead = put_block(&m, 5, b"dead");
        let seg = crate::files::sealed(b"slice");
        m.src_store.insert(&seg_key(4), seg.clone());
        let export = export_in_target(&m, format!("{head} {page} seg4").as_bytes());
        m.copy_blocks(U, &export).await.unwrap();
        assert_eq!(m.dst_store.get(&head).unwrap(), b"..HEAD..");
        assert_eq!(m.dst_store.get(&page).unwrap(), b"page file");
        assert_eq!(m.dst_store.get(&seg_key(4)).unwrap(), seg, "the slice run's segment");
        assert_eq!(m.dst_store.get(&dead), None);
        // Again (a retried move): already there, nothing to do.
        m.copy_blocks(U, &export).await.unwrap();
        assert_eq!(scratch_files(&m), 0, "temp files removed");
        // A key with no files.
        m.copy_blocks(U, &export_in_target(&m, b"no files")).await.unwrap();
    }

    #[tokio::test]
    async fn a_segment_already_in_the_target_is_not_needed_in_the_source() {
        // Stored under the target DC's prefix (its helper wrote it before an
        // earlier move), or the target DC's store was the source's backup.
        let m = mover("segthere");
        let seg = crate::files::sealed(b"slice");
        m.dst_store.insert(&object_key(A, Kind::Warm, LogIndex(4)), seg.clone());
        m.copy_blocks(U, &export_in_target(&m, b"seg4")).await.unwrap();
        // Found in the source under the target DC's prefix: copied as is.
        m.src_store.insert(&object_key(A, Kind::Warm, LogIndex(5)), seg.clone());
        m.copy_blocks(U, &export_in_target(&m, b"seg5")).await.unwrap();
        assert_eq!(m.dst_store.get(&object_key(A, Kind::Warm, LogIndex(5))).unwrap(), seg);
    }

    #[tokio::test]
    async fn block_files_that_cannot_be_copied_stop_the_move() {
        let m = mover("blockerr");
        let fails = |bytes: &[u8]| export_in_target(&m, bytes);
        // Not an export, a name that is not a block file, a block file
        // missing in the source S3.
        for bad in [&b"bad"[..], &b"runs/1/a-1.run"[..], &b"runs/1/00000000000000000009-00000001-8.blk"[..]] {
            assert!(m.copy_blocks(U, &fails(bad)).await.is_err(), "{bad:?}");
        }
        // A block file that is not what its name states.
        let liar = FileId { group: A, gen: LogIndex(5), crc: 1, len: 8 }.key();
        m.src_store.insert(&liar, b"..HEAD..".to_vec());
        assert!(m.copy_blocks(U, &fails(liar.as_bytes())).await.unwrap_err().contains("does not match"));
        // The target holds other bytes under the page file's name: never replaced.
        let page = page_file().key();
        m.src_store.insert(&page, b"page file".to_vec());
        m.dst_store.insert(&page, b"other".to_vec());
        assert!(m.copy_blocks(U, &fails(page.as_bytes())).await.unwrap_err().contains("did not verify"));
        assert_eq!(m.dst_store.get(&page).unwrap(), b"other");
        // A segment missing everywhere, or not closed.
        assert!(m.copy_blocks(U, &fails(b"seg8")).await.unwrap_err().contains("missing"));
        m.src_store.insert(&seg_key(9), b"open".to_vec());
        assert!(m.copy_blocks(U, &fails(b"seg9")).await.unwrap_err().contains("not a closed segment"));
        assert_eq!(m.dst_store.get(&seg_key(9)), None);
        // The export itself missing in the target S3.
        let gone = ObjectRef { key: "move/u42/77".into(), len: 1, crc: 1 };
        assert!(m.copy_blocks(U, &gone).await.is_err());
        assert_eq!(scratch_files(&m), 0);
    }

    #[test]
    fn an_engines_reader_is_its_export_files() {
        type Kv = plinth_kvtest::Kv;
        let reader = BlockReader::of::<Kv>();
        let unit = MoveUnit::Key(KEY);
        assert_eq!((reader.files)(unit, b"any export"), Kv::export_files(unit, b"any export"));
        // The test engine's units read no files.
        assert_eq!((reader.files)(unit, b"any export"), Ok(Vec::new()));
    }

    /// Every export has one key, reading `head_file()`, `page_file()` and
    /// segment 4.
    fn one_key(_: MoveUnit, _: &[u8]) -> Result<Vec<UnitFiles>, String> {
        Ok(vec![UnitFiles { key: KEY, blocks: vec![head_file(), page_file()], segments: vec![(A, LogIndex(4))] }])
    }

    fn head_file() -> FileId {
        FileId::of(A, LogIndex(7), b"..HEAD..")
    }

    #[tokio::test]
    async fn a_move_copies_the_boxs_files_before_the_import() {
        let mut m = mover("moveblocks");
        m.reader = BlockReader { files: one_key };
        let exported = export_object(&export_key(A, U, 4));
        m.src_store.insert(&exported.key, EXPORT_BYTES.to_vec());
        m.src_store.insert(&head_file().key(), b"..HEAD..".to_vec());
        m.src_store.insert(&page_file().key(), b"page file".to_vec());
        // The segment is missing: the move aborts before the import.
        assert_eq!(m.move_key(KEY, A, B).await, Ok(Outcome::Aborted(DirEpoch(4))));
        assert_eq!(m.dst.steps(), vec![Admin::DropImport { group: B, unit: U, epoch: 4 }]);
        // With it, the target holds every file when it imports.
        let mut m2 = mover("moveblocks2");
        m2.reader = m.reader;
        m2.src_store.insert(&exported.key, EXPORT_BYTES.to_vec());
        m2.src_store.insert(&head_file().key(), b"..HEAD..".to_vec());
        m2.src_store.insert(&page_file().key(), b"page file".to_vec());
        m2.src_store.insert(&seg_key(4), crate::files::sealed(b"slice"));
        assert_eq!(m2.move_key(KEY, A, B).await, Ok(Outcome::Moved(DirEpoch(4))));
        assert_eq!(m2.dst_store.get(&head_file().key()).unwrap(), b"..HEAD..");
        assert_eq!(m2.dst_store.get(&page_file().key()).unwrap(), b"page file");
        assert!(m2.dst_store.get(&seg_key(4)).is_some());
        // Its own copy, which goes with the target group's old snapshots.
        let o = export_object(&export_key(B, U, 4));
        assert_eq!(m2.dst_store.get(&o.key).unwrap(), EXPORT_BYTES);
        assert_eq!(m2.dst.steps()[0], Admin::Import { group: B, unit: U, object: o });
    }

    /// A stalled mover calling `note_left` must never overwrite a newer
    /// `left/<key>` epoch (which would let a restored group serve a stale copy)
    /// and must never recreate a `left/<key>` note after its move's intent is
    /// already gone or replaced by a newer move.
    #[tokio::test]
    async fn a_late_note_left_does_not_downgrade_or_recreate_left_key() {
        // Move 1 (epoch 3 -> 4) already finished (its intent is gone), key
        // returned to DC 1 at epoch 5 and left again at epoch 6.
        let m = mover("note-left-downgrade");
        let newer = LeftKey { key: KEY, dc: DcId(2), epoch: DirEpoch(6) };
        m.intents.put(&m.keys.left_key(KEY), &left_value(&newer)).await.unwrap();
        m.note_left(KEY, DirEpoch(4)).await.unwrap();
        assert_eq!(left_keys(&m.intents, &m.keys).await, Ok(vec![newer]), "must not downgrade newer epoch");

        // Even if Move 1's intent were still present, a higher `left/<key>` epoch stays.
        crashed(&m, 2, 4).await;
        m.note_left(KEY, DirEpoch(4)).await.unwrap();
        assert_eq!(left_keys(&m.intents, &m.keys).await, Ok(vec![newer]), "monotonic epoch guard");

        // Move 1 finished (intent gone) and key returned (`left/<key>` deleted):
        // stalled Mover A must not recreate `left/<key>`.
        let m = mover("note-left-recreate");
        m.note_left(KEY, DirEpoch(4)).await.unwrap();
        assert_eq!(left_keys(&m.intents, &m.keys).await, Ok(vec![]), "finished move must not recreate left note");

        // Concurrent race between `get` and `cas_if`: another writer installs
        // epoch 6 right before Mover A's CAS lands.
        let m = mover("note-left-race");
        crashed(&m, 2, 4).await;
        let newer = LeftKey { key: KEY, dc: DcId(2), epoch: DirEpoch(6) };
        m.intents.race_next_cas(&m.keys.left_key(KEY), &left_value(&newer));
        m.note_left(KEY, DirEpoch(4)).await.unwrap();
        assert_eq!(left_keys(&m.intents, &m.keys).await, Ok(vec![newer]), "CAS race must keep newer epoch");

        // Stalled `resolve(&late)` after a newer move's intent replaced it
        // does not recreate or downgrade `left/<key>`.
        let m = mover("note-left-resolve");
        crashed(&m, 2, 4).await;
        let late = m.keys.parse_intent(&m.keys.move_key(U), "from=1;to=9;epoch=3;fromdc=1;todc=2;dir=app").expect("intent");
        let next_move = "from=9;to=1;epoch=4;fromdc=2;todc=1;dir=app";
        m.intents.put(&m.keys.move_key(U), next_move).await.unwrap();
        assert_eq!(m.resolve(&late).await, Ok(Outcome::Moved(DirEpoch(4))));
        assert_eq!(left_keys(&m.intents, &m.keys).await, Ok(vec![]), "stale resolve must not write left note");
    }

    /// A restored source group whose snapshot had the key's vshard Frozen or
    /// Inactive refuses plain `Admin::Freeze` with `CoreError::Moved`, which
    /// matches `NOT_HERE`. `HomeMover::release` must send `Admin::FreezeStray`
    /// so the key is frozen and released instead of left active in both DCs.
    #[tokio::test]
    async fn a_restored_source_release_uses_freeze_stray() {
        let mut m = mover("release-stray");
        m.src.restored.insert(A, C);
        m.src.voters.insert(A, vec![]);
        m.src.voters.insert(C, vec![NodeId(5)]);
        lock(&m.src.leader).insert(C, NodeId(5));
        m.src.says.push((Admin::Freeze { group: C, unit: U, epoch: 4 }, format!("{:?}", CoreError::Moved { epoch: MapEpoch(1) })));
        crashed(&m, 2, 4).await;
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Moved(DirEpoch(4))))]);
        assert_eq!(
            m.src.steps(),
            vec![
                Admin::FreezeStray { group: C, unit: U, epoch: 4 },
                Admin::Release { group: C, unit: U, home: DcId(2), epoch: 4 },
            ]
        );
    }

    /// When an aborted home move skips `DropImport` because the target has no
    /// registered helper (e.g. rebooting), it must record `left/<key>` in the
    /// target DC's etcd before deleting the move intent so the target DC's
    /// planner/helper drops the orphaned `Inactive` import once the target
    /// returns.
    #[tokio::test]
    async fn an_aborted_move_skipping_gone_target_notes_left_in_arrivals() {
        let mut m = mover("gone-target-left");
        m.dst.gone = m.dst.nodes();
        crashed(&m, 1, 4).await;
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Aborted(DirEpoch(4))))]);
        assert_eq!(
            left_keys(&m.arrivals, &m.keys).await,
            Ok(vec![LeftKey { key: KEY, dc: DcId(1), epoch: DirEpoch(4) }]),
        );
        for etcd in [&m.intents, &m.arrivals] {
            assert_eq!(etcd.get(&m.keys.move_key(U)).await.unwrap(), None);
        }
    }

    /// If `move_key` aborts during `prepare` before `Admin::Import` is ever
    /// sent (e.g. source vshard moved before `Freeze`), no import exists on
    /// the target; skipping `DropImport` on a gone target must not write a
    /// spurious `left/<key>` note in `arrivals`. If `prepare` did reach
    /// `Admin::Import` and failed on the gone target, `left/<key>` is noted.
    #[tokio::test]
    async fn an_aborted_move_before_import_does_not_note_abandoned_import() {
        let mut m = mover("abort-before-import");
        m.dst.gone = m.dst.nodes();
        m.src.says.push((FREEZE, format!("{:?}", CoreError::Moved { epoch: MapEpoch(1) })));
        assert_eq!(m.move_key(KEY, A, B).await, Ok(Outcome::Aborted(DirEpoch(4))));
        assert_eq!(left_keys(&m.arrivals, &m.keys).await, Ok(vec![]), "no Import was ever sent");

        // Reaching `Admin::Import` against a gone target still records `left/<key>`.
        let mut m2 = mover("abort-at-import");
        let o = export_object(&export_key(B, U, 4));
        m2.dst_store.insert(&o.key, EXPORT_BYTES.to_vec());
        m2.dst.gone = m2.dst.nodes();
        assert_eq!(m2.move_key(KEY, A, B).await, Ok(Outcome::Aborted(DirEpoch(4))));
        assert_eq!(
            left_keys(&m2.arrivals, &m2.keys).await,
            Ok(vec![LeftKey { key: KEY, dc: DcId(1), epoch: DirEpoch(4) }]),
        );
    }

    /// Group 7 was restored as group `C` in the past (`groups/7` keeps
    /// `;restored=11` permanently, and `restores/7` is `done = true`). Later
    /// `C` starts a home move of `KEY`, and etcd rolls back to a backup taken
    /// after the restore and before the move (no `moves/<key>`, no `left/<key>`).
    /// `frozen_for` must return `FrozenFor::Unknown`, not `FrozenFor::Undone`,
    /// or `C` would unfreeze `KEY` and split-brain with the target DC.
    #[tokio::test]
    async fn a_completed_restore_does_not_defeat_the_older_etcd_guard() {
        use plinth_directory::keys::{restore_value, RestoreRecord};
        let m = mover("older-after-restore");
        let old = GroupId(7);
        let mut view = ClusterView::default();
        view.apply(&m.keys, &m.keys.group_key(old), Some(&format!("voters=;learners=;restored={}", C.0)));
        // Historical `groups/<old>` with no active restore record: fail closed.
        assert_eq!(frozen_for(&m.intents, &m.keys, &view, C, U).await, Ok(FrozenFor::Unknown));
        // An in-progress restore (`done = false`) still classifies a missing
        // move record as `Undone`.
        let mut rec = RestoreRecord { to: C, node: NodeId(5), gone: vec![NodeId(1)], at_ms: 1, end: Some((LogIndex(40), 4)), done: false, replaces: None };
        let rkey = m.keys.restore_key(old);
        m.intents.put(&rkey, &restore_value(&rec)).await.unwrap();
        assert_eq!(frozen_for(&m.intents, &m.keys, &view, C, U).await, Ok(FrozenFor::Undone));
        // Once the restore is done, a missing move record means an older etcd.
        rec.done = true;
        m.intents.put(&rkey, &restore_value(&rec)).await.unwrap();
        assert_eq!(frozen_for(&m.intents, &m.keys, &view, C, U).await, Ok(FrozenFor::Unknown));
    }

    /// After `Release`, the source DC's vshard may move from `from` (`A`) to
    /// another group (`D`), carrying `vs.away[KEY] = DC2`. When the target is
    /// also lost without `KEY`, `let_go` must query the current vshard owner
    /// (`D`) and must not treat `CoreError::Moved` as `STILL_HERE` (which
    /// would silently swap the directory back to DC1 and blackhole `KEY`).
    #[tokio::test]
    async fn let_go_queries_current_vshard_owner_and_does_not_treat_moved_as_still_here() {
        const D: GroupId = GroupId(12);
        let setup_lost_target = |name: &str| {
            let mut m = mover(name);
            m.dst.restored.insert(B, C);
            m.dst.voters.insert(B, vec![]);
            m.dst.voters.insert(C, vec![NodeId(5)]);
            lock(&m.dst.leader).insert(C, NodeId(5));
            m.dst.says.push((CAME, "WrongDc".into()));
            m.dst.says.push((Admin::Activate { group: C, unit: U, epoch: 4 }, "Invalid(\"activate needs an imported key and a higher epoch\")".into()));
            m
        };
        let gone = LeftKey { key: KEY, dc: DcId(2), epoch: DirEpoch(4) };

        // 1. Source vshard moved A -> D after Release: A answers `Moved`, D
        // answers `WrongDc`. Both copies are gone -> ALARM, not silent abort.
        let mut m = setup_lost_target("letgo-moved-owner");
        m.intents.put(&m.keys.map_key(KEY.vshard()), &plinth_directory::keys::map_value(D, MapEpoch(7))).await.unwrap();
        m.src.voters.insert(D, vec![NodeId(6)]);
        lock(&m.src.leader).insert(D, NodeId(6));
        m.src.says.push((FREEZE, format!("{:?}", CoreError::Moved { epoch: MapEpoch(7) })));
        m.src.says.push((Admin::Freeze { group: D, unit: U, epoch: 4 }, format!("{:?}", CoreError::WrongDc)));
        crashed(&m, 2, 4).await;
        m.intents.put(&m.keys.left_key(KEY), &left_value(&gone)).await.unwrap();
        let why = m.recover().await.remove(0).1.unwrap_err();
        assert!(why.starts_with("ALARM") && why.contains("in no group"), "{why}");
        assert_eq!(m.dir.home(KEY).await.unwrap(), Home { dc: DcId(2), epoch: DirEpoch(4), moving: false });
        assert_eq!(left_keys(&m.intents, &m.keys).await, Ok(vec![gone]));

        // 2. Transient `Moved` from the current owner (vshard mid-move) must
        // fail for retry instead of treating `Moved` as `STILL_HERE`.
        let mut m = setup_lost_target("letgo-transient-moved");
        m.src.says.push((FREEZE, format!("{:?}", CoreError::Moved { epoch: MapEpoch(7) })));
        crashed(&m, 2, 4).await;
        m.intents.put(&m.keys.left_key(KEY), &left_value(&gone)).await.unwrap();
        let why = m.recover().await.remove(0).1.unwrap_err();
        assert!(why.contains("Moved {"), "{why}");
        assert_eq!(m.dir.home(KEY).await.unwrap(), Home { dc: DcId(2), epoch: DirEpoch(4), moving: true });
        assert_eq!(left_keys(&m.intents, &m.keys).await, Ok(vec![gone]));
        assert_eq!(recorded(&m).await, [true, true]);

        // 3. Source vshard moved A -> D while D still holds the key active:
        // both `let_go` and `undone` must target D, not A.
        let mut m = setup_lost_target("letgo-moved-active");
        m.intents.put(&m.keys.map_key(KEY.vshard()), &plinth_directory::keys::map_value(D, MapEpoch(7))).await.unwrap();
        m.src.voters.insert(D, vec![NodeId(6)]);
        lock(&m.src.leader).insert(D, NodeId(6));
        m.src.says.push((FREEZE, format!("{:?}", CoreError::Moved { epoch: MapEpoch(7) })));
        crashed(&m, 2, 4).await;
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Aborted(DirEpoch(5))))]);
        assert_eq!(m.src.steps(), vec![Admin::Freeze { group: D, unit: U, epoch: 4 }, Admin::Unfreeze { group: D, unit: U, epoch: 5 }]);
    }

    /// Both committed (`release`) and aborted (`undone`) key home moves must
    /// finish instead of wedging when the restored source group holds the key
    /// as an `Inactive` import from a snapshot taken before it activated the
    /// key.
    #[tokio::test]
    async fn a_home_move_finishes_or_aborts_when_restored_source_holds_an_inactive_import() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct InactiveKeyCluster {
            inner: FakeCluster,
            inactive: AtomicBool,
        }

        impl Cluster for InactiveKeyCluster {
            async fn step_on(&self, node: NodeId, admin: Admin) -> Result<(), String> {
                if admin == (Admin::FreezeStray { group: C, unit: U, epoch: 4 }) && self.inactive.load(Ordering::SeqCst) {
                    return Err("Invalid(\"an imported key cannot be frozen\")".into());
                }
                if admin == (Admin::DropImport { group: C, unit: U, epoch: 4 }) {
                    self.inactive.store(false, Ordering::SeqCst);
                }
                self.inner.step_on(node, admin).await
            }
            async fn export_on(&self, node: NodeId, step: Admin, key: String) -> Result<ObjectRef, String> {
                self.inner.export_on(node, step, key).await
            }
            async fn restore_base_on(&self, node: NodeId, from: GroupId, to: GroupId, replaces: Option<GroupId>) -> Result<crate::proto::SnapEnd, String> {
                self.inner.restore_base_on(node, from, to, replaces).await
            }
            async fn free_group_on(&self, node: NodeId, ask: crate::proto::FreeId) -> Result<GroupId, String> {
                self.inner.free_group_on(node, ask).await
            }
            async fn status_of(&self, node: NodeId) -> Result<Vec<plinth_core::control::GroupStatus>, String> {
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

        // 1. Committed move (`release`): restored source `C` holds `KEY` as `Inactive`.
        let mut src_inner = fake(A, 1);
        src_inner.restored.insert(A, C);
        src_inner.voters.insert(C, vec![NodeId(5)]);
        lock(&src_inner.leader).insert(C, NodeId(5));
        let scratch = std::env::temp_dir().join(format!("plinth-home-src-inactive-commit-{}", std::process::id()));
        let hm = HomeMover {
            src: InactiveKeyCluster { inner: src_inner, inactive: AtomicBool::new(true) },
            dst: InactiveKeyCluster { inner: fake(B, 2), inactive: AtomicBool::new(false) },
            src_dc: DcId(1),
            dst_dc: DcId(2),
            intents: MemCoord::new(),
            arrivals: MemCoord::new(),
            keys: EtcdKeys::default(),
            dir: MemDirectory::new(DcId(1)),
            src_store: Arc::new(MemStore::new(DcId(1))),
            dst_store: Arc::new(MemStore::new(DcId(2))),
            scratch: scratch.to_string_lossy().to_string(),
            reader: FAKE,
            step_timeout: Duration::ZERO,
        };
        hm.intents.seed(&hm.keys.map_key(KEY.vshard()), &plinth_directory::keys::map_value(C, MapEpoch(2)));
        hm.arrivals.seed(&hm.keys.map_key(KEY.vshard()), &plinth_directory::keys::map_value(B, MapEpoch(1)));
        let intent = MoveIntent { unit: U, from: A, to: B, epoch: 3, dcs: Some((DcId(1), DcId(2))), dir: hm.dir.name().into(), object: None };
        for etcd in [&hm.intents, &hm.arrivals] {
            etcd.put(&hm.keys.move_key(U), &intent_value(&intent)).await.unwrap();
        }
        hm.dir.set(KEY, Home { dc: DcId(2), epoch: DirEpoch(4), moving: true });
        assert_eq!(hm.recover().await, vec![(U, Ok(Outcome::Moved(DirEpoch(4))))]);
        assert_eq!(
            hm.src.inner.steps(),
            vec![
                Admin::DropImport { group: C, unit: U, epoch: 4 },
                Admin::FreezeStray { group: C, unit: U, epoch: 4 },
                Admin::Release { group: C, unit: U, home: DcId(2), epoch: 4 },
            ]
        );
        for etcd in [&hm.intents, &hm.arrivals] {
            assert_eq!(etcd.get(&hm.keys.move_key(U)).await.unwrap(), None);
        }

        // 2. Aborted move (`undone`): restored source `C` holds `KEY` as `Inactive`.
        let mut m = mover("src-inactive-abort");
        m.src.restored.insert(A, C);
        m.src.voters.insert(C, vec![NodeId(5)]);
        lock(&m.src.leader).insert(C, NodeId(5));
        m.intents.put(&m.keys.map_key(KEY.vshard()), &plinth_directory::keys::map_value(C, MapEpoch(2))).await.unwrap();
        m.src.says.push((
            Admin::Unfreeze { group: C, unit: U, epoch: 4 },
            "Invalid(\"unfreeze to epoch 4 needs a frozen or active key at a lower epoch; found Some((Inactive, 2))\")".into(),
        ));
        crashed(&m, 1, 4).await;
        assert_eq!(m.recover().await, vec![(U, Ok(Outcome::Aborted(DirEpoch(4))))]);
        assert!(m.src.steps().contains(&Admin::Activate { group: C, unit: U, epoch: 4 }), "{:?}", m.src.steps());
        assert!(m.dst.steps().contains(&Admin::DropImport { group: B, unit: U, epoch: 4 }), "{:?}", m.dst.steps());
        assert!(!m.dir.home(KEY).await.unwrap().moving);
        assert_eq!(recorded(&m).await, [false, false]);
    }

    /// Once a committed home move has recorded `arrived/<key>` at a higher
    /// epoch in the target DC's etcd, a lingering `moves/<key>` record (before
    /// `forget` deletes it) must not make `keys_elsewhere` emit a `LeftKey`
    /// that would delete the newly-imported key on target restore when
    /// `unit.epoch() < intent.epoch`. Nor may `moves/<key>` downgrade a newer
    /// `left/<key>` note (e.g. written by `note_abandoned_import` before
    /// `forget`).
    #[tokio::test]
    async fn keys_elsewhere_skips_arrived_move_and_does_not_downgrade_left_note() {
        // 1. Committed move paused after `note_arrived` (and before `forget`):
        // `arrived/<key>` at epoch 4 supersedes the lingering `moves/<key>` at
        // epoch 3, so `keys_elsewhere` must not emit a `LeftKey` for it.
        let m = mover("arrived-elsewhere");
        let release = Admin::Release { group: A, unit: U, home: DcId(2), epoch: 4 };
        lock(&m.src.refuse).push(release);
        crashed(&m, 2, 4).await;
        assert!(m.recover().await[0].1.is_err());
        assert_eq!(arrived_keys(&m.arrivals, &m.keys).await, Ok(vec![(KEY, DirEpoch(4))]));
        assert!(m.arrivals.get(&m.keys.move_key(U)).await.unwrap().is_some());
        assert_eq!(
            keys_elsewhere(&m.arrivals, &m.keys, DcId(2)).await,
            Ok(vec![]),
            "arrived/<key> at epoch 4 must keep lingering moves/<key> out of keys_elsewhere"
        );

        // 2. An older `arrived/<key>` at `<= intent.epoch` does not suppress an
        // in-flight incoming move's `LeftKey`.
        let etcd = MemCoord::new();
        let keys = EtcdKeys::default();
        etcd.put(&keys.move_key(U), "from=1;to=9;epoch=3;fromdc=1;todc=2;dir=app").await.unwrap();
        etcd.put(&arrived_key(&keys, KEY), &arrived_value(DirEpoch(3))).await.unwrap();
        let began = LeftKey { key: KEY, dc: DcId(1), epoch: DirEpoch(3) };
        assert_eq!(keys_elsewhere(&etcd, &keys, DcId(2)).await, Ok(vec![began]));

        // 3. A newer `left/<key>` at `> intent.epoch` (e.g. written by
        // `note_abandoned_import` before `forget`) must not be downgraded to
        // `intent.epoch`.
        let aborted = LeftKey { key: KEY, dc: DcId(1), epoch: DirEpoch(4) };
        etcd.put(&keys.left_key(KEY), &left_value(&aborted)).await.unwrap();
        assert_eq!(keys_elsewhere(&etcd, &keys, DcId(2)).await, Ok(vec![aborted]));
    }

    /// `HomeMover::prepare` must verify both `intents` and `arrivals` still
    /// hold this move's intent before sending `Admin::Import`: if an aborted
    /// move was superseded (e.g. by a move to a third DC) or etcd refuses the
    /// intent CAS, `prepare` must abort without importing an orphaned `Inactive`
    /// key into the target group.
    #[tokio::test]
    async fn prepare_aborts_before_import_when_move_intent_is_gone_or_changed() {
        struct SharedDir(Arc<MemDirectory>);

        impl Directory for SharedDir {
            async fn home(&self, key: Key) -> Result<Home, plinth_directory::DirError> {
                self.0.home(key).await
            }
            async fn cas_home(&self, key: Key, expected: (DcId, DirEpoch), new: (DcId, DirEpoch)) -> Result<bool, plinth_directory::DirError> {
                self.0.cas_home(key, expected, new).await
            }
            async fn set_moving(&self, key: Key, moving: bool) -> Result<(), plinth_directory::DirError> {
                self.0.set_moving(key, moving).await
            }
        }

        struct RaceHook {
            intents: Option<Arc<MemCoord>>,
            arrivals: Option<Arc<MemCoord>>,
            dir: Arc<MemDirectory>,
            move_key: String,
        }

        struct ExportRaceCluster {
            inner: FakeCluster,
            hook: Option<RaceHook>,
        }

        impl Cluster for ExportRaceCluster {
            async fn step_on(&self, node: NodeId, admin: Admin) -> Result<(), String> {
                self.inner.step_on(node, admin).await
            }
            async fn export_on(&self, node: NodeId, step: Admin, key: String) -> Result<ObjectRef, String> {
                let obj = self.inner.export_on(node, step, key).await?;
                if let Some(h) = &self.hook {
                    if let Some(intents) = &h.intents {
                        intents.delete(&h.move_key).await.unwrap();
                    }
                    if let Some(arrivals) = &h.arrivals {
                        arrivals.delete(&h.move_key).await.unwrap();
                    }
                    h.dir.set(KEY, Home { dc: DcId(3), epoch: DirEpoch(5), moving: false });
                }
                Ok(obj)
            }
            async fn restore_base_on(&self, node: NodeId, from: GroupId, to: GroupId, replaces: Option<GroupId>) -> Result<crate::proto::SnapEnd, String> {
                self.inner.restore_base_on(node, from, to, replaces).await
            }
            async fn free_group_on(&self, node: NodeId, ask: crate::proto::FreeId) -> Result<GroupId, String> {
                self.inner.free_group_on(node, ask).await
            }
            async fn status_of(&self, node: NodeId) -> Result<Vec<plinth_core::control::GroupStatus>, String> {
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

        // 1. Slow mover aborted and superseded by a move to DC 3 while exporting:
        // neither a missing source intent nor a missing target intent may reach
        // `Admin::Import`.
        for (name, drop_intents) in [("intents-gone", true), ("arrivals-gone", false)] {
            let keys = EtcdKeys::default();
            let intents = Arc::new(MemCoord::new());
            let arrivals = Arc::new(MemCoord::new());
            let dir = Arc::new(MemDirectory::new(DcId(1)));
            intents.seed(&keys.map_key(KEY.vshard()), &plinth_directory::keys::map_value(A, MapEpoch(1)));
            arrivals.seed(&keys.map_key(KEY.vshard()), &plinth_directory::keys::map_value(B, MapEpoch(1)));
            dir.set(KEY, Home { dc: DcId(1), epoch: DirEpoch(3), moving: false });
            let hook = RaceHook {
                intents: drop_intents.then(|| intents.clone()),
                arrivals: Some(arrivals.clone()),
                dir: dir.clone(),
                move_key: keys.move_key(U),
            };
            let scratch = std::env::temp_dir().join(format!("plinth-home-prepare-{name}-{}", std::process::id()));
            let hm = HomeMover {
                src: ExportRaceCluster { inner: fake(A, 1), hook: Some(hook) },
                dst: ExportRaceCluster { inner: fake(B, 2), hook: None },
                src_dc: DcId(1),
                dst_dc: DcId(2),
                intents,
                arrivals,
                keys,
                dir: SharedDir(dir),
                src_store: Arc::new(MemStore::new(DcId(1))),
                dst_store: Arc::new(MemStore::new(DcId(2))),
                scratch: scratch.to_string_lossy().to_string(),
                reader: FAKE,
                step_timeout: Duration::ZERO,
            };
            let o = export_object(&export_key(B, U, 4));
            hm.dst_store.insert(&o.key, EXPORT_BYTES.to_vec());
            let err = hm.move_key(KEY, A, B).await.unwrap_err();
            assert!(err.contains("stale"), "{name}: {err}");
            assert!(
                hm.dst.inner.steps().is_empty(),
                "{name}: stale mover must not Import into target: {:?}",
                hm.dst.inner.steps()
            );
            assert_eq!(left_keys(&hm.arrivals, &hm.keys).await, Ok(vec![]), "{name}");
            assert_eq!(hm.intents.get(&hm.keys.move_key(U)).await.unwrap(), None, "{name}");
            assert_eq!(hm.arrivals.get(&hm.keys.move_key(U)).await.unwrap(), None, "{name}");
        }

        // 2. An etcd CAS error on `intents` before `Admin::Import` aborts cleanly
        // without importing or recording a spurious `left/<key>` note.
        let m = mover("prepare-intents-cas-err");
        let o = export_object(&export_key(B, U, 4));
        m.dst_store.insert(&o.key, EXPORT_BYTES.to_vec());
        m.intents.fail_cas_after(1);
        assert_eq!(m.move_key(KEY, A, B).await, Ok(Outcome::Aborted(DirEpoch(4))));
        assert!(
            !m.dst.steps().iter().any(|s| matches!(s, Admin::Import { .. })),
            "intents CAS error before Import must abort without importing: {:?}",
            m.dst.steps()
        );
        assert_eq!(left_keys(&m.arrivals, &m.keys).await, Ok(vec![]));
        assert_eq!(recorded(&m).await, [false, false]);

        // 3. An etcd CAS error on `arrivals` before `Admin::Import` also aborts
        // cleanly without importing and forgets both move records.
        let m = mover("prepare-arrivals-cas-err");
        let o = export_object(&export_key(B, U, 4));
        m.dst_store.insert(&o.key, EXPORT_BYTES.to_vec());
        m.arrivals.fail_cas_after(1);
        assert_eq!(m.move_key(KEY, A, B).await, Ok(Outcome::Aborted(DirEpoch(4))));
        assert!(
            !m.dst.steps().iter().any(|s| matches!(s, Admin::Import { .. })),
            "arrivals CAS error before Import must abort without importing: {:?}",
            m.dst.steps()
        );
        assert_eq!(left_keys(&m.arrivals, &m.keys).await, Ok(vec![]));
        assert_eq!(recorded(&m).await, [false, false]);
    }
}
