//! Shard and home moves: the move commands and the export
//! file that carries a unit (a vshard or one key) to its new group.
//!
//! Safety rule: a unit is served only while it is `Active` in this log.
//! `Freeze` stops serving; `Import` loads the export as `Inactive`;
//! `Activate`/`Unfreeze` need an epoch strictly above the unit's last one
//! (they follow the map or directory compare-and-swap); `Release` and
//! `DropImport` drop it. `Freeze`, `Release` and `DropImport` carry the
//! move's epoch (the one its `Activate` or `Unfreeze` uses) and are refused
//! once the unit holds that epoch or a later one, so a stale mover's step
//! cannot touch a move that was already decided. `Freeze` notes the move's
//! epoch, and only that move exports the unit: a leader cut off since an
//! earlier move's freeze lacks what the unit took after that move was given
//! up.
//!
//! Delivery streams are group state and do not move: the old
//! group keeps delivering what it sequenced for the unit (`Freeze` notes
//! those stream positions), and the new group holds the unit's new entries
//! under `HeldKey::Src` until the old group answers that it is drained. A frozen or imported unit never changes (slices,
//! deliveries and schedules skip or refuse it), so a chunked export
//! is consistent. `Freeze` first writes a closing slice, so a frozen unit
//! holds nothing in RAM but its headers, and every warm record and index
//! run it refers to is in a closed segment (uploaded before the export is,
//! as for a snapshot). An `Activate` without an import creates an empty vshard
//! only if this log has never seen it: the bootstrap of a new cluster, and
//! never a stale step of an old mover.
//!
//! Export file: records (see `codec`) `header, [delta], [vshard], key...,
//! end`. Key records use the snapshot key format.
//!
//! Live vshard moves (item 38): a **base** is exported while the vshard is
//! still served. It is a fuzzy copy: each key as of some index at or after
//! the base began, and keys with data waiting for a slice are left out.
//! After `Freeze`, a **delta** (the `delta` record names the base's index)
//! carries every key of the vshard changed after that index, as a key
//! record or a tombstone (`State::changed_since`), plus the vshard record.
//! A key changed after the base began, or left out of it, is changed again
//! later: at the latest by the closing slice of the freeze. So base plus
//! delta equal the frozen vshard. The target imports the base as usual
//! (`Import`, inactive) and applies the delta with `ImportDelta`, which is
//! refused unless its import is still the one that move's base made (same
//! source group and source epoch, below the move's).

use std::collections::VecDeque;

use plinth_core::cmd::{CoreCmdRef, HeldKey, LogCmd, MoveCmd, ObjectRef};
use plinth_core::{DcId, GroupId, Key, LeftKey, MoveUnit, StreamKey, StreamSeq, VShardId};
use plinth_wire::DecodeError;

use crate::hooks::ShellEngine;
use crate::store::UnitStatus;
use crate::codec::*;
use crate::snapshot::{key_record, decode_key_record, end_record, get_bkey, REC_KEY, REC_END, REC_TOMB};
use crate::store::{bkey, BKey, Unit};
use crate::streams::{unit_has, unit_vshard, Held, Mark, VShard};
use crate::core_apply::Ctx;
use crate::{Effects, ImportNeed, MoveEvent, State};
use plinth_core::engine::{CoreError, CoreReply};

const REC_EXP_HEADER: u8 = 10;
const REC_EXP_VSHARD: u8 = 11;
/// A delta export: the index of the base it applies on.
const REC_EXP_DELTA: u8 = 12;
const EXP_MAGIC: &[u8; 4] = b"MSEX";
// Version 12: the engines' unit encodings it was last raised for.
const EXP_VERSION: u8 = 13;

fn done0() -> CoreReply {
    Ok(())
}

fn invalid(msg: &str) -> CoreReply {
    Err(CoreError::Invalid(msg.to_string()))
}

/// A running export.
pub(crate) struct ExportRun {
    /// The unit exported (its units stay in RAM while it runs).
    pub(crate) unit: MoveUnit,
    /// Encoded records not yet returned.
    head: Vec<u8>,
    /// Keys still to write, in key order.
    keys: VecDeque<BKey>,
    /// Key records written.
    count: u64,
    /// The end record was written.
    ended: bool,
    /// A base (item 38): keys with data waiting for a slice are left out.
    skip_pending: bool,
    /// A delta (item 38): a listed key that is gone is written as a
    /// tombstone.
    delta: bool,
}

/// An import being staged before its `Import` command applies.
pub struct Staged<U> {
    unit: MoveUnit,
    /// The group the export came from (its header).
    from: GroupId,
    stream: RecordStream,
    crc: u32,
    len: u64,
    header: bool,
    /// A delta export: the base's index (item 38).
    delta: Option<plinth_core::LogIndex>,
    vshard: Option<VShard>,
    keys: Vec<(BKey, U)>,
    /// A delta's removed keys.
    tombs: Vec<BKey>,
    /// The last key or tombstone key read (records come in key order).
    last: Option<BKey>,
    ended: bool,
    /// `(crc, len)` once finished and checked.
    ready: Option<(u32, u64)>,
    ram: usize,
}

impl<U: Unit> Staged<U> {
    /// Staging for an import of `unit`, empty.
    pub fn new(unit: MoveUnit) -> Self {
        Self {
            unit,
            from: GroupId(0),
            stream: RecordStream::default(),
            crc: 0,
            len: 0,
            header: false,
            delta: None,
            vshard: None,
            keys: Vec::new(),
            tombs: Vec::new(),
            last: None,
            ended: false,
            ready: None,
            ram: 0,
        }
    }

    /// True if it is the whole export `object` of `unit`.
    pub(crate) fn is_of(&self, unit: MoveUnit, object: &ObjectRef) -> bool {
        self.unit == unit && self.ready == Some((object.crc, object.len))
    }

    /// Estimated RAM held by the staged data.
    pub fn ram(&self) -> usize {
        self.ram
    }

    fn take_record(&mut self, payload: &[u8]) -> Result<(), DecodeError> {
        if self.ended {
            return Err(DecodeError::Invalid("record after the end of the export"));
        }
        let mut d = Dec::new(payload);
        match d.u8()? {
            REC_EXP_HEADER => {
                if self.header || d.u8()? != EXP_MAGIC[0] || d.u8()? != EXP_MAGIC[1] || d.u8()? != EXP_MAGIC[2] || d.u8()? != EXP_MAGIC[3] {
                    return Err(DecodeError::Invalid("export header"));
                }
                if d.u8()? != EXP_VERSION {
                    return Err(DecodeError::Invalid("export version"));
                }
                if get_unit(&mut d)? != self.unit {
                    return Err(DecodeError::Invalid("export of another unit"));
                }
                self.from = GroupId(d.u64()?);
                let _source_index = get_index(&mut d)?;
                self.header = true;
            }
            REC_EXP_DELTA => {
                if !self.header || self.delta.is_some() || self.vshard.is_some() || !matches!(self.unit, MoveUnit::VShard(_)) {
                    return Err(DecodeError::Invalid("unexpected delta record"));
                }
                self.delta = Some(get_index(&mut d)?);
            }
            REC_EXP_VSHARD => {
                let v = VShardId(d.u16()?);
                if !self.header || self.vshard.is_some() || self.unit != MoveUnit::VShard(v) {
                    return Err(DecodeError::Invalid("unexpected vshard record"));
                }
                let vs = VShard::decode(&mut d)?;
                self.ram += vs.fixed_ram();
                self.vshard = Some(vs);
            }
            REC_KEY => {
                let needs_vshard = matches!(self.unit, MoveUnit::VShard(_));
                if !self.header || (needs_vshard && self.vshard.is_none()) {
                    return Err(DecodeError::Invalid("key record before the header"));
                }
                let (k, b) = decode_key_record::<U>(&mut d)?;
                let belongs = match self.unit {
                    MoveUnit::VShard(v) => k.0 == v,
                    MoveUnit::Key(key) => k == bkey(key),
                };
                if !belongs || self.last.is_some_and(|last| last >= k) {
                    return Err(DecodeError::Invalid("key record out of place"));
                }
                self.ram += b.ram();
                self.last = Some(k);
                self.keys.push((k, b));
            }
            REC_TOMB => {
                let k = get_bkey(&mut d)?;
                let in_unit = matches!(self.unit, MoveUnit::VShard(v) if k.0 == v);
                if self.delta.is_none() || self.vshard.is_none() || !in_unit || self.last.is_some_and(|last| last >= k) {
                    return Err(DecodeError::Invalid("tombstone out of place"));
                }
                self.last = Some(k);
                self.tombs.push(k);
            }
            REC_END => {
                let _index = get_index(&mut d)?;
                let count = d.u64()?;
                if count != (self.keys.len() + self.tombs.len()) as u64 {
                    return Err(DecodeError::Invalid("export key count"));
                }
                self.ended = true;
            }
            tag => {
                // A record of the unit read last (an engine's extra record);
                // it may change that unit's size.
                let before = self.keys.last().map_or(0, |(_, b)| b.ram());
                if !U::import_extra(tag, &mut d, self.keys.last_mut().map(|(k, b)| (*k, b)))? {
                    return Err(DecodeError::BadTag { what: "export record", tag });
                }
                let after = self.keys.last().map_or(0, |(_, b)| b.ram());
                self.ram = self.ram.saturating_sub(before) + after;
            }
        }
        d.finish()
    }
}

/// The units of an export, read whole (`snapfile::export_blocks`).
pub fn export_units<U: Unit>(unit: MoveUnit, export: &[u8]) -> Result<Vec<(BKey, U)>, DecodeError> {
    let mut st = Staged::new(unit);
    st.stream.push(export);
    while let Some(payload) = st.stream.next()? {
        st.take_record(&payload)?;
    }
    if !st.stream.is_empty() || !st.ended {
        return Err(DecodeError::Truncated);
    }
    Ok(st.keys)
}

impl<E: ShellEngine> State<E> {
    // ----- move commands -------------------------------------------------------

    pub(crate) fn apply_move(&mut self, ctx: Ctx, m: &MoveCmd, fx: &mut Effects<E>) -> CoreReply {
        match m {
            MoveCmd::Freeze { unit, epoch } => self.freeze(ctx, *unit, *epoch, false, fx),
            MoveCmd::Import { unit, object } => {
                let r = self.import(*unit, object);
                self.import_stage_drop(*unit, object);
                // Index lookups in flight do not know the new keys.
                self.sh.data_gen = self.sh.data_gen.wrapping_add(1);
                r
            }
            MoveCmd::ImportDelta { unit, object, epoch } => {
                let r = self.import_delta(*unit, object, *epoch);
                self.import_stage_drop(*unit, object);
                // Index lookups in flight do not know the replaced keys.
                self.sh.data_gen = self.sh.data_gen.wrapping_add(1);
                r
            }
            MoveCmd::Activate { unit, epoch } => self.activate(*unit, *epoch, fx),
            MoveCmd::Release { unit, home, epoch } => self.release(*unit, *home, *epoch, fx),
            MoveCmd::Unfreeze { unit, epoch } => self.unfreeze(*unit, *epoch, fx),
            MoveCmd::DropImport { unit, epoch } => self.drop_import(*unit, *epoch, fx),
            MoveCmd::FreezeStray { unit, epoch } => self.freeze(ctx, *unit, *epoch, true, fx),
        }
    }

    /// The vshard of a key unit must be served here.
    fn key_unit_vshard_active(&self, key: Key) -> bool {
        self.sh.vshards.get(&key.vshard()).is_some_and(|v| v.status == UnitStatus::Active)
    }

    /// The unit's epoch here (a key never written: 0), if known.
    pub fn unit_epoch(&self, unit: MoveUnit) -> Option<u64> {
        match unit {
            MoveUnit::VShard(v) => self.sh.vshards.get(&v).map(|vs| vs.epoch),
            MoveUnit::Key(key) => Some(self.sh.units.get(&bkey(key)).map_or(0, |b| b.epoch())),
        }
    }

    /// A step of the move to `epoch` is stale once the unit holds
    /// that epoch or a later one (the move was decided already).
    fn stale_step(&self, unit: MoveUnit, epoch: u64) -> bool {
        self.unit_epoch(unit).is_some_and(|e| e >= epoch)
    }

    /// Stop serving a unit for the move to `epoch`. Refused if it is not
    /// active here or the step is stale; a repeat freeze answers Ok and only
    /// notes a later move's epoch. A closing slice runs first (see the module
    /// docs), then the unit's stream positions are noted (`drained`).
    /// `gone`: a unit that left after the state this group was restored from
    /// (`MoveCmd::FreezeStray`). What a move has to wait for was over when the
    /// old group let a vshard go, so it refuses nothing here: a key frozen in
    /// that state goes with the vshard, and entries held in it go on. A key's
    /// move may still be undone: its entries go on with its `Release`.
    fn freeze(&mut self, ctx: Ctx, unit: MoveUnit, epoch: u64, gone: bool, fx: &mut Effects<E>) -> CoreReply {
        // For an ordinary `Freeze` (unlike `FreezeStray`, which `cluster::came`
        // uses to check whether a restored target already holds a move's
        // import at `epoch`), an unactivated `Inactive` import must report
        // `"cannot be frozen"` rather than `"stale freeze"` even when its
        // exported epoch is `>= epoch`.
        if !gone && self.unit_inactive(unit) {
            return invalid(match unit {
                MoveUnit::VShard(_) => "an imported vshard cannot be frozen",
                MoveUnit::Key(_) => "an imported key cannot be frozen",
            });
        }
        if self.stale_step(unit, epoch) {
            return invalid("stale freeze: the unit has the move's epoch already");
        }
        let waits = || invalid("entries of the unit still wait for an earlier move");
        match unit {
            MoveUnit::VShard(v) => {
                match self.sh.vshards.get(&v).map(|vs| vs.status) {
                    None => return invalid("unknown vshard"),
                    Some(UnitStatus::Frozen) => return self.frozen_again(unit, epoch),
                    Some(UnitStatus::Inactive) => return invalid("an imported vshard cannot be frozen"),
                    Some(UnitStatus::Active) if !gone && self.waits_for_last_move(unit) => return waits(),
                    Some(UnitStatus::Active) => {}
                }
                // A key frozen for its home move: the steps that end that
                // move come to this group, so the key's vshard stays until
                // then. The vshard's move aborts and is tried again.
                let frozen = |k: Key| k.vshard() == v && self.sh.units.status_of(bkey(k)) == Some(UnitStatus::Frozen);
                if !gone && self.sh.outbox.streams.marks.keys().any(|u| matches!(*u, MoveUnit::Key(k) if frozen(k))) {
                    return invalid("a key of the vshard is moving to another DC");
                }
                if !self.slice_now(ctx, true, fx) {
                    return Err(CoreError::RetryLater { ms: 1 });
                }
                if gone {
                    self.end_waits(v, fx);
                }
                if let Some(vs) = self.sh.vshards.get_mut(&v) {
                    vs.status = UnitStatus::Frozen;
                }
            }
            MoveUnit::Key(key) => {
                // That state may be from inside a move of the vshard that was
                // given up since, or an incoming move not yet activated.
                let here = self.key_unit_vshard_active(key) || gone && self.sh.vshards.contains_key(&key.vshard());
                if !here {
                    return Err(CoreError::Moved { epoch: self.sh.map_epoch });
                }
                // Check for an unactivated import before `vs.away`: a key that
                // previously left this DC and then had an aborted move back
                // keeps both its `away` note and its `Inactive` import until
                // `DropImport` clears the import and its `HeldKey::Src`.
                if self.sh.units.status_of(bkey(key)) == Some(UnitStatus::Inactive) {
                    return invalid("an imported key cannot be frozen");
                }
                if self.sh.vshards.get(&key.vshard()).is_some_and(|v| v.away.contains_key(&key)) {
                    return Err(CoreError::WrongDc);
                }
                match self.sh.units.get(&bkey(key)).map(|b| b.status()) {
                    Some(UnitStatus::Frozen) => return self.frozen_again(unit, epoch),
                    Some(UnitStatus::Inactive) => return invalid("an imported key cannot be frozen"),
                    _ if !gone && self.waits_for_last_move(unit) => return waits(),
                    // A key never written is frozen too: its export is an empty key.
                    Some(UnitStatus::Active) | None => {
                        if !self.slice_now(ctx, true, fx) {
                            return Err(CoreError::RetryLater { ms: 1 });
                        }
                        self.sh.units.edit(bkey(key), |b| b.set_status(UnitStatus::Frozen));
                    }
                }
            }
        }
        self.mark_unit(unit, epoch);
        fx.moves.push(MoveEvent::Frozen(unit));
        done0()
    }

    /// The entries that wait in `v` for the group it, or a key of it, came from
    /// go on.
    fn end_waits(&mut self, v: VShardId, fx: &mut Effects<E>) {
        let of_v = |k: &HeldKey| match *k {
            HeldKey::Src(u) if unit_vshard(u) == v => Some(u),
            _ => None,
        };
        let units: Vec<MoveUnit> = self.sh.outbox.streams.held.keys().filter_map(of_v).collect();
        self.sh.outbox.let_go(&units, &mut fx.outbox);
    }

    /// Note what `unit`, gone or going with the move to `epoch`, has in flight.
    fn mark_unit(&mut self, unit: MoveUnit, epoch: u64) {
        let at = self.unit_marks(unit);
        self.sh.outbox.streams.marks.insert(unit, Mark { epoch, at });
    }

    /// A freeze of a unit frozen already: a repeat, or a later move's.
    fn frozen_again(&mut self, unit: MoveUnit, epoch: u64) -> CoreReply {
        if let Some(m) = self.sh.outbox.streams.marks.get_mut(&unit) {
            m.epoch = m.epoch.max(epoch);
        }
        done0()
    }

    /// True if entries of `unit` (or of a key in it) wait under a source
    /// hold for the group it last came from to be drained. Only a group
    /// serving the unit requeues them, and the unit's next group waits
    /// for them to leave here: frozen now, neither would ever go on (sim
    /// seed 420). The freeze is refused, so the move aborts and is tried
    /// again once they were requeued.
    fn waits_for_last_move(&self, unit: MoveUnit) -> bool {
        self.sh.outbox.streams.held.keys().any(|k| match *k {
            HeldKey::Src(MoveUnit::Key(b)) => unit_has(unit, b),
            HeldKey::Src(held) => held == unit,
            HeldKey::Dst(..) | HeldKey::Dc(_) => false,
        })
    }

    /// Per outbox stream with entries in flight, the last one that may be
    /// `unit`'s: its newest in RAM, else the newest on disk (a spilled entry
    /// keeps no source key). O(entries in RAM): run once per freeze.
    fn unit_marks(&self, unit: MoveUnit) -> Vec<(StreamKey, StreamSeq)> {
        let mut marks: Vec<(StreamKey, StreamSeq)> = self
            .sh.outbox.streams
            .out
            .iter()
            .filter_map(|(k, s)| {
                let ram = s.entries.iter().rev().find(|e| e.src.is_none_or(|b| unit_has(unit, b))).map(|e| e.entry.seq);
                let last = ram.or(s.spilled.back().map(|r| r.last))?;
                (last > s.applied).then_some((*k, last))
            })
            .collect();
        marks.sort_unstable();
        marks
    }

    /// True if `object` is the export the inactive import of `unit` here
    /// came from (of a live move: its delta, once that is applied). Its step
    /// is done then: a repeat has nothing to do. The step of a `delta` is not
    /// done while the import lacks it, whatever the base was: the two may
    /// have the same bytes.
    pub(crate) fn imported_impl(&self, unit: MoveUnit, object: &ObjectRef, delta: bool) -> bool {
        let lacks = matches!(unit, MoveUnit::VShard(v) if self.sh.vshards.get(&v).is_some_and(|vs| vs.lacks_delta));
        self.unit_inactive(unit)
            && !(delta && lacks)
            && self.sh.outbox.streams.held.get(&HeldKey::Src(unit)).is_some_and(|h| h.object == Some((object.crc, object.len)))
    }

    fn unit_inactive(&self, unit: MoveUnit) -> bool {
        match unit {
            MoveUnit::VShard(v) => self.sh.vshards.get(&v).is_some_and(|vs| vs.status == UnitStatus::Inactive),
            MoveUnit::Key(key) => self.sh.units.status_of(bkey(key)) == Some(UnitStatus::Inactive),
        }
    }

    /// The staged copy of `object` for `unit`, once it is whole.
    fn staged(&self, unit: MoveUnit, object: &ObjectRef) -> Option<&Staged<E::Unit>> {
        self.sh.staged.as_ref().filter(|s| s.is_of(unit, object))
    }

    /// Whether this group takes an import of `unit` now, or why not. Its
    /// `Import` says the same before it looks at the export.
    pub fn import_allowed(&self, unit: MoveUnit) -> CoreReply {
        self.import_allowed_check(unit, false)
    }

    fn import_allowed_check(&self, unit: MoveUnit, loaded: bool) -> CoreReply {
        match unit {
            MoveUnit::VShard(v) => {
                if self.sh.vshards.contains_key(&v) {
                    return invalid("vshard already present");
                }
            }
            MoveUnit::Key(key) => {
                if !self.key_unit_vshard_active(key) {
                    return Err(CoreError::Moved { epoch: self.sh.map_epoch });
                }
                let present = if loaded { self.sh.units.get(&bkey(key)) } else { self.sh.units.get_in_ram(&bkey(key)) };
                if present.is_some_and(|b| !b.is_blank() || b.status() != UnitStatus::Active || b.epoch() != 0) {
                    return invalid("key already present");
                }
            }
        }
        // The unit came back before the entries held for its earlier move
        // left: a new key would drop them and the old group's wait.
        // Refused; the mover retries once they are requeued.
        if self.sh.outbox.streams.held.contains_key(&HeldKey::Src(unit)) {
            return invalid("entries of the unit still wait for an earlier move");
        }
        done0()
    }

    fn import(&mut self, unit: MoveUnit, object: &ObjectRef) -> CoreReply {
        if self.imported_impl(unit, object, false) {
            return done0();
        }
        self.import_allowed_check(unit, true)?;
        let Some(staged) = self.sh.staged.take_if(|s| s.is_of(unit, object)) else {
            return invalid("import not staged");
        };
        if staged.delta.is_some() {
            return invalid("a delta export is applied by ImportDelta");
        }
        if let MoveUnit::VShard(v) = unit {
            let Some(mut vs) = staged.vshard else {
                return invalid("export without a vshard record");
            };
            // Exported while it was served: the base of a live move.
            vs.lacks_delta = vs.status == UnitStatus::Active;
            vs.status = UnitStatus::Inactive;
            self.sh.meta_bytes += vs.fixed_ram();
            self.sh.vshards.insert(v, vs);
            self.sh.seen.insert(v);
        }
        // A key's moved-to note stays until it activates: an
        // aborted move back keeps naming the key's real home.
        // The unit's new entries wait until its old group is drained.
        self.sh.outbox.streams.held.insert(HeldKey::Src(unit), Held { from: Some(staged.from), object: staged.ready, ..Held::default() });
        for (k, mut b) in staged.keys {
            if matches!(unit, MoveUnit::Key(_)) {
                b.set_status(UnitStatus::Inactive);
            }
            self.eng.unit_imported(k, &b);
            self.sh.units.insert(k, b);
        }
        done0()
    }

    /// Apply a staged delta to the inactive vshard its base made (item 38).
    /// Refused unless the import here is the one this move's base made:
    /// the delta was exported at the import's epoch (bases and deltas of
    /// one move share the source's epoch; another move's are at another)
    /// from the import's source group, and the move's epoch is above it.
    fn import_delta(&mut self, unit: MoveUnit, object: &ObjectRef, epoch: u64) -> CoreReply {
        if self.imported_impl(unit, object, true) {
            return done0();
        }
        let Some(st) = self.staged(unit, object) else { return invalid("delta not staged") };
        let MoveUnit::VShard(v) = unit else {
            return invalid("only a vshard moves live");
        };
        let (Some(_), Some(delta_vs)) = (st.delta, st.vshard.as_ref()) else {
            return invalid("not a delta export");
        };
        let Some(vs) = self.sh.vshards.get(&v) else {
            return invalid("no import of the vshard here");
        };
        if vs.status != UnitStatus::Inactive {
            return invalid("a delta applies to an inactive import only");
        }
        // The import here came from a base exported at `vs.epoch`; a delta
        // exported at another epoch belongs to another move's base (a
        // stale mover's), and the move's epoch is above both.
        if epoch <= vs.epoch || delta_vs.epoch != vs.epoch {
            return invalid("the delta is for another move than the import here");
        }
        if self.sh.outbox.streams.held.get(&HeldKey::Src(unit)).and_then(|h| h.from) != Some(st.from) {
            return invalid("the delta comes from another group than the import here");
        }
        let Some(st) = self.sh.staged.take() else { return invalid("delta not staged") };
        if let (Some(vs), Some(new)) = (self.sh.vshards.get_mut(&v), st.vshard) {
            let before = vs.fixed_ram();
            vs.away = new.away;
            vs.lacks_delta = false;
            self.sh.meta_bytes = self.sh.meta_bytes.saturating_sub(before).saturating_add(vs.fixed_ram());
        }
        if let Some(h) = self.sh.outbox.streams.held.get_mut(&HeldKey::Src(unit)) {
            h.object = st.ready;
        }
        for k in st.tombs {
            self.unschedule(k);
            self.sh.units.remove(k);
        }
        for (k, b) in st.keys {
            self.unschedule(k);
            self.eng.unit_imported(k, &b);
            self.sh.units.insert(k, b);
        }
        done0()
    }

    /// Key `k` is about to be replaced or removed by an import: the
    /// engine forgets what it derived from it.
    fn unschedule(&mut self, k: BKey) {
        if let Some(b) = self.sh.units.get(&k) {
            self.eng.unit_replaced(k, b);
        }
    }

    fn activate(&mut self, unit: MoveUnit, epoch: u64, fx: &mut Effects<E>) -> CoreReply {
        match unit {
            MoveUnit::VShard(v) => match self.sh.vshards.get_mut(&v) {
                Some(vs) if vs.status == UnitStatus::Active && vs.epoch == epoch => return done0(),
                Some(vs) if vs.status == UnitStatus::Inactive && epoch > vs.epoch => {
                    vs.status = UnitStatus::Active;
                    vs.epoch = epoch;
                    vs.lacks_delta = false;
                }
                Some(_) => return invalid("activate needs an imported unit and a higher epoch"),
                None if !self.sh.seen.contains(&v) => {
                    let vs = VShard::new(UnitStatus::Active, epoch);
                    self.sh.meta_bytes += vs.fixed_ram();
                    self.sh.vshards.insert(v, vs);
                    self.sh.seen.insert(v);
                }
                None => return invalid("stale activate: vshard was here before"),
            },
            MoveUnit::Key(key) => {
                if !self.key_unit_vshard_active(key) {
                    return Err(CoreError::Moved { epoch: self.sh.map_epoch });
                }
                match self.sh.units.get(&bkey(key)).map(|b| (b.status(), b.epoch())) {
                    Some((UnitStatus::Active, e)) if e == epoch => return done0(),
                    Some((UnitStatus::Inactive, e)) if epoch > e => {
                        self.sh.units.edit(bkey(key), |b| {
                            b.set_status(UnitStatus::Active);
                            b.set_epoch(epoch);
                        });
                        // Served here now: its old home's note goes.
                        if let Some(vs) = self.sh.vshards.get_mut(&key.vshard()) {
                            let before = vs.fixed_ram();
                            vs.away.remove(&key);
                            self.sh.meta_bytes = self.sh.meta_bytes.saturating_sub(before).saturating_add(vs.fixed_ram());
                        }
                    }
                    // The mover knows this text (`plinth-helper` homemove.rs).
                    _ => return invalid("activate needs an imported key and a higher epoch"),
                }
            }
        }
        fx.moves.push(MoveEvent::Activated(unit));
        done0()
    }

    /// Serve the unit again after the abort swap. Idempotent: a
    /// unit that is still Active (its `Freeze` never committed, e.g. the
    /// leader crashed, but the mover aborted from the map alone) takes the
    /// higher epoch. It never stopped serving, so there is no event.
    /// Refused if a later move has frozen the unit since: that one may have
    /// exported it already, and ends it.
    fn unfreeze(&mut self, unit: MoveUnit, epoch: u64, fx: &mut Effects<E>) -> CoreReply {
        if self.sh.outbox.streams.marks.get(&unit).is_some_and(|m| m.epoch > epoch) {
            return invalid("stale unfreeze: a later move has frozen the unit");
        }
        match unit {
            MoveUnit::VShard(v) => match self.sh.vshards.get_mut(&v) {
                Some(vs) if vs.status == UnitStatus::Active && vs.epoch == epoch => return done0(),
                Some(vs) if vs.status == UnitStatus::Active && vs.epoch < epoch => {
                    vs.epoch = epoch;
                    return done0();
                }
                Some(vs) if vs.status == UnitStatus::Frozen && epoch > vs.epoch => {
                    vs.status = UnitStatus::Active;
                    vs.epoch = epoch;
                }
                // `restore::serve` (`plinth-helper`) knows these texts.
                Some(vs) if vs.lacks_delta => return invalid("unfreeze found an import without its delta"),
                other => {
                    let saw = other.map(|vs| (vs.status, vs.epoch));
                    return invalid(&format!("unfreeze to epoch {epoch} needs a frozen or active unit at a lower epoch; found {saw:?}"));
                }
            },
            MoveUnit::Key(key) => {
                // The key's vshard moved to another group before the key was
                // frozen (it stays while one is): nothing to undo here, and
                // the key is served there. Refused, its home move would
                // never end.
                let Some(vs) = self.sh.vshards.get(&key.vshard()) else {
                    return done0();
                };
                if vs.status != UnitStatus::Active {
                    return Err(CoreError::Moved { epoch: self.sh.map_epoch });
                }
                let away = vs.away.contains_key(&key);
                match self.sh.units.get(&bkey(key)).map(|b| (b.status(), b.epoch())) {
                    Some((UnitStatus::Active, e)) if e == epoch => return done0(),
                    Some((UnitStatus::Active, e)) if e < epoch => {
                        self.sh.units.edit(bkey(key), |b| b.set_epoch(epoch));
                        return done0();
                    }
                    // A key never written here counts as Active at epoch 0 when
                    // its vshard is served: the blank key holds the new epoch.
                    None if !away => {
                        if epoch > 0 {
                            self.sh.units.edit(bkey(key), |b| b.set_epoch(epoch));
                        }
                        return done0();
                    }
                    Some((UnitStatus::Frozen, e)) if epoch > e => {
                        self.sh.units.edit(bkey(key), |b| {
                            b.set_status(UnitStatus::Active);
                            b.set_epoch(epoch);
                        });
                    }
                    saw => {
                        return invalid(&format!("unfreeze to epoch {epoch} needs a frozen or active key at a lower epoch; found {saw:?}"));
                    }
                }
            }
        }
        // Served here again: its entries are this group's as before.
        self.sh.outbox.streams.marks.remove(&unit);
        fx.moves.push(MoveEvent::Unfrozen(unit));
        done0()
    }

    /// Release a frozen unit. A key released here moved to DC `home`:
    /// deliveries that still arrive for it bounce back to their source,
    /// whose ack names `home`. A vshard moves within
    /// this DC, so `home` is not needed.
    fn release(&mut self, unit: MoveUnit, home: DcId, epoch: u64, fx: &mut Effects<E>) -> CoreReply {
        if self.stale_step(unit, epoch) {
            return invalid("stale release: the unit has the move's epoch already");
        }
        match unit {
            MoveUnit::VShard(v) => match self.sh.vshards.get(&v).map(|vs| vs.status) {
                None => return done0(),
                Some(UnitStatus::Frozen) => self.remove_vshard(v),
                Some(_) => return invalid("only a frozen vshard is released"),
            },
            MoveUnit::Key(key) => {
                if home == self.sh.dc {
                    // Bouncing to this DC would come back to this vshard.
                    return invalid("a key released here must move to another DC");
                }
                // A frozen key holds its vshard here: if that moved on, the key
                // was released before.
                let gone = self.sh.vshards.get(&key.vshard()).is_none_or(|vs| vs.away.contains_key(&key));
                match self.sh.units.get(&bkey(key)).map(|b| b.status()) {
                    None if gone => return done0(),
                    Some(UnitStatus::Frozen) if self.sh.vshards.contains_key(&key.vshard()) => {
                        self.remove_key(bkey(key));
                        self.note_away(key, home);
                        // Of a `FreezeStray`: over, as the move is.
                        self.sh.outbox.let_go(&[unit], &mut fx.outbox);
                    }
                    _ => return invalid("only a frozen key is released"),
                }
            }
        }
        fx.moves.push(MoveEvent::Released(unit));
        done0()
    }

    /// Whether this group, restored from an older copy, still has to let `l`
    /// go: its vshard is here, and the key neither went already nor came back.
    pub(crate) fn still_here(&self, l: &LeftKey) -> bool {
        let Some(vs) = self.sh.vshards.get(&l.key.vshard()) else { return false };
        match self.sh.units.get(&bkey(l.key)) {
            Some(b) => b.epoch() < l.epoch.0,
            None => vs.away.get(&l.key) != Some(&l.dc),
        }
    }

    /// Let `l` go whatever it is in this copy: served, frozen, an import, never
    /// written, or in a vshard not served here. The move that took it away is
    /// over, so nothing refuses it as a `Freeze` and `Release` would be.
    pub(crate) fn drop_left(&mut self, l: &LeftKey, fx: &mut Effects<E>) {
        let unit = MoveUnit::Key(l.key);
        self.mark_unit(unit, l.epoch.0);
        self.remove_key(bkey(l.key));
        self.note_away(l.key, l.dc);
        fx.moves.push(MoveEvent::Released(unit));
    }

    /// Key `key` lives in DC `home` now.
    fn note_away(&mut self, key: Key, home: DcId) {
        if let Some(vs) = self.sh.vshards.get_mut(&key.vshard()) {
            let before = vs.fixed_ram();
            vs.away.insert(key, home);
            self.sh.meta_bytes = self.sh.meta_bytes.saturating_sub(before).saturating_add(vs.fixed_ram());
        }
    }

    fn drop_import(&mut self, unit: MoveUnit, epoch: u64, fx: &mut Effects<E>) -> CoreReply {
        if self.stale_step(unit, epoch) {
            return invalid("stale drop: the import has the move's epoch already");
        }
        match unit {
            MoveUnit::VShard(v) => match self.sh.vshards.get(&v).map(|vs| vs.status) {
                None => return done0(),
                Some(UnitStatus::Inactive) => self.remove_vshard(v),
                Some(_) => return invalid("only an inactive import is dropped"),
            },
            MoveUnit::Key(key) => match self.sh.units.get(&bkey(key)).map(|b| b.status()) {
                None => return done0(),
                Some(UnitStatus::Inactive) => self.remove_key(bkey(key)),
                Some(_) => return invalid("only an inactive import is dropped"),
            },
        }
        // Never served here, so nothing was held under it.
        self.sh.outbox.streams.held.remove(&HeldKey::Src(unit));
        fx.moves.push(MoveEvent::Released(unit));
        done0()
    }

    fn remove_key(&mut self, k: BKey) {
        self.sh.units.remove(k);
        self.eng.units_removed(|dk| dk == k);
        // Index walks read their key's run list at each step: walks of a
        // removed key start over.
        self.sh.data_gen = self.sh.data_gen.wrapping_add(1);
    }

    fn remove_vshard(&mut self, v: VShardId) {
        for k in self.sh.units.keys_of_vshard(v) {
            self.sh.units.remove(k);
        }
        self.sh.data_gen = self.sh.data_gen.wrapping_add(1);
        self.eng.units_removed(|k| k.0 == v);
        if let Some(vs) = self.sh.vshards.remove(&v) {
            self.sh.meta_bytes = self.sh.meta_bytes.saturating_sub(vs.fixed_ram());
        }
    }

    /// The units a move step reads or changes (`State::touches`).
    pub(crate) fn move_touches(&self, m: &MoveCmd, f: &mut impl FnMut(BKey)) {
        let unit = match m {
            MoveCmd::Freeze { unit, .. }
            | MoveCmd::FreezeStray { unit, .. }
            | MoveCmd::Import { unit, .. }
            | MoveCmd::Activate { unit, .. }
            | MoveCmd::Release { unit, .. }
            | MoveCmd::Unfreeze { unit, .. }
            | MoveCmd::DropImport { unit, .. }
            | MoveCmd::ImportDelta { unit, .. } => *unit,
        };
        match unit {
            MoveUnit::Key(k) => f(bkey(k)),
            MoveUnit::VShard(v) => match m {
                // An import's keys replace whatever this group holds.
                MoveCmd::Import { .. } | MoveCmd::ImportDelta { .. } => {
                    if let Some(st) = self.sh.staged.as_ref().filter(|st| st.unit == unit) {
                        st.keys.iter().for_each(|(k, _)| f(*k));
                        st.tombs.iter().for_each(|k| f(*k));
                    }
                }
                MoveCmd::Release { .. } | MoveCmd::DropImport { .. } => self.sh.units.keys_of_vshard(v).into_iter().for_each(f),
                _ => {}
            },
        }
    }

    // ----- export --------------------------------------------------------------

    pub(crate) fn export_begin_impl(&mut self, unit: MoveUnit, epoch: u64) -> Result<(), String> {
        if self.sh.export.is_some() {
            return Err("an export is already running".into());
        }
        // Of an earlier move's freeze: that move was given up since, and the
        // unit took writes this member has not applied.
        if self.sh.outbox.streams.marks.get(&unit).is_some_and(|m| m.epoch != epoch) {
            return Err("the unit is frozen for another move here".into());
        }
        let mut head = Vec::new();
        let mut payload = Vec::new();
        put_u8(&mut payload, REC_EXP_HEADER);
        payload.extend_from_slice(EXP_MAGIC);
        put_u8(&mut payload, EXP_VERSION);
        put_unit(&mut payload, unit);
        put_u64(&mut payload, self.sh.group.0);
        put_index(&mut payload, self.sh.applied);
        put_record(&mut head, &payload);
        let keys: VecDeque<BKey> = match unit {
            MoveUnit::VShard(v) => {
                let vs = self.sh.vshards.get(&v).filter(|vs| vs.status == UnitStatus::Frozen);
                let Some(vs) = vs else {
                    return Err("only a frozen vshard is exported".into());
                };
                let mut payload = Vec::new();
                put_u8(&mut payload, REC_EXP_VSHARD);
                put_u16(&mut payload, v.0);
                vs.encode(&mut payload);
                put_record(&mut head, &payload);
                self.sh.units.keys_of_vshard(v).into()
            }
            MoveUnit::Key(key) => {
                if self.sh.units.status_of(bkey(key)) != Some(UnitStatus::Frozen) {
                    return Err("only a frozen key is exported".into());
                }
                VecDeque::from([bkey(key)])
            }
        };
        self.sh.export = Some(ExportRun { unit, head, keys, count: 0, ended: false, skip_pending: false, delta: false });
        Ok(())
    }

    /// The header and vshard records of a live export of `v` (item 38);
    /// `delta`: the base index a delta applies on.
    fn live_head(&self, v: VShardId, vs: &VShard, delta: Option<plinth_core::LogIndex>) -> Vec<u8> {
        let mut head = Vec::new();
        let mut payload = Vec::new();
        put_u8(&mut payload, REC_EXP_HEADER);
        payload.extend_from_slice(EXP_MAGIC);
        put_u8(&mut payload, EXP_VERSION);
        put_unit(&mut payload, MoveUnit::VShard(v));
        put_u64(&mut payload, self.sh.group.0);
        put_index(&mut payload, self.sh.applied);
        put_record(&mut head, &payload);
        if let Some(base) = delta {
            let mut payload = Vec::new();
            put_u8(&mut payload, REC_EXP_DELTA);
            put_index(&mut payload, base);
            put_record(&mut head, &payload);
        }
        let mut payload = Vec::new();
        put_u8(&mut payload, REC_EXP_VSHARD);
        put_u16(&mut payload, v.0);
        vs.encode(&mut payload);
        put_record(&mut head, &payload);
        head
    }

    pub(crate) fn export_base_begin_impl(&mut self, unit: MoveUnit) -> Result<plinth_core::LogIndex, String> {
        if self.sh.export.is_some() {
            return Err("an export is already running".into());
        }
        let MoveUnit::VShard(v) = unit else {
            return Err("only a vshard moves live".into());
        };
        let Some(vs) = self.sh.vshards.get(&v).filter(|vs| vs.status == UnitStatus::Active) else {
            return Err("a base is exported from a served vshard only".into());
        };
        let head = self.live_head(v, vs, None);
        let keys = self.sh.units.keys_of_vshard(v).into();
        self.sh.export = Some(ExportRun { unit, head, keys, count: 0, ended: false, skip_pending: true, delta: false });
        Ok(self.sh.applied)
    }

    pub(crate) fn export_delta_begin_impl(&mut self, unit: MoveUnit, base: plinth_core::LogIndex) -> Result<(), String> {
        if self.sh.export.is_some() {
            return Err("an export is already running".into());
        }
        let MoveUnit::VShard(v) = unit else {
            return Err("only a vshard moves live".into());
        };
        let Some(vs) = self.sh.vshards.get(&v).filter(|vs| vs.status == UnitStatus::Frozen) else {
            return Err("only a frozen vshard is exported".into());
        };
        let Some(keys) = self.sh.units.changed_since(v, base) else {
            return Err("the changes since the base are no longer known; abort the move".into());
        };
        let head = self.live_head(v, vs, Some(base));
        self.sh.export = Some(ExportRun { unit, head, keys: keys.into(), count: 0, ended: false, skip_pending: false, delta: true });
        Ok(())
    }

    pub(crate) fn export_next_impl(&mut self, max_bytes: usize) -> Option<Vec<u8>> {
        let run = self.sh.export.as_mut()?;
        let mut chunk = std::mem::take(&mut run.head);
        while chunk.len() < max_bytes.max(1) && !run.ended {
            match run.keys.pop_front() {
                Some(k) => {
                    // A frozen unit does not change, so writing keys across
                    // several calls still gives one consistent state. A
                    // base's keys may change between calls: each is written
                    // whole, and the delta resends the changed ones. Any
                    // extra per-key state follows its key (`export_extra`).
                    match self.sh.units.get(&k) {
                        Some(b) if run.skip_pending && b.has_pending() => {}
                        Some(b) => {
                            put_record(&mut chunk, &key_record(k, Some(b)));
                            run.count += 1;
                            b.export_extra(k, &mut chunk);
                        }
                        None if run.delta => {
                            put_record(&mut chunk, &key_record::<E::Unit>(k, None));
                            run.count += 1;
                        }
                        None => {}
                    }
                }
                None => {
                    put_record(&mut chunk, &end_record(self.sh.applied, run.count));
                    run.ended = true;
                }
            }
        }
        if chunk.is_empty() {
            self.sh.export = None;
            return None;
        }
        Some(chunk)
    }

    // ----- import staging ------------------------------------------------------

    pub(crate) fn import_stage_chunk_impl(&mut self, unit: MoveUnit, chunk: &[u8]) -> Result<(), DecodeError> {
        let Some(st) = self.sh.staged.as_mut().filter(|st| st.unit == unit) else {
            return Err(DecodeError::Invalid("this import is not being staged"));
        };
        if st.ready.is_some() {
            return Err(DecodeError::Invalid("staging already finished"));
        }
        st.crc = crc32c::crc32c_append(st.crc, chunk);
        st.len += chunk.len() as u64;
        st.stream.push(chunk);
        while let Some(payload) = st.stream.next()? {
            st.take_record(&payload)?;
        }
        Ok(())
    }

    pub(crate) fn import_stage_finish_impl(&mut self, unit: MoveUnit, crc: u32) -> Result<(), String> {
        let Some(st) = self.sh.staged.as_mut().filter(|st| st.unit == unit) else {
            return Err("this import is not being staged".into());
        };
        if !st.stream.is_empty() || !st.ended {
            return Err("export file is incomplete".into());
        }
        if st.crc != crc {
            return Err(format!("export checksum {:08x}, expected {crc:08x}", st.crc));
        }
        st.stream.clear();
        st.ready = Some((st.crc, st.len));
        Ok(())
    }

    pub(crate) fn import_needs_impl(&self, cmds: &[E::Cmd]) -> Vec<(MoveUnit, ImportNeed)> {
        cmds.iter()
            .filter_map(|c| match c.core() {
                Some(CoreCmdRef::Move(step @ (MoveCmd::Import { unit, object } | MoveCmd::ImportDelta { unit, object, .. }))) => {
                    let ready = self.staged(*unit, object).is_some() || self.imported_impl(*unit, object, matches!(step, MoveCmd::ImportDelta { .. }));
                    Some((*unit, if ready { ImportNeed::Ready } else { ImportNeed::Missing(object.clone()) }))
                }
                _ => None,
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tiny::{snapshot_units, Tiny, TinyCmd, TinyEngine};
    use plinth_core::cmd::CoreCmd;
    use plinth_core::config::Tune;
    use plinth_core::LogIndex;

    /// A key export of `key` holding `unit`, as `export_begin_impl` frames it.
    fn key_export(key: Key, unit: &Tiny, cut_end: bool) -> Vec<u8> {
        let mut out = Vec::new();
        let mut header = Vec::new();
        put_u8(&mut header, REC_EXP_HEADER);
        header.extend_from_slice(EXP_MAGIC);
        put_u8(&mut header, EXP_VERSION);
        put_unit(&mut header, MoveUnit::Key(key));
        put_u64(&mut header, 3);
        put_index(&mut header, LogIndex(8));
        put_record(&mut out, &header);
        put_record(&mut out, &key_record(bkey(key), Some(unit)));
        if !cut_end {
            put_record(&mut out, &end_record(LogIndex(8), 1));
        }
        out
    }

    #[test]
    fn an_export_reads_back_as_its_units() {
        let key = Key::new(0, 4);
        let unit = Tiny { n: 6, ..Tiny::default() };
        let got = export_units::<Tiny>(MoveUnit::Key(key), &key_export(key, &unit, false)).unwrap();
        assert_eq!(got, vec![(bkey(key), unit.clone())]);
        // Without its end record, or as another unit's: refused.
        assert_eq!(export_units::<Tiny>(MoveUnit::Key(key), &key_export(key, &unit, true)), Err(DecodeError::Truncated));
        assert!(export_units::<Tiny>(MoveUnit::Key(Key::new(0, 5)), &key_export(key, &unit, false)).is_err());
    }

    /// `imported`, `import_needs` and `import_allowed` run before key loads
    /// and must not count cache violations when a key is evicted from RAM,
    /// while still recognizing resident inactive imports and refusing
    /// resident non-blank keys.
    #[test]
    fn import_checks_do_not_violate_cache_for_evicted_keys() {
        fn run<const M: u8>() {
            let k_evicted = Key::new(0, 7);
            let v = k_evicted.vshard();
            let same: Vec<Key> = (8..).map(|id| Key::new(0, id)).filter(|k| k.vshard() == v).take(2).collect();
            let (k_ram, k_inactive) = (same[0], same[1]);

            let mut state = State::<TinyEngine<M>>::new(GroupId(1), DcId(1), &Tune::default());
            state.sh.units.set_strict(true);
            state.sh.units.set_cache_budget(1);
            state.sh.vshards.insert(v, VShard::new(UnitStatus::Active, 1));
            state.sh.units.edit(bkey(k_evicted), |u| u.n = 42);
            snapshot_units(&mut state, 10);
            state.evict_all_clean();
            assert!(state.sh.units.out_of_ram(bkey(k_evicted)), "mode {M}: evicted");

            state.sh.units.edit(bkey(k_ram), |u| u.n = 7);
            state.sh.units.edit(bkey(k_inactive), |u| {
                u.n = 9;
                u.set_status(UnitStatus::Inactive);
            });
            let obj = ObjectRef { key: "exp".into(), len: 10, crc: 1 };
            state.sh.outbox.streams.held.insert(
                HeldKey::Src(MoveUnit::Key(k_inactive)),
                Held { from: Some(GroupId(2)), object: Some((obj.crc, obj.len)), ..Held::default() },
            );

            assert!(!state.imported(MoveUnit::Key(k_evicted), &obj, false), "mode {M}");
            let cmd = TinyCmd::from(CoreCmd::Move(MoveCmd::Import { unit: MoveUnit::Key(k_evicted), object: obj.clone() }));
            assert_eq!(state.import_needs(&[cmd]).len(), 1, "mode {M}");
            let _ = state.import_allowed(MoveUnit::Key(k_evicted));
            assert_eq!(state.sh.units.cache_violations(), 0, "mode {M}: evicted key must not violate cache");
            assert!(state.import_allowed(MoveUnit::Key(k_ram)).is_err(), "mode {M}: resident non-blank key is refused");
            assert!(state.imported(MoveUnit::Key(k_inactive), &obj, false), "mode {M}: resident inactive import is recognized");
        }
        run::<1>();
        run::<2>();
    }

    /// A leaving key in a vshard that is `Inactive` (imported, not yet
    /// activated) in a restored snapshot must still be frozen by `FreezeStray`,
    /// so activating the vshard afterwards does not serve the leaving key.
    #[test]
    fn freeze_stray_key_succeeds_in_inactive_vshard_and_stays_frozen_after_activate() {
        use plinth_core::LogTime;

        let key = Key::new(0, 7);
        let v = key.vshard();
        let unit = MoveUnit::Key(key);
        let vunit = MoveUnit::VShard(v);
        let mut state = State::<TinyEngine<0>>::new(GroupId(2), DcId(1), &Tune::default());
        state.sh.vshards.insert(v, VShard::new(UnitStatus::Inactive, 1));
        state.sh.units.edit(bkey(key), |u| u.n = 42);

        // An ordinary Freeze still refuses an inactive vshard with Moved.
        let mut fx = Effects::default();
        state.apply(LogIndex(1), 1, LogTime(1), &[TinyCmd::from(CoreCmd::Move(MoveCmd::Freeze { unit, epoch: 1 }))], &mut fx);
        assert!(matches!(fx.results[0], Err(CoreError::Moved { .. })));

        // FreezeStray must freeze the leaving key while its vshard is Inactive.
        let mut fx = Effects::default();
        state.apply(LogIndex(2), 1, LogTime(2), &[TinyCmd::from(CoreCmd::Move(MoveCmd::FreezeStray { unit, epoch: 1 }))], &mut fx);
        assert_eq!(fx.results[0], Ok(()), "FreezeStray must freeze a leaving key in an Inactive vshard");
        assert!(state.frozen(unit));

        // Activating the vshard afterwards serves the vshard while keeping the key frozen.
        let mut fx = Effects::default();
        state.apply(LogIndex(3), 1, LogTime(3), &[TinyCmd::from(CoreCmd::Move(MoveCmd::Activate { unit: vunit, epoch: 2 }))], &mut fx);
        assert_eq!(fx.results[0], Ok(()));
        assert!(state.frozen(unit) && !state.sh.key_served(key));

        // A key whose vshard is absent is still rejected with Moved.
        let absent = (8..).map(|id| Key::new(0, id)).find(|k| k.vshard() != v).unwrap();
        let mut fx = Effects::default();
        state.apply(LogIndex(4), 1, LogTime(4), &[TinyCmd::from(CoreCmd::Move(MoveCmd::FreezeStray { unit: MoveUnit::Key(absent), epoch: 1 }))], &mut fx);
        assert!(matches!(fx.results[0], Err(CoreError::Moved { .. })));
    }

    /// After a key moves away from a group whose vshard still waits under an
    /// unbegun `HeldKey::Src(VShard(v))` for the vshard's previous group to
    /// drain, `State::drained(Key(k))` must stay `false` until that vshard
    /// source hold finishes draining (preventing the key's new home from
    /// overtaking undelivered entries on the vshard's old group).
    #[test]
    fn released_key_is_not_drained_while_vshard_source_hold_waits() {
        use plinth_core::LogTime;

        let key = Key::new(0, 7);
        let v = key.vshard();
        let unit = MoveUnit::Key(key);
        let vunit = MoveUnit::VShard(v);
        let mut state = State::<TinyEngine<0>>::new(GroupId(2), DcId(1), &Tune::default());
        state.sh.vshards.insert(v, VShard::new(UnitStatus::Active, 2));
        state.sh.units.edit(bkey(key), |u| u.n = 10);
        // Vshard `v` came from GroupId(1), which may still have undelivered
        // outbox entries for `key` even though `key` wrote nothing on GroupId(2).
        state.sh.outbox.streams.held.insert(
            HeldKey::Src(vunit),
            Held { from: Some(GroupId(1)), ..Held::default() },
        );

        // Key moves to DC 2 while `v` still waits for GroupId(1) to drain.
        let mut fx = Effects::default();
        state.apply(
            LogIndex(1),
            1,
            LogTime(1),
            &[
                TinyCmd::from(CoreCmd::Move(MoveCmd::Freeze { unit, epoch: 1 })),
                TinyCmd::from(CoreCmd::Move(MoveCmd::Release { unit, home: DcId(2), epoch: 1 })),
            ],
            &mut fx,
        );
        assert_eq!(fx.results, vec![Ok(()), Ok(())]);

        // GroupId(2) must NOT report `key` drained while `v`'s source hold waits.
        assert!(
            !state.drained(unit),
            "released key must not report drained while its vshard's source hold still waits on the old group",
        );

        // A key in a different vshard is unaffected by `v`'s source hold.
        let other = (8..).map(|id| Key::new(0, id)).find(|k| k.vshard() != v).unwrap();
        assert!(state.drained(MoveUnit::Key(other)));

        // Once GroupId(1) answers `Drained(v)` and GroupId(2) requeues `v`'s
        // source hold, `key` becomes drained.
        let requeue = state.requeue_due(|_, _| Some(GroupId(3)), &[vunit], 16).expect("requeue for drained vshard");
        let mut fx = Effects::default();
        state.apply(LogIndex(2), 1, LogTime(2), &[requeue], &mut fx);
        assert_eq!(fx.results, vec![Ok(())]);
        assert!(state.drained(unit));
    }

    /// Freezing an `Inactive` imported key must report `"cannot be frozen"`
    /// even when `vs.away` still holds an earlier move-away note for that key,
    /// so `settle_left` drops the orphaned import and its `HeldKey::Src`
    /// instead of treating it as `WrongDc` and leaving `Freeze(VShard)` blocked.
    #[test]
    fn freeze_of_inactive_key_with_away_note_reports_imported_key() {
        use plinth_core::LogTime;

        let key = Key::new(0, 7);
        let v = key.vshard();
        let unit = MoveUnit::Key(key);
        let vunit = MoveUnit::VShard(v);
        let mut state = State::<TinyEngine<0>>::new(GroupId(2), DcId(1), &Tune::default());
        let mut vs = VShard::new(UnitStatus::Active, 1);
        vs.away.insert(key, DcId(2));
        state.sh.vshards.insert(v, vs);
        state.sh.units.edit(bkey(key), |u| {
            u.n = 42;
            u.set_status(UnitStatus::Inactive);
            u.set_epoch(2);
        });
        state.sh.outbox.streams.held.insert(
            HeldKey::Src(unit),
            Held { from: Some(GroupId(9)), ..Held::default() },
        );

        let mut fx = Effects::default();
        state.apply(LogIndex(1), 1, LogTime(1), &[TinyCmd::from(CoreCmd::Move(MoveCmd::Freeze { unit, epoch: 3 }))], &mut fx);
        assert!(
            matches!(&fx.results[0], Err(CoreError::Invalid(msg)) if msg.contains("cannot be frozen")),
            "expected invalid inactive-key refusal, got {:?}",
            fx.results[0],
        );

        let mut fx = Effects::default();
        state.apply(LogIndex(2), 1, LogTime(2), &[TinyCmd::from(CoreCmd::Move(MoveCmd::DropImport { unit, epoch: 3 }))], &mut fx);
        assert_eq!(fx.results[0], Ok(()));
        assert!(!state.sh.outbox.streams.held.contains_key(&HeldKey::Src(unit)));
        let mut fx = Effects::default();
        state.apply(LogIndex(3), 1, LogTime(3), &[TinyCmd::from(CoreCmd::Move(MoveCmd::Freeze { unit: vunit, epoch: 2 }))], &mut fx);
        assert_eq!(fx.results[0], Ok(()));
    }

    /// An ordinary `Freeze` on an unactivated `Inactive` import whose exported
    /// epoch is already `>= freeze.epoch` (e.g. a concurrent return move
    /// importing a key back at the epoch it previously left at) must report
    /// `"cannot be frozen"`, not `"stale freeze"`, so `Driver::let_go` does
    /// not treat the uncommitted import as `SERVED_AGAIN` and delete
    /// `left/<key>`. `FreezeStray` (used by `cluster::came`) still reports
    /// `"stale freeze"` to recognize that a restored target has the move's
    /// import.
    #[test]
    fn freeze_of_inactive_import_at_same_epoch_reports_imported_not_stale() {
        use plinth_core::LogTime;

        let key = Key::new(0, 7);
        let v = key.vshard();
        let v2 = VShardId(v.0.wrapping_add(1));
        let kunit = MoveUnit::Key(key);
        let vunit = MoveUnit::VShard(v2);
        let mut state = State::<TinyEngine<0>>::new(GroupId(2), DcId(2), &Tune::default());
        let mut vs = VShard::new(UnitStatus::Active, 1);
        vs.away.insert(key, DcId(1));
        state.sh.vshards.insert(v, vs);
        state.sh.units.edit(bkey(key), |u| {
            u.n = 42;
            u.set_status(UnitStatus::Inactive);
            u.set_epoch(4);
        });
        state.sh.vshards.insert(v2, VShard::new(UnitStatus::Inactive, 4));

        // Ordinary Freeze on Inactive key at epoch 4 must report imported, not stale.
        let mut fx = Effects::default();
        state.apply(LogIndex(1), 1, LogTime(1), &[TinyCmd::from(CoreCmd::Move(MoveCmd::Freeze { unit: kunit, epoch: 4 }))], &mut fx);
        assert!(
            matches!(&fx.results[0], Err(CoreError::Invalid(msg)) if msg.contains("cannot be frozen")),
            "ordinary Freeze on Inactive key at same epoch must not report stale freeze, got {:?}",
            fx.results[0],
        );

        // FreezeStray on Inactive key at epoch 4 still reports stale freeze for `cluster::came`.
        let mut fx = Effects::default();
        state.apply(LogIndex(2), 1, LogTime(2), &[TinyCmd::from(CoreCmd::Move(MoveCmd::FreezeStray { unit: kunit, epoch: 4 }))], &mut fx);
        assert!(
            matches!(&fx.results[0], Err(CoreError::Invalid(msg)) if msg.contains("stale freeze")),
            "FreezeStray on Inactive key at same epoch must still report stale freeze, got {:?}",
            fx.results[0],
        );

        // Same distinction for an Inactive vshard import.
        let mut fx = Effects::default();
        state.apply(LogIndex(3), 1, LogTime(3), &[TinyCmd::from(CoreCmd::Move(MoveCmd::Freeze { unit: vunit, epoch: 4 }))], &mut fx);
        assert!(
            matches!(&fx.results[0], Err(CoreError::Invalid(msg)) if msg.contains("cannot be frozen")),
            "ordinary Freeze on Inactive vshard at same epoch must not report stale freeze, got {:?}",
            fx.results[0],
        );

        let mut fx = Effects::default();
        state.apply(LogIndex(4), 1, LogTime(4), &[TinyCmd::from(CoreCmd::Move(MoveCmd::FreezeStray { unit: vunit, epoch: 4 }))], &mut fx);
        assert!(
            matches!(&fx.results[0], Err(CoreError::Invalid(msg)) if msg.contains("stale freeze")),
            "FreezeStray on Inactive vshard at same epoch must still report stale freeze, got {:?}",
            fx.results[0],
        );
    }

    /// `Unfreeze` for a key unit must refuse a `Frozen` or `Inactive` vshard
    /// with `CoreError::Moved` without mutating existing/frozen keys or
    /// returning the `NOT_HELD` `Invalid` text for a never-written key.
    /// Absent vshards still succeed, `away` keys in an `Active` vshard still
    /// report `found None`, and unfreezing the vshard lets the key unfreezes
    /// proceed.
    #[test]
    fn unfreeze_key_refuses_frozen_or_inactive_vshard_with_moved() {
        use plinth_core::LogTime;

        let k_existing = Key::new(0, 7);
        let v_frozen = k_existing.vshard();
        let same: Vec<Key> = (8..).map(|id| Key::new(0, id)).filter(|k| k.vshard() == v_frozen).take(2).collect();
        let (k_blank, k_stray) = (same[0], same[1]);

        let k_inactive_existing = (8..).map(|id| Key::new(0, id)).find(|k| k.vshard() != v_frozen).unwrap();
        let v_inactive = k_inactive_existing.vshard();
        let k_inactive_blank = (8..).map(|id| Key::new(0, id)).find(|k| k.vshard() == v_inactive && *k != k_inactive_existing).unwrap();
        let k_gone = (8..).map(|id| Key::new(0, id)).find(|k| k.vshard() != v_frozen && k.vshard() != v_inactive).unwrap();
        let k_away = (8..)
            .map(|id| Key::new(0, id))
            .find(|k| k.vshard() != v_frozen && k.vshard() != v_inactive && k.vshard() != k_gone.vshard())
            .unwrap();
        let v_active = k_away.vshard();

        let mut state = State::<TinyEngine<0>>::new(GroupId(1), DcId(1), &Tune::default());
        state.sh.vshards.insert(v_frozen, VShard::new(UnitStatus::Frozen, 1));
        state.sh.units.edit(bkey(k_existing), |u| {
            u.n = 10;
            u.set_epoch(1);
        });
        state.sh.units.edit(bkey(k_stray), |u| u.n = 5);

        state.sh.vshards.insert(v_inactive, VShard::new(UnitStatus::Inactive, 1));
        state.sh.units.edit(bkey(k_inactive_existing), |u| {
            u.n = 11;
            u.set_epoch(1);
        });

        let mut vs_active = VShard::new(UnitStatus::Active, 1);
        vs_active.away.insert(k_away, DcId(2));
        state.sh.vshards.insert(v_active, vs_active);

        let mut idx = 0u64;
        let mut run = |state: &mut State<TinyEngine<0>>, cmd: MoveCmd| {
            idx += 1;
            let mut fx = Effects::default();
            state.apply(LogIndex(idx), 1, LogTime(idx), &[TinyCmd::from(CoreCmd::Move(cmd))], &mut fx);
            fx.results.pop().unwrap()
        };

        // Freeze `k_stray` inside the frozen vshard via `FreezeStray`.
        assert_eq!(run(&mut state, MoveCmd::FreezeStray { unit: MoveUnit::Key(k_stray), epoch: 1 }), Ok(()));
        assert!(state.frozen(MoveUnit::Key(k_stray)));

        // Unfreezing any key inside a Frozen vshard returns Moved and mutates nothing.
        for key in [k_existing, k_blank, k_stray] {
            let res = run(&mut state, MoveCmd::Unfreeze { unit: MoveUnit::Key(key), epoch: 2 });
            assert!(matches!(res, Err(CoreError::Moved { .. })), "frozen vshard key {key:?} must return Moved, got {res:?}");
        }
        assert_eq!(state.unit_epoch(MoveUnit::Key(k_existing)), Some(1));
        assert!(state.sh.units.get(&bkey(k_blank)).is_none());
        assert!(state.frozen(MoveUnit::Key(k_stray)));
        assert_eq!(state.unit_epoch(MoveUnit::Key(k_stray)), Some(0));

        // Unfreezing any key inside an Inactive vshard also returns Moved and mutates nothing.
        for key in [k_inactive_existing, k_inactive_blank] {
            let res = run(&mut state, MoveCmd::Unfreeze { unit: MoveUnit::Key(key), epoch: 2 });
            assert!(matches!(res, Err(CoreError::Moved { .. })), "inactive vshard key {key:?} must return Moved, got {res:?}");
        }
        assert_eq!(state.unit_epoch(MoveUnit::Key(k_inactive_existing)), Some(1));
        assert!(state.sh.units.get(&bkey(k_inactive_blank)).is_none());

        // Absent vshard still returns Ok; an away key in an Active vshard still reports `found None`.
        assert_eq!(run(&mut state, MoveCmd::Unfreeze { unit: MoveUnit::Key(k_gone), epoch: 2 }), Ok(()));
        let away_res = run(&mut state, MoveCmd::Unfreeze { unit: MoveUnit::Key(k_away), epoch: 2 });
        assert!(
            matches!(&away_res, Err(CoreError::Invalid(msg)) if msg.contains("at a lower epoch; found None")),
            "away key in active vshard must still report NOT_HELD, got {away_res:?}",
        );

        // Once the vshard is unfrozen to Active, unfreezing those keys succeeds.
        assert_eq!(run(&mut state, MoveCmd::Unfreeze { unit: MoveUnit::VShard(v_frozen), epoch: 2 }), Ok(()));
        for key in [k_existing, k_blank, k_stray] {
            assert_eq!(run(&mut state, MoveCmd::Unfreeze { unit: MoveUnit::Key(key), epoch: 2 }), Ok(()));
            assert_eq!(state.unit_epoch(MoveUnit::Key(key)), Some(2));
        }
        assert!(!state.frozen(MoveUnit::Key(k_stray)));
    }

    /// `import_allowed` and `Import` must refuse a stale/retried `Import(Key)`
    /// when the key is already present as a blank `Active` unit at `epoch >= 1`
    /// or as a blank `Frozen` unit, rather than overwriting it with `Inactive`
    /// at `epoch = 0` and re-inserting `HeldKey::Src`.
    #[test]
    fn import_refuses_live_active_or_frozen_blank_key() {
        use plinth_core::LogTime;

        let k_active = Key::new(0, 7);
        let v = k_active.vshard();
        let k_frozen = (8..).map(|id| Key::new(0, id)).find(|k| k.vshard() == v).unwrap();
        let u_active = MoveUnit::Key(k_active);
        let u_frozen = MoveUnit::Key(k_frozen);

        let mut state = State::<TinyEngine<0>>::new(GroupId(2), DcId(2), &Tune::default());
        state.sh.vshards.insert(v, VShard::new(UnitStatus::Active, 1));

        let stage_blank = |state: &mut State<TinyEngine<0>>, key: Key, name: &str| -> ObjectRef {
            let unit = MoveUnit::Key(key);
            let bytes = key_export(key, &Tiny::default(), false);
            let obj = ObjectRef { key: name.into(), len: bytes.len() as u64, crc: crc32c::crc32c(&bytes) };
            state.import_stage_begin(unit);
            state.import_stage_chunk(unit, &bytes).unwrap();
            state.import_stage_finish(unit, obj.crc).unwrap();
            obj
        };

        let mut idx = 0u64;
        let mut apply_one = |state: &mut State<TinyEngine<0>>, cmd: TinyCmd| {
            idx += 1;
            let mut fx = Effects::default();
            state.apply(LogIndex(idx), 1, LogTime(idx), &[cmd], &mut fx);
            fx.results.pop().unwrap()
        };

        // Move a never-written (blank) key into DC 2, activate at epoch 1, and drain its Src hold.
        let obj_active = stage_blank(&mut state, k_active, "exp-active");
        assert_eq!(apply_one(&mut state, TinyCmd::from(CoreCmd::Move(MoveCmd::Import { unit: u_active, object: obj_active }))), Ok(()));
        assert_eq!(apply_one(&mut state, TinyCmd::from(CoreCmd::Move(MoveCmd::Activate { unit: u_active, epoch: 1 }))), Ok(()));
        let requeue = state.requeue_due(|_, _| Some(GroupId(3)), &[u_active], 16).expect("requeue for drained key");
        assert_eq!(apply_one(&mut state, requeue), Ok(()));
        assert!(state.sh.key_served(k_active));
        assert_eq!(state.unit_epoch(u_active), Some(1));
        assert!(state.sh.units.get(&bkey(k_active)).is_some_and(Unit::is_blank));
        assert!(!state.sh.outbox.streams.held.contains_key(&HeldKey::Src(u_active)));

        // A stale/retried Import for the live blank key at epoch 1 must be refused.
        let allowed = state.import_allowed(u_active);
        assert!(
            matches!(&allowed, Err(CoreError::Invalid(msg)) if msg.contains("key already present")),
            "import_allowed must refuse live blank key at epoch 1, got {allowed:?}",
        );
        let obj_retry = stage_blank(&mut state, k_active, "exp-active");
        let retry = apply_one(&mut state, TinyCmd::from(CoreCmd::Move(MoveCmd::Import { unit: u_active, object: obj_retry })));
        assert!(
            matches!(&retry, Err(CoreError::Invalid(msg)) if msg.contains("key already present")),
            "stale Import must refuse live blank key at epoch 1, got {retry:?}",
        );
        assert!(state.sh.key_served(k_active), "live blank key must remain served");
        assert_eq!(state.unit_epoch(u_active), Some(1), "live blank key epoch must stay 1");
        assert!(!state.sh.outbox.streams.held.contains_key(&HeldKey::Src(u_active)), "stale Import must not re-insert HeldKey::Src");

        // A blank key frozen at epoch 0 for an outgoing move must also refuse Import.
        assert_eq!(apply_one(&mut state, TinyCmd::from(CoreCmd::Move(MoveCmd::Freeze { unit: u_frozen, epoch: 1 }))), Ok(()));
        assert!(state.frozen(u_frozen));
        assert_eq!(state.unit_epoch(u_frozen), Some(0));
        assert!(state.sh.units.get(&bkey(k_frozen)).is_some_and(Unit::is_blank));

        let allowed_frozen = state.import_allowed(u_frozen);
        assert!(
            matches!(&allowed_frozen, Err(CoreError::Invalid(msg)) if msg.contains("key already present")),
            "import_allowed must refuse frozen blank key, got {allowed_frozen:?}",
        );
        let obj_frozen = stage_blank(&mut state, k_frozen, "exp-frozen");
        let retry_frozen = apply_one(&mut state, TinyCmd::from(CoreCmd::Move(MoveCmd::Import { unit: u_frozen, object: obj_frozen })));
        assert!(
            matches!(&retry_frozen, Err(CoreError::Invalid(msg)) if msg.contains("key already present")),
            "Import must refuse frozen blank key, got {retry_frozen:?}",
        );
        assert!(state.frozen(u_frozen), "frozen blank key must remain frozen");
        assert!(!state.sh.outbox.streams.held.contains_key(&HeldKey::Src(u_frozen)));

        // Releasing the frozen key removes it, so a later import is allowed and the vshard can still freeze.
        assert_eq!(apply_one(&mut state, TinyCmd::from(CoreCmd::Move(MoveCmd::Release { unit: u_frozen, home: DcId(1), epoch: 1 }))), Ok(()));
        assert_eq!(state.import_allowed(u_frozen), Ok(()));
        assert_eq!(apply_one(&mut state, TinyCmd::from(CoreCmd::Move(MoveCmd::Freeze { unit: MoveUnit::VShard(v), epoch: 2 }))), Ok(()));
    }
}
