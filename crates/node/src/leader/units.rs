//! A leader whose engine keeps a RAM cache of its units (`Unit::EVICT`):
//! units out of RAM are read back before a step reads them (a request's
//! prepare or query, a delivery's prepare, a batch's apply), the whole
//! snapshot's merge reads its files, and units over the RAM budget leave.
//!
//! A step whose units are out of RAM waits for the first of them; when it
//! is back the step runs again (its other units were asked for at the
//! same time, so it rarely waits twice). With the cache off nothing here
//! runs.

use super::*;
use crate::unitload::{LoadOf, Loaded};
use plinth_state::cache::{Evict, Locate, SnapFileId};
use plinth_state::store::{bkey, BKey, Loaded as UnitLoaded, Unit};

/// Units the CLOCK hand looks at per apply slice or tick.
const EVICT_STEPS: usize = 256;

/// A request waiting for a unit to be read back.
pub(super) enum UnitWaiter<E: NodeEngine> {
    /// A client write, admitted at `at`.
    Write(ClientRef, Mono, E::Request),
    /// A client read whose read index is applied.
    Read(ClientRef, E::Request),
}

impl<E: NodeEngine> Leader<E> {
    /// True if the engine's units may be out of RAM.
    pub(super) fn evicting() -> bool {
        <E::Unit as Unit>::EVICT != Evict::Off
    }

    /// Ask for every unit of `keys` out of RAM; the first, if any.
    fn ask_units(&mut self, keys: &[BKey], sink: &mut Sink<E>) -> Option<BKey> {
        let mut first = None;
        for &k in keys {
            if let Locate::Read(r) = self.state.sh.units.locate(k) {
                self.loads.unit(k, r, sink);
                first.get_or_insert(k);
            }
        }
        first
    }

    /// The first unit `req` reads that is out of RAM (all are asked for).
    pub(super) fn request_units(&mut self, req: &E::Request, sink: &mut Sink<E>) -> Option<BKey> {
        let mut keys = std::mem::take(&mut self.touch_buf);
        keys.clear();
        E::request_touches(req, |k| keys.push(bkey(k)));
        let first = self.ask_units(&keys, sink);
        self.touch_buf = keys;
        first
    }

    /// The first unit applying `cmds` touches that is out of RAM (all are
    /// asked for).
    pub(super) fn batch_units(&mut self, cmds: &[E::Cmd], sink: &mut Sink<E>) -> Option<BKey> {
        let mut keys = std::mem::take(&mut self.touch_buf);
        keys.clear();
        self.state.touches(cmds, |k| keys.push(k));
        let first = self.ask_units(&keys, sink);
        self.touch_buf = keys;
        first
    }

    /// True if every unit of `unit` is in RAM; else asks for the rest.
    pub(super) fn move_ready(&mut self, unit: MoveUnit, sink: &mut Sink<E>) -> bool {
        let mut out = std::mem::take(&mut self.move_buf);
        out.clear();
        let span = self.state.unit_out(unit, &mut out);
        let ready = out.is_empty() && span.is_none();
        for (k, r) in out.drain(..) {
            self.loads.unit(k, r, sink);
        }
        if let (Some(r), MoveUnit::VShard(v)) = (span, unit) {
            self.loads.span(v, r, sink);
        }
        self.move_buf = out;
        ready
    }

    /// The first vshard applying `cmds` drops whole (`State::drops_whole`)
    /// with units out of RAM (all are asked for).
    pub(super) fn batch_drops(&mut self, cmds: &[E::Cmd], sink: &mut Sink<E>) -> Option<VShardId> {
        let mut vs = Vec::new();
        self.state.drops_whole(cmds, |v| vs.push(v));
        vs.into_iter().find(|v| !self.move_ready(MoveUnit::VShard(*v), sink))
    }

    /// A unit of vshard `v` (or its span) is in RAM: a release or export
    /// waiting for all of `v` goes on once nothing of it is being read.
    fn move_loads_in(&mut self, v: VShardId, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if self.loads.vshard_busy(v) {
            return;
        }
        if self.apply_wait_vshard == Some(v) {
            self.apply_wait_vshard = None;
            self.apply(raw, self.apply_limit, env, sink);
        }
        let waits = |a: &Admin| matches!(a, Admin::Export { unit, .. } | Admin::ExportLive { unit, .. } if unit_vshard(*unit) == v);
        if let Some(admin) = self.export_wait.take_if(|a| waits(a)) {
            // Checks again; asks for what left RAM meanwhile.
            self.admin(admin, raw, env, sink);
        }
    }

    /// A delivery entry of `stream` waits for unit `key` (`InAction::Load`).
    pub(super) fn delivery_unit(&mut self, stream: StreamKey, key: BKey, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        match self.state.sh.units.locate(key) {
            Locate::Read(r) => {
                self.loads.unit(key, r, sink);
                self.unit_streams.push((stream, key));
            }
            Locate::Ram | Locate::Absent => self.delivery_unit_in(stream, raw, env, sink),
        }
    }

    fn delivery_unit_in(&mut self, stream: StreamKey, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let mut acts = Vec::new();
        self.inbound.unit_loaded(stream, &self.state, &mut acts);
        self.in_actions(&mut acts, None, raw, env, sink);
    }

    /// The running whole snapshot waits for a read of the state's files:
    /// ask for it.
    pub(super) fn whole_reads(&mut self, sink: &mut Sink<E>) {
        if Self::evicting() && self.writer.waits_source() && !self.loads.whole_busy() {
            if let Some(r) = self.state.snapshot_read() {
                self.loads.whole(r, sink);
            }
        }
    }

    /// The files of a restore in the order a RAM cache reads them: the
    /// snapshot chain newest first (it stops at its whole start), then the
    /// side part. Notes the chain for `State::restore_open`.
    pub(super) fn newest_first(&mut self, files: Vec<String>) -> Vec<String> {
        let id = |p: &String| p.rsplit('/').next().and_then(files::parse_snap_name).map(|(index, base)| SnapFileId { index, base });
        let (mut snaps, rest): (Vec<String>, Vec<String>) = files.into_iter().partition(|p| id(p).is_some());
        snaps.reverse();
        self.restore_files = snaps.iter().filter_map(id).collect();
        self.restore_opened = 0;
        snaps.extend(rest);
        snaps
    }

    /// Units over the RAM budget leave (a bounded number looked at).
    pub(super) fn evict_some(&mut self) {
        if Self::evicting() {
            self.state.evict(EVICT_STEPS);
        }
    }

    /// An IO of the unit reads finished. Returns false if it was not ours.
    pub(super) fn on_load_io(&mut self, seq: u64, input: Input, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> bool {
        if !self.loads.owns(seq) {
            return false;
        }
        for done in self.loads.on_input(seq, input, sink) {
            match done {
                Loaded::Done(LoadOf::Unit(k), read, bytes) => match self.state.sh.units.load(k, &read, &bytes) {
                    Ok(UnitLoaded::Stale) => {
                        // Its file changed meanwhile: read it where it is now.
                        match self.state.sh.units.locate(k) {
                            Locate::Read(r) => self.loads.unit(k, r, sink),
                            Locate::Ram | Locate::Absent => self.unit_in(k, raw, env, sink),
                        }
                    }
                    Ok(UnitLoaded::Found | UnitLoaded::Absent) => self.unit_in(k, raw, env, sink),
                    Err(e) => sink.fail(format!("group {}: a unit read back from {:?} does not decode: {:?}", self.group.0, read.file, e)),
                },
                Loaded::Done(LoadOf::Whole, read, bytes) => {
                    // A bad record fails the snapshot (`snapshot_failed`), as
                    // the writer sees when it resumes.
                    let _ = self.state.snapshot_feed(&read, &bytes);
                    if let Some(res) = self.writer.resume(&mut self.state, sink) {
                        self.write_result(res, raw, env, sink);
                    }
                    self.kick_writer(raw, env, sink);
                    self.whole_reads(sink);
                }
                Loaded::Done(LoadOf::Span(v), read, bytes) => {
                    if let Err(e) = self.state.sh.units.load_span(v, &read, &bytes) {
                        sink.fail(format!("group {}: the base span of {:?} does not decode: {:?}", self.group.0, v, e));
                        continue;
                    }
                    self.move_loads_in(v, raw, env, sink);
                }
                Loaded::Failed(what, why) => sink.fail(format!("group {}: reading {:?} back from its snapshot file failed: {}", self.group.0, what, why)),
            }
        }
        true
    }

    /// Unit `k` is in RAM: the steps that waited for it run again.
    fn unit_in(&mut self, k: BKey, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        self.move_loads_in(k.0, raw, env, sink);
        if self.apply_wait == Some(k) {
            self.apply_wait = None;
            self.apply(raw, self.apply_limit, env, sink);
        }
        for (key, w) in std::mem::take(&mut self.unit_waiters) {
            if key != k {
                self.unit_waiters.push((key, w));
                continue;
            }
            match w {
                UnitWaiter::Write(c, at, req) => self.client_write_ready(c, at, req, raw, env, sink),
                UnitWaiter::Read(c, req) => self.serve_read(c, req, raw, env, sink),
            }
        }
        for (stream, key) in std::mem::take(&mut self.unit_streams) {
            if key == k {
                self.delivery_unit_in(stream, raw, env, sink);
            } else {
                self.unit_streams.push((stream, key));
            }
        }
    }

    /// The leadership ended: close the files, answer the waiting requests.
    pub(super) fn unit_loads_end(&mut self, err: &CoreError, sink: &mut Sink<E>) {
        self.loads.close_all(sink);
        for (_, w) in self.unit_waiters.drain(..) {
            let (UnitWaiter::Write(c, ..) | UnitWaiter::Read(c, _)) = w;
            sink.replies.push((c, error_reply::<E>(err.clone())));
        }
        self.unit_streams.clear();
        if let Some(admin) = self.export_wait.take() {
            sink.admin_done(admin, Err(format!("{err:?}")));
        }
    }
}

/// The vshard of `unit`.
fn unit_vshard(unit: MoveUnit) -> VShardId {
    match unit {
        MoveUnit::VShard(v) => v,
        MoveUnit::Key(k) => k.vshard(),
    }
}
