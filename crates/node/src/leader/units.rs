//! A leader whose engine keeps a RAM cache of its units (`Unit::EVICT`):
//! units out of RAM are read back before a step reads them (a request's
//! prepare or query, a delivery's prepare, a batch's apply), the whole
//! snapshot's merge reads its files, and units over the RAM budget leave.
//!
//! A step whose units are out of RAM asks for all of them and waits. The
//! units it reads are pinned while it waits (`Pinned`): the ones back
//! first stay in RAM, and it runs again once all are in. A client's step
//! that would pin past the RAM budget is refused early; admitted work
//! (apply, steps under way, jobs) pins past it. While the units in RAM
//! are past the budget with only changed ones left, a client's miss is
//! refused too (hits pass). With the cache off nothing here runs.

use super::*;
use crate::fds::DiskReads;
use crate::unitload::{Asker, LoadOf, Loaded};
use plinth_core::cold::FileId;
use plinth_core::control::DRAIN_ASK_FILES;
use plinth_core::Key;
use plinth_state::cache::{Evict, Locate, SnapFileId};
use plinth_state::store::{bkey, BKey, Loaded as UnitLoaded, Unit};
use plinth_state::FileRead;

/// Units the CLOCK hand looks at per apply slice or tick.
const EVICT_STEPS: usize = 256;
/// Most keys one `ToEngine::DrainKeys` answer names: one reindex job's.
const DRAIN_ASK_KEYS: u32 = MERGE_JOB_KEYS as u32;
/// A `FromEngine::DrainKeys` unanswered this long (the helper's link went)
/// is sent again; after an empty answer, the next waits this long too.
const DRAIN_ASK_RETRY_MS: u64 = 30_000;

/// The units a waiting step reads, kept in RAM until it runs again or is
/// dropped (`Units::pin`): each key once.
pub(super) struct Pinned {
    keys: Vec<BKey>,
    /// The bytes it holds against the budget.
    bytes: usize,
}

impl Pinned {
    /// True if the step reads `k`.
    fn has(&self, k: BKey) -> bool {
        self.keys.contains(&k)
    }
}

/// A request waiting for a unit to be read back.
pub(super) enum UnitWaiter<E: NodeEngine> {
    /// A client write, admitted at `at` (`bool`: conflict retry).
    Write(ClientRef, Mono, E::Request, bool),
    /// A client read whose read index is applied.
    Read(ClientRef, E::Request),
    /// A step whose file reads are back (`Leader::read_continue`).
    Cont(ReadFor<E::Then>, Continuation<E>, Got),
}

/// What a step's file reads were, and their bytes.
pub(super) type Got = (Vec<FileRead>, Vec<Vec<u8>>);

/// The units a step reads that are out of RAM.
pub(super) enum Missing {
    /// None: the step runs now.
    None,
    /// Some: all are asked for, and the step's units are pinned.
    Wait(Pinned),
    /// A client request refused: the disk reads queue is full
    /// (`Refusal::ReadQueue`), or its units would pin past the RAM budget
    /// (`Refusal::UnitsFull`).
    Refused(Refusal),
}

impl Missing {
    /// The units to wait for (admitted work is never refused).
    fn wait(self) -> Option<Pinned> {
        match self {
            Missing::Wait(p) => Some(p),
            Missing::None | Missing::Refused(_) => None,
        }
    }
}

/// A leader job that runs again once a unit it reads is in RAM.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Job {
    /// The engine's timers (`fire_timers`).
    Timers,
    /// The engine's repairs (`repair_pass`).
    Repairs,
    /// The cold jobs (`send_index_merges`).
    ColdJobs,
}

impl<E: NodeEngine> Leader<E> {
    /// True if the engine's units may be out of RAM.
    pub(crate) fn evicting() -> bool {
        <E::Unit as Unit>::EVICT != Evict::Off
    }

    /// Ask for every unit of `keys` out of RAM (`who` asks) and pin all of
    /// `keys` if any is out. A step whose units are all in RAM costs one
    /// look per key and no allocation.
    fn ask_units(&mut self, keys: &mut Vec<BKey>, who: Asker, disk: &mut DiskReads, sink: &mut Sink<E>) -> Missing {
        let units = &mut self.state.sh.units;
        // Every key is looked at: `locate` also sets the CLOCK bit of each
        // unit in RAM.
        let mut out = false;
        for &k in keys.iter() {
            out |= matches!(units.locate(k), Locate::Read(_));
        }
        if !out {
            return Missing::None;
        }
        keys.sort_unstable();
        keys.dedup();
        if who == Asker::Client && !self.miss_fits(keys) {
            return Missing::Refused(Refusal::UnitsFull);
        }
        for &k in keys.iter() {
            if let Some(r) = self.state.sh.units.read_of(k) {
                if !self.loads.unit(k, r, who, disk, sink) {
                    return Missing::Refused(Refusal::ReadQueue);
                }
            }
        }
        Missing::Wait(self.pin(keys))
    }

    /// True if a client's new miss on `keys` may wait for its units: they
    /// fit the RAM budget beside the waiting steps' units, and the units
    /// in RAM are within it once the clean ones left (else only changed or
    /// pinned units are left, and nothing makes room before a snapshot or
    /// a step runs). O(keys) while within the budget; over it, clean units
    /// leave until within it (`State::make_room`: a lap that found none is
    /// remembered).
    fn miss_fits(&mut self, keys: &[BKey]) -> bool {
        let (export, waiting, apply_vshard) = self.keep_units();
        let (vshards, units) = (&self.state.sh.vshards, &mut self.state.sh.units);
        if !units.make_room_keep(|k| unit_kept(vshards, export, waiting, apply_vshard, k)) {
            return false;
        }
        units.pin_fits(units.need(keys))
    }

    /// Pin `keys` (each once) for a step that waits for some of them.
    fn pin(&mut self, keys: &[BKey]) -> Pinned {
        let bytes = self.state.sh.units.pin(keys);
        Pinned { keys: keys.to_vec(), bytes }
    }

    /// The step that pinned `p` runs again or is dropped.
    fn unpin(&mut self, p: Pinned) {
        self.state.sh.units.unpin(&p.keys, p.bytes);
    }

    /// True if every unit of `p` is in RAM. A pinned unit stays, so one
    /// still out is being read; it is asked for again all the same (a
    /// no-op then), so a step never waits for a read nobody started.
    fn all_in(&mut self, p: &Pinned, disk: &mut DiskReads, sink: &mut Sink<E>) -> bool {
        let mut all = true;
        for &k in &p.keys {
            if let Some(r) = self.state.sh.units.read_of(k) {
                self.loads.unit(k, r, Asker::Admitted, disk, sink);
                all = false;
            }
        }
        all
    }

    /// Ask for every unit `touch` names out of RAM (`who` asks).
    fn ask_touched(&mut self, touch: impl FnOnce(&State<E>, &mut dyn FnMut(Key)), who: Asker, disk: &mut DiskReads, sink: &mut Sink<E>) -> Missing {
        let mut keys = std::mem::take(&mut self.touch_buf);
        keys.clear();
        touch(&self.state, &mut |k| keys.push(bkey(k)));
        let missing = self.ask_units(&mut keys, who, disk, sink);
        self.touch_buf = keys;
        missing
    }

    /// The units client request `req` reads that are out of RAM (all are
    /// asked for, unless the disk reads queue refuses it).
    pub(super) fn request_units(&mut self, req: &E::Request, disk: &mut DiskReads, sink: &mut Sink<E>) -> Missing {
        self.ask_touched(|_, f| E::request_touches(req, f), Asker::Client, disk, sink)
    }

    /// The units the continuation `cont` reads, pinned, if some are out of
    /// RAM (all are asked for).
    pub(super) fn cont_units(&mut self, cont: &Continuation<E>, disk: &mut DiskReads, sink: &mut Sink<E>) -> Option<Pinned> {
        self.ask_touched(|_, f| E::cont_touches(&cont.inner, f), Asker::Admitted, disk, sink).wait()
    }

    /// True if `due(pace, nth, now)` reads a unit out of RAM: the job
    /// waits for its units (all are asked for and pinned) and runs again
    /// once they are in.
    pub(super) fn due_wait(&mut self, pace: Pace, nth: usize, now: LogTime, disk: &mut DiskReads, sink: &mut Sink<E>) -> bool {
        let job = if pace == Pace::Tick { Job::Timers } else { Job::Repairs };
        let wait = self.ask_touched(|st, f| E::due_touches(st, pace, nth, now, f), Asker::Admitted, disk, sink).wait();
        wait.map(|p| self.wait_job(p, job)).is_some()
    }

    /// `job` waits for the units of `p`: once, so a job waiting already
    /// gives up its older pins.
    fn wait_job(&mut self, p: Pinned, job: Job) {
        if let Some(at) = self.job_waits.iter().position(|(_, j)| *j == job) {
            let (old, _) = self.job_waits.swap_remove(at);
            self.unpin(old);
        }
        self.job_waits.push((p, job));
    }

    /// True if `cold_jobs_due(now)` reads a unit out of RAM (as `due_wait`).
    pub(super) fn cold_wait(&mut self, now: LogTime, disk: &mut DiskReads, sink: &mut Sink<E>) -> bool {
        let merges = std::mem::take(&mut self.merges);
        let at = sink.now;
        let wait = self.ask_touched(|st, f| E::cold_touches(st, MERGE_JOB_KEYS, now, |k| merges.holds(k, at), f), Asker::Admitted, disk, sink).wait();
        self.merges = merges;
        wait.map(|p| self.wait_job(p, Job::ColdJobs)).is_some()
    }

    /// The units applying `cmds` touches, pinned, if some are out of RAM
    /// (all are asked for).
    pub(super) fn batch_units(&mut self, cmds: &[E::Cmd], disk: &mut DiskReads, sink: &mut Sink<E>) -> Option<Pinned> {
        let mut keys = std::mem::take(&mut self.touch_buf);
        keys.clear();
        self.state.touches(cmds, |k| keys.push(k));
        let wait = self.ask_units(&mut keys, Asker::Admitted, disk, sink).wait();
        self.touch_buf = keys;
        wait
    }

    /// Before the reindex jobs (owner Q14): a unit that left RAM is not
    /// linked to its block files, so the jobs do not name it. The keys the
    /// helper found in draining files are read back first (the jobs wait
    /// for them, pinned: true), which links them; else, if a draining file
    /// has keys out of RAM, the helper is asked for them (one ask at a
    /// time). O(draining files with keys out of RAM).
    pub(super) fn drain_wait(&mut self, disk: &mut DiskReads, sink: &mut Sink<E>) -> bool {
        if !self.drain_found.is_empty() {
            let mut keys = std::mem::take(&mut self.drain_found);
            let wait = self.ask_units(&mut keys, Asker::Admitted, disk, sink).wait();
            return wait.map(|p| self.wait_job(p, Job::ColdJobs)).is_some();
        }
        if self.drain_ask.is_some_and(|at| sink.now < at.plus_ms(DRAIN_ASK_RETRY_MS)) {
            return false;
        }
        let files: Vec<FileId> = self.state.sh.units.cold.draining_out().take(DRAIN_ASK_FILES).collect();
        if !files.is_empty() {
            sink.helper.push(FromEngine::DrainKeys { group: self.group, files, max: DRAIN_ASK_KEYS, after: self.drain_after });
            self.drain_ask = Some(sink.now);
        }
        false
    }

    /// The helper's answer to `FromEngine::DrainKeys` (`ToEngine::DrainKeys`):
    /// the keys are read back before the next reindex jobs. After a full
    /// answer the next ask may go at once and goes on after its last key;
    /// after a short one (the scan reached the end) it starts again from
    /// the first key, once `DRAIN_ASK_RETRY_MS` passed.
    pub fn drain_keys_found(&mut self, keys: Vec<Key>, now: Mono) {
        if !Self::evicting() {
            return;
        }
        let full = keys.len() >= DRAIN_ASK_KEYS as usize;
        self.drain_after = if full { keys.last().copied() } else { None };
        self.drain_ask = (!full).then_some(now);
        self.drain_found = keys.into_iter().take(DRAIN_ASK_KEYS as usize).map(bkey).collect();
    }

    /// True if every unit of `unit` is in RAM; else asks for the rest.
    pub(super) fn move_ready(&mut self, unit: MoveUnit, disk: &mut DiskReads, sink: &mut Sink<E>) -> bool {
        let mut out = std::mem::take(&mut self.move_buf);
        out.clear();
        let span = self.state.unit_out(unit, &mut out);
        let ready = out.is_empty() && span.is_none();
        for (k, r) in out.drain(..) {
            self.loads.unit(k, r, Asker::Admitted, disk, sink);
        }
        if let (Some(r), MoveUnit::VShard(v)) = (span, unit) {
            self.loads.span(v, r, disk, sink);
        }
        self.move_buf = out;
        ready
    }

    /// The first vshard applying `cmds` drops whole (`State::drops_whole`)
    /// with units out of RAM (all are asked for).
    pub(super) fn batch_drops(&mut self, cmds: &[E::Cmd], disk: &mut DiskReads, sink: &mut Sink<E>) -> Option<VShardId> {
        let mut vs = Vec::new();
        self.state.drops_whole(cmds, |v| vs.push(v));
        vs.into_iter().find(|v| !self.move_ready(MoveUnit::VShard(*v), disk, sink))
    }

    /// A unit of vshard `v` (or its span) is in RAM: a release or a move's step
    /// waiting for all of `v` goes on once nothing of it is being read.
    fn move_loads_in(&mut self, v: VShardId, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if self.loads.vshard_busy(v) {
            return;
        }
        if self.apply_wait_vshard == Some(v) {
            self.apply_wait_vshard = None;
            if !env.fenced {
                self.apply(raw, self.apply_limit, super::APPLY_SLICE_BYTES, env, sink);
            }
        }
        let waits = |a: &Admin| matches!(a, Admin::Export { unit, .. } | Admin::ExportLive { unit, .. } | Admin::Kept { unit, .. } if unit_vshard(*unit) == v);
        if let Some(admin) = self.units_wait.take_if(|a| waits(a)) {
            if env.fenced {
                sink.admin_done(admin, Err("not ready".into()));
            } else {
                // Checks again; asks for what left RAM meanwhile.
                self.admin(admin, raw, env, sink);
            }
        }
    }

    /// Client request `c` read a unit out of RAM and the disk reads queue
    /// is full, or its units would pin past the RAM budget (`why`):
    /// refused early, as a full query queue refuses it.
    pub(super) fn units_refused(&mut self, c: ClientRef, why: Refusal, sink: &mut Sink<E>) {
        self.stats.refused.add(why);
        sink.replies.push((c, error_reply::<E>(admission::retry(READ_QUEUE_WAIT_MS))));
    }

    /// A delivery entry of `stream` waits for unit `key` (`InAction::Load`).
    pub(super) fn delivery_unit(&mut self, stream: StreamKey, key: BKey, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        match self.state.sh.units.locate(key) {
            Locate::Read(r) => {
                self.loads.unit(key, r, Asker::Admitted, env.disk, sink);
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
    pub(super) fn whole_reads(&mut self, disk: &mut DiskReads, sink: &mut Sink<E>) {
        if Self::evicting() && self.writer.waits_source() && !self.loads.whole_busy() {
            if let Some(r) = self.state.snapshot_read() {
                self.loads.whole(r, disk, sink);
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

    /// The helper merged the base at `index` (`ToEngine::FileChanged`):
    /// read its sidecar, then adopt it, so the older files may go.
    /// A base at or below the adopted one (a removal) is ignored. While
    /// the leader loads (a restore adopts its own chain's base), or reads
    /// another sidecar, the newest one told waits for a tick.
    pub fn base_merged(&mut self, index: LogIndex, sink: &mut Sink<E>) {
        if !Self::evicting() || self.state.sh.units.base_index().is_some_and(|b| index <= b) {
            return;
        }
        self.base_next = self.base_next.max(Some(index));
        if self.phase == Phase::Serving {
            self.next_sidecar(sink);
        }
    }

    /// Read the sidecar of the newest base told, unless one is being read.
    fn next_sidecar(&mut self, sink: &mut Sink<E>) {
        if let Some(index) = self.base_next.take() {
            if !self.loads.sidecar(index, sink) {
                self.base_next = Some(index);
            }
        }
    }

    /// Adopt the base at `index` with its sidecar `bytes`; a bad sidecar
    /// is dropped (the older files then stay: disk, never a unit), and
    /// while a snapshot is being written it waits for a tick.
    fn adopt(&mut self, index: LogIndex, bytes: Vec<u8>) {
        match plinth_state::cache::decode_sidecar(&bytes) {
            Ok((pages, filter)) => {
                if !self.state.sh.units.adopt_base(SnapFileId { index, base: true }, pages, filter) {
                    self.base_wait = Some((index, bytes));
                }
            }
            Err(e) => warn!(self.log, "base not adopted: bad sidecar"; "group" => self.group.0, "base" => index.0, "why" => format!("{e:?}")),
        }
    }

    /// True if a base waits for the snapshot being written (tests).
    #[cfg(test)]
    pub(crate) fn base_waits(&self) -> bool {
        self.base_wait.is_some()
    }

    /// On a tick of a serving leader: a base waiting for the snapshot
    /// being written is adopted once it is not, and a base told while
    /// loading has its sidecar read.
    pub(super) fn adopt_waiting(&mut self, sink: &mut Sink<E>) {
        if let Some((index, bytes)) = self.base_wait.take() {
            self.adopt(index, bytes);
        }
        self.next_sidecar(sink);
    }

    /// The oldest local snapshot file a unit read may still need, one asked
    /// for before a newer base was adopted included
    /// (`GroupStatus::snap_floor`): the helper prunes none at or above it.
    pub fn snap_floor(&self) -> Option<LogIndex> {
        if !Self::evicting() {
            return None;
        }
        self.state.sh.units.cache_floor().into_iter().chain(self.loads.oldest_read()).min()
    }

    /// Close the snapshot files a newer base replaced (about once per
    /// second).
    pub(super) fn close_replaced_files(&mut self, disk: &mut DiskReads, sink: &mut Sink<E>) {
        if let Some(floor) = self.snap_floor() {
            self.loads.close_below(floor, disk, sink);
        }
    }

    /// Units an eviction must keep besides non-`Active` vshards: an active
    /// export, a move step waiting for its units (`Export`, `ExportLive`,
    /// `Kept`), or a vshard whose release/drop waits to apply.
    fn keep_units(&self) -> (Option<MoveUnit>, Option<MoveUnit>, Option<VShardId>) {
        let waiting = self.units_wait.as_ref().and_then(|a| match a {
            Admin::Export { unit, .. } | Admin::ExportLive { unit, .. } | Admin::Kept { unit, .. } => Some(*unit),
            _ => None,
        });
        (self.writer.export_unit(), waiting, self.apply_wait_vshard)
    }

    /// Units over the RAM budget leave (a bounded number looked at).
    pub(super) fn evict_some(&mut self) {
        if Self::evicting() {
            let (export, waiting, apply_vshard) = self.keep_units();
            let (vshards, units) = (&self.state.sh.vshards, &mut self.state.sh.units);
            units.evict_keep(EVICT_STEPS, |k| unit_kept(vshards, export, waiting, apply_vshard, k));
        }
    }

    /// Every clean unit leaves RAM except those being moved or loaded for a
    /// move (`Leader::debug_evict`).
    pub(super) fn evict_all_clean(&mut self) {
        let (export, waiting, apply_vshard) = self.keep_units();
        let (vshards, units) = (&self.state.sh.vshards, &mut self.state.sh.units);
        units.evict_all_clean_keep(|k| unit_kept(vshards, export, waiting, apply_vshard, k));
    }

    /// An IO of the unit reads finished. Returns false if it was not ours.
    pub(super) fn on_load_io(&mut self, seq: u64, input: Input, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> bool {
        if !self.loads.owns(seq) {
            return false;
        }
        for done in self.loads.on_input(seq, input, env.disk, sink) {
            match done {
                Loaded::Done(LoadOf::Unit(k), read, bytes) => match self.state.sh.units.load(k, &read, &bytes) {
                    Ok(UnitLoaded::Stale) => {
                        // Its file changed meanwhile: read it where it is now.
                        match self.state.sh.units.locate(k) {
                            Locate::Read(r) => {
                                self.loads.unit(k, r, Asker::Admitted, env.disk, sink);
                            }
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
                    self.whole_reads(env.disk, sink);
                }
                Loaded::Done(LoadOf::Span(v), read, bytes) => {
                    if let Err(e) = self.state.sh.units.load_span(v, &read, &bytes) {
                        sink.fail(format!("group {}: the base span of {:?} does not decode: {:?}", self.group.0, v, e));
                        continue;
                    }
                    self.move_loads_in(v, raw, env, sink);
                }
                Loaded::Sidecar(index, bytes) => {
                    self.adopt(index, bytes);
                    self.next_sidecar(sink);
                }
                Loaded::NoSidecar(index, why) => {
                    warn!(self.log, "base not adopted: no sidecar"; "group" => self.group.0, "base" => index.0, "why" => why);
                    self.next_sidecar(sink);
                }
                Loaded::Failed(what, why) => sink.fail(format!("group {}: reading {:?} back from its snapshot file failed: {}", self.group.0, what, why)),
            }
        }
        true
    }

    /// Unit `k` is in RAM: the steps that waited for it run again once
    /// all their units are in (each unpinned first; one that still misses
    /// a unit then waits and pins again).
    fn unit_in(&mut self, k: BKey, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        self.move_loads_in(k.0, raw, env, sink);
        if let Some(p) = self.apply_wait.take() {
            if p.has(k) && self.all_in(&p, env.disk, sink) {
                self.unpin(p);
                if !env.fenced {
                    self.apply(raw, self.apply_limit, super::APPLY_SLICE_BYTES, env, sink);
                }
            } else {
                self.apply_wait = Some(p);
            }
        }
        for (p, w) in std::mem::take(&mut self.unit_waiters) {
            if !p.has(k) || !self.all_in(&p, env.disk, sink) {
                self.unit_waiters.push((p, w));
                continue;
            }
            self.unpin(p);
            match w {
                UnitWaiter::Write(c, _, _, true) if env.fenced || self.phase != Phase::Serving => sink.replies.push((c, error_reply::<E>(CoreError::NotReady))),
                UnitWaiter::Write(c, at, req, true) => self.retry_write(c, at, req, raw, env, sink),
                UnitWaiter::Write(c, at, req, false) => self.client_write_ready(c, at, req, raw, env, sink),
                UnitWaiter::Read(c, _) if env.fenced => sink.replies.push((c, error_reply::<E>(CoreError::NotReady))),
                UnitWaiter::Read(c, req) => self.serve_read(c, req, raw, env, sink),
                UnitWaiter::Cont(purpose, cont, got) => self.read_continue(purpose, cont, got, raw, env, sink),
            }
        }
        for (p, job) in std::mem::take(&mut self.job_waits) {
            if !p.has(k) || !self.all_in(&p, env.disk, sink) {
                self.job_waits.push((p, job));
                continue;
            }
            self.unpin(p);
            if !env.fenced {
                self.job_again(job, raw, env, sink);
            }
        }
        for (stream, key) in std::mem::take(&mut self.unit_streams) {
            if key == k {
                if env.fenced {
                    let applied = self.state.inbound_applied(stream);
                    let _ = self.inbound.read_failed(stream, applied);
                } else {
                    self.delivery_unit_in(stream, raw, env, sink);
                }
            } else {
                self.unit_streams.push((stream, key));
            }
        }
    }

    /// A job that waited for a unit runs again (each looks for what is due
    /// now; a timer or repair in flight is not started twice).
    fn job_again(&mut self, job: Job, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        match job {
            Job::Timers => self.fire_timers(raw, env, sink),
            // A pass with reads in flight goes on; the next pass looks again.
            Job::Repairs if self.repairs == 0 => self.repair_pass(raw, env, sink),
            Job::Repairs => {}
            Job::ColdJobs => self.send_index_merges(env, sink),
        }
    }

    /// The simulator's check that no pin leaks: the units pinned are
    /// exactly the ones the waiting steps hold (else a violation).
    pub(super) fn check_pins(&self) {
        let held = self.apply_wait.iter().chain(self.unit_waiters.iter().map(|(p, _)| p)).chain(self.job_waits.iter().map(|(p, _)| p));
        if held.map(|p| p.keys.len()).sum::<usize>() != self.state.sh.units.pin_count() {
            self.state.sh.units.count_violation();
        }
    }

    /// The leadership ended: close the files, answer the waiting requests.
    /// Returns the steps that waited after their file reads, for the
    /// caller to end as it ends those still reading.
    pub(super) fn unit_loads_end(&mut self, err: &CoreError, disk: &mut DiskReads, sink: &mut Sink<E>) -> Vec<ReadFor<E::Then>> {
        self.loads.close_all(disk, sink);
        let mut parked = Vec::new();
        for (_, w) in self.unit_waiters.drain(..) {
            match w {
                UnitWaiter::Write(c, ..) | UnitWaiter::Read(c, _) => sink.replies.push((c, error_reply::<E>(err.clone()))),
                UnitWaiter::Cont(purpose, ..) => parked.push(purpose),
            }
        }
        self.unit_streams.clear();
        self.job_waits.clear();
        self.apply_wait = None;
        self.state.sh.units.unpin_all();
        if let Some(admin) = self.units_wait.take() {
            sink.admin_done(admin, Err(format!("{err:?}")));
        }
        parked
    }
}

/// The vshard of `unit`.
fn unit_vshard(unit: MoveUnit) -> VShardId {
    match unit {
        MoveUnit::VShard(v) => v,
        MoveUnit::Key(k) => k.vshard(),
    }
}

/// True if unit `k` must stay in RAM during eviction: its vshard is not
/// `Active`, an export or move-unit load covers it, or apply waits for it.
fn unit_kept(
    vshards: &plinth_core::FastMap<VShardId, plinth_state::streams::VShard>,
    export: Option<MoveUnit>,
    waiting: Option<MoveUnit>,
    apply_vshard: Option<VShardId>,
    k: BKey,
) -> bool {
    let has = |u: Option<MoveUnit>| u == Some(MoveUnit::VShard(k.0)) || u == Some(MoveUnit::Key(k.1));
    vshards.get(&k.0).is_some_and(|v| v.status != plinth_state::store::UnitStatus::Active) || has(export) || has(waiting) || apply_vshard == Some(k.0)
}
