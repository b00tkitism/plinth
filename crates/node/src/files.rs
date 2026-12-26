//! File IO of a group leader, as small state machines over `Output`s:
//! - [`Reads`]: the disk reads a state step asked for (`NeedRead`); a file
//!   no longer on the local disk is downloaded first (`crate::downloads`);
//! - [`Writer`]: snapshot, warm and export files, one at a time, each written
//!   as `<path>.tmp`, synced, renamed and its directory synced, so a crash
//!   never leaves a partial file under the final name;
//! - [`FileFeed`]: reads whole files in slices (snapshot restore, import
//!   staging).

use crate::downloads::{Wanted, DOWNLOAD_WAIT_MS};
use crate::fds::{DiskReads, Lane, READ_QUEUE_WAIT_MS};
use crate::sink::IoSink;
use crate::NodeEngine;
use plinth_core::control::Admin;
use plinth_core::io::{tag, FileId, IoError, Output};
use plinth_core::{FastMap, GroupId, LogIndex, LogTime, Mono, MoveUnit};
use plinth_core::engine::Engine;
use plinth_state::{FileRead, FileWrite};
use std::collections::VecDeque;

/// Bytes per read of a whole-file job.
pub(crate) const CHUNK_BYTES: usize = 1 << 20;

/// Bytes per write of a snapshot, side part or export. The state makes them
/// in one turn of the loop, and every other group of the engine waits for it:
/// 4 MiB took 25 ms.
pub(crate) const FILE_CHUNK_BYTES: usize = 256 << 10;

/// `snap/<group>`.
pub(crate) fn snap_dir(group: GroupId) -> String {
    format!("snap/{}", group.0)
}

/// `snap/<group>/<index:020>.snap`.
pub(crate) fn snap_path(group: GroupId, index: LogIndex) -> String {
    format!("snap/{}/{:020}.snap", group.0, index.0)
}

/// `snap/<group>/<index:020>.sec`: the side part of the snapshot at
/// `index` (per-key side state).
pub(crate) fn side_path(group: GroupId, index: LogIndex) -> String {
    format!("snap/{}/{:020}.sec", group.0, index.0)
}

/// `snap/<group>/<index:020>.base`: a whole state fetched from S3, kept
/// so the node's later deltas chain onto it after a restart.
pub(crate) fn base_path(group: GroupId, index: LogIndex) -> String {
    format!("snap/{}/{:020}.base", group.0, index.0)
}

/// `move/<unit>.exp`.
pub(crate) fn export_path<E: Engine>(unit: MoveUnit) -> String {
    format!("move/{}.exp", unit_name::<E>(unit))
}

/// A file-name-safe name of a move unit: its key kind's word
/// (`Engine::kind_name`), or `kind<n>`.
pub(crate) fn unit_name<E: Engine>(unit: MoveUnit) -> String {
    match unit {
        MoveUnit::VShard(v) => format!("vshard-{}", v.0),
        MoveUnit::Key(b) => match E::kind_name(b.kind) {
            Some(word) => format!("{word}-{}", b.id),
            None => format!("kind{}-{}", b.kind, b.id),
        },
    }
}

/// The parent directory of a relative path ("" for the data directory).
pub(crate) fn parent_dir(path: &str) -> String {
    path.rsplit_once('/').map_or(String::new(), |(dir, _)| dir.to_string())
}

/// The group and log index in a `warm/<group>/<index:020>.seg` path.
pub(crate) fn warm_location(path: &str) -> Option<(GroupId, LogIndex)> {
    let rest = path.strip_prefix("warm/")?;
    let (group, name) = rest.split_once('/')?;
    let group = group.parse().ok().map(GroupId)?;
    let digits = name.strip_suffix(".seg")?;
    if digits.len() != 20 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some((group, digits.parse().ok().map(LogIndex)?))
}

/// True for a block file path (`runs/<group>/<gen>-<crc>-<len>.blk`;
/// counted in the read stats). The state accepts only
/// exact `plinth_core::cold::FileId::key` names, so no other file is under `runs/`.
pub(crate) fn is_block_path(path: &str) -> bool {
    path.starts_with("runs/") && path.ends_with(".blk")
}

/// A snapshot file name in `snap/<group>/`: `(index, is_base)`.
pub(crate) fn parse_snap_name(name: &str) -> Option<(LogIndex, bool)> {
    let (digits, base) = if let Some(d) = name.strip_suffix(".base") {
        (d, true)
    } else {
        (name.strip_suffix(".snap")?, false)
    };
    if digits.len() != 20 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok().map(|i| (LogIndex(i), base))
}

/// The group whose file `path` is (`<kind>/<group>/<name>`).
pub(crate) fn group_of(path: &str) -> Option<GroupId> {
    path.split('/').nth(1)?.parse().ok().map(GroupId)
}

/// The group and index of a snapshot or its side part at `path`.
pub(crate) fn snapshot_of(path: &str) -> Option<(GroupId, LogIndex)> {
    let (group, name) = path.strip_prefix("snap/")?.split_once('/')?;
    let digits = name.strip_suffix(".snap").or(name.strip_suffix(".sec"))?;
    Some((GroupId(group.parse().ok()?), LogIndex(digits.parse().ok()?)))
}

/// The group and index of a base at `path` (`snap/<group>/<index:020>.base`).
pub(crate) fn merged_base_of(path: &str) -> Option<(GroupId, LogIndex)> {
    let (group, name) = path.strip_prefix("snap/")?.split_once('/')?;
    let group = GroupId(group.parse().ok()?);
    match parse_snap_name(name)? {
        (index, true) => Some((group, index)),
        (_, false) => None,
    }
}

/// The files to restore, oldest first, from a directory listing: the newest
/// base and every delta after it (or every delta if there is no base).
/// Returns the paths and the index the last one covers.
pub(crate) fn restore_chain(group: GroupId, names: &[String]) -> (Vec<String>, LogIndex) {
    let mut bases = Vec::new();
    let mut deltas = Vec::new();
    for name in names {
        match parse_snap_name(name) {
            Some((i, true)) => bases.push((i, name.clone())),
            Some((i, false)) => deltas.push((i, name.clone())),
            None => {}
        }
    }
    bases.sort();
    deltas.sort();
    let dir = snap_dir(group);
    let mut chain = Vec::new();
    let mut index = LogIndex(0);
    if let Some((i, name)) = bases.last() {
        chain.push(format!("{}/{}", dir, name));
        index = *i;
    }
    for (i, name) in deltas {
        if i > index {
            chain.push(format!("{}/{}", dir, name));
            index = i;
        }
    }
    (chain, index)
}

/// The local side part of the snapshot at `index`, if listed in `names`.
pub(crate) fn local_side(group: GroupId, names: &[String], index: LogIndex) -> Option<String> {
    let name = format!("{:020}.sec", index.0);
    names.contains(&name).then(|| side_path(group, index))
}

fn io_text(e: &IoError) -> String {
    match e {
        IoError::NotFound => "not found".into(),
        IoError::NoSpace => "no space".into(),
        IoError::Os(n) => format!("os error {}", n),
    }
}

// ----- reads ------------------------------------------------------------

/// `EMFILE`: this process has no descriptor left.
const EMFILE: i32 = 24;
/// `ENFILE`: the system has no file left.
const ENFILE: i32 = 23;
/// Ticks a job's opens are retried after `EMFILE`/`ENFILE` before the job
/// is answered `Busy` (one retry per leader tick).
pub(crate) const FD_RETRIES_MAX: u32 = 40;

/// True for `EMFILE`/`ENFILE`.
pub(crate) fn out_of_fds(e: &IoError) -> bool {
    matches!(e, IoError::Os(n) if *n == EMFILE || *n == ENFILE)
}

/// After an open failed for want of descriptors: close some idle cached
/// handles (once per failed open, whatever the reads waiting on it).
pub(crate) fn shed_if_out_of_fds(e: &IoError, disk: &mut DiskReads, sink: &mut IoSink) {
    if out_of_fds(e) {
        disk.fds.shed(&mut sink.out);
    }
}

/// Why a read job has no bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ReadFail {
    /// The engine's read queue is full, or no descriptor was free for a
    /// while: a load refusal (retry later), not a disk fault.
    Busy,
    /// The disk or the helper failed.
    Io(String),
    /// A new request's job waited `READ_QUEUE_WAIT_MS` for disk reads:
    /// dropped unread (a load refusal, retry later).
    Expired,
    /// A file it needs is not here yet: its download took longer than
    /// `DOWNLOAD_WAIT_MS`, or too many run (retry later).
    Away,
}

/// Which round of a read request a job is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Round {
    /// The first: the request is new.
    First,
    /// A later one: the request was admitted (its first round read). It
    /// goes ahead of new requests and is never dropped for waiting; the
    /// state bounds its rounds.
    Later,
}

/// A finished read job.
pub(crate) struct ReadDone<P, C> {
    /// What the reads were for.
    pub purpose: P,
    /// The state's continuation.
    pub cont: C,
    /// The reads, then those of the request's earlier rounds.
    pub reads: Vec<FileRead>,
    /// The bytes, in the order of the requested reads, or why there are none.
    pub result: Result<Vec<Vec<u8>>, ReadFail>,
}

struct ReadJob<P, C> {
    purpose: P,
    cont: C,
    /// The paths as the state named them (also the handle cache keys).
    reads: Vec<FileRead>,
    /// The reads of the request's earlier rounds.
    earlier: Vec<FileRead>,
    data: Vec<Vec<u8>>,
    /// Reads not ended.
    left: usize,
    /// Of those, the ones waiting for a download.
    away: usize,
    error: Option<ReadFail>,
    /// Holds its reads in `ReadSlots` (false while queued).
    started: bool,
    /// Reads it counts in `ReadSlots`: none while all it waits for are
    /// downloads.
    units: usize,
    /// When a new request's job was queued (`None` once started, and for
    /// later rounds): it is dropped unread after `READ_QUEUE_WAIT_MS`.
    queued_at: Option<Mono>,
    /// Opens retried after `EMFILE`/`ENFILE`.
    fd_retries: u32,
}

enum Step {
    /// An open of `path`, or of its downloaded copy, for every read waiting
    /// in `opening`.
    Open { path: String, copy: bool },
    /// A read on a pinned handle.
    Read { job: u64, idx: usize, file: FileId, copy: bool },
}

/// Read jobs of one leader (one lane of it). Handles come from the
/// engine's `FdCache` and stay open there; a job counts its reads in the
/// engine's `ReadSlots` while it runs, or waits until they fit. Every
/// request ends: a new one waits at most `READ_QUEUE_WAIT_MS` (then it is
/// answered "retry later", unread), an admitted one's later rounds go
/// first, their number bounded by the state, and each round waits at most
/// `DOWNLOAD_WAIT_MS` for files that are not here.
pub(crate) struct Reads<P, C> {
    group: GroupId,
    lane: Lane,
    jobs: FastMap<u64, ReadJob<P, C>>,
    steps: FastMap<u64, Step>,
    /// Reads waiting for the download of their path, oldest first. Those of
    /// jobs that gave up are skipped (`waits`).
    away: FastMap<String, VecDeque<(u64, usize)>>,
    /// Jobs with such reads, by when the first began to wait.
    away_since: VecDeque<(Mono, u64)>,
    /// Reads waiting for an open of their path already in flight: one
    /// open per path, whatever the number of reads.
    opening: FastMap<String, Vec<(u64, usize)>>,
    /// Reads of a file our writer has queued or is writing: path ->
    /// `(job, idx)`. They open once the write finishes (a `Slice` moves
    /// data out of RAM before it is in its segment on disk).
    parked: FastMap<String, Vec<(u64, usize)>>,
    /// New requests' jobs waiting for their reads to fit, oldest first.
    waiting: VecDeque<u64>,
    /// Later rounds waiting, oldest first (started before `waiting`).
    waiting_later: VecDeque<u64>,
    /// Reads whose open is sent again at the next tick (descriptor limit
    /// reached).
    retry: Vec<(u64, usize)>,
    /// Feed reads (`reading_written`): never wait for our writer, and take a
    /// short read of a warm segment that ends at its trailer as its end.
    feed: bool,
}

impl<P, C> Reads<P, C> {
    /// No jobs.
    pub fn new(group: GroupId, lane: Lane) -> Self {
        Self {
            group,
            lane,
            jobs: FastMap::default(),
            steps: FastMap::default(),
            away: FastMap::default(),
            away_since: VecDeque::new(),
            opening: FastMap::default(),
            parked: FastMap::default(),
            waiting: VecDeque::new(),
            waiting_later: VecDeque::new(),
            retry: Vec::new(),
            feed: false,
        }
    }

    /// Reads of bytes known written (a feed reader's: the open segment up
    /// to `Writer::warm_written`, closed segments to their end): they do not
    /// wait for a write of their file in flight, and a short read of a warm
    /// segment that ends at the segment's trailer is the segment's end, not
    /// a partial copy.
    pub fn reading_written(mut self) -> Self {
        self.feed = true;
        self
    }

    /// Jobs running or waiting for a slot.
    pub fn len(&self) -> usize {
        self.jobs.len()
    }

    /// Bytes held by jobs: buffers already read, kept until the job ends.
    pub fn ram_bytes(&self) -> usize {
        self.jobs.values().map(|j| j.data.iter().map(Vec::capacity).sum::<usize>()).sum()
    }

    /// True if the token is one of ours.
    pub fn owns(&self, seq: u64) -> bool {
        self.steps.contains_key(&seq)
    }

    /// Paths with reads waiting for our writer, sorted (for traces).
    pub fn parked_paths(&self) -> Vec<String> {
        let mut paths: Vec<String> = self.parked.keys().cloned().collect();
        paths.sort_unstable();
        paths
    }

    /// Start reading, or queue until the reads fit. Returns the result at
    /// once if there is nothing to read, or `Busy` if the engine's read
    /// queue is full (or, for a new request, past capacity). A later round
    /// goes ahead of new requests. Bytes `writer` has queued or is writing
    /// are read after that write ([`Reads::on_landed`],
    /// [`Reads::on_file_written`], [`Reads::on_file_failed`]).
    // The arguments are the job (reads, continuation, purpose, round) and
    // the leader's and engine's parts it uses; a struct would only rename them.
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        &mut self,
        mut reads: Vec<FileRead>,
        cont: C,
        purpose: P,
        round: Round,
        writer: &Writer,
        disk: &mut DiskReads,
        sink: &mut IoSink,
    ) -> Option<ReadDone<P, C>> {
        let mut earlier = if round == Round::Later { disk.end_step(sink) } else { Vec::new() };
        if reads.is_empty() {
            return Some(ReadDone { purpose, cont, reads: earlier, result: Ok(Vec::new()) });
        }
        // Index reads the index cache keeps are answered from it;
        // only the others go to the disk and count in the slots.
        let mut data = vec![Vec::new(); reads.len()];
        let mut units = reads.len();
        for (r, d) in reads.iter().zip(data.iter_mut()) {
            if let Some(kept) = r.keep.then(|| disk.index.get(&r.path, r.offset, r.len)).flatten() {
                *d = kept;
                units -= 1;
            }
        }
        if units == 0 {
            reads.append(&mut earlier);
            return Some(ReadDone { purpose, cont, reads, result: Ok(data) });
        }
        let later = round == Round::Later;
        let started = if later { disk.slots.take_later(units) } else { disk.slots.take(units) };
        if !started {
            let queued = if later {
                disk.slots.enqueue_later(self.group, self.lane, units, sink.now)
            } else {
                disk.slots.enqueue(self.group, self.lane, units, sink.now)
            };
            if !queued {
                return Some(ReadDone { purpose, cont, reads, result: Err(ReadFail::Busy) });
            }
        }
        let from_disk = |(r, d): (&FileRead, &Vec<u8>)| d.is_empty() && is_block_path(&r.path);
        disk.slots.note_reads(units, reads.iter().zip(&data).filter(|x| from_disk(*x)).count());
        let job = sink.next_id();
        let queued_at = (!started && !later).then_some(sink.now);
        let j = ReadJob { purpose, cont, reads, earlier, data, left: units, away: 0, error: None, started, units, queued_at, fd_retries: 0 };
        self.jobs.insert(job, j);
        if started {
            self.begin(job, writer, disk, sink);
        } else if later {
            self.waiting_later.push_back(job);
        } else {
            self.waiting.push_back(job);
        }
        None
    }

    /// Reads came free for this lane: start its next waiting job (later
    /// rounds first), or, if it is a new request's job that waited
    /// `READ_QUEUE_WAIT_MS`, drop it unread and return it (`Expired`) to be
    /// answered. Nothing if none waits (its entry was left by a cancel).
    pub fn start_next(&mut self, writer: &Writer, disk: &mut DiskReads, sink: &mut IoSink) -> Option<ReadDone<P, C>> {
        while let Some(job) = self.waiting_later.pop_front().or_else(|| self.waiting.pop_front()) {
            let Some(j) = self.jobs.get_mut(&job) else { continue };
            if j.queued_at.is_some_and(|at| sink.now >= at.plus_ms(READ_QUEUE_WAIT_MS)) {
                disk.slots.expired();
                let j = self.jobs.remove(&job)?;
                return Some(ReadDone { purpose: j.purpose, cont: j.cont, reads: j.reads, result: Err(ReadFail::Expired) });
            }
            j.started = true;
            j.queued_at = None;
            disk.slots.dequeued(j.units);
            self.begin(job, writer, disk, sink);
            return None;
        }
        None
    }

    fn begin(&mut self, job: u64, writer: &Writer, disk: &mut DiskReads, sink: &mut IoSink) {
        let reads = self.jobs.get(&job).map_or(0, |j| j.reads.len());
        for idx in 0..reads {
            // Answered by the index cache already (`start`).
            if self.jobs.get(&job).is_some_and(|j| !j.data[idx].is_empty()) {
                continue;
            }
            let Some(r) = self.jobs.get(&job).map(|j| &j.reads[idx]) else { return };
            if !self.feed && writer.lacks(r) {
                self.parked.entry(r.path.clone()).or_default().push((job, idx));
            } else {
                self.open(job, idx, disk, sink);
            }
        }
    }

    /// Our writer wrote more of the segment `path` and is not done with it
    /// (more appends, or the syncs of its end): open the reads that waited only
    /// for those bytes.
    pub fn on_landed(&mut self, path: &str, writer: &Writer, disk: &mut DiskReads, sink: &mut IoSink) {
        for (job, idx) in self.parked.remove(path).unwrap_or_default() {
            // One of a job gone meanwhile is dropped.
            let Some(r) = self.jobs.get(&job).map(|j| &j.reads[idx]) else { continue };
            if writer.lacks(r) {
                self.parked.entry(path.to_string()).or_default().push((job, idx));
            } else {
                self.open(job, idx, disk, sink);
            }
        }
    }

    /// Our writer finished `path`: open the reads waiting for it.
    pub fn on_file_written(&mut self, path: &str, disk: &mut DiskReads, sink: &mut IoSink) {
        for (job, idx) in self.parked.remove(path).unwrap_or_default() {
            // A job gone meanwhile is skipped by `open`.
            self.open(job, idx, disk, sink);
        }
    }

    /// Our writer failed to write `path`: fail the reads waiting for it.
    /// Returns the jobs that finished.
    pub fn on_file_failed(&mut self, path: &str, why: &str, disk: &mut DiskReads) -> Vec<ReadDone<P, C>> {
        let mut done = Vec::new();
        for (job, _) in self.parked.remove(path).unwrap_or_default() {
            if let Some(d) = self.fail(job, ReadFail::Io(format!("writing {} failed: {}", path, why)), disk) {
                done.push(d);
            }
        }
        done
    }

    /// Read the path of read `idx` of `job`: on a cached handle at once,
    /// else after the one open of that path in flight (sent now if there is
    /// none). The path is copied only for a new open.
    fn open(&mut self, job: u64, idx: usize, disk: &mut DiskReads, sink: &mut IoSink) {
        let Some(path) = self.jobs.get(&job).map(|j| &j.reads[idx].path) else { return };
        if let Some(file) = disk.fds.get(path) {
            self.read(job, idx, file, false, sink);
            return;
        }
        if let Some(w) = self.opening.get_mut(path) {
            w.push((job, idx));
            return;
        }
        disk.fds.begin_open(path);
        let path = path.clone();
        let token = sink.token(tag::QUERY, self.group);
        self.steps.insert(token.seq, Step::Open { path: path.clone(), copy: false });
        self.opening.insert(path.clone(), vec![(job, idx)]);
        sink.out.push(Output::Open { token, path, create: false });
    }

    /// Open the downloaded copy `at` of `path` for `reads`; its handle is
    /// cached under that path (the same closed file), so later reads of it
    /// need neither a download nor an open.
    fn open_copy(&mut self, path: String, at: String, reads: Vec<(u64, usize)>, disk: &mut DiskReads, sink: &mut IoSink) {
        if let Some(w) = self.opening.get_mut(&path) {
            w.extend(reads);
            return;
        }
        disk.fds.begin_open(&path);
        let token = sink.token(tag::QUERY, self.group);
        self.steps.insert(token.seq, Step::Open { path: path.clone(), copy: true });
        self.opening.insert(path, reads);
        sink.out.push(Output::Open { token, path: at, create: false });
    }

    /// Send the read of `idx` on a handle pinned for it.
    fn read(&mut self, job: u64, idx: usize, file: FileId, copy: bool, sink: &mut IoSink) {
        let Some(r) = self.jobs.get(&job).map(|j| &j.reads[idx]) else { return };
        let (offset, len) = (r.offset, r.len);
        let token = sink.token(tag::QUERY, self.group);
        sink.out.push(Output::Read { token, file, offset, len });
        self.steps.insert(token.seq, Step::Read { job, idx, file, copy });
    }

    /// `Opened` for one of our tokens. Returns the jobs that finished.
    pub fn on_opened(&mut self, seq: u64, result: Result<(FileId, u64), IoError>, disk: &mut DiskReads, sink: &mut IoSink) -> Vec<ReadDone<P, C>> {
        let mut done = Vec::new();
        match self.steps.remove(&seq) {
            Some(Step::Open { path, copy }) => {
                let waiters = self.opening.remove(&path).unwrap_or_default();
                match result {
                    Ok((file, _)) => {
                        // Pinned once by `opened`, once more per further read.
                        let file = disk.fds.opened(&path, file, copy, &mut sink.out);
                        if waiters.is_empty() {
                            disk.fds.unpin(file, &mut sink.out);
                        }
                        for (n, (job, idx)) in waiters.into_iter().enumerate() {
                            if n > 0 {
                                disk.fds.pin(file);
                            }
                            self.read(job, idx, file, copy, sink);
                        }
                    }
                    Err(e) => {
                        disk.fds.open_ended(&path);
                        shed_if_out_of_fds(&e, disk, sink);
                        if copy && !out_of_fds(&e) {
                            disk.downloads.forget(&path);
                        }
                        for (job, idx) in waiters {
                            done.extend(self.open_failed(job, idx, copy, &e, disk, sink));
                        }
                    }
                }
            }
            Some(step) => {
                // Not an open: keep it for its own input.
                self.steps.insert(seq, step);
            }
            None => {}
        }
        done
    }

    /// An open for one read failed. `EMFILE`/`ENFILE` is a shortage, not a
    /// fault: the open is sent again at the next tick
    /// ([`Reads::retry_opens`]; idle handles were shed once per failed
    /// open). A missing local file is downloaded from S3.
    fn open_failed(&mut self, job: u64, idx: usize, copy: bool, e: &IoError, disk: &mut DiskReads, sink: &mut IoSink) -> Option<ReadDone<P, C>> {
        match e {
            e if out_of_fds(e) => {
                let j = self.jobs.get_mut(&job)?;
                j.fd_retries += 1;
                if j.fd_retries > FD_RETRIES_MAX {
                    return self.fail(job, ReadFail::Busy, disk);
                }
                self.retry.push((job, idx));
                None
            }
            IoError::NotFound if !copy => self.download(job, idx, disk, sink),
            e => {
                if !copy {
                    disk.damaged(&self.jobs.get(&job)?.reads[idx].path, sink);
                }
                self.fail(job, ReadFail::Io(io_text(e)), disk)
            }
        }
    }

    /// Send again the opens that found no descriptor (every tick). Bounded
    /// by the reads in flight.
    pub fn retry_opens(&mut self, writer: &Writer, disk: &mut DiskReads, sink: &mut IoSink) {
        for (job, idx) in std::mem::take(&mut self.retry) {
            let Some(r) = self.jobs.get(&job).map(|j| &j.reads[idx]) else { continue };
            if !self.feed && writer.lacks(r) {
                self.parked.entry(r.path.clone()).or_default().push((job, idx));
            } else {
                self.open(job, idx, disk, sink);
            }
        }
    }

    /// The local file is missing (or a short warm segment): read its copy
    /// from S3, once that is here. The read gives up its place on the disk
    /// until then.
    fn download(&mut self, job: u64, idx: usize, disk: &mut DiskReads, sink: &mut IoSink) -> Option<ReadDone<P, C>> {
        let j = self.jobs.get(&job)?;
        if let Some(why) = j.error.clone() {
            return self.fail(job, why, disk);
        }
        let path = j.reads[idx].path.clone();
        match disk.downloads.want(&path, self.group, sink) {
            Wanted::Here(at) => {
                self.open_copy(path, at, vec![(job, idx)], disk, sink);
                None
            }
            Wanted::Coming => self.wait_for(path, job, idx, disk, sink.now),
            Wanted::Full => self.fail(job, ReadFail::Away, disk),
            Wanted::Unknown => self.fail(job, ReadFail::Io("not found".into()), disk),
        }
    }

    /// Read `idx` of `job` waits for the download of `path`.
    fn wait_for(&mut self, path: String, job: u64, idx: usize, disk: &mut DiskReads, now: Mono) -> Option<ReadDone<P, C>> {
        let j = self.jobs.get_mut(&job)?;
        if j.away == 0 {
            self.away_since.push_back((now, job));
        }
        j.away += 1;
        j.units -= 1;
        disk.slots.release(1);
        let mut waiting = self.away.remove(&path).unwrap_or_default();
        while waiting.front().is_some_and(|(job, _)| !self.waits(*job)) {
            waiting.pop_front();
        }
        waiting.push_back((job, idx));
        self.away.insert(path, waiting);
        self.settle(job, disk)
    }

    /// True if `job` waits for downloads (false: it gave up, or ended).
    fn waits(&self, job: u64) -> bool {
        self.jobs.get(&job).is_some_and(|j| j.away > 0)
    }

    /// The download of `path` ended (`copy`: where its copy is): the reads
    /// waiting for it take places on the disk again, or fail. Returns the
    /// jobs that finished.
    pub fn on_downloaded(&mut self, path: &str, copy: &Result<String, String>, disk: &mut DiskReads, sink: &mut IoSink) -> Vec<ReadDone<P, C>> {
        let mut waiting = self.away.remove(path).unwrap_or_default();
        let at = match copy {
            Ok(at) => at.clone(),
            Err(why) => return waiting.iter().filter_map(|(job, _)| self.give_up(*job, ReadFail::Io(why.clone()), disk)).collect(),
        };
        waiting.retain(|(job, _)| self.waits(*job));
        for (job, _) in &waiting {
            if let Some(j) = self.jobs.get_mut(job) {
                j.away -= 1;
                j.units += 1;
            }
        }
        disk.downloads.end_waits(waiting.len());
        disk.slots.force(waiting.len());
        if !waiting.is_empty() {
            self.open_copy(path.to_string(), at, waiting.into(), disk, sink);
        }
        Vec::new()
    }

    /// End the jobs that waited `DOWNLOAD_WAIT_MS` for downloads (every
    /// tick; O(1) while none is due). The downloads go on.
    pub fn expire_downloads(&mut self, disk: &mut DiskReads, now: Mono) -> Vec<ReadDone<P, C>> {
        let mut done = Vec::new();
        while let Some(&(at, job)) = self.away_since.front() {
            if now < at.plus_ms(DOWNLOAD_WAIT_MS) {
                break;
            }
            self.away_since.pop_front();
            done.extend(self.give_up(job, ReadFail::Away, disk));
        }
        done
    }

    /// `job` waits for no download any more: it fails once its reads on the
    /// disk ended. Nothing if it waits for none.
    fn give_up(&mut self, job: u64, why: ReadFail, disk: &mut DiskReads) -> Option<ReadDone<P, C>> {
        let j = self.jobs.get_mut(&job).filter(|j| j.away > 0)?;
        j.error.get_or_insert(why);
        self.settle(job, disk)
    }

    /// `Read` for one of our tokens.
    pub fn on_read(&mut self, seq: u64, result: Result<Vec<u8>, IoError>, disk: &mut DiskReads, sink: &mut IoSink) -> Option<ReadDone<P, C>> {
        let Some(Step::Read { job, idx, file, copy }) = self.steps.remove(&seq) else { return None };
        disk.fds.unpin(file, &mut sink.out);
        match result {
            // A local warm segment shorter than the record: a partial file a
            // crashed or replaced leadership left (the sweep removes those
            // of led groups; others, e.g. a source group's file read for
            // imported keys, may still be here). Never served: its handle
            // is dropped and the closed segment downloaded instead.
            Ok(bytes)
                if !copy
                    && (bytes.len() as u64) < u64::from(self.jobs.get(&job)?.reads[idx].len)
                    && warm_location(&self.jobs.get(&job)?.reads[idx].path).is_some()
                    && !(self.feed && ends_at_trailer(self.jobs.get(&job)?.reads[idx].offset, &bytes)) =>
            {
                if let Some(path) = self.jobs.get(&job).map(|j| j.reads[idx].path.clone()) {
                    // Not its downloaded copy, if there is one.
                    disk.fds.invalidate(&path, &mut sink.out);
                    disk.index.forget(&path);
                }
                plinth_core::buf::recycle(bytes);
                self.download(job, idx, disk, sink)
            }
            Ok(bytes) => {
                let j = self.jobs.get_mut(&job)?;
                let r = &j.reads[idx];
                if (bytes.len() as u64) < u64::from(r.len) && plinth_core::cold::FileId::parse(&r.path).is_some() {
                    // A block file that lost its end: the state refuses the
                    // bytes, and nothing in them fails a check.
                    disk.damaged(&r.path, sink);
                } else if r.keep {
                    disk.index.put(&r.path, r.offset, r.len, &bytes);
                }
                j.data[idx] = bytes;
                j.left -= 1;
                self.settle(job, disk)
            }
            Err(e) => {
                disk.damaged(&self.jobs.get(&job)?.reads[idx].path, sink);
                self.fail(job, ReadFail::Io(io_text(&e)), disk)
            }
        }
    }

    fn fail(&mut self, job: u64, why: ReadFail, disk: &mut DiskReads) -> Option<ReadDone<P, C>> {
        let j = self.jobs.get_mut(&job)?;
        j.error.get_or_insert(why);
        j.left -= 1;
        self.settle(job, disk)
    }

    /// A read of `job` ended, or waits for a download now: with none left on
    /// the disk the job gives up its places there, and with none left at all
    /// it is finished. A failed job waits for no download.
    fn settle(&mut self, job: u64, disk: &mut DiskReads) -> Option<ReadDone<P, C>> {
        let j = self.jobs.get_mut(&job)?;
        if j.error.is_some() {
            disk.downloads.end_waits(j.away);
            j.left -= j.away;
            j.away = 0;
        }
        if j.left > j.away {
            return None;
        }
        disk.slots.release(std::mem::take(&mut j.units));
        if j.left > 0 {
            return None;
        }
        let mut j = self.jobs.remove(&job)?;
        j.reads.append(&mut j.earlier);
        let result = match j.error {
            Some(e) => {
                for b in j.data {
                    plinth_core::buf::recycle(b);
                }
                Err(e)
            }
            None => Ok(j.data),
        };
        Some(ReadDone { purpose: j.purpose, cont: j.cont, reads: j.reads, result })
    }

    /// Drop every job (leadership lost): release their slots, queue places
    /// and handles (cached handles stay cached). Late completions are not
    /// ours any more. Returns the purposes, oldest job first, so their
    /// waiters can be failed. Walks steps and jobs in token order, so the
    /// outputs and answers do not depend on hash order.
    pub fn cancel_all(&mut self, disk: &mut DiskReads, sink: &mut IoSink) -> Vec<P> {
        let jobs = std::mem::take(&mut self.jobs);
        let mut steps: Vec<(u64, Step)> = self.steps.drain().collect();
        steps.sort_unstable_by_key(|(seq, _)| *seq);
        for (_, step) in steps {
            match step {
                Step::Open { path, .. } => disk.fds.open_ended(&path),
                Step::Read { file, .. } => disk.fds.unpin(file, &mut sink.out),
            }
        }
        let waiting = jobs.values().filter(|j| !j.started).count();
        for j in jobs.values().filter(|j| j.started) {
            disk.slots.release(j.units);
            disk.downloads.end_waits(j.away);
        }
        disk.slots.cancel(self.group, self.lane, waiting);
        self.away.clear();
        self.away_since.clear();
        self.opening.clear();
        self.parked.clear();
        self.waiting.clear();
        self.waiting_later.clear();
        self.retry.clear();
        let mut jobs: Vec<(u64, ReadJob<P, C>)> = jobs.into_iter().collect();
        jobs.sort_unstable_by_key(|(id, _)| *id);
        jobs.into_iter()
            .map(|(_, j)| {
                for b in j.data {
                    plinth_core::buf::recycle(b);
                }
                j.purpose
            })
            .collect()
    }
}

/// True if `bytes`, read at `offset` up to the file's end, end with a
/// closed segment's trailer stating that length.
fn ends_at_trailer(offset: u64, bytes: &[u8]) -> bool {
    use plinth_state::segment::{trailer, TRAILER_BYTES};
    let Some(tail) = bytes.len().checked_sub(TRAILER_BYTES).map(|at| &bytes[at..]) else { return false };
    trailer(tail, offset + bytes.len() as u64).is_some()
}

// ----- file writes ------------------------------------------------------

/// What a file is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum WriteKind {
    /// A snapshot as of the index given when it was queued.
    Snapshot,
    /// The side part of the snapshot at the index given (written before
    /// it), of this log time.
    Side(LogTime),
    /// An append to the warm segment whose first slice is at this index.
    Warm(LogIndex),
    /// A move export, answered to `admin` when done.
    Export {
        /// Unit.
        unit: MoveUnit,
        /// The admin step to answer.
        admin: Admin,
    },
}

/// Where whole-file content comes from.
pub(crate) trait ChunkSource {
    /// Next snapshot chunk (of the snapshot begun before it was queued).
    fn next_snapshot_chunk(&mut self, max: usize) -> Option<Vec<u8>>;
    /// Next export chunk.
    fn next_export_chunk(&mut self, max: usize) -> Option<Vec<u8>>;
    /// Next chunk of the snapshot's side part.
    fn next_side_chunk(&mut self, max: usize) -> Option<Vec<u8>>;
    /// An empty snapshot chunk means: wait for a read of the state's own
    /// files (`State::snapshot_read`, a RAM cache's whole snapshot); the
    /// caller resumes the write (`Writer::resume`) after it.
    fn snapshot_waits(&self) -> bool {
        false
    }
    /// Why the snapshot cannot go on (a file it merges is bad).
    fn snapshot_failed(&self) -> Option<String> {
        None
    }
}

impl<E: NodeEngine> ChunkSource for plinth_state::State<E> {
    fn next_snapshot_chunk(&mut self, max: usize) -> Option<Vec<u8>> {
        self.snapshot_next(max)
    }
    fn next_export_chunk(&mut self, max: usize) -> Option<Vec<u8>> {
        self.export_next(max)
    }
    fn next_side_chunk(&mut self, max: usize) -> Option<Vec<u8>> {
        self.side_next(max)
    }
    fn snapshot_waits(&self) -> bool {
        self.snapshot_read().is_some()
    }
    fn snapshot_failed(&self) -> Option<String> {
        plinth_state::State::snapshot_failed(self).map(str::to_string)
    }
}

/// A write that finished: a whole file (complete and durable), or an
/// append to a warm segment (durable and complete only when `closed`).
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Written {
    /// What it is.
    pub kind: WriteKind,
    /// Snapshot or warm index (0 for exports).
    pub index: LogIndex,
    /// Final relative path.
    pub path: String,
    /// Length (of the whole file so far).
    pub len: u64,
    /// CRC32C of the whole file so far.
    pub crc: u32,
    /// The file is complete and synced: upload it.
    pub closed: bool,
    /// A warm append that held a feed record (`FileWrite::fed`).
    pub fed: bool,
}

/// A file write that failed; the job is dropped.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct WriteFailed {
    /// What it was.
    pub kind: WriteKind,
    /// Final relative path it was written to.
    pub path: String,
    /// Why.
    pub why: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    RemoveTmp(u64),
    Open(u64),
    /// Waiting for the state to read its own files (`ChunkSource::snapshot_waits`).
    Source,
    Write(u64),
    Sync(u64),
    /// Periodic sync: waiting for a syncfs (`Writer::syncfs_landed`). A
    /// written snapshot waits for one issued after its writes, instead of
    /// its own sync; a closing segment append waits for one issued after
    /// the close was applied, before it writes anything.
    SyncFs,
    /// Written (and a whole file synced), waiting for the group's quorum-durable index to reach the log index the job's
    /// bytes hold (`Writer::set_durable`): a closing append writes
    /// nothing yet, a whole file is not renamed into place yet.
    Quorum,
    /// Removing a segment file that cannot become the segment
    /// (`Writer::remove_segment`); the write then fails.
    RemoveBad(u64),
    Rename(u64),
    SyncDir(u64),
}

struct Job {
    kind: WriteKind,
    index: LogIndex,
    /// The log index whose apply the bytes reflect (`Stage::Quorum`).
    covers: LogIndex,
    path: String,
    bytes: Option<Vec<u8>>,
    file: Option<FileId>,
    offset: u64,
    /// Bytes of the file known written (`offset` runs ahead while a write
    /// is in flight).
    done: u64,
    crc: u32,
    stage: Stage,
    /// A warm segment append (written in place, no temporary file).
    append: Option<Append>,
    /// Opens of this job that found no descriptor, each retried.
    fd_retries: u32,
    /// Its open found no descriptor: open again at the next tick.
    reopen: bool,
    /// Why its file goes (`Stage::RemoveBad`).
    bad: String,
}

/// How a warm segment append ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Append {
    /// Sync, close and upload the segment after the write.
    close: bool,
    /// Length of the file found when the segment was opened at offset 0
    /// (a copy from an earlier leadership or a keeper download).
    found: u64,
    /// The bytes hold a feed record (`FileWrite::fed`).
    fed: bool,
}

/// The warm segment open for appends: written up to `len`.
struct OpenSeg {
    /// Its index (`warm/<group>/<index>.seg`).
    index: LogIndex,
    path: String,
    file: FileId,
    len: u64,
    found: u64,
}

/// A queued whole-file write; its content is pulled from the state while
/// writing.
enum Queued {
    /// At this index; whole (not a delta).
    Snapshot(LogIndex, bool),
    Side(LogIndex, LogTime),
    Export { unit: MoveUnit, admin: Admin, path: String, covers: LogIndex },
}

/// Which of the writer's two jobs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WriteLane {
    /// Warm segment appends.
    Append,
    /// Snapshots and exports.
    File,
}

/// File writes of one leader, in two lanes that run at once: warm
/// segment appends, in order (written in place; `close` syncs the
/// segment), and whole files (snapshots, exports: a temporary file renamed
/// when complete), in order. A slice's append is not held up while a big
/// snapshot streams. A whole file starts only once every append queued
/// before it is done, so a snapshot is never on disk before the segments
/// it refers to. The lanes never write the same path.
///
/// The queues are bounded by construction: at most one snapshot and one
/// export are queued (checked by the callers), and the leader proposes one
/// `Slice` at a time, so appends arrive one or two (with a `Freeze`) per
/// commit round.
pub(crate) struct Writer {
    group: GroupId,
    /// Appends, each with the log index whose apply produced it.
    appends: VecDeque<(FileWrite, LogIndex)>,
    /// Whole files, each with the count of appends queued before it.
    files: VecDeque<(Queued, u64)>,
    /// The append being written.
    append: Option<Job>,
    /// The snapshot or export being written.
    active: Option<Job>,
    seg: Option<OpenSeg>,
    /// Appends queued so far, and ended so far (written or failed).
    appends_queued: u64,
    appends_ended: u64,
    /// The snapshot being written is whole (else a delta): for `DiskBytes`.
    snapshot_whole: bool,
    /// Periodic sync (`sync_on_commit = false`): log writes are durable
    /// only at the engine's next syncfs, so a snapshot is made durable by
    /// one issued after its writes, which covers the entries it holds too.
    /// With its own sync it could outlive them at a power loss. A segment
    /// is closed only after one issued after its close was applied: a
    /// close synced before its entries could outlive them, and the history
    /// after the loss would write another segment under its name, refused
    /// as stale here and, uploaded already, never verified in S3.
    periodic: bool,
    /// A voter of the group syncs its log now and then, maybe not this
    /// engine: whole files and closes wait for `durable`.
    quorum: bool,
    /// With `quorum`: the group's quorum-durable index, the highest log
    /// index a quorum of its voters holds on disk (`set_durable`). No
    /// segment closes, and no whole file is renamed into place (so none
    /// is uploaded), above it: a pair of voters that can still elect a
    /// leader always holds the entries of every closed object.
    durable: LogIndex,
}

impl Writer {
    /// Idle.
    pub fn new(group: GroupId) -> Self {
        Self {
            group,
            appends: VecDeque::new(),
            files: VecDeque::new(),
            append: None,
            active: None,
            seg: None,
            appends_queued: 0,
            appends_ended: 0,
            snapshot_whole: false,
            periodic: false,
            quorum: false,
            durable: LogIndex(0),
        }
    }

    /// Idle, for an engine syncing periodically if `periodic`.
    pub fn with_sync(group: GroupId, periodic: bool) -> Self {
        Self { periodic, ..Self::new(group) }
    }

    /// From now on nothing is closed or put in place above the
    /// quorum-durable index (`set_durable`).
    pub fn wait_for_quorum(&mut self) {
        self.quorum = true;
    }

    /// The quorum-durable index is not known to be above `mark` any more: a
    /// new leader has not said how far it is.
    pub fn lower_durable(&mut self, mark: LogIndex) {
        self.durable = self.durable.min(mark);
    }

    /// Queue a warm segment write (`FileWrite`: offset 0 starts the file
    /// anew, `close` ends it) produced by applying log index `covers`.
    pub fn push_append(&mut self, write: FileWrite, covers: LogIndex) {
        self.appends.push_back((write, covers));
        self.appends_queued += 1;
    }

    /// Queue a snapshot begun at `index` (`State::snapshot_begin`); it is
    /// written when earlier whole files and appends are done.
    pub fn push_snapshot(&mut self, index: LogIndex, whole: bool) {
        self.files.push_back((Queued::Snapshot(index, whole), self.appends_queued));
    }

    /// Queue the side part of the snapshot about to be queued
    /// (`State::side_begin`): written first, so a snapshot file
    /// never exists without its part.
    pub fn push_side(&mut self, index: LogIndex, time: LogTime) {
        self.files.push_back((Queued::Side(index, time), self.appends_queued));
    }

    /// A side part failed: drop its snapshot (queued after it; one
    /// snapshot at a time) too. True if one was queued.
    pub fn drop_queued_snapshot(&mut self) -> bool {
        let before = self.files.len();
        self.files.retain(|(q, _)| !matches!(q, Queued::Snapshot(..)));
        self.files.len() != before
    }

    /// Queue an export whose `export_begin` already succeeded, of the
    /// state as of log index `covers`.
    pub fn push_export(&mut self, unit: MoveUnit, admin: Admin, path: String, covers: LogIndex) {
        self.files.push_back((Queued::Export { unit, admin, path, covers }, self.appends_queued));
    }

    /// True if a snapshot is queued or being written.
    pub fn has_snapshot(&self) -> bool {
        let active = self.active.as_ref().is_some_and(|j| matches!(j.kind, WriteKind::Snapshot | WriteKind::Side(_)));
        active || self.files.iter().any(|(q, _)| matches!(q, Queued::Snapshot(..) | Queued::Side(..)))
    }

    /// The unit of the export queued or being written, if any.
    pub fn export_unit(&self) -> Option<MoveUnit> {
        if let Some(WriteKind::Export { unit, .. }) = self.active.as_ref().map(|j| &j.kind) {
            return Some(*unit);
        }
        self.files.iter().find_map(|(q, _)| match q {
            Queued::Export { unit, .. } => Some(*unit),
            Queued::Snapshot(..) | Queued::Side(..) => None,
        })
    }

    /// The admin step of the export queued or being written, if any.
    pub fn export_admin(&self) -> Option<&Admin> {
        if let Some(WriteKind::Export { admin, .. }) = self.active.as_ref().map(|j| &j.kind) {
            return Some(admin);
        }
        self.files.iter().find_map(|(q, _)| match q {
            Queued::Export { admin, .. } => Some(admin),
            Queued::Snapshot(..) | Queued::Side(..) => None,
        })
    }

    /// True if an export is queued or being written.
    pub fn has_export(&self) -> bool {
        self.export_unit().is_some()
    }

    /// True if `r` is to wait for a write of its file. Bytes of a segment that
    /// are written stay as they are, whatever is appended after them and
    /// however long the syncs of its end take: a read of those goes on.
    fn lacks(&self, r: &FileRead) -> bool {
        let written = || warm_location(&r.path).and_then(|(_, seg)| self.warm_written(seg));
        self.writing(&r.path) && written().is_none_or(|w| r.offset.saturating_add(r.len.into()) > w)
    }

    /// Path of the segment being appended to, if any.
    pub fn append_path(&self) -> Option<&str> {
        self.append.as_ref().map(|j| j.path.as_str())
    }

    /// True if `path` is being written, or has a queued write.
    pub fn writing(&self, path: &str) -> bool {
        self.append.iter().chain(&self.active).any(|j| j.path == path) || self.appends.iter().any(|(w, _)| w.path == path)
    }

    /// Bytes of warm segment `seg` already written, if this writer still
    /// writes it (being written, open, or with an append queued); `None` if
    /// not (a segment it does not hold is complete on disk).
    pub fn warm_written(&self, seg: LogIndex) -> Option<u64> {
        if let Some(j) = self.append.as_ref().filter(|j| j.kind == WriteKind::Warm(seg)) {
            return Some(j.done);
        }
        if let Some(s) = self.seg.as_ref().filter(|s| s.index == seg) {
            return Some(s.len);
        }
        let queued = self.appends.iter().any(|(w, _)| warm_location(&w.path).is_some_and(|(_, i)| i == seg));
        queued.then_some(0)
    }

    /// True if `path` is written now, queued, or the open segment.
    pub fn holds(&self, path: &str) -> bool {
        self.writing(path) || self.seg.as_ref().is_some_and(|s| s.path == path)
    }

    /// Bytes queued for writing (capacities), for the RAM report.
    pub fn queued_bytes(&self) -> usize {
        let queued: usize = self.appends.iter().map(|(w, _)| w.bytes.capacity()).sum();
        let jobs: usize = self.append.iter().chain(&self.active).filter_map(|j| j.bytes.as_ref()).map(Vec::capacity).sum();
        queued + jobs
    }

    /// Path of a job being written, if any (for traces): the append first.
    pub fn active_path(&self) -> Option<&str> {
        self.append.as_ref().or(self.active.as_ref()).map(|j| j.path.as_str())
    }

    /// The lane whose job is waiting for token `seq`.
    fn lane_of(&self, seq: u64) -> Option<WriteLane> {
        let waits = |j: &Option<Job>| {
            j.as_ref().is_some_and(|j| {
                matches!(j.stage, Stage::RemoveTmp(s) | Stage::Open(s) | Stage::Write(s) | Stage::Sync(s) | Stage::Rename(s) | Stage::SyncDir(s) | Stage::RemoveBad(s) if s == seq)
            })
        };
        if waits(&self.append) {
            Some(WriteLane::Append)
        } else if waits(&self.active) {
            Some(WriteLane::File)
        } else {
            None
        }
    }

    /// True if the token belongs to a job being written.
    pub fn owns(&self, seq: u64) -> bool {
        self.lane_of(seq).is_some()
    }

    fn job(&self, lane: WriteLane) -> Option<&Job> {
        match lane {
            WriteLane::Append => self.append.as_ref(),
            WriteLane::File => self.active.as_ref(),
        }
    }

    fn slot(&mut self, lane: WriteLane) -> &mut Option<Job> {
        match lane {
            WriteLane::Append => &mut self.append,
            WriteLane::File => &mut self.active,
        }
    }

    /// A step of `lane` returned `res`: an append that ended is counted
    /// (whole files queued after it may start).
    fn ended(&mut self, lane: WriteLane, res: Option<Result<Written, WriteFailed>>) -> Option<Result<Written, WriteFailed>> {
        if lane == WriteLane::Append && res.is_some() {
            self.appends_ended += 1;
        }
        res
    }

    /// Start the next job of each idle lane. Returns the result of an
    /// append that ended at once (failed, or wrote nothing and stays
    /// open); call again until `None`.
    pub fn kick(&mut self, src: &mut impl ChunkSource, sink: &mut IoSink) -> Option<Result<Written, WriteFailed>> {
        if self.append.is_none() {
            if let Some((w, covers)) = self.appends.pop_front() {
                let res = self.start_append(w, covers, src, sink);
                if res.is_some() {
                    return self.ended(WriteLane::Append, res);
                }
            }
        }
        let ready = self.active.is_none() && self.files.front().is_some_and(|(_, before)| self.appends_ended >= *before);
        if !ready {
            return None;
        }
        let (next, _) = self.files.pop_front()?;
        let (kind, index, covers, path) = match next {
            Queued::Snapshot(index, whole) => {
                self.snapshot_whole = whole;
                (WriteKind::Snapshot, index, index, snap_path(self.group, index))
            }
            Queued::Side(index, time) => (WriteKind::Side(time), index, index, side_path(self.group, index)),
            Queued::Export { unit, admin, path, covers } => (WriteKind::Export { unit, admin }, LogIndex(0), covers, path),
        };
        let token = sink.token(Self::token_tag(&kind), self.group);
        sink.out.push(Output::Remove { token, path: tmp_path(&path) });
        self.active = Some(Job { kind, index, covers, path, bytes: None, file: None, offset: 0, done: 0, crc: 0, stage: Stage::RemoveTmp(token.seq), append: None, fd_retries: 0, reopen: false, bad: String::new() });
        None
    }

    /// Start a warm segment write: offset 0 opens the file, creating it if
    /// missing; a later offset continues the open segment, which must end
    /// exactly there.
    ///
    /// An existing file is overwritten in place, never removed first: it
    /// may be the complete copy a keeper download or an earlier leadership
    /// left, and readers on this node (this group after a restart, a group
    /// that imported keys referring to it) use it. Segment bytes depend
    /// only on the log, so rewriting gives the same bytes; removing it
    /// would leave a truncated file for good if this leadership ended before
    /// the close. A file still longer than the segment at its close is
    /// refused (`found`), so stale bytes are never uploaded.
    fn start_append(&mut self, w: FileWrite, covers: LogIndex, src: &mut impl ChunkSource, sink: &mut IoSink) -> Option<Result<Written, WriteFailed>> {
        let index = warm_location(&w.path).map_or(LogIndex(0), |(_, i)| i);
        let kind = WriteKind::Warm(index);
        let append = Some(Append { close: w.close, found: 0, fed: w.fed });
        // Every append starts as waiting for a syncfs; only a periodic-sync
        // close stays so (`periodic`), or waits for the quorum at once; the
        // others issue their first IO below.
        let stage = Stage::SyncFs;
        if w.offset == 0 {
            if let Some(old) = self.seg.take() {
                // Left open by an earlier segment that never closed.
                sink.out.push(Output::CloseFile { file: old.file });
            }
            // The file's CRC comes from the state: not computed here.
            self.append = Some(Job { kind, index, covers, path: w.path, bytes: Some(w.bytes), file: None, offset: 0, done: 0, crc: w.crc, stage, append, fd_retries: 0, reopen: false, bad: String::new() });
        } else {
            let Some(seg) = self.seg.take_if(|s| s.path == w.path && s.len == w.offset) else {
                let had = self.seg.as_ref().map(|s| (s.path.clone(), s.len));
                let why = format!("append at {} to {} does not continue the open segment {:?}", w.offset, w.path, had);
                return Some(Err(WriteFailed { kind, path: w.path, why }));
            };
            self.append = Some(Job {
                kind,
                index,
                covers,
                path: seg.path,
                bytes: Some(w.bytes),
                file: Some(seg.file),
                offset: seg.len,
                done: seg.len,
                crc: w.crc,
                stage,
                append: append.map(|a| Append { found: seg.found, ..a }),
                fd_retries: 0,
                reopen: false,
                bad: String::new(),
            });
        }
        if w.close && (self.periodic || (self.quorum && self.below_quorum(WriteLane::Append))) {
            return None;
        }
        self.append_io(src, sink)
    }

    /// The append's first IO: open the segment (offset 0), or write to the
    /// open one.
    fn append_io(&mut self, src: &mut impl ChunkSource, sink: &mut IoSink) -> Option<Result<Written, WriteFailed>> {
        let job = self.append.as_mut()?;
        if job.file.is_some() {
            return self.write_next(WriteLane::Append, src, sink);
        }
        let token = sink.token(tag::WARM, self.group);
        sink.out.push(Output::Open { token, path: job.path.clone(), create: true });
        job.stage = Stage::Open(token.seq);
        None
    }

    fn token_tag(kind: &WriteKind) -> u16 {
        match kind {
            WriteKind::Snapshot | WriteKind::Side(_) => tag::SNAPSHOT,
            WriteKind::Warm(_) => tag::WARM,
            WriteKind::Export { .. } => tag::MOVE,
        }
    }

    /// The open of token `seq` (a job being written) failed with `e`. For
    /// want of descriptors it closes some idle cached read handles and
    /// opens again at the next tick ([`Writer::retry_opens`]), up to
    /// `FD_RETRIES_MAX` times, and returns true; before, a warm segment's
    /// open failing so stopped the process. Otherwise false: the caller
    /// fails the job (`on_opened`).
    pub fn retry_open(&mut self, seq: u64, e: &IoError, disk: &mut DiskReads, sink: &mut IoSink) -> bool {
        let Some(lane) = self.lane_of(seq) else { return false };
        let Some(job) = self.slot(lane).as_mut() else { return false };
        if !out_of_fds(e) || !matches!(job.stage, Stage::Open(_)) || job.fd_retries >= FD_RETRIES_MAX {
            return false;
        }
        job.fd_retries += 1;
        job.reopen = true;
        disk.fds.shed(&mut sink.out);
        true
    }

    /// Send again the opens that found no descriptor (every tick), so the
    /// `FD_RETRIES_MAX` retries span that many ticks, like the reads' and
    /// the log's, instead of running back to back.
    pub fn retry_opens(&mut self, sink: &mut IoSink) {
        let group = self.group;
        for lane in [WriteLane::Append, WriteLane::File] {
            let Some(job) = self.slot(lane).as_mut().filter(|j| j.reopen) else { continue };
            job.reopen = false;
            let token = sink.token(Self::token_tag(&job.kind), group);
            // A segment is written in place, other files under a temporary name.
            let path = if job.append.is_some() { job.path.clone() } else { tmp_path(&job.path) };
            sink.out.push(Output::Open { token, path, create: true });
            job.stage = Stage::Open(token.seq);
        }
    }

    /// `Opened` for token `seq` of a job being written.
    pub fn on_opened(&mut self, seq: u64, result: Result<(FileId, u64), IoError>, src: &mut impl ChunkSource, sink: &mut IoSink) -> Option<Result<Written, WriteFailed>> {
        let lane = self.lane_of(seq)?;
        let res = match result {
            Ok((file, len)) => {
                let job = self.slot(lane).as_mut()?;
                job.file = Some(file);
                if let Some(a) = job.append.as_mut() {
                    a.found = len;
                }
                self.write_next(lane, src, sink)
            }
            Err(e) => self.disk_failed(lane, &e, sink),
        };
        self.ended(lane, res)
    }

    /// `Written` for token `seq` of a job being written.
    pub fn on_written(&mut self, seq: u64, result: Result<(), IoError>, src: &mut impl ChunkSource, sink: &mut IoSink) -> Option<Result<Written, WriteFailed>> {
        let lane = self.lane_of(seq)?;
        let res = match result {
            Ok(()) => {
                if let Some(j) = self.slot(lane).as_mut() {
                    j.done = j.offset;
                }
                self.write_next(lane, src, sink)
            }
            Err(e) => self.disk_failed(lane, &e, sink),
        };
        self.ended(lane, res)
    }

    /// The append is written: keep the segment open for the next.
    fn append_done(&mut self) -> Option<Result<Written, WriteFailed>> {
        let job = self.append.take()?;
        let file = job.file?;
        let (found, fed) = job.append.map_or((0, false), |a| (a.found, a.fed));
        self.seg = Some(OpenSeg { index: job.index, path: job.path.clone(), file, len: job.offset, found });
        Some(Ok(Written { kind: job.kind, index: job.index, path: job.path, len: job.offset, crc: job.crc, closed: false, fed }))
    }

    /// `Synced` for token `seq` of a job being written.
    pub fn on_synced(&mut self, seq: u64, result: Result<(), IoError>, sink: &mut IoSink) -> Option<Result<Written, WriteFailed>> {
        let lane = self.lane_of(seq)?;
        if let Err(e) = result {
            let res = self.disk_failed(lane, &e, sink);
            return self.ended(lane, res);
        }
        self.synced(lane, sink)
    }

    /// True if `lane`'s job waits for a syncfs: the snapshot written, or
    /// the closing append not started.
    pub fn waits_syncfs(&self, lane: WriteLane) -> bool {
        self.job(lane).is_some_and(|j| j.stage == Stage::SyncFs)
    }

    /// A syncfs issued after `lane`'s job began waiting landed: the
    /// snapshot goes on as after its own sync, the closing append starts.
    pub fn syncfs_landed(&mut self, lane: WriteLane, src: &mut impl ChunkSource, sink: &mut IoSink) -> Option<Result<Written, WriteFailed>> {
        if !self.waits_syncfs(lane) {
            return None;
        }
        match lane {
            WriteLane::File => self.synced(WriteLane::File, sink),
            WriteLane::Append => {
                if self.below_quorum(WriteLane::Append) {
                    return None;
                }
                let res = self.append_io(src, sink);
                self.ended(WriteLane::Append, res)
            }
        }
    }

    /// True (and the job waits at `Stage::Quorum`) if
    /// `lane`'s job holds entries above the quorum-durable index.
    fn below_quorum(&mut self, lane: WriteLane) -> bool {
        let durable = self.durable;
        match self.slot(lane).as_mut() {
            Some(job) if job.covers > durable => {
                job.stage = Stage::Quorum;
                true
            }
            _ => false,
        }
    }

    /// The group's quorum-durable index is now `mark` (see `durable`). Jobs waiting for it go on: a closing append
    /// writes, a whole file is renamed into place. Call for each lane
    /// until `None`.
    pub fn set_durable(&mut self, mark: LogIndex, lane: WriteLane, src: &mut impl ChunkSource, sink: &mut IoSink) -> Option<Result<Written, WriteFailed>> {
        self.durable = mark;
        let job = self.job(lane)?;
        if job.stage != Stage::Quorum || job.covers > mark {
            return None;
        }
        match lane {
            WriteLane::File => self.placed(WriteLane::File, sink),
            WriteLane::Append => {
                let res = self.append_io(src, sink);
                self.ended(WriteLane::Append, res)
            }
        }
    }

    /// True if `lane`'s job waits for the quorum-durable index.
    pub fn waits_quorum(&self, lane: WriteLane) -> bool {
        self.job(lane).is_some_and(|j| j.stage == Stage::Quorum)
    }

    /// `lane`'s file is durable: close it, then rename it into place (or
    /// sync the directory of a segment written in place). With `quorum` a
    /// whole file first waits for the quorum-durable index.
    fn synced(&mut self, lane: WriteLane, sink: &mut IoSink) -> Option<Result<Written, WriteFailed>> {
        let whole = self.job(lane)?.append.is_none();
        if self.quorum && whole && self.below_quorum(lane) {
            return None;
        }
        self.placed(lane, sink)
    }

    /// Close `lane`'s durable file and put it in place.
    fn placed(&mut self, lane: WriteLane, sink: &mut IoSink) -> Option<Result<Written, WriteFailed>> {
        let tag = Self::token_tag(&self.job(lane)?.kind);
        let token = sink.token(tag, self.group);
        let job = self.slot(lane).as_mut()?;
        if let Some(file) = job.file.take() {
            sink.out.push(Output::CloseFile { file });
        }
        if job.append.is_some() {
            // Written in place: make its directory entry durable.
            sink.out.push(Output::SyncDir { token, path: parent_dir(&job.path) });
            job.stage = Stage::SyncDir(token.seq);
            return None;
        }
        sink.out.push(Output::Rename { token, from: tmp_path(&job.path), to: job.path.clone() });
        job.stage = Stage::Rename(token.seq);
        None
    }

    /// `Done` (remove, rename or directory sync) for token `seq` of a job
    /// being written.
    pub fn on_done(&mut self, seq: u64, result: Result<(), IoError>, sink: &mut IoSink) -> Option<Result<Written, WriteFailed>> {
        let lane = self.lane_of(seq)?;
        let stage = self.job(lane)?.stage;
        let tag = Self::token_tag(&self.job(lane)?.kind);
        let res = match (stage, result) {
            // A missing tmp file is the normal case.
            (Stage::RemoveTmp(_), Ok(()) | Err(IoError::NotFound)) => {
                let token = sink.token(tag, self.group);
                let job = self.slot(lane).as_mut()?;
                // A segment is written in place, other files under a temporary name.
                let path = if job.append.is_some() { job.path.clone() } else { tmp_path(&job.path) };
                sink.out.push(Output::Open { token, path, create: true });
                job.stage = Stage::Open(token.seq);
                None
            }
            (Stage::Rename(_), Ok(())) => {
                let token = sink.token(tag, self.group);
                let job = self.slot(lane).as_mut()?;
                sink.out.push(Output::SyncDir { token, path: parent_dir(&job.path) });
                job.stage = Stage::SyncDir(token.seq);
                None
            }
            (Stage::SyncDir(_), Ok(())) => {
                let job = self.slot(lane).take()?;
                let fed = job.append.is_some_and(|a| a.fed);
                Some(Ok(Written { kind: job.kind, index: job.index, path: job.path, len: job.offset, crc: job.crc, closed: true, fed }))
            }
            (Stage::RemoveBad(_), result) => {
                let removed = result.map_or_else(|e| format!("removing it failed: {}", io_text(&e)), |()| "removed".to_string());
                let why = format!("{} ({removed})", self.job(lane)?.bad);
                self.fail(lane, why, sink)
            }
            (_, Err(e)) => self.fail(lane, io_text(&e), sink),
            (_, Ok(())) => None,
        };
        self.ended(lane, res)
    }

    /// Issue the next write of `lane`'s job, or its sync when all is
    /// written. An append that leaves the segment open is done instead.
    /// True if the snapshot being written waits for the state's reads.
    pub fn waits_source(&self) -> bool {
        self.active.as_ref().is_some_and(|j| matches!(j.stage, Stage::Source))
    }

    /// The state's reads for the snapshot being written are in: go on.
    pub fn resume(&mut self, src: &mut impl ChunkSource, sink: &mut IoSink) -> Option<Result<Written, WriteFailed>> {
        if !self.waits_source() {
            return None;
        }
        let res = self.write_next(WriteLane::File, src, sink);
        self.ended(WriteLane::File, res)
    }

    fn write_next(&mut self, lane: WriteLane, src: &mut impl ChunkSource, sink: &mut IoSink) -> Option<Result<Written, WriteFailed>> {
        let tag = Self::token_tag(&self.job(lane)?.kind);
        let token = sink.token(tag, self.group);
        let (whole, periodic) = (self.snapshot_whole, self.periodic);
        let job = self.slot(lane).as_mut()?;
        let file = job.file?;
        let chunk = loop {
            let next = match &job.kind {
                // One write of the whole append (an empty close writes nothing).
                WriteKind::Warm(_) => job.bytes.take().filter(|b| !b.is_empty()),
                WriteKind::Snapshot => src.next_snapshot_chunk(FILE_CHUNK_BYTES),
                WriteKind::Side(_) => src.next_side_chunk(FILE_CHUNK_BYTES),
                WriteKind::Export { .. } => src.next_export_chunk(FILE_CHUNK_BYTES),
            };
            match next {
                Some(c) if c.is_empty() && matches!(job.kind, WriteKind::Snapshot) => {
                    if let Some(why) = src.snapshot_failed() {
                        return self.fail(lane, why, sink);
                    }
                    if src.snapshot_waits() {
                        job.stage = Stage::Source;
                        return None;
                    }
                }
                Some(c) if c.is_empty() => {}
                other => break other,
            }
        };
        match chunk {
            Some(data) => {
                // A warm append's CRC came with it (one write per append);
                // whole files are CRC'd here as they are written.
                if !matches!(job.kind, WriteKind::Warm(_)) {
                    job.crc = crc32c::crc32c_append(job.crc, &data);
                }
                let offset = job.offset;
                let len = data.len() as u64;
                job.offset += len;
                let stage = match job.kind {
                    WriteKind::Warm(_) => &mut sink.disk.warm,
                    WriteKind::Snapshot if whole => &mut sink.disk.snapshot_full,
                    WriteKind::Snapshot => &mut sink.disk.snapshot_delta,
                    WriteKind::Side(_) => &mut sink.disk.snapshot_sec,
                    WriteKind::Export { .. } => &mut sink.disk.export,
                };
                *stage += len;
                sink.out.push(Output::Write { token, file, offset, data });
                job.stage = Stage::Write(token.seq);
                None
            }
            None if job.append.is_some_and(|a| !a.close) => self.append_done(),
            // Bytes past the segment's end: of a history a power loss
            // took (periodic sync keeps unsynced appends or not).
            None if job.append.is_some_and(|a| a.found > job.offset) => {
                let found = job.append.map_or(0, |a| a.found);
                let why = format!("segment closes at {} bytes but its file held {found} before: stale bytes", job.offset);
                self.remove_segment(lane, why, sink)
            }
            None if periodic && job.kind == WriteKind::Snapshot => {
                job.stage = Stage::SyncFs;
                None
            }
            None => {
                sink.out.push(Output::Sync { token, file });
                job.stage = Stage::Sync(token.seq);
                None
            }
        }
    }

    /// The disk failed `lane`'s job. A segment is written over the file
    /// that is there, whose blocks may be what fails.
    fn disk_failed(&mut self, lane: WriteLane, e: &IoError, sink: &mut IoSink) -> Option<Result<Written, WriteFailed>> {
        match self.job(lane)?.append {
            Some(_) if *e != IoError::NoSpace && !out_of_fds(e) => self.remove_segment(lane, io_text(e), sink),
            _ => self.fail(lane, io_text(e), sink),
        }
    }

    /// The segment file of `lane`'s job cannot become the segment: it goes,
    /// then the write fails. The engine stops (a follower's copy starts over),
    /// and replay writes the segment into a new file.
    fn remove_segment(&mut self, lane: WriteLane, why: String, sink: &mut IoSink) -> Option<Result<Written, WriteFailed>> {
        let token = sink.token(tag::WARM, self.group);
        let job = self.slot(lane).as_mut()?;
        if let Some(file) = job.file.take() {
            sink.out.push(Output::CloseFile { file });
        }
        sink.out.push(Output::Remove { token, path: job.path.clone() });
        job.stage = Stage::RemoveBad(token.seq);
        job.bad = why;
        None
    }

    fn fail(&mut self, lane: WriteLane, why: String, sink: &mut IoSink) -> Option<Result<Written, WriteFailed>> {
        let mut job = self.slot(lane).take()?;
        self.give_up(&mut job, sink);
        Some(Err(WriteFailed { kind: job.kind, path: job.path, why }))
    }

    /// `job` ends before its file is whole. The unfinished file of a whole one
    /// goes: the next has another name, and it may be what fills the disk. A
    /// segment stays, as its next leader or replay goes on with it.
    fn give_up(&self, job: &mut Job, sink: &mut IoSink) {
        if let Some(file) = job.file.take() {
            sink.out.push(Output::CloseFile { file });
        }
        if job.append.is_none() {
            let token = sink.token(Self::token_tag(&job.kind), self.group);
            sink.out.push(Output::Remove { token, path: tmp_path(&job.path) });
        }
    }

    /// The token the only job being written waits for (tests drive one
    /// job at a time).
    #[cfg(test)]
    fn seq(&self) -> u64 {
        let seq = |j: &Job| match j.stage {
            Stage::RemoveTmp(s) | Stage::Open(s) | Stage::Write(s) | Stage::Sync(s) | Stage::Rename(s) | Stage::SyncDir(s) | Stage::RemoveBad(s) => s,
            Stage::Source | Stage::SyncFs | Stage::Quorum => panic!("waiting for the state, a syncfs or the quorum, not for an IO"),
        };
        match (&self.append, &self.active) {
            (Some(j), None) | (None, Some(j)) => seq(j),
            other => panic!("not exactly one job: {:?}", (other.0.is_some(), other.1.is_some())),
        }
    }

    /// Drop everything (leadership lost). Returns the admin steps that were
    /// waiting for exports.
    pub fn cancel_all(&mut self, sink: &mut IoSink) -> Vec<Admin> {
        let mut admins = Vec::new();
        if let Some(seg) = self.seg.take() {
            sink.out.push(Output::CloseFile { file: seg.file });
        }
        for mut job in [self.append.take(), self.active.take()].into_iter().flatten() {
            self.give_up(&mut job, sink);
            if let WriteKind::Export { admin, .. } = job.kind {
                admins.push(admin);
            }
        }
        for (queued, _) in self.files.drain(..) {
            if let Queued::Export { admin, .. } = queued {
                admins.push(admin);
            }
        }
        self.appends.clear();
        self.appends_ended = self.appends_queued;
        admins
    }
}

fn tmp_path(path: &str) -> String {
    format!("{}.tmp", path)
}

// ----- whole-file reads ------------------------------------------------

/// What a feed produced.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FeedEvent {
    /// The next slice; call `advance` after consuming it.
    Chunk(Vec<u8>),
    /// Every file was read.
    Done,
    /// A file could not be opened or read.
    Failed(String),
}

/// Reads files one after another in `CHUNK_BYTES` slices, one IO at a
/// time. The next slice of a file is read ahead: its read is issued when
/// the previous slice arrives, before the caller decodes that one, so the
/// disk works while the loop decodes (item 30: a takeover's restore runs at
/// decode speed, not decode plus read latency).
pub(crate) struct FileFeed {
    group: GroupId,
    files: VecDeque<String>,
    /// The file to read after `files`, open already, and its length.
    last: Option<(FileId, u64)>,
    current: Option<(FileId, u64, u64)>,
    /// Path currently being opened (`waiting` holds its token), or awaiting
    /// next-tick retry after `EMFILE`/`ENFILE` (`reopen`).
    opening: Option<String>,
    waiting: Option<u64>,
    reopen: bool,
    fd_retries: u32,
    opened: usize,
}

impl FileFeed {
    /// A feed over `files`, in order, then the open file `last` (its length
    /// with it). Nothing happens until `advance`.
    pub fn new(group: GroupId, files: Vec<String>, last: Option<(FileId, u64)>) -> Self {
        Self { group, files: files.into(), last, current: None, opening: None, waiting: None, reopen: false, fd_retries: 0, opened: 0 }
    }

    /// Files opened so far: the chunks that come now are of file
    /// `opened() - 1`.
    pub fn opened(&self) -> usize {
        self.opened
    }

    /// True if the token is the feed's IO in flight.
    pub fn owns(&self, seq: u64) -> bool {
        self.waiting == Some(seq)
    }

    /// Issue the next IO, or report `Done`. Nothing to do while a read
    /// ahead is in flight: its slice comes with its completion.
    pub fn advance(&mut self, sink: &mut IoSink) -> Option<FeedEvent> {
        if self.waiting.is_some() || self.reopen {
            return None;
        }
        if let Some((file, len, offset)) = self.current {
            if offset < len {
                self.read(file, len, offset, sink);
                return None;
            }
            sink.out.push(Output::CloseFile { file });
            self.current = None;
        }
        match self.files.pop_front() {
            Some(path) => {
                let token = sink.token(tag::SNAPSHOT, self.group);
                sink.out.push(Output::Open { token, path: path.clone(), create: false });
                self.opening = Some(path);
                self.waiting = Some(token.seq);
                None
            }
            None => match self.last.take() {
                Some(file) => self.begin(file, sink),
                None => Some(FeedEvent::Done),
            },
        }
    }

    /// Go on with an open file.
    fn begin(&mut self, (file, len): (FileId, u64), sink: &mut IoSink) -> Option<FeedEvent> {
        self.current = Some((file, len, 0));
        self.opened += 1;
        self.advance(sink)
    }

    /// The open in flight failed with `e`. For want of descriptors, close some
    /// idle cached read handles and open again at the next tick
    /// ([`FileFeed::retry_opens`]), up to `FD_RETRIES_MAX` times, and return
    /// true. Otherwise false: the caller fails the feed (`on_opened`).
    pub fn retry_open(&mut self, e: &IoError, disk: &mut DiskReads, sink: &mut IoSink) -> bool {
        if !out_of_fds(e) || self.opening.is_none() || self.fd_retries >= FD_RETRIES_MAX {
            return false;
        }
        self.waiting = None;
        self.reopen = true;
        self.fd_retries += 1;
        disk.fds.shed(&mut sink.out);
        true
    }

    /// Send again an open that found no descriptor (every tick).
    pub fn retry_opens(&mut self, sink: &mut IoSink) {
        if !self.reopen {
            return;
        }
        self.reopen = false;
        let Some(path) = self.opening.clone() else { return };
        let token = sink.token(tag::SNAPSHOT, self.group);
        sink.out.push(Output::Open { token, path, create: false });
        self.waiting = Some(token.seq);
    }

    /// `Opened` for the feed.
    pub fn on_opened(&mut self, result: Result<(FileId, u64), IoError>, sink: &mut IoSink) -> Option<FeedEvent> {
        self.waiting = None;
        self.opening = None;
        match result {
            Ok(file) => {
                self.fd_retries = 0;
                self.begin(file, sink)
            }
            Err(e) => Some(FeedEvent::Failed(io_text(&e))),
        }
    }

    /// The slice of `file` at `offset` (of `len` bytes in all).
    fn read(&mut self, file: FileId, len: u64, offset: u64, sink: &mut IoSink) {
        let token = sink.token(tag::SNAPSHOT, self.group);
        let want = (len - offset).min(CHUNK_BYTES as u64);
        // `want` is at most CHUNK_BYTES, which fits in u32.
        sink.out.push(Output::Read { token, file, offset, len: want as u32 });
        self.waiting = Some(token.seq);
    }

    /// `Read` for the feed: the slice, with the file's next slice already
    /// asked for (read ahead).
    pub fn on_read(&mut self, result: Result<Vec<u8>, IoError>, sink: &mut IoSink) -> Option<FeedEvent> {
        self.waiting = None;
        let (file, len, offset) = self.current?;
        match result {
            Ok(bytes) if bytes.is_empty() => Some(FeedEvent::Failed(format!("file shorter than {} bytes", len))),
            Ok(bytes) => {
                let offset = offset + bytes.len() as u64;
                self.current = Some((file, len, offset));
                if offset < len {
                    self.read(file, len, offset, sink);
                }
                Some(FeedEvent::Chunk(bytes))
            }
            Err(e) => Some(FeedEvent::Failed(io_text(&e))),
        }
    }

    /// Close the open files (the feed is dropped).
    pub fn close(&mut self, sink: &mut IoSink) {
        self.opening = None;
        self.waiting = None;
        self.reopen = false;
        let current = self.current.take().map(|(file, ..)| file);
        for file in current.into_iter().chain(self.last.take().map(|(file, _)| file)) {
            sink.out.push(Output::CloseFile { file });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::cmd::ObjectRef;
    use plinth_core::control::Uploaded;
    use plinth_kvtest::{key, Kv};

    #[test]
    fn a_short_read_ends_a_segment_only_at_its_trailer() {
        use plinth_state::segment::{trailer_record, SegmentEnd, TRAILER_BYTES};
        let mut bytes = vec![7u8; 40];
        bytes.extend_from_slice(&trailer_record(&SegmentEnd { len: 100, records: 2, crc: 1 }));
        assert!(ends_at_trailer(60, &bytes), "read from 60: the file is 100 + trailer long");
        assert!(!ends_at_trailer(61, &bytes), "another length");
        assert!(!ends_at_trailer(60, &bytes[..bytes.len() - 1]), "cut");
        assert!(!ends_at_trailer(0, &[1; TRAILER_BYTES - 1]), "shorter than a trailer");
        assert!(!ends_at_trailer(0, &[7u8; 64]), "no trailer");
    }

    #[test]
    fn unit_names_keep_the_engines_kind_words_and_name_any_other() {
        let name = |key| unit_name::<Kv>(MoveUnit::Key(key));
        assert_eq!(name(key(1)), "kv-1");
        assert_eq!(name(Key { kind: 9, id: 4 }), "kind9-4");
        assert_eq!(unit_name::<Kv>(MoveUnit::VShard(plinth_core::VShardId(5))), "vshard-5");
    }
    use crate::fds::ReadSlots;
    use plinth_core::control::FromEngine;
    use plinth_core::{Key, Mono, VShardId};

    fn sink() -> IoSink {
        IoSink::new(Mono(0), 0, 0)
    }

    /// A writer with nothing to write.
    fn idle() -> Writer {
        Writer::new(GroupId(1))
    }

    const SEG: &str = "warm/1/00000000000000000003.seg";

    /// A writer with `SEG` queued and a read of it parked behind it.
    fn parked_read(r: &mut Reads<u8, ()>, d: &mut DiskReads, s: &mut IoSink) -> Writer {
        let mut w = Writer::new(GroupId(1));
        w.push_append(append(0, b"segment", true), LogIndex(0));
        assert!(w.writing(SEG));
        assert!(r.start(vec![read(SEG)], (), 7, Round::First, &w, d, s).is_none());
        assert!(!s.out.iter().any(|o| matches!(o, Output::Open { .. })), "no open before the write");
        w
    }

    /// An append with its whole file's CRC, as the state sends it. A file
    /// continued at offset 2 starts with "ab" in these tests; other
    /// offsets only test refusals (the CRC is then unused).
    fn append(offset: u64, bytes: &[u8], close: bool) -> FileWrite {
        let before: &[u8] = if offset == 2 { b"ab" } else { b"" };
        let crc = crc32c::crc32c_append(crc32c::crc32c(before), bytes);
        FileWrite { path: SEG.into(), offset, bytes: bytes.to_vec(), close, crc, fed: false, tail: None }
    }

    fn last_token(s: &IoSink) -> u64 {
        match s.out.last().expect("output") {
            Output::Open { token, .. }
            | Output::Read { token, .. }
            | Output::Write { token, .. }
            | Output::Sync { token, .. }
            | Output::Remove { token, .. }
            | Output::Rename { token, .. }
            | Output::SyncDir { token, .. } => token.seq,
            other => panic!("unexpected {:?}", other),
        }
    }

    #[test]
    fn names() {
        assert_eq!(snap_path(GroupId(3), LogIndex(42)), "snap/3/00000000000000000042.snap");
        assert_eq!(base_path(GroupId(3), LogIndex(42)), "snap/3/00000000000000000042.base");
        assert_eq!(parse_snap_name("00000000000000000042.base"), Some((LogIndex(42), true)));
        assert_eq!(export_path::<Kv>(MoveUnit::VShard(VShardId(9))), "move/vshard-9.exp");
        assert_eq!(export_path::<Kv>(MoveUnit::Key(key(5))), "move/kv-5.exp");
        assert_eq!(parent_dir("a/b/c"), "a/b");
        assert_eq!(parent_dir("c"), "");
        assert_eq!(warm_location("warm/1/00000000000000000007.seg"), Some((GroupId(1), LogIndex(7))));
        assert_eq!(warm_location("warm/9/00000000000000000007.seg"), Some((GroupId(9), LogIndex(7))));
        assert_eq!(warm_location("warm/x/00000000000000000007.seg"), None);
        assert_eq!(warm_location("warm/1/7.seg"), None);
        assert_eq!(warm_location("snap/1/00000000000000000007.snap"), None);
        assert!(is_block_path("runs/3/00000000000000000009-0000abcd-12.blk"));
        assert!(!is_block_path("runs/3/u5-0000abcd-12.run") && !is_block_path("warm/3/x.blk"));
        assert_eq!(parse_snap_name("00000000000000000005.base"), Some((LogIndex(5), true)));
        assert_eq!(parse_snap_name("00000000000000000005.snap.tmp"), None);
        assert_eq!(merged_base_of("snap/3/00000000000000000042.base"), Some((GroupId(3), LogIndex(42))));
        assert_eq!(merged_base_of("snap/3/00000000000000000042.snap"), None);
        assert_eq!(merged_base_of("snap/3/00000000000000000042.base.pidx"), None);
        assert_eq!(merged_base_of("warm/3/00000000000000000042.base"), None);
    }

    #[test]
    fn chain_is_newest_base_plus_later_deltas() {
        let names: Vec<String> = [
            "00000000000000000010.snap",
            "00000000000000000020.base",
            "00000000000000000030.snap",
            "00000000000000000025.snap",
            "junk",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let (chain, index) = restore_chain(GroupId(1), &names);
        assert_eq!(
            chain,
            vec![
                "snap/1/00000000000000000020.base".to_string(),
                "snap/1/00000000000000000025.snap".to_string(),
                "snap/1/00000000000000000030.snap".to_string(),
            ]
        );
        assert_eq!(index, LogIndex(30));
        assert_eq!(restore_chain(GroupId(1), &[]), (vec![], LogIndex(0)));
    }

    fn read(path: &str) -> FileRead {
        FileRead { path: path.into(), offset: 4, len: 8, keep: false }
    }

    fn reads() -> (Reads<u8, ()>, DiskReads) {
        (Reads::new(GroupId(1), Lane::Prepares), DiskReads::new())
    }

    fn opens(s: &IoSink) -> Vec<u64> {
        s.out.iter().filter_map(|o| match o { Output::Open { token, .. } => Some(token.seq), _ => None }).collect()
    }

    fn closes(s: &IoSink) -> Vec<FileId> {
        s.out.iter().filter_map(|o| match o { Output::CloseFile { file } => Some(*file), _ => None }).collect()
    }

    #[test]
    fn kept_index_reads_are_answered_from_the_index_cache() {
        // The same run head used to be read from disk by every lookup.
        let (mut r, mut d) = reads();
        d.index = crate::cache::IndexCache::new(1 << 20);
        let mut s = sink();
        let kept = |path: &str| FileRead { len: 3, keep: true, ..read(path) };
        assert!(r.start(vec![kept("a"), read("b")], (), 1, Round::First, &idle(), &mut d, &mut s).is_none());
        let opens = opens(&s);
        s.out.clear();
        r.on_opened(opens[0], Ok((FileId(1), 100)), &mut d, &mut s);
        let read_a = last_token(&s);
        r.on_opened(opens[1], Ok((FileId(2), 100)), &mut d, &mut s);
        let read_b = last_token(&s);
        assert!(r.on_read(read_a, Ok(b"AAA".to_vec()), &mut d, &mut s).is_none());
        assert!(r.on_read(read_b, Ok(b"BBBBBBBB".to_vec()), &mut d, &mut s).is_some());
        // Again: the kept read comes from RAM, only the other is read.
        s.out.clear();
        assert!(r.start(vec![kept("a"), read("b")], (), 2, Round::First, &idle(), &mut d, &mut s).is_none());
        assert_eq!(d.slots.in_flight(), 1, "one disk read");
        let read_b = last_token(&s);
        let done = r.on_read(read_b, Ok(b"BBBBBBBB".to_vec()), &mut d, &mut s).expect("done");
        assert_eq!(done.result, Ok(vec![b"AAA".to_vec(), b"BBBBBBBB".to_vec()]));
        // Every read kept: answered at once, no slot taken, nothing sent.
        s.out.clear();
        let done = r.start(vec![kept("a")], (), 3, Round::First, &idle(), &mut d, &mut s).expect("from RAM");
        assert_eq!(done.result, Ok(vec![b"AAA".to_vec()]));
        assert!(s.out.is_empty() && d.slots.in_flight() == 0);
        assert_eq!((d.index.hits, d.index.misses), (2, 1));
    }

    #[test]
    fn reads_complete_in_request_order() {
        let (mut r, mut d) = reads();
        let mut s = sink();
        assert!(r.start(vec![read("a"), read("b")], (), 9, Round::First, &idle(), &mut d, &mut s).is_none());
        let opens = opens(&s);
        s.out.clear();
        assert!(r.on_opened(opens[1], Ok((FileId(2), 100)), &mut d, &mut s).is_empty());
        let read_b = last_token(&s);
        assert!(r.on_opened(opens[0], Ok((FileId(1), 100)), &mut d, &mut s).is_empty());
        let read_a = last_token(&s);
        assert!(r.on_read(read_b, Ok(b"B".to_vec()), &mut d, &mut s).is_none());
        let done = r.on_read(read_a, Ok(b"A".to_vec()), &mut d, &mut s).expect("done");
        assert_eq!(done.purpose, 9);
        assert_eq!(done.result, Ok(vec![b"A".to_vec(), b"B".to_vec()]));
        assert_eq!(r.len(), 0);
        assert!(closes(&s).is_empty(), "handles stay cached");
        assert_eq!((d.fds.open_fds(), d.fds.pinned(), d.slots.in_flight()), (2, 0, 0));
    }

    #[test]
    fn empty_read_list_finishes_at_once() {
        let (mut r, mut d) = reads();
        let done = r.start(vec![], (), 1, Round::First, &idle(), &mut d, &mut sink()).expect("done");
        assert_eq!(done.result, Ok(vec![]));
        assert_eq!(d.slots.in_flight(), 0);
    }

    /// A second read of a file uses the cached handle: one `Read`, no
    /// `Open` and no `CloseFile`.
    #[test]
    fn a_read_of_a_file_read_before_is_one_read() {
        let (mut r, mut d) = reads();
        let mut s = sink();
        r.start(vec![read("a")], (), 1, Round::First, &idle(), &mut d, &mut s);
        r.on_opened(last_token(&s), Ok((FileId(1), 100)), &mut d, &mut s);
        r.on_read(last_token(&s), Ok(b"12345678".to_vec()), &mut d, &mut s).expect("done");
        s.out.clear();
        r.start(vec![read("a")], (), 2, Round::First, &idle(), &mut d, &mut s);
        assert!(matches!(s.out.as_slice(), [Output::Read { file: FileId(1), offset: 4, len: 8, .. }]), "{:?}", s.out);
        let done = r.on_read(last_token(&s), Ok(b"abcdefgh".to_vec()), &mut d, &mut s).expect("done");
        assert_eq!(done.result, Ok(vec![b"abcdefgh".to_vec()]));
        assert!(closes(&s).is_empty());
        let n = d.fds.take_counts();
        assert_eq!((n.hits, n.misses), (1, 1));
    }

    /// Reads of one path while its open is in flight share that open.
    #[test]
    fn concurrent_reads_of_a_path_share_one_open() {
        let (mut r, mut d) = reads();
        let mut s = sink();
        r.start(vec![read("a")], (), 1, Round::First, &idle(), &mut d, &mut s);
        r.start(vec![read("a")], (), 2, Round::First, &idle(), &mut d, &mut s);
        let opens = opens(&s);
        assert_eq!(opens.len(), 1);
        s.out.clear();
        assert!(r.on_opened(opens[0], Ok((FileId(1), 100)), &mut d, &mut s).is_empty());
        let reads: Vec<u64> = s.out.iter().filter_map(|o| match o { Output::Read { token, file: FileId(1), .. } => Some(token.seq), _ => None }).collect();
        assert_eq!(reads.len(), 2);
        assert_eq!(d.fds.pinned(), 1);
        r.on_read(reads[0], Ok(b"12345678".to_vec()), &mut d, &mut s).expect("first");
        r.on_read(reads[1], Ok(b"12345678".to_vec()), &mut d, &mut s).expect("second");
        assert_eq!((d.fds.open_fds(), d.fds.pinned()), (1, 0));
    }

    /// A short local warm segment (a partial file a crashed or replaced
    /// leadership left) is never served: its handle is dropped and the
    /// closed segment fetched; the fetched copy then serves later reads of
    /// that path with no fetch and no open.
    #[test]
    fn a_short_local_segment_is_fetched_not_served() {
        let (mut r, mut d) = reads();
        let mut s = sink();
        let seg = "warm/2/00000000000000000007.seg";
        r.start(vec![read(seg)], (), 1, Round::First, &idle(), &mut d, &mut s);
        r.on_opened(last_token(&s), Ok((FileId(1), 6)), &mut d, &mut s);
        // 3 of the 8 bytes asked for.
        assert!(r.on_read(last_token(&s), Ok(b"abc".to_vec()), &mut d, &mut s).is_none(), "not answered short");
        assert_eq!(closes(&s), vec![FileId(1)], "the partial file's handle is dropped");
        let Some(FromEngine::Fetch { request, group, object, .. }) = s.helper.first().cloned() else { panic!("no fetch") };
        assert_eq!((group, object), (GroupId(2), Uploaded::Warm { index: LogIndex(7) }));
        assert!(came(&mut r, request, Ok("fetch/9"), &mut d, &mut s).is_empty());
        assert!(matches!(s.out.last(), Some(Output::Open { path, .. }) if path == "fetch/9"));
        r.on_opened(last_token(&s), Ok((FileId(2), 100)), &mut d, &mut s);
        let done = r.on_read(last_token(&s), Ok(b"12345678".to_vec()), &mut d, &mut s).expect("done");
        assert_eq!(done.result, Ok(vec![b"12345678".to_vec()]));
        s.out.clear();
        s.helper.clear();
        r.start(vec![read(seg)], (), 2, Round::First, &idle(), &mut d, &mut s);
        assert!(matches!(s.out.as_slice(), [Output::Read { file: FileId(2), .. }]), "{:?}", s.out);
        assert!(s.helper.is_empty(), "no second fetch");
        // A short read of another file is passed on as read: the state refuses it.
        let (mut r, mut d) = reads();
        r.start(vec![read("x")], (), 1, Round::First, &idle(), &mut d, &mut s);
        r.on_opened(last_token(&s), Ok((FileId(3), 2)), &mut d, &mut s);
        assert!(r.on_read(last_token(&s), Ok(b"ab".to_vec()), &mut d, &mut s).is_some(), "not a warm segment: as read");
    }

    #[test]
    fn missing_warm_file_is_fetched() {
        let (mut r, mut d) = reads();
        let mut s = sink();
        r.start(vec![read("warm/1/00000000000000000007.seg")], (), 1, Round::First, &idle(), &mut d, &mut s);
        let open = last_token(&s);
        assert!(r.on_opened(open, Err(IoError::NotFound), &mut d, &mut s).is_empty());
        let Some(FromEngine::Fetch { request, object, key, .. }) = s.helper.first().cloned() else { panic!("no fetch") };
        assert_eq!(object, Uploaded::Warm { index: LogIndex(7) });
        assert_eq!(key, None);
        assert!(came(&mut r, request, Ok("fetch/77"), &mut d, &mut s).is_empty());
        assert!(matches!(s.out.last(), Some(Output::Open { path, .. }) if path == "fetch/77"));
        let open2 = last_token(&s);
        // A second NotFound is final.
        let done = r.on_opened(open2, Err(IoError::NotFound), &mut d, &mut s).pop().expect("done");
        assert!(matches!(done.result, Err(ReadFail::Io(_))));
        assert_eq!(d.slots.in_flight(), 0);
        // The next request has it downloaded again.
        r.start(vec![read("warm/1/00000000000000000007.seg")], (), 1, Round::First, &idle(), &mut d, &mut s);
        r.on_opened(last_token(&s), Err(IoError::NotFound), &mut d, &mut s);
        assert_eq!(fetches(&s).len(), 2);
    }

    /// The downloads asked of the helper.
    fn fetches(s: &IoSink) -> Vec<u64> {
        s.helper.iter().filter_map(|m| if let FromEngine::Fetch { request, .. } = m { Some(*request) } else { None }).collect()
    }

    /// The helper answers download `request`, which only `r` waits for.
    fn came(r: &mut Reads<u8, ()>, request: u64, copy: Result<&str, &str>, d: &mut DiskReads, s: &mut IoSink) -> Vec<ReadDone<u8, ()>> {
        let copy = copy.map(String::from).map_err(String::from);
        let (path, _) = d.downloads.ended(request, &copy, s.now).expect("a download");
        r.on_downloaded(&path, &copy, d, s)
    }

    /// Ask for `paths`, none of which is on the local disk.
    fn start_away(r: &mut Reads<u8, ()>, paths: &[&str], purpose: u8, d: &mut DiskReads, s: &mut IoSink) -> Vec<ReadDone<u8, ()>> {
        s.out.clear();
        assert!(r.start(paths.iter().map(|p| read(p)).collect(), (), purpose, Round::First, &idle(), d, s).is_none());
        opens(s).into_iter().flat_map(|open| r.on_opened(open, Err(IoError::NotFound), d, s)).collect()
    }

    const AWAY: &str = "warm/2/00000000000000000007.seg";
    const AWAY_TOO: &str = "warm/2/00000000000000000008.seg";

    /// Each read of a missing file asked for a download of its own.
    #[test]
    fn a_missing_file_is_downloaded_once_for_every_read_of_it() {
        let (mut r, mut d) = reads();
        let mut other = Reads::new(GroupId(5), Lane::Writes);
        let mut s = sink();
        // Two reads of one job, one of another, one of another group.
        r.start(vec![read(AWAY), FileRead { offset: 40, ..read(AWAY) }], (), 1, Round::First, &idle(), &mut d, &mut s);
        r.start(vec![read(AWAY)], (), 2, Round::First, &idle(), &mut d, &mut s);
        r.on_opened(last_token(&s), Err(IoError::NotFound), &mut d, &mut s);
        start_away(&mut other, &[AWAY], 3, &mut d, &mut s);
        assert_eq!(fetches(&s).len(), 1);
        assert_eq!(d.downloads.counts(), (4, 1));

        let copy = Ok("fetch/9".to_string());
        let (path, groups) = d.downloads.ended(fetches(&s)[0], &copy, s.now).expect("a download");
        assert_eq!((path.as_str(), groups), (AWAY, vec![GroupId(1), GroupId(5)]));
        let mut done = Vec::new();
        for (r, reads) in [(&mut r, 3), (&mut other, 1)] {
            s.out.clear();
            assert!(r.on_downloaded(&path, &copy, &mut d, &mut s).is_empty());
            assert!(matches!(&s.out[..], [Output::Open { path, .. }] if path == "fetch/9"), "one open: {:?}", s.out);
            let open = last_token(&s);
            s.out.clear();
            r.on_opened(open, Ok((FileId(open), 100)), &mut d, &mut s);
            let sent: Vec<u64> = s.out.iter().filter_map(|o| if let Output::Read { token, .. } = o { Some(token.seq) } else { None }).collect();
            assert_eq!(sent.len(), reads);
            done.extend(sent.into_iter().filter_map(|t| r.on_read(t, Ok(b"12345678".to_vec()), &mut d, &mut s)));
        }
        assert_eq!(done.iter().map(|j| (j.purpose, j.result.is_ok())).collect::<Vec<_>>(), [(1, true), (2, true), (3, true)]);
        assert_eq!((d.downloads.counts(), d.slots.in_flight(), d.fds.pinned()), ((0, 0), 0, 0));
    }

    /// The handle of a copy stayed open for as long as fewer than 4,096 other
    /// files were read, and the disk kept the room of the file, which the helper
    /// had removed long before.
    #[test]
    fn the_handle_of_an_old_copy_is_closed() {
        const KEEP_MS: u64 = 240_000;
        let (mut r, mut d) = reads();
        let mut s = sink();
        start_away(&mut r, &[AWAY], 1, &mut d, &mut s);
        let request = fetches(&s)[0];
        came(&mut r, request, Ok("fetch/9"), &mut d, &mut s);
        r.on_opened(last_token(&s), Ok((FileId(9), 100)), &mut d, &mut s);
        assert!(r.on_read(last_token(&s), Ok(b"12345678".to_vec()), &mut d, &mut s).is_some());
        let read_again = |r: &mut Reads<u8, ()>, d: &mut DiskReads, s: &mut IoSink| {
            s.out.clear();
            assert!(r.start(vec![read(AWAY)], (), 1, Round::First, &idle(), d, s).is_none());
            assert!(matches!(s.out[..], [Output::Read { file: FileId(9), .. }]), "on the open handle: {:?}", s.out);
            assert!(r.on_read(last_token(s), Ok(b"12345678".to_vec()), d, s).is_some());
            s.out.clear();
        };
        read_again(&mut r, &mut d, &mut s);
        // Somebody reads it: as long again, though the file has no name now.
        s.now = s.now.plus_ms(KEEP_MS);
        d.drop_old_copies(s.now, &mut s.out);
        assert_eq!(d.fds.open_fds(), 1);
        read_again(&mut r, &mut d, &mut s);
        s.now = s.now.plus_ms(KEEP_MS);
        d.drop_old_copies(s.now, &mut s.out);
        assert_eq!(d.fds.open_fds(), 1, "read since the last look");
        s.now = s.now.plus_ms(KEEP_MS - 1);
        d.drop_old_copies(s.now, &mut s.out);
        assert!(s.out.is_empty(), "not yet");
        s.now = s.now.plus_ms(1);
        d.drop_old_copies(s.now, &mut s.out);
        assert!(matches!(s.out[..], [Output::CloseFile { file: FileId(9) }]), "{:?}", s.out);
        assert_eq!(d.fds.open_fds(), 0);
        // It is downloaded again for the next reader.
        s.helper.clear();
        start_away(&mut r, &[AWAY], 2, &mut d, &mut s);
        assert_eq!(fetches(&s).len(), 1);
    }

    /// Reads waiting for S3 used up the places of every group's local reads.
    #[test]
    fn a_read_waiting_for_a_download_holds_no_place_on_the_disk() {
        let (mut r, _) = reads();
        let mut d = DiskReads::with_bounds(8, 2);
        let mut s = sink();
        // One of the first job's files is here: its places are free once
        // that read ended.
        r.start(vec![read(AWAY), read("a")], (), 1, Round::First, &idle(), &mut d, &mut s);
        let open = opens(&s);
        r.on_opened(open[0], Err(IoError::NotFound), &mut d, &mut s);
        r.on_opened(open[1], Ok((FileId(1), 100)), &mut d, &mut s);
        assert_eq!(d.slots.in_flight(), 1);
        assert!(r.on_read(last_token(&s), Ok(b"of a....".to_vec()), &mut d, &mut s).is_none());
        start_away(&mut r, &[AWAY_TOO], 2, &mut d, &mut s);
        assert_eq!((d.slots.in_flight(), d.downloads.counts()), (0, (2, 2)));
        s.out.clear();
        let mut other = Reads::<u8, ()>::new(GroupId(5), Lane::Writes);
        assert!(other.start(vec![read("b"), read("c")], (), 3, Round::First, &idle(), &mut d, &mut s).is_none());
        assert_eq!(opens(&s).len(), 2, "read at once");
        // The copy is read whatever else is on the disk.
        assert!(came(&mut r, fetches(&s)[0], Ok("fetch/1"), &mut d, &mut s).is_empty());
        assert_eq!((d.slots.in_flight(), d.downloads.counts()), (3, (1, 1)));
        r.on_opened(last_token(&s), Ok((FileId(2), 100)), &mut d, &mut s);
        let done = r.on_read(last_token(&s), Ok(b"of away.".to_vec()), &mut d, &mut s).expect("done");
        assert_eq!(done.result, Ok(vec![b"of away.".to_vec(), b"of a....".to_vec()]));
        assert_eq!(d.slots.in_flight(), 2);
        // The other job goes with its leadership.
        assert_eq!(r.cancel_all(&mut d, &mut s), vec![2]);
        assert_eq!((d.slots.in_flight(), d.downloads.counts()), (2, (0, 1)));
        assert!(came(&mut r, fetches(&s)[1], Ok("fetch/2"), &mut d, &mut s).is_empty());
    }

    /// A read waited for S3 for as long as that took: its client had given
    /// up and asked again, for one more download.
    #[test]
    fn a_request_waits_only_so_long_for_a_download_which_goes_on() {
        let (mut r, mut d) = reads();
        let mut s = sink();
        start_away(&mut r, &[AWAY, AWAY_TOO], 1, &mut d, &mut s);
        s.now = s.now.plus_ms(DOWNLOAD_WAIT_MS - 1);
        assert!(r.expire_downloads(&mut d, s.now).is_empty());
        start_away(&mut r, &[AWAY], 2, &mut d, &mut s);
        s.now = s.now.plus_ms(1);
        let late = r.expire_downloads(&mut d, s.now);
        assert_eq!(late.iter().map(|j| (j.purpose, j.result.clone())).collect::<Vec<_>>(), [(1, Err(ReadFail::Away))]);
        assert_eq!((r.len(), d.downloads.counts()), (1, (1, 2)));
        // The other goes on; asked again, the first finds the copy.
        assert!(came(&mut r, fetches(&s)[0], Ok("fetch/1"), &mut d, &mut s).is_empty());
        let open = last_token(&s);
        assert!(start_away(&mut r, &[AWAY_TOO], 1, &mut d, &mut s).is_empty());
        assert!(came(&mut r, fetches(&s)[1], Ok("fetch/2"), &mut d, &mut s).is_empty());
        let second = last_token(&s);
        for (open, purpose) in [(open, 2), (second, 1)] {
            r.on_opened(open, Ok((FileId(open), 100)), &mut d, &mut s);
            let done = r.on_read(last_token(&s), Ok(b"12345678".to_vec()), &mut d, &mut s).expect("done");
            assert_eq!((done.purpose, done.result.is_ok()), (purpose, true));
        }
        s.now = s.now.plus_ms(DOWNLOAD_WAIT_MS);
        assert!(r.expire_downloads(&mut d, s.now).is_empty(), "none waits any more");
        assert_eq!((fetches(&s).len(), d.slots.in_flight(), d.downloads.counts()), (2, 0, (0, 0)));
    }

    /// Nothing is kept of requests that gave up while S3 does not answer.
    #[test]
    fn requests_that_gave_up_leave_nothing_behind() {
        let (mut r, mut d) = reads();
        let mut s = sink();
        for i in 0..100 {
            start_away(&mut r, &[AWAY], i, &mut d, &mut s);
            s.now = s.now.plus_ms(DOWNLOAD_WAIT_MS);
            assert_eq!(r.expire_downloads(&mut d, s.now).len(), 1);
        }
        assert_eq!(fetches(&s).len(), 1);
        assert_eq!((r.len(), r.away[AWAY].len(), r.away_since.len(), d.downloads.counts()), (0, 1, 0, (0, 1)));
    }

    /// Past the bound a request is answered at once, and what it waited for
    /// is given up.
    #[test]
    fn a_request_past_the_bound_on_downloads_is_answered_at_once() {
        let (mut r, _) = reads();
        let mut d = DiskReads::with_bounds(8, 1);
        let mut s = sink();
        let third = "warm/2/00000000000000000009.seg";
        let done = start_away(&mut r, &[AWAY, AWAY_TOO, third], 1, &mut d, &mut s);
        assert_eq!(done.iter().map(|j| j.result.clone()).collect::<Vec<_>>(), [Err(ReadFail::Away)]);
        assert_eq!((r.len(), d.slots.in_flight(), d.downloads.counts()), (0, 0, (0, 1)), "the download goes on");
        // One that fails ends every read waiting for it.
        start_away(&mut r, &[AWAY], 2, &mut d, &mut s);
        let done = came(&mut r, fetches(&s)[0], Err("no such object"), &mut d, &mut s);
        assert_eq!(done.iter().map(|j| (j.purpose, j.result.clone())).collect::<Vec<_>>(), [(2, Err(ReadFail::Io("no such object".into())))]);
        assert_eq!(d.downloads.counts(), (0, 0));
    }

    /// The copy serves later reads while the helper keeps it, also when its
    /// handle is gone.
    #[test]
    fn a_copy_is_opened_again_not_downloaded_again() {
        let (mut r, mut d) = reads();
        let mut s = sink();
        start_away(&mut r, &[AWAY], 1, &mut d, &mut s);
        came(&mut r, fetches(&s)[0], Ok("fetch/1"), &mut d, &mut s);
        // No descriptor is free: the same again at the tick.
        assert!(r.on_opened(last_token(&s), Err(IoError::Os(EMFILE)), &mut d, &mut s).is_empty());
        for purpose in [1, 2] {
            s.out.clear();
            if purpose == 1 {
                r.retry_opens(&idle(), &mut d, &mut s);
            } else {
                d.fds.forget_all(&mut s.out);
                r.start(vec![read(AWAY)], (), 2, Round::First, &idle(), &mut d, &mut s);
            }
            // A partial file is here: never served.
            r.on_opened(last_token(&s), Ok((FileId(purpose), 3)), &mut d, &mut s);
            assert!(r.on_read(last_token(&s), Ok(b"abc".to_vec()), &mut d, &mut s).is_none());
            assert!(matches!(s.out.last(), Some(Output::Open { path, .. }) if path == "fetch/1"));
            r.on_opened(last_token(&s), Ok((FileId(10 + purpose), 100)), &mut d, &mut s);
            let done = r.on_read(last_token(&s), Ok(b"12345678".to_vec()), &mut d, &mut s).expect("done");
            assert_eq!(done.result, Ok(vec![b"12345678".to_vec()]));
        }
        assert_eq!(fetches(&s).len(), 1);
        // The file changed here: so may what S3 has.
        d.invalidate(AWAY, &mut s.out);
        start_away(&mut r, &[AWAY], 3, &mut d, &mut s);
        assert_eq!(fetches(&s).len(), 2);
    }

    /// The files named to the helper as damaged.
    fn named(s: &IoSink) -> Vec<&str> {
        s.helper.iter().filter_map(|m| match m { FromEngine::Damaged { path } => Some(path.as_str()), _ => None }).collect()
    }

    /// Read the 8 bytes `read` asks of `path` for round `round`, answered with `bytes`.
    fn round(r: &mut Reads<u8, ()>, path: &str, round: Round, bytes: &[u8], d: &mut DiskReads, s: &mut IoSink) -> ReadDone<u8, ()> {
        assert!(r.start(vec![read(path)], (), 1, round, &idle(), d, s).is_none());
        r.on_opened(last_token(s), Ok((FileId(3), 12)), d, s);
        r.on_read(last_token(s), Ok(bytes.to_vec()), d, s).expect("done")
    }

    #[test]
    fn a_step_that_meets_damage_names_the_files_of_every_round_of_its_request() {
        // A first round's bytes may be looked at only in a later one: with
        // only the last round's files named, the damaged one never heals.
        let (mut r, mut d) = reads();
        let mut s = sink();
        let first = round(&mut r, "x", Round::First, b"8 bytes.", &mut d, &mut s);
        d.begin_step(first.reads, &mut s);
        let second = round(&mut r, "y", Round::Later, b"8 bytes.", &mut d, &mut s);
        assert_eq!(second.reads.iter().map(|r| r.path.as_str()).collect::<Vec<_>>(), ["y", "x"], "its own first");
        d.end_step(&mut s);
        assert_eq!(named(&s), Vec::<&str>::new());
        d.begin_step(second.reads, &mut s);
        plinth_state::codec::note_bad_record();
        // Another request's step inside this one: both are looked at.
        d.begin_step(vec![read("z")], &mut s);
        assert_eq!(named(&s), ["y", "x"]);
        d.end_step(&mut s);
        assert_eq!(d.end_step(&mut s), vec![], "over");
        assert_eq!(named(&s), ["y", "x"], "z is whole");
        // A new request has no earlier rounds, nor has a step without reads.
        d.begin_step(vec![read("z")], &mut s);
        assert_eq!(round(&mut r, "x", Round::First, b"8 bytes.", &mut d, &mut s).reads.len(), 1);
        assert_eq!(r.start(Vec::new(), (), 1, Round::Later, &idle(), &mut d, &mut s).expect("nothing to read").reads, vec![read("z")]);
    }

    #[test]
    fn a_block_file_that_lost_its_end_is_named() {
        let block = "runs/1/00000000000000000009-0000000a-99.blk";
        assert!(plinth_core::cold::FileId::parse(block).is_some());
        let (mut r, mut d) = reads();
        let mut s = sink();
        round(&mut r, block, Round::First, b"8 bytes.", &mut d, &mut s);
        assert_eq!(named(&s), Vec::<&str>::new());
        d.fds.forget_all(&mut s.out);
        round(&mut r, block, Round::First, b"short", &mut d, &mut s);
        assert_eq!(named(&s), [block]);
    }

    #[test]
    fn a_read_the_disk_fails_names_the_file_to_the_helper() {
        let eio = || IoError::Os(5);
        let (mut r, mut d) = reads();
        let mut s = sink();
        // The open fails, or the read does.
        r.start(vec![read("a")], (), 1, Round::First, &idle(), &mut d, &mut s);
        assert_eq!(r.on_opened(last_token(&s), Err(eio()), &mut d, &mut s).len(), 1);
        let fail = |r: &mut Reads<u8, ()>, d: &mut DiskReads, s: &mut IoSink, path: &str| {
            r.start(vec![read(path)], (), 1, Round::First, &idle(), d, s);
            if matches!(s.out.last(), Some(Output::Open { .. })) {
                r.on_opened(last_token(s), Ok((FileId(7), 100)), d, s);
            }
            let done = r.on_read(last_token(s), Err(eio()), d, s).expect("done");
            assert!(matches!(done.result, Err(ReadFail::Io(_))));
            assert_eq!(done.reads, vec![read(path)]);
        };
        fail(&mut r, &mut d, &mut s, "b");
        assert_eq!(named(&s), ["a", "b"]);
        // Named again only after a while: the helper is at it.
        fail(&mut r, &mut d, &mut s, "b");
        assert_eq!(named(&s), ["a", "b"]);
        s.now = s.now.plus_ms(10_000);
        fail(&mut r, &mut d, &mut s, "b");
        assert_eq!(named(&s), ["a", "b", "b"]);
        // A missing file is fetched, and a shortage is no damage.
        r.start(vec![read("c")], (), 1, Round::First, &idle(), &mut d, &mut s);
        r.on_opened(last_token(&s), Err(IoError::NotFound), &mut d, &mut s);
        r.start(vec![read("d")], (), 1, Round::First, &idle(), &mut d, &mut s);
        r.on_opened(last_token(&s), Err(IoError::Os(24)), &mut d, &mut s);
        assert_eq!(named(&s).len(), 3);
    }

    /// A disk that fails everywhere names a bounded number of files.
    #[test]
    fn only_so_many_damaged_files_are_named_at_once() {
        let (_, mut d) = reads();
        let mut s = sink();
        (0..100).for_each(|i| d.damaged(&format!("warm/1/{i}"), &mut s));
        assert_eq!(named(&s).len(), 64);
        s.now = s.now.plus_ms(10_000);
        d.damaged("warm/1/99", &mut s);
        assert_eq!(named(&s).last(), Some(&"warm/1/99"));
    }

    #[test]
    fn missing_block_file_is_fetched_by_its_key() {
        let (mut r, mut d) = reads();
        let mut s = sink();
        let path = "runs/1/00000000000000000009-0000abcd-12.blk";
        r.start(vec![read(path)], (), 1, Round::First, &idle(), &mut d, &mut s);
        let open = last_token(&s);
        assert!(r.on_opened(open, Err(IoError::NotFound), &mut d, &mut s).is_empty());
        let Some(FromEngine::Fetch { request, key, .. }) = s.helper.first().cloned() else { panic!("no fetch") };
        assert_eq!(key, Some(ObjectRef { key: path.to_string(), len: 12, crc: 0xabcd }));
        assert!(came(&mut r, request, Ok("fetch/blk"), &mut d, &mut s).is_empty());
        assert!(matches!(s.out.last(), Some(Output::Open { path, .. }) if path == "fetch/blk"));
        // A fetch that fails ends the read with an error (the leader
        // answers it RetryLater); nothing is held.
        let (mut r, mut d) = reads();
        let mut s = sink();
        r.start(vec![read(path)], (), 1, Round::First, &idle(), &mut d, &mut s);
        r.on_opened(last_token(&s), Err(IoError::NotFound), &mut d, &mut s);
        let Some(FromEngine::Fetch { request, .. }) = s.helper.first().cloned() else { panic!("no fetch") };
        let done = came(&mut r, request, Err("no such object"), &mut d, &mut s).pop().expect("done");
        assert!(matches!(done.result, Err(ReadFail::Io(_))));
        assert_eq!((d.slots.in_flight(), d.fds.pinned()), (0, 0));
        // A name that is not a block's (not from the state) is not fetched.
        let (mut r, mut d) = reads();
        let mut s = sink();
        r.start(vec![read("runs/1/x.blk")], (), 1, Round::First, &idle(), &mut d, &mut s);
        let done = r.on_opened(last_token(&s), Err(IoError::NotFound), &mut d, &mut s).pop().expect("done");
        assert!(matches!(done.result, Err(ReadFail::Io(_))));
        assert!(s.helper.is_empty());
    }

    fn opens_seg(s: &IoSink) -> bool {
        s.out.iter().any(|o| matches!(o, Output::Open { path, create: false, .. } if path == SEG))
    }

    /// A read of a segment that is being closed waited for the syncs of the
    /// whole segment and its folder, also for bytes written long before, and
    /// kept its place among the engine's disk reads.
    #[test]
    fn a_read_of_written_bytes_does_not_wait_for_the_syncs_of_a_closing_segment() {
        let (mut r, mut d) = reads();
        let mut s = sink();
        let mut src = Chunks { snap: vec![] };
        let mut w = Writer::new(GroupId(1));
        w.push_append(append(0, b"ab", false), LogIndex(0));
        w.kick(&mut src, &mut s);
        w.on_opened(w.seq(), Ok((FileId(3), 0)), &mut src, &mut s);
        w.on_written(w.seq(), Ok(()), &mut src, &mut s).expect("done").expect("ok");
        w.push_append(append(2, b"cd", true), LogIndex(0));
        s.out.clear();
        // Queued, and then being written: the first two bytes are there.
        let part = |offset, len| FileRead { offset, len, ..read(SEG) };
        assert!(r.start(vec![part(0, 2)], (), 1, Round::First, &w, &mut d, &mut s).is_none());
        assert!(opens_seg(&s), "bytes that are written wait for nothing");
        w.kick(&mut src, &mut s);
        s.out.clear();
        assert!(r.start(vec![part(1, 3)], (), 2, Round::First, &w, &mut d, &mut s).is_none());
        r.on_landed(SEG, &w, &mut d, &mut s);
        assert_eq!((opens_seg(&s), r.parked_paths()), (false, vec![SEG.to_string()]), "its last bytes are on their way");
        let written = w.seq();
        assert!(w.on_written(written, Ok(()), &mut src, &mut s).is_none(), "now its syncs");
        assert!(matches!(s.out.last(), Some(Output::Sync { .. })), "{:?}", s.out);
        r.on_landed(SEG, &w, &mut d, &mut s);
        assert!(r.parked_paths().is_empty(), "written, so read while the syncs run");
        // Both read once the one open ends.
        let open = opens(&s).first().copied();
        assert_eq!(open, None, "the first read's open is still on its way");
        assert!(w.writing(SEG));
    }

    #[test]
    fn read_during_queued_write_waits_then_succeeds() {
        let (mut r, mut d) = reads();
        let mut s = sink();
        let mut w = parked_read(&mut r, &mut d, &mut s);
        // Drive the write to its end; the read stays parked until then.
        let mut src = Chunks { snap: vec![] };
        w.kick(&mut src, &mut s);
        w.on_opened(w.seq(), Ok((FileId(1), 0)), &mut src, &mut s);
        r.on_landed(SEG, &w, &mut d, &mut s);
        assert!(!opens_seg(&s), "nothing is written yet");
        // The read asks for more bytes than this write has.
        w.on_written(w.seq(), Ok(()), &mut src, &mut s);
        r.on_landed(SEG, &w, &mut d, &mut s);
        w.on_synced(w.seq(), Ok(()), &mut s);
        assert!(w.writing(SEG), "still syncing the directory");
        let written = w.on_done(w.seq(), Ok(()), &mut s).expect("done").expect("ok");
        assert!(written.closed);
        assert!(!w.writing(SEG));
        assert!(!opens_seg(&s), "the read opened nothing yet");
        r.on_file_written(&written.path, &mut d, &mut s);
        assert!(opens_seg(&s));
        let open = last_token(&s);
        assert!(r.on_opened(open, Ok((FileId(2), 100)), &mut d, &mut s).is_empty());
        // The full 8 bytes asked for (a shorter answer means a partial file).
        let done = r.on_read(last_token(&s), Ok(b"datadata".to_vec()), &mut d, &mut s).expect("done");
        assert_eq!(done.purpose, 7);
        assert_eq!(done.result, Ok(vec![b"datadata".to_vec()]));
        assert!(s.helper.is_empty(), "no S3 fetch");
    }

    #[test]
    fn failed_write_fails_the_waiting_read() {
        let (mut r, mut d) = reads();
        let mut s = sink();
        let mut w = parked_read(&mut r, &mut d, &mut s);
        let mut src = Chunks { snap: vec![] };
        w.kick(&mut src, &mut s);
        let failed = w.on_opened(w.seq(), Err(IoError::NoSpace), &mut src, &mut s).expect("failed").expect_err("err");
        assert_eq!(failed.path, SEG);
        let done = r.on_file_failed(&failed.path, &failed.why, &mut d);
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].purpose, 7);
        assert!(done[0].result.is_err());
        assert_eq!(r.len(), 0);
        assert_eq!(d.slots.in_flight(), 0);
    }

    #[test]
    fn cancel_drops_the_parked_read() {
        let (mut r, mut d) = reads();
        let mut s = sink();
        let _w = parked_read(&mut r, &mut d, &mut s);
        assert_eq!(r.cancel_all(&mut d, &mut s), vec![7]);
        assert!(r.parked.is_empty(), "waiter dropped");
        assert_eq!(d.slots.in_flight(), 0, "slot released");
        s.out.clear();
        r.on_file_written(SEG, &mut d, &mut s);
        assert!(s.out.is_empty(), "nothing opened for a cancelled read");
        assert!(r.on_file_failed(SEG, "x", &mut d).is_empty());
        assert_eq!(r.len(), 0);
    }

    #[test]
    fn missing_other_file_fails() {
        let (mut r, mut d) = reads();
        let mut s = sink();
        r.start(vec![read("x")], (), 1, Round::First, &idle(), &mut d, &mut s);
        let open = last_token(&s);
        let done = r.on_opened(open, Err(IoError::NotFound), &mut d, &mut s).pop().expect("done");
        assert!(done.result.is_err());
    }

    #[test]
    fn cancel_returns_purposes_oldest_job_first() {
        let (mut r, mut d) = reads();
        let mut s = sink();
        let purposes = [9, 3, 7, 1, 8, 2, 6, 4, 5, 0];
        for (i, p) in purposes.iter().enumerate() {
            r.start(vec![read(&format!("f{}", i))], (), *p, Round::First, &idle(), &mut d, &mut s);
        }
        assert_eq!(r.cancel_all(&mut d, &mut s), purposes.to_vec());
    }

    /// Leadership lost: handles in use are released (still cached, not
    /// closed), slots freed, and late completions are no longer ours (the
    /// node closes an orphan open).
    #[test]
    fn cancel_releases_handles_and_slots_and_drops_late_completions() {
        let (mut r, mut d) = reads();
        let mut s = sink();
        r.start(vec![read("a"), read("b")], (), 5, Round::First, &idle(), &mut d, &mut s);
        let opens = opens(&s);
        r.on_opened(opens[0], Ok((FileId(1), 10)), &mut d, &mut s);
        s.out.clear();
        assert_eq!(r.cancel_all(&mut d, &mut s), vec![5]);
        assert!(s.out.is_empty(), "the handle stays cached");
        assert_eq!((d.fds.open_fds(), d.fds.pinned(), d.slots.in_flight()), (1, 0, 0));
        assert!(!r.owns(opens[1]));
        assert!(r.on_opened(opens[1], Ok((FileId(2), 10)), &mut d, &mut s).is_empty());
        // The cache no longer expects "b": a later open of it is cached normally.
        assert_eq!(d.fds.get("b"), None);
    }

    /// The engine runs a bounded number of read jobs; the next ones wait
    /// in order for a slot, and once the queue is full a job is refused
    /// with `Busy` at once.
    #[test]
    fn read_jobs_wait_for_a_slot_and_a_full_queue_refuses() {
        let (mut r, mut d) = reads();
        d.slots = ReadSlots::new(1, 1);
        let mut s = sink();
        assert!(r.start(vec![read("a")], (), 1, Round::First, &idle(), &mut d, &mut s).is_none());
        let first = last_token(&s);
        assert!(r.start(vec![read("b")], (), 2, Round::First, &idle(), &mut d, &mut s).is_none());
        assert_eq!(opens(&s).len(), 1, "the second job waits");
        assert_eq!((d.slots.in_flight(), d.slots.queued()), (1, 1));
        let refused = r.start(vec![read("c")], (), 3, Round::First, &idle(), &mut d, &mut s).expect("refused");
        assert_eq!((refused.purpose, refused.result), (3, Err(ReadFail::Busy)));
        r.on_opened(first, Ok((FileId(1), 100)), &mut d, &mut s);
        r.on_read(last_token(&s), Ok(b"12345678".to_vec()), &mut d, &mut s).expect("done");
        assert_eq!(d.slots.next_waiter(), Some((GroupId(1), Lane::Prepares)));
        assert!(r.start_next(&idle(), &mut d, &mut s).is_none());
        assert!(matches!(s.out.last(), Some(Output::Open { path, .. }) if path == "b"));
        assert_eq!((d.slots.in_flight(), d.slots.queued()), (1, 0));
        let outputs = s.out.len();
        assert!(r.start_next(&idle(), &mut d, &mut s).is_none(), "nothing else waits");
        assert_eq!(s.out.len(), outputs);
        assert_eq!(r.cancel_all(&mut d, &mut s), vec![2]);
        assert_eq!(d.slots.in_flight(), 0);
    }

    /// The leader-kill bench: 1,024 jobs of ~90 reads each kept ~95,000
    /// reads in flight (0.5 s per round), each later round queued behind
    /// every new request, and requests whose clients had given up were
    /// still read. Now a later round goes first, and a new request that
    /// waited `READ_QUEUE_WAIT_MS` is dropped unread, so every request ends
    /// in bounded time.
    #[test]
    fn a_later_round_goes_ahead_of_new_requests() {
        let (mut r, mut d) = reads();
        d.slots = ReadSlots::new(1, 8);
        let mut s = sink();
        assert!(r.start(vec![read("a")], (), 1, Round::First, &idle(), &mut d, &mut s).is_none());
        let first = last_token(&s);
        assert!(r.start(vec![read("b")], (), 2, Round::First, &idle(), &mut d, &mut s).is_none(), "waits");
        r.on_opened(first, Ok((FileId(1), 100)), &mut d, &mut s);
        r.on_read(last_token(&s), Ok(b"12345678".to_vec()), &mut d, &mut s).expect("done");
        // Request 1's next round, in the same call: it takes the free slot
        // although request 2 waits for one.
        assert!(r.start(vec![read("c")], (), 1, Round::Later, &idle(), &mut d, &mut s).is_none());
        assert!(matches!(s.out.last(), Some(Output::Open { path, .. }) if path == "c"), "{:?}", s.out.last());
        assert_eq!((d.slots.in_flight(), d.slots.queued()), (1, 1));
        assert_eq!(d.slots.next_waiter(), None, "request 2 still waits");
        // A later round that must wait goes before request 2.
        assert!(r.start(vec![read("d")], (), 3, Round::Later, &idle(), &mut d, &mut s).is_none());
        d.slots.release(1);
        assert_eq!(d.slots.next_waiter(), Some((GroupId(1), Lane::Prepares)));
        assert!(r.start_next(&idle(), &mut d, &mut s).is_none());
        assert!(matches!(s.out.last(), Some(Output::Open { path, .. }) if path == "d"), "{:?}", s.out.last());
    }

    #[test]
    fn a_new_request_waiting_past_the_bound_is_dropped_unread() {
        let (mut r, mut d) = reads();
        d.slots = ReadSlots::new(1, 8);
        let mut s = sink();
        assert!(r.start(vec![read("a")], (), 1, Round::First, &idle(), &mut d, &mut s).is_none());
        let first = last_token(&s);
        assert!(r.start(vec![read("b")], (), 2, Round::First, &idle(), &mut d, &mut s).is_none(), "waits");
        // Request 1 is slow; request 2 waits the whole bound.
        s.now = Mono(0).plus_ms(READ_QUEUE_WAIT_MS);
        r.on_opened(first, Ok((FileId(1), 100)), &mut d, &mut s);
        let done = r.on_read(last_token(&s), Ok(b"12345678".to_vec()), &mut d, &mut s).expect("done");
        assert_eq!(done.result, Ok(vec![b"12345678".to_vec()]), "a round already reading finishes");
        // The waiting request is dropped unread when its turn comes.
        let outputs = s.out.len();
        assert_eq!(d.slots.next_waiter(), Some((GroupId(1), Lane::Prepares)));
        let dropped = r.start_next(&idle(), &mut d, &mut s).expect("expired");
        assert_eq!((dropped.purpose, dropped.result), (2, Err(ReadFail::Expired)));
        assert_eq!(s.out.len(), outputs, "nothing read for it");
        assert_eq!((d.slots.in_flight(), d.slots.queued(), r.len()), (0, 0, 0));
        assert_eq!(d.slots.take_counts().expired, 1);
    }

    /// An admitted request is never dropped for waiting: a job that started
    /// just inside the bound, and whose next round must wait, still runs.
    #[test]
    fn an_admitted_request_is_never_dropped_for_waiting() {
        let (mut r, mut d) = reads();
        d.slots = ReadSlots::new(1, 8);
        let mut s = sink();
        assert!(r.start(vec![read("a")], (), 1, Round::First, &idle(), &mut d, &mut s).is_none());
        let first = last_token(&s);
        assert!(r.start(vec![read("b")], (), 2, Round::First, &idle(), &mut d, &mut s).is_none(), "waits");
        r.on_opened(first, Ok((FileId(1), 100)), &mut d, &mut s);
        s.now = Mono(0).plus_ms(READ_QUEUE_WAIT_MS - 1);
        r.on_read(last_token(&s), Ok(b"12345678".to_vec()), &mut d, &mut s).expect("done");
        // Request 2 starts 1 ms inside the bound.
        assert_eq!(d.slots.next_waiter(), Some((GroupId(1), Lane::Prepares)));
        assert!(r.start_next(&idle(), &mut d, &mut s).is_none());
        let second = last_token(&s);
        // Its next round must wait for request 3's read, well past the bound.
        s.now = Mono(0).plus_ms(READ_QUEUE_WAIT_MS + 50);
        r.on_opened(second, Ok((FileId(2), 100)), &mut d, &mut s);
        r.on_read(last_token(&s), Ok(b"12345678".to_vec()), &mut d, &mut s).expect("done");
        assert!(r.start(vec![read("x")], (), 3, Round::First, &idle(), &mut d, &mut s).is_none(), "takes the free read");
        let third = last_token(&s);
        assert!(r.start(vec![read("c")], (), 2, Round::Later, &idle(), &mut d, &mut s).is_none(), "waits");
        s.now = Mono(0).plus_ms(10 * READ_QUEUE_WAIT_MS);
        r.on_opened(third, Ok((FileId(3), 100)), &mut d, &mut s);
        r.on_read(last_token(&s), Ok(b"12345678".to_vec()), &mut d, &mut s).expect("done");
        assert_eq!(d.slots.next_waiter(), Some((GroupId(1), Lane::Prepares)));
        assert!(r.start_next(&idle(), &mut d, &mut s).is_none(), "started, not dropped");
        assert!(matches!(s.out.last(), Some(Output::Open { path, .. }) if path == "c"), "{:?}", s.out.last());
        assert_eq!(d.slots.take_counts().expired, 0);
    }

    /// Cancelling queued read jobs on leadership loss must remove their
    /// entries from `ReadSlots` so a stale ghost at the FIFO front cannot
    /// poison `enqueue` once `READ_QUEUE_WAIT_MS` elapses.
    #[test]
    fn cancelled_read_jobs_do_not_poison_the_read_queue() {
        let mut d = DiskReads::with_bounds(16, 4);
        let mut s = sink();
        assert!(d.slots.take(4));
        let mut r1 = Reads::<u8, ()>::new(GroupId(1), Lane::Prepares);
        let three = vec![read("a"), read("b"), read("c")];
        assert!(r1.start(three, (), 1, Round::First, &idle(), &mut d, &mut s).is_none());
        assert_eq!(d.slots.queued(), 1);
        assert_eq!(r1.cancel_all(&mut d, &mut s), vec![1]);
        assert_eq!(d.slots.queued(), 0);
        d.slots.release(2);
        assert_eq!(d.slots.next_waiter(), None);
        assert!(d.slots.take(2));
        s.now = Mono(0).plus_ms(READ_QUEUE_WAIT_MS);
        let mut r2 = Reads::<u8, ()>::new(GroupId(2), Lane::Prepares);
        assert!(r2.start(vec![read("x")], (), 2, Round::First, &idle(), &mut d, &mut s).is_none(), "cancelled job poisoned ReadSlots::enqueue");
        assert_eq!(d.slots.queued(), 1);
    }

    /// `EMFILE` is a shortage, not a failed read: idle handles are closed
    /// and the open is sent again at the next tick; only after many ticks
    /// is the job answered `Busy`.
    #[test]
    fn an_open_out_of_descriptors_is_retried() {
        let (mut r, mut d) = reads();
        let mut s = sink();
        // An idle cached handle to shed.
        r.start(vec![read("old")], (), 0, Round::First, &idle(), &mut d, &mut s);
        r.on_opened(last_token(&s), Ok((FileId(9), 100)), &mut d, &mut s);
        r.on_read(last_token(&s), Ok(b"12345678".to_vec()), &mut d, &mut s).expect("done");
        r.start(vec![read("a")], (), 1, Round::First, &idle(), &mut d, &mut s);
        s.out.clear();
        assert!(r.on_opened(last_token_of_open(&r), Err(IoError::Os(EMFILE)), &mut d, &mut s).is_empty(), "not failed");
        assert_eq!(closes(&s), vec![FileId(9)], "an idle handle closed");
        assert_eq!(d.fds.take_counts().fd_limit, 1);
        s.out.clear();
        r.retry_opens(&idle(), &mut d, &mut s);
        assert!(matches!(s.out.last(), Some(Output::Open { path, .. }) if path == "a"));
        let done = r.on_opened(last_token(&s), Ok((FileId(1), 100)), &mut d, &mut s);
        assert!(done.is_empty());
        let done = r.on_read(last_token(&s), Ok(b"12345678".to_vec()), &mut d, &mut s).expect("done");
        assert_eq!(done.result, Ok(vec![b"12345678".to_vec()]));
        // ENFILE on every try: Busy after the retry bound, slot freed.
        r.start(vec![read("b")], (), 2, Round::First, &idle(), &mut d, &mut s);
        let mut result = None;
        for _ in 0..=FD_RETRIES_MAX {
            let mut done = r.on_opened(last_token(&s), Err(IoError::Os(ENFILE)), &mut d, &mut s);
            if let Some(x) = done.pop() {
                result = Some(x.result);
                break;
            }
            r.retry_opens(&idle(), &mut d, &mut s);
        }
        assert_eq!(result, Some(Err(ReadFail::Busy)));
        assert_eq!(d.slots.in_flight(), 0);
    }

    /// A file replaced underneath a cached handle (the helper's install,
    /// whose notice invalidates the path): the next read opens the path
    /// again and gets the new file's bytes, never the old handle's.
    #[test]
    fn a_read_after_an_install_notice_opens_the_new_file() {
        let (mut r, mut d) = reads();
        let mut s = sink();
        r.start(vec![read("warm/1/00000000000000000005.seg")], (), 1, Round::First, &idle(), &mut d, &mut s);
        r.on_opened(last_token(&s), Ok((FileId(1), 100)), &mut d, &mut s);
        let done = r.on_read(last_token(&s), Ok(b"oldbytes".to_vec()), &mut d, &mut s).expect("done");
        assert_eq!(done.result, Ok(vec![b"oldbytes".to_vec()]));
        s.out.clear();
        // What the node does on `ToEngine::FileChanged`.
        d.fds.invalidate("warm/1/00000000000000000005.seg", &mut s.out);
        assert_eq!(closes(&s), vec![FileId(1)]);
        s.out.clear();
        r.start(vec![read("warm/1/00000000000000000005.seg")], (), 2, Round::First, &idle(), &mut d, &mut s);
        assert!(matches!(s.out.as_slice(), [Output::Open { create: false, .. }]), "opened again, not read on the old handle: {:?}", s.out);
        r.on_opened(last_token(&s), Ok((FileId(2), 100)), &mut d, &mut s);
        assert!(matches!(s.out.last(), Some(Output::Read { file: FileId(2), .. })));
        let done = r.on_read(last_token(&s), Ok(b"newbytes".to_vec()), &mut d, &mut s).expect("done");
        assert_eq!(done.result, Ok(vec![b"newbytes".to_vec()]));
    }

    /// The token of the one open step in flight.
    fn last_token_of_open(r: &Reads<u8, ()>) -> u64 {
        let mut it = r.steps.iter().filter(|(_, st)| matches!(st, Step::Open { .. }));
        let (seq, _) = it.next().expect("an open");
        assert!(it.next().is_none());
        *seq
    }

    struct Chunks {
        snap: Vec<Vec<u8>>,
    }
    impl ChunkSource for Chunks {
        fn next_snapshot_chunk(&mut self, _: usize) -> Option<Vec<u8>> {
            if self.snap.is_empty() { None } else { Some(self.snap.remove(0)) }
        }
        fn next_export_chunk(&mut self, _: usize) -> Option<Vec<u8>> {
            if self.snap.is_empty() { None } else { Some(self.snap.remove(0)) }
        }
        fn next_side_chunk(&mut self, _: usize) -> Option<Vec<u8>> {
            if self.snap.is_empty() { None } else { Some(self.snap.remove(0)) }
        }
    }

    /// A snapshot whose state reads its own files between chunks.
    struct Waiting {
        snap: Vec<Vec<u8>>,
        waits: bool,
        failed: Option<String>,
    }
    impl ChunkSource for Waiting {
        fn next_snapshot_chunk(&mut self, _: usize) -> Option<Vec<u8>> {
            if self.waits || self.failed.is_some() {
                return Some(Vec::new());
            }
            if self.snap.is_empty() { None } else { Some(self.snap.remove(0)) }
        }
        fn next_export_chunk(&mut self, _: usize) -> Option<Vec<u8>> {
            None
        }
        fn next_side_chunk(&mut self, _: usize) -> Option<Vec<u8>> {
            None
        }
        fn snapshot_waits(&self) -> bool {
            self.waits
        }
        fn snapshot_failed(&self) -> Option<String> {
            self.failed.clone()
        }
    }

    #[test]
    fn a_snapshot_waiting_for_its_state_resumes_or_fails() {
        let mut w = Writer::new(GroupId(4));
        let mut src = Waiting { snap: vec![b"ab".to_vec()], waits: true, failed: None };
        let mut s = sink();
        w.push_snapshot(LogIndex(12), true);
        w.kick(&mut src, &mut s);
        assert!(w.on_done(w.seq(), Ok(()), &mut s).is_none());
        assert!(w.on_opened(w.seq(), Ok((FileId(8), 0)), &mut src, &mut s).is_none());
        assert!(w.waits_source(), "an empty chunk while the state reads: wait, no write");
        assert!(matches!(s.out.last(), Some(Output::Open { .. })));
        src.waits = false;
        assert!(w.resume(&mut src, &mut s).is_none());
        assert!(!w.waits_source());
        assert!(matches!(s.out.last(), Some(Output::Write { offset: 0, .. })));
        assert!(w.resume(&mut src, &mut s).is_none(), "nothing to resume while a write is out");
        // A merge that finds a bad file fails the snapshot.
        src.failed = Some("bad base".into());
        let res = w.on_written(w.seq(), Ok(()), &mut src, &mut s);
        assert!(matches!(res, Some(Err(WriteFailed { why, .. })) if why == "bad base"));
    }

    #[test]
    fn snapshot_write_goes_tmp_sync_rename_syncdir() {
        let mut w = Writer::new(GroupId(4));
        let mut src = Chunks { snap: vec![b"ab".to_vec(), vec![], b"cd".to_vec()] };
        let mut s = sink();
        w.push_snapshot(LogIndex(12), true);
        assert!(w.has_snapshot());
        w.kick(&mut src, &mut s);
        assert!(matches!(s.out.last(), Some(Output::Remove { path, .. }) if path == "snap/4/00000000000000000012.snap.tmp"));
        let t = last_token(&s);
        assert!(w.owns(t));
        assert!(w.on_done(w.seq(), Err(IoError::NotFound), &mut s).is_none());
        assert!(matches!(s.out.last(), Some(Output::Open { create: true, .. })));
        assert!(w.on_opened(w.seq(), Ok((FileId(8), 0)), &mut src, &mut s).is_none());
        assert!(matches!(s.out.last(), Some(Output::Write { offset: 0, .. })));
        assert!(w.on_written(w.seq(), Ok(()), &mut src, &mut s).is_none());
        assert!(matches!(s.out.last(), Some(Output::Write { offset: 2, .. })), "empty chunk skipped");
        assert!(w.on_written(w.seq(), Ok(()), &mut src, &mut s).is_none());
        assert!(matches!(s.out.last(), Some(Output::Sync { .. })));
        assert!(w.on_synced(w.seq(), Ok(()), &mut s).is_none());
        assert!(matches!(s.out.last(), Some(Output::Rename { to, .. }) if to == "snap/4/00000000000000000012.snap"));
        assert!(w.on_done(w.seq(), Ok(()), &mut s).is_none());
        assert!(matches!(s.out.last(), Some(Output::SyncDir { path, .. }) if path == "snap/4"));
        let done = w.on_done(w.seq(), Ok(()), &mut s).expect("done").expect("ok");
        assert_eq!(done.index, LogIndex(12));
        assert_eq!(done.len, 4);
        assert_eq!(done.crc, crc32c::crc32c(b"abcd"));
        assert!(!w.has_snapshot());
    }

    /// A long file is made in steps of 256 KiB, one per finished write, so
    /// the engine's other groups get their turn between them.
    #[test]
    fn a_long_snapshot_is_written_in_small_steps() {
        struct Long(usize);
        impl Long {
            fn take(&mut self, max: usize) -> Option<Vec<u8>> {
                let n = self.0.min(max);
                self.0 -= n;
                (n > 0).then(|| vec![7; n])
            }
        }
        impl ChunkSource for Long {
            fn next_snapshot_chunk(&mut self, max: usize) -> Option<Vec<u8>> {
                self.take(max)
            }
            fn next_export_chunk(&mut self, max: usize) -> Option<Vec<u8>> {
                self.take(max)
            }
            fn next_side_chunk(&mut self, max: usize) -> Option<Vec<u8>> {
                self.take(max)
            }
        }
        let mut w = Writer::new(GroupId(4));
        let mut s = sink();
        let mut src = Long(1 << 20);
        w.push_snapshot(LogIndex(12), true);
        w.kick(&mut src, &mut s);
        assert!(w.on_done(w.seq(), Err(IoError::NotFound), &mut s).is_none());
        assert!(w.on_opened(w.seq(), Ok((FileId(8), 0)), &mut src, &mut s).is_none());
        let mut writes = Vec::new();
        while let Some(Output::Write { offset, data, .. }) = s.out.last() {
            writes.push((*offset, data.len()));
            assert!(w.on_written(w.seq(), Ok(()), &mut src, &mut s).is_none());
        }
        assert_eq!(writes, (0..4).map(|i| (i << 18, 1 << 18)).collect::<Vec<_>>());
        assert!(matches!(s.out.last(), Some(Output::Sync { .. })));
    }

    /// Periodic sync: a written snapshot issues no sync of its own and is
    /// not renamed until a syncfs landed (`syncfs_landed`) and the
    /// quorum-durable index reached it (`set_durable`), which closes it
    /// and goes on as its sync would. A landing while nothing waits does
    /// nothing.
    #[test]
    fn a_periodic_snapshot_waits_for_a_syncfs_instead_of_its_own_sync() {
        let mut w = Writer::with_sync(GroupId(4), true);
        w.wait_for_quorum();
        let mut src = Chunks { snap: vec![b"ab".to_vec()] };
        let mut s = sink();
        assert!(w.syncfs_landed(WriteLane::File, &mut src, &mut s).is_none() && s.out.is_empty(), "nothing waits");
        w.push_snapshot(LogIndex(12), true);
        w.kick(&mut src, &mut s);
        assert!(w.on_done(w.seq(), Err(IoError::NotFound), &mut s).is_none());
        assert!(w.on_opened(w.seq(), Ok((FileId(8), 0)), &mut src, &mut s).is_none());
        assert!(!w.waits_syncfs(WriteLane::File), "still writing");
        let before = s.out.len();
        assert!(w.on_written(w.seq(), Ok(()), &mut src, &mut s).is_none());
        assert!(w.waits_syncfs(WriteLane::File));
        assert_eq!(s.out.len(), before, "no sync, no rename: {:?}", &s.out[before..]);
        assert!(w.syncfs_landed(WriteLane::File, &mut src, &mut s).is_none());
        assert!(!w.waits_syncfs(WriteLane::File) && w.waits_quorum(WriteLane::File));
        assert!(w.set_durable(LogIndex(11), WriteLane::File, &mut src, &mut s).is_none());
        assert!(w.waits_quorum(WriteLane::File) && s.out.len() == before, "renamed below the quorum: {:?}", &s.out[before..]);
        assert!(w.set_durable(LogIndex(12), WriteLane::Append, &mut src, &mut s).is_none() && s.out.len() == before, "the other lane");
        assert!(w.set_durable(LogIndex(12), WriteLane::File, &mut src, &mut s).is_none());
        assert!(!w.waits_quorum(WriteLane::File));
        assert!(matches!(&s.out[before..], [Output::CloseFile { file: FileId(8) }, Output::Rename { to, .. }] if to == "snap/4/00000000000000000012.snap"));
        assert!(w.on_done(w.seq(), Ok(()), &mut s).is_none());
        assert!(matches!(s.out.last(), Some(Output::SyncDir { path, .. }) if path == "snap/4"));
        let done = w.on_done(w.seq(), Ok(()), &mut s).expect("done").expect("ok");
        assert_eq!((done.index, done.len), (LogIndex(12), 2));
    }

    /// Periodic sync: only the snapshot waits for a syncfs. Its side
    /// part, written first and used only with the snapshot file, still
    /// syncs on its own, and is renamed into place once the
    /// quorum-durable index reached its snapshot's.
    #[test]
    fn a_periodic_side_part_syncs_on_its_own() {
        let mut w = Writer::with_sync(GroupId(4), true);
        w.wait_for_quorum();
        let mut src = Chunks { snap: vec![b"sec".to_vec()] };
        let mut s = sink();
        w.push_side(LogIndex(12), LogTime(7));
        w.kick(&mut src, &mut s);
        assert!(w.on_done(w.seq(), Err(IoError::NotFound), &mut s).is_none());
        assert!(w.on_opened(w.seq(), Ok((FileId(8), 0)), &mut src, &mut s).is_none());
        assert!(w.on_written(w.seq(), Ok(()), &mut src, &mut s).is_none());
        assert!(!w.waits_syncfs(WriteLane::File));
        assert!(matches!(s.out.last(), Some(Output::Sync { file: FileId(8), .. })));
        let before = s.out.len();
        assert!(w.on_synced(w.seq(), Ok(()), &mut s).is_none());
        assert!(w.waits_quorum(WriteLane::File) && s.out.len() == before, "renamed below the quorum");
        assert!(w.set_durable(LogIndex(12), WriteLane::File, &mut src, &mut s).is_none());
        assert!(matches!(&s.out[before..], [Output::CloseFile { .. }, Output::Rename { to, .. }] if to.starts_with("snap/4/")), "{:?}", &s.out[before..]);
    }

    /// Periodic sync: an export syncs on its own and is renamed into
    /// place (and so uploaded) only once the quorum-durable index reached
    /// the state it holds. Syncing on commit, it never waits.
    #[test]
    fn a_periodic_export_waits_for_the_quorum() {
        for periodic in [true, false] {
            let mut w = Writer::with_sync(GroupId(4), periodic);
            if periodic {
                w.wait_for_quorum();
            }
            let mut src = Chunks { snap: vec![b"ex".to_vec()] };
            let mut s = sink();
            let unit = MoveUnit::VShard(VShardId(1));
            w.push_export(unit, Admin::Export { group: GroupId(4), unit, epoch: 1 }, export_path::<Kv>(unit), LogIndex(30));
            w.kick(&mut src, &mut s);
            assert!(w.on_done(w.seq(), Err(IoError::NotFound), &mut s).is_none());
            assert!(w.on_opened(w.seq(), Ok((FileId(8), 0)), &mut src, &mut s).is_none());
            assert!(w.on_written(w.seq(), Ok(()), &mut src, &mut s).is_none());
            assert!(w.on_synced(w.seq(), Ok(()), &mut s).is_none());
            assert_eq!(w.waits_quorum(WriteLane::File), periodic);
            if periodic {
                assert!(w.set_durable(LogIndex(29), WriteLane::File, &mut src, &mut s).is_none() && w.waits_quorum(WriteLane::File));
                assert!(w.set_durable(LogIndex(31), WriteLane::File, &mut src, &mut s).is_none());
            }
            assert!(matches!(s.out.last(), Some(Output::Rename { .. })), "{periodic}: {:?}", s.out.last());
        }
    }

    /// Write the active whole-file job to its end (every step succeeds).
    fn finish_file(w: &mut Writer, src: &mut Chunks, s: &mut IoSink) -> Written {
        w.kick(src, s);
        assert!(w.on_done(w.seq(), Err(IoError::NotFound), s).is_none());
        let mut step = w.on_opened(w.seq(), Ok((FileId(8), 0)), src, s);
        while step.is_none() && matches!(s.out.last(), Some(Output::Write { .. })) {
            step = w.on_written(w.seq(), Ok(()), src, s);
        }
        assert!(step.is_none());
        assert!(w.on_synced(w.seq(), Ok(()), s).is_none());
        assert!(w.on_done(w.seq(), Ok(()), s).is_none());
        w.on_done(w.seq(), Ok(()), s).expect("done").expect("ok")
    }

    #[test]
    fn disk_bytes_are_counted_by_stage() {
        let mut w = Writer::new(GroupId(4));
        let mut src = Chunks { snap: vec![b"sec".to_vec()] };
        let mut s = sink();
        w.push_side(LogIndex(12), LogTime(7));
        w.push_snapshot(LogIndex(12), true);
        finish_file(&mut w, &mut src, &mut s);
        src.snap.push(b"full".to_vec());
        finish_file(&mut w, &mut src, &mut s);
        w.push_snapshot(LogIndex(20), false);
        src.snap.push(b"de".to_vec());
        finish_file(&mut w, &mut src, &mut s);
        let unit = MoveUnit::VShard(VShardId(1));
        w.push_export(unit, Admin::Export { group: GroupId(4), unit, epoch: 1 }, export_path::<Kv>(unit), LogIndex(0));
        src.snap.push(b"export".to_vec());
        finish_file(&mut w, &mut src, &mut s);
        w.push_append(append(0, b"xy", false), LogIndex(0));
        w.kick(&mut src, &mut s);
        w.on_opened(w.seq(), Ok((FileId(3), 0)), &mut src, &mut s);
        let want = crate::stats::DiskBytes { log: 0, warm: 2, snapshot_full: 4, snapshot_delta: 2, snapshot_sec: 3, export: 6 };
        assert_eq!(s.disk, want);
    }

    #[test]
    fn the_side_part_is_written_before_its_snapshot() {
        let mut w = Writer::new(GroupId(4));
        let mut src = Chunks { snap: vec![b"sec".to_vec()] };
        let mut s = sink();
        w.push_side(LogIndex(12), LogTime(7));
        w.push_snapshot(LogIndex(12), true);
        assert!(w.has_snapshot());
        let part = finish_file(&mut w, &mut src, &mut s);
        assert_eq!((part.kind, part.index, part.path.as_str()), (WriteKind::Side(LogTime(7)), LogIndex(12), "snap/4/00000000000000000012.sec"));
        assert!(w.has_snapshot(), "the snapshot is still queued");
        src.snap.push(b"snap".to_vec());
        let snap = finish_file(&mut w, &mut src, &mut s);
        assert_eq!((snap.kind, snap.path.as_str()), (WriteKind::Snapshot, "snap/4/00000000000000000012.snap"));
        assert!(!w.has_snapshot());
        // A failed part drops its snapshot.
        w.push_side(LogIndex(20), LogTime(9));
        w.push_snapshot(LogIndex(20), true);
        assert!(w.drop_queued_snapshot());
        assert!(!w.drop_queued_snapshot());
    }

    #[test]
    fn write_error_fails_job_and_closes_file() {
        let mut w = Writer::new(GroupId(4));
        let mut src = Chunks { snap: vec![] };
        let mut s = sink();
        w.push_append(append(0, b"x", false), LogIndex(0));
        w.kick(&mut src, &mut s);
        w.on_opened(w.seq(), Ok((FileId(1), 0)), &mut src, &mut s);
        s.out.clear();
        let failed = w.on_written(w.seq(), Err(IoError::NoSpace), &mut src, &mut s).expect("failed").expect_err("err");
        assert_eq!(failed.kind, WriteKind::Warm(LogIndex(3)));
        assert_eq!(s.out, vec![Output::CloseFile { file: FileId(1) }]);
    }

    /// A warm segment's open that found no descriptor failed the
    /// write, and a failed warm write stops the process.
    #[test]
    fn an_open_without_descriptors_sheds_and_opens_again() {
        let mut w = Writer::new(GroupId(1));
        let mut src = Chunks { snap: vec![] };
        let mut s = sink();
        let mut d = DiskReads::new();
        w.push_append(append(0, b"ab", false), LogIndex(0));
        w.kick(&mut src, &mut s);
        let mut open = last_token(&s);
        let emfile = IoError::Os(EMFILE);
        assert!(!w.retry_open(open, &IoError::NoSpace, &mut d, &mut s), "a disk fault is not retried");
        for _ in 0..FD_RETRIES_MAX {
            s.out.clear();
            assert!(w.retry_open(open, &emfile, &mut d, &mut s));
            // Not opened again at once: at the next tick, once.
            assert!(!s.out.iter().any(|o| matches!(o, Output::Open { .. })), "spaced by a tick");
            w.retry_opens(&mut s);
            assert!(matches!(s.out.last(), Some(Output::Open { path, create: true, .. }) if path == SEG));
            let opens = s.out.len();
            w.retry_opens(&mut s);
            assert_eq!(s.out.len(), opens, "one open per failure");
            open = last_token(&s);
            assert!(w.owns(open));
        }
        assert!(!w.retry_open(open, &emfile, &mut d, &mut s), "bounded");
        let failed = w.on_opened(open, Err(emfile.clone()), &mut src, &mut s).expect("failed").expect_err("err");
        assert_eq!(failed.path, SEG);
        // A new job starts with its own retries; one that opened goes on.
        w.push_append(append(0, b"ab", false), LogIndex(0));
        w.kick(&mut src, &mut s);
        assert!(w.retry_open(last_token(&s), &IoError::Os(ENFILE), &mut d, &mut s));
        w.retry_opens(&mut s);
        let open = last_token(&s);
        assert!(w.on_opened(open, Ok((FileId(3), 0)), &mut src, &mut s).is_none());
        assert!(!w.retry_open(open, &emfile, &mut d, &mut s), "not opening any more");
    }

    #[test]
    fn segment_appends_in_place_then_closes_with_sync() {
        let mut w = Writer::new(GroupId(1));
        let mut src = Chunks { snap: vec![] };
        let mut s = sink();
        // Offset 0 opens (creates) the file itself: no temporary file.
        // `warm_written` says how much of it is on disk at each step.
        let seg = LogIndex(3);
        assert_eq!(w.warm_written(seg), None, "not held");
        w.push_append(append(0, b"ab", false), LogIndex(0));
        assert_eq!(w.warm_written(seg), Some(0), "queued");
        assert!(w.kick(&mut src, &mut s).is_none());
        assert!(matches!(s.out.as_slice(), [Output::Open { path, create: true, .. }] if path == SEG));
        assert!(w.on_opened(w.seq(), Ok((FileId(3), 0)), &mut src, &mut s).is_none());
        assert!(matches!(s.out.last(), Some(Output::Write { offset: 0, file: FileId(3), .. })));
        assert_eq!(w.warm_written(seg), Some(0), "write in flight");
        // Written, not synced: the segment stays open.
        let first = w.on_written(w.seq(), Ok(()), &mut src, &mut s).expect("done").expect("ok");
        assert_eq!((first.len, first.closed, first.index), (2, false, LogIndex(3)));
        assert!(!w.writing(SEG));
        assert_eq!(w.warm_written(seg), Some(2), "open");
        assert_eq!(w.warm_written(LogIndex(9)), None, "another segment");
        // The next slice continues at the end; a close syncs, then the
        // directory, and the segment is complete.
        w.push_append(append(2, b"cd", true), LogIndex(0));
        s.out.clear();
        assert!(w.kick(&mut src, &mut s).is_none());
        assert!(matches!(s.out.as_slice(), [Output::Write { offset: 2, file: FileId(3), .. }]));
        assert_eq!(w.warm_written(seg), Some(2), "the second write in flight");
        assert!(w.on_written(w.seq(), Ok(()), &mut src, &mut s).is_none());
        assert_eq!(w.warm_written(seg), Some(4), "written, syncing");
        assert!(matches!(s.out.last(), Some(Output::Sync { file: FileId(3), .. })));
        assert!(w.on_synced(w.seq(), Ok(()), &mut s).is_none());
        assert!(s.out.contains(&Output::CloseFile { file: FileId(3) }));
        assert!(matches!(s.out.last(), Some(Output::SyncDir { path, .. }) if path == "warm/1"));
        let done = w.on_done(w.seq(), Ok(()), &mut s).expect("done").expect("ok");
        assert_eq!(w.warm_written(seg), None, "closed: complete on disk");
        assert_eq!((done.len, done.crc, done.closed), (4, crc32c::crc32c(b"abcd"), true));
        assert!(!s.out.iter().any(|o| matches!(o, Output::Rename { .. })), "no temporary file");
    }

    #[test]
    fn a_segment_append_reports_the_crc_the_state_gave() {
        // The state computed the file's CRC once; the writer passes it
        // on instead of a second pass over the bytes.
        let mut w = Writer::new(GroupId(1));
        let mut src = Chunks { snap: vec![] };
        let mut s = sink();
        w.push_append(FileWrite { crc: 7, ..append(0, b"ab", false) }, LogIndex(0));
        assert!(w.kick(&mut src, &mut s).is_none());
        assert!(w.on_opened(w.seq(), Ok((FileId(3), 0)), &mut src, &mut s).is_none());
        let first = w.on_written(w.seq(), Ok(()), &mut src, &mut s).expect("done").expect("ok");
        assert_eq!((first.len, first.crc), (2, 7));
        w.push_append(FileWrite { crc: 9, ..append(2, b"cd", false) }, LogIndex(0));
        assert!(w.kick(&mut src, &mut s).is_none());
        let second = w.on_written(w.seq(), Ok(()), &mut src, &mut s).expect("done").expect("ok");
        assert_eq!((second.len, second.crc), (4, 9));
    }

    #[test]
    fn an_empty_close_only_syncs() {
        let mut w = Writer::new(GroupId(1));
        let mut src = Chunks { snap: vec![] };
        let mut s = sink();
        w.push_append(append(0, b"ab", false), LogIndex(0));
        w.kick(&mut src, &mut s);
        w.on_opened(w.seq(), Ok((FileId(3), 0)), &mut src, &mut s);
        w.on_written(w.seq(), Ok(()), &mut src, &mut s);
        w.push_append(append(2, b"", true), LogIndex(0));
        s.out.clear();
        assert!(w.kick(&mut src, &mut s).is_none());
        assert!(matches!(s.out.as_slice(), [Output::Sync { file: FileId(3), .. }]));
    }

    #[test]
    fn an_append_that_does_not_continue_the_segment_fails() {
        let mut w = Writer::new(GroupId(1));
        let mut src = Chunks { snap: vec![] };
        let mut s = sink();
        // Nothing open (a new leader starts every segment at offset 0).
        w.push_append(append(5, b"x", false), LogIndex(0));
        let failed = w.kick(&mut src, &mut s).expect("result").expect_err("refused");
        assert_eq!(failed.path, SEG);
        // A wrong offset.
        w.push_append(append(0, b"ab", false), LogIndex(0));
        w.kick(&mut src, &mut s);
        w.on_opened(w.seq(), Ok((FileId(3), 0)), &mut src, &mut s);
        w.on_written(w.seq(), Ok(()), &mut src, &mut s);
        w.push_append(append(9, b"x", false), LogIndex(0));
        assert!(w.kick(&mut src, &mut s).expect("result").is_err());
    }

    #[test]
    fn a_segment_started_again_reopens_and_cancel_closes_it() {
        let mut w = Writer::new(GroupId(1));
        let mut src = Chunks { snap: vec![] };
        let mut s = sink();
        w.push_append(append(0, b"ab", false), LogIndex(0));
        w.kick(&mut src, &mut s);
        w.on_opened(w.seq(), Ok((FileId(3), 0)), &mut src, &mut s);
        w.on_written(w.seq(), Ok(()), &mut src, &mut s);
        // Offset 0 again (the state started the file anew): the old handle
        // closes and the file is opened again.
        w.push_append(append(0, b"z", false), LogIndex(0));
        s.out.clear();
        w.kick(&mut src, &mut s);
        assert_eq!(s.out.first(), Some(&Output::CloseFile { file: FileId(3) }));
        assert!(matches!(s.out.last(), Some(Output::Open { path, create: true, .. }) if path == SEG));
        w.on_opened(w.seq(), Ok((FileId(4), 2)), &mut src, &mut s);
        w.on_written(w.seq(), Ok(()), &mut src, &mut s);
        s.out.clear();
        w.cancel_all(&mut s);
        assert_eq!(s.out, vec![Output::CloseFile { file: FileId(4) }]);
    }

    /// Seed 2302166 (sim, faults and moves): a new leader replaying from a
    /// snapshot starts again at offset 0 a segment an earlier leadership
    /// already closed, uploaded and had downloaded here. The file must not
    /// be removed: if this leadership ends before the close, a removed and
    /// partly rewritten file stays truncated for good, and every reader on
    /// this node (the group, or a group that imported keys into it) finds
    /// a short local file instead of fetching the whole one.
    #[test]
    fn a_segment_written_again_overwrites_a_complete_copy_in_place() {
        let mut w = Writer::new(GroupId(1));
        let mut src = Chunks { snap: vec![] };
        let mut s = sink();
        w.push_append(append(0, b"ab", false), LogIndex(0));
        w.kick(&mut src, &mut s);
        assert!(!s.out.iter().any(|o| matches!(o, Output::Remove { .. })), "never removed: {:?}", s.out);
        // The complete copy (4 bytes) is there; the same bytes go over it.
        w.on_opened(w.seq(), Ok((FileId(3), 4)), &mut src, &mut s);
        assert!(matches!(s.out.last(), Some(Output::Write { offset: 0, file: FileId(3), .. })));
        assert!(w.on_written(w.seq(), Ok(()), &mut src, &mut s).expect("done").is_ok());
        // Closed at the same length: complete, uploaded as usual.
        w.push_append(append(2, b"cd", true), LogIndex(0));
        w.kick(&mut src, &mut s);
        w.on_written(w.seq(), Ok(()), &mut src, &mut s);
        w.on_synced(w.seq(), Ok(()), &mut s);
        let done = w.on_done(w.seq(), Ok(()), &mut s).expect("done").expect("ok");
        assert_eq!((done.len, done.closed), (4, true));
    }

    #[test]
    fn a_segment_closing_short_of_its_old_file_is_refused() {
        let mut w = Writer::new(GroupId(1));
        let mut src = Chunks { snap: vec![] };
        let mut s = sink();
        w.push_append(append(0, b"ab", true), LogIndex(0));
        w.kick(&mut src, &mut s);
        // 9 bytes were there: 7 would stay past the segment's end.
        w.on_opened(w.seq(), Ok((FileId(3), 9)), &mut src, &mut s);
        s.out.clear();
        assert!(w.on_written(w.seq(), Ok(()), &mut src, &mut s).is_none(), "the file is removed first");
        assert!(matches!(&s.out[..], [Output::CloseFile { file: FileId(3) }, Output::Remove { path, .. }] if path == SEG), "not synced or uploaded: {:?}", s.out);
        let failed = w.on_done(w.seq(), Ok(()), &mut s).expect("result").expect_err("stale bytes");
        assert!(failed.why.contains("stale") && failed.why.contains("(removed)"), "{}", failed.why);
        assert!(!w.writing(SEG));
    }

    /// Stale bytes whose file cannot be removed: the write fails all the
    /// same, saying so.
    #[test]
    fn a_stale_segment_that_cannot_be_removed_fails_its_write() {
        let mut w = Writer::new(GroupId(1));
        let mut src = Chunks { snap: vec![] };
        let mut s = sink();
        w.push_append(append(0, b"ab", true), LogIndex(0));
        w.kick(&mut src, &mut s);
        w.on_opened(w.seq(), Ok((FileId(3), 9)), &mut src, &mut s);
        w.on_written(w.seq(), Ok(()), &mut src, &mut s);
        let failed = w.on_done(w.seq(), Err(IoError::Os(13)), &mut s).expect("result").expect_err("stale bytes");
        assert!(failed.why.contains("stale") && failed.why.contains("removing it failed"), "{}", failed.why);
    }

    /// A segment is written over the file that is there. A block of that
    /// file that went bad fails the open, the write or the sync, now and in
    /// every replay: the file goes before the write fails. A full disk is no
    /// reason to remove anything.
    #[test]
    fn a_segment_file_the_disk_fails_on_is_removed_before_its_write_fails() {
        for (step, error) in [(0, IoError::Os(5)), (1, IoError::Os(5)), (2, IoError::Os(5)), (1, IoError::NoSpace)] {
            let mut w = Writer::new(GroupId(1));
            let mut src = Chunks { snap: vec![] };
            let mut s = sink();
            w.push_append(append(0, b"ab", true), LogIndex(0));
            w.kick(&mut src, &mut s);
            let failed = if step == 0 {
                w.on_opened(w.seq(), Err(error), &mut src, &mut s)
            } else {
                w.on_opened(w.seq(), Ok((FileId(3), 2)), &mut src, &mut s);
                if step == 2 {
                    w.on_written(w.seq(), Ok(()), &mut src, &mut s);
                    w.on_synced(w.seq(), Err(error), &mut s)
                } else {
                    w.on_written(w.seq(), Err(error), &mut src, &mut s)
                }
            };
            let removes = s.out.iter().any(|o| matches!(o, Output::Remove { path, .. } if path == SEG));
            if failed.is_some() {
                assert!(!removes && s.out.iter().any(|o| matches!(o, Output::CloseFile { file: FileId(3) })), "a full disk");
                continue;
            }
            assert!(removes, "step {step}: {:?}", s.out);
            let failed = w.on_done(w.seq(), Ok(()), &mut s).expect("result").expect_err("failed");
            assert!(failed.why.contains("os error 5") && failed.why.contains("(removed)"), "{}", failed.why);
        }
    }

    /// Periodic sync: a closing append writes nothing until a syncfs
    /// landed, issued after it began waiting (`syncfs_landed`), so a
    /// segment is never closed on disk before the log entries it covers
    /// are; it then writes and syncs as usual. Appends that leave the
    /// segment open do not wait, and a writer syncing on commit never does.
    #[test]
    fn a_periodic_close_writes_only_after_a_syncfs() {
        let mut w = Writer::with_sync(GroupId(1), true);
        w.wait_for_quorum();
        let mut src = Chunks { snap: vec![] };
        let mut s = sink();
        w.push_append(append(0, b"ab", false), LogIndex(0));
        w.kick(&mut src, &mut s);
        assert!(!w.waits_syncfs(WriteLane::Append), "an open segment's append does not wait");
        w.on_opened(w.seq(), Ok((FileId(3), 0)), &mut src, &mut s);
        assert!(w.on_written(w.seq(), Ok(()), &mut src, &mut s).expect("done").is_ok());
        s.out.clear();
        w.push_append(append(2, b"cd", true), LogIndex(0));
        assert!(w.kick(&mut src, &mut s).is_none());
        assert!(w.waits_syncfs(WriteLane::Append) && !w.waits_syncfs(WriteLane::File));
        assert!(s.out.is_empty(), "nothing written before the syncfs: {:?}", s.out);
        assert!(w.writing(SEG), "a read of it waits");
        assert!(w.syncfs_landed(WriteLane::Append, &mut src, &mut s).is_none());
        assert!(!w.waits_syncfs(WriteLane::Append));
        assert!(matches!(&s.out[..], [Output::Write { offset: 2, file: FileId(3), .. }]), "{:?}", s.out);
        w.on_written(w.seq(), Ok(()), &mut src, &mut s);
        assert!(matches!(s.out.last(), Some(Output::Sync { file: FileId(3), .. })));
        w.on_synced(w.seq(), Ok(()), &mut s);
        let done = w.on_done(w.seq(), Ok(()), &mut s).expect("done").expect("ok");
        assert_eq!((done.len, done.closed), (4, true));

        // A close of entries above the quorum-durable index waits for it
        // after its syncfs, then writes.
        let mut s = sink();
        w.push_append(append(0, b"gh", false), LogIndex(40));
        w.kick(&mut src, &mut s);
        w.on_opened(w.seq(), Ok((FileId(5), 0)), &mut src, &mut s);
        assert!(w.on_written(w.seq(), Ok(()), &mut src, &mut s).expect("done").is_ok(), "an open segment's append never waits for the quorum");
        s.out.clear();
        w.push_append(append(2, b"ij", true), LogIndex(41));
        assert!(w.kick(&mut src, &mut s).is_none());
        assert!(w.syncfs_landed(WriteLane::Append, &mut src, &mut s).is_none());
        assert!(w.waits_quorum(WriteLane::Append) && s.out.is_empty(), "written below the quorum: {:?}", s.out);
        assert!(w.writing(SEG), "a read of it still waits");
        assert!(w.set_durable(LogIndex(40), WriteLane::Append, &mut src, &mut s).is_none() && s.out.is_empty());
        assert!(w.set_durable(LogIndex(41), WriteLane::Append, &mut src, &mut s).is_none());
        assert!(!w.waits_quorum(WriteLane::Append));
        assert!(matches!(&s.out[..], [Output::Write { offset: 2, file: FileId(5), .. }]), "{:?}", s.out);
        w.on_written(w.seq(), Ok(()), &mut src, &mut s);
        w.on_synced(w.seq(), Ok(()), &mut s);
        assert!(w.on_done(w.seq(), Ok(()), &mut s).expect("done").expect("ok").closed);

        // A segment closed by its first append waits before its open.
        let mut s = sink();
        w.push_append(FileWrite { path: "warm/1/00000000000000000009.seg".into(), ..append(0, b"ef", true) }, LogIndex(0));
        assert!(w.kick(&mut src, &mut s).is_none() && s.out.is_empty() && w.waits_syncfs(WriteLane::Append));
        assert!(w.syncfs_landed(WriteLane::Append, &mut src, &mut s).is_none());
        assert!(matches!(&s.out[..], [Output::Open { path, create: true, .. }] if path.ends_with("9.seg")), "{:?}", s.out);

        // Syncing on commit: the close is written at once.
        let mut w = Writer::new(GroupId(1));
        let mut s = sink();
        w.push_append(append(0, b"ab", true), LogIndex(0));
        w.kick(&mut src, &mut s);
        assert!(!w.waits_syncfs(WriteLane::Append) && matches!(s.out.last(), Some(Output::Open { .. })));
    }

    #[test]
    fn a_read_waits_for_every_queued_append_of_its_file() {
        let mut w = Writer::new(GroupId(1));
        let mut src = Chunks { snap: vec![] };
        let mut s = sink();
        w.push_append(append(0, b"ab", false), LogIndex(0));
        w.push_append(append(2, b"cd", false), LogIndex(0));
        w.kick(&mut src, &mut s);
        w.on_opened(w.seq(), Ok((FileId(3), 0)), &mut src, &mut s);
        let first = w.on_written(w.seq(), Ok(()), &mut src, &mut s).expect("done").expect("ok");
        assert!(w.writing(&first.path), "the second append is queued: reads stay parked");
        w.kick(&mut src, &mut s);
        w.on_written(w.seq(), Ok(()), &mut src, &mut s).expect("done").expect("ok");
        assert!(!w.writing(SEG));
    }

    #[test]
    fn a_slice_append_is_written_while_a_snapshot_streams() {
        // An append queued behind a snapshot waited for all of it.
        let mut w = Writer::new(GroupId(1));
        let mut src = Chunks { snap: vec![b"ab".to_vec(), b"cd".to_vec()] };
        let mut s = sink();
        w.push_snapshot(LogIndex(12), true);
        assert!(w.kick(&mut src, &mut s).is_none());
        assert!(w.on_done(last_token(&s), Err(IoError::NotFound), &mut s).is_none());
        assert!(w.on_opened(last_token(&s), Ok((FileId(8), 0)), &mut src, &mut s).is_none());
        let snap = last_token(&s);
        // A slice comes: its append starts at once.
        w.push_append(append(0, b"xy", false), LogIndex(0));
        s.out.clear();
        assert!(w.kick(&mut src, &mut s).is_none());
        assert!(matches!(s.out.as_slice(), [Output::Open { path, create: true, .. }] if path == SEG));
        let seg = last_token(&s);
        assert!(w.owns(seg) && w.owns(snap));
        assert_eq!(w.active_path(), Some(SEG));
        assert!(w.on_opened(seg, Ok((FileId(3), 0)), &mut src, &mut s).is_none());
        let done = w.on_written(last_token(&s), Ok(()), &mut src, &mut s).expect("append done").expect("ok");
        assert_eq!((done.kind, done.len, done.closed), (WriteKind::Warm(LogIndex(3)), 2, false));
        // The snapshot goes on where it was.
        assert!(w.has_snapshot() && !w.owns(seg));
        assert!(w.on_written(snap, Ok(()), &mut src, &mut s).is_none());
        assert!(matches!(s.out.last(), Some(Output::Write { offset: 2, file: FileId(8), .. })));
        assert!(w.queued_bytes() == 0 && w.writing("snap/1/00000000000000000012.snap"));
    }

    #[test]
    fn a_snapshot_waits_for_the_appends_queued_before_it() {
        // A snapshot is never on disk before the segments it refers to.
        let mut w = Writer::new(GroupId(1));
        let mut src = Chunks { snap: vec![b"ab".to_vec()] };
        let mut s = sink();
        w.push_append(append(0, b"xy", true), LogIndex(0));
        w.push_snapshot(LogIndex(12), true);
        assert!(w.kick(&mut src, &mut s).is_none());
        assert!(matches!(s.out.as_slice(), [Output::Open { path, .. }] if path == SEG), "only the append starts: {:?}", s.out);
        w.on_opened(w.seq(), Ok((FileId(3), 0)), &mut src, &mut s);
        w.on_written(w.seq(), Ok(()), &mut src, &mut s);
        w.on_synced(w.seq(), Ok(()), &mut s);
        s.out.clear();
        assert!(w.kick(&mut src, &mut s).is_none());
        assert!(s.out.is_empty(), "the segment's directory is still syncing");
        let done = w.on_done(w.seq(), Ok(()), &mut s).expect("done").expect("ok");
        assert!(done.closed);
        assert!(w.kick(&mut src, &mut s).is_none());
        assert!(matches!(s.out.last(), Some(Output::Remove { path, .. }) if path == "snap/1/00000000000000000012.snap.tmp"));
    }

    #[test]
    fn a_failed_append_or_a_cancel_lets_later_snapshots_start() {
        let mut w = Writer::new(GroupId(1));
        let mut src = Chunks { snap: vec![] };
        let mut s = sink();
        // Fails at once (nothing open): it ended, the snapshot may start.
        w.push_append(append(5, b"x", false), LogIndex(0));
        w.push_snapshot(LogIndex(12), true);
        assert!(w.kick(&mut src, &mut s).expect("result").is_err());
        assert!(w.kick(&mut src, &mut s).is_none());
        assert!(matches!(s.out.last(), Some(Output::Remove { .. })));
        // Cancelled with an append queued and a snapshot behind it: the
        // next snapshot does not wait for appends that will never end.
        w.push_append(append(0, b"x", false), LogIndex(0));
        w.push_snapshot(LogIndex(13), true);
        w.cancel_all(&mut s);
        assert!(!w.has_snapshot() && !w.holds(SEG));
        w.push_snapshot(LogIndex(14), true);
        s.out.clear();
        assert!(w.kick(&mut src, &mut s).is_none());
        assert!(matches!(s.out.as_slice(), [Output::Remove { path, .. }] if path == "snap/1/00000000000000000014.snap.tmp"));
    }

    #[test]
    fn cancel_returns_export_admins() {
        let mut w = Writer::new(GroupId(4));
        let admin = Admin::Export { group: GroupId(4), unit: MoveUnit::VShard(VShardId(1)), epoch: 1 };
        w.push_export(MoveUnit::VShard(VShardId(1)), admin.clone(), export_path::<Kv>(MoveUnit::VShard(VShardId(1))), LogIndex(0));
        assert!(w.has_export());
        assert_eq!(w.cancel_all(&mut sink()), vec![admin]);
    }

    #[test]
    fn feed_reads_files_in_slices() {
        let mut f = FileFeed::new(GroupId(1), vec!["a".into(), "b".into()], None);
        let mut s = sink();
        assert!(f.advance(&mut s).is_none());
        assert!(f.owns(last_token(&s)));
        assert!(f.on_opened(Ok((FileId(1), 3)), &mut s).is_none());
        assert!(matches!(s.out.last(), Some(Output::Read { len: 3, .. })));
        assert_eq!(f.on_read(Ok(b"abc".to_vec()), &mut s), Some(FeedEvent::Chunk(b"abc".to_vec())));
        assert!(f.advance(&mut s).is_none());
        assert!(matches!(s.out.last(), Some(Output::Open { path, .. }) if path == "b"));
        // An empty file is skipped.
        assert_eq!(f.on_opened(Ok((FileId(2), 0)), &mut s), Some(FeedEvent::Done));
    }

    /// The last file was opened before the others: it is read after them, and
    /// closed with a feed that ends before.
    #[test]
    fn feed_ends_with_an_open_file() {
        let mut f = FileFeed::new(GroupId(1), vec!["a".into()], Some((FileId(9), 2)));
        let mut s = sink();
        assert!(f.advance(&mut s).is_none());
        assert!(matches!(s.out.last(), Some(Output::Open { path, .. }) if path == "a"));
        f.on_opened(Ok((FileId(1), 3)), &mut s);
        f.on_read(Ok(b"abc".to_vec()), &mut s);
        assert!(f.advance(&mut s).is_none());
        assert!(matches!(s.out.last(), Some(Output::Read { file: FileId(9), offset: 0, len: 2, .. })));
        assert_eq!(f.on_read(Ok(b"de".to_vec()), &mut s), Some(FeedEvent::Chunk(b"de".to_vec())));
        assert_eq!(f.advance(&mut s), Some(FeedEvent::Done));
        let closed = |s: &IoSink| s.out.iter().filter_map(|o| if let Output::CloseFile { file } = o { Some(file.0) } else { None }).collect::<Vec<_>>();
        assert_eq!(closed(&s), [1, 9]);

        let mut f = FileFeed::new(GroupId(1), vec!["a".into()], Some((FileId(9), 2)));
        let mut s = sink();
        f.advance(&mut s);
        f.on_opened(Ok((FileId(1), 3)), &mut s);
        f.close(&mut s);
        assert_eq!(closed(&s), [1, 9]);
    }

    #[test]
    fn feed_reports_short_file() {
        let mut f = FileFeed::new(GroupId(1), vec!["a".into()], None);
        let mut s = sink();
        f.advance(&mut s);
        f.on_opened(Ok((FileId(1), 10)), &mut s);
        assert!(matches!(f.on_read(Ok(vec![]), &mut s), Some(FeedEvent::Failed(_))));
    }

    /// Item 30: the next slice is asked for when a slice arrives, before
    /// the caller decodes it; `advance` then issues nothing (one read in
    /// flight), and the file's last slice reads nothing more.
    #[test]
    fn feed_reads_the_next_slice_ahead() {
        let chunk = CHUNK_BYTES as u64;
        let mut f = FileFeed::new(GroupId(1), vec!["a".into()], None);
        let mut s = sink();
        f.advance(&mut s);
        f.on_opened(Ok((FileId(1), chunk + 5)), &mut s);
        assert!(matches!(s.out.last(), Some(Output::Read { offset: 0, .. })));
        let reads = |s: &IoSink| s.out.iter().filter(|o| matches!(o, Output::Read { .. })).count();
        assert_eq!(f.on_read(Ok(vec![7; CHUNK_BYTES]), &mut s), Some(FeedEvent::Chunk(vec![7; CHUNK_BYTES])));
        assert!(matches!(s.out.last(), Some(Output::Read { offset, len: 5, .. }) if *offset == chunk), "read ahead");
        assert!(f.owns(last_token(&s)));
        assert!(f.advance(&mut s).is_none());
        assert_eq!(reads(&s), 2, "advance issues nothing while the read ahead is in flight");
        assert_eq!(f.on_read(Ok(vec![8; 5]), &mut s), Some(FeedEvent::Chunk(vec![8; 5])));
        assert_eq!(reads(&s), 2, "nothing past the end");
        assert_eq!(f.advance(&mut s), Some(FeedEvent::Done));
        assert!(matches!(s.out.last(), Some(Output::CloseFile { file: FileId(1) })));
    }

    #[test]
    fn feed_reports_open_error() {
        let mut f = FileFeed::new(GroupId(1), vec!["a".into()], None);
        let mut s = sink();
        f.advance(&mut s);
        assert!(matches!(f.on_opened(Err(IoError::NotFound), &mut s), Some(FeedEvent::Failed(_))));
    }
}
