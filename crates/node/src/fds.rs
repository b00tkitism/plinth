//! Disk-read resources shared by every group of one engine:
//! - [`FdCache`]: open read handles kept by path (LRU), so a read of a file
//!   read before is one `Read`, with no `Open` and `CloseFile` around it;
//! - [`ReadSlots`]: a bound on disk reads in flight, with a bounded FIFO of
//!   jobs waiting for reads to come free (O(1) admission: a full or stale
//!   queue answers `RetryLater`, and a new job that waited
//!   [`READ_QUEUE_WAIT_MS`] is dropped unread instead of served late).
//!
//! Every operation is O(1) (hash lookups and an intrusive list). The
//! engine is one thread: nothing here is shared with another core.

use crate::downloads::Downloads;
use crate::sink::IoSink;
use plinth_core::control::FromEngine;
use plinth_core::io::{FileId, Output};
use plinth_core::{FastMap, GroupId, Mono};
use plinth_state::codec::bad_records;
use plinth_state::FileRead;
use std::collections::VecDeque;

/// Open read handles kept at most (lowered by `fd_budget` when the
/// process may open fewer files).
pub(crate) const FD_CACHE_MAX: usize = 4_096;
/// Disk reads in flight per engine at most (lowered like the cache). Each
/// read is one small `pread`; at the ~140,000 a core completes per second
/// this is ~30 ms of work, so a round of a read request never waits behind
/// seconds of reads (1,024 jobs of ~90 reads each did: 0.5 s per round).
pub(crate) const READS_IN_FLIGHT_MAX: usize = 4_096;
/// Read jobs waiting at most; one more is refused.
pub(crate) const READ_QUEUE_MAX: usize = 16_384;
/// A new read job waits at most this long for disk reads: then it is
/// dropped unread and answered `RetryLater`, and no new job is queued while
/// the oldest has waited this long. With a round taking tens of ms at
/// `READS_IN_FLIGHT_MAX`, an admitted request ends well under the client's
/// 1 s attempt timeout, so the engine does not read for answers the client
/// has given up on (and then asks for again).
pub const READ_QUEUE_WAIT_MS: u64 = 200;

/// The cache bound and the in-flight read bound for a process allowed
/// `soft` open descriptors: a quarter for cached handles and an eighth for
/// reads in flight (each read pins at most one handle), so with the
/// defaults' worst case (4,096 + 4,096) far more than half the limit stays
/// for sockets, logs and writes at the usual limits (65,536 and up). Under
/// a low limit (1,024) both shrink: 256 handles and 128 reads.
pub(crate) fn fd_budget(soft: u64) -> (usize, usize) {
    let soft = usize::try_from(soft).unwrap_or(usize::MAX);
    ((soft / 4).clamp(1, FD_CACHE_MAX), (soft / 8).clamp(1, READS_IN_FLIGHT_MAX))
}

const NIL: u32 = u32::MAX;

struct Slot {
    /// The cache key (empty once released).
    path: String,
    file: FileId,
    /// Reads in flight on this handle; it is never closed while above 0.
    pins: u32,
    /// Still cached under `path`. A handle invalidated (or opened while
    /// its path was invalidated) is closed when its last read ends.
    live: bool,
    /// Asked for since `FdCache::was_used` last looked.
    used: bool,
    prev: u32,
    next: u32,
}

/// Opens of one path in flight: an invalidation meanwhile means the
/// handle they return may be of the old file, so it is used once, not
/// cached.
#[derive(Default)]
struct Opening {
    count: u32,
    stale: bool,
}

/// Counters since the last [`FdCache::take_counts`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct FdCounts {
    /// Reads served by a cached handle.
    pub hits: u64,
    /// Reads that had to open their file.
    pub misses: u64,
    /// Idle handles closed to stay under the bound.
    pub evicted: u64,
    /// Handles dropped because their path was removed or replaced.
    pub invalidated: u64,
    /// Opens that failed with `EMFILE`/`ENFILE` (retried).
    pub fd_limit: u64,
}

/// Open read-only handles by path, least recently used closed first.
pub(crate) struct FdCache {
    max: usize,
    slots: Vec<Slot>,
    free: Vec<u32>,
    by_path: FastMap<String, u32>,
    by_file: FastMap<FileId, u32>,
    opening: FastMap<String, Opening>,
    /// Handles with no read in flight, newest at `head`. Only these are
    /// evicted, so eviction never closes a file a read still uses.
    head: u32,
    tail: u32,
    idle: usize,
    counts: FdCounts,
}

impl FdCache {
    /// An empty cache keeping at most `max` handles; 0 caches nothing
    /// (every read opens and closes its file, as before the cache).
    pub fn new(max: usize) -> Self {
        Self {
            max,
            slots: Vec::new(),
            free: Vec::new(),
            by_path: FastMap::default(),
            by_file: FastMap::default(),
            opening: FastMap::default(),
            head: NIL,
            tail: NIL,
            idle: 0,
            counts: FdCounts::default(),
        }
    }

    /// Descriptors this cache holds open (cached, and invalidated ones
    /// still used by a read).
    pub fn open_fds(&self) -> usize {
        self.by_file.len()
    }

    /// Handles with a read in flight.
    pub fn pinned(&self) -> usize {
        self.by_file.len() - self.idle
    }

    /// Counters since the last call, then reset.
    pub fn take_counts(&mut self) -> FdCounts {
        std::mem::take(&mut self.counts)
    }

    /// The cached handle of `path`, pinned for one read (release it with
    /// [`FdCache::unpin`]); `None` (a miss) if the caller must open it.
    pub fn get(&mut self, path: &str) -> Option<FileId> {
        match self.by_path.get(path) {
            Some(&i) => {
                self.counts.hits += 1;
                self.pin_slot(i);
                let s = &mut self.slots[i as usize];
                s.used = true;
                Some(s.file)
            }
            None => {
                self.counts.misses += 1;
                None
            }
        }
    }

    /// True if the cached handle of `path` was asked for since the last call.
    pub fn was_used(&mut self, path: &str) -> bool {
        let slot = self.by_path.get(path).and_then(|&i| self.slots.get_mut(i as usize));
        slot.is_some_and(|s| std::mem::take(&mut s.used))
    }

    /// Pin a handle [`FdCache::opened`] or [`FdCache::get`] returned once
    /// more (another read of the same open).
    pub fn pin(&mut self, file: FileId) {
        if let Some(&i) = self.by_file.get(&file) {
            self.pin_slot(i);
        }
    }

    /// An open of `path` is being sent.
    pub fn begin_open(&mut self, path: &str) {
        match self.opening.get_mut(path) {
            Some(o) => o.count += 1,
            None => {
                self.opening.insert(path.to_string(), Opening { count: 1, stale: false });
            }
        }
    }

    /// An open of `path` ended without a handle (failed or abandoned).
    pub fn open_ended(&mut self, path: &str) {
        self.end_open(path);
    }

    /// An open of `path` returned `file`. Returns the handle to read,
    /// pinned once. `fresh` (a fetched copy) replaces a cached handle;
    /// otherwise a handle already cached is used and `file` closed (one
    /// descriptor per path). A path invalidated while it was opening gets
    /// `file` once, uncached.
    pub fn opened(&mut self, path: &str, file: FileId, fresh: bool, out: &mut Vec<Output>) -> FileId {
        let stale = self.end_open(path);
        if stale || self.max == 0 {
            let i = self.alloc(String::new(), file, false);
            self.slots[i as usize].pins = 1;
            return file;
        }
        if let Some(&i) = self.by_path.get(path) {
            if !fresh {
                out.push(Output::CloseFile { file });
                self.pin_slot(i);
                return self.slots[i as usize].file;
            }
            self.invalidate(path, out);
        }
        let i = self.alloc(path.to_string(), file, true);
        self.slots[i as usize].pins = 1;
        self.by_path.insert(path.to_string(), i);
        self.evict(out);
        file
    }

    /// A read on `file` ended: an idle cached handle becomes the newest;
    /// an uncached one is closed with its last read.
    pub fn unpin(&mut self, file: FileId, out: &mut Vec<Output>) {
        let Some(&i) = self.by_file.get(&file) else {
            // Never ours (cannot happen): never leak it.
            out.push(Output::CloseFile { file });
            return;
        };
        let s = &mut self.slots[i as usize];
        s.pins = s.pins.saturating_sub(1);
        if s.pins > 0 {
            return;
        }
        if s.live {
            self.push_front(i);
            self.evict(out);
        } else {
            self.release(i, out);
        }
    }

    /// `path` was removed, replaced or is being rewritten: drop its handle
    /// (closed now, or with its last read), and keep any open in flight
    /// from caching an old file.
    pub fn invalidate(&mut self, path: &str, out: &mut Vec<Output>) {
        if let Some(o) = self.opening.get_mut(path) {
            o.stale = true;
        }
        let Some(i) = self.by_path.remove(path) else { return };
        self.counts.invalidated += 1;
        let s = &mut self.slots[i as usize];
        s.live = false;
        s.path = String::new();
        if s.pins == 0 {
            self.unlink(i);
            self.release(i, out);
        }
    }

    /// Drop every cached handle (closed now, or with its last read): the
    /// helper may have replaced files without a notice reaching us. Walks
    /// the slots in order (deterministic), once per helper connection.
    pub fn forget_all(&mut self, out: &mut Vec<Output>) {
        for i in 0..self.slots.len() {
            if !self.slots[i].live {
                continue;
            }
            let i = i as u32;
            let path = std::mem::take(&mut self.slots[i as usize].path);
            self.by_path.remove(&path);
            self.slots[i as usize].live = false;
            self.counts.invalidated += 1;
            if self.slots[i as usize].pins == 0 {
                self.unlink(i);
                self.release(i, out);
            }
        }
        // Opens in flight of paths not cached yet may also return old files.
        for o in self.opening.values_mut() {
            o.stale = true;
        }
    }

    /// An open failed with `EMFILE`/`ENFILE`: count it and close a quarter
    /// of the idle handles (at least one) so the retry can succeed.
    pub fn shed(&mut self, out: &mut Vec<Output>) {
        self.counts.fd_limit += 1;
        let n = (self.idle / 4).max(1);
        for _ in 0..n {
            if !self.evict_one(out) {
                break;
            }
        }
    }

    // ----- internals ----------------------------------------------------

    /// Ends one open of `path`; true if the path was invalidated meanwhile.
    fn end_open(&mut self, path: &str) -> bool {
        let Some(o) = self.opening.get_mut(path) else { return false };
        let stale = o.stale;
        o.count = o.count.saturating_sub(1);
        if o.count == 0 {
            self.opening.remove(path);
        }
        stale
    }

    fn alloc(&mut self, path: String, file: FileId, live: bool) -> u32 {
        let slot = Slot { path, file, pins: 0, live, used: false, prev: NIL, next: NIL };
        let i = match self.free.pop() {
            Some(i) => {
                self.slots[i as usize] = slot;
                i
            }
            None => {
                // At most FD_CACHE_MAX plus the pinned handles of the
                // bounded reads in flight: far below u32::MAX.
                let i = u32::try_from(self.slots.len()).unwrap_or(NIL - 1);
                self.slots.push(slot);
                i
            }
        };
        self.by_file.insert(file, i);
        i
    }

    fn release(&mut self, i: u32, out: &mut Vec<Output>) {
        let s = &mut self.slots[i as usize];
        s.live = false;
        out.push(Output::CloseFile { file: s.file });
        s.path = String::new();
        let file = s.file;
        self.by_file.remove(&file);
        self.free.push(i);
    }

    fn pin_slot(&mut self, i: u32) {
        if self.slots[i as usize].pins == 0 && self.slots[i as usize].live {
            self.unlink(i);
        }
        self.slots[i as usize].pins += 1;
    }

    fn evict(&mut self, out: &mut Vec<Output>) {
        while self.by_file.len() > self.max {
            if !self.evict_one(out) {
                break;
            }
        }
    }

    /// Close the least recently used idle handle; false if none is idle.
    fn evict_one(&mut self, out: &mut Vec<Output>) -> bool {
        let i = self.tail;
        if i == NIL {
            return false;
        }
        self.unlink(i);
        let path = std::mem::take(&mut self.slots[i as usize].path);
        self.by_path.remove(&path);
        self.slots[i as usize].live = false;
        self.release(i, out);
        self.counts.evicted += 1;
        true
    }

    /// Put an idle handle at the head of the idle list.
    fn push_front(&mut self, i: u32) {
        let old = self.head;
        {
            let s = &mut self.slots[i as usize];
            s.prev = NIL;
            s.next = old;
        }
        if old != NIL {
            self.slots[old as usize].prev = i;
        } else {
            self.tail = i;
        }
        self.head = i;
        self.idle += 1;
    }

    /// Take a handle off the idle list (it must be on it).
    fn unlink(&mut self, i: u32) {
        let (prev, next) = {
            let s = &self.slots[i as usize];
            (s.prev, s.next)
        };
        if prev != NIL {
            self.slots[prev as usize].next = next;
        } else {
            self.head = next;
        }
        if next != NIL {
            self.slots[next as usize].prev = prev;
        } else {
            self.tail = prev;
        }
        let s = &mut self.slots[i as usize];
        s.prev = NIL;
        s.next = NIL;
        self.idle = self.idle.saturating_sub(1);
    }
}

/// Which read queue of a leader a waiting job is in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Lane {
    /// Client queries and cache fills.
    Prepares,
    /// Write prepares and inbound deliveries: served before queries and
    /// spill reads.
    Writes,
    /// Outbox spill reads.
    Spill,
    /// A RAM cache's units read back (`Unit::EVICT`).
    Units,
    /// Feed reads (`CoreRequest::ReadFeed`).
    Feed,
}

/// Most smaller jobs that may go ahead of a waiting job too big for the
/// free reads: enough to use the reads it leaves idle, few enough
/// that it still starts soon.
const HOL_PASS_MAX: u8 = 8;

/// Counters of [`ReadSlots`] since the last take.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct SlotCounts {
    /// Jobs that waited for reads to come free.
    pub queued: u64,
    /// New jobs refused at once: the queue was full, or its oldest new job
    /// had waited `READ_QUEUE_WAIT_MS` (the engine is past its capacity).
    pub refused: u64,
    /// New jobs dropped unread after waiting `READ_QUEUE_WAIT_MS`.
    pub expired: u64,
    /// Disk reads of the jobs accepted.
    pub reads: u64,
    /// Those of block files.
    pub block_reads: u64,
}

/// A job waiting for reads to come free.
#[derive(Clone, Copy, Debug)]
struct SlotWaiter {
    group: GroupId,
    lane: Lane,
    /// Reads it will have in flight.
    units: usize,
    /// When it was queued.
    at: Mono,
    /// Smaller jobs that went ahead of it (at most `HOL_PASS_MAX`).
    passed: u8,
}

/// A bound on disk reads in flight per engine (each job counts its reads,
/// so a round's service time stays short whatever the jobs' sizes), with
/// FIFOs of the groups whose jobs wait (one entry per waiting job). A job
/// with more reads than the bound runs alone.
///
/// Later rounds of admitted requests wait in their own FIFO, served before
/// new jobs, and take free reads ahead of new jobs: an admitted request
/// finishes before new ones start. New jobs of writes and deliveries
/// (`Lane::Writes`) wait in a FIFO served before the other new jobs
///. A new job waits at most `READ_QUEUE_WAIT_MS` (dropped unread
/// after that), and none is queued while the oldest new job of its FIFO
/// has waited that long. A job too big for the free reads lets at most
/// `HOL_PASS_MAX` smaller ones behind it go first.
pub(crate) struct ReadSlots {
    max: usize,
    queue_max: usize,
    in_flight: usize,
    /// Jobs waiting (exact; entries of jobs cancelled meanwhile stay in
    /// the FIFOs and are skipped when they come up).
    queued: usize,
    /// Later rounds of admitted requests.
    later: VecDeque<SlotWaiter>,
    /// New jobs of writes and deliveries.
    writes: VecDeque<SlotWaiter>,
    /// Other new jobs.
    fresh: VecDeque<SlotWaiter>,
    counts: SlotCounts,
}

impl ReadSlots {
    /// At most `max` reads in flight and `queue_max` jobs waiting.
    pub fn new(max: usize, queue_max: usize) -> Self {
        Self {
            max: max.max(1),
            queue_max,
            in_flight: 0,
            queued: 0,
            later: VecDeque::new(),
            writes: VecDeque::new(),
            fresh: VecDeque::new(),
            counts: SlotCounts::default(),
        }
    }

    /// Reads in flight.
    pub fn in_flight(&self) -> usize {
        self.in_flight
    }

    /// Jobs waiting for reads to come free.
    pub fn queued(&self) -> usize {
        self.queued
    }

    /// A job of `reads` disk reads, `blocks` of them in block files, was
    /// accepted (started or queued).
    pub fn note_reads(&mut self, reads: usize, blocks: usize) {
        self.counts.reads = self.counts.reads.saturating_add(reads as u64);
        self.counts.block_reads = self.counts.block_reads.saturating_add(blocks as u64);
    }

    /// Counters since the last call, then reset.
    pub fn take_counts(&mut self) -> SlotCounts {
        std::mem::take(&mut self.counts)
    }

    /// True if `units` more reads fit now (anything fits an idle engine).
    fn fits(&self, units: usize) -> bool {
        self.in_flight == 0 || self.in_flight.saturating_add(units) <= self.max
    }

    fn full(&self) -> bool {
        self.later.len().saturating_add(self.writes.len()).saturating_add(self.fresh.len()) >= self.queue_max
    }

    /// True if a new job of `units` reads would start now (`take`):
    /// optional work (cache fills, top repairs) runs only then and is
    /// dropped otherwise, never queued ahead of clients.
    pub fn free_now(&self, units: usize) -> bool {
        self.queued == 0 && self.fits(units)
    }

    /// Take `units` reads for a new job: only if they fit and no job waits
    /// (waiting jobs go first).
    pub fn take(&mut self, units: usize) -> bool {
        if self.queued == 0 && self.fits(units) {
            self.in_flight += units;
            true
        } else {
            false
        }
    }

    /// Take `units` reads for a later round of an admitted request: ahead
    /// of waiting jobs, if they fit.
    pub fn take_later(&mut self, units: usize) -> bool {
        if self.fits(units) {
            self.in_flight += units;
            true
        } else {
            false
        }
    }

    /// Take `units` reads whether they fit or not: admitted work that must
    /// not wait behind a full queue (a RAM cache's apply gate; reads whose
    /// download came, bounded by `Downloads`).
    pub fn force(&mut self, units: usize) {
        self.in_flight += units;
    }

    /// Queue a new job of `group`'s `lane` at `now`. False (refuse it) if
    /// the queue is full, or if its oldest new job has waited
    /// `READ_QUEUE_WAIT_MS`: the engine is past its read capacity, and the
    /// job would only be dropped unread later.
    pub fn enqueue(&mut self, group: GroupId, lane: Lane, units: usize, now: Mono) -> bool {
        let full = self.full();
        let queue = if lane == Lane::Writes { &mut self.writes } else { &mut self.fresh };
        let stale = queue.front().is_some_and(|w| now >= w.at.plus_ms(READ_QUEUE_WAIT_MS));
        if full || stale {
            self.counts.refused += 1;
            return false;
        }
        queue.push_back(SlotWaiter { group, lane, units, at: now, passed: 0 });
        self.queued += 1;
        self.counts.queued += 1;
        true
    }

    /// Queue a later round of an admitted request (served before new
    /// jobs); false (refuse it) only if the queue is full.
    pub fn enqueue_later(&mut self, group: GroupId, lane: Lane, units: usize, now: Mono) -> bool {
        if self.full() {
            self.counts.refused += 1;
            return false;
        }
        self.later.push_back(SlotWaiter { group, lane, units, at: now, passed: 0 });
        self.queued += 1;
        self.counts.queued += 1;
        true
    }

    /// The next waiting entry (later rounds first, then writes, then the
    /// rest), if its reads fit now. The leader then starts its next job of
    /// that lane ([`ReadSlots::dequeued`]), drops it unread if it waited
    /// too long ([`ReadSlots::expired`]), or does nothing if it has none
    /// any more.
    ///
    /// If the first entry does not fit, one of the next `HOL_PASS_MAX`
    /// entries of its FIFO that fits goes first, at most `HOL_PASS_MAX`
    /// times per first entry. Only an entry that is its leader's first of
    /// its lane in the FIFO may: a leader starts its jobs of a lane in
    /// order. O(`HOL_PASS_MAX`²) at most.
    pub fn next_waiter(&mut self) -> Option<(GroupId, Lane)> {
        let (in_flight, max) = (self.in_flight, self.max);
        let fits = |units: usize| in_flight == 0 || in_flight.saturating_add(units) <= max;
        let queue = if !self.later.is_empty() {
            &mut self.later
        } else if !self.writes.is_empty() {
            &mut self.writes
        } else {
            &mut self.fresh
        };
        let first = *queue.front()?;
        if fits(first.units) {
            queue.pop_front();
            return Some((first.group, first.lane));
        }
        if first.passed >= HOL_PASS_MAX {
            return None;
        }
        let window = queue.len().min(usize::from(HOL_PASS_MAX) + 1);
        let i = (1..window).find(|&i| {
            let w = queue[i];
            fits(w.units) && !queue.range(..i).any(|e| e.group == w.group && e.lane == w.lane)
        })?;
        let w = queue.remove(i)?;
        if let Some(f) = queue.front_mut() {
            f.passed += 1;
        }
        Some((w.group, w.lane))
    }

    /// A waiting job starts: it takes `units` reads.
    pub fn dequeued(&mut self, units: usize) {
        self.queued = self.queued.saturating_sub(1);
        self.in_flight += units;
    }

    /// A waiting new job was dropped unread: it waited too long.
    pub fn expired(&mut self) {
        self.queued = self.queued.saturating_sub(1);
        self.counts.expired += 1;
    }

    /// Waiting jobs dropped (leadership lost).
    #[cfg(any(test, feature = "testkit"))]
    pub fn unqueued(&mut self, n: usize) {
        self.queued = self.queued.saturating_sub(n);
    }

    /// Waiting jobs of `group`'s `lane` dropped (leadership lost): remove
    /// their entries from the FIFOs so cancelled entries cannot stay at a
    /// queue's front and trip the `READ_QUEUE_WAIT_MS` check.
    pub fn cancel(&mut self, group: GroupId, lane: Lane, n: usize) {
        if n == 0 {
            return;
        }
        self.queued = self.queued.saturating_sub(n);
        let keep = |w: &SlotWaiter| !(w.group == group && w.lane == lane);
        self.later.retain(keep);
        let queue = if lane == Lane::Writes { &mut self.writes } else { &mut self.fresh };
        queue.retain(keep);
    }

    /// A job in flight with `units` reads ended (done, failed or cancelled).
    pub fn release(&mut self, units: usize) {
        self.in_flight = self.in_flight.saturating_sub(units);
    }
}

/// The engine's disk-read resources, handed to leaders through `Env`.
pub(crate) struct DiskReads {
    /// Open read handles.
    pub fds: FdCache,
    /// Read job slots.
    pub slots: ReadSlots,
    /// Index reads at immutable locations, kept (off until the node
    /// sets its budget).
    pub index: crate::cache::IndexCache,
    /// Files not on the local disk, coming from S3.
    pub downloads: Downloads,
    /// The damaged files named to the helper, and when.
    pub damaged: Vec<(String, Mono)>,
    /// The step that runs (`begin_step`): `bad_records` before it, and its
    /// request's reads.
    pub step: Option<(u64, Vec<FileRead>)>,
}

/// The helper is asked again after this long to heal a file that still reads
/// as damaged.
const DAMAGED_AGAIN_MS: u64 = 10_000;
/// Most files it is asked to heal in that time: each is read whole and may
/// be downloaded, and a disk that fails everywhere names all of them.
const DAMAGED_MAX: usize = 64;

impl DiskReads {
    /// Default bounds.
    pub fn new() -> Self {
        Self::with_bounds(FD_CACHE_MAX, READS_IN_FLIGHT_MAX)
    }

    /// At most `handles` cached handles, `reads` disk reads in flight and as
    /// many waiting for downloads.
    pub fn with_bounds(handles: usize, reads: usize) -> Self {
        Self {
            fds: FdCache::new(handles),
            slots: ReadSlots::new(reads, READ_QUEUE_MAX),
            index: crate::cache::IndexCache::default(),
            downloads: Downloads::new(reads),
            damaged: Vec::new(),
            step: None,
        }
    }

    /// A read of `path` found damage: the helper is to check it and put a
    /// good copy in its place. The read fails; its request is asked again.
    pub fn damaged(&mut self, path: &str, sink: &mut IoSink) {
        self.damaged.retain(|(_, at)| sink.now < at.plus_ms(DAMAGED_AGAIN_MS));
        if self.damaged.len() < DAMAGED_MAX && self.damaged.iter().all(|(p, _)| p != path) {
            self.damaged.push((path.to_string(), sink.now));
            sink.helper.push(FromEngine::Damaged { path: path.to_string() });
        }
    }

    /// A step of the state gets the bytes of `reads` now: the reads of its
    /// request so far, as a step may be the first to look at bytes an
    /// earlier one got.
    pub fn begin_step(&mut self, reads: Vec<FileRead>, sink: &mut IoSink) {
        self.end_step(sink);
        self.step = Some((bad_records(), reads));
    }

    /// The step has looked at its bytes. If it met a record that failed its
    /// check, one of its request's files is damaged. Returns the reads, for
    /// the request's next round.
    pub fn end_step(&mut self, sink: &mut IoSink) -> Vec<FileRead> {
        let Some((before, reads)) = self.step.take() else { return Vec::new() };
        if bad_records() != before {
            reads.iter().for_each(|r| self.damaged(&r.path, sink));
        }
        reads
    }

    /// Let go of the copies the helper is about to remove, once a second. The
    /// disk has the room of a removed file back only once nobody has it open, so
    /// its handle is closed too; one read since the last look stays for as long
    /// again, for whoever is reading the file.
    pub fn drop_old_copies(&mut self, now: Mono, out: &mut Vec<Output>) {
        while let Some((path, aged)) = self.downloads.next_old(now) {
            if aged && self.fds.was_used(&path) {
                self.downloads.keep_open(path, now);
            } else {
                self.fds.invalidate(&path, out);
            }
        }
    }

    /// `path` was removed, replaced or is being rewritten: drop its read
    /// handle (`FdCache::invalidate`), its downloaded copy and its kept
    /// index reads.
    pub fn invalidate(&mut self, path: &str, out: &mut Vec<Output>) {
        self.fds.invalidate(path, out);
        self.downloads.forget(path);
        self.index.forget(path);
    }
}

impl Default for DiskReads {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn closes(out: &[Output]) -> Vec<u64> {
        out.iter()
            .filter_map(|o| match o {
                Output::CloseFile { file } => Some(file.0),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_changed_file_loses_its_handle_and_its_kept_index_reads() {
        // A file replaced (e.g. a bad local copy by a download) must
        // not be served from the index cache either.
        let mut d = DiskReads { index: crate::cache::IndexCache::new(1 << 20), ..DiskReads::new() };
        let mut out = Vec::new();
        cached(&mut d.fds, "a", 1, &mut out);
        d.index.put("a", 0, 2, b"ab");
        d.index.put("b", 0, 2, b"cd");
        d.invalidate("a", &mut out);
        assert_eq!(d.fds.get("a"), None);
        assert!(d.index.get("a", 0, 2).is_none() && d.index.get("b", 0, 2).is_some());
    }

    /// Open `path` as `file` and end its read at once.
    fn cached(c: &mut FdCache, path: &str, file: u64, out: &mut Vec<Output>) {
        assert_eq!(c.get(path), None);
        c.begin_open(path);
        let f = c.opened(path, FileId(file), false, out);
        c.unpin(f, out);
    }

    #[test]
    fn a_second_read_hits_without_an_open() {
        let mut c = FdCache::new(4);
        let mut out = Vec::new();
        cached(&mut c, "warm/1/a.seg", 1, &mut out);
        assert!(out.is_empty(), "kept open");
        assert_eq!(c.get("warm/1/a.seg"), Some(FileId(1)));
        assert_eq!(c.pinned(), 1);
        c.unpin(FileId(1), &mut out);
        assert!(out.is_empty());
        let n = c.take_counts();
        assert_eq!((n.hits, n.misses), (1, 1));
        assert_eq!(c.open_fds(), 1);
    }

    #[test]
    fn the_least_recently_used_idle_handle_is_evicted() {
        let mut c = FdCache::new(2);
        let mut out = Vec::new();
        cached(&mut c, "a", 1, &mut out);
        cached(&mut c, "b", 2, &mut out);
        // Use "a": "b" is now the oldest.
        let a = c.get("a").expect("hit");
        c.unpin(a, &mut out);
        cached(&mut c, "c", 3, &mut out);
        assert_eq!(closes(&out), vec![2]);
        assert_eq!(c.open_fds(), 2);
        assert_eq!(c.take_counts().evicted, 1);
        assert!(c.get("b").is_none());
    }

    #[test]
    fn a_handle_in_use_is_never_evicted() {
        let mut c = FdCache::new(1);
        let mut out = Vec::new();
        c.begin_open("a");
        let a = c.opened("a", FileId(1), false, &mut out);
        c.begin_open("b");
        let b = c.opened("b", FileId(2), false, &mut out);
        assert!(out.is_empty(), "both pinned: over the bound until a read ends");
        c.unpin(a, &mut out);
        assert_eq!(closes(&out), vec![1]);
        c.unpin(b, &mut out);
        assert_eq!(closes(&out), vec![1], "b stays: back under the bound");
        assert_eq!(c.open_fds(), 1);
    }

    #[test]
    fn invalidation_closes_idle_handles_now_and_busy_ones_after_their_read() {
        let mut c = FdCache::new(4);
        let mut out = Vec::new();
        cached(&mut c, "a", 1, &mut out);
        cached(&mut c, "b", 2, &mut out);
        c.invalidate("a", &mut out);
        assert_eq!(closes(&out), vec![1]);
        assert!(c.get("a").is_none(), "removed: opened again");
        let b = c.get("b").expect("hit");
        c.invalidate("b", &mut out);
        assert_eq!(closes(&out), vec![1], "b still read");
        c.unpin(b, &mut out);
        assert_eq!(closes(&out), vec![1, 2]);
        assert_eq!(c.open_fds(), 0);
        assert_eq!(c.take_counts().invalidated, 2);
    }

    #[test]
    fn an_open_overtaken_by_a_replace_is_used_once_not_cached() {
        let mut c = FdCache::new(4);
        let mut out = Vec::new();
        c.begin_open("a");
        // The writer rewrites "a" while the open is in flight.
        c.invalidate("a", &mut out);
        let f = c.opened("a", FileId(7), false, &mut out);
        assert_eq!(f, FileId(7));
        assert!(out.is_empty());
        c.unpin(f, &mut out);
        assert_eq!(closes(&out), vec![7]);
        assert!(c.get("a").is_none());
    }

    #[test]
    fn a_second_open_of_a_cached_path_is_closed_and_a_fetched_copy_replaces() {
        let mut c = FdCache::new(4);
        let mut out = Vec::new();
        cached(&mut c, "a", 1, &mut out);
        c.begin_open("a");
        assert_eq!(c.opened("a", FileId(2), false, &mut out), FileId(1));
        assert_eq!(closes(&out), vec![2]);
        c.unpin(FileId(1), &mut out);
        c.begin_open("a");
        assert_eq!(c.opened("a", FileId(3), true, &mut out), FileId(3));
        assert_eq!(closes(&out), vec![2, 1], "the old handle went");
        c.unpin(FileId(3), &mut out);
        assert_eq!(c.get("a"), Some(FileId(3)));
    }

    #[test]
    fn shedding_closes_idle_handles() {
        let mut c = FdCache::new(16);
        let mut out = Vec::new();
        for i in 0..8 {
            cached(&mut c, &format!("p{i}"), i, &mut out);
        }
        c.shed(&mut out);
        assert_eq!(closes(&out), vec![0, 1], "a quarter, oldest first");
        assert_eq!(c.take_counts().fd_limit, 1);
    }

    #[test]
    fn forgetting_all_closes_idle_handles_and_busy_ones_after_their_read() {
        let mut c = FdCache::new(8);
        let mut out = Vec::new();
        cached(&mut c, "a", 1, &mut out);
        cached(&mut c, "b", 2, &mut out);
        let b = c.get("b").expect("hit");
        c.begin_open("x");
        c.forget_all(&mut out);
        assert_eq!(closes(&out), vec![1]);
        assert_eq!(c.get("a"), None);
        c.unpin(b, &mut out);
        assert_eq!(closes(&out), vec![1, 2]);
        // The open in flight returns a handle used once, not cached.
        let x = c.opened("x", FileId(3), false, &mut out);
        c.unpin(x, &mut out);
        assert_eq!(closes(&out), vec![1, 2, 3]);
        assert_eq!(c.open_fds(), 0);
    }

    #[test]
    fn a_zero_bound_caches_nothing() {
        let mut c = FdCache::new(0);
        let mut out = Vec::new();
        c.begin_open("a");
        let f = c.opened("a", FileId(1), false, &mut out);
        c.unpin(f, &mut out);
        assert_eq!(closes(&out), vec![1]);
        assert_eq!((c.get("a"), c.open_fds()), (None, 0));
    }

    #[test]
    fn budget_follows_the_descriptor_limit() {
        assert_eq!(fd_budget(1 << 20), (FD_CACHE_MAX, READS_IN_FLIGHT_MAX));
        assert_eq!(fd_budget(1_024), (256, 128));
        assert_eq!(fd_budget(0), (1, 1));
    }

    #[test]
    fn slots_bound_reads_and_queue_in_order() {
        let t0 = Mono(0);
        let mut s = ReadSlots::new(4, 2);
        assert!(s.take(3));
        assert!(!s.take(2), "5 reads do not fit in 4");
        assert!(s.take(1));
        assert!(s.enqueue(GroupId(1), Lane::Prepares, 2, t0));
        assert!(s.enqueue(GroupId(2), Lane::Spill, 2, t0));
        assert!(!s.enqueue(GroupId(3), Lane::Prepares, 1, t0), "queue full: refused");
        assert_eq!(s.next_waiter(), None, "no free reads");
        s.release(1);
        assert!(!s.take(1), "a waiting job goes first");
        assert_eq!(s.next_waiter(), None, "2 reads do not fit in 1");
        s.release(3);
        assert_eq!(s.next_waiter(), Some((GroupId(1), Lane::Prepares)));
        s.dequeued(2);
        assert_eq!((s.in_flight(), s.queued()), (2, 1));
        s.release(2);
        s.unqueued(1);
        assert_eq!(s.next_waiter(), Some((GroupId(2), Lane::Spill)), "stale entry, skipped by its leader");
        assert_eq!(s.queued(), 0);
        assert!(s.take(9), "a job larger than the bound runs alone");
        assert!(!s.take(1));
        s.release(9);
        s.note_reads(3, 1);
        s.note_reads(2, 0);
        let n = s.take_counts();
        assert_eq!((n.queued, n.refused), (2, 1));
        assert_eq!((n.reads, n.block_reads), (5, 1));
    }

    #[test]
    fn optional_work_starts_only_on_free_reads_with_nobody_waiting() {
        let mut s = ReadSlots::new(4, 8);
        assert!(s.free_now(4));
        assert!(s.take(3));
        assert!(s.free_now(1));
        assert!(!s.free_now(2), "does not fit");
        assert!(s.enqueue(GroupId(1), Lane::Prepares, 1, Mono(0)));
        assert!(!s.free_now(1), "a client waits: optional work stays out");
        s.dequeued(1);
        s.release(4);
        assert!(s.free_now(9), "a large job alone, as `take`");
    }

    #[test]
    fn later_rounds_go_first_and_a_stale_queue_refuses_new_jobs() {
        let t0 = Mono(0);
        let mut s = ReadSlots::new(4, 8);
        assert!(s.take(4));
        assert!(s.enqueue(GroupId(1), Lane::Prepares, 1, t0));
        s.release(2);
        assert!(!s.take(2), "new jobs wait behind the queue");
        assert!(s.take_later(2), "a later round takes the free reads");
        assert!(!s.take_later(1), "but never past the bound");
        assert!(s.enqueue_later(GroupId(2), Lane::Spill, 1, t0));
        s.release(1);
        assert_eq!(s.next_waiter(), Some((GroupId(2), Lane::Spill)), "the later round first");
        s.dequeued(1);
        // The oldest new job has waited the bound: new jobs are refused at
        // once (the engine is past capacity), later rounds still queue.
        let late = t0.plus_ms(READ_QUEUE_WAIT_MS);
        assert!(!s.enqueue(GroupId(3), Lane::Prepares, 1, late));
        assert!(s.enqueue_later(GroupId(3), Lane::Prepares, 1, late));
        s.release(4);
        assert_eq!(s.next_waiter(), Some((GroupId(3), Lane::Prepares)));
        s.dequeued(1);
        assert_eq!(s.next_waiter(), Some((GroupId(1), Lane::Prepares)), "then new jobs");
        s.expired();
        assert_eq!(s.queued(), 0);
        let n = s.take_counts();
        assert_eq!((n.queued, n.refused, n.expired), (3, 1, 1));
    }

    /// Writes and deliveries waited behind every query queued before
    /// them.
    #[test]
    fn writes_go_before_queries() {
        let t0 = Mono(0);
        let mut s = ReadSlots::new(1, 8);
        assert!(s.take(1));
        assert!(s.enqueue(GroupId(1), Lane::Prepares, 1, t0));
        assert!(s.enqueue(GroupId(2), Lane::Spill, 1, t0));
        assert!(s.enqueue(GroupId(3), Lane::Writes, 1, t0));
        assert!(s.enqueue_later(GroupId(4), Lane::Prepares, 1, t0));
        s.release(1);
        assert_eq!(s.next_waiter(), Some((GroupId(4), Lane::Prepares)), "later rounds first");
        assert_eq!(s.next_waiter(), Some((GroupId(3), Lane::Writes)), "then writes");
        assert_eq!(s.next_waiter(), Some((GroupId(1), Lane::Prepares)));
        assert_eq!(s.next_waiter(), Some((GroupId(2), Lane::Spill)));
        // A stale query FIFO refuses queries, not writes.
        assert!(s.enqueue(GroupId(1), Lane::Prepares, 1, t0));
        let late = t0.plus_ms(READ_QUEUE_WAIT_MS);
        assert!(!s.enqueue(GroupId(1), Lane::Prepares, 1, late));
        assert!(s.enqueue(GroupId(1), Lane::Writes, 1, late));
    }

    #[test]
    fn small_jobs_pass_a_big_one_a_bounded_number_of_times() {
        let t0 = Mono(0);
        let mut s = ReadSlots::new(4, 32);
        assert!(s.take(3));
        assert!(s.enqueue(GroupId(1), Lane::Prepares, 4, t0));
        // Group 2's second job may not pass its first (started in order).
        assert!(s.enqueue(GroupId(2), Lane::Prepares, 2, t0));
        assert!(s.enqueue(GroupId(2), Lane::Prepares, 1, t0));
        for g in 3..=12 {
            assert!(s.enqueue(GroupId(g), Lane::Prepares, 1, t0));
        }
        let mut passed = Vec::new();
        while let Some((g, _)) = s.next_waiter() {
            passed.push(g.0);
            s.dequeued(1);
            s.release(1);
        }
        assert_eq!(passed, vec![3, 4, 5, 6, 7, 8, 9, 10], "eight pass, then the big one waits");
        s.release(3);
        assert_eq!(s.next_waiter(), Some((GroupId(1), Lane::Prepares)));
    }

    #[test]
    fn cancel_zero_does_not_wipe_other_waiters_of_the_same_group() {
        let mut s = ReadSlots::new(1, 8);
        assert!(s.take(1));
        assert!(s.enqueue(GroupId(1), Lane::Prepares, 1, Mono(0)));
        assert_eq!(s.queued(), 1);
        // A stale copy with 0 waiting jobs abandoning must not delete the new
        // copy's queued waiter for the same (group, lane) or leave `queued`
        // permanently inflated.
        s.cancel(GroupId(1), Lane::Prepares, 0);
        assert_eq!(s.queued(), 1);
        s.release(1);
        assert_eq!(s.next_waiter(), Some((GroupId(1), Lane::Prepares)));
        s.dequeued(1);
        s.release(1);
        assert_eq!(s.queued(), 0);
        assert!(s.free_now(1));
    }
}
