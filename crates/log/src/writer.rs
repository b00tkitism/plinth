//! The write path: records into the open segment's buffer, and one
//! sequential queue of file steps (write, sync, open, sync dir, remove).
//!
//! Why one queue: ordering is the whole safety argument. A segment is synced
//! before the next one gets data, so a torn write can only be in the last
//! segment; a compaction or snapshot record is synced before any file it
//! makes obsolete is removed; a new file's directory entry is synced before
//! anything in it is reported durable. Group commit falls out of it: while
//! one step runs, new records collect in the buffer and go out in the next
//! write, behind a single fdatasync.
//!
//! One exception (safe mode only): while a sync of the open segment
//! runs, the next batch is written to that segment beside it. Its own sync
//! and `Persisted` are queued, and no other step starts until that write
//! completes, so a batch is still reported only after a sync issued after
//! its write.

use crate::ram::entry_bytes;
use crate::record::{self, Record, ENTRIES_RECORD_TARGET};
use crate::state::Location;
use crate::{LogEvent, Phase, RaftLog};
use plinth_core::io::{FileId, IoError, Output};
use raft::eraftpb::{Entry, HardState, Snapshot};

/// Zero-fill writes of a torn-tail repair are issued in pieces this big.
pub(crate) const ZERO_CHUNK: u64 = 1 << 20;

/// Bytes a new write buffer starts with, and the room left beside an
/// entries record: enough for the small records (hard state, applied floor,
/// conf) one flush usually carries.
pub(crate) const BUFFER_SLACK: usize = 256;

/// Smallest write buffer taken from the pool (its smallest size before it
/// also held send buffers).
const BUFFER_MIN_BYTES: usize = 1 << 10;

/// Records without a persist number (commit index, applied floor, conf,
/// marker) wait in the buffer for the next real write, up to this age ...
pub(crate) const UNNUMBERED_HOLD_MS: u64 = 50;
/// ... or this many buffered bytes.
pub(crate) const UNNUMBERED_HOLD_BYTES: usize = 4 << 10;
/// `EMFILE`: this process has no descriptor left.
const EMFILE: i32 = 24;
/// `ENFILE`: the system has no file left.
const ENFILE: i32 = 23;
/// Ticks a file or directory open is retried for want of descriptors before
/// the log gives up (fatal, as any failed open).
pub(crate) const OPEN_FD_RETRIES_MAX: u32 = 40;

/// True for a transient descriptor shortage (`EMFILE` or `ENFILE`).
pub(crate) fn is_fd_shortage(errno: i32) -> bool {
    errno == EMFILE || errno == ENFILE
}

/// How many of `entries` go into one record: up to and including the entry
/// that brings the record to `ENTRIES_RECORD_TARGET` (at least one).
fn chunk_len(entries: &[Entry]) -> usize {
    let mut bytes = 0;
    for (i, e) in entries.iter().enumerate() {
        bytes += entry_bytes(e);
        if bytes >= ENTRIES_RECORD_TARGET {
            return i + 1;
        }
    }
    entries.len()
}

/// Removal state of a segment that compaction or a snapshot made obsolete.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Doom {
    /// Live.
    None,
    /// Obsolete, but the record that makes it so is not yet behind a queued sync.
    AwaitSync,
    /// Safe to remove once no read uses it.
    Synced,
    /// Its `Remove` step is queued.
    Queued,
}

/// One segment file.
#[derive(Clone, Debug)]
pub(crate) struct Segment {
    /// First index at creation (the file name).
    pub name: u64,
    /// Open file, once known.
    pub file: Option<FileId>,
    /// Logical end, including buffered records.
    pub end: u64,
    /// End of the data whose write completed (disk reads stop here).
    pub written: u64,
    /// Disk reads in flight on this file.
    pub reads: u32,
    /// Removal state.
    pub doom: Doom,
    /// Token sequence of an `Allocate` in flight on this file. The file is
    /// not closed until it completes (the runtime may still be using it).
    pub allocating: Option<u64>,
}

impl Segment {
    /// A segment about to be created.
    pub fn new(name: u64) -> Self {
        Self { name, file: None, end: 0, written: 0, reads: 0, doom: Doom::None, allocating: None }
    }
}

/// A queued file step.
#[derive(Debug)]
pub(crate) enum Step {
    /// Create a new segment file.
    Open { seg: u64 },
    /// Make created/removed files in the log directory durable.
    SyncDir,
    /// Write records at an offset.
    Write { seg: u64, offset: u64, data: Vec<u8> },
    /// Overwrite a torn tail with zeros.
    Zero { seg: u64, offset: u64, len: u64 },
    /// Write the mark of a cut (`RaftLog::cut`) over damage. When `written` is
    /// `Some(end)`, advance `Segment::written` to `end` on completion.
    Mark { seg: u64, offset: u64, data: Vec<u8>, written: Option<u64> },
    /// fdatasync a segment.
    Sync { seg: u64 },
    /// Report `Persisted(n)`: every step before it has completed.
    Persisted(u64),
    /// Report `Recovered`: recovery's own steps (repair, sync) completed.
    Recovered,
    /// Close and delete a segment file.
    Remove { seg: u64 },
}

/// What the running step is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Doing {
    Open { seg: u64 },
    SyncDir,
    Write { seg: u64, end: u64 },
    Repair { seg: u64, written: Option<u64> },
    /// Everything written up to `to` is synced once it completes.
    Sync { seg: u64, to: u64 },
    Remove { seg: u64 },
}

/// The running step and its token sequence.
#[derive(Clone, Copy, Debug)]
pub(crate) struct InFlight {
    pub seq: u64,
    pub what: Doing,
}

impl RaftLog {
    /// Relative path of a segment file.
    pub(crate) fn seg_path(&self, name: u64) -> String {
        format!("{}/{:020}.log", self.dir, name)
    }

    pub(crate) fn segment_mut(&mut self, name: u64) -> Option<&mut Segment> {
        self.segments.iter_mut().find(|s| s.name == name)
    }

    fn file_of(&self, name: u64) -> Option<FileId> {
        self.segments.iter().find(|s| s.name == name).and_then(|s| s.file)
    }

    // ----- records ---------------------------------------------------------

    /// Append a record to the open segment (creating the first segment if
    /// there is none). Returns where it will be written.
    pub(crate) fn append(&mut self, rec: &Record) -> Location {
        self.append_with(|buf| record::write(buf, rec))
    }

    fn append_with(&mut self, write: impl FnOnce(&mut Vec<u8>)) -> Location {
        if self.segments.is_empty() {
            self.create_segment(self.state.last.saturating_add(1));
        }
        self.append_raw(write)
    }

    /// Make room for `more` bytes in the write buffer.
    ///
    /// Each flush hands the buffer to the runtime, which returns it to the
    /// shared pool once written; the next record takes one from there.
    /// Pooled buffers are powers of two, so growing moves the data into a
    /// bigger pooled buffer: a plain reallocation would make a size the pool
    /// refuses, and the buffer would be freed after its write.
    fn reserve_buffer(&mut self, more: usize) {
        let need = self.buffer.len() + more;
        if need <= self.buffer.capacity() {
            return;
        }
        let mut bigger = plinth_core::buf::take(need.max(BUFFER_MIN_BYTES));
        bigger.extend_from_slice(&self.buffer);
        plinth_core::buf::recycle(std::mem::replace(&mut self.buffer, bigger));
    }

    /// Append into the buffer of the last segment, which exists.
    fn append_raw(&mut self, write: impl FnOnce(&mut Vec<u8>)) -> Location {
        // Room for a small record (hard state, applied floor, conf): one
        // buffer of a useful size instead of a series of small regrowths.
        self.reserve_buffer(BUFFER_SLACK);
        if self.buffer.is_empty() {
            self.buffered_at = self.now;
        }
        let seg = self.segments.last().map_or(0, |s| s.name);
        let before = self.buffer.len();
        let offset = self.buffer_offset + before as u64;
        write(&mut self.buffer);
        let len = (self.buffer.len() - before) as u64;
        if let Some(s) = self.segments.last_mut() {
            s.end = offset + len;
        }
        Location { seg, offset, len }
    }

    /// Start segment `name` (= next index to append). The open segment is
    /// synced first so it is complete on disk before the new one has data.
    pub(crate) fn create_segment(&mut self, name: u64) {
        if !self.segments.is_empty() {
            self.push_sync();
            if let Some(n) = self.pending_number.take() {
                self.steps.push_back(Step::Persisted(n));
            }
        }
        self.steps.push_back(Step::Open { seg: name });
        self.steps.push_back(Step::SyncDir);
        self.segments.push(Segment::new(name));
        self.buffer_offset = 0;
        (self.synced, self.synced_noted) = (0, 0);
        self.segment_says_so = self.is_only_copy();
        for rec in &self.header(name) {
            self.append_raw(|buf| record::write(buf, rec));
        }
    }

    /// The first records of segment `name`: everything recovery needs if
    /// every older segment is gone. `Boot` comes last: with it in place the
    /// others are too (`Scan::whole`).
    pub(crate) fn header(&self, name: u64) -> Vec<Record> {
        let term = self.state.term_of(name.saturating_sub(1)).unwrap_or(self.state.prev_term);
        let mut header = vec![Record::Begin { index: name, term }];
        if self.is_only_copy() {
            header.push(Record::Synced(0));
        }
        header.push(Record::HardState(self.state.hard.clone()));
        if self.state.applied > 0 {
            header.push(Record::Applied(self.state.applied));
        }
        if let Some(m) = &self.state.marker {
            header.push(Record::Marker(m.clone()));
        }
        if let Some((below, marker)) = self.state.owed.clone() {
            header.push(Record::Owed { below, marker });
        }
        for (index, conf) in &self.state.confs {
            header.push(Record::Conf { index: *index, conf: conf.clone() });
        }
        header.push(Record::Boot { boot: self.state.boot, synced: self.state.synced });
        header
    }

    /// Persist entries from raft (consecutive; may overwrite a divergent tail).
    pub(crate) fn write_entries(&mut self, entries: Vec<Entry>) {
        let Some(start) = entries.first().map(|e| e.index) else { return };
        let consecutive = entries
            .iter()
            .enumerate()
            .all(|(i, e)| u64::try_from(i).ok().and_then(|i| start.checked_add(i)) == Some(e.index));
        if !consecutive {
            self.fail(format!("entries from {start} are not consecutive"));
            return;
        }
        if start < self.state.first || start > self.state.last.saturating_add(1) {
            self.fail(format!(
                "entries start at {start}, outside [{}, {}]",
                self.state.first,
                self.state.last.saturating_add(1)
            ));
            return;
        }
        // Split so no single record is much bigger than the target. Each
        // chunk is written from the vector raft handed over and then moved
        // into RAM: no per-chunk vector.
        let mut rest = entries.into_iter();
        while let Some(start) = rest.as_slice().first().map(|e| e.index) {
            if self.phase != Phase::Ready {
                return;
            }
            let count = chunk_len(rest.as_slice());
            self.maybe_roll(start);
            let chunk = &rest.as_slice()[..count];
            // Sized once: the record, plus room for the small records that
            // usually follow it before the buffer is flushed.
            self.reserve_buffer(record::entries_len(chunk) + BUFFER_SLACK);
            let loc = self.append_with(|buf| record::write_entries(buf, start, chunk));
            if let Err(e) = self.on_entries(start, &mut rest, count, loc) {
                self.fail(e);
                return;
            }
        }
    }

    /// Roll to a new segment before a plain append once the open one is
    /// full, or says that this is the only copy and it no longer is: with a
    /// segment that does not say so, no damage can hide that there are others.
    /// Only after it holds an entry at or above its own name, so the new name
    /// (`last + 1`) is strictly larger and file order stays log order.
    fn maybe_roll(&mut self, start: u64) {
        let Some(seg) = self.segments.last() else { return };
        let plain_append = start == self.state.last.saturating_add(1);
        let done = seg.end >= self.segment_bytes || (self.segment_says_so && !self.is_only_copy());
        let holds_entries = self.state.last >= seg.name;
        if plain_append && done && holds_entries {
            self.create_segment(start);
        }
    }

    pub(crate) fn write_hard_state(&mut self, hs: HardState) {
        // A term or vote is synced before its `Persisted` in every mode
        //: a node must never forget a vote it gave.
        // A commit-only change rides with the next sync.
        if hs.term != self.state.hard.term || hs.vote != self.state.hard.vote {
            self.need_sync = true;
        }
        self.append(&Record::HardState(hs.clone()));
        self.state.hard = hs;
    }

    /// Persist a snapshot received from the leader: the log restarts after
    /// its index, and every older segment becomes obsolete.
    pub(crate) fn write_snapshot(&mut self, snapshot: Snapshot) {
        let Some(meta) = snapshot.metadata else { return };
        if meta.index == 0 {
            return;
        }
        let conf = meta.conf_state.unwrap_or_default();
        let rec = Record::Snapshot { index: meta.index, term: meta.term, conf, data: snapshot.data };
        self.append(&rec);
        if let Record::Snapshot { index, term, conf, .. } = rec {
            self.on_snapshot(index, term, conf);
        }
        let n = self.segments.len();
        for s in self.segments.iter_mut().take(n.saturating_sub(1)) {
            if s.doom == Doom::None {
                s.doom = Doom::AwaitSync;
            }
        }
        self.need_sync = true;
    }

    /// Compact below `index` (clamped to what is committed and present).
    pub(crate) fn compact_to(&mut self, index: u64) {
        let index = index
            .min(self.state.last.saturating_add(1))
            .min(self.state.hard.commit.saturating_add(1));
        if index <= self.state.first {
            return;
        }
        let term = match self.state.term_of(index - 1) {
            Ok(t) => t,
            Err(e) => {
                self.fail(format!("compact to {index}: no term for {}: {e:?}", index - 1));
                return;
            }
        };
        self.append(&Record::Compact { index, term });
        self.on_compact(index, term);
        // The compaction record is buffered, so the next flush writes it
        // ahead of the sync that `need_sync` asks for.
        self.doom_below(self.state.first);
    }

    /// Mark every segment whose entries are all below `first` obsolete.
    /// Segment i holds only entries below the next segment's name. Returns
    /// true if any segment became obsolete.
    pub(crate) fn doom_below(&mut self, first: u64) -> bool {
        let names: Vec<u64> = self.segments.iter().map(|s| s.name).collect();
        let mut any = false;
        for (seg, next) in self.segments.iter_mut().zip(names.iter().skip(1)) {
            if *next <= first && seg.doom == Doom::None {
                seg.doom = Doom::AwaitSync;
                any = true;
            }
        }
        if any {
            self.need_sync = true;
        }
        any
    }

    // ----- the step queue ---------------------------------------------------

    /// Turn buffered records into a write step.
    fn flush_buffer(&mut self) {
        if self.buffer.is_empty() {
            return;
        }
        let Some(seg) = self.segments.last().map(|s| s.name) else { return };
        self.note_synced();
        let data = std::mem::take(&mut self.buffer);
        let offset = self.buffer_offset;
        self.buffer_offset += data.len() as u64;
        self.steps.push_back(Step::Write { seg, offset, data });
        self.queued_unsynced = true;
    }

    /// A group's only copy ends each write with how far the segment is
    /// synced. Damage in front of that has lost acknowledged entries, and
    /// nobody else has them; behind it, it is a write a power loss cut short
    /// (`end_segment`). Other groups need no such record: a member that may
    /// lack anything takes it from the leader.
    fn note_synced(&mut self) {
        if self.is_only_copy() && self.synced > self.synced_noted {
            self.synced_noted = self.synced;
            let synced = Record::Synced(self.synced);
            self.append_raw(|buf| record::write(buf, &synced));
        }
    }

    /// Queue a sync of everything written so far. Obsolete segments waiting
    /// for one become removable, since their obsoleting record is now ahead
    /// of a sync in the queue.
    pub(crate) fn push_sync(&mut self) {
        self.flush_buffer();
        if self.queued_unsynced {
            if let Some(seg) = self.segments.last().map(|s| s.name) {
                self.steps.push_back(Step::Sync { seg });
            }
            self.queued_unsynced = false;
        }
        for s in &mut self.segments {
            if s.doom == Doom::AwaitSync {
                s.doom = Doom::Synced;
            }
        }
    }

    /// True if buffered records should be written now. Records without a
    /// persist number promise durability only with the next `Persisted` or
    /// sync, so they wait to ride with the next real write instead of costing
    /// a write of their own. An idle log still writes them once they
    /// are `UNNUMBERED_HOLD_MS` old or the buffer is big, so a process crash
    /// loses little.
    fn flush_due(&self) -> bool {
        self.pending_number.is_some()
            || self.need_sync
            || self.buffer.len() >= UNNUMBERED_HOLD_BYTES
            || self.now.since(self.buffered_at) >= UNNUMBERED_HOLD_MS.saturating_mul(1_000_000)
    }

    /// With the queue empty: queue buffered records, the sync they need and
    /// the `Persisted` they earn. Returns true if anything was queued.
    fn materialize(&mut self) -> bool {
        let before = self.steps.len();
        if !self.buffer.is_empty() && self.flush_due() {
            self.flush_buffer();
        }
        // With no sync or persist due there is no voter decision.
        // `pump` already checked removals. Only `push_sync` below
        // can make more segments removable during this call.
        if self.pending_number.is_none() && !self.need_sync {
            return self.steps.len() > before;
        }
        if self.need_sync || ((self.sync_on_commit || self.is_alone()) && self.pending_number.is_some()) {
            self.need_sync = false;
            self.push_sync();
        }
        if let Some(n) = self.pending_number.take() {
            self.steps.push_back(Step::Persisted(n));
        }
        self.queue_removals();
        self.steps.len() > before
    }

    /// Queue removal of obsolete segments no read or allocation is using,
    /// the oldest first: a gap between two would be damage to a restart.
    fn queue_removals(&mut self) {
        // Both compaction and snapshots keep the last segment. Recovery
        // queues removal of an incomplete file separately.
        if self.segments.len() < 2 {
            return;
        }
        for s in &mut self.segments {
            #[cfg(test)]
            crate::tests::REMOVAL_CHECKS.set(crate::tests::REMOVAL_CHECKS.get() + 1);
            match s.doom {
                Doom::Queued => {}
                Doom::Synced if s.reads == 0 && s.allocating.is_none() => {
                    s.doom = Doom::Queued;
                    self.steps.push_back(Step::Remove { seg: s.name });
                }
                _ => return,
            }
        }
    }

    /// Start reads and steps that can start now.
    pub(crate) fn pump(&mut self, out: &mut Vec<Output>) {
        if self.phase != Phase::Ready {
            return;
        }
        // Do not start recovery reloads (or any reads) until all recovery
        // steps ahead of `Step::Recovered` have completed.
        if self.recovered || (self.in_flight.is_none() && matches!(self.steps.front(), Some(Step::Recovered))) {
            self.start_reads(out);
        }
        self.queue_removals();
        while self.phase == Phase::Ready && self.in_flight.is_none() && !self.open_wait {
            // Only a `Persisted` may pass a write running beside the queue:
            // every other step (its own sync first) waits for it.
            if self.behind.is_some() && !matches!(self.steps.front(), Some(Step::Persisted(_))) {
                break;
            }
            // Wait for any recovery reload into `RamTail` before reporting `Recovered`.
            if matches!(self.steps.front(), Some(Step::Recovered)) {
                self.start_reads(out);
                if self.phase != Phase::Ready || !self.reads.is_empty() || !self.waiting_reads.is_empty() {
                    break;
                }
            }
            match self.steps.pop_front() {
                Some(step) => self.start_step(step, out),
                None => {
                    if !self.materialize() {
                        break;
                    }
                }
            }
        }
        self.write_behind(out);
    }

    /// Safe mode: while a sync of the open segment runs, write the buffered
    /// batch beside it instead of after it. Its sync and `Persisted`
    /// are queued behind the running sync, and `pump` starts no other step
    /// until the write completes. Only a plain batch of the open segment, and
    /// only when nothing but `Persisted` is queued: anything that orders
    /// other steps (compaction, snapshot, roll, removal, a torn-tail repair
    /// that must be durable before appends) keeps the serial queue.
    fn write_behind(&mut self, out: &mut Vec<Output>) {
        let Some(InFlight { what: Doing::Sync { seg, .. }, .. }) = self.in_flight else { return };
        let plain = self.sync_on_commit
            && self.phase == Phase::Ready
            && self.behind.is_none()
            && self.pending_number.is_some()
            && !self.need_sync
            && !self.repair_unsynced
            && !self.buffer.is_empty()
            && self.steps.iter().all(|s| matches!(s, Step::Persisted(_)));
        if !plain {
            return;
        }
        let Some(file) = self.segments.last().filter(|s| s.name == seg).and_then(|s| s.file) else { return };
        self.note_synced();
        let data = std::mem::take(&mut self.buffer);
        let offset = self.buffer_offset;
        let end = offset + data.len() as u64;
        self.buffer_offset = end;
        let token = self.next_token();
        out.push(Output::Write { token, file, offset, data });
        self.behind = Some(InFlight { seq: token.seq, what: Doing::Write { seg, end } });
        self.steps.push_back(Step::Sync { seg });
        if let Some(n) = self.pending_number.take() {
            self.steps.push_back(Step::Persisted(n));
        }
    }

    fn start_step(&mut self, step: Step, out: &mut Vec<Output>) {
        let (seq, what) = match step {
            Step::Persisted(n) => {
                self.events.push(LogEvent::Persisted(n));
                return;
            }
            Step::Recovered => {
                self.recovered = true;
                self.events.push(LogEvent::Recovered);
                return;
            }
            Step::Open { seg } => {
                let token = self.next_token();
                out.push(Output::Open { token, path: self.seg_path(seg), create: true });
                (token.seq, Doing::Open { seg })
            }
            Step::SyncDir => {
                let token = self.next_token();
                out.push(Output::SyncDir { token, path: self.dir.clone() });
                (token.seq, Doing::SyncDir)
            }
            Step::Write { seg, offset, data } => {
                let Some(file) = self.file_of(seg) else {
                    self.fail(format!("write to segment {seg} that is not open"));
                    return;
                };
                let end = offset + data.len() as u64;
                let token = self.next_token();
                out.push(Output::Write { token, file, offset, data });
                (token.seq, Doing::Write { seg, end })
            }
            Step::Zero { seg, offset, len } => {
                let len = usize::try_from(len).unwrap_or(0);
                let mut data = plinth_core::buf::take(len);
                data.resize(len, 0);
                return self.start_step(Step::Mark { seg, offset, data, written: None }, out);
            }
            Step::Mark { seg, offset, data, written } => {
                let Some(file) = self.file_of(seg) else {
                    self.fail(format!("repair of segment {seg} that is not open"));
                    return;
                };
                let token = self.next_token();
                out.push(Output::Write { token, file, offset, data });
                (token.seq, Doing::Repair { seg, written })
            }
            Step::Sync { seg } => {
                let Some(file) = self.file_of(seg) else {
                    self.fail(format!("sync of segment {seg} that is not open"));
                    return;
                };
                let token = self.next_token();
                out.push(Output::Sync { token, file });
                let to = self.segment_mut(seg).map_or(0, |s| s.written);
                (token.seq, Doing::Sync { seg, to })
            }
            Step::Remove { seg } => {
                if let Some(file) = self.file_of(seg) {
                    out.push(Output::CloseFile { file });
                }
                let token = self.next_token();
                out.push(Output::Remove { token, path: self.seg_path(seg) });
                (token.seq, Doing::Remove { seg })
            }
        };
        self.in_flight = Some(InFlight { seq, what });
    }

    /// The running step, if `seq` is its token.
    fn take_in_flight(&mut self, seq: u64) -> Option<Doing> {
        match self.in_flight {
            Some(f) if f.seq == seq => {
                self.in_flight = None;
                Some(f.what)
            }
            _ => None,
        }
    }

    pub(crate) fn step_opened(&mut self, seq: u64, result: Result<(FileId, u64), IoError>, out: &mut Vec<Output>) {
        let Some(what) = self.take_in_flight(seq) else { return };
        let Doing::Open { seg } = what else {
            self.fail(format!("open completion for {what:?}"));
            return;
        };
        match result {
            // A fresh name must not exist: stale bytes past our writes
            // would be read back as records after a crash.
            Ok((_, len)) if len != 0 => self.fail(format!("new segment {seg} already has {len} bytes")),
            Ok((file, _)) => {
                self.open_retries = 0;
                if self.segment_mut(seg).is_none() {
                    self.fail(format!("opened unknown segment {seg}"));
                    return;
                }
                // Reserve the whole segment so appends don't allocate. Beside
                // the step queue: writes never wait for it.
                let token = self.next_token();
                out.push(Output::Allocate { token, file, len: self.segment_bytes });
                if let Some(s) = self.segment_mut(seg) {
                    s.file = Some(file);
                    s.allocating = Some(token.seq);
                }
            }
            // No descriptor left: a shortage, not a disk fault. The
            // open goes back to the front of the queue and runs again at
            // the next tick, after the node closed idle cached handles.
            Err(IoError::Os(n)) if is_fd_shortage(n) && self.open_retries < OPEN_FD_RETRIES_MAX => {
                self.open_retries += 1;
                self.open_wait = true;
                self.steps.push_front(Step::Open { seg });
                self.events.push(LogEvent::FdShortage);
            }
            Err(e) => self.fail(format!("cannot create segment {seg}: {e:?}")),
        }
    }

    /// The write running beside the queue, if `seq` is its token.
    fn take_behind(&mut self, seq: u64) -> Option<Doing> {
        match self.behind {
            Some(f) if f.seq == seq => {
                self.behind = None;
                Some(f.what)
            }
            _ => None,
        }
    }

    pub(crate) fn step_written(&mut self, seq: u64, result: Result<(), IoError>) {
        let Some(what) = self.take_behind(seq).or_else(|| self.take_in_flight(seq)) else { return };
        if let Err(e) = result {
            self.fail(format!("write failed: {e:?}"));
            return;
        }
        match what {
            Doing::Write { seg, end } => {
                if let Some(s) = self.segment_mut(seg) {
                    s.written = end;
                }
                if !self.sync_on_commit {
                    // Periodic mode: data is reported before it is synced;
                    // the engine's next syncfs covers it.
                    self.events.push(LogEvent::SyncWanted);
                }
            }
            Doing::Repair { seg, written } => {
                if let Some(end) = written {
                    if let Some(s) = self.segment_mut(seg) {
                        s.written = end;
                    }
                }
            }
            other => self.fail(format!("write completion for {other:?}")),
        }
    }

    /// An `Allocate` finished. Failure can leave part of the range reserved.
    /// Count it and keep writing as usual. Ignore a completion for a
    /// segment that is gone.
    pub(crate) fn allocated(&mut self, seq: u64, result: Result<(), IoError>) {
        let Some(seg) = self.segments.iter_mut().find(|s| s.allocating == Some(seq)) else { return };
        seg.allocating = None;
        if result.is_err() {
            self.allocate_failures = self.allocate_failures.saturating_add(1);
        }
    }

    /// Completion of a sync, dir sync or remove.
    pub(crate) fn step_done(&mut self, seq: u64, result: Result<(), IoError>) {
        let Some(what) = self.take_in_flight(seq) else { return };
        match (what, result) {
            (Doing::Remove { seg }, Ok(())) | (Doing::Remove { seg }, Err(IoError::NotFound)) => {
                // Only the doomed segment leaves the list. Recovery's removal
                // of an empty leftover file was never in it, and a new
                // segment of the same name may already be.
                self.segments.retain(|s| !(s.name == seg && s.doom == Doom::Queued));
            }
            // The queue is serial: the repair's zero-fill, queued before its
            // sync, completed before any sync started.
            (Doing::Sync { seg, to }, Ok(())) => {
                self.repair_unsynced = false;
                if self.segments.last().is_some_and(|s| s.name == seg) {
                    self.synced = to;
                }
            }
            (Doing::SyncDir, Ok(())) => {
                self.open_retries = 0;
            }
            // `SyncDir` opens the log directory: retry a descriptor shortage at
            // the next tick, after the node closed idle cached handles.
            (Doing::SyncDir, Err(IoError::Os(n))) if is_fd_shortage(n) && self.open_retries < OPEN_FD_RETRIES_MAX => {
                self.open_retries += 1;
                self.open_wait = true;
                self.steps.push_front(Step::SyncDir);
                self.events.push(LogEvent::FdShortage);
            }
            (what, Err(e)) => self.fail(format!("{what:?} failed: {e:?}")),
            (what, Ok(())) => self.fail(format!("unexpected completion for {what:?}")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(index: u64, len: usize) -> Entry {
        Entry { index, data: vec![0; len].into(), ..Entry::default() }
    }

    #[test]
    fn chunk_len_ends_at_the_entry_that_reaches_the_target() {
        let half = ENTRIES_RECORD_TARGET / 2;
        assert_eq!(chunk_len(&[]), 0);
        assert_eq!(chunk_len(&[entry(1, 10), entry(2, 10)]), 2);
        // Two halves plus overhead reach the target: the second ends the chunk.
        assert_eq!(chunk_len(&[entry(1, half), entry(2, half), entry(3, 10)]), 2);
        // One entry over the target is a chunk of its own.
        assert_eq!(chunk_len(&[entry(1, ENTRIES_RECORD_TARGET), entry(2, 10)]), 1);
    }
}
