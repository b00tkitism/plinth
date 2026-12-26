//! Disk reads of old entries: raft's async fetches (`entries` returned
//! `LogTemporarilyUnavailable`) and `read_committed`.
//!
//! A read covers one region of the sparse disk index: from a point's record
//! to the next point (or the end of written data). Entries are taken only in
//! order and only below the next point's index, so stale data left by a
//! divergent overwrite inside a region is never returned.

use crate::record::{self, Record};
use crate::{LogEvent, RaftLog};
use plinth_core::io::{IoError, Output};
use prost::Message as _;
use raft::eraftpb::Entry;
use raft::GetEntriesContext;

/// Most disk reads in flight per group member.
pub(crate) const MAX_READS: usize = 8;
/// Most distinct fetches stashed or waiting; more are dropped (raft asks
/// again on its next heartbeat round).
pub(crate) const MAX_FETCHES: usize = 16;
/// Most raft contexts waiting on one fetch.
pub(crate) const MAX_CONTEXTS: usize = 8;

/// An async fetch asked for by `raft::Storage::entries`.
pub(crate) struct Stash {
    pub low: u64,
    pub high: u64,
    pub max: Option<u64>,
    pub contexts: Vec<GetEntriesContext>,
}

/// Who waits for a read.
pub(crate) enum Purpose {
    /// Raft: cache the entries, then `Fetched` for each context.
    Fetch { contexts: Vec<GetEntriesContext> },
    /// The node: `ReadDone`.
    Committed { request: u64 },
    /// Recovery: reload entries into `RamTail` before `LogEvent::Recovered`.
    Reload,
}

/// The region being read.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Reading {
    seg: u64,
    /// Index of the next region (entries at or above it are not ours).
    stop: u64,
    len: u32,
}

/// One read request, possibly spanning several regions.
pub(crate) struct ReadJob {
    purpose: Purpose,
    /// First index asked for.
    start: u64,
    /// Next index wanted.
    next: u64,
    /// End of the range (exclusive).
    end: u64,
    /// Byte budget (encoded size; at least one entry is always returned).
    max: u64,
    size: u64,
    got: Vec<Entry>,
    /// The budget is used up.
    full: bool,
    reading: Option<Reading>,
    /// `RaftLog::truncations` when the job took its first entries. A
    /// truncation since then may have replaced some of `got`.
    truncations: u64,
    /// `Purpose::Committed`: entries in `[start, end)` were taken back
    /// (`lower_floors`) or replaced (`on_entries`, `on_snapshot`) since the
    /// job was queued.
    stale: bool,
}

impl ReadJob {
    /// A `read_committed` job.
    pub fn committed(request: u64, from: u64, to: u64, max_bytes: usize) -> Self {
        Self::new(Purpose::Committed { request }, from, to, u64::try_from(max_bytes).unwrap_or(u64::MAX))
    }

    /// A recovery reload job into `RamTail` for `[from, to)`.
    pub fn reload(from: u64, to: u64) -> Self {
        Self::new(Purpose::Reload, from, to, u64::MAX)
    }

    fn fetch(s: Stash) -> Self {
        Self::new(Purpose::Fetch { contexts: s.contexts }, s.low, s.high, s.max.unwrap_or(u64::MAX))
    }

    fn new(purpose: Purpose, start: u64, end: u64, max: u64) -> Self {
        Self { purpose, start, next: start, end, max, size: 0, got: Vec::new(), full: false, reading: None, truncations: 0, stale: false }
    }

    fn done(&self) -> bool {
        self.full || self.next >= self.end
    }

    /// Take `e` if it is the next entry and fits the budget.
    fn accept(&mut self, e: Entry) -> bool {
        let taken = self.admit(&e);
        if taken {
            self.got.push(e);
        }
        taken
    }

    /// As `accept`, for an entry RAM keeps: copied only if taken.
    fn accept_copy(&mut self, e: &Entry) -> bool {
        let taken = self.admit(e);
        if taken {
            self.got.push(e.clone());
        }
        taken
    }

    /// Count `e` in if it is the next entry and fits the budget; the caller
    /// then adds it to `got`.
    fn admit(&mut self, e: &Entry) -> bool {
        if self.done() || e.index != self.next {
            return false;
        }
        let len = u64::try_from(e.encoded_len()).unwrap_or(u64::MAX);
        if !self.got.is_empty() && self.size.saturating_add(len) > self.max {
            self.full = true;
            return false;
        }
        self.size = self.size.saturating_add(len);
        self.next += 1;
        true
    }
}

impl RaftLog {
    /// Remember an async fetch (called from `Storage::entries`, `&self`).
    pub(crate) fn stash_fetch(&self, low: u64, high: u64, max: Option<u64>, context: GetEntriesContext) {
        // Single-threaded and never re-entered, so the borrow cannot clash;
        // if it ever did, dropping the context only delays raft's retry.
        let Ok(mut stash) = self.stash.try_borrow_mut() else { return };
        if let Some(s) = stash.iter_mut().find(|s| s.low == low) {
            if s.contexts.len() < MAX_CONTEXTS {
                s.contexts.push(context);
            }
        } else if stash.len() < MAX_FETCHES {
            stash.push(Stash { low, high, max, contexts: vec![context] });
        }
    }

    /// Turn stashed fetches into jobs and start reads up to the limit.
    pub(crate) fn start_reads(&mut self, out: &mut Vec<Output>) {
        let stashed = match self.stash.try_borrow_mut() {
            Ok(mut stash) => std::mem::take(&mut *stash),
            Err(_) => Vec::new(),
        };
        for s in stashed {
            self.add_fetch(s);
        }
        while self.reads.len() < MAX_READS {
            let Some(job) = self.waiting_reads.pop_front() else { break };
            self.issue_read(job, out);
        }
    }

    /// Join a fetch for the same start, or queue a new one.
    fn add_fetch(&mut self, mut s: Stash) {
        let jobs = self.reads.values_mut().chain(self.waiting_reads.iter_mut());
        let mut fetches = 0;
        for job in jobs {
            if let Purpose::Fetch { contexts } = &mut job.purpose {
                fetches += 1;
                if job.start == s.low {
                    for c in s.contexts.drain(..) {
                        if contexts.len() < MAX_CONTEXTS {
                            contexts.push(c);
                        }
                    }
                    return;
                }
            }
        }
        if fetches < MAX_FETCHES {
            self.waiting_reads.push_back(ReadJob::fetch(s));
        }
    }

    /// Mark in-flight and waiting `read_committed` jobs whose range reaches
    /// `from` or above as stale: those entries were taken back (`lower_floors`)
    /// or replaced (`on_entries`, `on_snapshot`).
    pub(crate) fn invalidate_committed(&mut self, from: u64) {
        for job in self.reads.values_mut().chain(self.waiting_reads.iter_mut()) {
            if matches!(job.purpose, Purpose::Committed { .. }) && job.end > from {
                job.stale = true;
            }
        }
    }

    /// Serve what RAM holds, or start the disk read of the next region.
    pub(crate) fn issue_read(&mut self, mut job: ReadJob, out: &mut Vec<Output>) {
        if job.got.is_empty() {
            // Nothing taken yet, so nothing in the job can be stale.
            job.truncations = self.truncations;
        }
        if job.next < self.state.first || job.done() || self.replaced_since(&job) {
            self.complete_read(job);
            return;
        }
        if job.next >= self.ram_first() {
            // Straight into the job: `accept_copy` applies the same budget
            // rule, so no intermediate vector of copies is needed.
            if let Some(held) = self.ram.range(job.next, job.end) {
                for e in held {
                    if !job.accept_copy(e) {
                        break;
                    }
                }
            }
            self.complete_read(job);
            return;
        }
        let Some((point, next)) = self.state.region(job.next) else {
            self.fail(format!("no disk index for entry {}", job.next));
            return;
        };
        let Some(seg) = self.segment_mut(point.seg) else {
            self.fail(format!("entry {} is in missing segment {}", job.next, point.seg));
            return;
        };
        let end = match next {
            Some(n) if n.seg == point.seg => n.offset.min(seg.written),
            _ => seg.written,
        };
        let (Some(file), Some(len)) = (seg.file, end.checked_sub(point.offset).and_then(|l| u32::try_from(l).ok()))
        else {
            self.fail(format!("bad disk region for entry {} in segment {}", job.next, point.seg));
            return;
        };
        if len == 0 {
            self.fail(format!("empty disk region for entry {} in segment {}", job.next, point.seg));
            return;
        }
        seg.reads += 1;
        let token = self.next_token();
        out.push(Output::Read { token, file, offset: point.offset, len });
        job.reading = Some(Reading { seg: point.seg, stop: next.map_or(u64::MAX, |n| n.index), len });
        self.reads.insert(token.seq, job);
    }

    /// A region read completed.
    pub(crate) fn read_done(&mut self, seq: u64, result: Result<Vec<u8>, IoError>, out: &mut Vec<Output>) {
        let Some(mut job) = self.reads.remove(&seq) else { return };
        let Some(reading) = job.reading.take() else {
            self.fail("read completion without a region".to_string());
            return;
        };
        if let Some(seg) = self.segment_mut(reading.seg) {
            seg.reads = seg.reads.saturating_sub(1);
        }
        let data = match result {
            Ok(data) => data,
            Err(e) => {
                self.fail(format!("read of segment {} failed: {e:?}", reading.seg));
                return;
            }
        };
        if u32::try_from(data.len()).ok() != Some(reading.len) {
            let got = data.len();
            plinth_core::buf::recycle(data);
            self.fail(format!("short read of segment {}: {} of {} bytes", reading.seg, got, reading.len));
            return;
        }
        if self.replaced_since(&job) {
            // The region was read before a divergent tail overwrite: its
            // entries may be the replaced ones. Raft asks again.
            plinth_core::buf::recycle(data);
            self.complete_read(job);
            return;
        }
        let decoded = record::decode_all(&data);
        plinth_core::buf::recycle(data);
        let records = match decoded {
            Ok(records) => records,
            Err(e) => {
                self.fail(format!("corrupt segment {}: {e}", reading.seg));
                return;
            }
        };
        let before = job.next;
        'records: for (_, rec) in records {
            let Record::Entries { entries, .. } = rec else { continue };
            for e in entries {
                if e.index >= reading.stop {
                    break 'records;
                }
                if e.index < job.next {
                    continue;
                }
                if !job.accept(e) {
                    break 'records;
                }
            }
        }
        // The index said the entry is in this region; if it was not (and
        // was not compacted meanwhile), the file does not match the index.
        if job.next == before && !job.done() && job.next >= self.state.first {
            self.fail(format!("entry {} missing from segment {}", job.next, reading.seg));
            return;
        }
        self.issue_read(job, out);
    }

    /// True if the job's entries may have been replaced by a divergent tail
    /// overwrite, snapshot, or `lower_floors` since it started.
    fn replaced_since(&self, job: &ReadJob) -> bool {
        match job.purpose {
            Purpose::Fetch { .. } | Purpose::Reload => job.truncations != self.truncations,
            Purpose::Committed { .. } => job.stale,
        }
    }

    /// Deliver a finished job.
    fn complete_read(&mut self, job: ReadJob) {
        let compacted = job.start < self.state.first;
        let stale = self.replaced_since(&job);
        match job.purpose {
            Purpose::Fetch { contexts } => {
                // A stale run is never cached: raft could send replaced
                // entries to a follower. Raft re-asks after the notification
                // and then reads the current log.
                if !compacted && !stale {
                    let limit = self.fetch_limit();
                    self.fetched.insert(job.got, limit);
                    self.evict();
                }
                // Raft re-asks after each notification; a compacted range
                // then turns into a snapshot for that follower.
                for c in contexts {
                    self.events.push(LogEvent::Fetched(c));
                }
            }
            Purpose::Committed { request } => {
                let entries = if compacted || stale { Vec::new() } else { job.got };
                self.events.push(LogEvent::ReadDone { request, entries });
            }
            Purpose::Reload => {
                if !compacted && !stale {
                    self.ram.prepend(job.got);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(index: u64, len: usize) -> Entry {
        Entry { index, term: 1, data: vec![1; len].into(), ..Entry::default() }
    }

    #[test]
    fn accept_takes_only_the_next_entry() {
        let mut job = ReadJob::committed(1, 5, 8, usize::MAX);
        assert!(!job.accept(entry(4, 1)));
        assert!(job.accept(entry(5, 1)));
        assert!(!job.accept(entry(7, 1)));
        assert!(job.accept(entry(6, 1)));
        assert!(job.accept(entry(7, 1)));
        assert!(job.done());
        assert!(!job.accept(entry(8, 1)));
    }

    #[test]
    fn accept_respects_budget_but_takes_one() {
        let mut job = ReadJob::committed(1, 1, 10, 1);
        assert!(job.accept(entry(1, 100)));
        assert!(!job.accept(entry(2, 100)));
        assert!(job.done());
    }

    #[test]
    fn accept_copy_follows_the_same_rules() {
        let mut job = ReadJob::committed(1, 5, 8, 1);
        assert!(!job.accept_copy(&entry(4, 1)));
        assert!(job.got.is_empty());
        // Over budget, but the first entry is always taken.
        assert!(job.accept_copy(&entry(5, 100)));
        assert!(!job.accept_copy(&entry(6, 1)));
        assert!(job.done());
        assert_eq!(job.got, vec![entry(5, 100)]);
    }

    #[test]
    fn empty_range_is_done() {
        assert!(ReadJob::committed(1, 5, 5, 10).done());
    }
}
