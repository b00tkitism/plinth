//! Recovery: list the log directory, then read every segment in order and
//! rebuild the state from its records.
//!
//! Each segment is read in chunks and parsed as a stream. The first bad
//! record (short, oversized, past the end of the file, bad CRC) ends the
//! segment's data. If every byte from there to the end of the file is zero,
//! that is a clean end (space zero-filled by an earlier repair). Otherwise
//! it is a torn write in the last segment (repaired by zero-filling the rest
//! before anything is appended) and corruption in any other segment.
//! A record with a valid CRC that cannot be decoded is always corruption.

use crate::record::{self, Record, HEADER_LEN, RECORD_MAX};
use crate::state::Location;
use crate::writer::{Doom, Segment, Step, ZERO_CHUNK};
use crate::{Phase, RaftLog};
use plinth_core::io::{FileId, IoError, Output};

/// Bytes asked for per recovery read.
pub(crate) const READ_CHUNK: u64 = 4 << 20;

/// Progress of recovery.
#[derive(Default)]
pub(crate) struct Recovery {
    /// Segment names, ascending.
    names: Vec<u64>,
    /// Position in `names` of the segment being read.
    at: usize,
    /// Token sequence of the operation in flight.
    pending: Option<u64>,
    /// The segment being read.
    scan: Option<Scan>,
    /// A `BEGIN` was applied (the first one sets the log's base).
    seen_begin: bool,
    /// Torn tail of the last segment: (segment, from, to).
    repair: Option<(u64, u64, u64)>,
    /// The last segment held no record at all: remove it.
    drop_empty: Option<(u64, FileId)>,
}

/// Reading one segment.
pub(crate) struct Scan {
    name: u64,
    file: FileId,
    file_len: u64,
    /// Bytes read and not yet consumed start at `buf[pos]`.
    buf: Vec<u8>,
    pos: usize,
    /// File offset of `buf[0]`.
    buf_offset: u64,
    /// File offset up to which data has been read.
    read_to: u64,
    /// Bytes asked for by the read in flight.
    asked: u64,
    /// Data ended here; checking that the rest is zero.
    zero_from: Option<u64>,
    /// Records applied from this segment.
    records: u64,
}

impl Scan {
    fn new(name: u64, file: FileId, file_len: u64) -> Self {
        Self { name, file, file_len, buf: Vec::new(), pos: 0, buf_offset: 0, read_to: 0, asked: 0, zero_from: None, records: 0 }
    }

    /// Forget consumed bytes so the buffer holds at most one partial record.
    fn compact(&mut self) {
        self.buf.drain(..self.pos);
        self.buf_offset += self.pos as u64;
        self.pos = 0;
    }
}

/// What parsing the buffered bytes led to.
enum Progress {
    /// At least this many more bytes are needed.
    NeedMore(u64),
    /// The segment's data ends at `at`; `clean` if only zeros follow.
    End { at: u64, clean: bool },
}

/// Segment names are `<first index:020>.log`; anything else is ignored.
pub(crate) fn parse_names(names: &[String]) -> Vec<u64> {
    let mut out: Vec<u64> = names
        .iter()
        .filter_map(|n| n.strip_suffix(".log"))
        .filter(|n| n.len() == 20 && n.bytes().all(|b| b.is_ascii_digit()))
        .filter_map(|n| n.parse().ok())
        .collect();
    out.sort_unstable();
    out.dedup();
    out
}

impl RaftLog {
    pub(crate) fn begin_recovery(&mut self, out: &mut Vec<Output>) {
        let token = self.next_token();
        self.recovery = Some(Box::new(Recovery { pending: Some(token.seq), ..Recovery::default() }));
        out.push(Output::List { token, path: self.dir.clone() });
    }

    pub(crate) fn is_recovery_token(&self, seq: u64) -> bool {
        self.recovery.as_ref().is_some_and(|r| r.pending == Some(seq))
    }

    /// Take the recovery state if `seq` is the operation it waits for.
    fn take_recovery(&mut self, seq: u64) -> Option<Box<Recovery>> {
        if !self.is_recovery_token(seq) {
            return None;
        }
        let mut rec = self.recovery.take()?;
        rec.pending = None;
        Some(rec)
    }

    pub(crate) fn recovery_listed(&mut self, seq: u64, result: Result<Vec<String>, IoError>, out: &mut Vec<Output>) {
        let Some(mut rec) = self.take_recovery(seq) else { return };
        match result {
            Ok(names) => rec.names = parse_names(&names),
            // No directory yet: a new, empty log.
            Err(IoError::NotFound) => {}
            Err(e) => {
                self.fail(format!("cannot list {}: {e:?}", self.dir));
                return;
            }
        }
        self.next_segment(rec, out);
    }

    fn next_segment(&mut self, mut rec: Box<Recovery>, out: &mut Vec<Output>) {
        match rec.names.get(rec.at).copied() {
            Some(name) => {
                let token = self.next_token();
                rec.pending = Some(token.seq);
                out.push(Output::Open { token, path: self.seg_path(name), create: false });
                self.recovery = Some(rec);
            }
            None => self.finish_recovery(*rec, out),
        }
    }

    pub(crate) fn recovery_opened(&mut self, seq: u64, result: Result<(FileId, u64), IoError>, out: &mut Vec<Output>) {
        let Some(mut rec) = self.take_recovery(seq) else { return };
        let name = rec.names.get(rec.at).copied().unwrap_or(0);
        match result {
            Ok((file, len)) => {
                rec.scan = Some(Scan::new(name, file, len));
                self.scan_step(rec, out);
            }
            Err(e) => self.fail(format!("cannot open segment {name}: {e:?}")),
        }
    }

    pub(crate) fn recovery_read(&mut self, seq: u64, result: Result<Vec<u8>, IoError>, out: &mut Vec<Output>) {
        let Some(mut rec) = self.take_recovery(seq) else { return };
        let Some(scan) = rec.scan.as_mut() else {
            self.fail("recovery read without a segment".to_string());
            return;
        };
        match result {
            Ok(mut data) => {
                let asked = usize::try_from(scan.asked).unwrap_or(usize::MAX);
                data.truncate(asked);
                if data.len() < asked {
                    // The file is shorter than it was when opened.
                    scan.file_len = scan.read_to + data.len() as u64;
                }
                scan.read_to += data.len() as u64;
                scan.buf.extend_from_slice(&data);
                // The runtime took it from the pool.
                plinth_core::buf::recycle(data);
            }
            Err(e) => {
                let name = scan.name;
                self.fail(format!("cannot read segment {name}: {e:?}"));
                return;
            }
        }
        self.scan_step(rec, out);
    }

    /// Parse what is buffered, then read more or finish the segment.
    fn scan_step(&mut self, mut rec: Box<Recovery>, out: &mut Vec<Output>) {
        let Some(mut scan) = rec.scan.take() else {
            self.fail("recovery without a segment".to_string());
            return;
        };
        let progress = match self.scan_records(&mut scan, &mut rec.seen_begin) {
            Ok(p) => p,
            Err(e) => {
                self.fail(e);
                return;
            }
        };
        match progress {
            Progress::End { at, clean } => self.end_segment(rec, scan, at, clean, out),
            Progress::NeedMore(need) => {
                scan.compact();
                let left = scan.file_len.saturating_sub(scan.read_to);
                let len = need.max(READ_CHUNK).min(left);
                let Ok(len32) = u32::try_from(len) else {
                    self.fail(format!("read of {len} bytes in segment {}", scan.name));
                    return;
                };
                let token = self.next_token();
                rec.pending = Some(token.seq);
                scan.asked = len;
                out.push(Output::Read { token, file: scan.file, offset: scan.read_to, len: len32 });
                rec.scan = Some(scan);
                self.recovery = Some(rec);
            }
        }
    }

    /// Apply every whole record in the buffer.
    fn scan_records(&mut self, scan: &mut Scan, seen_begin: &mut bool) -> Result<Progress, String> {
        loop {
            let offset = scan.buf_offset + scan.pos as u64;
            let avail = scan.buf.get(scan.pos..).unwrap_or(&[]);
            let more = scan.read_to < scan.file_len;
            if let Some(zero_from) = scan.zero_from {
                if avail.iter().any(|b| *b != 0) {
                    return Ok(Progress::End { at: zero_from, clean: false });
                }
                scan.pos = scan.buf.len();
                return Ok(if more { Progress::NeedMore(1) } else { Progress::End { at: zero_from, clean: true } });
            }
            let Some(h) = record::header(avail) else {
                if more {
                    return Ok(Progress::NeedMore((HEADER_LEN - avail.len()) as u64));
                }
                if avail.is_empty() {
                    return Ok(Progress::End { at: offset, clean: true });
                }
                scan.zero_from = Some(offset);
                continue;
            };
            let total = HEADER_LEN + h.len.min(RECORD_MAX + 1);
            if h.len > RECORD_MAX || offset + total as u64 > scan.file_len {
                scan.zero_from = Some(offset);
                continue;
            }
            if avail.len() < total {
                return Ok(Progress::NeedMore((total - avail.len()) as u64));
            }
            let whole = &avail[..total];
            if !record::crc_ok(&h, whole) {
                scan.zero_from = Some(offset);
                continue;
            }
            let decoded = record::decode(h.kind, &whole[HEADER_LEN..])
                .map_err(|e| format!("segment {} at {offset}: {e}", scan.name))?;
            if scan.records == 0 && !matches!(decoded, Record::Begin { .. }) {
                return Err(format!("segment {} does not start with BEGIN", scan.name));
            }
            scan.pos += total;
            scan.records += 1;
            let loc = Location { seg: scan.name, offset, len: total as u64 };
            self.apply_recovered(decoded, loc, seen_begin)
                .map_err(|e| format!("segment {} at {offset}: {e}", scan.name))?;
        }
    }

    /// Apply one record read back from disk.
    fn apply_recovered(&mut self, rec: Record, loc: Location, seen_begin: &mut bool) -> Result<(), String> {
        match rec {
            Record::Begin { index, term } => {
                if index != loc.seg {
                    return Err(format!("segment {} says it begins at {index}", loc.seg));
                }
                self.state.apply_begin(index, term, !*seen_begin)?;
                *seen_begin = true;
            }
            Record::Entries { first, entries } => {
                let count = entries.len();
                self.on_entries(first, &mut entries.into_iter(), count, loc)?;
                self.evict();
            }
            Record::HardState(hs) => self.state.hard = hs,
            Record::Snapshot { index, term, conf, .. } => self.on_snapshot(index, term, conf),
            Record::Compact { index, term } => self.on_compact(index, term),
            Record::Conf { index, conf } => self.state.apply_conf(index, conf),
            Record::Marker(m) => self.state.set_marker(m),
            // The last one wins: `lower_floors` may lower it.
            Record::Applied(index) => self.state.applied = index,
            Record::Boot(boot) => self.state.boot = boot,
            Record::Owed { below, marker } => self.state.owe_trim(below, marker),
        }
        Ok(())
    }

    fn end_segment(&mut self, mut rec: Box<Recovery>, scan: Scan, at: u64, clean: bool, out: &mut Vec<Output>) {
        let is_last = rec.at + 1 == rec.names.len();
        if !clean && !is_last {
            self.fail(format!("corrupt record in segment {} at offset {at}", scan.name));
            return;
        }
        if scan.records == 0 {
            if !is_last {
                self.fail(format!("segment {} holds no records", scan.name));
                return;
            }
            // Created but never written (crash right after creation).
            rec.drop_empty = Some((scan.name, scan.file));
        } else {
            self.segments.push(Segment {
                name: scan.name,
                file: Some(scan.file),
                end: at,
                written: at,
                reads: 0,
                doom: Doom::None,
                allocating: None,
            });
            if !clean {
                rec.repair = Some((scan.name, at, scan.file_len));
            }
        }
        rec.at += 1;
        self.next_segment(rec, out);
    }

    fn finish_recovery(&mut self, rec: Recovery, out: &mut Vec<Output>) {
        let commit = self.state.hard.commit;
        // raft-rs panics in `load_state` unless first - 1 <= commit <= last.
        if commit > self.state.last || commit.saturating_add(1) < self.state.first {
            self.fail(format!(
                "hard state commit {commit} is outside the log [{}, {}]",
                self.state.first.saturating_sub(1),
                self.state.last
            ));
            return;
        }
        if let Some((name, file)) = rec.drop_empty {
            out.push(Output::CloseFile { file });
            self.steps.push_back(Step::Remove { seg: name });
        }
        let repaired = rec.repair.is_some();
        if let Some((seg, from, to)) = rec.repair {
            // The "truncating rewrite": nothing old may stay after the cut,
            // or a later crash could make it look like a newer record.
            let mut offset = from;
            while offset < to {
                let len = (to - offset).min(ZERO_CHUNK);
                self.steps.push_back(Step::Zero { seg, offset, len });
                offset += len;
            }
            // The sync below makes the zeros durable. No write may run
            // beside it: they must be durable before anything is
            // appended after the cut.
            self.repair_unsynced = true;
        }
        if let Some(last) = self.segments.last() {
            self.buffer_offset = last.end;
            // Periodic mode: a killed process left writes it reported in
            // the page cache, and nothing syncs them until this one writes
            // again. Older segments were synced before the next was made.
            if !self.sync_on_commit && !repaired {
                self.steps.push_back(Step::Sync { seg: last.name });
            }
        }
        // A process crash keeps what was written but never synced (the page
        // cache), and recovery has just read it: raft counts it as stored
        // and may acknowledge it. So the last segment is synced before
        // `Recovered` is reported, or a power loss after the report could
        // lose acknowledged entries. The same sync covers segments a crash
        // left behind after a compaction or snapshot: the record that made
        // them obsolete is durable before any of them is removed.
        // Older segments are durable already: a segment is synced before the
        // next one is created.
        self.doom_below(self.state.first);
        self.queued_unsynced = !self.segments.is_empty();
        self.push_sync();
        self.need_sync = false;
        self.steps.push_back(Step::Recovered);
        self.evict();
        // Opened in another machine boot than last time: a power loss (or
        // a reboot) may have taken writes that were never synced. The new
        // boot is recorded only once the node says the log is whole again
        // (`boot_whole`): a process crash before that restarts as
        // `rebooted` again.
        self.rebooted = self.state.boot != self.boot;
        self.phase = Phase::Ready;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_parsed_sorted_and_filtered() {
        let names = vec![
            "00000000000000000010.log".to_string(),
            "00000000000000000002.log".to_string(),
            "junk.log".to_string(),
            "00000000000000000003.tmp".to_string(),
            "0000000000000000002.log".to_string(),
        ];
        assert_eq!(parse_names(&names), vec![2, 10]);
    }

    #[test]
    fn scan_compact_moves_offset() {
        let mut s = Scan::new(1, FileId(1), 100);
        s.buf = vec![1, 2, 3, 4];
        s.pos = 3;
        s.compact();
        assert_eq!(s.buf, vec![4]);
        assert_eq!(s.buf_offset, 3);
        assert_eq!(s.pos, 0);
    }
}
