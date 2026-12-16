//! The stale-segment sweep a new leader runs after its restore and replay,
//! before it serves.
//!
//! A warm segment closes with a trailer (`plinth_state::segment`; the
//! sweep reads only the last `TRAILER_BYTES`). A
//! local segment file of the group without a valid trailer, other than the
//! one the writer is writing (the open segment, or one replay rewrites), is
//! stale: the partial file of an open segment that an earlier leadership
//! here left when it crashed or lost its term, while another leader
//! continued and closed it. A leader that restored from a snapshot taken
//! after that close never rewrites it. Reads would find the short local
//! file, so it is deleted: reads then fetch the closed segment from S3, and
//! it is never announced.
//!
//! The sweep also finds the closed segments a leader restored from its own
//! snapshot S must announce again. Replay rewrites (and announces) only
//! the segments after S; one at or below S that an earlier process here
//! closed may never have been verified, as pending uploads live in RAM and
//! the helper uploads leftovers only when it starts itself. So every closed
//! segment from the log's first index up to S is announced and tracked
//! for trims (`SegSweep::closed`). Below the log's first index everything
//! was verified before the trim; a snapshot fetched from S3 was uploaded
//! only once the segments below it were verified, so none is needed then.

use crate::sink::IoSink;
use plinth_core::io::{tag, FileId, IoError, Output};
use plinth_core::{GroupId, LogIndex};
use plinth_state::segment::{trailer, TRAILER_BYTES};
use std::ops::RangeInclusive;
use std::collections::BTreeMap;

use crate::files::warm_location;

/// Files checked at once.
const IN_FLIGHT_MAX: usize = 16;

/// `warm/<group>`.
pub(crate) fn warm_dir(group: GroupId) -> String {
    format!("warm/{}", group.0)
}

/// Where one file's check is.
enum Check {
    /// Opening it.
    Open(String),
    /// Reading its trailer.
    Tail { path: String, file: FileId, len: u64 },
    /// Removing it.
    Remove(String),
}

/// One run of the sweep.
pub(crate) struct SegSweep {
    group: GroupId,
    /// The listing's token, until it answers.
    listing: Option<u64>,
    /// Paths not checked yet.
    todo: Vec<String>,
    /// Checks in flight, by token.
    checks: BTreeMap<u64, Check>,
    /// Stale files removed (for traces and tests).
    removed: Vec<String>,
    /// First indexes of the closed segments to announce again.
    announce: Option<RangeInclusive<LogIndex>>,
    /// Closed segments found in `announce`.
    closed: Vec<ClosedSeg>,
}

/// A closed local segment the sweep found: what its `Upload` states.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ClosedSeg {
    pub path: String,
    /// Its first index (its name).
    pub index: LogIndex,
    /// The whole file's length and CRC32C.
    pub len: u64,
    pub crc: u32,
}

impl SegSweep {
    /// Start: list the group's warm directory. Closed segments whose
    /// first index is in `announce` are kept in `closed`.
    pub fn start(group: GroupId, announce: Option<RangeInclusive<LogIndex>>, sink: &mut IoSink) -> Self {
        let token = sink.token(tag::WARM, group);
        sink.out.push(Output::List { token, path: warm_dir(group) });
        Self { group, listing: Some(token.seq), todo: Vec::new(), checks: BTreeMap::new(), removed: Vec::new(), announce, closed: Vec::new() }
    }

    /// The closed segments to announce, found so far.
    pub fn closed(&self) -> &[ClosedSeg] {
        &self.closed
    }

    /// True if the token is one of ours.
    pub fn owns(&self, seq: u64) -> bool {
        self.listing == Some(seq) || self.checks.contains_key(&seq)
    }

    /// Stale files removed so far.
    pub fn removed(&self) -> &[String] {
        &self.removed
    }

    /// True once every file is checked.
    pub fn done(&self) -> bool {
        self.listing.is_none() && self.todo.is_empty() && self.checks.is_empty()
    }

    /// The listing answered. `busy`: paths the writer is writing.
    pub fn on_listed(&mut self, result: Result<Vec<String>, IoError>, busy: &dyn Fn(&str) -> bool, sink: &mut IoSink) {
        self.listing = None;
        // No directory: nothing was ever written here.
        let names = result.unwrap_or_default();
        let dir = warm_dir(self.group);
        self.todo = names
            .into_iter()
            .map(|n| format!("{}/{}", dir, n))
            .filter(|p| warm_location(p).is_some_and(|(g, _)| g == self.group))
            .collect();
        self.todo.reverse();
        self.next(busy, sink);
    }

    /// Start checks up to the limit.
    fn next(&mut self, busy: &dyn Fn(&str) -> bool, sink: &mut IoSink) {
        while self.checks.len() < IN_FLIGHT_MAX {
            let Some(path) = self.todo.pop() else { break };
            if busy(&path) {
                continue;
            }
            let token = sink.token(tag::WARM, self.group);
            sink.out.push(Output::Open { token, path: path.clone(), create: false });
            self.checks.insert(token.seq, Check::Open(path));
        }
    }

    /// `Opened` for one of our tokens.
    pub fn on_opened(&mut self, seq: u64, result: Result<(FileId, u64), IoError>, busy: &dyn Fn(&str) -> bool, sink: &mut IoSink) {
        let Some(Check::Open(path)) = self.checks.remove(&seq) else { return };
        match result {
            Ok((file, len)) if len < TRAILER_BYTES as u64 => {
                sink.out.push(Output::CloseFile { file });
                self.remove(path, busy, sink);
            }
            Ok((file, len)) => {
                let token = sink.token(tag::WARM, self.group);
                // TRAILER_BYTES is 34: the cast cannot truncate.
                sink.out.push(Output::Read { token, file, offset: len - TRAILER_BYTES as u64, len: TRAILER_BYTES as u32 });
                self.checks.insert(token.seq, Check::Tail { path, file, len });
            }
            // Gone meanwhile, or unreadable: nothing to keep from serving
            // (an unreadable file fails reads, which then retry).
            Err(_) => {}
        }
        self.next(busy, sink);
    }

    /// `Read` for one of our tokens.
    pub fn on_read(&mut self, seq: u64, result: Result<Vec<u8>, IoError>, busy: &dyn Fn(&str) -> bool, sink: &mut IoSink) {
        let Some(Check::Tail { path, file, len }) = self.checks.remove(&seq) else { return };
        sink.out.push(Output::CloseFile { file });
        // The cheap check: a partial file does not end with a trailer
        // stating its own length. An unreadable one is kept (reads of it
        // fail, then retry).
        if let Ok(tail) = result {
            match trailer(&tail, len) {
                Some(end) => self.found_closed(path, len, end.crc, &tail),
                None => self.remove(path, busy, sink),
            }
        }
        self.next(busy, sink);
    }

    /// A closed segment: kept, and announced if its first index is in
    /// range. `crc` is the trailer's (of the bytes before `tail`).
    fn found_closed(&mut self, path: String, len: u64, crc: u32, tail: &[u8]) {
        let Some((_, index)) = warm_location(&path) else { return };
        if self.announce.as_ref().is_some_and(|r| r.contains(&index)) {
            self.closed.push(ClosedSeg { path, index, len, crc: crc32c::crc32c_append(crc, tail) });
        }
    }

    /// `Done` (a remove) for one of our tokens.
    pub fn on_done(&mut self, seq: u64, busy: &dyn Fn(&str) -> bool, sink: &mut IoSink) {
        if let Some(Check::Remove(path)) = self.checks.remove(&seq) {
            self.removed.push(path);
        }
        self.next(busy, sink);
    }

    fn remove(&mut self, path: String, busy: &dyn Fn(&str) -> bool, sink: &mut IoSink) {
        // The writer may have started on it since the check (replay).
        if busy(&path) {
            return;
        }
        let token = sink.token(tag::WARM, self.group);
        sink.out.push(Output::Remove { token, path: path.clone() });
        self.checks.insert(token.seq, Check::Remove(path));
    }

    /// Leadership ended: close the files held.
    pub fn cancel(self, sink: &mut IoSink) {
        for check in self.checks.into_values() {
            if let Check::Tail { file, .. } = check {
                sink.out.push(Output::CloseFile { file });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::Mono;

    const G: GroupId = GroupId(2);
    const A: &str = "warm/2/00000000000000000005.seg";
    const B: &str = "warm/2/00000000000000000009.seg";

    fn last_seq(s: &IoSink) -> u64 {
        match s.out.last().expect("output") {
            Output::Open { token, .. } | Output::Read { token, .. } | Output::Remove { token, .. } | Output::List { token, .. } => token.seq,
            other => panic!("unexpected {:?}", other),
        }
    }

    fn opens(s: &IoSink) -> Vec<(u64, String)> {
        s.out.iter().filter_map(|o| if let Output::Open { token, path, .. } = o { Some((token.seq, path.clone())) } else { None }).collect()
    }

    #[test]
    fn a_segment_without_a_trailer_is_removed_and_busy_ones_are_skipped() {
        let mut s = IoSink::new(Mono(0), 0, 0);
        let mut sw = SegSweep::start(G, None, &mut s);
        assert!(matches!(s.out.last(), Some(Output::List { path, .. }) if path == "warm/2"));
        let busy = |p: &str| p == B;
        let names = vec!["00000000000000000005.seg".to_string(), "00000000000000000009.seg".into(), "junk".into()];
        sw.on_listed(Ok(names), &busy, &mut s);
        // The open segment (busy) is not even opened; junk is not a segment.
        let o = opens(&s);
        assert_eq!(o.iter().map(|(_, p)| p.as_str()).collect::<Vec<_>>(), vec![A]);
        // Too short for a trailer: stale.
        sw.on_opened(o[0].0, Ok((FileId(1), 3)), &busy, &mut s);
        assert!(s.out.contains(&Output::CloseFile { file: FileId(1) }));
        assert!(matches!(s.out.last(), Some(Output::Remove { path, .. }) if path == A));
        assert!(!sw.done());
        sw.on_done(last_seq(&s), &busy, &mut s);
        assert!(sw.done());
        assert_eq!(sw.removed(), &[A.to_string()]);
    }

    #[test]
    fn a_bad_trailer_is_stale_and_a_missing_directory_is_nothing() {
        let mut s = IoSink::new(Mono(0), 0, 0);
        let mut sw = SegSweep::start(G, None, &mut s);
        let none = |_: &str| false;
        sw.on_listed(Ok(vec!["00000000000000000005.seg".into()]), &none, &mut s);
        let open = last_seq(&s);
        let len = TRAILER_BYTES as u64 + 100;
        sw.on_opened(open, Ok((FileId(4), len)), &none, &mut s);
        assert!(matches!(s.out.last(), Some(Output::Read { offset, .. }) if *offset == 100));
        // Zeros are no trailer.
        sw.on_read(last_seq(&s), Ok(vec![0; TRAILER_BYTES]), &none, &mut s);
        assert!(matches!(s.out.last(), Some(Output::Remove { path, .. }) if path == A));
        let mut s = IoSink::new(Mono(0), 0, 0);
        let mut sw = SegSweep::start(G, None, &mut s);
        sw.on_listed(Err(IoError::NotFound), &none, &mut s);
        assert!(sw.done());
    }

    #[test]
    fn a_file_the_writer_took_meanwhile_is_kept() {
        let mut s = IoSink::new(Mono(0), 0, 0);
        let mut sw = SegSweep::start(G, None, &mut s);
        sw.on_listed(Ok(vec!["00000000000000000005.seg".into()]), &|_| false, &mut s);
        let open = last_seq(&s);
        s.out.clear();
        sw.on_opened(open, Ok((FileId(1), 0)), &|p| p == A, &mut s);
        assert!(!s.out.iter().any(|o| matches!(o, Output::Remove { .. })));
        assert!(sw.done());
    }

    /// A leader restored from its own snapshot: the closed segments whose
    /// first index is in range are kept to announce, with the whole file's
    /// length and CRC; one outside it is only kept, and a partial one is
    /// still removed.
    #[test]
    fn closed_segments_in_range_are_found_to_announce() {
        use plinth_state::segment::{trailer_record, SegmentEnd};
        let mut s = IoSink::new(Mono(0), 0, 0);
        let mut sw = SegSweep::start(G, Some(LogIndex(2)..=LogIndex(6)), &mut s);
        let none = |_: &str| false;
        let names = vec!["00000000000000000001.seg".into(), "00000000000000000005.seg".into(), "00000000000000000009.seg".into(), "00000000000000000006.seg".into()];
        sw.on_listed(Ok(names), &none, &mut s);
        let body = b"0123456789".to_vec();
        let tail = trailer_record(&SegmentEnd { len: 10, records: 1, crc: crc32c::crc32c(&body) });
        let len = 10 + TRAILER_BYTES as u64;
        for (seq, path) in opens(&s) {
            let n = if path.ends_with("6.seg") { 3 } else { len };
            sw.on_opened(seq, Ok((FileId(seq), n)), &none, &mut s);
        }
        let reads: Vec<u64> = s.out.iter().filter_map(|o| if let Output::Read { token, .. } = o { Some(token.seq) } else { None }).collect();
        assert_eq!(reads.len(), 3, "the short file is removed unread");
        for seq in reads {
            sw.on_read(seq, Ok(tail.clone()), &none, &mut s);
        }
        let whole = [body.as_slice(), tail.as_slice()].concat();
        assert_eq!(sw.closed(), &[ClosedSeg { path: A.to_string(), index: LogIndex(5), len, crc: crc32c::crc32c(&whole) }]);
        let removes: Vec<&str> = s.out.iter().filter_map(|o| if let Output::Remove { path, .. } = o { Some(path.as_str()) } else { None }).collect();
        assert_eq!(removes, vec!["warm/2/00000000000000000006.seg"]);
    }
}
