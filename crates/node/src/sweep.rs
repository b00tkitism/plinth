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
//! file, so it is deleted: reads then fetch the closed segment from S3.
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
//! A segment in that range was closed here, so one without a valid trailer
//! or unreadable is not stale but damaged, and S3 may lack it: it is kept
//! and announced too (without its sum), so that no snapshot upload and no
//! trim passes it until S3 has another member's copy, which then replaces
//! this one. (Stale after all, if a snapshot of S3's was installed here and
//! the process ended before this sweep: S3 has its segments then.)

use crate::sink::IoSink;
use plinth_core::io::{tag, FileId, IoError, Output};
use plinth_core::{GroupId, LogIndex};
use plinth_state::segment::{trailer, TRAILER_BYTES};
use std::ops::RangeInclusive;
use std::collections::BTreeMap;

use crate::files::{out_of_fds, warm_location, FD_RETRIES_MAX};

/// Files checked at once.
const IN_FLIGHT_MAX: usize = 16;

/// `warm/<group>`.
pub(crate) fn warm_dir(group: GroupId) -> String {
    format!("warm/{}", group.0)
}

/// Where the directory's listing is.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Listing {
    /// Asked, with this token.
    Asked(u64),
    /// No descriptor was free: asked again at the next tick.
    Again,
    Done,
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
    listing: Listing,
    /// Paths not checked yet.
    todo: Vec<String>,
    /// Paths whose open found no descriptor: opened again at the next tick.
    again: Vec<String>,
    /// Retries in a row that found no descriptor.
    fd_retries: u32,
    /// Checks in flight, by token.
    checks: BTreeMap<u64, Check>,
    /// Stale files removed (for traces and tests).
    removed: Vec<String>,
    /// First indexes of the closed segments to announce again.
    announce: Option<RangeInclusive<LogIndex>>,
    /// Closed segments found in `announce`.
    closed: Vec<ClosedSeg>,
}

/// A segment closed here that the sweep found: what its `Upload` states.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ClosedSeg {
    pub path: String,
    /// Its first index (its name).
    pub index: LogIndex,
    /// The whole file's length and CRC32C; `None`: it is damaged.
    pub sum: Option<(u64, u32)>,
}

impl SegSweep {
    /// Start: list the group's warm directory. Closed segments whose
    /// first index is in `announce` are kept in `closed`.
    pub fn start(group: GroupId, announce: Option<RangeInclusive<LogIndex>>, sink: &mut IoSink) -> Self {
        let listing = list(group, sink);
        Self { group, listing, todo: Vec::new(), again: Vec::new(), fd_retries: 0, checks: BTreeMap::new(), removed: Vec::new(), announce, closed: Vec::new() }
    }

    /// The closed segments to announce, found so far.
    pub fn closed(&self) -> &[ClosedSeg] {
        &self.closed
    }

    /// True if the token is one of ours.
    pub fn owns(&self, seq: u64) -> bool {
        self.listing == Listing::Asked(seq) || self.checks.contains_key(&seq)
    }

    /// Stale files removed so far.
    pub fn removed(&self) -> &[String] {
        &self.removed
    }

    /// True once every file is checked.
    pub fn done(&self) -> bool {
        self.listing == Listing::Done && self.todo.is_empty() && self.again.is_empty() && self.checks.is_empty()
    }

    /// The listing answered. `busy`: paths the writer is writing. A failed
    /// one says nothing about the files, and S3 may lack a segment the
    /// sweep missed for ever: the sweep is not done then.
    pub fn on_listed(&mut self, result: Result<Vec<String>, IoError>, busy: &dyn Fn(&str) -> bool, sink: &mut IoSink) {
        let names = match result {
            Ok(names) => names,
            // No directory: nothing was ever written here.
            Err(IoError::NotFound) => Vec::new(),
            Err(e) if out_of_fds(&e) => {
                self.listing = Listing::Again;
                return;
            }
            Err(e) => {
                sink.fail(format!("group {}: listing warm segments failed: {:?}", self.group.0, e));
                return;
            }
        };
        self.listing = Listing::Done;
        self.fd_retries = 0;
        let dir = warm_dir(self.group);
        self.todo = names
            .into_iter()
            .map(|n| format!("{}/{}", dir, n))
            .filter(|p| warm_location(p).is_some_and(|(g, _)| g == self.group))
            .collect();
        self.todo.reverse();
        self.next(busy, sink);
    }

    /// Ask again for what found no descriptor free (every tick). A shortage
    /// that lasts ends the process, as it does for the writer's opens: the
    /// group needs a leader that serves, and a new process has none open.
    pub fn retry(&mut self, busy: &dyn Fn(&str) -> bool, sink: &mut IoSink) {
        if self.listing != Listing::Again && self.again.is_empty() {
            return;
        }
        self.fd_retries += 1;
        if self.fd_retries > FD_RETRIES_MAX {
            sink.fail(format!("group {}: no descriptor free to check the warm segments", self.group.0));
            return;
        }
        if self.listing == Listing::Again {
            self.listing = list(self.group, sink);
        }
        self.todo.append(&mut self.again);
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
        if result.is_ok() {
            self.fd_retries = 0;
        }
        match result {
            Ok((file, len)) if len < TRAILER_BYTES as u64 => {
                sink.out.push(Output::CloseFile { file });
                self.not_whole(path, busy, sink);
            }
            Ok((file, len)) => {
                let token = sink.token(tag::WARM, self.group);
                // TRAILER_BYTES is 34: the cast cannot truncate.
                sink.out.push(Output::Read { token, file, offset: len - TRAILER_BYTES as u64, len: TRAILER_BYTES as u32 });
                self.checks.insert(token.seq, Check::Tail { path, file, len });
            }
            Err(IoError::NotFound) => {}
            Err(e) if out_of_fds(&e) => self.again.push(path),
            Err(_) => self.unreadable(path),
        }
        self.next(busy, sink);
    }

    /// `Read` for one of our tokens.
    pub fn on_read(&mut self, seq: u64, result: Result<Vec<u8>, IoError>, busy: &dyn Fn(&str) -> bool, sink: &mut IoSink) {
        let Some(Check::Tail { path, file, len }) = self.checks.remove(&seq) else { return };
        sink.out.push(Output::CloseFile { file });
        // The cheap check: a partial file does not end with a trailer
        // stating its own length.
        match result {
            Ok(tail) => match trailer(&tail, len) {
                Some(end) => {
                    if let Some(index) = self.to_announce(&path) {
                        // The trailer's CRC is of the bytes before it.
                        self.closed.push(ClosedSeg { path, index, sum: Some((len, crc32c::crc32c_append(end.crc, &tail))) });
                    }
                }
                None => self.not_whole(path, busy, sink),
            },
            Err(_) => self.unreadable(path),
        }
        self.next(busy, sink);
    }

    /// The first index of the segment `path`, if it is in the range to
    /// announce: this member closed it.
    fn to_announce(&self, path: &str) -> Option<LogIndex> {
        warm_location(path).map(|(_, index)| index).filter(|i| self.announce.as_ref().is_some_and(|r| r.contains(i)))
    }

    /// A file without a valid trailer: damaged if it was closed here, else
    /// stale.
    fn not_whole(&mut self, path: String, busy: &dyn Fn(&str) -> bool, sink: &mut IoSink) {
        match self.to_announce(&path) {
            // The writer may have started on it since the check (replay).
            Some(_) if busy(&path) => {}
            Some(index) => self.closed.push(ClosedSeg { path, index, sum: None }),
            None => self.remove(path, busy, sink),
        }
    }

    /// A file the disk does not read: kept (reads of it fail, then retry),
    /// and announced as damaged if it was closed here.
    fn unreadable(&mut self, path: String) {
        if let Some(index) = self.to_announce(&path) {
            self.closed.push(ClosedSeg { path, index, sum: None });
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

/// List `group`'s warm directory.
fn list(group: GroupId, sink: &mut IoSink) -> Listing {
    let token = sink.token(tag::WARM, group);
    sink.out.push(Output::List { token, path: warm_dir(group) });
    Listing::Asked(token.seq)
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
    /// length and CRC, or without them if they are damaged; one outside it
    /// is only kept, and a partial one there is stale and removed.
    #[test]
    fn closed_segments_in_range_are_found_to_announce() {
        use plinth_state::segment::{trailer_record, SegmentEnd};
        let mut s = IoSink::new(Mono(0), 0, 0);
        let mut sw = SegSweep::start(G, Some(LogIndex(2)..=LogIndex(6)), &mut s);
        let none = |_: &str| false;
        let names = [1, 2, 3, 4, 5, 6, 7, 9].map(|i| format!("{i:020}.seg")).to_vec();
        sw.on_listed(Ok(names), &none, &mut s);
        let body = b"0123456789".to_vec();
        let tail = trailer_record(&SegmentEnd { len: 10, records: 1, crc: crc32c::crc32c(&body) });
        let len = 10 + TRAILER_BYTES as u64;
        // 2 does not open, 6 and 7 are too short for a trailer; of those
        // read, 3 fails and 4 ends with other bytes.
        let mut read_of = BTreeMap::new();
        for (seq, path) in opens(&s) {
            let index = warm_location(&path).unwrap().1 .0;
            let opened = match index {
                2 => Err(IoError::Os(5)),
                6 | 7 => Ok((FileId(index), 3)),
                _ => Ok((FileId(index), len)),
            };
            let before = s.out.len();
            sw.on_opened(seq, opened, &none, &mut s);
            if let Some(Output::Read { token, .. }) = s.out[before..].first() {
                read_of.insert(index, token.seq);
            }
        }
        assert_eq!(read_of.keys().copied().collect::<Vec<_>>(), vec![1, 3, 4, 5, 9], "a short file is not read");
        for (index, seq) in read_of {
            let read = match index {
                3 => Err(IoError::Os(5)),
                4 => Ok(vec![0; TRAILER_BYTES]),
                _ => Ok(tail.clone()),
            };
            sw.on_read(seq, read, &none, &mut s);
        }
        let whole = [body.as_slice(), tail.as_slice()].concat();
        let mut closed = sw.closed().to_vec();
        closed.sort_by_key(|c| c.index);
        let seg = |i: u64, sum| ClosedSeg { path: format!("warm/2/{i:020}.seg"), index: LogIndex(i), sum };
        assert_eq!(closed, vec![seg(2, None), seg(3, None), seg(4, None), seg(5, Some((len, crc32c::crc32c(&whole)))), seg(6, None)]);
        let removes: Vec<&str> = s.out.iter().filter_map(|o| if let Output::Remove { path, .. } = o { Some(path.as_str()) } else { None }).collect();
        assert_eq!(removes, vec!["warm/2/00000000000000000007.seg"], "stale: never closed here");
    }

    /// A closed segment's name, its length and its last bytes.
    fn closed_segment() -> (Vec<String>, u64, Vec<u8>) {
        use plinth_state::segment::{trailer_record, SegmentEnd};
        let tail = trailer_record(&SegmentEnd { len: 10, records: 1, crc: 7 });
        (vec!["00000000000000000005.seg".to_string()], 10 + TRAILER_BYTES as u64, tail)
    }

    const NO_FDS: IoError = IoError::Os(24);

    /// A sweep that found no descriptor free has seen nothing: it lists, and
    /// opens, again at the next tick, and then finds the closed segment
    /// whole.
    #[test]
    fn what_found_no_descriptor_is_asked_again_at_the_next_tick() {
        let none = |_: &str| false;
        let mut s = IoSink::new(Mono(0), 0, 0);
        let mut sw = SegSweep::start(G, Some(LogIndex(1)..=LogIndex(9)), &mut s);
        s.out.clear();
        sw.on_listed(Err(NO_FDS), &none, &mut s);
        assert!(!sw.done(), "nothing is known of the files");
        assert!(s.out.is_empty() && !sw.owns(1), "not before the tick");
        sw.retry(&none, &mut s);
        assert!(matches!(&s.out[..], [Output::List { path, .. }] if path == "warm/2"));
        assert!(sw.owns(last_seq(&s)));
        let (names, len, tail) = closed_segment();
        sw.on_listed(Ok(names), &none, &mut s);
        let open = last_seq(&s);
        s.out.clear();
        sw.on_opened(open, Err(NO_FDS), &none, &mut s);
        assert!(!sw.done() && sw.closed().is_empty() && s.out.is_empty(), "not damaged, not checked");
        sw.retry(&none, &mut s);
        assert_eq!(opens(&s).len(), 1);
        sw.on_opened(last_seq(&s), Ok((FileId(1), len)), &none, &mut s);
        sw.on_read(last_seq(&s), Ok(tail), &none, &mut s);
        assert!(sw.done());
        assert!(matches!(sw.closed(), [ClosedSeg { path, sum: Some((l, _)), .. }] if path == A && *l == len), "{:?}", sw.closed());
        s.out.clear();
        sw.retry(&none, &mut s);
        assert!(s.out.is_empty() && s.fatal.is_none(), "nothing left to ask");
    }

    /// The writer started on the last file left before the retry: nothing
    /// is asked, so no answer comes, and the retry itself ends the sweep.
    #[test]
    fn a_retry_that_finds_only_files_of_the_writer_ends_the_sweep() {
        let none = |_: &str| false;
        let mut s = IoSink::new(Mono(0), 0, 0);
        let mut sw = SegSweep::start(G, None, &mut s);
        sw.on_listed(Ok(vec!["00000000000000000005.seg".into()]), &none, &mut s);
        sw.on_opened(last_seq(&s), Err(NO_FDS), &none, &mut s);
        assert!(!sw.done());
        s.out.clear();
        sw.retry(&|p| p == A, &mut s);
        assert!(s.out.is_empty() && sw.done());
    }

    /// A listing the disk refuses ends the process, as the one of the
    /// snapshots does; so does a want of descriptors that lasts.
    #[test]
    fn a_listing_that_keeps_failing_ends_the_process() {
        let none = |_: &str| false;
        let mut s = IoSink::new(Mono(0), 0, 0);
        let mut sw = SegSweep::start(G, None, &mut s);
        sw.on_listed(Err(IoError::Os(5)), &none, &mut s);
        assert!(!sw.done());
        assert!(s.fatal.is_some_and(|why| why.contains("listing warm segments failed")));

        let mut s = IoSink::new(Mono(0), 0, 0);
        let mut sw = SegSweep::start(G, None, &mut s);
        for _ in 0..FD_RETRIES_MAX {
            sw.on_listed(Err(NO_FDS), &none, &mut s);
            sw.retry(&none, &mut s);
        }
        assert!(s.fatal.is_none());
        sw.on_listed(Err(NO_FDS), &none, &mut s);
        sw.retry(&none, &mut s);
        assert!(!sw.done());
        assert!(s.fatal.is_some_and(|why| why.contains("no descriptor free")));
    }
}
