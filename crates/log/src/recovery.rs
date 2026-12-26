//! Recovery: list the log directory, then read every segment in order and
//! rebuild the state from its records.
//!
//! Each segment is read in chunks and parsed as a stream. The first bad
//! record (short, oversized, past the end of the file, bad CRC) ends the
//! segment's data; what follows is searched for whole records. If every
//! byte there is zero, that is a clean end (space zero-filled by an earlier
//! repair). The last segment may end in a write that a power loss cut
//! short: then its first bad record lacks a sector (`lost_sector`), and no
//! whole record follows, unless the log is a group's only copy and was not
//! synced past it (`Record::Synced`). The rest is zero-filled before
//! anything is appended.
//!
//! Anything else is damage, and so are a part of a file that cannot be read
//! and a segment that does not continue the one before it. What is in front
//! of the damage is the log as it was at an earlier moment, and the log
//! goes on from there (`RaftLog::cut`): it may lack entries this member
//! acknowledged, like after a power loss in periodic mode, so the node
//! guards the member until it caught up. The newest term and vote among the
//! whole records behind the damage are kept, so it never votes twice in a
//! term. A group's only copy is never cut: that is fatal. The engine knows
//! one, or the newest record that tells, also behind the damage
//! (`tells_only_copy`). A segment of which nothing can be read is fatal too.
//!
//! A segment that ends inside its first records (`RaftLog::header`) is not
//! enough once the older ones are gone: the log goes on in it only with
//! all of them written again behind its end, and starts empty if it is the
//! first there is.
//!
//! A record with a valid CRC that cannot be decoded is fatal, too: it was
//! written whole, by something else.

use crate::reads::ReadJob;
use crate::record::{self, Record, HEADER_LEN, RECORD_MAX, SYNCED};
use crate::ram::RamTail;
use crate::state::{one_voter, Location, LogState};
use crate::writer::{is_fd_shortage, Doom, Segment, Step, OPEN_FD_RETRIES_MAX, ZERO_CHUNK};
use crate::{LogEvent, Phase, RaftLog};
use plinth_core::io::{FileId, IoError, Output};
use raft::eraftpb::HardState;

/// Bytes asked for per recovery read.
pub(crate) const READ_CHUNK: u64 = 4 << 20;
/// A range that cannot be read is read again in parts of this size: only
/// those that fail again are damage.
const FINE_CHUNK: u64 = BLOCK;
/// A disk block: one that cannot be read cannot be written in part either.
const BLOCK: u64 = 4 << 10;
/// What a disk writes whole or not at all.
const SECTOR: u64 = 512;
/// Errno of a read the disk or its file system cannot answer: `EIO`,
/// `ENODATA` (some disks' medium errors), `EBADMSG` and `EUCLEAN`
/// (checksums of the file system).
const UNREADABLE: [i32; 4] = [5, 61, 74, 117];
/// `LogState::boot` of a log that was cut at damage (`RaftLog::cut`).
pub(crate) const BOOT_CUT: u64 = u64::MAX;
/// `LogState::boot` of a member that joined empty and has not caught up yet
/// (`RaftLog::is_joining`).
pub(crate) const BOOT_JOINED: u64 = u64::MAX - 1;
/// The vote in a term whose own vote is lost: no member has this id, so
/// every candidate of the term is refused.
pub const VOTE_LOST: u64 = u64::MAX;
/// A term found behind damage counts only up to this much above the log's:
/// an entry's data may hold bytes that look like a record.
const TERM_JUMP_MAX: u64 = 1 << 20;
/// What a part of a record at its end needs of zeros to count as not
/// written: more than a whole record ends in by its format alone (the
/// length of an empty context), and than the mark of a cut has behind its
/// first byte.
const ZEROS_TELL: usize = HEADER_LEN + 8;
/// Written behind the mark of a cut, in the same write: never a record, so
/// a crash before the zeros that replace it cannot make the log go on with
/// an old record that happens to start there. Never zeros either, which
/// would look like a write cut short.
const STOP: [u8; HEADER_LEN] = [0xff; HEADER_LEN];

/// Recovery operation deferred to the next `tick` after `EMFILE`/`ENFILE`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RecoveryRetry {
    List,
    Open,
}

/// Progress of recovery.
#[derive(Default)]
pub(crate) struct Recovery {
    /// Segment names, ascending.
    names: Vec<u64>,
    /// Position in `names` of the segment being read.
    at: usize,
    /// Token sequence of the operation in flight.
    pending: Option<u64>,
    /// Operation waiting for the next `tick` after a descriptor shortage.
    retry: Option<RecoveryRetry>,
    /// The segment being read.
    scan: Option<Scan>,
    /// A `BEGIN` was applied (the first one sets the log's base).
    seen_begin: bool,
    /// Torn tail of the last segment: (segment, from, to).
    repair: Option<(u64, u64, u64)>,
    /// The last segment held no record at all: remove it.
    drop_empty: Option<(u64, FileId)>,
    /// The segments that go because the log is damaged before them.
    dropped: Vec<u64>,
    /// The newest term in whole records behind the end of the data, and
    /// the vote in it (0: none given).
    behind: (u64, u64),
    /// Whether the log is its group's only copy, by those records.
    behind_only_copy: Option<bool>,
    /// Offset where `cut` synced its `Boot(BOOT_CUT)` + `HardState` backup past the tail.
    backup_at: Option<u64>,
    /// The last segment ends inside its first records (`Scan::whole`).
    short_header: bool,
    /// Part of the last segment cannot be read.
    unread: bool,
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
    /// Read in `FINE_CHUNK`s up to here.
    fine_to: u64,
    /// The data ends here: what follows is searched for whole records.
    end: Option<u64>,
    /// Something but zeros follows the end.
    dirty: bool,
    /// The first bad record lacks a sector.
    lost: bool,
    /// A whole record follows the end.
    found: bool,
    /// The segment was synced up to here at least, by the records there.
    synced: u64,
    /// Part of the file cannot be read.
    unread: bool,
    /// Records applied from this segment.
    records: u64,
    /// All its first records are there (`RaftLog::header`).
    whole: bool,
}

impl Scan {
    fn new(name: u64, file: FileId, file_len: u64) -> Self {
        Self { name, file, file_len, buf: Vec::new(), pos: 0, buf_offset: 0, read_to: 0, asked: 0, fine_to: 0, end: None, dirty: false, lost: false, found: false, synced: 0, unread: false, records: 0, whole: false }
    }

    /// Forget consumed bytes so the buffer holds at most one partial record.
    fn compact(&mut self) {
        self.buf.drain(..self.pos);
        self.buf_offset += self.pos as u64;
        self.pos = 0;
    }

    /// The disk could not read the bytes asked for: they are read again in
    /// small parts, and a small part is damage.
    fn unreadable(&mut self) {
        if self.asked > FINE_CHUNK {
            self.fine_to = self.read_to + self.asked;
            return;
        }
        self.unread = true;
        self.end.get_or_insert(self.buf_offset + self.pos as u64);
        self.read_to += self.asked;
        self.buf.clear();
        self.pos = 0;
        self.buf_offset = self.read_to;
    }

    /// Search what follows the end of the data for whole records and note
    /// the newest term in them, up to `term_max`, in `behind`, and in
    /// `only_copy` what the newest one that tells says of that.
    fn search(&mut self, behind: &mut (u64, u64), only_copy: &mut Option<bool>, term_max: u64) -> Progress {
        let more = self.read_to < self.file_len;
        loop {
            // A record starts at most 3 bytes before its first byte that is
            // not zero (its length is never 0).
            let rest = self.buf.get(self.pos..).unwrap_or(&[]);
            let zeros = rest.iter().position(|b| *b != 0);
            self.dirty |= zeros.is_some();
            self.pos += zeros.unwrap_or(rest.len()).saturating_sub(3);
            let rest = self.buf.get(self.pos..).unwrap_or(&[]);
            let Some(h) = record::header(rest) else {
                return if more { Progress::NeedMore((HEADER_LEN - rest.len()) as u64) } else { Progress::End };
            };
            let total = HEADER_LEN + h.len.min(RECORD_MAX);
            let fits = self.buf_offset + (self.pos + total) as u64 <= self.file_len;
            if h.len == 0 || h.len > RECORD_MAX || !(1..=SYNCED).contains(&h.kind) || !fits {
                self.pos += 1;
                continue;
            }
            let Some(whole) = rest.get(..total) else {
                return Progress::NeedMore((total - rest.len()) as u64);
            };
            match record::crc_ok(&h, whole).then(|| record::decode(h.kind, &whole[HEADER_LEN..])) {
                Some(Ok(rec)) => {
                    self.found = true;
                    if let Record::Synced(to) = rec {
                        self.synced = self.synced.max(to.min(self.buf_offset + self.pos as u64));
                    }
                    *only_copy = tells_only_copy(&rec).or(*only_copy);
                    for (term, vote) in terms_of(&rec).filter(|(term, _)| *term <= term_max) {
                        if term > behind.0 || (term == behind.0 && vote != 0 && vote != VOTE_LOST) {
                            *behind = (term, vote);
                        }
                    }
                    self.pos += total;
                }
                _ => self.pos += 1,
            }
        }
    }
}

/// The bad record of these bytes at `offset` lacks one of its sectors, as a
/// write cut short does: a new log is zeros. A damaged record has them all.
/// Fewer than `end_tells` bytes in its last sector do not tell.
fn lost_sector(offset: u64, mut bytes: &[u8], end_tells: usize) -> bool {
    let mut to_next = (SECTOR - offset % SECTOR) as usize;
    while !bytes.is_empty() {
        let (part, rest) = bytes.split_at(to_next.min(bytes.len()));
        if (!rest.is_empty() || part.len() >= end_tells) && part.iter().all(|b| *b == 0) {
            return true;
        }
        (bytes, to_next) = (rest, SECTOR as usize);
    }
    false
}

/// The terms a record shows this member was in, with its vote in each if
/// the record tells (else `VOTE_LOST`).
fn terms_of(rec: &Record) -> impl Iterator<Item = (u64, u64)> + '_ {
    let (one, entries) = match rec {
        Record::HardState(hs) => (Some((hs.term, hs.vote)), &[][..]),
        Record::Begin { term, .. } | Record::Snapshot { term, .. } => (Some((*term, VOTE_LOST)), &[][..]),
        Record::Entries { entries, .. } => (None, &entries[..]),
        _ => (None, &[][..]),
    };
    one.into_iter().chain(entries.iter().map(|e| (e.term, VOTE_LOST)))
}

/// Whether the log is its group's only copy, if `rec` tells.
fn tells_only_copy(rec: &Record) -> Option<bool> {
    match rec {
        Record::Synced(_) => Some(true),
        Record::Boot { boot: BOOT_CUT, .. } => Some(false),
        Record::Conf { conf, .. } | Record::Snapshot { conf, .. } if !one_voter(conf) => Some(false),
        _ => None,
    }
}

/// What parsing the buffered bytes led to.
enum Progress {
    /// At least this many more bytes are needed.
    NeedMore(u64),
    /// The whole file was read.
    End,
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
            Ok(names) => {
                self.open_retries = 0;
                rec.names = parse_names(&names);
            }
            // No directory yet: a new, empty log.
            Err(IoError::NotFound) => {
                self.open_retries = 0;
            }
            Err(IoError::Os(n)) if is_fd_shortage(n) && self.open_retries < OPEN_FD_RETRIES_MAX => {
                self.open_retries += 1;
                rec.retry = Some(RecoveryRetry::List);
                self.recovery = Some(rec);
                self.events.push(LogEvent::FdShortage);
                return;
            }
            Err(e) => {
                self.fail(format!("cannot list {}: {e:?}", self.dir));
                return;
            }
        }
        self.next_segment(rec, out);
    }

    /// Retry a recovery `List` or `Open` that waited a tick after `EMFILE`/`ENFILE`.
    pub(crate) fn retry_recovery(&mut self, out: &mut Vec<Output>) {
        let Some(mut rec) = self.recovery.take() else { return };
        match rec.retry.take() {
            Some(RecoveryRetry::List) => {
                let token = self.next_token();
                rec.pending = Some(token.seq);
                out.push(Output::List { token, path: self.dir.clone() });
                self.recovery = Some(rec);
            }
            Some(RecoveryRetry::Open) => self.next_segment(rec, out),
            None => self.recovery = Some(rec),
        }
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
                self.open_retries = 0;
                let mut scan = Scan::new(name, file, len);
                if self.damage.is_some() {
                    // Behind the damage: only searched.
                    scan.end = Some(0);
                }
                rec.scan = Some(scan);
                self.scan_step(rec, out);
            }
            Err(IoError::Os(n)) if is_fd_shortage(n) && self.open_retries < OPEN_FD_RETRIES_MAX => {
                self.open_retries += 1;
                rec.retry = Some(RecoveryRetry::Open);
                self.recovery = Some(rec);
                self.events.push(LogEvent::FdShortage);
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
            Err(IoError::Os(n)) if UNREADABLE.contains(&n) => scan.unreadable(),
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
        let progress = match self.scan_records(&mut scan, &mut rec) {
            Ok(p) => p,
            Err(e) => {
                self.fail(e);
                return;
            }
        };
        match progress {
            Progress::End => self.end_segment(rec, scan, out),
            Progress::NeedMore(need) => {
                scan.compact();
                let left = scan.file_len.saturating_sub(scan.read_to);
                let len = if scan.read_to < scan.fine_to { FINE_CHUNK } else { need.max(READ_CHUNK) }.min(left);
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

    /// Apply every whole record in the buffer, up to the first bad one;
    /// search what follows it.
    fn scan_records(&mut self, scan: &mut Scan, rec: &mut Recovery) -> Result<Progress, String> {
        loop {
            if scan.end.is_some() {
                return Ok(scan.search(&mut rec.behind, &mut rec.behind_only_copy, self.state.hard.term.saturating_add(TERM_JUMP_MAX)));
            }
            let offset = scan.buf_offset + scan.pos as u64;
            let avail = scan.buf.get(scan.pos..).unwrap_or(&[]);
            let more = scan.read_to < scan.file_len;
            let Some(h) = record::header(avail) else {
                if more {
                    return Ok(Progress::NeedMore((HEADER_LEN - avail.len()) as u64));
                }
                (scan.end, scan.lost) = (Some(offset), true);
                continue;
            };
            let total = HEADER_LEN + h.len.min(RECORD_MAX + 1);
            if h.len > RECORD_MAX || offset + total as u64 > scan.file_len {
                (scan.end, scan.lost) = (Some(offset), h.len <= RECORD_MAX || lost_sector(offset, &avail[..HEADER_LEN], 1));
                continue;
            }
            if avail.len() < total {
                return Ok(Progress::NeedMore((total - avail.len()) as u64));
            }
            let whole = &avail[..total];
            if !record::crc_ok(&h, whole) {
                // Where the others have the entries, damage is guarded against
                // when in doubt. The only copy, which the records so far may
                // tell, would not start (`Synced` tells damage there). Without
                // a length it has no first byte on disk.
                let end_tells = if h.len == 0 || self.is_only_copy() { 1 } else { ZEROS_TELL };
                (scan.end, scan.lost) = (Some(offset), lost_sector(offset, whole, end_tells));
                continue;
            }
            let decoded = record::decode(h.kind, &whole[HEADER_LEN..])
                .map_err(|e| format!("segment {} at {offset}: {e}", scan.name))?;
            if scan.records == 0 {
                match decoded {
                    // Entries before it are missing.
                    Record::Begin { index, term } if rec.seen_begin && !self.state.continued_by(index, term) => {
                        scan.end = Some(offset);
                        continue;
                    }
                    Record::Begin { .. } => {}
                    _ => return Err(format!("segment {} does not start with BEGIN", scan.name)),
                }
            }
            scan.pos += total;
            scan.records += 1;
            scan.whole |= matches!(decoded, Record::Boot { .. });
            if !scan.whole && matches!(decoded, Record::Conf { .. }) && !self.segments.is_empty() {
                // The older segments said so already. One of these replaces
                // every later one, and the rest may be cut off.
                continue;
            }
            let loc = Location { seg: scan.name, offset, len: total as u64 };
            self.apply_recovered(decoded, loc, &mut rec.seen_begin)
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
                self.segment_says_so = false;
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
            Record::Applied(index) => self.state.applied = index,
            Record::Boot { boot, synced } => {
                (self.state.boot, self.state.synced) = (boot, synced);
                // Others had what was cut.
                self.state.only_copy &= boot != BOOT_CUT;
            }
            Record::Owed { below, marker } => self.state.owe_trim(below, marker),
            Record::Lower(index) => self.state.lower(index),
            Record::Synced(_) => (self.state.only_copy, self.segment_says_so) = (true, true),
        }
        Ok(())
    }

    fn end_segment(&mut self, mut rec: Box<Recovery>, mut scan: Scan, out: &mut Vec<Output>) {
        let mut at = scan.end.unwrap_or(scan.file_len);
        let is_last = rec.at + 1 == rec.names.len();
        rec.at += 1;
        if scan.unread && scan.records == 0 && !scan.found {
            // Not a bad spot: nothing of it can be read. It may be all
            // there once the disk answers again.
            self.fail(format!("cannot read segment {}", scan.name));
            return;
        }
        if self.damage.is_some() {
            rec.dropped.push(scan.name);
            out.push(Output::CloseFile { file: scan.file });
            self.next_segment(rec, out);
            return;
        }
        let cut_short = scan.lost && if self.was_only_copy(&rec) { scan.synced <= at } else { !scan.found };
        let damaged = scan.unread || if is_last { !cut_short } else { scan.dirty || scan.records == 0 };
        if damaged {
            let mut why = format!("segment {} is damaged at offset {at}", scan.name);
            if is_last && !scan.unread && self.state.boot != self.boot {
                why.push_str(", maybe by a power loss during a write");
            }
            self.damage = Some(why);
            if self.segments.is_empty() && !(scan.whole && self.state.can_start()) {
                // Damaged inside the first header: the log starts empty.
                let hard = HardState { commit: 0, ..self.state.hard.clone() };
                let only_copy = self.state.only_copy;
                self.state = LogState::default();
                (self.state.hard, self.state.only_copy) = (hard, only_copy);
                self.ram = RamTail::default();
                (scan.records, at) = (0, 0);
            }
        }
        if scan.records == 0 && !(damaged && scan.name == 1) {
            if damaged {
                rec.dropped.push(scan.name);
                out.push(Output::CloseFile { file: scan.file });
            } else {
                // Created but never written (crash right after creation).
                rec.drop_empty = Some((scan.name, scan.file));
            }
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
            (rec.short_header, rec.unread) = (!scan.whole, scan.unread);
            if damaged || scan.dirty {
                rec.repair = Some((scan.name, at, scan.file_len));
            }
        }
        self.next_segment(rec, out);
    }

    /// The log is damaged behind what was applied (see the module comment):
    /// it goes on from there with the newest term and vote it had, marked
    /// as cut. That is durable before anything behind it goes: a crash in
    /// between finds the damage again.
    fn cut(&mut self, rec: &mut Recovery) {
        let (term, vote) = rec.behind;
        let hard = &mut self.state.hard;
        let before = (hard.term, hard.vote);
        if term > hard.term || (term == hard.term && vote != 0) {
            (hard.term, hard.vote) = (term, vote);
        }
        // The damaged record(s) themselves may have held a vote in `hard.term`
        // with nothing valid behind them: never leave an open vote (`0`).
        if hard.term > 0 && hard.vote == 0 {
            hard.vote = VOTE_LOST;
        }
        let raised = (hard.term, hard.vote) != before;
        (self.state.boot, self.state.synced) = (BOOT_CUT, false);
        self.state.only_copy = false;
        let Some((seg, mut offset)) = self.segments.last().map(|s| (s.name, s.end)) else {
            self.create_segment(1);
            self.push_sync();
            return;
        };
        // If `seg` is the sole segment, still carries `Record::Synced`
        // (`segment_says_so`), and holds no live entries (`first == seg` and
        // `last < seg`), we cannot roll a newer segment (`last + 1 <= seg`):
        // rewrite `seg` from offset 0 without `Record::Synced`, backing up
        // `Boot(BOOT_CUT)` + `HardState` past the tail first (as for
        // `short_header`). Never rewrite when older segments precede `seg`, as
        // `seg` may hold divergent-overwrite entries (`state.points` pointing
        // into `seg`) or `Conf`/`Compact` records absent from older segments.
        if offset > 0
            && self.segment_says_so
            && self.segments.len() == 1
            && self.state.first == seg
            && self.state.last < seg
        {
            offset = 0;
            rec.short_header = true;
        }
        if offset == 0 {
            self.segment_says_so = false;
        }
        // From its start only if it is the group's first segment. The damage
        // may be inside its first records: then all but `Begin`. Else they
        // are there, and what came after them. A crash can leave any part of
        // the mark: it is known by the first record already.
        let mark = match (offset, rec.short_header) {
            (0, _) => self.header(seg),
            (_, true) => self.header(seg).split_off(1),
            (_, false) => vec![Record::Boot { boot: BOOT_CUT, synced: false }, Record::HardState(self.state.hard.clone())],
        };
        let mut data = Vec::new();
        mark.iter().for_each(|rec| record::write(&mut data, rec));
        let end = offset + data.len() as u64;
        if rec.repair.is_some() {
            data.extend_from_slice(&STOP);
        }
        if rec.unread {
            // A block that cannot be read cannot be written in part.
            let whole = (offset + data.len() as u64).next_multiple_of(BLOCK) - offset;
            data.resize(whole as usize, STOP[0]);
        }
        // Before overwriting `offset` in place, sync a backup (`Boot(BOOT_CUT)`
        // + `HardState`) past the damaged tail whenever a torn sector write of
        // `Mark` could otherwise destroy a raised/closed vote or overwrite the
        // damage before `Boot(BOOT_CUT)` lands (for example `short_header`,
        // where `Boot` must come last for `Scan::whole`). When `data` straddles
        // a sector boundary, also pre-poison the sectors past `offset`'s first
        // sector (or from `offset` when `rec.unread` starts on a block
        // boundary) with `STOP[0]` and sync before writing `mark`: then a torn
        // sector write of `Mark` that lands `mark` (or a prefix of it) without
        // a later sector can never expose an intact old record at a sector
        // boundary (including `end` itself when `end % SECTOR == 0`).
        if let Some((rseg, _, to)) = rec.repair.as_mut() {
            let stop_end = offset + data.len() as u64;
            let straddles = stop_end.saturating_sub(1) / SECTOR != offset / SECTOR;
            if *rseg == seg && (raised || rec.short_header || straddles) {
                let save = stop_end.max(*to).next_multiple_of(BLOCK);
                let mut backup = Vec::new();
                record::write(&mut backup, &Record::Boot { boot: BOOT_CUT, synced: false });
                record::write(&mut backup, &Record::HardState(self.state.hard.clone()));
                *to = save + backup.len() as u64;
                rec.backup_at = Some(save);
                self.steps.push_back(Step::Mark { seg, offset: save, data: backup, written: None });
                self.steps.push_back(Step::Sync { seg });
                if straddles {
                    let poison_from = if rec.unread && offset % BLOCK == 0 {
                        offset
                    } else {
                        (offset / SECTOR + 1) * SECTOR
                    };
                    let poison = vec![STOP[0]; (stop_end - poison_from) as usize];
                    self.steps.push_back(Step::Mark { seg, offset: poison_from, data: poison, written: None });
                    self.steps.push_back(Step::Sync { seg });
                }
            }
        }
        self.steps.push_back(Step::Mark { seg, offset, data, written: Some(end) });
        self.steps.push_back(Step::Sync { seg });
        if let Some(s) = self.segments.last_mut() {
            s.end = end;
        }
    }

    /// Whether nobody else has what was here, by the newest of all that is
    /// left of the log. Once `Boot(BOOT_CUT)` is already in the applied prefix,
    /// a stale pre-cut `Record::Synced` surviving behind `STOP` after a torn
    /// zero-fill cannot make the log an only copy again.
    fn was_only_copy(&self, rec: &Recovery) -> bool {
        self.only_copy || (self.state.boot != BOOT_CUT && rec.behind_only_copy.unwrap_or(self.state.only_copy))
    }

    fn finish_recovery(&mut self, mut rec: Recovery, out: &mut Vec<Output>) {
        if let Some(why) = self.damage.clone().filter(|_| self.was_only_copy(&rec)) {
            self.fail(format!("{why}, and nobody else has this group's newest writes"));
            return;
        }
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
        if self.damage.is_some() {
            self.cut(&mut rec);
        }
        let repaired = rec.repair.is_some();
        if let Some((seg, from, to)) = rec.repair {
            // The "truncating rewrite": nothing old may stay after the cut,
            // or a later crash could make it look like a newer record.
            let mut offset = self.segments.last().map_or(from, |s| s.end);
            // The bytes of `STOP` too, and whole blocks for those that
            // cannot be read.
            let to = to.max(offset + STOP.len() as u64).next_multiple_of(BLOCK);
            // If `cut` synced a backup past the tail at `save`, zero and sync
            // `[offset..save)` first so a torn zero-fill cannot erase `backup`
            // while pre-cut records ahead of it (e.g. `Record::Synced`) remain.
            if let Some(save) = rec.backup_at.filter(|&s| s > offset && s < to) {
                while offset < save {
                    let len = (save - offset).min(ZERO_CHUNK - offset % BLOCK);
                    self.steps.push_back(Step::Zero { seg, offset, len });
                    offset += len;
                }
                self.steps.push_back(Step::Sync { seg });
            }
            while offset < to {
                let len = (to - offset).min(ZERO_CHUNK - offset % BLOCK);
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
        self.queued_unsynced = !self.segments.is_empty();
        if rec.short_header && self.segments.len() > 1 && self.damage.is_none() {
            // Cut short as it was begun. The zeros behind it are synced first.
            self.push_sync();
            for rec in &self.header(0)[1..] {
                self.append(rec);
            }
        }
        self.doom_below(self.state.first);
        self.push_sync();
        self.need_sync = false;
        if !rec.dropped.is_empty() {
            self.steps.extend(rec.dropped.iter().map(|seg| Step::Remove { seg: *seg }));
            self.steps.push_back(Step::SyncDir);
        }
        // If the open segment still carries `Record::Synced` (`segment_says_so`)
        // after growing or cutting (`!is_only_copy`), roll a fresh segment
        // without `Record::Synced` now (after any dropped segments are removed
        // so the name cannot collide) so later damage to the old segment can
        // never hide that other copies exist.
        if self.segment_says_so && !self.is_only_copy() {
            if let Some(last) = self.segments.last() {
                if self.state.last >= last.name {
                    self.create_segment(self.state.last.saturating_add(1));
                    self.push_sync();
                }
            }
        }
        self.steps.push_back(Step::Recovered);
        self.evict();
        // If `Record::Lower` lowered the floor after earlier entries were
        // evicted from RAM, reload `[need, ram_first())` before `Recovered`
        // so synchronous `Storage::entries` reads over `(applied, committed]`
        // never fail with `LogTemporarilyUnavailable`.
        let floor = self.state.applied.min(self.state.hard.commit);
        let need = self.state.first.max(floor.saturating_add(1));
        if need <= self.state.last && need < self.ram_first() {
            self.waiting_reads.push_back(ReadJob::reload(need, self.ram_first()));
        }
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
