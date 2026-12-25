//! Warm segments and slices: what was written since the
//! last `Slice` leaves RAM and is appended to the group's open segment, an
//! immutable-once-closed file on the leader's disk.
//!
//! File `warm/<group>/<index:020>.seg` (index = log index of the slice that
//! opened it) is a sequence of records (see `codec`): one header, then per
//! slice, for each key that had something in RAM (in key key order, so the
//! bytes depend only on the log), the key record and the key's index run
//! (`runfile`), then outbox records. A new leader replays the log from the
//! snapshot and writes the same bytes at the same offsets.
//!
//! A key record holds the engine's entries that left RAM, as the engine
//! encodes them (new entries and changes to older ones since the last
//! slice). Update records go only into the
//! run (by pts). A record or run is found through the index, never by
//! walking records.
//!
//! The open segment closes after a slice with `close` (proposed before a
//! snapshot, so a snapshot point is always a segment boundary and every
//! record a snapshot refers to is in a closed file), at a `Freeze` (an
//! exported unit refers only to closed files) or once it passes
//! `SEGMENT_CLOSE_BYTES`. Closing appends a **trailer** record of fixed
//! size (`TRAILER_BYTES`): the length of everything before it, the number of
//! records and their CRC32C. A file without a valid trailer is open or
//! partial (a crashed leader's): never upload or serve it as closed
//! (`crate::segment`). The node uploads closed segments.
//!
//! Outbox records: with more than the group's `outbox_ram_cap` outbox entries
//! in RAM, a slice also moves the longest lists of them into the segment (see
//! `streams`). Each slice also prunes the dedup entries of keys whose
//! oldest entry left the dedup window.

use std::collections::VecDeque;

use plinth_core::cmd::{CoreCmd, HeldKey, RecordAt, RunFile, RunRef, Slice};
use plinth_core::engine::{CoreReply, Engine, StreamEntry};
use plinth_core::feed::{FeedMark, FeedPos};
use plinth_core::{GroupId, LogIndex, LogTime, StreamKey};
use plinth_wire::DecodeError;

use crate::core_apply::Ctx;

use crate::codec::*;
use crate::feed::{get_feed_pos, put_feed_pos, FeedBuf, FeedError, FeedTail};
use crate::hooks::ShellEngine;
use crate::outbox::Run;
use crate::streams::{entry_ram, fit_queue, get_held_entry, held_ram, put_held_entry, HeldDisk, HeldEntry, HeldMid, HeldSpill, OutboxTally, SpillRef, HELD_SHELL_MIN};
use crate::{Effects, FileRead, FileWrite, State};

/// The open segment closes after the slice that takes it past this size.
pub(crate) const SEGMENT_CLOSE_BYTES: u64 = 256 << 20;
/// One slice moves about this many outbox entries, or this many bytes of
/// them: a few milliseconds. The next one goes on.
const SLICE_SPILL_ENTRIES: usize = 8_192;
const SLICE_SPILL_BYTES: usize = 4 << 20;

/// Most outbox entries in one outbox record.
const SPILL_RECORD_ENTRIES: usize = 4096;
/// An outbox record stops growing past this many bytes of entries.
const SPILL_RECORD_BYTES: usize = 4 << 20;
/// The same for a record of held entries, which goes through the log when it
/// is read back.
const HELD_RECORD_BYTES: usize = 512 << 10;

pub(crate) const REC_SEG_HEADER: u8 = 20;
const REC_SEG_OUTBOX: u8 = 22;
pub(crate) const REC_SEG_TRAILER: u8 = 23;
// 24 is `feed::REC_FEED`.
const REC_SEG_HELD: u8 = 25;
const SEG_MAGIC: &[u8; 4] = b"MSWS";
const TRAILER_MAGIC: &[u8; 4] = b"MSWE";
const SEG_VERSION: u8 = 8;
/// Trailer payload: tag, magic, version, length, records, CRC.
const TRAILER_PAYLOAD: usize = 1 + 4 + 1 + 8 + 8 + 4;
/// Size of the trailer that ends every closed segment (a framed record).
pub const TRAILER_BYTES: usize = FRAME_HEADER + TRAILER_PAYLOAD;

/// What the trailer of a closed segment states.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SegmentEnd {
    /// Bytes before the trailer (the file is `len + TRAILER_BYTES` long).
    pub len: u64,
    /// Records before the trailer (the header included).
    pub records: u64,
    /// CRC32C of the bytes before the trailer.
    pub crc: u32,
}

impl SegmentEnd {
    pub(crate) fn payload(&self) -> Vec<u8> {
        let mut p = Vec::with_capacity(TRAILER_PAYLOAD);
        put_u8(&mut p, REC_SEG_TRAILER);
        p.extend_from_slice(TRAILER_MAGIC);
        put_u8(&mut p, SEG_VERSION);
        put_u64(&mut p, self.len);
        put_u64(&mut p, self.records);
        put_u32(&mut p, self.crc);
        p
    }

    /// The trailer in `tail` (exactly the last `TRAILER_BYTES` of a file of
    /// `file_len` bytes), if it is one and states that length. Does not
    /// check the CRC of the rest (`segment_closed` does).
    pub(crate) fn from_tail(tail: &[u8], file_len: u64) -> Option<Self> {
        if tail.len() != TRAILER_BYTES {
            return None;
        }
        let payload = one_record(tail).ok()?;
        let mut d = Dec::new(payload);
        if d.u8().ok()? != REC_SEG_TRAILER || &d.array::<4>().ok()? != TRAILER_MAGIC || d.u8().ok()? != SEG_VERSION {
            return None;
        }
        let end = Self { len: d.u64().ok()?, records: d.u64().ok()?, crc: d.u32().ok()? };
        d.finish().ok()?;
        (end.len.checked_add(TRAILER_BYTES as u64) == Some(file_len)).then_some(end)
    }
}

/// The trailer of a whole segment file, if the file is a complete closed
/// segment: a valid trailer whose length and CRC match the bytes before it.
pub(crate) fn segment_closed(file: &[u8]) -> Option<SegmentEnd> {
    let split = file.len().checked_sub(TRAILER_BYTES)?;
    let (body, tail) = file.split_at(split);
    let end = SegmentEnd::from_tail(tail, file.len() as u64)?;
    (crc32c::crc32c(body) == end.crc && end.records >= 1).then_some(end)
}

/// What the segment header record `payload` says of the segments before
/// it: the position after the last feed record or mark in them (segment 0:
/// none). A feed reader that arrives without having read up to there
/// notices so that a segment is missing: the stores and folders its next
/// segment is looked up in may have lost it. `None` if `payload` is no
/// segment's header.
pub fn fed_before(payload: &[u8]) -> Option<FeedPos> {
    let mut d = Dec::new(payload);
    if d.u8().ok()? != REC_SEG_HEADER || &d.array::<4>().ok()? != SEG_MAGIC || d.u8().ok()? != SEG_VERSION {
        return None;
    }
    // The segment's own group, name and time.
    d.array::<24>().ok()?;
    get_feed_pos(&mut d).ok()
}

/// Bytes at a segment file's start that hold its header record whole.
pub const SEG_HEAD_BYTES: usize = 512;

/// True if `file`, a segment file's first bytes (`SEG_HEAD_BYTES`), says
/// that no feed record lies before the segment after the one at `read` (0:
/// none at all): a reader that read that one goes on here. False if one
/// does, and if the header is damaged or not all there: nothing is known.
pub fn follows(file: &[u8], read: LogIndex) -> bool {
    let header = crate::feed::next_frame(file, 0).and_then(Result::ok);
    header.and_then(|h| fed_before(h.payload)).is_some_and(|before| before.last.index <= read)
}

/// The segment slices append to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OpenSeg {
    /// Its name: the log index of the slice that opened it.
    pub index: LogIndex,
    /// Bytes written so far.
    pub len: u64,
    /// Records written so far (the header included).
    pub records: u64,
    /// CRC32C of the bytes written so far.
    pub crc: u32,
}

/// Payload of an outbox record: entries of one stream, consecutive.
pub fn outbox_payload<C: ItemCodec>(stream: StreamKey, entries: &[StreamEntry<C::Item>]) -> Vec<u8> {
    let mut out = Vec::new();
    put_u8(&mut out, REC_SEG_OUTBOX);
    put_stream_key(&mut out, stream);
    put_vec(&mut out, entries, put_entry::<C>);
    out
}

/// An outbox record frame: its stream and entries.
pub type OutboxFrame<I> = (StreamKey, Vec<StreamEntry<I>>);

/// Decode an outbox record frame read at a `SpillRef`.
pub fn outbox_from_frame<C: ItemCodec>(bytes: &[u8]) -> Result<OutboxFrame<C::Item>, DecodeError> {
    let payload = one_record(bytes)?;
    let mut d = Dec::new(payload);
    if d.u8()? != REC_SEG_OUTBOX {
        return Err(DecodeError::Invalid("not an outbox record"));
    }
    let stream = get_stream_key(&mut d)?;
    let entries = d.vec("outbox", ENTRY_SHELL_MIN + C::MIN_BYTES, get_entry::<C>)?;
    d.finish()?;
    Ok((stream, entries))
}

/// Decode a record of held entries read at a `HeldSpill`.
pub(crate) fn held_from_frame<C: ItemCodec>(bytes: &[u8]) -> Result<Vec<HeldEntry<C::Item>>, DecodeError> {
    let mut d = Dec::new(one_record(bytes)?);
    if d.u8()? != REC_SEG_HELD {
        return Err(DecodeError::Invalid("not a record of held entries"));
    }
    let entries = d.vec("held", HELD_SHELL_MIN + C::MIN_BYTES, get_held_entry::<C>)?;
    d.finish()?;
    Ok(entries)
}

/// Position of one record in a warm segment file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct WarmRef {
    /// Group that wrote the segment (imported keys point into another group's files).
    pub group: GroupId,
    /// The segment (named by the log index of the slice that opened it).
    pub seg: LogIndex,
    /// Byte offset of the record frame.
    pub offset: u64,
    /// Length of the record frame.
    pub len: u32,
}

impl WarmRef {
    /// The location of a copy still in RAM: it has no record yet. Only its
    /// facts are used (`StoredMsg::idx_copy` in `prepare`); never read.
    pub const UNWRITTEN: WarmRef = WarmRef { group: GroupId(0), seg: LogIndex(0), offset: 0, len: 0 };

    /// Append the location.
    pub fn encode(&self, out: &mut Vec<u8>) {
        put_u64(out, self.group.0);
        put_index(out, self.seg);
        put_u64(out, self.offset);
        put_u32(out, self.len);
    }
    /// Read a location (`encode`).
    pub fn decode(d: &mut Dec<'_>) -> Result<Self, DecodeError> {
        Ok(Self { group: GroupId(d.u64()?), seg: get_index(d)?, offset: d.u64()?, len: d.u32()? })
    }

    /// The record a carried run names (`cmd::CarriedFile::record`).
    pub fn of(r: &plinth_core::cmd::RecordAt) -> Self {
        WarmRef { group: r.group, seg: r.seg, offset: r.offset, len: r.len }
    }

    /// The read of the record.
    pub(crate) fn read(&self) -> FileRead {
        FileRead { path: segment_path(self.group, self.seg), offset: self.offset, len: self.len, keep: false }
    }

    /// The same location for a command.
    pub(crate) fn record_at(&self) -> RecordAt {
        RecordAt { group: self.group, seg: self.seg, offset: self.offset, len: self.len }
    }
}

/// A record an engine appends to a segment (`SegmentWriter::add`).
pub trait SegRecord {
    /// The payload, tag first.
    fn encode(&self, out: &mut Vec<u8>);
}

/// Longest warm segment path: `warm/`, a u64 group (20 digits), `/`, 20 digits, `.seg`.
const SEGMENT_PATH_MAX: usize = 5 + 20 + 1 + 20 + 4;

/// Relative path of a warm segment, `warm/<group>/<index in 20 digits>.seg`,
/// in one allocation of its final size. Every warm read makes one, so its
/// digits are written directly: `write!` costs several times as much.
pub fn segment_path(group: GroupId, seg: LogIndex) -> String {
    let mut path = String::with_capacity(SEGMENT_PATH_MAX);
    path.push_str("warm/");
    push_digits(&mut path, group.0, 1);
    path.push('/');
    push_digits(&mut path, seg.0, 20);
    path.push_str(".seg");
    path
}

/// Append `n` in decimal, padded with zeros to `width` (at most 20) digits.
fn push_digits(out: &mut String, mut n: u64, width: usize) {
    let mut digits = [b'0'; 20];
    let mut used = 0;
    for d in digits.iter_mut().rev() {
        if n == 0 && used >= width {
            break;
        }
        *d = b'0' + (n % 10) as u8;
        n /= 10;
        used += 1;
    }
    // Digits are always text.
    out.push_str(digits.get(20 - used..).and_then(|d| std::str::from_utf8(d).ok()).unwrap_or_default());
}

/// Appends one slice to a segment.
pub struct SegmentWriter {
    group: GroupId,
    index: LogIndex,
    /// File offset of `bytes`.
    base: u64,
    /// Records and CRC of the bytes before `base`.
    base_records: u64,
    base_crc: u32,
    bytes: Vec<u8>,
    /// Records in `bytes` (the header included).
    frames: u64,
    /// The file offsets of the last record or run added: what the feed
    /// entries after it usually attach from (`feed`).
    last: (u64, u64),
    /// Key records, runs and outbox records added (the header not).
    records: usize,
    /// The step's feed entries not yet in a record (`feed`), lent by the
    /// group's shell.
    feed: FeedBuf,
    /// The log entry whose apply writes the step: its index and term, for
    /// its feed records.
    step: (LogIndex, u64),
    /// A feed record with entries is among `bytes` (`FileWrite::fed`).
    fed: bool,
    /// Where the step's last feed record with entries ends, if it wrote one.
    last_feed_end: Option<u64>,
    /// The step's feed records to keep in RAM in their wire form
    /// (`keep_tail`).
    tail: Option<KeptTail>,
    /// The step is full once `bytes` reaches this length (`full`).
    budget: usize,
}

/// What a writer gathers of a step's feed records for `FileWrite::tail`.
struct KeptTail {
    /// `FeedTail::from`.
    from: u64,
    /// The records' frames (file offset, length).
    frames: Vec<(u64, u32)>,
    /// The bytes their wire form takes (`FeedBuf::wire_len`).
    wire_len: usize,
}

impl SegmentWriter {
    /// Start segment `index`, a group's first (its header first).
    pub fn new(group: GroupId, index: LogIndex, time: LogTime) -> Self {
        Self::after(group, index, time, FeedPos::default())
    }

    /// Start segment `index` (its header first); `before` is where the last
    /// feed record of the segments before it ends (`fed_before`).
    pub fn after(group: GroupId, index: LogIndex, time: LogTime, before: FeedPos) -> Self {
        let mut payload = Vec::new();
        put_u8(&mut payload, REC_SEG_HEADER);
        payload.extend_from_slice(SEG_MAGIC);
        put_u8(&mut payload, SEG_VERSION);
        put_u64(&mut payload, group.0);
        put_index(&mut payload, index);
        put_time(&mut payload, time);
        put_feed_pos(&mut payload, &before);
        let mut bytes = Vec::new();
        put_record(&mut bytes, &payload);
        Self { group, index, base: 0, base_records: 0, base_crc: 0, bytes, frames: 1, last: (0, 0), records: 0, feed: FeedBuf::default(), step: (index, 0), fed: false, last_feed_end: None, tail: None, budget: usize::MAX }
    }

    /// Continue the open segment `seg`.
    pub(crate) fn resume(group: GroupId, seg: OpenSeg) -> Self {
        Self {
            group,
            index: seg.index,
            base: seg.len,
            base_records: seg.records,
            base_crc: seg.crc,
            bytes: Vec::new(),
            frames: 0,
            last: (0, 0),
            records: 0,
            feed: FeedBuf::default(),
            step: (seg.index, 0),
            fed: false,
            last_feed_end: None,
            tail: None,
            budget: usize::MAX,
        }
    }

    /// Lend the step its feed buffer (`State::slice_now`), for the log
    /// entry `(index, term)` whose apply writes the step; `take_feed` gives
    /// it back.
    pub(crate) fn lend_feed(&mut self, buf: FeedBuf, index: LogIndex, term: u64) {
        self.feed = buf;
        self.step = (index, term);
    }

    /// Keep the step's feed records in RAM in the wire form readers are
    /// sent, for the readers at the group's end (`FileWrite::tail`); `from`
    /// is `FeedTail::from`.
    pub(crate) fn keep_tail(&mut self, from: u64) {
        self.tail = Some(KeptTail { from, frames: Vec::new(), wire_len: 0 });
    }

    /// The feed buffer, back to the shell.
    pub(crate) fn take_feed(&mut self) -> FeedBuf {
        std::mem::take(&mut self.feed)
    }

    /// True if the group's feed is on: an engine skips building its feed
    /// entries when it is off.
    pub fn feed_on(&self) -> bool {
        self.feed.on
    }

    /// Add one feed entry for this step: the engine's `bytes`, opaque to
    /// plinth, and `attach`, byte ranges (file offset, length) of records
    /// this step wrote; best of the last one, just added: a reader that
    /// must read them from the file reads whole records, from the step's
    /// start if they are of an earlier one. The step's entries go into feed
    /// records after the records they attach, each record costing a reader
    /// at most `FEED_RECORD_MAX` bytes with what it attaches: an entry that
    /// does not fit beside the entries gathered so far first writes them
    /// as a record (`crate::feed`). Does nothing if the feed is off.
    /// Refused if a range is empty or outside the step's bytes so far, or
    /// if the entry alone is over the cap (`FeedError`).
    pub fn feed(&mut self, attach: &[(u64, u32)], bytes: &[u8]) -> Result<(), FeedError> {
        if !self.feed.on {
            return Ok(());
        }
        let step = (self.base, self.len());
        let cost = FeedBuf::check(step, attach, bytes)?;
        let in_last = |&(offset, len): &(u64, u32)| offset >= self.last.0 && offset + u64::from(len) <= self.last.1;
        let span = (!attach.is_empty()).then(|| if attach.iter().all(in_last) { self.last } else { step });
        if !self.feed.room_for(cost, span) {
            self.write_feed(false);
        }
        self.feed.push(cost, span, attach, bytes);
        Ok(())
    }

    /// Bytes this writer added (its step, header included).
    pub(crate) fn step_len(&self) -> usize {
        self.bytes.len()
    }

    /// The segment's length after this writer's bytes.
    fn len(&self) -> u64 {
        self.base.saturating_add(self.bytes.len() as u64)
    }

    /// The length the segment would have once the step's last feed record
    /// is written (`end_step`, which writes one whenever the feed is on).
    pub(crate) fn len_after_feed(&self) -> u64 {
        let feed = if self.feed.on { (FRAME_HEADER + self.feed.payload_len()) as u64 } else { 0 };
        self.len().saturating_add(feed)
    }

    /// True if the step wrote a record or gathered a feed entry.
    pub(crate) fn step_wrote(&self) -> bool {
        self.has_records() || self.feed.has_entries()
    }

    /// End the step: with the feed on, write its last feed record, the
    /// entries not yet in one, or none (a *mark*); `closing` if the step
    /// closes the segment. Every step that writes to a segment ends so
    /// (`State::slice_now`), so a reader that passed the step's bytes has
    /// passed a record of its entry: its position never lies past a step
    /// it holds no mark of.
    pub(crate) fn end_step(&mut self, closing: bool) {
        if self.feed.on {
            self.write_feed(closing);
        }
    }

    /// Write the gathered feed entries as one record (none: a mark).
    fn write_feed(&mut self, closing: bool) {
        let (index, term) = self.step;
        let entries = self.feed.has_entries();
        let mut feed = std::mem::take(&mut self.feed);
        let wire = feed.wire_len();
        let at = self.add_frame(|out| feed.drain_into(out, index, term, closing));
        self.feed = feed;
        // A mark has nothing to send: it wakes no reader and starts no tail.
        if entries {
            self.fed = true;
            self.last_feed_end = Some(at.offset + u64::from(at.len));
        }
        if let Some(t) = &mut self.tail {
            t.frames.push((at.offset, at.len));
            t.wire_len += wire;
        }
    }

    /// Make room for `n` more bytes at once (a slice knows about how much
    /// it writes), so the buffer does not grow step by step.
    /// Room for `n` more bytes. The step's buffer comes from the buffer
    /// pool (the runtime gives it back once written), so a busy group's
    /// slices reuse one allocation instead of growing and faulting in a
    /// new one every step.
    pub(crate) fn reserve(&mut self, n: usize) {
        let want = self.bytes.len() + n;
        if self.bytes.capacity() < want {
            let mut b = plinth_core::buf::take(want);
            b.extend_from_slice(&self.bytes);
            plinth_core::buf::recycle(std::mem::replace(&mut self.bytes, b));
        }
    }

    /// The segment as it stands after this writer's bytes.
    pub fn open_seg(&self) -> OpenSeg {
        OpenSeg {
            index: self.index,
            len: self.base.saturating_add(self.bytes.len() as u64),
            records: self.base_records.saturating_add(self.frames),
            crc: crc32c::crc32c_append(self.base_crc, &self.bytes),
        }
    }

    /// End the segment: append its trailer. Nothing may follow. `s` is
    /// `open_seg()` as the caller already has it (the CRC of the
    /// slice's bytes is computed once, not again here).
    pub(crate) fn close(&mut self, s: OpenSeg) {
        debug_assert_eq!(s, self.open_seg(), "the segment as it stands");
        let end = SegmentEnd { len: s.len, records: s.records, crc: s.crc };
        put_record(&mut self.bytes, &end.payload());
    }

    /// Append an engine's record, encoded in place; returns its position.
    pub fn add<R: SegRecord>(&mut self, rec: &R) -> WarmRef {
        self.add_with(|o| rec.encode(o))
    }

    /// Append one record; returns its position.
    fn add_payload(&mut self, payload: &[u8]) -> WarmRef {
        self.add_with(|o| o.extend_from_slice(payload))
    }

    /// Append one record whose payload `put` writes; returns its position.
    pub(crate) fn add_with(&mut self, put: impl FnOnce(&mut Vec<u8>)) -> WarmRef {
        let at = self.add_frame(put);
        self.last = (at.offset, at.offset + u64::from(at.len));
        at
    }

    fn add_frame(&mut self, put: impl FnOnce(&mut Vec<u8>)) -> WarmRef {
        let at = self.bytes.len() as u64;
        put_record_with(&mut self.bytes, put);
        let len = u32::try_from(self.bytes.len() as u64 - at).unwrap_or(u32::MAX);
        self.frames += 1;
        self.records += 1;
        WarmRef { group: self.group, seg: self.index, offset: self.base + at, len }
    }

    /// Append one run that `put` encodes whole (it writes its own frame,
    /// `runfile::encode_slice`); returns where it is and what `put`
    /// returned.
    pub fn add_run_with<T>(&mut self, put: impl FnOnce(&mut Vec<u8>) -> T) -> (RunRef, T) {
        let start = self.bytes.len() as u64;
        let facts = put(&mut self.bytes);
        let len = self.bytes.len() as u64 - start;
        self.last = (self.base + start, self.base + start + len);
        self.frames += 1;
        self.records += 1;
        (RunRef { file: RunFile::Warm { group: self.group, seg: self.index }, offset: self.base + start, len }, facts)
    }

    /// Bytes appended by this writer.
    pub fn written(&self) -> usize {
        self.bytes.len()
    }

    /// The step is full once it adds `n` more bytes (`full`): it always
    /// takes at least one unit, so every slice makes progress.
    pub(crate) fn set_budget(&mut self, n: usize) {
        self.budget = self.bytes.len().saturating_add(n);
    }

    /// True once the step wrote its budget (the group's `slice_step_bytes`): a
    /// slice stops adding units, and the next slice writes the rest.
    pub fn full(&self) -> bool {
        self.bytes.len() >= self.budget
    }

    /// True if a record or run was added.
    pub(crate) fn has_records(&self) -> bool {
        self.records > 0
    }

    /// The bytes to write at `base` (not closing the file). `open` is
    /// `open_seg()` as the caller has it (before a `close`): the file's CRC
    /// extends its CRC over the trailer only, if one was added.
    pub fn finish(self, open: OpenSeg) -> FileWrite {
        debug_assert!(open.len >= self.base && open.len - self.base <= self.bytes.len() as u64, "open_seg of this writer");
        let body = usize::try_from(open.len - self.base).unwrap_or(self.bytes.len()).min(self.bytes.len());
        let crc = crc32c::crc32c_append(open.crc, &self.bytes[body..]);
        let tail = self.tail.and_then(|t| FeedTail::of_step(self.group, self.index, t.from, &self.bytes, self.base, &t.frames, t.wire_len));
        FileWrite { path: segment_path(self.group, self.index), offset: self.base, bytes: self.bytes, close: false, crc, fed: self.fed, tail }
    }
}

impl<E: ShellEngine> State<E> {
    /// The `Slice` to propose at leader time `now`, if one is due: something
    /// waits in RAM and `tune.slice_ms` passed since the last slice (or
    /// `tune.slice_bytes` wait, or the last slice stopped at its budget),
    /// or the outbox is over its RAM cap (a slice then moves thousands of
    /// entries, so this is not often), or a key's dedup entries expired.
    pub(crate) fn due_slice_impl(&self, now: LogTime, interval: bool) -> Option<E::Cmd> {
        let pending = self.eng.slice_pending(&self.sh).0;
        // A pass under way always gets its next slice, which may find
        // nothing left (the units moved away) and end it.
        let due = self.slice_more() || self.spill_due() || (pending && (interval || self.slice_big())) || (interval && self.eng.slice_timers_due(&self.sh, now));
        due.then(|| CoreCmd::Slice(Slice { close: false }).into())
    }

    /// True if `tune.slice_bytes` wait in RAM for a slice.
    pub(crate) fn slice_big(&self) -> bool {
        self.eng.slice_pending(&self.sh).1 as u64 >= self.sh.tune.slice_bytes
    }

    /// True if the group has more outbox entries in RAM than its cap. O(1):
    /// streams are group state, so a slice may always spill.
    pub(crate) fn spill_due(&self) -> bool {
        self.sh.outbox.tally.over_cap()
    }

    pub(crate) fn apply_slice(&mut self, ctx: Ctx, s: &Slice, fx: &mut Effects<E>) -> CoreReply {
        // A slice that cannot run in this batch leaves the data for the
        // next one; nothing is lost.
        self.slice_now(ctx, s.close, fx);
        self.sh.prune_streams();
        Ok(())
    }

    /// True if a slice in the batch at `index`, to write what waits, would
    /// have to open a segment although an earlier step of the same batch closed
    /// one: under the name `index` a second time, or with records of the log
    /// entry that the closed one ends with. A feed reader that lacks a segment
    /// learns that from the one after it, which names the last log entry with a
    /// record before it: no two segments may hold records of one entry.
    fn slice_blocked(&self, index: LogIndex) -> bool {
        let closed_now = self.sh.opened_at == index || self.sh.last_fed.last.index == index;
        self.sh.seg.is_none() && closed_now && (self.eng.slice_pending(&self.sh).0 || self.spill_due())
    }

    /// Write one slice: active keys with data in RAM move it to the open
    /// segment (opened here if none), with their index runs, in key order;
    /// then outbox entries over their cap; then expired dedup entries are
    /// pruned. A slice that is not closing stops adding keys at the group's
    /// `slice_step_bytes` (`SegmentWriter::full`) and leaves the rest
    /// to the next one (`slice_more`); together they are one pass, which
    /// writes each key once. Closes the segment if `close` or if it grew
    /// past `SEGMENT_CLOSE_BYTES`.
    ///
    /// Returns false, changing nothing, if it would need to open a segment in
    /// a batch that closed one (`slice_blocked`): segments are named by batch
    /// index, and a name must never get a second content.
    pub(crate) fn slice_now(&mut self, ctx: Ctx, close: bool, fx: &mut Effects<E>) -> bool {
        if self.slice_blocked(ctx.index) {
            return false;
        }
        let mut seg = match self.sh.seg {
            Some(open) => SegmentWriter::resume(self.sh.group, open),
            None => SegmentWriter::after(self.sh.group, ctx.index, ctx.time, self.sh.last_fed),
        };
        let mut feed = std::mem::take(&mut self.sh.feed);
        feed.on = self.sh.group_tune.feed;
        // The step's feed records land in the same buffer: room for as
        // much as the last step's, so the buffer does not grow (a copy of
        // the whole step so far) inside the slice.
        // At least as much as the last step wrote: the engine's estimate
        // may be short, and a step that outgrows its buffer copies itself.
        seg.reserve((self.eng.slice_pending(&self.sh).1 + feed.room_hint()).max(self.sh.step_bytes));
        if self.sh.feed_tails && feed.on {
            // No feed record with entries lies between the segment's last
            // one and the step (marks may); in a segment the step opens,
            // none lies before it.
            let from = match self.sh.feed_end {
                _ if seg.base == 0 => 0,
                Some((s, end)) if s == seg.index => end,
                _ => seg.len(),
            };
            seg.keep_tail(from);
        }
        seg.lend_feed(feed, ctx.index, ctx.term);
        if !close {
            seg.set_budget(self.sh.group_tune.slice_step_bytes as usize);
        }
        let start = close || !self.sh.slice_more;
        self.sh.slice_more = self.eng.slice_units(&mut self.sh, ctx.time, &mut seg, start);
        self.spill_outbox(&mut seg);
        self.eng.slice_after(&mut self.sh, ctx.time);
        let close = close || seg.len_after_feed() >= SEGMENT_CLOSE_BYTES;
        // A step that writes nothing ends without a record, unless it
        // closes the open segment: then its mark precedes the trailer.
        let before = self.sh.last_fed;
        if seg.step_wrote() || (close && self.sh.seg.is_some()) {
            seg.end_step(close);
            if seg.feed_on() {
                self.sh.last_fed = FeedPos { group: self.sh.group, seg: seg.index, offset: seg.len(), last: FeedMark { index: ctx.index, term: ctx.term } };
            }
        }
        if let Some(end) = seg.last_feed_end {
            self.sh.feed_end = Some((seg.index, end));
        }
        self.sh.feed = seg.take_feed();
        self.sh.step_bytes = seg.step_len();
        // Index walks of the keys sliced start over: `add_run` bumped their
        // `walk_gen`; other keys' walks go on.
        if !seg.has_records() {
            // Nothing written: only a close of an open segment is reported
            // (its trailer).
            if close {
                if let Some(o) = self.sh.seg.take() {
                    let mut w = SegmentWriter::resume(self.sh.group, o);
                    w.close(o);
                    let mut file = w.finish(o);
                    file.close = true;
                    fx.files.push(file);
                }
            }
            return true;
        }
        if self.sh.seg.is_none() {
            self.sh.opened_at = ctx.index;
            self.sh.opened = Some((ctx.index, before));
        }
        let open = seg.open_seg();
        if close {
            seg.close(open);
        }
        let mut file = seg.finish(open);
        file.close = close;
        self.sh.seg = (!close).then_some(open);
        fx.files.push(file);
        true
    }

    /// With more outbox entries in RAM than the group's cap, move the longest
    /// lists of them into `seg` until half the cap is left. Stops after
    /// `SLICE_SPILL_ENTRIES`; the rest moves at the next slice, which is due
    /// at once (`spill_more`).
    fn spill_outbox(&mut self, seg: &mut SegmentWriter) {
        self.sh.spill_more = false;
        if !self.sh.outbox.tally.over_cap() {
            return;
        }
        let start = seg.written();
        let mut moved = 0;
        for run in self.sh.outbox.runs() {
            if self.sh.outbox.tally.spilled_enough() {
                return;
            }
            if let Run::HeldNext(key) = run {
                moved += self.spill_held_next(key, seg, start, moved);
                if self.sh.outbox.tally.spilled_enough() {
                    return;
                }
                if moved >= SLICE_SPILL_ENTRIES || seg.written() - start >= SLICE_SPILL_BYTES {
                    self.sh.spill_more = self.sh.outbox.tally.over_cap();
                    return;
                }
                continue;
            }
            loop {
                if moved >= SLICE_SPILL_ENTRIES || seg.written() - start >= SLICE_SPILL_BYTES {
                    self.sh.spill_more = self.sh.outbox.tally.over_cap();
                    return;
                }
                let n = match run {
                    Run::Stream(key) => self.spill_stream(key, seg),
                    Run::Held(key) => self.spill_held(key, seg),
                    Run::HeldBounced(key) => self.spill_held_bounced(key, seg),
                    Run::HeldMid(key) => self.spill_held_mid(key, seg),
                    Run::HeldNext(_) => 0,
                };
                if n == 0 {
                    break;
                }
                moved += n;
            }
        }
        self.sh.spill_more = self.sh.outbox.tally.over_cap();
    }

    /// Move the first RAM entries of stream `key` into one record; returns
    /// how many. A spilled entry keeps no source key (`OutEntry::src`): a unit
    /// frozen later counts the spilled part of every stream as its own
    /// (`unit_marks`).
    fn spill_stream(&mut self, key: StreamKey, seg: &mut SegmentWriter) -> usize {
        let outbox = &mut self.sh.outbox;
        let Some(st) = outbox.streams.out.get_mut(&key) else { return 0 };
        let slack_before = st.queue_slack();
        let mut bytes = 0;
        let fits = |e: &&crate::streams::OutEntry<_>| {
            let before = bytes;
            bytes += entry_ram(&e.entry);
            before < SPILL_RECORD_BYTES
        };
        let n = st.entries.iter().take(SPILL_RECORD_ENTRIES).take_while(fits).count();
        let chunk: Vec<StreamEntry<<E as Engine>::Item>> = st.entries.drain(..n).map(|e| e.entry).collect();
        let (Some(first), Some(last)) = (chunk.first().map(|e| e.seq), chunk.last().map(|e| e.seq)) else { return 0 };
        let at = seg.add_payload(&outbox_payload::<E>(key, &chunk));
        st.spilled.push_back(SpillRef { first, last, at });
        st.fit();
        outbox.slack = outbox.slack.saturating_sub(slack_before).saturating_add(st.queue_slack());
        outbox.bytes = outbox.bytes.saturating_sub(chunk.iter().map(entry_ram).sum());
        let dst = (key.dst_dc, key.dst_group);
        outbox.tally.sub_ram(dst, n);
        outbox.tally.add_disk(dst, n as u64);
        outbox.tally.add_seg(&at);
        n
    }

    /// Move the first entries that wait last under held key `key`
    /// (`Held::later`) into one record; returns how many. They lose their
    /// group: it may be another one when they come back.
    fn spill_held(&mut self, key: HeldKey, seg: &mut SegmentWriter) -> usize {
        let outbox = &mut self.sh.outbox;
        let Some(h) = outbox.streams.held.get_mut(&key) else { return 0 };
        spill_held_queue::<E>(&mut h.later, &mut h.disk, &mut outbox.bytes, &mut outbox.slack, &mut outbox.tally, seg)
    }

    /// Move the oldest bounced RAM entries under held key `key`
    /// (`Held::bounced`) into one record appended to `Held::bounced_disk`.
    fn spill_held_bounced(&mut self, key: HeldKey, seg: &mut SegmentWriter) -> usize {
        let outbox = &mut self.sh.outbox;
        let Some(h) = outbox.streams.held.get_mut(&key) else { return 0 };
        spill_held_queue::<E>(&mut h.bounced, &mut h.bounced_disk, &mut outbox.bytes, &mut outbox.slack, &mut outbox.tally, seg)
    }

    /// Move front RAM entries of `Held::next` into `mid` disk records (up to
    /// the slice's spill budget), keeping remaining `next` entries behind them.
    fn spill_held_next(&mut self, key: HeldKey, seg: &mut SegmentWriter, start: usize, already_moved: usize) -> usize {
        let outbox = &mut self.sh.outbox;
        let Some(h) = outbox.streams.held.get_mut(&key) else { return 0 };
        let mut d = HeldDisk::default();
        let mut moved = 0;
        while !outbox.tally.spilled_enough()
            && already_moved + moved < SLICE_SPILL_ENTRIES
            && seg.written() - start < SLICE_SPILL_BYTES
        {
            let n = spill_held_queue::<E>(&mut h.next, &mut d, &mut outbox.bytes, &mut outbox.slack, &mut outbox.tally, seg);
            if n == 0 {
                break;
            }
            moved += n;
        }
        if moved > 0 {
            let rest = std::mem::take(&mut h.next);
            h.push_mid_ram_front(rest);
            h.push_mid_disk_front(d);
            h.normalize_mid();
        }
        moved
    }

    /// Move entries from the longest RAM run in `Held::mid` into its preceding
    /// `HeldMid::Disk` run.
    fn spill_held_mid(&mut self, key: HeldKey, seg: &mut SegmentWriter) -> usize {
        let outbox = &mut self.sh.outbox;
        let Some(h) = outbox.streams.held.get_mut(&key) else { return 0 };
        let Some((idx, _)) = h
            .mid
            .iter()
            .enumerate()
            .filter_map(|(i, p)| match p {
                HeldMid::Ram(q) if !q.is_empty() => Some((i, q.len())),
                _ => None,
            })
            .max_by_key(|&(i, len)| (len, std::cmp::Reverse(i)))
        else {
            return 0;
        };
        let mut d = HeldDisk::default();
        let n = match &mut h.mid[idx] {
            HeldMid::Ram(q) => spill_held_queue::<E>(q, &mut d, &mut outbox.bytes, &mut outbox.slack, &mut outbox.tally, seg),
            HeldMid::Disk(_) => return 0,
        };
        if n == 0 {
            return 0;
        }
        let empty = matches!(&h.mid[idx], HeldMid::Ram(q) if q.is_empty());
        if let Some(HeldMid::Disk(prev)) = idx.checked_sub(1).and_then(|i| h.mid.get_mut(i)) {
            prev.append(&mut d);
            if empty {
                h.mid.remove(idx);
                if matches!((h.mid.get(idx - 1), h.mid.get(idx)), (Some(HeldMid::Disk(_)), Some(HeldMid::Disk(_)))) {
                    if let Some(HeldMid::Disk(mut next_d)) = h.mid.remove(idx) {
                        if let Some(HeldMid::Disk(prev)) = h.mid.get_mut(idx - 1) {
                            prev.append(&mut next_d);
                        }
                    }
                }
                h.normalize_mid();
            }
        } else {
            if empty {
                h.mid[idx] = HeldMid::Disk(d);
            } else {
                h.mid.insert(idx, HeldMid::Disk(d));
            }
            h.normalize_mid();
        }
        n
    }
}

/// Move up to `SPILL_RECORD_ENTRIES` / `HELD_RECORD_BYTES` from the front of
/// `q` into one `REC_SEG_HELD` record in `seg`, appending its `HeldSpill` onto
/// `disk`.
fn spill_held_queue<E: ShellEngine>(
    q: &mut VecDeque<HeldEntry<<E as Engine>::Item>>,
    disk: &mut HeldDisk,
    bytes: &mut usize,
    slack: &mut usize,
    tally: &mut OutboxTally,
    seg: &mut SegmentWriter,
) -> usize {
    let mut entries = Vec::new();
    let mut n = 0;
    while n < SPILL_RECORD_ENTRIES && entries.len() < HELD_RECORD_BYTES {
        let Some(mut e) = q.pop_front() else { break };
        *bytes = bytes.saturating_sub(held_ram(&e));
        tally.sub_held(&e);
        tally.add_held_disk(e.to.dc, 1);
        disk.add(&e);
        e.group = None;
        put_held_entry::<E>(&mut entries, &e);
        n += 1;
    }
    if n == 0 {
        return 0;
    }
    fit_queue(q);
    let at = seg.add_with(|out| {
        put_u8(out, REC_SEG_HELD);
        put_len(out, n);
        out.extend_from_slice(&entries);
    });
    disk.records.push_back(HeldSpill { at, entries: n as u32 });
    *slack = slack.saturating_add(std::mem::size_of::<HeldSpill>());
    tally.add_seg(&at);
    tally.sub_spillable(n);
    n
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tiny::{Note, Notes};
    use plinth_core::{Key, DcId, StreamSeq};

    /// A tiny record: a tag and some bytes.
    #[derive(Clone, Debug, PartialEq, Eq)]
    struct Blob(Vec<u8>);

    const REC_BLOB: u8 = 99;

    impl SegRecord for Blob {
        fn encode(&self, out: &mut Vec<u8>) {
            put_u8(out, REC_BLOB);
            out.extend_from_slice(&self.0);
        }
    }

    /// The blob in a frame read at a `WarmRef`.
    fn blob_of(frame: &[u8]) -> Result<Blob, DecodeError> {
        let payload = one_record(frame)?;
        match payload.split_first() {
            Some((&REC_BLOB, rest)) => Ok(Blob(rest.to_vec())),
            _ => Err(DecodeError::Invalid("not a blob")),
        }
    }

    #[test]
    fn segment_paths_fit_their_first_allocation() {
        assert_eq!(segment_path(GroupId(3), LogIndex(42)), "warm/3/00000000000000000042.seg");
        let longest = segment_path(GroupId(u64::MAX), LogIndex(u64::MAX));
        assert_eq!(longest.len(), SEGMENT_PATH_MAX);
        assert_eq!(longest.capacity(), SEGMENT_PATH_MAX);
        // Every digit count, against the formatter.
        for n in (0..20).map(|e| 10u64.pow(e)).flat_map(|p| [p - 1, p, p + 7]).chain([u64::MAX - 1, u64::MAX]) {
            assert_eq!(segment_path(GroupId(n), LogIndex(n)), format!("warm/{n}/{n:020}.seg"));
        }
    }

    /// A step's room comes from the buffer pool: a written step's buffer,
    /// given back, is the next step's (no new allocation), and what was
    /// written before the reserve stays.
    #[test]
    fn a_step_reserves_from_the_buffer_pool_and_keeps_its_bytes() {
        let mut w = SegmentWriter::new(GroupId(7), LogIndex(9), LogTime(10));
        let head = w.bytes.clone();
        w.reserve(100_000);
        assert_eq!(w.bytes, head);
        assert_eq!(w.bytes.capacity(), 128 << 10, "a pooled size");
        let ptr = w.bytes.as_ptr();
        w.add(&Blob(vec![1; 1_000]));
        let open = w.open_seg();
        plinth_core::buf::recycle(w.finish(open).bytes);
        let mut next = SegmentWriter::new(GroupId(7), LogIndex(20), LogTime(30));
        next.reserve(100_000);
        assert_eq!(next.bytes.as_ptr(), ptr, "the written step's buffer again");
        // Room already there: nothing changes.
        next.reserve(10);
        assert_eq!(next.bytes.as_ptr(), ptr);
    }

    #[test]
    fn records_round_trip_through_appended_segments() {
        let rec = Blob(b"one record".to_vec());
        let mut w = SegmentWriter::new(GroupId(7), LogIndex(9), LogTime(10));
        let at = w.add(&rec);
        let open = w.open_seg();
        let first = w.finish(open);
        assert_eq!((first.path.as_str(), first.offset, first.close), ("warm/7/00000000000000000009.seg", 0, false));
        let frame = &first.bytes[at.offset as usize..at.offset as usize + at.len as usize];
        assert_eq!(blob_of(frame).unwrap(), rec);
        // A frame cut short or from the header is refused.
        assert!(blob_of(&frame[..frame.len() - 1]).is_err());
        assert!(blob_of(&first.bytes[..at.offset as usize]).is_err());
        // The next slice appends: positions are file offsets.
        let len = first.bytes.len() as u64;
        // The first slice wrote the header and one record.
        let open = OpenSeg { index: LogIndex(9), len, records: 2, crc: crc32c::crc32c(&first.bytes) };
        let mut w = SegmentWriter::resume(GroupId(7), open);
        assert!(!w.has_records());
        let at2 = w.add(&rec);
        assert_eq!(at2.offset, len);
        let open = w.open_seg();
        let second = w.finish(open);
        assert_eq!(second.offset, len);
        let mut file = first.bytes.clone();
        file.extend_from_slice(&second.bytes);
        let frame = &file[at2.offset as usize..at2.offset as usize + at2.len as usize];
        assert_eq!(blob_of(frame).unwrap(), rec);
    }

    #[test]
    fn a_run_written_whole_is_placed_and_counted_like_a_record() {
        // A resumed segment: the run's position is a file offset, its
        // length what `put` wrote, and it counts as one record.
        let open = OpenSeg { index: LogIndex(9), len: 100, records: 3, crc: 0 };
        let mut w = SegmentWriter::resume(GroupId(7), open);
        let (at, got) = w.add_run_with(|out| {
            put_record(out, b"run");
            out.len()
        });
        assert_eq!(at, RunRef { file: RunFile::Warm { group: GroupId(7), seg: LogIndex(9) }, offset: 100, len: got as u64 });
        assert!(w.has_records());
        let next = w.add(&Blob(vec![1]));
        assert_eq!(next.offset, 100 + got as u64);
        assert_eq!(w.open_seg().records, 5);
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "the segment as it stands")]
    fn a_close_with_a_stale_segment_state_is_caught() {
        // `close` takes the state the caller computed; an old one
        // would write a wrong trailer.
        let mut w = SegmentWriter::new(GroupId(7), LogIndex(9), LogTime(10));
        let stale = w.open_seg();
        w.add(&Blob(vec![1]));
        w.close(stale);
    }

    #[test]
    fn only_a_closed_segment_has_a_valid_trailer() {
        let rec = Blob(vec![1, 2, 3]);
        let mut w = SegmentWriter::new(GroupId(7), LogIndex(9), LogTime(10));
        w.add(&rec);
        let open = w.open_seg();
        let first = w.finish(open);
        // The file's CRC comes with it.
        assert_eq!(first.crc, crc32c::crc32c(&first.bytes));
        let mut file = first.bytes;
        // Open: no trailer.
        assert_eq!(segment_closed(&file), None);
        assert_eq!((open.len, open.records, open.crc), (file.len() as u64, 2, crc32c::crc32c(&file)));
        // A second slice appends, then the segment closes.
        let mut w = SegmentWriter::resume(GroupId(7), open);
        w.add(&rec);
        let before = w.open_seg();
        w.close(before);
        let second = w.finish(before);
        file.extend_from_slice(&second.bytes);
        // Whole file, trailer included.
        assert_eq!(second.crc, crc32c::crc32c(&file));
        let end = segment_closed(&file).expect("closed");
        assert_eq!(end, SegmentEnd { len: before.len, records: 3, crc: crc32c::crc32c(&file[..before.len as usize]) });
        assert_eq!(file.len(), before.len as usize + TRAILER_BYTES);
        let tail = &file[file.len() - TRAILER_BYTES..];
        assert_eq!(SegmentEnd::from_tail(tail, file.len() as u64), Some(end));
        assert_eq!(SegmentEnd::from_tail(tail, file.len() as u64 + 1), None, "another length");
        // Cut short, grown, or changed anywhere: not a closed segment.
        assert_eq!(segment_closed(&file[..file.len() - 1]), None);
        let mut longer = file.clone();
        longer.push(0);
        assert_eq!(segment_closed(&longer), None);
        for i in [0, 20, file.len() - TRAILER_BYTES - 1, file.len() - 5] {
            let mut bad = file.clone();
            bad[i] ^= 1;
            assert_eq!(segment_closed(&bad), None, "byte {i}");
        }
        assert_eq!(segment_closed(&[]), None);
        // The trailer is not an engine or outbox record.
        assert!(blob_of(tail).is_err() && outbox_from_frame::<Notes>(tail).is_err());
    }

    #[test]
    fn a_kept_step_carries_its_feed_records_in_their_wire_form() {
        use plinth_core::feed::{FeedItem, FeedMark, FeedPos, FeedRecord};
        let mut w = feeding(true);
        let header = w.len();
        w.keep_tail(header);
        let a = w.add(&Blob(b"first".to_vec()));
        let b = w.add(&Blob(b"second".to_vec()));
        w.feed(&[(a.offset, a.len), (b.offset + 2, 3)], b"one").unwrap();
        w.feed(&[(b.offset, b.len)], b"two").unwrap();
        w.end_step(false);
        let end = w.last_feed_end.expect("a feed record");
        let file = { let o = w.open_seg(); w.finish(o) };
        let tail = file.tail.as_ref().expect("kept");
        assert_eq!((tail.group, tail.seg, tail.from, tail.end()), (GroupId(7), LogIndex(9), header, end));
        assert_eq!(tail.records.len(), 1, "the step's one feed record");
        let r = tail.records[0];
        assert_eq!((r.at, r.end), (b.offset + u64::from(b.len), end));
        let at = |off: u64, len: u32| file.bytes[off as usize..off as usize + len as usize].to_vec();
        let mark = FeedMark { index: LogIndex(12), term: 4 };
        let after = FeedPos { group: GroupId(7), seg: LogIndex(9), offset: end, last: mark };
        assert_eq!(tail.after(&r), after);
        let want = FeedRecord {
            mark,
            closing: false,
            after,
            items: vec![
                FeedItem { bytes: b"one".to_vec(), attached: vec![at(a.offset, a.len), at(b.offset + 2, 3)] },
                FeedItem { bytes: b"two".to_vec(), attached: vec![at(b.offset, b.len)] },
            ],
        };
        let bytes = &tail.bytes.as_slice()[r.wire.0..r.wire.1];
        assert_eq!(plinth_wire::FeedRecordRef::parse(bytes).map(|r| r.to_record()), Ok(want), "what a reader is sent, byte for byte");
        assert!(tail.ram_bytes() >= bytes.len());
    }

    /// Attachments larger than the record's frame: the kept bytes are
    /// taken once at their wire size (the pool's bucket for it), not
    /// regrown from a guess.
    #[test]
    fn a_kept_steps_buffer_is_sized_once_for_its_attachments() {
        let mut w = feeding(true);
        let header = w.len();
        w.keep_tail(header);
        let body = w.add(&Blob(vec![7; 300 << 10]));
        w.feed(&[(body.offset, body.len)], b"one").unwrap();
        w.feed(&[(body.offset, body.len)], b"two").unwrap();
        w.end_step(false);
        let file = { let o = w.open_seg(); w.finish(o) };
        let tail = file.tail.as_ref().expect("kept");
        let len = tail.bytes.as_slice().len();
        assert!(len > 2 * (300 << 10), "both entries carry the body: {len}");
        assert_eq!(tail.bytes.capacity(), len.next_power_of_two(), "one buffer of the pool, never regrown");
    }

    #[test]
    fn a_step_keeps_nothing_unless_asked_or_when_it_cannot() {
        use crate::feed::FEED_TAIL_MAX;
        const { assert!(10 * plinth_core::limits::FEED_RECORD_MAX / 2 > FEED_TAIL_MAX) };
        let step = |keep: Option<u64>, attach_header: bool, big: bool| {
            let mut w = feeding(true);
            if let Some(from) = keep {
                w.keep_tail(from);
            }
            let a = w.add(&Blob(vec![1; 8]));
            w.feed(&[(a.offset, a.len)], b"x").unwrap();
            if big {
                // Ten entries of half a record each: past FEED_TAIL_MAX together.
                for _ in 0..10 {
                    let b = w.add(&Blob(vec![2; plinth_core::limits::FEED_RECORD_MAX / 2]));
                    w.feed(&[(b.offset, b.len)], b"y").unwrap();
                }
            }
            if attach_header {
                w.feed(&[(0, 4)], b"z").unwrap();
            }
            w.end_step(false);
            { let o = w.open_seg(); w.finish(o) }
        };
        assert!(step(Some(0), false, false).tail.is_some());
        assert!(step(None, false, false).tail.is_none(), "not asked");
        assert!(step(Some(0), false, true).tail.is_none(), "past FEED_TAIL_MAX");
        assert!(step(Some(0), true, false).tail.is_some(), "the header is in the step's bytes");
        // A step without feed records keeps nothing.
        let mut quiet = feeding(true);
        quiet.keep_tail(0);
        quiet.add(&Blob(b"unit".to_vec()));
        quiet.end_step(false);
        assert!({ let o = quiet.open_seg(); quiet.finish(o) }.tail.is_none());
    }

    /// A writer of segment 9 with the feed on.
    fn feeding(on: bool) -> SegmentWriter {
        let mut w = SegmentWriter::new(GroupId(7), LogIndex(9), LogTime(10));
        w.lend_feed(FeedBuf::new(on), LogIndex(12), 4);
        w
    }

    #[test]
    fn a_step_writes_its_feed_record_last_and_counts_it() {
        use crate::feed::tests::read_record;
        use crate::feed::{next_frame, FeedHead, REC_FEED};
        let mut w = feeding(true);
        assert!(w.feed_on());
        let a = w.add(&Blob(b"first".to_vec()));
        let b = w.add(&Blob(b"second".to_vec()));
        w.feed(&[(a.offset, a.len), (b.offset + 2, 3)], b"entry one").unwrap();
        w.feed(&[], b"entry two").unwrap();
        let predicted = w.len_after_feed();
        w.end_step(true);
        let open = w.open_seg();
        assert_eq!(open.len, predicted, "the size check before the record is exact");
        assert_eq!(open.records, 4, "header, two records, the feed record");
        let file = w.finish(open);
        let at = (b.offset + b.len as u64) as usize;
        let f = next_frame(&file.bytes, at).unwrap().unwrap();
        assert_eq!(f.at + f.frame.len(), file.bytes.len(), "the feed record is the step's last");
        assert_eq!(f.payload[0], REC_FEED);
        let (head, entries) = read_record(f.payload, at as u64).unwrap();
        assert_eq!(head, FeedHead { index: LogIndex(12), term: 4, closing: true, entries: 2 });
        assert_eq!(entries.len(), 2);
        let (off, len) = entries[0].0[1];
        assert_eq!(&file.bytes[off as usize..off as usize + len as usize], &file.bytes[b.offset as usize + 2..b.offset as usize + 5]);
        assert_eq!((&entries[0].1[..], &entries[1].1[..]), (&b"entry one"[..], &b"entry two"[..]));
        // The engine's record is not mistaken for a feed record, nor the reverse.
        assert!(blob_of(f.frame).is_err());
        assert!(read_record(one_record(&file.bytes[a.offset as usize..(a.offset + a.len as u64) as usize]).unwrap(), a.offset).is_err());
    }

    #[test]
    fn a_step_past_the_record_cap_writes_several_records_and_only_the_last_closes() {
        use crate::feed::tests::read_record;
        use crate::feed::{next_frame, put_wire_record, FeedHead, REC_FEED};
        use plinth_core::limits::FEED_RECORD_MAX;
        let mut w = feeding(true);
        // Each entry attaches a record of about a quarter of the cap.
        let quarter = vec![7; FEED_RECORD_MAX / 4];
        let mut attached = Vec::new();
        for i in 0..9u32 {
            let a = w.add(&Blob(quarter.clone()));
            attached.push((a.offset, a.len));
            w.feed(&[(a.offset, a.len)], &i.to_le_bytes()).unwrap();
        }
        let predicted = w.len_after_feed();
        w.end_step(true);
        let open = w.open_seg();
        assert_eq!(open.len, predicted, "the size check before the last record is exact");
        assert!(w.take_feed().bytes.capacity() > 0, "the buffer keeps its capacity");
        let file = w.finish(open);
        let mut at = 0;
        let mut records = Vec::new();
        while let Some(f) = next_frame(&file.bytes, at) {
            let f = f.unwrap();
            if f.payload[0] == REC_FEED {
                let (head, read) = read_record(f.payload, f.at as u64).unwrap();
                let mut wire = Vec::new();
                put_wire_record(&mut wire, f.payload, (GroupId(7), LogIndex(9)), (f.at as u64, (f.at + f.frame.len()) as u64), |_, _| None, &mut Vec::new()).unwrap();
                assert!(wire.len() <= FEED_RECORD_MAX, "record at {at} is sent as {} bytes", wire.len());
                let entries: Vec<(u32, (u64, u32))> = read.iter().map(|e| (u32::from_le_bytes(e.1[..].try_into().unwrap()), e.0[0])).collect();
                records.push((head, entries));
            }
            at = f.at + f.frame.len();
        }
        assert_eq!(at, file.bytes.len());
        // Three entries fit a record beside its head; the fourth starts the next.
        let sizes: Vec<usize> = records.iter().map(|r| r.1.len()).collect();
        assert_eq!(sizes, vec![3, 3, 3]);
        let heads: Vec<FeedHead> = records.iter().map(|r| r.0).collect();
        let head = |closing| FeedHead { index: LogIndex(12), term: 4, closing, entries: 3 };
        assert_eq!(heads, vec![head(false), head(false), head(true)], "one (index, term); only the last closes");
        let all: Vec<(u32, (u64, u32))> = records.into_iter().flat_map(|r| r.1).collect();
        let expect: Vec<(u32, (u64, u32))> = (0..9).zip(attached).collect();
        assert_eq!(all, expect, "every entry once, in order, with its attachment");
    }

    #[test]
    fn an_entry_over_the_record_cap_is_refused_and_leaves_the_step_as_it_was() {
        use plinth_core::limits::FEED_RECORD_MAX;
        let mut w = feeding(true);
        let a = w.add(&Blob(vec![1; FEED_RECORD_MAX]));
        let before = w.open_seg();
        // What a reader is sent: the record's wire head, the entry's counts
        // and lengths, and every byte it attaches.
        let head = plinth_wire::RECORD_HEAD_BYTES;
        let cost = head + 8 + 4 + a.len as usize;
        assert_eq!(w.feed(&[(a.offset, a.len)], b""), Err(FeedError::TooLarge { cost }));
        assert_eq!(w.feed(&[], &vec![0; FEED_RECORD_MAX]), Err(FeedError::TooLarge { cost: head + 8 + FEED_RECORD_MAX }));
        w.end_step(false);
        let mark = (FRAME_HEADER + crate::feed::FEED_HEAD_BYTES) as u64;
        assert_eq!((w.open_seg().len, w.open_seg().records), (before.len + mark, before.records + 1), "only the step's mark");
        // With the feed off, nothing is checked.
        let mut off = feeding(false);
        assert_eq!(off.feed(&[], &vec![0; FEED_RECORD_MAX]), Ok(()));
    }

    #[test]
    fn a_step_without_feed_calls_writes_a_mark_and_with_the_feed_off_writes_no_feed_record() {
        use crate::feed::{feed_head, next_frame, FeedHead, FEED_HEAD_BYTES};
        // The feed off: dropped entries, no record.
        let mut w = feeding(false);
        assert!(!w.feed_on());
        let a = w.add(&Blob(vec![1]));
        w.feed(&[(a.offset, a.len)], b"dropped").unwrap();
        let before = w.open_seg();
        assert_eq!(w.len_after_feed(), before.len);
        assert!(w.step_wrote());
        w.end_step(false);
        assert_eq!(w.open_seg(), before);
        assert!(!w.take_feed().has_entries());
        // The feed on: a mark, the step's entry and no entries, after the step's records.
        let mut w = feeding(true);
        assert!(!w.step_wrote(), "the header alone");
        w.add(&Blob(vec![1]));
        let before = w.open_seg();
        let mark = (FRAME_HEADER + FEED_HEAD_BYTES) as u64;
        assert_eq!(w.len_after_feed(), before.len + mark);
        w.end_step(true);
        assert_eq!(w.open_seg().len, before.len + mark);
        let f = next_frame(&w.bytes, before.len as usize).unwrap().unwrap();
        assert_eq!(f.payload.len(), FEED_HEAD_BYTES);
        assert_eq!(feed_head(f.payload).unwrap(), FeedHead { index: LogIndex(12), term: 4, closing: true, entries: 0 });
        let open = w.open_seg();
        let file = w.finish(open);
        assert!(!file.fed, "a mark wakes no reader");
        assert_eq!(file.tail, None);
    }

    #[test]
    fn a_write_says_whether_it_holds_a_feed_record() {
        let mut w = feeding(true);
        let a2 = w.add(&Blob(vec![1]));
        w.feed(&[(a2.offset, a2.len)], b"x").unwrap();
        w.end_step(false);
        let open = w.open_seg();
        assert!(w.finish(open).fed);
    }

    #[test]
    fn feed_attachments_outside_the_step_are_refused() {
        let mut w = feeding(true);
        let a = w.add(&Blob(vec![1, 2]));
        let end = a.offset + a.len as u64;
        assert_eq!(w.feed(&[(end, 1)], b"x"), Err(FeedError::OutOfStep { offset: end, len: 1 }));
        assert_eq!(w.feed(&[(a.offset, 0)], b"x"), Err(FeedError::OutOfStep { offset: a.offset, len: 0 }));
        let before = w.open_seg();
        w.end_step(false);
        let mark = (FRAME_HEADER + crate::feed::FEED_HEAD_BYTES) as u64;
        assert_eq!((w.open_seg().len, w.open_seg().records), (before.len + mark, before.records + 1), "refused calls add no entry: the step's mark alone");
        // A resumed segment's ranges are file offsets, of this step's bytes only.
        let mut r = SegmentWriter::resume(GroupId(7), OpenSeg { index: LogIndex(9), len: 100, records: 3, crc: 0 });
        r.lend_feed(FeedBuf::new(true), LogIndex(12), 4);
        assert_eq!(r.feed(&[(90, 10)], b"x"), Err(FeedError::OutOfStep { offset: 90, len: 10 }));
        let b = r.add(&Blob(vec![1, 2]));
        assert_eq!(r.feed(&[(b.offset, b.len)], b"x"), Ok(()));
        assert_eq!(r.feed(&[(b.offset, b.len + 1)], b"x"), Err(FeedError::OutOfStep { offset: b.offset, len: b.len + 1 }));
    }

    /// A feed record names the whole records its entries attach from: the
    /// last one's, or the step's from its start if an entry reaches back,
    /// and never a span wider than a reader reads at once.
    #[test]
    fn a_feed_record_names_the_records_it_attaches_from() {
        use crate::feed::{checked_records, next_frame, put_wire_record, FEED_SPAN_MAX, REC_FEED};
        let spans = |w: SegmentWriter| {
            let base = w.base;
            let open = w.open_seg();
            let bytes = w.finish(open).bytes;
            let (mut at, mut out) = (0, Vec::new());
            while let Some(f) = next_frame(&bytes, at) {
                let f = f.unwrap();
                if f.payload[0] == REC_FEED {
                    let mut holes = Vec::new();
                    put_wire_record(&mut Vec::new(), f.payload, (GroupId(7), LogIndex(9)), (base + f.at as u64, u64::MAX), |_, _| None, &mut holes).unwrap();
                    holes.dedup_by_key(|h| h.span);
                    assert!(holes.len() <= 1, "one span a record");
                    for h in &holes {
                        assert!(checked_records(&bytes[(h.span.0 - base) as usize..(h.span.1 - base) as usize]), "whole records");
                    }
                    out.push(holes.first().map(|h| h.span));
                }
                at += f.frame.len();
            }
            out
        };
        let resumed = || {
            let mut w = SegmentWriter::resume(GroupId(7), OpenSeg { index: LogIndex(9), len: 100, records: 3, crc: 0 });
            w.lend_feed(FeedBuf::new(true), LogIndex(12), 4);
            w
        };
        let whole = |r: WarmRef| (r.offset, r.offset + u64::from(r.len));
        // Parts of the last record; an entry without any; two records.
        let mut w = resumed();
        w.add(&Blob(vec![1; 9]));
        let b = w.add(&Blob(vec![2; 40]));
        w.feed(&[(b.offset + 10, 3), (b.offset + 20, 5)], b"x").unwrap();
        w.feed(&[], b"none").unwrap();
        let c = w.add(&Blob(vec![3; 40]));
        w.feed(&[(c.offset, c.len)], b"y").unwrap();
        w.end_step(false);
        assert_eq!(spans(w), vec![Some((whole(b).0, whole(c).1))]);
        // One that reaches back: from the step's start.
        let mut w = resumed();
        let a = w.add(&Blob(vec![1; 9]));
        let b = w.add(&Blob(vec![2; 40]));
        w.feed(&[(a.offset, a.len), (b.offset, b.len)], b"x").unwrap();
        w.end_step(false);
        assert_eq!(spans(w), vec![Some((100, whole(b).1))]);
        // Entries far apart, by a run that is not the feed's: two records,
        // the second still of the last record alone.
        let mut w = resumed();
        let a = w.add(&Blob(vec![1; 9]));
        w.feed(&[(a.offset, a.len)], b"x").unwrap();
        w.add(&Blob(vec![0; FEED_SPAN_MAX as usize]));
        let b = w.add(&Blob(vec![2; 40]));
        w.feed(&[(b.offset, b.len)], b"y").unwrap();
        w.feed(&[(b.offset + 9, 4)], b"z").unwrap();
        w.end_step(false);
        assert_eq!(spans(w), vec![Some(whole(a)), Some(whole(b))]);
        // A mark names none.
        let mut w = resumed();
        w.add(&Blob(vec![1]));
        w.end_step(true);
        assert_eq!(spans(w), vec![None]);
    }

    #[test]
    fn outbox_record_round_trip() {
        let stream = StreamKey { src_dc: DcId(1), src_group: GroupId(1), dst_dc: DcId(2), dst_group: GroupId(2) };
        let entries: Vec<StreamEntry<Note>> =
            (1..=3).map(|i| StreamEntry { seq: StreamSeq(i), key: Key::new(0, 2), item: Note(i as u32), unblocks: i == 2 }).collect();
        let mut w = SegmentWriter::new(GroupId(7), LogIndex(9), LogTime(10));
        let at = w.add_payload(&outbox_payload::<Notes>(stream, &entries));
        let open = w.open_seg();
        let file = w.finish(open);
        let frame = &file.bytes[at.offset as usize..at.offset as usize + at.len as usize];
        assert_eq!(outbox_from_frame::<Notes>(frame).unwrap(), (stream, entries));
        assert!(outbox_from_frame::<Notes>(&frame[..frame.len() - 1]).is_err());
    }
}
