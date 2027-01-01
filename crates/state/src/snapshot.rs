//! Incremental snapshots, restore, and the helper-side file
//! functions behind [`crate::snapfile`].
//!
//! A snapshot file is a sequence of records (see `codec`):
//! `header, global..., (key | tombstone)..., end`.
//! - `global` is everything outside keys (vshards with their streams and
//!   outbox, cursors, the newest batch time), written whole in every file.
//!   The outbox may be long, so it is cut into records of `GLOBAL_PART`
//!   bytes. Records with the positions of the outbox follow (`Positions`,
//!   encoded a few at a time); the last one says so.
//! - key records are the keys changed since the previous snapshot, in key
//!   order; a tombstone is a key removed since then (release, dropped import).
//! - `end` repeats the covered log index and counts the key records.
//!
//! The header names the log index the file covers and the index its changes
//! start after (`since`; 0 for a file holding every key). A chain of files
//! restores the whole state only if the first starts at 0 and each later one
//! starts at or below the index of the one before: restore and merge refuse
//! any other chain (a delta alone, or a missing delta, would silently drop
//! the keys changed only in the files left out).
//!
//! The engine writes deltas; the helper merges a base and its deltas into a
//! new base (`merge_files`), streaming, because each file's keys are sorted
//! by key and a key record's key is readable without decoding the key.
//! Restoring a base and then each delta in order gives the same state as
//! restoring the merged base.
//!
//! A restored base (`regroup_file`) is a base of the 1-voter group restored
//! from another group's chain: its header names the new group and also the
//! old one, since the side part at its index is the old group's file.
//!
//! Copy-on-write: `snapshot_begin` takes the dirty set; keys changed before
//! `snapshot_next` reaches them are encoded as they were (see `store`), so a
//! snapshot is exactly the state as of `snapshot_begin`, written in slices
//! between batches.

use std::io::{Read, Write};

use plinth_core::config::{FollowerApply, GroupTune};
use plinth_core::feed::FeedPos;
use plinth_core::{DcId, DirEpoch, GroupId, Key, LeftKey, LogIndex, LogTime, VShardId};
use plinth_wire::DecodeError;

use crate::cache::{Evict, SnapFileId};
use crate::codec::*;
use crate::hooks::{ShellEngine, SideTag};
use crate::positions::Positions;
use crate::store::{BKey, Unit, WholeStep};
use crate::streams::VShard;
use crate::{CursorState, State};

pub(crate) const REC_HEADER: u8 = 1;
pub(crate) const REC_GLOBAL: u8 = 2;
pub(crate) const REC_KEY: u8 = 3;
pub(crate) const REC_TOMB: u8 = 4;
pub(crate) const REC_END: u8 = 5;

const SNAP_MAGIC: &[u8; 4] = b"MSSN";
// The format version, the only one read.
const SNAP_VERSION: u8 = 25;
/// Bytes of the global part in one record.
const GLOBAL_PART: usize = 1 << 20;
/// The parts of the global part, as the last byte of its records says: all but
/// the outbox's positions, those, and the last of those.
const PART_SHORT: u8 = 0;
const PART_POSITIONS: u8 = 1;
const PART_LAST: u8 = 2;
/// Written by the engine: keys changed since the previous snapshot.
const KIND_DELTA: u8 = 0;
/// Written by `merge_files`: every key.
const KIND_BASE: u8 = 1;
/// Written by `regroup_file`: every key, of a group restored from another
/// group's chain; the header ends with that group and the keys it let go
/// since (`Origin`).
const KIND_RESTORED: u8 = 2;

// ----- record payloads -------------------------------------------------------

fn put_bkey(out: &mut Vec<u8>, k: BKey) {
    put_u16(out, k.0 .0);
    put_key(out, k.1);
}

/// Read a unit key (vshard, key key).
pub fn get_bkey(d: &mut Dec<'_>) -> Result<BKey, DecodeError> {
    let v = VShardId(d.u16()?);
    let key = get_key(d)?;
    if key.vshard() != v {
        return Err(DecodeError::Invalid("key in the wrong vshard"));
    }
    Ok((v, key))
}

/// A key record, or a tombstone if the key is gone.
pub fn key_record<U: Unit>(k: BKey, b: Option<&U>) -> Vec<u8> {
    let mut out = Vec::new();
    append_key(&mut out, k, b);
    out
}

pub(crate) fn append_key<U: Unit>(out: &mut Vec<u8>, k: BKey, b: Option<&U>) {
    match b {
        Some(b) => {
            put_u8(out, REC_KEY);
            put_bkey(out, k);
            b.encode(out);
        }
        None => {
            put_u8(out, REC_TOMB);
            put_bkey(out, k);
        }
    }
}

/// Decode a key record after its type byte.
pub fn decode_key_record<U: Unit>(d: &mut Dec<'_>) -> Result<(BKey, U), DecodeError> {
    let k = get_bkey(d)?;
    Ok((k, U::decode(d)?))
}

/// The end record.
pub fn end_record(index: LogIndex, count: u64) -> Vec<u8> {
    let mut out = Vec::new();
    put_u8(&mut out, REC_END);
    put_index(&mut out, index);
    put_u64(&mut out, count);
    out
}

/// Append the record holding the piece of `global` that starts at `at`;
/// returns where the next one starts.
fn put_global_part(out: &mut Vec<u8>, global: &[u8], at: usize) -> usize {
    let end = at.saturating_add(GLOBAL_PART).min(global.len());
    put_record_with(out, |out| {
        put_u8(out, REC_GLOBAL);
        out.extend_from_slice(global.get(at..end).unwrap_or_default());
        put_u8(out, PART_SHORT);
    });
    end
}

/// Append the record holding the next of the outbox's positions; true if it is
/// the last one.
fn put_positions_part(out: &mut Vec<u8>, positions: &mut Positions) -> bool {
    let mut last = false;
    put_record_with(out, |out| {
        put_u8(out, REC_GLOBAL);
        last = positions.put_some(out);
        put_u8(out, if last { PART_LAST } else { PART_POSITIONS });
    });
    last
}

/// A record of the global part: which part it is of, and its piece.
fn global_part(payload: &[u8]) -> Result<(u8, &[u8]), DecodeError> {
    match payload {
        [REC_GLOBAL, piece @ .., part @ (PART_SHORT | PART_POSITIONS | PART_LAST)] => Ok((*part, piece)),
        _ => Err(DecodeError::Invalid("not a global record")),
    }
}

/// The snapshot byte of a [`FollowerApply`].
fn follower_apply_tag(f: FollowerApply) -> u8 {
    match f {
        FollowerApply::Off => 0,
        FollowerApply::Spare => 1,
        FollowerApply::Full => 2,
    }
}

/// [`follower_apply_tag`] read back.
fn follower_apply_of(tag: u8) -> Result<FollowerApply, DecodeError> {
    match tag {
        0 => Ok(FollowerApply::Off),
        1 => Ok(FollowerApply::Spare),
        2 => Ok(FollowerApply::Full),
        tag => Err(DecodeError::BadTag { what: "follower apply", tag }),
    }
}

#[cfg(test)]
pub(crate) fn test_head(out: &mut Vec<u8>, group: GroupId, since: LogIndex, index: LogIndex) {
    let kind = if since == LogIndex(0) { KIND_BASE } else { KIND_DELTA };
    put_record(out, &header_record(kind, Header { group, since, index, term: 1, from: None }));
    put_positions_part(out, &mut Positions::default());
}

/// A snapshot file of `group` from `since` to `index` holding `records`
/// (key records and tombstones, in key order) and an empty global record
/// (tests: the chain readers check only the frame).
#[cfg(test)]
pub(crate) fn test_file(group: GroupId, since: LogIndex, index: LogIndex, records: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    put_record(&mut out, &header_record(KIND_DELTA, Header { group, since, index, term: 1, from: None }));
    put_positions_part(&mut out, &mut Positions::default());
    for r in records {
        put_record(&mut out, r);
    }
    put_record(&mut out, &end_record(index, records.len() as u64));
    out
}

fn header_record(kind: u8, h: Header) -> Vec<u8> {
    let mut out = Vec::new();
    put_u8(&mut out, REC_HEADER);
    out.extend_from_slice(SNAP_MAGIC);
    put_u8(&mut out, SNAP_VERSION);
    put_u8(&mut out, kind);
    put_u64(&mut out, h.group.0);
    put_index(&mut out, h.since);
    put_index(&mut out, h.index);
    put_u64(&mut out, h.term);
    if let Some(from) = h.from {
        put_u64(&mut out, from.group.0);
        put_len(&mut out, from.left.len());
        for l in &from.left {
            put_key(&mut out, l.key);
            put_u16(&mut out, l.dc.0);
            put_u64(&mut out, l.epoch.0);
        }
        if !from.via.is_empty() {
            put_len(&mut out, from.via.len());
            for g in &from.via {
                put_u64(&mut out, g.0);
            }
        }
    }
    out
}

/// The header of a whole state `h` describes, `KIND_RESTORED` if it names
/// the group it was restored from.
fn base_header_record(h: Header) -> Vec<u8> {
    header_record(if h.from.is_some() { KIND_RESTORED } else { KIND_BASE }, Header { since: LogIndex(0), ..h })
}

/// The group a restored base was made from.
#[derive(Clone)]
pub struct Origin {
    /// That group. It wrote the side part at the base's index.
    pub group: GroupId,
    /// Intermediate restored groups between `group` and this base's group that
    /// wrote no snapshot before being restored again, oldest first.
    pub via: Vec<GroupId>,
    /// Keys that moved home to another DC. It may have let them go after the
    /// base's index: then the restored group does (`State::adopt`).
    pub left: Vec<LeftKey>,
}

/// What a header names: the group, and the file's changes `(since, index]`.
#[derive(Clone)]
struct Header {
    group: GroupId,
    since: LogIndex,
    index: LogIndex,
    /// The term of the log's entry at `index`: a log with it there holds
    /// the same entries up to there.
    term: u64,
    /// A restored base: what it was made from.
    from: Option<Origin>,
}

/// Refuse a file that would not continue a chain covering every change:
/// the first must start at 0, a later one at or below the index `last`
/// the files before it cover (see the module doc).
fn chain_check(last: Option<LogIndex>, h: &Header) -> Result<(), DecodeError> {
    match last {
        None if h.since != LogIndex(0) => Err(DecodeError::Invalid("snapshot chain does not start with a whole state")),
        Some(last) if h.index < last => Err(DecodeError::Invalid("snapshot older than the previous one")),
        Some(last) if h.since > last => Err(DecodeError::Invalid("snapshot chain has a gap")),
        _ => Ok(()),
    }
}

/// Parse a header record (after its type byte).
fn parse_header(d: &mut Dec<'_>) -> Result<Header, DecodeError> {
    for m in SNAP_MAGIC {
        if d.u8()? != *m {
            return Err(DecodeError::Invalid("snapshot magic"));
        }
    }
    let version = d.u8()?;
    if version != SNAP_VERSION {
        return Err(DecodeError::Version(version));
    }
    let kind = d.u8()?;
    if kind != KIND_DELTA && kind != KIND_BASE && kind != KIND_RESTORED {
        return Err(DecodeError::BadTag { what: "snapshot kind", tag: kind });
    }
    let mut h = Header { group: GroupId(d.u64()?), since: get_index(d)?, index: get_index(d)?, term: d.u64()?, from: None };
    if kind == KIND_RESTORED {
        h.from = Some(parse_origin(d)?);
        if h.since != LogIndex(0) {
            return Err(DecodeError::Invalid("a restored base must hold every key"));
        }
    }
    if h.since > h.index {
        return Err(DecodeError::Invalid("snapshot starts after its index"));
    }
    Ok(h)
}

/// Parse a snapshot header record (after its type byte) and return its covered log index.
pub(crate) fn header_index(d: &mut Dec<'_>) -> Result<LogIndex, DecodeError> {
    Ok(parse_header(d)?.index)
}

/// Validate a global record payload; true if it is the final global record.
pub(crate) fn is_last_global(payload: &[u8]) -> Result<bool, DecodeError> {
    Ok(global_part(payload)?.0 == PART_LAST)
}

fn parse_origin(d: &mut Dec<'_>) -> Result<Origin, DecodeError> {
    let group = GroupId(d.u64()?);
    let n = d.len("keys let go", 19)?;
    let left = (0..n).map(|_| Ok(LeftKey { key: get_key(d)?, dc: DcId(d.u16()?), epoch: DirEpoch(d.u64()?) })).collect::<Result<_, DecodeError>>()?;
    let via = if d.remaining() > 0 {
        let m = d.len("restored via", 8)?;
        if m == 0 {
            return Err(DecodeError::Invalid("empty restored chain"));
        }
        (0..m).map(|_| Ok(GroupId(d.u64()?))).collect::<Result<_, DecodeError>>()?
    } else {
        Vec::new()
    };
    Ok(Origin { group, via, left })
}

// ----- engine side -------------------------------------------------------------

/// A snapshot being written.
pub struct SnapRun {
    pending: Vec<u8>,
    /// The global part as of the start, written up to `global_at`; freed
    /// once written. The outbox's positions follow it.
    global: Vec<u8>,
    global_at: usize,
    positions_done: bool,
    /// Bytes handed out so far (the file offset of the next chunk).
    written: u64,
    /// A whole snapshot could not read a file it merges (`snapshot_failed`).
    pub failed: Option<String>,
    /// Index the snapshot is taken at.
    pub index: LogIndex,
    count: u64,
    ended: bool,
}

/// A restore in progress.
#[derive(Default)]
pub struct RestoreRun {
    stream: RecordStream,
    /// The pieces of the file's global part read so far, but for the outbox's
    /// positions; empty once decoded.
    global: Vec<u8>,
    /// How many of the positions are still missing; none before the rest of
    /// the global part is decoded.
    positions: Option<u64>,
    /// Inside a file (a snapshot or the side part).
    pub in_file: bool,
    /// The index of the file being read.
    pub index: LogIndex,
    /// Key (or queue) records read in it.
    pub count: u64,
    /// The index the files read so far cover.
    pub last_end: Option<LogIndex>,
    /// A side part was fed (it comes last, once).
    pub side_seen: bool,
    /// The group the last file read was restored from: the side part
    /// after it is that group's.
    pub side_from: Option<Origin>,
    /// `Unit::EVICT` on: files come newest first (`restore_open`).
    newest_first: NewestFirst,
}

/// A restore that reads the chain newest file first (`Unit::EVICT` on): the
/// first record of a key wins, so each key is decoded once and may leave
/// RAM at once, and the chain stops at its whole start.
#[derive(Default)]
struct NewestFirst {
    /// The slot of the file being read.
    slot: u32,
    /// Its offset of the next record.
    offset: u64,
    /// The file being read holds every key (the chain's start).
    whole: bool,
    /// Last key seen in the current file (keys must be strictly ascending).
    last_key: Option<BKey>,
    /// The file before it in the feed (newer): `(since, index)`.
    newer: Option<(LogIndex, LogIndex)>,
    /// The newest file's index.
    newest: Option<LogIndex>,
    /// The chain's whole start was read: later files are skipped.
    started: bool,
    /// Keys removed in a newer file (their older records are skipped).
    gone: plinth_core::FastSet<plinth_core::Key>,
}

impl<E: ShellEngine> State<E> {
    fn encode_global(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_time(&mut out, self.sh.time);
        put_u64(&mut out, self.sh.group_tune.dedup_window_ms);
        put_u32(&mut out, self.sh.group_tune.outbox_ram_cap);
        put_u64(&mut out, self.sh.group_tune.outbox_disk_cap_per_dst);
        put_bool(&mut out, self.sh.group_tune.feed);
        put_u32(&mut out, self.sh.group_tune.slice_step_bytes);
        put_u8(&mut out, follower_apply_tag(self.sh.group_tune.followers));
        put_u8(&mut out, self.sh.group_tune.replicas);
        put_len(&mut out, self.sh.seen.len());
        for v in &self.sh.seen {
            put_u16(&mut out, v.0);
        }
        put_len(&mut out, self.sh.vshards.len());
        let mut vshards: Vec<(&VShardId, &VShard)> = self.sh.vshards.iter().collect();
        vshards.sort_unstable_by_key(|(v, _)| **v);
        for (v, vs) in vshards {
            put_u16(&mut out, v.0);
            vs.encode(&mut out);
        }
        self.sh.outbox.streams.encode_short::<E>(&mut out);
        put_len(&mut out, self.sh.cursors.len());
        for (name, c) in &self.sh.cursors {
            put_str(&mut out, name);
            put_index(&mut out, c.index);
            put_time(&mut out, c.advanced_at);
            put_bool(&mut out, c.invalid);
        }
        self.sh.units.cold.encode_dead(&mut out);
        self.sh.feed_history.encode_up_to(self.sh.applied, &mut out);
        crate::feed::put_feed_pos(&mut out, &self.sh.last_fed);
        put_u64(&mut out, self.sh.outbox.streams.pending.len() as u64);
        out
    }

    /// The next record of the global part. The first one with positions of the
    /// outbox decodes what came before.
    fn restore_global(&mut self, payload: &[u8]) -> Result<(), DecodeError> {
        let (part, piece) = global_part(payload)?;
        if part == PART_SHORT {
            self.sh.restore.global.extend_from_slice(piece);
            return Ok(());
        }
        if self.sh.restore.positions.is_none() {
            let global = std::mem::take(&mut self.sh.restore.global);
            let mut d = Dec::new(&global);
            self.decode_global(&mut d)?;
            d.finish()?;
        }
        let read = self.sh.outbox.streams.pending.read_some(&mut Dec::new(piece))?;
        let missing = self.sh.restore.positions.and_then(|n| n.checked_sub(read));
        self.sh.restore.positions = Some(missing.ok_or(DecodeError::Invalid("more outbox positions than were written"))?);
        Ok(())
    }

    fn decode_global(&mut self, d: &mut Dec<'_>) -> Result<(), DecodeError> {
        self.sh.time = get_time(d)?;
        let tune = GroupTune {
            dedup_window_ms: d.u64()?,
            outbox_ram_cap: d.u32()?,
            outbox_disk_cap_per_dst: d.u64()?,
            feed: d.bool()?,
            slice_step_bytes: d.u32()?,
            followers: follower_apply_of(d.u8()?)?,
            replicas: d.u8()?,
        };
        if !tune.valid() {
            return Err(DecodeError::Invalid("group settings"));
        }
        self.sh.group_tune = tune;
        self.sh.seen = d.vec("seen", 2, |d| Ok(VShardId(d.u16()?)))?.into_iter().collect();
        let n = d.len("vshards", 15)?;
        self.sh.vshards.clear();
        for _ in 0..n {
            let v = VShardId(d.u16()?);
            self.sh.vshards.insert(v, VShard::decode(d)?);
        }
        self.sh.outbox.streams = crate::streams::Streams::decode_short::<E>(d)?;
        let n = d.len("cursors", 18)?;
        self.sh.cursors.clear();
        for _ in 0..n {
            let name = d.string("cursor name")?;
            let c = CursorState { index: get_index(d)?, advanced_at: get_time(d)?, invalid: d.bool()? };
            self.sh.cursors.insert(name, c);
        }
        self.sh.units.cold.decode_dead(d)?;
        self.sh.feed_history = crate::feed::FeedHistory::decode(d)?;
        self.sh.last_fed = crate::feed::get_feed_pos(d)?;
        self.sh.restore.positions = Some(d.u64()?);
        Ok(())
    }

    /// `snapshot_begin` without its open-segment check.
    pub fn snapshot_begin_impl(&mut self) {
        if self.sh.snap.take().is_some() {
            // The node started over: the unfinished one is aborted.
            self.sh.units.snapshot_abort();
        }
        self.sh.units.snapshot_start(self.sh.applied);
        if E::Unit::EVICT != Evict::Off {
            let whole = self.sh.units.snapshot_since() == LogIndex(0);
            self.sh.units.file_writing(SnapFileId { index: self.sh.applied, base: false }, whole);
            if whole {
                self.sh.units.whole_begin();
            }
        }
        let mut pending = Vec::new();
        let (since, index) = (self.sh.units.snapshot_since(), self.sh.applied);
        let term = self.sh.feed_history.term_at(index).unwrap_or(0);
        put_record(&mut pending, &header_record(KIND_DELTA, Header { group: self.sh.group, since, index, term, from: None }));
        let global = self.encode_global();
        self.sh.outbox.streams.pending.snapshot_begin();
        self.sh.snap = Some(SnapRun { pending, global, global_at: 0, positions_done: false, written: 0, failed: None, index: self.sh.applied, count: 0, ended: false });
        self.eng.side_drop();
    }

    pub(crate) fn snapshot_next_impl(&mut self, max_bytes: usize) -> Option<Vec<u8>> {
        let run = self.sh.snap.as_mut()?;
        if run.failed.is_some() {
            return Some(Vec::new());
        }
        let mut chunk = std::mem::take(&mut run.pending);
        let evict = E::Unit::EVICT != Evict::Off;
        while chunk.len() < max_bytes.max(1) && run.global_at < run.global.len() {
            run.global_at = put_global_part(&mut chunk, &run.global, run.global_at);
        }
        if run.global_at == run.global.len() {
            run.global = Vec::new();
            run.global_at = 0;
            while chunk.len() < max_bytes.max(1) && !run.positions_done {
                run.positions_done = put_positions_part(&mut chunk, &mut self.sh.outbox.streams.pending);
            }
        }
        while chunk.len() < max_bytes.max(1) && !run.ended {
            let offset = run.written + chunk.len() as u64;
            let next = if self.sh.units.whole_active() {
                match self.sh.units.whole_take() {
                    Ok(WholeStep::Record(k, payload)) => {
                        put_record(&mut chunk, &payload);
                        Some(k)
                    }
                    Ok(WholeStep::Done) => None,
                    // Wait for the read (`snapshot_read`); an error is a bad
                    // local file, which fails the snapshot like a write.
                    Ok(WholeStep::Read) => break,
                    Err(e) => {
                        run.failed = Some(format!("{e:?}"));
                        return Some(Vec::new());
                    }
                }
            } else {
                self.sh.units.snapshot_append(&mut chunk)
            };
            match next {
                Some(k) => {
                    if evict {
                        self.sh.units.file_note(k, offset);
                    }
                    run.count += 1;
                }
                None => {
                    if evict {
                        self.sh.units.file_note_end(offset);
                    }
                    put_record(&mut chunk, &end_record(run.index, run.count));
                    run.ended = true;
                }
            }
        }
        if chunk.is_empty() && run.ended {
            self.sh.snap = None;
            return None;
        }
        run.written += chunk.len() as u64;
        Some(chunk)
    }

    pub(crate) fn restore_chunk_impl(&mut self, chunk: &[u8]) -> Result<(), DecodeError> {
        self.sh.loading = true;
        self.sh.restore.stream.push(chunk);
        while let Some(payload) = self.sh.restore.stream.next()? {
            if E::Unit::EVICT == Evict::Off {
                self.restore_record(&payload)?;
            } else {
                let at = self.sh.restore.newest_first.offset;
                self.sh.restore.newest_first.offset = at + (FRAME_HEADER + payload.len()) as u64;
                self.restore_record_newest_first(&payload, at)?;
            }
        }
        Ok(())
    }

    /// `Unit::EVICT` on: the next file of the chain, newest first, is
    /// `file` (its chunks follow).
    pub(crate) fn restore_open_impl(&mut self, file: SnapFileId) {
        // Files older than the chain's whole start are read but not kept.
        let slot = if self.sh.restore.newest_first.started { crate::cache::NO_FILE } else { self.sh.units.file_restored(file) };
        let nf = &mut self.sh.restore.newest_first;
        nf.slot = slot;
        nf.offset = 0;
    }

    /// One record of a chain read newest file first (`restore_record` for a
    /// cache): `at` is its offset in its file.
    fn restore_record_newest_first(&mut self, payload: &[u8], at: u64) -> Result<(), DecodeError> {
        let mut d = Dec::new(payload);
        let tag = d.u8()?;
        if E::side_tag(tag).is_some() {
            if !self.sh.restore.newest_first.started {
                return Err(DecodeError::Invalid("side part before the chain's whole start"));
            }
            return self.restore_record(payload);
        }
        let r = &mut self.sh.restore;
        if tag != REC_HEADER && !r.in_file {
            return Err(DecodeError::Invalid("snapshot record before its header"));
        }
        if r.side_seen {
            return Err(DecodeError::Invalid("snapshot record after the side part"));
        }
        let nf = &mut r.newest_first;
        let (slot, skip) = (nf.slot, nf.started);
        // Only the newest file's global part is read.
        let newest = nf.newest == Some(r.index) && r.last_end.is_none();
        match tag {
            REC_HEADER => {
                if r.in_file {
                    return Err(DecodeError::Invalid("snapshot file without an end"));
                }
                let h = parse_header(&mut d)?;
                if h.group != self.sh.group {
                    return Err(DecodeError::Invalid("snapshot of another group"));
                }
                // Newer file n, then this one: n.since <= index <= n.index.
                if let Some((since, index)) = nf.newer {
                    if h.index > index {
                        return Err(DecodeError::Invalid("snapshot newer than the one before it"));
                    }
                    if h.index < since && !skip {
                        return Err(DecodeError::Invalid("snapshot chain has a gap"));
                    }
                }
                nf.newer = Some((h.since, h.index));
                if nf.newest.is_none() {
                    // The side part is the newest file's writer's.
                    nf.newest = Some(h.index);
                    r.side_from = h.from;
                }
                nf.whole = h.since == LogIndex(0);
                nf.last_key = None;
                r.in_file = true;
                r.index = h.index;
                r.count = 0;
                r.positions = None;
            }
            REC_GLOBAL => {
                return if newest { self.restore_global(payload) } else { Ok(()) };
            }
            REC_KEY | REC_TOMB => {
                let whole = nf.whole;
                r.count += 1;
                if skip {
                    return Ok(());
                }
                let k = get_bkey(&mut d)?;
                if nf.last_key.is_some_and(|last| last >= k) {
                    return Err(DecodeError::Invalid("snapshot keys out of order"));
                }
                nf.last_key = Some(k);
                self.sh.units.restore_note(slot, k, at, whole);
                let nf = &mut self.sh.restore.newest_first;
                if nf.gone.contains(&k.1) || self.sh.units.restore_seen(&k) {
                    return Ok(());
                }
                if tag == REC_TOMB {
                    if !whole {
                        nf.gone.insert(k.1);
                        self.sh.units.restored_gone(k, slot);
                    }
                    return Ok(());
                }
                let b = E::Unit::decode(&mut d)?;
                d.finish()?;
                self.eng.unit_restored(k, &b);
                self.sh.units.insert_restored(k, b);
                self.sh.units.restored_unit(k, slot, whole);
                return Ok(());
            }
            REC_END => {
                let index = get_index(&mut d)?;
                let count = d.u64()?;
                let global_read = r.global.is_empty() && r.positions == Some(0);
                if index != r.index || count != r.count || (newest && !global_read) {
                    return Err(DecodeError::Invalid("snapshot end does not match"));
                }
                r.in_file = false;
                if !skip {
                    self.sh.units.restore_note_end(slot, at);
                    if nf.whole {
                        nf.started = true;
                        r.last_end = nf.newest;
                        self.sh.units.restored_base(slot);
                    }
                }
            }
            tag => return Err(DecodeError::BadTag { what: "snapshot record", tag }),
        }
        d.finish()
    }

    /// One record of the engine's side part. The shell keeps its place: it
    /// comes once, after the snapshot chain it names, and its end matches
    /// its header and counts its body records.
    fn restore_side(&mut self, side: SideTag, tag: u8, d: &mut Dec<'_>) -> Result<(), DecodeError> {
        let r = &mut self.sh.restore;
        match side {
            SideTag::Header => {
                if r.in_file || r.side_seen {
                    return Err(DecodeError::Invalid("side part out of place"));
                }
                let (group, index) = E::side_header(d)?;
                let ours = group == self.sh.group || r.side_from.as_ref().is_some_and(|o| o.group == group);
                if !ours || Some(index) != r.last_end {
                    return Err(DecodeError::Invalid("side part of another snapshot"));
                }
                r.in_file = true;
                r.side_seen = true;
                r.index = index;
                r.count = 0;
            }
            SideTag::Body => {
                if !r.side_seen || !r.in_file {
                    return Err(DecodeError::Invalid("side queue outside its part"));
                }
                self.eng.side_restore(&mut self.sh, tag, d)?;
                self.sh.restore.count += 1;
            }
            SideTag::End => {
                let (index, count) = E::side_end(d)?;
                if !r.side_seen || index != r.index || count != r.count {
                    return Err(DecodeError::Invalid("side part end does not match"));
                }
                r.in_file = false;
            }
        }
        Ok(())
    }

    fn restore_record(&mut self, payload: &[u8]) -> Result<(), DecodeError> {
        let mut d = Dec::new(payload);
        let tag = d.u8()?;
        let side = E::side_tag(tag);
        if tag != REC_HEADER && side != Some(SideTag::Header) && !self.sh.restore.in_file {
            return Err(DecodeError::Invalid("snapshot record before its header"));
        }
        if self.sh.restore.side_seen && !matches!(side, Some(SideTag::Body | SideTag::End)) {
            return Err(DecodeError::Invalid("snapshot record after the side part"));
        }
        if let Some(side) = side {
            self.restore_side(side, tag, &mut d)?;
        } else {
            match tag {
                REC_HEADER => {
                    if self.sh.restore.in_file {
                        return Err(DecodeError::Invalid("snapshot file without an end"));
                    }
                    let h = parse_header(&mut d)?;
                    if h.group != self.sh.group {
                        return Err(DecodeError::Invalid("snapshot of another group"));
                    }
                    chain_check(self.sh.restore.last_end, &h)?;
                    if h.since == LogIndex(0) && self.sh.restore.last_end.is_some() {
                        // A file holding every key replaces the files before
                        // it: it has no tombstone for a key removed in between.
                        let keys: Vec<BKey> = self.sh.units.iter().map(|(k, _)| k).collect();
                        for k in keys {
                            self.sh.units.remove_restored(k);
                        }
                    }
                    self.sh.restore.in_file = true;
                    self.sh.restore.index = h.index;
                    self.sh.restore.count = 0;
                    self.sh.restore.positions = None;
                    self.sh.restore.side_from = h.from;
                }
                REC_GLOBAL => return self.restore_global(payload),
                REC_KEY => {
                    let (k, b) = decode_key_record(&mut d)?;
                    self.sh.units.insert_restored(k, b);
                    self.sh.restore.count += 1;
                }
                REC_TOMB => {
                    let k = get_bkey(&mut d)?;
                    self.sh.units.remove_restored(k);
                    self.sh.restore.count += 1;
                }
                REC_END => {
                    let index = get_index(&mut d)?;
                    let count = d.u64()?;
                    let global_read = self.sh.restore.global.is_empty() && self.sh.restore.positions == Some(0);
                    if index != self.sh.restore.index || count != self.sh.restore.count || !global_read {
                        return Err(DecodeError::Invalid("snapshot end does not match"));
                    }
                    self.sh.restore.in_file = false;
                    self.sh.restore.last_end = Some(index);
                }
                tag => return Err(DecodeError::BadTag { what: "snapshot record", tag }),
            }
        }
        d.finish()
    }

    pub(crate) fn restore_finish_impl(&mut self, index: LogIndex) -> Result<(), String> {
        if !self.sh.restore.stream.is_empty() || self.sh.restore.in_file {
            return Err("snapshot file is incomplete".into());
        }
        if E::Unit::EVICT != Evict::Off && !self.sh.restore.newest_first.started {
            return Err("snapshot chain does not start with a whole state".into());
        }
        if self.sh.restore.last_end != Some(index) {
            return Err(format!("snapshot covers {:?}, expected {}", self.sh.restore.last_end, index.0));
        }
        self.sh.applied = index;
        self.sh.feed_history.truncate_after(index);
        if let Some(from) = self.sh.restore.side_from.take().filter(|o| o.group != self.sh.group) {
            // A restored base: its history is the old group's up to here,
            // and its streams and keys until `StreamEpoch::Adopt`.
            self.sh.feed_history.restored_from(from.group, index, self.sh.last_fed);
            for via in from.via.into_iter().filter(|&g| g != self.sh.group) {
                self.sh.feed_history.restored_from(via, index, FeedPos::start(via));
            }
            self.sh.outbox.me.1 = from.group;
            self.sh.left = from.left;
        }
        self.eng.restored(&mut self.sh);
        self.sh.outbox.recount(self.sh.group_tune.outbox_ram_cap as usize);
        self.sh.meta_bytes = self.sh.vshards.values().map(VShard::fixed_ram).sum::<usize>();
        self.sh.units.cold.restored();
        // The state now equals the files: the next snapshot is a delta of them.
        self.sh.units.clear_dirty(index);
        self.sh.restore = RestoreRun::default();
        self.sh.loading = false;
        Ok(())
    }
}

// ----- helper side (snapfile) ----------------------------------------------------

fn bad(e: DecodeError) -> std::io::Error {
    invalid(&format!("{e:?}"))
}

/// The header record of one file.
fn read_header(r: &mut dyn Read) -> std::io::Result<Header> {
    let header = read_record_io(r)?.ok_or_else(|| invalid("empty snapshot file"))?;
    let mut d = Dec::new(&header);
    if d.u8().map_err(bad)? != REC_HEADER {
        return Err(invalid("snapshot must start with a header"));
    }
    let h = parse_header(&mut d).map_err(bad)?;
    d.finish().map_err(bad)?;
    Ok(h)
}

/// The global records of one file, which follow its header, each to `each`.
fn read_global(r: &mut dyn Read, each: &mut dyn FnMut(&[u8]) -> std::io::Result<()>) -> std::io::Result<()> {
    loop {
        let rec = read_record_io(r)?.ok_or_else(|| invalid("snapshot without a global record"))?;
        let (part, _) = global_part(&rec).map_err(bad)?;
        each(&rec)?;
        if part == PART_LAST {
            return Ok(());
        }
    }
}

/// Reading position in one file of a merge or verify.
struct Src {
    index: LogIndex,
    seen: u64,
    last: Option<BKey>,
    /// The next key or tombstone record, or None once the end record was read.
    head: Option<(BKey, Vec<u8>)>,
}

/// Read the next key/tombstone record into `src.head`, checking order, the
/// end record and that nothing follows it.
fn advance(r: &mut dyn Read, src: &mut Src) -> std::io::Result<()> {
    let rec = read_record_io(r)?.ok_or_else(|| invalid("snapshot without an end record"))?;
    let mut d = Dec::new(&rec);
    match d.u8().map_err(bad)? {
        REC_KEY | REC_TOMB => {
            let k = get_bkey(&mut d).map_err(bad)?;
            if src.last.is_some_and(|last| last >= k) {
                return Err(invalid("snapshot keys out of order"));
            }
            src.last = Some(k);
            src.seen += 1;
            src.head = Some((k, rec));
        }
        REC_END => {
            let index = get_index(&mut d).map_err(bad)?;
            let count = d.u64().map_err(bad)?;
            d.finish().map_err(bad)?;
            if index != src.index || count != src.seen {
                return Err(invalid("snapshot end does not match"));
            }
            if read_record_io(r)?.is_some() {
                return Err(invalid("data after the snapshot end"));
            }
            src.head = None;
        }
        _ => return Err(invalid("unexpected snapshot record")),
    }
    Ok(())
}

/// Merge a base and later deltas into one base (`snapfile::merge`).
pub(crate) fn merge_files(base: &mut dyn Read, deltas: &mut [&mut dyn Read], out: &mut dyn Write) -> std::io::Result<()> {
    let mut buf = Vec::new();
    let mut count = 0u64;
    let index = walk_newest(base, deltas, &mut |step| {
        buf.clear();
        match step {
            Walk::Head(head) => put_record(&mut buf, &base_header_record(head)),
            Walk::Global(rec) => put_record(&mut buf, rec),
            Walk::Newest(rec) if rec.first() == Some(&REC_KEY) => {
                put_record(&mut buf, rec);
                count += 1;
            }
            Walk::Newest(_) => {}
        }
        out.write_all(&buf)
    })?;
    buf.clear();
    put_record(&mut buf, &end_record(index, count));
    out.write_all(&buf)
}

/// The newest unit record of each key in a chain of snapshot files
/// (`snapfile::newest_units`): `f(key, unit bytes)`, in key order; a key
/// whose newest record is a tombstone is skipped.
pub(crate) fn newest_units(base: &mut dyn Read, deltas: &mut [&mut dyn Read], f: &mut dyn FnMut(Key, &[u8])) -> std::io::Result<()> {
    walk_newest(base, deltas, &mut |step| {
        let Walk::Newest(rec) = step else { return Ok(()) };
        let mut d = Dec::new(rec);
        if d.u8().map_err(bad)? == REC_KEY {
            let (_, key) = get_bkey(&mut d).map_err(bad)?;
            let unit = rec.get(rec.len() - d.remaining()..).unwrap_or_default();
            f(key, unit);
        }
        Ok(())
    })
    .map(|_| ())
}

/// What `walk_newest` hands on.
enum Walk<'a> {
    /// The merged base's header: the chain's group and index, and the
    /// group a restored newest file was made from (once, first).
    Head(Header),
    /// A global record of the chain's newest file (after the head).
    Global(&'a [u8]),
    /// The newest record of a key (a key record or a tombstone).
    Newest(&'a [u8]),
}

/// Read a chain of snapshot files as `merge_files` merges it (checked the
/// same way): `Walk::Head` once, the newest file's global records, then the
/// newest record of each key in key order. Returns the chain's index.
fn walk_newest(base: &mut dyn Read, deltas: &mut [&mut dyn Read], each: &mut dyn FnMut(Walk<'_>) -> std::io::Result<()>) -> std::io::Result<LogIndex> {
    let n = deltas.len() + 1;
    let mut srcs: Vec<Src> = Vec::with_capacity(n);
    let mut group = None;
    let mut index = LogIndex(0);
    // The last file holding every key: the files before it are not read
    // (it has no tombstone for a key removed after them).
    let mut start = 0;
    for i in 0..n {
        let r: &mut dyn Read = if i == 0 { &mut *base } else { pick(deltas, i - 1)? };
        let h = read_header(r)?;
        if group.is_some_and(|known| known != h.group) {
            return Err(invalid("snapshots of different groups"));
        }
        // A base holds every key: the chain must cover every change.
        chain_check(group.map(|_| index), &h).map_err(bad)?;
        if h.since == LogIndex(0) {
            start = i;
        }
        group = Some(h.group);
        index = h.index;
        if i + 1 == n {
            // The side part at `index` is this file's writer's.
            each(Walk::Head(Header { since: LogIndex(0), ..h }))?;
            read_global(r, &mut |rec| each(Walk::Global(rec)))?;
        } else {
            read_global(r, &mut |_| Ok(()))?;
        }
        let mut src = Src { index: h.index, seen: 0, last: None, head: None };
        advance(r, &mut src)?;
        srcs.push(src);
    }
    for src in srcs.iter_mut().take(start) {
        src.head = None;
    }
    // The smallest next key; the newest file holding it wins.
    while let Some(key) = srcs.iter().filter_map(|s| s.head.as_ref().map(|(k, _)| *k)).min() {
        let winner = srcs.iter().rposition(|s| s.head.as_ref().is_some_and(|(k, _)| *k == key));
        if let Some(rec) = winner.and_then(|w| srcs.get(w)).and_then(|s| s.head.as_ref()).map(|(_, rec)| rec) {
            each(Walk::Newest(rec))?;
        }
        for i in 0..n {
            let at_key = srcs.get(i).is_some_and(|s| s.head.as_ref().is_some_and(|(k, _)| *k == key));
            if at_key {
                let r: &mut dyn Read = if i == 0 { &mut *base } else { pick(deltas, i - 1)? };
                if let Some(src) = srcs.get_mut(i) {
                    advance(r, src)?;
                }
            }
        }
    }
    Ok(index)
}

fn pick<'a>(deltas: &'a mut [&mut dyn Read], i: usize) -> std::io::Result<&'a mut dyn Read> {
    match deltas.get_mut(i) {
        Some(r) => Ok(&mut **r),
        None => Err(invalid("no such delta")),
    }
}

/// `base` (a whole state of some group G) as the base of group `to`, the
/// 1-voter group restored from G's chain: the same records under a header
/// naming `to` and G (or the group G itself was restored from, if G has
/// written no snapshot since: the side part at that index is still that
/// group's), and `left`, the keys that moved home to other DCs. Refused for a
/// delta. Checks every record on the way.
pub(crate) fn regroup_file(base: &mut dyn Read, to: GroupId, left: &[LeftKey], out: &mut dyn Write) -> std::io::Result<()> {
    let h = read_header(base)?;
    if h.since != LogIndex(0) {
        return Err(invalid("only a whole state can be restored under another group"));
    }
    let from = match h.from {
        Some(mut o) => {
            if h.group != o.group && !o.via.contains(&h.group) {
                o.via.push(h.group);
            }
            Origin { group: o.group, via: o.via, left: left.to_vec() }
        }
        None => Origin { group: h.group, via: Vec::new(), left: left.to_vec() },
    };
    let mut buf = Vec::new();
    put_record(&mut buf, &base_header_record(Header { group: to, from: Some(from), ..h }));
    out.write_all(&buf)?;
    read_global(base, &mut |rec| {
        buf.clear();
        put_record(&mut buf, rec);
        out.write_all(&buf)
    })?;
    let mut src = Src { index: h.index, seen: 0, last: None, head: None };
    loop {
        advance(base, &mut src)?;
        buf.clear();
        match src.head.take() {
            Some((_, rec)) => put_record(&mut buf, &rec),
            None => {
                put_record(&mut buf, &end_record(h.index, src.seen));
                out.write_all(&buf)?;
                return Ok(());
            }
        }
        out.write_all(&buf)?;
    }
}

/// The index a snapshot file's changes start after (0: it holds every
/// key), read from its checked header only.
pub(crate) fn file_since(file: &mut dyn Read) -> std::io::Result<LogIndex> {
    Ok(read_header(file)?.since)
}

/// Where a snapshot file ends: its index and the term of the entry there.
pub(crate) fn file_end(file: &mut dyn Read) -> std::io::Result<(LogIndex, u64)> {
    let h = read_header(file)?;
    Ok((h.index, h.term))
}

/// The log time a snapshot file was taken at (the global part begins with it).
pub(crate) fn file_time(file: &mut dyn Read) -> std::io::Result<LogTime> {
    read_header(file)?;
    let rec = read_record_io(file)?.ok_or_else(|| invalid("snapshot without a global record"))?;
    let (_, piece) = global_part(&rec).map_err(bad)?;
    get_time(&mut Dec::new(piece)).map_err(bad)
}

/// Check structure and checksums of one snapshot file (`snapfile::verify`).
pub(crate) fn verify_file(file: &mut dyn Read) -> std::io::Result<()> {
    let h = read_header(file)?;
    read_global(file, &mut |_| Ok(()))?;
    let mut src = Src { index: h.index, seen: 0, last: None, head: None };
    loop {
        advance(file, &mut src)?;
        if src.head.is_none() {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(since: u64, index: u64) -> Header {
        Header { group: GroupId(1), since: LogIndex(since), index: LogIndex(index), term: 3, from: None }
    }

    #[test]
    fn a_files_since_is_read_from_its_header() {
        let rec = header_record(KIND_DELTA, header(4, 9));
        let mut file = Vec::new();
        crate::codec::put_record(&mut file, &rec);
        assert_eq!(file_since(&mut file.as_slice()).unwrap(), LogIndex(4));
        assert!(file_since(&mut &b"junk"[..]).is_err());
    }

    #[test]
    fn a_header_round_trips_and_its_range_is_checked() {
        let rec = header_record(KIND_DELTA, header(4, 9));
        let h = parse_header(&mut Dec::new(&rec[1..])).unwrap();
        assert_eq!((h.group, h.since, h.index, h.term), (GroupId(1), LogIndex(4), LogIndex(9), 3));
        let upside_down = header_record(KIND_DELTA, header(10, 9));
        assert!(parse_header(&mut Dec::new(&upside_down[1..])).is_err());
    }

    #[test]
    fn a_restored_bases_header_names_its_origin() {
        let left = vec![LeftKey { key: Key { kind: 1, id: u64::MAX }, dc: DcId::MAX, epoch: DirEpoch(4) }, LeftKey { key: Key::new(0, 2), dc: DcId(2), epoch: DirEpoch(1) }];
        let from = Some(Origin { group: GroupId(7), via: Vec::new(), left: left.clone() });
        let rec = base_header_record(Header { from, ..header(0, 9) });
        let mut d = Dec::new(&rec[1..]);
        let h = parse_header(&mut d).unwrap();
        d.finish().unwrap();
        assert!(h.from.is_some_and(|o| o.group == GroupId(7) && o.via.is_empty() && o.left == left));
        assert!(parse_header(&mut Dec::new(&rec[1..rec.len() - 1])).is_err());

        let from = Some(Origin { group: GroupId(7), via: vec![GroupId(8), GroupId(9)], left: left.clone() });
        let rec = base_header_record(Header { from, ..header(0, 9) });
        let mut d = Dec::new(&rec[1..]);
        let h = parse_header(&mut d).unwrap();
        d.finish().unwrap();
        assert!(h.from.is_some_and(|o| o.group == GroupId(7) && o.via == [GroupId(8), GroupId(9)] && o.left == left));
        assert!(parse_header(&mut Dec::new(&rec[1..rec.len() - 1])).is_err());
    }

    #[test]
    fn a_chain_starts_whole_and_has_no_gap() {
        assert!(chain_check(None, &header(0, 5)).is_ok());
        assert!(chain_check(None, &header(3, 5)).is_err(), "a delta first");
        assert!(chain_check(Some(LogIndex(5)), &header(5, 8)).is_ok());
        assert!(chain_check(Some(LogIndex(5)), &header(2, 8)).is_ok(), "overlapping lineages");
        assert!(chain_check(Some(LogIndex(5)), &header(6, 8)).is_err(), "a gap");
        assert!(chain_check(Some(LogIndex(5)), &header(0, 4)).is_err(), "older");
    }

    /// Double restore `G1 -> G2 -> G3` before `G2` writes a snapshot must keep
    /// `G2` (and any further intermediate restored group) in `feed_history.restored()`
    /// while preserving `G1` as the side part and pre-Adopt stream origin.
    #[test]
    fn a_double_restore_without_snapshot_keeps_intermediate_group_in_feed_history() {
        use crate::tiny::{TinyCmd, TinyEngine};
        use plinth_core::config::Tune;
        use plinth_core::feed::FeedPos;

        let (g1, g2, g3, g4) = (GroupId(1), GroupId(2), GroupId(3), GroupId(4));
        let mut s1: State<TinyEngine<0>> = State::new(g1, DcId(1), &Tune::default());
        let mut fx = crate::Effects::default();
        s1.apply(LogIndex(5), 2, LogTime(100), &[TinyCmd::Other], &mut fx);
        s1.snapshot_begin().unwrap();
        let mut base = Vec::new();
        while let Some(chunk) = s1.snapshot_next(1 << 20) {
            base.extend_from_slice(&chunk);
        }
        let mut g2_base = Vec::new();
        regroup_file(&mut base.as_slice(), g2, &[], &mut g2_base).unwrap();
        let mut g3_base = Vec::new();
        regroup_file(&mut g2_base.as_slice(), g3, &[], &mut g3_base).unwrap();
        verify_file(&mut g3_base.as_slice()).unwrap();

        let mut s3: State<TinyEngine<0>> = State::new(g3, DcId(1), &Tune::default());
        s3.restore_chunk(&g3_base).unwrap();
        s3.restore_finish(LogIndex(5)).unwrap();
        let restored: Vec<GroupId> = s3.feed_history().restored().iter().map(|r| r.group).collect();
        assert_eq!(restored, vec![g1, g2]);
        assert_eq!(s3.stream_group(), g1);
        assert_eq!(s3.feed_history().end_of(g2), Some(FeedPos::start(g2)));

        // Merging the double-restored base alone and regrouping again preserves G1, G2, and G3.
        let mut merged = Vec::new();
        merge_files(&mut g3_base.as_slice(), &mut [], &mut merged).unwrap();
        let mut g4_base = Vec::new();
        regroup_file(&mut merged.as_slice(), g4, &[], &mut g4_base).unwrap();
        let mut s4: State<TinyEngine<0>> = State::new(g4, DcId(1), &Tune::default());
        s4.restore_chunk(&g4_base).unwrap();
        s4.restore_finish(LogIndex(5)).unwrap();
        let restored4: Vec<GroupId> = s4.feed_history().restored().iter().map(|r| r.group).collect();
        assert_eq!(restored4, vec![g1, g2, g3]);
        assert_eq!(s4.stream_group(), g1);
    }

    /// A snapshot taken at `applied` must not leak post-snapshot `note_entry`
    /// term runs into a restored group, and applying a batch in the same term
    /// after restore must record the right term in both `FeedHistory::check`
    /// and subsequent snapshot headers.
    #[test]
    fn restore_after_post_snapshot_empty_entry_records_new_term_correctly() {
        use crate::feed::FeedCheck;
        use crate::tiny::{TinyCmd, TinyEngine};
        use plinth_core::config::Tune;
        use plinth_core::feed::FeedMark;

        let (g1, g2) = (GroupId(1), GroupId(2));
        let mut s1: State<TinyEngine<0>> = State::new(g1, DcId(1), &Tune::default());
        let mut fx = crate::Effects::default();
        s1.apply(LogIndex(1), 1, LogTime(100), &[TinyCmd::Other], &mut fx);
        s1.apply(LogIndex(10), 1, LogTime(101), &[TinyCmd::Other], &mut fx);
        // Empty leader entry in term 2 past `applied = 10`.
        s1.note_entry(LogIndex(13), 2);
        assert_eq!(s1.applied(), LogIndex(10));

        s1.snapshot_begin().unwrap();
        let mut base = Vec::new();
        while let Some(chunk) = s1.snapshot_next(1 << 20) {
            base.extend_from_slice(&chunk);
        }
        let mut g2_base = Vec::new();
        regroup_file(&mut base.as_slice(), g2, &[], &mut g2_base).unwrap();
        verify_file(&mut g2_base.as_slice()).unwrap();

        let mut s2: State<TinyEngine<0>> = State::new(g2, DcId(1), &Tune::default());
        s2.restore_chunk(&g2_base).unwrap();
        s2.restore_finish(LogIndex(10)).unwrap();
        assert_eq!(s2.feed_history().terms(), &[(LogIndex(1), 1)]);

        // Restored group elects a leader in term 2 and applies at index 12.
        s2.note_entry(LogIndex(11), 2);
        s2.apply(LogIndex(12), 2, LogTime(102), &[TinyCmd::Other], &mut fx);
        assert_eq!(s2.feed_history().term_at(LogIndex(12)), Some(2));
        let pos = FeedPos {
            group: g2,
            seg: LogIndex(1),
            offset: 1,
            last: FeedMark { index: LogIndex(12), term: 2 },
        };
        assert_eq!(s2.feed_history().check(g2, LogIndex(12), &pos), FeedCheck::Holds);

        // Next snapshot header at index 12 must stamp term 2, not term 1.
        s2.snapshot_begin().unwrap();
        let mut snap2 = Vec::new();
        while let Some(chunk) = s2.snapshot_next(1 << 20) {
            snap2.extend_from_slice(&chunk);
        }
        assert_eq!(file_end(&mut snap2.as_slice()).unwrap(), (LogIndex(12), 2));
    }
}
