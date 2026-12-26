//! RAM-cache mode of the units map (`Unit::EVICT`, docs/DESIGN.md, "The RAM
//! cache").
//!
//! With `Evict::Off` (the default) nothing here is used: the map keeps
//! every unit and every `if U::EVICT != Evict::Off` compiles out.
//!
//! Otherwise RAM is a cache of units. A unit is **clean** when its exact
//! bytes are in a snapshot file this leader wrote or restored and that is
//! complete on disk; a clean unit may leave RAM (`evict`) and is read back
//! (`load`) before any step reads or changes it. Eviction never changes a
//! unit's value, so replies, the log and snapshot bytes do not depend on it.
//!
//! The two levels differ only in what RAM keeps for a unit that left it:
//! - `PerKey`: an entry per evicted key (`out`, the file holding it), so
//!   whether a key exists is known without a read;
//! - `IndexOnly`: nothing for a key whose bytes are in the adopted base
//!   file; `out` holds only keys changed (or removed) after the base. A key
//!   in neither RAM nor `out` is in the base or absent: the base's key
//!   filter, then one read of its page, tells which.
//!
//! Every file keeps a page index (`Pages`): the first key of the first
//! record starting at or after each 4 KiB boundary, with its offset. Files
//! are sorted by key, so a key's record is inside one page span: one read.

use plinth_core::{FastMap, FastSet, Key, LogIndex, VShardId};
use plinth_wire::DecodeError;
use std::collections::VecDeque;

use crate::codec::{put_len, put_u32, put_u64, put_u8, Dec, FRAME_HEADER};
use crate::store::BKey;

/// How a units map may drop units from RAM (`Unit::EVICT`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Evict {
    /// Every unit stays in RAM (the default).
    Off,
    /// Clean units may leave RAM; each one that left keeps a small entry.
    PerKey,
    /// Clean units may leave RAM; those whose bytes are in the base file
    /// keep nothing in RAM but the base's page index and key filter.
    IndexOnly,
}

/// Bytes between two page index entries.
pub const PAGE_BYTES: u64 = 4096;

/// Most bytes read in one chunk of a vshard's base span (`Cache::base_vshard_span`).
/// Kept well below `u32::MAX` and `IO_MAX` (1 GiB) so multi-GiB vshard spans
/// stream cleanly without silent truncation, silent loss, or event-loop stalls.
pub(crate) const BASE_SPAN_CHUNK: u64 = 4 << 20;

/// A snapshot file on the leader's disk, as the node names it: the index it
/// covers and whether it is a `.base` (else a `.snap`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SnapFileId {
    /// The index the file covers.
    pub index: LogIndex,
    /// A `.base` file (a merged or fetched whole state).
    pub base: bool,
}

/// One read the node does for a unit that is not in RAM.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SpanRead {
    /// The file.
    pub file: SnapFileId,
    /// Where the page span starts.
    pub offset: u64,
    /// Its length.
    pub len: u32,
}

/// Where a key's unit is, for the step that is about to touch it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Locate {
    /// In RAM: run the step.
    Ram,
    /// Not a unit: the step sees a missing key.
    Absent,
    /// Read this span and `load` it first.
    Read(SpanRead),
}

/// The page index of one snapshot file.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Pages {
    /// First key of the first record starting at or after each boundary.
    first: Vec<(BKey, u64)>,
    /// Where the key records end (the end record's offset).
    keys_end: u64,
    /// The next boundary.
    next_at: u64,
}

impl Pages {
    /// A key or tombstone record of `k` starts at `offset`.
    pub fn note(&mut self, k: BKey, offset: u64) {
        if offset >= self.next_at {
            self.first.push((k, offset));
            self.next_at = (offset / PAGE_BYTES + 1) * PAGE_BYTES;
        }
    }

    /// The key records end at `offset`.
    pub fn end(&mut self, offset: u64) {
        self.keys_end = offset;
    }

    /// The span that holds `k`'s record if the file has one.
    pub fn span(&self, k: BKey) -> Option<(u64, u32)> {
        let i = self.first.partition_point(|(f, _)| *f <= k);
        let start = self.first.get(i.checked_sub(1)?)?.1;
        let end = self.first.get(i).map_or(self.keys_end, |e| e.1);
        Some((start, u32::try_from(end.saturating_sub(start)).ok()?))
    }

    /// A span holding every record of vshard `v` (it may hold records of
    /// its neighbours too: the caller skips them).
    pub fn vshard_span(&self, v: VShardId) -> (u64, u64) {
        let lo = self.first.partition_point(|((fv, _), _)| *fv < v);
        let hi = self.first.partition_point(|((fv, _), _)| *fv <= v);
        // The page before the first entry of v may hold v's first records.
        let start = lo.checked_sub(1).or(Some(lo)).and_then(|i| self.first.get(i)).map_or(self.keys_end, |e| e.1);
        let end = self.first.get(hi).map_or(self.keys_end, |e| e.1);
        (start, end.max(start))
    }

    /// RAM of the index.
    pub fn ram(&self) -> usize {
        self.first.capacity() * std::mem::size_of::<(BKey, u64)>()
    }

    /// Append the index (the `.pidx` sidecar).
    pub fn encode(&self, out: &mut Vec<u8>) {
        put_u64(out, self.keys_end);
        put_len(out, self.first.len());
        for ((v, k), off) in &self.first {
            out.extend_from_slice(&v.0.to_le_bytes());
            put_u8(out, k.kind);
            put_u64(out, k.id);
            put_u64(out, *off);
        }
    }

    /// Read an index (`encode`), checking its order.
    pub fn decode(d: &mut Dec<'_>) -> Result<Self, DecodeError> {
        let keys_end = d.u64()?;
        let n = d.len("pages", 19)?;
        let mut first: Vec<(BKey, u64)> = Vec::with_capacity(n);
        for _ in 0..n {
            let v = VShardId(d.u16()?);
            let k = Key { kind: d.u8()?, id: d.u64()? };
            let off = d.u64()?;
            if first.last().is_some_and(|(pk, po)| *pk >= (v, k) || *po >= off) || off >= keys_end {
                return Err(DecodeError::Invalid("page index out of order"));
            }
            first.push(((v, k), off));
        }
        let next_at = first.last().map_or(0, |e| (e.1 / PAGE_BYTES + 1) * PAGE_BYTES);
        Ok(Self { first, keys_end, next_at })
    }
}

/// Bits per key and probes of the key filter: about 1 % false positives in each
/// of its parts, so more of them the more parts it has.
const FILTER_BITS_PER_KEY: usize = 10;
const FILTER_PROBES: u64 = 7;
/// Keys the first part of a filter takes; each next part takes twice the last.
const FILTER_FIRST_KEYS: usize = 4096;

/// A bloom filter over a file's keys that grows as keys are added (a list
/// of parts, each twice the last), so it is built while a file streams by
/// without knowing its key count. Never a false negative.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeyFilter {
    parts: Vec<FilterPart>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct FilterPart {
    bits: Vec<u64>,
    cap: usize,
    len: usize,
}

impl FilterPart {
    fn new(cap: usize) -> Self {
        let words = (cap * FILTER_BITS_PER_KEY).div_ceil(64).max(1);
        Self { bits: vec![0; words], cap, len: 0 }
    }

    fn probes(&self, k: Key) -> impl Iterator<Item = (usize, u64)> + '_ {
        let (h1, h2) = hashes(k);
        let nbits = (self.bits.len() as u64) * 64;
        (0..FILTER_PROBES).map(move |i| {
            let bit = h1.wrapping_add(i.wrapping_mul(h2)) % nbits;
            ((bit / 64) as usize, 1u64 << (bit % 64))
        })
    }
}

/// Two independent hashes of a key (splitmix64 finalisers).
fn hashes(k: Key) -> (u64, u64) {
    let mix = |mut z: u64| {
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };
    let a = mix(k.id ^ u64::from(k.kind).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    (a, mix(a ^ 0xD6E8_FEB8_6659_FD93) | 1)
}

impl KeyFilter {
    /// Add a key.
    pub fn insert(&mut self, k: Key) {
        let full = self.parts.last().is_none_or(|p| p.len >= p.cap);
        if full {
            let cap = self.parts.last().map_or(FILTER_FIRST_KEYS, |p| p.cap.saturating_mul(2));
            self.parts.push(FilterPart::new(cap));
        }
        if let Some(p) = self.parts.last_mut() {
            let probes: [(usize, u64); FILTER_PROBES as usize] = {
                let mut it = p.probes(k);
                std::array::from_fn(|_| it.next().unwrap_or((0, 0)))
            };
            for (w, m) in probes {
                if let Some(word) = p.bits.get_mut(w) {
                    *word |= m;
                }
            }
            p.len += 1;
        }
    }

    /// False only if `k` was never added.
    pub fn maybe(&self, k: Key) -> bool {
        self.parts.iter().any(|p| p.probes(k).all(|(w, m)| p.bits.get(w).is_some_and(|word| word & m != 0)))
    }

    /// RAM of the filter.
    pub fn ram(&self) -> usize {
        self.parts.iter().map(|p| p.bits.capacity() * 8).sum()
    }

    /// Append the filter (the `.pidx` sidecar).
    pub fn encode(&self, out: &mut Vec<u8>) {
        put_u32(out, self.parts.len() as u32);
        for p in &self.parts {
            put_u64(out, p.cap as u64);
            put_u64(out, p.len as u64);
            for w in &p.bits {
                put_u64(out, *w);
            }
        }
    }

    /// Read a filter (`encode`).
    pub fn decode(d: &mut Dec<'_>) -> Result<Self, DecodeError> {
        let n = d.u32()?;
        if n > 64 {
            return Err(DecodeError::Invalid("key filter parts"));
        }
        let mut parts = Vec::new();
        for _ in 0..n {
            let cap = usize::try_from(d.u64()?).map_err(|_| DecodeError::Invalid("key filter size"))?;
            let len = usize::try_from(d.u64()?).map_err(|_| DecodeError::Invalid("key filter size"))?;
            if len > cap || cap > 1 << 40 {
                return Err(DecodeError::Invalid("key filter size"));
            }
            let mut p = FilterPart::new(cap);
            for w in p.bits.iter_mut() {
                *w = d.u64()?;
            }
            p.len = len;
            parts.push(p);
        }
        Ok(Self { parts })
    }
}

/// The `.pidx` sidecar of a base file: its page index and key filter, and
/// the CRC32C of both (local only, never uploaded).
pub fn encode_sidecar(pages: &Pages, filter: &KeyFilter) -> Vec<u8> {
    let mut body = Vec::new();
    pages.encode(&mut body);
    filter.encode(&mut body);
    let mut out = Vec::with_capacity(body.len() + 4);
    put_u32(&mut out, crc32c::crc32c(&body));
    out.extend_from_slice(&body);
    out
}

/// Read a `.pidx` sidecar (`encode_sidecar`).
pub fn decode_sidecar(bytes: &[u8]) -> Result<(Pages, KeyFilter), DecodeError> {
    let (crc, body) = bytes.split_at_checked(4).ok_or(DecodeError::Invalid("sidecar too short"))?;
    if crc != crc32c::crc32c(body).to_le_bytes() {
        return Err(DecodeError::Invalid("sidecar checksum"));
    }
    let mut d = Dec::new(body);
    let pages = Pages::decode(&mut d)?;
    let filter = KeyFilter::decode(&mut d)?;
    d.finish()?;
    Ok((pages, filter))
}

/// The page index and key filter of whole snapshot file `r` (a base the
/// helper merged: its `.pidx` sidecar), from one sequential read of it.
pub fn index_file(r: &mut dyn std::io::Read) -> std::io::Result<(Pages, KeyFilter)> {
    use crate::codec::{get_index, read_record_io};
    use crate::snapshot::{get_bkey, header_index, is_last_global, REC_END, REC_HEADER, REC_KEY, REC_TOMB};
    let bad = |what: &str| std::io::Error::new(std::io::ErrorKind::InvalidData, format!("indexing a snapshot file: {what}"));
    let (mut pages, mut filter) = (Pages::default(), KeyFilter::default());
    let mut offset = 0u64;
    let header = read_record_io(r)?.ok_or_else(|| bad("empty snapshot file"))?;
    offset = offset.saturating_add(FRAME_HEADER as u64 + header.len() as u64);
    let expected_index = {
        let mut d = Dec::new(&header);
        if d.u8().map_err(|_| bad("header tag"))? != REC_HEADER {
            return Err(bad("snapshot must start with a header"));
        }
        let idx = header_index(&mut d).map_err(|_| bad("snapshot header"))?;
        d.finish().map_err(|_| bad("snapshot header trailing"))?;
        idx
    };
    loop {
        let rec = read_record_io(r)?.ok_or_else(|| bad("snapshot without a global record"))?;
        offset = offset.saturating_add(FRAME_HEADER as u64 + rec.len() as u64);
        if is_last_global(&rec).map_err(|_| bad("global record"))? {
            break;
        }
    }
    let mut last: Option<BKey> = None;
    let mut seen = 0u64;
    loop {
        let rec = read_record_io(r)?.ok_or_else(|| bad("snapshot without an end record"))?;
        let next = offset.saturating_add(FRAME_HEADER as u64 + rec.len() as u64);
        let mut d = Dec::new(&rec);
        match d.u8().map_err(|_| bad("empty record"))? {
            tag @ (REC_KEY | REC_TOMB) => {
                let k = get_bkey(&mut d).map_err(|_| bad("record key"))?;
                if last.is_some_and(|prev| prev >= k) {
                    return Err(bad("snapshot keys out of order"));
                }
                last = Some(k);
                seen += 1;
                pages.note(k, offset);
                if tag == REC_KEY {
                    filter.insert(k.1);
                }
                offset = next;
            }
            REC_END => {
                let index = get_index(&mut d).map_err(|_| bad("end index"))?;
                let count = d.u64().map_err(|_| bad("end count"))?;
                d.finish().map_err(|_| bad("end trailing"))?;
                if index != expected_index || count != seen {
                    return Err(bad("snapshot end does not match"));
                }
                if read_record_io(r)?.is_some() {
                    return Err(bad("data after the snapshot end"));
                }
                pages.end(offset);
                return Ok((pages, filter));
            }
            _ => return Err(bad("unexpected snapshot record")),
        }
    }
}

/// A slot id that names no file.
pub(crate) const NO_FILE: u32 = u32::MAX;

/// What a file slot is for the cache.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SlotState {
    /// Being written by the running snapshot.
    Writing,
    /// Complete on disk: its records may stand for units that left RAM.
    Durable,
    /// Its snapshot was aborted: nothing refers to it.
    Aborted,
}

/// A snapshot file the cache may read units from.
#[derive(Debug)]
struct Slot {
    file: SnapFileId,
    /// Itself, or the newer whole file that holds every record it holds
    /// (`adopt`).
    alias: u32,
    state: SlotState,
    pages: Pages,
    /// Keys of a whole file (`IndexOnly` reads absent keys through it).
    filter: Option<KeyFilter>,
}

impl Slot {
    /// Nothing is read through its tables any more.
    fn free_tables(&mut self) {
        self.pages = Pages::default();
        self.filter = None;
    }
}

/// A key out of RAM (`out`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Out {
    /// Its bytes are in this slot.
    In(u32),
    /// Removed after the base (written as a tombstone in this slot).
    Gone(u32),
}

/// A unit in RAM.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Res {
    /// The slot holding its newest bytes (`NO_FILE`: in no file yet).
    pub(crate) file: u32,
    /// Its place in `ring`.
    at: u32,
    /// `Unit::ram` when last counted.
    pub(crate) ram: u32,
    /// The CLOCK reference bit.
    refd: bool,
}

/// The cache state of one group's units (only used when `Unit::EVICT` is on).
#[derive(Debug, Default)]
pub(crate) struct Cache {
    pub(crate) res: FastMap<Key, Res>,
    ring: Vec<Key>,
    hand: usize,
    pub(crate) out: FastMap<Key, Out>,
    /// The slots from id `first` on. Those before it are gone: the base
    /// holds every record they held, and their ids stand for it.
    slots: VecDeque<Slot>,
    first: u32,
    /// The adopted base: the newest whole file every older slot aliases to.
    base: Option<u32>,
    /// Sum of `Res::ram`.
    pub(crate) bytes: usize,
    /// Units a waiting step reads (in RAM or being read): they stay in
    /// RAM until it runs. Counted per waiting step.
    pub(crate) pins: FastMap<Key, u32>,
    /// Bytes the waiting steps hold (`Units::pin`).
    pub(crate) pinned_bytes: usize,
    /// Bytes of units in RAM the hand keeps below (0: none).
    pub(crate) budget: usize,
    /// A full lap of the hand found nothing to drop while over the budget
    /// (`Units::make_room`): set until something that may make a victim
    /// changes (bytes, a file completes, a pin goes, the budget).
    pub(crate) dry: bool,
    /// Steps that touched a unit out of RAM (a bug; the node stops on it).
    pub(crate) violations: std::cell::Cell<u64>,
    /// Units read back.
    pub(crate) loads: u64,
    /// Units dropped from RAM.
    pub(crate) evictions: u64,
    /// Strict checks (tests, the simulator): IndexOnly also notes the units
    /// left in the base, so a step on one is counted too. Off, nothing is
    /// kept.
    pub(crate) strict: bool,
    pub(crate) left_in_base: FastSet<Key>,
}

impl Cache {
    /// The unit `k` is in RAM with `ram` bytes (new or changed): count it.
    pub(crate) fn resident(&mut self, k: Key, ram: usize, file: Option<u32>) {
        let ram = u32::try_from(ram).unwrap_or(u32::MAX);
        self.dry = false;
        match self.res.get_mut(&k) {
            Some(r) => {
                self.bytes = self.bytes.saturating_sub(r.ram as usize).saturating_add(ram as usize);
                r.ram = ram;
                r.refd = true;
                if let Some(f) = file {
                    r.file = f;
                }
            }
            None => {
                let at = u32::try_from(self.ring.len()).unwrap_or(u32::MAX);
                self.ring.push(k);
                self.bytes = self.bytes.saturating_add(ram as usize);
                self.res.insert(k, Res { file: file.unwrap_or(NO_FILE), at, ram, refd: true });
            }
        }
    }

    /// Unit `k` left RAM (removed or evicted): forget its RAM entry.
    pub(crate) fn gone_from_ram(&mut self, k: Key) -> Option<Res> {
        let r = self.res.remove(&k)?;
        self.dry = false;
        self.bytes = self.bytes.saturating_sub(r.ram as usize);
        let at = r.at as usize;
        self.ring.swap_remove(at);
        if let Some(moved) = self.ring.get(at).copied() {
            if let Some(m) = self.res.get_mut(&moved) {
                m.at = r.at;
            }
        }
        Some(r)
    }

    /// The CLOCK bit of a unit in RAM (a step is about to touch it).
    pub(crate) fn touch(&mut self, k: Key) -> bool {
        match self.res.get_mut(&k) {
            Some(r) => {
                r.refd = true;
                true
            }
            None => false,
        }
    }

    fn slot(&self, s: u32) -> Option<&Slot> {
        self.slots.get(s.checked_sub(self.first)? as usize)
    }

    fn slot_mut(&mut self, s: u32) -> Option<&mut Slot> {
        self.slots.get_mut(s.checked_sub(self.first)? as usize)
    }

    /// The slot `s` resolves to.
    fn alias(&self, s: u32) -> u32 {
        if s < self.first {
            return self.base.unwrap_or(NO_FILE);
        }
        self.slot(s).map_or(NO_FILE, |slot| slot.alias)
    }

    /// True if slot `s` is complete on disk.
    pub(crate) fn durable(&self, s: u32) -> bool {
        self.slot(self.alias(s)).is_some_and(|slot| slot.state == SlotState::Durable)
    }

    /// A new file slot.
    pub(crate) fn open(&mut self, file: SnapFileId, state_durable: bool) -> u32 {
        let id = u32::try_from(self.slots.len()).map_or(NO_FILE, |n| n.saturating_add(self.first));
        let state = if state_durable { SlotState::Durable } else { SlotState::Writing };
        self.slots.push_back(Slot { file, alias: id, state, pages: Pages::default(), filter: None });
        id
    }

    /// Note a record of `k` at `offset` in slot `s` (and its key in the
    /// filter of a whole file).
    pub(crate) fn note(&mut self, s: u32, k: BKey, offset: u64, filter: bool) {
        if let Some(slot) = self.slot_mut(s) {
            slot.pages.note(k, offset);
            if filter {
                slot.filter.get_or_insert_with(KeyFilter::default).insert(k.1);
            }
        }
    }

    /// The key records of slot `s` end at `offset`.
    pub(crate) fn note_end(&mut self, s: u32, offset: u64) {
        if let Some(slot) = self.slot_mut(s) {
            slot.pages.end(offset);
        }
    }

    /// Slot `s` is complete on disk.
    pub(crate) fn complete(&mut self, s: u32) {
        if let Some(slot) = self.slot_mut(s) {
            if slot.state == SlotState::Writing {
                slot.state = SlotState::Durable;
                self.dry = false;
            }
        }
    }

    /// Slot `s` will never be complete.
    pub(crate) fn aborted(&mut self, s: u32) {
        if let Some(slot) = self.slot_mut(s) {
            slot.state = SlotState::Aborted;
            slot.free_tables();
        }
    }

    /// The slot of `file`, if open.
    pub(crate) fn slot_of(&self, file: SnapFileId) -> Option<u32> {
        let i = self.slots.iter().rposition(|s| s.file == file)?;
        u32::try_from(i).ok().map(|i| i + self.first)
    }

    /// Make the whole file in slot `b` the base: every older slot aliases to
    /// it (it holds the newest record of every key at or below its index)
    /// and goes, and with `index_only`, the `out` entries it covers are
    /// dropped. O(slots + out).
    pub(crate) fn adopt(&mut self, b: u32, index_only: bool) {
        let Some(at) = self.slot(b).map(|s| s.file.index) else { return };
        for (s, id) in self.slots.iter_mut().zip(self.first..) {
            if id != b && s.file.index <= at {
                s.alias = b;
                s.free_tables();
            }
        }
        self.base = Some(b);
        while self.first != b && self.slots.front().is_some_and(|s| s.alias == b) {
            self.slots.pop_front();
            self.first += 1;
        }
        if index_only {
            let (slots, first) = (&self.slots, self.first);
            let covered = |s: u32| s.checked_sub(first).is_none_or(|i| slots.get(i as usize).is_some_and(|sl| sl.alias == b));
            let strict = self.strict;
            let res = &self.res;
            let left_in_base = &mut self.left_in_base;
            self.out.retain(|k, o| match *o {
                Out::In(s) if covered(s) => {
                    if strict && !res.contains_key(k) {
                        left_in_base.insert(*k);
                    }
                    false
                }
                Out::Gone(s) if covered(s) => {
                    if strict {
                        left_in_base.remove(k);
                    }
                    false
                }
                Out::In(_) | Out::Gone(_) => true,
            });
            if self.out.is_empty() {
                self.out = FastMap::default();
            } else if self.out.len().saturating_mul(4) < self.out.capacity() {
                self.out.shrink_to_fit();
            }
        }
    }

    /// Give slot `s` an index and filter built elsewhere (a `.pidx`).
    pub(crate) fn set_index(&mut self, s: u32, pages: Pages, filter: KeyFilter) {
        if let Some(slot) = self.slot_mut(s) {
            slot.pages = pages;
            slot.filter = Some(filter);
        }
    }

    /// The span read for `k` in slot `s` (`None`: the file has no page for it).
    pub(crate) fn read_in(&self, s: u32, k: BKey) -> Option<SpanRead> {
        let slot = self.slot(self.alias(s))?;
        let (offset, len) = slot.pages.span(k)?;
        Some(SpanRead { file: slot.file, offset, len })
    }

    /// Where `k` might be in the base: `None` if the base surely lacks it.
    pub(crate) fn read_in_base(&self, k: BKey) -> Option<SpanRead> {
        let b = self.base?;
        let slot = self.slot(b)?;
        if !slot.filter.as_ref().is_some_and(|f| f.maybe(k.1)) {
            return None;
        }
        self.read_in(b, k)
    }

    /// The base slot.
    pub(crate) fn base(&self) -> Option<u32> {
        self.base
    }

    /// The file of slot `s` after aliasing.
    pub(crate) fn file_of(&self, s: u32) -> Option<SnapFileId> {
        self.slot(self.alias(s)).map(|slot| slot.file)
    }

    /// The file and byte range `[start, end)` of vshard `v`'s records in the
    /// base, if it has any.
    pub(crate) fn base_vshard_extent(&self, v: VShardId) -> Option<(SnapFileId, u64, u64)> {
        let slot = self.slot(self.base?)?;
        let (start, end) = slot.pages.vshard_span(v);
        (end > start).then_some((slot.file, start, end))
    }

    /// The next chunk (at most `BASE_SPAN_CHUNK` bytes) of vshard `v`'s
    /// records in the base from offset `from` onward, if any remain.
    pub(crate) fn base_vshard_span(&self, v: VShardId, from: u64) -> Option<SpanRead> {
        let (file, start, end) = self.base_vshard_extent(v)?;
        let offset = from.max(start);
        if offset >= end {
            return None;
        }
        let len = (end - offset).min(BASE_SPAN_CHUNK) as u32;
        Some(SpanRead { file, offset, len })
    }

    /// The base: its file, slot, and the span of its key records.
    pub(crate) fn base_extent(&self) -> Option<(SnapFileId, u32, u64, u64)> {
        let b = self.base?;
        let slot = self.slot(b)?;
        let start = slot.pages.first.first().map_or(slot.pages.keys_end, |e| e.1);
        Some((slot.file, b, start, slot.pages.keys_end))
    }

    /// The oldest file a read may still need: local files below it may go.
    pub(crate) fn floor(&self) -> Option<LogIndex> {
        self.slots.iter().zip(self.first..).filter(|(s, id)| s.alias == *id && s.state == SlotState::Durable).map(|(s, _)| s.file.index).min()
    }

    /// The next unit the CLOCK hand drops while over the budget, looking
    /// at most `*steps` more units: one with its bit set loses the bit,
    /// one that is clean (`clean(k)`, its file complete, no waiting step
    /// pinned it) is returned
    /// with its file. The caller removes it (`gone_from_ram`).
    pub(crate) fn victim(&mut self, steps: &mut usize, mut clean: impl FnMut(Key) -> bool) -> Option<(Key, u32)> {
        while self.budget > 0 && self.bytes > self.budget && *steps > 0 && !self.ring.is_empty() {
            *steps -= 1;
            if self.hand >= self.ring.len() {
                self.hand = 0;
            }
            let k = *self.ring.get(self.hand)?;
            let r = self.res.get_mut(&k)?;
            if r.refd {
                r.refd = false;
                self.hand += 1;
                continue;
            }
            let file = r.file;
            if file != NO_FILE && self.durable(file) && !self.pins.contains_key(&k) && clean(k) {
                // `gone_from_ram` moves the last key into this place.
                return Some((k, file));
            }
            self.hand += 1;
        }
        None
    }

    /// Units in RAM (the hand's lap).
    pub(crate) fn ring_len(&self) -> usize {
        self.ring.len()
    }

    /// RAM of the cache's own tables.
    pub(crate) fn ram(&self) -> usize {
        let entry = std::mem::size_of::<Key>() + 8;
        (self.res.len() + self.ring.len() + self.out.len()) * entry
            + self.slots.iter().map(|s| std::mem::size_of::<Slot>() + s.pages.ram() + s.filter.as_ref().map_or(0, KeyFilter::ram)).sum::<usize>()
    }
}

/// One framed record of a span: its payload, the byte after the frame
/// header. Returns the record payloads in `bytes`, or an error for a frame
/// cut short or with a bad checksum.
pub(crate) fn span_records(bytes: &[u8]) -> impl Iterator<Item = Result<&[u8], DecodeError>> {
    let mut at = 0usize;
    std::iter::from_fn(move || {
        let rest = bytes.get(at..)?;
        if rest.is_empty() {
            return None;
        }
        let Some(head) = rest.get(..FRAME_HEADER) else {
            at = bytes.len();
            return Some(Err(DecodeError::Invalid("span cut inside a record header")));
        };
        let len = u32::from_le_bytes([head[0], head[1], head[2], head[3]]) as usize;
        let crc = u32::from_le_bytes([head[4], head[5], head[6], head[7]]);
        let Some(payload) = rest.get(FRAME_HEADER..FRAME_HEADER.saturating_add(len)) else {
            at = bytes.len();
            return Some(Err(DecodeError::Invalid("span cut inside a record")));
        };
        at = at.saturating_add(FRAME_HEADER + len);
        if crc32c::crc32c(payload) != crc {
            at = bytes.len();
            return Some(Err(DecodeError::Invalid("record checksum in span")));
        }
        Some(Ok(payload))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bk(id: u64) -> BKey {
        let k = Key::new(0, id);
        (k.vshard(), k)
    }

    #[test]
    fn a_page_span_holds_the_record_of_its_key() {
        let mut keys: Vec<BKey> = (1..=50).map(bk).collect();
        keys.sort_unstable();
        let mut p = Pages::default();
        // Records of 1,000 bytes from offset 100.
        for (i, k) in keys.iter().enumerate() {
            p.note(*k, 100 + 1_000 * i as u64);
        }
        p.end(100 + 50_000);
        for (i, k) in keys.iter().enumerate() {
            let at = 100 + 1_000 * i as u64;
            let (start, len) = p.span(*k).unwrap();
            assert!(start <= at && at + 1_000 <= start + u64::from(len), "key {i}");
            assert!(len <= 5_000, "about one page");
        }
        let before = (VShardId(0), Key::new(0, 0));
        assert!(before < keys[0]);
        assert_eq!(p.span(before), None, "below the first key: absent");
    }

    /// A restore opens the newest file first: a delta newer than a merged
    /// base stays, whatever goes behind it, and every id stands for the
    /// file that holds its records.
    #[test]
    fn a_replaced_file_goes_and_its_id_stands_for_the_base() {
        let mut c = Cache::default();
        let open = |c: &mut Cache, index| {
            let s = c.open(SnapFileId { index: LogIndex(index), base: false }, true);
            c.note(s, bk(1), 0, true);
            c.note_end(s, 100);
            s
        };
        let file_index = |c: &Cache, s| c.file_of(s).map(|f| f.index.0);
        let delta = open(&mut c, 30);
        let first = open(&mut c, 10);
        c.adopt(first, true);
        let one = c.ram();
        let second = open(&mut c, 20);
        c.adopt(second, true);
        assert_eq!([delta, first, second].map(|s| file_index(&c, s)), [Some(30), Some(20), Some(20)]);
        assert_eq!((c.floor(), c.slots.len()), (Some(LogIndex(20)), 3));
        assert_eq!(c.ram(), one + std::mem::size_of::<Slot>(), "the first base's tables are freed");
        let third = open(&mut c, 40);
        c.adopt(third, true);
        assert_eq!([delta, first, second, third].map(|s| file_index(&c, s)), [Some(40); 4]);
        assert!(c.durable(delta) && c.read_in(delta, bk(1)).is_some());
        assert_eq!((c.floor(), c.slots.len(), c.base()), (Some(LogIndex(40)), 1, Some(third)));
        let next = open(&mut c, 50);
        assert_eq!((next, c.slot_of(SnapFileId { index: LogIndex(50), base: false })), (third + 1, Some(third + 1)));
        assert_eq!(c.slot_of(SnapFileId { index: LogIndex(10), base: false }), None);
    }

    #[test]
    fn a_long_record_is_one_span() {
        let mut p = Pages::default();
        p.note(bk(1), 10);
        p.note(bk(2), 10 + 50_000);
        p.end(10 + 50_010);
        let mut ks = [bk(1), bk(2)];
        ks.sort_unstable();
        // Whichever sorts first spans the 50 KB record.
        let first = if ks[0] == bk(1) { 10 } else { 10 + 50_000 };
        assert_eq!(p.span(ks[0]).map(|s| s.0), Some(first));
    }

    #[test]
    fn the_page_index_round_trips_and_refuses_disorder() {
        let mut keys: Vec<BKey> = (1..=20).map(bk).collect();
        keys.sort_unstable();
        let mut p = Pages::default();
        for (i, k) in keys.iter().enumerate() {
            p.note(*k, 5_000 * i as u64);
        }
        p.end(200_000);
        let mut f = KeyFilter::default();
        for k in &keys {
            f.insert(k.1);
        }
        let bytes = encode_sidecar(&p, &f);
        assert_eq!(decode_sidecar(&bytes).unwrap(), (p.clone(), f));
        let mut bad = bytes.clone();
        bad[10] ^= 1;
        assert!(decode_sidecar(&bad).is_err(), "checksum");
        let mut body = Vec::new();
        let mut q = p.clone();
        q.first.swap(0, 1);
        q.encode(&mut body);
        assert!(Pages::decode(&mut Dec::new(&body)).is_err());
    }

    #[test]
    fn the_filter_has_no_false_negatives_and_few_false_positives() {
        let mut f = KeyFilter::default();
        for id in 0..20_000 {
            f.insert(Key::new(1, id));
        }
        assert!((0..20_000).all(|id| f.maybe(Key::new(1, id))));
        let fp = (100_000..200_000).filter(|id| f.maybe(Key::new(1, *id))).count();
        assert!(fp < 3_000, "false positives {fp} of 100,000");
        assert!(f.ram() < 20_000 * 3, "about 1.25 B per key, at most twice that");
    }

    #[test]
    fn a_vshard_span_covers_its_records() {
        let mut keys: Vec<BKey> = (1..=3_000).map(bk).collect();
        keys.sort_unstable();
        let mut p = Pages::default();
        for (i, k) in keys.iter().enumerate() {
            p.note(*k, 300 * i as u64);
        }
        p.end(300 * 3_000);
        for v in [keys[0].0, keys[1_500].0, keys[2_999].0] {
            let (start, end) = p.vshard_span(v);
            for (i, _) in keys.iter().enumerate().filter(|(_, k)| k.0 == v) {
                let at = 300 * i as u64;
                assert!(start <= at && at + 300 <= end, "vshard {v:?} key {i}");
            }
        }
    }

    #[test]
    fn span_records_checks_frames() {
        let mut out = Vec::new();
        crate::codec::put_record(&mut out, b"abc");
        crate::codec::put_record(&mut out, b"de");
        let got: Vec<_> = span_records(&out).collect::<Result<_, _>>().unwrap();
        assert_eq!(got, vec![&b"abc"[..], &b"de"[..]]);
        assert!(span_records(&out[..out.len() - 1]).any(|r| r.is_err()));
        let mut bad = out.clone();
        bad[9] ^= 1;
        assert!(span_records(&bad).any(|r| r.is_err()));
    }

    #[test]
    fn index_file_rejects_truncation_missing_end_and_oversized_length() {
        use crate::codec::{put_record, READ_AHEAD, RECORD_MAX};
        use crate::snapshot::{key_record, test_file};
        use crate::tiny::Tiny;
        use plinth_core::GroupId;

        let mut keys: Vec<BKey> = (1..=40).map(bk).collect();
        keys.sort_unstable();
        let recs: Vec<Vec<u8>> = keys
            .iter()
            .enumerate()
            .map(|(i, &k)| key_record(k, Some(&Tiny { n: i as u32 + 1, ..Tiny::default() })))
            .collect();
        let rec_refs: Vec<&[u8]> = recs.iter().map(Vec::as_slice).collect();
        let file = test_file(GroupId(1), LogIndex(0), LogIndex(10), &rec_refs);

        // Sanity: the complete file indexes cleanly and finds every key.
        let (pages, filter) = index_file(&mut file.as_slice()).unwrap();
        for &k in &keys {
            assert!(pages.span(k).is_some());
            assert!(filter.maybe(k.1));
        }

        // 1. Truncated at a record boundary (missing REC_END): must fail rather
        // than returning a partial index/filter.
        let end_frame_len = FRAME_HEADER + 1 + 8 + 8;
        let truncated = &file[..file.len() - end_frame_len];
        let mut without_end = truncated;
        assert!(index_file(&mut without_end).is_err(), "truncated base without REC_END must fail");

        // 2. Truncated mid-header (1..FRAME_HEADER bytes left at EOF): must fail.
        let mut mid_header = truncated.to_vec();
        mid_header.extend_from_slice(&[1, 2, 3]);
        assert!(index_file(&mut mid_header.as_slice()).is_err(), "truncated record header must fail");

        // 3. Empty input: must fail (no header or end record).
        assert!(index_file(&mut &b""[..]).is_err(), "empty file must fail");

        // 4. Corrupt length claiming 16 MiB on a short stream: must not request
        // a buffer larger than READ_AHEAD.
        struct Widest<'a> {
            data: &'a [u8],
            widest: usize,
        }
        impl std::io::Read for Widest<'_> {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                self.widest = self.widest.max(buf.len());
                self.data.read(buf)
            }
        }
        let mut claimed = (16u32 << 20).to_le_bytes().to_vec();
        claimed.extend_from_slice(&[0; 4]);
        claimed.extend_from_slice(&[7; 64]);
        let mut w = Widest { data: &claimed, widest: 0 };
        assert!(index_file(&mut w).is_err(), "truncated large record must fail");
        assert!(w.widest <= READ_AHEAD, "asked to fill {} bytes (> READ_AHEAD)", w.widest);

        // 5. Corrupt length > RECORD_MAX (u32::MAX): must fail before allocating.
        let mut huge = Vec::new();
        huge.extend_from_slice(&(RECORD_MAX as u32 + 1).to_le_bytes());
        huge.extend_from_slice(&0u32.to_le_bytes());
        assert!(index_file(&mut huge.as_slice()).is_err(), "record length > RECORD_MAX must fail");

        // 6. Trailing record after REC_END: must fail.
        let mut trailing = file.clone();
        put_record(&mut trailing, b"extra");
        assert!(index_file(&mut trailing.as_slice()).is_err(), "trailing data after REC_END must fail");
    }
}
