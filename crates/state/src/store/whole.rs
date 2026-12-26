//! A whole snapshot of a units map in RAM-cache mode (`Unit::EVICT` on).
//!
//! Units out of RAM are not in the map, so a whole file cannot be written
//! from it alone. It is a merge, in key order, of:
//! - the units in RAM when it began (`snap_pending`, copied on write as for
//!   any snapshot);
//! - the base file's records, copied raw: those of units still out of RAM
//!   whose newest bytes are the base's;
//! - units out of RAM whose newest bytes are in a newer file (`outs`), each
//!   read with one span read;
//! - units read back into RAM during the snapshot before it reached them
//!   (`saved`, their bytes as they were when it began).
//!
//! It is sans-IO like the rest: `take` says which read it needs, the node
//! does it and hands the bytes to `feed`.

use plinth_core::{FastMap, Key};
use plinth_wire::DecodeError;

use super::{BKey, Units, Unit};
use crate::cache::{span_records, Evict, Out, SnapFileId, SpanRead};
use crate::codec::{Dec, RecordStream};
use crate::snapshot::{get_bkey, REC_KEY, REC_TOMB};

/// Bytes per read of the base file.
const BASE_READ_BYTES: u64 = 1 << 20;

/// The read a whole snapshot waits for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Want {
    /// The next bytes of the base.
    Base(SpanRead),
    /// The span holding one unit out of RAM.
    Unit(BKey, SpanRead),
}

/// A whole snapshot being merged (module docs).
pub(crate) struct WholeRun {
    base: SnapFileId,
    /// The base's own slot: an out entry naming it means "in the base".
    base_slot: u32,
    /// Next base offset to read, and where its key records end.
    at: u64,
    end: u64,
    stream: RecordStream,
    /// The next base record not yet merged.
    head: Option<(BKey, Vec<u8>)>,
    /// Out-of-RAM units in newer files when it began, ascending, and the
    /// next one to merge.
    outs: Vec<(BKey, u32)>,
    out_at: usize,
    /// Units read back meanwhile, ahead of the merge: their bytes then.
    saved: FastMap<Key, Vec<u8>>,
    /// The last key written.
    last: Option<BKey>,
    want: Option<Want>,
}

/// What the whole snapshot does next.
pub(crate) enum WholeStep {
    /// Write this record payload of key `k`.
    Record(BKey, Vec<u8>),
    /// Wait for this read (`whole_feed`).
    Read,
    /// Every key is written.
    Done,
}

impl<U: Unit> Units<U> {
    /// Start merging a whole snapshot (after `snapshot_start` of a
    /// `mark_all_dirty` state), if the map has a base to merge with.
    pub(crate) fn whole_begin(&mut self) {
        let Some((base, base_slot, at, end)) = self.cache.base_extent() else { return };
        let cache = &self.cache;
        let base_file = cache.file_of(base_slot);
        let mut outs: Vec<(BKey, u32)> = cache
            .out
            .iter()
            .filter_map(|(k, o)| match o {
                Out::In(s) if cache.file_of(*s) != base_file => Some((super::bkey(*k), *s)),
                _ => None,
            })
            .collect();
        outs.sort_unstable();
        self.whole = Some(WholeRun {
            base,
            base_slot,
            at,
            end,
            stream: RecordStream::default(),
            head: None,
            outs,
            out_at: 0,
            saved: FastMap::default(),
            last: None,
            want: None,
        });
    }

    /// True while a whole snapshot is being merged.
    pub(crate) fn whole_active(&self) -> bool {
        self.whole.is_some()
    }

    /// The read a whole snapshot waits for, if any.
    pub(crate) fn whole_wants(&self) -> Option<SpanRead> {
        match self.whole.as_ref()?.want? {
            Want::Base(r) | Want::Unit(_, r) => Some(r),
        }
    }

    /// Unit `k` was read back into RAM with record `payload` while a whole
    /// snapshot runs: keep its bytes if the merge has not reached it.
    pub(crate) fn whole_loaded(&mut self, k: BKey, payload: &[u8]) {
        let pending = self.snap.snap_pending.contains(&k);
        if let Some(w) = self.whole.as_mut() {
            if !pending && w.last.is_none_or(|l| k > l) {
                w.saved.entry(k.1).or_insert_with(|| payload.to_vec());
            }
        }
    }

    /// The bytes of the read `whole_wants` named.
    pub(crate) fn whole_feed(&mut self, read: &SpanRead, bytes: &[u8]) -> Result<(), DecodeError> {
        let Some(w) = self.whole.as_mut() else { return Ok(()) };
        match w.want {
            Some(Want::Base(r)) if r == *read => {
                w.want = None;
                if bytes.is_empty() {
                    return Err(DecodeError::Invalid("base file shorter than its index"));
                }
                w.stream.push(bytes);
                w.at = w.at.saturating_add(bytes.len() as u64);
            }
            Some(Want::Unit(k, r)) if r == *read => {
                w.want = None;
                let payload = unit_payload(k, bytes)?.ok_or(DecodeError::Invalid("a unit out of RAM is missing from its file"))?;
                w.saved.insert(k.1, payload);
            }
            _ => {}
        }
        Ok(())
    }

    /// The next step of the whole snapshot.
    pub(crate) fn whole_take(&mut self) -> Result<WholeStep, DecodeError> {
        loop {
            let Some(w) = self.whole.as_mut() else { return Ok(WholeStep::Done) };
            if w.want.is_some() {
                return Ok(WholeStep::Read);
            }
            if w.head.is_none() && (w.at < w.end || !w.stream.is_empty()) {
                match w.stream.next()? {
                    Some(p) => {
                        let mut d = Dec::new(&p);
                        let tag = d.u8()?;
                        if tag == REC_KEY || tag == REC_TOMB {
                            w.head = Some((get_bkey(&mut d)?, p));
                        }
                        continue;
                    }
                    None if w.at < w.end => {
                        let len = (w.end - w.at).min(BASE_READ_BYTES);
                        let r = SpanRead { file: w.base, offset: w.at, len: len as u32 };
                        w.want = Some(Want::Base(r));
                        return Ok(WholeStep::Read);
                    }
                    None => return Err(DecodeError::Invalid("base cut inside a record")),
                }
            }
            let pending = self.pending_peek();
            let Some(w) = self.whole.as_mut() else { return Ok(WholeStep::Done) };
            let out = w.outs.get(w.out_at).map(|o| o.0);
            let base = w.head.as_ref().map(|h| h.0);
            let Some(k) = [pending, out, base].into_iter().flatten().min() else {
                return Ok(WholeStep::Done);
            };
            if pending == Some(k) {
                w.passed(k);
                return match self.snapshot_take_keyed() {
                    // A removed key: a whole file just lacks it.
                    Some((_, payload)) if payload.first() == Some(&REC_TOMB) => continue,
                    Some((k, payload)) => Ok(WholeStep::Record(k, payload)),
                    None => Ok(WholeStep::Done),
                };
            }
            if let Some(p) = w.saved.remove(&k.1) {
                w.passed(k);
                return Ok(WholeStep::Record(k, p));
            }
            if out == Some(k) {
                let slot = w.outs.get(w.out_at).map_or(0, |o| o.1);
                if matches!(self.cache.out.get(&k.1), Some(Out::In(s)) if *s == slot) {
                    let r = self.cache.read_in(slot, k).ok_or(DecodeError::Invalid("a unit out of RAM has no page"))?;
                    if let Some(w) = self.whole.as_mut() {
                        w.want = Some(Want::Unit(k, r));
                    }
                    return Ok(WholeStep::Read);
                }
                // Gone from `out` only by a load, which saved it, or written
                // already: nothing more to do for it.
                if let Some(w) = self.whole.as_mut() {
                    w.out_at += 1;
                }
                continue;
            }
            // Only the base holds k: keep its record if k is out of RAM with
            // its newest bytes there.
            let keep = match U::EVICT {
                Evict::PerKey => matches!(self.cache.out.get(&k.1), Some(Out::In(s)) if self.cache.file_of(*s) == self.cache.file_of(w.base_slot)),
                _ => !self.cache.out.contains_key(&k.1),
            };
            let head = w.head.take();
            w.passed(k);
            if let (true, Some((_, p))) = (keep, head) {
                return Ok(WholeStep::Record(k, p));
            }
        }
    }

    /// The next key of the running snapshot's units in RAM, without taking it.
    fn pending_peek(&mut self) -> Option<BKey> {
        loop {
            if let Some(k) = self.snap_batch.last() {
                return Some(*k);
            }
            let v = self.snap_vshards.pop()?;
            self.snap_batch = self.snap.snap_pending.keys_desc(v);
        }
    }

    /// Forget a whole snapshot (aborted, or written).
    pub(crate) fn whole_end(&mut self) {
        self.whole = None;
    }
}

impl WholeRun {
    /// Key `k` is written: drop what the other sources hold of it.
    fn passed(&mut self, k: BKey) {
        if self.head.as_ref().is_some_and(|h| h.0 == k) {
            self.head = None;
        }
        if self.outs.get(self.out_at).is_some_and(|o| o.0 == k) {
            self.out_at += 1;
        }
        self.saved.remove(&k.1);
        self.last = Some(k);
    }
}

/// The record payload of unit `k` in a span (`None`: not there, or a
/// tombstone).
pub(crate) fn unit_payload(k: BKey, bytes: &[u8]) -> Result<Option<Vec<u8>>, DecodeError> {
    for payload in span_records(bytes) {
        let payload = payload?;
        let mut d = Dec::new(payload);
        let tag = d.u8()?;
        if (tag == REC_KEY || tag == REC_TOMB) && get_bkey(&mut d)? == k {
            return Ok((tag == REC_KEY).then(|| payload.to_vec()));
        }
    }
    Ok(None)
}
