//! Tiny test stand-ins for an engine's types, so the shell's tests run
//! without the engine.

use plinth_core::cold::FileId;
use plinth_core::engine::Item;
use plinth_core::{Key, GroupId};
use plinth_wire::DecodeError;

use crate::cache::Evict;
use crate::codec::{put_u32, Dec, ItemCodec};
use crate::store::{BKey, Unit, UnitStatus};

/// A tiny item: a number, with no heap.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Note(pub(crate) u32);

impl Item for Note {
    fn heap_bytes(&self) -> usize {
        0
    }
    fn queue_bytes(&self) -> usize {
        4
    }
}

/// The codec of `Note`.
pub(crate) struct Notes;

impl ItemCodec for Notes {
    type Item = Note;
    const MIN_BYTES: usize = 4;
    fn put(item: &Note, out: &mut Vec<u8>) {
        put_u32(out, item.0);
    }
    fn get(d: &mut Dec<'_>) -> Result<Note, DecodeError> {
        Ok(Note(d.u32()?))
    }
}

/// A tiny unit: a counter, the cold-file bytes it refers to, its move
/// status (`None`: served) and move epoch, and whether a slice waits.
/// `M` picks its `Unit::EVICT`: 0 off, 1 per key, 2 index only.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct TinyOf<const M: u8> {
    pub(crate) n: u32,
    pub(crate) files: Vec<(FileId, u64)>,
    pub(crate) status: Option<UnitStatus>,
    pub(crate) epoch: u64,
    pub(crate) pending: bool,
}

/// A tiny unit that stays in RAM.
pub(crate) type Tiny = TinyOf<0>;

/// Its marks: the RAM of every unit.
#[derive(Debug, Default)]
pub(crate) struct TinyMarks {
    pub(crate) ram: usize,
}

impl<const M: u8> Unit for TinyOf<M> {
    const EVICT: Evict = match M {
        0 => Evict::Off,
        1 => Evict::PerKey,
        _ => Evict::IndexOnly,
    };
    type Facts = usize;
    type Marks = TinyMarks;
    fn created() -> Self {
        Self::default()
    }
    fn tidy(&mut self) {}
    fn encode(&self, out: &mut Vec<u8>) {
        put_u32(out, self.n);
    }
    fn decode(d: &mut Dec<'_>) -> Result<Self, DecodeError> {
        Ok(Self { n: d.u32()?, ..Self::default() })
    }
    fn ram(&self) -> usize {
        16 + self.n as usize
    }
    fn status(&self) -> UnitStatus {
        self.status.unwrap_or(UnitStatus::Active)
    }
    fn set_status(&mut self, status: UnitStatus) {
        self.status = Some(status);
    }
    fn epoch(&self) -> u64 {
        self.epoch
    }
    fn set_epoch(&mut self, epoch: u64) {
        self.epoch = epoch;
    }
    fn is_blank(&self) -> bool {
        self.n == 0 && self.files.is_empty()
    }
    fn has_pending(&self) -> bool {
        self.pending
    }

    fn export_extra(&self, _: BKey, _: &mut Vec<u8>) {}
    fn import_extra(_: u8, _: &mut Dec<'_>, _: Option<(BKey, &mut Self)>) -> Result<bool, DecodeError> {
        Ok(false)
    }
    fn facts(_: &TinyMarks, u: &Self, _: Option<&usize>) -> usize {
        u.ram()
    }
    fn changed(m: &mut TinyMarks, _: Key, before: Option<usize>, after: &usize) {
        m.ram = m.ram - before.unwrap_or(0) + after;
    }
    fn removed(m: &mut TinyMarks, _: Key, old: &Self) {
        m.ram -= old.ram();
    }
    fn cold_refs(&self, home: GroupId, mut f: impl FnMut(FileId, u64)) {
        self.files.iter().filter(|(file, _)| file.group == home).for_each(|(file, n)| f(*file, *n));
    }
}
