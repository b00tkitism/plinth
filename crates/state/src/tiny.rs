//! Tiny test stand-ins for an engine's types, so the shell's tests run
//! without the engine.

use plinth_core::cmd::{CoreCmd, CoreCmdRef, DeliveryAck, DeliverySpan, IndexMerge, LogCmd};
use plinth_core::cold::FileId;
use plinth_core::config::Tune;
use plinth_core::engine::{CoreAnswer, CoreReply, Cost, Engine, Item, ReplyClass, Route};
use plinth_core::request::{ClientRequest, CoreRequest, CoreRequestRef};
use plinth_core::{DcId, Key, GroupId, LogIndex, LogTime, StreamSeq};
use plinth_wire::DecodeError;

use crate::cache::{Evict, SnapFileId};
use crate::codec::{put_len, put_u32, put_u64, Dec, ItemCodec};
use crate::core_apply::Ctx;
use crate::hooks::{ShellEngine, SideTag};
use crate::store::{BKey, Unit, UnitStatus, Units};
use crate::warm::SegmentWriter;
use crate::{Effects, Shell, State};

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
        // Its block-file refs, if any, after it (the drain scan reads them).
        if !self.files.is_empty() {
            put_len(out, self.files.len());
            for (f, n) in &self.files {
                crate::gc::put_file_id(out, f);
                put_u64(out, *n);
            }
        }
    }
    fn decode(d: &mut Dec<'_>) -> Result<Self, DecodeError> {
        let n = d.u32()?;
        let mut files = Vec::new();
        if d.remaining() > 0 {
            for _ in 0..d.len("tiny files", crate::gc::FILE_ID_BYTES + 8)? {
                files.push((crate::gc::get_file_id(d)?, d.u64()?));
            }
        }
        Ok(Self { n, files, ..Self::default() })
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

/// Minimal client request for `TinyEngine`.
pub(crate) struct TinyReq;

impl From<CoreRequest> for TinyReq {
    fn from(_: CoreRequest) -> Self {
        Self
    }
}

impl ClientRequest for TinyReq {
    fn core(&self) -> Option<CoreRequestRef<'_>> {
        None
    }
}

/// Minimal log command for `TinyEngine`.
pub(crate) enum TinyCmd {
    Core(CoreCmd),
    Other,
}

impl From<CoreCmd> for TinyCmd {
    fn from(c: CoreCmd) -> Self {
        Self::Core(c)
    }
}

impl From<DeliveryAck<Note>> for TinyCmd {
    fn from(_: DeliveryAck<Note>) -> Self {
        Self::Other
    }
}

impl From<IndexMerge> for TinyCmd {
    fn from(_: IndexMerge) -> Self {
        Self::Other
    }
}

impl LogCmd for TinyCmd {
    fn core(&self) -> Option<CoreCmdRef<'_>> {
        match self {
            Self::Core(c) => Some(c.by_ref()),
            Self::Other => None,
        }
    }
    fn in_change_stream(&self) -> bool {
        false
    }
    fn delivery(&self) -> Option<DeliverySpan> {
        None
    }
    fn set_delivery_acked(&mut self, _: StreamSeq) {}
}

/// Minimal `ShellEngine` over `TinyOf<M>` for testing `Shell` and `State`
/// without a full engine crate.
pub(crate) struct TinyEngine<const M: u8>;

impl<const M: u8> Engine for TinyEngine<M> {
    const NAME: &'static str = "tiny";
    type Request = TinyReq;
    type Reply = CoreReply;
    type Cmd = TinyCmd;
    type Item = Note;
    type CacheEvent = ();
    type Push = ();
    fn route(_: &Self::Request) -> Route {
        Route::Invalid("tiny")
    }
    fn cost(_: &Self::Request) -> Cost {
        Cost { write: false }
    }
    fn reply_class(r: &Self::Reply) -> ReplyClass {
        if r.is_ok() { ReplyClass::Ok } else { ReplyClass::Err }
    }
    fn kind_name(_: u8) -> Option<&'static str> {
        None
    }
}

impl<const M: u8> ItemCodec for TinyEngine<M> {
    type Item = Note;
    const MIN_BYTES: usize = Notes::MIN_BYTES;
    fn put(item: &Note, out: &mut Vec<u8>) {
        Notes::put(item, out);
    }
    fn get(d: &mut Dec<'_>) -> Result<Note, DecodeError> {
        Notes::get(d)
    }
}

impl<const M: u8> ShellEngine for TinyEngine<M> {
    type Unit = TinyOf<M>;
    const BLOCK_WINDOWS_MS: (u64, u64) = (0, 0);
    fn new(_: GroupId, _: DcId, _: &Tune) -> Self {
        Self
    }
    fn new_units(home: GroupId, _: &Tune) -> Units<Self::Unit> {
        Units::new(home, TinyMarks::default())
    }
    fn core_reply(r: CoreReply) -> Self::Reply {
        r
    }
    fn core_answer(_: CoreAnswer<Self::Cmd>) -> Self::Reply {
        Ok(())
    }
    fn count_load(&mut self, _: &mut Shell<Self>, _: &Self::Cmd) {}
    fn apply_cmd(&mut self, _: &mut Shell<Self>, _: Ctx, _: &Self::Cmd, _: &mut Effects<Self>) -> Self::Reply {
        Ok(())
    }
    fn slice_pending(&self, _: &Shell<Self>) -> (bool, usize) {
        (false, 0)
    }
    fn slice_timers_due(&self, _: &Shell<Self>, _: LogTime) -> bool {
        false
    }
    fn slice_units(&mut self, _: &mut Shell<Self>, _: LogTime, _: &mut SegmentWriter, _: bool) -> bool {
        false
    }
    fn slice_after(&mut self, _: &mut Shell<Self>, _: LogTime) {}
    fn side_tag(_: u8) -> Option<SideTag> {
        None
    }
    fn side_header(_: &mut Dec<'_>) -> Result<(GroupId, LogIndex), DecodeError> {
        Err(DecodeError::Invalid("none"))
    }
    fn side_restore(&mut self, _: &mut Shell<Self>, _: u8, _: &mut Dec<'_>) -> Result<(), DecodeError> {
        Ok(())
    }
    fn side_end(_: &mut Dec<'_>) -> Result<(LogIndex, u64), DecodeError> {
        Err(DecodeError::Invalid("none"))
    }
    fn side_drop(&mut self) {}
    fn restored(&mut self, _: &mut Shell<Self>) {}
    fn unit_imported(&mut self, _: BKey, _: &Self::Unit) {}
    fn unit_replaced(&mut self, _: BKey, _: &Self::Unit) {}
    fn units_removed(&mut self, _: impl Fn(BKey) -> bool) {}
}

/// Write a snapshot of `state`'s units into the cache index so clean active
/// units can be evicted from RAM.
pub(crate) fn snapshot_units<const M: u8>(state: &mut State<TinyEngine<M>>, index: u64) {
    let u = &mut state.sh.units;
    let whole = u.snapshot_since() == LogIndex(0);
    u.snapshot_start(LogIndex(index));
    u.file_writing(SnapFileId { index: LogIndex(index), base: false }, whole);
    let mut off = 0u64;
    while let Some((k, p)) = u.snapshot_take_keyed() {
        u.file_note(k, off);
        off += p.len() as u64 + 8;
    }
    u.file_note_end(off);
    u.snapshot_done(LogIndex(index));
}
