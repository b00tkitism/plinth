//! `kvtest`: a key-value engine for tests only. It
//! has its own requests, replies, commands and outbox item, and names
//! no other engine's types, so running it through
//! `Node<E>` and the simulator proves the core serves any engine.
//!
//! - **Keys** are of kind 7 (`KV_KIND`), a kind the engine refuses.
//! - **Units** hold `{version, value, balance}` in RAM only: a slice writes
//!   nothing and there are no cold jobs; snapshots and moves carry the
//!   units as the shell encodes them.
//! - **Writes.** `Put` sets the value (optionally only at a version) and
//!   creates a key with `INITIAL_BALANCE`. `Transfer` debits `from` and
//!   sends a `Credit` to `to` through the core outbox; a credit to a key
//!   that does not exist comes back as a `Refund`, which is never sent back again.
//! - **Reads** answer from the state; the read cache is `()`.
//! - **Files.** `EngineFiles` refuses every build (there are none).

#![forbid(unsafe_code)]

mod apply;
mod feed;
mod files;
mod load;
mod probe;
mod types;

pub use feed::{KvState, REC_KV_STATE};
pub use load::KvLoad;
pub use probe::{KvCont, ALL, COLD, CONT, DUE, PROBE_PATH, WATCH_MAX};
pub use types::{key, KvCmd, KvItem, KvReply, KvRequest, KV_KIND};

use plinth_core::cmd::{CoreCmd, CursorCmd, RunRef};
use plinth_core::request::CoreRequest;
use plinth_core::config::{LoadConfig, Tune};
use plinth_core::engine::{CoreAnswer, CoreError, CoreReply, Cost, Engine, Pace, ReplyClass, Route, StreamEntry, TimerId};
use plinth_core::cold::FileId;
use plinth_core::peer::MovedUnit;
use plinth_core::{KeyAt, Key, DcId, GroupId, LogIndex, LogTime, MoveUnit, NodeId, StreamKey, StreamSeq, VShardId};
use plinth_state::codec::{get_key_at, put_record, put_u64, put_u8, Dec, ItemCodec};
use plinth_state::core_apply::Ctx;
use plinth_state::hooks::{CacheCounts, ColdJobs, Due, LeaderEngine, ReadStep, ShellEngine, SideTag};
use plinth_state::store::{bkey, BKey, Unit, UnitStatus, Units};
use plinth_state::warm::SegmentWriter;
use plinth_state::{Continuation, Effects, Prepared, PreparedDelivery, Queried, Shell};
use plinth_wire::DecodeError;
use plinth_state::cache::Evict;
use std::marker::PhantomData;

/// The state of a group running the engine.
pub type State = plinth_state::State<Kv>;
/// The state of a group running the engine in mode `M`.
pub type StateOf<M> = plinth_state::State<KvOf<M>>;

/// Whether kvtest's units may leave RAM (`Unit::EVICT`): [`Ram`] for
/// [`Kv`], [`PerKey`] for [`KvCache`], [`IndexOnly`] for [`KvIndexed`].
/// Nothing else differs, so a run of each checks the RAM cache against the
/// plain map.
pub trait KvMode: Clone + Copy + std::fmt::Debug + Default + PartialEq + Eq + Send + Sync + 'static {
    /// The units' `Unit::EVICT`.
    const EVICT: Evict;
    /// Probe mode (`probe`): the leader steps of these paths
    /// (`probe::CONT`, ...) read their units; 0 for none.
    const PROBE: u8 = 0;
    /// A put whose `if_version` the state denies is answered at once,
    /// without the log (`Prepared::Reply`).
    const EARLY: bool = false;
}

/// Every unit in RAM.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Ram;
/// Every unit in RAM, answering what it can without the log
/// (`KvMode::EARLY`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Early;
/// A RAM cache with an entry per unit out of RAM.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PerKey;
/// A RAM cache that keeps nothing for a unit of the base file.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IndexOnly;

impl KvMode for Ram {
    const EVICT: Evict = Evict::Off;
}
impl KvMode for Early {
    const EVICT: Evict = Evict::Off;
    const EARLY: bool = true;
}
impl KvMode for PerKey {
    const EVICT: Evict = Evict::PerKey;
}
impl KvMode for IndexOnly {
    const EVICT: Evict = Evict::IndexOnly;
}

/// A RAM cache (`PerKey` if `PER_KEY`, else `IndexOnly`) in probe mode on
/// the paths `PATHS` names (`probe::CONT | probe::DUE | ...`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Probe<const PER_KEY: bool, const PATHS: u8>;

impl<const PER_KEY: bool, const PATHS: u8> KvMode for Probe<PER_KEY, PATHS> {
    const EVICT: Evict = if PER_KEY { Evict::PerKey } else { Evict::IndexOnly };
    const PROBE: u8 = PATHS;
}

/// kvtest with every unit in RAM.
pub type Kv = KvOf<Ram>;
/// kvtest that answers a put denied by the state without the log.
pub type KvEarly = KvOf<Early>;
/// kvtest with a RAM cache, an entry per unit out of RAM.
pub type KvCache = KvOf<PerKey>;
/// kvtest with a RAM cache that keeps only the base's page index.
pub type KvIndexed = KvOf<IndexOnly>;
/// kvtest with a RAM cache whose leader steps of `PATHS` read their units
/// (`probe`).
pub type KvProbe<const PER_KEY: bool, const PATHS: u8> = KvOf<Probe<PER_KEY, PATHS>>;
/// One key of kvtest with every unit in RAM.
pub type KvUnit = KvUnitOf<Ram>;

/// A new key's balance: the total of a run is this times its keys.
pub const INITIAL_BALANCE: u64 = 100;

/// Side-part record: its header (group, index, time).
const REC_SIDE_HEADER: u8 = 200;
/// Side-part record: its end.
const REC_SIDE_END: u8 = 201;

/// The engine half of a group's state: the side part being written
/// (`side_begin`, `side_next`) and, in probe mode, the watched keys.
#[derive(Debug, Default)]
pub struct KvOf<M: KvMode> {
    side: Option<Vec<u8>>,
    /// States changed since the last slice, in apply order (`feed`).
    fed: Vec<KvState>,
    watch: Vec<Key>,
    /// The reindex jobs due, each a key's runs (no unit has any: a test sets
    /// them here).
    pub cold: Vec<(Key, Vec<RunRef>)>,
    mode: PhantomData<M>,
}

/// One key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KvUnitOf<M: KvMode> {
    /// Writes of the value so far (0: never written).
    pub version: u64,
    /// The value.
    pub value: u64,
    /// The balance transfers move.
    pub balance: u64,
    /// Changes so far (puts, debits, credits, refunds): orders the key's
    /// feed states.
    pub changes: u64,
    status: UnitStatus,
    epoch: u64,
    mode: PhantomData<M>,
}

impl<M: KvMode> Unit for KvUnitOf<M> {
    const EVICT: Evict = M::EVICT;
    type Facts = ();
    type Marks = ();

    fn created() -> Self {
        KvUnitOf { version: 0, value: 0, balance: 0, changes: 0, status: UnitStatus::Active, epoch: 0, mode: PhantomData }
    }

    fn tidy(&mut self) {}

    fn encode(&self, out: &mut Vec<u8>) {
        put_u64(out, self.version);
        put_u64(out, self.value);
        put_u64(out, self.balance);
        put_u64(out, self.changes);
        self.status.encode(out);
        put_u64(out, self.epoch);
    }

    fn decode(d: &mut Dec<'_>) -> Result<Self, DecodeError> {
        Ok(KvUnitOf { version: d.u64()?, value: d.u64()?, balance: d.u64()?, changes: d.u64()?, status: UnitStatus::decode(d)?, epoch: d.u64()?, mode: PhantomData })
    }

    fn ram(&self) -> usize {
        std::mem::size_of::<Self>()
    }

    fn status(&self) -> UnitStatus {
        self.status
    }

    fn set_status(&mut self, status: UnitStatus) {
        self.status = status;
    }

    fn epoch(&self) -> u64 {
        self.epoch
    }

    fn set_epoch(&mut self, epoch: u64) {
        self.epoch = epoch;
    }

    fn is_blank(&self) -> bool {
        self.version == 0 && self.balance == 0
    }

    fn has_pending(&self) -> bool {
        false
    }

    fn export_extra(&self, _k: BKey, _out: &mut Vec<u8>) {}

    fn import_extra(_tag: u8, _d: &mut Dec<'_>, _last: Option<(BKey, &mut Self)>) -> Result<bool, DecodeError> {
        Ok(false)
    }

    fn facts(_marks: &(), _u: &Self, _before: Option<&()>) {}

    fn changed(_marks: &mut (), _k: Key, _before: Option<()>, _after: &()) {}

    fn removed(_marks: &mut (), _k: Key, _old: &Self) {}

    fn cold_refs(&self, _home: GroupId, _f: impl FnMut(FileId, u64)) {}
}

impl<M: KvMode> Engine for KvOf<M> {
    const NAME: &'static str = "kvtest";
    type Request = KvRequest;
    type Reply = KvReply;
    type Cmd = KvCmd;
    type Item = KvItem;
    type CacheEvent = ();
    type Push = ();

    fn route(req: &KvRequest) -> Route {
        let key = match req {
            KvRequest::Get { key } | KvRequest::Put { key, .. } => *key,
            KvRequest::Transfer { from, to, .. } if to.key.kind == KV_KIND => *from,
            KvRequest::Transfer { .. } => return Route::Invalid("credit to a key of another kind"),
            // The node reads a group's log for any engine: routed by group.
            KvRequest::Core(CoreRequest::ReadLog { group, .. }) | KvRequest::Cursor { group, .. } => return Route::Group(*group),
            KvRequest::Core(_) => return Route::Invalid("core requests are the node's"),
        };
        if key.kind == KV_KIND {
            Route::Key(key)
        } else {
            Route::Invalid("not a kv key")
        }
    }

    fn cost(req: &KvRequest) -> Cost {
        Cost { write: !matches!(req, KvRequest::Get { .. }) }
    }

    fn reply_class(reply: &KvReply) -> ReplyClass {
        match reply {
            KvReply::Err(CoreError::RetryLater { ms }) => ReplyClass::RetryLater { ms: *ms },
            KvReply::Err(_) => ReplyClass::Err,
            _ => ReplyClass::Ok,
        }
    }

    fn kind_name(kind: u8) -> Option<&'static str> {
        (kind == KV_KIND).then_some("kv")
    }
}

impl<M: KvMode> ItemCodec for KvOf<M> {
    type Item = KvItem;
    /// A refund: its tag and amount.
    const MIN_BYTES: usize = 9;

    fn put(item: &KvItem, out: &mut Vec<u8>) {
        match item {
            KvItem::Credit { from, amount } => {
                put_u8(out, 0);
                plinth_state::codec::put_key_at(out, *from);
                put_u64(out, *amount);
            }
            KvItem::Refund { amount } => {
                put_u8(out, 1);
                put_u64(out, *amount);
            }
            KvItem::Stamp { value } => {
                put_u8(out, 2);
                put_u64(out, *value);
            }
        }
    }

    fn get(d: &mut Dec<'_>) -> Result<KvItem, DecodeError> {
        Ok(match d.u8()? {
            0 => KvItem::Credit { from: get_key_at(d)?, amount: d.u64()? },
            1 => KvItem::Refund { amount: d.u64()? },
            2 => KvItem::Stamp { value: d.u64()? },
            _ => return Err(DecodeError::Invalid("KvItem tag")),
        })
    }
}

impl<M: KvMode> ShellEngine for KvOf<M> {
    // No blocks: no windowed rows.
    const BLOCK_WINDOWS_MS: (u64, u64) = (0, 0);

    type Unit = KvUnitOf<M>;

    fn new(_group: GroupId, _dc: DcId, _tune: &Tune) -> Self {
        Self::default()
    }

    fn new_units(home: GroupId, _tune: &Tune) -> Units<KvUnitOf<M>> {
        Units::new(home, ())
    }

    fn core_reply(r: CoreReply) -> KvReply {
        match r {
            Ok(()) => KvReply::Done { version: 0 },
            Err(e) => KvReply::Err(e),
        }
    }

    fn core_answer(a: CoreAnswer<KvCmd>) -> KvReply {
        match a {
            CoreAnswer::Subscribed { not_leader } => KvReply::Subscribed { not_leader },
            CoreAnswer::Log { entries, last, trimmed } => KvReply::Log { entries, last, trimmed },
            CoreAnswer::Feed { chunks, not_leader, rewound } => KvReply::Feed { chunks, not_leader, rewound },
            CoreAnswer::FeedInfo { infos, not_leader } => KvReply::FeedInfo { infos, not_leader },
            CoreAnswer::Hello { wire, release } => KvReply::Hello { wire, release },
        }
    }

    fn count_load(&mut self, sh: &mut Shell<Self>, cmd: &KvCmd) {
        sh.load_total = sh.load_total.saturating_add(1);
        let key = match cmd {
            KvCmd::Put { key, .. } | KvCmd::Deliver { key, .. } => *key,
            KvCmd::Debit { from, .. } => *from,
            _ => return,
        };
        let n = sh.load.entry(key.vshard()).or_insert(0);
        *n = n.saturating_add(1);
    }

    fn apply_cmd(&mut self, sh: &mut Shell<Self>, ctx: Ctx, cmd: &KvCmd, fx: &mut Effects<Self>) -> KvReply {
        if let (true, KvCmd::Put { key, .. } | KvCmd::Deliver { key, .. }) = (M::PROBE & (DUE | COLD) != 0, cmd) {
            probe::watch(self, *key);
        }
        let key = match cmd {
            KvCmd::Put { key, .. } | KvCmd::Deliver { key, .. } => Some(*key),
            KvCmd::Debit { from, .. } => Some(*from),
            KvCmd::Ack(_) | KvCmd::Merge(_) | KvCmd::Core(_) => None,
        };
        let before = key.and_then(|k| sh.units.get(&bkey(k)).map(|u| (u.version, u.value, u.balance)));
        let reply = apply::apply(sh, ctx, cmd, fx);
        if let Some(k) = key {
            self.note_change(sh, k, before);
        }
        reply
    }

    fn cmd_touches(cmd: &KvCmd, mut f: impl FnMut(Key)) {
        match cmd {
            KvCmd::Put { key, .. } | KvCmd::Deliver { key, .. } => f(*key),
            KvCmd::Debit { from, .. } => f(*from),
            KvCmd::Ack(_) | KvCmd::Merge(_) | KvCmd::Core(_) => {}
        }
    }

    fn request_touches(request: &KvRequest, mut f: impl FnMut(Key)) {
        match request {
            KvRequest::Get { key } | KvRequest::Put { key, .. } => f(*key),
            KvRequest::Transfer { from, .. } => f(*from),
            KvRequest::Cursor { .. } | KvRequest::Core(_) => {}
        }
    }

    fn slice_pending(&self, _sh: &Shell<Self>) -> (bool, usize) {
        (!self.fed.is_empty(), self.fed.len().saturating_mul(feed::STATE_SEGMENT_BYTES))
    }

    fn slice_timers_due(&self, _sh: &Shell<Self>, _now: LogTime) -> bool {
        false
    }

    /// Each pending state: its record, then a feed entry attaching it,
    /// until the step is full (the rest waits for the next slice).
    /// Every state is written once, so what comes later joins the pass.
    fn slice_units(&mut self, _sh: &mut Shell<Self>, _time: LogTime, seg: &mut SegmentWriter, _start: bool) -> bool {
        if !seg.feed_on() {
            self.fed.clear();
            return false;
        }
        let mut done = 0;
        for state in &self.fed {
            if seg.full() {
                break;
            }
            let at = seg.add(state);
            let fed = seg.feed(&[(at.offset, at.len)], &state.entry_bytes());
            debug_assert_eq!(fed, Ok(()), "the record was just written");
            done += 1;
        }
        self.fed.drain(..done);
        !self.fed.is_empty()
    }

    fn slice_after(&mut self, _sh: &mut Shell<Self>, _time: LogTime) {}

    fn side_tag(tag: u8) -> Option<SideTag> {
        match tag {
            REC_SIDE_HEADER => Some(SideTag::Header),
            REC_SIDE_END => Some(SideTag::End),
            feed::REC_SIDE_FED => Some(SideTag::Body),
            _ => None,
        }
    }

    /// The part follows the snapshot chain: its header names the chain's
    /// last index (the shell checks the part's place).
    fn side_header(d: &mut Dec<'_>) -> Result<(GroupId, LogIndex), DecodeError> {
        let (group, index, _time) = (GroupId(d.u64()?), LogIndex(d.u64()?), d.u64()?);
        Ok((group, index))
    }

    /// A body record is a state waiting for the next slice (`feed`).
    fn side_restore(&mut self, _sh: &mut Shell<Self>, tag: u8, d: &mut Dec<'_>) -> Result<(), DecodeError> {
        if tag != feed::REC_SIDE_FED {
            return Err(DecodeError::BadTag { what: "kv side record", tag });
        }
        let state = KvState::get(d)?;
        d.finish()?;
        self.fed.push(state);
        Ok(())
    }

    /// The end names the header's index and the body records before it.
    fn side_end(d: &mut Dec<'_>) -> Result<(LogIndex, u64), DecodeError> {
        Ok((LogIndex(d.u64()?), d.u64()?))
    }

    fn side_drop(&mut self) {
        self.side = None;
    }

    fn restored(&mut self, _sh: &mut Shell<Self>) {}

    fn unit_imported(&mut self, _k: BKey, _unit: &KvUnitOf<M>) {}

    fn unit_replaced(&mut self, _k: BKey, _unit: &KvUnitOf<M>) {}

    fn units_removed(&mut self, _gone: impl Fn(BKey) -> bool) {}
}

/// `key`'s unit as a read answers it: refused while the key is not
/// served here.
fn value<M: KvMode>(state: &StateOf<M>, key: Key) -> KvReply {
    let unit = state.sh.units.get(&bkey(key));
    if !served(&state.sh, key) || unit.is_some_and(|u| u.status != UnitStatus::Active) {
        return KvReply::Err(CoreError::Moved { epoch: state.sh.map_epoch });
    }
    match unit {
        Some(u) => KvReply::Value { version: u.version, value: u.value, balance: u.balance },
        None => KvReply::Value { version: 0, value: 0, balance: 0 },
    }
}

/// True if `key`'s vshard is active here and the key is not away (the
/// key need not exist).
pub(crate) fn served<M: KvMode>(sh: &Shell<KvOf<M>>, key: Key) -> bool {
    sh.vshards.get(&key.vshard()).is_some_and(|v| v.status == UnitStatus::Active && !v.away.contains_key(&key))
}

/// `prepare` of a write, without the probe's read.
fn prepare_now<M: KvMode>(request: KvRequest) -> Prepared<KvOf<M>> {
    match request {
        KvRequest::Put { key, value, if_version } => Prepared::Command(KvCmd::Put { key, value, if_version }),
        KvRequest::Transfer { from, to, amount } => Prepared::Command(KvCmd::Debit { from, to, group: None, amount }),
        KvRequest::Cursor { op, .. } => Prepared::Command(KvCmd::Core(CoreCmd::Cursor(op))),
        KvRequest::Get { .. } | KvRequest::Core(_) => Prepared::Reply(KvReply::Err(CoreError::Invalid("not a write".into()))),
    }
}

/// `prepare_delivery`, without the probe's read.
fn prepare_delivery_now<M: KvMode>(state: &StateOf<M>, stream: StreamKey, entry: StreamEntry<KvItem>) -> PreparedDelivery<KvOf<M>> {
    if state.sh.loading {
        return PreparedDelivery::Later;
    }
    if stream.dst_dc != state.sh.dc || stream.dst_group != state.sh.group {
        return PreparedDelivery::NotHere;
    }
    let applied = state.sh.outbox.streams.inbound.get(&stream).map_or(0, |s| s.applied.0);
    if entry.seq.0 <= applied {
        return PreparedDelivery::Duplicate;
    }
    if entry.seq.0 > applied.saturating_add(1) {
        return PreparedDelivery::Gap;
    }
    // Not served now: apply bounces it even if served by then.
    let unit_frozen = state.sh.units.get(&bkey(entry.key)).is_some_and(|u| u.status != UnitStatus::Active);
    let unresolved = !served(&state.sh, entry.key) || unit_frozen;
    PreparedDelivery::Command(KvCmd::Deliver {
        stream,
        seq: entry.seq,
        key: entry.key,
        item: entry.item,
        unblocks: entry.unblocks,
        acked: StreamSeq(0),
        unresolved,
        back: None,
    })
}

impl<M: KvMode> LeaderEngine for KvOf<M> {
    type Cont = KvCont;
    type Cache = ();
    type Then = ();
    type Load = KvLoad;

    fn prepare(state: &StateOf<M>, request: KvRequest, _now: LogTime) -> Prepared<Self> {
        if let (true, KvRequest::Put { key, if_version: Some(expected), .. }) = (M::EARLY, &request) {
            let version = state.sh.units.get(&bkey(*key)).map_or(0, |u| u.version);
            if version != *expected && apply::writable(&state.sh, *key) {
                return Prepared::Reply(KvReply::Conflict { version });
            }
        }
        if M::PROBE & CONT != 0 && matches!(request, KvRequest::Put { .. } | KvRequest::Transfer { .. }) {
            return Prepared::NeedRead { reads: probe::probe_read(), cont: probe::cont(KvCont::Prepare(request)) };
        }
        prepare_now(request)
    }

    fn prepare_delivery(state: &StateOf<M>, stream: StreamKey, entry: StreamEntry<KvItem>) -> PreparedDelivery<Self> {
        if M::PROBE & CONT != 0 && !state.sh.loading {
            return PreparedDelivery::NeedRead { reads: probe::probe_read(), cont: probe::cont(KvCont::Delivery(stream, entry)) };
        }
        prepare_delivery_now(state, stream, entry)
    }

    fn prepare_delivery_continue(state: &StateOf<M>, cont: Continuation<Self>, _data: Vec<Vec<u8>>) -> PreparedDelivery<Self> {
        match cont.inner {
            KvCont::Delivery(stream, entry) => prepare_delivery_now(state, stream, entry),
            // Only the probe's deliveries read.
            _ => PreparedDelivery::Later,
        }
    }

    fn prepare_continue(state: &StateOf<M>, cont: Continuation<Self>, _data: Vec<Vec<u8>>) -> Prepared<Self> {
        match cont.inner {
            KvCont::Prepare(request) => {
                <Self as ShellEngine>::request_touches(&request, |k| probe::look(state, k));
                prepare_now(request)
            }
            // Only the probe's writes read.
            _ => Prepared::Reply(KvReply::Err(CoreError::Invalid("kv reads nothing".into()))),
        }
    }

    fn query(state: &StateOf<M>, request: &KvRequest) -> Queried<Self> {
        match request {
            KvRequest::Get { key } if M::PROBE & CONT != 0 => Queried::NeedRead { reads: probe::probe_read(), cont: probe::cont(KvCont::Query(*key)) },
            KvRequest::Get { key } => Queried::Reply(value(state, *key)),
            _ => Queried::Reply(KvReply::Err(CoreError::Invalid("not a read".into()))),
        }
    }

    fn query_continue(state: &StateOf<M>, cont: Continuation<Self>, _data: Vec<Vec<u8>>) -> Queried<Self> {
        match cont.inner {
            KvCont::Query(key) => Queried::Reply(value(state, key)),
            // Only the probe's reads read.
            _ => Queried::Reply(KvReply::Err(CoreError::Invalid("kv reads nothing".into()))),
        }
    }

    fn due(state: &StateOf<M>, _pace: Pace, nth: usize, _now: LogTime, mut busy: impl FnMut(TimerId) -> bool, out: &mut Vec<Due<Self>>) -> bool {
        // No timers, but the probe's (one kind).
        if M::PROBE & DUE == 0 || nth > 0 {
            return false;
        }
        for &k in &state.eng.watch {
            probe::look(state, k);
            let timer = probe::timer(k);
            if !busy(timer) {
                out.push(Due { timer, step: Prepared::NeedRead { reads: probe::probe_read(), cont: probe::cont(KvCont::Due(k)) } });
            }
        }
        true
    }

    fn due_continue(state: &StateOf<M>, cont: Continuation<Self>, _data: Vec<Vec<u8>>) -> Prepared<Self> {
        if let KvCont::Due(k) = cont.inner {
            probe::look(state, k);
        }
        // A probe's timer proposes nothing.
        Prepared::Reply(KvReply::Done { version: 0 })
    }

    fn cont_touches(cont: &KvCont, f: impl FnMut(Key)) {
        probe::cont_keys(cont, f);
    }

    fn due_touches(state: &StateOf<M>, _pace: Pace, nth: usize, _now: LogTime, f: impl FnMut(Key)) {
        if M::PROBE & DUE != 0 && nth == 0 {
            state.eng.watch.iter().copied().for_each(f);
        }
    }

    fn cold_touches(state: &StateOf<M>, _max: usize, _now: LogTime, _skip: impl Fn(Key) -> bool, f: impl FnMut(Key)) {
        if M::PROBE & COLD != 0 {
            state.eng.watch.iter().copied().for_each(f);
        }
    }

    fn dest_keys(_state: &StateOf<M>, cmd: &mut KvCmd, mut f: impl FnMut(KeyAt, &mut Option<GroupId>)) {
        match cmd {
            KvCmd::Debit { to, group, .. } => f(*to, group),
            KvCmd::Deliver { item: KvItem::Credit { from, .. }, back, .. } => f(*from, back),
            _ => {}
        }
    }

    fn cmd_bytes(cmd: &KvCmd) -> usize {
        let records = match cmd {
            KvCmd::Core(CoreCmd::Requeue(r)) => r.record_bytes(),
            _ => 0,
        };
        std::mem::size_of::<KvCmd>() + records
    }

    fn frees_disk(request: &KvRequest) -> bool {
        matches!(request, KvRequest::Cursor { op: CursorCmd::Advance { .. } | CursorCmd::Remove { .. }, .. })
    }
    fn write_dests(request: &KvRequest) -> &[KeyAt] {
        match request {
            KvRequest::Transfer { to, .. } => std::slice::from_ref(to),
            _ => &[],
        }
    }

    fn retry_request(_cmd: &KvCmd, _reply: &KvReply) -> Option<KvRequest> {
        // Apply checks everything itself: no prepared fact goes stale.
        None
    }

    fn note_read(_state: &mut StateOf<M>, _request: &KvRequest, _now: LogTime) {}

    fn cache_new(_bytes: usize, _tune: &Tune) {}

    fn cache_bytes(_c: &()) -> usize {
        0
    }

    fn cache_len(_c: &()) -> usize {
        0
    }

    fn cache_cap(_c: &()) -> usize {
        0
    }

    fn cache_cap_to(_c: &mut (), _bytes: usize) {}

    fn cache_drop_group(_c: &mut (), _g: GroupId) {}

    fn cache_drop_unit(_c: &mut (), _g: GroupId, _unit: MoveUnit) {}

    fn cache_on_event(_c: &mut (), _g: GroupId, _ev: ()) {}

    fn cache_take_counts(_c: &mut ()) -> CacheCounts {
        CacheCounts::default()
    }

    fn read(_state: &StateOf<M>, _c: &mut (), _g: GroupId, req: KvRequest, _now: LogTime, _tune: &Tune, _reads_wait: bool, _ours: impl Fn(VShardId) -> bool) -> ReadStep<Self> {
        ReadStep::Ask { req, then: (), fill: None }
    }

    fn read_answered(_state: &StateOf<M>, _c: &mut (), _g: GroupId, _then: (), r: KvReply) -> KvReply {
        r
    }

    fn read_dropped(_c: &mut (), _g: GroupId, _then: ()) {}

    fn load_new(cfg: &LoadConfig, _me: NodeId, _dc: DcId) -> KvLoad {
        KvLoad::new(cfg)
    }

    fn load_serving(l: &mut KvLoad, serving: &[VShardId]) -> usize {
        l.serving(serving)
    }

    fn load_next(l: &mut KvLoad) -> Option<KvRequest> {
        l.next_request()
    }

    fn reply_error(reply: &KvReply) -> Option<String> {
        match reply {
            KvReply::Err(e) => Some(format!("{:?}", e)),
            _ => None,
        }
    }

    fn cold_jobs_due(state: &StateOf<M>, max: usize, _now: LogTime, skip: impl Fn(Key) -> bool, mut cut: impl FnMut(&mut Vec<RunRef>) -> bool) -> ColdJobs {
        if M::PROBE & COLD != 0 {
            state.eng.watch.iter().for_each(|k| probe::look(state, *k));
        }
        let mut jobs: Vec<_> = state.eng.cold.iter().filter(|(k, _)| !skip(*k)).take(max).cloned().collect();
        jobs.retain_mut(|(_, runs)| cut(runs));
        ColdJobs { jobs, ..ColdJobs::default() }
    }

    fn warm_floor(state: &StateOf<M>) -> Option<LogIndex> {
        if state.sh.loading {
            return None;
        }
        // No unit keeps a warm run: every segment below the open one (or
        // the next index) may go.
        Some(state.sh.seg.as_ref().map_or(LogIndex(state.sh.applied.0.saturating_add(1)), |o| o.index))
    }

    fn outbox_check(state: &StateOf<M>, cmd: &KvCmd) -> Result<(), CoreError> {
        match cmd {
            KvCmd::Debit { to, group, .. } => state.sh.outbox_room(std::slice::from_ref(to), std::slice::from_ref(group)),
            _ => Ok(()),
        }
    }

    fn deliver_cmd(_stream: StreamKey, entry: StreamEntry<KvItem>, _acked: StreamSeq, _run: &mut Option<KvCmd>) -> Result<(), StreamEntry<KvItem>> {
        // Every entry goes through `prepare_delivery`.
        Err(entry)
    }

    fn moved_units(state: &StateOf<M>, bounced: &[StreamEntry<KvItem>]) -> Vec<MovedUnit> {
        let mut moved: Vec<MovedUnit> = Vec::new();
        for e in bounced {
            if moved.iter().any(|m| m.key == e.key) {
                continue;
            }
            if let Some(home) = state.sh.moved_to(e.key) {
                moved.push(MovedUnit { key: e.key, home });
            }
        }
        moved
    }

    fn side_begin(state: &mut StateOf<M>) -> (LogIndex, LogTime) {
        let index = state.sh.snap.as_ref().map_or(state.sh.applied, |s| s.index);
        let time = state.last_time();
        let mut part = Vec::new();
        put_record(&mut part, &side_header(state.sh.group, index, time));
        let mut body = Vec::new();
        for s in &state.eng.fed {
            body.clear();
            put_u8(&mut body, feed::REC_SIDE_FED);
            s.put(&mut body);
            put_record(&mut part, &body);
        }
        put_record(&mut part, &side_end(index, state.eng.fed.len() as u64));
        state.eng.side = Some(part);
        (index, time)
    }

    fn side_next(state: &mut StateOf<M>, _max_bytes: usize) -> Option<Vec<u8>> {
        state.eng.side.take()
    }

    fn ram_bytes(state: &StateOf<M>) -> usize {
        state.sh.units.iter().count().saturating_mul(std::mem::size_of::<KvUnitOf<M>>())
    }

    fn ram_breakdown(state: &StateOf<M>) -> Vec<(&'static str, usize)> {
        vec![("kv units", Self::ram_bytes(state))]
    }
}

/// The side part's header record.
fn side_header(group: GroupId, index: LogIndex, time: LogTime) -> Vec<u8> {
    let mut out = Vec::new();
    put_u8(&mut out, REC_SIDE_HEADER);
    put_u64(&mut out, group.0);
    put_u64(&mut out, index.0);
    put_u64(&mut out, time.0);
    out
}

/// The side part's end record.
fn side_end(index: LogIndex, body: u64) -> Vec<u8> {
    let mut out = Vec::new();
    put_u8(&mut out, REC_SIDE_END);
    put_u64(&mut out, index.0);
    put_u64(&mut out, body);
    out
}

impl<M: KvMode> KvOf<M> {
    /// After a command touched `key` (whose state was `before`): if its
    /// state changed and the group's feed is on, count the change and keep
    /// the new state for the next slice.
    fn note_change(&mut self, sh: &mut Shell<Self>, key: Key, before: Option<(u64, u64, u64)>) {
        if !sh.group_tune.feed {
            return;
        }
        let Some(u) = sh.units.get(&bkey(key)) else { return };
        if before == Some((u.version, u.value, u.balance)) || (before.is_none() && u.is_blank()) {
            return;
        }
        let changes = sh.units.edit(bkey(key), |u| {
            u.changes += 1;
            u.changes
        });
        let Some(u) = sh.units.get(&bkey(key)) else { return };
        self.fed.push(KvState { key, version: u.version, value: u.value, balance: u.balance, changes });
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod backlog_tests;

#[cfg(test)]
mod cache_tests;

#[cfg(test)]
mod feed_tests;
