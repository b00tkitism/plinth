//! Delivery streams between groups: one stream per (source
//! group, destination group).
//!
//! Source side ([`Outbox`]): send outbox entries per stream in order, keep a
//! bounded window in flight, resend on timeout, `NotHere`, `Paused` or
//! `Resume`, and turn acknowledgements (with the entries the destination
//! bounced) into `DeliveryAck` commands.
//!
//! Destination side ([`Inbound`]): queue incoming entries per stream, propose
//! them in order, and acknowledge after they are applied. The state judges a
//! sequence against the *applied* mark only, so entries right behind an
//! in-flight proposal are handled here ("Pipelined
//! deliveries").

use plinth_core::cmd::{DeliveryAck, LogCmd};
use plinth_core::peer::MovedUnit;
use plinth_core::engine::{Engine, Item, StreamEntry};
use crate::NodeEngine;
use plinth_core::cmd::{CoreCmd, StreamEpoch};
use plinth_core::{DcId, FastMap, Key, Mono, NodeId, SourceEpoch, StreamKey, StreamSeq};
use plinth_state::store::BKey;
use plinth_state::{FileRead, OutboxNext};
use std::collections::hash_map::Entry;
use std::collections::VecDeque;

/// Most entries of one stream sent and not yet acknowledged.
pub const INFLIGHT_PER_STREAM: u64 = 256;
/// Most entries per `Deliveries` frame.
pub const FRAME_ENTRIES_MAX: usize = 64;
/// Most estimated wire bytes of entries per `Deliveries` frame (half of
/// `PEER_FRAME_MAX` = 4 MiB), leaving ample headroom for `bases`, `skipped`,
/// `restores`, and cross-DC `Forward` envelopes so no frame ever exceeds
/// `PEER_FRAME_MAX`. At least one entry is always taken so a single large item
/// makes progress.
pub const FRAME_BYTES_MAX: usize = plinth_core::limits::PEER_FRAME_MAX / 2;
/// Resend unacknowledged entries after this long.
pub const RESEND_AFTER_MS: u64 = 1_000;
/// Pause after a `NotHere` before trying the next member.
const NOT_HERE_PAUSE_MS: u64 = 50;
/// `Paused` asked of a source when the state cannot judge a delivery now
/// (still loading).
pub const LATER_PAUSE_MS: u32 = 50;
/// `Paused` asked of a source when a delivery's read was refused for load, or
/// failed: long enough for the disk queue to drain.
pub const LOAD_PAUSE_MS: u32 = 200;
/// Most decoded bytes of spilled records one `Outbox` keeps between frames
/// (`OutStream::tail`); past it a record is read again per frame.
pub const SPILL_TAIL_BYTES_MAX: usize = 4 << 20;
/// Most streams handled per pump call; the rest wait for the next call.
const PUMP_STREAMS_MAX: usize = 1_024;
/// A source stream with nothing sent for this long is forgotten once it is
/// drained and its `DeliveryAck` applied (see `Outbox::tick`), so the map
/// holds the streams used lately, not every group pair ever used.
pub const STREAM_QUIET_MS: u64 = 10_000;
/// Wait before reading a spilled outbox record again after a bad read.
pub const SPILL_RETRY_MS: u64 = 1_000;

/// Read access to the source state's outbox.
pub trait OutboxSource {
    /// The engine's outbox item.
    type Item: Item;
    /// Entries of `stream` from `from` on, at most `max`, or the disk read
    /// that holds entry `from` (or the next one) if that part was spilled.
    fn next(&self, stream: StreamKey, from: StreamSeq, max: usize) -> OutboxNext<Self::Item>;
    /// Whether `stream` still holds entries the destination has not applied.
    fn retained(&self, stream: StreamKey) -> bool;
    /// Entries from `from`, at most `max`, out of the bytes of that read;
    /// `None` if they are not that record (retry later).
    fn spilled(&self, stream: StreamKey, from: StreamSeq, max: usize, bytes: &[u8]) -> Option<Vec<StreamEntry<Self::Item>>>;
}

impl<E: NodeEngine> OutboxSource for plinth_state::State<E> {
    type Item = <E as Engine>::Item;
    fn next(&self, stream: StreamKey, from: StreamSeq, max: usize) -> OutboxNext<Self::Item> {
        self.outbox_next(stream, from, max)
    }
    fn retained(&self, stream: StreamKey) -> bool {
        self.outbox_retained(stream)
    }
    fn spilled(&self, stream: StreamKey, from: StreamSeq, max: usize, bytes: &[u8]) -> Option<Vec<StreamEntry<Self::Item>>> {
        self.outbox_spilled(stream, from, max, bytes)
    }
}

/// Record a frame of `entries` (those from `s.next` on) sent at `now`.
/// `None` if none is new.
fn take_frame<I>(s: &mut OutStream<I>, mut entries: Vec<StreamEntry<I>>, now: Mono) -> Option<Vec<StreamEntry<I>>> {
    entries.retain(|e| (s.next..=s.open).contains(&e.seq.0));
    let (first, last) = (entries.first()?.seq.0, entries.last()?.seq.0);
    if first > s.next {
        // Older entries were dropped at an ack, so they were applied.
        s.acked = s.acked.max(first - 1);
    }
    s.next = last + 1;
    frame_sent(s, now);
    Some(entries)
}

fn frame_sent<I>(s: &mut OutStream<I>, now: Mono) {
    s.sent_at = now;
    s.quiet_until = now.plus_ms(STREAM_QUIET_MS);
    s.counts.frames = s.counts.frames.saturating_add(1);
}

struct OutStream<I> {
    /// Next sequence to send.
    next: u64,
    /// Highest sequence that may be sent (`Outbox::gate`; `u64::MAX`
    /// syncing on commit).
    open: u64,
    /// Gated: the recorded mark its frames name (`Outbox::named_mark`).
    mark: u64,
    /// Highest sequence the destination applied (as far as we know).
    acked: u64,
    /// When the last frame was sent.
    sent_at: Mono,
    /// No sends before this (after `NotHere` or `Paused`).
    paused_until: Mono,
    /// Tries in a row answered `NotHere` or not at all: from the second on a
    /// try is a frame without entries (`pump`), which costs neither a copy nor
    /// a disk read, until the destination answers otherwise.
    refused: u32,
    /// Such a frame is on its way.
    asking: bool,
    /// Decoded entries of the last spilled record read, from `next` on
    ///: the next frames take them without reading the record again.
    /// Dropped when the stream goes back (`rewind`).
    tail: VecDeque<StreamEntry<I>>,
    /// Body bytes of `tail` (counted in `Outbox::tail_bytes`).
    tail_bytes: usize,
    /// Applied mark last proposed as `DeliveryAck`.
    recorded: u64,
    /// Member the last frame went to (`None`: no route at the time).
    sent_to: Option<NodeId>,
    /// Time of this stream's live entry in `Outbox::checks`, if any: at or
    /// before `next_check` (see `recheck`).
    check_at: Option<Mono>,
    /// Quiet from then on (if nothing is sent): `tick` may forget it.
    quiet_until: Mono,
    /// A read of a spilled record is out (see `Outbox::take_reads`).
    reading: bool,
    /// In `Outbox::ready` (at most once).
    ready: bool,
    /// Trace counters (see `describe`).
    counts: OutCounts,
}

/// Make sure `tick` looks at stream `s` (key `stream`) by its
/// `next_check` after a change. A live entry at or before that time stands
/// (most changes, such as each frame sent, move the time later): `tick`
/// looks then, finds nothing due yet and sets the next one. Only a check
/// that must come earlier adds an entry, leaving the old one stale.
fn recheck<I>(checks: &mut Checks, s: &mut OutStream<I>, stream: StreamKey) {
    let want = next_check(s);
    if s.check_at.is_some_and(|at| at <= want) {
        return;
    }
    s.check_at = Some(want);
    checks.insert(want, stream);
}

/// Queue `s` (stream `key`) in `ready` unless it is there already.
fn mark_ready<I>(ready: &mut VecDeque<StreamKey>, s: &mut OutStream<I>, key: StreamKey) {
    if !s.ready {
        s.ready = true;
        ready.push_back(key);
    }
}

/// When `tick` must look at `s` again: its resend time if a frame is in
/// flight, its pause end if paused (whichever is first), else the end of
/// its quiet period.
fn next_check<I>(s: &OutStream<I>) -> Mono {
    let resend = in_flight(s).then(|| s.sent_at.plus_ms(RESEND_AFTER_MS));
    let wake = (s.paused_until != Mono(0)).then_some(s.paused_until);
    match (resend, wake) {
        (Some(a), Some(b)) => a.min(b),
        (Some(t), None) | (None, Some(t)) => t,
        (None, None) => s.quiet_until,
    }
}

/// Width of one `Checks` slot.
const SLOT_NS: u64 = 64_000_000;
/// Slots of `Checks`: 16.4 s, longer than any check delay
/// (`STREAM_QUIET_MS`), so an entry is looked at once per round at most.
const SLOTS: u64 = 256;

/// `(time, stream)` entries by time, O(1) each: a timing wheel of `SLOTS`
/// slots of `SLOT_NS`. `due` hands out every entry whose time came (in no
/// particular order); an entry further out than one round stays in its slot
/// until then.
struct Checks {
    slots: Vec<Vec<(Mono, StreamKey)>>,
    /// The slot number (time / `SLOT_NS`) `due` starts from: every earlier
    /// slot is swept.
    swept: u64,
}

impl Checks {
    fn new() -> Self {
        Self { slots: (0..SLOTS).map(|_| Vec::new()).collect(), swept: 0 }
    }

    fn slot(&mut self, n: u64) -> &mut Vec<(Mono, StreamKey)> {
        // `n % SLOTS` is below SLOTS (256): the cast is lossless.
        &mut self.slots[(n % SLOTS) as usize]
    }

    /// Look at `stream` at `at` (a past time: at the next `due`).
    fn insert(&mut self, at: Mono, stream: StreamKey) {
        let n = (at.0 / SLOT_NS).max(self.swept);
        self.slot(n).push((at, stream));
    }

    /// Move the entries due at `now` to `out`.
    fn due(&mut self, now: Mono, out: &mut Vec<(Mono, StreamKey)>) {
        let last = now.0 / SLOT_NS;
        let first = self.swept;
        // A jump of a round or more: each slot once.
        for n in first..=last.min(first + SLOTS - 1) {
            self.slot(n).retain(|&(at, stream)| {
                if at > now {
                    return true;
                }
                out.push((at, stream));
                false
            });
        }
        // `now`'s own slot may still get entries due later: swept again.
        self.swept = last;
    }

    /// Entries held (live or stale).
    fn len(&self) -> usize {
        self.slots.iter().map(Vec::len).sum()
    }
}

/// What happened to one source stream, for traces.
#[derive(Default)]
struct OutCounts {
    frames: u32,
    acks: u32,
    timeouts: u32,
    not_here: u32,
    paused: u32,
    resumes: u32,
    /// Mark of the latest `Resume`.
    last_resume: u64,
}

/// Source side of every stream of one group leader.
///
/// `tick` visits only streams whose resend, pause or quiet time has come
/// (`checks`), not every stream tracked, and forgets quiet drained streams
/// (`STREAM_QUIET_MS`), so both tick cost and memory follow the streams in
/// use.
///
/// Nothing here is replicated: the order streams are pumped in only decides
/// which frame goes out first; each stream's frames stay in order.
pub struct Outbox<I> {
    streams: FastMap<StreamKey, OutStream<I>>,
    /// Streams that may have something to send, first come first served
    /// (each once: `OutStream::ready`).
    ready: VecDeque<StreamKey>,
    /// When `tick` looks at each stream (see `recheck`). An entry is live
    /// while its time is the stream's `check_at`; others are stale and
    /// skipped.
    checks: Checks,
    /// Spilled records to read, found by `pump`: `(stream, from, read)`.
    reads: Vec<(StreamKey, StreamSeq, FileRead)>,
    /// Spare buffer for the checks `tick` takes; empty between ticks.
    due: Vec<(Mono, StreamKey)>,
    /// Body bytes kept in every stream's `tail` (at most
    /// `SPILL_TAIL_BYTES_MAX`).
    tail_bytes: usize,
    /// Scratch of `merge`: the newest sequence per (key, merge key) in
    /// the frame. Empty between calls; its room is kept.
    newest: FastMap<(Key, u64), u64>,
    /// A voter syncs its log now and then: entries wait until a quorum of the
    /// voters holds the batch that sequenced them on disk (`Outbox::durable`), so no
    /// destination applies an entry a lost sync window takes back; and a
    /// recorded mark waits for its record, so no destination drops a
    /// bounced entry whose record such a loss takes back.
    /// `None` while all sync on commit: what applied is durable.
    gate: Option<Gate>,
}

/// Periodic sync: what waits for the quorum-durable index.
#[derive(Default)]
struct Gate {
    /// Ascending by log index (batches apply in order).
    waiting: VecDeque<Wait>,
}

/// Once the quorum-durable index reaches `index`, `stream` may send up to
/// sequence `last`, and its frames may name the recorded mark `mark`.
#[derive(Clone, Copy)]
struct Wait {
    index: u64,
    stream: StreamKey,
    last: u64,
    mark: u64,
}

/// Whether a frame of `s` waits for its answer.
fn in_flight<I>(s: &OutStream<I>) -> bool {
    s.next > s.acked + 1 || s.asking
}

/// How many entries `s` may send now: the in-flight window's room, up to the
/// sequence it is open to (`OutStream::open`).
fn room<I>(s: &OutStream<I>) -> u64 {
    let in_flight = s.next.saturating_sub(s.acked + 1);
    let open = s.open.saturating_sub(s.next.saturating_sub(1));
    INFLIGHT_PER_STREAM.saturating_sub(in_flight).min(open)
}

/// Send `s` again from its acknowledged mark: entries after it may be
/// lost. Its spill tail no longer starts at `next`, so it goes.
fn rewind<I>(s: &mut OutStream<I>, tail_bytes: &mut usize) {
    s.next = s.acked + 1;
    s.asking = false;
    drop_tail(s, tail_bytes);
}

fn drop_tail<I>(s: &mut OutStream<I>, tail_bytes: &mut usize) {
    *tail_bytes = tail_bytes.saturating_sub(s.tail_bytes);
    s.tail_bytes = 0;
    s.tail.clear();
}

/// Estimated wire bytes of one `StreamEntry<I>` (seq + key + unblocks + item
/// framing + item body).
#[inline]
fn entry_bytes<I: Item>(e: &StreamEntry<I>) -> usize {
    e.item.queue_bytes().saturating_add(32)
}

/// How many leading entries fit within `want` count and `FRAME_BYTES_MAX`
/// bytes (always at least 1 when `entries` is non-empty and `want > 0`).
fn fit_frame<'a, I: Item + 'a>(entries: impl IntoIterator<Item = &'a StreamEntry<I>>, want: usize) -> usize {
    let mut count = 0usize;
    let mut bytes = 0usize;
    for e in entries {
        if count >= want {
            break;
        }
        let b = entry_bytes(e);
        if count > 0 && bytes.saturating_add(b) > FRAME_BYTES_MAX {
            break;
        }
        bytes = bytes.saturating_add(b);
        count += 1;
    }
    count
}

/// Up to `want` entries (and at most `FRAME_BYTES_MAX` bytes) of `s`'s spill
/// tail from `s.next` on, if the tail starts there (else it is stale and
/// dropped).
fn from_tail<I: Item>(s: &mut OutStream<I>, want: usize, tail_bytes: &mut usize) -> Option<Vec<StreamEntry<I>>> {
    while s.tail.front().is_some_and(|e| e.seq.0 < s.next) {
        if let Some(e) = s.tail.pop_front() {
            let n = e.item.queue_bytes();
            s.tail_bytes = s.tail_bytes.saturating_sub(n);
            *tail_bytes = tail_bytes.saturating_sub(n);
        }
    }
    if s.tail.front()?.seq.0 != s.next {
        drop_tail(s, tail_bytes);
        return None;
    }
    let n = fit_frame(s.tail.iter(), want);
    let out: Vec<StreamEntry<I>> = s.tail.drain(..n).collect();
    let bytes: usize = out.iter().map(|e| e.item.queue_bytes()).sum();
    s.tail_bytes = s.tail_bytes.saturating_sub(bytes);
    *tail_bytes = tail_bytes.saturating_sub(bytes);
    Some(out)
}

impl<I: Item> Default for Outbox<I> {
    fn default() -> Self {
        Self::new()
    }
}

impl<I: Item> Outbox<I> {
    /// No streams; every entry may be sent once applied (syncing on
    /// commit).
    pub fn new() -> Self {
        Self {
            streams: FastMap::default(),
            ready: VecDeque::new(),
            checks: Checks::new(),
            reads: Vec::new(),
            due: Vec::new(),
            tail_bytes: 0,
            newest: FastMap::default(),
            gate: None,
        }
    }

    /// From now on an entry is sent only once the quorum-durable index
    /// reaches the batch that sequenced it (`durable`). All until now is
    /// durable: each stream's entries up to the last one, and its recorded
    /// mark (`so_far`).
    pub fn gate(&mut self, so_far: impl Fn(StreamKey) -> (StreamSeq, StreamSeq)) {
        self.gate = Some(Gate::default());
        for (stream, s) in &mut self.streams {
            let (last, mark) = so_far(*stream);
            (s.open, s.mark) = (last.0, mark.0);
        }
    }

    /// No streams, gated from the first one on (tests).
    #[cfg(test)]
    pub fn gated() -> Self {
        let mut outbox = Self::new();
        outbox.gate(|_| unreachable!("no stream"));
        outbox
    }

    /// Merge the frame `entries` before it goes out (`Item::merge_key`):
    /// of the entries for one key with the same merge key, only the
    /// newest stays; the older ones leave the frame and their sequences
    /// are returned (ascending), to go as `Deliveries::skipped`. An entry
    /// marked `unblocks` always stays: the destination's block of its key
    /// ends only on it. Nothing is replicated: the state keeps every
    /// entry, so a frame sent again (a timeout, a new leader) is merged
    /// again or not at all. O(entries), no allocation unless something
    /// is skipped; a frame with no keyed entry is one pass of `None`s.
    pub fn merge(&mut self, entries: &mut Vec<StreamEntry<I>>) -> Vec<StreamSeq> {
        if !entries.iter().any(|e| e.item.merge_key().is_some()) {
            return Vec::new();
        }
        let newest = &mut self.newest;
        for e in entries.iter() {
            if let Some(k) = e.item.merge_key() {
                newest.insert((e.key, k), e.seq.0);
            }
        }
        let mut skipped = Vec::new();
        entries.retain(|e| {
            let older = !e.unblocks && e.item.merge_key().is_some_and(|k| newest.get(&(e.key, k)).is_some_and(|n| *n != e.seq.0));
            if older {
                skipped.push(e.seq);
            }
            !older
        });
        newest.clear();
        skipped
    }

    /// Track `stream` (new outbox entries, or every pending stream when the
    /// leader starts). A new stream starts at its oldest retained entry.
    /// Returns true if it was not tracked.
    pub fn track(&mut self, stream: StreamKey) -> bool {
        let open = if self.gate.is_some() { 0 } else { u64::MAX };
        let tracked = self.streams.len();
        let s = self.streams.entry(stream).or_insert(OutStream {
            next: 1,
            open,
            mark: 0,
            acked: 0,
            sent_at: Mono(0),
            paused_until: Mono(0),
            refused: 0,
            asking: false,
            tail: VecDeque::new(),
            tail_bytes: 0,
            recorded: 0,
            sent_to: None,
            check_at: None,
            quiet_until: Mono(0),
            reading: false,
            ready: false,
            counts: OutCounts::default(),
        });
        mark_ready(&mut self.ready, s, stream);
        self.streams.len() > tracked
    }

    /// Track the streams of the new outbox entries of the batch at log
    /// `index` (`track`), once per run of entries of the same stream;
    /// gated, they wait for `index` to be durable, and with them the
    /// `recorded` mark of a stream not tracked before.
    pub fn track_new(&mut self, entries: &[(StreamKey, StreamSeq)], index: u64, recorded: impl Fn(StreamKey) -> StreamSeq) {
        let mut last = None;
        for &(stream, seq) in entries {
            let mut mark = StreamSeq(0);
            if last != Some(stream) {
                if self.track(stream) && self.gate.is_some() {
                    mark = recorded(stream);
                }
                last = Some(stream);
            }
            self.wait_durable(stream, seq, mark, index);
        }
    }

    /// Gated: `stream`'s entries up to `last` and its recorded mark `mark`
    /// wait for log `index` to be durable (a leader starting gates what
    /// earlier terms sequenced and recorded at its applied index). One wait
    /// per stream and index.
    pub fn wait_durable(&mut self, stream: StreamKey, last: StreamSeq, mark: StreamSeq, index: u64) {
        let Some(gate) = self.gate.as_mut() else { return };
        match gate.waiting.back_mut() {
            Some(w) if w.index == index && w.stream == stream => {
                w.last = w.last.max(last.0);
                w.mark = w.mark.max(mark.0);
            }
            _ => gate.waiting.push_back(Wait { index, stream, last: last.0, mark: mark.0 }),
        }
    }

    /// Gated: a quorum of the voters holds the log up to `index` on disk.
    /// The marks it covers may be named, and the entries sent: their
    /// streams are ready. Returns true if any opened. O(waits passed).
    pub fn durable(&mut self, index: u64) -> bool {
        let Some(gate) = self.gate.as_mut() else { return false };
        let mut opened = false;
        while let Some(w) = gate.waiting.front().copied().filter(|w| w.index <= index) {
            gate.waiting.pop_front();
            let Some(s) = self.streams.get_mut(&w.stream) else { continue };
            s.mark = s.mark.max(w.mark);
            if s.open < w.last {
                s.open = w.last;
                mark_ready(&mut self.ready, s, w.stream);
                opened = true;
            }
        }
        opened
    }

    /// Gated: the recorded mark `stream`'s frames name, one a quorum holds
    /// on disk (0 if not tracked). `None` syncing on commit: the state's.
    pub fn named_mark(&self, stream: StreamKey) -> Option<StreamSeq> {
        self.gate.as_ref()?;
        Some(StreamSeq(self.streams.get(&stream).map_or(0, |s| s.mark)))
    }

    /// Gated, and some entry or mark waits for its batch to be durable.
    pub fn waits_durable(&self) -> bool {
        self.gate.as_ref().is_some_and(|g| !g.waiting.is_empty())
    }

    /// Estimated bytes of the stream bookkeeping (entries live in the
    /// state; kept spill tails counted by their bodies).
    pub fn ram_bytes(&self) -> usize {
        // Per item about its own size (hash table overhead not counted).
        let stream = std::mem::size_of::<StreamKey>() + std::mem::size_of::<OutStream<I>>();
        let key = std::mem::size_of::<StreamKey>();
        let newest = self.newest.capacity() * std::mem::size_of::<((Key, u64), u64)>();
        self.streams.len() * stream + self.ready.len() * key + self.checks.len() * (key + 8) + self.tail_bytes + newest
    }

    /// True if some stream may have something to send.
    pub fn has_ready(&self) -> bool {
        !self.ready.is_empty()
    }

    /// Frames to send now: `(stream, entries)`, entries consecutive, or none
    /// to a destination that only refused or was silent of late: it is asked
    /// whether it takes them now, and gets them once it says so. Takes up to `PUMP_STREAMS_MAX` streams from the front of `ready`, each
    /// once; one with more to send goes to the back (round robin).
    pub fn pump(&mut self, src: &impl OutboxSource<Item = I>, now: Mono) -> Vec<(StreamKey, Vec<StreamEntry<I>>)> {
        let mut frames = Vec::new();
        for _ in 0..self.ready.len().min(PUMP_STREAMS_MAX) {
            let Some(key) = self.ready.pop_front() else { break };
            // Only tracked streams are queued (`tick` forgets none that is).
            let Some(s) = self.streams.get_mut(&key) else { continue };
            // Out of the queue; queued again below if it has more to send.
            s.ready = false;
            if now < s.paused_until {
                // `tick` puts it back once the pause is over.
                continue;
            }
            let room = room(s);
            if room == 0 {
                // An ack makes room and marks the stream ready again, as
                // `durable` does for entries that wait for it.
                continue;
            }
            if s.reading {
                // `on_spill_read` marks it ready again.
                continue;
            }
            if s.refused > 1 && src.retained(key) {
                // The answer, or `tick`, marks it ready again.
                if !in_flight(s) {
                    s.asking = true;
                    frame_sent(s, now);
                    frames.push((key, Vec::new()));
                    recheck(&mut self.checks, s, key);
                }
                continue;
            }
            // `room` is at most INFLIGHT_PER_STREAM, so the cast is lossless.
            let want = (room as usize).min(FRAME_ENTRIES_MAX);
            if let Some(entries) = from_tail(s, want, &mut self.tail_bytes) {
                // The rest of a spilled record read before.
                if let Some(entries) = take_frame(s, entries, now) {
                    mark_ready(&mut self.ready, s, key);
                    frames.push((key, entries));
                }
                recheck(&mut self.checks, s, key);
                continue;
            }
            let mut entries = match src.next(key, StreamSeq(s.next), want) {
                OutboxNext::Read(read) => {
                    // The next entries are on disk: read them first (in order).
                    s.reading = true;
                    self.reads.push((key, StreamSeq(s.next), read));
                    continue;
                }
                OutboxNext::Entries(entries) => entries,
            };
            let raw_full = entries.len() >= want;
            let fit = fit_frame(entries.iter(), want);
            let trimmed = fit < entries.len();
            if trimmed {
                entries.truncate(fit);
            }
            let Some(entries) = take_frame(s, entries, now) else {
                recheck(&mut self.checks, s, key);
                continue;
            };
            if raw_full || trimmed {
                mark_ready(&mut self.ready, s, key);
            }
            frames.push((key, entries));
            recheck(&mut self.checks, s, key);
        }
        frames
    }

    /// Spilled records `pump` found to read: `(stream, from, read)`. Read
    /// each and pass the bytes to `on_spill_read`.
    pub fn take_reads(&mut self) -> Vec<(StreamKey, StreamSeq, FileRead)> {
        std::mem::take(&mut self.reads)
    }

    /// The read of a spilled record of `stream` from `from` finished
    /// (`bytes`: `None` if it failed). Returns the frame to send, if any.
    /// A bad read is tried again after `SPILL_RETRY_MS`.
    pub fn on_spill_read(&mut self, stream: StreamKey, from: StreamSeq, bytes: Option<&[u8]>, src: &impl OutboxSource<Item = I>, now: Mono) -> Option<Vec<StreamEntry<I>>> {
        let s = self.streams.get_mut(&stream)?;
        if !s.reading {
            return None;
        }
        s.reading = false;
        if s.next != from.0 {
            // An ack, timeout or resume moved the stream meanwhile.
            mark_ready(&mut self.ready, s, stream);
            return None;
        }
        // At most INFLIGHT_PER_STREAM, so the cast is lossless.
        let want = (room(s) as usize).min(FRAME_ENTRIES_MAX);
        // The whole rest of the record is decoded once; what this frame
        // does not take is kept for the next ones, within the cap.
        let mut entries = bytes.and_then(|b| src.spilled(stream, from, usize::MAX, b)).unwrap_or_default();
        let fit = fit_frame(entries.iter(), want);
        if entries.len() > fit {
            let rest = entries.split_off(fit);
            let bytes: usize = rest.iter().map(|e| e.item.queue_bytes()).sum();
            drop_tail(s, &mut self.tail_bytes);
            if self.tail_bytes.saturating_add(bytes) <= SPILL_TAIL_BYTES_MAX {
                s.tail = VecDeque::from(rest);
                s.tail_bytes = bytes;
                self.tail_bytes += bytes;
            }
        }
        // Nothing new is treated like a bad read, so a record that yields
        // nothing is not read again at once, turn after turn.
        let Some(frame) = take_frame(s, entries, now) else {
            s.paused_until = now.plus_ms(SPILL_RETRY_MS);
            recheck(&mut self.checks, s, stream);
            return None;
        };
        // More may follow: the next record, or the entries in RAM.
        mark_ready(&mut self.ready, s, stream);
        recheck(&mut self.checks, s, stream);
        Some(frame)
    }

    /// Drop an in-flight spilled-record read without sending (e.g. while
    /// fenced): clears `reading` and marks the stream ready so the next
    /// `pump` after the fence lifts reads it again.
    pub fn cancel_spill_read(&mut self, stream: StreamKey) {
        let Some(s) = self.streams.get_mut(&stream) else { return };
        if s.reading {
            s.reading = false;
            mark_ready(&mut self.ready, s, stream);
        }
    }

    /// The leader sent the latest frame of `stream` to `to` (`None`: no
    /// route yet). A timeout then blames that member (see [`Outbox::tick`]).
    pub fn sent_to(&mut self, stream: StreamKey, to: Option<NodeId>) {
        if let Some(s) = self.streams.get_mut(&stream) {
            s.sent_to = to;
        }
    }

    /// A route to DC `dc` is known now (its discovery entry arrived): every
    /// stream to it whose last frame found no route goes again at once, so
    /// the doors are used before a later answer evicts them. Returns true
    /// if any did. O(streams); entries arrive at most once a second per DC.
    pub fn route_found(&mut self, dc: DcId) -> bool {
        let mut found: Vec<StreamKey> = (self.streams.iter())
            .filter(|(key, s)| key.dst_dc == dc && s.sent_to.is_none() && in_flight(s))
            .map(|(key, _)| *key)
            .collect();
        // Stream order, as `tick` sends them.
        found.sort_unstable();
        for key in &found {
            if let Some(s) = self.streams.get_mut(key) {
                rewind(s, &mut self.tail_bytes);
                mark_ready(&mut self.ready, s, *key);
            }
        }
        !found.is_empty()
    }

    /// Sender state of `stream` (for traces).
    pub fn describe(&self, stream: StreamKey) -> String {
        match self.streams.get(&stream) {
            Some(s) => {
                let c = &s.counts;
                format!(
                    "next {} acked {} recorded {} sent_to {:?} sent_at {} paused_until {} ready {}; \
                     frames {} acks {} timeouts {} not_here {} paused {} resumes {} (last {})",
                    s.next,
                    s.acked,
                    s.recorded,
                    s.sent_to.map(|n| n.0),
                    s.sent_at.0,
                    s.paused_until.0,
                    s.ready,
                    c.frames,
                    c.acks,
                    c.timeouts,
                    c.not_here,
                    c.paused,
                    c.resumes,
                    c.last_resume
                )
            }
            None => "not tracked".into(),
        }
    }

    /// The node is not the destination group's leader (or does not have
    /// the group): resend from the acknowledged mark after a short pause
    /// (the caller moves to the next member). Returns the node the refused
    /// frame went to: a front door, if one passed it on to that node.
    pub fn on_not_here(&mut self, stream: StreamKey, now: Mono) -> Option<NodeId> {
        let s = self.streams.get_mut(&stream)?;
        // Every frame of a try is refused: the first refusal counts.
        if in_flight(s) {
            s.refused = s.refused.saturating_add(1);
        }
        rewind(s, &mut self.tail_bytes);
        s.paused_until = now.plus_ms(NOT_HERE_PAUSE_MS);
        s.counts.not_here = s.counts.not_here.saturating_add(1);
        recheck(&mut self.checks, s, stream);
        s.sent_to
    }

    /// The destination leader cannot take this stream now (overloaded
    /// or still loading): resend from the acknowledged mark after
    /// `ms`, to the same member (no rotation).
    pub fn on_paused(&mut self, stream: StreamKey, ms: u32, now: Mono) {
        if let Some(s) = self.streams.get_mut(&stream) {
            rewind(s, &mut self.tail_bytes);
            s.refused = 0;
            s.paused_until = now.plus_ms(u64::from(ms));
            s.counts.paused = s.counts.paused.saturating_add(1);
            recheck(&mut self.checks, s, stream);
        }
    }

    /// The destination reports its applied mark: resend from there, even if
    /// it went back (DC failover).
    pub fn on_resume(&mut self, stream: StreamKey, applied: StreamSeq) {
        if let Some(s) = self.streams.get_mut(&stream) {
            s.counts.resumes = s.counts.resumes.saturating_add(1);
            s.counts.last_resume = applied.0;
            s.acked = applied.0;
            rewind(s, &mut self.tail_bytes);
            s.refused = 0;
            s.paused_until = Mono(0);
            mark_ready(&mut self.ready, s, stream);
            recheck(&mut self.checks, s, stream);
        }
    }

    /// Resend timed-out streams and wake paused ones. Returns the streams
    /// that timed out with the member their last frame went to (the caller
    /// moves away from that member, once, if it is still the target).
    ///
    /// A stream quiet since `quiet_until` is forgotten if nothing waits to be
    /// sent and the state retains none of its entries (they go when its
    /// `DeliveryAck` applies), so a later `track` has nothing to resend. One
    /// the state still holds entries of is sent again.
    pub fn tick(&mut self, now: Mono, src: &impl OutboxSource<Item = I>) -> Vec<(StreamKey, Option<NodeId>)> {
        let mut due = std::mem::take(&mut self.due);
        self.checks.due(now, &mut due);
        // Stream order, as when every stream was walked.
        due.sort_unstable_by_key(|&(at, key)| (key, at));
        let mut timed_out = Vec::new();
        let mut quiet = Vec::new();
        let mut last = None;
        for (at, key) in due.drain(..) {
            // The live entry only (a stale one's stream has a later or an
            // earlier entry, or is forgotten): each stream once, one lookup.
            if last == Some(key) {
                continue;
            }
            let Some(s) = self.streams.get_mut(&key).filter(|s| s.check_at == Some(at)) else { continue };
            last = Some(key);
            s.check_at = None;
            let in_flight = in_flight(s);
            if in_flight && now.since(s.sent_at) >= RESEND_AFTER_MS * 1_000_000 {
                rewind(s, &mut self.tail_bytes);
                // Raft may have dropped the `DeliveryAck` too, and a cut
                // acknowledgement is cut at the same mark again: the next
                // one is proposed whatever its mark.
                s.recorded = 0;
                s.refused = s.refused.saturating_add(1);
                s.counts.timeouts = s.counts.timeouts.saturating_add(1);
                timed_out.push((key, s.sent_to));
                mark_ready(&mut self.ready, s, key);
            } else if s.paused_until != Mono(0) && now >= s.paused_until {
                s.paused_until = Mono(0);
                mark_ready(&mut self.ready, s, key);
            } else if !in_flight && s.paused_until == Mono(0) && now >= s.quiet_until {
                if !s.reading && !s.ready {
                    if !src.retained(key) {
                        // Not ready, and its live check was taken above
                        // (stale ones are skipped): nothing else refers
                        // to it.
                        quiet.push(key);
                        continue;
                    }
                    // The destination has it all, the state holds it still:
                    // raft dropped the `DeliveryAck`, or only a `Resume`
                    // came. Sent again as by a new leader, it is
                    // acknowledged again, with the bounced entries.
                    s.acked = 0;
                    s.recorded = 0;
                    rewind(s, &mut self.tail_bytes);
                    mark_ready(&mut self.ready, s, key);
                }
                s.quiet_until = now.plus_ms(STREAM_QUIET_MS);
            }
            recheck(&mut self.checks, s, key);
        }
        self.due = due;
        for key in quiet {
            if let Some(mut s) = self.streams.remove(&key) {
                drop_tail(&mut s, &mut self.tail_bytes);
            }
        }
        timed_out
    }
}

impl<I: Item> Outbox<I> {
    /// The destination acknowledged, with the entries it bounced up to
    /// `applied` and the keys of those that moved home to another DC.
    /// Returns the `DeliveryAck` to propose, as the engine's command `C`,
    /// if the mark advanced past what was last proposed, or it is the first
    /// ack after a resend, as raft may have dropped that proposal (an ack
    /// with the same mark carries the same bounced entries: the destination
    /// keeps them until our recorded mark covers them).
    ///
    /// An ack of another epoch than ours (`current`) changes nothing: the
    /// destination has not rebased into it, so its mark may count entries
    /// of a window this group lost, numbered again since.
    #[allow(clippy::too_many_arguments)] // reason: the ack's parts
    pub fn on_ack<C: From<DeliveryAck<I>>>(
        &mut self,
        stream: StreamKey,
        epoch: SourceEpoch,
        current: SourceEpoch,
        applied: StreamSeq,
        bounced: Vec<StreamEntry<I>>,
        moved: Vec<MovedUnit>,
    ) -> Option<C> {
        if epoch != current {
            return None;
        }
        let s = self.streams.get_mut(&stream)?;
        s.counts.acks = s.counts.acks.saturating_add(1);
        s.refused = 0;
        s.asking = false;
        if applied.0 > s.acked {
            s.acked = applied.0;
        }
        if s.next <= s.acked {
            s.next = s.acked + 1;
        }
        mark_ready(&mut self.ready, s, stream);
        let progress = applied.0 > s.recorded;
        if progress {
            s.recorded = applied.0;
        }
        recheck(&mut self.checks, s, stream);
        progress.then(|| C::from(DeliveryAck { stream, applied, epoch, bounced, moved }))
    }
}

/// How the destination state judged one delivery (mirrors
/// `PreparedDelivery`, generic over the target so it can be tested).
pub enum Prep<T: DeliveryTarget> {
    /// Propose this command.
    Command(T::Cmd),
    /// Already applied.
    Duplicate,
    /// Earlier sequences are missing.
    Gap,
    /// The stream is not into this group.
    NotHere,
    /// Not now (state loading, a read failed): the source pauses.
    Later,
    /// Read these files, then continue.
    NeedRead(Vec<FileRead>, T::Cont),
    /// The entry's unit is out of RAM (`Unit::EVICT`): read it back, then
    /// judge the entry again (`InStreams::unit_loaded`).
    Load(BKey, StreamEntry<T::Item>),
}

/// The destination state, as the inbound logic needs it.
pub trait DeliveryTarget: Sized {
    /// Continuation of a delivery that needs reads.
    type Cont;
    /// The engine's stream item.
    type Item;
    /// The engine's log command.
    type Cmd: LogCmd;
    /// Highest applied sequence of `stream`.
    fn applied(&self, stream: StreamKey) -> StreamSeq;
    /// The source epoch `stream` rebased into.
    fn epoch(&self, stream: StreamKey) -> SourceEpoch;
    /// Judge one delivery (its body moves into the command).
    fn prepare(&self, stream: StreamKey, entry: StreamEntry<Self::Item>) -> Prep<Self>;
    /// Add a queued entry to a delivery command (`LeaderEngine::deliver_cmd`).
    #[allow(clippy::result_large_err)] // the entry is handed back by value
    fn deliver_cmd(
        stream: StreamKey,
        entry: StreamEntry<Self::Item>,
        acked: StreamSeq,
        run: &mut Option<Self::Cmd>,
    ) -> Result<(), StreamEntry<Self::Item>>;
}

impl<E: NodeEngine> DeliveryTarget for plinth_state::State<E> {
    type Cont = plinth_state::Continuation<E>;
    type Item = <E as Engine>::Item;
    type Cmd = E::Cmd;
    fn applied(&self, stream: StreamKey) -> StreamSeq {
        self.inbound_applied(stream)
    }
    fn epoch(&self, stream: StreamKey) -> SourceEpoch {
        self.inbound_epoch(stream)
    }
    fn prepare(&self, stream: StreamKey, entry: StreamEntry<Self::Item>) -> Prep<Self> {
        let k = plinth_state::store::bkey(entry.key);
        if <E::Unit as plinth_state::store::Unit>::EVICT != plinth_state::cache::Evict::Off && self.sh.units.out_of_ram(k) {
            return Prep::Load(k, entry);
        }
        from_prepared(self.prepare_delivery(stream, entry))
    }
    // Per queued entry, on the delivery hot path: kept in its callers
    // (`drain`, `propose_run`) as the run building was before the split.
    #[inline(always)]
    fn deliver_cmd(stream: StreamKey, entry: StreamEntry<Self::Item>, acked: StreamSeq, run: &mut Option<E::Cmd>) -> Result<(), StreamEntry<Self::Item>> {
        E::deliver_cmd(stream, entry, acked, run)
    }
}

/// Convert the state's answer.
pub(crate) fn from_prepared<E: NodeEngine>(p: plinth_state::PreparedDelivery<E>) -> Prep<plinth_state::State<E>> {
    use plinth_state::PreparedDelivery as P;
    match p {
        P::Command(c) => Prep::Command(c),
        P::Duplicate => Prep::Duplicate,
        P::Gap => Prep::Gap,
        P::NotHere => Prep::NotHere,
        P::Later => Prep::Later,
        P::NeedRead { reads, cont } => Prep::NeedRead(reads, cont),
    }
}

/// What the destination must do.
pub enum InAction<T: DeliveryTarget> {
    /// Read unit `key` back into RAM, then call `InStreams::unit_loaded`.
    Load {
        /// Stream.
        stream: StreamKey,
        /// The unit.
        key: BKey,
    },
    /// Propose a delivery command (`LogCmd::delivery`); its waiter is
    /// `(stream, seq)`.
    Propose {
        /// Stream.
        stream: StreamKey,
        /// Sequence (a run's last).
        seq: StreamSeq,
        /// The command.
        cmd: T::Cmd,
    },
    /// Acknowledge `applied` (the caller adds the bounced entries the
    /// state keeps, `State::inbound_ack`).
    Ack {
        /// Source node.
        to: NodeId,
        /// Stream.
        stream: StreamKey,
        /// Applied mark. The leader sends the state's mark instead (it
        /// may be newer); this one is what the outbox saw, for its tests.
        #[cfg_attr(not(test), allow(dead_code))]
        applied: StreamSeq,
    },
    /// Ask the source to send from `applied + 1`.
    Resume {
        /// Source node.
        to: NodeId,
        /// Stream.
        stream: StreamKey,
        /// Highest sequence held here (applied or proposed).
        applied: StreamSeq,
    },
    /// Propose `StreamEpoch::Raise` (the source recorded a mark above
    /// ours: this group lost a window); its waiter calls
    /// [`Inbound::raised`].
    Raise {
        /// Stream.
        stream: StreamKey,
        /// The source's recorded mark.
        applied: StreamSeq,
    },
    /// Propose `StreamEpoch::Rebase` (the source started a newer epoch);
    /// its waiter calls [`Inbound::rebased`].
    Rebase {
        /// Stream.
        stream: StreamKey,
        /// The source's epoch.
        epoch: SourceEpoch,
        /// The base of the first epoch after ours, if the source sent one.
        base: Option<StreamSeq>,
    },
    /// The stream is not into this group.
    NotHere {
        /// Source node.
        to: NodeId,
        /// Stream.
        stream: StreamKey,
    },
    /// The whole stream waits: send nothing for `ms`.
    Paused {
        /// Source node.
        to: NodeId,
        /// Stream.
        stream: StreamKey,
        /// How long.
        ms: u32,
    },
    /// Read files, then call [`Inbound::resolved`].
    Read {
        /// Stream.
        stream: StreamKey,
        /// Sequence.
        seq: StreamSeq,
        /// Reads.
        reads: Vec<FileRead>,
        /// Continuation.
        cont: T::Cont,
    },
}

/// Most inbound streams tracked per group leader.
pub const INBOUND_STREAMS_MAX: usize = 65_536;
/// Most entries queued per inbound stream.
pub const INBOUND_QUEUE_MAX: usize = 1_024;
/// Inbound streams `forget_idle` looks at per call (it resumes where the
/// last call stopped), so one call stays short however many streams exist.
const FORGET_SCAN_MAX: usize = 1_024;

/// One inbound stream: where it is and what waits in it.
pub struct InStream<I> {
    /// Node that sent the latest frame; acknowledgements go there.
    from: NodeId,
    /// Highest sequence proposed (0 = none beyond applied).
    pub proposed: u64,
    /// Received, not yet proposed, consecutive after `proposed`/applied
    /// together with `skips`.
    pub queue: VecDeque<StreamEntry<I>>,
    /// Received skipped sequences (`Deliveries::skipped`), not yet
    /// proposed, ascending: each is proposed as a `StreamEpoch::Skip`
    /// when it is next, consecutive ones together. Empty (no room held)
    /// while the source merges nothing.
    pub skips: VecDeque<u64>,
    /// A delivery of this stream waits for a disk read.
    reading: bool,
    /// Sequence of the delivery popped from `queue` for `Prep::NeedRead`
    /// while its disk read is in flight (none for `Prep::Load`, whose
    /// entry stays at the front of `queue`).
    reading_seq: Option<u64>,
    /// Marks last acknowledged.
    acked: u64,
    /// The source's recorded acknowledgement mark, from its latest frame:
    /// goes into every delivery proposed (`LogCmd::set_delivery_acked`).
    src_acked: u64,
    /// In `Inbound::held` (proposals held under load).
    pub held: bool,
    /// In `Inbound::resume_due` (a proposal failed).
    resume_due: bool,
    /// The source epoch a `Rebase` was proposed for (0: none in flight):
    /// frames wait (are dropped) until it settles.
    rebasing: SourceEpoch,
    /// `Rebase` proposals currently in flight for this stream.
    rebases_inflight: u32,
    /// A `Raise` is in flight: frames are dropped until it settles.
    raising: bool,
    /// The disk read in flight (`reading`) is for an entry of an epoch
    /// before a rebase: its result is dropped.
    stale_read: bool,
    /// Trace counters (see `describe`).
    counts: InCounts,
}

/// What happened to one destination stream, for traces.
#[derive(Default)]
struct InCounts {
    frames: u32,
    acks: u32,
    resumes: u32,
    not_here: u32,
    paused: u32,
    /// Proposed `Deliver`s that did not apply.
    refused: u32,
    /// Frames of an epoch before the stream's (dropped).
    stale: u32,
    /// Rebases proposed.
    rebases: u32,
    /// Raises proposed.
    raises: u32,
}

/// Destination side of every stream into one group leader.
///
/// Nothing here is replicated or depends on the order of `streams`.
pub struct Inbound<I> {
    /// Every stream once, in no set order: `forget_idle` walks it without
    /// a lookup per stream.
    streams: Vec<(StreamKey, InStream<I>)>,
    /// Place of each stream in `streams`.
    index: FastMap<StreamKey, usize>,
    /// Where in `streams` the next `forget_idle` starts.
    sweep: usize,
    /// No new proposals while set: the leader's pipeline or memory is at
    /// its limit. Entries stay queued and unacknowledged, so the
    /// source's window fills and it waits by itself.
    hold: bool,
    /// Streams that stopped proposing because of `hold` (each once): drained
    /// again by `release`.
    pub held: Vec<StreamKey>,
    /// Streams whose proposal failed (each once): `Resume` goes out at the
    /// next `tick_resumes`, not at once, so a failing delivery is not
    /// resent in a tight loop.
    resume_due: Vec<StreamKey>,
}

impl<I: Item> Default for Inbound<I> {
    fn default() -> Self {
        Self::new()
    }
}

impl<I: Item> Inbound<I> {
    /// No streams.
    pub fn new() -> Self {
        Self { streams: Vec::new(), index: FastMap::default(), sweep: 0, hold: false, held: Vec::new(), resume_due: Vec::new() }
    }

    /// Hold (or allow again) new proposals. The leader sets it from
    /// its pipeline and memory limits before inbound work, each turn.
    pub fn set_hold(&mut self, hold: bool) {
        self.hold = hold;
    }

    /// Propose again what `hold` kept back, once it is lifted.
    pub fn release<T: DeliveryTarget<Item = I>>(&mut self, target: &T, acts: &mut Vec<InAction<T>>) {
        if self.hold || self.held.is_empty() {
            return;
        }
        let mut held = std::mem::take(&mut self.held);
        for stream in held.drain(..) {
            let applied = target.applied(stream).0;
            let Some(s) = self.get_mut(stream) else { continue };
            s.held = false;
            // Not held: `drain` adds nothing to the list it is given.
            Self::drain(s, stream, applied, false, &mut Vec::new(), target, acts);
        }
        self.held = held;
    }

    /// `Resume` for every stream whose proposal failed since the last call
    /// (the leader calls it on its tick).
    pub fn tick_resumes<T: DeliveryTarget<Item = I>>(&mut self, target: &T, acts: &mut Vec<InAction<T>>) {
        let mut due = std::mem::take(&mut self.resume_due);
        for stream in due.drain(..) {
            let applied = target.applied(stream);
            let Some(s) = self.get_mut(stream) else { continue };
            s.resume_due = false;
            s.counts.resumes = s.counts.resumes.saturating_add(1);
            acts.push(InAction::Resume { to: s.from, stream, applied });
        }
        self.resume_due = due;
    }

    /// The inbound stream `stream`, if known (tests).
    #[cfg(any(test, feature = "testkit"))]
    pub fn get(&self, stream: StreamKey) -> Option<&InStream<I>> {
        let i = *self.index.get(&stream)?;
        self.streams.get(i).map(|(_, s)| s)
    }

    fn get_mut(&mut self, stream: StreamKey) -> Option<&mut InStream<I>> {
        let i = *self.index.get(&stream)?;
        self.streams.get_mut(i).map(|(_, s)| s)
    }

    /// Estimated bytes of the streams and their queued entries (bodies
    /// included). Walks the queues: for the periodic RAM report only.
    pub fn ram_bytes(&self) -> usize {
        let per_stream = std::mem::size_of::<(StreamKey, InStream<I>)>();
        let per_entry = std::mem::size_of::<StreamEntry<I>>();
        let index = self.index.capacity() * std::mem::size_of::<(StreamKey, usize)>();
        index
            + self.streams.capacity() * per_stream
            + self
                .streams
                .iter()
                .map(|(_, s)| s.queue.capacity() * per_entry + s.skips.capacity() * 8 + s.queue.iter().map(|e| e.item.queue_bytes()).sum::<usize>())
                .sum::<usize>()
    }

    /// A `Deliveries` frame arrived from `from`; `acked` is the source's
    /// recorded acknowledgement mark, `epoch` and `bases` its epoch and the
    /// bases of the epochs we have not acknowledged, `skipped` the
    /// sequences merged away at the source (consumed with no item, in
    /// order with the entries). A frame of an epoch
    /// before the stream's is dropped (its entries may be from a lost
    /// window); one of a newer epoch is dropped too, and the stream
    /// rebases first (`InAction::Rebase`), then asks the source to resume.
    #[allow(clippy::too_many_arguments)] // reason: the frame's parts
    pub fn on_deliveries<T: DeliveryTarget<Item = I>>(
        &mut self,
        stream: StreamKey,
        acked: StreamSeq,
        epoch: SourceEpoch,
        bases: &[(SourceEpoch, StreamSeq)],
        mut entries: Vec<StreamEntry<I>>,
        skipped: Vec<StreamSeq>,
        from: NodeId,
        target: &T,
        acts: &mut Vec<InAction<T>>,
    ) {
        let applied = target.applied(stream).0;
        let current = target.epoch(stream);
        let i = match self.index.entry(stream) {
            Entry::Occupied(e) => *e.get(),
            // Dropped: the source resends after its timeout.
            Entry::Vacant(_) if self.streams.len() >= INBOUND_STREAMS_MAX => return,
            Entry::Vacant(e) => {
                let s = InStream {
                    from,
                    proposed: 0,
                    queue: VecDeque::new(),
                    skips: VecDeque::new(),
                    reading: false,
                    reading_seq: None,
                    acked: 0,
                    src_acked: 0,
                    held: false,
                    resume_due: false,
                    rebasing: 0,
                    rebases_inflight: 0,
                    raising: false,
                    stale_read: false,
                    counts: InCounts::default(),
                };
                self.streams.push((stream, s));
                *e.insert(self.streams.len() - 1)
            }
        };
        let hold = self.hold;
        let Some((_, s)) = self.streams.get_mut(i) else { return };
        s.counts.frames = s.counts.frames.saturating_add(1);
        if epoch < current || epoch < s.rebasing {
            // From a source leader before the stream's epoch (or the one
            // it is rebasing into).
            s.counts.stale = s.counts.stale.saturating_add(1);
            return;
        }
        s.from = from;
        if epoch > current {
            if s.rebasing < epoch {
                // The queue and a read in flight hold entries of the old
                // epoch: none may be proposed after the rebase. A restored
                // source may have recorded less than it said before.
                s.rebasing = epoch;
                s.rebases_inflight = s.rebases_inflight.saturating_add(1);
                s.src_acked = 0;
                clear_queue(s);
                s.stale_read |= s.reading;
                s.reading_seq = None;
                s.counts.rebases = s.counts.rebases.saturating_add(1);
                let base = rebase_to(bases, current, acked);
                acts.push(InAction::Rebase { stream, epoch, base });
            }
            return;
        }
        if s.raising {
            return;
        }
        if acked.0 > applied {
            // The source dropped entries up to its mark, which this group
            // acknowledged and then lost (a lost window): catch up to it,
            // then resume there. Old queued entries and reads go.
            s.raising = true;
            clear_queue(s);
            s.stale_read |= s.reading;
            s.reading_seq = None;
            s.counts.raises = s.counts.raises.saturating_add(1);
            acts.push(InAction::Raise { stream, applied: acked });
            return;
        }
        s.src_acked = s.src_acked.max(acked.0);
        if entries.is_empty() && skipped.is_empty() {
            // The source asks whether its entries are taken now
            // (`Outbox::pump`). What waits here answers it once applied.
            let waits = hold || s.reading || s.proposed > applied || !s.queue.is_empty() || !s.skips.is_empty();
            if !waits {
                ack(s, stream, applied, acts);
            }
            return;
        }
        let queued = s.queue.back().map(|e| e.seq.0).max(s.skips.back().copied());
        let held = queued.unwrap_or(applied.max(s.proposed).max(s.reading_seq.unwrap_or(0)));
        let room = INBOUND_QUEUE_MAX.saturating_sub(s.queue.len() + s.skips.len());
        let mut take = Take { expected: held + 1, applied, room, kept: 0, duplicate: false, gap: false, stop: false };
        if skipped.is_empty() {
            // Keep, in place and in order, the entries that continue the queue.
            entries.retain(|e| take.next(e.seq.0));
        } else {
            // Skipped sequences sit between the entries: each is taken in
            // its place, so a gap or a full queue stops at the right one.
            let mut skips = skipped.into_iter().peekable();
            let queued_skips = &mut s.skips;
            entries.retain(|e| {
                while let Some(k) = skips.next_if(|k| *k < e.seq) {
                    if take.next(k.0) {
                        queued_skips.push_back(k.0);
                    }
                }
                take.next(e.seq.0)
            });
            for k in skips {
                if take.next(k.0) {
                    s.skips.push_back(k.0);
                }
            }
        }
        let Take { expected, duplicate, gap, .. } = take;
        if gap {
            s.counts.resumes = s.counts.resumes.saturating_add(1);
            acts.push(InAction::Resume { to: from, stream, applied: StreamSeq(expected - 1) });
        }
        if s.queue.is_empty() && !entries.is_empty() {
            // The frame's buffer becomes the queue: no copy, no allocation.
            s.queue = VecDeque::from(entries);
        } else {
            s.queue.extend(entries);
        }
        if duplicate {
            ack(s, stream, applied, acts);
        }
        Self::drain(s, stream, applied, hold, &mut self.held, target, acts);
    }

    /// The mark the source of `stream` recorded, as far as its frames said
    /// (0: none came yet).
    pub fn recorded(&self, stream: StreamKey) -> StreamSeq {
        StreamSeq(self.index.get(&stream).and_then(|i| self.streams.get(*i)).map_or(0, |(_, s)| s.src_acked))
    }

    /// Entries of `stream` applied up to `seq`: acknowledge them to the
    /// source, then propose what the queue holds next. Nothing for a run that
    /// a later one of the same batch goes on from (`Effects::applied`).
    pub fn on_applied<T: DeliveryTarget<Item = I>>(&mut self, stream: StreamKey, seq: StreamSeq, target: &T, acts: &mut Vec<InAction<T>>) {
        let applied = target.applied(stream).0;
        if seq.0 < applied {
            return;
        }
        let hold = self.hold;
        let Some(i) = self.index.get(&stream).copied() else { return };
        let Some((_, s)) = self.streams.get_mut(i) else { return };
        ack(s, stream, seq.0, acts);
        Self::drain(s, stream, applied, hold, &mut self.held, target, acts);
    }

    /// Propose queued entries of stream `s` as far as ordering allows
    /// (`applied`: its applied mark). Under `hold` nothing new is proposed:
    /// the stream goes to `held` (once) and `release` drains it later.
    fn drain<T: DeliveryTarget<Item = I>>(
        s: &mut InStream<I>,
        stream: StreamKey,
        applied: u64,
        hold: bool,
        held: &mut Vec<StreamKey>,
        target: &T,
        acts: &mut Vec<InAction<T>>,
    ) {
        if s.proposed < applied {
            s.proposed = applied;
        }
        while !s.reading {
            if let Some(&k) = s.skips.front() {
                if k <= s.proposed {
                    s.skips.pop_front();
                    continue;
                }
                if k == s.proposed + 1 {
                    if hold {
                        if !s.held {
                            s.held = true;
                            held.push(stream);
                        }
                        break;
                    }
                    // Consecutive skips go as one command; it resolves
                    // nothing, so it may follow an in-flight delivery
                    // (apply checks the sequence).
                    let mut last = k;
                    s.skips.pop_front();
                    while s.skips.front() == Some(&(last + 1)) {
                        last += 1;
                        s.skips.pop_front();
                    }
                    let skip = StreamEpoch::Skip { stream, first: StreamSeq(k), last: StreamSeq(last), acked: StreamSeq(s.src_acked) };
                    s.proposed = last;
                    acts.push(InAction::Propose { stream, seq: StreamSeq(last), cmd: T::Cmd::from(CoreCmd::StreamEpoch(skip)) });
                    continue;
                }
            }
            let Some(head) = s.queue.front() else { break };
            if head.seq.0 <= s.proposed {
                s.queue.pop_front();
                continue;
            }
            if hold {
                if !s.held {
                    s.held = true;
                    held.push(stream);
                }
                break;
            }
            let pipelined = s.proposed > applied;
            if pipelined {
                // Only an entry that resolves nothing can follow an
                // in-flight delivery (apply re-checks the sequence); the
                // engine says which (`deliver_cmd`). Any other waits at the
                // queue's front for apply.
                let Some(e) = s.queue.pop_front() else { break };
                let mut run = None;
                if let Err(back) = T::deliver_cmd(stream, e, StreamSeq(s.src_acked), &mut run) {
                    s.queue.push_front(back);
                    break;
                }
                let Some(cmd) = run else { break };
                Self::propose_run::<T>(s, stream, cmd, acts);
                continue;
            }
            let Some(e) = s.queue.pop_front() else { break };
            let seq = e.seq;
            let prep = target.prepare(stream, e);
            if !Self::judge::<T>(s, stream, seq, prep, applied, acts) {
                break;
            }
        }
    }

    /// Handle one judged delivery. Returns false if draining must stop.
    fn judge<T: DeliveryTarget<Item = I>>(s: &mut InStream<I>, stream: StreamKey, seq: StreamSeq, prep: Prep<T>, applied: u64, acts: &mut Vec<InAction<T>>) -> bool {
        let to = s.from;
        match prep {
            // A delivery carries the source's mark, and the entries queued
            // right behind it may join it.
            Prep::Command(mut cmd) if cmd.delivery().is_some() => {
                cmd.set_delivery_acked(StreamSeq(s.src_acked));
                Self::propose_run::<T>(s, stream, cmd, acts);
                true
            }
            Prep::Command(cmd) => {
                s.proposed = seq.0;
                acts.push(InAction::Propose { stream, seq, cmd });
                true
            }
            Prep::Duplicate => {
                ack(s, stream, applied, acts);
                true
            }
            Prep::Gap => {
                s.counts.resumes = s.counts.resumes.saturating_add(1);
                clear_queue(s);
                acts.push(InAction::Resume { to, stream, applied: StreamSeq(applied) });
                false
            }
            Prep::NotHere => {
                s.counts.not_here = s.counts.not_here.saturating_add(1);
                clear_queue(s);
                acts.push(InAction::NotHere { to, stream });
                false
            }
            Prep::Later => {
                s.counts.paused = s.counts.paused.saturating_add(1);
                clear_queue(s);
                s.proposed = applied;
                acts.push(InAction::Paused { to, stream, ms: LATER_PAUSE_MS });
                false
            }
            Prep::NeedRead(reads, cont) => {
                s.reading = true;
                s.reading_seq = Some(seq.0);
                acts.push(InAction::Read { stream, seq, reads, cont });
                false
            }
            Prep::Load(key, entry) => {
                s.queue.push_front(entry);
                s.reading = true;
                s.reading_seq = None;
                acts.push(InAction::Load { stream, key });
                false
            }
        }
    }

    /// The unit an entry of `stream` waited for is in RAM (`Prep::Load`):
    /// judge the queue again.
    pub fn unit_loaded<T: DeliveryTarget<Item = I>>(&mut self, stream: StreamKey, target: &T, acts: &mut Vec<InAction<T>>) {
        let applied = target.applied(stream).0;
        let hold = self.hold;
        let Some(i) = self.index.get(&stream).copied() else { return };
        let Some((_, s)) = self.streams.get_mut(i) else { return };
        s.reading = false;
        s.reading_seq = None;
        // A rebase or raise while the unit loaded cleared the queue with
        // the entry that waited (back at its front): nothing stale is left
        // for a later read to drop.
        s.stale_read = false;
        Self::drain(s, stream, applied, hold, &mut self.held, target, acts);
    }

    /// Propose the delivery command `cmd` with the entries queued right
    /// after it that may join it (`deliver_cmd`: entries the engine runs
    /// together): one command and one waiter, for its last
    /// sequence. The first entry that may not join goes back to the
    /// queue's front.
    fn propose_run<T: DeliveryTarget<Item = I>>(s: &mut InStream<I>, stream: StreamKey, cmd: T::Cmd, acts: &mut Vec<InAction<T>>) {
        let mut run = Some(cmd);
        while let Some(e) = s.queue.pop_front() {
            let last = run.as_ref().and_then(LogCmd::delivery).map_or(0, |d| d.last.0);
            if e.seq.0 <= last {
                continue;
            }
            while s.skips.front().is_some_and(|k| *k <= last) {
                s.skips.pop_front();
            }
            // A skipped sequence before it: the run ends there.
            if s.skips.front().is_some_and(|k| *k < e.seq.0) {
                s.queue.push_front(e);
                break;
            }
            if let Err(back) = T::deliver_cmd(stream, e, StreamSeq(s.src_acked), &mut run) {
                s.queue.push_front(back);
                break;
            }
        }
        // `deliver_cmd` keeps the command it was given.
        let Some(cmd) = run else { return };
        let Some(span) = cmd.delivery() else { return };
        s.proposed = span.last.0;
        acts.push(InAction::Propose { stream, seq: span.last, cmd });
    }

    /// The reads of a delivery finished and the state judged it again.
    pub fn resolved<T: DeliveryTarget<Item = I>>(
        &mut self,
        stream: StreamKey,
        seq: StreamSeq,
        prep: Prep<T>,
        target: &T,
        acts: &mut Vec<InAction<T>>,
    ) {
        let applied = target.applied(stream).0;
        let hold = self.hold;
        let Some(i) = self.index.get(&stream).copied() else { return };
        let Some((_, s)) = self.streams.get_mut(i) else { return };
        s.reading = false;
        s.reading_seq = None;
        if std::mem::take(&mut s.stale_read) {
            // An entry of the epoch before a rebase: dropped.
            Self::drain(s, stream, applied, hold, &mut self.held, target, acts);
            return;
        }
        if Self::judge::<T>(s, stream, seq, prep, applied, acts) {
            Self::drain(s, stream, applied, hold, &mut self.held, target, acts);
        }
    }

    /// The `Rebase` proposed for `stream` settled; the stream is now at
    /// source epoch `epoch` with mark `applied`. If that is the epoch
    /// proposed (or a later one), the queue starts again from the mark and
    /// the source gets an ack of it and is asked to resume there: returns
    /// the node to send them to.
    /// Otherwise (the proposal was dropped) the next frame proposes again.
    pub fn rebased(&mut self, stream: StreamKey, epoch: SourceEpoch, applied: StreamSeq) -> Option<NodeId> {
        let s = self.get_mut(stream)?;
        s.rebases_inflight = s.rebases_inflight.saturating_sub(1);
        if s.rebasing == 0 {
            return None;
        }
        if epoch >= s.rebasing {
            s.rebasing = 0;
            s.src_acked = 0;
            s.reading_seq = None;
            clear_queue(s);
            s.proposed = applied.0;
            settled(s, applied.0);
            return Some(s.from);
        }
        if s.rebases_inflight == 0 {
            // The newest rebase proposal did not raise the stream's epoch
            // (it was dropped): allow the next frame to propose it again.
            s.rebasing = 0;
        }
        None
    }

    /// The `Raise` proposed for `stream` settled; the stream's mark is now
    /// `applied`. The queue starts again from it and the source gets an ack
    /// of it and is asked to resume there: returns the node to send them to
    /// (none if no raise was in flight). Were the proposal dropped, the mark is still below the
    /// source's, and the next frame raises again.
    pub fn raised(&mut self, stream: StreamKey, applied: StreamSeq) -> Option<NodeId> {
        let s = self.get_mut(stream)?;
        if !std::mem::take(&mut s.raising) {
            return None;
        }
        s.reading_seq = None;
        clear_queue(s);
        s.proposed = applied.0;
        settled(s, applied.0);
        Some(s.from)
    }

    /// Receiver state of every stream this leader has heard from, in stream
    /// order (for traces).
    pub fn describe<T: DeliveryTarget<Item = I>>(&self, target: &T) -> Vec<String> {
        let mut streams: Vec<_> = self.streams.iter().collect();
        streams.sort_unstable_by_key(|(k, _)| *k);
        streams
            .into_iter()
            .map(|(k, s)| {
                let c = &s.counts;
                format!(
                    "in {:?}: from {} applied {} epoch {} rebasing {} proposed {} reading {} held {} queued {:?}; \
                     frames {} acks {} resumes {} not_here {} paused {} refused {} stale {} rebases {} raises {}",
                    k,
                    s.from.0,
                    target.applied(*k).0,
                    target.epoch(*k),
                    s.rebasing,
                    s.proposed,
                    s.reading,
                    s.held,
                    s.queue.front().map(|e| e.seq.0),
                    c.frames,
                    c.acks,
                    c.resumes,
                    c.not_here,
                    c.paused,
                    c.refused,
                    c.stale,
                    c.rebases,
                    c.raises
                )
            })
            .collect()
    }

    /// The reads of a delivery failed: forget the queue; returns where to
    /// send `Paused`.
    pub fn read_failed(&mut self, stream: StreamKey, applied: StreamSeq) -> Option<NodeId> {
        let s = self.get_mut(stream)?;
        s.reading = false;
        s.reading_seq = None;
        s.stale_read = false;
        clear_queue(s);
        s.proposed = applied.0;
        s.counts.paused = s.counts.paused.saturating_add(1);
        Some(s.from)
    }

    /// A proposed `Deliver` reached its result. If it did not apply (it was
    /// refused or a gap), restart the stream from the applied mark: the
    /// queue goes and `Resume` waits for the next `tick_resumes` (at
    /// once, a delivery that keeps failing was resent in a tight loop).
    /// Returns true if the stream was restarted.
    pub fn settled(&mut self, stream: StreamKey, seq: StreamSeq, applied: StreamSeq) -> bool {
        let Some(i) = self.index.get(&stream).copied() else { return false };
        let Some((_, s)) = self.streams.get_mut(i) else { return false };
        if applied >= seq {
            return false;
        }
        s.counts.refused = s.counts.refused.saturating_add(1);
        clear_queue(s);
        s.proposed = applied.0;
        if !s.resume_due {
            s.resume_due = true;
            self.resume_due.push(stream);
        }
        true
    }

    /// Where acknowledgements for `stream` go.
    #[cfg(test)]
    fn source(&self, stream: StreamKey) -> Option<NodeId> {
        self.get(stream).map(|s| s.from)
    }

    /// Forget idle streams: nothing queued, nothing being read, and every
    /// proposed entry acknowledged. A later frame re-creates the stream.
    /// Looks at `FORGET_SCAN_MAX` streams per call, going round: a
    /// forgotten stream's place takes the last one (`swap_remove`), looked
    /// at next, so a round misses none. Only a forgotten stream costs a
    /// lookup.
    pub fn forget_idle(&mut self) {
        let mut seen = 0;
        while seen < FORGET_SCAN_MAX {
            let Some((key, s)) = self.streams.get(self.sweep) else {
                // End of the round: the next call starts again.
                self.sweep = 0;
                break;
            };
            seen += 1;
            if !(s.queue.is_empty()
                && s.skips.is_empty()
                && !s.reading
                && !s.held
                && !s.resume_due
                && s.rebasing == 0
                && s.rebases_inflight == 0
                && !s.raising
                && s.proposed <= s.acked)
            {
                self.sweep += 1;
                continue;
            }
            self.index.remove(key);
            self.streams.swap_remove(self.sweep);
            if let Some((moved, _)) = self.streams.get(self.sweep) {
                self.index.insert(*moved, self.sweep);
            }
        }
    }
}

/// A rebase or raise of `s` settled at mark `applied`: the caller
/// acknowledges it (with the bounced entries) and asks to resume after it.
/// The mark a stream at source epoch `current` rebases to for a frame of
/// a newer epoch: the base of the first epoch after `current` in `bases`
/// (the epochs the source kept, the one its destination last acknowledged
/// first, with the acknowledged mark as its base: `Outbox::start_epoch`
/// in the state). With none kept, the source's destination acknowledged
/// its current epoch, newer than ours: so this stream lost that
/// acknowledgement (a lost window, or a restore), and its old numbering
/// may be above the source's, so it goes to the source's recorded mark
/// `acked` (`docs/DESIGN.md`, "Stream handover"). Without a loss the
/// mark is not above either, so nothing changes.
fn rebase_to(bases: &[(SourceEpoch, StreamSeq)], current: SourceEpoch, acked: StreamSeq) -> Option<StreamSeq> {
    if bases.is_empty() {
        return Some(acked);
    }
    let at = bases.iter().position(|(e, _)| *e > current)?;
    let (epoch, base) = bases[at];
    // Term zero of a restored group is the fallback for a divergent
    // tail. Only the exact preceding term proves the same leader assigned
    // the sequences. If the history was trimmed, keep the fallback.
    if epoch as u64 == 0 && at > 0 && bases[at - 1].0 == current {
        if let Some((next, last)) = bases.get(at + 1) {
            if *next == epoch + 1 {
                return Some(*last);
            }
        }
    }
    Some(base)
}

/// Drop what stream `s` holds unproposed: entries and skipped sequences.
fn clear_queue<I>(s: &mut InStream<I>) {
    s.queue.clear();
    s.skips.clear();
}

/// Which sequences of a frame continue a stream's queue (`on_deliveries`):
/// each must be the next expected; one below is a duplicate, one above
/// a gap, and the queue takes at most `room`. After a gap or a full
/// queue nothing more is taken.
struct Take {
    expected: u64,
    applied: u64,
    room: usize,
    kept: usize,
    duplicate: bool,
    gap: bool,
    stop: bool,
}

impl Take {
    /// Whether sequence `seq` is taken.
    #[inline]
    fn next(&mut self, seq: u64) -> bool {
        if self.stop {
            return false;
        }
        if seq < self.expected {
            self.duplicate |= seq <= self.applied;
            return false;
        }
        // A gap, or a full queue: the rest arrives again after the
        // source's resend timeout.
        self.gap = seq > self.expected;
        self.stop = self.gap || self.kept == self.room;
        if self.stop {
            return false;
        }
        self.kept += 1;
        self.expected += 1;
        true
    }
}

fn settled<I>(s: &mut InStream<I>, applied: u64) {
    s.counts.acks = s.counts.acks.saturating_add(1);
    s.counts.resumes = s.counts.resumes.saturating_add(1);
    s.acked = applied;
}

/// Acknowledge `applied` of stream `s` to its source, and remember it.
fn ack<I, T: DeliveryTarget>(s: &mut InStream<I>, stream: StreamKey, applied: u64, acts: &mut Vec<InAction<T>>) {
    s.counts.acks = s.counts.acks.saturating_add(1);
    s.acked = applied;
    acts.push(InAction::Ack { to: s.from, stream, applied: StreamSeq(applied) });
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::{DcId, GroupId, KeyAt, VShardId};
    use plinth_kvtest::{key, Kv, KvCmd, KvItem};
    use plinth_state::hooks::LeaderEngine;
    use std::cell::RefCell;

    #[test]
    fn only_a_matching_source_term_proves_the_rescued_tail() {
        let next = plinth_core::restored_epoch(GroupId(8));
        let bases = [(5, StreamSeq(2)), (next - 1, StreamSeq(8)), (next, StreamSeq(9))];
        let at = |terms: &[(SourceEpoch, StreamSeq)], term| rebase_to(terms, term, StreamSeq(1));
        assert_eq!(at(&bases, 5), Some(StreamSeq(9)));
        assert_eq!(at(&bases, 6), Some(StreamSeq(8)), "another leader numbered the tail");
        assert_eq!(at(&bases, 4), Some(StreamSeq(2)));
        assert_eq!(at(&bases[1..], 5), Some(StreamSeq(8)), "term no longer kept");
    }

    type DeliveryEntry = StreamEntry<KvItem>;
    type Command = KvCmd;

    const SK: StreamKey = StreamKey { src_dc: DcId(1), src_group: GroupId(1), dst_dc: DcId(2), dst_group: GroupId(2) };

    fn credit(seq: u64) -> DeliveryEntry {
        let from = KeyAt { key: key(1), dc: DcId(1) };
        DeliveryEntry { seq: StreamSeq(seq), key: key(9), item: KvItem::Credit { from, amount: seq }, unblocks: false }
    }

    fn refund(seq: u64) -> DeliveryEntry {
        DeliveryEntry { seq: StreamSeq(seq), key: key(9), item: KvItem::Refund { amount: seq }, unblocks: false }
    }

    struct Src(Vec<DeliveryEntry>);
    impl OutboxSource for Src {
        type Item = KvItem;
        fn next(&self, _: StreamKey, from: StreamSeq, max: usize) -> OutboxNext<KvItem> {
            OutboxNext::Entries(self.0.iter().filter(|e| e.seq >= from).take(max).cloned().collect())
        }
        fn retained(&self, _: StreamKey) -> bool {
            !self.0.is_empty()
        }
        fn spilled(&self, _: StreamKey, _: StreamSeq, _: usize, _: &[u8]) -> Option<Vec<DeliveryEntry>> {
            None
        }
    }

    /// Entries `1..=disk` on disk (one record, read as the bytes `b"rec"`),
    /// the rest of `1..=last` in RAM; like the state, RAM entries are
    /// returned only once `from` is past the disk part.
    struct Spilled {
        disk: u64,
        last: u64,
    }
    impl OutboxSource for Spilled {
        type Item = KvItem;
        fn next(&self, _: StreamKey, from: StreamSeq, max: usize) -> OutboxNext<KvItem> {
            if from.0 <= self.disk {
                return OutboxNext::Read(FileRead { path: "warm/1/00000000000000000003.seg".into(), offset: 10, len: 20, keep: false });
            }
            OutboxNext::Entries((from.0..=self.last).take(max).map(credit).collect())
        }
        fn retained(&self, _: StreamKey) -> bool {
            self.last > 0
        }
        fn spilled(&self, _: StreamKey, from: StreamSeq, max: usize, bytes: &[u8]) -> Option<Vec<DeliveryEntry>> {
            (bytes == b"rec").then(|| (from.0.max(1)..=self.disk).take(max).map(credit).collect())
        }
    }

    fn seqs(frames: &[(StreamKey, Vec<DeliveryEntry>)]) -> Vec<u64> {
        frames.iter().flat_map(|(_, e)| e.iter().map(|x| x.seq.0)).collect()
    }

    /// For `Outbox::track_new`: nothing is recorded.
    fn no_mark(_: StreamKey) -> StreamSeq {
        StreamSeq(0)
    }

    #[test]
    fn spilled_entries_are_read_then_sent_in_order() {
        let mut o = Outbox::new();
        let src = Spilled { disk: 3, last: 5 };
        o.track(SK);
        assert!(o.pump(&src, Mono(0)).is_empty(), "the disk part comes first");
        let reads = o.take_reads();
        assert_eq!(reads.len(), 1);
        assert_eq!((reads[0].0, reads[0].1), (SK, StreamSeq(1)));
        assert!(o.pump(&src, Mono(0)).is_empty() && o.take_reads().is_empty(), "one read at a time");
        let frame = o.on_spill_read(SK, StreamSeq(1), Some(b"rec"), &src, Mono(0)).expect("frame");
        assert_eq!(frame.iter().map(|e| e.seq.0).collect::<Vec<_>>(), vec![1, 2, 3]);
        assert!(o.has_ready(), "the RAM part follows");
        assert_eq!(seqs(&o.pump(&src, Mono(0))), vec![4, 5]);
        // Spilled entries are retained until acked: the stream is not forgotten.
        assert!(o.on_ack::<Command>(SK, 0, 0, StreamSeq(5), vec![], vec![]).is_some());
    }

    /// A record holding more than a frame was decoded again for each
    /// of its frames; now its rest is kept and the next frames take it.
    #[test]
    fn a_spilled_record_is_decoded_once_for_all_its_frames() {
        let mut o = Outbox::new();
        let src = Spilled { disk: 200, last: 200 };
        o.track(SK);
        o.pump(&src, Mono(0));
        assert_eq!(o.take_reads().len(), 1);
        let frame = o.on_spill_read(SK, StreamSeq(1), Some(b"rec"), &src, Mono(0)).expect("frame");
        assert_eq!(frame.len(), FRAME_ENTRIES_MAX);
        // The test engine queues an item as its size.
        assert_eq!(o.tail_bytes, (200 - FRAME_ENTRIES_MAX) * std::mem::size_of::<KvItem>(), "the kept rest");
        let mut sent: Vec<u64> = frame.iter().map(|e| e.seq.0).collect();
        for _ in 0..3 {
            sent.extend(seqs(&o.pump(&src, Mono(0))));
        }
        assert_eq!(sent, (1..=200).collect::<Vec<_>>());
        assert!(o.take_reads().is_empty(), "no second read of the record");
        assert_eq!(o.tail_bytes, 0);
    }

    /// Periodic sync: an entry goes out only once a quorum holds the batch
    /// that sequenced it on disk. Sent before, a lost sync window could
    /// take back the batch (a requeue of held entries, say) while the
    /// write that made the entry survives: the source numbers it again
    /// and the destination applies it twice.
    #[test]
    fn a_gated_stream_sends_only_what_a_quorum_holds_on_disk() {
        let mut o = Outbox::gated();
        let ram = src(1..=3);
        o.track_new(&[(SK, StreamSeq(1)), (SK, StreamSeq(2))], 10, no_mark);
        o.track_new(&[(SK, StreamSeq(3))], 11, no_mark);
        assert!(o.waits_durable());
        assert!(o.pump(&ram, Mono(0)).is_empty(), "nothing is durable yet");
        assert!(!o.durable(9) && !o.has_ready(), "below both batches");
        assert!(o.durable(10) && o.has_ready());
        assert_eq!(seqs(&o.pump(&ram, Mono(0))), vec![1, 2], "the first batch only");
        assert!(o.pump(&ram, Mono(0)).is_empty());
        assert!(o.durable(11));
        assert_eq!(seqs(&o.pump(&ram, Mono(0))), vec![3]);
        assert!(!o.waits_durable() && !o.durable(12));
        // A resend after a timeout stays within what is open.
        o.tick(Mono(0).plus_ms(RESEND_AFTER_MS), &ram);
        assert_eq!(seqs(&o.pump(&ram, Mono(0).plus_ms(RESEND_AFTER_MS))), vec![1, 2, 3]);
    }

    /// Periodic sync: frames name a recorded mark only once a quorum holds
    /// its record on disk. A stream not tracked before takes the mark the
    /// state has with its first entry; one tracked learns each record by
    /// itself, and never asks the state again.
    #[test]
    fn a_gated_stream_names_only_a_mark_a_quorum_holds_on_disk() {
        let mut o = Outbox::gated();
        let ram = src(5..=6);
        o.track_new(&[(SK, StreamSeq(5))], 10, |_| StreamSeq(4));
        assert_eq!(o.named_mark(SK), Some(StreamSeq(0)));
        assert!(o.durable(10));
        assert_eq!(o.named_mark(SK), Some(StreamSeq(4)));
        o.track_new(&[(SK, StreamSeq(6))], 11, |_| panic!("tracked already"));
        o.wait_durable(SK, StreamSeq(0), StreamSeq(5), 11);
        assert!(o.durable(11));
        assert_eq!((o.named_mark(SK), seqs(&o.pump(&ram, Mono(0)))), (Some(StreamSeq(5)), vec![5, 6]));
        // A record opens no entry, and the gate waits for it alone.
        o.wait_durable(SK, StreamSeq(0), StreamSeq(6), 12);
        assert!(o.waits_durable() && !o.durable(11));
        assert_eq!(o.named_mark(SK), Some(StreamSeq(5)));
        assert!(!o.durable(12) && !o.has_ready());
        assert_eq!((o.named_mark(SK), o.waits_durable()), (Some(StreamSeq(6)), false));
        assert_eq!(o.named_mark(StreamKey { dst_group: GroupId(77), ..SK }), Some(StreamSeq(0)), "not tracked");
    }

    /// Syncing on commit nothing waits: an applied entry is durable.
    #[test]
    fn an_ungated_stream_sends_at_once() {
        let mut o = Outbox::new();
        o.track_new(&[(SK, StreamSeq(1))], 10, no_mark);
        o.wait_durable(SK, StreamSeq(1), StreamSeq(0), 10);
        assert!(!o.waits_durable() && !o.durable(10));
        assert_eq!(o.named_mark(SK), None, "the state's");
        assert_eq!(seqs(&o.pump(&src(1..=1), Mono(0))), vec![1]);
    }

    /// A new leader gates what earlier terms sequenced at its applied
    /// index; one wait per stream and index, raised to the highest
    /// sequence; a wait for a stream since forgotten opens nothing.
    #[test]
    fn a_new_leader_waits_for_its_applied_index() {
        let mut o = Outbox::gated();
        let other = StreamKey { dst_group: GroupId(77), ..SK };
        o.track(SK);
        o.wait_durable(SK, StreamSeq(2), StreamSeq(0), 20);
        o.wait_durable(SK, StreamSeq(4), StreamSeq(0), 20);
        o.wait_durable(other, StreamSeq(1), StreamSeq(0), 20);
        assert_eq!(o.gate.as_ref().map(|g| g.waiting.len()), Some(2));
        assert!(o.pump(&src(1..=4), Mono(0)).is_empty());
        assert!(o.durable(20), "SK opened; `other` is not tracked");
        assert!(!o.streams.contains_key(&other));
        assert_eq!(seqs(&o.pump(&src(1..=4), Mono(0))), vec![1, 2, 3, 4]);
    }

    /// A new leader's stream starts below its first retained entry: what
    /// is open counts from there, not from sequence 1.
    #[test]
    fn a_new_leader_sends_no_entry_that_is_not_durable() {
        let mut o = Outbox::gated();
        o.track(SK);
        o.wait_durable(SK, StreamSeq(5), StreamSeq(0), 20);
        o.track_new(&[(SK, StreamSeq(6))], 21, no_mark);
        assert!(o.durable(20));
        // 1 and 2 were acknowledged under earlier leaders.
        let held = src(3..=6);
        assert_eq!(seqs(&o.pump(&held, Mono(0))), vec![3, 4, 5], "6 is not on disk yet");
        assert!(o.durable(21));
        assert_eq!(seqs(&o.pump(&held, Mono(0))), vec![6]);
    }

    /// A spilled record decodes past what is open: the rest waits in the
    /// kept tail, and goes once open.
    #[test]
    fn a_spilled_record_sends_only_what_is_open() {
        let mut o = Outbox::gated();
        let src = Spilled { disk: 5, last: 5 };
        o.track_new(&[(SK, StreamSeq(3))], 7, no_mark);
        o.track_new(&[(SK, StreamSeq(5))], 8, no_mark);
        assert!(o.durable(7));
        assert!(o.pump(&src, Mono(0)).is_empty());
        assert_eq!(o.take_reads().len(), 1);
        let frame = o.on_spill_read(SK, StreamSeq(1), Some(b"rec"), &src, Mono(0)).expect("frame");
        assert_eq!(frame.iter().map(|e| e.seq.0).collect::<Vec<_>>(), vec![1, 2, 3]);
        assert!(o.pump(&src, Mono(0)).is_empty(), "4 and 5 wait");
        assert!(o.durable(8));
        assert_eq!(seqs(&o.pump(&src, Mono(0))), vec![4, 5]);
        assert!(o.take_reads().is_empty(), "from the kept tail");
    }

    #[test]
    fn a_resume_drops_the_kept_tail_and_reads_again() {
        let mut o = Outbox::new();
        let src = Spilled { disk: 200, last: 200 };
        o.track(SK);
        o.pump(&src, Mono(0));
        o.take_reads();
        o.on_spill_read(SK, StreamSeq(1), Some(b"rec"), &src, Mono(0)).expect("frame");
        assert!(o.tail_bytes > 0);
        o.on_resume(SK, StreamSeq(0));
        assert_eq!(o.tail_bytes, 0);
        assert!(o.pump(&src, Mono(0)).is_empty());
        assert_eq!(o.take_reads().len(), 1, "read again from the mark");
    }

    #[test]
    fn bad_spill_read_is_retried_later() {
        let mut o = Outbox::new();
        let src = Spilled { disk: 3, last: 3 };
        o.track(SK);
        o.pump(&src, Mono(0));
        assert_eq!(o.take_reads().len(), 1);
        assert!(o.on_spill_read(SK, StreamSeq(1), Some(b"junk"), &src, Mono(0)).is_none());
        assert!(o.on_spill_read(SK, StreamSeq(1), Some(b"rec"), &src, Mono(0)).is_none(), "no read out");
        o.tick(Mono(0).plus_ms(SPILL_RETRY_MS - 1), &src);
        assert!(!o.has_ready());
        o.tick(Mono(0).plus_ms(SPILL_RETRY_MS), &src);
        assert!(o.pump(&src, Mono(0).plus_ms(SPILL_RETRY_MS)).is_empty());
        assert_eq!(o.take_reads().len(), 1, "read again");
        // A failed read (no bytes) is retried the same way.
        assert!(o.on_spill_read(SK, StreamSeq(1), None, &src, Mono(0).plus_ms(SPILL_RETRY_MS)).is_none());
        assert!(!o.has_ready());
    }

    #[test]
    fn spill_read_overtaken_by_an_ack_starts_over() {
        let mut o = Outbox::new();
        let src = Spilled { disk: 3, last: 6 };
        o.track(SK);
        o.pump(&src, Mono(0));
        o.take_reads();
        // The destination already applied 1..=3 (a resend from an old leader).
        assert!(o.on_ack::<Command>(SK, 0, 0, StreamSeq(3), vec![], vec![]).is_some());
        assert!(o.on_spill_read(SK, StreamSeq(1), Some(b"rec"), &src, Mono(0)).is_none());
        assert_eq!(seqs(&o.pump(&src, Mono(0))), vec![4, 5, 6]);
    }

    #[test]
    fn stream_with_spilled_entries_is_not_forgotten() {
        let mut o = Outbox::new();
        let src = Spilled { disk: 3, last: 3 };
        o.track(SK);
        o.pump(&src, Mono(0));
        o.take_reads();
        assert!(o.on_spill_read(SK, StreamSeq(1), Some(b"rec"), &src, Mono(0)).is_some());
        // The destination applied 1..=3, but the DeliveryAck has not applied
        // here yet: the source still holds the spilled record.
        o.on_ack::<Command>(SK, 0, 0, StreamSeq(3), vec![], vec![]);
        assert!(o.pump(&src, Mono(0)).is_empty() && o.take_reads().is_empty());
        assert!(!o.has_ready(), "drained");
        // Long quiet: kept for as long as the record is on disk.
        o.tick(Mono(0).plus_ms(STREAM_QUIET_MS), &src);
        o.tick(Mono(0).plus_ms(3 * STREAM_QUIET_MS), &src);
        assert_eq!(o.streams.len(), 1);
    }

    #[test]
    fn spill_read_with_nothing_new_waits_before_reading_again() {
        let mut o = Outbox::new();
        // The record read holds nothing at or after `from` (`spilled` gives
        // entries up to `disk` only).
        let src = Spilled { disk: 3, last: 3 };
        o.track(SK);
        o.pump(&src, Mono(0));
        o.take_reads();
        assert!(o.on_spill_read(SK, StreamSeq(1), Some(b"rec"), &Spilled { disk: 0, last: 3 }, Mono(0)).is_none());
        assert!(!o.has_ready(), "paused, not spinning");
        assert!(o.pump(&src, Mono(0)).is_empty() && o.take_reads().is_empty());
    }

    fn src(range: std::ops::RangeInclusive<u64>) -> Src {
        Src(range.map(credit).collect())
    }

    // ----- source side -------------------------------------------------

    #[test]
    fn pump_sends_in_order_within_window() {
        let mut o = Outbox::new();
        o.track(SK);
        let frames = o.pump(&src(1..=10), Mono(0));
        assert_eq!(frames.len(), 1);
        let seqs: Vec<u64> = frames[0].1.iter().map(|e| e.seq.0).collect();
        assert_eq!(seqs, (1..=10).collect::<Vec<_>>());
        assert!(!o.has_ready(), "short read: nothing more");
        assert!(o.pump(&src(1..=10), Mono(0)).is_empty());
    }

    #[test]
    fn window_limits_in_flight() {
        let mut o = Outbox::new();
        o.track(SK);
        let all = src(1..=1_000);
        let mut sent = 0;
        while o.has_ready() {
            for (_, e) in o.pump(&all, Mono(0)) {
                sent += e.len();
            }
        }
        assert_eq!(sent as u64, INFLIGHT_PER_STREAM);
        // An ack makes room.
        assert!(o.on_ack::<Command>(SK, 0, 0, StreamSeq(100), vec![], vec![]).is_some());
        let more: usize = o.pump(&all, Mono(0)).iter().map(|(_, e)| e.len()).sum();
        assert_eq!(more, FRAME_ENTRIES_MAX);
    }

    #[test]
    fn starts_at_oldest_retained_entry() {
        let mut o = Outbox::new();
        o.track(SK);
        let frames = o.pump(&src(40..=45), Mono(0));
        assert_eq!(frames[0].1[0].seq, StreamSeq(40));
        // 39 counts as acknowledged, so the window holds 6.
        assert!(o.on_ack::<Command>(SK, 0, 0, StreamSeq(45), vec![], vec![]).is_some());
    }

    #[test]
    fn ack_records_only_progress() {
        let mut o = Outbox::new();
        o.track(SK);
        o.pump(&src(1..=5), Mono(0));
        let cmd = o.on_ack::<Command>(SK, 0, 0, StreamSeq(5), vec![], vec![]).expect("progress");
        assert_eq!(cmd, KvCmd::Ack(DeliveryAck { stream: SK, applied: StreamSeq(5), epoch: 0, bounced: vec![], moved: vec![] }));
        assert!(o.on_ack::<Command>(SK, 0, 0, StreamSeq(5), vec![], vec![]).is_none(), "same mark");
        assert!(o.on_ack::<Command>(SK, 0, 0, StreamSeq(4), vec![], vec![]).is_none(), "older mark");
        assert!(o.on_ack::<Command>(SK, 0, 0, StreamSeq(6), vec![], vec![]).is_some(), "advanced");
    }

    #[test]
    fn ack_for_unknown_stream_is_ignored() {
        let mut o = Outbox::new();
        assert!(o.on_ack::<Command>(SK, 0, 0, StreamSeq(1), vec![], vec![]).is_none());
    }

    #[test]
    fn timeout_resends_from_ack() {
        let mut o = Outbox::new();
        o.track(SK);
        let all = src(1..=5);
        o.pump(&all, Mono(0));
        o.on_ack::<Command>(SK, 0, 0, StreamSeq(2), vec![], vec![]);
        o.sent_to(SK, Some(NodeId(4)));
        assert!(o.tick(Mono(500_000_000), &all).is_empty());
        assert_eq!(o.tick(Mono(1_000_000_000), &all), vec![(SK, Some(NodeId(4)))]);
        let frames = o.pump(&all, Mono(1_000_000_000));
        assert_eq!(frames[0].1[0].seq, StreamSeq(3));
    }

    /// A DC's front doors arrived: its streams whose last frame found no
    /// route go again at once, from the acknowledged mark, without a
    /// timeout. Streams with a route, with nothing in flight or to another
    /// DC are left alone.
    #[test]
    fn a_route_found_resends_the_streams_that_had_none() {
        let mut o = Outbox::new();
        let (routed, idle, other) = (StreamKey { dst_group: GroupId(3), ..SK }, StreamKey { dst_group: GroupId(4), ..SK }, StreamKey { dst_dc: DcId(3), ..SK });
        let all = src(1..=5);
        for k in [SK, routed, other] {
            o.track(k);
        }
        o.pump(&all, Mono(0));
        o.on_ack::<Command>(SK, 0, 0, StreamSeq(2), vec![], vec![]);
        for k in [SK, other] {
            o.sent_to(k, None);
        }
        o.sent_to(routed, Some(NodeId(4)));
        o.track(idle);
        assert!(o.pump(&Src(Vec::new()), Mono(0)).is_empty(), "idle: nothing to send");
        assert!(!o.route_found(DcId(9)), "no stream to that DC");
        assert!(o.route_found(DcId(2)));
        let frames = o.pump(&all, Mono(1));
        assert_eq!(frames.iter().map(|(k, e)| (*k, e[0].seq.0)).collect::<Vec<_>>(), vec![(SK, 3)], "from the acknowledged mark");
        // The leader records where the frame went (a door now).
        o.sent_to(SK, Some(NodeId(5)));
        assert!(!o.route_found(DcId(2)), "routed now");
        assert!(o.describe(SK).contains("timeouts 0"), "not a timeout");
    }

    /// A tick looks only at streams whose time came (before, it walked
    /// every stream ever used, every 50 ms).
    #[test]
    fn tick_looks_only_at_streams_whose_time_came() {
        let mut o = Outbox::new();
        let keys: Vec<StreamKey> = (1..=100u64).map(|v| StreamKey { src_group: GroupId(v), ..SK }).collect();
        let all = src(1..=5);
        keys.iter().for_each(|k| _ = o.track(*k));
        assert_eq!(o.pump(&all, Mono(0)).len(), 100);
        for k in &keys[..90] {
            assert!(o.on_ack::<Command>(*k, 0, 0, StreamSeq(5), vec![], vec![]).is_some());
        }
        let t = Mono(RESEND_AFTER_MS * 1_000_000);
        assert!(o.tick(Mono(1), &all).is_empty());
        // Only the ten in flight time out, in stream order.
        let out: Vec<StreamKey> = o.tick(t, &all).into_iter().map(|(k, _)| k).collect();
        assert_eq!(out, keys[90..].to_vec());
        // The acked ones were looked at once (their check stood at the
        // resend time) and now wait for their quiet period.
        let quiet = Mono(0).plus_ms(STREAM_QUIET_MS);
        assert!(keys[..90].iter().all(|k| o.streams[k].check_at == Some(quiet)));
    }

    /// One stream sent `1..=5` at time 0 and acknowledged up to 5 (the
    /// pump after the ack, as `Leader::on_peer` does, finds nothing more).
    fn drained() -> Outbox<KvItem> {
        let mut o = Outbox::new();
        o.track(SK);
        o.pump(&src(1..=5), Mono(0));
        assert!(o.on_ack::<Command>(SK, 0, 0, StreamSeq(5), vec![], vec![]).is_some());
        assert!(o.pump(&src(1..=5), Mono(0)).is_empty());
        assert!(!o.has_ready());
        o
    }

    /// The state's outbox once the `DeliveryAck` applied: nothing retained.
    fn applied() -> Src {
        Src(Vec::new())
    }

    #[test]
    fn quiet_drained_stream_is_forgotten_and_does_not_resend() {
        let mut o = drained();
        assert!(o.tick(Mono(0).plus_ms(STREAM_QUIET_MS - 1), &applied()).is_empty());
        assert_eq!(o.streams.len(), 1, "not quiet long enough");
        o.tick(Mono(0).plus_ms(STREAM_QUIET_MS), &applied());
        assert!(o.streams.is_empty() && o.checks.len() == 0, "forgotten");
        // Nothing comes back: no resend, no frame, no ack command.
        assert!(o.tick(Mono(0).plus_ms(10 * STREAM_QUIET_MS), &src(1..=5)).is_empty());
        assert!(o.pump(&src(1..=5), Mono(0).plus_ms(10 * STREAM_QUIET_MS)).is_empty());
        assert!(o.on_ack::<Command>(SK, 0, 0, StreamSeq(5), vec![], vec![]).is_none());
    }

    #[test]
    fn stream_is_kept_until_its_delivery_ack_applied() {
        let mut o = drained();
        let quiet = Mono(0).plus_ms(STREAM_QUIET_MS);
        // The state still holds 1..=5: the DeliveryAck has not applied.
        o.tick(quiet, &src(1..=5));
        assert_eq!(o.streams.len(), 1);
        assert_eq!(seqs(&o.pump(&src(1..=5), quiet)), vec![1, 2, 3, 4, 5], "sent again");
        o.on_ack::<Command>(SK, 0, 0, StreamSeq(5), vec![], vec![]);
        assert!(o.pump(&applied(), quiet).is_empty());
        assert!(o.tick(quiet.plus_ms(STREAM_QUIET_MS - 1), &applied()).is_empty());
        assert_eq!(o.streams.len(), 1, "looked at again a quiet period later");
        o.tick(quiet.plus_ms(STREAM_QUIET_MS), &applied());
        assert!(o.streams.is_empty());
    }

    /// Raft drops proposals during a leadership transfer and when its
    /// pipeline is full: the bounced entries of a dropped `DeliveryAck`
    /// waited for the next entry of the stream or the next leader.
    #[test]
    fn a_stream_the_state_still_holds_is_sent_again() {
        let mut o = drained();
        let quiet = Mono(0).plus_ms(STREAM_QUIET_MS);
        assert!(o.tick(quiet, &src(1..=5)).is_empty(), "no timeout: the target stays");
        assert_eq!(seqs(&o.pump(&src(1..=5), quiet)), vec![1, 2, 3, 4, 5]);
        assert!(o.on_ack::<Command>(SK, 0, 0, StreamSeq(5), vec![credit(2)], vec![]).is_some(), "recorded this time");
    }

    /// An acknowledgement cut at its size limit leaves the stream in flight.
    /// If raft drops its `DeliveryAck`, the destination cuts at the same
    /// mark again, since the source still names the old one: the resend must
    /// lead to a new proposal, and a mark that is recorded to no more than one.
    #[test]
    fn a_dropped_delivery_ack_of_a_cut_acknowledgement_is_proposed_again() {
        let mut o = Outbox::new();
        o.track(SK);
        o.pump(&src(1..=9), Mono(0));
        let cut = |o: &mut Outbox<KvItem>| o.on_ack::<Command>(SK, 0, 0, StreamSeq(4), vec![credit(2)], vec![]);
        assert!(cut(&mut o).is_some(), "raft drops this one");
        assert!(cut(&mut o).is_none(), "once per try");
        for i in 1..=2 {
            let at = Mono(0).plus_ms(i * RESEND_AFTER_MS);
            assert_eq!(o.tick(at, &src(1..=9)).len(), 1, "timed out");
            assert_eq!(seqs(&o.pump(&src(1..=9), at)), vec![5, 6, 7, 8, 9]);
            assert!(cut(&mut o).is_some(), "proposed again after resend {i}");
            assert!(cut(&mut o).is_none(), "once per try");
        }
    }

    /// A `Resume` alone records nothing: the ack before it may be lost
    /// (periodic sync holds it until it is durable, and a new leader has none).
    #[test]
    fn a_stream_resumed_past_what_is_recorded_is_sent_again() {
        let mut o = Outbox::new();
        o.track(SK);
        o.pump(&src(1..=5), Mono(0));
        o.on_resume(SK, StreamSeq(5));
        assert!(o.pump(&src(1..=5), Mono(0)).is_empty(), "nothing is left to send");
        let quiet = Mono(0).plus_ms(STREAM_QUIET_MS);
        o.tick(quiet, &src(1..=5));
        assert_eq!(seqs(&o.pump(&src(1..=5), quiet)), vec![1, 2, 3, 4, 5]);
    }

    #[test]
    fn forgotten_stream_is_used_again() {
        let mut o = drained();
        o.tick(Mono(0).plus_ms(STREAM_QUIET_MS), &applied());
        assert!(o.streams.is_empty());
        // New entries: tracked again, sent from the first retained one.
        o.track(SK);
        let at = Mono(0).plus_ms(2 * STREAM_QUIET_MS);
        let frames = o.pump(&src(6..=7), at);
        let seqs: Vec<u64> = frames.iter().flat_map(|(_, e)| e.iter().map(|x| x.seq.0)).collect();
        assert_eq!(seqs, vec![6, 7]);
        assert!(o.on_ack::<Command>(SK, 0, 0, StreamSeq(7), vec![], vec![]).is_some());
    }

    /// Memory follows the streams used lately, not every pair ever used.
    #[test]
    fn streams_stay_bounded_across_many_vshard_pairs() {
        let mut o = Outbox::new();
        let mut now = Mono(0);
        for round in 0..5u16 {
            for i in 0..2_000u16 {
                let key = StreamKey { src_group: GroupId(u64::from(i)), dst_group: GroupId(u64::from(round) * 2_000 + u64::from(i)), ..SK };
                o.track(key);
            }
            while o.has_ready() {
                o.pump(&src(1..=1), now);
            }
            let keys: Vec<StreamKey> = o.streams.keys().copied().collect();
            for key in keys {
                o.on_ack::<Command>(key, 0, 0, StreamSeq(1), vec![], vec![]);
            }
            while o.has_ready() {
                o.pump(&src(1..=1), now);
            }
            now = now.plus_ms(STREAM_QUIET_MS);
            o.tick(now, &applied());
            assert!(o.streams.is_empty(), "round {}: {} streams left", round, o.streams.len());
            assert_eq!(o.checks.len(), 0);
        }
    }

    /// Marked ready many times, a stream is queued and pumped once.
    #[test]
    fn a_stream_is_queued_once() {
        let mut o = Outbox::new();
        o.track(SK);
        o.track(SK);
        o.on_resume(SK, StreamSeq(0));
        assert_eq!(o.ready.len(), 1);
        assert_eq!(o.pump(&src(1..=3), Mono(0)).len(), 1);
        assert!(!o.has_ready() && !o.streams[&SK].ready);
    }

    /// More streams with more to send than one pump takes: those left over
    /// come first next time, and a stream with more to send goes behind.
    #[test]
    fn pump_goes_round_the_ready_streams() {
        let mut o = Outbox::new();
        let keys: Vec<StreamKey> = (0..=PUMP_STREAMS_MAX as u64).map(|v| StreamKey { src_group: GroupId(v), ..SK }).collect();
        keys.iter().for_each(|k| _ = o.track(*k));
        let all = src(1..=1_000);
        let first: Vec<StreamKey> = o.pump(&all, Mono(0)).into_iter().map(|(k, _)| k).collect();
        assert_eq!(first, keys[..PUMP_STREAMS_MAX].to_vec(), "each once");
        let next: Vec<StreamKey> = o.pump(&all, Mono(0)).into_iter().map(|(k, _)| k).collect();
        assert_eq!(next[0], keys[PUMP_STREAMS_MAX]);
        assert_eq!(&next[1..], &keys[..PUMP_STREAMS_MAX - 1]);
    }

    /// A check that must come earlier adds an entry; the later one left
    /// behind is stale and visits nothing.
    #[test]
    fn a_stale_check_is_skipped() {
        let mut o = Outbox::new();
        o.track(SK);
        o.pump(&src(1..=5), Mono(0));
        let resend = Mono(0).plus_ms(RESEND_AFTER_MS);
        assert_eq!(o.streams[&SK].check_at, Some(resend));
        // Acked: the check at the resend time stands (no new entry) ...
        assert!(o.on_ack::<Command>(SK, 0, 0, StreamSeq(5), vec![], vec![]).is_some());
        assert_eq!((o.streams[&SK].check_at, o.checks.len()), (Some(resend), 1));
        // ... and moves to the quiet time when it is looked at.
        assert!(o.tick(resend, &src(1..=5)).is_empty());
        let quiet = Mono(0).plus_ms(STREAM_QUIET_MS);
        assert_eq!(o.streams[&SK].check_at, Some(quiet));
        // New entries in flight: an earlier check; the quiet one is stale.
        let at = Mono(0).plus_ms(2_000);
        o.pump(&src(6..=7), at);
        assert_eq!((o.streams[&SK].check_at, o.checks.len()), (Some(at.plus_ms(RESEND_AFTER_MS)), 2));
        assert_eq!(o.tick(at.plus_ms(RESEND_AFTER_MS), &src(6..=7)).len(), 1, "timed out once");
        // The stale entry's time comes: nothing happens, the stream stays.
        assert!(o.tick(quiet, &src(6..=7)).is_empty());
        assert_eq!(o.streams[&SK].check_at, Some(at.plus_ms(STREAM_QUIET_MS)));
        assert_eq!(o.checks.len(), 1);
    }

    #[test]
    fn a_stream_is_looked_at_once_per_tick() {
        let mut o = Outbox::new();
        o.track(SK);
        o.pump(&src(1..=5), Mono(0));
        let quiet = Mono(0).plus_ms(STREAM_QUIET_MS);
        // A late tick takes the live check (the resend time) and an entry at
        // the quiet time, which the timeout makes the stream's next check.
        o.checks.insert(quiet, SK);
        let late = Mono(0).plus_ms(2 * STREAM_QUIET_MS);
        assert_eq!(o.tick(late, &src(1..=5)).len(), 1, "timed out once");
        assert_eq!(o.streams[&SK].check_at, Some(quiet), "not looked at again in the same tick");
    }

    #[test]
    fn new_entries_track_each_run_of_a_stream_once() {
        let mut o = Outbox::<KvItem>::new();
        let other = StreamKey { dst_group: GroupId(3), ..SK };
        o.track_new(&[(SK, StreamSeq(1)), (SK, StreamSeq(2)), (other, StreamSeq(1)), (SK, StreamSeq(3))], 1, no_mark);
        assert_eq!(o.streams.len(), 2);
        assert_eq!(o.ready.iter().copied().collect::<Vec<_>>(), vec![SK, other]);
    }

    #[test]
    fn checks_hand_out_entries_when_due() {
        let k = |v: u16| StreamKey { src_group: GroupId(u64::from(v)), ..SK };
        let mut c = Checks::new();
        let round = Mono(SLOT_NS * SLOTS);
        c.insert(Mono(5), k(1));
        c.insert(round.plus_ms(1), k(2));
        c.insert(Mono(SLOT_NS + 1), k(3));
        let due = |c: &mut Checks, now: Mono| {
            let mut out = Vec::new();
            c.due(now, &mut out);
            let mut v: Vec<u16> = out.into_iter().map(|(_, s)| s.src_group.0 as u16).collect();
            v.sort_unstable();
            v
        };
        assert_eq!(due(&mut c, Mono(4)), Vec::<u16>::new());
        assert_eq!(due(&mut c, Mono(5)), vec![1]);
        assert_eq!(due(&mut c, Mono(SLOT_NS + 1)), vec![3]);
        // A round later, same slot: not before its time.
        assert_eq!(due(&mut c, round), Vec::<u16>::new());
        // A time already swept: handed out at the next call.
        c.insert(Mono(0), k(4));
        assert_eq!(due(&mut c, round.plus_ms(1)), vec![2, 4]);
        // A jump of several rounds sweeps every slot once.
        c.insert(Mono(round.0 * 2 + 7 * SLOT_NS), k(5));
        c.insert(Mono(round.0 * 2 + 200 * SLOT_NS), k(6));
        assert_eq!(due(&mut c, Mono(round.0 * 9)).len(), 2);
        assert_eq!(c.len(), 0);
    }

    /// A paused stream comes back once its pause ends, and not before.
    #[test]
    fn pause_ends_at_its_time() {
        let mut o = Outbox::new();
        o.track(SK);
        let all = src(1..=3);
        o.pump(&all, Mono(0));
        o.on_not_here(SK, Mono(0));
        assert!(o.pump(&all, Mono(1)).is_empty(), "paused");
        o.tick(Mono(1), &all);
        assert!(!o.has_ready());
        o.tick(Mono(0).plus_ms(NOT_HERE_PAUSE_MS), &all);
        assert!(o.has_ready());
        assert_eq!(o.pump(&all, Mono(0).plus_ms(NOT_HERE_PAUSE_MS)).len(), 1);
    }

    /// The leader's glue (`Leader::pump`, `on_peer` NotHere, `tick`) for
    /// streams that share one destination group.
    fn send_all(o: &mut Outbox<KvItem>, r: &crate::routing::Routing, now: Mono, all: &Src) -> Vec<Option<NodeId>> {
        let mut targets = Vec::new();
        for (stream, _) in o.pump(all, now) {
            let to = r.target(stream.dst_group);
            o.sent_to(stream, to);
            targets.push(to);
        }
        targets
    }

    #[test]
    fn streams_refused_together_move_to_the_next_member() {
        use plinth_core::MapEpoch;
        let g = SK.dst_group;
        let mut r = crate::routing::Routing::new(DcId(2), crate::learned::Caps::of(1024));
        r.set_map(DcId(2), MapEpoch(1), &[(VShardId(2), g, MapEpoch(1))]).expect("valid map");
        r.set_members(g, vec![NodeId(6), NodeId(7), NodeId(8)]);
        let streams: Vec<StreamKey> = (1..=3).map(|v| StreamKey { src_group: GroupId(v), ..SK }).collect();
        let all = src(1..=5);

        // Refusals: all three go to node 6, a follower, which says NotHere.
        let mut o = Outbox::new();
        streams.iter().for_each(|s| _ = o.track(*s));
        assert_eq!(send_all(&mut o, &r, Mono(0), &all), vec![Some(NodeId(6)); 3]);
        for s in &streams {
            o.on_not_here(*s, Mono(0));
            r.rotate_from(g, NodeId(6));
        }
        o.tick(Mono(60_000_000), &all);
        assert_eq!(send_all(&mut o, &r, Mono(60_000_000), &all), vec![Some(NodeId(7)); 3], "not back to node 6");

        // Timeouts: node 7 does not answer; the three streams time out at once.
        let t = Mono(60_000_000 + RESEND_AFTER_MS * 1_000_000);
        for (s, to) in o.tick(t, &all) {
            assert_eq!(to, Some(NodeId(7)));
            r.rotate_from(g, to.expect("sent with a route"));
            assert!(streams.contains(&s));
        }
        assert_eq!(send_all(&mut o, &r, t, &all), vec![Some(NodeId(8)); 3], "not back to node 7");
    }

    #[test]
    fn paused_waits_then_resends_from_the_mark() {
        let mut o = Outbox::new();
        o.track(SK);
        let all = src(1..=5);
        o.pump(&all, Mono(0));
        o.on_ack::<Command>(SK, 0, 0, StreamSeq(2), vec![], vec![]);
        o.on_paused(SK, LOAD_PAUSE_MS, Mono(0));
        assert!(o.pump(&all, Mono(1)).is_empty(), "paused");
        o.tick(Mono(1), &all);
        assert!(!o.has_ready());
        let end = Mono(0).plus_ms(u64::from(LOAD_PAUSE_MS));
        let timed_out = o.tick(end, &all);
        assert!(timed_out.is_empty(), "a pause is no timeout: the target stays");
        let frames = o.pump(&all, end);
        assert_eq!(frames[0].1[0].seq, StreamSeq(3));
        assert!(o.describe(SK).contains("paused 1"));
    }

    #[test]
    fn an_ack_carries_the_bounced_entries_once() {
        let mut o = Outbox::new();
        o.track(SK);
        let all = src(1..=5);
        o.pump(&all, Mono(0));
        let cmd = o.on_ack::<Command>(SK, 0, 0, StreamSeq(3), vec![credit(2)], vec![]).expect("progress");
        let KvCmd::Ack(a) = cmd else { panic!("a DeliveryAck") };
        assert_eq!((a.applied, a.bounced.len()), (StreamSeq(3), 1));
        // The same ack again (lost answer, resend): nothing new to record.
        assert!(o.on_ack::<Command>(SK, 0, 0, StreamSeq(3), vec![credit(2)], vec![]).is_none());
    }

    #[test]
    fn not_here_pauses_then_resends() {
        let mut o = Outbox::new();
        o.track(SK);
        let all = src(1..=5);
        o.pump(&all, Mono(0));
        o.on_not_here(SK, Mono(0));
        o.track(SK);
        assert!(o.pump(&all, Mono(10_000_000)).is_empty(), "paused");
        o.tick(Mono(60_000_000), &all);
        let frames = o.pump(&all, Mono(60_000_000));
        assert_eq!(frames[0].1[0].seq, StreamSeq(1));
    }

    /// A destination that refuses for long (a 1-voter engine fenced until
    /// its groups are restored, a group without a quorum) is asked with a
    /// frame without entries, not with the whole window; the first try after a
    /// refusal is a full one (the next member usually leads), and so is
    /// everything after an answer.
    #[test]
    fn a_stream_refused_twice_in_a_row_asks_first() {
        let all = src(1..=1_000);
        let mut o = Outbox::new();
        o.track(SK);
        // The entries of one try: every frame there is room for.
        let sent = |o: &mut Outbox<KvItem>, now: Mono| {
            let mut frames = Vec::new();
            while o.has_ready() {
                frames.extend(o.pump(&all, now));
            }
            frames.iter().map(|(_, e)| e.len()).collect::<Vec<_>>()
        };
        let mut tries = Vec::new();
        let mut now = Mono(0);
        // 10 s of the default tick, each frame refused 1 ms after it went.
        for _ in 0..400 {
            o.tick(now, &all);
            let frames = sent(&mut o, now);
            for _ in &frames {
                o.on_not_here(SK, now.plus_ms(1));
            }
            tries.extend((!frames.is_empty()).then(|| frames.iter().sum::<usize>()));
            now = now.plus_ms(25);
        }
        let entries: usize = tries.iter().sum();
        assert!(tries.len() > 100 && tries[..2] == [256, 256] && tries[2..].iter().all(|n| *n == 0), "{} tries, {entries} entries", tries.len());
        // Each other answer opens the window again.
        let after = |answer: &dyn Fn(&mut Outbox<KvItem>)| {
            let mut o = Outbox::new();
            o.track(SK);
            for _ in 0..3 {
                sent(&mut o, Mono(0));
                o.on_not_here(SK, Mono(0));
                o.tick(Mono(0).plus_ms(NOT_HERE_PAUSE_MS), &all);
            }
            assert_eq!(sent(&mut o, Mono(0).plus_ms(NOT_HERE_PAUSE_MS)), [0]);
            answer(&mut o);
            let later = Mono(0).plus_ms(500);
            o.tick(later, &all);
            sent(&mut o, later).iter().sum::<usize>()
        };
        assert_eq!(after(&|o| assert!(o.on_ack::<Command>(SK, 0, 0, StreamSeq(1), vec![], vec![]).is_some())), 256);
        assert_eq!(after(&|o| o.on_paused(SK, LOAD_PAUSE_MS, Mono(0))), 256);
        assert_eq!(after(&|o| o.on_resume(SK, StreamSeq(0))), 256);
    }

    /// What a stream sends from `from` on for `ms`, ticked and pumped every
    /// 25 ms and never answered: (when, entries) of every frame, and how many
    /// disk reads it took.
    fn unanswered(o: &mut Outbox<KvItem>, all: &impl OutboxSource<Item = KvItem>, from: u64, ms: u64) -> (Vec<(u64, usize)>, usize) {
        let (mut frames, mut reads) = (Vec::new(), 0);
        for at in (from..from + ms).step_by(25) {
            let now = Mono(0).plus_ms(at);
            o.tick(now, all);
            while o.has_ready() {
                frames.extend(o.pump(all, now).iter().map(|(_, e)| (at, e.len())));
                for (stream, seq, _) in o.take_reads() {
                    reads += 1;
                    frames.extend(o.on_spill_read(stream, seq, Some(b"rec"), all, now).map(|e| (at, e.len())));
                }
            }
        }
        (frames, reads)
    }

    /// A destination that is silent (its DC is away) got the whole window
    /// again every second, read from disk if it was spilled: with many streams
    /// an engine did little else. It is asked every second instead, and gets
    /// all at once when it answers.
    #[test]
    fn a_silent_destination_is_asked_every_second_without_entries() {
        let all = src(1..=1_000);
        let mut o = Outbox::new();
        o.track(SK);
        let (frames, _) = unanswered(&mut o, &all, 0, 60_000);
        assert_eq!(frames.iter().map(|(_, n)| n).sum::<usize>(), 2 * 256, "two tries with entries");
        let asked: Vec<u64> = frames.iter().filter(|(_, n)| *n == 0).map(|(at, _)| *at).collect();
        assert!(asked.len() >= 50 && asked.windows(2).all(|w| w[1] - w[0] <= RESEND_AFTER_MS + 100), "{asked:?}");
        // New entries change nothing while it is asked.
        o.track(SK);
        assert!(o.pump(&all, Mono(0).plus_ms(60_000)).is_empty());
        // It takes them again: the first answer opens the whole window.
        assert!(o.on_ack::<Command>(SK, 0, 0, StreamSeq(0), vec![], vec![]).is_none());
        let (frames, _) = unanswered(&mut o, &all, 60_000, 25);
        assert_eq!(frames, [(60_000, 64); 4]);
        // Once its entries are gone from the state nothing asks any more.
        let gone = Src(vec![]);
        let (frames, _) = unanswered(&mut o, &gone, 60_025, 20_000);
        assert_eq!((frames, o.streams.len()), (vec![], 0));
    }

    #[test]
    fn a_silent_destination_costs_no_disk_reads() {
        let all = Spilled { disk: 200, last: 200 };
        let mut o = Outbox::new();
        o.track(SK);
        let (frames, reads) = unanswered(&mut o, &all, 0, 60_000);
        assert!(frames.len() > 50 && reads == 2, "{reads} reads");
        // The answer: read once, and sent whole.
        o.on_ack::<Command>(SK, 0, 0, StreamSeq(0), vec![], vec![]);
        let (frames, reads) = unanswered(&mut o, &all, 60_000, 25);
        assert_eq!((frames.iter().map(|(_, n)| n).sum::<usize>(), reads), (200, 1));
    }

    /// Without a route the frames go nowhere: a route found asks at once.
    #[test]
    fn a_route_found_asks_a_destination_that_was_away() {
        let all = src(1..=1_000);
        let mut o = Outbox::new();
        o.track(SK);
        unanswered(&mut o, &all, 0, 10_000);
        assert!(!o.has_ready() && o.route_found(SK.dst_dc));
        assert_eq!(o.pump(&all, Mono(0).plus_ms(10_000)), [(SK, vec![])]);
    }

    /// A read of a spilled record that comes back once the stream only asks
    /// still sends what it holds.
    #[test]
    fn a_late_spill_read_is_sent_to_a_destination_that_refuses() {
        let all = Spilled { disk: 200, last: 200 };
        let mut o = Outbox::new();
        o.track(SK);
        for _ in 0..2 {
            o.pump(&all, Mono(0));
            o.streams.get_mut(&SK).expect("tracked").refused += 1;
        }
        assert_eq!(o.take_reads().len(), 1);
        assert!(o.pump(&all, Mono(0)).is_empty());
        assert_eq!(o.on_spill_read(SK, StreamSeq(1), Some(b"rec"), &all, Mono(0)).expect("a frame").len(), 64);
        assert!(o.pump(&all, Mono(0)).is_empty(), "one try at a time");
        o.on_ack::<Command>(SK, 0, 0, StreamSeq(64), vec![], vec![]);
        assert_eq!(seqs(&o.pump(&all, Mono(0))), (65..=128).collect::<Vec<_>>());
    }

    #[test]
    fn resume_goes_back() {
        let mut o = Outbox::new();
        o.track(SK);
        let all = src(1..=9);
        o.pump(&all, Mono(0));
        o.on_ack::<Command>(SK, 0, 0, StreamSeq(9), vec![], vec![]);
        o.on_resume(SK, StreamSeq(4));
        let frames = o.pump(&all, Mono(0));
        assert_eq!(frames[0].1[0].seq, StreamSeq(5));
    }

    /// An ack of another epoch than the source's is ignored: neither its
    /// window nor a `DeliveryAck` moves.
    #[test]
    fn an_ack_of_another_epoch_changes_nothing() {
        let mut o = Outbox::new();
        o.track(SK);
        let all = src(1..=9);
        o.pump(&all, Mono(0));
        assert!(o.on_ack::<Command>(SK, 2, 3, StreamSeq(9), vec![], vec![]).is_none());
        assert_eq!((o.streams[&SK].acked, o.streams[&SK].recorded), (0, 0));
        let cmd = o.on_ack::<Command>(SK, 3, 3, StreamSeq(4), vec![], vec![]).expect("progress");
        assert_eq!(cmd, KvCmd::Ack(DeliveryAck { stream: SK, applied: StreamSeq(4), epoch: 3, bounced: vec![], moved: vec![] }));
    }

    // ----- destination side ---------------------------------------------

    /// A fake destination: applied mark plus a scripted judgement.
    struct Dst {
        applied: RefCell<u64>,
        epoch: RefCell<SourceEpoch>,
        script: RefCell<Vec<Prep<Dst>>>,
    }
    impl Dst {
        fn new(applied: u64) -> Self {
            Self { applied: RefCell::new(applied), epoch: RefCell::new(0), script: RefCell::new(Vec::new()) }
        }
    }
    impl DeliveryTarget for Dst {
        type Cont = u32;
        type Item = KvItem;
        type Cmd = Command;
        fn applied(&self, _: StreamKey) -> StreamSeq {
            StreamSeq(*self.applied.borrow())
        }
        fn epoch(&self, _: StreamKey) -> SourceEpoch {
            *self.epoch.borrow()
        }
        fn deliver_cmd(stream: StreamKey, entry: DeliveryEntry, acked: StreamSeq, run: &mut Option<Command>) -> Result<(), DeliveryEntry> {
            Kv::deliver_cmd(stream, entry, acked, run)
        }
        fn prepare(&self, stream: StreamKey, e: DeliveryEntry) -> Prep<Dst> {
            let mut s = self.script.borrow_mut();
            if s.is_empty() {
                Prep::Command(KvCmd::Deliver { stream, seq: e.seq, key: e.key, item: e.item, unblocks: e.unblocks, acked: StreamSeq(0), unresolved: false, back: None })
            } else {
                s.remove(0)
            }
        }
    }

    /// The proposals' waiter sequences.
    fn proposed(acts: &[InAction<Dst>]) -> Vec<u64> {
        acts.iter()
            .filter_map(|a| match a {
                InAction::Propose { seq, .. } => Some(seq.0),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn duplicates_are_acked() {
        let mut i = Inbound::new();
        let d = Dst::new(5);
        let mut acts = Vec::new();
        i.on_deliveries(SK, StreamSeq(0), 0, &[], (3..=5).map(credit).collect(), Vec::new(), NodeId(7), &d, &mut acts);
        assert!(proposed(&acts).is_empty());
        assert!(matches!(acts[0], InAction::Ack { applied: StreamSeq(5), to: NodeId(7), .. }));
    }

    /// A frame without entries asks whether the destination takes some now: it
    /// answers with its mark if it does. While entries wait there it does not:
    /// their own acknowledgement is the answer.
    #[test]
    fn a_frame_without_entries_is_answered_once_entries_are_taken() {
        let ask = |i: &mut Inbound<KvItem>, d: &Dst| {
            let mut acts = Vec::new();
            i.on_deliveries(SK, StreamSeq(0), 0, &[], vec![], vec![], NodeId(4), d, &mut acts);
            acts
        };
        let d = Dst::new(3);
        let mut i = Inbound::new();
        i.set_hold(true);
        assert!(ask(&mut i, &d).is_empty(), "nothing is taken under load");
        i.set_hold(false);
        assert!(matches!(ask(&mut i, &d)[..], [InAction::Ack { to: NodeId(4), applied: StreamSeq(3), .. }]));
        let mut acts = Vec::new();
        i.on_deliveries(SK, StreamSeq(0), 0, &[], vec![credit(4)], vec![], NodeId(1), &d, &mut acts);
        assert_eq!(proposed(&acts), [4]);
        assert!(ask(&mut i, &d).is_empty(), "entry 4 is proposed");
        *d.applied.borrow_mut() = 4;
        acts.clear();
        i.on_applied(SK, StreamSeq(4), &d, &mut acts);
        assert!(matches!(acts[..], [InAction::Ack { to: NodeId(4), applied: StreamSeq(4), .. }]), "the one that asked last hears it");
    }

    #[test]
    fn gap_asks_for_resume() {
        let mut i = Inbound::new();
        let d = Dst::new(2);
        let mut acts = Vec::new();
        i.on_deliveries(SK, StreamSeq(0), 0, &[], vec![credit(5)], Vec::new(), NodeId(7), &d, &mut acts);
        assert!(matches!(acts[0], InAction::Resume { applied: StreamSeq(2), .. }));
    }

    #[test]
    fn state_gap_clears_and_resumes() {
        let mut i = Inbound::new();
        let d = Dst::new(0);
        d.script.borrow_mut().push(Prep::Gap);
        let mut acts = Vec::new();
        i.on_deliveries(SK, StreamSeq(0), 0, &[], vec![credit(1), credit(2)], Vec::new(), NodeId(7), &d, &mut acts);
        assert!(proposed(&acts).is_empty());
        assert!(matches!(acts[0], InAction::Resume { applied: StreamSeq(0), .. }));
    }

    #[test]
    fn not_here_answers_not_here() {
        let mut i = Inbound::new();
        let d = Dst::new(0);
        d.script.borrow_mut().push(Prep::NotHere);
        let mut acts = Vec::new();
        i.on_deliveries(SK, StreamSeq(0), 0, &[], vec![credit(1)], Vec::new(), NodeId(7), &d, &mut acts);
        assert!(matches!(acts[0], InAction::NotHere { to: NodeId(7), .. }));
    }

    #[test]
    fn later_pauses_the_stream_and_drops_the_queue() {
        let mut i = Inbound::new();
        let d = Dst::new(0);
        d.script.borrow_mut().push(Prep::Later);
        let mut acts = Vec::new();
        i.on_deliveries(SK, StreamSeq(0), 0, &[], vec![refund(1), credit(2)], Vec::new(), NodeId(7), &d, &mut acts);
        assert!(matches!(acts[..], [InAction::Paused { to: NodeId(7), ms: LATER_PAUSE_MS, .. }]));
        assert!(i.get(SK).is_some_and(|s| s.queue.is_empty()));
    }

    #[test]
    fn failed_read_resets_stream() {
        let mut i = Inbound::new();
        let d = Dst::new(0);
        d.script.borrow_mut().push(Prep::NeedRead(vec![], 1));
        let mut acts = Vec::new();
        i.on_deliveries(SK, StreamSeq(0), 0, &[], vec![refund(1)], Vec::new(), NodeId(7), &d, &mut acts);
        assert_eq!(i.read_failed(SK, StreamSeq(0)), Some(NodeId(7)));
    }

    /// Rebase actions of `acts`: (epoch, base).
    fn rebases(acts: &[InAction<Dst>]) -> Vec<(SourceEpoch, Option<u64>)> {
        acts.iter()
            .filter_map(|a| match a {
                InAction::Rebase { epoch, base, .. } => Some((*epoch, base.map(|b| b.0))),
                _ => None,
            })
            .collect()
    }

    /// A frame of a newer source epoch is dropped and the stream rebases
    /// first, to the base of the first epoch after its own; frames wait
    /// (old ones are dropped) until the rebase settles, then the source is
    /// asked to resume from the mark. A dropped rebase is proposed again by
    /// the next frame.
    #[test]
    fn a_newer_epoch_rebases_first_and_frames_wait_for_it() {
        let mut i = Inbound::new();
        let d = Dst::new(5);
        *d.epoch.borrow_mut() = 2;
        let mut acts = Vec::new();
        let bases = [(2, StreamSeq(9)), (4, StreamSeq(3)), (6, StreamSeq(4))];
        i.on_deliveries(SK, StreamSeq(0), 6, &bases, vec![credit(4)], Vec::new(), NodeId(8), &d, &mut acts);
        assert_eq!((rebases(&acts), proposed(&acts)), (vec![(6, Some(3))], vec![]), "the first base after epoch 2");
        // While it is in flight: the same epoch waits, an older one is stale.
        acts.clear();
        i.on_deliveries(SK, StreamSeq(0), 6, &bases, vec![credit(4)], Vec::new(), NodeId(8), &d, &mut acts);
        i.on_deliveries(SK, StreamSeq(0), 2, &[], vec![credit(6)], Vec::new(), NodeId(7), &d, &mut acts);
        assert!(acts.is_empty());
        assert_eq!(i.source(SK), Some(NodeId(8)), "a stale frame does not move the source");
        // Kept while the rebase is in flight.
        i.forget_idle();
        assert_eq!(i.source(SK), Some(NodeId(8)));
        // Dropped (the epoch did not change): nothing; the next frame asks again.
        assert_eq!(i.rebased(SK, 2, StreamSeq(5)), None);
        i.on_deliveries(SK, StreamSeq(0), 6, &bases[..1], vec![credit(4)], Vec::new(), NodeId(8), &d, &mut acts);
        assert_eq!(rebases(&acts), vec![(6, None)], "no base after epoch 2: none");
        // Applied: resume from the (lowered) mark; the queue starts there.
        *d.epoch.borrow_mut() = 6;
        *d.applied.borrow_mut() = 3;
        assert_eq!(i.rebased(SK, 6, StreamSeq(3)), Some(NodeId(8)));
        assert_eq!(i.rebased(SK, 6, StreamSeq(3)), None, "settled once");
        acts.clear();
        i.on_deliveries(SK, StreamSeq(0), 6, &[], vec![credit(4), credit(5)], Vec::new(), NodeId(8), &d, &mut acts);
        assert_eq!(proposed(&acts), vec![4], "renumbered entries from the mark");
        // A stream not known: nothing to settle.
        assert_eq!(i.rebased(StreamKey { src_group: GroupId(42), ..SK }, 6, StreamSeq(0)), None);
    }

    #[test]
    fn settling_older_rebase_keeps_newer_rebase_active() {
        let mut i = Inbound::new();
        let d = Dst::new(5);
        *d.epoch.borrow_mut() = 1;
        let mut acts = Vec::new();
        // Epoch 2 starts rebasing.
        i.on_deliveries(SK, StreamSeq(0), 2, &[(2, StreamSeq(5))], vec![credit(6)], Vec::new(), NodeId(7), &d, &mut acts);
        assert_eq!(rebases(&acts), vec![(2, Some(5))]);
        // Before epoch 2's rebase settles, epoch 3 starts rebasing too.
        acts.clear();
        i.on_deliveries(SK, StreamSeq(0), 3, &[(2, StreamSeq(5)), (3, StreamSeq(5))], vec![credit(6)], Vec::new(), NodeId(8), &d, &mut acts);
        assert_eq!(rebases(&acts), vec![(3, Some(5))]);
        // Epoch 2's rebase applies and settles first while epoch 3's is still in flight.
        *d.epoch.borrow_mut() = 2;
        assert_eq!(i.rebased(SK, 2, StreamSeq(5)), None);
        // A delayed epoch-2 frame arriving before epoch 3 settles must still be rejected as stale.
        acts.clear();
        i.on_deliveries(SK, StreamSeq(0), 2, &[], vec![credit(6)], Vec::new(), NodeId(7), &d, &mut acts);
        assert!(acts.is_empty(), "stale epoch-2 frame must be rejected while epoch-3 rebase is in flight: {:?}", proposed(&acts));
        // Epoch 3's rebase applies and settles: must acknowledge and resume for epoch 3.
        *d.epoch.borrow_mut() = 3;
        assert_eq!(i.rebased(SK, 3, StreamSeq(5)), Some(NodeId(8)));
        assert_eq!(i.rebased(SK, 3, StreamSeq(5)), None, "settled once");
        // If a newer rebase is dropped synchronously and only the older one applies,
        // the stream must not stay stuck once all in-flight rebases settle.
        acts.clear();
        i.on_deliveries(SK, StreamSeq(0), 4, &[(4, StreamSeq(5))], vec![credit(6)], Vec::new(), NodeId(7), &d, &mut acts);
        assert_eq!(rebases(&acts), vec![(4, Some(5))]);
        acts.clear();
        i.on_deliveries(SK, StreamSeq(0), 5, &[(4, StreamSeq(5)), (5, StreamSeq(5))], vec![credit(6)], Vec::new(), NodeId(8), &d, &mut acts);
        assert_eq!(rebases(&acts), vec![(5, Some(5))]);
        // Epoch 5's rebase dropped synchronously (state still at epoch 3).
        assert_eq!(i.rebased(SK, 3, StreamSeq(5)), None);
        // Epoch 4's rebase applies and settles; no rebases remain in flight.
        *d.epoch.borrow_mut() = 4;
        assert_eq!(i.rebased(SK, 4, StreamSeq(5)), None);
        // A retried epoch-5 frame must now propose Rebase(5) again.
        acts.clear();
        i.on_deliveries(SK, StreamSeq(0), 5, &[(5, StreamSeq(5))], vec![credit(6)], Vec::new(), NodeId(8), &d, &mut acts);
        assert_eq!(rebases(&acts), vec![(5, Some(5))]);
    }

    /// The mark a frame of a newer epoch rebases to: the first base after
    /// the stream's epoch, skipping the acknowledged epoch the source keeps
    /// first if it is not newer; that epoch's mark if it is (the stream
    /// lost the acknowledgement); the source's recorded mark when it kept
    /// none (its destination acknowledged its current epoch).
    #[test]
    fn a_rebase_goes_to_the_first_base_after_the_streams_epoch_or_the_recorded_mark() {
        let kept = [(3, StreamSeq(5)), (4, StreamSeq(8))];
        assert_eq!(rebase_to(&kept, 3, StreamSeq(5)), Some(StreamSeq(8)), "acknowledged here: the next epoch's base");
        assert_eq!(rebase_to(&kept, 2, StreamSeq(5)), Some(StreamSeq(5)), "an acknowledgement this stream lost: its mark");
        assert_eq!(rebase_to(&kept, 4, StreamSeq(5)), None, "nothing after the stream's epoch");
        assert_eq!(rebase_to(&[], 2, StreamSeq(7)), Some(StreamSeq(7)), "none kept: the recorded mark");
        // Through the frame: a stream at epoch 1, its mark 9 in an old
        // numbering, rebases to the recorded mark 6 of epoch 5.
        let mut i = Inbound::new();
        let d = Dst::new(9);
        *d.epoch.borrow_mut() = 1;
        let mut acts = Vec::new();
        i.on_deliveries(SK, StreamSeq(6), 5, &[], vec![credit(7)], Vec::new(), NodeId(8), &d, &mut acts);
        assert_eq!((rebases(&acts), proposed(&acts)), (vec![(5, Some(6))], vec![]));
    }

    /// A settled rebase or raise counts as the ack of its mark (the leader
    /// sends one with the resume): with nothing queued the stream is idle
    /// and is forgotten.
    #[test]
    fn a_settled_rebase_or_raise_acknowledges_its_mark() {
        let mut i = Inbound::new();
        let d = Dst::new(7);
        let mut acts = Vec::new();
        i.on_deliveries(SK, StreamSeq(0), 2, &[(2, StreamSeq(7))], vec![credit(5)], Vec::new(), NodeId(8), &d, &mut acts);
        assert_eq!(rebases(&acts), vec![(2, Some(7))]);
        *d.epoch.borrow_mut() = 2;
        assert_eq!(i.rebased(SK, 2, StreamSeq(7)), Some(NodeId(8)));
        i.forget_idle();
        assert_eq!(i.source(SK), None, "acked at its mark: idle");
        let mut acts = Vec::new();
        i.on_deliveries(SK, StreamSeq(9), 2, &[], vec![credit(10)], Vec::new(), NodeId(8), &d, &mut acts);
        assert!(matches!(acts[..], [InAction::Raise { applied: StreamSeq(9), .. }]));
        *d.applied.borrow_mut() = 9;
        assert_eq!(i.raised(SK, StreamSeq(9)), Some(NodeId(8)));
        i.forget_idle();
        assert_eq!(i.source(SK), None, "acked at its mark: idle");
    }

    /// A source mark above ours (this group lost a window the source
    /// dropped) raises the mark first: frames are dropped until the raise
    /// settles, then the source is asked to resume from it.
    #[test]
    fn a_source_mark_above_ours_raises_ours_first() {
        let mut i = Inbound::new();
        let d = Dst::new(0);
        let mut acts = Vec::new();
        i.on_deliveries(SK, StreamSeq(5), 0, &[], vec![credit(6)], Vec::new(), NodeId(7), &d, &mut acts);
        assert!(matches!(acts[..], [InAction::Raise { applied: StreamSeq(5), .. }]));
        // In flight: frames wait, and the stream is kept.
        acts.clear();
        i.on_deliveries(SK, StreamSeq(5), 0, &[], vec![credit(6)], Vec::new(), NodeId(7), &d, &mut acts);
        i.forget_idle();
        assert!(acts.is_empty() && i.source(SK) == Some(NodeId(7)));
        *d.applied.borrow_mut() = 5;
        assert_eq!(i.raised(SK, StreamSeq(5)), Some(NodeId(7)));
        assert_eq!(i.raised(SK, StreamSeq(5)), None, "settled once");
        i.on_deliveries(SK, StreamSeq(5), 0, &[], vec![credit(6)], Vec::new(), NodeId(7), &d, &mut acts);
        assert_eq!(proposed(&acts), vec![6]);
        // A stream not known: nothing to settle.
        assert_eq!(i.raised(StreamKey { src_group: GroupId(42), ..SK }, StreamSeq(0)), None);
    }

    /// A read in flight when a rebase starts is for an old entry: its
    /// result is dropped, and the stream drains on.
    #[test]
    fn a_read_in_flight_across_a_rebase_is_dropped() {
        let mut i = Inbound::new();
        let d = Dst::new(0);
        d.script.borrow_mut().push(Prep::NeedRead(vec![], 1));
        let mut acts = Vec::new();
        i.on_deliveries(SK, StreamSeq(0), 0, &[], vec![refund(1)], Vec::new(), NodeId(7), &d, &mut acts);
        assert!(matches!(acts[..], [InAction::Read { .. }]));
        i.on_deliveries(SK, StreamSeq(0), 3, &[(3, StreamSeq(0))], vec![credit(1)], Vec::new(), NodeId(7), &d, &mut acts);
        assert_eq!(rebases(&acts), vec![(3, Some(0))]);
        *d.epoch.borrow_mut() = 3;
        assert_eq!(i.rebased(SK, 3, StreamSeq(0)), Some(NodeId(7)));
        acts.clear();
        // The old read comes back: dropped, not proposed.
        let cmd = KvCmd::Deliver { stream: SK, seq: StreamSeq(1), key: key(9), item: KvItem::Refund { amount: 1 }, unblocks: false, acked: StreamSeq(0), unresolved: false, back: None };
        i.resolved(SK, StreamSeq(1), Prep::Command(cmd.clone()), &d, &mut acts);
        assert!(proposed(&acts).is_empty());
        // The stream goes on: a new entry of the epoch is proposed.
        i.on_deliveries(SK, StreamSeq(0), 3, &[], vec![credit(1)], Vec::new(), NodeId(7), &d, &mut acts);
        assert_eq!(proposed(&acts), vec![1]);
        // A read failure clears the mark too.
        d.script.borrow_mut().push(Prep::NeedRead(vec![], 2));
        let mut j = Inbound::new();
        j.on_deliveries(SK, StreamSeq(0), 3, &[], vec![refund(1)], Vec::new(), NodeId(7), &d, &mut acts);
        j.on_deliveries(SK, StreamSeq(0), 5, &[], vec![refund(1)], Vec::new(), NodeId(7), &d, &mut acts);
        assert!(j.read_failed(SK, StreamSeq(0)).is_some());
        *d.epoch.borrow_mut() = 5;
        j.rebased(SK, 5, StreamSeq(0));
        acts.clear();
        j.resolved(SK, StreamSeq(1), Prep::Command(cmd), &d, &mut acts);
        assert_eq!(proposed(&acts), vec![1], "not stale after the failure");
    }

    /// A unit load (`Prep::Load`) in flight when a rebase starts leaves
    /// nothing stale: its entry went with the queue, so a later read of the
    /// new epoch is judged, not dropped.
    #[test]
    fn a_unit_load_across_a_rebase_leaves_no_stale_read() {
        let mut i = Inbound::new();
        let d = Dst::new(0);
        d.script.borrow_mut().push(Prep::Load(plinth_state::store::bkey(key(9)), refund(1)));
        let mut acts = Vec::new();
        i.on_deliveries(SK, StreamSeq(0), 0, &[], vec![refund(1)], Vec::new(), NodeId(7), &d, &mut acts);
        assert!(matches!(acts[..], [InAction::Load { .. }]));
        i.on_deliveries(SK, StreamSeq(0), 3, &[(3, StreamSeq(0))], vec![credit(1)], Vec::new(), NodeId(7), &d, &mut acts);
        assert_eq!(rebases(&acts), vec![(3, Some(0))]);
        *d.epoch.borrow_mut() = 3;
        assert_eq!(i.rebased(SK, 3, StreamSeq(0)), Some(NodeId(7)));
        i.unit_loaded(SK, &d, &mut acts);
        acts.clear();
        // An entry of the new epoch needs a read; its result is proposed.
        d.script.borrow_mut().push(Prep::NeedRead(vec![], 1));
        i.on_deliveries(SK, StreamSeq(0), 3, &[], vec![refund(1)], Vec::new(), NodeId(7), &d, &mut acts);
        assert!(matches!(acts[..], [InAction::Read { .. }]));
        acts.clear();
        let cmd = KvCmd::Deliver { stream: SK, seq: StreamSeq(1), key: key(9), item: KvItem::Refund { amount: 1 }, unblocks: false, acked: StreamSeq(0), unresolved: false, back: None };
        i.resolved(SK, StreamSeq(1), Prep::Command(cmd), &d, &mut acts);
        assert_eq!(proposed(&acts), vec![1], "a read of the new epoch is not stale");
    }

    #[test]
    fn failed_deliver_restarts_from_applied() {
        let mut i = Inbound::new();
        let d = Dst::new(0);
        let mut acts = Vec::new();
        i.on_deliveries(SK, StreamSeq(0), 0, &[], (1..=3).map(credit).collect(), Vec::new(), NodeId(7), &d, &mut acts);
        assert!(!i.settled(SK, StreamSeq(1), StreamSeq(1)));
        assert!(i.settled(SK, StreamSeq(2), StreamSeq(1)));
        // Twice before the tick: one `Resume`, at the tick, not at once.
        assert!(i.settled(SK, StreamSeq(3), StreamSeq(1)));
        let mut acts = Vec::new();
        i.tick_resumes(&d, &mut acts);
        assert!(matches!(acts[..], [InAction::Resume { applied: StreamSeq(0), to: NodeId(7), .. }]));
        acts.clear();
        i.tick_resumes(&d, &mut acts);
        assert!(acts.is_empty());
    }

    #[test]
    fn queue_is_bounded() {
        let mut i = Inbound::new();
        let d = Dst::new(0);
        let mut acts = Vec::new();
        // An edit at 1 blocks everything behind it in the queue.
        d.script.borrow_mut().push(Prep::NeedRead(vec![], 0));
        let entries: Vec<_> = std::iter::once(refund(1)).chain((2..=3_000).map(credit)).collect();
        i.on_deliveries(SK, StreamSeq(0), 0, &[], entries, Vec::new(), NodeId(7), &d, &mut acts);
        assert!(i.get(SK).map_or(0, |s| s.queue.len()) <= INBOUND_QUEUE_MAX);
    }

    /// `n` inbound streams, each with `proposed` unacknowledged (0: idle).
    fn inbound_streams(n: usize, proposed: u64) -> Inbound<KvItem> {
        let mut i = Inbound::new();
        for v in 0..n {
            let key = StreamKey { src_group: GroupId(v as u64), ..SK };
            i.index.insert(key, i.streams.len());
            i.streams.push((
                key,
                InStream {
                    from: NodeId(7),
                    proposed,
                    queue: VecDeque::new(),
                    skips: VecDeque::new(),
                    reading: false,
                    reading_seq: None,
                    acked: 0,
                    src_acked: 0,
                    held: false,
                    resume_due: false,
                    rebasing: 0,
                    rebases_inflight: 0,
                    raising: false,
                    stale_read: false,
                    counts: InCounts::default(),
                },
            ));
        }
        i
    }

    #[test]
    fn forget_idle_scans_a_bounded_slice_and_goes_round() {
        let mut i = inbound_streams(FORGET_SCAN_MAX + 10, 0);
        i.forget_idle();
        assert_eq!(i.streams.len(), 10, "one call looks at FORGET_SCAN_MAX streams");
        i.forget_idle();
        assert!(i.streams.is_empty() && i.index.is_empty(), "the next call goes on from there");
        i.forget_idle();
        assert_eq!(i.sweep, 0);
    }

    #[test]
    fn forget_idle_resumes_where_it_stopped() {
        let n = FORGET_SCAN_MAX + 10;
        let mut i = inbound_streams(n, 1);
        i.forget_idle();
        assert_eq!((i.streams.len(), i.sweep), (n, FORGET_SCAN_MAX), "busy: kept");
        // All idle now: the next call looks at the last ten only, then the
        // round ends.
        i.streams.iter_mut().for_each(|(_, s)| s.acked = 1);
        i.forget_idle();
        assert_eq!((i.streams.len(), i.index.len(), i.sweep), (FORGET_SCAN_MAX, FORGET_SCAN_MAX, 0));
        assert!(i.streams.iter().all(|(k, _)| (k.src_group.0 as usize) < FORGET_SCAN_MAX));
        // Every stream is where the index says, after the moves.
        assert!(i.streams.iter().enumerate().all(|(n, (k, _))| i.index.get(k) == Some(&n)));
        i.forget_idle();
        assert!(i.streams.is_empty() && i.index.is_empty());
    }

    #[test]
    fn a_new_inbound_stream_is_listed_once() {
        let mut i = Inbound::new();
        let d = Dst::new(0);
        let mut acts = Vec::new();
        i.on_deliveries(SK, StreamSeq(0), 0, &[], vec![credit(1)], Vec::new(), NodeId(7), &d, &mut acts);
        i.on_deliveries(SK, StreamSeq(0), 0, &[], vec![credit(2)], Vec::new(), NodeId(7), &d, &mut acts);
        assert_eq!(i.streams.len(), 1);
        // Forgotten, then heard from again: listed again, once.
        i.on_applied(SK, StreamSeq(2), &Dst::new(2), &mut acts);
        i.forget_idle();
        assert!(i.streams.is_empty() && i.index.is_empty());
        i.on_deliveries(SK, StreamSeq(0), 0, &[], vec![credit(3)], Vec::new(), NodeId(7), &Dst::new(2), &mut acts);
        assert_eq!(i.streams.len(), 1);
        assert_eq!(i.index.get(&SK), Some(&0));
    }

    #[test]
    fn describe_lists_inbound_streams_in_stream_order() {
        let i = inbound_streams(50, 0);
        let lines = i.describe(&Dst::new(0));
        let want: Vec<String> = (0..50u64).map(|v| format!("in {:?}:", StreamKey { src_group: GroupId(v), ..SK })).collect();
        assert!(lines.iter().zip(&want).all(|(l, w)| l.starts_with(w.as_str())) && lines.len() == 50);
    }

    #[test]
    fn applied_entries_are_acked_and_idle_streams_forgotten() {
        let mut i = Inbound::new();
        let d = Dst::new(0);
        let mut acts = Vec::new();
        i.on_deliveries(SK, StreamSeq(0), 0, &[], vec![credit(1)], Vec::new(), NodeId(7), &d, &mut acts);
        assert_eq!(i.source(SK), Some(NodeId(7)));
        i.forget_idle();
        assert_eq!(i.source(SK), Some(NodeId(7)), "proposed but not acknowledged: kept");
        // Applied: acknowledged to the source, then idle and forgotten.
        let mut acts = Vec::new();
        i.on_applied(SK, StreamSeq(1), &Dst::new(1), &mut acts);
        assert!(matches!(acts[..], [InAction::Ack { to: NodeId(7), applied: StreamSeq(1), .. }]));
        i.forget_idle();
        assert_eq!(i.source(SK), None, "idle: forgotten");
        // A stream not heard from: nothing to acknowledge.
        i.on_applied(SK, StreamSeq(2), &Dst::new(2), &mut acts);
        assert_eq!(acts.len(), 1);
    }

    /// A batch names a stream again for a later run of it: one
    /// acknowledgement, of the newest mark.
    #[test]
    fn a_stream_named_twice_in_a_batch_is_acknowledged_once() {
        let mut i = Inbound::new();
        let mut acts = Vec::new();
        i.on_deliveries(SK, StreamSeq(0), 0, &[], vec![credit(1), credit(2)], Vec::new(), NodeId(7), &Dst::new(0), &mut acts);
        acts.clear();
        for seq in [1, 2] {
            i.on_applied(SK, StreamSeq(seq), &Dst::new(2), &mut acts);
        }
        assert!(matches!(acts[..], [InAction::Ack { applied: StreamSeq(2), .. }]));
    }

    // ----- merged sends (`Item::merge_key`) ---------------------------------

    fn stamp(seq: u64, k: u64) -> DeliveryEntry {
        DeliveryEntry { seq: StreamSeq(seq), key: key(k), item: KvItem::Stamp { value: seq }, unblocks: false }
    }

    fn frame_seqs(entries: &[DeliveryEntry]) -> Vec<u64> {
        entries.iter().map(|e| e.seq.0).collect()
    }

    /// Of the keyed entries for one key, only the newest stays in the
    /// frame; the older ones come back as skipped sequences, ascending.
    /// Unkeyed entries and other keys are left alone, and the scratch map
    /// is empty after each call.
    #[test]
    fn a_frame_keeps_only_the_newest_keyed_entry_per_key() {
        let mut o: Outbox<KvItem> = Outbox::new();
        let mut entries = vec![stamp(1, 9), credit(2), stamp(3, 9), stamp(4, 8), stamp(5, 9), refund(6)];
        let skipped = o.merge(&mut entries);
        assert_eq!(skipped, vec![StreamSeq(1), StreamSeq(3)]);
        assert_eq!(frame_seqs(&entries), vec![2, 4, 5, 6]);
        assert!(o.newest.is_empty());
        // Once more on a frame with one stamp per key: nothing to skip.
        let mut again = vec![stamp(7, 9), stamp(8, 8)];
        assert!(o.merge(&mut again).is_empty());
        assert_eq!(frame_seqs(&again), vec![7, 8]);
    }

    /// A frame with no keyed entry is untouched and allocates nothing.
    #[test]
    fn a_frame_without_keyed_entries_is_left_as_it_is() {
        let mut o: Outbox<KvItem> = Outbox::new();
        let mut entries: Vec<DeliveryEntry> = (1..=4).map(credit).collect();
        let want = entries.clone();
        let skipped = o.merge(&mut entries);
        assert_eq!((skipped.capacity(), entries), (0, want));
        assert_eq!(o.newest.capacity(), 0, "the scratch map was never used");
    }

    /// An entry marked `unblocks` is never skipped (its key's block ends
    /// only on it), though a newer one still replaces the others.
    #[test]
    fn an_unblocking_entry_is_never_skipped() {
        let mut o: Outbox<KvItem> = Outbox::new();
        let mut entries = vec![DeliveryEntry { unblocks: true, ..stamp(1, 9) }, stamp(2, 9), stamp(3, 9)];
        assert_eq!(o.merge(&mut entries), vec![StreamSeq(2)]);
        assert_eq!(frame_seqs(&entries), vec![1, 3]);
    }

    /// The skip commands proposed, as (first, last).
    fn skips(acts: &[InAction<Dst>]) -> Vec<(u64, u64)> {
        acts.iter()
            .filter_map(|a| match a {
                InAction::Propose { cmd: KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Skip { first, last, .. })), .. } => Some((first.0, last.0)),
                _ => None,
            })
            .collect()
    }

    /// Skipped sequences are proposed in their place among the entries,
    /// consecutive ones as one skip with the source's mark; a skip may
    /// follow an in-flight delivery (it resolves nothing), while an entry
    /// behind an in-flight skip goes only if the engine lets it follow
    /// (`deliver_cmd`; kv lets none).
    #[test]
    fn skipped_sequences_are_proposed_in_their_place() {
        let mut i = Inbound::new();
        let mut acts = Vec::new();
        let skipped = vec![StreamSeq(1), StreamSeq(3), StreamSeq(4)];
        i.on_deliveries(SK, StreamSeq(0), 0, &[], vec![credit(2), credit(5)], skipped, NodeId(7), &Dst::new(0), &mut acts);
        assert_eq!((proposed(&acts), skips(&acts)), (vec![1], vec![(1, 1)]));
        assert!(matches!(&acts[0], InAction::Propose { seq: StreamSeq(1), cmd: KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Skip { acked: StreamSeq(0), .. })), .. }));
        // The skip applied: entry 2, then the skip of 3 and 4 behind it.
        let mut acts = Vec::new();
        i.on_applied(SK, StreamSeq(1), &Dst::new(1), &mut acts);
        assert!(matches!(acts[0], InAction::Ack { applied: StreamSeq(1), .. }));
        assert_eq!((proposed(&acts), skips(&acts)), (vec![2, 4], vec![(3, 4)]));
        // Applied up to 4: entry 5 goes.
        let mut acts = Vec::new();
        i.on_applied(SK, StreamSeq(4), &Dst::new(4), &mut acts);
        assert_eq!(proposed(&acts), vec![5]);
    }

    /// A frame of skipped sequences only: one skip; a later frame's
    /// entries go after it.
    #[test]
    fn a_frame_of_skips_only_is_one_skip() {
        let mut i = Inbound::new();
        let d = Dst::new(2);
        let mut acts = Vec::new();
        i.on_deliveries(SK, StreamSeq(2), 0, &[], Vec::new(), vec![StreamSeq(3), StreamSeq(4)], NodeId(7), &d, &mut acts);
        assert_eq!(skips(&acts), vec![(3, 4)]);
        assert!(matches!(&acts[0], InAction::Propose { cmd: KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Skip { acked: StreamSeq(2), .. })), .. }));
        let mut acts = Vec::new();
        i.on_deliveries(SK, StreamSeq(2), 0, &[], vec![credit(5)], Vec::new(), NodeId(7), &Dst::new(4), &mut acts);
        assert_eq!(proposed(&acts), vec![5]);
    }

    /// Skipped sequences at or below the mark are duplicates (acknowledged
    /// again); one past the next expected is a gap (resume), and what
    /// follows it is not taken.
    #[test]
    fn skipped_duplicates_are_acked_and_gaps_resumed() {
        let mut i = Inbound::new();
        let mut acts = Vec::new();
        i.on_deliveries(SK, StreamSeq(0), 0, &[], Vec::new(), vec![StreamSeq(3), StreamSeq(4)], NodeId(7), &Dst::new(5), &mut acts);
        assert!(proposed(&acts).is_empty());
        assert!(matches!(acts[0], InAction::Ack { applied: StreamSeq(5), .. }));
        let mut j = Inbound::new();
        let mut acts = Vec::new();
        j.on_deliveries(SK, StreamSeq(0), 0, &[], vec![credit(4)], vec![StreamSeq(2)], NodeId(7), &Dst::new(0), &mut acts);
        assert!(matches!(acts[..], [InAction::Resume { applied: StreamSeq(0), .. }]), "a gap at the skip: nothing taken");
        assert!(j.get(SK).is_some_and(|s| s.queue.is_empty() && s.skips.is_empty()));
    }

    /// Under hold a skip waits like an entry; `release` proposes it.
    #[test]
    fn a_skip_waits_under_hold() {
        let mut i = Inbound::new();
        let d = Dst::new(0);
        let mut acts = Vec::new();
        i.set_hold(true);
        i.on_deliveries(SK, StreamSeq(0), 0, &[], Vec::new(), vec![StreamSeq(1)], NodeId(7), &d, &mut acts);
        assert!(proposed(&acts).is_empty());
        assert_eq!(i.held, vec![SK]);
        i.forget_idle();
        assert!(i.get(SK).is_some(), "a held skip keeps its stream");
        i.set_hold(false);
        i.release(&d, &mut acts);
        assert_eq!(skips(&acts), vec![(1, 1)]);
    }

    /// A skip or delivery that did not apply restarts the stream: queued
    /// entries and skips both go.
    #[test]
    fn a_failed_proposal_drops_the_queued_skips() {
        let mut i = Inbound::new();
        let d = Dst::new(0);
        let mut acts = Vec::new();
        i.on_deliveries(SK, StreamSeq(0), 0, &[], vec![credit(1), credit(3)], vec![StreamSeq(2), StreamSeq(4)], NodeId(7), &d, &mut acts);
        assert_eq!(proposed(&acts), vec![1, 2]);
        assert!(i.get(SK).is_some_and(|s| s.queue.len() == 1 && s.skips.len() == 1));
        assert!(i.settled(SK, StreamSeq(2), StreamSeq(0)));
        assert!(i.get(SK).is_some_and(|s| s.queue.is_empty() && s.skips.is_empty() && s.proposed == 0));
    }

    /// A target whose `deliver_cmd` joins any entry to a run (no sequence
    /// check of its own): the inbound side alone must end a run at a
    /// skipped sequence.
    struct RunDst(Dst);
    impl DeliveryTarget for RunDst {
        type Cont = u32;
        type Item = KvItem;
        type Cmd = Command;
        fn applied(&self, s: StreamKey) -> StreamSeq {
            self.0.applied(s)
        }
        fn epoch(&self, s: StreamKey) -> SourceEpoch {
            self.0.epoch(s)
        }
        fn deliver_cmd(_: StreamKey, entry: DeliveryEntry, _: StreamSeq, run: &mut Option<Command>) -> Result<(), DeliveryEntry> {
            match run {
                Some(KvCmd::Deliver { seq, .. }) => {
                    *seq = entry.seq;
                    Ok(())
                }
                _ => Err(entry),
            }
        }
        fn prepare(&self, stream: StreamKey, e: DeliveryEntry) -> Prep<RunDst> {
            Prep::Command(KvCmd::Deliver { stream, seq: e.seq, key: e.key, item: e.item, unblocks: e.unblocks, acked: StreamSeq(0), unresolved: false, back: None })
        }
    }

    #[test]
    fn a_run_ends_at_a_skipped_sequence() {
        let mut i = Inbound::new();
        let d = RunDst(Dst::new(0));
        let mut acts: Vec<InAction<RunDst>> = Vec::new();
        i.on_deliveries(SK, StreamSeq(0), 0, &[], vec![credit(1), credit(3), credit(4)], vec![StreamSeq(2)], NodeId(7), &d, &mut acts);
        let seqs: Vec<u64> = acts
            .iter()
            .filter_map(|a| match a {
                InAction::Propose { seq, .. } => Some(seq.0),
                _ => None,
            })
            .collect();
        // Entry 1 alone (3 may not join it across the skip), then the skip.
        assert_eq!(seqs, vec![1, 2]);
        // Once they applied, 3 and 4 go as one run.
        let mut acts: Vec<InAction<RunDst>> = Vec::new();
        i.on_applied(SK, StreamSeq(2), &RunDst(Dst::new(2)), &mut acts);
        let seqs: Vec<u64> = acts
            .iter()
            .filter_map(|a| match a {
                InAction::Propose { seq, .. } => Some(seq.0),
                _ => None,
            })
            .collect();
        assert_eq!(seqs, vec![4]);
    }

    /// End to end: a source frame merged, then taken by the destination,
    /// proposes every sequence once, the skipped ones as skips.
    #[test]
    fn a_merged_frame_is_proposed_whole_at_the_destination() {
        let mut o: Outbox<KvItem> = Outbox::new();
        let mut entries = vec![stamp(1, 9), stamp(2, 9), credit(3), stamp(4, 9)];
        let skipped = o.merge(&mut entries);
        let mut i = Inbound::new();
        let mut acts = Vec::new();
        i.on_deliveries(SK, StreamSeq(0), 0, &[], entries, skipped, NodeId(7), &Dst::new(0), &mut acts);
        assert_eq!((skips(&acts), proposed(&acts)), (vec![(1, 2)], vec![2]));
        let mut acts = Vec::new();
        i.on_applied(SK, StreamSeq(2), &Dst::new(2), &mut acts);
        assert_eq!(proposed(&acts), vec![3]);
        let mut acts = Vec::new();
        i.on_applied(SK, StreamSeq(3), &Dst::new(3), &mut acts);
        assert_eq!(proposed(&acts), vec![4]);
        assert!(matches!(&acts[1], InAction::Propose { cmd: KvCmd::Deliver { item: KvItem::Stamp { value: 4 }, .. }, .. }));
    }

    /// Outbox `pump`, `on_spill_read`, and `from_tail` must cap each
    /// `Deliveries` frame's bytes well below `PEER_FRAME_MAX` (at most half),
    /// while still making progress on a single item larger than that cap.
    #[test]
    fn pump_and_spill_cap_frame_bytes_below_peer_frame_max() {
        use plinth_core::limits::PEER_FRAME_MAX;

        #[derive(Clone, Debug, PartialEq, Eq)]
        struct BigItem(usize);
        impl Item for BigItem {
            fn heap_bytes(&self) -> usize {
                self.0
            }
            fn queue_bytes(&self) -> usize {
                self.0
            }
        }

        struct BigSrc {
            disk: u64,
            last: u64,
            item_bytes: usize,
        }
        impl BigSrc {
            fn entry(&self, seq: u64) -> StreamEntry<BigItem> {
                StreamEntry { seq: StreamSeq(seq), key: key(9), item: BigItem(self.item_bytes), unblocks: false }
            }
        }
        impl OutboxSource for BigSrc {
            type Item = BigItem;
            fn next(&self, _: StreamKey, from: StreamSeq, max: usize) -> OutboxNext<BigItem> {
                if from.0 <= self.disk {
                    return OutboxNext::Read(FileRead { path: "warm/1/00000000000000000003.seg".into(), offset: 0, len: 64, keep: false });
                }
                OutboxNext::Entries((from.0..=self.last).take(max).map(|s| self.entry(s)).collect())
            }
            fn retained(&self, _: StreamKey) -> bool {
                self.last > 0
            }
            fn spilled(&self, _: StreamKey, from: StreamSeq, max: usize, bytes: &[u8]) -> Option<Vec<StreamEntry<BigItem>>> {
                (bytes == b"big").then(|| (from.0.max(1)..=self.disk).take(max).map(|s| self.entry(s)).collect())
            }
        }

        // 1. RAM `pump`: 64 entries x 200 KiB = 12.8 MiB > PEER_FRAME_MAX.
        let cap = PEER_FRAME_MAX / 2;
        let ram = BigSrc { disk: 0, last: FRAME_ENTRIES_MAX as u64, item_bytes: 200 << 10 };
        let mut o: Outbox<BigItem> = Outbox::new();
        o.track(SK);
        let mut sent = Vec::new();
        let mut frame_count = 0usize;
        while o.has_ready() {
            for (_, entries) in o.pump(&ram, Mono(0)) {
                let bytes: usize = entries.iter().map(|e| e.item.queue_bytes()).sum();
                assert!(bytes <= cap, "RAM Deliveries frame {bytes} exceeds cap {cap}");
                sent.extend(entries.iter().map(|e| e.seq.0));
                frame_count += 1;
            }
        }
        assert!(frame_count > 1, "expected multiple frames");
        assert_eq!(sent, (1..=FRAME_ENTRIES_MAX as u64).collect::<Vec<_>>());

        // 2. Spilled record (`on_spill_read` + `from_tail`): 64 entries x 200 KiB.
        let spill = BigSrc { disk: FRAME_ENTRIES_MAX as u64, last: FRAME_ENTRIES_MAX as u64, item_bytes: 200 << 10 };
        let mut o: Outbox<BigItem> = Outbox::new();
        o.track(SK);
        assert!(o.pump(&spill, Mono(0)).is_empty());
        let reads = o.take_reads();
        assert_eq!(reads.len(), 1);
        let first = o.on_spill_read(SK, reads[0].1, Some(b"big"), &spill, Mono(0)).expect("first spill frame");
        let first_bytes: usize = first.iter().map(|e| e.item.queue_bytes()).sum();
        assert!(first_bytes <= cap, "spill Deliveries frame {first_bytes} exceeds cap {cap}");
        let mut sent: Vec<u64> = first.iter().map(|e| e.seq.0).collect();
        while sent.len() < FRAME_ENTRIES_MAX {
            for (_, entries) in o.pump(&spill, Mono(0)) {
                let bytes: usize = entries.iter().map(|e| e.item.queue_bytes()).sum();
                assert!(bytes <= cap, "tail Deliveries frame {bytes} exceeds cap {cap}");
                sent.extend(entries.iter().map(|e| e.seq.0));
            }
            for (stream, from, _) in o.take_reads() {
                let more = o.on_spill_read(stream, from, Some(b"big"), &spill, Mono(0)).expect("next spill frame");
                let bytes: usize = more.iter().map(|e| e.item.queue_bytes()).sum();
                assert!(bytes <= cap, "re-read spill Deliveries frame {bytes} exceeds cap {cap}");
                sent.extend(more.iter().map(|e| e.seq.0));
            }
        }
        assert_eq!(sent, (1..=FRAME_ENTRIES_MAX as u64).collect::<Vec<_>>());

        // 3. Single item larger than the byte cap still makes progress (1 per frame).
        let huge = BigSrc { disk: 0, last: 2, item_bytes: cap + 1024 };
        let mut o: Outbox<BigItem> = Outbox::new();
        o.track(SK);
        let f1 = o.pump(&huge, Mono(0));
        assert_eq!(f1.len(), 1);
        assert_eq!(f1[0].1.iter().map(|e| e.seq.0).collect::<Vec<_>>(), vec![1]);
        let f2 = o.pump(&huge, Mono(0));
        assert_eq!(f2.len(), 1);
        assert_eq!(f2[0].1.iter().map(|e| e.seq.0).collect::<Vec<_>>(), vec![2]);
    }

    /// A source-epoch `Rebase` must reset `InStream::src_acked` so neither
    /// `Inbound::recorded` nor subsequent `Deliver`/`Skip` proposals keep the
    /// old epoch's higher `src_acked` mark.
    #[test]
    fn rebase_resets_src_acked_for_recorded_deliver_and_skip() {
        let mut i = Inbound::new();
        let d = Dst::new(100);
        *d.epoch.borrow_mut() = 1;
        let mut acts = Vec::new();

        // Epoch-1 frame records `src_acked = 80`.
        i.on_deliveries(SK, StreamSeq(80), 1, &[], Vec::new(), Vec::new(), NodeId(7), &d, &mut acts);
        assert_eq!(i.recorded(SK), StreamSeq(80));

        // Epoch-2 frame rebases back to base 50 with a lower source mark `acked = 30`.
        acts.clear();
        i.on_deliveries(SK, StreamSeq(30), 2, &[(2, StreamSeq(50))], vec![credit(51)], Vec::new(), NodeId(8), &d, &mut acts);
        assert_eq!(rebases(&acts), vec![(2, Some(50))]);
        assert_eq!(i.recorded(SK), StreamSeq(0), "initiating a rebase must clear stale src_acked");

        // Rebase settles at epoch 2, applied 50: `recorded` must still be 0
        // so `Waiter::Rebase`'s ack does not omit bounced entries `<= 80`.
        *d.epoch.borrow_mut() = 2;
        *d.applied.borrow_mut() = 50;
        assert_eq!(i.rebased(SK, 2, StreamSeq(50)), Some(NodeId(8)));
        assert_eq!(i.recorded(SK), StreamSeq(0), "settling a rebase must keep src_acked reset");

        // Post-rebase epoch-2 `Deliver` and `Skip` must carry the new epoch's
        // `acked = 30`, not the old epoch's `80`.
        acts.clear();
        i.on_deliveries(SK, StreamSeq(30), 2, &[], vec![credit(51)], vec![StreamSeq(52)], NodeId(8), &d, &mut acts);
        assert_eq!(i.recorded(SK), StreamSeq(30));
        assert_eq!(acts.len(), 2, "expected Deliver(51) and Skip(52)");
        assert!(
            matches!(&acts[0], InAction::Propose { seq: StreamSeq(51), cmd: KvCmd::Deliver { acked: StreamSeq(30), .. }, .. }),
            "Deliver after rebase carried stale acked"
        );
        assert!(
            matches!(
                &acts[1],
                InAction::Propose {
                    seq: StreamSeq(52),
                    cmd: KvCmd::Core(CoreCmd::StreamEpoch(StreamEpoch::Skip { first: StreamSeq(52), last: StreamSeq(52), acked: StreamSeq(30), .. })),
                    ..
                }
            ),
            "Skip after rebase carried stale acked"
        );
    }

    /// While an entry popped for `Prep::NeedRead` is in flight with an empty
    /// queue, `Inbound::on_deliveries` must remember that in-flight sequence so
    /// pipelined next frames are not dropped as gaps with a spurious `Resume`,
    /// retransmissions do not queue a duplicate `seq`, and `propose_run` never
    /// passes a duplicate `seq <= span.last` into `T::deliver_cmd`.
    #[test]
    fn inbound_need_read_tracks_inflight_seq_without_gap_or_duplicate_run() {
        struct StrictRunDst(Dst);
        impl DeliveryTarget for StrictRunDst {
            type Cont = u32;
            type Item = KvItem;
            type Cmd = Command;
            fn applied(&self, s: StreamKey) -> StreamSeq {
                self.0.applied(s)
            }
            fn epoch(&self, s: StreamKey) -> SourceEpoch {
                self.0.epoch(s)
            }
            fn deliver_cmd(_: StreamKey, entry: DeliveryEntry, _: StreamSeq, run: &mut Option<Command>) -> Result<(), DeliveryEntry> {
                match run {
                    Some(KvCmd::Deliver { seq, .. }) => {
                        assert!(
                            entry.seq.0 > seq.0,
                            "propose_run passed duplicate/non-increasing seq {} onto run ending at {}",
                            entry.seq.0,
                            seq.0
                        );
                        *seq = entry.seq;
                        Ok(())
                    }
                    _ => Err(entry),
                }
            }
            fn prepare(&self, stream: StreamKey, e: DeliveryEntry) -> Prep<StrictRunDst> {
                match self.0.prepare(stream, e) {
                    Prep::Command(c) => Prep::Command(c),
                    Prep::NeedRead(r, cont) => Prep::NeedRead(r, cont),
                    Prep::Duplicate => Prep::Duplicate,
                    Prep::Gap => Prep::Gap,
                    Prep::NotHere => Prep::NotHere,
                    Prep::Later => Prep::Later,
                    Prep::Load(k, e) => Prep::Load(k, e),
                }
            }
        }

        // 1. Pipelined Frame 2 arrives while Frame 1's single entry (seq 64)
        // is in flight on `Prep::NeedRead` with an empty queue.
        let mut i = Inbound::new();
        let d = StrictRunDst(Dst::new(63));
        d.0.script.borrow_mut().push(Prep::NeedRead(vec![], 1));
        let mut acts: Vec<InAction<StrictRunDst>> = Vec::new();
        i.on_deliveries(SK, StreamSeq(63), 0, &[], vec![refund(64)], Vec::new(), NodeId(7), &d, &mut acts);
        assert!(matches!(acts[..], [InAction::Read { seq: StreamSeq(64), .. }]));
        assert!(i.get(SK).is_some_and(|s| s.queue.is_empty()));

        acts.clear();
        i.on_deliveries(SK, StreamSeq(63), 0, &[], vec![credit(65), credit(66)], Vec::new(), NodeId(7), &d, &mut acts);
        assert!(acts.is_empty(), "pipelined frame behind in-flight NeedRead must not trigger Resume (got {} actions)", acts.len());
        let queued: Vec<u64> = i.get(SK).unwrap().queue.iter().map(|e| e.seq.0).collect();
        assert_eq!(queued, vec![65, 66]);

        // 2. Retransmission of [64, 65] while 64 is in flight with empty queue
        // must not queue a duplicate 64, and resolving 64 coalesces [64, 65] cleanly.
        let mut j = Inbound::new();
        let d2 = StrictRunDst(Dst::new(63));
        d2.0.script.borrow_mut().push(Prep::NeedRead(vec![], 1));
        let mut acts: Vec<InAction<StrictRunDst>> = Vec::new();
        j.on_deliveries(SK, StreamSeq(63), 0, &[], vec![refund(64)], Vec::new(), NodeId(7), &d2, &mut acts);
        assert!(matches!(acts[..], [InAction::Read { seq: StreamSeq(64), .. }]));

        acts.clear();
        j.on_deliveries(SK, StreamSeq(63), 0, &[], vec![refund(64), credit(65)], Vec::new(), NodeId(7), &d2, &mut acts);
        assert!(acts.is_empty(), "retransmit of in-flight NeedRead seq must not emit Ack/Resume (got {} actions)", acts.len());
        let queued: Vec<u64> = j.get(SK).unwrap().queue.iter().map(|e| e.seq.0).collect();
        assert_eq!(queued, vec![65], "in-flight NeedRead seq 64 must not be duplicated in queue");

        let cmd64 = KvCmd::Deliver {
            stream: SK,
            seq: StreamSeq(64),
            key: key(9),
            item: KvItem::Refund { amount: 64 },
            unblocks: false,
            acked: StreamSeq(0),
            unresolved: false,
            back: None,
        };
        acts.clear();
        j.resolved(SK, StreamSeq(64), Prep::Command(cmd64.clone()), &d2, &mut acts);
        let proposed_seqs: Vec<u64> = acts
            .iter()
            .filter_map(|a| match a {
                InAction::Propose { seq, .. } => Some(seq.0),
                _ => None,
            })
            .collect();
        assert_eq!(proposed_seqs, vec![65]);

        // 3. Defense in depth: even if a duplicate seq 64 is present at the
        // front of `s.queue`, `propose_run` skips it before calling `deliver_cmd`.
        let mut k = Inbound::new();
        let d3 = StrictRunDst(Dst::new(63));
        d3.0.script.borrow_mut().push(Prep::NeedRead(vec![], 1));
        let mut acts: Vec<InAction<StrictRunDst>> = Vec::new();
        k.on_deliveries(SK, StreamSeq(63), 0, &[], vec![refund(64)], Vec::new(), NodeId(7), &d3, &mut acts);
        {
            let s = k.get_mut(SK).unwrap();
            s.queue.push_back(refund(64));
            s.queue.push_back(credit(65));
        }
        acts.clear();
        k.resolved(SK, StreamSeq(64), Prep::Command(cmd64), &d3, &mut acts);
        let proposed_seqs: Vec<u64> = acts
            .iter()
            .filter_map(|a| match a {
                InAction::Propose { seq, .. } => Some(seq.0),
                _ => None,
            })
            .collect();
        assert_eq!(proposed_seqs, vec![65]);

        // 4. `read_failed` and `Rebase` clear the in-flight read sequence so
        // subsequent frames starting at or below the old seq are accepted.
        let mut m = Inbound::new();
        let dm = Dst::new(63);
        dm.script.borrow_mut().push(Prep::NeedRead(vec![], 1));
        let mut acts = Vec::new();
        m.on_deliveries(SK, StreamSeq(63), 0, &[], vec![refund(64)], Vec::new(), NodeId(7), &dm, &mut acts);
        assert!(m.read_failed(SK, StreamSeq(63)).is_some());
        acts.clear();
        m.on_deliveries(SK, StreamSeq(63), 0, &[], vec![credit(64)], Vec::new(), NodeId(7), &dm, &mut acts);
        assert_eq!(proposed(&acts), vec![64], "after read_failed, seq 64 must be accepted again");

        let mut r = Inbound::new();
        let dr = Dst::new(63);
        dr.script.borrow_mut().push(Prep::NeedRead(vec![], 1));
        let mut acts = Vec::new();
        r.on_deliveries(SK, StreamSeq(63), 0, &[], vec![refund(64)], Vec::new(), NodeId(7), &dr, &mut acts);
        acts.clear();
        r.on_deliveries(SK, StreamSeq(10), 2, &[(2, StreamSeq(10))], vec![credit(11)], Vec::new(), NodeId(7), &dr, &mut acts);
        assert_eq!(rebases(&acts), vec![(2, Some(10))]);
        *dr.epoch.borrow_mut() = 2;
        *dr.applied.borrow_mut() = 10;
        assert_eq!(r.rebased(SK, 2, StreamSeq(10)), Some(NodeId(7)));
        acts.clear();
        r.on_deliveries(SK, StreamSeq(10), 2, &[], vec![credit(11)], Vec::new(), NodeId(7), &dr, &mut acts);
        assert_eq!(r.get(SK).unwrap().queue.iter().map(|e| e.seq.0).collect::<Vec<_>>(), vec![11], "after rebase to 10, seq 11 must not be shadowed by stale reading seq 64");
        r.resolved(SK, StreamSeq(64), Prep::Duplicate, &dr, &mut acts);
        assert_eq!(proposed(&acts), vec![11], "stale read completion drains queued epoch-2 entry");
    }

    /// A tracked stream whose `pump` finds no entry (`take_frame` returns
    /// `None`) must still schedule a check so `tick` forgets it once drained;
    /// otherwise `check_at` stays `None` and the stream leaks forever.
    #[test]
    fn drained_tracked_stream_with_empty_pump_is_forgotten_by_tick() {
        let mut o = Outbox::gated();
        o.track_new(&[(SK, StreamSeq(1))], 10, no_mark);
        assert!(o.durable(10));
        // The stream's entries were already dropped (drained) before pump ran.
        assert!(o.pump(&applied(), Mono(0)).is_empty());
        assert!(!o.has_ready());
        o.tick(Mono(0).plus_ms(STREAM_QUIET_MS), &applied());
        assert!(o.streams.is_empty(), "drained stream must be forgotten by tick");
        assert_eq!(o.checks.len(), 0);
    }
}
