//! Delivery streams of one group and the move status of each
//! vshard it knows.
//!
//! Streams are group state, keyed by group pair: the outbox keeps one
//! stream per destination group, the destination keeps one applied mark
//! per source group. Nothing here moves with a vshard, so the stream state
//! grows with the number of groups, not with vshards or keys.
//!
//! Source side: an entry gets its stream position when its command
//! applies, unless it must wait; then it is *held* under a [`HeldKey`]:
//! - `Src(unit)`: the unit was imported here and its old group has not yet
//!   delivered what it sequenced for it (the leader asks it, `Drained`);
//! - `Dst(dc, Key)`: an entry for that key bounced at its destination (the
//!   key was not served there); later entries for the key wait behind it,
//!   so the key gets them in order;
//! - `Dst(dc, VShard)`: an entry for that vshard bounced (the vshard was
//!   not served there), its entries are still pending on another group's
//!   stream (the map changed), or its group is not known.
//!
//! The leader puts held entries back on streams with `Requeue`, in order.
//!
//! Outbox spill: when a destination group has more than
//! `outbox_cap_per_dst` (group setting) entries in RAM, the next `Slice`
//! moves its stream's RAM entries into the segment as outbox records; the
//! stream keeps only their positions (`SpillRef`) and reads them back in
//! order when it drains. A stream is then: spilled ranges, then RAM
//! entries, consecutive.

use std::collections::{BTreeMap, VecDeque};

use plinth_core::cmd::HeldKey;
use plinth_core::engine::{Item, StreamEntry};
use plinth_core::limits::DAY_MS;
use plinth_core::{KeyAt, Key, DcId, FastMap, FastSet, GroupId, LogIndex, LogTime, MoveUnit, SourceEpoch, StreamKey, StreamSeq};
#[cfg(any(test, feature = "testkit"))]
use plinth_core::VShardId;
use plinth_wire::DecodeError;

use crate::positions::Positions;
use crate::store::UnitStatus;
use crate::warm::WarmRef;
use crate::codec::*;
use crate::{btree_entry_bytes, hash_entry_bytes};

/// A destination group with its DC: the outbox cap is per
/// destination group.
pub(crate) type Dst = (DcId, GroupId);

/// The tally slot of held entries whose group is not known yet.
pub(crate) const UNKNOWN_GROUP: GroupId = GroupId(0);

/// A run of outbox entries moved to a warm segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SpillRef {
    /// First sequence in the record.
    pub first: StreamSeq,
    /// Last sequence in the record.
    pub last: StreamSeq,
    /// The outbox record.
    pub at: WarmRef,
}

/// Derived totals of the group's outbox, kept by each change and rebuilt
/// after a restore (never encoded): entries per destination group in RAM,
/// on disk and held, spilled records per segment, and how many
/// destinations are over the RAM cap. Each entry change is O(1).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OutboxTally {
    ram: FastMap<Dst, usize>,
    disk: FastMap<Dst, u64>,
    /// Held entries by the group they go to (`UNKNOWN_GROUP`: not known).
    held: FastMap<Dst, u64>,
    /// Every held entry.
    held_total: u64,
    /// Spilled records per segment (any group's: an earlier leader's). A
    /// B-tree: listed by group (`segments_of`).
    segs: BTreeMap<(GroupId, LogIndex), usize>,
    /// Destinations with more than `cap` RAM entries.
    over: usize,
    /// The group's `outbox_cap_per_dst`.
    cap: usize,
}

impl OutboxTally {
    /// RAM entries waiting for `dst`.
    #[inline]
    pub fn ram(&self, dst: Dst) -> usize {
        self.ram.get(&dst).copied().unwrap_or(0)
    }

    /// Disk entries waiting for `dst`.
    #[inline]
    pub(crate) fn disk(&self, dst: Dst) -> u64 {
        self.disk.get(&dst).copied().unwrap_or(0)
    }

    /// Held entries going to `dst`.
    #[inline]
    pub(crate) fn held(&self, dst: Dst) -> u64 {
        self.held.get(&dst).copied().unwrap_or(0)
    }

    /// Every held entry.
    pub fn held_total(&self) -> u64 {
        self.held_total
    }

    /// True if some destination has more RAM entries than the cap.
    pub fn any_over(&self) -> bool {
        self.over > 0
    }

    /// True if `dst` has more RAM entries than the cap.
    pub(crate) fn is_over(&self, dst: Dst) -> bool {
        self.ram(dst) > self.cap
    }

    /// A new cap: recount (O(destinations); a settings change).
    pub fn set_cap(&mut self, cap: usize) {
        self.cap = cap;
        self.over = self.ram.values().filter(|n| **n > cap).count();
    }

    pub(crate) fn add_ram(&mut self, dst: Dst, n: usize) {
        if n == 0 {
            return;
        }
        let c = self.ram.entry(dst).or_insert(0);
        let was = *c > self.cap;
        *c = c.saturating_add(n);
        if !was && *c > self.cap {
            self.over += 1;
        }
    }

    pub(crate) fn sub_ram(&mut self, dst: Dst, n: usize) {
        let Some(c) = self.ram.get_mut(&dst) else { return };
        let was = *c > self.cap;
        *c = c.saturating_sub(n);
        if was && *c <= self.cap {
            self.over = self.over.saturating_sub(1);
        }
        if *c == 0 {
            self.ram.remove(&dst);
        }
    }

    pub(crate) fn add_disk(&mut self, dst: Dst, n: u64) {
        if n > 0 {
            *self.disk.entry(dst).or_insert(0) += n;
        }
    }

    pub(crate) fn sub_disk(&mut self, dst: Dst, n: u64) {
        if let Some(c) = self.disk.get_mut(&dst) {
            *c = c.saturating_sub(n);
            if *c == 0 {
                self.disk.remove(&dst);
            }
        }
    }

    /// One held entry more for `e`'s destination.
    pub(crate) fn add_held<I>(&mut self, e: &HeldEntry<I>) {
        *self.held.entry(e.dst()).or_insert(0) += 1;
        self.held_total += 1;
    }

    /// One held entry less for `e`'s destination.
    pub(crate) fn sub_held<I>(&mut self, e: &HeldEntry<I>) {
        let dst = e.dst();
        if let Some(c) = self.held.get_mut(&dst) {
            *c = c.saturating_sub(1);
            if *c == 0 {
                self.held.remove(&dst);
            }
        }
        self.held_total = self.held_total.saturating_sub(1);
    }

    /// A spilled record was written.
    pub(crate) fn add_seg(&mut self, r: &SpillRef) {
        *self.segs.entry((r.at.group, r.at.seg)).or_insert(0) += 1;
    }

    /// A spilled record was forgotten.
    pub(crate) fn sub_seg(&mut self, r: &SpillRef) {
        let k = (r.at.group, r.at.seg);
        if let Some(c) = self.segs.get_mut(&k) {
            *c = c.saturating_sub(1);
            if *c == 0 {
                self.segs.remove(&k);
            }
        }
    }

    /// Count every entry of `s` (after a restore). O(streams + held).
    pub fn count<I>(&mut self, s: &Streams<I>) {
        for (k, o) in &s.out {
            let dst = (k.dst_dc, k.dst_group);
            self.add_ram(dst, o.entries.len());
            self.add_disk(dst, o.spilled_len());
            for r in &o.spilled {
                self.add_seg(r);
            }
        }
        for e in s.held.values().flat_map(Held::iter) {
            self.add_held(e);
        }
    }

    /// Segments of `group` that hold spilled records.
    pub(crate) fn segments_of(&self, group: GroupId) -> Vec<LogIndex> {
        self.segs.range((group, LogIndex(0))..=(group, LogIndex(u64::MAX))).map(|((_, s), _)| *s).collect()
    }
}

/// Smallest encoded `SpillRef`.
const SPILL_REF_MIN: usize = 8 + 8 + 28;

/// One outbox entry in RAM, with the key whose command made it (`None`:
/// not known: the entry came back through a bounce from disk).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutEntry<I> {
    /// The source key.
    pub src: Option<Key>,
    /// The entry.
    pub entry: StreamEntry<I>,
}

/// Source side of one stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutStream<I> {
    /// Last sequence assigned (0 = none).
    pub last: StreamSeq,
    /// Highest sequence the destination consumed (applied or bounced).
    pub applied: StreamSeq,
    /// Entries on disk, ascending and consecutive; the first one holds
    /// `applied + 1` (it may hold consumed entries too).
    pub spilled: VecDeque<SpillRef>,
    /// Entries in RAM after the spilled ones, ascending, consecutive, up to `last`.
    pub entries: VecDeque<OutEntry<I>>,
    /// The epochs started since the destination last acknowledged one, in
    /// order, each with `last` when it began (its base): every frame
    /// carries them, so a destination still at an older epoch rebases to
    /// the first base after it. Emptied by an acknowledgement of the
    /// current epoch; the next epoch then keeps that one first, with the
    /// acknowledged mark as its base (`Outbox::start_epoch`). At most
    /// `EPOCHS_MAX` (the oldest go first).
    pub epochs: Vec<(SourceEpoch, StreamSeq)>,
}

/// Most epochs a stream keeps for a destination that has not acknowledged
/// any of them: a destination further behind rebases to the oldest kept
/// base, which is exact unless the epochs dropped also lost a window.
pub const EPOCHS_MAX: usize = 64;

impl<I> Default for OutStream<I> {
    fn default() -> Self {
        Self { last: StreamSeq(0), applied: StreamSeq(0), spilled: VecDeque::new(), entries: VecDeque::new(), epochs: Vec::new() }
    }
}

impl<I> OutStream<I> {
    /// Give back queue memory after entries left (acknowledged or spilled):
    /// an empty queue frees its buffer, one under a quarter full shrinks to
    /// twice its length. Amortised O(1) per entry.
    pub(crate) fn fit(&mut self) {
        fit_queue(&mut self.entries);
        fit_queue(&mut self.spilled);
    }

    /// RAM of the queue buffers beyond the live entries (the entries are
    /// counted by `entry_ram`).
    pub fn queue_slack(&self) -> usize {
        self.entries.capacity().saturating_sub(self.entries.len()) * std::mem::size_of::<OutEntry<I>>()
            + self.spilled.capacity() * std::mem::size_of::<SpillRef>()
    }

    /// Entries not yet consumed by the destination that are on disk.
    pub(crate) fn spilled_len(&self) -> u64 {
        self.last.0.saturating_sub(self.applied.0).saturating_sub(self.entries.len() as u64)
    }

    fn encode<C: ItemCodec<Item = I>>(&self, out: &mut Vec<u8>) {
        put_u64(out, self.last.0);
        put_u64(out, self.applied.0);
        put_len(out, self.spilled.len());
        for r in &self.spilled {
            put_u64(out, r.first.0);
            put_u64(out, r.last.0);
            r.at.encode(out);
        }
        put_len(out, self.entries.len());
        for e in &self.entries {
            put_option(out, &e.src, |o, k| put_key(o, *k));
            put_entry::<C>(out, &e.entry);
        }
        put_vec(out, &self.epochs, |o, (epoch, base)| {
            put_u128(o, *epoch);
            put_u64(o, base.0);
        });
    }

    fn decode<C: ItemCodec<Item = I>>(d: &mut Dec<'_>) -> Result<Self, DecodeError> {
        let s = Self {
            last: StreamSeq(d.u64()?),
            applied: StreamSeq(d.u64()?),
            spilled: d
                .vec("outbox spills", SPILL_REF_MIN, |d| {
                    Ok(SpillRef { first: StreamSeq(d.u64()?), last: StreamSeq(d.u64()?), at: WarmRef::decode(d)? })
                })?
                .into(),
            entries: d
                .vec("outbox", 1 + ENTRY_SHELL_MIN + C::MIN_BYTES, |d| Ok(OutEntry { src: d.option(get_key)?, entry: get_entry::<C>(d)? }))?
                .into(),
            epochs: d.vec("outbox epochs", 24, |d| Ok((d.u128()?, StreamSeq(d.u64()?))))?,
        };
        if !s.is_valid() {
            return Err(DecodeError::Invalid("outbox stream"));
        }
        Ok(s)
    }

    /// Spilled ranges then RAM entries cover `applied + 1 ..= last` exactly;
    /// epochs ascend, with bases at most `last`.
    fn is_valid(&self) -> bool {
        if self.applied > self.last || self.epochs.len() > EPOCHS_MAX {
            return false;
        }
        if !self.epochs.windows(2).all(|w| w[0].0 < w[1].0 && w[0].1 <= w[1].1) || self.epochs.last().is_some_and(|e| e.1 > self.last) {
            return false;
        }
        let mut next = self.applied.0.saturating_add(1);
        if let Some(first) = self.spilled.front() {
            if first.first.0 > next || first.last.0 < next {
                return false;
            }
            next = first.first.0;
        }
        for r in &self.spilled {
            if r.first.0 != next || r.last < r.first {
                return false;
            }
            next = r.last.0.saturating_add(1);
        }
        for e in &self.entries {
            if e.entry.seq.0 != next {
                return false;
            }
            next = next.saturating_add(1);
        }
        next == self.last.0.saturating_add(1)
    }
}

/// Destination side of one stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InStream<I> {
    /// Highest consumed sequence (applied or bounced).
    pub applied: StreamSeq,
    /// Entries consumed as bounced, ascending. Every ack carries those the
    /// source has not recorded yet, so a lost ack loses none; the others stay
    /// for a while (`source_recorded`).
    pub bounced: Vec<StreamEntry<I>>,
    /// The bounced entries up to this sequence go with the first word of the
    /// source from this time on.
    pub drop_at: Option<(StreamSeq, LogTime)>,
    /// Keys with an entry bounced on this stream, and when the last one
    /// did: every later entry for one bounces too, until an entry marked
    /// `unblocks` arrives (the bounced one, requeued). So no entry
    /// overtakes one that bounced.
    pub blocked: BTreeMap<Key, LogTime>,
    /// The source epoch this stream rebased into (`StreamEpoch::Rebase`):
    /// entries of only this epoch are taken.
    pub epoch: SourceEpoch,
}

/// How long a key that left stays blocked after its last bounce: entries
/// its source had put on the stream before it heard of the bounce may still
/// come, and the key may be back by then. The bounced entry itself went to
/// the key's new home, so nothing here says when the last of them came.
const BLOCK_KEEP_MS: u64 = 7 * DAY_MS;

/// How long a bounced entry stays at least once the source recorded it: well
/// above the time between two snapshots of the source
/// (`Tune::snapshot_interval_ms`).
const BOUNCE_KEEP_MS: u64 = 10 * 60_000;

/// Bounced entries kept on a stream, unless the source has not recorded more
/// than these. A key that is away for long bounces again every second.
const BOUNCED_KEPT_MAX: usize = 1_024;

/// A prune over no more than this is done at every slice (`prune_due`).
const PRUNE_FREE: u64 = 4_096;
/// A prune is due after this long, however little was consumed.
const PRUNE_EVERY_MS: u64 = 60_000;

#[cfg(any(test, feature = "testkit"))]
thread_local! {
    /// Positions the prunes and snapshots of this thread walked, for tests of
    /// their cost.
    pub static POSITIONS_WALKED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl<I> Default for InStream<I> {
    fn default() -> Self {
        Self { applied: StreamSeq(0), bounced: Vec::new(), drop_at: None, blocked: BTreeMap::new(), epoch: 0 }
    }
}

impl<I> InStream<I> {
    /// The source says at `now` that it recorded what bounced up to `acked`. It
    /// has those entries itself, but a group restored from an older snapshot of
    /// it has not: that one sends them again, and gets them back from here. So
    /// they go only once a newer snapshot has them, or if there are too many.
    /// Time alone does not tell: a source that says nothing may be lost, and
    /// restored much later.
    #[inline]
    pub(crate) fn source_recorded(&mut self, acked: StreamSeq, now: LogTime) {
        self.drop_due(now);
        if self.bounced.first().is_none_or(|e| e.seq > acked) {
            return;
        }
        self.drop_at.get_or_insert((acked, now.plus_ms(BOUNCE_KEEP_MS)));
        let over = self.bounced.len().saturating_sub(BOUNCED_KEPT_MAX);
        if over > 0 {
            let recorded = self.bounced.partition_point(|e| e.seq <= acked);
            self.bounced.drain(..over.min(recorded));
        }
    }

    /// Drop the bounced entries whose time has come (`drop_at`).
    #[inline]
    fn drop_due(&mut self, now: LogTime) {
        let Some((seq, _)) = self.drop_at.filter(|(_, at)| now >= *at) else { return };
        self.drop_at = None;
        self.bounced.retain(|e| e.seq > seq);
        if self.bounced.is_empty() {
            self.bounced = Vec::new();
        }
    }
}

/// One held outbox entry: not on a stream yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldEntry<I> {
    /// The key whose command made it (`None`: not known).
    pub src: Option<Key>,
    /// The destination key and its DC.
    pub to: KeyAt,
    /// The group it goes to (`None`: not known; the leader's map says).
    pub group: Option<GroupId>,
    /// It bounced, with nothing older of its key: it opens the key at the
    /// destination again (`StreamEntry::unblocks`).
    pub unblocks: bool,
    /// What to do.
    pub item: I,
}

impl<I> HeldEntry<I> {
    /// The tally slot of this entry.
    pub(crate) fn dst(&self) -> Dst {
        (self.to.dc, self.group.unwrap_or(UNKNOWN_GROUP))
    }
}

/// The held entries of one key, in the order they must leave: first the
/// ones that bounced (in stream order), then what a `Requeue` left of them,
/// then the ones held when they were made or requeued. A bounced entry is
/// always older than every entry held behind its key, so it goes in front of
/// them (order).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Held<I> {
    /// For a `Src` key: the group the unit came from (asked whether it is
    /// drained). `None` for `Dst` keys, and once it is: a `Requeue` moved
    /// the first entries, the rest goes too.
    pub from: Option<GroupId>,
    /// For a `Src` key: `(crc, len)` of the export imported last, the base
    /// or its delta (`State::imported`).
    pub object: Option<(u32, u64)>,
    /// Bounced entries, in stream order.
    pub bounced: VecDeque<HeldEntry<I>>,
    /// What the last `Requeue` had no room for, or had to hold again.
    /// Entries it moved may bounce again: those go into `bounced`, before
    /// these.
    pub next: VecDeque<HeldEntry<I>>,
    /// Entries held when made or requeued, in order.
    pub later: VecDeque<HeldEntry<I>>,
    /// Per stream its bounced entries came back from: the stream's last
    /// sequence when the bounce was recorded. Entries up to it for these
    /// keys may still be on the way (the destination bounces them too):
    /// the key is requeued only once each is consumed, so they come back
    /// in front of `later` first.
    pub wait: Vec<(StreamKey, StreamSeq)>,
}

impl<I> Default for Held<I> {
    fn default() -> Self {
        Self { from: None, object: None, bounced: VecDeque::new(), next: VecDeque::new(), later: VecDeque::new(), wait: Vec::new() }
    }
}

impl<I> Held<I> {
    /// The entries in the order they leave.
    pub fn iter(&self) -> impl Iterator<Item = &HeldEntry<I>> {
        self.bounced.iter().chain(&self.next).chain(&self.later)
    }

    /// Number of entries.
    pub(crate) fn len(&self) -> usize {
        self.bounced.len() + self.next.len() + self.later.len()
    }

    /// Take the first `max` entries out.
    pub(crate) fn take(&mut self, max: usize) -> Vec<HeldEntry<I>> {
        let mut out = Vec::with_capacity(max.min(self.len()));
        for q in [&mut self.bounced, &mut self.next, &mut self.later] {
            let n = q.len().min(max - out.len());
            out.extend(q.drain(..n));
            fit_queue(q);
        }
        out
    }

    /// After a `Requeue` took entries out: `again` had to be held again, in
    /// front of what is left. O(`again`), unless a second long run bounced
    /// since the last `Requeue`.
    pub(crate) fn put_back(&mut self, again: VecDeque<HeldEntry<I>>) {
        let mut front = std::mem::take(&mut self.bounced);
        if front.is_empty() {
            front = std::mem::take(&mut self.next);
        } else {
            front.append(&mut self.next);
        }
        for e in again.into_iter().rev() {
            front.push_front(e);
        }
        self.next = front;
    }
}

/// See `OutStream::fit`.
fn fit_queue<T>(q: &mut VecDeque<T>) {
    if q.is_empty() {
        if q.capacity() > 0 {
            *q = VecDeque::new();
        }
    } else if q.len().saturating_mul(4) < q.capacity() {
        q.shrink_to(q.len().saturating_mul(2));
    }
}

/// A frozen unit's freeze (`Streams::marks`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mark {
    /// The epoch of the move that froze it, the newest one if several did.
    pub epoch: u64,
    /// The stream positions it had sequenced when it froze (raised when its
    /// held entries are requeued). It is drained here once every one is
    /// consumed and it has no held entry.
    pub at: Vec<(StreamKey, StreamSeq)>,
}

/// Every delivery stream of the group, and what waits outside them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Streams<I> {
    /// Streams from this group, one per destination group (encoded in key order).
    pub out: FastMap<StreamKey, OutStream<I>>,
    /// Streams into this group, one per source group (encoded in key order).
    pub inbound: FastMap<StreamKey, InStream<I>>,
    /// Held entries by key.
    pub held: BTreeMap<HeldKey, Held<I>>,
    /// Per destination key: the DC and group whose stream got its latest
    /// entry, and that entry's sequence; or the DC it is held for
    /// (sequence 0). Until it is consumed the key's entries go
    /// nowhere else, so two streams never carry entries for one key at
    /// once. Positions consumed and not held are dead, until `prune` drops
    /// them. A snapshot has them too: one can matter again before that, and
    /// must come out the same everywhere.
    pub pending: Positions,
    /// Per frozen unit: the freeze it stands under.
    pub marks: BTreeMap<MoveUnit, Mark>,
    /// Entries destinations consumed since the last prune: each may have
    /// left a dead position.
    pub consumed: u64,
    /// When the last prune was.
    pub pruned_at: LogTime,
    /// Keys in every inbound stream's `blocked` (derived, for RAM).
    pub blocked_keys: usize,
    /// This group's source epoch (`StreamEpoch::Start`): frames carry it,
    /// and only an acknowledgement of it counts.
    pub epoch: SourceEpoch,
    /// Every group known here as restored, and the one that replaced it
    /// (`rename`). Its streams have the new name, whatever a leader still
    /// believes: a second stream to the old one would never be consumed.
    pub replaced: BTreeMap<GroupId, GroupId>,
}

impl<I> Default for Streams<I> {
    fn default() -> Self {
        Self {
            out: FastMap::default(),
            inbound: FastMap::default(),
            held: BTreeMap::new(),
            pending: Positions::default(),
            marks: BTreeMap::new(),
            consumed: 0,
            pruned_at: LogTime(0),
            blocked_keys: 0,
            epoch: 0,
            replaced: BTreeMap::new(),
        }
    }
}

/// Smallest encoded held entry besides its item: src option 1, key at 11,
/// group option 1, unblocks 1.
const HELD_SHELL_MIN: usize = 14;

/// True if stream `k` has group `g` at either end.
#[inline]
fn names_group(k: &StreamKey, g: GroupId) -> bool {
    k.src_group == g || k.dst_group == g
}

/// Stream `k` with group `from` replaced by `to` at either end.
fn renamed(mut k: StreamKey, from: GroupId, to: GroupId) -> StreamKey {
    if k.src_group == from {
        k.src_group = to;
    }
    if k.dst_group == from {
        k.dst_group = to;
    }
    k
}

/// The stream from `me` to `(dc, group)`.
pub fn stream_key(me: Dst, dc: DcId, group: GroupId) -> StreamKey {
    StreamKey { src_dc: me.0, src_group: me.1, dst_dc: dc, dst_group: group }
}

impl<I> Streams<I> {
    /// True if outbox stream `key` has not consumed `seq` yet.
    pub(crate) fn live(&self, key: &StreamKey, seq: StreamSeq) -> bool {
        self.out.get(key).is_some_and(|s| s.applied < seq)
    }

    /// True while entries a bounce of `h` waits for are not all consumed
    /// (see `Held::wait`): the key is not requeued yet.
    #[inline]
    pub(crate) fn waits(&self, h: &Held<I>) -> bool {
        h.wait.iter().any(|(k, seq)| self.live(k, *seq))
    }

    /// Inbound stream `stream` bounced an entry for `b` at `now`: later
    /// ones for `b` bounce too until one marked `unblocks` arrives.
    pub fn block(&mut self, stream: StreamKey, b: Key, now: LogTime) {
        if self.inbound.entry(stream).or_default().blocked.insert(b, now).is_none() {
            self.blocked_keys += 1;
        }
    }

    /// `b` takes entries on inbound stream `stream` again.
    pub fn unblock(&mut self, stream: StreamKey, b: Key) {
        if self.inbound.get_mut(&stream).is_some_and(|s| s.blocked.remove(&b).is_some()) {
            self.blocked_keys = self.blocked_keys.saturating_sub(1);
        }
    }

    /// True if inbound stream `stream` bounces every entry for `b`.
    pub fn is_blocked(&self, stream: &StreamKey, b: Key) -> bool {
        self.inbound.get(stream).is_some_and(|s| !s.blocked.is_empty() && s.blocked.contains_key(&b))
    }

    /// True if a stream, held entry, pending position or mark names group
    /// `g` (`StreamEpoch::Retarget` would change something). O(streams,
    /// held keys, pending positions and marks): the leader checks once per
    /// restored group it learns of.
    pub fn names(&self, g: GroupId) -> bool {
        let key = |k: &StreamKey| names_group(k, g);
        self.out.keys().any(key)
            || self.inbound.keys().any(key)
            || self.pending.names(g)
            || self.marks.values().flat_map(|m| &m.at).any(|(k, _)| key(k))
            || self.held.values().any(|h| h.from == Some(g) || h.wait.iter().any(|(k, _)| key(k)) || h.iter().any(|e| e.group == Some(g)))
    }

    /// Every place these streams name group `from` names `to` instead
    /// (`StreamEpoch::Retarget`; `Outbox::adopt`). Streams keep their
    /// sequences, marks, epochs and entries. Renamed outbox streams with
    /// entries not consumed yet are added to `moved`.
    /// Nothing changes if a new stream name is taken already. O(state).
    pub(crate) fn rename(&mut self, from: GroupId, to: GroupId, moved: &mut Vec<(StreamKey, StreamSeq)>) -> Result<(), &'static str> {
        let out: Vec<StreamKey> = self.out.keys().filter(|k| names_group(k, from)).copied().collect();
        let inbound: Vec<StreamKey> = self.inbound.keys().filter(|k| names_group(k, from)).copied().collect();
        if out.iter().any(|k| self.out.contains_key(&renamed(*k, from, to))) || inbound.iter().any(|k| self.inbound.contains_key(&renamed(*k, from, to))) {
            return Err("a stream with the new group exists already");
        }
        // In key order: the leader learns of the moved streams in a
        // deterministic order.
        let mut out = out;
        out.sort_unstable();
        for k in out {
            if let Some(s) = self.out.remove(&k) {
                let k = renamed(k, from, to);
                if s.last > s.applied {
                    moved.push((k, s.last));
                }
                self.out.insert(k, s);
            }
        }
        for k in inbound {
            if let Some(s) = self.inbound.remove(&k) {
                self.inbound.insert(renamed(k, from, to), s);
            }
        }
        self.pending.rename(from, to);
        for (k, _) in self.marks.values_mut().flat_map(|m| &mut m.at) {
            *k = renamed(*k, from, to);
        }
        for h in self.held.values_mut() {
            if h.from == Some(from) {
                h.from = Some(to);
            }
            for (k, _) in &mut h.wait {
                *k = renamed(*k, from, to);
            }
            for e in h.bounced.iter_mut().chain(&mut h.next).chain(&mut h.later) {
                if e.group == Some(from) {
                    e.group = Some(to);
                }
            }
        }
        for g in self.replaced.values_mut().filter(|g| **g == from) {
            *g = to;
        }
        self.replaced.insert(from, to);
        Ok(())
    }

    /// Drop the blocks at `now` of keys that left (`left`) and did not
    /// bounce for `BLOCK_KEEP_MS`, unless their entry is still kept
    /// (`InStream::bounced`): a source restored without the record gets it
    /// back, and may have later ones for the key. O(blocked keys).
    pub(crate) fn prune_blocked(&mut self, now: LogTime, left: impl Fn(Key) -> bool) {
        if self.blocked_keys == 0 {
            return;
        }
        let old = now.minus_ms(BLOCK_KEEP_MS);
        for InStream { blocked, bounced, .. } in self.inbound.values_mut() {
            blocked.retain(|k, at| *at > old || !left(*k) || bounced.iter().any(|e| e.key == *k));
        }
        self.recount_blocked();
    }

    /// Recount `blocked_keys` after inbound streams were dropped or
    /// decoded. O(inbound streams).
    pub(crate) fn recount_blocked(&mut self) {
        self.blocked_keys = self.inbound.values().map(|s| s.blocked.len()).sum();
    }

    /// The group of `to`'s DC that has not consumed the key's latest entry
    /// yet (`None`: free to go to any). `me` is this group.
    pub(crate) fn pending_on(&self, me: Dst, to: KeyAt) -> Option<GroupId> {
        let (dc, g, seq) = self.pending.get(to.key)?;
        (*dc == to.dc && self.live(&stream_key(me, *dc, *g), *seq)).then_some(*g)
    }

    /// Where the key's latest entry is, if that is on its way to another DC
    /// than `to.dc` (then with its group), or held for one.
    pub(crate) fn unfinished_elsewhere(&self, me: Dst, to: KeyAt) -> Option<(DcId, Option<GroupId>)> {
        let (dc, g, seq) = self.pending.get(to.key).filter(|(dc, ..)| *dc != to.dc)?;
        if self.live(&stream_key(me, *dc, *g), *seq) {
            return Some((*dc, Some(*g)));
        }
        self.holds(KeyAt { key: to.key, dc: *dc }).then_some((*dc, None))
    }

    /// An entry for `to` waits: until it is consumed the key's entries go to
    /// that DC. An unfinished position is kept (it is in the same DC: see
    /// `Outbox::place`).
    pub(crate) fn note_held(&mut self, me: Dst, to: KeyAt, group: Option<GroupId>) {
        if !self.pending.get(to.key).is_some_and(|at| self.unfinished(me, to.key, *at)) {
            self.pending.insert(to.key, (to.dc, group.unwrap_or(GroupId(0)), StreamSeq(0)));
        }
    }

    /// True if entries wait under the key at `at`, or under its vshard.
    fn holds(&self, at: KeyAt) -> bool {
        !self.held.is_empty()
            && [MoveUnit::Key(at.key), MoveUnit::VShard(at.key.vshard())].iter().any(|u| self.held.contains_key(&HeldKey::Dst(at.dc, *u)))
    }

    /// True if the position of `key` still matters.
    fn unfinished(&self, me: Dst, key: Key, (dc, g, seq): (DcId, GroupId, StreamSeq)) -> bool {
        self.live(&stream_key(me, dc, g), seq) || self.holds(KeyAt { key, dc })
    }

    /// Estimated RAM of the stream maps, held lists and marks, without the
    /// entries (counted with `entry_ram` / `held_ram`) and queue slack.
    /// O(1).
    pub fn fixed_ram(&self) -> usize {
        let out = hash_entry_bytes(std::mem::size_of::<(StreamKey, OutStream<I>)>());
        let inb = hash_entry_bytes(std::mem::size_of::<(StreamKey, InStream<I>)>());
        let held = btree_entry_bytes(std::mem::size_of::<(HeldKey, Held<I>)>());
        let marks = btree_entry_bytes(std::mem::size_of::<(MoveUnit, Mark)>());
        let blocked = btree_entry_bytes(std::mem::size_of::<(Key, LogTime)>());
        // One wait position per held key (a key rarely has more).
        let wait = std::mem::size_of::<(StreamKey, StreamSeq)>();
        self.out.len() * out
            + self.inbound.len() * inb
            + self.pending.ram()
            + self.held.len() * (held + wait)
            + self.blocked_keys * blocked
            + self.marks.len() * marks
    }

    /// Drop what no longer matters: consumed marks, and consumed `pending`
    /// positions if a walk over them is due (`prune_due`; returned).
    /// `me` is this group, `held` the held entries. Run by every `Slice`.
    pub(crate) fn prune(&mut self, me: Dst, held: u64, now: LogTime) -> bool {
        let out = &self.out;
        let live = |k: &StreamKey, seq: StreamSeq| out.get(k).is_some_and(|s| s.applied < seq);
        for m in self.marks.values_mut() {
            m.at.retain(|(k, seq)| live(k, *seq));
        }
        if !self.prune_due(held, now) {
            return false;
        }
        self.consumed = 0;
        self.pruned_at = now;
        #[cfg(any(test, feature = "testkit"))]
        POSITIONS_WALKED.set(POSITIONS_WALKED.get() + self.pending.len());
        let mut pending = std::mem::take(&mut self.pending);
        pending.retain(|k, at| self.unfinished(me, k, *at));
        self.pending = pending;
        true
    }

    /// True if walking every position, held entry and blocked key pays at
    /// `now`: once about as many entries were consumed as it looks at.
    /// While a destination is away all of them stay, and walking them at
    /// each slice would cost more the longer it lasts. Decided by
    /// replicated state alone: a dead position still counts until it goes.
    fn prune_due(&self, held: u64, now: LogTime) -> bool {
        let walk = (self.pending.len() as u64).saturating_add(self.blocked_keys as u64).saturating_add(held);
        walk <= self.consumed.saturating_mul(2).saturating_add(PRUNE_FREE) || now >= self.pruned_at.plus_ms(PRUNE_EVERY_MS)
    }

    /// The units held entries may be of: `None` if one's source key is not
    /// known (any unit). O(held entries).
    pub(crate) fn held_sources(held: &BTreeMap<HeldKey, Held<I>>) -> Option<FastSet<MoveUnit>> {
        let mut units = FastSet::default();
        for e in held.values().flat_map(Held::iter) {
            let src = e.src?;
            units.insert(MoveUnit::Key(src));
            units.insert(MoveUnit::VShard(src.vshard()));
        }
        Some(units)
    }

    /// Encoding (snapshots) without `pending`, which is long and goes in
    /// pieces (`Positions::put_some`). Maps in key order.
    pub(crate) fn encode_short<C: ItemCodec<Item = I>>(&self, out: &mut Vec<u8>) {
        let mut keys: Vec<&StreamKey> = self.out.keys().collect();
        keys.sort_unstable();
        put_len(out, keys.len());
        for k in keys {
            put_stream_key(out, *k);
            self.out[k].encode::<C>(out);
        }
        let mut keys: Vec<&StreamKey> = self.inbound.keys().collect();
        keys.sort_unstable();
        put_len(out, keys.len());
        for k in keys {
            let s = &self.inbound[k];
            put_stream_key(out, *k);
            put_u64(out, s.applied.0);
            put_vec(out, &s.bounced, put_entry::<C>);
            put_option(out, &s.drop_at, |o, (seq, at)| {
                put_u64(o, seq.0);
                put_time(o, *at);
            });
            put_len(out, s.blocked.len());
            for (b, at) in &s.blocked {
                put_key(out, *b);
                put_time(out, *at);
            }
            put_u128(out, s.epoch);
        }
        put_len(out, self.held.len());
        for (k, h) in &self.held {
            put_held_key(out, *k);
            put_option(out, &h.from, |o, g| put_u64(o, g.0));
            put_option(out, &h.object, |o, (crc, len)| {
                put_u32(o, *crc);
                put_u64(o, *len);
            });
            for q in [&h.bounced, &h.next, &h.later] {
                put_len(out, q.len());
                for e in q {
                    put_held_entry::<C>(out, e);
                }
            }
            put_vec(out, &h.wait, |o, (k, seq)| {
                put_stream_key(o, *k);
                put_u64(o, seq.0);
            });
        }
        put_len(out, self.marks.len());
        for (unit, m) in &self.marks {
            put_unit(out, *unit);
            put_u64(out, m.epoch);
            put_vec(out, &m.at, |o, (k, seq)| {
                put_stream_key(o, *k);
                put_u64(o, seq.0);
            });
        }
        put_u64(out, self.consumed);
        put_time(out, self.pruned_at);
        put_u128(out, self.epoch);
        put_len(out, self.replaced.len());
        for (from, to) in &self.replaced {
            put_u64(out, from.0);
            put_u64(out, to.0);
        }
    }

    /// Read the streams (`encode_short`), items through `C`.
    pub(crate) fn decode_short<C: ItemCodec<Item = I>>(d: &mut Dec<'_>) -> Result<Self, DecodeError> {
        let mut s = Self::default();
        // Smallest encoded stream: key, last 8, applied 8, three counts 4.
        let n = d.len("out streams", STREAM_KEY_BYTES + 28)?;
        for _ in 0..n {
            let k = get_stream_key(d)?;
            s.out.insert(k, OutStream::decode::<C>(d)?);
        }
        // Key, applied 8, two counts 4, option 1, epoch 16.
        let n = d.len("in streams", STREAM_KEY_BYTES + 33)?;
        for _ in 0..n {
            let k = get_stream_key(d)?;
            let applied = StreamSeq(d.u64()?);
            let bounced = d.vec("bounced", ENTRY_SHELL_MIN + C::MIN_BYTES, get_entry::<C>)?;
            let drop_at = d.option(|d| Ok((StreamSeq(d.u64()?), get_time(d)?)))?;
            let blocked = d.vec("blocked", 17, |d| Ok((get_key(d)?, get_time(d)?)))?.into_iter().collect();
            let epoch = d.u128()?;
            s.inbound.insert(k, InStream { applied, bounced, drop_at, blocked, epoch });
        }
        s.recount_blocked();
        // Key 4, two options 1, three lists and `wait` 4.
        let n = d.len("held", 22)?;
        for _ in 0..n {
            let k = get_held_key(d)?;
            let from = d.option(|d| Ok(GroupId(d.u64()?)))?;
            let object = d.option(|d| Ok((d.u32()?, d.u64()?)))?;
            let mut entries = |what| Ok(d.vec(what, HELD_SHELL_MIN + C::MIN_BYTES, get_held_entry::<C>)?.into());
            let (bounced, next, later) = (entries("held bounced")?, entries("held next")?, entries("held later")?);
            let wait = d.vec("held wait", STREAM_KEY_BYTES + 8, |d| Ok((get_stream_key(d)?, StreamSeq(d.u64()?))))?;
            s.held.insert(k, Held { from, object, bounced, next, later, wait });
        }
        let n = d.len("marks", 15)?;
        for _ in 0..n {
            let unit = get_unit(d)?;
            let epoch = d.u64()?;
            let at = d.vec("mark list", STREAM_KEY_BYTES + 8, |d| Ok((get_stream_key(d)?, StreamSeq(d.u64()?))))?;
            s.marks.insert(unit, Mark { epoch, at });
        }
        s.consumed = d.u64()?;
        s.pruned_at = get_time(d)?;
        s.epoch = d.u128()?;
        s.replaced = d.vec("replaced groups", 16, |d| Ok((GroupId(d.u64()?), GroupId(d.u64()?))))?.into_iter().collect();
        Ok(s)
    }

    /// `encode_short`, then the positions (a few: they are one piece).
    #[cfg(any(test, feature = "testkit"))]
    pub fn encode<C: ItemCodec<Item = I>>(&self, out: &mut Vec<u8>) {
        self.encode_short::<C>(out);
        let mut pending = self.pending.clone();
        pending.snapshot_begin();
        pending.put_some(out);
    }

    /// Read back `encode`.
    #[cfg(any(test, feature = "testkit"))]
    pub fn decode<C: ItemCodec<Item = I>>(d: &mut Dec<'_>) -> Result<Self, DecodeError> {
        let mut s = Self::decode_short::<C>(d)?;
        s.pending.read_some(d)?;
        Ok(s)
    }
}

fn put_held_key(out: &mut Vec<u8>, k: HeldKey) {
    match k {
        HeldKey::Src(u) => {
            put_u8(out, 0);
            put_unit(out, u);
        }
        HeldKey::Dst(dc, u) => {
            put_u8(out, 1);
            put_u16(out, dc.0);
            put_unit(out, u);
        }
    }
}

fn get_held_key(d: &mut Dec<'_>) -> Result<HeldKey, DecodeError> {
    match d.u8()? {
        0 => Ok(HeldKey::Src(get_unit(d)?)),
        1 => Ok(HeldKey::Dst(DcId(d.u16()?), get_unit(d)?)),
        tag => Err(DecodeError::BadTag { what: "HeldKey", tag }),
    }
}

fn put_held_entry<C: ItemCodec>(out: &mut Vec<u8>, e: &HeldEntry<C::Item>) {
    put_option(out, &e.src, |o, k| put_key(o, *k));
    put_key_at(out, e.to);
    put_option(out, &e.group, |o, g| put_u64(o, g.0));
    put_bool(out, e.unblocks);
    C::put(&e.item, out);
}

fn get_held_entry<C: ItemCodec>(d: &mut Dec<'_>) -> Result<HeldEntry<C::Item>, DecodeError> {
    Ok(HeldEntry {
        src: d.option(get_key)?,
        to: get_key_at(d)?,
        group: d.option(|d| Ok(GroupId(d.u64()?)))?,
        unblocks: d.bool()?,
        item: C::get(d)?,
    })
}

/// One vshard as this group's log sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VShard {
    /// Served, frozen or imported.
    pub status: UnitStatus,
    /// Epoch of the last `Activate`/`Unfreeze` (or the export's, imported).
    pub epoch: u64,
    /// Keys of this vshard that moved to another DC, with their new home
    /// (deliveries for them bounce back to their source,
    /// whose ack names it).
    pub away: BTreeMap<Key, DcId>,
    /// An import made from the base of a live move, which its delta did not
    /// reach yet: what the source took after the base is missing.
    pub lacks_delta: bool,
}

impl VShard {
    /// A new vshard.
    pub fn new(status: UnitStatus, epoch: u64) -> Self {
        Self { status, epoch, away: BTreeMap::new(), lacks_delta: false }
    }

    /// Estimated RAM. O(1).
    pub fn fixed_ram(&self) -> usize {
        128 + self.away.len() * 32
    }

    /// Encoding (snapshots and exports).
    pub fn encode(&self, out: &mut Vec<u8>) {
        self.status.encode(out);
        put_u64(out, self.epoch);
        put_len(out, self.away.len());
        for (k, dc) in &self.away {
            put_key(out, *k);
            put_u16(out, dc.0);
        }
        put_bool(out, self.lacks_delta);
    }

    /// Read a vshard (`encode`).
    pub fn decode(d: &mut Dec<'_>) -> Result<Self, DecodeError> {
        let mut v = Self::new(UnitStatus::decode(d)?, d.u64()?);
        let n = d.len("away", 11)?;
        for _ in 0..n {
            let k = get_key(d)?;
            v.away.insert(k, DcId(d.u16()?));
        }
        v.lacks_delta = d.bool()?;
        Ok(v)
    }
}

/// Estimated RAM of one outbox entry in a stream.
pub fn entry_ram<I: Item>(e: &StreamEntry<I>) -> usize {
    std::mem::size_of::<OutEntry<I>>() + e.item.heap_bytes()
}

/// Estimated RAM of one held entry.
pub fn held_ram<I: Item>(e: &HeldEntry<I>) -> usize {
    std::mem::size_of::<HeldEntry<I>>() + e.item.heap_bytes()
}

/// True if key `src` belongs to `unit`.
pub(crate) fn unit_has(unit: MoveUnit, src: Key) -> bool {
    match unit {
        MoveUnit::VShard(v) => src.vshard() == v,
        MoveUnit::Key(b) => b == src,
    }
}

/// One stream entry for key 9 (test samples).
#[cfg(any(test, feature = "testkit"))]
pub fn entry<I>(seq: u64, item: I) -> StreamEntry<I> {
    StreamEntry { seq: StreamSeq(seq), key: Key::new(0, 9), item, unblocks: false }
}

/// One held entry for key 9 in DC 2 (test samples).
#[cfg(any(test, feature = "testkit"))]
pub fn held<I>(src: Option<u64>, group: Option<u64>, item: I) -> HeldEntry<I> {
    HeldEntry { src: src.map(|id| Key::new(0, id)), to: KeyAt { key: Key::new(0, 9), dc: DcId(2) }, group: group.map(GroupId), unblocks: false, item }
}

/// Group 1's streams with every part filled (out, spilled, inbound with a
/// bounced entry, held, pending, marks), each entry carrying `item`: the
/// sample the stream byte pins encode.
#[cfg(any(test, feature = "testkit"))]
pub fn pin_sample<I: Clone>(item: I) -> Streams<I> {
    const ME: Dst = (DcId(1), GroupId(1));
    let key = |dst: u64| stream_key(ME, DcId(2), GroupId(dst));
    let receipt = |seq: u64| entry(seq, item.clone());
    let held_entry = |src: Option<u64>, group: Option<u64>| held(src, group, item.clone());
    let mut s = Streams::<I>::default();
    let e = OutEntry { src: Some(Key::new(0, 1)), entry: receipt(1) };
    s.out.insert(key(2), OutStream { last: StreamSeq(1), applied: StreamSeq(0), spilled: VecDeque::new(), entries: vec![e].into(), epochs: Vec::new() });
    // A stream with spilled entries: 3-4 on disk (3 consumed), 5 in RAM.
    let at = WarmRef { group: GroupId(1), seg: LogIndex(9), offset: 8, len: 30 };
    let spilled = VecDeque::from([SpillRef { first: StreamSeq(3), last: StreamSeq(4), at }]);
    let e5 = OutEntry { src: None, entry: receipt(5) };
    let epochs = vec![(6, StreamSeq(4)), (8, StreamSeq(5))];
    s.out.insert(key(3), OutStream { last: StreamSeq(5), applied: StreamSeq(3), spilled, entries: vec![e5].into(), epochs });
    let inbound = StreamKey { src_dc: DcId(2), src_group: GroupId(7), dst_dc: DcId(1), dst_group: GroupId(1) };
    s.inbound.insert(inbound, InStream { applied: StreamSeq(4), bounced: vec![receipt(4)], epoch: 3, ..Default::default() });
    let mut h = Held::default();
    h.bounced.push_back(HeldEntry { unblocks: true, ..held_entry(Some(1), Some(3)) });
    h.next.push_back(held_entry(Some(2), None));
    h.later.push_back(held_entry(None, None));
    s.held.insert(HeldKey::Dst(DcId(2), MoveUnit::Key(Key::new(0, 9))), h);
    s.held.insert(HeldKey::Src(MoveUnit::VShard(VShardId(4))), Held { from: Some(GroupId(5)), object: Some((7, 90)), ..Held::default() });
    s.pending.insert(Key::new(0, 6), (DcId(2), GroupId(2), StreamSeq(1)));
    s.marks.insert(MoveUnit::VShard(VShardId(8)), Mark { epoch: 4, at: vec![(key(3), StreamSeq(5))] });
    s.consumed = 3;
    s.pruned_at = LogTime(70);
    s.epoch = 8;
    s
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tiny::{Note, Notes};

    const ME: Dst = (DcId(1), GroupId(1));

    fn key(dst: u64) -> StreamKey {
        stream_key(ME, DcId(2), GroupId(dst))
    }

    fn receipt(seq: u64) -> StreamEntry<Note> {
        entry(seq, Note(1))
    }

    fn held_entry(src: Option<u64>, group: Option<u64>) -> HeldEntry<Note> {
        held(src, group, Note(1))
    }

    fn sample() -> Streams<Note> {
        pin_sample(Note(1))
    }

    #[test]
    fn streams_encode_round_trip_and_tally() {
        let s = sample();
        let mut out = Vec::new();
        s.encode::<Notes>(&mut out);
        let mut d = Dec::new(&out);
        assert_eq!(Streams::decode::<Notes>(&mut d).unwrap(), s);
        assert!(d.finish().is_ok());
        let mut t = OutboxTally::default();
        t.count(&s);
        assert_eq!(t.ram((DcId(2), GroupId(2))), 1);
        assert_eq!(t.disk((DcId(2), GroupId(3))), 1);
        assert_eq!(t.held((DcId(2), GroupId(3))), 1);
        assert_eq!(t.held((DcId(2), UNKNOWN_GROUP)), 2, "held entries of no known group");
        assert_eq!(t.held_total(), 3);
        assert_eq!(t.segments_of(GroupId(1)), vec![LogIndex(9)]);
        assert!(s.fixed_ram() > 0);
        assert_eq!(s.held.values().map(Held::len).sum::<usize>(), 3);
    }

    #[test]
    fn bad_held_key_is_rejected() {
        let mut out = vec![9u8];
        put_unit(&mut out, MoveUnit::VShard(VShardId(1)));
        assert_eq!(get_held_key(&mut Dec::new(&out)), Err(DecodeError::BadTag { what: "HeldKey", tag: 9 }));
    }

    #[test]
    fn pending_routes_until_consumed_then_is_dropped() {
        let mut s = sample();
        let at = |id, dc| KeyAt { key: Key::new(0, id), dc: DcId(dc) };
        assert_eq!(s.pending_on(ME, at(6, 2)), Some(GroupId(2)));
        assert_eq!(s.pending_on(ME, at(6, 1)), None, "another DC");
        assert_eq!(s.unfinished_elsewhere(ME, at(6, 1)), Some((DcId(2), Some(GroupId(2)))));
        assert_eq!(s.unfinished_elsewhere(ME, at(6, 2)), None);
        assert_eq!(s.pending_on(ME, at(5, 2)), None, "never routed");
        // Group 3's stream consumed up to 3: a position at 2 is dead.
        s.pending.insert(Key::new(0, 7), (DcId(2), GroupId(3), StreamSeq(2)));
        assert_eq!((s.pending_on(ME, at(7, 2)), s.unfinished_elsewhere(ME, at(7, 1))), (None, None));
        let mut out = Vec::new();
        s.encode::<Notes>(&mut out);
        let back = Streams::decode::<Notes>(&mut Dec::new(&out)).unwrap();
        assert_eq!(back.pending, s.pending, "the dead position too");
        // Prune: the dead position goes, the live one and the live mark
        // stay.
        s.prune(ME, 0, LogTime(0));
        assert_eq!(s.pending.len(), 1);
        assert_eq!(s.marks[&MoveUnit::VShard(VShardId(8))].at.len(), 1);
        // Once consumed, the mark list empties.
        s.out.get_mut(&key(3)).unwrap().applied = StreamSeq(5);
        s.prune(ME, 0, LogTime(0));
        assert!(s.marks[&MoveUnit::VShard(VShardId(8))].at.is_empty());
    }

    #[test]
    fn stream_state_grows_with_groups_not_traffic() {
        // One stream per destination group however many vshards and
        // keys the entries were for; a thousand groups stay a thousand.
        let mut s = Streams::<Note>::default();
        for g in 1..=1000u64 {
            let seq = StreamSeq(g * 1000);
            s.out.insert(key(g), OutStream { last: seq, applied: seq, ..Default::default() });
            let inbound = StreamKey { src_dc: DcId(2), src_group: GroupId(g), dst_dc: DcId(1), dst_group: GroupId(1) };
            s.inbound.insert(inbound, InStream { applied: seq, bounced: Vec::new(), ..Default::default() });
        }
        let mut out = Vec::new();
        s.encode::<Notes>(&mut out);
        // Per group: an out stream (20 + 28) and an in stream (20 + 33).
        assert!(out.len() <= 1000 * 101 + 64, "{} bytes", out.len());
        assert!(s.fixed_ram() < 1000 * 512);
    }

    #[test]
    fn encoding_follows_key_order_not_insertion_order() {
        let build = |order: Vec<u64>| {
            let mut s = Streams::<Note>::default();
            for g in order {
                let seq = StreamSeq(g);
                s.out.insert(key(g * 7 % 51), OutStream { last: seq, applied: seq, ..Default::default() });
                let inbound = StreamKey { src_dc: DcId(2), src_group: GroupId(g), dst_dc: DcId(1), dst_group: GroupId(1) };
                s.inbound.insert(inbound, InStream { applied: seq, bounced: Vec::new(), ..Default::default() });
            }
            let mut out = Vec::new();
            s.encode::<Notes>(&mut out);
            (s, out)
        };
        let (a, ea) = build((1..=50).collect());
        let (b, eb) = build((1..=50).rev().collect());
        assert_eq!(a, b);
        assert_eq!(ea, eb);
        // A decoded copy encodes the same.
        let back = Streams::decode::<Notes>(&mut Dec::new(&ea)).unwrap();
        let mut again = Vec::new();
        back.encode::<Notes>(&mut again);
        assert_eq!(again, ea);
    }

    #[test]
    fn fully_acknowledged_streams_round_trip() {
        // Regression: several streams with no entries left encode to the
        // smallest size the decoder's size check allows.
        let mut s = Streams::<Note>::default();
        for g in 1..=3 {
            s.out.insert(key(g), OutStream { last: StreamSeq(2), applied: StreamSeq(2), ..Default::default() });
        }
        let mut out = Vec::new();
        s.encode::<Notes>(&mut out);
        let mut d = Dec::new(&out);
        assert_eq!(Streams::decode::<Notes>(&mut d).unwrap(), s);
        assert!(d.finish().is_ok());
    }

    #[test]
    fn queues_give_memory_back_as_entries_leave() {
        let entry = |i: u64| OutEntry { src: None, entry: receipt(i) };
        let mut s = OutStream::<Note>::default();
        for i in 1..=100 {
            s.entries.push_back(entry(i));
        }
        let full = s.entries.capacity();
        // Under a quarter: shrunk to about twice the length, order kept.
        s.entries.drain(..90);
        s.fit();
        assert!(s.entries.capacity() < full && s.entries.capacity() >= 10 && s.entries.capacity() <= 40);
        assert_eq!(s.entries.front().map(|e| e.entry.seq), Some(StreamSeq(91)));
        // Not below a quarter: unchanged (no copy per pop).
        let cap = s.entries.capacity();
        s.entries.pop_front();
        s.fit();
        assert_eq!(s.entries.capacity(), cap);
        // Empty: the buffer is freed; the slack counted in RAM goes with it.
        s.entries.push_back(entry(101));
        s.entries.clear();
        assert!(s.queue_slack() > 0);
        s.spilled.push_back(SpillRef { first: StreamSeq(1), last: StreamSeq(1), at: WarmRef::UNWRITTEN });
        s.spilled.clear();
        s.fit();
        assert_eq!((s.entries.capacity(), s.spilled.capacity(), s.queue_slack()), (0, 0, 0));
        // Fitting an untouched stream changes nothing.
        let mut idle = OutStream::<Note>::default();
        idle.fit();
        assert_eq!(idle, OutStream::default());
    }

    #[test]
    fn bad_outbox_is_rejected() {
        let decodes = |s: OutStream<Note>| {
            let mut out = Vec::new();
            s.encode::<Notes>(&mut out);
            OutStream::decode::<Notes>(&mut Dec::new(&out)).is_ok()
        };
        let s = |last: u64, applied: u64| OutStream { last: StreamSeq(last), applied: StreamSeq(applied), ..Default::default() };
        // Applied above last.
        assert!(!decodes(s(1, 2)));
        // Everything applied: nothing kept.
        assert!(decodes(s(3, 3)));
        // Entries above applied missing.
        assert!(!decodes(s(3, 1)));
        // Spilled ranges must start at or before applied + 1 and join up.
        let at = WarmRef { group: GroupId(1), seg: LogIndex(1), offset: 0, len: 1 };
        let r = |a: u64, b: u64| SpillRef { first: StreamSeq(a), last: StreamSeq(b), at };
        assert!(decodes(OutStream { spilled: vec![r(1, 2), r(3, 3)].into(), ..s(3, 1) }));
        assert!(!decodes(OutStream { spilled: vec![r(3, 3)].into(), ..s(3, 1) }));
        assert!(!decodes(OutStream { spilled: vec![r(1, 1), r(3, 3)].into(), ..s(3, 0) }));
        assert!(!decodes(OutStream { spilled: vec![r(1, 2)].into(), ..s(3, 0) }));
        // Epochs ascend with bases at most `last`, at most `EPOCHS_MAX`.
        let ep = |list: &[(u128, u64)]| OutStream { epochs: list.iter().map(|(e, b)| (*e, StreamSeq(*b))).collect(), ..s(3, 3) };
        assert!(decodes(ep(&[(2, 1), (5, 3)])));
        assert!(!decodes(ep(&[(5, 1), (2, 3)])), "epochs out of order");
        assert!(!decodes(ep(&[(2, 3), (5, 1)])), "bases going down");
        assert!(!decodes(ep(&[(2, 4)])), "a base above last");
        let many: Vec<(u128, u64)> = (1..=EPOCHS_MAX as u128 + 1).map(|e| (e, 3)).collect();
        assert!(!decodes(ep(&many)), "more than EPOCHS_MAX");
        assert!(decodes(ep(&many[..EPOCHS_MAX])));
    }

    #[test]
    fn tally_counts_destinations_over_the_cap_and_held_entries() {
        let (a, b) = ((DcId(1), GroupId(1)), (DcId(2), GroupId(1)));
        let mut t = OutboxTally::default();
        t.set_cap(2);
        t.add_ram(a, 2);
        assert!(!t.any_over(), "at the cap is not over");
        t.add_ram(a, 1);
        t.add_ram(b, 5);
        assert!(t.any_over() && t.is_over(a) && t.is_over(b));
        t.sub_ram(a, 1);
        assert!(!t.is_over(a) && t.any_over());
        // A larger cap: nobody is over; a smaller one: both again.
        t.set_cap(10);
        assert!(!t.any_over());
        t.set_cap(1);
        assert!(t.is_over(a) && t.is_over(b));
        t.sub_ram(a, 2);
        t.sub_ram(b, 9);
        t.sub_ram((DcId(3), GroupId(3)), 1);
        assert!(!t.any_over());
        assert_eq!(t.ram(a) + t.ram(b), 0);
        // Disk counts and segments.
        t.add_disk(a, 0);
        assert_eq!(t.disk(a), 0);
        t.add_disk(a, 4);
        t.sub_disk(a, 9);
        t.sub_disk(b, 1);
        assert_eq!(t.disk(a), 0);
        let r = |g: u64, seg: u64| SpillRef {
            first: StreamSeq(1),
            last: StreamSeq(1),
            at: WarmRef { group: GroupId(g), seg: LogIndex(seg), offset: 0, len: 1 },
        };
        t.add_seg(&r(1, 5));
        t.add_seg(&r(1, 5));
        t.add_seg(&r(1, 3));
        t.add_seg(&r(2, 4));
        assert_eq!(t.segments_of(GroupId(1)), vec![LogIndex(3), LogIndex(5)]);
        t.sub_seg(&r(1, 5));
        t.sub_seg(&r(1, 3));
        t.sub_seg(&r(1, 9));
        assert_eq!(t.segments_of(GroupId(1)), vec![LogIndex(5)]);
        assert_eq!(t.segments_of(GroupId(2)), vec![LogIndex(4)]);
        // Held entries: by the group they go to.
        let known = held_entry(None, Some(2));
        let unknown = held_entry(None, None);
        t.add_held(&known);
        t.add_held(&unknown);
        assert_eq!((t.held((DcId(2), GroupId(2))), t.held((DcId(2), UNKNOWN_GROUP)), t.held_total()), (1, 1, 2));
        t.sub_held(&known);
        t.sub_held(&unknown);
        t.sub_held(&unknown);
        assert_eq!((t.held((DcId(2), GroupId(2))), t.held_total()), (0, 0));
    }

    #[test]
    fn units_own_their_keys() {
        let b = Key::new(0, 5);
        assert!(unit_has(MoveUnit::Key(b), b));
        assert!(!unit_has(MoveUnit::Key(Key::new(0, 6)), b));
        assert!(unit_has(MoveUnit::VShard(b.vshard()), b));
        assert!(!unit_has(MoveUnit::VShard(VShardId(b.vshard().0.wrapping_add(1))), b));
    }

    #[test]
    fn vshard_encode_round_trip() {
        let mut v = VShard::new(UnitStatus::Frozen, 7);
        v.away.insert(Key::new(0, 5), DcId(3));
        let mut out = Vec::new();
        v.encode(&mut out);
        let mut d = Dec::new(&out);
        assert_eq!(VShard::decode(&mut d).unwrap(), v);
        assert!(d.finish().is_ok());
        assert!(v.fixed_ram() > 0);
    }
}
