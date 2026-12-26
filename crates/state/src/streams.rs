//! Delivery streams of one group and the move status of each
//! vshard it knows.
//!
//! Streams are group state, keyed by group pair: the outbox keeps one
//! stream per destination group, the destination keeps one applied mark
//! per source group. Nothing here moves with a vshard, so the stream state
//! grows with the number of groups, not with vshards or keys.
//!
//! Source side: an entry gets its stream position when its command
//! applies, unless it must wait; then it is *held* in the list of a
//! [`HeldKey`]. These are the lists, in the order an entry goes through them:
//! - `Src(unit)`: the unit was imported here and its old group has not yet
//!   delivered what it sequenced for it (the leader asks it, `Drained`). The
//!   list of its key comes before that of its vshard;
//! - `Dc(dc)`: entries for any key of a DC, once many wait there for a group
//!   that is not known (`apart_max`): the DC is away. They leave as those under
//!   `Dst` keys find their groups;
//! - `Dst(dc, VShard)`: the group of the vshard is not known, or an earlier
//!   entry is still on its way to the group that had it before;
//! - `Dst(dc, Key)`: an entry for that key bounced at its destination (the
//!   key was not served there), and its vshard had no list.
//!
//! Entries for one key arrive in the order they were made (those of a unit in
//! a `Src` list: in the order they leave it), as each list holds only later ones
//! than the next, and a stream the oldest:
//! - an entry goes on to a stream or to the back of a later list, never to an
//!   earlier one. If one from a `Dst` list cannot go on a stream yet, it goes
//!   back to its place in front of that list;
//! - one that bounces goes to a `Dst` list, in front, behind those that bounced
//!   before it. Nothing leaves the list until all that may bounce have
//!   (`Held::wait`);
//! - all of a key's entries held past the `Src` lists are for one DC, the one
//!   its position names (`Streams::pending`), and in one `Dst` list at most: its
//!   own if there is one, else its vshard's. If the key moved home they follow
//!   all at once or not at all.
//!
//! The leader puts held entries back on streams with `Requeue`, in order.
//!
//! Outbox spill: when the group has more than `outbox_ram_cap` (group
//! setting) entries in RAM, sequenced and held ones together, the next
//! `Slice` moves its longest lists into the segment, as outbox records. A
//! stream keeps only their positions (`SpillRef`) and reads them back in
//! order when it drains. A stream is then: spilled ranges, then RAM
//! entries, consecutive. Of a held key they are read back by the leader, and
//! the `Requeue` that puts them on streams carries them.

use std::collections::{BTreeMap, VecDeque};

use plinth_core::cmd::HeldKey;
use plinth_core::engine::{Item, StreamEntry};
use plinth_core::limits::DAY_MS;
use plinth_core::{KeyAt, Key, DcId, FastMap, FastSet, GroupId, LogIndex, LogTime, MoveUnit, SourceEpoch, StreamKey, StreamSeq, VShardId};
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
/// on disk and held, all in RAM, and spilled records per segment. Each entry
/// change is O(1).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OutboxTally {
    ram: FastMap<Dst, usize>,
    disk: FastMap<Dst, u64>,
    /// Held entries by the group they go to (`UNKNOWN_GROUP`: not known, or
    /// on disk).
    held: FastMap<Dst, u64>,
    /// Every held entry.
    held_total: u64,
    /// The held entries that are on disk.
    held_disk: u64,
    /// Spilled records per segment (any group's: an earlier leader's). A
    /// B-tree: listed by group (`segments_of`).
    segs: BTreeMap<(GroupId, LogIndex), usize>,
    /// The entries in RAM that a slice can move to disk: streams and all held
    /// RAM queues (`bounced`, `next`, `mid`, `later`).
    spillable: usize,
    /// The group's `outbox_ram_cap`.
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

    /// The held entries in RAM.
    pub(crate) fn held_in_ram(&self) -> u64 {
        self.held_total.saturating_sub(self.held_disk)
    }

    /// True if more entries are in RAM than the cap: the next slice moves
    /// some to disk.
    pub fn over_cap(&self) -> bool {
        self.spillable > self.cap
    }

    /// True once a slice moved enough of them: it leaves half the cap, so
    /// that the next slices have nothing to move for a while.
    pub(crate) fn spilled_enough(&self) -> bool {
        self.spillable <= self.cap / 2
    }

    /// Once this many entries for a DC wait for their groups to be known,
    /// new ones wait in the DC's queue (`HeldKey::Dc`), 1,024 at the default
    /// cap: lists of a few entries for each of its vshards would make small
    /// records on disk.
    pub(crate) fn apart_max(&self) -> u64 {
        (self.cap as u64 / 16).max(1)
    }

    /// A new cap (a settings change).
    pub fn set_cap(&mut self, cap: usize) {
        self.cap = cap;
    }

    pub(crate) fn add_ram(&mut self, dst: Dst, n: usize) {
        if n == 0 {
            return;
        }
        *self.ram.entry(dst).or_insert(0) += n;
        self.add_spillable(n);
    }

    pub(crate) fn sub_ram(&mut self, dst: Dst, n: usize) {
        self.sub_spillable(n);
        let Some(c) = self.ram.get_mut(&dst) else { return };
        *c = c.saturating_sub(n);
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

    /// `n` held entries more under `Held::later` (or, by `add_ram`, on
    /// streams).
    pub(crate) fn add_spillable(&mut self, n: usize) {
        self.spillable += n;
    }

    /// `n` held entries less under `Held::later`.
    pub(crate) fn sub_spillable(&mut self, n: usize) {
        self.spillable = self.spillable.saturating_sub(n);
    }

    /// One held entry more for `e`'s destination.
    pub(crate) fn add_held<I>(&mut self, e: &HeldEntry<I>) {
        self.add_held_to(e.dst(), 1);
    }

    /// One held entry less for `e`'s destination.
    pub(crate) fn sub_held<I>(&mut self, e: &HeldEntry<I>) {
        self.sub_held_to(e.dst());
    }

    /// `n` more held entries for `dc` on disk.
    pub(crate) fn add_held_disk(&mut self, dc: DcId, n: u64) {
        self.add_held_to((dc, UNKNOWN_GROUP), n);
        self.held_disk += n;
    }

    /// One held entry less for `dc` on disk.
    pub(crate) fn sub_held_disk(&mut self, dc: DcId) {
        self.sub_held_to((dc, UNKNOWN_GROUP));
        self.held_disk = self.held_disk.saturating_sub(1);
    }

    /// Move `n` held disk entries from `from` to `to` (`Outbox::rehome`).
    pub(crate) fn move_held_disk(&mut self, from: DcId, to: DcId, n: u64) {
        if n == 0 || from == to {
            return;
        }
        if let Some(c) = self.held.get_mut(&(from, UNKNOWN_GROUP)) {
            *c = c.saturating_sub(n);
            if *c == 0 {
                self.held.remove(&(from, UNKNOWN_GROUP));
            }
        }
        *self.held.entry((to, UNKNOWN_GROUP)).or_insert(0) += n;
    }

    fn add_held_to(&mut self, dst: Dst, n: u64) {
        *self.held.entry(dst).or_insert(0) += n;
        self.held_total += n;
    }

    fn sub_held_to(&mut self, dst: Dst) {
        if let Some(c) = self.held.get_mut(&dst) {
            *c = c.saturating_sub(1);
            if *c == 0 {
                self.held.remove(&dst);
            }
        }
        self.held_total = self.held_total.saturating_sub(1);
    }

    /// The spilled record `at` was written.
    pub(crate) fn add_seg(&mut self, at: &WarmRef) {
        *self.segs.entry((at.group, at.seg)).or_insert(0) += 1;
    }

    /// The spilled record `at` was forgotten.
    pub(crate) fn sub_seg(&mut self, at: &WarmRef) {
        let k = (at.group, at.seg);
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
                self.add_seg(&r.at);
            }
        }
        for h in s.held.values() {
            h.iter().for_each(|e| self.add_held(e));
            self.add_spillable(h.ram_len());
            for d in h.disks() {
                d.to.iter().for_each(|(dc, n)| self.add_held_disk(*dc, *n));
                d.records.iter().for_each(|r| self.add_seg(&r.at));
            }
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
    /// Most held entries one `Requeue` moves in this thread, for tests of what
    /// happens between two parts.
    pub static REQUEUE_PART: std::cell::Cell<usize> = const { std::cell::Cell::new(crate::outbox::REQUEUE_MAX) };
    /// Records of held entries put back on streams in this thread.
    pub static RECORDS_BACK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Outbox entries the snapshots of this thread wrote.
    pub static ENTRIES_ENCODED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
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

/// A record of held entries in a warm segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeldSpill {
    /// The outbox record.
    pub at: WarmRef,
    /// Its entries.
    pub entries: u32,
}

/// The held entries of one key that are on disk. Each lost its group: it is
/// found again once the entry is back.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HeldDisk {
    /// The records, oldest first.
    pub records: VecDeque<HeldSpill>,
    /// Their entries by the DC they go to.
    pub to: BTreeMap<DcId, u64>,
    /// Their entries by the vshard of the key that made them (`None`: not
    /// known).
    pub made_by: BTreeMap<Option<VShardId>, u64>,
}

impl HeldDisk {
    /// Number of entries.
    pub(crate) fn len(&self) -> u64 {
        self.to.values().sum()
    }

    /// `e` is in the last record.
    pub(crate) fn add<I>(&mut self, e: &HeldEntry<I>) {
        *self.to.entry(e.to.dc).or_insert(0) += 1;
        *self.made_by.entry(e.src.map(|k| k.vshard())).or_insert(0) += 1;
    }

    /// `e` was read back.
    pub(crate) fn remove<I>(&mut self, e: &HeldEntry<I>) {
        count_down(&mut self.to, e.to.dc);
        count_down(&mut self.made_by, e.src.map(|k| k.vshard()));
    }

    /// Append all records and totals of `other` onto the back of `self`,
    /// leaving `other` empty.
    pub(crate) fn append(&mut self, other: &mut Self) {
        self.records.append(&mut other.records);
        for (dc, n) in std::mem::take(&mut other.to) {
            *self.to.entry(dc).or_insert(0) += n;
        }
        for (v, n) in std::mem::take(&mut other.made_by) {
            *self.made_by.entry(v).or_insert(0) += n;
        }
    }

    /// True if entries of `unit` may be among them; `key` holds them. By
    /// vshard: which key of it made one is known only once it is back, but
    /// for the entries of one key alone.
    fn may_have(&self, key: &HeldKey, unit: MoveUnit) -> bool {
        match *key {
            HeldKey::Src(MoveUnit::Key(made_by)) => !self.records.is_empty() && unit_has(unit, made_by),
            _ => self.made_by.contains_key(&None) || self.made_by.contains_key(&Some(unit_vshard(unit))),
        }
    }

    fn encode(&self, out: &mut Vec<u8>) {
        put_len(out, self.records.len());
        for r in &self.records {
            r.at.encode(out);
            put_u32(out, r.entries);
        }
        put_len(out, self.to.len());
        for (dc, n) in &self.to {
            put_u16(out, dc.0);
            put_u64(out, *n);
        }
        put_len(out, self.made_by.len());
        for (v, n) in &self.made_by {
            put_option(out, v, |o, v| put_u16(o, v.0));
            put_u64(out, *n);
        }
    }

    fn decode(d: &mut Dec<'_>) -> Result<Self, DecodeError> {
        let s = Self {
            records: d.vec("held records", 32, |d| Ok(HeldSpill { at: WarmRef::decode(d)?, entries: d.u32()? }))?.into(),
            to: d.vec("held destinations", 10, |d| Ok((DcId(d.u16()?), d.u64()?)))?.into_iter().collect(),
            made_by: d.vec("held sources", 9, |d| Ok((d.option(|d| Ok(VShardId(d.u16()?)))?, d.u64()?)))?.into_iter().collect(),
        };
        let all: u64 = s.records.iter().map(|r| u64::from(r.entries)).sum();
        let total = |counts: &mut dyn Iterator<Item = &u64>| counts.fold(0u64, |sum, n| sum.saturating_add(*n));
        if total(&mut s.to.values()) != all || total(&mut s.made_by.values()) != all {
            return Err(DecodeError::Invalid("held records"));
        }
        Ok(s)
    }
}

/// One less for `k`; none left: gone.
fn count_down<K: Ord>(counts: &mut BTreeMap<K, u64>, k: K) {
    if let Some(n) = counts.get_mut(&k) {
        *n = n.saturating_sub(1);
        if *n == 0 {
            counts.remove(&k);
        }
    }
}

/// An intermediate run of held entries between `Held::next` and `Held::disk`,
/// kept when a spilled bounce wave starts requeuing while RAM entries follow it
/// and older spilled records wait in `Held::disk`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HeldMid<I> {
    /// Entries in RAM (spillable).
    Ram(VecDeque<HeldEntry<I>>),
    /// Spilled records on disk, with their own `to`/`made_by` totals.
    Disk(HeldDisk),
}

/// The held entries of one key, in the order they must leave: first the
/// ones that bounced (in stream order, spilled `bounced_disk` then `bounced`),
/// then what a `Requeue` left of them (`next` and any intermediate `mid` runs),
/// then those on disk (`disk`), then the ones held last when they were made or
/// requeued (`later`). A bounced entry is always older than every entry held
/// behind its key, so it goes in front of them (order).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Held<I> {
    /// For a `Src` key: the group the unit came from (asked whether it is
    /// drained). `None` for other keys.
    pub from: Option<GroupId>,
    /// For a `Src` key: `(crc, len)` of the export imported last, the base
    /// or its delta (`State::imported`).
    pub object: Option<(u32, u64)>,
    /// A `Requeue` moved the first entries. Of a `Src` key the rest goes
    /// too: its old group is drained.
    pub begun: bool,
    /// Spilled entries of the current bounce wave, oldest first (before `bounced`).
    pub bounced_disk: HeldDisk,
    /// Bounced entries in RAM, in stream order.
    pub bounced: VecDeque<HeldEntry<I>>,
    /// What the last `Requeue` had no room for, or had to hold again.
    /// Entries it moved may bounce again: those go into `bounced`, before
    /// these.
    pub next: VecDeque<HeldEntry<I>>,
    /// Intermediate runs between `next` and `disk` (always normalized:
    /// alternating non-empty `Disk`, `Ram`, starting with `Disk` and ending
    /// with `Ram`, empty whenever `disk` is empty).
    pub mid: VecDeque<HeldMid<I>>,
    /// Entries on disk, after `next` and `mid`.
    pub disk: HeldDisk,
    /// Entries held when made or requeued, in order.
    pub later: VecDeque<HeldEntry<I>>,
    /// The key is requeued only once each of these streams is consumed up to
    /// that sequence. One its bounced entries came back from: up to its last
    /// sequence when the bounce was recorded. Entries up to it for these keys
    /// may still be on the way (the destination bounces them too), and come
    /// back in front of `later` first. And the stream to another group that the
    /// entry before the first one here went on.
    pub wait: Vec<(StreamKey, StreamSeq)>,
}

impl<I> Default for Held<I> {
    fn default() -> Self {
        Self {
            from: None,
            object: None,
            begun: false,
            bounced_disk: HeldDisk::default(),
            bounced: VecDeque::new(),
            next: VecDeque::new(),
            mid: VecDeque::new(),
            disk: HeldDisk::default(),
            later: VecDeque::new(),
            wait: Vec::new(),
        }
    }
}

impl<I> Held<I> {
    /// The entries in RAM, in the order they leave.
    pub fn iter(&self) -> impl Iterator<Item = &HeldEntry<I>> {
        self.bounced
            .iter()
            .chain(&self.next)
            .chain(
                self.mid
                    .iter()
                    .filter_map(|p| match p {
                        HeldMid::Ram(q) => Some(q.iter()),
                        HeldMid::Disk(_) => None,
                    })
                    .flatten(),
            )
            .chain(&self.later)
    }

    /// Mutable iterator over every entry in RAM, in the order they leave.
    pub(crate) fn iter_mut(&mut self) -> impl Iterator<Item = &mut HeldEntry<I>> {
        self.bounced
            .iter_mut()
            .chain(&mut self.next)
            .chain(
                self.mid
                    .iter_mut()
                    .filter_map(|p| match p {
                        HeldMid::Ram(q) => Some(q.iter_mut()),
                        HeldMid::Disk(_) => None,
                    })
                    .flatten(),
            )
            .chain(&mut self.later)
    }

    /// Entries in RAM inside `mid`.
    pub(crate) fn mid_ram_len(&self) -> usize {
        self.mid
            .iter()
            .map(|p| match p {
                HeldMid::Ram(q) => q.len(),
                HeldMid::Disk(_) => 0,
            })
            .sum()
    }

    /// Every entry held in RAM.
    pub(crate) fn ram_len(&self) -> usize {
        self.bounced.len() + self.next.len() + self.mid_ram_len() + self.later.len()
    }

    /// Every disk section (`bounced_disk`, `mid` disk runs, and `disk`).
    pub(crate) fn disks(&self) -> impl Iterator<Item = &HeldDisk> {
        std::iter::once(&self.bounced_disk)
            .chain(self.mid.iter().filter_map(|p| match p {
                HeldMid::Disk(d) => Some(d),
                HeldMid::Ram(_) => None,
            }))
            .chain(std::iter::once(&self.disk))
    }

    /// Mutable iterator over every disk section (`bounced_disk`, `mid` disk runs, and `disk`).
    pub(crate) fn disks_mut(&mut self) -> impl Iterator<Item = &mut HeldDisk> {
        std::iter::once(&mut self.bounced_disk)
            .chain(self.mid.iter_mut().filter_map(|p| match p {
                HeldMid::Disk(d) => Some(d),
                HeldMid::Ram(_) => None,
            }))
            .chain(std::iter::once(&mut self.disk))
    }

    /// True if any entry of this held key is on disk.
    pub(crate) fn has_disk(&self) -> bool {
        !self.bounced_disk.records.is_empty() || !self.mid.is_empty() || !self.disk.records.is_empty()
    }

    /// Entries on disk across all disk sections.
    pub(crate) fn disk_len(&self) -> u64 {
        self.disks().map(HeldDisk::len).sum()
    }

    /// Total spilled records across all disk sections.
    pub(crate) fn disk_records_count(&self) -> usize {
        self.disks().map(|d| d.records.len()).sum()
    }

    /// True if any spilled record on disk may hold entries of `unit`.
    pub(crate) fn disk_may_have(&self, key: &HeldKey, unit: MoveUnit) -> bool {
        self.disks().any(|d| d.may_have(key, unit))
    }

    /// Those that leave before any on disk.
    pub(crate) fn front(&self) -> impl Iterator<Item = &HeldEntry<I>> {
        let ram_first = self.bounced_disk.records.is_empty();
        let no_disk = ram_first && self.mid.is_empty() && self.disk.records.is_empty();
        let bounced = if ram_first { self.bounced.len() } else { 0 };
        let next = if ram_first { self.next.len() } else { 0 };
        let later = if no_disk { self.later.len() } else { 0 };
        self.bounced.iter().take(bounced).chain(self.next.iter().take(next)).chain(self.later.iter().take(later))
    }

    /// The records that come next, if no entry in RAM does.
    pub(crate) fn next_records(&self) -> impl Iterator<Item = &HeldSpill> {
        let (records, n) = if !self.bounced_disk.records.is_empty() {
            (&self.bounced_disk.records, self.bounced_disk.records.len())
        } else if !self.bounced.is_empty() || !self.next.is_empty() {
            (&self.disk.records, 0)
        } else if let Some(HeldMid::Disk(d)) = self.mid.front() {
            (&d.records, d.records.len())
        } else {
            (&self.disk.records, self.disk.records.len())
        };
        records.iter().take(n)
    }

    /// Remove the first record returned by `next_records` and its `entries`
    /// from its `HeldDisk`, normalizing `mid` if a disk run emptied. Returns
    /// the popped record's `WarmRef`.
    pub(crate) fn pop_next_record(&mut self, entries: &[HeldEntry<I>]) -> Option<WarmRef> {
        let d = if !self.bounced_disk.records.is_empty() {
            &mut self.bounced_disk
        } else if let Some(HeldMid::Disk(d)) = self.mid.front_mut() {
            d
        } else {
            &mut self.disk
        };
        let popped = d.records.pop_front().map(|r| r.at);
        for e in entries {
            d.remove(e);
        }
        if matches!(self.mid.front(), Some(HeldMid::Disk(d)) if d.records.is_empty()) {
            self.mid.pop_front();
            self.normalize_mid();
        }
        popped
    }

    /// Nothing leaves before `stream` is consumed up to `seq` (`wait`).
    pub(crate) fn wait_for(&mut self, stream: StreamKey, seq: StreamSeq) {
        match self.wait.iter_mut().find(|(k, _)| *k == stream) {
            Some(w) => w.1 = w.1.max(seq),
            None => self.wait.push((stream, seq)),
        }
    }

    /// Number of entries, in RAM and on disk.
    pub(crate) fn len(&self) -> u64 {
        self.ram_len() as u64 + self.disk_len()
    }

    /// Take the first `max` entries out, but none past one on disk.
    pub(crate) fn take(&mut self, max: usize) -> Vec<HeldEntry<I>> {
        let mut out = Vec::new();
        if !self.bounced_disk.records.is_empty() {
            return out;
        }
        let all_in_ram = self.mid.is_empty() && self.disk.records.is_empty();
        for q in [Some(&mut self.bounced), Some(&mut self.next), all_in_ram.then_some(&mut self.later)].into_iter().flatten() {
            let n = q.len().min(max - out.len());
            out.extend(q.drain(..n));
            fit_queue(q);
        }
        out
    }

    /// Prepend `q` onto the front of `mid`, coalescing adjacent RAM runs.
    pub(crate) fn push_mid_ram_front(&mut self, mut q: VecDeque<HeldEntry<I>>) {
        if q.is_empty() {
            return;
        }
        if let Some(HeldMid::Ram(front)) = self.mid.front_mut() {
            q.append(front);
            *front = q;
        } else {
            self.mid.push_front(HeldMid::Ram(q));
        }
    }

    /// Prepend `d` onto the front of `mid`, coalescing adjacent disk runs.
    pub(crate) fn push_mid_disk_front(&mut self, mut d: HeldDisk) {
        if d.records.is_empty() {
            return;
        }
        if let Some(HeldMid::Disk(front)) = self.mid.front_mut() {
            d.append(front);
            *front = d;
        } else {
            self.mid.push_front(HeldMid::Disk(d));
        }
    }

    /// Append `q` onto the back of `mid`, coalescing adjacent RAM runs.
    fn push_mid_ram_back(&mut self, mut q: VecDeque<HeldEntry<I>>) {
        if q.is_empty() {
            return;
        }
        if let Some(HeldMid::Ram(back)) = self.mid.back_mut() {
            back.append(&mut q);
        } else {
            self.mid.push_back(HeldMid::Ram(q));
        }
    }

    /// Append `d` onto the back of `mid`, coalescing adjacent disk runs.
    fn push_mid_disk_back(&mut self, mut d: HeldDisk) {
        if d.records.is_empty() {
            return;
        }
        if let Some(HeldMid::Disk(back)) = self.mid.back_mut() {
            back.append(&mut d);
        } else {
            self.mid.push_back(HeldMid::Disk(d));
        }
    }

    /// Append every entry of `newer` behind `self`, preserving FIFO order and
    /// the `mid` invariant (`Outbox::rehome` when the target key already exists).
    pub(crate) fn append_back(&mut self, mut newer: Held<I>) {
        if newer.len() == 0 {
            for (stream, last) in newer.wait {
                self.wait_for(stream, last);
            }
            return;
        }
        if self.len() == 0 {
            let wait = std::mem::take(&mut self.wait);
            *self = newer;
            for (stream, last) in wait {
                self.wait_for(stream, last);
            }
            return;
        }
        let self_disk = std::mem::take(&mut self.disk);
        let self_later = std::mem::take(&mut self.later);
        self.push_mid_disk_back(self_disk);
        self.push_mid_ram_back(self_later);
        self.push_mid_disk_back(std::mem::take(&mut newer.bounced_disk));
        self.push_mid_ram_back(std::mem::take(&mut newer.bounced));
        self.push_mid_ram_back(std::mem::take(&mut newer.next));
        for part in std::mem::take(&mut newer.mid) {
            match part {
                HeldMid::Ram(q) => self.push_mid_ram_back(q),
                HeldMid::Disk(d) => self.push_mid_disk_back(d),
            }
        }
        self.disk = std::mem::take(&mut newer.disk);
        self.later = std::mem::take(&mut newer.later);
        self.normalize_mid();
        for (stream, last) in newer.wait {
            self.wait_for(stream, last);
        }
    }

    /// Restore the `mid` invariant: starts with `Disk` (front `Ram` folds into
    /// `next`), ends with `Ram` while `disk` is non-empty (back `Disk` folds
    /// into `disk`, back `Ram` folds into `later` when `disk` is empty).
    pub(crate) fn normalize_mid(&mut self) {
        loop {
            if matches!(self.mid.front(), Some(HeldMid::Ram(_))) {
                if let Some(HeldMid::Ram(mut q)) = self.mid.pop_front() {
                    self.next.append(&mut q);
                }
                continue;
            }
            if matches!(self.mid.back(), Some(HeldMid::Disk(_))) {
                if let Some(HeldMid::Disk(mut d)) = self.mid.pop_back() {
                    d.append(&mut self.disk);
                    self.disk = d;
                }
                continue;
            }
            if self.disk.records.is_empty() && matches!(self.mid.back(), Some(HeldMid::Ram(_))) {
                if let Some(HeldMid::Ram(mut q)) = self.mid.pop_back() {
                    q.append(&mut self.later);
                    self.later = q;
                }
                continue;
            }
            break;
        }
    }

    /// After a `Requeue` took entries out: `again` had to be held again, in
    /// front of what is left. Moves any remaining `bounced_disk`/`bounced`
    /// behind `bounced` so a subsequent re-bounce lands ahead of them.
    pub(crate) fn put_back(&mut self, again: VecDeque<HeldEntry<I>>) {
        if self.bounced_disk.records.is_empty() {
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
            return;
        }
        let old_next = std::mem::take(&mut self.next);
        let old_bounced = std::mem::take(&mut self.bounced);
        let old_bounced_disk = std::mem::take(&mut self.bounced_disk);
        self.push_mid_ram_front(old_next);
        self.push_mid_ram_front(old_bounced);
        self.push_mid_disk_front(old_bounced_disk);
        self.next = again;
        self.normalize_mid();
    }
}

/// See `OutStream::fit`.
pub(crate) fn fit_queue<T>(q: &mut VecDeque<T>) {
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

/// The units held entries may be of (`Streams::held_sources`).
#[derive(Default)]
pub(crate) struct HeldSources {
    /// Those of the entries in RAM, exactly.
    units: FastSet<MoveUnit>,
    /// The vshards of those on disk: any key of one.
    on_disk: FastSet<VShardId>,
}

impl HeldSources {
    pub(crate) fn may_have(&self, unit: &MoveUnit) -> bool {
        self.units.contains(unit) || self.on_disk.contains(&unit_vshard(*unit))
    }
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
pub(crate) const HELD_SHELL_MIN: usize = 14;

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
        if self.replaced.contains_key(&from) {
            return Ok(());
        }
        let mut to = to;
        for _ in 0..self.replaced.len() {
            match self.replaced.get(&to) {
                Some(&next) if next != to => to = next,
                _ => break,
            }
        }
        if from == to {
            return Err("a group does not retarget itself");
        }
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
            for e in h.iter_mut() {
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

    /// The stream to `to`'s DC that has not consumed the key's latest entry
    /// yet, and that entry's sequence (`None`: the next one is free to go to any
    /// group). `me` is this group.
    pub(crate) fn pending_on(&self, me: Dst, to: KeyAt) -> Option<(StreamKey, StreamSeq)> {
        let (dc, g, seq) = self.pending.get(to.key)?;
        let stream = stream_key(me, *dc, *g);
        (*dc == to.dc && self.live(&stream, *seq)).then_some((stream, *seq))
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

    /// True if entries wait under the key at `at`, or under its vshard, or
    /// may wait in the queue of its DC.
    fn holds(&self, at: KeyAt) -> bool {
        let under = |u| self.held.contains_key(&HeldKey::Dst(at.dc, u));
        !self.held.is_empty()
            && (under(MoveUnit::Key(at.key)) || under(MoveUnit::VShard(at.key.vshard())) || self.held.contains_key(&HeldKey::Dc(at.dc)))
    }

    /// True if every entry held for the key at `at` can move to another DC
    /// without leaving any behind in a mixed list: none in `Dc(dc)`, and none
    /// on disk under its vshard. Its own `Dst(dc, Key(k))` list holds only
    /// entries for `k` and moves whole (RAM and disk together).
    pub(crate) fn held_apart(&self, at: KeyAt) -> bool {
        let vshard_spilled = self.held.get(&HeldKey::Dst(at.dc, MoveUnit::VShard(at.key.vshard()))).is_some_and(Held::has_disk);
        !self.held.contains_key(&HeldKey::Dc(at.dc)) && !vshard_spilled
    }

    /// True if an entry held here is of `unit`, or may be, or if an unbegun
    /// source hold covering `unit` still waits for its previous group to drain.
    pub(crate) fn holds_of(&self, unit: MoveUnit) -> bool {
        self.held.iter().any(|(k, h)| {
            let waits_src = match *k {
                HeldKey::Src(MoveUnit::Key(b)) => !h.begun && unit_has(unit, b),
                HeldKey::Src(MoveUnit::VShard(v)) => !h.begun && unit_vshard(unit) == v,
                HeldKey::Dst(..) | HeldKey::Dc(_) => false,
            };
            waits_src || h.disk_may_have(k, unit) || h.iter().any(|e| e.src.is_none_or(|s| unit_has(unit, s)))
        })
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
    /// known (any unit). O(held entries in RAM).
    pub(crate) fn held_sources(held: &BTreeMap<HeldKey, Held<I>>) -> Option<HeldSources> {
        let mut sources = HeldSources::default();
        for (k, h) in held {
            if !h.begun {
                match *k {
                    HeldKey::Src(MoveUnit::Key(b)) => {
                        sources.units.insert(MoveUnit::Key(b));
                        sources.units.insert(MoveUnit::VShard(b.vshard()));
                    }
                    HeldKey::Src(MoveUnit::VShard(v)) => {
                        sources.on_disk.insert(v);
                    }
                    HeldKey::Dst(..) | HeldKey::Dc(_) => {}
                }
            }
            for e in h.iter() {
                let src = e.src?;
                sources.units.insert(MoveUnit::Key(src));
                sources.units.insert(MoveUnit::VShard(src.vshard()));
            }
            for v in h.disks().flat_map(|d| d.made_by.keys()) {
                sources.on_disk.insert((*v)?);
            }
        }
        Some(sources)
    }

    /// Encoding (snapshots) without `pending`, which is long and goes in
    /// pieces (`Positions::put_some`). Maps in key order.
    pub(crate) fn encode_short<C: ItemCodec<Item = I>>(&self, out: &mut Vec<u8>) {
        #[cfg(any(test, feature = "testkit"))]
        ENTRIES_ENCODED.set(
            ENTRIES_ENCODED.get() + self.out.values().map(|s| s.entries.len()).sum::<usize>() + self.held.values().map(|h| h.iter().count()).sum::<usize>(),
        );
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
            put_bool(out, h.begun);
            h.bounced_disk.encode(out);
            h.disk.encode(out);
            put_len(out, h.mid.len());
            for part in &h.mid {
                match part {
                    HeldMid::Ram(q) => {
                        put_u8(out, 0);
                        put_len(out, q.len());
                        for e in q {
                            put_held_entry::<C>(out, e);
                        }
                    }
                    HeldMid::Disk(d) => {
                        put_u8(out, 1);
                        d.encode(out);
                    }
                }
            }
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
        // Key 3, two options and a bool 1, eleven counts 4.
        let n = d.len("held", 50)?;
        for _ in 0..n {
            let k = get_held_key(d)?;
            let from = d.option(|d| Ok(GroupId(d.u64()?)))?;
            let object = d.option(|d| Ok((d.u32()?, d.u64()?)))?;
            let (begun, bounced_disk, disk) = (d.bool()?, HeldDisk::decode(d)?, HeldDisk::decode(d)?);
            let mid: VecDeque<HeldMid<I>> = d
                .vec("held mid", 5, |d| match d.u8()? {
                    0 => {
                        let q: VecDeque<_> = d.vec("held mid ram", HELD_SHELL_MIN + C::MIN_BYTES, get_held_entry::<C>)?.into();
                        if q.is_empty() {
                            return Err(DecodeError::Invalid("empty held mid ram"));
                        }
                        Ok(HeldMid::Ram(q))
                    }
                    1 => {
                        let md = HeldDisk::decode(d)?;
                        if md.records.is_empty() {
                            return Err(DecodeError::Invalid("empty held mid disk"));
                        }
                        Ok(HeldMid::Disk(md))
                    }
                    tag => Err(DecodeError::BadTag { what: "HeldMid", tag }),
                })?
                .into();
            let mut entries = |what| Ok(d.vec(what, HELD_SHELL_MIN + C::MIN_BYTES, get_held_entry::<C>)?.into());
            let (bounced, next, later) = (entries("held bounced")?, entries("held next")?, entries("held later")?);
            let wait = d.vec("held wait", STREAM_KEY_BYTES + 8, |d| Ok((get_stream_key(d)?, StreamSeq(d.u64()?))))?;
            let valid_mid = mid.is_empty()
                || (!disk.records.is_empty()
                    && mid.len() % 2 == 0
                    && mid.iter().enumerate().all(|(i, p)| matches!((i % 2, p), (0, HeldMid::Disk(_)) | (1, HeldMid::Ram(_)))));
            if !valid_mid {
                return Err(DecodeError::Invalid("held mid order"));
            }
            s.held.insert(k, Held { from, object, begun, bounced_disk, bounced, next, mid, disk, later, wait });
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
        HeldKey::Dc(dc) => {
            put_u8(out, 2);
            put_u16(out, dc.0);
        }
    }
}

fn get_held_key(d: &mut Dec<'_>) -> Result<HeldKey, DecodeError> {
    match d.u8()? {
        0 => Ok(HeldKey::Src(get_unit(d)?)),
        1 => Ok(HeldKey::Dst(DcId(d.u16()?), get_unit(d)?)),
        2 => Ok(HeldKey::Dc(DcId(d.u16()?))),
        tag => Err(DecodeError::BadTag { what: "HeldKey", tag }),
    }
}

pub(crate) fn put_held_entry<C: ItemCodec>(out: &mut Vec<u8>, e: &HeldEntry<C::Item>) {
    put_option(out, &e.src, |o, k| put_key(o, *k));
    put_key_at(out, e.to);
    put_option(out, &e.group, |o, g| put_u64(o, g.0));
    put_bool(out, e.unblocks);
    C::put(&e.item, out);
}

pub(crate) fn get_held_entry<C: ItemCodec>(d: &mut Dec<'_>) -> Result<HeldEntry<C::Item>, DecodeError> {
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

/// `unit`'s vshard, or its key's.
pub(crate) fn unit_vshard(unit: MoveUnit) -> VShardId {
    match unit {
        MoveUnit::VShard(v) => v,
        MoveUnit::Key(k) => k.vshard(),
    }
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
    let spilled = HeldSpill { at: WarmRef { offset: 38, ..at }, entries: 2 };
    let disk = HeldDisk { records: vec![spilled].into(), to: BTreeMap::from([(DcId(3), 2)]), made_by: BTreeMap::from([(None, 1), (Some(VShardId(4)), 1)]) };
    s.held.insert(HeldKey::Dc(DcId(3)), Held { begun: true, disk, ..Held::default() });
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
        assert_eq!(t.held((DcId(3), UNKNOWN_GROUP)), 2, "those on disk");
        assert_eq!((t.held_total(), t.held_in_ram()), (5, 3));
        assert_eq!(t.segments_of(GroupId(1)), vec![LogIndex(9)]);
        assert!(s.fixed_ram() > 0);
        assert_eq!(s.held.values().map(Held::len).sum::<u64>(), 5);
    }

    #[test]
    fn bad_held_key_is_rejected() {
        let mut out = vec![9u8];
        put_unit(&mut out, MoveUnit::VShard(VShardId(1)));
        assert_eq!(get_held_key(&mut Dec::new(&out)), Err(DecodeError::BadTag { what: "HeldKey", tag: 9 }));
    }

    #[test]
    fn held_records_with_other_counts_are_rejected() {
        let queue = |s: &mut Streams<Note>| s.held.remove(&HeldKey::Dc(DcId(3))).unwrap().disk;
        let good = queue(&mut sample());
        let decodes = |disk: &HeldDisk| {
            let mut out = Vec::new();
            disk.encode(&mut out);
            HeldDisk::decode(&mut Dec::new(&out)).is_ok()
        };
        assert!(decodes(&good));
        assert!(!decodes(&HeldDisk { to: BTreeMap::from([(DcId(3), 1)]), ..good.clone() }));
        assert!(!decodes(&HeldDisk { made_by: BTreeMap::from([(None, u64::MAX), (Some(VShardId(1)), 3)]), ..good }));
    }

    #[test]
    fn held_bounced_disk_and_mid_round_trip_and_reject_bad_mid() {
        let at = |offset| WarmRef { group: GroupId(1), seg: LogIndex(9), offset, len: 30 };
        let disk_of = |offset, dc: u16| HeldDisk {
            records: vec![HeldSpill { at: at(offset), entries: 1 }].into(),
            to: BTreeMap::from([(DcId(dc), 1)]),
            made_by: BTreeMap::from([(Some(VShardId(4)), 1)]),
        };
        let mut s = Streams::<Note>::default();
        let h = Held {
            bounced_disk: disk_of(10, 2),
            bounced: vec![held_entry(Some(1), Some(3))].into(),
            next: vec![held_entry(Some(2), None)].into(),
            mid: vec![HeldMid::Disk(disk_of(40, 2)), HeldMid::Ram(vec![held_entry(Some(3), None)].into())].into(),
            disk: disk_of(70, 2),
            later: vec![held_entry(Some(4), None)].into(),
            ..Held::default()
        };
        s.held.insert(HeldKey::Dst(DcId(2), MoveUnit::Key(Key::new(0, 9))), h);
        let mut out = Vec::new();
        s.encode::<Notes>(&mut out);
        let back = Streams::<Note>::decode::<Notes>(&mut Dec::new(&out)).unwrap();
        assert_eq!(back, s);
        let mut t = OutboxTally::default();
        t.count(&back);
        assert_eq!((t.held_total(), t.held_in_ram()), (7, 4));

        // Non-alternating mid is rejected on decode.
        let mut bad = Streams::<Note>::default();
        bad.held.insert(
            HeldKey::Dst(DcId(2), MoveUnit::Key(Key::new(0, 9))),
            Held {
                mid: vec![HeldMid::Ram(vec![held_entry(Some(3), None)].into())].into(),
                disk: disk_of(70, 2),
                ..Held::default()
            },
        );
        let mut enc = Vec::new();
        bad.encode::<Notes>(&mut enc);
        assert_eq!(Streams::<Note>::decode::<Notes>(&mut Dec::new(&enc)), Err(DecodeError::Invalid("held mid order")));
    }

    #[test]
    fn pending_routes_until_consumed_then_is_dropped() {
        let mut s = sample();
        let at = |id, dc| KeyAt { key: Key::new(0, id), dc: DcId(dc) };
        assert_eq!(s.pending_on(ME, at(6, 2)).map(|(stream, _)| stream.dst_group), Some(GroupId(2)));
        assert_eq!(s.pending_on(ME, at(6, 1)), None, "another DC");
        assert_eq!(s.unfinished_elsewhere(ME, at(6, 1)), Some((DcId(2), Some(GroupId(2)))));
        assert_eq!(s.unfinished_elsewhere(ME, at(6, 2)), None);
        assert_eq!(s.pending_on(ME, at(5, 2)), None, "never routed");
        // Group 3's stream consumed up to 3: a position at 2 is dead.
        s.pending.insert(Key::new(0, 7), (DcId(2), GroupId(3), StreamSeq(2)));
        assert_eq!((s.pending_on(ME, at(7, 2)), s.unfinished_elsewhere(ME, at(7, 1))), (None, None));
        // Of a DC with a queue any key may have entries in it.
        s.pending.insert(Key::new(0, 7), (DcId(3), GroupId(3), StreamSeq(2)));
        assert_eq!(s.unfinished_elsewhere(ME, at(7, 1)), Some((DcId(3), None)));
        s.pending.insert(Key::new(0, 7), (DcId(2), GroupId(3), StreamSeq(2)));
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
    fn tally_counts_entries_against_one_cap_and_held_entries() {
        let (a, b) = ((DcId(1), GroupId(1)), (DcId(2), GroupId(1)));
        let mut t = OutboxTally::default();
        t.set_cap(4);
        t.add_ram(a, 2);
        t.add_ram(b, 2);
        assert!(!t.over_cap(), "at the cap is not over");
        // Whatever the destination, sequenced or held.
        t.add_spillable(1);
        assert!(t.over_cap());
        t.sub_ram(a, 1);
        assert!(!t.over_cap() && !t.spilled_enough());
        t.sub_ram(b, 2);
        assert!(t.spilled_enough(), "half the cap");
        // A smaller cap, and a larger one.
        t.set_cap(1);
        assert!(t.over_cap());
        t.set_cap(10);
        assert!(!t.over_cap());
        // The entries that wait apart, for a DC, are a part of it.
        assert_eq!(t.apart_max(), 1);
        t.set_cap(16_384);
        assert_eq!(t.apart_max(), 1_024);
        t.sub_ram(a, 1);
        t.sub_spillable(9);
        t.set_cap(0);
        assert!(!t.over_cap(), "none left");
        assert_eq!(t.ram(a) + t.ram(b), 0);
        // Disk counts and segments.
        t.add_disk(a, 0);
        assert_eq!(t.disk(a), 0);
        t.add_disk(a, 4);
        t.sub_disk(a, 9);
        t.sub_disk(b, 1);
        assert_eq!(t.disk(a), 0);
        let r = |g: u64, seg: u64| WarmRef { group: GroupId(g), seg: LogIndex(seg), offset: 0, len: 1 };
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
        // On disk they are of no known group, and not in RAM.
        t.add_held(&unknown);
        t.add_held_disk(DcId(2), 2);
        assert_eq!((t.held((DcId(2), UNKNOWN_GROUP)), t.held_total(), t.held_in_ram()), (3, 3, 1));
        t.sub_held_disk(DcId(2));
        assert_eq!((t.held((DcId(2), UNKNOWN_GROUP)), t.held_total(), t.held_in_ram()), (2, 2, 1));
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
