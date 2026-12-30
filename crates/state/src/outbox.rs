//! The group's outbox bookkeeping: its streams and held
//! entries, with the totals kept by each change. Shell code: the engine's
//! items pass through without being looked inside.
//!
//! Every new entry goes through [`Outbox::place`]: it is sequenced on the
//! stream to its group, or held under a key when it must wait. Acknowledgements
//! drop consumed entries and hold the bounced
//! ones again; `Requeue` puts held entries back on streams, in order.

use std::collections::btree_map::Entry;
use std::collections::VecDeque;

use plinth_core::cmd::{ForgetStreams, HeldKey, Requeue};
use plinth_core::config::GroupTune;
use plinth_core::engine::{Item, StreamEntry};
use plinth_core::{KeyAt, Key, DcId, FastMap, GroupId, MoveUnit, restored_epoch, SourceEpoch, StreamKey, StreamSeq, VShardId};

use crate::streams::{
    entry_ram, held_ram, stream_key, unit_has, Dst, Held, HeldEntry, HeldSpill, OutEntry, OutStream, OutboxTally, Streams, EPOCHS_MAX, UNKNOWN_GROUP,
};
use crate::warm::WarmRef;

/// Most held entries one `Requeue` moves: a few milliseconds of its apply.
pub(crate) const REQUEUE_MAX: usize = 4_096;

/// `REQUEUE_MAX`, or what a test set for this thread.
#[inline]
pub(crate) fn requeue_max() -> usize {
    #[cfg(any(test, feature = "testkit"))]
    return crate::streams::REQUEUE_PART.get();
    #[cfg(not(any(test, feature = "testkit")))]
    REQUEUE_MAX
}

/// The source epoch of a leader of `term` in a group at epoch `now`.
pub(crate) fn epoch_in_term(now: SourceEpoch, term: u64) -> SourceEpoch {
    now >> 64 << 64 | SourceEpoch::from(term)
}

/// The epochs of a stream new in source epoch `epoch`: from base 0, none
/// before any epoch started.
fn epoch_start(epoch: SourceEpoch) -> Vec<(SourceEpoch, StreamSeq)> {
    if epoch == 0 {
        Vec::new()
    } else {
        vec![(epoch, StreamSeq(0))]
    }
}

/// A list of entries in RAM a slice can move to disk.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Run {
    /// Of a stream.
    Stream(StreamKey),
    /// Those a held key was given last (`Held::later`).
    Held(HeldKey),
    /// Bounced entries of a held key (`Held::bounced`).
    HeldBounced(HeldKey),
    /// Front RAM entries of a held key (`Held::next`).
    HeldNext(HeldKey),
    /// Intermediate RAM entries of a held key (`Held::mid`).
    HeldMid(HeldKey),
}

/// The outbox of one group.
pub struct Outbox<I> {
    /// This group as a stream end.
    pub me: Dst,
    /// Delivery streams of the group and held entries.
    pub streams: Streams<I>,
    /// Outbox totals: entries per destination group in RAM, on disk and held,
    /// all in RAM, spilled records per segment.
    pub tally: OutboxTally,
    /// Estimated RAM of all outbox entries, held ones included.
    pub bytes: usize,
    /// Estimated RAM of the unused part of the outbox queue buffers, and of
    /// the lists of what is on disk.
    pub slack: usize,
    /// How many times entries became held under a key that held none, since
    /// this state was built.
    pub new_held: u64,
}

impl<I: Item> Outbox<I> {
    /// No streams, for group `me` with the default settings.
    pub fn new(me: Dst) -> Self {
        let mut tally = OutboxTally::default();
        tally.set_cap(GroupTune::default().outbox_ram_cap as usize);
        Self { me, streams: Streams::default(), tally, bytes: 0, slack: 0, new_held: 0 }
    }

    /// Route one new outbox entry for key `to`, made by a command on key
    /// `src`, going to `group` (`None`: not known; the leader's map decides
    /// later). A sequenced entry is added to `new`.
    pub fn enqueue(&mut self, src: Key, to: KeyAt, group: Option<GroupId>, item: I, new: &mut Vec<(StreamKey, StreamSeq)>) {
        self.place(HeldEntry { src: Some(src), to, group, unblocks: false, item }, None, new);
    }

    /// Put `e` on its group's stream, or hold it if it must wait.
    /// While an older entry for the key is on its way to another DC, or held
    /// for it (the key moved home since, or the writer has an old home), `e`
    /// follows it there: that stream bounces both back in order.
    /// One for a restored group goes to the group that replaced it: the
    /// leader that named it may not know of the restore.
    /// `from`: the held key it waited under last, if any (see `hold_key`).
    fn place(&mut self, mut e: HeldEntry<I>, from: Option<HeldKey>, new: &mut Vec<(StreamKey, StreamSeq)>) {
        e.group = e.group.map(|g| self.streams.replaced.get(&g).copied().unwrap_or(g));
        // A known route with no held lists and no earlier position on a
        // different route can only append. The same stream already orders
        // any earlier entries, whether or not they were acknowledged.
        if self.streams.held.is_empty() {
            let Some(again) = self.try_sequence(e, true, new) else { return };
            e = again;
        }
        if let Some((dc, group)) = self.streams.unfinished_elsewhere(self.me, e.to) {
            e.to.dc = dc;
            e.group = group;
        }
        match self.hold_key(&e, from) {
            Some(key) => {
                if !matches!(key, HeldKey::Src(_)) {
                    self.streams.note_held(self.me, e.to, e.group);
                }
                let starts = matches!(key, HeldKey::Dst(..)) && !self.streams.held.contains_key(&key);
                let behind = if starts { self.behind(&e) } else { None };
                self.hold(key, e, false);
                if let (Some(h), Some((stream, seq))) = (self.streams.held.get_mut(&key), behind) {
                    h.wait_for(stream, seq);
                }
            }
            None => {
                if let Some(e) = self.try_sequence(e, false, new) {
                    let key = HeldKey::Dst(e.to.dc, MoveUnit::VShard(e.to.key.vshard()));
                    self.hold(key, e, false);
                }
            }
        }
    }

    /// The held key `e` must wait under, if any: the first list there is on its
    /// way (`streams`, "Source side"), or a new one of its DC if many wait for
    /// groups not known, or of its destination if its own is not known or it is
    /// `behind` an entry on its way to another.
    /// `from`: the list `e` was taken out of; it goes to a later one or, taken
    /// from that of its destination, to the same one again.
    fn hold_key(&self, e: &HeldEntry<I>, from: Option<HeldKey>) -> Option<HeldKey> {
        let held = &self.streams.held;
        if !held.is_empty() && matches!(from, None | Some(HeldKey::Src(_))) {
            let mut by_src = e.src.into_iter().flat_map(|s| [HeldKey::Src(MoveUnit::Key(s)), HeldKey::Src(MoveUnit::VShard(s.vshard()))]);
            let behind_src = !matches!(from, Some(HeldKey::Src(MoveUnit::VShard(_))));
            if let Some(k) = by_src.find(|k| behind_src && held.contains_key(k)) {
                return Some(k);
            }
            let by_dc = HeldKey::Dc(e.to.dc);
            let many_wait = || e.group.is_none() && self.tally.held((e.to.dc, UNKNOWN_GROUP)) >= self.tally.apart_max();
            if held.contains_key(&by_dc) || many_wait() {
                return Some(by_dc);
            }
        }
        let by_key = HeldKey::Dst(e.to.dc, MoveUnit::Key(e.to.key));
        if matches!(from, Some(HeldKey::Dst(dc, MoveUnit::VShard(_))) if dc == e.to.dc) && held.contains_key(&by_key) {
            return Some(by_key);
        }
        let list = match from {
            Some(list @ HeldKey::Dst(dc, _)) if dc == e.to.dc => list,
            _ => self.dst_list(e.to),
        };
        (held.contains_key(&list) || e.group.is_none() || self.behind(e).is_some()).then_some(list)
    }

    /// The latest entry of `e`'s key, if that is still on its way to another
    /// group than `e` goes to: its stream and sequence.
    fn behind(&self, e: &HeldEntry<I>) -> Option<(StreamKey, StreamSeq)> {
        let group = e.group?;
        self.streams.pending_on(self.me, e.to).filter(|(stream, _)| stream.dst_group != group)
    }

    /// The list of destination `to`: its vshard's if that exists (so new
    /// entries stay behind older entries for `to` waiting in the vshard list),
    /// else its key's if there is one, else its vshard's. Entries move strictly
    /// forward: `Src -> Dc -> Dst(VShard) -> Dst(Key) -> Stream`.
    fn dst_list(&self, to: KeyAt) -> HeldKey {
        let by_vshard = HeldKey::Dst(to.dc, MoveUnit::VShard(to.key.vshard()));
        if self.streams.held.contains_key(&by_vshard) {
            return by_vshard;
        }
        let by_key = HeldKey::Dst(to.dc, MoveUnit::Key(to.key));
        if self.streams.held.contains_key(&by_key) {
            by_key
        } else {
            by_vshard
        }
    }

    /// Hold `e` under `key`: in front with the other bounced entries
    /// (`bounced`), or at the back. In the queue of a DC an entry loses its
    /// group: it is looked for when the entry leaves.
    fn hold(&mut self, key: HeldKey, mut e: HeldEntry<I>, bounced: bool) {
        if matches!(key, HeldKey::Dc(_)) {
            e.group = None;
        }
        self.tally.add_held(&e);
        self.bytes += held_ram(&e);
        let h = match self.streams.held.entry(key) {
            Entry::Occupied(h) => h.into_mut(),
            Entry::Vacant(none) => {
                self.new_held += 1;
                none.insert(Held::default())
            }
        };
        if bounced {
            h.bounced.push_back(e);
        } else {
            h.later.push_back(e);
        }
        self.tally.add_spillable(1);
    }

    /// Hold an entry the destination bounced on `stream`, in the list of its
    /// own key (`HeldKey::Dst(dc, Key(k))`). `last` is the stream's last
    /// sequence now: entries up to it for this key may still be on the way and
    /// bounce too, so the key waits for them (`Held::wait`).
    ///
    /// The held entries of a key are all for one DC, which its position names.
    /// The first entry that bounces after the key moved home (`e.to`) takes
    /// those held for the old one along (`rehome`) — including its own key's
    /// spilled disk records — unless a mixed list (`Dc(old)` or a spilled
    /// `Dst(old, VShard)`) still holds entries: then it stays under its own key
    /// for the old home while the mixed list drains ahead of it, and rehomes
    /// once the mixed list clears.
    fn hold_bounced(&mut self, mut e: HeldEntry<I>, stream: StreamKey, last: StreamSeq) {
        let (key, home, sent) = (e.to.key, e.to.dc, stream.dst_dc);
        e.to.dc = self.streams.pending.get(key).map_or(sent, |(dc, ..)| *dc);
        if home != sent && e.to.dc == sent && self.streams.held_apart(e.to) {
            self.rehome(key, sent, home);
            e.to.dc = home;
        }
        let by_key = HeldKey::Dst(e.to.dc, MoveUnit::Key(key));
        let by_vshard = HeldKey::Dst(e.to.dc, MoveUnit::VShard(key.vshard()));
        let list = if self.streams.held.contains_key(&by_key) {
            by_key
        } else if self.streams.held.get(&by_vshard).is_some_and(|h| !h.has_disk() || !h.bounced.is_empty() || !h.bounced_disk.records.is_empty()) {
            by_vshard
        } else {
            by_key
        };
        // The key's place now, for its next entry (`unfinished_elsewhere`):
        // held for this DC, no more on `stream` (what still is, `wait`
        // covers). It was on a stream until its first entry bounced.
        e.unblocks = self.streams.pending.get(key).is_none_or(|(.., seq)| seq.0 > 0);
        self.streams.pending.insert(key, (e.to.dc, stream.dst_group, StreamSeq(0)));
        self.hold(list, e, true);
        if let Some(h) = self.streams.held.get_mut(&list) {
            h.wait_for(stream, last);
        }
    }

    /// Key `b` moved home from DC `from` to DC `to`: its entries held for
    /// `from`, under its own key (RAM and spilled disk records alike) or in
    /// RAM under its vshard, move under its key for `to`, in order. The
    /// bounced ones are older than any entry of it bouncing back now, so they
    /// stay in front of those; the vshard's entries are newer than the key's
    /// own and stay behind. Their group is found again; disk entries rewrite
    /// their DC on read-back in `requeue`.
    fn rehome(&mut self, b: Key, from: DcId, to: DcId) {
        let mut old = self.streams.held.remove(&HeldKey::Dst(from, MoveUnit::Key(b))).unwrap_or_default();
        let by_vshard = HeldKey::Dst(from, MoveUnit::VShard(b.vshard()));
        if let Some(h) = self.streams.held.get_mut(&by_vshard).filter(|h| h.iter().any(|e| e.to.key == b)) {
            let split = |q: &mut VecDeque<HeldEntry<I>>| {
                let (mine, rest): (VecDeque<_>, VecDeque<_>) = std::mem::take(q).into_iter().partition(|e| e.to.key == b);
                *q = rest;
                mine
            };
            let vb = split(&mut h.bounced);
            let vn = split(&mut h.next);
            let vl = split(&mut h.later);
            if old.len() == 0 {
                old.bounced = vb;
                old.next = vn;
                old.later = vl;
            } else {
                old.later.extend(vb);
                old.later.extend(vn);
                old.later.extend(vl);
            }
            for &(stream, last) in &h.wait {
                old.wait_for(stream, last);
            }
            if h.len() == 0 {
                self.streams.held.remove(&by_vshard);
            }
        }
        if old.len() == 0 {
            return;
        }
        for e in old.iter_mut() {
            self.tally.sub_held(e);
            e.to.dc = to;
            e.group = None;
            self.tally.add_held(e);
        }
        for d in old.disks_mut() {
            let mut total = 0u64;
            for (dc, n) in std::mem::take(&mut d.to) {
                self.tally.move_held_disk(dc, to, n);
                total += n;
            }
            if total > 0 {
                d.to.insert(to, total);
            }
        }
        self.new_held += 1;
        match self.streams.held.entry(HeldKey::Dst(to, MoveUnit::Key(b))) {
            Entry::Vacant(slot) => {
                slot.insert(old);
            }
            Entry::Occupied(mut slot) => {
                slot.get_mut().append_back(old);
            }
        }
    }

    /// Return the entry untouched if its group is unknown, or if it
    /// would change route before the checks in `place`. Otherwise append.
    fn try_sequence(&mut self, e: HeldEntry<I>, same_only: bool, new: &mut Vec<(StreamKey, StreamSeq)>) -> Option<HeldEntry<I>> {
        let Some(group) = e.group else { return Some(e) };
        let dc = e.to.dc;
        let stream = stream_key(self.me, dc, group);
        let epoch = self.streams.epoch;
        let streams = &mut self.streams.out;
        let Some(out) = self.streams.pending.update(e.to.key, move |old| {
            if same_only && old.is_some_and(|(d, g, _)| (d, g) != (dc, group)) {
                return None;
            }
            // A stream new in a source epoch starts it at base 0: a
            // destination still at an older epoch may hold a mark of a lost
            // window that made this stream.
            let out = streams.entry(stream).or_insert_with(|| OutStream { epochs: epoch_start(epoch), ..OutStream::default() });
            out.last = StreamSeq(out.last.0.saturating_add(1));
            Some(((dc, group, out.last), out))
        }) else { return Some(e) };
        let before = out.queue_slack();
        let seq = out.last;
        let entry = StreamEntry { seq, key: e.to.key, item: e.item, unblocks: e.unblocks };
        self.bytes += entry_ram(&entry);
        out.entries.push_back(OutEntry { src: e.src, entry });
        let after = out.queue_slack();
        self.slack = self.slack.saturating_sub(before).saturating_add(after);
        // A frozen unit is drained once everything it sequenced is
        // consumed: an entry of it (or of no known key) raises its mark.
        for (unit, mark) in self.streams.marks.iter_mut() {
            if e.src.is_none_or(|s| unit_has(*unit, s)) {
                match mark.at.iter_mut().find(|(k, _)| *k == stream) {
                    Some(m) => m.1 = seq,
                    None => mark.at.push((stream, seq)),
                }
            }
        }
        self.tally.add_ram((e.to.dc, group), 1);
        new.push((stream, seq));
        None
    }

    /// The destination of `stream`, rebased into source epoch `epoch`,
    /// consumed every entry up to `applied` and bounced `bounced` among
    /// them (ascending); `moved_home` gives the DC a bounced entry's key
    /// lives in now, if it moved. Consumed entries leave the stream;
    /// bounced ones are held again. A repeated acknowledgement changes
    /// nothing (its bounces were recorded with the first one), and neither
    /// does one of another epoch than ours: its mark may count entries of
    /// a window this group lost, numbered again since.
    pub fn ack(
        &mut self,
        stream: StreamKey,
        epoch: SourceEpoch,
        applied: StreamSeq,
        bounced: &[StreamEntry<I>],
        moved_home: impl Fn(Key) -> Option<DcId>,
    ) -> Result<(), &'static str> {
        if (stream.src_dc, stream.src_group) != self.me {
            return Err("unknown stream");
        }
        let Some(out) = self.streams.out.get_mut(&stream) else {
            return Err("unknown stream");
        };
        if epoch != self.streams.epoch {
            return Ok(());
        }
        // The destination is in our epoch: no base is needed any more.
        if !out.epochs.is_empty() {
            out.epochs = Vec::new();
        }
        if applied > out.last {
            return Err("acknowledgement above what was sent");
        }
        let ascending = bounced.windows(2).all(|w| w[0].seq < w[1].seq);
        if !ascending || bounced.last().is_some_and(|e| e.seq > applied) {
            return Err("bounced entries out of order or above the acknowledgement");
        }
        let old = out.applied;
        let last = out.last;
        if applied <= old {
            return Ok(());
        }
        let ram_first = out.entries.front().map(|e| e.entry.seq.0);
        let bounced: Vec<HeldEntry<I>> = bounced
            .iter()
            .filter(|e| e.seq > old)
            .map(|e| {
                // The source key, from the RAM copy (an entry read back
                // from disk has none).
                let at = ram_first.and_then(|f| e.seq.0.checked_sub(f)).and_then(|i| usize::try_from(i).ok());
                let src = at.and_then(|i| out.entries.get(i)).filter(|o| o.entry.key == e.key).and_then(|o| o.src);
                let dc = moved_home(e.key).unwrap_or(stream.dst_dc);
                HeldEntry { src, to: KeyAt { key: e.key, dc }, group: None, unblocks: false, item: e.item.clone() }
            })
            .collect();
        let spilled_before = out.spilled_len();
        let slack_before = out.queue_slack();
        out.applied = applied;
        self.streams.consumed = self.streams.consumed.saturating_add(applied.0 - old.0);
        let mut dropped = 0usize;
        while out.entries.front().is_some_and(|e| e.entry.seq <= out.applied) {
            if let Some(e) = out.entries.pop_front() {
                self.bytes = self.bytes.saturating_sub(entry_ram(&e.entry));
                dropped += 1;
            }
        }
        // Spilled records wholly consumed are forgotten (the segment stays).
        while let Some(r) = out.spilled.front().filter(|r| r.last <= out.applied).copied() {
            out.spilled.pop_front();
            self.tally.sub_seg(&r.at);
        }
        out.fit();
        self.slack = self.slack.saturating_sub(slack_before).saturating_add(out.queue_slack());
        let disk_dropped = spilled_before.saturating_sub(out.spilled_len());
        let dst = (stream.dst_dc, stream.dst_group);
        self.tally.sub_disk(dst, disk_dropped);
        self.tally.sub_ram(dst, dropped);
        for e in bounced {
            self.hold_bounced(e, stream, last);
        }
        Ok(())
    }

    /// The epoch of a leader of `term` starts (`StreamEpoch::Start`), unless
    /// it did already.
    pub(crate) fn start_epoch(&mut self, term: u64) {
        let epoch = epoch_in_term(self.streams.epoch, term);
        if epoch > self.streams.epoch {
            self.begin_epoch(epoch);
        }
    }

    /// Start source epoch `epoch`, above ours: each stream
    /// records its last sequence as the epoch's base, for destinations
    /// that have not acknowledged an epoch since (at most `EPOCHS_MAX`
    /// kept). A stream whose destination acknowledged the epoch ending
    /// first records that epoch with the acknowledged mark as its base: a
    /// destination that is back at an older epoch (it lost a window, or
    /// it is a restored group) then rebases to the mark, not to a later
    /// base its old numbering may be above (`docs/DESIGN.md`, "Stream
    /// handover"). O(streams), once per leader and restore.
    fn begin_epoch(&mut self, epoch: SourceEpoch) {
        let old = std::mem::replace(&mut self.streams.epoch, epoch);
        for out in self.streams.out.values_mut() {
            if out.epochs.is_empty() && old > 0 {
                out.epochs.push((old, out.applied));
            }
            if out.epochs.len() == EPOCHS_MAX {
                out.epochs.remove(0);
            }
            out.epochs.push((epoch, out.last));
        }
    }

    /// Put held entries back on streams, in order: each
    /// key's entries, with the group the leader found for a `Dst` key.
    /// Entries that must still wait are held again (a key with nothing held
    /// is skipped). For a `Src` key the leader checked that the unit's old
    /// group is drained. Sequenced entries are added to `new`. The first
    /// `REQUEUE_MAX` entries only: the leader proposes the next part.
    /// `records`: the keys' next entries on disk, as the leader read them; one
    /// is left out if entries come before it here, or it left already.
    /// `owners`: the groups of entries that have none (`Requeue::owners`).
    ///
    /// Bounced entries lead; the first one per key carries `unblocks` (every
    /// earlier entry for it was consumed: `Held::wait`). The rest pass only
    /// behind it: if it bounces again, they bounce too and nothing swaps.
    pub(crate) fn requeue(
        &mut self,
        keys: &[(HeldKey, Option<GroupId>)],
        records: Vec<(WarmRef, Vec<HeldEntry<I>>)>,
        owners: &[(DcId, VShardId, GroupId)],
        new: &mut Vec<(StreamKey, StreamSeq)>,
    ) {
        let mut records = records.into_iter().peekable();
        let mut room = requeue_max();
        for (key, group) in keys {
            if room == 0 {
                return;
            }
            // Entries a bounce waits for are still on the way: not yet
            // (checked here too: the leader saw an older state).
            if self.streams.held.get(key).is_some_and(|h| self.streams.waits(h)) {
                continue;
            }
            // Out of the map meanwhile: none of them waits behind the rest.
            let Some(mut h) = self.streams.held.remove(key) else { continue };
            let mut first = h.take(room);
            self.tally.sub_spillable(first.len());
            for e in &first {
                self.tally.sub_held(e);
                self.bytes = self.bytes.saturating_sub(held_ram(e));
            }
            // A segment has the name of the log entry that opened it, so a
            // place is one whatever group wrote it: a rescued group replays the
            // log of the old one, and wrote these records under its own name.
            let same = |a: &WarmRef, b: &WarmRef| (a.seg, a.offset, a.len) == (b.seg, b.offset, b.len);
            while let Some((_, mut entries)) = records.next_if(|(at, _)| h.next_records().next().is_some_and(|r| same(&r.at, at))) {
                if let HeldKey::Dst(dc, _) = *key {
                    for e in &mut entries {
                        e.to.dc = dc;
                    }
                }
                self.take_record(&mut h, &entries);
                first.extend(entries);
            }
            room = room.saturating_sub(first.len());
            for mut e in first {
                e.group = match key {
                    HeldKey::Dst(..) => group.or(e.group),
                    HeldKey::Src(_) | HeldKey::Dc(_) => e.group.or_else(|| Requeue::owner_in(owners, e.to)),
                };
                self.place(e, Some(*key), new);
            }
            if h.len() > 0 {
                let again = self.streams.held.remove(key).unwrap_or_default();
                h.put_back(again.later);
                self.streams.held.insert(*key, Held { begun: true, wait: again.wait, ..h });
            }
        }
    }

    /// The entries held for these source units wait for no old group any more:
    /// the first part goes now, the rest with the leader's next `Requeue`s.
    pub(crate) fn let_go(&mut self, units: &[MoveUnit], new: &mut Vec<(StreamKey, StreamSeq)>) {
        let keys: Vec<_> = units.iter().map(|u| (HeldKey::Src(*u), None)).collect();
        for (key, _) in &keys {
            if let Some(h) = self.streams.held.get_mut(key) {
                h.begun = true;
            }
        }
        self.requeue(&keys, Vec::new(), &[], new);
    }

    /// The first record of `h` on disk is read back.
    fn take_record(&mut self, h: &mut Held<I>, entries: &[HeldEntry<I>]) {
        #[cfg(any(test, feature = "testkit"))]
        crate::streams::RECORDS_BACK.set(crate::streams::RECORDS_BACK.get() + 1);
        if let Some(popped) = h.pop_next_record(entries) {
            self.tally.sub_seg(&popped);
        }
        self.slack = self.slack.saturating_sub(std::mem::size_of::<HeldSpill>());
        for e in entries {
            self.tally.sub_held_disk(e.to.dc);
        }
    }

    /// The lists a slice can move to disk, the longest first. The same on
    /// every replica. O(streams + held keys).
    pub(crate) fn runs(&self) -> Vec<Run> {
        let streams = self.streams.out.iter().map(|(k, s)| (s.entries.len(), Run::Stream(*k)));
        let held = self.streams.held.iter().flat_map(|(k, h)| {
            [
                (h.later.len(), Run::Held(*k)),
                (h.bounced.len(), Run::HeldBounced(*k)),
                (h.next.len(), Run::HeldNext(*k)),
                (h.mid_ram_len(), Run::HeldMid(*k)),
            ]
        });
        let mut runs: Vec<_> = streams.chain(held).filter(|(len, _)| *len > 0).collect();
        runs.sort_unstable_by_key(|(len, run)| (std::cmp::Reverse(*len), *run));
        runs.into_iter().map(|(_, run)| run).collect()
    }

    /// Forget the inbound marks of source groups gone from every map
    /// (the leader proposes it after 7 days).
    pub(crate) fn forget(&mut self, f: &ForgetStreams) {
        self.streams.inbound.retain(|k, _| !f.groups.contains(&(k.src_dc, k.src_group)));
        self.streams.recount_blocked();
    }

    /// Whether this group takes something on inbound `stream` (`Err`: why
    /// not). A restored group sends nothing any more; a late frame of it
    /// would open its stream again, from 0.
    pub(crate) fn takes(&self, stream: &StreamKey) -> Result<(), &'static str> {
        if (stream.dst_dc, stream.dst_group) != self.me {
            return Err("stream into another group");
        }
        if self.streams.replaced.contains_key(&stream.src_group) {
            return Err("stream from a restored group");
        }
        Ok(())
    }

    /// `StreamEpoch::Retarget`: group `from` was restored as `to`; every
    /// stream, held entry and position naming `from` names `to` (see
    /// `Streams::rename`). Renamed outbox streams with entries go into
    /// `moved`, for the leader to send.
    pub(crate) fn retarget(&mut self, from: GroupId, to: GroupId, cap: usize, moved: &mut Vec<(StreamKey, StreamSeq)>) -> Result<(), &'static str> {
        if from == self.me.1 || from == to {
            return Err("a group does not retarget itself");
        }
        self.streams.rename(from, to, moved)?;
        // The totals are per destination group.
        self.recount(cap);
        Ok(())
    }

    /// `StreamEpoch::Adopt`: this end is group `to` from now on. Its
    /// streams become `to`'s at both ends (`Streams::rename`), and its
    /// outbox streams start `to`'s first epoch, each with its last sequence
    /// as the base, or the lower one in `bases`: entries the old group sent
    /// after what is held here and destinations applied stay applied, the kept
    /// ones up to the base apply once, those after it are new to the
    /// destination (`docs/DESIGN.md`, "Stream handover"). The bases of epochs
    /// a destination has not acknowledged stay: it may hear of this restore
    /// and the one before at once. One that is `to` already changes nothing.
    /// O(streams); the caller recounts the totals.
    pub(crate) fn adopt(&mut self, to: GroupId, bases: &[(StreamKey, StreamSeq)]) {
        let from = std::mem::replace(&mut self.me.1, to);
        if from == to {
            return;
        }
        let old = self.streams.epoch;
        let next = restored_epoch(to);
        self.begin_epoch(next);
        for (stream, base) in bases {
            let Some(s) = self.streams.out.get_mut(stream) else { continue };
            for (_, kept) in &mut s.epochs {
                *kept = (*kept).min(*base);
            }
            // A destination still in this exact term can keep up to the
            // last sequence replayed, even if the commit notice was lost.
            // Reserve term zero of the new group for the conservative
            // base. The preceding epoch identifies the matching term.
            // A restore boundary alone gives no proof of a leader term.
            if old != 0 && old != restored_epoch(from) && *base < s.last {
                if s.epochs.len() == EPOCHS_MAX {
                    s.epochs.remove(0);
                }
                let boundary = s.epochs.len() - 1;
                s.epochs[boundary] = (next - 1, *base);
                s.epochs.push((next, s.last));
            }
        }
        // A new group has no stream of its own yet: nothing is taken.
        let _ = self.streams.rename(from, to, &mut Vec::new());
    }

    /// Every outbox stream's last sequence.
    pub(crate) fn lasts(&self) -> FastMap<StreamKey, StreamSeq> {
        self.streams.out.iter().map(|(k, s)| (*k, s.last)).collect()
    }

    /// The bases of `StreamEpoch::Adopt`: the streams with entries numbered
    /// after `shared` (`lasts` then), each with its last sequence before
    /// them. Acknowledged ones count as shared: a destination had them from
    /// a leader of the same log. So do all to this group itself: its log
    /// has both ends.
    pub(crate) fn bases_from(&self, shared: &FastMap<StreamKey, StreamSeq>) -> Vec<(StreamKey, StreamSeq)> {
        let mut bases = Vec::new();
        for (stream, s) in &self.streams.out {
            let base = shared.get(stream).map_or(s.applied, |last| s.applied.max(*last));
            let to_itself = (stream.dst_dc, stream.dst_group) == self.me;
            if base < s.last && !to_itself {
                bases.push((*stream, base));
            }
        }
        bases.sort_unstable();
        bases
    }

    /// Rebuild the totals from the streams (after a restore or an import);
    /// `cap` is the group's `outbox_ram_cap`.
    pub(crate) fn recount(&mut self, cap: usize) {
        self.tally = OutboxTally::default();
        self.tally.set_cap(cap);
        self.tally.count(&self.streams);
        let entries = self.streams.out.values().flat_map(|s| s.entries.iter()).map(|e| entry_ram(&e.entry));
        let held = self.streams.held.values().flat_map(|h| h.iter()).map(held_ram);
        self.bytes = entries.sum::<usize>() + held.sum::<usize>();
        let records: usize = self.streams.held.values().map(Held::disk_records_count).sum();
        self.slack = self.streams.out.values().map(|s| s.queue_slack()).sum::<usize>() + records * std::mem::size_of::<HeldSpill>();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::Dec;
    use crate::tiny::{Note, Notes};
    use plinth_core::LogTime;

    #[test]
    fn an_outbox_of_any_item_sequences_acknowledges_and_round_trips() {
        let me = (DcId(1), GroupId(1));
        let mut o = Outbox::<Note>::new(me);
        let to = KeyAt { key: Key::new(0, 7), dc: DcId(1) };
        let mut new = Vec::new();
        o.enqueue(Key::new(0, 1), to, Some(GroupId(2)), Note(1), &mut new);
        o.enqueue(Key::new(0, 1), to, Some(GroupId(2)), Note(2), &mut new);
        let key = new[0].0;
        assert_eq!(new, vec![(key, StreamSeq(1)), (key, StreamSeq(2))], "one stream, in order");
        assert_eq!((key.dst_group, o.streams.out[&key].entries.len()), (GroupId(2), 2));
        // The streams encode and decode with the item's codec.
        let mut out = Vec::new();
        o.streams.encode::<Notes>(&mut out);
        assert_eq!(Streams::decode::<Notes>(&mut Dec::new(&out)).unwrap(), o.streams);
        // An acknowledgement drops what was consumed; one above what was
        // sent, or of another group's stream, is refused.
        assert_eq!(o.ack(key, 0, StreamSeq(3), &[], |_| None), Err("acknowledgement above what was sent"));
        o.ack(key, 0, StreamSeq(1), &[], |_| None).unwrap();
        assert_eq!(o.streams.out[&key].entries.iter().map(|e| e.entry.item.clone()).collect::<Vec<_>>(), vec![Note(2)]);
        let other = StreamKey { src_group: GroupId(9), ..key };
        assert_eq!(o.ack(other, 0, StreamSeq(1), &[], |_| None), Err("unknown stream"));
    }

    /// Group 2 was restored as 3, and that as 4. A leader that does not know
    /// it still names 2: the entry goes behind the others for 4. Nothing
    /// comes from 2 or 3 any more. All of it after a snapshot too.
    #[test]
    fn a_restored_group_keeps_its_successors_name() {
        let me = (DcId(1), GroupId(1));
        let mut o = Outbox::<Note>::new(me);
        let to = KeyAt { key: Key::new(0, 7), dc: DcId(1) };
        let mut new = Vec::new();
        o.enqueue(Key::new(0, 1), to, Some(GroupId(2)), Note(1), &mut new);
        o.retarget(GroupId(2), GroupId(3), 0, &mut Vec::new()).unwrap();
        o.retarget(GroupId(3), GroupId(4), 0, &mut Vec::new()).unwrap();
        let mut out = Vec::new();
        o.streams.encode::<Notes>(&mut out);
        o.streams = Streams::decode::<Notes>(&mut Dec::new(&out)).unwrap();
        o.enqueue(Key::new(0, 1), to, Some(GroupId(2)), Note(2), &mut new);
        o.enqueue(Key::new(0, 1), to, Some(GroupId(3)), Note(3), &mut new);
        let stream = |g| stream_key(me, DcId(1), GroupId(g));
        assert_eq!(new[1..], [(stream(4), StreamSeq(2)), (stream(4), StreamSeq(3))]);
        assert_eq!(o.streams.out.len(), 1);
        let from = |g| StreamKey { src_dc: DcId(1), src_group: GroupId(g), dst_dc: DcId(1), dst_group: GroupId(1) };
        assert_eq!([2, 3, 4].map(|g| o.takes(&from(g)).is_ok()), [false, false, true]);
    }

    /// A leader that loaded a snapshot puts new entries on the same streams
    /// as the one that wrote it: an entry already sent keeps its number.
    #[test]
    fn a_consumed_position_counts_the_same_after_a_snapshot() {
        let me = (DcId(1), GroupId(1));
        let mut o = Outbox::<Note>::new(me);
        let to = |id, dc| KeyAt { key: Key::new(0, id), dc: DcId(dc) };
        // Another key of the same vshard.
        let near = (8..).find(|id| Key::new(0, *id).vshard() == Key::new(0, 7).vshard()).unwrap();
        let mut new = Vec::new();
        o.enqueue(Key::new(0, 1), to(7, 2), Some(GroupId(2)), Note(1), &mut new);
        o.ack(new[0].0, 0, StreamSeq(1), &[], |_| None).unwrap();
        let mut out = Vec::new();
        o.streams.encode::<Notes>(&mut out);
        let mut loaded = Outbox::<Note>::new(me);
        loaded.streams = Streams::decode::<Notes>(&mut Dec::new(&out)).unwrap();
        // The other key's group is not known: its entry is held. Key 7 moved
        // home to DC 3 meanwhile.
        let after = [&mut o, &mut loaded].map(|o| {
            let mut new = Vec::new();
            o.enqueue(Key::new(0, 1), to(near, 2), None, Note(2), &mut new);
            o.enqueue(Key::new(0, 1), to(7, 3), Some(GroupId(3)), Note(3), &mut new);
            (new, o.streams.held.clone())
        });
        assert_eq!(after[0], after[1]);
    }

    /// `(stream's DC, note)` of every entry on a stream, by DC.
    fn sent(o: &Outbox<Note>) -> Vec<(u16, u32)> {
        let mut v: Vec<_> = o.streams.out.iter().flat_map(|(k, s)| s.entries.iter().map(|e| (k.dst_dc.0, e.entry.item.0))).collect();
        v.sort_unstable();
        v
    }

    /// The key moved home from DC 1 to DC 2 while its first entry was on the
    /// way to DC 1, and the second, written for DC 2, went there first. Now
    /// it follows the first; both bounce and go to DC 2 in order.
    #[test]
    fn an_entry_for_a_keys_new_home_does_not_overtake_one_on_the_way_to_the_old() {
        let me = (DcId(1), GroupId(1));
        let mut o = Outbox::<Note>::new(me);
        let (k, src) = (Key::new(0, 7), Key::new(0, 1));
        let at = |dc| KeyAt { key: k, dc: DcId(dc) };
        let mut new = Vec::new();
        o.enqueue(src, at(1), Some(GroupId(2)), Note(1), &mut new);
        o.enqueue(src, at(2), Some(GroupId(9)), Note(2), &mut new);
        // Another key of DC 2 is not held up.
        o.enqueue(src, KeyAt { key: Key::new(0, 8), dc: DcId(2) }, Some(GroupId(9)), Note(3), &mut new);
        assert_eq!(sent(&o), vec![(1, 1), (1, 2), (2, 3)]);
        // The first alone bounces: later ones wait behind it, whichever home
        // they were written for, also after a snapshot and a prune.
        let old = new[0].0;
        let e1 = o.streams.out[&old].entries[0].entry.clone();
        let e2 = o.streams.out[&old].entries[1].entry.clone();
        o.ack(old, 0, StreamSeq(1), &[e1], |_| Some(DcId(2))).unwrap();
        o.streams.prune(me, 0, LogTime(0));
        let mut out = Vec::new();
        o.streams.encode::<Notes>(&mut out);
        assert_eq!(Streams::decode::<Notes>(&mut Dec::new(&out)).unwrap(), o.streams);
        o.enqueue(src, at(1), Some(GroupId(2)), Note(4), &mut new);
        o.enqueue(src, at(2), Some(GroupId(9)), Note(5), &mut new);
        assert_eq!(sent(&o), vec![(1, 2), (2, 3)], "4 and 5 wait");
        let held = HeldKey::Dst(DcId(2), MoveUnit::Key(k));
        let due = [(held, Some(GroupId(9)))];
        o.requeue(&due, Vec::new(), &[], &mut new);
        assert_eq!(sent(&o), vec![(1, 2), (2, 3)], "2 is still on the way to the old home");
        o.ack(old, 0, StreamSeq(2), &[e2], |_| Some(DcId(2))).unwrap();
        new.clear();
        o.requeue(&due, Vec::new(), &[], &mut new);
        let order: Vec<u32> = new.iter().map(|(s, seq)| o.streams.out[s].entries.iter().find(|e| e.entry.seq == *seq).unwrap().entry.item.0).collect();
        assert_eq!(order, vec![1, 2, 4, 5]);
        assert!(new.iter().all(|(s, _)| s.dst_dc == DcId(2)));
        // All consumed: an entry goes where it is written for again.
        let (s2, last) = *new.last().unwrap();
        o.ack(s2, 0, last, &[], |_| None).unwrap();
        o.enqueue(src, at(1), Some(GroupId(2)), Note(6), &mut new);
        assert!(sent(&o).contains(&(1, 6)));
    }

    /// The first entry bounced while its key was frozen in DC 1 and is held
    /// for it; the next one is written for the new home, DC 2.
    #[test]
    fn an_entry_for_a_keys_new_home_waits_behind_one_held_for_the_old() {
        let me = (DcId(1), GroupId(1));
        let mut o = Outbox::<Note>::new(me);
        let (k, src) = (Key::new(0, 7), Key::new(0, 1));
        let at = |dc| KeyAt { key: k, dc: DcId(dc) };
        let mut new = Vec::new();
        o.enqueue(src, at(1), Some(GroupId(2)), Note(1), &mut new);
        let old = new[0].0;
        let e1 = o.streams.out[&old].entries[0].entry.clone();
        o.ack(old, 0, StreamSeq(1), &[e1], |_| None).unwrap();
        o.streams.prune(me, 0, LogTime(0));
        o.enqueue(src, at(2), Some(GroupId(9)), Note(2), &mut new);
        assert_eq!(sent(&o), vec![], "2 waits behind 1");
        let held = &o.streams.held[&HeldKey::Dst(DcId(1), MoveUnit::Key(k))];
        assert_eq!(held.iter().map(|e| e.item.0).collect::<Vec<_>>(), vec![1, 2]);
    }

    /// The notes `requeue` or `enqueue` put on streams, in that order.
    fn order(o: &Outbox<Note>, new: &[(StreamKey, StreamSeq)]) -> Vec<(u16, u32)> {
        let note = |(s, seq): &(StreamKey, StreamSeq)| (s.dst_dc.0, o.streams.out[s].entries.iter().find(|e| e.entry.seq == *seq).unwrap().entry.item.0);
        new.iter().map(note).collect()
    }

    /// The first entry waits because its group is not known yet: it was never
    /// on a stream. The key moves home; the next entry waits behind it.
    #[test]
    fn an_entry_for_a_keys_new_home_waits_behind_one_that_was_never_sent() {
        let mut o = Outbox::<Note>::new((DcId(1), GroupId(1)));
        let (k, src) = (Key::new(0, 7), Key::new(0, 1));
        let at = |dc| KeyAt { key: k, dc: DcId(dc) };
        let mut new = Vec::new();
        o.enqueue(src, at(1), None, Note(1), &mut new);
        o.streams.prune((DcId(1), GroupId(1)), 0, LogTime(0));
        o.enqueue(src, at(2), Some(GroupId(9)), Note(2), &mut new);
        assert_eq!(order(&o, &new), vec![], "2 waits behind 1");
        let keys = [(HeldKey::Dst(DcId(1), MoveUnit::VShard(k.vshard())), Some(GroupId(2)))];
        o.requeue(&keys, Vec::new(), &[], &mut new);
        assert_eq!(order(&o, &new), vec![(1, 1), (1, 2)]);
    }

    /// Both entries wait for their source's old group to drain, and the key
    /// moved home between them: they go out on one stream.
    #[test]
    fn entries_held_for_their_source_leave_in_order_across_a_home_move() {
        let mut o = Outbox::<Note>::new((DcId(1), GroupId(1)));
        let (k, src) = (Key::new(0, 7), Key::new(0, 1));
        let at = |dc| KeyAt { key: k, dc: DcId(dc) };
        let by_src = HeldKey::Src(MoveUnit::Key(src));
        o.streams.held.insert(by_src, crate::streams::Held { from: Some(GroupId(5)), ..Default::default() });
        let mut new = Vec::new();
        o.enqueue(src, at(1), Some(GroupId(2)), Note(1), &mut new);
        o.enqueue(src, at(2), Some(GroupId(9)), Note(2), &mut new);
        assert_eq!(order(&o, &new), vec![]);
        o.requeue(&[(by_src, None)], Vec::new(), &[], &mut new);
        assert_eq!(order(&o, &new), vec![(1, 1), (1, 2)]);
    }

    /// The second entry waits under the key's vshard (its group changed) when
    /// the first bounces to the key's new home: it goes along, and the third,
    /// written for the new home, stays behind both.
    #[test]
    fn a_bounce_to_a_new_home_takes_the_entries_held_under_the_vshard_along() {
        let me = (DcId(1), GroupId(1));
        let mut o = Outbox::<Note>::new(me);
        let (k, src) = (Key::new(0, 7), Key::new(0, 1));
        let at = |dc| KeyAt { key: k, dc: DcId(dc) };
        let mut new = Vec::new();
        o.enqueue(src, at(1), Some(GroupId(2)), Note(1), &mut new);
        o.enqueue(src, at(1), Some(GroupId(3)), Note(2), &mut new);
        let old = new[0].0;
        assert_eq!(order(&o, &new), vec![(1, 1)], "2 waits for 1");
        let e1 = o.streams.out[&old].entries[0].entry.clone();
        o.recount(1 << 20);
        o.ack(old, 0, StreamSeq(1), &[e1], |_| Some(DcId(2))).unwrap();
        let counted = (o.tally.clone(), o.bytes);
        o.recount(1 << 20);
        assert_eq!((o.tally.clone(), o.bytes), counted, "the totals followed the move");
        assert!(o.streams.held.keys().all(|h| matches!(h, HeldKey::Dst(DcId(2), _))), "nothing is left for the old home");
        new.clear();
        o.enqueue(src, at(2), Some(GroupId(9)), Note(3), &mut new);
        assert_eq!(order(&o, &new), vec![], "3 waits behind both");
        o.requeue(&[(HeldKey::Dst(DcId(2), MoveUnit::Key(k)), Some(GroupId(9)))], Vec::new(), &[], &mut new);
        assert_eq!(order(&o, &new), vec![(2, 1), (2, 2), (2, 3)]);
    }

    /// A data centre was away for hours and is back: the entries held for a
    /// vshard of it, and those in its queue, go in parts, so no step of a loop
    /// takes long. Each key's leave in order, with one made in between behind
    /// them.
    #[test]
    fn a_requeue_moves_a_bounded_part_and_the_next_one_goes_on() {
        const HELD: u32 = 200_000;
        let mut o = Outbox::<Note>::new((DcId(1), GroupId(1)));
        let src = Key::new(0, 1);
        let near: Vec<Key> = (7..).map(|id| Key::new(0, id)).filter(|k| k.vshard() == Key::new(0, 7).vshard()).take(3).collect();
        let to = |n: u32| KeyAt { key: near[n as usize % near.len()], dc: DcId(2) };
        let mut new = Vec::new();
        for n in 0..HELD {
            o.enqueue(src, to(n), None, Note(n), &mut new);
        }
        let queue = HeldKey::Dc(DcId(2));
        assert_eq!(o.streams.held[&queue].len(), u64::from(HELD) - o.tally.apart_max());
        let due = [(HeldKey::Dst(DcId(2), MoveUnit::VShard(near[0].vshard())), Some(GroupId(9))), (queue, None)];
        o.requeue(&due, Vec::new(), &[], &mut new);
        let first = new.len();
        assert!((1..=4_096).contains(&first), "{first} entries in one step");
        o.enqueue(src, to(HELD), Some(GroupId(9)), Note(HELD), &mut new);
        assert_eq!(new.len(), first, "it waits behind the rest");
        let mut steps = 0;
        while !o.streams.held.is_empty() {
            let before = (new.len(), o.streams.held.get(&queue).map_or(0, Held::len));
            o.requeue(&due, Vec::new(), &[], &mut new);
            let moved = (new.len() - before.0) as u64 + before.1 - o.streams.held.get(&queue).map_or(0, Held::len);
            assert!((1..=4_096).contains(&moved), "{moved} entries in one step");
            steps += 1;
        }
        assert!(steps <= 2 * HELD / 4_096 + 2, "{steps} steps");
        let stream = o.streams.out.values().next().unwrap();
        assert!(stream.entries.iter().map(|e| e.entry.item.0).eq(0..=HELD));
        assert_eq!((o.tally.held_total(), o.tally.ram((DcId(2), GroupId(9)))), (0, HELD as usize + 1));
    }

    /// An entry that leaves a DC's queue goes on the stream to the group the
    /// leader named for its vshard. With none named it waits under its vshard,
    /// and behind an earlier one there it does anyway.
    #[test]
    fn a_queues_entries_go_to_the_groups_named() {
        let mut o = Outbox::<Note>::new((DcId(1), GroupId(1)));
        let mut keys: Vec<Key> = (7..10).map(|id| Key::new(0, id)).collect();
        keys.sort_by_key(|k| k.vshard());
        let to = |k: Key| KeyAt { key: k, dc: DcId(2) };
        let mut new = Vec::new();
        for n in 0..o.tally.apart_max() as u32 {
            o.enqueue(Key::new(0, 1), to(keys[0]), None, Note(n), &mut new);
        }
        for (n, k) in (5_000..).zip(&keys) {
            o.enqueue(Key::new(0, 1), to(*k), None, Note(n), &mut new);
        }
        let queue = HeldKey::Dc(DcId(2));
        assert_eq!((o.streams.held[&queue].len(), new.len()), (3, 0));
        let owners: Vec<_> = keys[..2].iter().map(|k| (DcId(2), k.vshard(), GroupId(9))).collect();
        o.requeue(&[(queue, None)], Vec::new(), &owners, &mut new);
        let sent: Vec<u32> = o.streams.out.values().flat_map(|s| &s.entries).map(|e| e.entry.item.0).collect();
        assert_eq!(sent, vec![5_001], "the second alone");
        let under = |k: Key| o.streams.held[&HeldKey::Dst(DcId(2), MoveUnit::VShard(k.vshard()))].len();
        assert_eq!((under(keys[0]), under(keys[2])), (o.tally.apart_max() + 1, 1));
        assert!(!o.streams.held.contains_key(&queue));
    }

    /// The first part of a drained unit's entries has to wait for its
    /// destination, and goes on while the unit's others are held still: it
    /// does not go behind those.
    #[test]
    fn a_units_first_part_stays_before_its_rest() {
        const HELD: u32 = 6_000;
        let mut o = Outbox::<Note>::new((DcId(1), GroupId(1)));
        let (src, to) = (Key::new(0, 1), KeyAt { key: Key::new(0, 7), dc: DcId(2) });
        let by_src = HeldKey::Src(MoveUnit::Key(src));
        o.streams.held.insert(by_src, Held { from: Some(GroupId(7)), ..Held::default() });
        let mut new = Vec::new();
        for n in 0..HELD {
            o.enqueue(src, to, None, Note(n), &mut new);
        }
        o.requeue(&[(by_src, None)], Vec::new(), &[], &mut new);
        let by_dst = (HeldKey::Dst(DcId(2), MoveUnit::VShard(to.key.vshard())), Some(GroupId(9)));
        for _ in 0..10 {
            o.requeue(&[by_dst], Vec::new(), &[], &mut new);
            o.requeue(&[(HeldKey::Dc(DcId(2)), None)], Vec::new(), &[], &mut new);
            o.requeue(&[(by_src, None)], Vec::new(), &[], &mut new);
        }
        assert_eq!(o.tally.held_total(), 0);
        let stream = o.streams.out.values().next().unwrap();
        assert!(stream.entries.iter().map(|e| e.entry.item.0).eq(0..HELD), "in the order they were made");
    }

    /// A key's entries bounced and are requeued in parts. The first part
    /// bounces again: it goes in front of the rest, and only the key's first
    /// entry opens it at the destination (`StreamEntry::unblocks`).
    #[test]
    fn a_part_that_bounces_again_goes_before_the_rest() {
        const SENT: u32 = 6_000;
        let mut o = Outbox::<Note>::new((DcId(1), GroupId(1)));
        let (to, src) = (KeyAt { key: Key::new(0, 7), dc: DcId(2) }, Key::new(0, 1));
        let mut new = Vec::new();
        for n in 0..SENT {
            o.enqueue(src, to, Some(GroupId(9)), Note(n), &mut new);
        }
        let stream = new[0].0;
        let bounce_all = |o: &mut Outbox<Note>| {
            let entries: Vec<_> = o.streams.out[&stream].entries.iter().map(|e| e.entry.clone()).collect();
            o.ack(stream, 0, o.streams.out[&stream].last, &entries, |_| None).unwrap();
        };
        bounce_all(&mut o);
        o.enqueue(src, to, Some(GroupId(9)), Note(SENT), &mut new);
        let due = [(HeldKey::Dst(DcId(2), MoveUnit::Key(to.key)), Some(GroupId(9)))];
        let mut again = Vec::new();
        o.requeue(&due, Vec::new(), &[], &mut again);
        assert!((1..=4_096).contains(&again.len()), "{} entries in one step", again.len());
        bounce_all(&mut o);
        while !o.streams.held.is_empty() {
            o.requeue(&due, Vec::new(), &[], &mut again);
        }
        let entries = &o.streams.out[&stream].entries;
        assert!(entries.iter().map(|e| e.entry.item.0).eq(0..=SENT), "in the order they were made");
        assert!(entries.iter().enumerate().all(|(i, e)| e.entry.unblocks == (i == 0)), "the first one alone opens the key");
    }

    /// A key's vshard moved to another group of its DC. One part of the key's
    /// bounced entries is let go while another key's entry waits there for the
    /// old group: that part does not wait with it, behind its own rest.
    #[test]
    fn a_part_does_not_go_behind_its_own_rest_as_its_vshard_waits() {
        const SENT: u32 = 6_000;
        let mut o = Outbox::<Note>::new((DcId(1), GroupId(1)));
        let (key, src) = (Key::new(0, 7), Key::new(0, 1));
        let near = (8..).map(|id| Key::new(0, id)).find(|k| k.vshard() == key.vshard()).unwrap();
        let to = |key| KeyAt { key, dc: DcId(2) };
        let mut new = Vec::new();
        for n in 0..SENT {
            o.enqueue(src, to(key), Some(GroupId(9)), Note(n), &mut new);
        }
        let old = new[0].0;
        let bounce_all = |o: &mut Outbox<Note>| {
            let entries: Vec<_> = o.streams.out[&old].entries.iter().map(|e| e.entry.clone()).collect();
            o.ack(old, 0, o.streams.out[&old].last, &entries, |_| None).unwrap();
        };
        bounce_all(&mut o);
        o.enqueue(src, to(near), Some(GroupId(9)), Note(SENT), &mut new);
        o.enqueue(src, to(near), Some(GroupId(8)), Note(SENT + 1), &mut new);
        let by_vshard = HeldKey::Dst(DcId(2), MoveUnit::VShard(key.vshard()));
        let due = [by_vshard, HeldKey::Dst(DcId(2), MoveUnit::Key(key))].map(|k| (k, Some(GroupId(8))));
        new.clear();
        o.requeue(&due, Vec::new(), &[], &mut new);
        assert!(o.streams.held.contains_key(&by_vshard), "it waits for the old group");
        bounce_all(&mut o);
        while !o.streams.held.is_empty() {
            o.requeue(&due, Vec::new(), &[], &mut new);
        }
        let (of_near, of_key): (Vec<_>, Vec<_>) = order(&o, &new).into_iter().map(|(_, n)| n).partition(|n| *n >= SENT);
        assert!(of_key.into_iter().eq(0..SENT), "in the order they were made");
        assert_eq!(of_near, [SENT, SENT + 1]);
    }

    /// The first of a key's entries bounces as the key moved home. Before the
    /// second does, a queue for the old home begins, the key is back there, or
    /// it moved on: the second follows the first, whatever its answer says.
    #[test]
    fn a_later_bounce_follows_the_first_wherever_the_key_is_by_then() {
        for (queue, home) in [(true, Some(2)), (false, None), (false, Some(3)), (true, Some(3)), (true, None)] {
            let mut o = Outbox::<Note>::new((DcId(1), GroupId(1)));
            let (key, src) = (Key::new(0, 7), Key::new(0, 1));
            let mut new = Vec::new();
            for n in [1, 2] {
                o.enqueue(src, KeyAt { key, dc: DcId(1) }, Some(GroupId(2)), Note(n), &mut new);
            }
            let old = new[0].0;
            let sent: Vec<_> = o.streams.out[&old].entries.iter().map(|e| e.entry.clone()).collect();
            o.ack(old, 0, StreamSeq(1), &sent[..1], |_| Some(DcId(2))).unwrap();
            if queue {
                for n in 0..=o.tally.apart_max() {
                    o.enqueue(src, KeyAt { key: Key::new(0, 100 + n), dc: DcId(1) }, None, Note(0), &mut new);
                }
                assert!(o.streams.held.contains_key(&HeldKey::Dc(DcId(1))));
            }
            o.ack(old, 0, StreamSeq(2), &sent[1..], |_| home.map(DcId)).unwrap();
            new.clear();
            let due = [1, 2, 3].map(|dc| (HeldKey::Dst(DcId(dc), MoveUnit::Key(key)), Some(GroupId(u64::from(dc)))));
            o.requeue(&due, Vec::new(), &[], &mut new);
            assert_eq!(order(&o, &new), [(2, 1), (2, 2)], "queue {queue}, home {home:?}");
        }
    }

    /// The old group's log ends with entries that may never have been
    /// committed: a restored group's streams go back to their last sequence
    /// before those, for a destination that got others under the same
    /// sequences (its mark is above). Not below what was acknowledged, and
    /// not on the group's stream to itself.
    #[test]
    fn a_restored_groups_streams_go_back_to_what_the_old_one_had_committed() {
        let (old, new) = (GroupId(1), GroupId(5));
        let mut o = Outbox::<Note>::new((DcId(1), old));
        let mut out = Vec::new();
        let mut send = |o: &mut Outbox<Note>, group: u64| {
            let to = KeyAt { key: Key::new(0, 70 + group), dc: DcId(1) };
            o.enqueue(Key::new(0, 1), to, Some(GroupId(group)), Note(0), &mut out);
        };
        for g in [2, 2, 3, 3, 1] {
            send(&mut o, g);
        }
        let shared = o.lasts();
        assert_eq!(o.bases_from(&shared), vec![], "nothing after it");
        // One more to each, one to a group with no stream before.
        for g in [2, 3, 3, 1, 4] {
            send(&mut o, g);
        }
        let stream = |src, g| StreamKey { src_group: src, ..stream_key((DcId(1), old), DcId(1), GroupId(g)) };
        o.ack(stream(old, 3), 0, StreamSeq(3), &[], |_| None).unwrap();
        let bases = o.bases_from(&shared);
        assert_eq!(bases, vec![(stream(old, 2), StreamSeq(2)), (stream(old, 3), StreamSeq(3)), (stream(old, 4), StreamSeq(0))]);
        o.adopt(new, &bases);
        let base = |g| o.streams.out[&StreamKey { dst_group: GroupId(g), ..stream(new, 2) }].epochs.clone();
        assert_eq!([2, 3, 4, 5].map(base), [2, 3, 0, 2].map(|b| vec![(restored_epoch(new), StreamSeq(b))]));
    }

    /// A restored group is restored again. A destination that has not heard of
    /// the first restore still counts the first group's entries, and goes back
    /// to where that one's snapshot ended; one that has, to where the second's
    /// ended. A later group's epochs are above all of an earlier one, also if
    /// it does not know that there was one.
    #[test]
    fn a_group_restored_again_keeps_the_base_a_destination_has_not_heard_of() {
        let mut o = Outbox::<Note>::new((DcId(1), GroupId(1)));
        let mut new = Vec::new();
        let mut send = |o: &mut Outbox<Note>, group: u64| {
            let to = KeyAt { key: Key::new(0, 70 + group), dc: DcId(1) };
            o.enqueue(Key::new(0, 1), to, Some(GroupId(group)), Note(0), &mut new);
        };
        let stream = |src, dst| stream_key((DcId(1), GroupId(src)), DcId(1), GroupId(dst));
        send(&mut o, 2);
        send(&mut o, 3);
        o.adopt(GroupId(8), &[]);
        // The stream to 4 is new, but the lost group may have had one.
        for g in [2, 3, 4] {
            send(&mut o, g);
        }
        let [first, second, third] = [8, 9, 10].map(|g| restored_epoch(GroupId(g)));
        o.ack(stream(8, 3), first, StreamSeq(1), &[], |_| None).unwrap();
        o.adopt(GroupId(9), &[]);
        let bases = |o: &Outbox<Note>, src, dst| o.streams.out[&stream(src, dst)].epochs.iter().map(|(e, b)| (*e, b.0)).collect::<Vec<_>>();
        assert_eq!([2, 3, 4].map(|g| bases(&o, 9, g)), [vec![(first, 1), (second, 2)], vec![(first, 1), (second, 2)], vec![(first, 0), (second, 1)]]);
        // Entries that may never have been committed go again to all of them.
        o.adopt(GroupId(10), &[(stream(9, 2), StreamSeq(0)), (stream(9, 4), StreamSeq(1))]);
        assert_eq!(bases(&o, 10, 2), [(first, 0), (second, 0), (third, 0)]);
        assert_eq!(bases(&o, 10, 4), [(first, 0), (second, 1), (third, 1)]);
        // Its leaders' epochs go on from there.
        o.start_epoch(1);
        assert_eq!(o.streams.epoch, third);
        o.start_epoch(7);
        assert_eq!(o.streams.epoch, epoch_in_term(third, 7));
        assert!(third < o.streams.epoch && epoch_in_term(second, u64::MAX) < third);
    }

    /// An epoch records each stream's last sequence as its base; only an
    /// acknowledgement of the current epoch counts, and it drops the bases.
    #[test]
    fn epochs_keep_bases_until_the_destination_acknowledges_the_current_one() {
        let me = (DcId(1), GroupId(1));
        let mut o = Outbox::<Note>::new(me);
        let to = KeyAt { key: Key::new(0, 7), dc: DcId(1) };
        let mut new = Vec::new();
        for n in 1..=3 {
            o.enqueue(Key::new(0, 1), to, Some(GroupId(2)), Note(n), &mut new);
        }
        let key = new[0].0;
        o.start_epoch(5);
        o.enqueue(Key::new(0, 1), to, Some(GroupId(2)), Note(4), &mut new);
        o.start_epoch(7);
        // Not above the current one: nothing.
        o.start_epoch(7);
        o.start_epoch(6);
        assert_eq!((o.streams.epoch, o.streams.out[&key].epochs.clone()), (7, vec![(5, StreamSeq(3)), (7, StreamSeq(4))]));
        // An ack of an older epoch (or a newer one) is ignored: its mark may
        // count entries numbered again since.
        o.ack(key, 5, StreamSeq(4), &[], |_| None).unwrap();
        o.ack(key, 9, StreamSeq(4), &[], |_| None).unwrap();
        assert_eq!((o.streams.out[&key].applied, o.streams.out[&key].epochs.len()), (StreamSeq(0), 2));
        // The current epoch's: consumed entries go, and so do the bases.
        o.ack(key, 7, StreamSeq(2), &[], |_| None).unwrap();
        assert_eq!((o.streams.out[&key].applied, o.streams.out[&key].epochs.len()), (StreamSeq(2), 0));
        // The bases encode with the stream.
        o.start_epoch(8);
        let mut out = Vec::new();
        o.streams.encode::<Notes>(&mut out);
        assert_eq!(Streams::decode::<Notes>(&mut Dec::new(&out)).unwrap(), o.streams);
        // At most `EPOCHS_MAX` per stream: the oldest go.
        for e in 9..9 + EPOCHS_MAX as u64 {
            o.start_epoch(e);
        }
        let epochs = &o.streams.out[&key].epochs;
        assert_eq!((epochs.len(), epochs[0].0, epochs[EPOCHS_MAX - 1].0), (EPOCHS_MAX, 9, 8 + EPOCHS_MAX as u128));
        // A stream made in an epoch starts it at base 0 (its first entries
        // may renumber a lost window's); before any epoch, with none.
        let mut late = Outbox::<Note>::new(me);
        late.start_epoch(4);
        late.enqueue(Key::new(0, 1), to, Some(GroupId(2)), Note(9), &mut new);
        assert_eq!(late.streams.out[&key].epochs, vec![(4, StreamSeq(0))]);
        let mut fresh = Outbox::<Note>::new(me);
        fresh.enqueue(Key::new(0, 1), to, Some(GroupId(2)), Note(9), &mut new);
        assert!(fresh.streams.out[&key].epochs.is_empty());
    }

    #[test]
    fn one_position_lookup_for_repeated_sends_on_the_same_route() {
        use crate::positions::POSITION_READS;
        let mut o = Outbox::<Note>::new((DcId(1), GroupId(1)));
        let src = Key::new(0, 1);
        let to = KeyAt { key: Key::new(0, 7), dc: DcId(1) };
        let mut new = Vec::new();
        for n in 1..=4 {
            POSITION_READS.set(0);
            o.enqueue(src, to, Some(GroupId(2)), Note(n), &mut new);
            assert_eq!(POSITION_READS.get(), 1, "table probes for a single send");
            assert_eq!(new.len(), n as usize);
            assert_eq!(new.last(), Some(&(new[0].0, StreamSeq(u64::from(n)))));
        }
        // A move must still wait for the other stream.
        o.enqueue(src, to, Some(GroupId(3)), Note(5), &mut new);
        o.enqueue(src, to, Some(GroupId(2)), Note(6), &mut new);
        assert_eq!(new.len(), 4);
        assert!(!o.streams.held.is_empty());
    }

    #[test]
    fn one_send_during_a_snapshot_keeps_the_old_route_and_sequence() {
        use crate::positions::POSITION_READS;
        let mut o = Outbox::<Note>::new((DcId(1), GroupId(1)));
        let src = Key::new(0, 1);
        let to = KeyAt { key: Key::new(0, 7), dc: DcId(1) };
        let other = KeyAt { key: Key::new(1, 7), ..to };
        let mut new = Vec::new();
        o.enqueue(src, to, Some(GroupId(2)), Note(1), &mut new);
        let before = o.streams.pending.clone();
        o.streams.pending.snapshot_begin();
        POSITION_READS.set(0);
        o.enqueue(src, to, Some(GroupId(2)), Note(2), &mut new);
        let probes = POSITION_READS.get();
        o.enqueue(src, other, Some(GroupId(2)), Note(3), &mut new);
        o.enqueue(src, to, Some(GroupId(3)), Note(4), &mut new);
        assert_eq!(new.len(), 3);
        assert_eq!(o.streams.out.len(), 1);
        assert_eq!(o.streams.pending.len(), 2);
        assert_eq!(o.streams.pending.get(to.key), Some(&(to.dc, GroupId(2), StreamSeq(2))));
        assert_eq!(o.streams.pending.get(other.key), Some(&(other.dc, GroupId(2), StreamSeq(3))));
        let mut record = Vec::new();
        assert!(o.streams.pending.put_some(&mut record));
        let mut saved = crate::positions::Positions::default();
        assert_eq!(saved.read_some(&mut crate::codec::Dec::new(&record)).unwrap(), 1);
        assert_eq!(saved, before);
        assert_eq!(probes, 1, "table probes for a single send");
    }

    /// A stream whose destination acknowledged the epoch ending keeps that
    /// epoch, with the acknowledged mark as its base, in front of the new
    /// one: a destination back at an older epoch rebases to the mark. One
    /// still behind keeps its list as it was; before any epoch (epoch 0)
    /// nothing is kept.
    #[test]
    fn a_new_epoch_keeps_the_acknowledged_one_with_its_mark() {
        let me = (DcId(1), GroupId(1));
        let to = KeyAt { key: Key::new(0, 7), dc: DcId(1) };
        let mut o = Outbox::<Note>::new(me);
        let mut new = Vec::new();
        for n in 1..=4 {
            o.enqueue(Key::new(0, 1), to, Some(GroupId(2)), Note(n), &mut new);
        }
        let key = new[0].0;
        o.ack(key, 0, StreamSeq(1), &[], |_| None).unwrap();
        o.start_epoch(3);
        assert_eq!(o.streams.out[&key].epochs, vec![(3, StreamSeq(4))], "epoch 0 is not kept");
        o.ack(key, 3, StreamSeq(2), &[], |_| None).unwrap();
        assert!(o.streams.out[&key].epochs.is_empty());
        o.start_epoch(5);
        assert_eq!(o.streams.out[&key].epochs, vec![(3, StreamSeq(2)), (5, StreamSeq(4))]);
        // Not acknowledged since: the list only grows.
        o.enqueue(Key::new(0, 1), to, Some(GroupId(2)), Note(5), &mut new);
        o.start_epoch(6);
        assert_eq!(o.streams.out[&key].epochs, vec![(3, StreamSeq(2)), (5, StreamSeq(4)), (6, StreamSeq(5))]);
        let mut out = Vec::new();
        o.streams.encode::<Notes>(&mut out);
        assert_eq!(Streams::decode::<Notes>(&mut Dec::new(&out)).unwrap(), o.streams, "a valid list");
    }

    /// Restores of a double-restored group (2 -> 3 -> 4) learned out of
    /// order (`3 -> 4` before `2 -> 3`) and a stale retarget (`2 -> 3`
    /// after `2 -> 4`) both leave every stream, pending position and new
    /// entry pointing to the live group 4, never the dead group 3.
    #[test]
    fn out_of_order_and_stale_retargets_keep_the_newest_group() {
        let me = (DcId(1), GroupId(1));
        let to = KeyAt { key: Key::new(0, 7), dc: DcId(1) };
        let stream = |g| stream_key(me, DcId(1), GroupId(g));
        let from = |g| StreamKey { src_dc: DcId(1), src_group: GroupId(g), dst_dc: DcId(1), dst_group: GroupId(1) };

        // Part A: 3 -> 4 applies before 2 -> 3 while an outbox stream to 2 is live.
        let mut o = Outbox::<Note>::new(me);
        let mut new = Vec::new();
        o.enqueue(Key::new(0, 1), to, Some(GroupId(2)), Note(1), &mut new);
        let mut moved = Vec::new();
        o.retarget(GroupId(3), GroupId(4), 0, &mut moved).unwrap();
        o.retarget(GroupId(2), GroupId(3), 0, &mut moved).unwrap();
        assert_eq!(moved, vec![(stream(4), StreamSeq(1))]);
        assert!(o.streams.out.contains_key(&stream(4)) && !o.streams.out.contains_key(&stream(3)));
        new.clear();
        o.enqueue(Key::new(0, 1), to, Some(GroupId(2)), Note(2), &mut new);
        assert_eq!(new, vec![(stream(4), StreamSeq(2))]);
        assert_eq!([2, 3, 4].map(|g| o.takes(&from(g)).is_ok()), [false, false, true]);
        assert!(o.retarget(GroupId(4), GroupId(3), 0, &mut Vec::new()).is_err(), "resolved self-retarget is refused");

        // Part B: 2 -> 4 applies directly, then a stale 2 -> 3 arrives.
        let mut o2 = Outbox::<Note>::new(me);
        let mut new2 = Vec::new();
        o2.enqueue(Key::new(0, 1), to, Some(GroupId(2)), Note(1), &mut new2);
        o2.retarget(GroupId(2), GroupId(4), 0, &mut Vec::new()).unwrap();
        o2.retarget(GroupId(2), GroupId(3), 0, &mut Vec::new()).unwrap();
        new2.clear();
        o2.enqueue(Key::new(0, 1), to, Some(GroupId(2)), Note(2), &mut new2);
        assert_eq!(new2, vec![(stream(4), StreamSeq(2))]);
        assert_eq!(o2.streams.out.len(), 1);
    }

    /// Bounced entries accumulating while `Held::wait` pins requeue must spill
    /// to warm segments under `outbox_ram_cap`, keep `snapshot_begin` bounded,
    /// round-trip across snapshots, and deliver in exact FIFO order even if
    /// the first requeued wave bounces a second time.
    #[test]
    fn bounced_entries_spill_to_disk_bound_snapshots_and_keep_order() {
        use std::collections::BTreeMap;
        use plinth_core::cmd::{CoreCmd, Slice};
        use plinth_core::config::Tune;
        use plinth_core::LogIndex;
        use crate::streams::ENTRIES_ENCODED;
        use crate::tiny::{TinyCmd, TinyEngine};
        use crate::{Effects, HeldTurns, OutboxNext, State};

        let mut state = State::<TinyEngine<0>>::new(GroupId(1), DcId(1), &Tune::default());
        let mut files: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        let mut index = 0u64;

        let apply_one = |s: &mut State<TinyEngine<0>>, files: &mut BTreeMap<String, Vec<u8>>, index: &mut u64, cmd: TinyCmd| {
            *index += 1;
            let mut fx = Effects::default();
            s.apply(LogIndex(*index), 1, LogTime(*index * 1_000), &[cmd], &mut fx);
            for f in fx.files.drain(..) {
                let file = files.entry(f.path).or_default();
                assert_eq!(file.len() as u64, f.offset);
                file.extend_from_slice(&f.bytes);
            }
            fx
        };
        let run_slices = |s: &mut State<TinyEngine<0>>, files: &mut BTreeMap<String, Vec<u8>>, index: &mut u64| {
            while let Some(cmd) = s.due_slice(LogTime((*index + 1) * 1_000), false) {
                apply_one(s, files, index, cmd);
            }
        };
        let read_stream = |s: &State<TinyEngine<0>>, files: &BTreeMap<String, Vec<u8>>, stream: StreamKey| -> Vec<StreamEntry<Note>> {
            let mut out: Vec<StreamEntry<Note>> = Vec::new();
            loop {
                let from = StreamSeq(out.last().map_or(0, |e| e.seq.0) + 1);
                match s.outbox_next(stream, from, usize::MAX) {
                    OutboxNext::Read(r) => {
                        let bytes = &files[&r.path][r.offset as usize..r.offset as usize + r.len as usize];
                        out.extend(s.outbox_spilled(stream, from, usize::MAX, bytes).expect("spilled stream record"));
                    }
                    OutboxNext::Entries(ram) => {
                        out.extend(ram);
                        return out;
                    }
                }
            }
        };

        apply_one(
            &mut state,
            &mut files,
            &mut index,
            TinyCmd::from(CoreCmd::SetGroupTune(GroupTune { outbox_ram_cap: 64, ..GroupTune::default() })),
        );

        let (src, k) = (Key::new(0, 1), Key::new(0, 7));
        let to = KeyAt { key: k, dc: DcId(2) };
        let mut new = Vec::new();
        const SENT: u32 = 1_500;
        const LATER: u32 = 300;
        for n in 0..SENT {
            state.sh.outbox.enqueue(src, to, Some(GroupId(9)), Note(n), &mut new);
            if n % 64 == 63 {
                run_slices(&mut state, &mut files, &mut index);
            }
        }
        run_slices(&mut state, &mut files, &mut index);
        let old_stream = new[0].0;

        // Bounce all but the last entry so `Held::wait` keeps requeue blocked.
        let all_sent = read_stream(&state, &files, old_stream);
        assert_eq!(all_sent.len(), SENT as usize);
        for chunk in all_sent[..SENT as usize - 1].chunks(64) {
            let applied = chunk.last().unwrap().seq;
            state.sh.outbox.ack(old_stream, 0, applied, chunk, |_| None).unwrap();
            run_slices(&mut state, &mut files, &mut index);
        }
        // Enqueue newer writes while bouncing so both `bounced` and `later` spill.
        for n in SENT..SENT + LATER {
            state.sh.outbox.enqueue(src, to, Some(GroupId(9)), Note(n), &mut new);
            if n % 64 == 63 {
                run_slices(&mut state, &mut files, &mut index);
            }
        }
        run_slices(&mut state, &mut files, &mut index);

        assert_eq!(state.sh.outbox.tally.held_total(), u64::from(SENT - 1 + LATER));
        assert!(
            state.sh.outbox.tally.held_in_ram() <= 64,
            "bounced entries bypassed outbox_ram_cap: {} held in RAM",
            state.sh.outbox.tally.held_in_ram(),
        );

        // Snapshot begins with bounded RAM entries encoded and restores identically.
        apply_one(&mut state, &mut files, &mut index, TinyCmd::from(CoreCmd::Slice(Slice { close: true })));
        state.snapshot_whole();
        ENTRIES_ENCODED.set(0);
        state.snapshot_begin().unwrap();
        assert!(
            ENTRIES_ENCODED.get() <= 128,
            "snapshot_begin synchronously encoded {} entries",
            ENTRIES_ENCODED.get(),
        );
        let snap: Vec<u8> = std::iter::from_fn(|| state.snapshot_next(1 << 20)).flatten().collect();
        let mut restored = State::<TinyEngine<0>>::new(GroupId(1), DcId(1), &Tune::default());
        restored.restore_chunk(&snap).unwrap();
        restored.restore_finish(state.applied()).unwrap();
        assert_eq!(restored.sh.outbox.streams, state.sh.outbox.streams);
        assert_eq!((&restored.sh.outbox.tally, restored.sh.outbox.bytes), (&state.sh.outbox.tally, state.sh.outbox.bytes));

        // Finish draining the old stream so `Held::wait` clears.
        let last_entry = all_sent.last().unwrap().clone();
        restored.sh.outbox.ack(old_stream, 0, last_entry.seq, &[last_entry], |_| None).unwrap();
        run_slices(&mut restored, &mut files, &mut index);

        // Requeue to GroupId(8), bouncing the first requeued wave once more to
        // verify re-bounce ordering ahead of remaining spilled bounce records.
        let new_stream = stream_key((DcId(1), GroupId(1)), DcId(2), GroupId(8));
        let group_of = |_, _| Some(GroupId(8));
        let mut turns = HeldTurns::default();
        let mut rebounced = false;
        let mut steps = 0;
        while restored.has_held() {
            steps += 1;
            assert!(steps < 500, "requeue stuck with {} held", restored.sh.outbox.tally.held_total());
            let due = restored.requeue_due(group_of, &[], 64);
            let read = restored.requeue_read(&mut turns, group_of).map(|r| {
                let bytes: Vec<Vec<u8>> = r.reads().iter().map(|f| files[&f.path][f.offset as usize..f.offset as usize + f.len as usize].to_vec()).collect();
                restored.requeue_records(&mut turns, r, Some(bytes), group_of).expect("whole held records")
            });
            assert!(due.is_some() || read.is_some() || restored.due_slice(LogTime((index + 1) * 1_000), false).is_some());
            for cmd in due.into_iter().chain(read) {
                apply_one(&mut restored, &mut files, &mut index, cmd);
            }
            run_slices(&mut restored, &mut files, &mut index);
            if !rebounced && restored.outbox_last(new_stream).0 > 0 {
                rebounced = true;
                let first_wave = read_stream(&restored, &files, new_stream);
                let applied = first_wave.last().unwrap().seq;
                restored.sh.outbox.ack(new_stream, 0, applied, &first_wave, |_| None).unwrap();
                run_slices(&mut restored, &mut files, &mut index);
            }
        }
        assert!(rebounced, "expected first requeued batch to rebounce");
        let delivered = read_stream(&restored, &files, new_stream);
        let notes: Vec<u32> = delivered.iter().map(|e| e.item.0).collect();
        assert!(notes.into_iter().eq(0..SENT + LATER), "entries must arrive once in exact order");
        assert!(
            delivered.iter().enumerate().all(|(i, e)| e.unblocks == (i == 0)),
            "only the first entry must carry unblocks",
        );
    }

    /// A key that moved home while its `HeldKey::Dst` list holds multiple
    /// spilled records (in `bounced_disk` and `disk`) must rehome cleanly to
    /// the new DC without bouncing its first chunk back to the old DC forever,
    /// round-tripping across snapshots and delivering in exact FIFO order.
    #[test]
    fn moved_key_with_spilled_held_entries_rehomes_without_livelock() {
        use std::collections::BTreeMap;
        use plinth_core::cmd::{CoreCmd, Slice};
        use plinth_core::config::Tune;
        use plinth_core::LogIndex;
        use crate::tiny::{TinyCmd, TinyEngine};
        use crate::{Effects, HeldTurns, OutboxNext, State};

        let mut state = State::<TinyEngine<0>>::new(GroupId(1), DcId(1), &Tune::default());
        let mut files: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        let mut index = 0u64;

        let apply_one = |s: &mut State<TinyEngine<0>>, files: &mut BTreeMap<String, Vec<u8>>, index: &mut u64, cmd: TinyCmd| {
            *index += 1;
            let mut fx = Effects::default();
            s.apply(LogIndex(*index), 1, LogTime(*index * 1_000), &[cmd], &mut fx);
            for f in fx.files.drain(..) {
                let file = files.entry(f.path).or_default();
                assert_eq!(file.len() as u64, f.offset);
                file.extend_from_slice(&f.bytes);
            }
            fx
        };
        let run_slices = |s: &mut State<TinyEngine<0>>, files: &mut BTreeMap<String, Vec<u8>>, index: &mut u64| {
            while let Some(cmd) = s.due_slice(LogTime((*index + 1) * 1_000), false) {
                apply_one(s, files, index, cmd);
            }
        };
        let read_from = |s: &State<TinyEngine<0>>, files: &BTreeMap<String, Vec<u8>>, stream: StreamKey, start: StreamSeq, limit: usize| -> Vec<StreamEntry<Note>> {
            let mut out: Vec<StreamEntry<Note>> = Vec::new();
            let mut from = start;
            while out.len() < limit {
                let want = limit - out.len();
                match s.outbox_next(stream, from, want) {
                    OutboxNext::Read(r) => {
                        let bytes = &files[&r.path][r.offset as usize..r.offset as usize + r.len as usize];
                        let got = s.outbox_spilled(stream, from, want, bytes).expect("spilled stream record");
                        if got.is_empty() {
                            break;
                        }
                        from = StreamSeq(got.last().unwrap().seq.0 + 1);
                        out.extend(got);
                    }
                    OutboxNext::Entries(ram) => {
                        out.extend(ram);
                        break;
                    }
                }
            }
            out
        };

        apply_one(
            &mut state,
            &mut files,
            &mut index,
            TinyCmd::from(CoreCmd::SetGroupTune(GroupTune { outbox_ram_cap: 64, ..GroupTune::default() })),
        );

        let (src, k) = (Key::new(0, 1), Key::new(0, 7));
        let old_to = KeyAt { key: k, dc: DcId(1) };
        let mut new = Vec::new();
        const SENT: u32 = 9_000;
        const LATER: u32 = 1_000;
        for n in 0..SENT {
            state.sh.outbox.enqueue(src, old_to, Some(GroupId(2)), Note(n), &mut new);
            if n % 4_096 == 4_095 {
                run_slices(&mut state, &mut files, &mut index);
            }
        }
        run_slices(&mut state, &mut files, &mut index);
        let old_stream = new[0].0;

        // Bounce all SENT entries while the key is frozen in DC 1 (before
        // Release reports the new home), spilling multiple records into
        // `bounced_disk` and `disk`.
        let all_sent = read_from(&state, &files, old_stream, StreamSeq(1), usize::MAX);
        assert_eq!(all_sent.len(), SENT as usize);
        for chunk in all_sent.chunks(4_500) {
            let applied = chunk.last().unwrap().seq;
            state.sh.outbox.ack(old_stream, 0, applied, chunk, |_| None).unwrap();
            run_slices(&mut state, &mut files, &mut index);
        }
        for n in SENT..SENT + LATER {
            state.sh.outbox.enqueue(src, old_to, Some(GroupId(2)), Note(n), &mut new);
        }
        run_slices(&mut state, &mut files, &mut index);
        assert!(state.sh.outbox.streams.held[&HeldKey::Dst(DcId(1), MoveUnit::Key(k))].has_disk());

        // Key finishes Release(home = DC 2): future deliveries to DC 1 bounce
        // naming DC 2, delivered in 64-entry frames as the real outbox does.
        let group_of = |dc: DcId, _| Some(if dc == DcId(1) { GroupId(2) } else { GroupId(9) });
        let new_stream = stream_key((DcId(1), GroupId(1)), DcId(2), GroupId(9));
        let mut turns = HeldTurns::default();
        let mut snap_checked = false;
        let mut steps = 0;
        while state.has_held() || state.outbox_acked(old_stream) < state.outbox_last(old_stream) {
            steps += 1;
            assert!(
                steps < 400,
                "livelock: {} held ({:?}), old_stream acked={}/{}",
                state.sh.outbox.tally.held_total(),
                state.sh.outbox.streams.held.keys().collect::<Vec<_>>(),
                state.outbox_acked(old_stream).0,
                state.outbox_last(old_stream).0,
            );
            // Deliver one 64-entry frame on old_stream and bounce it with home = DC 2.
            let acked = state.outbox_acked(old_stream);
            if acked < state.outbox_last(old_stream) {
                let frame = read_from(&state, &files, old_stream, StreamSeq(acked.0 + 1), 64);
                let applied = frame.last().unwrap().seq;
                state.sh.outbox.ack(old_stream, 0, applied, &frame, |_| Some(DcId(2))).unwrap();
                run_slices(&mut state, &mut files, &mut index);
                // Verify snapshot + recount right after rehome while disk records
                // are still under `HeldKey::Dst(DC 2, Key(k))`.
                if !snap_checked
                    && state
                        .sh
                        .outbox
                        .streams
                        .held
                        .get(&HeldKey::Dst(DcId(2), MoveUnit::Key(k)))
                        .is_some_and(Held::has_disk)
                {
                    snap_checked = true;
                    let live = (state.sh.outbox.tally.clone(), state.sh.outbox.bytes, state.sh.outbox.slack);
                    state.sh.outbox.recount(64);
                    assert_eq!((state.sh.outbox.tally.clone(), state.sh.outbox.bytes, state.sh.outbox.slack), live);
                    apply_one(&mut state, &mut files, &mut index, TinyCmd::from(CoreCmd::Slice(Slice { close: true })));
                    state.snapshot_whole();
                    state.snapshot_begin().unwrap();
                    let snap: Vec<u8> = std::iter::from_fn(|| state.snapshot_next(1 << 20)).flatten().collect();
                    let mut restored = State::<TinyEngine<0>>::new(GroupId(1), DcId(1), &Tune::default());
                    restored.restore_chunk(&snap).unwrap();
                    restored.restore_finish(state.applied()).unwrap();
                    assert_eq!(restored.sh.outbox.streams, state.sh.outbox.streams);
                    assert_eq!(restored.sh.outbox.tally, state.sh.outbox.tally);
                    state = restored;
                }
            }
            let due = state.requeue_due(group_of, &[], 64);
            let read = state.requeue_read(&mut turns, group_of).map(|r| {
                let bytes: Vec<Vec<u8>> =
                    r.reads().iter().map(|f| files[&f.path][f.offset as usize..f.offset as usize + f.len as usize].to_vec()).collect();
                state.requeue_records(&mut turns, r, Some(bytes), group_of).expect("whole held records")
            });
            for cmd in due.into_iter().chain(read) {
                apply_one(&mut state, &mut files, &mut index, cmd);
            }
            run_slices(&mut state, &mut files, &mut index);
        }

        assert!(snap_checked, "expected spilled held entries to rehome to DC 2 while still on disk");
        let delivered = read_from(&state, &files, new_stream, StreamSeq(1), usize::MAX);
        assert_eq!(delivered.len(), (SENT + LATER) as usize);
        assert!(delivered.iter().map(|e| e.item.0).eq(0..SENT + LATER), "exact FIFO order at DC 2");
        assert!(delivered.iter().enumerate().all(|(i, e)| e.unblocks == (i == 0)));
    }

    /// A moved key blocked behind a spilled `HeldKey::Dst(old_dc, VShard)` or
    /// a `HeldKey::Dc(old_dc)` queue must drain the mixed list without
    /// livelocking and deliver every key's entries in exact FIFO order.
    #[test]
    fn moved_key_behind_spilled_vshard_and_dc_queue_rehomes_without_livelock() {
        use std::collections::BTreeMap;
        use plinth_core::cmd::CoreCmd;
        use plinth_core::config::Tune;
        use plinth_core::LogIndex;
        use crate::tiny::{TinyCmd, TinyEngine};
        use crate::{Effects, HeldTurns, OutboxNext, State};

        let apply_one = |s: &mut State<TinyEngine<0>>, files: &mut BTreeMap<String, Vec<u8>>, index: &mut u64, cmd: TinyCmd| {
            *index += 1;
            let mut fx = Effects::default();
            s.apply(LogIndex(*index), 1, LogTime(*index * 1_000), &[cmd], &mut fx);
            for f in fx.files.drain(..) {
                let file = files.entry(f.path).or_default();
                assert_eq!(file.len() as u64, f.offset);
                file.extend_from_slice(&f.bytes);
            }
        };
        let run_slices = |s: &mut State<TinyEngine<0>>, files: &mut BTreeMap<String, Vec<u8>>, index: &mut u64| {
            while let Some(cmd) = s.due_slice(LogTime((*index + 1) * 1_000), false) {
                apply_one(s, files, index, cmd);
            }
        };
        let read_from = |s: &State<TinyEngine<0>>, files: &BTreeMap<String, Vec<u8>>, stream: StreamKey, start: StreamSeq, limit: usize| -> Vec<StreamEntry<Note>> {
            let mut out: Vec<StreamEntry<Note>> = Vec::new();
            let mut from = start;
            while out.len() < limit {
                let want = limit - out.len();
                match s.outbox_next(stream, from, want) {
                    OutboxNext::Read(r) => {
                        let bytes = &files[&r.path][r.offset as usize..r.offset as usize + r.len as usize];
                        let got = s.outbox_spilled(stream, from, want, bytes).expect("spilled stream record");
                        if got.is_empty() {
                            break;
                        }
                        from = StreamSeq(got.last().unwrap().seq.0 + 1);
                        out.extend(got);
                    }
                    OutboxNext::Entries(ram) => {
                        out.extend(ram);
                        break;
                    }
                }
            }
            out
        };

        let (src, k) = (Key::new(0, 1), Key::new(0, 7));
        let k2 = (8..).map(|id| Key::new(0, id)).find(|x| x.vshard() == k.vshard()).unwrap();
        let other = (8..).map(|id| Key::new(0, id)).find(|x| x.vshard() != k.vshard()).unwrap();
        let old_stream = stream_key((DcId(1), GroupId(1)), DcId(1), GroupId(2));
        let new_stream = stream_key((DcId(1), GroupId(1)), DcId(2), GroupId(9));
        let group_of = |dc: DcId, _| Some(if dc == DcId(1) { GroupId(2) } else { GroupId(9) });

        // Part A: spilled `HeldKey::Dst(DC 1, VShard(v))` with > REQUEUE_MAX
        // entries for moved key `k` interleaved with staying sibling `k2`.
        {
            let mut state = State::<TinyEngine<0>>::new(GroupId(1), DcId(1), &Tune::default());
            let mut files: BTreeMap<String, Vec<u8>> = BTreeMap::new();
            let mut index = 0u64;
            apply_one(
                &mut state,
                &mut files,
                &mut index,
                TinyCmd::from(CoreCmd::SetGroupTune(GroupTune { outbox_ram_cap: 64, ..GroupTune::default() })),
            );
            let mut new = Vec::new();
            let mut want_k = Vec::new();
            let mut want_k2 = Vec::new();
            // Fill `Dst(DC 1, VShard(v))` with 5,000 entries for `k` and 100
            // for `k2` while `group` is unknown, spilling multiple records.
            // Cap `outbox_ram_cap` high briefly? No: `apart_max` for cap 64 is
            // 4, so use a known group behind an earlier stream to hold in
            // `Dst(DC 1, VShard(v))` without triggering `HeldKey::Dc`.
            state.sh.outbox.enqueue(src, KeyAt { key: k, dc: DcId(1) }, Some(GroupId(2)), Note(0), &mut new);
            want_k.push(0u32);
            let mut seq = 1u32;
            for i in 0..5_000u32 {
                // `behind` GroupId(2) routes into `Dst(DC 1, VShard(v))` without `Dc`.
                state.sh.outbox.enqueue(src, KeyAt { key: k, dc: DcId(1) }, Some(GroupId(3)), Note(seq), &mut new);
                want_k.push(seq);
                seq += 1;
                if i % 50 == 0 {
                    state.sh.outbox.enqueue(src, KeyAt { key: k2, dc: DcId(1) }, Some(GroupId(3)), Note(seq), &mut new);
                    want_k2.push(seq);
                    seq += 1;
                }
                if seq % 4_096 == 0 {
                    run_slices(&mut state, &mut files, &mut index);
                }
            }
            run_slices(&mut state, &mut files, &mut index);
            assert!(state.sh.outbox.streams.held[&HeldKey::Dst(DcId(1), MoveUnit::VShard(k.vshard()))].has_disk());
            assert!(!state.sh.outbox.streams.held.contains_key(&HeldKey::Dc(DcId(1))));

            let mut got_k2 = Vec::new();
            let mut turns = HeldTurns::default();
            let mut steps = 0;
            while state.has_held() || state.outbox_acked(old_stream) < state.outbox_last(old_stream) {
                steps += 1;
                assert!(steps < 600, "vshard-spill livelock: {} held", state.sh.outbox.tally.held_total());
                let acked = state.outbox_acked(old_stream);
                if acked < state.outbox_last(old_stream) {
                    let frame = read_from(&state, &files, old_stream, StreamSeq(acked.0 + 1), 64);
                    let applied = frame.last().unwrap().seq;
                    let mut bounced = Vec::new();
                    for e in frame {
                        if e.key == k {
                            bounced.push(e);
                        } else {
                            got_k2.push(e.item.0);
                        }
                    }
                    state.sh.outbox.ack(old_stream, 0, applied, &bounced, |key| (key == k).then_some(DcId(2))).unwrap();
                    run_slices(&mut state, &mut files, &mut index);
                }
                let due = state.requeue_due(group_of, &[], 64);
                let read = state.requeue_read(&mut turns, group_of).map(|r| {
                    let bytes: Vec<Vec<u8>> =
                        r.reads().iter().map(|f| files[&f.path][f.offset as usize..f.offset as usize + f.len as usize].to_vec()).collect();
                    state.requeue_records(&mut turns, r, Some(bytes), group_of).expect("whole held records")
                });
                for cmd in due.into_iter().chain(read) {
                    apply_one(&mut state, &mut files, &mut index, cmd);
                }
                run_slices(&mut state, &mut files, &mut index);
            }
            let got_k: Vec<u32> = read_from(&state, &files, new_stream, StreamSeq(1), usize::MAX).into_iter().map(|e| e.item.0).collect();
            assert_eq!(got_k, want_k, "all moved-key entries arrive at DC 2 in FIFO order");
            assert_eq!(got_k2, want_k2, "all sibling-key entries arrive at DC 1 in FIFO order");
        }

        // Part B: `HeldKey::Dc(DC 1)` in RAM alongside > REQUEUE_MAX bounced
        // entries for moved key `k` in `HeldKey::Dst(DC 1, Key(k))` (all in RAM).
        {
            let mut state = State::<TinyEngine<0>>::new(GroupId(1), DcId(1), &Tune::default());
            let mut files: BTreeMap<String, Vec<u8>> = BTreeMap::new();
            let mut index = 0u64;
            apply_one(
                &mut state,
                &mut files,
                &mut index,
                TinyCmd::from(CoreCmd::SetGroupTune(GroupTune { outbox_ram_cap: 100_000, ..GroupTune::default() })),
            );
            let mut new = Vec::new();
            const FIRST: u32 = 5_000;
            const TAIL: u32 = 10;
            for n in 0..FIRST {
                state.sh.outbox.enqueue(src, KeyAt { key: k, dc: DcId(1) }, Some(GroupId(2)), Note(n), &mut new);
            }
            let sent = read_from(&state, &files, old_stream, StreamSeq(1), usize::MAX);
            state.sh.outbox.ack(old_stream, 0, sent.last().unwrap().seq, &sent, |_| None).unwrap();
            // Trigger `HeldKey::Dc(DC 1)` in RAM and place trailing entries for `k` inside it.
            let apart = state.sh.outbox.tally.apart_max();
            for n in 0..=apart {
                state.sh.outbox.enqueue(src, KeyAt { key: other, dc: DcId(1) }, None, Note(n as u32), &mut new);
            }
            for n in FIRST..FIRST + TAIL {
                state.sh.outbox.enqueue(src, KeyAt { key: k, dc: DcId(1) }, None, Note(n), &mut new);
            }
            assert!(state.sh.outbox.streams.held.contains_key(&HeldKey::Dc(DcId(1))));
            assert!(state.sh.outbox.streams.held.contains_key(&HeldKey::Dst(DcId(1), MoveUnit::Key(k))));

            let mut turns = HeldTurns::default();
            let mut steps = 0;
            while state.has_held() || state.outbox_acked(old_stream) < state.outbox_last(old_stream) {
                steps += 1;
                assert!(steps < 600, "dc-queue livelock: {} held", state.sh.outbox.tally.held_total());
                let acked = state.outbox_acked(old_stream);
                if acked < state.outbox_last(old_stream) {
                    let frame = read_from(&state, &files, old_stream, StreamSeq(acked.0 + 1), 64);
                    let applied = frame.last().unwrap().seq;
                    let bounced: Vec<_> = frame.into_iter().filter(|e| e.key == k).collect();
                    state.sh.outbox.ack(old_stream, 0, applied, &bounced, |key| (key == k).then_some(DcId(2))).unwrap();
                }
                if let Some(due) = state.requeue_due(group_of, &[], 64) {
                    apply_one(&mut state, &mut files, &mut index, due);
                }
                if steps == 2 {
                    assert!(
                        !state.sh.outbox.streams.held.contains_key(&HeldKey::Dc(DcId(1))),
                        "Dst(Key) must not starve HeldKey::Dc",
                    );
                }
                if let Some(read) = state.requeue_read(&mut turns, group_of).map(|r| {
                    let bytes: Vec<Vec<u8>> =
                        r.reads().iter().map(|f| files[&f.path][f.offset as usize..f.offset as usize + f.len as usize].to_vec()).collect();
                    state.requeue_records(&mut turns, r, Some(bytes), group_of).expect("whole held records")
                }) {
                    apply_one(&mut state, &mut files, &mut index, read);
                }
            }
            let got_k: Vec<u32> = read_from(&state, &files, new_stream, StreamSeq(1), usize::MAX).into_iter().map(|e| e.item.0).collect();
            assert!(got_k.into_iter().eq(0..FIRST + TAIL), "exact FIFO order across Dc(old_dc) drain and rehome");
        }
    }

    /// Replaying a `Requeue` command whose `RecordAt` names the original group
    /// `G1` on a rescued group `G2` (before `StreamEpoch::Adopt`) must
    /// decrement `tally.segs` using the popped `HeldSpill`'s `WarmRef` (`G2`),
    /// not the command's `G1` ref.
    #[test]
    fn requeue_during_rescue_replay_decrements_new_groups_segment_tally() {
        use std::collections::BTreeMap;
        use plinth_core::cmd::{CoreCmd, Slice};
        use plinth_core::config::Tune;
        use plinth_core::LogIndex;
        use crate::tiny::{TinyCmd, TinyEngine};
        use crate::{Effects, HeldTurns, State};

        let apply_one = |s: &mut State<TinyEngine<0>>, files: &mut BTreeMap<String, Vec<u8>>, index: u64, cmd: TinyCmd| {
            let mut fx = Effects::default();
            s.apply(LogIndex(index), 1, LogTime(index * 1_000), &[cmd], &mut fx);
            for f in fx.files.drain(..) {
                let file = files.entry(f.path).or_default();
                assert_eq!(file.len() as u64, f.offset);
                file.extend_from_slice(&f.bytes);
            }
        };

        let (g1, g2) = (GroupId(1), GroupId(2));
        let tune_cmd = || TinyCmd::from(CoreCmd::SetGroupTune(GroupTune { outbox_ram_cap: 1, ..GroupTune::default() }));
        let slice_cmd = || TinyCmd::from(CoreCmd::Slice(Slice { close: true }));
        let enqueue_held = |s: &mut State<TinyEngine<0>>| {
            let mut new = Vec::new();
            let src = Key::new(0, 1);
            let to = KeyAt { key: Key::new(0, 7), dc: DcId(1) };
            for n in 0..10u32 {
                s.sh.outbox.enqueue(src, to, None, Note(n), &mut new);
            }
        };

        // Original group G1 spills held entries at index 2 and builds a Requeue
        // command whose HeldRecords carry `RecordAt { group: G1, seg: 2, .. }`.
        let mut s1 = State::<TinyEngine<0>>::new(g1, DcId(1), &Tune::default());
        let mut files1 = BTreeMap::new();
        apply_one(&mut s1, &mut files1, 1, tune_cmd());
        enqueue_held(&mut s1);
        apply_one(&mut s1, &mut files1, 2, slice_cmd());
        assert_eq!(s1.keep_warm(), vec![LogIndex(2)]);

        let mut turns = HeldTurns::default();
        let group_of = |_: DcId, _| Some(GroupId(9));
        let read = s1.requeue_read(&mut turns, group_of).expect("spilled held records");
        let bytes: Vec<Vec<u8>> = read
            .reads()
            .iter()
            .map(|f| files1[&f.path][f.offset as usize..f.offset as usize + f.len as usize].to_vec())
            .collect();
        let requeue_cmd = s1.requeue_records(&mut turns, read, Some(bytes), group_of).expect("requeue command");

        // Rescued group G2 replays G1's log up through the Requeue before Adopt:
        // its Slice at index 2 wrote the held records under G2, so replaying the
        // G1-tagged Requeue must release G2's segment 2 from `tally.segs`.
        let mut s2 = State::<TinyEngine<0>>::new(g2, DcId(1), &Tune::default());
        let mut files2 = BTreeMap::new();
        apply_one(&mut s2, &mut files2, 1, tune_cmd());
        enqueue_held(&mut s2);
        apply_one(&mut s2, &mut files2, 2, slice_cmd());
        assert_eq!(s2.keep_warm(), vec![LogIndex(2)]);

        apply_one(&mut s2, &mut files2, 3, requeue_cmd);
        assert!(!s2.has_held(), "all held entries should be requeued");
        assert!(s2.keep_warm().is_empty(), "G2 segment 2 must be released from tally.segs, still had {:?}", s2.keep_warm());
        let tally_after = s2.sh.outbox.tally.clone();
        s2.sh.outbox.recount(1);
        assert_eq!(tally_after, s2.sh.outbox.tally, "tally must match recount after rescue replay");
    }
}
