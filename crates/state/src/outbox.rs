//! The group's outbox bookkeeping: its streams and held
//! entries, with the totals kept by each change. Shell code: the engine's
//! items pass through without being looked inside.
//!
//! Every new entry goes through [`Outbox::place`]: it is sequenced on the
//! stream to its group, or held under a key when it must wait. Acknowledgements
//! drop consumed entries and hold the bounced
//! ones again; `Requeue` puts held entries back on streams, in order.

use plinth_core::cmd::{ForgetStreams, HeldKey, Requeue};
use plinth_core::engine::{Item, StreamEntry};
use plinth_core::{KeyAt, Key, DcId, GroupId, MoveUnit, StreamKey, StreamSeq};

use crate::streams::{entry_ram, held_ram, stream_key, unit_has, Dst, HeldEntry, OutEntry, OutboxTally, Streams};

/// The outbox of one group.
pub struct Outbox<I> {
    /// This group as a stream end.
    pub me: Dst,
    /// Delivery streams of the group and held entries.
    pub streams: Streams<I>,
    /// Outbox totals: entries per destination group in RAM, on disk and held,
    /// spilled records per segment, destinations over
    /// the cap.
    pub tally: OutboxTally,
    /// Estimated RAM of all outbox entries, held ones included.
    pub bytes: usize,
    /// Estimated RAM of the unused part of the outbox queue buffers.
    pub slack: usize,
}

impl<I: Item> Outbox<I> {
    /// No streams, for group `me`.
    pub fn new(me: Dst) -> Self {
        Self { me, streams: Streams::default(), tally: OutboxTally::default(), bytes: 0, slack: 0 }
    }

    /// Route one new outbox entry for key `to`, made by a command on key
    /// `src`, going to `group` (`None`: not known; the leader's map decides
    /// later). A sequenced entry is added to `new`.
    pub fn enqueue(&mut self, src: Key, to: KeyAt, group: Option<GroupId>, item: I, new: &mut Vec<(StreamKey, StreamSeq)>) {
        self.place(HeldEntry { src: Some(src), to, group, item }, false, new);
    }

    /// Put `e` on its group's stream, or hold it if it must wait.
    /// `unblocks`: it bounced before and every earlier entry for its key
    /// was consumed since (see `StreamEntry::unblocks`).
    fn place(&mut self, e: HeldEntry<I>, unblocks: bool, new: &mut Vec<(StreamKey, StreamSeq)>) {
        match self.hold_key(&e) {
            // Held again: a requeued bounced entry stays in front, marked.
            Some(key) => self.hold(key, e, unblocks),
            None => self.sequence(e, unblocks, new),
        }
    }

    /// The held key `e` must wait under, if any. In this order:
    /// a held key of its source unit, of its destination key, of its
    /// destination vshard; then its group not known, or its vshard's
    /// entries still pending on another group's stream. Once one entry of
    /// a key waits, every later one does, so order per key is kept.
    fn hold_key(&self, e: &HeldEntry<I>) -> Option<HeldKey> {
        let held = &self.streams.held;
        let v = e.to.key.vshard();
        let by_vshard = HeldKey::Dst(e.to.dc, MoveUnit::VShard(v));
        if !held.is_empty() {
            let by_src = e.src.into_iter().flat_map(|s| [HeldKey::Src(MoveUnit::Key(s)), HeldKey::Src(MoveUnit::VShard(s.vshard()))]);
            let by_key = HeldKey::Dst(e.to.dc, MoveUnit::Key(e.to.key));
            if let Some(k) = by_src.chain([by_key, by_vshard]).find(|k| held.contains_key(k)) {
                return Some(k);
            }
        }
        let Some(group) = e.group else {
            return Some(by_vshard);
        };
        match self.streams.pending_on(self.me, e.to.dc, v) {
            Some(other) if other != group => Some(by_vshard),
            _ => None,
        }
    }

    /// Hold `e` under `key`: in front with the other bounced entries
    /// (`bounced`), or at the back.
    fn hold(&mut self, key: HeldKey, e: HeldEntry<I>, bounced: bool) {
        self.tally.add_held(&e);
        self.bytes += held_ram(&e);
        let h = self.streams.held.entry(key).or_default();
        if bounced {
            h.bounced.push_back(e);
        } else {
            h.later.push_back(e);
        }
    }

    /// Hold an entry the destination bounced on `stream`: with its key's
    /// held entries, else its vshard's, else under its key. `last` is the
    /// stream's last sequence now: entries up to it
    /// for this key may still be on the way and bounce too, so the key
    /// waits for them (`Held::wait`). For a key that moved home to another
    /// DC, its entries held for the old home go first (`rehome`).
    fn hold_bounced(&mut self, e: HeldEntry<I>, stream: StreamKey, last: StreamSeq) {
        if e.to.dc != stream.dst_dc {
            self.rehome(e.to.key, stream.dst_dc, e.to.dc);
        }
        let by_key = HeldKey::Dst(e.to.dc, MoveUnit::Key(e.to.key));
        let by_vshard = HeldKey::Dst(e.to.dc, MoveUnit::VShard(e.to.key.vshard()));
        let key = if !self.streams.held.contains_key(&by_key) && self.streams.held.contains_key(&by_vshard) { by_vshard } else { by_key };
        self.hold(key, e, true);
        if let Some(h) = self.streams.held.get_mut(&key) {
            match h.wait.iter_mut().find(|(k, _)| *k == stream) {
                Some(w) => w.1 = w.1.max(last),
                None => h.wait.push((stream, last)),
            }
        }
    }

    /// Key `b` moved home from DC `from` to DC `to`: its entries held for
    /// `from` under its own key (bounced earlier, while it was frozen there,
    /// and the later ones queued behind them) are older than any entry of
    /// it bouncing back now, so they move in front of those, under its key
    /// for `to`, in order. Their group is found again.
    fn rehome(&mut self, b: Key, from: DcId, to: DcId) {
        let Some(old) = self.streams.held.remove(&HeldKey::Dst(from, MoveUnit::Key(b))) else {
            return;
        };
        let moved = |tally: &mut OutboxTally, mut e: HeldEntry<I>| {
            tally.sub_held(&e);
            e.to.dc = to;
            e.group = None;
            tally.add_held(&e);
            e
        };
        let h = self.streams.held.entry(HeldKey::Dst(to, MoveUnit::Key(b))).or_default();
        for e in old.bounced {
            h.bounced.push_back(moved(&mut self.tally, e));
        }
        for e in old.later {
            h.later.push_back(moved(&mut self.tally, e));
        }
        for (stream, last) in old.wait {
            match h.wait.iter_mut().find(|(k, _)| *k == stream) {
                Some(w) => w.1 = w.1.max(last),
                None => h.wait.push((stream, last)),
            }
        }
    }

    /// Append `e` to the stream to its group (known: see `hold_key`).
    fn sequence(&mut self, e: HeldEntry<I>, unblocks: bool, new: &mut Vec<(StreamKey, StreamSeq)>) {
        let Some(group) = e.group else {
            let key = HeldKey::Dst(e.to.dc, MoveUnit::VShard(e.to.key.vshard()));
            return self.hold(key, e, false);
        };
        let stream = stream_key(self.me, e.to.dc, group);
        let out = self.streams.out.entry(stream).or_default();
        let before = out.queue_slack();
        out.last = StreamSeq(out.last.0.saturating_add(1));
        let seq = out.last;
        let entry = StreamEntry { seq, key: e.to.key, item: e.item, unblocks };
        self.bytes += entry_ram(&entry);
        out.entries.push_back(OutEntry { src: e.src, entry });
        let after = out.queue_slack();
        self.slack = self.slack.saturating_sub(before).saturating_add(after);
        self.streams.pending.insert((e.to.dc, e.to.key.vshard()), (group, seq));
        // A frozen unit is drained once everything it sequenced is
        // consumed: an entry of it (or of no known key) raises its mark.
        for (unit, marks) in self.streams.marks.iter_mut() {
            if e.src.is_none_or(|s| unit_has(*unit, s)) {
                match marks.iter_mut().find(|(k, _)| *k == stream) {
                    Some(m) => m.1 = seq,
                    None => marks.push((stream, seq)),
                }
            }
        }
        self.tally.add_ram((e.to.dc, group), 1);
        new.push((stream, seq));
    }

    /// The destination of `stream` consumed every entry up to `applied`
    /// and bounced `bounced` among them (ascending); `moved_home` gives
    /// the DC a bounced entry's key lives in now, if it moved. Consumed
    /// entries leave the stream; bounced ones are held again. A repeated
    /// acknowledgement changes nothing (its bounces were recorded with the
    /// first one).
    pub fn ack(
        &mut self,
        stream: StreamKey,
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
                HeldEntry { src, to: KeyAt { key: e.key, dc }, group: None, item: e.item.clone() }
            })
            .collect();
        let spilled_before = out.spilled_len();
        let slack_before = out.queue_slack();
        out.applied = applied;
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
            self.tally.sub_seg(&r);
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

    /// Put held entries back on streams, in order: each
    /// key's entries, with the group the leader found for a `Dst` key.
    /// Entries that must still wait are held again (a key with nothing held
    /// is skipped). For a `Src` key the leader checked that the unit's old
    /// group is drained. Sequenced entries are added to `new`.
    pub(crate) fn requeue(&mut self, r: &Requeue, new: &mut Vec<(StreamKey, StreamSeq)>) {
        for (key, group) in &r.keys {
            // Entries a bounce waits for are still on the way: not yet
            // (checked here too: the leader saw an older state).
            if self.streams.held.get(key).is_some_and(|h| self.streams.waits(h)) {
                continue;
            }
            let Some(h) = self.streams.held.remove(key) else { continue };
            // Bounced entries lead; the first one per key carries
            // `unblocks` (every earlier entry for it was consumed:
            // `Held::wait`). The rest pass only behind it: if it bounces
            // again, they bounce too and nothing swaps.
            let mut first: Vec<Key> = Vec::new();
            let bounced: Vec<(HeldEntry<I>, bool)> = h
                .bounced
                .into_iter()
                .map(|e| {
                    let lead = !first.contains(&e.to.key);
                    if lead {
                        first.push(e.to.key);
                    }
                    (e, lead)
                })
                .collect();
            for (mut e, unblocks) in bounced.into_iter().chain(h.later.into_iter().map(|e| (e, false))) {
                self.tally.sub_held(&e);
                self.bytes = self.bytes.saturating_sub(held_ram(&e));
                if matches!(key, HeldKey::Dst(..)) && group.is_some() {
                    e.group = *group;
                }
                self.place(e, unblocks, new);
            }
        }
    }

    /// Forget the inbound marks of source groups gone from every map
    /// (the leader proposes it after 7 days).
    pub(crate) fn forget(&mut self, f: &ForgetStreams) {
        self.streams.inbound.retain(|k, _| !f.groups.contains(&(k.src_dc, k.src_group)));
        self.streams.recount_blocked();
    }

    /// Rebuild the totals from the streams (after a restore or an import);
    /// `cap` is the group's RAM cap per destination.
    pub(crate) fn recount(&mut self, cap: usize) {
        self.tally = OutboxTally::default();
        self.tally.set_cap(cap);
        self.tally.count(&self.streams);
        let entries = self.streams.out.values().flat_map(|s| s.entries.iter()).map(|e| entry_ram(&e.entry));
        let held = self.streams.held.values().flat_map(|h| h.iter()).map(held_ram);
        self.bytes = entries.sum::<usize>() + held.sum::<usize>();
        self.slack = self.streams.out.values().map(|s| s.queue_slack()).sum();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::Dec;
    use crate::tiny::{Note, Notes};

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
        o.streams.encode::<Notes>(me, &mut out);
        assert_eq!(Streams::decode::<Notes>(&mut Dec::new(&out)).unwrap(), o.streams);
        // An acknowledgement drops what was consumed; one above what was
        // sent, or of another group's stream, is refused.
        assert_eq!(o.ack(key, StreamSeq(3), &[], |_| None), Err("acknowledgement above what was sent"));
        o.ack(key, StreamSeq(1), &[], |_| None).unwrap();
        assert_eq!(o.streams.out[&key].entries.iter().map(|e| e.entry.item.clone()).collect::<Vec<_>>(), vec![Note(2)]);
        let other = StreamKey { src_group: GroupId(9), ..key };
        assert_eq!(o.ack(other, StreamSeq(1), &[], |_| None), Err("unknown stream"));
    }
}
