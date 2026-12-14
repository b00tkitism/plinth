//! The destination side of a delivery stream: the shell
//! keeps each stream's applied mark, the keys blocked behind a bounce
//! and the bounced entries until the source has them. The engine only
//! says, per delivery, whether it took it or it bounces.

use plinth_core::engine::{CoreError, Engine, StreamEntry};
use plinth_core::{Key, StreamKey, StreamSeq};

use crate::hooks::ShellEngine;
use crate::{Effects, Shell};

/// One delivery of a command, as the stream bookkeeping sees it.
pub trait Inbound<I>: Copy {
    /// Its destination key.
    fn key(self) -> Key;
    /// `StreamEntry::unblocks`: the requeued entry a bounce blocked its key for.
    fn unblocks(self) -> bool;
    /// Its item, kept in the bounced list when it bounces.
    fn item(self) -> I;
}

impl<I: Clone> Inbound<I> for &StreamEntry<I> {
    #[inline]
    fn key(self) -> Key {
        self.key
    }

    #[inline]
    fn unblocks(self) -> bool {
        self.unblocks
    }

    #[inline]
    fn item(self) -> I {
        self.item.clone()
    }
}

impl<E: ShellEngine> Shell<E> {
    /// Deliveries of `stream` with sequences `first`, `first + 1`, ... in
    /// one pass. Those at or below the applied mark are skipped (proposed
    /// twice); the first one above it must be the next sequence, else
    /// nothing is consumed (`Err`: why). Every other one is consumed:
    /// `deliver` takes it (`Some(reply)`), or it bounces (`None`) and
    /// stays in the stream's bounced list until the source's `acked` mark
    /// covers it. A bounce blocks its key: every later entry for it
    /// bounces too, without `deliver`, until the requeued one
    /// (`unblocks`) arrives, so none overtakes it. `Ok`: the last taken
    /// delivery's reply, `None` if none was.
    #[inline]
    pub fn apply_inbound<T: Inbound<<E as Engine>::Item>>(
        &mut self,
        stream: StreamKey,
        first: StreamSeq,
        acked: StreamSeq,
        items: impl Iterator<Item = T>,
        fx: &mut Effects<E>,
        mut deliver: impl FnMut(&mut Self, T, &mut Effects<E>) -> Option<E::Reply>,
    ) -> Result<Option<E::Reply>, &'static str> {
        if stream.dst_dc != self.dc || stream.dst_group != self.group {
            return Err("stream into another group");
        }
        let applied = self.outbox.streams.inbound.get(&stream).map_or(0, |s| s.applied.0);
        if first.0 > applied.saturating_add(1) {
            return Err("delivery out of order");
        }
        let mut last = applied;
        let mut result = None;
        let mut bounced = Vec::new();
        // Looked up once: most streams block nothing.
        let mut any_blocked = self.outbox.streams.inbound.get(&stream).is_some_and(|s| !s.blocked.is_empty());
        for (i, item) in items.enumerate() {
            let seq = first.0.saturating_add(u64::try_from(i).unwrap_or(u64::MAX));
            if seq <= applied {
                // Proposed twice: the first one already consumed it.
                continue;
            }
            let key = item.key();
            let blocked = any_blocked && self.outbox.streams.is_blocked(&stream, key);
            if blocked && item.unblocks() {
                self.outbox.streams.unblock(stream, key);
            }
            let outcome = if blocked && !item.unblocks() { None } else { deliver(self, item, fx) };
            match outcome {
                Some(r) => result = Some(r),
                None => {
                    // A key that moved to another DC is not blocked: every
                    // entry for it bounces while it is away, and its source
                    // sends the unblocking entry to its new home, not here.
                    if self.moved_to(key).is_none() {
                        self.outbox.streams.block(stream, key);
                        any_blocked = true;
                    }
                    bounced.push(StreamEntry { seq: StreamSeq(seq), key, item: item.item(), unblocks: false });
                }
            }
            last = seq;
        }
        self.consumed(stream, acked, applied, last, bounced, fx);
        Ok(result)
    }

    /// Inbound `stream` consumed sequences up to `last` (from `applied`),
    /// bouncing `bounced`; bounced entries the source recorded (up to
    /// `acked`) go.
    #[inline]
    fn consumed(&mut self, stream: StreamKey, acked: StreamSeq, applied: u64, last: u64, bounced: Vec<StreamEntry<<E as Engine>::Item>>, fx: &mut Effects<E>) {
        if let Some(s) = self.outbox.streams.inbound.get_mut(&stream) {
            // The source recorded every bounce up to its `acked` mark.
            if s.bounced.first().is_some_and(|e| e.seq <= acked) {
                s.bounced.retain(|e| e.seq > acked);
                if s.bounced.is_empty() {
                    s.bounced = Vec::new();
                }
            }
        }
        if last > applied {
            let s = self.outbox.streams.inbound.entry(stream).or_default();
            s.applied = StreamSeq(last);
            s.bounced.extend(bounced);
            match fx.applied.iter_mut().find(|(s, _)| *s == stream) {
                Some(slot) => slot.1 = StreamSeq(last),
                None => fx.applied.push((stream, StreamSeq(last))),
            }
        }
    }

    /// `StreamEpoch::Skip`: sequences `first..=last` of inbound `stream`
    /// were merged away at the source (`Item::merge_key`): consumed with
    /// no item and no engine call. Never bounced, and a blocked key stays
    /// blocked: the newer entry that replaced each is a later sequence,
    /// and bounces itself if it must. As a delivery, refused unless
    /// `first` is at most the mark plus one (`Err`: why); the part at or
    /// below the mark was consumed already.
    pub fn skip_inbound(&mut self, stream: StreamKey, first: StreamSeq, last: StreamSeq, acked: StreamSeq, fx: &mut Effects<E>) -> Result<(), &'static str> {
        if stream.dst_dc != self.dc || stream.dst_group != self.group {
            return Err("stream into another group");
        }
        if first.0 == 0 || last < first {
            return Err("empty skip");
        }
        let applied = self.outbox.streams.inbound.get(&stream).map_or(0, |s| s.applied.0);
        if first.0 > applied.saturating_add(1) {
            return Err("delivery out of order");
        }
        self.consumed(stream, acked, applied, last.0, Vec::new(), fx);
        Ok(())
    }

    /// `StreamEpoch::Rebase`: inbound `stream` takes source epoch `epoch`.
    /// Its mark goes down to `base` if above it: the source lost a window
    /// whose entries were applied here, and numbers its new entries from
    /// `base + 1` (those applied stay applied). Bounced entries above the
    /// new mark go (the source no longer has them); blocked keys stay
    /// blocked, and the next entry for one bounces, which the source
    /// records and requeues. The leader that proposed it then asks the
    /// source to resume from the mark. An epoch not above the stream's
    /// changes nothing.
    pub(crate) fn rebase_inbound(&mut self, stream: StreamKey, epoch: u64, base: Option<StreamSeq>) -> Result<(), CoreError> {
        if stream.dst_dc != self.dc || stream.dst_group != self.group {
            return Err(CoreError::Invalid("stream into another group".into()));
        }
        let s = self.outbox.streams.inbound.entry(stream).or_default();
        if epoch <= s.epoch {
            return Ok(());
        }
        s.epoch = epoch;
        if let Some(b) = base.filter(|b| *b < s.applied) {
            s.applied = b;
            s.bounced.retain(|e| e.seq <= b);
        }
        Ok(())
    }

    /// `StreamEpoch::Raise`: inbound `stream`'s mark goes up to the
    /// source's recorded mark `applied` if below it. Only a lost window
    /// here puts it below (the source records only marks this group
    /// acknowledged, so applied): the entries up to it were applied in that
    /// window, and the source dropped them, so they are lost with it.
    /// Bounced entries up to the new mark go (the source recorded them).
    pub(crate) fn raise_inbound(&mut self, stream: StreamKey, applied: StreamSeq) -> Result<(), CoreError> {
        if stream.dst_dc != self.dc || stream.dst_group != self.group {
            return Err(CoreError::Invalid("stream into another group".into()));
        }
        let s = self.outbox.streams.inbound.entry(stream).or_default();
        if applied > s.applied {
            s.applied = applied;
            s.bounced.retain(|e| e.seq > applied);
        }
        Ok(())
    }
}
