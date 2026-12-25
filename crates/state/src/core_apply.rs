//! Applying the commands every engine shares (`LogCmd::core`): slices,
//! moves, cursors, group settings and the outbox's requeue and forget.
//! Slices are in `warm`, moves in `moves`.

use plinth_core::cmd::{CoreCmdRef, CursorCmd, ForgetStreams, HeldKey, LogCmd, Requeue, StreamEpoch};
use plinth_core::config::GroupTune;
use plinth_core::engine::{CoreError, CoreReply};
use plinth_core::limits::CURSOR_NAME_MAX;
use plinth_core::{GroupId, LeftKey, LogIndex, LogTime, MoveUnit, StreamKey, StreamSeq};

use crate::hooks::ShellEngine;
use crate::warm::{held_from_frame, WarmRef};
use crate::{CursorState, Effects, State};

/// Most change-stream cursors per group.
pub(crate) const CURSORS_MAX: usize = 64;

/// Cursor names.
pub fn check_cursor_name(name: &str) -> CoreReply {
    if name.is_empty() || name.len() > CURSOR_NAME_MAX {
        return Err(CoreError::Invalid("bad cursor name".into()));
    }
    Ok(())
}

/// Where a command sits in the log.
#[derive(Clone, Copy, Debug)]
pub struct Ctx {
    /// Log index of the batch.
    pub index: LogIndex,
    /// Raft term of the log entry holding the batch.
    pub term: u64,
    /// Batch time (clamped to never go back).
    pub time: LogTime,
    /// Position of the command in the batch.
    pub pos: usize,
}

impl<E: ShellEngine> State<E> {
    /// Apply the batch at log `index`: the shared commands here, the
    /// engine's through its view.
    pub(crate) fn apply_batch(&mut self, index: LogIndex, term: u64, time: LogTime, cmds: &[E::Cmd], fx: &mut Effects<E>) {
        fx.results.reserve(cmds.len());
        if index <= self.sh.applied {
            // Replaying an applied entry would apply it twice; the node never
            // should, so answer every command with an error and change nothing.
            for _ in cmds {
                fx.results.push(E::core_reply(Err(CoreError::Invalid("log index already applied".into()))));
            }
            return;
        }
        self.sh.applied = index;
        self.sh.feed_history.note(index, term);
        // Batch times never decrease; clamp anyway so one bad
        // stamp cannot move a time rule backwards.
        let time = self.sh.time.max(time);
        self.sh.units.cold.pass_gap(self.sh.time, time);
        self.sh.time = time;
        for (pos, cmd) in cmds.iter().enumerate() {
            self.eng.count_load(&mut self.sh, cmd);
            let ctx = Ctx { index, term, time, pos };
            let r = match cmd.core() {
                Some(core) => E::core_reply(self.apply_core(ctx, core, fx)),
                None => self.eng.apply_cmd(&mut self.sh, ctx, cmd, fx),
            };
            fx.results.push(r);
        }
        // Block files no block is in any more die at this batch's time.
        self.sh.units.cold.settle(time);
    }

    /// The commands every engine shares (`LogCmd::core`).
    pub(crate) fn apply_core(&mut self, ctx: Ctx, cmd: CoreCmdRef<'_>, fx: &mut Effects<E>) -> CoreReply {
        match cmd {
            CoreCmdRef::Slice(sl) => self.apply_slice(ctx, sl, fx),
            CoreCmdRef::Move(m) => self.apply_move(ctx, m, fx),
            CoreCmdRef::Cursor(c) => self.apply_cursor(ctx, c),
            CoreCmdRef::SetGroupTune(t) => self.apply_set_group_tune(t),
            CoreCmdRef::Requeue(r) => self.apply_requeue(r, fx),
            CoreCmdRef::ForgetStreams(f) => self.apply_forget_streams(f),
            CoreCmdRef::StreamEpoch(StreamEpoch::Start { term }) => {
                self.sh.outbox.start_epoch(*term);
                Ok(())
            }
            CoreCmdRef::StreamEpoch(StreamEpoch::Rebase { stream, epoch, base }) => self.sh.rebase_inbound(*stream, *epoch, *base),
            CoreCmdRef::StreamEpoch(StreamEpoch::Raise { stream, applied }) => self.sh.raise_inbound(*stream, *applied),
            CoreCmdRef::StreamEpoch(StreamEpoch::Retarget { from, to }) => {
                let cap = self.sh.group_tune.outbox_ram_cap as usize;
                self.sh.outbox.retarget(*from, *to, cap, &mut fx.outbox).map_err(|why| CoreError::Invalid(why.into()))
            }
            CoreCmdRef::StreamEpoch(StreamEpoch::Skip { stream, first, last, acked }) => {
                self.sh.skip_inbound(*stream, *first, *last, *acked, fx).map_err(|why| CoreError::Invalid(why.into()))
            }
            CoreCmdRef::StreamEpoch(StreamEpoch::Adopt { to, bases, left }) => self.adopt(ctx, *to, bases, left, fx),
        }
    }

    /// This restored group takes over from the old one: the keys that one let
    /// go to other DCs go (`left`; nothing the snapshot or the log replayed
    /// since says so), and the streams become its own. If the batch cannot
    /// write the keys' last data nothing changes, and the leader asks again.
    fn adopt(&mut self, ctx: Ctx, to: GroupId, bases: &[(StreamKey, StreamSeq)], left: &[LeftKey], fx: &mut Effects<E>) -> CoreReply {
        if self.sh.me().1 == to {
            return Ok(());
        }
        let left: Vec<&LeftKey> = left.iter().filter(|l| self.still_here(l)).collect();
        if !left.is_empty() && !self.slice_now(ctx, true, fx) {
            return Err(CoreError::RetryLater { ms: 1 });
        }
        for l in &left {
            self.drop_left(l, fx);
        }
        self.sh.outbox.adopt(to, bases);
        self.sh.outbox.recount(self.sh.group_tune.outbox_ram_cap as usize);
        // The old group could let a key go only once its last home was
        // drained, so nothing of it waits for that any more. Behind the bases
        // just set, or its destinations would take the entries for old ones.
        let keys: Vec<_> = left.iter().map(|l| (HeldKey::Src(MoveUnit::Key(l.key)), None)).collect();
        for (key, _) in &keys {
            // What does not go now goes with the leader's next `Requeue`.
            if let Some(h) = self.sh.outbox.streams.held.get_mut(key) {
                h.begun = true;
            }
        }
        self.sh.outbox.requeue(&keys, Vec::new(), &[], &mut fx.outbox);
        if to == self.sh.group {
            self.sh.left = Vec::new();
        }
        Ok(())
    }

    fn apply_set_group_tune(&mut self, t: &GroupTune) -> CoreReply {
        if !t.valid() {
            return Err(CoreError::Invalid("group settings must not be 0".into()));
        }
        self.sh.group_tune = *t;
        self.sh.outbox.tally.set_cap(t.outbox_ram_cap as usize);
        Ok(())
    }

    /// Change-stream cursors.
    fn apply_cursor(&mut self, ctx: Ctx, c: &CursorCmd) -> CoreReply {
        match c {
            CursorCmd::Register { name } => {
                check_cursor_name(name)?;
                if !self.sh.cursors.contains_key(name) {
                    if self.sh.cursors.len() >= CURSORS_MAX {
                        return Err(CoreError::Invalid(format!("more than {CURSORS_MAX} cursors")));
                    }
                    let state = CursorState { index: ctx.index, advanced_at: ctx.time, invalid: false };
                    self.sh.cursors.insert(name.clone(), state);
                }
            }
            CursorCmd::Advance { name, index } => {
                let cur = self.sh.cursors.get_mut(name).ok_or(CoreError::NotFound)?;
                if cur.invalid {
                    return Err(CoreError::Invalid("cursor was invalidated".into()));
                }
                if *index > ctx.index {
                    return Err(CoreError::Invalid("cursor ahead of the log".into()));
                }
                // Any Advance counts as progress for the cap (the consumer is
                // alive even if the log did not move).
                cur.index = cur.index.max(*index);
                cur.advanced_at = ctx.time;
            }
            CursorCmd::Remove { name } => {
                self.sh.cursors.remove(name);
            }
            CursorCmd::Invalidate { name } => {
                self.sh.cursors.get_mut(name).ok_or(CoreError::NotFound)?.invalid = true;
            }
        }
        Ok(())
    }

    /// Put held entries back on streams (`Outbox::requeue`).
    fn apply_requeue(&mut self, r: &Requeue, fx: &mut Effects<E>) -> CoreReply {
        let mut records = Vec::with_capacity(r.records.len());
        for record in &r.records {
            let entries = held_from_frame::<E>(&record.bytes).map_err(|e| CoreError::Invalid(format!("a record of held entries: {e:?}")))?;
            records.push((WarmRef::of(&record.at), entries));
        }
        self.sh.outbox.requeue(&r.keys, records, &r.owners, &mut fx.outbox);
        Ok(())
    }

    /// Forget the inbound marks of source groups gone from every map
    /// (`Outbox::forget`).
    fn apply_forget_streams(&mut self, f: &ForgetStreams) -> CoreReply {
        self.sh.outbox.forget(f);
        Ok(())
    }
}
