//! A follower's own copy of a group's state (`GroupTune::followers` on),
//! and the leader's side of follower reads.
//!
//! The copy is a `Leader` with `follow` set: it loads a snapshot chain,
//! replays the log, applies every committed entry and writes its own warm
//! segments (byte for byte the leader's: apply is deterministic). It does
//! none of the leader's duties: no proposals, outbox sends, acks,
//! snapshots, uploads or engine timers. Effects only a leader acts on are
//! dropped; the entries stay in the state, where a later leader finds them.
//!
//! Reads: a follower serves a read only at a read index its leader
//! confirmed for it (`PeerMsg::ReadAsk`). The leader answers from its lease
//! at once (`committed`), or with the index of its next ReadIndex round.
//! The follower then waits until it applied that index. A read it cannot
//! serve in time (no leader, no answer, a lagging copy) gets
//! `NotLeader { hint }`, and the client goes to the leader. Linearizable:
//! every write acked before the read arrived is committed at or below the
//! index, and the copy holds every entry up to it.
//!
//! Spare mode (`FollowerApply::Spare`): the copy applies only when the
//! process has nothing else to do (`Node::idle`): its own inputs, raft
//! work and writes go first. Under peak load it falls behind on purpose,
//! and reads go to the leader.

use super::{Leader, Phase, RoundWait};
use crate::env::{Env, Raw};
use crate::sink::{ClientRef, Sink};
use crate::stats::Refusal;
use crate::{admission, error_reply, NodeEngine};
use plinth_core::config::FollowerApply;
use plinth_core::engine::CoreError;
use crate::raft_id::{from_raft, to_raft};
use plinth_core::peer::PeerMsg;
use plinth_core::{GroupId, LogTime, Mono, NodeId};
use plinth_state::Effects;
use raft::eraftpb::Entry;
use raft::StateRole;
use slog::Logger;
use std::collections::VecDeque;

/// How often the leader tells the voters the follower setting when nothing
/// changed: a follower that missed a change (a restart, a lost link)
/// learns it within this.
const FOLLOW_EVERY_MS: u64 = 1_000;

/// A follower's own part (`Leader::follow`).
pub(crate) struct Follow {
    /// The setting this copy runs by: the leader's (`PeerMsg::Follow`), or
    /// the one it applied itself.
    mode: FollowerApply,
    /// Applies only with spare time (`FollowerApply::Spare`).
    spare: bool,
    /// The group's setting in this copy's state when last looked at, from
    /// the time it serves (`applied_mode_change`).
    applied_mode: Option<FollowerApply>,
    /// The last index handed to it as committed.
    handed_to: u64,
    /// When it last had every handed entry applied.
    caught_up_at: Mono,
    /// Bytes of entries handed to it and not applied yet.
    behind_bytes: usize,
    /// Entries read back from the log for a spare-time apply, from
    /// `next_apply` on.
    read_back: VecDeque<Entry>,
    /// Periodic sync: the index the leader says a quorum holds on disk
    /// (`PeerMsg::Follow`); no warm write goes past it.
    pub(super) quorum_mark: u64,
    /// Why this copy cannot go on (a failed warm write, a refused fetched
    /// snapshot): the group drops it.
    pub(super) broken: Option<String>,
}

impl<E: NodeEngine> Leader<E> {
    /// A follower's copy of `group`, built at commit index `committed`:
    /// it lists its snapshot files, restores and replays, and serves
    /// reads once it applied `committed`.
    pub fn follower(group: GroupId, committed: u64, mode: FollowerApply, env: &Env<'_, E>, log: Logger, sink: &mut Sink<E>) -> Self {
        let mut l = Self::new(group, 0, committed, env, log, sink);
        l.follow = Some(Box::new(Follow {
            mode,
            spare: mode == FollowerApply::Spare,
            applied_mode: None,
            handed_to: committed,
            caught_up_at: sink.now,
            behind_bytes: 0,
            read_back: VecDeque::new(),
            quorum_mark: 0,
            broken: None,
        }));
        // No source epoch, no held admin answers: a leader's.
        l.epoch_due = None;
        l.epoch_start = 0;
        l.held = None;
        l.state.never_snapshot();
        l
    }

    /// A follower that applies only with spare time.
    pub(super) fn spare(&self) -> bool {
        self.follow.as_ref().is_some_and(|f| f.spare)
    }

    /// Follower: apply in step, or only with spare time.
    pub fn set_mode(&mut self, mode: FollowerApply) {
        if let Some(f) = self.follow.as_mut() {
            f.mode = mode;
            f.spare = mode == FollowerApply::Spare;
        }
    }

    /// The group's follower apply setting in this state.
    pub fn followers_setting(&self) -> FollowerApply {
        self.state.group_tune().followers
    }

    /// The group's read replicas setting (`GroupTune::replicas`).
    pub fn replicas_setting(&self) -> u8 {
        self.state.group_tune().replicas
    }

    /// Follower: the group's setting, once this serving copy applied a
    /// change of it. A switch to `Off` comes only this way (a leader tells
    /// no follower `Off`: log-only followers need nothing). The setting it
    /// serves with may be older than the leader's (its commit index lags
    /// the leader's): only a change it applies counts.
    pub fn applied_mode_change(&mut self) -> Option<FollowerApply> {
        let f = self.follow.as_mut()?;
        if self.phase != Phase::Serving {
            return None;
        }
        let applied = self.state.group_tune().followers;
        let changed = f.applied_mode.is_some_and(|m| m != applied) && applied != f.mode;
        f.applied_mode = Some(applied);
        changed.then_some(applied)
    }

    /// Follower: entries handed to it and not applied yet, in bytes.
    pub fn behind_bytes(&self) -> usize {
        self.follow.as_ref().map_or(0, |f| f.behind_bytes)
    }

    /// Follower: why it cannot go on, once.
    pub fn take_broken(&mut self) -> Option<String> {
        self.follow.as_mut().and_then(|f| f.broken.take())
    }

    /// Follower: the quorum-durable index it was told (tests).
    #[cfg(test)]
    pub fn quorum_mark(&self) -> Option<u64> {
        self.follow.as_ref().map(|f| f.quorum_mark)
    }

    /// Leader: the quorum-durable index last sent in `Follow` (tests).
    #[cfg(test)]
    pub fn follow_sent_durable(&self) -> Option<u64> {
        self.follow_sent.map(|(_, durable, _)| durable)
    }

    /// Leader: the durable index `id` last reported (tests).
    #[cfg(test)]
    pub fn durable_reported(&self, id: NodeId) -> Option<u64> {
        self.durable.reported(to_raft(self.group, id))
    }

    /// Follower: the leader's quorum-durable index (periodic sync).
    pub fn set_quorum_mark(&mut self, mark: u64) {
        if let Some(f) = self.follow.as_mut() {
            f.quorum_mark = f.quorum_mark.max(mark);
        }
    }

    /// Follower: it applies only with spare time.
    pub fn wants_spare_time(&self) -> bool {
        self.spare()
    }

    /// Follower: entries wait for a spare-time apply, and nothing else
    /// (a log read, the load) holds the apply up.
    pub fn wants_spare(&self) -> bool {
        self.spare() && !self.apply_blocked() && self.follow.as_ref().is_some_and(|f| self.next_apply <= f.handed_to)
    }

    /// The next entry to apply if it is held: read back from the log for a
    /// spare-time apply, or handed by raft.
    pub(super) fn take_held(&mut self, limit: u64) -> Option<Entry> {
        if let Some(f) = self.follow.as_mut() {
            while f.read_back.front().is_some_and(|e| e.index < self.next_apply) {
                f.read_back.pop_front();
            }
            if f.read_back.front().is_some_and(|e| e.index == self.next_apply && e.index <= limit) {
                return f.read_back.pop_front();
            }
        }
        self.handed.take(self.next_apply, limit)
    }

    /// Spare-time apply: entries read back from the log wait here for the
    /// next spare slice instead of being applied in the read's turn.
    pub(super) fn hold_read_back(&mut self, entries: Vec<Entry>) {
        if let Some(f) = self.follow.as_mut() {
            f.read_back.clear();
            f.read_back.extend(entries);
        }
    }

    /// Follower: count committed entries handed to it at `now`. A copy
    /// that had applied everything was caught up until now.
    pub(super) fn note_behind(&mut self, entries: &[Entry], now: Mono) {
        let Some(f) = self.follow.as_mut() else { return };
        let Some(last) = entries.last() else { return };
        if last.index <= f.handed_to {
            return;
        }
        if self.next_apply > f.handed_to {
            f.caught_up_at = now;
        }
        let new = entries.iter().filter(|e| e.index > f.handed_to && e.index >= self.next_apply);
        f.behind_bytes = f.behind_bytes.saturating_add(new.map(|e| e.data.len()).sum());
        f.handed_to = last.index;
    }

    /// Follower: an entry of `len` bytes applied.
    pub(super) fn applied_behind(&mut self, len: usize) {
        if let Some(f) = self.follow.as_mut() {
            f.behind_bytes = f.behind_bytes.saturating_sub(len);
        }
    }

    /// Follower: after an apply up to `limit`, note when it had everything.
    pub(super) fn caught_up(&mut self, limit: u64, now: Mono) {
        if let Some(f) = self.follow.as_mut() {
            if self.next_apply > limit.max(f.handed_to) {
                f.caught_up_at = now;
                f.behind_bytes = 0;
            }
        }
    }

    /// Follower: the effects of one applied batch. Warm files are written
    /// by its own writer and the read cache follows its apply; the rest is
    /// a leader's to act on (waiters, outbox sends, acks, pushes, feed
    /// tails), or done by the leader from the same state.
    pub(super) fn follower_effects(&mut self, fx: &mut Effects<E>, env: &mut Env<'_, E>) {
        for mut f in fx.files.drain(..) {
            f.tail = None;
            self.writer.push_append(f, self.state.applied());
        }
        for ev in fx.cache.drain(..) {
            E::cache_on_event(env.cache, self.group, ev);
        }
        for m in &fx.moves {
            E::cache_drop_unit(env.cache, self.group, super::move_unit(m));
        }
        super::clear_effects(fx);
    }

    /// Follower: whether a read arriving at `now` would wait too long for
    /// the copy to catch up: it has not had everything applied for longer
    /// than a read may wait.
    fn lagging(&self, now: Mono, wait_ns: u64) -> bool {
        self.follow.as_ref().is_some_and(|f| self.next_apply <= f.handed_to && now.since(f.caught_up_at) > wait_ns)
    }

    /// Follower: a client read. It waits for the read index the leader
    /// `hint` gives the turn's reads (`send_ask`), or is refused with
    /// `NotLeader { hint }` at once: no leader, the copy is not serving
    /// yet, or it lags.
    pub fn follower_read(&mut self, c: ClientRef, req: E::Request, hint: Option<NodeId>, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let wait_ns = follower_wait_ns(env);
        if hint.is_none() || self.phase != Phase::Serving || self.lagging(sink.now, wait_ns) {
            self.stats.refused.add(Refusal::Follower);
            sink.replies.push((c, error_reply::<E>(CoreError::NotLeader { hint })));
            return;
        }
        if let Err(e) = admission::admit_read(self.reads.len(), env.cfg.tune.admission_budget_ms) {
            self.stats.refused.add(Refusal::ReadQueue);
            sink.replies.push((c, error_reply::<E>(e)));
            return;
        }
        let now = self.batcher.stamp(0);
        self.state.note_read(&req, now);
        self.reads.queued.push((c, req));
    }

    /// Follower: ask `leader` for the read index of the reads queued this
    /// turn (one ask per group per turn).
    pub fn send_ask(&mut self, leader: NodeId, sink: &mut Sink<E>) {
        if self.reads.queued.is_empty() {
            return;
        }
        let ctx = sink.next_id();
        let reqs = std::mem::take(&mut self.reads.queued);
        self.reads.push_round(ctx, RoundWait { reqs, asks: Vec::new(), at: sink.now });
        sink.peer.push((leader, PeerMsg::ReadAsk { group: self.group, ctx }));
    }

    /// Follower: the leader confirmed read index `index` for ask `ctx`
    /// (the group checked it is its leader of this term). The ask's reads,
    /// and those of older asks, wait until it is applied.
    pub fn on_answer(&mut self, ctx: u64, index: u64, time: LogTime, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let mut none = Vec::new();
        if self.reads.end_round(ctx, index, sink.now, &mut none).is_none() {
            return;
        }
        // Time rules (expiry) see what a leader read at that moment would.
        self.batcher.observe_time(time);
        self.run_reads(raw, env, sink);
    }

    /// Follower: the leader refused ask `ctx`: its reads go to `hint`.
    pub fn on_refused(&mut self, ctx: u64, hint: Option<NodeId>, sink: &mut Sink<E>) {
        if let Some(r) = self.reads.take_round(ctx) {
            refuse_reads(r.reqs.into_iter().map(|(c, _)| c), hint, sink);
        }
    }

    /// Follower: the leader changed: no answer to an ask sent to the old
    /// one counts any more. Its reads go to `hint`.
    pub fn asks_lost(&mut self, hint: Option<NodeId>, sink: &mut Sink<E>) {
        while let Some(r) = self.reads.expire_oldest(sink.now, 0) {
            refuse_reads(r.reqs.into_iter().map(|(c, _)| c), hint, sink);
        }
    }

    /// Follower: the tick. Retries the copy's file opens and fetches, and
    /// refuses reads whose ask got no answer, or whose index was not
    /// applied, in time.
    pub fn follower_tick(&mut self, hint: Option<NodeId>, raw: &mut Raw, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        self.retry_fetches(sink);
        self.writer.retry_opens(sink);
        self.prepares.retry_opens(&self.writer, env.disk, sink);
        self.writes.retry_opens(&self.writer, env.disk, sink);
        let ask_ns = env.cfg.tune.election_ms.saturating_mul(1_000_000) / 2;
        while let Some(r) = self.reads.expire_oldest(sink.now, ask_ns) {
            self.stats.refused.add_n(Refusal::Follower, r.reqs.len() as u64);
            refuse_reads(r.reqs.into_iter().map(|(c, _)| c), hint, sink);
        }
        let mut late = Vec::new();
        self.reads.expire_waiting(sink.now, follower_wait_ns(env), &mut late);
        self.stats.refused.add_n(Refusal::Follower, late.len() as u64);
        refuse_reads(late, hint, sink);
        if self.phase == Phase::Serving {
            let lag = self.follow.as_ref().map_or(0, |f| if self.next_apply <= f.handed_to { sink.now.since(f.caught_up_at) } else { 0 });
            self.stats.follower_lag.record_ns(lag);
        }
        self.kick_writer(raw, env, sink);
    }

    // ----- the leader's side ----------------------------------------------

    /// Leader: voter `from` asks for a read index (`ctx`). Answered at once
    /// from the lease (the commit index: no other leader can exist, and
    /// this one committed in its term), else with the next round's index.
    pub fn on_ask(&mut self, from: NodeId, ctx: u64, raw: &mut Raw, sink: &mut Sink<E>) {
        if self.phase != Phase::Serving {
            sink.peer.push((from, PeerMsg::ReadRefused { group: self.group, ctx, hint: None }));
            return;
        }
        // A group read only through followers keeps its lease too.
        self.lease_wanted = true;
        if sink.now < self.lease_until && self.lease_allowed(raw) {
            let index = raw.raft.raft_log.committed;
            self.answer_asks([(from, ctx)], index, sink);
            return;
        }
        self.asks.push((from, ctx));
    }

    /// Leader: tell the followers that asked that `index` is their read index.
    pub(super) fn answer_asks(&mut self, asks: impl IntoIterator<Item = (NodeId, u64)>, index: u64, sink: &mut Sink<E>) {
        let time = self.batcher.stamp(sink.wall_ms);
        for (to, ctx) in asks {
            sink.peer.push((to, PeerMsg::ReadAnswer { group: self.group, ctx, term: self.term, index, time }));
        }
    }

    /// Leader: the asks of a round that failed (or of a leadership that ended).
    pub(super) fn refuse_asks(&mut self, asks: Vec<(NodeId, u64)>, hint: Option<NodeId>, sink: &mut Sink<E>) {
        for (to, ctx) in asks {
            sink.peer.push((to, PeerMsg::ReadRefused { group: self.group, ctx, hint }));
        }
    }

    /// Leader: tell the other voters the follower setting, and the read
    /// replicas too; in periodic sync with the quorum-durable index (`own`
    /// is this member's durable index and its entry's term). Sent when
    /// either changed and every `FOLLOW_EVERY_MS`, and only while someone
    /// keeps a copy: followers that apply, or read replicas.
    pub fn send_follow(&mut self, raw: &Raw, own: (u64, u64), env: &Env<'_, E>, sink: &mut Sink<E>) {
        if self.phase != Phase::Serving || raw.raft.state != StateRole::Leader {
            return;
        }
        let applied = self.state.group_tune();
        if self.own_wanted.is_some_and(|w| w.followers == applied.followers && w.replicas == applied.replicas) {
            self.own_wanted = None;
        }
        let mode = applied.followers;
        let prs = raw.raft.prs();
        let replicas = crate::group::replicas_of(prs, self.group, env.cfg.node.dc());
        if mode == FollowerApply::Off && replicas.is_empty() {
            // Copies apply the switch to Off themselves.
            self.follow_sent = None;
            return;
        }
        let durable = if env.cfg.sync_on_commit { 0 } else { self.quorum_durable(raw, own, env.cfg.node) };
        let due = match self.follow_sent {
            Some((m, d, at)) => m != mode || d != durable || sink.now.since(at) >= FOLLOW_EVERY_MS * 1_000_000,
            None => true,
        };
        if !due {
            return;
        }
        self.follow_sent = Some((mode, durable, sink.now));
        let msg = PeerMsg::Follow { group: self.group, term: self.term, mode, durable };
        for id in replicas {
            sink.peer.push((id, msg.clone()));
        }
        if mode != FollowerApply::Off {
            let me = to_raft(self.group, env.cfg.node);
            for id in prs.conf().voters().ids().iter().filter(|id| *id != me) {
                sink.peer.push((from_raft(self.group, id), msg.clone()));
            }
        }
    }
}

/// How long a follower read may wait for its index to be applied: the
/// admission budget, after which the leader answers it sooner.
fn follower_wait_ns(env: &Env<'_, impl NodeEngine>) -> u64 {
    env.cfg.tune.admission_budget_ms.saturating_mul(1_000_000)
}

/// Answer `NotLeader { hint }` to reads a follower does not serve.
fn refuse_reads<E: NodeEngine>(reads: impl IntoIterator<Item = ClientRef>, hint: Option<NodeId>, sink: &mut Sink<E>) {
    for c in reads {
        sink.replies.push((c, error_reply::<E>(CoreError::NotLeader { hint })));
    }
}
