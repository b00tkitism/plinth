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
//! Spare mode (`FollowerApply::Spare`): one voter keeps a copy
//! (`config::spare_holder`), and it applies only when the process has
//! nothing else to do (`Node::idle`): its own inputs, raft work and writes
//! go first. Under peak load it falls behind on purpose, and reads go to
//! the leader. A copy that falls too far behind gives up (`gave_up`): it
//! applies only entries raft handed it, never reads the log back, and the
//! group drops it.

use super::{Ask, Asked, Leader, Phase, Question, RoundWait};
use crate::env::{Env, Raw};
use crate::sink::{ClientRef, Sink};
use crate::stats::Refusal;
use crate::{admission, error_reply, NodeEngine, PeerFrame};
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
/// How long a serving copy whose state already applied `Off` trusts an
/// earlier non-`Off` `PeerMsg::Follow` before concluding the leader stopped
/// sending `Follow` because its own mode is `Off`.
const FOLLOW_STALE_NS: u64 = FOLLOW_EVERY_MS * 2 * 1_000_000;
/// Hand times a copy keeps (`Stamps`): with one per millisecond at most,
/// they cover at least this many milliseconds of backlog exactly; older
/// backlog shares the last stamp and only reads older.
const STAMPS: usize = 256;
/// Entries handed within this of the last stamp share it.
const STAMP_EVERY_NS: u64 = 1_000_000;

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
    /// The term and time the current leader last confirmed a non-`Off`
    /// follower mode (`PeerMsg::Follow`).
    follow_heard: Option<(u64, Mono)>,
    /// The last index handed to it as committed.
    handed_to: u64,
    /// When entries not applied yet were handed to it (`staleness`).
    stamps: Stamps,
    /// Bytes of entries handed to it and not applied yet.
    behind_bytes: usize,
    /// It applied every handed entry at least once since it was built:
    /// from then on a spare copy applies only entries raft handed it.
    caught_up_once: bool,
    /// A spare copy needed an entry raft no longer holds for it (its
    /// backlog passed the held bytes): it applies nothing more, and the
    /// group drops it (`Group::follower_tick`).
    gave_up: bool,
    /// Entries read back from the log for a spare-time apply, from
    /// `next_apply` on.
    read_back: VecDeque<Entry>,
    /// The highest index a leader said a quorum holds on disk
    /// (`PeerMsg::Follow`); no warm write goes past it.
    quorum_mark: u64,
    /// The term whose leader said that this is so of all it commits.
    all_durable_in: Option<u64>,
    /// Why this copy cannot go on (a failed warm write, a refused fetched
    /// snapshot): the group drops it.
    pub(super) broken: Option<String>,
}

impl Follow {
    /// The index a quorum holds on disk, as far as the leader of `term`, or
    /// one before it, said.
    pub(super) fn quorum_mark(&self, term: u64) -> u64 {
        if self.all_durable_in == Some(term) { u64::MAX } else { self.quorum_mark }
    }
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
            follow_heard: None,
            handed_to: committed,
            stamps: Stamps::new(committed, sink.now),
            behind_bytes: 0,
            caught_up_once: false,
            gave_up: false,
            read_back: VecDeque::new(),
            quorum_mark: 0,
            all_durable_in: None,
            broken: None,
        }));
        l.writer.wait_for_quorum();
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
            // A give-up holds for spare time only: in step it reads the log.
            f.gave_up &= f.spare;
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

    /// Follower: the leader of `term` confirmed a non-`Off` follower mode
    /// at `now` (`PeerMsg::Follow`).
    pub fn note_follow(&mut self, term: u64, now: Mono) {
        if let Some(f) = self.follow.as_mut() {
            f.follow_heard = Some((term, now));
        }
    }

    /// Follower: the group's setting, once this serving copy applied a
    /// change of it, or serves with `Off` without a recent `PeerMsg::Follow`
    /// from the leader of `term`. A switch to `Off` comes only this way
    /// (a leader with `Off` stops sending `PeerMsg::Follow`). The setting it
    /// serves with may be older than the leader's (its commit index lags
    /// the leader's): while the leader keeps sending `Follow` for `term`,
    /// only a change it applies counts.
    pub fn applied_mode_change(&mut self, term: u64, now: Mono) -> Option<FollowerApply> {
        let f = self.follow.as_mut()?;
        if self.phase != Phase::Serving {
            return None;
        }
        let applied = self.state.group_tune().followers;
        let changed = f.applied_mode.is_some_and(|m| m != applied) && applied != f.mode;
        f.applied_mode = Some(applied);
        if changed {
            return Some(applied);
        }
        let confirmed = f.follow_heard.is_some_and(|(t, at)| t == term && now.since(at) < FOLLOW_STALE_NS);
        if applied == FollowerApply::Off && f.mode != FollowerApply::Off && !confirmed {
            return Some(FollowerApply::Off);
        }
        None
    }

    /// Follower: entries handed to it and not applied yet, in bytes.
    pub fn behind_bytes(&self) -> usize {
        self.follow.as_ref().map_or(0, |f| f.behind_bytes)
    }

    /// Follower: why it cannot go on, once.
    pub fn take_broken(&mut self) -> Option<String> {
        self.follow.as_mut().and_then(|f| f.broken.take())
    }

    /// Hold at most `bytes` of handed entries (tests).
    #[cfg(test)]
    pub fn set_handed_max(&mut self, bytes: usize) {
        self.handed.set_max(bytes);
    }

    /// Follower: the quorum-durable index it was told (tests).
    #[cfg(test)]
    pub fn quorum_mark(&self, term: u64) -> Option<u64> {
        self.follow.as_ref().map(|f| f.quorum_mark(term))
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

    /// Follower: the quorum-durable index of the leader of `term`;
    /// `u64::MAX` for all it commits.
    pub fn set_quorum_mark(&mut self, term: u64, mark: u64) {
        let Some(f) = self.follow.as_mut() else { return };
        f.all_durable_in = (mark == u64::MAX).then_some(term);
        if mark != u64::MAX {
            f.quorum_mark = f.quorum_mark.max(mark);
        }
        let effective = f.quorum_mark(term);
        self.writer.lower_durable(plinth_core::LogIndex(effective));
    }

    /// Follower: it applies only with spare time.
    pub fn wants_spare_time(&self) -> bool {
        self.spare()
    }

    /// Follower: entries wait for a spare-time apply, and nothing else
    /// (a log read, the load, a give-up) holds the apply up.
    pub fn wants_spare(&self) -> bool {
        self.spare() && !self.apply_blocked() && self.follow.as_ref().is_some_and(|f| !f.gave_up && self.next_apply <= f.handed_to)
    }

    /// Follower: the age of the oldest entry handed to it as committed and
    /// not applied yet, at `now` (0 if it applied all). Never less than the
    /// true age: entries that share a stamp read as old as the first.
    pub fn staleness_ns(&self, now: Mono) -> u64 {
        self.follow.as_ref().map_or(0, |f| f.stamps.age(now, self.next_apply > f.handed_to))
    }

    /// Follower: it serves reads and its staleness is at most `budget_ns`
    /// (what a read may wait): the copy is fresh.
    pub fn fresh(&self, now: Mono, budget_ns: u64) -> bool {
        self.phase == Phase::Serving && self.staleness_ns(now) <= budget_ns
    }

    /// Follower: it is a spare copy that cannot go on (`Follow::gave_up`),
    /// or one older than `give_up_ns` (`Tune::follower_give_up_ms`).
    pub fn gives_up(&self, now: Mono, give_up_ns: u64) -> bool {
        self.spare() && self.follow.as_ref().is_some_and(|f| f.gave_up || self.staleness_ns(now) > give_up_ns)
    }

    /// Spare copy: the next entry is neither held nor read back. Before it
    /// first caught up it reads the log (it replays from its snapshot);
    /// after, it gives up instead: the entry is gone from what raft holds
    /// for it, so its backlog is past `Handed`'s bound, and reading the
    /// log back would cost the process's own work. True if it gave up.
    pub(super) fn spare_gives_up_on_log(&mut self) -> bool {
        let spare = self.spare();
        let Some(f) = self.follow.as_mut().filter(|f| spare && f.caught_up_once) else { return false };
        f.gave_up = true;
        true
    }

    /// The next entry to apply if it is held: read back from the log for a
    /// spare-time apply, or handed by raft (`true` if from `read_back`).
    pub(super) fn take_held(&mut self, limit: u64) -> Option<(Entry, bool)> {
        if let Some(f) = self.follow.as_mut() {
            while f.read_back.front().is_some_and(|e| e.index < self.next_apply) {
                f.read_back.pop_front();
            }
            if f.read_back.front().is_some_and(|e| e.index == self.next_apply && e.index <= limit) {
                return f.read_back.pop_front().map(|e| (e, true));
            }
        }
        self.handed.take(self.next_apply, limit).map(|e| (e, false))
    }

    /// Put back an entry just taken by `take_held` when `apply_entry` deferred it.
    pub(super) fn put_back_held(&mut self, e: Entry, from_read_back: bool) {
        if from_read_back {
            if let Some(f) = self.follow.as_mut() {
                f.read_back.push_front(e);
            }
        } else {
            self.handed.put_back(e);
        }
    }

    /// Spare-time apply: entries read back from the log wait here for the
    /// next spare slice instead of being applied in the read's turn.
    pub(super) fn hold_read_back(&mut self, entries: Vec<Entry>) {
        if let Some(f) = self.follow.as_mut() {
            f.read_back.clear();
            f.read_back.extend(entries);
        }
    }

    /// Follower: count committed entries handed to it at `now`, and stamp
    /// when they came.
    pub(super) fn note_behind(&mut self, entries: &[Entry], now: Mono) {
        let Some(f) = self.follow.as_mut() else { return };
        let Some(last) = entries.last() else { return };
        if last.index <= f.handed_to {
            return;
        }
        let new = entries.iter().filter(|e| e.index > f.handed_to && e.index >= self.next_apply);
        f.behind_bytes = f.behind_bytes.saturating_add(new.map(|e| e.data.len()).sum());
        f.handed_to = last.index;
        f.stamps.handed(last.index, now);
    }

    /// Follower: an entry of `len` bytes applied.
    pub(super) fn applied_behind(&mut self, len: usize) {
        if let Some(f) = self.follow.as_mut() {
            f.behind_bytes = f.behind_bytes.saturating_sub(len);
        }
    }

    /// Follower: after an apply, forget the stamps of applied entries and
    /// note whether it has everything (up to `limit` and all handed).
    pub(super) fn caught_up(&mut self, limit: u64) {
        let serving = self.phase == Phase::Serving;
        if let Some(f) = self.follow.as_mut() {
            f.stamps.applied_below(self.next_apply);
            if self.next_apply > limit.max(f.handed_to) {
                f.behind_bytes = 0;
                f.caught_up_once |= serving;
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
    /// the copy to catch up: its oldest entry not applied is older than a
    /// read may wait.
    fn lagging(&self, now: Mono, wait_ns: u64) -> bool {
        self.staleness_ns(now) > wait_ns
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
        self.reads.queued.push((c, Asked::Read(req)));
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
        self.retry_sweep(env, sink);
        self.writer.retry_opens(sink);
        self.prepares.retry_opens(&self.writer, env.disk, sink);
        self.writes.retry_opens(&self.writer, env.disk, sink);
        self.loads.retry_opens(env.disk, sink);
        self.expire_downloads(raw, env, sink);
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
            let staleness = self.staleness_ns(sink.now);
            self.stats.follower_staleness.record_ns(staleness);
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
        self.ask(Ask { from, what: Question::ReadIndex(ctx) }, raw, sink);
    }

    /// Leader: `from`, which may be no member, asks whether this node leads
    /// and it is one (`PeerMsg::MemberAsk`). `from` may have forgotten a vote
    /// for a newer leader. There is none if others confirm a round after the
    /// question (`from` says nothing to this leader before the answer), or if
    /// this node's election began after it (`elected_since`): whoever voted
    /// with `from` for another leader then voted in this newer term. Not
    /// answered while this leader cannot tell: `from` asks again.
    pub fn on_member_ask(&mut self, from: NodeId, ctx: u64, elected_since: bool, raw: &mut Raw, sink: &mut Sink<E>) {
        let ask = Ask { from, what: Question::Member(ctx) };
        if elected_since {
            self.answer_asks([ask], 0, raw, sink);
        } else if self.phase == Phase::Serving {
            self.ask(ask, raw, sink);
        }
    }

    pub(super) fn ask(&mut self, ask: Ask, raw: &mut Raw, sink: &mut Sink<E>) {
        if self.lease_holds(raw, sink.now) {
            let index = raw.raft.raft_log.committed;
            self.answer_asks([ask], index, raw, sink);
            return;
        }
        self.asks.push(ask);
    }

    /// Leader: `index` is the read index of the followers that asked for one.
    /// This node led after they asked, so its configuration is the group's:
    /// one that is not in it hears that it is no member, unless a change is
    /// under way, or the group may still need the vote of a member removed
    /// lately (`raft.lost_tail_removed`). And its state has the step that took
    /// a unit away, which came before the unit's new group could ask.
    pub(super) fn answer_asks(&mut self, asks: impl IntoIterator<Item = Ask>, index: u64, raw: &Raw, sink: &mut Sink<E>) {
        let (group, term, time) = (self.group, self.term, self.batcher.stamp(sink.wall_ms));
        let settled = !raw.raft.has_pending_conf() && raw.raft.lost_tail_removed.is_empty();
        for Ask { from, what } in asks {
            let answer = match what {
                Question::ReadIndex(ctx) => {
                    self.shown = self.shown.max(index);
                    PeerMsg::ReadAnswer { group, ctx, term, index, time }
                }
                Question::Member(ctx) if raw.raft.prs().get(to_raft(group, from)).is_some() => PeerMsg::Member { group, ctx, term },
                Question::Member(ctx) if settled => PeerMsg::NotMember { group, ctx },
                Question::Member(_) => continue,
                Question::Drained { unit, asker, ctx } => {
                    let (drained, let_go) = (self.state.drained(unit), self.state.let_go(unit, asker.dc()));
                    PeerMsg::Drained { asker, unit, ctx, drained, let_go }
                }
            };
            sink.peer.push((from, answer));
        }
    }

    /// Leader: the asks of a round that failed (or of a leadership that
    /// ended). Those for no read are asked again by themselves.
    pub(super) fn refuse_asks(&mut self, asks: Vec<Ask>, hint: Option<NodeId>, sink: &mut Sink<E>) {
        for Ask { from, what } in asks {
            if let Question::ReadIndex(ctx) = what {
                sink.peer.push((from, PeerMsg::ReadRefused { group: self.group, ctx, hint }));
            }
        }
    }

    /// Leader: tell the other voters the follower setting, and the read
    /// replicas too, with the quorum-durable index (`own`
    /// is this member's durable index and its entry's term). Sent when
    /// either changed and every `FOLLOW_EVERY_MS`, and only while someone
    /// keeps a copy: followers that apply, or read replicas. Notes what
    /// they may serve (`shown`) too, so it runs at the end of every step.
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
            // The last copy may have served up to this commit before it
            // ended.
            let Some((told, durable, _)) = self.follow_sent.take() else { return };
            self.shown = self.shown.max(raw.raft.raft_log.committed);
            // Copies apply the switch to Off themselves. One that applied it
            // before this leader did may have been told the old setting
            // since, and built its copy again.
            if told != FollowerApply::Off {
                self.tell_voters(raw, &PeerMsg::Follow { group: self.group, term: self.term, mode, durable }, env, sink);
            }
            return;
        }
        self.shown = self.shown.max(raw.raft.raft_log.committed);
        let durable = if self.is_gated() { self.quorum_durable(raw, own, env) } else { u64::MAX };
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
            self.tell_voters(raw, &msg, env, sink);
        }
    }

    /// Leader: send `msg` to every other voter.
    fn tell_voters(&self, raw: &Raw, msg: &PeerFrame<E>, env: &Env<'_, E>, sink: &mut Sink<E>) {
        let me = to_raft(self.group, env.cfg.node);
        for id in raw.raft.prs().conf().voters().ids().iter().filter(|id| *id != me) {
            sink.peer.push((from_raft(self.group, id), msg.clone()));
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

/// When the entries a copy has not applied were handed to it: pairs of
/// (last index, hand time), oldest first. One pair per millisecond at most,
/// and at most `STAMPS`: a full ring adds later entries to its newest
/// pair, whose time stays the older one. So the age it gives is never
/// below the true one. Room for all is taken once, with the copy.
#[derive(Debug)]
struct Stamps(VecDeque<(u64, Mono)>);

impl Stamps {
    /// A copy built at commit index `committed` at `now`: what it has to
    /// apply up to there is at least as old as `now`.
    fn new(committed: u64, now: Mono) -> Self {
        let mut d = VecDeque::with_capacity(STAMPS);
        d.push_back((committed, now));
        Stamps(d)
    }

    /// Entries up to `last` handed at `now`.
    fn handed(&mut self, last: u64, now: Mono) {
        let full = self.0.len() == STAMPS;
        match self.0.back_mut() {
            Some(b) if full || now.since(b.1) < STAMP_EVERY_NS => b.0 = b.0.max(last),
            _ => self.0.push_back((last, now)),
        }
    }

    /// Entries below `next_apply` are applied: their pairs go.
    fn applied_below(&mut self, next_apply: u64) {
        while self.0.front().is_some_and(|f| f.0 < next_apply) {
            self.0.pop_front();
        }
    }

    /// The hand time of the oldest entry not applied.
    fn oldest(&self) -> Option<Mono> {
        self.0.front().map(|f| f.1)
    }

    /// The age at `now` of the oldest entry not applied: 0 if the copy
    /// applied all (`caught_up`).
    fn age(&self, now: Mono, caught_up: bool) -> u64 {
        if caught_up {
            return 0;
        }
        self.oldest().map_or(0, |at| now.since(at))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: u64 = 1_000_000;

    /// The true age of the oldest entry not applied, from every hand time.
    fn true_age(handed: &[(u64, u64)], next_apply: u64, now: u64) -> u64 {
        handed.iter().find(|(last, _)| *last >= next_apply).map_or(0, |(_, at)| now - at)
    }

    #[test]
    fn stamps_never_read_younger_than_the_truth_even_when_full() {
        let mut rng = 0x2545_f491_4f6c_dd1du64;
        let mut next = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        for _ in 0..50 {
            let mut st = Stamps::new(0, Mono(0));
            let (mut handed, mut last, mut applied, mut now) = (vec![(0u64, 0u64)], 0u64, 1u64, 0u64);
            for _ in 0..3_000 {
                now += next() % (3 * MS);
                if next() % 3 > 0 {
                    last += 1 + next() % 4;
                    st.handed(last, Mono(now));
                    handed.push((last, now));
                } else {
                    applied = (applied + next() % 6).min(last + 1);
                    st.applied_below(applied);
                }
                let read = st.age(Mono(now), applied > last);
                assert!(read >= true_age(&handed, applied, now), "read {read} at {now}");
            }
        }
    }

    #[test]
    fn a_copy_always_a_little_behind_reads_milliseconds_not_its_life() {
        let mut st = Stamps::new(0, Mono(0));
        // One entry a millisecond for 10 s, applied one behind.
        for i in 1..=10_000u64 {
            st.handed(i, Mono(i * MS));
            st.applied_below(i);
        }
        assert_eq!(st.oldest().map(|at| 10_000 * MS - at.0), Some(0));
        st.handed(10_001, Mono(10_002 * MS));
        st.applied_below(10_000);
        assert!(st.oldest().is_some_and(|at| 10_002 * MS - at.0 <= 2 * MS));
    }

    #[test]
    fn stamps_keep_their_room() {
        let mut st = Stamps::new(0, Mono(0));
        let room = st.0.capacity();
        for i in 1..=10 * STAMPS as u64 {
            st.handed(i, Mono(i * 2 * MS));
        }
        assert_eq!(st.0.len(), STAMPS);
        assert_eq!(st.0.capacity(), room, "no new room taken");
        assert_eq!(st.oldest(), Some(Mono(0)), "the oldest stays");
    }
}
