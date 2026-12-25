//! Files handed to the helper and files asked from it, kept until the
//! helper answers, so both survive a helper reconnect (the helper drops its
//! queues when the link breaks), a refusal and a change of leader.
//!
//! - **Uploads** stay pending until `Verified` in this DC's S3, however long
//!   it is away: a segment that is given up stops the trims of its group for
//!   good. The disk bounds them: every one is a file there, and the log of its
//!   group is not trimmed while it waits.
//! - **Reconnects**: after the helper's `Hello` they are sent again (the
//!   helper deduplicates), a batch per tick: after a long outage they are more
//!   than one connection's send queue, or one tick, takes at once.
//! - **Retries**: the helper refuses an upload while its queue is full,
//!   a failed one ends without an answer, and an answer may be dropped
//!   when the link's backlog is full. So every pending upload and fetch is
//!   sent again on its own timer, with backoff from `RETRY_MIN_MS` to
//!   `RETRY_MAX_MS` (the helper deduplicates one still in flight). An
//!   upload verified here but still wanted in another DC (a trim that
//!   needs a backup copy) is sent again the same way until it is
//!   verified there too or no longer wanted.
//! - **Snapshot rule**: a snapshot's `Upload` is held until
//!   every warm segment of the group at or below its index that this node
//!   handed out is verified, and its side part too (S3 never
//!   holds a snapshot without its part). A held snapshot keeps its place in
//!   the order (snapshots are deltas; S3 needs all of them).
//! - **Superseded snapshots**: one below the snapshot its group's log is
//!   trimmed past is of no use to the stores' chain, and its files go
//!   (the helper's `prune_snapshots`): it is dropped at its next retry.
//! - **Damaged snapshots** with no copy in S3 are dropped once this member
//!   no longer leads (`Uploads::give_up`): the next leader's first snapshot
//!   is a whole one, so the stores' chain does not need them.
//! - **Unwanted exports**: one whose move ended, or whose leadership did,
//!   is dropped at its next retry too: nobody waits for it, and its file
//!   may hold a later export of the unit.
//! - **Export rule**: an export's `Upload` is held until every warm
//!   segment of the group this node handed out before it is verified, so a
//!   mover that finds the export in S3 finds the segments it refers to
//!   too (`Freeze` closed them) and never aborts on a missing one.
//! - **Fetches** stay pending until `Fetched`, and are asked again after a
//!   reconnect and on their timer. The answer is routed to the group that
//!   asked.

use plinth_core::control::{FromEngine, Uploaded};
use plinth_core::{DcId, GroupId, LogIndex, Mono, MoveUnit};
use std::collections::{BTreeMap, VecDeque};

/// First wait before an unanswered upload or fetch is sent again: well
/// above a normal upload's time, so a retry is rare when all is well.
pub(crate) const RETRY_MIN_MS: u64 = 10_000;
/// Longest wait between two sends of one upload or fetch.
pub(crate) const RETRY_MAX_MS: u64 = 120_000;
/// Most messages sent again, or dropped, in one tick; the rest wait for the
/// next.
pub(crate) const RETRY_BATCH: usize = 256;

/// An uploaded object, ordered (the core type has no order).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Obj {
    Warm(LogIndex),
    Snapshot(LogIndex),
    Export(MoveUnit),
    Side(LogIndex),
}

impl Obj {
    fn of(object: &Uploaded) -> Self {
        match object {
            Uploaded::Warm { index } => Obj::Warm(*index),
            Uploaded::Snapshot { index } => Obj::Snapshot(*index),
            Uploaded::Export { unit } => Obj::Export(*unit),
            Uploaded::Side { index, .. } => Obj::Side(*index),
        }
    }
}

/// What a retry timer belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Tracked {
    Upload(GroupId, Obj),
    Fetch(u64),
}

/// When a tracked message is sent again: its slot in `Uploads::due`, and
/// the number of the wait after that.
#[derive(Clone, Copy, Debug)]
struct Timer {
    at: (Mono, u64),
    next: u32,
}

/// The wait before retry number `attempt` (0 for the first).
fn backoff_ms(attempt: u32) -> u64 {
    RETRY_MIN_MS.saturating_mul(1u64 << attempt.min(16)).min(RETRY_MAX_MS)
}

/// An upload sent and not settled.
struct Sent {
    /// Arrival order, for sending again in the original order.
    order: u64,
    msg: FromEngine,
    /// Verified in this DC: the snapshot and export rules no longer wait
    /// for it, and it stays only while another DC's copy is wanted.
    home: bool,
    /// Verified in another DC.
    elsewhere: bool,
    timer: Timer,
}

/// What is still to be sent again since the helper's link came back.
#[derive(Default)]
struct Resend {
    fetches: VecDeque<u64>,
    /// The uploads left, by their order.
    uploads: std::ops::Range<u64>,
}

/// A fetch or segment lookup waiting for its answer.
struct Asked {
    group: GroupId,
    msg: FromEngine,
    timer: Timer,
}

/// Pending uploads and fetches of one process.
pub(crate) struct Uploads {
    my_dc: DcId,
    /// Sent, waiting for `Verified` (in `my_dc`, then elsewhere if wanted).
    sent: BTreeMap<(GroupId, Obj), Sent>,
    /// Snapshots held back by the snapshot rule, per group in index order.
    held: BTreeMap<(GroupId, LogIndex), FromEngine>,
    /// Exports held back by the export rule.
    held_exports: BTreeMap<(GroupId, MoveUnit), FromEngine>,
    /// Fetches waiting for `Fetched`, by request.
    fetches: BTreeMap<u64, Asked>,
    /// Retry timers of `sent` and `fetches`, earliest first: one per entry.
    due: BTreeMap<(Mono, u64), Tracked>,
    /// `sent` by `Sent::order`.
    by_order: BTreeMap<u64, (GroupId, Obj)>,
    resend: Resend,
    /// Of the next upload.
    order: u64,
    /// Tie-breaker of timers set at the same instant.
    timers: u64,
}

impl Uploads {
    /// Empty tracker for a process in `my_dc`.
    pub fn new(my_dc: DcId) -> Self {
        Self {
            my_dc,
            sent: BTreeMap::new(),
            held: BTreeMap::new(),
            held_exports: BTreeMap::new(),
            fetches: BTreeMap::new(),
            due: BTreeMap::new(),
            by_order: BTreeMap::new(),
            resend: Resend::default(),
            order: 0,
            timers: 0,
        }
    }

    /// A message a group wants to send to the helper at `now`. Returns
    /// what to send now (nothing for a held snapshot or export).
    pub fn outgoing(&mut self, msg: FromEngine, now: Mono) -> Option<FromEngine> {
        match &msg {
            FromEngine::Upload { group, object, .. } => {
                let (group, obj) = (*group, Obj::of(object));
                if let Obj::Snapshot(index) = obj {
                    if self.snapshot_waits(group, index) || self.first_held(group).is_some() {
                        self.held.insert((group, index), msg);
                        return None;
                    }
                }
                if let Obj::Export(unit) = obj {
                    if self.warm_pending(group, LogIndex(u64::MAX)) {
                        self.held_exports.insert((group, unit), msg);
                        return None;
                    }
                }
                self.track_upload(group, obj, msg.clone(), now);
                Some(msg)
            }
            // A segment lookup is tracked like a fetch: routed back by
            // request, and sent again after the helper's link comes back.
            FromEngine::Fetch { request, group, .. } | FromEngine::NextSegment { request, group, .. } => {
                let (request, group) = (*request, *group);
                self.untrack(Tracked::Fetch(request));
                let timer = self.set_timer(Tracked::Fetch(request), now, 0);
                self.fetches.insert(request, Asked { group, msg: msg.clone(), timer });
                Some(msg)
            }
            _ => Some(msg),
        }
    }

    /// Start tracking an upload sent at `now` (replacing an older one of
    /// the same object).
    fn track_upload(&mut self, group: GroupId, obj: Obj, msg: FromEngine, now: Mono) {
        self.drop_upload(group, obj);
        let timer = self.set_timer(Tracked::Upload(group, obj), now, 0);
        self.by_order.insert(self.order, (group, obj));
        self.sent.insert((group, obj), Sent { order: self.order, msg, home: false, elsewhere: false, timer });
        self.order += 1;
    }

    /// Track an upload no more, if it is.
    fn drop_upload(&mut self, group: GroupId, obj: Obj) {
        if let Some(s) = self.sent.remove(&(group, obj)) {
            self.due.remove(&s.timer.at);
            self.by_order.remove(&s.order);
        }
    }

    /// `Verified` from the helper at `now`. Returns snapshots and exports
    /// released by it. A verification here settles the upload unless
    /// `wanted_elsewhere` (a trim needs a copy in another DC); one in
    /// another DC settles an upload verified here.
    pub fn verified(&mut self, group: GroupId, object: &Uploaded, dc: DcId, wanted_elsewhere: bool, now: Mono) -> Vec<FromEngine> {
        let key = (group, Obj::of(object));
        if let Some(s) = self.sent.get_mut(&key) {
            if dc == self.my_dc {
                s.home = true;
            } else {
                s.elsewhere = true;
            }
            if s.home && (s.elsewhere || !wanted_elsewhere) {
                self.drop_upload(key.0, key.1);
            }
        }
        if dc != self.my_dc {
            return Vec::new();
        }
        let mut out = Vec::new();
        if !self.warm_pending(group, LogIndex(u64::MAX)) {
            let units: Vec<MoveUnit> = self.held_exports.keys().filter(|(g, _)| *g == group).map(|(_, u)| *u).collect();
            for unit in units {
                if let Some(msg) = self.held_exports.remove(&(group, unit)) {
                    self.track_upload(group, Obj::Export(unit), msg.clone(), now);
                    out.push(msg);
                }
            }
        }
        self.release(group, now, &mut out);
        out
    }

    /// Send the held snapshots of `group` that wait for nothing any more,
    /// in index order.
    fn release(&mut self, group: GroupId, now: Mono, out: &mut Vec<FromEngine>) {
        while let Some((g, index)) = self.first_held(group) {
            if self.snapshot_waits(group, index) {
                break;
            }
            let Some(msg) = self.held.remove(&(g, index)) else { break };
            self.track_upload(group, Obj::Snapshot(index), msg.clone(), now);
            out.push(msg);
        }
    }

    /// Route the reply of fetch `request` to `group` (it asked for an object
    /// of another group). Unknown requests are ignored.
    pub fn set_requester(&mut self, request: u64, group: GroupId) {
        if let Some(entry) = self.fetches.get_mut(&request) {
            entry.group = group;
        }
    }

    /// `Fetched` from the helper: the group that asked, if the request is known.
    pub fn fetched(&mut self, request: u64) -> Option<GroupId> {
        let asked = self.fetches.remove(&request)?;
        self.due.remove(&asked.timer.at);
        Some(asked.group)
    }

    /// The helper's link (re)connected: everything tracked goes out again
    /// (`due`, a batch at a time), and then waits from the shortest wait on.
    /// First the pending fetches, as readers wait for them, then the
    /// unsettled uploads in their original order.
    pub fn resend(&mut self) {
        self.resend = Resend { fetches: self.fetches.keys().copied().collect(), uploads: 0..self.order };
    }

    /// The next message to send again since the link came back.
    fn next_resend(&mut self) -> Option<Tracked> {
        while let Some(request) = self.resend.fetches.pop_front() {
            if self.fetches.contains_key(&request) {
                return Some(Tracked::Fetch(request));
            }
        }
        let next = self.by_order.range(self.resend.uploads.clone()).next().map(|(order, key)| (*order, *key));
        let Some((order, (group, obj))) = next else {
            self.resend.uploads = 0..0;
            return None;
        };
        self.resend.uploads.start = order + 1;
        Some(Tracked::Upload(group, obj))
    }

    /// The next message whose timer ran out by `now`, and which retry it is.
    fn next_due(&mut self, now: Mono) -> Option<(Tracked, u32)> {
        loop {
            let (&at, &what) = self.due.first_key_value().filter(|(at, _)| at.0 <= now)?;
            if let Some(timer) = self.timer_of(what) {
                return Some((what, timer.next));
            }
            // A timer without its entry: never left behind, but never a
            // reason to spin either.
            self.due.remove(&at);
        }
    }

    /// Uploads and fetches to send again at `now`: all once the link came
    /// back, then those whose timer ran out, `RETRY_BATCH` looked at in one
    /// call; each waits longer before the next time. An upload verified here
    /// that `wanted_elsewhere` no longer wants (its group's leader trims
    /// without it, or left) is dropped instead, and so is an `unwanted` one
    /// (a superseded snapshot with its side part, a dead export).
    pub fn due(&mut self, now: Mono, wanted_elsewhere: impl Fn(GroupId, &Uploaded) -> bool, unwanted: impl Fn(GroupId, &Uploaded) -> bool) -> Vec<FromEngine> {
        let mut out = Vec::new();
        for _ in 0..RETRY_BATCH {
            let Some((what, attempt)) = self.next_resend().map(|what| (what, 0)).or_else(|| self.next_due(now)) else { break };
            if let Tracked::Upload(group, obj) = what {
                let asks = |s: &Sent, wants: &dyn Fn(GroupId, &Uploaded) -> bool| matches!(&s.msg, FromEngine::Upload { object, .. } if wants(group, object));
                let (dead, settled) = self.sent.get(&(group, obj)).map_or((false, false), |s| (asks(s, &unwanted), s.home && !asks(s, &wanted_elsewhere)));
                if dead || settled {
                    self.drop_upload(group, obj);
                    if let (true, Obj::Side(index)) = (dead, obj) {
                        // Its snapshot waited for it, and later ones behind.
                        self.held.remove(&(group, index));
                        self.release(group, now, &mut out);
                    }
                    continue;
                }
            }
            out.extend(self.rearm(what, now, attempt));
        }
        out
    }

    /// The snapshot at `index` of `group` or its side part is damaged, and
    /// the stores have no copy: neither is sent again. Returns the snapshots
    /// that waited behind it.
    pub fn give_up(&mut self, group: GroupId, index: LogIndex, now: Mono) -> Vec<FromEngine> {
        for obj in [Obj::Snapshot(index), Obj::Side(index)] {
            self.drop_upload(group, obj);
        }
        self.held.remove(&(group, index));
        let mut out = Vec::new();
        self.release(group, now, &mut out);
        out
    }

    /// This engine left `group`, whose files go: nothing of it is sent any
    /// more.
    pub fn forget(&mut self, group: GroupId) {
        self.sent.retain(|(g, _), _| *g != group);
        self.by_order.retain(|_, (g, _)| *g != group);
        self.held.retain(|(g, _), _| *g != group);
        self.held_exports.retain(|(g, _), _| *g != group);
        self.fetches.retain(|_, a| a.group != group);
        let (sent, fetches) = (&self.sent, &self.fetches);
        self.due.retain(|_, what| match what {
            Tracked::Upload(g, obj) => sent.contains_key(&(*g, *obj)),
            Tracked::Fetch(request) => fetches.contains_key(request),
        });
    }

    /// The message of `what`, its timer set again from `now` for retry
    /// number `attempt`.
    fn rearm(&mut self, what: Tracked, now: Mono, attempt: u32) -> Option<FromEngine> {
        self.timer_of(what)?;
        self.untrack(what);
        let timer = self.set_timer(what, now, attempt);
        match what {
            Tracked::Upload(group, obj) => {
                let s = self.sent.get_mut(&(group, obj))?;
                s.timer = timer;
                Some(s.msg.clone())
            }
            Tracked::Fetch(request) => {
                let a = self.fetches.get_mut(&request)?;
                a.timer = timer;
                Some(a.msg.clone())
            }
        }
    }

    fn timer_of(&self, what: Tracked) -> Option<Timer> {
        match what {
            Tracked::Upload(group, obj) => self.sent.get(&(group, obj)).map(|s| s.timer),
            Tracked::Fetch(request) => self.fetches.get(&request).map(|a| a.timer),
        }
    }

    /// A timer for `what` after retry number `attempt`'s wait from `now`.
    fn set_timer(&mut self, what: Tracked, now: Mono, attempt: u32) -> Timer {
        self.timers += 1;
        let at = (now.plus_ms(backoff_ms(attempt)), self.timers);
        self.due.insert(at, what);
        Timer { at, next: attempt.saturating_add(1) }
    }

    /// Clear the timer of `what`, if it has one.
    fn untrack(&mut self, what: Tracked) {
        if let Some(t) = self.timer_of(what) {
            self.due.remove(&t.at);
        }
    }

    /// The lowest held snapshot of `group`.
    fn first_held(&self, group: GroupId) -> Option<(GroupId, LogIndex)> {
        self.held.range((group, LogIndex(0))..=(group, LogIndex(u64::MAX))).next().map(|(k, _)| *k)
    }

    /// The snapshot at `index` waits: a warm segment at or below it, or its
    /// side part, is not verified yet.
    fn snapshot_waits(&self, group: GroupId, index: LogIndex) -> bool {
        self.warm_pending(group, index) || self.sent.get(&(group, Obj::Side(index))).is_some_and(|s| !s.home)
    }

    fn warm_pending(&self, group: GroupId, index: LogIndex) -> bool {
        self.sent.range((group, Obj::Warm(LogIndex(0)))..=(group, Obj::Warm(index))).any(|(_, s)| !s.home)
    }

    /// The group and path of each upload not verified in this DC, held ones
    /// too (simulation checkers).
    pub fn waiting(&self) -> Vec<(GroupId, String)> {
        let sent = self.sent.values().filter(|s| !s.home).map(|s| &s.msg);
        sent.chain(self.held.values())
            .chain(self.held_exports.values())
            .filter_map(|m| if let FromEngine::Upload { group, path, .. } = m { Some((*group, path.clone())) } else { None })
            .collect()
    }

    /// Uploads and fetches tracked.
    pub fn len(&self) -> usize {
        self.sent.len() + self.held.len() + self.held_exports.len() + self.fetches.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const G: GroupId = GroupId(3);
    const DC: DcId = DcId(1);
    const T0: Mono = Mono(0);

    fn never(_: GroupId, _: &Uploaded) -> bool {
        false
    }

    fn up(object: Uploaded) -> FromEngine {
        FromEngine::Upload { group: G, object, path: "p".into(), sum: Some((1, 2)) }
    }

    fn warm(i: u64) -> Uploaded {
        Uploaded::Warm { index: LogIndex(i) }
    }

    fn snap(i: u64) -> Uploaded {
        Uploaded::Snapshot { index: LogIndex(i) }
    }

    #[test]
    fn snapshot_waits_for_warm_files_at_or_below_it() {
        let mut u = Uploads::new(DC);
        assert!(u.outgoing(up(warm(10)), T0).is_some());
        assert!(u.outgoing(up(warm(30)), T0).is_some());
        assert!(u.outgoing(up(snap(20)), T0).is_none(), "warm 10 unverified");
        // Verified elsewhere only: still held.
        assert!(u.verified(G, &warm(10), DcId(2), false, T0).is_empty());
        // Warm 30 is above the snapshot: irrelevant.
        assert_eq!(u.verified(G, &warm(10), DC, false, T0), vec![up(snap(20))]);
        assert_eq!(u.len(), 2, "warm 30 and snapshot 20 pending verification");
    }

    fn export(unit: MoveUnit) -> Uploaded {
        Uploaded::Export { unit }
    }

    #[test]
    fn export_waits_for_every_earlier_warm_file_of_its_group() {
        // A mover that finds the export in S3 finds its segments too.
        let mut u = Uploads::new(DC);
        let (a, b) = (MoveUnit::Key(plinth_core::Key::new(0, 1)), MoveUnit::Key(plinth_core::Key::new(0, 2)));
        u.outgoing(up(warm(10)), T0);
        u.outgoing(up(warm(30)), T0);
        assert!(u.outgoing(up(export(a)), T0).is_none(), "warm 10 and 30 unverified");
        assert!(u.outgoing(up(export(b)), T0).is_none());
        // Another group's warm files do not hold it; another DC's
        // verification does not release it.
        let other = FromEngine::Upload { group: GroupId(4), object: export(a), path: "q".into(), sum: Some((1, 2)) };
        assert!(u.outgoing(other, T0).is_some());
        assert!(u.verified(G, &warm(10), DcId(2), false, T0).is_empty());
        assert!(u.verified(G, &warm(10), DC, false, T0).is_empty(), "warm 30 still unverified");
        assert_eq!(u.verified(G, &warm(30), DC, false, T0), vec![up(export(a)), up(export(b))]);
        assert_eq!(u.len(), 3, "both exports and group 4's pending verification");
        // With no warm file pending it goes at once.
        let mut u = Uploads::new(DC);
        assert_eq!(u.outgoing(up(export(a)), T0), Some(up(export(a))));
        assert!(u.verified(G, &export(a), DC, false, T0).is_empty());
        assert_eq!(u.len(), 0);
    }

    #[test]
    fn a_snapshot_waits_for_its_side_part() {
        let mut u = Uploads::new(DC);
        let part = |i| Uploaded::Side { index: LogIndex(i), time: plinth_core::LogTime(1) };
        assert!(u.outgoing(up(part(20)), T0).is_some());
        assert!(u.outgoing(up(snap(20)), T0).is_none(), "part 20 unverified");
        assert!(u.verified(G, &part(20), DcId(2), false, T0).is_empty(), "verified elsewhere only");
        assert_eq!(u.verified(G, &part(20), DC, false, T0), vec![up(snap(20))]);
        // Another snapshot's part does not hold it.
        assert!(u.outgoing(up(part(30)), T0).is_some());
        assert!(u.verified(G, &snap(20), DC, false, T0).is_empty());
        assert_eq!(u.outgoing(up(snap(25)), T0), Some(up(snap(25))));
    }

    #[test]
    fn snapshot_without_warm_files_goes_at_once() {
        let mut u = Uploads::new(DC);
        assert_eq!(u.outgoing(up(snap(5)), T0), Some(up(snap(5))));
        assert!(u.verified(G, &snap(5), DC, false, T0).is_empty());
        assert_eq!(u.len(), 0);
    }

    #[test]
    fn held_snapshots_keep_their_order() {
        let mut u = Uploads::new(DC);
        u.outgoing(up(warm(10)), T0);
        assert!(u.outgoing(up(snap(20)), T0).is_none());
        // No warm file below 25 except 10, but 20 is held: 25 waits behind it.
        assert!(u.outgoing(up(snap(25)), T0).is_none());
        assert_eq!(u.verified(G, &warm(10), DC, false, T0), vec![up(snap(20)), up(snap(25))]);
    }

    #[test]
    fn other_groups_are_independent() {
        let mut u = Uploads::new(DC);
        u.outgoing(up(warm(10)), T0);
        let other = FromEngine::Upload { group: GroupId(4), object: snap(20), path: "q".into(), sum: Some((1, 2)) };
        assert!(u.outgoing(other, T0).is_some());
    }

    #[test]
    fn waiting_names_every_upload_not_verified_here() {
        let mut u = Uploads::new(DC);
        let named = |object, path: &str| FromEngine::Upload { group: G, object, path: path.into(), sum: Some((1, 2)) };
        let paths = |u: &Uploads| u.waiting().into_iter().map(|(g, p)| (g == G).then_some(p).expect("its group")).collect::<Vec<_>>();
        let unit = MoveUnit::VShard(plinth_core::VShardId(3));
        for (object, path) in [(warm(1), "w1"), (warm(9), "w9"), (snap(5), "s5"), (Uploaded::Export { unit }, "e")] {
            u.outgoing(named(object, path), T0);
        }
        assert_eq!(paths(&u), ["w1", "w9", "s5", "e"], "the snapshot and the export are held");
        u.verified(G, &warm(1), DcId(2), true, T0);
        assert_eq!(u.waiting().len(), 4, "another DC's copy is not ours");
        // Verified here, though a copy elsewhere is still wanted.
        u.verified(G, &warm(1), DC, true, T0);
        u.verified(G, &warm(9), DC, true, T0);
        assert_eq!(paths(&u), ["s5", "e"], "both sent now");
        u.verified(G, &snap(5), DC, false, T0);
        u.verified(G, &Uploaded::Export { unit }, DC, false, T0);
        assert!(u.waiting().is_empty());
    }

    #[test]
    fn reconnect_resends_unverified_uploads_and_pending_fetches() {
        let mut u = Uploads::new(DC);
        u.outgoing(up(warm(2)), T0);
        u.outgoing(up(warm(1)), T0);
        u.outgoing(up(warm(3)), T0);
        u.verified(G, &warm(3), DC, false, T0);
        let f = FromEngine::Fetch { request: 9, group: G, object: snap(1), key: None };
        u.outgoing(f.clone(), T0);
        u.resend();
        assert_eq!(u.due(T0, never, never), vec![f, up(warm(2)), up(warm(1))]);
        assert_eq!(u.fetched(9), Some(G));
        assert_eq!(u.fetched(9), None);
        u.resend();
        assert_eq!(u.due(T0, never, never), vec![up(warm(2)), up(warm(1))]);
    }

    #[test]
    fn other_messages_pass_through_untracked() {
        let mut u = Uploads::new(DC);
        let m = FromEngine::Hello { node: plinth_core::NodeId(1), voters: Default::default() };
        assert_eq!(u.outgoing(m.clone(), T0), Some(m));
        assert_eq!(u.len(), 0);
    }

    #[test]
    fn fetch_reply_goes_to_the_requesting_group() {
        let mut u = Uploads::new(DcId(1));
        let f = FromEngine::Fetch { request: 4, group: GroupId(1), object: warm(7), key: None };
        u.outgoing(f, T0);
        u.set_requester(4, GroupId(3));
        assert_eq!(u.fetched(4), Some(GroupId(3)));
        // Unknown requests are ignored.
        u.set_requester(99, GroupId(3));
        assert_eq!(u.fetched(99), None);
    }

    fn at_ms(ms: u64) -> Mono {
        T0.plus_ms(ms)
    }

    #[test]
    fn an_unanswered_upload_is_sent_again_with_backoff() {
        // The helper refused it (queue full) or its answer was dropped:
        // nothing comes back, and no reconnect either.
        let mut u = Uploads::new(DC);
        u.outgoing(up(warm(1)), T0);
        assert!(u.due(at_ms(RETRY_MIN_MS - 1), never, never).is_empty(), "not before its wait");
        assert_eq!(u.due(at_ms(RETRY_MIN_MS), never, never), vec![up(warm(1))]);
        assert!(u.due(at_ms(RETRY_MIN_MS), never, never).is_empty(), "once per timer, no spin");
        // The next wait doubles, up to the cap.
        let mut at = RETRY_MIN_MS;
        let mut waits = Vec::new();
        for _ in 0..6 {
            let mut t = at + 1;
            while u.due(at_ms(t), never, never).is_empty() {
                t += 1_000;
            }
            waits.push(t - at - 1);
            at = t;
        }
        assert_eq!(waits, vec![20_000, 40_000, 80_000, 120_000, 120_000, 120_000]);
        // Verified: settled, never sent again.
        u.verified(G, &warm(1), DC, false, at_ms(at));
        assert!(u.due(at_ms(at + 10 * RETRY_MAX_MS), never, never).is_empty());
        assert_eq!((u.len(), u.due.len()), (0, 0));
    }

    #[test]
    fn a_copy_wanted_in_another_dc_is_sent_again_until_verified_there() {
        let mut u = Uploads::new(DC);
        u.outgoing(up(warm(1)), T0);
        u.outgoing(up(snap(5)), T0);
        // Verified here: the snapshot rule lets the snapshot go.
        assert_eq!(u.verified(G, &warm(1), DC, true, T0), vec![up(snap(5))]);
        let wanted = |_: GroupId, _: &Uploaded| true;
        assert_eq!(u.due(at_ms(RETRY_MIN_MS), wanted, never), vec![up(warm(1)), up(snap(5))]);
        // The backup DC verified the segment: settled.
        u.verified(G, &warm(1), DcId(2), true, at_ms(RETRY_MIN_MS));
        assert_eq!(u.len(), 1);
        // Verified elsewhere first, then here: settled at once.
        u.verified(G, &snap(5), DcId(2), true, at_ms(RETRY_MIN_MS));
        u.verified(G, &snap(5), DC, true, at_ms(RETRY_MIN_MS));
        assert_eq!((u.len(), u.due.len()), (0, 0));
    }

    #[test]
    fn a_copy_no_longer_wanted_elsewhere_is_dropped_at_its_timer() {
        let mut u = Uploads::new(DC);
        u.outgoing(up(warm(1)), T0);
        u.verified(G, &warm(1), DC, true, T0);
        // The leader trimmed past it, or left: nothing to send.
        assert!(u.due(at_ms(RETRY_MIN_MS), |_, _| false, never).is_empty());
        assert_eq!((u.len(), u.due.len()), (0, 0));
    }

    /// A side part whose file is gone can never be stored: once the log is
    /// trimmed past its snapshot, both are dropped, and the snapshots held
    /// behind them go out.
    #[test]
    fn a_superseded_snapshot_is_dropped_and_what_it_held_goes_out() {
        let mut u = Uploads::new(DC);
        let side = |i: u64| Uploaded::Side { index: LogIndex(i), time: plinth_core::LogTime(0) };
        assert!(u.outgoing(up(side(5)), T0).is_some());
        assert!(u.outgoing(up(snap(5)), T0).is_none(), "waits for its side part");
        assert!(u.outgoing(up(side(9)), T0).is_some());
        assert!(u.outgoing(up(snap(9)), T0).is_none());
        u.verified(G, &side(9), DC, false, T0);
        let below_7 = |_: GroupId, o: &Uploaded| matches!(o, Uploaded::Snapshot { index } | Uploaded::Side { index, .. } if index.0 < 7);
        assert_eq!(u.due(at_ms(RETRY_MIN_MS), never, never), vec![up(side(5))], "still of use: asked again");
        assert_eq!(u.due(at_ms(10 * RETRY_MIN_MS), never, below_7), vec![up(snap(9))]);
        assert_eq!(u.waiting(), [(G, "p".to_string())], "only snapshot 9");
        // A sent snapshot is dropped the same way.
        assert!(u.due(at_ms(10 * RETRY_MAX_MS), never, |_, _| true).is_empty());
        assert_eq!((u.len(), u.due.len()), (0, 0));
    }

    /// A damaged snapshot given up, held behind its side part or sent, is
    /// not asked for again, and the one behind it goes out.
    #[test]
    fn a_snapshot_given_up_is_dropped_and_what_waited_goes_out() {
        let mut u = Uploads::new(DC);
        let side = |i: u64| Uploaded::Side { index: LogIndex(i), time: plinth_core::LogTime(0) };
        for index in [5, 9] {
            assert!(u.outgoing(up(side(index)), T0).is_some());
            assert!(u.outgoing(up(snap(index)), T0).is_none(), "waits for its side part");
        }
        u.verified(G, &side(9), DC, false, T0);
        assert_eq!(u.give_up(G, LogIndex(5), T0), vec![up(snap(9))]);
        assert_eq!(u.waiting(), [(G, "p".to_string())], "only snapshot 9");
        assert!(u.give_up(G, LogIndex(9), T0).is_empty());
        assert_eq!((u.len(), u.due.len()), (0, 0));
    }

    /// Nobody waits for the export of a move that ended: not asked again.
    #[test]
    fn an_unwanted_export_is_dropped() {
        let mut u = Uploads::new(DC);
        let export = Uploaded::Export { unit: MoveUnit::VShard(plinth_core::VShardId(3)) };
        u.outgoing(up(export.clone()), T0);
        assert_eq!(u.due(at_ms(RETRY_MIN_MS), never, never), vec![up(export)], "its move runs");
        assert!(u.due(at_ms(10 * RETRY_MIN_MS), never, |_, o| matches!(o, Uploaded::Export { .. })).is_empty());
        assert_eq!((u.len(), u.due.len()), (0, 0));
    }

    #[test]
    fn an_unanswered_fetch_is_asked_again_until_fetched() {
        let mut u = Uploads::new(DC);
        let f = FromEngine::NextSegment { request: 3, group: G, after: LogIndex(1), read: LogIndex(1), below: None };
        u.outgoing(f.clone(), T0);
        assert_eq!(u.due(at_ms(RETRY_MIN_MS), |_, _| false, never), vec![f]);
        assert_eq!(u.fetched(3), Some(G));
        assert!(u.due(at_ms(10 * RETRY_MAX_MS), |_, _| false, never).is_empty());
        assert_eq!(u.due.len(), 0);
    }

    #[test]
    fn retries_go_out_in_bounded_batches() {
        let mut u = Uploads::new(DC);
        let n = RETRY_BATCH as u64 + 10;
        for i in 1..=n {
            u.outgoing(up(warm(i)), T0);
        }
        let at = at_ms(RETRY_MIN_MS);
        assert_eq!(u.due(at, |_, _| false, never).len(), RETRY_BATCH);
        assert_eq!(u.due(at, |_, _| false, never).len(), 10, "the rest at the next tick");
        assert!(u.due(at, |_, _| false, never).is_empty());
    }

    #[test]
    fn a_reconnect_starts_the_timers_again_from_the_shortest_wait() {
        let mut u = Uploads::new(DC);
        u.outgoing(up(warm(1)), T0);
        u.due(at_ms(RETRY_MIN_MS), |_, _| false, never);
        // Next retry would be 20 s later; a reconnect resends and waits
        // the shortest wait again.
        let again = at_ms(RETRY_MIN_MS + 1_000);
        u.resend();
        assert_eq!(u.due(again, |_, _| false, never), vec![up(warm(1))]);
        assert!(u.due(again.plus_ms(RETRY_MIN_MS - 1), |_, _| false, never).is_empty());
        assert_eq!(u.due(again.plus_ms(RETRY_MIN_MS), |_, _| false, never), vec![up(warm(1))]);
        assert_eq!(u.due.len(), 1);
    }

    /// However much an outage left waiting, nothing is given up: the first
    /// segment and the snapshot behind the last one still go out. A tick
    /// takes a batch, right after a reconnect too.
    #[test]
    fn a_long_outage_loses_nothing_and_a_reconnect_costs_a_batch() {
        const FILES: u64 = (1 << 20) + 1;
        let mut u = Uploads::new(DC);
        for i in 1..=FILES {
            u.outgoing(up(warm(i)), T0);
        }
        assert!(u.outgoing(up(snap(FILES)), T0).is_none());
        assert_eq!(u.waiting().len() as u64, FILES + 1);
        let back = at_ms(1);
        u.resend();
        let mut told = u.due(back, never, never);
        let touched = u.sent.values().filter(|s| s.timer.at.0 != at_ms(RETRY_MIN_MS)).count();
        assert_eq!((told.len(), touched), (RETRY_BATCH, RETRY_BATCH), "in one tick");
        while (told.len() as u64) < FILES {
            told.extend(u.due(back, never, never));
        }
        assert!(told.iter().zip(1..).all(|(m, i)| *m == up(warm(i))), "in their order, each once");
        assert!(u.due(back, never, never).is_empty());
        for i in 1..FILES {
            assert!(u.verified(G, &warm(i), DC, false, back).is_empty());
        }
        assert_eq!(u.verified(G, &warm(FILES), DC, false, back), vec![up(snap(FILES))]);
        u.verified(G, &snap(FILES), DC, false, back);
        assert_eq!((u.len(), u.due.len(), u.by_order.len()), (0, 0, 0));
    }

    /// What is settled, dropped or sent anew while the reconnect's round
    /// runs is not sent twice, and what is dropped counts for the batch.
    #[test]
    fn a_reconnects_round_follows_what_changes_meanwhile() {
        let mut u = Uploads::new(DC);
        let n = RETRY_BATCH as u64;
        for i in 1..=2 * n {
            u.outgoing(up(warm(i)), T0);
        }
        let ask = |request| FromEngine::Fetch { request, group: G, object: snap(1), key: None };
        u.outgoing(ask(1), T0);
        u.outgoing(ask(2), T0);
        u.resend();
        u.fetched(1);
        let first = u.due(T0, never, never);
        assert_eq!((first.len() as u64, &first[0]), (n, &ask(2)));
        // The next are answered, sent anew to the new link, or not wanted.
        u.verified(G, &warm(n), DC, false, T0);
        u.outgoing(up(warm(n + 1)), T0);
        u.outgoing(up(warm(2 * n + 1)), T0);
        let up_to = |o: &Uploaded, last| matches!(o, Uploaded::Warm { index } if index.0 <= last);
        let rest = u.due(T0, never, |_, o| up_to(o, n + 3));
        assert_eq!(rest, (n + 4..=2 * n).map(|i| up(warm(i))).collect::<Vec<_>>());
        assert!(u.due(T0, never, never).is_empty());
        assert_eq!(u.due(at_ms(RETRY_MIN_MS), never, |_, _| true), vec![ask(2)]);
        assert_eq!(u.len() as u64, (2 * n + 1) - 3 - (n - 1) + 1, "dropped a batch at a time too");
        // A second reconnect in the middle of a round starts it again.
        u.resend();
        u.due(at_ms(RETRY_MIN_MS), never, never);
        u.resend();
        assert_eq!(u.due(at_ms(RETRY_MIN_MS), never, never)[0], ask(2));
    }

    #[test]
    fn a_dropped_entry_takes_its_timer_with_it() {
        let mut u = Uploads::new(DC);
        u.outgoing(up(warm(1)), T0);
        u.outgoing(up(warm(1)), T0);
        assert_eq!(u.due.len(), 1, "a send again of the same object replaces its timer");
        let f = FromEngine::Fetch { request: 1, group: G, object: snap(1), key: None };
        u.outgoing(f.clone(), T0);
        u.outgoing(f, T0);
        assert_eq!(u.due.len(), 2);
        // A timer whose entry is gone is cleared, not spun on.
        u.due.insert((T0, 0), Tracked::Fetch(99));
        assert!(u.due(T0, |_, _| false, never).is_empty());
        assert_eq!(u.due.len(), 2);
    }

    #[test]
    fn a_forgotten_group_sends_nothing_more_and_others_do() {
        let mut u = Uploads::new(DC);
        let other = |msg: FromEngine| match msg {
            FromEngine::Upload { object, path, sum, .. } => FromEngine::Upload { group: GroupId(4), object, path, sum },
            m => m,
        };
        // One sent, and a snapshot held back behind it, in two groups.
        for of in [&(|m| m) as &dyn Fn(FromEngine) -> FromEngine, &other] {
            assert!(u.outgoing(of(up(warm(1))), T0).is_some());
            assert!(u.outgoing(of(up(snap(2))), T0).is_none());
        }
        for (request, group) in [(7, G), (8, GroupId(4))] {
            u.outgoing(FromEngine::Fetch { request, group, object: warm(1), key: None }, T0);
        }
        u.forget(G);
        assert_eq!(u.fetched(7), None);
        let later = T0.plus_ms(RETRY_MAX_MS);
        let again = u.due(later, never, never);
        assert_eq!(again.len(), 2, "{again:?}");
        assert!(again.iter().all(|m| matches!(m, FromEngine::Upload { group: GroupId(4), .. } | FromEngine::Fetch { group: GroupId(4), .. })), "{again:?}");
        assert!(u.verified(G, &warm(1), DC, false, later).is_empty(), "nothing held is let go");
        assert_eq!(u.verified(GroupId(4), &warm(1), DC, false, later).len(), 1);
    }
}
