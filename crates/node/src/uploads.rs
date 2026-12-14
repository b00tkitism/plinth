//! Files handed to the helper and files asked from it, kept until the
//! helper answers, so both survive a helper reconnect (the helper drops its
//! queues when the link breaks) and a change of leader.
//!
//! - **Uploads** stay pending until `Verified` in this DC's S3. After the
//!   helper's `Hello` they are sent again (the helper deduplicates).
//! - **Snapshot rule**: a snapshot's `Upload` is held until
//!   every warm segment of the group at or below its index that this node
//!   handed out is verified, and its side part too (S3 never
//!   holds a snapshot without its part). A held snapshot keeps its place in
//!   the order (snapshots are deltas; S3 needs all of them).
//! - **Export rule**: an export's `Upload` is held until every warm
//!   segment of the group this node handed out before it is verified, so a
//!   mover that finds the export in S3 finds the segments it refers to
//!   too (`Freeze` closed them) and never aborts on a missing one.
//! - **Fetches** stay pending until `Fetched`, and are asked again after a
//!   reconnect. The answer is routed to the group that asked.

use plinth_core::control::{FromEngine, Uploaded};
use plinth_core::{DcId, GroupId, LogIndex, MoveUnit};
use std::collections::BTreeMap;

/// Most uploads and fetches tracked per process. Far above normal use
/// (a few files per group per minute, answered within seconds); hitting it
/// means the helper has been gone for very long, and the oldest entries are
/// dropped (they are only re-announcements).
pub(crate) const TRACKED_MAX: usize = 1 << 20;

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

/// Pending uploads and fetches of one process.
pub(crate) struct Uploads {
    my_dc: DcId,
    /// Sent, waiting for `Verified` in `my_dc`. Value: the `Upload` message
    /// and its arrival order (for re-sending in the original order).
    sent: BTreeMap<(GroupId, Obj), (u64, FromEngine)>,
    /// Snapshots held back by the snapshot rule, per group in index order.
    held: BTreeMap<(GroupId, LogIndex), FromEngine>,
    /// Exports held back by the export rule.
    held_exports: BTreeMap<(GroupId, MoveUnit), FromEngine>,
    /// Fetches waiting for `Fetched`: request -> (group, message).
    fetches: BTreeMap<u64, (GroupId, FromEngine)>,
    order: u64,
}

impl Uploads {
    /// Empty tracker for a process in `my_dc`.
    pub fn new(my_dc: DcId) -> Self {
        Self { my_dc, sent: BTreeMap::new(), held: BTreeMap::new(), held_exports: BTreeMap::new(), fetches: BTreeMap::new(), order: 0 }
    }

    /// A message a group wants to send to the helper. Returns what to send
    /// now (nothing for a held snapshot or export).
    pub fn outgoing(&mut self, msg: FromEngine) -> Option<FromEngine> {
        match &msg {
            FromEngine::Upload { group, object, .. } => {
                let (group, obj) = (*group, Obj::of(object));
                if let Obj::Snapshot(index) = obj {
                    if self.snapshot_waits(group, index) || self.held.keys().any(|(g, _)| *g == group) {
                        self.make_room();
                        self.held.insert((group, index), msg);
                        return None;
                    }
                }
                if let Obj::Export(unit) = obj {
                    if self.warm_pending(group, LogIndex(u64::MAX)) {
                        self.make_room();
                        self.held_exports.insert((group, unit), msg);
                        return None;
                    }
                }
                self.make_room();
                self.order += 1;
                self.sent.insert((group, obj), (self.order, msg.clone()));
                Some(msg)
            }
            // A segment lookup is tracked like a fetch: routed back by
            // request, and sent again after the helper's link comes back.
            FromEngine::Fetch { request, group, .. } | FromEngine::NextSegment { request, group, .. } => {
                self.make_room();
                self.fetches.insert(*request, (*group, msg.clone()));
                Some(msg)
            }
            _ => Some(msg),
        }
    }

    /// `Verified` from the helper. Returns snapshots and exports released
    /// by it.
    pub fn verified(&mut self, group: GroupId, object: &Uploaded, dc: DcId) -> Vec<FromEngine> {
        if dc != self.my_dc {
            return Vec::new();
        }
        self.sent.remove(&(group, Obj::of(object)));
        let mut out = Vec::new();
        if !self.warm_pending(group, LogIndex(u64::MAX)) {
            let units: Vec<MoveUnit> = self.held_exports.keys().filter(|(g, _)| *g == group).map(|(_, u)| *u).collect();
            for unit in units {
                if let Some(msg) = self.held_exports.remove(&(group, unit)) {
                    self.order += 1;
                    self.sent.insert((group, Obj::Export(unit)), (self.order, msg.clone()));
                    out.push(msg);
                }
            }
        }
        while let Some((g, index)) = self.first_held(group) {
            if g != group || self.snapshot_waits(group, index) {
                break;
            }
            let Some(msg) = self.held.remove(&(g, index)) else { break };
            self.order += 1;
            self.sent.insert((group, Obj::Snapshot(index)), (self.order, msg.clone()));
            out.push(msg);
        }
        out
    }

    /// Route the reply of fetch `request` to `group` (it asked for an object
    /// of another group). Unknown requests are ignored.
    pub fn set_requester(&mut self, request: u64, group: GroupId) {
        if let Some(entry) = self.fetches.get_mut(&request) {
            entry.0 = group;
        }
    }

    /// `Fetched` from the helper: the group that asked, if the request is known.
    pub fn fetched(&mut self, request: u64) -> Option<GroupId> {
        self.fetches.remove(&request).map(|(g, _)| g)
    }

    /// Everything to send again after the helper's link (re)connected:
    /// unverified uploads in their original order, then pending fetches.
    pub fn resend(&self) -> Vec<FromEngine> {
        let mut ups: Vec<&(u64, FromEngine)> = self.sent.values().collect();
        ups.sort_by_key(|(order, _)| *order);
        let mut out: Vec<FromEngine> = ups.into_iter().map(|(_, m)| m.clone()).collect();
        out.extend(self.fetches.values().map(|(_, m)| m.clone()));
        out
    }

    /// The lowest held snapshot of `group`.
    fn first_held(&self, group: GroupId) -> Option<(GroupId, LogIndex)> {
        self.held.range((group, LogIndex(0))..=(group, LogIndex(u64::MAX))).next().map(|(k, _)| *k)
    }

    /// The snapshot at `index` waits: a warm segment at or below it, or its
    /// side part, is not verified yet.
    fn snapshot_waits(&self, group: GroupId, index: LogIndex) -> bool {
        self.warm_pending(group, index) || self.sent.contains_key(&(group, Obj::Side(index)))
    }

    fn warm_pending(&self, group: GroupId, index: LogIndex) -> bool {
        self.sent
            .range((group, Obj::Warm(LogIndex(0)))..=(group, Obj::Warm(index)))
            .next()
            .is_some()
    }

    fn make_room(&mut self) {
        if self.len() < TRACKED_MAX {
            return;
        }
        // Drop the oldest re-announcement; a fetch is asked again by its
        // owner's retry timer.
        if let Some(key) = self.sent.iter().min_by_key(|(_, (o, _))| *o).map(|(k, _)| *k) {
            self.sent.remove(&key);
        } else if let Some(request) = self.fetches.keys().next().copied() {
            self.fetches.remove(&request);
        }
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

    fn up(object: Uploaded) -> FromEngine {
        FromEngine::Upload { group: G, object, path: "p".into(), len: 1, crc: 2 }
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
        assert!(u.outgoing(up(warm(10))).is_some());
        assert!(u.outgoing(up(warm(30))).is_some());
        assert!(u.outgoing(up(snap(20))).is_none(), "warm 10 unverified");
        // Verified elsewhere only: still held.
        assert!(u.verified(G, &warm(10), DcId(2)).is_empty());
        // Warm 30 is above the snapshot: irrelevant.
        assert_eq!(u.verified(G, &warm(10), DC), vec![up(snap(20))]);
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
        u.outgoing(up(warm(10)));
        u.outgoing(up(warm(30)));
        assert!(u.outgoing(up(export(a))).is_none(), "warm 10 and 30 unverified");
        assert!(u.outgoing(up(export(b))).is_none());
        // Another group's warm files do not hold it; another DC's
        // verification does not release it.
        let other = FromEngine::Upload { group: GroupId(4), object: export(a), path: "q".into(), len: 1, crc: 2 };
        assert!(u.outgoing(other).is_some());
        assert!(u.verified(G, &warm(10), DcId(2)).is_empty());
        assert!(u.verified(G, &warm(10), DC).is_empty(), "warm 30 still unverified");
        assert_eq!(u.verified(G, &warm(30), DC), vec![up(export(a)), up(export(b))]);
        assert_eq!(u.len(), 3, "both exports and group 4's pending verification");
        // With no warm file pending it goes at once.
        let mut u = Uploads::new(DC);
        assert_eq!(u.outgoing(up(export(a))), Some(up(export(a))));
        assert!(u.verified(G, &export(a), DC).is_empty());
        assert_eq!(u.len(), 0);
    }

    #[test]
    fn a_snapshot_waits_for_its_side_part() {
        let mut u = Uploads::new(DC);
        let part = |i| Uploaded::Side { index: LogIndex(i), time: plinth_core::LogTime(1) };
        assert!(u.outgoing(up(part(20))).is_some());
        assert!(u.outgoing(up(snap(20))).is_none(), "part 20 unverified");
        assert!(u.verified(G, &part(20), DcId(2)).is_empty(), "verified elsewhere only");
        assert_eq!(u.verified(G, &part(20), DC), vec![up(snap(20))]);
        // Another snapshot's part does not hold it.
        assert!(u.outgoing(up(part(30))).is_some());
        assert!(u.verified(G, &snap(20), DC).is_empty());
        assert_eq!(u.outgoing(up(snap(25))), Some(up(snap(25))));
    }

    #[test]
    fn snapshot_without_warm_files_goes_at_once() {
        let mut u = Uploads::new(DC);
        assert_eq!(u.outgoing(up(snap(5))), Some(up(snap(5))));
        assert!(u.verified(G, &snap(5), DC).is_empty());
        assert_eq!(u.len(), 0);
    }

    #[test]
    fn held_snapshots_keep_their_order() {
        let mut u = Uploads::new(DC);
        u.outgoing(up(warm(10)));
        assert!(u.outgoing(up(snap(20))).is_none());
        // No warm file below 25 except 10, but 20 is held: 25 waits behind it.
        assert!(u.outgoing(up(snap(25))).is_none());
        assert_eq!(u.verified(G, &warm(10), DC), vec![up(snap(20)), up(snap(25))]);
    }

    #[test]
    fn other_groups_are_independent() {
        let mut u = Uploads::new(DC);
        u.outgoing(up(warm(10)));
        let other = FromEngine::Upload { group: GroupId(4), object: snap(20), path: "q".into(), len: 1, crc: 2 };
        assert!(u.outgoing(other).is_some());
    }

    #[test]
    fn reconnect_resends_unverified_uploads_and_pending_fetches() {
        let mut u = Uploads::new(DC);
        u.outgoing(up(warm(2)));
        u.outgoing(up(warm(1)));
        u.outgoing(up(warm(3)));
        u.verified(G, &warm(3), DC);
        let f = FromEngine::Fetch { request: 9, group: G, object: snap(1), key: None };
        u.outgoing(f.clone());
        assert_eq!(u.resend(), vec![up(warm(2)), up(warm(1)), f]);
        assert_eq!(u.fetched(9), Some(G));
        assert_eq!(u.fetched(9), None);
        assert_eq!(u.resend(), vec![up(warm(2)), up(warm(1))]);
    }

    #[test]
    fn other_messages_pass_through_untracked() {
        let mut u = Uploads::new(DC);
        let m = FromEngine::Hello { node: plinth_core::NodeId(1) };
        assert_eq!(u.outgoing(m.clone()), Some(m));
        assert_eq!(u.len(), 0);
    }

    #[test]
    fn fetch_reply_goes_to_the_requesting_group() {
        let mut u = Uploads::new(DcId(1));
        let f = FromEngine::Fetch { request: 4, group: GroupId(1), object: warm(7), key: None };
        u.outgoing(f);
        u.set_requester(4, GroupId(3));
        assert_eq!(u.fetched(4), Some(GroupId(3)));
        // Unknown requests are ignored.
        u.set_requester(99, GroupId(3));
        assert_eq!(u.fetched(99), None);
    }
}
