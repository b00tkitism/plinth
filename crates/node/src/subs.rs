//! Push subscriptions of client connections.
//!
//! A client connection subscribes to groups. While this engine leads a
//! group and serves it, the copies its apply reports (`Effects::push`)
//! are queued for each subscribed connection and sent once per `handle`
//! call, as one `Pushed` frame on the connection's bulk lane: a client
//! that does not read loses whole frames (the runtime drops bulk past its
//! queue cap), never its connection, and never holds up the engine. When
//! the engine stops leading a group, the group's subscriptions end with an
//! `Ended` frame on the reliable lane.
//!
//! A connection may instead take every group this engine leads
//! (`SubscribeLed`): each group the engine starts serving is announced to
//! it (`Started`) before its pushes, and each announced one it stops
//! leading is ended (`Ended`). One such connection per engine covers
//! every group exactly once.
//!
//! Nothing here is replicated or logged: a new leader starts with none,
//! and clients subscribe there again and catch up with `difference`.

use plinth_core::engine::CoreError;
use plinth_core::io::ConnId;
use plinth_core::limits::{PUSH_EVENTS_MAX, SUBSCRIBE_GROUPS_MAX};
use plinth_core::{FastMap, FastSet, GroupId, NodeId};
use plinth_wire::ClientFrame;

/// Event room a connection keeps between turns; a burst above it is
/// given back once sent.
const EVENTS_KEEP: usize = 4_096;

/// One connection that subscribed at least once (kept until it closes,
/// so its event count runs on across subscribe and unsubscribe).
struct Sub<P> {
    /// Its groups, sorted.
    groups: Vec<GroupId>,
    /// Events of this turn, not sent yet (the buffer is reused).
    events: Vec<P>,
    /// Events given to this connection so far, dropped ones included
    /// (`Pushed::next`).
    given: u64,
    /// Subscriptions that ended this turn, with the leader hint.
    ended: Vec<(GroupId, Option<NodeId>)>,
    /// Groups this engine started serving this turn (a `SubscribeLed`
    /// connection).
    started: Vec<GroupId>,
    /// Listed in `Subs::queued` for this turn.
    listed: bool,
}

/// Counters since the last `take_counts`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct PushCounts {
    /// Events sent.
    pub events: u64,
    /// `Pushed` frames sent.
    pub frames: u64,
    /// Events dropped at `PUSH_EVENTS_MAX` per connection and turn.
    pub dropped: u64,
}

/// Every subscription of the process.
/// `P`: the engine's push event.
pub(crate) struct Subs<P> {
    /// Group -> subscribed connections (few: the application's processes).
    by_group: FastMap<GroupId, Vec<ConnId>>,
    conns: FastMap<ConnId, Sub<P>>,
    /// Connections that take every group led here (`SubscribeLed`).
    led: Vec<ConnId>,
    /// Groups served here as announced to led connections (`started`),
    /// until they end.
    serving: FastSet<GroupId>,
    /// Connections with something to send this turn, each once.
    queued: Vec<ConnId>,
    counts: PushCounts,
}

impl<P> Default for Sub<P> {
    fn default() -> Self {
        Self { groups: Vec::new(), events: Vec::new(), given: 0, ended: Vec::new(), started: Vec::new(), listed: false }
    }
}

impl<P> Default for Subs<P> {
    fn default() -> Self {
        Self {
            by_group: FastMap::default(),
            conns: FastMap::default(),
            led: Vec::new(),
            serving: FastSet::default(),
            queued: Vec::new(),
            counts: PushCounts::default(),
        }
    }
}

/// A frame of pushes (`Pushed`, `Ended`): the request and reply types take
/// no part in its bytes.
pub(crate) type PushFrame<P> = ClientFrame<(), (), P>;

impl<P: Clone> Subs<P> {
    /// True if a connection is subscribed to `group`. With no
    /// subscription at all this is one emptiness test.
    pub fn wants(&self, group: GroupId) -> bool {
        !self.led.is_empty() || (!self.by_group.is_empty() && self.by_group.contains_key(&group))
    }

    /// `Request::SubscribeLed` from `conn`: from now on it takes every
    /// group this engine serves as leader. `serving` (the groups served
    /// now) are announced to it at once.
    pub fn subscribe_led(&mut self, conn: ConnId, serving: impl IntoIterator<Item = GroupId>) {
        if !self.led.contains(&conn) {
            self.led.push(conn);
        }
        let sub = self.conns.entry(conn).or_default();
        for g in serving {
            self.serving.insert(g);
            sub.started.push(g);
        }
        if !sub.started.is_empty() && !sub.listed {
            sub.listed = true;
            self.queued.push(conn);
        }
    }

    /// This engine started serving `group` as its leader: announced to
    /// every `SubscribeLed` connection.
    pub fn started(&mut self, group: GroupId) {
        if self.led.is_empty() {
            return;
        }
        self.serving.insert(group);
        for conn in &self.led {
            let Some(sub) = self.conns.get_mut(conn) else { continue };
            sub.started.push(group);
            if !sub.listed {
                sub.listed = true;
                self.queued.push(*conn);
            }
        }
    }

    /// `Request::Subscribe` from `conn`. `leads(group)` is `Ok` if this
    /// engine leads the group, else the leader it knows of: such groups
    /// are not subscribed and come back, with that leader (the reply's
    /// `not_leader`). With `replace` the connection's other groups are
    /// dropped.
    pub fn subscribe(
        &mut self,
        conn: ConnId,
        groups: &[GroupId],
        replace: bool,
        leads: impl Fn(GroupId) -> Result<(), Option<NodeId>>,
    ) -> Result<Vec<(GroupId, Option<NodeId>)>, CoreError> {
        if groups.len() > SUBSCRIBE_GROUPS_MAX {
            return Err(too_many());
        }
        let mut not_leader = Vec::new();
        let mut led = Vec::with_capacity(groups.len());
        for g in groups {
            match leads(*g) {
                Ok(()) => led.push(*g),
                Err(hint) => not_leader.push((*g, hint)),
            }
        }
        led.sort_unstable();
        led.dedup();
        let held = self.conns.get(&conn).map_or(&[][..], |s| &s.groups[..]);
        let kept = if replace { 0 } else { held.iter().filter(|g| led.binary_search(g).is_err()).count() };
        if kept + led.len() > SUBSCRIBE_GROUPS_MAX {
            return Err(too_many());
        }
        if replace {
            self.drop_groups(conn, |g| led.binary_search(g).is_err());
        }
        // Merge the sorted lists: O(groups), new ones linked once.
        let Self { conns, by_group, .. } = self;
        let sub = conns.entry(conn).or_default();
        let mut merged = Vec::with_capacity(sub.groups.len() + led.len());
        let mut old = sub.groups.iter().copied().peekable();
        for g in led {
            while let Some(o) = old.next_if(|o| *o < g) {
                merged.push(o);
            }
            if old.next_if_eq(&g).is_none() {
                by_group.entry(g).or_default().push(conn);
            }
            merged.push(g);
        }
        merged.extend(old);
        sub.groups = merged;
        Ok(not_leader)
    }

    /// `Request::Unsubscribe` from `conn`.
    pub fn unsubscribe(&mut self, conn: ConnId, groups: &[GroupId]) -> Result<(), CoreError> {
        if groups.len() > SUBSCRIBE_GROUPS_MAX {
            return Err(too_many());
        }
        let mut gone = groups.to_vec();
        gone.sort_unstable();
        self.drop_groups(conn, |g| gone.binary_search(g).is_ok());
        Ok(())
    }

    /// The connection closed: its subscriptions and unsent events go.
    pub fn closed(&mut self, conn: ConnId) {
        self.led.retain(|c| *c != conn);
        if self.led.is_empty() {
            self.serving.clear();
        }
        let Some(sub) = self.conns.remove(&conn) else { return };
        for g in sub.groups {
            unlink(&mut self.by_group, g, conn);
        }
    }

    /// Queue `events`, applied in `group`, for its subscribers. A
    /// connection takes at most `PUSH_EVENTS_MAX` per turn; the rest are
    /// dropped and counted, and its `given` count still moves, so the
    /// client sees the gap. No allocation once a connection's buffer grew.
    pub fn push(&mut self, group: GroupId, events: &[P]) {
        let Self { by_group, conns, led, queued, counts, .. } = self;
        let list = by_group.get(&group).map_or(&[][..], |l| &l[..]);
        // A led connection that also subscribed the group takes it once.
        let led = led.iter().filter(|c| !list.contains(*c));
        for conn in list.iter().chain(led) {
            let Some(sub) = conns.get_mut(conn) else { continue };
            if !sub.listed {
                sub.listed = true;
                queued.push(*conn);
            }
            let take = events.len().min(PUSH_EVENTS_MAX.saturating_sub(sub.events.len()));
            sub.events.extend_from_slice(&events[..take]);
            sub.given = sub.given.saturating_add(u64::try_from(events.len()).unwrap_or(u64::MAX));
            counts.dropped += u64::try_from(events.len() - take).unwrap_or(u64::MAX);
        }
    }

    /// This engine stopped leading `group`: its subscriptions end, and
    /// each subscriber is told, with `hint` (the leader known now); so is
    /// each led connection it was announced to, once.
    pub fn ended(&mut self, group: GroupId, hint: Option<NodeId>) {
        let list = self.by_group.remove(&group).unwrap_or_default();
        // Led connections it was announced to, unless subscribed too
        // (told below).
        if self.serving.remove(&group) {
            for conn in self.led.iter().filter(|c| !list.contains(*c)) {
                let Some(sub) = self.conns.get_mut(conn) else { continue };
                // Announced this turn, not sent yet: nothing to tell.
                if sub.started.contains(&group) {
                    sub.started.retain(|g| *g != group);
                    continue;
                }
                sub.ended.push((group, hint));
                if !sub.listed {
                    sub.listed = true;
                    self.queued.push(*conn);
                }
            }
        }
        for conn in list {
            let Some(sub) = self.conns.get_mut(&conn) else { continue };
            if let Ok(at) = sub.groups.binary_search(&group) {
                sub.groups.remove(at);
            }
            sub.started.retain(|g| *g != group);
            sub.ended.push((group, hint));
            if !sub.listed {
                sub.listed = true;
                self.queued.push(conn);
            }
        }
    }

    /// End every active subscription with no leader hint (the engine fenced
    /// itself): explicit subscriptions are removed and `SubscribeLed`
    /// connections hear `Ended` for every group announced to them, while
    /// keeping their `SubscribeLed` registration so surviving groups
    /// announce `Started` again once the fence ends.
    pub fn end_all(&mut self) {
        let mut groups: Vec<GroupId> = self.by_group.keys().copied().chain(self.serving.iter().copied()).collect();
        groups.sort_unstable();
        groups.dedup();
        for g in groups {
            self.ended(g, None);
        }
    }

    /// Hand this turn's frames to `send(conn, frame, bulk)`: per
    /// connection, `Ended` and `Started` (reliable lane, `bulk` false)
    /// then `Pushed` (bulk lane). The buffers go back to their connection.
    pub fn take_frames(&mut self, mut send: impl FnMut(ConnId, &PushFrame<P>, bool)) {
        for conn in self.queued.drain(..) {
            let Some(sub) = self.conns.get_mut(&conn) else { continue };
            sub.listed = false;
            if !sub.ended.is_empty() {
                if sub.ended.len() <= SUBSCRIBE_GROUPS_MAX {
                    let frame = PushFrame::<P>::Ended { groups: std::mem::take(&mut sub.ended) };
                    send(conn, &frame, false);
                    if let ClientFrame::Ended { mut groups } = frame {
                        groups.clear();
                        sub.ended = groups;
                    }
                } else {
                    let ended = std::mem::take(&mut sub.ended);
                    for groups in ended.chunks(SUBSCRIBE_GROUPS_MAX) {
                        send(conn, &PushFrame::<P>::Ended { groups: groups.to_vec() }, false);
                    }
                }
            }
            if !sub.started.is_empty() {
                let mut started = std::mem::take(&mut sub.started);
                started.sort_unstable();
                started.dedup();
                for groups in started.chunks(SUBSCRIBE_GROUPS_MAX) {
                    send(conn, &PushFrame::<P>::Started { groups: groups.to_vec() }, false);
                }
            }
            if !sub.events.is_empty() {
                self.counts.events += u64::try_from(sub.events.len()).unwrap_or(u64::MAX);
                self.counts.frames += 1;
                let frame = PushFrame::<P>::Pushed { next: sub.given, events: std::mem::take(&mut sub.events) };
                send(conn, &frame, true);
                if let ClientFrame::Pushed { mut events, .. } = frame {
                    events.clear();
                    events.shrink_to(EVENTS_KEEP);
                    sub.events = events;
                }
            }
        }
    }

    /// Connections subscribed to at least one group.
    pub fn subscribers(&self) -> usize {
        self.conns.values().filter(|s| !s.groups.is_empty()).count()
    }

    /// Counters since the last call, then reset.
    pub fn take_counts(&mut self) -> PushCounts {
        std::mem::take(&mut self.counts)
    }

    /// Bytes held (capacities), for the RAM report.
    pub fn ram_bytes(&self) -> usize {
        use std::mem::size_of;
        let per_conn: usize = self
            .conns
            .values()
            .map(|s| {
                s.groups.capacity() * size_of::<GroupId>()
                    + s.events.capacity() * size_of::<P>()
                    + s.ended.capacity() * size_of::<(GroupId, Option<NodeId>)>()
                    + s.started.capacity() * size_of::<GroupId>()
            })
            .sum();
        let lists: usize = self.by_group.values().map(|l| l.capacity() * size_of::<ConnId>()).sum();
        per_conn + lists + self.led.capacity() * size_of::<ConnId>() + self.serving.capacity() * size_of::<GroupId>()
    }

    /// Drop the groups of `conn` that `gone` picks. O(its groups).
    fn drop_groups(&mut self, conn: ConnId, gone: impl Fn(&GroupId) -> bool) {
        let Some(sub) = self.conns.get_mut(&conn) else { return };
        let by_group = &mut self.by_group;
        sub.groups.retain(|g| {
            if gone(g) {
                unlink(&mut *by_group, *g, conn);
                return false;
            }
            true
        });
    }
}

/// Take `conn` off `g`'s list; an empty list goes, so `Subs::wants` stays
/// one emptiness test when nobody subscribes.
fn unlink(by_group: &mut FastMap<GroupId, Vec<ConnId>>, g: GroupId, conn: ConnId) {
    if let Some(list) = by_group.get_mut(&g) {
        list.retain(|c| *c != conn);
        if list.is_empty() {
            by_group.remove(&g);
        }
    }
}

fn too_many() -> CoreError {
    CoreError::Invalid(format!("at most {SUBSCRIBE_GROUPS_MAX} groups per connection"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A push is any `Wire` value: a number here.
    type Push = u32;
    type Subs = super::Subs<Push>;
    type ClientFrame = PushFrame<Push>;

    const C1: ConnId = ConnId(1);
    const C2: ConnId = ConnId(2);

    fn ev(n: u32) -> Push {
        n
    }

    /// Leads every group but 9 (whose leader is node 3).
    fn leads(g: GroupId) -> Result<(), Option<NodeId>> {
        if g == GroupId(9) {
            Err(Some(NodeId(3)))
        } else {
            Ok(())
        }
    }

    fn not_leader(r: Result<Vec<(GroupId, Option<NodeId>)>, CoreError>) -> Vec<(GroupId, Option<NodeId>)> {
        r.expect("subscribed")
    }

    /// The frames `take_frames` hands out: (conn, frame, bulk).
    fn frames(s: &mut Subs) -> Vec<(ConnId, ClientFrame, bool)> {
        let mut out = Vec::new();
        s.take_frames(|c, f, bulk| out.push((c, f.clone(), bulk)));
        out
    }

    #[test]
    fn nobody_subscribed_wants_nothing_and_sends_nothing() {
        let mut s = Subs::default();
        assert!(!s.wants(GroupId(1)));
        s.push(GroupId(1), &[ev(1)]);
        assert!(frames(&mut s).is_empty());
        assert_eq!(s.take_counts(), PushCounts::default());
    }

    #[test]
    fn subscribe_adds_replaces_and_refuses_groups_not_led() {
        let mut s = Subs::default();
        assert_eq!(not_leader(s.subscribe(C1, &[GroupId(1), GroupId(9), GroupId(1)], false, leads)), vec![(GroupId(9), Some(NodeId(3)))]);
        assert!(s.wants(GroupId(1)) && !s.wants(GroupId(9)));
        assert!(not_leader(s.subscribe(C1, &[GroupId(2)], false, leads)).is_empty());
        assert!(s.wants(GroupId(1)) && s.wants(GroupId(2)), "added");
        assert!(not_leader(s.subscribe(C1, &[GroupId(3)], true, leads)).is_empty());
        assert!(!s.wants(GroupId(1)) && !s.wants(GroupId(2)) && s.wants(GroupId(3)), "replaced");
        assert_eq!(s.unsubscribe(C1, &[GroupId(3), GroupId(7)]), Ok(()));
        assert!(!s.wants(GroupId(3)));
        assert!(s.by_group.is_empty(), "no empty lists left behind");
        assert_eq!(s.subscribers(), 0);
    }

    #[test]
    fn too_many_groups_are_refused_and_change_nothing() {
        let mut s = Subs::default();
        let all: Vec<GroupId> = (0..SUBSCRIBE_GROUPS_MAX as u64).map(GroupId).collect();
        assert!(s.subscribe(C1, &all, false, |_| Ok(())).is_ok());
        assert!(matches!(s.subscribe(C1, &[GroupId(u64::MAX)], false, |_| Ok(())), Err(CoreError::Invalid(_))));
        assert!(!s.wants(GroupId(u64::MAX)));
        // Groups already held count once; a replace starts from none.
        assert!(s.subscribe(C1, &all[..1], false, |_| Ok(())).is_ok());
        assert!(s.subscribe(C1, &[GroupId(u64::MAX)], true, |_| Ok(())).is_ok());
        assert!(s.wants(GroupId(u64::MAX)) && !s.wants(GroupId(0)));
        let over: Vec<GroupId> = (0..=SUBSCRIBE_GROUPS_MAX as u64).map(GroupId).collect();
        assert!(matches!(s.subscribe(C2, &over, true, |_| Ok(())), Err(CoreError::Invalid(_))));
        assert!(matches!(s.unsubscribe(C2, &over), Err(CoreError::Invalid(_))));
    }

    /// A led connection takes every group served here: those served
    /// when it subscribes and those started later are announced first,
    /// each group's events come once (also if it subscribed the group
    /// too), and nothing is left once it closes.
    #[test]
    fn a_led_connection_takes_every_group_served_here() {
        let mut s = Subs::default();
        assert!(!s.wants(GroupId(1)));
        s.subscribe_led(C1, [GroupId(2), GroupId(1)]);
        assert!(s.wants(GroupId(1)) && s.wants(GroupId(7)), "every group led here");
        s.push(GroupId(1), &[ev(1)]);
        assert_eq!(
            frames(&mut s),
            vec![
                (C1, ClientFrame::Started { groups: vec![GroupId(1), GroupId(2)] }, false),
                (C1, ClientFrame::Pushed { next: 1, events: vec![ev(1)] }, true),
            ]
        );
        // A group served later is announced before its pushes.
        s.started(GroupId(7));
        s.push(GroupId(7), &[ev(2)]);
        assert_eq!(
            frames(&mut s),
            vec![(C1, ClientFrame::Started { groups: vec![GroupId(7)] }, false), (C1, ClientFrame::Pushed { next: 2, events: vec![ev(2)] }, true)]
        );
        // Subscribed as well: still once. Another connection's subscription is its own.
        s.subscribe(C1, &[GroupId(7)], false, leads).unwrap();
        s.subscribe(C2, &[GroupId(7)], false, leads).unwrap();
        s.push(GroupId(7), &[ev(3)]);
        assert_eq!(
            frames(&mut s),
            vec![(C1, ClientFrame::Pushed { next: 3, events: vec![ev(3)] }, true), (C2, ClientFrame::Pushed { next: 1, events: vec![ev(3)] }, true)]
        );
        // Subscribing again announces nothing new; an empty list nothing.
        s.subscribe_led(C1, []);
        assert!(frames(&mut s).is_empty());
        assert_eq!(s.led, vec![C1]);
        s.closed(C1);
        s.closed(C2);
        assert!(!s.wants(GroupId(1)) && s.led.is_empty());
        s.started(GroupId(8));
        assert!(frames(&mut s).is_empty());
    }

    /// A group announced to a led connection that this engine stops
    /// leading is ended there (with the hint), once, also for a
    /// connection that subscribed it too; a group never announced, or
    /// started and ended within one turn, sends nothing.
    #[test]
    fn a_led_connection_is_told_when_a_started_group_ends() {
        let mut s = Subs::default();
        s.subscribe_led(C1, [GroupId(1)]);
        s.subscribe_led(C2, [GroupId(1)]);
        s.subscribe(C2, &[GroupId(1)], false, leads).unwrap();
        let _ = frames(&mut s);
        s.ended(GroupId(1), Some(NodeId(2)));
        assert_eq!(
            frames(&mut s),
            vec![(C1, ClientFrame::Ended { groups: vec![(GroupId(1), Some(NodeId(2)))] }, false), (C2, ClientFrame::Ended { groups: vec![(GroupId(1), Some(NodeId(2)))] }, false)]
        );
        s.ended(GroupId(1), None);
        s.ended(GroupId(5), None);
        assert!(frames(&mut s).is_empty(), "ended once, never-started groups not at all");
        s.started(GroupId(6));
        s.ended(GroupId(6), None);
        assert!(frames(&mut s).is_empty(), "started and ended in one turn: nothing");
        // Served again later: announced again, and ended again.
        s.started(GroupId(1));
        assert_eq!(frames(&mut s).len(), 2);
        s.closed(C2);
        s.ended(GroupId(1), None);
        assert_eq!(frames(&mut s), vec![(C1, ClientFrame::Ended { groups: vec![(GroupId(1), None)] }, false)]);
    }

    /// A connection that uses both `SubscribeLed` and explicit `Subscribe`
    /// for a group whose leadership ends in the same turn it was queued in
    /// `started` (`subscribe_led` or `started`) must receive `Ended` without
    /// a stale `Started` afterward.
    #[test]
    fn ending_a_group_clears_pending_started_for_a_connection_with_both_subscribe_led_and_subscribe() {
        // Path A: explicitly subscribed, then `subscribe_led` and `ended` in one turn.
        let mut s = Subs::default();
        s.subscribe(C1, &[GroupId(1)], false, leads).unwrap();
        s.subscribe_led(C1, [GroupId(1), GroupId(2)]);
        s.ended(GroupId(1), Some(NodeId(4)));
        assert_eq!(
            frames(&mut s),
            vec![
                (C1, ClientFrame::Ended { groups: vec![(GroupId(1), Some(NodeId(4)))] }, false),
                (C1, ClientFrame::Started { groups: vec![GroupId(2)] }, false),
            ],
            "Ended(1) must not be followed by a stale Started(1)"
        );

        // Path B: `subscribe_led` + explicit `Subscribe` before `started`, then
        // `started` and `ended` in the same turn.
        let mut s = Subs::default();
        s.subscribe_led(C1, []);
        s.subscribe(C1, &[GroupId(3)], false, leads).unwrap();
        let _ = frames(&mut s);
        s.started(GroupId(3));
        s.ended(GroupId(3), Some(NodeId(5)));
        assert_eq!(
            frames(&mut s),
            vec![(C1, ClientFrame::Ended { groups: vec![(GroupId(3), Some(NodeId(5)))] }, false)],
            "Ended(3) must not be followed by a stale Started(3)"
        );
    }

    #[test]
    fn events_go_to_each_subscriber_once_per_turn_in_order() {
        let mut s = Subs::default();
        s.subscribe(C1, &[GroupId(1), GroupId(2)], false, leads).unwrap();
        s.subscribe(C2, &[GroupId(2)], false, leads).unwrap();
        s.push(GroupId(1), &[ev(1)]);
        s.push(GroupId(2), &[ev(2), ev(3)]);
        s.push(GroupId(4), &[ev(9)]);
        let got = frames(&mut s);
        assert_eq!(
            got,
            vec![
                (C1, ClientFrame::Pushed { next: 3, events: vec![ev(1), ev(2), ev(3)] }, true),
                (C2, ClientFrame::Pushed { next: 2, events: vec![ev(2), ev(3)] }, true),
            ]
        );
        assert!(frames(&mut s).is_empty(), "sent once");
        // The count runs on.
        s.push(GroupId(2), &[ev(4)]);
        assert_eq!(frames(&mut s)[0], (C1, ClientFrame::Pushed { next: 4, events: vec![ev(4)] }, true));
        assert_eq!(s.take_counts(), PushCounts { events: 7, frames: 4, dropped: 0 });
    }

    #[test]
    fn a_full_turn_drops_and_counts_and_next_shows_the_gap() {
        let mut s = Subs::default();
        s.subscribe(C1, &[GroupId(1)], false, leads).unwrap();
        let many = vec![ev(1); PUSH_EVENTS_MAX];
        s.push(GroupId(1), &many);
        s.push(GroupId(1), &[ev(2), ev(3)]);
        let got = frames(&mut s);
        let ClientFrame::Pushed { next, events } = &got[0].1 else { panic!("{got:?}") };
        assert_eq!((events.len(), *next), (PUSH_EVENTS_MAX, PUSH_EVENTS_MAX as u64 + 2));
        assert_eq!(s.take_counts().dropped, 2);
        // The buffer is kept, within its bound.
        assert!(s.conns[&C1].events.capacity() <= PUSH_EVENTS_MAX && s.conns[&C1].events.is_empty());
        s.push(GroupId(1), &[ev(4)]);
        assert_eq!(frames(&mut s)[0].1, ClientFrame::Pushed { next: PUSH_EVENTS_MAX as u64 + 3, events: vec![ev(4)] });
    }

    #[test]
    fn leadership_lost_ends_subscriptions_on_the_reliable_lane() {
        let mut s = Subs::default();
        s.subscribe(C1, &[GroupId(1), GroupId(2)], false, leads).unwrap();
        s.push(GroupId(1), &[ev(1)]);
        s.ended(GroupId(1), Some(NodeId(5)));
        s.ended(GroupId(3), None);
        assert!(!s.wants(GroupId(1)) && s.wants(GroupId(2)));
        let got = frames(&mut s);
        assert_eq!(
            got,
            vec![
                (C1, ClientFrame::Ended { groups: vec![(GroupId(1), Some(NodeId(5)))] }, false),
                (C1, ClientFrame::Pushed { next: 1, events: vec![ev(1)] }, true),
            ]
        );
        // Subscribing again later continues the count.
        s.subscribe(C1, &[GroupId(1)], false, leads).unwrap();
        s.push(GroupId(1), &[ev(2)]);
        assert_eq!(frames(&mut s)[0].1, ClientFrame::Pushed { next: 2, events: vec![ev(2)] });
    }

    #[test]
    fn a_closed_connection_is_forgotten_with_its_unsent_events() {
        let mut s = Subs::default();
        s.subscribe(C1, &[GroupId(1)], false, leads).unwrap();
        s.subscribe(C2, &[GroupId(1)], false, leads).unwrap();
        s.push(GroupId(1), &[ev(1)]);
        s.closed(C1);
        s.closed(ConnId(77));
        let got = frames(&mut s);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].0, C2);
        s.closed(C2);
        assert!(!s.wants(GroupId(1)) && s.by_group.is_empty() && s.conns.is_empty());
        assert_eq!(s.ram_bytes(), 0);
    }

    #[test]
    fn ended_frames_are_chunked_to_subscribe_groups_max() {
        let mut s = Subs::default();
        let total = SUBSCRIBE_GROUPS_MAX + 5;
        let all: Vec<GroupId> = (1..=total as u64).map(GroupId).collect();
        s.subscribe_led(C1, all.iter().copied());
        let started = frames(&mut s);
        assert_eq!(started.len(), 2, "Started frames are chunked");
        for g in &all {
            s.ended(*g, Some(NodeId(4)));
        }
        let got = frames(&mut s);
        assert_eq!(got.len(), 2, "Ended frames must be chunked to SUBSCRIBE_GROUPS_MAX");
        let mut ended_groups = Vec::with_capacity(total);
        for (conn, frame, bulk) in &got {
            assert_eq!((*conn, *bulk), (C1, false));
            let bytes = plinth_wire::to_bytes(frame);
            let decoded: ClientFrame = plinth_wire::from_bytes(&bytes).expect("Ended frame must decode within SUBSCRIBE_GROUPS_MAX");
            let ClientFrame::Ended { groups } = decoded else { panic!("expected Ended, got {decoded:?}") };
            assert!(groups.len() <= SUBSCRIBE_GROUPS_MAX);
            ended_groups.extend(groups);
        }
        assert_eq!(ended_groups.len(), total);
        assert_eq!(ended_groups, all.into_iter().map(|g| (g, Some(NodeId(4)))).collect::<Vec<_>>());
    }
}
