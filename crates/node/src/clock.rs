//! The time this engine stamps on batches (docs/DESIGN.md, "Clocks"): the
//! server's clock, checked against those of the DC's other servers. A
//! group's time never goes back, so a clock that jumps ahead must not reach
//! a batch.
//!
//! The time runs on the steady clock (`Mono`), which never jumps, plus a
//! `base` that is set again once a second. Every engine tells the others
//! what its server's clock says, once a second and first thing on a new
//! link (`PeerMsg::Beat`), so a leader knows the clock of every engine that
//! voted for it. The engines of one server all tell the same clock: it counts
//! once, and never as another one for an engine of that server. While most of
//! the clocks known agree, a clock that is not among them is not used: the
//! engine goes on with the middle one's time.

use plinth_core::{Mono, NodeId};
use std::collections::BTreeMap;

/// Clocks this far apart still agree. Servers whose clocks are kept in sync
/// differ by milliseconds; a message that waited in a queue counts as that
/// much behind.
const AGREE_MS: u64 = 5_000;
/// A reading older than this is not used: the engine is gone, or silent.
const READING_MS: u64 = 5_000;
/// A clock that stays wrong, or clocks that stay apart, are logged this
/// often.
const ALARM_MS: u64 = 60_000;

/// An engine that asked the others for this long and heard none goes on with
/// its server's clock (`Clock::checked`), as does one whose groups went by it
/// alone for this long (`Clock::choose`).
const UNHEARD_MS: u64 = 10_000;

/// What another engine's server said its clock was.
struct Reading {
    node: NodeId,
    /// That clock less the steady clock here.
    offset: i64,
    at: Mono,
}

/// What the groups here tell of the time, if this engine leads them without
/// having to hear another clock (`Clock::choose`).
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct GroupTimes {
    /// The newest batch that was there when a group was loaded, against the
    /// steady clock then: none that this process stamped.
    had: Option<i64>,
    /// Since when one with a batch serves.
    served_since: Option<Mono>,
    /// One is not loaded yet, and may have a newer batch than the others.
    pub loading: bool,
}

impl GroupTimes {
    /// A group with a batch serves since `since`. Its leader began to load at
    /// `began`, and found a newest batch of `had_ms` (0: none).
    pub fn serves(&mut self, since: Mono, (had_ms, began): (u64, Mono)) {
        self.served_since = Some(self.served_since.map_or(since, |s| s.min(since)));
        if had_ms > 0 {
            self.had = self.had.max(Some(offset(had_ms, began)));
        }
    }
}

/// See the module comment. Offsets are in ms, from the steady clock here.
#[derive(Default)]
pub(crate) struct Clock {
    /// This engine's time. `None` before the first input.
    base: Option<i64>,
    /// Since when this engine asks the others for their clocks (`ask`).
    asking: Option<Mono>,
    /// `base` was once what most clocks said, or was chosen for the groups
    /// here (`choose`): with no majority it goes on.
    agreed: bool,
    /// It was chosen while groups were still loading: they may tell of the
    /// other clock yet.
    open: bool,
    /// This server's clock at the last input.
    server_ms: u64,
    /// What the other engines said, those of this server too.
    readings: Vec<Reading>,
    /// Another server's clock was known at the last `correct`.
    heard_other: bool,
    /// When this server's clock was last logged as wrong.
    alarmed: Option<Mono>,
}

/// What `Clock::correct` found of this server's clock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ServerClock {
    /// Used, or as it was when last told.
    Fine,
    /// Too few of the clocks known agree to tell which is wrong, and time to
    /// say so: they are `apart_ms` apart, this server's is `ahead_ms` ahead
    /// of the time used.
    Unclear { apart_ms: u64, ahead_ms: i64 },
    /// Most others agree on another time, which is used, and time to say so:
    /// this server's clock is this many ms ahead of it.
    Wrong(i64),
    /// Used again.
    RightAgain,
}

/// The largest time taken from a clock (the year 144,000): sums of them fit.
const LATEST_MS: u64 = 1 << 52;

fn steady_ms(now: Mono) -> i64 {
    // At most 2^64 ns.
    (now.0 / 1_000_000) as i64
}

fn offset(clock_ms: u64, now: Mono) -> i64 {
    clock_ms.min(LATEST_MS) as i64 - steady_ms(now)
}

fn agree(a: i64, b: i64) -> bool {
    a.abs_diff(b) <= AGREE_MS
}

/// Of `clocks`, lowest first and at least one. The lower one of two middle
/// ones: a time behind ends by itself, one ahead stays in the groups.
fn middle(clocks: &[i64]) -> i64 {
    clocks[(clocks.len() - 1) / 2]
}

impl Clock {
    /// This engine's time at `now`, when the server's clock says
    /// `server_ms`.
    pub fn time(&mut self, now: Mono, server_ms: u64) -> u64 {
        self.server_ms = server_ms;
        let base = *self.base.get_or_insert_with(|| offset(server_ms, now));
        u64::try_from(base + steady_ms(now)).unwrap_or(0)
    }

    /// Whether a group that needs no other engine may use this one's time:
    /// it was compared with another clock, or there is none to hear.
    pub fn checked(&self, now: Mono) -> bool {
        self.compared() || self.asking.is_some_and(|since| now.since(since) >= UNHEARD_MS * 1_000_000)
    }

    fn compared(&self) -> bool {
        self.agreed || self.heard_other
    }

    /// Whether to ask the others for their clocks, if a group here waits for
    /// one (`wanted`). An engine without such a group may run for long and
    /// have no link to hear one on.
    pub fn ask(&mut self, now: Mono, wanted: impl FnOnce() -> bool) -> bool {
        let ask = !self.compared() && wanted();
        self.asking = ask.then(|| self.asking.unwrap_or(now));
        ask
    }

    /// The server's clock at the last input: what the other engines are told.
    pub fn server_ms(&self) -> u64 {
        self.server_ms
    }

    /// Engine `node`'s server says its clock is `server_ms`. True if it
    /// was not known: the time is to be corrected at once.
    pub fn heard(&mut self, node: NodeId, server_ms: u64, now: Mono) -> bool {
        let new = Reading { node, offset: offset(server_ms, now), at: now };
        match self.readings.iter_mut().find(|r| r.node == node) {
            Some(r) => {
                *r = new;
                false
            }
            None => {
                self.readings.push(new);
                true
            }
        }
    }

    /// The clock of each other server, as an engine there last told it.
    /// `server`: an engine's server, `None` for this one's and if not known.
    fn others<S: Ord>(&self, server: impl Fn(NodeId) -> Option<S>) -> Vec<i64> {
        let mut last: BTreeMap<S, &Reading> = BTreeMap::new();
        for r in &self.readings {
            let Some(s) = server(r.node) else { continue };
            let known = last.entry(s).or_insert(r);
            if r.at > known.at {
                *known = r;
            }
        }
        last.into_values().map(|r| r.offset).collect()
    }

    /// Set the time again from the clocks known. `server` as in `others`.
    /// `groups`: asked for only if they have to tell which clock to use;
    /// `None` if they have a leader only once another clock was heard.
    pub fn correct<S: Ord>(&mut self, now: Mono, server: impl Fn(NodeId) -> Option<S>, groups: impl FnOnce() -> Option<GroupTimes>) -> ServerClock {
        self.readings.retain(|r| now.since(r.at) <= READING_MS * 1_000_000);
        let own = offset(self.server_ms, now);
        let mut all = self.others(server);
        let alone_before = !std::mem::replace(&mut self.heard_other, !all.is_empty());
        all.push(own);
        all.sort_unstable();
        let middle = middle(&all);
        // One that hears no other is no majority.
        let most = all.len() > 1 && all.iter().filter(|c| agree(**c, middle)).count() * 2 > all.len();
        let apart = !most && self.heard_other;
        let undecided = apart && (!self.agreed || self.open);
        let chosen = if undecided { groups().and_then(|g| self.choose(now, own, &all, alone_before, g)) } else { None };
        // With no majority the time goes on as it was, once it was right or
        // chosen.
        let before = self.base.filter(|_| !most && self.agreed);
        let used = chosen.or(before).unwrap_or(middle);
        let base = if agree(own, used) { own } else { used };
        self.base = Some(base);
        self.agreed |= most || chosen.is_some();
        self.open &= !most;
        if base == own && !apart {
            return if self.alarmed.take().is_some() { ServerClock::RightAgain } else { ServerClock::Fine };
        }
        if self.alarmed.is_some_and(|at| now.since(at) < ALARM_MS * 1_000_000) {
            return ServerClock::Fine;
        }
        self.alarmed = Some(now);
        let ahead_ms = own - base;
        if most {
            ServerClock::Wrong(ahead_ms)
        } else {
            ServerClock::Unclear { apart_ms: all[0].abs_diff(all[all.len() - 1]), ahead_ms }
        }
    }

    /// The one of the clocks `all` (lowest first) to go by when too few agree
    /// to tell which is right, and this engine's time was never what most
    /// said. The groups of an engine that served alone for a while went by its
    /// server's (`own`). After a start it is the one nearest to the newest
    /// batch that the process before left, looked for again until every group
    /// is loaded, or the middle one if it left none. `None` if the groups have
    /// no batch at all: then a time that is behind does no harm yet.
    fn choose(&mut self, now: Mono, own: i64, all: &[i64], alone_before: bool, groups: GroupTimes) -> Option<i64> {
        let since = groups.served_since?;
        let served_alone = !self.agreed && alone_before && now.since(since) >= UNHEARD_MS * 1_000_000;
        self.open = groups.loading && !served_alone;
        if served_alone {
            return Some(own);
        }
        let nearest = groups.had.and_then(|had| all.iter().copied().min_by_key(|c| c.abs_diff(had)));
        Some(nearest.unwrap_or(middle(all)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T0: u64 = 1_800_000_000_000;
    const HOUR: i64 = 3_600_000;
    /// Two clocks, an hour apart: this server's is not used, and is.
    const NOT_USED: ServerClock = ServerClock::Unclear { apart_ms: HOUR as u64, ahead_ms: HOUR };
    const USED: ServerClock = ServerClock::Unclear { apart_ms: HOUR as u64, ahead_ms: 0 };

    fn at(ms: u64) -> Mono {
        Mono(ms * 1_000_000)
    }

    /// Every engine on a server of its own.
    fn apart(node: NodeId) -> Option<u64> {
        Some(node.0)
    }

    /// No group here is led without hearing another clock.
    fn no_group() -> Option<GroupTimes> {
        None
    }

    /// A group that serves since `since`, and had a batch of `had_ms` as its
    /// leader began to load at `began`.
    fn a_group(since: Mono, had_ms: u64, began: Mono) -> GroupTimes {
        let mut times = GroupTimes::default();
        times.serves(since, (had_ms, began));
        times
    }

    /// Engines whose servers' clocks are off by `off` ms, each telling the
    /// others once a second as they do.
    struct Dc {
        now: u64,
        off: Vec<i64>,
        up: Vec<bool>,
        clocks: Vec<Clock>,
    }

    impl Dc {
        fn new(off: &[i64]) -> Self {
            Self { now: 1_000, off: off.to_vec(), up: vec![true; off.len()], clocks: off.iter().map(|_| Clock::default()).collect() }
        }

        fn server(&self, i: usize) -> u64 {
            (T0 + self.now).checked_add_signed(self.off[i]).unwrap()
        }

        fn second(&mut self) {
            self.now += 1_000;
            for i in (0..self.off.len()).filter(|i| self.up[*i]) {
                let said = self.server(i);
                self.clocks[i].time(at(self.now), said);
                for j in (0..self.off.len()).filter(|j| *j != i && self.up[*j]) {
                    self.clocks[j].heard(NodeId(i as u64 + 1), said, at(self.now));
                }
            }
            for i in (0..self.off.len()).filter(|i| self.up[*i]) {
                self.clocks[i].correct(at(self.now), apart, no_group);
            }
        }

        /// How far each engine's time is from the true one.
        fn times(&mut self) -> Vec<i64> {
            (0..self.off.len()).map(|i| {
                let said = self.server(i);
                self.clocks[i].time(at(self.now), said) as i64 - (T0 + self.now) as i64
            }).collect()
        }
    }

    #[test]
    fn a_jump_of_one_clock_never_reaches_the_time_and_every_engine_goes_on() {
        for jump in [HOUR, -HOUR, 400 * 24 * HOUR, 6_000, -6_000] {
            let mut dc = Dc::new(&[3, -40, 0]);
            dc.second();
            assert_eq!(dc.times(), vec![3, -40, 0], "each its own clock");
            dc.off[0] += jump;
            assert_eq!(dc.times()[0], 3, "between two corrections it is not looked at");
            for _ in 0..100 {
                dc.second();
                assert_eq!(dc.times()[1..], [-40, 0]);
                assert!(dc.times()[0].abs() <= 40, "{jump}: {:?}", dc.times());
            }
            dc.off[0] = 7;
            dc.second();
            assert_eq!(dc.times(), vec![7, -40, 0], "right again: used again");
        }
    }

    #[test]
    fn a_small_step_is_followed() {
        let mut dc = Dc::new(&[0, 0, 0]);
        dc.second();
        dc.off = vec![4_000, -200, 0];
        dc.second();
        assert_eq!(dc.times(), vec![4_000, -200, 0]);
    }

    /// Of two clocks that disagree nobody knows which is right: an engine
    /// that had the right time keeps it.
    #[test]
    fn with_two_engines_left_the_time_goes_on_as_it_was() {
        let mut dc = Dc::new(&[0, 0, 0]);
        dc.second();
        dc.up[2] = false;
        for jump in [HOUR, -HOUR] {
            dc.off = vec![jump, 50, 0];
            for _ in 0..20 {
                dc.second();
                assert_eq!(dc.times()[..2], [if jump > 0 { 50 } else { 0 }, 50], "{jump}");
            }
            dc.off = vec![0, 0, 0];
            dc.second();
        }
    }

    #[test]
    fn an_engine_that_starts_with_a_wrong_clock_takes_the_others_time_at_the_first_word() {
        let mut c = Clock::default();
        let wrong = T0 + HOUR as u64;
        assert_eq!(c.time(at(0), wrong), wrong, "nobody else known");
        assert!(c.heard(NodeId(2), T0, at(0)));
        assert_eq!(c.correct(at(0), apart, no_group), NOT_USED);
        assert_eq!(c.time(at(10), wrong + 10), T0 + 10, "the lower one of two");
        assert!(!c.heard(NodeId(2), T0 + 900, at(900)), "known");
        // Its own is the lower one: behind until a third speaks.
        let mut c = Clock::default();
        c.time(at(0), T0);
        c.heard(NodeId(2), wrong, at(0));
        assert_eq!(c.correct(at(0), apart, no_group), USED);
        // Told a minute ago, and it is this one that is wrong.
        c.alarmed = None;
        c.heard(NodeId(3), wrong, at(0));
        assert_eq!(c.correct(at(0), apart, no_group), ServerClock::Wrong(-HOUR));
        assert_eq!(c.time(at(0), T0), wrong);
    }

    /// All clocks were wrong and time sync put them right, one by one: the
    /// time follows once most are.
    #[test]
    fn the_time_follows_most_clocks() {
        let mut dc = Dc::new(&[HOUR, HOUR, HOUR]);
        dc.second();
        assert_eq!(dc.times(), vec![HOUR; 3]);
        dc.off[0] = 0;
        dc.second();
        assert_eq!(dc.times(), vec![HOUR; 3]);
        dc.off[1] = 0;
        dc.second();
        assert_eq!(dc.times(), vec![0; 3]);
    }

    /// A leader cut off from the others may still append a batch, and is
    /// heard again before the others elected one.
    #[test]
    fn an_engine_cut_off_from_the_others_keeps_the_time_it_had_with_them() {
        for jump in [HOUR, -HOUR] {
            let mut dc = Dc::new(&[0, 0, 0]);
            dc.second();
            dc.up = vec![true, false, false];
            dc.off[0] = jump;
            for _ in 0..20 {
                dc.second();
                assert_eq!(dc.times()[0], 0);
            }
            dc.off[0] = 300;
            dc.second();
            assert_eq!(dc.times()[0], 300, "right again: used again");
        }
    }

    #[test]
    fn an_engine_that_never_heard_another_uses_its_own_clock() {
        let mut dc = Dc::new(&[0]);
        for off in [0, HOUR, -HOUR] {
            dc.off[0] = off;
            dc.second();
            assert_eq!(dc.times()[0], off);
        }
    }

    #[test]
    fn a_clock_not_heard_for_a_while_does_not_count() {
        let mut c = Clock::default();
        c.time(at(0), T0);
        c.heard(NodeId(2), T0 + HOUR as u64, at(0));
        c.heard(NodeId(3), T0 + HOUR as u64, at(0));
        let late = READING_MS + 1;
        c.time(at(late), T0 + late);
        assert_eq!(c.correct(at(late), apart, no_group), ServerClock::Fine);
        assert_eq!(c.time(at(late), T0 + late), T0 + late);
    }

    #[test]
    fn a_wrong_clock_is_told_once_a_minute_and_when_it_is_right_again() {
        let mut c = Clock::default();
        let mut told = Vec::new();
        for s in 0..200u64 {
            let off = if (10..150).contains(&s) { HOUR as u64 } else { 0 };
            c.time(at(s * 1_000), T0 + s * 1_000 + off);
            for n in [2, 3] {
                c.heard(NodeId(n), T0 + s * 1_000, at(s * 1_000));
            }
            match c.correct(at(s * 1_000), apart, no_group) {
                ServerClock::Fine => {}
                what => told.push((s, what)),
            }
        }
        let wrong = ServerClock::Wrong(HOUR);
        assert_eq!(told, vec![(10, wrong), (70, wrong), (130, wrong), (150, ServerClock::RightAgain)]);
    }

    #[test]
    fn numbers_no_clock_says_do_no_harm() {
        let mut c = Clock::default();
        assert_eq!(c.time(Mono(u64::MAX), 0), 0);
        c.heard(NodeId(2), u64::MAX, Mono(u64::MAX));
        c.heard(NodeId(3), 0, Mono(0));
        c.correct(Mono(u64::MAX), apart, no_group);
        c.time(Mono(0), 5);
    }

    /// A group that needs no other engine waits for another clock, for a
    /// while from when its engine asks for one: not from its start, as it may
    /// have run long without a reason to ask.
    #[test]
    fn an_engine_that_never_heard_another_asks_before_its_time_counts() {
        let mut c = Clock::default();
        c.time(at(0), T0);
        assert!(!c.ask(at(60_000), || false) && !c.checked(at(60_000)), "nobody asked");
        assert!(c.ask(at(61_000), || true) && c.ask(at(62_000), || true));
        assert!(!c.checked(at(70_999)) && c.checked(at(71_000)), "nobody to hear");
        // Asked anew for a later group.
        assert!(!c.ask(at(80_000), || false) && c.ask(at(90_000), || true));
        assert!(!c.checked(at(99_999)));
        assert!(c.heard(NodeId(2), T0, at(99_999)));
        c.correct(at(99_999), apart, no_group);
        assert!(c.checked(at(99_999)) && !c.ask(at(100_000), || true));
    }

    /// Eight engines of a server tell one clock, not eight: neither its own
    /// engines nor those of the other servers take it for most of them.
    #[test]
    fn the_engines_of_one_server_are_one_voice() {
        let server = |own: u64| move |n: NodeId| Some(n.0 / 10).filter(|s| *s != own);
        let wrong = T0 + HOUR as u64;
        // On server 1, whose clock is wrong.
        let mut c = Clock::default();
        c.time(at(0), wrong);
        for n in 12..19 {
            c.heard(NodeId(n), wrong, at(0));
        }
        c.correct(at(0), server(1), no_group);
        assert!(!c.checked(at(0)), "it heard nobody of another server");
        c.heard(NodeId(21), T0, at(0));
        assert_eq!(c.correct(at(0), server(1), no_group), NOT_USED);
        assert!(c.checked(at(0)));
        assert_eq!(c.time(at(0), wrong), T0);
        // On server 2, which hears all of server 1 and one of server 3.
        let mut c = Clock::default();
        c.time(at(0), T0);
        for n in (11..19).chain([31]) {
            c.heard(NodeId(n), if n < 20 { wrong } else { T0 }, at(0));
        }
        assert_eq!(c.correct(at(0), server(2), no_group), ServerClock::Fine);
        assert_eq!(c.time(at(0), T0), T0);
    }

    /// The seconds `from..to`, server 2 heard in each if it says something.
    /// The groups here tell `groups`.
    fn seconds(c: &mut Clock, (from, to): (u64, u64), own: i64, other: Option<i64>, groups: GroupTimes) -> Vec<ServerClock> {
        (from..to).map(|s| {
            c.time(at(s * 1_000), said(own, s));
            if let Some(off) = other {
                c.heard(NodeId(2), said(off, s), at(s * 1_000));
            }
            c.correct(at(s * 1_000), apart, || Some(groups))
        }).filter(|told| *told != ServerClock::Fine).collect()
    }

    /// What a clock that is off by `off` says in second `s`.
    fn said(off: i64, s: u64) -> u64 {
        (T0 + s * 1_000).checked_add_signed(off).unwrap()
    }

    /// How far the time used in second `s` is from the true one.
    fn off(c: &mut Clock, own: i64, s: u64) -> i64 {
        c.time(at(s * 1_000), said(own, s)) as i64 - said(0, s) as i64
    }

    /// The groups went by this server's clock, and nobody can say whether it
    /// is right: a second one does not move them, though they had no write for
    /// long, and the alarm calls neither right. Its word gone, the time goes
    /// on. That one still loads does not matter then.
    #[test]
    fn an_engine_that_served_alone_keeps_its_time_when_a_second_server_comes() {
        for (ahead, loading) in [(HOUR, false), (-HOUR, false), (-HOUR, true)] {
            let had = GroupTimes { loading, ..a_group(at(0), T0 - 3 * HOUR as u64, at(0)) };
            let mut c = Clock::default();
            assert_eq!(seconds(&mut c, (0, 60), 0, None, had), vec![]);
            assert_eq!(seconds(&mut c, (60, 170), 0, Some(ahead), had), vec![USED, USED]);
            assert_eq!(off(&mut c, 0, 170), 0);
            assert_eq!(seconds(&mut c, (170, 200), 0, None, had), vec![ServerClock::RightAgain]);
            assert_eq!(off(&mut c, 0, 200), 0);
        }
    }

    /// Started again a moment ago, it goes by what its groups had: a clock
    /// that is wrong since the start is not used, nor is the other one if it
    /// is behind them. It stays with that when the other server is gone.
    #[test]
    fn after_a_start_the_clock_nearest_to_the_groups_time_is_used() {
        let had = a_group(at(0), T0 - 60_000, at(0));
        for (own, other) in [(HOUR, 0), (-HOUR, 0), (0, -HOUR), (0, HOUR)] {
            let mut c = Clock::default();
            seconds(&mut c, (0, 3), own, Some(other), had);
            for (from, to, other) in [(3, 30, Some(other)), (30, 60, None)] {
                seconds(&mut c, (from, to), own, other, had);
                assert_eq!(off(&mut c, own, to), 0, "own {own}, other {other:?}");
            }
        }
    }

    /// The state of a busy group takes long to load, and an idle one serves
    /// before it. Its old batch does not decide for both, however long the
    /// other one takes, and what was used until then goes on while the second
    /// server is silent.
    #[test]
    fn the_clock_is_not_chosen_for_good_before_every_group_is_loaded() {
        let idle = GroupTimes { loading: true, ..a_group(at(3_000), T0 - 5 * HOUR as u64, at(0)) };
        for (own, other) in [(0, -HOUR), (-HOUR, 0)] {
            let mut c = Clock::default();
            seconds(&mut c, (0, 3), own, Some(other), GroupTimes { loading: true, ..GroupTimes::default() });
            seconds(&mut c, (3, 100), own, Some(other), idle);
            assert_eq!(off(&mut c, own, 100), -HOUR, "the one nearer to the idle group's");
            seconds(&mut c, (100, 200), own, None, idle);
            assert_eq!(off(&mut c, own, 200), -HOUR, "nothing new was told");
            let mut both = GroupTimes { loading: false, ..idle };
            both.serves(at(3_000_000), (T0 - 10_000, at(1_000)));
            seconds(&mut c, (3_000, 3_001), own, Some(other), both);
            assert_eq!(off(&mut c, own, 3_001), 0, "own {own}");
            // For good: it goes on when this server's clock jumps.
            seconds(&mut c, (3_001, 3_010), 5 * HOUR, Some(other), idle);
            assert_eq!(off(&mut c, 5 * HOUR, 3_010), 0, "own {own}");
        }
    }

    /// Batches this process stamped itself say nothing about its clock: the
    /// lower one is used, as before there was any.
    #[test]
    fn groups_that_had_no_batch_at_the_start_go_by_the_lower_clock() {
        for (own, other) in [(HOUR, 0), (0, HOUR)] {
            let mut c = Clock::default();
            seconds(&mut c, (0, 5), own, None, GroupTimes::default());
            seconds(&mut c, (5, 20), own, Some(other), a_group(at(0), 0, at(0)));
            assert_eq!(off(&mut c, own, 20), 0, "own {own}");
            // It goes on when this server's clock jumps.
            seconds(&mut c, (20, 30), 5 * HOUR, Some(other), a_group(at(0), 0, at(0)));
            assert_eq!(off(&mut c, 5 * HOUR, 30), 0, "own {own}");
        }
    }

    /// The clock of a server was set right: its engine that said so last
    /// counts, whichever was heard first.
    #[test]
    fn of_one_server_the_last_word_counts() {
        for (first, last) in [(11, 12), (12, 11)] {
            let mut c = Clock::default();
            c.time(at(0), T0);
            for n in [11, 12] {
                c.heard(NodeId(n), T0 - HOUR as u64, at(0));
            }
            c.heard(NodeId(first), T0 - HOUR as u64, at(1));
            c.heard(NodeId(last), T0, at(2));
            c.correct(at(2), |n| Some(n.0 / 10), no_group);
            assert_eq!(c.time(at(2), T0), T0, "{first} then {last}");
        }
    }
}
