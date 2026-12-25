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
/// A clock that stays wrong is logged this often.
const ALARM_MS: u64 = 60_000;

/// An engine that asked the others for this long and heard none goes on with
/// its server's clock (`Clock::checked`).
const UNHEARD_MS: u64 = 10_000;

/// What another engine's server said its clock was.
struct Reading {
    node: NodeId,
    /// That clock less the steady clock here.
    offset: i64,
    at: Mono,
}

/// See the module comment. Offsets are in ms, from the steady clock here.
#[derive(Default)]
pub(crate) struct Clock {
    /// This engine's time. `None` before the first input.
    base: Option<i64>,
    /// Since when this engine asks the others for their clocks (`ask`).
    asking: Option<Mono>,
    /// `base` was once what most clocks said.
    agreed: bool,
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
    /// Not used, and time to say so: it is this many ms ahead.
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
    pub fn correct<S: Ord>(&mut self, now: Mono, server: impl Fn(NodeId) -> Option<S>) -> ServerClock {
        self.readings.retain(|r| now.since(r.at) <= READING_MS * 1_000_000);
        let own = offset(self.server_ms, now);
        let mut all = self.others(server);
        self.heard_other = !all.is_empty();
        all.push(own);
        all.sort_unstable();
        // The lower one of two middle ones: a time behind ends by itself,
        // one ahead stays in the groups.
        let middle = all[(all.len() - 1) / 2];
        // One that hears no other is no majority.
        let most = all.len() > 1 && all.iter().filter(|c| agree(**c, middle)).count() * 2 > all.len();
        let base = match self.base {
            // No clock has a majority, but this engine's time once had: it
            // goes on, with the server's clock unless that jumped.
            Some(base) if !most && self.agreed => if agree(own, base) { own } else { base },
            _ if agree(own, middle) => own,
            _ => middle,
        };
        self.base = Some(base);
        self.agreed |= most;
        if base == own {
            return if self.alarmed.take().is_some() { ServerClock::RightAgain } else { ServerClock::Fine };
        }
        if self.alarmed.is_some_and(|at| now.since(at) < ALARM_MS * 1_000_000) {
            return ServerClock::Fine;
        }
        self.alarmed = Some(now);
        ServerClock::Wrong(own - base)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T0: u64 = 1_800_000_000_000;
    const HOUR: i64 = 3_600_000;

    fn at(ms: u64) -> Mono {
        Mono(ms * 1_000_000)
    }

    /// Every engine on a server of its own.
    fn apart(node: NodeId) -> Option<u64> {
        Some(node.0)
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
                self.clocks[i].correct(at(self.now), apart);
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
        assert_eq!(c.correct(at(0), apart), ServerClock::Wrong(HOUR));
        assert_eq!(c.time(at(10), wrong + 10), T0 + 10, "the lower one of two");
        assert!(!c.heard(NodeId(2), T0 + 900, at(900)), "known");
        // Its own is the lower one: behind until a third speaks.
        let mut c = Clock::default();
        c.time(at(0), T0);
        c.heard(NodeId(2), wrong, at(0));
        assert_eq!(c.correct(at(0), apart), ServerClock::Fine);
        c.heard(NodeId(3), wrong, at(0));
        assert_eq!(c.correct(at(0), apart), ServerClock::Wrong(-HOUR));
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
        assert_eq!(c.correct(at(late), apart), ServerClock::Fine);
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
            match c.correct(at(s * 1_000), apart) {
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
        c.correct(Mono(u64::MAX), apart);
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
        c.correct(at(99_999), apart);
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
        c.correct(at(0), server(1));
        assert!(!c.checked(at(0)), "it heard nobody of another server");
        c.heard(NodeId(21), T0, at(0));
        assert_eq!(c.correct(at(0), server(1)), ServerClock::Wrong(HOUR));
        assert!(c.checked(at(0)));
        assert_eq!(c.time(at(0), wrong), T0);
        // On server 2, which hears all of server 1 and one of server 3.
        let mut c = Clock::default();
        c.time(at(0), T0);
        for n in (11..19).chain([31]) {
            c.heard(NodeId(n), if n < 20 { wrong } else { T0 }, at(0));
        }
        assert_eq!(c.correct(at(0), server(2)), ServerClock::Fine);
        assert_eq!(c.time(at(0), T0), T0);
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
            c.correct(at(2), |n| Some(n.0 / 10));
            assert_eq!(c.time(at(2), T0), T0, "{first} then {last}");
        }
    }
}
