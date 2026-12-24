//! Wrong wall clocks (`Extra::wall_step_ms`) and the times they must not
//! give a batch: a group's time never goes back, so one ahead stays.

use super::{SimEngine, SimMachine, World, MS, WALL_BASE_MS};
use crate::history::Violation;
use plinth_core::config::Voters;
use rand::Rng;

/// The furthest a batch's time may be from the true one: clocks this close
/// agree (`node/src/clock.rs`), and 1 s for what is on its way.
const OFF_MAX_MS: i64 = 6_000;
/// A batch is applied within this of its time in a healthy cluster.
const APPLY_MAX_MS: i64 = 5_000;
/// How far a clock in sync is off at most.
const SKEW_MS: i64 = 50;
/// So long after a clock was set right the engines may still count what it
/// said before: a reading's age (`node/src/clock.rs`) and the time to the
/// next one.
const STILL_HEARD_MS: u64 = 7_000;

/// The true wall time at simulated time `now`, in ms.
fn true_ms(now: u64) -> i64 {
    (WALL_BASE_MS + now / MS) as i64
}

impl<M: SimMachine> super::NodeSlot<M> {
    /// What this node's wall clock says at simulated time `now`.
    pub(super) fn wall(&self, now: u64) -> u64 {
        u64::try_from(true_ms(now) + self.wall_skew_ms).unwrap_or(0)
    }
}

impl<M: SimMachine, E: SimEngine> World<M, E> {
    /// Node `i`'s clock jumps by up to `most` ms, ahead or behind. If one of
    /// its DC is wrong already, that one is set right instead: with most
    /// clocks of a DC wrong nobody can tell.
    pub(super) fn step_clock(&mut self, i: usize, most: u64) {
        let dc = self.node_dc(i);
        let of_dc: Vec<usize> = (0..self.nodes.len()).filter(|j| self.node_dc(*j) == dc).collect();
        if let Some(j) = of_dc.iter().find(|j| self.nodes[**j].wall_skew_ms.abs() > SKEW_MS) {
            self.set_clock_right(*j);
            return;
        }
        if of_dc.iter().any(|j| self.nodes[*j].wall_right_at.is_some_and(|at| self.now - at < STILL_HEARD_MS * MS)) {
            return;
        }
        let most = most as i64;
        self.nodes[i].wall_skew_ms = self.rng.gen_range(-most..=most);
        self.note(format!("node {}: the wall clock is {:+} ms off", i + 1, self.nodes[i].wall_skew_ms));
    }

    /// Time sync corrects node `i`'s clock.
    pub(super) fn set_clock_right(&mut self, i: usize) {
        if self.nodes[i].wall_skew_ms.abs() > SKEW_MS {
            self.nodes[i].wall_skew_ms = 0;
            self.nodes[i].wall_right_at = Some(self.now);
            self.note(format!("node {}: the wall clock is right again", i + 1));
        }
    }

    /// No batch has a time far ahead of the true one. A lone voter's
    /// engine follows its own clock: it may know no other.
    pub(super) fn check_times(&mut self, i: usize) {
        let Some(m) = self.nodes[i].machine.as_ref().filter(|_| self.cfg.voters != Voters::ONE) else { return };
        let now = self.now;
        let mut wrong = Vec::new();
        for (g, v) in m.debug_raft() {
            if v.leader && self.led_since.get(&g).is_none_or(|(term, _)| v.term > *term) {
                self.led_since.insert(g, (v.term, now));
            }
            let (last, _) = self.times.get(&g).copied().unwrap_or_default();
            if v.time <= last {
                continue;
            }
            self.times.insert(g, (v.time, now));
            let ahead = v.time.0 as i64 - true_ms(now);
            if ahead > OFF_MAX_MS {
                wrong.push(format!("group {}: node {} applied a batch {ahead} ms ahead of the true time", g.0, i + 1));
            }
        }
        for what in wrong {
            self.note(what.clone());
            self.history.wrong_times.push(Violation(what));
        }
    }

    /// The batches written since the cluster is healthy (`due`) have the
    /// true time: a group's time neither stands still nor lags. What a new
    /// leader applies at first does not count: it may be a batch written
    /// long before, and committed only now that the group has a quorum again.
    pub(crate) fn check_last_times(&mut self, due: u64) {
        let late: Vec<String> = (self.times.iter())
            .filter(|(_, (_, seen))| *seen > due + OFF_MAX_MS as u64 * MS)
            .filter(|(g, (_, seen))| self.led_since.get(g).is_some_and(|(_, since)| *seen > since + APPLY_MAX_MS as u64 * MS))
            .map(|(g, (time, seen))| (g, true_ms(*seen) - time.0 as i64))
            .filter(|(_, behind)| *behind > OFF_MAX_MS + APPLY_MAX_MS)
            .map(|(g, behind)| format!("group {}: its last batch is {behind} ms behind the true time", g.0))
            .collect();
        for what in late {
            self.note(what.clone());
            self.history.wrong_times.push(Violation(what));
        }
    }
}
