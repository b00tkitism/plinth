//! Faults beyond the default plan (`SimConfig::extra`): clocks that run at
//! different rates, processes and whole machines that stand still, one-way
//! silences, slow syncs, wall clock steps, leadership transfers under load
//! and the loss of a whole DC. Each is off by default; a run with all of
//! them off draws nothing here and replays event for event.

use super::{Event, NodeSlot, SimEngine, SimMachine, World, MS};
use plinth_core::control::{Admin, ToEngine};
use plinth_core::io::{Input, Token};
use plinth_core::{DcId, GroupId, Mono};
use rand::Rng;
use rand_chacha::ChaCha8Rng;

/// The faults of `SimConfig::extra`. Lengths are the longest drawn, in ms;
/// 0 turns the fault off.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Extra {
    /// Every node's monotonic clock runs at its own rate, drawn per seed:
    /// up to this many parts per million slow or fast.
    pub drift_ppm: u32,
    /// A process stands still (SIGSTOP, a starved host): its inputs wait
    /// and its timers fire late, its clock runs on.
    pub pause_ms: u64,
    /// A whole machine stands still and its monotonic clock with it (a VM
    /// paused or migrated): it cannot tell that time passed.
    pub freeze_ms: u64,
    /// One direction between two nodes, or between a node and all others,
    /// goes silent: what is sent arrives only afterwards, in order, and no
    /// connection breaks (TCP sends again).
    pub stall_ms: u64,
    /// A node's syncs take up to this much longer, for up to 4 s.
    pub slow_sync_ms: u64,
    /// A node's wall clock jumps by up to this, ahead or behind, until it
    /// is set right; of the engines of a DC one at a time.
    pub wall_step_ms: u64,
    /// A busy engine loop, in µs: the timer that ends a turn fires up to
    /// this much later, so a turn handles every input that came meanwhile
    /// (else each input has a turn of its own).
    pub turn_us: u64,
    /// Half of the killed processes come back within this (their supervisor
    /// restarts them at once), not after 100 ms or more.
    pub quick_restart_ms: u64,
    /// A group's leader is asked to hand over to another voter.
    pub transfers: bool,
    /// Every node of a DC, its read-only engines too, crashes at the same
    /// instant, whatever `max_out`.
    pub dc_loss: bool,
    /// A member change replaces the voter it removed by an engine of the DC
    /// that never had the group, while there is one (`nodes` above 3).
    pub fresh_voters: bool,
    /// An engine's loop turns busy or quiet (`Input::Load`).
    pub load_flips: bool,
    /// Of the engines that crash, half come back with the other
    /// `sync_on_commit`, so the members of a group differ in it. Not with one
    /// voter, which must sync on commit.
    pub sync_changes: bool,
    /// The planner puts copies where they belong (`world/copies.rs`), in
    /// place of `SimConfig::members`: with `nodes` above 3.
    pub copies: bool,
    /// With `copies`, in place of one engine: two of a group's three die for
    /// good at once, and the group is rescued on the third
    /// (`Admin::RestoreGroup` with the old group's log).
    pub rescues: bool,
    /// With `copies`: groups have one voter at first, and get to three
    /// (`world/grow.rs`).
    pub grows: bool,
}

/// Which fault `World::extra_fault` injects.
#[derive(Clone, Copy)]
enum Kind {
    Pause,
    Freeze,
    Stall,
    SlowSync,
    WallStep,
    Transfer,
    DcLoss,
    LoadFlip,
}

impl Extra {
    fn kinds(&self) -> Vec<Kind> {
        let on = [
            (Kind::Pause, self.pause_ms > 0),
            (Kind::Freeze, self.freeze_ms > 0),
            (Kind::Stall, self.stall_ms > 0),
            (Kind::SlowSync, self.slow_sync_ms > 0),
            (Kind::WallStep, self.wall_step_ms > 0),
            (Kind::Transfer, self.transfers),
            (Kind::DcLoss, self.dc_loss),
            (Kind::LoadFlip, self.load_flips),
        ];
        on.into_iter().filter(|(_, on)| *on).map(|(k, _)| k).collect()
    }

    /// How much longer than its period and a normal sync a write may stay
    /// unsynced (periodic sync): behind one slow sync, then in its own, on
    /// a node that stood still.
    pub(super) fn sync_lag_ms(&self) -> u64 {
        2 * self.slow_sync_ms + self.pause_ms + self.freeze_ms
    }

    /// How much later than its copies were written a leader may see an
    /// entry committed: an ack held up on its way, then the leader standing
    /// still.
    pub(super) fn commit_lag_ms(&self) -> u64 {
        self.stall_ms + self.pause_ms + self.freeze_ms
    }

    /// Added to a home move's quiet window: the application keeps it above
    /// the longest a delivery takes, which grows with more faults.
    pub(crate) fn delivery_lag_ms(&self) -> u64 {
        if self.any_fault() { 25_000 } else { 0 }
    }

    /// True if any fault is on (the drift is no event).
    pub(super) fn any_fault(&self) -> bool {
        !self.kinds().is_empty()
    }
}

/// A node's clock rate, within `ppm` parts per million of real time.
pub(super) fn draw_drift(rng: &mut ChaCha8Rng, ppm: u32) -> i64 {
    let ppm = i64::from(ppm.min(999_999));
    if ppm == 0 { 0 } else { rng.gen_range(-ppm..=ppm) }
}

impl<M> NodeSlot<M> {
    /// The node's monotonic clock at sim time `now`.
    pub(super) fn mono(&self, now: u64) -> Mono {
        let ran = i128::from(now.saturating_sub(self.frozen_ns));
        Mono(self.mono_offset + (ran * i128::from(1_000_000 + self.drift_ppm) / 1_000_000) as u64)
    }

    /// The sim time its clock first reads `at`, if it stands still no more.
    pub(super) fn sim_time(&self, at: Mono) -> u64 {
        let (left, rate) = (i128::from(at.0.saturating_sub(self.mono_offset)), i128::from(1_000_000 + self.drift_ppm));
        ((left * 1_000_000 + rate - 1) / rate) as u64 + self.frozen_ns
    }
}

impl<M: SimMachine, E: SimEngine> World<M, E> {
    /// The voter to add to group `g` after `removed` left.
    pub(crate) fn next_voter(&self, g: GroupId, removed: usize) -> usize {
        let dc = self.node_dc(removed);
        let spare = |w: &Self, i: usize| w.node_dc(i) == dc && !w.is_reader(i) && w.group_files(g, i).next().is_none();
        let fresh = if self.cfg.extra.fresh_voters { (0..self.nodes.len()).find(|i| spare(self, *i)) } else { None };
        fresh.unwrap_or(removed)
    }

    /// The files of group `g` on node `i`'s disk.
    pub(super) fn group_files(&self, g: GroupId, i: usize) -> impl Iterator<Item = &str> {
        let g = g.0.to_string();
        self.nodes[i].disk.paths().filter(move |p| p.split('/').nth(1) == Some(g.as_str()))
    }

    /// Node `i`'s timer due at `at` of its own clock: it fires once that
    /// clock got there (it may have stood still since the timer was set).
    pub(super) fn timer_due(&mut self, i: usize, inc: u64, token: Token, at: Mono) {
        let slot = &self.nodes[i];
        if slot.inc != inc {
            return;
        }
        let t = slot.paused_until.max(if self.now < slot.paused_until { 0 } else { slot.sim_time(at) });
        if t > self.now {
            self.schedule(t, Event::Timer { node: i, inc, token, at });
            return;
        }
        self.deliver(i, inc, Input::Timer { token });
    }

    /// How much later a timer due at once fires (`Extra::turn_us`).
    pub(super) fn turn_delay(&mut self) -> u64 {
        let most = self.cfg.extra.turn_us * 1_000;
        if most > 0 { self.rng.gen_range(0..most) } else { 0 }
    }

    /// How long a killed process stays away, if it comes back quickly.
    pub(super) fn quick_restart(&mut self) -> Option<u64> {
        let most = self.cfg.extra.quick_restart_ms;
        (most > 0 && self.rng.gen_bool(0.5)).then(|| self.rng.gen_range(1..=most) * MS)
    }

    /// Bytes node `nodes.0` sends node `nodes.1` arrive no earlier than this.
    pub(super) fn stalled_until(&self, nodes: (Option<usize>, Option<usize>)) -> u64 {
        match nodes {
            (Some(a), Some(b)) => self.stalls.get(&(a, b)).copied().unwrap_or(0),
            _ => 0,
        }
    }

    /// What a slow disk adds to an operation of node `i`.
    pub(super) fn slow_sync(&mut self, i: usize, sync: bool) -> u64 {
        let most = self.nodes[i].slow_sync_ns;
        if sync && most > 0 { self.rng.gen_range(0..most) } else { 0 }
    }

    /// A random group's leader, if a running node leads it.
    fn some_leader(&mut self) -> Option<(usize, GroupId)> {
        let leaders: Vec<(usize, GroupId)> = (self.nodes.iter().enumerate())
            .filter_map(|(i, n)| n.machine.as_ref().map(|m| (i, m)))
            .flat_map(|(i, m)| m.debug_raft().into_iter().filter(|(_, v)| v.leader).map(move |(g, _)| (i, g)))
            .collect();
        (!leaders.is_empty()).then(|| leaders[self.rng.gen_range(0..leaders.len())])
    }

    /// The next fault of `SimConfig::extra`, most of the time on a node
    /// that leads a group; then the next in 50 to 500 ms.
    pub(super) fn extra_fault(&mut self) {
        if !self.faults_on {
            return;
        }
        let x = self.cfg.extra;
        let kinds = x.kinds();
        let leader = self.some_leader();
        let i = match leader {
            Some((l, _)) if self.rng.gen_bool(0.7) => l,
            _ => self.rng.gen_range(0..self.nodes.len()),
        };
        let now = self.now;
        match kinds[self.rng.gen_range(0..kinds.len())] {
            Kind::Pause | Kind::Freeze if now < self.nodes[i].paused_until => {}
            Kind::Pause => {
                let d = self.rng.gen_range(1..=x.pause_ms) * MS;
                self.note(format!("node {} stands still for {} ms", i + 1, d / MS));
                self.nodes[i].paused_until = now + d;
            }
            Kind::Freeze => {
                let d = self.rng.gen_range(1..=x.freeze_ms) * MS;
                self.note(format!("node {} and its clock stand still for {} ms", i + 1, d / MS));
                self.nodes[i].paused_until = now + d;
                self.nodes[i].frozen_ns += d;
            }
            Kind::Stall => {
                let one = self.rng.gen_range(0..self.nodes.len());
                let others = if self.rng.gen_bool(0.5) { 0..self.nodes.len() } else { one..one + 1 };
                let d = self.rng.gen_range(1..=x.stall_ms) * MS;
                let hears = self.rng.gen_bool(0.5);
                for j in others.filter(|j| *j != i) {
                    let (a, b) = if hears { (j, i) } else { (i, j) };
                    self.note(format!("node {} hears nothing of node {} for {} ms", b + 1, a + 1, d / MS));
                    self.stalls.insert((a, b), now + d);
                }
            }
            Kind::SlowSync => {
                self.note(format!("node {} syncs slowly", i + 1));
                self.nodes[i].slow_sync_ns = x.slow_sync_ms * MS;
                let d = self.rng.gen_range(500..4_000) * MS;
                self.schedule_in(d, Event::Heal(super::Heal::SlowSync(i)));
            }
            Kind::WallStep => {
                self.step_clock(i, x.wall_step_ms);
            }
            Kind::Transfer => {
                if let Some((l, g)) = leader {
                    let others: Vec<usize> = self.groups.get(&g).into_iter().flatten().copied().filter(|n| *n != l).collect();
                    if !others.is_empty() {
                        let to = others[self.rng.gen_range(0..others.len())];
                        self.note(format!("group {} is handed from node {} to {}", g.0, l + 1, to + 1));
                        let to = self.node_id(to);
                        self.helper_send(l, &ToEngine::Admin(Admin::TransferLeader { group: g, to }));
                    }
                }
            }
            Kind::LoadFlip => {
                let busy = self.rng.gen_bool(0.5);
                self.note(format!("node {} is {}", i + 1, if busy { "busy" } else { "quiet" }));
                self.input_at(i, now, Input::Load { busy });
            }
            Kind::DcLoss => {
                let dc = DcId(self.rng.gen_range(1..=self.cfg.dcs.max(1)));
                // Seldom: each costs the DC's groups seconds.
                if self.out_nodes().is_empty() && self.rng.gen_bool(0.1) {
                    self.note(format!("DC {} is lost", dc.0));
                    let power = self.rng.gen_bool(0.5);
                    for n in 0..self.nodes.len() {
                        if self.node_dc(n) == dc {
                            self.crash(n, power);
                        }
                    }
                }
            }
        }
        let next = self.rng.gen_range(50..500) * MS;
        self.schedule_in(next, Event::ExtraFault);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kv::world;
    use crate::world::SimConfig;

    #[test]
    fn a_lost_dc_takes_its_read_only_engines_too() {
        let mut w = world(SimConfig { dcs: 2, readers: 1, extra: Extra { dc_loss: true, ..Extra::default() }, ..SimConfig::default() });
        for i in 0..w.nodes.len() {
            w.start_node(i);
        }
        w.faults_on = true;
        while (0..w.nodes.len()).all(|i| w.node_up(i)) {
            w.extra_fault();
        }
        let up: Vec<DcId> = (0..w.nodes.len()).filter(|i| w.node_up(*i)).map(|i| w.node_dc(i)).collect();
        assert_eq!(up, vec![up[0]; w.nodes.len() / 2]);
    }

    /// The members of a group sync differently, each of them otherwise after
    /// a crash: nothing is lost that periodic sync does not allow, no closed
    /// object is of a history the group lost, and no group stands still.
    #[test]
    fn engines_that_change_how_they_sync_lose_nothing_more() {
        for seed in 1..=16 {
            let extra = Extra { sync_changes: true, transfers: seed % 2 == 0, slow_sync_ms: if seed % 3 == 0 { 300 } else { 0 }, ..Extra::default() };
            let r = crate::kv::run(SimConfig { seed, extra, ..SimConfig::default() });
            assert!(r.violations.is_empty(), "seed {seed}: {:?}", r.violations);
            assert!(r.history.notes.iter().any(|n| n.contains("comes back with sync_on_commit")), "seed {seed}");
        }
    }

    #[test]
    fn a_drifting_clock_and_its_timers_agree() {
        let mut w = world(SimConfig::default());
        let slot = &mut w.nodes[0];
        for ppm in [-300_000, -2_000, 0, 7, 2_000, 300_000] {
            slot.drift_ppm = ppm;
            slot.frozen_ns = 5 * MS;
            for now in [5 * MS, 6 * MS + 1, 777 * MS + 123, 60_000 * MS] {
                let at = slot.mono(now);
                let t = slot.sim_time(at);
                assert!(t <= now && slot.mono(t) >= at, "ppm {ppm} now {now}: {t}");
            }
        }
    }
}
