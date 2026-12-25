//! `Extra::grows`: a DC gets from one voter per group to three, as an operator
//! does it (docs/DESIGN.md, "From one voter to three"). One of its servers, or
//! each, starts with `voters = 1`, and has groups of one voter; the others are
//! new and start with 3. With faults, the engines with 1 start again with 3, one
//! after the other, and the planner (`world/copies.rs`) makes the copies.

use super::{draw_sync, SimConfig, SimEngine, SimMachine, World, KNOB_SALT, MS};
use plinth_core::config::Voters;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;

/// The operator goes on to the next engine at most this long after the last.
const NEXT_MAX_MS: u64 = 6_000;

/// How many servers of each DC start with one voter per group.
pub(super) fn first_servers(cfg: &SimConfig) -> usize {
    let per_dc = cfg.nodes.max(1);
    let mut rng = ChaCha8Rng::seed_from_u64(cfg.seed ^ KNOB_SALT ^ 1);
    if !cfg.extra.grows || rng.gen_bool(0.3) { per_dc } else { 1 }
}

impl<M: SimMachine, E: SimEngine> World<M, E> {
    /// Whether node `i` runs with one voter per group.
    pub(super) fn runs_one(&self, i: usize) -> bool {
        self.nodes[i].config.voters == Voters::ONE
    }

    /// Now and then, and at the latest once the faults are over, the next
    /// engine changes. All others of its DC run then.
    pub(crate) fn drive_growth(&mut self) {
        if !self.cfg.extra.grows || !self.bootstrapped() || self.now < self.grows_at {
            return;
        }
        let Some(i) = (0..self.nodes.len()).find(|i| self.runs_one(*i)) else { return };
        if (0..self.nodes.len()).any(|j| self.node_dc(j) == self.node_dc(i) && !self.node_up(j) && !self.planner.is_dead(j)) {
            return;
        }
        self.grows_at = self.now + self.rng.gen_range(0..NEXT_MAX_MS) * MS;
        // Which sync mode it has from now on is another setting.
        let sync = draw_sync(&SimConfig { voters: Voters::THREE, ..self.cfg.clone() });
        let config = &mut self.nodes[i].config;
        (config.voters, config.sync_on_commit) = (Voters::THREE, sync);
        self.note(format!("node {} is to run with three voters per group (sync_on_commit={sync})", i + 1));
        let power = self.rng.gen_bool(0.2);
        self.crash(i, power);
    }
}
