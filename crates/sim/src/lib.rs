//! Deterministic simulation of a whole cluster of engines.
//!
//! N engine machines in one or more DCs (two by default) run in one thread
//! against a simulated clock, disk and network; links between DCs get a WAN
//! delay. A fake helper per node plays the helper side of the control
//! channel (every DC's map and group members, peers, uploads to a simulated
//! S3, fetches, admin steps, shard moves). Simulated clients run the
//! engine's random workload with retries, including writes to keys homed
//! in the other DC and deliveries between keys. Vshards move between groups, key homes between
//! DCs, and voters leave and rejoin groups while deliveries run. Faults:
//! one or two nodes at once crash (power loss loses unsynced writes) or are
//! cut off, links break, nodes slow down, disks fill, movers crash. Disk
//! operations land when they complete, in any order. `sync_on_commit` is
//! drawn per seed; engines run at the 1 GiB memory floor unless set. Every
//! random choice comes from one
//! seed, so a failing seed replays exactly. Checkers then judge the
//! recorded [`history::History`]: the harness's own checkers and the
//! engine's (`SimEngine::check`). An engine brings its workload, checkers
//! and command; the harness's own tests run the test-only kv engine
//! (`plinth-kvtest`), which the `kv` feature exposes as `kv` for the
//! seed runner (the `plinth-sim` binary of crates/simrun).

#![forbid(unsafe_code)]
#![deny(missing_docs)]

mod clients;
pub mod crash;
pub mod disk;
mod helper;
pub mod history;
mod world;

#[cfg(any(test, feature = "kv"))]
pub mod kv;

pub use clients::{FINAL_DEADLINE, OP_DEADLINE};
pub use plinth_node::LearnedCounts;
pub use world::{BlockStats, Client, Extra, Op, Retry, SimConfig, SimEngine, SimMachine, World, WALL_BASE_MS};

use history::Violation;
use plinth_core::config::EngineConfig;

/// Result of one seed: the engine's operation records `O` and final reads
/// `F`.
#[derive(Debug)]
pub struct RunResult<O, F> {
    /// The seed.
    pub seed: u64,
    /// What happened.
    pub history: history::History<O, F>,
    /// What the checkers found (empty = pass).
    pub violations: Vec<Violation>,
    /// After a loss periodic-sync mode allows (`History::allowed_losses`):
    /// what the other checkers then found. Not failures: a lost write may
    /// already have been answered to a client. `SimEngine::check_exact`'s
    /// findings are never moved here.
    pub allowed: Vec<Violation>,
    /// Events processed.
    pub events: u64,
    /// Block jobs, swaps and reads.
    pub blocks: BlockStats,
    /// Crash points reached (and whether the armed crash fired).
    pub points: crash::Tally,
    /// `World::files_fingerprint` at the end of the run.
    pub files: std::collections::BTreeMap<String, (u32, u32)>,
    /// `SimConfig::evict_stress`: the most RAM-cache (loads, violations)
    /// any node had at once.
    pub cache: (u64, u64),
    /// `SimConfig::feed`: what the feed reader did.
    pub feed: FeedStats,
    /// What the tables of other DCs evicted and the bounces they learned
    /// from, summed over every machine of the run.
    pub learned: plinth_node::LearnedCounts,
    /// Reads a member other than the leader answered (follower reads):
    /// the checkers judged each like any other read.
    pub follower_reads: u64,
    /// Reads a read replica answered (`SimConfig::readers`), judged the
    /// same way.
    pub replica_reads: u64,
    /// Spare follower copies given up and built again.
    pub copy_give_ups: (u64, u64),
    /// Groups restored as others.
    pub rescues: usize,
}

/// What a run's feed reader did (`SimConfig::feed`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FeedStats {
    /// The run had a reader.
    pub on: bool,
    /// Records read.
    pub records: u64,
    /// Rewinds answered.
    pub rewinds: u64,
    /// Units reloaded from their final reads after a rewind.
    pub reloaded: u64,
}

/// Run one seed to the end and check it.
pub fn run<M: SimMachine, E: SimEngine>(cfg: SimConfig, factory: impl Fn(EngineConfig, u64) -> M + 'static) -> RunResult<E::Record, E::Final> {
    let seed = cfg.seed;
    let mut world = World::<M, E>::new(cfg, Box::new(factory));
    let events = world.run();
    let blocks = world.blocks;
    let points = world.points.clone();
    let files = world.files_fingerprint();
    let cache = world.cache_seen;
    let learned = world.learned_counts();
    let (follower_reads, replica_reads) = (world.follower_reads, world.replica_reads);
    let copy_give_ups = world.copy_give_ups();
    let rescues = world.restored.len();
    let (feed, feed_violations) = world.feed_result();
    let history = world.into_history();
    let (mut violations, allowed) = judge::<E>(&history);
    // The feed's checkers allow for a lost window themselves: never excused.
    violations.extend(feed_violations);
    RunResult { seed, history, violations, allowed, events, blocks, points, files, cache, feed, learned, follower_reads, replica_reads, copy_give_ups, rescues }
}

/// What the checkers find in `h`: the failures, and the findings an allowed
/// loss explains (`RunResult::allowed`).
pub(crate) fn judge<E: SimEngine>(h: &history::History<E::Record, E::Final>) -> (Vec<Violation>, Vec<Violation>) {
    let (mut violations, mut allowed) = (E::check(h), Vec::new());
    if !h.allowed_losses.is_empty() {
        (violations, allowed) = E::split_allowed(h, violations);
    }
    for (group, what) in &h.unstored {
        let lost = h.allowed_losses.iter().any(|l| l.group == *group);
        if lost { &mut allowed } else { &mut violations }.push(what.clone());
    }
    violations.extend(E::check_exact(h));
    violations.extend(h.stuck.iter().chain(&h.wrong_times).cloned());
    (violations, allowed)
}

impl<E: plinth_node::NodeEngine> SimMachine for plinth_node::Node<E> {
    fn debug_active(&self) -> Vec<(plinth_core::GroupId, plinth_core::VShardId)> {
        plinth_node::Node::<E>::debug_active(self)
    }
    fn debug_deliveries(&self) -> usize {
        plinth_node::Node::<E>::debug_deliveries(self)
    }
    fn debug_streams(&self) -> Vec<String> {
        plinth_node::Node::<E>::debug_streams(self)
    }
    fn debug_raft(&self) -> Vec<(plinth_core::GroupId, plinth_node::RaftView)> {
        plinth_node::Node::<E>::debug_raft(self)
    }
    fn debug_voters(&self, group: plinth_core::GroupId) -> Vec<plinth_core::NodeId> {
        plinth_node::Node::<E>::debug_voters(self, group)
    }
    fn debug_holds(&self, group: plinth_core::GroupId, v: plinth_core::VShardId) -> Option<bool> {
        plinth_node::Node::<E>::debug_holds(self, group, v)
    }
    fn debug_term(&self, group: plinth_core::GroupId, index: u64) -> Option<u64> {
        plinth_node::Node::<E>::debug_term(self, group, index)
    }
    fn debug_evict(&mut self) -> (u64, u64, u64) {
        plinth_node::Node::<E>::debug_evict(self)
    }
    fn debug_feed_asks(&self) -> usize {
        plinth_node::Node::<E>::debug_feed_asks(self)
    }
    fn debug_uploads_waiting(&self) -> Vec<(plinth_core::GroupId, String)> {
        plinth_node::Node::<E>::debug_uploads_waiting(self)
    }
    fn followers_may_apply(&self) -> bool {
        <E::Unit as plinth_state::store::Unit>::EVICT == plinth_state::cache::Evict::Off
    }
    fn debug_copy_give_ups(&self) -> (u64, u64) {
        plinth_node::Node::<E>::debug_copy_give_ups(self)
    }
    fn debug_learned_counts(&self) -> plinth_node::LearnedCounts {
        plinth_node::Node::<E>::debug_learned_counts(self)
    }
}
