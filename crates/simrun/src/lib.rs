//! The `plinth-sim` seed runner: whole-cluster simulator seeds over the kv
//! test engine (`plinth-kvtest`) through `plinth_node::Node`, with faults,
//! moves, member changes and every checker on. One line per seed; any
//! failing seed makes the exit status non-zero. Every random choice comes
//! from the seed, so the same flags print the same output. A panic aborts
//! the process (the release profile aborts on panic): the seed after the
//! last line printed is the one that panicked.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

use std::ffi::OsString;
use std::io::Write;

use clap::Parser;
use plinth_kvtest::{KvReply, KvRequest};
use plinth_core::config::{FollowerApply, Tune, Voters};
use plinth_sim::crash::{CrashAt, Point};
use plinth_sim::kv::{KvFinal, KvRecord};
use plinth_sim::{BlockStats, Extra, RunResult, SimConfig};

/// Command line. A knob left out keeps `SimConfig::default()`.
#[derive(Parser, Debug)]
#[command(name = "plinth-sim", about = "Deterministic plinth cluster simulation over the kv test engine")]
pub struct Args {
    /// First seed.
    #[arg(long, default_value_t = 1)]
    pub seed: u64,
    /// How many seeds, from `--seed` upwards.
    #[arg(long, default_value_t = 1)]
    pub count: u64,
    /// DCs.
    #[arg(long)]
    pub dcs: Option<u16>,
    /// Engine processes per DC.
    #[arg(long)]
    pub nodes: Option<usize>,
    /// Raft groups per DC.
    #[arg(long)]
    pub groups: Option<u32>,
    /// Keys of the first set.
    #[arg(long)]
    pub keys: Option<u64>,
    /// Keys of the second set.
    #[arg(long)]
    pub second_keys: Option<u64>,
    /// Simulated clients.
    #[arg(long)]
    pub clients: Option<usize>,
    /// Operations per client.
    #[arg(long)]
    pub ops: Option<usize>,
    /// Run without faults.
    #[arg(long)]
    pub no_faults: bool,
    /// At most this many nodes crashed or cut off at once.
    #[arg(long)]
    pub max_out: Option<usize>,
    /// `sync_on_commit` of every engine: on, off (periodic sync), or drawn
    /// per seed.
    #[arg(long, value_enum, default_value_t = SyncMode::Random)]
    pub sync: SyncMode,
    /// Engine memory budget in MiB (engines refuse less than the 1 GiB
    /// floor).
    #[arg(long)]
    pub memory_mib: Option<u64>,
    /// Most bytes one slice writes (small ones make every pass take many).
    #[arg(long)]
    pub slice_step_bytes: Option<u32>,
    /// Outbox entries a group keeps in RAM; the others go to disk (a quarter
    /// of the seeds: 2).
    #[arg(long)]
    pub outbox_ram_cap: Option<u32>,
    /// Run without vshard moves and home moves.
    #[arg(long)]
    pub no_moves: bool,
    /// At most this many moves per run.
    #[arg(long)]
    pub max_moves: Option<u32>,
    /// Run without member changes.
    #[arg(long)]
    pub no_members: bool,
    /// Follow every group's feed with a reader and check it.
    #[arg(long)]
    pub feed: bool,
    /// With `--feed`: several readers, all through one feed relay.
    #[arg(long, requires = "feed")]
    pub relay: bool,
    /// Voters per group, 1 or 3 (every engine's `voters`; 1 makes no
    /// member changes).
    #[arg(long, value_parser = parse_voters)]
    pub voters: Option<Voters>,
    /// Longest workload phase, in simulated ms.
    #[arg(long)]
    pub duration_ms: Option<u64>,
    /// Quiet time after faults stop, before final reads, in simulated ms.
    #[arg(long)]
    pub settle_ms: Option<u64>,
    /// Stop a run after this many events (a livelock guard).
    #[arg(long)]
    pub max_events: Option<u64>,
    /// Crash at a durable step: `POINT:NTH:process` or `POINT:NTH:power`;
    /// repeat for more crashes, armed in order.
    #[arg(long, value_parser = parse_crash_at)]
    pub crash_at: Vec<CrashAt>,
    /// Print every note of every run.
    #[arg(long)]
    pub trace: bool,
    /// Stop at the first failing seed.
    #[arg(long)]
    pub stop: bool,
    /// Share of uploads the helper refuses as with a full queue (with
    /// faults; default 0.02). 0 runs as the library's own seed tests.
    #[arg(long, value_parser = parse_share)]
    pub upload_refusals: Option<f64>,
    /// With faults: a DC's first front door crashes now and then.
    #[arg(long)]
    pub door_faults: bool,
    /// With faults: global discovery goes down now and then.
    #[arg(long)]
    pub discovery_outages: bool,
    /// Most entries of each table learned about other DCs
    /// (`Tune::learned_cap`): small values evict all the time.
    #[arg(long)]
    pub learned_cap: Option<u64>,
    /// Leaders answer no read from a lease (`Tune::read_lease` off).
    #[arg(long)]
    pub no_read_lease: bool,
    /// Every group's follower apply setting, or drawn per group (with
    /// switches during the run) per seed.
    #[arg(long, value_enum, default_value_t = FollowersArg::Random)]
    pub followers: FollowersArg,
    /// Read-only engines per DC, which hold read replicas
    /// (`SimConfig::readers`); left out, 0 to 2 by seed.
    #[arg(long)]
    pub readers: Option<usize>,
    /// Longest pause of a client between two operations, in ms.
    #[arg(long)]
    pub think_ms: Option<u64>,
    /// Operations per client once the cluster is healthy again; one that
    /// gets no answer fails the seed.
    #[arg(long, default_value_t = 0)]
    pub probe_ops: usize,
    /// Share of the attempts (0 to 1) sent to any voter instead of the
    /// leader the client knows.
    #[arg(long, default_value = "0.0", value_parser = parse_share)]
    pub stray: f64,
    /// Every node's clock runs up to this many parts per million slow or
    /// fast.
    #[arg(long, default_value_t = 0)]
    pub drift_ppm: u32,
    /// With faults: processes stand still up to this long.
    #[arg(long, default_value_t = 0)]
    pub pause_ms: u64,
    /// With faults: machines stand still up to this long, their clocks too.
    /// Longer than the read lease outlasts, reads are stale by design unless
    /// it is off (`--no-read-lease`).
    #[arg(long, default_value_t = 0)]
    pub freeze_ms: u64,
    /// With faults: one direction between two nodes, or between a node and
    /// all others, goes silent up to this long.
    #[arg(long, default_value_t = 0)]
    pub stall_ms: u64,
    /// With faults: a node's syncs take up to this much longer for a while.
    #[arg(long, default_value_t = 0)]
    pub slow_sync_ms: u64,
    /// With faults: a node's wall clock jumps by up to this, ahead or
    /// behind, one of a DC at a time.
    #[arg(long, default_value_t = 0)]
    pub wall_step_ms: u64,
    /// With faults: groups are handed from leader to leader.
    #[arg(long)]
    pub transfers: bool,
    /// With faults: a whole DC crashes now and then.
    #[arg(long)]
    pub dc_loss: bool,
    /// Busy engine loops: a turn takes in what arrives in up to this many µs.
    #[arg(long, default_value_t = 0)]
    pub turn_us: u64,
    /// Half of the killed processes come back within this.
    #[arg(long, default_value_t = 0)]
    pub quick_restart_ms: u64,
    /// Member changes replace a voter by an engine that never had the group
    /// (with --nodes above 3).
    #[arg(long)]
    pub fresh_voters: bool,
    /// Engine loops turn busy or quiet, which changes how long batches wait.
    #[arg(long)]
    pub load_flips: bool,
    /// Engines come back from a crash with the other `sync_on_commit` now
    /// and then (three voters).
    #[arg(long)]
    pub sync_changes: bool,
    /// The planner replaces dead engines and evens copies out, in place of
    /// member changes (with --nodes above 3).
    #[arg(long)]
    pub copies: bool,
    /// With --copies: two of a group's three engines die for good at once,
    /// and the group is rescued on the third.
    #[arg(long, requires = "copies")]
    pub rescues: bool,
    /// With --copies: groups have one voter at first, and get to three once
    /// their engines start again with that.
    #[arg(long, requires = "copies")]
    pub grows: bool,
}

/// `--followers` values.
#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum FollowersArg {
    /// Followers keep the log only.
    Off,
    /// Followers apply with spare time.
    Spare,
    /// Followers apply in step.
    Full,
    /// Drawn per group per seed.
    Random,
}

/// `--sync` values.
#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncMode {
    /// Every commit is synced.
    On,
    /// Periodic sync (power losses are injected too).
    Off,
    /// Drawn per seed.
    Random,
}

/// `1` or `3`.
fn parse_voters(s: &str) -> Result<Voters, String> {
    Voters::try_from(s.parse::<u64>().map_err(|_| format!("bad voters {s}"))?)
}

/// A share in `0..=1`.
fn parse_share(s: &str) -> Result<f64, String> {
    let v: f64 = s.parse().map_err(|_| format!("bad share {s}"))?;
    if (0.0..=1.0).contains(&v) {
        Ok(v)
    } else {
        Err(format!("share {s} must be between 0 and 1"))
    }
}

/// `POINT:NTH:process|power`.
fn parse_crash_at(s: &str) -> Result<CrashAt, String> {
    let mut parts = s.split(':');
    let (Some(name), Some(nth), Some(kind), None) = (parts.next(), parts.next(), parts.next(), parts.next()) else {
        return Err("expected POINT:NTH:process|power".into());
    };
    let point = Point::ALL.into_iter().find(|p| format!("{p:?}") == name).ok_or(format!("no crash point {name}"))?;
    let nth = nth.parse().map_err(|_| format!("bad count {nth}"))?;
    let power = match kind {
        "power" => true,
        "process" => false,
        _ => return Err(format!("bad crash kind {kind}")),
    };
    Ok(CrashAt { point, nth, power })
}

/// Notes printed with a failing seed without `--trace`: the first (the
/// knobs) and this many of the last.
const FAILED_NOTES: usize = 30;

/// Violations printed per failing seed.
const SHOWN_VIOLATIONS: usize = 20;

/// Share of uploads refused in runs with faults.
const UPLOAD_REFUSALS: f64 = 0.02;

/// The simulator config of `seed` under `args`.
pub fn config(args: &Args, seed: u64) -> SimConfig {
    let base = SimConfig::default();
    SimConfig {
        seed,
        dcs: args.dcs.unwrap_or(base.dcs),
        nodes: args.nodes.unwrap_or(base.nodes),
        groups: args.groups.unwrap_or(base.groups),
        keys: args.keys.unwrap_or(base.keys),
        second_keys: args.second_keys.unwrap_or(base.second_keys),
        clients: args.clients.unwrap_or(base.clients),
        ops_per_client: args.ops.unwrap_or(base.ops_per_client),
        faults: !args.no_faults,
        max_out: args.max_out.unwrap_or(base.max_out),
        sync_on_commit: match args.sync {
            SyncMode::On => Some(true),
            SyncMode::Off => Some(false),
            SyncMode::Random => None,
        },
        memory_mib: args.memory_mib.unwrap_or(base.memory_mib),
        moves: !args.no_moves,
        max_moves: args.max_moves.unwrap_or(base.max_moves),
        members: !args.no_members,
        duration_ms: args.duration_ms.unwrap_or(base.duration_ms),
        settle_ms: args.settle_ms.unwrap_or(base.settle_ms),
        max_events: args.max_events.unwrap_or(base.max_events),
        crash_at: args.crash_at.clone(),
        voters: args.voters.unwrap_or(base.voters),
        feed: args.feed,
        relay: args.relay,
        door_faults: args.door_faults,
        discovery_outages: args.discovery_outages,
        tune: Tune {
            learned_cap: args.learned_cap.unwrap_or(base.tune.learned_cap),
            slice_step_bytes: args.slice_step_bytes.unwrap_or(base.tune.slice_step_bytes),
            outbox_ram_cap: args.outbox_ram_cap.unwrap_or(if seed % 4 == 0 { 2 } else { base.tune.outbox_ram_cap }),
            read_lease: !args.no_read_lease,
            // A quarter of the seeds: members keep so few entries in RAM
            // that a new leader replays from disk, chunk by chunk.
            log_ram_bytes: if seed % 4 == 2 { 8 << 10 } else { base.tune.log_ram_bytes },
            ..base.tune.clone()
        },
        // With faults, the helper refuses some uploads as with a full queue.
        upload_refusals: if args.no_faults { 0.0 } else { args.upload_refusals.unwrap_or(UPLOAD_REFUSALS) },
        followers: match args.followers {
            FollowersArg::Off => Some(FollowerApply::Off),
            FollowersArg::Spare => Some(FollowerApply::Spare),
            FollowersArg::Full => Some(FollowerApply::Full),
            FollowersArg::Random => None,
        },
        readers: args.readers.unwrap_or((seed % 3) as usize),
        think_ms: args.think_ms.unwrap_or(base.think_ms),
        probe_ops: args.probe_ops,
        stray: args.stray,
        extra: Extra {
            drift_ppm: args.drift_ppm,
            pause_ms: args.pause_ms,
            freeze_ms: args.freeze_ms,
            stall_ms: args.stall_ms,
            slow_sync_ms: args.slow_sync_ms,
            wall_step_ms: args.wall_step_ms,
            transfers: args.transfers,
            dc_loss: args.dc_loss,
            turn_us: args.turn_us,
            quick_restart_ms: args.quick_restart_ms,
            fresh_voters: args.fresh_voters,
            load_flips: args.load_flips,
            sync_changes: args.sync_changes,
            copies: args.copies,
            rescues: args.rescues,
            grows: args.grows,
        },
        ..base
    }
}

/// The `sync_on_commit` the run drew, from its first note.
fn sync_of(notes: &[String]) -> &str {
    let drawn = notes.iter().find_map(|n| n.split_once("config: sync_on_commit=").and_then(|(_, rest)| rest.split(' ').next()));
    match drawn {
        Some("true") => "sync",
        Some("false") => "periodic",
        _ => "unknown",
    }
}

/// The feed reader's part of a seed's line: its records, and any rewinds
/// with the units reloaded after them.
fn feed_note(f: &plinth_sim::FeedStats) -> String {
    match (f.on, f.rewinds) {
        (false, _) => String::new(),
        (true, 0) => format!(", feed {} records", f.records),
        (true, n) => format!(", feed {} records, {n} rewinds, {} reloaded", f.records, f.reloaded),
    }
}

/// The counts of other DCs' tables, when any is not zero (one DC: none).
fn learned_note(l: &plinth_sim::LearnedCounts) -> String {
    if *l == plinth_sim::LearnedCounts::default() {
        return String::new();
    }
    format!(
        ", evicted {} owners {} leaders {} links, {} bounces ({} taught an owner)",
        l.owners_evicted, l.leaders_evicted, l.links_evicted, l.bounces, l.bounce_owners
    )
}

/// The damaged files and lost S3 objects of a seed's line, when there were
/// any.
fn damage_note(b: &BlockStats) -> String {
    if b.damaged + b.lost == 0 {
        return String::new();
    }
    format!(", {} files damaged ({} named, {} healed, {} without a copy), {} objects lost ({} stored again)", b.damaged, b.named, b.healed, b.not_healed, b.lost, b.stored_again)
}

/// The follower and replica reads of a seed's line, when there were any.
fn follower_note(reads: u64, replica_reads: u64, give_ups: (u64, u64)) -> String {
    let mut note = String::new();
    if give_ups != (0, 0) {
        note += &format!(", {} spare copies given up ({} rebuilt)", give_ups.0, give_ups.1);
    }
    if reads > 0 {
        note += &format!(", {reads} follower reads");
    }
    if replica_reads > 0 {
        note += &format!(", {replica_reads} replica reads");
    }
    note
}

/// Print the result `r` of `seed`; true when it passed.
pub fn report(seed: u64, r: &RunResult<KvRecord, KvFinal>, trace: bool, out: &mut impl Write) -> std::io::Result<bool> {
    let h = &r.history;
    if trace {
        for n in &h.notes {
            writeln!(out, "seed {seed}: {n}")?;
        }
    }
    for loss in &h.allowed_losses {
        writeln!(out, "seed {seed}: allowed loss (double power loss, periodic sync): {loss}")?;
    }
    for v in r.allowed.iter().take(SHOWN_VIOLATIONS) {
        writeln!(out, "seed {seed}:   after the allowed loss: {}", v.0)?;
    }
    let sync = sync_of(&h.notes);
    if r.violations.is_empty() {
        let done = |o: &&KvRecord| matches!(o.reply, Some(KvReply::Done { .. }));
        let acked = h.ops.iter().filter(done).count();
        let transfers = h.ops.iter().filter(done).filter(|o| matches!(o.request, KvRequest::Transfer { .. })).count();
        let written = h.finals.values().filter(|f| f.version > 0).count();
        writeln!(
            out,
            "seed {seed}: ok ({sync}, {} ops, {acked} acked writes, {transfers} transfers, keys {}/{} read, {written} written, {} events{}{}{}{}{})",
            h.ops.len(),
            h.finals.len(),
            h.keys.len(),
            r.events,
            feed_note(&r.feed),
            learned_note(&r.learned),
            follower_note(r.follower_reads, r.replica_reads, r.copy_give_ups),
            damage_note(&r.blocks),
            if r.rescues > 0 { format!(", {} rescued", r.rescues) } else { String::new() }
        )?;
        return Ok(true);
    }
    writeln!(out, "seed {seed}: FAILED ({sync}, {} violations)", r.violations.len())?;
    for v in r.violations.iter().take(SHOWN_VIOLATIONS) {
        writeln!(out, "  {}", v.0)?;
    }
    if !trace {
        let tail = h.notes.len().saturating_sub(FAILED_NOTES).max(1).min(h.notes.len());
        for n in h.notes.iter().take(1).chain(&h.notes[tail..]) {
            writeln!(out, "  note: {n}")?;
        }
    }
    Ok(false)
}

/// Run every seed of `args`, printing as each ends. Returns the failing
/// seeds.
pub fn sweep(args: &Args, out: &mut impl Write) -> std::io::Result<Vec<u64>> {
    let mut failed = Vec::new();
    for seed in args.seed..args.seed.saturating_add(args.count) {
        let r = plinth_sim::kv::run(config(args, seed));
        if !report(seed, &r, args.trace, out)? {
            failed.push(seed);
            if args.stop {
                break;
            }
        }
        out.flush()?;
    }
    Ok(failed)
}

/// The whole command: parse `argv`, sweep, print the summary. Returns the
/// exit status: 0 when every seed passed, 1 when any failed, 2 for bad
/// flags or output that could not be written.
pub fn cli(argv: impl IntoIterator<Item = impl Into<OsString> + Clone>, out: &mut impl Write) -> u8 {
    let args = match Args::try_parse_from(argv) {
        Ok(a) => a,
        Err(e) => {
            let _ = e.print();
            return if e.use_stderr() { 2 } else { 0 };
        }
    };
    if args.voters == Some(Voters::ONE) && args.sync == SyncMode::Off {
        // The engine refuses periodic sync with one voter.
        let _ = writeln!(out, "--voters 1 needs --sync on (or random, which then syncs on commit)");
        return 2;
    }
    let summary = sweep(&args, out).and_then(|failed| {
        if failed.is_empty() {
            writeln!(out, "all {} seeds passed", args.count)?;
        } else {
            writeln!(out, "{} of {} seeds failed: {failed:?}", failed.len(), args.count)?;
            writeln!(out, "replay one with --seed N --count 1 --trace and the same other flags")?;
        }
        Ok(failed.is_empty())
    });
    match summary {
        Ok(true) => 0,
        Ok(false) => 1,
        Err(_) => 2,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_sim::history::{History, Violation};

    #[test]
    fn crash_at_parses_and_refuses() {
        let c = parse_crash_at("LogSync:3:power").expect("parses");
        assert_eq!((c.point, c.nth, c.power), (Point::LogSync, 3, true));
        assert!(!parse_crash_at("LogAppend:1:process").expect("parses").power);
        assert!(parse_crash_at("LogSync:3").is_err());
        assert!(parse_crash_at("NoSuchPoint:1:power").is_err());
        assert!(parse_crash_at("LogSync:x:power").is_err());
        assert!(parse_crash_at("LogSync:1:reboot").is_err());
    }

    #[test]
    fn left_out_knobs_keep_the_default_config() {
        let args = Args::try_parse_from(["plinth-sim", "--seed", "7"]).expect("parses");
        let (cfg, base) = (config(&args, 7), SimConfig { seed: 7, upload_refusals: UPLOAD_REFUSALS, followers: None, readers: 1, ..SimConfig::default() });
        assert_eq!(format!("{cfg:?}"), format!("{base:?}"));
        let args = Args::try_parse_from(["plinth-sim", "--no-faults"]).expect("parses");
        assert_eq!(config(&args, 1).upload_refusals, 0.0, "no refusals without faults");
        let args = Args::try_parse_from(["plinth-sim", "--upload-refusals", "0"]).expect("parses");
        assert_eq!(config(&args, 1).upload_refusals, 0.0, "as the library's seed tests");
        let args = Args::try_parse_from(["plinth-sim", "--door-faults", "--discovery-outages", "--learned-cap", "3"]).expect("parses");
        let cfg = config(&args, 1);
        assert!(cfg.door_faults && cfg.discovery_outages);
        assert_eq!(cfg.tune, Tune { learned_cap: 3, ..SimConfig::default().tune });
        let args = Args::try_parse_from(["plinth-sim", "--slice-step-bytes", "64"]).expect("parses");
        assert_eq!(config(&args, 1).tune, Tune { slice_step_bytes: 64, ..SimConfig::default().tune });
        assert_eq!(config(&args, 4).tune.outbox_ram_cap, 2);
        let args = Args::try_parse_from(["plinth-sim", "--outbox-ram-cap", "9"]).expect("parses");
        assert_eq!(config(&args, 4).tune.outbox_ram_cap, 9);
        let args = Args::try_parse_from(["plinth-sim", "--no-read-lease"]).expect("parses");
        assert_eq!(config(&args, 1).tune, Tune { read_lease: false, ..SimConfig::default().tune });
        let args = Args::try_parse_from(["plinth-sim", "--feed"]).expect("parses");
        assert!(config(&args, 1).feed);
        assert!(!config(&args, 1).relay);
        let args = Args::try_parse_from(["plinth-sim", "--feed", "--relay"]).expect("parses");
        assert!(config(&args, 1).relay);
        assert!(Args::try_parse_from(["plinth-sim", "--relay"]).is_err(), "the relay serves the feed readers");
        let args = Args::try_parse_from(["plinth-sim", "--sync", "on", "--no-moves", "--nodes", "5", "--voters", "1"]).expect("parses");
        let cfg = config(&args, 1);
        assert_eq!((cfg.sync_on_commit, cfg.moves, cfg.nodes, cfg.members, cfg.voters), (Some(true), false, 5, true, Voters::ONE));
        let args = Args::try_parse_from(["plinth-sim", "--followers", "spare"]).expect("parses");
        assert_eq!(config(&args, 1).followers, Some(FollowerApply::Spare));
        assert_eq!(follower_note(0, 0, (0, 0)), "");
        assert_eq!(follower_note(3, 0, (0, 0)), ", 3 follower reads");
        assert_eq!(follower_note(3, 2, (0, 0)), ", 3 follower reads, 2 replica reads");
        assert_eq!(follower_note(3, 0, (2, 1)), ", 2 spare copies given up (1 rebuilt), 3 follower reads");
        assert_eq!(config(&args, 9).readers, 0, "drawn by seed");
        let args = Args::try_parse_from(["plinth-sim", "--readers", "2"]).expect("parses");
        assert_eq!(config(&args, 9).readers, 2);
    }

    #[test]
    fn one_voter_with_periodic_sync_is_refused() {
        let mut out = Vec::new();
        assert_eq!(cli(["plinth-sim", "--voters", "1", "--sync", "off"], &mut out), 2);
        assert!(String::from_utf8_lossy(&out).contains("--voters 1 needs --sync on"));
    }

    #[test]
    fn bad_flags_exit_2() {
        assert_eq!(cli(["plinth-sim", "--no-such-flag"], &mut Vec::new()), 2);
        assert_eq!(cli(["plinth-sim", "--sync", "sometimes"], &mut Vec::new()), 2);
        assert_eq!(cli(["plinth-sim", "--voters", "2"], &mut Vec::new()), 2);
    }

    #[test]
    fn out_of_range_shares_exit_2() {
        for argv in [
            &["plinth-sim", "--stray", "1.5"][..],
            &["plinth-sim", "--stray", "inf"][..],
            &["plinth-sim", "--stray", "NaN"][..],
            &["plinth-sim", "--stray=-0.1"][..],
            &["plinth-sim", "--upload-refusals", "1.5"][..],
            &["plinth-sim", "--upload-refusals", "inf"][..],
            &["plinth-sim", "--upload-refusals", "NaN"][..],
            &["plinth-sim", "--upload-refusals=-0.1"][..],
        ] {
            assert!(Args::try_parse_from(argv).is_err(), "{argv:?} must fail parsing");
            assert_eq!(cli(argv, &mut Vec::new()), 2, "{argv:?} must exit 2");
        }
        for argv in [
            &["plinth-sim", "--stray", "0"][..],
            &["plinth-sim", "--stray", "1"][..],
            &["plinth-sim", "--upload-refusals", "0"][..],
            &["plinth-sim", "--upload-refusals", "1"][..],
        ] {
            assert!(Args::try_parse_from(argv).is_ok(), "{argv:?} must parse");
        }
    }

    #[test]
    fn rescues_requires_copies() {
        assert!(Args::try_parse_from(["plinth-sim", "--rescues"]).is_err(), "--rescues needs --copies");
        assert_eq!(cli(["plinth-sim", "--rescues"], &mut Vec::new()), 2);
        let args = Args::try_parse_from(["plinth-sim", "--copies", "--rescues"]).expect("parses");
        let cfg = config(&args, 1);
        assert!(cfg.extra.copies && cfg.extra.rescues);
    }

    /// A seed's line names what other DCs' tables evicted, only when any
    /// count is not zero (one DC never has one).
    #[test]
    fn learned_counts_show_only_when_not_zero() {
        assert_eq!(learned_note(&Default::default()), "");
        let l = plinth_sim::LearnedCounts { owners_evicted: 1, leaders_evicted: 2, links_evicted: 3, bounces: 4, bounce_owners: 5 };
        assert_eq!(learned_note(&l), ", evicted 1 owners 2 leaders 3 links, 4 bounces (5 taught an owner)");
    }

    #[test]
    fn a_failing_seed_prints_its_violations_and_notes() {
        let history = History::<KvRecord, KvFinal> {
            notes: vec!["t=0ms config: sync_on_commit=false memory_mib=1024".into(), "t=5ms crash 1".into()],
            ..Default::default()
        };
        let r = RunResult {
            seed: 9,
            history,
            violations: vec![Violation("k1: acked put at version 2 lost (final 1)".into())],
            allowed: Vec::new(),
            events: 0,
            blocks: Default::default(),
            points: Default::default(),
            files: Default::default(),
            cache: (0, 0),
            feed: Default::default(),
            learned: Default::default(),
            follower_reads: 0,
            replica_reads: 0,
            copy_give_ups: (0, 0),
            rescues: 0,
        };
        let mut out = Vec::new();
        assert!(!report(9, &r, false, &mut out).expect("written"));
        let text = String::from_utf8(out).expect("utf8");
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines[0], "seed 9: FAILED (periodic, 1 violations)");
        assert_eq!(lines[1], "  k1: acked put at version 2 lost (final 1)");
        assert_eq!(lines[2], "  note: t=0ms config: sync_on_commit=false memory_mib=1024");
        assert_eq!(lines[3], "  note: t=5ms crash 1");
    }

    /// Runs cut off before their final reads fail: exit status 1, the
    /// failing seeds in the summary, and `--stop` ends at the first.
    #[test]
    fn failing_seeds_exit_1_and_stop_ends_the_sweep() {
        let sweep = |stop: bool| {
            let mut argv = vec!["plinth-sim", "--count", "2", "--max-events", "2000"];
            if stop {
                argv.push("--stop");
            }
            let mut out = Vec::new();
            let status = cli(argv, &mut out);
            (status, String::from_utf8(out).expect("utf8"))
        };
        let (status, text) = sweep(false);
        assert_eq!(status, 1, "{text}");
        assert!(text.lines().any(|l| l.starts_with("seed 1: FAILED (")), "{text}");
        assert!(text.lines().any(|l| l.starts_with("seed 2: FAILED (")), "{text}");
        assert!(text.lines().any(|l| l.ends_with(": no final read")), "{text}");
        assert!(text.contains("2 of 2 seeds failed: [1, 2]\nreplay one with --seed N --count 1 --trace"), "{text}");
        let (status, text) = sweep(true);
        assert_eq!(status, 1, "{text}");
        assert!(!text.contains("seed 2:"), "{text}");
        assert!(text.contains("1 of 2 seeds failed: [1]"), "{text}");
    }

    /// Two real seeds through the command: one ok line each, the summary,
    /// exit status 0.
    #[test]
    fn two_seeds_pass_with_one_line_each() {
        let mut out = Vec::new();
        assert_eq!(cli(["plinth-sim", "--seed", "1", "--count", "2"], &mut out), 0);
        let text = String::from_utf8(out).expect("utf8");
        let lines: Vec<&str> = text.lines().filter(|l| !l.contains("allowed loss")).collect();
        assert_eq!(lines.len(), 3, "{text}");
        for (line, seed) in lines[..2].iter().zip(1..) {
            let ok = format!("seed {seed}: ok (");
            assert!(line.starts_with(&ok) && line.contains("acked writes") && line.contains(" read, "), "{line}");
        }
        assert_eq!(lines[2], "all 2 seeds passed");
    }

    /// Sim seed 1555 (periodic sync): two power losses 15 s apart, the
    /// third member reachable. A member that lost a committed entry won
    /// once the only member holding it, removed by that very entry, had
    /// refused it (vendor/raft-lost-tail-longer-log.md, and
    /// `removed_and_ahead` in crates/node/src/group.rs).
    #[test]
    fn seed_1555_keeps_the_entry_only_a_removed_member_held() {
        let mut out = Vec::new();
        let status = cli(["plinth-sim", "--seed", "1555", "--sync", "off"], &mut out);
        assert_eq!(status, 0, "{}", String::from_utf8_lossy(&out));
    }

    /// One late reader has not received its first records for a group
    /// when the three seconds of silence elapse. A pending storage read
    /// takes five seconds to time out before the relay gets them.
    #[test]
    fn feed_drain_waits_for_the_last_reader_in_seed_840807072() {
        let args = Args::try_parse_from(["plinth-sim", "--feed", "--relay"]).unwrap();
        let mut cfg = config(&args, 840807072);
        cfg.tune.snapshot_interval_ms = 10_000;
        let r = plinth_sim::kv::run(cfg);
        assert!(r.violations.is_empty(), "{:?}", r.violations);
        assert!(r.feed.on && r.feed.records > 0);
    }

    /// Sim seed 1460 (periodic sync, a feed reader through relays): a member
    /// holding its own removal unapplied led and committed an entry with
    /// the old quorum; the voter that helped lost it to a power loss and
    /// won with every vote of the new configuration, neither holding it
    /// (vendor/raft-lost-tail.md, rule 8). Later timing changes made the
    /// seed pass before the fix as well; the raft cases in
    /// crates/node/src/lost_tail_tests.rs hold the failure.
    #[test]
    fn seed_1460_keeps_the_entry_a_removed_member_committed() {
        let mut out = Vec::new();
        let status = cli(["plinth-sim", "--seed", "1460", "--voters", "3", "--sync", "off", "--feed", "--relay"], &mut out);
        assert_eq!(status, 0, "{}", String::from_utf8_lossy(&out));
    }

    /// The same seed prints the same output (every note too) and exit
    /// status twice.
    #[test]
    fn a_seed_replays_to_the_same_output() {
        let once = || {
            let mut out = Vec::new();
            let status = cli(["plinth-sim", "--seed", "5", "--trace"], &mut out);
            (status, String::from_utf8(out).expect("utf8"))
        };
        let first = once();
        assert!(first.1.lines().count() > 10, "{}", first.1);
        assert_eq!(first, once());
    }
}
