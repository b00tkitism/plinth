//! Process configuration (TOML file, loaded by the runtime).

use crate::limits;
use crate::{DcId, GroupId, NodeId};
use serde::{Deserialize, Serialize};

/// Smallest supported `memory_mib`: engines
/// run with 2 GiB and more, and nothing is tuned or tested below 1 GiB.
pub const MEMORY_MIB_MIN: u64 = 1024;

/// One engine process.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EngineConfig {
    /// This process. In the file, its number inside its DC (TOML integers
    /// stop below 2^63, and a node id of DC 32,768 or above is past that);
    /// `EngineConfig::with_node_id` makes it the id (`NodeId::in_dc`).
    pub node: NodeId,
    /// This DC.
    pub dc: DcId,
    /// Data directory (all file paths are relative to it).
    pub data_dir: String,
    /// CPU core to pin to.
    pub core: Option<usize>,
    /// Client listener "host:port".
    pub client_addr: String,
    /// Peer listener "host:port". Others connect to the address its helper
    /// names (`engine_peer_addr` there), so this one may be a wildcard.
    pub peer_addr: String,
    /// Control listener for the local helper, must be loopback.
    pub control_addr: String,
    /// Durability: `true` = fdatasync before acknowledging (default).
    /// `false` = sync every `periodic_sync_ms`, for disks without power-loss
    /// protection: what it guarantees and may lose is in docs/DESIGN.md.
    #[serde(default = "default_true")]
    pub sync_on_commit: bool,
    /// Used only when `sync_on_commit` is false.
    #[serde(default = "default_periodic_sync_ms")]
    pub periodic_sync_ms: u64,
    /// Voters per raft group, 1 or 3 (default). One value per cluster: the
    /// engine refuses a group of another size. What 1 voter may lose is in
    /// docs/DESIGN.md.
    #[serde(default)]
    pub voters: Voters,
    // CONTRACT: added (periodic sync).
    /// This machine boot, set by the runtime from
    /// `/proc/sys/kernel/random/boot_id` (not read from the file). A log
    /// last opened in another boot may have lost unsynced writes to a
    /// power loss; a process crash keeps them.
    #[serde(skip)]
    pub boot_id: u64,
    /// Memory budget for this process in MiB; at least
    /// `MEMORY_MIB_MIN`.
    pub memory_mib: u64,
    // CONTRACT: added (read replicas).
    /// A read-only engine: it holds only read replicas (raft learners of
    /// groups of its own DC that apply and serve reads), never a voter.
    #[serde(default)]
    pub read_only: bool,
    /// Tunables; every field has a default.
    #[serde(default)]
    pub tune: Tune,
    /// In-process load mode (benchmarks only); absent = normal engine.
    #[serde(default)]
    pub load: Option<LoadConfig>,
}

impl EngineConfig {
    /// The configuration as read from a file, with `node` (the node's
    /// number inside `dc`) made the node's id; refused if out of range.
    pub fn with_node_id(mut self) -> Result<Self, String> {
        self.dc.check()?;
        self.node = NodeId::in_dc(self.dc, self.node.0).ok_or_else(|| format!("node = {}: the node's number inside its DC, 1 to 2^48 - 1", self.node.0))?;
        Ok(self)
    }
}

/// Voters of every raft group in a cluster: 3 (the default), or 1 for no
/// replication (dev boxes, small installs, data that can be rebuilt). No
/// other value loads.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u64", into = "u64")]
pub struct Voters(u8);

impl Voters {
    /// No replication: the lone voter is its own quorum.
    pub const ONE: Voters = Voters(1);
    /// Three replicas, committed on two.
    pub const THREE: Voters = Voters(3);

    /// The count.
    pub fn get(self) -> usize {
        usize::from(self.0)
    }
}

impl Default for Voters {
    fn default() -> Self {
        Self::THREE
    }
}

impl TryFrom<u64> for Voters {
    type Error = String;

    fn try_from(n: u64) -> Result<Self, String> {
        match n {
            1 => Ok(Self::ONE),
            3 => Ok(Self::THREE),
            _ => Err(format!("voters = {n} is not supported: a group has 1 or 3 voters")),
        }
    }
}

impl From<Voters> for u64 {
    fn from(v: Voters) -> u64 {
        u64::from(v.0)
    }
}

/// In-process load mode: the engine feeds requests into itself as a local
/// client (no client TCP; Raft still replicates over the network), to keys
/// of groups it leads, and prints one `LOAD result` line at the end.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LoadConfig {
    /// What to send.
    pub op: LoadOp,
    /// Requests in flight.
    pub concurrency: u32,
    /// Wait after the engine first leads a serving group with an active
    /// vshard, before any request.
    pub start_delay_secs: u64,
    /// Requests sent but not measured, after the delay.
    pub warmup_secs: u64,
    /// Measured time, after the warm-up.
    pub duration_secs: u64,
    /// Keys of the first set, ids 1..=keys (`paired` writes: sources and
    /// destinations).
    pub keys: u64,
    /// Keys of the second set, ids 1..=second_keys (`single` writes).
    pub second_keys: u64,
    /// Payload size of every write.
    pub value_bytes: usize,
    /// Seed for key choice and random ids.
    pub seed: u64,
}

impl Default for LoadConfig {
    fn default() -> Self {
        Self {
            op: LoadOp::Single,
            concurrency: 256,
            start_delay_secs: 0,
            warmup_secs: 5,
            duration_secs: 30,
            keys: 1_000_000,
            second_keys: 10_000,
            value_bytes: 100,
            seed: 1,
        }
    }
}

/// The request kind of the load mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum LoadOp {
    /// A write to one key of the second set, with no destination.
    Single,
    /// A write to a key of the first set with another key of that set as
    /// its destination.
    Paired,
}

impl LoadOp {
    /// The config spelling.
    pub fn name(self) -> &'static str {
        match self {
            LoadOp::Single => "single",
            LoadOp::Paired => "paired",
        }
    }
}

fn default_true() -> bool {
    true
}
fn default_periodic_sync_ms() -> u64 {
    10
}

/// Tunables.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Tune {
    /// A batch closes after this many microseconds, or at
    /// `batch_close_bytes`. A batch that opens while the leader has none of
    /// its own in flight (proposed and not yet applied) closes at once and
    /// does not wait this long; one that opens behind a batch in flight
    /// waits for this time or the size.
    pub batch_close_us: u64,
    // CONTRACT: added (load-adaptive waits).
    /// `batch_close_us` while the engine's loop is busy (`Input::Load`).
    /// Then commands wait for the loop anyway, and fewer, fuller rounds
    /// leave it more time.
    pub batch_close_busy_us: u64,
    /// A batch closes at this many bytes, or after `batch_close_us`. Also
    /// the most one append to a follower carries; at most
    /// `limits::BATCH_CLOSE_MAX`.
    pub batch_close_bytes: usize,
    /// Log segment file size.
    pub log_segment_bytes: u64,
    // CONTRACT: per-log RAM budget.
    /// RAM budget of one group member's Raft log: its newest entries plus
    /// the cache of entries read back from disk for slow followers. Entries
    /// raft still reads synchronously (above the applied index) are kept even
    /// past it. An engine uses this times the group members it hosts.
    pub log_ram_bytes: usize,
    // CONTRACT: slices replace the hot window.
    /// A warm slice is proposed this often: entries stay in RAM at most
    /// about this long after commit...
    pub slice_ms: u64,
    /// ...or sooner, once this many bytes of entries wait in RAM.
    pub slice_bytes: u64,
    /// One slice writes about this many bytes of units at most, so its
    /// apply stays short; what is left goes in the next slice, a tick later
    /// (at once while `slice_bytes` wait). A closing slice (snapshot) writes
    /// everything. A group setting (`GroupTune`): every replica cuts at the
    /// same place.
    pub slice_step_bytes: u32,
    // CONTRACT: the read cache (node, one per engine).
    /// Byte budget of the engine's read cache.
    pub cache_mib: u64,
    /// Newest entries cached per hot key.
    pub cache_entries: u32,
    /// A key is hot after this many tracked reads...
    pub hot_reads: u32,
    /// ...within this window (leader-local, not logged).
    pub hot_read_window_ms: u64,
    /// Most keys whose reads are tracked at once per group leader
    /// (~64 B each); 0 turns read tracking (and so hot keys) off.
    pub hot_read_keys_max: u32,
    /// Dedup window (retries within it get the first reply).
    pub dedup_window_ms: u64,
    /// Slices write the engine's feed records (`ReadFeed`). A group
    /// setting (`GroupTune::feed`), so every replica writes the same bytes.
    pub feed: bool,
    /// Update window served at all.
    pub update_window_ms: u64,
    /// Snapshot interval. A new leader replays the log since the last
    /// snapshot, so this bounds the replay part of a takeover (default 60 s;
    /// 10 s waits for S3 on its own machine). After becoming leader a
    /// group can start its first periodic snapshot up to one eighth of
    /// the interval early (at most 10 s) to spread work after a restart.
    /// This needs a window at least as long as a regular slice period.
    /// Later snapshots normally write only the changed keys.
    pub snapshot_interval_ms: u64,
    /// RAM for one group's units when its engine keeps a RAM cache
    /// (`Unit::EVICT`): clean units past it leave RAM and are read back
    /// from the snapshot files when a step needs them; dirty units past it
    /// make the next snapshot due at once. 0: no bound.
    pub units_ram_mib: u64,
    // CONTRACT: 7 days: older segments
    // are folded into blocks.
    /// Warm window on local disk.
    pub warm_window_ms: u64,
    /// How long a change-stream cursor that does not move, or a copy in another
    /// DC that takes no entries, holds back the trimming of the log.
    pub cursor_cap_ms: u64,
    /// Admission budget (predicted queue wait).
    pub admission_budget_ms: u64,
    /// While even the fastest client write of an interval takes this much
    /// longer from decode to apply than the fastest of the last 100 intervals
    /// (what a write takes with no queue), a growing share of client writes is
    /// refused; 0 turns that check off.
    pub admission_target_ms: u64,
    /// The interval of that check.
    pub admission_interval_ms: u64,
    // CONTRACT: default 100 -> 50 ms (item 30, failover): the raft tick is
    // half of it, and leases need a heartbeat well inside the election.
    /// Raft heartbeat interval.
    pub heartbeat_ms: u64,
    // CONTRACT: default 1,000 -> 300 ms (item 30, failover).
    // A leader turn longer than this less a heartbeat starts a false
    // election.
    /// Raft election timeout (minimum; randomized up to 2x).
    pub election_ms: u64,
    // CONTRACT: added (1.6).
    /// Leaders answer reads from their read lease, which trusts the
    /// machine's clock. Turn it off where that clock can stand still while
    /// other machines run on: a virtual machine that may be paused or
    /// live-migrated. Every read then waits for a round to the followers.
    pub read_lease: bool,
    // CONTRACT: added (periodic sync).
    /// With `sync_on_commit = false`: how long a member restarted after a
    /// power loss, which may have lost writes it acknowledged, waits to
    /// catch up with a leader before its vote counts in full anyway, once
    /// another member that lost its tail answered it. Longer
    /// than a member restart or a partition should take; past it, writes
    /// acked in the last `periodic_sync_ms` before two members lost power
    /// may be lost, and the member reports it (`GroupStatus::tail_unguarded`).
    pub lost_tail_grace_ms: u64,
    // CONTRACT: added (periodic sync).
    /// The same when no other member that lost its tail answered it, or when
    /// it knows that it lost writes (its log was damaged): the members
    /// holding them may only be away, so it waits much longer (an operator
    /// should bring them back first).
    pub lost_tail_alone_ms: u64,
    // CONTRACT: replaces `outbox_cap_per_dst` (100,000 for each destination).
    /// Outbox entries a group keeps in RAM, whatever their destinations and
    /// whether they are sequenced or held; past it the longest lists move to
    /// disk at the next slice. 16,384 are about 4 MB.
    pub outbox_ram_cap: u32,
    /// Outbox entries per destination on disk before new sends to it are
    /// refused with `RetryLater` (disk safety bound).
    pub outbox_disk_cap_per_dst: u64,
    // CONTRACT: default 8 -> 32: 8 was set against worker
    // storms from statx, punted sends and tmpfs reads, all since removed.
    /// Most io_uring worker threads (io-wq "bounded" pool) of the engine
    /// process's ring (one ring per process): file work the kernel cannot
    /// finish inline (fsync, open with create, rename, unlink, buffered
    /// writes on some file systems). Every group's WAL sync takes one while
    /// it runs, so this bounds the syncs in flight across the process's
    /// groups. 0 = kernel default (min(ring entries, 4 x CPUs)).
    pub iowq_bounded_workers: u32,
    /// Most io-wq "unbounded" workers (blocking work on sockets and other
    /// non-regular files; the runtime's socket ops normally need none).
    /// 0 = kernel default (RLIMIT_NPROC).
    pub iowq_unbounded_workers: u32,
    // CONTRACT: added (2026-12-11).
    /// Most client connections open at once; one more is closed at its
    /// accept, so a flood of them cannot take the descriptors logs and
    /// reads need. 0 = a quarter of the open file limit.
    pub client_conns_max: u32,
    /// A connection's queued sends wait up to this many microseconds for
    /// more frames, so one `sendmsg` carries more of them; they go at once
    /// when the queue fills a send (256 KiB or 64 buffers) or the
    /// connection closes. 0 = sent at the end of every loop turn.
    pub send_coalesce_us: u64,
    // CONTRACT: added. Read by the leader only (due rule, job limits), never by
    // apply, so replicas need not agree on them.
    /// A key is due for a reindex (its block folded again with its slice
    /// runs) once it has this many slice runs...
    pub reindex_runs: u32,
    /// ...or once its oldest slice run is this old.
    pub reindex_ms: u64,
    /// A block's head region (head record and open pages) stays under this.
    pub block_head_max: u32,
    /// A block page is sealed at this size.
    pub block_page_max: u32,
    // CONTRACT: added. Leader-only, like the fields
    // above: it only changes how the helper writes new block files.
    /// Sealed block pages (cold data, written by the helper's reindex) are
    /// stored LZ4-packed when that saves an eighth or more. Head regions,
    /// slice runs and warm segments are never packed. Default on (to be
    /// confirmed by the read-latency benchmark).
    pub block_compress: bool,
    // CONTRACT: added (liveness GC).
    // Leader-only, like the fields above.
    /// A block file no key refers to is listed for deletion this long after
    /// (reads in flight restart or fetch from S3). Under an hour: dead files
    /// leave the list an hour after they died.
    pub gc_grace_ms: u64,
    // CONTRACT: added. Leader-only.
    /// The keys whose slice runs hold the warm floor
    /// (`State::warm_floor`) are due for a reindex once that run is this
    /// old, so old segments free in minutes, not after `reindex_ms`.
    pub warm_hold_ms: u64,
    /// A link to a node of another DC with nothing sent for this long is
    /// closed; its address stays, and the next send opens it again
    /// (docs/SCALE.md, "Links"). Simulated worlds set it short.
    pub learned_idle_ms: u64,
    /// Most entries of each table of what this process learned about other
    /// DCs (vshard owners, group leaders, DCs; links follow the DCs), below
    /// what `memory_mib` gives; 0 (the default) = by `memory_mib` only.
    /// Simulated worlds set it tiny, so evicted entries are exercised.
    pub learned_cap: u64,
    // CONTRACT: added (follower apply, plinth 1.4).
    /// A follower's copy of a group's state (`GroupTune::followers`) that
    /// has more than this many bytes of committed log not applied when a
    /// trim needs it past them is dropped (the follower keeps the log
    /// only) and rebuilt from a snapshot later: the log is never kept,
    /// and never grows, for a lagging copy.
    pub follower_lag_bytes: u64,
    // CONTRACT: added (spare copies, plinth 1.5).
    /// A spare-time follower copy (`FollowerApply::Spare`) whose oldest
    /// entry not applied is older than this many milliseconds is dropped:
    /// it serves no read, and the CPU it would need is not there. It is
    /// built again only from spare time, after 2 to 20 times this (a
    /// minute to ten by default, doubling with each give-up).
    pub follower_give_up_ms: u64,
    // CONTRACT: added (read replicas, plinth 1.4).
    /// Frames between a group's leader and its read replicas (appends,
    /// their answers, `Follow`) wait up to this many milliseconds, so one
    /// send per link carries those of every group and many loop turns.
    /// Elections never wait for it, nor a replica's read: the leader's
    /// answer to its read index sends what was held for it at once.
    /// 0 = sent every loop turn.
    pub replica_flush_ms: u64,
}

impl Default for Tune {
    fn default() -> Self {
        Self {
            batch_close_us: 500,
            batch_close_busy_us: 1_000,
            batch_close_bytes: 1 << 20,
            log_segment_bytes: 256 << 20,
            log_ram_bytes: 8 << 20,
            slice_ms: 1_000,
            slice_bytes: 4 << 20,
            slice_step_bytes: 256 << 10,
            cache_mib: 1_024,
            cache_entries: 50,
            hot_reads: 3,
            hot_read_window_ms: 10 * 60_000,
            hot_read_keys_max: 65_536,
            // CONTRACT: 1 h.
            dedup_window_ms: 60 * 60_000,
            feed: true,
            update_window_ms: 7 * limits::DAY_MS,
            snapshot_interval_ms: 60_000,
            units_ram_mib: 0,
            warm_window_ms: 7 * limits::DAY_MS,
            cursor_cap_ms: 7 * limits::DAY_MS,
            admission_budget_ms: 50,
            admission_target_ms: 10,
            admission_interval_ms: 100,
            heartbeat_ms: 50,
            election_ms: 300,
            read_lease: true,
            lost_tail_grace_ms: 10_000,
            lost_tail_alone_ms: 600_000,
            outbox_ram_cap: 16_384,
            outbox_disk_cap_per_dst: 10_000_000,
            iowq_bounded_workers: 32,
            iowq_unbounded_workers: 4,
            client_conns_max: 0,
            send_coalesce_us: 0,
            reindex_runs: 32,
            reindex_ms: limits::DAY_MS,
            block_head_max: 32 << 10,
            block_page_max: 16 << 10,
            block_compress: true,
            gc_grace_ms: 10 * 60_000,
            warm_hold_ms: 10 * 60_000,
            learned_idle_ms: 60_000,
            learned_cap: 0,
            follower_lag_bytes: 64 << 20,
            follower_give_up_ms: 30_000,
            replica_flush_ms: 2,
        }
    }
}

// CONTRACT: added (settings `apply` reads travel in the log).
/// The settings `apply` reads: carried in the log by
/// `Command::SetGroupTune` so every replica switches at the same log index
///. Node-side settings (timers, I/O, cache) stay in `Tune`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupTune {
    /// `Tune::dedup_window_ms`.
    pub dedup_window_ms: u64,
    /// `Tune::outbox_ram_cap`.
    pub outbox_ram_cap: u32,
    /// `Tune::outbox_disk_cap_per_dst`.
    pub outbox_disk_cap_per_dst: u64,
    /// `Tune::feed`.
    pub feed: bool,
    /// `Tune::slice_step_bytes`.
    pub slice_step_bytes: u32,
    /// Whether the group's followers apply its log. Set per group by
    /// `Admin::SetFollowers`; not a node setting (`of` leaves it `Off`).
    pub followers: FollowerApply,
    /// Read replicas the group wants: learners on read-only engines of its
    /// DC that apply its log and serve reads (the planner places them).
    /// Set per group by `Admin::SetReplicas`; not a node setting.
    pub replicas: u8,
}

/// Whether a group's followers apply its log, so they can answer reads.
/// The leader always applies; learners and groups of evicting engines
/// never apply on followers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum FollowerApply {
    /// Followers keep the log only.
    #[default]
    Off,
    /// Followers apply only with spare CPU: the process's own inputs come
    /// first. Under peak load a follower falls behind and reads it cannot
    /// serve go to the leader.
    Spare,
    /// Every voter applies in step with the leader.
    Full,
}

impl FollowerApply {
    /// The name used in configs and tools.
    pub fn name(self) -> &'static str {
        match self {
            FollowerApply::Off => "off",
            FollowerApply::Spare => "spare",
            FollowerApply::Full => "full",
        }
    }

    /// Parse [`Self::name`].
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "off" => Some(FollowerApply::Off),
            "spare" => Some(FollowerApply::Spare),
            "full" => Some(FollowerApply::Full),
            _ => None,
        }
    }
}

/// The one voter that keeps a copy of `group`'s state when its followers
/// apply with spare time (`FollowerApply::Spare`): of the voters other
/// than `leader`, the one whose `place` is lowest. Every member and every
/// client computes it from the same voters and leader, so it moves only
/// when the leadership moves onto or off it. `None`: no other voter.
pub fn spare_holder(group: GroupId, voters: impl IntoIterator<Item = NodeId>, leader: NodeId) -> Option<NodeId> {
    voters.into_iter().filter(|n| *n != leader).min_by_key(|n| (place(group, *n), n.0))
}

/// A fixed mix of a group and a node (splitmix64): the same on every
/// process and build, unlike a seeded hasher, and spread evenly, so each
/// voter holds about as many groups' copies as the others.
fn place(group: GroupId, node: NodeId) -> u64 {
    let mut z = group.0.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ node.0;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

impl GroupTune {
    /// The group settings of a node config.
    pub fn of(t: &Tune) -> Self {
        Self {
            dedup_window_ms: t.dedup_window_ms,
            outbox_ram_cap: t.outbox_ram_cap,
            outbox_disk_cap_per_dst: t.outbox_disk_cap_per_dst,
            feed: t.feed,
            slice_step_bytes: t.slice_step_bytes,
            followers: FollowerApply::Off,
            replicas: 0,
        }
    }

    /// True if every value is usable: none is 0.
    pub fn valid(&self) -> bool {
        self.zero().is_none()
    }

    /// The first setting that is 0 and must not be, if any.
    pub fn zero(&self) -> Option<&'static str> {
        let settings = [
            ("dedup_window_ms", self.dedup_window_ms),
            ("outbox_ram_cap", self.outbox_ram_cap.into()),
            ("outbox_disk_cap_per_dst", self.outbox_disk_cap_per_dst),
            ("slice_step_bytes", self.slice_step_bytes.into()),
        ];
        settings.into_iter().find(|(_, value)| *value == 0).map(|(name, _)| name)
    }
}

/// The values of a group that never applied a `SetGroupTune`.
impl Default for GroupTune {
    fn default() -> Self {
        Self::of(&Tune::default())
    }
}

/// Format marker published by the engine before recovery.
pub const FORMAT_FILE: &str = "PLINTH-FORMAT";
/// Current data directory generation. All 1.7 files remain readable.
pub const DATA_FORMAT: &[u8] = b"1.8\n";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_spare_holder_is_never_the_leader_and_the_same_in_any_voter_order() {
        let voters = [NodeId(1), NodeId(2), NodeId(3)];
        for g in 0..200u64 {
            for leader in voters {
                let h = spare_holder(GroupId(g), voters, leader);
                assert!(h.is_some_and(|h| h != leader), "group {g}");
                let mut rev = voters;
                rev.reverse();
                assert_eq!(spare_holder(GroupId(g), rev, leader), h, "group {g}");
            }
        }
        assert_eq!(spare_holder(GroupId(1), [NodeId(1)], NodeId(1)), None, "no other voter");
    }

    #[test]
    fn the_spare_holder_moves_only_when_the_leadership_moves_onto_it() {
        let voters = [NodeId(1), NodeId(2), NodeId(3)];
        for g in 0..200u64 {
            let first = spare_holder(GroupId(g), voters, NodeId(0)).unwrap();
            for leader in voters {
                let h = spare_holder(GroupId(g), voters, leader).unwrap();
                assert_eq!(h == first, leader != first, "group {g} leader {leader:?}");
            }
        }
    }

    #[test]
    fn spare_copies_spread_over_the_voters() {
        let voters = [NodeId(1), NodeId(2), NodeId(3)];
        let mut held = [0u32; 3];
        for g in 0..3_000u64 {
            let h = spare_holder(GroupId(g), voters, NodeId(9)).unwrap();
            held[(h.0 - 1) as usize] += 1;
        }
        assert!(held.iter().all(|n| (800..1_200).contains(n)), "{held:?}");
    }

    #[test]
    fn the_give_up_wait_defaults_to_30_seconds() {
        assert_eq!(Tune::default().follower_give_up_ms, 30_000);
    }
}
