//! Helper and admin-tool configuration (TOML).
//!
//! S3 credentials are never in the file: the file names the environment
//! variables that hold them, so the config can be shared and logged.

use plinth_core::{DcId, NodeId};
use serde::{Deserialize, Serialize};

/// One helper process (one per engine process).
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HelperConfig {
    /// The engine process this helper serves.
    pub node: NodeId,
    /// This DC.
    pub dc: DcId,
    /// The engine's data directory (same as the engine config).
    pub data_dir: String,
    /// The engine's control listener (loopback).
    pub engine_control_addr: String,
    /// The engine's client listener as clients reach it, registered in etcd for
    /// them.
    pub engine_client_addr: String,
    /// The engine's peer listener as every other engine reaches it, in other
    /// DCs too: a literal `ip:port`. Registered in etcd.
    pub engine_peer_addr: String,
    /// The engine is read-only (`EngineConfig::read_only`, the same value):
    /// registered so placement puts only read replicas on it.
    #[serde(default)]
    pub engine_read_only: bool,
    /// Where this helper listens for the planner and the admin CLI. Registered
    /// in etcd: every other helper of the DC connects to it, so with more than one
    /// server it is an address of this one, not `127.0.0.1`.
    pub admin_addr: String,
    /// This DC's etcd endpoints.
    pub dc_etcd: Vec<String>,
    /// The global discovery etcd (docs/SCALE.md). None: this DC neither
    /// publishes its entry nor finds other DCs (a single-DC deployment).
    #[serde(default)]
    pub discovery: Option<DiscoveryConfig>,
    /// S3 of this DC.
    pub home_s3: S3Config,
    /// S3 of the backup DC, if one is configured.
    #[serde(default)]
    pub backup_s3: Option<S3Config>,
    /// Upload, merge, keeper and archive settings.
    #[serde(default)]
    pub upload: UploadConfig,
    /// Local warm segments older than this are removed once verified in
    /// every configured S3 (engine `tune.warm_window_ms`).
    #[serde(default = "default_warm_window_ms")]
    pub warm_window_ms: u64,
    /// Placement planner (on unless `enabled = false`).
    #[serde(default)]
    pub planner: PlannerConfig,
    /// Below this free share of the data directory's disk, in percent (or
    /// 100 GiB, if that is less), nothing new is placed on the engine.
    #[serde(default = "default_disk_low_pct")]
    pub disk_low_pct: u8,
    /// Below this one (or 50 GiB) the engine gives its leaderships away, and a group
    /// with too few voters above it takes no new writes. 0: never.
    #[serde(default = "default_disk_stop_pct")]
    pub disk_stop_pct: u8,
}

fn default_disk_low_pct() -> u8 {
    10
}

fn default_disk_stop_pct() -> u8 {
    5
}

fn default_warm_window_ms() -> u64 {
    plinth_core::config::Tune::default().warm_window_ms
}

/// The highest mark of a filling disk: above it a disk half empty would
/// count as full.
const DISK_PCT_MAX: u8 = 50;

impl HelperConfig {
    /// Parse a TOML file's contents.
    pub fn parse(text: &str) -> Result<Self, String> {
        let mut cfg: Self = toml::from_str(text).map_err(|e| format!("helper config: {e}"))?;
        cfg.dc.check().map_err(|e| format!("helper config: {e}"))?;
        // The file names the node's number inside its DC (as the engine's).
        cfg.node = NodeId::in_dc(cfg.dc, cfg.node.0).ok_or_else(|| format!("helper config: node = {}: the node's number inside its DC, 1 to 2^48 - 1", cfg.node.0))?;
        let r = cfg.planner.restore_after_ms;
        if r != 0 && r < RESTORE_AFTER_MIN_MS {
            return Err(format!("helper config: [planner] restore_after_ms = {r}: 0 (off) or at least {RESTORE_AFTER_MIN_MS}, so a quarter of it covers a registration renewal (link::Fence)"));
        }
        let p = &cfg.planner;
        if p.lock_ttl_ms <= p.interval_ms.max(1_000) {
            return Err(format!("helper config: [planner] lock_ttl_ms = {}: more than interval_ms ({}), or two planners take the lock from each other every round", p.lock_ttl_ms, p.interval_ms));
        }
        if cfg.disk_low_pct < cfg.disk_stop_pct || cfg.disk_low_pct > DISK_PCT_MAX {
            return Err(format!("helper config: disk_low_pct = {}, disk_stop_pct = {}: the first at least the second, and at most {DISK_PCT_MAX}", cfg.disk_low_pct, cfg.disk_stop_pct));
        }
        cfg.check_stores().map_err(|e| format!("helper config: {e}"))?;
        connectable(&cfg.engine_peer_addr).map_err(|e| format!("helper config: engine_peer_addr = {:?}: {e}", cfg.engine_peer_addr))?;
        for (name, addr) in [("engine_client_addr", &cfg.engine_client_addr), ("admin_addr", &cfg.admin_addr)] {
            reachable_addr(addr).map_err(|e| format!("helper config: {name} = {addr:?}: {e}"))?;
        }
        if let Some(relay) = cfg.discovery.as_ref().and_then(|d| d.feed_relay.as_deref()) {
            reachable_addr(relay).map_err(|e| format!("helper config: [discovery] feed_relay = {relay:?}: {e}"))?;
        }
        Ok(cfg)
    }

    /// The engine is told per DC which stores have a file, and trims its log
    /// by that: its own DC's has to be the home store, and only that one.
    fn check_stores(&self) -> Result<(), String> {
        let (home, dc) = (&self.home_s3, self.dc.0);
        if home.dc != self.dc {
            return Err(format!("[home_s3] dc = {}, but this helper is of dc = {dc}: name the store of this DC", home.dc.0));
        }
        let Some(backup) = &self.backup_s3 else { return Ok(()) };
        if backup.dc == self.dc {
            return Err(format!("[backup_s3] dc = {dc} is this helper's own DC: name another DC, whose store keeps the second copy"));
        }
        if (&backup.endpoint, &backup.bucket) == (&home.endpoint, &home.bucket) {
            return Err("[backup_s3] is the same store as [home_s3] (endpoint and bucket): it keeps no second copy".into());
        }
        Ok(())
    }
}

/// Whether `addr` is one another engine can connect to: `ip:port`, as an
/// engine resolves no names, and reachable.
fn connectable(addr: &str) -> Result<(), String> {
    addr.parse::<std::net::SocketAddr>().map_err(|_| "not ip:port, and engines resolve no names")?;
    reachable_addr(addr)
}

/// Whether `addr` is one a process in another DC can connect to:
/// `host:port`, the host neither empty nor a wildcard address (a listen
/// address such as `0.0.0.0:7600` is not). Loopback is kept: a lab with
/// every DC on one box reaches it.
fn reachable_addr(addr: &str) -> Result<(), String> {
    let (host, port) = addr.rsplit_once(':').ok_or("not host:port")?;
    if port.parse::<u16>().map_or(true, |p| p == 0) {
        return Err("no port".into());
    }
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let wildcard = match host.parse::<std::net::IpAddr>() {
        Ok(ip) => ip.is_unspecified(),
        Err(_) => host.is_empty(),
    };
    if wildcard {
        return Err("a listen address: nobody else can connect to it".into());
    }
    Ok(())
}

/// The global discovery etcd.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiscoveryConfig {
    /// Its endpoints.
    pub etcd: Vec<String>,
    /// Key prefix of the entries (`<root>/dc/<id>`).
    #[serde(default = "default_discovery_root")]
    pub root: String,
    /// Names this DC's ownership of its id: the entry is only ever
    /// replaced under the same claim. Unique per DC (e.g. its etcd
    /// cluster's name).
    pub claim: String,
    /// The engine's `memory_mib`: caps the cache of other DCs' entries.
    #[serde(default = "default_memory_mib")]
    pub memory_mib: u64,
    /// This DC's feed relay, published in its entry: an address consumers
    /// in other DCs can connect to (not the relay's `listen` wildcard). One per
    /// DC, the same on every helper; one without it leaves the entry's as it is.
    /// To take a relay out, take it out of every config and delete the entry: the
    /// helpers write it again.
    #[serde(default)]
    pub feed_relay: Option<String>,
}

fn default_discovery_root() -> String {
    "plinth".into()
}

fn default_memory_mib() -> u64 {
    plinth_core::config::MEMORY_MIB_MIN
}

/// One S3-compatible store (Ceph RGW).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3Config {
    /// The DC this store belongs to (reported in `Verified`).
    pub dc: DcId,
    /// Endpoint URL, e.g. `http://rgw.dc1:7480`. That of `home_s3` is published
    /// to the other DCs, whose helpers read from it: the same on every helper of
    /// the DC, and not `127.0.0.1`.
    pub endpoint: String,
    /// Region name (RGW ignores it, the SDK needs one).
    #[serde(default = "default_region")]
    pub region: String,
    /// Bucket.
    pub bucket: String,
    /// Name of the environment variable holding the access key id.
    pub access_key_env: String,
    /// Name of the environment variable holding the secret key.
    pub secret_key_env: String,
    /// Send `x-amz-checksum-crc32c` so the store checks the body on upload.
    /// Off by default: older RGW versions reject unknown checksum headers.
    #[serde(default)]
    pub send_checksum: bool,
    /// Send `If-None-Match: *` on create-only puts (warm segments,
    /// snapshots, bases), so no writer can replace such an object even in
    /// a race. The helper HEADs before and after every put either way. Off
    /// by default: turn on once the store is checked to honour it (a store
    /// that ignores the header makes it a plain put).
    #[serde(default)]
    pub conditional_put: bool,
    /// Longest wait to open a connection to the store.
    #[serde(default = "default_connect_timeout_ms")]
    pub connect_timeout_ms: u64,
    /// Longest wait from sending a put until the store's answer starts (the
    /// body is sent within it: it must cover the largest file at the slowest
    /// expected rate). Requests that send no file have 10 s at most. A
    /// stalled body is cut sooner by the SDK's stalled-stream protection.
    /// Without a limit a half-open connection hangs a request, and the job
    /// waiting on it, for good.
    #[serde(default = "default_read_timeout_ms")]
    pub read_timeout_ms: u64,
}

fn default_region() -> String {
    "us-east-1".to_string()
}

fn default_connect_timeout_ms() -> u64 {
    10_000
}

fn default_read_timeout_ms() -> u64 {
    300_000
}

/// Upload, merge, keeper and archive settings.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct UploadConfig {
    /// Uploads running at once.
    pub concurrency: usize,
    /// Uploads waiting at most; more are refused (the engine resends
    /// unverified files when it reconnects).
    pub queue_max: usize,
    /// First retry delay of a failed upload.
    pub retry_min_ms: u64,
    /// Largest retry delay.
    pub retry_max_ms: u64,
    /// Merge snapshot deltas into a new base after this many deltas (a cap
    /// on files; 60 = 10 minutes at the 10 s snapshot interval).
    pub merge_after_deltas: usize,
    /// Merge also once the deltas reach this percentage of the base's
    /// bytes: a restore (a new leader's load) reads at most 2x the state
    /// at 100, and base rewrites cost no more bytes than the deltas. Lower
    /// values merge on almost every delta of a busy group (measured: at 25
    /// and 10 s snapshots, base uploads outweighed delta uploads 2.5:1.6
    /// and cost ~3.5% throughput). 0 = count only.
    pub merge_delta_pct: u64,
    /// Snapshots older than this (log time) are deleted from S3, but for the
    /// newest base below them (`jobs::prune_stored`).
    pub snapshot_keep_ms: u64,
    /// How often keepers look for new objects of their groups.
    pub keeper_sync_ms: u64,
    /// How often the cold archive scans local warm segments.
    pub archive_scan_ms: u64,
    /// Superseded local snapshot files are removed only this long after a
    /// newer base is verified (an engine may be restoring from them).
    pub superseded_grace_ms: u64,
}

impl Default for UploadConfig {
    fn default() -> Self {
        Self {
            concurrency: 4,
            queue_max: 100_000,
            retry_min_ms: 200,
            retry_max_ms: 30_000,
            merge_after_deltas: 60,
            merge_delta_pct: 100,
            snapshot_keep_ms: 7 * plinth_core::limits::DAY_MS,
            keeper_sync_ms: 5_000,
            archive_scan_ms: 600_000,
            superseded_grace_ms: 600_000,
        }
    }
}

/// The shortest `restore_after_ms` but 0: its quarter, the renewal age a
/// keep-alive may rely on, is above the registration's renewal period
/// (a third of its 10 s lease) plus an etcd round trip.
pub const RESTORE_AFTER_MIN_MS: u64 = 20_000;

/// Placement planner: leader balancing, hot-vshard moves and dedicated
/// groups (`planner.rs`). One runs per DC, chosen by a lock in etcd.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PlannerConfig {
    /// Run the planner in this helper (default). Every helper of a DC may: one
    /// at a time works, chosen by a lock in etcd. Where none does, no lost
    /// server is replaced and no group restored.
    pub enabled: bool,
    /// Pause between rounds.
    pub interval_ms: u64,
    /// Most leadership transfers started in one round.
    pub transfers_per_round: usize,
    /// Least time between two transfers of the same group.
    pub transfer_gap_ms: u64,
    /// A voter is caught up (may become leader) when its commit index is
    /// at most this many entries behind the leader's.
    pub lag_max: u64,
    /// A group is hot when its load is above this percentage of the
    /// average group load (200 = twice the average).
    pub hot_pct: u32,
    /// Rounds in a row a group (or vshard) must stay hot before it moves.
    pub hot_rounds: u32,
    /// After a move, neither group moves again for this long. Also the
    /// pause after taking over the planner lock.
    pub cooldown_ms: u64,
    /// A vshard applying at least this many commands per status interval
    /// (1 s) for `hot_rounds` rounds gets a group of its own; 0 = never.
    pub dedicate_load: u32,
    /// Another planner takes the lock over once it was not renewed for this
    /// long (it is before each action of a round), so it must outlast one
    /// move; at once if the holder's helper is not registered any more. The
    /// planner also ends a vshard move of others that got no further for this
    /// long: its mover is gone.
    pub lock_ttl_ms: u64,
    /// Longest wait for one admin step of the planner, and for one engine's
    /// answer to it (the others are asked meanwhile).
    pub step_timeout_ms: u64,
    /// A group whose state passes this many MiB gives a vshard to a group
    /// with room, or to a new group (a new
    /// leader's load time grows with its group's state). 0 = off.
    pub max_group_state_mib: u64,
    /// If this helper's engine runs `voters = 1`: restore its groups on others
    /// once this helper has been missing from etcd this long; the engine fences
    /// itself in time. That gives up the writes since the last snapshots, so it
    /// is longer than a server's reboot. 0 = never; nor does this helper's
    /// planner then look for groups to restore.
    pub restore_after_ms: u64,
    /// Of groups with three voters: make the copies of an engine again on
    /// others once it did not answer for this long. 0 = never.
    pub replace_after_ms: u64,
    /// Of groups with three voters: move copies, one at a time, from full
    /// engines to those with at least two fewer (a server that is new or came
    /// back).
    pub even_copies: bool,
}

impl Default for PlannerConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            interval_ms: 10_000,
            transfers_per_round: 4,
            transfer_gap_ms: 60_000,
            lag_max: 1_000,
            hot_pct: 200,
            hot_rounds: 6,
            cooldown_ms: 300_000,
            dedicate_load: 0,
            lock_ttl_ms: 600_000,
            step_timeout_ms: 60_000,
            max_group_state_mib: 512,
            restore_after_ms: 600_000,
            replace_after_ms: 600_000,
            even_copies: true,
        }
    }
}

/// One DC as the admin tool sees it.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DcConfig {
    /// DC id.
    pub id: DcId,
    /// Its etcd endpoints.
    pub etcd: Vec<String>,
    /// Its S3.
    pub s3: S3Config,
}

/// The admin tool.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdminConfig {
    /// The DC commands act on by default.
    pub dc: DcId,
    /// Every DC.
    pub dcs: Vec<DcConfig>,
    /// Longest wait for one admin step, in ms.
    #[serde(default = "default_step_timeout_ms")]
    pub step_timeout_ms: u64,
    /// Planner settings for `balance` (`enabled` is ignored there).
    #[serde(default)]
    pub planner: PlannerConfig,
}

fn default_step_timeout_ms() -> u64 {
    120_000
}

impl AdminConfig {
    /// Parse a TOML file's contents.
    pub fn parse(text: &str) -> Result<Self, String> {
        let cfg: Self = toml::from_str(text).map_err(|e| format!("admin config: {e}"))?;
        for dc in std::iter::once(cfg.dc).chain(cfg.dcs.iter().map(|d| d.id)) {
            dc.check().map_err(|e| format!("admin config: {e}"))?;
        }
        if let Some(d) = cfg.dcs.iter().find(|d| d.s3.dc != d.id) {
            return Err(format!("admin config: the s3 of DC {} says dc = {}: name each DC's own store", d.id.0, d.s3.dc.0));
        }
        Ok(cfg)
    }

    /// One DC's settings.
    pub fn dc(&self, id: DcId) -> Result<&DcConfig, String> {
        self.dcs.iter().find(|d| d.id == id).ok_or_else(|| format!("DC {} is not configured", id.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Deltas merge once they reach the base's size, or after 60 of them.
    #[test]
    fn deltas_merge_at_the_base_size_by_default() {
        let up = UploadConfig::default();
        assert_eq!((up.merge_delta_pct, up.merge_after_deltas), (100, 60));
    }

    const HELPER: &str = r#"
        node = 3
        dc = 1
        data_dir = "/data/e3"
        engine_control_addr = "127.0.0.1:9003"
        engine_client_addr = "127.0.0.1:7003"
        engine_peer_addr = "127.0.0.1:8003"
        admin_addr = "127.0.0.1:9103"
        dc_etcd = ["http://etcd1:2379"]
        [home_s3]
        dc = 1
        endpoint = "http://rgw1:7480"
        bucket = "bucket-1"
        access_key_env = "MS_S3_KEY"
        secret_key_env = "MS_S3_SECRET"
    "#;

    #[test]
    fn minimal_helper_config_gets_defaults() {
        let c = HelperConfig::parse(HELPER).unwrap();
        assert_eq!(c.node, NodeId::in_dc(DcId(1), 3).unwrap());
        assert!(c.discovery.is_none());
        assert!(c.backup_s3.is_none());
        assert_eq!(c.upload, UploadConfig::default());
        assert_eq!(c.planner, PlannerConfig::default());
        assert!(c.planner.enabled, "nobody else replaces a lost server");
        assert_eq!(c.home_s3.region, "us-east-1");
        assert!(!c.home_s3.send_checksum);
        assert!(!c.home_s3.conditional_put);
        assert_eq!((c.home_s3.connect_timeout_ms, c.home_s3.read_timeout_ms), (10_000, 300_000));
        assert_eq!((c.disk_low_pct, c.disk_stop_pct), (10, 5));
    }

    /// The engine trims its log by which DC's store has a snapshot. A config
    /// copied from another DC with a store's `dc` left as it was would never
    /// let it trim, or count the backup's copy as the home one.
    #[test]
    fn each_store_is_of_the_dc_it_says() {
        let of_dc = |n: u8| HELPER.replacen("dc = 1", &format!("dc = {n}"), 1);
        let backup = |dc: u8, bucket: &str| format!("{HELPER}\n[backup_s3]\ndc = {dc}\nendpoint = \"http://rgw1:7480\"\nbucket = \"{bucket}\"\naccess_key_env = \"A\"\nsecret_key_env = \"B\"");
        let e = HelperConfig::parse(&of_dc(2)).unwrap_err();
        assert!(e.contains("[home_s3] dc = 1") && e.contains("dc = 2"), "{e}");
        let e = HelperConfig::parse(&backup(1, "b")).unwrap_err();
        assert!(e.contains("[backup_s3] dc = 1"), "{e}");
        let e = HelperConfig::parse(&backup(2, "bucket-1")).unwrap_err();
        assert!(e.contains("the same store"), "{e}");
        assert!(HelperConfig::parse(&backup(2, "b")).is_ok());
        let admin = |id: u8| format!("dc = 1\n[[dcs]]\nid = {id}\netcd = []\n[dcs.s3]\ndc = 1\nendpoint = \"e\"\nbucket = \"b\"\naccess_key_env = \"A\"\nsecret_key_env = \"B\"");
        assert!(AdminConfig::parse(&admin(1)).is_ok());
        assert!(AdminConfig::parse(&admin(2)).unwrap_err().contains("DC 2"));
    }

    #[test]
    fn the_marks_of_a_filling_disk_are_checked() {
        let with = |low: u8, stop: u8| HelperConfig::parse(&HELPER.replace("node = 3", &format!("node = 3\n        disk_low_pct = {low}\n        disk_stop_pct = {stop}")));
        assert!(with(50, 50).is_ok() && with(3, 1).is_ok() && with(0, 0).is_ok());
        assert!(with(4, 5).unwrap_err().contains("disk_low_pct"));
        assert!(with(51, 5).is_err());
    }

    /// The addresses that a helper registers are ones that others can connect to.
    #[test]
    fn registered_addresses_are_no_listen_addresses() {
        let parsed: HelperConfig = toml::from_str(HELPER).unwrap();
        for (name, addr) in [("admin_addr", &parsed.admin_addr), ("engine_client_addr", &parsed.engine_client_addr)] {
            let line = format!("{name} = \"{addr}\"");
            assert!(HELPER.contains(&line), "{line}");
            for bad in ["0.0.0.0:7002", "[::]:7002", ":7002", "h1:0", "h1"] {
                let e = HelperConfig::parse(&HELPER.replace(&line, &format!("{name} = \"{bad}\""))).unwrap_err();
                assert!(e.contains(name), "{bad}: {e}");
            }
            assert!(HelperConfig::parse(&HELPER.replace(&line, &format!("{name} = \"h1:7\""))).is_ok());
        }
    }

    #[test]
    fn a_planners_lock_outlasts_its_rounds() {
        let with = |ttl: u64, every: u64| HelperConfig::parse(&format!("{HELPER}\n[planner]\nlock_ttl_ms = {ttl}\ninterval_ms = {every}\n"));
        assert!(with(5_001, 5_000).is_ok());
        for (ttl, every) in [(5_000, 5_000), (0, 0), (1_000, 10)] {
            assert!(with(ttl, every).unwrap_err().contains("lock_ttl_ms"), "{ttl} {every}");
        }
    }

    /// `restore_after_ms` is 0 (off) or long enough for the self-fence.
    #[test]
    fn restore_after_is_off_or_long_enough_for_the_fence() {
        let with = |n: u64| HelperConfig::parse(&format!("{HELPER}\n[planner]\nrestore_after_ms = {n}\n"));
        assert_eq!(HelperConfig::parse(HELPER).unwrap().planner.restore_after_ms, 600_000);
        for ok in [0, RESTORE_AFTER_MIN_MS, 60_000] {
            assert_eq!(with(ok).unwrap().planner.restore_after_ms, ok);
        }
        for bad in [1, RESTORE_AFTER_MIN_MS - 1] {
            assert!(with(bad).unwrap_err().contains("at least 20000"), "{bad}");
        }
    }

    #[test]
    fn planner_section_overrides_defaults() {
        let c = HelperConfig::parse(&format!("{HELPER}\n[planner]\nenabled = false\nhot_pct = 300\n")).unwrap();
        assert!(!c.planner.enabled);
        assert_eq!(c.planner.hot_pct, 300);
        assert_eq!(c.planner.hot_rounds, PlannerConfig::default().hot_rounds);
        assert!(HelperConfig::parse(&format!("{HELPER}\n[planner]\nbogus = 1\n")).is_err());
    }

    #[test]
    fn unknown_fields_are_refused() {
        let bad = format!("{HELPER}\nbogus = 1\n");
        assert!(HelperConfig::parse(&bad).is_err());
    }

    #[test]
    fn discovery_parses_with_defaults_and_other_dcs_are_gone() {
        let c = HelperConfig::parse(&format!("{HELPER}\n[discovery]\netcd = [\"http://g:2379\"]\nclaim = \"dc1\"\n")).unwrap();
        let d = c.discovery.unwrap();
        assert_eq!((d.root.as_str(), d.claim.as_str(), d.memory_mib, d.feed_relay), ("plinth", "dc1", 1024, None));
        assert!(HelperConfig::parse(&format!("{HELPER}\n[discovery]\netcd = []\n")).is_err(), "a claim is needed");
        assert!(HelperConfig::parse(&format!("{HELPER}\n[[other_dcs]]\nid = 2\netcd = []\n")).is_err(), "no list of other DCs");
    }

    /// Engines connect to it as it is: they resolve no names.
    #[test]
    fn the_engines_peer_address_is_one_other_engines_can_connect_to() {
        let with = |addr: &str| HelperConfig::parse(&HELPER.replace("engine_peer_addr = \"127.0.0.1:8003\"", &format!("engine_peer_addr = \"{addr}\"")));
        for good in ["10.0.0.5:7101", "[fd00::5]:7101", "127.0.0.1:8003"] {
            assert_eq!(with(good).unwrap().engine_peer_addr, good);
        }
        for bad in ["0.0.0.0:7101", "[::]:7101", "10.0.0.5:0", "engine-1:7101", "10.0.0.5"] {
            let e = with(bad).unwrap_err();
            assert!(e.contains("engine_peer_addr"), "{bad}: {e}");
        }
    }

    /// The published feed relay is an address consumers elsewhere reach.
    #[test]
    fn the_feed_relay_address_is_reachable_from_other_dcs() {
        let with = |relay: &str| HelperConfig::parse(&format!("{HELPER}\n[discovery]\netcd = []\nclaim = \"dc1\"\nfeed_relay = \"{relay}\"\n"));
        for good in ["relay.dc1:7600", "10.1.0.9:7600", "[2001:db8::9]:7600", "127.0.0.1:7600"] {
            assert_eq!(with(good).unwrap().discovery.unwrap().feed_relay.as_deref(), Some(good));
        }
        for bad in ["0.0.0.0:7600", "[::]:7600", ":7600", "relay.dc1", "relay.dc1:0", "relay.dc1:x"] {
            let e = with(bad).unwrap_err();
            assert!(e.contains("feed_relay"), "{bad}: {e}");
        }
    }

    /// DC id 0 names no DC and is refused; every other u16 is a DC.
    #[test]
    fn dc_id_zero_is_refused() {
        let node_dc = |node: u64, dc: u64| HELPER.replace("node = 3", &format!("node = {node}")).replace("dc = 1", &format!("dc = {dc}"));
        let e = HelperConfig::parse(&node_dc(3, 0)).unwrap_err();
        assert!(e.contains("DC id 0 is out of range"), "{e}");
        for dc in [256u64, 65535] {
            let c = HelperConfig::parse(&node_dc(3, dc)).unwrap();
            assert_eq!(c.node, NodeId(dc << 48 | 3), "node 3 of DC {dc}, its id in DC {dc}'s range");
        }
        // The file names the node's number inside its DC: 0 and numbers
        // past 2^48 - 1 are refused.
        for node in [0, 1 << 48] {
            let e = HelperConfig::parse(&node_dc(node, 1)).unwrap_err();
            assert!(e.contains("the node's number inside its DC"), "{e}");
        }
        let admin = |dc: u32, id: u32| AdminConfig::parse(&format!("dc = {dc}\n[[dcs]]\nid = {id}\netcd = []\n[dcs.s3]\ndc = {id}\nendpoint = \"e\"\nbucket = \"b\"\naccess_key_env = \"K\"\nsecret_key_env = \"S\"\n"));
        assert!(admin(1, 1).is_ok() && admin(1, 65_535).is_ok());
        assert!(admin(0, 1).unwrap_err().contains("DC id 0 is out of range"));
        assert!(admin(1, 0).unwrap_err().contains("DC id 0 is out of range"));
    }

    #[test]
    fn admin_config_lookup() {
        let text = r#"
            dc = 1
            [[dcs]]
            id = 1
            etcd = ["http://e1:2379"]
            [dcs.s3]
            dc = 1
            endpoint = "http://rgw1"
            bucket = "b"
            access_key_env = "K"
            secret_key_env = "S"
        "#;
        let c = AdminConfig::parse(text).unwrap();
        assert_eq!(c.step_timeout_ms, 120_000);
        assert!(c.dc(DcId(1)).is_ok());
        assert!(c.dc(DcId(2)).is_err());
    }
}
