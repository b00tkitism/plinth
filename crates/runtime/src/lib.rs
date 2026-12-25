//! One engine process, for any engine: an engine's binary calls [`main`]
//! with its engine type.
//!
//! Usage: `<engine binary> --config <file.toml>`. Reads the TOML
//! `EngineConfig`, creates the data directory and locks it (`lock`), pins the thread to the
//! configured core, raises the open file limit, and runs the node on the
//! io_uring executor until it exits. A fatal engine error exits with status 1: the process is meant to
//! be restarted by its supervisor and recovers from its files.

#![deny(missing_docs)]
// Only `uring`, `syncfs` and `lock` may use unsafe code (they allow it locally).
#![deny(unsafe_code)]

mod busy;
mod lock;
mod slab;
mod stats;
mod syncfs;
mod uring;

/// The global allocator under the `mimalloc` feature (the default: +16 %
/// max throughput on a mixed engine workload, 2026-12-09).
#[cfg(all(feature = "mimalloc", not(feature = "alloc-count")))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// The same, counting allocations (feature `alloc-count`).
#[cfg(all(feature = "mimalloc", feature = "alloc-count"))]
#[global_allocator]
static GLOBAL: uring::Counting<mimalloc::MiMalloc> = uring::Counting(mimalloc::MiMalloc);

/// The system allocator, counting allocations (feature `alloc-count`).
#[cfg(all(not(feature = "mimalloc"), feature = "alloc-count"))]
#[global_allocator]
static GLOBAL: uring::Counting<std::alloc::System> = uring::Counting(std::alloc::System);

use plinth_core::config::EngineConfig;
use plinth_core::io::Listener;
use plinth_node::{Node, NodeEngine};
use std::path::Path;
use std::process::ExitCode;

/// The `--config` argument.
fn config_path(args: &[String]) -> Result<&str, String> {
    match args {
        [_, flag, path] if flag == "--config" => Ok(path),
        _ => Err("usage: <engine binary> --config <file.toml>".into()),
    }
}

/// The file in the data folder that counts the syncs that failed.
const FAILED_SYNCS: &str = "FAILED-SYNCS";

/// How many syncs failed in this data folder (0 without the file).
fn failed_syncs(dir: &Path) -> u64 {
    std::fs::read_to_string(dir.join(FAILED_SYNCS)).ok().and_then(|t| t.trim().parse().ok()).unwrap_or(0)
}

/// A sync failed: writes since the last one may be gone, as after a power
/// loss, so the next start counts as one in another boot. The count itself
/// need not survive a power loss: that is another boot.
fn count_failed_sync(dir: &Path) -> std::io::Result<()> {
    std::fs::write(dir.join(FAILED_SYNCS), format!("{}\n", failed_syncs(dir) + 1))
}

/// This machine boot (`EngineConfig::boot_id`): the first 16 hex digits of
/// the kernel's boot id.
fn boot_id() -> Result<u64, String> {
    let path = "/proc/sys/kernel/random/boot_id";
    let text = std::fs::read_to_string(path).map_err(|e| format!("reading {}: {}", path, e))?;
    parse_boot_id(&text).ok_or_else(|| format!("{}: not a boot id: {:?}", path, text.trim()))
}

fn parse_boot_id(text: &str) -> Option<u64> {
    let hex: String = text.chars().filter(char::is_ascii_hexdigit).take(16).collect();
    (hex.len() == 16).then(|| u64::from_str_radix(&hex, 16).ok()).flatten()
}

/// Parse a configuration file's contents.
fn parse_config(text: &str) -> Result<EngineConfig, String> {
    let cfg: EngineConfig = toml::from_str(text).map_err(|e| format!("bad config: {}", e))?;
    cfg.with_node_id().map_err(|e| format!("bad config: {e}"))
}

fn run<E: NodeEngine>() -> Result<(), String> {
    let args: Vec<String> = std::env::args().collect();
    let path = config_path(&args)?;
    let text = std::fs::read_to_string(path).map_err(|e| format!("reading {}: {}", path, e))?;
    let mut cfg = parse_config(&text)?;
    let dir = Path::new(&cfg.data_dir);
    std::fs::create_dir_all(dir).map_err(|e| format!("creating {}: {}", cfg.data_dir, e))?;
    // Held until the process exits: one engine per data folder.
    let _lock = lock::lock_data_dir(dir)?;
    cfg.boot_id = boot_id()?.wrapping_add(failed_syncs(dir));
    if let Some(core) = cfg.core {
        uring::pin_to_core(core).map_err(|e| format!("pinning to core {}: {}", core, e))?;
    }
    let seed = uring::os_seed().map_err(|e| format!("getrandom: {}", e))?;
    let listen = vec![
        (Listener::Client, cfg.client_addr.clone()),
        (Listener::Peer, cfg.peer_addr.clone()),
        (Listener::Control, cfg.control_addr.clone()),
    ];
    let mut node = Node::<E>::new(cfg.clone(), seed);
    // Standard practice for servers: the soft descriptor limit (often
    // 1,024) up to the hard one. The node sizes its read handle cache and
    // read job bound from what it got.
    let fd_soft = match uring::raise_fd_limit() {
        Ok(l) => {
            eprintln!("INFO open file limit: soft {} -> {}, hard {}", l.old_soft, l.soft, l.hard);
            l.soft
        }
        Err(e) => {
            // Size for the common default rather than guess higher.
            eprintln!("WARN open file limit not raised: {}", e);
            1_024
        }
    };
    node.set_fd_limit(fd_soft);
    let iowq = [cfg.tune.iowq_bounded_workers, cfg.tune.iowq_unbounded_workers];
    let recv = uring::RecvRingSize::ENGINE;
    let clients = uring::client_conns_max(cfg.tune.client_conns_max, fd_soft);
    let mut exec =
        uring::Executor::new(node, dir, &listen, iowq, recv, cfg.tune.send_coalesce_us, clients).map_err(|e| format!("start: {}", e))?;
    exec.run().map_err(|e| format!("io_uring: {}", e))?;
    // The machine only stops on a fatal error (logged by the node).
    Err("engine stopped after a fatal error".into())
}

impl<E: NodeEngine> stats::StatsSource for Node<E> {
    fn stats_lines(&mut self) -> Vec<String> {
        self.take_stats()
    }
}

/// Run engine `E`'s process: parse the command line and configuration,
/// run the node until a fatal error, and give the exit status.
pub fn main<E: NodeEngine>() -> ExitCode {
    match run::<E>() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("engine: {}", e);
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn args_need_config_flag() {
        let ok = vec!["x".to_string(), "--config".to_string(), "a.toml".to_string()];
        assert_eq!(config_path(&ok), Ok("a.toml"));
        assert!(config_path(&["x".to_string()]).is_err());
        assert!(config_path(&["x".to_string(), "--other".to_string(), "a".to_string()]).is_err());
    }

    #[test]
    fn minimal_config_parses() {
        let text = r#"
            node = 1
            dc = 1
            data_dir = "/var/lib/engine/1"
            client_addr = "127.0.0.1:7001"
            peer_addr = "127.0.0.1:7101"
            control_addr = "127.0.0.1:7201"
            memory_mib = 1024
            [tune]
        "#;
        let cfg = parse_config(text).expect("parses");
        assert_eq!(cfg.node, plinth_core::NodeId::in_dc(plinth_core::DcId(1), 1).unwrap(), "node 1 of DC 1");
        assert!(parse_config(&text.replace("node = 1", "node = 0")).unwrap_err().contains("number inside its DC"));
        let far = parse_config(&text.replace("dc = 1", "dc = 65535")).expect("a DC past 2^15 parses");
        assert_eq!(far.node.0, 65535 << 48 | 1);
        assert!(cfg.sync_on_commit);
        // The ring's io-wq bound leaves room for many groups' WAL syncs at
        // once (it was 8).
        assert_eq!(cfg.tune.iowq_bounded_workers, 32);
        assert!(parse_config("node = 1\nbogus = 2").is_err());
        assert_eq!(cfg.boot_id, 0, "never from the file");
        assert_eq!(parse_boot_id("0123abcd-4567-89ef-0123-456789abcdef\n"), Some(0x0123_abcd_4567_89ef));
        assert_eq!(parse_boot_id("short"), None);
    }

    /// `voters` is 3 unless set; only 1 and 3 load, anything else is
    /// refused with the reason.
    #[test]
    fn voters_are_one_or_three() {
        use plinth_core::config::Voters;
        let base = "node = 1\ndc = 1\ndata_dir = \"d\"\nclient_addr = \"127.0.0.1:1\"\npeer_addr = \"127.0.0.1:2\"\ncontrol_addr = \"127.0.0.1:3\"\nmemory_mib = 1024\n";
        assert_eq!(parse_config(base).expect("parses").voters, Voters::THREE);
        assert_eq!(parse_config(&format!("{base}voters = 1\n")).expect("parses").voters, Voters::ONE);
        assert_eq!(parse_config(&format!("{base}voters = 3\n")).expect("parses").voters, Voters::THREE);
        for bad in ["0", "2", "4", "7"] {
            let e = parse_config(&format!("{base}voters = {bad}\n")).unwrap_err();
            assert!(e.contains(&format!("voters = {bad} is not supported: a group has 1 or 3 voters")), "{e}");
        }
        assert!(parse_config(&format!("{base}voters = \"one\"\n")).is_err());
    }

    #[test]
    fn the_load_section_reads_its_names() {
        let base = "node = 1\ndc = 1\ndata_dir = \"d\"\nclient_addr = \"127.0.0.1:1\"\npeer_addr = \"127.0.0.1:2\"\ncontrol_addr = \"127.0.0.1:3\"\nmemory_mib = 1\n[tune]\ncache_entries = 7\nhot_read_keys_max = 9\n[load]\n";
        let cfg = parse_config(&format!("{base}op = \"paired\"\nkeys = 5\nsecond_keys = 6\nvalue_bytes = 7\n")).expect("parses");
        assert_eq!((cfg.tune.cache_entries, cfg.tune.hot_read_keys_max), (7, 9));
        let load = cfg.load.expect("a load section");
        assert_eq!((load.op, load.keys, load.second_keys, load.value_bytes), (plinth_core::config::LoadOp::Paired, 5, 6, 7));
        assert!(parse_config(&format!("{base}op = \"send-private\"\n")).is_err(), "old names are gone");
    }

    #[test]
    fn a_failed_sync_is_noted_when_data_dir_cannot_be_written() {
        let dir = std::env::temp_dir().join(format!("plinth-runtime-ro-failed-syncs-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join(FAILED_SYNCS)).expect("block data_dir marker");
        assert_eq!(failed_syncs(&dir), 0);
        count_failed_sync(&dir).expect("failed sync is recorded outside an unwritable data_dir");
        assert_eq!(failed_syncs(&dir), 1);
        count_failed_sync(&dir).expect("a second failed sync advances the counter");
        assert_eq!(failed_syncs(&dir), 2);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
