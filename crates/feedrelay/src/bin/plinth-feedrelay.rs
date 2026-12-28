//! The feed relay for the kv engine (`plinth-kvtest`): an engine's own
//! relay binary is this file with its `FeedCodec`.
//!
//! `plinth-feedrelay --config relay.toml`:
//!
//! ```toml
//! listen = "0.0.0.0:7600"
//! cache_dir = "/var/lib/plinth/feedrelay"
//! files_max = 256          # segments kept downloaded: more than the groups times the readers far behind
//! cache_bytes = 8388608    # record bytes cached per group
//! cache_total = 2147483648 # bytes cached for all groups together
//! etcd = ["http://etcd1:2379"] # this DC's, as the helpers' dc_etcd
//! [s3]                     # as the helpers' [home_s3]
//! ```

use clap::Parser;
use plinth_feedrelay::shell::{run, KvCodec, ShellConfig};
use plinth_feedrelay::Config;
use plinth_helper::config::S3Config;
use plinth_helper::store::S3Store;
use std::sync::Arc;
use std::time::Duration;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    listen: String,
    cache_dir: String,
    #[serde(default = "files_max")]
    files_max: usize,
    #[serde(default = "cache_bytes")]
    cache_bytes: usize,
    #[serde(default = "cache_total")]
    cache_total: usize,
    etcd: Vec<String>,
    s3: S3Config,
}

fn files_max() -> usize {
    256
}

fn cache_bytes() -> usize {
    Config::default().cache_bytes
}

fn cache_total() -> usize {
    Config::default().cache_total
}

#[derive(Parser)]
struct Args {
    /// The relay's config file.
    #[arg(long)]
    config: String,
}

fn parse_config(text: &str) -> Result<File, String> {
    let file: File = toml::from_str(text).map_err(|e| e.to_string())?;
    if file.etcd.is_empty() || file.etcd.iter().any(|e| e.trim().is_empty()) {
        return Err("etcd must list at least one endpoint".into());
    }
    file.s3.dc.check()?;
    Ok(file)
}

#[tokio::main]
async fn main() -> Result<(), String> {
    let args = Args::parse();
    let text = std::fs::read_to_string(&args.config).map_err(|e| format!("{}: {e}", args.config))?;
    let file = parse_config(&text).map_err(|e| format!("{}: {e}", args.config))?;
    let dc = file.s3.dc;
    let store = Arc::new(S3Store::new(&file.s3).await?);
    let view = plinth_directory::spawn_etcd_view(file.etcd, plinth_directory::keys::EtcdKeys::new(plinth_directory::keys::DEFAULT_ROOT), Duration::from_secs(1));
    let relay = Config { cache_bytes: file.cache_bytes, cache_total: file.cache_total, ..Config::default() };
    let cfg = ShellConfig { listen: file.listen, dc, relay, cache_dir: file.cache_dir.into(), files_max: file.files_max };
    run::<KvCodec, _>(cfg, view, store).await
}

#[test]
fn rejects_empty_lists_and_blank_endpoints_before_connecting() {
    for endpoints in ["[]", r#"["http://127.0.0.1:2379", "  "]"#] {
        let text = format!(r#"
            listen = "127.0.0.1:0"
            cache_dir = "cache"
            etcd = {endpoints}
            [s3]
            dc = 1
            endpoint = "http://127.0.0.1:9000"
            bucket = "test"
            access_key_env = "PLINTH_TEST_S3_KEY"
            secret_key_env = "PLINTH_TEST_S3_SECRET"
        "#);
        assert!(matches!(parse_config(&text), Err(e) if e == "etcd must list at least one endpoint"));
    }
}
