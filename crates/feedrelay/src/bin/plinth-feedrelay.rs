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
//! etcd = ["http://etcd1:2379"]
//! etcd_root = "/plinth/dc1"
//! [s3]                     # as the helper's [[s3]] entry for this DC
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
    etcd: Vec<String>,
    etcd_root: String,
    s3: S3Config,
}

fn files_max() -> usize {
    256
}

fn cache_bytes() -> usize {
    Config::default().cache_bytes
}

#[derive(Parser)]
struct Args {
    /// The relay's config file.
    #[arg(long)]
    config: String,
}

#[tokio::main]
async fn main() -> Result<(), String> {
    let args = Args::parse();
    let text = std::fs::read_to_string(&args.config).map_err(|e| format!("{}: {e}", args.config))?;
    let file: File = toml::from_str(&text).map_err(|e| format!("{}: {e}", args.config))?;
    let dc = file.s3.dc;
    let store = Arc::new(S3Store::new(&file.s3).await?);
    let view = plinth_directory::spawn_etcd_view(file.etcd, plinth_directory::keys::EtcdKeys::new(&file.etcd_root), Duration::from_secs(1));
    let relay = Config { cache_bytes: file.cache_bytes, ..Config::default() };
    let cfg = ShellConfig { listen: file.listen, dc, relay, cache_dir: file.cache_dir.into(), files_max: file.files_max };
    run::<KvCodec, _>(cfg, view, store).await
}
