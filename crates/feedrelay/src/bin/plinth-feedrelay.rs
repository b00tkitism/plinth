//! The feed relay for the kv engine (`plinth-kvtest`): an engine's own
//! relay binary is this file with its `FeedCodec`.
//!
//! `plinth-feedrelay --config relay.toml`:
//!
//! ```toml
//! listen = "0.0.0.0:7600"
//! cache_dir = "/var/lib/plinth/feedrelay"
//! files_max = 256          # segments kept downloaded
//! cache_bytes = 8388608    # record bytes cached per group
//! etcd = ["http://etcd1:2379"]
//! etcd_root = "/plinth/dc1"
//! [s3]                     # as the helper's [[s3]] entry for this DC
//! ```

use clap::Parser;
use plinth_core::engine::CoreError;
use plinth_feedrelay::shell::{run, FeedCodec, ShellConfig};
use plinth_feedrelay::{Config, Upstream};
use plinth_helper::config::S3Config;
use plinth_helper::store::S3Store;
use plinth_kvtest::{KvReply, KvRequest};
use plinth_wire::{FeedAnswer, FeedInfoAnswer};
use std::sync::Arc;
use std::time::Duration;

struct Kv;

impl FeedCodec for Kv {
    type Request = KvRequest;
    type Reply = KvReply;
    type Push = ();

    fn feed_reply((chunks, not_leader, rewound): FeedAnswer) -> KvReply {
        KvReply::Feed { chunks, not_leader, rewound }
    }

    fn retry_reply() -> KvReply {
        KvReply::Err(CoreError::RetryLater { ms: 100 })
    }

    fn feed_answer(reply: KvReply) -> Result<FeedAnswer, Upstream> {
        match reply {
            KvReply::Feed { chunks, not_leader, rewound } => Ok((chunks, not_leader, rewound)),
            _ => Err(Upstream::Retry),
        }
    }

    fn info_answer(reply: KvReply) -> Result<FeedInfoAnswer, Upstream> {
        match reply {
            KvReply::FeedInfo { infos, not_leader } => Ok((infos, not_leader)),
            _ => Err(Upstream::Retry),
        }
    }
}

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
    run::<Kv, _>(cfg, view, store).await
}
