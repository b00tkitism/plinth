//! The relay's accept loop when the process runs out of file descriptors.
//! Alone in its process: it takes every descriptor.

use plinth_core::DcId;
use plinth_feedrelay::shell::{run, KvCodec, ShellConfig};
use plinth_feedrelay::Config;
use plinth_helper::store::MemStore;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::time::Duration;

/// An accept that fails ends no listener: consumers are taken again once
/// descriptors are free.
#[tokio::test]
async fn consumers_are_taken_again_after_the_descriptors_ran_out() {
    let addr: SocketAddr = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let cache_dir = std::env::temp_dir().join(format!("feedrelay-accept-{}", std::process::id()));
    let cfg = ShellConfig { listen: addr.to_string(), dc: DcId(1), relay: Config::default(), cache_dir: cache_dir.clone(), files_max: 4 };
    let (_view, view) = tokio::sync::watch::channel(Arc::default());
    let relay = tokio::spawn(run::<KvCodec, _>(cfg, view, Arc::new(MemStore::new(DcId(1)))));
    let pause = || tokio::time::sleep(Duration::from_millis(300));
    pause().await;
    let mut held = Vec::new();
    while let Ok(f) = std::fs::File::open("/dev/null") {
        held.push(f);
    }
    // One is free for the consumer's own end.
    held.pop();
    let first = TcpStream::connect(addr).expect("the listener's queue takes it");
    pause().await;
    drop((held, first));
    pause().await;
    assert!(TcpStream::connect(addr).is_ok(), "nobody listens any more");
    assert!(!relay.is_finished());
    let _ = std::fs::remove_dir_all(&cache_dir);
}
