//! How long the engine may go on without this helper, for a planner that
//! restores its groups of one voter elsewhere (`docs/DESIGN.md`, "Self-fence").
//!
//! The engine fences itself in time for the `restore_after_ms` of its own
//! helper (`link::Fence`). So the helper records that value in etcd, and a
//! planner waits for the recorded one, whatever its own is. The record is
//! never shorter than what the engine keeps to: a longer time is recorded
//! before the engine hears of it, a shorter one once the engine said that it
//! keeps to it. Without a record the engine may serve for ever.

use crate::coord::{Coord, CoordError};
use std::time::Duration;
use tokio::sync::watch;

/// Pause between tries to write the record.
const RETRY: Duration = Duration::from_secs(1);

/// The engine is about to hear of `after_ms` (0: never to fence itself): the
/// record at `key` must not be shorter by then.
pub async fn before<K: Coord>(etcd: &K, key: &str, after_ms: u64) -> Result<(), CoordError> {
    if after_ms == 0 {
        return etcd.delete(key).await;
    }
    let recorded = etcd.get(key).await?.and_then(|ms| ms.parse::<u64>().ok());
    match recorded.is_some_and(|ms| ms < after_ms) {
        true => etcd.put(key, &after_ms.to_string()).await,
        false => Ok(()),
    }
}

/// Record `after_ms` at `key` once the engine keeps to it (`kept`).
pub async fn once_kept<K: Coord>(etcd: K, key: String, after_ms: u64, mut kept: watch::Receiver<bool>) {
    if kept.wait_for(|kept| *kept).await.is_err() {
        return;
    }
    while let Err(e) = etcd.put(&key, &after_ms.to_string()).await {
        eprintln!("plinth-helper: recording how long the engine serves without a helper: {e}");
        tokio::time::sleep(RETRY).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coord::MemCoord;
    use std::sync::Arc;

    const KEY: &str = "/plinth/fences/4";

    /// An engine that still keeps to the time of the helper before, or was told
    /// that of this one: the record covers both, at every moment.
    #[tokio::test(start_paused = true)]
    async fn the_record_is_never_shorter_than_what_the_engine_keeps_to() {
        let rows = [
            (Some("30000"), 120_000, Some("120000"), Some("120000")),
            (Some("120000"), 30_000, Some("120000"), Some("30000")),
            (Some("30000"), 30_000, Some("30000"), Some("30000")),
            (None, 30_000, None, Some("30000")),
            (Some("30000"), 0, None, None),
            (None, 0, None, None),
        ];
        for (old, after_ms, told, kept) in rows {
            let etcd = Arc::new(MemCoord::new());
            if let Some(old) = old {
                etcd.put(KEY, old).await.unwrap();
            }
            before(&etcd, KEY, after_ms).await.unwrap();
            assert_eq!(etcd.get(KEY).await.unwrap().as_deref(), told, "{old:?} to {after_ms}: the engine hears of it");
            let says = watch::Sender::new(false);
            let task = tokio::spawn(once_kept(etcd.clone(), KEY.into(), after_ms, says.subscribe()));
            tokio::time::sleep(RETRY * 5).await;
            assert_eq!(etcd.get(KEY).await.unwrap().as_deref(), told, "{old:?} to {after_ms}: no answer yet");
            if after_ms == 0 {
                continue;
            }
            etcd.set_down(true);
            says.send_replace(true);
            tokio::time::sleep(RETRY * 5).await;
            etcd.set_down(false);
            task.await.unwrap();
            assert_eq!(etcd.get(KEY).await.unwrap().as_deref(), kept, "{old:?} to {after_ms}: the engine keeps to it");
        }
    }

    #[tokio::test]
    async fn an_etcd_that_is_away_keeps_the_engine_from_hearing_of_it() {
        let etcd = MemCoord::new();
        etcd.set_down(true);
        for after_ms in [0, 30_000] {
            assert!(before(&etcd, KEY, after_ms).await.is_err());
        }
    }
}
