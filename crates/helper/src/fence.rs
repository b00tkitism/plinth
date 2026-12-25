//! How long the engine may go on without this helper, for a planner that
//! restores its groups of one voter elsewhere (`docs/DESIGN.md`, "Self-fence").
//!
//! The engine fences itself in time for the `restore_after_ms` of its own
//! helper (`link::Fence`). So the helper records that value in etcd, and a
//! planner waits for the recorded one, whatever its own is. The record is
//! never shorter than what the engine keeps to: a longer time is recorded
//! before the engine hears of it, a shorter one once the engine said that it
//! keeps to it. Without a record the engine may serve for ever: with three
//! voters per group it never fences itself, so its record goes before it hears
//! of a group that still has one ([`Told`]).

use crate::coord::{Coord, CoordError};
use plinth_core::config::Voters;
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

/// What the engine said of itself, and whether etcd has it ([`record`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Told {
    /// Its `voters`, from its `Hello`.
    pub voters: Option<Voters>,
    /// With one voter per group: it keeps to the silence it was told
    /// (`FromEngine::KeptAlive`).
    pub keeps: bool,
    /// Etcd has the rest of this.
    pub recorded: bool,
}

/// The engine said this now.
pub fn tell(told: &watch::Sender<Told>, voters: Voters, keeps: bool) {
    told.send_if_modified(|t| {
        let new = (Some(voters), keeps) != (t.voters, t.keeps);
        if new {
            *t = Told { voters: Some(voters), keeps, recorded: false };
        }
        new
    });
}

/// Keep etcd at what the engine `told`: `after_ms` at the key `fence` while it
/// fences itself in time for that, no such key if it never does, and its
/// voters per group at `voters`.
pub async fn record<K: Coord>(etcd: K, (fence, voters): (String, String), after_ms: u64, told: watch::Sender<Told>) {
    let mut news = told.subscribe();
    while let Ok(now) = news.wait_for(|t| !t.recorded && t.voters.is_some()).await.map(|t| *t) {
        let Some(per_group) = now.voters else { continue };
        let done = async {
            match (per_group, now.keeps) {
                (Voters::ONE, true) => etcd.put(&fence, &after_ms.to_string()).await?,
                (Voters::ONE, false) => {}
                _ => etcd.delete(&fence).await?,
            }
            etcd.put(&voters, &per_group.get().to_string()).await
        };
        match done.await {
            Ok(()) => {
                told.send_if_modified(|t| {
                    let same = *t == now;
                    t.recorded = same;
                    same
                });
            }
            Err(e) => {
                eprintln!("plinth-helper: recording what the engine runs with: {e}");
                tokio::time::sleep(RETRY).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coord::MemCoord;
    use std::sync::Arc;

    const KEY: &str = "/plinth/fences/4";
    const VOTERS: &str = "/plinth/voters/4";

    /// The engine changes to three voters per group and back, also while etcd
    /// is away or a write is on its way: what is recorded in the end is what it
    /// said last, and nobody hears of it before.
    #[tokio::test(start_paused = true)]
    async fn an_engine_that_never_fences_itself_has_no_record() {
        let etcd = Arc::new(MemCoord::new());
        let says = watch::Sender::new(Told::default());
        tokio::spawn(record(etcd.clone(), (KEY.into(), VOTERS.into()), 30_000, says.clone()));
        let got = async || (etcd.get(KEY).await.unwrap(), etcd.get(VOTERS).await.unwrap());
        let some = |fence: Option<&str>, voters: &str| (fence.map(String::from), Some(voters.to_string()));
        for _ in 0..2 {
            tell(&says, Voters::ONE, false);
            tokio::time::sleep(RETRY).await;
            assert_eq!(got().await, some(None, "1"), "it was told nothing yet");
            tell(&says, Voters::ONE, true);
            tokio::time::sleep(RETRY).await;
            assert_eq!(got().await, some(Some("30000"), "1"));
            etcd.set_down(true);
            tell(&says, Voters::THREE, false);
            tokio::time::sleep(RETRY * 5).await;
            assert!(!says.borrow().recorded, "etcd is away");
            etcd.set_down(false);
            says.subscribe().wait_for(|t| t.recorded).await.unwrap();
            assert_eq!(got().await, some(None, "3"));
            // Another connection of the same engine: nothing to wait for.
            tell(&says, Voters::THREE, false);
            assert!(says.borrow().recorded);
        }
        // Another word while a write is on its way, which does not count then.
        tell(&says, Voters::ONE, true);
        tokio::task::yield_now().await;
        tell(&says, Voters::THREE, false);
        says.subscribe().wait_for(|t| t.recorded).await.unwrap();
        assert_eq!(got().await, some(None, "3"));
    }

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
            let says = watch::Sender::new(Told::default());
            tokio::spawn(record(etcd.clone(), (KEY.into(), VOTERS.into()), after_ms, says.clone()));
            tell(&says, Voters::ONE, false);
            tokio::time::sleep(RETRY * 5).await;
            assert_eq!(etcd.get(KEY).await.unwrap().as_deref(), told, "{old:?} to {after_ms}: no answer yet");
            if after_ms == 0 {
                continue;
            }
            etcd.set_down(true);
            tell(&says, Voters::ONE, true);
            tokio::time::sleep(RETRY * 5).await;
            etcd.set_down(false);
            tokio::time::sleep(RETRY * 2).await;
            assert!(says.borrow().recorded);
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
