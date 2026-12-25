//! How long the engine may go on without this helper, for a planner that
//! restores its groups of one voter elsewhere (`docs/DESIGN.md`, "Self-fence").
//!
//! The engine fences itself in time for the `restore_after_ms` of its own
//! helper (`link::Fence`). So the helper records that value in etcd, and a
//! planner waits for the recorded one, whatever its own is. The record is
//! never shorter than what the engine keeps to: a longer time is recorded
//! before the engine hears of it, a shorter one once the engine said that it
//! keeps to it. Without a record the engine may serve for ever, as one does
//! while it is alone in its DC ([`needed`]).

use crate::coord::{Coord, CoordError};
use plinth_core::NodeId;
use plinth_directory::ClusterView;

/// How far the engine is with fencing itself once this helper is silent. It
/// only goes on: the record may be there from the last stage on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    /// It serves on, however long that is, and etcd has no record.
    Off,
    /// It hears of the time, and may keep to it.
    Told,
    /// It said that it keeps to it.
    Kept,
}

/// Whether another engine may be given the groups of `node`: by `view` its DC
/// has one that takes voters, or had one when the time was recorded. While none
/// is there nobody can restore them, and an etcd or a helper that is away has
/// to stop nothing. This need not be known in time: a planner restores by
/// itself only with a record, which comes last.
pub fn needed(view: &ClusterView, node: NodeId) -> bool {
    view.fenced_after(node).is_some() || view.peers.keys().any(|n| *n != node && !view.read_only(*n))
}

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

/// The engine keeps to `after_ms`: record it at `key`, but only beside the
/// helper's `registration` (its keys and their values). A planner that found
/// the helper missing before may have waited that long already. False if etcd
/// has another registration, none, or a new record since.
pub async fn record<K: Coord>(etcd: &K, key: &str, after_ms: u64, registration: &[(String, Option<String>)]) -> Result<bool, CoordError> {
    let recorded = etcd.get(key).await?;
    etcd.cas_if(key, recorded.as_deref(), &after_ms.to_string(), registration).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coord::MemCoord;

    const KEY: &str = "/plinth/fences/4";

    /// An engine that still keeps to the time of the helper before, or was told
    /// that of this one: the record covers both, at every moment.
    #[tokio::test]
    async fn the_record_is_never_shorter_than_what_the_engine_keeps_to() {
        let rows = [
            (Some("30000"), 120_000, Some("120000")),
            (Some("120000"), 30_000, Some("120000")),
            (Some("30000"), 30_000, Some("30000")),
            (None, 30_000, None),
            (Some("30000"), 0, None),
            (None, 0, None),
        ];
        for (old, after_ms, told) in rows {
            let etcd = MemCoord::new();
            if let Some(old) = old {
                etcd.put(KEY, old).await.unwrap();
            }
            before(&etcd, KEY, after_ms).await.unwrap();
            assert_eq!(etcd.get(KEY).await.unwrap().as_deref(), told, "{old:?} to {after_ms}: the engine hears of it");
            if after_ms > 0 {
                assert_eq!(record(&etcd, KEY, after_ms, &[]).await, Ok(true));
                assert_eq!(etcd.get(KEY).await.unwrap(), Some(after_ms.to_string()), "{old:?} to {after_ms}: the engine keeps to it");
            }
        }
    }

    /// A planner counts from when it found the helper missing. So a record that
    /// comes after that, however late, is not written.
    #[tokio::test]
    async fn a_time_is_recorded_only_beside_the_registration() {
        let etcd = MemCoord::new();
        let lease = etcd.put_leased("helper", "a:1", "lease", 10).await.unwrap();
        let registration = [("helper".to_string(), Some("a:1".to_string())), ("lease".to_string(), Some(lease.to_string()))];
        etcd.expire_leases();
        assert_eq!(record(&etcd, KEY, 30_000, &registration).await, Ok(false), "the helper is gone");
        etcd.put_leased("helper", "a:1", "lease", 10).await.unwrap();
        assert_eq!(record(&etcd, KEY, 30_000, &registration).await, Ok(false), "it was registered anew");
        assert_eq!(etcd.get(KEY).await, Ok(None));
    }

    #[test]
    fn an_engine_alone_in_its_dc_needs_no_fence() {
        let [me, other] = [4, 5].map(NodeId);
        let mut view = ClusterView::default();
        assert!(!needed(&view, me));
        view.peers.insert(me, "p4:1".into());
        assert!(!needed(&view, me));
        view.peers.insert(other, "p5:1".into());
        assert!(needed(&view, me));
        view.readers.insert(other, String::new());
        assert!(!needed(&view, me), "a read-only engine takes no voters");
        view.fences.insert(me, "0".into());
        assert!(!needed(&view, me));
        view.fences.insert(me, "30000".into());
        assert!(needed(&view, me), "a planner may go by the record");
    }

    #[tokio::test]
    async fn an_etcd_that_is_away_keeps_the_engine_from_hearing_of_it() {
        let etcd = MemCoord::new();
        etcd.set_down(true);
        for after_ms in [0, 30_000] {
            assert!(before(&etcd, KEY, after_ms).await.is_err());
        }
        assert!(record(&etcd, KEY, 30_000, &[]).await.is_err());
    }
}
