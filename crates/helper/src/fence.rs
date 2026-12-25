//! How long the engine may go on without this helper, for a planner that
//! restores its groups of one voter elsewhere (`docs/DESIGN.md`, "Self-fence").
//!
//! The engine fences itself in time for the `restore_after_ms` of its own
//! helper (`link::Fence`). So the helper records that value in etcd, and a
//! planner waits for the recorded one, whatever its own is. The record is
//! never shorter than what the engine keeps to: a longer time is recorded
//! before the engine hears of it, a shorter one once the engine said that it
//! keeps to it. Without a record the engine may serve for ever. One does while
//! it is alone in its DC ([`needed`]), and with three voters per group always:
//! its record goes before it hears of a group that still has one voter.

use crate::coord::{Coord, CoordError};
use plinth_core::config::Voters;
use plinth_core::NodeId;
use plinth_directory::ClusterView;
use tokio::sync::watch;

/// How far the engine is with fencing itself once this helper is silent. It
/// only goes on: the record may be there from the last stage on.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Stage {
    /// It serves on, however long that is, and etcd has no record.
    #[default]
    Off,
    /// It hears of the time, and may keep to it.
    Told,
    /// It said that it keeps to it.
    Kept,
}

/// What this helper knows of its engine.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Engine {
    /// Its `voters`, from its `Hello`; `None` before the first.
    pub voters: Option<Voters>,
    /// With one voter per group: how far it is with fencing itself.
    pub stage: Stage,
    /// Etcd has the rest of this, beside this helper's registration.
    pub recorded: bool,
}

impl Engine {
    /// What it may keep to, if that is `after_ms` once it has a fence (0: it
    /// serves on for ever).
    pub fn serves_ms(&self, after_ms: u64) -> u64 {
        match (self.voters, self.stage) {
            (Some(Voters::ONE) | None, Stage::Told | Stage::Kept) => after_ms,
            _ => 0,
        }
    }
}

/// Take note of what the engine said; what is new is not recorded yet.
pub fn learn(engine: &watch::Sender<Engine>, news: impl FnOnce(&mut Engine)) {
    engine.send_if_modified(|e| {
        let was = *e;
        news(e);
        e.recorded &= (e.voters, e.stage) == (was.voters, was.stage);
        *e != was
    });
}

/// Whether another engine may be given the groups of `node`: by `view` its DC
/// has one that takes voters and has a helper, or had one when the time was
/// recorded. While none is there nobody can restore them, and an etcd or a
/// helper that is away has to stop nothing. (An address in etcd says nothing:
/// that of an engine replaced for good stays.) This need not be known in time:
/// a planner restores by itself only with a record, which comes last.
pub fn needed(view: &ClusterView, node: NodeId) -> bool {
    view.fenced_after(node).is_some() || view.helpers.keys().any(|n| *n != node && !view.read_only(*n))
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

/// Bring etcd to what is known of the `engine`: `after_ms` at the key `fence`
/// once it keeps to that, no such key if it never fences itself, and its voters
/// per group at the key `voters`. All of it only beside the helper's
/// `registration` (its keys and their values): a planner that found the helper
/// missing before may have waited for `after_ms` already. False if etcd has
/// another registration, none, or something new since, or if nothing is known.
pub async fn record<K: Coord>(etcd: &K, (fence, voters): (&str, &str), after_ms: u64, engine: Engine, registration: &[(String, Option<String>)]) -> Result<bool, CoordError> {
    let Some(per_group) = engine.voters else { return Ok(false) };
    let set = async |key: &str, value: String| {
        let recorded = etcd.get(key).await?;
        etcd.cas_if(key, recorded.as_deref(), &value, registration).await
    };
    match (per_group, engine.stage) {
        (Voters::ONE, Stage::Kept) => {
            if !set(fence, after_ms.to_string()).await? {
                return Ok(false);
            }
        }
        (Voters::ONE, _) => {}
        _ => etcd.delete(fence).await?,
    }
    set(voters, per_group.get().to_string()).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coord::MemCoord;

    const KEY: &str = "/plinth/fences/4";
    const VOTERS: &str = "/plinth/voters/4";
    /// One voter per group, and it keeps to its time.
    const KEEPS: Engine = Engine { voters: Some(Voters::ONE), stage: Stage::Kept, recorded: false };

    async fn records(etcd: &MemCoord, after_ms: u64, engine: Engine, registration: &[(String, Option<String>)]) -> Result<bool, CoordError> {
        record(etcd, (KEY, VOTERS), after_ms, engine, registration).await
    }

    /// Only an engine with one voter per group that keeps to a time has a
    /// record of it; its voters are there whatever it runs with.
    #[tokio::test]
    async fn an_engine_that_never_fences_itself_has_no_record() {
        let etcd = MemCoord::new();
        let got = async || (etcd.get(KEY).await.unwrap(), etcd.get(VOTERS).await.unwrap());
        let some = |fence: Option<&str>, voters: &str| (fence.map(String::from), Some(voters.to_string()));
        assert_eq!(records(&etcd, 30_000, Engine { voters: None, ..KEEPS }, &[]).await, Ok(false), "it said nothing yet");
        assert_eq!(got().await, (None, None));
        for _ in 0..2 {
            for stage in [Stage::Off, Stage::Told] {
                assert_eq!(records(&etcd, 30_000, Engine { stage, ..KEEPS }, &[]).await, Ok(true));
                assert_eq!(got().await, some(None, "1"), "{stage:?}");
            }
            assert_eq!(records(&etcd, 30_000, KEEPS, &[]).await, Ok(true));
            assert_eq!(got().await, some(Some("30000"), "1"));
            assert_eq!(records(&etcd, 30_000, Engine { voters: Some(Voters::THREE), ..KEEPS }, &[]).await, Ok(true));
            assert_eq!(got().await, some(None, "3"));
        }
    }

    /// Whatever is new is to be recorded, and what is not new wakes nobody.
    #[test]
    fn what_the_engine_says_is_recorded_once() {
        let engine = watch::Sender::new(Engine::default());
        let mut news = engine.subscribe();
        let mut hears = |change: fn(&mut Engine)| {
            learn(&engine, change);
            let new = news.has_changed().unwrap();
            (new, news.borrow_and_update().recorded)
        };
        assert_eq!(hears(|e| e.voters = Some(Voters::ONE)), (true, false));
        assert_eq!(hears(|e| e.recorded = true), (true, true));
        assert_eq!(hears(|e| e.voters = Some(Voters::ONE)), (false, true), "another connection of it");
        assert_eq!(hears(|e| e.stage = Stage::Told), (true, false));
        assert_eq!(hears(|e| e.recorded = true), (true, true));
        assert_eq!(hears(|e| e.voters = Some(Voters::THREE)), (true, false));
    }

    #[test]
    fn only_a_fence_ends_what_an_engine_serves() {
        let serves = |voters, stage| Engine { voters, stage, recorded: false }.serves_ms(30_000);
        for stage in [Stage::Told, Stage::Kept] {
            assert_eq!([None, Some(Voters::ONE), Some(Voters::THREE)].map(|v| serves(v, stage)), [30_000, 30_000, 0], "{stage:?}");
        }
        assert_eq!(serves(Some(Voters::ONE), Stage::Off), 0);
    }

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
                assert_eq!(records(&etcd, after_ms, KEEPS, &[]).await, Ok(true));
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
        assert_eq!(records(&etcd, 30_000, KEEPS, &registration).await, Ok(false), "the helper is gone");
        etcd.put_leased("helper", "a:1", "lease", 10).await.unwrap();
        assert_eq!(records(&etcd, 30_000, KEEPS, &registration).await, Ok(false), "it was registered anew");
        assert_eq!(records(&etcd, 30_000, Engine { voters: Some(Voters::THREE), ..KEEPS }, &registration).await, Ok(false));
        assert_eq!((etcd.get(KEY).await, etcd.get(VOTERS).await), (Ok(None), Ok(None)));
    }

    #[test]
    fn an_engine_alone_in_its_dc_needs_no_fence() {
        let [me, other] = [4, 5].map(NodeId);
        let mut view = ClusterView::default();
        assert!(!needed(&view, me));
        view.peers.insert(me, "p4:1".into());
        assert!(!needed(&view, me));
        view.helpers.insert(me, "h4:1".into());
        view.peers.insert(other, "p5:1".into());
        assert!(!needed(&view, me), "this one took the place of an engine that is gone for good");
        view.helpers.insert(other, "h5:1".into());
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
        assert!(records(&etcd, 30_000, KEEPS, &[]).await.is_err());
    }
}
