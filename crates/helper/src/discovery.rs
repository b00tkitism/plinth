//! The global discovery etcd (docs/SCALE.md, "Discovery"): one small
//! entry per DC, `<root>/dc/<dc id>`, naming its front doors, S3 store and
//! feed relay. Separate from every DC's own etcd and reached through
//! `Coord` (`MemCoord` in tests).
//!
//! A DC's helpers publish its entry by compare-and-swap: created if
//! absent, else replaced only from the value just read, and only if that
//! value carries the same `claim` (so two DCs never hold one id). Lookups
//! are cached, capped by `memory_mib`; a lookup that fails keeps the cached
//! entry, so DCs already known keep working while discovery is down.

use crate::config::S3Config;
use crate::coord::{Coord, CoordError};
use plinth_core::control::FRONT_DOORS_MAX;
use plinth_core::{DcId, NodeId};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Mutex;

/// One DC's entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DcEntry {
    /// Who owns the id: a DC publishes only over an entry of its own claim.
    pub claim: String,
    /// Front doors: (node number inside the DC, peer address), at most
    /// `FRONT_DOORS_MAX`. Numbers, not ids: TOML integers stop below 2^63
    /// (`DcEntry::door_ids` gives the ids).
    pub doors: Vec<(u64, String)>,
    /// Its S3 store, for reads of objects its groups wrote.
    pub s3: Option<S3Config>,
    /// Its feed relay's address.
    pub feed_relay: Option<String>,
}

/// The key of `dc`'s entry.
pub fn dc_key(root: &str, dc: DcId) -> String {
    format!("{root}/dc/{}", dc.0)
}

/// The front doors of a DC from its view: the first `FRONT_DOORS_MAX`
/// engines (by node id) whose helper is registered, by their number inside
/// the DC.
pub fn doors_of(peers: &BTreeMap<NodeId, String>, helpers: &BTreeMap<NodeId, String>) -> Vec<(u64, String)> {
    peers.iter().filter(|(n, _)| helpers.contains_key(n)).take(FRONT_DOORS_MAX).map(|(n, a)| (n.number(), a.clone())).collect()
}

impl DcEntry {
    /// The front doors as node ids of `dc`, the DC this entry is of (a
    /// number out of range is left out).
    pub fn door_ids(&self, dc: DcId) -> Vec<(NodeId, String)> {
        self.doors.iter().filter_map(|(n, a)| Some((NodeId::in_dc(dc, *n)?, a.clone()))).collect()
    }
}

/// What a publish did.
#[derive(Debug, PartialEq, Eq)]
pub enum Published {
    /// The entry was created or replaced.
    Written,
    /// It already said this.
    Same,
    /// Another writer changed it since it was read: try again later.
    Raced,
    /// Another claim holds the id: never overwritten.
    Claimed(String),
}

/// Publish `entry` at `key` by compare-and-swap.
pub async fn publish<C: Coord>(coord: &C, key: &str, entry: &DcEntry) -> Result<Published, CoordError> {
    let new = toml::to_string(entry).map_err(|e| CoordError(format!("discovery entry: {e}")))?;
    let old = coord.get(key).await?;
    if let Some(text) = &old {
        if let Ok(held) = toml::from_str::<DcEntry>(text) {
            if held.claim != entry.claim {
                return Ok(Published::Claimed(held.claim));
            }
            if &held == entry {
                return Ok(Published::Same);
            }
        }
    }
    Ok(if coord.cas(key, old.as_deref(), &new).await? { Published::Written } else { Published::Raced })
}

/// Entries kept per MiB of `memory_mib`: an entry with its doors is
/// about 1 KB, so a 1 GB budget keeps 4,096 DCs in about 4 MB.
pub const CACHED_PER_MIB: usize = 4;

/// Cached entries, least recently used dropped first.
pub struct Cache {
    entries: BTreeMap<DcId, (DcEntry, u64)>,
    clock: u64,
    cap: usize,
}

impl Cache {
    pub fn new(memory_mib: u64) -> Self {
        let cap = usize::try_from(memory_mib).unwrap_or(usize::MAX).saturating_mul(CACHED_PER_MIB).max(1);
        Self { entries: BTreeMap::new(), clock: 0, cap }
    }

    fn get(&mut self, dc: DcId) -> Option<DcEntry> {
        self.clock += 1;
        let (e, used) = self.entries.get_mut(&dc)?;
        *used = self.clock;
        Some(e.clone())
    }

    fn put(&mut self, dc: DcId, entry: DcEntry) {
        self.clock += 1;
        if !self.entries.contains_key(&dc) && self.entries.len() >= self.cap {
            // O(entries), once per new DC past the cap: rare.
            if let Some(old) = self.entries.iter().min_by_key(|(_, (_, used))| *used).map(|(dc, _)| *dc) {
                self.entries.remove(&old);
            }
        }
        self.entries.insert(dc, (entry, self.clock));
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// The global discovery store with its cache.
pub struct Discovery<C> {
    pub coord: C,
    pub root: String,
    pub cache: Mutex<Cache>,
}

impl<C: Coord> Discovery<C> {
    pub fn new(coord: C, root: String, memory_mib: u64) -> Self {
        Self { coord, root, cache: Mutex::new(Cache::new(memory_mib)) }
    }

    /// `dc`'s entry: from the cache unless `fresh` or it names no front door,
    /// else read. A read that fails, or finds nothing, gives the cached entry
    /// if any.
    pub async fn lookup(&self, dc: DcId, fresh: bool) -> Option<DcEntry> {
        if !fresh {
            if let Some(e) = self.cache.lock().ok()?.get(dc).filter(|e| !e.doors.is_empty()) {
                return Some(e);
            }
        }
        let read = self.coord.get(&dc_key(&self.root, dc)).await.ok().flatten().and_then(|t| toml::from_str::<DcEntry>(&t).ok());
        let mut cache = self.cache.lock().ok()?;
        match read {
            Some(e) => {
                cache.put(dc, e.clone());
                Some(e)
            }
            None => cache.get(dc),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coord::MemCoord;

    fn entry(claim: &str, door: u64) -> DcEntry {
        DcEntry { claim: claim.into(), doors: vec![(door, format!("h{door}:7000"))], s3: None, feed_relay: Some("relay:1".into()) }
    }

    #[tokio::test]
    async fn an_entry_is_created_then_replaced_only_under_its_own_claim() {
        let c = MemCoord::default();
        let key = dc_key("root", DcId(7));
        assert_eq!(key, "root/dc/7");
        assert_eq!(publish(&c, &key, &entry("a", 1)).await, Ok(Published::Written));
        assert_eq!(publish(&c, &key, &entry("a", 1)).await, Ok(Published::Same));
        assert_eq!(publish(&c, &key, &entry("a", 2)).await, Ok(Published::Written));
        assert_eq!(publish(&c, &key, &entry("b", 3)).await, Ok(Published::Claimed("a".into())), "two DCs never claim one id");
        let held: DcEntry = toml::from_str(&c.get(&key).await.unwrap().unwrap()).unwrap();
        assert_eq!(held, entry("a", 2));
        assert_eq!(held.door_ids(DcId(65_535)), vec![(NodeId(65_535 << 48 | 2), "h2:7000".to_string())], "an id past 2^63 from its number");
        assert!(DcEntry { doors: vec![(0, "x".into())], ..entry("a", 1) }.door_ids(DcId(7)).is_empty(), "0 is no node");
    }

    #[test]
    fn doors_are_engines_with_a_helper_capped() {
        let id = |n| NodeId::in_dc(DcId(3), n).unwrap();
        let peers: BTreeMap<NodeId, String> = (1..=40).map(|n| (id(n), format!("p{n}"))).collect();
        let mut helpers: BTreeMap<NodeId, String> = (1..=40).map(|n| (id(n), String::new())).collect();
        helpers.remove(&id(1));
        let doors = doors_of(&peers, &helpers);
        assert_eq!(doors.len(), FRONT_DOORS_MAX);
        assert_eq!(doors[0], (2, "p2".to_string()), "node 1 has no helper; doors by number");
    }

    #[tokio::test]
    async fn lookups_are_cached_and_survive_an_outage() {
        let c = std::sync::Arc::new(MemCoord::default());
        let d = Discovery::new(c.clone(), "root".into(), 1);
        assert_eq!(d.lookup(DcId(2), false).await, None, "no entry");
        publish(c.as_ref(), &dc_key("root", DcId(2)), &entry("a", 1)).await.unwrap();
        assert_eq!(d.lookup(DcId(2), false).await, Some(entry("a", 1)));
        publish(c.as_ref(), &dc_key("root", DcId(2)), &entry("a", 2)).await.unwrap();
        assert_eq!(d.lookup(DcId(2), false).await, Some(entry("a", 1)), "cached");
        assert_eq!(d.lookup(DcId(2), true).await, Some(entry("a", 2)), "fresh");
        c.delete(&dc_key("root", DcId(2))).await.unwrap();
        assert_eq!(d.lookup(DcId(2), true).await, Some(entry("a", 2)), "gone or down: the cached entry");
    }

    /// An entry without front doors is no answer: it is read again until it has
    /// some.
    #[tokio::test]
    async fn an_entry_without_doors_is_read_again() {
        let d = Discovery::new(MemCoord::default(), "root".into(), 1);
        let (key, none) = (dc_key("root", DcId(2)), DcEntry { doors: vec![], ..entry("a", 1) });
        publish(&d.coord, &key, &none).await.unwrap();
        assert_eq!(d.lookup(DcId(2), false).await, Some(none.clone()));
        publish(&d.coord, &key, &entry("a", 1)).await.unwrap();
        d.coord.set_down(true);
        assert_eq!(d.lookup(DcId(2), false).await, Some(none), "discovery is down: what is known");
        d.coord.set_down(false);
        assert_eq!(d.lookup(DcId(2), false).await, Some(entry("a", 1)));
    }

    #[test]
    fn the_cache_drops_the_least_recently_used() {
        let mut c = Cache::new(1);
        for dc in 1..=4 {
            c.put(DcId(dc), entry("a", dc.into()));
        }
        c.get(DcId(1));
        c.put(DcId(5), entry("a", 5));
        assert_eq!(c.len(), 4);
        assert!(c.get(DcId(2)).is_none() && c.get(DcId(1)).is_some());
        assert!(!c.is_empty());
    }
}
