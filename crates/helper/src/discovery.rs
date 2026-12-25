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
    /// When the helper was started whose store and feed relay these are (wall
    /// clock, ms).
    pub set_by: u64,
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
    /// A helper of the DC that was started later has another store or feed
    /// relay: its are kept. What differs.
    Differs(String),
}

/// Publish `entry` at `key` by compare-and-swap. A helper without a feed relay
/// keeps the one there. If the store or the relay is another, those of the helper
/// that was started last stay (`DcEntry::set_by`): two helpers with different
/// ones would else replace each other's for ever, and an entry from an older copy
/// of the discovery etcd would stay. One from after `now_ms` was set by a wrong
/// clock and counts as the oldest.
pub async fn publish<C: Coord>(coord: &C, key: &str, mut entry: DcEntry, now_ms: u64) -> Result<Published, CoordError> {
    let old = coord.get(key).await?;
    let mut differs = None;
    if let Some(held) = old.as_deref().and_then(|text| toml::from_str::<DcEntry>(text).ok()) {
        if held.claim != entry.claim {
            return Ok(Published::Claimed(held.claim));
        }
        entry.feed_relay = entry.feed_relay.or_else(|| held.feed_relay.clone());
        let of = |e: &DcEntry| (e.s3.clone(), e.feed_relay.clone());
        let same = of(&held) == of(&entry);
        if !same && held.set_by >= entry.set_by && held.set_by <= now_ms {
            let shown = |e: &DcEntry| format!("{} and feed_relay {:?}", e.s3.as_ref().map_or("no store".into(), |s| format!("home_s3 {} {:?}", s.endpoint, s.bucket)), e.feed_relay);
            differs = Some(format!("a helper started later published {} for this DC, and this one has {}", shown(&held), shown(&entry)));
        }
        if same || differs.is_some() {
            (entry.s3, entry.feed_relay, entry.set_by) = (held.s3.clone(), held.feed_relay.clone(), held.set_by);
        }
        if held == entry {
            return Ok(differs.map_or(Published::Same, Published::Differs));
        }
    }
    let new = toml::to_string(&entry).map_err(|e| CoordError(format!("discovery entry: {e}")))?;
    if !coord.cas(key, old.as_deref(), &new).await? {
        return Ok(Published::Raced);
    }
    Ok(differs.map_or(Published::Written, Published::Differs))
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
        DcEntry { claim: claim.into(), doors: vec![(door, format!("h{door}:7000"))], set_by: 1, s3: None, feed_relay: Some("relay:1".into()) }
    }

    /// The helpers of a DC have to have one feed relay and one store. If one has
    /// no relay the entry keeps the others'. If two differ, the one that was started
    /// last has its own there, and the other says so instead of taking turns with it.
    #[tokio::test]
    async fn helpers_with_other_settings_do_not_take_turns() {
        let c = MemCoord::default();
        let key = dc_key("root", DcId(1));
        let with = |started, door, relay: Option<&str>| DcEntry { set_by: started, feed_relay: relay.map(String::from), ..entry("a", door) };
        let held = || async { toml::from_str::<DcEntry>(&c.get(&key).await.unwrap().unwrap()).unwrap() };
        assert_eq!(publish(&c, &key, with(10, 1, Some("old:1")), 90).await, Ok(Published::Written));
        let older = c.get(&key).await.unwrap().unwrap();
        for started in [9, 11] {
            assert_eq!(publish(&c, &key, with(started, 1, None), 90).await, Ok(Published::Same));
        }
        // A new address, given to one helper after the other.
        assert_eq!(publish(&c, &key, with(20, 1, Some("new:1")), 90).await, Ok(Published::Written));
        for _ in 0..2 {
            let other = publish(&c, &key, with(11, 1, Some("old:1")), 90).await;
            assert!(matches!(&other, Ok(Published::Differs(what)) if what.contains("old:1") && what.contains("new:1")), "{other:?}");
            assert_eq!(held().await, with(20, 1, Some("new:1")));
        }
        // Its doors count all the same.
        assert!(matches!(publish(&c, &key, with(11, 2, Some("old:1")), 90).await, Ok(Published::Differs(_))));
        assert_eq!(held().await, with(20, 2, Some("new:1")));
        assert_eq!(publish(&c, &key, with(30, 2, Some("new:1")), 90).await, Ok(Published::Same));

        // The store is put back from an older copy: every helper started since
        // has the newer setting. (They kept the older one for ever.)
        c.put(&key, &older).await.unwrap();
        assert_eq!(publish(&c, &key, with(20, 2, Some("new:1")), 90).await, Ok(Published::Written));
        assert_eq!(held().await, with(20, 2, Some("new:1")));

        // One whose clock was ahead when it was started does not have the last
        // word for as long as it was ahead.
        assert_eq!(publish(&c, &key, with(5_000, 2, Some("ahead:1")), 5_000).await, Ok(Published::Written));
        assert_eq!(publish(&c, &key, with(40, 2, Some("new:1")), 90).await, Ok(Published::Written));
        assert_eq!(held().await, with(40, 2, Some("new:1")));
    }

    #[tokio::test]
    async fn an_entry_is_created_then_replaced_only_under_its_own_claim() {
        let c = MemCoord::default();
        let key = dc_key("root", DcId(7));
        assert_eq!(key, "root/dc/7");
        assert_eq!(publish(&c, &key, entry("a", 1), 9).await, Ok(Published::Written));
        assert_eq!(publish(&c, &key, entry("a", 1), 9).await, Ok(Published::Same));
        assert_eq!(publish(&c, &key, entry("a", 2), 9).await, Ok(Published::Written));
        assert_eq!(publish(&c, &key, entry("b", 3), 9).await, Ok(Published::Claimed("a".into())), "two DCs never claim one id");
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
        publish(c.as_ref(), &dc_key("root", DcId(2)), entry("a", 1), 9).await.unwrap();
        assert_eq!(d.lookup(DcId(2), false).await, Some(entry("a", 1)));
        publish(c.as_ref(), &dc_key("root", DcId(2)), entry("a", 2), 9).await.unwrap();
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
        publish(&d.coord, &key, none.clone(), 9).await.unwrap();
        assert_eq!(d.lookup(DcId(2), false).await, Some(none.clone()));
        publish(&d.coord, &key, entry("a", 1), 9).await.unwrap();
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
