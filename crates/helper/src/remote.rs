//! Other DCs' S3 stores, read only: the fallback of a fetch this DC's
//! stores cannot serve (docs/SCALE.md, "S3 keys"). Every object key names
//! its DC (`<dc>/<group>/...`), so the store to ask is that DC's, taken from
//! its discovery entry. The clients are a small LRU: one per DC asked
//! lately, at most `REMOTE_STORES_MAX`, never one per DC that exists.

use crate::config::S3Config;
use crate::coord::Coord;
use crate::discovery::Discovery;
use plinth_core::DcId;
use std::collections::VecDeque;
use std::future::Future;
use std::sync::{Arc, Mutex};

/// Most clients held. A fetch from another DC's store is rare (a key moved
/// in from there, or a restore); the clients of the last few are kept.
pub const REMOTE_STORES_MAX: usize = 16;

/// The DCs other than `own` named by `keys` (the first part of an object
/// key), in first-seen order, each once.
pub fn dcs_of_keys(keys: &[String], own: DcId) -> Vec<DcId> {
    let mut out = Vec::new();
    for key in keys {
        let dc = key.split('/').next().and_then(|d| d.parse::<u16>().ok()).map(DcId);
        if let Some(dc) = dc.filter(|d| *d != own && d.check().is_ok() && !out.contains(d)) {
            out.push(dc);
        }
    }
    out
}

/// The stores of the other DCs `keys` name (a keyed fetch's fallback,
/// `jobs::fetch`; base, side and latest-export fetches read this DC's
/// stores only): a held client as it is, else one made from the DC's
/// discovery entry. A DC with neither (no discovery, no entry, an entry
/// without a store) is left out.
pub async fn stores_for<S, C, Fut>(keys: &[String], own: DcId, held: &RemoteStores<S>, found: Option<&Discovery<C>>, open: impl Fn(S3Config) -> Fut) -> Vec<Arc<S>>
where
    C: Coord,
    Fut: Future<Output = Result<S, String>>,
{
    let mut out = Vec::new();
    for dc in dcs_of_keys(keys, own) {
        let entry = match found {
            Some(d) if !held.holds(dc) => d.lookup(dc, false).await.and_then(|e| e.s3),
            _ => None,
        };
        out.extend(held.get(dc, entry, &open).await);
    }
    out
}

/// The clients of other DCs' stores, most recently used last.
pub struct RemoteStores<S> {
    held: Mutex<VecDeque<(DcId, Arc<S>)>>,
    cap: usize,
}

impl<S> RemoteStores<S> {
    pub fn new(cap: usize) -> Self {
        Self { held: Mutex::new(VecDeque::new()), cap: cap.max(1) }
    }

    /// The client of `dc`'s store: the held one, else one made by `open`
    /// from `config` (the DC's discovery entry; `None`: the entry names no
    /// store, or discovery is down) and held, the least recently used one
    /// going past the cap. `None` if there is none to ask.
    pub async fn get<Fut>(&self, dc: DcId, config: Option<S3Config>, open: impl Fn(S3Config) -> Fut) -> Option<Arc<S>>
    where
        Fut: Future<Output = Result<S, String>>,
    {
        if let Some(s) = self.take(dc) {
            self.put(dc, s.clone());
            return Some(s);
        }
        let config = config.filter(|c| c.dc == dc)?;
        let store = match open(config).await {
            Ok(s) => Arc::new(s),
            Err(e) => {
                eprintln!("plinth-helper: S3 store of DC {}: {e}", dc.0);
                return None;
            }
        };
        self.put(dc, store.clone());
        Some(store)
    }

    /// Whether `dc`'s client is held (without using it).
    pub fn holds(&self, dc: DcId) -> bool {
        crate::store::lock(&self.held).iter().any(|(d, _)| *d == dc)
    }

    /// Clients held.
    pub fn len(&self) -> usize {
        crate::store::lock(&self.held).len()
    }

    fn take(&self, dc: DcId) -> Option<Arc<S>> {
        let mut held = crate::store::lock(&self.held);
        let at = held.iter().position(|(d, _)| *d == dc)?;
        held.remove(at).map(|(_, s)| s)
    }

    fn put(&self, dc: DcId, store: Arc<S>) {
        let mut held = crate::store::lock(&self.held);
        held.retain(|(d, _)| *d != dc);
        held.push_back((dc, store));
        while held.len() > self.cap {
            held.pop_front();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{MemStore, ObjectStore};

    fn s3(dc: u16) -> Option<S3Config> {
        let text = format!("dc = {dc}\nendpoint = \"http://s3.{dc}\"\nbucket = \"b\"\naccess_key_env = \"K\"\nsecret_key_env = \"S\"\n");
        Some(toml::from_str(&text).unwrap())
    }

    #[test]
    fn the_dcs_of_keys_are_the_other_ones_each_once() {
        let keys: Vec<String> = ["1/5/warm/1", "7/9/warm/2", "7/9/snap/3", "0/1/x", "x/1", "65535/2/warm/1"].iter().map(|k| k.to_string()).collect();
        assert_eq!(dcs_of_keys(&keys, DcId(1)), vec![DcId(7), DcId(65_535)], "this DC, DC 0 and junk are left out");
    }

    #[tokio::test]
    async fn a_fetch_asks_the_stores_of_the_dcs_its_keys_name() {
        use crate::coord::MemCoord;
        use crate::discovery::{dc_key, publish, DcEntry};
        let c = Arc::new(MemCoord::default());
        let entry = |dc: u16| DcEntry { claim: format!("dc{dc}"), doors: Vec::new(), s3: s3(dc), feed_relay: None };
        publish(c.as_ref(), &dc_key("r", DcId(2)), &entry(2)).await.unwrap();
        publish(c.as_ref(), &dc_key("r", DcId(4)), &DcEntry { s3: None, ..entry(4) }).await.unwrap();
        let d = Discovery::new(c.clone(), "r".into(), 1);
        let held: RemoteStores<MemStore> = RemoteStores::new(4);
        let open = |c: S3Config| async move { Ok::<_, String>(MemStore::new(c.dc)) };
        let keys: Vec<String> = ["1/5/a", "2/5/b", "3/5/c", "4/5/d"].iter().map(|k| k.to_string()).collect();
        let dcs = |v: Vec<Arc<MemStore>>| v.iter().map(|s| s.dc()).collect::<Vec<_>>();
        assert_eq!(dcs(stores_for(&keys, DcId(1), &held, Some(&d), open).await), vec![DcId(2)], "3: no entry; 4: no store in it");
        // Discovery down (the entry gone): the held client still serves.
        c.delete(&dc_key("r", DcId(2))).await.unwrap();
        assert_eq!(dcs(stores_for(&keys, DcId(1), &held, Some(&d), open).await), vec![DcId(2)]);
        assert_eq!(dcs(stores_for(&keys, DcId(1), &held, None::<&Discovery<Arc<MemCoord>>>, open).await), vec![DcId(2)], "no discovery: held only");
        let fresh: RemoteStores<MemStore> = RemoteStores::new(4);
        assert!(stores_for(&keys, DcId(1), &fresh, None::<&Discovery<Arc<MemCoord>>>, open).await.is_empty());
    }

    #[tokio::test]
    async fn clients_are_made_once_from_the_entry_and_the_least_recent_goes() {
        let r: RemoteStores<MemStore> = RemoteStores::new(2);
        let opened = std::cell::Cell::new(0);
        let open = |c: S3Config| {
            opened.set(opened.get() + 1);
            async move { Ok::<_, String>(MemStore::new(c.dc)) }
        };
        assert_eq!(r.get(DcId(2), s3(2), open).await.map(|s| s.dc()), Some(DcId(2)));
        assert!(r.get(DcId(2), None, open).await.is_some(), "held: no entry needed");
        assert_eq!(opened.get(), 1);
        assert!(r.get(DcId(3), None, open).await.is_none(), "no entry: nothing to ask");
        assert!(r.get(DcId(3), s3(4), open).await.is_none(), "an entry naming another DC's store is not used");
        assert!(r.get(DcId(3), s3(3), open).await.is_some());
        // 2 was used before 3: it goes when 4 comes.
        assert!(r.get(DcId(4), s3(4), open).await.is_some());
        assert_eq!((r.len(), r.holds(DcId(2)), r.holds(DcId(3)), r.holds(DcId(4))), (2, false, true, true));
        let failing = |_c: S3Config| async { Err::<MemStore, _>("unreachable".to_string()) };
        assert!(r.get(DcId(5), s3(5), failing).await.is_none(), "a client that cannot be made is not held");
        assert_eq!(r.len(), 2);
    }
}
