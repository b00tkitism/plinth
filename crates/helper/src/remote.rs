//! Other DCs' S3 stores, read only: the fallback of a fetch this DC's
//! stores cannot serve (docs/SCALE.md, "S3 keys"). Every object key names
//! its DC (`<dc>/<group>/...`) or its group (`runs/<group>/...`), so the store to ask is that DC's, taken from
//! its discovery entry. The clients are a small LRU: one per DC asked
//! lately, at most `REMOTE_STORES_MAX`, never one per DC that exists.

use crate::config::S3Config;
use crate::coord::Coord;
use crate::discovery::Discovery;
use plinth_core::cold::FileId;
use plinth_core::DcId;
use std::collections::VecDeque;
use std::future::Future;
use std::sync::{Arc, Mutex};

/// Most clients held. A fetch from another DC's store is rare (a key moved
/// in from there, or a restore); the clients of the last few are kept.
pub const REMOTE_STORES_MAX: usize = 16;

/// The DC whose store has the object `key`: the first part of the key, or of
/// a block file the DC of the group that wrote it.
pub(crate) fn dc_of_key(key: &str) -> Option<DcId> {
    match FileId::group_of(key) {
        Some(group) => group.dc(),
        None => key.split('/').next()?.parse().ok().map(DcId),
    }
}

/// The DCs other than `own` named by `keys`, in first-seen order, each once.
pub fn dcs_of_keys(keys: &[String], own: DcId) -> Vec<DcId> {
    let mut out = Vec::new();
    for key in keys {
        if let Some(dc) = dc_of_key(key).filter(|d| *d != own && d.check().is_ok() && !out.contains(d)) {
            out.push(dc);
        }
    }
    out
}

/// The stores of the other DCs `keys` name (a keyed fetch's fallback,
/// `jobs::fetch_from_any_dc`; base and side fetches read this DC's
/// stores only). Each DC's discovery entry is read again (a fetch from
/// another DC is rare and slower than one etcd read; a failed read gives
/// the cached entry), so a DC that moved its store is asked at the new
/// one: the held client if it was made from the same store, else a new
/// one. A DC with neither a held client nor a store in its entry (no
/// discovery, no entry, an entry without a store) is left out.
pub async fn stores_for<S, C, Fut>(keys: &[String], own: DcId, held: &RemoteStores<S>, found: Option<&Discovery<C>>, open: impl Fn(S3Config) -> Fut) -> Vec<Arc<S>>
where
    C: Coord,
    Fut: Future<Output = Result<S, String>>,
{
    let mut out = Vec::new();
    for dc in dcs_of_keys(keys, own) {
        let entry = match found {
            Some(d) => d.lookup(dc, true).await.and_then(|e| e.s3),
            None => None,
        };
        out.extend(held.get(dc, entry, &open).await);
    }
    out
}

/// The clients of other DCs' stores, each with the store it was made
/// from, most recently used last.
pub struct RemoteStores<S> {
    held: Mutex<VecDeque<(DcId, S3Config, Arc<S>)>>,
    cap: usize,
}

impl<S> RemoteStores<S> {
    pub fn new(cap: usize) -> Self {
        Self { held: Mutex::new(VecDeque::new()), cap: cap.max(1) }
    }

    /// The client of `dc`'s store: the held one if `config` (the DC's
    /// discovery entry; `None`: the entry names no store, or discovery is
    /// down) is the store it was made from or names none, else one made by
    /// `open` from `config` and held in its place, the least recently used
    /// one going past the cap. `None` if there is none to ask.
    pub async fn get<Fut>(&self, dc: DcId, config: Option<S3Config>, open: impl Fn(S3Config) -> Fut) -> Option<Arc<S>>
    where
        Fut: Future<Output = Result<S, String>>,
    {
        let config = config.filter(|c| c.dc == dc);
        if let Some((from, s)) = self.take(dc) {
            if config.as_ref().is_none_or(|c| *c == from) {
                self.put(dc, from, s.clone());
                return Some(s);
            }
        }
        let config = config?;
        let store = match open(config.clone()).await {
            Ok(s) => Arc::new(s),
            Err(e) => {
                eprintln!("plinth-helper: S3 store of DC {}: {e}", dc.0);
                return None;
            }
        };
        self.put(dc, config, store.clone());
        Some(store)
    }

    /// Whether `dc`'s client is held (without using it).
    pub fn holds(&self, dc: DcId) -> bool {
        crate::store::lock(&self.held).iter().any(|(d, _, _)| *d == dc)
    }

    /// Clients held.
    #[cfg(test)]
    fn held_count(&self) -> usize {
        crate::store::lock(&self.held).len()
    }

    fn take(&self, dc: DcId) -> Option<(S3Config, Arc<S>)> {
        let mut held = crate::store::lock(&self.held);
        let at = held.iter().position(|(d, _, _)| *d == dc)?;
        held.remove(at).map(|(_, c, s)| (c, s))
    }

    fn put(&self, dc: DcId, from: S3Config, store: Arc<S>) {
        let mut held = crate::store::lock(&self.held);
        held.retain(|(d, _, _)| *d != dc);
        held.push_back((dc, from, store));
        while held.len() > self.cap {
            held.pop_front();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{MemStore, ObjectStore};
    use plinth_core::{GroupId, LogIndex};

    fn s3(dc: u16) -> Option<S3Config> {
        let text = format!("dc = {dc}\nendpoint = \"http://s3.{dc}\"\nbucket = \"b\"\naccess_key_env = \"K\"\nsecret_key_env = \"S\"\n");
        Some(toml::from_str(&text).unwrap())
    }

    #[test]
    fn the_dcs_of_keys_are_the_other_ones_each_once() {
        let keys: Vec<String> = ["1/5/warm/1", "7/9/warm/2", "7/9/snap/3", "0/1/x", "x/1", "65535/2/warm/1"].iter().map(|k| k.to_string()).collect();
        assert_eq!(dcs_of_keys(&keys, DcId(1)), vec![DcId(7), DcId(65_535)], "this DC, DC 0 and junk are left out");
        // A block file's key names only its group, which names the DC.
        let block = |dc: u16| FileId::of(GroupId::in_dc(DcId(dc), 5).unwrap(), LogIndex(3), b"block").key();
        assert_eq!(dcs_of_keys(&[block(1), block(7), "runs/x/1".into()], DcId(1)), vec![DcId(7)]);
    }

    #[tokio::test]
    async fn a_fetch_asks_the_stores_of_the_dcs_its_keys_name() {
        use crate::coord::MemCoord;
        use crate::discovery::{dc_key, publish, DcEntry};
        let c = Arc::new(MemCoord::default());
        let entry = |dc: u16| DcEntry { claim: format!("dc{dc}"), doors: Vec::new(), set_by: 1, s3: s3(dc), feed_relay: None };
        publish(c.as_ref(), &dc_key("r", DcId(2)), entry(2), 9).await.unwrap();
        publish(c.as_ref(), &dc_key("r", DcId(4)), DcEntry { s3: None, ..entry(4) }, 9).await.unwrap();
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

    /// A DC that moved its store (a new endpoint in its discovery entry)
    /// is asked at the new one: each fetch reads the entry again, and a
    /// held client of another store is replaced. The same entry, or none
    /// read, keeps the held client.
    #[tokio::test]
    async fn a_held_client_follows_its_dcs_entry() {
        use crate::coord::MemCoord;
        use crate::discovery::{dc_key, publish, DcEntry};
        let c = Arc::new(MemCoord::default());
        let at = |endpoint: &str| {
            let text = format!("dc = 2\nendpoint = \"{endpoint}\"\nbucket = \"b\"\naccess_key_env = \"K\"\nsecret_key_env = \"S\"\n");
            DcEntry { claim: "dc2".into(), doors: Vec::new(), set_by: 1, s3: Some(toml::from_str(&text).unwrap()), feed_relay: None }
        };
        publish(c.as_ref(), &dc_key("r", DcId(2)), at("http://old"), 9).await.unwrap();
        let d = Discovery::new(c.clone(), "r".into(), 1);
        let held: RemoteStores<String> = RemoteStores::new(4);
        let opened = Mutex::new(Vec::new());
        let open = |c: S3Config| {
            crate::store::lock(&opened).push(c.endpoint.clone());
            async move { Ok::<_, String>(c.endpoint) }
        };
        let keys = vec!["2/5/warm/1".to_string()];
        let endpoints = |v: Vec<Arc<String>>| v.iter().map(|s| s.as_str().to_string()).collect::<Vec<_>>();
        assert_eq!(endpoints(stores_for(&keys, DcId(1), &held, Some(&d), open).await), ["http://old"]);
        assert_eq!(endpoints(stores_for(&keys, DcId(1), &held, Some(&d), open).await), ["http://old"], "same entry: held");
        publish(c.as_ref(), &dc_key("r", DcId(2)), DcEntry { set_by: 2, ..at("http://new") }, 9).await.unwrap();
        assert_eq!(endpoints(stores_for(&keys, DcId(1), &held, Some(&d), open).await), ["http://new"], "the entry changed");
        assert_eq!((held.held_count(), crate::store::lock(&opened).clone()), (1, vec!["http://old".to_string(), "http://new".to_string()]));
        // Discovery down (the entry gone): the cached entry still names
        // the new store, and the held client serves.
        c.delete(&dc_key("r", DcId(2))).await.unwrap();
        assert_eq!(endpoints(stores_for(&keys, DcId(1), &held, Some(&d), open).await), ["http://new"]);
        assert_eq!(crate::store::lock(&opened).len(), 2);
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
        assert_eq!((r.held_count(), r.holds(DcId(2)), r.holds(DcId(3)), r.holds(DcId(4))), (2, false, true, true));
        let failing = |_c: S3Config| async { Err::<MemStore, _>("unreachable".to_string()) };
        assert!(r.get(DcId(5), s3(5), failing).await.is_none(), "a client that cannot be made is not held");
        assert_eq!(r.held_count(), 2);
        // DC 3 moved its store, and the new one cannot be reached: the old
        // client is not used for it.
        let moved = s3(3).map(|c| S3Config { endpoint: "http://moved".into(), ..c });
        assert!(r.get(DcId(3), moved, failing).await.is_none());
        assert_eq!((r.held_count(), r.holds(DcId(3))), (1, false));
    }
}
