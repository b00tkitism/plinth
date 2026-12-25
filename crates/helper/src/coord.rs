//! Coordination store (etcd): the small trait the helper logic needs, the
//! etcd implementation, and an in-memory one for tests.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Mutex;

/// An etcd failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoordError(pub String);

impl std::fmt::Display for CoordError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "etcd: {}", self.0)
    }
}

impl From<etcd_client::Error> for CoordError {
    fn from(e: etcd_client::Error) -> Self {
        CoordError(e.to_string())
    }
}

/// Key-value operations. Every write that decides something is a
/// compare-and-swap on one key.
pub trait Coord: Send + Sync + 'static {
    /// The value of a key.
    fn get(&self, key: &str) -> impl Future<Output = Result<Option<String>, CoordError>> + Send;
    /// Every (key, value) under a prefix (not empty), sorted by key, all as of
    /// one moment.
    fn get_prefix(&self, prefix: &str) -> impl Future<Output = Result<Vec<(String, String)>, CoordError>> + Send;
    /// Set a key.
    fn put(&self, key: &str, value: &str) -> impl Future<Output = Result<(), CoordError>> + Send;
    /// Set `key` to `new` only if it is `expected` now (`None` = absent).
    fn cas(&self, key: &str, expected: Option<&str>, new: &str) -> impl Future<Output = Result<bool, CoordError>> + Send {
        self.cas_if(key, expected, new, &[])
    }
    /// `cas`, refused too unless each of the keys `also` has the value beside it
    /// (`None`: is absent).
    fn cas_if(&self, key: &str, expected: Option<&str>, new: &str, also: &[(String, Option<String>)]) -> impl Future<Output = Result<bool, CoordError>> + Send;
    /// Create every key of `entries` in one transaction, only if none of
    /// them exists now; false (nothing written) otherwise. The caller keeps
    /// a call within etcd's ops-per-transaction limit.
    fn create_all(&self, entries: &[(String, String)]) -> impl Future<Output = Result<bool, CoordError>> + Send;
    /// Remove a key.
    fn delete(&self, key: &str) -> impl Future<Output = Result<(), CoordError>> + Send;
    /// Remove `key` only if its value is still `expected`; false if it
    /// changed or is gone.
    fn delete_if(&self, key: &str, expected: &str) -> impl Future<Output = Result<bool, CoordError>> + Send;
    /// Set `key` under a new lease of `ttl_secs`: etcd removes the key once
    /// the lease is not kept alive. The lease, which no other call gets, is
    /// written at `lease_key` with it, and stays there. Returns the lease.
    fn put_leased(&self, key: &str, value: &str, lease_key: &str, ttl_secs: i64) -> impl Future<Output = Result<i64, CoordError>> + Send;
    /// Renew a lease; false if it expired (its keys are gone).
    fn keep_alive(&self, lease: i64) -> impl Future<Output = Result<bool, CoordError>> + Send;
    /// Whether `key` is there under `lease`. A lease that lives has it no more
    /// once anybody deleted the key or wrote it anew.
    fn holds(&self, key: &str, lease: i64) -> impl Future<Output = Result<bool, CoordError>> + Send;
}

/// Shared handles work as the store itself.
impl<T: Coord> Coord for std::sync::Arc<T> {
    fn get(&self, key: &str) -> impl Future<Output = Result<Option<String>, CoordError>> + Send {
        (**self).get(key)
    }
    fn get_prefix(&self, prefix: &str) -> impl Future<Output = Result<Vec<(String, String)>, CoordError>> + Send {
        (**self).get_prefix(prefix)
    }
    fn put(&self, key: &str, value: &str) -> impl Future<Output = Result<(), CoordError>> + Send {
        (**self).put(key, value)
    }
    fn cas_if(&self, key: &str, expected: Option<&str>, new: &str, also: &[(String, Option<String>)]) -> impl Future<Output = Result<bool, CoordError>> + Send {
        (**self).cas_if(key, expected, new, also)
    }
    fn create_all(&self, entries: &[(String, String)]) -> impl Future<Output = Result<bool, CoordError>> + Send {
        (**self).create_all(entries)
    }
    fn delete(&self, key: &str) -> impl Future<Output = Result<(), CoordError>> + Send {
        (**self).delete(key)
    }
    fn delete_if(&self, key: &str, expected: &str) -> impl Future<Output = Result<bool, CoordError>> + Send {
        (**self).delete_if(key, expected)
    }
    fn put_leased(&self, key: &str, value: &str, lease_key: &str, ttl_secs: i64) -> impl Future<Output = Result<i64, CoordError>> + Send {
        (**self).put_leased(key, value, lease_key, ttl_secs)
    }
    fn keep_alive(&self, lease: i64) -> impl Future<Output = Result<bool, CoordError>> + Send {
        (**self).keep_alive(lease)
    }
    fn holds(&self, key: &str, lease: i64) -> impl Future<Output = Result<bool, CoordError>> + Send {
        (**self).holds(key, lease)
    }
}

/// etcd through etcd-client.
#[derive(Clone)]
pub struct EtcdCoord {
    client: etcd_client::Client,
}

impl EtcdCoord {
    /// Connect to these endpoints.
    pub async fn connect(endpoints: &[String]) -> Result<Self, CoordError> {
        Ok(Self { client: plinth_directory::view::connect_etcd(endpoints).await.map_err(|e| *e)? })
    }
}

impl Coord for EtcdCoord {
    async fn get(&self, key: &str) -> Result<Option<String>, CoordError> {
        let mut kv = self.client.kv_client();
        let resp = kv.get(key, None).await?;
        Ok(resp.kvs().first().and_then(|kv| kv.value_str().ok()).map(str::to_string))
    }

    async fn get_prefix(&self, prefix: &str) -> Result<Vec<(String, String)>, CoordError> {
        let mut out = Vec::new();
        plinth_directory::view::read_prefix(&self.client, prefix, |k, v| out.push((k.to_string(), v.to_string()))).await.map_err(|e| *e)?;
        Ok(out)
    }

    async fn put(&self, key: &str, value: &str) -> Result<(), CoordError> {
        let mut kv = self.client.kv_client();
        kv.put(key, value, None).await?;
        Ok(())
    }

    async fn cas_if(&self, key: &str, expected: Option<&str>, new: &str, also: &[(String, Option<String>)]) -> Result<bool, CoordError> {
        use etcd_client::{Compare, CompareOp, Txn, TxnOp};
        let is = |key: &str, value: Option<&str>| match value {
            // A key that never existed (or was deleted) has create revision 0.
            None => Compare::create_revision(key, CompareOp::Equal, 0),
            Some(v) => Compare::value(key, CompareOp::Equal, v),
        };
        let mut compare = vec![is(key, expected)];
        compare.extend(also.iter().map(|(k, v)| is(k, v.as_deref())));
        let txn = Txn::new().when(compare).and_then(vec![TxnOp::put(key, new, None)]);
        let mut kv = self.client.kv_client();
        Ok(kv.txn(txn).await?.succeeded())
    }

    async fn create_all(&self, entries: &[(String, String)]) -> Result<bool, CoordError> {
        use etcd_client::{Compare, CompareOp, Txn, TxnOp};
        // A key that never existed (or was deleted) has create revision 0.
        let absent: Vec<Compare> = entries.iter().map(|(k, _)| Compare::create_revision(k.as_str(), CompareOp::Equal, 0)).collect();
        let puts: Vec<TxnOp> = entries.iter().map(|(k, v)| TxnOp::put(k.as_str(), v.as_str(), None)).collect();
        let mut kv = self.client.kv_client();
        Ok(kv.txn(Txn::new().when(absent).and_then(puts)).await?.succeeded())
    }

    async fn delete(&self, key: &str) -> Result<(), CoordError> {
        let mut kv = self.client.kv_client();
        kv.delete(key, None).await?;
        Ok(())
    }

    async fn delete_if(&self, key: &str, expected: &str) -> Result<bool, CoordError> {
        use etcd_client::{Compare, CompareOp, Txn, TxnOp};
        let txn = Txn::new().when(vec![Compare::value(key, CompareOp::Equal, expected)]).and_then(vec![TxnOp::delete(key, None)]);
        let mut kv = self.client.kv_client();
        Ok(kv.txn(txn).await?.succeeded())
    }

    async fn put_leased(&self, key: &str, value: &str, lease_key: &str, ttl_secs: i64) -> Result<i64, CoordError> {
        use etcd_client::{PutOptions, Txn, TxnOp};
        let mut client = self.client.clone();
        let lease = client.lease_grant(ttl_secs, None).await?.id();
        let leased = TxnOp::put(key, value, Some(PutOptions::new().with_lease(lease)));
        client.txn(Txn::new().and_then(vec![leased, TxnOp::put(lease_key, lease.to_string(), None)])).await?;
        Ok(lease)
    }

    async fn keep_alive(&self, lease: i64) -> Result<bool, CoordError> {
        let mut client = self.client.clone();
        // Opening the keep-alive stream sends one renewal and reads its
        // answer; an expired lease is refused as not found.
        match client.lease_keep_alive(lease).await {
            Ok(_) => Ok(true),
            Err(etcd_client::Error::LeaseKeepAliveError(_)) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    async fn holds(&self, key: &str, lease: i64) -> Result<bool, CoordError> {
        use etcd_client::{Compare, CompareOp, Txn, TxnOp};
        // The read makes the members of etcd agree on the answer: a transaction
        // without one is answered from what the asked member has, however old.
        let read = vec![TxnOp::get(key, None)];
        let txn = Txn::new().when(vec![Compare::lease(key, CompareOp::Equal, lease)]).and_then(read.clone()).or_else(read);
        let mut kv = self.client.kv_client();
        Ok(kv.txn(txn).await?.succeeded())
    }
}

/// In-memory coordination store for tests. Its fault hooks (`set_down`,
/// `fail_next_cas`, ...) need feature `testkit`.
#[derive(Default)]
pub struct MemCoord {
    inner: Mutex<MemInner>,
}

#[derive(Default)]
struct MemInner {
    /// Values by key.
    kv: BTreeMap<String, Vec<u8>>,
    /// Fail every call while set.
    down: bool,
    /// Fail the next `cas` calls (counts down).
    fail_cas: u32,
    /// Let this many `cas` calls through, then fail one.
    fail_after: Option<u32>,
    /// Written just before the next `cas` or `create_all` (another writer
    /// that wins the race between its read and its write).
    race: Option<(String, String)>,
    /// Keys, with a part of the value of the writes to each whose answer is
    /// lost.
    unanswered: Vec<(String, String)>,
    /// Number of keys of each `create_all` call, in order.
    created: Vec<usize>,
    /// Live leases and the key of each, while it has it.
    leases: BTreeMap<i64, Option<String>>,
    /// Last lease id granted.
    last_lease: i64,
}

impl MemCoord {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Write `key` in the setup of a test, which may not be async.
    #[cfg(any(test, feature = "testkit"))]
    pub fn seed(&self, key: &str, value: &str) {
        crate::store::lock(&self.inner).set(key, value.into());
    }

    /// Simulate an unreachable etcd.
    #[cfg(any(test, feature = "testkit"))]
    pub fn set_down(&self, down: bool) {
        crate::store::lock(&self.inner).down = down;
    }

    /// Fail the next `n` compare-and-swaps with an error.
    #[cfg(any(test, feature = "testkit"))]
    pub fn fail_next_cas(&self, n: u32) {
        crate::store::lock(&self.inner).fail_cas = n;
    }

    /// Every lease expires now: their keys are removed.
    #[cfg(any(test, feature = "testkit"))]
    pub fn expire_leases(&self) {
        let leases: Vec<i64> = crate::store::lock(&self.inner).leases.keys().copied().collect();
        leases.into_iter().for_each(|lease| self.expire_lease(lease));
    }

    /// This lease expires now: its key is removed, if it still has one.
    #[cfg(any(test, feature = "testkit"))]
    pub fn expire_lease(&self, lease: i64) {
        let mut g = crate::store::lock(&self.inner);
        for k in g.leases.remove(&lease).into_iter().flatten() {
            g.kv.remove(&k);
        }
    }

    /// Let `ok` compare-and-swaps through, then fail the next one.
    #[cfg(any(test, feature = "testkit"))]
    pub fn fail_cas_after(&self, ok: u32) {
        crate::store::lock(&self.inner).fail_after = Some(ok);
    }

    /// From now on each `put` or `cas` of `key` to a value with `part` in it is
    /// done, and fails all the same: its answer is lost. So does each `delete_if`
    /// of such a value.
    #[cfg(any(test, feature = "testkit"))]
    pub fn lose_answers(&self, key: &str, part: &str) {
        crate::store::lock(&self.inner).unanswered.push((key.to_string(), part.to_string()));
    }

    /// Another writer sets `key` to `value` just before the next `cas` or
    /// `create_all`.
    #[cfg(any(test, feature = "testkit"))]
    pub fn race_next_cas(&self, key: &str, value: &str) {
        crate::store::lock(&self.inner).race = Some((key.to_string(), value.to_string()));
    }

    /// The number of keys of every `create_all` call so far.
    #[cfg(any(test, feature = "testkit"))]
    pub fn create_all_sizes(&self) -> Vec<usize> {
        crate::store::lock(&self.inner).created.clone()
    }

    fn check(&self) -> Result<std::sync::MutexGuard<'_, MemInner>, CoordError> {
        let g = crate::store::lock(&self.inner);
        if g.down {
            Err(CoordError("down".into()))
        } else {
            Ok(g)
        }
    }

    /// The next `cas` or `create_all` fails if a failure was injected; an
    /// injected racing write lands first.
    fn injected(g: &mut MemInner) -> Result<(), CoordError> {
        if let Some((k, v)) = g.race.take() {
            g.set(&k, v.into_bytes());
        }
        if let Some(n) = g.fail_after {
            g.fail_after = n.checked_sub(1);
            if n == 0 {
                return Err(CoordError("injected cas failure".into()));
            }
        }
        if g.fail_cas > 0 {
            g.fail_cas -= 1;
            return Err(CoordError("injected cas failure".into()));
        }
        Ok(())
    }
}

impl MemInner {
    /// A write takes the key from the lease it was under, as in etcd.
    fn set(&mut self, key: &str, value: Vec<u8>) {
        self.leases.values_mut().for_each(|held| *held = held.take().filter(|k| k != key));
        self.kv.insert(key.to_string(), value);
    }

    /// The answer to a write of `key` that is done (`lose_answers`).
    fn answer(&self, key: &str, value: &str) -> Result<(), CoordError> {
        match self.unanswered.iter().any(|(k, part)| k == key && value.contains(part)) {
            true => Err(CoordError("answer lost".into())),
            false => Ok(()),
        }
    }
}

/// A text value (as `EtcdCoord` reads one: non-UTF-8 values are skipped).
fn text(v: &[u8]) -> Option<String> {
    String::from_utf8(v.to_vec()).ok()
}

impl Coord for MemCoord {
    async fn get(&self, key: &str) -> Result<Option<String>, CoordError> {
        Ok(self.check()?.kv.get(key).and_then(|v| text(v)))
    }

    async fn get_prefix(&self, prefix: &str) -> Result<Vec<(String, String)>, CoordError> {
        let g = self.check()?;
        Ok(g.kv.iter().filter(|(k, _)| k.starts_with(prefix)).filter_map(|(k, v)| Some((k.clone(), text(v)?))).collect())
    }

    async fn put(&self, key: &str, value: &str) -> Result<(), CoordError> {
        let mut g = self.check()?;
        g.set(key, value.as_bytes().to_vec());
        g.answer(key, value)
    }

    async fn cas_if(&self, key: &str, expected: Option<&str>, new: &str, also: &[(String, Option<String>)]) -> Result<bool, CoordError> {
        let mut g = self.check()?;
        Self::injected(&mut g)?;
        let is = |key: &str, value: Option<&str>| g.kv.get(key).map(Vec::as_slice) == value.map(str::as_bytes);
        if !is(key, expected) || !also.iter().all(|(k, v)| is(k, v.as_deref())) {
            return Ok(false);
        }
        g.set(key, new.as_bytes().to_vec());
        g.answer(key, new).map(|()| true)
    }

    async fn create_all(&self, entries: &[(String, String)]) -> Result<bool, CoordError> {
        let mut g = self.check()?;
        Self::injected(&mut g)?;
        g.created.push(entries.len());
        if entries.iter().any(|(k, _)| g.kv.contains_key(k)) {
            return Ok(false);
        }
        for (k, v) in entries {
            g.set(k, v.as_bytes().to_vec());
        }
        Ok(true)
    }

    async fn delete(&self, key: &str) -> Result<(), CoordError> {
        let mut g = self.check()?;
        g.kv.remove(key);
        Ok(())
    }

    async fn delete_if(&self, key: &str, expected: &str) -> Result<bool, CoordError> {
        let mut g = self.check()?;
        if g.kv.get(key).map(Vec::as_slice) != Some(expected.as_bytes()) {
            return Ok(false);
        }
        g.kv.remove(key);
        g.answer(key, expected).map(|()| true)
    }

    async fn put_leased(&self, key: &str, value: &str, lease_key: &str, _ttl_secs: i64) -> Result<i64, CoordError> {
        let mut g = self.check()?;
        g.last_lease += 1;
        let lease = g.last_lease;
        g.set(key, value.as_bytes().to_vec());
        g.set(lease_key, lease.to_string().into_bytes());
        g.leases.insert(lease, Some(key.to_string()));
        Ok(lease)
    }

    async fn keep_alive(&self, lease: i64) -> Result<bool, CoordError> {
        Ok(self.check()?.leases.contains_key(&lease))
    }

    async fn holds(&self, key: &str, lease: i64) -> Result<bool, CoordError> {
        let g = self.check()?;
        Ok(g.kv.contains_key(key) && g.leases.get(&lease).is_some_and(|held| held.as_deref() == Some(key)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn mem_cas_semantics() {
        let c = MemCoord::new();
        assert!(c.cas("k", None, "a").await.unwrap());
        assert!(!c.cas("k", None, "b").await.unwrap());
        assert!(!c.cas("k", Some("x"), "b").await.unwrap());
        assert!(c.cas("k", Some("a"), "b").await.unwrap());
        assert_eq!(c.get("k").await.unwrap().as_deref(), Some("b"));
        c.fail_next_cas(1);
        assert!(c.cas("k", Some("b"), "c").await.is_err());
        assert!(c.cas("k", Some("b"), "c").await.unwrap());
        c.delete("k").await.unwrap();
        assert_eq!(c.get("k").await.unwrap(), None);
    }

    #[tokio::test]
    async fn mem_cas_if_semantics() {
        let c = MemCoord::new();
        c.put("k", "a").await.unwrap();
        c.put("u", "here").await.unwrap();
        c.put("v", "1").await.unwrap();
        let also = [("t".into(), None), ("u".into(), None), ("v".into(), Some("2".into()))];
        assert!(!c.cas_if("k", Some("a"), "b", &also).await.unwrap(), "`u` exists");
        c.delete("u").await.unwrap();
        assert!(!c.cas_if("k", Some("a"), "b", &also).await.unwrap(), "`v` is another");
        c.put("v", "2").await.unwrap();
        assert!(!c.cas_if("k", Some("x"), "b", &also).await.unwrap(), "another value");
        assert!(c.cas_if("k", Some("a"), "b", &also).await.unwrap());
        assert_eq!(c.get("k").await.unwrap().as_deref(), Some("b"));
        c.delete("v").await.unwrap();
        assert!(!c.cas_if("k", Some("b"), "c", &also).await.unwrap(), "`v` is gone");
    }

    /// A key goes with its lease; which lease it was stays known.
    #[tokio::test]
    async fn mem_leased_semantics() {
        let c = MemCoord::new();
        let first = c.put_leased("k", "a", "l", 10).await.unwrap();
        assert_eq!((c.get("k").await.unwrap().as_deref(), c.get("l").await.unwrap()), (Some("a"), Some(first.to_string())));
        c.expire_leases();
        assert_eq!((c.get("k").await.unwrap(), c.get("l").await.unwrap()), (None, Some(first.to_string())));
        let second = c.put_leased("k", "a", "l", 10).await.unwrap();
        assert_ne!(second, first);
        assert_eq!(c.get("l").await.unwrap(), Some(second.to_string()));
        // Written anew, it is the new lease's alone, and stays when the old ends.
        let third = c.put_leased("k", "b", "l", 10).await.unwrap();
        assert_eq!((c.holds("k", second).await, c.holds("k", third).await), (Ok(false), Ok(true)));
        assert_eq!(c.keep_alive(second).await, Ok(true), "it lives without a key");
        c.expire_lease(second);
        assert_eq!((c.keep_alive(second).await, c.get("k").await.unwrap().as_deref()), (Ok(false), Some("b")));
        c.delete("k").await.unwrap();
        assert_eq!(c.holds("k", third).await, Ok(false));
        c.put("k", "c").await.unwrap();
        assert_eq!(c.holds("k", third).await, Ok(false), "written without a lease");
        c.expire_leases();
        assert_eq!(c.get("k").await.unwrap().as_deref(), Some("c"));
    }

    #[tokio::test]
    async fn mem_fail_cas_after_lets_some_through() {
        let c = MemCoord::new();
        c.fail_cas_after(1);
        assert!(c.cas("k", None, "a").await.unwrap());
        assert!(c.cas("k", Some("a"), "b").await.is_err());
        assert!(c.cas("k", Some("a"), "b").await.unwrap(), "only one fails");
    }

    #[tokio::test]
    async fn mem_delete_if_semantics() {
        let c = MemCoord::new();
        assert!(!c.delete_if("k", "a").await.unwrap(), "absent");
        c.put("k", "a").await.unwrap();
        assert!(!c.delete_if("k", "b").await.unwrap(), "another value");
        assert_eq!(c.get("k").await.unwrap().as_deref(), Some("a"));
        assert!(c.delete_if("k", "a").await.unwrap());
        assert_eq!(c.get("k").await.unwrap(), None);
    }

    #[tokio::test]
    async fn mem_lost_answers_semantics() {
        let c = MemCoord::new();
        c.lose_answers("k", "b");
        c.put("k", "a").await.unwrap();
        c.put("l", "b").await.unwrap();
        assert!(c.put("k", "ab").await.is_err() && c.cas("k", Some("ab"), "abc").await.is_err());
        assert_eq!(c.get("k").await.unwrap().as_deref(), Some("abc"), "it is written");
        assert!(!c.delete_if("k", "b").await.unwrap(), "another value");
        assert!(c.delete_if("k", "abc").await.is_err());
        assert_eq!(c.get("k").await.unwrap(), None);
    }

    #[tokio::test]
    async fn mem_create_all_semantics() {
        let c = MemCoord::new();
        let kv = |k: &str, v: &str| (k.to_string(), v.to_string());
        assert!(c.create_all(&[kv("a", "1"), kv("b", "2")]).await.unwrap());
        assert_eq!(c.get("b").await.unwrap().as_deref(), Some("2"));
        // One existing key refuses the whole call, nothing written.
        assert!(!c.create_all(&[kv("c", "3"), kv("a", "9")]).await.unwrap());
        assert_eq!(c.get("c").await.unwrap(), None);
        assert_eq!(c.get("a").await.unwrap().as_deref(), Some("1"));
        // A racing writer lands first.
        c.race_next_cas("d", "x");
        assert!(!c.create_all(&[kv("d", "4")]).await.unwrap());
        assert_eq!(c.get("d").await.unwrap().as_deref(), Some("x"));
        c.fail_next_cas(1);
        assert!(c.create_all(&[kv("e", "5")]).await.is_err());
        assert_eq!(c.get("e").await.unwrap(), None);
        // A deleted key is absent again.
        c.delete("a").await.unwrap();
        assert!(c.create_all(&[kv("a", "7")]).await.unwrap());
        assert_eq!(c.create_all_sizes(), vec![2, 2, 1, 1]);
    }

    #[tokio::test]
    async fn mem_race_lands_before_a_cas() {
        let c = MemCoord::new();
        c.put("k", "a").await.unwrap();
        c.race_next_cas("k", "b");
        assert!(!c.cas("k", Some("a"), "c").await.unwrap());
        assert_eq!(c.get("k").await.unwrap().as_deref(), Some("b"));
    }

    #[tokio::test]
    async fn mem_prefix_and_down() {
        let c = MemCoord::new();
        c.put("/a/2", "y").await.unwrap();
        c.put("/a/1", "x").await.unwrap();
        c.put("/b/1", "z").await.unwrap();
        assert_eq!(c.get_prefix("/a/").await.unwrap(), vec![("/a/1".into(), "x".into()), ("/a/2".into(), "y".into())]);
        c.set_down(true);
        assert!(c.get("/a/1").await.is_err());
        assert!(c.put("/a/3", "q").await.is_err());
        c.set_down(false);
        assert!(c.get("/a/1").await.is_ok());
    }
}
