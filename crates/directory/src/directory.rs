//! The directory: key -> home DC with an epoch.
//!
//! It lives in a database the application owns, so this crate only
//! defines the trait the application implements, plus an in-memory
//! implementation for tests, the simulator, benchmarks and single-DC
//! setups.

use arc_swap::ArcSwap;
use plinth_core::{DcId, DirEpoch, FastMap, Key};
use std::future::Future;
use std::sync::Mutex;

/// Where a key lives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Home {
    /// Home DC.
    pub dc: DcId,
    /// Version of this entry; bumped by every compare-and-swap.
    pub epoch: DirEpoch,
    /// True while a home move is in progress.
    pub moving: bool,
}

/// A directory failure (the store is unreachable or refused).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirError(pub String);

impl std::fmt::Display for DirError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "directory: {}", self.0)
    }
}

/// Key -> home DC. Every method must be safe to call concurrently.
pub trait Directory: Send + Sync + 'static {
    /// The directory's name, without `;`. A recorded home move carries it: the
    /// move commits in the directory it was made with, so a mover with another
    /// one must not end it. A tool that moves keys with a directory of its own
    /// gives it another name.
    fn name(&self) -> &'static str {
        "app"
    }

    /// The home of a key. A key without an entry has the implementation's
    /// default home (an implementation may home new keys in the DC that
    /// created them).
    fn home(&self, key: Key) -> impl Future<Output = Result<Home, DirError>> + Send;

    /// Swap the home from `expected` to `new` atomically. Returns false if
    /// the entry is no longer `expected`. This is the commit point of a
    /// home move; it also clears `moving`.
    fn cas_home(
        &self,
        key: Key,
        expected: (DcId, DirEpoch),
        new: (DcId, DirEpoch),
    ) -> impl Future<Output = Result<bool, DirError>> + Send;

    /// Mark a key as moving (or not). Informational: the engine's `Freeze`
    /// is what stops writes.
    fn set_moving(&self, key: Key, moving: bool) -> impl Future<Output = Result<(), DirError>> + Send;

    /// Homes of many keys, in the same order (one per destination of a
    /// send). The default asks one by one; a database-backed directory
    /// should override it with one batched query.
    fn homes(&self, keys: &[Key]) -> impl Future<Output = Result<Vec<Home>, DirError>> + Send {
        async move {
            let mut out = Vec::with_capacity(keys.len());
            for k in keys {
                out.push(self.home(*k).await?);
            }
            Ok(out)
        }
    }
}

/// An in-memory directory.
pub struct MemDirectory {
    default: Home,
    /// Read on every client call without a lock (a snapshot); replaced
    /// whole, copy on write, only by moves and setup.
    entries: ArcSwap<FastMap<Key, Home>>,
    /// One writer at a time, so a compare-and-swap sees the entry it
    /// replaces.
    writes: Mutex<()>,
}

impl MemDirectory {
    /// Every key starts homed in `default_dc` at epoch 0.
    pub fn new(default_dc: DcId) -> Self {
        Self {
            default: Home { dc: default_dc, epoch: DirEpoch(0), moving: false },
            entries: ArcSwap::from_pointee(FastMap::default()),
            writes: Mutex::new(()),
        }
    }

    /// Set an entry directly (tests, setup).
    pub fn set(&self, key: Key, home: Home) {
        self.update(key, |_| Some(home));
    }

    fn get(&self, key: Key) -> Home {
        self.entries.load().get(&key).copied().unwrap_or(self.default)
    }

    /// Replace the entry of `key` with what `change` makes of the current
    /// one (`None`: leave it). Returns true if it changed it.
    fn update(&self, key: Key, change: impl FnOnce(Home) -> Option<Home>) -> bool {
        let _one = self.writes.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let entries = self.entries.load_full();
        let Some(home) = change(entries.get(&key).copied().unwrap_or(self.default)) else { return false };
        let mut next: FastMap<Key, Home> = (*entries).clone();
        next.insert(key, home);
        self.entries.store(next.into());
        true
    }
}

impl Directory for MemDirectory {
    async fn home(&self, key: Key) -> Result<Home, DirError> {
        Ok(self.get(key))
    }

    async fn cas_home(&self, key: Key, expected: (DcId, DirEpoch), new: (DcId, DirEpoch)) -> Result<bool, DirError> {
        Ok(self.update(key, |current| {
            ((current.dc, current.epoch) == expected).then_some(Home { dc: new.0, epoch: new.1, moving: false })
        }))
    }

    async fn set_moving(&self, key: Key, moving: bool) -> Result<(), DirError> {
        self.update(key, |current| Some(Home { moving, ..current }));
        Ok(())
    }

    /// All from one snapshot of the table.
    async fn homes(&self, keys: &[Key]) -> Result<Vec<Home>, DirError> {
        let entries = self.entries.load();
        if entries.is_empty() {
            // Single-DC setups and benchmarks: every key has the default home.
            return Ok(vec![self.default; keys.len()]);
        }
        Ok(keys.iter().map(|k| entries.get(k).copied().unwrap_or(self.default)).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn default_home_and_set() {
        let d = MemDirectory::new(DcId(1));
        let b = Key::new(0, 5);
        assert_eq!(d.home(b).await, Ok(Home { dc: DcId(1), epoch: DirEpoch(0), moving: false }));
        d.set(b, Home { dc: DcId(2), epoch: DirEpoch(3), moving: false });
        assert_eq!(d.home(b).await.map(|h| h.dc), Ok(DcId(2)));
    }

    #[tokio::test]
    async fn cas_succeeds_once() {
        let d = MemDirectory::new(DcId(1));
        let b = Key::new(0, 5);
        d.set_moving(b, true).await.unwrap();
        assert!(d.home(b).await.unwrap().moving);
        assert_eq!(d.cas_home(b, (DcId(1), DirEpoch(0)), (DcId(2), DirEpoch(1))).await, Ok(true));
        assert_eq!(d.cas_home(b, (DcId(1), DirEpoch(0)), (DcId(1), DirEpoch(1))).await, Ok(false));
        let h = d.home(b).await.unwrap();
        assert_eq!((h.dc, h.epoch, h.moving), (DcId(2), DirEpoch(1), false));
    }

    #[tokio::test]
    async fn every_change_keeps_the_other_entries() {
        let d = MemDirectory::new(DcId(1));
        let (a, b) = (Key::new(0, 1), Key::new(0, 2));
        assert_eq!(d.homes(&[a, b]).await.map(|h| h.len()), Ok(2), "empty table: default homes");
        d.set(a, Home { dc: DcId(2), epoch: DirEpoch(1), moving: false });
        d.set_moving(b, true).await.unwrap();
        assert_eq!(d.cas_home(a, (DcId(2), DirEpoch(1)), (DcId(3), DirEpoch(2))).await, Ok(true));
        let h = d.homes(&[a, b, Key::new(0, 3)]).await.unwrap();
        assert_eq!((h[0].dc, h[0].epoch), (DcId(3), DirEpoch(2)));
        assert!(h[1].moving && h[1].dc == DcId(1));
        assert_eq!(h[2], Home { dc: DcId(1), epoch: DirEpoch(0), moving: false });
    }

    #[tokio::test]
    async fn homes_in_order() {
        let d = MemDirectory::new(DcId(1));
        d.set(Key::new(0, 2), Home { dc: DcId(3), epoch: DirEpoch(1), moving: false });
        let h = d.homes(&[Key::new(0, 1), Key::new(0, 2)]).await.unwrap();
        assert_eq!(h.iter().map(|h| h.dc).collect::<Vec<_>>(), vec![DcId(1), DcId(3)]);
        assert_eq!(d.homes(&[]).await, Ok(vec![]));
    }

    /// A directory with only `home`: `homes` is the trait's default.
    struct OneByOne;

    impl Directory for OneByOne {
        async fn home(&self, key: Key) -> Result<Home, DirError> {
            if key.id == 0 {
                return Err(DirError("no such key".into()));
            }
            Ok(Home { dc: DcId(key.id as u16), epoch: DirEpoch(0), moving: false })
        }
        async fn cas_home(&self, _: Key, _: (DcId, DirEpoch), _: (DcId, DirEpoch)) -> Result<bool, DirError> {
            Ok(false)
        }
        async fn set_moving(&self, _: Key, _: bool) -> Result<(), DirError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn default_homes_asks_one_by_one_in_order() {
        let h = OneByOne.homes(&[Key::new(0, 2), Key::new(0, 1)]).await.unwrap();
        assert_eq!(h.iter().map(|h| h.dc).collect::<Vec<_>>(), vec![DcId(2), DcId(1)]);
        assert!(OneByOne.homes(&[Key::new(0, 1), Key::new(0, 0)]).await.is_err());
    }
}
