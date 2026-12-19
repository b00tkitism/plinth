//! The index cache and how the node splits its cache memory
//! between the engine's read cache (`LeaderEngine::cache_new`) and it.

use plinth_core::FastMap;
use plinth_state::FileRef;
use std::collections::VecDeque;

/// Stale LRU records allowed beyond one per item before `lru` is compacted.
const LRU_SLACK: usize = 64;
/// A read larger than this share of the cap is not kept.
const ENTRY_SHARE: usize = 16;

/// The index cache's share of the cache memory: it gets `1 / INDEX_SHARE`
/// of the read cache's budget, and of any cap memory pressure sets.
pub(crate) const INDEX_SHARE: usize = 5;

/// Estimated bytes of one kept read besides its data.
const INDEX_ITEM_BYTES: usize = 96;

/// One kept read.
struct Kept {
    id: u64,
    data: Vec<u8>,
    /// LRU stamp: the item's live record in `IndexCache::lru`.
    used: u64,
}

/// The engine's index cache: the bytes of index reads (run heads,
/// index blocks, block regions and pages) at immutable locations, so a
/// lookup does not read them from disk again. Filled and used by the
/// leaders' read jobs (`files::Reads`) for reads the state marked
/// `FileRead::keep`: block files and closed warm segments of the group's
/// own, never an open segment (a new leader may rewrite it on replay).
/// Files deleted or merged away are never asked for again and age out; a
/// file the node sees removed, replaced or rewritten is forgotten at once
/// (`DiskReads::invalidate`), so a bad local copy replaced by a download
/// is not served on. The state still checks what it is fed, as it does
/// for a disk read. Least recently used out within a byte cap.
pub(crate) struct IndexCache {
    budget: usize,
    cap: usize,
    bytes: usize,
    /// Kept reads by file, then (offset, length).
    files: FastMap<FileRef, FastMap<(u64, u32), Kept>>,
    /// Where each item is, for eviction.
    by_id: FastMap<u64, (FileRef, u64, u32)>,
    /// `(stamp, item)`, oldest first; a record is live while its item has
    /// that stamp (as the read cache's).
    lru: VecDeque<(u64, u64)>,
    stamp: u64,
    next_id: u64,
    /// Reads answered from here, and kept reads that came from the disk.
    pub hits: u64,
    pub misses: u64,
}

impl Default for IndexCache {
    fn default() -> Self {
        Self::new(0)
    }
}

impl IndexCache {
    /// An empty cache of `budget` bytes (0: off).
    pub fn new(budget: usize) -> Self {
        Self {
            budget,
            cap: budget,
            bytes: 0,
            files: FastMap::default(),
            by_id: FastMap::default(),
            lru: VecDeque::new(),
            stamp: 0,
            next_id: 0,
            hits: 0,
            misses: 0,
        }
    }

    /// Estimated bytes held.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// The size the cache keeps to (`cap_to`).
    pub fn cap(&self) -> usize {
        self.cap
    }

    /// Keep within `cap` bytes (at most the budget): as `LeaderEngine::cache_cap_to`.
    pub fn cap_to(&mut self, cap: usize) {
        self.cap = cap.min(self.budget);
        self.shrink_to(self.cap);
    }

    /// A copy of the kept bytes of `(file, offset, len)`, if kept.
    pub fn get(&mut self, file: &FileRef, offset: u64, len: u32) -> Option<Vec<u8>> {
        self.stamp += 1;
        let stamp = self.stamp;
        let k = self.files.get_mut(file)?.get_mut(&(offset, len))?;
        k.used = stamp;
        let id = k.id;
        let mut out = plinth_core::buf::take(k.data.len());
        out.extend_from_slice(&k.data);
        self.lru.push_back((stamp, id));
        self.hits += 1;
        self.compact_lru();
        Some(out)
    }

    /// Keep a copy of `data`, just read from `(file, offset, len)`. Data of
    /// another length (a short read) or larger than a sixteenth of the cap
    /// is not kept.
    pub fn put(&mut self, file: FileRef, offset: u64, len: u32, data: &[u8]) {
        self.misses += 1;
        let size = data.len().saturating_add(INDEX_ITEM_BYTES);
        if data.len() != len as usize || data.is_empty() || size > self.cap / ENTRY_SHARE {
            return;
        }
        if self.files.get(&file).is_some_and(|f| f.contains_key(&(offset, len))) {
            return;
        }
        self.stamp += 1;
        self.next_id += 1;
        let (stamp, id) = (self.stamp, self.next_id);
        let kept = Kept { id, data: data.to_vec(), used: stamp };
        match self.files.get_mut(&file) {
            Some(f) => {
                f.insert((offset, len), kept);
            }
            None => {
                let mut f = FastMap::default();
                f.insert((offset, len), kept);
                self.files.insert(file, f);
            }
        }
        self.by_id.insert(id, (file, offset, len));
        self.lru.push_back((stamp, id));
        self.bytes += size;
        self.compact_lru();
        self.shrink_to(self.cap);
    }

    /// Drop every kept read of `file` (it changed).
    pub fn forget(&mut self, file: &FileRef) {
        let Some(f) = self.files.remove(file) else { return };
        for k in f.into_values() {
            self.by_id.remove(&k.id);
            self.bytes = self.bytes.saturating_sub(k.data.len().saturating_add(INDEX_ITEM_BYTES));
        }
        self.compact_lru();
    }

    /// Items kept.
    #[cfg(test)]
    fn len(&self) -> usize {
        self.by_id.len()
    }

    /// Drop the stale LRU records once they outnumber the items by more
    /// than `LRU_SLACK`.
    fn compact_lru(&mut self) {
        if self.lru.len() <= self.by_id.len() * 2 + LRU_SLACK {
            return;
        }
        let (by_id, files) = (&self.by_id, &self.files);
        self.lru.retain(|(stamp, id)| live(by_id, files, *stamp, *id));
    }

    /// Drop least recently used items until at most `target` bytes are held.
    fn shrink_to(&mut self, target: usize) {
        while self.bytes > target {
            let Some((stamp, id)) = self.lru.pop_front() else { break };
            if !live(&self.by_id, &self.files, stamp, id) {
                continue;
            }
            let Some((file, offset, len)) = self.by_id.remove(&id) else { continue };
            let Some(f) = self.files.get_mut(&file) else { continue };
            if let Some(k) = f.remove(&(offset, len)) {
                self.bytes = self.bytes.saturating_sub(k.data.len().saturating_add(INDEX_ITEM_BYTES));
            }
            if f.is_empty() {
                self.files.remove(&file);
            }
        }
    }
}

/// True if `(stamp, id)` is the live LRU record of an `IndexCache` item.
fn live(by_id: &FastMap<u64, (FileRef, u64, u32)>, files: &FastMap<FileRef, FastMap<(u64, u32), Kept>>, stamp: u64, id: u64) -> bool {
    by_id.get(&id).and_then(|(f, o, l)| files.get(f)?.get(&(*o, *l))).is_some_and(|k| k.used == stamp)
}

/// How a memory cap `total` for both caches splits: (read cache, index
/// cache), by their budgets' shares (`INDEX_SHARE`).
pub(crate) fn split_cap(total: usize) -> (usize, usize) {
    let index = total / INDEX_SHARE;
    (total - index, index)
}

/// The cache size that keeps the process at 80 % of its memory `budget`
/// with `groups` bytes held by the groups (the goal of
/// `admission::cache_target`): a lowered cap rises to it when the pressure
/// ends (`LeaderEngine::cache_cap_to`).
pub(crate) fn cache_room(groups: usize, budget: usize) -> usize {
    (budget / 100 * 80).saturating_sub(groups)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_index_cache_keeps_full_reads_within_its_cap() {
        let mut c = IndexCache::new(16 * (INDEX_ITEM_BYTES + 100));
        assert_eq!(c.get(&FileRef::Named("a"), 0, 100), None);
        c.put(FileRef::Named("a"), 0, 100, &[1; 100]);
        assert_eq!(c.get(&FileRef::Named("a"), 0, 100), Some(vec![1; 100]));
        assert_eq!(c.get(&FileRef::Named("a"), 0, 99), None, "another location");
        // A short read, an empty one, or one over a sixteenth of the cap is
        // not kept.
        c.put(FileRef::Named("b"), 0, 100, &[2; 99]);
        c.put(FileRef::Named("b"), 0, 0, &[]);
        c.put(FileRef::Named("c"), 0, 200, &[3; 200]);
        assert_eq!(c.len(), 1);
        // Least recently used out within the cap.
        c.put(FileRef::Named("a"), 100, 100, &[4; 100]);
        assert!(c.get(&FileRef::Named("a"), 0, 100).is_some());
        c.cap_to(INDEX_ITEM_BYTES + 100);
        assert_eq!(c.len(), 1);
        assert!(c.get(&FileRef::Named("a"), 0, 100).is_some() && c.get(&FileRef::Named("a"), 100, 100).is_none());
        // Never past the budget; all gone at 0.
        c.cap_to(usize::MAX);
        assert_eq!(c.cap(), 16 * (INDEX_ITEM_BYTES + 100));
        c.cap_to(0);
        assert_eq!((c.len(), c.bytes()), (0, 0));
        assert!(c.files.is_empty());
        // A changed file: all its reads forgotten, others kept.
        c.cap_to(usize::MAX);
        c.put(FileRef::Named("a"), 0, 100, &[1; 100]);
        c.put(FileRef::Named("a"), 100, 100, &[4; 100]);
        c.put(FileRef::Named("b"), 0, 100, &[5; 100]);
        c.forget(&FileRef::Named("a"));
        c.forget(&FileRef::Named("zz"));
        assert_eq!((c.len(), c.bytes()), (1, INDEX_ITEM_BYTES + 100));
        assert!(c.get(&FileRef::Named("a"), 0, 100).is_none() && c.get(&FileRef::Named("b"), 0, 100).is_some());
        c.cap_to(0);
        // Off (budget 0): nothing kept.
        let mut off = IndexCache::default();
        off.put(FileRef::Named("a"), 0, 1, &[1]);
        assert_eq!(off.len(), 0);
        assert_eq!(split_cap(100), (80, 20));
    }

    #[test]
    fn the_cache_room_is_what_the_groups_leave_below_80_percent() {
        assert_eq!(cache_room(700, 1_000), 100);
        assert_eq!(cache_room(900, 1_000), 0);
    }

    #[test]
    fn the_index_cache_lru_stays_bounded() {
        let mut c = IndexCache::new(1 << 20);
        c.put(FileRef::Named("a"), 0, 1, &[1]);
        for _ in 0..1_000 {
            assert!(c.get(&FileRef::Named("a"), 0, 1).is_some());
        }
        assert!(c.lru.len() <= 2 + LRU_SLACK);
    }
}
