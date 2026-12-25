//! A slab: values in a `Vec`, free slots on a list, O(1) insert, lookup and
//! remove (the executor's op, connection and file tables).
//!
//! A key is `generation << 32 | slot`. A slot's generation moves on at every
//! remove, so a stale key (a connection the machine still names after it
//! closed, its slot since reused) finds nothing. Generations start at 1, so
//! no key is 0.

/// One slot: its generation and its value, if taken.
struct Slot<T> {
    generation: u32,
    value: Option<T>,
}

/// Values addressed by `u64` keys that are never reused while a slot lives.
pub(crate) struct Slab<T> {
    slots: Vec<Slot<T>>,
    free: Vec<u32>,
    len: usize,
}

fn split(key: u64) -> (u32, usize) {
    ((key >> 32) as u32, (key & u64::from(u32::MAX)) as usize)
}

impl<T> Slab<T> {
    /// An empty slab.
    pub fn new() -> Self {
        Self { slots: Vec::new(), free: Vec::new(), len: 0 }
    }

    /// Values held.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Store `value`; its key. `None` only past 2^32 slots at once (more
    /// than the process could hold descriptors or ops for).
    pub fn insert(&mut self, value: T) -> Option<u64> {
        let index = match self.free.pop() {
            Some(i) => i,
            None => {
                let i = u32::try_from(self.slots.len()).ok()?;
                self.slots.push(Slot { generation: 1, value: None });
                i
            }
        };
        let slot = self.slots.get_mut(index as usize)?;
        slot.value = Some(value);
        self.len += 1;
        Some((u64::from(slot.generation) << 32) | u64::from(index))
    }

    /// The value under `key`, if it is still there.
    pub fn get(&self, key: u64) -> Option<&T> {
        let (generation, index) = split(key);
        self.slots.get(index).filter(|s| s.generation == generation)?.value.as_ref()
    }

    /// The value under `key`, mutably.
    pub fn get_mut(&mut self, key: u64) -> Option<&mut T> {
        let (generation, index) = split(key);
        self.slots.get_mut(index).filter(|s| s.generation == generation)?.value.as_mut()
    }

    /// Whether `key` names a value.
    pub fn contains(&self, key: u64) -> bool {
        self.get(key).is_some()
    }

    /// Take the value under `key`; its slot is free again, under a new
    /// generation.
    pub fn remove(&mut self, key: u64) -> Option<T> {
        let (generation, index) = split(key);
        let slot = self.slots.get_mut(index).filter(|s| s.generation == generation)?;
        let value = slot.value.take()?;
        // Skip 0 on wrap, so no key is ever 0.
        slot.generation = slot.generation.checked_add(1).unwrap_or(1);
        self.len -= 1;
        if let Ok(i) = u32::try_from(index) {
            self.free.push(i);
        }
        Some(value)
    }

    /// Every value held (O(slots): reports only).
    pub fn values(&self) -> impl Iterator<Item = &T> {
        self.slots.iter().filter_map(|s| s.value.as_ref())
    }

    /// Every `(key, value)` held (O(slots): overload shedding only).
    pub fn iter(&self) -> impl Iterator<Item = (u64, &T)> {
        self.slots
            .iter()
            .enumerate()
            .filter_map(|(i, s)| s.value.as_ref().map(|v| ((u64::from(s.generation) << 32) | (i as u64), v)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn insert_get_remove_and_reuse_under_a_new_key() {
        let mut s = Slab::new();
        let a = s.insert("a").expect("room");
        let b = s.insert("b").expect("room");
        assert_ne!(a, 0);
        assert_eq!((s.get(a), s.get(b), s.len()), (Some(&"a"), Some(&"b"), 2));
        assert!(s.contains(a));
        if let Some(v) = s.get_mut(b) {
            *v = "B";
        }
        assert_eq!(s.remove(a), Some("a"));
        assert_eq!((s.remove(a), s.get(a), s.contains(a), s.len()), (None, None, false, 1));
        // The slot is reused, under a key the old one does not match.
        let c = s.insert("c").expect("room");
        assert_eq!(c & u64::from(u32::MAX), a & u64::from(u32::MAX));
        assert_ne!(c, a);
        assert_eq!((s.get(a), s.get(c)), (None, Some(&"c")));
        assert!(s.get_mut(a).is_none());
        let mut all: Vec<&str> = s.values().copied().collect();
        all.sort_unstable();
        assert_eq!(all, vec!["B", "c"]);
        // Keys that were never handed out.
        assert_eq!((s.get(0), s.get(999_999)), (None, None));
        assert_eq!(s.remove(u64::MAX), None);
    }

    #[test]
    fn a_wrapped_generation_skips_zero() {
        let mut s = Slab::new();
        let k = s.insert(1).expect("room");
        if let Some(slot) = s.slots.get_mut(0) {
            slot.generation = u32::MAX;
        }
        let k = (u64::from(u32::MAX) << 32) | (k & u64::from(u32::MAX));
        assert_eq!(s.remove(k), Some(1));
        let k2 = s.insert(2).expect("room");
        assert_eq!(k2 >> 32, 1);
    }
}
