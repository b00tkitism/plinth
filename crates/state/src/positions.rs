//! Where the latest outbox entry of each destination key is
//! (`Streams::pending`).
//!
//! While a destination is away there is one position for every key something was
//! sent to, which may be millions. A snapshot must hold them as they were when it
//! began, but sorting and writing them all in that one step would stop every
//! group of the engine. So they lie in shards, and a snapshot writes a few of
//! these at a time. A key that changes in a shard not written yet leaves the
//! snapshot the position it had (`Snapshot::before`).

use plinth_core::{DcId, FastMap, GroupId, Key, StreamSeq};
use plinth_wire::DecodeError;

use crate::codec::*;
use crate::hash_entry_bytes;

/// The DC and group whose stream got the key's latest entry, and that entry's
/// sequence.
pub type Position = (DcId, GroupId, StreamSeq);

/// Shards of a group. At ten million positions, the most one destination may
/// have, writing one is a step of a few milliseconds.
const SHARDS: usize = 256;

/// Positions a snapshot writes in one step, give or take a shard.
const WRITTEN_AT_ONCE: usize = 8_192;

/// Bytes of an encoded position with its key.
const POSITION_BYTES: usize = 9 + 2 + 8 + 8;

/// The position of each key that has one.
#[derive(Clone, Debug, Default)]
pub struct Positions {
    /// By vshard. None before the first position.
    shards: Vec<FastMap<Key, Position>>,
    /// Positions in all of them.
    len: usize,
    /// The snapshot being written.
    snapshot: Option<Snapshot>,
}

#[derive(Clone, Debug)]
struct Snapshot {
    /// Shards written.
    written: usize,
    /// By shard: what each key changed since the snapshot began had then.
    /// Empty for a shard already written.
    before: Vec<FastMap<Key, Option<Position>>>,
}

impl Snapshot {
    /// `key` of shard `i` had `old` until now.
    fn note(&mut self, i: usize, key: Key, old: Option<Position>) {
        if i >= self.written {
            if let Some(before) = self.before.get_mut(i) {
                before.entry(key).or_insert(old);
            }
        }
    }
}

/// The same positions; a snapshot being written makes no difference.
impl PartialEq for Positions {
    fn eq(&self, other: &Self) -> bool {
        self.len == other.len && self.shards.iter().flatten().all(|(k, at)| other.get(*k) == Some(at))
    }
}

impl Eq for Positions {}

#[cfg(test)]
thread_local! {
    pub(crate) static POSITION_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl Positions {
    #[inline]
    fn shard_of(key: Key) -> usize {
        usize::from(key.vshard().0) % SHARDS
    }

    /// Keys with a position.
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    /// True if no key has one.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The position of `key`.
    #[inline]
    pub fn get(&self, key: Key) -> Option<&Position> {
        #[cfg(test)]
        POSITION_READS.set(POSITION_READS.get() + 1);
        self.shards.get(Self::shard_of(key)).and_then(|s| s.get(&key))
    }

    /// `key`'s latest entry is at `at`.
    #[inline]
    pub fn insert(&mut self, key: Key, at: Position) {
        self.update(key, |_| Some((at, ())));
    }

    /// Check the previous route and record its successor in one lookup.
    /// If `change` declines, leave both the position and snapshot alone.
    #[inline]
    pub(crate) fn update<T>(&mut self, key: Key, change: impl FnOnce(Option<Position>) -> Option<(Position, T)>) -> Option<T> {
        use std::collections::hash_map::Entry;
        if self.shards.is_empty() {
            self.shards.resize_with(SHARDS, FastMap::default);
        }
        let i = Self::shard_of(key);
        let shard = self.shards.get_mut(i)?;
        #[cfg(test)]
        POSITION_READS.set(POSITION_READS.get() + 1);
        let slot = shard.entry(key);
        let old = match &slot {
            Entry::Occupied(o) => Some(*o.get()),
            Entry::Vacant(_) => None,
        };
        let (at, result) = change(old)?;
        match slot {
            Entry::Occupied(mut o) => { o.insert(at); }
            Entry::Vacant(v) => {
                v.insert(at);
                self.len += 1;
            }
        }
        if let Some(s) = &mut self.snapshot {
            s.note(i, key, old);
        }
        Some(result)
    }

    /// True if one is in group `g`. O(positions).
    pub(crate) fn names(&self, g: GroupId) -> bool {
        self.shards.iter().flat_map(|s| s.values()).any(|(_, at, _)| *at == g)
    }

    /// Those in group `from` are in `to`. O(positions).
    pub(crate) fn rename(&mut self, from: GroupId, to: GroupId) {
        for (i, shard) in self.shards.iter_mut().enumerate() {
            for (k, at) in shard.iter_mut().filter(|(_, at)| at.1 == from) {
                if let Some(s) = &mut self.snapshot {
                    s.note(i, *k, Some(*at));
                }
                at.1 = to;
            }
        }
    }

    /// Drop those `keep` says no to. O(positions).
    pub(crate) fn retain(&mut self, keep: impl Fn(Key, &Position) -> bool) {
        self.len = 0;
        for (i, shard) in self.shards.iter_mut().enumerate() {
            shard.retain(|k, at| {
                let kept = keep(*k, at);
                if let Some(s) = self.snapshot.as_mut().filter(|_| !kept) {
                    s.note(i, *k, Some(*at));
                }
                kept
            });
            self.len += shard.len();
        }
    }

    /// Estimated RAM but for what a snapshot keeps while it is written. O(1).
    pub(crate) fn ram(&self) -> usize {
        self.shards.len() * std::mem::size_of::<FastMap<Key, Position>>() + self.len * hash_entry_bytes(std::mem::size_of::<(Key, Position)>())
    }

    /// `put_some` writes them as they are now, from the first on.
    pub(crate) fn snapshot_begin(&mut self) {
        self.snapshot = Some(Snapshot { written: 0, before: vec![FastMap::default(); self.shards.len()] });
    }

    /// The snapshot is given up.
    pub(crate) fn snapshot_abort(&mut self) {
        self.snapshot = None;
    }

    /// Append the snapshot's next ones; true if there are no more. Shard by
    /// shard and by key, so every member of the group writes the same.
    pub(crate) fn put_some(&mut self, out: &mut Vec<u8>) -> bool {
        let end = out.len() + WRITTEN_AT_ONCE * POSITION_BYTES;
        while out.len() < end {
            let Some(sorted) = self.next_shard() else {
                self.snapshot = None;
                return true;
            };
            for (k, (dc, group, seq)) in sorted {
                put_key(out, k);
                put_u16(out, dc.0);
                put_u64(out, group.0);
                put_u64(out, seq.0);
            }
        }
        false
    }

    /// The snapshot's next shard as it was when the snapshot began, by key.
    fn next_shard(&mut self) -> Option<Vec<(Key, Position)>> {
        let s = self.snapshot.as_mut()?;
        let before = std::mem::take(s.before.get_mut(s.written)?);
        let shard = self.shards.get(s.written)?;
        s.written += 1;
        let changed = before.iter().filter_map(|(k, at)| Some((*k, (*at)?)));
        let same = shard.iter().filter(|(k, _)| !before.contains_key(k)).map(|(k, at)| (*k, *at));
        let mut sorted: Vec<_> = same.chain(changed).collect();
        sorted.sort_unstable_by_key(|(k, _)| *k);
        #[cfg(any(test, feature = "testkit"))]
        crate::streams::POSITIONS_WALKED.set(crate::streams::POSITIONS_WALKED.get() + sorted.len());
        Some(sorted)
    }

    /// Read back what `put_some` wrote. Returns how many they were.
    pub(crate) fn read_some(&mut self, d: &mut Dec<'_>) -> Result<u64, DecodeError> {
        let before = self.len;
        let mut read = 0;
        while d.remaining() > 0 {
            let key = get_key(d)?;
            self.insert(key, (DcId(d.u16()?), GroupId(d.u64()?), StreamSeq(d.u64()?)));
            read += 1;
        }
        if self.len - before != read {
            return Err(DecodeError::Invalid("two positions of one key"));
        }
        Ok(read as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const N: u64 = 100_000;

    fn at(group: u64, seq: u64) -> Position {
        (DcId(1), GroupId(group), StreamSeq(seq))
    }

    fn many() -> Positions {
        let mut p = Positions::default();
        (0..N).for_each(|i| p.insert(Key::new(0, i), at(2, i)));
        p
    }

    /// The rest of the snapshot being written, step by step.
    fn written(p: &mut Positions) -> Vec<Vec<u8>> {
        let mut parts = Vec::new();
        loop {
            let mut part = Vec::new();
            let last = p.put_some(&mut part);
            parts.push(part);
            if last {
                return parts;
            }
        }
    }

    /// Every way a position changes.
    fn change(p: &mut Positions) {
        p.insert(Key::new(0, 5), at(3, 1));
        p.insert(Key::new(0, 5), at(3, 2));
        p.insert(Key::new(1, 5), at(3, 3));
        p.retain(|k, _| k.id % 2 == 1);
        p.rename(GroupId(2), GroupId(4));
    }

    /// A snapshot writes the positions of the moment it began, in bounded
    /// steps, whatever changes before its first step or between two; read back
    /// they are the same, and write the same.
    #[test]
    fn a_snapshot_writes_the_positions_as_they_were() {
        let then = many();
        let mut p = many();
        p.snapshot_begin();
        let parts = written(&mut p);
        assert!(parts.len() > 10 && parts.iter().all(|part| part.len() < 2 * WRITTEN_AT_ONCE * POSITION_BYTES));

        for steps in [0, 5] {
            let mut p = many();
            p.snapshot_begin();
            let mut out: Vec<Vec<u8>> = Vec::new();
            for _ in 0..steps {
                out.push(Vec::new());
                assert!(!p.put_some(out.last_mut().unwrap()));
            }
            change(&mut p);
            assert_eq!((p.len() as u64, p.get(Key::new(0, 5)), p.get(Key::new(0, 7))), (N / 2 + 1, Some(&at(3, 2)), Some(&at(4, 7))));
            assert!(p.names(GroupId(4)) && !p.names(GroupId(2)) && p != then);
            out.extend(written(&mut p));
            assert!(out == parts, "changed after {steps} steps");
        }

        let mut back = Positions::default();
        let read: u64 = parts.iter().map(|part| back.read_some(&mut Dec::new(part)).unwrap()).sum();
        assert_eq!(read, N);
        assert!(back == then);
        back.snapshot_begin();
        assert!(written(&mut back) == parts);
    }

    /// Nothing is kept for a snapshot that is given up, written or never begun;
    /// the next one writes what is there then.
    #[test]
    fn a_snapshot_that_ended_keeps_nothing() {
        let mut p = many();
        change(&mut p);
        assert!(p.snapshot.is_none());
        p.snapshot_begin();
        p.insert(Key::new(0, 5), at(3, 4));
        p.snapshot_abort();
        assert!(p.snapshot.is_none());
        p.snapshot_begin();
        let parts = written(&mut p);
        assert!(p.snapshot.is_none());
        let mut back = Positions::default();
        parts.iter().for_each(|part| assert!(back.read_some(&mut Dec::new(part)).is_ok()));
        assert!(back == p);
    }

    /// No position makes one empty step, also when the first one comes after
    /// the snapshot began. A torn position, or a second one of a key, is
    /// refused.
    #[test]
    fn positions_read_back_are_checked() {
        let mut p = Positions::default();
        p.snapshot_begin();
        p.insert(Key::new(0, 1), at(2, 3));
        assert_eq!(written(&mut p), vec![Vec::<u8>::new()]);
        p.snapshot_begin();
        let part = written(&mut p).concat();
        assert_eq!(part.len(), POSITION_BYTES);
        assert!(Positions::default().read_some(&mut Dec::new(&part[1..])).is_err());
        assert!(p.read_some(&mut Dec::new(&part)).is_err());
    }
}
