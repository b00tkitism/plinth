//! The groups of this process: found by id in O(1), walked in id order
//! (status and settle rounds step groups in the same order on every run), or
//! from one of them on (ticks).

use plinth_core::{FastMap, GroupId};

/// Groups by id. Adding one (rare: create, join, restore, restart) or
/// removing one (rarer: a group restored elsewhere is dropped) keeps the
/// list sorted and renumbers the index.
pub(crate) struct Groups<G> {
    /// Sorted by id.
    list: Vec<(GroupId, G)>,
    /// Position in `list` of each id.
    index: FastMap<GroupId, usize>,
}

impl<G> Groups<G> {
    /// No groups.
    pub fn new() -> Self {
        Self { list: Vec::new(), index: FastMap::default() }
    }

    /// True if no group is here.
    pub fn is_empty(&self) -> bool {
        self.list.is_empty()
    }

    /// True if `id` is here.
    pub fn contains_key(&self, id: &GroupId) -> bool {
        self.index.contains_key(id)
    }

    /// The group `id`.
    pub fn get(&self, id: &GroupId) -> Option<&G> {
        let at = *self.index.get(id)?;
        self.list.get(at).map(|(_, g)| g)
    }

    /// The group `id`.
    pub fn get_mut(&mut self, id: &GroupId) -> Option<&mut G> {
        let at = *self.index.get(id)?;
        self.list.get_mut(at).map(|(_, g)| g)
    }

    /// Add group `id`, or replace it if present.
    pub fn insert(&mut self, id: GroupId, group: G) {
        match self.list.binary_search_by_key(&id, |(i, _)| *i) {
            Ok(at) => self.list[at].1 = group,
            Err(at) => {
                self.list.insert(at, (id, group));
                for (pos, (i, _)) in self.list.iter().enumerate().skip(at) {
                    self.index.insert(*i, pos);
                }
            }
        }
    }

    /// Remove group `id`; returns it if it was here.
    pub fn remove(&mut self, id: &GroupId) -> Option<G> {
        let at = self.index.remove(id)?;
        let (_, group) = self.list.remove(at);
        for (pos, (i, _)) in self.list.iter().enumerate().skip(at) {
            self.index.insert(*i, pos);
        }
        Some(group)
    }

    /// Ids and groups in id order.
    pub fn iter(&self) -> impl Iterator<Item = (&GroupId, &G)> {
        self.list.iter().map(|(id, g)| (id, g))
    }

    /// Ids and groups in id order.
    pub fn iter_mut(&mut self) -> impl Iterator<Item = (&GroupId, &mut G)> {
        self.list.iter_mut().map(|(id, g)| (&*id, g))
    }

    /// Ids and groups in id order from the `first`-th on (counted round), then
    /// those before it.
    pub fn iter_mut_from(&mut self, first: usize) -> impl Iterator<Item = (&GroupId, &mut G)> {
        let first = first % self.list.len().max(1);
        let (before, from) = self.list.split_at_mut(first);
        from.iter_mut().chain(before).map(|(id, g)| (&*id, g))
    }

    /// Ids in order.
    pub fn keys(&self) -> impl Iterator<Item = &GroupId> {
        self.list.iter().map(|(id, _)| id)
    }

    /// Groups in id order.
    pub fn values(&self) -> impl Iterator<Item = &G> {
        self.list.iter().map(|(_, g)| g)
    }

    /// Groups in id order.
    pub fn values_mut(&mut self) -> impl Iterator<Item = &mut G> {
        self.list.iter_mut().map(|(_, g)| g)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn walks_in_id_order_whatever_the_insert_order() {
        let mut a = Groups::new();
        let mut b = Groups::new();
        for id in [5, 1, 9, 3] {
            a.insert(GroupId(id), id * 10);
        }
        for id in [9, 3, 5, 1] {
            b.insert(GroupId(id), id * 10);
        }
        let ids: Vec<u64> = a.keys().map(|g| g.0).collect();
        assert_eq!(ids, vec![1, 3, 5, 9]);
        assert_eq!(a.iter().collect::<Vec<_>>(), b.iter().collect::<Vec<_>>());
        assert_eq!(a.values().copied().collect::<Vec<_>>(), vec![10, 30, 50, 90]);
        for (first, order) in [(0, [1, 3, 5, 9]), (1, [3, 5, 9, 1]), (3, [9, 1, 3, 5]), (6, [5, 9, 1, 3])] {
            assert_eq!(a.iter_mut_from(first).map(|(id, _)| id.0).collect::<Vec<_>>(), order);
        }
        assert_eq!(Groups::<u8>::new().iter_mut_from(3).count(), 0);
    }

    #[test]
    fn lookups_follow_groups_moved_by_a_remove() {
        let mut g = Groups::new();
        for id in [2, 4, 8] {
            g.insert(GroupId(id), id);
        }
        assert_eq!(g.remove(&GroupId(4)), Some(4));
        assert_eq!(g.remove(&GroupId(4)), None);
        assert_eq!((g.get(&GroupId(2)), g.get(&GroupId(4)), g.get(&GroupId(8))), (Some(&2), None, Some(&8)));
        assert_eq!(g.keys().map(|i| i.0).collect::<Vec<_>>(), vec![2, 8]);
    }

    #[test]
    fn lookups_follow_groups_moved_by_an_insert() {
        let mut g = Groups::new();
        g.insert(GroupId(4), 'd');
        g.insert(GroupId(8), 'h');
        // Shifts 4 and 8 one place right.
        g.insert(GroupId(2), 'b');
        assert_eq!(g.get_mut(&GroupId(2)).copied(), Some('b'));
        assert_eq!(g.get_mut(&GroupId(4)).copied(), Some('d'));
        assert_eq!(g.get_mut(&GroupId(8)).copied(), Some('h'));
        assert_eq!(g.get_mut(&GroupId(3)), None);
        assert_eq!(g.get(&GroupId(4)).copied(), Some('d'));
        assert_eq!(g.get(&GroupId(3)), None);
        assert!(g.contains_key(&GroupId(8)) && !g.contains_key(&GroupId(3)));
        // Replacing keeps the place.
        g.insert(GroupId(4), 'D');
        assert_eq!(g.values().copied().collect::<String>(), "bDh");
        for v in g.values_mut() {
            *v = v.to_ascii_uppercase();
        }
        for (id, v) in g.iter_mut() {
            if id.0 == 8 {
                *v = 'x';
            }
        }
        assert_eq!(g.get_mut(&GroupId(8)).copied(), Some('x'));
        assert_eq!(g.values().copied().collect::<String>(), "BDx");
    }
}
