//! The groups to step in the next settle round.

use plinth_core::{FastSet, GroupId};

/// Groups touched since the last settle round. A hash set: marking is
/// O(1), and once it has grown to the groups a round touches, marking and
/// taking allocate nothing (`drain` keeps its capacity). Bounded by the
/// group count (no id twice); "every group" is a flag, not a list.
#[derive(Debug, Default)]
pub(crate) struct Dirty {
    ids: FastSet<GroupId>,
    all: bool,
}

impl Dirty {
    /// Mark one group.
    pub(crate) fn insert(&mut self, id: GroupId) {
        if !self.all {
            self.ids.insert(id);
        }
    }

    /// Mark every group.
    pub(crate) fn insert_all(&mut self) {
        self.all = true;
        self.ids.clear();
    }

    /// True if no group is marked.
    pub(crate) fn is_empty(&self) -> bool {
        !self.all && self.ids.is_empty()
    }

    /// True if `id` is marked.
    #[cfg(test)]
    pub(crate) fn contains(&self, id: &GroupId) -> bool {
        self.all || self.ids.contains(id)
    }

    /// Move the marked groups into `out` (cleared first), in id order (the
    /// set's own order is hash order); `groups` lists every group in id order
    /// (used when all are marked).
    pub(crate) fn take_into(&mut self, groups: impl Iterator<Item = GroupId>, out: &mut Vec<GroupId>) {
        out.clear();
        if std::mem::take(&mut self.all) {
            out.extend(groups);
            self.ids.clear();
        } else {
            out.extend(self.ids.drain());
            out.sort_unstable();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marks_once_and_takes_in_id_order() {
        let mut d = Dirty::default();
        assert!(d.is_empty());
        for id in [3, 1, 3, 2, 1] {
            d.insert(GroupId(id));
        }
        assert!(!d.is_empty() && d.contains(&GroupId(2)) && !d.contains(&GroupId(4)));
        let mut out = vec![GroupId(9)];
        d.take_into([GroupId(7)].into_iter(), &mut out);
        assert_eq!(out, vec![GroupId(1), GroupId(2), GroupId(3)]);
        assert!(d.is_empty());
        d.take_into(std::iter::empty(), &mut out);
        assert!(out.is_empty());
        // Taking keeps the set's room: marking again does not grow it.
        let room = d.ids.capacity();
        assert!(room >= 3);
        for id in [5, 4, 6] {
            d.insert(GroupId(id));
        }
        assert_eq!(d.ids.capacity(), room);
    }

    #[test]
    fn all_marks_every_group_until_taken() {
        let mut d = Dirty::default();
        d.insert(GroupId(5));
        d.insert_all();
        d.insert(GroupId(6));
        assert!(!d.is_empty() && d.contains(&GroupId(9)));
        let mut out = Vec::new();
        d.take_into([GroupId(1), GroupId(2)].into_iter(), &mut out);
        assert_eq!(out, vec![GroupId(1), GroupId(2)]);
        assert!(d.is_empty(), "the flag and the set are both cleared");
        d.insert(GroupId(4));
        d.take_into([GroupId(1)].into_iter(), &mut out);
        assert_eq!(out, vec![GroupId(4)]);
    }
}
