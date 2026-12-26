//! What this process learned about other DCs (docs/SCALE.md, "Learned
//! groups"): per vshard of another DC it sends to, the group serving it;
//! per such group, the node that led it last; per DC, its front doors.
//!
//! A process holds no map, members or addresses of another DC. These
//! tables hold only what it used, each capped by its share of
//! `memory_mib` (`Caps`). A full table drops an entry not used since the
//! hand last passed it (second chance): O(1) amortized, no allocation once
//! full, and the same order on every run (the simulator replays). A
//! dropped entry costs one more round through a front door.

use plinth_core::peer::Owner;
use plinth_core::{DcId, FastMap, GroupId, MapEpoch, Mono, NodeId, VShardId};
use std::cell::Cell;
use std::collections::VecDeque;
use std::hash::Hash;

/// Least time between two lookups of one DC's discovery entry.
pub(crate) const DISCOVER_EVERY_MS: u64 = 1_000;

/// Front doors kept per DC (the helper's discovery entry may list more).
pub(crate) const DOORS_KEPT: usize = 4;

/// Wait before a `Locate` without an answer is sent again: above a WAN
/// round trip, so a slow answer is not taken for a dead door. It doubles
/// per try up to `LOCATE_RETRY_MAX_MS`. A first `Locate` goes at once.
pub(crate) const LOCATE_RETRY_MS: u64 = 200;
pub(crate) const LOCATE_RETRY_MAX_MS: u64 = 5_000;

/// An unanswered `Locate` to a DC: the door asked, when it may be asked
/// again, and how many times it was asked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Asking {
    door: NodeId,
    again: Mono,
    tries: u32,
}

/// What to do about a `Locate` to a DC now (`Learned::locate`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LocateNow {
    /// Send it to `door`; with `rediscover`, every door failed in a row:
    /// also read the DC's entry again (`FromEngine::Discover { fresh }`).
    Ask { door: NodeId, rediscover: bool },
    /// One is on its way: wait.
    Wait,
    /// No door of the DC is known: look the DC up.
    Discover,
}

/// Table sizes for a `memory_mib` budget: per MiB, 64 vshard owners, 16
/// group leaders and 4 DCs. With 1 GB that is 65,536 owners, 16,384
/// leaders and 4,096 DCs, about 5 MB in all (under 1 % of the budget).
/// Links to nodes of other DCs (one per DC) queue at most 8 KiB per MiB
/// while down, all of them together: 8 MiB with 1 GB.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Caps {
    pub owners: usize,
    pub leaders: usize,
    pub dcs: usize,
    pub link_queue_bytes: usize,
}

impl Caps {
    pub fn of(memory_mib: u64) -> Self {
        let mib = usize::try_from(memory_mib).unwrap_or(usize::MAX).max(1);
        Caps { owners: mib.saturating_mul(64), leaders: mib.saturating_mul(16), dcs: mib.saturating_mul(4), link_queue_bytes: mib.saturating_mul(8 << 10) }
    }

    /// These caps with every table at most `cap` entries
    /// (`Tune::learned_cap`; 0 changes nothing).
    pub fn at_most(self, cap: u64) -> Self {
        let Ok(cap) = usize::try_from(cap) else { return self };
        if cap == 0 {
            return self;
        }
        Caps { owners: self.owners.min(cap), leaders: self.leaders.min(cap), dcs: self.dcs.min(cap), ..self }
    }
}

/// What the tables of other DCs dropped or were told, counted since the
/// process started (`Node::debug_learned_counts`): the simulator checks
/// that a small cap really evicts and that bounces really teach owners.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LearnedCounts {
    /// Vshard owners of other DCs evicted from a full table.
    pub owners_evicted: u64,
    /// Group leaders of other DCs evicted from a full table.
    pub leaders_evicted: u64,
    /// Links to nodes of other DCs evicted (with their address) at the cap.
    pub links_evicted: u64,
    /// `Ack`s from another DC that bounced entries (`Moved`).
    pub bounces: u64,
    /// Of those, the ones whose `owners` changed a learned owner.
    pub bounce_owners: u64,
}

impl LearnedCounts {
    /// Field by field sum (the counts of two processes, or of one process
    /// before and after a restart).
    pub fn add(&mut self, o: LearnedCounts) {
        self.owners_evicted += o.owners_evicted;
        self.leaders_evicted += o.leaders_evicted;
        self.links_evicted += o.links_evicted;
        self.bounces += o.bounces;
        self.bounce_owners += o.bounce_owners;
    }
}

/// A capped map with second-chance eviction. Entries are never removed,
/// only replaced or evicted, so `order` holds each key once.
pub(crate) struct Capped<K, V> {
    map: FastMap<K, (V, Cell<bool>)>,
    /// Keys in insertion order; the front is where the hand is.
    order: VecDeque<K>,
    cap: usize,
    /// Entries evicted so far.
    evicted: u64,
}

impl<K: Copy + Eq + Hash, V> Capped<K, V> {
    pub fn new(cap: usize) -> Self {
        Self { map: FastMap::default(), order: VecDeque::new(), cap: cap.max(1), evicted: 0 }
    }

    /// Entries evicted so far.
    pub fn evicted(&self) -> u64 {
        self.evicted
    }

    /// The value of `key`, marked as used.
    #[inline]
    pub fn get(&self, key: &K) -> Option<&V> {
        let (v, used) = self.map.get(key)?;
        used.set(true);
        Some(v)
    }

    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        let (v, used) = self.map.get_mut(key)?;
        used.set(true);
        Some(v)
    }

    /// Set `key` to `value`, evicting one entry first if the table is full.
    pub fn insert(&mut self, key: K, value: V) {
        if let Some((v, used)) = self.map.get_mut(&key) {
            *v = value;
            used.set(true);
            return;
        }
        if self.map.len() >= self.cap {
            self.evict_one();
        }
        self.map.insert(key, (value, Cell::new(false)));
        self.order.push_back(key);
    }

    /// Drop the first entry the hand finds unused since its last pass.
    fn evict_one(&mut self) {
        while let Some(k) = self.order.pop_front() {
            match self.map.get(&k) {
                Some((_, used)) if used.get() => {
                    used.set(false);
                    self.order.push_back(k);
                }
                Some(_) => {
                    self.map.remove(&k);
                    self.evicted += 1;
                    return;
                }
                // Never happens: entries are only removed here.
                None => {}
            }
        }
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// Bytes held: each entry in the map and in the order.
    pub fn ram_bytes(&self) -> usize {
        use std::mem::size_of;
        self.map.capacity() * (size_of::<(K, (V, Cell<bool>))>() + 1) + self.order.capacity() * size_of::<K>()
    }
}

/// A DC's front doors and the one to use now.
pub(crate) struct Doors {
    pub doors: Vec<(NodeId, String)>,
    /// Index of the door to use now.
    at: usize,
    /// Doors that failed since one answered: all of them failed means the
    /// entry is read again (`Learned::door_failed`).
    failed: usize,
}

impl Doors {
    /// Use the door after `node`; false if `node` is not the one used now.
    fn pass(&mut self, node: NodeId) -> bool {
        let used = self.doors.get(self.at).is_some_and(|(n, _)| *n == node);
        if used {
            self.at = (self.at + 1) % self.doors.len();
        }
        used
    }
}

/// The learned tables of one process.
pub(crate) struct Learned {
    /// (DC, vshard) -> the group serving it there, and that entry's epoch.
    owners: Capped<(DcId, VShardId), (GroupId, MapEpoch)>,
    /// Group of another DC -> the node that led it last (`None`: not known,
    /// frames go through a front door).
    leaders: Capped<GroupId, Option<NodeId>>,
    dcs: Capped<DcId, Doors>,
    /// When each DC's entry was last asked for (`may_discover`).
    asked: Capped<DcId, Mono>,
    /// Per DC, the `Locate` not answered yet (`locate`).
    locating: Capped<DcId, Option<Asking>>,
    /// `Ack`s of other DCs that bounced entries, and those whose owners
    /// changed a learned owner (`bounced`).
    bounces: (u64, u64),
}

impl Learned {
    pub fn new(caps: Caps) -> Self {
        Self {
            owners: Capped::new(caps.owners),
            leaders: Capped::new(caps.leaders),
            dcs: Capped::new(caps.dcs),
            asked: Capped::new(caps.dcs),
            locating: Capped::new(caps.dcs),
            bounces: (0, 0),
        }
    }

    /// An `Ack` of another DC bounced entries; `changed`: its `owners`
    /// changed a learned owner (`learn` returned true).
    pub fn bounced(&mut self, changed: bool) {
        self.bounces.0 += 1;
        self.bounces.1 += u64::from(changed);
    }

    /// What the tables dropped or were told so far (links are counted by
    /// `Peers`).
    pub fn counts_so_far(&self) -> LearnedCounts {
        LearnedCounts {
            owners_evicted: self.owners.evicted(),
            leaders_evicted: self.leaders.evicted(),
            links_evicted: 0,
            bounces: self.bounces.0,
            bounce_owners: self.bounces.1,
        }
    }

    /// Whether a `Locate` to `dc` goes now, and to which door: at once if
    /// none is on its way; else once `LOCATE_RETRY_MS` passed, doubling per
    /// unanswered try up to `LOCATE_RETRY_MAX_MS`, to the next door (the
    /// one that did not answer counts as failed: `door_failed`). The
    /// caller sends what `Ask` names.
    pub fn locate(&mut self, dc: DcId, now: Mono) -> LocateNow {
        let asking = self.locating.get(&dc).copied().flatten();
        let (tries, rediscover) = match asking {
            Some(a) if now < a.again => return LocateNow::Wait,
            Some(a) => (a.tries, self.door_failed(dc, a.door)),
            None => (0, false),
        };
        let Some(door) = self.door(dc) else { return LocateNow::Discover };
        let wait = LOCATE_RETRY_MS.saturating_mul(1 << tries.min(16)).min(LOCATE_RETRY_MAX_MS);
        self.locating.insert(dc, Some(Asking { door, again: now.plus_ms(wait), tries: tries.saturating_add(1) }));
        LocateNow::Ask { door, rediscover }
    }

    /// Whether there is nothing to do yet about vshards of `dc` with no
    /// owner known: its `Locate` is on its way, or the DC was looked up and
    /// no door came yet.
    pub fn locate_waits(&self, dc: DcId, now: Mono) -> bool {
        match self.locating.get(&dc).copied().flatten() {
            Some(a) if now < a.again => true,
            _ => self.door(dc).is_none() && !self.discover_due(dc, now),
        }
    }

    /// `dc` answered a `Locate`: the next one goes at once, and its doors
    /// count failures again from none.
    pub fn located(&mut self, dc: DcId, door: NodeId) {
        self.door_answered(dc, door);
        if self.locating.get(&dc).copied().flatten().is_some() {
            self.locating.insert(dc, None);
        }
    }

    /// Whether a `Locate` to `dc` is on its way (not answered yet).
    pub fn locating(&self, dc: DcId) -> bool {
        self.locating.get(&dc).copied().flatten().is_some()
    }

    /// True (and noted) if `dc`'s discovery entry may be asked for now: at
    /// most once per `DISCOVER_EVERY_MS` for the whole process.
    pub fn may_discover(&mut self, dc: DcId, now: Mono) -> bool {
        let due = self.discover_due(dc, now);
        if due {
            self.asked.insert(dc, now);
        }
        due
    }

    fn discover_due(&self, dc: DcId, now: Mono) -> bool {
        self.asked.get(&dc).is_none_or(|at| now.since(*at) >= DISCOVER_EVERY_MS * 1_000_000)
    }

    /// The group serving `vshard` of `dc`, if learned.
    #[inline]
    pub fn owner(&self, dc: DcId, vshard: VShardId) -> Option<GroupId> {
        self.owners.get(&(dc, vshard)).map(|(g, _)| *g)
    }

    /// Learn owners of `dc`'s vshards. An entry only moves forward: one of
    /// the epoch held or an older one changes nothing. (A group restored
    /// as another at the same epoch is not a new owner: the restore itself
    /// reaches this process, `Routing::learn_restores`, and
    /// `Routing::dest_group` follows it.) A changed owner drops nothing
    /// else: the old group's leader stays until it is evicted or refuses.
    /// Returns true if any entry changed.
    pub fn learn(&mut self, dc: DcId, owners: &[Owner]) -> bool {
        let mut changed = false;
        for o in owners {
            let key = (dc, o.vshard);
            let newer = self.owners.get(&key).is_none_or(|(_, e)| o.epoch > *e);
            if newer {
                self.owners.insert(key, (o.group, o.epoch));
                changed = true;
            }
        }
        changed
    }

    /// The node that led `group` last, if known.
    #[inline]
    pub fn leader(&self, group: GroupId) -> Option<NodeId> {
        self.leaders.get(&group).copied().flatten()
    }

    /// `node` answered for `group` as its leader.
    pub fn set_leader(&mut self, group: GroupId, node: NodeId) {
        if self.leaders.get(&group).copied().flatten() != Some(node) {
            self.leaders.insert(group, Some(node));
        }
    }

    /// `node` refused `group` or did not answer: the next frame goes
    /// through a front door. A refusal from a node no longer recorded is
    /// stale and changes nothing.
    pub fn leader_failed(&mut self, group: GroupId, node: NodeId) {
        if let Some(slot) = self.leaders.get_mut(&group) {
            if *slot == Some(node) {
                *slot = None;
            }
        }
    }

    /// Set `dc`'s front doors (`ToEngine::Dc`), up to `DOORS_KEPT`. An
    /// empty list (no entry, or discovery down) keeps what is held: a DC
    /// already known keeps working. If a `Locate` was waiting on a door
    /// that changed or left, or if new doors arrived, clear it so the new
    /// doors are tried at once with fresh backoff. Otherwise preserve the
    /// active door cursor (and failure count on an unchanged door set) so
    /// periodic rediscovery does not snap traffic back to a dead `doors[0]`
    /// or desynchronize an in-flight `Locate`.
    pub fn set_doors(&mut self, dc: DcId, mut doors: Vec<(NodeId, String)>) {
        if doors.is_empty() {
            return;
        }
        doors.truncate(DOORS_KEPT);
        let old = self.dcs.get(&dc);
        let still_same = |entry: &(NodeId, String)| old.is_some_and(|o| o.doors.contains(entry));
        let has_new = doors.iter().any(|e| !still_same(e));
        let mut locating_cleared = false;
        if let Some(asking) = self.locating.get(&dc).copied().flatten() {
            let asking_kept = doors.iter().find(|(n, _)| *n == asking.door).is_some_and(still_same);
            if !asking_kept || has_new {
                self.locating.insert(dc, None);
                locating_cleared = true;
            }
        }
        let (at, failed) = if locating_cleared && has_new {
            let first_new = doors.iter().position(|e| !still_same(e)).unwrap_or(0);
            (first_new, 0)
        } else {
            old.and_then(|o| {
                let cur = o.doors.get(o.at)?;
                let idx = doors.iter().position(|e| e == cur)?;
                let failed = if has_new || doors.len() != o.doors.len() { 0 } else { o.failed };
                Some((idx, failed))
            })
            .unwrap_or_default()
        };
        self.dcs.insert(dc, Doors { doors, at, failed });
    }

    /// The front door of `dc` to use now, or `None` if `dc` has none known
    /// (the caller asks the helper: `FromEngine::Discover`).
    pub fn door(&self, dc: DcId) -> Option<NodeId> {
        let d = self.dcs.get(&dc)?;
        d.doors.get(d.at % d.doors.len().max(1)).map(|(n, _)| *n)
    }

    /// The front doors held of `dc`, for a sender that counts its own
    /// tries: it does not move the door the others use.
    pub fn doors(&self, dc: DcId) -> &[(NodeId, String)] {
        self.dcs.get(&dc).map_or(&[], |d| &d.doors)
    }

    /// The address of `node` if it is a front door held for its DC.
    pub fn door_addr(&self, node: NodeId) -> Option<&str> {
        let d = self.dcs.get(&node.dc()?)?;
        d.doors.iter().find(|(n, _)| *n == node).map(|(_, a)| a.as_str())
    }

    /// The door `node` of `dc` answered: failures start counting again.
    pub fn door_answered(&mut self, dc: DcId, node: NodeId) {
        if let Some(d) = self.dcs.get_mut(&dc) {
            if d.doors.get(d.at).is_some_and(|(n, _)| *n == node) {
                d.failed = 0;
            }
        }
    }

    /// The door `node` of `dc` found no leader for a frame: the next one is
    /// used. It is alive, so this does not count as a failure: while a group
    /// has no leader its DC's entry is not read over and over.
    pub fn door_refused(&mut self, dc: DcId, node: NodeId) {
        if let Some(d) = self.dcs.get_mut(&dc) {
            d.pass(node);
        }
    }

    /// The door `node` of `dc` did not answer: the next one is used.
    /// Returns true once as many did not answer as there are doors, with no
    /// answer to a `Locate` between: the entry should be read again
    /// (`FromEngine::Discover { fresh: true }`). A failure of a door no
    /// longer used is stale.
    pub fn door_failed(&mut self, dc: DcId, node: NodeId) -> bool {
        let Some(d) = self.dcs.get_mut(&dc) else { return false };
        if !d.pass(node) {
            return false;
        }
        d.failed += 1;
        if d.failed >= d.doors.len() {
            d.failed = 0;
            return true;
        }
        false
    }

    /// Entries held: (owners, leaders, DCs).
    pub fn counts(&self) -> (usize, usize, usize) {
        (self.owners.len(), self.leaders.len(), self.dcs.len())
    }

    /// Bytes held by the three tables (door addresses included).
    pub fn ram_bytes(&self) -> usize {
        let addrs: usize = self.dcs.map.values().map(|(d, _)| d.doors.capacity() * std::mem::size_of::<(NodeId, String)>() + d.doors.iter().map(|(_, a)| a.capacity()).sum::<usize>()).sum();
        self.owners.ram_bytes() + self.leaders.ram_bytes() + self.dcs.ram_bytes() + self.asked.ram_bytes() + self.locating.ram_bytes() + addrs
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn owner(v: u16, g: u64, e: u64) -> Owner {
        Owner { vshard: VShardId(v), group: GroupId(g), epoch: MapEpoch(e) }
    }

    #[test]
    fn caps_scale_with_the_budget() {
        assert_eq!(Caps::of(1024), Caps { owners: 65_536, leaders: 16_384, dcs: 4_096, link_queue_bytes: 8 << 20 });
        assert_eq!(Caps::of(0), Caps { owners: 64, leaders: 16, dcs: 4, link_queue_bytes: 8 << 10 }, "never empty");
        assert_eq!(Caps::of(1024).at_most(0), Caps::of(1024), "0: by the budget");
        assert_eq!(Caps::of(1024).at_most(8), Caps { owners: 8, leaders: 8, dcs: 8, link_queue_bytes: 8 << 20 });
        assert_eq!(Caps::of(0).at_most(10), Caps { owners: 10, leaders: 10, dcs: 4, link_queue_bytes: 8 << 10 }, "only ever lower");
    }

    #[test]
    fn a_full_table_drops_an_entry_not_used_since_the_hand_passed() {
        let mut t: Capped<u32, u32> = Capped::new(3);
        for k in 1..=3 {
            t.insert(k, k * 10);
        }
        assert_eq!(t.get(&1), Some(&10), "1 is used");
        t.insert(4, 40);
        // 1 was used: it gets a second chance; 2 was not and goes.
        assert_eq!((t.get(&2), t.len()), (None, 3));
        // Replacing a held key evicts nothing.
        t.insert(3, 31);
        assert_eq!((t.get(&3), t.len()), (Some(&31), 3));
        // Every entry used: the hand clears them all and drops the first.
        for k in [1, 3, 4] {
            t.get(&k);
        }
        // Order is 3, 1, 4: one pass clears all three, the next drops 3.
        t.insert(5, 50);
        assert_eq!(t.len(), 3);
        assert_eq!((t.get(&3), t.get(&1), t.get(&4)), (None, Some(&10), Some(&40)));
        assert!(t.ram_bytes() > 0);
    }

    #[test]
    fn owners_only_move_forward() {
        let mut l = Learned::new(Caps::of(1024));
        let dc = DcId(7);
        assert_eq!(l.owner(dc, VShardId(3)), None);
        assert!(l.learn(dc, &[owner(3, 9, 5)]));
        assert_eq!(l.owner(dc, VShardId(3)), Some(GroupId(9)));
        assert!(!l.learn(dc, &[owner(3, 8, 4)]), "older");
        assert!(!l.learn(dc, &[owner(3, 9, 5)]), "the same");
        assert!(!l.learn(dc, &[owner(3, 7, 5)]), "another group at the same epoch");
        assert_eq!(l.owner(dc, VShardId(3)), Some(GroupId(9)));
        assert!(l.learn(dc, &[owner(3, 8, 6)]), "a Moved bounce names the new group");
        assert_eq!(l.owner(dc, VShardId(3)), Some(GroupId(8)));
        assert_eq!(l.owner(DcId(8), VShardId(3)), None, "per DC");
    }

    #[test]
    fn an_evicted_owner_is_a_miss_again() {
        let mut l = Learned::new(Caps { owners: 2, leaders: 1, dcs: 1, link_queue_bytes: 0 });
        l.learn(DcId(2), &[owner(1, 5, 1), owner(2, 5, 1), owner(3, 6, 1)]);
        assert_eq!(l.counts().0, 2);
        assert_eq!(l.owner(DcId(2), VShardId(1)), None, "the first went");
        assert_eq!(l.owner(DcId(2), VShardId(3)), Some(GroupId(6)));
        assert_eq!(l.counts_so_far().owners_evicted, 1, "one eviction counted");
        l.learn(DcId(2), &[owner(3, 7, 2)]);
        assert_eq!(l.counts_so_far().owners_evicted, 1, "a replaced entry is not an eviction");
        l.set_leader(GroupId(5), NodeId(1));
        l.set_leader(GroupId(6), NodeId(1));
        assert_eq!(l.counts_so_far().leaders_evicted, 1);
    }

    /// Bounces of other DCs are counted, and apart those that taught an
    /// owner; `LearnedCounts::add` sums field by field.
    #[test]
    fn bounces_are_counted_and_counts_add_up() {
        let mut l = Learned::new(Caps::of(1024));
        l.bounced(false);
        l.bounced(true);
        let c = l.counts_so_far();
        assert_eq!((c.bounces, c.bounce_owners), (2, 1));
        let mut sum = LearnedCounts { links_evicted: 3, ..c };
        sum.add(LearnedCounts { owners_evicted: 1, leaders_evicted: 2, links_evicted: 1, bounces: 1, bounce_owners: 1 });
        assert_eq!(sum, LearnedCounts { owners_evicted: 1, leaders_evicted: 2, links_evicted: 4, bounces: 3, bounce_owners: 2 });
    }

    #[test]
    fn leaders_are_learned_and_dropped_by_their_own_refusal_only() {
        let mut l = Learned::new(Caps::of(1024));
        let g = GroupId(4);
        assert_eq!(l.leader(g), None);
        l.set_leader(g, NodeId(2));
        l.leader_failed(g, NodeId(3));
        assert_eq!(l.leader(g), Some(NodeId(2)), "stale refusal");
        l.leader_failed(g, NodeId(2));
        assert_eq!(l.leader(g), None);
        l.leader_failed(GroupId(5), NodeId(2));
        assert_eq!(l.leader(GroupId(5)), None);
    }

    #[test]
    fn discovery_is_asked_at_most_once_a_second_per_dc() {
        let mut l = Learned::new(Caps::of(1024));
        let ms = |n: u64| Mono(n * 1_000_000);
        assert!(l.may_discover(DcId(2), ms(5)));
        assert!(!l.may_discover(DcId(2), ms(900)));
        assert!(l.may_discover(DcId(3), ms(900)), "per DC");
        assert!(l.may_discover(DcId(2), ms(1_005)));
    }

    /// A door that refuses is alive: the next one is used, but a round of
    /// refusals (a group without a leader) does not ask for a fresh entry,
    /// and one between doors that do not answer does not hide them.
    #[test]
    fn a_refusal_moves_to_the_next_door_and_is_no_failure() {
        let mut l = Learned::new(Caps::of(1024));
        let dc = DcId(3);
        l.door_refused(dc, NodeId(1));
        l.set_doors(dc, (1..=4).map(|n| (NodeId(n), format!("h{n}:1"))).collect());
        for n in (1..=4).chain(1..=3) {
            assert_eq!(l.door(dc), Some(NodeId(n)));
            l.door_refused(dc, NodeId(n));
            l.door_refused(dc, NodeId(n));
        }
        assert!(!l.door_failed(dc, NodeId(4)), "the first that did not answer");
        assert!(!l.door_failed(dc, NodeId(1)));
        assert!(!l.door_failed(dc, NodeId(2)));
        l.door_refused(dc, NodeId(3));
        assert!(l.door_failed(dc, NodeId(4)), "four times no answer");
    }

    #[test]
    fn doors_rotate_and_all_failing_asks_for_a_fresh_entry() {
        let mut l = Learned::new(Caps::of(1024));
        let dc = DcId(3);
        assert_eq!(l.door(dc), None);
        assert!(!l.door_failed(dc, NodeId(1)), "unknown DC");
        l.set_doors(dc, (1..=6).map(|n| (NodeId(n), format!("h{n}:1"))).collect());
        assert_eq!(l.dcs.get(&dc).map(|d| d.doors.len()), Some(DOORS_KEPT));
        assert_eq!(l.door(dc), Some(NodeId(1)));
        assert!(!l.door_failed(dc, NodeId(1)));
        assert!(!l.door_failed(dc, NodeId(1)), "stale: door 2 is used now");
        assert_eq!(l.door(dc), Some(NodeId(2)));
        l.door_answered(dc, NodeId(2));
        assert!(!l.door_failed(dc, NodeId(2)));
        assert!(!l.door_failed(dc, NodeId(3)));
        assert!(!l.door_failed(dc, NodeId(4)));
        assert!(l.door_failed(dc, NodeId(1)), "every door failed in a row");
        // Discovery down: an empty answer keeps the doors held.
        l.set_doors(dc, Vec::new());
        assert_eq!(l.door(dc), Some(NodeId(2)));
        l.door_answered(dc, NodeId(9));
        assert!(l.ram_bytes() > 0);
    }

    /// A first `Locate` goes at once; one without an answer waits a short
    /// backoff (doubling per try, capped) and goes to the next door; once
    /// every door failed in a row the DC is also looked up afresh. An
    /// answer lets the next one go at once. With no door known the DC is
    /// looked up.
    /// A door's address, for its link when a frame goes to it: only of a
    /// door held for the node's DC.
    #[test]
    fn a_door_address_is_known_while_its_dc_is_held() {
        let mut l = Learned::new(Caps::of(1).at_most(1));
        let (a, b) = (NodeId::in_dc(DcId(2), 1).unwrap(), NodeId::in_dc(DcId(3), 1).unwrap());
        l.set_doors(DcId(2), vec![(a, "a:1".into())]);
        assert_eq!(l.door_addr(a), Some("a:1"));
        assert_eq!(l.door_addr(NodeId::in_dc(DcId(2), 2).unwrap()), None, "not a door of DC 2");
        assert_eq!(l.door_addr(NodeId(0)), None, "no DC");
        l.set_doors(DcId(3), vec![(b, "b:1".into())]);
        assert_eq!((l.door_addr(a), l.door_addr(b)), (None, Some("b:1")), "DC 2's doors evicted");
    }

    #[test]
    fn locate_goes_at_once_and_retries_with_a_short_backoff_through_the_doors() {
        let mut l = Learned::new(Caps::of(1));
        let dc = DcId(3);
        let ms = |n: u64| Mono(n * 1_000_000);
        let ask = |n, rediscover| LocateNow::Ask { door: NodeId(n), rediscover };
        assert_eq!(l.locate(dc, ms(0)), LocateNow::Discover, "no door known");
        l.set_doors(dc, vec![(NodeId(1), "a".into()), (NodeId(2), "b".into())]);
        assert_eq!(l.locate(dc, ms(0)), ask(1, false), "at once");
        // Each unanswered try waits twice as long, up to the cap; the doors
        // take turns, and each full round of failures looks the DC up.
        let (mut at, mut waits, mut asked) = (0, Vec::new(), Vec::new());
        for _ in 0..8 {
            let before = at;
            let got = loop {
                match l.locate(dc, ms(at)) {
                    LocateNow::Wait => at += 1,
                    other => break other,
                }
            };
            waits.push(at - before);
            asked.push(got);
        }
        let r = LOCATE_RETRY_MS;
        assert_eq!(waits, vec![r, 2 * r, 4 * r, 8 * r, 16 * r, LOCATE_RETRY_MAX_MS, LOCATE_RETRY_MAX_MS, LOCATE_RETRY_MAX_MS]);
        assert_eq!(asked, vec![ask(2, false), ask(1, true), ask(2, false), ask(1, true), ask(2, false), ask(1, true), ask(2, false), ask(1, true)]);
        l.located(dc, NodeId(1));
        assert_eq!(l.locate(dc, ms(at)), ask(1, false), "answered: the next goes at once");
    }

    /// Fresh front doors arriving via `set_doors` (`ToEngine::Dc`) must clear
    /// a stale `locating` wait on dead/replaced or re-addressed doors so
    /// `dc_found` immediately sends `Locate` with fresh backoff, while an
    /// identical unchanged door list preserves the existing backoff.
    #[test]
    fn set_doors_clears_locating_when_doors_change_so_new_doors_are_tried_at_once() {
        let mut l = Learned::new(Caps::of(1));
        let dc = DcId(3);
        let ms = |n: u64| Mono(n * 1_000_000);
        l.set_doors(dc, vec![(NodeId(1), "a1".into()), (NodeId(2), "a2".into())]);
        assert_eq!(l.locate(dc, ms(0)), LocateNow::Ask { door: NodeId(1), rediscover: false });
        assert_eq!(l.locate(dc, ms(LOCATE_RETRY_MS)), LocateNow::Ask { door: NodeId(2), rediscover: false });
        let t = LOCATE_RETRY_MS + 2 * LOCATE_RETRY_MS;
        assert_eq!(l.locate(dc, ms(t)), LocateNow::Ask { door: NodeId(1), rediscover: true });
        assert!(l.locate_waits(dc, ms(t + 10)), "waiting on dead door 1");

        // Re-delivering the exact same unchanged doors keeps the backoff.
        l.set_doors(dc, vec![(NodeId(1), "a1".into()), (NodeId(2), "a2".into())]);
        assert!(l.locate_waits(dc, ms(t + 10)), "unchanged doors must preserve backoff");

        // Fresh doors arrive 10 ms later: locating wait and backoff reset immediately.
        l.set_doors(dc, vec![(NodeId(3), "a3".into()), (NodeId(4), "a4".into())]);
        assert!(!l.locate_waits(dc, ms(t + 10)), "fresh doors must clear stale locate wait");
        assert_eq!(l.locate(dc, ms(t + 10)), LocateNow::Ask { door: NodeId(3), rediscover: false }, "new door must be asked at once");
        assert_eq!(l.locate(dc, ms(t + 10 + LOCATE_RETRY_MS - 1)), LocateNow::Wait, "fresh backoff starts from LOCATE_RETRY_MS");
        let t2 = t + 10 + LOCATE_RETRY_MS;
        assert_eq!(l.locate(dc, ms(t2)), LocateNow::Ask { door: NodeId(4), rediscover: false });

        // Same door NodeId at a new address also clears the stale locate wait.
        assert!(l.locate_waits(dc, ms(t2 + 1)));
        l.set_doors(dc, vec![(NodeId(4), "a4-new".into())]);
        assert!(!l.locate_waits(dc, ms(t2 + 1)), "changed door address must clear locate wait");
        assert_eq!(l.locate(dc, ms(t2 + 1)), LocateNow::Ask { door: NodeId(4), rediscover: false });
    }

    /// Periodic unchanged `ToEngine::Dc` deliveries must preserve the active
    /// rotated door and keep an in-flight `Locate` synchronized with `at` and
    /// `failed` so failover does not snap back to a dead `doors[0]`.
    #[test]
    fn set_doors_preserves_rotation_and_in_flight_locate_on_unchanged_doors() {
        let dc = DcId(3);
        let ms = |n: u64| Mono(n * 1_000_000);
        let doors = vec![(NodeId(1), "a1".into()), (NodeId(2), "a2".into()), (NodeId(3), "a3".into())];

        // Case (a): healthy rotated door stays active across unchanged and
        // reordered identical door lists, and across adding a new door while idle.
        let mut l = Learned::new(Caps::of(1));
        l.set_doors(dc, doors.clone());
        assert_eq!(l.door(dc), Some(NodeId(1)));
        assert!(!l.door_failed(dc, NodeId(1)));
        assert_eq!(l.door(dc), Some(NodeId(2)));
        l.door_answered(dc, NodeId(2));

        l.set_doors(dc, doors.clone());
        assert_eq!(l.door(dc), Some(NodeId(2)), "unchanged set_doors must not snap back to dead doors[0]");

        l.set_doors(dc, vec![(NodeId(3), "a3".into()), (NodeId(2), "a2".into()), (NodeId(1), "a1".into())]);
        assert_eq!(l.door(dc), Some(NodeId(2)), "reordered identical doors must preserve active door");

        l.set_doors(dc, vec![(NodeId(1), "a1".into()), (NodeId(2), "a2".into()), (NodeId(3), "a3".into()), (NodeId(4), "a4".into())]);
        assert_eq!(l.door(dc), Some(NodeId(2)), "adding a new door while idle must keep healthy active door");

        // Case (b): in-flight Locate to door 2 stays aligned with `at` and `failed`
        // across unchanged set_doors, so timing out on door 2 advances to door 3
        // and failing door 3 triggers rediscover.
        let mut l2 = Learned::new(Caps::of(1));
        l2.set_doors(dc, doors.clone());
        assert_eq!(l2.locate(dc, ms(0)), LocateNow::Ask { door: NodeId(1), rediscover: false });
        assert_eq!(l2.locate(dc, ms(LOCATE_RETRY_MS)), LocateNow::Ask { door: NodeId(2), rediscover: false });

        l2.set_doors(dc, doors);
        assert!(l2.locate_waits(dc, ms(LOCATE_RETRY_MS + 10)), "unchanged doors must preserve locate wait");
        assert_eq!(l2.door(dc), Some(NodeId(2)), "active door must stay aligned with in-flight locate");

        let t2 = LOCATE_RETRY_MS + 2 * LOCATE_RETRY_MS;
        assert_eq!(
            l2.locate(dc, ms(t2)),
            LocateNow::Ask { door: NodeId(3), rediscover: false },
            "timeout on door 2 must advance to door 3 instead of snapping back to dead door 1"
        );
        let t3 = t2 + 4 * LOCATE_RETRY_MS;
        assert_eq!(
            l2.locate(dc, ms(t3)),
            LocateNow::Ask { door: NodeId(1), rediscover: true },
            "preserved failed count must trigger rediscover after all 3 doors fail"
        );

        // Case (c): adding a new door while a Locate is stuck tries the new door immediately.
        let mut l3 = Learned::new(Caps::of(1));
        l3.set_doors(dc, vec![(NodeId(1), "a1".into()), (NodeId(2), "a2".into())]);
        assert_eq!(l3.locate(dc, ms(0)), LocateNow::Ask { door: NodeId(1), rediscover: false });
        assert_eq!(l3.locate(dc, ms(LOCATE_RETRY_MS)), LocateNow::Ask { door: NodeId(2), rediscover: false });
        l3.set_doors(dc, vec![(NodeId(1), "a1".into()), (NodeId(2), "a2".into()), (NodeId(3), "a3".into())]);
        assert_eq!(
            l3.locate(dc, ms(LOCATE_RETRY_MS + 1)),
            LocateNow::Ask { door: NodeId(3), rediscover: false },
            "new door added while locating must be tried immediately"
        );
    }
}
