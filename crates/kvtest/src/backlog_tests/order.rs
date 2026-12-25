//! Random sequences of all that can happen to outbox entries on their way.
//! Whatever lists they waited in, each arrives once, and those for one key in
//! the order they were made.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use plinth_state::store::UnitStatus;
use plinth_state::streams::{Held, VShard, RECORDS_BACK, REQUEUE_PART};

use super::*;

/// The other DCs, with two groups each.
const FARS: [DcId; 3] = [DcId(2), DcId(3), DcId(4)];

/// The next step of the source group's log.
enum Op {
    /// A write on `src` makes an entry.
    Make { src: Key, to: KeyAt, group: Option<GroupId> },
    Cmd(KvCmd),
}

/// A number per run (xorshift).
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }

    fn of<T: Copy>(&mut self, all: &[T]) -> T {
        all[self.below(all.len())]
    }
}

/// A source group, and the groups its entries go to. Those take what is theirs
/// and bounce the rest.
struct World {
    rng: Rng,
    h: H,
    /// Proposed, not applied yet.
    log: VecDeque<Op>,
    /// The key that made each entry so far. An entry's place here is its number.
    made: Vec<Key>,
    /// The keys that make entries. The last one, and its vshard, move here
    /// now and then: their entries then wait for the group they came from.
    sources: [Key; 3],
    /// The keys they go to, two of them in one vshard.
    keys: [Key; 3],
    /// The group that serves a vshard in a DC, and what the source's leader
    /// knows of that.
    owner: BTreeMap<(DcId, VShardId), GroupId>,
    known: BTreeMap<(DcId, VShardId), GroupId>,
    home: BTreeMap<Key, DcId>,
    frozen: BTreeSet<Key>,
    groups: BTreeMap<(DcId, GroupId), State>,
    /// What each key got.
    arrived: BTreeMap<Key, Vec<u64>>,
    /// The last held key records were read for.
    last_read: Option<HeldKey>,
    bounced: usize,
}

/// The first `n` keys from id `from` on that `take` wants.
fn keys(from: u64, n: usize, take: impl Fn(Key) -> bool) -> Vec<Key> {
    (from..).map(key).filter(|k| take(*k)).take(n).collect()
}

impl World {
    fn new(seed: u64) -> Self {
        let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        let mut h = H::new();
        let outbox_ram_cap = rng.of(&[1, 4, 16, 48, 200]);
        h.one(KvCmd::Core(CoreCmd::SetGroupTune(GroupTune { outbox_ram_cap, ..GroupTune::default() })));
        REQUEUE_PART.set(rng.of(&[1, 2, 3, 5]));
        let moves = keys(3, 1, |k| k.vshard() != key(1).vshard() && k.vshard() != key(2).vshard())[0];
        h.s.sh.vshards.insert(moves.vshard(), VShard::new(UnitStatus::Active, 1));
        let near = keys(1_001, 1, |k| k.vshard() == key(1_000).vshard())[0];
        let other = keys(1_001, 1, |k| k.vshard() != key(1_000).vshard())[0];
        let group = |dc: DcId, n: u64| GroupId(u64::from(dc.0) * 10 + n);
        let vshards = [key(1_000).vshard(), other.vshard()];
        let owner: BTreeMap<_, _> = FARS.iter().flat_map(|dc| vshards.map(|v| ((*dc, v), group(*dc, 1)))).collect();
        let groups = FARS.iter().flat_map(|dc| [1, 2].map(|n| (*dc, group(*dc, n)))).map(|(dc, g)| ((dc, g), State::new(g, dc, &Tune::default())));
        World {
            rng,
            h,
            log: VecDeque::new(),
            made: Vec::new(),
            sources: [key(1), key(2), moves],
            keys: [key(1_000), near, other],
            known: owner.clone(),
            owner,
            home: BTreeMap::new(),
            frozen: BTreeSet::new(),
            groups: groups.collect(),
            arrived: BTreeMap::new(),
            last_read: None,
            bounced: 0,
        }
    }

    fn home(&self, k: Key) -> DcId {
        self.home.get(&k).copied().unwrap_or(FARS[0])
    }

    fn group_of(&self) -> impl Fn(DcId, VShardId) -> Option<GroupId> + Copy + '_ {
        |dc, v| self.known.get(&(dc, v)).copied()
    }

    /// One thing happens, and the log goes on by some entries or none.
    fn step(&mut self) {
        match self.rng.below(100) {
            0..=29 => self.write(),
            30..=49 => self.deliver(),
            50..=64 => self.ack(),
            65..=76 => self.requeue(&[]),
            77..=80 => self.log.push_back(Op::Cmd(KvCmd::Core(CoreCmd::Slice(Slice { close: false })))),
            81..=84 => self.change_owner(),
            85..=88 => self.learn(),
            89..=92 => self.move_home(),
            93..=95 => self.freeze_or_not(),
            96..=97 => self.unit_comes(),
            98 => self.requeue(&self.units()),
            _ => self.h = self.h.restored(),
        }
        while self.rng.below(3) > 0 && !self.log.is_empty() {
            self.apply();
        }
    }

    /// An entry for a key where its writer last knew it to live, to the group
    /// the leader knows.
    fn write(&mut self) {
        let (src, key) = (self.rng.of(&self.sources), self.rng.of(&self.keys));
        let dc = if self.rng.below(5) > 0 { self.home(key) } else { self.rng.of(&FARS) };
        let group = self.group_of()(dc, key.vshard());
        self.log.push_back(Op::Make { src, to: KeyAt { key, dc }, group });
    }

    fn apply(&mut self) {
        match self.log.pop_front() {
            Some(Op::Make { src, to, group }) => {
                let item = KvItem::Refund { amount: self.made.len() as u64 };
                self.made.push(src);
                self.h.s.sh.outbox.enqueue(src, to, group, item, &mut Vec::new());
            }
            Some(Op::Cmd(cmd)) => {
                let fx = self.h.one(cmd);
                assert!(matches!(fx.results[..], [KvReply::Done { .. }]), "{:?}", fx.results);
            }
            None => {}
        }
    }

    /// The destination of a stream gets some of its next entries.
    fn deliver(&mut self) {
        let streams = self.h.s.pending_streams();
        if !streams.is_empty() {
            let (stream, n) = (self.rng.of(&streams), 1 + self.rng.below(6));
            self.deliver_on(stream, n);
        }
    }

    fn deliver_on(&mut self, stream: StreamKey, max: usize) {
        let at = (stream.dst_dc, stream.dst_group);
        let served = |k: Key| self.home(k) == at.0 && self.owner[&(at.0, k.vshard())] == at.1 && !self.frozen.contains(&k);
        let served: BTreeSet<Key> = self.keys.into_iter().filter(|k| served(*k)).collect();
        let first = StreamSeq(self.groups[&at].inbound_applied(stream).0 + 1);
        let entries: Vec<_> = self.h.entries(stream).into_iter().filter(|e| e.seq >= first).take(max).collect();
        let acked = self.h.s.outbox_acked(stream);
        let (arrived, to) = (&mut self.arrived, self.groups.get_mut(&at).expect("a group"));
        let mut take = |e: &StreamEntry<KvItem>| {
            if !served.contains(&e.key) {
                return None;
            }
            arrived.entry(e.key).or_default().push(amount(e));
            Some(KvReply::Done { version: 0 })
        };
        to.sh.apply_inbound(stream, first, acked, entries.iter(), &mut Effects::default(), |_, e, _| take(e)).expect("in order");
    }

    /// A destination says what it took and what it bounced, all or a part, and
    /// again if the source has not recorded it yet.
    fn ack(&mut self) {
        let streams = self.h.s.pending_streams();
        if !streams.is_empty() {
            let (stream, max) = (self.rng.of(&streams), self.rng.of(&[1, 1 << 20]));
            self.ack_on(stream, max);
        }
    }

    fn ack_on(&mut self, stream: StreamKey, max_bytes: usize) {
        let at = (stream.dst_dc, stream.dst_group);
        let (applied, bounced) = self.groups[&at].inbound_ack(stream, self.h.s.outbox_acked(stream), max_bytes);
        self.bounced += bounced.len();
        // Only the group that has the vshard knows where a key of it went.
        let moved = |k: &Key| self.home(*k) != at.0 && self.owner[&(at.0, k.vshard())] == at.1;
        let moved = self.keys.iter().filter(|k| moved(k)).map(|k| MovedUnit { key: *k, home: self.home(*k) }).collect();
        self.log.push_back(Op::Cmd(KvCmd::Ack(DeliveryAck { stream, applied, epoch: 0, bounced, moved })));
    }

    /// The leader puts what may go on streams, and reads records back.
    fn requeue(&mut self, drained: &[MoveUnit]) {
        let max = 1 + self.rng.below(8);
        let due = self.h.s.requeue_due(self.group_of(), drained, max);
        let read = self.h.read_back(self.last_read, self.group_of());
        self.log.extend(due.map(Op::Cmd));
        if let Some((last, cmd)) = read {
            self.last_read = last;
            self.log.push_back(Op::Cmd(cmd));
        }
    }

    /// A vshard moves to the other group of a DC. The leader hears of it later
    /// (`learn`).
    fn change_owner(&mut self) {
        let (dc, key) = (self.rng.of(&FARS), self.rng.of(&self.keys));
        if let Some(g) = self.owner.get_mut(&(dc, key.vshard())) {
            g.0 = if g.0 % 10 == 1 { g.0 + 1 } else { g.0 - 1 };
        }
    }

    /// The leader learns who serves a vshard, or forgets it.
    fn learn(&mut self) {
        let at = (self.rng.of(&FARS), self.rng.of(&self.keys).vshard());
        if self.rng.below(3) > 0 {
            self.known.insert(at, self.owner[&at]);
        } else {
            self.known.remove(&at);
        }
    }

    fn move_home(&mut self) {
        let (key, dc) = (self.rng.of(&self.keys), self.rng.of(&FARS));
        self.home.insert(key, dc);
    }

    fn freeze_or_not(&mut self) {
        let key = self.rng.of(&self.keys);
        if !self.frozen.remove(&key) {
            self.frozen.insert(key);
        }
    }

    /// The units that move here: a vshard, and a key of it on its own.
    fn units(&self) -> [MoveUnit; 2] {
        [MoveUnit::VShard(self.sources[2].vshard()), MoveUnit::Key(self.sources[2])]
    }

    /// One of them comes: its entries wait for the group it came from. A
    /// vshard does not move while entries wait for a key of it.
    fn unit_comes(&mut self) {
        let [vshard, key] = self.units();
        let unit = self.rng.of(&[vshard, key]);
        let held = &mut self.h.s.sh.outbox.streams.held;
        if !held.contains_key(&HeldKey::Src(unit)) && !held.contains_key(&HeldKey::Src(key)) {
            held.insert(HeldKey::Src(unit), Held { from: Some(GroupId(7)), ..Held::default() });
        }
    }

    /// Nothing changes any more: all entries get where they go.
    fn settle(&mut self) {
        self.frozen.clear();
        self.known.clone_from(&self.owner);
        for _ in 0..500 {
            self.requeue_all();
            for stream in self.h.s.pending_streams() {
                self.deliver_on(stream, usize::MAX);
                self.ack_on(stream, 1 << 20);
            }
            self.apply_all();
            if self.h.s.outbox_total() == 0 {
                return;
            }
        }
        panic!("{} entries never leave: {:?}", self.h.s.outbox_total(), self.h.s.held_keys());
    }

    fn apply_all(&mut self) {
        while !self.log.is_empty() {
            self.apply();
        }
    }

    /// Everything that may go is on streams.
    fn requeue_all(&mut self) {
        for _ in 0..1_000 {
            self.apply_all();
            self.h.slices();
            self.requeue(&self.units());
            if self.log.is_empty() {
                return;
            }
        }
        panic!("put back over and over: {:?}", self.h.s.held_keys());
    }

    /// What each key got is what was made for it, once and in order. The
    /// entries of a unit that came here may arrive behind later ones of others:
    /// they have an order among themselves only.
    fn check(&self) {
        let mut all: Vec<u64> = self.arrived.values().flatten().copied().collect();
        all.sort_unstable();
        assert!(all.iter().copied().eq(0..self.made.len() as u64), "each once: {all:?}");
        for (key, got) in &self.arrived {
            let (moved, others): (Vec<u64>, Vec<u64>) = got.iter().partition(|n| self.made[**n as usize] == self.sources[2]);
            assert!(moved.is_sorted() && others.is_sorted(), "{key:?} got {got:?}");
        }
    }
}

#[test]
fn entries_of_a_key_arrive_in_order_whatever_lists_they_waited_in() {
    RECORDS_BACK.set(0);
    let mut bounced = 0;
    for seed in 1..=2_000 {
        let run = std::panic::catch_unwind(|| {
            let mut w = World::new(seed);
            (0..400).for_each(|_| w.step());
            w.settle();
            w.check();
            w.bounced
        });
        bounced += run.unwrap_or_else(|_| panic!("seed {seed}"));
    }
    REQUEUE_PART.set(4_096);
    assert!(bounced > 100_000 && RECORDS_BACK.get() > 10_000, "{bounced} bounced, {} records came back", RECORDS_BACK.get());
}
