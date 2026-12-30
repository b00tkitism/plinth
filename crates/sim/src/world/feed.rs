//! A reader of the applied-change feed (`CoreRequest::ReadFeed`), one per
//! run when `SimConfig::feed` is on, and its checkers.
//!
//! The reader follows every group from its start. It routes each group's
//! asks by its own leader guess (the hints `not_leader` gives), keeps one
//! ask in flight per group on its own connections, and draws its delays
//! and reply sizes from its own rng, so the workload's draws stay as they
//! are. It keeps one *document* per unit: the engine's view of the unit's
//! newest state (`SimEngine::feed_entry`), with the order value that says
//! which state is newer and the `(group, index)` of the record that wrote
//! it. A group restored as another is asked of that group with the same
//! position, and read on there past the restore point (`restored_as`).
//! Halfway through the run a second reader starts from every group's
//! start (`feed_over`): closed segments are read too, while the first
//! reader keeps its position so any lost record it saw is still rewound.
//!
//! A `rewound` answer means records the reader saw were lost (design
//! §3.3): the reader notes the lost range of indexes, lets any later
//! record overwrite a document written from inside it whatever its order,
//! and at the end reloads every document still written from a lost range
//! from the unit's final read.
//!
//! Checkers, never excused by an allowed loss:
//! - **feed exact**: once every reader has reached every group's end
//!   after the final reads and the last record, and records have been
//!   quiet for a while, each document equals the unit's final
//!   read, and a unit with no document was never changed;
//! - **no record without commit**: a record read is at or below the commit
//!   the group's leaders reported, and at the end its `(index, term)` is
//!   in the group's log, or in a range a rewind reported lost;
//! - a group that syncs on commit with 3 voters is never rewound.

use std::collections::BTreeMap;

use plinth_core::feed::{FeedChunk, FeedFrom, FeedMark, FeedPos, FeedRewound, FEED_CHECKPOINTS_MAX};
use plinth_core::io::{ConnId, Input, Listener};
use plinth_core::limits::CLIENT_FRAME_MAX;
use plinth_core::request::CoreRequest;
use plinth_core::{GroupId, Key, LogIndex, NodeId};
use plinth_wire::{frame_into, ClientFrame, FeedAnswer, FrameReader};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;

use crate::history::Violation;
use super::{End, Event, Retry, SimEngine, SimMachine, World};

const MS: u64 = 1_000_000;
/// An ask with no answer this long is asked again elsewhere.
const ASK_TIMEOUT: u64 = 2_000 * MS;
/// Once the final reads are done: require both an end from each group
/// and no records for this long (a few slice intervals)...
const QUIET_MS: u64 = 3_000;
/// ...and gives up (a violation) after this long.
const DRAIN_MAX_MS: u64 = 120_000;

/// One group as the reader follows it.
struct Follow {
    from: FeedFrom,
    /// The node the reader thinks leads the group.
    leader: Option<usize>,
    /// The ask in flight: its connection and frame id.
    asking: Option<(u64, u64)>,
    /// Asks sent, to tell a late timeout from the current ask's.
    asks: u64,
    /// When the current ask began, only if the final reads had finished.
    drain_ask: Option<u64>,
    /// Start of the last ask that confirmed the end at this position.
    end_checked: Option<u64>,
}

/// A unit's newest state as the feed told it.
struct Doc<F> {
    order: u64,
    state: F,
    /// The record that wrote it.
    src: (GroupId, LogIndex),
    /// The group's rewind epoch when the record was read.
    epoch: u64,
}

/// A record the reader took: its group, mark, and rewind epoch when read,
/// for the end check.
type Seen = (GroupId, FeedMark, u64);

/// The reader of one run.
pub(crate) struct FeedReader<F> {
    rng: ChaCha8Rng,
    groups: BTreeMap<GroupId, Follow>,
    conns: BTreeMap<(usize, GroupId), u64>,
    frames: BTreeMap<u64, FrameReader>,
    docs: BTreeMap<Key, Doc<F>>,
    /// Per-group rewind epoch: incremented on each rewind so post-rewind
    /// records at reused log indexes are never matched by earlier lost ranges.
    rewind_epochs: BTreeMap<GroupId, u64>,
    /// Ranges of indexes `(after, through]` a rewind at `epoch` said were lost.
    lost: BTreeMap<GroupId, Vec<(LogIndex, LogIndex, u64)>>,
    seen: Vec<Seen>,
    /// When the reader last took a record.
    last_record: u64,
    /// Rewinds answered.
    pub rewinds: u64,
    /// Documents reloaded from the final reads after a rewind.
    pub reloaded: u64,
    /// Records read.
    pub records: u64,
    pub(crate) violations: Vec<Violation>,
    /// Scripts only: every ask's reply size (else drawn per ask).
    pub(crate) max_bytes: Option<u32>,
    /// Scripts only: asks each listed group may still send; a group not
    /// listed asks freely (`World::feed_resume` sends a held one).
    pub(crate) asks_left: BTreeMap<GroupId, u64>,
}

impl<F> FeedReader<F> {
    /// Reader `index` of the run of `seed`, following `groups` (each
    /// reader draws from its own rng; reader 0's is the one reader's of a
    /// run without the relay).
    pub(crate) fn new(seed: u64, index: u64, groups: impl Iterator<Item = GroupId>) -> Self {
        let follow = |g| Follow {
            from: FeedFrom { pos: FeedPos::start(g), checkpoints: Vec::new() },
            leader: None,
            asking: None,
            asks: 0,
            drain_ask: None,
            end_checked: None,
        };
        FeedReader {
            rng: ChaCha8Rng::seed_from_u64(seed ^ 0xfeed_feed_feed_feed ^ index.wrapping_mul(0x9e37_79b9_7f4a_7c15)),
            groups: groups.map(|g| (g, follow(g))).collect(),
            conns: BTreeMap::new(),
            frames: BTreeMap::new(),
            docs: BTreeMap::new(),
            rewind_epochs: BTreeMap::new(),
            lost: BTreeMap::new(),
            seen: Vec::new(),
            last_record: 0,
            rewinds: 0,
            reloaded: 0,
            records: 0,
            violations: Vec::new(),
            max_bytes: None,
            asks_left: BTreeMap::new(),
        }
    }

    /// The last record read of `group` (index 0 before any).
    #[cfg(test)]
    pub(crate) fn last(&self, group: GroupId) -> Option<FeedMark> {
        self.groups.get(&group).map(|f| f.from.pos.last)
    }

    /// Records read so far, of every group.
    #[cfg(test)]
    pub(crate) fn records_read(&self) -> u64 {
        self.records
    }

    /// The ranges a rewind reported lost in `group`.
    #[cfg(test)]
    pub(crate) fn lost_ranges(&self, group: GroupId) -> Vec<(LogIndex, LogIndex)> {
        self.lost.get(&group).map_or_else(Vec::new, |r| r.iter().map(|&(a, b, _)| (a, b)).collect())
    }

    /// Where the reader reads followed group `group` on, with its
    /// checkpoints.
    #[cfg(test)]
    pub(crate) fn position(&self, group: GroupId) -> Option<&FeedFrom> {
        self.groups.get(&group).map(|f| &f.from)
    }

    /// The record that wrote `key`'s document: its group and index.
    #[cfg(test)]
    pub(crate) fn doc_src(&self, key: Key) -> Option<(GroupId, LogIndex)> {
        self.docs.get(&key).map(|d| d.src)
    }

    /// The ask in flight for `group`: its connection and frame id.
    pub(crate) fn groups_asking(&self, group: GroupId) -> Option<(u64, u64)> {
        self.groups.get(&group).and_then(|f| f.asking)
    }

    /// Current rewind epoch of `group`.
    fn rewind_epoch(&self, group: GroupId) -> u64 {
        self.rewind_epochs.get(&group).copied().unwrap_or(0)
    }

    /// True if `(group, index)` read at `epoch` lies in a range a rewind at or
    /// after `epoch` reported lost.
    fn in_lost(&self, group: GroupId, index: LogIndex, epoch: u64) -> bool {
        self.lost.get(&group).is_some_and(|r| r.iter().any(|&(after, through, at)| epoch <= at && index > after && index <= through))
    }

    /// Take one entry's state: it replaces the document if it is newer, or
    /// if the document came from a lost range.
    fn take(&mut self, key: Key, order: u64, state: F, src: (GroupId, LogIndex), epoch: u64) {
        let stale = |d: &Doc<F>, lost: bool| order > d.order || lost;
        let lost = self.docs.get(&key).is_some_and(|d| self.in_lost(d.src.0, d.src.1, d.epoch));
        match self.docs.get(&key) {
            Some(d) if !stale(d, lost) => {}
            _ => {
                self.docs.insert(key, Doc { order, state, src, epoch });
            }
        }
    }
}

/// One ask's frame on the wire.
type Frame<E> = ClientFrame<<E as SimEngine>::Request, <E as SimEngine>::Reply, ()>;

impl<M: SimMachine, E: SimEngine> World<M, E> {
    /// Start the reader, if the run has one and the engine serves the feed.
    pub(crate) fn feed_start(&mut self) {
        if !self.cfg.feed || E::core_request(CoreRequest::ReadFeed { from: Vec::new(), wait_ms: 0, max_bytes: 0 }).is_none() {
            return;
        }
        let groups: Vec<GroupId> = self.groups.keys().copied().collect();
        let readers = if self.cfg.relay { super::relay::READERS } else { 1 };
        self.feeds = (0..readers).map(|i| FeedReader::new(self.cfg.seed, i as u64, groups.iter().copied())).collect();
        if self.cfg.relay {
            self.relay_start();
        }
        for reader in 0..readers {
            // Through the relay, the last reader starts halfway through the
            // run, from every group's start: old positions, from S3.
            let late = if self.cfg.relay && reader == readers - 1 { self.cfg.duration_ms / 2 } else { 0 };
            for &g in &groups {
                self.schedule_in((2_000 + late) * MS, Event::FeedAsk { reader, group: g, ask: 0 });
            }
        }
    }

    /// Halfway through a run without the relay, start a second independent
    /// reader from every group's start: closed segments are read too, while
    /// reader 0 keeps its position so any lost record it saw is still rewound.
    pub(crate) fn feed_over(&mut self) {
        if self.feed_drain_since.is_some() {
            return;
        }
        let Some(groups) = self.feeds.first().map(|r| r.groups.keys().copied().collect::<Vec<_>>()) else { return };
        let reader = self.feeds.len();
        self.feeds.push(FeedReader::new(self.cfg.seed, reader as u64, groups.iter().copied()));
        for g in groups {
            self.schedule_in(0, Event::FeedAsk { reader, group: g, ask: 0 });
        }
    }

    /// Reader `reader` asks for group `g`'s next records (`ask`: the asks
    /// sent so far, so a stale timer does nothing). The asks of a group
    /// restored elsewhere go to the group it was restored as, with the
    /// same position. Through the relay (`SimConfig::relay`), every ask
    /// goes to it, on the reader's own connection for the group.
    pub(crate) fn feed_ask(&mut self, reader: usize, g: GroupId, ask: u64) {
        let voters = self.groups.get(&self.restored_as(g)).cloned().unwrap_or_default();
        let Some(r) = self.feeds.get_mut(reader) else { return };
        let Some(f) = r.groups.get_mut(&g) else { return };
        if f.asks != ask || voters.is_empty() {
            return;
        }
        if let Some(left) = r.asks_left.get_mut(&g) {
            if *left == 0 {
                return;
            }
            *left -= 1;
        }
        let Some(f) = r.groups.get_mut(&g) else { return };
        f.asks += 1;
        f.drain_ask = self.feed_drain_since.map(|_| self.now);
        let next = f.asks;
        let relay = self.cfg.relay;
        let node = match f.leader {
            _ if relay => 0,
            Some(n) if voters.contains(&n) => n,
            _ => voters[r.rng.gen_range(0..voters.len())],
        };
        let drawn = [4 << 10, 64 << 10, 1 << 20][r.rng.gen_range(0..3)];
        let max_bytes = r.max_bytes.unwrap_or(drawn);
        let wait_ms = [0, 300][r.rng.gen_range(0..2)];
        let from = vec![r.groups[&g].from.clone()];
        if relay {
            let conn = super::relay::consumer_conn(reader, g);
            if let Some(f) = self.feeds.get_mut(reader).and_then(|r| r.groups.get_mut(&g)) {
                f.asking = Some((conn, next));
            }
            self.schedule_in(ASK_TIMEOUT + u64::from(wait_ms) * MS, Event::FeedTimeout { reader, group: g, ask: next });
            return self.relay_ask(conn, next, from, wait_ms, max_bytes);
        }
        if !self.node_up(node) {
            if let Some(f) = self.feeds.get_mut(reader).and_then(|r| r.groups.get_mut(&g)) {
                f.leader = None;
            }
            self.schedule_in(50 * MS, Event::FeedAsk { reader, group: g, ask: next });
            return;
        }
        let Some(request) = E::core_request(CoreRequest::ReadFeed { from, wait_ms, max_bytes }) else { return };
        let conn = self.feed_conn(reader, node, g);
        let mut bytes = Vec::new();
        frame_into(&plinth_wire::to_bytes(&Frame::<E>::Request { id: next, request }), &mut bytes);
        if let Some(f) = self.feeds.get_mut(reader).and_then(|r| r.groups.get_mut(&g)) {
            f.asking = Some((conn, next));
        }
        self.send(conn, bytes);
        self.schedule_in(ASK_TIMEOUT + u64::from(wait_ms) * MS, Event::FeedTimeout { reader, group: g, ask: next });
    }

    /// Reader `reader`'s connection to `node` for group `g`, opened if needed
    /// (one per group: the engine keeps one ask per connection).
    fn feed_conn(&mut self, reader: usize, node: usize, g: GroupId) -> u64 {
        if let Some(conn) = self.feeds.get(reader).and_then(|r| r.conns.get(&(node, g))) {
            if self.links.get(conn).is_some_and(|l| l.open) {
                return *conn;
            }
        }
        let (mine, theirs) = self.new_link(End::Feed(reader, g), End::Node(node));
        let at = self.now + self.net_delay(node);
        self.input_at(node, at, Input::Accepted { conn: ConnId(theirs), listener: Listener::Client });
        self.set_next_at(mine, at);
        self.set_next_at(theirs, at);
        if let Some(r) = self.feeds.get_mut(reader) {
            r.conns.insert((node, g), mine);
            r.frames.insert(mine, FrameReader::new(CLIENT_FRAME_MAX));
        }
        mine
    }

    /// Scripts only: send group `g`'s ask that `asks_left` held back.
    #[cfg(test)]
    pub(crate) fn feed_resume(&mut self, reader: usize, g: GroupId) {
        let Some(ask) = self.feeds.get(reader).and_then(|r| r.groups.get(&g)).map(|f| f.asks) else { return };
        self.schedule_in(MS, Event::FeedAsk { reader, group: g, ask });
    }

    /// An ask got no answer in time: the guess of its leader goes.
    pub(crate) fn feed_timeout(&mut self, reader: usize, g: GroupId, ask: u64) {
        let Some(f) = self.feeds.get_mut(reader).and_then(|r| r.groups.get_mut(&g)) else { return };
        if f.asks != ask {
            return;
        }
        f.leader = None;
        f.asking = None;
        self.feed_ask(reader, g, ask);
    }

    /// Bytes (or a close) on reader `reader`'s connection of group `g` (a run
    /// without the relay).
    pub(crate) fn feed_net(&mut self, reader: usize, g: GroupId, conn: u64, data: Option<Vec<u8>>) {
        let Some(r) = self.feeds.get_mut(reader) else { return };
        let node = r.conns.iter().find(|(_, c)| **c == conn).map(|((n, _), _)| *n);
        let Some(data) = data else {
            r.conns.retain(|_, c| *c != conn);
            r.frames.remove(&conn);
            if let Some(f) = r.groups.get_mut(&g).filter(|f| f.asking.is_some_and(|(c, _)| c == conn)) {
                f.asking = None;
                let ask = f.asks;
                self.schedule_in(20 * MS, Event::FeedAsk { reader, group: g, ask });
            }
            return;
        };
        let mut replies = Vec::new();
        if let Some(frames) = r.frames.get_mut(&conn) {
            frames.push(&data);
            while let Ok(Some(p)) = frames.next_payload() {
                match plinth_wire::from_bytes::<Frame<E>>(p) {
                    Ok(ClientFrame::Reply { id, reply }) => replies.push((id, reply)),
                    Ok(ClientFrame::ReplyBatch { items }) => replies.extend(items),
                    other => {
                        let what = format!("feed reader: bad frame from the engine: {:?}", other.err());
                        r.violations.push(Violation(what));
                        break;
                    }
                }
            }
        }
        for (id, reply) in replies {
            let current = self.feeds.get(reader).and_then(|r| r.groups.get(&g)).is_some_and(|f| f.asking == Some((conn, id)));
            if current {
                self.feed_reply(reader, g, node, E::feed_answer(reply));
            }
        }
    }

    /// The answer to group `g`'s ask in flight, from `node`. The ask holds
    /// `g`'s one position, so every part of the answer is `g`'s, whatever
    /// group the position names (the group `g` was restored as, once the
    /// reader went on there).
    pub(crate) fn feed_reply(&mut self, reader: usize, g: GroupId, node: Option<usize>, reply: Result<FeedAnswer, Retry>) {
        let delay = match reply {
            Ok((chunks, not_leader, rewound)) => {
                for (_, hint) in not_leader {
                    self.feed_redirect(reader, g, node, hint);
                }
                for w in rewound {
                    self.feed_rewound(reader, g, w);
                }
                let mut news = false;
                for c in chunks {
                    news |= self.feed_chunk(reader, g, c);
                }
                if news { 0 } else { 100 * MS }
            }
            Err(Retry::NotLeader { hint }) => {
                self.feed_redirect(reader, g, node, hint);
                20 * MS
            }
            Err(Retry::After(ms)) => ms * MS,
            Err(Retry::No) => {
                if let Some(r) = self.feeds.get_mut(reader) {
                    r.violations.push(Violation(format!("feed reader: group {} refused for good", g.0)));
                }
                return;
            }
        };
        let Some(r) = self.feeds.get_mut(reader) else { return };
        let Some(f) = r.groups.get_mut(&g) else { return };
        f.asking = None;
        let ask = f.asks;
        let think = r.rng.gen_range(0..50) * MS;
        self.schedule_in(delay + think, Event::FeedAsk { reader, group: g, ask });
    }

    fn feed_redirect(&mut self, reader: usize, g: GroupId, node: Option<usize>, hint: Option<NodeId>) {
        let hinted = self.hinted_node(hint, node);
        let Some(f) = self.feeds.get_mut(reader).and_then(|r| r.groups.get_mut(&g)) else { return };
        f.leader = hinted;
    }

    /// A rewind of followed group `g`: the indexes of the group its
    /// position names after the point it goes back to, up to the last one
    /// read, were lost.
    fn feed_rewound(&mut self, reader: usize, g: GroupId, w: FeedRewound) {
        // A rescue may lose what the last copy had not got.
        let three_voters = self.cfg.voters.get() == 3 || self.groups.get(&w.group).is_some_and(|v| v.len() >= 3);
        let three_synced = self.sync_on_commit && three_voters && !self.restored.contains_key(&w.group);
        let Some(r) = self.feeds.get_mut(reader) else { return };
        let epoch = r.rewind_epoch(w.group);
        let Some(f) = r.groups.get_mut(&g) else { return };
        let old = f.from.pos.last.index;
        r.lost.entry(w.group).or_default().push((w.to.last.index, old, epoch));
        r.rewind_epochs.insert(w.group, epoch + 1);
        f.end_checked = None;
        f.from.pos = w.to;
        f.from.checkpoints.retain(|c| c.last.index <= w.to.last.index);
        r.rewinds += 1;
        if three_synced {
            r.violations.push(Violation(format!("feed: group {} of 3 voters syncing on commit rewound to {:?}", w.group.0, w.to)));
        }
    }

    /// Take a chunk of followed group `g`; true if it had records.
    fn feed_chunk(&mut self, reader: usize, g: GroupId, c: FeedChunk) -> bool {
        let commit = self.committed_index(c.group);
        let now = self.now;
        let Some(r) = self.feeds.get_mut(reader) else { return false };
        let epoch = r.rewind_epoch(c.group);
        let news = !c.records.is_empty();
        for bytes in c.records.iter() {
            let Ok(rec) = plinth_wire::FeedRecordRef::parse(bytes) else {
                r.violations.push(Violation(format!("feed: group {} sent a record that does not decode", c.group.0)));
                break;
            };
            r.records += 1;
            if commit.is_some_and(|k| rec.mark.index.0 > k) {
                r.violations.push(Violation(format!("feed: group {} record at {:?} past the commit {commit:?} its leaders reported", c.group.0, rec.mark)));
            }
            r.seen.push((c.group, rec.mark, epoch));
            for item in rec.items() {
                let attached: Vec<&[u8]> = item.attached().collect();
                match E::feed_entry(item.bytes, &attached) {
                    Some((key, order, state)) => r.take(key, order, state, (c.group, rec.mark.index), epoch),
                    None => r.violations.push(Violation(format!("feed: group {} record at {:?} holds an entry the engine cannot read", c.group.0, rec.mark))),
                }
            }
            if let Some(f) = r.groups.get_mut(&g) {
                if rec.closing {
                    if f.from.checkpoints.len() == FEED_CHECKPOINTS_MAX {
                        f.from.checkpoints.remove(0);
                    }
                    f.from.checkpoints.push(rec.after);
                }
            }
            r.last_record = now;
        }
        if let Some(f) = r.groups.get_mut(&g) {
            f.end_checked = if c.at_end { f.drain_ask } else { None };
            f.from.pos = c.next;
        }
        news
    }

    /// What the readers did and found (`crate::run`): their counts summed.
    pub(crate) fn feed_result(&mut self) -> (crate::FeedStats, Vec<Violation>) {
        let mut stats = crate::FeedStats::default();
        let mut violations = Vec::new();
        for r in std::mem::take(&mut self.feeds) {
            stats = crate::FeedStats { on: true, records: stats.records + r.records, rewinds: stats.rewinds + r.rewinds, reloaded: stats.reloaded + r.reloaded };
            violations.extend(r.violations);
        }
        violations.extend(self.relay_result());
        (stats, violations)
    }

    /// The final reads are done: read on until the feed is quiet for every
    /// reader, then end the run.
    pub(crate) fn feed_drain(&mut self) {
        let now = self.now;
        if self.feeds.is_empty() {
            self.finished = true;
            return;
        }
        let since = *self.feed_drain_since.get_or_insert(now);
        let last = self.feeds.iter().map(|r| r.last_record).max().unwrap_or(0);
        // An unanswered read can outlast the quiet interval. Require an
        // actual end from each group, on an ask made after the final reads
        // and no earlier than the last record any reader took.
        let after = last.max(since);
        let quiet = now.saturating_sub(after) >= QUIET_MS * MS;
        let caught_up = quiet && self.feeds.iter().all(|r| r.groups.values().all(|f| f.end_checked.is_some_and(|t| t >= after)));
        if caught_up || now - since >= DRAIN_MAX_MS * MS {
            if !caught_up {
                self.feeds[0].violations.push(Violation(format!("feed: still draining {DRAIN_MAX_MS} ms after the final reads")));
            }
            for reader in 0..self.feeds.len() {
                self.feed_check(reader);
            }
            self.finished = true;
        } else {
            self.schedule_in(500 * MS, Event::FeedDrain);
        }
    }

    /// The end checks: "feed exact" against the final reads, and every
    /// record read in its group's log or in a lost range.
    fn feed_check(&mut self, reader: usize) {
        let lines: Vec<String> = self.feeds.get(reader).iter().flat_map(|r| r.groups.iter()).map(|(g, f)| format!("feed reader {reader}: group {} at {:?}, {} asks, leader {:?}, asking {:?}", g.0, f.from.pos, f.asks, f.leader, f.asking)).collect();
        for line in lines {
            self.note(line);
        }
        let terms: Vec<Option<u64>> = {
            let Some(r) = self.feeds.get(reader) else { return };
            r.seen.iter().map(|(g, m, _)| self.final_term(*g, m.index.0)).collect()
        };
        let finals = &self.history.finals;
        let Some(r) = self.feeds.get_mut(reader) else { return };
        let mut found = Vec::new();
        for ((g, mark, epoch), term) in r.seen.iter().zip(terms) {
            if term.is_some_and(|t| t != mark.term) && !r.in_lost(*g, mark.index, *epoch) {
                found.push(format!("feed: group {} record at {mark:?} is not in its log (term {term:?} there) and no rewind said so", g.0));
            }
        }
        let mut reloaded = 0;
        for (key, fin) in finals {
            match r.docs.get(key) {
                Some(d) if r.in_lost(d.src.0, d.src.1, d.epoch) => reloaded += 1,
                // A key that had just moved to a group which was then rescued
                // from a copy without it is gone, all of it (an allowed loss).
                Some(_) if self.history.lossy_rescue && E::feed_untouched(fin) => {}
                Some(d) if !E::feed_matches(&d.state, fin) => found.push(format!("feed exact: {key:?}: the feed's newest state (order {}, record {:?}) is not its final read", d.order, d.src)),
                Some(_) => {}
                None if !E::feed_untouched(fin) => found.push(format!("feed exact: {key:?}: changed but never in the feed")),
                None => {}
            }
        }
        for key in r.docs.keys().filter(|k| !finals.contains_key(k) && !self.history.lost(**k)) {
            found.push(format!("feed exact: {key:?} is in the feed but has no final read"));
        }
        r.reloaded = reloaded;
        r.violations.extend(found.into_iter().map(Violation));
    }

    /// The term of group `g`'s entry at `index` in its leader's log, if
    /// a running leader still holds it (a follower may hold entries of a
    /// lost term it has not replaced yet). An index past the leader's
    /// `last_index` is `Some(0)` (never in the log, distinct from `None`
    /// for trimmed entries below `first_index`).
    fn final_term(&self, g: GroupId, index: u64) -> Option<u64> {
        let voters = self.groups.get(&g)?;
        let (m, v) = voters
            .iter()
            .filter_map(|n| {
                let m = self.nodes[*n].machine.as_ref()?;
                let (_, v) = m.debug_raft().into_iter().find(|(x, v)| *x == g && v.leader)?;
                Some((m, v))
            })
            .max_by_key(|(_, v)| v.term)?;
        if v.last_index < index { Some(0) } else { m.debug_term(g, index) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kv::KvSim;
    use crate::world::{RaftView, SimConfig};
    use plinth_core::io::{Machine, Output};
    use plinth_core::{LogTime, Mono, VShardId};

    const G: GroupId = GroupId((1 << GroupId::DC_SHIFT) | 1);

    struct Shown {
        view: RaftView,
        log: BTreeMap<u64, u64>,
    }

    impl Machine for Shown {
        fn handle(&mut self, _: Mono, _: u64, _: Input, _: &mut Vec<Output>) {}
        fn should_exit(&self) -> bool {
            false
        }
    }

    impl SimMachine for Shown {
        fn debug_active(&self) -> Vec<(GroupId, VShardId)> {
            Vec::new()
        }
        fn debug_raft(&self) -> Vec<(GroupId, RaftView)> {
            vec![(G, self.view)]
        }
        fn debug_term(&self, _: GroupId, index: u64) -> Option<u64> {
            self.log.get(&index).copied()
        }
    }

    fn leader(term: u64, last_index: u64, first_index: u64) -> Shown {
        let view = RaftView { leader: true, term, commit: last_index, last_index, unguarded: 0, voter: true, guarded: false, time: LogTime(0) };
        Shown { view, log: (first_index..=last_index).map(|i| (i, term)).collect() }
    }

    fn draining_world() -> World<Shown, KvSim> {
        // Keep the asks in flight so the test can supply their replies.
        let cfg = SimConfig { feed: true, relay: true, ..SimConfig::default() };
        let mut w = World::new(cfg, Box::new(|_, _| leader(1, 0, 1)));
        for i in 0..2 {
            w.feeds.push(FeedReader::new(1, i, w.groups.keys().copied()));
        }
        w
    }

    fn answer(w: &mut World<Shown, KvSim>, reader: usize, g: GroupId, at_end: bool) {
        let c = FeedChunk { group: g, records: plinth_core::feed::FeedRecords::new(), next: FeedPos::start(g), at_end };
        w.feed_reply(reader, g, None, Ok((vec![c], vec![], vec![])));
    }

    #[test]
    fn feed_drain_needs_a_fresh_end_from_every_reader_and_group() {
        let mut w = draining_world();
        w.feed_ask(1, G, 0);
        w.feed_drain();
        for r in 0..2 {
            for g in w.groups.keys().copied().collect::<Vec<_>>() {
                if r == 1 && g == G {
                    continue;
                }
                w.feed_ask(r, g, 0);
                answer(&mut w, r, g, true);
            }
        }
        w.now = QUIET_MS * MS;
        // A late answer from before the final reads cannot cover them.
        answer(&mut w, 1, G, true);
        w.feed_drain();
        assert!(!w.finished, "accepted an old answer");
        w.feed_ask(1, G, 1);
        answer(&mut w, 1, G, false);
        w.feed_drain();
        assert!(!w.finished, "accepted an empty chunk short of the end");
        w.feed_ask(1, G, 2);
        answer(&mut w, 1, G, true);
        w.feed_drain();
        assert!(w.finished);
        assert!(w.feed_result().1.is_empty());
    }

    #[test]
    fn feed_drain_requires_a_new_end_after_a_rewind() {
        let mut w = draining_world();
        w.feed_drain();
        for r in 0..2 {
            for g in w.groups.keys().copied().collect::<Vec<_>>() {
                w.feed_ask(r, g, 0);
                answer(&mut w, r, g, true);
            }
        }
        w.feed_rewound(0, G, FeedRewound { group: G, to: FeedPos::start(G) });
        w.now = QUIET_MS * MS;
        w.feed_drain();
        assert!(!w.finished, "accepted an end before a rewind");
        w.feed_ask(0, G, 1);
        answer(&mut w, 0, G, true);
        w.feed_drain();
        assert!(w.finished);
    }

    #[test]
    fn feed_drain_fails_a_silent_reader_at_the_deadline_and_checks_the_data() {
        let mut w = draining_world();
        w.history.finals.insert(plinth_kvtest::key(11), crate::kv::KvFinal { version: 1, value: 1, balance: 0 });
        w.feed_drain();
        w.now = DRAIN_MAX_MS * MS;
        w.feed_drain();
        assert!(w.finished);
        let (_, issues) = w.feed_result();
        assert!(issues.iter().any(|v| v.0.contains("120000 ms")), "{issues:?}");
        assert_eq!(issues.iter().filter(|v| v.0.contains("changed but never in the feed")).count(), 2);
    }

    /// A feed record seen past the final leader's `last_index` is no longer in
    /// the log (truncated tail): without a rewind reporting it lost,
    /// `feed_check` must flag it. Trimmed entries (`index <= last_index` with
    /// `debug_term == None`) stay valid.
    #[test]
    fn feed_check_catches_unrewound_record_past_leader_last_index() {
        let mut w = World::<Shown, KvSim>::new(SimConfig::default(), Box::new(|_, _| leader(1, 0, 1)));
        let voters = w.groups[&G].clone();
        // Leader has trimmed entries 1..50 and ends at last_index = 96.
        w.nodes[voters[0]].machine = Some(leader(2, 96, 50));
        let mut reader = FeedReader::new(1, 0, std::iter::once(G));
        // Index 10 is trimmed (<= 96, debug_term == None): valid.
        reader.seen.push((G, FeedMark { index: LogIndex(10), term: 1 }, 0));
        // Index 100 is past last_index (96): lost tail, never rewound.
        reader.seen.push((G, FeedMark { index: LogIndex(100), term: 2 }, 0));
        w.feeds.push(reader);
        w.feed_check(0);
        let violations = &w.feeds[0].violations;
        assert_eq!(violations.len(), 1, "{violations:?}");
        assert!(violations[0].0.contains("100"), "{violations:?}");
        // Once a rewind reports (90, 100] lost, the same record is accepted.
        w.feeds[0].violations.clear();
        w.feeds[0].lost.insert(G, vec![(LogIndex(90), LogIndex(100), 0)]);
        w.feed_check(0);
        assert!(w.feeds[0].violations.is_empty(), "{:?}", w.feeds[0].violations);
    }

    /// A rewind's lost range `(after, through]` applies only to records read
    /// before that rewind, not to post-rewind records at reused log indexes:
    /// 1. A stale older record from another group must not overwrite a valid
    ///    post-rewind document at a reused index (no false `feed exact`).
    /// 2. A corrupt post-rewind document at a reused index must be flagged by
    ///    `feed_check`, not silently skipped as `reloaded`.
    /// 3. A post-rewind record at a reused index later lost without another
    ///    rewind must be flagged by `feed_check`.
    /// 4. A genuinely pre-rewind record in `(after, through]` — including one
    ///    read before an earlier rewind and covered by a deeper later rewind —
    ///    remains excused/reloaded.
    #[test]
    fn feed_lost_range_does_not_apply_to_post_rewind_reused_indexes() {
        use crate::kv::KvFinal;
        use plinth_core::feed::{FeedItem, FeedRecord};
        use plinth_kvtest::KvState;
        use plinth_state::codec::put_record;
        use plinth_state::warm::SegRecord;

        const G2: GroupId = GroupId((1 << GroupId::DC_SHIFT) | 2);
        let kv_item = |key: Key, version: u64, value: u64, changes: u64| -> FeedItem {
            let s = KvState { key, version, value, balance: 0, changes };
            let mut payload = Vec::new();
            s.encode(&mut payload);
            let mut rec = Vec::new();
            put_record(&mut rec, &payload);
            FeedItem { bytes: s.entry_bytes().to_vec(), attached: vec![rec] }
        };
        let chunk = |group: GroupId, index: u64, term: u64, items: Vec<FeedItem>| -> FeedChunk {
            let mark = FeedMark { index: LogIndex(index), term };
            let after = FeedPos { group, seg: LogIndex(1), offset: index, last: mark };
            let rec = FeedRecord { mark, closing: false, after, items };
            FeedChunk { group, records: plinth_wire::feed_records(&[rec]), next: after, at_end: true }
        };

        let mut w = World::<Shown, KvSim>::new(
            SimConfig { sync_on_commit: Some(false), ..SimConfig::default() },
            Box::new(|_, _| leader(1, 0, 1)),
        );
        let voters = w.groups[&G].clone();
        let mut log: BTreeMap<u64, u64> = (1..=30).map(|i| (i, 1)).chain((31..=50).map(|i| (i, 3))).collect();
        // Post-rewind index 37 (term 3) was later overwritten in term 4 with no second rewind.
        log.insert(37, 4);
        w.nodes[voters[0]].machine = Some(Shown { view: leader(4, 50, 1).view, log });
        w.feeds.push(FeedReader::new(1, 0, [G, G2].into_iter()));

        let k0 = plinth_kvtest::key(10);
        let k1 = plinth_kvtest::key(11);
        let k2 = plinth_kvtest::key(12);
        let k3 = plinth_kvtest::key(13);

        // Pre-rewind reads in term 2 up to index 50.
        w.feed_chunk(0, G, chunk(G, 40, 2, vec![kv_item(k0, 1, 10, 1)]));
        w.feed_chunk(0, G, chunk(G, 50, 2, vec![]));
        // Rewind to checkpoint 30: (30, 50] from before this rewind is lost.
        let to = FeedPos { group: G, seg: LogIndex(1), offset: 30, last: FeedMark { index: LogIndex(30), term: 1 } };
        w.feed_rewound(0, G, FeedRewound { group: G, to });

        // Post-rewind writes at reused indexes 35..=37 in term 3.
        w.feed_chunk(0, G, chunk(G, 35, 3, vec![kv_item(k1, 2, 200, 2)]));
        // Delayed stale pre-move record for k1 from G2 must NOT overwrite k1's post-rewind doc.
        w.feed_chunk(0, G2, chunk(G2, 10, 1, vec![kv_item(k1, 1, 100, 1)]));
        // Corrupt post-rewind doc for k2 at reused index 36.
        w.feed_chunk(0, G, chunk(G, 36, 3, vec![kv_item(k2, 2, 999, 2)]));
        // Post-rewind record for k3 at reused index 37 (later lost to term 4 without rewind).
        w.feed_chunk(0, G, chunk(G, 37, 3, vec![kv_item(k3, 1, 300, 1)]));

        w.history.finals.insert(k0, KvFinal { version: 0, value: 0, balance: 0 });
        w.history.finals.insert(k1, KvFinal { version: 2, value: 200, balance: 0 });
        w.history.finals.insert(k2, KvFinal { version: 2, value: 222, balance: 0 });
        w.history.finals.insert(k3, KvFinal { version: 1, value: 300, balance: 0 });
        w.feed_check(0);

        let r = &w.feeds[0];
        assert_eq!(r.reloaded, 1, "only pre-rewind k0 should be reloaded: {:?}", r.violations);
        assert_eq!(r.violations.len(), 2, "expected k2 feed exact + index 37 unrewound: {:?}", r.violations);
        assert!(!r.violations.iter().any(|v| v.0.contains(&format!("{k1:?}"))), "stale record must not break k1: {:?}", r.violations);
        assert!(r.violations.iter().any(|v| v.0.contains("feed exact") && v.0.contains(&format!("{k2:?}"))), "must catch corrupt post-rewind k2: {:?}", r.violations);
        assert!(r.violations.iter().any(|v| v.0.contains("37") && v.0.contains("no rewind said so")), "must catch unrewound post-rewind index 37: {:?}", r.violations);

        // Two consecutive rewinds: a record read before rewind #1 at index 20
        // is still covered when rewind #2 rewinds from 35 back to 10.
        let mut w2 = World::<Shown, KvSim>::new(
            SimConfig { sync_on_commit: Some(false), ..SimConfig::default() },
            Box::new(|_, _| leader(1, 0, 1)),
        );
        let voters2 = w2.groups[&G].clone();
        let log2: BTreeMap<u64, u64> = (1..=10).map(|i| (i, 1)).chain((11..=50).map(|i| (i, 4))).collect();
        w2.nodes[voters2[0]].machine = Some(Shown { view: leader(4, 50, 1).view, log: log2 });
        w2.feeds.push(FeedReader::new(1, 0, std::iter::once(G)));
        let k4 = plinth_kvtest::key(14);
        w2.feed_chunk(0, G, chunk(G, 20, 2, vec![kv_item(k4, 1, 40, 1)]));
        w2.feed_chunk(0, G, chunk(G, 50, 2, vec![]));
        let to30 = FeedPos { group: G, seg: LogIndex(1), offset: 30, last: FeedMark { index: LogIndex(30), term: 2 } };
        w2.feed_rewound(0, G, FeedRewound { group: G, to: to30 });
        w2.feed_chunk(0, G, chunk(G, 35, 3, vec![]));
        let to10 = FeedPos { group: G, seg: LogIndex(1), offset: 10, last: FeedMark { index: LogIndex(10), term: 1 } };
        w2.feed_rewound(0, G, FeedRewound { group: G, to: to10 });
        w2.history.finals.insert(k4, KvFinal { version: 0, value: 0, balance: 0 });
        w2.feed_check(0);
        assert_eq!(w2.feeds[0].reloaded, 1, "{:?}", w2.feeds[0].violations);
        assert!(w2.feeds[0].violations.is_empty(), "{:?}", w2.feeds[0].violations);
    }

    /// `Event::FeedOver` must not overwrite reader 0's cursor with
    /// `FeedPos::start(g)` while keeping pre-restart `seen`/`docs`: if a
    /// record reader 0 saw is lost before `FeedOver` and before reader 0
    /// receives `FeedRewound`, resetting `f.from` prevents the rewind and
    /// causes false-positive `feed_check` violations. Instead, `feed_over`
    /// spawns a second independent reader from `FeedPos::start(g)` while
    /// reader 0 keeps its cursor so its next ask is still rewound.
    #[test]
    fn feed_over_preserves_reader_cursor_for_unrewound_reads() {
        use crate::kv::KvFinal;
        use plinth_core::feed::{FeedItem, FeedRecord};
        use plinth_kvtest::KvState;
        use plinth_state::codec::put_record;
        use plinth_state::warm::SegRecord;

        let kv_item = |key: Key, version: u64, value: u64, changes: u64| -> FeedItem {
            let s = KvState { key, version, value, balance: 0, changes };
            let mut payload = Vec::new();
            s.encode(&mut payload);
            let mut rec = Vec::new();
            put_record(&mut rec, &payload);
            FeedItem { bytes: s.entry_bytes().to_vec(), attached: vec![rec] }
        };
        let chunk = |group: GroupId, index: u64, term: u64, items: Vec<FeedItem>| -> FeedChunk {
            let mark = FeedMark { index: LogIndex(index), term };
            let after = FeedPos { group, seg: LogIndex(1), offset: index, last: mark };
            let rec = FeedRecord { mark, closing: false, after, items };
            FeedChunk { group, records: plinth_wire::feed_records(&[rec]), next: after, at_end: true }
        };

        let mut w = World::<Shown, KvSim>::new(
            SimConfig { sync_on_commit: Some(false), feed: true, ..SimConfig::default() },
            Box::new(|_, _| leader(1, 0, 1)),
        );
        let voters = w.groups[&G].clone();
        let log: BTreeMap<u64, u64> = (1..=30).map(|i| (i, 1)).chain((31..=50).map(|i| (i, 3))).collect();
        for &v in &voters {
            w.nodes[v].machine = Some(Shown { view: leader(3, 50, 1).view, log: log.clone() });
        }
        w.feeds.push(FeedReader::new(1, 0, std::iter::once(G)));

        let k0 = plinth_kvtest::key(10);
        // Reader 0 reads index 40 (term 2) from a window that is then lost
        // (leader now has term 3 at 31..=50).
        w.feed_chunk(0, G, chunk(G, 40, 2, vec![kv_item(k0, 1, 10, 1)]));

        // Halfway through the run, `feed_over` fires before reader 0 has
        // polled the new leader and received `FeedRewound`.
        w.feed_over();
        w.feed_ask(0, G, 0);

        // Reader 0 must keep its cursor at (40, term 2) so the new leader
        // will still answer `FeedRewound`; a second reader starts at `start(G)`.
        let pos0 = w.feeds[0].position(G).expect("reader 0 follows G").pos;
        assert_eq!(pos0.last, FeedMark { index: LogIndex(40), term: 2 }, "feed_over clobbered reader 0's cursor");
        assert_eq!(w.feeds.len(), 2, "feed_over should start a second independent reader");
        assert_eq!(w.feeds[1].position(G).expect("reader 1 follows G").pos, FeedPos::start(G));

        // Reader 1 asks on its own connection without colliding with reader 0.
        w.feed_ask(1, G, 0);
        let c0 = w.feeds[0].groups_asking(G).map(|(c, _)| c);
        let c1 = w.feeds[1].groups_asking(G).map(|(c, _)| c);
        assert!(c0.is_some() && c1.is_some() && c0 != c1, "readers must use distinct connections: {c0:?} vs {c1:?}");

        // Simulate the leader answering reader 0's ask (from its preserved
        // cursor at index 40) with `FeedRewound` to checkpoint 30.
        let to = FeedPos { group: G, seg: LogIndex(1), offset: 30, last: FeedMark { index: LogIndex(30), term: 1 } };
        w.feed_rewound(0, G, FeedRewound { group: G, to });

        w.history.finals.insert(k0, KvFinal { version: 0, value: 0, balance: 0 });
        w.feed_check(0);
        w.feed_check(1);
        assert!(w.feeds[0].violations.is_empty(), "{:?}", w.feeds[0].violations);
        assert_eq!(w.feeds[0].reloaded, 1);
        assert!(w.feeds[1].violations.is_empty(), "{:?}", w.feeds[1].violations);
        assert_eq!(w.feeds[1].reloaded, 0);
    }

    /// Direct feed reader (`World::feed_net`) must accept `ClientFrame::ReplyBatch`
    /// frames from the engine (e.g. when a timed-out ask is replaced by a retry
    /// on the same connection in one turn) instead of flagging a bad-frame violation.
    #[test]
    fn feed_net_accepts_reply_batch_frames() {
        use plinth_core::feed::FeedRecord;
        use plinth_kvtest::KvReply;

        let mut w = World::<Shown, KvSim>::new(
            SimConfig { feed: true, ..SimConfig::default() },
            Box::new(|_, _| leader(1, 50, 1)),
        );
        let voter = w.groups[&G][0];
        w.groups.insert(G, vec![voter]);
        w.nodes[voter].machine = Some(leader(1, 50, 1));
        w.feeds.push(FeedReader::new(1, 0, std::iter::once(G)));

        // Ask 1 goes out on `conn`, times out, and ask 2 reuses the same `conn`.
        w.feed_ask(0, G, 0);
        let (conn, ask1) = w.feeds[0].groups_asking(G).expect("ask 1 in flight");
        w.feed_timeout(0, G, ask1);
        let (conn2, ask2) = w.feeds[0].groups_asking(G).expect("ask 2 in flight");
        assert_eq!(conn2, conn, "retry reuses open connection");
        assert_eq!(ask2, ask1 + 1);

        // Engine batches the replaced ask 1 reply and the synchronous ask 2 reply.
        let mark = FeedMark { index: LogIndex(10), term: 1 };
        let after = FeedPos { group: G, seg: LogIndex(1), offset: 10, last: mark };
        let rec = FeedRecord { mark, closing: false, after, items: vec![] };
        let chunk = FeedChunk { group: G, records: plinth_wire::feed_records(&[rec]), next: after, at_end: true };
        let batch: Frame<KvSim> = ClientFrame::ReplyBatch {
            items: vec![
                (ask1, KvReply::Feed { chunks: vec![], not_leader: vec![], rewound: vec![] }),
                (ask2, KvReply::Feed { chunks: vec![chunk], not_leader: vec![], rewound: vec![] }),
            ],
        };
        let mut bytes = Vec::new();
        frame_into(&plinth_wire::to_bytes(&batch), &mut bytes);
        w.feed_net(0, G, conn, Some(bytes));

        assert!(w.feeds[0].violations.is_empty(), "ReplyBatch must not be a violation: {:?}", w.feeds[0].violations);
        assert_eq!(w.feeds[0].records_read(), 1);
        assert_eq!(w.feeds[0].last(G), Some(mark));
    }

    /// Under `--copies --grows --sync on`, once a group has grown to 3 voters
    /// and is not restored, a spurious feed rewind must be flagged as a
    /// violation; a rescued group (`restored`) and a periodic-sync run stay
    /// excused.
    #[test]
    fn grows_synced_three_voter_group_flags_spurious_feed_rewind() {
        let mk_world = |sync| {
            let mut w = World::<Shown, KvSim>::new(
                SimConfig {
                    dcs: 1,
                    nodes: 4,
                    groups: 1,
                    sync_on_commit: Some(sync),
                    extra: crate::world::Extra { copies: true, grows: true, ..crate::world::Extra::default() },
                    ..SimConfig::default()
                },
                Box::new(|_, _| leader(1, 0, 1)),
            );
            w.set_group_voters(G, vec![0, 1, 2]);
            w.feeds.push(FeedReader::new(1, 0, std::iter::once(G)));
            w
        };
        let to = FeedPos { group: G, seg: LogIndex(1), offset: 10, last: FeedMark { index: LogIndex(10), term: 1 } };

        // Synced grown 3-voter group: spurious rewind is a violation.
        let mut synced = mk_world(true);
        synced.feed_rewound(0, G, FeedRewound { group: G, to });
        assert_eq!(synced.feeds[0].violations.len(), 1, "expected rewind violation on synced grown 3-voter group");

        // Rescued group: rewind is still excused.
        let mut rescued = mk_world(true);
        rescued.restored.insert(G, GroupId(G.0 + 1));
        rescued.feed_rewound(0, G, FeedRewound { group: G, to });
        assert!(rescued.feeds[0].violations.is_empty(), "{:?}", rescued.feeds[0].violations);

        // Periodic-sync grown 3-voter group: rewind is still excused.
        let mut periodic = mk_world(false);
        periodic.feed_rewound(0, G, FeedRewound { group: G, to });
        assert!(periodic.feeds[0].violations.is_empty(), "{:?}", periodic.feeds[0].violations);
    }

    /// `feed_chunk` must check records against a monotonic high-water commit
    /// mark across allowed losses and rescues:
    /// 1. While `World::committed` is cleared after an allowed loss (before
    ///    the new leader commits), an uncommitted record past the prior commit
    ///    must still be flagged (no blind spot).
    /// 2. Once the new leader commits at a lower index, a late/cached
    ///    legitimately committed pre-loss record must not trigger a false
    ///    positive, while an uncommitted record past the monotonic max still
    ///    triggers a violation.
    /// 3. After `note_rescue` removes the old group from `World::committed`,
    ///    historical records for that group remain checked against its
    ///    monotonic max commit.
    #[test]
    fn feed_chunk_uses_monotonic_max_committed_across_allowed_loss() {
        use plinth_core::feed::FeedRecord;

        let chunk = |group: GroupId, index: u64, term: u64| -> FeedChunk {
            let mark = FeedMark { index: LogIndex(index), term };
            let after = FeedPos { group, seg: LogIndex(1), offset: index, last: mark };
            let rec = FeedRecord { mark, closing: false, after, items: vec![] };
            FeedChunk { group, records: plinth_wire::feed_records(&[rec]), next: after, at_end: true }
        };

        let mut w = World::<Shown, KvSim>::new(
            SimConfig { sync_on_commit: Some(false), feed: true, ..SimConfig::default() },
            Box::new(|_, _| leader(1, 0, 1)),
        );
        let voters = w.groups[&G].clone();
        let (n0, n1) = (voters[0], voters[1]);
        w.feeds.push(FeedReader::new(1, 0, std::iter::once(G)));

        // Term-1 leader commits entry 50.
        w.nodes[n0].machine = Some(leader(1, 50, 1));
        w.check_leader_completeness(n0);

        // Allowed double power loss: term-2 leader is elected at index 40,
        // lacking entry 50, clearing `World::committed[G]`.
        w.nodes[n0].machine = None;
        w.nodes[n1].machine = Some(leader(2, 40, 1));
        w.check_leader_completeness(n1);
        assert!(!w.committed.contains_key(&G));

        // No blind spot while `committed[G]` is `None`: uncommitted index 51 is caught.
        w.feed_chunk(0, G, chunk(G, 51, 1));
        assert_eq!(w.feeds[0].violations.len(), 1, "uncommitted record past 50 must be caught while committed is None");
        w.feeds[0].violations.clear();

        // Term-2 leader commits its no-op at index 41 (lowering `committed[G]` to 41).
        w.nodes[n1].machine = Some(leader(2, 41, 1));
        w.check_leader_completeness(n1);

        // Late/cached legitimately committed pre-loss record 50 must NOT be flagged.
        w.feed_chunk(0, G, chunk(G, 50, 1));
        assert!(
            w.feeds[0].violations.is_empty(),
            "legitimately committed pre-loss record 50 must not trigger a violation: {:?}",
            w.feeds[0].violations
        );

        // Uncommitted record past monotonic high-water mark 50 is still flagged.
        w.feed_chunk(0, G, chunk(G, 51, 2));
        assert_eq!(w.feeds[0].violations.len(), 1, "uncommitted record past monotonic max 50 must be caught");
        w.feeds[0].violations.clear();

        // After `note_rescue` removes `G` from `committed`, `G`'s monotonic max
        // still accepts 50 and rejects 51.
        const G2: GroupId = GroupId((1 << GroupId::DC_SHIFT) | 99);
        w.note_rescue(G, G2, n1, LogIndex(41));
        assert!(!w.committed.contains_key(&G));
        w.feed_chunk(0, G, chunk(G, 50, 1));
        assert!(w.feeds[0].violations.is_empty(), "{:?}", w.feeds[0].violations);
        w.feed_chunk(0, G, chunk(G, 51, 1));
        assert_eq!(w.feeds[0].violations.len(), 1, "uncommitted record past 50 must be caught after note_rescue");
    }
}
