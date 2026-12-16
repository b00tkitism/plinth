//! A source or destination group that loses its last sync window
//! (periodic sync, two voters power cut together) after the window's
//! outbox entries were applied at the destination: every transfer
//! acknowledged after the loss must still land, once.
//!
//! Scripted on the sim: DC1's group sends to DC2's group (other machines,
//! so the other group's log survives). The losing group's third voter is
//! cut off, the other two hold their syncfs while transfers commit and
//! apply in DC2, then both lose power keeping nothing unsynced.
//!
//! The same loss with a feed reader that read the window's records: it
//! is told its group rewound, and its documents end as the final reads.

use super::*;
use crate::kv::KvWorld;
use plinth_core::{LogIndex, StreamKey};
use plinth_kvtest::{KvReply, KvRequest, INITIAL_BALANCE};

const SRC: GroupId = GroupId(1);
/// DC 2's first group.
const DST: GroupId = GroupId((1 << GroupId::DC_SHIFT) | 1);
const STREAM: StreamKey = StreamKey { src_dc: DcId(1), src_group: SRC, dst_dc: DcId(2), dst_group: DST };

/// An rng of zeros: `power_loss` keeps no unsynced write and no unsynced
/// namespace change (every `gen_range(0..=n)` is 0).
struct Zeros;

impl rand::RngCore for Zeros {
    fn next_u32(&mut self) -> u32 {
        0
    }
    fn next_u64(&mut self) -> u64 {
        0
    }
    fn fill_bytes(&mut self, dest: &mut [u8]) {
        dest.fill(0);
    }
    fn try_fill_bytes(&mut self, dest: &mut [u8]) -> Result<(), rand::Error> {
        dest.fill(0);
        Ok(())
    }
}

/// The world, and the syncfs completions held back per node.
struct Script {
    w: KvWorld,
    /// Nodes whose syncfs does not land.
    hold: BTreeSet<usize>,
    held: Vec<Scheduled>,
}

impl Script {
    fn new(sync_on_commit: bool) -> Self {
        Self::build(sync_on_commit, 2, false, 3_600_000)
    }

    /// A script of `keys` keys, with a feed reader following every group
    /// if `feed`, and a snapshot every `snapshot_ms`.
    fn build(sync_on_commit: bool, keys: u64, feed: bool, snapshot_ms: u64) -> Self {
        Self::build_with(sync_on_commit, keys, feed, snapshot_ms, plinth_core::config::Voters::THREE)
    }

    /// `build`, with `voters` voters a group.
    fn build_with(sync_on_commit: bool, keys: u64, feed: bool, snapshot_ms: u64, voters: plinth_core::config::Voters) -> Self {
        let cfg = SimConfig {
            dcs: 2,
            nodes: 3,
            groups: 1,
            keys,
            second_keys: 0,
            clients: 0,
            faults: false,
            moves: false,
            members: false,
            sync_on_commit: Some(sync_on_commit),
            // No snapshot or warm segment syncs inside the window (unless
            // asked for): only the log holds it.
            tune: Tune { snapshot_interval_ms: snapshot_ms, lost_tail_grace_ms: 4_000, ..Tune::default() },
            feed,
            voters,
            ..SimConfig::default()
        };
        let mut w = crate::kv::world(cfg);
        for i in 0..w.nodes.len() {
            w.start_node(i);
        }
        w.schedule(MS, Event::AdminTick);
        w.schedule(MS, Event::Sample);
        w.feed_start();
        Script { w, hold: BTreeSet::new(), held: Vec::new() }
    }

    /// Handle the next event; false when none is left.
    fn step(&mut self) -> bool {
        let Some(Reverse(s)) = self.w.queue.pop() else { return false };
        if let Event::Disk { node, id, .. } = &s.event {
            let syncfs = self.w.nodes[*node].pending.get(id).is_some_and(|p| matches!(p.op, IoOp::SyncFs { .. }));
            if syncfs && self.hold.contains(node) {
                self.held.push(s);
                return true;
            }
        }
        self.w.now = s.at;
        self.w.handle(s.event);
        true
    }

    /// Run until `cond` holds, at most `ms` of simulated time.
    fn until(&mut self, ms: u64, mut cond: impl FnMut(&KvWorld) -> bool) -> bool {
        let end = self.w.now + ms * MS;
        while self.w.now <= end {
            if cond(&self.w) {
                return true;
            }
            if !self.step() {
                return false;
            }
        }
        cond(&self.w)
    }

    fn run_ms(&mut self, ms: u64) {
        self.until(ms, |_| false);
    }

    /// Let the held syncfs completions land.
    fn release(&mut self) {
        self.hold.clear();
        let now = self.w.now;
        for mut s in self.held.drain(..) {
            s.at = s.at.max(now);
            self.w.queue.push(Reverse(s));
        }
    }

    /// Run `request` to its reply.
    fn ask(&mut self, request: KvRequest) -> Option<KvReply> {
        let before = self.w.history.ops.len();
        self.w.start_op(0, request.clone(), false, crate::OP_DEADLINE);
        assert!(self.until(30_000, |w| w.history.ops.len() > before), "{request:?}: no reply");
        self.w.history.ops[before].reply.clone()
    }

    fn balance(&mut self, key: Key) -> u64 {
        match self.ask(KvRequest::Get { key }) {
            Some(KvReply::Value { balance, .. }) => balance,
            other => panic!("read of {key:?}: {other:?}"),
        }
    }

    fn transfer(&mut self, from: Key, to: Key) {
        let to = plinth_core::KeyAt { key: to, dc: self.w.home_of(to) };
        let r = self.ask(KvRequest::Transfer { from, to, amount: 1 });
        assert!(matches!(r, Some(KvReply::Done { .. })), "transfer: {r:?}");
    }

    /// The node leading `g` (its state loaded), if one does.
    fn leader(w: &KvWorld, g: GroupId) -> Option<usize> {
        let voters = w.groups.get(&g)?;
        let serves = |m: &plinth_node::Node<plinth_kvtest::Kv>| {
            m.leader_state(g).is_some() && m.group_status(g).is_some_and(|st| st.role == plinth_core::control::Role::Leader && !st.loading)
        };
        voters.iter().copied().find(|i| w.nodes[*i].machine.as_ref().is_some_and(serves))
    }

    /// The destination's applied mark on the stream, at its leader.
    fn dst_mark(w: &KvWorld) -> Option<u64> {
        let l = Self::leader(w, DST)?;
        let st = w.nodes[l].machine.as_ref()?.leader_state(DST)?;
        Some(st.sh.outbox.streams.inbound.get(&STREAM).map_or(0, |s| s.applied.0))
    }

    /// The source's recorded acknowledgement mark on the stream (entries up
    /// to it are dropped), at its leader.
    fn src_acked(w: &KvWorld) -> Option<u64> {
        let l = Self::leader(w, SRC)?;
        let st = w.nodes[l].machine.as_ref()?.leader_state(SRC)?;
        Some(st.outbox_acked(STREAM).0)
    }

    /// The source's last sequence on the stream, at its leader.
    fn src_last(w: &KvWorld) -> Option<u64> {
        let l = Self::leader(w, SRC)?;
        let st = w.nodes[l].machine.as_ref()?.leader_state(SRC)?;
        Some(st.sh.outbox.streams.out.get(&STREAM).map_or(0, |s| s.last.0))
    }

    /// Cut node `i` off from every other node (no heal scheduled).
    fn isolate(&mut self, i: usize) {
        let pairs: Vec<(usize, usize)> = (0..self.w.nodes.len()).filter(|j| *j != i).map(|j| pair(i, j)).collect();
        self.w.partition(pairs, vec![i], format!("node {} cut off", i + 1));
        self.w.queue.retain(|Reverse(s)| !matches!(s.event, Event::Heal(_)));
    }

    fn heal(&mut self) {
        self.w.cuts.clear();
        self.w.cut_off.clear();
    }

    /// Node `i` loses power, keeping nothing it did not sync.
    fn power_cut(&mut self, i: usize) {
        self.w.nodes[i].disk.power_loss(&mut Zeros, false);
        self.w.crash(i, true);
    }
}

/// What a run of the script saw.
struct Outcome {
    /// Destination mark when the group lost power.
    mark: u64,
    /// The destination's mark once a leader served again.
    mark_after: u64,
    /// The source's last sequence once a new leader served.
    last_after: u64,
    /// The source key's balance spent, read after the power cut.
    spent_before: u64,
    /// The destination key's balance gained over the run.
    gained: u64,
    /// The source key's balance spent over the run.
    spent: u64,
}

/// `window` transfers commit (in RAM only, in periodic mode) on two of
/// group `lose`'s voters and apply at the destination (if `lose` is the
/// destination: and the source recorded their acknowledgement, dropping
/// them); both voters lose power; `after` more transfers are acknowledged.
fn lose_the_window(sync_on_commit: bool, lose: GroupId, window: u64, after: u64) -> Outcome {
    let mut s = Script::new(sync_on_commit);
    assert!(s.until(30_000, |w| w.bootstrapped() && Script::leader(w, SRC).is_some() && Script::leader(w, DST).is_some()), "no cluster");
    let keys = s.w.keys();
    let from = *keys.iter().find(|k| s.w.home_of(**k) == DcId(1)).expect("a DC1 key");
    let to = *keys.iter().find(|k| s.w.home_of(**k) == DcId(2)).expect("a DC2 key");
    for k in [from, to] {
        assert!(matches!(s.ask(KvRequest::Put { key: k, value: 1, if_version: None }), Some(KvReply::Done { .. })));
    }
    let (from0, to0) = (s.balance(from), s.balance(to));
    assert_eq!((from0, to0), (INITIAL_BALANCE, INITIAL_BALANCE));
    // Everything so far is synced.
    s.run_ms(1_000);

    let l = Script::leader(&s.w, lose).expect("a leader");
    let voters = s.w.groups[&lose].clone();
    let away = *voters.iter().find(|i| **i != l).expect("a follower");
    let pair: Vec<usize> = voters.iter().copied().filter(|i| *i != away).collect();
    s.isolate(away);
    s.hold = pair.iter().copied().collect();
    for _ in 0..window {
        s.transfer(from, to);
    }
    assert!(s.until(10_000, |w| Script::dst_mark(w) == Some(window)), "the window's credits did not apply");
    if lose == DST {
        assert!(s.until(10_000, |w| Script::src_acked(w) == Some(window)), "the source did not record the acknowledgement");
    }
    let mark = window;
    for i in &pair {
        s.power_cut(*i);
    }
    s.release();
    s.heal();
    assert!(s.until(60_000, |w| Script::leader(w, lose).is_some()), "no leader after the power cut");
    // A read is answered once the leader caught up.
    let spent_before = from0 - s.balance(from);
    let gained_before = s.balance(to) - to0;
    let last_after = Script::src_last(&s.w).expect("a leader");
    let mark_after = Script::dst_mark(&s.w).expect("a leader");
    assert_eq!(gained_before, mark_after, "credits and mark go together");

    for _ in 0..after {
        s.transfer(from, to);
    }
    // Deliveries and their retries settle.
    s.run_ms(10_000);
    let (from1, to1) = (s.balance(from), s.balance(to));
    Outcome { mark, mark_after, last_after, spent_before, gained: to1 - to0, spent: from0 - from1 }
}

/// Periodic sync: the source loses the window (its stream restarts below
/// the destination's mark); the window's credits stay applied (the
/// documented divergence) and every transfer acknowledged after the loss
/// lands once.
#[test]
fn transfers_acknowledged_after_a_lost_window_all_land_once() {
    let (window, after) = (5, 12);
    let o = lose_the_window(false, SRC, window, after);
    assert_eq!(o.mark, window);
    assert_eq!((o.last_after, o.spent_before), (0, 0), "precondition: the source lost the window's sequences and debits");
    assert_eq!(o.spent, after, "the window's debits went with the window");
    assert_eq!(o.gained, window + after, "credits acknowledged after the loss did not all land once");
}

/// Sync on commit: the same power cut loses nothing.
#[test]
fn sync_on_commit_loses_no_window_and_every_credit_lands_once() {
    let (window, after) = (5, 12);
    let o = lose_the_window(true, SRC, window, after);
    assert_eq!((o.last_after, o.spent_before), (o.mark, window), "nothing lost");
    assert_eq!((o.spent, o.gained), (window + after, window + after));
    let o = lose_the_window(true, DST, window, after);
    assert_eq!((o.mark_after, o.spent, o.gained), (window, window + after, window + after), "nothing lost");
}

/// Periodic sync: the destination loses the window after the source
/// recorded its acknowledgement and dropped the entries. The window's
/// credits go with the window (the documented rule: the source cannot
/// send them again); the stream must not stick, and every transfer
/// acknowledged after the loss lands once.
#[test]
fn a_destination_that_lost_a_window_the_source_dropped_still_takes_later_credits() {
    let (window, after) = (5, 12);
    let o = lose_the_window(false, DST, window, after);
    assert_eq!((o.mark_after, o.last_after, o.spent_before), (0, window, window), "precondition: only the destination lost the window");
    assert_eq!(o.spent, window + after);
    assert_eq!(o.gained, after, "credits acknowledged after the loss did not all land once");
}

/// The feed reader's last record of `g` (index 0 before any).
fn feed_last(w: &KvWorld, g: GroupId) -> u64 {
    w.feeds.first().and_then(|r| r.last(g)).map_or(0, |m| m.index.0)
}

/// What the reader saw of a window `SRC` lost after the reader read it.
struct FeedOutcome {
    stats: crate::FeedStats,
    violations: Vec<crate::history::Violation>,
    /// The ranges the rewinds reported lost in `SRC`.
    lost: Vec<(LogIndex, LogIndex)>,
    /// The reader's last record of `SRC` when the window was lost.
    read_in_window: u64,
    /// The run's notes.
    notes: Vec<String>,
}

/// `again` is put 20 times over 6 s (synced, sliced, read); then, with
/// two voters' syncfs held, `again` is put 3 more times and `only` for the
/// first time, the reader reads their records, and both voters lose
/// power. After a leader serves, `filler` is put until the log passes the
/// reader's old position, then `again` once: its new record counts fewer
/// changes than the lost one. Then the final reads run and the reader
/// drains.
fn feed_loses_the_window(sync_on_commit: bool, snapshot_ms: u64, window_ms: u64) -> FeedOutcome {
    let mut s = Script::build(sync_on_commit, 8, true, snapshot_ms);
    assert!(s.until(30_000, |w| w.bootstrapped() && Script::leader(w, SRC).is_some()), "no cluster");
    let dc1: Vec<Key> = s.w.keys().into_iter().filter(|k| s.w.home_of(*k) == DcId(1)).collect();
    let [again, only, filler] = dc1[..3] else { panic!("fewer than 3 DC1 keys: {dc1:?}") };
    let put = |s: &mut Script, k: Key| assert!(matches!(s.ask(KvRequest::Put { key: k, value: 1, if_version: None }), Some(KvReply::Done { .. })));
    // Puts all along, so closing slices carry changes and the reader
    // passes checkpoints (with snapshots); then all synced, sliced and read.
    for _ in 0..20 {
        put(&mut s, again);
        s.run_ms(300);
    }
    s.run_ms(2_000);
    let before = feed_last(&s.w, SRC);
    assert!(before > 0, "the reader read nothing before the window");

    let l = Script::leader(&s.w, SRC).expect("a leader");
    let voters = s.w.groups[&SRC].clone();
    let away = *voters.iter().find(|i| **i != l).expect("a follower");
    let pair: Vec<usize> = voters.iter().copied().filter(|i| *i != away).collect();
    s.isolate(away);
    s.hold = pair.iter().copied().collect();
    for _ in 0..3 {
        put(&mut s, again);
    }
    put(&mut s, only);
    assert!(s.until(10_000, |w| feed_last(w, SRC) > before), "the reader read nothing of the window");
    // A longer window: puts all along it, so snapshots close segments in
    // it (and the helper uploads them).
    for _ in 0..window_ms.saturating_sub(2_000) / 500 {
        put(&mut s, again);
        s.run_ms(500);
    }
    // Every record of the window read.
    s.run_ms(2_000);
    let read_in_window = feed_last(&s.w, SRC);
    for i in &pair {
        s.power_cut(*i);
    }
    s.release();
    s.heal();
    assert!(s.until(60_000, |w| Script::leader(w, SRC).is_some()), "no leader after the power cut");
    for _ in 0..read_in_window {
        put(&mut s, filler);
    }
    put(&mut s, again);
    s.run_ms(5_000);
    s.w.final_reads();
    assert!(s.until(200_000, |w| w.finished), "the run did not finish");
    let lost = s.w.feeds.first().map(|r| r.lost_ranges(SRC).to_vec()).unwrap_or_default();
    let (stats, violations) = s.w.feed_result();
    FeedOutcome { stats, violations, lost, read_in_window, notes: s.w.history.notes.clone() }
}

/// Periodic sync: the reader is told its group rewound and the window it
/// read is reported lost. The key put again after the loss ends as its
/// final read through its new record, although that record counts fewer
/// changes than the lost one; only the key put just in the window is
/// reloaded.
#[test]
fn a_feed_reader_that_read_a_lost_window_is_rewound_and_repaired() {
    let o = feed_loses_the_window(false, 3_600_000, 2_000);
    assert!(o.violations.is_empty(), "{:?}", o.violations);
    assert!(o.stats.rewinds >= 1, "no rewind: {:?}", o.stats);
    let covers = o.lost.iter().any(|&(after, through)| after.0 < o.read_in_window && through.0 >= o.read_in_window);
    assert!(covers, "the window read up to {} is not in a lost range: {:?}", o.read_in_window, o.lost);
    assert_eq!(o.stats.reloaded, 1, "only the key put just in the window is reloaded: {:?}", o.stats);
}

/// Sync on commit: the same power cut loses nothing, so no rewind.
#[test]
fn a_feed_reader_is_never_rewound_when_its_group_syncs_on_commit() {
    let o = feed_loses_the_window(true, 3_600_000, 2_000);
    assert!(o.violations.is_empty(), "{:?}", o.violations);
    assert_eq!((o.stats.rewinds, o.stats.reloaded), (0, 0), "{:?}", o.lost);
    assert!(o.stats.records > 0);
}


/// Periodic sync with a snapshot every 2 s: snapshots are taken inside a
/// window that two voters then lose. A snapshot made durable before the
/// log entries it holds would come back past the end of its log, and its
/// leader would never serve again (plinth 1.1.1: still loading 120 s
/// later). A snapshot waits for a syncfs issued after its writes, so the
/// group serves again, and every acknowledged put is still there.
#[test]
fn a_snapshot_taken_inside_a_lost_window_never_outlives_its_log() {
    let mut s = Script::build(false, 8, false, 2_000);
    assert!(s.until(30_000, |w| w.bootstrapped() && Script::leader(w, SRC).is_some()), "no cluster");
    let k = *s.w.keys().iter().find(|k| s.w.home_of(**k) == DcId(1)).expect("a DC1 key");
    let put = |s: &mut Script| match s.ask(KvRequest::Put { key: k, value: 1, if_version: None }) {
        Some(KvReply::Done { version }) => version,
        other => panic!("put: {other:?}"),
    };
    put(&mut s);
    s.run_ms(3_000);
    let l = Script::leader(&s.w, SRC).expect("a leader");
    let voters = s.w.groups[&SRC].clone();
    let away = *voters.iter().find(|i| **i != l).expect("a follower");
    let pair: Vec<usize> = voters.iter().copied().filter(|i| *i != away).collect();
    s.isolate(away);
    s.hold = pair.iter().copied().collect();
    for _ in 0..4 {
        put(&mut s);
    }
    // Long enough for a snapshot to be taken and written in the window.
    s.run_ms(3_000);
    for i in &pair {
        s.power_cut(*i);
    }
    s.release();
    s.heal();
    assert!(s.until(120_000, |w| Script::leader(w, SRC).is_some()), "no serving leader 120 s after the power cut");
    let v = put(&mut s);
    assert!(v >= 2, "the put acknowledged before the window is gone: version {v}");
}

/// Periodic sync with a snapshot every 2 s: the reader passed closing
/// records before the window and in it, and the window's segment was
/// closed (synced) in it, so it outlives the loss. The rewind goes back to
/// a checkpoint the group still holds, not to the start, and the lost
/// segment is never served again (it was, and every read of it was
/// rewound again: 414 rewinds, the reader never caught up).
#[test]
fn a_feed_reader_rewound_by_a_lost_window_goes_back_to_a_held_checkpoint() {
    let o = feed_loses_the_window(false, 2_000, 2_000);
    assert!(o.violations.is_empty(), "{:?}", o.violations);
    assert!(o.stats.rewinds >= 1, "no rewind: {:?}", o.stats);
    let (after, through) = *o.lost.first().expect("a lost range");
    assert!(after.0 > 0 && through.0 == o.read_in_window, "not rewound to a checkpoint: {:?}", o.lost);
}

/// The hazard of a segment closed and uploaded inside a lost window: the
/// later history would write a segment of the same name (the same first
/// slice) and other bytes, S3 objects are create-only, so it would never
/// be verified, no snapshot past it uploaded, the log never trimmed. A
/// window of 6 s with puts all along it and snapshots every 2 s: no
/// segment is closed while the log's syncfs is held, so S3 never holds
/// another history's segment under a later one's name.
#[test]
fn a_segment_name_in_s3_is_never_another_historys_after_a_lost_window() {
    let o = feed_loses_the_window(false, 2_000, 6_000);
    assert!(o.stats.rewinds >= 1, "the window was lost: {:?}", o.stats);
    let conflicts: Vec<&String> = o.notes.iter().filter(|n| n.contains("exists with other contents")).collect();
    assert!(conflicts.is_empty(), "{conflicts:?}");
}

/// Periodic sync with a snapshot every 2 s. The reader read `again`'s
/// record (synced); then, in a window two voters lose, the snapshot's
/// closing slice closes the segment with its trailer alone (synced on its
/// own) and a put opens the next segment. The reader passes the trailer
/// to the next segment's start without a record, so its last record is
/// still before the window, and both voters lose power right then. The
/// new history writes into the earlier segment again (its replay ends
/// before the close): `late`, put once after the loss, must reach the
/// reader through that segment.
#[test]
fn a_reader_moved_to_a_segment_a_lost_window_opened_reads_what_the_new_history_writes_before_it() {
    let mut s = Script::build(false, 8, true, 2_000);
    assert!(s.until(30_000, |w| w.bootstrapped() && Script::leader(w, SRC).is_some()), "no cluster");
    let dc1: Vec<Key> = s.w.keys().into_iter().filter(|k| s.w.home_of(*k) == DcId(1)).collect();
    let [again, opener, late, filler] = dc1[..4] else { panic!("fewer than 4 DC1 keys: {dc1:?}") };
    let put = |s: &mut Script, k: Key| assert!(matches!(s.ask(KvRequest::Put { key: k, value: 1, if_version: None }), Some(KvReply::Done { .. })));
    for _ in 0..10 {
        put(&mut s, again);
        s.run_ms(300);
    }
    // Read and synced; right after a snapshot, so the next one comes in the window.
    let pos = |w: &KvWorld| w.feeds.first().and_then(|r| r.position(SRC)).map(|f| f.pos).expect("followed");
    let snap = |w: &KvWorld| w.newest_snapshot(SRC);
    let first = snap(&s.w);
    assert!(s.until(5_000, |w| snap(w) > first), "no snapshot");
    let records = |w: &KvWorld| w.feeds.first().map_or(0, |r| r.records_read());
    let before = records(&s.w);
    put(&mut s, again);
    assert!(s.until(3_000, |w| records(w) > before), "the reader did not read the last put");
    s.run_ms(50);
    let read = pos(&s.w);
    let read_records = records(&s.w);

    let l = Script::leader(&s.w, SRC).expect("a leader");
    let voters = s.w.groups[&SRC].clone();
    let away = *voters.iter().find(|i| **i != l).expect("a follower");
    let pair: Vec<usize> = voters.iter().copied().filter(|i| *i != away).collect();
    s.isolate(away);
    s.hold = pair.iter().copied().collect();
    // The snapshot's closing slice: nothing waits, so the trailer alone.
    s.run_ms(2_500);
    put(&mut s, opener);
    let hopped = s.until(5_000, |w| pos(w).seg != read.seg);
    let at = pos(&s.w);
    let moved = hopped && at.offset == 0 && records(&s.w) == read_records;
    assert!(moved, "precondition: no record-less move to the next segment: {read:?} -> {at:?}, records {read_records} -> {}", records(&s.w));
    assert!(at.last.index > read.last.index, "the hop takes the closing entry as its mark: {read:?} -> {at:?}");
    for i in &pair {
        s.power_cut(*i);
    }
    s.release();
    s.heal();
    assert!(s.until(60_000, |w| Script::leader(w, SRC).is_some()), "no leader after the power cut");
    put(&mut s, late);
    s.run_ms(3_000);
    for _ in 0..5 {
        put(&mut s, filler);
        s.run_ms(500);
    }
    s.run_ms(5_000);
    s.w.final_reads();
    assert!(s.until(200_000, |w| w.finished), "the run did not finish");
    let (stats, violations) = s.w.feed_result();
    assert!(violations.is_empty(), "{violations:?}");
    assert!(stats.rewinds >= 1, "the reader was rewound past the lost close: {stats:?}");
}

/// A lone voter, periodic sync. The reader asks with replies of 1 KiB, so
/// a window of the segment ends inside a step's unit records, before the
/// step's feed record (read from the disk: no reader waited at the end for
/// a while, so the leader keeps no step in RAM). Then the step's window is lost to a power cut, and the new
/// history closes the segment shorter than where that read ended: `late`,
/// put once after the loss and before the close, must reach the reader.
#[test]
fn a_reader_whose_window_ended_inside_a_lost_steps_units_reads_what_the_new_history_writes_there() {
    let mut s = Script::build_with(false, 64, true, 60_000, plinth_core::config::Voters::ONE);
    assert!(s.until(30_000, |w| w.bootstrapped() && Script::leader(w, SRC).is_some()), "no cluster");
    let dc1: Vec<Key> = s.w.keys().into_iter().filter(|k| s.w.home_of(*k) == DcId(1)).collect();
    assert!(dc1.len() > 24, "DC1 keys: {}", dc1.len());
    let (late, burst) = (dc1[0], &dc1[1..]);
    let put = |s: &mut Script, k: Key, value: u64| assert!(matches!(s.ask(KvRequest::Put { key: k, value, if_version: None }), Some(KvReply::Done { .. })));
    s.w.feeds[0].max_bytes = Some(1 << 10);
    let records = |w: &KvWorld| w.feeds.first().map_or(0, |r| r.records_read());
    let snap = |w: &KvWorld| w.newest_snapshot(SRC);
    // Right after a snapshot, so the segment stays open through the window.
    let first = snap(&s.w);
    assert!(s.until(70_000, |w| snap(w) > first), "no snapshot");
    let before = records(&s.w);
    put(&mut s, late, 1);
    assert!(s.until(3_000, |w| records(w) > before), "the reader did not read the first put");
    s.run_ms(300);
    // Held: the reader's ask in flight comes back, and it asks no more.
    s.w.feeds[0].asks_left.insert(SRC, 0);
    assert!(s.until(2_000, |w| w.feeds[0].groups_asking(SRC).is_none()), "the reader's ask did not come back");
    let read = s.w.feeds[0].position(SRC).expect("followed").pos;
    // Past the leader's watch of the end (`TAIL_WATCH_MS`).
    s.run_ms(21_000);

    let l = Script::leader(&s.w, SRC).expect("a leader");
    s.hold = [l].into_iter().collect();
    // One step of many units, each of its own size.
    for (i, k) in burst.iter().enumerate() {
        put(&mut s, *k, 1 << (i % 40));
    }
    s.run_ms(1_500);
    s.w.feeds[0].asks_left.insert(SRC, 1);
    s.w.feed_resume(0, SRC);
    assert!(s.until(3_000, |w| w.feeds[0].asks_left.get(&SRC) == Some(&0) && w.feeds[0].groups_asking(SRC).is_none()), "no answer");
    let cut = s.w.feeds[0].position(SRC).expect("followed").pos;
    eprintln!("read {read:?}, after one ask of 1 KiB {cut:?}, records {}", records(&s.w));
    s.power_cut(l);
    s.release();
    assert!(s.until(60_000, |w| Script::leader(w, SRC).is_some()), "no leader after the power cut");
    put(&mut s, late, 2);
    let first = snap(&s.w);
    assert!(s.until(70_000, |w| snap(w) > first), "no snapshot (its slice closes the segment)");
    s.w.feeds[0].asks_left.remove(&SRC);
    s.w.feed_resume(0, SRC);
    s.run_ms(5_000);
    s.w.final_reads();
    assert!(s.until(200_000, |w| w.finished), "the run did not finish");
    let (_, violations) = s.w.feed_result();
    assert!(violations.is_empty(), "{violations:?}");
}
