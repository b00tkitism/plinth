//! A source or destination group that loses its last sync window
//! (periodic sync, two voters power cut together): a source's window
//! sends nothing (an entry goes out only once its batch is durable); a
//! destination's window acknowledged nothing (an acknowledgement waits
//! for what it acknowledges to be durable), so the source sends it again.
//! Every transfer must land once.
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
use plinth_core::feed::FeedPos;
use plinth_core::{LogIndex, StreamKey};
use plinth_kvtest::{KvReply, KvRequest, INITIAL_BALANCE};

const SRC: GroupId = GroupId((1 << GroupId::DC_SHIFT) | 1);
/// DC 2's first group.
const DST: GroupId = GroupId((2 << GroupId::DC_SHIFT) | 1);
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
    /// Per node, the highest write mark a landed syncfs covered
    /// (`Disk::syncfs_mark`).
    landed: BTreeMap<usize, u64>,
    /// Peer bytes to this node holding a durable report are lost, and
    /// their link breaks (as when a TCP connection dies with them).
    lose_reports_to: Option<usize>,
    /// Durable reports lost so.
    reports_lost: u64,
    /// Raft appends to this node wait while it is set: they go out after
    /// every small frame, so behind a backlog of other appends.
    appends_wait_to: Option<usize>,
}

/// True if `data` (whole peer frames: length, version byte, message)
/// holds a `PeerMsg::Durable` (tag 10).
fn holds_durable_report(data: &[u8]) -> bool {
    let mut at = 0;
    while at + 6 <= data.len() {
        let len = u32::from_le_bytes([data[at], data[at + 1], data[at + 2], data[at + 3]]) as usize;
        if data[at + 5] == 10 {
            return true;
        }
        at += 4 + len;
    }
    false
}

/// True if `data` (whole peer frames) holds a raft append (message type 3,
/// the first field of a raft message).
fn holds_append(data: &[u8]) -> bool {
    let mut frames = plinth_wire::FrameReader::new(usize::MAX);
    frames.push(data);
    while let Ok(Some(f)) = frames.next_payload() {
        if let Ok(plinth_core::peer::PeerMsg::Raft { msg, .. }) = plinth_wire::from_bytes::<plinth_core::peer::PeerMsg<plinth_kvtest::KvItem>>(f) {
            if msg.starts_with(&[0x08, 0x03]) {
                return true;
            }
        }
    }
    false
}

impl Script {
    fn new(sync_on_commit: bool) -> Self {
        Self::build(sync_on_commit, 2, false, 3_600_000)
    }

    /// A script of `keys` keys, with a feed reader following every group
    /// if `feed`, and a snapshot every `snapshot_ms`.
    fn build(sync_on_commit: bool, keys: u64, feed: bool, snapshot_ms: u64) -> Self {
        Self::start(Self::config(sync_on_commit, keys, feed, snapshot_ms))
    }

    /// The config of `build`.
    fn config(sync_on_commit: bool, keys: u64, feed: bool, snapshot_ms: u64) -> SimConfig {
        SimConfig {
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
            ..SimConfig::default()
        }
    }

    /// The scripted world of `cfg`, started.
    fn start(cfg: SimConfig) -> Self {
        let mut w = crate::kv::world(cfg);
        for i in 0..w.nodes.len() {
            w.start_node(i);
        }
        w.schedule(MS, Event::AdminTick);
        w.schedule(MS, Event::Sample);
        w.feed_start();
        Script { w, hold: BTreeSet::new(), held: Vec::new(), landed: BTreeMap::new(), lose_reports_to: None, reports_lost: 0, appends_wait_to: None }
    }

    /// Handle the next event; false when none is left.
    fn step(&mut self) -> bool {
        let Some(Reverse(mut s)) = self.w.queue.pop() else { return false };
        if let (Event::Net { conn, data: Some(data) }, Some(to)) = (&s.event, self.appends_wait_to) {
            let there = matches!(self.w.links.get(conn).map(|l| l.owner), Some(End::Node(i)) if i == to);
            if there && holds_append(data) {
                s.at += MS;
                self.w.queue.push(Reverse(s));
                return true;
            }
        }
        if let (Event::Net { conn, data: Some(data) }, Some(to)) = (&s.event, self.lose_reports_to) {
            let owner = self.w.links.get(conn).map(|l| l.owner);
            if matches!(owner, Some(End::Node(i)) if i == to) && holds_durable_report(data) {
                self.reports_lost += 1;
                let conn = *conn;
                self.w.now = s.at;
                self.w.close(conn);
                return true;
            }
        }
        if let Event::Disk { node, id, .. } = &s.event {
            let syncfs = self.w.nodes[*node].pending.get(id).and_then(|p| match p.op {
                IoOp::SyncFs { mark } => Some(mark),
                _ => None,
            });
            if syncfs.is_some() && self.hold.contains(node) {
                self.held.push(s);
                return true;
            }
            if let Some(mark) = syncfs {
                let at = self.landed.entry(*node).or_insert(0);
                *at = (*at).max(mark);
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

    /// Let the held syncfs completions land, and no node hold more.
    fn release(&mut self) {
        self.hold.clear();
        self.land_held();
    }

    /// The held syncfs completions of nodes no longer in `hold` land.
    fn land_held(&mut self) {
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
    if lose == SRC && !sync_on_commit {
        // The credits wait for their debits to be on disk, which the held
        // syncfs keep back.
        s.run_ms(2_000);
        assert_eq!(Script::dst_mark(&s.w).unwrap_or(0), 0, "a credit applied before its debit was on disk");
    } else {
        assert!(s.until(10_000, |w| Script::dst_mark(w) == Some(window)), "the window's credits did not apply");
    }
    if lose == DST && sync_on_commit {
        assert!(s.until(10_000, |w| Script::src_acked(w) == Some(window)), "the source did not record the acknowledgement");
    } else if lose == DST {
        // The acknowledgement waits for the credits to be on disk, which
        // the held syncfs keep back: the source keeps the entries.
        s.run_ms(2_000);
        assert_eq!(Script::src_acked(&s.w), Some(0), "acknowledged before the credits were on disk");
    }
    let mark = Script::dst_mark(&s.w).unwrap_or(0);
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

/// Periodic sync: the source loses the window. Its credits never went out
/// (they waited for the window to be durable), so they go with their
/// debits, and every transfer acknowledged after the loss lands once.
#[test]
fn transfers_acknowledged_after_a_lost_window_all_land_once() {
    let (window, after) = (5, 12);
    let o = lose_the_window(false, SRC, window, after);
    assert_eq!(o.mark, 0, "no credit of the window applied");
    assert_eq!((o.last_after, o.spent_before), (0, 0), "precondition: the source lost the window's sequences and debits");
    assert_eq!(o.spent, after, "the window's debits went with the window");
    assert_eq!(o.gained, after, "a credit of a lost debit applied, or one acknowledged after the loss did not land once");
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

/// Periodic sync: the destination loses the window it applied. It
/// acknowledged none of it (an acknowledgement waits for what it
/// acknowledges to be on disk), so the source still holds the entries and
/// sends them again: every credit lands once, the window's and the later
/// ones.
#[test]
fn a_destination_that_lost_a_window_takes_each_credit_once() {
    let (window, after) = (5, 12);
    let o = lose_the_window(false, DST, window, after);
    assert_eq!((o.mark, o.last_after, o.spent_before), (window, window, window), "precondition: only the destination lost the window");
    assert_eq!(o.spent, window + after);
    assert_eq!(o.gained, window + after, "a credit of the window was lost, or one did not land once");
}

/// Periodic sync: a transfer to a frozen key bounces, and the source
/// records that; the next transfer's credit goes out while no disk holds
/// the record. Then the source loses the record with its sync window. The
/// destination still has the bounced entry (it drops one only at a mark a
/// quorum of the source holds on disk) and hands it over again: both
/// credits land once.
#[test]
fn a_bounce_whose_record_was_lost_with_a_window_is_handed_over_again() {
    use plinth_core::control::Admin;
    use plinth_core::MoveUnit;
    let mut s = Script::build(false, 12, false, 3_600_000);
    assert!(s.until(30_000, |w| w.bootstrapped() && Script::leader(w, SRC).is_some() && Script::leader(w, DST).is_some()), "no cluster");
    let keys = s.w.keys();
    let from = *keys.iter().find(|k| s.w.home_of(**k) == DcId(1)).expect("a DC1 key");
    let frozen = *keys.iter().find(|k| s.w.home_of(**k) == DcId(2)).expect("a DC2 key");
    let open = *keys.iter().find(|k| s.w.home_of(**k) == DcId(2) && k.vshard() != frozen.vshard()).expect("a key of another vshard");
    for k in [from, frozen, open] {
        assert!(matches!(s.ask(KvRequest::Put { key: k, value: 1, if_version: None }), Some(KvReply::Done { .. })));
    }
    // The source knows where `open` lives from here on: a later credit to
    // it is sequenced with its debit.
    s.transfer(from, open);
    assert!(s.until(10_000, |w| Script::src_acked(w) == Some(1)), "the first transfer did not land");
    let unit = MoveUnit::VShard(frozen.vshard());
    let (src, dst) = (s.w.groups[&SRC].clone(), s.w.groups[&DST].clone());
    let freeze = s.w.add_task(Admin::Freeze { group: DST, unit, epoch: 2 }, dst.clone(), false, false);
    assert!(s.until(10_000, |w| w.task_done(freeze)), "the freeze was not done");
    s.run_ms(1_000);

    // The credit to the frozen key bounces; its acknowledgement waits for
    // the disks of the destination.
    s.hold = dst.iter().copied().collect();
    s.transfer(from, frozen);
    assert!(s.until(10_000, |w| Script::dst_mark(w) == Some(2)), "the credit did not bounce");
    s.run_ms(1_000);
    // One syncfs of two voters covers the next debit, the one after it the
    // record of the bounce: only the first lands.
    let l = Script::leader(&s.w, SRC).expect("a leader");
    let away = *src.iter().find(|i| **i != l).expect("a follower");
    let pair: BTreeSet<usize> = src.iter().copied().filter(|i| *i != away).collect();
    s.isolate(away);
    s.hold.extend(&pair);
    s.transfer(from, open);
    s.run_ms(500);
    let (of_src, of_dst): (Vec<_>, Vec<_>) =
        std::mem::take(&mut s.held).into_iter().partition(|e| matches!(&e.event, Event::Disk { node, .. } if pair.contains(node)));
    assert_eq!(of_src.len(), 2, "each voter's syncfs is held");
    s.hold = pair.clone();
    s.held = of_dst;
    s.land_held();
    assert!(s.until(10_000, |w| Script::src_acked(w) == Some(2)), "the bounce was not recorded");
    let landed = s.landed.clone();
    s.hold.clear();
    s.held.extend(of_src);
    s.land_held();
    while pair.iter().any(|i| s.landed[i] == landed[i]) {
        assert!(s.step());
    }
    s.hold = pair.clone();
    assert!(s.until(10_000, |w| Script::dst_mark(w) == Some(3)), "the next credit did not land");
    pair.iter().for_each(|i| s.power_cut(*i));
    s.release();
    s.heal();
    assert!(s.until(60_000, |w| Script::leader(w, SRC).is_some()), "no leader after the power cut");
    assert_eq!(Script::src_acked(&s.w), Some(1), "precondition: the source lost the record");

    let unfreeze = s.w.add_task(Admin::Unfreeze { group: DST, unit, epoch: 2 }, dst, false, false);
    assert!(s.until(10_000, |w| w.task_done(unfreeze)), "the unfreeze was not done");
    s.run_ms(10_000);
    let got = [from, frozen, open].map(|k| s.balance(k));
    assert_eq!(got, [INITIAL_BALANCE - 3, INITIAL_BALANCE + 1, INITIAL_BALANCE + 2], "the balances of the source, the frozen and the open key");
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
    if snapshot_ms < 60_000 {
        // The window starts just after a snapshot: its records are read
        // from slices before the next close, which waits for a syncfs
        // the window holds back (and every append after it with it).
        let snaps = |w: &KvWorld| w.s3.keys().filter(|k| k.starts_with(&format!("1/{}/snap/", SRC.0))).count();
        let n = snaps(&s.w);
        put(&mut s, again);
        assert!(s.until(10_000, |w| snaps(w) > n), "no snapshot");
    }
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
/// leader would never serve again (without it: still loading 120 s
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
/// records before the window and read records of it. The rewind goes back
/// to a checkpoint the group still holds, not to the start. (Before a
/// close waited for a syncfs, the window's segment was closed, synced, in
/// it and outlived the loss; every read of it was rewound again: 414
/// rewinds, the reader never caught up.)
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

/// Periodic sync with a snapshot every 2 s and the feed on: a script
/// whose reader read `again`'s record (synced) right after a snapshot, so
/// the next one comes in the window the caller makes. Returns the script,
/// three more DC 1 keys, and the reader's position and records read.
fn reader_before_a_window() -> (Script, [Key; 3], FeedPos, u64) {
    let mut s = Script::build(false, 8, true, 2_000);
    assert!(s.until(30_000, |w| w.bootstrapped() && Script::leader(w, SRC).is_some()), "no cluster");
    let dc1: Vec<Key> = s.w.keys().into_iter().filter(|k| s.w.home_of(*k) == DcId(1)).collect();
    let [again, opener, late, filler] = dc1[..4] else { panic!("fewer than 4 DC1 keys: {dc1:?}") };
    for _ in 0..10 {
        put_one(&mut s, again);
        s.run_ms(300);
    }
    let snap = |w: &KvWorld| w.newest_snapshot(SRC);
    let first = snap(&s.w);
    assert!(s.until(5_000, |w| snap(w) > first), "no snapshot");
    let before = records_read(&s.w);
    put_one(&mut s, again);
    assert!(s.until(3_000, |w| records_read(w) > before), "the reader did not read the last put");
    s.run_ms(50);
    let (read, records) = (feed_pos(&s.w), records_read(&s.w));
    (s, [opener, late, filler], read, records)
}

/// Put 1 at `k`, done.
fn put_one(s: &mut Script, k: Key) {
    assert!(matches!(s.ask(KvRequest::Put { key: k, value: 1, if_version: None }), Some(KvReply::Done { .. })));
}

/// The first reader's position in `SRC`.
fn feed_pos(w: &KvWorld) -> FeedPos {
    w.feeds.first().and_then(|r| r.position(SRC)).map(|f| f.pos).expect("followed")
}

/// The records the first reader read.
fn records_read(w: &KvWorld) -> u64 {
    w.feeds.first().map_or(0, |r| r.records_read())
}

/// In a window two voters lose (the leader and a follower; the other
/// follower cut off), the snapshot's closing slice comes (nothing waits:
/// a mark and the trailer) and a put follows. The close waits for a
/// syncfs, so the reader never passes the segment's end in the window
/// (before closes waited, it moved to the next segment without a record
/// and missed what the new history wrote into the earlier one). After the
/// loss, `late`, put once, reaches it.
#[test]
fn a_reader_never_passes_a_close_of_a_window_two_voters_lose() {
    let (mut s, [opener, late, filler], read, read_records) = reader_before_a_window();
    let l = Script::leader(&s.w, SRC).expect("a leader");
    let voters = s.w.groups[&SRC].clone();
    let away = *voters.iter().find(|i| **i != l).expect("a follower");
    let pair: Vec<usize> = voters.iter().copied().filter(|i| *i != away).collect();
    s.isolate(away);
    s.hold = pair.iter().copied().collect();
    s.run_ms(2_500);
    put_one(&mut s, opener);
    let hopped = s.until(5_000, |w| feed_pos(w).seg != read.seg);
    assert!(!hopped, "the reader passed a close of the window: {read:?} -> {:?}, records {read_records} -> {}", feed_pos(&s.w), records_read(&s.w));
    for i in &pair {
        s.power_cut(*i);
    }
    s.release();
    s.heal();
    assert!(s.until(60_000, |w| Script::leader(w, SRC).is_some()), "no leader after the power cut");
    put_one(&mut s, late);
    s.run_ms(3_000);
    for _ in 0..5 {
        put_one(&mut s, filler);
        s.run_ms(500);
    }
    s.run_ms(5_000);
    s.w.final_reads();
    assert!(s.until(200_000, |w| w.finished), "the run did not finish");
    let (_, violations) = s.w.feed_result();
    assert!(violations.is_empty(), "{violations:?}");
}

/// The leader's syncfs lands but its one reachable follower's does not
/// (the other cut off): the closing slice's syncfs is done, and its close
/// waits for the quorum-durable index before it writes its mark and
/// trailer, so the reader stays in the segment. Once the follower's
/// syncfs lands and it reports, the close is written and the reader moves
/// on to the next segment.
#[test]
fn a_close_writes_its_mark_and_trailer_only_at_the_quorum() {
    let (mut s, [opener, ..], read, _) = reader_before_a_window();
    let l = Script::leader(&s.w, SRC).expect("a leader");
    let voters = s.w.groups[&SRC].clone();
    let away = *voters.iter().find(|i| **i != l).expect("a follower");
    let other = *voters.iter().find(|i| **i != l && **i != away).expect("another follower");
    s.isolate(away);
    s.hold = [other].into_iter().collect();
    let landed = |s: &Script| s.landed.get(&l).copied().unwrap_or(0);
    let synced = landed(&s);
    s.run_ms(2_500);
    put_one(&mut s, opener);
    let hopped = s.until(5_000, |w| feed_pos(w).seg != read.seg);
    assert!(landed(&s) > synced, "the leader's syncfs landed");
    assert!(!hopped, "the close was written below the quorum: {read:?} -> {:?}", feed_pos(&s.w));
    s.release();
    assert!(s.until(10_000, |w| feed_pos(w).seg != read.seg), "the close never went on at the quorum: {read:?} -> {:?}", feed_pos(&s.w));
}

/// Periodic sync, all three voters lose the window. The reader asks with replies of 1 KiB, so
/// a window of the segment ends inside a step's unit records, before the
/// step's feed record (read from the disk: no reader waited at the end for
/// a while, so the leader keeps no step in RAM). Then the step's window is lost to a power cut, and the new
/// history closes the segment shorter than where that read ended: `late`,
/// put once after the loss and before the close, must reach the reader.
#[test]
fn a_reader_whose_window_ended_inside_a_lost_steps_units_reads_what_the_new_history_writes_there() {
    let mut s = Script::start(Script::config(false, 64, true, 60_000));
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

    let members = s.w.groups[&SRC].clone();
    s.hold = members.iter().copied().collect();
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
    for m in &members {
        s.power_cut(*m);
    }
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

/// Group `SRC`'s warm segments in S3 (keys under the home DC).
fn src_segments(w: &KvWorld) -> BTreeSet<String> {
    let prefix = format!("1/{}/warm/", SRC.0);
    w.s3.range(prefix.clone()..).take_while(|(k, _)| k.starts_with(&prefix)).map(|(k, _)| k.clone()).collect()
}

/// Periodic sync with a snapshot every 2 s: each snapshot first closes the
/// open warm segment, and two voters then lose the window those closes
/// are in. A close written with its own sync before a syncfs made its log
/// entries durable outlived them, and was uploaded and fetched by the
/// third member: the history after the loss closed a shorter segment
/// under the same name, refused as stale on every member, which then
/// stopped at each start (before closes waited: the group never served
/// again). A longer one would have been refused by S3 (uploads are
/// create-only: an alarm, never verified, no trim again). A close now
/// waits for a syncfs issued after it was applied, so no segment of the
/// window is closed or reaches S3, and after the loss the group serves
/// and trims its log.
#[test]
fn a_warm_segment_closed_in_a_lost_window_never_reaches_s3() {
    let mut s = Script::build(false, 8, false, 2_000);
    assert!(s.until(30_000, |w| w.bootstrapped() && Script::leader(w, SRC).is_some()), "no cluster");
    let k = *s.w.keys().iter().find(|k| s.w.home_of(**k) == DcId(1)).expect("a DC1 key");
    let put = |s: &mut Script, value: u64| match s.ask(KvRequest::Put { key: k, value, if_version: None }) {
        Some(KvReply::Done { version }) => version,
        other => panic!("put: {other:?}"),
    };
    put(&mut s, 1);
    s.run_ms(3_000);
    let l = Script::leader(&s.w, SRC).expect("a leader");
    let voters = s.w.groups[&SRC].clone();
    let away = *voters.iter().find(|i| **i != l).expect("a follower");
    let pair: Vec<usize> = voters.iter().copied().filter(|i| *i != away).collect();
    s.isolate(away);
    s.hold = pair.iter().copied().collect();
    let before = src_segments(&s.w);
    for _ in 0..2 {
        put(&mut s, 1);
    }
    // Long enough for snapshots, and their closes, in the window.
    s.run_ms(5_000);
    let uploaded: Vec<String> = src_segments(&s.w).difference(&before).cloned().collect();
    assert!(uploaded.is_empty(), "segments of the window reached S3: {uploaded:?}");
    for i in &pair {
        s.power_cut(*i);
    }
    s.release();
    s.heal();
    assert!(s.until(120_000, |w| Script::leader(w, SRC).is_some()), "no serving leader after the power cut");
    let trimmed_at = |w: &KvWorld| Script::leader(w, SRC).and_then(|l| w.nodes[l].machine.as_ref()?.group_status(SRC)).map_or(0, |st| st.first_index.0);
    let first = trimmed_at(&s.w);
    put(&mut s, 2);
    assert!(s.until(60_000, |w| trimmed_at(w) > first), "the log is never trimmed again (first index {first})");
    let alarms: Vec<&String> = s.w.history.notes.iter().filter(|n| n.contains("ALARM") || n.contains("fatal error")).collect();
    assert!(alarms.is_empty(), "{alarms:?}");
}

/// Periodic sync: two voters lose a window in which slices were appended
/// to the open warm segment, and the page cache had written those appends
/// back but not the log's. The history after the loss closes that segment
/// shorter than its file: the file holds bytes of the lost history past
/// its end. It is removed and the member stops once; its next start
/// replays the segment into a new file (before, it was refused as stale
/// at every start and the log never trimmed again). The group serves and
/// trims.
#[test]
fn a_segment_file_longer_than_its_close_is_rewritten_after_one_stop() {
    let mut s = Script::start(Script::config(false, 8, false, 5_000));
    assert!(s.until(30_000, |w| w.bootstrapped() && Script::leader(w, SRC).is_some()), "no cluster");
    let dc1: Vec<Key> = s.w.keys().into_iter().filter(|k| s.w.home_of(*k) == DcId(1)).collect();
    let put = |s: &mut Script, key: Key| assert!(matches!(s.ask(KvRequest::Put { key, value: 1, if_version: None }), Some(KvReply::Done { .. })));
    put(&mut s, dc1[0]);
    // Just after a snapshot, a slice opens a segment and a syncfs makes
    // it durable; the window's slices go to it before the next close.
    let snaps = |w: &KvWorld| w.s3.keys().filter(|k| k.starts_with(&format!("1/{}/snap/", SRC.0))).count();
    let n = snaps(&s.w);
    assert!(s.until(10_000, |w| snaps(w) > n), "no snapshot");
    put(&mut s, dc1[1]);
    s.run_ms(2_500);
    let l = Script::leader(&s.w, SRC).expect("a leader");
    let members = s.w.groups[&SRC].clone();
    s.hold = members.iter().copied().collect();
    for k in &dc1 {
        put(&mut s, *k);
    }
    s.run_ms(1_500);
    // Every voter loses the window; the leader's file system had written
    // its warm segment appends back.
    s.w.nodes[l].disk.power_loss_keeping(|p| p.starts_with("warm/"), &mut Zeros);
    s.w.crash(l, true);
    for m in members.iter().filter(|m| **m != l) {
        s.power_cut(*m);
    }
    s.release();
    s.heal();
    // Only the old leader wrote the warm segment, so only its file holds
    // the lost appends: it must lead again to meet it.
    let stopped = |w: &KvWorld| w.history.notes.iter().any(|n| n.contains("fatal error"));
    assert!(s.until(120_000, |w| Script::leader(w, SRC).is_some()), "no leader after the power cut");
    if let Some(other) = Script::leader(&s.w, SRC).filter(|i| *i != l) {
        let to = s.w.nodes[l].config.node;
        let t = s.w.add_task(plinth_core::control::Admin::TransferLeader { group: SRC, to }, vec![other], false, false);
        assert!(s.until(30_000, |w| w.task_done(t) || stopped(w)), "leadership did not move to the old leader");
    }
    assert!(s.until(30_000, stopped), "the old leader never met its stale file");
    assert!(s.until(120_000, |w| Script::leader(w, SRC).is_some()), "no serving leader after the stop");
    let trimmed_at = |w: &KvWorld| Script::leader(w, SRC).and_then(|l| w.nodes[l].machine.as_ref()?.group_status(SRC)).map_or(0, |st| st.first_index.0);
    let first = trimmed_at(&s.w);
    put(&mut s, dc1[0]);
    assert!(s.until(60_000, |w| trimmed_at(w) > first), "the log is never trimmed again (first index {first})");
    let stops = s.w.history.notes.iter().filter(|n| n.contains("fatal error")).count();
    assert!(stops >= 1, "the window's appends were not past the close: no stale file");
    assert!(Script::leader(&s.w, SRC).is_some(), "{:?}", s.w.history.notes.iter().rev().take(8).collect::<Vec<_>>());
}

/// The leader's log first index of `g` (where it trimmed to), 0 if none.
fn trimmed_at(w: &KvWorld, g: GroupId) -> u64 {
    Script::leader(w, g).and_then(|l| w.nodes[l].machine.as_ref()?.group_status(g)).map_or(0, |st| st.first_index.0)
}

/// The helper refuses every upload for a while, as with its queue full
/// (an engine restart re-announcing many groups' segments, say). Nothing
/// reconnects the helper's link. The refused segments and snapshots are
/// sent again on the engine's timer, so once the queue has room the log
/// is trimmed again (before, they were sent again only after the next
/// helper hello, and the log was never trimmed until a reconnect).
#[test]
fn an_upload_refused_for_a_full_queue_is_sent_again_without_a_reconnect() {
    for voters in [plinth_core::config::Voters::ONE, plinth_core::config::Voters::THREE] {
        let mut s = Script::start(SimConfig { voters, ..Script::config(true, 8, false, 2_000) });
        assert!(s.until(30_000, |w| w.bootstrapped() && Script::leader(w, SRC).is_some()), "no cluster");
        let k = *s.w.keys().iter().find(|k| s.w.home_of(**k) == DcId(1)).expect("a DC1 key");
        let put = |s: &mut Script| assert!(matches!(s.ask(KvRequest::Put { key: k, value: 1, if_version: None }), Some(KvReply::Done { .. })));
        put(&mut s);
        s.w.cfg.upload_refusals = 1.0;
        for _ in 0..4 {
            put(&mut s);
            s.run_ms(1_500);
        }
        let refused = s.w.history.notes.iter().filter(|n| n.contains("upload queue full")).count();
        assert!(refused > 0, "nothing was refused");
        s.w.cfg.upload_refusals = 0.0;
        let first = trimmed_at(&s.w, SRC);
        put(&mut s);
        assert!(s.until(60_000, |w| trimmed_at(w, SRC) > first), "{voters:?}: the log is never trimmed again (first index {first}, {refused} refused)");
    }
}

/// Group `SRC`'s keys in S3 (snapshots, segments, exports).
fn src_keys(w: &KvWorld) -> BTreeSet<String> {
    let prefix = format!("1/{}/", SRC.0);
    w.s3.range(prefix.clone()..).take_while(|(k, _)| k.starts_with(&prefix)).map(|(k, _)| k.clone()).collect()
}

/// Node `i`'s local snapshot files and warm segments of `SRC`.
fn local_objects(w: &KvWorld, i: usize) -> BTreeSet<String> {
    let disk = &w.nodes[i].disk;
    let list = |dir: String| disk.list(&dir).unwrap_or_default().into_iter().map(move |f| format!("{dir}/{f}"));
    list(format!("snap/{}", SRC.0)).chain(list(format!("warm/{}", SRC.0))).collect()
}

/// Group `SRC`'s warm segment keys in S3 with their bytes.
fn src_segment_bytes(w: &KvWorld) -> BTreeMap<String, Vec<u8>> {
    let prefix = format!("1/{}/warm/", SRC.0);
    w.s3.range(prefix.clone()..).take_while(|(k, _)| k.starts_with(&prefix)).map(|(k, v)| (k.clone(), v.clone())).collect()
}

/// What `lost_history_run` saw.
struct LostHistory {
    script: Script,
    /// The old leader, whose history the group gave up.
    old: usize,
    /// Segments its helper uploaded in the window, with their bytes.
    uploaded: BTreeMap<String, Vec<u8>>,
    /// Its local snapshot files and warm segments written in the window,
    /// with their bytes.
    old_window: BTreeMap<String, Vec<u8>>,
}

/// Periodic sync, snapshot (and warm close) every 2 s: the leader's
/// syncfs lands, so its segments of the window close and are uploaded;
/// both followers hold theirs and lose power together, and the leader is
/// cut off. The followers' lost-tail guards give up (`tail_unguarded`)
/// and they elect each other: the group's history after the loss writes
/// other entries at the window's indexes. Then the old leader comes back.
fn lost_history_run(feed: bool) -> LostHistory {
    let mut s = Script::build(false, 8, feed, 2_000);
    assert!(s.until(30_000, |w| w.bootstrapped() && Script::leader(w, SRC).is_some()), "no cluster");
    let dc1: Vec<Key> = s.w.keys().into_iter().filter(|k| s.w.home_of(*k) == DcId(1)).collect();
    let put = |s: &mut Script, key: Key, value: u64| match s.ask(KvRequest::Put { key, value, if_version: None }) {
        Some(KvReply::Done { .. }) => {}
        other => panic!("put: {other:?}"),
    };
    put(&mut s, dc1[0], 1);
    s.run_ms(3_000);
    let old = Script::leader(&s.w, SRC).expect("a leader");
    let followers: Vec<usize> = s.w.groups[&SRC].iter().copied().filter(|i| *i != old).collect();
    s.hold = followers.iter().copied().collect();
    let before = src_segment_bytes(&s.w);
    let (keys_before, local_before) = (src_keys(&s.w), followers.iter().map(|i| local_objects(&s.w, *i)).collect::<Vec<_>>());
    let old_before = local_objects(&s.w, old);
    for (n, k) in dc1.iter().enumerate() {
        put(&mut s, *k, 10 + n as u64);
        s.run_ms(700);
    }
    // Every write of the window's log entries is done by now.
    let written = s.w.nodes[old].disk.syncfs_mark();
    s.run_ms(5_000);
    // The premise: the leader's syncfs landed after the window's writes,
    // so the window is durable on it alone, and nothing of the window is
    // in S3 or on the followers' disks.
    assert!(s.landed.get(&old).copied().unwrap_or(0) >= written, "the leader's syncfs did not land after the window's writes");
    let uploaded: BTreeMap<String, Vec<u8>> = src_segment_bytes(&s.w).into_iter().filter(|(k, _)| !before.contains_key(k)).collect();
    let new_keys: Vec<String> = src_keys(&s.w).difference(&keys_before).cloned().collect();
    assert!(new_keys.is_empty(), "objects of the window reached S3: {new_keys:?}");
    let old_window: BTreeMap<String, Vec<u8>> =
        local_objects(&s.w, old).difference(&old_before).filter_map(|p| Some((p.clone(), s.w.nodes[old].disk.read_path(p)?))).collect();
    s.isolate(old);
    for i in &followers {
        s.power_cut(*i);
    }
    for (i, was) in followers.iter().zip(&local_before) {
        let new: Vec<String> = local_objects(&s.w, *i).difference(was).cloned().collect();
        assert!(new.is_empty(), "objects of the window on node {}'s disk: {new:?}", i + 1);
    }
    s.release();
    let status = |w: &KvWorld| followers.iter().map(|i| w.nodes[*i].machine.as_ref().and_then(|m| m.group_status(SRC))).collect::<Vec<_>>();
    assert!(s.until(120_000, |w| Script::leader(w, SRC).is_some_and(|l| l != old)), "the followers never served: {:?}", status(&s.w));
    let unguarded: u32 = status(&s.w).iter().flatten().map(|st| st.tail_unguarded).sum();
    assert!(unguarded >= 1, "no lost-tail guard gave up: {:?}", status(&s.w));
    // The history after the loss writes over the window's indexes and
    // closes its segments, some under the names of the uploaded ones.
    for (n, k) in dc1.iter().enumerate() {
        put(&mut s, *k, 100 + n as u64);
        s.run_ms(700);
    }
    s.run_ms(5_000);
    s.heal();
    LostHistory { script: s, old, uploaded, old_window }
}

/// The 3-voter `tail_unguarded` case: the old leader's segments of the
/// lost window are in S3 when the group's history after the loss closes
/// segments of the same names. Self-healing: no create-only alarm, the
/// log is trimmed again, the old leader rejoins without stopping again
/// and again, and S3 serves the group's current history under each name.
#[test]
fn a_segment_of_a_lost_history_in_s3_never_stops_the_trims() {
    let LostHistory { script: mut s, old, uploaded, .. } = lost_history_run(false);
    let first = trimmed_at(&s.w, SRC);
    let k = *s.w.keys().iter().find(|k| s.w.home_of(**k) == DcId(1)).expect("a DC1 key");
    assert!(matches!(s.ask(KvRequest::Put { key: k, value: 7, if_version: None }), Some(KvReply::Done { .. })));
    assert!(s.until(60_000, |w| trimmed_at(w, SRC) > first), "the log is never trimmed again (first index {first})");
    s.run_ms(10_000);
    let alarms: Vec<&String> = s.w.history.notes.iter().filter(|n| n.contains("ALARM")).collect();
    assert!(alarms.is_empty(), "{alarms:?}");
    let stops = s.w.history.notes.iter().filter(|n| n.contains("fatal error")).count();
    assert!(stops <= 1, "{stops} stops");
    assert!(s.w.nodes[old].machine.as_ref().is_some_and(|m| m.group_status(SRC).is_some()), "the old leader never rejoined");
    // S3 serves no segment of the lost history, and reads give the
    // history after the loss.
    let lost: Vec<&String> = uploaded.iter().filter(|(k, v)| s.w.s3.get(*k) == Some(*v)).map(|(k, _)| k).collect();
    assert!(lost.is_empty(), "segments of the lost history still in S3: {lost:?}");
    let dc1: Vec<Key> = s.w.keys().into_iter().filter(|k| s.w.home_of(*k) == DcId(1)).collect();
    for (n, key) in dc1.iter().enumerate().skip(1) {
        match s.ask(KvRequest::Get { key: *key }) {
            Some(KvReply::Value { value, .. }) => assert_eq!(value, 100 + n as u64, "{key:?}"),
            other => panic!("read of {key:?}: {other:?}"),
        }
    }
}

/// The highest snapshot index of `SRC` in S3, 0 if none.
fn newest_snapshot_in_s3(w: &KvWorld) -> u64 {
    let prefix = format!("1/{}/snap/", SRC.0);
    src_keys(w).iter().filter_map(|k| k.strip_prefix(&prefix)?.parse().ok()).max().unwrap_or(0)
}

/// Periodic sync, three voters: one follower's syncfs never lands, so
/// it never reports its log durable. The leader and the other follower
/// make a quorum: snapshots still reach S3 and the log is trimmed.
#[test]
fn one_voter_that_never_reports_does_not_stop_the_uploads() {
    let mut s = Script::build(false, 8, false, 2_000);
    assert!(s.until(30_000, |w| w.bootstrapped() && Script::leader(w, SRC).is_some()), "no cluster");
    let leader = Script::leader(&s.w, SRC).expect("a leader");
    let silent = s.w.groups[&SRC].iter().copied().find(|i| *i != leader).expect("a follower");
    s.hold = BTreeSet::from([silent]);
    let k = *s.w.keys().iter().find(|k| s.w.home_of(**k) == DcId(1)).expect("a DC1 key");
    assert!(matches!(s.ask(KvRequest::Put { key: k, value: 1, if_version: None }), Some(KvReply::Done { .. })));
    let applied = s.w.nodes[leader].machine.as_ref().and_then(|m| m.group_status(SRC)).map_or(0, |st| st.applied.0);
    assert!(s.until(30_000, |w| newest_snapshot_in_s3(w) >= applied), "no snapshot past {applied} in S3");
    let first = trimmed_at(&s.w, SRC);
    assert!(matches!(s.ask(KvRequest::Put { key: k, value: 2, if_version: None }), Some(KvReply::Done { .. })));
    assert!(s.until(30_000, |w| trimmed_at(w, SRC) > first), "the log is never trimmed (first index {first})");
    assert!(!s.held.is_empty(), "the follower's syncfs landed");
    assert_eq!(Script::leader(&s.w, SRC), Some(leader));
}

/// Periodic sync, three voters: the durable reports of a write are lost
/// with their links, and the group then stays idle. Each follower
/// reports again once its link to the leader is up, so the snapshot
/// that waited for them lands without another write.
#[test]
fn a_report_lost_with_its_link_is_sent_again_and_an_idle_group_still_snapshots() {
    let mut s = Script::build(false, 8, false, 2_000);
    assert!(s.until(30_000, |w| w.bootstrapped() && Script::leader(w, SRC).is_some()), "no cluster");
    let leader = Script::leader(&s.w, SRC).expect("a leader");
    let k = *s.w.keys().iter().find(|k| s.w.home_of(**k) == DcId(1)).expect("a DC1 key");
    assert!(matches!(s.ask(KvRequest::Put { key: k, value: 1, if_version: None }), Some(KvReply::Done { .. })));
    s.run_ms(3_000);
    s.lose_reports_to = Some(leader);
    assert!(matches!(s.ask(KvRequest::Put { key: k, value: 2, if_version: None }), Some(KvReply::Done { .. })));
    let applied = s.w.nodes[leader].machine.as_ref().and_then(|m| m.group_status(SRC)).map_or(0, |st| st.applied.0);
    // Past a snapshot interval: its closing slice is written and
    // reported, and those reports are lost too.
    s.run_ms(5_000);
    assert!(newest_snapshot_in_s3(&s.w) < applied, "a snapshot past {applied} reached S3 without the reports ({} lost): {:?}", s.reports_lost, src_keys(&s.w));
    assert!(s.reports_lost >= 2, "{} reports lost", s.reports_lost);
    s.lose_reports_to = None;
    let ops = s.w.history.ops.len();
    assert!(s.until(30_000, |w| newest_snapshot_in_s3(w) >= applied), "no snapshot past {applied} in S3 (newest {})", newest_snapshot_in_s3(&s.w));
    assert_eq!(s.w.history.ops.len(), ops, "no client write meanwhile");
    assert_eq!(Script::leader(&s.w, SRC), Some(leader), "the same leadership");
}

/// The old leader of `lost_history_run` rejoins and then leads again,
/// past the window: what it wrote of the lost history on its own disk
/// (its open segment, a snapshot that never went in place) is never
/// loaded or served. It reads the history after the loss, and every
/// closed segment of `SRC` on its disk is the one S3 has.
#[test]
fn the_old_leader_leads_again_without_its_lost_history() {
    let LostHistory { script: mut s, old, old_window, .. } = lost_history_run(false);
    let dc1: Vec<Key> = s.w.keys().into_iter().filter(|k| s.w.home_of(*k) == DcId(1)).collect();
    s.run_ms(5_000);
    for _ in 0..6 {
        match Script::leader(&s.w, SRC) {
            Some(l) if l == old => break,
            Some(l) => {
                s.isolate(l);
                assert!(s.until(60_000, |w| Script::leader(w, SRC).is_some_and(|n| n != l)), "no leader without node {}", l + 1);
                s.heal();
                s.run_ms(3_000);
            }
            None => s.run_ms(1_000),
        }
    }
    assert_eq!(Script::leader(&s.w, SRC), Some(old), "the old leader never led again");
    for (n, key) in dc1.iter().enumerate().skip(1) {
        match s.ask(KvRequest::Get { key: *key }) {
            Some(KvReply::Value { value, .. }) => assert_eq!(value, 100 + n as u64, "{key:?}"),
            other => panic!("read of {key:?}: {other:?}"),
        }
    }
    let k = dc1[0];
    assert!(matches!(s.ask(KvRequest::Put { key: k, value: 7, if_version: None }), Some(KvReply::Done { .. })));
    s.run_ms(10_000);
    let stops = s.w.history.notes.iter().filter(|n| n.contains("fatal error")).count();
    assert!(stops <= 1, "{stops} stops");
    let alarms: Vec<&String> = s.w.history.notes.iter().filter(|n| n.contains("ALARM")).collect();
    assert!(alarms.is_empty(), "{alarms:?}");
    let disk = &s.w.nodes[old].disk;
    let kept: Vec<&String> = old_window.iter().filter(|(p, v)| disk.read_path(p).as_ref() == Some(*v)).map(|(p, _)| p).collect();
    let in_s3 = |p: &str| p.strip_prefix(&format!("warm/{}/", SRC.0)).map(|f| format!("1/{}/warm/{}", SRC.0, f.trim_end_matches(".seg")));
    let differ: Vec<String> = local_objects(&s.w, old)
        .into_iter()
        .filter(|p| p.ends_with(".seg"))
        .filter(|p| in_s3(p).and_then(|k| s.w.s3.get(&k)).is_some_and(|v| disk.read_path(p).as_ref() != Some(v)))
        .collect();
    assert!(differ.is_empty(), "closed segments on the old leader that S3 holds otherwise: {differ:?}; its window's files kept: {kept:?}");
    assert!(kept.is_empty(), "its window's files kept: {kept:?}");
    assert!(newest_snapshot_in_s3(&s.w) > 0);
}

/// Periodic sync, no snapshot: only the leader synced the window; it is
/// cut off while both followers lose power and elect each other, and the
/// new history writes other entries at the window's indexes. The old
/// leader comes back holding the lost entries as committed. It takes the
/// new leader's entries (`Group::lower_lost_commit`,
/// vendor/raft-lost-commit.md), so the group commits with it alone when
/// the other voter is cut off, and it leads with the new history's values
/// (before: it refused every append and the group never committed again).
#[test]
fn a_member_back_with_a_lost_commit_takes_the_leaders_entries() {
    let mut s = Script::build(false, 8, false, 3_600_000);
    assert!(s.until(30_000, |w| w.bootstrapped() && Script::leader(w, SRC).is_some()), "no cluster");
    let dc1: Vec<Key> = s.w.keys().into_iter().filter(|k| s.w.home_of(*k) == DcId(1)).collect();
    let [kept, lost, filler] = dc1[..3] else { panic!("fewer than 3 DC1 keys: {dc1:?}") };
    let put = |s: &mut Script, key: Key, value: u64| assert!(matches!(s.ask(KvRequest::Put { key, value, if_version: None }), Some(KvReply::Done { .. })), "put {value}");
    let get = |s: &mut Script, key: Key| match s.ask(KvRequest::Get { key }) {
        Some(KvReply::Value { value, .. }) => value,
        other => panic!("read of {key:?}: {other:?}"),
    };
    put(&mut s, kept, 1);
    s.run_ms(1_000);
    let old = Script::leader(&s.w, SRC).expect("a leader");
    let followers: Vec<usize> = s.w.groups[&SRC].iter().copied().filter(|i| *i != old).collect();
    s.hold = followers.iter().copied().collect();
    for value in 10..13 {
        put(&mut s, lost, value);
    }
    s.run_ms(1_000);
    let status = |w: &KvWorld, i: usize| w.nodes[i].machine.as_ref().and_then(|m| m.group_status(SRC)).expect("a status");
    let window = status(&s.w, old).commit;
    s.isolate(old);
    for i in &followers {
        s.power_cut(*i);
    }
    s.release();
    assert!(s.until(120_000, |w| Script::leader(w, SRC).is_some_and(|l| l != old)), "the followers never served");
    for value in 100..110 {
        put(&mut s, filler, value);
    }
    let new = Script::leader(&s.w, SRC).expect("a leader");
    let st = status(&s.w, new);
    assert!(st.first_index <= window && st.commit > window, "the new history's log must cover the window's end {window:?}: {st:?}");
    // The old leader is back; from here on every commit needs it.
    let other = *followers.iter().find(|i| **i != new).expect("the other follower");
    s.heal();
    s.isolate(other);
    put(&mut s, kept, 2);
    // It leads with the new history alone.
    let to = s.w.nodes[old].config.node;
    let t = s.w.add_task(plinth_core::control::Admin::TransferLeader { group: SRC, to }, vec![new], false, false);
    assert!(s.until(30_000, |w| w.task_done(t) && Script::leader(w, SRC) == Some(old)), "the old leader never led again");
    assert_eq!((get(&mut s, kept), get(&mut s, lost), get(&mut s, filler)), (2, 0, 109));
    let stops = s.w.history.notes.iter().filter(|n| n.contains("fatal error")).count();
    assert_eq!(stops, 0, "a member stopped");
}

/// Sim seed 83704342: as above, and a membership change is among the lost
/// entries the old leader applied. It goes back to the members before it
/// with the rest (before: it stopped its process, with every other group on
/// it, again after each restart). The change is then done a second time, at
/// an index the old leader had applied before it restarted: it takes that
/// one too.
#[test]
fn a_member_back_with_a_lost_membership_change_goes_back_before_it() {
    use plinth_core::control::Admin;
    let mut s = Script::build(false, 8, false, 3_600_000);
    assert!(s.until(30_000, |w| w.bootstrapped() && Script::leader(w, SRC).is_some()), "no cluster");
    let k = *s.w.keys().iter().find(|k| s.w.home_of(**k) == DcId(1)).expect("a DC1 key");
    let put = |s: &mut Script, value: u64| assert!(matches!(s.ask(KvRequest::Put { key: k, value, if_version: None }), Some(KvReply::Done { .. })), "put {value}");
    let members = |w: &KvWorld, i: usize| w.nodes[i].machine.as_ref().map(|m| m.debug_members(SRC)).unwrap_or_default();
    put(&mut s, 1);
    s.run_ms(1_000);
    let old = Script::leader(&s.w, SRC).expect("a leader");
    let voters = s.w.groups[&SRC].clone();
    let followers: Vec<usize> = voters.iter().copied().filter(|i| *i != old).collect();
    let node = |s: &Script, i: usize| s.w.nodes[i].config.node;
    let (all, kept) = (members(&s.w, old), vec![node(&s, old), node(&s, followers[0])]);
    assert_eq!(all.len(), 3);
    let same = |a: &[NodeId], b: &[NodeId]| a.len() == b.len() && a.iter().all(|n| b.contains(n));
    s.hold = followers.iter().copied().collect();
    for value in 10..20 {
        put(&mut s, value);
    }
    // A follower that applied it would have it on its disk: they never hear
    // that it is committed.
    let raft = |w: &KvWorld| w.nodes[old].machine.as_ref().and_then(|m| m.debug_raft().into_iter().find(|(g, _)| *g == SRC)).map(|(_, v)| (v.commit, v.last_index));
    s.run_ms(1_000);
    let before = raft(&s.w).expect("the leader's log");
    assert_eq!(before.0, before.1, "a quiet group");
    let change = s.w.add_task(Admin::ChangeMembers { group: SRC, voters: kept.clone(), learners: vec![] }, voters.clone(), false, false);
    assert!(s.until(5_000, |w| raft(w).is_some_and(|r| r.0 > before.0)), "the change was not committed");
    s.isolate(old);
    s.run_ms(100);
    assert!(same(&members(&s.w, old), &kept), "the change was not applied");
    assert!(followers.iter().all(|i| members(&s.w, *i).len() == 3), "a follower applied it too");
    assert!(!s.w.task_done(change), "answered done while only the leader held it");
    s.w.crash(old, false);
    for i in &followers {
        s.power_cut(*i);
    }
    s.release();
    assert!(s.until(120_000, |w| Script::leader(w, SRC).is_some_and(|l| l != old)), "the followers never served");
    assert!(same(&members(&s.w, old), &kept), "the old leader is back with the change");
    s.heal();
    // The member to be removed may be the one elected: a leader stays a
    // voter, so it hands over first.
    s.w.add_task(Admin::TransferLeader { group: SRC, to: kept[1] }, voters.clone(), false, false);
    assert!(s.until(60_000, |w| w.task_done(change)), "the change was never done again");
    put(&mut s, 2);
    assert!(s.until(10_000, |w| same(&members(w, old), &kept) && same(&members(w, followers[0]), &kept)), "{:?}", members(&s.w, old));
    let stops = s.w.history.notes.iter().filter(|n| n.contains("fatal error")).count();
    assert_eq!(stops, 0, "a member stopped");
}

/// Periodic sync: an admin step the leader applied and synced, while both
/// followers' syncfs are held, is not answered "done": a quorum does not
/// hold it yet. Then the window is lost (the leader cut off, both
/// followers lose power) and the followers go on without it. The helper,
/// never told it was done, sends it again to the new leader: a home move
/// aborted with this `Unfreeze` ends with the key served, not frozen at
/// its source forever.
#[test]
fn an_admin_step_is_answered_only_once_a_quorum_holds_it() {
    use plinth_core::control::Admin;
    use plinth_core::MoveUnit;
    let mut s = Script::build(false, 8, false, 3_600_000);
    assert!(s.until(30_000, |w| w.bootstrapped() && Script::leader(w, SRC).is_some()), "no cluster");
    let k = *s.w.keys().iter().find(|k| s.w.home_of(**k) == DcId(1)).expect("a DC1 key");
    let l = Script::leader(&s.w, SRC).expect("a leader");
    let voters = s.w.groups[&SRC].clone();
    let followers: Vec<usize> = voters.iter().copied().filter(|i| *i != l).collect();
    let freeze = s.w.add_task(Admin::Freeze { group: SRC, unit: MoveUnit::Key(k), epoch: 1 }, voters.clone(), false, false);
    assert!(s.until(10_000, |w| w.task_done(freeze)), "the freeze was not done");
    s.hold = followers.iter().copied().collect();
    let synced = s.landed.get(&l).copied().unwrap_or(0);
    let unfreeze = s.w.add_task(Admin::Unfreeze { group: SRC, unit: MoveUnit::Key(k), epoch: 1 }, voters.clone(), false, false);
    let answered = s.until(3_000, |w| w.task_done(unfreeze));
    assert!(s.landed.get(&l).copied().unwrap_or(0) > synced, "the leader's syncfs landed");
    assert!(!answered, "answered done while only the leader held it");
    s.isolate(l);
    for f in &followers {
        s.power_cut(*f);
    }
    s.release();
    assert!(s.until(120_000, |w| Script::leader(w, SRC).is_some_and(|n| n != l)), "no leader without the old one");
    s.heal();
    assert!(s.until(60_000, |w| w.task_done(unfreeze)), "the step was never done again");
    assert!(matches!(s.ask(KvRequest::Put { key: k, value: 9, if_version: None }), Some(KvReply::Done { .. })), "the key is not served");
}

/// A voter is removed and gone for good; then the leader loses power. The
/// other voter is intact, and the restarted leader's vote is weak, so an
/// election needs every vote, and the lost-tail guard also waits for the
/// member the newest change removed while the log holds the configuration
/// before it (vendor/raft-lost-tail.md, rule 8). The leader snapshots at
/// once after the removal applies (an empty batch puts the snapshot past
/// it in an idle group) and compacts past it, so the two elect a
/// leader within seconds, not after `lost_tail_alone_ms` (10 min); no
/// snapshot is due by the interval (10 min) in these runs. With
/// `hand_over`, leadership moves to the other kept voter right after the
/// removal: the new leader snapshots at once too. With `tail_lost`, the
/// power cut takes a write only the leader had not synced, so only the
/// other voter can win: its own list emptied at the compaction.
fn removed_member_gone_for_good(hand_over: bool, tail_lost: bool) {
    use plinth_core::control::Admin;
    let mut s = Script::start(Script::config(false, 8, false, 600_000));
    assert!(s.until(30_000, |w| w.bootstrapped() && Script::leader(w, SRC).is_some()), "no cluster");
    let k = *s.w.keys().iter().find(|k| s.w.home_of(**k) == DcId(1)).expect("a DC1 key");
    assert!(matches!(s.ask(KvRequest::Put { key: k, value: 1, if_version: None }), Some(KvReply::Done { .. })));
    let l = Script::leader(&s.w, SRC).expect("a leader");
    let members = s.w.groups[&SRC].clone();
    let gone = *members.iter().find(|m| **m != l).expect("a follower");
    let kept: Vec<usize> = members.iter().copied().filter(|m| *m != gone).collect();
    let ids: Vec<NodeId> = kept.iter().map(|i| s.w.nodes[*i].config.node).collect();
    let change = s.w.add_task(Admin::ChangeMembers { group: SRC, voters: ids, learners: vec![] }, kept.clone(), false, false);
    assert!(s.until(10_000, |w| w.task_done(change)), "the removal was not done");
    let status = |w: &KvWorld, i: usize| w.nodes[i].machine.as_ref().and_then(|m| m.group_status(SRC));
    // The removal is committed at or below this.
    let removal = status(&s.w, l).expect("the leader's status").commit.0;
    s.w.groups.insert(SRC, kept.clone());
    s.w.crash(gone, false);
    s.w.queue.retain(|Reverse(e)| !matches!(e.event, Event::Restart { node } if node == gone));
    if hand_over {
        let other = *kept.iter().find(|i| **i != l).expect("the other kept voter");
        let to = s.w.nodes[other].config.node;
        let t = s.w.add_task(Admin::TransferLeader { group: SRC, to }, vec![l], false, false);
        assert!(s.until(5_000, |w| w.task_done(t) && Script::leader(w, SRC) == Some(other)), "no handover");
    }
    // Room for the snapshot, its upload and the trim: the log of each
    // kept voter is compacted past the removal (no write since).
    s.run_ms(5_000);
    for i in &kept {
        let first = status(&s.w, *i).expect("a kept voter's status").first_index.0;
        assert!(first > removal, "node {}: first index {first}, the removal at or below {removal}", i + 1);
    }
    let l = Script::leader(&s.w, SRC).expect("a leader");
    let ops = s.w.history.ops.len();
    if tail_lost {
        s.hold = [l].into();
        s.w.start_op(0, KvRequest::Put { key: k, value: 2, if_version: None }, false, crate::OP_DEADLINE);
        s.run_ms(300);
    }
    s.power_cut(l);
    s.release();
    assert!(s.until(20_000, |w| Script::leader(w, SRC).is_some()), "no leader 20 s after the power cut");
    if tail_lost {
        assert!(s.until(30_000, |w| w.history.ops.len() > ops), "the held write was never answered");
        let survivor = *kept.iter().find(|i| **i != l).expect("the other kept voter");
        assert_eq!(Script::leader(&s.w, SRC), Some(survivor), "only the voter holding the write can win");
    }
    assert!(matches!(s.ask(KvRequest::Put { key: k, value: 3, if_version: None }), Some(KvReply::Done { .. })));
}

#[test]
fn a_removed_member_gone_for_good_does_not_hold_up_an_election() {
    removed_member_gone_for_good(false, false);
}

#[test]
fn a_removed_member_gone_for_good_does_not_hold_up_an_election_after_a_handover() {
    removed_member_gone_for_good(true, false);
}

#[test]
fn a_removed_member_gone_for_good_does_not_hold_up_the_voter_holding_the_tail() {
    removed_member_gone_for_good(false, true);
}

/// Sim seed 721706176: a group of two voters gets a third, nothing is written
/// after that, and all three lose power; the leader is gone for good. The other
/// two know that there are three voters, not only that a change to that is in
/// their logs: a change is on the disk as soon as it is applied. Else the old
/// voter needs the vote of the one that is gone, the new one waits to be made a
/// voter, and no leader ever comes.
#[test]
fn voters_that_lose_power_after_a_change_know_who_the_voters_are() {
    use plinth_core::control::Admin;
    for sync_on_commit in [true, false] {
        let cfg = SimConfig { nodes: 4, ..Script::config(sync_on_commit, 8, false, 600_000) };
        let mut s = Script::start(cfg);
        assert!(s.until(30_000, |w| w.bootstrapped() && Script::leader(w, SRC).is_some()), "no cluster");
        let k = *s.w.keys().iter().find(|k| s.w.home_of(**k) == DcId(1)).expect("a DC1 key");
        assert!(matches!(s.ask(KvRequest::Put { key: k, value: 1, if_version: None }), Some(KvReply::Done { .. })));
        let l = Script::leader(&s.w, SRC).expect("a leader");
        let three = s.w.groups[&SRC].clone();
        let leaves = *three.iter().find(|m| **m != l).expect("a follower");
        let two: Vec<usize> = three.iter().copied().filter(|m| *m != leaves).collect();
        let comes = (0..4).find(|i| !three.contains(i)).expect("a server without a copy");
        let new = [two[0], two[1], comes];
        let ids = |s: &Script, of: &[usize]| -> Vec<NodeId> { of.iter().map(|i| s.w.nodes[*i].config.node).collect() };
        let steps = [
            (Admin::ChangeMembers { group: SRC, voters: ids(&s, &two), learners: vec![] }, two.clone()),
            (Admin::CreateGroup { group: SRC, voters: ids(&s, &two), learners: ids(&s, &[comes]) }, vec![comes]),
            (Admin::ChangeMembers { group: SRC, voters: ids(&s, &two), learners: ids(&s, &[comes]) }, two.clone()),
            (Admin::ChangeMembers { group: SRC, voters: ids(&s, &new), learners: vec![] }, two.clone()),
        ];
        for (n, (step, at)) in steps.into_iter().enumerate() {
            if n == 3 {
                // Its log has no sync left to do for a new member.
                s.w.crash(comes, false);
                s.run_ms(5_000);
            }
            let t = s.w.add_task(step, at, false, false);
            assert!(s.until(10_000, |w| w.task_done(t)), "step {n} was not done");
            if n < 3 {
                // Room for the empty batch, the snapshot and the trim after a
                // removal, and for the new copy, which is no new one any more.
                s.run_ms(5_000);
                assert!(matches!(s.ask(KvRequest::Put { key: k, value: 2, if_version: None }), Some(KvReply::Done { .. })));
            }
            // The followers hear that it is committed.
            s.run_ms(500);
        }
        s.w.groups.insert(SRC, new.to_vec());
        let l = Script::leader(&s.w, SRC).expect("a leader");
        for i in new {
            s.power_cut(i);
        }
        s.w.queue.retain(|Reverse(e)| !matches!(e.event, Event::Restart { node } if node == l));
        assert!(s.until(40_000, |w| Script::leader(w, SRC).is_some()), "no leader with two of three voters there (sync_on_commit={sync_on_commit})");
        assert!(matches!(s.ask(KvRequest::Put { key: k, value: 3, if_version: None }), Some(KvReply::Done { .. })));
    }
}

/// Periodic sync, followers that apply. A leader is cut off with a window
/// that its followers hold but have not synced; they lose it in a power
/// loss, elect one of them, and other entries take the window's indexes.
/// The old leader hears the new one before the first append reaches it
/// (small frames go before appends), its copy still holding the window: it
/// answers no read from that copy.
#[test]
fn a_member_back_from_a_lost_window_answers_no_read_from_it() {
    use plinth_core::config::FollowerApply;
    let mut s = Script::start(SimConfig { followers: Some(FollowerApply::Full), ..Script::config(false, 2, false, 3_600_000) });
    assert!(s.until(30_000, |w| w.bootstrapped() && Script::leader(w, SRC).is_some()), "no cluster");
    let k = s.w.keys().into_iter().find(|k| s.w.home_of(*k) == DcId(1)).expect("a DC1 key");
    let put = |s: &mut Script, value: u64| match s.ask(KvRequest::Put { key: k, value, if_version: None }) {
        Some(KvReply::Done { version }) => version,
        other => panic!("put: {other:?}"),
    };
    put(&mut s, 1);
    s.run_ms(5_000);
    let old = Script::leader(&s.w, SRC).expect("a leader");
    let others: Vec<usize> = s.w.groups[&SRC].iter().copied().filter(|i| *i != old).collect();
    s.hold = others.iter().copied().collect();
    for n in 0..40 {
        put(&mut s, 1_000 + n);
    }
    s.isolate(old);
    for i in &others {
        s.power_cut(*i);
    }
    s.release();
    assert!(s.until(120_000, |w| Script::leader(w, SRC).is_some_and(|l| l != old)), "the others never served");
    let version = put(&mut s, 7);
    assert!(version < 41, "the window was not lost: version {version}");
    let status = |w: &KvWorld, i: usize| w.nodes[i].machine.as_ref().and_then(|m| m.group_status(SRC)).expect("a status");
    let new = Script::leader(&s.w, SRC).expect("a leader");
    let (theirs, ours) = (status(&s.w, new), status(&s.w, old));
    assert!(ours.applies && ours.applied > theirs.commit, "the old leader's copy holds the window past the new commit: {ours:?} {theirs:?}");
    // Reads all along, for longer than the old leader's own links take to
    // come back (they back off up to 5 s).
    s.appends_wait_to = Some(old);
    s.heal();
    let (before, asked) = (s.w.history.ops.len(), 6_000);
    for _ in 0..asked {
        s.w.start_op(0, KvRequest::Get { key: k }, false, crate::OP_DEADLINE);
        s.run_ms(1);
    }
    let there = status(&s.w, old);
    assert!(there.term == theirs.term && there.applies && there.applied == ours.applied, "it hears the new leader, with its copy as it was: {there:?}");
    s.appends_wait_to = None;
    assert!(s.until(30_000, |w| w.history.ops.len() >= before + asked), "reads not answered");
    let stale = s.w.history.ops[before..].iter().filter(|o| !matches!(o.reply, Some(KvReply::Value { value: 7, .. }))).count();
    assert_eq!(stale, 0, "of {asked} reads asked after value 7 was acknowledged, this many saw the lost window");
    // With the new leader's log its copy serves again.
    let served = s.w.follower_reads;
    assert!(s.until(10_000, |w| status(w, old).applies), "no copy at the old leader");
    for _ in 0..100 {
        assert!(matches!(s.ask(KvRequest::Get { key: k }), Some(KvReply::Value { value: 7, .. })));
    }
    assert!(s.w.follower_reads > served, "no follower answers");
}
