//! The relay against real segments (the kv engine's, written by its
//! state) in a scripted S3 and a scripted leader.
//!
//! The leader of these tests answers a position as a leader does: the
//! history check, then a scan of its own segments (local or uploaded),
//! the next segment being the lowest it has. Every guarantee of the S3
//! path has its own test (`red_*`), written against what went wrong
//! before: records of a lost window served, a restored group's old
//! segments read past the restore point, a segment only the leader has
//! skipped, unlanded bytes read.

use crate::relay::{BACKOFF_MAX_MS, BACKOFF_MIN_MS, INFO_REFRESH_MS, S3_JOBS_MAX, S3_WAIT_MS, SETTLE_MS, STUCK_MS};
use crate::{Answer, Config, GroupView, In, Lane, Out, Relay, Upstream};
use plinth_core::cmd::{CoreCmd, MoveCmd, Slice};
use plinth_core::config::Tune;
use plinth_core::feed::{FeedChunk, FeedFrom, FeedInfo, FeedMark, FeedPos, FeedRecords, FeedRewound, RestoredFrom};
use plinth_core::{DcId, GroupId, LogIndex, LogTime, MapEpoch, MoveUnit, NodeId};
use plinth_kvtest::{key, KvCmd, State};
use plinth_node::{scan, Stop};
use plinth_state::feed::{FeedCheck, FeedHistory};
use std::collections::BTreeMap;

const G1: GroupId = GroupId(1);
const G2: GroupId = GroupId(2);
const N1: NodeId = NodeId(1);
const N2: NodeId = NodeId(2);

/// A group's writes: its state and the segments its slices wrote.
struct Writer {
    s: State,
    fx: plinth_state::Effects<plinth_kvtest::Kv>,
    group: GroupId,
    index: u64,
    segs: BTreeMap<LogIndex, Vec<u8>>,
    puts: u64,
}

impl Writer {
    fn new(group: GroupId) -> Self {
        let k = key(1);
        let mut s = State::new(group, DcId(1), &Tune::default());
        let mut fx = plinth_state::Effects::default();
        s.apply(LogIndex(1), 1, LogTime(1), &[KvCmd::Core(CoreCmd::Move(MoveCmd::Activate { unit: MoveUnit::VShard(k.vshard()), epoch: 1 }))], &mut fx);
        s.set_map(MapEpoch(1), &[k.vshard()]);
        Self { s, fx, group, index: 1, segs: BTreeMap::new(), puts: 0 }
    }

    fn apply(&mut self, term: u64, cmds: &[KvCmd]) {
        self.index += 1;
        self.s.apply(LogIndex(self.index), term, LogTime(self.index), cmds, &mut self.fx);
        for f in self.fx.files.drain(..) {
            let name = f.path.rsplit('/').next().and_then(|n| n.strip_suffix(".seg")).expect("a segment");
            let seg = self.segs.entry(LogIndex(name.parse().expect("its index"))).or_default();
            seg.truncate(f.offset as usize);
            seg.extend_from_slice(&f.bytes);
        }
    }

    /// One entry of `n` puts, then a slice (closing its segment if `close`).
    fn step(&mut self, term: u64, n: u64, close: bool) {
        let puts: Vec<KvCmd> = (0..n)
            .map(|_| {
                self.puts += 1;
                KvCmd::Put { key: key(1), value: self.puts, if_version: None }
            })
            .collect();
        self.apply(term, &puts);
        self.apply(term, &[KvCmd::Core(CoreCmd::Slice(Slice { close }))]);
    }

    fn history(&self) -> &FeedHistory {
        self.s.feed_history()
    }

    fn info(&self, stored: u64) -> FeedInfo {
        let h = self.history();
        let term = h.terms().last().map_or(1, |t| t.1);
        FeedInfo { group: self.group, term, applied: self.s.applied(), stored: LogIndex(stored), terms: h.terms().to_vec(), restored: h.restored().to_vec() }
    }
}

/// What the relay is wired to: S3's objects, the leader's own segments
/// and history, and what the relay asked.
struct World {
    s3: BTreeMap<(GroupId, LogIndex), Vec<u8>>,
    /// The leader's segments (its disk and S3), history, applied end.
    leader: BTreeMap<(GroupId, LogIndex), Vec<u8>>,
    history: FeedHistory,
    me: GroupId,
    applied: LogIndex,
    info: FeedInfo,
    reads: Vec<(Lane, Vec<FeedPos>)>,
    fetches: Vec<(GroupId, LogIndex)>,
    lists: Vec<(LogIndex, LogIndex)>,
    /// Tail asks, held as a leader parks them.
    held: Vec<(u64, Vec<FeedFrom>)>,
    /// The time the relay is told (ms).
    now: u64,
}

impl World {
    /// The leader of `w`'s group, with its segments named at or below
    /// `stored` in S3.
    fn of(w: &Writer, stored: u64) -> Self {
        let leader: BTreeMap<_, _> = w.segs.iter().map(|(s, b)| ((w.group, *s), b.clone())).collect();
        let s3 = leader.iter().filter(|((_, s), _)| s.0 <= stored).map(|(k, v)| (*k, v.clone())).collect();
        World {
            s3,
            leader,
            history: w.history().clone(),
            me: w.group,
            applied: w.s.applied(),
            info: w.info(stored),
            reads: Vec::new(),
            fetches: Vec::new(),
            lists: Vec::new(),
            held: Vec::new(),
            now: 0,
        }
    }

    /// The leader's answer for one position.
    fn leader_read(&self, from: &FeedFrom) -> Result<FeedChunk, FeedPos> {
        let mut pos = from.pos;
        match self.history.check(self.me, self.applied, &pos) {
            FeedCheck::Holds => {}
            // Its raft log ends at its applied end: nothing past it is held.
            _ => return Err(self.history.rewind_to(self.me, self.applied, from)),
        }
        let asked = pos.group;
        let src = self.history.source_of(self.me, pos.group).expect("held");
        let held = |m: FeedMark| self.history.term_at(m.index) == Some(m.term);
        let names: Vec<LogIndex> = self.leader.keys().filter(|(g, s)| *g == src.owner && src.below().is_none_or(|b| *s < b)).map(|(_, s)| *s).collect();
        loop {
            if pos.seg == LogIndex(0) {
                match names.first() {
                    Some(s) => pos = FeedPos { seg: *s, offset: 0, ..pos },
                    None => return Ok(hop_or_end(asked, src.hop(pos), pos)),
                }
            }
            let s = scan(&self.leader[&(src.owner, pos.seg)][pos.offset as usize..], pos.offset, pos, src.restore.map(|(s, _)| s), 1 << 20, &held);
            assert!(s.holes.is_empty(), "the kv engine attaches the step's own records");
            let next = s.next;
            match s.stop {
                Stop::Trailer | Stop::Stale if s.records.is_empty() => match names.iter().find(|n| **n > pos.seg) {
                    Some(n) => pos = FeedPos { seg: *n, offset: 0, ..next },
                    None => return Ok(hop_or_end(asked, src.hop(next), next)),
                },
                Stop::Gap { prev } => {
                    let next = FeedPos { group: prev.0, seg: prev.1, offset: 0, last: pos.last };
                    return Ok(FeedChunk { group: asked, records: FeedRecords::new(), next, at_end: false });
                }
                Stop::Restore => return Ok(FeedChunk { group: asked, records: s.into_records(), next: src.hop(next).expect("old group"), at_end: false }),
                stop => return Ok(FeedChunk { group: asked, records: s.into_records(), next, at_end: stop == Stop::WindowEnd }),
            }
        }
    }

    fn leader_answer(&self, from: &[FeedFrom]) -> plinth_wire::FeedAnswer {
        let (mut chunks, mut rewound) = (Vec::new(), Vec::new());
        for f in from {
            match self.leader_read(f) {
                Ok(c) => chunks.push(c),
                Err(to) => rewound.push(FeedRewound { group: f.pos.group, to }),
            }
        }
        (chunks, Vec::new(), rewound)
    }

    /// Carry out the relay's actions until none is left; consumer answers
    /// are returned, tail asks held.
    fn run(&mut self, r: &mut Relay, out: Vec<Out>) -> Vec<(u64, Answer)> {
        let mut answers = Vec::new();
        let mut queue = out;
        let mut rounds = 0;
        while !queue.is_empty() {
            rounds += 1;
            assert!(rounds < 10_000, "the relay asks without end: {queue:?}");
            let mut next = Vec::new();
            for o in queue {
                let input = match o {
                    Out::Answer { conn, answer, .. } => {
                        answers.push((conn, answer));
                        continue;
                    }
                    Out::Info { ask, groups, .. } => {
                        let (mine, others): (Vec<_>, Vec<_>) = groups.into_iter().partition(|g| *g == self.me);
                        let infos = mine.iter().map(|_| self.info.clone()).collect();
                        In::Info { ask, result: Ok((infos, others.into_iter().map(|g| (g, None)).collect())) }
                    }
                    Out::Read { ask, lane, from, wait_ms, .. } => {
                        self.reads.push((lane, from.iter().map(|f| f.pos).collect()));
                        if wait_ms > 0 {
                            self.held.push((ask, from));
                            continue;
                        }
                        In::Read { ask, result: Ok(self.leader_answer(&from)) }
                    }
                    Out::Fetch { req, ask, owner, seg, offset, len } => {
                        assert!(ask, "S3 answers here");
                        self.fetches.push((owner, seg));
                        let cut = |b: &Vec<u8>| b[(offset as usize).min(b.len())..((offset + u64::from(len)) as usize).min(b.len())].to_vec();
                        In::Fetched { req, asked: true, result: Ok(self.s3.get(&(owner, seg)).map(cut)) }
                    }
                    Out::List { req, owner, after, below } => {
                        self.lists.push((after, below));
                        let counts = |s: LogIndex| s > after && s < below;
                        let found = self.s3.keys().filter(|(g, s)| *g == owner && counts(*s)).map(|(_, s)| *s).next();
                        In::Listed { req, result: Ok(found) }
                    }
                };
                r.handle(input, self.now, &mut next);
            }
            queue = next;
        }
        answers
    }

    /// Answer the held tail asks.
    fn release_tails(&mut self, r: &mut Relay) -> Vec<(u64, Answer)> {
        let mut out = Vec::new();
        for (ask, from) in std::mem::take(&mut self.held) {
            r.handle(In::Read { ask, result: Ok(self.leader_answer(&from)) }, self.now, &mut out);
        }
        self.run(r, out)
    }
}

fn end(group: GroupId, pos: FeedPos) -> FeedChunk {
    FeedChunk { group, records: FeedRecords::new(), next: pos, at_end: true }
}

fn hop_or_end(group: GroupId, hop: Option<FeedPos>, pos: FeedPos) -> FeedChunk {
    match hop {
        Some(next) => FeedChunk { group, records: FeedRecords::new(), next, at_end: false },
        None => end(group, pos),
    }
}

fn relay(groups: &[(GroupId, Option<GroupId>)]) -> Relay {
    relay_of(Config::default(), groups)
}

fn relay_of(cfg: Config, groups: &[(GroupId, Option<GroupId>)]) -> Relay {
    let mut r = Relay::new(cfg);
    let view = groups.iter().map(|&(group, restored_as)| GroupView { group, voters: vec![N1, N2], restored_as }).collect();
    r.handle(In::Groups(view), 0, &mut Vec::new());
    r
}

fn ask(w: &mut World, r: &mut Relay, conn: u64, from: FeedFrom) -> Answer {
    let mut out = Vec::new();
    r.handle(In::Ask { conn, id: 1, from: vec![from], wait_ms: 0, max_bytes: 1 << 20 }, w.now, &mut out);
    let answers = w.run(r, out);
    assert_eq!(answers.len(), 1, "{answers:?}");
    answers.into_iter().next().unwrap().1
}

fn at(pos: FeedPos) -> FeedFrom {
    FeedFrom { pos, checkpoints: Vec::new() }
}

/// Every record from `pos` to the end as (mark, wire bytes), and the end.
type Read = (Vec<(FeedMark, Vec<u8>)>, FeedPos);

fn follow(mut next: impl FnMut(FeedFrom) -> Answer, mut pos: FeedPos) -> Read {
    let mut got = Vec::new();
    for _ in 0..10_000 {
        let Answer::Feed((chunks, not_leader, rewound)) = next(at(pos)) else { panic!("retry") };
        assert!(not_leader.is_empty() && rewound.is_empty(), "{not_leader:?} {rewound:?}");
        let c = &chunks[0];
        for (bytes, after) in c.records.with_after() {
            got.push((after.last, bytes.to_vec()));
        }
        if c.at_end && c.records.is_empty() {
            return (got, pos);
        }
        pos = c.next;
    }
    panic!("never at the end");
}

fn direct(w: &World, from: FeedPos) -> Read {
    follow(|f| Answer::Feed(w.leader_answer(&[f])), from)
}

/// A group of three closed segments and an open one.
fn three_closed() -> Writer {
    let mut w = Writer::new(G1);
    for _ in 0..3 {
        w.step(1, 3, false);
        w.step(1, 2, true);
    }
    w.step(1, 4, false);
    w
}

#[test]
fn a_consumer_through_the_relay_reads_what_the_leader_serves_old_segments_from_s3() {
    let wr = three_closed();
    let segs: Vec<LogIndex> = wr.segs.keys().copied().collect();
    assert_eq!(segs.len(), 4, "three closed and the open one");
    let mut w = World::of(&wr, segs[2].0);
    let leader = direct(&w, FeedPos::start(G1));
    let mut r = relay(&[(G1, None)]);
    let through = follow(|f| ask(&mut w, &mut r, 1, f), FeedPos::start(G1));
    assert_eq!(through, leader, "the same records in the same order, to the same end");
    assert!(leader.0.len() >= 4);
    assert!(w.fetches.iter().all(|(_, s)| *s <= segs[2]), "nothing above stored from S3");
    let back: Vec<FeedPos> = w.reads.iter().filter(|(l, _)| *l == Lane::Back).flat_map(|(_, p)| p.clone()).collect();
    assert!(back.iter().all(|p| p.seg >= segs[2]), "the leader is asked only past what S3 holds: {back:?}");
    assert!(r.stats().s3 >= 3, "{:?}", r.stats());
    // A second consumer from the start reads the same, the leader's part
    // of it from the cache.
    let backs = r.stats().back_positions;
    assert_eq!(follow(|f| ask(&mut w, &mut r, 2, f), FeedPos::start(G1)), leader);
    assert_eq!(r.stats().back_positions, backs, "the leader was not asked again");
}

/// The closing feed record of the closed segment `file` (a mark, if the
/// closing step had no entries): its entry, and where it starts.
fn closing_mark(file: &[u8]) -> (FeedMark, u64) {
    let (mut at, mut found) = (0, None);
    while let Some(Ok(f)) = plinth_state::feed::next_frame(file, at) {
        if let Ok(h) = plinth_state::feed::feed_head(f.payload) {
            found = h.closing.then_some((FeedMark { index: h.index, term: h.term }, at as u64));
        }
        at += f.frame.len();
    }
    found.expect("a closing feed record")
}

/// A segment closed by a step with nothing waiting (its mark, then the
/// trailer), then one with records. A reader before the mark moves past
/// it, to the closing entry, though no record is sent: the relay, reading
/// the segment from S3, answers that position first, then asks the leader
/// on from it (the next segment is above `stored`), and the leader's own
/// read gives the same position. Under a history that does not hold the
/// closing entry (another term at its index), the reader stays.
#[test]
fn past_a_closing_mark_from_s3_the_relay_answers_the_moved_position_first() {
    let writer = |close_term: u64| {
        let mut wr = Writer::new(G1);
        wr.step(1, 3, false);
        wr.step(close_term, 0, true);
        wr.step(close_term, 4, false);
        wr
    };
    let (a, b) = (writer(1), writer(2));
    let seg = *a.segs.keys().next().expect("a segment");
    let end = plinth_state::segment::closed(&a.segs[&seg]).expect("closed");
    let (closing, mark_at) = closing_mark(&a.segs[&seg]);
    for (wr, held) in [(&a, true), (&b, false)] {
        let mut w = World::of(wr, seg.0);
        // The segment as A closed it: under B's history its close is not held.
        w.s3.insert((G1, seg), a.segs[&seg].clone());
        w.leader.insert((G1, seg), a.segs[&seg].clone());
        let (records, _) = direct(&World::of(&a, seg.0), FeedPos::start(G1));
        let read = records.iter().map(|r| r.0).take_while(|m| m.index < closing.index).last().expect("records before the close");
        let before_mark = FeedPos { group: G1, seg, offset: mark_at, last: read };
        let mut r = relay(&[(G1, None)]);
        let Answer::Feed((first, _, rewound)) = ask(&mut w, &mut r, 1, at(before_mark)) else { panic!("retry") };
        assert!(rewound.is_empty());
        // Held: S3's mark moves the reader to the closing entry, answered
        // first; from there the leader is asked.
        let from = if held {
            let moved = FeedPos { offset: end.len, last: closing, ..before_mark };
            assert_eq!((first[0].records.len(), first[0].next, first[0].at_end), (0, moved, false), "the mark read from S3");
            let Answer::Feed((then, _, _)) = ask(&mut w, &mut r, 1, at(moved)) else { panic!("retry") };
            assert_eq!(then[0].next, w.leader_answer(&[at(moved)]).0[0].next, "the leader's position");
            moved
        } else {
            assert_eq!(first[0].next, w.leader_answer(&[at(before_mark)]).0[0].next, "the leader's position");
            before_mark
        };
        let back: Vec<FeedPos> = w.reads.iter().filter(|(l, _)| *l == Lane::Back).flat_map(|(_, p)| p.clone()).collect();
        assert_eq!(back, vec![from], "held {held}: the leader is asked once, from the mark");
        assert!(!w.fetches.is_empty() && w.fetches.iter().all(|f| *f == (G1, seg)), "the segment read from S3, once an ask: {:?}", w.fetches);
    }
}

#[test]
fn red_a_segment_only_the_leader_has_is_never_skipped_for_a_later_one_in_s3() {
    let wr = three_closed();
    let segs: Vec<LogIndex> = wr.segs.keys().copied().collect();
    // S3 has the first and third closed segments; the second is not
    // uploaded yet, so no snapshot after it is stored either.
    let mut w = World::of(&wr, segs[0].0);
    w.s3.insert((G1, segs[2]), wr.segs[&segs[2]].clone());
    let leader = direct(&w, FeedPos::start(G1));
    let mut r = relay(&[(G1, None)]);
    let through = follow(|f| ask(&mut w, &mut r, 1, f), FeedPos::start(G1));
    assert_eq!(through, leader, "segment {:?} read from the leader, not skipped", segs[1]);
    assert!(w.lists.iter().all(|(_, below)| *below <= LogIndex(segs[0].0 + 1)), "S3 listed only below the stored bound: {:?}", w.lists);
}

/// S3 lost a segment it had stored: the listing names the one after it,
/// whose header tells of the records between, and the consumer reads them
/// from the leader's copy instead of going on without them.
#[test]
fn a_segment_s3_lost_is_read_from_the_leader() {
    let wr = three_closed();
    let segs: Vec<LogIndex> = wr.segs.keys().copied().collect();
    for lost in 0..3 {
        let mut w = World::of(&wr, segs[2].0);
        w.s3.remove(&(G1, segs[lost]));
        let leader = direct(&w, FeedPos::start(G1));
        let mut r = relay(&[(G1, None)]);
        // A second reader is served the same from the cache.
        for conn in 1..=2 {
            assert_eq!(follow(|f| ask(&mut w, &mut r, conn, f), FeedPos::start(G1)), leader, "segment {lost} lost, reader {conn}");
        }
    }
}

/// A, the history before a power loss (term 1 to its end), and B, the
/// history after: the window after A's first segment lost, B going on
/// under term 2. A's segment closed in the window is in S3.
fn lost_window() -> (Writer, Writer, LogIndex) {
    let mut a = Writer::new(G1);
    a.step(1, 2, true);
    let mut b = Writer::new(G1);
    b.step(1, 2, true);
    let kept = a.s.applied();
    a.step(1, 3, true);
    b.step(2, 1, false);
    b.step(2, 2, true);
    b.step(2, 1, true);
    (a, b, kept)
}

/// The leader of B, with A's lost segment in S3 (if B did not write
/// that name itself).
fn world_after_loss(a: &Writer, b: &Writer) -> World {
    let mut w = World::of(b, b.segs.keys().last().unwrap().0);
    let lost_seg = *a.segs.keys().last().unwrap();
    w.s3.entry((G1, lost_seg)).or_insert_with(|| a.segs[&lost_seg].clone());
    w
}

#[test]
fn red_records_of_a_lost_window_in_s3_are_never_served_and_positions_there_rewind() {
    let (a, b, kept) = lost_window();
    let mut w = world_after_loss(&a, &b);
    let mut r = relay(&[(G1, None)]);
    let leader = direct(&w, FeedPos::start(G1));
    let through = follow(|f| ask(&mut w, &mut r, 1, f), FeedPos::start(G1));
    assert_eq!(through, leader);
    assert!(through.0.iter().all(|(m, _)| m.index <= kept || m.term == 2), "no record of the lost window: {:?}", through.0.iter().map(|x| x.0).collect::<Vec<_>>());
    // A consumer that read A's records is rewound to its newest checkpoint
    // still in B's history, by the relay's own check.
    let (seen, a_end) = direct(&World::of(&a, 0), FeedPos::start(G1));
    let checkpoint = FeedPos { group: G1, seg: LogIndex(0), offset: 0, last: seen[0].0 };
    let lost = FeedFrom { pos: a_end, checkpoints: vec![checkpoint] };
    let backs = r.stats().back_positions;
    let Answer::Feed((_, _, rewound)) = ask(&mut w, &mut r, 2, lost.clone()) else { panic!() };
    assert_eq!(rewound, vec![FeedRewound { group: G1, to: b.history().rewind_to(G1, b.s.applied(), &lost) }]);
    assert_eq!((r.stats().rewound, r.stats().back_positions), (1, backs), "the leader was not asked");
}

#[test]
fn red_an_upstream_lost_while_a_window_was_lost_drops_the_old_history() {
    // The relay read A to its end with A's info; then A's node went (a
    // power loss) and B leads, the window lost.
    let (a, b, _) = lost_window();
    let mut wa = World::of(&a, a.segs.keys().last().unwrap().0);
    let mut r = relay(&[(G1, None)]);
    let old = follow(|f| ask(&mut wa, &mut r, 1, f), FeedPos::start(G1));
    assert!(old.0.iter().all(|(m, _)| m.term == 1) && old.0.len() > 1);
    let mut out = Vec::new();
    r.handle(In::NodeLost { node: N1 }, 0, &mut out);
    let mut w = world_after_loss(&a, &b);
    w.run(&mut r, out);
    // The lost node's groups wait out their backoff first.
    w.now = BACKOFF_MAX_MS;
    let infos = r.stats().infos;
    let leader = direct(&w, FeedPos::start(G1));
    assert_eq!(follow(|f| ask(&mut w, &mut r, 2, f), FeedPos::start(G1)), leader, "read again under B's history");
    assert!(r.stats().infos > infos, "the info was asked again");
    let Answer::Feed((_, _, rewound)) = ask(&mut w, &mut r, 3, at(old.1)) else { panic!() };
    assert_eq!(rewound.len(), 1, "A's end is lost");
}

#[test]
fn red_a_restored_groups_old_segments_are_read_only_up_to_the_restore_point() {
    // G1 closed two segments, its snapshot S after the first; G2 was
    // restored from S, so G1's second segment is not G2's history.
    let mut g1 = Writer::new(G1);
    g1.step(1, 2, true);
    let s = g1.s.applied();
    g1.step(1, 3, true);
    let mut g2 = Writer::new(G2);
    g2.step(1, 2, true);
    let mut w = World::of(&g2, g2.segs.keys().last().unwrap().0);
    w.info.restored = vec![RestoredFrom { group: G1, at: s, end: FeedPos::start(G1) }];
    w.history = FeedHistory::from_parts(w.info.terms.clone(), w.info.restored.clone()).unwrap();
    for (seg, bytes) in &g1.segs {
        w.s3.insert((G1, *seg), bytes.clone());
        w.leader.insert((G1, *seg), bytes.clone());
    }
    let mut r = relay(&[(G1, Some(G2)), (G2, None)]);
    let leader = direct(&w, FeedPos::start(G1));
    let through = follow(|f| ask(&mut w, &mut r, 1, f), FeedPos::start(G1));
    assert_eq!(through, leader);
    assert!(through.0.iter().any(|(m, _)| m.index <= s), "G1's records up to S");
    assert!(w.fetches.iter().all(|(g, seg)| *g != G1 || *seg <= s), "no G1 segment above S: {:?}", w.fetches);
    assert_eq!(through.1.group, G2, "read on in the restored group");
    // A position of G1 past S is not G2's history.
    let past = FeedPos { group: G1, seg: *g1.segs.keys().last().unwrap(), offset: 0, last: FeedMark { index: LogIndex(s.0 + 2), term: 1 } };
    let Answer::Feed((_, _, rewound)) = ask(&mut w, &mut r, 2, at(past)) else { panic!() };
    assert_eq!(rewound.len(), 1);
}

#[test]
fn red_the_open_segment_is_never_read_from_s3() {
    let wr = three_closed();
    let open = *wr.segs.keys().last().unwrap();
    let mut w = World::of(&wr, open.0 - 1);
    // A copy of the open segment's bytes in S3, which must never be read:
    // they are not all landed.
    w.s3.insert((G1, open), wr.segs[&open].clone());
    let mut r = relay(&[(G1, None)]);
    assert_eq!(follow(|f| ask(&mut w, &mut r, 1, f), FeedPos::start(G1)), direct(&w, FeedPos::start(G1)));
    assert!(!w.fetches.contains(&(G1, open)), "{:?}", w.fetches);
}

#[test]
fn many_consumers_at_the_end_cost_the_leader_one_parked_ask() {
    let mut wr = three_closed();
    let mut w = World::of(&wr, 0);
    let mut r = relay(&[(G1, None)]);
    let (_, end_pos) = follow(|f| ask(&mut w, &mut r, 1, f), FeedPos::start(G1));
    let backs = r.stats().back_positions;
    let mut out = Vec::new();
    for conn in 10..60 {
        r.handle(In::Ask { conn, id: 1, from: vec![at(end_pos)], wait_ms: 5_000, max_bytes: 1 << 20 }, 0, &mut out);
    }
    assert!(w.run(&mut r, out).is_empty(), "all wait at the end");
    assert_eq!(r.stats().back_positions, backs, "answered from the cache's end");
    let tails = w.reads.iter().filter(|(l, _)| matches!(l, Lane::Tail(_))).count();
    assert_eq!((tails, w.held.len()), (2, 1), "one look whether it still is the end, one parked ask, for 50 consumers");
    // The leader writes: its one answer wakes every consumer.
    wr.step(1, 2, true);
    let now = World::of(&wr, 0);
    (w.leader, w.history, w.applied) = (now.leader, now.history, now.applied);
    let woken = w.release_tails(&mut r);
    assert_eq!(woken.len(), 50);
    let answers: std::collections::BTreeSet<String> = woken.iter().map(|(_, a)| format!("{a:?}")).collect();
    assert_eq!(answers.len(), 1, "the same answer: {answers:?}");
    let Answer::Feed((chunks, _, _)) = &woken[0].1 else { panic!() };
    assert!(!chunks[0].records.is_empty());
    assert!(r.cached_bytes() > 0 && r.asks() == 0);
}

#[test]
fn a_wait_ends_with_the_position_as_the_leader_answers_it() {
    let wr = three_closed();
    let mut w = World::of(&wr, 0);
    let mut r = relay(&[(G1, None)]);
    let (_, end_pos) = follow(|f| ask(&mut w, &mut r, 1, f), FeedPos::start(G1));
    let mut out = Vec::new();
    r.handle(In::Ask { conn: 5, id: 9, from: vec![at(end_pos)], wait_ms: 100, max_bytes: 1 << 20 }, 0, &mut out);
    assert!(w.run(&mut r, out).is_empty());
    let mut out = Vec::new();
    r.handle(In::Tick, 50, &mut out);
    assert!(out.iter().all(|o| !matches!(o, Out::Answer { .. })), "not yet");
    let mut out = Vec::new();
    r.handle(In::Tick, 100, &mut out);
    assert_eq!(out, vec![Out::Answer { conn: 5, id: 9, answer: Answer::Feed((vec![end(G1, end_pos)], vec![], vec![])) }]);
}

#[test]
fn unknown_groups_moved_leaders_and_busy_leaders_are_answered_as_a_leader_would() {
    let wr = three_closed();
    let mut w = World::of(&wr, 0);
    let mut r = relay(&[(G1, None)]);
    let Answer::Feed((_, not_leader, _)) = ask(&mut w, &mut r, 1, at(FeedPos::start(GroupId(9)))) else { panic!() };
    assert_eq!(not_leader, vec![(GroupId(9), None)]);
    // The first voter says another leads: the relay asks there.
    let start = |conn| In::Ask { conn, id: 1, from: vec![at(FeedPos::start(G1))], wait_ms: 0, max_bytes: 1 << 20 };
    let mut out = Vec::new();
    r.handle(start(2), 0, &mut out);
    let Some(Out::Info { ask, node: N1, .. }) = out.pop() else { panic!("{out:?}") };
    let mut out = Vec::new();
    r.handle(In::Info { ask, result: Ok((vec![], vec![(G1, Some(N2))])) }, 0, &mut out);
    let Some(Out::Info { ask, node: N2, .. }) = out.pop() else { panic!("{out:?}") };
    let mut out = Vec::new();
    r.handle(In::Info { ask, result: Err(Upstream::Retry) }, 0, &mut out);
    assert_eq!(out, vec![Out::Answer { conn: 2, id: 1, answer: Answer::Retry }], "not ready: retry later");
    // A busy leader on the back lane: retry later too (once the group's
    // backoff after the "retry later" passed), whether it refuses the ask
    // or answers the position alone as not to be read now.
    let not_now = |pos| Ok((vec![FeedChunk { at_end: false, ..end(G1, pos) }], vec![], vec![]));
    for (conn, whole) in [(3, true), (4, false)] {
        let now = conn * BACKOFF_MAX_MS;
        let mut out = Vec::new();
        r.handle(start(conn), now, &mut out);
        // What the first of the two asks learns serves the second.
        while !matches!(out.last(), Some(Out::Read { .. })) {
            let answer = match out.pop() {
                Some(Out::Info { ask, .. }) => In::Info { ask, result: Ok((vec![w.info.clone()], vec![])) },
                Some(Out::List { req, .. }) => In::Listed { req, result: Ok(None) },
                other => panic!("{other:?}"),
            };
            r.handle(answer, now, &mut out);
        }
        let Some(Out::Read { ask, lane: Lane::Back | Lane::Slow, from, .. }) = out.pop() else { panic!("{out:?}") };
        let mut out = Vec::new();
        let result = if whole { Err(Upstream::Retry) } else { not_now(from[0].pos) };
        r.handle(In::Read { ask, result }, now, &mut out);
        assert_eq!(out, vec![Out::Answer { conn, id: 1, answer: Answer::Retry }], "whole {whole}");
    }
}

#[test]
fn a_new_ask_on_a_connection_answers_the_held_one_and_too_many_asks_retry() {
    let wr = three_closed();
    let mut w = World::of(&wr, 0);
    let mut r = Relay::new(Config { asks_max: 1, ..Config::default() });
    r.handle(In::Groups(vec![GroupView { group: G1, voters: vec![N1], restored_as: None }]), 0, &mut Vec::new());
    let (_, end_pos) = follow(|f| ask(&mut w, &mut r, 1, f), FeedPos::start(G1));
    let park = |conn, id| In::Ask { conn, id, from: vec![at(end_pos)], wait_ms: 5_000, max_bytes: 1 << 20 };
    let mut out = Vec::new();
    r.handle(park(1, 1), 0, &mut out);
    assert!(w.run(&mut r, out).is_empty());
    let mut out = Vec::new();
    r.handle(park(2, 1), 0, &mut out);
    assert_eq!(out, vec![Out::Answer { conn: 2, id: 1, answer: Answer::Retry }], "past asks_max");
    let mut out = Vec::new();
    r.handle(In::Ask { conn: 1, id: 2, from: vec![], wait_ms: 5_000, max_bytes: 1 << 20 }, 0, &mut out);
    assert_eq!(out[0], Out::Answer { conn: 1, id: 1, answer: Answer::Feed((vec![end(G1, end_pos)], vec![], vec![])) });
    assert_eq!(out[1], Out::Answer { conn: 1, id: 2, answer: Answer::Feed((vec![], vec![], vec![])) }, "no positions: at once");
    r.handle(park(1, 3), 0, &mut Vec::new());
    r.handle(In::Closed { conn: 1 }, 0, &mut Vec::new());
    assert_eq!(r.asks(), 0);
}

// ----- the known bugs ------------------------------------------------------

/// Positions the leader gave in `w` (the start, then after each record),
/// read through `r` so its cache holds them.
fn given_positions(w: &mut World, r: &mut Relay) -> Vec<FeedPos> {
    follow(|f| ask(w, r, 1, f), FeedPos::start(G1));
    let Answer::Feed((chunks, _, _)) = ask(w, r, 1, at(FeedPos::start(G1))) else { panic!() };
    let mut at_ = vec![FeedPos::start(G1)];
    at_.extend(chunks[0].records.with_after().map(|(_, after)| after));
    at_
}

#[test]
fn red_an_answer_of_many_parts_is_cut_to_its_size_in_total() {
    let mut w = World::of(&three_closed(), 0);
    let mut r = relay(&[(G1, None)]);
    let given = given_positions(&mut w, &mut r);
    assert!(given.len() >= 4);
    // Four parts whose first records each pass their share of the cap.
    let from: Vec<FeedFrom> = given[..4].iter().map(|p| at(*p)).collect();
    let mut out = Vec::new();
    r.handle(In::Ask { conn: 2, id: 1, from: from.clone(), wait_ms: 0, max_bytes: 300 }, 0, &mut out);
    let answers = w.run(&mut r, out);
    let Answer::Feed((chunks, _, _)) = &answers[0].1 else { panic!("{answers:?}") };
    let records: usize = chunks.iter().map(|c| c.records.len()).sum();
    assert_eq!(records, 1, "the first record only: the others pass the cap");
    for (c, f) in chunks.iter().zip(&from).skip(1) {
        assert_eq!((c.next, c.at_end), (f.pos, false), "a cut part goes on where it was asked, not at its end");
    }
}

#[test]
fn red_parts_no_ask_holds_leave_the_lists_and_the_end_is_followed_no_longer() {
    let mut w = World::of(&three_closed(), 0);
    let mut r = relay(&[(G1, None)]);
    let (_, end_pos) = follow(|f| ask(&mut w, &mut r, 1, f), FeedPos::start(G1));
    // One connection waits at the end again and again (each ask answers
    // the one before), then closes.
    for id in 0..200 {
        let mut out = Vec::new();
        r.handle(In::Ask { conn: 7, id, from: vec![at(end_pos)], wait_ms: 300, max_bytes: 1 << 20 }, 0, &mut out);
        w.run(&mut r, out);
    }
    r.handle(In::Closed { conn: 7 }, 0, &mut Vec::new());
    assert!(r.waiting() <= 32, "{} parts kept for one closed connection", r.waiting());
    // Once nobody waits there, the leader's answer ends the following.
    w.now = 2 * u64::from(plinth_core::feed::FEED_WAIT_MS_MAX);
    let mut out = Vec::new();
    r.handle(In::Tick, w.now, &mut out);
    w.run(&mut r, out);
    w.release_tails(&mut r);
    assert!(w.held.is_empty(), "no new tail ask");
    assert_eq!(r.waiting(), 0);
}

#[test]
fn red_stored_advances_under_a_stable_leader() {
    let wr = three_closed();
    let segs: Vec<LogIndex> = wr.segs.keys().copied().collect();
    let mut w = World::of(&wr, segs[0].0);
    // No cache: every position is S3's or the leader's.
    let mut r = Relay::new(Config { cache_bytes: 0, ..Config::default() });
    r.handle(In::Groups(vec![GroupView { group: G1, voters: vec![N1, N2], restored_as: None }]), 0, &mut Vec::new());
    let leader = follow(|f| ask(&mut w, &mut r, 1, f), FeedPos::start(G1));
    // The leader verified a newer snapshot: S3 holds up to the third
    // closed segment.
    for s in &segs[1..3] {
        w.s3.insert((G1, *s), wr.segs[s].clone());
    }
    w.info.stored = segs[2];
    w.now = INFO_REFRESH_MS;
    w.fetches.clear();
    let backs = r.stats().back_positions;
    assert_eq!(follow(|f| ask(&mut w, &mut r, 2, f), FeedPos::start(G1)), leader);
    assert!(w.fetches.contains(&(G1, segs[2])), "read from S3 once the info said so: {:?}", w.fetches);
    let back: Vec<FeedPos> = w.reads.iter().filter(|(l, _)| *l == Lane::Back).flat_map(|(_, p)| p.clone()).skip(backs as usize).collect();
    assert!(back.iter().all(|p| p.seg >= segs[2]), "the leader asked only past it: {back:?}");
}

/// How a scripted node answers an ask (`None`: not an ask of its).
type NodeAnswer<'a> = &'a dyn Fn(&Out) -> Option<In>;

/// Drive `r` at time `now` with node answers from `answer` until it asks
/// nothing more (or 1000 asks): the asks sent.
fn asks_until_quiet(r: &mut Relay, now: u64, out: Vec<Out>, answer: NodeAnswer) -> usize {
    let (mut queue, mut asked) = (out, 0);
    while asked < 1000 {
        let Some(o) = queue.pop() else { break };
        if let Some(input) = answer(&o) {
            asked += 1;
            r.handle(input, now, &mut queue);
        }
    }
    asked
}

#[test]
fn red_a_group_whose_leader_is_not_found_is_asked_again_only_after_a_backoff() {
    // Each voter, in turn: no hint, itself (not serving yet), the
    // connection lost.
    let cases: [NodeAnswer; 3] = [
        &|o| match o {
            Out::Info { ask, groups, .. } => Some(In::Info { ask: *ask, result: Ok((vec![], groups.iter().map(|g| (*g, None)).collect())) }),
            _ => None,
        },
        &|o| match o {
            Out::Info { ask, node, groups } => Some(In::Info { ask: *ask, result: Ok((vec![], groups.iter().map(|g| (*g, Some(*node))).collect())) }),
            _ => None,
        },
        &|o| match o {
            Out::Info { node, .. } => Some(In::NodeLost { node: *node }),
            _ => None,
        },
    ];
    for (i, answer) in cases.into_iter().enumerate() {
        let mut r = relay(&[(G1, None)]);
        let mut out = Vec::new();
        r.handle(In::Ask { conn: 1, id: 1, from: vec![at(FeedPos::start(G1))], wait_ms: 0, max_bytes: 1 << 20 }, 0, &mut out);
        assert_eq!(asks_until_quiet(&mut r, 0, out, answer), 1, "case {i}: one ask, then the backoff");
        // Ticks for a second: the waits double, up to the longest.
        let mut asked = 0;
        for now in (BACKOFF_MIN_MS..=1_000).step_by(BACKOFF_MIN_MS as usize) {
            let mut out = Vec::new();
            r.handle(In::Tick, now, &mut out);
            asked += asks_until_quiet(&mut r, now, out, answer);
        }
        assert!((5..=8).contains(&asked), "case {i}: {asked} asks in a second");
        let mut out = Vec::new();
        r.handle(In::Tick, 1_000 + BACKOFF_MAX_MS, &mut out);
        assert_eq!(asks_until_quiet(&mut r, 1_000 + BACKOFF_MAX_MS, out, answer), 1, "case {i}: at most a second apart");
        assert!(r.stats().failures >= 7);
    }
}

/// The node asked for a group's info leaves the group, and dies before it
/// answers: the group's next leader guess is asked, at once and again once
/// it is back in the group.
#[test]
fn a_group_whose_asked_node_left_and_died_is_asked_again() {
    let infos = |out: &[Out]| out.iter().filter_map(|o| if let Out::Info { ask, node, .. } = o { Some((*ask, *node)) } else { None }).collect::<Vec<_>>();
    let voters = |voters: Vec<NodeId>| In::Groups(vec![GroupView { group: G1, voters, restored_as: None }]);
    let mut r = relay(&[(G1, None)]);
    let mut out = Vec::new();
    r.handle(In::Ask { conn: 1, id: 1, from: vec![at(FeedPos::start(G1))], wait_ms: 0, max_bytes: 1 << 20 }, 0, &mut out);
    let (_, first) = infos(&out)[0];
    let other = if first == N1 { N2 } else { N1 };
    out.clear();
    r.handle(voters(vec![other]), 1, &mut out);
    let [(ask, node)] = infos(&out)[..] else { panic!("{:?}", infos(&out)) };
    assert_eq!(node, other, "the group's leader is looked for among its voters");
    out.clear();
    r.handle(In::NodeLost { node: first }, 2, &mut out);
    assert!(infos(&out).is_empty(), "the ask to the other node holds");
    // It names the first node, back in the group.
    r.handle(voters(vec![other, first]), 3, &mut out);
    r.handle(In::Info { ask, result: Ok((vec![], vec![(G1, Some(first))])) }, 3, &mut out);
    assert_eq!(infos(&out).iter().map(|(_, n)| *n).collect::<Vec<_>>(), [first]);
}

#[test]
fn an_ask_no_leader_answers_is_answered_retry_once_stuck() {
    let mut r = relay(&[(G1, None)]);
    let mut out = Vec::new();
    r.handle(In::Ask { conn: 1, id: 4, from: vec![at(FeedPos::start(G1))], wait_ms: 100, max_bytes: 1 << 20 }, 0, &mut out);
    assert!(matches!(out[..], [Out::Info { .. }]), "{out:?}");
    let mut out = Vec::new();
    r.handle(In::Tick, 100 + STUCK_MS - 1, &mut out);
    assert!(out.is_empty(), "{out:?}");
    r.handle(In::Tick, 100 + STUCK_MS, &mut out);
    assert_eq!(out, vec![Out::Answer { conn: 1, id: 4, answer: Answer::Retry }]);
    assert_eq!((r.asks(), r.stats().stuck), (0, 1));
}

#[test]
fn asks_to_a_node_hold_at_most_its_limit_of_groups() {
    use plinth_core::limits::SUBSCRIBE_GROUPS_MAX;
    let n = SUBSCRIBE_GROUPS_MAX + 10;
    let groups: Vec<GroupId> = (1..=n as u64).map(GroupId).collect();
    let mut r = Relay::new(Config::default());
    r.handle(In::Groups(groups.iter().map(|g| GroupView { group: *g, voters: vec![N1], restored_as: None }).collect()), 0, &mut Vec::new());
    let mut out = Vec::new();
    for (conn, part) in groups.chunks(SUBSCRIBE_GROUPS_MAX).enumerate() {
        let from = part.iter().map(|g| at(FeedPos::start(*g))).collect();
        r.handle(In::Ask { conn: conn as u64, id: 1, from, wait_ms: 5_000, max_bytes: 1 << 20 }, 0, &mut out);
    }
    // Every group's leader: an empty history at its start, nothing in S3,
    // nothing written; tail asks held.
    let (mut sizes, mut tails) = (Vec::new(), BTreeMap::new());
    let mut queue = std::collections::VecDeque::from(out);
    while let Some(o) = queue.pop_front() {
        let input = match o {
            Out::Info { ask, groups, .. } => {
                sizes.push(("info", groups.len()));
                let infos = groups.iter().map(|g| FeedInfo { group: *g, term: 1, ..FeedInfo::default() }).collect();
                In::Info { ask, result: Ok((infos, vec![])) }
            }
            Out::List { req, .. } => In::Listed { req, result: Ok(None) },
            Out::Read { ask, lane: Lane::Back, from, .. } => {
                sizes.push(("back", from.len()));
                let chunks = from.iter().map(|f| end(f.pos.group, f.pos)).collect();
                In::Read { ask, result: Ok((chunks, vec![], vec![])) }
            }
            Out::Read { lane: Lane::Tail(k), from, .. } => {
                tails.insert(k, from.len());
                continue;
            }
            other => panic!("{other:?}"),
        };
        let mut out = Vec::new();
        r.handle(input, 0, &mut out);
        queue.extend(out);
    }
    assert!(sizes.iter().all(|(_, s)| *s <= SUBSCRIBE_GROUPS_MAX), "{sizes:?}");
    assert_eq!(sizes.iter().filter(|(k, _)| *k == "info").map(|(_, s)| s).sum::<usize>(), n, "every group's info, in rounds");
    assert_eq!(tails, BTreeMap::from([(0, SUBSCRIBE_GROUPS_MAX), (1, 10)]), "two tail asks");
}

/// A writer whose step puts `keys` keys (their vshards served), so the
/// step's unit records come before its one feed record.
fn wide_writer(keys: u64) -> Writer {
    let mut w = Writer::new(G1);
    let vshards: Vec<_> = (1..=keys).map(|n| key(n).vshard()).collect::<std::collections::BTreeSet<_>>().into_iter().collect();
    for v in &vshards {
        w.apply(1, &[KvCmd::Core(CoreCmd::Move(MoveCmd::Activate { unit: MoveUnit::VShard(*v), epoch: 1 }))]);
    }
    w.s.set_map(MapEpoch(1), &vshards);
    let puts: Vec<KvCmd> = (1..=keys).map(|n| KvCmd::Put { key: key(n), value: n, if_version: None }).collect();
    w.apply(1, &puts);
    w.apply(1, &[KvCmd::Core(CoreCmd::Slice(Slice { close: true }))]);
    w.step(1, 1, false);
    w
}

/// An ask of `max_bytes` through the relay.
fn ask_max(w: &mut World, r: &mut Relay, from: FeedFrom, max_bytes: u32) -> Answer {
    let mut out = Vec::new();
    r.handle(In::Ask { conn: 1, id: 1, from: vec![from], wait_ms: 0, max_bytes }, w.now, &mut out);
    let answers = w.run(r, out);
    assert_eq!(answers.len(), 1, "{answers:?}");
    answers.into_iter().next().unwrap().1
}

/// A consumer asks with replies of 1 KiB, and a closed segment in S3
/// starts with a step whose unit records pass 1 KiB before its feed
/// record: the first window holds no feed record, so the relay reads on
/// from S3 past it (the consumer staying where it is) and serves the
/// record the leader would, the leader asked for nothing before it.
#[test]
fn a_window_of_s3_without_a_feed_record_is_read_on() {
    let wr = wide_writer(200);
    let segs: Vec<LogIndex> = wr.segs.keys().copied().collect();
    assert_eq!(segs.len(), 2, "the closed segment and the open one");
    let first = &wr.segs[&segs[0]];
    let (mark, closing_at) = closing_mark(first);
    assert!(closing_at > 1 << 10, "precondition: the units pass 1 KiB before the feed record ({closing_at}, {mark:?})");
    let mut w = World::of(&wr, segs[0].0);
    let leader = direct(&w, FeedPos::start(G1));
    let mut r = relay(&[(G1, None)]);
    let through = follow(|f| ask_max(&mut w, &mut r, f, 1 << 10), FeedPos::start(G1));
    assert_eq!(through, leader, "the same records in the same order, to the same end");
    let windows = w.fetches.iter().filter(|(_, s)| *s == segs[0]).count();
    assert!(windows >= 2, "read on in S3: {windows} windows of the segment");
    let back: Vec<FeedPos> = w.reads.iter().filter(|(l, _)| *l == Lane::Back).flat_map(|(_, p)| p.clone()).collect();
    assert!(back.iter().all(|p| p.seg > segs[0] || p.offset > closing_at), "the leader was asked inside the stretch S3 read on: {back:?}");
}

/// The stretch of a_window_of_s3_without_a_feed_record_is_read_on, asked
/// twice from the same position: the second ask reads on from where the
/// first found the stretch to end, not through its windows again.
#[test]
fn a_stretch_of_s3_without_a_feed_record_is_read_once() {
    let wr = wide_writer(200);
    let segs: Vec<LogIndex> = wr.segs.keys().copied().collect();
    let mut w = World::of(&wr, segs[0].0);
    let mut r = relay(&[(G1, None)]);
    let fetched = |w: &World| w.fetches.iter().filter(|(_, s)| *s == segs[0]).count();
    // Where a reader from the start goes on after the first lookup.
    let seg_start = FeedPos { seg: segs[0], ..FeedPos::start(G1) };
    let before = fetched(&w);
    let first = ask_max(&mut w, &mut r, at(seg_start), 1 << 10);
    let windows = fetched(&w) - before;
    assert!(windows >= 2, "the stretch takes windows: {windows}");
    let again = ask_max(&mut w, &mut r, at(seg_start), 1 << 10);
    assert_eq!(again, first, "the same answer");
    // From the stretch's end: its window (the record cut), the record
    // whole, and its attachments before it.
    assert_eq!(fetched(&w) - before - windows, 3, "read on from the stretch's end");
}

/// A closed S3 segment without feed records (as the feed off leaves one:
/// 40 frames of other records, then its trailer) between segments with
/// feed records: a part at its start is fetched to its trailer once;
/// asked again there, it goes to the next segment with a listing and no
/// fetch.
#[test]
fn a_closed_s3_segment_without_feed_records_is_fetched_once() {
    let mut wr = wide_writer(200);
    wr.step(1, 1, true);
    wr.step(1, 1, true);
    let segs: Vec<LogIndex> = wr.segs.keys().copied().collect();
    let (fed, after) = (segs[1], segs[2]);
    let quiet = LogIndex(fed.0 + 1);
    assert!(quiet < after, "a name between them: {segs:?}");
    let mut bytes = Vec::new();
    for _ in 0..40 {
        plinth_state::codec::put_record(&mut bytes, &[1; 100]);
    }
    let trailer = &wr.segs[&fed][wr.segs[&fed].len() - plinth_state::warm::TRAILER_BYTES..];
    bytes.extend_from_slice(trailer);
    wr.segs.insert(quiet, bytes);
    let mut w = World::of(&wr, after.0);
    let mut r = relay(&[(G1, None)]);
    let fetched = |w: &World| w.fetches.iter().filter(|(_, s)| *s == quiet).count();
    let at_quiet = FeedPos { seg: quiet, ..FeedPos::start(G1) };
    let first = ask_max(&mut w, &mut r, at(at_quiet), 1 << 10);
    let windows = fetched(&w);
    assert!(windows >= 2, "the segment takes windows: {windows}");
    let again = ask_max(&mut w, &mut r, at(at_quiet), 1 << 10);
    assert_eq!(again, first, "the same answer: on in the next segment");
    assert_eq!(fetched(&w), windows, "fetched again");
}

/// N1 leads the group and its process hangs; its host still answers TCP,
/// so its connection stays. The relay's tail ask there never ends, and its
/// consumers hear "at the end" for ever unless N1 is given up: N2 may lead.
#[test]
fn an_engine_that_hangs_is_given_up() {
    let mut r = relay(&[(G1, None)]);
    let ask = |id| In::Ask { conn: 1, id, from: vec![at(FeedPos::start(G1))], wait_ms: 10_000, max_bytes: 1 << 20 };
    let mut out = Vec::new();
    r.handle(ask(1), 0, &mut out);
    let (mut id, mut now, mut hung_at) = (1, 0, None);
    // N1 answers until the tail ask is parked with it, then nothing.
    let other = loop {
        let mut next = Vec::new();
        let mut other = None;
        for o in std::mem::take(&mut out) {
            match o {
                Out::Info { node, .. } | Out::Read { node, .. } if hung_at.is_some() && node != N1 => other = Some(node),
                Out::Info { ask, groups, .. } if hung_at.is_none() => {
                    let infos = groups.iter().map(|g| FeedInfo { group: *g, term: 1, ..FeedInfo::default() }).collect();
                    next.push(In::Info { ask, result: Ok((infos, vec![])) });
                }
                Out::List { req, .. } => next.push(In::Listed { req, result: Ok(None) }),
                Out::Read { ask, lane: Lane::Back, from, .. } if hung_at.is_none() => {
                    let chunks = from.iter().map(|f| end(f.pos.group, f.pos)).collect();
                    next.push(In::Read { ask, result: Ok((chunks, vec![], vec![])) });
                }
                Out::Read { node, lane: Lane::Tail(_), .. } => {
                    assert_eq!(node, N1);
                    hung_at.get_or_insert(now);
                }
                Out::Answer { .. } => {
                    id += 1;
                    next.push(ask(id));
                }
                _ => {}
            }
        }
        if let Some(node) = other {
            break node;
        }
        now += 20;
        assert!(now < 300_000, "N2 was never asked");
        for i in next {
            r.handle(i, now, &mut out);
        }
        r.handle(In::Tick, now, &mut out);
    };
    assert_eq!(other, N2);
    let took = now - hung_at.expect("a tail ask");
    assert!((STUCK_MS..=2 * STUCK_MS).contains(&took), "after {took} ms");
}

// ----- no group and no position holds up another ---------------------------

/// A position in segment 5 of `g`, after the record of entry `offset`.
fn p(g: GroupId, offset: u64) -> FeedPos {
    FeedPos { group: g, seg: LogIndex(5), offset, last: FeedMark { index: LogIndex(offset), term: 1 } }
}

/// Info of a leader of `g` in term 1, with nothing stored in S3.
fn info_of(g: GroupId) -> FeedInfo {
    FeedInfo { group: g, term: 1, applied: LogIndex(1_000), terms: vec![(LogIndex(1), 1)], ..FeedInfo::default() }
}

/// One record per position in `ends`, then `next`.
fn records_to(g: GroupId, ends: &[u64], next: u64, at_end: bool) -> FeedChunk {
    let buf = plinth_core::feed::FeedBytes::new(vec![7; ends.len()]);
    let mut records = FeedRecords::new();
    for (i, end) in ends.iter().enumerate() {
        records.push(&buf, i..i + 1, p(g, *end));
    }
    FeedChunk { group: g, records, next: p(g, next), at_end }
}

/// "Not now" for one group: neither records, nor a move, nor its end.
fn busy(pos: FeedPos) -> FeedChunk {
    FeedChunk { at_end: false, ..end(pos.group, pos) }
}

/// Drive `r` at time `now` with what `node` answers (`None`: nothing yet)
/// until it asks nothing more: the consumers' answers.
fn drive(r: &mut Relay, now: u64, out: Vec<Out>, node: &mut dyn FnMut(&Out) -> Option<In>) -> Vec<(u64, Answer)> {
    let mut queue = std::collections::VecDeque::from(out);
    let (mut answers, mut inputs) = (Vec::new(), 0);
    while let Some(o) = queue.pop_front() {
        if let Out::Answer { conn, answer, .. } = o {
            answers.push((conn, answer));
        } else if let Some(input) = node(&o) {
            inputs += 1;
            assert!(inputs < 200, "the relay asks without end: {o:?}");
            let mut out = Vec::new();
            r.handle(input, now, &mut out);
            queue.extend(out);
        }
    }
    answers
}

fn asks(r: &mut Relay, now: u64, conn: u64, from: &[FeedPos], wait_ms: u32) -> Vec<Out> {
    let mut out = Vec::new();
    r.handle(In::Ask { conn, id: 1, from: from.iter().map(|p| at(*p)).collect(), wait_ms, max_bytes: 1 << 20 }, now, &mut out);
    out
}

fn tick(r: &mut Relay, now: u64) -> Vec<Out> {
    let mut out = Vec::new();
    r.handle(In::Tick, now, &mut out);
    out
}

fn chunks(a: &Answer) -> &[FeedChunk] {
    let Answer::Feed((chunks, not_leader, rewound)) = a else { panic!("retry") };
    assert!(not_leader.is_empty() && rewound.is_empty());
    chunks
}

/// A group whose records end at each of `ends`, with marks written up to
/// `written`: its leader's answers, the back asks it had, and the tail ask
/// it holds.
#[derive(Default)]
struct Lead {
    ends: Vec<u64>,
    written: u64,
    back: Vec<u64>,
    tail: Option<(u64, FeedPos)>,
}

impl Lead {
    fn chunk(&self, pos: FeedPos) -> FeedChunk {
        let after: Vec<u64> = self.ends.iter().copied().filter(|e| *e > pos.offset).collect();
        if after.is_empty() { end(pos.group, pos) } else { records_to(pos.group, &after, self.written, true) }
    }

    fn answer(&mut self, o: &Out) -> Option<In> {
        match o {
            Out::Info { ask, groups, .. } => Some(In::Info { ask: *ask, result: Ok((groups.iter().map(|g| info_of(*g)).collect(), vec![])) }),
            Out::Read { ask, lane, from, wait_ms, .. } => {
                let pos = from[0].pos;
                let c = self.chunk(pos);
                if *wait_ms > 0 && c.records.is_empty() {
                    self.tail = Some((*ask, pos));
                    return None;
                }
                if *lane == Lane::Back {
                    self.back.push(pos.offset);
                }
                Some(In::Read { ask: *ask, result: Ok((vec![c], vec![], vec![])) })
            }
            _ => None,
        }
    }

    /// A record up to `to` lands: the held tail ask's answer.
    fn land(&mut self, to: u64) -> In {
        self.ends.push(to);
        self.written = to;
        let (ask, pos) = self.tail.take().expect("a tail ask");
        In::Read { ask, result: Ok((vec![self.chunk(pos)], vec![], vec![])) }
    }
}

/// Marks follow the group's last record: one consumer waits before them,
/// one after them. Both wait, the leader asked once or twice each, and
/// both get the next record.
#[test]
fn consumers_at_both_ends_of_trailing_marks_wait_and_get_the_next_record() {
    for through_the_marks in [false, true] {
        let mut r = relay(&[(G1, None)]);
        let mut l = Lead { ends: vec![10], written: 20, ..Lead::default() };
        let out = asks(&mut r, 0, 1, &[p(G1, 10)], 5_000);
        assert!(drive(&mut r, 0, out, &mut |o| l.answer(o)).is_empty(), "waits before the marks");
        if through_the_marks {
            let out = asks(&mut r, 0, 2, &[p(G1, 5)], 5_000);
            let got = drive(&mut r, 0, out, &mut |o| l.answer(o));
            let to = got.iter().find(|(c, _)| *c == 2).expect("answered");
            assert_eq!(chunks(&to.1)[0].next, p(G1, 20));
            // The first may be told of the marks: it asks on from there.
            for (conn, a) in got.iter().filter(|(c, _)| *c == 1) {
                let out = asks(&mut r, 0, *conn, &[chunks(a)[0].next], 5_000);
                assert!(drive(&mut r, 0, out, &mut |o| l.answer(o)).is_empty());
            }
        }
        let out = asks(&mut r, 0, 2, &[p(G1, 20)], 5_000);
        assert!(drive(&mut r, 0, out, &mut |o| l.answer(o)).is_empty(), "waits after the marks");
        assert!(l.back.iter().filter(|o| **o == 20).count() <= 2 && l.back.len() <= 5, "asked again and again: {:?}", l.back);
        let landed = l.land(30);
        let mut out = Vec::new();
        r.handle(landed, 100, &mut out);
        let got: BTreeMap<u64, Answer> = drive(&mut r, 100, out, &mut |o| l.answer(o)).into_iter().collect();
        assert_eq!(got.len(), 2, "both get the record");
        assert!(got.values().all(|a| chunks(a)[0].records.last_after() == Some(p(G1, 30))), "{got:?}");
    }
}

/// A group whose end is followed leaves the view: an operator broke its record.
/// The next record is the last thing asked of its leader, and the group is as new
/// once it is back.
#[test]
fn the_end_of_a_group_that_left_the_view_is_asked_for_no_more() {
    let view = |voters: &[NodeId]| In::Groups(voters.iter().take(1).map(|_| GroupView { group: G1, voters: voters.to_vec(), restored_as: None }).collect());
    let mut r = relay(&[(G1, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let out = asks(&mut r, 0, 1, &[p(G1, 10)], 5_000);
    assert!(drive(&mut r, 0, out, &mut |o| l.answer(o)).is_empty() && l.tail.is_some());
    let handle = |r: &mut Relay, input: In| {
        let mut out = Vec::new();
        r.handle(input, 1, &mut out);
        out
    };
    let mut out = handle(&mut r, view(&[]));
    out.extend(handle(&mut r, l.land(20)));
    drive(&mut r, 1, out, &mut |o| l.answer(o));
    assert!(l.tail.is_none(), "still followed");
    let out = tick(&mut r, 2);
    drive(&mut r, 2, out, &mut |o| l.answer(o));
    let out = handle(&mut r, view(&[N2]));
    drive(&mut r, 3, out, &mut |o| l.answer(o));
    let out = asks(&mut r, 3, 2, &[p(G1, 10)], 5_000);
    let got = drive(&mut r, 3, out, &mut |o| l.answer(o));
    assert_eq!(chunks(&got[0].1)[0].records.last_after(), Some(p(G1, 20)));
}

/// The leader's "at the end" for an older position is overtaken by the
/// record that landed after it: the consumer there does not wait for the
/// record after that one.
#[test]
fn an_end_from_before_a_record_landed_is_asked_again() {
    let mut r = relay(&[(G1, None)]);
    let mut l = Lead { ends: vec![10], written: 20, ..Lead::default() };
    let out = asks(&mut r, 0, 2, &[p(G1, 20)], 5_000);
    assert!(drive(&mut r, 0, out, &mut |o| l.answer(o)).is_empty());
    let out = asks(&mut r, 0, 1, &[p(G1, 10)], 5_000);
    let mut late = None;
    assert!(drive(&mut r, 0, out, &mut |o| {
        late = l.answer(o);
        None
    })
    .is_empty());
    assert!(matches!(late, Some(In::Read { .. })), "the leader answered the back ask: {late:?}");
    let landed = l.land(30);
    let mut out = Vec::new();
    r.handle(landed, 1, &mut out);
    assert_eq!(drive(&mut r, 1, out, &mut |o| l.answer(o)).len(), 1, "the one at the end");
    let mut out = Vec::new();
    r.handle(late.unwrap(), 1, &mut out);
    let got = drive(&mut r, 1, out, &mut |o| l.answer(o));
    assert_eq!(chunks(&got[0].1)[0].records.last_after(), Some(p(G1, 30)));
}

/// A consumer read a group to its end and went. The leader wrote on, and
/// nobody followed: a job that reads until it is told "at the end", from
/// that end or from an older position the relay still has, reads what was
/// written since.
#[test]
fn an_end_nobody_follows_is_the_leaders_to_tell() {
    for from_the_end in [true, false] {
        let mut wr = three_closed();
        let mut w = World::of(&wr, 0);
        let mut r = relay(&[(G1, None)]);
        let (got, end_pos) = follow(|f| ask(&mut w, &mut r, 1, f), FeedPos::start(G1));
        w.now = 3 * u64::from(plinth_core::feed::FEED_WAIT_MS_MAX);
        let out = tick(&mut r, w.now);
        w.run(&mut r, out);
        w.held.clear();
        wr.step(1, 2, true);
        let now = World::of(&wr, 0);
        (w.leader, w.history, w.applied) = (now.leader, now.history, now.applied);
        let from = if from_the_end { end_pos } else { FeedPos::start(G1) };
        let mut pos = from;
        let mut read = Vec::new();
        // The job ends at the first "at the end".
        for _ in 0..100 {
            let answer = ask(&mut w, &mut r, 1, at(pos));
            let c = &chunks(&answer)[0];
            read.extend(c.records.with_after().map(|(_, after)| after.last));
            pos = c.next;
            if c.at_end {
                break;
            }
        }
        let all = direct(&w, from).0;
        assert!(from_the_end || all.len() > got.len());
        assert_eq!(read, all.into_iter().map(|(mark, _)| mark).collect::<Vec<_>>(), "from the end: {from_the_end}");
    }
}

/// The end is followed no more once its consumers are gone, whatever comes
/// in between the time that runs out and the next tick: the leader's last word
/// about it is worth nothing to a consumer that comes long after.
#[test]
fn an_end_followed_no_more_is_asked_for_again() {
    let mut r = relay(&[(G1, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let out = asks(&mut r, 0, 1, &[p(G1, 10)], 5_000);
    assert!(drive(&mut r, 0, out, &mut |o| l.answer(o)).is_empty(), "waits at the end");
    let mut out = Vec::new();
    r.handle(In::Closed { conn: 1 }, 1, &mut out);
    // The time runs out, and the leader's answer comes before the tick.
    let late = 3 * u64::from(plinth_core::feed::FEED_WAIT_MS_MAX);
    r.handle(l.land(20), late, &mut out);
    out.extend(tick(&mut r, late + 20));
    drive(&mut r, late + 20, out, &mut |o| l.answer(o));
    l.ends.push(30);
    l.written = 30;
    let much_later = late + 60_000;
    let mut ask = |pos| {
        let out = asks(&mut r, much_later, 2, &[pos], 0);
        let got = drive(&mut r, much_later, out, &mut |o| l.answer(o));
        chunks(&got[0].1).to_vec()
    };
    assert_eq!(ask(p(G1, 10)), [records_to(G1, &[20], 20, false)]);
    assert_eq!(ask(p(G1, 20)), [records_to(G1, &[30], 30, true)]);
}

/// Nor is the word of a node that left the group worth anything once another
/// one is to be asked.
#[test]
fn an_end_told_by_a_node_that_left_the_group_is_asked_for_again() {
    for voters in [vec![N2], vec![]] {
        let mut r = relay(&[(G1, None)]);
        let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
        let out = asks(&mut r, 0, 1, &[p(G1, 10)], 5_000);
        assert!(drive(&mut r, 0, out, &mut |o| l.answer(o)).is_empty(), "waits at the end");
        let mut out = Vec::new();
        r.handle(l.land(20), 1, &mut out);
        drive(&mut r, 1, out, &mut |o| l.answer(o));
        let known = asks(&mut r, 2, 2, &[p(G1, 20)], 0);
        assert_eq!(known, vec![Out::Answer { conn: 2, id: 1, answer: Answer::Feed((vec![end(G1, p(G1, 20))], vec![], vec![])) }]);
        let gone = voters.is_empty();
        let mut out = Vec::new();
        r.handle(In::Groups(vec![GroupView { group: G1, voters, restored_as: None }]), 3, &mut out);
        out.extend(asks(&mut r, 4, 2, &[p(G1, 20)], 0));
        if gone {
            assert_eq!(out, vec![Out::Answer { conn: 2, id: 1, answer: Answer::Retry }], "no voter left: {out:?}");
        } else {
            assert!(!out.iter().any(|o| matches!(o, Out::Answer { .. })), "nobody told it yet: {out:?}");
            l.ends.push(30);
            l.written = 30;
            let got = drive(&mut r, 4, out, &mut |o| l.answer(o));
            assert_eq!(chunks(&got[0].1), [records_to(G1, &[30], 30, true)]);
        }
    }
}

/// The leader's answer at the followed end was cut: there is more, so a
/// consumer that has read it is not told that it is at the end, and gets
/// the rest. Once the leader says that nothing more is there, consumers
/// are told so at once, without another ask.
#[test]
fn an_end_that_moved_is_one_only_once_the_leader_says_so() {
    let mut r = relay(&[(G1, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let out = asks(&mut r, 0, 1, &[p(G1, 10)], 5_000);
    assert!(drive(&mut r, 0, out, &mut |o| l.answer(o)).is_empty());
    let (tail, _) = l.tail.take().expect("a tail ask");
    (l.ends, l.written) = (vec![10, 20, 30], 30);
    let mut out = Vec::new();
    r.handle(In::Read { ask: tail, result: Ok((vec![records_to(G1, &[20], 20, false)], vec![], vec![])) }, 1, &mut out);
    // The consumer asks on before the leader's next answer.
    let got = drive(&mut r, 1, out.iter().filter(|o| matches!(o, Out::Answer { .. })).cloned().collect(), &mut |_| None);
    assert_eq!(chunks(&got[0].1), [records_to(G1, &[20], 20, false)]);
    out.retain(|o| !matches!(o, Out::Answer { .. }));
    out.extend(asks(&mut r, 1, 1, &[p(G1, 20)], 0));
    let got = drive(&mut r, 1, out, &mut |o| l.answer(o));
    assert_eq!(got.len(), 1);
    assert_eq!(chunks(&got[0].1), [records_to(G1, &[30], 30, true)]);
    let out = asks(&mut r, 2, 1, &[p(G1, 30)], 0);
    let got = drive(&mut r, 2, out, &mut |o| l.answer(o));
    assert_eq!(chunks(&got[0].1), [end(G1, p(G1, 30))]);
    let asked = asks(&mut r, 3, 2, &[p(G1, 30)], 0);
    assert_eq!(asked, vec![Out::Answer { conn: 2, id: 1, answer: Answer::Feed((vec![end(G1, p(G1, 30))], vec![], vec![])) }], "followed: known");
}

/// A consumer that comes while the leader is asked already may have
/// written since the leader looked: "at the end" is told only to the one
/// that was there before.
#[test]
fn at_the_end_is_not_told_to_a_consumer_that_came_after_the_leader_was_asked() {
    let mut r = relay(&[(G1, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let mut late = None;
    let out = asks(&mut r, 0, 1, &[p(G1, 5)], 0);
    drive(&mut r, 0, out, &mut |o| match o {
        Out::Read { lane: Lane::Back, .. } => {
            late = l.answer(o);
            None
        }
        o => l.answer(o),
    });
    assert_eq!(asks(&mut r, 1, 2, &[p(G1, 5)], 0), vec![], "waits for the same answer");
    let mut out = Vec::new();
    r.handle(late.expect("asked"), 2, &mut out);
    let got: BTreeMap<u64, Answer> = drive(&mut r, 2, out, &mut |o| l.answer(o)).into_iter().collect();
    assert_eq!(chunks(&got[&1]), [records_to(G1, &[10], 10, true)]);
    assert_eq!(chunks(&got[&2]), [records_to(G1, &[10], 10, false)]);
}

/// A consumer that arrives while a tail `look` ask (`wait_ms = 0`) is already
/// in flight must not be settled as `at_end: true` on that earlier look's
/// reply; a fresh look must confirm the end for it so records committed before
/// its request are not missed.
#[test]
fn tail_look_does_not_settle_consumers_that_arrived_after_it_was_sent() {
    let mut r = relay(&[(G1, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    // Cache span ending at p(G1, 10) with grp.tail == None.
    let out = asks(&mut r, 0, 1, &[p(G1, 5)], 0);
    assert_eq!(drive(&mut r, 0, out, &mut |o| l.answer(o)).len(), 1);
    // Consumer 1 triggers a wait_ms = 0 tail look at p(G1, 10).
    let out = asks(&mut r, 1, 1, &[p(G1, 10)], 0);
    let [Out::Read { ask: look_ask, lane: Lane::Tail(0), wait_ms: 0, .. }] = &out[..] else {
        panic!("expected look tail ask, got {out:?}");
    };
    let look_ask = *look_ask;
    // Leader processed look_ask before record 20 committed; then record 20 commits.
    l.ends.push(20);
    l.written = 20;
    // Consumer 2 arrives after record 20 committed, while look_ask is still in flight.
    assert_eq!(asks(&mut r, 2, 2, &[p(G1, 10)], 0), vec![], "waits behind in-flight look");
    // Reply to look_ask arrives saying nothing was after p(G1, 10) when look_ask ran.
    let mut out = Vec::new();
    r.handle(In::Read { ask: look_ask, result: Ok((vec![end(G1, p(G1, 10))], vec![], vec![])) }, 3, &mut out);
    let got: BTreeMap<u64, Answer> = drive(&mut r, 3, out, &mut |o| l.answer(o)).into_iter().collect();
    assert_eq!(chunks(&got[&1]), [end(G1, p(G1, 10))]);
    assert_eq!(chunks(&got[&2]), [records_to(G1, &[20], 20, true)]);
}

/// A tail `look` reply that delivers records with `at_end: true` must not set
/// `tail_ends = true` while a consumer that arrived after the look was sent is
/// parked, lest that consumer receive `at_end: true` missing records committed
/// before its request.
#[test]
fn tail_chunk_with_newer_parked_consumer_does_not_set_tail_ends() {
    let mut r = relay(&[(G1, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let out = asks(&mut r, 0, 1, &[p(G1, 5)], 0);
    assert_eq!(drive(&mut r, 0, out, &mut |o| l.answer(o)).len(), 1);
    let out = asks(&mut r, 1, 1, &[p(G1, 10)], 0);
    let [Out::Read { ask: look_ask, lane: Lane::Tail(0), wait_ms: 0, .. }] = &out[..] else {
        panic!("expected look tail ask, got {out:?}");
    };
    let look_ask = *look_ask;
    // Leader processed look_ask seeing record 20, then record 30 commits before consumer 2 asks.
    l.ends.extend([20, 30]);
    l.written = 30;
    assert_eq!(asks(&mut r, 2, 2, &[p(G1, 10)], 0), vec![]);
    let mut out = Vec::new();
    r.handle(In::Read { ask: look_ask, result: Ok((vec![records_to(G1, &[20], 20, true)], vec![], vec![])) }, 3, &mut out);
    let got: BTreeMap<u64, Answer> = drive(&mut r, 3, out, &mut |o| l.answer(o)).into_iter().collect();
    assert_eq!(chunks(&got[&1]), [records_to(G1, &[20], 20, true)]);
    assert_eq!(chunks(&got[&2]), [records_to(G1, &[20], 20, false)]);
}

/// A late reply to a superseded `Lane::Tail` ask must not confirm `at_end` for
/// a group that stopped being followed and was later re-followed after new
/// records committed.
#[test]
fn superseded_tail_reply_does_not_confirm_at_end_after_unfollow() {
    let mut r = relay(&[(G1, None), (G2, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let old_tail = two_at_their_ends(&mut r, &mut l);
    // Populate a cached span ending at p(G1, 10) so re-asking p(G1, 10) after
    // unfollow re-follows it via Hit::AtEnd.
    let out = asks(&mut r, 0, 4, &[p(G1, 5)], 0);
    assert_eq!(drive(&mut r, 0, out, &mut |o| l.answer(o)).len(), 1);
    // Conn 1 closes; G1's tail expires while G2 stays followed, superseding
    // old_tail on Lane::Tail(0) with a tail ask for G2 only.
    let mut out = Vec::new();
    r.handle(In::Closed { conn: 1 }, 1, &mut out);
    let late = 3 * u64::from(plinth_core::feed::FEED_WAIT_MS_MAX);
    let out = tick(&mut r, late);
    let new_tail = out.iter().find_map(|o| match o {
        Out::Read { ask, lane: Lane::Tail(0), from, .. } if from.len() == 1 && from[0].pos.group == G2 => Some(*ask),
        _ => None,
    });
    assert!(new_tail.is_some_and(|a| a != old_tail), "old_tail must be superseded: {out:?}");
    // Record 20 commits on G1 after the leader flushed old_tail.
    l.ends.push(20);
    l.written = 20;
    // Conn 3 asks G1@10: G1 re-follows p(G1, 10) and issues a fresh look ask.
    let out = asks(&mut r, late + 1, 3, &[p(G1, 10)], 0);
    assert!(!out.iter().any(|o| matches!(o, Out::Answer { .. })), "must ask leader: {out:?}");
    let look_ask = out
        .iter()
        .find_map(|o| match o {
            Out::Read { ask, lane: Lane::Tail(0), wait_ms: 0, .. } => Some(*ask),
            _ => None,
        })
        .expect("fresh look on Lane::Tail(0)");
    // Late reply to superseded old_tail arrives saying G1@10 is at_end.
    let mut out = Vec::new();
    r.handle(
        In::Read { ask: old_tail, result: Ok((vec![end(G1, p(G1, 10)), end(G2, p(G2, 5))], vec![], vec![])) },
        late + 2,
        &mut out,
    );
    assert!(
        !out.iter().any(|o| matches!(o, Out::Answer { conn: 3, .. })),
        "superseded tail reply must not answer conn 3 at_end: {out:?}",
    );
    // Answering the fresh look delivers record 20 to conn 3.
    let mut out = Vec::new();
    r.handle(
        In::Read { ask: look_ask, result: Ok((vec![records_to(G1, &[20], 20, true), end(G2, p(G2, 5))], vec![], vec![])) },
        late + 3,
        &mut out,
    );
    let got: BTreeMap<u64, Answer> = drive(&mut r, late + 3, out, &mut |o| l.answer(o)).into_iter().collect();
    assert_eq!(chunks(&got[&3]), [records_to(G1, &[20], 20, true)]);
}

/// Even when no consumer is currently parked on a re-followed group, a late
/// reply to a superseded `Lane::Tail` ask must not set `tail_ends = true` and
/// hand a subsequent consumer a stale `at_end: true` from cache.
#[test]
fn superseded_tail_reply_does_not_mark_tail_ends_when_no_consumer_is_parked() {
    let mut r = relay(&[(G1, None), (G2, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let old_tail = two_at_their_ends(&mut r, &mut l);
    let out = asks(&mut r, 0, 4, &[p(G1, 5)], 0);
    assert_eq!(drive(&mut r, 0, out, &mut |o| l.answer(o)).len(), 1);
    let mut out = Vec::new();
    r.handle(In::Closed { conn: 1 }, 1, &mut out);
    let late = 3 * u64::from(plinth_core::feed::FEED_WAIT_MS_MAX);
    let out = tick(&mut r, late);
    assert!(out.iter().any(|o| matches!(o, Out::Read { ask, lane: Lane::Tail(0), from, .. } if *ask != old_tail && from.len() == 1 && from[0].pos.group == G2)));
    l.ends.push(20);
    l.written = 20;
    // Conn 3 re-follows G1@10, then disconnects before the late old_tail reply arrives.
    let out = asks(&mut r, late + 1, 3, &[p(G1, 10)], 0);
    assert!(!out.iter().any(|o| matches!(o, Out::Answer { .. })));
    let look_ask = out
        .iter()
        .find_map(|o| match o {
            Out::Read { ask, lane: Lane::Tail(0), wait_ms: 0, .. } => Some(*ask),
            _ => None,
        })
        .expect("fresh look on Lane::Tail(0)");
    let mut out = Vec::new();
    r.handle(In::Closed { conn: 3 }, late + 2, &mut out);
    // Late reply to superseded old_tail arrives while G1 has no live parked parts.
    let mut out = Vec::new();
    r.handle(
        In::Read { ask: old_tail, result: Ok((vec![end(G1, p(G1, 10)), end(G2, p(G2, 5))], vec![], vec![])) },
        late + 3,
        &mut out,
    );
    // Conn 5 asking G1@10 now must wait for the fresh look and see record 20, not cached at_end.
    let out = asks(&mut r, late + 4, 5, &[p(G1, 10)], 0);
    assert!(
        !out.iter().any(|o| matches!(o, Out::Answer { conn: 5, .. })),
        "superseded tail reply must not mark tail_ends=true for conn 5: {out:?}",
    );
    let mut out = Vec::new();
    r.handle(
        In::Read { ask: look_ask, result: Ok((vec![records_to(G1, &[20], 20, true), end(G2, p(G2, 5))], vec![], vec![])) },
        late + 5,
        &mut out,
    );
    let got: BTreeMap<u64, Answer> = drive(&mut r, late + 5, out, &mut |o| l.answer(o)).into_iter().collect();
    assert_eq!(chunks(&got[&5]), [records_to(G1, &[20], 20, false)]);
}

/// The leader refuses the ask at a followed end: until it is asked again
/// nobody follows the end, and a consumer that comes then hears of it only
/// once the leader has said so again.
#[test]
fn an_end_whose_ask_failed_is_not_told_before_the_leader_says_it_again() {
    let mut r = relay(&[(G1, None), (G2, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let ask = two_at_their_ends(&mut r, &mut l);
    let mut out = Vec::new();
    r.handle(In::Read { ask, result: Err(Upstream::Retry) }, 0, &mut out);
    out.extend(asks(&mut r, 1, 3, &[p(G1, 10)], 0));
    assert_eq!(out, vec![], "not followed now");
    let out = tick(&mut r, BACKOFF_MIN_MS);
    let got = drive(&mut r, BACKOFF_MIN_MS, out, &mut |o| match o {
        Out::Read { ask, from, wait_ms: 0, .. } => Some(In::Read { ask: *ask, result: Ok((from.iter().map(|f| end(f.pos.group, f.pos)).collect(), vec![], vec![])) }),
        _ => None,
    });
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!((got[0].0, chunks(&got[0].1)), (3, &[end(G1, p(G1, 10))][..]));
}

/// While the leader is asked whether an end still is one, no other ask
/// takes that one's place (a leader refuses a second while it reads for the
/// first): the next goes once it is answered, with what came meanwhile.
#[test]
fn a_look_at_an_end_is_not_replaced() {
    let mut r = relay(&[(G1, None), (G2, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    for g in [G1, G2] {
        let out = asks(&mut r, 0, 1, &[p(g, 5)], 0);
        assert_eq!(drive(&mut r, 0, out, &mut |o| l.answer(o)).len(), 1);
    }
    let looks = asks(&mut r, 1, 1, &[p(G1, 10)], 5_000);
    assert!(matches!(&looks[..], [Out::Read { lane: Lane::Tail(0), wait_ms: 0, .. }]), "{looks:?}");
    assert_eq!(asks(&mut r, 1, 2, &[p(G2, 10)], 5_000), vec![]);
    let mut asked = Vec::new();
    let got = drive(&mut r, 2, looks, &mut |o| {
        let Out::Read { ask, from, wait_ms, .. } = o else { panic!("{o:?}") };
        asked.push((from.len(), *wait_ms));
        (*wait_ms == 0).then(|| In::Read { ask: *ask, result: Ok((from.iter().map(|f| end(f.pos.group, f.pos)).collect(), vec![], vec![])) })
    });
    assert_eq!((got, asked), (vec![], vec![(1, 0), (2, 0), (2, plinth_core::feed::FEED_WAIT_MS_MAX)]));
}

/// The leader takes long to say whether the end the relay knew still is
/// one: the consumers wait for its word, however long the end was not
/// asked for, and none is forgotten.
#[test]
fn a_consumer_at_an_end_the_leader_is_slow_to_confirm_is_answered() {
    let mut r = relay(&[(G1, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let out = asks(&mut r, 0, 1, &[p(G1, 5)], 0);
    assert_eq!(drive(&mut r, 0, out, &mut |o| l.answer(o)).len(), 1);
    let mut slow = None;
    let mut now = 1;
    let mut out = asks(&mut r, now, 1, &[p(G1, 10)], 0);
    while now < STUCK_MS - 1_000 {
        let got = drive(&mut r, now, out, &mut |o| {
            slow = slow.take().or_else(|| l.answer(o));
            None
        });
        assert_eq!(got, vec![], "at {now}: the leader has not said so");
        now += 1_000;
        out = tick(&mut r, now);
    }
    r.handle(slow.expect("asked"), now, &mut out);
    let got = drive(&mut r, now, out, &mut |o| l.answer(o));
    assert_eq!(chunks(&got[0].1), [end(G1, p(G1, 10))]);
}

/// Consumers past the applied end of a history that lost their records:
/// the leader's rewind is theirs, each to its own newest checkpoint, and
/// what the relay holds of the group stays.
#[test]
fn positions_past_the_applied_end_of_another_history_are_rewound() {
    let (mut a, b, _) = lost_window();
    for _ in 0..4 {
        a.step(1, 2, false);
    }
    assert!(a.s.applied() > b.s.applied(), "precondition: past B's end");
    let mut w = world_after_loss(&a, &b);
    let mut r = relay(&[(G1, None)]);
    let leader = follow(|f| ask(&mut w, &mut r, 1, f), FeedPos::start(G1));
    let (seen, a_end) = direct(&World::of(&a, 0), FeedPos::start(G1));
    let kept = FeedPos { group: G1, seg: LogIndex(0), offset: 0, last: seen[0].0 };
    let backs = r.stats().back_positions;
    let mut out = Vec::new();
    for (conn, checkpoints) in [(2, vec![kept]), (3, vec![]), (4, vec![kept])] {
        r.handle(In::Ask { conn, id: 1, from: vec![FeedFrom { pos: a_end, checkpoints }], wait_ms: 5_000, max_bytes: 1 << 20 }, 0, &mut out);
    }
    let got: BTreeMap<u64, Answer> = w.run(&mut r, out).into_iter().collect();
    let to = |to| Answer::Feed((vec![], vec![], vec![FeedRewound { group: G1, to }]));
    assert_eq!(got, BTreeMap::from([(2, to(kept)), (3, to(FeedPos::start(G1))), (4, to(kept))]));
    assert_eq!((r.stats().back_positions - backs, r.stats().resets), (2, 0), "the leader asked once for each rewind");
    assert_eq!(follow(|f| ask(&mut w, &mut r, 1, f), FeedPos::start(G1)), leader);
}

/// The leader rewinds a position the info says is held: the info is of
/// another history, so it goes, and the consumer is told once.
#[test]
fn a_rewind_the_info_does_not_know_of_drops_the_info() {
    let mut r = relay(&[(G1, None)]);
    let out = asks(&mut r, 0, 1, &[p(G1, 10)], 5_000);
    let start = FeedPos::start(G1);
    let got = drive(&mut r, 0, out, &mut |o| match o {
        Out::Read { ask, .. } => Some(In::Read { ask: *ask, result: Ok((vec![], vec![], vec![FeedRewound { group: G1, to: start }])) }),
        o => Lead::default().answer(o),
    });
    assert_eq!(got, vec![(1, Answer::Feed((vec![], vec![], vec![FeedRewound { group: G1, to: start }])))]);
    assert_eq!(r.stats().resets, 1);
}

/// G1 is served by `l`; no voter knows a leader of G2.
fn without_a_leader_of_g2(l: &mut Lead, o: &Out) -> Option<In> {
    match o {
        Out::Info { ask, groups, .. } => {
            let (lost, led): (Vec<&GroupId>, Vec<&GroupId>) = groups.iter().partition(|g| **g == G2);
            Some(In::Info { ask: *ask, result: Ok((led.into_iter().map(|g| info_of(*g)).collect(), lost.into_iter().map(|g| (*g, None)).collect())) })
        }
        o => l.answer(o),
    }
}

/// A group without a leader: the other group of the same ask is answered
/// as if it were alone, with what is there, with what lands while it
/// waits, and when the wait is over.
#[test]
fn a_group_without_a_leader_holds_up_no_other() {
    let mut r = relay(&[(G1, None), (G2, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let g2 = p(G2, 5);
    let out = asks(&mut r, 0, 1, &[p(G1, 5), g2], 5_000);
    let got = drive(&mut r, 0, out, &mut |o| without_a_leader_of_g2(&mut l, o));
    assert_eq!(got.len(), 1, "answered at once: {got:?}");
    assert_eq!(chunks(&got[0].1), [records_to(G1, &[10], 10, true), busy(g2)], "G2 stays, and is not at its end");
    // G1's next record, while G2 is still without a leader.
    let mut now = 0;
    let out = asks(&mut r, now, 1, &[p(G1, 10), g2], 5_000);
    assert!(drive(&mut r, now, out, &mut |o| without_a_leader_of_g2(&mut l, o)).is_empty());
    while now < 2_000 {
        now += 20;
        let out = tick(&mut r, now);
        assert!(drive(&mut r, now, out, &mut |o| without_a_leader_of_g2(&mut l, o)).is_empty(), "nothing new at {now}");
    }
    let landed = l.land(20);
    let mut out = Vec::new();
    r.handle(landed, now, &mut out);
    let got = drive(&mut r, now, out, &mut |o| without_a_leader_of_g2(&mut l, o));
    assert_eq!(chunks(&got[0].1), [records_to(G1, &[20], 20, true), busy(g2)]);
    // Nothing new: the wait ends as G1's alone would.
    let out = asks(&mut r, now, 1, &[p(G1, 20), g2], 100);
    assert!(drive(&mut r, now, out, &mut |o| without_a_leader_of_g2(&mut l, o)).is_empty());
    let out = tick(&mut r, now + 100);
    let got = drive(&mut r, now + 100, out, &mut |o| without_a_leader_of_g2(&mut l, o));
    assert_eq!(chunks(&got[0].1), [end(G1, p(G1, 20)), busy(g2)]);
}

/// A read that takes long (S3) holds the records of the other groups
/// back for `SETTLE_MS` only; what it finds after the answer went is
/// there for the consumer's next ask, without another read.
#[test]
fn a_slow_read_delays_the_others_a_moment_and_is_kept() {
    let mut r = relay(&[(G1, None), (G2, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let start = FeedPos::start(G2);
    let mut lists = Vec::new();
    let mut s3_hangs = |o: &Out| match o {
        Out::List { req, .. } => {
            lists.push(*req);
            None
        }
        o => l.answer(o),
    };
    let out = asks(&mut r, 0, 1, &[p(G1, 5), start], 5_000);
    assert!(drive(&mut r, 0, out, &mut s3_hangs).is_empty(), "the read may end soon");
    let out = tick(&mut r, SETTLE_MS - 1);
    assert!(drive(&mut r, SETTLE_MS - 1, out, &mut s3_hangs).is_empty());
    let out = tick(&mut r, SETTLE_MS);
    let got = drive(&mut r, SETTLE_MS, out, &mut s3_hangs);
    assert_eq!(chunks(&got[0].1), [records_to(G1, &[10], 10, true), busy(start)]);
    // The next ask joins the read.
    let out = asks(&mut r, SETTLE_MS, 1, &[p(G1, 5), start], 0);
    assert!(drive(&mut r, SETTLE_MS, out, &mut s3_hangs).is_empty());
    let out = tick(&mut r, 2 * SETTLE_MS);
    assert_eq!(drive(&mut r, 2 * SETTLE_MS, out, &mut s3_hangs).len(), 1);
    assert_eq!(lists.len(), 1, "one read for both asks");
    // It ends with nobody waiting: S3 has the segment, one record in it.
    let wr = three_closed();
    let (seg, bytes) = wr.segs.iter().next().expect("a segment");
    let mut fetches = 0;
    let mut out = Vec::new();
    r.handle(In::Listed { req: lists[0], result: Ok(Some(*seg)) }, 2 * SETTLE_MS, &mut out);
    let mut s3 = |o: &Out| match o {
        Out::Fetch { req, offset, len, .. } => {
            fetches += 1;
            let from = *offset as usize;
            Some(In::Fetched { req: *req, asked: true, result: Ok(Some(bytes[from..(from + *len as usize).min(bytes.len())].to_vec())) })
        }
        Out::List { .. } => panic!("listed again"),
        _ => None,
    };
    assert!(drive(&mut r, 2 * SETTLE_MS, out, &mut s3).is_empty());
    let out = asks(&mut r, 2 * SETTLE_MS, 1, &[start], 5_000);
    let got = drive(&mut r, 2 * SETTLE_MS, out, &mut s3);
    assert!(!chunks(&got[0].1)[0].records.is_empty(), "{got:?}");
    assert_eq!(fetches, 1, "read once");
}

/// S3 fails for one group, and its leader cannot read the position either:
/// the other's records are sent, and a consumer with nothing else to get
/// hears "retry later". Both are asked again only after a pause, however
/// often the consumers ask. Once the leader can read it (its own disk has
/// the segment), the records come though S3 still fails.
#[test]
fn a_group_s3_fails_for_holds_up_no_other_and_is_served_by_the_leader() {
    let mut r = relay(&[(G1, None), (G2, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let start = FeedPos::start(G2);
    let (mut lists, mut leader_has) = (0, false);
    let mut run = |r: &mut Relay, now: u64, from: &[FeedPos], has: bool| {
        leader_has |= has;
        let out = asks(r, now, 1, from, 5_000);
        let got = drive(r, now, out, &mut |o| match o {
            Out::List { req, .. } => {
                lists += 1;
                Some(In::Listed { req: *req, result: Err("away".into()) })
            }
            Out::Read { ask, from, .. } if from[0].pos == start && !leader_has => Some(In::Read { ask: *ask, result: Err(Upstream::Retry) }),
            o => l.answer(o),
        });
        (got, lists)
    };
    for round in 0..5 {
        let (got, _) = run(&mut r, 0, &[p(G1, 5), start], false);
        // (Later ones get the first one's answer, by then an old one.)
        assert_eq!(chunks(&got[0].1), [records_to(G1, &[10], 10, round == 0), busy(start)]);
    }
    assert_eq!(run(&mut r, 0, &[p(G1, 10), start], false), (vec![(1, Answer::Retry)], 1), "S3 asked once");
    let now = BACKOFF_MIN_MS;
    assert_eq!(run(&mut r, now, &[start], false), (vec![(1, Answer::Retry)], 2), "once more after the pause");
    let (got, lists) = run(&mut r, now + BACKOFF_MAX_MS, &[start], true);
    assert_eq!(chunks(&got[0].1), [records_to(G2, &[10], 10, true)]);
    assert_eq!(lists, 3);
}

/// S3 takes a request, a listing or a read, and never answers: the
/// consumers there are served by the leader after a while, and until S3
/// answers again everyone is, at once, but for one read at a time that
/// tries it. An answer that comes after all is nobody's.
#[test]
fn a_position_s3_hangs_for_is_served_by_the_leader() {
    let stored = |o: &Out| match o {
        Out::Info { ask, groups, .. } => {
            let info = |g: &GroupId| FeedInfo { stored: LogIndex(9), ..info_of(*g) };
            Some(In::Info { ask: *ask, result: Ok((groups.iter().map(info).collect(), vec![])) })
        }
        _ => None,
    };
    for at in [FeedPos::start(G1), p(G1, 3)] {
        let mut r = relay(&[(G1, None), (G2, None)]);
        let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
        let mut hung = Vec::new();
        let mut run = |r: &mut Relay, now: u64, out: Vec<Out>| {
            let got = drive(r, now, out, &mut |o| match o {
                Out::Fetch { req, ask: false, .. } => Some(In::Fetched { req: *req, asked: false, result: Ok(None) }),
                // Hangs for the first two, then has no such object.
                Out::List { req, .. } | Out::Fetch { req, .. } => {
                    hung.push(*req);
                    (hung.len() > 2).then_some(In::Fetched { req: *req, asked: true, result: Ok(None) })
                }
                o => stored(o).or_else(|| l.answer(o)),
            });
            (got, hung.clone())
        };
        let mut out = asks(&mut r, 0, 1, &[at], 0);
        out.extend(asks(&mut r, 0, 2, &[at], 0));
        out.extend(tick(&mut r, S3_WAIT_MS - 1));
        let (got, asked) = run(&mut r, S3_WAIT_MS - 1, out);
        assert_eq!((got, asked.len()), (vec![], 1), "it may answer yet");
        // (Asked again within the time of its first ask.)
        let out = tick(&mut r, 2 * S3_WAIT_MS);
        let (mut got, asked) = run(&mut r, 2 * S3_WAIT_MS, out);
        got.sort_by_key(|(conn, _)| *conn);
        let records = |g| Answer::Feed((vec![records_to(g, &[10], 10, true)], vec![], vec![]));
        assert_eq!((got, asked.len()), (vec![(1, records(G1)), (2, records(G1))], 1), "from {at:?}");
        // Another position: the leader's at once.
        let other = FeedPos { group: G2, ..at };
        let out = asks(&mut r, 2 * S3_WAIT_MS, 3, &[other], 0);
        assert_eq!(run(&mut r, 2 * S3_WAIT_MS, out), (vec![(3, records(G2))], asked), "S3 is left alone");
        // After a pause one read tries S3, and the others do not wait for it.
        let now = 2 * S3_WAIT_MS + BACKOFF_MIN_MS;
        let tries = FeedPos { offset: at.offset + 1, seg: LogIndex(5), ..at };
        let mut out = asks(&mut r, now, 4, &[tries], 0);
        out.extend(asks(&mut r, now, 5, &[FeedPos { group: G2, ..tries }], 0));
        let (got, asked) = run(&mut r, now, out);
        assert_eq!((got, asked.len()), (vec![(5, records(G2))], 2));
        // It answers, so S3 is asked again, first for the same read (the
        // leader may have stored more meanwhile); the first request's late
        // answer changes nothing.
        let mut out = Vec::new();
        r.handle(In::Fetched { req: asked[0], asked: true, result: Ok(None) }, now, &mut out);
        assert_eq!(out, vec![], "nobody's");
        r.handle(In::Fetched { req: asked[1], asked: true, result: Ok(None) }, now, &mut out);
        let (got, asked) = run(&mut r, now, out);
        assert_eq!((got, asked.len()), (vec![(4, records(G1))], 3));
        let out = asks(&mut r, now, 6, &[FeedPos { offset: at.offset + 2, ..tries }], 0);
        let (got, asked) = run(&mut r, now, out);
        assert_eq!((got, asked.len()), (vec![(6, records(G1))], 4), "S3 is used again");
    }
}

/// S3 hangs while a consumer reads a segment the relay keeps a copy of:
/// that consumer goes on, without the leader, and what it reads tells
/// nothing of S3, so the others are served by their leader at once, but for
/// the one read that tries S3.
#[test]
fn a_kept_copy_is_read_whatever_s3_does_and_is_no_sign_of_it() {
    let wr = three_closed();
    let segs: Vec<LogIndex> = wr.segs.keys().copied().collect();
    let kept = at(FeedPos { seg: segs[0], ..FeedPos::start(G1) }).pos;
    let mut r = relay(&[(G1, None), (G2, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let mut hung = 0;
    let mut run = |r: &mut Relay, now: u64, out: Vec<Out>| {
        let got = drive(r, now, out, &mut |o| match o {
            Out::Info { ask, groups, .. } => {
                let info = |g: &GroupId| if *g == G1 { wr.info(segs[2].0) } else { FeedInfo { stored: LogIndex(9), ..info_of(*g) } };
                Some(In::Info { ask: *ask, result: Ok((groups.iter().map(info).collect(), vec![])) })
            }
            Out::Fetch { req, owner: G1, seg, offset, len, .. } => {
                let from = *offset as usize;
                let bytes = &wr.segs[seg];
                Some(In::Fetched { req: *req, asked: false, result: Ok(Some(bytes[from..(from + *len as usize).min(bytes.len())].to_vec())) })
            }
            Out::Fetch { req, ask: false, .. } => Some(In::Fetched { req: *req, asked: false, result: Ok(None) }),
            Out::Fetch { .. } | Out::List { .. } => {
                hung += 1;
                None
            }
            Out::Read { from, .. } if from[0].pos.group == G1 => panic!("the leader is asked for what is kept: {o:?}"),
            o => l.answer(o),
        });
        (got.into_iter().map(|(conn, a)| (conn, chunks(&a)[0].records.len())).collect::<Vec<_>>(), hung)
    };
    let out = asks(&mut r, 0, 1, &[p(G2, 3)], 0);
    assert_eq!(run(&mut r, 0, out), (vec![], 1), "S3 may answer yet");
    let out = tick(&mut r, S3_WAIT_MS);
    assert_eq!(run(&mut r, S3_WAIT_MS, out), (vec![(1, 1)], 1), "the leader's");
    let now = S3_WAIT_MS + BACKOFF_MIN_MS;
    let of_segment = |r: &mut Relay, conn| asks(r, now, conn, &[kept], 0);
    let out = of_segment(&mut r, 2);
    let (read, _) = run(&mut r, now, out);
    assert!(read.len() == 1 && read[0].1 > 0, "{read:?}");
    // The next one tries S3: what was read before was no try.
    let out = asks(&mut r, now, 3, &[p(G2, 4)], 0);
    assert_eq!(run(&mut r, now, out), (vec![], 2));
    for (conn, offset) in [(4, 5), (5, 6)] {
        let out = asks(&mut r, now, conn, &[p(G2, offset)], 0);
        assert_eq!(run(&mut r, now, out), (vec![(conn, 1)], 2), "the leader's at once");
        let out = of_segment(&mut r, 2);
        assert_eq!(run(&mut r, now, out), (read.clone(), 2), "from the copy, while another read tries S3");
    }
}

/// A kept copy that cannot be read is the leader's to replace, and no fault
/// of S3: the next position is read from S3.
#[test]
fn a_kept_copy_that_cannot_be_read_does_not_count_against_s3() {
    let mut r = relay(&[(G1, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let mut fetches = Vec::new();
    let mut run = |r: &mut Relay, conn: u64| {
        let out = asks(r, 0, conn, &[p(G1, conn)], 0);
        drive(r, 0, out, &mut |o| match o {
            Out::Info { ask, .. } => Some(In::Info { ask: *ask, result: Ok((vec![FeedInfo { stored: LogIndex(9), ..info_of(G1) }], vec![])) }),
            Out::Fetch { req, ask, .. } => {
                fetches.push(*ask);
                Some(In::Fetched { req: *req, asked: false, result: Err("bad disk".into()) })
            }
            o => l.answer(o),
        })
    };
    for conn in 1..=3 {
        let got = run(&mut r, conn);
        assert_eq!(chunks(&got[0].1), [records_to(G1, &[10], 10, true)]);
    }
    assert_eq!(fetches, [true, true, true]);
}

/// The leader cannot read G2's position now: the answers of the groups
/// asked with it are taken, and the next asks for it hold no position the
/// leader can answer at once.
#[test]
fn a_position_the_leader_refuses_holds_up_no_other() {
    const G3: GroupId = GroupId(3);
    let mut r = relay(&[(G1, None), (G2, None), (G3, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let mut back = Vec::new();
    let mut now = 0;
    for round in 0..4 {
        let mut out = asks(&mut r, now, 1, &[p(G1, 10), p(G2, 5)], 5_000);
        // Another consumer, of a group with old records.
        out.extend(asks(&mut r, now, 2, &[p(G3, round)], 5_000));
        let mut got = drive(&mut r, now, out, &mut |o| match o {
            Out::Read { ask, lane: Lane::Back | Lane::Slow, from, .. } => {
                back.push(from.iter().map(|f| f.pos.group).collect::<Vec<_>>());
                // As a leader: "retry later" only with nothing else to say.
                if back.last() == Some(&vec![G2]) {
                    return Some(In::Read { ask: *ask, result: Err(Upstream::Retry) });
                }
                let answer = |f: &FeedFrom| if f.pos.group == G2 { busy(f.pos) } else { l.chunk(f.pos) };
                Some(In::Read { ask: *ask, result: Ok((from.iter().map(answer).collect(), vec![], vec![])) })
            }
            o => l.answer(o),
        });
        got.sort_by_key(|(conn, _)| *conn);
        assert_eq!(got[0], (1, Answer::Retry), "nothing new but G2 to retry");
        assert_eq!(chunks(&got[1].1), [records_to(G3, &[10], 10, true)]);
        now += BACKOFF_MAX_MS;
    }
    assert!(back[0].contains(&G2));
    assert_eq!(back.iter().filter(|b| b.contains(&G2)).count(), 4, "{back:?}");
    assert!(back.iter().skip(1).all(|b| !b.contains(&G2) || b.len() == 1), "alone after the first: {back:?}");
    assert_eq!(back.iter().flatten().filter(|g| **g == G1).count(), 1, "G1 waits at its end: {back:?}");
}

/// The leader waits for S3 to read G2's position, which it could not read
/// before, and answers late: meanwhile G1's positions, and another one of
/// G2, are asked of it and answered.
#[test]
fn a_position_the_leader_is_slow_to_read_holds_up_no_other() {
    let mut r = relay(&[(G1, None), (G2, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let slow = p(G2, 5);
    let mut held = Vec::new();
    let mut waits = false;
    let mut run = |r: &mut Relay, now: u64, out: Vec<Out>, waits: &mut bool| {
        let got = drive(r, now, out, &mut |o| match o {
            Out::Read { ask, from, .. } if from.iter().any(|f| f.pos == slow) => {
                held.push(*ask);
                let mut busy = |f: &FeedFrom| if f.pos == slow { busy(f.pos) } else { l.chunk(f.pos) };
                (!*waits).then(|| In::Read { ask: *ask, result: Ok((from.iter().map(&mut busy).collect(), vec![], vec![])) })
            }
            o => l.answer(o),
        });
        (got, held.clone())
    };
    let out = asks(&mut r, 0, 1, &[slow], 0);
    assert_eq!(run(&mut r, 0, out, &mut waits).0, vec![(1, Answer::Retry)]);
    waits = true;
    let mut now = BACKOFF_MIN_MS;
    let out = asks(&mut r, now, 1, &[slow], 0);
    let (got, held) = run(&mut r, now, out, &mut waits);
    assert_eq!((got, held.len()), (vec![], 2), "the leader reads");
    for (conn, pos) in [(2, p(G1, 5)), (3, p(G2, 7)), (4, p(G1, 6))] {
        now += 1;
        let out = asks(&mut r, now, conn, &[pos], 0);
        let (got, _) = run(&mut r, now, out, &mut waits);
        assert_eq!(got.len(), 1, "{pos:?} waits for the other");
        assert_eq!(chunks(&got[0].1), [records_to(pos.group, &[10], 10, true)]);
    }
    let mut out = Vec::new();
    r.handle(In::Read { ask: held[1], result: Ok((vec![records_to(G2, &[10], 10, true)], vec![], vec![])) }, now, &mut out);
    let (got, held) = run(&mut r, now, out, &mut waits);
    assert_eq!((got.len(), held.len()), (1, 2));
    assert_eq!((got[0].0, chunks(&got[0].1)), (1, &[records_to(G2, &[10], 10, true)][..]));
}

/// A leader answers an ask whose reads do not come back when it gives them
/// up, `STUCK_MS` after its wait and a tick later: it is no hung node, and
/// what the relay knows of its other groups stays.
#[test]
fn a_leader_that_gives_a_read_up_is_not_taken_for_lost() {
    let mut r = relay(&[(G1, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let mut late = None;
    let out = asks(&mut r, 0, 1, &[p(G1, 5)], 10_000);
    let got = drive(&mut r, 0, out, &mut |o| match o {
        Out::Read { ask, .. } => {
            late = Some(*ask);
            None
        }
        o => l.answer(o),
    });
    assert_eq!(got, vec![]);
    let now = STUCK_MS + 100;
    let mut out = tick(&mut r, now);
    r.handle(In::Read { ask: late.expect("asked"), result: Ok((vec![busy(p(G1, 5))], vec![], vec![])) }, now, &mut out);
    assert_eq!(out, vec![Out::Answer { conn: 1, id: 1, answer: Answer::Retry }]);
    assert_eq!(r.stats().resets, 0);
}

/// The leader answers one position "not now" (neither records nor its
/// end): that part is to be retried, after a pause, and is not taken for
/// the group's end.
#[test]
fn a_position_the_leader_has_no_answer_for_yet_is_retried() {
    let mut r = relay(&[(G1, None)]);
    let mut reads = 0;
    let mut not_now = |o: &Out| match o {
        Out::Read { ask, lane, from, .. } => {
            assert_eq!(*lane, Lane::Back, "no end to follow");
            reads += 1;
            Some(In::Read { ask: *ask, result: Ok((vec![busy(from[0].pos)], vec![], vec![])) })
        }
        o => Lead::default().answer(o),
    };
    for _ in 0..3 {
        let out = asks(&mut r, 0, 1, &[p(G1, 5)], 5_000);
        assert_eq!(drive(&mut r, 0, out, &mut not_now), vec![(1, Answer::Retry)]);
    }
    assert_eq!(reads, 1, "once, then a pause");
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let out = asks(&mut r, BACKOFF_MIN_MS, 1, &[p(G1, 5)], 5_000);
    let got = drive(&mut r, BACKOFF_MIN_MS, out, &mut |o| l.answer(o));
    assert_eq!(chunks(&got[0].1), [records_to(G1, &[10], 10, true)]);
}

/// Two consumers wait, at the ends of G1 and G2 (5): the tail ask.
fn two_at_their_ends(r: &mut Relay, l: &mut Lead) -> u64 {
    let mut tail = None;
    let mut out = asks(r, 0, 1, &[p(G1, 10)], 10_000);
    out.extend(asks(r, 0, 2, &[p(G2, 5)], 10_000));
    let got = drive(r, 0, out, &mut |o| match o {
        Out::Read { ask, lane: Lane::Tail(_), from, .. } => {
            tail = Some((*ask, from.len()));
            None
        }
        Out::Read { ask, from, .. } => Some(In::Read { ask: *ask, result: Ok((from.iter().map(|f| end(f.pos.group, f.pos)).collect(), vec![], vec![])) }),
        o => l.answer(o),
    });
    assert!(got.is_empty(), "both wait");
    let (ask, groups) = tail.expect("a tail ask");
    assert_eq!(groups, 2, "one tail ask for both");
    ask
}

/// One of the ends a tail ask follows cannot be read now: its consumer is
/// to retry, and the other group is followed on without it.
#[test]
fn an_end_the_leader_refuses_leaves_the_tail_of_the_others() {
    let mut r = relay(&[(G1, None), (G2, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let ask = two_at_their_ends(&mut r, &mut l);
    let mut out = Vec::new();
    r.handle(In::Read { ask, result: Ok((vec![end(G1, p(G1, 10)), busy(p(G2, 5))], vec![], vec![])) }, 0, &mut out);
    let mut retries = 0;
    let mut now = 0;
    for _ in 0..20 {
        let got = drive(&mut r, now, std::mem::take(&mut out), &mut |o| match o {
            Out::Read { ask, from, lane, .. } if from.iter().any(|f| f.pos.group == G2) => {
                assert_eq!((*lane, from.len()), (Lane::Slow, 1));
                Some(In::Read { ask: *ask, result: Err(Upstream::Retry) })
            }
            o => l.answer(o),
        });
        now += 100;
        out = tick(&mut r, now);
        for (conn, a) in got {
            assert_eq!((conn, a), (2, Answer::Retry), "only G2's consumer hears of it");
            retries += 1;
            out.extend(asks(&mut r, now, conn, &[p(G2, 5)], 10_000));
        }
    }
    assert!(retries > 10, "{retries}");
    let landed = l.land(20);
    r.handle(landed, now, &mut out);
    let got = drive(&mut r, now, out, &mut |o| l.answer(o));
    assert!(got.iter().any(|(conn, a)| *conn == 1 && *a != Answer::Retry), "G1's record: {got:?}");
}

/// The same at an end the relay knows from the answer that brought its
/// consumer there, records and all: its consumer is to retry, not told that
/// it is at the end, and the position is asked alone until the leader says
/// that it is the end after all.
#[test]
fn an_end_reached_with_records_that_the_leader_refuses_is_no_end() {
    let mut r = relay(&[(G1, None), (G2, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let mut tail = None;
    // The consumers read up to their ends, then wait there.
    let mut out = asks(&mut r, 0, 1, &[p(G1, 5)], 0);
    out.extend(asks(&mut r, 0, 2, &[p(G2, 5)], 0));
    assert_eq!(drive(&mut r, 0, out, &mut |o| l.answer(o)).len(), 2);
    let mut out = asks(&mut r, 0, 1, &[p(G1, 10)], 10_000);
    out.extend(asks(&mut r, 0, 2, &[p(G2, 10)], 10_000));
    let got = drive(&mut r, 0, out, &mut |o| {
        let Out::Read { ask, lane: Lane::Tail(_), from, wait_ms, .. } = o else { panic!("the ends are known: {o:?}") };
        tail = Some(*ask);
        (*wait_ms == 0).then(|| In::Read { ask: *ask, result: Ok((from.iter().map(|f| end(f.pos.group, f.pos)).collect(), vec![], vec![])) })
    });
    assert_eq!(got, vec![]);
    let mut out = Vec::new();
    r.handle(In::Read { ask: tail.expect("a tail ask"), result: Ok((vec![end(G1, p(G1, 10)), busy(p(G2, 10))], vec![], vec![])) }, 0, &mut out);
    let mut refuses = |r: &mut Relay, now: u64, out: Vec<Out>, by: fn(u64) -> In| {
        let mut lanes = Vec::new();
        let got = drive(r, now, out, &mut |o| match o {
            Out::Read { ask, lane, from, .. } if from.iter().any(|f| f.pos.group == G2) => {
                lanes.push((*lane, from.len()));
                (*lane == Lane::Slow).then(|| by(*ask))
            }
            o => l.answer(o),
        });
        (got, lanes)
    };
    let refused = |ask| In::Read { ask, result: Err(Upstream::Retry) };
    assert_eq!(refuses(&mut r, 0, out, refused), (vec![(2, Answer::Retry)], vec![]), "there is more, which cannot be read");
    // Asked with no wait too: never at the end.
    let out = asks(&mut r, 1, 2, &[p(G2, 10)], 0);
    assert_eq!(refuses(&mut r, 1, out, refused), (vec![(2, Answer::Retry)], vec![]), "a pause");
    let out = asks(&mut r, BACKOFF_MAX_MS, 2, &[p(G2, 10)], 10_000);
    assert_eq!(refuses(&mut r, BACKOFF_MAX_MS, out, refused), (vec![(2, Answer::Retry)], vec![(Lane::Slow, 1)]), "asked alone");
    // The end after all: followed again.
    let now = 3 * BACKOFF_MAX_MS;
    let out = asks(&mut r, now, 2, &[p(G2, 10)], 10_000);
    let at_end = |ask| In::Read { ask, result: Ok((vec![end(G2, p(G2, 10))], vec![], vec![])) };
    assert_eq!(refuses(&mut r, now, out, at_end), (vec![], vec![(Lane::Slow, 1), (Lane::Tail(0), 2)]));
}

/// A leader refuses a tail ask while it reads for the one before on the
/// connection: it is sent again, and no consumer hears of it. Refused
/// again, it is the positions: their consumers are to retry.
#[test]
fn a_tail_ask_refused_once_is_sent_again() {
    let mut r = relay(&[(G1, None), (G2, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let ask = two_at_their_ends(&mut r, &mut l);
    let mut out = Vec::new();
    r.handle(In::Read { ask, result: Err(Upstream::Retry) }, 0, &mut out);
    assert_eq!(out, vec![], "a pause first");
    let out = tick(&mut r, BACKOFF_MIN_MS);
    let [Out::Read { ask, lane: Lane::Tail(0), from, .. }] = &out[..] else { panic!("{out:?}") };
    assert_eq!(from.len(), 2);
    let mut out = Vec::new();
    r.handle(In::Read { ask: *ask, result: Err(Upstream::Retry) }, BACKOFF_MIN_MS, &mut out);
    out.extend(tick(&mut r, 3 * BACKOFF_MIN_MS));
    let got = drive(&mut r, 3 * BACKOFF_MIN_MS, out, &mut |o| match o {
        Out::Read { ask, lane, .. } => {
            assert_eq!(*lane, Lane::Slow);
            Some(In::Read { ask: *ask, result: Err(Upstream::Retry) })
        }
        o => l.answer(o),
    });
    assert_eq!(got.into_iter().collect::<BTreeMap<_, _>>(), BTreeMap::from([(1, Answer::Retry), (2, Answer::Retry)]));
}

/// Five closed S3 segments without feed records in a row (the feed was
/// off): each ask moves the consumer on by one of them, so the stretch is
/// crossed however long it is, and no segment is read twice.
#[test]
fn a_long_stretch_of_s3_without_feed_records_is_crossed_a_segment_an_ask() {
    let mut wr = wide_writer(200);
    let last = *wr.segs.keys().last().unwrap();
    for _ in 0..8 {
        wr.apply(1, &[]);
    }
    wr.step(1, 1, true);
    wr.step(1, 1, true);
    let after = *wr.segs.keys().last().unwrap();
    let mut bytes = Vec::new();
    for _ in 0..40 {
        plinth_state::codec::put_record(&mut bytes, &[1; 100]);
    }
    let closed = &wr.segs[wr.segs.keys().next().unwrap()];
    bytes.extend_from_slice(&closed[closed.len() - plinth_state::warm::TRAILER_BYTES..]);
    let quiet: Vec<LogIndex> = (1..=5).map(|i| LogIndex(last.0 + i)).collect();
    assert!(quiet[4] < after, "names between them: {:?}", wr.segs.keys());
    for q in &quiet {
        wr.segs.insert(*q, bytes.clone());
    }
    // The stretch begins the group's feed.
    wr.segs.retain(|s, _| *s >= quiet[0]);
    let mut w = World::of(&wr, after.0);
    let mut r = relay(&[(G1, None)]);
    let mut pos = FeedPos::start(G1);
    for next in &quiet[1..] {
        let Answer::Feed((chunks, _, _)) = ask_max(&mut w, &mut r, at(pos), 1 << 10) else { panic!("retry") };
        let to = FeedPos { seg: *next, ..pos };
        assert_eq!(chunks, [FeedChunk { group: G1, records: FeedRecords::new(), next: to, at_end: false }], "on by one segment");
        assert!(!w.fetches.iter().any(|(_, s)| s == next), "the next is read by the next ask");
        pos = to;
    }
    let starts = w.fetches.len();
    assert!(starts <= 3 * 4, "a small window, then wide ones: {starts} reads");
}

/// Listing S3 takes longer than an info is fresh: the leader is asked all
/// the same once the listing found nothing.
#[test]
fn a_listing_slower_than_the_info_is_fresh_ends() {
    let mut r = relay(&[(G1, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let mut now = 0;
    let mut out = asks(&mut r, now, 1, &[FeedPos::start(G1)], 10_000);
    for round in 0.. {
        assert!(round < 5, "listed again and again");
        let mut listing = None;
        let got = drive(&mut r, now, std::mem::take(&mut out), &mut |o| match o {
            Out::List { req, .. } => {
                listing = Some(*req);
                None
            }
            o => l.answer(o),
        });
        if let Some((_, a)) = got.first() {
            assert_eq!(chunks(a)[0].records.len(), 1);
            break;
        }
        now += INFO_REFRESH_MS + 200;
        r.handle(In::Listed { req: listing.expect("a listing"), result: Ok(None) }, now, &mut out);
    }
}

/// S3's copy of a segment ends inside a feed record: the leader's copy is
/// read, not the same bytes again and again.
#[test]
fn a_record_past_the_end_of_an_s3_segment_is_read_from_the_leader() {
    let wr = three_closed();
    let seg = *wr.segs.keys().next().unwrap();
    let mut w = World::of(&wr, seg.0);
    let (_, closing_at) = closing_mark(&wr.segs[&seg]);
    w.s3.get_mut(&(G1, seg)).unwrap().truncate(closing_at as usize + 20);
    let leader = direct(&w, FeedPos::start(G1));
    let mut r = relay(&[(G1, None)]);
    assert_eq!(follow(|f| ask(&mut w, &mut r, 1, f), FeedPos::start(G1)), leader);
}

/// The group's info comes with a newer term: whoever waits, for S3 or at
/// the end, starts again under it.
#[test]
fn parts_that_wait_start_again_when_the_info_is_of_a_newer_term() {
    let mut r = relay(&[(G1, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let (mut term, mut lists) = (1, Vec::new());
    let mut node = |term: u64, lists: &mut Vec<u64>, o: &Out| match o {
        Out::List { req, .. } => {
            lists.push(*req);
            None
        }
        Out::Info { ask, .. } => Some(In::Info { ask: *ask, result: Ok((vec![FeedInfo { term, ..info_of(G1) }], vec![])) }),
        o => l.answer(o),
    };
    let mut out = asks(&mut r, 0, 1, &[p(G1, 10)], 10_000);
    out.extend(asks(&mut r, 0, 2, &[FeedPos::start(G1)], 10_000));
    assert!(drive(&mut r, 0, out, &mut |o| node(term, &mut lists, o)).is_empty());
    assert_eq!(lists.len(), 1);
    // A third consumer's position needs the info again, a second later.
    term = 2;
    let now = INFO_REFRESH_MS;
    let out = asks(&mut r, now, 3, &[p(G1, 5)], 10_000);
    assert_eq!(drive(&mut r, now, out, &mut |o| node(term, &mut lists, o)).len(), 1);
    assert_eq!(lists.len(), 2, "S3 is listed again");
    let mut out = Vec::new();
    r.handle(In::Listed { req: lists[0], result: Ok(None) }, now, &mut out);
    assert!(out.is_empty(), "the old listing is nobody's");
    r.handle(In::Listed { req: lists[1], result: Ok(None) }, now, &mut out);
    let got = drive(&mut r, now, out, &mut |o| node(term, &mut lists, o));
    assert_eq!(got.iter().map(|(c, _)| *c).collect::<Vec<_>>(), [2], "{got:?}");
    assert_eq!(l.back.iter().filter(|o| **o == 10).count(), 2, "the end asked again: {:?}", l.back);
}

/// Each group's cache has its own bound, and there may be thousands of
/// groups: together they stay below `cache_total`. A group that is read keeps
/// its records, however many others come and go.
#[test]
fn all_caches_together_are_bounded_and_the_group_read_last_keeps_its_own() {
    const TOTAL: usize = 40_000;
    let groups: Vec<_> = (1..=400).map(|g| (GroupId(g), None)).collect();
    let mut r = relay_of(Config { cache_total: TOTAL, ..Config::default() }, &groups);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let mut read = |r: &mut Relay, now: u64, g: GroupId| {
        let out = asks(r, now, 1, &[p(g, 3)], 0);
        assert_eq!(drive(r, now, out, &mut |o| l.answer(o)).len(), 1);
        l.back.len()
    };
    let (mut most, mut asked) = (0, read(&mut r, 0, G1));
    for (i, &(g, _)) in groups.iter().enumerate().skip(1) {
        let now = i as u64;
        asked += 1;
        assert_eq!(read(&mut r, now, g), asked, "the leader's");
        assert_eq!(read(&mut r, now, G1), asked, "kept");
        most = most.max(r.cached_bytes());
    }
    assert!(most <= TOTAL && most > TOTAL / 2, "{most}");
    assert_eq!(read(&mut r, 1_000, G2), asked + 1, "read long ago: gone");
}

/// After an outage every group's reader may be behind, and each read there is
/// a connection to S3 and an open file: only so many go at once, and the
/// others get the places that come free. Once S3 fails they do not wait for
/// one: the leaders serve them.
#[test]
fn only_so_many_reads_ask_s3_at_once() {
    let n = 3 * S3_JOBS_MAX as u64;
    let groups: Vec<_> = (1..=n).map(|g| (GroupId(g), None)).collect();
    for from in [FeedPos::start(G1), p(G1, 3)] {
        for hangs in [false, true] {
            let mut r = relay(&groups);
            let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
            let (mut open, mut total) = (std::collections::VecDeque::new(), 0);
            let mut answer = |o: &Out, open: &mut std::collections::VecDeque<u64>| match o {
                Out::Info { ask, groups, .. } => {
                    let info = |g: &GroupId| FeedInfo { stored: LogIndex(9), ..info_of(*g) };
                    Some(In::Info { ask: *ask, result: Ok((groups.iter().map(info).collect(), vec![])) })
                }
                Out::Fetch { req, ask: false, .. } => Some(In::Fetched { req: *req, asked: false, result: Ok(None) }),
                Out::List { req, .. } | Out::Fetch { req, .. } => {
                    open.push_back(*req);
                    total += 1;
                    assert!(open.len() <= S3_JOBS_MAX, "{} at once", open.len());
                    None
                }
                o => l.answer(o),
            };
            let mut got = Vec::new();
            for (g, _) in &groups {
                let out = asks(&mut r, 0, g.0, &[FeedPos { group: *g, ..from }], 0);
                got.extend(drive(&mut r, 0, out, &mut |o| answer(o, &mut open)));
            }
            assert_eq!((got.len(), open.len()), (0, S3_JOBS_MAX));
            if hangs {
                let out = tick(&mut r, S3_WAIT_MS);
                got.extend(drive(&mut r, S3_WAIT_MS, out, &mut |o| answer(o, &mut open)));
            }
            while let Some(req) = open.pop_front().filter(|_| !hangs) {
                let mut out = Vec::new();
                r.handle(In::Fetched { req, asked: true, result: Ok(None) }, 1, &mut out);
                got.extend(drive(&mut r, 1, out, &mut |o| answer(o, &mut open)));
            }
            let mut conns: Vec<u64> = got.iter().map(|(c, _)| *c).collect();
            conns.sort_unstable();
            assert_eq!(conns, (1..=n).collect::<Vec<_>>(), "from {from:?}, hangs: {hangs}");
            assert!(got.iter().all(|(_, a)| chunks(a)[0].records.len() == 1));
            assert_eq!(total, if hangs { S3_JOBS_MAX } else { n as usize });
        }
    }
}

/// Overflow healthy led groups omitted from both `infos` and `not_leader` when
/// a leader hits the `FeedInfo` frame budget must be re-enqueued cleanly
/// without resetting or backing off, and ordered fairly so higher-ID groups
/// are not starved by lower-ID refreshes.
#[test]
fn truncated_feed_info_requeues_omitted_groups_without_reset_or_backoff() {
    const G3: GroupId = GroupId(3);
    let mut r = relay(&[(G1, None), (G2, None), (G3, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    // Leader returns at most one `FeedInfo` per reply, omitting the rest from
    // both `infos` and `not_leader`.
    let out = asks(&mut r, 0, 1, &[p(G1, 5), p(G2, 5), p(G3, 5)], 0);
    let got = drive(&mut r, 0, out, &mut |o| match o {
        Out::Info { ask, groups, .. } => {
            let first = groups[0];
            Some(In::Info { ask: *ask, result: Ok((vec![info_of(first)], vec![])) })
        }
        o => l.answer(o),
    });
    assert_eq!(got.len(), 1, "all three groups must resolve across truncated replies: {got:?}");
    assert_eq!(chunks(&got[0].1).len(), 3);
    assert_eq!((r.stats().resets, r.stats().failures), (0, 0), "truncation must not reset or back off");
    // Steady-state refresh: G1, G2, G3 all refresh at INFO_REFRESH_MS; while
    // G2's round is in flight, G1 becomes due for refresh again. Deferred G3
    // must be requested ahead of G1 so higher-ID groups cannot starve.
    let mut now = INFO_REFRESH_MS;
    let out = asks(&mut r, now, 2, &[p(G1, 6), p(G2, 6), p(G3, 6)], 0);
    let [Out::Info { ask: ask1, groups: g1, .. }] = &out[..] else {
        panic!("expected first refresh info ask, got {out:?}");
    };
    assert_eq!(g1, &[G1, G2, G3]);
    let mut out = Vec::new();
    r.handle(In::Info { ask: *ask1, result: Ok((vec![info_of(G1)], vec![])) }, now, &mut out);
    let ask2 = out
        .iter()
        .find_map(|o| match o {
            Out::Info { ask, groups, .. } => {
                assert_eq!(groups, &[G2, G3]);
                Some(*ask)
            }
            _ => None,
        })
        .expect("second info ask for omitted G2, G3");
    now += INFO_REFRESH_MS;
    let mut out = asks(&mut r, now, 3, &[p(G1, 7)], 0);
    assert!(!out.iter().any(|o| matches!(o, Out::Info { .. })), "ask2 still in flight on info lane");
    r.handle(In::Info { ask: ask2, result: Ok((vec![info_of(G2)], vec![])) }, now, &mut out);
    let next_groups = out
        .iter()
        .find_map(|o| match o {
            Out::Info { groups, .. } => Some(groups.clone()),
            _ => None,
        })
        .expect("third info ask must follow for omitted G3");
    assert_eq!(next_groups[0], G3, "deferred G3 must precede newly queued G1: {next_groups:?}");
    assert_eq!((r.stats().resets, r.stats().failures), (0, 0));
}

/// If a `FeedInfo` reply returns `infos = []` and omits requested groups, the
/// relay must treat them as failed and back off instead of spinning tightly or
/// leaving them stuck forever.
#[test]
fn empty_feed_info_reply_backs_off_omitted_groups() {
    let mut r = relay(&[(G1, None)]);
    let out = asks(&mut r, 0, 1, &[p(G1, 5)], 0);
    let [Out::Info { ask, groups, .. }] = &out[..] else {
        panic!("expected info ask, got {out:?}");
    };
    assert_eq!(groups, &[G1]);
    let mut out = Vec::new();
    r.handle(In::Info { ask: *ask, result: Ok((vec![], vec![])) }, 0, &mut out);
    assert!(!out.iter().any(|o| matches!(o, Out::Info { .. })), "empty info reply must back off, not spin: {out:?}");
    assert_eq!(r.stats().failures, 1);
    let out = tick(&mut r, BACKOFF_MIN_MS);
    assert!(out.iter().any(|o| matches!(o, Out::Info { groups, .. } if groups == &[G1])), "must retry after backoff: {out:?}");
}

/// After a sole followed group expires (`tail_gen` bumps) and is re-followed
/// via `Lane::Back` before the old long-poll `Lane::Tail` ask returns,
/// `send_tails` must not reuse the stale tail ask and its late reply must not
/// set `tail_ends = true`.
#[test]
fn stale_long_poll_tail_ask_is_not_reused_after_unfollow_and_refollow() {
    let mut r = relay(&[(G1, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let out = asks(&mut r, 0, 1, &[p(G1, 10)], 5_000);
    assert!(drive(&mut r, 0, out, &mut |o| l.answer(o)).is_empty());
    let (ask1, _) = l.tail.take().expect("initial long-poll tail ask");
    let mut out = Vec::new();
    r.handle(In::Closed { conn: 1 }, 1, &mut out);
    let t = 2 * u64::from(plinth_core::feed::FEED_WAIT_MS_MAX) + 1;
    let out = tick(&mut r, t);
    assert!(out.is_empty(), "no followed groups remain: {out:?}");
    let out = asks(&mut r, t + 1, 2, &[p(G1, 10)], 0);
    let mut back_ask = None;
    assert!(drive(&mut r, t + 1, out, &mut |o| match o {
        Out::Read { ask, lane: Lane::Back, .. } => {
            back_ask = Some(*ask);
            None
        }
        o => l.answer(o),
    })
    .is_empty());
    let back_ask = back_ask.expect("back ask for G1@10");
    l.ends.push(20);
    l.written = 20;
    let mut out = Vec::new();
    r.handle(In::Read { ask: back_ask, result: Ok((vec![end(G1, p(G1, 10))], vec![], vec![])) }, t + 2, &mut out);
    let new_tail = out.iter().find_map(|o| match o {
        Out::Read { ask, lane: Lane::Tail(0), .. } => Some(*ask),
        _ => None,
    });
    assert!(new_tail.is_some_and(|a| a != ask1), "send_tails must not reuse stale ask1: {out:?}");
    let mut out = Vec::new();
    r.handle(In::Read { ask: ask1, result: Ok((vec![end(G1, p(G1, 10))], vec![], vec![])) }, t + 3, &mut out);
    let out = asks(&mut r, t + 4, 3, &[p(G1, 10)], 0);
    assert!(!out.iter().any(|o| matches!(o, Out::Answer { conn: 3, .. })), "stale tail reply must not set tail_ends: {out:?}");
    let got = drive(&mut r, t + 4, out, &mut |o| l.answer(o));
    assert_eq!(chunks(&got[0].1), [records_to(G1, &[20], 20, true)]);
}

/// An in-flight `wait_ms = 0` tail `look` ask kept as `active` across a
/// group's unfollow (`tail_gen` bump) and re-follow must not set
/// `tail_ends = true` when its stale reply arrives.
#[test]
fn stale_look_tail_ask_does_not_set_tail_ends_after_unfollow_and_refollow() {
    let mut r = relay(&[(G1, None)]);
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let out = asks(&mut r, 0, 1, &[p(G1, 5)], 0);
    assert_eq!(drive(&mut r, 0, out, &mut |o| l.answer(o)).len(), 1);
    let out = asks(&mut r, 1, 2, &[p(G1, 10)], 0);
    let [Out::Read { ask: look_ask1, lane: Lane::Tail(0), wait_ms: 0, .. }] = &out[..] else {
        panic!("expected look tail ask, got {out:?}");
    };
    let look_ask1 = *look_ask1;
    let mut out = Vec::new();
    r.handle(In::Closed { conn: 2 }, 2, &mut out);
    let t = 2 * u64::from(plinth_core::feed::FEED_WAIT_MS_MAX) + 2;
    let out = tick(&mut r, t);
    assert!(out.is_empty(), "tail expired while look_ask1 stays active: {out:?}");
    l.ends.push(20);
    l.written = 20;
    // Conn 3 re-follows G1@10 via Hit::AtEnd, then disconnects while look_ask1 is still active.
    assert_eq!(asks(&mut r, t + 1, 3, &[p(G1, 10)], 0), vec![]);
    let mut out = Vec::new();
    r.handle(In::Closed { conn: 3 }, t + 2, &mut out);
    // Delayed reply to stale look_ask1 arrives with active == true.
    let mut out1 = Vec::new();
    r.handle(In::Read { ask: look_ask1, result: Ok((vec![end(G1, p(G1, 10))], vec![], vec![])) }, t + 3, &mut out1);
    let out2 = asks(&mut r, t + 4, 4, &[p(G1, 10)], 0);
    assert!(!out2.iter().any(|o| matches!(o, Out::Answer { conn: 4, .. })), "stale look reply must not set tail_ends: {out2:?}");
    out1.extend(out2);
    let got = drive(&mut r, t + 4, out1, &mut |o| l.answer(o));
    assert_eq!(chunks(&got[0].1), [records_to(G1, &[20], 20, false)]);
}

/// A non-`look` (`wait_ms > 0`) tail reply carrying records with `at_end: true`
/// must not set `tail_ends = true` while a newer consumer is parked, whether
/// the tail ask was superseded or is still active.
#[test]
fn non_look_tail_chunk_with_newer_parked_consumer_does_not_set_tail_ends() {
    // Case A: non-look tail ask superseded by a newer consumer's look ask.
    {
        let mut r = relay(&[(G1, None)]);
        let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
        let out = asks(&mut r, 0, 1, &[p(G1, 10)], 5_000);
        assert!(drive(&mut r, 0, out, &mut |o| l.answer(o)).is_empty());
        let (ask1, _) = l.tail.take().expect("long-poll tail ask");
        l.ends.extend([20, 30]);
        l.written = 30;
        let out = asks(&mut r, 3, 2, &[p(G1, 10)], 0);
        let ask2 = out
            .iter()
            .find_map(|o| match o {
                Out::Read { ask, lane: Lane::Tail(0), wait_ms: 0, .. } if *ask != ask1 => Some(*ask),
                _ => None,
            })
            .expect("fresh look ask superseding ask1");
        let mut out = Vec::new();
        r.handle(In::Read { ask: ask1, result: Ok((vec![records_to(G1, &[20], 20, true)], vec![], vec![])) }, 4, &mut out);
        let got: BTreeMap<u64, Answer> = out
            .into_iter()
            .filter_map(|o| match o {
                Out::Answer { conn, answer, .. } => Some((conn, answer)),
                _ => None,
            })
            .collect();
        assert_eq!(chunks(&got[&1]), [records_to(G1, &[20], 20, true)]);
        if let Some(a) = got.get(&2) {
            assert_eq!(chunks(a), [records_to(G1, &[20], 20, false)]);
        } else {
            let mut out = Vec::new();
            r.handle(In::Read { ask: ask2, result: Ok((vec![records_to(G1, &[20, 30], 30, true)], vec![], vec![])) }, 5, &mut out);
            let got2: BTreeMap<u64, Answer> = drive(&mut r, 5, out, &mut |o| l.answer(o)).into_iter().collect();
            assert_eq!(chunks(&got2[&2]), [records_to(G1, &[20, 30], 30, true)]);
        }
    }
    // Case B: active non-look tail ask while a newer consumer parked on tail_ends = true.
    {
        let mut r = relay(&[(G1, None)]);
        let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
        let out = asks(&mut r, 0, 1, &[p(G1, 5)], 0);
        assert_eq!(drive(&mut r, 0, out, &mut |o| l.answer(o)).len(), 1);
        let out = asks(&mut r, 1, 1, &[p(G1, 10)], 5_000);
        assert!(drive(&mut r, 1, out, &mut |o| l.answer(o)).is_empty());
        let (ask1, _) = l.tail.take().expect("active long-poll tail ask");
        l.ends.extend([20, 30]);
        l.written = 30;
        assert_eq!(asks(&mut r, 3, 2, &[p(G1, 10)], 5_000), vec![], "parks behind active ask1");
        let mut out = Vec::new();
        r.handle(In::Read { ask: ask1, result: Ok((vec![records_to(G1, &[20], 20, true)], vec![], vec![])) }, 4, &mut out);
        let got: BTreeMap<u64, Answer> = out
            .into_iter()
            .filter_map(|o| match o {
                Out::Answer { conn, answer, .. } => Some((conn, answer)),
                _ => None,
            })
            .collect();
        assert_eq!(chunks(&got[&1]), [records_to(G1, &[20], 20, true)]);
        assert_eq!(chunks(&got[&2]), [records_to(G1, &[20], 20, false)]);
    }
}

/// A moving chunk for a superseded `Lane::Tail` ask must not leave
/// `tail_ends = true` at the old position or leave newer parked consumers
/// stuck in `PartState::Parked`: otherwise a brand-new consumer whose cache
/// read stops on budget at the old position gets a false `at_end: true`, and
/// a parked consumer whose wait expires gets empty `at_end: true` at the old
/// position even after the newer record was already cached and delivered.
#[test]
fn superseded_moving_tail_chunk_clears_stale_tail_ends_and_wakes_parked() {
    let sized_record = |g: GroupId, to: u64, size: usize, at_end: bool| {
        let buf = plinth_core::feed::FeedBytes::new(vec![7; size]);
        let mut records = FeedRecords::new();
        records.push(&buf, 0..size, p(g, to));
        FeedChunk { group: g, records, next: p(g, to), at_end }
    };

    for moving_at_end in [true, false] {
        let mut r = relay(&[(G1, None), (G2, None)]);
        // Step 1: cache a 600-byte record r10 from p(G1, 5) to p(G1, 10).
        let r10 = sized_record(G1, 10, 600, true);
        let out = asks(&mut r, 0, 1, &[p(G1, 5)], 0);
        let got = drive(&mut r, 0, out, &mut |o| match o {
            Out::Info { ask, groups, .. } => Some(In::Info { ask: *ask, result: Ok((groups.iter().map(|g| info_of(*g)).collect(), vec![])) }),
            Out::Read { ask, lane: Lane::Back, .. } => Some(In::Read { ask: *ask, result: Ok((vec![r10.clone()], vec![], vec![])) }),
            _ => None,
        });
        assert_eq!(got.len(), 1);
        assert_eq!(chunks(&got[0].1), std::slice::from_ref(&r10));

        // Step 2: Conn 1 follows p(G1, 10); confirming the initial look sets
        // G1.tail_ends = true and sends long-poll ask1 on Lane::Tail(0).
        let mut ask1 = None;
        let out = asks(&mut r, 1, 1, &[p(G1, 10)], 5_000);
        let got = drive(&mut r, 1, out, &mut |o| match o {
            Out::Read { ask, lane: Lane::Tail(0), wait_ms: 0, .. } => {
                Some(In::Read { ask: *ask, result: Ok((vec![end(G1, p(G1, 10))], vec![], vec![])) })
            }
            Out::Read { ask, lane: Lane::Tail(0), wait_ms, .. } if *wait_ms > 0 => {
                ask1 = Some(*ask);
                None
            }
            _ => None,
        });
        assert!(got.is_empty(), "conn 1 waits at confirmed end: {got:?}");
        let ask1 = ask1.expect("long-poll tail ask1 for G1@10");

        // Step 3: While ask1 is in flight, Conn 2 parks at p(G1, 10) with
        // wait_ms = 50 (PartState::Parked because G1.tail_ends == true), and
        // Conn 3 starts following G2@5 on the same leader, superseding ask1
        // with ask2 ([G1@10, G2@5]) on Lane::Tail(0).
        assert_eq!(asks(&mut r, 2, 2, &[p(G1, 10)], 50), vec![], "conn 2 parks behind confirmed tail_ends");
        let mut ask2 = None;
        let out = asks(&mut r, 3, 3, &[p(G2, 5)], 5_000);
        let got = drive(&mut r, 3, out, &mut |o| match o {
            Out::Info { ask, groups, .. } => Some(In::Info { ask: *ask, result: Ok((groups.iter().map(|g| info_of(*g)).collect(), vec![])) }),
            Out::Read { ask, lane: Lane::Back, .. } => Some(In::Read { ask: *ask, result: Ok((vec![end(G2, p(G2, 5))], vec![], vec![])) }),
            Out::Read { ask, lane: Lane::Tail(0), from, .. } if from.len() == 2 => {
                ask2 = Some(*ask);
                None
            }
            _ => None,
        });
        assert!(got.is_empty(), "conn 3 waits at G2@5: {got:?}");
        let ask2 = ask2.expect("tail ask2 for [G1@10, G2@5] superseding ask1");
        assert_ne!(ask2, ask1);

        // Step 4: Superseded ask1's moving reply arrives with 600-byte r20.
        let r20 = sized_record(G1, 20, 600, moving_at_end);
        let mut out = Vec::new();
        r.handle(In::Read { ask: ask1, result: Ok((vec![r20.clone()], vec![], vec![])) }, 4, &mut out);
        let got: BTreeMap<u64, Answer> = out
            .into_iter()
            .filter_map(|o| match o {
                Out::Answer { conn, answer, .. } => Some((conn, answer)),
                _ => None,
            })
            .collect();
        assert_eq!(chunks(&got[&1]), std::slice::from_ref(&r20), "conn 1 receives r20 (moving_at_end={moving_at_end})");

        // Impact A: Brand-new Conn 4 starting strictly after Conn 1 received
        // r20 reads from p(G1, 5) with max_bytes = 700 (budget stops between
        // 600-byte r10 and 600-byte r20). It must get r10 with at_end: false.
        let mut out4 = Vec::new();
        r.handle(In::Ask { conn: 4, id: 1, from: vec![at(p(G1, 5))], wait_ms: 0, max_bytes: 700 }, 5, &mut out4);
        let ans4 = out4
            .into_iter()
            .find_map(|o| match o {
                Out::Answer { conn: 4, answer, .. } => Some(answer),
                _ => None,
            })
            .expect("conn 4 answered from cache");
        assert_eq!(
            chunks(&ans4),
            [sized_record(G1, 10, 600, false)],
            "new consumer cut on budget at p(G1, 10) must not get false at_end: true (moving_at_end={moving_at_end})",
        );

        // Impact B: Conn 2 (parked at p(G1, 10) when r20 arrived) must not
        // time out on Tick with stale empty at_end: true at p(G1, 10); once
        // active ask2 replies, Conn 2 receives r20.
        if let Some(ans2) = got.get(&2) {
            assert_eq!(
                chunks(ans2),
                [sized_record(G1, 20, 600, false)],
                "woken conn 2 gets r20 with at_end: false (moving_at_end={moving_at_end})",
            );
        } else {
            let out_tick = tick(&mut r, 60);
            assert!(
                !out_tick.iter().any(|o| matches!(o, Out::Answer { conn: 2, .. })),
                "parked conn 2 must not time out with stale at_end: true at p(G1, 10) (moving_at_end={moving_at_end}): {out_tick:?}",
            );
            let mut out2 = Vec::new();
            r.handle(
                In::Read { ask: ask2, result: Ok((vec![r20.clone(), end(G2, p(G2, 5))], vec![], vec![])) },
                61,
                &mut out2,
            );
            let ans2 = out2
                .into_iter()
                .find_map(|o| match o {
                    Out::Answer { conn: 2, answer, .. } => Some(answer),
                    _ => None,
                })
                .expect("active ask2 wakes pending conn 2 with r20");
            assert_eq!(chunks(&ans2), std::slice::from_ref(&r20));
        }
    }
}

/// A delayed `FeedInfo` reply from a deposed leader (or a lower-term
/// `FeedInfo` from the current node) must not overwrite a newer leader's
/// `FeedInfo`, regress `leader`, or cause false `FeedRewound` answers.
#[test]
fn stale_info_reply_does_not_overwrite_newer_leader_or_rewind_committed_pos() {
    const N3: NodeId = NodeId(3);
    let pos_at = |index: u64, term: u64| FeedPos {
        group: G1,
        seg: LogIndex(index),
        offset: 10,
        last: FeedMark { index: LogIndex(index), term },
    };
    let info_t5 = FeedInfo {
        group: G1,
        term: 5,
        applied: LogIndex(100),
        stored: LogIndex(80),
        terms: vec![(LogIndex(1), 5)],
        restored: vec![],
    };
    let info_t6 = FeedInfo {
        group: G1,
        term: 6,
        applied: LogIndex(120),
        stored: LogIndex(80),
        terms: vec![(LogIndex(1), 5), (LogIndex(98), 6)],
        restored: vec![],
    };

    // Case A: delayed `FeedInfo` from deposed leader N1 arrives after N2 took
    // over in term 6 via `not_leader` on `Lane::Tail`.
    {
        let mut r = Relay::new(Config::default());
        r.handle(In::Groups(vec![GroupView { group: G1, voters: vec![N1, N2, N3], restored_as: None }]), 0, &mut Vec::new());

        // Establish N1 in term 5 and park conn 1 on a tail ask to N1.
        let p90 = pos_at(90, 5);
        let out = asks(&mut r, 0, 1, &[p90], 5_000);
        let mut tail_ask = None;
        let got = drive(&mut r, 0, out, &mut |o| match o {
            Out::Info { ask, node: N1, .. } => Some(In::Info { ask: *ask, result: Ok((vec![info_t5.clone()], vec![])) }),
            Out::Read { ask, node: N1, lane: Lane::Back, .. } => Some(In::Read { ask: *ask, result: Ok((vec![end(G1, p90)], vec![], vec![])) }),
            Out::Read { ask, node: N1, lane: Lane::Tail(0), .. } => {
                tail_ask = Some(*ask);
                None
            }
            other => panic!("unexpected output establishing N1: {other:?}"),
        });
        assert!(got.is_empty());
        let tail_ask = tail_ask.expect("tail ask on N1");

        // At INFO_REFRESH_MS, conn 2 triggers an info refresh to N1; keep it in flight.
        let p91 = pos_at(91, 5);
        let out = asks(&mut r, INFO_REFRESH_MS, 2, &[p91], 0);
        let stale_info_ask = out
            .iter()
            .find_map(|o| match o {
                Out::Info { ask, node: N1, groups } if groups == &[G1] => Some(*ask),
                _ => None,
            })
            .expect("refresh info ask to N1");

        // N1 steps down on the tail connection, redirecting G1 to N2 (term 6).
        let mut out = Vec::new();
        r.handle(In::Read { ask: tail_ask, result: Ok((vec![], vec![(G1, Some(N2))], vec![])) }, INFO_REFRESH_MS + 1, &mut out);
        let got = drive(&mut r, INFO_REFRESH_MS + 1, out, &mut |o| match o {
            Out::Info { ask, node: N2, .. } => Some(In::Info { ask: *ask, result: Ok((vec![info_t6.clone()], vec![])) }),
            Out::Read { ask, node: N2, lane: Lane::Back, from, .. } => {
                Some(In::Read { ask: *ask, result: Ok((from.iter().map(|f| end(f.pos.group, f.pos)).collect(), vec![], vec![])) })
            }
            Out::Read { node: N2, lane: Lane::Tail(0), .. } => None,
            other => panic!("unexpected output moving to N2: {other:?}"),
        });
        assert!(got.iter().any(|(c, _)| *c == 2), "conn 2 answered via N2: {got:?}");

        // Delayed term-5 FeedInfo arrives from deposed N1.
        let resets_before = r.stats().resets;
        let mut out = Vec::new();
        r.handle(In::Info { ask: stale_info_ask, result: Ok((vec![info_t5.clone()], vec![])) }, INFO_REFRESH_MS + 2, &mut out);
        assert_eq!(r.stats().resets, resets_before, "stale info must not reset N2");

        // A consumer holding a committed term-6 position must be routed to N2,
        // never falsely rewound under N1's stale term-5 history.
        let p99 = pos_at(99, 6);
        let out = asks(&mut r, INFO_REFRESH_MS + 3, 3, &[p99], 0);
        assert_eq!(r.stats().rewound, 0, "must not falsely rewind term-6 pos: {out:?}");
        assert!(
            out.iter().any(|o| matches!(o, Out::Read { node: N2, lane: Lane::Back, .. })),
            "term-6 pos must be asked of N2: {out:?}",
        );
    }

    // Case B: a lower-term FeedInfo on an in-flight refresh from the same node
    // must not downgrade the installed term-6 info or wedge info_at.
    {
        let mut r = Relay::new(Config::default());
        r.handle(In::Groups(vec![GroupView { group: G1, voters: vec![N1, N2], restored_as: None }]), 0, &mut Vec::new());

        let p90 = pos_at(90, 5);
        let out = asks(&mut r, 0, 1, &[p90], 0);
        let got = drive(&mut r, 0, out, &mut |o| match o {
            Out::Info { ask, node: N1, .. } => Some(In::Info { ask: *ask, result: Ok((vec![info_t6.clone()], vec![])) }),
            Out::Read { ask, node: N1, lane: Lane::Back, .. } => Some(In::Read { ask: *ask, result: Ok((vec![end(G1, p90)], vec![], vec![])) }),
            Out::Read { node: N1, lane: Lane::Tail(0), .. } => None,
            other => panic!("unexpected output: {other:?}"),
        });
        assert_eq!(got.len(), 1);

        let p91 = pos_at(91, 5);
        let out = asks(&mut r, INFO_REFRESH_MS, 2, &[p91], 0);
        let refresh_ask = out
            .iter()
            .find_map(|o| match o {
                Out::Info { ask, node: N1, groups } if groups == &[G1] => Some(*ask),
                _ => None,
            })
            .expect("refresh info ask to N1");
        let mut out = Vec::new();
        r.handle(In::Info { ask: refresh_ask, result: Ok((vec![info_t5], vec![])) }, INFO_REFRESH_MS + 1, &mut out);

        let p99 = pos_at(99, 6);
        let out = asks(&mut r, INFO_REFRESH_MS + 2, 3, &[p99], 0);
        assert_eq!(r.stats().rewound, 0, "lower-term info must not downgrade and rewind term-6 pos: {out:?}");
        assert!(!out.iter().any(|o| matches!(o, Out::Answer { .. })), "must not answer rewound: {out:?}");

        // After backoff, info_at must not be wedged: a fresh info ask goes out.
        let out = tick(&mut r, INFO_REFRESH_MS + 1 + BACKOFF_MIN_MS);
        assert!(
            out.iter().any(|o| matches!(o, Out::Info { node: N1, groups, .. } if groups == &[G1])),
            "info_at must be cleared so refresh retries after backoff: {out:?}",
        );
    }
}

/// A delayed `not_leader` entry in `In::Info` from a deposed leader must not
/// reset the new leader's state, enter backoff, or rotate `leader` away.
#[test]
fn stale_info_not_leader_does_not_reset_new_leader_or_rotate_away() {
    const N3: NodeId = NodeId(3);
    let pos_at = |index: u64, term: u64| FeedPos {
        group: G1,
        seg: LogIndex(index),
        offset: 10,
        last: FeedMark { index: LogIndex(index), term },
    };
    let info_t5 = FeedInfo {
        group: G1,
        term: 5,
        applied: LogIndex(100),
        stored: LogIndex(80),
        terms: vec![(LogIndex(1), 5)],
        restored: vec![],
    };
    let info_t6 = FeedInfo {
        group: G1,
        term: 6,
        applied: LogIndex(120),
        stored: LogIndex(80),
        terms: vec![(LogIndex(1), 5), (LogIndex(98), 6)],
        restored: vec![],
    };

    let mut r = Relay::new(Config::default());
    r.handle(In::Groups(vec![GroupView { group: G1, voters: vec![N1, N2, N3], restored_as: None }]), 0, &mut Vec::new());

    let p90 = pos_at(90, 5);
    let out = asks(&mut r, 0, 1, &[p90], 5_000);
    let mut tail_ask = None;
    let got = drive(&mut r, 0, out, &mut |o| match o {
        Out::Info { ask, node: N1, .. } => Some(In::Info { ask: *ask, result: Ok((vec![info_t5.clone()], vec![])) }),
        Out::Read { ask, node: N1, lane: Lane::Back, .. } => Some(In::Read { ask: *ask, result: Ok((vec![end(G1, p90)], vec![], vec![])) }),
        Out::Read { ask, node: N1, lane: Lane::Tail(0), .. } => {
            tail_ask = Some(*ask);
            None
        }
        other => panic!("unexpected output establishing N1: {other:?}"),
    });
    assert!(got.is_empty());
    let tail_ask = tail_ask.expect("tail ask on N1");

    // Trigger an info refresh to N1 and keep it in flight.
    let p91 = pos_at(91, 5);
    let out = asks(&mut r, INFO_REFRESH_MS, 2, &[p91], 0);
    let stale_info_ask = out
        .iter()
        .find_map(|o| match o {
            Out::Info { ask, node: N1, groups } if groups == &[G1] => Some(*ask),
            _ => None,
        })
        .expect("refresh info ask to N1");

    // N1 steps down on the tail lane, handing G1 to N2.
    let mut out = Vec::new();
    r.handle(In::Read { ask: tail_ask, result: Ok((vec![], vec![(G1, Some(N2))], vec![])) }, INFO_REFRESH_MS + 1, &mut out);
    let got = drive(&mut r, INFO_REFRESH_MS + 1, out, &mut |o| match o {
        Out::Info { ask, node: N2, .. } => Some(In::Info { ask: *ask, result: Ok((vec![info_t6.clone()], vec![])) }),
        Out::Read { ask, node: N2, lane: Lane::Back, from, .. } => {
            Some(In::Read { ask: *ask, result: Ok((from.iter().map(|f| end(f.pos.group, f.pos)).collect(), vec![], vec![])) })
        }
        Out::Read { node: N2, lane: Lane::Tail(0), .. } => None,
        other => panic!("unexpected output moving to N2: {other:?}"),
    });
    assert!(got.iter().any(|(c, _)| *c == 2));

    // Delayed not_leader (with no hint) arrives on N1's old info ask.
    let (resets_before, failures_before) = (r.stats().resets, r.stats().failures);
    let mut out = Vec::new();
    r.handle(In::Info { ask: stale_info_ask, result: Ok((vec![], vec![(G1, None)])) }, INFO_REFRESH_MS + 2, &mut out);
    assert_eq!((r.stats().resets, r.stats().failures), (resets_before, failures_before), "stale info not_leader must not reset or back off N2");

    // G1 must stay on N2 with N2's info intact and no backoff.
    let p99 = pos_at(99, 6);
    let out = asks(&mut r, INFO_REFRESH_MS + 3, 3, &[p99], 0);
    assert!(
        out.iter().any(|o| matches!(o, Out::Read { node: N2, lane: Lane::Back, .. })),
        "G1 must stay on N2 without backoff or rotation to N3: {out:?}",
    );
}

/// A delayed `not_leader` entry in `In::Read` from before a group reset must
/// be dropped by `current` (`grp.epoch == asked.epoch`), rather than wiping
/// the new leader's cache/info, entering backoff, or redirecting `leader`.
#[test]
fn stale_read_not_leader_is_ignored_after_group_reset() {
    const N3: NodeId = NodeId(3);

    // Case A: delayed `not_leader: [(G1, None)]` from N1 after N2 took over.
    {
        let mut r = Relay::new(Config::default());
        r.handle(In::Groups(vec![GroupView { group: G1, voters: vec![N1, N2, N3], restored_as: None }]), 0, &mut Vec::new());

        // Conn 1 parks at p(G1, 10) on N1 (tail_ask in epoch 0).
        let out = asks(&mut r, 0, 1, &[p(G1, 10)], 5_000);
        let mut tail_ask = None;
        let got = drive(&mut r, 0, out, &mut |o| match o {
            Out::Info { ask, node: N1, .. } => Some(In::Info { ask: *ask, result: Ok((vec![info_of(G1)], vec![])) }),
            Out::Read { ask, node: N1, lane: Lane::Back, .. } => Some(In::Read { ask: *ask, result: Ok((vec![end(G1, p(G1, 10))], vec![], vec![])) }),
            Out::Read { ask, node: N1, lane: Lane::Tail(0), .. } => {
                tail_ask = Some(*ask);
                None
            }
            other => panic!("unexpected output: {other:?}"),
        });
        assert!(got.is_empty());
        let tail_ask = tail_ask.expect("tail ask on N1");

        // Conn 2 sends a Back read to N1 in epoch 0; hold it in flight.
        let out = asks(&mut r, 1, 2, &[p(G1, 5)], 0);
        let back_ask = out
            .iter()
            .find_map(|o| match o {
                Out::Read { ask, node: N1, lane: Lane::Back, .. } => Some(*ask),
                _ => None,
            })
            .expect("back ask on N1");

        // back_ask returns not_leader -> N2; relay moves to N2, fetches info,
        // caches p(G1, 5) -> p(G1, 10), and answers conn 2.
        let mut out = Vec::new();
        r.handle(In::Read { ask: back_ask, result: Ok((vec![], vec![(G1, Some(N2))], vec![])) }, 2, &mut out);
        let mut l2 = Lead { ends: vec![10], written: 10, ..Lead::default() };
        let got = drive(&mut r, 2, out, &mut |o| match o {
            Out::Info { node: N2, .. } | Out::Read { node: N2, .. } => l2.answer(o),
            other => panic!("expected only N2 asks after failover: {other:?}"),
        });
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].0, 2);

        // Delayed tail_ask from N1 (epoch 0) arrives with not_leader (None).
        let (resets_before, failures_before, cache_before) = (r.stats().resets, r.stats().failures, r.stats().cache);
        let mut out = Vec::new();
        r.handle(In::Read { ask: tail_ask, result: Ok((vec![], vec![(G1, None)], vec![])) }, 3, &mut out);
        assert_eq!((r.stats().resets, r.stats().failures), (resets_before, failures_before), "stale read not_leader must be dropped");

        // N2's cache still serves p(G1, 5) without upstream asks.
        let out = asks(&mut r, 4, 3, &[p(G1, 5)], 0);
        assert_eq!(r.stats().cache, cache_before + 1, "N2 cache must stay intact: {out:?}");
        assert!(out.iter().any(|o| matches!(o, Out::Answer { conn: 3, .. })), "conn 3 served from N2 cache: {out:?}");

        // Uncached position goes straight to N2 (not backed off, not rotated to N3).
        let out = asks(&mut r, 5, 4, &[p(G1, 7)], 0);
        assert!(
            out.iter().any(|o| matches!(o, Out::Read { node: N2, lane: Lane::Back, .. })),
            "G1 must stay on N2 without backoff or rotation to N3: {out:?}",
        );
    }

    // Case B: delayed `not_leader: [(G1, Some(N2))]` from N1 after G1 already
    // moved N1 -> N2 -> N3 must not redirect G1 backwards to deposed N2.
    {
        let mut r = Relay::new(Config::default());
        r.handle(In::Groups(vec![GroupView { group: G1, voters: vec![N1, N2, N3], restored_as: None }]), 0, &mut Vec::new());

        let out = asks(&mut r, 0, 1, &[p(G1, 10)], 5_000);
        let mut tail_ask = None;
        let got = drive(&mut r, 0, out, &mut |o| match o {
            Out::Info { ask, node: N1, .. } => Some(In::Info { ask: *ask, result: Ok((vec![info_of(G1)], vec![])) }),
            Out::Read { ask, node: N1, lane: Lane::Back, .. } => Some(In::Read { ask: *ask, result: Ok((vec![end(G1, p(G1, 10))], vec![], vec![])) }),
            Out::Read { ask, node: N1, lane: Lane::Tail(0), .. } => {
                tail_ask = Some(*ask);
                None
            }
            other => panic!("unexpected output: {other:?}"),
        });
        assert!(got.is_empty());
        let tail_ask = tail_ask.expect("tail ask on N1");

        let out = asks(&mut r, 1, 2, &[p(G1, 5)], 0);
        let back_ask = out
            .iter()
            .find_map(|o| match o {
                Out::Read { ask, node: N1, lane: Lane::Back, .. } => Some(*ask),
                _ => None,
            })
            .expect("back ask on N1");

        // N1 hints N2, N2 hints N3, N3 leads G1.
        let mut out = Vec::new();
        r.handle(In::Read { ask: back_ask, result: Ok((vec![], vec![(G1, Some(N2))], vec![])) }, 2, &mut out);
        let mut l3 = Lead { ends: vec![10], written: 10, ..Lead::default() };
        let got = drive(&mut r, 2, out, &mut |o| match o {
            Out::Info { ask, node: N2, .. } => Some(In::Info { ask: *ask, result: Ok((vec![], vec![(G1, Some(N3))])) }),
            Out::Info { node: N3, .. } | Out::Read { node: N3, .. } => l3.answer(o),
            other => panic!("unexpected output moving to N3: {other:?}"),
        });
        assert_eq!(got.len(), 1);

        // Delayed tail_ask from N1 carrying stale hint Some(N2) arrives.
        let resets_before = r.stats().resets;
        let mut out = Vec::new();
        r.handle(In::Read { ask: tail_ask, result: Ok((vec![], vec![(G1, Some(N2))], vec![])) }, 3, &mut out);
        assert_eq!(r.stats().resets, resets_before, "stale hint must not reset N3");

        let out = asks(&mut r, 4, 3, &[p(G1, 7)], 0);
        assert!(
            out.iter().any(|o| matches!(o, Out::Read { node: N3, lane: Lane::Back, .. })),
            "G1 must remain on N3, not regress to N2: {out:?}",
        );
    }
}

/// Removing the current leader from `voters` in `In::Groups` must reset the
/// group's `info`, `cache`, `info_at`, and `epoch` so stale cached records
/// and in-flight replies from the removed voter cannot poison the new leader.
#[test]
fn set_groups_removing_leader_resets_stale_info_cache_and_epoch() {
    const N3: NodeId = NodeId(3);
    const N4: NodeId = NodeId(4);
    let pos_at = |index: u64, term: u64| FeedPos {
        group: G1,
        seg: LogIndex(5),
        offset: index,
        last: FeedMark { index: LogIndex(index), term },
    };
    let rec = |to: u64, term: u64, byte: u8| {
        let buf = plinth_core::feed::FeedBytes::new(vec![byte]);
        let mut records = FeedRecords::new();
        let next = pos_at(to, term);
        records.push(&buf, 0..1, next);
        FeedChunk { group: G1, records, next, at_end: false }
    };
    let info_t5 = FeedInfo {
        group: G1,
        term: 5,
        applied: LogIndex(100),
        stored: LogIndex(0),
        terms: vec![(LogIndex(1), 5)],
        restored: vec![],
    };
    let info_t6 = FeedInfo {
        group: G1,
        term: 6,
        applied: LogIndex(120),
        stored: LogIndex(0),
        terms: vec![(LogIndex(1), 5), (LogIndex(8), 6)],
        restored: vec![],
    };

    let mut r = Relay::new(Config::default());
    r.handle(In::Groups(vec![GroupView { group: G1, voters: vec![N1, N2, N3], restored_as: None }]), 0, &mut Vec::new());

    // N1 (term 5) populates G1's info and caches a term-5 record for pos 5 -> 10.
    let p5 = pos_at(5, 5);
    let r_old = rec(10, 5, 1);
    let out = asks(&mut r, 0, 1, &[p5], 0);
    let got = drive(&mut r, 0, out, &mut |o| match o {
        Out::Info { ask, node: N1, .. } => Some(In::Info { ask: *ask, result: Ok((vec![info_t5.clone()], vec![])) }),
        Out::Read { ask, node: N1, lane: Lane::Back, .. } => Some(In::Read { ask: *ask, result: Ok((vec![r_old.clone()], vec![], vec![])) }),
        other => panic!("unexpected output: {other:?}"),
    });
    assert_eq!(chunks(&got[0].1), std::slice::from_ref(&r_old));

    // Start a second read to N1 (at pos 6) and keep it in flight.
    let p6 = pos_at(6, 5);
    let out = asks(&mut r, 1, 2, &[p6], 5_000);
    let n1_in_flight = out
        .iter()
        .find_map(|o| match o {
            Out::Read { ask, node: N1, lane: Lane::Back, .. } => Some(*ask),
            _ => None,
        })
        .expect("in-flight back ask to N1");

    // N1 is removed from voters; [N2, N3, N4] take over.
    let mut out = Vec::new();
    r.handle(In::Groups(vec![GroupView { group: G1, voters: vec![N2, N3, N4], restored_as: None }]), 2, &mut out);
    // Conn 2 was waiting on N1; after reset it triggers a fresh FeedInfo ask to N2.
    let n2_info_ask = out
        .iter()
        .find_map(|o| match o {
            Out::Info { ask, node: N2, groups } if groups == &[G1] => Some(*ask),
            _ => None,
        })
        .expect("removing N1 must reset G1 and ask N2 for FeedInfo");

    // The in-flight Read reply from removed N1 must be dropped (epoch bumped).
    let (resets_before, failures_before) = (r.stats().resets, r.stats().failures);
    let mut out = Vec::new();
    r.handle(In::Read { ask: n1_in_flight, result: Ok((vec![], vec![(G1, None)], vec![])) }, 3, &mut out);
    assert_eq!((r.stats().resets, r.stats().failures), (resets_before, failures_before), "in-flight reply from removed voter must be dropped");

    // Conn 3 asking p5 must NOT be served N1's stale cached record; it must wait
    // for N2's FeedInfo and read N2's term-6 record instead.
    let out = asks(&mut r, 4, 3, &[p5], 0);
    assert!(!out.iter().any(|o| matches!(o, Out::Answer { conn: 3, .. })), "stale cache from removed N1 must be cleared: {out:?}");

    // N2 supplies term-6 info and its authoritative term-6 record for p5.
    let r_new = rec(10, 6, 2);
    let mut out = Vec::new();
    r.handle(In::Info { ask: n2_info_ask, result: Ok((vec![info_t6], vec![])) }, 5, &mut out);
    let got = drive(&mut r, 5, out, &mut |o| match o {
        Out::Read { ask, node: N2, lane: Lane::Back, from, .. } => {
            let cs = from.iter().map(|f| if f.pos == p5 { r_new.clone() } else { end(f.pos.group, f.pos) }).collect();
            Some(In::Read { ask: *ask, result: Ok((cs, vec![], vec![])) })
        }
        Out::Read { node: N2, lane: Lane::Tail(0), .. } => None,
        other => panic!("unexpected output on N2: {other:?}"),
    });
    let ans3 = got.iter().find(|(c, _)| *c == 3).expect("conn 3 answered from N2");
    assert_eq!(chunks(&ans3.1), std::slice::from_ref(&r_new));

    // A consumer at a committed term-6 position is served by N2, not rewound by N1's old info.
    let p9 = pos_at(9, 6);
    let out = asks(&mut r, 6, 4, &[p9], 0);
    assert_eq!(r.stats().rewound, 0, "must not rewind under removed N1's info: {out:?}");
    assert!(out.iter().any(|o| matches!(o, Out::Read { node: N2, lane: Lane::Back, .. })), "asked of N2: {out:?}");
}

/// When G1 is restored as G2 they share G2's cache: a cached G1 span ending
/// at a restore hop to G2 must not chain into a cached G2 span and return
/// G2's records inside a `FeedChunk` tagged with G1.
#[test]
fn relay_cache_does_not_cross_restore_boundary() {
    let pos_g1 = FeedPos { group: G1, seg: LogIndex(5), offset: 0, last: FeedMark::default() };
    let rec_g1_after = FeedPos { group: G1, seg: LogIndex(5), offset: 10, last: FeedMark { index: LogIndex(10), term: 1 } };
    let hop_g2 = FeedPos::start(G2);
    let pos2_g2 = FeedPos { group: G2, seg: LogIndex(11), offset: 20, last: FeedMark { index: LogIndex(20), term: 2 } };

    let mk_rec = |byte: u8, after: FeedPos| {
        let buf = plinth_core::feed::FeedBytes::new(vec![byte]);
        let mut records = FeedRecords::new();
        records.push(&buf, 0..1, after);
        records
    };
    let chunk_g1 = FeedChunk { group: G1, records: mk_rec(1, rec_g1_after), next: hop_g2, at_end: false };
    let chunk_g2 = FeedChunk { group: G2, records: mk_rec(2, pos2_g2), next: pos2_g2, at_end: true };
    let info_g2 = FeedInfo {
        group: G2,
        term: 2,
        applied: LogIndex(20),
        stored: LogIndex(0),
        terms: vec![(LogIndex(1), 1), (LogIndex(11), 2)],
        restored: vec![RestoredFrom { group: G1, at: LogIndex(10), end: rec_g1_after }],
    };

    let mut r = Relay::new(Config::default());
    r.handle(
        In::Groups(vec![
            GroupView { group: G1, voters: vec![], restored_as: Some(G2) },
            GroupView { group: G2, voters: vec![N1, N2], restored_as: None },
        ]),
        0,
        &mut Vec::new(),
    );

    // Consumer 1 reads pos_g1 from leader (S3 unavailable), populating G2.cache with G1 -> hop_g2.
    let out = asks(&mut r, 0, 1, &[pos_g1], 0);
    let got = drive(&mut r, 0, out, &mut |o| match o {
        Out::Info { ask, node: N1, .. } => Some(In::Info { ask: *ask, result: Ok((vec![info_g2.clone()], vec![])) }),
        Out::Fetch { req, .. } => Some(In::Fetched { req: *req, asked: true, result: Err("s3 down".into()) }),
        Out::List { req, .. } => Some(In::Listed { req: *req, result: Err("s3 down".into()) }),
        Out::Read { ask, node: N1, lane: Lane::Back, .. } => Some(In::Read { ask: *ask, result: Ok((vec![chunk_g1.clone()], vec![], vec![])) }),
        other => panic!("unexpected output: {other:?}"),
    });
    assert_eq!(chunks(&got[0].1), std::slice::from_ref(&chunk_g1));

    // Consumer 1 follows the hop to hop_g2, populating G2.cache with hop_g2 -> pos2_g2.
    let out = asks(&mut r, 1, 1, &[hop_g2], 0);
    let got = drive(&mut r, 1, out, &mut |o| match o {
        Out::Fetch { req, .. } => Some(In::Fetched { req: *req, asked: true, result: Err("s3 down".into()) }),
        Out::List { req, .. } => Some(In::Listed { req: *req, result: Err("s3 down".into()) }),
        Out::Read { ask, node: N1, lane: Lane::Back, .. } => Some(In::Read { ask: *ask, result: Ok((vec![chunk_g2.clone()], vec![], vec![])) }),
        Out::Read { node: N1, lane: Lane::Tail(0), .. } => None,
        other => panic!("unexpected output: {other:?}"),
    });
    assert_eq!(chunks(&got[0].1), std::slice::from_ref(&chunk_g2));

    // Consumer 2 asks for pos_g1 from cache: must receive only G1's chunk ending at hop_g2.
    let out = asks(&mut r, 2, 2, &[pos_g1], 0);
    let ans = out
        .into_iter()
        .find_map(|o| match o {
            Out::Answer { conn: 2, answer, .. } => Some(answer),
            _ => None,
        })
        .expect("conn 2 answered from cache");
    assert_eq!(chunks(&ans), std::slice::from_ref(&chunk_g1), "cached G1 chunk must not absorb G2 records");

    // Following up at hop_g2 serves G2's records under group G2.
    let out = asks(&mut r, 3, 2, &[hop_g2], 0);
    let ans2 = out
        .into_iter()
        .find_map(|o| match o {
            Out::Answer { conn: 2, answer, .. } => Some(answer),
            _ => None,
        })
        .expect("conn 2 hop_g2 answered from cache");
    let c2 = chunks(&ans2);
    assert_eq!(c2.len(), 1);
    assert_eq!((c2[0].group, &c2[0].records, c2[0].next), (G2, &chunk_g2.records, pos2_g2));
}

/// After a drained leader is removed from `voters` in `In::Groups`, shutting
/// down that removed node (`In::NodeLost`) must not reset the healthy group
/// now led by another voter, enter backoff, or rotate `leader` away.
#[test]
fn node_lost_on_removed_voter_does_not_reset_new_leader() {
    const N3: NodeId = NodeId(3);
    const N4: NodeId = NodeId(4);

    let mut r = Relay::new(Config::default());
    r.handle(In::Groups(vec![GroupView { group: G1, voters: vec![N1, N2, N3], restored_as: None }]), 0, &mut Vec::new());

    // N1 leads G1 and answers a quiet position at its end.
    let mut l = Lead { ends: vec![10], written: 10, ..Lead::default() };
    let out = asks(&mut r, 0, 1, &[p(G1, 10)], 0);
    let got = drive(&mut r, 0, out, &mut |o| match o {
        Out::Info { node: N1, .. } | Out::Read { node: N1, .. } => l.answer(o),
        other => panic!("unexpected output on N1: {other:?}"),
    });
    assert_eq!(got.len(), 1);

    // Drain removes N1; [N2, N3, N4] are the new voters.
    let mut out = Vec::new();
    r.handle(In::Groups(vec![GroupView { group: G1, voters: vec![N2, N3, N4], restored_as: None }]), 1, &mut out);

    // Quiet consumer reads from N2 (empty at_end reply).
    out.extend(asks(&mut r, 2, 2, &[p(G1, 10)], 0));
    let got = drive(&mut r, 2, out, &mut |o| match o {
        Out::Info { node: N2, .. } | Out::Read { node: N2, .. } => l.answer(o),
        other => panic!("unexpected output on N2: {other:?}"),
    });
    assert_eq!(got.len(), 1);

    // Drained N1 shuts down: healthy N2-led G1 must be untouched.
    let (resets_before, failures_before) = (r.stats().resets, r.stats().failures);
    let mut out = Vec::new();
    r.handle(In::NodeLost { node: N1 }, 3, &mut out);
    assert_eq!((r.stats().resets, r.stats().failures), (resets_before, failures_before), "NodeLost on removed voter must not reset N2-led group");

    let out = asks(&mut r, 4, 3, &[p(G1, 5)], 0);
    assert!(
        out.iter().any(|o| matches!(o, Out::Read { node: N2, lane: Lane::Back, .. })),
        "G1 must stay on N2 without backoff or rotation to N3: {out:?}",
    );
}

/// When G1 is restored as G2 at restore point S, a historical `Lane::Back`
/// chunk ending at G1's final position `(S, seg>0, off>0)` must not compare
/// later than G2's followed hop position `(S, 0, 0)`, regress `grp.tail` back
/// into G1, or wake consumers parked at G2's hop.
#[test]
fn ancestor_back_chunk_at_restore_point_does_not_regress_restored_tail() {
    let mid_g1 = FeedPos { group: G1, seg: LogIndex(50), offset: 2000, last: FeedMark { index: LogIndex(90), term: 3 } };
    let end_g1 = FeedPos { group: G1, seg: LogIndex(50), offset: 4096, last: FeedMark { index: LogIndex(100), term: 3 } };
    let hop_g2 = FeedPos { group: G2, seg: LogIndex(0), offset: 0, last: FeedMark { index: LogIndex(100), term: 3 } };

    let buf = plinth_core::feed::FeedBytes::new(vec![1]);
    let mut records = FeedRecords::new();
    records.push(&buf, 0..1, end_g1);
    let chunk_g1 = FeedChunk { group: G1, records, next: end_g1, at_end: false };
    let info_g2 = FeedInfo {
        group: G2,
        term: 3,
        applied: LogIndex(100),
        stored: LogIndex(100),
        terms: vec![(LogIndex(1), 3)],
        restored: vec![RestoredFrom { group: G1, at: LogIndex(100), end: end_g1 }],
    };

    let mut r = Relay::new(Config::default());
    r.handle(
        In::Groups(vec![
            GroupView { group: G1, voters: vec![], restored_as: Some(G2) },
            GroupView { group: G2, voters: vec![N1, N2], restored_as: None },
        ]),
        0,
        &mut Vec::new(),
    );

    // Consumer 1 parks at G2's restore hop; leader answers at_end: true.
    let out = asks(&mut r, 0, 1, &[hop_g2], 10_000);
    let mut tail_from = Vec::new();
    let got = drive(&mut r, 0, out, &mut |o| match o {
        Out::Info { ask, node: N1, .. } => Some(In::Info { ask: *ask, result: Ok((vec![info_g2.clone()], vec![])) }),
        Out::List { req, owner: G2, .. } => Some(In::Listed { req: *req, result: Ok(None) }),
        Out::Read { ask, node: N1, lane: Lane::Back, from, .. } => {
            assert_eq!(*from, vec![at(hop_g2)]);
            Some(In::Read { ask: *ask, result: Ok((vec![end(G2, hop_g2)], vec![], vec![])) })
        }
        Out::Read { node: N1, lane: Lane::Tail(0), from, .. } => {
            tail_from = from.clone();
            None
        }
        other => panic!("unexpected output for conn 1: {other:?}"),
    });
    assert!(got.is_empty(), "conn 1 must remain parked at hop_g2: {got:?}");
    assert_eq!(tail_from, vec![at(hop_g2)]);

    // Consumer 2 reads an earlier G1 position via Lane::Back (S3 error fallback).
    let out = asks(&mut r, 1, 2, &[mid_g1], 0);
    let mut back_ask = None;
    let got = drive(&mut r, 1, out, &mut |o| match o {
        Out::Fetch { req, owner: G1, .. } => Some(In::Fetched { req: *req, asked: true, result: Err("s3 down".into()) }),
        Out::Read { ask, node: N1, lane: Lane::Back, from, .. } => {
            assert_eq!(*from, vec![at(mid_g1)]);
            back_ask = Some(*ask);
            None
        }
        other => panic!("unexpected output for conn 2: {other:?}"),
    });
    assert!(got.is_empty());
    let back_ask = back_ask.expect("conn 2 asked leader on Lane::Back");

    // Leader replies with G1's chunk ending at end_g1 (same index S, seg>0, off>0):
    // must only answer conn 2, without regressing G2's tail to G1 or waking conn 1.
    let mut out = Vec::new();
    r.handle(In::Read { ask: back_ask, result: Ok((vec![chunk_g1.clone()], vec![], vec![])) }, 2, &mut out);
    assert_eq!(
        out,
        vec![Out::Answer { conn: 2, id: 1, answer: Answer::Feed((vec![chunk_g1], vec![], vec![])) }],
        "ancestor G1 back chunk at restore point must not regress G2 tail or wake conn 1",
    );

    // Parked conn 1 stays at hop_g2 and completes cleanly when its wait expires.
    let out = tick(&mut r, 10_000);
    assert_eq!(out, vec![Out::Answer { conn: 1, id: 1, answer: Answer::Feed((vec![end(G2, hop_g2)], vec![], vec![])) }]);
}

/// When `grp.tail` is currently on an ancestor group's end `(S, seg>0, off>0)`,
/// an `at_end: true` reply at the restored group's hop `(S, 0, 0)` must advance
/// `grp.tail` to the hop rather than leaving it on the ancestor group.
#[test]
fn at_end_at_restore_hop_advances_tail_past_ancestor_end() {
    let mid_g1 = FeedPos { group: G1, seg: LogIndex(50), offset: 2000, last: FeedMark { index: LogIndex(90), term: 3 } };
    let end_g1 = FeedPos { group: G1, seg: LogIndex(50), offset: 4096, last: FeedMark { index: LogIndex(100), term: 3 } };
    let hop_g2 = FeedPos { group: G2, seg: LogIndex(0), offset: 0, last: FeedMark { index: LogIndex(100), term: 3 } };

    let buf = plinth_core::feed::FeedBytes::new(vec![1]);
    let mut records = FeedRecords::new();
    records.push(&buf, 0..1, end_g1);
    let chunk_g1 = FeedChunk { group: G1, records, next: end_g1, at_end: true };
    let info_g2 = FeedInfo {
        group: G2,
        term: 3,
        applied: LogIndex(100),
        stored: LogIndex(100),
        terms: vec![(LogIndex(1), 3)],
        restored: vec![RestoredFrom { group: G1, at: LogIndex(100), end: end_g1 }],
    };

    let mut r = Relay::new(Config::default());
    r.handle(
        In::Groups(vec![
            GroupView { group: G1, voters: vec![], restored_as: Some(G2) },
            GroupView { group: G2, voters: vec![N1, N2], restored_as: None },
        ]),
        0,
        &mut Vec::new(),
    );

    // Populate G2.cache with mid_g1 -> end_g1 (at_end: true) while grp.tail == None.
    let out = asks(&mut r, 0, 1, &[mid_g1], 0);
    let got = drive(&mut r, 0, out, &mut |o| match o {
        Out::Info { ask, node: N1, .. } => Some(In::Info { ask: *ask, result: Ok((vec![info_g2.clone()], vec![])) }),
        Out::Fetch { req, owner: G1, .. } => Some(In::Fetched { req: *req, asked: true, result: Err("s3 down".into()) }),
        Out::Read { ask, node: N1, lane: Lane::Back, .. } => Some(In::Read { ask: *ask, result: Ok((vec![chunk_g1.clone()], vec![], vec![])) }),
        other => panic!("unexpected output for conn 1: {other:?}"),
    });
    assert_eq!(chunks(&got[0].1), std::slice::from_ref(&chunk_g1));

    // Conn 2 asks at end_g1: Hit::AtEnd follows end_g1 (wait_ms = 0 look left in flight).
    let out = asks(&mut r, 1, 2, &[end_g1], 10_000);
    assert!(
        matches!(&out[..], [Out::Read { node: N1, lane: Lane::Tail(0), from, wait_ms: 0, .. }] if *from == vec![at(end_g1)]),
        "expected look tail at end_g1, got {out:?}",
    );

    // Conn 3 asks at hop_g2 (S3 in backoff -> Lane::Back) and leader confirms at_end: true.
    let out = asks(&mut r, 2, 3, &[hop_g2], 10_000);
    let back_hop = match &out[..] {
        [Out::Read { ask, node: N1, lane: Lane::Back, from, .. }] if *from == vec![at(hop_g2)] => *ask,
        other => panic!("expected Back read at hop_g2, got {other:?}"),
    };
    let mut out = Vec::new();
    r.handle(In::Read { ask: back_hop, result: Ok((vec![end(G2, hop_g2)], vec![], vec![])) }, 3, &mut out);
    assert!(
        out.iter().any(|o| matches!(o, Out::Fetch { owner: G1, seg, offset: 4096, .. } if *seg == LogIndex(50))),
        "advancing tail to hop_g2 must wake conn 2 from end_g1: {out:?}",
    );

    // Conn 4 asking hop_g2 must now park on the followed hop_g2 tail, not re-ask Lane::Back.
    let out = asks(&mut r, 4, 4, &[hop_g2], 10_000);
    assert!(
        !out.iter().any(|o| matches!(o, Out::Read { lane: Lane::Back, .. })),
        "grp.tail must have advanced to hop_g2: {out:?}",
    );
}
