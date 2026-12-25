//! A lone voter's group G restored as a new group G2 from G's newest
//! snapshot S in S3 (docs/DESIGN.md, "Restore"), with the feed reader
//! following G: G2 serves G's positions up to S, from G's segments, then
//! its own ("Serving the feed").
//!
//! Scripted on the sim: one DC of two engines, G on the first. G's engine
//! dies for good, the sim helper restores G as G2 on the second engine,
//! and later G's engine comes back and drops G. When G's engine dies the
//! reader stands before S (paused before S was written), at S (it read
//! everything G wrote, all of it at or below S) or past S (it read writes
//! G made after S, which the restore loses). The restore's crash points,
//! with a reader past S, come last.

use super::*;
use crate::crash::{CrashAt, Point};
use crate::kv::KvWorld;
use plinth_core::feed::{FeedFrom, FeedMark, FeedPos};
use plinth_core::LogIndex;
use plinth_kvtest::{KvReply, KvRequest};

const G: GroupId = GroupId((1 << GroupId::DC_SHIFT) | 1);
/// G's engine.
const OLD: usize = 0;
/// The engine G is restored on.
const NEW: usize = 1;
/// Snapshots far enough apart that a script's steps fit between two.
const SNAPSHOT_MS: u64 = 8_000;

/// The world, and the reader's asks held back while it is paused.
struct Script {
    w: KvWorld,
    paused: bool,
    held: Vec<Scheduled>,
}

impl Script {
    fn new() -> Self {
        let cfg = SimConfig {
            dcs: 1,
            nodes: 2,
            groups: 1,
            keys: 6,
            second_keys: 0,
            clients: 0,
            faults: false,
            moves: false,
            members: false,
            sync_on_commit: Some(true),
            voters: Voters::ONE,
            tune: Tune { snapshot_interval_ms: SNAPSHOT_MS, ..SimConfig::default().tune },
            feed: true,
            ..SimConfig::default()
        };
        let mut w = crate::kv::world(cfg);
        for i in 0..w.nodes.len() {
            w.start_node(i);
        }
        w.schedule(MS, Event::AdminTick);
        w.schedule(MS, Event::Sample);
        w.feed_start();
        Script { w, paused: false, held: Vec::new() }
    }

    /// Handle the next event; false when none is left.
    fn step(&mut self) -> bool {
        let Some(Reverse(s)) = self.w.queue.pop() else { return false };
        if self.paused && matches!(s.event, Event::FeedAsk { .. } | Event::FeedTimeout { .. }) {
            self.held.push(s);
            return true;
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

    /// The reader asks again.
    fn resume(&mut self) {
        self.paused = false;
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

    fn put(&mut self, key: Key) {
        let r = self.ask(KvRequest::Put { key, value: 1, if_version: None });
        assert!(matches!(r, Some(KvReply::Done { .. })), "put of {key:?}: {r:?}");
    }

    /// Crash the engine that reaches `point` next.
    fn arm(&mut self, point: Point, power: bool) {
        let nth = self.w.points.counts.get(&point).copied().unwrap_or(0) + 1;
        self.w.cfg.crash_at = vec![CrashAt { point, nth, power }];
    }
}

/// True if node `i` leads group `g` with its state loaded.
fn serves(w: &KvWorld, i: usize, g: GroupId) -> bool {
    let leads = |m: &plinth_node::Node<plinth_kvtest::Kv>| {
        m.leader_state(g).is_some() && m.group_status(g).is_some_and(|st| st.role == plinth_core::control::Role::Leader && !st.loading)
    };
    w.nodes[i].machine.as_ref().is_some_and(leads)
}

/// G's applied index at its leader on G's engine (0 if it does not lead).
fn applied(w: &KvWorld) -> u64 {
    w.nodes[OLD].machine.as_ref().and_then(|m| m.leader_state(G)).map_or(0, |st| st.applied().0)
}

/// G's newest snapshot index in S3 (0 before any).
fn snapshot(w: &KvWorld) -> u64 {
    w.newest_snapshot(G).map_or(0, |s| s.0)
}

/// Where the reader reads G on, with its checkpoints.
fn reading(w: &KvWorld) -> FeedFrom {
    w.feeds.first().and_then(|r| r.position(G)).cloned().expect("a reader following G")
}

/// The reader's newest checkpoint at or below `index`.
fn checkpoint_at(w: &KvWorld, index: u64) -> Option<FeedPos> {
    reading(w).checkpoints.iter().rev().find(|c| c.last.index.0 <= index).copied()
}

/// The index of the reader's last record of G (0 before any).
fn feed_last(w: &KvWorld) -> u64 {
    reading(w).pos.last.index.0
}

/// Where the reader stands when G's engine dies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum At {
    /// Paused before S was written: it reads the rest of G from S3.
    Before,
    /// It read everything G wrote, all of it at or below S.
    OnS,
    /// It read writes G made after S.
    Past,
}

/// What a run of the script saw.
struct Outcome {
    stats: crate::FeedStats,
    violations: Vec<crate::history::Violation>,
    /// S, and the group G was restored as.
    s: u64,
    g2: GroupId,
    /// The reader's last record of G when G's engine died, and its newest
    /// checkpoint at or below S then.
    read: FeedMark,
    checkpoint: Option<FeedPos>,
    /// The ranges the rewinds reported lost in G.
    lost: Vec<(LogIndex, LogIndex)>,
    /// Where the reader ended.
    end: FeedPos,
    /// The records that wrote the documents of `mid` (put just before S),
    /// `again` (past S: put after S, then in G2) and `fresh` (put in G2).
    mid: Option<(GroupId, LogIndex)>,
    again: Option<(GroupId, LogIndex)>,
    fresh: Option<(GroupId, LogIndex)>,
    /// Armed crashes that fired.
    fired: usize,
}

/// One run. `early` and `again` are put and read; the reader is paused
/// if `at` is `Before`; `mid` is put until a snapshot S in S3 covers it
/// (and, unless paused, the reader holds a checkpoint at or below it).
/// At S the reader then reads to G's end; past S `lost` and `again`
/// (twice) are put and read. G's engine dies, G is restored as G2 (the
/// crash `arm` armed at the point's next reach), the reader goes on,
/// `fresh` and (past S) `again` are put in G2, G's engine comes back and
/// drops G (`arm` armed then if it is `DropGroup`), and the final reads
/// run until the reader is quiet.
fn restore_with_reader(at: At, arm: Option<(Point, bool)>) -> Outcome {
    let mut s = Script::new();
    assert!(s.until(30_000, |w| w.bootstrapped() && serves(w, OLD, G)), "no group");
    let keys = s.w.keys();
    let [early, again, mid, lost, fresh] = keys[..5] else { panic!("fewer than 5 keys: {keys:?}") };
    s.put(early);
    s.put(again);
    s.run_ms(3_000);
    assert!(feed_last(&s.w) > 0, "the reader read nothing");
    if at == At::Before {
        s.paused = true;
        // An ask in flight comes back.
        s.run_ms(2_500);
    }
    let paused_at = reading(&s.w).pos;
    s.put(mid);
    let covers = applied(&s.w);
    let mut ready = false;
    for _ in 0..200 {
        let snap = snapshot(&s.w);
        ready = snap >= covers && (at == At::Before || checkpoint_at(&s.w, snap).is_some());
        if ready {
            break;
        }
        s.put(mid);
        s.run_ms(300);
    }
    assert!(ready, "no snapshot covering the writes in S3 (newest {}, need {covers})", snapshot(&s.w));
    match at {
        At::Before => {}
        At::OnS => {
            // Nothing more is written: once a snapshot covers every write
            // the reader comes to the end of G's last segment and stays.
            s.run_ms(2_000);
            let all = applied(&s.w);
            let mut at_end = false;
            for _ in 0..20 {
                let before = reading(&s.w).pos;
                s.run_ms(1_500);
                let pos = reading(&s.w).pos;
                at_end = pos == before && snapshot(&s.w) >= all && pos.seg.0 > 0 && s.w.next_segment(OLD, G, pos.seg, pos.last.index, None).is_none();
                if at_end {
                    break;
                }
            }
            assert!(at_end, "the reader never came to rest at the end of G's last segment: {:?}", reading(&s.w));
        }
        At::Past => {
            s.put(lost);
            s.put(again);
            s.put(again);
            let written = applied(&s.w);
            assert!(s.until(5_000, |w| feed_last(w) > written), "the reader did not read the writes after S");
        }
    }

    // G's engine dies for good.
    s.w.crash(OLD, false);
    s.w.queue.retain(|Reverse(e)| !matches!(e.event, Event::Restart { node } if node == OLD));
    let snap = snapshot(&s.w);
    let reader = reading(&s.w);
    let read = reader.pos.last;
    match at {
        At::Before => {
            assert_eq!(reader.pos, paused_at, "the paused reader moved");
            assert!(read.index.0 < covers && covers <= snap, "read {read:?}, mid at {covers}, S {snap}");
        }
        At::OnS => assert!(read.index.0 <= snap, "read {read:?} past S {snap}"),
        At::Past => assert!(read.index.0 > snap, "read {read:?}, not past S {snap} (a newer snapshot landed?)"),
    }
    let checkpoint = checkpoint_at(&s.w, snap);

    let (restore_arm, drop_arm) = match arm {
        Some((Point::DropGroup, power)) => (None, Some(power)),
        other => (other, None),
    };
    if let Some((point, power)) = restore_arm {
        s.arm(point, power);
    }
    let g2 = s.w.restore_group(G, NEW).expect("no other restore");
    assert!(s.until(120_000, |w| w.restoring.is_none() && serves(w, NEW, g2)), "the restore did not end");
    assert_eq!(s.w.restored.get(&G), Some(&g2), "the restore stopped before its fence");
    s.resume();
    s.put(fresh);
    if at == At::Past {
        s.put(again);
    }

    // G's engine comes back: its helper has it drop G first.
    if let Some(power) = drop_arm {
        s.arm(Point::DropGroup, power);
    }
    s.w.schedule_in(MS, Event::Restart { node: OLD });
    let marker = format!("log/{}.dropped", G.0);
    assert!(s.until(30_000, |w| w.nodes[OLD].disk.read_path(&marker).is_some()), "G's old engine did not drop it");
    s.run_ms(5_000);
    assert!(s.w.nodes[OLD].machine.as_ref().is_some_and(|m| m.group_status(G).is_none()), "G started again on its old engine");

    s.w.final_reads();
    assert!(s.until(300_000, |w| w.finished), "the run did not finish");
    let reader = s.w.feeds.first().expect("a reader");
    let (lost, end) = (reader.lost_ranges(G).to_vec(), reader.position(G).map(|f| f.pos).expect("G followed"));
    let (mid, again, fresh) = (reader.doc_src(mid), reader.doc_src(again), reader.doc_src(fresh));
    let fired = s.w.points.fired;
    let (stats, violations) = s.w.feed_result();
    Outcome { stats, violations, s: snap, g2, read, checkpoint, lost, end, mid, again, fresh, fired }
}

/// The reader paused before S reads the rest of G's records from G's
/// segments in S3 (G's engine is gone), then G2's: nothing is rewound
/// and nothing lost.
#[test]
fn a_feed_reader_before_the_restore_point_reads_on_from_the_old_groups_segments() {
    let o = restore_with_reader(At::Before, None);
    assert!(o.violations.is_empty(), "{:?}", o.violations);
    assert_eq!((o.stats.rewinds, o.stats.reloaded), (0, 0), "{:?}", o.lost);
    assert!(o.mid.is_some_and(|(g, i)| g == G && i.0 <= o.s), "the write before S was read from G's segments: {:?}", o.mid);
    assert!(o.fresh.is_some_and(|(g, _)| g == o.g2), "the write in G2 was read from G2's segments: {:?}", o.fresh);
    assert_eq!(o.end.group, o.g2, "the reader went on in G2");
}

/// The reader at S goes on from the end of G's last segment to G2's
/// first, losing nothing and rewound never.
#[test]
fn a_feed_reader_at_the_restore_point_goes_on_in_the_restored_group() {
    let o = restore_with_reader(At::OnS, None);
    assert!(o.violations.is_empty(), "{:?}", o.violations);
    assert_eq!((o.stats.rewinds, o.stats.reloaded), (0, 0), "{:?}", o.lost);
    assert!(o.read.index.0 <= o.s);
    assert!(o.fresh.is_some_and(|(g, _)| g == o.g2), "the write in G2 was read from G2's segments: {:?}", o.fresh);
    assert_eq!(o.end.group, o.g2, "the reader went on in G2");
}

/// The reader past S is answered `rewound` at its newest checkpoint at or
/// below S, once, and repaired: the range from there to its last record
/// is reported lost, the key put only after S is reloaded, and the key
/// put after S and again in G2 ends as G2's record wrote it, though that
/// record counts fewer changes than the lost one. The feed-exact check
/// passes.
#[test]
fn a_feed_reader_past_the_restore_point_is_rewound_to_its_checkpoint_and_repaired() {
    let o = restore_with_reader(At::Past, None);
    assert!(o.violations.is_empty(), "{:?}", o.violations);
    assert_eq!(o.stats.rewinds, 1, "{:?}", o.lost);
    let cp = o.checkpoint.expect("a checkpoint at or below S");
    assert!(cp.last.index.0 <= o.s && cp.group == G, "{cp:?}");
    assert_eq!(o.lost, vec![(cp.last.index, o.read.index)], "rewound to the newest checkpoint at or below S {}", o.s);
    assert!(o.stats.reloaded >= 1, "the key put only after S is reloaded: {:?}", o.stats);
    assert!(o.again.is_some_and(|(g, _)| g == o.g2), "the key put again in G2 is G2's record's: {:?}", o.again);
    assert!(o.fresh.is_some_and(|(g, _)| g == o.g2), "{:?}", o.fresh);
    assert_eq!(o.end.group, o.g2, "the reader went on in G2");
}

/// The restore's steps crashed, a reader past S: G2's log created before
/// its first write (a power loss), that write (a kill and a power loss),
/// `RestoreGroup` answered (both), G2's base fetched for its load, and G's
/// old engine once it dropped G (both). Each crash fires, the restore ends, and the
/// reader is rewound once and repaired, the feed checkers passing.
#[test]
fn a_feed_reader_past_the_restore_point_is_repaired_whatever_restore_step_crashed() {
    let cases = [
        (Point::LogCreate, true),
        (Point::LogAppend, false),
        (Point::LogAppend, true),
        (Point::RestoreGroup, false),
        (Point::RestoreGroup, true),
        (Point::MergeFetch, true),
        (Point::DropGroup, false),
        (Point::DropGroup, true),
    ];
    for (point, power) in cases {
        let o = restore_with_reader(At::Past, Some((point, power)));
        let what = format!("{point:?} power {power}");
        assert_eq!(o.fired, 1, "{what}: the crash did not fire");
        assert!(o.violations.is_empty(), "{what}: {:?}", o.violations);
        assert_eq!(o.stats.rewinds, 1, "{what}: {:?}", o.lost);
        assert!(o.again.is_some_and(|(g, _)| g == o.g2), "{what}: {:?}", o.again);
        assert_eq!(o.end.group, o.g2, "{what}");
    }
}
