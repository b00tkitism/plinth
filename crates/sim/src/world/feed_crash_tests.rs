//! Crash points with the feed reader on. A feed record is part of its
//! step's warm append (docs/DESIGN.md, "Feed records"), so the feed adds
//! no durable step and no crash point of its own. Each step it relies on
//! gets runs crashed there, by a power loss and by a process kill, while
//! a reader follows every group: the crash fires, and the feed checkers
//! (`world::feed`) pass with every other checker. The restore's steps are
//! scripted in `restore_tests`.
//!
//! Each case crashes a seed's run at the middle reach of its point in the
//! same run without a crash (a seed fixes the run up to the crash).

use std::collections::BTreeMap;
use std::sync::OnceLock;

use crate::crash::{CrashAt, Point};
use crate::kv::{KvFinal, KvRecord};
use crate::{RunResult, SimConfig};

/// The warm tier's steps and the snapshot's first and last ones.
const STEPS: [Point; 8] = [
    Point::WarmCreate,
    Point::WarmAppend,
    Point::WarmClose,
    Point::WarmSync,
    Point::SideCreate,
    Point::SnapshotCreate,
    Point::SnapshotSync,
    Point::SnapshotInstall,
];
/// The freezes of a vshard move and of a key's home move.
const FREEZES: [Point; 2] = [Point::VShardFreeze, Point::KeyFreeze];

/// A run with a reader: no faults and no member changes, so the armed
/// crash is its only one, and sync on commit, so the crash takes nothing
/// acknowledged. With moves the run is the default length: moves start
/// late, and a short one often has none of a kind.
fn cfg(seed: u64, moves: bool) -> SimConfig {
    let duration_ms = if moves { SimConfig::default().duration_ms } else { 20_000 };
    SimConfig { seed, faults: false, moves, members: false, sync_on_commit: Some(true), duration_ms, feed: true, ..SimConfig::default() }
}

/// A seed's run without a crash: how often it reached each point, and the
/// `S3Upload` reach of each upload of a warm segment holding feed records
/// (the sim helper notes them).
struct Dry {
    seed: u64,
    counts: BTreeMap<Point, u64>,
    feed_uploads: Vec<u64>,
}

/// The first seed whose run without a crash passes and reaches every one
/// of `points`, and, if `uploads`, an upload of a segment with feed
/// records.
fn find(moves: bool, points: &[Point], uploads: bool) -> Dry {
    for seed in 1..=SEEDS {
        let r = crate::kv::run(cfg(seed, moves));
        assert!(r.violations.is_empty(), "seed {seed} without a crash: {:?}", r.violations);
        let feed_uploads: Vec<u64> = r.history.notes.iter().filter_map(|n| n.split_once("holds feed records (S3Upload #")?.1.strip_suffix(')')?.parse().ok()).collect();
        let reached = points.iter().all(|p| r.points.counts.get(p).is_some_and(|n| *n > 0));
        if reached && (!uploads || !feed_uploads.is_empty()) {
            return Dry { seed, counts: r.points.counts, feed_uploads };
        }
    }
    panic!("no seed of 1..={SEEDS} reaches {points:?}");
}

/// The dry run of the cases without moves.
fn plain() -> &'static Dry {
    static DRY: OnceLock<Dry> = OnceLock::new();
    DRY.get_or_init(|| find(false, &STEPS, true))
}

/// Seeds searched for a dry run. Without faults a vshard moves in few
/// runs (moves start only while the workload runs): seeds 8 and 11 of
/// 1-16 did until a Located answer was learned for the whole process,
/// which moved the runs' draws; now seed 40 is the first.
const SEEDS: u64 = 48;

/// The dry run of a case with moves that reaches `point`.
fn moving(point: Point) -> Dry {
    find(true, &[point], false)
}

/// The middle reach of `point` in `dry`'s run.
fn middle(dry: &Dry, point: Point) -> u64 {
    dry.counts.get(&point).map_or(1, |n| n.div_ceil(2))
}

/// `dry`'s seed run with the crash at the `nth` reach of `point`: it
/// fires, every checker passes, and the reader read records.
fn crashed(dry: &Dry, moves: bool, point: Point, nth: u64, power: bool) -> RunResult<KvRecord, KvFinal> {
    let what = format!("seed {} {point:?} #{nth} power {power}", dry.seed);
    let r = crate::kv::run(SimConfig { crash_at: vec![CrashAt { point, nth, power }], ..cfg(dry.seed, moves) });
    assert_eq!(r.points.fired, 1, "{what}: the crash did not fire");
    assert!(r.violations.is_empty(), "{what}: {:?}\n{}", r.violations, r.history.notes.join("\n"));
    assert!(r.feed.on && r.feed.records > 0, "{what}: {:?}", r.feed);
    r
}

/// A segment's creation, the warm append of a step (its unit records and
/// feed records in one write), the write that closes the segment (the
/// closing slice before a snapshot, its trailer) and the segment's sync.
#[test]
fn the_feed_stays_exact_through_a_crash_at_a_warm_append_or_a_segment_close() {
    let d = plain();
    for point in [Point::WarmCreate, Point::WarmAppend, Point::WarmClose, Point::WarmSync] {
        for power in [true, false] {
            crashed(d, false, point, middle(d, point), power);
        }
    }
}

/// The closing slice before a snapshot landed and the snapshot just began
/// (its side part's file created, then its own).
#[test]
fn the_feed_stays_exact_through_a_crash_between_a_closing_slice_and_its_snapshot() {
    let d = plain();
    for point in [Point::SideCreate, Point::SnapshotCreate] {
        for power in [true, false] {
            crashed(d, false, point, middle(d, point), power);
        }
    }
}

/// The snapshot after a closing slice synced, then renamed into place.
#[test]
fn the_feed_stays_exact_through_a_crash_at_a_snapshot_install() {
    let d = plain();
    for point in [Point::SnapshotSync, Point::SnapshotInstall] {
        for power in [true, false] {
            crashed(d, false, point, middle(d, point), power);
        }
    }
}

/// The helper's upload of a warm segment holding feed records: crashed
/// once it is in S3 (no other voter has it and the engine is not told),
/// and once every voter has it (the engine not told it is verified). The
/// crash comes right after the note of that segment's upload.
#[test]
fn the_feed_stays_exact_through_a_crash_at_the_upload_of_a_segment_with_feed_records() {
    let d = plain();
    let nth = d.feed_uploads[d.feed_uploads.len() / 2];
    let upload = format!("holds feed records (S3Upload #{nth})");
    for point in [Point::S3Upload, Point::S3Verify] {
        for power in [true, false] {
            let r = crashed(d, false, point, nth, power);
            let crash = format!("crash point {point:?} #{nth}");
            let at = |text: &str| r.history.notes.iter().position(|n| n.contains(text));
            let (noted, fired) = (at(&upload), r.history.notes.iter().position(|n| n.ends_with(&crash)));
            assert!(noted.is_some() && noted < fired, "{point:?} power {power}: the crash is not at that upload ({noted:?}, {fired:?})");
        }
    }
}

/// A vshard's `Freeze` and a key's freeze for its home move applied: each
/// closes the frozen units' pending records in a slice, their feed
/// records with them.
#[test]
fn the_feed_stays_exact_through_a_crash_at_a_freeze() {
    for point in FREEZES {
        let d = moving(point);
        for power in [true, false] {
            crashed(&d, true, point, middle(&d, point), power);
        }
    }
}
