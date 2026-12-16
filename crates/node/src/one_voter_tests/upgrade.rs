//! In-place upgrade from plinth 1.1: a lone voter's data directory and S3
//! as 1.1 left them (`as_plinth_1_1`: entries, slices and closes with no
//! feed), then this version started on them.

use super::*;
use crate::leader::as_plinth_1_1;

/// Group 1's closed segments on node 1, by first index.
fn closed_segments(c: &Lone) -> Vec<u64> {
    local_segments(c, 0, G1)
}

/// Group 1's local snapshot files (`snap/1/…`) of index above `keep`.
fn snapshots_above(c: &Lone, keep: u64) -> Vec<String> {
    let index = |p: &str| p.strip_prefix("snap/1/")?.get(..20)?.parse::<u64>().ok();
    c.w.disks[0].files.keys().filter(|p| index(p).is_some_and(|i| i > keep)).cloned().collect()
}

/// Group 1's local snapshot indexes on node 1, oldest first.
fn local_snapshots(w: &TestWorld<Kv>) -> Vec<u64> {
    let index = |p: &str| p.strip_prefix("snap/1/")?.strip_suffix(".snap")?.parse::<u64>().ok();
    w.disks[0].files.keys().filter_map(|p| index(p)).collect()
}

/// Group 1's open warm segment's length on node 1 (0 with none open).
fn open_segment_len(c: &Lone) -> u64 {
    let open = |b: &Vec<u8>| plinth_state::segment::closed(b).is_none();
    c.w.disks[0].files.iter().filter(|(p, b)| p.starts_with("warm/1/") && open(b)).map(|(_, b)| b.len() as u64).max().unwrap_or(0)
}

/// `restore_tune`, and an outbox RAM cap of one entry a destination, so
/// each slice spills the queue for group 2 into the segment (core
/// records, written with the feed off too: the key-value engine's own
/// records are only what its feed attaches).
fn upgrade_tune(cfg: EngineConfig) -> EngineConfig {
    let cfg = restore_tune(cfg);
    EngineConfig { tune: Tune { outbox_cap_per_dst: 1, ..cfg.tune }, ..cfg }
}

/// `upgrade_tune` as plinth 1.1 ran: no feed.
fn tune_1_1(cfg: EngineConfig) -> EngineConfig {
    let cfg = upgrade_tune(cfg);
    EngineConfig { tune: Tune { feed: false, ..cfg.tune }, ..cfg }
}

/// The feed records among segment bytes.
fn feed_records(bytes: &[u8]) -> usize {
    let mut at = 0;
    let mut n = 0;
    while let Some(Ok(f)) = plinth_state::feed::next_frame(bytes, at) {
        n += usize::from(f.payload.first() == Some(&plinth_state::feed::REC_FEED));
        at += f.frame.len();
    }
    n
}

/// What plinth 1.1 left: the world (its process still running), the key it
/// wrote, and the closed segments' bytes, by S3 key.
struct LeftBy11 {
    c: Lone,
    k: Key,
    segments: BTreeMap<String, Vec<u8>>,
}

/// Plinth 1.1 runs group 1 on node 1, sending to group 2 on node 2, cut
/// off so nothing is acknowledged: `closes` times, transfers are sliced
/// into the open segment (the queue spilled), and the next snapshot's
/// close then writes only its trailer. The helper verifies the uploads of
/// all closes but the last, so no snapshot past it reaches S3 and the log
/// keeps every entry after the one before; S3 is then given every closed
/// segment's bytes, as 1.1's helper uploaded them.
fn left_by_1_1(closes: usize) -> LeftBy11 {
    as_plinth_1_1::set(true);
    let mut c = Lone::new(2, tune_1_1);
    members(&mut c, G1, &[1]);
    members(&mut c, G2, &[2]);
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    assert_eq!(c.step(1, create(G2, &[2], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    c.wait_serving(1, G2, 5_000);
    let (k, b) = (key(42), key(7));
    for e in c.map.iter_mut().filter(|e| e.0 == b.vshard()) {
        e.1 = G2;
    }
    for h in c.helpers.clone() {
        c.w.control(h, &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    }
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    assert_eq!(c.step(1, Admin::Activate { group: G2, unit: MoveUnit::VShard(b.vshard()), epoch: 1 }), Ok(()));
    assert!(matches!(c.ask(0, 1, send(k, 1)), KvReply::Done { .. }));
    c.w.cut = Some(1);
    let mut id = 10;
    for close in 0..closes {
        let snaps = local_snapshots(&c.w).len();
        // The last close and its snapshot are never verified: no
        // snapshot past it reaches S3 and the log keeps its entries.
        c.hold_warm = close + 1 == closes;
        for _ in 0..3 {
            id += 1;
            assert!(matches!(c.ask(0, id, transfer(k, b)), KvReply::Done { .. }), "{}", c.w.describe());
        }
        // Sliced (every 200 ms; the snapshot timer is 2 s).
        c.run_until(600, |_, _| false);
        let sliced = open_segment_len(&c);
        assert!(sliced > 0, "close {close}: nothing sliced");
        let closed_before = closed_segments(&c);
        assert!(c.run_until(5_000, |w, _| local_snapshots(w).len() > snaps), "close {close}: no snapshot");
        let new: Vec<u64> = closed_segments(&c).into_iter().filter(|i| !closed_before.contains(i)).collect();
        let [seg] = new[..] else { panic!("close {close}: closed {new:?}") };
        let len = c.w.disks[0].files[&format!("warm/1/{seg:020}.seg")].len();
        assert_eq!(len as u64, sliced + plinth_state::warm::TRAILER_BYTES as u64, "close {close}: the close wrote only its trailer");
    }
    as_plinth_1_1::set(false);
    let segments: BTreeMap<String, Vec<u8>> = closed_segments(&c).into_iter().map(|i| (format!("warm/1/{i:020}"), c.w.disks[0].files[&format!("warm/1/{i:020}.seg")].clone())).collect();
    for (key, bytes) in &segments {
        assert_eq!(feed_records(bytes), 0, "{key}: plinth 1.1 wrote no feed record");
        c.s3.insert(key.clone(), bytes.clone());
    }
    let last = segments.keys().filter_map(|k| k.strip_prefix("warm/1/")?.parse::<u64>().ok()).max();
    assert!(c.newest_snapshot(G1) < last, "no snapshot past the last close in S3");
    LeftBy11 { c, k, segments }
}

/// This version starts on what plinth 1.1 left after `closes` closes, its
/// local snapshots gone but the first if `keep_first` (a crash before
/// they were written). It replays the entries
/// 1.1 logged after the snapshot it loads with the feed off, so every
/// segment 1.1 closed is written again byte for byte and S3 refuses no
/// upload; uploads, snapshots and trims go on, and the feed starts at
/// its first `SetGroupTune`: a segment closed after it holds feed records.
fn upgrade_replays_into_the_bytes_1_1_wrote(closes: usize, keep_first: bool) {
    let LeftBy11 { mut c, k, segments } = left_by_1_1(closes);
    let keep = if keep_first { *local_snapshots(&c.w).first().expect("a snapshot") } else { 0 };
    for p in snapshots_above(&c, keep) {
        c.w.disks[0].files.remove(&p);
    }
    c.hold_warm = false;
    c.restart(0, upgrade_tune(config(1)));
    c.wait_serving(0, G1, 10_000);
    let feed_on = |w: &TestWorld<Kv>| w.nodes[0].leader_state(G1).is_some_and(|s| s.group_tune().feed);
    assert!(c.run_until(5_000, |w, _| feed_on(w)), "the feed never started");
    c.w.cut = None;
    for id in 100..103 {
        assert!(matches!(c.ask(0, id, send(k, id)), KvReply::Done { .. }), "{}", c.w.describe());
    }
    let last = segments.keys().filter_map(|k| k.strip_prefix("warm/1/")?.parse::<u64>().ok()).max().expect("1.1 closed a segment");
    let trimmed = |w: &TestWorld<Kv>| w.nodes[0].groups.get(&G1).is_some_and(|g| g.status().first_index.0 > last);
    assert!(c.run_until(30_000, |w, _| trimmed(w)), "no trim past 1.1's segments: {}", c.w.describe());
    assert_eq!(c.conflicts, Vec::<String>::new(), "uploads S3 refused");
    for (key, bytes) in &segments {
        assert_eq!(c.s3.get(key), Some(bytes), "{key}: S3 holds 1.1's bytes");
        let local = c.w.disks[0].files.get(&format!("{key}.seg"));
        assert!(local.is_none_or(|b| b == bytes), "{key}: written again with other bytes");
    }
    let fed: Vec<&String> = c.s3.iter().filter(|(key, b)| key.starts_with("warm/1/") && !segments.contains_key(*key) && feed_records(b) > 0).map(|(key, _)| key).collect();
    assert!(!fed.is_empty(), "no segment closed after the upgrade holds a feed record");
    assert!(c.newest_snapshot(G1).is_some_and(|s| s > last), "no snapshot past 1.1's segments in S3");
}

/// A group 1.1 never snapshotted (its one snapshot's write lost) replays
/// from its first entry.
#[test]
fn a_group_plinth_1_1_never_snapshotted_replays_from_its_first_entry_into_the_bytes_it_wrote() {
    upgrade_replays_into_the_bytes_1_1_wrote(1, false);
}

/// A group with a snapshot of 1.1 replays the entries after it: the second
/// close, after the snapshot it loads, is written again.
#[test]
fn a_group_with_a_plinth_1_1_snapshot_replays_past_it_into_the_bytes_it_wrote() {
    upgrade_replays_into_the_bytes_1_1_wrote(2, true);
}
