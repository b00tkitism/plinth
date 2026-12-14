//! `ReadFeed` against a lone voter's group (`crate::feed`): a reader
//! follows the group from its start, from the local disk and from S3,
//! waits at its end until a write lands or its wait ends, is redirected or
//! rewound, and follows a restored group through its old group's segments
//! up to the restore point.

use super::*;
use plinth_core::feed::{FeedChunk, FeedFrom, FeedMark, FeedPos, FeedRewound};
use plinth_core::io::{ConnId, Input};
use plinth_core::request::CoreRequest;
use plinth_kvtest::KvState;

fn read_feed(from: Vec<FeedFrom>, wait_ms: u32) -> Request {
    read_feed_in(from, wait_ms, 1 << 20)
}

fn read_feed_in(from: Vec<FeedFrom>, wait_ms: u32, max_bytes: u32) -> Request {
    Request::Core(CoreRequest::ReadFeed { from, wait_ms, max_bytes })
}

fn at(pos: FeedPos) -> FeedFrom {
    FeedFrom { pos, checkpoints: Vec::new() }
}

/// The one chunk of a feed answer.
fn one_chunk(r: KvReply) -> FeedChunk {
    match r {
        KvReply::Feed { mut chunks, not_leader, rewound } if chunks.len() == 1 && not_leader.is_empty() && rewound.is_empty() => chunks.remove(0),
        other => panic!("not one chunk: {other:?}"),
    }
}

/// What a reader of the kv feed keeps: each key's state with the highest
/// `changes`, and the positions after each record read.
#[derive(Default)]
struct Reader {
    states: BTreeMap<Key, KvState>,
    afters: Vec<FeedPos>,
    /// Entries read.
    entries: usize,
}

impl Reader {
    fn take(&mut self, chunk: &FeedChunk) {
        for r in &chunk.records {
            for item in &r.items {
                let attached: Vec<&[u8]> = item.attached.iter().map(Vec::as_slice).collect();
                let s = KvState::from_entry(&item.bytes, &attached).expect("a kv feed entry");
                self.entries += 1;
                let kept = self.states.entry(s.key).or_insert(s);
                if s.changes > kept.changes {
                    *kept = s;
                }
            }
            self.afters.push(r.after);
        }
    }
}

/// Follow a feed on node `i` from `pos` until it has nothing more.
fn follow(c: &mut Lone, i: usize, pos: FeedPos, r: &mut Reader) -> FeedPos {
    follow_in(c, i, pos, r, 1 << 20)
}

/// `follow`, with replies of `max_bytes`.
fn follow_in(c: &mut Lone, i: usize, mut pos: FeedPos, r: &mut Reader, max_bytes: u32) -> FeedPos {
    for n in 0..5_000 {
        let chunk = one_chunk(c.ask(i, 1_000 + n, read_feed_in(vec![at(pos)], 0, max_bytes)));
        r.take(&chunk);
        let done = chunk.at_end && chunk.records.is_empty();
        assert!(done || chunk.next != pos || !chunk.records.is_empty(), "no progress at {pos:?}");
        pos = chunk.next;
        if done {
            return pos;
        }
    }
    panic!("the feed never ended: {}", c.w.describe());
}

#[test]
fn a_reader_follows_a_lone_voters_group_from_its_start_from_disk_and_from_s3() {
    let keys = [key(42), key(7)];
    let (mut c, _) = lone_with_snapshot(&keys);
    let mut r = Reader::default();
    let end = follow(&mut c, 0, FeedPos::start(G1), &mut r);
    assert_eq!(r.states.len(), 2, "{:?}", r.states);
    assert!(r.states.values().all(|s| s.version == 3 && s.value == 3), "{:?}", r.states);
    // At the end: answered at once, nothing new, the same position.
    let chunk = one_chunk(c.ask(0, 1, read_feed(vec![at(end)], 0)));
    assert_eq!((chunk.records.len(), chunk.next, chunk.at_end), (0, end, true));
    // Without the closed segments on the disk: the same, from S3.
    let open = c.w.nodes[0].leader_state(G1).and_then(|st| st.open_segment()).map(|o| plinth_state::warm::segment_path(G1, o.index));
    let gone: Vec<String> = c.w.disks[0].files.keys().filter(|p| p.starts_with("warm/1/") && Some(p.as_str()) != open.as_deref()).cloned().collect();
    assert!(!gone.is_empty(), "closed segments");
    for p in &gone {
        c.w.disks[0].files.remove(p);
        c.w.control(c.helpers[0], &ToEngine::FileChanged { path: p.clone() });
    }
    let mut again = Reader::default();
    assert_eq!(follow(&mut c, 0, FeedPos::start(G1), &mut again), end);
    assert_eq!(again.states, r.states);
    assert_eq!(again.afters, r.afters, "the same records, at the same positions");
}

#[test]
fn a_reader_at_the_end_waits_for_a_landed_record_or_its_wait() {
    let k = key(42);
    let (mut c, _) = lone_with_snapshot(&[k]);
    let mut r = Reader::default();
    let end = follow(&mut c, 0, FeedPos::start(G1), &mut r);
    let client = c.w.connect_test(0, Listener::Client);
    c.w.send_test(client, &to_bytes(&ClientFrame::Request { id: 1, request: read_feed(vec![at(end)], 5_000) }));
    c.run_until(500, |_, _| false);
    assert!(client_replies(&mut c.w, client).is_empty(), "parked");
    assert_eq!(c.w.nodes[0].feed_asks(), 1);
    // A second ask on the connection answers the parked one, then parks itself.
    c.w.send_test(client, &to_bytes(&ClientFrame::Request { id: 2, request: read_feed(vec![at(end)], 5_000) }));
    let mut got = Vec::new();
    c.run_until(500, |w, _| {
        got.extend(client_replies(w, client));
        false
    });
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0].0, 1, "the replaced ask");
    assert_eq!(one_chunk(got.remove(0).1).records.len(), 0);
    // A write lands: the parked ask wakes with it.
    assert!(matches!(c.ask(0, 3, send(k, 4)), KvReply::Done { .. }));
    let mut woke = None;
    let answered = c.run_until(5_000, |w, _| {
        woke = client_replies(w, client).into_iter().find(|(id, _)| *id == 2).map(|(_, r)| r).or(woke.take());
        woke.is_some()
    });
    assert!(answered, "never woke: {}", c.w.describe());
    let chunk = one_chunk(woke.unwrap_or(KvReply::Err(CoreError::NotReady)));
    assert!(!chunk.records.is_empty() || chunk.next != end, "woken with news");
    r.take(&chunk);
    // The reader may first be moved on to the segment the write opened.
    let end = follow(&mut c, 0, chunk.next, &mut r);
    assert_eq!(r.states[&k].value, 4);
    // With nothing written, the wait ends with an empty answer.
    c.w.send_test(client, &to_bytes(&ClientFrame::Request { id: 4, request: read_feed(vec![at(end)], 1_000) }));
    let mut late = None;
    c.run_until(800, |w, _| {
        late = client_replies(w, client).into_iter().next();
        late.is_some()
    });
    assert!(late.is_none(), "answered before its wait ended");
    let ended = c.run_until(2_000, |w, _| {
        late = client_replies(w, client).into_iter().next();
        late.is_some()
    });
    assert!(ended);
    let chunk = one_chunk(late.map(|(_, r)| r).unwrap_or(KvReply::Err(CoreError::NotReady)));
    assert!(chunk.records.is_empty() && chunk.at_end);
    // A closed connection's parked ask is dropped.
    c.w.send_test(client, &to_bytes(&ClientFrame::Request { id: 5, request: read_feed(vec![at(chunk.next)], 5_000) }));
    c.run_until(300, |_, _| false);
    assert_eq!(c.w.nodes[0].feed_asks(), 1);
    c.w.queue.push_back((0, Input::Closed { conn: ConnId(client - 1) }));
    c.run_until(100, |_, _| false);
    assert_eq!(c.w.nodes[0].feed_asks(), 0);
}

#[test]
fn positions_not_led_here_are_redirected_and_lost_ones_rewound() {
    let (mut c, _) = lone_with_snapshot(&[key(42)]);
    let mut r = Reader::default();
    let end = follow(&mut c, 0, FeedPos::start(G1), &mut r);
    let nothing = c.ask(0, 9, read_feed(vec![], 5_000));
    assert_eq!(nothing, KvReply::Feed { chunks: vec![], not_leader: vec![], rewound: vec![] }, "no positions: answered at once");
    let elsewhere = c.ask(0, 1, read_feed(vec![at(FeedPos::start(GroupId(9)))], 5_000));
    assert_eq!(elsewhere, KvReply::Feed { chunks: vec![], not_leader: vec![(GroupId(9), None)], rewound: vec![] });
    // A record of another term at a written index: lost.
    let lost = FeedPos { last: FeedMark { index: end.last.index, term: end.last.term + 7 }, ..end };
    let checkpoint = r.afters[0];
    let back = c.ask(0, 2, read_feed(vec![FeedFrom { pos: lost, checkpoints: vec![checkpoint] }], 5_000));
    assert_eq!(back, KvReply::Feed { chunks: vec![], not_leader: vec![], rewound: vec![FeedRewound { group: G1, to: checkpoint }] });
    let start = c.ask(0, 3, read_feed(vec![at(lost)], 0));
    assert_eq!(start, KvReply::Feed { chunks: vec![], not_leader: vec![], rewound: vec![FeedRewound { group: G1, to: FeedPos::start(G1) }] });
    // Past the applied end and past the log: lost too.
    let ahead = FeedPos { last: FeedMark { index: LogIndex(end.last.index.0 + 1_000), term: end.last.term }, ..end };
    let back = c.ask(0, 4, read_feed(vec![at(ahead)], 0));
    assert!(matches!(back, KvReply::Feed { rewound, .. } if rewound.len() == 1));
}

#[test]
fn a_restored_group_serves_its_old_groups_feed_up_to_the_restore_point() {
    let keys = [key(42), key(7)];
    let (mut c, s) = lone_with_snapshot(&keys);
    let mut before = Reader::default();
    let end = follow(&mut c, 0, FeedPos::start(G1), &mut before);
    assert!(end.last.index.0 <= s, "every record is at or below S");
    c.w.frozen = Some(0);
    store_restored_base(&mut c.s3, G1, G3, s);
    assert_eq!(c.step(1, Admin::RestoreGroup { group: G3, from: G1, index: LogIndex(s) }), Ok(()));
    serve_restored(&mut c, 1, &keys);
    // From the start: the old group's segments from S3, then the new group's.
    let mut r = Reader::default();
    let end3 = follow(&mut c, 1, FeedPos::start(G1), &mut r);
    assert_eq!(r.states, before.states);
    assert_eq!(end3.group, G3, "it went on in the restored group");
    // At S: the old position goes on in the restored group, nothing lost.
    let mut at_s = Reader::default();
    assert_eq!(follow(&mut c, 1, end, &mut at_s), end3);
    assert!(at_s.states.is_empty());
    // Past S: rewound to the newest checkpoint at or below it.
    let past = FeedPos { last: FeedMark { index: LogIndex(s + 3), term: end.last.term }, ..end };
    let back = c.ask(1, 1, read_feed(vec![FeedFrom { pos: past, checkpoints: vec![before.afters[0], end] }], 0));
    assert_eq!(back, KvReply::Feed { chunks: vec![], not_leader: vec![], rewound: vec![FeedRewound { group: G1, to: end }] });
    // A write in the restored group comes next.
    assert!(matches!(c.ask(1, 2, send(keys[0], 9)), KvReply::Done { .. }));
    let mut after = Reader::default();
    c.run_until(1_000, |_, _| false);
    follow(&mut c, 1, end3, &mut after);
    assert_eq!(after.states[&keys[0]].value, 9);
}

/// Puts of key `k` sent in batch frames of 1024 on one connection: the
/// number answered `Done`.
fn burst(c: &mut Lone, k: Key, batches: u64) -> u64 {
    let client = c.w.connect_test(0, Listener::Client);
    let mut done = 0;
    for b in 0..batches {
        let items: Vec<(u64, Request)> = (0..1024).map(|i| (b * 1024 + i + 1, send(k, b * 1024 + i + 1))).collect();
        c.w.send_test(client, &to_bytes(&ClientFrame::RequestBatch { items }));
        let mut got = 0;
        let answered = c.run_until(30_000, |w, _| {
            for (_, r) in client_replies(w, client) {
                got += 1;
                done += u64::from(matches!(r, KvReply::Done { .. }));
            }
            got == 1024
        });
        assert!(answered, "batch {b}: {got} answers: {}", c.w.describe());
    }
    done
}

/// A lone voter whose group wrote one step of `batches` bursts of puts
/// of one key (its vshard's freeze closed the slice): the world, the key
/// and the changes.
fn burst_step(batches: u64) -> (Lone, Key, u64) {
    let k = key(42);
    let quiet = |cfg| EngineConfig { voters: Voters::ONE, tune: Tune { slice_ms: 3_600_000, slice_bytes: u64::MAX, snapshot_interval_ms: 3_600_000, ..Tune::default() }, ..cfg };
    let mut c = Lone::new(1, quiet);
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    let changes = burst(&mut c, k, batches);
    // The freeze's closing slice writes them all in one step.
    assert_eq!(c.step(0, Admin::Freeze { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 2 }), Ok(()));
    (c, k, changes)
}

#[test]
fn a_record_cut_by_its_window_is_read_whole_from_where_it_starts() {
    let (mut c, k, changes) = burst_step(3);
    let mut whole = Reader::default();
    let end = follow(&mut c, 0, FeedPos::start(G1), &mut whole);
    assert_eq!(whole.states[&k].changes, changes);
    // Windows of 16 KiB: the units are passed, then the record read whole,
    // its attachments in one read beside a read the disk already holds.
    c.w.nodes[0].set_disk_bounds(64, 4);
    assert!(c.w.nodes[0].take_read_slots(1));
    let mut small = Reader::default();
    assert_eq!(follow_in(&mut c, 0, FeedPos::start(G1), &mut small, 16 << 10), end);
    c.w.nodes[0].release_read_slots(1);
    assert_eq!((small.states, small.entries, small.afters), (whole.states, whole.entries, whole.afters));
}

#[test]
fn a_step_whose_feed_passes_a_reply_frame_is_read_in_records_under_the_cap() {
    // About 70 reply bytes per change: past a reply frame in one step.
    let (mut c, k, changes) = burst_step(132);
    assert!(changes > (plinth_core::limits::CLIENT_FRAME_MAX / 70) as u64, "{changes} changes");
    let mut r = Reader::default();
    let mut pos = FeedPos::start(G1);
    let mut records = Vec::new();
    for n in 0..1_000 {
        let chunk = one_chunk(c.ask(0, 10_000 + n, read_feed(vec![at(pos)], 0)));
        r.take(&chunk);
        records.extend(chunk.records.iter().map(|rec| (rec.mark, rec.closing, crate::feed::record_size(rec))));
        if chunk.at_end && chunk.records.is_empty() {
            break;
        }
        pos = chunk.next;
    }
    assert_eq!(r.states[&k].changes, changes, "every change read");
    assert_eq!(r.entries, changes as usize, "each once");
    let step = records.last().map(|x| x.0).expect("records");
    let of_step: Vec<_> = records.iter().filter(|x| x.0 == step).collect();
    assert!(of_step.len() > 8, "the step's feed in several records: {}", of_step.len());
    assert!(of_step.iter().all(|x| x.2 <= plinth_core::limits::FEED_RECORD_MAX + 64), "each under the cap");
    let closing: Vec<bool> = of_step.iter().map(|x| x.1).collect();
    assert_eq!(closing.iter().filter(|x| **x).count(), 1, "one closing record");
    assert_eq!(closing.last(), Some(&true), "the step's last");
    // Windows smaller than a record: the units before it are passed, then
    // the record is read whole.
    let mut small = Reader::default();
    follow_in(&mut c, 0, FeedPos::start(G1), &mut small, 64 << 10);
    assert_eq!((small.states, small.entries), (r.states, r.entries));
    assert_eq!(small.afters, r.afters, "the same records");
}

#[test]
fn small_replies_read_the_same_records_in_more_steps() {
    let keys = [key(42), key(7)];
    let (mut c, _) = lone_with_snapshot(&keys);
    for n in 4..40 {
        assert!(matches!(c.ask(0, n, send(keys[(n % 2) as usize], n)), KvReply::Done { .. }));
    }
    c.run_until(1_000, |_, _| false);
    let mut whole = Reader::default();
    let end = follow(&mut c, 0, FeedPos::start(G1), &mut whole);
    // Windows smaller than a record: each record read whole once its
    // window reaches it, after the records before it.
    let mut small = Reader::default();
    assert_eq!(follow_in(&mut c, 0, FeedPos::start(G1), &mut small, 300), end);
    assert_eq!(small.afters, whole.afters, "the same records");
    assert_eq!(small.states, whole.states);
    // One record per reply at most once it is past the budget.
    let first = one_chunk(c.ask(0, 99, read_feed_in(vec![at(FeedPos::start(G1))], 0, 1)));
    assert!(first.records.len() <= 1, "{:?}", first.records.len());
}

#[test]
fn a_record_its_file_ends_inside_is_answered_retry_later() {
    let (mut c, _, _) = burst_step(3);
    let mut whole = Reader::default();
    follow(&mut c, 0, FeedPos::start(G1), &mut whole);
    let record = *whole.afters.last().expect("a record");
    // The segment cut inside its last record (its trailer gone too).
    let path = plinth_state::warm::segment_path(G1, record.seg);
    let file = c.w.disks[0].files.get_mut(&path).expect("the segment on disk");
    file.truncate(record.offset as usize - 100);
    // Its S3 copy too: a short local copy is read from there.
    if let Some(copy) = c.s3.get_mut(&format!("warm/{}/{:020}", G1.0, record.seg.0)) {
        copy.truncate(record.offset as usize - 100);
    }
    let mut pos = FeedPos::start(G1);
    for n in 0..100 {
        match c.ask(0, 2 + n, read_feed_in(vec![at(pos)], 0, 16 << 10)) {
            KvReply::Feed { chunks, .. } if !chunks[0].at_end => pos = chunks[0].next,
            KvReply::Err(CoreError::RetryLater { .. }) => return,
            other => panic!("{other:?}"),
        }
    }
    panic!("never refused");
}

/// True if `r` is the "retry later" a refused or failed feed read gets.
fn retry_later(r: &KvReply) -> bool {
    matches!(r, KvReply::Err(CoreError::RetryLater { .. }))
}

/// Send `request` on a new client connection of node `i` without waiting:
/// the connection.
/// The position of the group's first segment's start (a position at no
/// segment is a lookup, not a disk read).
fn first_segment(c: &mut Lone) -> FeedPos {
    let pos = one_chunk(c.ask(0, 900, read_feed(vec![at(FeedPos::start(G1))], 0))).next;
    assert_ne!(pos.seg, LogIndex(0), "moved on to a segment");
    pos
}

fn send_on_new(c: &mut Lone, i: usize, id: u64, request: Request) -> u64 {
    let client = c.w.connect_test(i, Listener::Client);
    c.w.send_test(client, &to_bytes(&ClientFrame::Request { id, request }));
    client
}

#[test]
fn a_segment_read_that_fails_is_answered_retry_later() {
    let (mut c, _) = lone_with_snapshot(&[key(42)]);
    let mut r = Reader::default();
    follow(&mut c, 0, FeedPos::start(G1), &mut r);
    let p0 = first_segment(&mut c);
    let first = r.afters[0];
    // Every read of the group's segments fails (EIO).
    c.w.disks[0].bad_under = Some(format!("warm/{}/", G1.0));
    assert!(retry_later(&c.ask(0, 1, read_feed(vec![at(p0)], 0))));
    c.w.disks[0].bad_under = None;
    let again = one_chunk(c.ask(0, 2, read_feed(vec![at(p0)], 0)));
    assert_eq!(again.records.first().map(|r| r.after), Some(first), "read again once the disk is good");
}

#[test]
fn a_feed_read_that_waited_too_long_for_a_disk_slot_is_answered_retry_later() {
    let (mut c, _) = lone_with_snapshot(&[key(42)]);
    let mut r = Reader::default();
    follow(&mut c, 0, FeedPos::start(G1), &mut r);
    let p0 = first_segment(&mut c);
    c.w.nodes[0].set_disk_bounds(64, 1);
    assert!(c.w.nodes[0].take_read_slots(1));
    let queued = send_on_new(&mut c, 0, 1, read_feed(vec![at(p0)], 0));
    c.run_until(500, |_, _| false);
    assert!(client_replies(&mut c.w, queued).is_empty(), "waits for a slot");
    // A slot comes free past `READ_QUEUE_WAIT_MS`: the next read to finish
    // drops the waiting one unread.
    c.w.nodes[0].release_read_slots(1);
    let fresh = one_chunk(c.ask(0, 2, read_feed(vec![at(p0)], 0)));
    assert!(!fresh.records.is_empty());
    let mut late = None;
    c.run_until(1_000, |w, _| {
        late = client_replies(w, queued).into_iter().next().map(|(_, r)| r);
        late.is_some()
    });
    assert!(late.as_ref().is_some_and(retry_later), "{late:?}");
}

#[test]
fn feed_reads_past_the_leaders_job_cap_are_refused() {
    let (mut c, _) = lone_with_snapshot(&[key(42)]);
    let mut r = Reader::default();
    follow(&mut c, 0, FeedPos::start(G1), &mut r);
    let p0 = first_segment(&mut c);
    // No read starts: every ask's read waits in the queue.
    c.w.nodes[0].set_disk_bounds(64, 1);
    assert!(c.w.nodes[0].take_read_slots(1));
    let cap = crate::leader::feed::FEED_JOBS_MAX;
    let waiting: Vec<u64> = (0..cap).map(|n| send_on_new(&mut c, 0, 1 + n as u64, read_feed(vec![at(p0)], 0))).collect();
    c.run_until(50, |_, _| false);
    assert!(waiting.iter().all(|w| client_replies(&mut c.w, *w).is_empty()), "the cap's reads wait");
    let over = send_on_new(&mut c, 0, 9_999, read_feed(vec![at(p0)], 0));
    let mut got = None;
    c.run_until(50, |w, _| {
        got = client_replies(w, over).into_iter().next().map(|(_, r)| r);
        got.is_some()
    });
    assert!(got.as_ref().is_some_and(retry_later), "{got:?}");
    c.w.nodes[0].release_read_slots(1);
}
