//! `ReadFeed` against a lone voter's group (`crate::feed`): a reader
//! follows the group from its start, from the local disk and from S3,
//! waits at its end until a write lands or its wait ends, is redirected or
//! rewound, and follows a restored group through its old group's segments
//! up to the restore point. One test runs on a three-voter group, whose
//! leadership moves while a read is in flight.

use super::*;
use crate::group::tick_ms;
use plinth_core::control::FromEngine;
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

/// The entry of the closed segment `file`'s closing feed record (a mark,
/// if the closing step had no entries).
fn closing_mark(file: &[u8]) -> FeedMark {
    assert!(plinth_state::segment::closed(file).is_some(), "a closed segment");
    let (mut at, mut mark) = (0, None);
    while let Some(Ok(f)) = plinth_state::feed::next_frame(file, at) {
        if let Ok(h) = plinth_state::feed::feed_head(f.payload) {
            mark = h.closing.then_some(FeedMark { index: h.index, term: h.term });
        }
        at += f.frame.len();
    }
    mark.expect("the closing step's feed record")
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
        for r in plinth_wire::decode_records(&chunk.records).expect("records decode") {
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
    // A closed connection's parked ask is dropped. The segment may have
    // closed meanwhile (the snapshot's slice): then the first ask passes
    // its closing mark and is answered.
    c.w.send_test(client, &to_bytes(&ClientFrame::Request { id: 5, request: read_feed(vec![at(chunk.next)], 5_000) }));
    c.run_until(300, |_, _| false);
    let (_, reply) = client_replies(&mut c.w, client).into_iter().next().expect("the segment closed: answered with its closing mark");
    let moved = one_chunk(reply);
    let file = &c.w.disks[0].files[&plinth_state::warm::segment_path(G1, chunk.next.seg)];
    let closing = closing_mark(file);
    assert_eq!((moved.records.len(), moved.at_end, moved.next.seg, moved.next.last), (0, true, chunk.next.seg, closing), "only the mark moved");
    c.w.send_test(client, &to_bytes(&ClientFrame::Request { id: 6, request: read_feed(vec![at(moved.next)], 5_000) }));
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
    // A record of an older term at a written index: lost.
    let lost = FeedPos { last: FeedMark { index: end.last.index, term: end.last.term - 1 }, ..end };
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

/// A position whose last record is of a term above the leader's was read
/// from a newer leader: this one is deposed and does not know it yet (cut
/// off from the voters that elected the other). It cannot judge the
/// position, so the reader is sent elsewhere with no hint, never rewound:
/// past its log or at an index it holds under another term alike.
#[test]
fn a_position_of_a_newer_term_than_the_leaders_is_redirected_not_rewound() {
    let (mut c, _) = lone_with_snapshot(&[key(42)]);
    let mut r = Reader::default();
    let end = follow(&mut c, 0, FeedPos::start(G1), &mut r);
    let term = c.w.nodes[0].debug_raft().into_iter().find(|(g, _)| *g == G1).map(|(_, v)| v.term).expect("G1 led here");
    let newer = FeedMark { index: end.last.index, term: term + 1 };
    let past_log = FeedPos { last: FeedMark { index: LogIndex(end.last.index.0 + 1_000), ..newer }, ..end };
    let held_index = FeedPos { last: newer, ..end };
    for (id, pos) in [(1, past_log), (2, held_index)] {
        let back = c.ask(0, id, read_feed(vec![FeedFrom { pos, checkpoints: vec![r.afters[0]] }], 0));
        assert_eq!(back, KvReply::Feed { chunks: vec![], not_leader: vec![(G1, None)], rewound: vec![] }, "{pos:?}");
    }
    // The leader's own term still decides by the history: lost.
    let lost = FeedPos { last: FeedMark { index: LogIndex(end.last.index.0 + 1_000), term }, ..end };
    let back = c.ask(0, 3, read_feed(vec![at(lost)], 0));
    assert_eq!(back, KvReply::Feed { chunks: vec![], not_leader: vec![], rewound: vec![FeedRewound { group: G1, to: FeedPos::start(G1) }] });
}

#[test]
fn a_restored_group_serves_its_old_groups_feed_up_to_the_restore_point() {
    let keys = [key(42), key(7)];
    let (mut c, s) = lone_with_snapshot(&keys);
    let mut before = Reader::default();
    let end = follow(&mut c, 0, FeedPos::start(G1), &mut before);
    assert!(end.last.index.0 <= s, "every record is at or below S");
    c.w.frozen = Some(0);
    let start = store_restored_base(&mut c.s3, G1, G3, s);
    assert_eq!(c.step(1, start), Ok(()));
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
    // The old group's terms are not the restored group's: a record of the
    // old group under a term above the restored leader's is judged by the
    // history (lost here), not taken for a newer leader's.
    let term3 = c.w.nodes[1].debug_raft().into_iter().find(|(g, _)| *g == G3).map(|(_, v)| v.term).expect("G3 led here");
    let other = FeedPos { last: FeedMark { index: end.last.index, term: term3 + 1 }, ..end };
    let back = c.ask(1, 3, read_feed(vec![FeedFrom { pos: other, checkpoints: vec![before.afters[0]] }], 0));
    assert_eq!(back, KvReply::Feed { chunks: vec![], not_leader: vec![], rewound: vec![FeedRewound { group: G1, to: before.afters[0] }] });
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
        records.extend(chunk.records.iter().map(|b| plinth_wire::FeedRecordRef::parse(b).map(|rec| (rec.mark, rec.closing, b.len())).expect("decodes")));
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
    assert!(of_step.iter().all(|x| x.2 <= plinth_core::limits::FEED_RECORD_MAX), "each under the cap");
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
    // However small: a read always holds what it needs to get on.
    let mut least = Reader::default();
    assert_eq!(follow_in(&mut c, 0, FeedPos::start(G1), &mut least, 1), end);
    assert_eq!(least.afters, whole.afters);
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

/// Where the frames of `file` start.
fn frame_starts(file: &[u8]) -> Vec<usize> {
    let (mut at, mut starts) = (0, Vec::new());
    while let Some(Ok(f)) = plinth_state::feed::next_frame(file, at) {
        starts.push(at);
        at += f.frame.len();
    }
    starts
}

/// Damage anywhere in a closed segment, frame headers included (a frame cut
/// by the window is passed by its length alone): a reader is never told that
/// there is nothing more, the helper is asked to heal the file, and once it
/// is healed the reader gets every record.
#[test]
fn a_damaged_segment_is_named_and_read_on_once_it_is_healed() {
    let (mut c, _, _) = burst_step(3);
    let mut whole = Reader::default();
    let end = follow_in(&mut c, 0, FeedPos::start(G1), &mut whole, 16 << 10);
    let path = plinth_state::warm::segment_path(G1, whole.afters[0].seg);
    let good = c.w.disks[0].files[&path].clone();
    let starts = frame_starts(&good);
    // Bits of a frame's length, of its checksum, and of its payload.
    let bits = [0, 5, 9, 14, 17, 21, 25, 31, 40, 80];
    let spots: Vec<(usize, usize)> = starts.iter().step_by(starts.len().div_ceil(12)).chain(starts.last()).flat_map(|at| bits.map(|b| (*at, b))).collect();
    let mut healed = 0;
    for (n, (frame, bit)) in spots.into_iter().enumerate() {
        c.w.disks[0].files.get_mut(&path).expect("the segment")[frame + bit / 8] ^= 1 << (bit % 8);
        let control = |c: &mut Lone, msg: ToEngine| {
            let helper = c.helpers[0];
            c.w.control(helper, &msg);
        };
        control(&mut c, ToEngine::FileChanged { path: path.clone() });
        c.damaged.clear();
        let (mut r, mut pos, mut hurt) = (Reader::default(), FeedPos::start(G1), false);
        for i in 0..5_000 {
            match c.ask(0, 10_000 + i, read_feed_in(vec![at(pos)], 0, 16 << 10)) {
                KvReply::Feed { chunks, .. } => {
                    r.take(&chunks[0]);
                    if chunks[0].at_end && chunks[0].records.is_empty() {
                        break;
                    }
                    pos = chunks[0].next;
                }
                KvReply::Err(CoreError::RetryLater { .. }) if !hurt => {
                    hurt = true;
                    assert_eq!(c.damaged, vec![path.clone()], "frame {frame} bit {bit}: named to the helper");
                    c.w.disks[0].files.insert(path.clone(), good.clone());
                    control(&mut c, ToEngine::FileChanged { path: path.clone() });
                }
                other => panic!("frame {frame} bit {bit}: {other:?}"),
            }
        }
        // (The trailer's own damage may go unseen: every record is read.)
        assert_eq!((pos, &r.afters, &r.states), (end, &whole.afters, &whole.states), "spot {n}: frame {frame} bit {bit}, healed: {hurt}");
        c.w.disks[0].files.insert(path.clone(), good.clone());
        healed += usize::from(hurt);
        // Named again only after a while.
        c.run_until(10_001, |_, _| false);
    }
    assert!(healed > 80, "{healed}");
}

/// A group whose changes went to several closed segments, one per
/// snapshot, none open: its key, and the segments' names.
fn closed_segments(n: u64) -> (Lone, Key, Vec<LogIndex>) {
    let mut c = Lone::new(2, restore_tune);
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    let k = key(42);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    for i in 1..=n {
        assert!(matches!(c.ask(0, i, send(k, i)), KvReply::Done { .. }), "{}", c.w.describe());
        let written = c.status(0, G1).applied.0;
        let mut stored = false;
        for _ in 0..30 {
            let open = c.w.nodes[0].leader_state(G1).and_then(|st| st.open_segment()).is_some();
            stored = c.newest_snapshot(G1).is_some_and(|s| s >= written) && !open;
            if stored {
                break;
            }
            c.run_until(1_000, |_, _| false);
        }
        assert!(stored, "write {i} is in no closed segment: {}", c.w.describe());
    }
    let mut segs: Vec<LogIndex> = c.w.disks[0].list(&format!("warm/{}", G1.0)).unwrap().iter().map(|f| LogIndex(f.strip_suffix(".seg").unwrap().parse().unwrap())).collect();
    segs.sort();
    assert_eq!(segs.len() as u64, n, "{segs:?}");
    (c, k, segs)
}

/// Segments missing on the leader's disk and in S3, any of them: a reader
/// gets every record before the first missing one, then "retry later",
/// never a later record, and the rest once they are back.
#[test]
fn a_reader_never_goes_on_past_a_missing_segment() {
    let (mut c, _, segs) = closed_segments(4);
    let mut whole = Reader::default();
    let end = follow(&mut c, 0, FeedPos::start(G1), &mut whole);
    assert_eq!(whole.entries, 4);
    for mask in 1u32..1 << segs.len() {
        let gone: Vec<LogIndex> = segs.iter().enumerate().filter(|(i, _)| mask & (1 << i) != 0).map(|(_, s)| *s).collect();
        let mut kept = Vec::new();
        for s in &gone {
            let path = plinth_state::warm::segment_path(G1, *s);
            let stored = format!("warm/{}/{:020}", G1.0, s.0);
            kept.push((path.clone(), c.w.disks[0].files.remove(&path).expect("on disk"), stored.clone(), c.s3.remove(&stored)));
            c.w.control(c.helpers[0], &ToEngine::FileChanged { path });
        }
        let (mut r, mut pos, mut refused) = (Reader::default(), FeedPos::start(G1), 0);
        for i in 0..200 {
            match c.ask(0, 10_000 + i, read_feed(vec![at(pos)], 0)) {
                KvReply::Feed { chunks, .. } => {
                    r.take(&chunks[0]);
                    let done = chunks[0].at_end && chunks[0].records.is_empty();
                    assert!(!done || refused > 2, "{gone:?} missing, and the reader is told it read everything, at {pos:?}");
                    if done {
                        break;
                    }
                    pos = chunks[0].next;
                }
                KvReply::Err(CoreError::RetryLater { .. }) => {
                    refused += 1;
                    let before = segs.iter().take_while(|s| **s < gone[0]).count();
                    assert_eq!(r.entries, before, "{gone:?} missing: every record before them, none after");
                    // (Refused for as long as it is missing.)
                    if refused == 3 {
                        for (path, file, stored, object) in kept.drain(..) {
                            c.w.disks[0].files.insert(path.clone(), file);
                            object.map(|o| c.s3.insert(stored, o));
                            c.w.control(c.helpers[0], &ToEngine::FileChanged { path });
                        }
                    }
                }
                other => panic!("{gone:?} missing: {other:?}"),
            }
        }
        assert_eq!(refused, 3, "{gone:?} missing");
        assert_eq!((&r.afters, &r.states), (&whole.afters, &whole.states), "{gone:?} missing for a while");
        assert_eq!(pos.last, end.last);
    }
}

/// Warm segments taken from node `i`'s disk and from S3 (`take_away`).
struct Away {
    i: usize,
    /// Path and bytes of the local files, S3 key and bytes of the objects.
    files: Vec<(String, Vec<u8>)>,
    objects: Vec<(String, Vec<u8>)>,
}

/// Take the segments `segs` of group `g` from node `i`'s disk and from S3.
fn take_away(c: &mut Lone, i: usize, g: GroupId, segs: &[LogIndex]) -> Away {
    let mut away = Away { i, files: Vec::new(), objects: Vec::new() };
    for s in segs {
        let path = plinth_state::warm::segment_path(g, *s);
        let stored = format!("warm/{}/{:020}", g.0, s.0);
        away.objects.extend(c.s3.remove(&stored).map(|o| (stored, o)));
        away.files.extend(c.w.disks[i].files.remove(&path).map(|f| (path.clone(), f)));
        c.w.control(c.helpers[i], &ToEngine::FileChanged { path });
    }
    away
}

fn put_back(c: &mut Lone, away: Away) {
    c.s3.extend(away.objects);
    for (path, file) in away.files {
        c.w.disks[away.i].files.insert(path.clone(), file);
        c.w.control(c.helpers[away.i], &ToEngine::FileChanged { path });
    }
}

/// `burst_step(132)`, whose last step takes many feed records, read whole:
/// the world, and each record's position after it.
fn long_step() -> (Lone, Vec<FeedPos>) {
    let (mut c, _, _) = burst_step(132);
    let mut whole = Reader::default();
    follow(&mut c, 0, FeedPos::start(G1), &mut whole);
    let last = *whole.afters.last().expect("records");
    let step: Vec<FeedPos> = whole.afters.iter().filter(|a| a.last == last.last).copied().collect();
    assert!(step.len() > 8 && step.iter().all(|a| a.seg == last.seg), "one step in several records: {step:?}");
    (c, whole.afters)
}

/// A change of another key, in a segment of its own once `freeze` closes it.
fn write_in_next_segment(c: &mut Lone) -> Key {
    let k = (43..).map(key).find(|k| k.vshard() != key(42).vshard()).expect("another vshard");
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    assert!(matches!(c.ask(0, 7_000, send(k, 1)), KvReply::Done { .. }));
    k
}

/// A reader between two records of one step, whose segment is gone from the
/// leader's disk and from S3, is answered "retry later": as long as the
/// segment is the newest, and when another follows it. It reads the rest
/// of the step once the segment is back. A reader that has read the segment
/// to its end goes on without it.
#[test]
fn a_reader_inside_a_step_of_a_missing_segment_never_loses_the_rest_of_it() {
    let (mut c, afters) = long_step();
    let end = *afters.last().expect("records");
    let inside = *afters.iter().find(|a| a.last == end.last).expect("the step's first record");
    let away = take_away(&mut c, 0, G1, &[end.seg]);
    for n in 0..3 {
        let r = c.ask(0, 1 + n, read_feed(vec![at(inside)], 0));
        assert!(retry_later(&r), "the newest segment is missing: {r:?}");
    }
    let k = write_in_next_segment(&mut c);
    assert_eq!(c.step(0, Admin::Freeze { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 2 }), Ok(()));
    for n in 0..3 {
        let r = c.ask(0, 10 + n, read_feed(vec![at(inside)], 0));
        assert!(retry_later(&r), "a segment follows the missing one: {r:?}");
    }
    let mut past = Reader::default();
    follow(&mut c, 0, end, &mut past);
    assert_eq!((past.entries, past.afters[0].seg > end.seg), (1, true), "nothing left to read in the missing one");
    put_back(&mut c, away);
    let mut rest = Reader::default();
    follow(&mut c, 0, inside, &mut rest);
    let unread = afters.iter().skip_while(|a| **a != inside).skip(1);
    assert_eq!(rest.afters, unread.chain(&past.afters).copied().collect::<Vec<_>>(), "the rest of the step, then the next segment");
}

/// As above, while the segment after the missing one cannot tell yet: its
/// read fails, or its first write has not landed. Never answered as if the
/// reader were at the end or in the next segment. One that has read the
/// missing segment to its end goes on in the next one: the leader itself
/// knows that nothing lies between.
#[test]
fn a_reader_stays_in_a_missing_segment_until_the_next_one_can_be_read() {
    let (mut c, _, _) = burst_step(3);
    let end = c.w.nodes[0].leader_state(G1).expect("leader").last_fed();
    let k = write_in_next_segment(&mut c);
    take_away(&mut c, 0, G1, &[end.seg]);
    // Step by step until the slice of the freeze is applied: its write is
    // on its way.
    let unit = MoveUnit::VShard(k.vshard());
    let client = c.w.connect_test(0, Listener::Client);
    c.run_until(10, |_, _| false);
    c.w.control(c.helpers[0], &ToEngine::Admin(Admin::Freeze { group: G1, unit, epoch: 2 }));
    let next = |c: &Lone| c.w.nodes[0].leader_state(G1).map(|st| st.last_fed().seg).filter(|s| *s > end.seg);
    while next(&c).is_none() {
        assert!(c.w.step(), "never sliced: {}", c.w.describe());
    }
    let seg = next(&c).expect("the next segment");
    let landing = std::mem::take(&mut c.w.queue);
    let unread = FeedPos { seg: end.seg, ..FeedPos::start(G1) };
    let ask_now = |c: &mut Lone, id, pos| {
        c.w.send_test(client, &to_bytes(&ClientFrame::Request { id, request: read_feed(vec![at(pos)], 0) }));
        let mut got = None;
        c.run_until(1_000, |w, _| {
            got = client_replies(w, client).into_iter().next().map(|(_, r)| r);
            got.is_some()
        });
        got.expect("an answer")
    };
    let r = ask_now(&mut c, 1, unread);
    assert!(retry_later(&r), "its first write has not landed: {r:?}");
    let next = FeedPos { seg, offset: 0, ..end };
    let moved = one_chunk(ask_now(&mut c, 2, end));
    assert_eq!((moved.records.len(), moved.next, moved.at_end), (0, next, false), "nothing left in the missing one");
    let waits = one_chunk(ask_now(&mut c, 3, next));
    assert_eq!((waits.records.len(), waits.next, waits.at_end), (0, next, true), "nothing of the next one landed");
    c.w.queue.extend(landing);
    c.run_until(1_000, |_, _| false);
    c.w.disks[0].bad_under = Some(plinth_state::warm::segment_path(G1, seg));
    for (id, pos) in [(2, unread), (3, next)] {
        let r = c.ask(0, id, read_feed(vec![at(pos)], 0));
        assert!(retry_later(&r), "it cannot be read, from {pos:?}: {r:?}");
    }
    c.w.disks[0].bad_under = None;
    let r = c.ask(0, 4, read_feed(vec![at(unread)], 0));
    assert!(retry_later(&r), "it tells of the missing one: {r:?}");
    let mut past = Reader::default();
    follow(&mut c, 0, end, &mut past);
    assert_eq!(past.entries, 1);
}

/// A reader between two records of one multi-record step in a missing
/// segment (`Ask::From`): when the next segment is already opened in state
/// (`feed_end` is past the missing segment) yet the helper's `NextSegment`
/// listing returns `Ok(None)` (e.g., before the new segment's `Open` hits
/// disk, or after filtering out a stale segment), `feed_looked_up` must not
/// move the reader straight to `feed_newest` without checking `feed_leave`
/// (`before.is_past(&left)`), which would silently skip the rest of the step.
#[test]
fn a_reader_inside_a_step_of_a_missing_segment_never_skips_when_listing_returns_none() {
    let (mut c, afters) = long_step();
    let end = *afters.last().expect("records");
    let inside = *afters.iter().find(|a| a.last == end.last).expect("the step's first record");
    assert!(inside.seg == end.seg && inside.offset < end.offset);
    let k = write_in_next_segment(&mut c);
    let away = take_away(&mut c, 0, G1, &[end.seg]);
    assert_eq!(c.step(0, Admin::Freeze { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 2 }), Ok(()));
    assert!(c.w.nodes[0].leader_state(G1).expect("leader").last_fed().seg > end.seg);

    // Ask from `inside` without the helper stand-ins so we answer `Fetch`
    // as missing and `NextSegment` with `Ok(None)` (the race where the new
    // segment is not yet visible on disk or in S3).
    let h = c.helpers[0];
    let _ = c.w.take_frames(h);
    let client = send_on_new(&mut c, 0, 1, read_feed(vec![at(inside)], 0));
    let mut lookup = None;
    let asked = c.w.run_until(5_000, |w| {
        for f in w.take_frames(h) {
            match plinth_wire::from_bytes::<FromEngine>(&f) {
                Ok(FromEngine::Fetch { request, .. }) => {
                    w.control(h, &ToEngine::Fetched { request, result: Err("not in S3".into()), covers: None });
                }
                Ok(FromEngine::NextSegment { request, group, after, .. }) if group == G1 && after.0 + 1 == end.seg.0 => {
                    lookup = Some(request);
                }
                _ => {}
            }
        }
        lookup.is_some()
    });
    assert!(asked, "no NextSegment lookup for missing segment: {}", c.w.describe());
    assert!(client_replies(&mut c.w, client).is_empty(), "must wait for NextSegment");
    c.w.control(h, &ToEngine::NextSegment { request: lookup.unwrap_or(0), result: Ok(None) });
    let mut got = None;
    let answered = c.w.run_until(1_000, |w| {
        got = got.take().or_else(|| client_replies(w, client).into_iter().next().map(|(_, r)| r));
        got.is_some()
    });
    assert!(answered, "no reply after NextSegment(None): {}", c.w.describe());
    assert!(got.as_ref().is_some_and(retry_later), "moved past unread records of step {:?}: {got:?}", end.last);

    // Once the missing segment returns, the reader receives the rest of the step.
    put_back(&mut c, away);
    let mut rest = Reader::default();
    follow(&mut c, 0, inside, &mut rest);
    let unread: Vec<FeedPos> = afters.iter().skip_while(|a| **a != inside).skip(1).copied().collect();
    assert!(rest.afters.starts_with(&unread), "missing records of step: got {:?}, want prefix {:?}", rest.afters, unread);
}

/// A restored group whose old group's segments S3 lost, all or any one of
/// them: a reader is answered "retry later" within a few asks, wherever it
/// starts, never sent round between the two groups, and has every record
/// once they are back.
#[test]
fn a_reader_of_a_restored_group_waits_for_its_old_groups_missing_segments() {
    let keys = [key(42)];
    let (mut c, _) = lone_with_snapshot(&keys);
    // A second segment of the old group.
    assert!(matches!(c.ask(0, 10, send(keys[0], 4)), KvReply::Done { .. }));
    let written = c.status(0, G1).applied.0;
    for _ in 0..30 {
        if c.newest_snapshot(G1).is_some_and(|s| s >= written) {
            break;
        }
        c.run_until(1_000, |_, _| false);
    }
    let s = c.newest_snapshot(G1).filter(|s| *s >= written).expect("a snapshot after the write");
    c.w.frozen = Some(0);
    let start = store_restored_base(&mut c.s3, G1, G3, s);
    assert_eq!(c.step(1, start), Ok(()));
    serve_restored(&mut c, 1, &keys);
    // The new group's own segment.
    assert!(matches!(c.ask(1, 1, send(keys[0], 9)), KvReply::Done { .. }));
    c.run_until(1_000, |_, _| false);
    let mut whole = Reader::default();
    let end = follow(&mut c, 1, FeedPos::start(G1), &mut whole);
    assert!(end.group == G3 && whole.afters.last().is_some_and(|a| a.group == G3), "{end:?}");
    let mut segs: Vec<LogIndex> = whole.afters.iter().filter(|a| a.group == G1).map(|a| a.seg).collect();
    segs.dedup();
    assert!(segs.len() > 1, "{segs:?}");
    let some: Vec<Vec<LogIndex>> = segs.iter().map(|s| vec![*s]).chain([segs.clone()]).collect();
    for gone in some {
        let away = take_away(&mut c, 1, G1, &gone);
        let [(mut r, pos), _] = [FeedPos::start(G1), FeedPos::start(G3)].map(|from| {
            let (mut r, mut pos) = (Reader::default(), from);
            let mut asks = 0;
            loop {
                asks += 1;
                assert!(asks < 20, "{gone:?} missing, from {from:?}: never told to retry, at {pos:?}");
                match c.ask(1, 100 + asks, read_feed(vec![at(pos)], 0)) {
                    KvReply::Feed { chunks, .. } => {
                        r.take(&chunks[0]);
                        assert!(!chunks[0].at_end, "{gone:?} missing, from {from:?}: told it is at the end");
                        pos = chunks[0].next;
                    }
                    other => {
                        assert!(retry_later(&other), "{other:?}");
                        break;
                    }
                }
            }
            let before: Vec<FeedPos> = whole.afters.iter().filter(|a| a.group == G1 && a.seg < gone[0]).copied().collect();
            assert_eq!(r.afters, before, "{gone:?} missing, from {from:?}: every record before it, none after");
            (r, pos)
        });
        put_back(&mut c, away);
        assert_eq!(follow(&mut c, 1, pos, &mut r), end);
        assert_eq!(r.afters, whole.afters, "{gone:?} back");
    }
}

/// True if `r` is the "retry later" a refused or failed feed read gets.
fn retry_later(r: &KvReply) -> bool {
    matches!(r, KvReply::Err(CoreError::RetryLater { .. }))
}

/// Two groups led by one node, one with a segment in no store: an ask for
/// both is answered with the other's records, those it holds and those
/// written while the ask waits, and the first is to be retried until its
/// segment is back.
#[test]
fn a_groups_missing_segment_does_not_hold_the_feed_of_another() {
    let (mut c, _, segs) = closed_segments(1);
    let b = (43..).map(key).find(|b| b.vshard() != key(42).vshard()).expect("another vshard");
    for e in c.map.iter_mut().filter(|e| e.0 == b.vshard()) {
        *e = (b.vshard(), G2, MapEpoch(2));
    }
    members(&mut c, G2, &[1]);
    c.w.control(c.helpers[0], &ToEngine::Map { dc: DcId(1), epoch: MapEpoch(2), entries: c.map.clone() });
    assert_eq!(c.step(0, create(G2, &[1], &[])), Ok(()));
    c.wait_serving(0, G2, 5_000);
    assert_eq!(c.step(0, Admin::Activate { group: G2, unit: MoveUnit::VShard(b.vshard()), epoch: 1 }), Ok(()));
    assert!(matches!(c.ask(0, 100, send(b, 7)), KvReply::Done { .. }));
    c.run_until(1_000, |_, _| false);

    let away = take_away(&mut c, 0, G1, &segs);
    let first = FeedPos { seg: segs[0], ..FeedPos::start(G1) };
    let (mut r, mut pos) = (Reader::default(), FeedPos::start(G2));
    for n in 0..20 {
        let r2 = c.ask(0, 200 + n, read_feed(vec![at(first), at(pos)], 0));
        let KvReply::Feed { chunks, .. } = r2 else { panic!("G2's part is lost, at {pos:?}: {r2:?}") };
        assert_eq!((chunks[0].next, chunks[0].at_end, chunks[0].records.len()), (first, false, 0), "to be retried");
        r.take(&chunks[1]);
        pos = chunks[1].next;
        if chunks[1].at_end && chunks[1].records.is_empty() {
            break;
        }
    }
    assert_eq!(r.states[&b].value, 7);
    // Asked with a wait, over and over: G2's next record comes, whatever
    // G1 lacks.
    assert!(matches!(c.ask(0, 300, send(b, 8)), KvReply::Done { .. }));
    for n in 0..20 {
        let r2 = c.ask(0, 301 + n, read_feed(vec![at(first), at(pos)], 5_000));
        let KvReply::Feed { chunks, .. } = r2 else { panic!("G2's part is lost, at {pos:?}: {r2:?}") };
        assert!(chunks[0].next == first && !chunks[0].at_end, "still to be retried: {:?}", chunks[0]);
        r.take(&chunks[1]);
        pos = chunks[1].next;
    }
    assert_eq!(r.states[&b].value, 8);

    put_back(&mut c, away);
    follow(&mut c, 0, first, &mut r);
    assert_eq!(r.states[&key(42)].value, 1);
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

/// A segment read fails (EIO) while the helper still lists the segment
/// (`NextSegment` from just before it): the fault passes, so "retry
/// later", and the next ask reads it.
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
    assert_eq!(again.records.with_after().next().map(|x| x.1), Some(first), "read again once the disk is good");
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

/// The answers on `clients`, waiting `ms` for them with silent helpers.
fn answers_within(c: &mut Lone, ms: u64, clients: &[u64]) -> Vec<KvReply> {
    let mut got = Vec::new();
    c.w.run_until(ms, |w| {
        got.extend(clients.iter().flat_map(|x| client_replies(w, *x)).map(|(_, r)| r));
        got.len() == clients.len()
    });
    got
}

/// A segment is only in S3, which does not answer: every reader of it is
/// told "retry later" in time (also by an engine that fenced itself while
/// they waited), a read of the local disk does not wait behind them, and
/// one download serves them all once it comes.
#[test]
fn readers_of_a_segment_s3_is_slow_to_give_are_answered_in_time() {
    for fenced in [false, true] {
        let (mut c, _) = lone_with_snapshot(&[key(42)]);
        // A record per slice, and each snapshot closes a segment.
        for n in 4..24 {
            assert!(matches!(c.ask(0, n, send(key(42), n)), KvReply::Done { .. }));
            c.run_until(300, |_, _| false);
        }
        let mut r = Reader::default();
        follow(&mut c, 0, FeedPos::start(G1), &mut r);
        // With a record after it in its segment, and in a later one.
        let local = r.afters.windows(2).find(|w| w[0].seg == w[1].seg).expect("two records")[0];
        let away = *r.afters.iter().find(|p| p.seg > local.seg).expect("another segment");
        c.w.disks[0].files.remove(&plinth_state::warm::segment_path(G1, away.seg)).expect("on disk");
        c.w.nodes[0].set_disk_bounds(64, 4);
        if fenced {
            c.w.control(c.helpers[0], &ToEngine::KeepAlive { silence_ms: 100 });
        }
        let readers: Vec<u64> = (0..4).map(|n| send_on_new(&mut c, 0, 1 + n, read_feed(vec![at(away)], 0))).collect();
        c.w.run_until(20, |_| false);
        if !fenced {
            // One record: the read ends before the helper is asked for the
            // next segment.
            let other = send_on_new(&mut c, 0, 9, read_feed_in(vec![at(local)], 0, 1));
            let got = answers_within(&mut c, 50, &[other]);
            assert!(matches!(&got[..], [KvReply::Feed { .. }]), "a local read waits for S3: {got:?}");
        }
        let got = answers_within(&mut c, 700, &readers);
        assert!(got.len() == 4 && got.iter().all(retry_later), "fenced {fenced}: {got:?}");
        assert_eq!(c.w.nodes[0].fenced, fenced);
        if fenced {
            continue;
        }
        // The helper answers now: what was asked for serves the next ask.
        let asked = c.w.take_frames(c.helpers[0]);
        let fetches: Vec<&Vec<u8>> = asked.iter().filter(|f| matches!(plinth_wire::from_bytes(f), Ok(FromEngine::Fetch { .. }))).collect();
        assert_eq!(fetches.len(), 1, "one download");
        let Ok(FromEngine::Fetch { request, .. }) = plinth_wire::from_bytes(fetches[0]) else { panic!("a fetch") };
        let bytes = c.s3[&format!("warm/{}/{:020}", G1.0, away.seg.0)].clone();
        let copy = format!("fetch/{request}");
        c.w.disks[0].make_parents(&copy);
        c.w.disks[0].files.insert(copy.clone(), bytes);
        c.w.control(c.helpers[0], &ToEngine::Fetched { request, result: Ok(copy), covers: None });
        let mut rest = Reader::default();
        follow(&mut c, 0, away, &mut rest);
        let after = r.afters.iter().position(|p| *p == away).expect("read before") + 1;
        assert_eq!(rest.afters, r.afters[after..]);
    }
}

/// The `ReadFeed` refusals group `g` of node `i` counted since the last
/// call (`Refusal::ReadFeed`, its leader's included).
fn feed_refusals(c: &mut Lone, i: usize, g: GroupId) -> u64 {
    let refused = c.w.nodes[i].groups.get_mut(&g).map(|grp| grp.take_stats().refused.describe()).unwrap_or_default();
    refused.split(' ').find_map(|w| w.strip_prefix("read_feed=")?.parse().ok()).unwrap_or(0)
}

/// Past `FEED_JOBS_MAX` reads in flight an ask is answered "retry later"
/// at once, and the leader counts it (`Refusal::ReadFeed`).
#[test]
fn feed_reads_past_the_leaders_job_cap_are_refused_and_counted() {
    let (mut c, _) = lone_with_snapshot(&[key(42)]);
    let mut r = Reader::default();
    follow(&mut c, 0, FeedPos::start(G1), &mut r);
    let p0 = first_segment(&mut c);
    // No read starts: every ask's read waits in the queue.
    c.w.nodes[0].set_disk_bounds(64, 1);
    assert!(c.w.nodes[0].take_read_slots(1));
    feed_refusals(&mut c, 0, G1);
    let cap = crate::leader::feed::FEED_JOBS_MAX;
    let waiting: Vec<u64> = (0..cap).map(|n| send_on_new(&mut c, 0, 1 + n as u64, read_feed(vec![at(p0)], 0))).collect();
    c.run_until(50, |_, _| false);
    assert!(waiting.iter().all(|w| client_replies(&mut c.w, *w).is_empty()), "the cap's reads wait");
    assert_eq!(feed_refusals(&mut c, 0, G1), 0, "none refused below the cap");
    let over = send_on_new(&mut c, 0, 9_999, read_feed(vec![at(p0)], 0));
    let mut got = None;
    c.run_until(50, |w, _| {
        got = client_replies(w, over).into_iter().next().map(|(_, r)| r);
        got.is_some()
    });
    assert!(got.as_ref().is_some_and(retry_later), "{got:?}");
    assert_eq!(feed_refusals(&mut c, 0, G1), 1, "the ask past the cap is counted");
    c.w.nodes[0].release_read_slots(1);
}

/// A feed read the engine's read queue has no room for (`ReadFail::Busy`;
/// the queue is one job long here) is answered "retry later" at once and
/// counted, while the read queued before it still waits.
#[test]
fn a_feed_read_the_read_queue_has_no_room_for_is_answered_retry_later() {
    let (mut c, _) = lone_with_snapshot(&[key(42)]);
    let mut r = Reader::default();
    follow(&mut c, 0, FeedPos::start(G1), &mut r);
    let p0 = first_segment(&mut c);
    c.w.nodes[0].set_read_slots(1, 1);
    assert!(c.w.nodes[0].take_read_slots(1));
    feed_refusals(&mut c, 0, G1);
    let queued = send_on_new(&mut c, 0, 1, read_feed(vec![at(p0)], 0));
    c.run_until(50, |_, _| false);
    assert_eq!(c.w.nodes[0].read_jobs(), (1, 1), "the slot taken, the first read queued");
    let over = send_on_new(&mut c, 0, 2, read_feed(vec![at(p0)], 0));
    let mut got = None;
    c.run_until(50, |w, _| {
        got = client_replies(w, over).into_iter().next().map(|(_, r)| r);
        got.is_some()
    });
    assert!(got.as_ref().is_some_and(retry_later), "{got:?}");
    assert_eq!(feed_refusals(&mut c, 0, G1), 1, "counted");
    assert!(client_replies(&mut c.w, queued).is_empty(), "the queued read still waits");
    assert_eq!(c.w.nodes[0].read_jobs(), (1, 1));
    c.w.nodes[0].release_read_slots(1);
}

/// The next segment lookup after `after` that `pos`'s reader waits for is
/// answered with an error: the reader's answer, which comes soon whatever
/// its wait (`wait_ms`).
fn answer_with_a_failed_lookup(c: &mut Lone, id: u64, pos: FeedPos, wait_ms: u32) -> KvReply {
    let client = send_on_new(c, 0, id, read_feed(vec![at(pos)], wait_ms));
    // Run without the helper stand-ins: the lookup at the trailer waits.
    let h = c.helpers[0];
    let mut request = None;
    let asked = c.w.run_until(5_000, |w| {
        let found = w.take_frames(h).iter().find_map(|f| match plinth_wire::from_bytes::<FromEngine>(f) {
            Ok(FromEngine::NextSegment { request: id, group, after, .. }) if group == G1 && after == pos.seg => Some(id),
            _ => None,
        });
        request = request.or(found);
        request.is_some()
    });
    assert!(asked, "no lookup after the first segment: {}", c.w.describe());
    assert!(client_replies(&mut c.w, client).is_empty(), "waits for the lookup");
    c.w.control(h, &ToEngine::NextSegment { request: request.unwrap_or(0), result: Err("listing failed".into()) });
    let mut got = None;
    let answered = c.w.run_until(1_000, |w| {
        got = got.take().or_else(|| client_replies(w, client).into_iter().next().map(|(_, r)| r));
        got.is_some()
    });
    assert!(answered, "not answered: {}", c.w.describe());
    got.unwrap_or(KvReply::Err(CoreError::NotReady))
}

/// The helper cannot name the segment after a closed one (its listing
/// failed): the reader gets the records read up to the trailer and stays
/// after the last of them, never told that it is at the end, which nobody
/// knows. An ask from there is answered "retry later" soon, not kept for
/// its whole wait, and it reads on to the same end once the helper answers.
#[test]
fn a_next_segment_lookup_that_fails_keeps_the_reader_after_its_last_record() {
    let (mut c, _, segs) = closed_segments(3);
    let mut r = Reader::default();
    let end = follow(&mut c, 0, FeedPos::start(G1), &mut r);
    let p0 = first_segment(&mut c);
    let in_first: Vec<FeedPos> = r.afters.iter().filter(|a| a.seg == segs[0]).copied().collect();
    let last = *in_first.last().expect("records in the first segment");
    let chunk = one_chunk(answer_with_a_failed_lookup(&mut c, 1, p0, 0));
    assert_eq!(chunk.records.with_after().map(|x| x.1).collect::<Vec<_>>(), in_first, "the records up to the trailer");
    assert!(!chunk.at_end, "told it is at the end, two segments before it");
    // At the trailer, after the closing step's mark.
    let file = &c.w.disks[0].files[&plinth_state::warm::segment_path(G1, p0.seg)];
    assert!(chunk.next.seg == p0.seg && chunk.next.offset >= last.offset && chunk.next.last == closing_mark(file), "after the last record read: {:?}", chunk.next);
    let r = answer_with_a_failed_lookup(&mut c, 2, chunk.next, 10_000);
    assert!(retry_later(&r), "{r:?}");
    let mut again = Reader::default();
    assert_eq!(follow(&mut c, 0, chunk.next, &mut again), end, "read on once the helper answers");
    assert_eq!(again.entries, 2);
}

/// The lookups of the segment after `after` the helper was asked for.
fn lookups_after(c: &mut Lone, after: LogIndex) -> Vec<u64> {
    let frames = c.w.take_frames(c.helpers[0]);
    let ours = |f: &Vec<u8>| match plinth_wire::from_bytes(f) {
        Ok(FromEngine::NextSegment { request, group: G1, after: a, .. }) if a == after => Some(request),
        _ => None,
    };
    frames.iter().filter_map(ours).collect()
}

/// S3 does not answer the helper's listing of the next segment: every
/// reader that waits for it is answered in time, with the records read
/// before, or "retry later" without any. The helper is asked once,
/// however often readers ask, and its answer serves the next one, however
/// late it came.
#[test]
fn readers_of_a_next_segment_s3_is_slow_to_list_are_answered_in_time() {
    let (mut c, _, segs) = closed_segments(3);
    let mut r = Reader::default();
    follow(&mut c, 0, FeedPos::start(G1), &mut r);
    let p0 = first_segment(&mut c);
    let in_first: Vec<FeedPos> = r.afters.iter().filter(|a| a.seg == segs[0]).copied().collect();
    let start = FeedPos::start(G1);
    c.w.take_frames(c.helpers[0]);
    let readers = [send_on_new(&mut c, 0, 1, read_feed(vec![at(p0)], 0)), send_on_new(&mut c, 0, 2, read_feed(vec![at(p0)], 10_000))];
    let at_start = send_on_new(&mut c, 0, 3, read_feed(vec![at(start)], 0));
    let got = answers_within(&mut c, 1_000, &readers);
    assert_eq!(got.len(), 2, "not in time: {}", c.w.describe());
    let mut next = p0;
    for answer in got {
        let chunk = one_chunk(answer);
        assert_eq!(chunk.records.with_after().map(|x| x.1).collect::<Vec<_>>(), in_first, "the records read before");
        assert!(!chunk.at_end && chunk.next.seg == p0.seg, "{chunk:?}");
        next = chunk.next;
    }
    let got = answers_within(&mut c, 100, &[at_start]);
    assert!(got.len() == 1 && retry_later(&got[0]), "{got:?}");
    // Asked again and again.
    for id in 4..8 {
        let reader = send_on_new(&mut c, 0, id, read_feed(vec![at(next)], 0));
        let got = answers_within(&mut c, 1_000, &[reader]);
        assert!(got.len() == 1 && retry_later(&got[0]), "{got:?}");
    }
    let asked = lookups_after(&mut c, segs[0]);
    assert_eq!(asked.len(), 1, "one listing for all");
    // It answers at last, with nobody waiting.
    c.w.control(c.helpers[0], &ToEngine::NextSegment { request: asked[0], result: Ok(Some(segs[1])) });
    c.w.run_until(100, |_| false);
    let reader = send_on_new(&mut c, 0, 9, read_feed(vec![at(next)], 0));
    let got = answers_within(&mut c, 100, &[reader]);
    assert_eq!(got.into_iter().map(|a| one_chunk(a).next).collect::<Vec<_>>(), [FeedPos { seg: segs[1], offset: 0, ..next }]);
    assert_eq!(lookups_after(&mut c, segs[0]), vec![], "answered by the listing asked before");
}

/// The helper answers nothing (S3 hangs, and it with it): a reader that
/// follows the group is still sent each record soon after it is written,
/// over closed segments too, and waits at the end between them.
#[test]
fn a_reader_follows_the_group_over_its_segments_without_the_helper() {
    let (mut c, k, segs) = closed_segments(2);
    let mut r = Reader::default();
    let mut pos = follow(&mut c, 0, FeedPos::start(G1), &mut r);
    let (feed, writer) = (c.w.connect_test(0, Listener::Client), c.w.connect_test(0, Listener::Client));
    // Its last segment is gone from the disk too: nothing is read of it.
    let away = take_away(&mut c, 0, G1, &segs[1..]);
    c.w.send_test(feed, &to_bytes(&ClientFrame::Request { id: 1, request: read_feed(vec![at(pos)], 10_000) }));
    c.w.run_until(500, |_| false);
    assert!(client_replies(&mut c.w, feed).is_empty(), "at the end: parked");
    c.w.send_test(writer, &to_bytes(&ClientFrame::Request { id: 1, request: send(k, 9) }));
    for id in 2..6 {
        let mut got = None;
        c.w.run_until(2_000, |w| {
            got = client_replies(w, feed).into_iter().next().map(|(_, r)| r);
            got.is_some()
        });
        let chunk = one_chunk(got.unwrap_or_else(|| panic!("no answer at {pos:?}: {}", c.w.describe())));
        r.take(&chunk);
        pos = chunk.next;
        if r.entries == 3 {
            break;
        }
        c.w.send_test(feed, &to_bytes(&ClientFrame::Request { id, request: read_feed(vec![at(pos)], 10_000) }));
    }
    assert_eq!((r.entries, r.states[&k].value), (3, 9), "the record on the leader's own disk");
    put_back(&mut c, away);
}

/// A position in a segment that is not in the history (a lost window named
/// it, past the applied end of a leader started since; or the old group of
/// a restored one opened it past the restore point), whose reader lacks
/// records before it: the reader is sent back to them, not told that it is
/// at the end, nor on to the next group.
#[test]
fn a_reader_at_a_segment_outside_the_history_gets_the_records_it_lacks() {
    let (mut c, k, segs) = closed_segments(3);
    let mut whole = Reader::default();
    follow(&mut c, 0, FeedPos::start(G1), &mut whole);
    // As from the end of the first segment.
    let last = closing_mark(&c.w.disks[0].files[&plinth_state::warm::segment_path(G1, segs[0])]);
    let outside = |c: &Lone| FeedPos { group: G1, seg: LogIndex(c.status(0, G1).applied.0 + 50), offset: 0, last };
    c.restart(0, restore_tune(crate::testkit::config(1)));
    c.wait_serving(0, G1, 5_000);
    let pos = outside(&c);
    let mut rest = Reader::default();
    follow(&mut c, 0, pos, &mut rest);
    assert_eq!(rest.afters, whole.afters[1..], "of its own group");
    let s = c.newest_snapshot(G1).expect("a snapshot");
    c.w.frozen = Some(0);
    let start = store_restored_base(&mut c.s3, G1, G3, s);
    assert_eq!(c.step(1, start), Ok(()));
    serve_restored(&mut c, 1, &[k]);
    let mut rest = Reader::default();
    let end = follow(&mut c, 1, pos, &mut rest);
    assert_eq!((&rest.afters[..], end.group), (&whole.afters[1..], G3), "of the old group");
}

/// A reader that asks a leader still loading its state (a lone voter's
/// process started again), with a long wait, is told to retry, never that
/// it is at the end, and has the records it lacks soon after the leader
/// serves, though nothing is written any more.
#[test]
fn a_reader_of_a_leader_that_still_loads_is_not_told_that_it_is_at_the_end() {
    let (mut c, _, _) = closed_segments(2);
    let mut whole = Reader::default();
    follow(&mut c, 0, FeedPos::start(G1), &mut whole);
    c.restart(0, restore_tune(crate::testkit::config(1)));
    let client = c.w.connect_test(0, Listener::Client);
    let loads = |w: &World| w.nodes[0].leader_state(G1).is_some() && w.nodes[0].group_status(G1).is_some_and(|st| st.loading);
    assert!(c.run_until(5_000, |w, _| loads(w)), "never seen loading: {}", c.w.describe());
    let from = whole.afters[0];
    let mut data = Vec::new();
    plinth_wire::frame_into(&to_bytes(&ClientFrame::Request { id: 1, request: read_feed(vec![at(from)], 10_000) }), &mut data);
    c.w.queue.push_front((0, Input::Received { conn: ConnId(client - 1), data }));
    assert!(c.w.step() && loads(&c.w), "asked while it loads");
    let mut got = None;
    c.run_until(500, |w, _| {
        got = client_replies(w, client).into_iter().next().map(|(_, r)| r);
        got.is_some()
    });
    assert!(got.as_ref().is_some_and(retry_later), "{got:?}");
    c.wait_serving(0, G1, 5_000);
    let mut rest = Reader::default();
    follow(&mut c, 0, from, &mut rest);
    assert_eq!(rest.afters, whole.afters[1..]);
}

/// A position whose last record is past the applied end, at an index the
/// raft log holds under the same term (a record a new leader will write
/// again once it applies it), waits: it is neither answered nor rewound
/// before that index applied, and then reads on.
#[test]
fn a_position_ahead_of_the_applied_end_waits_until_its_index_applied() {
    let k = key(42);
    let (mut c, _) = lone_with_snapshot(&[k]);
    let mut r = Reader::default();
    let end = follow(&mut c, 0, FeedPos::start(G1), &mut r);
    let feed = c.w.connect_test(0, Listener::Client);
    let writer = c.w.connect_test(0, Listener::Client);
    c.run_until(10, |_, _| false);
    let applied = |w: &World| w.nodes[0].leader_state(G1).map_or(0, |st| st.applied().0);
    let last = |w: &World| w.nodes[0].debug_raft().into_iter().find(|(g, _)| *g == G1).map_or(0, |(_, v)| v.last_index);
    // Step by step until the log holds an entry not applied yet.
    c.w.send_test(writer, &to_bytes(&ClientFrame::Request { id: 1, request: send(k, 4) }));
    let mut proposed = false;
    for _ in 0..100_000 {
        proposed = last(&c.w) > applied(&c.w);
        if proposed || !c.w.step() {
            break;
        }
    }
    assert!(proposed, "nothing proposed: {}", c.w.describe());
    let index = last(&c.w);
    let term = c.w.nodes[0].debug_term(G1, index).expect("the entry in the log");
    let ahead = FeedPos { last: FeedMark { index: LogIndex(index), term }, ..end };
    // Handled next, before the entry's write lands.
    let mut data = Vec::new();
    plinth_wire::frame_into(&to_bytes(&ClientFrame::Request { id: 2, request: read_feed(vec![at(ahead)], 5_000) }), &mut data);
    c.w.queue.push_front((0, Input::Received { conn: ConnId(feed - 1), data }));
    assert!(c.w.step());
    assert!(applied(&c.w) < index, "applied already");
    assert!(client_replies(&mut c.w, feed).is_empty(), "answered before its index applied");
    assert_eq!(c.w.nodes[0].feed_asks(), 1, "the ask waits");
    let (mut got, mut applied_then) = (None, 0);
    let answered = c.run_until(5_000, |w, _| {
        if got.is_none() {
            got = client_replies(w, feed).into_iter().find(|(id, _)| *id == 2).map(|(_, r)| r);
            applied_then = applied(w);
        }
        got.is_some()
    });
    assert!(answered, "never answered: {}", c.w.describe());
    assert!(applied_then >= index, "answered at applied {applied_then}, before {index}");
    let chunk = one_chunk(got.unwrap_or(KvReply::Err(CoreError::NotReady)));
    assert!(!chunk.records.is_empty() || chunk.next != ahead, "woken with news, not by its wait");
    r.take(&chunk);
    // The write applied and sliced.
    c.run_until(1_000, |_, _| false);
    follow(&mut c, 0, chunk.next, &mut r);
    assert_eq!(r.states[&k].value, 4, "the write past the position read");
}

/// A three-voter group's leader with a feed read in flight (a lookup the
/// helper has not answered) loses its leadership to an append of the new
/// leader's term: the read is redirected with the new leader as the hint
/// (`Leader::feed_abandon`). The leader was paused while the other two
/// elected it, and took their votes only after, inside its lease, which
/// ignores them: so the append, not a vote, ended its leadership, and it
/// knew the new leader then.
#[test]
fn a_feed_read_in_flight_when_the_leadership_moves_is_redirected_to_the_new_leader() {
    let (mut w, helpers, l) = crate::testkit::serving_cluster::<Kv>();
    let g = crate::testkit::GROUP;
    let client = w.connect_test(l, Listener::Client);
    // Two segments, each closed by the freeze of the key it holds: which is
    // the first is for the helper to say.
    for k in [key(42), key(7)] {
        let unit = MoveUnit::VShard(k.vshard());
        w.control(helpers[l], &ToEngine::Admin(Admin::Activate { group: g, unit, epoch: 1 }));
        w.run_until(500, |_| false);
        w.send_test(client, &to_bytes(&ClientFrame::Request { id: 9, request: send(k, 1) }));
        w.run_until(500, |_| false);
        w.control(helpers[l], &ToEngine::Admin(Admin::Freeze { group: g, unit, epoch: 2 }));
        w.run_until(500, |_| false);
    }
    assert!(client_replies(&mut w, client).iter().all(|(_, r)| matches!(r, KvReply::Done { .. })));
    w.send_test(client, &to_bytes(&ClientFrame::Request { id: 1, request: read_feed(vec![at(FeedPos::start(g))], 0) }));
    let mut asked = false;
    let looked_up = w.run_until(2_000, |w| {
        asked |= w.take_frames(helpers[l]).iter().any(|f| matches!(plinth_wire::from_bytes::<FromEngine>(f), Ok(FromEngine::NextSegment { group, .. }) if group == g));
        asked
    });
    assert!(looked_up, "no lookup: {}", w.describe());
    assert!(client_replies(&mut w, client).is_empty(), "the lookup is in flight");
    w.frozen = Some(l);
    let new = |w: &World| (0..3).find(|i| *i != l && w.nodes[*i].group_status(g).is_some_and(|st| st.role == Role::Leader));
    assert!(w.run_until(10_000, |w| new(w).is_some()), "no new leader: {}", w.describe());
    let n = new(&w).unwrap_or(l);
    w.thaw();
    let mut got = None;
    let answered = w.run_until(5_000, |w| {
        got = got.take().or_else(|| client_replies(w, client).into_iter().find(|(id, _)| *id == 1).map(|(_, r)| r));
        got.is_some()
    });
    assert!(answered, "never redirected: {}", w.describe());
    let hint = Some(nid(n as u64 + 1));
    assert_eq!(got, Some(KvReply::Feed { chunks: vec![], not_leader: vec![(g, hint)], rewound: vec![] }));
}

/// A three-voter group's leader cut off from the other two, which elect a
/// new leader, still leads its old term until it hears. A reader whose
/// last record is of the new term (past the old leader's log) asks it: it
/// is sent elsewhere with no hint, not rewound to the start.
#[test]
fn a_deposed_leader_that_has_not_heard_sends_a_reader_of_the_new_term_elsewhere() {
    let (mut w, _helpers, l) = crate::testkit::serving_cluster::<Kv>();
    let g = crate::testkit::GROUP;
    let raft = |w: &World, i: usize| w.nodes[i].debug_raft().into_iter().find(|(x, _)| *x == g).map(|(_, v)| v).expect("a member");
    let client = w.connect_test(l, Listener::Client);
    w.run_until(10, |_| false);
    w.cut = Some(l);
    w.frozen = Some(l);
    let new = |w: &World| (0..3).find(|i| *i != l && w.nodes[*i].group_status(g).is_some_and(|st| st.role == Role::Leader));
    assert!(w.run_until(10_000, |w| new(w).is_some()), "no new leader: {}", w.describe());
    let n = new(&w).unwrap_or(l);
    let (old, now) = (raft(&w, l), raft(&w, n));
    assert!(now.term > old.term);
    let pos = FeedPos { group: g, seg: LogIndex(1), offset: 0, last: FeedMark { index: LogIndex(old.last_index + 1), term: now.term } };
    w.send_test(client, &to_bytes(&ClientFrame::Request { id: 1, request: read_feed(vec![at(pos)], 0) }));
    w.thaw();
    let (mut got, mut leads) = (None, false);
    let answered = w.run_until(5_000, |w| {
        got = got.take().or_else(|| client_replies(w, client).into_iter().find(|(id, _)| *id == 1).map(|(_, r)| r));
        if got.is_some() {
            leads = raft(w, l).leader;
        }
        got.is_some()
    });
    assert!(answered, "never answered: {}", w.describe());
    assert!(leads && raft(&w, l).term == old.term, "it led its old term when it answered");
    assert_eq!(got, Some(KvReply::Feed { chunks: vec![], not_leader: vec![(g, None)], rewound: vec![] }));
}

/// A reader at the old group's last segment end is moved on, before it
/// reads anything there, to a segment the old group opened after the
/// restore point S: the old leader names it at the trailer
/// (`NextSegment`). Its last record is at or below S, so its position
/// holds in the restored group, but that segment was never closed, so
/// never uploaded: reading it failed at every ask ("retry later" for
/// good). It goes on at the restored group's start, as from the end of the
/// old group's last segment at or below S.
#[test]
fn a_position_in_a_segment_the_old_group_opened_after_the_restore_point_goes_on_in_the_restored_group() {
    let keys = [key(42)];
    let (mut c, s0) = lone_with_snapshot(&keys);
    // Just after a snapshot S: the next one is a snapshot interval away.
    assert!(matches!(c.ask(0, 10, send(keys[0], 4)), KvReply::Done { .. }));
    let written = c.status(0, G1).applied.0;
    for _ in 0..30 {
        if c.newest_snapshot(G1).is_some_and(|s| s >= written) {
            break;
        }
        c.run_until(100, |_, _| false);
    }
    let s = c.newest_snapshot(G1).filter(|s| *s >= written && *s > s0).expect("a snapshot after the write");
    let mut r = Reader::default();
    let end = follow(&mut c, 0, FeedPos::start(G1), &mut r);
    assert!(end.last.index.0 <= s && end.seg.0 <= s, "{end:?}");
    // A write past S opens a segment on the old group's engine only.
    assert!(matches!(c.ask(0, 11, send(keys[0], 5)), KvReply::Done { .. }));
    let open = |w: &World| w.nodes[0].leader_state(G1).and_then(|st| st.open_segment()).map(|o| o.index.0);
    assert!(c.run_until(1_000, |w, _| open(w).is_some_and(|i| i > s)), "no segment past S: {}", c.w.describe());
    let moved = one_chunk(c.ask(0, 12, read_feed(vec![at(end)], 0)));
    let pos = moved.next;
    assert!(moved.records.is_empty() && pos.seg.0 > s && pos.offset == 0 && pos.last == end.last, "not moved on to the new segment: {moved:?}");
    assert!(!c.s3.contains_key(&format!("warm/{}/{:020}", G1.0, pos.seg.0)), "never closed, never uploaded");
    assert_eq!(c.newest_snapshot(G1), Some(s), "S is still the newest snapshot");
    c.w.frozen = Some(0);
    let start = store_restored_base(&mut c.s3, G1, G3, s);
    assert_eq!(c.step(1, start), Ok(()));
    serve_restored(&mut c, 1, &keys);
    let reply = c.ask(1, 13, read_feed(vec![at(pos)], 0));
    assert!(!retry_later(&reply), "the restored group refuses the position for good: {reply:?}");
    let chunk = one_chunk(reply);
    assert_eq!(chunk.next.group, G3, "it goes on in the restored group: {chunk:?}");
}

fn feed_stats(c: &mut Lone, g: GroupId) -> crate::stats::FeedStats {
    c.w.nodes[0].groups.get_mut(&g).map(|grp| grp.take_stats().feed).unwrap_or_default()
}

fn keeps_tails(c: &Lone) -> bool {
    c.w.nodes[0].leader_state(G1).is_some_and(|st| st.keeps_feed_tails())
}

/// The ask parked on `client` with frame id `id`, once answered.
fn parked_answer(c: &mut Lone, client: u64, id: u64) -> FeedChunk {
    let mut got = None;
    let answered = c.run_until(5_000, |w, _| {
        got = got.take().or_else(|| client_replies(w, client).into_iter().find(|(i, _)| *i == id).map(|(_, r)| r));
        got.is_some()
    });
    assert!(answered, "never answered: {}", c.w.describe());
    one_chunk(got.unwrap_or(KvReply::Err(CoreError::NotReady)))
}

#[test]
fn a_reader_waiting_at_the_end_is_answered_from_ram_and_slices_keep_nothing_without_one() {
    let k = key(42);
    let (mut c, _) = lone_with_snapshot(&[k]);
    for n in 4..8 {
        assert!(matches!(c.ask(0, n, send(k, n)), KvReply::Done { .. }));
    }
    c.run_until(1_000, |_, _| false);
    assert!(!keeps_tails(&c), "no reader: slices keep nothing");
    let mut r = Reader::default();
    let end = follow(&mut c, 0, FeedPos::start(G1), &mut r);
    assert!(keeps_tails(&c), "a reader asked at the end");
    let client = c.w.connect_test(0, Listener::Client);
    let mut pos = end;
    let mut from_ram = 0;
    for n in 0..4u64 {
        feed_stats(&mut c, G1);
        c.w.send_test(client, &to_bytes(&ClientFrame::Request { id: 100 + n, request: read_feed(vec![at(pos)], 5_000) }));
        c.run_until(300, |_, _| false);
        assert!(matches!(c.ask(0, 200 + n, send(k, 10 + n)), KvReply::Done { .. }));
        let chunk = parked_answer(&mut c, client, 100 + n);
        r.take(&chunk);
        pos = follow(&mut c, 0, chunk.next, &mut r);
        let s = feed_stats(&mut c, G1);
        // A slice that closed its segment moves the reader on to the next
        // one first (its trailer is read), where the step that opened it is
        // in RAM too; else the record comes from RAM at once.
        let trailer_reads = if chunk.records.is_empty() {
            assert_eq!(chunk.next.offset, 0, "moved to the next segment: {chunk:?}");
            1
        } else {
            0
        };
        assert_eq!((s.reads, s.attach_reads), (trailer_reads, 0), "answered without reading the step: {s:?}");
        assert!(s.tail_answers >= 1, "{s:?}");
        from_ram += 1 - trailer_reads;
    }
    assert!(from_ram >= 2, "{from_ram} answers at once from RAM");
    assert_eq!(r.states[&k].value, 13);
    // The same records at the same positions as a reader of the segments.
    let mut disk = Reader::default();
    assert_eq!(follow(&mut c, 0, FeedPos::start(G1), &mut disk), pos);
    assert_eq!((disk.afters, disk.states, disk.entries), (r.afters, r.states, r.entries));
    // No reader asks at the end any more: slices stop keeping their records.
    c.run_until(2 * plinth_core::feed::FEED_WAIT_MS_MAX as u64 + 1_000, |_, _| false);
    assert!(!keeps_tails(&c), "the readers left");
}

/// A group of three voters in periodic sync, led by node 1, that wrote key
/// `k` 3 times, then once more after a snapshot closed every segment: the
/// 4th write opened segment S, the only one it is in. A power loss of all
/// three then takes the sync window since the snapshot, so S is gone
/// whole: neither a disk nor S3 holds it, and the history goes on under a
/// new term. Returns the world,
/// the key, the feed's end before S and S's start (as the reader at that
/// end is moved on to it, before the loss), and the record of the 4th
/// write (read before the loss).
fn lost_open_segment() -> (Lone, Key, FeedPos, FeedPos, FeedPos) {
    let mut c = periodic_three(3, restore_tune);
    create_three(&mut c, G1, 0);
    let k = key(42);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    for n in 1..=3 {
        assert!(matches!(c.ask(0, n, send(k, n)), KvReply::Done { .. }), "{}", c.w.describe());
    }
    let written = c.status(0, G1).applied.0;
    let open = |w: &World| w.nodes[0].leader_state(G1).and_then(|st| st.open_segment()).map(|o| o.index);
    let mut closed = false;
    for _ in 0..30 {
        closed = c.newest_snapshot(G1).is_some_and(|s| s >= written) && open(&c.w).is_none();
        if closed {
            break;
        }
        c.run_until(1_000, |_, _| false);
    }
    assert!(closed, "no snapshot closing every segment: {}", c.w.describe());
    let mut r = Reader::default();
    let end = follow(&mut c, 0, FeedPos::start(G1), &mut r);
    // What the disks hold at the start of the lost window.
    let disks: Vec<_> = c.w.disks.iter().map(|d| (d.files.clone(), d.dirs.clone())).collect();
    assert!(matches!(c.ask(0, 4, send(k, 4)), KvReply::Done { .. }), "{}", c.w.describe());
    assert!(c.run_until(1_000, |w, _| open(w).is_some()), "no segment opened: {}", c.w.describe());
    let start = one_chunk(c.ask(0, 5, read_feed(vec![at(end)], 0))).next;
    assert!(start.seg > end.seg && start.offset == 0 && start.last == end.last, "not moved on to the new segment: {start:?}");
    let fourth = one_chunk(c.ask(0, 6, read_feed(vec![at(start)], 0)));
    let record = fourth.records.last_after().expect("the 4th write's record");
    assert_eq!(record.seg, start.seg);
    // The power loss: the window's writes go, the machines boot again.
    for (i, (files, dirs)) in disks.into_iter().enumerate() {
        c.w.disks[i].files = files;
        c.w.disks[i].dirs = dirs;
        let cfg = EngineConfig { voters: Voters::THREE, sync_on_commit: false, boot_id: 2, ..restore_tune(config(i as u64 + 1)) };
        c.restart(i, cfg);
    }
    lead_on(&mut c, G1, 0);
    let path = plinth_state::warm::segment_path(G1, start.seg);
    assert!(c.w.disks.iter().all(|d| !d.files.contains_key(&path)), "S is gone from the disks");
    assert!(!c.s3.contains_key(&format!("warm/{}/{:020}", G1.0, start.seg.0)), "S was never uploaded");
    (c, k, end, start, record)
}

/// A reader at the start of a segment a power loss took whole, its last
/// record before it (so its position holds): the segment cannot be read,
/// locally or from S3, and no segment by that name follows it. It is
/// answered at the end for now, not "retry later" for good, and once the
/// group writes again it reads on to the same state as a reader from the
/// group's start. A position further into that segment whose last record
/// is still before it is answered the same way.
#[test]
fn a_reader_at_a_segment_a_power_loss_took_whole_goes_on_after_it() {
    let (mut c, k, _, start, _) = lost_open_segment();
    // Admin steps, which write no segment, apply the lost segment's index
    // again: before that the position waits for it.
    for epoch in 1..=start.seg.0 {
        if c.status(0, G1).applied >= start.seg {
            break;
        }
        let other = key(1_000 + epoch);
        assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(other.vshard()), epoch: 1 }), Ok(()));
    }
    assert!(c.status(0, G1).applied >= start.seg);
    let open = |w: &World| w.nodes[0].leader_state(G1).and_then(|st| st.open_segment()).map(|o| o.index);
    assert_eq!(open(&c.w), None, "no segment written since");
    let reply = c.ask(0, 10, read_feed(vec![at(start)], 0));
    assert!(!retry_later(&reply), "the lost segment is refused for good: {reply:?}");
    let chunk = one_chunk(reply);
    assert_eq!((chunk.records.len(), chunk.next, chunk.at_end), (0, start, true), "nothing after it yet");
    let inside = FeedPos { offset: 100, ..start };
    let chunk = one_chunk(c.ask(0, 11, read_feed(vec![at(inside)], 0)));
    assert_eq!((chunk.records.len(), chunk.next, chunk.at_end), (0, inside, true), "nothing of it was read");
    assert!(matches!(c.ask(0, 12, send(k, 5)), KvReply::Done { .. }), "{}", c.w.describe());
    assert!(c.run_until(1_000, |w, _| open(w).is_some()), "no segment opened: {}", c.w.describe());
    let mut r = Reader::default();
    let to = follow(&mut c, 0, start, &mut r);
    let mut whole = Reader::default();
    assert_eq!(follow(&mut c, 0, FeedPos::start(G1), &mut whole), to, "the same end");
    assert_eq!(r.states.get(&k), whole.states.get(&k), "the same newest state");
    assert!(r.states.get(&k).is_some_and(|s| s.value == 5), "{:?}", r.states);
}

/// Records of the lost segment were read: the reader's last record is in
/// the lost window, so its position is rewound to its newest checkpoint
/// still held (the feed's end before the segment).
#[test]
fn a_reader_that_read_records_of_a_lost_segment_is_rewound() {
    let (mut c, _, end, _, record) = lost_open_segment();
    let back = c.ask(0, 10, read_feed(vec![FeedFrom { pos: record, checkpoints: vec![end] }], 0));
    assert_eq!(back, KvReply::Feed { chunks: vec![], not_leader: vec![], rewound: vec![FeedRewound { group: G1, to: end }] });
}

/// A segment read fails (EIO) and the helper's listing of the segments
/// from it fails too: whether the segment still exists is unknown, so the
/// reader is answered "retry later" at its position, and reads it once the
/// disk is good.
#[test]
fn a_failed_segment_read_whose_listing_fails_is_answered_retry_later() {
    let (mut c, _) = lone_with_snapshot(&[key(42)]);
    let mut r = Reader::default();
    follow(&mut c, 0, FeedPos::start(G1), &mut r);
    let p0 = first_segment(&mut c);
    c.w.disks[0].bad_under = Some(format!("warm/{}/", G1.0));
    let client = send_on_new(&mut c, 0, 1, read_feed(vec![at(p0)], 0));
    // Run without the helper stand-ins: the lookup of the failed segment waits.
    let h = c.helpers[0];
    let mut request = None;
    let asked = c.w.run_until(5_000, |w| {
        let found = w.take_frames(h).iter().find_map(|f| match plinth_wire::from_bytes::<FromEngine>(f) {
            Ok(FromEngine::NextSegment { request: id, group, after, .. }) if group == G1 && after.0 + 1 == p0.seg.0 => Some(id),
            _ => None,
        });
        request = request.or(found);
        request.is_some()
    });
    assert!(asked, "no lookup from the failed segment: {}", c.w.describe());
    assert!(client_replies(&mut c.w, client).is_empty(), "waits for the lookup");
    c.w.control(h, &ToEngine::NextSegment { request: request.unwrap_or(0), result: Err("listing failed".into()) });
    let mut got = None;
    let answered = c.w.run_until(1_000, |w| {
        got = got.take().or_else(|| client_replies(w, client).into_iter().next().map(|(_, r)| r));
        got.is_some()
    });
    assert!(answered, "not answered: {}", c.w.describe());
    assert!(got.as_ref().is_some_and(retry_later), "{got:?}");
    c.w.disks[0].bad_under = None;
    let again = one_chunk(c.ask(0, 2, read_feed(vec![at(p0)], 0)));
    assert_eq!(again.records.with_after().next().map(|x| x.1), Some(r.afters[0]), "read once the disk is good");
}

/// A restored group serves its old group's segments up to the restore
/// point S. A position there at a segment name the old group never wrote
/// (below S + 1, after its last segment), whose last record is at or
/// below S, fails to read from S3; the helper lists no segment from it
/// below S + 1, so the reader goes on at the start of the restored group.
#[test]
fn a_missing_segment_of_the_old_group_goes_on_in_the_restored_group() {
    let keys = [key(42)];
    let (mut c, s) = lone_with_snapshot(&keys);
    let mut r = Reader::default();
    let end = follow(&mut c, 0, FeedPos::start(G1), &mut r);
    let missing = LogIndex(end.seg.0 + 1);
    let prefix = format!("warm/{}/", G1.0);
    let after_end = c.s3.keys().filter_map(|k| k.strip_prefix(&prefix)?.parse::<u64>().ok()).filter(|x| *x > end.seg.0).count();
    assert!(missing.0 <= s && after_end == 0, "{end:?} S {s}: no segment of G1 after the end's, and room below S");
    c.w.frozen = Some(0);
    let start = store_restored_base(&mut c.s3, G1, G3, s);
    assert_eq!(c.step(1, start), Ok(()));
    serve_restored(&mut c, 1, &keys);
    let pos = FeedPos { seg: missing, offset: 0, ..end };
    let reply = c.ask(1, 13, read_feed(vec![at(pos)], 0));
    assert!(!retry_later(&reply), "refused for good: {reply:?}");
    let chunk = one_chunk(reply);
    assert_eq!(chunk.next, FeedPos { group: G3, seg: LogIndex(0), offset: 0, last: end.last }, "the restored group's start: {chunk:?}");
}

/// Many readers at the end, one step landing for all of them: their
/// answers, from RAM, go out over several turns of the loop, each turn
/// sending at most `FEED_TURN_BYTES` of records past its first answer, and
/// every reader gets the step's records.
#[test]
fn answers_to_many_readers_at_the_end_go_out_over_bounded_turns() {
    use crate::feed::FEED_TURN_BYTES;
    let k = key(42);
    // Slices often, no snapshot to close the segment under the readers.
    let tune = Tune { slice_ms: 200, snapshot_interval_ms: 3_600_000, ..Tune::default() };
    let mut c = Lone::new(1, |cfg| EngineConfig { voters: Voters::ONE, tune: tune.clone(), ..cfg });
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    assert!(matches!(c.ask(0, 1, send(k, 1)), KvReply::Done { .. }));
    c.run_until(1_000, |_, _| false);
    let end = follow(&mut c, 0, FeedPos::start(G1), &mut Reader::default());
    const READERS: u64 = 64;
    let clients: Vec<u64> = (0..READERS).map(|_| c.w.connect_test(0, Listener::Client)).collect();
    for (n, &client) in clients.iter().enumerate() {
        c.w.send_test(client, &to_bytes(&ClientFrame::Request { id: 1 + n as u64, request: read_feed(vec![at(end)], 10_000) }));
    }
    c.run_until(100, |_, _| false);
    assert_eq!(c.w.nodes[0].feed_asks(), READERS as usize, "every reader parked");
    let writer = c.w.connect_test(0, Listener::Client);
    let items: Vec<(u64, Request)> = (0..1024).map(|i| (i + 1, send(k, 100 + i))).collect();
    c.w.send_test(writer, &to_bytes(&ClientFrame::RequestBatch { items }));
    // Step the loop one input at a time: the record bytes each turn sends.
    let mut turns: Vec<(usize, usize)> = Vec::new();
    let mut answered = 0;
    for _ in 0..200_000 {
        if !c.w.step() {
            c.run_until(10, |_, _| false);
        }
        let (mut n, mut bytes) = (0, 0);
        for &client in &clients {
            for (_, r) in client_replies(&mut c.w, client) {
                let chunk = one_chunk(r);
                assert!(!chunk.records.is_empty(), "woken with the step's records");
                n += 1;
                bytes += chunk.records.wire_len();
            }
        }
        if n > 0 {
            turns.push((n, bytes));
            answered += n;
        }
        if answered == READERS as usize {
            break;
        }
    }
    assert_eq!(answered, READERS as usize, "{turns:?}");
    assert!(turns.len() > 1, "in more than one turn: {turns:?}");
    for &(n, bytes) in &turns {
        assert!(bytes <= FEED_TURN_BYTES || n == 1, "a turn sent {n} answers of {bytes} bytes");
    }
}

// ----- stretches written with the feed off ----------------------------------

/// `restore_tune` with the feed switch `feed`, snapshots every
/// `snapshot_ms`, and an outbox RAM cap of one entry a destination, so
/// a slice spills what group 1 sends to group 2 into its segment: bytes
/// that are not the feed's.
fn feed_tune(cfg: EngineConfig, feed: bool, snapshot_ms: u64) -> EngineConfig {
    let cfg = restore_tune(cfg);
    EngineConfig { tune: Tune { feed, snapshot_interval_ms: snapshot_ms, outbox_ram_cap: 1, ..cfg.tune }, ..cfg }
}

/// Restart node 1 with the feed switch `feed` and wait until its leader
/// applied it.
fn restart_feed(c: &mut Lone, feed: bool, snapshot_ms: u64) {
    c.restart(0, feed_tune(crate::testkit::config(1), feed, snapshot_ms));
    c.wait_serving(0, G1, 5_000);
    let applied = c.run_until(5_000, |w, _| w.nodes[0].leader_state(G1).is_some_and(|s| s.group_tune().feed == feed));
    assert!(applied, "the switch never turned {feed}");
}

/// `n` transfers from `k` to `b` (group 2, cut off: they stay in the
/// outbox), from id `id` on, each in a slice of its own.
fn sends(c: &mut Lone, (k, b): (Key, Key), id: u64, n: u64) {
    for i in 0..n {
        assert!(matches!(c.ask(0, id + i, transfer(k, b)), KvReply::Done { .. }), "{}", c.w.describe());
        c.run_until(250, |_, _| false);
    }
}

/// Asks from `pos` (no wait) until one answers records or the end: the
/// last answer, and the leader's feed reads and bytes read for them all.
fn walk_cost(c: &mut Lone, id: u64, mut pos: FeedPos) -> (FeedChunk, u64, u64) {
    feed_stats(c, G1);
    for n in 0..100 {
        let chunk = one_chunk(c.ask(0, id + n, read_feed(vec![at(pos)], 0)));
        if !chunk.records.is_empty() || chunk.at_end {
            let s = feed_stats(c, G1);
            return (chunk, s.reads, s.read_bytes);
        }
        pos = chunk.next;
    }
    panic!("no record and no end from {pos:?}");
}

/// Wait until group 1 has more than `closed` closed segments.
fn wait_closed(c: &mut Lone, closed: usize) {
    for _ in 0..10 {
        if local_segments(c, 0, G1).len() > closed {
            return;
        }
        c.run_until(1_000, |_, _| false);
    }
    panic!("no segment closed: {}", c.w.describe());
}

/// Group 1 on node 1, feed on, sending from key 42 to key 7 of group 2
/// on node 2, cut off; a reader followed group 1 to its end (the
/// position returned).
fn fed_group() -> (Lone, (Key, Key), FeedPos) {
    let mut c = Lone::new(2, |cfg| feed_tune(cfg, true, 2_000));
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
    sends(&mut c, (k, b), 10, 3);
    let end = follow(&mut c, 0, FeedPos::start(G1), &mut Reader::default());
    (c, (k, b), end)
}

/// A closed segment written with the feed off is scanned once per
/// leader: a reader at a position before it reads on to the next record
/// once; the same walk again goes from segment to segment unread and
/// reads only the segment holding that record. Not even once if that is
/// the newest segment: the leader knows that nothing lies between.
#[test]
fn a_closed_stretch_without_feed_records_is_read_once() {
    let (mut c, kb, before) = fed_group();
    restart_feed(&mut c, false, 2_000);
    let closed = local_segments(&c, 0, G1).len();
    sends(&mut c, kb, 100, 40);
    wait_closed(&mut c, closed);
    restart_feed(&mut c, true, 2_000);
    sends(&mut c, kb, 200, 1);
    let (_, unread, _) = walk_cost(&mut c, 900, before);
    assert_eq!(unread, 1, "only the segment with the record");
    let closed = c.run_until(10_000, |w, _| w.nodes[0].leader_state(G1).is_some_and(|s| !s.segment_open()));
    assert!(closed, "never closed: {}", c.w.describe());
    sends(&mut c, kb, 300, 1);
    let (first, reads, bytes) = walk_cost(&mut c, 1_000, before);
    eprintln!("closed stretch, first walk: {reads} reads, {bytes} bytes");
    assert!(!first.records.is_empty(), "the record after the stretch: {first:?}");
    let (again, reads2, bytes2) = walk_cost(&mut c, 2_000, before);
    eprintln!("closed stretch, second walk: {reads2} reads, {bytes2} bytes");
    assert_eq!(again, first, "the same answer");
    assert!(reads2 == 1 && bytes2 < bytes, "the stretch read again: {reads2} reads, {bytes2} bytes (first {reads}, {bytes})");
}

/// The open segment of a new leader of a group with the feed off (its
/// snapshot taken with the switch off, so no feed record landed in its
/// term) is not read for a reader before it: the leader knows that it holds
/// no feed record.
#[test]
fn an_open_stretch_without_feed_records_is_not_read() {
    let (mut c, kb, end) = fed_group();
    restart_feed(&mut c, false, 2_000);
    let closed = local_segments(&c, 0, G1).len();
    sends(&mut c, kb, 100, 5);
    wait_closed(&mut c, closed);
    sends(&mut c, kb, 200, 40);
    restart_feed(&mut c, false, 600_000);
    for n in 0..2 {
        let (chunk, reads, bytes) = walk_cost(&mut c, 1_000 * (n + 1), end);
        assert!(chunk.at_end && chunk.records.is_empty(), "at the end: {chunk:?}");
        assert_eq!((reads, bytes), (0, 0));
        // Written on: the same.
        sends(&mut c, kb, 300 + 100 * n, 5);
    }
}

/// A lone voter whose slices take one state each (`slice_step_bytes` of
/// one byte) and whose timer alone would allow one slice an hour: the
/// first slice is due once anything waits (`slice_bytes`), the next ones
/// only because the last stopped at its budget.
fn step_tune(cfg: EngineConfig) -> EngineConfig {
    let tune = Tune { slice_ms: 3_600_000, slice_bytes: 1, slice_step_bytes: 1, snapshot_interval_ms: 3_600_000, ..Tune::default() };
    EngineConfig { voters: Voters::ONE, tune, ..cfg }
}

/// `step_tune` on one engine whose group 1 serves `k`.
fn step_by_state(k: Key) -> Lone {
    let mut c = Lone::new(1, step_tune);
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    c
}

/// Slices applied and slices that waited for the next wake, summed over
/// the node's groups since the last call.
fn slice_counts(node: &mut crate::Node<Kv>) -> (u64, u64) {
    let mut sum = (0, 0);
    for line in node.take_stats() {
        let Some(at) = line.find(" slices ") else { continue };
        let nums: Vec<u64> = line[at..].split(|ch: char| !ch.is_ascii_digit()).filter(|t| !t.is_empty()).take(2).map(|t| t.parse().expect("a count")).collect();
        sum.0 += nums[0];
        sum.1 += nums[1];
    }
    sum
}

#[test]
fn a_slice_cut_at_its_budget_is_followed_at_once_until_nothing_waits() {
    let k = key(42);
    let mut c = step_by_state(k);
    let changes = burst(&mut c, k, 1);
    c.run_until(1_000, |_, _| false);
    let mut r = Reader::default();
    follow(&mut c, 0, FeedPos::start(G1), &mut r);
    // At one slice per check (`SLICE_CHECK_MS`) about ten states would be
    // out of RAM by now: every one is only if each cut slice was followed
    // at once.
    assert_eq!(r.states[&k].changes, changes, "every change left RAM: {}", c.w.describe());
    let (slices, _) = slice_counts(&mut c.w.nodes[0]);
    assert!(slices >= changes, "one state per slice: {slices} slices for {changes} changes");
}

/// A group that is not behind (`slice_bytes` far away) leaves the ticks
/// between two slices of a pass to its writes.
#[test]
fn the_slices_of_a_pass_go_one_per_tick_while_little_waits() {
    let k = key(42);
    let mut c = Lone::new(1, |cfg| {
        let cfg = step_tune(cfg);
        let tune = Tune { slice_ms: 1_000, slice_bytes: u64::MAX, ..cfg.tune.clone() };
        EngineConfig { tune, ..cfg }
    });
    assert_eq!(c.step(0, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(0, G1, 5_000);
    assert_eq!(c.step(0, Admin::Activate { group: G1, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    let changes = burst(&mut c, k, 1);
    c.run_until(1_100, |_, _| false);
    let _ = slice_counts(&mut c.w.nodes[0]);
    c.run_until(1_000, |_, _| false);
    let (slices, _) = slice_counts(&mut c.w.nodes[0]);
    let ticks = 1_000 / tick_ms(&Tune::default());
    assert!(changes > 4 * ticks, "the pass outlasts the test: {changes} changes");
    assert!((ticks / 2..=ticks + 1).contains(&slices), "{slices} slices in {ticks} ticks");
}

/// All the bytes waiting on a connection become one read, as from a socket.
fn merge_reads(w: &mut World) {
    let mut queue: Vec<(usize, Input)> = Vec::new();
    let mut first: BTreeMap<(usize, ConnId), usize> = BTreeMap::new();
    for (i, input) in std::mem::take(&mut w.queue) {
        if let Input::Received { conn, data } = &input {
            let at = *first.entry((i, *conn)).or_insert(queue.len());
            if let Some((_, Input::Received { data: earlier, .. })) = queue.get_mut(at) {
                earlier.extend_from_slice(data);
                continue;
            }
        }
        queue.push((i, input));
    }
    w.queue = queue.into();
}

/// One node leads two groups that slice at the same time; one read brings
/// the acknowledgements of both groups' slices: the second is applied at
/// the next wake.
#[test]
fn a_second_slice_in_one_input_waits_for_the_next_wake() {
    let mut c = Lone::new(3, |cfg| EngineConfig { voters: Voters::THREE, ..step_tune(cfg) });
    let (a, b) = (key(1), key(2));
    assert!(a.vshard() != b.vshard());
    for e in c.map.iter_mut().filter(|e| e.0 == b.vshard()) {
        e.1 = G2;
    }
    for h in c.helpers.clone() {
        c.w.control(h, &ToEngine::Map { dc: DcId(1), epoch: c.epoch, entries: c.map.clone() });
    }
    for (g, k) in [(G1, a), (G2, b)] {
        members(&mut c, g, &[1, 2, 3]);
        create_three(&mut c, g, 0);
        assert_eq!(c.step(0, Admin::Activate { group: g, unit: MoveUnit::VShard(k.vshard()), epoch: 1 }), Ok(()));
    }
    let _ = slice_counts(&mut c.w.nodes[0]);
    let client = c.w.connect_test(0, Listener::Client);
    for n in 1..=20 {
        let items = vec![(2 * n, send(a, n)), (2 * n + 1, send(b, n))];
        c.w.send_test(client, &to_bytes(&ClientFrame::RequestBatch { items }));
        let mut answered = 0;
        assert!(c.run_until(5_000, |w, _| {
            answered += client_replies(w, client).len();
            answered == 2
        }), "round {n}: {}", c.w.describe());
        // Paused until both groups' slice timers are due: both slice at once.
        c.w.frozen = Some(0);
        c.run_until(150, |_, _| false);
        c.w.thaw();
        c.run_until(10, |w, _| {
            merge_reads(w);
            false
        });
    }
    let (slices, waited) = slice_counts(&mut c.w.nodes[0]);
    assert!(waited > 0, "of {slices} slices");
    for (g, k) in [(G1, a), (G2, b)] {
        let mut r = Reader::default();
        follow(&mut c, 0, FeedPos::start(g), &mut r);
        assert_eq!(r.states[&k].changes, 20, "every change of {g:?} left RAM: {}", c.w.describe());
    }
}

/// A restarted engine replays its log in chunks, whole: were its slices to
/// wait for a wake each, it would fetch the rest of the chunk again for
/// every one of them.
#[test]
fn a_replay_does_not_stop_at_each_slice() {
    let k = key(42);
    let mut c = step_by_state(k);
    let changes = burst(&mut c, k, 1);
    c.run_until(1_000, |_, _| false);
    let (sliced, _) = slice_counts(&mut c.w.nodes[0]);
    c.restart(0, step_tune(config(1)));
    c.wait_serving(0, G1, 30_000);
    c.run_until(1_000, |_, _| false);
    let (replayed, waited) = slice_counts(&mut c.w.nodes[0]);
    assert!(replayed >= sliced && sliced > 100, "{replayed} slices replayed of {sliced}");
    assert_eq!(waited, 0, "of {replayed} replayed slices");
    let mut r = Reader::default();
    follow(&mut c, 0, FeedPos::start(G1), &mut r);
    assert_eq!(r.states[&k].changes, changes, "the replay wrote every change: {}", c.w.describe());
}

/// A parked `ReadFeed` ask whose engine fences itself before the wait ends
/// must be refused with `NotReady`, never answered with a stale `Feed` reply.
#[test]
fn a_fenced_lone_voter_refuses_parked_feed_asks() {
    let (mut c, _) = lone_with_snapshot(&[key(42)]);
    let mut r = Reader::default();
    let end = follow(&mut c, 0, FeedPos::start(G1), &mut r);
    c.w.control(c.helpers[0], &ToEngine::KeepAlive { silence_ms: 500 });
    c.run_until(100, |_, _| false);
    let client = send_on_new(&mut c, 0, 1, read_feed(vec![at(end)], 2_000));
    c.w.run_until(50, |_| false);
    assert_eq!(c.w.nodes[0].debug_feed_asks(), 1, "ask should be parked");
    assert!(client_replies(&mut c.w, client).is_empty(), "answered before fence");
    let got = answers_within(&mut c, 2_500, &[client]);
    assert!(c.w.nodes[0].fenced, "engine must fence");
    assert_eq!(got, vec![KvReply::Err(CoreError::NotReady)], "parked ReadFeed answered while fenced: {got:?}");
}

/// Seed 815005150: a `REC_FEED` frame whose tag byte is zeroed/flipped while
/// cut by a read window must NOT be skipped as an unverified non-feed frame;
/// it must be read whole, fail CRC, trigger `damaged`, and after healing
/// deliver every record.
#[test]
fn a_cut_feed_frame_with_corrupted_tag_triggers_heal_instead_of_dropping_records() {
    let (mut c, _, _) = burst_step(3);
    let mut whole = Reader::default();
    let end = follow_in(&mut c, 0, FeedPos::start(G1), &mut whole, 16 << 10);
    let seg = whole.afters[0].seg;
    let path = plinth_state::warm::segment_path(G1, seg);
    let good = c.w.disks[0].files[&path].clone();
    let starts = frame_starts(&good);
    let feed_frame = starts
        .iter()
        .copied()
        .find(|&at| {
            let len = u32::from_le_bytes(good[at..at + 4].try_into().unwrap()) as usize;
            at >= 512 && len >= 64 && good.get(at + 8) == Some(&plinth_state::feed::REC_FEED)
        })
        .expect("feed frame past offset 512");
    // Corrupt the tag byte to 0x00 while leaving the frame length intact.
    c.w.disks[0].files.get_mut(&path).expect("the segment")[feed_frame + 8] = 0;
    let helper = c.helpers[0];
    c.w.control(helper, &ToEngine::FileChanged { path: path.clone() });
    c.damaged.clear();
    // Window cuts right inside the corrupted `REC_FEED` frame.
    let cut_window = (feed_frame + 32) as u32;
    let (mut r, mut pos, mut hurt) = (Reader::default(), FeedPos { group: G1, seg, offset: 0, last: FeedMark::default() }, false);
    for i in 0..5_000 {
        match c.ask(0, 20_000 + i, read_feed_in(vec![at(pos)], 0, cut_window)) {
            KvReply::Feed { chunks, .. } => {
                r.take(&chunks[0]);
                if chunks[0].at_end && chunks[0].records.is_empty() {
                    break;
                }
                pos = chunks[0].next;
            }
            KvReply::Err(CoreError::RetryLater { .. }) if !hurt => {
                hurt = true;
                assert_eq!(c.damaged, vec![path.clone()], "corrupted cut feed frame must be reported damaged");
                c.w.disks[0].files.insert(path.clone(), good.clone());
                c.w.control(helper, &ToEngine::FileChanged { path: path.clone() });
            }
            other => panic!("unexpected reply: {other:?}"),
        }
    }
    assert!(hurt, "must detect corrupted cut feed frame instead of skipping it");
    assert_eq!((pos, &r.afters, &r.states), (end, &whole.afters, &whole.states));
}

/// When a scan hits `Stop::Damaged` after already reading one or more valid
/// prefix feed records, `feed_read_done` must still report the damaged
/// segment immediately so healing starts without waiting for a second ask.
#[test]
fn a_damaged_frame_after_prefix_records_reports_damage_immediately() {
    let keys = [key(42), key(7)];
    let (mut c, _) = lone_with_snapshot(&keys);
    for n in 4..20 {
        assert!(matches!(c.ask(0, n, send(keys[(n % 2) as usize], n)), KvReply::Done { .. }));
    }
    c.run_until(1_000, |_, _| false);
    let mut whole = Reader::default();
    let _end = follow(&mut c, 0, FeedPos::start(G1), &mut whole);
    let seg = whole.afters[0].seg;
    let path = plinth_state::warm::segment_path(G1, seg);
    let good = c.w.disks[0].files[&path].clone();
    let feed_frames: Vec<usize> = frame_starts(&good)
        .into_iter()
        .filter(|&at| good.get(at + 8) == Some(&plinth_state::feed::REC_FEED))
        .collect();
    assert!(feed_frames.len() >= 2, "need at least 2 feed frames: {}", feed_frames.len());
    let second = feed_frames[1];
    c.w.disks[0].files.get_mut(&path).expect("the segment")[second + 12] ^= 1;
    let helper = c.helpers[0];
    c.w.control(helper, &ToEngine::FileChanged { path: path.clone() });
    c.damaged.clear();
    let start = FeedPos { group: G1, seg, offset: 0, last: FeedMark::default() };
    let chunk = one_chunk(c.ask(0, 30_000, read_feed_in(vec![at(start)], 0, 1 << 20)));
    assert!(!chunk.records.is_empty(), "prefix record returned before damage");
    assert_eq!(c.damaged, vec![path], "damage must be reported immediately on the ask that sees Stop::Damaged");
}
