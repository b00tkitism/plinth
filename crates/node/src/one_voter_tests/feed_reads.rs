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
    Request::Core(CoreRequest::ReadFeed { from, wait_ms, max_bytes: 1 << 20 })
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
}

impl Reader {
    fn take(&mut self, chunk: &FeedChunk) {
        for r in &chunk.records {
            for item in &r.items {
                let attached: Vec<&[u8]> = item.attached.iter().map(Vec::as_slice).collect();
                let s = KvState::from_entry(&item.bytes, &attached).expect("a kv feed entry");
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
fn follow(c: &mut Lone, i: usize, mut pos: FeedPos, r: &mut Reader) -> FeedPos {
    for n in 0..500 {
        let chunk = one_chunk(c.ask(i, 1_000 + n, read_feed(vec![at(pos)], 0)));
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
