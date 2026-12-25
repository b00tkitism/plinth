//! `FeedInfo` against a lone voter's group: what a feed relay needs to
//! serve its feed from S3 (`plinth_core::feed::FeedInfo`).

use super::*;
use plinth_core::request::CoreRequest;

#[test]
fn a_leader_tells_its_history_applied_end_and_stored_segments() {
    let (mut c, _) = lone_with_snapshot(&[key(42)]);
    let reply = c.ask(0, 1, Request::Core(CoreRequest::FeedInfo { groups: vec![G1, GroupId(9)] }));
    let KvReply::FeedInfo { infos, not_leader } = reply else { panic!("{reply:?}") };
    assert_eq!(not_leader, vec![(GroupId(9), None)], "a group not here");
    let [info] = &infos[..] else { panic!("{infos:?}") };
    assert_eq!((info.group, info.terms[0].0, info.restored.as_slice()), (G1, LogIndex(1), &[][..]), "the first entry, the leader's empty one: {info:?}");
    assert!(info.term >= 1 && info.terms.last().map(|t| t.1) == Some(info.term), "{info:?}");
    assert!(info.stored > LogIndex(0) && info.stored <= info.applied, "the verified snapshot is stored: {info:?}");
}

/// Across many led groups with long `FeedHistory::terms`, a `FeedInfo` reply
/// frame must stay within `CLIENT_FRAME_MAX`, omitting overflow led groups
/// from both `infos` and `not_leader` (so the relay re-asks without resetting
/// healthy groups), while still reporting genuinely non-led groups in
/// `not_leader`; and even a single group with > `FEED_INFO_ENTRIES_MAX` terms
/// must stay decodable within `CLIENT_FRAME_MAX`.
#[test]
fn feed_info_reply_never_exceeds_client_frame_max() {
    use plinth_core::limits::CLIENT_FRAME_MAX;
    use plinth_wire::from_bytes;

    const GROUPS: u64 = 10;
    let alone = |cfg| EngineConfig { voters: Voters::ONE, ..cfg };
    let mut c = many_written(GROUPS, alone);
    for g in 1..=GROUPS {
        let group = GroupId(g);
        let leader = c.w.nodes[0].groups.get_mut(&group).and_then(|g| g.leader_mut()).expect("a leader");
        let terms: Vec<(LogIndex, u64)> = (1..=60_000).map(|i| (LogIndex(i), i)).collect();
        leader.state_mut().sh.feed_history = plinth_state::feed::FeedHistory::from_parts(terms, Vec::new()).expect("valid terms");
    }

    let ask_raw = |c: &mut Lone, id: u64, groups: Vec<GroupId>| -> (usize, plinth_wire::FeedInfoAnswer) {
        let client = c.w.connect_test(0, Listener::Client);
        c.w.send_test(client, &to_bytes(&ClientFrame::Request { id, request: Request::Core(CoreRequest::FeedInfo { groups }) }));
        let mut frame = None;
        assert!(c.run_until(5_000, |w, _| {
            frame = w.take_frames(client).into_iter().next().or(frame.take());
            frame.is_some()
        }), "no FeedInfo reply");
        let frame = frame.expect("frame");
        let len = frame.len();
        let ClientFrame::Reply { id: got_id, reply: KvReply::FeedInfo { infos, not_leader } } = from_bytes::<ClientFrame>(&frame).expect("decodable FeedInfo frame") else {
            panic!("unexpected reply frame");
        };
        assert_eq!(got_id, id);
        (len, (infos, not_leader))
    };

    let all: Vec<GroupId> = (1..=GROUPS).map(GroupId).collect();
    let mut with_missing = all.clone();
    with_missing.push(GroupId(99));
    let (len1, (infos1, rest1)) = ask_raw(&mut c, 1, with_missing);
    assert!(len1 <= CLIENT_FRAME_MAX, "FeedInfo frame {len1} exceeds CLIENT_FRAME_MAX ({CLIENT_FRAME_MAX})");
    assert!(!infos1.is_empty() && infos1.len() < GROUPS as usize, "expected partial batch: infos={}, rest={}", infos1.len(), rest1.len());
    assert_eq!(rest1, vec![(GroupId(99), None)], "healthy led overflow groups must be omitted from not_leader, leaving only truly non-led groups: {rest1:?}");

    let got: std::collections::BTreeSet<GroupId> = infos1.iter().map(|i| i.group).collect();
    let remaining: Vec<GroupId> = all.into_iter().filter(|g| !got.contains(g)).collect();
    let (len2, (infos2, rest2)) = ask_raw(&mut c, 2, remaining);
    assert!(len2 <= CLIENT_FRAME_MAX, "second FeedInfo frame {len2} exceeds CLIENT_FRAME_MAX ({CLIENT_FRAME_MAX})");
    assert!(rest2.is_empty(), "remaining groups must fit in round 2: {rest2:?}");
    assert_eq!(infos1.len() + infos2.len(), GROUPS as usize);

    // Even a single group with > FEED_INFO_ENTRIES_MAX terms must fit within
    // CLIENT_FRAME_MAX and decode cleanly, preserving the newest terms.
    let leader = c.w.nodes[0].groups.get_mut(&GroupId(1)).and_then(|g| g.leader_mut()).expect("a leader");
    let huge: Vec<(LogIndex, u64)> = (1..=600_000).map(|i| (LogIndex(i), i)).collect();
    leader.state_mut().sh.feed_history = plinth_state::feed::FeedHistory::from_parts(huge, Vec::new()).expect("valid huge terms");
    let (len3, (infos3, rest3)) = ask_raw(&mut c, 3, vec![GroupId(1)]);
    assert!(len3 <= CLIENT_FRAME_MAX, "single-group FeedInfo frame {len3} exceeds CLIENT_FRAME_MAX");
    assert!(rest3.is_empty());
    assert_eq!(infos3.len(), 1);
    assert_eq!(infos3[0].terms.last(), Some(&(LogIndex(600_000), 600_000)));
}
