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
