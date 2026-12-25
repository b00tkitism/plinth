//! The core client requests (`plinth_core::request`), inside an engine's
//! request encoding: the tag, then the fields in declaration order.

use super::{put_slice, put_tag, DecodeError, Reader, Wire};
use plinth_core::feed::{FeedMark, FEED_WAIT_MS_MAX};
use plinth_core::limits::SUBSCRIBE_GROUPS_MAX;
use plinth_core::request::{CoreRequest, CoreRequestRef};
use plinth_core::GroupId;

/// Encode a core request with its tag, inside an engine's request encoding.
#[inline]
pub fn put_core_request(out: &mut Vec<u8>, req: CoreRequestRef<'_>) {
    match req {
        CoreRequestRef::ReadLog { group, after, max_bytes } => {
            put_tag(out, CoreRequest::READ_LOG);
            group.encode(out);
            after.encode(out);
            max_bytes.encode(out);
        }
        CoreRequestRef::Subscribe { groups, replace } => {
            put_tag(out, CoreRequest::SUBSCRIBE);
            put_slice(out, groups);
            replace.encode(out);
        }
        CoreRequestRef::Unsubscribe { groups } => {
            put_tag(out, CoreRequest::UNSUBSCRIBE);
            put_slice(out, groups);
        }
        CoreRequestRef::ReadFeed { from, wait_ms, max_bytes } => {
            put_tag(out, CoreRequest::READ_FEED);
            put_slice(out, from);
            wait_ms.encode(out);
            max_bytes.encode(out);
        }
        CoreRequestRef::FeedInfo { groups } => {
            put_tag(out, CoreRequest::FEED_INFO);
            put_slice(out, groups);
        }
        CoreRequestRef::Hello { wire } => {
            put_tag(out, CoreRequest::HELLO);
            wire.encode(out);
        }
        CoreRequestRef::SubscribeLed => put_tag(out, CoreRequest::SUBSCRIBE_LED),
    }
}

/// Decode the payload of the core request whose tag (already read) is
/// `tag`; `None` if the tag is not the core's.
#[inline]
pub fn get_core_request(tag: u8, r: &mut Reader<'_>) -> Option<Result<CoreRequest, DecodeError>> {
    let req = match tag {
        CoreRequest::READ_LOG => read_log(r),
        CoreRequest::SUBSCRIBE => subscribe(r),
        CoreRequest::UNSUBSCRIBE => r.vec("Request.groups", SUBSCRIBE_GROUPS_MAX).map(|groups| CoreRequest::Unsubscribe { groups }),
        CoreRequest::READ_FEED => read_feed(r),
        CoreRequest::FEED_INFO => r.vec("Request.groups", SUBSCRIBE_GROUPS_MAX).map(|groups| CoreRequest::FeedInfo { groups }),
        CoreRequest::HELLO => r.u32().map(|wire| CoreRequest::Hello { wire }),
        CoreRequest::SUBSCRIBE_LED => Ok(CoreRequest::SubscribeLed),
        _ => return None,
    };
    Some(req)
}

fn read_log(r: &mut Reader<'_>) -> Result<CoreRequest, DecodeError> {
    Ok(CoreRequest::ReadLog { group: GroupId::decode(r)?, after: FeedMark::decode(r)?, max_bytes: r.u32()? })
}

fn read_feed(r: &mut Reader<'_>) -> Result<CoreRequest, DecodeError> {
    let from = r.vec("Request.from", SUBSCRIBE_GROUPS_MAX)?;
    let wait_ms = r.u32()?;
    if wait_ms > FEED_WAIT_MS_MAX {
        return Err(DecodeError::Invalid("ReadFeed.wait_ms"));
    }
    Ok(CoreRequest::ReadFeed { from, wait_ms, max_bytes: r.u32()? })
}

fn subscribe(r: &mut Reader<'_>) -> Result<CoreRequest, DecodeError> {
    Ok(CoreRequest::Subscribe { groups: r.vec("Request.groups", SUBSCRIBE_GROUPS_MAX)?, replace: r.bool()? })
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::feed::{FeedFrom, FeedPos};
    use plinth_core::LogIndex;

    fn every_core_request() -> Vec<CoreRequest> {
        vec![
            CoreRequest::ReadLog { group: GroupId(3), after: FeedMark { index: LogIndex(9), term: 2 }, max_bytes: 700 },
            CoreRequest::Subscribe { groups: vec![GroupId(1), GroupId(2)], replace: true },
            CoreRequest::Unsubscribe { groups: vec![GroupId(4)] },
            CoreRequest::ReadFeed { from: vec![feed_from()], wait_ms: FEED_WAIT_MS_MAX, max_bytes: 9 },
            CoreRequest::FeedInfo { groups: vec![GroupId(5), GroupId(6)] },
            CoreRequest::Hello { wire: 7 },
            CoreRequest::SubscribeLed,
        ]
    }

    fn as_ref(req: &CoreRequest) -> CoreRequestRef<'_> {
        match req {
            CoreRequest::ReadLog { group, after, max_bytes } => CoreRequestRef::ReadLog { group: *group, after: *after, max_bytes: *max_bytes },
            CoreRequest::Subscribe { groups, replace } => CoreRequestRef::Subscribe { groups, replace: *replace },
            CoreRequest::Unsubscribe { groups } => CoreRequestRef::Unsubscribe { groups },
            CoreRequest::ReadFeed { from, wait_ms, max_bytes } => CoreRequestRef::ReadFeed { from, wait_ms: *wait_ms, max_bytes: *max_bytes },
            CoreRequest::FeedInfo { groups } => CoreRequestRef::FeedInfo { groups },
            CoreRequest::Hello { wire } => CoreRequestRef::Hello { wire: *wire },
            CoreRequest::SubscribeLed => CoreRequestRef::SubscribeLed,
        }
    }

    fn feed_from() -> FeedFrom {
        let pos = FeedPos { group: GroupId(3), seg: LogIndex(5), offset: 77, last: FeedMark { index: LogIndex(6), term: 2 } };
        FeedFrom { pos, checkpoints: vec![FeedPos::start(GroupId(3)), pos] }
    }

    #[test]
    fn a_feed_wait_over_the_cap_is_refused() {
        let from = [feed_from()];
        let mut out = Vec::new();
        put_core_request(&mut out, CoreRequestRef::ReadFeed { from: &from, wait_ms: FEED_WAIT_MS_MAX + 1, max_bytes: 1 });
        let got = get_core_request(out[0], &mut Reader::new(&out[1..]));
        assert_eq!(got, Some(Err(DecodeError::Invalid("ReadFeed.wait_ms"))));
    }

    #[test]
    fn core_requests_round_trip_after_their_tag() {
        for req in every_core_request() {
            let mut out = Vec::new();
            put_core_request(&mut out, as_ref(&req));
            let mut r = Reader::new(&out[1..]);
            assert_eq!(get_core_request(out[0], &mut r), Some(Ok(req)));
            assert_eq!(r.remaining(), 0);
        }
    }

    #[test]
    fn other_tags_are_left_to_the_engine() {
        for tag in (0..=u8::MAX).filter(|t| ![CoreRequest::READ_LOG, CoreRequest::SUBSCRIBE, CoreRequest::UNSUBSCRIBE, CoreRequest::READ_FEED, CoreRequest::FEED_INFO, CoreRequest::HELLO, CoreRequest::SUBSCRIBE_LED].contains(t)) {
            assert_eq!(get_core_request(tag, &mut Reader::new(&[])), None);
        }
    }

    #[test]
    fn too_many_groups_are_refused() {
        let groups = vec![GroupId(1); SUBSCRIBE_GROUPS_MAX + 1];
        let mut out = Vec::new();
        put_core_request(&mut out, CoreRequestRef::Unsubscribe { groups: &groups });
        let got = get_core_request(out[0], &mut Reader::new(&out[1..]));
        assert_eq!(got, Some(Err(DecodeError::TooLong { what: "Request.groups" })));
    }
}
