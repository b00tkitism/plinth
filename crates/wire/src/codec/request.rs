//! The core client requests (`plinth_core::request`), inside an engine's
//! request encoding: the tag, then the fields in declaration order.

use super::{put_slice, put_tag, DecodeError, Reader, Wire};
use plinth_core::limits::SUBSCRIBE_GROUPS_MAX;
use plinth_core::request::{CoreRequest, CoreRequestRef};
use plinth_core::{GroupId, LogIndex};

/// Encode a core request with its tag, inside an engine's request encoding.
#[inline]
pub fn put_core_request(out: &mut Vec<u8>, req: CoreRequestRef<'_>) {
    match req {
        CoreRequestRef::ReadLog { group, from, max_bytes } => {
            put_tag(out, CoreRequest::READ_LOG);
            group.encode(out);
            from.encode(out);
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
        _ => return None,
    };
    Some(req)
}

fn read_log(r: &mut Reader<'_>) -> Result<CoreRequest, DecodeError> {
    Ok(CoreRequest::ReadLog { group: GroupId::decode(r)?, from: LogIndex::decode(r)?, max_bytes: r.u32()? })
}

fn subscribe(r: &mut Reader<'_>) -> Result<CoreRequest, DecodeError> {
    Ok(CoreRequest::Subscribe { groups: r.vec("Request.groups", SUBSCRIBE_GROUPS_MAX)?, replace: r.bool()? })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn every_core_request() -> Vec<CoreRequest> {
        vec![
            CoreRequest::ReadLog { group: GroupId(3), from: LogIndex(9), max_bytes: 700 },
            CoreRequest::Subscribe { groups: vec![GroupId(1), GroupId(2)], replace: true },
            CoreRequest::Unsubscribe { groups: vec![GroupId(4)] },
        ]
    }

    fn as_ref(req: &CoreRequest) -> CoreRequestRef<'_> {
        match req {
            CoreRequest::ReadLog { group, from, max_bytes } => CoreRequestRef::ReadLog { group: *group, from: *from, max_bytes: *max_bytes },
            CoreRequest::Subscribe { groups, replace } => CoreRequestRef::Subscribe { groups, replace: *replace },
            CoreRequest::Unsubscribe { groups } => CoreRequestRef::Unsubscribe { groups },
        }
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
        for tag in (0..=u8::MAX).filter(|t| ![CoreRequest::READ_LOG, CoreRequest::SUBSCRIBE, CoreRequest::UNSUBSCRIBE].contains(t)) {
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
