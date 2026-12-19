//! Frames written straight into send buffers and read straight out of
//! received bytes, so no frame costs an allocation of its own.
//!
//! The bytes are exactly those of `frame_into(&to_bytes(v), out)` (tests
//! check it); only the intermediate buffers are gone.

use plinth_core::peer::PeerMsg;
use plinth_core::GroupId;
use plinth_wire::{encode_into, Reader, Wire, VERSION};
use prost::Message as _;
use raft::eraftpb::Message as RaftMessage;

/// Bytes of the frame length prefix.
const LEN_BYTES: usize = 4;
/// The wire tag of `PeerMsg::Raft` (a test checks it against the codec).
const RAFT_TAG: u8 = 1;
/// Bytes of a raft frame before the message: frame length, version, tag,
/// group id (u64) and message length.
const RAFT_HEAD: usize = LEN_BYTES + 1 + 1 + 8 + LEN_BYTES;

/// Write `len` as the u32 at `at` (lengths are bounded by the frame limits,
/// far below 4 GiB; a saturated value makes the reader reject the frame).
fn patch_len(out: &mut [u8], at: usize, len: usize) {
    let v = u32::try_from(len).unwrap_or(u32::MAX).to_le_bytes();
    if let Some(slot) = out.get_mut(at..at + LEN_BYTES) {
        slot.copy_from_slice(&v);
    }
}

/// Append `value` as one frame (length, version byte, encoding). Returns
/// the payload length.
pub(crate) fn frame_value<T: Wire>(value: &T, out: &mut Vec<u8>) -> usize {
    let start = out.len();
    out.extend_from_slice(&[0; LEN_BYTES]);
    encode_into(value, out);
    let len = out.len() - start - LEN_BYTES;
    patch_len(out, start, len);
    len
}

/// Bytes of the frame of a Raft message whose encoding is `msg_len` bytes
/// (`m.encoded_len()`, worked out once by the sender).
pub(crate) fn raft_frame_len(msg_len: usize) -> usize {
    RAFT_HEAD + msg_len
}

/// Append `PeerMsg::Raft { group, msg: m encoded }` as one frame, encoding
/// `m` in place. `msg_len` is `m.encoded_len()`: the caller sizes its
/// buffer by it, and it is not worked out again here.
pub(crate) fn frame_raft(group: GroupId, m: &RaftMessage, msg_len: usize, out: &mut Vec<u8>) {
    let start = out.len();
    // One growth for the whole frame (none when the caller made room).
    out.reserve(raft_frame_len(msg_len));
    out.extend_from_slice(&[0; LEN_BYTES]);
    out.push(VERSION);
    // `msg` is the variant's last field, a u32 length then the bytes: the
    // empty one ends with that length, patched once `m` is written.
    // No stream items in a Raft frame: any item type encodes it alike.
    PeerMsg::<()>::Raft { group, msg: Vec::new() }.encode(out);
    let msg_len_at = out.len() - LEN_BYTES;
    let before = out.len();
    // `encode_raw`: prost's `encode` would work out the length again to
    // check room, which a `Vec` always has.
    m.encode_raw(out);
    let written = out.len() - before;
    debug_assert_eq!(written, msg_len, "msg_len is m.encoded_len()");
    patch_len(out, msg_len_at, written);
    let len = out.len() - start - LEN_BYTES;
    patch_len(out, start, len);
}

/// A `PeerMsg::Raft` payload's group and message bytes, read in place
/// (the generic decode copies the message out first). `None` if the payload
/// is anything else, or malformed: the generic decode handles or refuses it.
pub(crate) fn raft_in_place(payload: &[u8]) -> Option<(GroupId, &[u8])> {
    let mut r = Reader::new(payload);
    if r.u8().ok()? != VERSION || r.u8().ok()? != RAFT_TAG {
        return None;
    }
    let group = GroupId::decode(&mut r).ok()?;
    let msg = r.byte_slice("PeerMsg.msg", usize::MAX).ok()?;
    r.finish().ok()?;
    Some((group, msg))
}

/// Move bytes from the front of `data` into `partial`, the start of one
/// unfinished frame, until it holds that whole frame or `data` is used up.
/// Returns how many bytes of `data` were taken, or `Err` if the frame is
/// over `max` (the rule of [`split_frames`]). Only the rest of that one
/// frame is copied; the frames after it are read from `data` in place.
pub(crate) fn finish_partial(partial: &mut Vec<u8>, data: &[u8], max: usize) -> Result<usize, TooLarge> {
    let head = LEN_BYTES.saturating_sub(partial.len()).min(data.len());
    partial.extend_from_slice(&data[..head]);
    let Some(len) = partial.get(..LEN_BYTES) else { return Ok(head) };
    let len = u32::from_le_bytes([len[0], len[1], len[2], len[3]]) as usize;
    if len > max {
        return Err(TooLarge { len, max });
    }
    let body = (LEN_BYTES + len).saturating_sub(partial.len()).min(data.len() - head);
    partial.extend_from_slice(&data[head..head + body]);
    Ok(head + body)
}

/// Why a byte stream cannot be split into frames.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct TooLarge {
    /// Announced payload length.
    pub len: usize,
    /// Limit.
    pub max: usize,
}

/// Hand each complete frame payload in `bytes` to `f`, in order, until
/// `f` returns false or a frame is incomplete. Returns how many bytes were
/// consumed, or `Err` at a frame over `max` (the stream is broken; the
/// same rule as `FrameReader`).
pub(crate) fn split_frames(bytes: &[u8], max: usize, mut f: impl FnMut(&[u8]) -> bool) -> Result<usize, TooLarge> {
    let mut pos = 0;
    while let Some(head) = bytes.get(pos..pos + LEN_BYTES) {
        let len = u32::from_le_bytes([head[0], head[1], head[2], head[3]]) as usize;
        if len > max {
            return Err(TooLarge { len, max });
        }
        let Some(payload) = bytes.get(pos + LEN_BYTES..pos + LEN_BYTES + len) else { break };
        pos += LEN_BYTES + len;
        if !f(payload) {
            break;
        }
    }
    Ok(pos)
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::engine::CoreError;
    use plinth_core::NodeId;
    use plinth_kvtest::{KvItem, KvReply, KvRequest};
    use plinth_wire::{frame_into, to_bytes, FrameReader};
    /// The test engine's peer frames.
    type PeerMsg = plinth_core::peer::PeerMsg<KvItem>;
    /// The test engine's client frames.
    type ClientFrame = plinth_wire::ClientFrame<KvRequest, KvReply, ()>;
    use raft::eraftpb::{Entry, MessageType};

    fn framed<T: Wire>(v: &T) -> Vec<u8> {
        let mut out = Vec::new();
        frame_into(&to_bytes(v), &mut out);
        out
    }

    #[test]
    fn frame_value_matches_the_codec() {
        let mut out = b"xy".to_vec();
        let msg = PeerMsg::Hello { node: NodeId(7), addr: String::new() };
        let len = frame_value(&msg, &mut out);
        assert_eq!(&out[2..], &framed(&msg)[..]);
        assert_eq!(len, to_bytes(&msg).len());
        let reply = ClientFrame::Reply { id: 3, reply: KvReply::Err(CoreError::NotReady) };
        let mut out = Vec::new();
        frame_value(&reply, &mut out);
        assert_eq!(out, framed(&reply));
    }

    fn raft_msg() -> RaftMessage {
        let e = Entry { index: 5, term: 2, data: vec![9; 300].into(), ..Default::default() };
        RaftMessage { msg_type: MessageType::MsgAppend as i32, to: 2, from: 1, term: 2, entries: vec![e], ..Default::default() }
    }

    #[test]
    fn frame_raft_matches_the_codec_and_reads_back_in_place() {
        let m = raft_msg();
        let mut out = vec![1];
        frame_raft(GroupId(4), &m, m.encoded_len(), &mut out);
        let want = framed(&PeerMsg::Raft { group: GroupId(4), msg: m.encode_to_vec() });
        assert_eq!(&out[1..], &want[..]);
        let (group, bytes) = raft_in_place(&out[1 + LEN_BYTES..]).expect("raft frame");
        assert_eq!(group, GroupId(4));
        assert_eq!(RaftMessage::decode(bytes).expect("decodes"), m);
    }

    #[test]
    fn frame_raft_grows_its_buffer_once() {
        let m = raft_msg();
        let mut out = Vec::new();
        frame_raft(GroupId(4), &m, m.encoded_len(), &mut out);
        assert_eq!(out.len(), RAFT_HEAD + m.encoded_len());
        assert_eq!(out.capacity(), out.len());
    }

    /// The frames of `bytes` as the node reads them when they arrive cut
    /// at `cut`: the first piece split in place, its unfinished end kept,
    /// then finished from the second piece and the rest split in place.
    fn frames_cut_at(bytes: &[u8], cut: usize, max: usize) -> Result<(Vec<Vec<u8>>, Vec<u8>), TooLarge> {
        let mut got = Vec::new();
        let (first, second) = bytes.split_at(cut);
        let used = split_frames(first, max, |p| {
            got.push(p.to_vec());
            true
        })?;
        let mut partial = first[used..].to_vec();
        let mut rest = second;
        if !partial.is_empty() {
            let taken = finish_partial(&mut partial, rest, max)?;
            rest = &rest[taken..];
            let done = split_frames(&partial, max, |p| {
                got.push(p.to_vec());
                true
            })?;
            assert!(done == 0 || done == partial.len(), "at most the one frame");
            partial.drain(..done);
            assert!(partial.is_empty() || rest.is_empty(), "unfinished only when the input ran out");
        }
        let used = split_frames(rest, max, |p| {
            got.push(p.to_vec());
            true
        })?;
        partial.extend_from_slice(&rest[used..]);
        Ok((got, partial))
    }

    #[test]
    fn finish_partial_gives_the_frames_of_the_whole_stream_at_every_cut() {
        let mut bytes = Vec::new();
        frame_into(b"hello", &mut bytes);
        frame_into(b"", &mut bytes);
        frame_into(b"world!", &mut bytes);
        let end = bytes.len();
        frame_into(b"tail", &mut bytes);
        // The stream ends inside the last frame: its start stays partial.
        let stream = &bytes[..bytes.len() - 1];
        let want = vec![b"hello".to_vec(), Vec::new(), b"world!".to_vec()];
        for cut in 0..=stream.len() {
            let (got, partial) = frames_cut_at(stream, cut, 100).expect("frames");
            assert_eq!(got, want, "cut at {cut}");
            assert_eq!(partial, &stream[end..], "cut at {cut}");
        }
    }

    #[test]
    fn finish_partial_refuses_a_frame_over_the_limit() {
        let mut bytes = Vec::new();
        frame_into(&[0; 11], &mut bytes);
        // The length arrives in two pieces: refused once it is whole.
        let mut partial = bytes[..2].to_vec();
        assert_eq!(finish_partial(&mut partial, &bytes[2..], 10), Err(TooLarge { len: 11, max: 10 }));
        // Still short of a length: nothing to check yet.
        let mut partial = bytes[..1].to_vec();
        assert_eq!(finish_partial(&mut partial, &bytes[1..3], 10), Ok(2));
        assert_eq!(partial, &bytes[..3]);
        for cut in 1..bytes.len() {
            assert!(frames_cut_at(&bytes, cut, 10).is_err(), "cut at {cut}");
        }
    }

    #[test]
    fn raft_tag_is_the_codecs() {
        let bytes = to_bytes(&PeerMsg::Raft { group: GroupId(1), msg: vec![] });
        assert_eq!(bytes.get(1).copied(), Some(RAFT_TAG));
    }

    #[test]
    fn other_or_bad_payloads_are_not_read_in_place() {
        assert_eq!(raft_in_place(&to_bytes(&PeerMsg::Hello { node: NodeId(1), addr: String::new() })), None);
        let mut raft = to_bytes(&PeerMsg::Raft { group: GroupId(1), msg: vec![1, 2] });
        raft.push(0);
        assert_eq!(raft_in_place(&raft), None, "trailing byte");
        raft.truncate(raft.len() - 2);
        assert_eq!(raft_in_place(&raft), None, "short");
        assert_eq!(raft_in_place(&[]), None);
    }

    #[test]
    fn split_frames_gives_whole_frames_and_keeps_the_rest() {
        let mut bytes = Vec::new();
        frame_into(b"hello", &mut bytes);
        frame_into(b"", &mut bytes);
        frame_into(b"world", &mut bytes);
        let cut = bytes.len() - 2;
        let mut got = Vec::new();
        let used = split_frames(&bytes[..cut], 100, |p| {
            got.push(p.to_vec());
            true
        });
        assert_eq!(used, Ok(9 + 4));
        assert_eq!(got, vec![b"hello".to_vec(), Vec::new()]);
        // Stops when told to.
        let mut n = 0;
        assert_eq!(split_frames(&bytes, 100, |_| { n += 1; false }), Ok(9));
        assert_eq!(n, 1);
    }

    #[test]
    fn split_frames_refuses_what_the_frame_reader_refuses() {
        let mut bytes = Vec::new();
        frame_into(&[0; 11], &mut bytes);
        assert_eq!(split_frames(&bytes, 10, |_| true), Err(TooLarge { len: 11, max: 10 }));
        let mut fr = FrameReader::new(10);
        fr.push(&bytes);
        assert!(fr.next_frame().is_err());
        // Only the length is needed to refuse.
        assert!(split_frames(&bytes[..4], 10, |_| true).is_err());
        assert_eq!(split_frames(&bytes[..3], 10, |_| true), Ok(0));
    }
}
