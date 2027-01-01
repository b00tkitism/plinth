//! Binary encoding of the core types.
//!
//! Format rules (FROZEN once the first log is written):
//! - little-endian fixed-width integers; lengths are u32;
//! - enums: one u8 tag, then fields in declaration order;
//! - `Option<T>`: u8 0/1 then T; `Vec<T>`: u32 count then items;
//! - strings: u32 length + UTF-8 bytes;
//! - every top-level encoding starts with a u8 format version (`VERSION`).
//!
//! Decoding never panics, never allocates more than the input could justify
//! (counts are checked against the remaining bytes before allocating), and
//! rejects unknown tags, bad UTF-8 and trailing bytes.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

mod client;
mod codec;
mod frame;

pub use client::ClientFrame;
pub use codec::{
    encode_batch, legacy_batch,
    decode_records, feed_records, get_core_cmd, get_core_request, get_feed_answer, FeedItemRef, FeedRecordRef, RECORD_HEAD_BYTES, put_bytes, put_feed_answer, FeedAnswer, get_feed_info_answer, put_feed_info_answer, FeedInfoAnswer, FEED_INFO_ENTRIES_MAX, RESTORES_MAX, put_core_cmd, put_core_request, put_len, put_slice, put_tag, DecodeError, Reader, Wire,
};
pub use frame::{frame_into, FrameError, FrameReader};

/// Current format version.
pub const VERSION: u8 = 3;

/// Encode with the version byte into a new buffer. Hot paths use
/// [`encode_into`] with a buffer they reuse.
pub fn to_bytes<T: Wire>(value: &T) -> Vec<u8> {
    let mut out = Vec::with_capacity(64);
    encode_into(value, &mut out);
    out
}

// CONTRACT: new. Same bytes as `to_bytes`, appended to `out`; a
// cleared buffer that already held a value this size does not reallocate.
/// Append the version byte and the encoding of `value` to `out`.
pub fn encode_into<T: Wire>(value: &T, out: &mut Vec<u8>) {
    out.push(VERSION);
    value.encode(out);
}

/// Decode a whole buffer produced by [`to_bytes`]. Rejects trailing bytes.
pub fn from_bytes<T: Wire>(bytes: &[u8]) -> Result<T, DecodeError> {
    let mut r = Reader::new(bytes);
    let v = r.u8()?;
    if v != VERSION {
        return Err(DecodeError::Version(v));
    }
    let value = T::decode(&mut r)?;
    r.finish()?;
    Ok(value)
}
