//! `Wire` trait, `Reader`, and implementations for every core type.
//!
//! This crate implements `Wire` for: every type in `plinth_core::{ids, time, cmd,
//! control}` reachable from `ToEngine` and `FromEngine`, and the core parts
//! of log commands (engines implement it for their own types);
//! plus `u8,u16,u32,u64,i64,bool,String,Vec<u8>,Vec<T>,Option<T>,(A,B),(A,B,C)`.
//!
//! The implementations are grouped by the core module that defines the type
//! (`codec/ids.rs`, `codec/cmd.rs`, ...). Enum tags are the declaration order
//! of the variants, starting at 0, and are FROZEN.

mod cmd;
pub use cmd::{encode_batch, legacy_batch};
mod control;
mod feed;
mod ids;
mod peer;
mod prim;
mod request;

pub use cmd::{get_core_cmd, put_core_cmd};
pub use feed::{decode_records, feed_records, get_feed_answer, get_feed_info_answer, put_feed_answer, put_feed_info_answer, FeedAnswer, FeedInfoAnswer, FeedItemRef, FeedRecordRef, FEED_INFO_ENTRIES_MAX, RECORD_HEAD_BYTES};
pub use peer::RESTORES_MAX;
pub use request::{get_core_request, put_core_request};


/// Why decoding failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DecodeError {
    /// Input ended early.
    Truncated,
    /// Unknown format version.
    Version(u8),
    /// Unknown enum tag.
    BadTag {
        /// Type name.
        what: &'static str,
        /// The tag.
        tag: u8,
    },
    /// A count or length is larger than allowed or than the remaining input.
    TooLong {
        /// Field name.
        what: &'static str,
    },
    /// String is not UTF-8.
    BadUtf8,
    /// Bytes left after the value.
    Trailing,
    /// A value breaks an invariant (e.g. zero where ids start at 1).
    Invalid(&'static str),
}

/// Items always preallocated for a decoded vector of at least that count.
/// Beyond it, a count is only checked against the remaining input (one byte
/// per item at least), and an item can be much larger in memory than on the
/// wire: the vector is preallocated only up to the size of the remaining
/// input in memory, and grows past it as items are actually decoded.
const PREALLOC_ITEMS: usize = 256;

/// A bounds-checked cursor over a byte slice.
pub struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    /// Start reading `buf`.
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }
    /// Bytes not yet read.
    pub fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }
    /// Fails with `Trailing` unless everything was read.
    pub fn finish(&self) -> Result<(), DecodeError> {
        if self.remaining() == 0 {
            Ok(())
        } else {
            Err(DecodeError::Trailing)
        }
    }
    /// Take `n` bytes.
    pub fn take(&mut self, n: usize) -> Result<&'a [u8], DecodeError> {
        if n > self.remaining() {
            return Err(DecodeError::Truncated);
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }
    /// The next byte, not taken.
    pub fn peek(&self) -> Option<u8> {
        self.buf.get(self.pos).copied()
    }
    /// Read a u8.
    pub fn u8(&mut self) -> Result<u8, DecodeError> {
        Ok(self.take(1)?[0])
    }

    /// Take exactly `N` bytes as an array.
    fn array<const N: usize>(&mut self) -> Result<[u8; N], DecodeError> {
        let bytes = self.take(N)?;
        // `take` returned exactly N bytes, so the conversion cannot fail;
        // mapping the error keeps this path panic-free anyway.
        <[u8; N]>::try_from(bytes).map_err(|_| DecodeError::Truncated)
    }

    /// Read a little-endian u16.
    pub fn u16(&mut self) -> Result<u16, DecodeError> {
        Ok(u16::from_le_bytes(self.array()?))
    }

    /// Read a little-endian u32.
    pub fn u32(&mut self) -> Result<u32, DecodeError> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    /// Read a little-endian u64.
    pub fn u64(&mut self) -> Result<u64, DecodeError> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    /// Read a little-endian u128.
    pub fn u128(&mut self) -> Result<u128, DecodeError> {
        Ok(u128::from_le_bytes(self.array()?))
    }

    /// Read a little-endian i64.
    pub fn i64(&mut self) -> Result<i64, DecodeError> {
        Ok(i64::from_le_bytes(self.array()?))
    }

    /// Read a bool (one byte, 0 or 1; anything else is rejected).
    pub fn bool(&mut self) -> Result<bool, DecodeError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            tag => Err(DecodeError::BadTag { what: "bool", tag }),
        }
    }

    /// Read a u32 item count for field `what`. Fails if it is above `max`, or
    /// above the remaining input: every item takes at least one byte, so a
    /// larger count can only be a lie and must not drive an allocation.
    pub fn count(&mut self, what: &'static str, max: usize) -> Result<usize, DecodeError> {
        let n = usize::try_from(self.u32()?).map_err(|_| DecodeError::TooLong { what })?;
        if n > max || n > self.remaining() {
            return Err(DecodeError::TooLong { what });
        }
        Ok(n)
    }

    /// Read a length-prefixed byte string of at most `max` bytes, borrowed.
    pub fn byte_slice(&mut self, what: &'static str, max: usize) -> Result<&'a [u8], DecodeError> {
        let n = self.count(what, max)?;
        self.take(n)
    }

    /// Read a length-prefixed byte string of at most `max` bytes.
    pub fn bytes(&mut self, what: &'static str, max: usize) -> Result<Vec<u8>, DecodeError> {
        Ok(self.byte_slice(what, max)?.to_vec())
    }

    /// Read a length-prefixed UTF-8 string of at most `max` bytes.
    pub fn string(&mut self, what: &'static str, max: usize) -> Result<String, DecodeError> {
        let bytes = self.bytes(what, max)?;
        String::from_utf8(bytes).map_err(|_| DecodeError::BadUtf8)
    }

    /// Read a counted vector of at most `max` items.
    pub fn vec<T: Wire>(&mut self, what: &'static str, max: usize) -> Result<Vec<T>, DecodeError> {
        let n = self.count(what, max)?;
        let fit = self.remaining() / std::mem::size_of::<T>().max(1);
        let mut items = Vec::with_capacity(n.min(fit.max(PREALLOC_ITEMS)));
        for _ in 0..n {
            items.push(T::decode(self)?);
        }
        Ok(items)
    }
}

/// Binary encoding of one type.
pub trait Wire: Sized {
    /// Append the encoding to `out`.
    fn encode(&self, out: &mut Vec<u8>);
    /// Read one value.
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError>;
}

/// Append a u32 length or count. Every length the engine encodes is bounded
/// by `core::limits` far below 4 GiB; if one ever were not, the saturated
/// value makes the decoder fail cleanly instead of misreading the rest.
pub fn put_len(out: &mut Vec<u8>, len: usize) {
    let len = u32::try_from(len).unwrap_or(u32::MAX);
    out.extend_from_slice(&len.to_le_bytes());
}

/// Append a length-prefixed byte string (the same bytes as `Vec<u8>`'s
/// generic encoding, written in one copy).
pub fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_len(out, bytes.len());
    out.extend_from_slice(bytes);
}

/// Append a counted sequence.
pub fn put_slice<T: Wire>(out: &mut Vec<u8>, items: &[T]) {
    put_len(out, items.len());
    for item in items {
        item.encode(out);
    }
}

/// Append an enum tag.
pub fn put_tag(out: &mut Vec<u8>, tag: u8) {
    out.push(tag);
}
