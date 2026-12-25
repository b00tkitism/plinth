//! Byte layout of everything this crate writes to disk: snapshots, exports
//! and warm segments.
//!
//! These files outlive a process and are read back by later versions of the
//! engine, so their layout is defined here, next to the structs it stores,
//! instead of depending on how `plinth_wire` encodes network messages. The
//! rules are the same as the wire format: little-endian integers, `u32`
//! counts and lengths, one `u8` tag per enum. Decoding never panics and
//! never allocates more than the remaining input can justify.
//!
//! Files are sequences of **records**: `[u32 len][u32 crc32c(payload)][payload]`.
//! A record is the unit of checksumming, so a torn or corrupt file is found
//! without trusting any length inside a payload.

use plinth_core::engine::{Item, StreamEntry};
use plinth_core::{KeyAt, Key, DcId, GroupId, LogIndex, LogTime, MoveUnit, StreamKey, StreamSeq, VShardId};
use plinth_wire::{DecodeError, Reader};


/// Largest record payload accepted when reading. A key record holds at most
/// the hot window and its dedup map, far below this.
pub const RECORD_MAX: usize = 1 << 30;

/// Bytes of a record frame before the payload.
pub const FRAME_HEADER: usize = 8;

// ----- encoding -------------------------------------------------------------

/// Append a byte.
pub fn put_u8(out: &mut Vec<u8>, v: u8) {
    out.push(v);
}
/// Append a little-endian `u16`.
pub fn put_u16(out: &mut Vec<u8>, v: u16) {
    out.extend_from_slice(&v.to_le_bytes());
}
/// Append a little-endian `u32`.
pub fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}
/// Append a little-endian `u64`.
pub fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}
/// Append a little-endian `u128`.
pub fn put_u128(out: &mut Vec<u8>, v: u128) {
    out.extend_from_slice(&v.to_le_bytes());
}
/// Append a little-endian `i64`.
pub fn put_i64(out: &mut Vec<u8>, v: i64) {
    out.extend_from_slice(&v.to_le_bytes());
}
/// Append a bool as one byte (0 or 1).
pub fn put_bool(out: &mut Vec<u8>, v: bool) {
    out.push(u8::from(v));
}
/// A count or length. Every collection this crate stores is bounded far
/// below 4 Gi items, so saturating can only happen on a bug, and the decoder
/// would then reject the record rather than misread it.
pub fn put_len(out: &mut Vec<u8>, n: usize) {
    put_u32(out, u32::try_from(n).unwrap_or(u32::MAX));
}
/// Append a byte string: its length (`put_len`), then the bytes.
pub fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    put_len(out, b.len());
    out.extend_from_slice(b);
}
/// Append a UTF-8 string as a byte string (`put_bytes`).
pub fn put_str(out: &mut Vec<u8>, s: &str) {
    put_bytes(out, s.as_bytes());
}

// ----- decoding -------------------------------------------------------------

/// A bounds-checked decoder over one payload.
pub struct Dec<'a> {
    r: Reader<'a>,
}

impl<'a> Dec<'a> {
    /// A decoder at the start of `buf`.
    pub fn new(buf: &'a [u8]) -> Self {
        Self { r: Reader::new(buf) }
    }
    /// Bytes left to read.
    pub fn remaining(&self) -> usize {
        self.r.remaining()
    }
    /// Ok if every byte was read, else an error.
    pub fn finish(&self) -> Result<(), DecodeError> {
        self.r.finish()
    }
    pub(crate) fn array<const N: usize>(&mut self) -> Result<[u8; N], DecodeError> {
        let s = self.r.take(N)?;
        let mut a = [0u8; N];
        a.copy_from_slice(s);
        Ok(a)
    }
    /// Read a byte.
    pub fn u8(&mut self) -> Result<u8, DecodeError> {
        self.r.u8()
    }
    /// Read a little-endian `u16`.
    pub fn u16(&mut self) -> Result<u16, DecodeError> {
        Ok(u16::from_le_bytes(self.array()?))
    }
    /// Read a little-endian `u32`.
    pub fn u32(&mut self) -> Result<u32, DecodeError> {
        Ok(u32::from_le_bytes(self.array()?))
    }
    /// Read a little-endian `u64`.
    pub fn u64(&mut self) -> Result<u64, DecodeError> {
        Ok(u64::from_le_bytes(self.array()?))
    }
    /// Read a little-endian `u128`.
    pub fn u128(&mut self) -> Result<u128, DecodeError> {
        Ok(u128::from_le_bytes(self.array()?))
    }
    /// Read a little-endian `i64`.
    pub fn i64(&mut self) -> Result<i64, DecodeError> {
        Ok(i64::from_le_bytes(self.array()?))
    }
    /// Read a bool (`put_bool`).
    pub fn bool(&mut self) -> Result<bool, DecodeError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            tag => Err(DecodeError::BadTag { what: "bool", tag }),
        }
    }
    /// A count of items each at least `min_item` bytes long. Checked against
    /// the remaining input before anything is allocated.
    pub fn len(&mut self, what: &'static str, min_item: usize) -> Result<usize, DecodeError> {
        let n = self.u32()? as usize;
        if n.saturating_mul(min_item.max(1)) > self.r.remaining() {
            return Err(DecodeError::TooLong { what });
        }
        Ok(n)
    }
    /// Read a byte string (`put_bytes`), copied; `what` names it in errors.
    pub fn bytes(&mut self, what: &'static str) -> Result<Vec<u8>, DecodeError> {
        let n = self.len(what, 1)?;
        Ok(self.r.take(n)?.to_vec())
    }
    /// The next `n` bytes, borrowed from the input.
    pub fn take(&mut self, n: usize) -> Result<&'a [u8], DecodeError> {
        self.r.take(n)
    }
    /// A length-prefixed byte string, borrowed from the input (same bytes
    /// as `bytes`).
    pub fn slice(&mut self, what: &'static str) -> Result<&'a [u8], DecodeError> {
        let n = self.len(what, 1)?;
        self.r.take(n)
    }
    /// Read a UTF-8 string (`put_str`); `what` names it in errors.
    pub fn string(&mut self, what: &'static str) -> Result<String, DecodeError> {
        String::from_utf8(self.bytes(what)?).map_err(|_| DecodeError::BadUtf8)
    }
    /// Read an option (`put_option`), the value through `f`.
    pub fn option<T>(
        &mut self,
        f: impl FnOnce(&mut Self) -> Result<T, DecodeError>,
    ) -> Result<Option<T>, DecodeError> {
        if self.bool()? {
            Ok(Some(f(self)?))
        } else {
            Ok(None)
        }
    }
    /// Read a list (`put_vec`), each item through `f`.
    pub fn vec<T>(
        &mut self,
        what: &'static str,
        min_item: usize,
        mut f: impl FnMut(&mut Self) -> Result<T, DecodeError>,
    ) -> Result<Vec<T>, DecodeError> {
        let n = self.len(what, min_item)?;
        let mut v = Vec::with_capacity(n);
        for _ in 0..n {
            v.push(f(self)?);
        }
        Ok(v)
    }
}

/// Append an option: a presence byte, then the value through `f`.
pub fn put_option<T>(out: &mut Vec<u8>, v: &Option<T>, f: impl FnOnce(&mut Vec<u8>, &T)) {
    match v {
        None => put_bool(out, false),
        Some(x) => {
            put_bool(out, true);
            f(out, x);
        }
    }
}

/// Append a list: its length (`put_len`), then each item through `f`.
pub fn put_vec<T>(out: &mut Vec<u8>, items: &[T], mut f: impl FnMut(&mut Vec<u8>, &T)) {
    put_len(out, items.len());
    for x in items {
        f(out, x);
    }
}

// ----- core types -----------------------------------------------------------

/// Append a key key.
pub fn put_key(out: &mut Vec<u8>, k: Key) {
    put_u8(out, k.kind);
    put_u64(out, k.id);
}
/// Read a key key (`put_key`). The kind is opaque here, as in the
/// wire codec: any byte decodes.
pub fn get_key(d: &mut Dec<'_>) -> Result<Key, DecodeError> {
    Ok(Key { kind: d.u8()?, id: d.u64()? })
}

/// Append a log time.
pub fn put_time(out: &mut Vec<u8>, t: LogTime) {
    put_u64(out, t.0);
}
/// Read a log time (`put_time`).
pub fn get_time(d: &mut Dec<'_>) -> Result<LogTime, DecodeError> {
    Ok(LogTime(d.u64()?))
}


/// Encoded size of a `StreamKey`.
pub const STREAM_KEY_BYTES: usize = 20;

/// Append a stream key.
pub fn put_stream_key(out: &mut Vec<u8>, s: StreamKey) {
    put_u16(out, s.src_dc.0);
    put_u64(out, s.src_group.0);
    put_u16(out, s.dst_dc.0);
    put_u64(out, s.dst_group.0);
}
/// Read a stream key (`put_stream_key`).
pub fn get_stream_key(d: &mut Dec<'_>) -> Result<StreamKey, DecodeError> {
    Ok(StreamKey {
        src_dc: DcId(d.u16()?),
        src_group: GroupId(d.u64()?),
        dst_dc: DcId(d.u16()?),
        dst_group: GroupId(d.u64()?),
    })
}

/// Append a key and its DC.
pub fn put_key_at(out: &mut Vec<u8>, b: KeyAt) {
    put_key(out, b.key);
    put_u16(out, b.dc.0);
}
/// Read a key and its DC (`put_key_at`).
pub fn get_key_at(d: &mut Dec<'_>) -> Result<KeyAt, DecodeError> {
    Ok(KeyAt { key: get_key(d)?, dc: DcId(d.u16()?) })
}



/// Snapshot and spill encoding of an engine's outbox items, as hooks of a
/// type of the engine's own (the item type may be another crate's): the
/// shell's streams, held lists and spill records hold them.
pub trait ItemCodec {
    /// The item.
    type Item: Item;
    /// Fewest bytes one item encodes to (a decode bound).
    const MIN_BYTES: usize;
    /// Append `item`.
    fn put(item: &Self::Item, out: &mut Vec<u8>);
    /// Read one item.
    fn get(d: &mut Dec<'_>) -> Result<Self::Item, DecodeError>;
}


/// A lower bound of an entry's own bytes (sequence, key, flag) besides
/// its item, for decode bounds.
pub const ENTRY_SHELL_MIN: usize = 15;

/// Append a stream entry, its item through the engine's codec `C`.
pub fn put_entry<C: ItemCodec>(out: &mut Vec<u8>, e: &StreamEntry<C::Item>) {
    put_u64(out, e.seq.0);
    put_key(out, e.key);
    C::put(&e.item, out);
    put_bool(out, e.unblocks);
}
/// Read a stream entry (`put_entry`), its item through `C`.
pub fn get_entry<C: ItemCodec>(d: &mut Dec<'_>) -> Result<StreamEntry<C::Item>, DecodeError> {
    Ok(StreamEntry { seq: StreamSeq(d.u64()?), key: get_key(d)?, item: C::get(d)?, unblocks: d.bool()? })
}


/// Append a move unit.
pub fn put_unit(out: &mut Vec<u8>, u: MoveUnit) {
    match u {
        MoveUnit::VShard(v) => {
            put_u8(out, 0);
            put_u16(out, v.0);
        }
        MoveUnit::Key(k) => {
            put_u8(out, 1);
            put_key(out, k);
        }
    }
}
/// Read a move unit (`put_unit`).
pub fn get_unit(d: &mut Dec<'_>) -> Result<MoveUnit, DecodeError> {
    match d.u8()? {
        0 => Ok(MoveUnit::VShard(VShardId(d.u16()?))),
        1 => Ok(MoveUnit::Key(get_key(d)?)),
        tag => Err(DecodeError::BadTag { what: "MoveUnit", tag }),
    }
}

/// Append a log index.
pub fn put_index(out: &mut Vec<u8>, i: LogIndex) {
    put_u64(out, i.0);
}
/// Read a log index (`put_index`).
pub fn get_index(d: &mut Dec<'_>) -> Result<LogIndex, DecodeError> {
    Ok(LogIndex(d.u64()?))
}

// ----- records --------------------------------------------------------------

/// Append one framed record.
pub fn put_record(out: &mut Vec<u8>, payload: &[u8]) {
    put_len(out, payload.len());
    put_u32(out, crc32c::crc32c(payload));
    out.extend_from_slice(payload);
}

/// Append one framed record whose payload `put` writes straight into `out`
/// (no payload buffer): the frame header is filled in afterwards.
pub fn put_record_with(out: &mut Vec<u8>, put: impl FnOnce(&mut Vec<u8>)) {
    let at = out.len();
    out.extend_from_slice(&[0; FRAME_HEADER]);
    put(out);
    let split = at.saturating_add(FRAME_HEADER).min(out.len());
    let (head, payload) = out.split_at_mut(split);
    let len = u32::try_from(payload.len()).unwrap_or(u32::MAX);
    let crc = crc32c::crc32c(payload);
    if let Some((l, c)) = head.get_mut(at..).map(|h| h.split_at_mut(4)) {
        l.copy_from_slice(&len.to_le_bytes());
        c.copy_from_slice(&crc.to_le_bytes());
    }
}

thread_local! {
    static BAD_RECORDS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// How many records read from files failed their check on this thread. A step
/// of the state answers "retry" for one, without naming its file: the engine
/// compares this around the step, and has the files the step read checked
/// (`FromEngine::Damaged`). Good records cost nothing.
pub fn bad_records() -> u64 {
    BAD_RECORDS.get()
}

/// Count a record from a file that failed its check ([`bad_records`]).
#[cold]
pub fn note_bad_record() {
    BAD_RECORDS.set(BAD_RECORDS.get().wrapping_add(1));
}

/// Parse a buffer that holds exactly one record; returns its payload.
pub fn one_record(bytes: &[u8]) -> Result<&[u8], DecodeError> {
    check_record(bytes).inspect_err(|_| note_bad_record())
}

fn check_record(bytes: &[u8]) -> Result<&[u8], DecodeError> {
    let mut d = Dec::new(bytes);
    let len = d.u32()? as usize;
    let crc = d.u32()?;
    let payload = bytes.get(FRAME_HEADER..).ok_or(DecodeError::Truncated)?;
    if payload.len() < len {
        return Err(DecodeError::Truncated);
    }
    if payload.len() > len {
        return Err(DecodeError::Trailing);
    }
    if crc32c::crc32c(payload) != crc {
        return Err(DecodeError::Invalid("record checksum"));
    }
    // Every record has a tag; zeros a disk lost would pass as empty ones.
    if payload.is_empty() {
        return Err(DecodeError::Invalid("empty record"));
    }
    Ok(payload)
}

/// Splits a byte stream into records across arbitrary chunk boundaries.
#[derive(Default)]
pub struct RecordStream {
    buf: Vec<u8>,
    start: usize,
}

impl RecordStream {
    /// Add bytes. Consumed bytes are dropped first so the buffer holds at
    /// most one partial record plus the new chunk.
    pub(crate) fn push(&mut self, data: &[u8]) {
        if self.start > 0 {
            self.buf.drain(..self.start);
            self.start = 0;
        }
        self.buf.extend_from_slice(data);
    }

    /// The next complete record's payload, or `None` if more bytes are needed.
    pub(crate) fn next(&mut self) -> Result<Option<Vec<u8>>, DecodeError> {
        let avail = self.buf.get(self.start..).unwrap_or(&[]);
        if avail.len() < FRAME_HEADER {
            return Ok(None);
        }
        let mut d = Dec::new(avail);
        let len = d.u32()? as usize;
        let crc = d.u32()?;
        if len > RECORD_MAX {
            return Err(DecodeError::TooLong { what: "record" });
        }
        let Some(payload) = avail.get(FRAME_HEADER..FRAME_HEADER + len) else {
            return Ok(None);
        };
        if crc32c::crc32c(payload) != crc {
            return Err(DecodeError::Invalid("record checksum"));
        }
        let payload = payload.to_vec();
        self.start += FRAME_HEADER + len;
        Ok(Some(payload))
    }

    /// True if no partial record is buffered.
    pub(crate) fn is_empty(&self) -> bool {
        self.start >= self.buf.len()
    }

    /// Forget everything buffered.
    pub(crate) fn clear(&mut self) {
        self.buf.clear();
        self.start = 0;
    }
}

/// Bytes set aside for a record's payload before they arrive; beyond it
/// the buffer grows with the bytes read, so a damaged length costs memory
/// only for bytes the stream really holds.
pub const READ_AHEAD: usize = 64 << 10;

/// Read one record from a byte stream; `Ok(None)` at a clean end of stream.
pub fn read_record_io(r: &mut dyn std::io::Read) -> std::io::Result<Option<Vec<u8>>> {
    use std::io::Read as _;
    let mut head = [0u8; FRAME_HEADER];
    let mut got = 0;
    while got < FRAME_HEADER {
        let n = r.read(&mut head[got..])?;
        if n == 0 {
            if got == 0 {
                return Ok(None);
            }
            return Err(invalid("truncated record header"));
        }
        got += n;
    }
    let len = u32::from_le_bytes([head[0], head[1], head[2], head[3]]) as usize;
    let crc = u32::from_le_bytes([head[4], head[5], head[6], head[7]]);
    if len > RECORD_MAX {
        return Err(invalid("record too long"));
    }
    let mut payload = Vec::with_capacity(len.min(READ_AHEAD));
    (&mut *r).take(len as u64).read_to_end(&mut payload)?;
    if payload.len() < len {
        return Err(invalid("truncated record"));
    }
    if crc32c::crc32c(&payload) != crc {
        return Err(invalid("record checksum"));
    }
    Ok(Some(payload))
}

/// An `InvalidData` IO error.
pub fn invalid(msg: &str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, msg.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn record_round_trip_and_checksum() {
        let mut out = Vec::new();
        put_record(&mut out, b"hello");
        assert_eq!(one_record(&out).unwrap(), b"hello");
        let mut bad = out.clone();
        let last = bad.len() - 1;
        bad[last] ^= 1;
        let seen = bad_records();
        assert_eq!(one_record(&bad), Err(DecodeError::Invalid("record checksum")));
        assert_eq!(bad_records(), seen + 1);
        assert_eq!(one_record(&out[..out.len() - 1]), Err(DecodeError::Truncated));
        let mut long = out.clone();
        long.push(0);
        assert_eq!(one_record(&long), Err(DecodeError::Trailing));
    }

    #[test]
    fn records_written_in_place_equal_framed_payloads() {
        let mut framed = vec![7];
        put_record(&mut framed, b"hello");
        put_record(&mut framed, b"");
        let mut in_place = vec![7];
        put_record_with(&mut in_place, |o| o.extend_from_slice(b"hello"));
        put_record_with(&mut in_place, |_| {});
        assert_eq!(in_place, framed);
    }

    #[test]
    fn a_byte_string_is_borrowed_from_the_input() {
        let mut b = Vec::new();
        put_bytes(&mut b, b"abc");
        b.push(9);
        let mut d = Dec::new(&b);
        assert_eq!(d.slice("x").unwrap(), b"abc");
        assert_eq!(d.u8().unwrap(), 9);
        // A length past the input is refused.
        assert!(Dec::new(&b[..5]).slice("x").is_err());
    }

    #[test]
    fn record_stream_rejects_huge_length() {
        let mut s = RecordStream::default();
        let mut b = Vec::new();
        put_u32(&mut b, u32::MAX);
        put_u32(&mut b, 0);
        s.push(&b);
        assert!(s.next().is_err());
    }

    #[test]
    fn bad_tags_are_errors() {
        // A key's kind is opaque: any byte decodes.
        assert_eq!(get_key(&mut Dec::new(&[7, 3, 0, 0, 0, 0, 0, 0, 0])), Ok(Key { kind: 7, id: 3 }));
        assert!(Dec::new(&[2]).bool().is_err());
        // A count larger than the input is refused before allocating.
        let mut b = Vec::new();
        put_u32(&mut b, 1_000_000);
        assert!(Dec::new(&b).bytes("x").is_err());
    }

    #[test]
    fn read_record_io_handles_end_and_truncation() {
        let mut out = Vec::new();
        put_record(&mut out, b"abc");
        let mut r: &[u8] = &out;
        assert_eq!(read_record_io(&mut r).unwrap(), Some(b"abc".to_vec()));
        assert_eq!(read_record_io(&mut r).unwrap(), None);
        let mut r: &[u8] = &out[..5];
        assert!(read_record_io(&mut r).is_err());
    }

    /// A reader that notes the largest buffer it is handed.
    struct Widest<'a> {
        data: &'a [u8],
        widest: usize,
    }

    impl std::io::Read for Widest<'_> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            self.widest = self.widest.max(buf.len());
            self.data.read(buf)
        }
    }

    /// A damaged header claiming a huge record does not cost memory for
    /// bytes that never arrive (found by fuzzing: it
    /// allocated the whole stated length, up to `RECORD_MAX`, up front).
    #[test]
    fn read_record_io_allocates_for_bytes_read_not_bytes_claimed() {
        let mut bytes = (RECORD_MAX as u32).to_le_bytes().to_vec();
        bytes.extend_from_slice(&[0; 4]);
        bytes.extend_from_slice(&[7; 100]);
        let mut r = Widest { data: &bytes, widest: 0 };
        assert!(read_record_io(&mut r).is_err(), "truncated");
        assert!(r.widest <= READ_AHEAD, "asked to fill {} bytes", r.widest);
    }

    proptest! {
        #[test]
        fn record_stream_any_split(payloads in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..50), 0..10), split in 1usize..17) {
            let mut file = Vec::new();
            for p in &payloads {
                put_record(&mut file, p);
            }
            let mut s = RecordStream::default();
            let mut got = Vec::new();
            for chunk in file.chunks(split) {
                s.push(chunk);
                while let Some(p) = s.next().unwrap() {
                    got.push(p);
                }
            }
            prop_assert!(s.is_empty());
            prop_assert_eq!(got, payloads);
        }

        #[test]
        fn decoders_never_panic(bytes in proptest::collection::vec(any::<u8>(), 0..64)) {
            let _ = get_unit(&mut Dec::new(&bytes));
            let _ = one_record(&bytes);
        }
    }
}
