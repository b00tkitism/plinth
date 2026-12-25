//! On-disk records: `[u32 len][u32 crc32c(type+payload)][u8 type][payload]`.
//!
//! `len` is the payload length (the type byte is not counted). Integers are
//! little-endian. A type byte of 0 never occurs in a record, so zero-filled
//! space (left by a torn-tail repair) never parses as one.

use crate::SnapshotMarker;
use plinth_core::LogIndex;
use plinth_wire::Reader;
use raft::eraftpb::{ConfState, Entry, HardState};

/// Bytes before the payload.
pub(crate) const HEADER_LEN: usize = 9;
/// Largest payload accepted when reading. Writers split entry records far
/// below this; a larger length can only be a torn or corrupt header.
pub(crate) const RECORD_MAX: usize = 64 << 20;
/// Entries are split into records of about this many payload bytes, so one
/// huge Ready never produces a record a reader must hold whole in memory.
pub(crate) const ENTRIES_RECORD_TARGET: usize = 1 << 20;

/// Consecutive raft entries; a later record starting at index i replaces
/// every earlier entry >= i.
pub(crate) const ENTRIES: u8 = 1;
/// Raft hard state (term, vote, commit).
pub(crate) const HARD_STATE: u8 = 2;
/// A snapshot received from the leader: drops every entry, the log restarts
/// after its index.
pub(crate) const SNAPSHOT: u8 = 3;
/// Entries below an index are no longer needed.
pub(crate) const COMPACT: u8 = 4;
/// The configuration in effect from an index (conf-state history).
pub(crate) const CONF: u8 = 5;
/// The snapshot marker `raft::Storage::snapshot` returns.
pub(crate) const MARKER: u8 = 6;
/// First record of every segment: where it starts and the term before it.
pub(crate) const BEGIN: u8 = 7;
/// Raft's applied index as last reported by the node (RAM floor).
pub(crate) const APPLIED: u8 = 8;
/// The machine boot the log was last opened in.
pub(crate) const BOOT: u8 = 9;
/// A committed trim not done yet, and the marker that comes with it.
pub(crate) const OWED: u8 = 10;
/// What was committed above an index is taken back (`State::lower`).
pub(crate) const LOWER: u8 = 11;
/// The segment was synced up to an offset (`RaftLog::note_synced`), and the
/// log is its group's only copy (`LogState::only_copy`).
pub(crate) const SYNCED: u8 = 12;

/// One decoded record.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Record {
    /// See [`ENTRIES`]. Entry indexes are `first`, `first + 1`, ...
    Entries { first: u64, entries: Vec<Entry> },
    /// See [`HARD_STATE`].
    HardState(HardState),
    /// See [`SNAPSHOT`].
    Snapshot { index: u64, term: u64, conf: ConfState, data: Vec<u8> },
    /// See [`COMPACT`]: entries below `index` are gone; `term` is the term
    /// of `index - 1`.
    Compact { index: u64, term: u64 },
    /// See [`CONF`].
    Conf { index: u64, conf: ConfState },
    /// See [`MARKER`].
    Marker(SnapshotMarker),
    /// See [`BEGIN`]: the segment's entries start at `index`; `term` is the
    /// term of `index - 1`.
    Begin { index: u64, term: u64 },
    /// See [`APPLIED`].
    Applied(u64),
    /// See [`BOOT`].
    Boot { boot: u64, synced: bool },
    /// See [`OWED`]: entries below `below` are to go; none if the log
    /// already starts there.
    Owed { below: u64, marker: SnapshotMarker },
    /// See [`LOWER`].
    Lower(u64),
    /// See [`SYNCED`].
    Synced(u64),
}

// ----- writing -----------------------------------------------------------

/// Start a record of `kind` in `out`; returns where it starts.
fn open(out: &mut Vec<u8>, kind: u8) -> usize {
    let start = out.len();
    out.extend_from_slice(&[0u8; 8]);
    out.push(kind);
    start
}

/// Fill in the length and CRC of the record started at `start`.
fn close(out: &mut [u8], start: usize) {
    let payload = out.len() - start - HEADER_LEN;
    // Writers never build a payload near 4 GiB (entry records are split at
    // ENTRIES_RECORD_TARGET, other records are tiny).
    let len = u32::try_from(payload).unwrap_or(u32::MAX);
    let crc = crc32c::crc32c(&out[start + 8..]);
    out[start..start + 4].copy_from_slice(&len.to_le_bytes());
    out[start + 4..start + 8].copy_from_slice(&crc.to_le_bytes());
}

fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_u32(out, u32::try_from(bytes.len()).unwrap_or(u32::MAX));
    out.extend_from_slice(bytes);
}

fn put_ids(out: &mut Vec<u8>, ids: &[u64]) {
    put_u32(out, u32::try_from(ids.len()).unwrap_or(u32::MAX));
    for id in ids {
        put_u64(out, *id);
    }
}

fn put_conf(out: &mut Vec<u8>, conf: &ConfState) {
    put_ids(out, &conf.voters);
    put_ids(out, &conf.learners);
    put_ids(out, &conf.voters_outgoing);
    put_ids(out, &conf.learners_next);
    out.push(u8::from(conf.auto_leave));
}

/// Bytes of one entry in an `ENTRIES` payload besides its data and context:
/// type (u32), term (u64), and the two u32 lengths.
const ENTRY_FIXED: usize = 4 + 8 + 4 + 4;

/// Exact size of the `ENTRIES` record `write_entries` writes for `entries`
/// (header included), so the buffer can be sized once.
pub(crate) fn entries_len(entries: &[Entry]) -> usize {
    let items: usize = entries.iter().map(|e| ENTRY_FIXED + e.data.len() + e.context.len()).sum();
    HEADER_LEN + 8 + 4 + items
}

/// Append an `ENTRIES` record. `entries` must be consecutive from `first`.
pub(crate) fn write_entries(out: &mut Vec<u8>, first: u64, entries: &[Entry]) {
    let start = open(out, ENTRIES);
    put_u64(out, first);
    put_u32(out, u32::try_from(entries.len()).unwrap_or(u32::MAX));
    for e in entries {
        // The i32 enum value is stored bit for bit so unknown values survive.
        put_u32(out, u32::from_le_bytes(e.entry_type.to_le_bytes()));
        put_u64(out, e.term);
        put_bytes(out, &e.data);
        put_bytes(out, &e.context);
    }
    close(out, start);
}

/// Append any other record.
pub(crate) fn write(out: &mut Vec<u8>, record: &Record) {
    match record {
        Record::Entries { first, entries } => write_entries(out, *first, entries),
        Record::HardState(hs) => {
            let start = open(out, HARD_STATE);
            put_u64(out, hs.term);
            put_u64(out, hs.vote);
            put_u64(out, hs.commit);
            close(out, start);
        }
        Record::Snapshot { index, term, conf, data } => {
            let start = open(out, SNAPSHOT);
            put_u64(out, *index);
            put_u64(out, *term);
            put_conf(out, conf);
            put_bytes(out, data);
            close(out, start);
        }
        Record::Compact { index, term } => two_u64(out, COMPACT, *index, *term),
        Record::Conf { index, conf } => {
            let start = open(out, CONF);
            put_u64(out, *index);
            put_conf(out, conf);
            close(out, start);
        }
        Record::Marker(m) => two_u64(out, MARKER, m.index.0, m.term),
        Record::Begin { index, term } => two_u64(out, BEGIN, *index, *term),
        Record::Applied(index) => {
            let start = open(out, APPLIED);
            put_u64(out, *index);
            close(out, start);
        }
        Record::Boot { boot, synced } => {
            let start = open(out, BOOT);
            put_u64(out, *boot);
            out.push(u8::from(*synced));
            close(out, start);
        }
        Record::Owed { below, marker } => {
            let start = open(out, OWED);
            put_u64(out, *below);
            put_u64(out, marker.index.0);
            put_u64(out, marker.term);
            close(out, start);
        }
        Record::Lower(index) => {
            let start = open(out, LOWER);
            put_u64(out, *index);
            close(out, start);
        }
        Record::Synced(offset) => {
            let start = open(out, SYNCED);
            put_u64(out, *offset);
            close(out, start);
        }
    }
}

fn two_u64(out: &mut Vec<u8>, kind: u8, a: u64, b: u64) {
    let start = open(out, kind);
    put_u64(out, a);
    put_u64(out, b);
    close(out, start);
}

// ----- reading -----------------------------------------------------------

/// A record header.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Header {
    /// Payload length.
    pub len: usize,
    /// CRC32C of type byte + payload.
    pub crc: u32,
    /// Record type.
    pub kind: u8,
}

/// Parse a header from the first `HEADER_LEN` bytes (None if too short).
pub(crate) fn header(bytes: &[u8]) -> Option<Header> {
    let h = bytes.get(..HEADER_LEN)?;
    let len = u32::from_le_bytes([h[0], h[1], h[2], h[3]]);
    let crc = u32::from_le_bytes([h[4], h[5], h[6], h[7]]);
    Some(Header { len: usize::try_from(len).unwrap_or(usize::MAX), crc, kind: h[8] })
}

/// True if the CRC of `type + payload` matches. `record` is the whole record.
/// One without a payload was never written, whatever its CRC: that of a few
/// left-over bytes can match by chance.
pub(crate) fn crc_ok(h: &Header, record: &[u8]) -> bool {
    match record.get(8..) {
        Some(body) => h.len > 0 && crc32c::crc32c(body) == h.crc,
        None => false,
    }
}

/// Decode a payload whose CRC already matched. An error here means a
/// record that was written whole but cannot be understood: corruption the
/// CRC missed, or a record from a newer format. Never a torn write.
pub(crate) fn decode(kind: u8, payload: &[u8]) -> Result<Record, String> {
    let mut r = Reader::new(payload);
    let record = decode_fields(kind, &mut r).map_err(|e| format!("record type {kind}: {e:?}"))?;
    r.finish().map_err(|e| format!("record type {kind}: {e:?}"))?;
    Ok(record)
}

fn decode_fields(kind: u8, r: &mut Reader<'_>) -> Result<Record, plinth_wire::DecodeError> {
    use plinth_wire::DecodeError;
    match kind {
        ENTRIES => {
            let first = r.u64()?;
            let n = r.count("entries", usize::MAX)?;
            let mut entries = Vec::with_capacity(n.min(1024));
            for i in 0..n {
                let index = u64::try_from(i)
                    .ok()
                    .and_then(|i| first.checked_add(i))
                    .ok_or(DecodeError::Invalid("entry index overflows"))?;
                // Fields are read in the order written (struct literal order).
                entries.push(Entry {
                    entry_type: i32::from_le_bytes(r.u32()?.to_le_bytes()),
                    term: r.u64()?,
                    index,
                    data: r.bytes("entry data", RECORD_MAX)?.into(),
                    context: r.bytes("entry context", RECORD_MAX)?,
                    ..Entry::default()
                });
            }
            Ok(Record::Entries { first, entries })
        }
        HARD_STATE => {
            Ok(Record::HardState(HardState { term: r.u64()?, vote: r.u64()?, commit: r.u64()? }))
        }
        SNAPSHOT => Ok(Record::Snapshot {
            index: r.u64()?,
            term: r.u64()?,
            conf: read_conf(r)?,
            data: r.bytes("snapshot data", RECORD_MAX)?,
        }),
        COMPACT => Ok(Record::Compact { index: r.u64()?, term: r.u64()? }),
        CONF => Ok(Record::Conf { index: r.u64()?, conf: read_conf(r)? }),
        MARKER => Ok(Record::Marker(SnapshotMarker { index: LogIndex(r.u64()?), term: r.u64()? })),
        BEGIN => Ok(Record::Begin { index: r.u64()?, term: r.u64()? }),
        APPLIED => Ok(Record::Applied(r.u64()?)),
        BOOT => Ok(Record::Boot { boot: r.u64()?, synced: r.bool()? }),
        LOWER => Ok(Record::Lower(r.u64()?)),
        SYNCED => Ok(Record::Synced(r.u64()?)),
        OWED => Ok(Record::Owed { below: r.u64()?, marker: SnapshotMarker { index: LogIndex(r.u64()?), term: r.u64()? } }),
        tag => Err(DecodeError::BadTag { what: "record type", tag }),
    }
}

fn read_ids(r: &mut Reader<'_>) -> Result<Vec<u64>, plinth_wire::DecodeError> {
    r.vec("node ids", usize::MAX)
}

fn read_conf(r: &mut Reader<'_>) -> Result<ConfState, plinth_wire::DecodeError> {
    Ok(ConfState {
        voters: read_ids(r)?,
        learners: read_ids(r)?,
        voters_outgoing: read_ids(r)?,
        learners_next: read_ids(r)?,
        auto_leave: r.bool()?,
    })
}

/// Decode every whole record in `bytes` (a region read back from disk).
/// Each record comes with its offset inside `bytes`. Any bad header, CRC or
/// payload is an error: regions only ever cover records already written.
pub(crate) fn decode_all(bytes: &[u8]) -> Result<Vec<(usize, Record)>, String> {
    let mut records = Vec::new();
    let mut pos = 0;
    while pos < bytes.len() {
        let rest = &bytes[pos..];
        let h = header(rest).ok_or_else(|| format!("short record header at {pos}"))?;
        if h.len > RECORD_MAX {
            return Err(format!("record length {} at {pos}", h.len));
        }
        let total = HEADER_LEN + h.len;
        let whole = rest.get(..total).ok_or_else(|| format!("short record at {pos}"))?;
        if !crc_ok(&h, whole) {
            return Err(format!("bad crc at {pos}"));
        }
        records.push((pos, decode(h.kind, &whole[HEADER_LEN..])?));
        pos += total;
    }
    Ok(records)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(index: u64, term: u64, data: &[u8]) -> Entry {
        Entry { index, term, data: data.to_vec().into(), context: vec![9], entry_type: 1, ..Entry::default() }
    }

    fn conf() -> ConfState {
        ConfState {
            voters: vec![1, 2, 3],
            learners: vec![4],
            voters_outgoing: vec![5],
            learners_next: vec![6],
            auto_leave: true,
        }
    }

    fn all_records() -> Vec<Record> {
        let hs = HardState { term: 3, vote: 2, commit: 7 };
        vec![
            Record::Entries { first: 5, entries: vec![entry(5, 1, b"a"), entry(6, 2, b"")] },
            Record::HardState(hs),
            Record::Snapshot { index: 9, term: 2, conf: conf(), data: vec![1, 2] },
            Record::Compact { index: 4, term: 1 },
            Record::Conf { index: 8, conf: conf() },
            Record::Marker(SnapshotMarker { index: LogIndex(9), term: 2 }),
            Record::Owed { below: 8, marker: SnapshotMarker { index: LogIndex(9), term: 2 } },
            Record::Begin { index: 1, term: 0 },
            Record::Applied(6),
            Record::Lower(5),
        ]
    }

    #[test]
    fn every_record_type_round_trips() {
        let mut out = Vec::new();
        for r in all_records() {
            write(&mut out, &r);
        }
        let decoded: Vec<Record> = decode_all(&out).unwrap().into_iter().map(|(_, r)| r).collect();
        assert_eq!(decoded, all_records());
    }

    #[test]
    fn offsets_point_at_record_starts() {
        let mut out = Vec::new();
        write(&mut out, &Record::Applied(1));
        let second = out.len();
        write(&mut out, &Record::Applied(2));
        let offsets: Vec<usize> = decode_all(&out).unwrap().into_iter().map(|(o, _)| o).collect();
        assert_eq!(offsets, vec![0, second]);
    }

    #[test]
    fn header_layout_is_len_crc_type() {
        let mut out = Vec::new();
        write(&mut out, &Record::Applied(7));
        let h = header(&out).unwrap();
        assert_eq!(h.len, 8);
        assert_eq!(h.kind, APPLIED);
        assert_eq!(h.crc, crc32c::crc32c(&out[8..]));
        assert_eq!(out.len(), HEADER_LEN + 8);
    }

    #[test]
    fn bad_crc_is_detected() {
        let mut out = Vec::new();
        write(&mut out, &Record::Applied(7));
        let last = out.len() - 1;
        out[last] ^= 1;
        assert!(decode_all(&out).is_err());
    }

    #[test]
    fn zero_bytes_are_never_a_record() {
        let zeros = vec![0u8; 32];
        let h = header(&zeros).unwrap();
        assert!(!crc_ok(&h, &zeros[..HEADER_LEN]));
        assert!(decode_all(&zeros).is_err());
    }

    #[test]
    fn unknown_type_with_valid_crc_is_an_error() {
        let mut out = Vec::new();
        let start = open(&mut out, 42);
        put_u64(&mut out, 1);
        close(&mut out, start);
        assert!(decode_all(&out).is_err());
    }

    #[test]
    fn trailing_payload_bytes_are_an_error() {
        let mut out = Vec::new();
        let start = open(&mut out, APPLIED);
        put_u64(&mut out, 1);
        out.push(0);
        close(&mut out, start);
        assert!(decode_all(&out).is_err());
    }

    #[test]
    fn short_inputs_are_errors() {
        let mut out = Vec::new();
        write(&mut out, &Record::Applied(7));
        for cut in 1..out.len() {
            assert!(decode_all(&out[..cut]).is_err(), "cut {cut}");
        }
        assert!(header(&out[..HEADER_LEN - 1]).is_none());
    }

    #[test]
    fn oversized_length_is_an_error() {
        let mut out = vec![0u8; HEADER_LEN];
        out[..4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(decode_all(&out).is_err());
    }

    #[test]
    fn entry_type_survives_bit_for_bit() {
        let mut e = entry(1, 1, b"x");
        e.entry_type = -5;
        let mut out = Vec::new();
        write_entries(&mut out, 1, &[e.clone()]);
        let records = decode_all(&out).unwrap();
        assert_eq!(records[0].1, Record::Entries { first: 1, entries: vec![e] });
    }

    #[test]
    fn entries_len_is_the_written_size() {
        for entries in [vec![], vec![entry(5, 1, b"a")], vec![entry(5, 1, b"abc"), entry(6, 2, b""), entry(7, 2, &[7; 300])]] {
            let mut out = vec![1, 2, 3];
            write_entries(&mut out, 5, &entries);
            assert_eq!(out.len() - 3, entries_len(&entries));
        }
    }

    #[test]
    fn entry_index_overflow_is_an_error() {
        let mut out = Vec::new();
        write_entries(&mut out, u64::MAX, &[entry(0, 1, b""), entry(0, 1, b"")]);
        assert!(decode_all(&out).is_err());
    }
}
