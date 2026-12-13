//! Entry points for fuzzing and for the random-bytes
//! tests: segment files and snapshot markers read from disk. Any input must
//! come back: no panic, no hang, no allocation beyond what the input
//! justifies. Built only for tests and for `cargo fuzz` (`cfg(fuzzing)`).

use crate::record::{self, Record, HEADER_LEN};
use crate::testkit::{drive, FakeDisk, DIR, GROUP};
use crate::RaftLog;
use plinth_core::config::Tune;
use plinth_core::Mono;

/// Segment bytes, record decoding and a whole recovery. Each runs on the
/// bytes as given, then with every record's checksum made right
/// (`fix_crcs`), so mutated input reaches the decoders behind it.
pub fn segments(data: &[u8]) {
    segments_once(data);
    let fixed = fix_crcs(data);
    if fixed != data {
        segments_once(&fixed);
    }
}

fn segments_once(data: &[u8]) {
    let _ = record::decode_all(data);
    if let Some(h) = record::header(data) {
        let _ = record::decode(h.kind, &data[HEADER_LEN.min(data.len())..]);
    }
    let _ = crate::decode_marker(data);
    // The log as one segment, then split in two (the first one not last,
    // so damage there is corruption, not a torn tail).
    recover(&[data]);
    let mid = data.len() / 2;
    recover(&[&data[..mid], &data[mid..]]);
}

/// Recover a log whose segments hold `segs`, each named by the index its
/// `BEGIN` record states (recovery refuses any other name), else by its
/// place.
fn recover(segs: &[&[u8]]) {
    let mut disk = FakeDisk::default();
    for (i, seg) in segs.iter().enumerate() {
        let path = |n: u64| format!("{DIR}/{n:020}.log");
        let name = begin_index(seg).filter(|n| !disk.files.contains_key(&path(*n))).unwrap_or(i as u64 + 1);
        disk.files.insert(path(name), seg.to_vec());
    }
    let tune = Tune { log_segment_bytes: 1 << 20, ..Tune::default() };
    let mut log = RaftLog::new(GROUP, &tune, true);
    let mut out = Vec::new();
    log.start(Mono(1), &mut out);
    drive(&mut log, &mut disk, out);
}

/// The index a segment's first record says it begins at.
fn begin_index(seg: &[u8]) -> Option<u64> {
    let h = record::header(seg).filter(|h| h.kind == record::BEGIN)?;
    let payload = seg.get(HEADER_LEN..HEADER_LEN.checked_add(h.len)?)?;
    match record::decode(h.kind, payload) {
        Ok(Record::Begin { index, .. }) => Some(index),
        _ => None,
    }
}

/// `data` with the checksum of every whole record (`[u32 len][u32 crc]
/// [u8 type][payload]`, crc over type and payload) made right.
pub fn fix_crcs(data: &[u8]) -> Vec<u8> {
    let mut out = data.to_vec();
    let mut at = 0usize;
    while let Some(h) = record::header(&data[at..]) {
        let end = at.saturating_add(HEADER_LEN).saturating_add(h.len);
        if end > data.len() {
            break;
        }
        let crc = crc32c::crc32c(&data[at + 8..end]);
        out[at + 4..at + 8].copy_from_slice(&crc.to_le_bytes());
        at = end;
    }
    out
}

/// Segment names as listed from a directory, one per line.
pub fn names(data: &[u8]) {
    let names: Vec<String> = String::from_utf8_lossy(data).lines().map(str::to_string).collect();
    let _ = crate::recovery::parse_names(&names);
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig { cases: 256, ..ProptestConfig::default() })]

        /// Random bytes; mutated real segments are `tests::fuzz_inputs`.
        #[test]
        fn readers_take_random_bytes(data in proptest::collection::vec(any::<u8>(), 0..512)) {
            segments(&data);
            names(&data);
        }
    }

    #[test]
    fn checksums_are_made_right_record_by_record() {
        let mut one = vec![1, 0, 0, 0, 0, 0, 0, 0, 8, 5];
        let crc = crc32c::crc32c(&one[8..]);
        let mut want = one.clone();
        want[4..8].copy_from_slice(&crc.to_le_bytes());
        want.extend_from_slice(&want.clone());
        want.push(3);
        let copy = one.clone();
        one.extend_from_slice(&copy);
        one.push(3);
        assert_eq!(fix_crcs(&one), want);
    }
}
