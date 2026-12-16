//! Entry points for fuzzing and for the random-bytes
//! tests: each feeds untrusted bytes to the readers of one kind of stored
//! file and drops the results. Any input must come back: no panic, no hang,
//! no allocation beyond what the input justifies. Built only for tests and
//! for `cargo fuzz` (`cfg(fuzzing)`), never into the product.
//!
//! The shell's part: the record frame (`records`, `fix_crcs`, `both`),
//! a warm segment's trailer and a snapshot file's frame. An engine's entry
//! points read its own records with these.

use crate::codec::FRAME_HEADER;

/// Most records of one input looked at (each is decoded several ways).
const RECORDS_MAX: usize = 256;

/// The offsets of the framed records in `data`, one after another from
/// the start, as long as their lengths fit.
pub fn records(data: &[u8]) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    let mut at = 0usize;
    while out.len() < RECORDS_MAX {
        let Some(h) = data.get(at..at.saturating_add(4)) else { break };
        let len = u32::from_le_bytes([h[0], h[1], h[2], h[3]]) as usize;
        let end = at.saturating_add(FRAME_HEADER).saturating_add(len);
        if end > data.len() {
            break;
        }
        out.push((at, end));
        at = end;
    }
    out
}

/// `data` with the checksum of every whole record (`codec` framing: u32
/// length, u32 crc32c of the payload, payload) made right.
pub fn fix_crcs(data: &[u8]) -> Vec<u8> {
    let mut out = data.to_vec();
    for (at, end) in records(data) {
        let crc = crc32c::crc32c(&data[at + FRAME_HEADER..end]);
        out[at + 4..at + 8].copy_from_slice(&crc.to_le_bytes());
    }
    out
}

/// Run `f` on `data`, then on `data` with its checksums made right if
/// that changes it.
pub fn both(data: &[u8], f: fn(&[u8])) {
    f(data);
    let fixed = fix_crcs(data);
    if fixed != data {
        f(&fixed);
    }
}

/// A warm segment's frame: the closed check and the trailer.
pub fn warm_frame(data: &[u8]) {
    let _ = crate::segment::closed(data);
    let tail = data.len().saturating_sub(crate::warm::TRAILER_BYTES);
    let _ = crate::segment::trailer(&data[tail..], data.len() as u64);
}

/// A snapshot file's frame, as the helper reads it: verify, since and
/// merge (alone, and as a base with itself as a delta).
pub fn snapshot_frame(data: &[u8]) {
    let _ = crate::snapfile::verify(&mut &data[..]);
    let _ = crate::snapfile::since(&mut &data[..]);
    let _ = crate::snapfile::merge(&mut &data[..], &mut [], &mut Vec::new());
    let _ = crate::snapfile::merge(&mut &data[..], &mut [&mut &data[..]], &mut Vec::new());
}

/// Feed records (`feed`): the head, the whole record in the wire form
/// readers are sent (attachments at hand or left as holes), and a walk
/// over framed records encoding each as one.
pub fn feed_frames(data: &[u8]) {
    let _ = crate::feed::feed_head(data);
    let wire = |payload: &[u8], at: u64| {
        let (mut out, mut holes) = (Vec::new(), Vec::new());
        let seg = (plinth_core::GroupId(1), plinth_core::LogIndex(1));
        let _ = crate::feed::put_wire_record(&mut out, payload, seg, (at, at.saturating_add(1)), |_, len| data.get(..len as usize), &mut holes);
        let _ = crate::feed::put_wire_record(&mut out, payload, seg, (at, at.saturating_add(1)), |_, _| None, &mut holes);
    };
    wire(data, u64::MAX);
    wire(data, 64);
    let mut at = 0;
    let mut seen = 0;
    while let Some(Ok(f)) = crate::feed::next_frame(data, at) {
        wire(f.payload, at as u64);
        at += f.frame.len();
        seen += 1;
        if seen > 256 {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checksums_are_made_right_record_by_record() {
        let mut data = Vec::new();
        crate::codec::put_record(&mut data, b"one");
        crate::codec::put_record(&mut data, b"two");
        let mut bad = data.clone();
        bad[4] ^= 1;
        bad[FRAME_HEADER + 3 + 4] ^= 1;
        bad.push(9);
        let mut want = data.clone();
        want.push(9);
        assert_eq!(fix_crcs(&bad), want);
    }
}
