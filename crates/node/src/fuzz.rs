//! Entry point for fuzzing and for the random-bytes
//! test: a byte stream as it arrives from a peer, a client or the helper.
//! Any input must come back: no panic, no hang, no allocation beyond what
//! the input justifies. Built only for tests and `cargo fuzz`
//! (`cfg(fuzzing)`).

use crate::framing::{finish_partial, raft_in_place, split_frames};
use crate::{ClientFrameFor, NodeEngine};
use plinth_core::cmd::{Batch, CursorCmd, EntryData, RunRef};
use plinth_core::engine::Engine;
use plinth_core::control::{FromEngine, ToEngine};
use plinth_core::limits::{CLIENT_FRAME_MAX, PEER_FRAME_MAX};
use plinth_core::peer::PeerMsg;
use plinth_wire::{from_bytes, FrameReader};
use prost::Message as _;
use raft::eraftpb::Message as RaftMessage;

/// Split `data` into frames as a connection does (whole, and fed in
/// pieces through the partial-frame path), and as the helper and clients
/// do (`FrameReader`), and decode every frame as each kind of message read
/// from a connection or stored: engine `E`'s, and with `more` the engine's
/// own types inside them.
pub fn stream<E: NodeEngine>(data: &[u8], more: impl Fn(&[u8])) {
    let payload = |p: &[u8]| {
        payload::<E>(p);
        more(p);
    };
    // A small limit too, so frames over it are met often.
    for max in [64, CLIENT_FRAME_MAX] {
        for piece in [1, 13, 4096] {
            let mut frames = FrameReader::new(max);
            'pieces: for chunk in data.chunks(piece) {
                frames.push(chunk);
                loop {
                    match frames.next_payload() {
                        Ok(Some(p)) => payload(p),
                        Ok(None) => break,
                        Err(_) => break 'pieces,
                    }
                }
            }
        }
    }
    for max in [PEER_FRAME_MAX, CLIENT_FRAME_MAX] {
        let _ = split_frames(data, max, |p| {
            payload(p);
            true
        });
        // In pieces of 7 bytes: the first unfinished frame is collected,
        // then the rest is split in place.
        let mut partial = Vec::new();
        let mut at = 0;
        while at < data.len() {
            let end = (at + 7).min(data.len());
            match finish_partial(&mut partial, &data[at..end], max) {
                Ok(n) => at += n.max(1),
                Err(_) => break,
            }
            if partial.len() >= 4 {
                let len = u32::from_le_bytes([partial[0], partial[1], partial[2], partial[3]]) as usize;
                if partial.len() == 4 + len {
                    payload(&partial[4..]);
                    partial.clear();
                }
            }
        }
    }
}

/// One frame's payload, decoded as everything the node may read it as.
fn payload<E: NodeEngine>(p: &[u8]) {
    if let Some((_, msg)) = raft_in_place(p) {
        // Entries a leader sends hold commands.
        if let Ok(m) = RaftMessage::decode(msg) {
            for e in &m.entries {
                let _ = from_bytes::<EntryData<E::Cmd>>(&e.data);
            }
        }
    }
    let _ = from_bytes::<EntryData<E::Cmd>>(p);
    let _ = from_bytes::<Batch<E::Cmd>>(p);
    let _ = from_bytes::<PeerMsg<<E as Engine>::Item>>(p);
    let _ = from_bytes::<ClientFrameFor<E>>(p);
    let _ = from_bytes::<ToEngine>(p);
    let _ = from_bytes::<FromEngine>(p);
    let _ = from_bytes::<<E as Engine>::Request>(p);
    let _ = from_bytes::<<E as Engine>::Reply>(p);
    let _ = from_bytes::<<E as Engine>::Cmd>(p);
    let _ = from_bytes::<<E as Engine>::Item>(p);
    let _ = from_bytes::<CursorCmd>(p);
    let _ = from_bytes::<RunRef>(p);
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig { cases: 512, ..ProptestConfig::default() })]

        #[test]
        fn streams_take_random_bytes(data in proptest::collection::vec(any::<u8>(), 0..512)) {
            // With the test engine: its own types are all in `stream` already.
            stream::<plinth_kvtest::Kv>(&data, |_| {});
        }

        #[test]
        fn next_segment_messages_take_damage(at in 0usize..64, byte in any::<u8>(), cut in 0usize..64) {
            // A valid `NextSegment` either way, one byte changed and cut short.
            let msgs = [
                plinth_wire::to_bytes(&FromEngine::NextSegment { request: 7, group: plinth_core::GroupId(3), after: plinth_core::LogIndex(9), read: plinth_core::LogIndex(9), below: Some(plinth_core::LogIndex(20)) }),
                plinth_wire::to_bytes(&ToEngine::NextSegment { request: 7, result: Ok(Some(plinth_core::LogIndex(10))) }),
            ];
            for mut m in msgs {
                let i = at % m.len();
                m[i] ^= byte;
                m.truncate(cut.min(m.len()).max(1));
                payload::<plinth_kvtest::Kv>(&m);
            }
        }
    }
}
