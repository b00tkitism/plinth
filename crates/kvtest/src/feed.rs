//! kvtest's feed: every change of a key's state, as plinth's feed
//! carries it, so tests and the simulator can check the feed against the
//! applied state.
//!
//! - **Apply.** A command that changes a key bumps the key's `changes`
//!   counter and appends the new state to the engine's pending list (a
//!   vector that keeps its capacity, so apply does not allocate once it has
//!   grown).
//! - **Slice.** Each pending state becomes one state record in the segment
//!   (`REC_KV_STATE`) and one feed entry attaching it, whose bytes are the
//!   key's `changes` (`u64`, little-endian). The list then empties.
//! - **Snapshots** carry the pending list in the side part, so a replay
//!   from a snapshot writes the same feed bytes.
//! - **Reading.** A key's newest state is the one with the highest
//!   `changes`: the counter moves with the key, so the rule needs no order
//!   between groups and takes a repeated record as it is.

use plinth_core::Key;
use plinth_state::codec::{get_key, put_key, put_u64, put_u8, Dec};
use plinth_state::warm::SegRecord;
use plinth_wire::DecodeError;

/// Tag of a key's state record in a warm segment.
pub const REC_KV_STATE: u8 = 40;
/// Tag of a pending state in the snapshot's side part.
pub(crate) const REC_SIDE_FED: u8 = 202;

/// A key's state after a change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KvState {
    /// The key.
    pub key: Key,
    /// Its value's writes.
    pub version: u64,
    /// Its value.
    pub value: u64,
    /// Its balance.
    pub balance: u64,
    /// Changes of the key so far: orders its states.
    pub changes: u64,
}

impl KvState {
    /// Append the state (no tag).
    pub(crate) fn put(&self, out: &mut Vec<u8>) {
        put_key(out, self.key);
        put_u64(out, self.version);
        put_u64(out, self.value);
        put_u64(out, self.balance);
        put_u64(out, self.changes);
    }

    /// Read a state (`put`).
    pub(crate) fn get(d: &mut Dec<'_>) -> Result<Self, DecodeError> {
        Ok(Self { key: get_key(d)?, version: d.u64()?, value: d.u64()?, balance: d.u64()?, changes: d.u64()? })
    }

    /// The feed entry's bytes for this state.
    pub fn entry_bytes(&self) -> [u8; 8] {
        self.changes.to_le_bytes()
    }

    /// Decode one feed entry: its bytes and its one attachment, the whole
    /// state record frame. The two must agree.
    pub fn from_entry(bytes: &[u8], attached: &[&[u8]]) -> Result<Self, DecodeError> {
        let [record] = attached else { return Err(DecodeError::Invalid("a kv feed entry attaches one record")) };
        let payload = plinth_state::codec::one_record(record)?;
        let mut d = Dec::new(payload);
        if d.u8()? != REC_KV_STATE {
            return Err(DecodeError::Invalid("not a kv state record"));
        }
        let state = Self::get(&mut d)?;
        d.finish()?;
        let mut e = Dec::new(bytes);
        if e.u64()? != state.changes {
            return Err(DecodeError::Invalid("kv feed entry and record disagree"));
        }
        e.finish()?;
        Ok(state)
    }
}

impl SegRecord for KvState {
    fn encode(&self, out: &mut Vec<u8>) {
        put_u8(out, REC_KV_STATE);
        self.put(out);
    }
}

/// Bytes a pending state takes in a segment: its record (frame and
/// payload) and its feed entry.
pub(crate) const STATE_SEGMENT_BYTES: usize = 8 + 1 + 9 + 32 + (4 + 12 + 4 + 8);

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_state::codec::put_record;

    fn state() -> KvState {
        KvState { key: crate::key(3), version: 2, value: 7, balance: 90, changes: 5 }
    }

    fn frame(s: &KvState) -> Vec<u8> {
        let mut payload = Vec::new();
        s.encode(&mut payload);
        let mut out = Vec::new();
        put_record(&mut out, &payload);
        out
    }

    #[test]
    fn an_entry_decodes_with_its_record() {
        let s = state();
        let f = frame(&s);
        assert_eq!(f.len(), STATE_SEGMENT_BYTES - (4 + 12 + 4 + 8));
        assert_eq!(KvState::from_entry(&s.entry_bytes(), &[&f]), Ok(s));
    }

    #[test]
    fn entries_that_do_not_match_their_record_are_refused() {
        let s = state();
        let f = frame(&s);
        assert!(KvState::from_entry(&s.entry_bytes(), &[]).is_err(), "no attachment");
        assert!(KvState::from_entry(&s.entry_bytes(), &[&f, &f]).is_err(), "two");
        assert!(KvState::from_entry(&6u64.to_le_bytes(), &[&f]).is_err(), "another change");
        assert!(KvState::from_entry(&[1, 2], &[&f]).is_err(), "short bytes");
        assert!(KvState::from_entry(&[0; 9], &[&f]).is_err(), "long bytes");
        assert!(KvState::from_entry(&s.entry_bytes(), &[&f[..f.len() - 1]]).is_err(), "cut record");
        let mut other = Vec::new();
        put_record(&mut other, &[REC_KV_STATE + 1]);
        assert!(KvState::from_entry(&s.entry_bytes(), &[&other]).is_err(), "another tag");
        let mut payload = Vec::new();
        s.encode(&mut payload);
        payload.push(0);
        let mut long = Vec::new();
        put_record(&mut long, &payload);
        assert!(KvState::from_entry(&s.entry_bytes(), &[&long]).is_err(), "trailing");
    }
}
