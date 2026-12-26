//! `raft::Storage` for `RaftLog`, written against raft-rs 0.7
//! (`.ref/raft/src/storage.rs` and its callers in `raft_log.rs`/`raft.rs`).
//!
//! What raft expects, and why each answer is what it is:
//! - `term` has no async path: it answers from the term table for
//!   `[first - 1, last]`, `Compacted` below, `Unavailable` above (the two
//!   errors raft tolerates there).
//! - `entries` must answer synchronously for non-async contexts
//!   (`GenReady`, `TransferLeader`, `CommitByVote`): those only read
//!   `(applied, committed]`, which the applied floor keeps in RAM. For async
//!   contexts (sending appends), older entries are fetched from disk:
//!   `LogTemporarilyUnavailable` now, `LogEvent::Fetched` later, and the
//!   retry is served from the fetch cache.
//! - `snapshot`: the marker, with the configuration at it (a receiver that
//!   joined after it is added as a learner, see `conf_for`). Anything but
//!   `SnapshotTemporarilyUnavailable` or a snapshot with a non-zero index
//!   is fatal in `prepare_send_snapshot`.

use crate::state::TermError;
use crate::{encode_marker, RaftLog};
use raft::eraftpb::{ConfState, Entry, Snapshot, SnapshotMetadata};
use raft::{Error, GetEntriesContext, RaftState, StorageError, Storage};

fn store_error(e: StorageError) -> Error {
    Error::Store(e)
}

impl Storage for RaftLog {
    fn initial_state(&self) -> raft::Result<RaftState> {
        Ok(RaftState::new(self.state.hard.clone(), self.state.latest_conf()))
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        context: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        let max = max_size.into();
        if low < self.state.first {
            return Err(store_error(StorageError::Compacted));
        }
        // raft-rs documents a panic here; an error is the panic-free answer
        // (raft treats it as fatal in the same places).
        if high > self.state.last.saturating_add(1) {
            return Err(store_error(StorageError::Unavailable));
        }
        if low >= high {
            return Ok(Vec::new());
        }
        if let Some(entries) = self.ram.slice(low, high, max) {
            return Ok(entries);
        }
        if let Some(entries) = self.fetched.slice(low, high, max) {
            return Ok(entries);
        }
        if context.can_async() {
            self.stash_fetch(low, high, max, context);
        }
        Err(store_error(StorageError::LogTemporarilyUnavailable))
    }

    fn term(&self, idx: u64) -> raft::Result<u64> {
        self.state.term_of(idx).map_err(|e| match e {
            TermError::Compacted => store_error(StorageError::Compacted),
            TermError::Unavailable => store_error(StorageError::Unavailable),
        })
    }

    fn first_index(&self) -> raft::Result<u64> {
        Ok(self.state.first)
    }

    fn last_index(&self) -> raft::Result<u64> {
        Ok(self.state.last)
    }

    fn snapshot(&self, request_index: u64, to: u64) -> raft::Result<Snapshot> {
        let unavailable = || Err(store_error(StorageError::SnapshotTemporarilyUnavailable));
        let Some(marker) = &self.state.marker else { return unavailable() };
        if marker.index.0 == 0 || marker.index.0 < request_index {
            return unavailable();
        }
        if self.state.term_of(marker.index.0) != Ok(marker.term) {
            return unavailable();
        }
        let Some(conf) = self.state.conf_at(marker.index.0) else { return unavailable() };
        let conf = conf_for(conf, &self.state.latest_conf(), to);
        let meta = SnapshotMetadata { conf_state: Some(conf), index: marker.index.0, term: marker.term };
        Ok(Snapshot { data: encode_marker(marker), metadata: Some(meta) })
    }
}

/// The configuration a snapshot for `to` carries: the one in effect at the
/// marker, plus `to` as a learner if it is a member now but was not then (a
/// voter removed while the log was trimmed and added back, or a new one).
/// raft refuses a snapshot whose configuration does not list its receiver,
/// and the marker cannot move to an index with no stored state, so without
/// this such a member never catches up. As a learner it applies its own
/// addition from the log after the marker, like every change since.
fn conf_for(at_marker: &ConfState, latest: &ConfState, to: u64) -> ConfState {
    let listed = |c: &ConfState| c.voters.contains(&to) || c.learners.contains(&to) || c.voters_outgoing.contains(&to);
    let mut conf = at_marker.clone();
    if !listed(at_marker) && listed(latest) {
        conf.learners.push(to);
    }
    conf
}
