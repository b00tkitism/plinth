//! Raft log storage for one member of one group.
//!
//! Sans-IO: every disk operation is an `Output` with a `tag::LOG` token for
//! this group, and completes through [`RaftLog::on_input`].
//!
//! Layout under the data directory: `log/<group>/<first_index:020>.log`,
//! segment files of `tune.log_segment_bytes`. A segment is a sequence of
//! records `[u32 len][u32 crc32c(type+payload)][u8 type][payload]`:
//! - `ENTRIES`: consecutive raft entries starting at some index; a later
//!   record that starts at index i replaces every earlier entry >= i
//!   (divergent tail truncation, written by Raft on followers);
//! - `HARD_STATE`: term, vote, commit;
//! - `SNAPSHOT`: the snapshot marker (metadata + marker bytes, see below);
//! - `COMPACT`: entries below this index are no longer needed.
//!
//! Recovery reads every segment in order, stops at the first record with a
//! bad length or CRC in the LAST segment (torn write: the tail is cut off
//! with a truncating rewrite before new appends), and treats a bad record in
//! any earlier segment as fatal corruption (`LogEvent::Fatal`).
//!
//! Snapshot marker: Raft snapshots between members carry only
//! [`SnapshotMarker`] bytes; the actual state is a file set the helpers move
//! through S3.
//!
//! RAM: the newest entries stay in RAM, within `Tune::log_ram_bytes` together
//! with the cache of entries fetched from disk. Entries raft may still read
//! synchronously (above `min(applied, commit)`) are never evicted. Older
//! reads go to disk asynchronously via raft's `LogTemporarilyUnavailable` +
//! `on_entries_fetched` path, or `read_committed`.
//!
//! Implementation notes:
//! - More record types: `CONF` (conf history), `MARKER`, `BEGIN` (first
//!   record of each segment), `APPLIED` (the RAM floor), `OWED` (a committed
//!   trim not done yet), `LOWER` (commits taken back after a lost write),
//!   `SYNCED` (how far the segment was synced; a group's only copy).
//!   Every new segment starts with `BEGIN`, the hard
//!   state, the applied floor, the marker, the owed trim and the conf
//!   history, so removing older segments loses nothing.
//! - The "truncating rewrite" of a torn tail overwrites the rest of the last
//!   segment with zeros (and syncs) before anything is appended; zero bytes
//!   up to the end of a segment read as a clean end.
//! - All file IO is one sequential queue of steps. Group commit falls out of
//!   it: records persisted while a step runs are written together and share
//!   one fdatasync. With `sync_on_commit`, one write of the open segment may
//!   run beside its sync (see `writer.rs`).

#![forbid(unsafe_code)]
#![deny(missing_docs)]

mod reads;
mod record;
mod recovery;
mod ram;
mod state;
mod storage;
mod writer;

#[cfg(any(test, fuzzing))]
#[cfg_attr(fuzzing, allow(dead_code))]
mod testkit;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod damage_tests;

// Readers of stored bytes, for `cargo fuzz` and tests.
#[cfg(any(test, fuzzing))]
#[doc(hidden)]
pub mod fuzz;

use plinth_core::config::Tune;
use plinth_core::io::{tag, Input, Output, Token};
use plinth_core::{GroupId, LogIndex, Mono};
use raft::eraftpb::{ConfState, Entry, HardState, Snapshot};
use raft::GetEntriesContext;
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};

use ram::{FetchCache, RamTail};
use reads::{ReadJob, Stash};
use record::Record;
use recovery::Recovery;
use state::{Location, LogState};
use writer::{InFlight, Segment, Step};

/// Part of the budget the fetch cache may use: `budget / FETCH_SHARE`. The
/// tail gets the rest, and at least `budget - budget / FETCH_SHARE`.
const FETCH_SHARE: usize = 4;
/// A short tail (`RaftLog::short_tail`) is the budget divided by this, and a
/// whole one shrinks to it in as many steps. Every log starts with one.
const SHORT_TAIL_SHARE: usize = 8;

/// What a Raft snapshot message carries between members.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotMarker {
    /// Log index the state snapshot covers.
    pub index: LogIndex,
    /// Term at that index.
    pub term: u64,
}
// The configuration at `index` is kept by `RaftLog` (see `set_conf_state`)
// and put into the raft `SnapshotMetadata`, not into the marker bytes.

/// Something the node must act on.
#[derive(Debug)]
pub enum LogEvent {
    /// Recovery finished; `RaftLog` now answers `raft::Storage` calls.
    Recovered,
    /// Everything passed to `persist` with this `number` (and all lower
    /// numbers) is durable (synced, or written in periodic mode).
    Persisted(u64),
    /// Entries asked for through `raft::Storage::entries` are now in RAM;
    /// call `RawNode::on_entries_fetched(ctx)`.
    Fetched(GetEntriesContext),
    /// Periodic mode: a write completed that no sync covers yet. Within
    /// `periodic_sync_ms` the engine issues one syncfs that covers it (and
    /// every other log's). Sent for each completed write: the engine only
    /// sets a flag.
    SyncWanted,
    /// A `read_committed` finished. `entries` is empty if `from` was compacted.
    ReadDone {
        /// From the call.
        request: u64,
        /// The entries.
        entries: Vec<Entry>,
    },
    /// A file or directory open failed for want of file descriptors:
    /// the caller closes idle cached handles; the operation is tried
    /// again at the next `tick`.
    FdShortage,
    /// Unrecoverable (corruption, write or sync error). The process exits.
    Fatal(String),
}

/// Where the log is in its life.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    /// `start` not called yet.
    New,
    /// Reading segments.
    Recovering,
    /// Serving.
    Ready,
    /// A fatal error was reported; nothing more happens.
    Failed,
    /// `close`d: its files are to be removed.
    Closed,
}

pub use recovery::VOTE_LOST;

/// One group member's log.
pub struct RaftLog {
    group: GroupId,
    /// `log/<group>`.
    dir: String,
    /// Roll to a new segment once the open one reaches this size.
    segment_bytes: u64,
    /// Sync before reporting `Persisted` (false = periodic mode).
    sync_on_commit: bool,
    /// RAM budget for the tail and the fetch cache together
    /// (`Tune::log_ram_bytes`). Entries above `min(applied, commit)` are kept
    /// even past it (raft reads them synchronously); the node bounds those
    /// with `max_uncommitted_size` and its unapplied-bytes admission limit.
    /// Below `ram_max` while the tail is a short one (`short_tail`).
    ram_budget: usize,
    /// `Tune::log_ram_bytes`.
    ram_max: usize,
    phase: Phase,
    /// True once `Recovered` was reported.
    recovered: bool,
    /// Latest monotonic time seen (for calls without a `now`).
    now: Mono,
    /// Next token sequence.
    seq: u64,

    /// Logical state: indexes, terms, disk index, hard state, confs, marker.
    state: LogState,
    /// Entries in RAM: the tail of the log.
    ram: RamTail,
    /// Entries fetched from disk for raft's async path.
    fetched: FetchCache,
    /// Segment files, ascending by name; the last one is open for appends.
    segments: Vec<Segment>,

    /// Recovery progress while `phase == Recovering`.
    recovery: Option<Box<Recovery>>,

    /// File steps not started yet, in order.
    steps: VecDeque<Step>,
    /// The step running now.
    in_flight: Option<InFlight>,
    /// The open of a new segment failed for want of descriptors: no step
    /// starts before the next `tick`.
    open_wait: bool,
    /// Such failures in a row (the open is fatal past
    /// `writer::OPEN_FD_RETRIES_MAX`).
    open_retries: u32,
    /// Safe mode: a write of the open segment running beside an in-flight
    /// sync of it. At most one.
    behind: Option<InFlight>,
    /// A torn-tail zero-fill was written and no sync has completed since:
    /// nothing is written beside a sync until the repair is durable.
    repair_unsynced: bool,
    /// Encoded records for the open segment, not yet turned into a step.
    buffer: Vec<u8>,
    /// File offset where `buffer` will be written.
    buffer_offset: u64,
    /// When the first record of `buffer` was added.
    buffered_at: Mono,
    /// Highest `persist`/`bootstrap` number whose records are buffered.
    pending_number: Option<u64>,
    /// A write step was queued after the last queued sync.
    queued_unsynced: bool,
    /// The next flush must sync (bootstrap, compaction, snapshot reset).
    need_sync: bool,
    /// This machine boot (`EngineConfig::boot_id`; `set_boot`).
    boot: u64,
    /// The engine says that the group has no other copy (`set_only_copy`).
    only_copy: bool,
    /// Of an only copy: how far the open segment is synced, and what of that
    /// is on record (`note_synced`).
    synced: u64,
    synced_noted: u64,
    /// The open segment says that this is the only copy.
    segment_says_so: bool,
    /// The damage recovery found (`damage`).
    damage: Option<String>,
    /// `Allocate` calls that failed (space not reserved; harmless).
    allocate_failures: u64,

    /// Disk reads in flight by token sequence.
    reads: BTreeMap<u64, ReadJob>,
    /// Disk reads waiting for a slot.
    waiting_reads: VecDeque<ReadJob>,
    /// Async fetches asked for by `raft::Storage::entries` (`&self`), issued
    /// by the next call that has an output vector.
    stash: RefCell<Vec<Stash>>,
    /// Count of divergent tail overwrites and snapshot resets. A fetch that
    /// took entries before the latest one is not cached.
    truncations: u64,

    /// Events not yet returned.
    events: Vec<LogEvent>,
    /// Pending immediate timer that delivers `events` (see `finish`).
    wake: Option<u64>,
}

impl RaftLog {
    /// A log for `group` under `log/<group>/`. Nothing happens until `start`.
    /// With `sync_on_commit == false` (periodic mode) written data is
    /// reported persisted at once; the log asks for a sync
    /// (`LogEvent::SyncWanted`) and the engine syncs the filesystem.
    pub fn new(group: GroupId, tune: &Tune, sync_on_commit: bool) -> Self {
        Self {
            group,
            dir: format!("log/{}", group.0),
            segment_bytes: tune.log_segment_bytes.max(1),
            sync_on_commit,
            // CONTRACT: `Tune.log_ram_bytes`.
            ram_budget: tune.log_ram_bytes,
            ram_max: tune.log_ram_bytes,
            phase: Phase::New,
            recovered: false,
            now: Mono(0),
            seq: 0,
            state: LogState::default(),
            ram: RamTail::default(),
            fetched: FetchCache::default(),
            segments: Vec::new(),
            recovery: None,
            steps: VecDeque::new(),
            in_flight: None,
            open_wait: false,
            open_retries: 0,
            behind: None,
            repair_unsynced: false,
            buffer: Vec::new(),
            buffer_offset: 0,
            buffered_at: Mono(0),
            pending_number: None,
            queued_unsynced: false,
            need_sync: false,
            boot: 0,
            only_copy: false,
            synced: 0,
            synced_noted: 0,
            segment_says_so: false,
            damage: None,
            allocate_failures: 0,
            reads: BTreeMap::new(),
            waiting_reads: VecDeque::new(),
            stash: RefCell::new(Vec::new()),
            truncations: 0,
            events: Vec::new(),
            wake: None,
        }
    }

    /// Begin recovery (list, open, read segments). `LogEvent::Recovered` follows.
    /// An empty directory recovers to an empty log.
    pub fn start(&mut self, now: Mono, out: &mut Vec<Output>) {
        self.now = now;
        if self.phase != Phase::New {
            return;
        }
        self.phase = Phase::Recovering;
        // Many logs may be read back at once, each from its first entry.
        self.ram_budget = self.ram_max / SHORT_TAIL_SHARE;
        self.begin_recovery(out);
    }

    /// The segments are being read back: up to two times
    /// `recovery::READ_CHUNK` and a record are in RAM for it.
    pub fn is_reading(&self) -> bool {
        self.phase == Phase::Recovering
    }

    /// True if `token` belongs to this log.
    pub fn owns(&self, token: &Token) -> bool {
        token.tag == tag::LOG && token.group == self.group.0
    }

    /// Feed a completion whose token this log owns; returns the events.
    /// Hot callers use [`RaftLog::on_input_into`] with a vector they reuse.
    pub fn on_input(&mut self, now: Mono, input: Input, out: &mut Vec<Output>) -> Vec<LogEvent> {
        let mut events = Vec::new();
        self.on_input_into(now, input, out, &mut events);
        events
    }

    // CONTRACT: new; node/src/group.rs `on_log_input` moves to it.
    /// Feed a completion whose token this log owns; the events are appended
    /// to `events` (no allocation once both vectors have room).
    pub fn on_input_into(&mut self, now: Mono, input: Input, out: &mut Vec<Output>, events: &mut Vec<LogEvent>) {
        self.now = now;
        match input {
            Input::Timer { token } if self.owns(&token) => self.on_timer(token.seq),
            Input::Listed { token, result } if self.owns(&token) => self.recovery_listed(token.seq, result, out),
            Input::Opened { token, result } if self.owns(&token) => {
                if self.is_recovery_token(token.seq) {
                    self.recovery_opened(token.seq, result, out);
                } else {
                    self.step_opened(token.seq, result, out);
                }
            }
            Input::Read { token, result } if self.owns(&token) => {
                if self.is_recovery_token(token.seq) {
                    self.recovery_read(token.seq, result, out);
                } else {
                    self.read_done(token.seq, result, out);
                }
            }
            Input::Written { token, result } if self.owns(&token) => self.step_written(token.seq, result),
            Input::Allocated { token, result } if self.owns(&token) => self.allocated(token.seq, result),
            Input::Synced { token, result } if self.owns(&token) => self.step_done(token.seq, result),
            Input::Done { token, result } if self.owns(&token) => self.step_done(token.seq, result),
            // Not ours, or not a completion: nothing to do.
            _ => {}
        }
        self.pump(out);
        events.append(&mut self.events);
    }

    /// True after `LogEvent::Recovered`.
    pub fn is_recovered(&self) -> bool {
        self.recovered
    }

    /// The machine boot this process runs in (`EngineConfig::boot_id`).
    /// Call before `start`; the log records it, and recovery compares it
    /// with the boot the log was last opened in (`may_lack_writes`).
    pub fn set_boot(&mut self, boot: u64) {
        self.boot = boot;
    }

    /// This member is the group's only one: a damaged log is not cut, as
    /// nobody else has the entries behind the damage; opening it fails.
    /// Call before `start`. The log keeps to that by itself later on, until
    /// the group has another voter.
    pub fn set_only_copy(&mut self) {
        self.only_copy = true;
    }

    /// Whether nobody else has what is here.
    fn is_only_copy(&self) -> bool {
        self.only_copy || self.state.only_copy
    }

    /// The damage this start found and cut the log at, if any.
    pub fn damage(&self) -> Option<&str> {
        self.damage.as_deref()
    }

    /// After `LogEvent::Recovered`: the log was cut at damage, in this start
    /// or an earlier one, and is not whole again (`boot_whole`): it may lack
    /// entries this member acknowledged, synced or not.
    pub fn is_cut(&self) -> bool {
        self.state.boot == recovery::BOOT_CUT
    }

    /// After `LogEvent::Recovered`: this member joined empty (`bootstrap`
    /// with no members) and has not caught up with a leader since
    /// (`boot_whole`). It may have been a member before and have forgotten
    /// what it acknowledged and voted.
    pub fn is_joining(&self) -> bool {
        self.state.boot == recovery::BOOT_JOINED
    }

    /// The group has one voter: it was made for one, or restored from its last
    /// copy, and has no other yet. Its writes are synced in periodic mode too:
    /// nobody else has them, and a learner would hold entries this voter lost.
    pub fn is_alone(&self) -> bool {
        #[cfg(test)]
        tests::VOTER_READS.set(tests::VOTER_READS.get() + 1);
        self.state.confs.last().is_some_and(|(_, c)| state::one_voter(c))
    }

    /// After `LogEvent::Recovered`: nothing was ever recorded here, not even
    /// the configuration `bootstrap` starts with.
    pub fn is_blank(&self) -> bool {
        self.state.confs.is_empty() && self.state.last == 0
    }

    /// After `LogEvent::Recovered`: the log was written without a sync at
    /// each commit, whatever the mode is now, and last opened in another
    /// machine boot (or never recorded one). So a power loss may have taken
    /// writes this member reported persisted. A process crash keeps them:
    /// same boot. Stays true across restarts in this boot until
    /// `boot_whole`.
    pub fn may_lack_writes(&self) -> bool {
        self.state.boot != self.boot && !self.state.synced
    }

    /// The log holds every write this member acknowledged (it caught up
    /// with a leader, or nothing was at risk): record this boot and mode, so
    /// a later restart in the same boot does not say `may_lack_writes`.
    /// Needs no sync: a process crash keeps the record, a power loss changes
    /// the boot. But the end of `is_joining` is synced: a member marked so
    /// again after a power loss would wait for a leader that may be gone.
    /// And so is the end of syncing on commit, before any write that is not.
    /// A log without segments gets it in its first segment's header.
    pub fn boot_whole(&mut self, out: &mut Vec<Output>) {
        let now = (self.boot, self.sync_on_commit);
        if (self.state.boot, self.state.synced) == now || !self.usable("boot_whole") {
            return;
        }
        self.need_sync |= self.is_joining() || (self.state.synced && !self.sync_on_commit);
        (self.state.boot, self.state.synced) = now;
        if !self.segments.is_empty() {
            self.append(&Record::Boot { boot: self.boot, synced: self.sync_on_commit });
        }
        self.finish(out);
    }

    /// Persist one Raft `Ready`: the snapshot marker (if any) first, then
    /// entries (which may overwrite a divergent tail), then the hard state.
    /// Becomes visible to `raft::Storage` immediately (raft-rs requires
    /// that); `LogEvent::Persisted(number)` follows once durable.
    /// Writes are grouped: several calls before a sync share one fdatasync.
    pub fn persist(
        &mut self,
        number: u64,
        snapshot: Option<Snapshot>,
        entries: Vec<Entry>,
        hard_state: Option<HardState>,
        out: &mut Vec<Output>,
    ) {
        if self.usable("persist") {
            if let Some(snapshot) = snapshot {
                self.write_snapshot(snapshot);
            }
            if !entries.is_empty() {
                self.write_entries(entries);
            }
            if let Some(hs) = hard_state {
                self.write_hard_state(hs);
            }
            // A later number covers every earlier one, so only the newest
            // waiting number needs a `Persisted`.
            self.pending_number = Some(number);
            self.evict();
        }
        self.finish(out);
    }

    /// Bootstrap an empty log with an initial configuration (group creation
    /// or forced learner promotion), or with none: a member that joins
    /// (`is_joining`). Durable before return of
    /// `LogEvent::Persisted(number)`.
    pub fn bootstrap(&mut self, number: u64, conf: ConfState, out: &mut Vec<Output>) {
        if self.usable("bootstrap") {
            // On an empty log this is index 0; after a forced promotion the
            // configuration replaces the one in effect at the commit index.
            let index = self.state.hard.commit;
            if conf.voters.is_empty() && conf.learners.is_empty() {
                // Before the first segment, whose header names it.
                (self.state.boot, self.state.synced) = (recovery::BOOT_JOINED, false);
                if !self.segments.is_empty() {
                    self.append(&Record::Boot { boot: recovery::BOOT_JOINED, synced: false });
                }
            }
            self.append(&Record::Conf { index, conf: conf.clone() });
            self.state.apply_conf(index, conf);
            self.pending_number = Some(number);
            self.need_sync = true;
        }
        self.finish(out);
    }

    /// This member leaves its group: close the log's files and do nothing
    /// more, so that they can be removed. False while a file operation is
    /// under way (or the log is read back): call again later.
    pub fn close(&mut self, out: &mut Vec<Output>) -> bool {
        let busy = self.in_flight.is_some() || self.behind.is_some() || self.segments.iter().any(|s| s.reads > 0 || s.allocating.is_some());
        match self.phase {
            Phase::Recovering => return false,
            Phase::Ready if busy => return false,
            _ => self.phase = Phase::Closed,
        }
        out.extend(self.segments.iter_mut().filter_map(|s| s.file.take()).map(|file| Output::CloseFile { file }));
        true
    }

    /// The group's first configuration, while the log still starts at the
    /// first entry: the changes in the log are changes of that one.
    pub fn first_conf(&self) -> Option<&ConfState> {
        let at_start = self.state.first == 1;
        self.state.confs.first().filter(|(index, _)| at_start && *index == 0).map(|(_, conf)| conf)
    }

    /// The configurations before and after the newest change, until a
    /// committed trim passes the change, done or still owed: every member
    /// that holds the trim's entry holds all that the voters before committed.
    pub fn newest_change(&self) -> Option<(&ConfState, &ConfState)> {
        match self.state.confs.as_slice() {
            [.., (_, before), (at, after)] if self.owed_trim().is_none_or(|below| below.0 <= *at) => Some((before, after)),
            _ => None,
        }
    }

    /// Record the configuration that takes effect at `index` (after the node
    /// called `RawNode::apply_conf_change`). Kept with its index so snapshot
    /// metadata can report the configuration at any snapshot index.
    ///
    /// Synced at once, in every mode, and with it the commit index set before:
    /// a member that lost both in a power loss would count votes by the voters
    /// before the change until a leader told it better, and the voters there
    /// are now may not be able to elect one then (sim seed 721706176).
    ///
    /// The end of a group of one voter is so synced before anything after it:
    /// on a log that still names one voter, that one needs no other's word.
    pub fn set_conf_state(&mut self, index: LogIndex, conf: ConfState, out: &mut Vec<Output>) {
        if self.usable("set_conf_state") {
            self.need_sync = true;
            self.append(&Record::Conf { index: index.0, conf: conf.clone() });
            self.state.apply_conf(index.0, conf);
        }
        self.finish(out);
    }

    /// Persist only a new commit index (from `LightReady`). A lost commit
    /// index is safe: raft learns it again from the leader. (Not that of a
    /// configuration change: `set_conf_state` syncs it.)
    ///
    /// Durable with the next `LogEvent::Persisted` (or any later sync, such
    /// as a compaction's); a crash before that may lose it. Records reach
    /// disk in call order and recovery keeps only a prefix, so whatever
    /// survives is consistent.
    pub fn set_commit(&mut self, commit: u64, out: &mut Vec<Output>) {
        if self.usable("set_commit") && commit > self.state.hard.commit {
            let mut hs = self.state.hard.clone();
            hs.commit = commit;
            self.write_hard_state(hs);
            self.evict();
        }
        self.finish(out);
    }

    /// A trim is committed: the entries below `below` may go, and then
    /// `marker` (the latest snapshot verified in S3) is what
    /// `raft::Storage::snapshot` returns. [`RaftLog::trim_owed`] does it
    /// once nothing here reads those entries any more; a restart before
    /// that still owes it. Call it before `set_applied` passes the trim's
    /// own entry: raft hands out no entry again below that floor.
    ///
    /// Durable with the next `LogEvent::Persisted` (or any later sync, such
    /// as a compaction's); a crash before that may lose it. Records reach
    /// disk in call order and recovery keeps only a prefix, so whatever
    /// survives is consistent.
    pub fn owe_trim(&mut self, below: LogIndex, marker: SnapshotMarker) {
        if self.usable("owe_trim") && below.0 > self.state.first {
            self.append(&Record::Owed { below: below.0, marker: marker.clone() });
            self.state.owe_trim(below.0, marker);
        }
    }

    /// Entries below this index are still to be trimmed.
    pub fn owed_trim(&self) -> Option<LogIndex> {
        self.state.owed.as_ref().map(|(below, _)| LogIndex(*below))
    }

    /// Do the owed trim. Whole segment files below it are removed.
    pub fn trim_owed(&mut self, out: &mut Vec<Output>) {
        if self.usable("trim_owed") {
            if let Some((below, marker)) = self.state.owed.take() {
                self.set_marker(marker);
                self.compact_to(below);
            }
        }
        self.finish(out);
    }

    /// `marker` is what `raft::Storage::snapshot` returns from now on.
    pub(crate) fn set_marker(&mut self, marker: SnapshotMarker) {
        self.append(&Record::Marker(marker.clone()));
        self.state.set_marker(marker);
    }

    // The node calls it after every `RawNode::advance_apply*` with raft's
    // applied index.
    /// Raft's applied index. Entries above it are never evicted from RAM,
    /// because raft reads `(applied, committed]` synchronously and panics if
    /// they are missing. Written to disk so recovery restores the floor.
    ///
    /// Durable with the next `LogEvent::Persisted` (or any later sync, such
    /// as a compaction's); a crash before that may lose it. Records reach
    /// disk in call order and recovery keeps only a prefix, so whatever
    /// survives is consistent.
    pub fn set_applied(&mut self, index: LogIndex) {
        if self.usable("set_applied") && index.0 > self.state.applied {
            self.state.applied = index.0;
            self.append(&Record::Applied(index.0));
            self.evict();
        }
    }

    /// Periodic sync: take back what this member committed above `index`,
    /// after the leader turned out to lack it (`RawNode::lower_commit`): the
    /// commit index, the applied floor, the configuration changes and an
    /// owed trim (`State::lower`). One record, written before the leader's
    /// entries replace the old ones: after a crash all of it is taken back
    /// or nothing, and never the old commit over the new entries.
    ///
    /// Durable with the next `LogEvent::Persisted` (or any later sync); a
    /// crash before that keeps the old floors and the old entries, which
    /// the leader's next append lowers again.
    pub fn lower_floors(&mut self, index: LogIndex, out: &mut Vec<Output>) {
        if self.usable("lower_floors") {
            self.append(&Record::Lower(index.0));
            self.state.lower(index.0);
            self.invalidate_committed(index.0.saturating_add(1));
        }
        self.finish(out);
    }

    /// A configuration change above `index` is recorded (applied).
    pub fn conf_change_above(&self, index: LogIndex) -> bool {
        self.state.confs.last().is_some_and(|(i, _)| *i > index.0)
    }

    /// The applied floor recovered from disk: build `RawNode` with
    /// `Config.applied` set to this, so every committed but unapplied entry
    /// (conf changes included) is handed to the node again.
    pub fn applied(&self) -> LogIndex {
        LogIndex(self.state.applied)
    }

    /// Drop entries below `index`.
    #[cfg(test)]
    pub(crate) fn compact(&mut self, index: LogIndex, out: &mut Vec<Output>) {
        self.compact_to(index.0);
        self.finish(out);
    }

    /// Committed entries in `[from, to)`, up to `max_bytes` (at least one
    /// entry), if they are all in RAM. Used for apply and `ReadLog`.
    pub fn committed_in_ram(&self, from: LogIndex, to: LogIndex, max_bytes: usize) -> Option<Vec<Entry>> {
        if self.phase != Phase::Ready || from.0 < self.state.first {
            return None;
        }
        let to = self.committed_end(to.0);
        if from.0 >= to {
            return Some(Vec::new());
        }
        self.ram.slice(from.0, to, Some(u64::try_from(max_bytes).unwrap_or(u64::MAX)))
    }

    /// Start a disk read of committed entries in `[from, to)`, up to
    /// `max_bytes`. `LogEvent::ReadDone { request, .. }` follows.
    pub fn read_committed(&mut self, request: u64, from: LogIndex, to: LogIndex, max_bytes: usize, out: &mut Vec<Output>) {
        if self.usable("read_committed") {
            let to = self.committed_end(to.0);
            let job = ReadJob::committed(request, from.0, to, max_bytes);
            // A RAM-only or empty job completes as soon as it is issued.
            self.waiting_reads.push_back(job);
        }
        self.finish(out);
    }

    /// Timer and housekeeping (RAM trimming,
    /// writing records without a persist number once they waited long enough).
    pub fn tick(&mut self, now: Mono, out: &mut Vec<Output>) {
        self.now = now;
        // A step or recovery open/list that ran out of descriptors is tried again.
        self.open_wait = false;
        if self.phase == Phase::Ready {
            self.evict();
        } else if self.phase == Phase::Recovering {
            self.retry_recovery(out);
        }
        self.finish(out);
    }

    /// Bytes of entries held in RAM.
    pub fn ram_bytes(&self) -> usize {
        self.ram.bytes() + self.fetched.bytes()
    }

    // ----- shared internals ---------------------------------------------

    /// `to` clamped to what is committed and present.
    fn committed_end(&self, to: u64) -> u64 {
        to.min(self.state.hard.commit.saturating_add(1)).min(self.state.last.saturating_add(1))
    }

    /// First index held in RAM (`last + 1` if none).
    fn ram_first(&self) -> u64 {
        self.ram.first_index().unwrap_or(self.state.last.saturating_add(1))
    }

    /// True if writes are allowed now. Calling a write method before
    /// recovery finished is a bug in the caller: it is reported as fatal
    /// rather than silently dropped.
    fn usable(&mut self, what: &str) -> bool {
        match self.phase {
            Phase::Ready => true,
            Phase::Failed | Phase::Closed => false,
            Phase::New | Phase::Recovering => {
                self.fail(format!("{what} called before recovery finished"));
                false
            }
        }
    }

    /// Report a fatal error once and stop all further work.
    fn fail(&mut self, reason: String) {
        if self.phase != Phase::Failed {
            self.phase = Phase::Failed;
            self.events.push(LogEvent::Fatal(format!("log {}: {reason}", self.group.0)));
        }
    }

    fn next_token(&mut self) -> Token {
        self.seq += 1;
        Token { tag: tag::LOG, group: self.group.0, seq: self.seq }
    }

    /// End of every public call with an output vector: start whatever IO
    /// can start, and make sure events produced outside `on_input` reach
    /// the node through an immediate LOG timer.
    fn finish(&mut self, out: &mut Vec<Output>) {
        self.pump(out);
        if !self.events.is_empty() && self.wake.is_none() {
            let token = self.next_token();
            self.wake = Some(token.seq);
            out.push(Output::SetTimer { token, at: Mono(0) });
        }
    }

    fn on_timer(&mut self, seq: u64) {
        if self.wake == Some(seq) {
            // The events go out with this `on_input`'s return value.
            self.wake = None;
        }
    }

    /// Evict the oldest tail entries until the tail and the fetch cache fit
    /// the budget together. Never above the applied floor (raft may still
    /// read those synchronously) or the commit index; the newest entries
    /// stay, since replication reads them.
    fn evict(&mut self) {
        let floor = self.state.applied.min(self.state.hard.commit);
        self.ram.evict(self.ram_budget.saturating_sub(self.fetched.bytes()), floor);
    }

    /// Called every tick: whether little of the tail is enough (`short`):
    /// nobody reads older entries of a member that does not lead. If it leads
    /// later, it reads them from disk. The RAM is given back over some ticks:
    /// freeing it at once would hold up the engine.
    pub fn short_tail(&mut self, short: bool) {
        let share = self.ram_max / SHORT_TAIL_SHARE;
        if !short {
            self.ram_budget = self.ram_max;
        } else if self.ram_budget > share {
            self.ram_budget = self.ram_budget.saturating_sub(share.max(1)).max(share);
            self.evict();
        }
    }

    /// Most bytes the fetch cache may hold.
    fn fetch_limit(&self) -> usize {
        self.ram_budget / FETCH_SHARE
    }

    /// Apply an `ENTRIES` record (live or recovered) to state and RAM: its
    /// entries are the next `count` of `entries`, moved into RAM (consumed
    /// unless this fails).
    fn on_entries(
        &mut self,
        start: u64,
        entries: &mut std::vec::IntoIter<Entry>,
        count: usize,
        loc: Location,
    ) -> Result<(), String> {
        let record = entries.as_slice().get(..count).ok_or_else(|| format!("record of {count} entries is short"))?;
        let appended = self.state.apply_entries(start, record, loc)?;
        if let Some(from) = appended.truncated_from {
            self.ram.truncate_from(from);
            self.fetched.truncate_from(from);
            self.truncations += 1;
            self.invalidate_committed(from);
        }
        for e in entries.by_ref().take(count).skip(appended.skip) {
            self.ram.push(e);
        }
        Ok(())
    }

    /// Apply a received snapshot (live or recovered).
    fn on_snapshot(&mut self, index: u64, term: u64, conf: ConfState) {
        let marker = SnapshotMarker { index: LogIndex(index), term };
        self.state.apply_snapshot(index, term, conf, marker);
        self.ram.clear();
        self.fetched.clear();
        self.truncations += 1;
        self.invalidate_committed(0);
    }

    /// Apply a compaction (live or recovered).
    fn on_compact(&mut self, index: u64, term: u64) {
        if self.state.apply_compact(index, term) {
            self.ram.drop_below(self.state.first);
            self.fetched.drop_below(self.state.first);
        }
    }
}

/// Encode a marker for `Snapshot.data`: version byte, index, term.
pub fn encode_marker(marker: &SnapshotMarker) -> Vec<u8> {
    let mut out = Vec::with_capacity(17);
    out.push(plinth_wire::VERSION);
    out.extend_from_slice(&marker.index.0.to_le_bytes());
    out.extend_from_slice(&marker.term.to_le_bytes());
    out
}

/// Decode `Snapshot.data`.
pub fn decode_marker(data: &[u8]) -> Result<SnapshotMarker, plinth_wire::DecodeError> {
    let mut r = plinth_wire::Reader::new(data);
    let version = r.u8()?;
    if version != plinth_wire::VERSION {
        return Err(plinth_wire::DecodeError::Version(version));
    }
    let marker = SnapshotMarker { index: LogIndex(r.u64()?), term: r.u64()? };
    r.finish()?;
    Ok(marker)
}
